package media

import (
	"context"
	"errors"
	"path"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"velabox/internal/applog"
	"velabox/internal/model"
	"velabox/internal/store"
)

// EmbyWatchSource abstracts read-only Emby user listing and watch-history fetching
// so internal/media stays decoupled from the concrete internal/emby client.
type EmbyWatchSource interface {
	ListUsers(ctx context.Context) ([]model.EmbyUserInfo, error)
	FetchUserWatchHistory(ctx context.Context, userID string) (*model.EmbyUserWatchHistory, error)
}

// SetEmbyWatchSource attaches an Emby client used to import Emby watch history into VelaCinema.
func (s *Service) SetEmbyWatchSource(src EmbyWatchSource) {
	if s == nil {
		return
	}
	s.embyWatch = src
}

// ListEmbyUsers returns the users available on the configured Emby server.
func (s *Service) ListEmbyUsers(ctx context.Context) ([]model.EmbyUserInfo, error) {
	if s == nil || s.embyWatch == nil {
		return nil, errors.New("emby watch sync source is not configured")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return s.embyWatch.ListUsers(ctx)
}

// SyncEmbyWatchHistory pulls played, in-progress (resumable), and favorited items from Emby for
// embyUserID (defaulting to the configured or administrator Emby user) and merges them
// non-destructively into VelaCinema's media_watch_state for profileID.
func (s *Service) SyncEmbyWatchHistory(ctx context.Context, embyUserID, profileID string) (*model.EmbyWatchSyncResult, error) {
	if s == nil || s.store == nil {
		return nil, errors.New("media service store unavailable")
	}
	if s.embyWatch == nil {
		return nil, errors.New("emby watch sync source is not configured")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	start := time.Now()
	profileID = normalizeProfileID(profileID)

	// Ensure target profile exists (falls back to default profile if unknown).
	profile, err := s.resolveProfile(profileID)
	if err != nil {
		return nil, err
	}
	profileID = profile.ID

	// Flush any buffered in-memory playback progress first so merge sees the latest local state.
	if err := s.FlushPendingProgress(); err != nil && s.logger != nil {
		s.logger.Warn("flush pending progress before emby watch sync failed", "err", err)
	}

	history, err := s.embyWatch.FetchUserWatchHistory(ctx, embyUserID)
	if err != nil {
		return nil, err
	}

	targets, err := s.store.ListMediaWatchSyncTargets()
	if err != nil {
		return nil, err
	}
	existingStates, err := s.store.ListMediaWatchStatesByProfile(profileID)
	if err != nil {
		return nil, err
	}

	idx := buildWatchSyncIndex(targets)
	res := &model.EmbyWatchSyncResult{
		EmbyUserID:   history.UserID,
		EmbyUserName: history.UserName,
		ProfileID:    profileID,
		Fetched:      len(history.Records),
	}

	working := make(map[string]model.MediaWatchState, len(existingStates))
	for k, v := range existingStates {
		working[k] = v
	}
	dirtyIDs := make(map[string]struct{})
	dirtyOrder := make([]string, 0, len(history.Records))
	now := time.Now().UTC()

	for _, rec := range history.Records {
		match, ok := idx.match(rec)
		if !ok {
			res.Unmatched++
			continue
		}
		res.Matched++

		prev, hadPrev := working[match.itemID]
		merged, changed, flags := mergeEmbyWatchState(profileID, match, prev, hadPrev, rec, now)
		if !changed {
			res.Skipped++
			continue
		}
		working[match.itemID] = merged
		if _, already := dirtyIDs[match.itemID]; !already {
			dirtyIDs[match.itemID] = struct{}{}
			dirtyOrder = append(dirtyOrder, match.itemID)
		}
		if flags.watched {
			res.WatchedSynced++
		}
		if flags.resumed {
			res.ResumeSynced++
		}
		if flags.favorited {
			res.FavoriteSynced++
		}
	}

	if len(dirtyOrder) > 0 {
		batch := make([]model.MediaWatchState, 0, len(dirtyOrder))
		for _, id := range dirtyOrder {
			batch = append(batch, working[id])
		}
		// Serialize with FlushPendingProgress/SetWatchFlags to keep watch state consistent.
		s.flushMu.Lock()
		err := s.store.MergeMediaWatchStatesBatch(batch)
		s.flushMu.Unlock()
		if err != nil {
			return nil, err
		}
		res.Updated = len(batch)
		s.notifyScanComplete()
	}

	res.DurationMS = time.Since(start).Milliseconds()
	applog.Infof("media", "Emby 观看记录同步完成（用户 %s -> 档案 %s，耗时 %dms）：拉取 %d，匹配 %d，更新 %d（已看 %d / 续播 %d / 收藏 %d），未变 %d，未匹配 %d",
		firstNonEmptyStr(res.EmbyUserName, res.EmbyUserID), res.ProfileID, res.DurationMS,
		res.Fetched, res.Matched, res.Updated, res.WatchedSynced, res.ResumeSynced, res.FavoriteSynced,
		res.Skipped, res.Unmatched)
	return res, nil
}

type watchSyncMatch struct {
	itemID     string
	fileID     string
	durationMS int64
}

type watchSyncIndex struct {
	byExactPath      map[string]watchSyncMatch
	byTail2Path      map[string][]watchSyncMatch
	byBaseName       map[string][]watchSyncMatch
	byDirPath        map[string]watchSyncMatch
	movieByTMDB      map[string]watchSyncMatch
	movieByIMDb      map[string]watchSyncMatch
	movieByTitleYear map[string][]watchSyncMatch
	movieByTitle     map[string][]watchSyncMatch
	seriesByTMDB     map[string]watchSyncMatch
	seriesByIMDb     map[string]watchSyncMatch
	seriesByTitleYr  map[string][]watchSyncMatch
	seriesByTitle    map[string][]watchSyncMatch
	episodeBySeries  map[string]map[int]watchSyncMatch // seriesID -> (season*100000+ep) -> match
	seriesSeasons    map[string]map[int]struct{}       // seriesID -> set of season numbers
}

func buildWatchSyncIndex(targets []store.MediaWatchSyncTarget) *watchSyncIndex {
	idx := &watchSyncIndex{
		byExactPath:      make(map[string]watchSyncMatch, len(targets)),
		byTail2Path:      make(map[string][]watchSyncMatch, len(targets)),
		byBaseName:       make(map[string][]watchSyncMatch, len(targets)),
		byDirPath:        make(map[string]watchSyncMatch, 256),
		movieByTMDB:      make(map[string]watchSyncMatch, 256),
		movieByIMDb:      make(map[string]watchSyncMatch, 256),
		movieByTitleYear: make(map[string][]watchSyncMatch, 256),
		movieByTitle:     make(map[string][]watchSyncMatch, 256),
		seriesByTMDB:     make(map[string]watchSyncMatch, 128),
		seriesByIMDb:     make(map[string]watchSyncMatch, 128),
		seriesByTitleYr:  make(map[string][]watchSyncMatch, 128),
		seriesByTitle:    make(map[string][]watchSyncMatch, 128),
		episodeBySeries:  make(map[string]map[int]watchSyncMatch, 128),
		seriesSeasons:    make(map[string]map[int]struct{}, 128),
	}

	for _, t := range targets {
		primary := watchSyncMatch{itemID: t.ID}
		if len(t.Files) > 0 {
			primary.fileID = t.Files[0].ID
			primary.durationMS = t.Files[0].DurationMS
		}

		for _, f := range t.Files {
			np := normalizeSyncPath(f.Path)
			if np == "" {
				continue
			}
			m := watchSyncMatch{itemID: t.ID, fileID: f.ID, durationMS: f.DurationMS}
			if _, exists := idx.byExactPath[np]; !exists {
				idx.byExactPath[np] = m
			}
			if t2 := syncPathTail2(np); t2 != "" {
				idx.byTail2Path[t2] = append(idx.byTail2Path[t2], m)
			}
			if bn := syncPathBase(np); bn != "" {
				idx.byBaseName[bn] = append(idx.byBaseName[bn], m)
			}
		}

		switch t.ItemType {
		case "movie":
			if tid := strings.TrimSpace(t.TMDBID); tid != "" {
				if _, exists := idx.movieByTMDB[tid]; !exists {
					idx.movieByTMDB[tid] = primary
				}
			}
			if iid := strings.ToLower(strings.TrimSpace(t.IMDBID)); iid != "" {
				if _, exists := idx.movieByIMDb[iid]; !exists {
					idx.movieByIMDb[iid] = primary
				}
			}
			indexSyncTitle(idx.movieByTitleYear, idx.movieByTitle, t.Title, t.Year, primary)
			indexSyncTitle(idx.movieByTitleYear, idx.movieByTitle, t.OriginalTitle, t.Year, primary)

		case "series":
			if dp := normalizeSyncPath(t.DirPath); dp != "" {
				if _, exists := idx.byDirPath[dp]; !exists {
					idx.byDirPath[dp] = primary
				}
			}
			if tid := strings.TrimSpace(t.TMDBID); tid != "" {
				if _, exists := idx.seriesByTMDB[tid]; !exists {
					idx.seriesByTMDB[tid] = primary
				}
			}
			if iid := strings.ToLower(strings.TrimSpace(t.IMDBID)); iid != "" {
				if _, exists := idx.seriesByIMDb[iid]; !exists {
					idx.seriesByIMDb[iid] = primary
				}
			}
			indexSyncTitle(idx.seriesByTitleYr, idx.seriesByTitle, t.Title, t.Year, primary)
			indexSyncTitle(idx.seriesByTitleYr, idx.seriesByTitle, t.OriginalTitle, t.Year, primary)

		case "episode":
			if t.SeriesID != "" && t.EpisodeNumber >= 0 {
				epMap := idx.episodeBySeries[t.SeriesID]
				if epMap == nil {
					epMap = make(map[int]watchSyncMatch)
					idx.episodeBySeries[t.SeriesID] = epMap
				}
				seKey := t.SeasonNumber*100000 + t.EpisodeNumber
				if _, exists := epMap[seKey]; !exists {
					epMap[seKey] = primary
				}
				seasons := idx.seriesSeasons[t.SeriesID]
				if seasons == nil {
					seasons = make(map[int]struct{})
					idx.seriesSeasons[t.SeriesID] = seasons
				}
				seasons[t.SeasonNumber] = struct{}{}
			}
		}
	}
	return idx
}

func (idx *watchSyncIndex) match(rec model.EmbyWatchRecord) (watchSyncMatch, bool) {
	normPath := normalizeSyncPath(rec.Path)

	if rec.ItemType == "Series" {
		if normPath != "" {
			if m, ok := idx.byDirPath[normPath]; ok {
				return m, true
			}
		}
		if tid := strings.TrimSpace(rec.TMDBID); tid != "" {
			if m, ok := idx.seriesByTMDB[tid]; ok {
				return m, true
			}
		}
		if iid := strings.ToLower(strings.TrimSpace(rec.IMDbID)); iid != "" {
			if m, ok := idx.seriesByIMDb[iid]; ok {
				return m, true
			}
		}
		if m, ok := matchByTitle(idx.seriesByTitleYr, idx.seriesByTitle, rec.Name, rec.OriginalTitle, rec.Year); ok {
			return m, true
		}
		return watchSyncMatch{}, false
	}

	// 1. Exact file path match (works across Movie/Episode/Video regardless of Emby vs VelaBox type classification).
	if normPath != "" {
		if m, ok := idx.byExactPath[normPath]; ok {
			return m, true
		}
		// 2. Relative parent/filename match (handles differing Docker mount prefixes when unambiguous).
		if t2 := syncPathTail2(normPath); t2 != "" {
			if m, ok := uniqueMatch(idx.byTail2Path[t2]); ok {
				return m, true
			}
		}
	}

	// 3. Semantic ID / Title match.
	switch rec.ItemType {
	case "Episode":
		if serMatch, ok := idx.matchEpisodeSeries(rec); ok {
			if epMap := idx.episodeBySeries[serMatch.itemID]; len(epMap) > 0 {
				if m, ok := epMap[rec.SeasonNumber*100000+rec.EpisodeNumber]; ok {
					return m, true
				}
				// Single-season fallback (e.g. flat anime folder indexed as Season 0 or Season 1).
				if seasons := idx.seriesSeasons[serMatch.itemID]; len(seasons) == 1 {
					for onlySeason := range seasons {
						if m, ok := epMap[onlySeason*100000+rec.EpisodeNumber]; ok {
							return m, true
						}
					}
				}
			}
		}

	case "Movie":
		if tid := strings.TrimSpace(rec.TMDBID); tid != "" {
			if m, ok := idx.movieByTMDB[tid]; ok {
				return m, true
			}
		}
		if iid := strings.ToLower(strings.TrimSpace(rec.IMDbID)); iid != "" {
			if m, ok := idx.movieByIMDb[iid]; ok {
				return m, true
			}
		}
		if m, ok := matchByTitle(idx.movieByTitleYear, idx.movieByTitle, rec.Name, rec.OriginalTitle, rec.Year); ok {
			return m, true
		}
	}

	// 4. Unique descriptive basename fallback (avoids generic names like "01.mkv").
	if normPath != "" {
		if bn := syncPathBase(normPath); isDescriptiveSyncBaseName(bn) {
			if m, ok := uniqueMatch(idx.byBaseName[bn]); ok {
				return m, true
			}
		}
	}

	return watchSyncMatch{}, false
}

func (idx *watchSyncIndex) matchEpisodeSeries(rec model.EmbyWatchRecord) (watchSyncMatch, bool) {
	if tid := strings.TrimSpace(rec.SeriesTMDBID); tid != "" {
		if m, ok := idx.seriesByTMDB[tid]; ok {
			return m, true
		}
	}
	if iid := strings.ToLower(strings.TrimSpace(rec.SeriesIMDbID)); iid != "" {
		if m, ok := idx.seriesByIMDb[iid]; ok {
			return m, true
		}
	}
	if rec.SeriesName != "" {
		if m, ok := matchByTitle(idx.seriesByTitleYr, idx.seriesByTitle, rec.SeriesName, "", rec.SeriesYear); ok {
			return m, true
		}
	}
	return watchSyncMatch{}, false
}

type mergeSyncFlags struct {
	watched   bool
	resumed   bool
	favorited bool
}

func mergeEmbyWatchState(
	profileID string,
	match watchSyncMatch,
	prev model.MediaWatchState,
	hadPrev bool,
	rec model.EmbyWatchRecord,
	now time.Time,
) (model.MediaWatchState, bool, mergeSyncFlags) {
	next := prev
	if !hadPrev {
		next = model.MediaWatchState{
			ProfileID: profileID,
			ItemID:    match.itemID,
		}
	}
	next.ProfileID = profileID
	next.ItemID = match.itemID

	var flags mergeSyncFlags

	if next.FileID == "" && match.fileID != "" {
		next.FileID = match.fileID
	}
	if next.DurationMS <= 0 {
		if match.durationMS > 0 {
			next.DurationMS = match.durationMS
		} else if rec.DurationMS > 0 {
			next.DurationMS = rec.DurationMS
		}
	}

	if rec.Favorited && !next.Favorited {
		next.Favorited = true
		flags.favorited = true
	}

	if rec.PlayCount > next.PlayCount {
		next.PlayCount = rec.PlayCount
	}

	if rec.Watched {
		if !next.Watched {
			next.Watched = true
			flags.watched = true
		}
		if next.PlayCount <= 0 {
			next.PlayCount = 1
		}
		// Completed items clear partial resume offset so they leave Continue Watching cleanly.
		next.PositionMS = 0
	} else if !next.Watched && rec.PositionMS > 0 {
		adoptPos := false
		if next.PositionMS <= 0 {
			adoptPos = true
		} else if rec.LastPlayedAt != nil {
			if next.LastWatchedAt == nil || rec.LastPlayedAt.After(*next.LastWatchedAt) {
				adoptPos = true
			} else if rec.LastPlayedAt.Equal(*next.LastWatchedAt) && rec.PositionMS > next.PositionMS {
				adoptPos = true
			}
		} else if next.LastWatchedAt == nil && rec.PositionMS > next.PositionMS {
			adoptPos = true
		}
		if adoptPos && rec.PositionMS != next.PositionMS {
			next.PositionMS = rec.PositionMS
			flags.resumed = true
		}
	}

	if rec.LastPlayedAt != nil {
		lp := rec.LastPlayedAt.UTC()
		if next.LastWatchedAt == nil || lp.After(*next.LastWatchedAt) {
			next.LastWatchedAt = &lp
		}
	}

	changed := !hadPrev ||
		next.Watched != prev.Watched ||
		next.Favorited != prev.Favorited ||
		next.PlayCount != prev.PlayCount ||
		next.PositionMS != prev.PositionMS ||
		next.FileID != prev.FileID ||
		next.DurationMS != prev.DurationMS ||
		!sameTimePtr(next.LastWatchedAt, prev.LastWatchedAt)

	if !changed {
		return prev, false, mergeSyncFlags{}
	}
	next.UpdatedAt = now
	return next, true, flags
}

func sameTimePtr(a, b *time.Time) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	return a.UTC().Equal(b.UTC())
}

func normalizeSyncPath(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	s = strings.ReplaceAll(s, "\\", "/")
	c := path.Clean(s)
	if c == "." {
		return ""
	}
	return c
}

func syncPathTail2(normPath string) string {
	dir := path.Dir(normPath)
	base := path.Base(normPath)
	if base == "" || base == "." || base == "/" {
		return ""
	}
	parent := path.Base(dir)
	if parent == "" || parent == "." || parent == "/" {
		return ""
	}
	return strings.ToLower(parent + "/" + base)
}

func syncPathBase(normPath string) string {
	base := path.Base(normPath)
	if base == "" || base == "." || base == "/" {
		return ""
	}
	return strings.ToLower(base)
}

func isDescriptiveSyncBaseName(lowerBase string) bool {
	stem := strings.TrimSuffix(lowerBase, path.Ext(lowerBase))
	if utf8.RuneCountInString(stem) < 10 {
		return false
	}
	hasLetterOrCJK := false
	for _, r := range stem {
		if unicode.IsLetter(r) {
			hasLetterOrCJK = true
			break
		}
	}
	return hasLetterOrCJK
}

func normalizeSyncTitle(s string) string {
	s = strings.ToLower(strings.TrimSpace(s))
	if s == "" {
		return ""
	}
	var b strings.Builder
	b.Grow(len(s))
	for _, r := range s {
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			b.WriteRune(r)
		}
	}
	return b.String()
}

func indexSyncTitle(byTitleYear, byTitle map[string][]watchSyncMatch, title, year string, m watchSyncMatch) {
	nt := normalizeSyncTitle(title)
	if nt == "" {
		return
	}
	byTitle[nt] = appendUniqueSyncMatch(byTitle[nt], m)
	if yr := strings.TrimSpace(year); yr != "" {
		key := nt + "|" + yr
		byTitleYear[key] = appendUniqueSyncMatch(byTitleYear[key], m)
	}
}

func appendUniqueSyncMatch(list []watchSyncMatch, m watchSyncMatch) []watchSyncMatch {
	for _, existing := range list {
		if existing.itemID == m.itemID {
			return list
		}
	}
	return append(list, m)
}

func uniqueMatch(list []watchSyncMatch) (watchSyncMatch, bool) {
	if len(list) == 1 {
		return list[0], true
	}
	if len(list) > 1 {
		firstID := list[0].itemID
		for _, m := range list[1:] {
			if m.itemID != firstID {
				return watchSyncMatch{}, false
			}
		}
		return list[0], true
	}
	return watchSyncMatch{}, false
}

func matchByTitle(byTitleYear, byTitle map[string][]watchSyncMatch, title, origTitle, year string) (watchSyncMatch, bool) {
	yr := strings.TrimSpace(year)
	for _, candidate := range []string{title, origTitle} {
		nt := normalizeSyncTitle(candidate)
		if nt == "" {
			continue
		}
		if yr != "" {
			if m, ok := uniqueMatch(byTitleYear[nt+"|"+yr]); ok {
				return m, true
			}
		}
		if m, ok := uniqueMatch(byTitle[nt]); ok {
			return m, true
		}
	}
	return watchSyncMatch{}, false
}

func firstNonEmptyStr(vals ...string) string {
	for _, v := range vals {
		if s := strings.TrimSpace(v); s != "" {
			return s
		}
	}
	return ""
}

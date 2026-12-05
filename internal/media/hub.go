package media

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"sort"
	"strings"
	"sync"
	"time"

	"velabox/internal/model"
	"velabox/internal/store"
)

const (
	smartCol4K        = "smart:4k"
	smartColTopRated  = "smart:top_rated"
	smartColUnwatched = "smart:unwatched"
	smartColLargest   = "smart:largest"
)

type cachedMediaHub struct {
	storeGen uint64
	localGen uint64
	hub      model.MediaHubResponse
}

type mediaHubFlight struct {
	done     chan struct{}
	storeGen uint64
	localGen uint64
	hub      *model.MediaHubResponse
	err      error
}

type cachedMediaCollections struct {
	storeGen uint64
	localGen uint64
	items    []model.MediaCollection
}

type cachedMediaLibraries struct {
	ready    bool
	storeGen uint64
	items    []model.MediaLibrary
}

type cachedMediaStats struct {
	storeGen uint64
	stats    model.MediaStats
}

func cloneHubResponse(src model.MediaHubResponse) *model.MediaHubResponse {
	cp := src
	cp.Hero = append([]model.MediaItem(nil), src.Hero...)
	cp.ContinueWatching = append([]model.MediaItem(nil), src.ContinueWatching...)
	cp.NextUp = append([]model.MediaItem(nil), src.NextUp...)
	cp.RecentlyAdded = append([]model.MediaItem(nil), src.RecentlyAdded...)
	cp.TopRated = append([]model.MediaItem(nil), src.TopRated...)
	cp.Watchlist = append([]model.MediaItem(nil), src.Watchlist...)
	cp.Collections = append([]model.MediaCollection(nil), src.Collections...)
	return &cp
}

// ListLibraries returns all configured media libraries with aggregated stats, cached in memory
// and automatically invalidated on every SQLite media write via MediaWriteGen.
func (s *Service) ListLibraries() ([]model.MediaLibrary, error) {
	if s == nil || s.store == nil {
		return nil, errors.New("media service store unavailable")
	}
	gen := s.store.MediaWriteGen()

	s.readCacheMu.RLock()
	if s.librariesCache.ready && s.librariesCache.storeGen == gen {
		out := append([]model.MediaLibrary(nil), s.librariesCache.items...)
		s.readCacheMu.RUnlock()
		return out, nil
	}
	s.readCacheMu.RUnlock()

	libs, err := s.store.ListMediaLibraries()
	if err != nil {
		return nil, err
	}
	if s.store.MediaWriteGen() == gen {
		s.readCacheMu.Lock()
		s.librariesCache = cachedMediaLibraries{
			ready:    true,
			storeGen: gen,
			items:    append([]model.MediaLibrary(nil), libs...),
		}
		s.readCacheMu.Unlock()
	}
	return libs, nil
}

// GetStats returns aggregate library statistics for profileID, cached in memory
// and automatically invalidated on every SQLite media write via MediaWriteGen.
func (s *Service) GetStats(profileID string) (model.MediaStats, error) {
	if s == nil || s.store == nil {
		return model.MediaStats{}, errors.New("media service store unavailable")
	}
	pid := normalizeProfileID(profileID)
	gen := s.store.MediaWriteGen()

	s.readCacheMu.RLock()
	if entry, ok := s.statsCache[pid]; ok && entry.storeGen == gen {
		st := entry.stats
		s.readCacheMu.RUnlock()
		return st, nil
	}
	s.readCacheMu.RUnlock()

	st, err := s.store.GetMediaStats(pid)
	if err != nil {
		return model.MediaStats{}, err
	}
	if s.store.MediaWriteGen() == gen {
		s.readCacheMu.Lock()
		if s.statsCache == nil {
			s.statsCache = make(map[string]cachedMediaStats)
		}
		s.statsCache[pid] = cachedMediaStats{storeGen: gen, stats: st}
		s.readCacheMu.Unlock()
	}
	return st, nil
}

// GetHub aggregates the VelaCinema Home Hub payload for profileID:
// profile, library stats, capabilities, scan status, Hero banner (up to 5),
// Continue Watching (12), Next Up (12), Recently Added (20), Top Rated (16),
// Watchlist/Favorites (16), and Collections (persisted + 4 Smart Collections).
// Results are cached in memory per profile and automatically invalidated by SQLite
// MediaWriteGen and buffered watch-progress updates, with singleflight coalescing and
// parallel SQLite reader-pool queries on cache miss.
func (s *Service) GetHub(ctx context.Context, profileID string) (*model.MediaHubResponse, error) {
	if s == nil || s.store == nil {
		return nil, errors.New("media service store unavailable")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	pid := normalizeProfileID(profileID)
	storeGen := s.store.MediaWriteGen()
	localGen := s.localHubGen.Load()

	decorateLive := func(base model.MediaHubResponse) *model.MediaHubResponse {
		out := cloneHubResponse(base)
		enabled := false
		if s.cfgMgr != nil {
			enabled = s.cfgMgr.ReadOnly().Media.Enabled
		}
		out.Enabled = enabled
		out.Capabilities = s.Capabilities()
		out.ScanStatus = s.GetScanStatus()
		return out
	}

	s.readCacheMu.RLock()
	if entry, ok := s.hubCache[pid]; ok && entry.storeGen == storeGen && entry.localGen == localGen {
		base := entry.hub
		s.readCacheMu.RUnlock()
		return decorateLive(base), nil
	}
	s.readCacheMu.RUnlock()

	s.readCacheMu.Lock()
	if entry, ok := s.hubCache[pid]; ok && entry.storeGen == storeGen && entry.localGen == localGen {
		base := entry.hub
		s.readCacheMu.Unlock()
		return decorateLive(base), nil
	}
	if f := s.hubFlights[pid]; f != nil && f.storeGen == storeGen && f.localGen == localGen {
		s.readCacheMu.Unlock()
		select {
		case <-f.done:
			if f.err != nil {
				return nil, f.err
			}
			return decorateLive(*f.hub), nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if s.hubFlights == nil {
		s.hubFlights = make(map[string]*mediaHubFlight)
	}
	f := &mediaHubFlight{
		done:     make(chan struct{}),
		storeGen: storeGen,
		localGen: localGen,
	}
	s.hubFlights[pid] = f
	s.readCacheMu.Unlock()

	go func() {
		hub, err := s.buildHubData(pid)
		s.readCacheMu.Lock()
		f.hub = hub
		f.err = err
		if err == nil && hub != nil && s.store.MediaWriteGen() == storeGen && s.localHubGen.Load() == localGen {
			if s.hubCache == nil {
				s.hubCache = make(map[string]cachedMediaHub)
			}
			s.hubCache[pid] = cachedMediaHub{
				storeGen: storeGen,
				localGen: localGen,
				hub:      *hub,
			}
		}
		if s.hubFlights[pid] == f {
			delete(s.hubFlights, pid)
		}
		close(f.done)
		s.readCacheMu.Unlock()
	}()

	select {
	case <-f.done:
		if f.err != nil {
			return nil, f.err
		}
		return decorateLive(*f.hub), nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (s *Service) buildHubData(profileID string) (*model.MediaHubResponse, error) {
	profile, err := s.resolveProfile(profileID)
	if err != nil {
		return nil, err
	}

	var (
		wg               sync.WaitGroup
		stats            model.MediaStats
		statsErr         error
		continueWatching []model.MediaItem
		cwErr            error
		nextUp           []model.MediaItem
		nuErr            error
		recentlyAdded    []model.MediaItem
		raErr            error
		topRated         []model.MediaItem
		trErr            error
		watchlist        []model.MediaItem
		wlErr            error
		collections      []model.MediaCollection
		colErr           error
	)

	wg.Add(7)
	go func() {
		defer wg.Done()
		stats, statsErr = s.GetStats(profile.ID)
	}()
	go func() {
		defer wg.Done()
		continueWatching, cwErr = s.store.ListContinueWatching(profile.ID, 12)
	}()
	go func() {
		defer wg.Done()
		nextUp, nuErr = s.store.ListNextUp(profile.ID, 12)
	}()
	go func() {
		defer wg.Done()
		recentlyAdded, raErr = s.store.ListRecentlyAdded(profile.ID, 20)
	}()
	go func() {
		defer wg.Done()
		topRated, trErr = s.store.ListTopRated(profile.ID, 16)
	}()
	go func() {
		defer wg.Done()
		watchlist, wlErr = s.store.ListWatchlistAndFavorites(profile.ID, 16)
	}()
	go func() {
		defer wg.Done()
		collections, colErr = s.ListCollections(profile.ID)
	}()
	wg.Wait()

	for _, qErr := range []error{statsErr, cwErr, nuErr, raErr, trErr, wlErr, colErr} {
		if qErr != nil {
			return nil, qErr
		}
	}

	s.overlayPendingWatchStates(profile.ID, continueWatching)
	s.overlayPendingWatchStates(profile.ID, nextUp)
	s.overlayPendingWatchStates(profile.ID, recentlyAdded)
	s.overlayPendingWatchStates(profile.ID, topRated)
	s.overlayPendingWatchStates(profile.ID, watchlist)

	hero := s.selectHeroItems(profile.ID, topRated, recentlyAdded, 5)

	return &model.MediaHubResponse{
		Profile:          profile,
		Stats:            stats,
		Hero:             nonNilItems(hero),
		ContinueWatching: nonNilItems(continueWatching),
		NextUp:           nonNilItems(nextUp),
		RecentlyAdded:    nonNilItems(recentlyAdded),
		TopRated:         nonNilItems(topRated),
		Watchlist:        nonNilItems(watchlist),
		Collections:      nonNilCollections(collections),
	}, nil
}

func (s *Service) resolveProfile(profileID string) (model.MediaProfile, error) {
	pid := normalizeProfileID(profileID)
	profiles, err := s.store.ListMediaProfiles()
	if err != nil {
		return model.MediaProfile{}, err
	}
	for _, p := range profiles {
		if p.ID == pid {
			return p, nil
		}
	}
	return s.store.EnsureDefaultMediaProfile()
}

func (s *Service) selectHeroItems(profileID string, topRated, recentlyAdded []model.MediaItem, limit int) []model.MediaItem {
	if limit <= 0 {
		return []model.MediaItem{}
	}
	seen := make(map[string]struct{}, len(topRated)+len(recentlyAdded))
	candidates := make([]model.MediaItem, 0, len(topRated)+len(recentlyAdded))
	addList := func(list []model.MediaItem) {
		for _, it := range list {
			if it.ItemType != "movie" && it.ItemType != "series" {
				continue
			}
			if _, ok := seen[it.ID]; ok {
				continue
			}
			seen[it.ID] = struct{}{}
			candidates = append(candidates, it)
		}
	}
	addList(topRated)
	addList(recentlyAdded)

	if len(candidates) < limit {
		if extra, _, err := s.store.QueryMediaItems(store.MediaItemQuery{
			Sort:      "rating_desc",
			ProfileID: profileID,
			Limit:     20,
			SkipCount: true,
		}); err == nil {
			addList(extra)
		}
	}

	sort.SliceStable(candidates, func(i, j int) bool {
		bi := strings.TrimSpace(candidates[i].BackdropPath) != ""
		bj := strings.TrimSpace(candidates[j].BackdropPath) != ""
		if bi != bj {
			return bi
		}
		pi := strings.TrimSpace(candidates[i].PosterPath) != ""
		pj := strings.TrimSpace(candidates[j].PosterPath) != ""
		if pi != pj {
			return pi
		}
		if candidates[i].Rating != candidates[j].Rating {
			return candidates[i].Rating > candidates[j].Rating
		}
		if !candidates[i].AddedAt.Equal(candidates[j].AddedAt) {
			return candidates[i].AddedAt.After(candidates[j].AddedAt)
		}
		return candidates[i].ID < candidates[j].ID
	})

	if len(candidates) > limit {
		candidates = candidates[:limit]
	}
	return candidates
}

// GetDetail returns full item details including files, subtitles, markers, watch state,
// series seasons/episodes/next_episode, external player deep links, and up to 8 related items.
func (s *Service) GetDetail(ctx context.Context, itemID, profileID, baseURL string) (*model.MediaDetailResponse, error) {
	if s == nil || s.store == nil {
		return nil, errors.New("media service store unavailable")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	profileID = normalizeProfileID(profileID)
	itemID = strings.TrimSpace(itemID)
	if itemID == "" {
		return nil, errors.New("item id is required")
	}

	item, err := s.store.GetMediaItem(itemID, profileID)
	if err != nil {
		return nil, err
	}
	s.overlayPendingWatchState(profileID, item)

	resp := &model.MediaDetailResponse{
		Item: *item,
	}

	switch item.ItemType {
	case "series":
		seasons, sErr := s.store.ListMediaChildren(item.ID, "season", profileID)
		if sErr != nil {
			return nil, sErr
		}
		episodes, eErr := s.store.ListSeriesEpisodes(item.ID, profileID)
		if eErr != nil {
			return nil, eErr
		}
		s.overlayPendingWatchStates(profileID, episodes)
		resp.Seasons = seasons
		resp.Episodes = episodes
		resp.NextEpisode = pickPlayableSeriesEpisode(episodes)

		if resp.NextEpisode != nil {
			resp.ExternalPlayers = s.buildExternalPlayersForEpisode(resp.NextEpisode, episodes, profileID, baseURL)
		}

	case "season":
		episodes, eErr := s.store.ListMediaChildren(item.ID, "episode", profileID)
		if eErr != nil {
			return nil, eErr
		}
		s.overlayPendingWatchStates(profileID, episodes)
		resp.Episodes = episodes
		resp.NextEpisode = pickPlayableSeriesEpisode(episodes)
		if resp.NextEpisode != nil {
			resp.ExternalPlayers = s.buildExternalPlayersForEpisode(resp.NextEpisode, episodes, profileID, baseURL)
		}

	case "episode":
		item.Files = s.filterLiveFilesOnAccess(item.Files)
		resp.Item.Files = item.Files
		var seriesEps []model.MediaItem
		if item.SeriesID != "" {
			if eps, eErr := s.store.ListSeriesEpisodes(item.SeriesID, profileID); eErr == nil {
				s.overlayPendingWatchStates(profileID, eps)
				seriesEps = eps
				resp.NextEpisode = findNextEpisodeAfter(eps, item.ID, item.SeasonNumber, item.EpisodeNumber)
			}
		}
		if len(item.Files) > 0 {
			if playInfo, pErr := s.buildPlayInfoForLoadedItem(item, seriesEps, "", profileID, baseURL); pErr == nil && playInfo != nil {
				resp.ExternalPlayers = playInfo.ExternalPlayers
			}
		}

	default: // movie, video
		item.Files = s.filterLiveFilesOnAccess(item.Files)
		resp.Item.Files = item.Files
		if len(item.Files) > 0 {
			if playInfo, pErr := s.buildPlayInfoForLoadedItem(item, nil, "", profileID, baseURL); pErr == nil && playInfo != nil {
				resp.ExternalPlayers = playInfo.ExternalPlayers
			}
		}
	}

	resp.Related = s.findRelatedItems(item, profileID, 8)
	return resp, nil
}

// buildExternalPlayersForEpisode constructs external player deep links for an already-loaded
// episode summary without re-querying GetMediaItem or ListSeriesEpisodes.
func (s *Service) buildExternalPlayersForEpisode(ep *model.MediaItem, preloadedEps []model.MediaItem, profileID, baseURL string) []model.MediaExternalPlayerLink {
	if s == nil || s.store == nil || ep == nil {
		return nil
	}
	epCopy := *ep
	if len(epCopy.Files) == 0 {
		files, err := s.store.ListMediaFilesByItem(epCopy.ID)
		if err != nil || len(files) == 0 {
			return nil
		}
		epCopy.Files = files
	}
	if len(epCopy.Subtitles) == 0 {
		selected := epCopy.Files[0]
		if epCopy.WatchState != nil && strings.TrimSpace(epCopy.WatchState.FileID) != "" {
			for _, f := range epCopy.Files {
				if f.ID == epCopy.WatchState.FileID {
					selected = f
					break
				}
			}
		}
		if subs, err := s.store.ListMediaSubtitles(selected.ID); err == nil && len(subs) > 0 {
			epCopy.Subtitles = subs
		}
	}
	playInfo, err := s.buildPlayInfoForLoadedItem(&epCopy, preloadedEps, "", profileID, baseURL)
	if err != nil || playInfo == nil {
		return nil
	}
	return playInfo.ExternalPlayers
}

func (s *Service) findRelatedItems(item *model.MediaItem, profileID string, limit int) []model.MediaItem {
	if s == nil || s.store == nil || item == nil || limit <= 0 {
		return nil
	}

	excludeIDs := map[string]struct{}{item.ID: {}}
	genres := item.Genres
	collectionTMDBID := strings.TrimSpace(item.CollectionTMDBID)

	if (item.ItemType == "episode" || item.ItemType == "season") && item.SeriesID != "" {
		excludeIDs[item.SeriesID] = struct{}{}
		if len(genres) == 0 || collectionTMDBID == "" {
			if ser, err := s.store.GetMediaItem(item.SeriesID, profileID); err == nil && ser != nil {
				if len(genres) == 0 {
					genres = ser.Genres
				}
				if collectionTMDBID == "" {
					collectionTMDBID = strings.TrimSpace(ser.CollectionTMDBID)
				}
			}
		}
	}

	out := make([]model.MediaItem, 0, limit)
	appendUnique := func(candidates []model.MediaItem) {
		for _, cand := range candidates {
			if len(out) >= limit {
				return
			}
			if _, skip := excludeIDs[cand.ID]; skip {
				continue
			}
			if cand.ItemType != "movie" && cand.ItemType != "series" && cand.ItemType != "video" {
				continue
			}
			excludeIDs[cand.ID] = struct{}{}
			out = append(out, cand)
		}
	}

	// 1. Same TMDB movie collection first.
	if collectionTMDBID != "" {
		if colItems, err := s.store.ListMediaCollectionItems("tmdb-set-"+collectionTMDBID, profileID); err == nil {
			appendUnique(colItems)
		}
	}

	// 2. Shared genres ordered by rating.
	for _, g := range genres {
		if len(out) >= limit {
			break
		}
		g = strings.TrimSpace(g)
		if g == "" {
			continue
		}
		if matches, _, err := s.store.QueryMediaItems(store.MediaItemQuery{
			Genre:     g,
			Sort:      "rating_desc",
			ProfileID: profileID,
			Limit:     limit + 4,
			SkipCount: true,
		}); err == nil {
			appendUnique(matches)
		}
	}

	if len(out) == 0 {
		return nil
	}
	return out
}

// QueryItems delegates filtered, sorted, paginated library browsing to SQLite.
func (s *Service) QueryItems(q store.MediaItemQuery) ([]model.MediaItem, int, error) {
	if s == nil || s.store == nil {
		return nil, 0, errors.New("media service store unavailable")
	}
	q.ProfileID = normalizeProfileID(q.ProfileID)
	items, total, err := s.store.QueryMediaItems(q)
	if err != nil {
		return nil, 0, err
	}
	s.overlayPendingWatchStates(q.ProfileID, items)
	return items, total, nil
}

// ---------- Collections & Plex-Style Smart Collections ----------

// ListCollections returns all persisted collections (manual, tmdb_set) plus the 4 dynamic
// Smart Collections (4K, Top Rated 8.0+, Unwatched, Largest Top 20), executing independent
// queries concurrently on the SQLite reader pool and caching by MediaWriteGen.
func (s *Service) ListCollections(profileID string) ([]model.MediaCollection, error) {
	if s == nil || s.store == nil {
		return nil, errors.New("media service store unavailable")
	}
	profileID = normalizeProfileID(profileID)
	storeGen := s.store.MediaWriteGen()
	localGen := s.localHubGen.Load()

	s.readCacheMu.RLock()
	if entry, ok := s.collectionsCache[profileID]; ok && entry.storeGen == storeGen && entry.localGen == localGen {
		out := append([]model.MediaCollection(nil), entry.items...)
		s.readCacheMu.RUnlock()
		return out, nil
	}
	s.readCacheMu.RUnlock()

	smartIDs := []string{smartCol4K, smartColTopRated, smartColUnwatched, smartColLargest}
	var (
		wg         sync.WaitGroup
		persisted  []model.MediaCollection
		persistErr error
		smartCols  = make([]*model.MediaCollection, len(smartIDs))
		smartErrs  = make([]error, len(smartIDs))
	)

	wg.Add(1 + len(smartIDs))
	go func() {
		defer wg.Done()
		persisted, persistErr = s.store.ListMediaCollections()
	}()
	for idx, sid := range smartIDs {
		idx, sid := idx, sid
		go func() {
			defer wg.Done()
			smartCols[idx], smartErrs[idx] = s.evaluateSmartCollection(sid, profileID, false)
		}()
	}
	wg.Wait()

	if persistErr != nil {
		return nil, persistErr
	}
	for _, sErr := range smartErrs {
		if sErr != nil {
			return nil, sErr
		}
	}

	out := make([]model.MediaCollection, 0, len(persisted)+len(smartIDs))
	out = append(out, persisted...)
	for _, col := range smartCols {
		if col != nil {
			out = append(out, *col)
		}
	}

	if s.store.MediaWriteGen() == storeGen && s.localHubGen.Load() == localGen {
		s.readCacheMu.Lock()
		if s.collectionsCache == nil {
			s.collectionsCache = make(map[string]cachedMediaCollections)
		}
		s.collectionsCache[profileID] = cachedMediaCollections{
			storeGen: storeGen,
			localGen: localGen,
			items:    append([]model.MediaCollection(nil), out...),
		}
		s.readCacheMu.Unlock()
	}
	return out, nil
}

// GetCollection returns a single persisted or smart collection populated with its member items.
func (s *Service) GetCollection(id, profileID string) (*model.MediaCollection, error) {
	if s == nil || s.store == nil {
		return nil, errors.New("media service store unavailable")
	}
	id = strings.TrimSpace(id)
	if id == "" {
		return nil, sql.ErrNoRows
	}
	profileID = normalizeProfileID(profileID)

	if strings.HasPrefix(id, "smart:") {
		return s.evaluateSmartCollection(id, profileID, true)
	}

	found, err := s.store.GetMediaCollectionRaw(id)
	if err != nil {
		return nil, err
	}

	items, err := s.store.ListMediaCollectionItems(id, profileID)
	if err != nil {
		return nil, err
	}
	s.overlayPendingWatchStates(profileID, items)
	found.Items = nonNilItems(items)
	found.ItemCount = len(items)
	populateCollectionArtFromItems(found, items)
	return found, nil
}

func (s *Service) evaluateSmartCollection(id, profileID string, includeItems bool) (*model.MediaCollection, error) {
	now := time.Now().UTC()
	fetchLimit := 200
	skipEnrich := false
	if !includeItems {
		fetchLimit = 1
		skipEnrich = true
	}

	var col model.MediaCollection
	var items []model.MediaItem
	var count int

	switch id {
	case smartCol4K:
		res, total, err := s.store.QueryMediaItems(store.MediaItemQuery{
			Resolution: "4k",
			Sort:       "added_desc",
			ProfileID:  profileID,
			Limit:      fetchLimit,
			SkipEnrich: skipEnrich,
		})
		if err != nil {
			return nil, err
		}
		col = model.MediaCollection{
			ID:        smartCol4K,
			Name:      "4K 超清影院",
			Kind:      "smart",
			RuleJSON:  `{"resolution":"4k","sort":"added_desc"}`,
			Overview:  "自动聚合库内所有 4K / 2160p 超高清影片与剧集",
			UpdatedAt: now,
		}
		items = res
		count = total

	case smartColTopRated:
		res, total, err := s.store.QueryMediaItems(store.MediaItemQuery{
			MinRating:  8.0,
			Sort:       "rating_desc",
			ProfileID:  profileID,
			Limit:      fetchLimit,
			SkipEnrich: skipEnrich,
		})
		if err != nil {
			return nil, err
		}
		col = model.MediaCollection{
			ID:        smartColTopRated,
			Name:      "高分必看 (8.0+)",
			Kind:      "smart",
			RuleJSON:  `{"min_rating":8.0,"sort":"rating_desc"}`,
			Overview:  "精选评分达到 8.0 及以上的高分影片与剧集",
			UpdatedAt: now,
		}
		items = res
		count = total

	case smartColUnwatched:
		res, total, err := s.store.QueryMediaItems(store.MediaItemQuery{
			WatchFilter: "unwatched",
			Sort:        "added_desc",
			ProfileID:   profileID,
			Limit:       fetchLimit,
			SkipEnrich:  skipEnrich,
		})
		if err != nil {
			return nil, err
		}
		col = model.MediaCollection{
			ID:        smartColUnwatched,
			Name:      "尚未观看",
			Kind:      "smart",
			RuleJSON:  `{"watch_filter":"unwatched","sort":"added_desc"}`,
			Overview:  "当前档案下尚未观看的电影与剧集",
			UpdatedAt: now,
		}
		items = res
		count = total

	case smartColLargest:
		largestLimit := 20
		if !includeItems {
			largestLimit = 1
		}
		res, total, err := s.store.QueryMediaItems(store.MediaItemQuery{
			Sort:       "size_desc",
			ProfileID:  profileID,
			Limit:      largestLimit,
			SkipEnrich: skipEnrich,
		})
		if err != nil {
			return nil, err
		}
		col = model.MediaCollection{
			ID:        smartColLargest,
			Name:      "大体积占用 Top 20",
			Kind:      "smart",
			RuleJSON:  `{"sort":"size_desc","limit":20}`,
			Overview:  "按磁盘空间占用排序的前 20 部影片与剧集",
			UpdatedAt: now,
		}
		items = res
		if total > 20 {
			count = 20
		} else {
			count = total
		}

	default:
		return nil, sql.ErrNoRows
	}

	if includeItems {
		s.overlayPendingWatchStates(profileID, items)
	}
	col.ItemCount = count
	populateCollectionArtFromItems(&col, items)
	if includeItems {
		col.Items = nonNilItems(items)
	}
	return &col, nil
}

func populateCollectionArtFromItems(col *model.MediaCollection, items []model.MediaItem) {
	if col == nil || len(items) == 0 {
		return
	}
	for _, it := range items {
		if col.PosterPath == "" && strings.TrimSpace(it.PosterPath) != "" {
			col.PosterPath = it.PosterPath
		}
		if col.BackdropPath == "" && strings.TrimSpace(it.BackdropPath) != "" {
			col.BackdropPath = it.BackdropPath
		}
		if col.PosterPath != "" && col.BackdropPath != "" {
			break
		}
	}
}

// SaveCollection creates or updates a manual collection and optionally replaces its member items.
func (s *Service) SaveCollection(c *model.MediaCollection, itemIDs []string) (*model.MediaCollection, error) {
	if s == nil || s.store == nil {
		return nil, errors.New("media service store unavailable")
	}
	if c == nil {
		return nil, errors.New("collection is nil")
	}
	c.ID = strings.TrimSpace(c.ID)
	c.Name = strings.TrimSpace(c.Name)
	if strings.HasPrefix(c.ID, "smart:") {
		return nil, errors.New("cannot modify built-in smart collection")
	}
	if c.Name == "" {
		return nil, errors.New("collection name is required")
	}
	if c.ID == "" {
		c.ID = "col_" + randomIDHex(8)
	}
	if strings.TrimSpace(c.Kind) == "" {
		c.Kind = "manual"
	}
	if err := s.store.UpsertMediaCollection(c); err != nil {
		return nil, err
	}
	if itemIDs != nil {
		if err := s.store.SetMediaCollectionItems(c.ID, itemIDs); err != nil {
			return nil, err
		}
	}
	return s.GetCollection(c.ID, "default")
}

// DeleteCollection removes a persisted collection (smart collections cannot be deleted).
func (s *Service) DeleteCollection(id string) error {
	if s == nil || s.store == nil {
		return errors.New("media service store unavailable")
	}
	id = strings.TrimSpace(id)
	if strings.HasPrefix(id, "smart:") {
		return errors.New("cannot delete built-in smart collection")
	}
	return s.store.DeleteMediaCollection(id)
}

// ---------- Profiles ----------

// ListProfiles returns all family viewing profiles, ensuring the default profile exists.
func (s *Service) ListProfiles() ([]model.MediaProfile, error) {
	if s == nil || s.store == nil {
		return nil, errors.New("media service store unavailable")
	}
	profiles, err := s.store.ListMediaProfiles()
	if err != nil {
		return nil, err
	}
	if len(profiles) == 0 {
		def, dErr := s.store.EnsureDefaultMediaProfile()
		if dErr != nil {
			return nil, dErr
		}
		return []model.MediaProfile{def}, nil
	}
	return profiles, nil
}

// SaveProfile creates or updates a family viewing profile.
func (s *Service) SaveProfile(p *model.MediaProfile) (*model.MediaProfile, error) {
	if s == nil || s.store == nil {
		return nil, errors.New("media service store unavailable")
	}
	if p == nil {
		return nil, errors.New("profile is nil")
	}
	p.ID = strings.TrimSpace(p.ID)
	p.Name = strings.TrimSpace(p.Name)
	if p.Name == "" {
		return nil, errors.New("profile name is required")
	}
	if p.ID == "" {
		p.ID = "prof_" + randomIDHex(6)
	}
	if err := s.store.SaveMediaProfile(p); err != nil {
		return nil, err
	}
	cp := *p
	return &cp, nil
}

// DeleteProfile deletes a non-default viewing profile and its watch history.
func (s *Service) DeleteProfile(id string) error {
	if s == nil || s.store == nil {
		return errors.New("media service store unavailable")
	}
	return s.store.DeleteMediaProfile(id)
}

func randomIDHex(nBytes int) string {
	b := make([]byte, nBytes)
	if _, err := rand.Read(b); err != nil {
		return shortHash(time.Now().UTC().String())
	}
	return hex.EncodeToString(b)
}

func nonNilItems(in []model.MediaItem) []model.MediaItem {
	if in == nil {
		return []model.MediaItem{}
	}
	return in
}

func nonNilCollections(in []model.MediaCollection) []model.MediaCollection {
	if in == nil {
		return []model.MediaCollection{}
	}
	return in
}

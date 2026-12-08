package media

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"velabox/internal/ai"
	"velabox/internal/applog"
	"velabox/internal/model"
	"velabox/internal/store"
)

var (
	supportedVideoExts = map[string]bool{
		".mkv":  true,
		".mp4":  true,
		".m4v":  true,
		".mov":  true,
		".webm": true,
		".ts":   true,
		".m2ts": true,
		".avi":  true,
		".flv":  true,
		".wmv":  true,
		".rmvb": true,
	}

	knownSecondaryCategoryDirs = map[string]bool{
		"华语电影": true, "外语电影": true, "动画电影": true, "演唱会": true,
		"国产剧": true, "欧美剧": true, "日韩剧": true, "港台剧": true, "纪录片": true,
		"儿童": true, "综艺": true, "短剧": true, "未分类": true, "国漫": true, "动漫": true,
		"movies": true, "movie": true, "tv": true, "tvshows": true,
		"anime": true, "education": true, "videos": true, "video": true,
	}

	sharedRootCategoryOwnership = map[string]string{
		// Movies
		"华语电影": "lib-movies", "外语电影": "lib-movies", "动画电影": "lib-movies",
		"演唱会": "lib-movies", "电影": "lib-movies", "movies": "lib-movies",
		"movie": "lib-movies", "films": "lib-movies",
		// TV & Shows
		"国产剧": "lib-tv", "欧美剧": "lib-tv", "日韩剧": "lib-tv", "港台剧": "lib-tv",
		"纪录片": "lib-tv", "儿童": "lib-tv", "综艺": "lib-tv", "短剧": "lib-tv",
		"未分类": "lib-tv", "剧集": "lib-tv", "电视剧": "lib-tv",
		"tv": "lib-tv", "tvshows": "lib-tv", "series": "lib-tv",
		// Anime
		"动漫": "lib-anime", "国漫": "lib-anime", "日漫": "lib-anime",
		"番剧": "lib-anime", "动画": "lib-anime", "anime": "lib-anime",
	}

	reScannerSeasonDir   = regexp.MustCompile(`(?i)^(?:season[\s._-]*0*(\d+)|s0*(\d+)|specials|第\s*0*(\d+)\s*季)$`)
	reScannerParenYear   = regexp.MustCompile(`[\(\[（【]((?:19|20)\d{2})[\)\]）】]`)
	reScannerTechSuffix  = regexp.MustCompile(`(?i)(?:[\s._\-]+(?:4k|2160p|1440p|1080[pi]|720p|576p|480p|uhd|hdr\d*\+?|dv|dovi|hlg|remux|blu-?ray|bdrip|web-?dl|web-?rip|hdtv|x264|x265|h\.?264|h\.?265|hevc|avc|av1|aac|flac|dts|truehd|atmos|10bit|8bit|director'?s?\s*cut|extended|imax|unrated|repack|proper))+$`)
	reScannerJunkToken   = regexp.MustCompile(`(?i)(?:^|[\s._\-\[\(])(sample|trailer|trailers|ncop\d*|nced\d*)(?:$|[\s._\-\]\)])`)
	reScannerEpisodeHint = regexp.MustCompile(`(?i)(?:^|[\s._\-\[\(])(?:S(\d{1,2})[\s._-]*EP?(\d{1,4})|EP?(\d{2,4})|(\d{1,2})x(\d{2,4}))(?:$|[\s._\-\]\)\[\(])`)
	rePlaceholderEpTitle = regexp.MustCompile(`(?i)^(?:第\s*\d+\s*集|episode\s*\d+|s\d{1,2}e\d{1,4})$`)
	rePlaceholderSeTitle = regexp.MustCompile(`(?i)^(?:第\s*\d+\s*季|season\s*\d+|特别篇|specials)$`)
)

// ---------- Library Configuration Sync ----------

func (s *Service) buildConfiguredLibraries() []model.MediaLibrary {
	if s == nil || s.cfgMgr == nil {
		return nil
	}
	cfg := s.cfgMgr.ReadOnly()
	writeNFO := cfg.Media.WriteNFO

	var libs []model.MediaLibrary
	addStd := func(id, name, mediaType, rawPath string) {
		p := strings.TrimSpace(rawPath)
		if p == "" {
			return
		}
		libs = append(libs, model.MediaLibrary{
			ID:        id,
			Name:      name,
			MediaType: mediaType,
			Paths:     []string{filepath.Clean(p)},
			Enabled:   true,
			WriteNFO:  writeNFO,
		})
	}

	addStd("lib-movies", "电影", "movie", cfg.Organizer.MoviePath)
	addStd("lib-tv", "剧集", "tv", cfg.Organizer.TVPath)
	addStd("lib-anime", "动漫", "anime", cfg.Organizer.AnimePath)
	addStd("lib-education", "教育", "education", cfg.Organizer.EducationPath)

	// When MoviePath/TVPath/AnimePath point to the SAME shared root (common with
	// EnableSecondaryCategory=true, e.g. /mnt containing /mnt/华语电影, /mnt/国产剧, /mnt/动漫),
	// auto-partition secondary-category subdirectories across standard libraries so the shared
	// root is never scanned 2-3x or cross-classified as duplicate movies & shows.
	libs = partitionSharedStandardLibraries(libs, cfg.Organizer.EducationPath, cfg.Organizer.UnknownPath, cfg.Organizer.QuarantineDir)

	seenIDs := make(map[string]bool, len(libs))
	for _, l := range libs {
		seenIDs[l.ID] = true
	}

	for _, cl := range cfg.Media.CustomLibraries {
		var cleanPaths []string
		for _, rp := range cl.Paths {
			if p := strings.TrimSpace(rp); p != "" {
				cleanPaths = append(cleanPaths, filepath.Clean(p))
			}
		}
		if len(cleanPaths) == 0 {
			continue
		}
		id := strings.TrimSpace(cl.ID)
		if id == "" {
			id = "lib-custom-" + shortHash(cl.Name+"|"+strings.Join(cleanPaths, ","))
		}
		if seenIDs[id] {
			continue
		}
		seenIDs[id] = true

		name := strings.TrimSpace(cl.Name)
		if name == "" {
			name = filepath.Base(cleanPaths[0])
		}
		mt := strings.ToLower(strings.TrimSpace(cl.MediaType))
		if mt == "" {
			mt = "mixed"
		}
		libs = append(libs, model.MediaLibrary{
			ID:        id,
			Name:      name,
			MediaType: mt,
			Paths:     cleanPaths,
			Enabled:   cl.Enabled,
			WriteNFO:  writeNFO,
		})
	}
	return libs
}

func isStandardLibraryID(id string) bool {
	switch strings.TrimSpace(id) {
	case "lib-movies", "lib-tv", "lib-anime", "lib-education":
		return true
	default:
		return false
	}
}

func partitionSharedStandardLibraries(libs []model.MediaLibrary, eduPath, unknownPath, quarantineDir string) []model.MediaLibrary {
	// Count how many of lib-movies / lib-tv / lib-anime share each cleaned root path.
	sharedMembers := make(map[string][]int)
	for i := range libs {
		switch libs[i].ID {
		case "lib-movies", "lib-tv", "lib-anime":
			if len(libs[i].Paths) == 1 {
				root := filepath.Clean(libs[i].Paths[0])
				sharedMembers[root] = append(sharedMembers[root], i)
			}
		}
	}

	cleanEdu := ""
	if p := strings.TrimSpace(eduPath); p != "" {
		cleanEdu = filepath.Clean(p)
	}
	cleanUnknown := ""
	if p := strings.TrimSpace(unknownPath); p != "" {
		cleanUnknown = filepath.Clean(p)
	}
	cleanQuarantine := strings.ToLower(strings.TrimSpace(filepath.Base(quarantineDir)))

	for sharedRoot, indices := range sharedMembers {
		if len(indices) < 2 {
			continue
		}
		memberByID := make(map[string]int, len(indices))
		for _, idx := range indices {
			memberByID[libs[idx].ID] = idx
		}

		entries, err := os.ReadDir(sharedRoot)
		if err != nil {
			// Directory absent or unreadable: keep only first member enabled to prevent duplicate scans.
			for k := 1; k < len(indices); k++ {
				libs[indices[k]].Paths = nil
				libs[indices[k]].Enabled = false
			}
			continue
		}

		buckets := make(map[string][]string, len(indices))
		matchedAny := false
		for _, ent := range entries {
			if !ent.IsDir() {
				continue
			}
			name := ent.Name()
			if strings.HasPrefix(name, ".") {
				continue
			}
			lower := strings.ToLower(strings.TrimSpace(name))
			if lower == ".ai-organize-quarantine" || lower == ".nastools-quarantine" || (cleanQuarantine != "" && lower == cleanQuarantine) {
				continue
			}
			full := filepath.Clean(filepath.Join(sharedRoot, name))
			if (cleanEdu != "" && full == cleanEdu) || (cleanUnknown != "" && full == cleanUnknown) {
				continue
			}
			if ownerID, ok := sharedRootCategoryOwnership[lower]; ok {
				if _, present := memberByID[ownerID]; present {
					buckets[ownerID] = append(buckets[ownerID], full)
					matchedAny = true
				}
			}
		}

		if matchedAny {
			for _, idx := range indices {
				id := libs[idx].ID
				matched := buckets[id]
				sort.Strings(matched)
				libs[idx].Paths = matched
				libs[idx].Enabled = len(matched) > 0
			}
		} else {
			// Flat shared root with no recognized category subdirs: avoid scanning 2-3x by keeping
			// a single mixed library on the first entry and disabling duplicate root bindings.
			libs[indices[0]].MediaType = "mixed"
			for k := 1; k < len(indices); k++ {
				libs[indices[k]].Paths = nil
				libs[indices[k]].Enabled = false
			}
		}
	}
	return libs
}

func stringSlicesEqual(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if filepath.Clean(a[i]) != filepath.Clean(b[i]) {
			return false
		}
	}
	return true
}

// SyncConfiguredLibraries auto-creates and updates standard organizer libraries
// (lib-movies, lib-tv, lib-anime, lib-education) plus cfg.Media.CustomLibraries in SQLite,
// prunes removed custom library IDs that are no longer in config, cleans out-of-scope records
// when shared roots are partitioned, and invalidates cached WebDAV roots.
func (s *Service) SyncConfiguredLibraries() ([]model.MediaLibrary, error) {
	if s == nil || s.store == nil {
		return nil, errors.New("media service store unavailable")
	}
	prevByID := make(map[string]model.MediaLibrary)
	if existing, err := s.store.ListMediaLibraryConfigs(); err == nil {
		for _, ex := range existing {
			prevByID[ex.ID] = ex
		}
	}

	libs := s.buildConfiguredLibraries()
	desiredIDs := make(map[string]struct{}, len(libs))
	pathsChanged := false
	watchRootsChanged := false
	for i := range libs {
		desiredIDs[libs[i].ID] = struct{}{}
		if err := s.store.UpsertMediaLibrary(&libs[i]); err != nil {
			return nil, err
		}
		if prev, ok := prevByID[libs[i].ID]; ok {
			if !stringSlicesEqual(prev.Paths, libs[i].Paths) {
				pathsChanged = true
				watchRootsChanged = true
				if _, pErr := s.store.PruneLibraryOutOfScopeFiles(libs[i].ID, libs[i].Paths); pErr != nil && s.logger != nil {
					s.logger.Warn("prune out-of-scope library files failed", "library_id", libs[i].ID, "err", pErr)
				}
			}
			if prev.Enabled != libs[i].Enabled {
				watchRootsChanged = true
			}
		} else {
			watchRootsChanged = true
		}
	}
	if pathsChanged {
		_, _ = s.store.PruneZeroFileMediaItems()
	}
	for _, ex := range prevByID {
		if _, keep := desiredIDs[ex.ID]; keep {
			continue
		}
		if !isStandardLibraryID(ex.ID) {
			watchRootsChanged = true
			if delErr := s.store.DeleteMediaLibrary(ex.ID); delErr != nil && s.logger != nil {
				s.logger.Warn("prune removed custom media library failed", "library_id", ex.ID, "err", delErr)
			}
		}
	}
	s.invalidateWebDAVRootsCache()
	if watchRootsChanged {
		s.notifyWatchRootsChanged()
	}
	return s.store.ListMediaLibraries()
}

// isEmbyFreeMode reports whether external Emby is disabled or unconfigured so
// VelaCinema mirrors its local catalog into emby_items for planner/audit consumers.
func (s *Service) isEmbyFreeMode() bool {
	if s == nil {
		return false
	}
	if s.cfgMgr == nil {
		return true
	}
	cfg := s.cfgMgr.ReadOnly()
	return !cfg.Emby.Enabled || strings.TrimSpace(cfg.Emby.APIKey) == ""
}

func (s *Service) mirrorCatalogToEmbyItems() {
	if s == nil || s.store == nil || !s.isEmbyFreeMode() {
		return
	}
	items, err := s.Catalog().ListCatalogItems()
	if err != nil {
		if s.logger != nil {
			s.logger.Warn("mirror local catalog to emby_items failed", "err", err)
		}
		return
	}
	if err := s.store.ReplaceEmbyItems(items); err != nil && s.logger != nil {
		s.logger.Warn("replace mirrored emby_items failed", "err", err)
	}
}

// ---------- Instant Post-Organize Indexing Hook ----------

// IndexOrganizedFile immediately indexes a newly organized media file (<10ms pure-Go header read + SQLite upsert)
// and schedules bounded async TMDB/NFO hydration in the background.
func (s *Service) IndexOrganizedFile(ctx context.Context, rec model.OrganizeRecord, analysis model.AIAnalysisResult) error {
	if s == nil || s.store == nil {
		return errors.New("media service store unavailable")
	}
	if ctx == nil {
		ctx = context.Background()
	}

	targetPath := strings.TrimSpace(rec.TargetPath)
	if targetPath == "" {
		return errors.New("organize record target_path is empty")
	}
	cleanPath := filepath.Clean(targetPath)

	fi, err := os.Stat(cleanPath)
	if err != nil {
		return fmt.Errorf("stat organized media file: %w", err)
	}
	if !fi.Mode().IsRegular() {
		return fmt.Errorf("organized media target is not a regular file: %s", cleanPath)
	}

	lib, libRoot, err := s.resolveLibraryForPath(cleanPath, rec.MediaType, analysis.MediaType)
	if err != nil {
		return err
	}

	// Ultra-fast pure-Go header probe (no ffprobe subprocess on hot path).
	probeRes, err := ProbeFile(ctx, cleanPath, "")
	if err != nil {
		return fmt.Errorf("probe organized file: %w", err)
	}

	idHint := s.buildIdentityFromOrganize(cleanPath, libRoot, lib.MediaType, rec, analysis)
	leafItem, hydrateTargetID, _, err := s.upsertScannedFile(lib, libRoot, cleanPath, fi, probeRes, idHint, nil, time.Now().UTC())
	if err != nil {
		return err
	}

	if rawSrc := strings.TrimSpace(rec.SourcePath); rawSrc != "" {
		src := filepath.Clean(rawSrc)
		if src != cleanPath && (strings.EqualFold(strings.TrimSpace(rec.TransferMode), "move") || strings.TrimSpace(rec.QuarantinePath) != "") {
			if _, statErr := os.Stat(src); errors.Is(statErr, os.ErrNotExist) {
				_, _ = s.store.DeleteMediaFileByPath(src)
				_, _ = s.store.PruneZeroFileMediaItems()
			}
		}
	}

	s.mirrorCatalogToEmbyItems()

	// Trigger bounded dedup async TMDB/NFO hydration on the canonical Movie or Series item.
	if hydrateTargetID == "" && leafItem != nil {
		hydrateTargetID = leafItem.ID
	}
	if hydrateTargetID != "" && leafItem != nil && leafItem.ItemType != "video" {
		s.hydrateItemAsync(hydrateTargetID)
	}
	// Prewarm embedded text subtitle cache asynchronously (bounded by subtitleCache semaphore)
	// so first-time playback of newly organized media loads subtitles in <1ms.
	if s.subCache != nil && s.transcode != nil && leafItem != nil {
		s.prewarmEmbeddedSubtitlesAsync(cleanPath, fi.Size(), fi.ModTime().Unix())
	}
	return nil
}

func (s *Service) prewarmEmbeddedSubtitlesAsync(filePath string, size, mtime int64) {
	if s == nil || s.store == nil || s.subCache == nil || s.transcode == nil {
		return
	}
	caps := s.transcode.DetectCapabilities()
	if !caps.FFmpegAvailable || caps.FFmpegPath == "" {
		return
	}
	mf, err := s.store.GetMediaFileByPath(filePath)
	if err != nil || mf == nil {
		return
	}
	subs, err := s.store.ListMediaSubtitles(mf.ID)
	if err != nil || len(subs) == 0 {
		return
	}
	firstIdx := -1
	for _, sub := range subs {
		if sub.Source == "embedded" && sub.StreamIndex >= 0 &&
			!isBitmapSubtitleFormat(sub.Format) && isExtractableTextSubtitleFormat(sub.Format) {
			firstIdx = sub.StreamIndex
			break
		}
	}
	if firstIdx < 0 {
		return
	}
	mfCopy := *mf
	if mfCopy.Size <= 0 {
		mfCopy.Size = size
	}
	if mfCopy.Mtime == 0 {
		mfCopy.Mtime = mtime
	}
	s.lifecycleMu.Lock()
	if s.closed {
		s.lifecycleMu.Unlock()
		return
	}
	s.bgWG.Add(1)
	s.lifecycleMu.Unlock()
	go func() {
		defer s.bgWG.Done()
		bgCtx := s.baseCtx
		if bgCtx == nil {
			bgCtx = context.Background()
		}
		_, _ = s.extractEmbeddedSubtitleCached(bgCtx, &mfCopy, firstIdx)
	}()
}

func (s *Service) resolveLibraryForPath(cleanPath string, recType, analysisType model.MediaType) (model.MediaLibrary, string, error) {
	libs, err := s.store.ListMediaLibraryConfigs()
	if err != nil {
		return model.MediaLibrary{}, "", err
	}
	if len(libs) == 0 {
		libs, err = s.SyncConfiguredLibraries()
		if err != nil {
			return model.MediaLibrary{}, "", err
		}
	}

	// 1. Longest path-prefix match across existing libraries.
	var bestLib *model.MediaLibrary
	var bestRoot string
	for i := range libs {
		for _, p := range libs[i].Paths {
			root := filepath.Clean(strings.TrimSpace(p))
			if root == "" || root == "." {
				continue
			}
			if isPathUnderDir(root, cleanPath) && len(root) > len(bestRoot) {
				bestLib = &libs[i]
				bestRoot = root
			}
		}
	}
	if bestLib != nil {
		return *bestLib, bestRoot, nil
	}

	// 2. Fallback by MediaType -> match configured standard library ID.
	mt := recType
	if mt == "" {
		mt = analysisType
	}
	wantID := "lib-movies"
	wantName := "电影"
	wantLibType := "movie"
	switch mt {
	case model.MediaTypeTV:
		wantID, wantName, wantLibType = "lib-tv", "剧集", "tv"
	case model.MediaTypeAnime:
		wantID, wantName, wantLibType = "lib-anime", "动漫", "anime"
	case model.MediaTypeOther:
		wantID, wantName, wantLibType = "lib-education", "教育", "education"
	}

	for _, l := range libs {
		if l.ID == wantID {
			root := ""
			if len(l.Paths) > 0 {
				root = filepath.Clean(l.Paths[0])
			}
			return l, root, nil
		}
	}

	// 3. Auto-create fallback library pointing to parent directory if config had no matching root.
	writeNFO := true
	if s.cfgMgr != nil {
		writeNFO = s.cfgMgr.ReadOnly().Media.WriteNFO
	}
	fallbackRoot := filepath.Dir(cleanPath)
	fallback := model.MediaLibrary{
		ID:        wantID,
		Name:      wantName,
		MediaType: wantLibType,
		Paths:     []string{fallbackRoot},
		Enabled:   true,
		WriteNFO:  writeNFO,
	}
	if err := s.store.UpsertMediaLibrary(&fallback); err != nil {
		return model.MediaLibrary{}, "", err
	}
	s.invalidateWebDAVRootsCache()
	return fallback, fallbackRoot, nil
}

// ---------- Full & Incremental Directory Scanner ----------

type dirArtworkCacheEntry struct {
	poster, backdrop, logo, still string
}

type nfoCacheEntry struct {
	meta *NFOMetadata
}

type scanCaches struct {
	dirModTime  map[string]time.Time
	nfoByKey    map[string]nfoCacheEntry
	artByKey    map[string]dirArtworkCacheEntry
	ensuredSer  map[string]*model.MediaItem
	ensuredSeas map[string]*model.MediaItem
}

func newScanCaches() *scanCaches {
	return &scanCaches{
		dirModTime:  make(map[string]time.Time),
		nfoByKey:    make(map[string]nfoCacheEntry),
		artByKey:    make(map[string]dirArtworkCacheEntry),
		ensuredSer:  make(map[string]*model.MediaItem),
		ensuredSeas: make(map[string]*model.MediaItem),
	}
}

func (c *scanCaches) maxSubtitleDirModTime(fileDir string) time.Time {
	if c != nil {
		if t, ok := c.dirModTime[fileDir]; ok {
			return t
		}
	}
	var latest time.Time
	check := func(p string) {
		if fi, err := os.Stat(p); err == nil && fi.IsDir() {
			if mt := fi.ModTime(); mt.After(latest) {
				latest = mt
			}
		}
	}
	check(fileDir)
	for _, subDirName := range []string{"Subs", "subs", "Subtitles", "subtitles", "Sub", "sub"} {
		subDir := filepath.Join(fileDir, subDirName)
		if fi, err := os.Stat(subDir); err == nil && fi.IsDir() {
			if mt := fi.ModTime(); mt.After(latest) {
				latest = mt
			}
			// Check one level of scene release subdirectories (e.g. Subs/<VideoStem>/).
			if entries, rErr := os.ReadDir(subDir); rErr == nil {
				for _, e := range entries {
					if e.IsDir() {
						check(filepath.Join(subDir, e.Name()))
					}
				}
			}
		}
	}
	if c != nil {
		c.dirModTime[fileDir] = latest
	}
	return latest
}

func (c *scanCaches) findNFO(dirPath, itemType string) *NFOMetadata {
	if c != nil {
		key := itemType + ":" + dirPath
		if entry, ok := c.nfoByKey[key]; ok {
			return entry.meta
		}
		var meta *NFOMetadata
		if m, _, err := FindAndReadNFO(dirPath, itemType); err == nil && m != nil {
			meta = m
		}
		c.nfoByKey[key] = nfoCacheEntry{meta: meta}
		return meta
	}
	if m, _, err := FindAndReadNFO(dirPath, itemType); err == nil && m != nil {
		return m
	}
	return nil
}

func (c *scanCaches) findLocalArtwork(dirPath, itemType string) (poster, backdrop, logo, still string) {
	if c != nil {
		key := itemType + ":" + dirPath
		if entry, ok := c.artByKey[key]; ok {
			return entry.poster, entry.backdrop, entry.logo, entry.still
		}
		p, b, l, st := FindLocalArtwork(dirPath, "", itemType)
		c.artByKey[key] = dirArtworkCacheEntry{poster: p, backdrop: b, logo: l, still: st}
		return p, b, l, st
	}
	return FindLocalArtwork(dirPath, "", itemType)
}

func cloneScanStatus(st model.MediaScanStatus) model.MediaScanStatus {
	if len(st.Warnings) > 0 {
		st.Warnings = append([]string(nil), st.Warnings...)
	}
	return st
}

// GetScanStatus returns a snapshot of the current or most recent library scan status.
func (s *Service) GetScanStatus() model.MediaScanStatus {
	if s == nil {
		return model.MediaScanStatus{}
	}
	s.scanMu.Lock()
	st := cloneScanStatus(s.scanStatus)
	s.scanMu.Unlock()
	return st
}

func (s *Service) updateScanStatus(fn func(*model.MediaScanStatus)) model.MediaScanStatus {
	s.scanMu.Lock()
	fn(&s.scanStatus)
	cp := cloneScanStatus(s.scanStatus)
	s.scanMu.Unlock()
	return cp
}

func (s *Service) notifyScanComplete() {
	s.notifyScanCompleteWithMutation(true)
}

func (s *Service) notifyScanCompleteWithMutation(mutated bool) {
	if s == nil {
		return
	}
	if mutated && s.artwork != nil {
		s.artwork.ClearLocalStatCache()
	}
	s.scanMu.Lock()
	fn := s.onScanComplete
	s.scanMu.Unlock()
	if fn != nil {
		fn()
	}
}

// StartScanAsync triggers an asynchronous incremental library scan if one is not already running.
func (s *Service) StartScanAsync(hydrate bool) (model.MediaScanStatus, error) {
	return s.StartScanAsyncWithOptions(hydrate, false)
}

// StartScanAsyncWithOptions triggers an asynchronous library scan with optional TMDB hydration
// and force rescan / immediate missing-file pruning.
func (s *Service) StartScanAsyncWithOptions(hydrate, force bool) (model.MediaScanStatus, error) {
	if s == nil || s.store == nil {
		return model.MediaScanStatus{}, errors.New("media service store unavailable")
	}
	if !s.scanRunning.CompareAndSwap(false, true) {
		return s.GetScanStatus(), ErrScanAlreadyRunning
	}

	s.lifecycleMu.Lock()
	if s.closed {
		s.lifecycleMu.Unlock()
		s.scanRunning.Store(false)
		return s.GetScanStatus(), errors.New("media service closed")
	}
	s.bgWG.Add(1)
	s.lifecycleMu.Unlock()

	now := time.Now().UTC()
	st := s.updateScanStatus(func(cur *model.MediaScanStatus) {
		*cur = model.MediaScanStatus{
			Running:   true,
			Phase:     "scanning",
			StartedAt: &now,
		}
	})

	go func() {
		defer s.bgWG.Done()
		defer s.scanRunning.Store(false)
		_, _ = s.runScanLocked(s.baseCtx, hydrate, force)
	}()

	return st, nil
}

// ScanAll synchronously performs an incremental scan across all enabled media libraries,
// reconciling missing files with the configured grace window, syncing TMDB collections,
// and optionally hydrating missing metadata.
func (s *Service) ScanAll(ctx context.Context, hydrate bool) (model.MediaScanStatus, error) {
	return s.ScanAllWithOptions(ctx, hydrate, false)
}

// ScanAllWithOptions synchronously scans all enabled media libraries. When force is true,
// unchanged files are re-probed/re-indexed and missing files are pruned immediately (grace=0).
func (s *Service) ScanAllWithOptions(ctx context.Context, hydrate, force bool) (model.MediaScanStatus, error) {
	if s == nil || s.store == nil {
		return model.MediaScanStatus{}, errors.New("media service store unavailable")
	}
	if !s.scanRunning.CompareAndSwap(false, true) {
		return s.GetScanStatus(), ErrScanAlreadyRunning
	}

	s.lifecycleMu.Lock()
	if s.closed {
		s.lifecycleMu.Unlock()
		s.scanRunning.Store(false)
		return s.GetScanStatus(), errors.New("media service closed")
	}
	s.bgWG.Add(1)
	s.lifecycleMu.Unlock()

	defer s.bgWG.Done()
	defer s.scanRunning.Store(false)

	var scanCtx context.Context
	var cancel context.CancelFunc
	if ctx == nil {
		scanCtx, cancel = context.WithCancel(s.baseCtx)
	} else {
		scanCtx, cancel = context.WithCancel(ctx)
		if s.baseCtx != nil {
			stopAfter := context.AfterFunc(s.baseCtx, cancel)
			defer stopAfter()
		}
	}
	defer cancel()

	now := time.Now().UTC()
	s.updateScanStatus(func(cur *model.MediaScanStatus) {
		*cur = model.MediaScanStatus{
			Running:   true,
			Phase:     "scanning",
			StartedAt: &now,
		}
	})

	return s.runScanLocked(scanCtx, hydrate, force)
}

func (s *Service) runScanLocked(ctx context.Context, hydrate, force bool) (model.MediaScanStatus, error) {
	scanStart := time.Now()
	s.updateScanStatus(func(cur *model.MediaScanStatus) {
		cur.Warnings = nil
		cur.Phase = "discovering"
		cur.TotalFiles = 0
		cur.CurrentPath = ""
		cur.HydrateTotal = 0
		cur.HydrateDone = 0
		cur.HydrateSucceeded = 0
		cur.HydrateFailed = 0
		cur.CurrentItem = ""
	})
	libs, err := s.SyncConfiguredLibraries()
	if err != nil {
		applog.Errorf("media", "媒体库扫描初始化失败: %v", err)
		fin := time.Now().UTC()
		st := s.updateScanStatus(func(cur *model.MediaScanStatus) {
			cur.Running = false
			cur.Phase = "error"
			cur.ErrorCount++
			cur.LastError = err.Error()
			cur.FinishedAt = &fin
		})
		s.notifyScanComplete()
		return st, err
	}

	cfg := s.cfgMgr.ReadOnly()
	quarantineNames := map[string]bool{
		".ai-organize-quarantine": true,
		".nastools-quarantine":    true,
	}
	if qd := strings.TrimSpace(cfg.Organizer.QuarantineDir); qd != "" {
		quarantineNames[strings.ToLower(filepath.Base(qd))] = true
	}
	unknownPath := ""
	if up := strings.TrimSpace(cfg.Organizer.UnknownPath); up != "" {
		unknownPath = filepath.Clean(up)
	}

	ffprobePath := ""
	if s.transcode != nil {
		if caps := s.transcode.DetectCapabilities(); caps.FFprobeAvailable {
			ffprobePath = caps.FFprobePath
		}
	}

	grace := s.missingGraceWindow
	if force {
		grace = 0
	}

	caches := newScanCaches()
	mutatedCount := 0

	var firstErr error
	recordErr := func(e error) {
		if e == nil {
			return
		}
		if firstErr == nil {
			firstErr = e
		}
		applog.Errorf("media", "扫描异常: %v", e)
		s.updateScanStatus(func(cur *model.MediaScanStatus) {
			cur.ErrorCount++
			cur.LastError = e.Error()
		})
	}

	// Collect all enabled library roots so parent libraries automatically skip child library subtrees.
	var allLibRoots []struct {
		libID string
		path  string
	}
	for _, l := range libs {
		if !l.Enabled {
			continue
		}
		for _, rp := range l.Paths {
			if c := filepath.Clean(strings.TrimSpace(rp)); c != "" && c != "." {
				allLibRoots = append(allLibRoots, struct {
					libID string
					path  string
				}{libID: l.ID, path: c})
			}
		}
	}

	// Quick pre-count pass so UI displays exact total video file count and live percentage.
	totalDiscovered := 0
	for _, lib := range libs {
		if !lib.Enabled || ctx.Err() != nil {
			continue
		}
		for _, rawRoot := range lib.Paths {
			root := filepath.Clean(strings.TrimSpace(rawRoot))
			if root == "" || root == "." {
				continue
			}
			rInfo, sErr := os.Stat(root)
			if sErr != nil || !rInfo.IsDir() {
				continue
			}
			var otherLibSubtrees []string
			for _, other := range allLibRoots {
				if other.libID == lib.ID {
					continue
				}
				if other.path != root && isPathUnderDir(root, other.path) {
					otherLibSubtrees = append(otherLibSubtrees, other.path)
				}
			}
			_ = filepath.WalkDir(root, func(path string, d fs.DirEntry, walkErr error) error {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				if walkErr != nil {
					return nil
				}
				cleanPath := filepath.Clean(path)
				name := d.Name()
				if d.IsDir() {
					if cleanPath != root {
						if strings.HasPrefix(name, ".") || quarantineNames[strings.ToLower(name)] {
							return filepath.SkipDir
						}
						if unknownPath != "" && (cleanPath == unknownPath || isPathUnderDir(unknownPath, cleanPath)) {
							return filepath.SkipDir
						}
						for _, sub := range otherLibSubtrees {
							if cleanPath == sub || isPathUnderDir(sub, cleanPath) {
								return filepath.SkipDir
							}
						}
					}
					return nil
				}
				if strings.HasPrefix(name, ".") {
					return nil
				}
				if !supportedVideoExts[strings.ToLower(filepath.Ext(name))] || isJunkSampleFilename(name) {
					return nil
				}
				totalDiscovered++
				return nil
			})
		}
	}
	s.updateScanStatus(func(cur *model.MediaScanStatus) {
		cur.Phase = "scanning"
		cur.TotalFiles = totalDiscovered
	})
	modeLabel := "仅扫描文件"
	if hydrate {
		modeLabel = "扫描并刮削"
	}
	applog.Infof("media", "开始媒体库%s（启用库 %d 个，待扫视频文件 %d 个）", modeLabel, len(libs), totalDiscovered)

	for _, lib := range libs {
		if !lib.Enabled {
			continue
		}
		if ctx.Err() != nil {
			recordErr(ctx.Err())
			break
		}

		// Capture timestamp BEFORE WalkDir so concurrently organized files indexed during
		// the walk have updated_at >= libScanStartedAt and are never falsely marked missing.
		libScanStartedAt := time.Now().UTC()

		existingFiles, lErr := s.store.ListMediaFileScanIndex(lib.ID)
		if lErr != nil {
			recordErr(lErr)
			continue
		}
		existingByPath := make(map[string]store.MediaFileScanEntry, len(existingFiles))
		for _, ef := range existingFiles {
			existingByPath[filepath.Clean(ef.Path)] = ef
		}

		activePaths := make(map[string]struct{})
		allRootsAccessible := len(lib.Paths) > 0
		walkedRoots := make([]string, 0, len(lib.Paths))

		for _, rawRoot := range lib.Paths {
			root := filepath.Clean(strings.TrimSpace(rawRoot))
			if root == "" || root == "." {
				continue
			}
			rInfo, sErr := os.Stat(root)
			if sErr != nil || !rInfo.IsDir() {
				allRootsAccessible = false
				continue
			}
			walkedRoots = append(walkedRoots, root)

			// Subtrees owned by another library strictly beneath root must be skipped during WalkDir.
			var otherLibSubtrees []string
			for _, other := range allLibRoots {
				if other.libID == lib.ID {
					continue
				}
				if other.path != root && isPathUnderDir(root, other.path) {
					otherLibSubtrees = append(otherLibSubtrees, other.path)
				}
			}

			wErr := filepath.WalkDir(root, func(path string, d fs.DirEntry, walkErr error) error {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				if walkErr != nil {
					recordErr(walkErr)
					return nil
				}

				cleanPath := filepath.Clean(path)
				name := d.Name()

				if d.IsDir() {
					if cleanPath != root {
						if strings.HasPrefix(name, ".") || quarantineNames[strings.ToLower(name)] {
							return filepath.SkipDir
						}
						if unknownPath != "" && (cleanPath == unknownPath || isPathUnderDir(unknownPath, cleanPath)) {
							return filepath.SkipDir
						}
						for _, sub := range otherLibSubtrees {
							if cleanPath == sub || isPathUnderDir(sub, cleanPath) {
								return filepath.SkipDir
							}
						}
					}
					return nil
				}

				if strings.HasPrefix(name, ".") {
					return nil
				}
				ext := strings.ToLower(filepath.Ext(name))
				if !supportedVideoExts[ext] {
					return nil
				}
				if isJunkSampleFilename(name) {
					return nil
				}
				if !isSafeMediaPath(cleanPath, cfg) {
					return nil
				}

				// Follow validated symlinks to verify target is a regular file and get real size/mtime.
				fi, statErr := os.Stat(cleanPath)
				if statErr != nil || !fi.Mode().IsRegular() {
					return nil
				}

				activePaths[cleanPath] = struct{}{}
				s.updateScanStatus(func(cur *model.MediaScanStatus) {
					cur.ScannedFiles++
					cur.CurrentPath = filepath.Base(cleanPath)
				})

				// Incremental skip: unchanged size & mtime and already probed (unless force rescan).
				if existing, ok := existingByPath[cleanPath]; ok && !force && !existing.Missing &&
					existing.ProbedAt != nil && existing.Size == fi.Size() && existing.Mtime == fi.ModTime().Unix() {
					needSubRefresh := lib.LastScannedAt == nil || lib.LastScannedAt.IsZero()
					if !needSubRefresh {
						dirMtime := caches.maxSubtitleDirModTime(filepath.Dir(cleanPath))
						needSubRefresh = dirMtime.After(*lib.LastScannedAt)
					}
					if needSubRefresh {
						_ = s.refreshSubtitlesIfChanged(existing.ID, cleanPath)
					}
					return nil
				}

				// Probe new or modified file (pure-Go fast header parse first, optional ffprobe upgrade only if needed).
				probeRes, pErr := probeWithFastFallback(ctx, cleanPath, ffprobePath)
				if pErr != nil {
					recordErr(pErr)
					return nil
				}

				idHint := s.parseLibraryFileIdentityWithCache(cleanPath, root, lib.MediaType, caches)
				_, _, createdNewItem, uErr := s.upsertScannedFile(lib, root, cleanPath, fi, probeRes, idHint, caches, time.Time{})
				if uErr != nil {
					recordErr(uErr)
					return nil
				}
				mutatedCount++
				s.updateScanStatus(func(cur *model.MediaScanStatus) {
					if createdNewItem {
						cur.AddedItems++
					} else {
						cur.UpdatedItems++
					}
				})
				return nil
			})
			if wErr != nil && !errors.Is(wErr, context.Canceled) && !errors.Is(wErr, context.DeadlineExceeded) {
				recordErr(wErr)
			}
		}

		// Protect against accidentally pruning files when an unmounted NAS share is offline.
		if ctx.Err() == nil && len(walkedRoots) > 0 {
			if !allRootsAccessible {
				// Preserve existing files residing under temporarily inaccessible roots.
				for p := range existingByPath {
					underWalked := false
					for _, wr := range walkedRoots {
						if isPathUnderDir(wr, p) {
							underWalked = true
							break
						}
					}
					if !underWalked {
						activePaths[p] = struct{}{}
					}
				}
			}
			marked, pruned, mErr := s.store.MarkMissingMediaFilesWithGrace(lib.ID, activePaths, libScanStartedAt, grace)
			if mErr != nil {
				recordErr(mErr)
			} else {
				if marked+pruned > 0 {
					s.updateScanStatus(func(cur *model.MediaScanStatus) {
						cur.MissingFiles += marked + pruned
					})
					mutatedCount += marked + pruned
				}
			}
			_ = s.store.UpdateMediaLibraryScanTime(lib.ID, time.Now().UTC())
		}
	}

	if ctx.Err() == nil {
		if prunedZero, zErr := s.store.PruneZeroFileMediaItems(); zErr == nil && prunedZero > 0 {
			mutatedCount += prunedZero
		}
	}

	if ctx.Err() == nil && (mutatedCount > 0 || force) {
		if _, sErr := s.store.SyncMediaLatestAddedAt(); sErr != nil {
			recordErr(sErr)
		}
		if err := s.store.SyncTMDBCollections(); err != nil {
			recordErr(err)
		}
	}

	hydratedCount := 0
	if hydrate && ctx.Err() == nil {
		hasTMDB := s.tmdb != nil && strings.TrimSpace(cfg.TMDB.APIKey) != ""
		hasFallback := s.douban != nil || (s.bangumi != nil && cfg.Bangumi.Enabled)
		if !hasTMDB {
			msg := "未配置 TMDB API Key，已跳过元数据刮削（请前往「系统配置 → TMDB 与外部兼容」配置）"
			if hasFallback {
				msg = "未配置 TMDB API Key，已改用豆瓣 / Bangumi 兜底刮削（推荐前往「系统配置 → TMDB 与外部兼容」配置 TMDB 获取高清剧照与透明 Logo）"
			}
			s.updateScanStatus(func(cur *model.MediaScanStatus) {
				cur.Warnings = append(cur.Warnings, msg)
			})
		}
		if hasTMDB || hasFallback {
			s.updateScanStatus(func(cur *model.MediaScanStatus) {
				cur.Phase = "hydrating"
			})
			hydratedCount = s.hydratePendingItems(ctx)
			if ctx.Err() == nil && hydratedCount > 0 && hasTMDB {
				_ = s.store.SyncTMDBCollections()
			}
		}
	}

	didMutate := mutatedCount > 0 || hydratedCount > 0 || force
	if ctx.Err() == nil && didMutate {
		s.mirrorCatalogToEmbyItems()
	}

	fin := time.Now().UTC()
	finalPhase := "done"
	if ctx.Err() != nil {
		finalPhase = "canceled"
	}
	st := s.updateScanStatus(func(cur *model.MediaScanStatus) {
		cur.Running = false
		cur.Phase = finalPhase
		cur.CurrentPath = ""
		cur.CurrentItem = ""
		cur.FinishedAt = &fin
	})
	elapsed := time.Since(scanStart).Round(100 * time.Millisecond)
	if st.ErrorCount > 0 || st.HydrateFailed > 0 {
		applog.Warnf("media", "媒体库%s结束（耗时 %s）：文件 %d/%d，新增 %d，更新 %d，缺失 %d，刮削 %d/%d（成功 %d / 异常 %d），文件异常 %d",
			modeLabel, elapsed, st.ScannedFiles, st.TotalFiles, st.AddedItems, st.UpdatedItems, st.MissingFiles,
			st.HydrateDone, st.HydrateTotal, st.HydrateSucceeded, st.HydrateFailed, st.ErrorCount)
	} else {
		applog.Infof("media", "媒体库%s完成（耗时 %s）：文件 %d/%d，新增 %d，更新 %d，缺失 %d，刮削 %d/%d（成功 %d）",
			modeLabel, elapsed, st.ScannedFiles, st.TotalFiles, st.AddedItems, st.UpdatedItems, st.MissingFiles,
			st.HydrateDone, st.HydrateTotal, st.HydrateSucceeded)
	}
	s.notifyScanCompleteWithMutation(didMutate)
	return st, firstErr
}

func probeWithFastFallback(ctx context.Context, path, ffprobePath string) (*ProbeResult, error) {
	res, err := ProbeFile(ctx, path, "")
	if err != nil {
		return nil, err
	}
	// Only invoke external ffprobe when pure-Go header parsing couldn't extract core metrics.
	// Call probeWithFFprobe directly instead of re-opening and re-parsing the container header.
	if ffprobePath = strings.TrimSpace(ffprobePath); ffprobePath != "" && (res.VideoCodec == "" || res.Width == 0 || res.DurationMS == 0) {
		if ffRes, uErr := probeWithFFprobe(ctx, path, ffprobePath); uErr == nil && ffRes != nil {
			mergeProbeResult(res, ffRes)
			res.ProbeSource = "ffprobe"
			var sz int64
			if fi, sErr := os.Stat(path); sErr == nil {
				sz = fi.Size()
			}
			populateProbeSummary(res, sz)
		}
	}
	return res, nil
}

// refreshSubtitlesIfChanged refreshes external sidecar subtitles for an unchanged video file
// while preserving its already-indexed embedded subtitle tracks (zero streams_json decoding).
func (s *Service) refreshSubtitlesIfChanged(fileID, videoPath string) error {
	if s.store == nil {
		return nil
	}
	current, err := s.store.ListMediaSubtitles(fileID)
	if err != nil {
		return err
	}
	extSubs := DiscoverSidecarSubtitles(videoPath)
	desired := make([]model.MediaSubtitle, 0, len(extSubs)+len(current))
	for _, sub := range extSubs {
		sub.FileID = fileID
		sub.Source = "external"
		sub.StreamIndex = -1
		sub.ID = subtitleIDFor(fileID, "external", -1, sub.Path)
		desired = append(desired, sub)
	}
	for _, sub := range current {
		if sub.Source == "embedded" {
			desired = append(desired, sub)
		}
	}
	if subtitlesEqual(current, desired) {
		return nil
	}
	return s.store.ReplaceMediaSubtitles(fileID, desired)
}

func subtitlesEqual(a, b []model.MediaSubtitle) bool {
	if len(a) != len(b) {
		return false
	}
	byID := make(map[string]model.MediaSubtitle, len(a))
	for _, s := range a {
		byID[s.ID] = s
	}
	for _, s := range b {
		prev, ok := byID[s.ID]
		if !ok || prev.Path != s.Path || prev.Format != s.Format || prev.Language != s.Language ||
			prev.Title != s.Title || prev.IsDefault != s.IsDefault || prev.IsForced != s.IsForced {
			return false
		}
	}
	return true
}

// ---------- Identity Resolution & Database Upsert ----------

type scannedIdentity struct {
	itemType          string // movie, episode, video
	title             string // movie title, series title, or video title
	originalTitle     string
	year              string
	tmdbID            string
	imdbID            string
	doubanID          string
	seasonNumber      int
	hasExplicitSeason bool
	episodeNumber     int
	episodeTitle      string
	seriesDir         string
	seasonDir         string
	movieDir          string
	nfo               *NFOMetadata
	seriesNFO         *NFOMetadata
	seasonNFO         *NFOMetadata
}

func (s *Service) buildIdentityFromOrganize(cleanPath, libRoot, libType string, rec model.OrganizeRecord, analysis model.AIAnalysisResult) scannedIdentity {
	id := s.parseLibraryFileIdentity(cleanPath, libRoot, libType)

	// Override parsed hints with explicit organizer/AI values when present.
	mt := rec.MediaType
	if mt == "" {
		mt = analysis.MediaType
	}
	switch {
	case libType == "education" || mt == model.MediaTypeOther:
		id.itemType = "video"
	case mt == model.MediaTypeTV || mt == model.MediaTypeAnime:
		id.itemType = "episode"
	case mt == model.MediaTypeMovie:
		id.itemType = "movie"
	}

	if t := strings.TrimSpace(rec.Title); t != "" {
		id.title = t
	} else if t := strings.TrimSpace(analysis.Title); t != "" {
		id.title = t
	}
	if et := strings.TrimSpace(analysis.EnglishTitle); et != "" && id.originalTitle == "" {
		id.originalTitle = et
	}
	if y := strings.TrimSpace(rec.Year); y != "" {
		id.year = y
	} else if y := strings.TrimSpace(analysis.Year); y != "" {
		id.year = y
	}
	if tid := strings.TrimSpace(rec.TMDBID); tid != "" {
		id.tmdbID = tid
	} else if tid := strings.TrimSpace(analysis.TMDBID); tid != "" {
		id.tmdbID = tid
	}
	if rec.Season > 0 {
		id.seasonNumber = rec.Season
		id.hasExplicitSeason = true
	} else if analysis.Season > 0 && !id.hasExplicitSeason {
		id.seasonNumber = analysis.Season
		id.hasExplicitSeason = true
	}
	if rec.Episode > 0 {
		id.episodeNumber = rec.Episode
	} else if analysis.Episode > 0 {
		id.episodeNumber = analysis.Episode
	}

	if id.itemType == "episode" {
		if !id.hasExplicitSeason && id.seasonNumber == 0 && id.episodeNumber > 0 {
			id.seasonNumber = 1
		}
		if id.episodeNumber <= 0 {
			id.episodeNumber = 1
		}
		fileDir := filepath.Dir(cleanPath)
		if _, isSeason := parseSeasonDirName(filepath.Base(fileDir)); isSeason {
			id.seasonDir = fileDir
			id.seriesDir = filepath.Dir(fileDir)
		} else {
			id.seasonDir = fileDir
			id.seriesDir = fileDir
		}
		if id.seriesNFO == nil && id.seriesDir != "" && !isRootOrCategoryDir(id.seriesDir, libRoot) {
			if nfo, _, err := FindAndReadNFO(id.seriesDir, "series"); err == nil && nfo != nil {
				id.seriesNFO = nfo
			}
		}
	}
	return id
}

func (s *Service) parseLibraryFileIdentity(cleanPath, libRoot, libType string) scannedIdentity {
	return s.parseLibraryFileIdentityWithCache(cleanPath, libRoot, libType, nil)
}

func (s *Service) parseLibraryFileIdentityWithCache(cleanPath, libRoot, libType string, caches *scanCaches) scannedIdentity {
	fileDir := filepath.Dir(cleanPath)
	fileName := filepath.Base(cleanPath)
	fileStem := strings.TrimSuffix(fileName, filepath.Ext(fileName))
	parentName := filepath.Base(fileDir)

	var id scannedIdentity

	// Detect season folder structure (e.g. .../Show (2024)/Season 1/Show - S01E01.mkv).
	dirSeasonNum, inSeasonDir := parseSeasonDirName(parentName)
	contextDir := fileDir
	contextDirName := parentName
	if inSeasonDir {
		grandParent := filepath.Dir(fileDir)
		if grandParent != "" && grandParent != fileDir && !isRootOrCategoryDir(grandParent, libRoot) {
			contextDir = grandParent
			contextDirName = filepath.Base(grandParent)
		}
	}

	// 1. Run local heuristic parser.
	parsed := ai.ParseFilename(fileName, contextDirName)

	// 2. Determine item type (education -> video, tv/anime -> episode, movie -> movie).
	switch strings.ToLower(strings.TrimSpace(libType)) {
	case "education":
		id.itemType = "video"
	case "tv", "anime":
		id.itemType = "episode"
	case "movie":
		id.itemType = "movie"
	default:
		if parsed.MediaType == model.MediaTypeTV || parsed.MediaType == model.MediaTypeAnime || inSeasonDir || parsed.Episode > 0 {
			id.itemType = "episode"
		} else {
			id.itemType = "movie"
		}
	}

	// 3. Read sidecar NFOs first (NFO takes priority over filename heuristics!).
	switch id.itemType {
	case "movie":
		id.movieDir = fileDir
		if nfo, _, err := FindAndReadNFO(cleanPath, "movie"); err == nil && nfo != nil {
			id.nfo = nfo
		}
	case "episode":
		if inSeasonDir {
			id.seasonDir = fileDir
			id.seriesDir = contextDir
		} else {
			id.seasonDir = fileDir
			id.seriesDir = fileDir
		}
		if nfo, _, err := FindAndReadNFO(cleanPath, "episode"); err == nil && nfo != nil {
			id.nfo = nfo
		}
		if id.seasonDir != "" && inSeasonDir {
			id.seasonNFO = caches.findNFO(id.seasonDir, "season")
		}
		if id.seriesDir != "" && !isRootOrCategoryDir(id.seriesDir, libRoot) {
			id.seriesNFO = caches.findNFO(id.seriesDir, "series")
		}
	case "video":
		id.movieDir = fileDir
		if nfo, _, err := FindAndReadNFO(cleanPath, "movie"); err == nil && nfo != nil {
			id.nfo = nfo
		}
	}

	// 4. Merge title, year, IDs, season/episode from NFO -> explicit SxxExx -> Season dir -> ai.ParseFilename -> fallback.
	if id.itemType == "episode" {
		if id.seriesNFO != nil {
			id.title = firstNonEmpty(id.seriesNFO.Title, id.title)
			id.originalTitle = firstNonEmpty(id.seriesNFO.OriginalTitle, id.originalTitle)
			id.year = firstNonEmpty(id.seriesNFO.Year, id.year)
			id.tmdbID = firstNonEmpty(id.seriesNFO.TMDBID, id.tmdbID)
			id.imdbID = firstNonEmpty(id.seriesNFO.IMDBID, id.imdbID)
			id.doubanID = firstNonEmpty(id.seriesNFO.DoubanID, id.doubanID)
		}
		if id.nfo != nil {
			id.episodeTitle = strings.TrimSpace(id.nfo.Title)
			if id.nfo.HasSeason {
				id.seasonNumber = id.nfo.Season
				id.hasExplicitSeason = true
			} else if id.nfo.Season > 0 {
				id.seasonNumber = id.nfo.Season
				id.hasExplicitSeason = true
			}
			if id.nfo.Episode > 0 {
				id.episodeNumber = id.nfo.Episode
			}
		}

		// Check explicit season/episode patterns in filename (handles S00E01 / 0x01 BEFORE ai.ParseFilename's season=1 default).
		fbSeason, hasFBSeason, fbEp := extractFallbackSeasonEpisode(fileStem)
		if !id.hasExplicitSeason && hasFBSeason {
			id.seasonNumber = fbSeason
			id.hasExplicitSeason = true
		}
		if !id.hasExplicitSeason && inSeasonDir {
			// Preserve Season 0 for "Season 0", "Season 00", "S00", "Specials", "第0季".
			id.seasonNumber = dirSeasonNum
			id.hasExplicitSeason = true
		}
		if !id.hasExplicitSeason && parsed.Season > 0 {
			id.seasonNumber = parsed.Season
			id.hasExplicitSeason = true
		}
		if !id.hasExplicitSeason {
			id.seasonNumber = 1
		}

		if id.episodeNumber == 0 && parsed.Episode > 0 {
			id.episodeNumber = parsed.Episode
		}
		if id.episodeNumber == 0 && fbEp > 0 {
			id.episodeNumber = fbEp
		}
		if id.episodeNumber <= 0 {
			id.episodeNumber = 1
		}

		if id.title == "" {
			// Prefer dedicated series folder name when present and clean, else parsed title.
			if id.seriesDir != "" && !isRootOrCategoryDir(id.seriesDir, libRoot) {
				dirTitle, dirYear := fallbackExtractTitleYear(filepath.Base(id.seriesDir))
				if dirTitle != "" {
					id.title = dirTitle
				}
				if id.year == "" && dirYear != "" {
					id.year = dirYear
				}
			}
			if id.title == "" && parsed.Title != "" {
				id.title = parsed.Title
			}
			if id.title == "" {
				t, y := fallbackExtractTitleYear(fileStem)
				id.title = t
				if id.year == "" {
					id.year = y
				}
			}
		}
		if id.originalTitle == "" && parsed.EnglishTitle != "" && !strings.EqualFold(parsed.EnglishTitle, id.title) {
			id.originalTitle = parsed.EnglishTitle
		}
		if id.year == "" {
			id.year = parsed.Year
		}
	} else {
		// Movie or standalone video.
		if id.nfo != nil {
			id.title = firstNonEmpty(id.nfo.Title, id.title)
			id.originalTitle = firstNonEmpty(id.nfo.OriginalTitle, id.originalTitle)
			id.year = firstNonEmpty(id.nfo.Year, id.year)
			id.tmdbID = firstNonEmpty(id.nfo.TMDBID, id.tmdbID)
			id.imdbID = firstNonEmpty(id.nfo.IMDBID, id.imdbID)
			id.doubanID = firstNonEmpty(id.nfo.DoubanID, id.doubanID)
		}

		if id.itemType == "video" {
			if id.title == "" {
				t, y := fallbackExtractTitleYear(fileStem)
				id.title = firstNonEmpty(t, fileStem)
				if id.year == "" {
					id.year = y
				}
			}
		} else {
			if id.title == "" {
				if parsed.IsMedia && strings.TrimSpace(parsed.Title) != "" {
					id.title = strings.TrimSpace(parsed.Title)
				} else {
					t, y := fallbackExtractTitleYear(fileStem)
					if t == "" && !isRootOrCategoryDir(fileDir, libRoot) {
						t, y = fallbackExtractTitleYear(parentName)
					}
					id.title = firstNonEmpty(t, fileStem)
					if id.year == "" {
						id.year = y
					}
				}
			}
			if id.originalTitle == "" && parsed.EnglishTitle != "" && !strings.EqualFold(parsed.EnglishTitle, id.title) {
				id.originalTitle = parsed.EnglishTitle
			}
			if id.year == "" {
				id.year = parsed.Year
			}
			if id.year == "" {
				_, y := fallbackExtractTitleYear(fileStem)
				if y == "" && !isRootOrCategoryDir(fileDir, libRoot) {
					_, y = fallbackExtractTitleYear(parentName)
				}
				id.year = y
			}
		}
	}

	if id.title == "" {
		id.title = fileStem
	}
	return id
}

func effectiveScannedAddedAt(fi os.FileInfo, importNow time.Time) time.Time {
	now := time.Now().UTC()
	var t time.Time
	if fi != nil {
		t = fi.ModTime().UTC()
	}
	if t.IsZero() || t.After(now.Add(5*time.Minute)) {
		t = now
	}
	if !importNow.IsZero() {
		imp := importNow.UTC()
		if imp.After(t) {
			t = imp
		}
	}
	return t
}

func (s *Service) upsertScannedFile(
	lib model.MediaLibrary,
	libRoot string,
	cleanPath string,
	fi os.FileInfo,
	probe *ProbeResult,
	id scannedIdentity,
	caches *scanCaches,
	importNow time.Time,
) (leafItem *model.MediaItem, hydrateTargetID string, createdNewItem bool, err error) {
	addedAt := effectiveScannedAddedAt(fi, importNow)
	switch id.itemType {
	case "episode":
		epItem, serItem, isNew, epErr := s.ensureSeriesSeasonEpisode(lib, libRoot, cleanPath, addedAt, id, caches)
		if epErr != nil {
			return nil, "", false, epErr
		}
		leafItem = epItem
		if serItem != nil {
			hydrateTargetID = serItem.ID
		}
		createdNewItem = isNew
	case "video":
		vidItem, isNew, vidErr := s.ensureVideoItem(lib, cleanPath, addedAt, id)
		if vidErr != nil {
			return nil, "", false, vidErr
		}
		leafItem = vidItem
		createdNewItem = isNew
	default:
		movItem, isNew, movErr := s.ensureMovieItem(lib, libRoot, cleanPath, addedAt, id)
		if movErr != nil {
			return nil, "", false, movErr
		}
		leafItem = movItem
		hydrateTargetID = movItem.ID
		createdNewItem = isNew
	}

	if err := s.upsertMediaFileSubtitlesAndMarkers(leafItem, cleanPath, fi, probe); err != nil {
		return nil, "", false, err
	}
	return leafItem, hydrateTargetID, createdNewItem, nil
}

func (s *Service) ensureMovieItem(lib model.MediaLibrary, libRoot, cleanPath string, addedAt time.Time, id scannedIdentity) (*model.MediaItem, bool, error) {
	fileDir := filepath.Dir(cleanPath)

	var existing *model.MediaItem
	if id.tmdbID != "" {
		if found, err := s.store.FindMediaItemByTMDBInLibrary(lib.ID, "movie", id.tmdbID); err == nil {
			existing = found
		}
	}
	if existing == nil {
		if found, err := s.store.FindMediaItemByTitleYear(lib.ID, "movie", id.title, id.year); err == nil {
			if id.tmdbID == "" || found.TMDBID == "" || found.TMDBID == id.tmdbID {
				existing = found
			}
		}
	}
	if existing == nil && !isRootOrCategoryDir(fileDir, libRoot) {
		if found, err := s.store.FindMediaItemByDir("movie", fileDir); err == nil && found.LibraryID == lib.ID {
			if ai.NormalizeTitle(found.Title) == ai.NormalizeTitle(id.title) ||
				(id.tmdbID != "" && found.TMDBID == id.tmdbID) {
				existing = found
			}
		}
	}

	createdNew := existing == nil
	var item model.MediaItem
	if existing != nil {
		item = *existing
		if addedAt.After(item.AddedAt) {
			item.AddedAt = addedAt
		}
	} else {
		itemID := ""
		if id.tmdbID != "" {
			itemID = "mov_tmdb_" + shortHash(lib.ID) + "_" + id.tmdbID
		} else {
			itemID = "mov_" + shortHash(lib.ID+"|"+ai.NormalizeTitle(id.title)+"|"+id.year)
		}
		item = model.MediaItem{
			ID:        itemID,
			LibraryID: lib.ID,
			ItemType:  "movie",
			Title:     id.title,
			AddedAt:   addedAt,
		}
	}

	item.LibraryID = lib.ID
	item.ItemType = "movie"
	if item.Title == "" || (id.nfo != nil && id.nfo.Title != "") {
		item.Title = firstNonEmpty(id.title, item.Title)
	}
	if item.OriginalTitle == "" && id.originalTitle != "" {
		item.OriginalTitle = id.originalTitle
	}
	if item.Year == "" && id.year != "" {
		item.Year = id.year
	}
	if item.TMDBID == "" && id.tmdbID != "" {
		item.TMDBID = id.tmdbID
	}
	if item.IMDBID == "" && id.imdbID != "" {
		item.IMDBID = id.imdbID
	}
	if item.DoubanID == "" && id.doubanID != "" {
		item.DoubanID = id.doubanID
	}
	if item.DirPath == "" {
		item.DirPath = fileDir
	}

	if id.nfo != nil {
		applyNFOToMediaItem(&item, id.nfo)
	}

	poster, backdrop, logo, still := FindLocalArtwork(fileDir, cleanPath, "movie")
	applyLocalArtwork(&item, poster, backdrop, logo, still)

	if err := s.store.UpsertMediaItem(&item); err != nil {
		return nil, false, err
	}
	return &item, createdNew, nil
}

func (s *Service) ensureVideoItem(lib model.MediaLibrary, cleanPath string, addedAt time.Time, id scannedIdentity) (*model.MediaItem, bool, error) {
	fileDir := filepath.Dir(cleanPath)
	fileName := filepath.Base(cleanPath)
	fileStem := strings.TrimSuffix(fileName, filepath.Ext(fileName))

	var existing *model.MediaItem
	if found, err := s.store.GetMediaFileByPath(cleanPath); err == nil && found != nil {
		if it, iErr := s.store.GetMediaItem(found.ItemID, "default"); iErr == nil && it.ItemType == "video" && it.LibraryID == lib.ID {
			existing = it
		}
	}

	// Never collapse sibling video files in the same education folder via title/year lookup;
	// key each standalone video strictly by its exact file path or (library, dir_path, file_stem).
	itemID := "vid_" + shortHash(lib.ID+"|"+fileDir+"|"+fileStem)
	if existing == nil {
		if it, iErr := s.store.GetMediaItem(itemID, "default"); iErr == nil && it.ItemType == "video" && it.LibraryID == lib.ID {
			existing = it
		}
	}

	createdNew := existing == nil
	var item model.MediaItem
	if existing != nil {
		item = *existing
		if addedAt.After(item.AddedAt) {
			item.AddedAt = addedAt
		}
	} else {
		title := firstNonEmpty(strings.TrimSpace(id.title), fileStem)
		item = model.MediaItem{
			ID:        itemID,
			LibraryID: lib.ID,
			ItemType:  "video",
			Title:     title,
			Year:      id.year,
			DirPath:   fileDir,
			AddedAt:   addedAt,
		}
	}

	item.LibraryID = lib.ID
	item.ItemType = "video"
	if item.Title == "" {
		item.Title = firstNonEmpty(strings.TrimSpace(id.title), fileStem)
	}
	if item.DirPath == "" {
		item.DirPath = fileDir
	}
	if id.nfo != nil {
		applyNFOToMediaItem(&item, id.nfo)
	}
	poster, backdrop, logo, still := FindLocalArtwork(fileDir, cleanPath, "video")
	applyLocalArtwork(&item, poster, backdrop, logo, still)

	if err := s.store.UpsertMediaItem(&item); err != nil {
		return nil, false, err
	}
	return &item, createdNew, nil
}

func (s *Service) ensureSeriesSeasonEpisode(
	lib model.MediaLibrary,
	libRoot string,
	cleanPath string,
	addedAt time.Time,
	id scannedIdentity,
	caches *scanCaches,
) (*model.MediaItem, *model.MediaItem, bool, error) {
	// 1. Upsert Series (reusing per-scan cache so multi-episode seasons only upsert series ONCE).
	var (
		series       model.MediaItem
		seriesCached bool
	)
	var serCacheKeys []string
	if caches != nil {
		if id.tmdbID != "" {
			serCacheKeys = append(serCacheKeys, lib.ID+"|tmdb:"+id.tmdbID)
		}
		if id.seriesDir != "" && !isRootOrCategoryDir(id.seriesDir, libRoot) {
			serCacheKeys = append(serCacheKeys, lib.ID+"|dir:"+id.seriesDir)
		}
		serCacheKeys = append(serCacheKeys, lib.ID+"|ty:"+ai.NormalizeTitle(id.title)+"|"+id.year)
		for _, ck := range serCacheKeys {
			if cached, ok := caches.ensuredSer[ck]; ok && cached != nil {
				if id.tmdbID == "" || cached.TMDBID == id.tmdbID {
					series = *cached
					seriesCached = true
					break
				}
			}
		}
	}

	if !seriesCached {
		var existingSer *model.MediaItem
		if id.tmdbID != "" {
			if found, err := s.store.FindMediaItemByTMDBInLibrary(lib.ID, "series", id.tmdbID); err == nil {
				existingSer = found
			}
		}
		if existingSer == nil && id.seriesDir != "" && !isRootOrCategoryDir(id.seriesDir, libRoot) {
			if found, err := s.store.FindMediaItemByDir("series", id.seriesDir); err == nil && found.LibraryID == lib.ID {
				if id.tmdbID == "" || found.TMDBID == "" || found.TMDBID == id.tmdbID {
					existingSer = found
				}
			}
		}
		if existingSer == nil {
			if found, err := s.store.FindMediaItemByTitleYear(lib.ID, "series", id.title, id.year); err == nil {
				if id.tmdbID == "" || found.TMDBID == "" || found.TMDBID == id.tmdbID {
					existingSer = found
				}
			}
		}
		if existingSer == nil && id.year != "" {
			if found, err := s.store.FindMediaItemByTitleYear(lib.ID, "series", id.title, ""); err == nil {
				if (found.Year == "" || found.Year == id.year) && (id.tmdbID == "" || found.TMDBID == "" || found.TMDBID == id.tmdbID) {
					existingSer = found
				}
			}
		}

		if existingSer != nil {
			series = *existingSer
			if addedAt.After(series.AddedAt) {
				series.AddedAt = addedAt
			}
		} else {
			serID := ""
			if id.tmdbID != "" {
				serID = "ser_tmdb_" + shortHash(lib.ID) + "_" + id.tmdbID
			} else {
				serID = "ser_" + shortHash(lib.ID+"|"+ai.NormalizeTitle(id.title)+"|"+id.year)
			}
			series = model.MediaItem{
				ID:        serID,
				LibraryID: lib.ID,
				ItemType:  "series",
				Title:     id.title,
				Year:      id.year,
				DirPath:   id.seriesDir,
				AddedAt:   addedAt,
			}
		}
		series.LibraryID = lib.ID
		series.ItemType = "series"
		if series.Title == "" || (id.seriesNFO != nil && id.seriesNFO.Title != "") {
			series.Title = firstNonEmpty(id.title, series.Title)
		}
		if series.OriginalTitle == "" && id.originalTitle != "" {
			series.OriginalTitle = id.originalTitle
		}
		if series.Year == "" && id.year != "" {
			series.Year = id.year
		}
		if series.TMDBID == "" && id.tmdbID != "" {
			series.TMDBID = id.tmdbID
		}
		if series.IMDBID == "" && id.imdbID != "" {
			series.IMDBID = id.imdbID
		}
		if series.DoubanID == "" && id.doubanID != "" {
			series.DoubanID = id.doubanID
		}
		if series.DirPath == "" && id.seriesDir != "" {
			series.DirPath = id.seriesDir
		}
		if id.seriesNFO != nil {
			applyNFOToMediaItem(&series, id.seriesNFO)
		}
		if series.DirPath != "" && !isRootOrCategoryDir(series.DirPath, libRoot) {
			sp, sb, sl, ss := caches.findLocalArtwork(series.DirPath, "series")
			applyLocalArtwork(&series, sp, sb, sl, ss)
		}
		if err := s.store.UpsertMediaItem(&series); err != nil {
			return nil, nil, false, err
		}
		if caches != nil {
			serCopy := series
			for _, ck := range serCacheKeys {
				caches.ensuredSer[ck] = &serCopy
			}
			if series.TMDBID != "" {
				caches.ensuredSer[lib.ID+"|tmdb:"+series.TMDBID] = &serCopy
			}
		}
	} else if addedAt.After(series.AddedAt) {
		series.AddedAt = addedAt
		if err := s.store.BumpMediaItemAddedAt(series.ID, addedAt); err != nil {
			return nil, nil, false, err
		}
		if caches != nil {
			serCopy := series
			for _, ck := range serCacheKeys {
				caches.ensuredSer[ck] = &serCopy
			}
			if series.TMDBID != "" {
				caches.ensuredSer[lib.ID+"|tmdb:"+series.TMDBID] = &serCopy
			}
		}
	}

	// 2. Upsert Season (reusing per-scan cache so multi-episode seasons only upsert season ONCE).
	seasonID := fmt.Sprintf("%s_s%02d", series.ID, id.seasonNumber)
	var (
		season       model.MediaItem
		seasonCached bool
	)
	if caches != nil {
		if cached, ok := caches.ensuredSeas[seasonID]; ok && cached != nil {
			season = *cached
			seasonCached = true
		}
	}
	if !seasonCached {
		if existingSeason, err := s.store.GetMediaItem(seasonID, "default"); err == nil && existingSeason != nil {
			season = *existingSeason
			if addedAt.After(season.AddedAt) {
				season.AddedAt = addedAt
			}
		} else {
			seasonTitle := fmt.Sprintf("第 %d 季", id.seasonNumber)
			if id.seasonNumber == 0 {
				seasonTitle = "特别篇"
			}
			season = model.MediaItem{
				ID:           seasonID,
				LibraryID:    lib.ID,
				ParentID:     series.ID,
				SeriesID:     series.ID,
				ItemType:     "season",
				Title:        seasonTitle,
				SeasonNumber: id.seasonNumber,
				Year:         series.Year,
				DirPath:      id.seasonDir,
				AddedAt:      addedAt,
			}
		}
		season.LibraryID = lib.ID
		season.ParentID = series.ID
		season.SeriesID = series.ID
		season.ItemType = "season"
		season.SeasonNumber = id.seasonNumber
		if season.DirPath == "" {
			season.DirPath = id.seasonDir
		}
		if id.seasonNFO != nil {
			applyNFOToMediaItem(&season, id.seasonNFO)
		}
		if season.DirPath != "" {
			sp, sb, sl, ss := caches.findLocalArtwork(season.DirPath, "season")
			applyLocalArtwork(&season, sp, sb, sl, ss)
		}
		if err := s.store.UpsertMediaItem(&season); err != nil {
			return nil, nil, false, err
		}
		if caches != nil {
			seasCopy := season
			caches.ensuredSeas[seasonID] = &seasCopy
		}
	} else if addedAt.After(season.AddedAt) {
		season.AddedAt = addedAt
		if err := s.store.BumpMediaItemAddedAt(season.ID, addedAt); err != nil {
			return nil, nil, false, err
		}
		if caches != nil {
			seasCopy := season
			caches.ensuredSeas[seasonID] = &seasCopy
		}
	}

	// 3. Upsert Episode
	var existingEp *model.MediaItem
	if found, err := s.store.FindEpisodeItem(series.ID, id.seasonNumber, id.episodeNumber); err == nil {
		existingEp = found
	}

	createdNew := existingEp == nil
	var ep model.MediaItem
	if existingEp != nil {
		ep = *existingEp
		if addedAt.After(ep.AddedAt) {
			ep.AddedAt = addedAt
		}
	} else {
		epTitle := id.episodeTitle
		if epTitle == "" {
			epTitle = fmt.Sprintf("第 %d 集", id.episodeNumber)
		}
		ep = model.MediaItem{
			ID:            fmt.Sprintf("%s_s%02de%03d", series.ID, id.seasonNumber, id.episodeNumber),
			LibraryID:     lib.ID,
			ParentID:      season.ID,
			SeriesID:      series.ID,
			ItemType:      "episode",
			Title:         epTitle,
			SeasonNumber:  id.seasonNumber,
			EpisodeNumber: id.episodeNumber,
			Year:          series.Year,
			DirPath:       filepath.Dir(cleanPath),
			AddedAt:       addedAt,
		}
	}
	ep.LibraryID = lib.ID
	ep.ParentID = season.ID
	ep.SeriesID = series.ID
	ep.ItemType = "episode"
	ep.SeasonNumber = id.seasonNumber
	ep.EpisodeNumber = id.episodeNumber
	if id.episodeTitle != "" {
		ep.Title = id.episodeTitle
	}
	if ep.Title == "" {
		ep.Title = fmt.Sprintf("第 %d 集", id.episodeNumber)
	}
	if id.nfo != nil {
		applyNFOToMediaItem(&ep, id.nfo)
	}
	epPoster, epBackdrop, epLogo, epStill := FindLocalArtwork(filepath.Dir(cleanPath), cleanPath, "episode")
	applyLocalArtwork(&ep, epPoster, epBackdrop, epLogo, epStill)

	if err := s.store.UpsertMediaItem(&ep); err != nil {
		return nil, nil, false, err
	}
	return &ep, &series, createdNew, nil
}

func (s *Service) upsertMediaFileSubtitlesAndMarkers(leafItem *model.MediaItem, cleanPath string, fi os.FileInfo, probe *ProbeResult) error {
	if leafItem == nil {
		return errors.New("leaf media item is nil")
	}
	if probe == nil {
		probe = &ProbeResult{
			Container:   strings.ToLower(strings.TrimPrefix(filepath.Ext(cleanPath), ".")),
			ProbeSource: "ext",
		}
	}

	verLabel, edition, inferredHDR := ExtractVersionInfo(cleanPath, probe.Width, probe.Height, probe.HDRType)
	dev, ino := statDevIno(fi)
	now := time.Now().UTC()

	mf := model.MediaFile{
		ID:            fileIDForPath(cleanPath),
		ItemID:        leafItem.ID,
		Path:          cleanPath,
		Size:          fi.Size(),
		Mtime:         fi.ModTime().Unix(),
		Dev:           dev,
		Ino:           ino,
		VersionLabel:  verLabel,
		Edition:       edition,
		Container:     probe.Container,
		VideoCodec:    probe.VideoCodec,
		Width:         probe.Width,
		Height:        probe.Height,
		HDRType:       inferredHDR,
		AudioCodec:    probe.AudioCodec,
		AudioChannels: probe.AudioChannels,
		DurationMS:    probe.DurationMS,
		Bitrate:       probe.Bitrate,
		Streams:       probe.Streams,
		Chapters:      probe.Chapters,
		ProbeSource:   probe.ProbeSource,
		ProbedAt:      &now,
		Missing:       false,
		UpdatedAt:     now,
	}
	if err := s.store.UpsertMediaFile(&mf); err != nil {
		return err
	}

	subs := buildSubtitlesForFile(mf.ID, cleanPath, probe.Streams)
	if err := s.store.ReplaceMediaSubtitles(mf.ID, subs); err != nil {
		return err
	}

	if len(probe.Chapters) > 0 {
		markers := DetectMarkersFromChapters(probe.Chapters, probe.DurationMS)
		if len(markers) > 0 {
			for i := range markers {
				markers[i].ItemID = leafItem.ID
				markers[i].Source = "chapter"
			}
			if err := s.store.ReplaceMediaMarkers(leafItem.ID, "chapter", markers); err != nil {
				return err
			}
		}
	}
	return nil
}

func buildSubtitlesForFile(fileID, videoPath string, streams []model.MediaStreamInfo) []model.MediaSubtitle {
	extSubs := DiscoverSidecarSubtitles(videoPath)
	out := make([]model.MediaSubtitle, 0, len(extSubs)+4)
	for _, sub := range extSubs {
		sub.FileID = fileID
		sub.Source = "external"
		sub.StreamIndex = -1
		sub.ID = subtitleIDFor(fileID, "external", -1, sub.Path)
		out = append(out, sub)
	}
	for _, st := range streams {
		if st.Type != "subtitle" {
			continue
		}
		title := strings.TrimSpace(st.Title)
		if title == "" {
			if st.Language != "" {
				title = strings.ToUpper(st.Language)
			} else {
				title = fmt.Sprintf("内封字幕 #%d", st.Index)
			}
		}
		out = append(out, model.MediaSubtitle{
			ID:          subtitleIDFor(fileID, "embedded", st.Index, ""),
			FileID:      fileID,
			Source:      "embedded",
			StreamIndex: st.Index,
			Format:      st.Codec,
			Language:    st.Language,
			Title:       title,
			IsDefault:   st.IsDefault,
			IsForced:    st.IsForced,
		})
	}
	return out
}

func applyNFOToMediaItem(item *model.MediaItem, nfo *NFOMetadata) {
	if item == nil || nfo == nil {
		return
	}
	if nfo.Title != "" {
		item.Title = nfo.Title
	}
	if nfo.OriginalTitle != "" {
		item.OriginalTitle = nfo.OriginalTitle
	}
	if nfo.SortTitle != "" {
		item.SortTitle = nfo.SortTitle
	}
	if nfo.Year != "" {
		item.Year = nfo.Year
	}
	if nfo.Premiered != "" {
		item.ReleaseDate = nfo.Premiered
	}
	if nfo.Plot != "" {
		item.Overview = nfo.Plot
	}
	if nfo.Tagline != "" {
		item.Tagline = nfo.Tagline
	}
	if nfo.Rating > 0 {
		item.Rating = nfo.Rating
	}
	if nfo.Status != "" {
		item.Status = nfo.Status
	}
	if nfo.TMDBID != "" {
		item.TMDBID = nfo.TMDBID
	}
	if nfo.IMDBID != "" {
		item.IMDBID = nfo.IMDBID
	}
	if nfo.DoubanID != "" {
		item.DoubanID = nfo.DoubanID
	}
	if len(nfo.Genres) > 0 {
		item.Genres = append([]string(nil), nfo.Genres...)
	}
	if len(nfo.Tags) > 0 {
		item.Tags = mergeUniqueCleanStrings(item.Tags, nfo.Tags)
	}
	if len(nfo.Cast) > 0 {
		item.Cast = append([]model.MediaCastMember(nil), nfo.Cast...)
	}
	if nfo.SetName != "" && item.CollectionName == "" {
		item.CollectionName = nfo.SetName
	}
}

func applyLocalArtwork(item *model.MediaItem, poster, backdrop, logo, still string) {
	if item == nil {
		return
	}
	if poster != "" {
		item.PosterPath = poster
	}
	if backdrop != "" {
		item.BackdropPath = backdrop
	}
	if logo != "" {
		item.LogoPath = logo
	}
	if still != "" {
		item.StillPath = still
	}
}

func isAnyRemoteArtworkRef(ref string) bool {
	r := strings.TrimSpace(ref)
	if r == "" {
		return false
	}
	lower := strings.ToLower(r)
	if strings.HasPrefix(lower, "tmdb:") || isRemoteArtworkRef(r) {
		return true
	}
	if _, err := ValidateTMDBImagePath(r); err == nil {
		if fi, sErr := os.Stat(r); sErr != nil || fi.IsDir() {
			return true
		}
	}
	return false
}

func normalizeRemoteArtworkRef(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	lower := strings.ToLower(s)
	switch {
	case strings.HasPrefix(lower, "tmdb:"), strings.HasPrefix(lower, "url:"):
		return s
	case strings.HasPrefix(lower, "http://"), strings.HasPrefix(lower, "https://"):
		return "url:" + s
	default:
		return "tmdb:" + s
	}
}

func setRemoteArtworkIfNoLocal(dst *string, remoteRef string) {
	norm := normalizeRemoteArtworkRef(remoteRef)
	if norm == "" {
		return
	}
	cur := strings.TrimSpace(*dst)
	if cur != "" && !isAnyRemoteArtworkRef(cur) {
		if fi, err := os.Stat(cur); err == nil && !fi.IsDir() {
			return // Local sidecar artwork takes precedence over remote artwork.
		}
	}
	*dst = norm
}

func setRemoteArtworkIfEmpty(dst *string, remoteRef string) {
	norm := normalizeRemoteArtworkRef(remoteRef)
	if norm == "" {
		return
	}
	cur := strings.TrimSpace(*dst)
	if cur != "" {
		if isAnyRemoteArtworkRef(cur) {
			return
		}
		if fi, err := os.Stat(cur); err == nil && !fi.IsDir() {
			return
		}
	}
	*dst = norm
}

func (s *Service) hasAnyHydrationProvider() bool {
	if s == nil {
		return false
	}
	var hasTMDBKey, bgmEnabled bool
	if s.cfgMgr != nil {
		cfg := s.cfgMgr.ReadOnly()
		hasTMDBKey = strings.TrimSpace(cfg.TMDB.APIKey) != ""
		bgmEnabled = cfg.Bangumi.Enabled
	}
	return (s.tmdb != nil && hasTMDBKey) || s.douban != nil || (s.bangumi != nil && bgmEnabled)
}

func (s *Service) shouldDownloadArtwork() bool {
	if s == nil || s.cfgMgr == nil || s.artwork == nil {
		return false
	}
	return s.cfgMgr.ReadOnly().Media.DownloadArtwork
}

// ---------- TMDB / NFO Hydration (Bounded Dedup Worker Pool) ----------

func (s *Service) ensureHydrateWorkersStarted() bool {
	if s == nil {
		return false
	}
	s.lifecycleMu.Lock()
	if s.closed {
		s.lifecycleMu.Unlock()
		return false
	}
	s.hydrateMu.Lock()
	if s.hydrateStarted {
		s.hydrateMu.Unlock()
		s.lifecycleMu.Unlock()
		return true
	}
	s.hydrateStarted = true
	s.bgWG.Add(defaultHydrateWorkers)
	s.hydrateMu.Unlock()
	s.lifecycleMu.Unlock()

	for i := 0; i < defaultHydrateWorkers; i++ {
		go s.hydrateWorkerLoop()
	}
	return true
}

func (s *Service) hydrateWorkerLoop() {
	defer s.bgWG.Done()
	for {
		select {
		case <-s.stopCh:
			return
		case <-s.baseCtx.Done():
			return
		case itemID := <-s.hydrateCh:
			func() {
				defer func() {
					s.hydrateMu.Lock()
					delete(s.hydrateQueued, itemID)
					s.hydrateMu.Unlock()
				}()
				hCtx, cancel := context.WithTimeout(s.baseCtx, 30*time.Second)
				defer cancel()
				if _, err := s.hydrateItem(hCtx, itemID, false, false); err != nil && !errors.Is(err, context.Canceled) && s.logger != nil {
					s.logger.Debug("async media hydration finished with error", "item_id", itemID, "err", err)
				}
			}()
		}
	}
}

func (s *Service) hydrateItemAsync(itemID string) {
	if s == nil || s.store == nil {
		return
	}
	itemID = strings.TrimSpace(itemID)
	if itemID == "" || s.cfgMgr == nil {
		return
	}
	cfg := s.cfgMgr.ReadOnly()
	if !s.hasAnyHydrationProvider() && !cfg.Media.WriteNFO {
		return
	}
	if !s.ensureHydrateWorkersStarted() {
		return
	}

	s.hydrateMu.Lock()
	if _, already := s.hydrateQueued[itemID]; already {
		s.hydrateMu.Unlock()
		return
	}
	select {
	case s.hydrateCh <- itemID:
		s.hydrateQueued[itemID] = struct{}{}
	default:
		// Bounded queue full: drop gracefully (next scheduled scan will hydrate).
	}
	s.hydrateMu.Unlock()
}

type pendingHydrateTarget struct {
	id    string
	title string
	year  string
}

func boolCheckMark(v string) string {
	if strings.TrimSpace(v) != "" {
		return "✓"
	}
	return "✗"
}

func (s *Service) hydratePendingItems(ctx context.Context) int {
	if s == nil || s.store == nil || !s.hasAnyHydrationProvider() {
		return 0
	}
	hasTMDB := s.tmdb != nil && s.cfgMgr != nil && strings.TrimSpace(s.cfgMgr.ReadOnly().TMDB.APIKey) != ""

	// Gather top-level movies and series needing TMDB / multi-source enrichment via a single indexed SQL query.
	var toHydrate []pendingHydrateTarget
	if rows, err := s.store.ListPendingHydrationItems(hasTMDB); err == nil {
		toHydrate = make([]pendingHydrateTarget, 0, len(rows))
		for _, r := range rows {
			toHydrate = append(toHydrate, pendingHydrateTarget{
				id:    r.ID,
				title: r.Title,
				year:  r.Year,
			})
		}
	}

	totalTargets := len(toHydrate)
	s.updateScanStatus(func(cur *model.MediaScanStatus) {
		cur.HydrateTotal = totalTargets
		cur.HydrateDone = 0
		cur.HydrateSucceeded = 0
		cur.HydrateFailed = 0
		cur.CurrentItem = ""
	})
	if totalTargets == 0 {
		applog.Info("media", "所有影片与剧集均已具备基础元数据与海报，无需额外刮削")
		return 0
	}
	applog.Infof("media", "进入元数据与海报刮削阶段，共待处理 %d 部影片/剧集", totalTargets)

	jobs := make(chan pendingHydrateTarget, totalTargets)
	for _, tgt := range toHydrate {
		jobs <- tgt
	}
	close(jobs)

	workers := defaultHydrateWorkers
	if totalTargets < workers {
		workers = totalTargets
	}

	var (
		doneCount atomic.Int64
		hydrated  atomic.Int64
		wg        sync.WaitGroup
	)
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		go func() {
			defer wg.Done()
			for tgt := range jobs {
				if ctx.Err() != nil {
					return
				}
				s.updateScanStatus(func(cur *model.MediaScanStatus) {
					cur.CurrentItem = tgt.title
				})
				item, err := s.hydrateItem(ctx, tgt.id, false, true)
				idx := int(doneCount.Add(1))
				if err != nil {
					applog.Errorf("media", "[%d/%d] 刮削异常: 《%s》 -> %v", idx, totalTargets, tgt.title, err)
					s.updateScanStatus(func(cur *model.MediaScanStatus) {
						cur.HydrateDone++
						cur.HydrateFailed++
						cur.LastError = fmt.Sprintf("刮削《%s》失败: %v", tgt.title, err)
					})
					continue
				}
				hydrated.Add(1)
				s.updateScanStatus(func(cur *model.MediaScanStatus) {
					cur.HydrateDone++
					cur.HydrateSucceeded++
				})
				if item != nil && (item.PosterPath != "" || item.Overview != "" || item.TMDBID != "" || item.DoubanID != "") {
					src := "本地/NFO"
					switch {
					case item.TMDBID != "":
						src = "TMDB:" + item.TMDBID
					case item.DoubanID != "":
						src = "豆瓣:" + item.DoubanID
					case strings.Contains(item.PosterPath, "bgm.tv"):
						src = "Bangumi"
					}
					yearTag := ""
					if item.Year != "" {
						yearTag = "(" + item.Year + ")"
					}
					applog.Infof("media", "[%d/%d] 刮削正常: 《%s》%s [%s | 海报%s 背景%s Logo%s]",
						idx, totalTargets, item.Title, yearTag, src,
						boolCheckMark(item.PosterPath), boolCheckMark(item.BackdropPath), boolCheckMark(item.LogoPath))
				} else {
					applog.Warnf("media", "[%d/%d] 未匹配到远端元数据或海报: 《%s》", idx, totalTargets, tgt.title)
				}
			}
		}()
	}
	wg.Wait()
	return int(hydrated.Load())
}

// HydrateItem refreshes single-item metadata (and season episodes for series) via TMDB
// and writes Kodi-compatible .nfo files when write_nfo is enabled.
func (s *Service) HydrateItem(ctx context.Context, itemID string) (*model.MediaItem, error) {
	item, err := s.hydrateItem(ctx, itemID, true, false)
	if err != nil {
		applog.Errorf("media", "单条刮削失败 (%s): %v", itemID, err)
		return nil, err
	}
	if item != nil {
		applog.Infof("media", "单条刮削完成: 《%s》 [TMDB:%s | 海报%s 背景%s Logo%s]",
			item.Title, item.TMDBID,
			boolCheckMark(item.PosterPath), boolCheckMark(item.BackdropPath), boolCheckMark(item.LogoPath))
	}
	return item, nil
}

// HydrateItemWithOptions refreshes metadata via TMDB; when overwrite is false, only empty
// fields are populated so existing user NFO edits are preserved.
func (s *Service) HydrateItemWithOptions(ctx context.Context, itemID string, overwrite bool) (*model.MediaItem, error) {
	return s.hydrateItem(ctx, itemID, overwrite, false)
}

func applyHydratedString(dst *string, val string, overwrite bool) {
	val = strings.TrimSpace(val)
	if val == "" {
		return
	}
	if overwrite || strings.TrimSpace(*dst) == "" {
		*dst = val
	}
}

func applyHydratedEpisodeTitle(dst *string, val string, overwrite bool) {
	val = strings.TrimSpace(val)
	if val == "" {
		return
	}
	cur := strings.TrimSpace(*dst)
	if overwrite || cur == "" || rePlaceholderEpTitle.MatchString(cur) {
		*dst = val
	}
}

func applyHydratedSeasonTitle(dst *string, val string, overwrite bool) {
	val = strings.TrimSpace(val)
	if val == "" {
		return
	}
	cur := strings.TrimSpace(*dst)
	if overwrite || cur == "" || rePlaceholderSeTitle.MatchString(cur) {
		*dst = val
	}
}

func (s *Service) mergeIntoCanonicalIfDuplicate(item *model.MediaItem) (*model.MediaItem, error) {
	if s == nil || s.store == nil || item == nil || strings.TrimSpace(item.TMDBID) == "" {
		return item, nil
	}
	canonical, err := s.store.FindMediaItemByTMDBInLibrary(item.LibraryID, item.ItemType, item.TMDBID)
	if err != nil || canonical == nil || canonical.ID == item.ID {
		return item, nil
	}
	if mErr := s.store.MergeMediaItemInto(item.ID, canonical.ID); mErr != nil {
		return nil, mErr
	}
	reloaded, gErr := s.store.GetMediaItem(canonical.ID, "default")
	if gErr != nil {
		return nil, gErr
	}
	return reloaded, nil
}

func (s *Service) hydrateItem(ctx context.Context, itemID string, overwrite bool, inBatch bool) (*model.MediaItem, error) {
	if s == nil || s.store == nil {
		return nil, errors.New("media service store unavailable")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	itemID = strings.TrimSpace(itemID)
	if itemID == "" {
		return nil, errors.New("item id is required")
	}

	item, err := s.store.GetMediaItem(itemID, "default")
	if err != nil {
		return nil, err
	}

	// Hydrating an episode or season delegates to its parent series so all episodes receive stills & metadata.
	if (item.ItemType == "episode" || item.ItemType == "season") && item.SeriesID != "" {
		hydratedSer, hErr := s.hydrateItem(ctx, item.SeriesID, overwrite, inBatch)
		if hErr != nil {
			return nil, hErr
		}
		if refreshed, gErr := s.store.GetMediaItem(itemID, "default"); gErr == nil {
			return refreshed, nil
		}
		if item.ItemType == "episode" && hydratedSer != nil {
			if mergedEp, fErr := s.store.FindEpisodeItem(hydratedSer.ID, item.SeasonNumber, item.EpisodeNumber); fErr == nil && mergedEp != nil {
				return s.store.GetMediaItem(mergedEp.ID, "default")
			}
		}
		return s.store.GetMediaItem(itemID, "default")
	}

	writeNFO := s.shouldWriteNFO(item.LibraryID)
	downloadArt := s.shouldDownloadArtwork()
	hasTMDBKey := s.tmdb != nil && s.cfgMgr != nil && strings.TrimSpace(s.cfgMgr.ReadOnly().TMDB.APIKey) != ""
	fanartEnabled := s.fanart != nil && s.cfgMgr != nil && s.cfgMgr.ReadOnly().Fanart.Enabled && strings.TrimSpace(s.cfgMgr.ReadOnly().Fanart.APIKey) != ""
	bgmEnabled := s.bangumi != nil && s.cfgMgr != nil && s.cfgMgr.ReadOnly().Bangumi.Enabled

	switch item.ItemType {
	case "movie":
		var tmdbErr error
		tmdbMatched := false
		if hasTMDBKey {
			if item.TMDBID == "" {
				info, sErr := s.tmdb.SearchAndVerify(ctx, item.Title, item.Year, model.MediaTypeMovie)
				if sErr != nil {
					tmdbErr = sErr
				} else if info != nil {
					tmdbMatched = true
					item.TMDBID = info.TMDBID
					merged, mErr := s.mergeIntoCanonicalIfDuplicate(item)
					if mErr != nil {
						return nil, mErr
					}
					item = merged
					itemID = item.ID

					applyHydratedString(&item.Title, info.Title, overwrite)
					applyHydratedString(&item.OriginalTitle, info.OriginalTitle, overwrite)
					applyHydratedString(&item.Year, info.Year, overwrite)
					if info.Overview != "" && item.Overview == "" {
						item.Overview = info.Overview
					}
					setRemoteArtworkIfNoLocal(&item.PosterPath, info.PosterPath)
				}
			} else {
				merged, mErr := s.mergeIntoCanonicalIfDuplicate(item)
				if mErr != nil {
					return nil, mErr
				}
				item = merged
				itemID = item.ID
			}

			if item.TMDBID != "" {
				details, dErr := s.tmdb.GetMovieDetails(ctx, item.TMDBID)
				if dErr != nil {
					tmdbErr = dErr
				} else if details != nil {
					tmdbMatched = true
					applyHydratedString(&item.Title, details.Title, overwrite)
					applyHydratedString(&item.OriginalTitle, details.OriginalTitle, overwrite)
					applyHydratedString(&item.IMDBID, details.IMDBID, overwrite)
					if details.ReleaseDate != "" {
						applyHydratedString(&item.ReleaseDate, details.ReleaseDate, overwrite)
						if len(details.ReleaseDate) >= 4 {
							applyHydratedString(&item.Year, details.ReleaseDate[:4], overwrite)
						}
					}
					applyHydratedString(&item.Overview, details.Overview, overwrite)
					applyHydratedString(&item.Tagline, details.Tagline, overwrite)
					if details.VoteAverage > 0 && (overwrite || item.Rating == 0) {
						item.Rating = details.VoteAverage
					}
					applyHydratedString(&item.Status, details.Status, overwrite)
					if len(details.GenreNames) > 0 && (overwrite || len(item.Genres) == 0) {
						item.Genres = details.GenreNames
					}
					if len(details.Cast) > 0 && (overwrite || len(item.Cast) == 0) {
						item.Cast = details.Cast
					}
					if details.CollectionID != "" && (overwrite || item.CollectionTMDBID == "") {
						item.CollectionTMDBID = details.CollectionID
						applyHydratedString(&item.CollectionName, details.CollectionName, overwrite)
					}
					setRemoteArtworkIfNoLocal(&item.PosterPath, details.PosterPath)
					setRemoteArtworkIfNoLocal(&item.BackdropPath, details.BackdropPath)
					setRemoteArtworkIfNoLocal(&item.LogoPath, details.LogoPath)
				}
			}
		}

		// Optional Fanart.tv HD ClearLogo / artwork enrichment for movies.
		fallbackEnriched := false
		if fanartEnabled && (item.LogoPath == "" || item.PosterPath == "" || item.BackdropPath == "") {
			if lookupID := firstNonEmpty(item.TMDBID, item.IMDBID); lookupID != "" {
				fCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
				art, fErr := s.fanart.GetMovieArtwork(fCtx, lookupID)
				cancel()
				if fErr == nil && art != nil {
					if art.LogoURL != "" {
						setRemoteArtworkIfEmpty(&item.LogoPath, art.LogoURL)
						fallbackEnriched = true
					}
					if art.PosterURL != "" {
						setRemoteArtworkIfEmpty(&item.PosterPath, art.PosterURL)
						fallbackEnriched = true
					}
					if art.BackdropURL != "" {
						setRemoteArtworkIfEmpty(&item.BackdropPath, art.BackdropURL)
						fallbackEnriched = true
					}
				}
			}
		}

		// Douban fallback when poster / overview / rating are still missing.
		if s.douban != nil && (item.PosterPath == "" || item.Overview == "" || item.Rating == 0) {
			if s.hydrateFromDouban(ctx, item, false, overwrite && !tmdbMatched) {
				fallbackEnriched = true
			}
		}

		if tmdbErr != nil && !tmdbMatched && !fallbackEnriched {
			return nil, tmdbErr
		}

		if downloadArt {
			s.downloadSidecarArtworkForMovie(ctx, item, overwrite)
		}

		if err := s.store.UpsertMediaItem(item); err != nil {
			return nil, err
		}
		if !inBatch && item.CollectionTMDBID != "" {
			_ = s.store.SyncTMDBCollections()
		}
		if writeNFO {
			_ = s.writeMovieNFOForItem(item, overwrite)
		}

	case "series":
		isAnime := s.isAnimeSeriesItem(item)
		var (
			tmdbErr     error
			tmdbMatched bool
			tmdbDetails *ai.TMDBTVDetails
			tvdbID      string
		)
		if hasTMDBKey {
			if item.TMDBID == "" {
				mt := model.MediaTypeTV
				if isAnime {
					mt = model.MediaTypeAnime
				}
				info, sErr := s.tmdb.SearchAndVerify(ctx, item.Title, item.Year, mt)
				if sErr != nil {
					tmdbErr = sErr
				} else if info != nil {
					tmdbMatched = true
					if info.MediaType == model.MediaTypeAnime {
						isAnime = true
					}
					item.TMDBID = info.TMDBID
					merged, mErr := s.mergeIntoCanonicalIfDuplicate(item)
					if mErr != nil {
						return nil, mErr
					}
					item = merged
					itemID = item.ID

					applyHydratedString(&item.Title, info.Title, overwrite)
					applyHydratedString(&item.OriginalTitle, info.OriginalTitle, overwrite)
					applyHydratedString(&item.Year, info.Year, overwrite)
					if info.Overview != "" && item.Overview == "" {
						item.Overview = info.Overview
					}
					setRemoteArtworkIfNoLocal(&item.PosterPath, info.PosterPath)
				}
			} else {
				merged, mErr := s.mergeIntoCanonicalIfDuplicate(item)
				if mErr != nil {
					return nil, mErr
				}
				item = merged
				itemID = item.ID
			}

			if item.TMDBID != "" {
				details, dErr := s.tmdb.GetTVDetails(ctx, item.TMDBID)
				if dErr != nil {
					tmdbErr = dErr
				} else if details != nil {
					tmdbMatched = true
					tmdbDetails = details
					tvdbID = strings.TrimSpace(details.TVDBID)
					for _, gid := range details.GenreIDs {
						if gid == 16 {
							isAnime = true
							break
						}
					}
					applyHydratedString(&item.Title, details.Name, overwrite)
					applyHydratedString(&item.OriginalTitle, details.OriginalName, overwrite)
					applyHydratedString(&item.IMDBID, details.IMDBID, overwrite)
					if details.FirstAirDate != "" {
						applyHydratedString(&item.ReleaseDate, details.FirstAirDate, overwrite)
						if len(details.FirstAirDate) >= 4 {
							applyHydratedString(&item.Year, details.FirstAirDate[:4], overwrite)
						}
					}
					applyHydratedString(&item.Overview, details.Overview, overwrite)
					applyHydratedString(&item.Tagline, details.Tagline, overwrite)
					if details.VoteAverage > 0 && (overwrite || item.Rating == 0) {
						item.Rating = details.VoteAverage
					}
					applyHydratedString(&item.Status, details.Status, overwrite)
					if len(details.GenreNames) > 0 && (overwrite || len(item.Genres) == 0) {
						item.Genres = details.GenreNames
					}
					if len(details.Cast) > 0 && (overwrite || len(item.Cast) == 0) {
						item.Cast = details.Cast
					}
					setRemoteArtworkIfNoLocal(&item.PosterPath, details.PosterPath)
					setRemoteArtworkIfNoLocal(&item.BackdropPath, details.BackdropPath)
					setRemoteArtworkIfNoLocal(&item.LogoPath, details.LogoPath)
				}
			}
		}

		fallbackEnriched := false
		// Optional Fanart.tv HD ClearLogo / artwork enrichment for TV/Anime (requires TVDB ID from TMDB external_ids).
		if fanartEnabled && tvdbID != "" && (item.LogoPath == "" || item.PosterPath == "" || item.BackdropPath == "") {
			fCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
			art, fErr := s.fanart.GetTVArtwork(fCtx, tvdbID)
			cancel()
			if fErr == nil && art != nil {
				if art.LogoURL != "" {
					setRemoteArtworkIfEmpty(&item.LogoPath, art.LogoURL)
					fallbackEnriched = true
				}
				if art.PosterURL != "" {
					setRemoteArtworkIfEmpty(&item.PosterPath, art.PosterURL)
					fallbackEnriched = true
				}
				if art.BackdropURL != "" {
					setRemoteArtworkIfEmpty(&item.BackdropPath, art.BackdropURL)
					fallbackEnriched = true
				}
			}
		}

		// Bangumi fallback for Anime when poster / overview / rating are still missing.
		if isAnime && bgmEnabled && (item.PosterPath == "" || item.Overview == "" || item.Rating == 0) {
			bCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
			subj, bErr := s.bangumi.SearchAnime(bCtx, item.Title, item.Year)
			cancel()
			if bErr == nil && subj != nil {
				applyHydratedString(&item.Overview, subj.Summary, overwrite && !tmdbMatched)
				if subj.Year != "" {
					applyHydratedString(&item.Year, subj.Year, overwrite && !tmdbMatched)
				}
				if subj.Date != "" {
					applyHydratedString(&item.ReleaseDate, subj.Date, overwrite && !tmdbMatched)
				}
				if subj.Rating > 0 && ((overwrite && !tmdbMatched) || item.Rating == 0) {
					item.Rating = subj.Rating
				}
				if subj.PosterURL != "" {
					setRemoteArtworkIfEmpty(&item.PosterPath, subj.PosterURL)
				}
				fallbackEnriched = true
			}
		}

		// Douban fallback for TV / Anime when poster / overview / rating are still missing.
		if s.douban != nil && (item.PosterPath == "" || item.Overview == "" || item.Rating == 0) {
			if s.hydrateFromDouban(ctx, item, true, overwrite && !tmdbMatched) {
				fallbackEnriched = true
			}
		}

		if tmdbErr != nil && !tmdbMatched && !fallbackEnriched {
			return nil, tmdbErr
		}

		if downloadArt {
			s.downloadSidecarArtworkForSeries(ctx, item, overwrite)
		}

		if err := s.store.UpsertMediaItem(item); err != nil {
			return nil, err
		}
		if writeNFO {
			_ = s.writeTVShowNFOForItem(item, overwrite)
		}

		if tmdbDetails != nil {
			// Hydrate local seasons and episodes with TMDB season details & stills.
			s.hydrateSeriesSeasonsAndEpisodes(ctx, item, tmdbDetails, writeNFO, downloadArt, overwrite)
		}
	}

	if !inBatch {
		s.mirrorCatalogToEmbyItems()
	}

	return s.store.GetMediaItem(itemID, "default")
}

func (s *Service) isAnimeSeriesItem(item *model.MediaItem) bool {
	if item == nil {
		return false
	}
	if s.store != nil && item.LibraryID != "" {
		if lib, err := s.store.GetMediaLibraryConfig(item.LibraryID); err == nil && lib != nil && lib.MediaType == "anime" {
			return true
		}
	}
	for _, g := range item.Genres {
		gl := strings.ToLower(strings.TrimSpace(g))
		if gl == "animation" || gl == "anime" || strings.Contains(gl, "动画") || strings.Contains(gl, "动漫") {
			return true
		}
	}
	return false
}

func (s *Service) hydrateFromDouban(ctx context.Context, item *model.MediaItem, isSeries, overwrite bool) bool {
	if s == nil || s.douban == nil || item == nil {
		return false
	}
	var matched *model.DoubanItem
	if id := strings.TrimSpace(item.DoubanID); id != "" {
		dbCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		det, err := s.douban.GetDetail(dbCtx, id)
		cancel()
		if err == nil && det != nil {
			matched = det
		}
	}
	if matched == nil && strings.TrimSpace(item.Title) != "" {
		dbCtx, cancel := context.WithTimeout(ctx, 6*time.Second)
		candidates, err := s.douban.Search(dbCtx, item.Title)
		cancel()
		if err == nil && len(candidates) > 0 {
			matched = pickBestDoubanForMediaItem(item, isSeries, candidates)
		}
	}
	if matched == nil {
		return false
	}
	enriched := false
	if id := strings.TrimSpace(matched.DoubanID); id != "" && item.DoubanID == "" {
		item.DoubanID = id
		enriched = true
	}
	if matched.Summary != "" && (overwrite || item.Overview == "") {
		item.Overview = strings.TrimSpace(matched.Summary)
		enriched = true
	}
	if matched.Rating > 0 && (overwrite || item.Rating == 0) {
		item.Rating = matched.Rating
		enriched = true
	}
	if matched.Year != "" && (overwrite || item.Year == "") {
		item.Year = strings.TrimSpace(matched.Year)
		enriched = true
	}
	if matched.PosterURL != "" {
		before := item.PosterPath
		setRemoteArtworkIfEmpty(&item.PosterPath, matched.PosterURL)
		if item.PosterPath != before {
			enriched = true
		}
	}
	return enriched
}

func pickBestDoubanForMediaItem(item *model.MediaItem, isSeries bool, candidates []model.DoubanItem) *model.DoubanItem {
	if item == nil || len(candidates) == 0 {
		return nil
	}
	wantTitle := ai.NormalizeTitle(item.Title)
	wantOrig := ai.NormalizeTitle(item.OriginalTitle)
	wantYear, _ := strconv.Atoi(strings.TrimSpace(item.Year))

	var best *model.DoubanItem
	bestScore := 0
	for i := range candidates {
		c := candidates[i]
		if isSeries {
			if c.MediaType == model.MediaTypeMovie {
				continue
			}
		} else {
			if c.MediaType == model.MediaTypeTV || c.MediaType == model.MediaTypeAnime {
				continue
			}
		}
		score := 0
		ct := ai.NormalizeTitle(c.Title)
		co := ai.NormalizeTitle(c.OriginalTitle)
		switch {
		case wantTitle != "" && (ct == wantTitle || co == wantTitle):
			score += 100
		case wantOrig != "" && (ct == wantOrig || co == wantOrig):
			score += 95
		case wantTitle != "" && ct != "" && (strings.Contains(ct, wantTitle) || strings.Contains(wantTitle, ct)):
			score += 60
		default:
			continue
		}
		if wantYear > 0 && c.Year != "" {
			if cy, err := strconv.Atoi(strings.TrimSpace(c.Year)); err == nil && cy > 0 {
				diff := cy - wantYear
				if diff < 0 {
					diff = -diff
				}
				switch {
				case diff == 0:
					score += 30
				case diff == 1:
					score += 15
				case diff >= 3:
					score -= 50
				}
			}
		}
		if strings.TrimSpace(c.PosterURL) != "" {
			score += 10
		}
		if score > bestScore {
			bestScore = score
			cp := c
			best = &cp
		}
	}
	if bestScore < 60 {
		return nil
	}
	return best
}

func (s *Service) downloadSidecarArtworkForMovie(ctx context.Context, item *model.MediaItem, overwrite bool) {
	if s == nil || s.artwork == nil || item == nil {
		return
	}
	var dir, stem string
	if len(item.Files) > 0 && strings.TrimSpace(item.Files[0].Path) != "" {
		p := item.Files[0].Path
		dir = filepath.Dir(p)
		base := filepath.Base(p)
		stem = strings.TrimSuffix(base, filepath.Ext(base))
	} else if strings.TrimSpace(item.DirPath) != "" {
		dir = item.DirPath
	}
	if strings.TrimSpace(dir) == "" {
		return
	}
	useStemNames := s.isProtectedCategoryOrRootDir(item.LibraryID, dir)
	if useStemNames && stem == "" {
		return
	}
	posterName, fanartName, logoName := "poster", "fanart", "clearlogo"
	if useStemNames {
		posterName = stem + "-poster"
		fanartName = stem + "-fanart"
		logoName = stem + "-clearlogo"
	}
	s.persistSidecarSlot(ctx, dir, posterName, "w780", &item.PosterPath, overwrite)
	s.persistSidecarSlot(ctx, dir, fanartName, "w1280", &item.BackdropPath, overwrite)
	s.persistSidecarSlot(ctx, dir, logoName, "original", &item.LogoPath, overwrite)
}

func (s *Service) downloadSidecarArtworkForSeries(ctx context.Context, item *model.MediaItem, overwrite bool) {
	if s == nil || s.artwork == nil || item == nil || strings.TrimSpace(item.DirPath) == "" {
		return
	}
	if s.isProtectedCategoryOrRootDir(item.LibraryID, item.DirPath) {
		return
	}
	s.persistSidecarSlot(ctx, item.DirPath, "poster", "w780", &item.PosterPath, overwrite)
	s.persistSidecarSlot(ctx, item.DirPath, "fanart", "w1280", &item.BackdropPath, overwrite)
	s.persistSidecarSlot(ctx, item.DirPath, "clearlogo", "original", &item.LogoPath, overwrite)
}

func (s *Service) persistSidecarSlot(ctx context.Context, targetDir, baseName, fetchSize string, refField *string, overwrite bool) {
	if refField == nil {
		return
	}
	ref := strings.TrimSpace(*refField)
	if ref == "" || !isAnyRemoteArtworkRef(ref) {
		return
	}
	dlCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	written, err := s.artwork.WriteSidecarFromRef(dlCtx, targetDir, baseName, ref, fetchSize, overwrite)
	if err == nil && written != "" {
		*refField = written
	}
}

func (s *Service) hydrateSeriesSeasonsAndEpisodes(ctx context.Context, series *model.MediaItem, details *ai.TMDBTVDetails, writeNFO, downloadArt, overwrite bool) {
	if series == nil || details == nil || s.store == nil {
		return
	}

	// Update seasons metadata from TMDBTVDetails.Seasons.
	seasons, err := s.store.ListMediaChildren(series.ID, "season", "default")
	if err == nil && len(seasons) > 0 {
		byNum := make(map[int]ai.TMDBSeasonInfo, len(details.Seasons))
		for _, ts := range details.Seasons {
			byNum[ts.SeasonNumber] = ts
		}
		for i := range seasons {
			if ts, ok := byNum[seasons[i].SeasonNumber]; ok {
				applyHydratedSeasonTitle(&seasons[i].Title, ts.Name, overwrite)
				if ts.AirDate != "" {
					applyHydratedString(&seasons[i].ReleaseDate, ts.AirDate, overwrite)
					if len(ts.AirDate) >= 4 {
						applyHydratedString(&seasons[i].Year, ts.AirDate[:4], overwrite)
					}
				}
				setRemoteArtworkIfNoLocal(&seasons[i].PosterPath, ts.PosterPath)
				if downloadArt && isAnyRemoteArtworkRef(seasons[i].PosterPath) {
					seasonDir := strings.TrimSpace(seasons[i].DirPath)
					if seasonDir != "" && filepath.Clean(seasonDir) != filepath.Clean(series.DirPath) && !s.isProtectedCategoryOrRootDir(series.LibraryID, seasonDir) {
						s.persistSidecarSlot(ctx, seasonDir, "poster", "w780", &seasons[i].PosterPath, overwrite)
					} else if strings.TrimSpace(series.DirPath) != "" && !s.isProtectedCategoryOrRootDir(series.LibraryID, series.DirPath) {
						base := fmt.Sprintf("season%02d-poster", seasons[i].SeasonNumber)
						if seasons[i].SeasonNumber == 0 {
							base = "season-specials-poster"
						}
						s.persistSidecarSlot(ctx, series.DirPath, base, "w780", &seasons[i].PosterPath, overwrite)
					}
				}
				_ = s.store.UpsertMediaItem(&seasons[i])
			}
		}
	}

	// Hydrate episodes grouped by season number.
	episodes, err := s.store.ListSeriesEpisodes(series.ID, "default")
	if err != nil || len(episodes) == 0 {
		return
	}
	epsBySeason := make(map[int][]*model.MediaItem)
	for i := range episodes {
		epsBySeason[episodes[i].SeasonNumber] = append(epsBySeason[episodes[i].SeasonNumber], &episodes[i])
	}

	for seasonNum, epList := range epsBySeason {
		if ctx.Err() != nil {
			return
		}
		tmdbEps, tErr := s.tmdb.GetTVSeasonEpisodes(ctx, series.TMDBID, seasonNum)
		if tErr != nil || len(tmdbEps) == 0 {
			continue
		}
		byEpNum := make(map[int]ai.TMDBEpisodeInfo, len(tmdbEps))
		for _, te := range tmdbEps {
			byEpNum[te.EpisodeNumber] = te
		}
		for _, ep := range epList {
			te, ok := byEpNum[ep.EpisodeNumber]
			if !ok {
				continue
			}
			applyHydratedEpisodeTitle(&ep.Title, te.Name, overwrite)
			applyHydratedString(&ep.Overview, te.Overview, overwrite)
			if te.AirDate != "" {
				applyHydratedString(&ep.ReleaseDate, te.AirDate, overwrite)
				if len(te.AirDate) >= 4 {
					applyHydratedString(&ep.Year, te.AirDate[:4], overwrite)
				}
			}
			if te.VoteAverage > 0 && (overwrite || ep.Rating == 0) {
				ep.Rating = te.VoteAverage
			}
			setRemoteArtworkIfNoLocal(&ep.StillPath, te.StillPath)

			var fullEp *model.MediaItem
			if downloadArt || writeNFO {
				if loaded, gErr := s.store.GetMediaItem(ep.ID, "default"); gErr == nil && loaded != nil {
					fullEp = loaded
				}
			}
			if downloadArt && fullEp != nil && len(fullEp.Files) > 0 && strings.TrimSpace(fullEp.Files[0].Path) != "" && isAnyRemoteArtworkRef(ep.StillPath) {
				epFile := fullEp.Files[0].Path
				epDir := filepath.Dir(epFile)
				epStem := strings.TrimSuffix(filepath.Base(epFile), filepath.Ext(epFile))
				if epStem != "" {
					s.persistSidecarSlot(ctx, epDir, epStem+"-thumb", "w780", &ep.StillPath, overwrite)
				}
			}

			_ = s.store.UpsertMediaItem(ep)

			if writeNFO && fullEp != nil {
				fullEp.Title = ep.Title
				fullEp.Overview = ep.Overview
				fullEp.ReleaseDate = ep.ReleaseDate
				fullEp.Year = ep.Year
				fullEp.Rating = ep.Rating
				_ = s.writeEpisodeNFOForItem(fullEp, overwrite)
			}
		}
	}
}

func (s *Service) shouldWriteNFO(libraryID string) bool {
	if s == nil {
		return false
	}
	if s.store != nil && strings.TrimSpace(libraryID) != "" {
		if lib, err := s.store.GetMediaLibraryConfig(libraryID); err == nil && lib != nil {
			return lib.WriteNFO
		}
	}
	if s.cfgMgr != nil {
		return s.cfgMgr.ReadOnly().Media.WriteNFO
	}
	return false
}

func (s *Service) isProtectedCategoryOrRootDir(libraryID, dirPath string) bool {
	cleanDir := filepath.Clean(strings.TrimSpace(dirPath))
	if cleanDir == "" || cleanDir == "." || cleanDir == string(filepath.Separator) {
		return true
	}
	if isRootOrCategoryDir(cleanDir, "") {
		return true
	}
	if s == nil {
		return false
	}
	if s.store != nil && strings.TrimSpace(libraryID) != "" {
		if lib, err := s.store.GetMediaLibraryConfig(libraryID); err == nil && lib != nil {
			for _, p := range lib.Paths {
				if isRootOrCategoryDir(cleanDir, p) {
					return true
				}
			}
		}
	}
	if s.cfgMgr != nil {
		cfg := s.cfgMgr.ReadOnly()
		for _, p := range []string{
			cfg.Organizer.MoviePath,
			cfg.Organizer.TVPath,
			cfg.Organizer.AnimePath,
			cfg.Organizer.EducationPath,
			cfg.Organizer.UnknownPath,
		} {
			if strings.TrimSpace(p) != "" && isRootOrCategoryDir(cleanDir, p) {
				return true
			}
		}
		for _, cl := range cfg.Media.CustomLibraries {
			for _, p := range cl.Paths {
				if strings.TrimSpace(p) != "" && isRootOrCategoryDir(cleanDir, p) {
					return true
				}
			}
		}
	}
	return false
}

func mergeNFOMetadata(existing *NFOMetadata, incoming NFOMetadata, overwrite bool) NFOMetadata {
	if existing == nil {
		return incoming
	}
	if overwrite {
		out := incoming
		out.Tags = mergeUniqueCleanStrings(existing.Tags, incoming.Tags)
		if out.SortTitle == "" {
			out.SortTitle = existing.SortTitle
		}
		if out.DoubanID == "" {
			out.DoubanID = existing.DoubanID
		}
		if out.SetName == "" {
			out.SetName = existing.SetName
		}
		return out
	}
	// Non-destructive merge: preserve all non-empty user fields in existing NFO and only fill empty slots.
	out := *existing
	if out.ItemType == "" {
		out.ItemType = incoming.ItemType
	}
	if strings.TrimSpace(out.Title) == "" || (out.ItemType == "episode" && rePlaceholderEpTitle.MatchString(strings.TrimSpace(out.Title))) {
		if incoming.Title != "" {
			out.Title = incoming.Title
		}
	}
	if strings.TrimSpace(out.OriginalTitle) == "" {
		out.OriginalTitle = incoming.OriginalTitle
	}
	if strings.TrimSpace(out.SortTitle) == "" {
		out.SortTitle = incoming.SortTitle
	}
	if strings.TrimSpace(out.Year) == "" {
		out.Year = incoming.Year
	}
	if strings.TrimSpace(out.Premiered) == "" {
		out.Premiered = incoming.Premiered
	}
	if strings.TrimSpace(out.Plot) == "" {
		out.Plot = incoming.Plot
	}
	if strings.TrimSpace(out.Tagline) == "" {
		out.Tagline = incoming.Tagline
	}
	if out.Rating <= 0 {
		out.Rating = incoming.Rating
	}
	if strings.TrimSpace(out.Status) == "" {
		out.Status = incoming.Status
	}
	if strings.TrimSpace(out.TMDBID) == "" {
		out.TMDBID = incoming.TMDBID
	}
	if strings.TrimSpace(out.IMDBID) == "" {
		out.IMDBID = incoming.IMDBID
	}
	if strings.TrimSpace(out.DoubanID) == "" {
		out.DoubanID = incoming.DoubanID
	}
	if len(out.Genres) == 0 {
		out.Genres = incoming.Genres
	}
	out.Tags = mergeUniqueCleanStrings(existing.Tags, incoming.Tags)
	if strings.TrimSpace(out.SetName) == "" {
		out.SetName = incoming.SetName
	}
	if !out.HasSeason && out.Season == 0 {
		out.Season = incoming.Season
	}
	if out.Episode == 0 {
		out.Episode = incoming.Episode
	}
	if len(out.Cast) == 0 {
		out.Cast = incoming.Cast
	}
	return out
}

func (s *Service) writeMovieNFOForItem(item *model.MediaItem, overwrite bool) error {
	if item == nil {
		return nil
	}
	var nfoPath string
	var dir string
	var stemNFO string
	if len(item.Files) > 0 && strings.TrimSpace(item.Files[0].Path) != "" {
		p := item.Files[0].Path
		dir = filepath.Dir(p)
		stemNFO = strings.TrimSuffix(p, filepath.Ext(p)) + ".nfo"
	} else if strings.TrimSpace(item.DirPath) != "" {
		dir = item.DirPath
	}

	// Reuse existing <stem>.nfo first, then existing movie.nfo (unless in root/category dir), before creating <stem>.nfo.
	if stemNFO != "" {
		if fi, err := os.Stat(stemNFO); err == nil && !fi.IsDir() {
			nfoPath = stemNFO
		}
	}
	if nfoPath == "" && dir != "" && !s.isProtectedCategoryOrRootDir(item.LibraryID, dir) {
		movieNFO := filepath.Join(dir, "movie.nfo")
		if fi, err := os.Stat(movieNFO); err == nil && !fi.IsDir() {
			nfoPath = movieNFO
		}
	}
	if nfoPath == "" {
		if stemNFO != "" {
			nfoPath = stemNFO
		} else if dir != "" && !s.isProtectedCategoryOrRootDir(item.LibraryID, dir) {
			nfoPath = filepath.Join(dir, "movie.nfo")
		}
	}
	if nfoPath == "" {
		return nil
	}

	meta := nfoFromMediaItem(item)
	if existing, err := ReadNFOFile(nfoPath); err == nil && existing != nil {
		meta = mergeNFOMetadata(existing, meta, overwrite)
	}
	return WriteMovieNFO(nfoPath, meta)
}

func (s *Service) writeTVShowNFOForItem(item *model.MediaItem, overwrite bool) error {
	if item == nil || strings.TrimSpace(item.DirPath) == "" {
		return nil
	}
	if s.isProtectedCategoryOrRootDir(item.LibraryID, item.DirPath) {
		return nil
	}
	nfoPath := filepath.Join(item.DirPath, "tvshow.nfo")
	meta := nfoFromMediaItem(item)
	if existing, err := ReadNFOFile(nfoPath); err == nil && existing != nil {
		meta = mergeNFOMetadata(existing, meta, overwrite)
	}
	return WriteTVShowNFO(nfoPath, meta)
}

func (s *Service) writeEpisodeNFOForItem(item *model.MediaItem, overwrite bool) error {
	if item == nil || len(item.Files) == 0 || strings.TrimSpace(item.Files[0].Path) == "" {
		return nil
	}
	p := item.Files[0].Path
	nfoPath := strings.TrimSuffix(p, filepath.Ext(p)) + ".nfo"
	meta := nfoFromMediaItem(item)
	if existing, err := ReadNFOFile(nfoPath); err == nil && existing != nil {
		meta = mergeNFOMetadata(existing, meta, overwrite)
	}
	return WriteEpisodeNFO(nfoPath, meta)
}

func nfoFromMediaItem(item *model.MediaItem) NFOMetadata {
	return NFOMetadata{
		ItemType:      item.ItemType,
		Title:         item.Title,
		OriginalTitle: item.OriginalTitle,
		SortTitle:     item.SortTitle,
		Year:          item.Year,
		Premiered:     item.ReleaseDate,
		Plot:          item.Overview,
		Tagline:       item.Tagline,
		Rating:        item.Rating,
		Status:        item.Status,
		TMDBID:        item.TMDBID,
		IMDBID:        item.IMDBID,
		DoubanID:      item.DoubanID,
		Genres:        item.Genres,
		Tags:          item.Tags,
		SetName:       item.CollectionName,
		Season:        item.SeasonNumber,
		Episode:       item.EpisodeNumber,
		Cast:          item.Cast,
	}
}

// ---------- Path, Filename & Stat Helpers ----------

func fileIDForPath(cleanPath string) string {
	return "mf_" + shortHash(filepath.Clean(cleanPath))
}

func subtitleIDFor(fileID, source string, streamIdx int, subPath string) string {
	normPath := ""
	if subPath != "" {
		normPath = filepath.Clean(subPath)
	}
	return "ms_" + shortHash(fileID+"|"+source+"|"+strconv.Itoa(streamIdx)+"|"+normPath)
}

func shortHash(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:8])
}

func isPathUnderDir(dir, target string) bool {
	dir = filepath.Clean(dir)
	target = filepath.Clean(target)
	if dir == target {
		return true
	}
	rel, err := filepath.Rel(dir, target)
	if err != nil {
		return false
	}
	return rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) && !filepath.IsAbs(rel)
}

func isRootOrCategoryDir(dir, libRoot string) bool {
	cleanDir := filepath.Clean(strings.TrimSpace(dir))
	if cleanDir == "" || cleanDir == "." || cleanDir == string(filepath.Separator) {
		return true
	}
	if libRoot != "" && cleanDir == filepath.Clean(libRoot) {
		return true
	}
	return knownSecondaryCategoryDirs[strings.ToLower(strings.TrimSpace(filepath.Base(cleanDir)))]
}

func parseSeasonDirName(name string) (int, bool) {
	trimmed := strings.TrimSpace(name)
	if trimmed == "" {
		return 0, false
	}
	m := reScannerSeasonDir.FindStringSubmatch(trimmed)
	if m == nil {
		return 0, false
	}
	if strings.EqualFold(trimmed, "specials") {
		return 0, true
	}
	for _, grp := range m[1:] {
		if grp != "" {
			if n, err := strconv.Atoi(grp); err == nil {
				return n, true
			}
		}
	}
	return 0, false
}

func fallbackExtractTitleYear(raw string) (title, year string) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return "", ""
	}
	if m := reScannerParenYear.FindStringSubmatch(s); m != nil {
		year = m[1]
		idx := reScannerParenYear.FindStringIndex(s)
		if idx != nil && idx[0] > 0 {
			s = s[:idx[0]]
		} else {
			s = reScannerParenYear.ReplaceAllString(s, " ")
		}
	}
	s = reScannerTechSuffix.ReplaceAllString(s, "")
	s = strings.ReplaceAll(s, ".", " ")
	s = strings.ReplaceAll(s, "_", " ")
	s = strings.Trim(s, " -·[]()")
	s = strings.Join(strings.Fields(s), " ")
	return s, year
}

func extractFallbackSeasonEpisode(stem string) (season int, hasSeason bool, episode int) {
	m := reScannerEpisodeHint.FindStringSubmatch(stem)
	if m == nil {
		return 0, false, 0
	}
	if m[1] != "" && m[2] != "" {
		s, _ := strconv.Atoi(m[1])
		e, _ := strconv.Atoi(m[2])
		return s, true, e
	}
	if m[3] != "" {
		e, _ := strconv.Atoi(m[3])
		return 0, false, e
	}
	if m[4] != "" && m[5] != "" {
		s, _ := strconv.Atoi(m[4])
		e, _ := strconv.Atoi(m[5])
		return s, true, e
	}
	return 0, false, 0
}

func isJunkSampleFilename(name string) bool {
	stem := strings.TrimSuffix(name, filepath.Ext(name))
	return reScannerJunkToken.MatchString(stem)
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if t := strings.TrimSpace(v); t != "" {
			return t
		}
	}
	return ""
}

func mergeUniqueCleanStrings(base, extra []string) []string {
	if len(base) == 0 && len(extra) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(base)+len(extra))
	out := make([]string, 0, len(base)+len(extra))
	for _, list := range [][]string{base, extra} {
		for _, raw := range list {
			s := strings.TrimSpace(raw)
			if s == "" {
				continue
			}
			key := strings.ToLower(s)
			if _, ok := seen[key]; ok {
				continue
			}
			seen[key] = struct{}{}
			out = append(out, s)
		}
	}
	return out
}

// statDevIno extracts POSIX st_dev / st_ino from os.FileInfo without CGO or OS-specific build files.
func statDevIno(fi os.FileInfo) (dev, ino uint64) {
	if fi == nil || fi.Sys() == nil {
		return 0, 0
	}
	v := reflect.ValueOf(fi.Sys())
	if v.Kind() == reflect.Pointer {
		if v.IsNil() {
			return 0, 0
		}
		v = v.Elem()
	}
	if v.Kind() != reflect.Struct {
		return 0, 0
	}
	dev = readStructUintField(v, "Dev")
	ino = readStructUintField(v, "Ino")
	return dev, ino
}

func readStructUintField(v reflect.Value, name string) uint64 {
	f := v.FieldByName(name)
	if !f.IsValid() {
		return 0
	}
	switch f.Kind() {
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		return f.Uint()
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		n := f.Int()
		if n < 0 {
			return 0
		}
		return uint64(n)
	default:
		return 0
	}
}

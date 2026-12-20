package media

import (
	"fmt"
	"sort"
	"strings"
	"time"

	"velabox/internal/ai"
	"velabox/internal/model"
	"velabox/internal/storage"
	"velabox/internal/store"
)

// snapItem is a pre-enriched, immutable hot media_items record held in catalogSnapshot.
type snapItem struct {
	raw              store.MediaSnapshotItem
	visible          bool
	libraryName      string
	seriesTitle      string
	effectiveAddedAt time.Time
	runtimeMS        int64
	resolution       string
	hdrType          string
	versionCount     int
	episodeCount     int
	seasonCount      int
	totalBytes       int64
	primaryFilePath  string
	has4K            bool
	has1080p         bool
	has720p          bool
	hasSD            bool
	sortTitleLower   string
	searchLower      string
	genresLower      map[string]struct{}
	normTitle        string
	normOrigTitle    string
}

func (si *snapItem) toModel(ws *model.MediaWatchState) model.MediaItem {
	it := model.MediaItem{
		ID:               si.raw.ID,
		LibraryID:        si.raw.LibraryID,
		ParentID:         si.raw.ParentID,
		SeriesID:         si.raw.SeriesID,
		ItemType:         si.raw.ItemType,
		Title:            si.raw.Title,
		OriginalTitle:    si.raw.OriginalTitle,
		SortTitle:        si.raw.SortTitle,
		Year:             si.raw.Year,
		ReleaseDate:      si.raw.ReleaseDate,
		SeasonNumber:     si.raw.SeasonNumber,
		EpisodeNumber:    si.raw.EpisodeNumber,
		TMDBID:           si.raw.TMDBID,
		IMDBID:           si.raw.IMDBID,
		DoubanID:         si.raw.DoubanID,
		Overview:         si.raw.Overview,
		Tagline:          si.raw.Tagline,
		Rating:           si.raw.Rating,
		Genres:           si.raw.Genres,
		Tags:             si.raw.Tags,
		Status:           si.raw.Status,
		PosterPath:       si.raw.PosterPath,
		BackdropPath:     si.raw.BackdropPath,
		LogoPath:         si.raw.LogoPath,
		StillPath:        si.raw.StillPath,
		DirPath:          si.raw.DirPath,
		CollectionTMDBID: si.raw.CollectionTMDBID,
		CollectionName:   si.raw.CollectionName,
		AddedAt:          si.raw.AddedAt,
		UpdatedAt:        si.raw.UpdatedAt,
		LibraryName:      si.libraryName,
		SeriesTitle:      si.seriesTitle,
		RuntimeMS:        si.runtimeMS,
		Resolution:       si.resolution,
		HDRType:          si.hdrType,
		VersionCount:     si.versionCount,
		EpisodeCount:     si.episodeCount,
		SeasonCount:      si.seasonCount,
		TotalBytes:       si.totalBytes,
	}
	if ws != nil {
		cp := *ws
		it.WatchState = &cp
	}
	return it
}

type snapCollection struct {
	collection model.MediaCollection
	itemIDs    []string
}

// catalogSnapshot is an immutable, lock-free-readable materialized view of VelaCinema's
// media catalog (~5 MiB for 4k items / 5.5k files). Rebuilt only when CatalogWriteGen advances.
type catalogSnapshot struct {
	gen              uint64
	libraries        []model.MediaLibrary
	libNames         map[string]string
	itemsByID        map[string]*snapItem
	topVisible       []*snapItem
	visibleAll       []*snapItem
	episodesBySeries map[string][]*snapItem
	episodesBySeason map[string][]*snapItem
	seasonsBySeries  map[string][]*snapItem
	filesByItem      map[string][]store.MediaSnapshotFile // active (missing=0) sorted best-first
	filesByID        map[string]store.MediaSnapshotFile   // all files for O(1) lookup
	allActiveFiles   []store.MediaSnapshotFile
	moviesByTMDB     map[string]*snapItem
	seriesByTMDB     map[string]*snapItem
	collections      []snapCollection
	collectionsByID  map[string]*snapCollection
	baseStats        model.MediaStats
	builtAt          time.Time
}

// watchSnapshot is an immutable map of persisted media_watch_state rows keyed by profileID -> itemID.
// Rebuilt independently from catalogSnapshot so playback heartbeats never rebuild the catalog.
type watchSnapshot struct {
	gen       uint64
	byProfile map[string]map[string]model.MediaWatchState
}

func buildCatalogSnapshot(gen uint64, raw *store.CatalogSnapshotRawData) *catalogSnapshot {
	snap := &catalogSnapshot{
		gen:              gen,
		builtAt:          time.Now().UTC().Truncate(time.Second),
		libNames:         make(map[string]string, len(raw.Libraries)),
		itemsByID:        make(map[string]*snapItem, len(raw.Items)),
		episodesBySeries: make(map[string][]*snapItem),
		episodesBySeason: make(map[string][]*snapItem),
		seasonsBySeries:  make(map[string][]*snapItem),
		filesByItem:      make(map[string][]store.MediaSnapshotFile, len(raw.Files)),
		filesByID:        make(map[string]store.MediaSnapshotFile, len(raw.Files)),
		moviesByTMDB:     make(map[string]*snapItem),
		seriesByTMDB:     make(map[string]*snapItem),
		collectionsByID:  make(map[string]*snapCollection, len(raw.Collections)),
	}

	// 1. Libraries map & latest scan time
	snap.libraries = make([]model.MediaLibrary, len(raw.Libraries))
	var latestScan *time.Time
	for i, lib := range raw.Libraries {
		cp := lib
		cp.Paths = append([]string(nil), lib.Paths...)
		cp.ItemCount = 0
		cp.FileCount = 0
		cp.TotalBytes = 0
		snap.libraries[i] = cp
		snap.libNames[lib.ID] = lib.Name
		if lib.LastScannedAt != nil && (latestScan == nil || lib.LastScannedAt.After(*latestScan)) {
			t := *lib.LastScannedAt
			latestScan = &t
		}
	}

	// 2. Index files by ID and group active vs missing counts by item_id
	missingCountByItem := make(map[string]int)
	for _, f := range raw.Files {
		snap.filesByID[f.ID] = f
		if f.Missing {
			missingCountByItem[f.ItemID]++
			continue
		}
		snap.filesByItem[f.ItemID] = append(snap.filesByItem[f.ItemID], f)
		snap.allActiveFiles = append(snap.allActiveFiles, f)
	}
	for itemID, files := range snap.filesByItem {
		if len(files) > 1 {
			sort.Slice(files, func(i, j int) bool {
				if files[i].Width != files[j].Width {
					return files[i].Width > files[j].Width
				}
				if files[i].Height != files[j].Height {
					return files[i].Height > files[j].Height
				}
				if files[i].Size != files[j].Size {
					return files[i].Size > files[j].Size
				}
				return files[i].Path < files[j].Path
			})
			snap.filesByItem[itemID] = files
		}
	}

	// 3. Wrap items & pre-build search/sort keys
	allItems := make([]*snapItem, len(raw.Items))
	for i := range raw.Items {
		it := raw.Items[i]
		sortKey := it.SortTitle
		if sortKey == "" {
			sortKey = it.Title
		}
		var sb strings.Builder
		sb.Grow(len(it.Title) + len(it.OriginalTitle) + 32)
		sb.WriteString(strings.ToLower(it.Title))
		sb.WriteByte(0)
		sb.WriteString(strings.ToLower(it.OriginalTitle))
		for _, g := range it.Genres {
			sb.WriteByte(0)
			sb.WriteString(strings.ToLower(g))
		}
		for _, tg := range it.Tags {
			sb.WriteByte(0)
			sb.WriteString(strings.ToLower(tg))
		}
		for _, cn := range it.CastNames {
			sb.WriteByte(0)
			sb.WriteString(strings.ToLower(cn))
		}
		if it.Year != "" {
			sb.WriteByte(0)
			sb.WriteString(strings.ToLower(it.Year))
		}
		if it.TMDBID != "" {
			sb.WriteByte(0)
			sb.WriteString(strings.ToLower(it.TMDBID))
		}
		if it.IMDBID != "" {
			sb.WriteByte(0)
			sb.WriteString(strings.ToLower(it.IMDBID))
		}
		if it.DoubanID != "" {
			sb.WriteByte(0)
			sb.WriteString(strings.ToLower(it.DoubanID))
		}
		var gSet map[string]struct{}
		if len(it.Genres) > 0 {
			gSet = make(map[string]struct{}, len(it.Genres))
			for _, g := range it.Genres {
				if lg := strings.ToLower(strings.TrimSpace(g)); lg != "" {
					gSet[lg] = struct{}{}
				}
			}
		}
		si := &snapItem{
			raw:              it,
			libraryName:      snap.libNames[it.LibraryID],
			effectiveAddedAt: it.AddedAt,
			sortTitleLower:   strings.ToLower(sortKey),
			searchLower:      sb.String(),
			genresLower:      gSet,
		}
		if it.ItemType == "movie" || it.ItemType == "series" {
			si.normTitle = ai.NormalizeTitle(it.Title)
			if it.OriginalTitle != "" {
				si.normOrigTitle = ai.NormalizeTitle(it.OriginalTitle)
			}
		}
		allItems[i] = si
		snap.itemsByID[it.ID] = si
	}

	// 4. Compute leaf visibility & file rollups, and track container active/missing files
	seriesHasActive := make(map[string]bool)
	seriesHasMissing := make(map[string]bool)
	seasonHasActive := make(map[string]bool)
	seasonHasMissing := make(map[string]bool)

	type bestFile struct {
		set bool
		f   store.MediaSnapshotFile
	}
	betterFile := func(a, b store.MediaSnapshotFile) bool {
		if a.Width != b.Width {
			return a.Width > b.Width
		}
		if a.Height != b.Height {
			return a.Height > b.Height
		}
		return a.Size > b.Size
	}
	seriesBest := make(map[string]bestFile)
	seasonBest := make(map[string]bestFile)
	seriesBytes := make(map[string]int64)
	seasonBytes := make(map[string]int64)
	type resFlags struct{ k4, p1080, p720, sd bool }
	seriesRes := make(map[string]resFlags)

	for _, si := range allItems {
		if si.raw.ItemType == "episode" && si.raw.SeriesID != "" {
			if ser := snap.itemsByID[si.raw.SeriesID]; ser != nil {
				si.seriesTitle = ser.raw.Title
			}
		}
		if si.raw.ItemType == "season" && si.raw.SeriesID != "" {
			if ser := snap.itemsByID[si.raw.SeriesID]; ser != nil {
				si.seriesTitle = ser.raw.Title
			}
		}

		if si.raw.ItemType == "series" || si.raw.ItemType == "season" {
			continue
		}

		act := snap.filesByItem[si.raw.ID]
		miss := missingCountByItem[si.raw.ID]
		si.visible = miss == 0 || len(act) > 0
		si.versionCount = len(act)

		for idx, f := range act {
			si.totalBytes += f.Size
			if idx == 0 {
				si.resolution = snapResolutionFromFile(f.Width, f.Height, f.VersionLabel)
				si.hdrType = f.HDRType
				si.runtimeMS = f.DurationMS
				si.primaryFilePath = f.Path
			}
			k4, p1080, p720, sd := classifyFileResolutionFlags(f.Width, f.Height, f.VersionLabel)
			si.has4K = si.has4K || k4
			si.has1080p = si.has1080p || p1080
			si.has720p = si.has720p || p720
			si.hasSD = si.hasSD || sd
		}

		if si.raw.ItemType == "episode" {
			if si.raw.SeriesID != "" {
				if len(act) > 0 {
					seriesHasActive[si.raw.SeriesID] = true
					seriesBytes[si.raw.SeriesID] += si.totalBytes
					rf := seriesRes[si.raw.SeriesID]
					rf.k4 = rf.k4 || si.has4K
					rf.p1080 = rf.p1080 || si.has1080p
					rf.p720 = rf.p720 || si.has720p
					rf.sd = rf.sd || si.hasSD
					seriesRes[si.raw.SeriesID] = rf
					bf := seriesBest[si.raw.SeriesID]
					if !bf.set || betterFile(act[0], bf.f) {
						seriesBest[si.raw.SeriesID] = bestFile{set: true, f: act[0]}
					}
				}
				if miss > 0 {
					seriesHasMissing[si.raw.SeriesID] = true
				}
			}
			if si.raw.ParentID != "" {
				if len(act) > 0 {
					seasonHasActive[si.raw.ParentID] = true
					seasonBytes[si.raw.ParentID] += si.totalBytes
					bf := seasonBest[si.raw.ParentID]
					if !bf.set || betterFile(act[0], bf.f) {
						seasonBest[si.raw.ParentID] = bestFile{set: true, f: act[0]}
					}
				}
				if miss > 0 {
					seasonHasMissing[si.raw.ParentID] = true
				}
			}
		}
	}

	// 5. Compute season & series visibility and group children
	for _, si := range allItems {
		switch si.raw.ItemType {
		case "season":
			si.visible = !seasonHasMissing[si.raw.ID] || seasonHasActive[si.raw.ID]
			si.totalBytes = seasonBytes[si.raw.ID]
			if bf := seasonBest[si.raw.ID]; bf.set {
				si.resolution = snapResolutionFromFile(bf.f.Width, bf.f.Height, bf.f.VersionLabel)
				si.hdrType = bf.f.HDRType
				si.runtimeMS = bf.f.DurationMS
			}
			if si.visible && si.raw.ParentID != "" {
				snap.seasonsBySeries[si.raw.ParentID] = append(snap.seasonsBySeries[si.raw.ParentID], si)
			}
		case "series":
			si.visible = !seriesHasMissing[si.raw.ID] || seriesHasActive[si.raw.ID]
			si.totalBytes = seriesBytes[si.raw.ID]
			if bf := seriesBest[si.raw.ID]; bf.set {
				si.resolution = snapResolutionFromFile(bf.f.Width, bf.f.Height, bf.f.VersionLabel)
				si.hdrType = bf.f.HDRType
				si.runtimeMS = bf.f.DurationMS
			}
			if rf, ok := seriesRes[si.raw.ID]; ok {
				si.has4K = rf.k4
				si.has1080p = rf.p1080
				si.has720p = rf.p720
				si.hasSD = rf.sd
			}
		case "episode":
			if si.visible {
				if si.raw.SeriesID != "" {
					snap.episodesBySeries[si.raw.SeriesID] = append(snap.episodesBySeries[si.raw.SeriesID], si)
				}
				if si.raw.ParentID != "" {
					snap.episodesBySeason[si.raw.ParentID] = append(snap.episodesBySeason[si.raw.ParentID], si)
				}
			}
		}
	}

	// 6. Roll up episode counts, season counts, effectiveAddedAt & sort children
	for serID, eps := range snap.episodesBySeries {
		sort.Slice(eps, func(i, j int) bool {
			if eps[i].raw.SeasonNumber != eps[j].raw.SeasonNumber {
				return eps[i].raw.SeasonNumber < eps[j].raw.SeasonNumber
			}
			if eps[i].raw.EpisodeNumber != eps[j].raw.EpisodeNumber {
				return eps[i].raw.EpisodeNumber < eps[j].raw.EpisodeNumber
			}
			return eps[i].raw.ID < eps[j].raw.ID
		})
		snap.episodesBySeries[serID] = eps
		if ser := snap.itemsByID[serID]; ser != nil {
			ser.episodeCount = len(eps)
			posSeasons := make(map[int]struct{})
			for _, ep := range eps {
				if ep.raw.SeasonNumber > 0 {
					posSeasons[ep.raw.SeasonNumber] = struct{}{}
				}
				if ep.raw.AddedAt.After(ser.effectiveAddedAt) {
					ser.effectiveAddedAt = ep.raw.AddedAt
				}
			}
			ser.seasonCount = len(posSeasons)
		}
	}
	for serID, seasons := range snap.seasonsBySeries {
		sort.Slice(seasons, func(i, j int) bool {
			if seasons[i].raw.SeasonNumber != seasons[j].raw.SeasonNumber {
				return seasons[i].raw.SeasonNumber < seasons[j].raw.SeasonNumber
			}
			return seasons[i].raw.ID < seasons[j].raw.ID
		})
		snap.seasonsBySeries[serID] = seasons
		if ser := snap.itemsByID[serID]; ser != nil && len(seasons) > 0 {
			ser.seasonCount = len(seasons)
		}
	}
	for seaID, eps := range snap.episodesBySeason {
		sort.Slice(eps, func(i, j int) bool {
			if eps[i].raw.EpisodeNumber != eps[j].raw.EpisodeNumber {
				return eps[i].raw.EpisodeNumber < eps[j].raw.EpisodeNumber
			}
			return eps[i].raw.ID < eps[j].raw.ID
		})
		snap.episodesBySeason[seaID] = eps
		if sea := snap.itemsByID[seaID]; sea != nil {
			sea.episodeCount = len(eps)
		}
	}

	// 7. Compute library stats, global baseStats, topVisible, and TMDB indexes
	libIdx := make(map[string]int, len(snap.libraries))
	for i := range snap.libraries {
		libIdx[snap.libraries[i].ID] = i
	}
	for _, si := range allItems {
		if !si.visible {
			continue
		}
		snap.visibleAll = append(snap.visibleAll, si)
		switch si.raw.ItemType {
		case "movie":
			snap.baseStats.MovieCount++
			if si.raw.TMDBID == "" && si.raw.IMDBID == "" && si.raw.DoubanID == "" {
				snap.baseStats.UnmatchedCount++
			}
			if si.raw.TMDBID != "" {
				if prev := snap.moviesByTMDB[si.raw.TMDBID]; prev == nil || si.raw.AddedAt.Before(prev.raw.AddedAt) || (si.raw.AddedAt.Equal(prev.raw.AddedAt) && si.raw.ID < prev.raw.ID) {
					snap.moviesByTMDB[si.raw.TMDBID] = si
				}
			}
			snap.topVisible = append(snap.topVisible, si)
			if idx, ok := libIdx[si.raw.LibraryID]; ok {
				snap.libraries[idx].ItemCount++
			}
		case "series":
			snap.baseStats.SeriesCount++
			if si.raw.TMDBID == "" && si.raw.IMDBID == "" && si.raw.DoubanID == "" {
				snap.baseStats.UnmatchedCount++
			}
			if si.raw.TMDBID != "" {
				if prev := snap.seriesByTMDB[si.raw.TMDBID]; prev == nil || si.raw.AddedAt.Before(prev.raw.AddedAt) || (si.raw.AddedAt.Equal(prev.raw.AddedAt) && si.raw.ID < prev.raw.ID) {
					snap.seriesByTMDB[si.raw.TMDBID] = si
				}
			}
			snap.topVisible = append(snap.topVisible, si)
			if idx, ok := libIdx[si.raw.LibraryID]; ok {
				snap.libraries[idx].ItemCount++
			}
		case "video":
			snap.baseStats.VideoCount++
			snap.topVisible = append(snap.topVisible, si)
			if idx, ok := libIdx[si.raw.LibraryID]; ok {
				snap.libraries[idx].ItemCount++
			}
		case "episode":
			snap.baseStats.EpisodeCount++
		}
	}

	for _, f := range snap.allActiveFiles {
		snap.baseStats.FileCount++
		snap.baseStats.TotalBytes += f.Size
		if owner := snap.itemsByID[f.ItemID]; owner != nil {
			if idx, ok := libIdx[owner.raw.LibraryID]; ok {
				snap.libraries[idx].FileCount++
				snap.libraries[idx].TotalBytes += f.Size
			}
		}
	}
	snap.baseStats.LastScannedAt = latestScan

	// 8. Persisted collections with visible item count & cover art
	snap.collections = make([]snapCollection, 0, len(raw.Collections))
	for _, rc := range raw.Collections {
		c := rc.Collection
		visIDs := make([]string, 0, len(rc.ItemIDs))
		for _, iid := range rc.ItemIDs {
			si := snap.itemsByID[iid]
			if si == nil || !si.visible {
				continue
			}
			visIDs = append(visIDs, iid)
			if c.PosterPath == "" && strings.TrimSpace(si.raw.PosterPath) != "" {
				c.PosterPath = si.raw.PosterPath
			}
			if c.BackdropPath == "" && strings.TrimSpace(si.raw.BackdropPath) != "" {
				c.BackdropPath = si.raw.BackdropPath
			}
		}
		c.ItemCount = len(visIDs)
		sc := snapCollection{collection: c, itemIDs: visIDs}
		snap.collections = append(snap.collections, sc)
	}
	for i := range snap.collections {
		snap.collectionsByID[snap.collections[i].collection.ID] = &snap.collections[i]
	}

	return snap
}

func snapResolutionFromFile(width, height int, versionLabel string) string {
	switch {
	case width >= 3200 || height >= 1800:
		return "4K"
	case width >= 1600 || height >= 900:
		return "1080p"
	case width >= 1000 || height >= 600:
		return "720p"
	case width > 0 || height > 0:
		return "SD"
	}
	lbl := strings.ToLower(versionLabel)
	switch {
	case strings.Contains(lbl, "4k") || strings.Contains(lbl, "2160"):
		return "4K"
	case strings.Contains(lbl, "1080"):
		return "1080p"
	case strings.Contains(lbl, "720"):
		return "720p"
	case strings.Contains(lbl, "480") || strings.Contains(lbl, "sd"):
		return "SD"
	default:
		return ""
	}
}

// classifyFileResolutionFlags mirrors store.buildResolutionFilterSQL identically.
func classifyFileResolutionFlags(w, h int, versionLabel string) (k4, p1080, p720, sd bool) {
	if w > 0 || h > 0 {
		switch {
		case w >= 3200 || h >= 1800:
			return true, false, false, false
		case w >= 1600 || h >= 900:
			return false, true, false, false
		case w >= 1000 || h >= 600:
			return false, false, true, false
		default:
			return false, false, false, true
		}
	}
	lbl := strings.ToLower(versionLabel)
	k4 = strings.Contains(lbl, "4k") || strings.Contains(lbl, "2160")
	p1080 = strings.Contains(lbl, "1080")
	p720 = strings.Contains(lbl, "720")
	sd = strings.Contains(lbl, "480") || strings.Contains(lbl, "sd")
	return
}

// ---------- Service Snapshot Accessors & In-Memory Query Engine ----------

func (s *Service) getCatalogSnapshot() (*catalogSnapshot, error) {
	if s == nil || s.store == nil {
		return nil, fmt.Errorf("media service store unavailable")
	}
	targetGen := s.store.CatalogWriteGen()
	if cur := s.catalogSnap.Load(); cur != nil && cur.gen == targetGen {
		return cur, nil
	}

	s.catalogSnapMu.Lock()
	defer s.catalogSnapMu.Unlock()

	targetGen = s.store.CatalogWriteGen()
	if cur := s.catalogSnap.Load(); cur != nil && cur.gen == targetGen {
		return cur, nil
	}
	raw, err := s.store.LoadCatalogSnapshotData()
	if err != nil {
		return nil, err
	}
	snap := buildCatalogSnapshot(targetGen, raw)
	// Only publish if no concurrent write happened while loading, or still store the
	// freshest built snapshot tagged with targetGen (next call will refresh if bumped).
	s.catalogSnap.Store(snap)
	return snap, nil
}

func (s *Service) getWatchSnapshot() (*watchSnapshot, error) {
	if s == nil || s.store == nil {
		return nil, fmt.Errorf("media service store unavailable")
	}
	targetGen := s.store.WatchWriteGen()
	if cur := s.watchSnap.Load(); cur != nil && cur.gen == targetGen {
		return cur, nil
	}

	s.watchSnapMu.Lock()
	defer s.watchSnapMu.Unlock()

	targetGen = s.store.WatchWriteGen()
	if cur := s.watchSnap.Load(); cur != nil && cur.gen == targetGen {
		return cur, nil
	}
	all, err := s.store.ListAllMediaWatchStates()
	if err != nil {
		return nil, err
	}
	ws := &watchSnapshot{gen: targetGen, byProfile: all}
	s.watchSnap.Store(ws)
	return ws, nil
}

// effectiveWatchMap returns the read-only watch state map for profileID with any buffered
// pending/in-flight playback progress overlaid. Zero-copy when no buffered progress exists.
func (s *Service) effectiveWatchMap(profileID string, ws *watchSnapshot) map[string]model.MediaWatchState {
	profileID = normalizeProfileID(profileID)
	var base map[string]model.MediaWatchState
	if ws != nil {
		base = ws.byProfile[profileID]
	}

	s.progressMu.Lock()
	hasBuf := len(s.pendingProgress) > 0 || len(s.inFlightProgress) > 0
	if !hasBuf {
		s.progressMu.Unlock()
		return base
	}
	prefix := profileID + "|"
	var merged map[string]model.MediaWatchState
	ensureMerged := func() {
		if merged != nil {
			return
		}
		merged = make(map[string]model.MediaWatchState, len(base)+len(s.pendingProgress)+len(s.inFlightProgress))
		for k, v := range base {
			merged[k] = v
		}
	}
	for k, v := range s.inFlightProgress {
		if strings.HasPrefix(k, prefix) {
			ensureMerged()
			merged[v.ItemID] = v
		}
	}
	for k, v := range s.pendingProgress {
		if strings.HasPrefix(k, prefix) {
			ensureMerged()
			merged[v.ItemID] = v
		}
	}
	s.progressMu.Unlock()
	if merged != nil {
		return merged
	}
	return base
}

func watchStatePtr(wm map[string]model.MediaWatchState, itemID string) *model.MediaWatchState {
	if wm == nil {
		return nil
	}
	ws, ok := wm[itemID]
	if !ok {
		return nil
	}
	return &ws
}

func (snap *catalogSnapshot) statsForProfile(wm map[string]model.MediaWatchState) model.MediaStats {
	st := snap.baseStats
	for itemID, ws := range wm {
		si := snap.itemsByID[itemID]
		if si == nil || !si.visible {
			continue
		}
		if ws.Watched {
			st.WatchedCount++
		}
		if ws.KeepForever {
			st.LockedCount++
		}
	}
	return st
}

func (snap *catalogSnapshot) queryItems(q store.MediaItemQuery, wm map[string]model.MediaWatchState) ([]model.MediaItem, int) {
	limit := q.Limit
	if limit <= 0 {
		limit = 50
	}
	offset := q.Offset
	if offset < 0 {
		offset = 0
	}

	libID := strings.TrimSpace(q.LibraryID)
	itemType := strings.ToLower(strings.TrimSpace(q.ItemType))
	genreLower := strings.ToLower(strings.TrimSpace(q.Genre))
	resFilter := strings.ToLower(strings.TrimSpace(q.Resolution))
	watchFilter := strings.ToLower(strings.TrimSpace(q.WatchFilter))
	kwTokens := strings.Fields(strings.ToLower(strings.TrimSpace(q.Keyword)))

	var pool []*snapItem
	if itemType == "" || itemType == "all" {
		pool = snap.topVisible
	} else if itemType == "movie" || itemType == "series" || itemType == "video" {
		pool = snap.topVisible
	} else {
		pool = snap.visibleAll
	}

	matched := make([]*snapItem, 0, min(len(pool), limit+16))
	for _, si := range pool {
		if libID != "" && si.raw.LibraryID != libID {
			continue
		}
		if itemType != "" && itemType != "all" && si.raw.ItemType != itemType {
			continue
		}
		if q.MinRating > 0 && si.raw.Rating < q.MinRating {
			continue
		}
		if genreLower != "" {
			if _, ok := si.genresLower[genreLower]; !ok {
				continue
			}
		}
		if resFilter != "" && resFilter != "all" {
			switch resFilter {
			case "4k", "2160p", "uhd":
				if !si.has4K {
					continue
				}
			case "1080p", "fhd":
				if !si.has1080p {
					continue
				}
			case "720p", "hd":
				if !si.has720p {
					continue
				}
			case "sd", "480p":
				if !si.hasSD {
					continue
				}
			}
		}
		if watchFilter != "" && watchFilter != "all" {
			var ws model.MediaWatchState
			if wm != nil {
				ws = wm[si.raw.ID]
			}
			switch watchFilter {
			case "watched":
				if !ws.Watched {
					continue
				}
			case "unwatched":
				if ws.Watched {
					continue
				}
			case "locked":
				if !ws.KeepForever {
					continue
				}
			case "favorited":
				if !ws.Favorited {
					continue
				}
			case "watchlist":
				if !ws.InWatchlist {
					continue
				}
			}
		}
		if len(kwTokens) > 0 {
			ok := true
			for _, tok := range kwTokens {
				if !strings.Contains(si.searchLower, tok) {
					ok = false
					break
				}
			}
			if !ok {
				continue
			}
		}
		matched = append(matched, si)
	}

	total := len(matched)
	if total == 0 || offset >= total {
		if q.SkipCount {
			return []model.MediaItem{}, 0
		}
		return []model.MediaItem{}, total
	}

	sortKey := strings.ToLower(strings.TrimSpace(q.Sort))
	useSeriesLatest := (sortKey == "" || sortKey == "added_desc") && (itemType == "" || itemType == "all" || itemType == "series")

	sort.Slice(matched, func(i, j int) bool {
		a, b := matched[i], matched[j]
		switch sortKey {
		case "rating_desc":
			if a.raw.Rating != b.raw.Rating {
				return a.raw.Rating > b.raw.Rating
			}
			if !a.raw.AddedAt.Equal(b.raw.AddedAt) {
				return a.raw.AddedAt.After(b.raw.AddedAt)
			}
			return a.raw.ID < b.raw.ID
		case "year_desc":
			if a.raw.Year != b.raw.Year {
				return a.raw.Year > b.raw.Year
			}
			if !a.raw.AddedAt.Equal(b.raw.AddedAt) {
				return a.raw.AddedAt.After(b.raw.AddedAt)
			}
			return a.raw.ID < b.raw.ID
		case "title_asc":
			if a.sortTitleLower != b.sortTitleLower {
				return a.sortTitleLower < b.sortTitleLower
			}
			return a.raw.ID < b.raw.ID
		case "size_desc":
			if a.totalBytes != b.totalBytes {
				return a.totalBytes > b.totalBytes
			}
			if !a.raw.AddedAt.Equal(b.raw.AddedAt) {
				return a.raw.AddedAt.After(b.raw.AddedAt)
			}
			return a.raw.ID < b.raw.ID
		default: // added_desc
			if useSeriesLatest {
				if !a.effectiveAddedAt.Equal(b.effectiveAddedAt) {
					return a.effectiveAddedAt.After(b.effectiveAddedAt)
				}
				ra, rb := typeSortRank(a.raw.ItemType), typeSortRank(b.raw.ItemType)
				if ra != rb {
					return ra < rb
				}
				return a.raw.ID < b.raw.ID
			}
			if !a.raw.AddedAt.Equal(b.raw.AddedAt) {
				return a.raw.AddedAt.After(b.raw.AddedAt)
			}
			return a.raw.ID < b.raw.ID
		}
	})

	end := min(offset+limit, total)
	page := matched[offset:end]
	out := make([]model.MediaItem, len(page))
	for i, si := range page {
		out[i] = si.toModel(watchStatePtr(wm, si.raw.ID))
	}
	if q.SkipCount {
		total = len(out)
	}
	return out, total
}

func typeSortRank(t string) int {
	switch t {
	case "series":
		return 0
	case "movie":
		return 1
	default:
		return 2
	}
}

func watchLastTime(ws model.MediaWatchState) time.Time {
	if ws.LastWatchedAt != nil && !ws.LastWatchedAt.IsZero() {
		return *ws.LastWatchedAt
	}
	return ws.UpdatedAt
}

func (snap *catalogSnapshot) listContinueWatching(wm map[string]model.MediaWatchState, limit int) []model.MediaItem {
	if len(wm) == 0 || limit <= 0 {
		return []model.MediaItem{}
	}
	type cwEntry struct {
		si *snapItem
		ws model.MediaWatchState
		ts time.Time
	}
	entries := make([]cwEntry, 0, min(len(wm), limit*2))
	for itemID, ws := range wm {
		if ws.Watched || ws.PositionMS <= 0 {
			continue
		}
		si := snap.itemsByID[itemID]
		if si == nil || !si.visible {
			continue
		}
		if si.raw.ItemType != "movie" && si.raw.ItemType != "episode" && si.raw.ItemType != "video" {
			continue
		}
		entries = append(entries, cwEntry{si: si, ws: ws, ts: watchLastTime(ws)})
	}
	sort.Slice(entries, func(i, j int) bool {
		if !entries[i].ts.Equal(entries[j].ts) {
			return entries[i].ts.After(entries[j].ts)
		}
		return entries[i].si.raw.ID < entries[j].si.raw.ID
	})
	if len(entries) > limit {
		entries = entries[:limit]
	}
	out := make([]model.MediaItem, len(entries))
	for i, e := range entries {
		ws := e.ws
		out[i] = e.si.toModel(&ws)
	}
	return out
}

func (snap *catalogSnapshot) listNextUp(wm map[string]model.MediaWatchState, limit int) []model.MediaItem {
	if len(wm) == 0 || limit <= 0 {
		return []model.MediaItem{}
	}
	type watchedSer struct {
		lastAt time.Time
		maxSE  int
	}
	watchedSeries := make(map[string]watchedSer)
	for itemID, ws := range wm {
		if !ws.Watched {
			continue
		}
		ep := snap.itemsByID[itemID]
		if ep == nil || ep.raw.ItemType != "episode" || ep.raw.SeriesID == "" || ep.raw.SeasonNumber <= 0 {
			continue
		}
		ts := watchLastTime(ws)
		se := ep.raw.SeasonNumber*100000 + ep.raw.EpisodeNumber
		cur, ok := watchedSeries[ep.raw.SeriesID]
		if !ok {
			watchedSeries[ep.raw.SeriesID] = watchedSer{lastAt: ts, maxSE: se}
			continue
		}
		if ts.After(cur.lastAt) {
			cur.lastAt = ts
		}
		if se > cur.maxSE {
			cur.maxSE = se
		}
		watchedSeries[ep.raw.SeriesID] = cur
	}
	if len(watchedSeries) == 0 {
		return []model.MediaItem{}
	}

	type nextCand struct {
		ep     *snapItem
		lastAt time.Time
		sortAt time.Time
	}
	cands := make([]nextCand, 0, len(watchedSeries))
	for serID, wser := range watchedSeries {
		eps := snap.episodesBySeries[serID]
		for _, ep := range eps {
			if ep.raw.SeasonNumber <= 0 {
				continue
			}
			se := ep.raw.SeasonNumber*100000 + ep.raw.EpisodeNumber
			if se <= wser.maxSE {
				continue
			}
			ws := wm[ep.raw.ID]
			if ws.Watched {
				continue
			}
			// First unwatched regular episode after maxSE (matching ROW_NUMBER() = 1).
			if ws.PositionMS == 0 {
				sortAt := wser.lastAt
				if ep.raw.AddedAt.After(sortAt) {
					sortAt = ep.raw.AddedAt
				}
				cands = append(cands, nextCand{ep: ep, lastAt: wser.lastAt, sortAt: sortAt})
			}
			break
		}
	}
	sort.Slice(cands, func(i, j int) bool {
		if !cands[i].sortAt.Equal(cands[j].sortAt) {
			return cands[i].sortAt.After(cands[j].sortAt)
		}
		if !cands[i].lastAt.Equal(cands[j].lastAt) {
			return cands[i].lastAt.After(cands[j].lastAt)
		}
		return cands[i].ep.raw.ID < cands[j].ep.raw.ID
	})
	if len(cands) > limit {
		cands = cands[:limit]
	}
	out := make([]model.MediaItem, len(cands))
	for i, c := range cands {
		out[i] = c.ep.toModel(watchStatePtr(wm, c.ep.raw.ID))
	}
	return out
}

func (snap *catalogSnapshot) listRecentlyAdded(wm map[string]model.MediaWatchState, limit int) []model.MediaItem {
	items, _ := snap.queryItems(store.MediaItemQuery{
		Sort:      "added_desc",
		Limit:     limit,
		SkipCount: true,
	}, wm)
	return items
}

func (snap *catalogSnapshot) listTopRated(wm map[string]model.MediaWatchState, limit int) []model.MediaItem {
	items, _ := snap.queryItems(store.MediaItemQuery{
		MinRating: 7.0,
		Sort:      "rating_desc",
		Limit:     limit,
		SkipCount: true,
	}, wm)
	return items
}

func (snap *catalogSnapshot) listWatchlistAndFavorites(wm map[string]model.MediaWatchState, limit int) []model.MediaItem {
	if len(wm) == 0 || limit <= 0 {
		return []model.MediaItem{}
	}
	type wlEntry struct {
		si *snapItem
		ws model.MediaWatchState
	}
	entries := make([]wlEntry, 0, min(len(wm), limit*2))
	for itemID, ws := range wm {
		if !ws.InWatchlist && !ws.Favorited {
			continue
		}
		si := snap.itemsByID[itemID]
		if si == nil || !si.visible {
			continue
		}
		entries = append(entries, wlEntry{si: si, ws: ws})
	}
	sort.Slice(entries, func(i, j int) bool {
		if !entries[i].ws.UpdatedAt.Equal(entries[j].ws.UpdatedAt) {
			return entries[i].ws.UpdatedAt.After(entries[j].ws.UpdatedAt)
		}
		if !entries[i].si.raw.AddedAt.Equal(entries[j].si.raw.AddedAt) {
			return entries[i].si.raw.AddedAt.After(entries[j].si.raw.AddedAt)
		}
		return entries[i].si.raw.ID < entries[j].si.raw.ID
	})
	if len(entries) > limit {
		entries = entries[:limit]
	}
	out := make([]model.MediaItem, len(entries))
	for i, e := range entries {
		ws := e.ws
		out[i] = e.si.toModel(&ws)
	}
	return out
}

func (snap *catalogSnapshot) evaluateSmartCollection(id string, wm map[string]model.MediaWatchState, includeItems bool) (*model.MediaCollection, bool) {
	// Use snapshot build timestamp so repeated reads across unchanged generations
	// emit deterministic JSON and honor HTTP ETag / 304 Not Modified.
	now := snap.builtAt
	if now.IsZero() {
		now = time.Now().UTC().Truncate(time.Second)
	}
	fetchLimit := 200
	if !includeItems {
		fetchLimit = 1
	}

	var col model.MediaCollection
	var items []model.MediaItem
	var count int

	switch id {
	case smartCol4K:
		items, count = snap.queryItems(store.MediaItemQuery{
			Resolution: "4k",
			Sort:       "added_desc",
			Limit:      fetchLimit,
		}, wm)
		col = model.MediaCollection{
			ID:        smartCol4K,
			Name:      "4K 超清影院",
			Kind:      "smart",
			RuleJSON:  `{"resolution":"4k","sort":"added_desc"}`,
			Overview:  "自动聚合库内所有 4K / 2160p 超高清影片与剧集",
			UpdatedAt: now,
		}
	case smartColTopRated:
		items, count = snap.queryItems(store.MediaItemQuery{
			MinRating: 8.0,
			Sort:      "rating_desc",
			Limit:     fetchLimit,
		}, wm)
		col = model.MediaCollection{
			ID:        smartColTopRated,
			Name:      "高分必看 (8.0+)",
			Kind:      "smart",
			RuleJSON:  `{"min_rating":8.0,"sort":"rating_desc"}`,
			Overview:  "精选评分达到 8.0 及以上的高分影片与剧集",
			UpdatedAt: now,
		}
	case smartColUnwatched:
		items, count = snap.queryItems(store.MediaItemQuery{
			WatchFilter: "unwatched",
			Sort:        "added_desc",
			Limit:       fetchLimit,
		}, wm)
		col = model.MediaCollection{
			ID:        smartColUnwatched,
			Name:      "尚未观看",
			Kind:      "smart",
			RuleJSON:  `{"watch_filter":"unwatched","sort":"added_desc"}`,
			Overview:  "当前档案下尚未观看的电影与剧集",
			UpdatedAt: now,
		}
	case smartColLargest:
		largestLimit := 20
		if !includeItems {
			largestLimit = 1
		}
		items, count = snap.queryItems(store.MediaItemQuery{
			Sort:  "size_desc",
			Limit: largestLimit,
		}, wm)
		if count > 20 {
			count = 20
		}
		col = model.MediaCollection{
			ID:        smartColLargest,
			Name:      "大体积占用 Top 20",
			Kind:      "smart",
			RuleJSON:  `{"sort":"size_desc","limit":20}`,
			Overview:  "按磁盘空间占用排序的前 20 部影片与剧集",
			UpdatedAt: now,
		}
	default:
		return nil, false
	}

	col.ItemCount = count
	populateCollectionArtFromItems(&col, items)
	if includeItems {
		col.Items = nonNilItems(items)
	}
	return &col, true
}

func (snap *catalogSnapshot) listCollections(wm map[string]model.MediaWatchState) []model.MediaCollection {
	smartIDs := []string{smartCol4K, smartColTopRated, smartColUnwatched, smartColLargest}
	out := make([]model.MediaCollection, 0, len(snap.collections)+len(smartIDs))
	for _, sc := range snap.collections {
		out = append(out, sc.collection)
	}
	for _, sid := range smartIDs {
		if col, ok := snap.evaluateSmartCollection(sid, wm, false); ok && col != nil {
			out = append(out, *col)
		}
	}
	return out
}

func (snap *catalogSnapshot) listAllEmbyItems() []model.EmbyItem {
	out := make([]model.EmbyItem, 0, len(snap.topVisible))
	for _, si := range snap.topVisible {
		ei := snap.toEmbyItem(si)
		if si.raw.ItemType == "series" {
			eps := snap.episodesBySeries[si.raw.ID]
			if len(eps) > 0 {
				codes := make([]string, 0, len(eps))
				seen := make(map[string]struct{}, len(eps))
				for _, ep := range eps {
					if ep.raw.SeasonNumber <= 0 && ep.raw.EpisodeNumber <= 0 {
						continue
					}
					code := fmt.Sprintf("S%02dE%02d", ep.raw.SeasonNumber, ep.raw.EpisodeNumber)
					if _, dup := seen[code]; !dup {
						seen[code] = struct{}{}
						codes = append(codes, code)
					}
				}
				ei.Episodes = codes
			}
		}
		out = append(out, ei)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].ItemType != out[j].ItemType {
			return out[i].ItemType < out[j].ItemType
		}
		if out[i].Name != out[j].Name {
			return out[i].Name < out[j].Name
		}
		return out[i].ID < out[j].ID
	})
	return out
}

func (snap *catalogSnapshot) toEmbyItem(si *snapItem) model.EmbyItem {
	path := si.raw.DirPath
	embyType := "Movie"
	switch si.raw.ItemType {
	case "series":
		embyType = "Series"
	case "video":
		embyType = "Video"
		if si.primaryFilePath != "" {
			path = si.primaryFilePath
		}
	default:
		if si.primaryFilePath != "" {
			path = si.primaryFilePath
		}
	}
	return model.EmbyItem{
		ID:          si.raw.ID,
		Name:        si.raw.Title,
		OrigTitle:   si.raw.OriginalTitle,
		ItemType:    embyType,
		Year:        si.raw.Year,
		TMDBID:      si.raw.TMDBID,
		IMDbID:      si.raw.IMDBID,
		Path:        path,
		LibraryName: si.libraryName,
		Tags:        append([]string(nil), si.raw.Tags...),
		Genres:      append([]string(nil), si.raw.Genres...),
		Status:      si.raw.Status,
		UpdatedAt:   si.raw.UpdatedAt,
	}
}

func (snap *catalogSnapshot) listEvictionCandidates(ws *watchSnapshot) []storage.MediaEvictionCandidate {
	type aggWatch struct {
		watched       bool
		lastWatchedAt *time.Time
		inWatchlist   bool
		favorited     bool
		keepForever   bool
		inProgress    bool
	}
	aggByItem := make(map[string]aggWatch)
	if ws != nil {
		for _, pm := range ws.byProfile {
			for itemID, st := range pm {
				cur := aggByItem[itemID]
				if st.Watched {
					cur.watched = true
				}
				if st.LastWatchedAt != nil && (cur.lastWatchedAt == nil || st.LastWatchedAt.After(*cur.lastWatchedAt)) {
					t := *st.LastWatchedAt
					cur.lastWatchedAt = &t
				}
				if st.InWatchlist {
					cur.inWatchlist = true
				}
				if st.Favorited {
					cur.favorited = true
				}
				if st.KeepForever {
					cur.keepForever = true
				}
				if st.PositionMS > 0 && !st.Watched {
					cur.inProgress = true
				}
				aggByItem[itemID] = cur
			}
		}
	}

	out := make([]storage.MediaEvictionCandidate, 0, len(snap.allActiveFiles))
	for _, f := range snap.allActiveFiles {
		si := snap.itemsByID[f.ItemID]
		if si == nil {
			continue
		}
		wItem := aggByItem[si.raw.ID]
		wParent := aggByItem[si.raw.ParentID]
		wSeries := aggByItem[si.raw.SeriesID]
		out = append(out, storage.MediaEvictionCandidate{
			FileID:        f.ID,
			ItemID:        f.ItemID,
			SeriesID:      si.raw.SeriesID,
			ItemType:      si.raw.ItemType,
			Title:         si.raw.Title,
			Path:          f.Path,
			Size:          f.Size,
			Mtime:         f.Mtime,
			Dev:           f.Dev,
			Width:         f.Width,
			Height:        f.Height,
			AddedAt:       si.raw.AddedAt,
			Watched:       wItem.watched,
			LastWatchedAt: wItem.lastWatchedAt,
			InWatchlist:   wItem.inWatchlist || wParent.inWatchlist || wSeries.inWatchlist,
			Favorited:     wItem.favorited || wParent.favorited || wSeries.favorited,
			KeepForever:   wItem.keepForever || wParent.keepForever || wSeries.keepForever,
			InProgress:    wItem.inProgress,
			SiblingCount:  len(snap.filesByItem[f.ItemID]),
		})
	}
	return out
}

func (snap *catalogSnapshot) toModelFile(f store.MediaSnapshotFile) model.MediaFile {
	return model.MediaFile{
		ID:            f.ID,
		ItemID:        f.ItemID,
		Path:          f.Path,
		Size:          f.Size,
		Mtime:         f.Mtime,
		Dev:           f.Dev,
		Ino:           f.Ino,
		VersionLabel:  f.VersionLabel,
		Edition:       f.Edition,
		Container:     f.Container,
		VideoCodec:    f.VideoCodec,
		Width:         f.Width,
		Height:        f.Height,
		HDRType:       f.HDRType,
		AudioCodec:    f.AudioCodec,
		AudioChannels: f.AudioChannels,
		DurationMS:    f.DurationMS,
		Bitrate:       f.Bitrate,
		ProbeSource:   f.ProbeSource,
		Missing:       f.Missing,
		UpdatedAt:     f.UpdatedAt,
	}
}

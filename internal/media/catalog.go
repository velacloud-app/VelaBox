package media

import (
	"database/sql"
	"errors"
	"path/filepath"
	"strings"

	"velabox/internal/ai"
	"velabox/internal/model"
)

// LocalCatalog bridges VelaCinema's SQLite media library to the Emby-compatible catalog
// operations used by organizer, subscribe, embyaudit, and server so VelaBox runs 100% Emby-free.
type LocalCatalog struct {
	svc *Service
}

// NewLocalCatalog constructs a LocalCatalog backed by svc.
func NewLocalCatalog(svc *Service) *LocalCatalog {
	return &LocalCatalog{svc: svc}
}

// GetCounts returns movie, series, and episode counts from the in-memory CatalogSnapshot.
func (c *LocalCatalog) GetCounts() (*model.EmbyCounts, error) {
	if c == nil || c.svc == nil || c.svc.store == nil {
		return nil, errors.New("local catalog service unavailable")
	}
	stats, err := c.svc.GetStats("default")
	if err != nil {
		return nil, err
	}
	return &model.EmbyCounts{
		MovieCount:   stats.MovieCount,
		SeriesCount:  stats.SeriesCount,
		EpisodeCount: stats.EpisodeCount,
	}, nil
}

// GetLibraries maps configured VelaCinema media_libraries into EmbyLibrary descriptors.
func (c *LocalCatalog) GetLibraries() ([]model.EmbyLibrary, error) {
	if c == nil || c.svc == nil || c.svc.store == nil {
		return nil, errors.New("local catalog service unavailable")
	}
	libs, err := c.svc.store.ListMediaLibraryConfigs()
	if err != nil {
		return nil, err
	}
	if len(libs) == 0 {
		libs, err = c.svc.SyncConfiguredLibraries()
		if err != nil {
			return nil, err
		}
	}

	out := make([]model.EmbyLibrary, 0, len(libs))
	for _, lib := range libs {
		if !lib.Enabled {
			continue
		}
		out = append(out, model.EmbyLibrary{
			ID:             lib.ID,
			Name:           lib.Name,
			CollectionType: mapMediaTypeToEmbyCollection(lib.MediaType),
			Paths:          append([]string(nil), lib.Paths...),
		})
	}
	return out, nil
}

func mapMediaTypeToEmbyCollection(mediaType string) string {
	switch strings.ToLower(strings.TrimSpace(mediaType)) {
	case "movie":
		return "movies"
	case "tv", "anime":
		return "tvshows"
	case "education":
		return "homevideos"
	default:
		return "mixed"
	}
}

// ListCatalogItems returns all local movies, series (with SxxExx episode codes), and standalone videos mapped to EmbyItem.
func (c *LocalCatalog) ListCatalogItems() ([]model.EmbyItem, error) {
	if c == nil || c.svc == nil || c.svc.store == nil {
		return nil, errors.New("local catalog service unavailable")
	}
	if snap, err := c.svc.getCatalogSnapshot(); err == nil && snap != nil {
		return snap.listAllEmbyItems(), nil
	}
	return c.svc.store.ListAllMediaItemsForCatalog()
}

// FetchExtraVideos returns standalone educational/extra videos mapped to EmbyItem.
func (c *LocalCatalog) FetchExtraVideos() ([]model.EmbyItem, error) {
	if c == nil || c.svc == nil || c.svc.store == nil {
		return nil, errors.New("local catalog service unavailable")
	}
	return c.svc.store.ListMediaEducationVideos()
}

// ExistsMovie checks whether a movie matching tmdbID or title+year exists in the local library.
func (c *LocalCatalog) ExistsMovie(tmdbID, title, year string) (bool, *model.EmbyItem, error) {
	if c == nil || c.svc == nil || c.svc.store == nil {
		return false, nil, errors.New("local catalog service unavailable")
	}
	tmdbID = strings.TrimSpace(tmdbID)
	title = strings.TrimSpace(title)
	year = strings.TrimSpace(year)
	if tmdbID == "" && title == "" {
		return false, nil, nil
	}

	// Fast path: resolve entirely from in-memory CatalogSnapshot (zero SQLite queries).
	if snap, err := c.svc.getCatalogSnapshot(); err == nil && snap != nil {
		if tmdbID != "" {
			if si := snap.moviesByTMDB[tmdbID]; si != nil {
				ei := snap.toEmbyItem(si)
				return true, &ei, nil
			}
		}
		if title == "" {
			return false, nil, nil
		}
		titleLower := strings.ToLower(title)
		var exactMatch, normYearless *snapItem
		normQuery := ai.NormalizeTitle(title)
		for _, si := range snap.topVisible {
			if si.raw.ItemType != "movie" {
				continue
			}
			if tmdbID != "" && si.raw.TMDBID != "" && si.raw.TMDBID != tmdbID {
				continue
			}
			if strings.EqualFold(si.raw.Title, titleLower) || strings.EqualFold(si.raw.OriginalTitle, titleLower) {
				if year == "" || si.raw.Year == year {
					if exactMatch == nil || (strings.EqualFold(si.raw.Title, titleLower) && !strings.EqualFold(exactMatch.raw.Title, titleLower)) {
						exactMatch = si
					}
					continue
				}
			}
			if normQuery != "" && (si.normTitle == normQuery || si.normOrigTitle == normQuery) {
				if year != "" && si.raw.Year != "" {
					if si.raw.Year == year && exactMatch == nil {
						exactMatch = si
					}
				} else if normYearless == nil {
					normYearless = si
				}
			}
		}
		if exactMatch != nil {
			ei := snap.toEmbyItem(exactMatch)
			return true, &ei, nil
		}
		if normYearless != nil {
			ei := snap.toEmbyItem(normYearless)
			return true, &ei, nil
		}
		return false, nil, nil
	}

	// 1. Exact TMDB ID lookup first.
	if tmdbID != "" {
		found, err := c.svc.store.FindMediaItemByTMDB("movie", tmdbID)
		if err == nil && found != nil {
			embyItem, eErr := c.mediaItemToEmbyItem(found.ID)
			if eErr != nil {
				return false, nil, eErr
			}
			return true, embyItem, nil
		}
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return false, nil, err
		}
	}

	if title == "" {
		return false, nil, nil
	}

	// 2. Direct SQL title/original_title + year lookup.
	if found, err := c.svc.store.FindMediaItemByTitleYear("", "movie", title, year); err == nil && found != nil {
		if tmdbID == "" || found.TMDBID == "" || found.TMDBID == tmdbID {
			embyItem, eErr := c.mediaItemToEmbyItem(found.ID)
			if eErr != nil {
				return false, nil, eErr
			}
			return true, embyItem, nil
		}
	} else if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return false, nil, err
	}

	// 3. Lightweight normalized title fallback (handles punctuation/case variations without scanning episodes/JSON).
	normQuery := ai.NormalizeTitle(title)
	if normQuery == "" {
		return false, nil, nil
	}
	basicItems, err := c.svc.store.ListLocalCatalogBasic("movie")
	if err != nil {
		return false, nil, err
	}
	var yearlessID string
	for _, it := range basicItems {
		if tmdbID != "" && it.TMDBID != "" && it.TMDBID != tmdbID {
			continue
		}
		if ai.NormalizeTitle(it.Title) != normQuery && ai.NormalizeTitle(it.OriginalTitle) != normQuery {
			continue
		}
		if year != "" && it.Year != "" {
			if it.Year != year {
				continue
			}
			embyItem, eErr := c.mediaItemToEmbyItem(it.ID)
			if eErr != nil {
				return false, nil, eErr
			}
			return true, embyItem, nil
		}
		if yearlessID == "" {
			yearlessID = it.ID
		}
	}
	if yearlessID != "" {
		embyItem, eErr := c.mediaItemToEmbyItem(yearlessID)
		if eErr != nil {
			return false, nil, eErr
		}
		return true, embyItem, nil
	}
	return false, nil, nil
}

// MissingEpisodes determines which episode numbers in [startEpisode..totalEpisodes] for the given
// series season are missing from the local SQLite library. Returns (missing, seriesFound, err).
func (c *LocalCatalog) MissingEpisodes(tmdbID, title string, season, totalEpisodes, startEpisode int) ([]int, bool, error) {
	if c == nil || c.svc == nil || c.svc.store == nil {
		return nil, false, errors.New("local catalog service unavailable")
	}
	if season <= 0 {
		season = 1
	}
	if startEpisode <= 0 {
		startEpisode = 1
	}

	// Fast path: resolve series and episode numbers directly from in-memory CatalogSnapshot.
	if snap, err := c.svc.getCatalogSnapshot(); err == nil && snap != nil {
		tmdbClean := strings.TrimSpace(tmdbID)
		titleClean := strings.TrimSpace(title)
		var matched *snapItem
		if tmdbClean != "" {
			matched = snap.seriesByTMDB[tmdbClean]
		}
		if matched == nil && titleClean != "" {
			normQuery := ai.NormalizeTitle(titleClean)
			for _, si := range snap.topVisible {
				if si.raw.ItemType != "series" {
					continue
				}
				if tmdbClean != "" && si.raw.TMDBID != "" && si.raw.TMDBID != tmdbClean {
					continue
				}
				if strings.EqualFold(si.raw.Title, titleClean) || strings.EqualFold(si.raw.OriginalTitle, titleClean) ||
					(normQuery != "" && (si.normTitle == normQuery || si.normOrigTitle == normQuery)) {
					matched = si
					break
				}
			}
		}
		if matched == nil {
			if totalEpisodes < startEpisode {
				return nil, false, nil
			}
			missing := make([]int, 0, totalEpisodes-startEpisode+1)
			for ep := startEpisode; ep <= totalEpisodes; ep++ {
				missing = append(missing, ep)
			}
			return missing, false, nil
		}
		if totalEpisodes < startEpisode {
			return nil, true, nil
		}
		eps := snap.episodesBySeries[matched.raw.ID]
		existing := make(map[int]struct{}, len(eps))
		for _, ep := range eps {
			if ep.raw.SeasonNumber == season && ep.raw.EpisodeNumber > 0 {
				existing[ep.raw.EpisodeNumber] = struct{}{}
			}
		}
		var missing []int
		for ep := startEpisode; ep <= totalEpisodes; ep++ {
			if _, ok := existing[ep]; !ok {
				missing = append(missing, ep)
			}
		}
		return missing, true, nil
	}

	seriesID, err := c.findLocalSeriesID(tmdbID, title)
	if err != nil {
		return nil, false, err
	}

	if seriesID == "" {
		if totalEpisodes < startEpisode {
			return nil, false, nil
		}
		missing := make([]int, 0, totalEpisodes-startEpisode+1)
		for ep := startEpisode; ep <= totalEpisodes; ep++ {
			missing = append(missing, ep)
		}
		return missing, false, nil
	}

	if totalEpisodes < startEpisode {
		return nil, true, nil
	}

	episodes, err := c.svc.store.ListSeriesEpisodes(seriesID, "default")
	if err != nil {
		return nil, true, err
	}

	existing := make(map[int]struct{}, len(episodes))
	for _, ep := range episodes {
		if ep.SeasonNumber == season && ep.EpisodeNumber > 0 {
			existing[ep.EpisodeNumber] = struct{}{}
		}
	}

	var missing []int
	for ep := startEpisode; ep <= totalEpisodes; ep++ {
		if _, ok := existing[ep]; !ok {
			missing = append(missing, ep)
		}
	}
	return missing, true, nil
}

func (c *LocalCatalog) findLocalSeriesID(tmdbID, title string) (string, error) {
	tmdbID = strings.TrimSpace(tmdbID)
	title = strings.TrimSpace(title)
	if tmdbID == "" && title == "" {
		return "", nil
	}

	// 1. Exact TMDB ID lookup.
	if tmdbID != "" {
		found, err := c.svc.store.FindMediaItemByTMDB("series", tmdbID)
		if err == nil && found != nil {
			return found.ID, nil
		}
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return "", err
		}
	}

	if title == "" {
		return "", nil
	}

	// 2. Direct SQL title/original_title lookup.
	if found, err := c.svc.store.FindMediaItemByTitleYear("", "series", title, ""); err == nil && found != nil {
		if tmdbID == "" || found.TMDBID == "" || found.TMDBID == tmdbID {
			return found.ID, nil
		}
	} else if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return "", err
	}

	// 3. Lightweight normalized title fallback (zero episode/JSON scan).
	normQuery := ai.NormalizeTitle(title)
	if normQuery == "" {
		return "", nil
	}
	basicItems, err := c.svc.store.ListLocalCatalogBasic("series")
	if err != nil {
		return "", err
	}
	for _, it := range basicItems {
		if tmdbID != "" && it.TMDBID != "" && it.TMDBID != tmdbID {
			continue
		}
		if ai.NormalizeTitle(it.Title) == normQuery || ai.NormalizeTitle(it.OriginalTitle) == normQuery {
			return it.ID, nil
		}
	}
	return "", nil
}

func (c *LocalCatalog) mediaItemToEmbyItem(itemID string) (*model.EmbyItem, error) {
	item, err := c.svc.store.GetMediaItem(itemID, "default")
	if err != nil {
		return nil, err
	}
	path := item.DirPath
	if len(item.Files) > 0 && strings.TrimSpace(item.Files[0].Path) != "" {
		path = item.Files[0].Path
	}
	embyType := "Movie"
	switch item.ItemType {
	case "series":
		embyType = "Series"
		path = item.DirPath
	case "video":
		embyType = "Video"
	}
	return &model.EmbyItem{
		ID:          item.ID,
		Name:        item.Title,
		OrigTitle:   item.OriginalTitle,
		ItemType:    embyType,
		Year:        item.Year,
		TMDBID:      item.TMDBID,
		IMDbID:      item.IMDBID,
		Path:        path,
		LibraryName: item.LibraryName,
		Tags:        append([]string(nil), item.Tags...),
		Genres:      append([]string(nil), item.Genres...),
		Status:      item.Status,
		UpdatedAt:   item.UpdatedAt,
	}, nil
}

// AddItemTags appends deduplicated tags to media_items.tags_json (keeping FTS5 in sync)
// and updates the item's Kodi .nfo sidecar file when write_nfo is enabled.
func (c *LocalCatalog) AddItemTags(itemID string, tags []string) error {
	if c == nil || c.svc == nil || c.svc.store == nil {
		return errors.New("local catalog service unavailable")
	}
	itemID = strings.TrimSpace(itemID)
	if itemID == "" {
		return errors.New("item id is required")
	}

	item, err := c.svc.store.GetMediaItem(itemID, "default")
	if err != nil {
		return err
	}

	merged := mergeUniqueCleanStrings(item.Tags, tags)
	if err := c.svc.store.UpdateMediaItemTags(item.ID, merged); err != nil {
		return err
	}
	item.Tags = merged
	if c.svc.isEmbyFreeMode() {
		_ = c.svc.store.UpdateEmbyItemTags(item.ID, merged)
	}

	if c.svc.shouldWriteNFO(item.LibraryID) {
		_ = c.syncTagsToNFO(item)
	}
	return nil
}

func (c *LocalCatalog) syncTagsToNFO(item *model.MediaItem) error {
	if item == nil {
		return nil
	}

	// Determine target NFO path and preserve existing NFO fields when present.
	var (
		nfoPath  string
		nfoType  string
		existing *NFOMetadata
	)
	switch item.ItemType {
	case "series":
		if strings.TrimSpace(item.DirPath) == "" || c.svc.isProtectedCategoryOrRootDir(item.LibraryID, item.DirPath) {
			return nil
		}
		nfoType = "series"
		if meta, p, err := FindAndReadNFO(item.DirPath, "series"); err == nil && meta != nil {
			existing = meta
			nfoPath = p
		} else {
			nfoPath = filepath.Join(item.DirPath, "tvshow.nfo")
		}
	case "episode":
		if len(item.Files) == 0 || strings.TrimSpace(item.Files[0].Path) == "" {
			return nil
		}
		nfoType = "episode"
		p := item.Files[0].Path
		if meta, fp, err := FindAndReadNFO(p, "episode"); err == nil && meta != nil {
			existing = meta
			nfoPath = fp
		} else {
			nfoPath = strings.TrimSuffix(p, filepath.Ext(p)) + ".nfo"
		}
	default: // movie, video
		nfoType = "movie"
		if len(item.Files) > 0 && strings.TrimSpace(item.Files[0].Path) != "" {
			p := item.Files[0].Path
			if meta, fp, err := FindAndReadNFO(p, "movie"); err == nil && meta != nil {
				existing = meta
				nfoPath = fp
			} else {
				nfoPath = strings.TrimSuffix(p, filepath.Ext(p)) + ".nfo"
			}
		} else if strings.TrimSpace(item.DirPath) != "" {
			if meta, fp, err := FindAndReadNFO(item.DirPath, "movie"); err == nil && meta != nil {
				existing = meta
				nfoPath = fp
			} else {
				nfoPath = filepath.Join(item.DirPath, "movie.nfo")
			}
		}
	}

	if nfoPath == "" {
		return nil
	}

	meta := nfoFromMediaItem(item)
	if existing != nil {
		if meta.Plot == "" {
			meta.Plot = existing.Plot
		}
		if meta.Tagline == "" {
			meta.Tagline = existing.Tagline
		}
		if meta.Rating == 0 {
			meta.Rating = existing.Rating
		}
		if len(meta.Genres) == 0 {
			meta.Genres = existing.Genres
		}
		if len(meta.Cast) == 0 {
			meta.Cast = existing.Cast
		}
		if meta.SetName == "" {
			meta.SetName = existing.SetName
		}
	}
	meta.Tags = item.Tags

	switch nfoType {
	case "series":
		return WriteTVShowNFO(nfoPath, meta)
	case "episode":
		return WriteEpisodeNFO(nfoPath, meta)
	default:
		return WriteMovieNFO(nfoPath, meta)
	}
}

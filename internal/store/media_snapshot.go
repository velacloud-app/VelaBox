package store

import (
	"database/sql"
	"encoding/json"
	"strings"
	"time"

	"velabox/internal/model"
)

// MediaSnapshotItem is a compact hot projection of media_items without heavy overview/cast blobs,
// designed to reside in an immutable in-memory CQRS catalog snapshot (~400B/item).
type MediaSnapshotItem struct {
	ID               string
	LibraryID        string
	ParentID         string
	SeriesID         string
	ItemType         string
	Title            string
	OriginalTitle    string
	SortTitle        string
	Year             string
	ReleaseDate      string
	SeasonNumber     int
	EpisodeNumber    int
	TMDBID           string
	IMDBID           string
	DoubanID         string
	Overview         string
	Tagline          string
	Rating           float64
	Genres           []string
	Tags             []string
	CastNames        []string // lightweight actor names for search without full profile objects
	Status           string
	PosterPath       string
	BackdropPath     string
	LogoPath         string
	StillPath        string
	DirPath          string
	CollectionTMDBID string
	CollectionName   string
	AddedAt          time.Time
	UpdatedAt        time.Time
}

// MediaSnapshotFile is a compact hot projection of media_files without streams_json/chapters_json.
type MediaSnapshotFile struct {
	ID            string
	ItemID        string
	Path          string
	Size          int64
	Mtime         int64
	Dev           uint64
	Ino           uint64
	VersionLabel  string
	Edition       string
	Container     string
	VideoCodec    string
	Width         int
	Height        int
	HDRType       string
	AudioCodec    string
	AudioChannels int
	DurationMS    int64
	Bitrate       int64
	ProbeSource   string
	Missing       bool
	UpdatedAt     time.Time
}

// MediaSnapshotCollection holds a persisted collection and its ordered item IDs.
type MediaSnapshotCollection struct {
	Collection model.MediaCollection
	ItemIDs    []string
}

// CatalogSnapshotRawData is the raw table projection loaded from SQLite in 4 sequential read queries
// to construct an in-memory immutable CatalogSnapshot.
type CatalogSnapshotRawData struct {
	Libraries   []model.MediaLibrary
	Items       []MediaSnapshotItem
	Files       []MediaSnapshotFile
	Collections []MediaSnapshotCollection
}

// PendingHydrationItem is a lightweight row returned by ListPendingHydrationItems.
type PendingHydrationItem struct {
	ID            string
	LibraryID     string
	ItemType      string
	Title         string
	OriginalTitle string
	Year          string
	TMDBID        string
	DoubanID      string
	Overview      string
	PosterPath    string
	BackdropPath  string
	LogoPath      string
	DirPath       string
}

// MediaItemDetailText holds cold text/cast fields fetched on demand (e.g. Hero or Detail view).
type MediaItemDetailText struct {
	Overview string
	Cast     []model.MediaCastMember
}

// LoadCatalogSnapshotData loads all media_libraries, hot media_items, hot media_files, and
// persisted media_collections from SQLite without decoding streams_json, chapters_json, or overviews.
func (s *Store) LoadCatalogSnapshotData() (*CatalogSnapshotRawData, error) {
	out := &CatalogSnapshotRawData{}

	// 1. Libraries (config only, zero expensive subqueries)
	libs, err := s.ListMediaLibraryConfigs()
	if err != nil {
		return nil, err
	}
	out.Libraries = libs

	// 2. Hot media_items projection (skips heavy cast_json objects; keeps compact overview for top-level items)
	itemRows, err := s.readDB.Query(`SELECT
		id, library_id, parent_id, series_id, item_type,
		title, original_title, sort_title, year, release_date,
		season_number, episode_number, tmdb_id, imdb_id, douban_id,
		CASE WHEN item_type IN ('movie','series','video') THEN overview ELSE '' END,
		tagline, rating, genres_json, tags_json, cast_json,
		status, poster_path, backdrop_path, logo_path, still_path,
		dir_path, collection_tmdb_id, collection_name, added_at, updated_at
		FROM media_items`)
	if err != nil {
		return nil, err
	}
	defer itemRows.Close()

	for itemRows.Next() {
		var it MediaSnapshotItem
		var genresJSON, tagsJSON, castJSON string
		if err := itemRows.Scan(
			&it.ID, &it.LibraryID, &it.ParentID, &it.SeriesID, &it.ItemType,
			&it.Title, &it.OriginalTitle, &it.SortTitle, &it.Year, &it.ReleaseDate,
			&it.SeasonNumber, &it.EpisodeNumber, &it.TMDBID, &it.IMDBID, &it.DoubanID,
			&it.Overview, &it.Tagline, &it.Rating, &genresJSON, &tagsJSON, &castJSON,
			&it.Status, &it.PosterPath, &it.BackdropPath, &it.LogoPath, &it.StillPath,
			&it.DirPath, &it.CollectionTMDBID, &it.CollectionName, &it.AddedAt, &it.UpdatedAt,
		); err != nil {
			return nil, err
		}
		if len(genresJSON) > 2 {
			_ = json.Unmarshal([]byte(genresJSON), &it.Genres)
		}
		if len(tagsJSON) > 2 {
			_ = json.Unmarshal([]byte(tagsJSON), &it.Tags)
		}
		if len(castJSON) > 2 {
			var cast []struct {
				Name string `json:"name"`
			}
			if json.Unmarshal([]byte(castJSON), &cast) == nil && len(cast) > 0 {
				names := make([]string, 0, len(cast))
				for _, c := range cast {
					if n := strings.TrimSpace(c.Name); n != "" {
						names = append(names, n)
					}
				}
				it.CastNames = names
			}
		}
		out.Items = append(out.Items, it)
	}
	if err := itemRows.Err(); err != nil {
		return nil, err
	}
	_ = itemRows.Close()

	// 3. Hot media_files projection (skips streams_json and chapters_json)
	fileRows, err := s.readDB.Query(`SELECT
		id, item_id, path, size, mtime, dev, ino,
		version_label, edition, container, video_codec,
		width, height, hdr_type, audio_codec, audio_channels,
		duration_ms, bitrate, probe_source, missing, updated_at
		FROM media_files`)
	if err != nil {
		return nil, err
	}
	defer fileRows.Close()

	for fileRows.Next() {
		var f MediaSnapshotFile
		var dev, ino int64
		var missing int
		if err := fileRows.Scan(
			&f.ID, &f.ItemID, &f.Path, &f.Size, &f.Mtime, &dev, &ino,
			&f.VersionLabel, &f.Edition, &f.Container, &f.VideoCodec,
			&f.Width, &f.Height, &f.HDRType, &f.AudioCodec, &f.AudioChannels,
			&f.DurationMS, &f.Bitrate, &f.ProbeSource, &missing, &f.UpdatedAt,
		); err != nil {
			return nil, err
		}
		f.Dev = uint64(dev)
		f.Ino = uint64(ino)
		f.Missing = missing == 1
		out.Files = append(out.Files, f)
	}
	if err := fileRows.Err(); err != nil {
		return nil, err
	}
	_ = fileRows.Close()

	// 4. Persisted collections & membership
	colRows, err := s.readDB.Query(`SELECT id, name, kind, tmdb_set_id, rule_json, poster_path, backdrop_path, overview, updated_at
		FROM media_collections
		ORDER BY CASE WHEN kind='manual' THEN 0 ELSE 1 END, name ASC, id ASC`)
	if err != nil {
		return nil, err
	}
	defer colRows.Close()

	colIdx := make(map[string]int)
	for colRows.Next() {
		var c model.MediaCollection
		if err := colRows.Scan(&c.ID, &c.Name, &c.Kind, &c.TMDBSetID, &c.RuleJSON, &c.PosterPath, &c.BackdropPath, &c.Overview, &c.UpdatedAt); err != nil {
			return nil, err
		}
		colIdx[c.ID] = len(out.Collections)
		out.Collections = append(out.Collections, MediaSnapshotCollection{Collection: c})
	}
	if err := colRows.Err(); err != nil {
		return nil, err
	}
	_ = colRows.Close()

	if len(out.Collections) > 0 {
		ciRows, err := s.readDB.Query(`SELECT collection_id, item_id FROM media_collection_items ORDER BY collection_id ASC, sort_order ASC, item_id ASC`)
		if err != nil {
			return nil, err
		}
		defer ciRows.Close()
		for ciRows.Next() {
			var cid, iid string
			if err := ciRows.Scan(&cid, &iid); err != nil {
				return nil, err
			}
			if idx, ok := colIdx[cid]; ok {
				out.Collections[idx].ItemIDs = append(out.Collections[idx].ItemIDs, iid)
			}
		}
		if err := ciRows.Err(); err != nil {
			return nil, err
		}
	}

	return out, nil
}

// ListAllMediaWatchStates loads all media_watch_state rows grouped by profile_id -> item_id.
func (s *Store) ListAllMediaWatchStates() (map[string]map[string]model.MediaWatchState, error) {
	rows, err := s.readDB.Query(`SELECT profile_id, item_id, file_id, position_ms, duration_ms,
		watched, play_count, in_watchlist, favorited, keep_forever, last_watched_at, updated_at
		FROM media_watch_state`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make(map[string]map[string]model.MediaWatchState)
	for rows.Next() {
		var ws model.MediaWatchState
		var watched, inWL, fav, keep int
		var lastWatched sql.NullTime
		if err := rows.Scan(
			&ws.ProfileID, &ws.ItemID, &ws.FileID, &ws.PositionMS, &ws.DurationMS,
			&watched, &ws.PlayCount, &inWL, &fav, &keep, &lastWatched, &ws.UpdatedAt,
		); err != nil {
			return nil, err
		}
		ws.ProfileID = normalizeProfileID(ws.ProfileID)
		ws.Watched = watched == 1
		ws.InWatchlist = inWL == 1
		ws.Favorited = fav == 1
		ws.KeepForever = keep == 1
		ws.LastWatchedAt = timePtrFromNull(lastWatched)
		pm := out[ws.ProfileID]
		if pm == nil {
			pm = make(map[string]model.MediaWatchState)
			out[ws.ProfileID] = pm
		}
		pm[ws.ItemID] = ws
	}
	return out, rows.Err()
}

// GetMediaFileLight fetches core file metadata by ID WITHOUT decoding streams_json or chapters_json.
// Ideal for high-frequency HTTP Range streaming, token verification, and remux startup.
func (s *Store) GetMediaFileLight(fileID string) (*model.MediaFile, error) {
	fileID = strings.TrimSpace(fileID)
	if fileID == "" {
		return nil, sql.ErrNoRows
	}
	var f model.MediaFile
	var dev, ino int64
	var missing int
	var probedAt sql.NullTime
	err := s.readDB.QueryRow(`SELECT
		id, item_id, path, size, mtime, dev, ino,
		version_label, edition, container, video_codec,
		width, height, hdr_type, audio_codec, audio_channels,
		duration_ms, bitrate, probe_source, probed_at, missing, updated_at
		FROM media_files WHERE id=?`, fileID).Scan(
		&f.ID, &f.ItemID, &f.Path, &f.Size, &f.Mtime, &dev, &ino,
		&f.VersionLabel, &f.Edition, &f.Container, &f.VideoCodec,
		&f.Width, &f.Height, &f.HDRType, &f.AudioCodec, &f.AudioChannels,
		&f.DurationMS, &f.Bitrate, &f.ProbeSource, &probedAt, &missing, &f.UpdatedAt,
	)
	if err != nil {
		return nil, err
	}
	f.Dev = uint64(dev)
	f.Ino = uint64(ino)
	f.Missing = missing == 1
	f.ProbedAt = timePtrFromNull(probedAt)
	return &f, nil
}

// ListMediaFilesLightByItemIDs fetches non-missing media files for many item IDs in chunked IN (...)
// queries without decoding streams_json or chapters_json.
func (s *Store) ListMediaFilesLightByItemIDs(itemIDs []string) (map[string][]model.MediaFile, error) {
	out := make(map[string][]model.MediaFile, len(itemIDs))
	if len(itemIDs) == 0 {
		return out, nil
	}
	uniq := dedupNonEmptyStrings(itemIDs)
	for start := 0; start < len(uniq); start += mediaInClauseChunkSize {
		chunk := uniq[start:min(len(uniq), start+mediaInClauseChunkSize)]
		ph := placeholders(len(chunk))
		args := stringSliceToAny(chunk)
		rows, err := s.readDB.Query(`SELECT
			id, item_id, path, size, mtime, dev, ino,
			version_label, edition, container, video_codec,
			width, height, hdr_type, audio_codec, audio_channels,
			duration_ms, bitrate, probe_source, probed_at, missing, updated_at
			FROM media_files
			WHERE item_id IN (`+ph+`) AND missing = 0
			ORDER BY item_id ASC, width DESC, height DESC, size DESC, path ASC`, args...)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var f model.MediaFile
			var dev, ino int64
			var missing int
			var probedAt sql.NullTime
			if err := rows.Scan(
				&f.ID, &f.ItemID, &f.Path, &f.Size, &f.Mtime, &dev, &ino,
				&f.VersionLabel, &f.Edition, &f.Container, &f.VideoCodec,
				&f.Width, &f.Height, &f.HDRType, &f.AudioCodec, &f.AudioChannels,
				&f.DurationMS, &f.Bitrate, &f.ProbeSource, &probedAt, &missing, &f.UpdatedAt,
			); err != nil {
				_ = rows.Close()
				return nil, err
			}
			f.Dev = uint64(dev)
			f.Ino = uint64(ino)
			f.Missing = missing == 1
			f.ProbedAt = timePtrFromNull(probedAt)
			out[f.ItemID] = append(out[f.ItemID], f)
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return nil, err
		}
		_ = rows.Close()
	}
	return out, nil
}

// ListMediaSubtitlesByFileIDs fetches subtitles for many file IDs in chunked IN (...) queries,
// eliminating N+1 subtitle queries in BuildVelaPlayQueue.
func (s *Store) ListMediaSubtitlesByFileIDs(fileIDs []string) (map[string][]model.MediaSubtitle, error) {
	out := make(map[string][]model.MediaSubtitle, len(fileIDs))
	if len(fileIDs) == 0 {
		return out, nil
	}
	uniq := dedupNonEmptyStrings(fileIDs)
	for start := 0; start < len(uniq); start += mediaInClauseChunkSize {
		chunk := uniq[start:min(len(uniq), start+mediaInClauseChunkSize)]
		ph := placeholders(len(chunk))
		args := stringSliceToAny(chunk)
		rows, err := s.readDB.Query(`SELECT id, file_id, source, stream_index, path, format, language, title, is_default, is_forced
			FROM media_subtitles
			WHERE file_id IN (`+ph+`)
			ORDER BY file_id ASC, is_default DESC, CASE WHEN source='external' THEN 0 ELSE 1 END, id ASC`, args...)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var sub model.MediaSubtitle
			var isDef, isFor int
			if err := rows.Scan(
				&sub.ID, &sub.FileID, &sub.Source, &sub.StreamIndex,
				&sub.Path, &sub.Format, &sub.Language, &sub.Title, &isDef, &isFor,
			); err != nil {
				_ = rows.Close()
				return nil, err
			}
			sub.IsDefault = isDef == 1
			sub.IsForced = isFor == 1
			out[sub.FileID] = append(out[sub.FileID], sub)
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return nil, err
		}
		_ = rows.Close()
	}
	return out, nil
}

// ListMediaItemOverviewsByIDs fetches overview strings for a small set of item IDs (e.g. 5 Hero cards).
func (s *Store) ListMediaItemOverviewsByIDs(ids []string) (map[string]string, error) {
	out := make(map[string]string, len(ids))
	if len(ids) == 0 {
		return out, nil
	}
	uniq := dedupNonEmptyStrings(ids)
	for start := 0; start < len(uniq); start += mediaInClauseChunkSize {
		chunk := uniq[start:min(len(uniq), start+mediaInClauseChunkSize)]
		ph := placeholders(len(chunk))
		rows, err := s.readDB.Query(`SELECT id, overview FROM media_items WHERE id IN (`+ph+`)`, stringSliceToAny(chunk)...)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var id, ov string
			if err := rows.Scan(&id, &ov); err != nil {
				_ = rows.Close()
				return nil, err
			}
			out[id] = ov
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return nil, err
		}
		_ = rows.Close()
	}
	return out, nil
}

// ListPendingHydrationItems loads lightweight top-level media_items needing metadata/artwork hydration
// in a single query without CTEs, COUNT(1), enrichment, or JSON unmarshaling.
func (s *Store) ListPendingHydrationItems(force bool) ([]PendingHydrationItem, error) {
	q := `SELECT i.id, i.library_id, i.item_type, i.title, i.original_title, i.year,
		i.tmdb_id, i.douban_id, i.overview, i.poster_path, i.backdrop_path, i.logo_path, i.dir_path
		FROM media_items i
		WHERE i.item_type IN ('movie', 'series', 'video') AND ` + mediaItemVisibleSQL("i")
	if !force {
		q += ` AND (i.tmdb_id = '' OR i.overview = '' OR i.poster_path = '' OR i.backdrop_path = '' OR i.logo_path = '')`
	}
	q += ` ORDER BY i.added_at DESC, i.id ASC`

	rows, err := s.readDB.Query(q)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []PendingHydrationItem
	for rows.Next() {
		var p PendingHydrationItem
		if err := rows.Scan(
			&p.ID, &p.LibraryID, &p.ItemType, &p.Title, &p.OriginalTitle, &p.Year,
			&p.TMDBID, &p.DoubanID, &p.Overview, &p.PosterPath, &p.BackdropPath, &p.LogoPath, &p.DirPath,
		); err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

func dedupNonEmptyStrings(in []string) []string {
	out := make([]string, 0, len(in))
	seen := make(map[string]struct{}, len(in))
	for _, s := range in {
		s = strings.TrimSpace(s)
		if s == "" {
			continue
		}
		if _, ok := seen[s]; ok {
			continue
		}
		seen[s] = struct{}{}
		out = append(out, s)
	}
	return out
}

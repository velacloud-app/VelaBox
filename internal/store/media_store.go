package store

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"sort"
	"strings"
	"time"
	"unicode/utf8"

	"velabox/internal/model"
)

const (
	defaultMediaProfileID   = "default"
	defaultMediaProfileName = "家庭默认"
	mediaInClauseChunkSize  = 500
	diskCleanupLogRetention = 200
)

// MediaItemQuery defines filter, search, sort, and pagination parameters for QueryMediaItems.
type MediaItemQuery struct {
	LibraryID   string
	ItemType    string
	Keyword     string
	Genre       string
	Resolution  string
	WatchFilter string // all|watched|unwatched|locked|favorited|watchlist
	MinRating   float64
	Sort        string // added_desc|rating_desc|year_desc|title_asc|size_desc
	ProfileID   string
	Limit       int
	Offset      int
	SkipEnrich  bool // skips file/episode/watch-state enrichment when only lightweight summary rows are needed
	SkipCount   bool // skips the COUNT(1) query when total row count is not needed (e.g. related/hero lookups)
}

// MediaEvictionCandidate describes a media file evaluated by Disk Space Guard eviction planning.
type MediaEvictionCandidate struct {
	FileID        string
	ItemID        string
	SeriesID      string
	ItemType      string
	Title         string
	Path          string
	Size          int64
	Mtime         int64
	Dev           uint64
	Width         int
	Height        int
	AddedAt       time.Time
	Watched       bool
	LastWatchedAt *time.Time
	Favorited     bool
	InWatchlist   bool
	KeepForever   bool
	InProgress    bool
	SiblingCount  int
}

// MediaArtworkRefs holds artwork paths for an item and its parent/series fallback hierarchy.
type MediaArtworkRefs struct {
	ItemType       string
	PosterPath     string
	BackdropPath   string
	LogoPath       string
	StillPath      string
	ParentPoster   string
	ParentBackdrop string
	SeriesPoster   string
	SeriesBackdrop string
}

// MediaArtworkSourceFile identifies the primary playable video file used to generate
// on-demand video-frame thumbnails when local or TMDB artwork is unavailable.
type MediaArtworkSourceFile struct {
	Path       string
	Size       int64
	Mtime      int64
	DurationMS int64
}

// MediaFileScanEntry is a lightweight index entry used by library scanning without decoding JSON streams/chapters.
type MediaFileScanEntry struct {
	ID        string
	ItemID    string
	Path      string
	Size      int64
	Mtime     int64
	Missing   bool
	ProbedAt  *time.Time
	UpdatedAt time.Time
}

// mediaLeafVisibleSQL returns an SQL predicate matching a leaf item (movie, episode, video)
// that is NOT completely soft-missing (i.e. it does not have only missing=1 file rows).
// Items with >= 1 active (missing=0) file pass, multi-version items with one remaining active file pass,
// while deleted items whose files are all missing=1 are immediately hidden during the grace window.
// Synthetic items with zero media_files rows are unaffected.
func mediaLeafVisibleSQL(alias string) string {
	return `(NOT EXISTS (SELECT 1 FROM media_files mf WHERE mf.item_id = ` + alias + `.id AND mf.missing = 1)` +
		` OR EXISTS (SELECT 1 FROM media_files mf WHERE mf.item_id = ` + alias + `.id AND mf.missing = 0))`
}

// mediaItemVisibleSQL extends mediaLeafVisibleSQL to season and series containers so any season or
// series whose episodes are all soft-missing (missing=1) is immediately hidden from Media Cinema
// views, stats, collections, and catalog queries while preserving watch state during the grace window.
func mediaItemVisibleSQL(alias string) string {
	return `(CASE ` + alias + `.item_type` +
		` WHEN 'series' THEN (NOT EXISTS (SELECT 1 FROM media_items ep JOIN media_files mf ON mf.item_id = ep.id AND mf.missing = 1 WHERE ep.series_id = ` + alias + `.id AND ep.item_type = 'episode')` +
		` OR EXISTS (SELECT 1 FROM media_items ep JOIN media_files mf ON mf.item_id = ep.id AND mf.missing = 0 WHERE ep.series_id = ` + alias + `.id AND ep.item_type = 'episode'))` +
		` WHEN 'season' THEN (NOT EXISTS (SELECT 1 FROM media_items ep JOIN media_files mf ON mf.item_id = ep.id AND mf.missing = 1 WHERE ep.parent_id = ` + alias + `.id AND ep.item_type = 'episode')` +
		` OR EXISTS (SELECT 1 FROM media_items ep JOIN media_files mf ON mf.item_id = ep.id AND mf.missing = 0 WHERE ep.parent_id = ` + alias + `.id AND ep.item_type = 'episode'))` +
		` ELSE ` + mediaLeafVisibleSQL(alias) + ` END)`
}

// LocalCatalogBasicItem is a lightweight catalog record for title/TMDB matching without scanning episodes.
type LocalCatalogBasicItem struct {
	ID            string
	Title         string
	OriginalTitle string
	Year          string
	TMDBID        string
	LibraryID     string
}

// MediaWatchSyncFileRef is a lightweight active file reference used during external watch-history sync.
type MediaWatchSyncFileRef struct {
	ID         string
	ItemID     string
	Path       string
	DurationMS int64
}

// MediaWatchSyncTarget is a lightweight local media item record used to match external Emby watch records.
type MediaWatchSyncTarget struct {
	ID            string
	ItemType      string
	SeriesID      string
	Title         string
	OriginalTitle string
	Year          string
	TMDBID        string
	IMDBID        string
	SeasonNumber  int
	EpisodeNumber int
	DirPath       string
	Files         []MediaWatchSyncFileRef
}

// ---------- Libraries ----------

// UpsertMediaLibrary inserts or updates a built-in VelaCinema media library.
func (s *Store) UpsertMediaLibrary(lib *model.MediaLibrary) error {
	if lib == nil || strings.TrimSpace(lib.ID) == "" {
		return errors.New("media library or id is empty")
	}
	lib.ID = strings.TrimSpace(lib.ID)
	if strings.TrimSpace(lib.MediaType) == "" {
		lib.MediaType = "mixed"
	}
	now := time.Now().UTC()
	if lib.CreatedAt.IsZero() {
		lib.CreatedAt = now
	} else {
		lib.CreatedAt = lib.CreatedAt.UTC()
	}
	lib.UpdatedAt = now

	pathsJSON := marshalStringSliceJSON(lib.Paths)
	_, err := s.db.Exec(`INSERT INTO media_libraries
		(id, name, media_type, paths_json, enabled, write_nfo, last_scanned_at, created_at, updated_at)
		VALUES (?,?,?,?,?,?,?,?,?)
		ON CONFLICT(id) DO UPDATE SET
			name=excluded.name,
			media_type=excluded.media_type,
			paths_json=excluded.paths_json,
			enabled=excluded.enabled,
			write_nfo=excluded.write_nfo,
			last_scanned_at=COALESCE(excluded.last_scanned_at, media_libraries.last_scanned_at),
			updated_at=excluded.updated_at`,
		lib.ID, lib.Name, lib.MediaType, pathsJSON,
		boolToInt(lib.Enabled), boolToInt(lib.WriteNFO),
		nullTimePtrUTC(lib.LastScannedAt), lib.CreatedAt, lib.UpdatedAt,
	)
	if err == nil {
		s.bumpMediaWriteGen()
	}
	return err
}

var mediaLibrarySelectSQL = `SELECT l.id, l.name, l.media_type, l.paths_json, l.enabled, l.write_nfo,
	l.last_scanned_at, l.created_at, l.updated_at,
	COALESCE(ic.item_count, 0),
	COALESCE(fc.file_count, 0),
	COALESCE(fc.total_bytes, 0)
FROM media_libraries l
LEFT JOIN (
	SELECT i.library_id, COUNT(1) AS item_count
	FROM media_items i
	WHERE i.item_type IN ('movie', 'series', 'video') AND ` + mediaItemVisibleSQL("i") + `
	GROUP BY i.library_id
) ic ON ic.library_id = l.id
LEFT JOIN (
	SELECT mi.library_id, COUNT(mf.id) AS file_count, COALESCE(SUM(mf.size), 0) AS total_bytes
	FROM media_files mf
	JOIN media_items mi ON mi.id = mf.item_id
	WHERE mf.missing = 0
	GROUP BY mi.library_id
) fc ON fc.library_id = l.id`

// ListMediaLibraries returns all configured media libraries with aggregated item, file, and byte counts.
func (s *Store) ListMediaLibraries() ([]model.MediaLibrary, error) {
	rows, err := s.readDB.Query(mediaLibrarySelectSQL + ` ORDER BY l.created_at ASC, l.name ASC, l.id ASC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([]model.MediaLibrary, 0)
	for rows.Next() {
		lib, err := scanMediaLibrary(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, lib)
	}
	return out, rows.Err()
}

// ListMediaLibraryConfigs returns all configured media libraries without expensive item/file count subqueries.
func (s *Store) ListMediaLibraryConfigs() ([]model.MediaLibrary, error) {
	rows, err := s.readDB.Query(`SELECT id, name, media_type, paths_json, enabled, write_nfo,
		last_scanned_at, created_at, updated_at
		FROM media_libraries
		ORDER BY created_at ASC, name ASC, id ASC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([]model.MediaLibrary, 0)
	for rows.Next() {
		lib, err := scanMediaLibraryConfig(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, lib)
	}
	return out, rows.Err()
}

// GetMediaLibraryConfig fetches a single media library configuration without count subqueries.
// Returns sql.ErrNoRows if not found.
func (s *Store) GetMediaLibraryConfig(id string) (*model.MediaLibrary, error) {
	id = strings.TrimSpace(id)
	if id == "" {
		return nil, sql.ErrNoRows
	}
	row := s.readDB.QueryRow(`SELECT id, name, media_type, paths_json, enabled, write_nfo,
		last_scanned_at, created_at, updated_at
		FROM media_libraries
		WHERE id=?`, id)
	lib, err := scanMediaLibraryConfig(row)
	if err != nil {
		return nil, err
	}
	return &lib, nil
}

// GetMediaLibrary fetches a single media library with aggregated stats. Returns sql.ErrNoRows if not found.
func (s *Store) GetMediaLibrary(id string) (*model.MediaLibrary, error) {
	id = strings.TrimSpace(id)
	if id == "" {
		return nil, sql.ErrNoRows
	}
	row := s.readDB.QueryRow(`SELECT l.id, l.name, l.media_type, l.paths_json, l.enabled, l.write_nfo,
		l.last_scanned_at, l.created_at, l.updated_at,
		COALESCE((
			SELECT COUNT(1)
			FROM media_items i
			WHERE i.library_id = l.id AND i.item_type IN ('movie', 'series', 'video') AND `+mediaItemVisibleSQL("i")+`
		), 0),
		COALESCE(fc.file_count, 0),
		COALESCE(fc.total_bytes, 0)
	FROM media_libraries l
	LEFT JOIN (
		SELECT mi.library_id, COUNT(mf.id) AS file_count, COALESCE(SUM(mf.size), 0) AS total_bytes
		FROM media_items mi
		JOIN media_files mf ON mf.item_id = mi.id
		WHERE mi.library_id = ? AND mf.missing = 0
		GROUP BY mi.library_id
	) fc ON fc.library_id = l.id
	WHERE l.id=?`, id, id)
	lib, err := scanMediaLibrary(row)
	if err != nil {
		return nil, err
	}
	return &lib, nil
}

// UpdateMediaLibraryScanTime records the latest completed scan timestamp for a library.
func (s *Store) UpdateMediaLibraryScanTime(id string, t time.Time) error {
	id = strings.TrimSpace(id)
	if id == "" {
		return errors.New("media library id is empty")
	}
	if t.IsZero() {
		t = time.Now().UTC()
	} else {
		t = t.UTC()
	}
	_, err := s.db.Exec(`UPDATE media_libraries SET last_scanned_at=?, updated_at=? WHERE id=?`, t, time.Now().UTC(), id)
	if err == nil {
		s.bumpMediaWriteGen()
	}
	return err
}

// DeleteMediaLibrary deletes a media library and cascades removal of all items, files, subtitles, watch states, markers, collections links, and FTS rows in that library.
func (s *Store) DeleteMediaLibrary(id string) error {
	id = strings.TrimSpace(id)
	if id == "" {
		return nil
	}
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.Exec(`DELETE FROM media_subtitles WHERE file_id IN (
		SELECT mf.id FROM media_files mf JOIN media_items mi ON mi.id = mf.item_id WHERE mi.library_id=?
	)`, id); err != nil {
		return err
	}
	if _, err := tx.Exec(`DELETE FROM media_files WHERE item_id IN (SELECT id FROM media_items WHERE library_id=?)`, id); err != nil {
		return err
	}
	if _, err := tx.Exec(`DELETE FROM media_watch_state WHERE item_id IN (SELECT id FROM media_items WHERE library_id=?)`, id); err != nil {
		return err
	}
	if _, err := tx.Exec(`DELETE FROM media_collection_items WHERE item_id IN (SELECT id FROM media_items WHERE library_id=?)`, id); err != nil {
		return err
	}
	if _, err := tx.Exec(`DELETE FROM media_markers WHERE item_id IN (SELECT id FROM media_items WHERE library_id=?)`, id); err != nil {
		return err
	}
	if _, err := tx.Exec(`DELETE FROM media_fts WHERE rowid IN (SELECT rowid FROM media_items WHERE library_id=?)`, id); err != nil {
		return err
	}
	if _, err := tx.Exec(`DELETE FROM media_items WHERE library_id=?`, id); err != nil {
		return err
	}
	if _, err := tx.Exec(`DELETE FROM media_libraries WHERE id=?`, id); err != nil {
		return err
	}
	return s.commitMediaTx(tx)
}

type rowScanner interface {
	Scan(dest ...any) error
}

func scanMediaLibraryConfig(sc rowScanner) (model.MediaLibrary, error) {
	var lib model.MediaLibrary
	var pathsJSON string
	var enabled, writeNFO int
	var lastScanned sql.NullTime
	err := sc.Scan(
		&lib.ID, &lib.Name, &lib.MediaType, &pathsJSON, &enabled, &writeNFO,
		&lastScanned, &lib.CreatedAt, &lib.UpdatedAt,
	)
	if err != nil {
		return lib, err
	}
	lib.Enabled = enabled == 1
	lib.WriteNFO = writeNFO == 1
	lib.LastScannedAt = timePtrFromNull(lastScanned)
	_ = json.Unmarshal([]byte(pathsJSON), &lib.Paths)
	if lib.Paths == nil {
		lib.Paths = []string{}
	}
	return lib, nil
}

func scanMediaLibrary(sc rowScanner) (model.MediaLibrary, error) {
	var lib model.MediaLibrary
	var pathsJSON string
	var enabled, writeNFO int
	var lastScanned sql.NullTime
	err := sc.Scan(
		&lib.ID, &lib.Name, &lib.MediaType, &pathsJSON, &enabled, &writeNFO,
		&lastScanned, &lib.CreatedAt, &lib.UpdatedAt,
		&lib.ItemCount, &lib.FileCount, &lib.TotalBytes,
	)
	if err != nil {
		return lib, err
	}
	lib.Enabled = enabled == 1
	lib.WriteNFO = writeNFO == 1
	lib.LastScannedAt = timePtrFromNull(lastScanned)
	_ = json.Unmarshal([]byte(pathsJSON), &lib.Paths)
	if lib.Paths == nil {
		lib.Paths = []string{}
	}
	return lib, nil
}

// ---------- Media Items & FTS5 ----------

const mediaItemSelectCols = `i.id, i.library_id, i.parent_id, i.series_id, i.item_type,
	i.title, i.original_title, i.sort_title, i.year, i.release_date,
	i.season_number, i.episode_number, i.tmdb_id, i.imdb_id, i.douban_id,
	i.overview, i.tagline, i.rating, i.genres_json, i.tags_json, i.cast_json,
	i.status, i.poster_path, i.backdrop_path, i.logo_path, i.still_path,
	i.dir_path, i.collection_tmdb_id, i.collection_name, i.added_at, i.updated_at`

const upsertMediaItemSQL = `INSERT INTO media_items (
	id, library_id, parent_id, series_id, item_type,
	title, original_title, sort_title, year, release_date,
	season_number, episode_number, tmdb_id, imdb_id, douban_id,
	overview, tagline, rating, genres_json, tags_json, cast_json,
	status, poster_path, backdrop_path, logo_path, still_path,
	dir_path, collection_tmdb_id, collection_name, added_at, updated_at
) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
ON CONFLICT(id) DO UPDATE SET
	library_id=excluded.library_id,
	parent_id=excluded.parent_id,
	series_id=excluded.series_id,
	item_type=excluded.item_type,
	title=excluded.title,
	original_title=excluded.original_title,
	sort_title=excluded.sort_title,
	year=excluded.year,
	release_date=excluded.release_date,
	season_number=excluded.season_number,
	episode_number=excluded.episode_number,
	tmdb_id=excluded.tmdb_id,
	imdb_id=excluded.imdb_id,
	douban_id=excluded.douban_id,
	overview=excluded.overview,
	tagline=excluded.tagline,
	rating=excluded.rating,
	genres_json=excluded.genres_json,
	tags_json=excluded.tags_json,
	cast_json=excluded.cast_json,
	status=excluded.status,
	poster_path=excluded.poster_path,
	backdrop_path=excluded.backdrop_path,
	logo_path=excluded.logo_path,
	still_path=excluded.still_path,
	dir_path=excluded.dir_path,
	collection_tmdb_id=excluded.collection_tmdb_id,
	collection_name=excluded.collection_name,
	added_at=CASE WHEN ? = 1 THEN media_items.added_at ELSE excluded.added_at END,
	updated_at=excluded.updated_at`

// UpsertMediaItem inserts or updates a single media item and synchronizes its media_fts row in one transaction.
func (s *Store) UpsertMediaItem(item *model.MediaItem) error {
	if item == nil || strings.TrimSpace(item.ID) == "" {
		return errors.New("media item or id is empty")
	}
	now := time.Now().UTC()
	preserveAdded := 0
	if item.AddedAt.IsZero() {
		item.AddedAt = now
		preserveAdded = 1
	} else {
		item.AddedAt = item.AddedAt.UTC()
	}
	item.UpdatedAt = now
	item.ID = strings.TrimSpace(item.ID)
	if strings.TrimSpace(item.SortTitle) == "" {
		item.SortTitle = item.Title
	}

	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	if err := execUpsertMediaItemTx(tx, item, preserveAdded); err != nil {
		return err
	}
	return s.commitMediaTx(tx)
}

func execUpsertMediaItemTx(tx *sql.Tx, item *model.MediaItem, preserveAdded int) error {
	genresJSON := marshalStringSliceJSON(item.Genres)
	tagsJSON := marshalStringSliceJSON(item.Tags)
	castJSON := marshalJSONArray(item.Cast)

	if _, err := tx.Exec(upsertMediaItemSQL,
		item.ID, item.LibraryID, item.ParentID, item.SeriesID, item.ItemType,
		item.Title, item.OriginalTitle, item.SortTitle, item.Year, item.ReleaseDate,
		item.SeasonNumber, item.EpisodeNumber, item.TMDBID, item.IMDBID, item.DoubanID,
		item.Overview, item.Tagline, item.Rating, genresJSON, tagsJSON, castJSON,
		item.Status, item.PosterPath, item.BackdropPath, item.LogoPath, item.StillPath,
		item.DirPath, item.CollectionTMDBID, item.CollectionName, item.AddedAt, item.UpdatedAt,
		preserveAdded,
	); err != nil {
		return err
	}
	var rowID int64
	if err := tx.QueryRow(`SELECT rowid FROM media_items WHERE id=?`, item.ID).Scan(&rowID); err != nil {
		return err
	}
	return upsertMediaFTSTx(tx, rowID, item.ID, item.Title, item.OriginalTitle, item.Genres, item.Tags, item.Cast)
}

func upsertMediaFTSTx(tx *sql.Tx, rowID int64, itemID, title, origTitle string, genres, tags []string, cast []model.MediaCastMember) error {
	genresStr := strings.Join(genres, " ")
	tagsStr := strings.Join(tags, " ")
	castStr := joinCastNames(cast)

	// Skip FTS5 delete+insert write amplification when indexed text columns are unchanged.
	var curID, curTitle, curOrig, curGenres, curTags, curCast string
	err := tx.QueryRow(`SELECT item_id, title, original_title, genres, tags, cast_names FROM media_fts WHERE rowid=?`, rowID).
		Scan(&curID, &curTitle, &curOrig, &curGenres, &curTags, &curCast)
	if err == nil &&
		curID == itemID &&
		curTitle == title &&
		curOrig == origTitle &&
		curGenres == genresStr &&
		curTags == tagsStr &&
		curCast == castStr {
		return nil
	}

	if _, err := tx.Exec(`DELETE FROM media_fts WHERE rowid=?`, rowID); err != nil {
		return err
	}
	_, err = tx.Exec(`INSERT INTO media_fts (rowid, item_id, title, original_title, genres, tags, cast_names) VALUES (?,?,?,?,?,?,?)`,
		rowID, itemID, title, origTitle, genresStr, tagsStr, castStr,
	)
	return err
}

// BumpMediaItemAddedAt advances an existing media item's added_at timestamp when addedAt is newer
// than the stored value, without rewriting FTS rows or regressing existing timestamps.
func (s *Store) BumpMediaItemAddedAt(id string, addedAt time.Time) error {
	id = strings.TrimSpace(id)
	if id == "" || addedAt.IsZero() {
		return nil
	}
	target := addedAt.UTC()
	reader := s.readDB
	if reader == nil {
		reader = s.db
	}
	var current time.Time
	if err := reader.QueryRow(`SELECT added_at FROM media_items WHERE id=?`, id).Scan(&current); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		return err
	}
	if !target.After(current.UTC()) {
		return nil
	}
	now := time.Now().UTC()
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.Exec(`UPDATE media_items SET added_at=?, updated_at=? WHERE id=?`, target, now, id); err != nil {
		return err
	}
	return s.commitMediaTx(tx)
}

// SyncMediaLatestAddedAt reconciles added_at timestamps upward from active local files to leaf
// items (movie, video, episode) and from visible child episodes to parent seasons and series.
// This ensures ongoing series with newly imported episodes always surface first in Recently Added
// and default added_desc views. Only rows whose stored added_at is strictly older are updated.
func (s *Store) SyncMediaLatestAddedAt() (int, error) {
	now := time.Now().UTC()
	maxValidMtime := now.Add(5 * time.Minute).Unix()
	updates := make(map[string]time.Time)
	reader := s.readDB
	if reader == nil {
		reader = s.db
	}

	// 1. Advance leaf items whose newest active file mtime is newer than added_at.
	leafRows, err := reader.Query(`SELECT i.id, i.added_at, MAX(mf.mtime)
		FROM media_items i
		JOIN media_files mf ON mf.item_id = i.id
		WHERE i.item_type IN ('movie', 'video', 'episode')
		  AND mf.missing = 0 AND mf.mtime > 0 AND mf.mtime <= ?
		GROUP BY i.id`, maxValidMtime)
	if err != nil {
		return 0, err
	}
	for leafRows.Next() {
		var id string
		var addedAt time.Time
		var maxMtime int64
		if err := leafRows.Scan(&id, &addedAt, &maxMtime); err != nil {
			leafRows.Close()
			return 0, err
		}
		fileTime := time.Unix(maxMtime, 0).UTC()
		if fileTime.After(addedAt.UTC()) {
			updates[id] = fileTime
		}
	}
	if err := leafRows.Err(); err != nil {
		leafRows.Close()
		return 0, err
	}
	leafRows.Close()

	// 2. Aggregate latest visible episode added_at per season and series.
	seasonMax := make(map[string]time.Time)
	seriesMax := make(map[string]time.Time)
	epRows, err := reader.Query(`SELECT e.id, e.parent_id, e.series_id, e.added_at
		FROM media_items e
		WHERE e.item_type = 'episode' AND ` + mediaLeafVisibleSQL("e"))
	if err != nil {
		return 0, err
	}
	for epRows.Next() {
		var id, parentID, seriesID string
		var addedAt time.Time
		if err := epRows.Scan(&id, &parentID, &seriesID, &addedAt); err != nil {
			epRows.Close()
			return 0, err
		}
		eff := addedAt.UTC()
		if u, ok := updates[id]; ok && u.After(eff) {
			eff = u
		}
		if parentID != "" && eff.After(seasonMax[parentID]) {
			seasonMax[parentID] = eff
		}
		if seriesID != "" && eff.After(seriesMax[seriesID]) {
			seriesMax[seriesID] = eff
		}
	}
	if err := epRows.Err(); err != nil {
		epRows.Close()
		return 0, err
	}
	epRows.Close()

	// 3. Advance parent seasons and series whose stored added_at lags behind their newest visible episode.
	if len(seasonMax) > 0 || len(seriesMax) > 0 {
		parentRows, err := reader.Query(`SELECT id, item_type, added_at FROM media_items WHERE item_type IN ('season', 'series')`)
		if err != nil {
			return 0, err
		}
		for parentRows.Next() {
			var id, itemType string
			var addedAt time.Time
			if err := parentRows.Scan(&id, &itemType, &addedAt); err != nil {
				parentRows.Close()
				return 0, err
			}
			var target time.Time
			var ok bool
			if itemType == "season" {
				target, ok = seasonMax[id]
			} else {
				target, ok = seriesMax[id]
			}
			if ok && target.After(addedAt.UTC()) {
				updates[id] = target
			}
		}
		if err := parentRows.Err(); err != nil {
			parentRows.Close()
			return 0, err
		}
		parentRows.Close()
	}

	if len(updates) == 0 {
		return 0, nil
	}

	ids := make([]string, 0, len(updates))
	for id := range updates {
		ids = append(ids, id)
	}
	sort.Strings(ids)

	tx, err := s.db.Begin()
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback() }()

	stmt, err := tx.Prepare(`UPDATE media_items SET added_at=?, updated_at=? WHERE id=?`)
	if err != nil {
		return 0, err
	}
	defer stmt.Close()

	for _, id := range ids {
		if _, err := stmt.Exec(updates[id], now, id); err != nil {
			return 0, err
		}
	}
	if err := s.commitMediaTx(tx); err != nil {
		return 0, err
	}
	return len(updates), nil
}

// UpsertMediaItemsBatch upserts multiple media items and updates media_fts in a single transaction using prepared statements.
func (s *Store) UpsertMediaItemsBatch(items []model.MediaItem) error {
	if len(items) == 0 {
		return nil
	}
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	upsertStmt, err := tx.Prepare(upsertMediaItemSQL)
	if err != nil {
		return err
	}
	defer upsertStmt.Close()

	rowIDStmt, err := tx.Prepare(`SELECT rowid FROM media_items WHERE id=?`)
	if err != nil {
		return err
	}
	defer rowIDStmt.Close()

	ftsDelStmt, err := tx.Prepare(`DELETE FROM media_fts WHERE rowid=?`)
	if err != nil {
		return err
	}
	defer ftsDelStmt.Close()

	ftsInsStmt, err := tx.Prepare(`INSERT INTO media_fts (rowid, item_id, title, original_title, genres, tags, cast_names) VALUES (?,?,?,?,?,?,?)`)
	if err != nil {
		return err
	}
	defer ftsInsStmt.Close()

	now := time.Now().UTC()
	for i := range items {
		it := &items[i]
		it.ID = strings.TrimSpace(it.ID)
		if it.ID == "" {
			return errors.New("media item id is empty")
		}
		preserveAdded := 0
		if it.AddedAt.IsZero() {
			it.AddedAt = now
			preserveAdded = 1
		} else {
			it.AddedAt = it.AddedAt.UTC()
		}
		it.UpdatedAt = now
		if strings.TrimSpace(it.SortTitle) == "" {
			it.SortTitle = it.Title
		}
		genresJSON := marshalStringSliceJSON(it.Genres)
		tagsJSON := marshalStringSliceJSON(it.Tags)
		castJSON := marshalJSONArray(it.Cast)

		if _, err := upsertStmt.Exec(
			it.ID, it.LibraryID, it.ParentID, it.SeriesID, it.ItemType,
			it.Title, it.OriginalTitle, it.SortTitle, it.Year, it.ReleaseDate,
			it.SeasonNumber, it.EpisodeNumber, it.TMDBID, it.IMDBID, it.DoubanID,
			it.Overview, it.Tagline, it.Rating, genresJSON, tagsJSON, castJSON,
			it.Status, it.PosterPath, it.BackdropPath, it.LogoPath, it.StillPath,
			it.DirPath, it.CollectionTMDBID, it.CollectionName, it.AddedAt, it.UpdatedAt,
			preserveAdded,
		); err != nil {
			return err
		}
		var rowID int64
		if err := rowIDStmt.QueryRow(it.ID).Scan(&rowID); err != nil {
			return err
		}
		if _, err := ftsDelStmt.Exec(rowID); err != nil {
			return err
		}
		if _, err := ftsInsStmt.Exec(
			rowID, it.ID, it.Title, it.OriginalTitle,
			strings.Join(it.Genres, " "), strings.Join(it.Tags, " "), joinCastNames(it.Cast),
		); err != nil {
			return err
		}
	}
	return s.commitMediaTx(tx)
}

// GetMediaItem fetches a single media item enriched with WatchState, Files, Subtitles, Markers, LibraryName,
// SeriesTitle, VersionCount, TotalBytes, RuntimeMS, Resolution, HDRType, EpisodeCount, and SeasonCount.
// Returns sql.ErrNoRows if the item does not exist.
func (s *Store) GetMediaItem(id string, profileID string) (*model.MediaItem, error) {
	id = strings.TrimSpace(id)
	if id == "" {
		return nil, sql.ErrNoRows
	}
	profileID = normalizeProfileID(profileID)

	row := s.readDB.QueryRow(`SELECT `+mediaItemSelectCols+`,
		COALESCE(l.name, ''),
		COALESCE(ser.title, '')
		FROM media_items i
		LEFT JOIN media_libraries l ON l.id = i.library_id
		LEFT JOIN media_items ser ON ser.id = i.series_id AND i.series_id != ''
		WHERE i.id=?`, id)

	var item model.MediaItem
	var genresJSON, tagsJSON, castJSON string
	if err := row.Scan(
		&item.ID, &item.LibraryID, &item.ParentID, &item.SeriesID, &item.ItemType,
		&item.Title, &item.OriginalTitle, &item.SortTitle, &item.Year, &item.ReleaseDate,
		&item.SeasonNumber, &item.EpisodeNumber, &item.TMDBID, &item.IMDBID, &item.DoubanID,
		&item.Overview, &item.Tagline, &item.Rating, &genresJSON, &tagsJSON, &castJSON,
		&item.Status, &item.PosterPath, &item.BackdropPath, &item.LogoPath, &item.StillPath,
		&item.DirPath, &item.CollectionTMDBID, &item.CollectionName, &item.AddedAt, &item.UpdatedAt,
		&item.LibraryName, &item.SeriesTitle,
	); err != nil {
		return nil, err
	}
	unmarshalMediaItemJSON(&item, genresJSON, tagsJSON, castJSON)

	// Attach watch state for the profile.
	if ws, err := s.GetMediaWatchState(profileID, item.ID); err == nil {
		item.WatchState = ws
	} else if !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}

	// Attach files and subtitles.
	files, err := s.ListMediaFilesByItem(item.ID)
	if err != nil {
		return nil, err
	}
	if len(files) > 0 {
		item.Files = files
		item.VersionCount = len(files)
		var total int64
		for _, f := range files {
			total += f.Size
		}
		item.TotalBytes = total
		primary := files[0]
		item.RuntimeMS = primary.DurationMS
		item.Resolution = resolutionFromFile(primary.Width, primary.Height, primary.VersionLabel)
		item.HDRType = primary.HDRType

		subs, err := s.listMediaSubtitlesByFiles(files)
		if err != nil {
			return nil, err
		}
		if len(subs) > 0 {
			item.Subtitles = subs
		}
	}

	// Attach series/season rollups when applicable.
	switch item.ItemType {
	case "series":
		if err := s.enrichSeriesSummary(&item); err != nil {
			return nil, err
		}
	case "season":
		if err := s.enrichSeasonSummary(&item); err != nil {
			return nil, err
		}
	}

	// Attach markers (merging item markers with series_default fallback).
	markers, err := s.ListMediaMarkers(item.ID, item.SeriesID)
	if err != nil {
		return nil, err
	}
	if len(markers) > 0 {
		item.Markers = markers
	}

	return &item, nil
}

func (s *Store) enrichSeriesSummary(item *model.MediaItem) error {
	if err := s.readDB.QueryRow(`SELECT
		COUNT(1),
		COUNT(DISTINCT CASE WHEN i.season_number > 0 THEN i.season_number END)
		FROM media_items i
		WHERE i.series_id=? AND i.item_type='episode' AND `+mediaLeafVisibleSQL("i"), item.ID).
		Scan(&item.EpisodeCount, &item.SeasonCount); err != nil {
		return err
	}
	var explicitSeasons int
	if err := s.readDB.QueryRow(`SELECT COUNT(1) FROM media_items i WHERE i.parent_id=? AND i.item_type='season' AND `+mediaItemVisibleSQL("i"), item.ID).
		Scan(&explicitSeasons); err == nil && explicitSeasons > 0 {
		item.SeasonCount = explicitSeasons
	}

	if err := s.readDB.QueryRow(`SELECT COALESCE(SUM(mf.size), 0)
		FROM media_items ep
		CROSS JOIN media_files mf ON mf.item_id = ep.id AND mf.missing=0
		WHERE ep.item_type='episode' AND ep.series_id=?`, item.ID).
		Scan(&item.TotalBytes); err != nil {
		return err
	}

	var w, h int
	var hdr, verLabel string
	var durMS int64
	err := s.readDB.QueryRow(`SELECT mf.width, mf.height, mf.hdr_type, mf.duration_ms, mf.version_label
		FROM media_items ep
		CROSS JOIN media_files mf ON mf.item_id = ep.id AND mf.missing=0
		WHERE ep.item_type='episode' AND ep.series_id=?
		ORDER BY mf.width DESC, mf.height DESC, mf.size DESC
		LIMIT 1`, item.ID).Scan(&w, &h, &hdr, &durMS, &verLabel)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	if err == nil {
		item.Resolution = resolutionFromFile(w, h, verLabel)
		item.HDRType = hdr
		item.RuntimeMS = durMS
	}
	return nil
}

func (s *Store) enrichSeasonSummary(item *model.MediaItem) error {
	if err := s.readDB.QueryRow(`SELECT COUNT(1) FROM media_items i WHERE i.parent_id=? AND i.item_type='episode' AND `+mediaLeafVisibleSQL("i"), item.ID).
		Scan(&item.EpisodeCount); err != nil {
		return err
	}
	if err := s.readDB.QueryRow(`SELECT COALESCE(SUM(mf.size), 0)
		FROM media_files mf
		JOIN media_items ep ON ep.id = mf.item_id
		WHERE ep.parent_id=? AND mf.missing=0`, item.ID).
		Scan(&item.TotalBytes); err != nil {
		return err
	}
	var w, h int
	var hdr, verLabel string
	var durMS int64
	err := s.readDB.QueryRow(`SELECT mf.width, mf.height, mf.hdr_type, mf.duration_ms, mf.version_label
		FROM media_files mf
		JOIN media_items ep ON ep.id = mf.item_id
		WHERE ep.parent_id=? AND mf.missing=0
		ORDER BY mf.width DESC, mf.height DESC, mf.size DESC
		LIMIT 1`, item.ID).Scan(&w, &h, &hdr, &durMS, &verLabel)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	if err == nil {
		item.Resolution = resolutionFromFile(w, h, verLabel)
		item.HDRType = hdr
		item.RuntimeMS = durMS
	}
	return nil
}

// GetMediaArtworkRefs fetches artwork paths for itemID along with its parent and series
// fallback paths in a single PK LEFT JOIN query. Returns sql.ErrNoRows if not found.
func (s *Store) GetMediaArtworkRefs(itemID string) (*MediaArtworkRefs, error) {
	itemID = strings.TrimSpace(itemID)
	if itemID == "" {
		return nil, sql.ErrNoRows
	}
	var refs MediaArtworkRefs
	err := s.readDB.QueryRow(`SELECT
		i.item_type,
		i.poster_path,
		i.backdrop_path,
		i.logo_path,
		i.still_path,
		COALESCE(p.poster_path, ''),
		COALESCE(p.backdrop_path, ''),
		COALESCE(s.poster_path, ''),
		COALESCE(s.backdrop_path, '')
		FROM media_items i
		LEFT JOIN media_items p ON i.parent_id != '' AND p.id = i.parent_id
		LEFT JOIN media_items s ON i.series_id != '' AND s.id = i.series_id
		WHERE i.id = ?`, itemID).Scan(
		&refs.ItemType,
		&refs.PosterPath,
		&refs.BackdropPath,
		&refs.LogoPath,
		&refs.StillPath,
		&refs.ParentPoster,
		&refs.ParentBackdrop,
		&refs.SeriesPoster,
		&refs.SeriesBackdrop,
	)
	if err != nil {
		return nil, err
	}
	return &refs, nil
}

// GetMediaArtworkSourceFile locates the primary non-missing video file for itemID so
// on-demand thumbnail extraction can serve a video frame when artwork is missing.
// For series and seasons it resolves the first playable episode file in display order.
func (s *Store) GetMediaArtworkSourceFile(itemID, itemType string) (*MediaArtworkSourceFile, error) {
	itemID = strings.TrimSpace(itemID)
	if itemID == "" {
		return nil, sql.ErrNoRows
	}
	var src MediaArtworkSourceFile
	var err error
	switch strings.ToLower(strings.TrimSpace(itemType)) {
	case "series":
		err = s.readDB.QueryRow(`SELECT f.path, f.size, f.mtime, f.duration_ms
			FROM media_items e
			JOIN media_files f ON f.item_id = e.id AND f.missing = 0
			WHERE e.series_id = ? AND e.item_type = 'episode'
			ORDER BY CASE WHEN e.season_number > 0 THEN 0 ELSE 1 END, e.season_number ASC, e.episode_number ASC, f.size DESC
			LIMIT 1`, itemID).Scan(&src.Path, &src.Size, &src.Mtime, &src.DurationMS)
	case "season":
		err = s.readDB.QueryRow(`SELECT f.path, f.size, f.mtime, f.duration_ms
			FROM media_items e
			JOIN media_files f ON f.item_id = e.id AND f.missing = 0
			WHERE e.parent_id = ? AND e.item_type = 'episode'
			ORDER BY e.episode_number ASC, f.size DESC
			LIMIT 1`, itemID).Scan(&src.Path, &src.Size, &src.Mtime, &src.DurationMS)
	default:
		err = s.readDB.QueryRow(`SELECT f.path, f.size, f.mtime, f.duration_ms
			FROM media_files f
			WHERE f.item_id = ? AND f.missing = 0
			ORDER BY f.size DESC
			LIMIT 1`, itemID).Scan(&src.Path, &src.Size, &src.Mtime, &src.DurationMS)
	}
	if err != nil {
		return nil, err
	}
	return &src, nil
}

// FindMediaItemByTMDB looks up a media item by itemType and TMDB ID. Returns sql.ErrNoRows if not found.
func (s *Store) FindMediaItemByTMDB(itemType, tmdbID string) (*model.MediaItem, error) {
	return s.FindMediaItemByTMDBInLibrary("", itemType, tmdbID)
}

// FindMediaItemByTMDBInLibrary looks up a media item by libraryID, itemType, and TMDB ID.
// When libraryID is empty, it searches across all libraries. Returns sql.ErrNoRows if not found.
func (s *Store) FindMediaItemByTMDBInLibrary(libraryID, itemType, tmdbID string) (*model.MediaItem, error) {
	tmdbID = strings.TrimSpace(tmdbID)
	if tmdbID == "" {
		return nil, sql.ErrNoRows
	}
	q := `SELECT ` + mediaItemSelectCols + ` FROM media_items i WHERE i.tmdb_id != '' AND i.tmdb_id=?`
	args := []any{tmdbID}
	if libID := strings.TrimSpace(libraryID); libID != "" {
		q += ` AND i.library_id=?`
		args = append(args, libID)
	}
	if it := strings.TrimSpace(itemType); it != "" {
		q += ` AND i.item_type=?`
		args = append(args, it)
	}
	q += ` ORDER BY i.added_at ASC, i.id ASC LIMIT 1`
	return s.querySingleMediaItem(q, args...)
}

// FindMediaItemByDir looks up a media item by itemType and directory path. Returns sql.ErrNoRows if not found.
func (s *Store) FindMediaItemByDir(itemType, dirPath string) (*model.MediaItem, error) {
	dirPath = strings.TrimSpace(dirPath)
	if dirPath == "" {
		return nil, sql.ErrNoRows
	}
	q := `SELECT ` + mediaItemSelectCols + ` FROM media_items i WHERE i.dir_path != '' AND i.dir_path=?`
	args := []any{dirPath}
	if it := strings.TrimSpace(itemType); it != "" {
		q += ` AND i.item_type=?`
		args = append(args, it)
	}
	q += ` ORDER BY i.added_at ASC, i.id ASC LIMIT 1`
	return s.querySingleMediaItem(q, args...)
}

// FindMediaItemByTitleYear looks up a media item matching title/original_title (case-insensitive) and optional library/type/year.
// Returns sql.ErrNoRows if not found.
func (s *Store) FindMediaItemByTitleYear(libraryID, itemType, title, year string) (*model.MediaItem, error) {
	title = strings.TrimSpace(title)
	if title == "" {
		return nil, sql.ErrNoRows
	}
	q := `SELECT ` + mediaItemSelectCols + ` FROM media_items i WHERE (LOWER(i.title)=LOWER(?) OR LOWER(i.original_title)=LOWER(?))`
	args := []any{title, title}
	if libID := strings.TrimSpace(libraryID); libID != "" {
		q += ` AND i.library_id=?`
		args = append(args, libID)
	}
	if it := strings.TrimSpace(itemType); it != "" {
		q += ` AND i.item_type=?`
		args = append(args, it)
	}
	if yr := strings.TrimSpace(year); yr != "" {
		q += ` AND i.year=?`
		args = append(args, yr)
	}
	q += ` ORDER BY CASE WHEN LOWER(i.title)=LOWER(?) THEN 0 ELSE 1 END, i.added_at ASC, i.id ASC LIMIT 1`
	args = append(args, title)
	return s.querySingleMediaItem(q, args...)
}

// FindEpisodeItem looks up a specific episode belonging to seriesID by season and episode number.
// Returns sql.ErrNoRows if not found.
func (s *Store) FindEpisodeItem(seriesID string, seasonNum, episodeNum int) (*model.MediaItem, error) {
	seriesID = strings.TrimSpace(seriesID)
	if seriesID == "" {
		return nil, sql.ErrNoRows
	}
	q := `SELECT ` + mediaItemSelectCols + ` FROM media_items i
		WHERE i.series_id=? AND i.item_type='episode' AND i.season_number=? AND i.episode_number=?
		ORDER BY i.added_at ASC, i.id ASC LIMIT 1`
	return s.querySingleMediaItem(q, seriesID, seasonNum, episodeNum)
}

func (s *Store) querySingleMediaItem(q string, args ...any) (*model.MediaItem, error) {
	row := s.readDB.QueryRow(q, args...)
	item, err := scanMediaItem(row)
	if err != nil {
		return nil, err
	}
	return &item, nil
}

// ListMediaChildren returns direct child items of parentID (optionally filtered by itemType),
// sorted by season_number ASC, episode_number ASC, title ASC, and enriched for profileID.
func (s *Store) ListMediaChildren(parentID, itemType, profileID string) ([]model.MediaItem, error) {
	q := `SELECT ` + mediaItemSelectCols + ` FROM media_items i WHERE i.parent_id=? AND ` + mediaItemVisibleSQL("i")
	args := []any{strings.TrimSpace(parentID)}
	if it := strings.TrimSpace(itemType); it != "" {
		q += ` AND i.item_type=?`
		args = append(args, it)
	}
	q += ` ORDER BY i.season_number ASC, i.episode_number ASC, i.title ASC, i.id ASC`

	items, err := s.queryMediaItemsRaw(q, args...)
	if err != nil {
		return nil, err
	}
	if err := s.enrichMediaItems(items, normalizeProfileID(profileID)); err != nil {
		return nil, err
	}
	return items, nil
}

// ListSeriesEpisodes returns all episodes of seriesID sorted by season_number ASC, episode_number ASC,
// enriched with file metrics and watch state for profileID.
func (s *Store) ListSeriesEpisodes(seriesID, profileID string) ([]model.MediaItem, error) {
	q := `SELECT ` + mediaItemSelectCols + ` FROM media_items i
		WHERE i.series_id=? AND i.item_type='episode' AND ` + mediaLeafVisibleSQL("i") + `
		ORDER BY i.season_number ASC, i.episode_number ASC, i.title ASC, i.id ASC`
	items, err := s.queryMediaItemsRaw(q, strings.TrimSpace(seriesID))
	if err != nil {
		return nil, err
	}
	if err := s.enrichMediaItems(items, normalizeProfileID(profileID)); err != nil {
		return nil, err
	}
	return items, nil
}

// UpdateMediaItemTags updates tags_json on a media item and keeps its media_fts index in sync.
func (s *Store) UpdateMediaItemTags(id string, tags []string) error {
	id = strings.TrimSpace(id)
	if id == "" {
		return nil
	}
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	tagsJSON := marshalStringSliceJSON(tags)
	res, err := tx.Exec(`UPDATE media_items SET tags_json=?, updated_at=? WHERE id=?`, tagsJSON, time.Now().UTC(), id)
	if err != nil {
		return err
	}
	affected, _ := res.RowsAffected()
	if affected > 0 {
		var rowID int64
		var title, origTitle, genresJSON, castJSON string
		if err := tx.QueryRow(`SELECT rowid, title, original_title, genres_json, cast_json FROM media_items WHERE id=?`, id).
			Scan(&rowID, &title, &origTitle, &genresJSON, &castJSON); err != nil {
			return err
		}
		var genres []string
		var cast []model.MediaCastMember
		_ = json.Unmarshal([]byte(genresJSON), &genres)
		_ = json.Unmarshal([]byte(castJSON), &cast)
		if err := upsertMediaFTSTx(tx, rowID, id, title, origTitle, genres, tags, cast); err != nil {
			return err
		}
	}
	return s.commitMediaTx(tx)
}

// MergeMediaItemInto transactionally moves media_files, media_watch_state, media_markers,
// media_collection_items (and child seasons/episodes when merging series/seasons) from
// duplicate sourceID into canonical targetID, then deletes sourceID and its FTS5 entry.
func (s *Store) MergeMediaItemInto(sourceID, targetID string) error {
	sourceID = strings.TrimSpace(sourceID)
	targetID = strings.TrimSpace(targetID)
	if sourceID == "" || targetID == "" {
		return errors.New("source and target media item ids are required")
	}
	if sourceID == targetID {
		return nil
	}

	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	var targetType string
	if err := tx.QueryRow(`SELECT item_type FROM media_items WHERE id=?`, targetID).Scan(&targetType); err != nil {
		return err
	}
	var sourceType string
	err = tx.QueryRow(`SELECT item_type FROM media_items WHERE id=?`, sourceID).Scan(&sourceType)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}

	now := time.Now().UTC()

	// If merging duplicate series or seasons, first merge/re-parent child seasons and episodes cleanly.
	if sourceType == "series" && targetType == "series" {
		if err := mergeSeriesChildrenTx(tx, sourceID, targetID, now); err != nil {
			return err
		}
	} else if sourceType == "season" && targetType == "season" {
		if err := mergeSeasonEpisodesTx(tx, sourceID, targetID, now); err != nil {
			return err
		}
	}

	if err := mergeSingleMediaItemRowsTx(tx, sourceID, targetID, now); err != nil {
		return err
	}
	if _, err := tx.Exec(`UPDATE media_items SET updated_at=? WHERE id=?`, now, targetID); err != nil {
		return err
	}
	return s.commitMediaTx(tx)
}

func mergeSeriesChildrenTx(tx *sql.Tx, sourceSeriesID, targetSeriesID string, now time.Time) error {
	// 1. Map existing target seasons by season_number.
	targetSeasons := make(map[int]string)
	tRows, err := tx.Query(`SELECT id, season_number FROM media_items WHERE parent_id=? AND item_type='season'`, targetSeriesID)
	if err != nil {
		return err
	}
	for tRows.Next() {
		var id string
		var num int
		if err := tRows.Scan(&id, &num); err != nil {
			_ = tRows.Close()
			return err
		}
		targetSeasons[num] = id
	}
	if err := tRows.Err(); err != nil {
		_ = tRows.Close()
		return err
	}
	if err := tRows.Close(); err != nil {
		return err
	}

	// 2. Collect source seasons.
	type childSeason struct {
		id  string
		num int
	}
	sRows, err := tx.Query(`SELECT id, season_number FROM media_items WHERE parent_id=? AND item_type='season'`, sourceSeriesID)
	if err != nil {
		return err
	}
	var srcSeasons []childSeason
	for sRows.Next() {
		var cs childSeason
		if err := sRows.Scan(&cs.id, &cs.num); err != nil {
			_ = sRows.Close()
			return err
		}
		srcSeasons = append(srcSeasons, cs)
	}
	if err := sRows.Err(); err != nil {
		_ = sRows.Close()
		return err
	}
	if err := sRows.Close(); err != nil {
		return err
	}

	// Map duplicate episodes between source series and target series before updating season links.
	type epKey struct {
		season int
		ep     int
	}
	targetEps := make(map[epKey]string)
	teRows, err := tx.Query(`SELECT id, season_number, episode_number FROM media_items WHERE series_id=? AND item_type='episode'`, targetSeriesID)
	if err != nil {
		return err
	}
	for teRows.Next() {
		var id string
		var sn, en int
		if err := teRows.Scan(&id, &sn, &en); err != nil {
			_ = teRows.Close()
			return err
		}
		targetEps[epKey{sn, en}] = id
	}
	if err := teRows.Err(); err != nil {
		_ = teRows.Close()
		return err
	}
	if err := teRows.Close(); err != nil {
		return err
	}

	type childEp struct {
		id       string
		parentID string
		sn, en   int
	}
	seRows, err := tx.Query(`SELECT id, parent_id, season_number, episode_number FROM media_items WHERE series_id=? AND item_type='episode'`, sourceSeriesID)
	if err != nil {
		return err
	}
	var srcEps []childEp
	for seRows.Next() {
		var ce childEp
		if err := seRows.Scan(&ce.id, &ce.parentID, &ce.sn, &ce.en); err != nil {
			_ = seRows.Close()
			return err
		}
		srcEps = append(srcEps, ce)
	}
	if err := seRows.Err(); err != nil {
		_ = seRows.Close()
		return err
	}
	if err := seRows.Close(); err != nil {
		return err
	}

	// Re-parent or merge seasons.
	seasonRedirect := make(map[string]string)
	for _, cs := range srcSeasons {
		if targetSeasonID, exists := targetSeasons[cs.num]; exists {
			seasonRedirect[cs.id] = targetSeasonID
		} else {
			if _, err := tx.Exec(`UPDATE media_items SET parent_id=?, series_id=?, updated_at=? WHERE id=?`, targetSeriesID, targetSeriesID, now, cs.id); err != nil {
				return err
			}
			targetSeasons[cs.num] = cs.id
		}
	}

	// Merge duplicate episodes or re-parent unique episodes.
	for _, ce := range srcEps {
		if targetEpID, exists := targetEps[epKey{ce.sn, ce.en}]; exists {
			if err := mergeSingleMediaItemRowsTx(tx, ce.id, targetEpID, now); err != nil {
				return err
			}
		} else {
			newParent := ce.parentID
			if redir, ok := seasonRedirect[ce.parentID]; ok {
				newParent = redir
			} else if ce.parentID == sourceSeriesID {
				if tsID, ok := targetSeasons[ce.sn]; ok {
					newParent = tsID
				} else {
					newParent = targetSeriesID
				}
			}
			if _, err := tx.Exec(`UPDATE media_items SET parent_id=?, series_id=?, updated_at=? WHERE id=?`, newParent, targetSeriesID, now, ce.id); err != nil {
				return err
			}
			targetEps[epKey{ce.sn, ce.en}] = ce.id
		}
	}

	// Merge and delete duplicate season containers now that their episodes have moved.
	for srcSeasonID, targetSeasonID := range seasonRedirect {
		if err := mergeSingleMediaItemRowsTx(tx, srcSeasonID, targetSeasonID, now); err != nil {
			return err
		}
	}
	return nil
}

func mergeSeasonEpisodesTx(tx *sql.Tx, sourceSeasonID, targetSeasonID string, now time.Time) error {
	var targetSeriesID string
	if err := tx.QueryRow(`SELECT series_id FROM media_items WHERE id=?`, targetSeasonID).Scan(&targetSeriesID); err != nil {
		return err
	}
	targetEps := make(map[int]string)
	tRows, err := tx.Query(`SELECT id, episode_number FROM media_items WHERE parent_id=? AND item_type='episode'`, targetSeasonID)
	if err != nil {
		return err
	}
	for tRows.Next() {
		var id string
		var en int
		if err := tRows.Scan(&id, &en); err != nil {
			_ = tRows.Close()
			return err
		}
		targetEps[en] = id
	}
	if err := tRows.Err(); err != nil {
		_ = tRows.Close()
		return err
	}
	if err := tRows.Close(); err != nil {
		return err
	}

	type childEp struct {
		id string
		en int
	}
	sRows, err := tx.Query(`SELECT id, episode_number FROM media_items WHERE parent_id=? AND item_type='episode'`, sourceSeasonID)
	if err != nil {
		return err
	}
	var srcEps []childEp
	for sRows.Next() {
		var ce childEp
		if err := sRows.Scan(&ce.id, &ce.en); err != nil {
			_ = sRows.Close()
			return err
		}
		srcEps = append(srcEps, ce)
	}
	if err := sRows.Err(); err != nil {
		_ = sRows.Close()
		return err
	}
	if err := sRows.Close(); err != nil {
		return err
	}

	for _, ce := range srcEps {
		if targetEpID, exists := targetEps[ce.en]; exists {
			if err := mergeSingleMediaItemRowsTx(tx, ce.id, targetEpID, now); err != nil {
				return err
			}
		} else {
			if _, err := tx.Exec(`UPDATE media_items SET parent_id=?, series_id=?, updated_at=? WHERE id=?`, targetSeasonID, targetSeriesID, now, ce.id); err != nil {
				return err
			}
		}
	}
	return nil
}

func mergeSingleMediaItemRowsTx(tx *sql.Tx, sourceID, targetID string, now time.Time) error {
	// 1. Move media_files (subtitles stay linked via file_id).
	if _, err := tx.Exec(`UPDATE media_files SET item_id=?, updated_at=? WHERE item_id=?`, targetID, now, sourceID); err != nil {
		return err
	}

	// 2. Merge media_watch_state across all profiles without PK collisions or losing bookmarks/locks.
	if _, err := tx.Exec(`INSERT INTO media_watch_state (
			profile_id, item_id, file_id, position_ms, duration_ms,
			watched, play_count, in_watchlist, favorited, keep_forever,
			last_watched_at, updated_at
		)
		SELECT profile_id, ?, file_id, position_ms, duration_ms,
		       watched, play_count, in_watchlist, favorited, keep_forever,
		       last_watched_at, updated_at
		FROM media_watch_state
		WHERE item_id=?
		ON CONFLICT(profile_id, item_id) DO UPDATE SET
			file_id=CASE WHEN media_watch_state.file_id != '' THEN media_watch_state.file_id ELSE excluded.file_id END,
			position_ms=CASE WHEN media_watch_state.watched = 1 OR excluded.watched = 1 THEN 0 ELSE MAX(media_watch_state.position_ms, excluded.position_ms) END,
			duration_ms=MAX(media_watch_state.duration_ms, excluded.duration_ms),
			watched=MAX(media_watch_state.watched, excluded.watched),
			play_count=MAX(media_watch_state.play_count, excluded.play_count),
			in_watchlist=MAX(media_watch_state.in_watchlist, excluded.in_watchlist),
			favorited=MAX(media_watch_state.favorited, excluded.favorited),
			keep_forever=MAX(media_watch_state.keep_forever, excluded.keep_forever),
			last_watched_at=CASE
				WHEN media_watch_state.last_watched_at IS NULL THEN excluded.last_watched_at
				WHEN excluded.last_watched_at IS NULL THEN media_watch_state.last_watched_at
				WHEN excluded.last_watched_at > media_watch_state.last_watched_at THEN excluded.last_watched_at
				ELSE media_watch_state.last_watched_at
			END,
			updated_at=CASE
				WHEN excluded.updated_at > media_watch_state.updated_at THEN excluded.updated_at
				ELSE media_watch_state.updated_at
			END`, targetID, sourceID); err != nil {
		return err
	}
	if _, err := tx.Exec(`DELETE FROM media_watch_state WHERE item_id=?`, sourceID); err != nil {
		return err
	}

	// 3. Move non-duplicate media_markers, then drop remaining duplicates on sourceID.
	if _, err := tx.Exec(`UPDATE media_markers
		SET item_id=?
		WHERE item_id=?
		  AND NOT EXISTS (
			SELECT 1 FROM media_markers m2
			WHERE m2.item_id=?
			  AND m2.kind=media_markers.kind
			  AND m2.start_ms=media_markers.start_ms
			  AND m2.end_ms=media_markers.end_ms
			  AND m2.source=media_markers.source
		  )`, targetID, sourceID, targetID); err != nil {
		return err
	}
	if _, err := tx.Exec(`DELETE FROM media_markers WHERE item_id=?`, sourceID); err != nil {
		return err
	}

	// 4. Move collection memberships without PK conflicts.
	if _, err := tx.Exec(`INSERT OR IGNORE INTO media_collection_items (collection_id, item_id, sort_order)
		SELECT collection_id, ?, sort_order
		FROM media_collection_items
		WHERE item_id=?`, targetID, sourceID); err != nil {
		return err
	}
	if _, err := tx.Exec(`DELETE FROM media_collection_items WHERE item_id=?`, sourceID); err != nil {
		return err
	}

	// 5. Remove sourceID from media_fts (via O(log N) rowid) BEFORE deleting media_items row.
	if _, err := tx.Exec(`DELETE FROM media_fts WHERE rowid IN (SELECT rowid FROM media_items WHERE id=?)`, sourceID); err != nil {
		return err
	}
	_, err := tx.Exec(`DELETE FROM media_items WHERE id=?`, sourceID)
	return err
}

// DeleteMediaItemCascade deletes media item id along with all descendant seasons/episodes,
// cascades deletion across media_subtitles, media_files, media_watch_state, media_collection_items,
// media_markers, and media_fts, and prunes any parent season or series left with zero episodes
// (including any remaining empty seasons of a pruned series). Returns sql.ErrNoRows if id does not exist.
func (s *Store) DeleteMediaItemCascade(id string) ([]string, error) {
	id = strings.TrimSpace(id)
	if id == "" {
		return nil, sql.ErrNoRows
	}
	tx, err := s.db.Begin()
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()

	var itemType, parentID, seriesID string
	err = tx.QueryRow(`SELECT item_type, parent_id, series_id FROM media_items WHERE id=?`, id).
		Scan(&itemType, &parentID, &seriesID)
	if err != nil {
		return nil, err
	}

	rows, err := tx.Query(`SELECT id FROM media_items WHERE id=?
		UNION SELECT id FROM media_items WHERE parent_id=?
		UNION SELECT id FROM media_items WHERE series_id=? AND item_type IN ('season', 'episode')`, id, id, id)
	if err != nil {
		return nil, err
	}
	seen := make(map[string]struct{})
	removedIDs := make([]string, 0, 4)
	addRemoved := func(itemID string) bool {
		itemID = strings.TrimSpace(itemID)
		if itemID == "" {
			return false
		}
		if _, dup := seen[itemID]; dup {
			return false
		}
		seen[itemID] = struct{}{}
		removedIDs = append(removedIDs, itemID)
		return true
	}
	addRemoved(id)
	for rows.Next() {
		var childID string
		if err := rows.Scan(&childID); err != nil {
			_ = rows.Close()
			return nil, err
		}
		addRemoved(childID)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, err
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}

	if err := deleteMediaItemsCascadeTx(tx, removedIDs); err != nil {
		return nil, err
	}

	switch itemType {
	case "episode":
		pruned, pErr := pruneEmptyParentsAfterEpisodeDeleteTx(tx, parentID, seriesID)
		if pErr != nil {
			return nil, pErr
		}
		for _, pid := range pruned {
			addRemoved(pid)
		}
	case "season":
		if seriesID != "" && seriesID != id {
			var remainingEps, remainingSeasons int
			if err := tx.QueryRow(`SELECT COUNT(1) FROM media_items WHERE series_id=? AND item_type='episode'`, seriesID).Scan(&remainingEps); err != nil {
				return nil, err
			}
			if err := tx.QueryRow(`SELECT COUNT(1) FROM media_items WHERE (parent_id=? OR series_id=?) AND item_type='season'`, seriesID, seriesID).Scan(&remainingSeasons); err != nil {
				return nil, err
			}
			if remainingEps == 0 && remainingSeasons == 0 {
				if err := deleteMediaItemsCascadeTx(tx, []string{seriesID}); err != nil {
					return nil, err
				}
				addRemoved(seriesID)
			}
		}
	}

	if err := s.commitMediaTx(tx); err != nil {
		return nil, err
	}
	return removedIDs, nil
}

// pruneEmptyParentsAfterEpisodeDeleteTx prunes an empty parent season and/or an empty parent
// series (plus ALL remaining empty seasons belonging to that series) inside an active transaction.
func pruneEmptyParentsAfterEpisodeDeleteTx(tx *sql.Tx, parentID, seriesID string) ([]string, error) {
	var pruned []string
	seen := make(map[string]struct{})
	addPruned := func(id string) {
		id = strings.TrimSpace(id)
		if id == "" {
			return
		}
		if _, dup := seen[id]; dup {
			return
		}
		seen[id] = struct{}{}
		pruned = append(pruned, id)
	}

	if parentID != "" {
		var seasonEps int
		if err := tx.QueryRow(`SELECT COUNT(1) FROM media_items WHERE parent_id=? AND item_type='episode'`, parentID).Scan(&seasonEps); err != nil {
			return nil, err
		}
		if seasonEps == 0 {
			var exists int
			if err := tx.QueryRow(`SELECT COUNT(1) FROM media_items WHERE id=?`, parentID).Scan(&exists); err != nil {
				return nil, err
			}
			if exists > 0 {
				if err := deleteMediaItemsCascadeTx(tx, []string{parentID}); err != nil {
					return nil, err
				}
				addPruned(parentID)
			}
		}
	}

	if seriesID != "" {
		var seriesEps int
		if err := tx.QueryRow(`SELECT COUNT(1) FROM media_items WHERE series_id=? AND item_type='episode'`, seriesID).Scan(&seriesEps); err != nil {
			return nil, err
		}
		if seriesEps == 0 {
			sRows, err := tx.Query(`SELECT id FROM media_items WHERE (parent_id=? OR series_id=?) AND item_type='season'`, seriesID, seriesID)
			if err != nil {
				return nil, err
			}
			var toDelete []string
			for sRows.Next() {
				var sid string
				if err := sRows.Scan(&sid); err != nil {
					_ = sRows.Close()
					return nil, err
				}
				toDelete = append(toDelete, sid)
			}
			if err := sRows.Err(); err != nil {
				_ = sRows.Close()
				return nil, err
			}
			if err := sRows.Close(); err != nil {
				return nil, err
			}

			var seriesExists int
			if err := tx.QueryRow(`SELECT COUNT(1) FROM media_items WHERE id=?`, seriesID).Scan(&seriesExists); err != nil {
				return nil, err
			}
			if seriesExists > 0 {
				toDelete = append(toDelete, seriesID)
			}
			if len(toDelete) > 0 {
				if err := deleteMediaItemsCascadeTx(tx, toDelete); err != nil {
					return nil, err
				}
				for _, id := range toDelete {
					addPruned(id)
				}
			}
		}
	}
	return pruned, nil
}

// VerifyMediaItemExists performs a fast primary-key existence check for itemID in media_items.
func (s *Store) VerifyMediaItemExists(itemID string) (bool, error) {
	itemID = strings.TrimSpace(itemID)
	if itemID == "" {
		return false, nil
	}
	var dummy int
	err := s.readDB.QueryRow(`SELECT 1 FROM media_items WHERE id=? LIMIT 1`, itemID).Scan(&dummy)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

// HasKeepForeverLock checks across ALL viewing profiles whether itemID, any ancestor
// (parent season or series), or any descendant (child season or episode) has keep_forever=1.
func (s *Store) HasKeepForeverLock(itemID string) (locked bool, lockedByID string, err error) {
	itemID = strings.TrimSpace(itemID)
	if itemID == "" {
		return false, "", nil
	}
	err = s.readDB.QueryRow(`SELECT ws.item_id
		FROM media_watch_state ws
		WHERE ws.keep_forever = 1
		  AND ws.item_id IN (
			SELECT id FROM media_items WHERE id = ?
			UNION SELECT parent_id FROM media_items WHERE id = ? AND parent_id != ''
			UNION SELECT series_id FROM media_items WHERE id = ? AND series_id != ''
			UNION SELECT id FROM media_items WHERE parent_id = ?
			UNION SELECT id FROM media_items WHERE series_id = ?
		  )
		ORDER BY CASE WHEN ws.item_id = ? THEN 0 ELSE 1 END, ws.item_id ASC
		LIMIT 1`, itemID, itemID, itemID, itemID, itemID, itemID).Scan(&lockedByID)
	if errors.Is(err, sql.ErrNoRows) {
		return false, "", nil
	}
	if err != nil {
		return false, "", err
	}
	return true, lockedByID, nil
}

// DeleteMediaItem deletes a media item (and any descendant seasons/episodes if it is a series or season)
// and cascades deletion from media_subtitles, media_files, media_watch_state, media_collection_items, media_markers, and media_fts.
func (s *Store) DeleteMediaItem(id string) error {
	id = strings.TrimSpace(id)
	if id == "" {
		return nil
	}
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	rows, err := tx.Query(`SELECT id FROM media_items WHERE id=?
		UNION SELECT id FROM media_items WHERE parent_id=?
		UNION SELECT id FROM media_items WHERE series_id=? AND item_type='episode'`, id, id, id)
	if err != nil {
		return err
	}
	var ids []string
	for rows.Next() {
		var itemID string
		if err := rows.Scan(&itemID); err != nil {
			_ = rows.Close()
			return err
		}
		ids = append(ids, itemID)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return err
	}
	if err := rows.Close(); err != nil {
		return err
	}
	if len(ids) == 0 {
		// Ensure even orphan FTS/related rows for id are cleaned if item row was absent.
		ids = []string{id}
	}
	if err := deleteMediaItemsCascadeTx(tx, ids); err != nil {
		return err
	}
	return s.commitMediaTx(tx)
}

// PruneZeroFileMediaItems removes completely file-less orphan items (zero rows in media_files,
// preserving soft-missing rows that still have a missing=1 grace record), then cleans empty seasons/series.
func (s *Store) PruneZeroFileMediaItems() (int, error) {
	tx, err := s.db.Begin()
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback() }()

	totalPruned := 0

	// 1. Delete movies, videos, and episodes that have zero rows in media_files.
	leafRows, err := tx.Query(`SELECT id FROM media_items i
		WHERE i.item_type IN ('movie', 'video', 'episode')
		  AND NOT EXISTS (SELECT 1 FROM media_files mf WHERE mf.item_id = i.id)`)
	if err != nil {
		return 0, err
	}
	var leafIDs []string
	for leafRows.Next() {
		var id string
		if err := leafRows.Scan(&id); err != nil {
			_ = leafRows.Close()
			return 0, err
		}
		leafIDs = append(leafIDs, id)
	}
	if err := leafRows.Err(); err != nil {
		_ = leafRows.Close()
		return 0, err
	}
	if err := leafRows.Close(); err != nil {
		return 0, err
	}
	if len(leafIDs) > 0 {
		if err := deleteMediaItemsCascadeTx(tx, leafIDs); err != nil {
			return 0, err
		}
		totalPruned += len(leafIDs)
	}

	// 2. Delete seasons that have no remaining episodes.
	seasonRows, err := tx.Query(`SELECT id FROM media_items s
		WHERE s.item_type = 'season'
		  AND NOT EXISTS (SELECT 1 FROM media_items e WHERE e.parent_id = s.id AND e.item_type = 'episode')`)
	if err != nil {
		return 0, err
	}
	var seasonIDs []string
	for seasonRows.Next() {
		var id string
		if err := seasonRows.Scan(&id); err != nil {
			_ = seasonRows.Close()
			return 0, err
		}
		seasonIDs = append(seasonIDs, id)
	}
	if err := seasonRows.Err(); err != nil {
		_ = seasonRows.Close()
		return 0, err
	}
	if err := seasonRows.Close(); err != nil {
		return 0, err
	}
	if len(seasonIDs) > 0 {
		if err := deleteMediaItemsCascadeTx(tx, seasonIDs); err != nil {
			return 0, err
		}
		totalPruned += len(seasonIDs)
	}

	// 3. Delete series that have no remaining episodes.
	seriesRows, err := tx.Query(`SELECT id FROM media_items s
		WHERE s.item_type = 'series'
		  AND NOT EXISTS (SELECT 1 FROM media_items e WHERE e.series_id = s.id AND e.item_type = 'episode')`)
	if err != nil {
		return 0, err
	}
	var seriesIDs []string
	for seriesRows.Next() {
		var id string
		if err := seriesRows.Scan(&id); err != nil {
			_ = seriesRows.Close()
			return 0, err
		}
		seriesIDs = append(seriesIDs, id)
	}
	if err := seriesRows.Err(); err != nil {
		_ = seriesRows.Close()
		return 0, err
	}
	if err := seriesRows.Close(); err != nil {
		return 0, err
	}
	if len(seriesIDs) > 0 {
		if err := deleteMediaItemsCascadeTx(tx, seriesIDs); err != nil {
			return 0, err
		}
		totalPruned += len(seriesIDs)
	}

	if err := s.commitMediaTx(tx); err != nil {
		return 0, err
	}
	return totalPruned, nil
}

// PruneLibraryOutOfScopeFiles removes media_files in libraryID whose paths no longer reside under
// any of allowedPaths (e.g. after shared-root library path partitioning) and prunes resulting empty items.
func (s *Store) PruneLibraryOutOfScopeFiles(libraryID string, allowedPaths []string) (int, error) {
	libraryID = strings.TrimSpace(libraryID)
	if libraryID == "" {
		return 0, nil
	}
	cleanAllowed := make([]string, 0, len(allowedPaths))
	for _, p := range allowedPaths {
		if c := filepath.Clean(strings.TrimSpace(p)); c != "" && c != "." {
			cleanAllowed = append(cleanAllowed, c)
		}
	}

	tx, err := s.db.Begin()
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback() }()

	rows, err := tx.Query(`SELECT mf.id, mf.path
		FROM media_files mf
		JOIN media_items mi ON mi.id = mf.item_id
		WHERE mi.library_id = ?`, libraryID)
	if err != nil {
		return 0, err
	}
	var dropFileIDs []string
	for rows.Next() {
		var fid, fpath string
		if err := rows.Scan(&fid, &fpath); err != nil {
			_ = rows.Close()
			return 0, err
		}
		cp := filepath.Clean(fpath)
		inScope := false
		for _, root := range cleanAllowed {
			if cp == root || strings.HasPrefix(cp, root+string(filepath.Separator)) {
				inScope = true
				break
			}
		}
		if !inScope {
			dropFileIDs = append(dropFileIDs, fid)
		}
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return 0, err
	}
	if err := rows.Close(); err != nil {
		return 0, err
	}

	for start := 0; start < len(dropFileIDs); start += mediaInClauseChunkSize {
		end := min(len(dropFileIDs), start+mediaInClauseChunkSize)
		chunk := dropFileIDs[start:end]
		ph := placeholders(len(chunk))
		args := stringSliceToAny(chunk)
		if _, err := tx.Exec(`DELETE FROM media_subtitles WHERE file_id IN (`+ph+`)`, args...); err != nil {
			return 0, err
		}
		if _, err := tx.Exec(`DELETE FROM media_files WHERE id IN (`+ph+`)`, args...); err != nil {
			return 0, err
		}
	}

	if err := s.commitMediaTx(tx); err != nil {
		return 0, err
	}
	prunedItems, err := s.PruneZeroFileMediaItems()
	if err != nil {
		return len(dropFileIDs), err
	}
	return len(dropFileIDs) + prunedItems, nil
}

func deleteMediaItemsCascadeTx(tx *sql.Tx, itemIDs []string) error {
	if len(itemIDs) == 0 {
		return nil
	}
	for start := 0; start < len(itemIDs); start += mediaInClauseChunkSize {
		end := min(len(itemIDs), start+mediaInClauseChunkSize)
		chunk := itemIDs[start:end]
		ph := placeholders(len(chunk))
		args := stringSliceToAny(chunk)

		if _, err := tx.Exec(`DELETE FROM media_subtitles WHERE file_id IN (SELECT id FROM media_files WHERE item_id IN (`+ph+`))`, args...); err != nil {
			return err
		}
		if _, err := tx.Exec(`DELETE FROM media_files WHERE item_id IN (`+ph+`)`, args...); err != nil {
			return err
		}
		if _, err := tx.Exec(`DELETE FROM media_watch_state WHERE item_id IN (`+ph+`)`, args...); err != nil {
			return err
		}
		if _, err := tx.Exec(`DELETE FROM media_collection_items WHERE item_id IN (`+ph+`)`, args...); err != nil {
			return err
		}
		if _, err := tx.Exec(`DELETE FROM media_markers WHERE item_id IN (`+ph+`)`, args...); err != nil {
			return err
		}
		if _, err := tx.Exec(`DELETE FROM media_fts WHERE rowid IN (SELECT rowid FROM media_items WHERE id IN (`+ph+`))`, args...); err != nil {
			return err
		}
		if _, err := tx.Exec(`DELETE FROM media_items WHERE id IN (`+ph+`)`, args...); err != nil {
			return err
		}
	}
	return nil
}

// QueryMediaItems searches, filters, sorts, and paginates media items, enriching the page with
// primary file metadata (resolution, HDR, runtime, size, version count), series episode count, and profile watch state.
func (s *Store) QueryMediaItems(q MediaItemQuery) ([]model.MediaItem, int, error) {
	profileID := normalizeProfileID(q.ProfileID)
	limit := q.Limit
	if limit <= 0 {
		limit = 50
	}
	offset := q.Offset
	if offset < 0 {
		offset = 0
	}

	var (
		joins string
		conds []string
		args  []any
	)

	watchFilter := strings.ToLower(strings.TrimSpace(q.WatchFilter))
	if watchFilter != "" && watchFilter != "all" {
		joins += ` LEFT JOIN media_watch_state ws ON ws.item_id = i.id AND ws.profile_id = ?`
		args = append(args, profileID)
	}

	if libID := strings.TrimSpace(q.LibraryID); libID != "" {
		conds = append(conds, `i.library_id = ?`)
		args = append(args, libID)
	}

	itemType := strings.ToLower(strings.TrimSpace(q.ItemType))
	if itemType == "" || itemType == "all" {
		conds = append(conds, `i.item_type IN ('movie', 'series', 'video')`)
	} else {
		conds = append(conds, `i.item_type = ?`)
		args = append(args, itemType)
	}
	conds = append(conds, mediaItemVisibleSQL("i"))

	if kw := strings.TrimSpace(q.Keyword); kw != "" {
		kwCond, kwArgs := buildMediaKeywordFilter(kw)
		if kwCond != "" {
			conds = append(conds, kwCond)
			args = append(args, kwArgs...)
		}
	}

	if genre := strings.TrimSpace(q.Genre); genre != "" {
		conds = append(conds, `EXISTS (SELECT 1 FROM json_each(i.genres_json) WHERE LOWER(value) = LOWER(?))`)
		args = append(args, genre)
	}

	if q.MinRating > 0 {
		conds = append(conds, `i.rating >= ?`)
		args = append(args, q.MinRating)
	}

	if resFilter := strings.ToLower(strings.TrimSpace(q.Resolution)); resFilter != "" && resFilter != "all" {
		resCond := buildResolutionFilterSQL(resFilter)
		if resCond != "" {
			conds = append(conds, `i.id IN (
				SELECT DISTINCT CAST(COALESCE(NULLIF(mi.series_id, ''), mi.id) AS TEXT)
				FROM media_files mf
				JOIN media_items mi ON mi.id = mf.item_id
				WHERE mf.missing = 0 AND (`+resCond+`)
			)`)
		}
	}

	switch watchFilter {
	case "watched":
		conds = append(conds, `COALESCE(ws.watched, 0) = 1`)
	case "unwatched":
		conds = append(conds, `COALESCE(ws.watched, 0) = 0`)
	case "locked":
		conds = append(conds, `COALESCE(ws.keep_forever, 0) = 1`)
	case "favorited":
		conds = append(conds, `COALESCE(ws.favorited, 0) = 1`)
	case "watchlist":
		conds = append(conds, `COALESCE(ws.in_watchlist, 0) = 1`)
	}

	whereClause := ""
	if len(conds) > 0 {
		whereClause = " WHERE " + strings.Join(conds, " AND ")
	}

	var total int
	if !q.SkipCount {
		countSQL := `SELECT COUNT(1) FROM media_items i` + joins + whereClause
		if err := s.readDB.QueryRow(countSQL, args...).Scan(&total); err != nil {
			return nil, 0, err
		}
		if total == 0 || offset >= total {
			return []model.MediaItem{}, total, nil
		}
	}

	sortKey := strings.ToLower(strings.TrimSpace(q.Sort))
	ctePrefix := ""
	selectJoins := joins
	useSeriesLatestAdded := false
	if sortKey == "size_desc" {
		// Single-pass aggregate CTE with explicit TEXT affinity so SQLite builds an automatic
		// index on sr(root_id) instead of falling back to an O(N^2) nested-loop scan.
		ctePrefix = `WITH item_size_rollups AS (
			SELECT CAST(COALESCE(NULLIF(mi.series_id, ''), mi.id) AS TEXT) AS root_id, COALESCE(SUM(mf.size), 0) AS total_bytes
			FROM media_files mf
			JOIN media_items mi ON mi.id = mf.item_id
			WHERE mf.missing = 0
			GROUP BY root_id
		) `
		selectJoins += ` LEFT JOIN item_size_rollups sr ON sr.root_id = i.id`
	} else if (sortKey == "" || sortKey == "added_desc") && (itemType == "" || itemType == "all" || itemType == "series") {
		useSeriesLatestAdded = true
		ctePrefix = `WITH ` + seriesLatestAddedCTESQL() + ` `
		selectJoins += ` LEFT JOIN series_latest_added sla ON sla.series_id = i.id AND i.item_type = 'series'`
	}

	orderBy := buildMediaSortSQL(sortKey, useSeriesLatestAdded)
	selectSQL := ctePrefix + `SELECT ` + mediaItemSelectCols + ` FROM media_items i` + selectJoins + whereClause + ` ORDER BY ` + orderBy + ` LIMIT ? OFFSET ?`
	queryArgs := append(append([]any(nil), args...), limit, offset)

	items, err := s.queryMediaItemsRaw(selectSQL, queryArgs...)
	if err != nil {
		return nil, 0, err
	}
	if !q.SkipEnrich {
		if err := s.enrichMediaItems(items, profileID); err != nil {
			return nil, 0, err
		}
	}
	if q.SkipCount {
		total = len(items)
	}
	return items, total, nil
}

func buildMediaKeywordFilter(keyword string) (string, []any) {
	keyword = strings.TrimSpace(keyword)
	if keyword == "" {
		return "", nil
	}
	tokens := strings.Fields(keyword)
	if len(tokens) == 0 {
		return "", nil
	}

	var ftsTokens []string
	var likeTokens []string
	for _, tok := range tokens {
		if utf8.RuneCountInString(tok) >= 3 {
			ftsTokens = append(ftsTokens, `"`+strings.ReplaceAll(tok, `"`, `""`)+`"`)
		} else {
			likeTokens = append(likeTokens, tok)
		}
	}

	var conds []string
	var args []any

	if len(ftsTokens) > 0 {
		ftsExpr := strings.Join(ftsTokens, " ")
		// Single-token lookups may also match exact TMDB/IMDB/Douban IDs or year.
		if len(tokens) == 1 {
			conds = append(conds, `(i.rowid IN (SELECT rowid FROM media_fts WHERE media_fts MATCH ?) OR i.tmdb_id = ? OR LOWER(i.imdb_id) = LOWER(?) OR i.douban_id = ? OR i.year = ?)`)
			args = append(args, ftsExpr, keyword, keyword, keyword, keyword)
		} else {
			conds = append(conds, `i.rowid IN (SELECT rowid FROM media_fts WHERE media_fts MATCH ?)`)
			args = append(args, ftsExpr)
		}
	}

	for _, tok := range likeTokens {
		pat := likePattern(tok)
		conds = append(conds, `(LOWER(i.title) LIKE ? ESCAPE '\' OR LOWER(i.original_title) LIKE ? ESCAPE '\' OR LOWER(i.genres_json) LIKE ? ESCAPE '\' OR LOWER(i.tags_json) LIKE ? ESCAPE '\' OR LOWER(i.cast_json) LIKE ? ESCAPE '\' OR LOWER(i.year) LIKE ? ESCAPE '\' OR LOWER(i.tmdb_id) LIKE ? ESCAPE '\' OR LOWER(i.douban_id) LIKE ? ESCAPE '\')`)
		args = append(args, pat, pat, pat, pat, pat, pat, pat, pat)
	}

	return strings.Join(conds, " AND "), args
}

func buildResolutionFilterSQL(res string) string {
	switch strings.ToLower(strings.TrimSpace(res)) {
	case "4k", "2160p", "uhd":
		return `(mf.width >= 3200 OR mf.height >= 1800 OR (mf.width = 0 AND mf.height = 0 AND (LOWER(mf.version_label) LIKE '%4k%' OR LOWER(mf.version_label) LIKE '%2160%')))`
	case "1080p", "fhd":
		return `((mf.width < 3200 AND mf.height < 1800) AND (mf.width >= 1600 OR mf.height >= 900)) OR (mf.width = 0 AND mf.height = 0 AND LOWER(mf.version_label) LIKE '%1080%')`
	case "720p", "hd":
		return `((mf.width < 1600 AND mf.height < 900) AND (mf.width >= 1000 OR mf.height >= 600)) OR (mf.width = 0 AND mf.height = 0 AND LOWER(mf.version_label) LIKE '%720%')`
	case "sd", "480p":
		return `((mf.width > 0 OR mf.height > 0) AND mf.width < 1000 AND mf.height < 600) OR (mf.width = 0 AND mf.height = 0 AND (LOWER(mf.version_label) LIKE '%480%' OR LOWER(mf.version_label) LIKE '%sd%'))`
	default:
		return ""
	}
}

const effectiveAddedAtExpr = `CASE WHEN i.item_type = 'series' AND sla.latest_ep_added_at IS NOT NULL AND sla.latest_ep_added_at > i.added_at THEN sla.latest_ep_added_at ELSE i.added_at END`

func seriesLatestAddedCTESQL() string {
	return `series_latest_added AS (
		SELECT e.series_id AS series_id, MAX(e.added_at) AS latest_ep_added_at
		FROM media_items e
		WHERE e.item_type = 'episode' AND e.series_id != '' AND ` + mediaLeafVisibleSQL("e") + `
		GROUP BY e.series_id
	)`
}

func buildMediaSortSQL(sortBy string, useSeriesLatestAdded bool) string {
	switch strings.ToLower(strings.TrimSpace(sortBy)) {
	case "rating_desc":
		return `i.rating DESC, i.added_at DESC, i.id ASC`
	case "year_desc":
		return `i.year DESC, i.added_at DESC, i.id ASC`
	case "title_asc":
		return `LOWER(CASE WHEN i.sort_title != '' THEN i.sort_title ELSE i.title END) ASC, i.id ASC`
	case "size_desc":
		return `COALESCE(sr.total_bytes, 0) DESC, i.added_at DESC, i.id ASC`
	default: // added_desc
		if useSeriesLatestAdded {
			return effectiveAddedAtExpr + ` DESC, CASE WHEN i.item_type = 'series' THEN 0 WHEN i.item_type = 'movie' THEN 1 ELSE 2 END ASC, i.id ASC`
		}
		return `i.added_at DESC, i.id ASC`
	}
}

// ListAllMediaItemsForCatalog maps built-in movies, series (with episode codes formatted as "S%02dE%02d"),
// and standalone videos (e.g. education courses) into []model.EmbyItem so organizer, subscribe,
// embyaudit, and index cards operate natively without an external Emby server.
func (s *Store) ListAllMediaItemsForCatalog() ([]model.EmbyItem, error) {
	rows, err := s.readDB.Query(`SELECT
		i.id, i.title, i.original_title, i.item_type, i.year, i.tmdb_id, i.imdb_id,
		i.dir_path, COALESCE(l.name, ''), i.tags_json, i.genres_json, i.status, i.updated_at,
		COALESCE((
			SELECT mf.path FROM media_files mf
			WHERE mf.item_id = i.id AND mf.missing = 0
			ORDER BY mf.width DESC, mf.height DESC, mf.size DESC, mf.path ASC
			LIMIT 1
		), '')
		FROM media_items i
		LEFT JOIN media_libraries l ON l.id = i.library_id
		WHERE i.item_type IN ('movie', 'series', 'video') AND `+mediaItemVisibleSQL("i")+`
		ORDER BY i.title ASC, i.id ASC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	items := make([]model.EmbyItem, 0)
	seriesIdx := make(map[string]int)
	for rows.Next() {
		var it model.EmbyItem
		var rawType, dirPath, primaryPath, tagsJSON, genresJSON string
		if err := rows.Scan(
			&it.ID, &it.Name, &it.OrigTitle, &rawType, &it.Year, &it.TMDBID, &it.IMDbID,
			&dirPath, &it.LibraryName, &tagsJSON, &genresJSON, &it.Status, &it.UpdatedAt, &primaryPath,
		); err != nil {
			return nil, err
		}
		switch rawType {
		case "movie":
			it.ItemType = "Movie"
			if primaryPath != "" {
				it.Path = primaryPath
			} else {
				it.Path = dirPath
			}
		case "series":
			it.ItemType = "Series"
			it.Path = dirPath
			seriesIdx[it.ID] = len(items)
		case "video":
			it.ItemType = "Video"
			if primaryPath != "" {
				it.Path = primaryPath
			} else {
				it.Path = dirPath
			}
		}
		_ = json.Unmarshal([]byte(tagsJSON), &it.Tags)
		_ = json.Unmarshal([]byte(genresJSON), &it.Genres)
		items = append(items, it)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	if len(seriesIdx) > 0 {
		epRows, err := s.readDB.Query(`SELECT e.series_id, e.season_number, e.episode_number
			FROM media_items e
			WHERE e.item_type = 'episode' AND e.series_id != ''
			  AND EXISTS (SELECT 1 FROM media_files mf WHERE mf.item_id = e.id AND mf.missing = 0)
			ORDER BY e.series_id ASC, e.season_number ASC, e.episode_number ASC`)
		if err != nil {
			return nil, err
		}
		defer epRows.Close()

		seenPerSeries := make(map[string]map[string]struct{}, len(seriesIdx))
		for epRows.Next() {
			var serID string
			var seasonNum, epNum int
			if err := epRows.Scan(&serID, &seasonNum, &epNum); err != nil {
				return nil, err
			}
			idx, ok := seriesIdx[serID]
			if !ok {
				continue
			}
			code := fmt.Sprintf("S%02dE%02d", seasonNum, epNum)
			seen := seenPerSeries[serID]
			if seen == nil {
				seen = make(map[string]struct{})
				seenPerSeries[serID] = seen
			}
			if _, dup := seen[code]; dup {
				continue
			}
			seen[code] = struct{}{}
			items[idx].Episodes = append(items[idx].Episodes, code)
		}
		if err := epRows.Err(); err != nil {
			return nil, err
		}
	}

	return items, nil
}

// ListLocalCatalogBasic returns lightweight top-level catalog rows without scanning episodes or decoding JSON.
func (s *Store) ListLocalCatalogBasic(itemType string) ([]LocalCatalogBasicItem, error) {
	itemType = strings.ToLower(strings.TrimSpace(itemType))
	var (
		q    string
		args []any
	)
	if itemType == "" || itemType == "all" {
		q = `SELECT i.id, i.title, i.original_title, i.year, i.tmdb_id, i.library_id
			FROM media_items i
			WHERE i.item_type IN ('movie', 'series') AND ` + mediaItemVisibleSQL("i") + `
			ORDER BY i.title ASC, i.id ASC`
	} else {
		q = `SELECT i.id, i.title, i.original_title, i.year, i.tmdb_id, i.library_id
			FROM media_items i
			WHERE i.item_type = ? AND ` + mediaItemVisibleSQL("i") + `
			ORDER BY i.title ASC, i.id ASC`
		args = append(args, itemType)
	}
	rows, err := s.readDB.Query(q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([]LocalCatalogBasicItem, 0)
	for rows.Next() {
		var it LocalCatalogBasicItem
		if err := rows.Scan(&it.ID, &it.Title, &it.OriginalTitle, &it.Year, &it.TMDBID, &it.LibraryID); err != nil {
			return nil, err
		}
		out = append(out, it)
	}
	return out, rows.Err()
}

// ListMediaEducationVideos returns standalone video/education items mapped to model.EmbyItem for native library audit.
func (s *Store) ListMediaEducationVideos() ([]model.EmbyItem, error) {
	rows, err := s.readDB.Query(`SELECT
		i.id, i.title, i.original_title, i.year, i.tmdb_id, i.imdb_id,
		i.dir_path, COALESCE(l.name, ''), i.tags_json, i.genres_json, i.status, i.updated_at,
		COALESCE((
			SELECT mf.path FROM media_files mf
			WHERE mf.item_id = i.id AND mf.missing = 0
			ORDER BY mf.width DESC, mf.height DESC, mf.size DESC, mf.path ASC
			LIMIT 1
		), '')
		FROM media_items i
		LEFT JOIN media_libraries l ON l.id = i.library_id
		WHERE i.item_type = 'video' AND `+mediaLeafVisibleSQL("i")+`
		ORDER BY i.title ASC, i.id ASC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	items := make([]model.EmbyItem, 0)
	for rows.Next() {
		var it model.EmbyItem
		var dirPath, primaryPath, tagsJSON, genresJSON string
		if err := rows.Scan(
			&it.ID, &it.Name, &it.OrigTitle, &it.Year, &it.TMDBID, &it.IMDbID,
			&dirPath, &it.LibraryName, &tagsJSON, &genresJSON, &it.Status, &it.UpdatedAt, &primaryPath,
		); err != nil {
			return nil, err
		}
		it.ItemType = "Video"
		if primaryPath != "" {
			it.Path = primaryPath
		} else {
			it.Path = dirPath
		}
		_ = json.Unmarshal([]byte(tagsJSON), &it.Tags)
		_ = json.Unmarshal([]byte(genresJSON), &it.Genres)
		items = append(items, it)
	}
	return items, rows.Err()
}

// GetMediaStats returns aggregate counts and storage totals across the VelaCinema library for profileID.
func (s *Store) GetMediaStats(profileID string) (model.MediaStats, error) {
	profileID = normalizeProfileID(profileID)
	var st model.MediaStats

	if err := s.readDB.QueryRow(`SELECT
		COALESCE(SUM(CASE WHEN i.item_type='movie' THEN 1 ELSE 0 END), 0),
		COALESCE(SUM(CASE WHEN i.item_type='series' THEN 1 ELSE 0 END), 0),
		COALESCE(SUM(CASE WHEN i.item_type='episode' THEN 1 ELSE 0 END), 0),
		COALESCE(SUM(CASE WHEN i.item_type='video' THEN 1 ELSE 0 END), 0),
		COALESCE(SUM(CASE WHEN i.item_type IN ('movie','series') AND i.tmdb_id='' AND i.imdb_id='' AND i.douban_id='' THEN 1 ELSE 0 END), 0)
		FROM media_items i
		WHERE ` + mediaItemVisibleSQL("i")).
		Scan(&st.MovieCount, &st.SeriesCount, &st.EpisodeCount, &st.VideoCount, &st.UnmatchedCount); err != nil {
		return st, err
	}

	if err := s.readDB.QueryRow(`SELECT COUNT(1), COALESCE(SUM(size), 0) FROM media_files WHERE missing=0`).
		Scan(&st.FileCount, &st.TotalBytes); err != nil {
		return st, err
	}

	if err := s.readDB.QueryRow(`SELECT
		COALESCE(SUM(CASE WHEN ws.watched=1 THEN 1 ELSE 0 END), 0),
		COALESCE(SUM(CASE WHEN ws.keep_forever=1 THEN 1 ELSE 0 END), 0)
		FROM media_watch_state ws
		JOIN media_items mi ON mi.id = ws.item_id
		WHERE ws.profile_id=? AND `+mediaItemVisibleSQL("mi"), profileID).
		Scan(&st.WatchedCount, &st.LockedCount); err != nil {
		return st, err
	}

	var lastScanned sql.NullTime
	err := s.readDB.QueryRow(`SELECT last_scanned_at FROM media_libraries WHERE last_scanned_at IS NOT NULL ORDER BY last_scanned_at DESC LIMIT 1`).
		Scan(&lastScanned)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return st, err
	}
	if err == nil {
		st.LastScannedAt = timePtrFromNull(lastScanned)
	}
	return st, nil
}

func (s *Store) queryMediaItemsRaw(q string, args ...any) ([]model.MediaItem, error) {
	rows, err := s.readDB.Query(q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	items := make([]model.MediaItem, 0)
	for rows.Next() {
		it, err := scanMediaItem(rows)
		if err != nil {
			return nil, err
		}
		items = append(items, it)
	}
	return items, rows.Err()
}

func scanMediaItem(sc rowScanner) (model.MediaItem, error) {
	var it model.MediaItem
	var genresJSON, tagsJSON, castJSON string
	err := sc.Scan(
		&it.ID, &it.LibraryID, &it.ParentID, &it.SeriesID, &it.ItemType,
		&it.Title, &it.OriginalTitle, &it.SortTitle, &it.Year, &it.ReleaseDate,
		&it.SeasonNumber, &it.EpisodeNumber, &it.TMDBID, &it.IMDBID, &it.DoubanID,
		&it.Overview, &it.Tagline, &it.Rating, &genresJSON, &tagsJSON, &castJSON,
		&it.Status, &it.PosterPath, &it.BackdropPath, &it.LogoPath, &it.StillPath,
		&it.DirPath, &it.CollectionTMDBID, &it.CollectionName, &it.AddedAt, &it.UpdatedAt,
	)
	if err != nil {
		return it, err
	}
	unmarshalMediaItemJSON(&it, genresJSON, tagsJSON, castJSON)
	return it, nil
}

func unmarshalMediaItemJSON(it *model.MediaItem, genresJSON, tagsJSON, castJSON string) {
	_ = json.Unmarshal([]byte(genresJSON), &it.Genres)
	_ = json.Unmarshal([]byte(tagsJSON), &it.Tags)
	_ = json.Unmarshal([]byte(castJSON), &it.Cast)
}

// enrichMediaItems batch-populates LibraryName, SeriesTitle, primary file metrics, series/season counts,
// and profile WatchState without N+1 queries.
func (s *Store) enrichMediaItems(items []model.MediaItem, profileID string) error {
	if len(items) == 0 {
		return nil
	}
	profileID = normalizeProfileID(profileID)

	var (
		allIDs    = make([]string, 0, len(items))
		libIDSet  = make(map[string]struct{})
		serRefSet = make(map[string]struct{})
		directIDs = make([]string, 0, len(items))
		seriesIDs = make([]string, 0)
		seasonIDs = make([]string, 0)
	)
	for i := range items {
		it := &items[i]
		allIDs = append(allIDs, it.ID)
		if it.LibraryID != "" {
			libIDSet[it.LibraryID] = struct{}{}
		}
		if it.SeriesID != "" {
			serRefSet[it.SeriesID] = struct{}{}
		}
		switch it.ItemType {
		case "series":
			seriesIDs = append(seriesIDs, it.ID)
		case "season":
			seasonIDs = append(seasonIDs, it.ID)
		default:
			directIDs = append(directIDs, it.ID)
		}
	}

	// 1. Library names.
	libNames := make(map[string]string, len(libIDSet))
	if len(libIDSet) > 0 {
		libIDs := mapKeys(libIDSet)
		for start := 0; start < len(libIDs); start += mediaInClauseChunkSize {
			chunk := libIDs[start:min(len(libIDs), start+mediaInClauseChunkSize)]
			rows, err := s.readDB.Query(`SELECT id, name FROM media_libraries WHERE id IN (`+placeholders(len(chunk))+`)`, stringSliceToAny(chunk)...)
			if err != nil {
				return err
			}
			for rows.Next() {
				var id, name string
				if err := rows.Scan(&id, &name); err != nil {
					_ = rows.Close()
					return err
				}
				libNames[id] = name
			}
			if err := rows.Err(); err != nil {
				_ = rows.Close()
				return err
			}
			_ = rows.Close()
		}
	}

	// 2. Series titles for child items (seasons/episodes).
	serTitles := make(map[string]string, len(serRefSet))
	if len(serRefSet) > 0 {
		serRefs := mapKeys(serRefSet)
		for start := 0; start < len(serRefs); start += mediaInClauseChunkSize {
			chunk := serRefs[start:min(len(serRefs), start+mediaInClauseChunkSize)]
			rows, err := s.readDB.Query(`SELECT id, title FROM media_items WHERE id IN (`+placeholders(len(chunk))+`)`, stringSliceToAny(chunk)...)
			if err != nil {
				return err
			}
			for rows.Next() {
				var id, title string
				if err := rows.Scan(&id, &title); err != nil {
					_ = rows.Close()
					return err
				}
				serTitles[id] = title
			}
			if err := rows.Err(); err != nil {
				_ = rows.Close()
				return err
			}
			_ = rows.Close()
		}
	}

	// 3. Watch states for profileID.
	watchStates := make(map[string]model.MediaWatchState, len(allIDs))
	for start := 0; start < len(allIDs); start += mediaInClauseChunkSize {
		chunk := allIDs[start:min(len(allIDs), start+mediaInClauseChunkSize)]
		args := make([]any, 0, len(chunk)+1)
		args = append(args, profileID)
		for _, id := range chunk {
			args = append(args, id)
		}
		rows, err := s.readDB.Query(`SELECT profile_id, item_id, file_id, position_ms, duration_ms,
			watched, play_count, in_watchlist, favorited, keep_forever, last_watched_at, updated_at
			FROM media_watch_state
			WHERE profile_id=? AND item_id IN (`+placeholders(len(chunk))+`)`, args...)
		if err != nil {
			return err
		}
		for rows.Next() {
			ws, err := scanMediaWatchState(rows)
			if err != nil {
				_ = rows.Close()
				return err
			}
			watchStates[ws.ItemID] = ws
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return err
		}
		_ = rows.Close()
	}

	// 4. Primary file + total bytes + version count for direct-file items (movie, episode, video).
	type fileSummary struct {
		versionCount int
		totalBytes   int64
		runtimeMS    int64
		resolution   string
		hdrType      string
	}
	directSummaries := make(map[string]fileSummary, len(directIDs))
	for start := 0; start < len(directIDs); start += mediaInClauseChunkSize {
		chunk := directIDs[start:min(len(directIDs), start+mediaInClauseChunkSize)]
		rows, err := s.readDB.Query(`SELECT item_id, size, width, height, hdr_type, duration_ms, version_label
			FROM media_files
			WHERE missing=0 AND item_id IN (`+placeholders(len(chunk))+`)
			ORDER BY item_id ASC, width DESC, height DESC, size DESC, path ASC`, stringSliceToAny(chunk)...)
		if err != nil {
			return err
		}
		for rows.Next() {
			var itemID, hdr, verLabel string
			var size, durMS int64
			var w, h int
			if err := rows.Scan(&itemID, &size, &w, &h, &hdr, &durMS, &verLabel); err != nil {
				_ = rows.Close()
				return err
			}
			sum := directSummaries[itemID]
			if sum.versionCount == 0 {
				sum.runtimeMS = durMS
				sum.resolution = resolutionFromFile(w, h, verLabel)
				sum.hdrType = hdr
			}
			sum.versionCount++
			sum.totalBytes += size
			directSummaries[itemID] = sum
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return err
		}
		_ = rows.Close()
	}

	// 5. Series episode/season counts & file rollups.
	type containerSummary struct {
		episodeCount  int
		seasonCount   int
		totalBytes    int64
		runtimeMS     int64
		resolution    string
		hdrType       string
		latestAddedAt time.Time
	}
	seriesSummaries := make(map[string]containerSummary, len(seriesIDs))
	if len(seriesIDs) > 0 {
		for start := 0; start < len(seriesIDs); start += mediaInClauseChunkSize {
			chunk := seriesIDs[start:min(len(seriesIDs), start+mediaInClauseChunkSize)]
			ph := placeholders(len(chunk))
			args := stringSliceToAny(chunk)

			rows, err := s.readDB.Query(`SELECT i.series_id, COUNT(1), COUNT(DISTINCT CASE WHEN i.season_number > 0 THEN i.season_number END), MAX(i.added_at)
				FROM media_items i
				WHERE i.item_type='episode' AND i.series_id IN (`+ph+`) AND `+mediaLeafVisibleSQL("i")+`
				GROUP BY i.series_id`, args...)
			if err != nil {
				return err
			}
			for rows.Next() {
				var serID string
				var epCnt, seaCnt int
				var latestRaw any
				if err := rows.Scan(&serID, &epCnt, &seaCnt, &latestRaw); err != nil {
					_ = rows.Close()
					return err
				}
				cs := seriesSummaries[serID]
				cs.episodeCount = epCnt
				cs.seasonCount = seaCnt
				if lt, ok := parseSQLiteTime(latestRaw); ok {
					cs.latestAddedAt = lt.UTC()
				}
				seriesSummaries[serID] = cs
			}
			if err := rows.Err(); err != nil {
				_ = rows.Close()
				return err
			}
			_ = rows.Close()

			// Explicit season rows override distinct episode season count when present.
			sRows, err := s.readDB.Query(`SELECT i.parent_id, COUNT(1) FROM media_items i
				WHERE i.item_type='season' AND i.parent_id IN (`+ph+`) AND `+mediaItemVisibleSQL("i")+`
				GROUP BY i.parent_id`, args...)
			if err != nil {
				return err
			}
			for sRows.Next() {
				var serID string
				var cnt int
				if err := sRows.Scan(&serID, &cnt); err != nil {
					_ = sRows.Close()
					return err
				}
				cs := seriesSummaries[serID]
				if cnt > 0 {
					cs.seasonCount = cnt
				}
				seriesSummaries[serID] = cs
			}
			if err := sRows.Err(); err != nil {
				_ = sRows.Close()
				return err
			}
			_ = sRows.Close()

			// Aggregate bytes & highest-quality episode file per series.
			fRows, err := s.readDB.Query(`SELECT ep.series_id, mf.size, mf.width, mf.height, mf.hdr_type, mf.duration_ms, mf.version_label
				FROM media_items ep
				CROSS JOIN media_files mf ON mf.item_id = ep.id AND mf.missing=0
				WHERE ep.item_type='episode' AND ep.series_id IN (`+ph+`)
				ORDER BY ep.series_id ASC, mf.width DESC, mf.height DESC, mf.size DESC`, args...)
			if err != nil {
				return err
			}
			seenPrimary := make(map[string]bool, len(chunk))
			for fRows.Next() {
				var serID, hdr, verLabel string
				var size, durMS int64
				var w, h int
				if err := fRows.Scan(&serID, &size, &w, &h, &hdr, &durMS, &verLabel); err != nil {
					_ = fRows.Close()
					return err
				}
				cs := seriesSummaries[serID]
				if !seenPrimary[serID] {
					seenPrimary[serID] = true
					cs.resolution = resolutionFromFile(w, h, verLabel)
					cs.hdrType = hdr
					cs.runtimeMS = durMS
				}
				cs.totalBytes += size
				seriesSummaries[serID] = cs
			}
			if err := fRows.Err(); err != nil {
				_ = fRows.Close()
				return err
			}
			_ = fRows.Close()
		}
	}

	// 6. Season episode counts & file rollups.
	seasonSummaries := make(map[string]containerSummary, len(seasonIDs))
	if len(seasonIDs) > 0 {
		for start := 0; start < len(seasonIDs); start += mediaInClauseChunkSize {
			chunk := seasonIDs[start:min(len(seasonIDs), start+mediaInClauseChunkSize)]
			ph := placeholders(len(chunk))
			args := stringSliceToAny(chunk)

			rows, err := s.readDB.Query(`SELECT i.parent_id, COUNT(1) FROM media_items i
				WHERE i.item_type='episode' AND i.parent_id IN (`+ph+`) AND `+mediaLeafVisibleSQL("i")+`
				GROUP BY i.parent_id`, args...)
			if err != nil {
				return err
			}
			for rows.Next() {
				var seasonID string
				var epCnt int
				if err := rows.Scan(&seasonID, &epCnt); err != nil {
					_ = rows.Close()
					return err
				}
				cs := seasonSummaries[seasonID]
				cs.episodeCount = epCnt
				seasonSummaries[seasonID] = cs
			}
			if err := rows.Err(); err != nil {
				_ = rows.Close()
				return err
			}
			_ = rows.Close()

			fRows, err := s.readDB.Query(`SELECT ep.parent_id, mf.size, mf.width, mf.height, mf.hdr_type, mf.duration_ms, mf.version_label
				FROM media_files mf
				JOIN media_items ep ON ep.id = mf.item_id
				WHERE mf.missing=0 AND ep.parent_id IN (`+ph+`)
				ORDER BY ep.parent_id ASC, mf.width DESC, mf.height DESC, mf.size DESC`, args...)
			if err != nil {
				return err
			}
			seenPrimary := make(map[string]bool, len(chunk))
			for fRows.Next() {
				var seasonID, hdr, verLabel string
				var size, durMS int64
				var w, h int
				if err := fRows.Scan(&seasonID, &size, &w, &h, &hdr, &durMS, &verLabel); err != nil {
					_ = fRows.Close()
					return err
				}
				cs := seasonSummaries[seasonID]
				if !seenPrimary[seasonID] {
					seenPrimary[seasonID] = true
					cs.resolution = resolutionFromFile(w, h, verLabel)
					cs.hdrType = hdr
					cs.runtimeMS = durMS
				}
				cs.totalBytes += size
				seasonSummaries[seasonID] = cs
			}
			if err := fRows.Err(); err != nil {
				_ = fRows.Close()
				return err
			}
			_ = fRows.Close()
		}
	}

	// Apply enrichments back onto items slice.
	for i := range items {
		it := &items[i]
		if name, ok := libNames[it.LibraryID]; ok {
			it.LibraryName = name
		}
		if stitle, ok := serTitles[it.SeriesID]; ok {
			it.SeriesTitle = stitle
		}
		if ws, ok := watchStates[it.ID]; ok {
			wsCopy := ws
			it.WatchState = &wsCopy
		}
		switch it.ItemType {
		case "series":
			if cs, ok := seriesSummaries[it.ID]; ok {
				it.EpisodeCount = cs.episodeCount
				it.SeasonCount = cs.seasonCount
				it.TotalBytes = cs.totalBytes
				it.RuntimeMS = cs.runtimeMS
				it.Resolution = cs.resolution
				it.HDRType = cs.hdrType
				if cs.latestAddedAt.After(it.AddedAt) {
					it.AddedAt = cs.latestAddedAt
				}
			}
		case "season":
			if cs, ok := seasonSummaries[it.ID]; ok {
				it.EpisodeCount = cs.episodeCount
				it.TotalBytes = cs.totalBytes
				it.RuntimeMS = cs.runtimeMS
				it.Resolution = cs.resolution
				it.HDRType = cs.hdrType
			}
		default:
			if fs, ok := directSummaries[it.ID]; ok {
				it.VersionCount = fs.versionCount
				it.TotalBytes = fs.totalBytes
				it.RuntimeMS = fs.runtimeMS
				it.Resolution = fs.resolution
				it.HDRType = fs.hdrType
			}
		}
	}
	return nil
}

// ---------- Files, Subtitles, Markers ----------

const mediaFileSelectCols = `mf.id, mf.item_id, mf.path, mf.size, mf.mtime, mf.dev, mf.ino,
	mf.version_label, mf.edition, mf.container, mf.video_codec,
	mf.width, mf.height, mf.hdr_type, mf.audio_codec, mf.audio_channels,
	mf.duration_ms, mf.bitrate, mf.streams_json, mf.chapters_json,
	mf.probe_source, mf.probed_at, mf.missing, mf.updated_at`

const upsertMediaFileSQL = `INSERT INTO media_files (
	id, item_id, path, size, mtime, dev, ino,
	version_label, edition, container, video_codec,
	width, height, hdr_type, audio_codec, audio_channels,
	duration_ms, bitrate, streams_json, chapters_json,
	probe_source, probed_at, missing, updated_at
) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
ON CONFLICT(id) DO UPDATE SET
	item_id=excluded.item_id,
	path=excluded.path,
	size=excluded.size,
	mtime=excluded.mtime,
	dev=excluded.dev,
	ino=excluded.ino,
	version_label=excluded.version_label,
	edition=excluded.edition,
	container=excluded.container,
	video_codec=excluded.video_codec,
	width=excluded.width,
	height=excluded.height,
	hdr_type=excluded.hdr_type,
	audio_codec=excluded.audio_codec,
	audio_channels=excluded.audio_channels,
	duration_ms=excluded.duration_ms,
	bitrate=excluded.bitrate,
	streams_json=excluded.streams_json,
	chapters_json=excluded.chapters_json,
	probe_source=excluded.probe_source,
	probed_at=COALESCE(excluded.probed_at, media_files.probed_at),
	missing=excluded.missing,
	updated_at=excluded.updated_at`

// UpsertMediaFile inserts or updates a single media file row.
func (s *Store) UpsertMediaFile(f *model.MediaFile) error {
	if f == nil || strings.TrimSpace(f.ID) == "" || strings.TrimSpace(f.ItemID) == "" || strings.TrimSpace(f.Path) == "" {
		return errors.New("media file id, item_id, and path are required")
	}
	f.ID = strings.TrimSpace(f.ID)
	f.ItemID = strings.TrimSpace(f.ItemID)
	f.UpdatedAt = time.Now().UTC()

	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.Exec(`DELETE FROM media_subtitles WHERE file_id IN (SELECT id FROM media_files WHERE path=? AND id!=?)`, f.Path, f.ID); err != nil {
		return err
	}
	if _, err := tx.Exec(`DELETE FROM media_files WHERE path=? AND id!=?`, f.Path, f.ID); err != nil {
		return err
	}
	if _, err := tx.Exec(upsertMediaFileSQL,
		f.ID, f.ItemID, f.Path, f.Size, f.Mtime, int64(f.Dev), int64(f.Ino),
		f.VersionLabel, f.Edition, f.Container, f.VideoCodec,
		f.Width, f.Height, f.HDRType, f.AudioCodec, f.AudioChannels,
		f.DurationMS, f.Bitrate, marshalJSONArray(f.Streams), marshalJSONArray(f.Chapters),
		f.ProbeSource, nullTimePtrUTC(f.ProbedAt), boolToInt(f.Missing), f.UpdatedAt,
	); err != nil {
		return err
	}
	return s.commitMediaTx(tx)
}

// UpsertMediaFilesBatch upserts multiple media files in a single transaction with prepared statements.
func (s *Store) UpsertMediaFilesBatch(files []model.MediaFile) error {
	if len(files) == 0 {
		return nil
	}
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	dedupSubStmt, err := tx.Prepare(`DELETE FROM media_subtitles WHERE file_id IN (SELECT id FROM media_files WHERE path=? AND id!=?)`)
	if err != nil {
		return err
	}
	defer dedupSubStmt.Close()

	dedupStmt, err := tx.Prepare(`DELETE FROM media_files WHERE path=? AND id!=?`)
	if err != nil {
		return err
	}
	defer dedupStmt.Close()

	upsertStmt, err := tx.Prepare(upsertMediaFileSQL)
	if err != nil {
		return err
	}
	defer upsertStmt.Close()

	now := time.Now().UTC()
	for i := range files {
		f := &files[i]
		f.ID = strings.TrimSpace(f.ID)
		f.ItemID = strings.TrimSpace(f.ItemID)
		if f.ID == "" || f.ItemID == "" || strings.TrimSpace(f.Path) == "" {
			return errors.New("media file id, item_id, and path are required")
		}
		f.UpdatedAt = now
		if _, err := dedupSubStmt.Exec(f.Path, f.ID); err != nil {
			return err
		}
		if _, err := dedupStmt.Exec(f.Path, f.ID); err != nil {
			return err
		}
		if _, err := upsertStmt.Exec(
			f.ID, f.ItemID, f.Path, f.Size, f.Mtime, int64(f.Dev), int64(f.Ino),
			f.VersionLabel, f.Edition, f.Container, f.VideoCodec,
			f.Width, f.Height, f.HDRType, f.AudioCodec, f.AudioChannels,
			f.DurationMS, f.Bitrate, marshalJSONArray(f.Streams), marshalJSONArray(f.Chapters),
			f.ProbeSource, nullTimePtrUTC(f.ProbedAt), boolToInt(f.Missing), f.UpdatedAt,
		); err != nil {
			return err
		}
	}
	return s.commitMediaTx(tx)
}

// GetMediaFile fetches a media file by ID. Returns sql.ErrNoRows if not found.
func (s *Store) GetMediaFile(fileID string) (*model.MediaFile, error) {
	fileID = strings.TrimSpace(fileID)
	if fileID == "" {
		return nil, sql.ErrNoRows
	}
	row := s.readDB.QueryRow(`SELECT `+mediaFileSelectCols+` FROM media_files mf WHERE mf.id=?`, fileID)
	f, err := scanMediaFile(row)
	if err != nil {
		return nil, err
	}
	return &f, nil
}

// GetMediaFileByPath fetches a media file by exact file path. Returns sql.ErrNoRows if not found.
func (s *Store) GetMediaFileByPath(path string) (*model.MediaFile, error) {
	if strings.TrimSpace(path) == "" {
		return nil, sql.ErrNoRows
	}
	row := s.readDB.QueryRow(`SELECT `+mediaFileSelectCols+` FROM media_files mf WHERE mf.path=?`, path)
	f, err := scanMediaFile(row)
	if err != nil {
		return nil, err
	}
	return &f, nil
}

// ListMediaFilesByItem returns all non-missing files for an item ordered from highest quality/size first.
func (s *Store) ListMediaFilesByItem(itemID string) ([]model.MediaFile, error) {
	return s.queryMediaFiles(`SELECT `+mediaFileSelectCols+` FROM media_files mf
		WHERE mf.item_id=? AND mf.missing=0
		ORDER BY mf.width DESC, mf.height DESC, mf.size DESC, mf.path ASC`, strings.TrimSpace(itemID))
}

// ListMediaFilesCascade returns all media_files (including missing rows) belonging to itemID
// and any descendant seasons or episodes.
func (s *Store) ListMediaFilesCascade(itemID string) ([]model.MediaFile, error) {
	itemID = strings.TrimSpace(itemID)
	if itemID == "" {
		return nil, nil
	}
	return s.queryMediaFiles(`SELECT `+mediaFileSelectCols+` FROM media_files mf
		WHERE mf.item_id IN (
			SELECT id FROM media_items WHERE id=?
			UNION SELECT id FROM media_items WHERE parent_id=?
			UNION SELECT id FROM media_items WHERE series_id=? AND item_type IN ('season', 'episode')
		)
		ORDER BY mf.path ASC`, itemID, itemID, itemID)
}

// ListMediaItemDescendantDirs returns non-empty dir_path values for itemID and all its descendants.
func (s *Store) ListMediaItemDescendantDirs(itemID string) ([]string, error) {
	itemID = strings.TrimSpace(itemID)
	if itemID == "" {
		return nil, nil
	}
	rows, err := s.readDB.Query(`SELECT DISTINCT dir_path FROM media_items
		WHERE dir_path != '' AND id IN (
			SELECT id FROM media_items WHERE id=?
			UNION SELECT id FROM media_items WHERE parent_id=?
			UNION SELECT id FROM media_items WHERE series_id=? AND item_type IN ('season', 'episode')
		)`, itemID, itemID, itemID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var dirs []string
	for rows.Next() {
		var d string
		if err := rows.Scan(&d); err != nil {
			return nil, err
		}
		if trimmed := strings.TrimSpace(d); trimmed != "" {
			dirs = append(dirs, trimmed)
		}
	}
	return dirs, rows.Err()
}

// ListMediaFilesByLibrary returns all files belonging to items in libraryID.
func (s *Store) ListMediaFilesByLibrary(libraryID string) ([]model.MediaFile, error) {
	return s.queryMediaFiles(`SELECT `+mediaFileSelectCols+` FROM media_files mf
		JOIN media_items mi ON mi.id = mf.item_id
		WHERE mi.library_id=?
		ORDER BY mf.path ASC`, strings.TrimSpace(libraryID))
}

// ListMediaFileScanIndex returns lightweight scan metadata for all files in libraryID
// without decoding streams_json or chapters_json.
func (s *Store) ListMediaFileScanIndex(libraryID string) ([]MediaFileScanEntry, error) {
	rows, err := s.readDB.Query(`SELECT mf.id, mf.item_id, mf.path, mf.size, mf.mtime, mf.missing, mf.probed_at, mf.updated_at
		FROM media_files mf
		JOIN media_items mi ON mi.id = mf.item_id
		WHERE mi.library_id=?
		ORDER BY mf.path ASC`, strings.TrimSpace(libraryID))
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([]MediaFileScanEntry, 0)
	for rows.Next() {
		var e MediaFileScanEntry
		var missing int
		var probedAt sql.NullTime
		var updatedAtRaw any
		if err := rows.Scan(&e.ID, &e.ItemID, &e.Path, &e.Size, &e.Mtime, &missing, &probedAt, &updatedAtRaw); err != nil {
			return nil, err
		}
		e.Missing = missing == 1
		e.ProbedAt = timePtrFromNull(probedAt)
		if t, ok := parseSQLiteTime(updatedAtRaw); ok {
			e.UpdatedAt = t.UTC()
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

func (s *Store) queryMediaFiles(q string, args ...any) ([]model.MediaFile, error) {
	rows, err := s.readDB.Query(q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([]model.MediaFile, 0)
	for rows.Next() {
		f, err := scanMediaFile(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, f)
	}
	return out, rows.Err()
}

func scanMediaFile(sc rowScanner) (model.MediaFile, error) {
	var f model.MediaFile
	var dev, ino int64
	var streamsJSON, chaptersJSON string
	var probedAt sql.NullTime
	var missing int
	err := sc.Scan(
		&f.ID, &f.ItemID, &f.Path, &f.Size, &f.Mtime, &dev, &ino,
		&f.VersionLabel, &f.Edition, &f.Container, &f.VideoCodec,
		&f.Width, &f.Height, &f.HDRType, &f.AudioCodec, &f.AudioChannels,
		&f.DurationMS, &f.Bitrate, &streamsJSON, &chaptersJSON,
		&f.ProbeSource, &probedAt, &missing, &f.UpdatedAt,
	)
	if err != nil {
		return f, err
	}
	f.Dev = uint64(dev)
	f.Ino = uint64(ino)
	f.Missing = missing == 1
	f.ProbedAt = timePtrFromNull(probedAt)
	_ = json.Unmarshal([]byte(streamsJSON), &f.Streams)
	_ = json.Unmarshal([]byte(chaptersJSON), &f.Chapters)
	return f, nil
}

// MarkMissingMediaFiles immediately prunes files in libraryID not present in activePaths,
// restores any previously missing active files, and removes empty orphan items/seasons/series.
// Retained for backward compatibility; prefer MarkMissingMediaFilesWithGrace for scans.
func (s *Store) MarkMissingMediaFiles(libraryID string, activePaths map[string]struct{}) (int, error) {
	marked, pruned, err := s.MarkMissingMediaFilesWithGrace(libraryID, activePaths, time.Time{}, 0)
	if err != nil {
		return 0, err
	}
	return marked + pruned, nil
}

// MarkMissingMediaFilesWithGrace reconciles indexed files in libraryID against activePaths:
//   - Restores missing=0 for any previously missing file present in activePaths.
//   - Skips any active file whose updated_at >= scanStartedAt (protects concurrently organized files).
//   - Marks newly absent active files missing=1 (preserving items & watch state during graceWindow).
//   - Hard-deletes files (and prunes now-empty orphan items) when graceWindow <= 0 or when an already-missing
//     file has updated_at <= now.Add(-graceWindow), without redundant UPDATE+DELETE writes.
func (s *Store) MarkMissingMediaFilesWithGrace(libraryID string, activePaths map[string]struct{}, scanStartedAt time.Time, graceWindow time.Duration) (marked int, pruned int, err error) {
	libraryID = strings.TrimSpace(libraryID)
	if libraryID == "" {
		return 0, 0, nil
	}
	tx, err := s.db.Begin()
	if err != nil {
		return 0, 0, err
	}
	defer func() { _ = tx.Rollback() }()

	rows, err := tx.Query(`SELECT mf.id, mf.item_id, mf.path, mf.missing, mf.updated_at
		FROM media_files mf
		JOIN media_items mi ON mi.id = mf.item_id
		WHERE mi.library_id=?`, libraryID)
	if err != nil {
		return 0, 0, err
	}

	now := time.Now().UTC()
	checkScanStart := !scanStartedAt.IsZero()
	scanStartUTC := scanStartedAt.UTC()
	cutoff := now.Add(-graceWindow)

	var restoreFileIDs []string
	var markFileIDs []string
	var pruneFileIDs []string
	prunedItemIDs := make(map[string]struct{})

	for rows.Next() {
		var fid, itemID, path string
		var missingInt int
		var updatedAtRaw any
		if err := rows.Scan(&fid, &itemID, &path, &missingInt, &updatedAtRaw); err != nil {
			_ = rows.Close()
			return 0, 0, err
		}
		isMissing := missingInt == 1
		updatedAt, _ := parseSQLiteTime(updatedAtRaw)
		updatedAtUTC := updatedAt.UTC()

		if _, ok := activePaths[path]; ok {
			if isMissing {
				restoreFileIDs = append(restoreFileIDs, fid)
			}
			continue
		}

		// File is absent from activePaths.
		if !isMissing {
			// Skip files indexed/updated concurrently on or after scanStartedAt.
			if checkScanStart && !updatedAt.IsZero() && !updatedAtUTC.Before(scanStartUTC) {
				continue
			}
			if graceWindow <= 0 {
				pruneFileIDs = append(pruneFileIDs, fid)
				prunedItemIDs[itemID] = struct{}{}
			} else {
				markFileIDs = append(markFileIDs, fid)
			}
			continue
		}

		// Already marked missing=1 from a prior scan: prune once graceWindow has elapsed
		// without rewriting updated_at while still inside the grace period.
		if graceWindow <= 0 || updatedAt.IsZero() || !updatedAtUTC.After(cutoff) {
			pruneFileIDs = append(pruneFileIDs, fid)
			prunedItemIDs[itemID] = struct{}{}
		}
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return 0, 0, err
	}
	if err := rows.Close(); err != nil {
		return 0, 0, err
	}

	if len(restoreFileIDs) > 0 {
		for start := 0; start < len(restoreFileIDs); start += mediaInClauseChunkSize {
			chunk := restoreFileIDs[start:min(len(restoreFileIDs), start+mediaInClauseChunkSize)]
			args := make([]any, 0, len(chunk)+1)
			args = append(args, now)
			for _, id := range chunk {
				args = append(args, id)
			}
			if _, err := tx.Exec(`UPDATE media_files SET missing=0, updated_at=? WHERE id IN (`+placeholders(len(chunk))+`)`, args...); err != nil {
				return 0, 0, err
			}
		}
	}

	if len(markFileIDs) > 0 {
		for start := 0; start < len(markFileIDs); start += mediaInClauseChunkSize {
			chunk := markFileIDs[start:min(len(markFileIDs), start+mediaInClauseChunkSize)]
			args := make([]any, 0, len(chunk)+1)
			args = append(args, now)
			for _, id := range chunk {
				args = append(args, id)
			}
			if _, err := tx.Exec(`UPDATE media_files SET missing=1, updated_at=? WHERE id IN (`+placeholders(len(chunk))+`)`, args...); err != nil {
				return 0, 0, err
			}
		}
	}

	if len(pruneFileIDs) > 0 {
		for start := 0; start < len(pruneFileIDs); start += mediaInClauseChunkSize {
			chunk := pruneFileIDs[start:min(len(pruneFileIDs), start+mediaInClauseChunkSize)]
			ph := placeholders(len(chunk))
			args := stringSliceToAny(chunk)
			if _, err := tx.Exec(`DELETE FROM media_subtitles WHERE file_id IN (`+ph+`)`, args...); err != nil {
				return 0, 0, err
			}
			if _, err := tx.Exec(`DELETE FROM media_files WHERE id IN (`+ph+`)`, args...); err != nil {
				return 0, 0, err
			}
		}
	}

	// Clean empty orphan leaf items (movie, episode, video) with NO remaining file rows
	// (files in grace period remain in media_files with missing=1, preserving item metadata & watch state).
	if err := pruneOrphanMediaItemsInLibraryTx(tx, libraryID, scanStartUTC, prunedItemIDs); err != nil {
		return 0, 0, err
	}

	if err := s.commitMediaTx(tx); err != nil {
		return 0, 0, err
	}
	return len(markFileIDs), len(pruneFileIDs), nil
}

// MarkMediaFileMissingByID soft-marks a single active (missing=0) media file as missing=1
// when live playback or detail inspection observes that the file no longer exists on disk.
// Returns true if the row transitioned from active to missing.
func (s *Store) MarkMediaFileMissingByID(fileID string) (bool, error) {
	fileID = strings.TrimSpace(fileID)
	if fileID == "" {
		return false, nil
	}
	res, err := s.db.Exec(`UPDATE media_files SET missing=1, updated_at=? WHERE id=? AND missing=0`, time.Now().UTC(), fileID)
	if err != nil {
		return false, err
	}
	n, _ := res.RowsAffected()
	if n > 0 {
		s.bumpMediaWriteGen()
	}
	return n > 0, nil
}

// ReconcileLibraryMediaFiles atomically applies targeted disk-existence reconciliation results for libraryID:
//   - Restores missing=0 for restoreIDs (previously missing files that reappeared on disk).
//   - Soft-marks missing=1 (or hard-deletes when graceWindow <= 0) for newlyMissingIDs whose updated_at
//     precedes checkStartedAt so concurrently organized files are never clobbered.
//   - Hard-deletes expiredPruneIDs (already missing=1 files past graceWindow) and cascades orphan cleanup.
func (s *Store) ReconcileLibraryMediaFiles(
	libraryID string,
	newlyMissingIDs, restoreIDs, expiredPruneIDs []string,
	checkStartedAt time.Time,
	graceWindow time.Duration,
) (marked int, restored int, pruned int, err error) {
	libraryID = strings.TrimSpace(libraryID)
	if libraryID == "" || (len(newlyMissingIDs) == 0 && len(restoreIDs) == 0 && len(expiredPruneIDs) == 0) {
		return 0, 0, 0, nil
	}

	tx, err := s.db.Begin()
	if err != nil {
		return 0, 0, 0, err
	}
	defer func() { _ = tx.Rollback() }()

	now := time.Now().UTC()
	checkStartUTC := checkStartedAt.UTC()
	checkStart := !checkStartedAt.IsZero()
	cutoff := now.Add(-graceWindow)

	// 1. Restore files that reappeared on disk.
	if len(restoreIDs) > 0 {
		for start := 0; start < len(restoreIDs); start += mediaInClauseChunkSize {
			chunk := restoreIDs[start:min(len(restoreIDs), start+mediaInClauseChunkSize)]
			args := make([]any, 0, len(chunk)+1)
			args = append(args, now)
			for _, id := range chunk {
				args = append(args, id)
			}
			res, execErr := tx.Exec(`UPDATE media_files SET missing=0, updated_at=? WHERE missing=1 AND id IN (`+placeholders(len(chunk))+`)`, args...)
			if execErr != nil {
				return 0, 0, 0, execErr
			}
			if n, _ := res.RowsAffected(); n > 0 {
				restored += int(n)
			}
		}
	}

	var markFileIDs []string
	var pruneFileIDs []string
	prunedItemIDs := make(map[string]struct{})
	seenPrune := make(map[string]struct{})

	// 2. Verify newly missing active files inside the write transaction before mutating.
	if len(newlyMissingIDs) > 0 {
		for start := 0; start < len(newlyMissingIDs); start += mediaInClauseChunkSize {
			chunk := newlyMissingIDs[start:min(len(newlyMissingIDs), start+mediaInClauseChunkSize)]
			rows, qErr := tx.Query(`SELECT id, item_id, missing, updated_at FROM media_files WHERE id IN (`+placeholders(len(chunk))+`)`, stringSliceToAny(chunk)...)
			if qErr != nil {
				return 0, 0, 0, qErr
			}
			for rows.Next() {
				var fid, itemID string
				var missingInt int
				var updatedAtRaw any
				if scanErr := rows.Scan(&fid, &itemID, &missingInt, &updatedAtRaw); scanErr != nil {
					_ = rows.Close()
					return 0, 0, 0, scanErr
				}
				if missingInt != 0 {
					continue
				}
				updatedAt, _ := parseSQLiteTime(updatedAtRaw)
				if checkStart && !updatedAt.IsZero() && !updatedAt.UTC().Before(checkStartUTC) {
					continue
				}
				if graceWindow <= 0 {
					if _, dup := seenPrune[fid]; !dup {
						seenPrune[fid] = struct{}{}
						pruneFileIDs = append(pruneFileIDs, fid)
						prunedItemIDs[itemID] = struct{}{}
					}
				} else {
					markFileIDs = append(markFileIDs, fid)
				}
			}
			if rErr := rows.Err(); rErr != nil {
				_ = rows.Close()
				return 0, 0, 0, rErr
			}
			if cErr := rows.Close(); cErr != nil {
				return 0, 0, 0, cErr
			}
		}
	}

	// 3. Verify already-missing files whose grace window has elapsed.
	if len(expiredPruneIDs) > 0 {
		for start := 0; start < len(expiredPruneIDs); start += mediaInClauseChunkSize {
			chunk := expiredPruneIDs[start:min(len(expiredPruneIDs), start+mediaInClauseChunkSize)]
			rows, qErr := tx.Query(`SELECT id, item_id, missing, updated_at FROM media_files WHERE id IN (`+placeholders(len(chunk))+`)`, stringSliceToAny(chunk)...)
			if qErr != nil {
				return 0, 0, 0, qErr
			}
			for rows.Next() {
				var fid, itemID string
				var missingInt int
				var updatedAtRaw any
				if scanErr := rows.Scan(&fid, &itemID, &missingInt, &updatedAtRaw); scanErr != nil {
					_ = rows.Close()
					return 0, 0, 0, scanErr
				}
				if missingInt != 1 {
					continue
				}
				updatedAt, _ := parseSQLiteTime(updatedAtRaw)
				if graceWindow <= 0 || updatedAt.IsZero() || !updatedAt.UTC().After(cutoff) {
					if _, dup := seenPrune[fid]; !dup {
						seenPrune[fid] = struct{}{}
						pruneFileIDs = append(pruneFileIDs, fid)
						prunedItemIDs[itemID] = struct{}{}
					}
				}
			}
			if rErr := rows.Err(); rErr != nil {
				_ = rows.Close()
				return 0, 0, 0, rErr
			}
			if cErr := rows.Close(); cErr != nil {
				return 0, 0, 0, cErr
			}
		}
	}

	if len(markFileIDs) > 0 {
		for start := 0; start < len(markFileIDs); start += mediaInClauseChunkSize {
			chunk := markFileIDs[start:min(len(markFileIDs), start+mediaInClauseChunkSize)]
			args := make([]any, 0, len(chunk)+1)
			args = append(args, now)
			for _, id := range chunk {
				args = append(args, id)
			}
			if _, execErr := tx.Exec(`UPDATE media_files SET missing=1, updated_at=? WHERE id IN (`+placeholders(len(chunk))+`)`, args...); execErr != nil {
				return 0, 0, 0, execErr
			}
		}
	}

	if len(pruneFileIDs) > 0 {
		for start := 0; start < len(pruneFileIDs); start += mediaInClauseChunkSize {
			chunk := pruneFileIDs[start:min(len(pruneFileIDs), start+mediaInClauseChunkSize)]
			ph := placeholders(len(chunk))
			args := stringSliceToAny(chunk)
			if _, execErr := tx.Exec(`DELETE FROM media_subtitles WHERE file_id IN (`+ph+`)`, args...); execErr != nil {
				return 0, 0, 0, execErr
			}
			if _, execErr := tx.Exec(`DELETE FROM media_files WHERE id IN (`+ph+`)`, args...); execErr != nil {
				return 0, 0, 0, execErr
			}
		}
		if err := pruneOrphanMediaItemsInLibraryTx(tx, libraryID, checkStartUTC, prunedItemIDs); err != nil {
			return 0, 0, 0, err
		}
	}

	if err := s.commitMediaTx(tx); err != nil {
		return 0, 0, 0, err
	}
	return len(markFileIDs), restored, len(pruneFileIDs), nil
}

func pruneOrphanMediaItemsInLibraryTx(tx *sql.Tx, libraryID string, scanStartUTC time.Time, prunedItemIDs map[string]struct{}) error {
	// 1. Leaf items with 0 file rows (neither active nor in-grace missing=1).
	orphanLeaves, err := selectOrphanIDsTx(tx, `SELECT i.id, i.updated_at FROM media_items i
		WHERE i.library_id=?
		  AND i.item_type IN ('movie', 'episode', 'video')
		  AND NOT EXISTS (SELECT 1 FROM media_files mf WHERE mf.item_id = i.id)`, scanStartUTC, prunedItemIDs, libraryID)
	if err != nil {
		return err
	}
	if err := deleteMediaItemsCascadeTx(tx, orphanLeaves); err != nil {
		return err
	}

	// 2. Empty seasons with 0 child episodes.
	orphanSeasons, err := selectOrphanIDsTx(tx, `SELECT s.id, s.updated_at FROM media_items s
		WHERE s.library_id=?
		  AND s.item_type = 'season'
		  AND NOT EXISTS (SELECT 1 FROM media_items ep WHERE ep.parent_id = s.id AND ep.item_type = 'episode')`, scanStartUTC, nil, libraryID)
	if err != nil {
		return err
	}
	if err := deleteMediaItemsCascadeTx(tx, orphanSeasons); err != nil {
		return err
	}

	// 3. Empty series with 0 child episodes.
	orphanSeries, err := selectOrphanIDsTx(tx, `SELECT s.id, s.updated_at FROM media_items s
		WHERE s.library_id=?
		  AND s.item_type = 'series'
		  AND NOT EXISTS (SELECT 1 FROM media_items ep WHERE ep.series_id = s.id AND ep.item_type = 'episode')`, scanStartUTC, nil, libraryID)
	if err != nil {
		return err
	}
	return deleteMediaItemsCascadeTx(tx, orphanSeries)
}

func selectOrphanIDsTx(tx *sql.Tx, q string, scanStartUTC time.Time, forceAllow map[string]struct{}, args ...any) ([]string, error) {
	rows, err := tx.Query(q, args...)
	if err != nil {
		return nil, err
	}
	checkScanStart := !scanStartUTC.IsZero()
	var ids []string
	for rows.Next() {
		var id string
		var updatedAtRaw any
		if err := rows.Scan(&id, &updatedAtRaw); err != nil {
			_ = rows.Close()
			return nil, err
		}
		if checkScanStart {
			if _, forced := forceAllow[id]; !forced {
				if updatedAt, ok := parseSQLiteTime(updatedAtRaw); ok && !updatedAt.UTC().Before(scanStartUTC) {
					continue
				}
			}
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, err
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	return ids, nil
}

// DeleteMediaFileByID removes a single media file and its subtitles by fileID.
// If the owning item is a movie, episode, or video and has 0 remaining non-missing files,
// the owning item is cascade-deleted along with any now-empty parent season and series
// (including any remaining empty seasons of that series), returning all removedItemIDs.
// Returns sql.ErrNoRows if fileID does not exist.
func (s *Store) DeleteMediaFileByID(fileID string) (removedItemIDs []string, err error) {
	fileID = strings.TrimSpace(fileID)
	if fileID == "" {
		return nil, sql.ErrNoRows
	}
	tx, err := s.db.Begin()
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()

	var itemID string
	err = tx.QueryRow(`SELECT item_id FROM media_files WHERE id=?`, fileID).Scan(&itemID)
	if err != nil {
		return nil, err
	}

	if _, err := tx.Exec(`DELETE FROM media_subtitles WHERE file_id=?`, fileID); err != nil {
		return nil, err
	}
	if _, err := tx.Exec(`DELETE FROM media_files WHERE id=?`, fileID); err != nil {
		return nil, err
	}

	var itemType, parentID, seriesID string
	err = tx.QueryRow(`SELECT item_type, parent_id, series_id FROM media_items WHERE id=?`, itemID).
		Scan(&itemType, &parentID, &seriesID)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}

	removedItemIDs = make([]string, 0)
	if err == nil && (itemType == "movie" || itemType == "episode" || itemType == "video") {
		var remaining int
		if err := tx.QueryRow(`SELECT COUNT(1) FROM media_files WHERE item_id=? AND missing=0`, itemID).Scan(&remaining); err != nil {
			return nil, err
		}
		if remaining == 0 {
			if err := deleteMediaItemsCascadeTx(tx, []string{itemID}); err != nil {
				return nil, err
			}
			removedItemIDs = append(removedItemIDs, itemID)

			if itemType == "episode" {
				pruned, pErr := pruneEmptyParentsAfterEpisodeDeleteTx(tx, parentID, seriesID)
				if pErr != nil {
					return nil, pErr
				}
				removedItemIDs = append(removedItemIDs, pruned...)
			}
		}
	}

	if err := s.commitMediaTx(tx); err != nil {
		return nil, err
	}
	return removedItemIDs, nil
}

// DeleteMediaFileByPath removes a media file and its subtitles by path. If the parent item is a
// movie, episode, or video and has 0 remaining non-missing files, the parent item is deleted too
// (along with any now-empty season/series container) and its ID is returned as removedItemID.
func (s *Store) DeleteMediaFileByPath(path string) (removedItemID string, err error) {
	if strings.TrimSpace(path) == "" {
		return "", nil
	}
	tx, err := s.db.Begin()
	if err != nil {
		return "", err
	}
	defer func() { _ = tx.Rollback() }()

	var fileID, itemID string
	err = tx.QueryRow(`SELECT id, item_id FROM media_files WHERE path=?`, path).Scan(&fileID, &itemID)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", err
	}

	if _, err := tx.Exec(`DELETE FROM media_subtitles WHERE file_id=?`, fileID); err != nil {
		return "", err
	}
	if _, err := tx.Exec(`DELETE FROM media_files WHERE id=?`, fileID); err != nil {
		return "", err
	}

	var itemType, parentID, seriesID string
	err = tx.QueryRow(`SELECT item_type, parent_id, series_id FROM media_items WHERE id=?`, itemID).
		Scan(&itemType, &parentID, &seriesID)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return "", err
	}
	if err == nil && (itemType == "movie" || itemType == "episode" || itemType == "video") {
		var remaining int
		if err := tx.QueryRow(`SELECT COUNT(1) FROM media_files WHERE item_id=? AND missing=0`, itemID).Scan(&remaining); err != nil {
			return "", err
		}
		if remaining == 0 {
			if err := deleteMediaItemsCascadeTx(tx, []string{itemID}); err != nil {
				return "", err
			}
			removedItemID = itemID

			if itemType == "episode" {
				if _, pErr := pruneEmptyParentsAfterEpisodeDeleteTx(tx, parentID, seriesID); pErr != nil {
					return "", pErr
				}
			}
		}
	}

	if err := s.commitMediaTx(tx); err != nil {
		return "", err
	}
	return removedItemID, nil
}

// ReplaceMediaSubtitles replaces all subtitle rows for fileID inside a single transaction.
func (s *Store) ReplaceMediaSubtitles(fileID string, subs []model.MediaSubtitle) error {
	fileID = strings.TrimSpace(fileID)
	if fileID == "" {
		return errors.New("file id is empty")
	}
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.Exec(`DELETE FROM media_subtitles WHERE file_id=?`, fileID); err != nil {
		return err
	}
	if len(subs) > 0 {
		stmt, err := tx.Prepare(`INSERT INTO media_subtitles
			(id, file_id, source, stream_index, path, format, language, title, is_default, is_forced)
			VALUES (?,?,?,?,?,?,?,?,?,?)
			ON CONFLICT(id) DO UPDATE SET
				file_id=excluded.file_id,
				source=excluded.source,
				stream_index=excluded.stream_index,
				path=excluded.path,
				format=excluded.format,
				language=excluded.language,
				title=excluded.title,
				is_default=excluded.is_default,
				is_forced=excluded.is_forced`)
		if err != nil {
			return err
		}
		defer stmt.Close()

		for _, sub := range subs {
			sub.ID = strings.TrimSpace(sub.ID)
			if sub.ID == "" {
				return errors.New("subtitle id is empty")
			}
			src := strings.TrimSpace(sub.Source)
			if src == "" {
				src = "external"
			}
			if _, err := stmt.Exec(
				sub.ID, fileID, src, sub.StreamIndex, sub.Path, sub.Format,
				sub.Language, sub.Title, boolToInt(sub.IsDefault), boolToInt(sub.IsForced),
			); err != nil {
				return err
			}
		}
	}
	return s.commitMediaTx(tx)
}

// GetMediaSubtitle fetches a single subtitle row by ID. Returns sql.ErrNoRows if not found.
func (s *Store) GetMediaSubtitle(subID string) (*model.MediaSubtitle, error) {
	subID = strings.TrimSpace(subID)
	if subID == "" {
		return nil, sql.ErrNoRows
	}
	row := s.readDB.QueryRow(`SELECT id, file_id, source, stream_index, path, format, language, title, is_default, is_forced
		FROM media_subtitles WHERE id=?`, subID)
	sub, err := scanMediaSubtitle(row)
	if err != nil {
		return nil, err
	}
	return &sub, nil
}

// ListMediaSubtitles lists all subtitles attached to fileID.
func (s *Store) ListMediaSubtitles(fileID string) ([]model.MediaSubtitle, error) {
	rows, err := s.readDB.Query(`SELECT id, file_id, source, stream_index, path, format, language, title, is_default, is_forced
		FROM media_subtitles
		WHERE file_id=?
		ORDER BY is_default DESC, source ASC, stream_index ASC, language ASC, id ASC`, strings.TrimSpace(fileID))
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([]model.MediaSubtitle, 0)
	for rows.Next() {
		sub, err := scanMediaSubtitle(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, sub)
	}
	return out, rows.Err()
}

func (s *Store) listMediaSubtitlesByFiles(files []model.MediaFile) ([]model.MediaSubtitle, error) {
	if len(files) == 0 {
		return nil, nil
	}
	fileIDs := make([]string, 0, len(files))
	for _, f := range files {
		fileIDs = append(fileIDs, f.ID)
	}
	out := make([]model.MediaSubtitle, 0)
	for start := 0; start < len(fileIDs); start += mediaInClauseChunkSize {
		chunk := fileIDs[start:min(len(fileIDs), start+mediaInClauseChunkSize)]
		rows, err := s.readDB.Query(`SELECT id, file_id, source, stream_index, path, format, language, title, is_default, is_forced
			FROM media_subtitles
			WHERE file_id IN (`+placeholders(len(chunk))+`)
			ORDER BY file_id ASC, is_default DESC, source ASC, stream_index ASC, language ASC, id ASC`, stringSliceToAny(chunk)...)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			sub, err := scanMediaSubtitle(rows)
			if err != nil {
				_ = rows.Close()
				return nil, err
			}
			out = append(out, sub)
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return nil, err
		}
		_ = rows.Close()
	}
	return out, nil
}

func scanMediaSubtitle(sc rowScanner) (model.MediaSubtitle, error) {
	var sub model.MediaSubtitle
	var isDefault, isForced int
	err := sc.Scan(
		&sub.ID, &sub.FileID, &sub.Source, &sub.StreamIndex,
		&sub.Path, &sub.Format, &sub.Language, &sub.Title,
		&isDefault, &isForced,
	)
	if err != nil {
		return sub, err
	}
	sub.IsDefault = isDefault == 1
	sub.IsForced = isForced == 1
	return sub, nil
}

// ReplaceMediaMarkers replaces markers for itemID (scoped to source when non-empty, or all sources when empty).
func (s *Store) ReplaceMediaMarkers(itemID string, source string, markers []model.MediaMarker) error {
	itemID = strings.TrimSpace(itemID)
	if itemID == "" {
		return errors.New("item id is empty")
	}
	source = strings.TrimSpace(source)

	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	if source != "" {
		if _, err := tx.Exec(`DELETE FROM media_markers WHERE item_id=? AND source=?`, itemID, source); err != nil {
			return err
		}
	} else {
		if _, err := tx.Exec(`DELETE FROM media_markers WHERE item_id=?`, itemID); err != nil {
			return err
		}
	}

	if len(markers) > 0 {
		stmt, err := tx.Prepare(`INSERT INTO media_markers (item_id, kind, start_ms, end_ms, source) VALUES (?,?,?,?,?)`)
		if err != nil {
			return err
		}
		defer stmt.Close()

		for _, m := range markers {
			mSource := strings.TrimSpace(m.Source)
			if mSource == "" {
				mSource = source
			}
			if mSource == "" {
				mSource = "chapter"
			}
			if _, err := stmt.Exec(itemID, m.Kind, m.StartMS, m.EndMS, mSource); err != nil {
				return err
			}
		}
	}
	return s.commitMediaTx(tx)
}

// ListMediaMarkers returns markers for itemID, merging series_default fallback markers from seriesID
// for any marker kind (e.g., intro/credits) not explicitly present on itemID.
func (s *Store) ListMediaMarkers(itemID string, seriesID string) ([]model.MediaMarker, error) {
	itemID = strings.TrimSpace(itemID)
	seriesID = strings.TrimSpace(seriesID)
	out := make([]model.MediaMarker, 0)
	if itemID == "" {
		return out, nil
	}

	rows, err := s.readDB.Query(`SELECT id, item_id, kind, start_ms, end_ms, source
		FROM media_markers
		WHERE item_id=?
		ORDER BY start_ms ASC, id ASC`, itemID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	coveredKinds := make(map[string]struct{})
	for rows.Next() {
		var m model.MediaMarker
		if err := rows.Scan(&m.ID, &m.ItemID, &m.Kind, &m.StartMS, &m.EndMS, &m.Source); err != nil {
			return nil, err
		}
		out = append(out, m)
		coveredKinds[strings.ToLower(m.Kind)] = struct{}{}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	if seriesID != "" && seriesID != itemID {
		sRows, err := s.readDB.Query(`SELECT id, item_id, kind, start_ms, end_ms, source
			FROM media_markers
			WHERE item_id=? AND source='series_default'
			ORDER BY start_ms ASC, id ASC`, seriesID)
		if err != nil {
			return nil, err
		}
		defer sRows.Close()

		for sRows.Next() {
			var m model.MediaMarker
			if err := sRows.Scan(&m.ID, &m.ItemID, &m.Kind, &m.StartMS, &m.EndMS, &m.Source); err != nil {
				return nil, err
			}
			if _, exists := coveredKinds[strings.ToLower(m.Kind)]; exists {
				continue
			}
			out = append(out, m)
		}
		if err := sRows.Err(); err != nil {
			return nil, err
		}
	}

	sort.Slice(out, func(i, j int) bool {
		if out[i].StartMS != out[j].StartMS {
			return out[i].StartMS < out[j].StartMS
		}
		return out[i].ID < out[j].ID
	})
	return out, nil
}

// ---------- Profiles & Watch State & Home Hub Queries ----------

// EnsureDefaultMediaProfile ensures the built-in "default" ("家庭默认") profile exists and returns it.
func (s *Store) EnsureDefaultMediaProfile() (model.MediaProfile, error) {
	if p, err := s.getMediaProfile(defaultMediaProfileID); err == nil {
		return p, nil
	} else if !errors.Is(err, sql.ErrNoRows) {
		return model.MediaProfile{}, err
	}

	now := time.Now().UTC()
	if _, err := s.db.Exec(`INSERT OR IGNORE INTO media_profiles (id, name, avatar, is_kids, created_at) VALUES (?,?,?,?,?)`,
		defaultMediaProfileID, defaultMediaProfileName, "", 0, now); err != nil {
		return model.MediaProfile{}, err
	}
	s.bumpMediaWriteGen()
	return s.getMediaProfile(defaultMediaProfileID)
}

func (s *Store) getMediaProfile(id string) (model.MediaProfile, error) {
	var p model.MediaProfile
	var isKids int
	err := s.readDB.QueryRow(`SELECT id, name, avatar, is_kids, created_at FROM media_profiles WHERE id=?`, id).
		Scan(&p.ID, &p.Name, &p.Avatar, &isKids, &p.CreatedAt)
	if err != nil {
		return p, err
	}
	p.IsKids = isKids == 1
	return p, nil
}

// ListMediaProfiles lists all family profiles, placing "default" first.
func (s *Store) ListMediaProfiles() ([]model.MediaProfile, error) {
	rows, err := s.readDB.Query(`SELECT id, name, avatar, is_kids, created_at
		FROM media_profiles
		ORDER BY CASE WHEN id='default' THEN 0 ELSE 1 END, created_at ASC, name ASC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([]model.MediaProfile, 0)
	for rows.Next() {
		var p model.MediaProfile
		var isKids int
		if err := rows.Scan(&p.ID, &p.Name, &p.Avatar, &isKids, &p.CreatedAt); err != nil {
			return nil, err
		}
		p.IsKids = isKids == 1
		out = append(out, p)
	}
	return out, rows.Err()
}

// SaveMediaProfile inserts or updates a family viewing profile.
func (s *Store) SaveMediaProfile(p *model.MediaProfile) error {
	if p == nil || strings.TrimSpace(p.ID) == "" || strings.TrimSpace(p.Name) == "" {
		return errors.New("media profile id and name are required")
	}
	p.ID = strings.TrimSpace(p.ID)
	p.Name = strings.TrimSpace(p.Name)
	if p.CreatedAt.IsZero() {
		p.CreatedAt = time.Now().UTC()
	} else {
		p.CreatedAt = p.CreatedAt.UTC()
	}
	_, err := s.db.Exec(`INSERT INTO media_profiles (id, name, avatar, is_kids, created_at)
		VALUES (?,?,?,?,?)
		ON CONFLICT(id) DO UPDATE SET
			name=excluded.name,
			avatar=excluded.avatar,
			is_kids=excluded.is_kids`,
		p.ID, p.Name, p.Avatar, boolToInt(p.IsKids), p.CreatedAt,
	)
	if err == nil {
		s.bumpMediaWriteGen()
	}
	return err
}

// DeleteMediaProfile removes a non-default profile and all its watch state rows.
func (s *Store) DeleteMediaProfile(id string) error {
	id = strings.TrimSpace(id)
	if id == "" {
		return errors.New("media profile id is empty")
	}
	if id == defaultMediaProfileID {
		return errors.New("cannot delete default media profile")
	}
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.Exec(`DELETE FROM media_watch_state WHERE profile_id=?`, id); err != nil {
		return err
	}
	if _, err := tx.Exec(`DELETE FROM media_profiles WHERE id=?`, id); err != nil {
		return err
	}
	return s.commitMediaTx(tx)
}

// UpsertMediaWatchStatesBatch persists a batch of playback watch states in a single transaction.
// Existing boolean preference flags (in_watchlist, favorited, keep_forever) are never modified
// on conflict so stale progress flushes cannot overwrite or resurrect flags cleared via SetMediaWatchFlags.
func (s *Store) UpsertMediaWatchStatesBatch(states []model.MediaWatchState) error {
	if len(states) == 0 {
		return nil
	}
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	stmt, err := tx.Prepare(`INSERT INTO media_watch_state (
		profile_id, item_id, file_id, position_ms, duration_ms,
		watched, play_count, in_watchlist, favorited, keep_forever,
		last_watched_at, updated_at
	) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)
	ON CONFLICT(profile_id, item_id) DO UPDATE SET
		file_id=CASE WHEN excluded.file_id != '' THEN excluded.file_id ELSE media_watch_state.file_id END,
		position_ms=excluded.position_ms,
		duration_ms=CASE WHEN excluded.duration_ms > 0 THEN excluded.duration_ms ELSE media_watch_state.duration_ms END,
		watched=excluded.watched,
		play_count=MAX(media_watch_state.play_count, excluded.play_count),
		last_watched_at=COALESCE(excluded.last_watched_at, media_watch_state.last_watched_at),
		updated_at=excluded.updated_at`)
	if err != nil {
		return err
	}
	defer stmt.Close()

	now := time.Now().UTC()
	for i := range states {
		st := states[i]
		st.ProfileID = normalizeProfileID(st.ProfileID)
		st.ItemID = strings.TrimSpace(st.ItemID)
		if st.ItemID == "" {
			continue
		}
		if st.UpdatedAt.IsZero() {
			st.UpdatedAt = now
		} else {
			st.UpdatedAt = st.UpdatedAt.UTC()
		}
		if _, err := stmt.Exec(
			st.ProfileID, st.ItemID, st.FileID, st.PositionMS, st.DurationMS,
			boolToInt(st.Watched), st.PlayCount,
			boolToInt(st.InWatchlist), boolToInt(st.Favorited), boolToInt(st.KeepForever),
			nullTimePtrUTC(st.LastWatchedAt), st.UpdatedAt,
		); err != nil {
			return err
		}
	}
	if err := s.commitWatchTx(tx); err != nil {
		return err
	}
	return nil
}

// MergeMediaWatchStatesBatch persists external watch-history records (e.g. from Emby) in a single
// transaction. On conflict, favorited is merged additively (MAX) while in_watchlist and keep_forever
// remain strictly preserved.
func (s *Store) MergeMediaWatchStatesBatch(states []model.MediaWatchState) error {
	if len(states) == 0 {
		return nil
	}
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	stmt, err := tx.Prepare(`INSERT INTO media_watch_state (
		profile_id, item_id, file_id, position_ms, duration_ms,
		watched, play_count, in_watchlist, favorited, keep_forever,
		last_watched_at, updated_at
	) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)
	ON CONFLICT(profile_id, item_id) DO UPDATE SET
		file_id=CASE WHEN excluded.file_id != '' THEN excluded.file_id ELSE media_watch_state.file_id END,
		position_ms=excluded.position_ms,
		duration_ms=CASE WHEN excluded.duration_ms > 0 THEN excluded.duration_ms ELSE media_watch_state.duration_ms END,
		watched=MAX(media_watch_state.watched, excluded.watched),
		play_count=MAX(media_watch_state.play_count, excluded.play_count),
		favorited=MAX(media_watch_state.favorited, excluded.favorited),
		last_watched_at=COALESCE(excluded.last_watched_at, media_watch_state.last_watched_at),
		updated_at=excluded.updated_at`)
	if err != nil {
		return err
	}
	defer stmt.Close()

	now := time.Now().UTC()
	for i := range states {
		st := states[i]
		st.ProfileID = normalizeProfileID(st.ProfileID)
		st.ItemID = strings.TrimSpace(st.ItemID)
		if st.ItemID == "" {
			continue
		}
		if st.UpdatedAt.IsZero() {
			st.UpdatedAt = now
		} else {
			st.UpdatedAt = st.UpdatedAt.UTC()
		}
		if _, err := stmt.Exec(
			st.ProfileID, st.ItemID, st.FileID, st.PositionMS, st.DurationMS,
			boolToInt(st.Watched), st.PlayCount,
			boolToInt(st.InWatchlist), boolToInt(st.Favorited), boolToInt(st.KeepForever),
			nullTimePtrUTC(st.LastWatchedAt), st.UpdatedAt,
		); err != nil {
			return err
		}
	}
	return s.commitWatchTx(tx)
}

// ListMediaWatchStatesByProfile loads all watch states for profileID keyed by item_id.
func (s *Store) ListMediaWatchStatesByProfile(profileID string) (map[string]model.MediaWatchState, error) {
	profileID = normalizeProfileID(profileID)
	rows, err := s.readDB.Query(`SELECT profile_id, item_id, file_id, position_ms, duration_ms,
		watched, play_count, in_watchlist, favorited, keep_forever, last_watched_at, updated_at
		FROM media_watch_state
		WHERE profile_id=?`, profileID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make(map[string]model.MediaWatchState)
	for rows.Next() {
		ws, err := scanMediaWatchState(rows)
		if err != nil {
			return nil, err
		}
		out[ws.ItemID] = ws
	}
	return out, rows.Err()
}

// ListMediaWatchSyncTargets loads all visible movies, series, episodes, and videos along with
// their active (missing=0) file references for fast in-memory matching during Emby watch sync.
func (s *Store) ListMediaWatchSyncTargets() ([]MediaWatchSyncTarget, error) {
	rows, err := s.readDB.Query(`SELECT i.id, i.item_type, i.series_id, i.title, i.original_title,
		i.year, i.tmdb_id, i.imdb_id, i.season_number, i.episode_number, i.dir_path
		FROM media_items i
		WHERE i.item_type IN ('movie', 'series', 'episode', 'video') AND ` + mediaItemVisibleSQL("i") + `
		ORDER BY i.id ASC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	targets := make([]MediaWatchSyncTarget, 0)
	byID := make(map[string]int)
	for rows.Next() {
		var t MediaWatchSyncTarget
		if err := rows.Scan(
			&t.ID, &t.ItemType, &t.SeriesID, &t.Title, &t.OriginalTitle,
			&t.Year, &t.TMDBID, &t.IMDBID, &t.SeasonNumber, &t.EpisodeNumber, &t.DirPath,
		); err != nil {
			return nil, err
		}
		byID[t.ID] = len(targets)
		targets = append(targets, t)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	fRows, err := s.readDB.Query(`SELECT mf.id, mf.item_id, mf.path, mf.duration_ms
		FROM media_files mf
		WHERE mf.missing = 0
		ORDER BY mf.width DESC, mf.height DESC, mf.size DESC, mf.path ASC`)
	if err != nil {
		return nil, err
	}
	defer fRows.Close()

	for fRows.Next() {
		var ref MediaWatchSyncFileRef
		if err := fRows.Scan(&ref.ID, &ref.ItemID, &ref.Path, &ref.DurationMS); err != nil {
			return nil, err
		}
		if idx, ok := byID[ref.ItemID]; ok {
			targets[idx].Files = append(targets[idx].Files, ref)
		}
	}
	return targets, fRows.Err()
}

// GetMediaWatchState returns the watch state for (profileID, itemID), or sql.ErrNoRows if none exists.
func (s *Store) GetMediaWatchState(profileID, itemID string) (*model.MediaWatchState, error) {
	profileID = normalizeProfileID(profileID)
	itemID = strings.TrimSpace(itemID)
	if itemID == "" {
		return nil, sql.ErrNoRows
	}
	row := s.readDB.QueryRow(`SELECT profile_id, item_id, file_id, position_ms, duration_ms,
		watched, play_count, in_watchlist, favorited, keep_forever, last_watched_at, updated_at
		FROM media_watch_state
		WHERE profile_id=? AND item_id=?`, profileID, itemID)
	ws, err := scanMediaWatchState(row)
	if err != nil {
		return nil, err
	}
	return &ws, nil
}

// SetMediaWatchFlags atomically updates any subset of watched, favorited, inWatchlist, and keepForever
// flags for (profileID, itemID), creating the row if needed, and returns the updated state.
func (s *Store) SetMediaWatchFlags(profileID, itemID string, watched, favorited, inWatchlist, keepForever *bool) (*model.MediaWatchState, error) {
	profileID = normalizeProfileID(profileID)
	itemID = strings.TrimSpace(itemID)
	if itemID == "" {
		return nil, errors.New("item id is empty")
	}

	tx, err := s.db.Begin()
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()

	var ws model.MediaWatchState
	row := tx.QueryRow(`SELECT profile_id, item_id, file_id, position_ms, duration_ms,
		watched, play_count, in_watchlist, favorited, keep_forever, last_watched_at, updated_at
		FROM media_watch_state
		WHERE profile_id=? AND item_id=?`, profileID, itemID)
	existing, err := scanMediaWatchState(row)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}
	if err == nil {
		ws = existing
	} else {
		ws = model.MediaWatchState{
			ProfileID: profileID,
			ItemID:    itemID,
		}
	}

	now := time.Now().UTC()
	if watched != nil {
		if *watched {
			if !ws.Watched {
				ws.PlayCount++
			}
			ws.Watched = true
			if ws.LastWatchedAt == nil {
				t := now
				ws.LastWatchedAt = &t
			}
		} else {
			ws.Watched = false
			ws.PositionMS = 0
		}
	}
	if favorited != nil {
		ws.Favorited = *favorited
	}
	if inWatchlist != nil {
		ws.InWatchlist = *inWatchlist
	}
	if keepForever != nil {
		ws.KeepForever = *keepForever
	}
	ws.UpdatedAt = now

	if _, err := tx.Exec(`INSERT INTO media_watch_state (
		profile_id, item_id, file_id, position_ms, duration_ms,
		watched, play_count, in_watchlist, favorited, keep_forever,
		last_watched_at, updated_at
	) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)
	ON CONFLICT(profile_id, item_id) DO UPDATE SET
		file_id=excluded.file_id,
		position_ms=excluded.position_ms,
		duration_ms=excluded.duration_ms,
		watched=excluded.watched,
		play_count=excluded.play_count,
		in_watchlist=excluded.in_watchlist,
		favorited=excluded.favorited,
		keep_forever=excluded.keep_forever,
		last_watched_at=excluded.last_watched_at,
		updated_at=excluded.updated_at`,
		ws.ProfileID, ws.ItemID, ws.FileID, ws.PositionMS, ws.DurationMS,
		boolToInt(ws.Watched), ws.PlayCount,
		boolToInt(ws.InWatchlist), boolToInt(ws.Favorited), boolToInt(ws.KeepForever),
		nullTimePtrUTC(ws.LastWatchedAt), ws.UpdatedAt,
	); err != nil {
		return nil, err
	}
	if err := s.commitWatchTx(tx); err != nil {
		return nil, err
	}
	return &ws, nil
}

func scanMediaWatchState(sc rowScanner) (model.MediaWatchState, error) {
	var ws model.MediaWatchState
	var watched, inWatchlist, favorited, keepForever int
	var lastWatched sql.NullTime
	err := sc.Scan(
		&ws.ProfileID, &ws.ItemID, &ws.FileID, &ws.PositionMS, &ws.DurationMS,
		&watched, &ws.PlayCount, &inWatchlist, &favorited, &keepForever,
		&lastWatched, &ws.UpdatedAt,
	)
	if err != nil {
		return ws, err
	}
	ws.Watched = watched == 1
	ws.InWatchlist = inWatchlist == 1
	ws.Favorited = favorited == 1
	ws.KeepForever = keepForever == 1
	ws.LastWatchedAt = timePtrFromNull(lastWatched)
	return ws, nil
}

// ListContinueWatching returns in-progress items (position_ms > 0 AND watched = 0) sorted by last_watched_at DESC.
func (s *Store) ListContinueWatching(profileID string, limit int) ([]model.MediaItem, error) {
	profileID = normalizeProfileID(profileID)
	if limit <= 0 {
		limit = 20
	}
	q := `SELECT ` + mediaItemSelectCols + `
		FROM media_items i
		JOIN media_watch_state ws ON ws.item_id = i.id AND ws.profile_id = ?
		WHERE ws.position_ms > 0 AND ws.watched = 0
		  AND i.item_type IN ('movie', 'episode', 'video')
		  AND ` + mediaLeafVisibleSQL("i") + `
		ORDER BY COALESCE(ws.last_watched_at, ws.updated_at) DESC, i.id ASC
		LIMIT ?`
	items, err := s.queryMediaItemsRaw(q, profileID, limit)
	if err != nil {
		return nil, err
	}
	if err := s.enrichMediaItems(items, profileID); err != nil {
		return nil, err
	}
	return items, nil
}

// ListNextUp returns, for each series where profileID has watched at least one regular episode (season_number > 0),
// the next unwatched regular episode by (season_number, episode_number) following the highest watched episode,
// ordered by the series' most recent last_watched_at DESC.
func (s *Store) ListNextUp(profileID string, limit int) ([]model.MediaItem, error) {
	profileID = normalizeProfileID(profileID)
	if limit <= 0 {
		limit = 20
	}
	q := `WITH watched_series AS (
			SELECT e.series_id,
			       MAX(COALESCE(ws.last_watched_at, ws.updated_at)) AS last_at,
			       MAX(e.season_number * 100000 + e.episode_number) AS max_se
			FROM media_items e
			JOIN media_watch_state ws ON ws.item_id = e.id AND ws.profile_id = ?
			WHERE e.item_type = 'episode'
			  AND e.series_id != ''
			  AND e.season_number > 0
			  AND ws.watched = 1
			GROUP BY e.series_id
		),
		candidates AS (
			SELECT e.id,
			       ws_ser.last_at,
			       COALESCE(ws.position_ms, 0) AS position_ms,
			       ROW_NUMBER() OVER (
			           PARTITION BY e.series_id
			           ORDER BY e.season_number ASC, e.episode_number ASC, e.id ASC
			       ) AS rn
			FROM media_items e
			JOIN watched_series ws_ser ON ws_ser.series_id = e.series_id
			LEFT JOIN media_watch_state ws ON ws.item_id = e.id AND ws.profile_id = ?
			WHERE e.item_type = 'episode'
			  AND e.season_number > 0
			  AND COALESCE(ws.watched, 0) = 0
			  AND (e.season_number * 100000 + e.episode_number) > ws_ser.max_se
			  AND ` + mediaLeafVisibleSQL("e") + `
		)
		SELECT ` + mediaItemSelectCols + `
		FROM candidates c
		JOIN media_items i ON i.id = c.id
		WHERE c.rn = 1
		  AND c.position_ms = 0
		ORDER BY CASE WHEN i.added_at > c.last_at THEN i.added_at ELSE c.last_at END DESC, c.last_at DESC, i.id ASC
		LIMIT ?`
	items, err := s.queryMediaItemsRaw(q, profileID, profileID, limit)
	if err != nil {
		return nil, err
	}
	if err := s.enrichMediaItems(items, profileID); err != nil {
		return nil, err
	}
	return items, nil
}

// ListRecentlyAdded returns top-level movie, series, and video items ordered by effective added_at DESC,
// rolling up each series' latest visible episode added_at so newly imported episodes surface first.
func (s *Store) ListRecentlyAdded(profileID string, limit int) ([]model.MediaItem, error) {
	profileID = normalizeProfileID(profileID)
	if limit <= 0 {
		limit = 20
	}
	q := `WITH ` + seriesLatestAddedCTESQL() + `
		SELECT ` + mediaItemSelectCols + `
		FROM media_items i
		LEFT JOIN series_latest_added sla ON sla.series_id = i.id AND i.item_type = 'series'
		WHERE i.item_type IN ('movie', 'series', 'video') AND ` + mediaItemVisibleSQL("i") + `
		ORDER BY ` + effectiveAddedAtExpr + ` DESC, CASE WHEN i.item_type = 'series' THEN 0 WHEN i.item_type = 'movie' THEN 1 ELSE 2 END ASC, i.id ASC
		LIMIT ?`
	items, err := s.queryMediaItemsRaw(q, limit)
	if err != nil {
		return nil, err
	}
	if err := s.enrichMediaItems(items, profileID); err != nil {
		return nil, err
	}
	return items, nil
}

// ListTopRated returns top-level items with rating >= 7.0 ordered by rating DESC, added_at DESC.
func (s *Store) ListTopRated(profileID string, limit int) ([]model.MediaItem, error) {
	profileID = normalizeProfileID(profileID)
	if limit <= 0 {
		limit = 20
	}
	q := `SELECT ` + mediaItemSelectCols + `
		FROM media_items i
		WHERE i.item_type IN ('movie', 'series', 'video') AND i.rating >= 7.0 AND ` + mediaItemVisibleSQL("i") + `
		ORDER BY i.rating DESC, i.added_at DESC, i.id ASC
		LIMIT ?`
	items, err := s.queryMediaItemsRaw(q, limit)
	if err != nil {
		return nil, err
	}
	if err := s.enrichMediaItems(items, profileID); err != nil {
		return nil, err
	}
	return items, nil
}

// ListWatchlistAndFavorites returns items marked in_watchlist=1 or favorited=1 for profileID.
func (s *Store) ListWatchlistAndFavorites(profileID string, limit int) ([]model.MediaItem, error) {
	profileID = normalizeProfileID(profileID)
	if limit <= 0 {
		limit = 20
	}
	q := `SELECT ` + mediaItemSelectCols + `
		FROM media_items i
		JOIN media_watch_state ws ON ws.item_id = i.id AND ws.profile_id = ?
		WHERE (ws.in_watchlist = 1 OR ws.favorited = 1) AND ` + mediaItemVisibleSQL("i") + `
		ORDER BY ws.updated_at DESC, i.added_at DESC, i.id ASC
		LIMIT ?`
	items, err := s.queryMediaItemsRaw(q, profileID, limit)
	if err != nil {
		return nil, err
	}
	if err := s.enrichMediaItems(items, profileID); err != nil {
		return nil, err
	}
	return items, nil
}

// ListAllEvictionCandidates returns all non-missing media files with complete protection flags
// (KeepForever, Favorited, InWatchlist aggregated across item, parent season, and series, plus
// InProgress across any profile), device ID (Dev), and multi-version sibling count.
// Unlike ListEvictionCandidates, protected rows are NOT filtered out so callers (e.g. SpaceGuard
// dry-run previews) can inspect and emit skipped_protected audit records accurately.
func (s *Store) ListAllEvictionCandidates() ([]MediaEvictionCandidate, error) {
	rows, err := s.readDB.Query(`WITH ws_agg AS (
			SELECT item_id,
			       MAX(watched) AS watched,
			       MAX(last_watched_at) AS last_watched_at,
			       MAX(in_watchlist) AS in_watchlist,
			       MAX(favorited) AS favorited,
			       MAX(keep_forever) AS keep_forever,
			       MAX(CASE WHEN position_ms > 0 AND watched = 0 THEN 1 ELSE 0 END) AS in_progress
			FROM media_watch_state
			GROUP BY item_id
		),
		sib AS (
			SELECT item_id, COUNT(1) AS cnt
			FROM media_files
			WHERE missing = 0
			GROUP BY item_id
		)
		SELECT
			mf.id, mf.item_id, mi.series_id, mi.item_type, mi.title,
			mf.path, mf.size, mf.mtime, mf.dev, mf.width, mf.height, mi.added_at,
			COALESCE(ws_item.watched, 0) AS watched,
			ws_item.last_watched_at,
			CASE WHEN COALESCE(ws_item.in_watchlist, 0) = 1
			       OR COALESCE(ws_parent.in_watchlist, 0) = 1
			       OR COALESCE(ws_ser.in_watchlist, 0) = 1
			     THEN 1 ELSE 0 END AS in_watchlist,
			CASE WHEN COALESCE(ws_item.favorited, 0) = 1
			       OR COALESCE(ws_parent.favorited, 0) = 1
			       OR COALESCE(ws_ser.favorited, 0) = 1
			     THEN 1 ELSE 0 END AS favorited,
			CASE WHEN COALESCE(ws_item.keep_forever, 0) = 1
			       OR COALESCE(ws_parent.keep_forever, 0) = 1
			       OR COALESCE(ws_ser.keep_forever, 0) = 1
			     THEN 1 ELSE 0 END AS keep_forever,
			COALESCE(ws_item.in_progress, 0) AS in_progress,
			COALESCE(sib.cnt, 1) AS sibling_count
		FROM media_files mf
		JOIN media_items mi ON mi.id = mf.item_id
		LEFT JOIN ws_agg ws_item ON ws_item.item_id = mi.id
		LEFT JOIN ws_agg ws_parent ON mi.parent_id != '' AND ws_parent.item_id = mi.parent_id
		LEFT JOIN ws_agg ws_ser ON mi.series_id != '' AND ws_ser.item_id = mi.series_id
		LEFT JOIN sib ON sib.item_id = mf.item_id
		WHERE mf.missing = 0
		ORDER BY mi.added_at ASC, mf.size DESC, mf.path ASC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([]MediaEvictionCandidate, 0)
	for rows.Next() {
		var c MediaEvictionCandidate
		var dev int64
		var watched, inWatchlist, favorited, keepForever, inProgress int
		var lastWatchedRaw any
		if err := rows.Scan(
			&c.FileID, &c.ItemID, &c.SeriesID, &c.ItemType, &c.Title,
			&c.Path, &c.Size, &c.Mtime, &dev, &c.Width, &c.Height, &c.AddedAt,
			&watched, &lastWatchedRaw, &inWatchlist, &favorited, &keepForever, &inProgress, &c.SiblingCount,
		); err != nil {
			return nil, err
		}
		c.Dev = uint64(dev)
		c.Watched = watched == 1
		c.InWatchlist = inWatchlist == 1
		c.Favorited = favorited == 1
		c.KeepForever = keepForever == 1
		c.InProgress = inProgress == 1
		if t, ok := parseSQLiteTime(lastWatchedRaw); ok {
			c.LastWatchedAt = &t
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

// ListEvictionCandidates returns non-missing media files eligible for Disk Space Guard eviction,
// excluding items locked with keep_forever (on the item, its parent season, or its series), items
// currently in progress across any profile, and (when protectFavorites is true) items favorited
// or in a watchlist on the item, parent season, or series.
func (s *Store) ListEvictionCandidates(protectFavorites bool) ([]MediaEvictionCandidate, error) {
	all, err := s.ListAllEvictionCandidates()
	if err != nil {
		return nil, err
	}
	out := make([]MediaEvictionCandidate, 0, len(all))
	for _, c := range all {
		if c.KeepForever || c.InProgress {
			continue
		}
		if protectFavorites && (c.Favorited || c.InWatchlist) {
			continue
		}
		out = append(out, c)
	}
	return out, nil
}

// ---------- Collections ----------

// UpsertMediaCollection inserts or updates a media collection.
func (s *Store) UpsertMediaCollection(c *model.MediaCollection) error {
	if c == nil || strings.TrimSpace(c.ID) == "" || strings.TrimSpace(c.Name) == "" {
		return errors.New("media collection id and name are required")
	}
	c.ID = strings.TrimSpace(c.ID)
	if strings.TrimSpace(c.Kind) == "" {
		c.Kind = "manual"
	}
	if strings.TrimSpace(c.RuleJSON) == "" {
		c.RuleJSON = "{}"
	}
	c.UpdatedAt = time.Now().UTC()
	_, err := s.db.Exec(`INSERT INTO media_collections
		(id, name, kind, tmdb_set_id, rule_json, poster_path, backdrop_path, overview, updated_at)
		VALUES (?,?,?,?,?,?,?,?,?)
		ON CONFLICT(id) DO UPDATE SET
			name=excluded.name,
			kind=excluded.kind,
			tmdb_set_id=excluded.tmdb_set_id,
			rule_json=excluded.rule_json,
			poster_path=excluded.poster_path,
			backdrop_path=excluded.backdrop_path,
			overview=excluded.overview,
			updated_at=excluded.updated_at`,
		c.ID, c.Name, c.Kind, c.TMDBSetID, c.RuleJSON,
		c.PosterPath, c.BackdropPath, c.Overview, c.UpdatedAt,
	)
	if err == nil {
		s.bumpMediaWriteGen()
	}
	return err
}

// GetMediaCollectionRaw fetches a single media collection row by ID without count subqueries.
// Returns sql.ErrNoRows if not found.
func (s *Store) GetMediaCollectionRaw(id string) (*model.MediaCollection, error) {
	id = strings.TrimSpace(id)
	if id == "" {
		return nil, sql.ErrNoRows
	}
	var c model.MediaCollection
	err := s.readDB.QueryRow(`SELECT id, name, kind, tmdb_set_id, rule_json,
		poster_path, backdrop_path, overview, updated_at
		FROM media_collections
		WHERE id=?`, id).Scan(
		&c.ID, &c.Name, &c.Kind, &c.TMDBSetID, &c.RuleJSON,
		&c.PosterPath, &c.BackdropPath, &c.Overview, &c.UpdatedAt,
	)
	if err != nil {
		return nil, err
	}
	return &c, nil
}

// AddItemToCollection inserts itemID directly into media_collection_items for collectionID
// (appending at the next sort_order) without modifying media_collections artwork or metadata fields.
func (s *Store) AddItemToCollection(collectionID, itemID string) error {
	collectionID = strings.TrimSpace(collectionID)
	itemID = strings.TrimSpace(itemID)
	if collectionID == "" || itemID == "" {
		return errors.New("collection id and item id are required")
	}
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	res, err := tx.Exec(`INSERT OR IGNORE INTO media_collection_items (collection_id, item_id, sort_order)
		VALUES (?, ?, COALESCE((SELECT MAX(sort_order) + 1 FROM media_collection_items WHERE collection_id=?), 0))`,
		collectionID, itemID, collectionID)
	if err != nil {
		return err
	}
	if affected, _ := res.RowsAffected(); affected > 0 {
		if _, err := tx.Exec(`UPDATE media_collections SET updated_at=? WHERE id=?`, time.Now().UTC(), collectionID); err != nil {
			return err
		}
	}
	return s.commitMediaTx(tx)
}

// ListMediaCollections returns all collections with their current valid item counts.
func (s *Store) ListMediaCollections() ([]model.MediaCollection, error) {
	rows, err := s.readDB.Query(`SELECT
		c.id, c.name, c.kind, c.tmdb_set_id, c.rule_json,
		c.poster_path, c.backdrop_path, c.overview, c.updated_at,
		COALESCE(ic.cnt, 0)
		FROM media_collections c
		LEFT JOIN (
			SELECT mci.collection_id, COUNT(1) AS cnt
			FROM media_collection_items mci
			JOIN media_items mi ON mi.id = mci.item_id
			WHERE `+mediaItemVisibleSQL("mi")+`
			GROUP BY mci.collection_id
		) ic ON ic.collection_id = c.id
		ORDER BY c.updated_at DESC, c.name ASC, c.id ASC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([]model.MediaCollection, 0)
	for rows.Next() {
		var c model.MediaCollection
		if err := rows.Scan(
			&c.ID, &c.Name, &c.Kind, &c.TMDBSetID, &c.RuleJSON,
			&c.PosterPath, &c.BackdropPath, &c.Overview, &c.UpdatedAt, &c.ItemCount,
		); err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

// SetMediaCollectionItems replaces the ordered member item IDs for collectionID.
func (s *Store) SetMediaCollectionItems(collectionID string, itemIDs []string) error {
	collectionID = strings.TrimSpace(collectionID)
	if collectionID == "" {
		return errors.New("collection id is empty")
	}
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.Exec(`DELETE FROM media_collection_items WHERE collection_id=?`, collectionID); err != nil {
		return err
	}
	if len(itemIDs) > 0 {
		stmt, err := tx.Prepare(`INSERT INTO media_collection_items (collection_id, item_id, sort_order) VALUES (?,?,?)`)
		if err != nil {
			return err
		}
		defer stmt.Close()

		seen := make(map[string]struct{}, len(itemIDs))
		order := 0
		for _, rawID := range itemIDs {
			itemID := strings.TrimSpace(rawID)
			if itemID == "" {
				continue
			}
			if _, dup := seen[itemID]; dup {
				continue
			}
			seen[itemID] = struct{}{}
			if _, err := stmt.Exec(collectionID, itemID, order); err != nil {
				return err
			}
			order++
		}
	}
	if _, err := tx.Exec(`UPDATE media_collections SET updated_at=? WHERE id=?`, time.Now().UTC(), collectionID); err != nil {
		return err
	}
	return s.commitMediaTx(tx)
}

// ListMediaCollectionItems returns enriched member items of collectionID ordered by sort_order ASC.
func (s *Store) ListMediaCollectionItems(collectionID, profileID string) ([]model.MediaItem, error) {
	q := `SELECT ` + mediaItemSelectCols + `
		FROM media_collection_items mci
		JOIN media_items i ON i.id = mci.item_id
		WHERE mci.collection_id=? AND ` + mediaItemVisibleSQL("i") + `
		ORDER BY mci.sort_order ASC, i.year ASC, i.title ASC, i.id ASC`
	items, err := s.queryMediaItemsRaw(q, strings.TrimSpace(collectionID))
	if err != nil {
		return nil, err
	}
	if err := s.enrichMediaItems(items, normalizeProfileID(profileID)); err != nil {
		return nil, err
	}
	return items, nil
}

// DeleteMediaCollection removes a collection and its item memberships.
func (s *Store) DeleteMediaCollection(id string) error {
	id = strings.TrimSpace(id)
	if id == "" {
		return nil
	}
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.Exec(`DELETE FROM media_collection_items WHERE collection_id=?`, id); err != nil {
		return err
	}
	if _, err := tx.Exec(`DELETE FROM media_collections WHERE id=?`, id); err != nil {
		return err
	}
	return s.commitMediaTx(tx)
}

// SyncTMDBCollections auto-creates/updates kind='tmdb_set' collections for movies sharing
// a non-empty collection_tmdb_id with at least 2 movies, and prunes stale tmdb_set collections.
func (s *Store) SyncTMDBCollections() error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	type movieSetMember struct {
		itemID       string
		setName      string
		posterPath   string
		backdropPath string
	}
	rows, err := tx.Query(`SELECT i.id, i.collection_tmdb_id, i.collection_name, i.poster_path, i.backdrop_path
		FROM media_items i
		WHERE i.item_type='movie' AND i.collection_tmdb_id != '' AND `+mediaLeafVisibleSQL("i")+`
		ORDER BY i.collection_tmdb_id ASC, i.year ASC, i.release_date ASC, i.title ASC, i.id ASC`)
	if err != nil {
		return err
	}
	groups := make(map[string][]movieSetMember)
	var setOrder []string
	for rows.Next() {
		var m movieSetMember
		var setID string
		if err := rows.Scan(&m.itemID, &setID, &m.setName, &m.posterPath, &m.backdropPath); err != nil {
			_ = rows.Close()
			return err
		}
		if _, exists := groups[setID]; !exists {
			setOrder = append(setOrder, setID)
		}
		groups[setID] = append(groups[setID], m)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return err
	}
	if err := rows.Close(); err != nil {
		return err
	}

	// Load existing tmdb_set collections so we can preserve custom art and prune stale sets.
	existingRows, err := tx.Query(`SELECT id, poster_path, backdrop_path FROM media_collections WHERE kind='tmdb_set'`)
	if err != nil {
		return err
	}
	type existingArt struct {
		poster, backdrop string
	}
	existingSets := make(map[string]existingArt)
	for existingRows.Next() {
		var cid string
		var art existingArt
		if err := existingRows.Scan(&cid, &art.poster, &art.backdrop); err != nil {
			_ = existingRows.Close()
			return err
		}
		existingSets[cid] = art
	}
	if err := existingRows.Err(); err != nil {
		_ = existingRows.Close()
		return err
	}
	if err := existingRows.Close(); err != nil {
		return err
	}

	upsertColStmt, err := tx.Prepare(`INSERT INTO media_collections
		(id, name, kind, tmdb_set_id, rule_json, poster_path, backdrop_path, overview, updated_at)
		VALUES (?,?,'tmdb_set',?,'{}',?,?,'',?)
		ON CONFLICT(id) DO UPDATE SET
			name=excluded.name,
			tmdb_set_id=excluded.tmdb_set_id,
			poster_path=CASE WHEN media_collections.poster_path != '' THEN media_collections.poster_path ELSE excluded.poster_path END,
			backdrop_path=CASE WHEN media_collections.backdrop_path != '' THEN media_collections.backdrop_path ELSE excluded.backdrop_path END,
			updated_at=excluded.updated_at`)
	if err != nil {
		return err
	}
	defer upsertColStmt.Close()

	delItemsStmt, err := tx.Prepare(`DELETE FROM media_collection_items WHERE collection_id=?`)
	if err != nil {
		return err
	}
	defer delItemsStmt.Close()

	insItemStmt, err := tx.Prepare(`INSERT INTO media_collection_items (collection_id, item_id, sort_order) VALUES (?,?,?)`)
	if err != nil {
		return err
	}
	defer insItemStmt.Close()

	now := time.Now().UTC()
	activeColIDs := make(map[string]struct{})
	for _, setID := range setOrder {
		members := groups[setID]
		if len(members) < 2 {
			continue
		}
		colID := "tmdb-set-" + setID
		activeColIDs[colID] = struct{}{}

		name := ""
		poster := existingSets[colID].poster
		backdrop := existingSets[colID].backdrop
		for _, m := range members {
			if name == "" && strings.TrimSpace(m.setName) != "" {
				name = strings.TrimSpace(m.setName)
			}
			if poster == "" && m.posterPath != "" {
				poster = m.posterPath
			}
			if backdrop == "" && m.backdropPath != "" {
				backdrop = m.backdropPath
			}
		}
		if name == "" {
			name = "TMDB Collection " + setID
		}

		if _, err := upsertColStmt.Exec(colID, name, setID, poster, backdrop, now); err != nil {
			return err
		}
		if _, err := delItemsStmt.Exec(colID); err != nil {
			return err
		}
		for idx, m := range members {
			if _, err := insItemStmt.Exec(colID, m.itemID, idx); err != nil {
				return err
			}
		}
	}

	for colID := range existingSets {
		if _, keep := activeColIDs[colID]; keep {
			continue
		}
		if _, err := delItemsStmt.Exec(colID); err != nil {
			return err
		}
		if _, err := tx.Exec(`DELETE FROM media_collections WHERE id=?`, colID); err != nil {
			return err
		}
	}

	return s.commitMediaTx(tx)
}

// ---------- Disk Cleanup Logs ----------

// SaveDiskCleanupReport persists a Disk Space Guard cleanup run and retains only the latest 200 logs.
func (s *Store) SaveDiskCleanupReport(report *model.DiskCleanupReport) error {
	if report == nil || strings.TrimSpace(report.ID) == "" {
		return errors.New("disk cleanup report or id is empty")
	}
	report.ID = strings.TrimSpace(report.ID)
	if strings.TrimSpace(report.Trigger) == "" {
		report.Trigger = "auto"
	}
	createdAt := report.FinishedAt
	if createdAt.IsZero() {
		createdAt = report.StartedAt
	}
	if createdAt.IsZero() {
		createdAt = time.Now().UTC()
	} else {
		createdAt = createdAt.UTC()
	}

	raw, err := json.Marshal(report)
	if err != nil {
		return err
	}

	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.Exec(`INSERT INTO disk_cleanup_logs (
		id, trigger, dry_run, total_freed_bytes, deleted_count, skipped_count,
		error_count, circuit_triggered, summary, report_json, created_at
	) VALUES (?,?,?,?,?,?,?,?,?,?,?)
	ON CONFLICT(id) DO UPDATE SET
		trigger=excluded.trigger,
		dry_run=excluded.dry_run,
		total_freed_bytes=excluded.total_freed_bytes,
		deleted_count=excluded.deleted_count,
		skipped_count=excluded.skipped_count,
		error_count=excluded.error_count,
		circuit_triggered=excluded.circuit_triggered,
		summary=excluded.summary,
		report_json=excluded.report_json,
		created_at=excluded.created_at`,
		report.ID, report.Trigger, boolToInt(report.DryRun),
		report.TotalFreedBytes, report.DeletedCount, report.SkippedCount,
		report.ErrorCount, boolToInt(report.CircuitTriggered),
		report.Summary, string(raw), createdAt,
	); err != nil {
		return err
	}

	if _, err := tx.Exec(`DELETE FROM disk_cleanup_logs
		WHERE id NOT IN (
			SELECT id FROM disk_cleanup_logs ORDER BY created_at DESC, id DESC LIMIT ?
		)`, diskCleanupLogRetention); err != nil {
		return err
	}
	return tx.Commit()
}

// ListDiskCleanupReports returns the most recent disk cleanup audit reports.
func (s *Store) ListDiskCleanupReports(limit int) ([]model.DiskCleanupReport, error) {
	if limit <= 0 {
		limit = 50
	}
	rows, err := s.readDB.Query(`SELECT report_json FROM disk_cleanup_logs ORDER BY created_at DESC, id DESC LIMIT ?`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([]model.DiskCleanupReport, 0)
	for rows.Next() {
		var raw string
		if err := rows.Scan(&raw); err != nil {
			return nil, err
		}
		var rep model.DiskCleanupReport
		if err := json.Unmarshal([]byte(raw), &rep); err != nil {
			return nil, err
		}
		out = append(out, rep)
	}
	return out, rows.Err()
}

// GetDiskCleanupTotalFreed returns the sum of bytes freed by all non-dry-run disk cleanup reports.
func (s *Store) GetDiskCleanupTotalFreed() (int64, error) {
	var total int64
	err := s.readDB.QueryRow(`SELECT COALESCE(SUM(total_freed_bytes), 0) FROM disk_cleanup_logs WHERE dry_run=0`).Scan(&total)
	return total, err
}

// ---------- Internal Helpers ----------

func normalizeProfileID(profileID string) string {
	profileID = strings.TrimSpace(profileID)
	if profileID == "" {
		return defaultMediaProfileID
	}
	return profileID
}

func nullTimePtrUTC(t *time.Time) any {
	if t == nil || t.IsZero() {
		return nil
	}
	return t.UTC()
}

func timePtrFromNull(nt sql.NullTime) *time.Time {
	if !nt.Valid || nt.Time.IsZero() {
		return nil
	}
	t := nt.Time
	return &t
}

func parseSQLiteTime(v any) (time.Time, bool) {
	if v == nil {
		return time.Time{}, false
	}
	switch x := v.(type) {
	case time.Time:
		return x, !x.IsZero()
	case []byte:
		return parseSQLiteTimeString(string(x))
	case string:
		return parseSQLiteTimeString(x)
	default:
		return time.Time{}, false
	}
}

func parseSQLiteTimeString(raw string) (time.Time, bool) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return time.Time{}, false
	}
	if idx := strings.Index(s, " m="); idx > 0 {
		s = strings.TrimSpace(s[:idx])
	}
	layouts := []string{
		"2006-01-02 15:04:05.999999999 -0700 MST",
		"2006-01-02 15:04:05 -0700 MST",
		"2006-01-02 15:04:05.999999999 -0700",
		"2006-01-02 15:04:05 -0700",
		time.RFC3339Nano,
		time.RFC3339,
		"2006-01-02 15:04:05.999999999Z07:00",
		"2006-01-02 15:04:05.999999999-07:00",
		"2006-01-02 15:04:05.999999999",
		"2006-01-02 15:04:05Z07:00",
		"2006-01-02 15:04:05-07:00",
		"2006-01-02 15:04:05",
		"2006-01-02T15:04:05.999999999",
		"2006-01-02T15:04:05",
	}
	for _, layout := range layouts {
		if t, err := time.Parse(layout, s); err == nil {
			return t, true
		}
	}
	return time.Time{}, false
}

func marshalJSONArray[T any](items []T) string {
	if len(items) == 0 {
		return "[]"
	}
	b, err := json.Marshal(items)
	if err != nil {
		return "[]"
	}
	return string(b)
}

func joinCastNames(cast []model.MediaCastMember) string {
	if len(cast) == 0 {
		return ""
	}
	names := make([]string, 0, len(cast))
	for _, c := range cast {
		if n := strings.TrimSpace(c.Name); n != "" {
			names = append(names, n)
		}
	}
	return strings.Join(names, " ")
}

func resolutionFromFile(width, height int, versionLabel string) string {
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

func placeholders(n int) string {
	if n <= 0 {
		return ""
	}
	return strings.Repeat("?,", n-1) + "?"
}

func stringSliceToAny(ss []string) []any {
	out := make([]any, len(ss))
	for i, s := range ss {
		out[i] = s
	}
	return out
}

func mapKeys(m map[string]struct{}) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

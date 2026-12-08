package store

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
	"unicode"
	"unicode/utf8"

	_ "modernc.org/sqlite"

	"velabox/internal/model"
)

const (
	// maxRetainedNonSuccessOrgRecords caps non-success non-exists audit rows in organize_records
	// so historical retry storms can never bloat velabox.db or slow backups/queries.
	maxRetainedNonSuccessOrgRecords = 5000
	startupOrgBloatTrimThreshold    = 10000
	startupVacuumFreelistThreshold  = 10000
)

// Store wraps SQLite persistence for all VelaBox modules.
// Writes are serialized through db (MaxOpenConns=1, _txlock=immediate) while
// concurrent reads execute on readDB (query_only=ON) without blocking behind writes.
type Store struct {
	db              *sql.DB
	readDB          *sql.DB
	dbPath          string
	cacheWrites     atomic.Uint64
	mediaWriteGen   atomic.Uint64
	catalogWriteGen atomic.Uint64
	watchWriteGen   atomic.Uint64
}

// MediaWriteGen returns a monotonically increasing generation number incremented
// after every successful write to VelaCinema media_* tables.
func (s *Store) MediaWriteGen() uint64 {
	if s == nil {
		return 0
	}
	return s.mediaWriteGen.Load()
}

// CatalogWriteGen increments only when media_libraries, media_items, media_files,
// media_collections, or media_profiles change (unaffected by watch progress writes).
func (s *Store) CatalogWriteGen() uint64 {
	if s == nil {
		return 0
	}
	return s.catalogWriteGen.Load()
}

// WatchWriteGen increments when media_watch_state rows change.
func (s *Store) WatchWriteGen() uint64 {
	if s == nil {
		return 0
	}
	return s.watchWriteGen.Load()
}

func (s *Store) bumpMediaWriteGen() {
	if s != nil {
		s.catalogWriteGen.Add(1)
		s.mediaWriteGen.Add(1)
	}
}

func (s *Store) bumpWatchWriteGen() {
	if s != nil {
		s.watchWriteGen.Add(1)
		s.mediaWriteGen.Add(1)
	}
}

func (s *Store) commitMediaTx(tx *sql.Tx) error {
	if err := tx.Commit(); err != nil {
		return err
	}
	s.bumpMediaWriteGen()
	return nil
}

func (s *Store) commitWatchTx(tx *sql.Tx) error {
	if err := tx.Commit(); err != nil {
		return err
	}
	s.bumpWatchWriteGen()
	return nil
}

// Open initializes the SQLite database (WAL mode, split read/write pools) and creates schema tables.
func Open(dbPath string) (*Store, error) {
	if dbPath == "" {
		return nil, errors.New("empty db path")
	}
	if err := os.MkdirAll(filepath.Dir(dbPath), 0o755); err != nil {
		return nil, fmt.Errorf("create db dir: %w", err)
	}
	writerDSN := sqliteWriterDSN(dbPath)
	db, err := sql.Open("sqlite", writerDSN)
	if err != nil {
		return nil, fmt.Errorf("open sqlite writer: %w", err)
	}
	// Single writer pool with IMMEDIATE transactions avoids SQLITE_BUSY write lock upgrades.
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	if err := db.Ping(); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("ping sqlite writer: %w", err)
	}
	s := &Store{db: db, dbPath: dbPath}
	if err := s.migrate(); err != nil {
		_ = db.Close()
		return nil, err
	}

	readerDSN := sqliteReaderDSN(dbPath)
	readDB, err := sql.Open("sqlite", readerDSN)
	if err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("open sqlite reader: %w", err)
	}
	readConns := min(4, max(2, runtime.NumCPU()/2))
	readDB.SetMaxOpenConns(readConns)
	readDB.SetMaxIdleConns(readConns)
	readDB.SetConnMaxIdleTime(5 * time.Minute)
	if err := readDB.Ping(); err != nil {
		_ = readDB.Close()
		_ = db.Close()
		return nil, fmt.Errorf("ping sqlite reader: %w", err)
	}
	s.readDB = readDB
	return s, nil
}

// Close closes both the reader and writer database pools, running a best-effort
// PRAGMA optimize and WAL truncate checkpoint before closing the writer pool.
func (s *Store) Close() error {
	if s == nil {
		return nil
	}
	var readErr, writeErr error
	if s.readDB != nil {
		readErr = s.readDB.Close()
	}
	if s.db != nil {
		_, _ = s.db.Exec(`PRAGMA optimize`)
		var busy, logFrames, ckptFrames int
		_ = s.db.QueryRow(`PRAGMA wal_checkpoint(TRUNCATE)`).Scan(&busy, &logFrames, &ckptFrames)
		writeErr = s.db.Close()
	}
	return errors.Join(readErr, writeErr)
}

// DBPath returns the SQLite database path.
func (s *Store) DBPath() string {
	return s.dbPath
}

func (s *Store) migrate() error {
	stmts := []string{
		`CREATE TABLE IF NOT EXISTS brush_tasks (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			name TEXT NOT NULL,
			source_type TEXT NOT NULL DEFAULT 'rss',
			rss_url TEXT NOT NULL DEFAULT '',
			categories_json TEXT NOT NULL DEFAULT '[]',
			interval_min INTEGER NOT NULL DEFAULT 10,
			save_path TEXT NOT NULL DEFAULT '',
			category TEXT NOT NULL DEFAULT '',
			tags TEXT NOT NULL DEFAULT '',
			state TEXT NOT NULL DEFAULT 'Y',
			rule_json TEXT NOT NULL DEFAULT '{}',
			fraction_rule_json TEXT NOT NULL DEFAULT '{}',
			remove_rule_json TEXT NOT NULL DEFAULT '{}',
			download_count INTEGER NOT NULL DEFAULT 0,
			remove_count INTEGER NOT NULL DEFAULT 0,
			download_bytes INTEGER NOT NULL DEFAULT 0,
			upload_bytes INTEGER NOT NULL DEFAULT 0,
			updated_at DATETIME NOT NULL
		);`,
		`CREATE TABLE IF NOT EXISTS brush_torrents (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			task_id INTEGER NOT NULL,
			mteam_id TEXT NOT NULL DEFAULT '',
			title TEXT NOT NULL DEFAULT '',
			size INTEGER NOT NULL DEFAULT 0,
			enclosure TEXT NOT NULL DEFAULT '',
			hash TEXT NOT NULL DEFAULT '',
			free_deadline TEXT NOT NULL DEFAULT '',
			speed_limited INTEGER NOT NULL DEFAULT 0,
			removed INTEGER NOT NULL DEFAULT 0,
			uploaded INTEGER NOT NULL DEFAULT 0,
			downloaded INTEGER NOT NULL DEFAULT 0,
			created_at DATETIME NOT NULL,
			updated_at DATETIME NOT NULL
		);`,
		`CREATE INDEX IF NOT EXISTS idx_brush_torrents_enclosure ON brush_torrents(enclosure);`,
		`CREATE INDEX IF NOT EXISTS idx_brush_torrents_mteam ON brush_torrents(mteam_id);`,
		`CREATE INDEX IF NOT EXISTS idx_brush_torrents_removed_id ON brush_torrents(removed, id DESC);`,
		`CREATE INDEX IF NOT EXISTS idx_brush_torrents_task_removed_id ON brush_torrents(task_id, removed, id DESC);`,
		`CREATE INDEX IF NOT EXISTS idx_brush_torrents_task_id ON brush_torrents(task_id, id DESC);`,
		`CREATE INDEX IF NOT EXISTS idx_brush_torrents_removed_upd ON brush_torrents(updated_at) WHERE removed=1;`,

		`CREATE TABLE IF NOT EXISTS download_tasks (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			hash TEXT NOT NULL UNIQUE,
			name TEXT NOT NULL DEFAULT '',
			source TEXT NOT NULL DEFAULT 'external',
			media_type TEXT NOT NULL DEFAULT 'other',
			title TEXT NOT NULL DEFAULT '',
			year TEXT NOT NULL DEFAULT '',
			tmdb_id TEXT NOT NULL DEFAULT '',
			douban_id TEXT NOT NULL DEFAULT '',
			season INTEGER NOT NULL DEFAULT 0,
			episodes TEXT NOT NULL DEFAULT '',
			category TEXT NOT NULL DEFAULT '',
			tags TEXT NOT NULL DEFAULT '',
			save_path TEXT NOT NULL DEFAULT '',
			content_path TEXT NOT NULL DEFAULT '',
			size INTEGER NOT NULL DEFAULT 0,
			progress REAL NOT NULL DEFAULT 0,
			state TEXT NOT NULL DEFAULT '',
			ratio REAL NOT NULL DEFAULT 0,
			uploaded INTEGER NOT NULL DEFAULT 0,
			downloaded INTEGER NOT NULL DEFAULT 0,
			organized INTEGER NOT NULL DEFAULT 0,
			protected INTEGER NOT NULL DEFAULT 0,
			organize_error TEXT NOT NULL DEFAULT '',
			organize_retry_count INTEGER NOT NULL DEFAULT 0,
			organize_next_retry_at DATETIME,
			created_at DATETIME NOT NULL,
			updated_at DATETIME NOT NULL
		);`,
		`CREATE INDEX IF NOT EXISTS idx_download_tasks_lower_hash ON download_tasks(LOWER(hash), protected, organized, progress);`,
		`CREATE INDEX IF NOT EXISTS idx_download_tasks_updated ON download_tasks(updated_at DESC, id DESC);`,
		`CREATE INDEX IF NOT EXISTS idx_download_tasks_org_updated ON download_tasks(organized, updated_at DESC, id DESC);`,
		`CREATE INDEX IF NOT EXISTS idx_download_tasks_pending_org ON download_tasks(updated_at ASC, hash) WHERE organized=0 AND progress >= 0.9999 AND LOWER(source) != 'brush' AND state != 'removed';`,
		`CREATE INDEX IF NOT EXISTS idx_download_tasks_active_prune ON download_tasks(hash, state, created_at) WHERE state != 'removed';`,
		`CREATE INDEX IF NOT EXISTS idx_download_tasks_protected ON download_tasks(LOWER(hash)) WHERE protected=1;`,
		`CREATE INDEX IF NOT EXISTS idx_download_tasks_removed_upd ON download_tasks(updated_at) WHERE state='removed';`,
		`CREATE INDEX IF NOT EXISTS idx_download_tasks_nonbrush ON download_tasks(hash) WHERE state != 'removed' AND (protected=1 OR source IN ('subscribe','manual'));`,

		`CREATE TABLE IF NOT EXISTS subscriptions (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			title TEXT NOT NULL,
			original_title TEXT NOT NULL DEFAULT '',
			year TEXT NOT NULL DEFAULT '',
			media_type TEXT NOT NULL DEFAULT 'movie',
			douban_id TEXT NOT NULL DEFAULT '',
			tmdb_id TEXT NOT NULL DEFAULT '',
			imdb_id TEXT NOT NULL DEFAULT '',
			season INTEGER NOT NULL DEFAULT 0,
			total_episodes INTEGER NOT NULL DEFAULT 0,
			start_episode INTEGER NOT NULL DEFAULT 1,
			missing_episodes_json TEXT NOT NULL DEFAULT '[]',
			search_keyword TEXT NOT NULL DEFAULT '',
			resolution TEXT NOT NULL DEFAULT '',
			quality TEXT NOT NULL DEFAULT '',
			include_regex TEXT NOT NULL DEFAULT '',
			exclude_regex TEXT NOT NULL DEFAULT '',
			prefer_free INTEGER NOT NULL DEFAULT 1,
			state TEXT NOT NULL DEFAULT 'active',
			source TEXT NOT NULL DEFAULT 'manual',
			poster_url TEXT NOT NULL DEFAULT '',
			last_searched_at DATETIME,
			created_at DATETIME NOT NULL,
			updated_at DATETIME NOT NULL
		);`,
		`CREATE INDEX IF NOT EXISTS idx_subscriptions_douban ON subscriptions(douban_id);`,
		`CREATE INDEX IF NOT EXISTS idx_subscriptions_state_updated ON subscriptions(state, updated_at DESC, id DESC);`,
		`CREATE INDEX IF NOT EXISTS idx_subscriptions_updated ON subscriptions(updated_at DESC, id DESC);`,

		`CREATE TABLE IF NOT EXISTS douban_sync_history (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			douban_id TEXT NOT NULL,
			user_id TEXT NOT NULL DEFAULT '',
			interest_type TEXT NOT NULL DEFAULT '',
			title TEXT NOT NULL DEFAULT '',
			year TEXT NOT NULL DEFAULT '',
			media_type TEXT NOT NULL DEFAULT '',
			action TEXT NOT NULL DEFAULT '',
			synced_at DATETIME NOT NULL,
			UNIQUE(douban_id, user_id, interest_type)
		);`,
		`CREATE INDEX IF NOT EXISTS idx_douban_sync_user_type ON douban_sync_history(user_id, interest_type, douban_id);`,

		`CREATE TABLE IF NOT EXISTS emby_items (
			id TEXT PRIMARY KEY,
			name TEXT NOT NULL DEFAULT '',
			original_title TEXT NOT NULL DEFAULT '',
			item_type TEXT NOT NULL DEFAULT '',
			year TEXT NOT NULL DEFAULT '',
			tmdb_id TEXT NOT NULL DEFAULT '',
			imdb_id TEXT NOT NULL DEFAULT '',
			path TEXT NOT NULL DEFAULT '',
			library_name TEXT NOT NULL DEFAULT '',
			episodes_json TEXT NOT NULL DEFAULT '[]',
			updated_at DATETIME NOT NULL
		);`,
		`CREATE INDEX IF NOT EXISTS idx_emby_items_name ON emby_items(name, year);`,
		`CREATE INDEX IF NOT EXISTS idx_emby_items_tmdb ON emby_items(tmdb_id);`,
		`CREATE INDEX IF NOT EXISTS idx_emby_items_type_name ON emby_items(item_type, name ASC, id ASC);`,
		`CREATE INDEX IF NOT EXISTS idx_emby_items_name_id ON emby_items(name ASC, id ASC);`,

		`CREATE TABLE IF NOT EXISTS organize_records (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			run_id TEXT NOT NULL DEFAULT '',
			source_type TEXT NOT NULL DEFAULT '',
			torrent_hash TEXT NOT NULL DEFAULT '',
			source_path TEXT NOT NULL DEFAULT '',
			target_path TEXT NOT NULL DEFAULT '',
			quarantine_path TEXT NOT NULL DEFAULT '',
			transfer_mode TEXT NOT NULL DEFAULT '',
			media_type TEXT NOT NULL DEFAULT '',
			title TEXT NOT NULL DEFAULT '',
			year TEXT NOT NULL DEFAULT '',
			tmdb_id TEXT NOT NULL DEFAULT '',
			season INTEGER NOT NULL DEFAULT 0,
			episode INTEGER NOT NULL DEFAULT 0,
			secondary_category TEXT NOT NULL DEFAULT '',
			used_ai INTEGER NOT NULL DEFAULT 0,
			ai_confidence REAL NOT NULL DEFAULT 0,
			status TEXT NOT NULL DEFAULT '',
			message TEXT NOT NULL DEFAULT '',
			file_size INTEGER NOT NULL DEFAULT 0,
			created_at DATETIME NOT NULL
		);`,
		`CREATE INDEX IF NOT EXISTS idx_organize_records_source_mode ON organize_records(source_path, status, transfer_mode);`,
		`CREATE INDEX IF NOT EXISTS idx_organize_records_lower_hash ON organize_records(LOWER(torrent_hash)) WHERE torrent_hash != '';`,
		`CREATE INDEX IF NOT EXISTS idx_organize_records_status_id ON organize_records(status, id DESC);`,
		`CREATE INDEX IF NOT EXISTS idx_organize_records_nonsucc_cr ON organize_records(created_at) WHERE status != 'success';`,

		// Dedicated compact idempotency ledger decoupled from the wide organize_records audit table.
		`CREATE TABLE IF NOT EXISTS organized_sources (
			source_path TEXT PRIMARY KEY,
			target_path TEXT NOT NULL DEFAULT '',
			transfer_mode TEXT NOT NULL DEFAULT '',
			organized_at DATETIME NOT NULL
		);`,

		`CREATE TABLE IF NOT EXISTS organize_failures (
			source_path TEXT PRIMARY KEY,
			source_type TEXT NOT NULL DEFAULT '',
			torrent_hash TEXT NOT NULL DEFAULT '',
			status TEXT NOT NULL DEFAULT 'failed',
			message TEXT NOT NULL DEFAULT '',
			attempts INTEGER NOT NULL DEFAULT 1,
			permanent INTEGER NOT NULL DEFAULT 0,
			last_failed_at DATETIME NOT NULL,
			next_retry_at DATETIME
		);`,
		`CREATE INDEX IF NOT EXISTS idx_organize_failures_hash ON organize_failures(LOWER(torrent_hash));`,

		`CREATE TABLE IF NOT EXISTS subscription_downloads (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			subscription_id INTEGER NOT NULL DEFAULT 0,
			title TEXT NOT NULL DEFAULT '',
			original_title TEXT NOT NULL DEFAULT '',
			year TEXT NOT NULL DEFAULT '',
			media_type TEXT NOT NULL DEFAULT 'movie',
			tmdb_id TEXT NOT NULL DEFAULT '',
			douban_id TEXT NOT NULL DEFAULT '',
			season INTEGER NOT NULL DEFAULT 0,
			total_episodes INTEGER NOT NULL DEFAULT 0,
			episodes TEXT NOT NULL DEFAULT '',
			torrent_id TEXT NOT NULL DEFAULT '',
			torrent_title TEXT NOT NULL DEFAULT '',
			torrent_size INTEGER NOT NULL DEFAULT 0,
			torrent_hash TEXT NOT NULL DEFAULT '',
			site TEXT NOT NULL DEFAULT 'M-Team',
			status TEXT NOT NULL DEFAULT 'downloading',
			source TEXT NOT NULL DEFAULT 'subscribe',
			note TEXT NOT NULL DEFAULT '',
			downloaded_at DATETIME NOT NULL,
			completed_at DATETIME,
			updated_at DATETIME NOT NULL
		);`,
		`CREATE INDEX IF NOT EXISTS idx_sub_downloads_sub ON subscription_downloads(subscription_id);`,
		`CREATE INDEX IF NOT EXISTS idx_sub_downloads_status ON subscription_downloads(status, downloaded_at);`,
		`CREATE INDEX IF NOT EXISTS idx_sub_downloads_lower_hash ON subscription_downloads(LOWER(torrent_hash), status);`,
		`CREATE INDEX IF NOT EXISTS idx_sub_downloads_sort ON subscription_downloads(COALESCE(completed_at, downloaded_at) DESC, id DESC);`,

		`CREATE TABLE IF NOT EXISTS kv_cache (
			key TEXT PRIMARY KEY,
			value TEXT NOT NULL,
			expires_at DATETIME NOT NULL
		);`,
		`CREATE INDEX IF NOT EXISTS idx_kv_cache_expires ON kv_cache(expires_at);`,

		`CREATE TABLE IF NOT EXISTS emby_audit_reports (
			id TEXT PRIMARY KEY,
			created_at DATETIME NOT NULL,
			report_json TEXT NOT NULL,
			etag TEXT NOT NULL DEFAULT ''
		);`,

		// Built-in Media Center (VelaCinema) tables
		`CREATE TABLE IF NOT EXISTS media_libraries (
			id TEXT PRIMARY KEY,
			name TEXT NOT NULL,
			media_type TEXT NOT NULL DEFAULT 'mixed',
			paths_json TEXT NOT NULL DEFAULT '[]',
			enabled INTEGER NOT NULL DEFAULT 1,
			write_nfo INTEGER NOT NULL DEFAULT 1,
			last_scanned_at DATETIME,
			created_at DATETIME NOT NULL,
			updated_at DATETIME NOT NULL
		);`,
		`CREATE TABLE IF NOT EXISTS media_items (
			id TEXT PRIMARY KEY,
			library_id TEXT NOT NULL,
			parent_id TEXT NOT NULL DEFAULT '',
			series_id TEXT NOT NULL DEFAULT '',
			item_type TEXT NOT NULL,
			title TEXT NOT NULL,
			original_title TEXT NOT NULL DEFAULT '',
			sort_title TEXT NOT NULL DEFAULT '',
			year TEXT NOT NULL DEFAULT '',
			release_date TEXT NOT NULL DEFAULT '',
			season_number INTEGER NOT NULL DEFAULT 0,
			episode_number INTEGER NOT NULL DEFAULT 0,
			tmdb_id TEXT NOT NULL DEFAULT '',
			imdb_id TEXT NOT NULL DEFAULT '',
			douban_id TEXT NOT NULL DEFAULT '',
			overview TEXT NOT NULL DEFAULT '',
			tagline TEXT NOT NULL DEFAULT '',
			rating REAL NOT NULL DEFAULT 0,
			genres_json TEXT NOT NULL DEFAULT '[]',
			tags_json TEXT NOT NULL DEFAULT '[]',
			cast_json TEXT NOT NULL DEFAULT '[]',
			status TEXT NOT NULL DEFAULT '',
			poster_path TEXT NOT NULL DEFAULT '',
			backdrop_path TEXT NOT NULL DEFAULT '',
			logo_path TEXT NOT NULL DEFAULT '',
			still_path TEXT NOT NULL DEFAULT '',
			dir_path TEXT NOT NULL DEFAULT '',
			collection_tmdb_id TEXT NOT NULL DEFAULT '',
			collection_name TEXT NOT NULL DEFAULT '',
			added_at DATETIME NOT NULL,
			updated_at DATETIME NOT NULL
		);`,
		`CREATE INDEX IF NOT EXISTS idx_media_items_lib_type ON media_items(library_id, item_type, added_at DESC);`,
		`CREATE INDEX IF NOT EXISTS idx_media_items_type_added ON media_items(item_type, added_at DESC, id);`,
		`CREATE INDEX IF NOT EXISTS idx_media_items_parent ON media_items(parent_id, season_number, episode_number);`,
		`CREATE INDEX IF NOT EXISTS idx_media_items_series_se ON media_items(series_id, season_number, episode_number) WHERE item_type='episode';`,
		`CREATE INDEX IF NOT EXISTS idx_media_items_ep_series_added ON media_items(series_id, added_at DESC, id) WHERE item_type='episode' AND series_id != '';`,
		`CREATE INDEX IF NOT EXISTS idx_media_items_tmdb ON media_items(item_type, tmdb_id) WHERE tmdb_id != '';`,
		`CREATE INDEX IF NOT EXISTS idx_media_items_rating ON media_items(item_type, rating DESC);`,
		`CREATE INDEX IF NOT EXISTS idx_media_items_collection ON media_items(collection_tmdb_id) WHERE collection_tmdb_id != '';`,
		`CREATE INDEX IF NOT EXISTS idx_media_items_dir_type ON media_items(dir_path, item_type) WHERE dir_path != '';`,
		`CREATE INDEX IF NOT EXISTS idx_media_items_lower_title ON media_items(item_type, LOWER(title));`,
		`CREATE INDEX IF NOT EXISTS idx_media_items_lower_orig_title ON media_items(item_type, LOWER(original_title));`,

		`CREATE TABLE IF NOT EXISTS media_files (
			id TEXT PRIMARY KEY,
			item_id TEXT NOT NULL,
			path TEXT NOT NULL UNIQUE,
			size INTEGER NOT NULL DEFAULT 0,
			mtime INTEGER NOT NULL DEFAULT 0,
			dev INTEGER NOT NULL DEFAULT 0,
			ino INTEGER NOT NULL DEFAULT 0,
			version_label TEXT NOT NULL DEFAULT '',
			edition TEXT NOT NULL DEFAULT '',
			container TEXT NOT NULL DEFAULT '',
			video_codec TEXT NOT NULL DEFAULT '',
			width INTEGER NOT NULL DEFAULT 0,
			height INTEGER NOT NULL DEFAULT 0,
			hdr_type TEXT NOT NULL DEFAULT '',
			audio_codec TEXT NOT NULL DEFAULT '',
			audio_channels INTEGER NOT NULL DEFAULT 0,
			duration_ms INTEGER NOT NULL DEFAULT 0,
			bitrate INTEGER NOT NULL DEFAULT 0,
			streams_json TEXT NOT NULL DEFAULT '[]',
			chapters_json TEXT NOT NULL DEFAULT '[]',
			probe_source TEXT NOT NULL DEFAULT '',
			probed_at DATETIME,
			missing INTEGER NOT NULL DEFAULT 0,
			updated_at DATETIME NOT NULL
		);`,
		`CREATE INDEX IF NOT EXISTS idx_media_files_item ON media_files(item_id, missing, size DESC);`,
		`CREATE INDEX IF NOT EXISTS idx_media_files_missing_item ON media_files(item_id) WHERE missing = 1;`,
		`CREATE INDEX IF NOT EXISTS idx_media_files_missing_size ON media_files(missing, size);`,

		`CREATE TABLE IF NOT EXISTS media_subtitles (
			id TEXT PRIMARY KEY,
			file_id TEXT NOT NULL,
			source TEXT NOT NULL DEFAULT 'external',
			stream_index INTEGER NOT NULL DEFAULT -1,
			path TEXT NOT NULL DEFAULT '',
			format TEXT NOT NULL DEFAULT '',
			language TEXT NOT NULL DEFAULT '',
			title TEXT NOT NULL DEFAULT '',
			is_default INTEGER NOT NULL DEFAULT 0,
			is_forced INTEGER NOT NULL DEFAULT 0
		);`,
		`CREATE INDEX IF NOT EXISTS idx_media_subtitles_file ON media_subtitles(file_id);`,

		`CREATE TABLE IF NOT EXISTS media_profiles (
			id TEXT PRIMARY KEY,
			name TEXT NOT NULL,
			avatar TEXT NOT NULL DEFAULT '',
			is_kids INTEGER NOT NULL DEFAULT 0,
			created_at DATETIME NOT NULL
		);`,
		`CREATE TABLE IF NOT EXISTS media_watch_state (
			profile_id TEXT NOT NULL,
			item_id TEXT NOT NULL,
			file_id TEXT NOT NULL DEFAULT '',
			position_ms INTEGER NOT NULL DEFAULT 0,
			duration_ms INTEGER NOT NULL DEFAULT 0,
			watched INTEGER NOT NULL DEFAULT 0,
			play_count INTEGER NOT NULL DEFAULT 0,
			in_watchlist INTEGER NOT NULL DEFAULT 0,
			favorited INTEGER NOT NULL DEFAULT 0,
			keep_forever INTEGER NOT NULL DEFAULT 0,
			last_watched_at DATETIME,
			updated_at DATETIME NOT NULL,
			PRIMARY KEY (profile_id, item_id)
		);`,
		`CREATE INDEX IF NOT EXISTS idx_media_watch_continue ON media_watch_state(profile_id, watched, position_ms, last_watched_at DESC);`,
		`CREATE INDEX IF NOT EXISTS idx_media_watch_flags ON media_watch_state(profile_id, in_watchlist, favorited, keep_forever);`,
		`CREATE INDEX IF NOT EXISTS idx_media_watch_item ON media_watch_state(item_id);`,

		`CREATE TABLE IF NOT EXISTS media_collections (
			id TEXT PRIMARY KEY,
			name TEXT NOT NULL,
			kind TEXT NOT NULL DEFAULT 'manual',
			tmdb_set_id TEXT NOT NULL DEFAULT '',
			rule_json TEXT NOT NULL DEFAULT '{}',
			poster_path TEXT NOT NULL DEFAULT '',
			backdrop_path TEXT NOT NULL DEFAULT '',
			overview TEXT NOT NULL DEFAULT '',
			updated_at DATETIME NOT NULL
		);`,
		`CREATE TABLE IF NOT EXISTS media_collection_items (
			collection_id TEXT NOT NULL,
			item_id TEXT NOT NULL,
			sort_order INTEGER NOT NULL DEFAULT 0,
			PRIMARY KEY (collection_id, item_id)
		);`,
		`CREATE TABLE IF NOT EXISTS media_markers (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			item_id TEXT NOT NULL,
			kind TEXT NOT NULL,
			start_ms INTEGER NOT NULL,
			end_ms INTEGER NOT NULL,
			source TEXT NOT NULL DEFAULT 'chapter'
		);`,
		`CREATE INDEX IF NOT EXISTS idx_media_markers_item ON media_markers(item_id, kind);`,

		`CREATE VIRTUAL TABLE IF NOT EXISTS media_fts USING fts5(
			item_id UNINDEXED,
			title,
			original_title,
			genres,
			tags,
			cast_names,
			tokenize='trigram'
		);`,

		// Disk Space Guard cleanup audit logs (retains latest 200 runs)
		`CREATE TABLE IF NOT EXISTS disk_cleanup_logs (
			id TEXT PRIMARY KEY,
			trigger TEXT NOT NULL DEFAULT 'auto',
			dry_run INTEGER NOT NULL DEFAULT 0,
			total_freed_bytes INTEGER NOT NULL DEFAULT 0,
			deleted_count INTEGER NOT NULL DEFAULT 0,
			skipped_count INTEGER NOT NULL DEFAULT 0,
			error_count INTEGER NOT NULL DEFAULT 0,
			circuit_triggered INTEGER NOT NULL DEFAULT 0,
			summary TEXT NOT NULL DEFAULT '',
			report_json TEXT NOT NULL,
			created_at DATETIME NOT NULL
		);`,
		`CREATE INDEX IF NOT EXISTS idx_disk_cleanup_logs_created ON disk_cleanup_logs(created_at DESC);`,
	}
	for _, stmt := range stmts {
		if _, err := s.db.Exec(stmt); err != nil {
			return fmt.Errorf("migrate stmt failed: %w", err)
		}
	}

	// Idempotent schema migrations for existing SQLite databases.
	subCols := []struct {
		name string
		def  string
	}{
		{"last_search_status", "TEXT NOT NULL DEFAULT ''"},
		{"last_search_message", "TEXT NOT NULL DEFAULT ''"},
		{"last_candidates", "INTEGER NOT NULL DEFAULT 0"},
		{"last_matched", "INTEGER NOT NULL DEFAULT 0"},
		{"completed_at", "DATETIME"},
		{"note", "TEXT NOT NULL DEFAULT ''"},
	}
	for _, col := range subCols {
		if err := s.ensureColumnExists("subscriptions", col.name, col.def); err != nil {
			return fmt.Errorf("migrate subscriptions.%s: %w", col.name, err)
		}
	}

	embyCols := []struct {
		name string
		def  string
	}{
		{"tags_json", "TEXT NOT NULL DEFAULT '[]'"},
		{"genres_json", "TEXT NOT NULL DEFAULT '[]'"},
		{"status", "TEXT NOT NULL DEFAULT ''"},
	}
	for _, col := range embyCols {
		if err := s.ensureColumnExists("emby_items", col.name, col.def); err != nil {
			return fmt.Errorf("migrate emby_items.%s: %w", col.name, err)
		}
	}

	if err := s.ensureColumnExists("emby_audit_reports", "etag", "TEXT NOT NULL DEFAULT ''"); err != nil {
		return fmt.Errorf("migrate emby_audit_reports.etag: %w", err)
	}

	dlCols := []struct {
		name string
		def  string
	}{
		{"organize_retry_count", "INTEGER NOT NULL DEFAULT 0"},
		{"organize_next_retry_at", "DATETIME"},
	}
	for _, col := range dlCols {
		if err := s.ensureColumnExists("download_tasks", col.name, col.def); err != nil {
			return fmt.Errorf("migrate download_tasks.%s: %w", col.name, err)
		}
	}
	if _, err := s.db.Exec(`CREATE INDEX IF NOT EXISTS idx_emby_audit_reports_created_etag ON emby_audit_reports(created_at DESC, etag, id);`); err != nil {
		return fmt.Errorf("migrate idx_emby_audit_reports_created_etag: %w", err)
	}

	// Drop superseded / redundant / dead indexes on existing databases.
	dropIndexes := []string{
		"idx_download_tasks_unorg_completed",
		"idx_download_tasks_state",
		"idx_brush_torrents_task",
		"idx_brush_torrents_hash",
		"idx_subscriptions_state",
		"idx_emby_audit_reports_created",
		"idx_organize_records_source",
		"idx_organize_records_hash",
		"idx_sub_downloads_hash",
		"idx_media_files_missing",
		"idx_media_watch_recent",
		"idx_media_items_dir",
	}
	for _, idx := range dropIndexes {
		if _, err := s.db.Exec(`DROP INDEX IF EXISTS ` + idx); err != nil {
			return fmt.Errorf("drop legacy index %s: %w", idx, err)
		}
	}

	if err := s.backfillOrganizedSourcesAndCompact(); err != nil {
		return fmt.Errorf("migrate organized_sources & compact: %w", err)
	}
	if err := s.ensureMediaFTSRowidsSynced(); err != nil {
		return fmt.Errorf("migrate media_fts rowid sync: %w", err)
	}
	if _, err := s.SyncMediaLatestAddedAt(); err != nil {
		return fmt.Errorf("migrate media latest added_at sync: %w", err)
	}
	return nil
}

// backfillOrganizedSourcesAndCompact populates the compact organized_sources dedup ledger from
// legacy organize_records rows, trims extreme historical failed-record bloat (>10k rows), and
// enables auto_vacuum=INCREMENTAL (reclaiming dead pages once when freelist is large).
func (s *Store) backfillOrganizedSourcesAndCompact() error {
	var ledgerCount int
	if err := s.db.QueryRow(`SELECT COUNT(1) FROM organized_sources`).Scan(&ledgerCount); err != nil {
		return err
	}
	if ledgerCount == 0 {
		if _, err := s.db.Exec(`INSERT OR IGNORE INTO organized_sources (source_path, target_path, transfer_mode, organized_at)
			SELECT source_path, target_path, transfer_mode, created_at
			FROM organize_records
			WHERE source_path != '' AND (status='success' OR (status='skipped' AND transfer_mode='exists'))
			ORDER BY id DESC`); err != nil {
			return err
		}
	}

	trimmed := false
	var nonSuccCount int
	if err := s.db.QueryRow(`SELECT COUNT(1) FROM organize_records
		WHERE status != 'success' AND NOT (status = 'skipped' AND transfer_mode = 'exists')`).Scan(&nonSuccCount); err == nil && nonSuccCount > startupOrgBloatTrimThreshold {
		if _, err := s.db.Exec(`DELETE FROM organize_records
			WHERE status != 'success' AND NOT (status = 'skipped' AND transfer_mode = 'exists')
			  AND id NOT IN (
				SELECT id FROM organize_records
				WHERE status != 'success' AND NOT (status = 'skipped' AND transfer_mode = 'exists')
				ORDER BY id DESC LIMIT ?
			  )`, maxRetainedNonSuccessOrgRecords); err != nil {
			return err
		}
		trimmed = true
	}

	var autoVac, pageCount, freelist int
	_ = s.db.QueryRow(`PRAGMA auto_vacuum`).Scan(&autoVac)
	_ = s.db.QueryRow(`PRAGMA page_count`).Scan(&pageCount)
	_ = s.db.QueryRow(`PRAGMA freelist_count`).Scan(&freelist)

	if autoVac == 0 && pageCount < 200 {
		// Fresh/tiny database: switch to INCREMENTAL auto_vacuum cheaply right away.
		_, _ = s.db.Exec(`PRAGMA auto_vacuum = INCREMENTAL`)
		_, _ = s.db.Exec(`VACUUM`)
	} else if trimmed || freelist >= startupVacuumFreelistThreshold {
		// Reclaim tens/hundreds of MiB of dead pages once and activate INCREMENTAL auto_vacuum.
		_, _ = s.db.Exec(`PRAGMA auto_vacuum = INCREMENTAL`)
		_, _ = s.db.Exec(`VACUUM`)
	}
	return nil
}

// ensureMediaFTSRowidsSynced verifies that every row in media_fts shares the exact rowid
// of its corresponding media_items row so O(log N) rowid-based FTS5 updates and deletes
// stay consistent on existing databases upgraded from auto-rowid inserts.
func (s *Store) ensureMediaFTSRowidsSynced() error {
	var itemCount, ftsCount int
	if err := s.db.QueryRow(`SELECT COUNT(1) FROM media_items`).Scan(&itemCount); err != nil {
		return err
	}
	if err := s.db.QueryRow(`SELECT COUNT(1) FROM media_fts`).Scan(&ftsCount); err != nil {
		return err
	}
	needsRebuild := itemCount != ftsCount
	if !needsRebuild && ftsCount > 0 {
		var mismatch int
		if err := s.db.QueryRow(`SELECT EXISTS(
			SELECT 1 FROM media_fts f
			LEFT JOIN media_items i ON i.rowid = f.rowid
			WHERE i.id IS NULL OR i.id != f.item_id
		)`).Scan(&mismatch); err != nil {
			return err
		}
		needsRebuild = mismatch == 1
	}
	if !needsRebuild {
		return nil
	}

	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	type ftsItem struct {
		rowID      int64
		id         string
		title      string
		origTitle  string
		genresJSON string
		tagsJSON   string
		castJSON   string
	}
	rows, err := tx.Query(`SELECT rowid, id, title, original_title, genres_json, tags_json, cast_json FROM media_items`)
	if err != nil {
		return err
	}
	var items []ftsItem
	for rows.Next() {
		var it ftsItem
		if err := rows.Scan(&it.rowID, &it.id, &it.title, &it.origTitle, &it.genresJSON, &it.tagsJSON, &it.castJSON); err != nil {
			_ = rows.Close()
			return err
		}
		items = append(items, it)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return err
	}
	if err := rows.Close(); err != nil {
		return err
	}

	if _, err := tx.Exec(`DELETE FROM media_fts`); err != nil {
		return err
	}
	if len(items) > 0 {
		stmt, err := tx.Prepare(`INSERT INTO media_fts (rowid, item_id, title, original_title, genres, tags, cast_names) VALUES (?,?,?,?,?,?,?)`)
		if err != nil {
			return err
		}
		defer stmt.Close()

		for _, it := range items {
			var genres, tags []string
			var cast []model.MediaCastMember
			_ = json.Unmarshal([]byte(it.genresJSON), &genres)
			_ = json.Unmarshal([]byte(it.tagsJSON), &tags)
			_ = json.Unmarshal([]byte(it.castJSON), &cast)
			if _, err := stmt.Exec(
				it.rowID, it.id, it.title, it.origTitle,
				strings.Join(genres, " "), strings.Join(tags, " "), joinCastNames(cast),
			); err != nil {
				return err
			}
		}
	}
	return tx.Commit()
}

func (s *Store) ensureColumnExists(table, column, colDef string) error {
	rows, err := s.db.Query(fmt.Sprintf("PRAGMA table_info(%s)", table))
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var cid int
		var name, ctype string
		var notnull, pk int
		var dflt sql.NullString
		if err := rows.Scan(&cid, &name, &ctype, &notnull, &dflt, &pk); err != nil {
			return err
		}
		if strings.EqualFold(name, column) {
			return nil
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if err := rows.Close(); err != nil {
		return err
	}
	_, err = s.db.Exec(fmt.Sprintf("ALTER TABLE %s ADD COLUMN %s %s", table, column, colDef))
	return err
}

// BackupConsistent creates a consistent SQLite backup using VACUUM INTO and prunes old backups beyond retain.
func (s *Store) BackupConsistent(ctx context.Context, backupRoot string, runID string, retain int) (string, error) {
	if retain <= 0 {
		retain = 3
	}
	// Best-effort purge of expired cache rows before snapshotting to keep backups compact.
	_, _ = s.PurgeExpiredCache()

	runDir := filepath.Join(backupRoot, runID)
	if err := os.MkdirAll(runDir, 0o700); err != nil {
		return "", fmt.Errorf("create backup dir: %w", err)
	}
	dst := filepath.Join(runDir, "velabox.db")
	escaped := strings.ReplaceAll(dst, "'", "''")

	// Open a dedicated non-query_only connection so VACUUM INTO runs concurrently on WAL
	// without blocking the serialized writer pool (s.db) or reader pool (s.readDB).
	tmpDB, err := sql.Open("sqlite", sqliteBackupDSN(s.dbPath))
	if err != nil {
		return "", fmt.Errorf("open sqlite backup conn: %w", err)
	}
	tmpDB.SetMaxOpenConns(1)
	defer tmpDB.Close()

	if _, err := tmpDB.ExecContext(ctx, fmt.Sprintf("VACUUM INTO '%s'", escaped)); err != nil {
		return "", fmt.Errorf("sqlite vacuum into backup: %w", err)
	}
	// Prune older database backups while preserving current backup and non-db audit files
	entries, err := os.ReadDir(backupRoot)
	if err == nil {
		type backupFile struct {
			path    string
			modTime time.Time
		}
		var dbs []backupFile
		for _, ent := range entries {
			if !ent.IsDir() {
				continue
			}
			p := filepath.Join(backupRoot, ent.Name(), "velabox.db")
			if fi, statErr := os.Stat(p); statErr == nil && !fi.IsDir() {
				dbs = append(dbs, backupFile{path: p, modTime: fi.ModTime()})
			}
		}
		sort.Slice(dbs, func(i, j int) bool {
			return dbs[i].modTime.After(dbs[j].modTime)
		})
		for i := retain; i < len(dbs); i++ {
			if dbs[i].path != dst {
				_ = os.Remove(dbs[i].path)
			}
		}
	}
	return dst, nil
}

// --- BrushTask CRUD ---

func (s *Store) UpsertBrushTask(t *model.BrushTask) (int64, error) {
	categories := t.Categories
	if categories == nil {
		categories = []string{}
	}
	cats, _ := json.Marshal(categories)
	rule, _ := json.Marshal(t.Rule)
	frac, _ := json.Marshal(t.FractionRule)
	rem, _ := json.Marshal(t.RemoveRule)
	now := time.Now()
	if t.State == "" {
		t.State = "Y"
	}
	if t.SourceType == "" {
		t.SourceType = "rss"
	}
	if t.IntervalMin <= 0 {
		t.IntervalMin = 10
	}
	if t.ID > 0 {
		// Preserve cumulative statistics (download_count, remove_count, download_bytes, upload_bytes)
		// when editing task configuration; stats are updated exclusively via IncrementBrushTaskStats.
		res, err := s.db.Exec(`UPDATE brush_tasks SET
			name=?, source_type=?, rss_url=?, categories_json=?, interval_min=?,
			save_path=?, category=?, tags=?, state=?, rule_json=?, fraction_rule_json=?,
			remove_rule_json=?, updated_at=?
			WHERE id=?`,
			t.Name, t.SourceType, t.RSSURL, string(cats), t.IntervalMin,
			t.SavePath, t.Category, t.Tags, t.State, string(rule), string(frac),
			string(rem), now, t.ID)
		if err != nil {
			return 0, err
		}
		affected, err := res.RowsAffected()
		if err != nil {
			return 0, err
		}
		if affected == 0 {
			return 0, sql.ErrNoRows
		}
		return t.ID, nil
	}
	res, err := s.db.Exec(`INSERT INTO brush_tasks (
		name, source_type, rss_url, categories_json, interval_min,
		save_path, category, tags, state, rule_json, fraction_rule_json,
		remove_rule_json, download_count, remove_count, download_bytes, upload_bytes, updated_at
	) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		t.Name, t.SourceType, t.RSSURL, string(cats), t.IntervalMin,
		t.SavePath, t.Category, t.Tags, t.State, string(rule), string(frac),
		string(rem), t.DownloadCount, t.RemoveCount, t.DownloadBytes, t.UploadBytes, now)
	if err != nil {
		return 0, err
	}
	id, err := res.LastInsertId()
	t.ID = id
	return id, err
}

func (s *Store) ListBrushTasks() ([]model.BrushTask, error) {
	rows, err := s.readDB.Query(`SELECT id, name, source_type, rss_url, categories_json, interval_min,
		save_path, category, tags, state, rule_json, fraction_rule_json, remove_rule_json,
		download_count, remove_count, download_bytes, upload_bytes, updated_at
		FROM brush_tasks ORDER BY id ASC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var list []model.BrushTask
	for rows.Next() {
		var t model.BrushTask
		var cats, rule, frac, rem string
		if err := rows.Scan(&t.ID, &t.Name, &t.SourceType, &t.RSSURL, &cats, &t.IntervalMin,
			&t.SavePath, &t.Category, &t.Tags, &t.State, &rule, &frac, &rem,
			&t.DownloadCount, &t.RemoveCount, &t.DownloadBytes, &t.UploadBytes, &t.UpdatedAt); err != nil {
			return nil, err
		}
		_ = json.Unmarshal([]byte(cats), &t.Categories)
		_ = json.Unmarshal([]byte(rule), &t.Rule)
		_ = json.Unmarshal([]byte(frac), &t.FractionRule)
		_ = json.Unmarshal([]byte(rem), &t.RemoveRule)
		list = append(list, t)
	}
	return list, rows.Err()
}

func (s *Store) GetBrushTask(id int64) (*model.BrushTask, error) {
	var t model.BrushTask
	var cats, rule, frac, rem string
	err := s.readDB.QueryRow(`SELECT id, name, source_type, rss_url, categories_json, interval_min,
		save_path, category, tags, state, rule_json, fraction_rule_json, remove_rule_json,
		download_count, remove_count, download_bytes, upload_bytes, updated_at
		FROM brush_tasks WHERE id=?`, id).Scan(
		&t.ID, &t.Name, &t.SourceType, &t.RSSURL, &cats, &t.IntervalMin,
		&t.SavePath, &t.Category, &t.Tags, &t.State, &rule, &frac, &rem,
		&t.DownloadCount, &t.RemoveCount, &t.DownloadBytes, &t.UploadBytes, &t.UpdatedAt)
	if err != nil {
		return nil, err
	}
	_ = json.Unmarshal([]byte(cats), &t.Categories)
	_ = json.Unmarshal([]byte(rule), &t.Rule)
	_ = json.Unmarshal([]byte(frac), &t.FractionRule)
	_ = json.Unmarshal([]byte(rem), &t.RemoveRule)
	return &t, nil
}

func (s *Store) DeleteBrushTask(id int64) error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.Exec(`DELETE FROM brush_torrents WHERE task_id=?`, id); err != nil {
		return err
	}
	if _, err := tx.Exec(`DELETE FROM brush_tasks WHERE id=?`, id); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) AddBrushTorrent(bt *model.BrushTorrent) (int64, error) {
	now := time.Now()
	bt.Hash = normalizeHash(bt.Hash)
	res, err := s.db.Exec(`INSERT INTO brush_torrents
		(task_id, mteam_id, title, size, enclosure, hash, free_deadline, speed_limited, removed, uploaded, downloaded, created_at, updated_at)
		VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		bt.TaskID, bt.MTeamID, bt.Title, bt.Size, bt.Enclosure, bt.Hash, bt.FreeDeadline,
		boolToInt(bt.SpeedLimited), boolToInt(bt.Removed), bt.Uploaded, bt.Downloaded, now, now)
	if err != nil {
		return 0, err
	}
	id, err := res.LastInsertId()
	bt.ID = id
	return id, err
}

func (s *Store) IsBrushTorrentHandled(enclosure, mteamID string) (bool, error) {
	if enclosure != "" {
		var one int
		err := s.readDB.QueryRow(`SELECT 1 FROM brush_torrents WHERE enclosure = ? LIMIT 1`, enclosure).Scan(&one)
		if err == nil {
			return true, nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return false, err
		}
	}
	if mteamID != "" {
		var one int
		err := s.readDB.QueryRow(`SELECT 1 FROM brush_torrents WHERE mteam_id = ? LIMIT 1`, mteamID).Scan(&one)
		if err == nil {
			return true, nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return false, err
		}
	}
	return false, nil
}

// FindHandledBrushTorrents performs chunked IN (...) batch lookups against brush_torrents
// for both enclosure and mteam_id columns.
func (s *Store) FindHandledBrushTorrents(enclosures, mteamIDs []string) (handledEnc, handledMT map[string]struct{}, err error) {
	handledEnc = make(map[string]struct{})
	handledMT = make(map[string]struct{})

	if err = s.findBrushTorrentsColumnSet("enclosure", enclosures, handledEnc); err != nil {
		return nil, nil, err
	}
	if err = s.findBrushTorrentsColumnSet("mteam_id", mteamIDs, handledMT); err != nil {
		return nil, nil, err
	}
	return handledEnc, handledMT, nil
}

func (s *Store) findBrushTorrentsColumnSet(col string, values []string, out map[string]struct{}) error {
	if len(values) == 0 {
		return nil
	}
	uniq := make([]string, 0, len(values))
	seen := make(map[string]struct{}, len(values))
	for _, v := range values {
		if v == "" {
			continue
		}
		if _, ok := seen[v]; ok {
			continue
		}
		seen[v] = struct{}{}
		uniq = append(uniq, v)
	}
	const chunkSize = 400
	for start := 0; start < len(uniq); start += chunkSize {
		end := min(start+chunkSize, len(uniq))
		chunk := uniq[start:end]
		placeholders := strings.Repeat("?,", len(chunk)-1) + "?"
		args := make([]any, len(chunk))
		for i, v := range chunk {
			args[i] = v
		}
		q := fmt.Sprintf("SELECT DISTINCT %s FROM brush_torrents WHERE %s IN (%s)", col, col, placeholders)
		rows, err := s.readDB.Query(q, args...)
		if err != nil {
			return err
		}
		for rows.Next() {
			var v string
			if err := rows.Scan(&v); err != nil {
				_ = rows.Close()
				return err
			}
			if v != "" {
				out[v] = struct{}{}
			}
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return err
		}
		if err := rows.Close(); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) ListActiveBrushTorrents(taskID int64) ([]model.BrushTorrent, error) {
	return s.ListBrushTorrents(taskID, "active", 0)
}

func (s *Store) ListBrushTorrents(taskID int64, status string, limit int) ([]model.BrushTorrent, error) {
	q := `SELECT id, task_id, mteam_id, title, size, enclosure, hash, free_deadline, speed_limited, removed, uploaded, downloaded, created_at, updated_at
		FROM brush_torrents WHERE 1=1`
	var args []any
	q, args = appendBrushTorrentWhere(q, args, taskID, status)
	q += ` ORDER BY id DESC`
	if limit > 0 {
		q += ` LIMIT ?`
		args = append(args, limit)
	}
	return s.queryBrushTorrents(q, args...)
}

func (s *Store) ListBrushTorrentsPaged(taskID int64, status string, limit, offset int) ([]model.BrushTorrent, int, error) {
	if limit <= 0 {
		limit = 20
	}
	if offset < 0 {
		offset = 0
	}
	whereClause, whereArgs := appendBrushTorrentWhere("WHERE 1=1", nil, taskID, status)
	var total int
	if err := s.readDB.QueryRow(`SELECT COUNT(1) FROM brush_torrents `+whereClause, whereArgs...).Scan(&total); err != nil {
		return nil, 0, err
	}
	if total == 0 || offset >= total {
		return []model.BrushTorrent{}, total, nil
	}
	q := `SELECT id, task_id, mteam_id, title, size, enclosure, hash, free_deadline, speed_limited, removed, uploaded, downloaded, created_at, updated_at
		FROM brush_torrents ` + whereClause + ` ORDER BY id DESC LIMIT ? OFFSET ?`
	args := append(append([]any(nil), whereArgs...), limit, offset)
	list, err := s.queryBrushTorrents(q, args...)
	if err != nil {
		return nil, 0, err
	}
	return list, total, nil
}

func appendBrushTorrentWhere(q string, args []any, taskID int64, status string) (string, []any) {
	switch strings.ToLower(strings.TrimSpace(status)) {
	case "", "active":
		q += ` AND removed=0`
	case "removed":
		q += ` AND removed=1`
	case "all":
	default:
		q += ` AND removed=0`
	}
	if taskID > 0 {
		q += ` AND task_id=?`
		args = append(args, taskID)
	}
	return q, args
}

func (s *Store) queryBrushTorrents(q string, args ...any) ([]model.BrushTorrent, error) {
	rows, err := s.readDB.Query(q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var res []model.BrushTorrent
	for rows.Next() {
		var bt model.BrushTorrent
		var sl, rem int
		if err := rows.Scan(&bt.ID, &bt.TaskID, &bt.MTeamID, &bt.Title, &bt.Size, &bt.Enclosure, &bt.Hash,
			&bt.FreeDeadline, &sl, &rem, &bt.Uploaded, &bt.Downloaded, &bt.CreatedAt, &bt.UpdatedAt); err != nil {
			return nil, err
		}
		bt.SpeedLimited = sl == 1
		bt.Removed = rem == 1
		res = append(res, bt)
	}
	return res, rows.Err()
}

// ListNonBrushTorrentHashes returns lowercase torrent hashes belonging to subscriptions,
// manual media downloads, or protected tasks so brush limits/cleaners never affect them.
func (s *Store) ListNonBrushTorrentHashes() (map[string]struct{}, error) {
	rows, err := s.readDB.Query(`SELECT hash FROM download_tasks WHERE state != 'removed' AND (protected=1 OR source IN ('subscribe','manual'))`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[string]struct{})
	for rows.Next() {
		var h string
		if err := rows.Scan(&h); err != nil {
			return nil, err
		}
		h = normalizeHash(h)
		if h != "" {
			out[h] = struct{}{}
		}
	}
	return out, rows.Err()
}

func (s *Store) UpdateBrushTorrentState(id int64, speedLimited, removed bool, uploaded, downloaded int64) error {
	_, err := s.db.Exec(`UPDATE brush_torrents SET speed_limited=?, removed=?, uploaded=?, downloaded=?, updated_at=? WHERE id=?`,
		boolToInt(speedLimited), boolToInt(removed), uploaded, downloaded, time.Now(), id)
	return err
}

func (s *Store) IncrementBrushTaskStats(taskID int64, dlCountDelta, rmCountDelta, dlBytesDelta, upBytesDelta int64) error {
	_, err := s.db.Exec(`UPDATE brush_tasks SET
		download_count = download_count + ?,
		remove_count = remove_count + ?,
		download_bytes = download_bytes + ?,
		upload_bytes = upload_bytes + ?,
		updated_at = ?
		WHERE id = ?`, dlCountDelta, rmCountDelta, dlBytesDelta, upBytesDelta, time.Now(), taskID)
	return err
}

// BrushTorrentStateUpdate describes a single brush_torrents state update in a batch.
type BrushTorrentStateUpdate struct {
	ID           int64
	SpeedLimited bool
	Removed      bool
	Uploaded     int64
	Downloaded   int64
}

// BrushTaskStatsDelta describes cumulative metric deltas to apply to a brush_tasks row.
type BrushTaskStatsDelta struct {
	DLCount, RMCount, DLBytes, UPBytes int64
}

// UpdateBrushTorrentStatesBatch applies brush torrent state updates and task stat deltas
// inside a single SQLite transaction using prepared statements.
func (s *Store) UpdateBrushTorrentStatesBatch(updates []BrushTorrentStateUpdate, deltas map[int64]BrushTaskStatsDelta) error {
	if len(updates) == 0 && len(deltas) == 0 {
		return nil
	}
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	now := time.Now()
	if len(updates) > 0 {
		stmt, err := tx.Prepare(`UPDATE brush_torrents SET speed_limited=?, removed=?, uploaded=?, downloaded=?, updated_at=? WHERE id=?`)
		if err != nil {
			return err
		}
		defer stmt.Close()
		for _, u := range updates {
			if _, err := stmt.Exec(boolToInt(u.SpeedLimited), boolToInt(u.Removed), u.Uploaded, u.Downloaded, now, u.ID); err != nil {
				return err
			}
		}
	}
	if len(deltas) > 0 {
		stmt, err := tx.Prepare(`UPDATE brush_tasks SET
			download_count = download_count + ?,
			remove_count = remove_count + ?,
			download_bytes = download_bytes + ?,
			upload_bytes = upload_bytes + ?,
			updated_at = ?
			WHERE id = ?`)
		if err != nil {
			return err
		}
		defer stmt.Close()
		for taskID, d := range deltas {
			if d.DLCount == 0 && d.RMCount == 0 && d.DLBytes == 0 && d.UPBytes == 0 {
				continue
			}
			if _, err := stmt.Exec(d.DLCount, d.RMCount, d.DLBytes, d.UPBytes, now, taskID); err != nil {
				return err
			}
		}
	}
	return tx.Commit()
}

// BrushDashboardStats holds aggregated brush statistics for the dashboard endpoint.
type BrushDashboardStats struct {
	TaskCount, ActiveTasks, ActiveTorrents             int
	UploadBytes, DownloadBytes, DownloadCount, RemoveCount int64
}

func (s *Store) GetBrushDashboardStats() (BrushDashboardStats, error) {
	var st BrushDashboardStats
	err := s.readDB.QueryRow(`SELECT
		COUNT(1),
		COALESCE(SUM(CASE WHEN state='Y' THEN 1 ELSE 0 END), 0),
		COALESCE(SUM(upload_bytes), 0),
		COALESCE(SUM(download_bytes), 0),
		COALESCE(SUM(download_count), 0),
		COALESCE(SUM(remove_count), 0),
		(SELECT COUNT(1) FROM brush_torrents WHERE removed=0)
		FROM brush_tasks`).Scan(
		&st.TaskCount, &st.ActiveTasks, &st.UploadBytes, &st.DownloadBytes,
		&st.DownloadCount, &st.RemoveCount, &st.ActiveTorrents,
	)
	return st, err
}

// --- DownloadTask CRUD ---

const upsertDownloadTaskSQL = `INSERT INTO download_tasks (
		hash, name, source, media_type, title, year, tmdb_id, douban_id, season, episodes,
		category, tags, save_path, content_path, size, progress, state, ratio, uploaded, downloaded,
		organized, protected, organize_error, created_at, updated_at
	) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
	ON CONFLICT(hash) DO UPDATE SET
		name=excluded.name,
		category=excluded.category,
		tags=excluded.tags,
		save_path=excluded.save_path,
		content_path=excluded.content_path,
		size=excluded.size,
		progress=excluded.progress,
		state=excluded.state,
		ratio=excluded.ratio,
		uploaded=excluded.uploaded,
		downloaded=excluded.downloaded,
		organized=CASE
			WHEN LOWER(download_tasks.source)='brush' AND LOWER(excluded.source) IN ('subscribe','manual') AND excluded.organized=0 THEN 0
			WHEN download_tasks.organized=1 OR excluded.organized=1 THEN 1
			ELSE 0
		END,
		organize_error=CASE
			WHEN LOWER(download_tasks.source)='brush' AND LOWER(excluded.source) IN ('subscribe','manual') AND excluded.organized=0 THEN ''
			ELSE download_tasks.organize_error
		END,
		organize_retry_count=CASE
			WHEN LOWER(download_tasks.source)='brush' AND LOWER(excluded.source) IN ('subscribe','manual') AND excluded.organized=0 THEN 0
			ELSE download_tasks.organize_retry_count
		END,
		organize_next_retry_at=CASE
			WHEN LOWER(download_tasks.source)='brush' AND LOWER(excluded.source) IN ('subscribe','manual') AND excluded.organized=0 THEN NULL
			ELSE download_tasks.organize_next_retry_at
		END,
		source=CASE
			WHEN LOWER(download_tasks.source)='external' AND LOWER(excluded.source)!='external' THEN excluded.source
			WHEN LOWER(download_tasks.source)='brush' AND LOWER(excluded.source) IN ('subscribe','manual') THEN excluded.source
			ELSE download_tasks.source
		END,
		media_type=CASE WHEN download_tasks.media_type='other' AND excluded.media_type!='other' THEN excluded.media_type ELSE download_tasks.media_type END,
		title=CASE WHEN download_tasks.title='' THEN excluded.title ELSE download_tasks.title END,
		year=CASE WHEN download_tasks.year='' THEN excluded.year ELSE download_tasks.year END,
		tmdb_id=CASE WHEN download_tasks.tmdb_id='' THEN excluded.tmdb_id ELSE download_tasks.tmdb_id END,
		douban_id=CASE WHEN download_tasks.douban_id='' THEN excluded.douban_id ELSE download_tasks.douban_id END,
		season=CASE WHEN download_tasks.season=0 THEN excluded.season ELSE download_tasks.season END,
		episodes=CASE WHEN download_tasks.episodes='' THEN excluded.episodes ELSE download_tasks.episodes END,
		updated_at=excluded.updated_at
	WHERE download_tasks.name IS NOT excluded.name
	   OR download_tasks.category IS NOT excluded.category
	   OR download_tasks.tags IS NOT excluded.tags
	   OR download_tasks.save_path IS NOT excluded.save_path
	   OR download_tasks.content_path IS NOT excluded.content_path
	   OR download_tasks.size IS NOT excluded.size
	   OR download_tasks.progress IS NOT excluded.progress
	   OR download_tasks.state IS NOT excluded.state
	   OR download_tasks.ratio IS NOT excluded.ratio
	   OR download_tasks.uploaded IS NOT excluded.uploaded
	   OR download_tasks.downloaded IS NOT excluded.downloaded
	   OR (download_tasks.organized=0 AND excluded.organized=1)
	   OR (LOWER(download_tasks.source)='external' AND LOWER(excluded.source)!='external')
	   OR (LOWER(download_tasks.source)='brush' AND LOWER(excluded.source) IN ('subscribe','manual'))
	   OR (download_tasks.media_type='other' AND excluded.media_type!='other')
	   OR (download_tasks.title='' AND excluded.title!='')
	   OR (download_tasks.year='' AND excluded.year!='')
	   OR (download_tasks.tmdb_id='' AND excluded.tmdb_id!='')
	   OR (download_tasks.douban_id='' AND excluded.douban_id!='')
	   OR (download_tasks.season=0 AND excluded.season!=0)
	   OR (download_tasks.episodes='' AND excluded.episodes!='')`

func (s *Store) UpsertDownloadTask(dt *model.DownloadTask) error {
	now := time.Now()
	dt.Hash = normalizeHash(dt.Hash)
	if dt.CreatedAt.IsZero() {
		dt.CreatedAt = now
	}
	if dt.MediaType == "" {
		dt.MediaType = model.MediaTypeOther
	}
	_, err := s.db.Exec(upsertDownloadTaskSQL,
		dt.Hash, dt.Name, dt.Source, string(dt.MediaType), dt.Title, dt.Year, dt.TMDBID, dt.DoubanID, dt.Season, dt.Episodes,
		dt.Category, dt.Tags, dt.SavePath, dt.ContentPath, dt.Size, dt.Progress, dt.State, dt.Ratio, dt.Uploaded, dt.Downloaded,
		boolToInt(dt.Organized), boolToInt(dt.Protected), dt.OrganizeError, dt.CreatedAt, now)
	return err
}

const downloadTaskSelectCols = `id, hash, name, source, media_type, title, year, tmdb_id, douban_id, season, episodes,
		category, tags, save_path, content_path, size, progress, state, ratio, uploaded, downloaded,
		organized, protected, organize_error, organize_retry_count, organize_next_retry_at, created_at, updated_at`

func (s *Store) ListDownloadTasks(limit int) ([]model.DownloadTask, error) {
	if limit <= 0 {
		limit = 200
	}
	rows, err := s.readDB.Query(`SELECT `+downloadTaskSelectCols+`
		FROM download_tasks ORDER BY updated_at DESC LIMIT ?`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanDownloadTasks(rows)
}

func (s *Store) ListDownloadTasksPaged(limit, offset int, keyword, organizedFilter string) ([]model.DownloadTask, int, error) {
	if limit <= 0 {
		limit = 20
	}
	if offset < 0 {
		offset = 0
	}
	where := `WHERE 1=1`
	var args []any
	switch strings.ToLower(strings.TrimSpace(organizedFilter)) {
	case "organized", "1", "true":
		where += ` AND organized=1`
	case "pending", "0", "false":
		where += ` AND organized=0`
	case "failed", "error":
		where += ` AND organized=0 AND (organize_retry_count > 0 OR organize_error != '')`
	}
	if kw := strings.TrimSpace(keyword); kw != "" {
		pat := likePattern(kw)
		where += ` AND (LOWER(name) LIKE ? ESCAPE '\' OR LOWER(title) LIKE ? ESCAPE '\' OR LOWER(category) LIKE ? ESCAPE '\' OR LOWER(tags) LIKE ? ESCAPE '\' OR LOWER(save_path) LIKE ? ESCAPE '\' OR LOWER(content_path) LIKE ? ESCAPE '\')`
		args = append(args, pat, pat, pat, pat, pat, pat)
	}
	var total int
	if err := s.readDB.QueryRow(`SELECT COUNT(1) FROM download_tasks `+where, args...).Scan(&total); err != nil {
		return nil, 0, err
	}
	if total == 0 || offset >= total {
		return []model.DownloadTask{}, total, nil
	}
	q := `SELECT ` + downloadTaskSelectCols + `
		FROM download_tasks ` + where + ` ORDER BY updated_at DESC, id DESC LIMIT ? OFFSET ?`
	queryArgs := append(append([]any(nil), args...), limit, offset)
	rows, err := s.readDB.Query(q, queryArgs...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	list, err := scanDownloadTasks(rows)
	if err != nil {
		return nil, 0, err
	}
	return list, total, nil
}

func (s *Store) ListUnorganizedCompletedDownloads() ([]model.DownloadTask, error) {
	rows, err := s.readDB.Query(`SELECT ` + downloadTaskSelectCols + `
		FROM download_tasks INDEXED BY idx_download_tasks_pending_org
		WHERE organized=0 AND progress >= 0.9999
		  AND LOWER(source) != 'brush'
		  AND state != 'removed'
		  AND state NOT IN ('error','missingFiles','checkingDL','checkingUP','checkingResumeData','moving','metaDL')
		ORDER BY updated_at ASC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanDownloadTasks(rows)
}

// ListUnorganizedCompletedHashes returns only the hashes of completed, non-brush, unorganized
// download tasks using the narrow partial index idx_download_tasks_pending_org.
func (s *Store) ListUnorganizedCompletedHashes() ([]string, error) {
	rows, err := s.readDB.Query(`SELECT hash
		FROM download_tasks INDEXED BY idx_download_tasks_pending_org
		WHERE organized=0 AND progress >= 0.9999
		  AND LOWER(source) != 'brush'
		  AND state != 'removed'
		  AND state NOT IN ('error','missingFiles','checkingDL','checkingUP','checkingResumeData','moving','metaDL')
		ORDER BY updated_at ASC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var hashes []string
	for rows.Next() {
		var h string
		if err := rows.Scan(&h); err != nil {
			return nil, err
		}
		if h != "" {
			hashes = append(hashes, h)
		}
	}
	return hashes, rows.Err()
}

func (s *Store) MarkDownloadOrganized(hash string, organized bool, errMsg string) error {
	h := normalizeHash(hash)
	if h == "" {
		return nil
	}
	if !organized {
		_, err := s.db.Exec(`UPDATE download_tasks SET organized=0, organize_error=?, updated_at=? WHERE LOWER(hash)=?`,
			errMsg, time.Now(), h)
		return err
	}
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.Exec(`UPDATE download_tasks
		SET organized=1, protected=0, organize_error=?, organize_retry_count=0, organize_next_retry_at=NULL, updated_at=?
		WHERE LOWER(hash)=?`, errMsg, time.Now(), h); err != nil {
		return err
	}
	if _, err := tx.Exec(`DELETE FROM organize_failures WHERE LOWER(torrent_hash)=?`, h); err != nil {
		return err
	}
	return tx.Commit()
}

// RecordDownloadOrganizeFailure persists bounded retry count and cooldown timestamp for a failed download task.
func (s *Store) RecordDownloadOrganizeFailure(hash, errMsg string, retryCount int, nextRetryAt time.Time) error {
	h := normalizeHash(hash)
	if h == "" {
		return nil
	}
	if retryCount < 0 {
		retryCount = 0
	}
	_, err := s.db.Exec(`UPDATE download_tasks
		SET organized=0, organize_error=?, organize_retry_count=?, organize_next_retry_at=?, updated_at=?
		WHERE LOWER(hash)=?`,
		errMsg, retryCount, nullTime(nextRetryAt), time.Now(), h)
	return err
}

// ResetDownloadOrganizeRetry clears retry backoff/exhaustion state for an unorganized download task
// and removes per-file organize_failures linked to that torrent hash so the next organize pass retries it.
func (s *Store) ResetDownloadOrganizeRetry(hash string) error {
	h := normalizeHash(hash)
	if h == "" {
		return nil
	}
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.Exec(`UPDATE download_tasks
		SET organize_retry_count=0, organize_next_retry_at=NULL, organize_error='', updated_at=?
		WHERE LOWER(hash)=? AND organized=0`, time.Now(), h); err != nil {
		return err
	}
	if _, err := tx.Exec(`DELETE FROM organize_failures WHERE LOWER(torrent_hash)=?`, h); err != nil {
		return err
	}
	return tx.Commit()
}

// ResetAllFailedDownloadOrganizeRetries clears retry backoff/exhaustion state for all unorganized
// download tasks that previously failed and clears qB-linked organize_failures rows.
func (s *Store) ResetAllFailedDownloadOrganizeRetries() (int64, error) {
	tx, err := s.db.Begin()
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback() }()
	res, err := tx.Exec(`UPDATE download_tasks
		SET organize_retry_count=0, organize_next_retry_at=NULL, organize_error='', updated_at=?
		WHERE organized=0 AND (organize_retry_count > 0 OR organize_error != '')`, time.Now())
	if err != nil {
		return 0, err
	}
	affected, _ := res.RowsAffected()
	if _, err := tx.Exec(`DELETE FROM organize_failures WHERE source_type='qb' OR torrent_hash != ''`); err != nil {
		return 0, err
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return affected, nil
}

func (s *Store) SetDownloadProtected(hash string, protected bool) error {
	h := normalizeHash(hash)
	_, err := s.db.Exec(`UPDATE download_tasks SET protected=?, updated_at=? WHERE LOWER(hash)=?`,
		boolToInt(protected), time.Now(), h)
	return err
}

func (s *Store) IsTorrentProtected(hash string) (bool, error) {
	h := normalizeHash(hash)
	var p int
	err := s.readDB.QueryRow(`SELECT protected FROM download_tasks WHERE LOWER(hash)=? ORDER BY protected DESC LIMIT 1`, h).Scan(&p)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return p == 1, err
}

// ListProtectedDownloadHashes returns all lowercase hashes currently marked protected=1.
func (s *Store) ListProtectedDownloadHashes() (map[string]struct{}, error) {
	rows, err := s.readDB.Query(`SELECT LOWER(hash) FROM download_tasks WHERE protected=1`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[string]struct{})
	for rows.Next() {
		var h string
		if err := rows.Scan(&h); err != nil {
			return nil, err
		}
		if h = strings.TrimSpace(h); h != "" {
			out[h] = struct{}{}
		}
	}
	return out, rows.Err()
}

func (s *Store) GetDownloadTaskByHash(hash string) (*model.DownloadTask, error) {
	h := normalizeHash(hash)
	rows, err := s.readDB.Query(`SELECT `+downloadTaskSelectCols+`
		FROM download_tasks WHERE LOWER(hash)=?`, h)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	list, err := scanDownloadTasks(rows)
	if err != nil {
		return nil, err
	}
	if len(list) == 0 {
		return nil, sql.ErrNoRows
	}
	return &list[0], nil
}

// GetDownloadTasksByHashes batch-fetches download tasks keyed by lowercase hash,
// eliminating N+1 lookups when hydrating subscription download histories.
func (s *Store) GetDownloadTasksByHashes(hashes []string) (map[string]model.DownloadTask, error) {
	out := make(map[string]model.DownloadTask, len(hashes))
	if len(hashes) == 0 {
		return out, nil
	}
	seen := make(map[string]struct{}, len(hashes))
	uniq := make([]string, 0, len(hashes))
	for _, raw := range hashes {
		h := normalizeHash(raw)
		if h == "" {
			continue
		}
		if _, ok := seen[h]; ok {
			continue
		}
		seen[h] = struct{}{}
		uniq = append(uniq, h)
	}
	if len(uniq) == 0 {
		return out, nil
	}

	const chunkSize = 200
	for start := 0; start < len(uniq); start += chunkSize {
		end := start + chunkSize
		if end > len(uniq) {
			end = len(uniq)
		}
		chunk := uniq[start:end]
		placeholders := strings.Repeat("?,", len(chunk))
		placeholders = placeholders[:len(placeholders)-1]
		args := make([]any, len(chunk))
		for i, h := range chunk {
			args[i] = h
		}
		rows, err := s.readDB.Query(`SELECT `+downloadTaskSelectCols+`
			FROM download_tasks WHERE LOWER(hash) IN (`+placeholders+`)`, args...)
		if err != nil {
			return nil, err
		}
		list, scanErr := scanDownloadTasks(rows)
		_ = rows.Close()
		if scanErr != nil {
			return nil, scanErr
		}
		for _, dt := range list {
			out[normalizeHash(dt.Hash)] = dt
		}
	}
	return out, nil
}

// DeleteDownloadTask removes a download task row matching hash (case-insensitively).
func (s *Store) DeleteDownloadTask(hash string) error {
	h := normalizeHash(hash)
	if h == "" {
		return nil
	}
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.Exec(`DELETE FROM download_tasks WHERE LOWER(hash)=?`, h); err != nil {
		return err
	}
	if _, err := tx.Exec(`DELETE FROM organize_failures WHERE LOWER(torrent_hash)=?`, h); err != nil {
		return err
	}
	return tx.Commit()
}

// DeleteDownloadTasksBatch removes multiple download task rows inside a single transaction.
func (s *Store) DeleteDownloadTasksBatch(hashes []string) error {
	if len(hashes) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(hashes))
	uniq := make([]string, 0, len(hashes))
	for _, h := range hashes {
		nh := normalizeHash(h)
		if nh == "" {
			continue
		}
		if _, ok := seen[nh]; ok {
			continue
		}
		seen[nh] = struct{}{}
		uniq = append(uniq, nh)
	}
	if len(uniq) == 0 {
		return nil
	}
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	stmt, err := tx.Prepare(`DELETE FROM download_tasks WHERE LOWER(hash)=?`)
	if err != nil {
		return err
	}
	defer stmt.Close()
	failStmt, err := tx.Prepare(`DELETE FROM organize_failures WHERE LOWER(torrent_hash)=?`)
	if err != nil {
		return err
	}
	defer failStmt.Close()
	for _, nh := range uniq {
		if _, err := stmt.Exec(nh); err != nil {
			return err
		}
		if _, err := failStmt.Exec(nh); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// ListPendingDownloadTasks returns placeholder download tasks whose hash starts with "pending-".
func (s *Store) ListPendingDownloadTasks() ([]model.DownloadTask, error) {
	rows, err := s.readDB.Query(`SELECT ` + downloadTaskSelectCols + `
		FROM download_tasks WHERE (LOWER(hash) >= 'pending-' AND LOWER(hash) < 'pending.') ORDER BY created_at DESC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanDownloadTasks(rows)
}

// PruneMissingDownloadTasks marks download_tasks absent from activeHashes as state='removed'
// (clearing protection so they don't block brush or remain stuck as unorganized), and deletes
// stale "pending-*" placeholder rows older than 1 hour.
func (s *Store) PruneMissingDownloadTasks(activeHashes map[string]struct{}) error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if err := pruneMissingDownloadTasksTx(tx, activeHashes, time.Now()); err != nil {
		return err
	}
	return tx.Commit()
}

func pruneMissingDownloadTasksTx(tx *sql.Tx, activeHashes map[string]struct{}, now time.Time) error {
	const pendingStaleAge = time.Hour

	active := make(map[string]struct{}, len(activeHashes))
	for h := range activeHashes {
		if nh := normalizeHash(h); nh != "" {
			active[nh] = struct{}{}
		}
	}

	// Column order (hash, state, created_at, id) matches idx_download_tasks_active_prune
	// (plus implicit rowid id) so the UNION's left branch is a covering index scan already
	// in merge order with zero table lookups and zero temp B-tree sort.
	rows, err := tx.Query(`SELECT hash, state, created_at, id FROM download_tasks WHERE state != 'removed'
		UNION
		SELECT hash, state, created_at, id FROM download_tasks WHERE LOWER(hash) >= 'pending-' AND LOWER(hash) < 'pending.'`)
	if err != nil {
		return err
	}
	type taskRef struct {
		id        int64
		hash      string
		state     string
		createdAt time.Time
	}
	var refs []taskRef
	for rows.Next() {
		var r taskRef
		if err := rows.Scan(&r.hash, &r.state, &r.createdAt, &r.id); err != nil {
			_ = rows.Close()
			return err
		}
		refs = append(refs, r)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return err
	}
	if err := rows.Close(); err != nil {
		return err
	}

	pendingCutoff := now.Add(-pendingStaleAge)
	var delStmt, updStmt, delFailStmt *sql.Stmt
	defer func() {
		if delStmt != nil {
			_ = delStmt.Close()
		}
		if updStmt != nil {
			_ = updStmt.Close()
		}
		if delFailStmt != nil {
			_ = delFailStmt.Close()
		}
	}()

	for _, r := range refs {
		lh := normalizeHash(r.hash)
		if _, ok := active[lh]; ok {
			continue
		}
		if strings.HasPrefix(lh, "pending-") {
			if !r.createdAt.IsZero() && r.createdAt.Before(pendingCutoff) {
				if delStmt == nil {
					delStmt, err = tx.Prepare(`DELETE FROM download_tasks WHERE id=?`)
					if err != nil {
						return err
					}
				}
				if _, err := delStmt.Exec(r.id); err != nil {
					return err
				}
			}
			continue
		}
		if r.state != "removed" {
			if updStmt == nil {
				updStmt, err = tx.Prepare(`UPDATE download_tasks SET state='removed', protected=0, updated_at=? WHERE id=?`)
				if err != nil {
					return err
				}
			}
			if _, err := updStmt.Exec(now, r.id); err != nil {
				return err
			}
			if lh != "" {
				if delFailStmt == nil {
					delFailStmt, err = tx.Prepare(`DELETE FROM organize_failures WHERE LOWER(torrent_hash)=?`)
					if err != nil {
						return err
					}
				}
				if _, err := delFailStmt.Exec(lh); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// DownloadSyncBatchInput aggregates all mutations from a single qBittorrent sync pass.
// When ActiveHashes is non-nil, missing tasks absent from ActiveHashes are pruned inside the same tx.
type DownloadSyncBatchInput struct {
	Tasks               []*model.DownloadTask
	ProtectedHashes     []string
	DeletePendingHashes []string
	CompletedHashes     []string
	CompletedAt         time.Time
	ActiveHashes        map[string]struct{}
}

// SyncDownloadTasksBatch executes task upserts, protection updates, pending placeholder deletions,
// subscription downloading->completed transitions, and missing-task pruning in ONE SQLite transaction.
func (s *Store) SyncDownloadTasksBatch(in DownloadSyncBatchInput) error {
	if len(in.Tasks) == 0 && len(in.ProtectedHashes) == 0 && len(in.DeletePendingHashes) == 0 && len(in.CompletedHashes) == 0 && in.ActiveHashes == nil {
		return nil
	}
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	now := time.Now()
	if len(in.Tasks) > 0 {
		stmt, err := tx.Prepare(upsertDownloadTaskSQL)
		if err != nil {
			return err
		}
		defer stmt.Close()
		for _, dt := range in.Tasks {
			if dt == nil {
				continue
			}
			dt.Hash = normalizeHash(dt.Hash)
			if dt.Hash == "" {
				continue
			}
			if dt.CreatedAt.IsZero() {
				dt.CreatedAt = now
			}
			if dt.MediaType == "" {
				dt.MediaType = model.MediaTypeOther
			}
			if _, err := stmt.Exec(
				dt.Hash, dt.Name, dt.Source, string(dt.MediaType), dt.Title, dt.Year, dt.TMDBID, dt.DoubanID, dt.Season, dt.Episodes,
				dt.Category, dt.Tags, dt.SavePath, dt.ContentPath, dt.Size, dt.Progress, dt.State, dt.Ratio, dt.Uploaded, dt.Downloaded,
				boolToInt(dt.Organized), boolToInt(dt.Protected), dt.OrganizeError, dt.CreatedAt, now,
			); err != nil {
				return err
			}
		}
	}

	if len(in.ProtectedHashes) > 0 {
		stmt, err := tx.Prepare(`UPDATE download_tasks SET protected=1, updated_at=? WHERE LOWER(hash)=? AND protected=0`)
		if err != nil {
			return err
		}
		defer stmt.Close()
		seen := make(map[string]struct{}, len(in.ProtectedHashes))
		for _, h := range in.ProtectedHashes {
			nh := normalizeHash(h)
			if nh == "" {
				continue
			}
			if _, ok := seen[nh]; ok {
				continue
			}
			seen[nh] = struct{}{}
			if _, err := stmt.Exec(now, nh); err != nil {
				return err
			}
		}
	}

	if len(in.DeletePendingHashes) > 0 {
		stmt, err := tx.Prepare(`DELETE FROM download_tasks WHERE LOWER(hash)=?`)
		if err != nil {
			return err
		}
		defer stmt.Close()
		seen := make(map[string]struct{}, len(in.DeletePendingHashes))
		for _, h := range in.DeletePendingHashes {
			nh := normalizeHash(h)
			if nh == "" {
				continue
			}
			if _, ok := seen[nh]; ok {
				continue
			}
			seen[nh] = struct{}{}
			if _, err := stmt.Exec(nh); err != nil {
				return err
			}
		}
	}

	if len(in.CompletedHashes) > 0 {
		// Preload only currently-downloading subscription hashes in 1 query so brush torrents
		// and already-completed/organized rows perform zero wasted UPDATE statements.
		rows, err := tx.Query(`SELECT DISTINCT LOWER(torrent_hash) FROM subscription_downloads WHERE status='downloading' AND torrent_hash != ''`)
		if err != nil {
			return err
		}
		downloading := make(map[string]struct{})
		for rows.Next() {
			var h string
			if err := rows.Scan(&h); err != nil {
				_ = rows.Close()
				return err
			}
			if nh := normalizeHash(h); nh != "" {
				downloading[nh] = struct{}{}
			}
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return err
		}
		if err := rows.Close(); err != nil {
			return err
		}

		if len(downloading) > 0 {
			completedAt := in.CompletedAt
			if completedAt.IsZero() {
				completedAt = now
			}
			var updSubStmt *sql.Stmt
			defer func() {
				if updSubStmt != nil {
					_ = updSubStmt.Close()
				}
			}()
			for _, h := range in.CompletedHashes {
				nh := normalizeHash(h)
				if _, ok := downloading[nh]; !ok {
					continue
				}
				delete(downloading, nh)
				if updSubStmt == nil {
					updSubStmt, err = tx.Prepare(`UPDATE subscription_downloads
						SET status='completed', completed_at=COALESCE(completed_at, ?), updated_at=?
						WHERE LOWER(torrent_hash)=? AND status='downloading'`)
					if err != nil {
						return err
					}
				}
				if _, err := updSubStmt.Exec(completedAt, now, nh); err != nil {
					return err
				}
			}
		}
	}

	if in.ActiveHashes != nil {
		if err := pruneMissingDownloadTasksTx(tx, in.ActiveHashes, now); err != nil {
			return err
		}
	}

	return tx.Commit()
}

// DownloadDashboardStats holds aggregated download task metrics for the dashboard endpoint.
type DownloadDashboardStats struct {
	SyncedTasks, OrganizedTasks, PendingOrganize int
}

func (s *Store) GetDownloadDashboardStats() (DownloadDashboardStats, error) {
	var st DownloadDashboardStats
	err := s.readDB.QueryRow(`SELECT
		COUNT(1),
		COALESCE(SUM(CASE WHEN organized=1 THEN 1 ELSE 0 END), 0),
		COALESCE(SUM(CASE WHEN organized=0 AND progress >= 0.9999 AND LOWER(TRIM(source)) != 'brush' AND state != 'removed' THEN 1 ELSE 0 END), 0)
		FROM download_tasks`).Scan(&st.SyncedTasks, &st.OrganizedTasks, &st.PendingOrganize)
	return st, err
}

func scanDownloadTasks(rows *sql.Rows) ([]model.DownloadTask, error) {
	var list []model.DownloadTask
	for rows.Next() {
		var dt model.DownloadTask
		var mtype string
		var org, prot int
		var nextRetry sql.NullTime
		if err := rows.Scan(&dt.ID, &dt.Hash, &dt.Name, &dt.Source, &mtype, &dt.Title, &dt.Year, &dt.TMDBID, &dt.DoubanID,
			&dt.Season, &dt.Episodes, &dt.Category, &dt.Tags, &dt.SavePath, &dt.ContentPath, &dt.Size, &dt.Progress,
			&dt.State, &dt.Ratio, &dt.Uploaded, &dt.Downloaded, &org, &prot, &dt.OrganizeError,
			&dt.OrganizeRetryCount, &nextRetry, &dt.CreatedAt, &dt.UpdatedAt); err != nil {
			return nil, err
		}
		dt.MediaType = model.MediaType(mtype)
		dt.Organized = org == 1
		dt.Protected = prot == 1
		if nextRetry.Valid {
			dt.OrganizeNextRetryAt = nextRetry.Time
		}
		list = append(list, dt)
	}
	return list, rows.Err()
}

// --- Subscription CRUD ---

const subscriptionSelectCols = `id, title, original_title, year, media_type, douban_id, tmdb_id, imdb_id,
	season, total_episodes, start_episode, missing_episodes_json, search_keyword,
	resolution, quality, include_regex, exclude_regex, prefer_free, state, source,
	poster_url, last_searched_at, last_search_status, last_search_message,
	last_candidates, last_matched, completed_at, note, created_at, updated_at`

func (s *Store) UpsertSubscription(sub *model.Subscription) (int64, error) {
	now := time.Now()
	missingEpisodes := sub.MissingEpisodes
	if missingEpisodes == nil {
		missingEpisodes = []int{}
	}
	missingJSON, _ := json.Marshal(missingEpisodes)
	if sub.State == "" {
		sub.State = "active"
	}
	if sub.StartEpisode <= 0 {
		sub.StartEpisode = 1
	}
	if sub.State == "completed" && sub.CompletedAt.IsZero() {
		sub.CompletedAt = now
	}
	if sub.ID > 0 {
		_, err := s.db.Exec(`UPDATE subscriptions SET
			title=?, original_title=?, year=?, media_type=?, douban_id=?, tmdb_id=?, imdb_id=?,
			season=?, total_episodes=?, start_episode=?, missing_episodes_json=?, search_keyword=?,
			resolution=?, quality=?, include_regex=?, exclude_regex=?, prefer_free=?, state=?, source=?,
			poster_url=?, last_searched_at=?, last_search_status=?, last_search_message=?,
			last_candidates=?, last_matched=?, completed_at=?, note=?, updated_at=?
			WHERE id=?`,
			sub.Title, sub.OriginalTitle, sub.Year, string(sub.MediaType), sub.DoubanID, sub.TMDBID, sub.IMDbID,
			sub.Season, sub.TotalEpisodes, sub.StartEpisode, string(missingJSON), sub.SearchKeyword,
			sub.Resolution, sub.Quality, sub.IncludeRegex, sub.ExcludeRegex, boolToInt(sub.PreferFree),
			sub.State, sub.Source, sub.PosterURL, nullTime(sub.LastSearchedAt),
			sub.LastSearchStatus, sub.LastSearchMessage, sub.LastCandidates, sub.LastMatched,
			nullTime(sub.CompletedAt), sub.Note, now, sub.ID)
		return sub.ID, err
	}
	res, err := s.db.Exec(`INSERT INTO subscriptions (
		title, original_title, year, media_type, douban_id, tmdb_id, imdb_id,
		season, total_episodes, start_episode, missing_episodes_json, search_keyword,
		resolution, quality, include_regex, exclude_regex, prefer_free, state, source,
		poster_url, last_searched_at, last_search_status, last_search_message,
		last_candidates, last_matched, completed_at, note, created_at, updated_at
	) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		sub.Title, sub.OriginalTitle, sub.Year, string(sub.MediaType), sub.DoubanID, sub.TMDBID, sub.IMDbID,
		sub.Season, sub.TotalEpisodes, sub.StartEpisode, string(missingJSON), sub.SearchKeyword,
		sub.Resolution, sub.Quality, sub.IncludeRegex, sub.ExcludeRegex, boolToInt(sub.PreferFree),
		sub.State, sub.Source, sub.PosterURL, nullTime(sub.LastSearchedAt),
		sub.LastSearchStatus, sub.LastSearchMessage, sub.LastCandidates, sub.LastMatched,
		nullTime(sub.CompletedAt), sub.Note, now, now)
	if err != nil {
		return 0, err
	}
	id, err := res.LastInsertId()
	sub.ID = id
	return id, err
}

// GetSubscription performs an O(1) primary-key lookup for a single subscription.
func (s *Store) GetSubscription(id int64) (*model.Subscription, error) {
	var sub model.Subscription
	var mtype, missingJSON string
	var preferFree int
	var lastSearched, completedAt sql.NullTime
	err := s.readDB.QueryRow(`SELECT `+subscriptionSelectCols+` FROM subscriptions WHERE id=?`, id).Scan(
		&sub.ID, &sub.Title, &sub.OriginalTitle, &sub.Year, &mtype, &sub.DoubanID, &sub.TMDBID, &sub.IMDbID,
		&sub.Season, &sub.TotalEpisodes, &sub.StartEpisode, &missingJSON, &sub.SearchKeyword,
		&sub.Resolution, &sub.Quality, &sub.IncludeRegex, &sub.ExcludeRegex, &preferFree, &sub.State, &sub.Source,
		&sub.PosterURL, &lastSearched, &sub.LastSearchStatus, &sub.LastSearchMessage,
		&sub.LastCandidates, &sub.LastMatched, &completedAt, &sub.Note, &sub.CreatedAt, &sub.UpdatedAt)
	if err != nil {
		return nil, err
	}
	sub.MediaType = model.MediaType(mtype)
	sub.PreferFree = preferFree == 1
	if lastSearched.Valid {
		sub.LastSearchedAt = lastSearched.Time
	}
	if completedAt.Valid {
		sub.CompletedAt = completedAt.Time
	}
	_ = json.Unmarshal([]byte(missingJSON), &sub.MissingEpisodes)
	return &sub, nil
}

func (s *Store) GetSubscriptionStats() (model.SubscriptionStats, error) {
	var stats model.SubscriptionStats
	var partialCount int
	err := s.readDB.QueryRow(`SELECT
		COUNT(1),
		COALESCE(SUM(CASE WHEN state='active' THEN 1 ELSE 0 END), 0),
		COALESCE(SUM(CASE WHEN state='completed' THEN 1 ELSE 0 END), 0),
		COALESCE(SUM(CASE WHEN state='paused' THEN 1 ELSE 0 END), 0),
		COALESCE(SUM(CASE WHEN state='active' AND last_search_status='no_resource' THEN 1 ELSE 0 END), 0),
		COALESCE(SUM(CASE WHEN state='active' AND last_search_status='error' THEN 1 ELSE 0 END), 0),
		COALESCE(SUM(CASE WHEN state='active' AND last_search_status='' THEN 1 ELSE 0 END), 0),
		COALESCE(SUM(CASE
			WHEN state='active' AND last_search_status='downloaded' AND media_type IN ('tv','anime') AND json_valid(missing_episodes_json)
			THEN CASE WHEN json_type(missing_episodes_json)='array' AND json_array_length(missing_episodes_json) > 0 THEN 1 ELSE 0 END
			ELSE 0
		END), 0)
		FROM subscriptions`).Scan(
		&stats.Total, &stats.Active, &stats.Completed, &stats.Paused,
		&stats.NoResource, &stats.ErrorCount, &stats.Unsearched, &partialCount,
	)
	if err != nil {
		return stats, err
	}
	stats.UnavailableTotal = stats.NoResource + stats.ErrorCount + stats.Unsearched + partialCount

	hist, err := s.GetSubscriptionDownloadStats()
	if err != nil {
		return stats, err
	}
	stats.HistoryDownloading = hist.Downloading
	stats.HistoryCompleted = hist.Completed
	stats.HistoryOrganized = hist.Organized
	return stats, nil
}

func (s *Store) ListSubscriptions(state string) ([]model.Subscription, error) {
	q := `SELECT ` + subscriptionSelectCols + ` FROM subscriptions`
	var args []any
	if st := strings.TrimSpace(state); st != "" {
		if st == "unfinished" {
			q += ` WHERE state != 'completed'`
		} else {
			q += ` WHERE state=?`
			args = append(args, st)
		}
	}
	q += ` ORDER BY updated_at DESC`
	rows, err := s.readDB.Query(q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanSubscriptions(rows)
}

func (s *Store) ListSubscriptionsPaged(state, searchStatus, keyword string, limit, offset int) ([]model.Subscription, int, model.SubscriptionStats, error) {
	if limit <= 0 {
		limit = 20
	}
	if offset < 0 {
		offset = 0
	}
	stats, err := s.GetSubscriptionStats()
	if err != nil {
		return nil, 0, stats, err
	}
	if stats.Total == 0 {
		return []model.Subscription{}, 0, stats, nil
	}

	st := strings.TrimSpace(state)
	ss := strings.TrimSpace(searchStatus)
	kw := strings.TrimSpace(keyword)

	where := `WHERE 1=1`
	var args []any
	if st != "" {
		if st == "unfinished" {
			where += ` AND state != 'completed'`
		} else {
			where += ` AND state=?`
			args = append(args, st)
		}
	}
	if ss != "" {
		if ss == "unsearched" {
			where += ` AND last_search_status=''`
		} else {
			where += ` AND last_search_status=?`
			args = append(args, ss)
		}
	}
	if kw != "" {
		pat := likePattern(kw)
		where += ` AND (LOWER(title) LIKE ? ESCAPE '\' OR LOWER(original_title) LIKE ? ESCAPE '\' OR LOWER(search_keyword) LIKE ? ESCAPE '\' OR LOWER(year) LIKE ? ESCAPE '\' OR LOWER(douban_id) LIKE ? ESCAPE '\' OR LOWER(tmdb_id) LIKE ? ESCAPE '\')`
		args = append(args, pat, pat, pat, pat, pat, pat)
	}

	var total int
	needCount := true
	if ss == "" && kw == "" {
		switch st {
		case "":
			total = stats.Total
			needCount = false
		case "unfinished":
			total = stats.Total - stats.Completed
			needCount = false
		case "active":
			total = stats.Active
			needCount = false
		case "completed":
			total = stats.Completed
			needCount = false
		case "paused":
			total = stats.Paused
			needCount = false
		}
	}
	if needCount {
		if err := s.readDB.QueryRow(`SELECT COUNT(1) FROM subscriptions `+where, args...).Scan(&total); err != nil {
			return nil, 0, stats, err
		}
	}
	if total == 0 || offset >= total {
		return []model.Subscription{}, total, stats, nil
	}
	q := `SELECT ` + subscriptionSelectCols + ` FROM subscriptions ` + where + ` ORDER BY updated_at DESC, id DESC LIMIT ? OFFSET ?`
	queryArgs := append(append([]any(nil), args...), limit, offset)
	rows, err := s.readDB.Query(q, queryArgs...)
	if err != nil {
		return nil, 0, stats, err
	}
	defer rows.Close()
	list, err := scanSubscriptions(rows)
	if err != nil {
		return nil, 0, stats, err
	}
	return list, total, stats, nil
}

func (s *Store) FindSubscriptionByDouban(doubanID string, season int) (*model.Subscription, error) {
	rows, err := s.readDB.Query(`SELECT `+subscriptionSelectCols+` FROM subscriptions WHERE douban_id=? AND season=? LIMIT 1`, doubanID, season)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	list, err := scanSubscriptions(rows)
	if err != nil {
		return nil, err
	}
	if len(list) == 0 {
		return nil, sql.ErrNoRows
	}
	return &list[0], nil
}

func (s *Store) DeleteSubscription(id int64) error {
	_, err := s.db.Exec(`DELETE FROM subscriptions WHERE id=?`, id)
	return err
}

// SubtractSubscriptionEpisodes removes multiple episodes from a subscription's missing_episodes_json
// in a single atomic read+write transaction.
func (s *Store) SubtractSubscriptionEpisodes(subID int64, episodes []int) error {
	if len(episodes) == 0 {
		return nil
	}
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	var missingJSON, state, lastSearchStatus string
	var totalEpisodes int
	var completedAt sql.NullTime
	if err := tx.QueryRow(`SELECT missing_episodes_json, total_episodes, state, last_search_status, completed_at FROM subscriptions WHERE id=?`, subID).
		Scan(&missingJSON, &totalEpisodes, &state, &lastSearchStatus, &completedAt); err != nil {
		return err
	}

	var current []int
	_ = json.Unmarshal([]byte(missingJSON), &current)

	removeSet := make(map[int]struct{}, len(episodes))
	for _, ep := range episodes {
		removeSet[ep] = struct{}{}
	}
	remaining := make([]int, 0, len(current))
	for _, ep := range current {
		if _, rm := removeSet[ep]; !rm {
			remaining = append(remaining, ep)
		}
	}
	updatedJSON, _ := json.Marshal(remaining)

	now := time.Now()
	if len(remaining) == 0 && totalEpisodes > 0 {
		state = "completed"
		lastSearchStatus = "completed"
		completedAt = sql.NullTime{Time: now, Valid: true}
	} else if state == "completed" && !completedAt.Valid {
		completedAt = sql.NullTime{Time: now, Valid: true}
	}
	var compVal any
	if completedAt.Valid {
		compVal = completedAt.Time
	}
	if _, err := tx.Exec(`UPDATE subscriptions SET missing_episodes_json=?, state=?, last_search_status=?, completed_at=?, updated_at=? WHERE id=?`,
		string(updatedJSON), state, lastSearchStatus, compVal, now, subID); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) SubtractSubscriptionEpisode(subID int64, episode int) error {
	return s.SubtractSubscriptionEpisodes(subID, []int{episode})
}

func scanSubscriptions(rows *sql.Rows) ([]model.Subscription, error) {
	var list []model.Subscription
	for rows.Next() {
		var sub model.Subscription
		var mtype, missingJSON string
		var preferFree int
		var lastSearched, completedAt sql.NullTime
		if err := rows.Scan(&sub.ID, &sub.Title, &sub.OriginalTitle, &sub.Year, &mtype, &sub.DoubanID, &sub.TMDBID, &sub.IMDbID,
			&sub.Season, &sub.TotalEpisodes, &sub.StartEpisode, &missingJSON, &sub.SearchKeyword,
			&sub.Resolution, &sub.Quality, &sub.IncludeRegex, &sub.ExcludeRegex, &preferFree, &sub.State, &sub.Source,
			&sub.PosterURL, &lastSearched, &sub.LastSearchStatus, &sub.LastSearchMessage,
			&sub.LastCandidates, &sub.LastMatched, &completedAt, &sub.Note, &sub.CreatedAt, &sub.UpdatedAt); err != nil {
			return nil, err
		}
		sub.MediaType = model.MediaType(mtype)
		sub.PreferFree = preferFree == 1
		if lastSearched.Valid {
			sub.LastSearchedAt = lastSearched.Time
		}
		if completedAt.Valid {
			sub.CompletedAt = completedAt.Time
		}
		_ = json.Unmarshal([]byte(missingJSON), &sub.MissingEpisodes)
		list = append(list, sub)
	}
	return list, rows.Err()
}

// --- Subscription Download & Completion History ---

func (s *Store) AddSubscriptionDownload(rec *model.SubscriptionDownload) (int64, error) {
	now := time.Now()
	if rec.MediaType == "" {
		rec.MediaType = model.MediaTypeMovie
	}
	if rec.Site == "" {
		rec.Site = "M-Team"
	}
	if rec.Status == "" {
		rec.Status = "downloading"
	}
	if rec.Source == "" {
		rec.Source = "subscribe"
	}
	if rec.DownloadedAt.IsZero() {
		rec.DownloadedAt = now
	}
	if (rec.Status == "completed" || rec.Status == "organized") && rec.CompletedAt.IsZero() {
		rec.CompletedAt = now
	}
	res, err := s.db.Exec(`INSERT INTO subscription_downloads (
		subscription_id, title, original_title, year, media_type, tmdb_id, douban_id,
		season, total_episodes, episodes, torrent_id, torrent_title, torrent_size, torrent_hash,
		site, status, source, note, downloaded_at, completed_at, updated_at
	) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		rec.SubscriptionID, rec.Title, rec.OriginalTitle, rec.Year, string(rec.MediaType), rec.TMDBID, rec.DoubanID,
		rec.Season, rec.TotalEpisodes, rec.Episodes, rec.TorrentID, rec.TorrentTitle, rec.TorrentSize,
		strings.ToLower(strings.TrimSpace(rec.TorrentHash)),
		rec.Site, rec.Status, rec.Source, rec.Note, rec.DownloadedAt, nullTime(rec.CompletedAt), now)
	if err != nil {
		return 0, err
	}
	id, err := res.LastInsertId()
	rec.ID = id
	return id, err
}

func buildSubscriptionDownloadWhere(status, mediaType string) (string, []any) {
	where := `WHERE 1=1`
	var args []any
	if st := strings.ToLower(strings.TrimSpace(status)); st != "" && st != "all" {
		switch st {
		case "done":
			where += ` AND (sd.status IN ('completed','organized') OR dt.organized = 1 OR dt.progress >= 0.9999)`
		case "organized":
			where += ` AND (sd.status = 'organized' OR dt.organized = 1)`
		case "completed":
			where += ` AND ((sd.status = 'completed' OR (sd.status = 'downloading' AND dt.progress >= 0.9999)) AND COALESCE(dt.organized, 0) = 0)`
		case "downloading":
			where += ` AND sd.status = 'downloading' AND COALESCE(dt.organized, 0) = 0 AND COALESCE(dt.progress, 0) < 0.9999`
		default:
			where += ` AND sd.status = ?`
			args = append(args, st)
		}
	}
	if mt := strings.ToLower(strings.TrimSpace(mediaType)); mt != "" && mt != "all" {
		where += ` AND sd.media_type = ?`
		args = append(args, mt)
	}
	return where, args
}

const subDownloadJoinFrom = `FROM subscription_downloads sd
		LEFT JOIN download_tasks dt ON sd.torrent_hash != '' AND LOWER(dt.hash) = LOWER(sd.torrent_hash)`

func (s *Store) ListSubscriptionDownloads(status, mediaType string, limit int) ([]model.SubscriptionDownload, error) {
	if limit <= 0 {
		limit = 200
	}
	where, args := buildSubscriptionDownloadWhere(status, mediaType)
	q := `SELECT sd.id, sd.subscription_id, sd.title, sd.original_title, sd.year, sd.media_type,
		sd.tmdb_id, sd.douban_id, sd.season, sd.total_episodes, sd.episodes,
		sd.torrent_id, sd.torrent_title, sd.torrent_size, sd.torrent_hash, sd.site,
		CASE
			WHEN dt.organized = 1 THEN 'organized'
			WHEN dt.progress >= 0.9999 AND sd.status = 'downloading' THEN 'completed'
			ELSE sd.status
		END AS effective_status,
		sd.source, sd.note,
		COALESCE(dt.progress, CASE WHEN sd.status IN ('completed','organized') THEN 1.0 ELSE 0.0 END) AS progress,
		sd.downloaded_at, sd.completed_at, sd.updated_at
		` + subDownloadJoinFrom + ` ` + where + `
		ORDER BY COALESCE(sd.completed_at, sd.downloaded_at) DESC, sd.id DESC LIMIT ?`
	args = append(args, limit)
	return s.querySubscriptionDownloads(q, args...)
}

// GetSubscriptionDownloadStats aggregates subscription download history counts across effective statuses.
func (s *Store) GetSubscriptionDownloadStats() (model.SubscriptionHistoryStats, error) {
	var stats model.SubscriptionHistoryStats
	err := s.readDB.QueryRow(`SELECT
		COUNT(1),
		COALESCE(SUM(CASE WHEN sd.status = 'downloading' AND COALESCE(dt.organized, 0) = 0 AND COALESCE(dt.progress, 0) < 0.9999 THEN 1 ELSE 0 END), 0),
		COALESCE(SUM(CASE WHEN (sd.status = 'completed' OR (sd.status = 'downloading' AND dt.progress >= 0.9999)) AND COALESCE(dt.organized, 0) = 0 THEN 1 ELSE 0 END), 0),
		COALESCE(SUM(CASE WHEN sd.status = 'organized' OR dt.organized = 1 THEN 1 ELSE 0 END), 0)
		` + subDownloadJoinFrom).Scan(&stats.Total, &stats.Downloading, &stats.Completed, &stats.Organized)
	return stats, err
}

func (s *Store) ListSubscriptionDownloadsPaged(status, mediaType string, limit, offset int) ([]model.SubscriptionDownload, int, model.SubscriptionHistoryStats, error) {
	if limit <= 0 {
		limit = 20
	}
	if offset < 0 {
		offset = 0
	}
	stats, err := s.GetSubscriptionDownloadStats()
	if err != nil {
		return nil, 0, stats, err
	}
	if stats.Total == 0 {
		return []model.SubscriptionDownload{}, 0, stats, nil
	}

	where, args := buildSubscriptionDownloadWhere(status, mediaType)
	st := strings.ToLower(strings.TrimSpace(status))
	mt := strings.ToLower(strings.TrimSpace(mediaType))

	var total int
	needCount := true
	if mt == "" || mt == "all" {
		switch st {
		case "", "all":
			total = stats.Total
			needCount = false
		case "downloading":
			total = stats.Downloading
			needCount = false
		case "completed":
			total = stats.Completed
			needCount = false
		case "organized":
			total = stats.Organized
			needCount = false
		case "done":
			total = stats.Completed + stats.Organized
			needCount = false
		}
	}
	if needCount {
		if err := s.readDB.QueryRow(`SELECT COUNT(1) `+subDownloadJoinFrom+` `+where, args...).Scan(&total); err != nil {
			return nil, 0, stats, err
		}
	}
	if total == 0 || offset >= total {
		return []model.SubscriptionDownload{}, total, stats, nil
	}
	q := `SELECT sd.id, sd.subscription_id, sd.title, sd.original_title, sd.year, sd.media_type,
		sd.tmdb_id, sd.douban_id, sd.season, sd.total_episodes, sd.episodes,
		sd.torrent_id, sd.torrent_title, sd.torrent_size, sd.torrent_hash, sd.site,
		CASE
			WHEN dt.organized = 1 THEN 'organized'
			WHEN dt.progress >= 0.9999 AND sd.status = 'downloading' THEN 'completed'
			ELSE sd.status
		END AS effective_status,
		sd.source, sd.note,
		COALESCE(dt.progress, CASE WHEN sd.status IN ('completed','organized') THEN 1.0 ELSE 0.0 END) AS progress,
		sd.downloaded_at, sd.completed_at, sd.updated_at
		` + subDownloadJoinFrom + ` ` + where + `
		ORDER BY COALESCE(sd.completed_at, sd.downloaded_at) DESC, sd.id DESC LIMIT ? OFFSET ?`
	queryArgs := append(append([]any(nil), args...), limit, offset)
	list, err := s.querySubscriptionDownloads(q, queryArgs...)
	if err != nil {
		return nil, 0, stats, err
	}
	return list, total, stats, nil
}

func (s *Store) querySubscriptionDownloads(q string, args ...any) ([]model.SubscriptionDownload, error) {
	rows, err := s.readDB.Query(q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var list []model.SubscriptionDownload
	for rows.Next() {
		var r model.SubscriptionDownload
		var mtype string
		var completedAt sql.NullTime
		if err := rows.Scan(&r.ID, &r.SubscriptionID, &r.Title, &r.OriginalTitle, &r.Year, &mtype,
			&r.TMDBID, &r.DoubanID, &r.Season, &r.TotalEpisodes, &r.Episodes,
			&r.TorrentID, &r.TorrentTitle, &r.TorrentSize, &r.TorrentHash, &r.Site,
			&r.Status, &r.Source, &r.Note, &r.Progress, &r.DownloadedAt, &completedAt, &r.UpdatedAt); err != nil {
			return nil, err
		}
		r.MediaType = model.MediaType(mtype)
		if completedAt.Valid {
			r.CompletedAt = completedAt.Time
		}
		list = append(list, r)
	}
	return list, rows.Err()
}

// ListSubscriptionDownloadsBySubID fetches subscription_downloads for a single subscription
// using idx_sub_downloads_sub without joining download_tasks.
func (s *Store) ListSubscriptionDownloadsBySubID(subID int64) ([]model.SubscriptionDownload, error) {
	rows, err := s.readDB.Query(`SELECT id, subscription_id, title, original_title, year, media_type,
		tmdb_id, douban_id, season, total_episodes, episodes,
		torrent_id, torrent_title, torrent_size, torrent_hash, site,
		status, source, note, downloaded_at, completed_at, updated_at
		FROM subscription_downloads WHERE subscription_id=? ORDER BY id DESC`, subID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var list []model.SubscriptionDownload
	for rows.Next() {
		var r model.SubscriptionDownload
		var mtype string
		var completedAt sql.NullTime
		if err := rows.Scan(&r.ID, &r.SubscriptionID, &r.Title, &r.OriginalTitle, &r.Year, &mtype,
			&r.TMDBID, &r.DoubanID, &r.Season, &r.TotalEpisodes, &r.Episodes,
			&r.TorrentID, &r.TorrentTitle, &r.TorrentSize, &r.TorrentHash, &r.Site,
			&r.Status, &r.Source, &r.Note, &r.DownloadedAt, &completedAt, &r.UpdatedAt); err != nil {
			return nil, err
		}
		r.MediaType = model.MediaType(mtype)
		if completedAt.Valid {
			r.CompletedAt = completedAt.Time
		}
		list = append(list, r)
	}
	return list, rows.Err()
}

// HasOrganizedSubscriptionDownload returns true if any download row for subID is already organized.
func (s *Store) HasOrganizedSubscriptionDownload(subID int64) (bool, error) {
	var one int
	err := s.readDB.QueryRow(`SELECT 1 FROM subscription_downloads WHERE subscription_id=? AND status='organized' LIMIT 1`, subID).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

func (s *Store) GetSubscriptionDownload(id int64) (*model.SubscriptionDownload, error) {
	var r model.SubscriptionDownload
	var mtype string
	var completedAt sql.NullTime
	err := s.readDB.QueryRow(`SELECT id, subscription_id, title, original_title, year, media_type,
		tmdb_id, douban_id, season, total_episodes, episodes,
		torrent_id, torrent_title, torrent_size, torrent_hash, site,
		status, source, note, downloaded_at, completed_at, updated_at
		FROM subscription_downloads WHERE id=?`, id).Scan(
		&r.ID, &r.SubscriptionID, &r.Title, &r.OriginalTitle, &r.Year, &mtype,
		&r.TMDBID, &r.DoubanID, &r.Season, &r.TotalEpisodes, &r.Episodes,
		&r.TorrentID, &r.TorrentTitle, &r.TorrentSize, &r.TorrentHash, &r.Site,
		&r.Status, &r.Source, &r.Note, &r.DownloadedAt, &completedAt, &r.UpdatedAt)
	if err != nil {
		return nil, err
	}
	r.MediaType = model.MediaType(mtype)
	if completedAt.Valid {
		r.CompletedAt = completedAt.Time
	}
	return &r, nil
}

func (s *Store) DeleteSubscriptionDownload(id int64) error {
	_, err := s.db.Exec(`DELETE FROM subscription_downloads WHERE id=?`, id)
	return err
}

func (s *Store) MarkSubscriptionDownloadStatusByHash(hash, status string, completedAt time.Time) error {
	h := strings.ToLower(strings.TrimSpace(hash))
	if h == "" {
		return nil
	}
	now := time.Now()
	if completedAt.IsZero() {
		completedAt = now
	}
	if status == "organized" {
		_, err := s.db.Exec(`UPDATE subscription_downloads
			SET status='organized', completed_at=COALESCE(completed_at, ?), updated_at=?
			WHERE LOWER(torrent_hash)=?`, completedAt, now, h)
		return err
	}
	_, err := s.db.Exec(`UPDATE subscription_downloads
		SET status=?, completed_at=COALESCE(completed_at, ?), updated_at=?
		WHERE LOWER(torrent_hash)=? AND status != 'organized'`, status, completedAt, now, h)
	return err
}

// --- Douban Sync History ---

func (s *Store) RecordDoubanSync(item model.DoubanItem, action string) error {
	_, err := s.db.Exec(`INSERT INTO douban_sync_history (douban_id, user_id, interest_type, title, year, media_type, action, synced_at)
		VALUES (?,?,?,?,?,?,?,?)
		ON CONFLICT(douban_id, user_id, interest_type) DO UPDATE SET action=excluded.action, synced_at=excluded.synced_at`,
		item.DoubanID, item.UserID, item.InterestType, item.Title, item.Year, string(item.MediaType), action, time.Now())
	return err
}

func (s *Store) IsDoubanItemSynced(doubanID, userID, interestType string) (bool, error) {
	var one int
	err := s.readDB.QueryRow(`SELECT 1 FROM douban_sync_history WHERE douban_id=? AND user_id=? AND interest_type=? LIMIT 1`,
		doubanID, userID, interestType).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

// ListSyncedDoubanIDs preloads all previously synced douban_id values for a user/interest pair.
func (s *Store) ListSyncedDoubanIDs(userID, interestType string) (map[string]struct{}, error) {
	rows, err := s.readDB.Query(`SELECT douban_id FROM douban_sync_history WHERE user_id=? AND interest_type=?`,
		userID, interestType)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[string]struct{})
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		if id != "" {
			out[id] = struct{}{}
		}
	}
	return out, rows.Err()
}

// --- Emby Items ---

type embyRowSnapshot struct {
	name         string
	origTitle    string
	itemType     string
	year         string
	tmdbID       string
	imdbID       string
	path         string
	libraryName  string
	episodesJSON string
	tagsJSON     string
	genresJSON   string
	status       string
}

func marshalStringSliceJSON(ss []string) string {
	if len(ss) == 0 {
		return "[]"
	}
	b, err := json.Marshal(ss)
	if err != nil {
		return "[]"
	}
	return string(b)
}

func (s *Store) ReplaceEmbyItems(items []model.EmbyItem) error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	if len(items) == 0 {
		if _, err := tx.Exec(`DELETE FROM emby_items`); err != nil {
			return err
		}
		return tx.Commit()
	}

	rows, err := tx.Query(`SELECT id, name, original_title, item_type, year, tmdb_id, imdb_id, path, library_name, episodes_json, tags_json, genres_json, status FROM emby_items`)
	if err != nil {
		return err
	}
	existing := make(map[string]embyRowSnapshot)
	for rows.Next() {
		var id string
		var snap embyRowSnapshot
		if err := rows.Scan(&id, &snap.name, &snap.origTitle, &snap.itemType, &snap.year, &snap.tmdbID, &snap.imdbID, &snap.path, &snap.libraryName, &snap.episodesJSON, &snap.tagsJSON, &snap.genresJSON, &snap.status); err != nil {
			_ = rows.Close()
			return err
		}
		existing[id] = snap
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return err
	}
	if err := rows.Close(); err != nil {
		return err
	}

	// Deduplicate incoming items with last-wins semantics (matching legacy INSERT OR REPLACE).
	lastIdx := make(map[string]int, len(items))
	for i := range items {
		lastIdx[items[i].ID] = i
	}

	var upsertStmt, delStmt *sql.Stmt
	defer func() {
		if upsertStmt != nil {
			_ = upsertStmt.Close()
		}
		if delStmt != nil {
			_ = delStmt.Close()
		}
	}()

	now := time.Now()
	for i, it := range items {
		if lastIdx[it.ID] != i {
			continue
		}
		snap := embyRowSnapshot{
			name:         it.Name,
			origTitle:    it.OrigTitle,
			itemType:     it.ItemType,
			year:         it.Year,
			tmdbID:       it.TMDBID,
			imdbID:       it.IMDbID,
			path:         it.Path,
			libraryName:  it.LibraryName,
			episodesJSON: marshalStringSliceJSON(it.Episodes),
			tagsJSON:     marshalStringSliceJSON(it.Tags),
			genresJSON:   marshalStringSliceJSON(it.Genres),
			status:       it.Status,
		}
		if prev, exists := existing[it.ID]; exists && prev == snap {
			continue
		}
		if upsertStmt == nil {
			upsertStmt, err = tx.Prepare(`INSERT INTO emby_items
				(id, name, original_title, item_type, year, tmdb_id, imdb_id, path, library_name, episodes_json, tags_json, genres_json, status, updated_at)
				VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)
				ON CONFLICT(id) DO UPDATE SET
					name=excluded.name,
					original_title=excluded.original_title,
					item_type=excluded.item_type,
					year=excluded.year,
					tmdb_id=excluded.tmdb_id,
					imdb_id=excluded.imdb_id,
					path=excluded.path,
					library_name=excluded.library_name,
					episodes_json=excluded.episodes_json,
					tags_json=excluded.tags_json,
					genres_json=excluded.genres_json,
					status=excluded.status,
					updated_at=excluded.updated_at`)
			if err != nil {
				return err
			}
		}
		if _, err := upsertStmt.Exec(
			it.ID, snap.name, snap.origTitle, snap.itemType, snap.year, snap.tmdbID, snap.imdbID,
			snap.path, snap.libraryName, snap.episodesJSON, snap.tagsJSON, snap.genresJSON, snap.status, now,
		); err != nil {
			return err
		}
	}

	for id := range existing {
		if _, keep := lastIdx[id]; keep {
			continue
		}
		if delStmt == nil {
			delStmt, err = tx.Prepare(`DELETE FROM emby_items WHERE id=?`)
			if err != nil {
				return err
			}
		}
		if _, err := delStmt.Exec(id); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (s *Store) UpdateEmbyItemTags(itemID string, tags []string) error {
	itemID = strings.TrimSpace(itemID)
	if itemID == "" {
		return nil
	}
	tagsJSON := marshalStringSliceJSON(tags)
	_, err := s.db.Exec(`UPDATE emby_items SET tags_json=?, updated_at=? WHERE id=?`, tagsJSON, time.Now(), itemID)
	return err
}

// BatchUpdateEmbyItemTags updates tags_json for multiple Emby items inside a single transaction.
func (s *Store) BatchUpdateEmbyItemTags(updates map[string][]string) error {
	if len(updates) == 0 {
		return nil
	}
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	stmt, err := tx.Prepare(`UPDATE emby_items SET tags_json=?, updated_at=? WHERE id=?`)
	if err != nil {
		return err
	}
	defer stmt.Close()
	now := time.Now()
	for rawID, tags := range updates {
		itemID := strings.TrimSpace(rawID)
		if itemID == "" {
			continue
		}
		tagsJSON := marshalStringSliceJSON(tags)
		if _, err := stmt.Exec(tagsJSON, now, itemID); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// ListEmbyItemSummaries returns lightweight metadata for all Emby items without loading or
// unmarshaling episodes_json, tags_json, or genres_json, and without an artificial row cap.
func (s *Store) ListEmbyItemSummaries() ([]model.EmbyItem, error) {
	rows, err := s.readDB.Query(`SELECT id, name, original_title, item_type, year, tmdb_id, imdb_id, path, library_name, status, updated_at
		FROM emby_items ORDER BY name ASC, id ASC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var list []model.EmbyItem
	for rows.Next() {
		var it model.EmbyItem
		if err := rows.Scan(&it.ID, &it.Name, &it.OrigTitle, &it.ItemType, &it.Year, &it.TMDBID, &it.IMDbID, &it.Path, &it.LibraryName, &it.Status, &it.UpdatedAt); err != nil {
			return nil, err
		}
		list = append(list, it)
	}
	return list, rows.Err()
}

func (s *Store) ListEmbyItems(itemType string, limit int) ([]model.EmbyItem, error) {
	if limit <= 0 {
		limit = 500
	}
	q := `SELECT id, name, original_title, item_type, year, tmdb_id, imdb_id, path, library_name, episodes_json, tags_json, genres_json, status, updated_at FROM emby_items`
	var args []any
	if itemType != "" {
		q += ` WHERE item_type=?`
		args = append(args, itemType)
	}
	q += ` ORDER BY name ASC LIMIT ?`
	args = append(args, limit)
	return s.queryEmbyItems(q, args...)
}

func (s *Store) ListEmbyItemsPaged(itemType, keyword string, limit, offset int) ([]model.EmbyItem, int, error) {
	if limit <= 0 {
		limit = 20
	}
	if offset < 0 {
		offset = 0
	}
	where := `WHERE 1=1`
	var args []any
	if itemType != "" {
		where += ` AND item_type=?`
		args = append(args, itemType)
	}
	if kw := strings.TrimSpace(keyword); kw != "" {
		pat := likePattern(kw)
		where += ` AND (LOWER(name) LIKE ? ESCAPE '\' OR LOWER(original_title) LIKE ? ESCAPE '\' OR LOWER(library_name) LIKE ? ESCAPE '\' OR LOWER(path) LIKE ? ESCAPE '\' OR LOWER(tmdb_id) LIKE ? ESCAPE '\' OR LOWER(imdb_id) LIKE ? ESCAPE '\' OR LOWER(year) LIKE ? ESCAPE '\' OR LOWER(tags_json) LIKE ? ESCAPE '\')`
		args = append(args, pat, pat, pat, pat, pat, pat, pat, pat)
	}
	var total int
	if err := s.readDB.QueryRow(`SELECT COUNT(1) FROM emby_items `+where, args...).Scan(&total); err != nil {
		return nil, 0, err
	}
	if total == 0 || offset >= total {
		return []model.EmbyItem{}, total, nil
	}
	q := `SELECT id, name, original_title, item_type, year, tmdb_id, imdb_id, path, library_name, episodes_json, tags_json, genres_json, status, updated_at
		FROM emby_items ` + where + ` ORDER BY name ASC, id ASC LIMIT ? OFFSET ?`
	queryArgs := append(append([]any(nil), args...), limit, offset)
	list, err := s.queryEmbyItems(q, queryArgs...)
	if err != nil {
		return nil, 0, err
	}
	return list, total, nil
}

func (s *Store) queryEmbyItems(q string, args ...any) ([]model.EmbyItem, error) {
	rows, err := s.readDB.Query(q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var list []model.EmbyItem
	for rows.Next() {
		var it model.EmbyItem
		var epJSON, tagsJSON, genresJSON string
		if err := rows.Scan(&it.ID, &it.Name, &it.OrigTitle, &it.ItemType, &it.Year, &it.TMDBID, &it.IMDbID, &it.Path, &it.LibraryName, &epJSON, &tagsJSON, &genresJSON, &it.Status, &it.UpdatedAt); err != nil {
			return nil, err
		}
		_ = json.Unmarshal([]byte(epJSON), &it.Episodes)
		_ = json.Unmarshal([]byte(tagsJSON), &it.Tags)
		_ = json.Unmarshal([]byte(genresJSON), &it.Genres)
		list = append(list, it)
	}
	return list, rows.Err()
}

// FindEmbyItemForSubscription finds a matching catalog entry in emby_items for a subscription
// without any artificial row limit:
//  1. Exact indexed lookup by tmdb_id (and item_type when non-empty).
//  2. Case-insensitive SQL lookup by name/original_title, followed by an uncapped normalized
//     title/original_title scan (with ±1 year tolerance when year > 0).
//
// Returns (nil, nil) when no matching item exists.
func (s *Store) FindEmbyItemForSubscription(itemType, tmdbID, title, origTitle string, year int) (*model.EmbyItem, error) {
	normType := normalizeEmbyTypeFilter(itemType)
	tmdbID = strings.TrimSpace(tmdbID)
	title = strings.TrimSpace(title)
	origTitle = strings.TrimSpace(origTitle)

	const selectCols = `SELECT id, name, original_title, item_type, year, tmdb_id, imdb_id, path, library_name, episodes_json, tags_json, genres_json, status, updated_at FROM emby_items`

	// Step 1: Direct indexed lookup by tmdb_id.
	if tmdbID != "" {
		q := selectCols + ` WHERE tmdb_id=?`
		args := []any{tmdbID}
		if normType != "" {
			q += ` AND item_type=?`
			args = append(args, normType)
		}
		q += ` ORDER BY updated_at DESC, id ASC LIMIT 1`
		list, err := s.queryEmbyItems(q, args...)
		if err != nil {
			return nil, err
		}
		if len(list) > 0 {
			it := list[0]
			return &it, nil
		}
	}

	if title == "" && origTitle == "" {
		return nil, nil
	}

	normTitle := normalizeStoreTitle(title)
	normOrig := normalizeStoreTitle(origTitle)

	// Step 2a: Direct case-insensitive SQL match on name / original_title.
	var whereParts []string
	var args []any
	if normType != "" {
		whereParts = append(whereParts, `item_type=?`)
		args = append(args, normType)
	}
	var nameConds []string
	if title != "" {
		nameConds = append(nameConds, `LOWER(name)=LOWER(?)`, `LOWER(original_title)=LOWER(?)`)
		args = append(args, title, title)
	}
	if origTitle != "" && !strings.EqualFold(origTitle, title) {
		nameConds = append(nameConds, `LOWER(name)=LOWER(?)`, `LOWER(original_title)=LOWER(?)`)
		args = append(args, origTitle, origTitle)
	}
	whereParts = append(whereParts, "("+strings.Join(nameConds, " OR ")+")")
	directQ := selectCols + ` WHERE ` + strings.Join(whereParts, " AND ") + ` ORDER BY name ASC, id ASC`
	candidates, err := s.queryEmbyItems(directQ, args...)
	if err != nil {
		return nil, err
	}
	var bestDirect *model.EmbyItem
	bestDirectRank := 1 << 30
	for i := range candidates {
		it := &candidates[i]
		rank, ok := scoreEmbySubMatch(it.Name, it.OrigTitle, it.Year, it.TMDBID, tmdbID, title, origTitle, normTitle, normOrig, year)
		if ok && rank < bestDirectRank {
			bestDirectRank = rank
			cp := *it
			bestDirect = &cp
			if rank == 0 {
				return bestDirect, nil
			}
		}
	}
	if bestDirect != nil {
		return bestDirect, nil
	}

	// Step 2b: Uncapped lightweight scan of matching item_type rows for normalized title/original_title match.
	scanQ := `SELECT id, name, original_title, year, tmdb_id FROM emby_items`
	var scanArgs []any
	if normType != "" {
		scanQ += ` WHERE item_type=?`
		scanArgs = append(scanArgs, normType)
	}
	scanQ += ` ORDER BY name ASC, id ASC`
	rows, err := s.readDB.Query(scanQ, scanArgs...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	bestID := ""
	bestRank := 1 << 30
	for rows.Next() {
		var id, name, itOrig, itYear, itTMDB string
		if err := rows.Scan(&id, &name, &itOrig, &itYear, &itTMDB); err != nil {
			return nil, err
		}
		rank, ok := scoreEmbySubMatch(name, itOrig, itYear, itTMDB, tmdbID, title, origTitle, normTitle, normOrig, year)
		if ok && rank < bestRank {
			bestRank = rank
			bestID = id
			if rank == 0 {
				break
			}
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if bestID == "" {
		return nil, nil
	}
	found, err := s.queryEmbyItems(selectCols+` WHERE id=? LIMIT 1`, bestID)
	if err != nil {
		return nil, err
	}
	if len(found) == 0 {
		return nil, nil
	}
	it := found[0]
	return &it, nil
}

func normalizeEmbyTypeFilter(itemType string) string {
	switch strings.ToLower(strings.TrimSpace(itemType)) {
	case "":
		return ""
	case "movie":
		return "Movie"
	case "series", "tv", "anime":
		return "Series"
	case "video":
		return "Video"
	default:
		return strings.TrimSpace(itemType)
	}
}

func normalizeStoreTitle(s string) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return ""
	}
	var b strings.Builder
	b.Grow(len(s))
	for _, r := range s {
		if r >= 0xFF01 && r <= 0xFF5E {
			r -= 0xFEE0
		}
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			b.WriteRune(unicode.ToLower(r))
		}
	}
	return b.String()
}

func parseEmbyItemYear(raw string) int {
	raw = strings.TrimSpace(raw)
	if len(raw) < 4 {
		return 0
	}
	y, err := strconv.Atoi(raw[:4])
	if err != nil || y < 1800 || y > 2200 {
		return 0
	}
	return y
}

func scoreEmbySubMatch(
	name, itemOrig, itemYearStr, itemTMDB string,
	queryTMDB, rawTitle, rawOrig, normTitle, normOrig string,
	queryYear int,
) (int, bool) {
	itemTMDB = strings.TrimSpace(itemTMDB)
	if queryTMDB != "" && itemTMDB != "" && itemTMDB != queryTMDB {
		return 0, false
	}

	normName := normalizeStoreTitle(name)
	normItemOrig := normalizeStoreTitle(itemOrig)

	titleMatched := (normTitle != "" && (normName == normTitle || normItemOrig == normTitle)) ||
		(rawTitle != "" && (strings.EqualFold(strings.TrimSpace(name), rawTitle) || strings.EqualFold(strings.TrimSpace(itemOrig), rawTitle)))
	origMatched := !titleMatched &&
		((normOrig != "" && (normName == normOrig || normItemOrig == normOrig)) ||
			(rawOrig != "" && (strings.EqualFold(strings.TrimSpace(name), rawOrig) || strings.EqualFold(strings.TrimSpace(itemOrig), rawOrig))))

	if !titleMatched && !origMatched {
		return 0, false
	}

	yearRank := 0
	if queryYear > 0 {
		itYear := parseEmbyItemYear(itemYearStr)
		switch {
		case itYear == queryYear:
			yearRank = 0
		case itYear > 0:
			diff := itYear - queryYear
			if diff < 0 {
				diff = -diff
			}
			if diff > 1 {
				return 0, false
			}
			yearRank = 1
		default:
			yearRank = 2
		}
	}

	rank := yearRank * 2
	if origMatched {
		rank++
	}
	return rank, true
}

// --- Emby Audit Reports ---

func encodeMaybeGzipBlob(raw []byte) any {
	if len(raw) < 1024 {
		return string(raw)
	}
	var buf bytes.Buffer
	gz, err := gzip.NewWriterLevel(&buf, gzip.BestSpeed)
	if err != nil {
		return string(raw)
	}
	if _, err := gz.Write(raw); err != nil {
		_ = gz.Close()
		return string(raw)
	}
	if err := gz.Close(); err != nil {
		return string(raw)
	}
	if buf.Len() >= len(raw) {
		return string(raw)
	}
	return buf.Bytes()
}

func isGzipBytes(b []byte) bool {
	return len(b) >= 2 && b[0] == 0x1f && b[1] == 0x8b
}

func decodeMaybeGzipBlob(raw []byte) ([]byte, error) {
	if !isGzipBytes(raw) {
		return raw, nil
	}
	gr, err := gzip.NewReader(bytes.NewReader(raw))
	if err != nil {
		return nil, err
	}
	defer gr.Close()
	return io.ReadAll(gr)
}

func (s *Store) SaveEmbyAuditReport(report *model.EmbyAuditReport) error {
	if report == nil || strings.TrimSpace(report.ID) == "" {
		return errors.New("audit report or id is empty")
	}
	createdAt := report.FinishedAt
	if createdAt.IsZero() {
		createdAt = report.StartedAt
	}
	if createdAt.IsZero() {
		createdAt = time.Now()
	}
	raw, err := json.Marshal(report)
	if err != nil {
		return err
	}
	sum := sha256.Sum256(raw)
	etag := fmt.Sprintf("%s-%x", report.ID, sum[:8])
	stored := encodeMaybeGzipBlob(raw)
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.Exec(`INSERT OR REPLACE INTO emby_audit_reports (id, created_at, report_json, etag) VALUES (?,?,?,?)`,
		report.ID, createdAt, stored, etag); err != nil {
		return err
	}
	// Retain latest 10 audit reports to keep SQLite compact.
	if _, err := tx.Exec(`DELETE FROM emby_audit_reports WHERE id NOT IN (SELECT id FROM emby_audit_reports ORDER BY created_at DESC LIMIT 10)`); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) GetLatestEmbyAuditReport() (*model.EmbyAuditReport, error) {
	var raw []byte
	err := s.readDB.QueryRow(`SELECT report_json FROM emby_audit_reports ORDER BY created_at DESC LIMIT 1`).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	plain, err := decodeMaybeGzipBlob(raw)
	if err != nil {
		return nil, err
	}
	var report model.EmbyAuditReport
	if err := json.Unmarshal(plain, &report); err != nil {
		return nil, err
	}
	return &report, nil
}

// GetLatestEmbyAuditReportID returns only the ID of the newest audit report without reading report_json.
func (s *Store) GetLatestEmbyAuditReportID() (string, error) {
	var id string
	err := s.readDB.QueryRow(`SELECT id FROM emby_audit_reports ORDER BY created_at DESC LIMIT 1`).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	return id, nil
}

// GetLatestEmbyAuditReportETag returns the content-sensitive ETag of the newest audit report
// (falling back to id for legacy rows with empty etag) without reading report_json.
func (s *Store) GetLatestEmbyAuditReportETag() (string, error) {
	var etag string
	err := s.readDB.QueryRow(`SELECT CASE WHEN etag != '' THEN etag ELSE id END FROM emby_audit_reports ORDER BY created_at DESC LIMIT 1`).Scan(&etag)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	return etag, nil
}

// GetLatestEmbyAuditReportRaw returns the newest audit report content ETag (or legacy ID)
// and uncompressed raw JSON bytes without json.Unmarshal.
func (s *Store) GetLatestEmbyAuditReportRaw() (string, []byte, error) {
	var etag string
	var raw []byte
	err := s.readDB.QueryRow(`SELECT CASE WHEN etag != '' THEN etag ELSE id END, report_json FROM emby_audit_reports ORDER BY created_at DESC LIMIT 1`).Scan(&etag, &raw)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil, nil
	}
	if err != nil {
		return "", nil, err
	}
	plain, err := decodeMaybeGzipBlob(raw)
	if err != nil {
		return "", nil, err
	}
	return etag, plain, nil
}

// GetLatestEmbyAuditReportStored returns the newest audit report ETag, raw stored bytes, and
// whether those bytes are already gzip-compressed (enabling zero-recompress HTTP responses).
func (s *Store) GetLatestEmbyAuditReportStored() (etag string, payload []byte, gzipped bool, err error) {
	err = s.readDB.QueryRow(`SELECT CASE WHEN etag != '' THEN etag ELSE id END, report_json FROM emby_audit_reports ORDER BY created_at DESC LIMIT 1`).Scan(&etag, &payload)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil, false, nil
	}
	if err != nil {
		return "", nil, false, err
	}
	return etag, payload, isGzipBytes(payload), nil
}

func (s *Store) ListEmbyAuditReports(limit int) ([]model.EmbyAuditReport, error) {
	if limit <= 0 {
		limit = 10
	}
	rows, err := s.readDB.Query(`SELECT report_json FROM emby_audit_reports ORDER BY created_at DESC LIMIT ?`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var list []model.EmbyAuditReport
	for rows.Next() {
		var raw []byte
		if err := rows.Scan(&raw); err != nil {
			return nil, err
		}
		plain, decErr := decodeMaybeGzipBlob(raw)
		if decErr != nil {
			continue
		}
		var rep model.EmbyAuditReport
		if err := json.Unmarshal(plain, &rep); err == nil {
			list = append(list, rep)
		}
	}
	return list, rows.Err()
}

// --- Organize Records ---

const insertOrganizeRecordSQL = `INSERT INTO organize_records (
		run_id, source_type, torrent_hash, source_path, target_path, quarantine_path, transfer_mode,
		media_type, title, year, tmdb_id, season, episode, secondary_category, used_ai, ai_confidence,
		status, message, file_size, created_at
	) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`

const organizedRecordPredicate = `(+status='success' OR (+status='skipped' AND transfer_mode='exists'))`

const upsertOrganizedSourceSQL = `INSERT INTO organized_sources (source_path, target_path, transfer_mode, organized_at)
	VALUES (?,?,?,?)
	ON CONFLICT(source_path) DO UPDATE SET
		target_path=CASE WHEN excluded.target_path != '' THEN excluded.target_path ELSE organized_sources.target_path END,
		transfer_mode=CASE WHEN excluded.transfer_mode != '' THEN excluded.transfer_mode ELSE organized_sources.transfer_mode END,
		organized_at=excluded.organized_at`

func isOrganizedRecordStatus(status, transferMode string) bool {
	return status == "success" || (status == "skipped" && transferMode == "exists")
}

func (s *Store) AddOrganizeRecord(rec *model.OrganizeRecord) (int64, error) {
	now := time.Now()
	if rec.CreatedAt.IsZero() {
		rec.CreatedAt = now
	}
	if rec.SourcePath != "" && isOrganizedRecordStatus(rec.Status, rec.TransferMode) {
		tx, err := s.db.Begin()
		if err != nil {
			return 0, err
		}
		defer func() { _ = tx.Rollback() }()
		res, err := tx.Exec(insertOrganizeRecordSQL,
			rec.RunID, rec.SourceType, rec.TorrentHash, rec.SourcePath, rec.TargetPath, rec.QuarantinePath, rec.TransferMode,
			string(rec.MediaType), rec.Title, rec.Year, rec.TMDBID, rec.Season, rec.Episode, rec.SecondaryCat,
			boolToInt(rec.UsedAI), rec.AIConfidence, rec.Status, rec.Message, rec.FileSize, rec.CreatedAt)
		if err != nil {
			return 0, err
		}
		if _, err := tx.Exec(upsertOrganizedSourceSQL, rec.SourcePath, rec.TargetPath, rec.TransferMode, rec.CreatedAt); err != nil {
			return 0, err
		}
		if err := tx.Commit(); err != nil {
			return 0, err
		}
		id, err := res.LastInsertId()
		rec.ID = id
		return id, err
	}
	res, err := s.db.Exec(insertOrganizeRecordSQL,
		rec.RunID, rec.SourceType, rec.TorrentHash, rec.SourcePath, rec.TargetPath, rec.QuarantinePath, rec.TransferMode,
		string(rec.MediaType), rec.Title, rec.Year, rec.TMDBID, rec.Season, rec.Episode, rec.SecondaryCat,
		boolToInt(rec.UsedAI), rec.AIConfidence, rec.Status, rec.Message, rec.FileSize, rec.CreatedAt)
	if err != nil {
		return 0, err
	}
	id, err := res.LastInsertId()
	rec.ID = id
	return id, err
}

// MarkOrganizeRecordsIgnored marks matching failed/unknown organize_records rows as 'ignored'
// and appends "已手动忽略" to their message so audit/history views immediately reflect user dismissal.
func (s *Store) MarkOrganizeRecordsIgnored(torrentHash, sourcePath string) (int64, error) {
	hash := strings.ToLower(strings.TrimSpace(torrentHash))
	src := strings.TrimSpace(sourcePath)
	if hash == "" && src == "" {
		return 0, nil
	}

	var conds []string
	var args []any
	if hash != "" {
		conds = append(conds, `LOWER(torrent_hash)=?`)
		args = append(args, hash)
	}
	if src != "" {
		conds = append(conds, `source_path=?`)
		args = append(args, src)
	}

	q := `UPDATE organize_records
		SET status='ignored',
			message=CASE
				WHEN TRIM(COALESCE(message, ''))='' THEN '已手动忽略'
				WHEN INSTR(message, '已手动忽略') > 0 THEN message
				ELSE message || '（已手动忽略）'
			END
		WHERE status IN ('failed', 'unknown') AND (` + strings.Join(conds, " OR ") + `)`
	res, err := s.db.Exec(q, args...)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

// FindLatestFailedOrganizeSourceType looks up the most recent failed/unknown organize_records
// (or organize_failures) source_type matching torrentHash and/or sourcePath.
func (s *Store) FindLatestFailedOrganizeSourceType(torrentHash, sourcePath string) (string, error) {
	hash := strings.ToLower(strings.TrimSpace(torrentHash))
	src := strings.TrimSpace(sourcePath)
	if hash == "" && src == "" {
		return "", nil
	}

	var conds []string
	var args []any
	if hash != "" {
		conds = append(conds, `LOWER(torrent_hash)=?`)
		args = append(args, hash)
	}
	if src != "" {
		conds = append(conds, `source_path=?`)
		args = append(args, src)
	}

	var sourceType string
	q := `SELECT source_type FROM organize_records WHERE status IN ('failed', 'unknown') AND (` + strings.Join(conds, " OR ") + `) ORDER BY id DESC LIMIT 1`
	err := s.readDB.QueryRow(q, args...).Scan(&sourceType)
	if err == nil && strings.TrimSpace(sourceType) != "" {
		return strings.ToLower(strings.TrimSpace(sourceType)), nil
	}
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return "", err
	}

	if src != "" {
		var failType string
		err = s.readDB.QueryRow(`SELECT source_type FROM organize_failures WHERE source_path=? LIMIT 1`, src).Scan(&failType)
		if err == nil && strings.TrimSpace(failType) != "" {
			return strings.ToLower(strings.TrimSpace(failType)), nil
		}
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return "", err
		}
	}
	return "", nil
}

// AddOrganizeRecordsBatch inserts multiple organize_records in a single transaction with a prepared statement.
func (s *Store) AddOrganizeRecordsBatch(recs []*model.OrganizeRecord) error {
	if len(recs) == 0 {
		return nil
	}
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	stmt, err := tx.Prepare(insertOrganizeRecordSQL)
	if err != nil {
		return err
	}
	defer stmt.Close()
	var ledgerStmt *sql.Stmt
	defer func() {
		if ledgerStmt != nil {
			_ = ledgerStmt.Close()
		}
	}()
	now := time.Now()
	for _, rec := range recs {
		if rec == nil {
			continue
		}
		if rec.CreatedAt.IsZero() {
			rec.CreatedAt = now
		}
		res, err := stmt.Exec(
			rec.RunID, rec.SourceType, rec.TorrentHash, rec.SourcePath, rec.TargetPath, rec.QuarantinePath, rec.TransferMode,
			string(rec.MediaType), rec.Title, rec.Year, rec.TMDBID, rec.Season, rec.Episode, rec.SecondaryCat,
			boolToInt(rec.UsedAI), rec.AIConfidence, rec.Status, rec.Message, rec.FileSize, rec.CreatedAt,
		)
		if err != nil {
			return err
		}
		if id, idErr := res.LastInsertId(); idErr == nil {
			rec.ID = id
		}
		if rec.SourcePath != "" && isOrganizedRecordStatus(rec.Status, rec.TransferMode) {
			if ledgerStmt == nil {
				ledgerStmt, err = tx.Prepare(upsertOrganizedSourceSQL)
				if err != nil {
					return err
				}
			}
			if _, err := ledgerStmt.Exec(rec.SourcePath, rec.TargetPath, rec.TransferMode, rec.CreatedAt); err != nil {
				return err
			}
		}
	}
	return tx.Commit()
}

func (s *Store) HasOrganizedSource(sourcePath string) (bool, error) {
	if sourcePath == "" {
		return false, nil
	}
	var one int
	err := s.readDB.QueryRow(`SELECT 1 FROM organized_sources WHERE source_path=? LIMIT 1`, sourcePath).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

// HasOrganizedSourcesBatch checks multiple source_path values in chunked IN (...) queries
// against the compact organized_sources PK ledger.
func (s *Store) HasOrganizedSourcesBatch(paths []string) (map[string]struct{}, error) {
	out := make(map[string]struct{})
	if len(paths) == 0 {
		return out, nil
	}
	uniq := make([]string, 0, len(paths))
	seen := make(map[string]struct{}, len(paths))
	for _, p := range paths {
		if p == "" {
			continue
		}
		if _, ok := seen[p]; ok {
			continue
		}
		seen[p] = struct{}{}
		uniq = append(uniq, p)
	}
	const chunkSize = 400
	for start := 0; start < len(uniq); start += chunkSize {
		end := min(start+chunkSize, len(uniq))
		chunk := uniq[start:end]
		placeholders := strings.Repeat("?,", len(chunk)-1) + "?"
		args := make([]any, len(chunk))
		for i, v := range chunk {
			args[i] = v
		}
		q := fmt.Sprintf("SELECT source_path FROM organized_sources WHERE source_path IN (%s)", placeholders)
		rows, err := s.readDB.Query(q, args...)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var p string
			if err := rows.Scan(&p); err != nil {
				_ = rows.Close()
				return nil, err
			}
			if p != "" {
				out[p] = struct{}{}
			}
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return nil, err
		}
		if err := rows.Close(); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// ListOrganizedSources preloads organized source_path values from the compact organized_sources
// primary-key index, optionally restricted to paths beginning with prefix using a PK range scan.
func (s *Store) ListOrganizedSources(prefix string) (map[string]struct{}, error) {
	var (
		rows *sql.Rows
		err  error
	)
	if prefix == "" {
		rows, err = s.readDB.Query(`SELECT source_path FROM organized_sources`)
	} else if upper, ok := utf8PrefixUpperBound(prefix); ok {
		rows, err = s.readDB.Query(`SELECT source_path FROM organized_sources WHERE source_path >= ? AND source_path < ?`, prefix, upper)
	} else {
		rows, err = s.readDB.Query(`SELECT source_path FROM organized_sources WHERE source_path >= ?`, prefix)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[string]struct{})
	for rows.Next() {
		var p string
		if err := rows.Scan(&p); err != nil {
			return nil, err
		}
		if p != "" {
			out[p] = struct{}{}
		}
	}
	return out, rows.Err()
}

// --- Organize Failure Retry Tracking ---

// UpsertOrganizeFailuresBatch persists per-file organize failure / backoff records in one transaction.
func (s *Store) UpsertOrganizeFailuresBatch(items []*model.OrganizeFailure) error {
	if len(items) == 0 {
		return nil
	}
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	stmt, err := tx.Prepare(`INSERT INTO organize_failures (
		source_path, source_type, torrent_hash, status, message, attempts, permanent, last_failed_at, next_retry_at
	) VALUES (?,?,?,?,?,?,?,?,?)
	ON CONFLICT(source_path) DO UPDATE SET
		source_type=excluded.source_type,
		torrent_hash=CASE WHEN excluded.torrent_hash != '' THEN excluded.torrent_hash ELSE organize_failures.torrent_hash END,
		status=excluded.status,
		message=excluded.message,
		attempts=excluded.attempts,
		permanent=excluded.permanent,
		last_failed_at=excluded.last_failed_at,
		next_retry_at=excluded.next_retry_at`)
	if err != nil {
		return err
	}
	defer stmt.Close()
	now := time.Now()
	for _, f := range items {
		if f == nil || strings.TrimSpace(f.SourcePath) == "" {
			continue
		}
		lastFailed := f.LastFailedAt
		if lastFailed.IsZero() {
			lastFailed = now
		}
		status := strings.TrimSpace(f.Status)
		if status == "" {
			status = "failed"
		}
		attempts := f.Attempts
		if attempts <= 0 {
			attempts = 1
		}
		if _, err := stmt.Exec(
			f.SourcePath,
			strings.TrimSpace(f.SourceType),
			normalizeHash(f.TorrentHash),
			status,
			f.Message,
			attempts,
			boolToInt(f.Permanent),
			lastFailed,
			nullTime(f.NextRetryAt),
		); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// GetOrganizeFailuresBatch fetches tracked failure states for the specified source paths.
func (s *Store) GetOrganizeFailuresBatch(paths []string) (map[string]model.OrganizeFailure, error) {
	out := make(map[string]model.OrganizeFailure)
	if len(paths) == 0 {
		return out, nil
	}
	uniq := make([]string, 0, len(paths))
	seen := make(map[string]struct{}, len(paths))
	for _, p := range paths {
		if p == "" {
			continue
		}
		if _, ok := seen[p]; ok {
			continue
		}
		seen[p] = struct{}{}
		uniq = append(uniq, p)
	}
	const chunkSize = 400
	for start := 0; start < len(uniq); start += chunkSize {
		end := min(start+chunkSize, len(uniq))
		chunk := uniq[start:end]
		placeholders := strings.Repeat("?,", len(chunk)-1) + "?"
		args := make([]any, len(chunk))
		for i, v := range chunk {
			args[i] = v
		}
		q := fmt.Sprintf(`SELECT source_path, source_type, torrent_hash, status, message, attempts, permanent, last_failed_at, next_retry_at
			FROM organize_failures WHERE source_path IN (%s)`, placeholders)
		rows, err := s.readDB.Query(q, args...)
		if err != nil {
			return nil, err
		}
		if err := scanOrganizeFailuresInto(rows, out); err != nil {
			_ = rows.Close()
			return nil, err
		}
		if err := rows.Close(); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// ListOrganizeFailures preloads tracked organize failure records, optionally restricted to paths beginning with prefix.
func (s *Store) ListOrganizeFailures(prefix string) (map[string]model.OrganizeFailure, error) {
	var (
		rows *sql.Rows
		err  error
	)
	const cols = `SELECT source_path, source_type, torrent_hash, status, message, attempts, permanent, last_failed_at, next_retry_at FROM organize_failures`
	if prefix == "" {
		rows, err = s.readDB.Query(cols)
	} else if upper, ok := utf8PrefixUpperBound(prefix); ok {
		rows, err = s.readDB.Query(cols+` WHERE source_path >= ? AND source_path < ?`, prefix, upper)
	} else {
		rows, err = s.readDB.Query(cols+` WHERE source_path >= ?`, prefix)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[string]model.OrganizeFailure)
	if err := scanOrganizeFailuresInto(rows, out); err != nil {
		return nil, err
	}
	return out, nil
}

func scanOrganizeFailuresInto(rows *sql.Rows, out map[string]model.OrganizeFailure) error {
	for rows.Next() {
		var f model.OrganizeFailure
		var perm int
		var nextRetry sql.NullTime
		if err := rows.Scan(&f.SourcePath, &f.SourceType, &f.TorrentHash, &f.Status, &f.Message, &f.Attempts, &perm, &f.LastFailedAt, &nextRetry); err != nil {
			return err
		}
		f.Permanent = perm == 1
		if nextRetry.Valid {
			f.NextRetryAt = nextRetry.Time
		}
		if f.SourcePath != "" {
			out[f.SourcePath] = f
		}
	}
	return rows.Err()
}

// DeleteOrganizeFailuresByPaths removes failure tracking rows for the given source paths.
func (s *Store) DeleteOrganizeFailuresByPaths(paths []string) error {
	if len(paths) == 0 {
		return nil
	}
	uniq := make([]string, 0, len(paths))
	seen := make(map[string]struct{}, len(paths))
	for _, p := range paths {
		if p == "" {
			continue
		}
		if _, ok := seen[p]; ok {
			continue
		}
		seen[p] = struct{}{}
		uniq = append(uniq, p)
	}
	if len(uniq) == 0 {
		return nil
	}
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	stmt, err := tx.Prepare(`DELETE FROM organize_failures WHERE source_path=?`)
	if err != nil {
		return err
	}
	defer stmt.Close()
	for _, p := range uniq {
		if _, err := stmt.Exec(p); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// DeleteOrganizeFailuresByHash removes all failure tracking rows associated with a torrent hash.
func (s *Store) DeleteOrganizeFailuresByHash(hash string) error {
	h := normalizeHash(hash)
	if h == "" {
		return nil
	}
	_, err := s.db.Exec(`DELETE FROM organize_failures WHERE LOWER(torrent_hash)=?`, h)
	return err
}

// DeleteAllOrganizeFailures removes tracked organize_failures rows, optionally restricted by sourceType.
func (s *Store) DeleteAllOrganizeFailures(sourceType string) (int64, error) {
	st := strings.TrimSpace(sourceType)
	var (
		res sql.Result
		err error
	)
	if st == "" {
		res, err = s.db.Exec(`DELETE FROM organize_failures`)
	} else {
		res, err = s.db.Exec(`DELETE FROM organize_failures WHERE source_type=?`, st)
	}
	if err != nil {
		return 0, err
	}
	affected, _ := res.RowsAffected()
	return affected, nil
}

// OrganizeDashboardStats holds aggregated metrics for the recent organize records window.
type OrganizeDashboardStats struct {
	RecentTotal, RecentSuccess, RecentFailed, RecentAIUsed int
}

func (s *Store) GetRecentOrganizeStats(limit int) (OrganizeDashboardStats, error) {
	if limit <= 0 {
		limit = 100
	}
	var st OrganizeDashboardStats
	err := s.readDB.QueryRow(`SELECT
		COUNT(1),
		COALESCE(SUM(CASE WHEN status='success' THEN 1 ELSE 0 END), 0),
		COALESCE(SUM(CASE WHEN status='failed' THEN 1 ELSE 0 END), 0),
		COALESCE(SUM(CASE WHEN used_ai=1 THEN 1 ELSE 0 END), 0)
		FROM (SELECT status, used_ai FROM organize_records ORDER BY id DESC LIMIT ?)`, limit).
		Scan(&st.RecentTotal, &st.RecentSuccess, &st.RecentFailed, &st.RecentAIUsed)
	return st, err
}

func (s *Store) ListOrganizeRecords(limit int) ([]model.OrganizeRecord, error) {
	if limit <= 0 {
		limit = 200
	}
	return s.queryOrganizeRecords(`SELECT id, run_id, source_type, torrent_hash, source_path, target_path, quarantine_path, transfer_mode,
		media_type, title, year, tmdb_id, season, episode, secondary_category, used_ai, ai_confidence,
		status, message, file_size, created_at
		FROM organize_records ORDER BY id DESC LIMIT ?`, limit)
}

func (s *Store) ListOrganizeRecordsPaged(status, keyword string, limit, offset int) ([]model.OrganizeRecord, int, error) {
	if limit <= 0 {
		limit = 20
	}
	if offset < 0 {
		offset = 0
	}
	where := `WHERE 1=1`
	var args []any
	if st := strings.TrimSpace(status); st != "" && st != "all" {
		where += ` AND status=?`
		args = append(args, st)
	}
	if kw := strings.TrimSpace(keyword); kw != "" {
		pat := likePattern(kw)
		where += ` AND (LOWER(title) LIKE ? ESCAPE '\' OR LOWER(source_path) LIKE ? ESCAPE '\' OR LOWER(target_path) LIKE ? ESCAPE '\' OR LOWER(message) LIKE ? ESCAPE '\' OR LOWER(source_type) LIKE ? ESCAPE '\' OR LOWER(year) LIKE ? ESCAPE '\')`
		args = append(args, pat, pat, pat, pat, pat, pat)
	}
	var total int
	if err := s.readDB.QueryRow(`SELECT COUNT(1) FROM organize_records `+where, args...).Scan(&total); err != nil {
		return nil, 0, err
	}
	if total == 0 || offset >= total {
		return []model.OrganizeRecord{}, total, nil
	}
	q := `SELECT id, run_id, source_type, torrent_hash, source_path, target_path, quarantine_path, transfer_mode,
		media_type, title, year, tmdb_id, season, episode, secondary_category, used_ai, ai_confidence,
		status, message, file_size, created_at
		FROM organize_records ` + where + ` ORDER BY id DESC LIMIT ? OFFSET ?`
	queryArgs := append(append([]any(nil), args...), limit, offset)
	list, err := s.queryOrganizeRecords(q, queryArgs...)
	if err != nil {
		return nil, 0, err
	}
	return list, total, nil
}

func (s *Store) queryOrganizeRecords(q string, args ...any) ([]model.OrganizeRecord, error) {
	rows, err := s.readDB.Query(q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var list []model.OrganizeRecord
	for rows.Next() {
		var r model.OrganizeRecord
		var mtype string
		var usedAI int
		if err := rows.Scan(&r.ID, &r.RunID, &r.SourceType, &r.TorrentHash, &r.SourcePath, &r.TargetPath, &r.QuarantinePath,
			&r.TransferMode, &mtype, &r.Title, &r.Year, &r.TMDBID, &r.Season, &r.Episode, &r.SecondaryCat,
			&usedAI, &r.AIConfidence, &r.Status, &r.Message, &r.FileSize, &r.CreatedAt); err != nil {
			return nil, err
		}
		r.MediaType = model.MediaType(mtype)
		r.UsedAI = usedAI == 1
		list = append(list, r)
	}
	return list, rows.Err()
}

// --- KV Cache & Maintenance ---

func (s *Store) CacheGet(key string) (string, bool) {
	var val string
	var exp time.Time
	err := s.readDB.QueryRow(`SELECT value, expires_at FROM kv_cache WHERE key=?`, key).Scan(&val, &exp)
	if err != nil || time.Now().After(exp) {
		return "", false
	}
	return val, true
}

const cachePurgeEveryWrites = 512

func (s *Store) maybePurgeExpiredCache(now time.Time) {
	if s.cacheWrites.Add(1)%cachePurgeEveryWrites == 0 {
		_, _ = s.db.Exec(`DELETE FROM kv_cache WHERE expires_at < ?`, now)
	}
}

func (s *Store) CacheSet(key, value string, ttl time.Duration) error {
	now := time.Now()
	_, err := s.db.Exec(`INSERT INTO kv_cache (key, value, expires_at) VALUES (?,?,?)
		ON CONFLICT(key) DO UPDATE SET value=excluded.value, expires_at=excluded.expires_at`,
		key, value, now.Add(ttl))
	if err != nil {
		return err
	}
	s.maybePurgeExpiredCache(now)
	return nil
}

// CacheSetBatch writes multiple kv_cache entries in a single transaction using a prepared upsert.
func (s *Store) CacheSetBatch(entries map[string]string, ttl time.Duration) error {
	if len(entries) == 0 {
		return nil
	}
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	stmt, err := tx.Prepare(`INSERT INTO kv_cache (key, value, expires_at) VALUES (?,?,?)
		ON CONFLICT(key) DO UPDATE SET value=excluded.value, expires_at=excluded.expires_at`)
	if err != nil {
		return err
	}
	defer stmt.Close()
	now := time.Now()
	exp := now.Add(ttl)
	written := 0
	for k, v := range entries {
		if k == "" {
			continue
		}
		if _, err := stmt.Exec(k, v, exp); err != nil {
			return err
		}
		written++
	}
	if written == 0 {
		return nil
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	s.maybePurgeExpiredCache(now)
	return nil
}

// PurgeExpiredCache deletes all expired rows from kv_cache using idx_kv_cache_expires.
func (s *Store) PurgeExpiredCache() (int64, error) {
	res, err := s.db.Exec(`DELETE FROM kv_cache WHERE expires_at < ?`, time.Now())
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

// MaintenanceResult summarizes rows pruned by RunMaintenance.
type MaintenanceResult struct {
	ExpiredCacheDeleted        int64
	OldRemovedDownloadsDeleted int64
	OldRemovedBrushDeleted     int64
	OldNonSuccessOrgDeleted    int64
}

// RunMaintenance purges expired cache entries and aged historical rows, analyzes all tables via
// PRAGMA optimize=0x10002, and performs a best-effort WAL truncate checkpoint.
func (s *Store) RunMaintenance(ctx context.Context) (MaintenanceResult, error) {
	var out MaintenanceResult
	now := time.Now()

	res, err := s.db.ExecContext(ctx, `DELETE FROM kv_cache WHERE expires_at < ?`, now)
	if err != nil {
		return out, fmt.Errorf("purge expired kv_cache: %w", err)
	}
	out.ExpiredCacheDeleted, _ = res.RowsAffected()

	dlCutoff := now.Add(-30 * 24 * time.Hour)
	res, err = s.db.ExecContext(ctx, `DELETE FROM download_tasks WHERE state='removed' AND updated_at < ?`, dlCutoff)
	if err != nil {
		return out, fmt.Errorf("purge old removed download_tasks: %w", err)
	}
	out.OldRemovedDownloadsDeleted, _ = res.RowsAffected()

	brushCutoff := now.Add(-180 * 24 * time.Hour)
	res, err = s.db.ExecContext(ctx, `DELETE FROM brush_torrents WHERE removed=1 AND updated_at < ?`, brushCutoff)
	if err != nil {
		return out, fmt.Errorf("purge old removed brush_torrents: %w", err)
	}
	out.OldRemovedBrushDeleted, _ = res.RowsAffected()

	orgCutoff := now.Add(-90 * 24 * time.Hour)
	res, err = s.db.ExecContext(ctx, `DELETE FROM organize_records WHERE status != 'success' AND NOT (status = 'skipped' AND transfer_mode = 'exists') AND created_at < ?`, orgCutoff)
	if err != nil {
		return out, fmt.Errorf("purge old non-success organize_records: %w", err)
	}
	out.OldNonSuccessOrgDeleted, _ = res.RowsAffected()

	// Cap surviving non-success non-exists audit rows so bursts can never bloat velabox.db.
	var remainingNonSucc int
	if err := s.db.QueryRowContext(ctx, `SELECT COUNT(1) FROM organize_records WHERE status != 'success' AND NOT (status = 'skipped' AND transfer_mode = 'exists')`).Scan(&remainingNonSucc); err == nil && remainingNonSucc > maxRetainedNonSuccessOrgRecords {
		if capRes, capErr := s.db.ExecContext(ctx, `DELETE FROM organize_records
			WHERE status != 'success' AND NOT (status = 'skipped' AND transfer_mode = 'exists')
			  AND id NOT IN (
				SELECT id FROM organize_records
				WHERE status != 'success' AND NOT (status = 'skipped' AND transfer_mode = 'exists')
				ORDER BY id DESC LIMIT ?
			  )`, maxRetainedNonSuccessOrgRecords); capErr == nil {
			if n, _ := capRes.RowsAffected(); n > 0 {
				out.OldNonSuccessOrgDeleted += n
			}
		}
	}

	// Incrementally reclaim freed pages when auto_vacuum=INCREMENTAL is active.
	_, _ = s.db.ExecContext(ctx, `PRAGMA incremental_vacuum(400)`)

	if _, err := s.db.ExecContext(ctx, `PRAGMA optimize=0x10002`); err != nil {
		return out, fmt.Errorf("sqlite pragma optimize: %w", err)
	}
	// Best-effort WAL truncate checkpoint; non-fatal if concurrent readers are active.
	var busy, logFrames, ckptFrames int
	_ = s.db.QueryRowContext(ctx, `PRAGMA wal_checkpoint(TRUNCATE)`).Scan(&busy, &logFrames, &ckptFrames)
	return out, nil
}

func normalizeHash(hash string) string {
	return strings.ToLower(strings.TrimSpace(hash))
}

func likePattern(keyword string) string {
	s := strings.ToLower(strings.TrimSpace(keyword))
	r := strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`)
	return "%" + r.Replace(s) + "%"
}

func utf8PrefixUpperBound(prefix string) (string, bool) {
	runes := []rune(prefix)
	for i := len(runes) - 1; i >= 0; i-- {
		next := runes[i] + 1
		if next == 0xD800 {
			next = 0xE000
		}
		if next <= utf8.MaxRune {
			runes[i] = next
			return string(runes[:i+1]), true
		}
	}
	return "", false
}

func sqliteEscapedFileURI(dbPath string) string {
	p := filepath.ToSlash(dbPath)
	replacer := strings.NewReplacer(
		"%", "%25",
		"?", "%3F",
		"#", "%23",
	)
	return "file:" + replacer.Replace(p)
}

func sqliteWriterDSN(dbPath string) string {
	return sqliteEscapedFileURI(dbPath) +
		"?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=foreign_keys(ON)&_pragma=synchronous(NORMAL)&_pragma=cache_size(-16000)&_pragma=temp_store(MEMORY)&_pragma=wal_autocheckpoint(1000)&_txlock=immediate"
}

func sqliteReaderDSN(dbPath string) string {
	return sqliteEscapedFileURI(dbPath) +
		"?_pragma=busy_timeout(5000)&_pragma=query_only(ON)&_pragma=cache_size(-4000)&_pragma=temp_store(MEMORY)"
}

func sqliteBackupDSN(dbPath string) string {
	return sqliteEscapedFileURI(dbPath) +
		"?_pragma=busy_timeout(5000)&_pragma=cache_size(-4000)&_pragma=temp_store(MEMORY)"
}

func boolToInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

func nullTime(t time.Time) any {
	if t.IsZero() {
		return nil
	}
	return t
}

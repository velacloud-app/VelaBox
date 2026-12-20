package config

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"

	"gopkg.in/yaml.v3"
)

// Config holds the full runtime configuration for VelaBox.
type Config struct {
	Server      ServerConfig      `yaml:"server" json:"server"`
	MTeam       MTeamConfig       `yaml:"mteam" json:"mteam"`
	QBittorrent QBittorrentConfig `yaml:"qbittorrent" json:"qbittorrent"`
	Douban      DoubanConfig      `yaml:"douban" json:"douban"`
	Emby        EmbyConfig        `yaml:"emby" json:"emby"`
	AI           AIConfig           `yaml:"ai" json:"ai"`
	TMDB         TMDBConfig         `yaml:"tmdb" json:"tmdb"`
	Bangumi      BangumiConfig      `yaml:"bangumi" json:"bangumi"`
	Fanart       FanartConfig       `yaml:"fanart" json:"fanart"`
	Organizer    OrganizerConfig    `yaml:"organizer" json:"organizer"`
	Brush       BrushConfig       `yaml:"brush" json:"brush"`
	Subscribe   SubscribeConfig   `yaml:"subscribe" json:"subscribe"`
	AutoRemove   AutoRemoveConfig   `yaml:"auto_remove" json:"auto_remove"`
	AutoUpdate   AutoUpdateConfig   `yaml:"auto_update" json:"auto_update"`
	Media        MediaConfig        `yaml:"media" json:"media"`
	StorageGuard StorageGuardConfig `yaml:"storage_guard" json:"storage_guard"`
}

type ServerConfig struct {
	Host     string `yaml:"host" json:"host"`
	Port     int    `yaml:"port" json:"port"`
	APIKey   string `yaml:"api_key" json:"api_key"`
	LogLevel string `yaml:"log_level" json:"log_level"`
	DataDir  string `yaml:"data_dir" json:"data_dir"`
	TZ       string `yaml:"tz" json:"tz"`
}

type MTeamConfig struct {
	Enabled             bool     `yaml:"enabled" json:"enabled"`
	Domain              string   `yaml:"domain" json:"domain"`
	APIKey              string   `yaml:"api_key" json:"api_key"`
	UserAgent           string   `yaml:"user_agent" json:"user_agent"`
	Proxy               string   `yaml:"proxy" json:"proxy"`
	RSSURL              string   `yaml:"rss_url" json:"rss_url"`
	TimeoutSeconds      int      `yaml:"timeout_seconds" json:"timeout_seconds"`
	MaxRetries          int      `yaml:"max_retries" json:"max_retries"`
	LargePackMinGB      float64  `yaml:"large_pack_min_gb" json:"large_pack_min_gb"`
	LargePackCategories []string `yaml:"large_pack_categories" json:"large_pack_categories"`
}

type PathMapping struct {
	SavePath      string `yaml:"save_path" json:"save_path"`
	ContainerPath string `yaml:"container_path" json:"container_path"`
}

type DownloadCategoryPlan struct {
	Category         string  `yaml:"category" json:"category"`
	Tags             string  `yaml:"tags" json:"tags"`
	SavePath         string  `yaml:"save_path" json:"save_path"`
	UpLimitKB        int64   `yaml:"up_limit_kb" json:"up_limit_kb"`
	DLLimitKB        int64   `yaml:"dl_limit_kb" json:"dl_limit_kb"`
	RatioLimit       float64 `yaml:"ratio_limit" json:"ratio_limit"`
	SeedingTimeLimit int     `yaml:"seeding_time_limit" json:"seeding_time_limit"`
	Paused           bool    `yaml:"paused" json:"paused"`
}

type DownloadPlanConfig struct {
	Movie DownloadCategoryPlan `yaml:"movie" json:"movie"`
	TV    DownloadCategoryPlan `yaml:"tv" json:"tv"`
	Anime DownloadCategoryPlan `yaml:"anime" json:"anime"`
	Brush DownloadCategoryPlan `yaml:"brush" json:"brush"`
}

type QBittorrentConfig struct {
	Enabled              bool               `yaml:"enabled" json:"enabled"`
	Name                 string             `yaml:"name" json:"name"`
	Host                 string             `yaml:"host" json:"host"`
	Username             string             `yaml:"username" json:"username"`
	Password             string             `yaml:"password" json:"password"`
	TimeoutSeconds       int                `yaml:"timeout_seconds" json:"timeout_seconds"`
	AutoManageCategories bool               `yaml:"auto_manage_categories" json:"auto_manage_categories"`
	TagPrefix            string             `yaml:"tag_prefix" json:"tag_prefix"`
	SyncIntervalSeconds  int                `yaml:"sync_interval_seconds" json:"sync_interval_seconds"`
	PathMappings         []PathMapping      `yaml:"path_mappings" json:"path_mappings"`
	DownloadPlan         DownloadPlanConfig `yaml:"download_plan" json:"download_plan"`
}

type DoubanConfig struct {
	Enabled         bool     `yaml:"enabled" json:"enabled"`
	Users           []string `yaml:"users" json:"users"`
	Types           []string `yaml:"types" json:"types"` // wish, do, collect
	SyncMode        string   `yaml:"sync_mode" json:"sync_mode"` // rss or full
	Days            int      `yaml:"days" json:"days"`
	IntervalMinutes int      `yaml:"interval_minutes" json:"interval_minutes"`
	Cookie          string   `yaml:"cookie" json:"cookie"`
	FrodoAPIKey     string   `yaml:"frodo_api_key,omitempty" json:"frodo_api_key,omitempty"`
	FrodoAPISecret  string   `yaml:"frodo_api_secret,omitempty" json:"frodo_api_secret,omitempty"`
	FrodoReferer    string   `yaml:"frodo_referer,omitempty" json:"frodo_referer,omitempty"`
	AutoSubscribe   bool     `yaml:"auto_subscribe" json:"auto_subscribe"`
	AutoSearch      bool     `yaml:"auto_search" json:"auto_search"`
	Proxy           string   `yaml:"proxy" json:"proxy"`
}

type EmbyConfig struct {
	Enabled           bool   `yaml:"enabled" json:"enabled"`
	Host              string `yaml:"host" json:"host"`
	APIKey            string `yaml:"api_key" json:"api_key"`
	PlayHost          string `yaml:"play_host" json:"play_host"`
	UserID            string `yaml:"user_id" json:"user_id"`
	SyncIntervalHours int    `yaml:"sync_interval_hours" json:"sync_interval_hours"`
	AutoRefresh       bool   `yaml:"auto_refresh" json:"auto_refresh"`
	TimeoutSeconds    int    `yaml:"timeout_seconds" json:"timeout_seconds"`
}

type AIConfig struct {
	Enabled        bool   `yaml:"enabled" json:"enabled"`
	APIURL         string `yaml:"api_url" json:"api_url"`
	APIKey         string `yaml:"api_key" json:"api_key"`
	Model          string `yaml:"model" json:"model"`
	TimeoutSeconds int    `yaml:"timeout_seconds" json:"timeout_seconds"`
	MaxRetries     int    `yaml:"max_retries" json:"max_retries"`
	Proxy          string `yaml:"proxy" json:"proxy"`
}

type TMDBConfig struct {
	APIKey         string `yaml:"api_key" json:"api_key"`
	Domain         string `yaml:"domain" json:"domain"`
	ImageDomain    string `yaml:"image_domain" json:"image_domain"`
	Language       string `yaml:"language" json:"language"`
	Proxy          string `yaml:"proxy" json:"proxy"`
	TimeoutSeconds int    `yaml:"timeout_seconds" json:"timeout_seconds"`
}

type BangumiConfig struct {
	Enabled        bool   `yaml:"enabled" json:"enabled"`
	BaseURL        string `yaml:"base_url" json:"base_url"`
	Proxy          string `yaml:"proxy" json:"proxy"`
	TimeoutSeconds int    `yaml:"timeout_seconds" json:"timeout_seconds"`
}

type FanartConfig struct {
	Enabled        bool   `yaml:"enabled" json:"enabled"`
	APIKey         string `yaml:"api_key" json:"api_key"`
	BaseURL        string `yaml:"base_url" json:"base_url"`
	Proxy          string `yaml:"proxy" json:"proxy"`
	TimeoutSeconds int    `yaml:"timeout_seconds" json:"timeout_seconds"`
}

type SyncDirConfig struct {
	ID              string   `yaml:"id" json:"id"`
	Name            string   `yaml:"name" json:"name"`
	SourceDir       string   `yaml:"source_dir" json:"source_dir"`
	TargetDir       string   `yaml:"target_dir" json:"target_dir"`
	Mode            string   `yaml:"mode" json:"mode"` // hardlink, copy, softlink, move
	Enabled         bool     `yaml:"enabled" json:"enabled"`
	IntervalMinutes int      `yaml:"interval_minutes" json:"interval_minutes"`
	UseAI           bool     `yaml:"use_ai" json:"use_ai"`
	IgnoredKeywords []string `yaml:"ignored_keywords" json:"ignored_keywords"`
}

type OrganizerConfig struct {
	MoviePath                  string          `yaml:"movie_path" json:"movie_path"`
	TVPath                     string          `yaml:"tv_path" json:"tv_path"`
	AnimePath                  string          `yaml:"anime_path" json:"anime_path"`
	EducationPath              string          `yaml:"education_path" json:"education_path"`
	UnknownPath                string          `yaml:"unknown_path" json:"unknown_path"`
	QuarantineDir             string          `yaml:"quarantine_dir" json:"quarantine_dir"`
	TransferMode              string          `yaml:"transfer_mode" json:"transfer_mode"` // hardlink, copy, softlink, move
	MinFileSizeMB             int64           `yaml:"min_file_size_mb" json:"min_file_size_mb"`
	EnableSecondaryCategory   bool            `yaml:"enable_secondary_category" json:"enable_secondary_category"`
	QBCompletedSyncEnabled    bool            `yaml:"qb_completed_sync_enabled" json:"qb_completed_sync_enabled"`
	QBCompletedSyncIntervalSec int            `yaml:"qb_completed_sync_interval_sec" json:"qb_completed_sync_interval_sec"`
	DirSyncIntervalMinutes    int             `yaml:"dir_sync_interval_minutes" json:"dir_sync_interval_minutes"`
	DryRun                    bool            `yaml:"dry_run" json:"dry_run"`
	BackupRetainCount         int             `yaml:"backup_retain_count" json:"backup_retain_count"`
	IgnoredFiles              []string        `yaml:"ignored_files" json:"ignored_files"`
	IgnoredPaths              []string        `yaml:"ignored_paths" json:"ignored_paths"`
	SyncDirs                  []SyncDirConfig `yaml:"sync_dirs" json:"sync_dirs"`
}

type BrushConfig struct {
	Enabled                bool   `yaml:"enabled" json:"enabled"`
	RemoveCheckIntervalSec int    `yaml:"remove_check_interval_sec" json:"remove_check_interval_sec"`
	DefaultSavePath        string `yaml:"default_save_path" json:"default_save_path"`
	DefaultCategory        string `yaml:"default_category" json:"default_category"`
	DefaultTag             string `yaml:"default_tag" json:"default_tag"`
	ProtectSubscribed      bool   `yaml:"protect_subscribed" json:"protect_subscribed"`
}

type FilterRule struct {
	MinSizeGB  float64  `yaml:"min_size_gb" json:"min_size_gb"`
	MaxSizeGB  float64  `yaml:"max_size_gb" json:"max_size_gb"`
	Resolution string   `yaml:"resolution" json:"resolution"` // 4k, 1080p, 720p
	Quality    string   `yaml:"quality" json:"quality"`       // BLURAY, REMUX, WEB, HDTV
	Include    string   `yaml:"include" json:"include"`       // regex
	Exclude    string   `yaml:"exclude" json:"exclude"`       // regex
	PreferFree bool     `yaml:"prefer_free" json:"prefer_free"`
	MinSeeders int      `yaml:"min_seeders" json:"min_seeders"`
	Teams      []string `yaml:"teams" json:"teams"`
}

type SubscribeConfig struct {
	SearchIntervalHours int        `yaml:"search_interval_hours" json:"search_interval_hours"`
	OrderBy             string     `yaml:"order_by" json:"order_by"` // seeder, size, free
	DefaultFilter       FilterRule `yaml:"default_filter" json:"default_filter"`
}

type AutoRemoveRule struct {
	Name              string   `yaml:"name" json:"name"`
	Enabled           bool     `yaml:"enabled" json:"enabled"`
	Categories        []string `yaml:"categories" json:"categories"`
	Tags              []string `yaml:"tags" json:"tags"`
	MaxSeedingHours   float64  `yaml:"max_seeding_hours" json:"max_seeding_hours"`
	MinRatio          float64  `yaml:"min_ratio" json:"min_ratio"`
	MaxInactiveHours  float64  `yaml:"max_inactive_hours" json:"max_inactive_hours"`
	DeleteFiles       bool     `yaml:"delete_files" json:"delete_files"`
	OnlyCompleted     bool     `yaml:"only_completed" json:"only_completed"`
	RespectProtection bool     `yaml:"respect_protection" json:"respect_protection"`
}

type AutoRemoveConfig struct {
	Enabled     bool             `yaml:"enabled" json:"enabled"`
	IntervalSec int              `yaml:"interval_sec" json:"interval_sec"`
	Rules       []AutoRemoveRule `yaml:"rules" json:"rules"`
}

type AutoUpdateConfig struct {
	Enabled            bool   `yaml:"enabled" json:"enabled"`
	CheckIntervalHours int    `yaml:"check_interval_hours" json:"check_interval_hours"`
	AutoApply          bool   `yaml:"auto_apply" json:"auto_apply"`
	Channel            string `yaml:"channel" json:"channel"`
	FeedURL            string `yaml:"feed_url" json:"feed_url"`
	SkippedVersion     string `yaml:"skipped_version,omitempty" json:"skipped_version,omitempty"`
}

type MediaLibraryConfig struct {
	ID        string   `yaml:"id" json:"id"`
	Name      string   `yaml:"name" json:"name"`
	MediaType string   `yaml:"media_type" json:"media_type"` // movie, tv, anime, education, mixed
	Paths     []string `yaml:"paths" json:"paths"`
	Enabled   bool     `yaml:"enabled" json:"enabled"`
}

type MediaConfig struct {
	Enabled              bool                 `yaml:"enabled" json:"enabled"`
	ScanIntervalMinutes  int                  `yaml:"scan_interval_minutes" json:"scan_interval_minutes"`
	WriteNFO             bool                 `yaml:"write_nfo" json:"write_nfo"`
	DownloadArtwork      bool                 `yaml:"download_artwork" json:"download_artwork"`
	ArtworkCacheMaxMB    int                  `yaml:"artwork_cache_max_mb" json:"artwork_cache_max_mb"`
	WebDAVEnabled        bool                 `yaml:"webdav_enabled" json:"webdav_enabled"`
	WebDAVUsername       string               `yaml:"webdav_username" json:"webdav_username"`
	WebDAVPassword       string               `yaml:"webdav_password" json:"webdav_password"`
	WebDAVAllowAnonymous bool                 `yaml:"webdav_allow_anonymous" json:"webdav_allow_anonymous"`
	FFmpegPath           string               `yaml:"ffmpeg_path" json:"ffmpeg_path"`
	FFprobePath          string               `yaml:"ffprobe_path" json:"ffprobe_path"`
	EnableTranscode      bool                 `yaml:"enable_transcode" json:"enable_transcode"`
	MaxTranscodeSessions int                  `yaml:"max_transcode_sessions" json:"max_transcode_sessions"`
	TranscodeCacheMaxMB  int                  `yaml:"transcode_cache_max_mb" json:"transcode_cache_max_mb"`
	WatchedThresholdPct  int                  `yaml:"watched_threshold_pct" json:"watched_threshold_pct"`
	CustomLibraries      []MediaLibraryConfig `yaml:"custom_libraries" json:"custom_libraries"`
}

type StorageGuardConfig struct {
	Enabled                bool     `yaml:"enabled" json:"enabled"`
	CheckIntervalMinutes   int      `yaml:"check_interval_minutes" json:"check_interval_minutes"`
	TriggerPercent         float64  `yaml:"trigger_percent" json:"trigger_percent"`
	TargetPercent          float64  `yaml:"target_percent" json:"target_percent"`
	WarnPercent            float64  `yaml:"warn_percent" json:"warn_percent"`
	WatchPaths             []string `yaml:"watch_paths" json:"watch_paths"`
	DryRun                 bool     `yaml:"dry_run" json:"dry_run"`
	CleanCaches            bool     `yaml:"clean_caches" json:"clean_caches"`
	CleanQuarantine        bool     `yaml:"clean_quarantine" json:"clean_quarantine"`
	QuarantineRetainDays   int      `yaml:"quarantine_retain_days" json:"quarantine_retain_days"`
	CleanBrushTorrents     bool     `yaml:"clean_brush_torrents" json:"clean_brush_torrents"`
	CleanDuplicateVersions bool     `yaml:"clean_duplicate_versions" json:"clean_duplicate_versions"`
	CleanWatchedMedia      bool     `yaml:"clean_watched_media" json:"clean_watched_media"`
	CleanOldUnwatchedMedia bool     `yaml:"clean_old_unwatched_media" json:"clean_old_unwatched_media"`
	MinWatchedAgeDays      int      `yaml:"min_watched_age_days" json:"min_watched_age_days"`
	MinUnwatchedAgeDays    int      `yaml:"min_unwatched_age_days" json:"min_unwatched_age_days"`
	ProtectFavorites       bool     `yaml:"protect_favorites" json:"protect_favorites"`
}

type envSecretState struct {
	fromEnv bool
	envVal  string
	diskVal string
}

type envSecretTracker struct {
	serverAPIKey         envSecretState
	mteamAPIKey          envSecretState
	embyAPIKey           envSecretState
	aiAPIKey             envSecretState
	tmdbAPIKey           envSecretState
	fanartAPIKey         envSecretState
	doubanFrodoAPIKey    envSecretState
	doubanFrodoAPISecret envSecretState
	doubanFrodoReferer   envSecretState
}

// Manager provides thread-safe config loading, reading, and persistence.
// Readers (Get, ReadOnly, APIKey) are lock-free via an atomic snapshot pointer;
// writers (Load, Update, Modify) serialize on mu so disk fsync never blocks readers.
type Manager struct {
	mu         sync.Mutex
	path       string
	snap       atomic.Pointer[Config]
	envSecrets envSecretTracker
}

var defaultSnapshot = func() *Config {
	cfg := Default()
	normalizeConfig(cfg)
	return cfg
}()

// Default returns a Config populated with sensible defaults.
func Default() *Config {
	return &Config{
		Server: ServerConfig{
			Host:     "0.0.0.0",
			Port:     3000,
			LogLevel: "info",
			DataDir:  "/config",
			TZ:       "Asia/Shanghai",
		},
		MTeam: MTeamConfig{
			Enabled:        true,
			Domain:         "https://kp.m-team.cc",
			UserAgent:      "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
			TimeoutSeconds: 15,
			MaxRetries:     3,
			LargePackMinGB: 30,
		},
		QBittorrent: QBittorrentConfig{
			Enabled:              true,
			Name:                 "qBittorrent",
			Host:                 "http://127.0.0.1:8080",
			Username:             "admin",
			TimeoutSeconds:       30,
			AutoManageCategories: true,
			TagPrefix:            "VELABOX",
			SyncIntervalSeconds:  120,
			DownloadPlan: DownloadPlanConfig{
				Movie: DownloadCategoryPlan{Category: "movies", Tags: "VELABOX,MOVIE", SavePath: "/downloads/movies"},
				TV:    DownloadCategoryPlan{Category: "tv", Tags: "VELABOX,TV", SavePath: "/downloads/tv"},
				Anime: DownloadCategoryPlan{Category: "anime", Tags: "VELABOX,ANIME", SavePath: "/downloads/anime"},
				Brush: DownloadCategoryPlan{Category: "brush", Tags: "VELABOX,BRUSH", SavePath: "/downloads/brush"},
			},
		},
		Douban: DoubanConfig{
			Enabled:         false,
			Types:           []string{"wish", "do"},
			SyncMode:        "rss",
			Days:            30,
			IntervalMinutes: 30,
			AutoSubscribe:   true,
			AutoSearch:      true,
		},
		Emby: EmbyConfig{
			Enabled:           false,
			Host:              "http://127.0.0.1:8096",
			SyncIntervalHours: 6,
			AutoRefresh:       true,
			TimeoutSeconds:    20,
		},
		AI: AIConfig{
			Enabled:        false,
			APIURL:         "https://api.openai.com/v1",
			Model:          "gpt-4o-mini",
			TimeoutSeconds: 30,
			MaxRetries:     1,
		},
		TMDB: TMDBConfig{
			Domain:         "api.tmdb.org",
			ImageDomain:    "https://image.tmdb.org",
			Language:       "zh-CN",
			TimeoutSeconds: 15,
		},
		Bangumi: BangumiConfig{
			Enabled:        true,
			BaseURL:        "https://api.bgm.tv",
			TimeoutSeconds: 15,
		},
		Fanart: FanartConfig{
			Enabled:        false,
			BaseURL:        "https://webservice.fanart.tv/v3",
			TimeoutSeconds: 15,
		},
		Organizer: OrganizerConfig{
			MoviePath:                  "/media/movies",
			TVPath:                     "/media/tv",
			AnimePath:                  "/media/anime",
			EducationPath:              "/media/education",
			UnknownPath:                "/media/unknown",
			QuarantineDir:              ".ai-organize-quarantine",
			TransferMode:               "hardlink",
			MinFileSizeMB:              150,
			EnableSecondaryCategory:    true,
			QBCompletedSyncEnabled:     true,
			QBCompletedSyncIntervalSec: 300,
			DirSyncIntervalMinutes:     30,
			DryRun:                     false,
			BackupRetainCount:          3,
			IgnoredFiles:               []string{"sample", "trailer", "ncop", "nced"},
		},
		Brush: BrushConfig{
			Enabled:                true,
			RemoveCheckIntervalSec: 300,
			DefaultSavePath:        "/downloads/brush",
			DefaultCategory:        "brush",
			DefaultTag:             "BRUSH",
			ProtectSubscribed:      true,
		},
		Subscribe: SubscribeConfig{
			SearchIntervalHours: 6,
			OrderBy:             "seeder",
			DefaultFilter: FilterRule{
				PreferFree: true,
			},
		},
		AutoRemove: AutoRemoveConfig{
			Enabled:     false,
			IntervalSec: 1800,
		},
		AutoUpdate: AutoUpdateConfig{
			Enabled:            true,
			CheckIntervalHours: 24,
			AutoApply:          false,
			Channel:            "stable",
			FeedURL:            "",
		},
		Media: MediaConfig{
			Enabled:              true,
			ScanIntervalMinutes:  60,
			WriteNFO:             true,
			ArtworkCacheMaxMB:    1024,
			WebDAVEnabled:        true,
			WebDAVAllowAnonymous: false,
			EnableTranscode:      true,
			MaxTranscodeSessions: 2,
			TranscodeCacheMaxMB:  4096,
			WatchedThresholdPct:  90,
		},
		StorageGuard: StorageGuardConfig{
			Enabled:                true,
			CheckIntervalMinutes:   10,
			TriggerPercent:         96,
			TargetPercent:          90,
			WarnPercent:            90,
			DryRun:                 false,
			CleanCaches:            true,
			CleanQuarantine:        true,
			QuarantineRetainDays:   7,
			CleanBrushTorrents:     true,
			CleanDuplicateVersions: true,
			CleanWatchedMedia:      true,
			CleanOldUnwatchedMedia: false,
			MinWatchedAgeDays:      7,
			MinUnwatchedAgeDays:    30,
			ProtectFavorites:       true,
		},
	}
}

// NewManager loads config from path (creating default file if absent) and applies environment overrides.
func NewManager(path string) (*Manager, error) {
	if path == "" {
		path = os.Getenv("VELABOX_CONFIG")
	}
	if path == "" {
		path = os.Getenv("NASTOOL_CONFIG")
	}
	if path == "" {
		path = "./config/velabox.yaml"
	}
	m := &Manager{path: path}
	if err := m.Load(); err != nil {
		return nil, err
	}
	return m, nil
}

// Load reads configuration from disk, initializing defaults if the file doesn't exist.
func (m *Manager) Load() error {
	m.mu.Lock()
	defer m.mu.Unlock()

	cfg := Default()
	data, err := os.ReadFile(m.path)
	if err != nil {
		if os.IsNotExist(err) {
			if mkErr := os.MkdirAll(filepath.Dir(m.path), 0o755); mkErr != nil {
				return fmt.Errorf("create config dir: %w", mkErr)
			}
			tracked := applyEnvOverrides(cfg)
			normalizeConfig(cfg)
			toDisk := stripEnvSecretsForDisk(*cfg, tracked)
			if err := m.saveLocked(&toDisk); err != nil {
				return err
			}
			m.envSecrets = tracked
			m.snap.Store(cfg)
			return nil
		}
		return fmt.Errorf("read config %s: %w", m.path, err)
	}
	if err := yaml.Unmarshal(data, cfg); err != nil {
		return fmt.Errorf("parse yaml %s: %w", m.path, err)
	}
	tracked := applyEnvOverrides(cfg)
	normalizeConfig(cfg)
	m.envSecrets = tracked
	m.snap.Store(cfg)
	return nil
}

func applyEnvOverrides(cfg *Config) envSecretTracker {
	var tracked envSecretTracker
	if v := os.Getenv("VELABOX_DATA_DIR"); v != "" {
		cfg.Server.DataDir = v
	} else if v := os.Getenv("NASTOOL_DATA_DIR"); v != "" {
		cfg.Server.DataDir = v
	}
	if v := os.Getenv("VELABOX_API_KEY"); v != "" {
		tracked.serverAPIKey = envSecretState{fromEnv: true, envVal: v, diskVal: cfg.Server.APIKey}
		cfg.Server.APIKey = v
	}
	if v := os.Getenv("MTEAM_API_KEY"); v != "" {
		tracked.mteamAPIKey = envSecretState{fromEnv: true, envVal: v, diskVal: cfg.MTeam.APIKey}
		cfg.MTeam.APIKey = v
	}
	if v := os.Getenv("EMBY_API_KEY"); v != "" {
		tracked.embyAPIKey = envSecretState{fromEnv: true, envVal: v, diskVal: cfg.Emby.APIKey}
		cfg.Emby.APIKey = v
	}
	if v := os.Getenv("AI_API_KEY"); v != "" {
		tracked.aiAPIKey = envSecretState{fromEnv: true, envVal: v, diskVal: cfg.AI.APIKey}
		cfg.AI.APIKey = v
	}
	if v := os.Getenv("TMDB_API_KEY"); v != "" {
		tracked.tmdbAPIKey = envSecretState{fromEnv: true, envVal: v, diskVal: cfg.TMDB.APIKey}
		cfg.TMDB.APIKey = v
	}
	if v := os.Getenv("FANART_API_KEY"); v != "" {
		tracked.fanartAPIKey = envSecretState{fromEnv: true, envVal: v, diskVal: cfg.Fanart.APIKey}
		cfg.Fanart.APIKey = v
	}
	if v := os.Getenv("DOUBAN_FRODO_API_KEY"); v != "" {
		tracked.doubanFrodoAPIKey = envSecretState{fromEnv: true, envVal: v, diskVal: cfg.Douban.FrodoAPIKey}
		cfg.Douban.FrodoAPIKey = v
	}
	if v := os.Getenv("DOUBAN_FRODO_API_SECRET"); v != "" {
		tracked.doubanFrodoAPISecret = envSecretState{fromEnv: true, envVal: v, diskVal: cfg.Douban.FrodoAPISecret}
		cfg.Douban.FrodoAPISecret = v
	}
	if v := os.Getenv("DOUBAN_FRODO_REFERER"); v != "" {
		tracked.doubanFrodoReferer = envSecretState{fromEnv: true, envVal: v, diskVal: cfg.Douban.FrodoReferer}
		cfg.Douban.FrodoReferer = v
	}
	return tracked
}

func prepareSecretForDisk(val string, st envSecretState) (diskVal string, nextState envSecretState) {
	if st.fromEnv && val == st.envVal {
		return st.diskVal, st
	}
	// Explicitly overridden or cleared by user input.
	return val, envSecretState{}
}

func stripEnvSecretsForDisk(cfg Config, tracked envSecretTracker) Config {
	// Shallow struct copy is safe: only top-level string fields are overwritten
	// and yaml.Marshal reads slice fields strictly read-only.
	toDisk := cfg
	toDisk.Server.APIKey, _ = prepareSecretForDisk(cfg.Server.APIKey, tracked.serverAPIKey)
	toDisk.MTeam.APIKey, _ = prepareSecretForDisk(cfg.MTeam.APIKey, tracked.mteamAPIKey)
	toDisk.Emby.APIKey, _ = prepareSecretForDisk(cfg.Emby.APIKey, tracked.embyAPIKey)
	toDisk.AI.APIKey, _ = prepareSecretForDisk(cfg.AI.APIKey, tracked.aiAPIKey)
	toDisk.TMDB.APIKey, _ = prepareSecretForDisk(cfg.TMDB.APIKey, tracked.tmdbAPIKey)
	toDisk.Fanart.APIKey, _ = prepareSecretForDisk(cfg.Fanart.APIKey, tracked.fanartAPIKey)
	toDisk.Douban.FrodoAPIKey, _ = prepareSecretForDisk(cfg.Douban.FrodoAPIKey, tracked.doubanFrodoAPIKey)
	toDisk.Douban.FrodoAPISecret, _ = prepareSecretForDisk(cfg.Douban.FrodoAPISecret, tracked.doubanFrodoAPISecret)
	toDisk.Douban.FrodoReferer, _ = prepareSecretForDisk(cfg.Douban.FrodoReferer, tracked.doubanFrodoReferer)
	return toDisk
}

func normalizeConfig(cfg *Config) {
	if cfg.Server.Host == "" {
		cfg.Server.Host = "0.0.0.0"
	}
	if cfg.Server.Port <= 0 || cfg.Server.Port > 65535 {
		cfg.Server.Port = 3000
	}
	if cfg.Server.DataDir == "" {
		cfg.Server.DataDir = "/config"
	}
	if cfg.MTeam.TimeoutSeconds <= 0 {
		cfg.MTeam.TimeoutSeconds = 15
	}
	if cfg.MTeam.MaxRetries <= 0 {
		cfg.MTeam.MaxRetries = 3
	}
	if cfg.QBittorrent.TimeoutSeconds <= 0 {
		cfg.QBittorrent.TimeoutSeconds = 30
	}
	if cfg.QBittorrent.SyncIntervalSeconds <= 0 {
		cfg.QBittorrent.SyncIntervalSeconds = 120
	}
	if cfg.Douban.IntervalMinutes <= 0 {
		cfg.Douban.IntervalMinutes = 30
	}
	if cfg.Emby.TimeoutSeconds <= 0 {
		cfg.Emby.TimeoutSeconds = 20
	}
	if cfg.Emby.SyncIntervalHours <= 0 {
		cfg.Emby.SyncIntervalHours = 6
	}
	if cfg.AI.TimeoutSeconds < 3 {
		cfg.AI.TimeoutSeconds = 30
	} else if cfg.AI.TimeoutSeconds > 180 {
		cfg.AI.TimeoutSeconds = 180
	}
	if cfg.AI.MaxRetries < 0 {
		cfg.AI.MaxRetries = 0
	} else if cfg.AI.MaxRetries > 5 {
		cfg.AI.MaxRetries = 5
	}
	if cfg.TMDB.TimeoutSeconds <= 0 {
		cfg.TMDB.TimeoutSeconds = 15
	}
	cfg.TMDB.Domain = strings.TrimSpace(cfg.TMDB.Domain)
	if cfg.TMDB.Domain == "" {
		cfg.TMDB.Domain = "api.tmdb.org"
	}
	cfg.TMDB.ImageDomain = strings.TrimSpace(cfg.TMDB.ImageDomain)
	if cfg.TMDB.ImageDomain == "" {
		cfg.TMDB.ImageDomain = "https://image.tmdb.org"
	}
	cfg.TMDB.Language = strings.TrimSpace(cfg.TMDB.Language)
	if cfg.TMDB.Language == "" {
		cfg.TMDB.Language = "zh-CN"
	}
	cfg.TMDB.Proxy = strings.TrimSpace(cfg.TMDB.Proxy)
	cfg.Douban.Proxy = strings.TrimSpace(cfg.Douban.Proxy)

	cfg.Bangumi.BaseURL = strings.TrimSpace(cfg.Bangumi.BaseURL)
	if cfg.Bangumi.BaseURL == "" {
		cfg.Bangumi.BaseURL = "https://api.bgm.tv"
	}
	cfg.Bangumi.Proxy = strings.TrimSpace(cfg.Bangumi.Proxy)
	if cfg.Bangumi.TimeoutSeconds <= 0 {
		cfg.Bangumi.TimeoutSeconds = 15
	}

	cfg.Fanart.BaseURL = strings.TrimSpace(cfg.Fanart.BaseURL)
	if cfg.Fanart.BaseURL == "" {
		cfg.Fanart.BaseURL = "https://webservice.fanart.tv/v3"
	}
	cfg.Fanart.Proxy = strings.TrimSpace(cfg.Fanart.Proxy)
	if cfg.Fanart.TimeoutSeconds <= 0 {
		cfg.Fanart.TimeoutSeconds = 15
	}
	if cfg.Organizer.TransferMode == "" {
		cfg.Organizer.TransferMode = "hardlink"
	}
	if cfg.Organizer.QuarantineDir == "" {
		cfg.Organizer.QuarantineDir = ".ai-organize-quarantine"
	}
	if cfg.Organizer.BackupRetainCount <= 0 {
		cfg.Organizer.BackupRetainCount = 3
	}
	if cfg.Organizer.QBCompletedSyncIntervalSec < 60 {
		cfg.Organizer.QBCompletedSyncIntervalSec = 300
	}
	if cfg.Organizer.DirSyncIntervalMinutes < 0 {
		cfg.Organizer.DirSyncIntervalMinutes = 30
	}
	if cfg.Brush.RemoveCheckIntervalSec < 60 {
		cfg.Brush.RemoveCheckIntervalSec = 300
	}
	if cfg.Subscribe.SearchIntervalHours <= 0 {
		cfg.Subscribe.SearchIntervalHours = 6
	}
	if cfg.AutoRemove.IntervalSec < 60 {
		cfg.AutoRemove.IntervalSec = 1800
	}
	if cfg.AutoUpdate.CheckIntervalHours <= 0 {
		cfg.AutoUpdate.CheckIntervalHours = 24
	} else if cfg.AutoUpdate.CheckIntervalHours > 720 {
		cfg.AutoUpdate.CheckIntervalHours = 720
	}
	cfg.AutoUpdate.Channel = strings.ToLower(strings.TrimSpace(cfg.AutoUpdate.Channel))
	if cfg.AutoUpdate.Channel == "" {
		cfg.AutoUpdate.Channel = "stable"
	}
	cfg.AutoUpdate.FeedURL = strings.TrimSpace(cfg.AutoUpdate.FeedURL)
	cfg.AutoUpdate.SkippedVersion = strings.TrimSpace(cfg.AutoUpdate.SkippedVersion)

	if cfg.Media.ScanIntervalMinutes <= 0 {
		cfg.Media.ScanIntervalMinutes = 60
	} else if cfg.Media.ScanIntervalMinutes < 5 {
		cfg.Media.ScanIntervalMinutes = 5
	}
	if cfg.Media.ArtworkCacheMaxMB <= 0 {
		cfg.Media.ArtworkCacheMaxMB = 1024
	}
	if cfg.Media.MaxTranscodeSessions <= 0 {
		cfg.Media.MaxTranscodeSessions = 2
	} else if cfg.Media.MaxTranscodeSessions > 8 {
		cfg.Media.MaxTranscodeSessions = 8
	}
	if cfg.Media.TranscodeCacheMaxMB <= 0 {
		cfg.Media.TranscodeCacheMaxMB = 4096
	}
	if cfg.Media.WatchedThresholdPct < 50 || cfg.Media.WatchedThresholdPct > 99 {
		cfg.Media.WatchedThresholdPct = 90
	}
	cfg.Media.FFmpegPath = strings.TrimSpace(cfg.Media.FFmpegPath)
	cfg.Media.FFprobePath = strings.TrimSpace(cfg.Media.FFprobePath)
	cfg.Media.WebDAVUsername = strings.TrimSpace(cfg.Media.WebDAVUsername)

	if cfg.StorageGuard.CheckIntervalMinutes <= 0 {
		cfg.StorageGuard.CheckIntervalMinutes = 10
	}
	if cfg.StorageGuard.TriggerPercent <= 0 || cfg.StorageGuard.TriggerPercent > 99.5 {
		cfg.StorageGuard.TriggerPercent = 96
	}
	if cfg.StorageGuard.TargetPercent <= 0 || cfg.StorageGuard.TargetPercent >= cfg.StorageGuard.TriggerPercent {
		cfg.StorageGuard.TargetPercent = cfg.StorageGuard.TriggerPercent - 6
		if cfg.StorageGuard.TargetPercent < 50 {
			cfg.StorageGuard.TargetPercent = 50
		}
	}
	if cfg.StorageGuard.WarnPercent <= 0 || cfg.StorageGuard.WarnPercent > cfg.StorageGuard.TriggerPercent {
		cfg.StorageGuard.WarnPercent = cfg.StorageGuard.TargetPercent
	}
	if cfg.StorageGuard.QuarantineRetainDays < 0 {
		cfg.StorageGuard.QuarantineRetainDays = 7
	}
	if cfg.StorageGuard.MinWatchedAgeDays < 0 {
		cfg.StorageGuard.MinWatchedAgeDays = 7
	}
	if cfg.StorageGuard.MinUnwatchedAgeDays < 1 {
		cfg.StorageGuard.MinUnwatchedAgeDays = 30
	}
}

func cloneStringSlice(in []string) []string {
	if in == nil {
		return nil
	}
	out := make([]string, len(in))
	copy(out, in)
	return out
}

func cloneConfig(c Config) Config {
	c.MTeam.LargePackCategories = cloneStringSlice(c.MTeam.LargePackCategories)
	if c.QBittorrent.PathMappings != nil {
		pm := make([]PathMapping, len(c.QBittorrent.PathMappings))
		copy(pm, c.QBittorrent.PathMappings)
		c.QBittorrent.PathMappings = pm
	}
	c.Douban.Users = cloneStringSlice(c.Douban.Users)
	c.Douban.Types = cloneStringSlice(c.Douban.Types)
	c.Organizer.IgnoredFiles = cloneStringSlice(c.Organizer.IgnoredFiles)
	c.Organizer.IgnoredPaths = cloneStringSlice(c.Organizer.IgnoredPaths)
	if c.Organizer.SyncDirs != nil {
		dirs := make([]SyncDirConfig, len(c.Organizer.SyncDirs))
		for i, sd := range c.Organizer.SyncDirs {
			sd.IgnoredKeywords = cloneStringSlice(sd.IgnoredKeywords)
			dirs[i] = sd
		}
		c.Organizer.SyncDirs = dirs
	}
	c.Subscribe.DefaultFilter.Teams = cloneStringSlice(c.Subscribe.DefaultFilter.Teams)
	if c.AutoRemove.Rules != nil {
		rules := make([]AutoRemoveRule, len(c.AutoRemove.Rules))
		for i, r := range c.AutoRemove.Rules {
			r.Categories = cloneStringSlice(r.Categories)
			r.Tags = cloneStringSlice(r.Tags)
			rules[i] = r
		}
		c.AutoRemove.Rules = rules
	}
	if c.Media.CustomLibraries != nil {
		libs := make([]MediaLibraryConfig, len(c.Media.CustomLibraries))
		for i, l := range c.Media.CustomLibraries {
			l.Paths = cloneStringSlice(l.Paths)
			libs[i] = l
		}
		c.Media.CustomLibraries = libs
	}
	c.StorageGuard.WatchPaths = cloneStringSlice(c.StorageGuard.WatchPaths)
	return c
}

// ReadOnly returns the current immutable configuration snapshot without locking or allocating.
// Callers MUST NOT mutate the returned Config or any nested slices inside it.
func (m *Manager) ReadOnly() *Config {
	if m == nil {
		return defaultSnapshot
	}
	if snap := m.snap.Load(); snap != nil {
		return snap
	}
	return defaultSnapshot
}

// APIKey returns the trimmed server API key without locking or cloning the full config.
func (m *Manager) APIKey() string {
	return strings.TrimSpace(m.ReadOnly().Server.APIKey)
}

// Get returns a deep-copied snapshot of the current config without blocking on writers.
func (m *Manager) Get() Config {
	return cloneConfig(*m.ReadOnly())
}

// commitLocked normalizes, persists, and atomically publishes an already-owned Config pointer.
// Callers must ensure *next is not shared with any previous snapshot or caller-mutable slices,
// and must not mutate *next after commitLocked returns.
func (m *Manager) commitLocked(next *Config) error {
	normalizeConfig(next)

	// Shallow struct copy is safe for disk serialization: only top-level string fields
	// change and saveLocked (yaml.Marshal) only reads slice fields before publication.
	toDisk := *next
	nextEnv := m.envSecrets
	toDisk.Server.APIKey, nextEnv.serverAPIKey = prepareSecretForDisk(next.Server.APIKey, nextEnv.serverAPIKey)
	toDisk.MTeam.APIKey, nextEnv.mteamAPIKey = prepareSecretForDisk(next.MTeam.APIKey, nextEnv.mteamAPIKey)
	toDisk.Emby.APIKey, nextEnv.embyAPIKey = prepareSecretForDisk(next.Emby.APIKey, nextEnv.embyAPIKey)
	toDisk.AI.APIKey, nextEnv.aiAPIKey = prepareSecretForDisk(next.AI.APIKey, nextEnv.aiAPIKey)
	toDisk.TMDB.APIKey, nextEnv.tmdbAPIKey = prepareSecretForDisk(next.TMDB.APIKey, nextEnv.tmdbAPIKey)
	toDisk.Fanart.APIKey, nextEnv.fanartAPIKey = prepareSecretForDisk(next.Fanart.APIKey, nextEnv.fanartAPIKey)
	toDisk.Douban.FrodoAPIKey, nextEnv.doubanFrodoAPIKey = prepareSecretForDisk(next.Douban.FrodoAPIKey, nextEnv.doubanFrodoAPIKey)
	toDisk.Douban.FrodoAPISecret, nextEnv.doubanFrodoAPISecret = prepareSecretForDisk(next.Douban.FrodoAPISecret, nextEnv.doubanFrodoAPISecret)
	toDisk.Douban.FrodoReferer, nextEnv.doubanFrodoReferer = prepareSecretForDisk(next.Douban.FrodoReferer, nextEnv.doubanFrodoReferer)

	if err := m.saveLocked(&toDisk); err != nil {
		return err
	}
	m.envSecrets = nextEnv
	m.snap.Store(next)
	return nil
}

// Update replaces the current configuration and writes it atomically to disk.
func (m *Manager) Update(next Config) error {
	owned := cloneConfig(next)
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.commitLocked(&owned)
}

// Modify atomically reads, transforms, normalizes, and persists the configuration under lock.
func (m *Manager) Modify(fn func(*Config) error) (Config, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	next := cloneConfig(*m.ReadOnly())
	if fn != nil {
		if err := fn(&next); err != nil {
			return Config{}, err
		}
	}
	if err := m.commitLocked(&next); err != nil {
		return Config{}, err
	}
	return cloneConfig(next), nil
}

// Path returns the configuration file path.
func (m *Manager) Path() string {
	return m.path
}

func (m *Manager) saveLocked(cfg *Config) error {
	data, err := yaml.Marshal(cfg)
	if err != nil {
		return fmt.Errorf("marshal config: %w", err)
	}
	dir := filepath.Dir(m.path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("mkdir config dir: %w", err)
	}
	tmp, err := os.CreateTemp(dir, ".config-*.yaml")
	if err != nil {
		return fmt.Errorf("create temp config: %w", err)
	}
	tmpName := tmp.Name()
	defer func() {
		if tmpName != "" {
			_ = os.Remove(tmpName)
		}
	}()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpName, m.path); err != nil {
		return err
	}
	tmpName = ""
	return nil
}

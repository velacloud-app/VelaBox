package model

import "time"

// MediaType classifies media items consistently across all modules.
type MediaType string

const (
	MediaTypeMovie MediaType = "movie"
	MediaTypeTV    MediaType = "tv"
	MediaTypeAnime MediaType = "anime"
	MediaTypeOther MediaType = "other"
)

// MTeamTorrent represents a torrent returned by M-Team search, detail, or RSS.
type MTeamTorrent struct {
	ID                   string    `json:"id"`
	Title                string    `json:"title"`
	SmallDescr           string    `json:"small_descr"`
	Category             string    `json:"category"`
	Size                 int64     `json:"size"`
	Seeders              int       `json:"seeders"`
	Leechers             int       `json:"leechers"`
	Discount             string    `json:"discount"` // FREE, _2X_FREE, PERCENT_50, PERCENT_70, _2X, _2X_PERCENT_50, NORMAL
	DiscountEndTime      string    `json:"discount_end_time"`
	UploadVolumeFactor   float64   `json:"upload_volume_factor"`
	DownloadVolumeFactor float64   `json:"download_volume_factor"`
	Free                 bool      `json:"free"`
	DoubleFree           bool      `json:"double_free"`
	HR                   bool      `json:"hr"`
	PageURL              string    `json:"page_url"`
	DownloadURL          string    `json:"download_url"`
	IMDbID               string    `json:"imdb_id"`
	CreatedDate          time.Time `json:"created_date"`
}

// BrushRule configures selection criteria for a brush task.
type BrushRule struct {
	FreeOnly         bool    `json:"free_only"`
	DoubleFreeOnly   bool    `json:"double_free_only"`
	ExcludeHR        bool    `json:"exclude_hr"`
	MinSizeGB        float64 `json:"min_size_gb"`
	MaxSizeGB        float64 `json:"max_size_gb"`
	MinSeeders       int     `json:"min_seeders"`
	MaxSeeders       int     `json:"max_seeders"`
	MaxPubAgeHours   float64 `json:"max_pub_age_hours"`
	IncludeRegex     string  `json:"include_regex"`
	ExcludeRegex     string  `json:"exclude_regex"`
	MaxDownloading   int     `json:"max_downloading"`
	MaxSeedSizeGB    float64 `json:"max_seed_size_gb"`
	DownloadLimitKB  int64   `json:"download_limit_kb"`
	UploadLimitKB    int64   `json:"upload_limit_kb"`
}

// FractionRule configures partial download (拆包) for large brush torrents.
type FractionRule struct {
	Enabled      bool    `json:"enabled"`
	MinTorrentGB float64 `json:"min_torrent_gb"` // apply fraction download when torrent >= threshold
	TargetRatio  float64 `json:"target_ratio"`   // e.g. 0.35 means download ~35% of files
	MaxSizeGB    float64 `json:"max_size_gb"`    // optional absolute cap in GB
}

// BrushRemoveRule configures auto-removal criteria for brush torrents.
type BrushRemoveRule struct {
	MaxSeedingHours   float64 `json:"max_seeding_hours"`
	MinRatio          float64 `json:"min_ratio"`
	MaxDownloadHours  float64 `json:"max_download_hours"`
	MinAvgUpSpeedKB   float64 `json:"min_avg_up_speed_kb"`
	MaxInactiveHours  float64 `json:"max_inactive_hours"`
	MaxUploadedGB     float64 `json:"max_uploaded_gb"`
	LimitSpeedOnExp   bool    `json:"limit_speed_on_exp"`   // 限免到期降速至 1B/s
	DeleteOnFreeExp   bool    `json:"delete_on_free_exp"`   // 限免到期自动删种
}

// BrushTask represents a configured M-Team brush task stored in SQLite.
type BrushTask struct {
	ID            int64           `json:"id"`
	Name          string          `json:"name"`
	SourceType    string          `json:"source_type"` // rss, mteam_search, mteam_large_pack
	RSSURL        string          `json:"rss_url"`
	Categories    []string        `json:"categories"`
	IntervalMin   int             `json:"interval_min"`
	SavePath      string          `json:"save_path"`
	Category      string          `json:"category"`
	Tags          string          `json:"tags"`
	State         string          `json:"state"` // Y=active, S=seed-only(no new dl), N=stopped
	Rule          BrushRule       `json:"rule"`
	FractionRule  FractionRule    `json:"fraction_rule"`
	RemoveRule    BrushRemoveRule `json:"remove_rule"`
	DownloadCount int64           `json:"download_count"`
	RemoveCount   int64           `json:"remove_count"`
	DownloadBytes int64           `json:"download_bytes"`
	UploadBytes   int64           `json:"upload_bytes"`
	UpdatedAt     time.Time       `json:"updated_at"`
}

// BrushTorrent tracks each torrent added by a brush task.
type BrushTorrent struct {
	ID           int64     `json:"id"`
	TaskID       int64     `json:"task_id"`
	MTeamID      string    `json:"mteam_id"`
	Title        string    `json:"title"`
	Size         int64     `json:"size"`
	Enclosure    string    `json:"enclosure"`
	Hash         string    `json:"hash"`
	FreeDeadline string    `json:"free_deadline"`
	SpeedLimited bool      `json:"speed_limited"`
	Removed      bool      `json:"removed"`
	Uploaded     int64     `json:"uploaded"`
	Downloaded   int64     `json:"downloaded"`
	CreatedAt    time.Time `json:"created_at"`
	UpdatedAt    time.Time `json:"updated_at"`

	// Live qBittorrent metrics populated on query when available (omitted when zero/offline).
	LiveSize int64   `json:"live_size,omitempty"`
	Progress float64 `json:"progress,omitempty"`
	State    string  `json:"state,omitempty"`
	DlSpeed  int64   `json:"dlspeed,omitempty"`
	UpSpeed  int64   `json:"upspeed,omitempty"`
	Ratio    float64 `json:"ratio,omitempty"`
}

// BrushTaskStats holds real-time and cumulative statistics for a single brush task.
type BrushTaskStats struct {
	TaskID            int64   `json:"task_id"`
	Name              string  `json:"name"`
	State             string  `json:"state"`
	ActiveCount       int     `json:"active_count"`
	DownloadingCount  int     `json:"downloading_count"`
	SeedingCount      int     `json:"seeding_count"`
	SpeedLimitedCount int     `json:"speed_limited_count"`
	ActiveSizeBytes   int64   `json:"active_size_bytes"`
	MaxSeedSizeBytes  int64   `json:"max_seed_size_bytes"`
	UsagePercent      float64 `json:"usage_percent"`
	LiveUploadSpeed   int64   `json:"live_upload_speed"`
	LiveDownloadSpeed int64   `json:"live_download_speed"`
	DownloadCount     int64   `json:"download_count"`
	RemoveCount       int64   `json:"remove_count"`
	DownloadBytes     int64   `json:"download_bytes"`
	UploadBytes       int64   `json:"upload_bytes"`
	Ratio             float64 `json:"ratio"`
}

// BrushStats holds global real-time and cumulative statistics across all brush tasks.
// All live metrics strictly count brush torrents only and exclude subscribed media downloads.
type BrushStats struct {
	QBConnected       bool             `json:"qb_connected"`
	TotalTasks        int              `json:"total_tasks"`
	ActiveTasks       int              `json:"active_tasks"`
	SeedOnlyTasks     int              `json:"seed_only_tasks"`
	StoppedTasks      int              `json:"stopped_tasks"`
	ActiveTorrents    int              `json:"active_torrents"`
	DownloadingCount  int              `json:"downloading_count"`
	SeedingCount      int              `json:"seeding_count"`
	SpeedLimitedCount int              `json:"speed_limited_count"`
	ActiveSizeBytes   int64            `json:"active_size_bytes"`
	MaxSeedSizeBytes  int64            `json:"max_seed_size_bytes"`
	LiveUploadSpeed   int64            `json:"live_upload_speed"`
	LiveDownloadSpeed int64            `json:"live_download_speed"`
	TotalDownloads    int64            `json:"total_downloads"`
	TotalRemoves      int64            `json:"total_removes"`
	TotalDownloadByte int64            `json:"total_download_bytes"`
	TotalUploadByte   int64            `json:"total_upload_bytes"`
	OverallRatio      float64          `json:"overall_ratio"`
	Tasks             []BrushTaskStats `json:"tasks"`
}

// QBTorrent models a torrent in qBittorrent Web API v2.
type QBTorrent struct {
	Hash           string  `json:"hash"`
	Name           string  `json:"name"`
	Size           int64   `json:"size"`
	TotalSize      int64   `json:"total_size"`
	Progress       float64 `json:"progress"`
	State          string  `json:"state"`
	Category       string  `json:"category"`
	Tags           string  `json:"tags"`
	SavePath       string  `json:"save_path"`
	ContentPath    string  `json:"content_path"`
	DlSpeed        int64   `json:"dlspeed"`
	UpSpeed        int64   `json:"upspeed"`
	Downloaded     int64   `json:"downloaded"`
	Uploaded       int64   `json:"uploaded"`
	Ratio          float64 `json:"ratio"`
	AddedOn        int64   `json:"added_on"`
	CompletionOn   int64   `json:"completion_on"`
	LastActivity   int64   `json:"last_activity"`
	SeedingTime    int64   `json:"seeding_time"`
	TimeActive     int64   `json:"time_active"`
	DlLimit        int64   `json:"dl_limit"`
	UpLimit        int64   `json:"up_limit"`
	NumSeeds       int     `json:"num_seeds"`
	NumLeechs      int     `json:"num_leechs"`
	Tracker        string  `json:"tracker"`
}

// QBTorrentFile models an individual file inside a qBittorrent torrent.
type QBTorrentFile struct {
	Index    int     `json:"index"`
	Name     string  `json:"name"`
	Size     int64   `json:"size"`
	Progress float64 `json:"progress"`
	Priority int     `json:"priority"` // 0=skip, 1=normal, 6=high, 7=max
}

// DownloadTask is the persisted state of a qBittorrent download task synced in SQLite.
type DownloadTask struct {
	ID            int64     `json:"id"`
	Hash          string    `json:"hash"`
	Name          string    `json:"name"`
	Source        string    `json:"source"` // manual, subscribe, brush, external
	MediaType     MediaType `json:"media_type"`
	Title         string    `json:"title"`
	Year          string    `json:"year"`
	TMDBID        string    `json:"tmdb_id"`
	DoubanID      string    `json:"douban_id"`
	Season        int       `json:"season"`
	Episodes      string    `json:"episodes"`
	Category      string    `json:"category"`
	Tags          string    `json:"tags"`
	SavePath      string    `json:"save_path"`
	ContentPath   string    `json:"content_path"`
	Size          int64     `json:"size"`
	Progress      float64   `json:"progress"`
	State         string    `json:"state"`
	Ratio         float64   `json:"ratio"`
	Uploaded      int64     `json:"uploaded"`
	Downloaded    int64     `json:"downloaded"`
	Organized           bool      `json:"organized"`
	Protected           bool      `json:"protected"` // prevents auto-remove/brush-delete before Emby sync completes
	OrganizeError       string    `json:"organize_error"`
	OrganizeRetryCount  int       `json:"organize_retry_count,omitempty"`
	OrganizeNextRetryAt time.Time `json:"organize_next_retry_at,omitempty"`
	CreatedAt           time.Time `json:"created_at"`
	UpdatedAt           time.Time `json:"updated_at"`
}

// DoubanItem represents a movie/TV item fetched from Douban wish/do/collect or search.
type DoubanItem struct {
	DoubanID      string    `json:"douban_id"`
	Title         string    `json:"title"`
	OriginalTitle string    `json:"original_title"`
	Year          string    `json:"year"`
	MediaType     MediaType `json:"media_type"`
	Season        int       `json:"season"`
	EpisodesCount int       `json:"episodes_count"`
	Rating        float64   `json:"rating"`
	PosterURL     string    `json:"poster_url"`
	Summary       string    `json:"summary"`
	IMDbID        string    `json:"imdb_id"`
	UserID        string    `json:"user_id"`
	InterestType  string    `json:"interest_type"` // wish, do, collect
	MarkedAt      time.Time `json:"marked_at"`
}

// Subscription represents a movie or TV/anime subscription in SQLite.
type Subscription struct {
	ID                int64     `json:"id"`
	Title             string    `json:"title"`
	OriginalTitle     string    `json:"original_title"`
	Year              string    `json:"year"`
	MediaType         MediaType `json:"media_type"`
	DoubanID          string    `json:"douban_id"`
	TMDBID            string    `json:"tmdb_id"`
	IMDbID            string    `json:"imdb_id"`
	Season            int       `json:"season"`
	TotalEpisodes     int       `json:"total_episodes"`
	StartEpisode      int       `json:"start_episode"`
	MissingEpisodes   []int     `json:"missing_episodes"`
	SearchKeyword     string    `json:"search_keyword"`
	Resolution        string    `json:"resolution"`
	Quality           string    `json:"quality"`
	IncludeRegex      string    `json:"include_regex"`
	ExcludeRegex      string    `json:"exclude_regex"`
	PreferFree        bool      `json:"prefer_free"`
	State             string    `json:"state"` // active, completed, paused
	Source            string    `json:"source"` // douban, manual
	PosterURL         string    `json:"poster_url"`
	LastSearchedAt    time.Time `json:"last_searched_at"`
	LastSearchStatus  string    `json:"last_search_status"`  // "", no_resource, downloaded, completed, error
	LastSearchMessage string    `json:"last_search_message"` // human-readable outcome / reason
	LastCandidates    int       `json:"last_candidates"`
	LastMatched       int       `json:"last_matched"`
	CompletedAt       time.Time `json:"completed_at,omitempty"`
	Note              string    `json:"note,omitempty"`
	CreatedAt         time.Time `json:"created_at"`
	UpdatedAt         time.Time `json:"updated_at"`
}

// SubscriptionStats summarizes subscription counts across states, unavailable breakdowns, and download history.
type SubscriptionStats struct {
	Total              int `json:"total"`
	Active             int `json:"active"`
	Completed          int `json:"completed"`
	Paused             int `json:"paused"`
	UnavailableTotal   int `json:"unavailable_total"`
	NoResource         int `json:"no_resource"`
	ErrorCount         int `json:"error_count"`
	Unsearched         int `json:"unsearched"`
	HistoryDownloading int `json:"history_downloading"`
	HistoryCompleted   int `json:"history_completed"`
	HistoryOrganized   int `json:"history_organized"`
}

// SubscriptionHistoryStats summarizes subscription download history counts across effective statuses.
type SubscriptionHistoryStats struct {
	Total       int `json:"total"`
	Downloading int `json:"downloading"`
	Completed   int `json:"completed"`
	Organized   int `json:"organized"`
}

// SubscriptionDownload records every torrent downloaded for a subscription and completed subscription history.
type SubscriptionDownload struct {
	ID             int64     `json:"id"`
	SubscriptionID int64     `json:"subscription_id"`
	Title          string    `json:"title"`
	OriginalTitle  string    `json:"original_title,omitempty"`
	Year           string    `json:"year"`
	MediaType      MediaType `json:"media_type"`
	TMDBID         string    `json:"tmdb_id,omitempty"`
	DoubanID       string    `json:"douban_id,omitempty"`
	Season         int       `json:"season,omitempty"`
	TotalEpisodes  int       `json:"total_episodes,omitempty"`
	Episodes       string    `json:"episodes,omitempty"`
	TorrentID      string    `json:"torrent_id,omitempty"`
	TorrentTitle   string    `json:"torrent_title,omitempty"`
	TorrentSize    int64     `json:"torrent_size,omitempty"`
	TorrentHash    string    `json:"torrent_hash,omitempty"`
	Site           string    `json:"site,omitempty"`
	Status         string    `json:"status"` // downloading, completed, organized
	Source         string    `json:"source"` // subscribe, emby, manual, douban
	Note           string    `json:"note,omitempty"`
	Progress       float64   `json:"progress,omitempty"` // enriched live/synced progress 0..1
	DownloadedAt   time.Time `json:"downloaded_at"`
	CompletedAt    time.Time `json:"completed_at,omitempty"`
	UpdatedAt      time.Time `json:"updated_at"`
}

// EmbyLibrary represents a configured library folder in Emby.
type EmbyLibrary struct {
	ID             string   `json:"id"`
	Name           string   `json:"name"`
	CollectionType string   `json:"collection_type"` // movies, tvshows, etc.
	Paths          []string `json:"paths"`
}

// EmbyItem represents a movie, TV series, or standalone video synced from Emby.
type EmbyItem struct {
	ID          string    `json:"id"`
	Name        string    `json:"name"`
	OrigTitle   string    `json:"original_title"`
	ItemType    string    `json:"item_type"` // Movie, Series, Video
	Year        string    `json:"year"`
	TMDBID      string    `json:"tmdb_id"`
	IMDbID      string    `json:"imdb_id"`
	Path        string    `json:"path"`
	LibraryName string    `json:"library_name"`
	Episodes    []string  `json:"episodes,omitempty"` // e.g. ["S01E01", "S01E02"]
	Tags        []string  `json:"tags,omitempty"`     // merged Emby Tags & TagItems
	Genres      []string  `json:"genres,omitempty"`   // Emby Genres
	Status      string    `json:"status,omitempty"`   // Continuing, Ended, etc.
	UpdatedAt   time.Time `json:"updated_at"`
}

// EmbyCounts holds Emby media item counts.
type EmbyCounts struct {
	MovieCount   int `json:"MovieCount"`
	SeriesCount  int `json:"SeriesCount"`
	EpisodeCount int `json:"EpisodeCount"`
}

// AIAnalysisResult is the structured output of AI media identification & Emby folder planning.
type AIAnalysisResult struct {
	IsMedia           bool      `json:"is_media"`
	MediaType         MediaType `json:"media_type"`
	Title             string    `json:"title"`
	EnglishTitle      string    `json:"english_title"`
	Year              string    `json:"year"`
	Season            int       `json:"season"`
	Episode           int       `json:"episode"`
	EndEpisode        int       `json:"end_episode,omitempty"`
	Resolution        string    `json:"resolution"`
	Edition           string    `json:"edition"`
	SecondaryCategory string    `json:"secondary_category"`
	MatchedEmbyDir    string    `json:"matched_emby_dir,omitempty"`
	SuggestedRelPath  string    `json:"suggested_rel_path"`
	Confidence        float64   `json:"confidence"`
	Reason            string    `json:"reason"`
	UsedAI            bool      `json:"used_ai"`
	TMDBID            string    `json:"tmdb_id,omitempty"`
}

// OrganizeRecord logs every file organization action into Emby folders.
type OrganizeRecord struct {
	ID               int64     `json:"id"`
	RunID            string    `json:"run_id"`
	SourceType       string    `json:"source_type"` // qb, dir_sync, ai_calibrate, manual
	TorrentHash      string    `json:"torrent_hash"`
	SourcePath       string    `json:"source_path"`
	TargetPath       string    `json:"target_path"`
	QuarantinePath   string    `json:"quarantine_path"`
	TransferMode     string    `json:"transfer_mode"`
	MediaType        MediaType `json:"media_type"`
	Title            string    `json:"title"`
	Year             string    `json:"year"`
	TMDBID           string    `json:"tmdb_id"`
	Season           int       `json:"season"`
	Episode          int       `json:"episode"`
	SecondaryCat     string    `json:"secondary_category"`
	UsedAI           bool      `json:"used_ai"`
	AIConfidence     float64   `json:"ai_confidence"`
	Status           string    `json:"status"` // success, skipped, dry_run, failed, unknown
	Message          string    `json:"message"`
	FileSize         int64     `json:"file_size"`
	CreatedAt        time.Time `json:"created_at"`
}

// OrganizeFailure tracks bounded retry / permanent-failure suppression state per source file path
// so automatic organizer runs do not endlessly retry deterministic conflicts or persistent errors.
type OrganizeFailure struct {
	SourcePath   string    `json:"source_path"`
	SourceType   string    `json:"source_type"`
	TorrentHash  string    `json:"torrent_hash,omitempty"`
	Status       string    `json:"status"` // failed, unknown, ignored
	Message      string    `json:"message"`
	Attempts     int       `json:"attempts"`
	Permanent    bool      `json:"permanent"`
	LastFailedAt time.Time `json:"last_failed_at"`
	NextRetryAt  time.Time `json:"next_retry_at,omitempty"`
}

// OrganizeRunSummary summarizes a batch organize / AI calibration run.
type OrganizeRunSummary struct {
	RunID          string           `json:"run_id"`
	Trigger        string           `json:"trigger"`
	DryRun         bool             `json:"dry_run"`
	StartedAt      time.Time        `json:"started_at"`
	FinishedAt     time.Time        `json:"finished_at"`
	BackupPath     string           `json:"backup_path,omitempty"`
	Scanned        int              `json:"scanned"`
	Organized      int              `json:"organized"`
	Skipped        int              `json:"skipped"`
	Quarantined    int              `json:"quarantined"`
	Unknown        int              `json:"unknown"`
	Failed         int              `json:"failed"`
	AICalls        int              `json:"ai_calls"`
	EmbyRefreshed  bool             `json:"emby_refreshed"`
	Records        []OrganizeRecord `json:"records,omitempty"`
}

// EmbySeasonGap describes existing vs missing episodes for a single season of a Series.
type EmbySeasonGap struct {
	Season           int    `json:"season"`
	ExistingEpisodes []int  `json:"existing_episodes,omitempty"`
	MissingEpisodes  []int  `json:"missing_episodes,omitempty"`
	ExpectedEpisodes int    `json:"expected_episodes"`
	MissingFull      bool   `json:"missing_full"`
	Source           string `json:"source"` // tmdb, ai, gap_detect
	Summary          string `json:"summary,omitempty"`
}

// EmbyMTeamCandidate summarizes a matched M-Team torrent candidate for supplementing a missing series/season.
type EmbyMTeamCandidate struct {
	TorrentID       string `json:"torrent_id"`
	Title           string `json:"title"`
	SmallDescr      string `json:"small_descr,omitempty"`
	Size            int64  `json:"size"`
	Seeders         int    `json:"seeders"`
	Leechers        int    `json:"leechers"`
	Discount        string `json:"discount,omitempty"`
	Free            bool   `json:"free"`
	DoubleFree      bool   `json:"double_free"`
	HR              bool   `json:"hr"`
	PageURL         string `json:"page_url,omitempty"`
	CoveredEpisodes []int  `json:"covered_episodes,omitempty"`
	IsSeasonPack    bool   `json:"is_season_pack,omitempty"`
	MatchNote       string `json:"match_note,omitempty"`
}

// EmbyMissingSeries reports a TV/Anime series in Emby that has missing seasons or episodes.
type EmbyMissingSeries struct {
	EmbyItemID        string               `json:"emby_item_id"`
	Title             string               `json:"title"`
	OriginalTitle     string               `json:"original_title,omitempty"`
	Year              string               `json:"year,omitempty"`
	MediaType         MediaType            `json:"media_type"` // tv or anime
	TMDBID            string               `json:"tmdb_id,omitempty"`
	IMDbID            string               `json:"imdb_id,omitempty"`
	LibraryName       string               `json:"library_name,omitempty"`
	Path              string               `json:"path,omitempty"`
	SeriesStatus      string               `json:"series_status,omitempty"`
	TotalSeasons      int                  `json:"total_seasons"`
	ExistingEpisodes  int                  `json:"existing_episodes"`
	MissingTotal      int                  `json:"missing_total"`
	Seasons           []EmbySeasonGap      `json:"seasons"`
	MissingSummary    string               `json:"missing_summary"`
	AnalysisSource    string               `json:"analysis_source"` // tmdb, ai, gap_detect, tmdb+ai
	AIAdvice          string               `json:"ai_advice,omitempty"`
	SearchKeyword     string               `json:"search_keyword"`
	RecommendAction   string               `json:"recommend_action"` // supplement, wait, verify
	AlreadySubscribed bool                 `json:"already_subscribed"`
	SubscriptionID    int64                `json:"subscription_id,omitempty"`
	MTeamChecked      bool                 `json:"mteam_checked"`
	MTeamAvailable    bool                 `json:"mteam_available"`
	MTeamCandidates   []EmbyMTeamCandidate `json:"mteam_candidates,omitempty"`
	MTeamMessage      string               `json:"mteam_message,omitempty"`
	SupplementStatus  string               `json:"supplement_status,omitempty"` // "", subscribed, downloaded, ignored
}

// EmbyEducationItem represents a single educational resource item found in Emby (often without tags).
type EmbyEducationItem struct {
	EmbyItemID      string   `json:"emby_item_id"`
	Title           string   `json:"title"`
	OriginalTitle   string   `json:"original_title,omitempty"`
	ItemType        string   `json:"item_type"`
	Year            string   `json:"year,omitempty"`
	LibraryName     string   `json:"library_name,omitempty"`
	Path            string   `json:"path,omitempty"`
	ExistingTags    []string `json:"existing_tags,omitempty"`
	MissingTags     bool     `json:"missing_tags"`
	EpisodeCount    int      `json:"episode_count,omitempty"`
	Episodes        []string `json:"episodes,omitempty"`
	MissingEpisodes []int    `json:"missing_episodes,omitempty"`
	Subject         string   `json:"subject"`
	Stage           string   `json:"stage,omitempty"`
	NormalizedTitle string   `json:"normalized_title"`
	SuggestedTags   []string `json:"suggested_tags"`
	SuggestedFolder string   `json:"suggested_folder"`
	TargetPath      string   `json:"target_path,omitempty"`
	DetectMethod    string   `json:"detect_method"` // ai, title_rule, path_rule, tag
	Confidence      float64  `json:"confidence"`
	Reason          string   `json:"reason,omitempty"`
	TagApplied      bool     `json:"tag_applied,omitempty"`
	Organized       bool     `json:"organized,omitempty"`
}

// EmbyEducationGroup organizes educational items by normalized title.
type EmbyEducationGroup struct {
	GroupKey        string              `json:"group_key"`
	Title           string              `json:"title"`
	Subject         string              `json:"subject"`
	Stage           string              `json:"stage,omitempty"`
	SuggestedTags   []string            `json:"suggested_tags"`
	SuggestedFolder string              `json:"suggested_folder"`
	ItemCount       int                 `json:"item_count"`
	EpisodeCount    int                 `json:"episode_count"`
	MissingTagCount int                 `json:"missing_tag_count"`
	MissingSummary  string              `json:"missing_summary,omitempty"`
	Items           []EmbyEducationItem `json:"items"`
}

// EmbyUnrecognizedItem represents an Emby library item lacking TMDB/IMDb scraping
// or residing in an unrecognized folder, together with its AI recognition & target path plan.
type EmbyUnrecognizedItem struct {
	EmbyItemID         string    `json:"emby_item_id"`
	RawTitle           string    `json:"raw_title"`
	ItemType           string    `json:"item_type"` // Movie, Series, Video, File
	LibraryName        string    `json:"library_name,omitempty"`
	SourcePath         string    `json:"source_path,omitempty"`
	FileCount          int       `json:"file_count,omitempty"`
	UnrecognizedReason string    `json:"unrecognized_reason"`
	Recognized         bool      `json:"recognized"`
	MediaType          MediaType `json:"media_type,omitempty"`
	SuggestedTitle     string    `json:"suggested_title,omitempty"`
	EnglishTitle       string    `json:"english_title,omitempty"`
	Year               string    `json:"year,omitempty"`
	Season             int       `json:"season,omitempty"`
	Episode            int       `json:"episode,omitempty"`
	TMDBID             string    `json:"tmdb_id,omitempty"`
	SecondaryCategory  string    `json:"secondary_category,omitempty"`
	MatchedEmbyDir     string    `json:"matched_emby_dir,omitempty"`
	TargetPath         string    `json:"target_path,omitempty"`
	Confidence         float64   `json:"confidence"`
	UsedAI             bool      `json:"used_ai"`
	AIReason           string    `json:"ai_reason,omitempty"`
	NeedsMove          bool      `json:"needs_move"`
	Organized          bool      `json:"organized,omitempty"`
	OrganizeStatus     string    `json:"organize_status,omitempty"` // "", organized, dry_run, skipped, failed
	OrganizeMessage    string    `json:"organize_message,omitempty"`
}

// AITorrentVerifyVerdict is the AI verification verdict for one candidate torrent against a subscription.
type AITorrentVerifyVerdict struct {
	TorrentID    string  `json:"torrent_id"`
	TorrentTitle string  `json:"torrent_title,omitempty"`
	SmallDescr   string  `json:"small_descr,omitempty"`
	Size         int64   `json:"size,omitempty"`
	Seeders      int     `json:"seeders,omitempty"`
	Match        bool    `json:"match"`
	Confidence   float64 `json:"confidence"`
	Reason       string  `json:"reason"`
}

// AISubscriptionAuditItem holds the AI accuracy diagnosis and optional M-Team candidate verification
// for a single subscription so Douban/manual subscriptions do not download the wrong movie or show.
type AISubscriptionAuditItem struct {
	SubscriptionID         int64                    `json:"subscription_id"`
	Title                  string                   `json:"title"`
	OriginalTitle          string                   `json:"original_title,omitempty"`
	Year                   string                   `json:"year,omitempty"`
	MediaType              MediaType                `json:"media_type"`
	Season                 int                      `json:"season,omitempty"`
	TotalEpisodes          int                      `json:"total_episodes,omitempty"`
	Source                 string                   `json:"source,omitempty"`
	DoubanID               string                   `json:"douban_id,omitempty"`
	TMDBID                 string                   `json:"tmdb_id,omitempty"`
	CurrentKeyword         string                   `json:"current_keyword,omitempty"`
	CurrentExcludeRegex    string                   `json:"current_exclude_regex,omitempty"`
	Status                 string                   `json:"status"`     // accurate, warning, mismatch
	RiskLevel              string                   `json:"risk_level"` // low, medium, high
	Confidence             float64                  `json:"confidence"`
	UsedAI                 bool                     `json:"used_ai"`
	Summary                string                   `json:"summary"`
	Issues                 []string                 `json:"issues,omitempty"`
	HasSuggestion          bool                     `json:"has_suggestion"`
	SuggestedTitle         string                   `json:"suggested_title,omitempty"`
	SuggestedOriginalTitle string                   `json:"suggested_original_title,omitempty"`
	SuggestedYear          string                   `json:"suggested_year,omitempty"`
	SuggestedMediaType     MediaType                `json:"suggested_media_type,omitempty"`
	SuggestedTMDBID        string                   `json:"suggested_tmdb_id,omitempty"`
	SuggestedKeyword       string                   `json:"suggested_keyword,omitempty"`
	SuggestedExcludeRegex  string                   `json:"suggested_exclude_regex,omitempty"`
	MTeamChecked           bool                     `json:"mteam_checked"`
	MTeamTotal             int                      `json:"mteam_total,omitempty"`
	MTeamRuleMatched       int                      `json:"mteam_rule_matched,omitempty"`
	MTeamVerifiedOK        int                      `json:"mteam_verified_ok,omitempty"`
	MTeamRejected          int                      `json:"mteam_rejected,omitempty"`
	Candidates             []AITorrentVerifyVerdict `json:"candidates,omitempty"`
}

// AISubscriptionAuditReport summarizes an AI accuracy audit across active subscriptions.
type AISubscriptionAuditReport struct {
	CheckedAt        time.Time                 `json:"checked_at"`
	TotalChecked     int                       `json:"total_checked"`
	AccurateCount    int                       `json:"accurate_count"`
	WarningCount     int                       `json:"warning_count"`
	MismatchCount    int                       `json:"mismatch_count"`
	RejectedTorrents int                       `json:"rejected_torrents"`
	UsedAI           bool                      `json:"used_ai"`
	UsedTMDB         bool                      `json:"used_tmdb"`
	AICalls          int                       `json:"ai_calls"`
	Items            []AISubscriptionAuditItem `json:"items"`
	Warnings         []string                  `json:"warnings,omitempty"`
}

// EmbyAuditSummary holds high-level metrics and AI narrative summary for an Emby library audit.
type EmbyAuditSummary struct {
	TotalItems                  int      `json:"total_items"`
	MovieCount                  int      `json:"movie_count"`
	SeriesCount                 int      `json:"series_count"`
	VideoCount                  int      `json:"video_count"`
	CompleteSeriesCount         int      `json:"complete_series_count"`
	MissingSeriesCount          int      `json:"missing_series_count"`
	MissingSeasonCount          int      `json:"missing_season_count"`
	MissingEpisodeCount         int      `json:"missing_episode_count"`
	UnrecognizedCount           int      `json:"unrecognized_count"`
	UnrecognizedRecognizedCount int      `json:"unrecognized_recognized_count"`
	EducationItemCount          int      `json:"education_item_count"`
	EducationGroupCount         int      `json:"education_group_count"`
	EducationUntagged           int      `json:"education_untagged_count"`
	MTeamCheckedCount           int      `json:"mteam_checked_count"`
	MTeamAvailableCount         int      `json:"mteam_available_count"`
	UsedAI                      bool     `json:"used_ai"`
	UsedTMDB                    bool     `json:"used_tmdb"`
	AICalls                     int      `json:"ai_calls"`
	TMDBCalls                   int      `json:"tmdb_calls"`
	Headline                    string   `json:"headline"`
	Narrative                   string   `json:"narrative"`
	Recommendations             []string `json:"recommendations,omitempty"`
}

// EmbyAuditReport is the persisted snapshot of an AI Emby library analysis run.
type EmbyAuditReport struct {
	ID                string                 `json:"id"`
	StartedAt         time.Time              `json:"started_at"`
	FinishedAt        time.Time              `json:"finished_at"`
	SyncedFromEmby    bool                   `json:"synced_from_emby"`
	Summary           EmbyAuditSummary       `json:"summary"`
	UnrecognizedItems []EmbyUnrecognizedItem `json:"unrecognized_items"`
	MissingSeries     []EmbyMissingSeries    `json:"missing_series"`
	EducationGroups   []EmbyEducationGroup   `json:"education_groups"`
	Warnings          []string               `json:"warnings,omitempty"`
}

// SubSearchCandidate represents one M-Team candidate torrent evaluated against a subscription
// for the interactive search & pick workbench.
type SubSearchCandidate struct {
	Torrent           MTeamTorrent            `json:"torrent"`
	Matched           bool                    `json:"matched"`
	Recommended       bool                    `json:"recommended"`
	AlreadyDownloaded bool                    `json:"already_downloaded"`
	DownloadStatus    string                  `json:"download_status,omitempty"` // downloading, completed, organized
	ParsedSeasons     []int                   `json:"parsed_seasons,omitempty"`
	ParsedEpisodes    []int                   `json:"parsed_episodes,omitempty"`
	IsSeasonPack      bool                    `json:"is_season_pack,omitempty"`
	EpisodesLabel     string                  `json:"episodes_label,omitempty"`
	CoveredMissing    []int                   `json:"covered_missing,omitempty"`
	RejectReasons     []string                `json:"reject_reasons,omitempty"`
	AIVerdict         *AITorrentVerifyVerdict `json:"ai_verdict,omitempty"`
}

// SubSearchPreviewResult is returned by POST /api/v1/subscriptions/{id}/preview-search.
type SubSearchPreviewResult struct {
	SubscriptionID         int64                `json:"subscription_id"`
	Title                  string               `json:"title"`
	OriginalTitle          string               `json:"original_title,omitempty"`
	Year                   string               `json:"year,omitempty"`
	MediaType              MediaType            `json:"media_type"`
	Season                 int                  `json:"season,omitempty"`
	TotalEpisodes          int                  `json:"total_episodes,omitempty"`
	MissingEpisodes        []int                `json:"missing_episodes,omitempty"`
	KeywordsUsed           []string             `json:"keywords_used"`
	TotalCandidates        int                  `json:"total_candidates"`
	MatchedCount           int                  `json:"matched_count"`
	RecommendedCount       int                  `json:"recommended_count"`
	AlreadyDownloadedCount int                  `json:"already_downloaded_count"`
	EmbyAlreadyComplete    bool                 `json:"emby_already_complete,omitempty"`
	UsedAIVerify           bool                 `json:"used_ai_verify,omitempty"`
	Message                string               `json:"message,omitempty"`
	Candidates             []SubSearchCandidate `json:"candidates"`
}

// SubDownloadedItem summarizes one torrent pushed to qBittorrent for a subscription.
type SubDownloadedItem struct {
	TorrentID    string `json:"torrent_id"`
	TorrentTitle string `json:"torrent_title"`
	TorrentSize  int64  `json:"torrent_size,omitempty"`
	Episodes     string `json:"episodes,omitempty"`
	TorrentHash  string `json:"torrent_hash,omitempty"`
	Status       string `json:"status"` // submitted, error
	Error        string `json:"error,omitempty"`
}

// SubDownloadSelectionResult summarizes POST /api/v1/subscriptions/{id}/download-torrents.
type SubDownloadSelectionResult struct {
	SubscriptionID int64               `json:"subscription_id"`
	Title          string              `json:"title"`
	Submitted      int                 `json:"submitted"`
	Failed         int                 `json:"failed"`
	MissingAfter   []int               `json:"missing_after,omitempty"`
	StateAfter     string              `json:"state_after"`
	Message        string              `json:"message,omitempty"`
	Items          []SubDownloadedItem `json:"items"`
}

// SubSeasonOverview represents one season of a TV/Anime series in the subscription detail view.
type SubSeasonOverview struct {
	Season            int     `json:"season"`
	Name              string  `json:"name,omitempty"`
	Year              string  `json:"year,omitempty"`
	EpisodeCount      int     `json:"episode_count"`
	DoubanID          string  `json:"douban_id,omitempty"`
	PosterURL         string  `json:"poster_url,omitempty"`
	Rating            float64 `json:"rating,omitempty"`
	SubscriptionID    int64   `json:"subscription_id,omitempty"`
	SubscriptionState string  `json:"subscription_state,omitempty"`
	MissingEpisodes   []int   `json:"missing_episodes,omitempty"`
	EmbyEpisodes      []int   `json:"emby_episodes,omitempty"`
	InFlightEpisodes  []int   `json:"in_flight_episodes,omitempty"`
	InFlightFullPack  bool    `json:"in_flight_full_pack,omitempty"`
	Source            string  `json:"source,omitempty"`
}

// SubDownloadRecordView enriches a SubscriptionDownload with live qB/organize pipeline details.
type SubDownloadRecordView struct {
	SubscriptionDownload
	OrganizeError string `json:"organize_error,omitempty"`
	QBState       string `json:"qb_state,omitempty"`
	Organized     bool   `json:"organized,omitempty"`
}

// SubDetailResponse aggregates full metadata, seasons, Emby coverage, and download pipeline
// for the subscription poster detail & episode-picker modal.
type SubDetailResponse struct {
	Subscription         Subscription            `json:"subscription"`
	EmbyItemID           string                  `json:"emby_item_id,omitempty"`
	EmbyMatched          bool                    `json:"emby_matched"`
	EmbyLibraryName      string                  `json:"emby_library_name,omitempty"`
	EmbyPath             string                  `json:"emby_path,omitempty"`
	EmbyTotalEpisodes    int                     `json:"emby_total_episodes,omitempty"`
	Overview             string                  `json:"overview,omitempty"`
	Rating               float64                 `json:"rating,omitempty"`
	Seasons              []SubSeasonOverview     `json:"seasons,omitempty"`
	RelatedSubscriptions []Subscription          `json:"related_subscriptions,omitempty"`
	Downloads            []SubDownloadRecordView `json:"downloads,omitempty"`
}

// ---------- Built-in Media Center (VelaCinema) ----------

type MediaLibrary struct {
	ID            string     `json:"id"`
	Name          string     `json:"name"`
	MediaType     string     `json:"media_type"` // movie, tv, anime, education, mixed
	Paths         []string   `json:"paths"`
	Enabled       bool       `json:"enabled"`
	WriteNFO      bool       `json:"write_nfo"`
	ItemCount     int        `json:"item_count,omitempty"`
	FileCount     int        `json:"file_count,omitempty"`
	TotalBytes    int64      `json:"total_bytes,omitempty"`
	LastScannedAt *time.Time `json:"last_scanned_at,omitempty"`
	CreatedAt     time.Time  `json:"created_at"`
	UpdatedAt     time.Time  `json:"updated_at"`
}

type MediaCastMember struct {
	Name        string `json:"name"`
	Character   string `json:"character,omitempty"`
	ProfilePath string `json:"profile_path,omitempty"`
}

type MediaStreamInfo struct {
	Index     int    `json:"index"`
	Type      string `json:"type"` // video, audio, subtitle
	Codec     string `json:"codec"`
	Language  string `json:"language,omitempty"`
	Title     string `json:"title,omitempty"`
	Channels  int    `json:"channels,omitempty"`
	Width     int    `json:"width,omitempty"`
	Height    int    `json:"height,omitempty"`
	HDR       string `json:"hdr,omitempty"`
	IsDefault bool   `json:"is_default,omitempty"`
	IsForced  bool   `json:"is_forced,omitempty"`
}

type MediaChapter struct {
	Title   string `json:"title"`
	StartMS int64  `json:"start_ms"`
	EndMS   int64  `json:"end_ms"`
}

type MediaFile struct {
	ID            string            `json:"id"`
	ItemID        string            `json:"item_id"`
	Path          string            `json:"path"`
	Size          int64             `json:"size"`
	Mtime         int64             `json:"mtime"`
	Dev           uint64            `json:"dev,omitempty"`
	Ino           uint64            `json:"ino,omitempty"`
	VersionLabel  string            `json:"version_label,omitempty"`
	Edition       string            `json:"edition,omitempty"`
	Container     string            `json:"container,omitempty"`
	VideoCodec    string            `json:"video_codec,omitempty"`
	Width         int               `json:"width,omitempty"`
	Height        int               `json:"height,omitempty"`
	HDRType       string            `json:"hdr_type,omitempty"`
	AudioCodec    string            `json:"audio_codec,omitempty"`
	AudioChannels int               `json:"audio_channels,omitempty"`
	DurationMS    int64             `json:"duration_ms,omitempty"`
	Bitrate       int64             `json:"bitrate,omitempty"`
	Streams       []MediaStreamInfo `json:"streams,omitempty"`
	Chapters      []MediaChapter    `json:"chapters,omitempty"`
	ProbeSource   string            `json:"probe_source,omitempty"`
	ProbedAt      *time.Time        `json:"probed_at,omitempty"`
	Missing       bool              `json:"missing,omitempty"`
	UpdatedAt     time.Time         `json:"updated_at"`
}

type MediaSubtitle struct {
	ID          string `json:"id"`
	FileID      string `json:"file_id"`
	Source      string `json:"source"` // external, embedded
	StreamIndex int    `json:"stream_index"`
	Path        string `json:"path,omitempty"`
	Format      string `json:"format"` // srt, ass, ssa, vtt, sup, sub
	Language    string `json:"language,omitempty"`
	Title       string `json:"title,omitempty"`
	IsDefault   bool   `json:"is_default,omitempty"`
	IsForced    bool   `json:"is_forced,omitempty"`
}

type MediaProfile struct {
	ID        string    `json:"id"`
	Name      string    `json:"name"`
	Avatar    string    `json:"avatar,omitempty"`
	IsKids    bool      `json:"is_kids"`
	CreatedAt time.Time `json:"created_at"`
}

type MediaWatchState struct {
	ProfileID     string     `json:"profile_id"`
	ItemID        string     `json:"item_id"`
	FileID        string     `json:"file_id,omitempty"`
	PositionMS    int64      `json:"position_ms"`
	DurationMS    int64      `json:"duration_ms"`
	Watched       bool       `json:"watched"`
	PlayCount     int        `json:"play_count"`
	InWatchlist   bool       `json:"in_watchlist"`
	Favorited     bool       `json:"favorited"`
	KeepForever   bool       `json:"keep_forever"`
	LastWatchedAt *time.Time `json:"last_watched_at,omitempty"`
	UpdatedAt     time.Time  `json:"updated_at"`
}

type MediaMarker struct {
	ID      int64  `json:"id,omitempty"`
	ItemID  string `json:"item_id"`
	Kind    string `json:"kind"` // intro, credits
	StartMS int64  `json:"start_ms"`
	EndMS   int64  `json:"end_ms"`
	Source  string `json:"source,omitempty"` // chapter, manual, series_default
}

type MediaItem struct {
	ID               string            `json:"id"`
	LibraryID        string            `json:"library_id"`
	ParentID         string            `json:"parent_id,omitempty"`
	SeriesID         string            `json:"series_id,omitempty"`
	ItemType         string            `json:"item_type"` // movie, series, season, episode, video
	Title            string            `json:"title"`
	OriginalTitle    string            `json:"original_title,omitempty"`
	SortTitle        string            `json:"sort_title,omitempty"`
	Year             string            `json:"year,omitempty"`
	ReleaseDate      string            `json:"release_date,omitempty"`
	SeasonNumber     int               `json:"season_number,omitempty"`
	EpisodeNumber    int               `json:"episode_number,omitempty"`
	TMDBID           string            `json:"tmdb_id,omitempty"`
	IMDBID           string            `json:"imdb_id,omitempty"`
	DoubanID         string            `json:"douban_id,omitempty"`
	Overview         string            `json:"overview,omitempty"`
	Tagline          string            `json:"tagline,omitempty"`
	Rating           float64           `json:"rating,omitempty"`
	Genres           []string          `json:"genres,omitempty"`
	Tags             []string          `json:"tags,omitempty"`
	Cast             []MediaCastMember `json:"cast,omitempty"`
	Status           string            `json:"status,omitempty"`
	PosterPath       string            `json:"poster_path,omitempty"`
	BackdropPath     string            `json:"backdrop_path,omitempty"`
	LogoPath         string            `json:"logo_path,omitempty"`
	StillPath        string            `json:"still_path,omitempty"`
	DirPath          string            `json:"dir_path,omitempty"`
	CollectionTMDBID string            `json:"collection_tmdb_id,omitempty"`
	CollectionName   string            `json:"collection_name,omitempty"`
	AddedAt          time.Time         `json:"added_at"`
	UpdatedAt        time.Time         `json:"updated_at"`

	// Enriched view fields (populated on read)
	LibraryName  string           `json:"library_name,omitempty"`
	SeriesTitle  string           `json:"series_title,omitempty"`
	RuntimeMS    int64            `json:"runtime_ms,omitempty"`
	Resolution   string           `json:"resolution,omitempty"`
	HDRType      string           `json:"hdr_type,omitempty"`
	VersionCount int              `json:"version_count,omitempty"`
	EpisodeCount int              `json:"episode_count,omitempty"`
	SeasonCount  int              `json:"season_count,omitempty"`
	TotalBytes   int64            `json:"total_bytes,omitempty"`
	WatchState   *MediaWatchState `json:"watch_state,omitempty"`
	Files        []MediaFile      `json:"files,omitempty"`
	Subtitles    []MediaSubtitle  `json:"subtitles,omitempty"`
	Markers      []MediaMarker    `json:"markers,omitempty"`
}

type MediaCollection struct {
	ID           string      `json:"id"`
	Name         string      `json:"name"`
	Kind         string      `json:"kind"` // manual, tmdb_set, smart
	TMDBSetID    string      `json:"tmdb_set_id,omitempty"`
	RuleJSON     string      `json:"rule_json,omitempty"`
	PosterPath   string      `json:"poster_path,omitempty"`
	BackdropPath string      `json:"backdrop_path,omitempty"`
	Overview     string      `json:"overview,omitempty"`
	ItemCount    int         `json:"item_count"`
	UpdatedAt    time.Time   `json:"updated_at"`
	Items        []MediaItem `json:"items,omitempty"`
}

type MediaCapabilities struct {
	FFmpegAvailable      bool     `json:"ffmpeg_available"`
	FFprobeAvailable     bool     `json:"ffprobe_available"`
	EnableTranscode      bool     `json:"enable_transcode"`
	CanDeleteMedia       bool     `json:"can_delete_media"`
	FFmpegPath           string   `json:"ffmpeg_path,omitempty"`
	FFprobePath          string   `json:"ffprobe_path,omitempty"`
	HWAccels             []string `json:"hw_accels,omitempty"`
	WebDAVEnabled        bool     `json:"webdav_enabled"`
	WebDAVPath           string   `json:"webdav_path"`
	WebDAVAuthMode       string   `json:"webdav_auth_mode,omitempty"` // credentials, api_key, anonymous, locked
	WebDAVUsername       string   `json:"webdav_username,omitempty"`
	ActiveStreams        int      `json:"active_streams"`
	ActiveTranscodes     int      `json:"active_transcodes"`
	WatchActive          bool     `json:"watch_active"`
	QuickSyncIntervalSec int      `json:"quick_sync_interval_sec,omitempty"`
}

type MediaDeleteOptions struct {
	DeleteFiles bool `json:"delete_files"` // default true via API when omitted
	Force       bool `json:"force"`        // override keep_forever / active stream check if explicitly true
}

type MediaDeleteResult struct {
	Deleted            bool     `json:"deleted"`
	ItemID             string   `json:"item_id,omitempty"`
	FileID             string   `json:"file_id,omitempty"`
	ItemType           string   `json:"item_type,omitempty"`
	Title              string   `json:"title,omitempty"`
	RemovedItemIDs     []string `json:"removed_item_ids"`
	DeletedFiles       []string `json:"deleted_files,omitempty"`
	DeletedSidecars    []string `json:"deleted_sidecars,omitempty"`
	RemovedDirs        []string `json:"removed_dirs,omitempty"`
	DeletedBytes       int64    `json:"deleted_bytes"`
	ReclaimedBytes     int64    `json:"reclaimed_bytes"`
	FilesDeletedOnDisk bool     `json:"files_deleted_on_disk"`
	Warning            string   `json:"warning,omitempty"`
}

type MediaReconcileResult struct {
	CheckedFiles  int   `json:"checked_files"`
	MarkedMissing int   `json:"marked_missing"`
	RestoredFiles int   `json:"restored_files"`
	PrunedFiles   int   `json:"pruned_files"`
	ScanTriggered bool  `json:"scan_triggered"`
	SkippedBusy   bool  `json:"skipped_busy,omitempty"`
	DurationMS    int64 `json:"duration_ms"`
}

type EmbyUserInfo struct {
	ID              string `json:"id"`
	Name            string `json:"name"`
	IsAdministrator bool   `json:"is_administrator"`
}

type EmbyWatchRecord struct {
	EmbyItemID    string     `json:"emby_item_id"`
	ItemType      string     `json:"item_type"` // Movie, Episode, Video, Series
	Name          string     `json:"name"`
	OriginalTitle string     `json:"original_title,omitempty"`
	Year          string     `json:"year,omitempty"`
	Path          string     `json:"path,omitempty"`
	TMDBID        string     `json:"tmdb_id,omitempty"`
	IMDbID        string     `json:"imdb_id,omitempty"`
	SeriesID      string     `json:"series_id,omitempty"`
	SeriesName    string     `json:"series_name,omitempty"`
	SeriesTMDBID  string     `json:"series_tmdb_id,omitempty"`
	SeriesIMDbID  string     `json:"series_imdb_id,omitempty"`
	SeriesYear    string     `json:"series_year,omitempty"`
	SeasonNumber  int        `json:"season_number,omitempty"`
	EpisodeNumber int        `json:"episode_number,omitempty"`
	Watched       bool       `json:"watched"`
	PlayCount     int        `json:"play_count"`
	PositionMS    int64      `json:"position_ms"`
	DurationMS    int64      `json:"duration_ms"`
	Favorited     bool       `json:"favorited"`
	LastPlayedAt  *time.Time `json:"last_played_at,omitempty"`
}

type EmbyUserWatchHistory struct {
	UserID   string            `json:"user_id"`
	UserName string            `json:"user_name,omitempty"`
	Records  []EmbyWatchRecord `json:"records"`
}

type EmbyWatchSyncResult struct {
	EmbyUserID     string `json:"emby_user_id"`
	EmbyUserName   string `json:"emby_user_name,omitempty"`
	ProfileID      string `json:"profile_id"`
	Fetched        int    `json:"fetched"`
	Matched        int    `json:"matched"`
	Updated        int    `json:"updated"`
	WatchedSynced  int    `json:"watched_synced"`
	ResumeSynced   int    `json:"resume_synced"`
	FavoriteSynced int    `json:"favorite_synced"`
	Unmatched      int    `json:"unmatched"`
	Skipped        int    `json:"skipped"`
	DurationMS     int64  `json:"duration_ms"`
}

type MediaScanStatus struct {
	Running          bool       `json:"running"`
	Phase            string     `json:"phase,omitempty"`
	TotalFiles       int        `json:"total_files"`
	ScannedFiles     int        `json:"scanned_files"`
	CurrentPath      string     `json:"current_path,omitempty"`
	AddedItems       int        `json:"added_items"`
	UpdatedItems     int        `json:"updated_items"`
	MissingFiles     int        `json:"missing_files"`
	HydrateTotal     int        `json:"hydrate_total"`
	HydrateDone      int        `json:"hydrate_done"`
	HydrateSucceeded int        `json:"hydrate_succeeded"`
	HydrateFailed    int        `json:"hydrate_failed"`
	CurrentItem      string     `json:"current_item,omitempty"`
	ErrorCount       int        `json:"error_count"`
	LastError        string     `json:"last_error,omitempty"`
	Warnings         []string   `json:"warnings,omitempty"`
	StartedAt        *time.Time `json:"started_at,omitempty"`
	FinishedAt       *time.Time `json:"finished_at,omitempty"`
}

type MediaStats struct {
	MovieCount     int        `json:"movie_count"`
	SeriesCount    int        `json:"series_count"`
	EpisodeCount   int        `json:"episode_count"`
	VideoCount     int        `json:"video_count"`
	FileCount      int        `json:"file_count"`
	TotalBytes     int64      `json:"total_bytes"`
	WatchedCount   int        `json:"watched_count"`
	LockedCount    int        `json:"locked_count"`
	UnmatchedCount int        `json:"unmatched_count"`
	LastScannedAt  *time.Time `json:"last_scanned_at,omitempty"`
}

type MediaHubResponse struct {
	Enabled          bool              `json:"enabled"`
	Profile          MediaProfile      `json:"profile"`
	Stats            MediaStats        `json:"stats"`
	Capabilities     MediaCapabilities `json:"capabilities"`
	ScanStatus       MediaScanStatus   `json:"scan_status"`
	Hero             []MediaItem       `json:"hero"`
	ContinueWatching []MediaItem       `json:"continue_watching"`
	NextUp           []MediaItem       `json:"next_up"`
	RecentlyAdded    []MediaItem       `json:"recently_added"`
	TopRated         []MediaItem       `json:"top_rated"`
	Watchlist        []MediaItem       `json:"watchlist"`
	Collections      []MediaCollection `json:"collections"`
}

type MediaDetailResponse struct {
	Item            MediaItem                 `json:"item"`
	Seasons         []MediaItem               `json:"seasons,omitempty"`
	Episodes        []MediaItem               `json:"episodes,omitempty"`
	NextEpisode     *MediaItem                `json:"next_episode,omitempty"`
	Related         []MediaItem               `json:"related,omitempty"`
	ExternalPlayers []MediaExternalPlayerLink `json:"external_players,omitempty"`
}

type MediaExternalPlayerLink struct {
	ID       string `json:"id"`
	Name     string `json:"name"`
	URL      string `json:"url"`
	CLI      string `json:"cli,omitempty"`
	Platform string `json:"platform,omitempty"`
}

type MediaPlayInfo struct {
	Item              MediaItem                 `json:"item"`
	SelectedFile      MediaFile                 `json:"selected_file"`
	Files             []MediaFile               `json:"files"`
	Subtitles         []MediaSubtitle           `json:"subtitles"`
	Markers           []MediaMarker             `json:"markers,omitempty"`
	WatchState        *MediaWatchState          `json:"watch_state,omitempty"`
	NextEpisode       *MediaItem                `json:"next_episode,omitempty"`
	DirectPlayURL     string                    `json:"direct_play_url"`
	DirectRemuxURL    string                    `json:"direct_remux_url,omitempty"`
	HLSRemuxURL       string                    `json:"hls_remux_url,omitempty"`
	M3UURL            string                    `json:"m3u_url"`
	StreamToken       string                    `json:"stream_token"`
	BrowserDirectHint string                    `json:"browser_direct_hint"` // direct, remux_recommended, external_recommended
	BrowserDirectNote string                    `json:"browser_direct_note,omitempty"`
	CanRemux          bool                      `json:"can_remux"`
	ExternalPlayers   []MediaExternalPlayerLink `json:"external_players"`
	CallbackURL       string                    `json:"callback_url,omitempty"`
	QueueURL          string                    `json:"queue_url,omitempty"`
}

// VelaPlayQueueItem represents a single episode entry in a signed VelaPlay episode queue.
type VelaPlayQueueItem struct {
	ItemID        string `json:"item_id"`
	FileID        string `json:"file_id"`
	SeriesID      string `json:"series_id,omitempty"`
	SeriesTitle   string `json:"series_title,omitempty"`
	Title         string `json:"title"`
	SeasonNumber  int    `json:"season_number,omitempty"`
	EpisodeNumber int    `json:"episode_number,omitempty"`
	DurationMS    int64  `json:"duration_ms,omitempty"`
	PositionSec   int64  `json:"position_sec,omitempty"`
	Watched       bool   `json:"watched,omitempty"`
	DirectPlayURL string `json:"direct_play_url"`
	SubtitleURL   string `json:"subtitle_url,omitempty"`
	CallbackURL   string `json:"callback_url,omitempty"`
	ArtworkURL    string `json:"artwork_url,omitempty"`
}

// VelaPlayQueueResponse is returned by GET /api/velaplay/queue for seamless binge playback in VelaPlay.
type VelaPlayQueueResponse struct {
	SeriesID      string              `json:"series_id"`
	SeriesTitle   string              `json:"series_title,omitempty"`
	CurrentItemID string              `json:"current_item_id"`
	ProfileID     string              `json:"profile_id"`
	Items         []VelaPlayQueueItem `json:"items"`
}

// VelaPlayWatchStatus matches VelaPlay's velaplay-providers::VelaBoxWatchStatus contract.
type VelaPlayWatchStatus struct {
	Tracked           bool    `json:"tracked"`
	DoubanStatus      *string `json:"douban_status,omitempty"`
	DoubanURL         *string `json:"douban_url,omitempty"`
	TotalEpisodes     *int    `json:"total_episodes,omitempty"`
	AvailableEpisodes *int    `json:"available_episodes,omitempty"`
	MissingEpisodes   []int   `json:"missing_episodes"`
	UpdatedAt         *string `json:"updated_at,omitempty"`
	MediaItemID       string  `json:"media_item_id,omitempty"`
	SubscriptionID    int64   `json:"subscription_id,omitempty"`
}

// VelaPlayDownloadRequest matches VelaPlay's velaplay-providers::VelaBoxDownloadRequest contract.
type VelaPlayDownloadRequest struct {
	Title             string `json:"title"`
	MediaType         string `json:"media_type,omitempty"`
	DoubanID          string `json:"douban_id,omitempty"`
	TMDBID            string `json:"tmdb_id,omitempty"`
	Season            *int   `json:"season,omitempty"`
	Episodes          []int  `json:"episodes,omitempty"`
	QualityPreference string `json:"quality_preference,omitempty"`
}

// VelaPlayDownloadResponse matches VelaPlay's velaplay-providers::VelaBoxDownloadResponse contract.
type VelaPlayDownloadResponse struct {
	Accepted       bool   `json:"accepted"`
	TaskID         string `json:"task_id,omitempty"`
	Message        string `json:"message,omitempty"`
	SubscriptionID int64  `json:"subscription_id,omitempty"`
}

// ---------- Disk Space Guard (>96% Auto-Cleanup) ----------

type DiskMountStatus struct {
	MountPoint     string    `json:"mount_point"`
	DeviceID       uint64    `json:"device_id,omitempty"`
	ManagedPaths   []string  `json:"managed_paths,omitempty"`
	TotalBytes     int64     `json:"total_bytes"`
	UsedBytes      int64     `json:"used_bytes"`
	FreeBytes      int64     `json:"free_bytes"`
	UsedPercent    float64   `json:"used_percent"`
	WarnPercent    float64   `json:"warn_percent"`
	TriggerPercent float64   `json:"trigger_percent"`
	TargetPercent  float64   `json:"target_percent"`
	Status         string    `json:"status"` // ok, warn, critical
	CircuitOpen    bool      `json:"circuit_open"`
	CheckedAt      time.Time `json:"checked_at"`
}

type DiskCleanupItem struct {
	Tier             int    `json:"tier"`
	Category         string `json:"category"` // cache, quarantine, brush, duplicate, watched, unwatched
	MountPoint       string `json:"mount_point,omitempty"`
	Path             string `json:"path"`
	Title            string `json:"title,omitempty"`
	SizeBytes        int64  `json:"size_bytes"`
	ReclaimableBytes int64  `json:"reclaimable_bytes"`
	Nlink            uint64 `json:"nlink,omitempty"`
	Action           string `json:"action"` // deleted, would_delete, skipped_hardlink, skipped_protected, skipped_active, error
	Reason           string `json:"reason,omitempty"`
	Deleted          bool   `json:"deleted"`
	Error            string `json:"error,omitempty"`
}

type DiskCleanupReport struct {
	ID               string            `json:"id"`
	Trigger          string            `json:"trigger"` // auto, manual, pre_organize, dry_run
	DryRun           bool              `json:"dry_run"`
	StartedAt        time.Time         `json:"started_at"`
	FinishedAt       time.Time         `json:"finished_at"`
	MountsBefore     []DiskMountStatus `json:"mounts_before"`
	MountsAfter      []DiskMountStatus `json:"mounts_after"`
	TotalFreedBytes  int64             `json:"total_freed_bytes"`
	DeletedCount     int               `json:"deleted_count"`
	WouldDeleteCount int               `json:"would_delete_count,omitempty"`
	SkippedCount     int               `json:"skipped_count"`
	ErrorCount       int               `json:"error_count"`
	CircuitTriggered bool              `json:"circuit_triggered"`
	Summary          string            `json:"summary"`
	Items            []DiskCleanupItem `json:"items,omitempty"`
}

type StorageGuardStatus struct {
	Enabled           bool               `json:"enabled"`
	DryRun            bool               `json:"dry_run"`
	Running           bool               `json:"running"`
	TriggerPercent    float64            `json:"trigger_percent"`
	TargetPercent     float64            `json:"target_percent"`
	WarnPercent       float64            `json:"warn_percent"`
	AnyCircuitOpen    bool               `json:"any_circuit_open"`
	Mounts            []DiskMountStatus  `json:"mounts"`
	LastReport        *DiskCleanupReport `json:"last_report,omitempty"`
	TotalFreedAllTime int64              `json:"total_freed_all_time"`
}

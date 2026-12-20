package server

import (
	"context"
	"io"
	"net/http"
	"time"

	"velabox/internal/applog"
	"velabox/internal/config"
	"velabox/internal/embyaudit"
	"velabox/internal/model"
	"velabox/internal/organizer"
	"velabox/internal/store"
	"velabox/internal/subscribe"
	"velabox/internal/updater"
)

// MTeamService defines M-Team PT site operations exposed to the HTTP API.
type MTeamService interface {
	TestConnection(ctx context.Context) (bool, string, error)
	Search(ctx context.Context, keyword string, categories []string, page int) ([]model.MTeamTorrent, int, error)
	FetchLargePacks(ctx context.Context, minGB float64, categories []string) ([]model.MTeamTorrent, error)
	BuildLargePackRSSXML(torrents []model.MTeamTorrent) ([]byte, error)
	GenDownloadURL(ctx context.Context, torrentIDOrURL string) (string, error)
	DownloadTorrentBytes(ctx context.Context, downloadURL string) ([]byte, error)
}

// BrushService defines M-Team automated brushing & cleanup operations.
type BrushService interface {
	ListTasks() ([]model.BrushTask, error)
	GetTask(id int64) (*model.BrushTask, error)
	SaveTask(task *model.BrushTask) (int64, error)
	DeleteTask(id int64) error
	RunTask(ctx context.Context, taskID int64) (any, error)
	CheckAndClean(ctx context.Context) (any, error)
	ListTorrents(taskID int64) ([]model.BrushTorrent, error)
	ListTorrentsDetailed(ctx context.Context, taskID int64, status string, limit int) ([]model.BrushTorrent, error)
	GetStats(ctx context.Context) (*model.BrushStats, error)
}

// DownloadService defines qBittorrent download management & auto-remove operations.
type DownloadService interface {
	GetStatus(ctx context.Context) (any, error)
	ListTorrents(ctx context.Context) ([]model.QBTorrent, error)
	ListSyncedTasks(limit int) ([]model.DownloadTask, error)
	SyncTorrents(ctx context.Context) (any, error)
	SyncCategories(ctx context.Context) (int, error)
	SubmitURL(ctx context.Context, url, title string, mediaType model.MediaType, isBrush bool) (*model.DownloadTask, error)
	SubmitTorrentBytes(ctx context.Context, filename string, data []byte, title string, mediaType model.MediaType, isBrush bool) (*model.DownloadTask, error)
	Control(ctx context.Context, hash, action string, deleteFiles, force bool) error
	RunAutoRemove(ctx context.Context) (any, error)
}

// SubscribeService defines Douban sync & media subscription search operations.
type SubscribeService interface {
	SyncDouban(ctx context.Context) (any, error)
	SearchDouban(ctx context.Context, keyword string) ([]model.DoubanItem, error)
	List(state string) ([]model.Subscription, error)
	Get(id int64) (*model.Subscription, error)
	Save(sub *model.Subscription) (int64, error)
	Delete(id int64) error
	SearchOne(ctx context.Context, subID int64) (any, error)
	SearchAll(ctx context.Context) (any, error)
	ListUnavailable() (any, error)
	ListHistory(status, mediaType string, limit int) ([]model.SubscriptionDownload, error)
	DeleteHistory(id int64) error
	ResubscribeFromHistory(id int64) (*model.Subscription, error)
}

// EmbyService defines Emby media server sync & refresh operations.
type EmbyService interface {
	TestConnection(ctx context.Context) (string, error)
	GetCounts(ctx context.Context) (*model.EmbyCounts, error)
	GetLibraries(ctx context.Context) ([]model.EmbyLibrary, error)
	ListItems(itemType string, limit int) ([]model.EmbyItem, error)
	SyncLibrary(ctx context.Context) ([]model.EmbyItem, error)
	RefreshLibrary(ctx context.Context) error
}

// OrganizerService defines AI media analysis & file organization operations.
type OrganizerService interface {
	AnalyzePreview(ctx context.Context, filename, parentDir string) (model.AIAnalysisResult, string, error)
	SyncCompletedDownloads(ctx context.Context, dryRun bool) (*model.OrganizeRunSummary, error)
	SyncDirectories(ctx context.Context, syncDirID string, dryRun bool) (*model.OrganizeRunSummary, error)
	RunAIOrganize(ctx context.Context, targetDir string, dryRun bool) (*model.OrganizeRunSummary, error)
	ListRecords(limit int) ([]model.OrganizeRecord, error)
}

// EmbyAuditService defines AI Emby library analysis, M-Team supplement, and education organization operations.
type EmbyAuditService interface {
	GetLatestReport() (*model.EmbyAuditReport, error)
	GetStatus() embyaudit.AuditRunStatus
	StartAnalyzeAsync(opts embyaudit.AnalyzeOptions) (embyaudit.AuditRunStatus, error)
	AnalyzeLibrary(ctx context.Context, opts embyaudit.AnalyzeOptions) (*model.EmbyAuditReport, error)
	SearchMTeamForMissing(ctx context.Context, req embyaudit.MTeamCheckRequest) (*embyaudit.MTeamCheckResult, error)
	SupplementSeries(ctx context.Context, req embyaudit.SupplementRequest) (*embyaudit.SupplementResult, error)
	SupplementBatch(ctx context.Context, reqs []embyaudit.SupplementRequest) ([]embyaudit.SupplementResult, error)
	ApplyEducationTags(ctx context.Context, req embyaudit.ApplyEducationTagsRequest) (*embyaudit.ApplyEducationTagsResult, error)
	OrganizeEducationResources(ctx context.Context, req embyaudit.OrganizeEducationRequest) (*embyaudit.OrganizeEducationResult, error)
}

// Optional pagination extension interfaces implemented by production adapters
// to execute SQL-level LIMIT/OFFSET + COUNT queries while keeping base mocks lightweight.

type MTeamSearchWithSizeService interface {
	SearchWithSize(ctx context.Context, keyword string, categories []string, page, pageSize int) ([]model.MTeamTorrent, int, error)
}

// MTeamCustomTester is an optional MTeamService extension allowing connection testing
// with unsaved domain, API key, and proxy overrides before persisting configuration.
type MTeamCustomTester interface {
	TestWithOverride(ctx context.Context, domain, apiKey, proxy string) (bool, string, error)
}

type BrushPagedService interface {
	ListTorrentsDetailedPaged(ctx context.Context, taskID int64, status string, limit, offset int) ([]model.BrushTorrent, int, error)
}

type DownloadPagedService interface {
	ListSyncedTasksPaged(limit, offset int, keyword, organizedFilter string) ([]model.DownloadTask, int, error)
}

type SubscribePagedService interface {
	ListPaged(state, searchStatus, keyword string, limit, offset int) ([]model.Subscription, int, model.SubscriptionStats, error)
	ListHistoryPaged(status, mediaType string, limit, offset int) ([]model.SubscriptionDownload, int, model.SubscriptionHistoryStats, error)
}

type SubscribeInteractiveService interface {
	PreviewSearch(ctx context.Context, subID int64, opts subscribe.PreviewSearchOptions) (*model.SubSearchPreviewResult, error)
	DownloadSelected(ctx context.Context, subID int64, torrents []model.MTeamTorrent) (*model.SubDownloadSelectionResult, error)
}

// SubscribeInteractiveSeasonService is an optional SubscribeService extension supporting
// season-scoped downloads of user-selected M-Team torrents.
type SubscribeInteractiveSeasonService interface {
	DownloadSelectedForSeason(ctx context.Context, subID int64, torrents []model.MTeamTorrent, seasonOverride int) (*model.SubDownloadSelectionResult, error)
}

type SubscribeDetailService interface {
	GetDetail(ctx context.Context, subID int64) (*model.SubDetailResponse, error)
}

type PosterResolverService interface {
	ResolveSubscriptionPoster(ctx context.Context, subID int64) (data []byte, contentType string, etag string, err error)
	ProxyAllowedPoster(ctx context.Context, rawURL string) (data []byte, contentType string, etag string, err error)
}

type EmbyPagedService interface {
	ListItemsPaged(itemType, keyword string, limit, offset int) ([]model.EmbyItem, int, error)
}

type OrganizerPagedService interface {
	ListRecordsPaged(status, keyword string, limit, offset int) ([]model.OrganizeRecord, int, error)
}

type OrganizerRetryControlService interface {
	RetryFailed(ctx context.Context, req organizer.RetryRequest) (*organizer.RetryResult, error)
	IgnoreFailed(ctx context.Context, req organizer.IgnoreRequest) error
}

// DashboardDownloadStats holds aggregated download task counters for the dashboard.
type DashboardDownloadStats struct {
	SyncedTasks     int
	OrganizedTasks  int
	PendingOrganize int
}

// DashboardBrushStats holds aggregated brush task and active torrent counters for the dashboard.
type DashboardBrushStats struct {
	TaskCount      int
	ActiveTasks    int
	ActiveTorrents int
	UploadBytes    int64
	DownloadBytes  int64
	DownloadCount  int64
	RemoveCount    int64
}

// DashboardOrganizeStats holds aggregated recent organize record counters for the dashboard.
type DashboardOrganizeStats struct {
	RecentTotal   int
	RecentSuccess int
	RecentFailed  int
	RecentAIUsed  int
}

// Optional fast dashboard summary, category pushdown, and raw report interfaces implemented by
// production adapters to avoid full-table scans and redundant JSON round-trips.

type DownloadDashboardService interface {
	GetDashboardStats() (DashboardDownloadStats, error)
}

type DownloadDashboardTransferService interface {
	GetTransferSummary(ctx context.Context) (any, error)
}

type DownloadCategoryTorrentsService interface {
	ListTorrentsByCategory(ctx context.Context, category string) ([]model.QBTorrent, error)
}

type BrushDashboardService interface {
	GetDashboardStats() (DashboardBrushStats, error)
}

type SubscribeDashboardService interface {
	GetDashboardStats() (model.SubscriptionStats, error)
}

type OrganizerDashboardService interface {
	GetRecentDashboardStats(limit int) (DashboardOrganizeStats, error)
}

// OrganizerActivityService reports currently running organize operations.
type OrganizerActivityService interface {
	ActiveRuns() int
}

type EmbyAuditETagService interface {
	GetLatestReportETag() (string, error)
}

type EmbyAuditRawReportService interface {
	GetLatestReportRaw() (string, []byte, error)
}

type EmbyAuditUnrecognizedService interface {
	OrganizeUnrecognizedItems(ctx context.Context, req embyaudit.OrganizeUnrecognizedRequest) (*embyaudit.OrganizeUnrecognizedResult, error)
}

type AISubscriptionAuditService interface {
	GetLatestSubscriptionAudit() (*model.AISubscriptionAuditReport, error)
	AuditSubscriptions(ctx context.Context, req embyaudit.SubscriptionAuditRequest) (*model.AISubscriptionAuditReport, error)
}

// UpdaterService defines self-update status, checking, applying, and version skipping operations.
type UpdaterService interface {
	Status() updater.Snapshot
	HasUpdateAvailable() bool
	Check(ctx context.Context) (updater.Snapshot, error)
	ApplyUpdate(ctx context.Context, restart bool) (updater.Snapshot, error)
	SkipVersion(version string) (updater.Snapshot, error)
}

// UpdaterAsyncService is an optional extension allowing background update apply execution.
type UpdaterAsyncService interface {
	StartApplyAsync(restart bool) (updater.Snapshot, error)
}

// UpdaterCancelService is an optional extension allowing cancellation of an active update download.
type UpdaterCancelService interface {
	CancelApply() (updater.Snapshot, bool)
}

// MediaService defines built-in VelaCinema media server operations exposed to the HTTP API.
type MediaService interface {
	GetHub(ctx context.Context, profileID string) (*model.MediaHubResponse, error)
	Capabilities() model.MediaCapabilities
	ListLibraries() ([]model.MediaLibrary, error)
	QueryItems(q store.MediaItemQuery) ([]model.MediaItem, int, error)
	GetDetail(ctx context.Context, itemID, profileID, baseURL string) (*model.MediaDetailResponse, error)
	BuildPlayInfo(ctx context.Context, itemID, fileID, profileID, baseURL string) (*model.MediaPlayInfo, error)
	SetWatchFlags(profileID, itemID string, watched, favorited, inWatchlist, keepForever *bool) (*model.MediaWatchState, error)
	SaveMarker(itemID, kind string, startMS, endMS int64, applyToSeries bool) ([]model.MediaMarker, error)
	HydrateItem(ctx context.Context, itemID string) (*model.MediaItem, error)
	RecordProgress(profileID, itemID, fileID string, positionMS, durationMS int64, event string) (*model.MediaWatchState, error)
	ScanAll(ctx context.Context, hydrate bool) (model.MediaScanStatus, error)
	StartScanAsync(hydrate bool) (model.MediaScanStatus, error)
	GetScanStatus() model.MediaScanStatus
	ListProfiles() ([]model.MediaProfile, error)
	SaveProfile(p *model.MediaProfile) error
	DeleteProfile(id string) error
	ListCollections(profileID string) ([]model.MediaCollection, error)
	GetCollection(id, profileID string) (*model.MediaCollection, error)
	SaveCollection(c *model.MediaCollection, itemIDs []string) (*model.MediaCollection, error)
	DeleteCollection(id string) error
	GetStats(profileID string) (model.MediaStats, error)
	VerifyStreamToken(token, fileID string) (string, bool)
	VerifyScopeToken(token, scope, id string) bool
	ServeDirectStream(w http.ResponseWriter, r *http.Request, fileID string)
	ServeHLSPlaylist(w http.ResponseWriter, r *http.Request, fileID string, audioIndex int, token string)
	ServeHLSSegment(w http.ResponseWriter, r *http.Request, sessionID, filename string)
	ServeSubtitleVTT(w http.ResponseWriter, r *http.Request, subID string, offsetMS int64)
	ServeSubtitleRaw(w http.ResponseWriter, r *http.Request, subID string)
	ServeArtwork(w http.ResponseWriter, r *http.Request, itemID, kind, size string)
	ServeM3UPlaylist(w http.ResponseWriter, r *http.Request, itemID, fileID, baseURL, profileID string)
}

// MediaCapabilitiesRefresher is an optional MediaService extension that forces
// re-probing FFmpeg, FFprobe, and hardware acceleration devices on demand.
type MediaCapabilitiesRefresher interface {
	RefreshCapabilities() model.MediaCapabilities
}

// MediaSubtitleStreamTokenVerifier is an optional MediaService extension allowing subtitle
// endpoints to accept a file-bound stream token issued for the subtitle's owning media file.
type MediaSubtitleStreamTokenVerifier interface {
	VerifySubtitleStreamToken(token, subID string) bool
}

// MediaSecurityService is an optional MediaService extension providing ownership verification,
// live fMP4 remux streaming, force-rescan options, non-destructive collection updates, and token signing.
type MediaSecurityService interface {
	SessionBelongsToFile(sessionID, fileID string) bool
	FileBelongsToItem(fileID, itemID string) bool
	ServeRemuxStream(w http.ResponseWriter, r *http.Request, fileID string, audioIndex int, startSec float64)
	ScanAllWithOptions(ctx context.Context, hydrate, force bool) (model.MediaScanStatus, error)
	StartScanAsyncWithOptions(hydrate, force bool) (model.MediaScanStatus, error)
	AddItemToCollection(collectionID, itemID string) error
	SignScopeToken(scope, id string) string
}

// MediaVelaPlayQueueService is an optional MediaService extension that builds signed episode
// playback queues for VelaPlay deep-link handoff.
type MediaVelaPlayQueueService interface {
	BuildVelaPlayQueue(ctx context.Context, itemID, profileID, baseURL string) (*model.VelaPlayQueueResponse, error)
}

// MediaReconcileService is an optional MediaService extension that performs lightweight
// local-disk existence reconciliation and triggers incremental scans on directory changes.
type MediaReconcileService interface {
	ReconcileDisk(ctx context.Context, triggerScanOnNew bool) (model.MediaReconcileResult, error)
}

// MediaEmbyWatchSyncService is an optional MediaService extension that lists Emby users and
// non-destructively imports Emby watch history (played, in-progress, favorites) into VelaCinema.
type MediaEmbyWatchSyncService interface {
	ListEmbyUsers(ctx context.Context) ([]model.EmbyUserInfo, error)
	SyncEmbyWatchHistory(ctx context.Context, embyUserID, profileID string) (*model.EmbyWatchSyncResult, error)
}

// MediaDeleteService is an optional MediaService extension providing production-safe
// media item and single-version file deletion.
type MediaDeleteService interface {
	DeleteItem(ctx context.Context, itemID string, opts model.MediaDeleteOptions) (*model.MediaDeleteResult, error)
	DeleteFile(ctx context.Context, fileID string, opts model.MediaDeleteOptions) (*model.MediaDeleteResult, error)
}

// StorageGuardService defines the 96% Disk Space Guard operations exposed to the HTTP API.
type StorageGuardService interface {
	Status(ctx context.Context) model.StorageGuardStatus
	RunCleanup(ctx context.Context, trigger string, dryRun bool, forceRun bool) (*model.DiskCleanupReport, error)
	ListLogs(limit int) ([]model.DiskCleanupReport, error)
}

// TMDBTester verifies TMDB v3 connectivity with optional unsaved domain, image domain, API key, and proxy overrides.
type TMDBTester interface {
	TestConnection(ctx context.Context, domain, imageDomain, apiKey, proxy string) (bool, string, error)
}

// FanartTester verifies Fanart.tv v3 connectivity with optional unsaved base URL, API key, and proxy overrides.
type FanartTester interface {
	TestConnection(ctx context.Context, baseURL, apiKey, proxy string) (bool, string, error)
}

// LogService defines unified application log querying, retention stats, export, and clearing.
type LogService interface {
	Query(opts applog.QueryOptions) applog.QueryResult
	Stats() applog.Stats
	Clear() error
	ExportText(w io.Writer, opts applog.QueryOptions) error
}

// Dependencies wires all optional module services into the HTTP server.
// Any nil service is handled gracefully by returning HTTP 503 on its routes.
type Dependencies struct {
	MTeam             MTeamService
	Brush             BrushService
	Download          DownloadService
	Subscribe         SubscribeService
	Emby              EmbyService
	EmbyAudit         EmbyAuditService
	Organizer         OrganizerService
	Updater           UpdaterService
	Media             MediaService
	WebDAV            http.Handler
	StorageGuard      StorageGuardService
	Logs              LogService
	TMDBTester        TMDBTester
	FanartTester      FanartTester
	Version           string
	DashboardCacheTTL time.Duration
	OnConfigUpdate    func(cfg config.Config)
}

package embyaudit

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"log"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"velabox/internal/ai"
	"velabox/internal/config"
	"velabox/internal/model"
	"velabox/internal/organizer"
	"velabox/internal/store"
	"velabox/internal/subscribe"
)

// EmbyProvider abstracts Emby read/tag/refresh operations needed by the audit service.
type EmbyProvider interface {
	SyncLibrary(ctx context.Context, st *store.Store) ([]model.EmbyItem, error)
	FetchLibraryExtraVideos(ctx context.Context) ([]model.EmbyItem, error)
	AddItemTags(ctx context.Context, itemID string, newTags []string) ([]string, error)
	RefreshLibrary(ctx context.Context) error
}

// MTeamProvider abstracts M-Team torrent search and torrent download operations.
type MTeamProvider interface {
	Search(ctx context.Context, keyword string, categories []string) ([]model.MTeamTorrent, error)
	GenDownloadURL(ctx context.Context, torrentIDOrURL string) (string, error)
	DownloadTorrentBytes(ctx context.Context, downloadURL string) ([]byte, error)
}

// SubscribeProvider abstracts subscription creation and search execution.
type SubscribeProvider interface {
	List(state string) ([]model.Subscription, error)
	AddOrUpdate(sub *model.Subscription) (int64, error)
	SearchSubscription(ctx context.Context, subID int64) (*subscribe.SubSearchResult, error)
}

// DirectDownloadRequest describes a direct M-Team torrent submission to qBittorrent.
type DirectDownloadRequest struct {
	Filename    string
	TorrentData []byte
	DownloadURL string
	MediaType   model.MediaType
	Title       string
	Year        string
	TMDBID      string
	Season      int
	Episodes    string
}

// DirectDownloader submits a fetched torrent directly to the download client.
type DirectDownloader interface {
	SubmitDirect(ctx context.Context, req DirectDownloadRequest) (*model.DownloadTask, error)
}

// AIAuditor abstracts TMDB TV lookup and LLM batch classification / briefing.
type AIAuditor interface {
	LookupTVDetails(ctx context.Context, title, origTitle, year, tmdbID string, forceRefresh bool) (*ai.TMDBTVDetails, bool, error)
	AuditClassifyItems(ctx context.Context, items []ai.LibraryAuditInput, forceRefresh bool) (map[string]ai.LibraryAuditClassification, int, error)
	GenerateAuditBriefing(ctx context.Context, summary model.EmbyAuditSummary, missing []model.EmbyMissingSeries, eduGroups []model.EmbyEducationGroup) (string, string, []string, bool, error)
}

// AnalyzeOptions controls an Emby library AI audit run.
type AnalyzeOptions struct {
	SyncEmby       bool `json:"sync_emby"`
	CheckMTeam     bool `json:"check_mteam"`
	MaxMTeamChecks int  `json:"max_mteam_checks"`
	UseAI          bool `json:"use_ai"`
	ForceRefresh   bool `json:"force_refresh"`
}

// MTeamCheckRequest queries M-Team for a specific missing series/season.
type MTeamCheckRequest struct {
	EmbyItemID      string          `json:"emby_item_id"`
	Title           string          `json:"title"`
	OriginalTitle   string          `json:"original_title"`
	Year            string          `json:"year"`
	MediaType       model.MediaType `json:"media_type"`
	IMDbID          string          `json:"imdb_id"`
	SearchKeyword   string          `json:"search_keyword"`
	Season          int             `json:"season"`
	MissingEpisodes []int           `json:"missing_episodes"`
}

// MTeamCheckResult returns matched M-Team candidates for a missing series/season.
type MTeamCheckResult struct {
	EmbyItemID string                     `json:"emby_item_id"`
	Title      string                     `json:"title"`
	Season     int                        `json:"season"`
	Available  bool                       `json:"available"`
	Message    string                     `json:"message"`
	Candidates []model.EmbyMTeamCandidate `json:"candidates"`
}

// SupplementRequest confirms whether and how to supplement a missing series via M-Team.
type SupplementRequest struct {
	EmbyItemID      string          `json:"emby_item_id"`
	Title           string          `json:"title"`
	OriginalTitle   string          `json:"original_title"`
	Year            string          `json:"year"`
	MediaType       model.MediaType `json:"media_type"`
	TMDBID          string          `json:"tmdb_id"`
	IMDbID          string          `json:"imdb_id"`
	Season          int             `json:"season"`
	TotalEpisodes   int             `json:"total_episodes"`
	MissingEpisodes []int           `json:"missing_episodes"`
	SearchKeyword   string          `json:"search_keyword"`
	Mode            string          `json:"mode"`       // subscribe_and_search (default), subscribe_only, download_torrent, ignore
	TorrentID       string          `json:"torrent_id"` // required when mode=download_torrent
	TorrentTitle    string          `json:"torrent_title"`
	TorrentSize     int64           `json:"torrent_size"`
	PreferFree      *bool           `json:"prefer_free"`
}

// SupplementResult summarizes a single user-confirmed supplement action.
type SupplementResult struct {
	EmbyItemID     string                     `json:"emby_item_id"`
	Title          string                     `json:"title"`
	Season         int                        `json:"season"`
	Mode           string                     `json:"mode"`
	Status         string                     `json:"status"` // subscribed, downloaded, completed, no_match, ignored, error
	SubscriptionID int64                      `json:"subscription_id,omitempty"`
	Downloaded     int                        `json:"downloaded,omitempty"`
	TaskHash       string                     `json:"task_hash,omitempty"`
	SearchResult   *subscribe.SubSearchResult `json:"search_result,omitempty"`
	Message        string                     `json:"message"`
}

// ApplyEducationTagsRequest specifies which educational Emby items should receive suggested tags.
type ApplyEducationTagsRequest struct {
	ItemIDs      []string `json:"item_ids"`
	GroupKeys    []string `json:"group_keys"`
	UntaggedOnly bool     `json:"untagged_only"`
	CustomTags   []string `json:"custom_tags"`
	DryRun       bool     `json:"dry_run"`
}

// EducationTagOutcome records the tag application result for a single Emby item.
type EducationTagOutcome struct {
	EmbyItemID string   `json:"emby_item_id"`
	Title      string   `json:"title"`
	Tags       []string `json:"tags"`
	Status     string   `json:"status"` // applied, dry_run, skipped, failed
	Message    string   `json:"message,omitempty"`
}

// ApplyEducationTagsResult summarizes a batch Emby education tag writeback run.
type ApplyEducationTagsResult struct {
	DryRun  bool                  `json:"dry_run"`
	Total   int                   `json:"total"`
	Applied int                   `json:"applied"`
	Skipped int                   `json:"skipped"`
	Failed  int                   `json:"failed"`
	Items   []EducationTagOutcome `json:"items"`
}

// OrganizeEducationRequest configures title-based physical folder organization for educational resources.
type OrganizeEducationRequest struct {
	GroupKeys []string `json:"group_keys"`
	ItemIDs   []string `json:"item_ids"`
	TargetDir string   `json:"target_dir"` // optional override; defaults to organizer.education_path
	DryRun    bool     `json:"dry_run"`
}

// EducationOrganizeItem records a single file planned/transferred during education organization.
type EducationOrganizeItem struct {
	EmbyItemID  string `json:"emby_item_id"`
	GroupTitle  string `json:"group_title"`
	Subject     string `json:"subject"`
	SourcePath  string `json:"source_path"`
	TargetPath  string `json:"target_path"`
	Mode        string `json:"mode"`
	Status      string `json:"status"` // success, dry_run, skipped, failed
	Message     string `json:"message,omitempty"`
}

// OrganizeEducationResult summarizes a title-based educational directory organization run.
type OrganizeEducationResult struct {
	RunID         string                  `json:"run_id"`
	DryRun        bool                    `json:"dry_run"`
	EducationRoot string                  `json:"education_root"`
	BackupPath    string                  `json:"backup_path,omitempty"`
	Scanned       int                     `json:"scanned"`
	Organized     int                     `json:"organized"`
	Skipped       int                     `json:"skipped"`
	Failed        int                     `json:"failed"`
	EmbyRefreshed bool                    `json:"emby_refreshed"`
	Items         []EducationOrganizeItem `json:"items"`
}

// AuditRunStatus describes live progress of an Emby library AI audit run.
type AuditRunStatus struct {
	Running         bool      `json:"running"`
	Phase           string    `json:"phase,omitempty"`
	ProgressCurrent int       `json:"progress_current,omitempty"`
	ProgressTotal   int       `json:"progress_total,omitempty"`
	StartedAt       time.Time `json:"started_at,omitempty"`
	FinishedAt      time.Time `json:"finished_at,omitempty"`
	LastError       string    `json:"last_error,omitempty"`
	LatestReportID  string    `json:"latest_report_id,omitempty"`
}

// MediaIndexer notifies the built-in VelaCinema media server immediately when an audit action organizes a file.
type MediaIndexer = organizer.MediaIndexer

// Service orchestrates AI Emby library analysis, missing-episode detection, M-Team supplement,
// and title-based educational resource organization.
type Service struct {
	cfgMgr  *config.Manager
	store   *store.Store
	emby    EmbyProvider
	mteam   MTeamProvider
	sub     SubscribeProvider
	dl      DirectDownloader
	auditor AIAuditor

	hooksMu      sync.RWMutex
	mediaIndexer organizer.MediaIndexer

	auditMu  sync.Mutex
	orgMu    sync.Mutex
	reportMu sync.Mutex
	statusMu sync.RWMutex
	status   AuditRunStatus

	subAuditMu     sync.RWMutex
	latestSubAudit *model.AISubscriptionAuditReport
}

// NewService constructs an Emby library audit & organization service.
func NewService(
	cfgMgr *config.Manager,
	st *store.Store,
	emby EmbyProvider,
	mteam MTeamProvider,
	sub SubscribeProvider,
	dl DirectDownloader,
	auditor AIAuditor,
) *Service {
	return &Service{
		cfgMgr:  cfgMgr,
		store:   st,
		emby:    emby,
		mteam:   mteam,
		sub:     sub,
		dl:      dl,
		auditor: auditor,
	}
}

// SetMediaIndexer registers an optional VelaCinema media indexer invoked immediately after
// successfully organizing education or unrecognized library files.
func (s *Service) SetMediaIndexer(idx organizer.MediaIndexer) {
	if s == nil {
		return
	}
	s.hooksMu.Lock()
	s.mediaIndexer = idx
	s.hooksMu.Unlock()
}

func (s *Service) getMediaIndexer() organizer.MediaIndexer {
	if s == nil {
		return nil
	}
	s.hooksMu.RLock()
	idx := s.mediaIndexer
	s.hooksMu.RUnlock()
	return idx
}

func (s *Service) notifyMediaIndexed(ctx context.Context, rec model.OrganizeRecord, analysis model.AIAnalysisResult) {
	idx := s.getMediaIndexer()
	if idx == nil {
		return
	}
	if err := idx.IndexOrganizedFile(ctx, rec, analysis); err != nil {
		log.Printf("[EmbyAudit] warn: media index hook failed for %s: %v", rec.TargetPath, err)
	}
}

const (
	defaultMaxMTeamChecks     = 15
	hardMaxMTeamChecks        = 25
	mteamCheckWorkers         = 3
	applyEducationTagWorkers  = 6
	eduOrganizeRecordBatchCap = 100
)

func (s *Service) getConfig() *config.Config {
	if s.cfgMgr != nil {
		return s.cfgMgr.ReadOnly()
	}
	return config.Default()
}

// GetLatestReport returns the most recent persisted Emby audit report (or nil if none exists).
func (s *Service) GetLatestReport() (*model.EmbyAuditReport, error) {
	if s.store == nil {
		return nil, errors.New("embyaudit: store is nil")
	}
	return s.store.GetLatestEmbyAuditReport()
}

// GetLatestReportETag returns the content-sensitive ETag of the newest persisted audit report
// without reading or unmarshaling report_json.
func (s *Service) GetLatestReportETag() (string, error) {
	if s.store == nil {
		return "", errors.New("embyaudit: store is nil")
	}
	return s.store.GetLatestEmbyAuditReportETag()
}

// GetLatestReportRaw returns the newest persisted audit report content ETag (or legacy ID)
// and raw JSON bytes without unmarshaling.
func (s *Service) GetLatestReportRaw() (string, []byte, error) {
	if s.store == nil {
		return "", nil, errors.New("embyaudit: store is nil")
	}
	return s.store.GetLatestEmbyAuditReportRaw()
}

// patchLatestReport reloads the newest persisted audit report under reportMu, applies mutate,
// and saves it back only when mutate returns true. Callers MUST NOT hold reportMu across I/O.
func (s *Service) patchLatestReport(mutate func(rep *model.EmbyAuditReport) bool) {
	if s.store == nil || mutate == nil {
		return
	}
	s.reportMu.Lock()
	defer s.reportMu.Unlock()

	rep, err := s.store.GetLatestEmbyAuditReport()
	if err != nil || rep == nil {
		return
	}
	if !mutate(rep) {
		return
	}
	_ = s.store.SaveEmbyAuditReport(rep)
}

// GetStatus returns the live execution status of any running or most recent audit job.
func (s *Service) GetStatus() AuditRunStatus {
	s.statusMu.RLock()
	st := s.status
	s.statusMu.RUnlock()
	if st.LatestReportID == "" && s.store != nil {
		if id, err := s.store.GetLatestEmbyAuditReportID(); err == nil && id != "" {
			st.LatestReportID = id
			s.statusMu.Lock()
			if s.status.LatestReportID == "" {
				s.status.LatestReportID = id
			} else {
				st.LatestReportID = s.status.LatestReportID
			}
			s.statusMu.Unlock()
		}
	}
	return st
}

func (s *Service) setStatusPhase(phase string, cur, total int) {
	s.statusMu.Lock()
	s.status.Phase = phase
	s.status.ProgressCurrent = cur
	s.status.ProgressTotal = total
	s.statusMu.Unlock()
}

// StartAnalyzeAsync starts AnalyzeLibrary in a detached background goroutine with a generous timeout
// so HTTP clients never hit WriteTimeout on large libraries or slower reasoning models.
func (s *Service) StartAnalyzeAsync(opts AnalyzeOptions) (AuditRunStatus, error) {
	if s.store == nil {
		return AuditRunStatus{}, errors.New("embyaudit: store is nil")
	}
	if !s.auditMu.TryLock() {
		return s.GetStatus(), errors.New("embyaudit: library analysis is already running")
	}
	now := time.Now()
	s.statusMu.Lock()
	prevLatestID := s.status.LatestReportID
	s.status = AuditRunStatus{
		Running:        true,
		Phase:          "正在初始化媒体库 AI 体检任务…",
		StartedAt:      now,
		LatestReportID: prevLatestID,
	}
	stSnapshot := s.status
	s.statusMu.Unlock()

	go func() {
		defer s.auditMu.Unlock()
		bgCtx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
		defer cancel()
		rep, err := s.analyzeLibraryLocked(bgCtx, opts)
		s.statusMu.Lock()
		s.status.Running = false
		s.status.FinishedAt = time.Now()
		if err != nil {
			s.status.LastError = err.Error()
			s.status.Phase = "分析失败"
		} else {
			s.status.LastError = ""
			s.status.Phase = "分析完成"
			if rep != nil {
				s.status.LatestReportID = rep.ID
			}
		}
		s.statusMu.Unlock()
	}()

	return stSnapshot, nil
}

// AnalyzeLibrary audits the Emby library using TMDB + AI + local rules to detect missing episodes/seasons,
// check M-Team availability (optional), and separate & group educational resources by title.
func (s *Service) AnalyzeLibrary(ctx context.Context, opts AnalyzeOptions) (*model.EmbyAuditReport, error) {
	if s.store == nil {
		return nil, errors.New("embyaudit: store is nil")
	}
	if !s.auditMu.TryLock() {
		return nil, errors.New("embyaudit: library analysis is already running")
	}
	defer s.auditMu.Unlock()

	s.statusMu.Lock()
	prevLatestID := s.status.LatestReportID
	s.status = AuditRunStatus{
		Running:        true,
		Phase:          "正在初始化媒体库 AI 体检任务…",
		StartedAt:      time.Now(),
		LatestReportID: prevLatestID,
	}
	s.statusMu.Unlock()

	rep, err := s.analyzeLibraryLocked(ctx, opts)

	s.statusMu.Lock()
	s.status.Running = false
	s.status.FinishedAt = time.Now()
	if err != nil {
		s.status.LastError = err.Error()
		s.status.Phase = "分析失败"
	} else {
		s.status.LastError = ""
		s.status.Phase = "分析完成"
		if rep != nil {
			s.status.LatestReportID = rep.ID
		}
	}
	s.statusMu.Unlock()
	return rep, err
}

func (s *Service) analyzeLibraryLocked(ctx context.Context, opts AnalyzeOptions) (*model.EmbyAuditReport, error) {
	cfg := s.getConfig()
	report := &model.EmbyAuditReport{
		ID:                newAuditRunID(),
		StartedAt:         time.Now(),
		UnrecognizedItems: []model.EmbyUnrecognizedItem{},
		MissingSeries:     []model.EmbyMissingSeries{},
		EducationGroups:   []model.EmbyEducationGroup{},
	}

	// 1. Load Emby Movies/Series + optional extra Video items (common for untagged educational courses).
	s.setStatusPhase("正在同步媒体库索引…", 0, 0)
	items, synced, extraWarnings, err := s.loadEmbyItems(ctx, cfg, opts.SyncEmby)
	if err != nil {
		return nil, err
	}
	report.SyncedFromEmby = synced
	report.Warnings = append(report.Warnings, extraWarnings...)

	// Exclude quarantine copies so backups never show up as library items.
	qSubdir := strings.TrimSpace(cfg.Organizer.QuarantineDir)
	filtered := make([]model.EmbyItem, 0, len(items))
	for _, it := range items {
		if qSubdir != "" && hasPathSegment(it.Path, qSubdir) {
			continue
		}
		filtered = append(filtered, it)
	}
	items = filtered
	report.Summary.TotalItems = len(items)

	// Load active subscriptions to annotate AlreadySubscribed on missing series.
	var activeSubs []model.Subscription
	if s.sub != nil {
		if list, listErr := s.sub.List("active"); listErr == nil {
			activeSubs = list
		}
	} else {
		if list, listErr := s.store.ListSubscriptions("active"); listErr == nil {
			activeSubs = list
		}
	}

	// 2. Parse episodes ONCE per item, build privacy-sanitized inputs & run local + optional AI batch classification.
	useAI := opts.UseAI && s.auditor != nil && cfg.AI.Enabled && strings.TrimSpace(cfg.AI.APIKey) != ""
	s.setStatusPhase(fmt.Sprintf("正在 AI 识别分类与教育资源归组（共 %d 项）…", len(items)), 0, len(items))
	parsedEpisodes := make([]map[int]map[int]struct{}, len(items))
	inputs := make([]ai.LibraryAuditInput, 0, len(items))
	for i, it := range items {
		var bySeason map[int]map[int]struct{}
		if len(it.Episodes) > 0 {
			bySeason = parseEmbyEpisodesBySeason(it.Episodes)
			parsedEpisodes[i] = bySeason
		}
		var epSummary string
		if useAI && len(bySeason) > 0 {
			epSummary = summarizeEpisodeCodesFromMap(bySeason)
		}
		inputs = append(inputs, ai.LibraryAuditInput{
			ItemID:          it.ID,
			Name:            it.Name,
			OrigTitle:       it.OrigTitle,
			ItemType:        it.ItemType,
			Year:            it.Year,
			LibraryName:     it.LibraryName,
			FolderName:      extractSafeFolderName(it),
			PathHint:        it.Path,
			Tags:            it.Tags,
			Genres:          it.Genres,
			HasTMDB:         strings.TrimSpace(it.TMDBID) != "",
			EpisodesSummary: epSummary,
			Status:          it.Status,
		})
	}

	var classifications map[string]ai.LibraryAuditClassification
	if useAI {
		clsMap, aiCalls, aiErr := s.auditor.AuditClassifyItems(ctx, inputs, opts.ForceRefresh)
		classifications = clsMap
		report.Summary.AICalls += aiCalls
		if aiCalls > 0 {
			report.Summary.UsedAI = true
		}
		if aiErr != nil {
			report.Warnings = append(report.Warnings, fmt.Sprintf("AI 批量分类部分降级为本地规则: %v", aiErr))
		}
	} else {
		classifications = make(map[string]ai.LibraryAuditClassification, len(inputs))
		for _, in := range inputs {
			classifications[in.ItemID] = ai.ClassifyItemLocal(in)
		}
	}

	// 3. Separate educational items (grouped by title) vs normal Movie / Series.
	eduRoot := resolveEducationRoot(cfg.Organizer)
	unknownPath := strings.TrimSpace(cfg.Organizer.UnknownPath)
	var eduItems []model.EmbyEducationItem
	type seriesAuditTarget struct {
		item             model.EmbyItem
		existingBySeason map[int]map[int]struct{}
	}
	var seriesItems []seriesAuditTarget

	for i, it := range items {
		cls := classifications[it.ID]
		if cls.IsEducation {
			eduItem := buildEducationItemWithParsed(it, cls, eduRoot, parsedEpisodes[i])
			eduItems = append(eduItems, eduItem)
			continue
		}
		if isNonFilmLibrary(it.LibraryName) {
			continue
		}
		switch {
		case strings.EqualFold(it.ItemType, "Movie"):
			report.Summary.MovieCount++
		case strings.EqualFold(it.ItemType, "Series"):
			if isNonMediaExtraTitle(it.Name) || isInUnknownLibraryOrPath(it, unknownPath) {
				continue
			}
			report.Summary.SeriesCount++
			seriesItems = append(seriesItems, seriesAuditTarget{
				item:             it,
				existingBySeason: parsedEpisodes[i],
			})
		default:
			report.Summary.VideoCount++
		}
	}

	// Organize educational items into canonical title groups (「根据标题单独整理」).
	report.EducationGroups = buildEducationGroups(eduItems)
	report.Summary.EducationItemCount = len(eduItems)
	report.Summary.EducationGroupCount = len(report.EducationGroups)
	for _, ei := range eduItems {
		if ei.MissingTags {
			report.Summary.EducationUntagged++
		}
	}

	// 3.5. Identify unrecognized Emby items (in unknown/未识别 library or missing TMDB/IMDb metadata)
	// and plan their exact target Emby library folders via AI + TMDB.
	s.setStatusPhase("正在识别媒体库未归位/未刮削项目…", 0, 0)
	unrecItems, unrecAICalls, unrecUsedAI := s.detectAndPlanUnrecognized(ctx, cfg, items, classifications, activeSubs)
	report.UnrecognizedItems = unrecItems
	report.Summary.UnrecognizedCount = len(unrecItems)
	for _, ui := range unrecItems {
		if ui.Recognized {
			report.Summary.UnrecognizedRecognizedCount++
		}
	}
	report.Summary.AICalls += unrecAICalls
	if unrecUsedAI {
		report.Summary.UsedAI = true
	}

	// 4. Analyze missing seasons & episodes for each non-education Series in bounded parallel.
	today := time.Now()
	activeSubIdx := buildActiveSubIndex(activeSubs)
	s.setStatusPhase(fmt.Sprintf("正在核对 %d 部剧集缺季与缺集（TMDB + 本地）…", len(seriesItems)), 0, len(seriesItems))
	type seriesAuditOutcome struct {
		missing   *model.EmbyMissingSeries
		tmdbCalls int
		usedTMDB  bool
		warnMsg   string
	}
	outcomes := make([]seriesAuditOutcome, len(seriesItems))
	const seriesWorkers = 6
	sem := make(chan struct{}, seriesWorkers)
	var doneSeries atomic.Int32
	var wg sync.WaitGroup

phase4Loop:
	for i, target := range seriesItems {
		select {
		case <-ctx.Done():
			break phase4Loop
		default:
		}
		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
			break phase4Loop
		}
		wg.Add(1)
		go func(idx int, t seriesAuditTarget) {
			defer wg.Done()
			defer func() { <-sem }()
			if ctx.Err() != nil {
				return
			}
			cls := classifications[t.item.ID]
			missingItem, tmdbCalls, usedTMDB, warnMsg := s.analyzeSingleSeries(ctx, t.item, t.existingBySeason, cls, activeSubIdx, opts.ForceRefresh, today)
			outcomes[idx] = seriesAuditOutcome{
				missing:   missingItem,
				tmdbCalls: tmdbCalls,
				usedTMDB:  usedTMDB,
				warnMsg:   warnMsg,
			}
			cur := int(doneSeries.Add(1))
			s.setStatusPhase(fmt.Sprintf("正在核对剧集缺集（%d/%d）…", cur, len(seriesItems)), cur, len(seriesItems))
		}(i, target)
	}
	wg.Wait()
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	for _, oc := range outcomes {
		report.Summary.TMDBCalls += oc.tmdbCalls
		if oc.usedTMDB {
			report.Summary.UsedTMDB = true
		}
		if oc.warnMsg != "" {
			report.Warnings = append(report.Warnings, oc.warnMsg)
		}
		if oc.missing != nil {
			report.MissingSeries = append(report.MissingSeries, *oc.missing)
		} else {
			report.Summary.CompleteSeriesCount++
		}
	}

	// Sort missing series: unsubscribed partial/gap series first, then missing full seasons, then by title.
	sort.SliceStable(report.MissingSeries, func(i, j int) bool {
		a, b := report.MissingSeries[i], report.MissingSeries[j]
		if a.AlreadySubscribed != b.AlreadySubscribed {
			return !a.AlreadySubscribed
		}
		aHasPartial := hasPartialSeasonGap(a.Seasons)
		bHasPartial := hasPartialSeasonGap(b.Seasons)
		if aHasPartial != bHasPartial {
			return aHasPartial
		}
		if a.MissingTotal != b.MissingTotal {
			return a.MissingTotal > b.MissingTotal
		}
		return a.Title < b.Title
	})

	// 5. Optional M-Team availability pre-check for top missing series (bounded concurrency, capped at 25).
	if opts.CheckMTeam && s.mteam != nil && cfg.MTeam.Enabled && len(report.MissingSeries) > 0 {
		maxChecks := opts.MaxMTeamChecks
		if maxChecks <= 0 {
			maxChecks = defaultMaxMTeamChecks
		}
		if maxChecks > hardMaxMTeamChecks {
			maxChecks = hardMaxMTeamChecks
		}
		if maxChecks > len(report.MissingSeries) {
			maxChecks = len(report.MissingSeries)
		}

		type mteamCheckOutcome struct {
			checked   bool
			available bool
			cands     []model.EmbyMTeamCandidate
			msg       string
		}
		mOutcomes := make([]mteamCheckOutcome, maxChecks)
		workers := mteamCheckWorkers
		if maxChecks < workers {
			workers = maxChecks
		}

		msem := make(chan struct{}, workers)
		var doneChecks atomic.Int32
		var mwg sync.WaitGroup
	phase5Loop:
		for i := 0; i < maxChecks; i++ {
			select {
			case <-ctx.Done():
				break phase5Loop
			default:
			}
			select {
			case msem <- struct{}{}:
			case <-ctx.Done():
				break phase5Loop
			}
			mwg.Add(1)
			go func(idx int) {
				defer mwg.Done()
				defer func() { <-msem }()
				if ctx.Err() != nil {
					return
				}
				ms := report.MissingSeries[idx]
				primarySeason := pickPrimaryMissingSeason(ms.Seasons)
				if primarySeason == nil {
					return
				}
				cands, avail, msg, mErr := s.searchMTeamForSeason(ctx, cfg, MTeamCheckRequest{
					EmbyItemID:      ms.EmbyItemID,
					Title:           ms.Title,
					OriginalTitle:   ms.OriginalTitle,
					Year:            ms.Year,
					MediaType:       ms.MediaType,
					IMDbID:          ms.IMDbID,
					SearchKeyword:   ms.SearchKeyword,
					Season:          primarySeason.Season,
					MissingEpisodes: primarySeason.MissingEpisodes,
				})
				if mErr != nil {
					mOutcomes[idx] = mteamCheckOutcome{
						checked: true,
						msg:     "馒头检索失败: " + mErr.Error(),
					}
				} else {
					mOutcomes[idx] = mteamCheckOutcome{
						checked:   true,
						available: avail,
						cands:     cands,
						msg:       msg,
					}
				}
				cur := int(doneChecks.Add(1))
				s.setStatusPhase(fmt.Sprintf("正在馒头检索缺失剧集（%d/%d）：%s…", cur, maxChecks, ms.Title), cur, maxChecks)
			}(i)
		}
		mwg.Wait()
		if err := ctx.Err(); err != nil {
			return nil, err
		}

		for i := 0; i < maxChecks; i++ {
			oc := mOutcomes[i]
			if !oc.checked {
				continue
			}
			ms := &report.MissingSeries[i]
			ms.MTeamChecked = true
			report.Summary.MTeamCheckedCount++
			ms.MTeamAvailable = oc.available
			ms.MTeamCandidates = oc.cands
			ms.MTeamMessage = oc.msg
			if oc.available {
				report.Summary.MTeamAvailableCount++
			}
		}
	}

	// Compute aggregate missing counts.
	report.Summary.MissingSeriesCount = len(report.MissingSeries)
	for _, ms := range report.MissingSeries {
		report.Summary.MissingEpisodeCount += ms.MissingTotal
		for _, sg := range ms.Seasons {
			if sg.MissingFull {
				report.Summary.MissingSeasonCount++
			}
		}
	}

	// 6. Generate concise Chinese AI briefing for the user.
	s.setStatusPhase("正在生成 AI 分析总结报告…", 0, 0)
	if useAI {
		headline, narrative, recs, usedAI, bErr := s.auditor.GenerateAuditBriefing(ctx, report.Summary, report.MissingSeries, report.EducationGroups)
		report.Summary.Headline = headline
		report.Summary.Narrative = narrative
		report.Summary.Recommendations = recs
		if usedAI {
			report.Summary.UsedAI = true
			report.Summary.AICalls++
		} else if bErr != nil {
			report.Warnings = append(report.Warnings, fmt.Sprintf("AI 总结生成降级为规则摘要: %v", bErr))
		}
	} else {
		headline, narrative, recs := ai.BuildLocalAuditBriefing(report.Summary, report.MissingSeries, report.EducationGroups)
		report.Summary.Headline = headline
		report.Summary.Narrative = narrative
		report.Summary.Recommendations = recs
	}

	if err := ctx.Err(); err != nil {
		return nil, err
	}

	report.FinishedAt = time.Now()
	s.reportMu.Lock()
	saveErr := s.store.SaveEmbyAuditReport(report)
	s.reportMu.Unlock()
	if saveErr != nil {
		report.Warnings = append(report.Warnings, fmt.Sprintf("保存分析报告失败: %v", saveErr))
	}
	return report, nil
}

func (s *Service) loadEmbyItems(ctx context.Context, cfg *config.Config, forceSync bool) ([]model.EmbyItem, bool, []string, error) {
	var warnings []string
	var items []model.EmbyItem
	synced := false

	canSync := s.emby != nil && (cfg.Emby.Enabled || cfg.Media.Enabled)
	if forceSync && canSync {
		liveItems, err := s.emby.SyncLibrary(ctx, s.store)
		if err != nil {
			cached, _ := s.store.ListEmbyItems("", 10000)
			if len(cached) == 0 && cfg.Media.Enabled {
				if localItems, lErr := s.store.ListAllMediaItemsForCatalog(); lErr == nil && len(localItems) > 0 {
					cached = localItems
				}
			}
			if len(cached) > 0 {
				warnings = append(warnings, fmt.Sprintf("实时同步媒体库失败，已回退使用本地缓存 (%d 条): %v", len(cached), err))
				items = cached
			} else {
				return nil, false, nil, fmt.Errorf("embyaudit: sync emby library failed: %w", err)
			}
		} else {
			items = liveItems
			synced = true
		}
	} else {
		cached, _ := s.store.ListEmbyItems("", 10000)
		if cfg.Media.Enabled && (!cfg.Emby.Enabled || len(cached) == 0) {
			if localItems, lErr := s.store.ListAllMediaItemsForCatalog(); lErr == nil && len(localItems) > 0 {
				cached = localItems
			}
		}
		if len(cached) == 0 && canSync {
			liveItems, err := s.emby.SyncLibrary(ctx, s.store)
			if err != nil {
				return nil, false, nil, fmt.Errorf("embyaudit: sync emby library failed: %w", err)
			}
			items = liveItems
			synced = true
		} else {
			items = cached
		}
	}

	// Best-effort fetch standalone Video items (e.g. untagged educational videos in homevideos/mixed libraries).
	if canSync {
		if extraVideos, vErr := s.emby.FetchLibraryExtraVideos(ctx); vErr == nil && len(extraVideos) > 0 {
			seenIDs := make(map[string]struct{}, len(items))
			seenPaths := make(map[string]struct{}, len(items))
			for _, it := range items {
				if it.ID != "" {
					seenIDs[it.ID] = struct{}{}
				}
				if p := strings.TrimSpace(it.Path); p != "" {
					seenPaths[filepath.Clean(p)] = struct{}{}
				}
			}
			for _, v := range extraVideos {
				if v.ID != "" {
					if _, dup := seenIDs[v.ID]; dup {
						continue
					}
					seenIDs[v.ID] = struct{}{}
				}
				if p := strings.TrimSpace(v.Path); p != "" {
					cp := filepath.Clean(p)
					if _, dup := seenPaths[cp]; dup {
						continue
					}
					seenPaths[cp] = struct{}{}
				}
				items = append(items, v)
			}
		}
	}

	return items, synced, warnings, nil
}

func (s *Service) analyzeSingleSeries(
	ctx context.Context,
	it model.EmbyItem,
	existingBySeason map[int]map[int]struct{},
	cls ai.LibraryAuditClassification,
	activeSubIdx *activeSubIndex,
	forceRefresh bool,
	today time.Time,
) (*model.EmbyMissingSeries, int, bool, string) {
	if existingBySeason == nil && len(it.Episodes) > 0 {
		existingBySeason = parseEmbyEpisodesBySeason(it.Episodes)
	}
	totalExisting := 0
	for _, epSet := range existingBySeason {
		totalExisting += len(epSet)
	}

	var tmdbDetails *ai.TMDBTVDetails
	tmdbCalls := 0
	usedTMDB := false
	warnMsg := ""
	if s.auditor != nil {
		details, madeCall, err := s.auditor.LookupTVDetails(ctx, it.Name, it.OrigTitle, it.Year, it.TMDBID, forceRefresh)
		if madeCall {
			tmdbCalls = 1
		}
		if err != nil {
			warnMsg = fmt.Sprintf("TMDB 查询剧集《%s》失败，已使用本地缺口分析: %v", it.Name, err)
		} else if details != nil {
			tmdbDetails = details
			usedTMDB = true
		}
	}

	mediaType := cls.MediaType
	if mediaType != model.MediaTypeAnime && mediaType != model.MediaTypeTV {
		mediaType = model.MediaTypeTV
	}
	if tmdbDetails != nil {
		for _, gid := range tmdbDetails.GenreIDs {
			if gid == 16 {
				mediaType = model.MediaTypeAnime
				break
			}
		}
	}

	// Build expected episode counts per season from TMDB -> AI -> local max.
	type expectedSeason struct {
		count  int
		source string
	}
	expected := make(map[int]expectedSeason)

	if tmdbDetails != nil && len(tmdbDetails.Seasons) > 0 {
		for _, ts := range tmdbDetails.Seasons {
			if ts.SeasonNumber <= 0 || ts.EpisodeCount <= 0 {
				continue
			}
			_, hasLocal := existingBySeason[ts.SeasonNumber]
			if !hasLocal && !isSeasonAired(ts.AirDate, today) {
				continue
			}
			expCount := ts.EpisodeCount
			// For ongoing season matching last_episode_to_air, only count already-aired episodes!
			if tmdbDetails.LastAirSeason > 0 && ts.SeasonNumber == tmdbDetails.LastAirSeason &&
				tmdbDetails.LastAirEpisode > 0 && tmdbDetails.LastAirEpisode < expCount {
				expCount = tmdbDetails.LastAirEpisode
				localSeasonSet := existingBySeason[ts.SeasonNumber]
				if maxLocal := maxIntInSet(localSeasonSet); maxLocal > expCount && !isOutlierMaxEpisode(maxLocal, len(localSeasonSet)) {
					expCount = maxLocal
				}
			}
			// Skip seasons after last_air_season when series is still returning and we don't have local episodes.
			if !hasLocal && tmdbDetails.LastAirSeason > 0 && ts.SeasonNumber > tmdbDetails.LastAirSeason &&
				strings.EqualFold(strings.TrimSpace(tmdbDetails.Status), "Returning Series") {
				continue
			}
			expected[ts.SeasonNumber] = expectedSeason{count: expCount, source: "tmdb"}
		}
	} else if len(cls.ExpectedSeasons) > 0 {
		for _, es := range cls.ExpectedSeasons {
			if es.Season > 0 && es.TotalEpisodes > 0 {
				expected[es.Season] = expectedSeason{count: es.TotalEpisodes, source: "ai"}
			}
		}
	}

	// Include every season already present in Emby so internal gaps (e.g. missing E03 between E02 & E04) are always checked.
	seasonNumsMap := make(map[int]struct{})
	for sn := range expected {
		seasonNumsMap[sn] = struct{}{}
	}
	for sn := range existingBySeason {
		if sn > 0 {
			seasonNumsMap[sn] = struct{}{}
		}
	}

	var seasonNums []int
	for sn := range seasonNumsMap {
		seasonNums = append(seasonNums, sn)
	}
	sort.Ints(seasonNums)

	var gaps []model.EmbySeasonGap
	missingTotal := 0
	usedSources := make(map[string]struct{})

	for _, sn := range seasonNums {
		localSet := existingBySeason[sn]
		localCount := len(localSet)
		maxLocal := maxIntInSet(localSet)
		outlierMax := isOutlierMaxEpisode(maxLocal, localCount)

		exp, hasExp := expected[sn]
		var targetCount int
		src := "gap_detect"
		if hasExp && exp.count > 0 {
			src = exp.source
			if outlierMax || exp.count >= maxLocal {
				targetCount = exp.count
			} else {
				targetCount = maxLocal
			}
		} else {
			if outlierMax {
				// Guard against Emby mis-parsing dates/resolutions (e.g. 20240901 or 1920x1080) as episode numbers.
				continue
			}
			targetCount = maxLocal
		}

		var missingEps []int
		for ep := 1; ep <= targetCount; ep++ {
			if _, ok := localSet[ep]; !ok {
				missingEps = append(missingEps, ep)
			}
		}
		if len(missingEps) == 0 {
			continue
		}

		missingFull := localCount == 0
		existingCount := localCount
		if outlierMax {
			existingCount = targetCount - len(missingEps)
		}
		usedSources[src] = struct{}{}
		missingTotal += len(missingEps)

		gaps = append(gaps, model.EmbySeasonGap{
			Season:           sn,
			MissingEpisodes:  missingEps,
			ExpectedEpisodes: targetCount,
			MissingFull:      missingFull,
			Source:           src,
			Summary:          formatSeasonGapSummary(sn, existingCount, missingEps, targetCount, missingFull),
		})
	}

	// Empty series folder in Emby (0 episodes and no TMDB/AI seasons): still alert the user!
	if len(gaps) == 0 && totalExisting == 0 {
		usedSources["gap_detect"] = struct{}{}
		gaps = append(gaps, model.EmbySeasonGap{
			Season:           1,
			ExpectedEpisodes: 0,
			MissingFull:      true,
			Source:           "gap_detect",
			Summary:          "S01 暂无剧集文件",
		})
	}

	if len(gaps) == 0 {
		return nil, tmdbCalls, usedTMDB, warnMsg
	}

	tmdbID := strings.TrimSpace(it.TMDBID)
	if tmdbID == "" && tmdbDetails != nil {
		tmdbID = tmdbDetails.TMDBID
	}
	status := strings.TrimSpace(it.Status)
	if status == "" && tmdbDetails != nil {
		status = tmdbDetails.Status
	}
	totalSeasons := len(seasonNums)
	if tmdbDetails != nil && tmdbDetails.NumberOfSeasons > totalSeasons {
		totalSeasons = tmdbDetails.NumberOfSeasons
	}

	var gapSummaries []string
	for _, g := range gaps {
		gapSummaries = append(gapSummaries, g.Summary)
	}

	analysisSource := formatAnalysisSource(usedSources)
	keyword := strings.TrimSpace(cls.SearchKeyword)
	if keyword == "" {
		keyword = strings.TrimSpace(it.Name)
	}

	matchedSub := matchActiveSubscriptionWithIndex(it, tmdbID, gaps, activeSubIdx)
	recAction := "supplement"
	if matchedSub != nil {
		recAction = "wait"
	} else if analysisSource == "gap_detect" && missingTotal == 0 {
		recAction = "verify"
	}

	advice := strings.TrimSpace(cls.Advice)
	if advice == "" {
		if matchedSub != nil {
			advice = fmt.Sprintf("已在追更订阅 #%d 中，可前往订阅中心立即搜种或在此直接通过馒头补充", matchedSub.ID)
		} else {
			advice = fmt.Sprintf("检测到缺失 %s，建议通过馒头检索并一键补充", strings.Join(gapSummaries, "；"))
		}
	}

	ms := &model.EmbyMissingSeries{
		EmbyItemID:       it.ID,
		Title:            it.Name,
		OriginalTitle:    it.OrigTitle,
		Year:             it.Year,
		MediaType:        mediaType,
		TMDBID:           tmdbID,
		IMDbID:           it.IMDbID,
		LibraryName:      it.LibraryName,
		Path:             it.Path,
		SeriesStatus:     status,
		TotalSeasons:     totalSeasons,
		ExistingEpisodes: totalExisting,
		MissingTotal:     missingTotal,
		Seasons:          gaps,
		MissingSummary:   strings.Join(gapSummaries, "；"),
		AnalysisSource:   analysisSource,
		AIAdvice:         advice,
		SearchKeyword:    keyword,
		RecommendAction:  recAction,
	}
	if matchedSub != nil {
		ms.AlreadySubscribed = true
		ms.SubscriptionID = matchedSub.ID
	}
	return ms, tmdbCalls, usedTMDB, warnMsg
}

// SearchMTeamForMissing queries M-Team for a specific missing series + season and updates the cached audit report.
func (s *Service) SearchMTeamForMissing(ctx context.Context, req MTeamCheckRequest) (*MTeamCheckResult, error) {
	if s.mteam == nil {
		return nil, errors.New("embyaudit: mteam client is not configured")
	}
	cfg := s.getConfig()

	// Fill missing fields from latest report if EmbyItemID was provided.
	var latest *model.EmbyAuditReport
	if s.store != nil {
		latest, _ = s.store.GetLatestEmbyAuditReport()
	}
	if latest != nil && req.EmbyItemID != "" {
		for _, ms := range latest.MissingSeries {
			if ms.EmbyItemID == req.EmbyItemID {
				if req.Title == "" {
					req.Title = ms.Title
				}
				if req.OriginalTitle == "" {
					req.OriginalTitle = ms.OriginalTitle
				}
				if req.Year == "" {
					req.Year = ms.Year
				}
				if req.MediaType == "" {
					req.MediaType = ms.MediaType
				}
				if req.IMDbID == "" {
					req.IMDbID = ms.IMDbID
				}
				if req.SearchKeyword == "" {
					req.SearchKeyword = ms.SearchKeyword
				}
				if req.Season <= 0 {
					if ps := pickPrimaryMissingSeason(ms.Seasons); ps != nil {
						req.Season = ps.Season
						if len(req.MissingEpisodes) == 0 {
							req.MissingEpisodes = append([]int(nil), ps.MissingEpisodes...)
						}
					}
				} else if len(req.MissingEpisodes) == 0 {
					for _, sg := range ms.Seasons {
						if sg.Season == req.Season {
							req.MissingEpisodes = append([]int(nil), sg.MissingEpisodes...)
							break
						}
					}
				}
				break
			}
		}
	}

	req.Title = strings.TrimSpace(req.Title)
	if req.Title == "" && strings.TrimSpace(req.SearchKeyword) == "" {
		return nil, errors.New("embyaudit: title or search_keyword is required")
	}
	if req.Season <= 0 {
		req.Season = 1
	}

	cands, avail, msg, err := s.searchMTeamForSeason(ctx, cfg, req)
	if err != nil {
		return nil, err
	}

	// Update cached latest report under reportMu (reloading latest to avoid clobbering concurrent updates).
	if req.EmbyItemID != "" {
		s.patchLatestReport(func(latest *model.EmbyAuditReport) bool {
			for i := range latest.MissingSeries {
				if latest.MissingSeries[i].EmbyItemID == req.EmbyItemID {
					wasChecked := latest.MissingSeries[i].MTeamChecked
					wasAvail := latest.MissingSeries[i].MTeamAvailable
					latest.MissingSeries[i].MTeamChecked = true
					latest.MissingSeries[i].MTeamAvailable = avail
					latest.MissingSeries[i].MTeamCandidates = cands
					latest.MissingSeries[i].MTeamMessage = msg
					if !wasChecked {
						latest.Summary.MTeamCheckedCount++
					}
					if !wasAvail && avail {
						latest.Summary.MTeamAvailableCount++
					} else if wasAvail && !avail && latest.Summary.MTeamAvailableCount > 0 {
						latest.Summary.MTeamAvailableCount--
					}
					return true
				}
			}
			return false
		})
	}

	return &MTeamCheckResult{
		EmbyItemID: req.EmbyItemID,
		Title:      req.Title,
		Season:     req.Season,
		Available:  avail,
		Message:    msg,
		Candidates: cands,
	}, nil
}

func (s *Service) searchMTeamForSeason(
	ctx context.Context,
	cfg *config.Config,
	req MTeamCheckRequest,
) ([]model.EmbyMTeamCandidate, bool, string, error) {
	mt := req.MediaType
	if mt != model.MediaTypeAnime && mt != model.MediaTypeTV {
		mt = model.MediaTypeTV
	}
	season := req.Season
	if season <= 0 {
		season = 1
	}
	sub := model.Subscription{
		Title:           req.Title,
		OriginalTitle:   req.OriginalTitle,
		Year:            req.Year,
		MediaType:       mt,
		IMDbID:          req.IMDbID,
		Season:          season,
		MissingEpisodes: req.MissingEpisodes,
		SearchKeyword:   req.SearchKeyword,
		PreferFree:      cfg.Subscribe.DefaultFilter.PreferFree,
	}

	keywords := buildAuditMTeamKeywords(sub)
	seen := make(map[string]struct{})
	totalRawCount := 0
	var lastErr error
	anyOK := false

	for _, kw := range keywords {
		if ctx.Err() != nil {
			return nil, false, "", ctx.Err()
		}
		res, err := s.mteam.Search(ctx, kw, nil)
		if err != nil {
			lastErr = err
			continue
		}
		anyOK = true
		var newRaw []model.MTeamTorrent
		for _, t := range res {
			key := strings.TrimSpace(t.ID)
			if key == "" {
				key = strings.TrimSpace(t.Title)
			}
			if _, dup := seen[key]; dup {
				continue
			}
			seen[key] = struct{}{}
			newRaw = append(newRaw, t)
		}
		totalRawCount += len(newRaw)
		if len(newRaw) == 0 {
			continue
		}
		// Only score newly returned torrents; earlier keywords already returned 0 matches.
		matched := subscribe.MatchAndRankTorrents(sub, cfg.Subscribe.DefaultFilter, cfg.Subscribe.OrderBy, newRaw)
		if len(matched) > 0 {
			return toAuditCandidates(matched, req.MissingEpisodes, season), true, formatMTeamAvailabilityMsg(matched), nil
		}
	}
	if !anyOK && lastErr != nil {
		return nil, false, "", lastErr
	}
	if totalRawCount == 0 {
		return []model.EmbyMTeamCandidate{}, false, "馒头暂未检索到相关资源", nil
	}
	return []model.EmbyMTeamCandidate{}, false, fmt.Sprintf("馒头检索到 %d 条结果，但暂未覆盖 S%02d 缺失集数", totalRawCount, season), nil
}

type supplementReportPatch struct {
	status     string
	subscribed bool
	subID      int64
}

type supplementContext struct {
	latest      *model.EmbyAuditReport
	missingByID map[string]int
	subIdx      *existingSubIndex
	subsLoaded  bool
	patches     map[string]supplementReportPatch
}

func (s *Service) newSupplementContext(preloadSubs bool) *supplementContext {
	sctx := &supplementContext{}
	if s.store != nil {
		if rep, err := s.store.GetLatestEmbyAuditReport(); err == nil && rep != nil {
			sctx.latest = rep
			if len(rep.MissingSeries) > 0 {
				sctx.missingByID = make(map[string]int, len(rep.MissingSeries))
				for i := range rep.MissingSeries {
					if id := rep.MissingSeries[i].EmbyItemID; id != "" {
						if _, exists := sctx.missingByID[id]; !exists {
							sctx.missingByID[id] = i
						}
					}
				}
			}
		}
	}
	if preloadSubs && s.sub != nil {
		if subs, err := s.sub.List(""); err == nil {
			sctx.subIdx = buildExistingSubIndex(subs)
		} else {
			sctx.subIdx = buildExistingSubIndex(nil)
		}
		sctx.subsLoaded = true
	}
	return sctx
}

func (s *Service) flushSupplementReport(sctx *supplementContext) {
	if sctx == nil || len(sctx.patches) == 0 || s.store == nil {
		return
	}
	patches := sctx.patches
	sctx.patches = nil
	s.patchLatestReport(func(latest *model.EmbyAuditReport) bool {
		changed := false
		for i := range latest.MissingSeries {
			p, ok := patches[latest.MissingSeries[i].EmbyItemID]
			if !ok {
				continue
			}
			latest.MissingSeries[i].SupplementStatus = p.status
			if p.subscribed {
				latest.MissingSeries[i].AlreadySubscribed = true
			}
			if p.subID > 0 {
				latest.MissingSeries[i].SubscriptionID = p.subID
			}
			changed = true
		}
		return changed
	})
}

// SupplementSeries executes a user-confirmed supplement decision via M-Team
// (subscribe_and_search, subscribe_only, download_torrent, or ignore).
func (s *Service) SupplementSeries(ctx context.Context, req SupplementRequest) (*SupplementResult, error) {
	sctx := s.newSupplementContext(false)
	res, err := s.supplementSeriesWithContext(ctx, req, sctx)
	s.flushSupplementReport(sctx)
	return res, err
}

func (s *Service) supplementSeriesWithContext(ctx context.Context, req SupplementRequest, sctx *supplementContext) (*SupplementResult, error) {
	mode := strings.ToLower(strings.TrimSpace(req.Mode))
	if mode == "" {
		mode = "subscribe_and_search"
	}

	// Hydrate missing fields from the preloaded audit report when EmbyItemID is given.
	if sctx != nil && sctx.latest != nil && req.EmbyItemID != "" {
		if idx, ok := sctx.missingByID[req.EmbyItemID]; ok {
			ms := sctx.latest.MissingSeries[idx]
			if req.Title == "" {
				req.Title = ms.Title
			}
			if req.OriginalTitle == "" {
				req.OriginalTitle = ms.OriginalTitle
			}
			if req.Year == "" {
				req.Year = ms.Year
			}
			if req.MediaType == "" {
				req.MediaType = ms.MediaType
			}
			if req.TMDBID == "" {
				req.TMDBID = ms.TMDBID
			}
			if req.IMDbID == "" {
				req.IMDbID = ms.IMDbID
			}
			if req.SearchKeyword == "" {
				req.SearchKeyword = ms.SearchKeyword
			}
			if req.Season <= 0 {
				if ps := pickPrimaryMissingSeason(ms.Seasons); ps != nil {
					req.Season = ps.Season
					if req.TotalEpisodes <= 0 {
						req.TotalEpisodes = ps.ExpectedEpisodes
					}
					if len(req.MissingEpisodes) == 0 {
						req.MissingEpisodes = append([]int(nil), ps.MissingEpisodes...)
					}
				}
			} else {
				for _, sg := range ms.Seasons {
					if sg.Season == req.Season {
						if req.TotalEpisodes <= 0 {
							req.TotalEpisodes = sg.ExpectedEpisodes
						}
						if len(req.MissingEpisodes) == 0 {
							req.MissingEpisodes = append([]int(nil), sg.MissingEpisodes...)
						}
						break
					}
				}
			}
		}
	}

	req.Title = strings.TrimSpace(req.Title)
	if req.Season <= 0 {
		req.Season = 1
	}
	if req.MediaType != model.MediaTypeAnime && req.MediaType != model.MediaTypeTV {
		req.MediaType = model.MediaTypeTV
	}

	res := &SupplementResult{
		EmbyItemID: req.EmbyItemID,
		Title:      req.Title,
		Season:     req.Season,
		Mode:       mode,
	}

	markReportState := func(status string, subscribed bool, subID int64) {
		if sctx == nil || req.EmbyItemID == "" {
			return
		}
		if sctx.latest != nil {
			if idx, ok := sctx.missingByID[req.EmbyItemID]; ok {
				sctx.latest.MissingSeries[idx].SupplementStatus = status
				if subscribed {
					sctx.latest.MissingSeries[idx].AlreadySubscribed = true
				}
				if subID > 0 {
					sctx.latest.MissingSeries[idx].SubscriptionID = subID
				}
			}
		}
		if sctx.patches == nil {
			sctx.patches = make(map[string]supplementReportPatch, 4)
		}
		p := sctx.patches[req.EmbyItemID]
		p.status = status
		if subscribed {
			p.subscribed = true
		}
		if subID > 0 {
			p.subID = subID
		}
		sctx.patches[req.EmbyItemID] = p
	}

	switch mode {
	case "ignore":
		res.Status = "ignored"
		res.Message = "已标记暂不补充"
		markReportState("ignored", false, 0)
		return res, nil

	case "download_torrent":
		if strings.TrimSpace(req.TorrentID) == "" {
			return nil, errors.New("embyaudit: torrent_id is required for mode=download_torrent")
		}
		if s.mteam == nil {
			return nil, errors.New("embyaudit: mteam client is not configured")
		}
		if s.dl == nil {
			return nil, errors.New("embyaudit: downloader is not configured")
		}
		dlURL, err := s.mteam.GenDownloadURL(ctx, strings.TrimSpace(req.TorrentID))
		if err != nil {
			return nil, fmt.Errorf("embyaudit: generate mteam download url failed: %w", err)
		}
		data, err := s.mteam.DownloadTorrentBytes(ctx, dlURL)
		if err != nil {
			return nil, fmt.Errorf("embyaudit: download torrent bytes failed: %w", err)
		}
		epLabel := formatShortSeasonEpisodes(req.Season, req.MissingEpisodes)
		filename := fmt.Sprintf("mteam-%s.torrent", sanitizeToken(req.TorrentID))
		task, err := s.dl.SubmitDirect(ctx, DirectDownloadRequest{
			Filename:    filename,
			TorrentData: data,
			DownloadURL: dlURL,
			MediaType:   req.MediaType,
			Title:       req.Title,
			Year:        req.Year,
			TMDBID:      req.TMDBID,
			Season:      req.Season,
			Episodes:    epLabel,
		})
		if err != nil {
			return nil, fmt.Errorf("embyaudit: submit torrent to qb failed: %w", err)
		}
		var hash string
		if task != nil {
			hash = task.Hash
		}
		if s.store != nil {
			_, _ = s.store.AddSubscriptionDownload(&model.SubscriptionDownload{
				Title:         req.Title,
				OriginalTitle: req.OriginalTitle,
				Year:          req.Year,
				MediaType:     req.MediaType,
				TMDBID:        req.TMDBID,
				Season:        req.Season,
				TotalEpisodes: req.TotalEpisodes,
				Episodes:      epLabel,
				TorrentID:     strings.TrimSpace(req.TorrentID),
				TorrentTitle:  strings.TrimSpace(req.TorrentTitle),
				TorrentSize:   req.TorrentSize,
				TorrentHash:   hash,
				Site:          "M-Team",
				Status:        "downloading",
				Source:        "emby_audit",
				Note:          "媒体库 AI 分析手动确认通过馒头补全",
				DownloadedAt:  time.Now(),
			})
		}
		res.Status = "downloaded"
		res.Downloaded = 1
		res.TaskHash = hash
		res.Message = fmt.Sprintf("已通过馒头提交下载至 qBittorrent（%s）", epLabel)
		markReportState("downloaded", false, 0)
		return res, nil

	case "subscribe_only", "subscribe_and_search":
		if req.Title == "" {
			return nil, errors.New("embyaudit: title is required")
		}
		if s.sub == nil {
			return nil, errors.New("embyaudit: subscribe service is not configured")
		}
		cfg := s.getConfig()
		preferFree := cfg.Subscribe.DefaultFilter.PreferFree
		if req.PreferFree != nil {
			preferFree = *req.PreferFree
		}

		// Lazily load and index existing subscriptions once per context if not already preloaded.
		if sctx != nil && !sctx.subsLoaded {
			if subs, err := s.sub.List(""); err == nil {
				sctx.subIdx = buildExistingSubIndex(subs)
			} else {
				sctx.subIdx = buildExistingSubIndex(nil)
			}
			sctx.subsLoaded = true
		}

		// Reuse existing subscription for the same series & season if already present.
		var subObj *model.Subscription
		if sctx != nil {
			subObj = sctx.subIdx.find(req.Title, req.OriginalTitle, req.TMDBID, req.Season)
		} else {
			subObj = s.findExistingSubscriptionForSeason(req.Title, req.OriginalTitle, req.TMDBID, req.Season)
		}
		if subObj == nil {
			subObj = &model.Subscription{
				Title:           req.Title,
				OriginalTitle:   req.OriginalTitle,
				Year:            req.Year,
				MediaType:       req.MediaType,
				TMDBID:          req.TMDBID,
				IMDbID:          req.IMDbID,
				Season:          req.Season,
				TotalEpisodes:   req.TotalEpisodes,
				StartEpisode:    1,
				MissingEpisodes: append([]int(nil), req.MissingEpisodes...),
				SearchKeyword:   req.SearchKeyword,
				PreferFree:      preferFree,
				State:           "active",
				Source:          "emby_audit",
				Note:            "由媒体库 AI 缺集分析确认补充",
			}
		} else {
			subObj.State = "active"
			if req.TotalEpisodes > subObj.TotalEpisodes {
				subObj.TotalEpisodes = req.TotalEpisodes
			}
			if len(req.MissingEpisodes) > 0 {
				subObj.MissingEpisodes = append([]int(nil), req.MissingEpisodes...)
			}
			if subObj.TMDBID == "" && req.TMDBID != "" {
				subObj.TMDBID = req.TMDBID
			}
			if subObj.SearchKeyword == "" && req.SearchKeyword != "" {
				subObj.SearchKeyword = req.SearchKeyword
			}
		}

		subID, err := s.sub.AddOrUpdate(subObj)
		if err != nil {
			return nil, fmt.Errorf("embyaudit: save subscription failed: %w", err)
		}
		subObj.ID = subID
		if sctx != nil {
			if sctx.subIdx == nil {
				sctx.subIdx = buildExistingSubIndex(nil)
			}
			sctx.subIdx.upsert(*subObj)
		}
		res.SubscriptionID = subID

		if mode == "subscribe_only" {
			res.Status = "subscribed"
			res.Message = fmt.Sprintf("已加入订阅 #%d（S%02d），后台将按计划在馒头追更补齐", subID, req.Season)
			markReportState("subscribed", true, subID)
			return res, nil
		}

		sr, searchErr := s.sub.SearchSubscription(ctx, subID)
		res.SearchResult = sr
		if searchErr != nil {
			res.Status = "subscribed"
			res.Message = fmt.Sprintf("已建订阅 #%d，但立即搜馒头失败: %v", subID, searchErr)
			markReportState("subscribed", true, subID)
			return res, nil
		}
		if sr != nil {
			res.Downloaded = sr.Downloaded
			switch sr.Status {
			case "downloaded":
				res.Status = "downloaded"
				res.Message = fmt.Sprintf("已通过馒头推送 %d 个种子至 qBittorrent（订阅 #%d）", sr.Downloaded, subID)
				markReportState("downloaded", true, subID)
			case "completed":
				res.Status = "completed"
				res.Message = sr.Message
				markReportState("downloaded", true, subID)
			default:
				res.Status = "subscribed"
				res.Message = fmt.Sprintf("已建订阅 #%d，馒头当前结果: %s", subID, sr.Message)
				markReportState("subscribed", true, subID)
			}
		} else {
			res.Status = "subscribed"
			res.Message = fmt.Sprintf("已加入订阅 #%d", subID)
			markReportState("subscribed", true, subID)
		}
		return res, nil

	default:
		return nil, fmt.Errorf("embyaudit: unsupported supplement mode %q", req.Mode)
	}
}

// SupplementBatch executes multiple user-confirmed supplement decisions sequentially,
// loading the latest audit report and subscriptions once and saving the updated report once at the end.
func (s *Service) SupplementBatch(ctx context.Context, reqs []SupplementRequest) ([]SupplementResult, error) {
	results := make([]SupplementResult, 0, len(reqs))
	if len(reqs) == 0 {
		return results, nil
	}
	sctx := s.newSupplementContext(true)
	defer s.flushSupplementReport(sctx)

	for _, req := range reqs {
		if ctx.Err() != nil {
			return results, ctx.Err()
		}
		r, err := s.supplementSeriesWithContext(ctx, req, sctx)
		if err != nil {
			results = append(results, SupplementResult{
				EmbyItemID: req.EmbyItemID,
				Title:      req.Title,
				Season:     req.Season,
				Mode:       req.Mode,
				Status:     "error",
				Message:    err.Error(),
			})
			continue
		}
		if r != nil {
			results = append(results, *r)
		}
	}
	return results, nil
}

// ApplyEducationTags writes AI-suggested educational tags back into Emby (with dry-run preview support).
func (s *Service) ApplyEducationTags(ctx context.Context, req ApplyEducationTagsRequest) (*ApplyEducationTagsResult, error) {
	if s.store == nil {
		return nil, errors.New("embyaudit: store is nil")
	}
	report, err := s.store.GetLatestEmbyAuditReport()
	if err != nil {
		return nil, err
	}
	if report == nil {
		return nil, errors.New("embyaudit: no analysis report found; please run media library AI analysis first")
	}
	if !req.DryRun && s.emby == nil {
		return nil, errors.New("embyaudit: emby client is not configured")
	}

	itemSet := toStringSet(req.ItemIDs)
	groupSet := toStringSet(req.GroupKeys)
	selectAll := len(itemSet) == 0 && len(groupSet) == 0

	res := &ApplyEducationTagsResult{
		DryRun: req.DryRun,
		Items:  []EducationTagOutcome{},
	}

	type tagWorkItem struct {
		outIdx int
		itemID string
		title  string
		tags   []string
	}
	var work []tagWorkItem

	for gi := range report.EducationGroups {
		grp := &report.EducationGroups[gi]
		groupMatched := selectAll || containsInSet(groupSet, grp.GroupKey)
		for ii := range grp.Items {
			it := &grp.Items[ii]
			if !groupMatched && !containsInSet(itemSet, it.EmbyItemID) {
				continue
			}
			if req.UntaggedOnly && !it.MissingTags {
				continue
			}
			tags := append([]string(nil), it.SuggestedTags...)
			if len(req.CustomTags) > 0 {
				tags = append(tags, req.CustomTags...)
			}
			tags = dedupeStrings(tags)
			if len(tags) == 0 {
				res.Skipped++
				res.Items = append(res.Items, EducationTagOutcome{
					EmbyItemID: it.EmbyItemID,
					Title:      it.Title,
					Status:     "skipped",
					Message:    "无可写入的推荐标签",
				})
				continue
			}

			res.Total++
			if req.DryRun {
				res.Applied++
				res.Items = append(res.Items, EducationTagOutcome{
					EmbyItemID: it.EmbyItemID,
					Title:      it.Title,
					Tags:       tags,
					Status:     "dry_run",
					Message:    "演练预览：将写入以上媒体标签",
				})
				continue
			}

			outIdx := len(res.Items)
			res.Items = append(res.Items, EducationTagOutcome{})
			work = append(work, tagWorkItem{
				outIdx: outIdx,
				itemID: it.EmbyItemID,
				title:  it.Title,
				tags:   tags,
			})
		}
	}

	if len(work) == 0 {
		return res, nil
	}

	type tagWorkResult struct {
		merged []string
		err    error
	}
	workResults := make([]tagWorkResult, len(work))
	workers := applyEducationTagWorkers
	if len(work) < workers {
		workers = len(work)
	}
	jobs := make(chan int, len(work))
	for idx := range work {
		jobs <- idx
	}
	close(jobs)

	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for idx := range jobs {
				if cErr := ctx.Err(); cErr != nil {
					workResults[idx] = tagWorkResult{err: cErr}
					continue
				}
				wItem := work[idx]
				merged, tagErr := s.emby.AddItemTags(ctx, wItem.itemID, wItem.tags)
				workResults[idx] = tagWorkResult{merged: merged, err: tagErr}
			}
		}()
	}
	wg.Wait()

	tagUpdates := make(map[string][]string, len(work))
	for idx, wItem := range work {
		wr := workResults[idx]
		if wr.err != nil {
			res.Failed++
			res.Items[wItem.outIdx] = EducationTagOutcome{
				EmbyItemID: wItem.itemID,
				Title:      wItem.title,
				Tags:       wItem.tags,
				Status:     "failed",
				Message:    wr.err.Error(),
			}
			continue
		}
		tagUpdates[wItem.itemID] = wr.merged

		res.Applied++
		res.Items[wItem.outIdx] = EducationTagOutcome{
			EmbyItemID: wItem.itemID,
			Title:      wItem.title,
			Tags:       wr.merged,
			Status:     "applied",
			Message:    "已写入媒体标签",
		}
	}

	if len(tagUpdates) > 0 {
		_ = s.store.BatchUpdateEmbyItemTags(tagUpdates)
		s.patchLatestReport(func(latest *model.EmbyAuditReport) bool {
			changed := false
			for gi := range latest.EducationGroups {
				for ii := range latest.EducationGroups[gi].Items {
					it := &latest.EducationGroups[gi].Items[ii]
					if merged, ok := tagUpdates[it.EmbyItemID]; ok {
						it.ExistingTags = merged
						it.MissingTags = false
						it.TagApplied = true
						changed = true
					}
				}
			}
			if changed {
				recalcEducationCounts(latest)
			}
			return changed
		})
	}
	return res, nil
}

// OrganizeEducationResources safely organizes educational resource files on disk into
// <education_root>/<subject>/<normalized_title>/<filename> with Dry-Run preview and SQLite backup.
func (s *Service) OrganizeEducationResources(ctx context.Context, req OrganizeEducationRequest) (*OrganizeEducationResult, error) {
	if s.store == nil {
		return nil, errors.New("embyaudit: store is nil")
	}
	if !s.orgMu.TryLock() {
		return nil, errors.New("embyaudit: education organize run is already in progress")
	}
	defer s.orgMu.Unlock()

	report, err := s.store.GetLatestEmbyAuditReport()
	if err != nil {
		return nil, err
	}
	if report == nil {
		return nil, errors.New("embyaudit: no analysis report found; please run media library AI analysis first")
	}

	cfg := s.getConfig()
	dryRun := req.DryRun || cfg.Organizer.DryRun

	eduRoot := strings.TrimSpace(req.TargetDir)
	if eduRoot == "" {
		eduRoot = resolveEducationRoot(cfg.Organizer)
	}
	if eduRoot == "" {
		return nil, errors.New("embyaudit: organizer.education_path is not configured")
	}
	eduRoot = filepath.Clean(eduRoot)

	// Guard against organizing outside configured education_path when TargetDir override is supplied.
	if strings.TrimSpace(req.TargetDir) != "" {
		allowed := resolveEducationRoot(cfg.Organizer)
		if allowed != "" && filepath.Clean(allowed) != eduRoot && !organizer.IsPathInside(allowed, eduRoot) {
			return nil, fmt.Errorf("embyaudit: target_dir %q must be inside configured education_path %q", eduRoot, allowed)
		}
	}

	runID := newAuditRunID()
	res := &OrganizeEducationResult{
		RunID:         runID,
		DryRun:        dryRun,
		EducationRoot: eduRoot,
		Items:         []EducationOrganizeItem{},
	}

	// Mandatory SQLite consistent backup before real disk operations.
	if !dryRun && strings.TrimSpace(cfg.Server.DataDir) != "" {
		auditBase := filepath.Join(cfg.Server.DataDir, "backups", "education-organize")
		retain := cfg.Organizer.BackupRetainCount
		if retain <= 0 {
			retain = 3
		}
		bp, bErr := s.store.BackupConsistent(ctx, auditBase, runID, retain)
		if bErr != nil {
			return nil, fmt.Errorf("embyaudit: pre-organize SQLite backup failed (aborted safely): %w", bErr)
		}
		res.BackupPath = bp
	}

	itemSet := toStringSet(req.ItemIDs)
	groupSet := toStringSet(req.GroupKeys)
	selectAll := len(itemSet) == 0 && len(groupSet) == 0

	transferMode := strings.TrimSpace(cfg.Organizer.TransferMode)
	if transferMode == "" {
		transferMode = "hardlink"
	}
	protectSource := !strings.EqualFold(transferMode, "move")
	quarantineSubdir := strings.TrimSpace(cfg.Organizer.QuarantineDir)
	if quarantineSubdir == "" {
		quarantineSubdir = ".ai-organize-quarantine"
	}

	sidecarCache := organizer.NewSidecarCache()
	pendingRecords := make([]*model.OrganizeRecord, 0, eduOrganizeRecordBatchCap)
	flushRecords := func() {
		if len(pendingRecords) == 0 {
			return
		}
		_ = s.store.AddOrganizeRecordsBatch(pendingRecords)
		pendingRecords = pendingRecords[:0]
	}
	addRecord := func(rec *model.OrganizeRecord) {
		pendingRecords = append(pendingRecords, rec)
		if len(pendingRecords) >= eduOrganizeRecordBatchCap {
			flushRecords()
		}
	}
	defer flushRecords()

	organizedItemIDs := make(map[string]struct{})
	plannedTargets := make(map[string]struct{})
	for gi := range report.EducationGroups {
		grp := &report.EducationGroups[gi]
		groupMatched := selectAll || containsInSet(groupSet, grp.GroupKey)
		safeSubject := ai.SanitizeFilename(grp.Subject)
		if safeSubject == "" {
			safeSubject = "其他教育"
		}
		safeTitle := ai.SanitizeFilename(grp.Title)
		if safeTitle == "" {
			safeTitle = "未命名教育专题"
		}
		groupDir := filepath.Join(eduRoot, safeSubject, safeTitle)

		for ii := range grp.Items {
			if ctx.Err() != nil {
				break
			}
			it := &grp.Items[ii]
			if !groupMatched && !containsInSet(itemSet, it.EmbyItemID) {
				continue
			}
			srcPath := strings.TrimSpace(it.Path)
			if srcPath == "" {
				res.Skipped++
				res.Items = append(res.Items, EducationOrganizeItem{
					EmbyItemID: it.EmbyItemID,
					GroupTitle: grp.Title,
					Subject:    grp.Subject,
					Status:     "skipped",
					Message:    "媒体库条目缺少本地路径信息",
				})
				continue
			}

			files, srcIsDir, listErr := collectEducationFilesWithInfo(srcPath, quarantineSubdir)
			if listErr != nil {
				res.Failed++
				res.Items = append(res.Items, EducationOrganizeItem{
					EmbyItemID: it.EmbyItemID,
					GroupTitle: grp.Title,
					Subject:    grp.Subject,
					SourcePath: srcPath,
					Status:     "failed",
					Message:    fmt.Sprintf("无法访问源路径: %v", listErr),
				})
				continue
			}
			if len(files) == 0 {
				res.Skipped++
				res.Items = append(res.Items, EducationOrganizeItem{
					EmbyItemID: it.EmbyItemID,
					GroupTitle: grp.Title,
					Subject:    grp.Subject,
					SourcePath: srcPath,
					Status:     "skipped",
					Message:    "源路径下未找到视频文件",
				})
				continue
			}

			itemOrganized := false
			cleanSrcPath := filepath.Clean(srcPath)
			for _, ef := range files {
				f := ef.path
				fsize := ef.size
				res.Scanned++
				dstName := filepath.Base(f)
				if srcIsDir {
					if rel, rErr := filepath.Rel(cleanSrcPath, f); rErr == nil && rel != "" && !strings.HasPrefix(rel, "..") && strings.ContainsRune(rel, filepath.Separator) {
						// Preserve nested chapter/section subfolder cleanly inside the title-organized group directory.
						subDir := ai.SanitizeFilename(filepath.Base(filepath.Dir(f)))
						if subDir != "" {
							dstName = filepath.Join(subDir, filepath.Base(f))
						}
					}
				}
				dstFile := filepath.Join(groupDir, dstName)
				dstFile = filepath.Clean(dstFile)
				if _, dup := plannedTargets[dstFile]; dup {
					parentHint := ai.SanitizeFilename(filepath.Base(filepath.Dir(f)))
					if parentHint != "" && parentHint != safeTitle {
						dstFile = filepath.Clean(filepath.Join(groupDir, parentHint+" - "+filepath.Base(f)))
					}
				}
				plannedTargets[dstFile] = struct{}{}
				if !organizer.IsPathInside(eduRoot, dstFile) {
					res.Failed++
					res.Items = append(res.Items, EducationOrganizeItem{
						EmbyItemID: it.EmbyItemID,
						GroupTitle: grp.Title,
						Subject:    grp.Subject,
						SourcePath: f,
						TargetPath: dstFile,
						Mode:       transferMode,
						Status:     "failed",
						Message:    "目标路径越界，已拒绝操作",
					})
					continue
				}
				if filepath.Clean(f) == dstFile {
					res.Skipped++
					res.Items = append(res.Items, EducationOrganizeItem{
						EmbyItemID: it.EmbyItemID,
						GroupTitle: grp.Title,
						Subject:    grp.Subject,
						SourcePath: f,
						TargetPath: dstFile,
						Mode:       transferMode,
						Status:     "skipped",
						Message:    "已在目标标题整理目录中",
					})
					continue
				}

				if dryRun {
					res.Organized++
					res.Items = append(res.Items, EducationOrganizeItem{
						EmbyItemID: it.EmbyItemID,
						GroupTitle: grp.Title,
						Subject:    grp.Subject,
						SourcePath: f,
						TargetPath: dstFile,
						Mode:       transferMode,
						Status:     "dry_run",
						Message:    "演练预览：按标题归入独立教育目录",
					})
					continue
				}

				actualMode, status, tErr := organizer.TransferFile(f, dstFile, transferMode, protectSource)
				if tErr != nil {
					res.Failed++
					res.Items = append(res.Items, EducationOrganizeItem{
						EmbyItemID: it.EmbyItemID,
						GroupTitle: grp.Title,
						Subject:    grp.Subject,
						SourcePath: f,
						TargetPath: dstFile,
						Mode:       transferMode,
						Status:     "failed",
						Message:    tErr.Error(),
					})
					addRecord(&model.OrganizeRecord{
						RunID:        runID,
						SourceType:   "education_organize",
						SourcePath:   f,
						TargetPath:   dstFile,
						TransferMode: transferMode,
						MediaType:    model.MediaTypeOther,
						Title:        grp.Title,
						SecondaryCat: grp.Subject,
						Status:       "failed",
						Message:      tErr.Error(),
						FileSize:     fsize,
						CreatedAt:    time.Now(),
					})
					continue
				}

				sidecarMode := actualMode
				if sidecarMode == "exists" || sidecarMode == "" {
					sidecarMode = transferMode
				}
				_, _ = organizer.TransferSidecarsCached(f, dstFile, sidecarMode, protectSource, sidecarCache)

				msg := "已按标题整理至独立教育目录"
				if status == "skipped" {
					msg = "目标已存在相同文件"
					res.Skipped++
				} else {
					res.Organized++
					itemOrganized = true
				}
				res.Items = append(res.Items, EducationOrganizeItem{
					EmbyItemID: it.EmbyItemID,
					GroupTitle: grp.Title,
					Subject:    grp.Subject,
					SourcePath: f,
					TargetPath: dstFile,
					Mode:       actualMode,
					Status:     status,
					Message:    msg,
				})
				rec := &model.OrganizeRecord{
					RunID:        runID,
					SourceType:   "education_organize",
					SourcePath:   f,
					TargetPath:   dstFile,
					TransferMode: actualMode,
					MediaType:    model.MediaTypeOther,
					Title:        grp.Title,
					SecondaryCat: grp.Subject,
					Status:       status,
					Message:      msg,
					FileSize:     fsize,
					CreatedAt:    time.Now(),
				}
				addRecord(rec)
				if status == "success" {
					lessonTitle := strings.TrimSuffix(filepath.Base(dstFile), filepath.Ext(dstFile))
					if strings.TrimSpace(lessonTitle) == "" {
						lessonTitle = grp.Title
					}
					recCopy := *rec
					recCopy.Title = lessonTitle
					s.notifyMediaIndexed(ctx, recCopy, model.AIAnalysisResult{
						IsMedia:           true,
						MediaType:         model.MediaTypeOther,
						Title:             lessonTitle,
						SecondaryCategory: grp.Subject,
					})
				}
			}

			if itemOrganized {
				organizedItemIDs[it.EmbyItemID] = struct{}{}
			}
		}
	}

	flushRecords()
	if len(organizedItemIDs) > 0 {
		s.patchLatestReport(func(latest *model.EmbyAuditReport) bool {
			changed := false
			for gi := range latest.EducationGroups {
				for ii := range latest.EducationGroups[gi].Items {
					it := &latest.EducationGroups[gi].Items[ii]
					if _, ok := organizedItemIDs[it.EmbyItemID]; ok {
						it.Organized = true
						changed = true
					}
				}
			}
			return changed
		})
	}
	if !dryRun && res.Organized > 0 && s.emby != nil && ((cfg.Emby.Enabled && cfg.Emby.AutoRefresh) || cfg.Media.Enabled) {
		if err := s.emby.RefreshLibrary(ctx); err == nil {
			res.EmbyRefreshed = true
		}
	}
	return res, nil
}

// --- Helpers ---

var (
	reNonMediaExtraTitle = regexp.MustCompile(`(?i)(?:^|[\s._\-\[\(（【])(?:creditless|ncop\d*|nced\d*|trailer|sample|extras|bonus|pv\d*|cm\d*|featurettes?)(?:$|[\s._\-\]\)）】])|(?:花絮|预告片|特典|宣传片|样片)`)
)

func isNonMediaExtraTitle(name string) bool {
	return reNonMediaExtraTitle.MatchString(strings.TrimSpace(name))
}

// parseSxxExxCode parses "S<season>E<episode>" (case-insensitive, trimmed) without regex allocations.
func parseSxxExxCode(code string) (int, int, bool) {
	s := strings.TrimSpace(code)
	if len(s) < 4 {
		return 0, 0, false
	}
	if s[0] != 'S' && s[0] != 's' {
		return 0, 0, false
	}
	i := 1
	snStart := i
	sn := 0
	for i < len(s) && s[i] >= '0' && s[i] <= '9' {
		if sn > 100000000 {
			return 0, 0, false
		}
		sn = sn*10 + int(s[i]-'0')
		i++
	}
	if i == snStart || i >= len(s) || (s[i] != 'E' && s[i] != 'e') {
		return 0, 0, false
	}
	i++
	epStart := i
	ep := 0
	for i < len(s) && s[i] >= '0' && s[i] <= '9' {
		if ep > 100000000 {
			return 0, 0, false
		}
		ep = ep*10 + int(s[i]-'0')
		i++
	}
	if i == epStart || i != len(s) || ep <= 0 {
		return 0, 0, false
	}
	return sn, ep, true
}

func parseEmbyEpisodesBySeason(codes []string) map[int]map[int]struct{} {
	out := make(map[int]map[int]struct{})
	for _, code := range codes {
		sn, ep, ok := parseSxxExxCode(code)
		if !ok {
			continue
		}
		epSet := out[sn]
		if epSet == nil {
			epSet = make(map[int]struct{})
			out[sn] = epSet
		}
		epSet[ep] = struct{}{}
	}
	return out
}

func summarizeEpisodeCodes(codes []string) string {
	if len(codes) == 0 {
		return ""
	}
	return summarizeEpisodeCodesFromMap(parseEmbyEpisodesBySeason(codes))
}

func summarizeEpisodeCodesFromMap(bySeason map[int]map[int]struct{}) string {
	if len(bySeason) == 0 {
		return ""
	}
	seasons := make([]int, 0, len(bySeason))
	for sn := range bySeason {
		if sn > 0 {
			seasons = append(seasons, sn)
		}
	}
	if len(seasons) == 0 {
		return ""
	}
	sort.Ints(seasons)
	parts := make([]string, 0, len(seasons))
	for _, sn := range seasons {
		eps := sortedSetKeys(bySeason[sn])
		parts = append(parts, fmt.Sprintf("S%02d:%s(%d集)", sn, compactIntRanges(eps), len(eps)))
	}
	return strings.Join(parts, "; ")
}

func compactIntRanges(nums []int) string {
	if len(nums) == 0 {
		return ""
	}
	sorted := nums
	if !sort.IntsAreSorted(nums) {
		sorted = append([]int(nil), nums...)
		sort.Ints(sorted)
	}
	var ranges []string
	start, prev := sorted[0], sorted[0]
	for _, n := range sorted[1:] {
		if n == prev {
			continue
		}
		if n == prev+1 {
			prev = n
			continue
		}
		ranges = append(ranges, formatRangeToken(start, prev))
		start, prev = n, n
	}
	ranges = append(ranges, formatRangeToken(start, prev))
	return strings.Join(ranges, ", ")
}

func formatRangeToken(a, b int) string {
	if a == b {
		return fmt.Sprintf("E%02d", a)
	}
	return fmt.Sprintf("E%02d-E%02d", a, b)
}

func formatSeasonGapSummary(season int, existingCount int, missing []int, expected int, missingFull bool) string {
	if missingFull {
		if expected > 0 {
			return fmt.Sprintf("S%02d 全季缺失（共 %d 集）", season, expected)
		}
		return fmt.Sprintf("S%02d 暂无剧集", season)
	}
	if expected > 0 {
		return fmt.Sprintf("S%02d 缺 %s（已有 %d/%d 集）", season, compactIntRanges(missing), existingCount, expected)
	}
	return fmt.Sprintf("S%02d 缺 %s", season, compactIntRanges(missing))
}

func formatShortSeasonEpisodes(season int, missing []int) string {
	if len(missing) == 0 {
		return fmt.Sprintf("S%02d 全季", season)
	}
	return fmt.Sprintf("S%02d %s", season, compactIntRanges(missing))
}

func isSeasonAired(airDate string, today time.Time) bool {
	s := strings.TrimSpace(airDate)
	if s == "" {
		return false
	}
	t, err := time.Parse("2006-01-02", s)
	if err != nil {
		return false
	}
	return !t.After(today)
}

func isOutlierMaxEpisode(maxLocal, localCount int) bool {
	return (maxLocal > 300 && localCount*10 < maxLocal) || (maxLocal > 2000 && localCount*4 < maxLocal)
}

func maxIntInSet(m map[int]struct{}) int {
	mx := 0
	for k := range m {
		if k > mx {
			mx = k
		}
	}
	return mx
}

func sortedSetKeys(m map[int]struct{}) []int {
	if len(m) == 0 {
		return nil
	}
	out := make([]int, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Ints(out)
	return out
}

func hasPartialSeasonGap(gaps []model.EmbySeasonGap) bool {
	for _, g := range gaps {
		if !g.MissingFull && len(g.MissingEpisodes) > 0 {
			return true
		}
	}
	return false
}

func pickPrimaryMissingSeason(gaps []model.EmbySeasonGap) *model.EmbySeasonGap {
	if len(gaps) == 0 {
		return nil
	}
	// Prefer a partially downloaded season first, else the earliest missing season.
	for i := range gaps {
		if !gaps[i].MissingFull && len(gaps[i].MissingEpisodes) > 0 {
			return &gaps[i]
		}
	}
	return &gaps[0]
}

func formatAnalysisSource(sources map[string]struct{}) string {
	_, hasTMDB := sources["tmdb"]
	_, hasAI := sources["ai"]
	switch {
	case hasTMDB && hasAI:
		return "tmdb+ai"
	case hasTMDB:
		return "tmdb"
	case hasAI:
		return "ai"
	default:
		return "gap_detect"
	}
}

type activeSubIndex struct {
	subs        []model.Subscription
	byTMDB      map[string][]int
	byNormTitle map[string][]int
}

func buildActiveSubIndex(subs []model.Subscription) *activeSubIndex {
	if len(subs) == 0 {
		return nil
	}
	idx := &activeSubIndex{
		subs:        subs,
		byTMDB:      make(map[string][]int, len(subs)),
		byNormTitle: make(map[string][]int, len(subs)),
	}
	for i := range subs {
		sub := &subs[i]
		if sub.State != "" && sub.State != "active" {
			continue
		}
		if sub.MediaType == model.MediaTypeMovie {
			continue
		}
		if sub.TMDBID != "" {
			idx.byTMDB[sub.TMDBID] = append(idx.byTMDB[sub.TMDBID], i)
		}
		sn := ai.NormalizeTitle(sub.Title)
		if sn != "" {
			idx.byNormTitle[sn] = append(idx.byNormTitle[sn], i)
		}
		so := ai.NormalizeTitle(sub.OriginalTitle)
		if so != "" && so != sn {
			idx.byNormTitle[so] = append(idx.byNormTitle[so], i)
		}
	}
	return idx
}

func matchActiveSubscription(it model.EmbyItem, tmdbID string, gaps []model.EmbySeasonGap, subs []model.Subscription) *model.Subscription {
	return matchActiveSubscriptionWithIndex(it, tmdbID, gaps, buildActiveSubIndex(subs))
}

func matchActiveSubscriptionWithIndex(it model.EmbyItem, tmdbID string, gaps []model.EmbySeasonGap, idx *activeSubIndex) *model.Subscription {
	if idx == nil || len(idx.subs) == 0 {
		return nil
	}
	var missingSeasons map[int]struct{}
	if len(gaps) > 4 {
		missingSeasons = make(map[int]struct{}, len(gaps))
		for _, g := range gaps {
			missingSeasons[g.Season] = struct{}{}
		}
	}
	seasonMatches := func(season int) bool {
		if season <= 0 {
			return true
		}
		if missingSeasons != nil {
			_, ok := missingSeasons[season]
			return ok
		}
		for _, g := range gaps {
			if g.Season == season {
				return true
			}
		}
		return false
	}

	bestIdx := -1
	consider := func(indices []int) {
		for _, i := range indices {
			if bestIdx >= 0 && i >= bestIdx {
				break
			}
			if seasonMatches(idx.subs[i].Season) {
				bestIdx = i
				break
			}
		}
	}

	if tmdbID != "" {
		consider(idx.byTMDB[tmdbID])
	}
	nName := ai.NormalizeTitle(it.Name)
	if nName != "" {
		consider(idx.byNormTitle[nName])
	}
	nOrig := ai.NormalizeTitle(it.OrigTitle)
	if nOrig != "" && nOrig != nName {
		consider(idx.byNormTitle[nOrig])
	}
	if bestIdx < 0 {
		return nil
	}
	return &idx.subs[bestIdx]
}

type existingSubIndex struct {
	subs        []model.Subscription
	byID        map[int64]int
	byTMDB      map[string][]int
	byNormTitle map[string][]int
}

func buildExistingSubIndex(subs []model.Subscription) *existingSubIndex {
	idx := &existingSubIndex{
		subs:        subs,
		byID:        make(map[int64]int, len(subs)),
		byTMDB:      make(map[string][]int, len(subs)),
		byNormTitle: make(map[string][]int, len(subs)),
	}
	for i := range subs {
		idx.indexAt(i)
	}
	return idx
}

func (idx *existingSubIndex) indexAt(i int) {
	sub := &idx.subs[i]
	if sub.ID > 0 {
		idx.byID[sub.ID] = i
	}
	if sub.MediaType == model.MediaTypeMovie {
		return
	}
	if sub.TMDBID != "" {
		idx.byTMDB[sub.TMDBID] = append(idx.byTMDB[sub.TMDBID], i)
	}
	sn := ai.NormalizeTitle(sub.Title)
	if sn != "" {
		idx.byNormTitle[sn] = append(idx.byNormTitle[sn], i)
	}
	so := ai.NormalizeTitle(sub.OriginalTitle)
	if so != "" && so != sn {
		idx.byNormTitle[so] = append(idx.byNormTitle[so], i)
	}
}

func (idx *existingSubIndex) find(title, origTitle, tmdbID string, season int) *model.Subscription {
	if idx == nil || len(idx.subs) == 0 {
		return nil
	}
	bestIdx := -1
	consider := func(indices []int) {
		for _, i := range indices {
			if bestIdx >= 0 && i >= bestIdx {
				break
			}
			if idx.subs[i].MediaType != model.MediaTypeMovie && idx.subs[i].Season == season {
				bestIdx = i
				break
			}
		}
	}
	if tmdbID != "" {
		consider(idx.byTMDB[tmdbID])
	}
	nTitle := ai.NormalizeTitle(title)
	if nTitle != "" {
		consider(idx.byNormTitle[nTitle])
	}
	nOrig := ai.NormalizeTitle(origTitle)
	if nOrig != "" && nOrig != nTitle {
		consider(idx.byNormTitle[nOrig])
	}
	if bestIdx < 0 {
		return nil
	}
	cp := idx.subs[bestIdx]
	return &cp
}

func (idx *existingSubIndex) upsert(sub model.Subscription) {
	if idx == nil {
		return
	}
	if sub.ID > 0 {
		if pos, ok := idx.byID[sub.ID]; ok {
			oldTMDB := idx.subs[pos].TMDBID
			idx.subs[pos] = sub
			if oldTMDB == "" && sub.TMDBID != "" && sub.MediaType != model.MediaTypeMovie {
				idx.byTMDB[sub.TMDBID] = insertSortedUniqueInt(idx.byTMDB[sub.TMDBID], pos)
			}
			return
		}
	}
	pos := len(idx.subs)
	idx.subs = append(idx.subs, sub)
	idx.indexAt(pos)
}

func insertSortedUniqueInt(slice []int, val int) []int {
	i := sort.SearchInts(slice, val)
	if i < len(slice) && slice[i] == val {
		return slice
	}
	slice = append(slice, 0)
	copy(slice[i+1:], slice[i:])
	slice[i] = val
	return slice
}

func findExistingSubscriptionInList(subs []model.Subscription, title, origTitle, tmdbID string, season int) *model.Subscription {
	return buildExistingSubIndex(subs).find(title, origTitle, tmdbID, season)
}

func (s *Service) findExistingSubscriptionForSeason(title, origTitle, tmdbID string, season int) *model.Subscription {
	if s.sub == nil {
		return nil
	}
	subs, err := s.sub.List("")
	if err != nil {
		return nil
	}
	return findExistingSubscriptionInList(subs, title, origTitle, tmdbID, season)
}

func buildAuditMTeamKeywords(sub model.Subscription) []string {
	var out []string
	add := func(s string) {
		s = strings.TrimSpace(s)
		if s == "" {
			return
		}
		for _, prev := range out {
			if strings.EqualFold(prev, s) {
				return
			}
		}
		out = append(out, s)
	}
	base := strings.TrimSpace(sub.SearchKeyword)
	if base == "" {
		base = strings.TrimSpace(sub.Title)
	}
	if base != "" {
		if sub.Season > 0 {
			add(fmt.Sprintf("%s S%02d", base, sub.Season))
		}
		add(base)
	}
	if orig := strings.TrimSpace(sub.OriginalTitle); orig != "" {
		if sub.Season > 0 {
			add(fmt.Sprintf("%s S%02d", orig, sub.Season))
		}
		add(orig)
	}
	return out
}

func toAuditCandidates(matched []model.MTeamTorrent, missingEps []int, season int) []model.EmbyMTeamCandidate {
	limit := len(matched)
	if limit > 5 {
		limit = 5
	}
	missingSet := make(map[int]struct{}, len(missingEps))
	for _, ep := range missingEps {
		missingSet[ep] = struct{}{}
	}

	out := make([]model.EmbyMTeamCandidate, 0, limit)
	for i := 0; i < limit; i++ {
		t := matched[i]
		se := subscribe.ParseTorrentSeasonEpisodes(t.Title, t.SmallDescr)
		var covered []int
		if len(missingSet) > 0 && len(se.Episodes) > 0 {
			for _, ep := range se.Episodes {
				if _, ok := missingSet[ep]; ok {
					covered = append(covered, ep)
				}
			}
		}
		note := ""
		switch {
		case se.IsSeasonPack && len(se.Episodes) == 0:
			note = fmt.Sprintf("S%02d 全季包", season)
		case len(covered) > 0:
			note = "覆盖缺失 " + compactIntRanges(covered)
		case se.IsSeasonPack:
			note = fmt.Sprintf("S%02d 合集包", season)
		default:
			note = fmt.Sprintf("匹配 S%02d", season)
		}
		out = append(out, model.EmbyMTeamCandidate{
			TorrentID:       t.ID,
			Title:           t.Title,
			SmallDescr:      t.SmallDescr,
			Size:            t.Size,
			Seeders:         t.Seeders,
			Leechers:        t.Leechers,
			Discount:        t.Discount,
			Free:            t.Free,
			DoubleFree:      t.DoubleFree,
			HR:              t.HR,
			PageURL:         t.PageURL,
			CoveredEpisodes: covered,
			IsSeasonPack:    se.IsSeasonPack,
			MatchNote:       note,
		})
	}
	return out
}

func formatMTeamAvailabilityMsg(matched []model.MTeamTorrent) string {
	freeCount := 0
	for _, t := range matched {
		if t.Free || t.DoubleFree {
			freeCount++
		}
	}
	if freeCount > 0 {
		return fmt.Sprintf("馒头找到 %d 个可用种子（含 %d 个 Free）", len(matched), freeCount)
	}
	return fmt.Sprintf("馒头找到 %d 个可用种子", len(matched))
}

func buildEducationItem(it model.EmbyItem, cls ai.LibraryAuditClassification, eduRoot string) model.EmbyEducationItem {
	var bySeason map[int]map[int]struct{}
	if len(it.Episodes) > 0 {
		bySeason = parseEmbyEpisodesBySeason(it.Episodes)
	}
	return buildEducationItemWithParsed(it, cls, eduRoot, bySeason)
}

func buildEducationItemWithParsed(it model.EmbyItem, cls ai.LibraryAuditClassification, eduRoot string, bySeason map[int]map[int]struct{}) model.EmbyEducationItem {
	subject := strings.TrimSpace(cls.EducationSubject)
	if subject == "" {
		subject = ai.InferEducationSubject(it.Name + " " + it.LibraryName + " " + it.Path)
	}
	stage := strings.TrimSpace(cls.EducationStage)
	if stage == "" {
		stage = ai.InferEducationStage(it.Name + " " + it.LibraryName + " " + it.Path)
	}
	normTitle := strings.TrimSpace(cls.EducationGroupTitle)
	if normTitle == "" {
		normTitle = ai.NormalizeEducationTitle(it.Name, extractSafeFolderName(it))
	}
	suggestedTags := cls.SuggestedTags
	if len(suggestedTags) == 0 {
		suggestedTags = ai.BuildEducationSuggestedTags(subject, stage, normTitle)
	}
	suggestedFolder := filepath.ToSlash(filepath.Join(ai.SanitizeFilename(subject), ai.SanitizeFilename(normTitle)))
	targetPath := ""
	if eduRoot != "" {
		targetPath = filepath.Join(eduRoot, ai.SanitizeFilename(subject), ai.SanitizeFilename(normTitle))
	}

	// Check internal episode gaps for series-type educational collections using pre-parsed episodes.
	var missingEps []int
	if len(bySeason) > 0 {
		for _, epSet := range bySeason {
			mx := maxIntInSet(epSet)
			if mx > 500 || (mx > 100 && len(epSet)*10 < mx) {
				continue
			}
			for ep := 1; ep <= mx; ep++ {
				if _, ok := epSet[ep]; !ok {
					missingEps = append(missingEps, ep)
				}
			}
		}
		sort.Ints(missingEps)
	}

	return model.EmbyEducationItem{
		EmbyItemID:      it.ID,
		Title:           it.Name,
		OriginalTitle:   it.OrigTitle,
		ItemType:        it.ItemType,
		Year:            it.Year,
		LibraryName:     it.LibraryName,
		Path:            it.Path,
		ExistingTags:    append([]string(nil), it.Tags...),
		MissingTags:     len(it.Tags) == 0,
		EpisodeCount:    len(it.Episodes),
		MissingEpisodes: missingEps,
		Subject:         subject,
		Stage:           stage,
		NormalizedTitle: normTitle,
		SuggestedTags:   suggestedTags,
		SuggestedFolder: suggestedFolder,
		TargetPath:      targetPath,
		DetectMethod:    cls.DetectMethod,
		Confidence:      cls.Confidence,
		Reason:          cls.Reason,
	}
}

type eduItemWithLesson struct {
	item   model.EmbyEducationItem
	lesson int
}

func buildEducationGroups(items []model.EmbyEducationItem) []model.EmbyEducationGroup {
	if len(items) == 0 {
		return []model.EmbyEducationGroup{}
	}
	byKey := make(map[string]*model.EmbyEducationGroup)
	var keys []string

	for _, it := range items {
		normKey := ai.NormalizeTitle(it.NormalizedTitle)
		if normKey == "" {
			normKey = ai.NormalizeTitle(it.Title)
		}
		if normKey == "" {
			normKey = it.EmbyItemID
		}
		grp, ok := byKey[normKey]
		if !ok {
			grp = &model.EmbyEducationGroup{
				GroupKey:        normKey,
				Title:           it.NormalizedTitle,
				Subject:         it.Subject,
				Stage:           it.Stage,
				SuggestedTags:   append([]string(nil), it.SuggestedTags...),
				SuggestedFolder: it.SuggestedFolder,
			}
			byKey[normKey] = grp
			keys = append(keys, normKey)
		}
		grp.Items = append(grp.Items, it)
		grp.ItemCount++
		if it.EpisodeCount > 0 {
			grp.EpisodeCount += it.EpisodeCount
		} else {
			grp.EpisodeCount++
		}
		if it.MissingTags {
			grp.MissingTagCount++
		}
	}

	groups := make([]model.EmbyEducationGroup, 0, len(keys))
	for _, k := range keys {
		grp := byKey[k]
		// Precompute ExtractLessonNumber once per item before sort and reuse for gap detection.
		decorated := make([]eduItemWithLesson, len(grp.Items))
		for i, it := range grp.Items {
			decorated[i] = eduItemWithLesson{
				item:   it,
				lesson: ai.ExtractLessonNumber(it.Title),
			}
		}
		sort.SliceStable(decorated, func(i, j int) bool {
			li, lj := decorated[i].lesson, decorated[j].lesson
			if li > 0 && lj > 0 && li != lj {
				return li < lj
			}
			return decorated[i].item.Title < decorated[j].item.Title
		})
		for i := range decorated {
			grp.Items[i] = decorated[i].item
		}
		grp.MissingSummary = detectEducationGroupGapSummaryWithLessons(decorated)
		groups = append(groups, *grp)
	}

	// Sort groups: untagged first, then larger groups, then by subject & title.
	sort.SliceStable(groups, func(i, j int) bool {
		if (groups[i].MissingTagCount > 0) != (groups[j].MissingTagCount > 0) {
			return groups[i].MissingTagCount > 0
		}
		if groups[i].Subject != groups[j].Subject {
			return groups[i].Subject < groups[j].Subject
		}
		if groups[i].ItemCount != groups[j].ItemCount {
			return groups[i].ItemCount > groups[j].ItemCount
		}
		return groups[i].Title < groups[j].Title
	})
	return groups
}

func detectEducationGroupGapSummary(items []model.EmbyEducationItem) string {
	decorated := make([]eduItemWithLesson, len(items))
	for i, it := range items {
		decorated[i] = eduItemWithLesson{
			item:   it,
			lesson: ai.ExtractLessonNumber(it.Title),
		}
	}
	return detectEducationGroupGapSummaryWithLessons(decorated)
}

func detectEducationGroupGapSummaryWithLessons(decorated []eduItemWithLesson) string {
	lessonSet := make(map[int]struct{}, len(decorated))
	var seriesMissing []int
	for _, d := range decorated {
		if d.lesson > 0 {
			lessonSet[d.lesson] = struct{}{}
		}
		seriesMissing = append(seriesMissing, d.item.MissingEpisodes...)
	}
	if len(lessonSet) >= 2 {
		mx := maxIntInSet(lessonSet)
		if mx <= 500 {
			var missing []int
			for i := 1; i <= mx; i++ {
				if _, ok := lessonSet[i]; !ok {
					missing = append(missing, i)
				}
			}
			if len(missing) > 0 && len(missing) <= 30 {
				return fmt.Sprintf("课程编号可能缺少 %s（已有 %d/%d 讲）", compactIntRanges(missing), len(lessonSet), mx)
			}
		}
	}
	if len(seriesMissing) > 0 {
		return "集数内部可能缺少 " + compactIntRanges(seriesMissing)
	}
	return ""
}

func recalcEducationCounts(report *model.EmbyAuditReport) {
	if report == nil {
		return
	}
	untagged := 0
	for i := range report.EducationGroups {
		grpUntagged := 0
		for _, it := range report.EducationGroups[i].Items {
			if it.MissingTags {
				grpUntagged++
				untagged++
			}
		}
		report.EducationGroups[i].MissingTagCount = grpUntagged
	}
	report.Summary.EducationUntagged = untagged
}

func extractSafeFolderName(it model.EmbyItem) string {
	p := strings.TrimSpace(it.Path)
	if p == "" {
		return ""
	}
	p = strings.ReplaceAll(p, "\\", "/")
	p = strings.TrimRight(p, "/")
	cur := p
	if organizer.IsVideoFile(filepath.Base(cur)) {
		cur = filepath.Dir(cur)
	}
	// Walk up past chapter/volume/generic subfolders (e.g. "第9章-...", "上册", "下册", "1教学视频")
	// to locate the true course/series directory name without escaping to filesystem root.
	for i := 0; i < 3; i++ {
		base := filepath.Base(cur)
		if base == "" || base == "." || base == "/" {
			return ""
		}
		if !ai.IsEducationSubfolder(base) {
			return base
		}
		parent := filepath.Dir(cur)
		parentBase := filepath.Base(parent)
		if parent == cur || parentBase == "" || parentBase == "." || parentBase == "/" ||
			strings.EqualFold(parentBase, "mnt") || strings.EqualFold(parentBase, "media") ||
			strings.EqualFold(parentBase, "data") || strings.EqualFold(parentBase, "教育") {
			return base
		}
		cur = parent
	}
	base := filepath.Base(cur)
	if base == "." || base == "/" {
		return ""
	}
	return base
}

func resolveEducationRoot(cfg config.OrganizerConfig) string {
	if p := strings.TrimSpace(cfg.EducationPath); p != "" {
		return filepath.Clean(p)
	}
	if tv := strings.TrimSpace(cfg.TVPath); tv != "" {
		return filepath.Join(filepath.Dir(filepath.Clean(tv)), "education")
	}
	return ""
}

type collectedEduFile struct {
	path string
	size int64
}

func collectEducationFilesWithInfo(srcPath, quarantineSubdir string) ([]collectedEduFile, bool, error) {
	fi, err := os.Stat(srcPath)
	if err != nil {
		return nil, false, err
	}
	if fi.Mode().IsRegular() {
		if organizer.IsVideoFile(srcPath) {
			return []collectedEduFile{{path: srcPath, size: fi.Size()}}, false, nil
		}
		return nil, false, nil
	}
	if !fi.IsDir() {
		return nil, false, nil
	}
	var files []collectedEduFile
	walkErr := filepath.WalkDir(srcPath, func(p string, d fs.DirEntry, wErr error) error {
		if wErr != nil {
			return nil
		}
		if d.IsDir() {
			if p != srcPath && (strings.HasPrefix(d.Name(), ".") || d.Name() == quarantineSubdir) {
				return filepath.SkipDir
			}
			return nil
		}
		if d.Type()&os.ModeSymlink != 0 {
			return nil
		}
		if strings.HasSuffix(strings.ToLower(d.Name()), ".partial") {
			return nil
		}
		if organizer.IsVideoFile(p) {
			var size int64
			if info, iErr := d.Info(); iErr == nil {
				size = info.Size()
			}
			files = append(files, collectedEduFile{path: p, size: size})
		}
		return nil
	})
	return files, true, walkErr
}

func collectEducationFiles(srcPath, quarantineSubdir string) ([]string, error) {
	items, _, err := collectEducationFilesWithInfo(srcPath, quarantineSubdir)
	if err != nil || len(items) == 0 {
		return nil, err
	}
	out := make([]string, len(items))
	for i, it := range items {
		out[i] = it.path
	}
	return out, nil
}

func hasPathSegment(p, seg string) bool {
	if p == "" || seg == "" || !strings.Contains(p, seg) {
		return false
	}
	for _, part := range strings.Split(filepath.ToSlash(filepath.Clean(p)), "/") {
		if part == seg {
			return true
		}
	}
	return false
}

func toStringSet(in []string) map[string]struct{} {
	out := make(map[string]struct{}, len(in))
	for _, s := range in {
		if t := strings.TrimSpace(s); t != "" {
			out[t] = struct{}{}
		}
	}
	return out
}

func containsInSet(set map[string]struct{}, val string) bool {
	_, ok := set[strings.TrimSpace(val)]
	return ok
}

func dedupeStrings(in []string) []string {
	seen := make(map[string]struct{}, len(in))
	out := make([]string, 0, len(in))
	for _, s := range in {
		s = strings.TrimSpace(s)
		if s == "" {
			continue
		}
		k := strings.ToLower(s)
		if _, dup := seen[k]; dup {
			continue
		}
		seen[k] = struct{}{}
		out = append(out, s)
	}
	return out
}

func sanitizeToken(s string) string {
	var b strings.Builder
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			b.WriteRune(r)
		}
	}
	if b.Len() == 0 {
		return "torrent"
	}
	return b.String()
}

func newAuditRunID() string {
	var b [4]byte
	_, _ = rand.Read(b[:])
	return fmt.Sprintf("audit-%s-%s", time.Now().UTC().Format("20060102-150405"), hex.EncodeToString(b[:]))
}

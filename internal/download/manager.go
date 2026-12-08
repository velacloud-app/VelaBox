package download

import (
	"context"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/base32"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"velabox/internal/applog"
	"velabox/internal/config"
	"velabox/internal/model"
	"velabox/internal/qb"
	"velabox/internal/store"
)

// SpaceGuardChecker reports whether the disk space guard circuit breaker is open for a path.
type SpaceGuardChecker interface {
	IsMountCircuitOpen(path string) bool
}

// ErrTorrentProtected is returned when attempting to delete a protected torrent without force=true.
var ErrTorrentProtected = errors.New("torrent is protected from deletion")

// ErrSpaceGuardCircuitOpen is returned when submitting a download is blocked because
// its target mount has tripped the disk space guard circuit breaker.
var ErrSpaceGuardCircuitOpen = errors.New("磁盘空间超过安全阈值且熔断保护已开启，已阻止提交下载任务")

// QBClient defines the minimal qBittorrent operations required by Manager.
// *qb.Client implements this interface directly.
type QBClient interface {
	GetVersion(ctx context.Context) (string, error)
	GetTransferInfo(ctx context.Context) (*qb.TransferInfo, error)
	ListTorrents(ctx context.Context, hashes []string, category string, tag string) ([]model.QBTorrent, error)
	GetTorrentFiles(ctx context.Context, hash string) ([]model.QBTorrentFile, error)
	AddTorrentURL(ctx context.Context, torrentURL string, opts qb.AddOptions) error
	AddTorrentFile(ctx context.Context, filename string, data []byte, opts qb.AddOptions) error
	PauseTorrents(ctx context.Context, hashes []string) error
	ResumeTorrents(ctx context.Context, hashes []string) error
	RecheckTorrents(ctx context.Context, hashes []string) error
	DeleteTorrents(ctx context.Context, hashes []string, deleteFiles bool) error
	SetDownloadLimit(ctx context.Context, hashes []string, limitBytesPerSec int64) error
	SetUploadLimit(ctx context.Context, hashes []string, limitBytesPerSec int64) error
	AddTags(ctx context.Context, hashes []string, tags []string) error
	RemoveTags(ctx context.Context, hashes []string, tags []string) error
	SetCategory(ctx context.Context, hashes []string, category string) error
	SetFilePriority(ctx context.Context, hash string, fileIDs []int, priority int) error
	ListCategories(ctx context.Context) (map[string]qb.CategoryInfo, error)
	SyncCategories(ctx context.Context, plan config.DownloadPlanConfig) (int, error)
}

// SubmitRequest describes a download submission to qBittorrent.
type SubmitRequest struct {
	URL              string          `json:"url"`
	Filename         string          `json:"filename"`
	TorrentData      []byte          `json:"torrent_data,omitempty"`
	Source           string          `json:"source"`
	MediaType        model.MediaType `json:"media_type"`
	Title            string          `json:"title"`
	Year             string          `json:"year"`
	TMDBID           string          `json:"tmdb_id"`
	DoubanID         string          `json:"douban_id"`
	Season           int             `json:"season"`
	Episodes         string          `json:"episodes"`
	IsBrush          bool            `json:"is_brush"`
	OverrideSavePath string          `json:"override_save_path"`
	OverrideCategory string          `json:"override_category"`
	OverrideTags     string          `json:"override_tags"`
	Paused           bool            `json:"paused"`
}

// SyncResult summarizes a SyncTorrents run.
type SyncResult struct {
	Total                int                  `json:"total"`
	Downloading          int                  `json:"downloading"`
	Seeding              int                  `json:"seeding"`
	CompletedUnorganized int                  `json:"completed_unorganized"`
	UnorganizedTasks     []model.DownloadTask `json:"unorganized_tasks,omitempty"`
	Torrents             []model.QBTorrent    `json:"torrents"`
}

// AutoRemoveDetail records the evaluation outcome for a single matched torrent.
type AutoRemoveDetail struct {
	Hash        string `json:"hash"`
	Name        string `json:"name"`
	RuleName    string `json:"rule_name"`
	Reason      string `json:"reason"`
	DeleteFiles bool   `json:"delete_files"`
	Action      string `json:"action"` // deleted, skipped_protected, failed
	Error       string `json:"error,omitempty"`
}

// AutoRemoveResult summarizes an auto-remove pass across configured rules.
type AutoRemoveResult struct {
	Disabled         bool               `json:"disabled,omitempty"`
	Message          string             `json:"message,omitempty"`
	Checked          int                `json:"checked"`
	Deleted          int                `json:"deleted"`
	SkippedProtected int                `json:"skipped_protected"`
	Failed           int                `json:"failed"`
	Details          []AutoRemoveDetail `json:"details"`
}

// TorrentCounts aggregates torrent state counts for Status reporting.
type TorrentCounts struct {
	Total                int `json:"total"`
	Downloading          int `json:"downloading"`
	Seeding              int `json:"seeding"`
	Paused               int `json:"paused"`
	Errored              int `json:"errored"`
	CompletedUnorganized int `json:"completed_unorganized"`
}

// Status summarizes live qBittorrent health, speeds, torrent counts, and categories.
type Status struct {
	Connected    bool                       `json:"connected"`
	Host         string                     `json:"host"`
	Version      string                     `json:"version"`
	TransferInfo *qb.TransferInfo           `json:"transfer_info,omitempty"`
	Counts       TorrentCounts              `json:"counts"`
	Categories   map[string]qb.CategoryInfo `json:"categories"`
}

const (
	defaultTorrentSnapshotTTL = 2 * time.Second
	qbVersionCacheTTL         = 60 * time.Second
	qbCategoriesCacheTTL      = 60 * time.Second
	qbRatioCheckpointInterval = 15 * time.Minute
	qbUnorgLogRepeatInterval  = 1 * time.Hour
)

type qbSyncMainDataClient interface {
	SyncMainData(ctx context.Context, rid int64) (*qb.MainDataResponse, error)
}

type persistedTorrentSig struct {
	name        string
	source      string
	mediaType   model.MediaType
	category    string
	tags        string
	savePath    string
	contentPath string
	size        int64
	state       string
	progressPct int
	organized   bool
	completed   bool
}

type torrentListFlight struct {
	done       chan struct{}
	gen        uint64
	host       string
	list       []model.QBTorrent
	err        error
	waiters    int
	background bool
	cancel     context.CancelFunc
}

// Manager coordinates download planning, torrent submission, state sync, manual control, and auto-removal.
type Manager struct {
	cfgMgr   *config.Manager
	store    *store.Store
	qb       QBClient
	now      func() time.Time
	pollWait time.Duration

	syncMu             sync.Mutex
	lastSyncAt         time.Time
	lastSyncSummary    *SyncResult
	syncRID            int64
	syncHost           string
	syncTorrents       map[string]model.QBTorrent
	lastPersistedSigs  map[string]persistedTorrentSig
	lastFullPersistAt  time.Time
	lastUnorgLogCount  int
	lastUnorgLogAt     time.Time

	torCacheMu   sync.Mutex
	torCacheGen  uint64
	torCacheAt   time.Time
	torCacheHost string
	torCacheList []model.QBTorrent
	torFlight    *torrentListFlight

	verMu         sync.RWMutex
	cachedVer     string
	cachedVerHost string
	cachedVerAt   time.Time

	catsMu         sync.RWMutex
	cachedCats     map[string]qb.CategoryInfo
	cachedCatsHost string
	cachedCatsAt   time.Time

	spaceGuardMu sync.RWMutex
	spaceGuard   SpaceGuardChecker
}

// SetSpaceGuard registers an optional disk space guard checked before submitting downloads.
func (m *Manager) SetSpaceGuard(sg SpaceGuardChecker) {
	if m == nil {
		return
	}
	m.spaceGuardMu.Lock()
	m.spaceGuard = sg
	m.spaceGuardMu.Unlock()
}

func (m *Manager) getSpaceGuard() SpaceGuardChecker {
	if m == nil {
		return nil
	}
	m.spaceGuardMu.RLock()
	sg := m.spaceGuard
	m.spaceGuardMu.RUnlock()
	return sg
}

func (m *Manager) resolveSpaceGuardPath(savePath string) string {
	raw := strings.TrimSpace(savePath)
	if raw == "" {
		return ""
	}
	cfg := m.configSnapshot()
	if len(cfg.QBittorrent.PathMappings) > 0 {
		if mapped, err := qb.MapToContainerPath(raw, cfg.QBittorrent.PathMappings); err == nil && strings.TrimSpace(mapped) != "" {
			return filepath.FromSlash(mapped)
		}
	}
	return raw
}

// NewManager creates a download Manager backed by cfgMgr, store, and a *qb.Client.
func NewManager(cfgMgr *config.Manager, st *store.Store, qbClient *qb.Client) *Manager {
	var client QBClient
	if qbClient != nil {
		client = qbClient
	}
	return NewManagerWithQB(cfgMgr, st, client)
}

// NewManagerWithQB creates a download Manager with any QBClient implementation (useful for unit tests).
func NewManagerWithQB(cfgMgr *config.Manager, st *store.Store, qbClient QBClient) *Manager {
	return &Manager{
		cfgMgr:   cfgMgr,
		store:    st,
		qb:       qbClient,
		now:      time.Now,
		pollWait: 200 * time.Millisecond,
	}
}

func (m *Manager) configSnapshot() *config.Config {
	return m.cfgMgr.ReadOnly()
}

// PlanDownload computes the target category, tags, save path, and rate/seeding limits
// for the given mediaType and brush flag, applying sensible fallbacks when fields are empty.
func (m *Manager) PlanDownload(mediaType model.MediaType, isBrush bool) config.DownloadCategoryPlan {
	cfg := m.configSnapshot()
	dp := cfg.QBittorrent.DownloadPlan
	tagPrefix := strings.TrimSpace(cfg.QBittorrent.TagPrefix)

	var (
		plan            config.DownloadCategoryPlan
		fallbackCat     string
		fallbackPath    string
		fallbackTypeTag string
	)

	if isBrush {
		plan = dp.Brush
		fallbackCat = firstNonEmpty(cfg.Brush.DefaultCategory, "brush")
		fallbackPath = firstNonEmpty(cfg.Brush.DefaultSavePath, "/downloads/brush")
		fallbackTypeTag = firstNonEmpty(cfg.Brush.DefaultTag, "BRUSH")
	} else {
		switch mediaType {
		case model.MediaTypeMovie:
			plan = dp.Movie
			fallbackCat = "movies"
			fallbackPath = "/downloads/movies"
			fallbackTypeTag = "MOVIE"
		case model.MediaTypeTV:
			plan = dp.TV
			fallbackCat = "tv"
			fallbackPath = "/downloads/tv"
			fallbackTypeTag = "TV"
		case model.MediaTypeAnime:
			plan = dp.Anime
			fallbackCat = "anime"
			fallbackPath = "/downloads/anime"
			fallbackTypeTag = "ANIME"
		default:
			fallbackCat = "other"
			fallbackPath = "/downloads/other"
			fallbackTypeTag = "OTHER"
		}
	}

	plan.Category = firstNonEmpty(plan.Category, fallbackCat)
	plan.SavePath = firstNonEmpty(plan.SavePath, fallbackPath)
	plan.Tags = buildPlannedTags(tagPrefix, plan.Tags, fallbackTypeTag)
	return plan
}

// SyncCategories pushes configured DownloadPlan categories into qBittorrent.
func (m *Manager) SyncCategories(ctx context.Context) (int, error) {
	if m.qb == nil {
		return 0, errors.New("qbittorrent client is nil")
	}
	cfg := m.configSnapshot()
	n, err := m.qb.SyncCategories(ctx, cfg.QBittorrent.DownloadPlan)
	m.clearCachedCategories()
	return n, err
}

// Submit applies the download plan (with request overrides), submits the torrent to qBittorrent,
// resolves its hash when possible, and persists the resulting DownloadTask in SQLite.
func (m *Manager) Submit(ctx context.Context, req SubmitRequest) (task *model.DownloadTask, err error) {
	if m.qb == nil {
		return nil, errors.New("qbittorrent client is nil")
	}
	defer func() {
		kind := "普通下载"
		if req.IsBrush {
			kind = "刷流下载"
		}
		title := strings.TrimSpace(req.Title)
		if title == "" && task != nil {
			title = task.Title
		}
		if err != nil {
			applog.Errorf("download", "提交%s失败: 《%s》 -> %v", kind, title, err)
			return
		}
		if task != nil {
			applog.Infof("download", "已提交%s到 qBittorrent: 《%s》 [分类:%s | 类型:%s]", kind, task.Title, task.Category, task.MediaType)
		}
	}()
	urlStr := strings.TrimSpace(req.URL)
	if len(req.TorrentData) == 0 && urlStr == "" {
		return nil, errors.New("either torrent URL or torrent file data is required")
	}

	plan := m.PlanDownload(req.MediaType, req.IsBrush)

	savePath := firstNonEmpty(req.OverrideSavePath, plan.SavePath)
	category := firstNonEmpty(req.OverrideCategory, plan.Category)
	tags := firstNonEmpty(req.OverrideTags, plan.Tags)
	paused := plan.Paused || req.Paused

	if sg := m.getSpaceGuard(); sg != nil {
		if localPath := m.resolveSpaceGuardPath(savePath); localPath != "" && sg.IsMountCircuitOpen(localPath) {
			return nil, fmt.Errorf("%w (目录: %s)", ErrSpaceGuardCircuitOpen, localPath)
		}
	}

	source := strings.TrimSpace(req.Source)
	if source == "" {
		if req.IsBrush {
			source = "brush"
		} else {
			source = "manual"
		}
	}
	protected := !req.IsBrush && !strings.EqualFold(source, "brush")

	// Best-effort extraction of deterministic infohash from magnet URI or .torrent bytes.
	extractedHash := ""
	if len(req.TorrentData) > 0 {
		extractedHash = extractTorrentInfoHash(req.TorrentData)
	}
	if extractedHash == "" && urlStr != "" {
		extractedHash = extractMagnetInfoHash(urlStr)
	}

	// Snapshot existing hashes before adding only when infohash isn't deterministically known.
	var preHashes map[string]struct{}
	if extractedHash == "" {
		preHashes = make(map[string]struct{})
		if existing, err := m.qb.ListTorrents(ctx, nil, category, ""); err == nil {
			for _, t := range existing {
				if h := strings.ToLower(strings.TrimSpace(t.Hash)); h != "" {
					preHashes[h] = struct{}{}
				}
			}
		}
	}

	addOpts := qb.AddOptions{
		SavePath:         savePath,
		Category:         category,
		Tags:             tags,
		Paused:           paused,
		UpLimitKB:        plan.UpLimitKB,
		DLLimitKB:        plan.DLLimitKB,
		RatioLimit:       plan.RatioLimit,
		SeedingTimeLimit: plan.SeedingTimeLimit,
	}

	var (
		matched         *model.QBTorrent
		claimedExisting bool
		addErr          error
	)
	if len(req.TorrentData) > 0 {
		filename := strings.TrimSpace(req.Filename)
		if filename == "" {
			if req.Title != "" {
				filename = req.Title + ".torrent"
			} else {
				filename = "torrent.torrent"
			}
		}
		if err := m.qb.AddTorrentFile(ctx, filename, req.TorrentData, addOpts); err != nil {
			addErr = fmt.Errorf("add torrent file to qbittorrent: %w", err)
		}
	} else {
		if err := m.qb.AddTorrentURL(ctx, urlStr, addOpts); err != nil {
			addErr = fmt.Errorf("add torrent url to qbittorrent: %w", err)
		}
	}
	if addErr != nil {
		// When a non-brush submission (e.g. subscription or manual media download) matches a torrent
		// already present in qBittorrent (commonly pre-downloaded by a PT brush task), qBittorrent v5+
		// rejects duplicate /api/v2/torrents/add calls with "Fails.". Look up the existing torrent by
		// deterministic infohash and claim/reuse it in place without disrupting active seeding.
		if protected && extractedHash != "" {
			if existing := m.findExistingTorrentByHash(ctx, extractedHash); existing != nil {
				claimed := m.claimExistingTorrent(ctx, *existing, plan, tags, paused)
				matched = &claimed
				claimedExisting = true
				addErr = nil
			}
		}
		if addErr != nil {
			return nil, addErr
		}
	}
	m.InvalidateTorrentCache()

	if !claimedExisting {
		if extractedHash != "" {
			var matchErr error
			matched, matchErr = m.matchAddedByHash(ctx, category, extractedHash)
			if matchErr != nil {
				return nil, matchErr
			}
		} else {
			const maxPollAttempts = 4
			for attempt := 1; attempt <= maxPollAttempts; attempt++ {
				matched = m.matchNewlyAddedTorrent(ctx, category, preHashes, req)
				if matched != nil {
					break
				}
				if attempt < maxPollAttempts && m.pollWait > 0 {
					timer := time.NewTimer(m.pollWait)
					select {
					case <-ctx.Done():
						timer.Stop()
						return nil, ctx.Err()
					case <-timer.C:
					}
				}
			}
		}
		// qBittorrent v4 silently returns "Ok." when adding an already-existing torrent without
		// modifying its tags or file priorities. If the matched torrent is still classified as a
		// brush torrent (or already existed under a brush tag), claim it cleanly in place too.
		if protected && matched != nil {
			classifier := newTorrentClassifier(m.configSnapshot())
			if existingSrc, _, _ := classifier.classify(*matched); existingSrc == "brush" {
				claimed := m.claimExistingTorrent(ctx, *matched, plan, tags, paused)
				matched = &claimed
			}
		}
	}

	mediaType := req.MediaType
	if mediaType == "" {
		mediaType = model.MediaTypeOther
	}

	now := m.now()
	task = &model.DownloadTask{
		Hash:      extractedHash,
		Name:      firstNonEmpty(req.Title, req.Filename, urlStr),
		Source:    source,
		MediaType: mediaType,
		Title:     strings.TrimSpace(req.Title),
		Year:      strings.TrimSpace(req.Year),
		TMDBID:    strings.TrimSpace(req.TMDBID),
		DoubanID:  strings.TrimSpace(req.DoubanID),
		Season:    req.Season,
		Episodes:  strings.TrimSpace(req.Episodes),
		Category:  category,
		Tags:      tags,
		SavePath:  savePath,
		State:     "queuedDL",
		Protected: protected,
		CreatedAt: now,
		UpdatedAt: now,
	}
	if paused {
		task.State = "pausedDL"
	}

	if matched != nil {
		task.Hash = strings.ToLower(strings.TrimSpace(matched.Hash))
		if matched.Name != "" {
			task.Name = matched.Name
		}
		if matched.Category != "" {
			task.Category = matched.Category
		}
		if matched.Tags != "" {
			task.Tags = matched.Tags
		}
		if matched.SavePath != "" {
			task.SavePath = matched.SavePath
		}
		task.ContentPath = matched.ContentPath
		if task.ContentPath == "" && task.SavePath != "" && task.Name != "" {
			task.ContentPath = path.Join(strings.ReplaceAll(task.SavePath, "\\", "/"), task.Name)
		}
		task.Size = effectiveTorrentSize(*matched)
		task.Progress = matched.Progress
		if matched.State != "" {
			task.State = matched.State
		}
		task.Ratio = matched.Ratio
		task.Uploaded = matched.Uploaded
		task.Downloaded = matched.Downloaded
	}

	if task.Hash == "" {
		task.Hash = deterministicPlaceholderHash(req, category, savePath)
	}
	task.Hash = strings.ToLower(strings.TrimSpace(task.Hash))

	if m.store != nil {
		if task.Protected {
			// Single atomic transaction: inserts new task (or updates existing task) and ensures protected=1.
			if err := m.store.SyncDownloadTasksBatch(store.DownloadSyncBatchInput{
				Tasks:           []*model.DownloadTask{task},
				ProtectedHashes: []string{task.Hash},
			}); err != nil {
				return nil, fmt.Errorf("persist download task: %w", err)
			}
		} else {
			if err := m.store.UpsertDownloadTask(task); err != nil {
				return nil, fmt.Errorf("persist download task: %w", err)
			}
		}
	}

	return task, nil
}

func (m *Manager) findExistingTorrentByHash(ctx context.Context, extractedHash string) *model.QBTorrent {
	h := strings.ToLower(strings.TrimSpace(extractedHash))
	if h == "" || m.qb == nil {
		return nil
	}
	list, err := m.qb.ListTorrents(ctx, []string{h}, "", "")
	if err != nil || len(list) == 0 {
		return nil
	}
	for i := range list {
		if strings.EqualFold(strings.TrimSpace(list[i].Hash), h) {
			t := list[i]
			return &t
		}
	}
	return nil
}

// claimExistingTorrent attaches subscription/manual tags to a torrent already present in qBittorrent
// without modifying its SavePath or Category (preserving active seeding and avoiding autoTMM moves).
// If the existing torrent was fraction-downloaded with skipped (priority=0) files, it restores those
// files to normal priority and resumes the torrent so the claimed media completes cleanly.
func (m *Manager) claimExistingTorrent(
	ctx context.Context,
	existing model.QBTorrent,
	plan config.DownloadCategoryPlan,
	plannedTags string,
	paused bool,
) model.QBTorrent {
	hash := strings.TrimSpace(existing.Hash)
	if hash == "" || m.qb == nil {
		return existing
	}

	// Append missing planned tags (e.g. VELABOX,TV / VELABOX,ANIME) while retaining existing tags.
	var missingTags []string
	for _, part := range strings.Split(plannedTags, ",") {
		tag := strings.TrimSpace(part)
		if tag == "" || hasTag(existing.Tags, tag) {
			continue
		}
		missingTags = append(missingTags, tag)
	}
	if len(missingTags) > 0 {
		if err := m.qb.AddTags(ctx, []string{hash}, missingTags); err == nil {
			if strings.TrimSpace(existing.Tags) == "" {
				existing.Tags = strings.Join(missingTags, ", ")
			} else {
				existing.Tags = existing.Tags + ", " + strings.Join(missingTags, ", ")
			}
		}
	}

	// Restore any skipped (priority=0) files if this torrent was previously fraction-downloaded by brush.
	restoredFiles := false
	if files, err := m.qb.GetTorrentFiles(ctx, hash); err == nil && len(files) > 0 {
		var skippedIDs []int
		var totalBytes int64
		var doneBytes float64
		hasIncompleteSkipped := false
		for _, f := range files {
			if f.Size > 0 {
				totalBytes += f.Size
				doneBytes += float64(f.Size) * f.Progress
			}
			if f.Priority == 0 {
				skippedIDs = append(skippedIDs, f.Index)
				if f.Progress < 0.9999 {
					hasIncompleteSkipped = true
				}
			}
		}
		if len(skippedIDs) > 0 {
			if err := m.qb.SetFilePriority(ctx, hash, skippedIDs, 1); err == nil {
				restoredFiles = true
				if hasIncompleteSkipped {
					if totalBytes > 0 {
						p := doneBytes / float64(totalBytes)
						if p >= 0.9999 {
							p = 0.99
						}
						existing.Progress = p
					} else if existing.Progress >= 0.9999 {
						existing.Progress = 0
					}
					existing.State = "downloading"
				}
			}
		}
	}

	// Resume if paused and still incomplete (or after restoring skipped fraction files).
	if !paused && existing.Progress < 0.9999 {
		st := strings.TrimSpace(existing.State)
		if restoredFiles || st == "pausedDL" || st == "stoppedDL" || st == "pausedUP" || st == "stoppedUP" {
			if err := m.qb.ResumeTorrents(ctx, []string{hash}); err == nil {
				existing.State = "downloading"
			}
		}
	}

	m.InvalidateTorrentCache()
	return existing
}

func (m *Manager) matchAddedByHash(ctx context.Context, category, extractedHash string) (*model.QBTorrent, error) {
	maxAttempts := 1
	if m.pollWait > 0 {
		maxAttempts = 2
	}
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		if list, err := m.qb.ListTorrents(ctx, []string{extractedHash}, "", ""); err == nil && len(list) > 0 {
			t := list[0]
			return &t, nil
		}
		if attempt < maxAttempts {
			timer := time.NewTimer(m.pollWait)
			select {
			case <-ctx.Done():
				timer.Stop()
				return nil, ctx.Err()
			case <-timer.C:
			}
		}
	}
	// Fallback: category scan matching strictly by extractedHash (never matching unrelated torrents).
	post, err := m.qb.ListTorrents(ctx, nil, category, "")
	if err != nil {
		return nil, nil
	}
	for i := range post {
		if strings.EqualFold(strings.TrimSpace(post[i].Hash), extractedHash) {
			t := post[i]
			return &t, nil
		}
	}
	return nil, nil
}

func (m *Manager) matchNewlyAddedTorrent(
	ctx context.Context,
	category string,
	preHashes map[string]struct{},
	req SubmitRequest,
) *model.QBTorrent {
	post, err := m.qb.ListTorrents(ctx, nil, category, "")
	if err != nil || len(post) == 0 {
		return nil
	}

	var candidates []model.QBTorrent
	for _, t := range post {
		h := strings.ToLower(strings.TrimSpace(t.Hash))
		if h == "" {
			continue
		}
		if _, existed := preHashes[h]; !existed {
			candidates = append(candidates, t)
		}
	}
	if len(candidates) == 0 {
		return nil
	}
	if len(candidates) == 1 {
		t := candidates[0]
		return &t
	}

	// Pick best match among newly appeared torrents: title match first, then newest AddedOn.
	wantTitle := strings.ToLower(strings.TrimSpace(req.Title))
	best := candidates[0]
	for _, c := range candidates[1:] {
		if wantTitle != "" {
			bestMatch := strings.Contains(strings.ToLower(best.Name), wantTitle)
			cMatch := strings.Contains(strings.ToLower(c.Name), wantTitle)
			if cMatch && !bestMatch {
				best = c
				continue
			}
			if bestMatch && !cMatch {
				continue
			}
		}
		if c.AddedOn > best.AddedOn {
			best = c
		}
	}
	return &best
}

// SyncTorrents pulls all torrents from qBittorrent, upserts each into SQLite DownloadTask
// in a single batch transaction, and summarizes active downloading, seeding, and completed-unorganized torrents.
func (m *Manager) SyncTorrents(ctx context.Context) (*SyncResult, error) {
	if m.qb == nil {
		return nil, errors.New("qbittorrent client is nil")
	}
	m.syncMu.Lock()
	defer m.syncMu.Unlock()
	res, err := m.syncTorrentsLocked(ctx)
	if err != nil {
		applog.Errorf("download", "同步 qBittorrent 种子状态失败: %v", err)
		return nil, err
	}
	if res != nil {
		if res.CompletedUnorganized > 0 {
			now := m.now()
			if res.CompletedUnorganized != m.lastUnorgLogCount || m.lastUnorgLogAt.IsZero() || now.Sub(m.lastUnorgLogAt) >= qbUnorgLogRepeatInterval {
				m.lastUnorgLogCount = res.CompletedUnorganized
				m.lastUnorgLogAt = now
				applog.Infof("download", "qB 同步完成：总计 %d（下载中 %d / 做种中 %d / 待整理入库 %d）",
					res.Total, res.Downloading, res.Seeding, res.CompletedUnorganized)
			} else {
				applog.Debugf("download", "qB 同步完成：总计 %d（下载中 %d / 做种中 %d / 待整理入库 %d）",
					res.Total, res.Downloading, res.Seeding, res.CompletedUnorganized)
			}
		} else {
			m.lastUnorgLogCount = 0
			applog.Debugf("download", "qB 同步完成：总计 %d（下载中 %d / 做种中 %d）",
				res.Total, res.Downloading, res.Seeding)
		}
	}
	return res, nil
}

// SyncTorrentsIfStale returns a cloned lightweight SyncResult summary (without pinning
// the full Torrents slice) when a successful sync occurred within maxAge; otherwise performs
// a fresh serialized SyncTorrents pass.
func (m *Manager) SyncTorrentsIfStale(ctx context.Context, maxAge time.Duration) (*SyncResult, error) {
	if m.qb == nil {
		return nil, errors.New("qbittorrent client is nil")
	}
	m.syncMu.Lock()
	defer m.syncMu.Unlock()
	if maxAge > 0 && m.lastSyncSummary != nil && !m.lastSyncAt.IsZero() && m.now().Sub(m.lastSyncAt) < maxAge {
		return cloneSyncSummary(m.lastSyncSummary), nil
	}
	if _, err := m.syncTorrentsLocked(ctx); err != nil {
		return nil, err
	}
	return cloneSyncSummary(m.lastSyncSummary), nil
}

// EnsureSyncedRecently ensures a successful SyncTorrents pass occurred within maxAge,
// running a fresh serialized sync only when stale, without cloning any SyncResult slices.
func (m *Manager) EnsureSyncedRecently(ctx context.Context, maxAge time.Duration) error {
	if m.qb == nil {
		return errors.New("qbittorrent client is nil")
	}
	m.syncMu.Lock()
	defer m.syncMu.Unlock()
	if maxAge > 0 && !m.lastSyncAt.IsZero() && m.now().Sub(m.lastSyncAt) < maxAge {
		return nil
	}
	_, err := m.syncTorrentsLocked(ctx)
	return err
}

func cloneSyncSummary(src *SyncResult) *SyncResult {
	if src == nil {
		return nil
	}
	cp := SyncResult{
		Total:                src.Total,
		Downloading:          src.Downloading,
		Seeding:              src.Seeding,
		CompletedUnorganized: src.CompletedUnorganized,
	}
	if src.UnorganizedTasks != nil {
		cp.UnorganizedTasks = append([]model.DownloadTask(nil), src.UnorganizedTasks...)
	}
	return &cp
}

func (m *Manager) fetchTorrentsIncrementalLocked(ctx context.Context, qbHost string) ([]model.QBTorrent, error) {
	if qbHost != m.syncHost {
		m.syncHost = qbHost
		m.syncRID = 0
		m.syncTorrents = nil
		m.lastPersistedSigs = nil
		m.lastFullPersistAt = time.Time{}
	}
	if sc, ok := m.qb.(qbSyncMainDataClient); ok {
		md, err := sc.SyncMainData(ctx, m.syncRID)
		if err == nil && md != nil {
			if md.FullUpdate || m.syncTorrents == nil {
				m.syncTorrents = make(map[string]model.QBTorrent, len(md.Torrents))
			}
			for _, remHash := range md.TorrentsRemoved {
				h := strings.ToLower(strings.TrimSpace(remHash))
				if h != "" {
					delete(m.syncTorrents, h)
				}
			}
			for rawHash, rawPatch := range md.Torrents {
				h := strings.ToLower(strings.TrimSpace(rawHash))
				if h == "" || len(rawPatch) == 0 {
					continue
				}
				cur := m.syncTorrents[h]
				if uErr := json.Unmarshal(rawPatch, &cur); uErr == nil {
					cur.Hash = h
					m.syncTorrents[h] = cur
				}
			}
			m.syncRID = md.RID
			out := make([]model.QBTorrent, 0, len(m.syncTorrents))
			for _, t := range m.syncTorrents {
				out = append(out, t)
			}
			return out, nil
		}
		// Graceful fallback to ListTorrents (e.g., older qB or mock servers without /sync/maindata).
		m.syncRID = 0
		m.syncTorrents = nil
	}
	return m.qb.ListTorrents(ctx, nil, "", "")
}

func (m *Manager) syncTorrentsLocked(ctx context.Context) (*SyncResult, error) {
	qbHost := m.currentQBHost()
	torrents, err := m.fetchTorrentsIncrementalLocked(ctx, qbHost)
	if err != nil {
		return nil, fmt.Errorf("list qbittorrent torrents: %w", err)
	}
	cfg := m.configSnapshot()
	if normalizeQBHost(cfg.QBittorrent.Host) == qbHost {
		m.seedTorrentCache(qbHost, torrents)
	} else {
		m.InvalidateTorrentCache()
	}

	classifier := newTorrentClassifier(cfg)
	res := &SyncResult{
		Total:    len(torrents),
		Torrents: torrents,
	}
	activeHashes := make(map[string]struct{}, len(torrents))

	var pendingTasks []model.DownloadTask
	reconciledPending := make(map[string]struct{})
	if m.store != nil {
		if list, pErr := m.store.ListPendingDownloadTasks(); pErr == nil {
			pendingTasks = list
		}
	}

	var (
		batchTasks          []*model.DownloadTask
		protectedHashes     []string
		deletePendingHashes []string
		completedHashes     []string
	)
	if m.store != nil {
		batchTasks = make([]*model.DownloadTask, 0, len(torrents))
	}

	for _, t := range torrents {
		if isDownloadingState(t.State) {
			res.Downloading++
		}
		if isSeedingState(t.State) {
			res.Seeding++
		}
		hash := strings.ToLower(strings.TrimSpace(t.Hash))
		if hash == "" {
			continue
		}
		activeHashes[hash] = struct{}{}

		contentPath := t.ContentPath
		if contentPath == "" && t.SavePath != "" && t.Name != "" {
			contentPath = path.Join(strings.ReplaceAll(t.SavePath, "\\", "/"), t.Name)
		}
		source, mediaType, organized := classifier.classify(t)

		createdAt := time.Time{}
		if t.AddedOn > 0 {
			createdAt = time.Unix(t.AddedOn, 0)
		}

		dt := &model.DownloadTask{
			Hash:        hash,
			Name:        t.Name,
			Source:      source,
			MediaType:   mediaType,
			Category:    t.Category,
			Tags:        t.Tags,
			SavePath:    t.SavePath,
			ContentPath: contentPath,
			Size:        effectiveTorrentSize(t),
			Progress:    t.Progress,
			State:       t.State,
			Ratio:       t.Ratio,
			Uploaded:    t.Uploaded,
			Downloaded:  t.Downloaded,
			Organized:   organized,
			CreatedAt:   createdAt,
		}

		var matchedPending *model.DownloadTask
		if m.store != nil && len(pendingTasks) > 0 && len(reconciledPending) < len(pendingTasks) {
			// Match against pending placeholders in memory first so we only issue an indexed
			// GetDownloadTaskByHash lookup for the rare torrent that actually matches a placeholder.
			for i := range pendingTasks {
				p := &pendingTasks[i]
				if _, used := reconciledPending[p.Hash]; used {
					continue
				}
				if !pendingMatchesTorrent(*p, t) {
					continue
				}
				if _, getErr := m.store.GetDownloadTaskByHash(hash); getErr == nil {
					// Hash is already tracked in SQLite; do not consume the pending placeholder.
					break
				}
				matchedPending = p
				reconciledPending[p.Hash] = struct{}{}
				if p.Source != "" && p.Source != "external" {
					dt.Source = p.Source
				}
				if p.MediaType != "" && p.MediaType != model.MediaTypeOther {
					dt.MediaType = p.MediaType
				}
				dt.Title = p.Title
				dt.Year = p.Year
				dt.TMDBID = p.TMDBID
				dt.DoubanID = p.DoubanID
				dt.Season = p.Season
				dt.Episodes = p.Episodes
				dt.Protected = p.Protected
				break
			}
		}

		if m.store != nil {
			batchTasks = append(batchTasks, dt)
			if matchedPending != nil {
				if matchedPending.Protected {
					protectedHashes = append(protectedHashes, hash)
				}
				deletePendingHashes = append(deletePendingHashes, matchedPending.Hash)
			}
			if isCompletedTorrent(t) {
				completedHashes = append(completedHashes, hash)
			}
		} else if !organized && isCompletedTorrent(t) && !strings.EqualFold(source, "brush") {
			res.UnorganizedTasks = append(res.UnorganizedTasks, *dt)
		}
	}

	if m.store != nil {
		// Compute semantic signatures so pure 1-byte upload/ratio ticks during idle seeding
		// skip full 54-row × 8-index SQLite WAL rewrites; persist immediately on any structural/state
		// change or at least once every 15 minutes as a ratio/upload checkpoint.
		now := m.now()
		curSigs := make(map[string]persistedTorrentSig, len(batchTasks))
		needPersist := m.lastFullPersistAt.IsZero() ||
			now.Sub(m.lastFullPersistAt) >= qbRatioCheckpointInterval ||
			len(protectedHashes) > 0 ||
			len(deletePendingHashes) > 0 ||
			len(m.lastPersistedSigs) != len(batchTasks)

		for _, dt := range batchTasks {
			pct := int(dt.Progress * 100)
			if dt.Progress >= 0.9999 {
				pct = 100
			}
			sig := persistedTorrentSig{
				name:        dt.Name,
				source:      dt.Source,
				mediaType:   dt.MediaType,
				category:    dt.Category,
				tags:        dt.Tags,
				savePath:    dt.SavePath,
				contentPath: dt.ContentPath,
				size:        dt.Size,
				state:       dt.State,
				progressPct: pct,
				organized:   dt.Organized,
				completed:   pct == 100,
			}
			curSigs[dt.Hash] = sig
			if !needPersist {
				prev, ok := m.lastPersistedSigs[dt.Hash]
				if !ok || prev != sig {
					needPersist = true
				}
			}
		}

		if needPersist {
			if err := m.store.SyncDownloadTasksBatch(store.DownloadSyncBatchInput{
				Tasks:               batchTasks,
				ProtectedHashes:     protectedHashes,
				DeletePendingHashes: deletePendingHashes,
				CompletedHashes:     completedHashes,
				CompletedAt:         now,
				ActiveHashes:        activeHashes,
			}); err != nil {
				return nil, fmt.Errorf("sync download tasks batch: %w", err)
			}
			m.lastPersistedSigs = curSigs
			m.lastFullPersistAt = now
		}
		unorg, err := m.store.ListUnorganizedCompletedDownloads()
		if err != nil {
			return nil, fmt.Errorf("list unorganized completed downloads: %w", err)
		}
		for _, task := range unorg {
			if _, ok := activeHashes[strings.ToLower(strings.TrimSpace(task.Hash))]; ok {
				res.UnorganizedTasks = append(res.UnorganizedTasks, task)
			}
		}
	}
	res.CompletedUnorganized = len(res.UnorganizedTasks)
	m.lastSyncAt = m.now()
	m.lastSyncSummary = cloneSyncSummary(res)
	return res, nil
}

// Control performs pause, resume, recheck, or delete on a single torrent hash.
// Deleting a protected torrent is rejected with ErrTorrentProtected unless force is true.
func (m *Manager) Control(ctx context.Context, hash, action string, deleteFiles bool, force bool) (err error) {
	if m.qb == nil {
		return errors.New("qbittorrent client is nil")
	}
	hash = strings.TrimSpace(hash)
	if hash == "" {
		return errors.New("empty torrent hash")
	}
	defer func() {
		shortHash := hash
		if len(shortHash) > 10 {
			shortHash = shortHash[:10]
		}
		if err != nil {
			applog.Errorf("download", "操作种子 %s (%s) 失败: %v", shortHash, action, err)
		} else {
			applog.Infof("download", "已执行种子操作: %s -> %s（删文件=%v，强制=%v）", shortHash, action, deleteFiles, force)
		}
	}()
	switch strings.ToLower(strings.TrimSpace(action)) {
	case "pause", "stop":
		if err := m.qb.PauseTorrents(ctx, []string{hash}); err != nil {
			return err
		}
		m.InvalidateTorrentCache()
		return nil
	case "resume", "start":
		if err := m.qb.ResumeTorrents(ctx, []string{hash}); err != nil {
			return err
		}
		m.InvalidateTorrentCache()
		return nil
	case "recheck":
		if err := m.qb.RecheckTorrents(ctx, []string{hash}); err != nil {
			return err
		}
		m.InvalidateTorrentCache()
		return nil
	case "delete", "remove":
		if !force && m.store != nil {
			protected, err := m.store.IsTorrentProtected(hash)
			if err != nil {
				return fmt.Errorf("check torrent protection: %w", err)
			}
			if protected {
				return fmt.Errorf("%w: %s", ErrTorrentProtected, hash)
			}
		}
		if err := m.qb.DeleteTorrents(ctx, []string{hash}, deleteFiles); err != nil {
			return err
		}
		m.InvalidateTorrentCache()
		if m.store != nil {
			_ = m.store.DeleteDownloadTask(hash)
		}
		return nil
	default:
		return fmt.Errorf("unsupported download control action: %q", action)
	}
}

// RunAutoRemove evaluates cfg.AutoRemove.Rules against all qBittorrent torrents, skipping
// protected torrents whenever a rule sets RespectProtection=true, and deletes eligible torrents in batches.
func (m *Manager) RunAutoRemove(ctx context.Context) (res *AutoRemoveResult, err error) {
	if m.qb == nil {
		return nil, errors.New("qbittorrent client is nil")
	}
	defer func() {
		if err != nil {
			applog.Errorf("download", "普通种子自动删种执行失败: %v", err)
			return
		}
		if res == nil || res.Disabled {
			return
		}
		if res.Failed > 0 {
			applog.Warnf("download", "普通自动删种完成（含异常）：检查 %d，删除 %d，保护跳过 %d，失败 %d",
				res.Checked, res.Deleted, res.SkippedProtected, res.Failed)
		} else if res.Deleted > 0 {
			applog.Infof("download", "普通自动删种完成：检查 %d，删除 %d，保护跳过 %d",
				res.Checked, res.Deleted, res.SkippedProtected)
		}
	}()
	res = &AutoRemoveResult{
		Details: []AutoRemoveDetail{},
	}

	cfg := m.configSnapshot()
	if !cfg.AutoRemove.Enabled || len(cfg.AutoRemove.Rules) == 0 {
		res.Disabled = true
		res.Message = "自动删种未启用或未配置规则，请前往「系统配置 → 刷流与删种」开启"
		return res, nil
	}

	rules, needProtection, needTags := compileAutoRemoveRules(cfg.AutoRemove.Rules)
	if len(rules) == 0 {
		res.Disabled = true
		res.Message = "自动删种未启用或未配置规则，请前往「系统配置 → 刷流与删种」开启"
		return res, nil
	}

	torrents, err := m.qb.ListTorrents(ctx, nil, "", "")
	if err != nil {
		return nil, fmt.Errorf("list torrents for auto-remove: %w", err)
	}

	var (
		protectedSet map[string]struct{}
		protErr      error
	)
	if needProtection && m.store != nil {
		protectedSet, protErr = m.store.ListProtectedDownloadHashes()
	}

	type pendingAutoRemove struct {
		hash      string
		detailIdx int
	}
	var (
		delWithFiles []pendingAutoRemove
		delKeepFiles []pendingAutoRemove
	)

	nowUnix := m.now().Unix()
	for _, t := range torrents {
		res.Checked++
		hash := strings.TrimSpace(t.Hash)
		if hash == "" {
			continue
		}

		var torrentTags []string
		if needTags {
			torrentTags = splitTagsLower(t.Tags)
		}
		catLower := strings.ToLower(strings.TrimSpace(t.Category))

		for i := range rules {
			cr := &rules[i]
			matched, reason := cr.match(t, catLower, torrentTags, nowUnix)
			if !matched {
				continue
			}

			if cr.rule.RespectProtection && m.store != nil {
				if protErr != nil {
					res.Failed++
					res.Details = append(res.Details, AutoRemoveDetail{
						Hash:        hash,
						Name:        t.Name,
						RuleName:    cr.rule.Name,
						Reason:      reason,
						DeleteFiles: cr.rule.DeleteFiles,
						Action:      "failed",
						Error:       fmt.Sprintf("check protection: %v", protErr),
					})
					break
				}
				if _, protected := protectedSet[strings.ToLower(hash)]; protected {
					res.SkippedProtected++
					res.Details = append(res.Details, AutoRemoveDetail{
						Hash:        hash,
						Name:        t.Name,
						RuleName:    cr.rule.Name,
						Reason:      reason,
						DeleteFiles: cr.rule.DeleteFiles,
						Action:      "skipped_protected",
					})
					break
				}
			}

			detailIdx := len(res.Details)
			res.Details = append(res.Details, AutoRemoveDetail{
				Hash:        hash,
				Name:        t.Name,
				RuleName:    cr.rule.Name,
				Reason:      reason,
				DeleteFiles: cr.rule.DeleteFiles,
			})
			item := pendingAutoRemove{hash: hash, detailIdx: detailIdx}
			if cr.rule.DeleteFiles {
				delWithFiles = append(delWithFiles, item)
			} else {
				delKeepFiles = append(delKeepFiles, item)
			}
			break
		}
	}

	const autoRemoveDeleteChunk = 100
	var removedHashes []string
	executeDeleteGroup := func(items []pendingAutoRemove, deleteFiles bool) {
		for start := 0; start < len(items); start += autoRemoveDeleteChunk {
			end := min(start+autoRemoveDeleteChunk, len(items))
			chunk := items[start:end]
			hashes := make([]string, len(chunk))
			for i, item := range chunk {
				hashes[i] = item.hash
			}
			err := m.qb.DeleteTorrents(ctx, hashes, deleteFiles)
			if err == nil {
				for _, item := range chunk {
					res.Deleted++
					res.Details[item.detailIdx].Action = "deleted"
					removedHashes = append(removedHashes, item.hash)
				}
				continue
			}
			if len(chunk) == 1 || ctx.Err() != nil {
				for _, item := range chunk {
					res.Failed++
					res.Details[item.detailIdx].Action = "failed"
					res.Details[item.detailIdx].Error = err.Error()
				}
				continue
			}
			// Fallback to per-torrent deletes if a multi-torrent batch failed,
			// so a single bad hash does not block deletion of valid peers.
			for _, item := range chunk {
				if singleErr := m.qb.DeleteTorrents(ctx, []string{item.hash}, deleteFiles); singleErr != nil {
					res.Failed++
					res.Details[item.detailIdx].Action = "failed"
					res.Details[item.detailIdx].Error = singleErr.Error()
					continue
				}
				res.Deleted++
				res.Details[item.detailIdx].Action = "deleted"
				removedHashes = append(removedHashes, item.hash)
			}
		}
	}

	if len(delWithFiles) > 0 {
		executeDeleteGroup(delWithFiles, true)
	}
	if len(delKeepFiles) > 0 {
		executeDeleteGroup(delKeepFiles, false)
	}
	if m.store != nil && len(removedHashes) > 0 {
		_ = m.store.DeleteDownloadTasksBatch(removedHashes)
	}
	if res.Deleted > 0 {
		m.InvalidateTorrentCache()
	}

	return res, nil
}

func normalizeQBHost(host string) string {
	return strings.TrimRight(strings.TrimSpace(host), "/")
}

func (m *Manager) currentQBHost() string {
	if m.cfgMgr == nil {
		return ""
	}
	return normalizeQBHost(m.configSnapshot().QBittorrent.Host)
}

// InvalidateTorrentCache clears the short-lived live torrent list snapshot and prevents
// any superseded in-flight fetch from repopulating stale data.
func (m *Manager) InvalidateTorrentCache() {
	m.torCacheMu.Lock()
	m.torCacheGen++
	m.torCacheHost = ""
	m.torCacheList = nil
	m.torCacheAt = time.Time{}
	m.torFlight = nil
	m.torCacheMu.Unlock()
	m.clearCachedCategories()
}

// seedTorrentCache populates the short-lived torrent list snapshot from a freshly fetched
// live list (e.g. SyncTorrents) while superseding any older in-flight fetch.
func (m *Manager) seedTorrentCache(host string, torrents []model.QBTorrent) {
	normHost := normalizeQBHost(host)
	m.torCacheMu.Lock()
	m.torCacheGen++
	m.torFlight = nil
	m.torCacheHost = normHost
	m.torCacheList = cloneTorrents(torrents)
	m.torCacheAt = m.now()
	m.torCacheMu.Unlock()
}

// ListTorrentsSnapshot returns all live qBittorrent torrents using a short-TTL (2s)
// singleflight-coalesced snapshot so concurrent status and list requests share a single RPC.
func (m *Manager) ListTorrentsSnapshot(ctx context.Context) ([]model.QBTorrent, error) {
	return m.ListTorrentsCached(ctx, defaultTorrentSnapshotTTL)
}

// ListTorrentsSWR returns cached live qBittorrent torrents using Stale-While-Revalidate:
//   - age < freshAge: immediate memory hit.
//   - freshAge <= age < staleAge: immediate return of last cached snapshot while a single
//     detached background goroutine refreshes the snapshot.
//   - cold, invalidated, or age >= staleAge: falls through to ListTorrentsCached(ctx, freshAge).
func (m *Manager) ListTorrentsSWR(ctx context.Context, freshAge, staleAge time.Duration) ([]model.QBTorrent, error) {
	if m.qb == nil {
		return nil, errors.New("qbittorrent client is nil")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if freshAge <= 0 {
		return m.ListTorrentsCached(ctx, 0)
	}
	host := m.currentQBHost()

	m.torCacheMu.Lock()
	if m.torCacheList != nil && m.torCacheHost == host && !m.torCacheAt.IsZero() {
		age := m.now().Sub(m.torCacheAt)
		if age < freshAge {
			cp := cloneTorrents(m.torCacheList)
			m.torCacheMu.Unlock()
			return cp, nil
		}
		if staleAge > freshAge && age < staleAge {
			cp := cloneTorrents(m.torCacheList)
			if m.torFlight == nil {
				flightCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				f := &torrentListFlight{
					done:       make(chan struct{}),
					gen:        m.torCacheGen,
					host:       host,
					background: true,
					cancel:     cancel,
				}
				m.torFlight = f
				go func() {
					defer cancel()
					list, err := m.qb.ListTorrents(flightCtx, nil, "", "")
					m.torCacheMu.Lock()
					f.list = list
					f.err = err
					if m.torFlight == f {
						m.torFlight = nil
					}
					if err == nil && f.gen == m.torCacheGen {
						m.torCacheHost = f.host
						m.torCacheList = cloneTorrents(list)
						m.torCacheAt = m.now()
					}
					m.torCacheMu.Unlock()
					close(f.done)
				}()
			}
			m.torCacheMu.Unlock()
			return cp, nil
		}
	}
	m.torCacheMu.Unlock()

	return m.ListTorrentsCached(ctx, freshAge)
}

// ListTorrentsCached returns all live qBittorrent torrents, coalescing concurrent callers
// and reusing a fresh snapshot younger than maxAge when available.
// A non-positive maxAge bypasses the cache and performs a direct live RPC.
func (m *Manager) ListTorrentsCached(ctx context.Context, maxAge time.Duration) ([]model.QBTorrent, error) {
	if m.qb == nil {
		return nil, errors.New("qbittorrent client is nil")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if maxAge <= 0 {
		list, err := m.qb.ListTorrents(ctx, nil, "", "")
		if err != nil {
			return nil, err
		}
		return cloneTorrents(list), nil
	}

	host := m.currentQBHost()

	m.torCacheMu.Lock()
	if m.torCacheList != nil && m.torCacheHost == host && !m.torCacheAt.IsZero() && m.now().Sub(m.torCacheAt) < maxAge {
		cp := cloneTorrents(m.torCacheList)
		m.torCacheMu.Unlock()
		return cp, nil
	}

	if f := m.torFlight; f != nil && f.host == host {
		f.waiters++
		m.torCacheMu.Unlock()
		return m.waitTorrentFlight(ctx, f)
	}
	if m.torFlight != nil {
		// Host changed while an older flight was running; supersede it so its result
		// cannot repopulate the cache under a mismatched host.
		m.torCacheGen++
		m.torFlight = nil
	}

	flightCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	f := &torrentListFlight{
		done:    make(chan struct{}),
		gen:     m.torCacheGen,
		host:    host,
		waiters: 1,
		cancel:  cancel,
	}
	m.torFlight = f
	m.torCacheMu.Unlock()

	go func() {
		defer cancel()
		list, err := m.qb.ListTorrents(flightCtx, nil, "", "")
		m.torCacheMu.Lock()
		f.list = list
		f.err = err
		if m.torFlight == f {
			m.torFlight = nil
		}
		if err == nil && f.gen == m.torCacheGen {
			m.torCacheHost = f.host
			m.torCacheList = cloneTorrents(list)
			m.torCacheAt = m.now()
		}
		m.torCacheMu.Unlock()
		close(f.done)
	}()

	return m.waitTorrentFlight(ctx, f)
}

func (m *Manager) waitTorrentFlight(ctx context.Context, f *torrentListFlight) ([]model.QBTorrent, error) {
	select {
	case <-f.done:
		if f.err != nil {
			return nil, f.err
		}
		return cloneTorrents(f.list), nil
	case <-ctx.Done():
		m.torCacheMu.Lock()
		f.waiters--
		if !f.background && f.waiters == 0 {
			if m.torFlight == f {
				m.torFlight = nil
			}
			f.cancel()
		}
		m.torCacheMu.Unlock()
		return nil, ctx.Err()
	}
}

func cloneTorrents(src []model.QBTorrent) []model.QBTorrent {
	if len(src) == 0 {
		return []model.QBTorrent{}
	}
	return append([]model.QBTorrent(nil), src...)
}

func (m *Manager) getCachedVersion(host string) (string, bool) {
	normHost := normalizeQBHost(host)
	m.verMu.RLock()
	defer m.verMu.RUnlock()
	if m.cachedVer != "" && m.cachedVerHost == normHost && !m.cachedVerAt.IsZero() && m.now().Sub(m.cachedVerAt) < qbVersionCacheTTL {
		return m.cachedVer, true
	}
	return "", false
}

func (m *Manager) setCachedVersion(host, ver string) {
	if ver == "" {
		return
	}
	normHost := normalizeQBHost(host)
	m.verMu.Lock()
	m.cachedVer = ver
	m.cachedVerHost = normHost
	m.cachedVerAt = m.now()
	m.verMu.Unlock()
}

func (m *Manager) clearCachedVersion() {
	m.verMu.Lock()
	m.cachedVer = ""
	m.cachedVerHost = ""
	m.cachedVerAt = time.Time{}
	m.verMu.Unlock()
}

// GetVersionCached returns the cached qBittorrent version string (60s TTL) or probes live.
func (m *Manager) GetVersionCached(ctx context.Context) (string, error) {
	if m.qb == nil {
		return "", errors.New("qbittorrent client is nil")
	}
	host := m.configSnapshot().QBittorrent.Host
	if ver, ok := m.getCachedVersion(host); ok {
		return ver, nil
	}
	ver, err := m.qb.GetVersion(ctx)
	if err != nil {
		m.clearCachedVersion()
		return "", err
	}
	m.setCachedVersion(host, ver)
	return ver, nil
}

func cloneCategoriesMap(src map[string]qb.CategoryInfo) map[string]qb.CategoryInfo {
	if len(src) == 0 {
		return map[string]qb.CategoryInfo{}
	}
	out := make(map[string]qb.CategoryInfo, len(src))
	for k, v := range src {
		out[k] = v
	}
	return out
}

func (m *Manager) getCachedCategories(host string) (map[string]qb.CategoryInfo, bool) {
	normHost := normalizeQBHost(host)
	m.catsMu.RLock()
	defer m.catsMu.RUnlock()
	if m.cachedCats != nil && m.cachedCatsHost == normHost && !m.cachedCatsAt.IsZero() && m.now().Sub(m.cachedCatsAt) < qbCategoriesCacheTTL {
		return cloneCategoriesMap(m.cachedCats), true
	}
	return nil, false
}

func (m *Manager) setCachedCategories(host string, cats map[string]qb.CategoryInfo) {
	if cats == nil {
		return
	}
	normHost := normalizeQBHost(host)
	m.catsMu.Lock()
	m.cachedCats = cloneCategoriesMap(cats)
	m.cachedCatsHost = normHost
	m.cachedCatsAt = m.now()
	m.catsMu.Unlock()
}

func (m *Manager) clearCachedCategories() {
	m.catsMu.Lock()
	m.cachedCats = nil
	m.cachedCatsHost = ""
	m.cachedCatsAt = time.Time{}
	m.catsMu.Unlock()
}

// GetTransferSummary returns lightweight live qBittorrent connectivity, version (cached),
// and global transfer speeds without fetching the full torrent list or categories.
func (m *Manager) GetTransferSummary(ctx context.Context) (*Status, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	cfg := m.configSnapshot()
	host := cfg.QBittorrent.Host
	st := &Status{
		Host:       host,
		Categories: map[string]qb.CategoryInfo{},
	}
	if m.qb == nil {
		return st, errors.New("qbittorrent client is nil")
	}

	if cachedVer, ok := m.getCachedVersion(host); ok {
		info, err := m.qb.GetTransferInfo(ctx)
		if err != nil {
			m.clearCachedVersion()
			return st, err
		}
		st.Connected = true
		st.Version = cachedVer
		st.TransferInfo = info
		return st, nil
	}

	subCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		wg       sync.WaitGroup
		errOnce  sync.Once
		firstErr error
		version  string
		verErr   error
		info     *qb.TransferInfo
		infoErr  error
	)

	wg.Add(2)
	go func() {
		defer wg.Done()
		version, verErr = m.qb.GetVersion(subCtx)
		if verErr != nil {
			errOnce.Do(func() { firstErr = verErr })
			cancel()
		}
	}()
	go func() {
		defer wg.Done()
		info, infoErr = m.qb.GetTransferInfo(subCtx)
		if infoErr != nil {
			errOnce.Do(func() { firstErr = infoErr })
			cancel()
		}
	}()
	wg.Wait()

	if verErr == nil {
		m.setCachedVersion(host, version)
		st.Connected = true
		st.Version = version
		if infoErr == nil {
			st.TransferInfo = info
		}
	} else {
		m.clearCachedVersion()
	}

	if firstErr != nil {
		if infoErr != nil {
			m.clearCachedVersion()
		}
		if verErr != nil && (!errors.Is(verErr, context.Canceled) || ctx.Err() != nil) {
			return st, verErr
		}
		if infoErr != nil && (!errors.Is(infoErr, context.Canceled) || ctx.Err() != nil) {
			return st, infoErr
		}
		return st, firstErr
	}
	return st, nil
}

// GetStatus returns live qBittorrent version, transfer stats, torrent state counts, and categories.
func (m *Manager) GetStatus(ctx context.Context) (*Status, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	cfg := m.configSnapshot()
	host := cfg.QBittorrent.Host
	st := &Status{
		Host:       host,
		Categories: map[string]qb.CategoryInfo{},
	}
	if m.qb == nil {
		return st, errors.New("qbittorrent client is nil")
	}

	subCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	cachedVer, hasCachedVer := m.getCachedVersion(host)
	cachedCats, hasCachedCats := m.getCachedCategories(host)

	var (
		wg          sync.WaitGroup
		errOnce     sync.Once
		firstErr    error
		version     = cachedVer
		verErr      error
		info        *qb.TransferInfo
		infoErr     error
		torrents    []model.QBTorrent
		torErr      error
		cats        = cachedCats
		catsErr     error
		unorgHashes []string
		unorgErr    error
	)

	if !hasCachedVer {
		wg.Add(1)
		go func() {
			defer wg.Done()
			version, verErr = m.qb.GetVersion(subCtx)
			if verErr != nil {
				errOnce.Do(func() { firstErr = verErr })
				cancel()
			}
		}()
	}
	wg.Add(2)
	go func() {
		defer wg.Done()
		info, infoErr = m.qb.GetTransferInfo(subCtx)
		if infoErr != nil {
			errOnce.Do(func() { firstErr = infoErr })
			cancel()
		}
	}()
	go func() {
		defer wg.Done()
		torrents, torErr = m.ListTorrentsSnapshot(subCtx)
		if torErr != nil {
			errOnce.Do(func() { firstErr = torErr })
			cancel()
		}
	}()
	if !hasCachedCats {
		wg.Add(1)
		go func() {
			defer wg.Done()
			cats, catsErr = m.qb.ListCategories(subCtx)
			if catsErr == nil && cats != nil {
				m.setCachedCategories(host, cats)
			}
		}()
	}
	if m.store != nil {
		wg.Add(1)
		go func() {
			defer wg.Done()
			unorgHashes, unorgErr = m.store.ListUnorganizedCompletedHashes()
		}()
	}
	wg.Wait()

	if verErr == nil && infoErr == nil && torErr == nil {
		if !hasCachedVer {
			m.setCachedVersion(host, version)
		}
		st.Connected = true
		st.Version = version
		st.TransferInfo = info
	} else if verErr == nil && !hasCachedVer {
		m.setCachedVersion(host, version)
		st.Connected = true
		st.Version = version
		if infoErr == nil {
			st.TransferInfo = info
		}
	} else {
		m.clearCachedVersion()
	}

	if firstErr != nil {
		if verErr != nil && (!errors.Is(verErr, context.Canceled) || ctx.Err() != nil) {
			return st, verErr
		}
		if infoErr != nil && (!errors.Is(infoErr, context.Canceled) || ctx.Err() != nil) {
			return st, infoErr
		}
		if torErr != nil && (!errors.Is(torErr, context.Canceled) || ctx.Err() != nil) {
			return st, torErr
		}
		return st, firstErr
	}

	activeHashes := make(map[string]struct{}, len(torrents))
	st.Counts.Total = len(torrents)
	for _, t := range torrents {
		if h := strings.ToLower(strings.TrimSpace(t.Hash)); h != "" {
			activeHashes[h] = struct{}{}
		}
		if isDownloadingState(t.State) {
			st.Counts.Downloading++
		}
		if isSeedingState(t.State) {
			st.Counts.Seeding++
		}
		if isPausedState(t.State) {
			st.Counts.Paused++
		}
		if isErrorState(t.State) {
			st.Counts.Errored++
		}
	}

	if m.store != nil && unorgErr == nil {
		for _, h := range unorgHashes {
			if _, ok := activeHashes[strings.ToLower(strings.TrimSpace(h))]; ok {
				st.Counts.CompletedUnorganized++
			}
		}
	}

	if catsErr == nil && cats != nil {
		st.Categories = cats
	}
	return st, nil
}

// MapPath maps a qBittorrent host path into the local container path using configured PathMappings.
func (m *Manager) MapPath(qbPath string) (string, error) {
	cfg := m.configSnapshot()
	return qb.MapToContainerPath(qbPath, cfg.QBittorrent.PathMappings)
}

// SetProtected updates the deletion-protection flag for a tracked download task.
func (m *Manager) SetProtected(hash string, protected bool) error {
	if m.store == nil {
		return errors.New("store is nil")
	}
	return m.store.SetDownloadProtected(hash, protected)
}

// ListTasks returns tracked download tasks from SQLite.
func (m *Manager) ListTasks(limit int) ([]model.DownloadTask, error) {
	if m.store == nil {
		return nil, errors.New("store is nil")
	}
	return m.store.ListDownloadTasks(limit)
}

// ListTasksPaged returns a single page of tracked download tasks and total matching count.
func (m *Manager) ListTasksPaged(limit, offset int, keyword, organizedFilter string) ([]model.DownloadTask, int, error) {
	if m.store == nil {
		return nil, 0, errors.New("store is nil")
	}
	return m.store.ListDownloadTasksPaged(limit, offset, keyword, organizedFilter)
}

type compiledAutoRemoveRule struct {
	rule       config.AutoRemoveRule
	categories []string // trimmed lowercase
	tags       []string // trimmed lowercase
}

func compileAutoRemoveRules(rules []config.AutoRemoveRule) (compiled []compiledAutoRemoveRule, needProtection bool, needTags bool) {
	compiled = make([]compiledAutoRemoveRule, 0, len(rules))
	for _, r := range rules {
		if !r.Enabled {
			continue
		}
		if r.RespectProtection {
			needProtection = true
		}
		cr := compiledAutoRemoveRule{rule: r}
		if len(r.Categories) > 0 {
			cr.categories = make([]string, 0, len(r.Categories))
			for _, c := range r.Categories {
				cr.categories = append(cr.categories, strings.ToLower(strings.TrimSpace(c)))
			}
		}
		if len(r.Tags) > 0 {
			needTags = true
			cr.tags = make([]string, 0, len(r.Tags))
			for _, tg := range r.Tags {
				if trimmed := strings.ToLower(strings.TrimSpace(tg)); trimmed != "" {
					cr.tags = append(cr.tags, trimmed)
				}
			}
		}
		compiled = append(compiled, cr)
	}
	return compiled, needProtection, needTags
}

func (cr *compiledAutoRemoveRule) match(t model.QBTorrent, catLower string, torrentTags []string, nowUnix int64) (bool, string) {
	rule := cr.rule
	if len(rule.Categories) > 0 && !containsStr(cr.categories, catLower) {
		return false, ""
	}
	if len(rule.Tags) > 0 && !hasAnyTagSlice(torrentTags, cr.tags) {
		return false, ""
	}
	if rule.OnlyCompleted && !isCompletedTorrent(t) {
		return false, ""
	}

	// Refuse to match rules without any active threshold so misconfigured rules never wipe all torrents.
	if rule.MaxSeedingHours <= 0 && rule.MinRatio <= 0 && rule.MaxInactiveHours <= 0 {
		return false, ""
	}

	var reasons []string

	if rule.MaxSeedingHours > 0 {
		seedingHours := torrentSeedingHours(t, rule.OnlyCompleted, nowUnix)
		if seedingHours < rule.MaxSeedingHours {
			return false, ""
		}
		reasons = append(reasons, fmt.Sprintf("seeding %.1fh >= %.1fh", seedingHours, rule.MaxSeedingHours))
	}

	if rule.MinRatio > 0 {
		if t.Ratio < rule.MinRatio {
			return false, ""
		}
		reasons = append(reasons, fmt.Sprintf("ratio %.2f >= %.2f", t.Ratio, rule.MinRatio))
	}

	if rule.MaxInactiveHours > 0 {
		inactiveHours := torrentInactiveHours(t, nowUnix)
		if inactiveHours < rule.MaxInactiveHours {
			return false, ""
		}
		reasons = append(reasons, fmt.Sprintf("inactive %.1fh >= %.1fh", inactiveHours, rule.MaxInactiveHours))
	}

	return true, strings.Join(reasons, ", ")
}

func containsStr(list []string, target string) bool {
	for _, item := range list {
		if item == target {
			return true
		}
	}
	return false
}

func splitTagsLower(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	out := parts[:0]
	for _, p := range parts {
		if t := strings.TrimSpace(p); t != "" {
			out = append(out, strings.ToLower(t))
		}
	}
	return out
}

func hasAnyTagSlice(torrentTags, wantTags []string) bool {
	if len(torrentTags) == 0 || len(wantTags) == 0 {
		return false
	}
	for _, wt := range wantTags {
		for _, tt := range torrentTags {
			if tt == wt {
				return true
			}
		}
	}
	return false
}

func torrentSeedingHours(t model.QBTorrent, onlyCompleted bool, nowUnix int64) float64 {
	if t.SeedingTime > 0 {
		return float64(t.SeedingTime) / 3600.0
	}
	if t.CompletionOn > 0 && nowUnix > t.CompletionOn {
		return float64(nowUnix-t.CompletionOn) / 3600.0
	}
	if !onlyCompleted && t.AddedOn > 0 && nowUnix > t.AddedOn {
		return float64(nowUnix-t.AddedOn) / 3600.0
	}
	return 0
}

func torrentInactiveHours(t model.QBTorrent, nowUnix int64) float64 {
	last := t.LastActivity
	if last <= 0 {
		last = t.CompletionOn
	}
	if last <= 0 {
		last = t.AddedOn
	}
	if last <= 0 || nowUnix <= last {
		return 0
	}
	return float64(nowUnix-last) / 3600.0
}

func isDownloadingState(state string) bool {
	switch strings.TrimSpace(state) {
	case "downloading", "forcedDL", "metaDL", "stalledDL", "queuedDL", "allocating", "checkingDL":
		return true
	default:
		return false
	}
}

func isSeedingState(state string) bool {
	switch strings.TrimSpace(state) {
	case "uploading", "forcedUP", "stalledUP", "queuedUP":
		return true
	default:
		return false
	}
}

func isPausedState(state string) bool {
	switch strings.TrimSpace(state) {
	case "pausedDL", "pausedUP", "stoppedDL", "stoppedUP":
		return true
	default:
		return false
	}
}

func isErrorState(state string) bool {
	switch strings.TrimSpace(state) {
	case "error", "missingFiles":
		return true
	default:
		return false
	}
}

func isCompletedTorrent(t model.QBTorrent) bool {
	if t.Progress < 0.9999 {
		return false
	}
	switch strings.TrimSpace(t.State) {
	case "error", "missingFiles", "checkingDL", "checkingUP", "checkingResumeData", "moving", "metaDL":
		return false
	default:
		return true
	}
}

type torrentClassifier struct {
	brushCat  string
	movieCat  string
	tvCat     string
	animeCat  string
	brushTags map[string]struct{}
}

func newTorrentClassifier(cfg *config.Config) torrentClassifier {
	dp := cfg.QBittorrent.DownloadPlan
	tagPrefix := strings.TrimSpace(cfg.QBittorrent.TagPrefix)
	brushTag := firstNonEmpty(cfg.Brush.DefaultTag, "BRUSH")

	brushTags := make(map[string]struct{}, 4)
	if brushTag != "" {
		brushTags[strings.ToLower(brushTag)] = struct{}{}
	}
	for _, part := range strings.Split(dp.Brush.Tags, ",") {
		pt := strings.TrimSpace(part)
		if pt == "" {
			continue
		}
		if tagPrefix != "" && strings.EqualFold(pt, tagPrefix) {
			continue
		}
		brushTags[strings.ToLower(pt)] = struct{}{}
	}

	return torrentClassifier{
		brushCat:  firstNonEmpty(dp.Brush.Category, cfg.Brush.DefaultCategory),
		movieCat:  strings.TrimSpace(dp.Movie.Category),
		tvCat:     strings.TrimSpace(dp.TV.Category),
		animeCat:  strings.TrimSpace(dp.Anime.Category),
		brushTags: brushTags,
	}
}

func (c *torrentClassifier) classify(t model.QBTorrent) (source string, mediaType model.MediaType, organized bool) {
	isBrushTag := false
	for rest := t.Tags; rest != ""; {
		var part string
		if idx := strings.IndexByte(rest, ','); idx >= 0 {
			part = rest[:idx]
			rest = rest[idx+1:]
		} else {
			part = rest
			rest = ""
		}
		tag := strings.TrimSpace(part)
		if tag == "" {
			continue
		}
		if tag == "已整理" {
			organized = true
		}
		if !isBrushTag {
			lt := strings.ToLower(tag)
			if strings.HasPrefix(lt, "nt_brush_") {
				isBrushTag = true
			} else if _, ok := c.brushTags[lt]; ok {
				isBrushTag = true
			}
		}
	}

	cat := strings.TrimSpace(t.Category)
	if isBrushTag || (c.brushCat != "" && strings.EqualFold(cat, c.brushCat)) {
		return "brush", model.MediaTypeOther, organized
	}
	if c.movieCat != "" && strings.EqualFold(cat, c.movieCat) {
		return "external", model.MediaTypeMovie, organized
	}
	if c.tvCat != "" && strings.EqualFold(cat, c.tvCat) {
		return "external", model.MediaTypeTV, organized
	}
	if c.animeCat != "" && strings.EqualFold(cat, c.animeCat) {
		return "external", model.MediaTypeAnime, organized
	}
	return "external", model.MediaTypeOther, organized
}

func pendingMatchesTorrent(p model.DownloadTask, t model.QBTorrent) bool {
	if p.Category != "" && t.Category != "" && !strings.EqualFold(strings.TrimSpace(p.Category), strings.TrimSpace(t.Category)) {
		return false
	}
	tName := strings.ToLower(strings.TrimSpace(t.Name))
	if tName != "" {
		if pTitle := strings.ToLower(strings.TrimSpace(p.Title)); pTitle != "" {
			if tName == pTitle || strings.Contains(tName, pTitle) || strings.Contains(pTitle, tName) {
				return true
			}
		}
		if pName := strings.ToLower(strings.TrimSpace(p.Name)); pName != "" &&
			!strings.HasPrefix(pName, "http://") && !strings.HasPrefix(pName, "https://") && !strings.HasPrefix(pName, "magnet:") {
			if tName == pName || strings.Contains(tName, pName) {
				return true
			}
		}
	}
	normP := strings.TrimRight(strings.ReplaceAll(strings.TrimSpace(p.SavePath), "\\", "/"), "/")
	normT := strings.TrimRight(strings.ReplaceAll(strings.TrimSpace(t.SavePath), "\\", "/"), "/")
	if p.Title == "" && p.Category != "" && strings.EqualFold(strings.TrimSpace(p.Category), strings.TrimSpace(t.Category)) &&
		normP != "" && normP == normT && t.AddedOn > 0 && !p.CreatedAt.IsZero() {
		diff := t.AddedOn - p.CreatedAt.Unix()
		if diff < 0 {
			diff = -diff
		}
		if diff <= 600 {
			return true
		}
	}
	return false
}

func effectiveTorrentSize(t model.QBTorrent) int64 {
	if t.Size > 0 {
		return t.Size
	}
	return t.TotalSize
}

func buildPlannedTags(prefix, configured, fallbackTypeTag string) string {
	var tags []string
	seen := make(map[string]struct{})
	add := func(raw string) {
		for _, part := range strings.Split(raw, ",") {
			p := strings.TrimSpace(part)
			if p == "" {
				continue
			}
			key := strings.ToLower(p)
			if _, ok := seen[key]; ok {
				continue
			}
			seen[key] = struct{}{}
			tags = append(tags, p)
		}
	}

	if prefix != "" {
		add(prefix)
	}
	if strings.TrimSpace(configured) != "" {
		add(configured)
	} else if fallbackTypeTag != "" {
		add(fallbackTypeTag)
	}
	return strings.Join(tags, ",")
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if s := strings.TrimSpace(v); s != "" {
			return s
		}
	}
	return ""
}

func hasTag(rawTags, want string) bool {
	want = strings.TrimSpace(want)
	if want == "" || strings.TrimSpace(rawTags) == "" {
		return false
	}
	for _, part := range strings.Split(rawTags, ",") {
		if strings.EqualFold(strings.TrimSpace(part), want) {
			return true
		}
	}
	return false
}

func deterministicPlaceholderHash(req SubmitRequest, category, savePath string) string {
	h := sha256.New()
	_, _ = h.Write([]byte(strings.TrimSpace(req.URL)))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(strings.TrimSpace(req.Filename)))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(strings.TrimSpace(req.Title)))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(category))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(savePath))
	if len(req.TorrentData) > 0 {
		_, _ = h.Write([]byte{0})
		_, _ = h.Write(req.TorrentData)
	}
	return "pending-" + hex.EncodeToString(h.Sum(nil))[:16]
}

func extractMagnetInfoHash(rawURL string) string {
	trimmed := strings.TrimSpace(rawURL)
	if !strings.HasPrefix(strings.ToLower(trimmed), "magnet:") {
		return ""
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		return ""
	}
	v2Fallback := ""
	for _, rawXT := range u.Query()["xt"] {
		xt := strings.TrimSpace(rawXT)
		lower := strings.ToLower(xt)
		if strings.HasPrefix(lower, "urn:btih:") {
			val := strings.TrimSpace(xt[len("urn:btih:"):])
			if len(val) == 40 {
				if _, err := hex.DecodeString(val); err == nil {
					return strings.ToLower(val)
				}
			}
			if len(val) == 32 {
				if decoded, err := base32.StdEncoding.WithPadding(base32.NoPadding).DecodeString(strings.ToUpper(val)); err == nil && len(decoded) == 20 {
					return hex.EncodeToString(decoded)
				}
			}
		}
		if v2Fallback == "" && strings.HasPrefix(lower, "urn:btmh:1220") {
			val := strings.TrimSpace(xt[len("urn:btmh:1220"):])
			if len(val) == 64 {
				if _, err := hex.DecodeString(val); err == nil {
					v2Fallback = strings.ToLower(val[:40])
				}
			}
		}
	}
	return v2Fallback
}

// extractTorrentInfoHash parses a bencoded .torrent payload and computes qBittorrent's
// 40-char lowercase hex torrent hash: SHA-1(info) when "pieces" is present (v1 or v1+v2
// hybrid), or truncated SHA-256(info)[:20] when BEP 52 "meta version" == 2 without "pieces".
func extractTorrentInfoHash(data []byte) string {
	if len(data) < 2 || data[0] != 'd' {
		return ""
	}
	pos := 1
	for pos < len(data) && data[pos] != 'e' {
		key, nextPos, ok := parseBencodeBytes(data, pos)
		if !ok {
			return ""
		}
		valStart := nextPos
		valEnd, ok := skipBencodeValue(data, valStart, 0)
		if !ok {
			return ""
		}
		if string(key) == "info" {
			infoBytes := data[valStart:valEnd]
			if len(infoBytes) < 2 || infoBytes[0] != 'd' || infoBytes[len(infoBytes)-1] != 'e' {
				return ""
			}
			hasPieces := false
			metaVersion := int64(0)
			p := 1
			for p < len(infoBytes) && infoBytes[p] != 'e' {
				k, vStart, ok := parseBencodeBytes(infoBytes, p)
				if !ok {
					return ""
				}
				vEnd, ok := skipBencodeValue(infoBytes, vStart, 0)
				if !ok {
					return ""
				}
				switch string(k) {
				case "pieces":
					hasPieces = true
				case "meta version":
					if v, ok := parseBencodeInt(infoBytes[vStart:vEnd]); ok {
						metaVersion = v
					}
				}
				p = vEnd
			}
			if p != len(infoBytes)-1 {
				return ""
			}
			if hasPieces {
				sum := sha1.Sum(infoBytes)
				return hex.EncodeToString(sum[:])
			}
			if metaVersion == 2 {
				sum := sha256.Sum256(infoBytes)
				return hex.EncodeToString(sum[:20])
			}
			return ""
		}
		pos = valEnd
	}
	return ""
}

func parseBencodeInt(raw []byte) (int64, bool) {
	if len(raw) < 3 || raw[0] != 'i' || raw[len(raw)-1] != 'e' {
		return 0, false
	}
	v, err := strconv.ParseInt(string(raw[1:len(raw)-1]), 10, 64)
	if err != nil {
		return 0, false
	}
	return v, true
}

func parseBencodeBytes(data []byte, pos int) ([]byte, int, bool) {
	if pos >= len(data) || data[pos] < '0' || data[pos] > '9' {
		return nil, 0, false
	}
	colon := pos
	for colon < len(data) && data[colon] != ':' {
		if data[colon] < '0' || data[colon] > '9' {
			return nil, 0, false
		}
		colon++
	}
	if colon >= len(data) || colon == pos {
		return nil, 0, false
	}
	n, err := strconv.Atoi(string(data[pos:colon]))
	if err != nil || n < 0 {
		return nil, 0, false
	}
	start := colon + 1
	if start+n > len(data) || start+n < start {
		return nil, 0, false
	}
	return data[start : start+n], start + n, true
}

func skipBencodeValue(data []byte, pos, depth int) (int, bool) {
	if depth > 64 || pos >= len(data) {
		return 0, false
	}
	switch data[pos] {
	case 'i':
		end := pos + 1
		if end < len(data) && data[end] == '-' {
			end++
		}
		digitStart := end
		for end < len(data) && data[end] != 'e' {
			if data[end] < '0' || data[end] > '9' {
				return 0, false
			}
			end++
		}
		if end >= len(data) || end == digitStart {
			return 0, false
		}
		return end + 1, true
	case 'l':
		p := pos + 1
		for p < len(data) && data[p] != 'e' {
			var ok bool
			p, ok = skipBencodeValue(data, p, depth+1)
			if !ok {
				return 0, false
			}
		}
		if p >= len(data) {
			return 0, false
		}
		return p + 1, true
	case 'd':
		p := pos + 1
		for p < len(data) && data[p] != 'e' {
			var ok bool
			_, p, ok = parseBencodeBytes(data, p)
			if !ok {
				return 0, false
			}
			p, ok = skipBencodeValue(data, p, depth+1)
			if !ok {
				return 0, false
			}
		}
		if p >= len(data) {
			return 0, false
		}
		return p + 1, true
	default:
		if data[pos] >= '0' && data[pos] <= '9' {
			_, next, ok := parseBencodeBytes(data, pos)
			return next, ok
		}
		return 0, false
	}
}

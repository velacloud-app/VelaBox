package brush

import (
	"context"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/base32"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"velabox/internal/applog"
	"velabox/internal/config"
	"velabox/internal/model"
	"velabox/internal/mteam"
	"velabox/internal/qb"
	"velabox/internal/store"
)

// SpaceGuardChecker reports whether the disk space guard circuit breaker is open for a path.
type SpaceGuardChecker interface {
	IsMountCircuitOpen(path string) bool
}

// ErrSpaceGuardCircuitOpen is returned when a brush task is blocked because its target
// mount has tripped the disk space guard circuit breaker.
var ErrSpaceGuardCircuitOpen = errors.New("磁盘空间超过安全阈值且熔断保护已开启，已阻止提交新刷流种子")

// QBClient defines the minimal qBittorrent interface required by the brush engine,
// decoupling internal/brush from internal/qb.
type QBClient interface {
	ListTorrents(ctx context.Context, hashes []string, category string, tag string) ([]model.QBTorrent, error)
	GetTorrentFiles(ctx context.Context, hash string) ([]model.QBTorrentFile, error)
	AddTorrentFile(ctx context.Context, filename string, data []byte, savePath, category, tags string, paused bool, upLimitKB, dlLimitKB int64) error
	AddTorrentURL(ctx context.Context, url, savePath, category, tags string, paused bool, upLimitKB, dlLimitKB int64) error
	SetFilePriority(ctx context.Context, hash string, fileIDs []int, priority int) error
	SetDownloadLimit(ctx context.Context, hashes []string, limitBytesPerSec int64) error
	DeleteTorrents(ctx context.Context, hashes []string, deleteFiles bool) error
}

// qbResumer is an optional interface that a qB client may implement to resume
// paused torrents after fraction-download file priority selection.
type qbResumer interface {
	ResumeTorrents(ctx context.Context, hashes []string) error
}

// qbUploadLimiter is an optional interface for syncing brush upload speed limits.
type qbUploadLimiter interface {
	SetUploadLimit(ctx context.Context, hashes []string, limitBytesPerSec int64) error
}

// qbVersioner is an optional lightweight health-check interface used by GetStats
// when there are no active brush torrents to query from qBittorrent.
type qbVersioner interface {
	GetVersion(ctx context.Context) (string, error)
}

// qbSnapshotLister is an optional read-only fast-path interface used by UI endpoints
// (GetStats, ListTorrentsDetailed*) to reuse a shared SWR qBittorrent torrent snapshot
// instead of issuing multi-batch hash HTTP queries on every page visit.
type qbSnapshotLister interface {
	ListTorrentsSnapshot(ctx context.Context) ([]model.QBTorrent, error)
}

const brushUILiveTimeout = 4 * time.Second

// MTeamClient defines the M-Team operations required by the brush engine,
// matching *mteam.Client.
type MTeamClient interface {
	ParseRSS(ctx context.Context, rssURL string) ([]model.MTeamTorrent, error)
	GetDetail(ctx context.Context, torrentIDOrURL string) (*model.MTeamTorrent, error)
	Search(ctx context.Context, opts mteam.SearchOptions) ([]model.MTeamTorrent, int, error)
	FetchLargePacks(ctx context.Context, minGB float64, categories []string) ([]model.MTeamTorrent, error)
	GenDownloadURL(ctx context.Context, torrentIDOrURL string) (string, error)
	DownloadTorrentBytes(ctx context.Context, downloadURL string) ([]byte, error)
}

// RunResult summarizes the outcome of a single brush task execution.
type RunResult struct {
	TaskID      int64    `json:"task_id"`
	TaskName    string   `json:"task_name"`
	SourceType  string   `json:"source_type"`
	Fetched     int      `json:"fetched"`
	Enriched    int      `json:"enriched"`
	FilteredOut int      `json:"filtered_out"`
	Duplicates  int      `json:"duplicates"`
	Added       int      `json:"added"`
	Fractioned  int      `json:"fractioned"`
	SkipReason  string   `json:"skip_reason,omitempty"`
	Errors      []string `json:"errors,omitempty"`
}

// CleanResult summarizes the outcome of CheckAndCleanTorrents across active brush tasks.
type CleanResult struct {
	TasksChecked     int      `json:"tasks_checked"`
	TorrentsChecked  int      `json:"torrents_checked"`
	SpeedLimited     int      `json:"speed_limited"`
	Deleted          int      `json:"deleted"`
	ProtectedSkipped int      `json:"protected_skipped"`
	MissingRemoved   int      `json:"missing_removed"`
	Errors           []string `json:"errors,omitempty"`
}

// FractionResult describes the outcome of ApplyFractionDownload on a torrent.
type FractionResult struct {
	Hash          string `json:"hash"`
	TotalFiles    int    `json:"total_files"`
	SelectedFiles int    `json:"selected_files"`
	SkippedFiles  int    `json:"skipped_files"`
	OriginalBytes int64  `json:"original_bytes"`
	SelectedBytes int64  `json:"selected_bytes"`
}

var (
	bootNonce       = time.Now().UnixNano()
	tagSeq          atomic.Uint64
	tzLocationCache sync.Map // map[string]*time.Location
	searchModeSet   = map[string]bool{
		"normal":    true,
		"adult":     true,
		"movie":     true,
		"tvshow":    true,
		"waterfall": true,
		"rankings":  true,
		"music":     true,
		"game":      true,
	}
)

// Engine executes M-Team brush tasks and manages brush torrent lifecycle in qBittorrent.
type Engine struct {
	cfgMgr   *config.Manager
	store    *store.Store
	mt       MTeamClient
	qb       QBClient
	nowFn    func() time.Time
	pollWait time.Duration

	runMu        sync.Mutex
	cleanMu      sync.Mutex
	lastRunMu    sync.Mutex
	lastRunAt    map[int64]time.Time
	spaceGuardMu sync.RWMutex
	spaceGuard   SpaceGuardChecker
}

// SetSpaceGuard registers an optional disk space guard checked before executing brush tasks.
func (e *Engine) SetSpaceGuard(sg SpaceGuardChecker) {
	if e == nil {
		return
	}
	e.spaceGuardMu.Lock()
	e.spaceGuard = sg
	e.spaceGuardMu.Unlock()
}

func (e *Engine) getSpaceGuard() SpaceGuardChecker {
	if e == nil {
		return nil
	}
	e.spaceGuardMu.RLock()
	sg := e.spaceGuard
	e.spaceGuardMu.RUnlock()
	return sg
}

func resolveSpaceGuardCheckPath(savePath string, mappings []config.PathMapping) string {
	raw := strings.TrimSpace(savePath)
	if raw == "" {
		return ""
	}
	if len(mappings) > 0 {
		if mapped, err := qb.MapToContainerPath(raw, mappings); err == nil && strings.TrimSpace(mapped) != "" {
			return filepath.FromSlash(mapped)
		}
	}
	return raw
}

// NewEngine creates a new brush Engine.
func NewEngine(cfgMgr *config.Manager, st *store.Store, mt MTeamClient, qb QBClient) *Engine {
	return &Engine{
		cfgMgr:    cfgMgr,
		store:     st,
		mt:        mt,
		qb:        qb,
		nowFn:     time.Now,
		pollWait:  100 * time.Millisecond,
		lastRunAt: make(map[int64]time.Time),
	}
}

// WithClock overrides the clock function used for deadline and age checks (useful in tests).
func (e *Engine) WithClock(fn func() time.Time) *Engine {
	if fn != nil {
		e.nowFn = fn
	}
	return e
}

// WithPollWait overrides the delay between hash-lookup retries after adding a torrent to qB.
func (e *Engine) WithPollWait(d time.Duration) *Engine {
	if d >= 0 {
		e.pollWait = d
	}
	return e
}

func (e *Engine) now() time.Time {
	if e.nowFn != nil {
		return e.nowFn()
	}
	return time.Now()
}

func (e *Engine) getConfig() *config.Config {
	return e.cfgMgr.ReadOnly()
}

func (e *Engine) location() *time.Location {
	return loadCachedLocation(e.getConfig().Server.TZ)
}

func loadCachedLocation(tz string) *time.Location {
	tz = strings.TrimSpace(tz)
	if tz == "" {
		tz = "Asia/Shanghai"
	}
	if cached, ok := tzLocationCache.Load(tz); ok {
		return cached.(*time.Location)
	}
	loc, err := time.LoadLocation(tz)
	if err != nil {
		return time.Local
	}
	actual, _ := tzLocationCache.LoadOrStore(tz, loc)
	return actual.(*time.Location)
}

// --- Convenience CRUD wrappers ---

func (e *Engine) ListTasks() ([]model.BrushTask, error) {
	if e.store == nil {
		return nil, errors.New("store is nil")
	}
	return e.store.ListBrushTasks()
}

func (e *Engine) GetTask(id int64) (*model.BrushTask, error) {
	if e.store == nil {
		return nil, errors.New("store is nil")
	}
	return e.store.GetBrushTask(id)
}

const (
	rssDetailChunkSize   = 8
	rssDetailWorkers     = 3
	maxSearchModeWorkers = 3
)

type runPassCache struct {
	nonBrushHashes map[string]struct{}
	hasNonBrush    bool
	allQB          []model.QBTorrent
	qbByHash       map[string]model.QBTorrent
	hasAllQB       bool
	added          []model.QBTorrent
}

type rssDetailResult struct {
	detail *model.MTeamTorrent
	err    error
}

func normalizeLimitKB(v int64) int64 {
	if v < 0 {
		return 0
	}
	return v
}

func (e *Engine) SaveTask(task *model.BrushTask) (int64, error) {
	if e.store == nil {
		return 0, errors.New("store is nil")
	}
	if task == nil {
		return 0, errors.New("task is nil")
	}
	wasExisting := task.ID > 0
	var (
		hasPrev  bool
		prevDLKB int64
		prevULKB int64
	)
	if wasExisting {
		if prev, err := e.store.GetBrushTask(task.ID); err == nil && prev != nil {
			hasPrev = true
			prevDLKB = prev.Rule.DownloadLimitKB
			prevULKB = prev.Rule.UploadLimitKB
		}
	}
	id, err := e.store.UpsertBrushTask(task)
	if err != nil {
		return 0, err
	}
	if saved, getErr := e.store.GetBrushTask(id); getErr == nil && saved != nil {
		*task = *saved
	}
	// When editing an existing brush task, sync updated speed limits strictly to that
	// task's active brush torrents ONLY if DownloadLimitKB or UploadLimitKB actually changed.
	limitsChanged := !hasPrev ||
		normalizeLimitKB(task.Rule.DownloadLimitKB) != normalizeLimitKB(prevDLKB) ||
		normalizeLimitKB(task.Rule.UploadLimitKB) != normalizeLimitKB(prevULKB)
	if wasExisting && limitsChanged && e.qb != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = e.ApplyTaskSpeedLimits(ctx, task)
	}
	return id, nil
}

// ApplyTaskSpeedLimits enforces a brush task's DownloadLimitKB / UploadLimitKB on its
// active brush torrents in qBittorrent, strictly skipping expired-free 1 B/s throttled
// torrents and any subscribed/non-brush torrents.
func (e *Engine) ApplyTaskSpeedLimits(ctx context.Context, task *model.BrushTask) error {
	if e.store == nil || e.qb == nil || task == nil || task.ID <= 0 {
		return nil
	}
	active, err := e.store.ListActiveBrushTorrents(task.ID)
	if err != nil || len(active) == 0 {
		return err
	}
	nonBrush, err := e.store.ListNonBrushTorrentHashes()
	if err != nil {
		return fmt.Errorf("list non-brush torrent hashes: %w", err)
	}

	var dlHashes []string
	var upHashes []string
	for _, bt := range active {
		h := strings.TrimSpace(bt.Hash)
		if h == "" {
			continue
		}
		if _, exempt := nonBrush[strings.ToLower(h)]; exempt {
			continue
		}
		upHashes = append(upHashes, h)
		// Never override 1 B/s throttle on free-expired torrents.
		if !bt.SpeedLimited {
			dlHashes = append(dlHashes, h)
		}
	}

	ul, hasUploadLimiter := e.qb.(qbUploadLimiter)
	doDL := len(dlHashes) > 0
	doUL := len(upHashes) > 0 && hasUploadLimiter

	dlBytes := int64(0)
	if task.Rule.DownloadLimitKB > 0 {
		dlBytes = task.Rule.DownloadLimitKB * 1024
	}
	upBytes := int64(0)
	if task.Rule.UploadLimitKB > 0 {
		upBytes = task.Rule.UploadLimitKB * 1024
	}

	if doDL && doUL {
		var (
			wg    sync.WaitGroup
			dlErr error
			ulErr error
		)
		wg.Add(2)
		go func() {
			defer wg.Done()
			dlErr = e.qb.SetDownloadLimit(ctx, dlHashes, dlBytes)
		}()
		go func() {
			defer wg.Done()
			ulErr = ul.SetUploadLimit(ctx, upHashes, upBytes)
		}()
		wg.Wait()
		if dlErr != nil {
			return dlErr
		}
		return ulErr
	}
	if doDL {
		return e.qb.SetDownloadLimit(ctx, dlHashes, dlBytes)
	}
	if doUL {
		return ul.SetUploadLimit(ctx, upHashes, upBytes)
	}
	return nil
}

func (e *Engine) DeleteTask(id int64) error {
	if e.store == nil {
		return errors.New("store is nil")
	}
	if err := e.store.DeleteBrushTask(id); err != nil {
		return err
	}
	e.lastRunMu.Lock()
	delete(e.lastRunAt, id)
	e.lastRunMu.Unlock()
	return nil
}

func (e *Engine) ListTorrents(taskID int64) ([]model.BrushTorrent, error) {
	if e.store == nil {
		return nil, errors.New("store is nil")
	}
	return e.store.ListActiveBrushTorrents(taskID)
}

// ListTorrentsDetailed returns brush torrents filtered by taskID and status ("active", "removed", "all"),
// enriching active records with live qBittorrent progress, speeds, ratio, and actual size when available.
func (e *Engine) ListTorrentsDetailed(ctx context.Context, taskID int64, status string, limit int) ([]model.BrushTorrent, error) {
	if e.store == nil {
		return nil, errors.New("store is nil")
	}
	list, err := e.store.ListBrushTorrents(taskID, status, limit)
	if err != nil {
		return nil, err
	}
	return e.enrichBrushTorrentsWithQB(ctx, status, list), nil
}

// ListTorrentsDetailedPaged returns a single page of brush torrents + total matching count,
// enriching only the current page's active torrents with live qBittorrent metrics.
func (e *Engine) ListTorrentsDetailedPaged(ctx context.Context, taskID int64, status string, limit, offset int) ([]model.BrushTorrent, int, error) {
	if e.store == nil {
		return nil, 0, errors.New("store is nil")
	}
	list, total, err := e.store.ListBrushTorrentsPaged(taskID, status, limit, offset)
	if err != nil {
		return nil, 0, err
	}
	return e.enrichBrushTorrentsWithQB(ctx, status, list), total, nil
}

func (e *Engine) enrichBrushTorrentsWithQB(ctx context.Context, status string, list []model.BrushTorrent) []model.BrushTorrent {
	if len(list) == 0 || e.qb == nil || strings.EqualFold(strings.TrimSpace(status), "removed") {
		return list
	}

	var activeHashes []string
	for _, bt := range list {
		if !bt.Removed && strings.TrimSpace(bt.Hash) != "" {
			activeHashes = append(activeHashes, bt.Hash)
		}
	}
	if len(activeHashes) == 0 {
		return list
	}

	if ctx == nil {
		ctx = context.Background()
	}
	qbCtx, cancel := context.WithTimeout(ctx, brushUILiveTimeout)
	defer cancel()

	var (
		qbList []model.QBTorrent
		qbErr  error
	)
	if snap, ok := e.qb.(qbSnapshotLister); ok {
		qbList, qbErr = snap.ListTorrentsSnapshot(qbCtx)
	} else {
		qbList, qbErr = e.qb.ListTorrents(qbCtx, activeHashes, "", "")
	}
	if qbErr != nil {
		return list
	}
	qbByHash := make(map[string]model.QBTorrent, len(qbList))
	for _, qt := range qbList {
		qbByHash[strings.ToLower(strings.TrimSpace(qt.Hash))] = qt
	}

	for i := range list {
		if list[i].Removed || list[i].Hash == "" {
			continue
		}
		qt, ok := qbByHash[strings.ToLower(strings.TrimSpace(list[i].Hash))]
		if !ok {
			continue
		}
		if qt.Size > 0 {
			list[i].LiveSize = qt.Size
		}
		list[i].Progress = qt.Progress
		list[i].State = qt.State
		list[i].DlSpeed = qt.DlSpeed
		list[i].UpSpeed = qt.UpSpeed
		list[i].Ratio = qt.Ratio
		if qt.Uploaded > list[i].Uploaded {
			list[i].Uploaded = qt.Uploaded
		}
		if qt.Downloaded > list[i].Downloaded {
			list[i].Downloaded = qt.Downloaded
		}
	}
	return list
}

// GetStats aggregates cumulative database statistics and real-time qBittorrent metrics
// across all brush tasks. Live counts/speeds/volumes strictly count brush torrents only
// and exclude subscribed/wanted media downloads.
func (e *Engine) GetStats(ctx context.Context) (*model.BrushStats, error) {
	if e.store == nil {
		return nil, errors.New("store is nil")
	}
	tasks, err := e.store.ListBrushTasks()
	if err != nil {
		return nil, fmt.Errorf("list brush tasks: %w", err)
	}
	activeTorrents, err := e.store.ListActiveBrushTorrents(0)
	if err != nil {
		return nil, fmt.Errorf("list active brush torrents: %w", err)
	}
	nonBrush, _ := e.store.ListNonBrushTorrentHashes()

	byTask := make(map[int64][]model.BrushTorrent)
	hashes := make([]string, 0, len(activeTorrents))
	seenHash := make(map[string]struct{}, len(activeTorrents))
	for _, bt := range activeTorrents {
		h := strings.TrimSpace(bt.Hash)
		lh := strings.ToLower(h)
		if lh != "" {
			if _, exempt := nonBrush[lh]; exempt {
				continue
			}
			if _, seen := seenHash[lh]; !seen {
				seenHash[lh] = struct{}{}
				hashes = append(hashes, h)
			}
		}
		byTask[bt.TaskID] = append(byTask[bt.TaskID], bt)
	}

	var qbByHash map[string]model.QBTorrent
	qbConnected := false
	if e.qb != nil {
		if ctx == nil {
			ctx = context.Background()
		}
		qbCtx, cancel := context.WithTimeout(ctx, brushUILiveTimeout)
		defer cancel()

		if len(hashes) > 0 {
			var (
				qtList []model.QBTorrent
				qbErr  error
			)
			if snap, ok := e.qb.(qbSnapshotLister); ok {
				qtList, qbErr = snap.ListTorrentsSnapshot(qbCtx)
			} else {
				qtList, qbErr = e.qb.ListTorrents(qbCtx, hashes, "", "")
			}
			if qbErr == nil {
				qbConnected = true
				qbByHash = make(map[string]model.QBTorrent, len(qtList))
				for _, qt := range qtList {
					qbByHash[strings.ToLower(strings.TrimSpace(qt.Hash))] = qt
				}
			}
		} else if ver, ok := e.qb.(qbVersioner); ok {
			if _, qbErr := ver.GetVersion(qbCtx); qbErr == nil {
				qbConnected = true
			}
		} else if snap, ok := e.qb.(qbSnapshotLister); ok {
			if _, qbErr := snap.ListTorrentsSnapshot(qbCtx); qbErr == nil {
				qbConnected = true
			}
		} else {
			if _, qbErr := e.qb.ListTorrents(qbCtx, nil, "", ""); qbErr == nil {
				qbConnected = true
			}
		}
	}

	stats := &model.BrushStats{
		QBConnected: qbConnected,
		TotalTasks:  len(tasks),
		Tasks:       make([]model.BrushTaskStats, 0, len(tasks)),
	}

	for _, t := range tasks {
		switch t.State {
		case "Y":
			stats.ActiveTasks++
		case "S":
			stats.SeedOnlyTasks++
		default:
			stats.StoppedTasks++
		}

		ts := model.BrushTaskStats{
			TaskID:           t.ID,
			Name:             t.Name,
			State:            t.State,
			MaxSeedSizeBytes: int64(t.Rule.MaxSeedSizeGB * float64(bytesPerGB)),
			DownloadCount:    t.DownloadCount,
			RemoveCount:      t.RemoveCount,
			DownloadBytes:    t.DownloadBytes,
			UploadBytes:      t.UploadBytes,
		}

		for _, bt := range byTask[t.ID] {
			liveKey := strings.ToLower(strings.TrimSpace(bt.Hash))
			if qbConnected && liveKey != "" {
				qt, exists := qbByHash[liveKey]
				if !exists {
					// Already removed in qBittorrent; don't inflate live active size/count.
					continue
				}
				if bt.SpeedLimited {
					ts.SpeedLimitedCount++
				}
				ts.ActiveCount++
				if isDownloadingTorrent(qt) {
					ts.DownloadingCount++
				} else {
					ts.SeedingCount++
				}
				sz := qt.Size
				if sz <= 0 {
					sz = bt.Size
				}
				ts.ActiveSizeBytes += sz
				ts.LiveUploadSpeed += qt.UpSpeed
				ts.LiveDownloadSpeed += qt.DlSpeed
				if delta := qt.Uploaded - bt.Uploaded; delta > 0 {
					ts.UploadBytes += delta
				}
				if delta := qt.Downloaded - bt.Downloaded; delta > 0 {
					ts.DownloadBytes += delta
				}
			} else {
				if bt.SpeedLimited {
					ts.SpeedLimitedCount++
				}
				ts.ActiveCount++
				ts.ActiveSizeBytes += bt.Size
			}
		}

		if ts.MaxSeedSizeBytes > 0 {
			ts.UsagePercent = float64(ts.ActiveSizeBytes) * 100 / float64(ts.MaxSeedSizeBytes)
			if t.State != "N" {
				stats.MaxSeedSizeBytes += ts.MaxSeedSizeBytes
			}
		}
		if ts.DownloadBytes > 0 {
			ts.Ratio = float64(ts.UploadBytes) / float64(ts.DownloadBytes)
		}

		stats.ActiveTorrents += ts.ActiveCount
		stats.DownloadingCount += ts.DownloadingCount
		stats.SeedingCount += ts.SeedingCount
		stats.SpeedLimitedCount += ts.SpeedLimitedCount
		stats.ActiveSizeBytes += ts.ActiveSizeBytes
		stats.LiveUploadSpeed += ts.LiveUploadSpeed
		stats.LiveDownloadSpeed += ts.LiveDownloadSpeed
		stats.TotalDownloads += ts.DownloadCount
		stats.TotalRemoves += ts.RemoveCount
		stats.TotalDownloadByte += ts.DownloadBytes
		stats.TotalUploadByte += ts.UploadBytes
		stats.Tasks = append(stats.Tasks, ts)
	}

	if stats.TotalDownloadByte > 0 {
		stats.OverallRatio = float64(stats.TotalUploadByte) / float64(stats.TotalDownloadByte)
	}
	return stats, nil
}

// RunAllActive executes RunTask for every brush task in active ("Y") state whose IntervalMin has elapsed.
// It shares a pass-level cache across all due tasks in the same sweep to avoid redundant
// ListNonBrushTorrentHashes and full qB ListTorrents(nil) calls.
func (e *Engine) RunAllActive(ctx context.Context) ([]RunResult, error) {
	if e.store == nil {
		return nil, errors.New("store is nil")
	}
	tasks, err := e.store.ListBrushTasks()
	if err != nil {
		return nil, fmt.Errorf("list brush tasks: %w", err)
	}

	now := e.now()
	dueTasks := make([]model.BrushTask, 0, len(tasks))
	for _, t := range tasks {
		if t.State != "Y" {
			continue
		}
		if t.IntervalMin > 0 {
			e.lastRunMu.Lock()
			lastRun, hasRun := e.lastRunAt[t.ID]
			e.lastRunMu.Unlock()
			if hasRun && now.Sub(lastRun) < time.Duration(t.IntervalMin)*time.Minute {
				continue
			}
		}
		dueTasks = append(dueTasks, t)
	}

	results := make([]RunResult, 0, len(dueTasks))
	if len(dueTasks) == 0 {
		return results, nil
	}

	e.runMu.Lock()
	defer e.runMu.Unlock()

	nonBrushHashes, _ := e.store.ListNonBrushTorrentHashes()
	passCache := &runPassCache{
		nonBrushHashes: nonBrushHashes,
		hasNonBrush:    true,
	}

	for _, t := range dueTasks {
		if err := ctx.Err(); err != nil {
			return results, err
		}
		res, runErr := e.runTaskLocked(ctx, t.ID, passCache)
		if res == nil {
			res = &RunResult{
				TaskID:     t.ID,
				TaskName:   t.Name,
				SourceType: t.SourceType,
			}
		}
		if runErr != nil {
			res.Errors = append(res.Errors, runErr.Error())
		}
		results = append(results, *res)
	}
	return results, nil
}

func (e *Engine) recordTaskRun(taskID int64, at time.Time) {
	e.lastRunMu.Lock()
	if e.lastRunAt == nil {
		e.lastRunAt = make(map[int64]time.Time)
	}
	e.lastRunAt[taskID] = at
	e.lastRunMu.Unlock()
}

// RunTask executes a single brush task by ID: fetches candidates, enriches RSS items if needed,
// filters by BrushRule, deduplicates, submits to qBittorrent (with optional fraction download),
// and persists BrushTorrent records & task statistics.
func (e *Engine) RunTask(ctx context.Context, taskID int64) (res *RunResult, err error) {
	if e.store == nil {
		return nil, errors.New("store is nil")
	}
	if e.mt == nil {
		return nil, errors.New("mteam client is nil")
	}
	if e.qb == nil {
		return nil, errors.New("qbittorrent client is nil")
	}

	e.runMu.Lock()
	defer e.runMu.Unlock()

	res, err = e.runTaskLocked(ctx, taskID, nil)
	if err != nil {
		applog.Errorf("brush", "刷流任务 #%d 执行失败: %v", taskID, err)
		return res, err
	}
	if res != nil {
		switch {
		case len(res.Errors) > 0:
			applog.Warnf("brush", "刷流任务「%s」结束（含 %d 条异常）：抓取 %d，过滤 %d，重复 %d，新增下载 %d（首条异常: %s）",
				res.TaskName, len(res.Errors), res.Fetched, res.FilteredOut, res.Duplicates, res.Added, res.Errors[0])
		case res.SkipReason != "":
			applog.Infof("brush", "刷流任务「%s」已跳过：%s", res.TaskName, res.SkipReason)
		case res.Added > 0:
			applog.Infof("brush", "刷流任务「%s」完成：抓取 %d，过滤 %d，重复 %d，新增下载 %d（部分下载 %d）",
				res.TaskName, res.Fetched, res.FilteredOut, res.Duplicates, res.Added, res.Fractioned)
		default:
			applog.Debugf("brush", "刷流任务「%s」巡检无新种子：抓取 %d，过滤 %d，重复 %d",
				res.TaskName, res.Fetched, res.FilteredOut, res.Duplicates)
		}
	}
	return res, nil
}

func (e *Engine) runTaskLocked(ctx context.Context, taskID int64, passCache *runPassCache) (*RunResult, error) {
	if e.store == nil {
		return nil, errors.New("store is nil")
	}
	if e.mt == nil {
		return nil, errors.New("mteam client is nil")
	}
	if e.qb == nil {
		return nil, errors.New("qbittorrent client is nil")
	}

	task, err := e.store.GetBrushTask(taskID)
	if err != nil {
		return nil, fmt.Errorf("get brush task %d: %w", taskID, err)
	}

	res := &RunResult{
		TaskID:     task.ID,
		TaskName:   task.Name,
		SourceType: task.SourceType,
	}

	// Only state "Y" downloads new torrents ("S" is seed-only, "N" is stopped).
	if task.State != "Y" {
		if task.State == "S" {
			res.SkipReason = "任务当前为仅保种 (S)，不会拉取新种"
		} else {
			res.SkipReason = "任务已停用 (N)"
		}
		return res, nil
	}

	cfg := e.getConfig()
	savePath := firstNonEmpty(task.SavePath, cfg.Brush.DefaultSavePath, cfg.QBittorrent.DownloadPlan.Brush.SavePath)
	category := firstNonEmpty(task.Category, cfg.Brush.DefaultCategory, cfg.QBittorrent.DownloadPlan.Brush.Category)
	baseTags := firstNonEmpty(task.Tags, cfg.Brush.DefaultTag, cfg.QBittorrent.DownloadPlan.Brush.Tags)

	if sg := e.getSpaceGuard(); sg != nil {
		if checkPath := resolveSpaceGuardCheckPath(savePath, cfg.QBittorrent.PathMappings); checkPath != "" && sg.IsMountCircuitOpen(checkPath) {
			return nil, fmt.Errorf("%w (目录: %s)", ErrSpaceGuardCircuitOpen, checkPath)
		}
	}

	e.recordTaskRun(task.ID, e.now())

	compiledRule, err := compileBrushRule(task.Rule)
	if err != nil {
		return res, err
	}

	// Capacity check: current active brush torrent size & downloading brush count.
	// Subscribed / wanted media downloads are strictly excluded from all brush size and concurrency limits.
	activeTorrents, err := e.store.ListActiveBrushTorrents(task.ID)
	if err != nil {
		return res, fmt.Errorf("list active brush torrents: %w", err)
	}
	var nonBrushHashes map[string]struct{}
	if passCache != nil && passCache.hasNonBrush {
		nonBrushHashes = passCache.nonBrushHashes
	} else {
		nonBrushHashes, _ = e.store.ListNonBrushTorrentHashes()
		if passCache != nil {
			passCache.nonBrushHashes = nonBrushHashes
			passCache.hasNonBrush = true
		}
	}

	maxSeedBytes := int64(task.Rule.MaxSeedSizeGB * float64(bytesPerGB))
	var (
		allQB     []model.QBTorrent
		qbByHash  map[string]model.QBTorrent
		hasLiveQB bool
	)
	if task.Rule.MaxDownloading > 0 {
		if passCache != nil && passCache.hasAllQB {
			allQB = passCache.allQB
			qbByHash = passCache.qbByHash
			hasLiveQB = true
		} else {
			list, qbErr := e.qb.ListTorrents(ctx, nil, "", "")
			if qbErr != nil {
				return res, fmt.Errorf("list qb torrents for capacity check: %w", qbErr)
			}
			allQB = list
			hasLiveQB = true
			qbByHash = make(map[string]model.QBTorrent, len(list))
			for _, qt := range list {
				if lh := strings.ToLower(strings.TrimSpace(qt.Hash)); lh != "" {
					qbByHash[lh] = qt
				}
			}
			if passCache != nil {
				for _, added := range passCache.added {
					lh := strings.ToLower(strings.TrimSpace(added.Hash))
					if lh != "" {
						if _, exists := qbByHash[lh]; exists {
							continue
						}
						qbByHash[lh] = added
					}
					allQB = append(allQB, added)
				}
				passCache.allQB = allQB
				passCache.qbByHash = qbByHash
				passCache.hasAllQB = true
			}
		}
	} else if maxSeedBytes > 0 && len(activeTorrents) > 0 {
		if passCache != nil && passCache.hasAllQB {
			qbByHash = passCache.qbByHash
			hasLiveQB = true
		} else {
			// Only fetch live sizes for this task's active brush hashes instead of listing every qB torrent.
			activeHashes := make([]string, 0, len(activeTorrents))
			seenHash := make(map[string]struct{}, len(activeTorrents))
			for _, bt := range activeTorrents {
				h := strings.TrimSpace(bt.Hash)
				lh := strings.ToLower(h)
				if lh == "" {
					continue
				}
				if _, exempt := nonBrushHashes[lh]; exempt {
					continue
				}
				if _, seen := seenHash[lh]; seen {
					continue
				}
				seenHash[lh] = struct{}{}
				activeHashes = append(activeHashes, h)
			}
			if len(activeHashes) > 0 {
				if list, qbErr := e.qb.ListTorrents(ctx, activeHashes, "", ""); qbErr == nil {
					hasLiveQB = true
					qbByHash = make(map[string]model.QBTorrent, len(list))
					for _, qt := range list {
						qbByHash[strings.ToLower(strings.TrimSpace(qt.Hash))] = qt
					}
				}
			}
		}
	}

	var currentSeedBytes int64
	for _, bt := range activeTorrents {
		lh := strings.ToLower(strings.TrimSpace(bt.Hash))
		if lh != "" {
			if _, exempt := nonBrushHashes[lh]; exempt {
				continue
			}
			if hasLiveQB {
				if qt, ok := qbByHash[lh]; ok {
					if qt.Size > 0 {
						currentSeedBytes += qt.Size
					} else {
						currentSeedBytes += bt.Size
					}
				}
				continue
			}
		}
		currentSeedBytes += bt.Size
	}
	if maxSeedBytes > 0 && currentSeedBytes >= maxSeedBytes {
		res.SkipReason = "已达最大做种体积上限，跳过新增"
		return res, nil
	}

	// Capacity check: currently downloading brush torrents in qBittorrent (excluding subscribed media)
	downloadingCount := 0
	if task.Rule.MaxDownloading > 0 {
		exemptMatcher := newMediaExemptMatcher(nonBrushHashes, cfg, savePath, category, baseTags)
		for _, qt := range allQB {
			if !isDownloadingTorrent(qt) {
				continue
			}
			if exemptMatcher.isExempt(qt) {
				continue
			}
			downloadingCount++
		}
		if downloadingCount >= task.Rule.MaxDownloading {
			res.SkipReason = "已达最大同时下载数上限，跳过新增"
			return res, nil
		}
	}

	// Fetch candidate torrents according to source_type
	candidates, err := e.fetchCandidates(ctx, task, cfg)
	if err != nil {
		return res, err
	}
	res.Fetched = len(candidates)

	// Pre-batch candidate deduplication in 1-2 indexed IN (...) queries instead of N×2 queries.
	enclosures := make([]string, 0, len(candidates))
	mteamIDs := make([]string, 0, len(candidates))
	for _, item := range candidates {
		enc := firstNonEmpty(item.DownloadURL, item.PageURL)
		if enc != "" {
			enclosures = append(enclosures, enc)
		}
		mtID := item.ID
		if mtID == "" {
			mtID = mteam.ExtractTorrentID(enc)
		}
		if mtID != "" {
			mteamIDs = append(mteamIDs, mtID)
		}
	}
	handledEnc, handledMT, batchDedupErr := e.store.FindHandledBrushTorrents(enclosures, mteamIDs)
	if batchDedupErr != nil {
		res.Errors = append(res.Errors, fmt.Sprintf("batch dedup check: %v", batchDedupErr))
		handledEnc = make(map[string]struct{})
		handledMT = make(map[string]struct{})
	}

	now := e.now().In(e.location())
	sourceType := strings.ToLower(strings.TrimSpace(task.SourceType))
	if sourceType == "" {
		sourceType = "rss"
	}

	var addedCount int64
	defer func() {
		if addedCount > 0 {
			if err := e.store.IncrementBrushTaskStats(task.ID, addedCount, 0, 0, 0); err != nil {
				res.Errors = append(res.Errors, fmt.Sprintf("update task stats: %v", err))
			}
		}
	}()

	chunkSize := len(candidates)
	if sourceType == "rss" && chunkSize > rssDetailChunkSize {
		chunkSize = rssDetailChunkSize
	}
	if chunkSize <= 0 {
		chunkSize = 1
	}

	capacityReached := false
	for chunkStart := 0; chunkStart < len(candidates) && !capacityReached; chunkStart += chunkSize {
		if err := ctx.Err(); err != nil {
			return res, err
		}
		if task.Rule.MaxDownloading > 0 && downloadingCount >= task.Rule.MaxDownloading {
			break
		}
		if maxSeedBytes > 0 && currentSeedBytes >= maxSeedBytes {
			break
		}

		chunkEnd := min(chunkStart+chunkSize, len(candidates))
		chunk := candidates[chunkStart:chunkEnd]

		var prefetched map[string]rssDetailResult
		if sourceType == "rss" && batchDedupErr == nil {
			prefetched = e.prefetchRSSDetails(ctx, chunk, compiledRule, now, handledEnc, handledMT)
		}

		for _, item := range chunk {
			if err := ctx.Err(); err != nil {
				return res, err
			}

			// Capacity guard before processing next torrent
			if task.Rule.MaxDownloading > 0 && downloadingCount >= task.Rule.MaxDownloading {
				capacityReached = true
				break
			}
			if maxSeedBytes > 0 && currentSeedBytes >= maxSeedBytes {
				capacityReached = true
				break
			}

			enclosureKey := firstNonEmpty(item.DownloadURL, item.PageURL)
			mteamID := item.ID
			if mteamID == "" {
				mteamID = mteam.ExtractTorrentID(enclosureKey)
			}

			// Deduplicate before detail enrichment to avoid redundant API calls
			handled := false
			if enclosureKey != "" {
				_, handled = handledEnc[enclosureKey]
			}
			if !handled && mteamID != "" {
				_, handled = handledMT[mteamID]
			}
			if !handled && batchDedupErr != nil {
				var err error
				handled, err = e.store.IsBrushTorrentHandled(enclosureKey, mteamID)
				if err != nil {
					res.Errors = append(res.Errors, fmt.Sprintf("dedup check %s: %v", item.Title, err))
					continue
				}
			}
			if handled {
				res.Duplicates++
				continue
			}

			// Enrich RSS items lacking discount/size/free_deadline via M-Team GetDetail
			if sourceType == "rss" && needsRSSDetailEnrichment(item) {
				// Run cheap detail-independent pre-filters before incurring a remote GetDetail RPC.
				if ok, _ := compiledRule.matchPreEnrich(item, now); !ok {
					res.FilteredOut++
					continue
				}
				detailTarget := firstNonEmpty(item.PageURL, item.ID, item.DownloadURL)
				if isMTeamDetailCandidate(detailTarget, item.ID) {
					var (
						detail    *model.MTeamTorrent
						detailErr error
					)
					if cached, ok := prefetched[detailTarget]; ok {
						detail, detailErr = cached.detail, cached.err
					} else {
						detail, detailErr = e.mt.GetDetail(ctx, detailTarget)
					}
					if detailErr != nil {
						res.Errors = append(res.Errors, fmt.Sprintf("enrich detail %s: %v", detailTarget, detailErr))
						if ruleRequiresEnrichment(task.Rule) {
							continue
						}
					} else if detail == nil {
						if ruleRequiresEnrichment(task.Rule) {
							continue
						}
					} else {
						item = mergeTorrentDetail(item, *detail)
						res.Enriched++

						// Re-check dedup if enrichment discovered a new M-Team ID
						if item.ID != "" && item.ID != mteamID {
							mteamID = item.ID
							if _, dup := handledMT[mteamID]; dup {
								res.Duplicates++
								continue
							}
							if dup, dupErr := e.store.IsBrushTorrentHandled("", mteamID); dupErr == nil && dup {
								handledMT[mteamID] = struct{}{}
								res.Duplicates++
								continue
							}
						}
					}
				}
			}

			// Filter by BrushRule
			if matched, _ := compiledRule.match(item, now); !matched {
				res.FilteredOut++
				continue
			}

			// Determine if fraction download (拆包) applies
			willFraction := shouldApplyFraction(task.FractionRule, item.Size)

			// Per-torrent seed size check (including estimated fraction size so total brush volume respects max_seed_size_gb)
			expectedBytes := item.Size
			if willFraction {
				expectedBytes = estimateFractionBytes(item.Size, task.FractionRule)
			}
			if maxSeedBytes > 0 && expectedBytes > 0 && currentSeedBytes+expectedBytes > maxSeedBytes {
				res.FilteredOut++
				continue
			}

			// Submit to qBittorrent
			hash, recordedSize, fractionApplied, submitErr := e.submitTorrent(ctx, task, item, savePath, category, baseTags, willFraction)
			if submitErr != nil {
				res.Errors = append(res.Errors, fmt.Sprintf("submit %s: %v", item.Title, submitErr))
				continue
			}
			if fractionApplied {
				res.Fractioned++
			}

			// Persist BrushTorrent & track local dedup state
			savedMTID := firstNonEmpty(item.ID, mteamID)
			bt := &model.BrushTorrent{
				TaskID:       task.ID,
				MTeamID:      savedMTID,
				Title:        item.Title,
				Size:         recordedSize,
				Enclosure:    enclosureKey,
				Hash:         hash,
				FreeDeadline: item.DiscountEndTime,
			}
			if _, err := e.store.AddBrushTorrent(bt); err != nil {
				res.Errors = append(res.Errors, fmt.Sprintf("save brush torrent %s: %v", item.Title, err))
				continue
			}
			if enclosureKey != "" {
				handledEnc[enclosureKey] = struct{}{}
			}
			if savedMTID != "" {
				handledMT[savedMTID] = struct{}{}
			}

			addedCount++
			res.Added++
			downloadingCount++
			currentSeedBytes += recordedSize

			if passCache != nil {
				qt := model.QBTorrent{
					Hash:     hash,
					Name:     item.Title,
					Category: category,
					Tags:     joinTags(baseTags, "nt_brush_pass"),
					SavePath: savePath,
					Size:     recordedSize,
					Progress: 0.0,
					State:    "downloading",
				}
				passCache.added = append(passCache.added, qt)
				if passCache.hasAllQB {
					lh := strings.ToLower(strings.TrimSpace(hash))
					if lh == "" {
						passCache.allQB = append(passCache.allQB, qt)
					} else if _, exists := passCache.qbByHash[lh]; !exists {
						passCache.allQB = append(passCache.allQB, qt)
						passCache.qbByHash[lh] = qt
					}
				}
			}
		}
	}

	return res, nil
}

func (e *Engine) prefetchRSSDetails(
	ctx context.Context,
	chunk []model.MTeamTorrent,
	compiledRule *compiledBrushRule,
	now time.Time,
	handledEnc map[string]struct{},
	handledMT map[string]struct{},
) map[string]rssDetailResult {
	var targets []string
	seenTarget := make(map[string]struct{}, len(chunk))
	seenEnc := make(map[string]struct{}, len(chunk))
	seenMT := make(map[string]struct{}, len(chunk))

	for _, item := range chunk {
		enclosureKey := firstNonEmpty(item.DownloadURL, item.PageURL)
		mteamID := item.ID
		if mteamID == "" {
			mteamID = mteam.ExtractTorrentID(enclosureKey)
		}
		if enclosureKey != "" {
			if _, ok := handledEnc[enclosureKey]; ok {
				continue
			}
			if _, ok := seenEnc[enclosureKey]; ok {
				continue
			}
		}
		if mteamID != "" {
			if _, ok := handledMT[mteamID]; ok {
				continue
			}
			if _, ok := seenMT[mteamID]; ok {
				continue
			}
		}
		if !needsRSSDetailEnrichment(item) {
			if enclosureKey != "" {
				seenEnc[enclosureKey] = struct{}{}
			}
			if mteamID != "" {
				seenMT[mteamID] = struct{}{}
			}
			continue
		}
		if ok, _ := compiledRule.matchPreEnrich(item, now); !ok {
			continue
		}
		detailTarget := firstNonEmpty(item.PageURL, item.ID, item.DownloadURL)
		if !isMTeamDetailCandidate(detailTarget, item.ID) {
			continue
		}
		if enclosureKey != "" {
			seenEnc[enclosureKey] = struct{}{}
		}
		if mteamID != "" {
			seenMT[mteamID] = struct{}{}
		}
		if _, dup := seenTarget[detailTarget]; dup {
			continue
		}
		seenTarget[detailTarget] = struct{}{}
		targets = append(targets, detailTarget)
	}

	if len(targets) == 0 {
		return nil
	}

	out := make(map[string]rssDetailResult, len(targets))
	if len(targets) == 1 {
		detail, err := e.mt.GetDetail(ctx, targets[0])
		out[targets[0]] = rssDetailResult{detail: detail, err: err}
		return out
	}

	results := make([]rssDetailResult, len(targets))
	workers := rssDetailWorkers
	if len(targets) < workers {
		workers = len(targets)
	}

	var (
		nextIdx atomic.Int64
		wg      sync.WaitGroup
	)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				idx := int(nextIdx.Add(1) - 1)
				if idx >= len(targets) {
					return
				}
				if err := ctx.Err(); err != nil {
					results[idx] = rssDetailResult{err: err}
					return
				}
				detail, err := e.mt.GetDetail(ctx, targets[idx])
				results[idx] = rssDetailResult{detail: detail, err: err}
			}
		}()
	}
	wg.Wait()

	for i, target := range targets {
		out[target] = results[i]
	}
	return out
}

func (e *Engine) fetchCandidates(ctx context.Context, task *model.BrushTask, cfg *config.Config) ([]model.MTeamTorrent, error) {
	sourceType := strings.ToLower(strings.TrimSpace(task.SourceType))
	if sourceType == "" {
		sourceType = "rss"
	}

	switch sourceType {
	case "rss":
		rssURL := firstNonEmpty(task.RSSURL, cfg.MTeam.RSSURL)
		if rssURL == "" {
			return nil, fmt.Errorf("brush task %d (%s) has no rss_url configured", task.ID, task.Name)
		}
		return e.mt.ParseRSS(ctx, rssURL)

	case "mteam_search":
		var modes []string
		var catIDs []string
		seenModes := make(map[string]struct{})
		for _, c := range task.Categories {
			trimmed := strings.TrimSpace(c)
			if trimmed == "" {
				continue
			}
			lower := strings.ToLower(trimmed)
			if searchModeSet[lower] {
				if _, dup := seenModes[lower]; !dup {
					seenModes[lower] = struct{}{}
					modes = append(modes, lower)
				}
			} else {
				catIDs = append(catIDs, trimmed)
			}
		}
		if len(modes) == 0 {
			modes = []string{"normal"}
		}

		modeResults := make([][]model.MTeamTorrent, len(modes))
		if len(modes) == 1 {
			items, _, err := e.mt.Search(ctx, mteam.SearchOptions{
				Categories: catIDs,
				Mode:       modes[0],
				PageNumber: 1,
				PageSize:   100,
				Visible:    1,
			})
			if err != nil {
				return nil, fmt.Errorf("mteam search (mode=%s): %w", modes[0], err)
			}
			modeResults[0] = items
		} else {
			workers := maxSearchModeWorkers
			if len(modes) < workers {
				workers = len(modes)
			}
			searchCtx, cancel := context.WithCancel(ctx)
			defer cancel()

			var (
				nextIdx  atomic.Int64
				wg       sync.WaitGroup
				errOnce  sync.Once
				firstErr error
			)
			for i := 0; i < workers; i++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for {
						idx := int(nextIdx.Add(1) - 1)
						if idx >= len(modes) {
							return
						}
						if err := searchCtx.Err(); err != nil {
							errOnce.Do(func() { firstErr = err })
							return
						}
						mode := modes[idx]
						items, _, err := e.mt.Search(searchCtx, mteam.SearchOptions{
							Categories: catIDs,
							Mode:       mode,
							PageNumber: 1,
							PageSize:   100,
							Visible:    1,
						})
						if err != nil {
							errOnce.Do(func() {
								firstErr = fmt.Errorf("mteam search (mode=%s): %w", mode, err)
								cancel()
							})
							return
						}
						modeResults[idx] = items
					}
				}()
			}
			wg.Wait()
			if firstErr != nil {
				return nil, firstErr
			}
		}

		seen := make(map[string]struct{})
		var all []model.MTeamTorrent
		for _, items := range modeResults {
			for _, it := range items {
				if it.ID != "" {
					if _, ok := seen[it.ID]; ok {
						continue
					}
					seen[it.ID] = struct{}{}
				}
				all = append(all, it)
			}
		}
		return all, nil

	case "mteam_large_pack":
		minGB := task.Rule.MinSizeGB
		if minGB <= 0 {
			minGB = cfg.MTeam.LargePackMinGB
		}
		cats := task.Categories
		if len(cats) == 0 {
			cats = cfg.MTeam.LargePackCategories
		}
		return e.mt.FetchLargePacks(ctx, minGB, cats)

	default:
		return nil, fmt.Errorf("unsupported brush source_type: %q", task.SourceType)
	}
}

func (e *Engine) submitTorrent(
	ctx context.Context,
	task *model.BrushTask,
	item model.MTeamTorrent,
	savePath, category, baseTags string,
	willFraction bool,
) (hash string, recordedSize int64, fractionApplied bool, err error) {
	recordedSize = item.Size
	uniqueTag := fmt.Sprintf("nt_brush_%d_%d_%d", task.ID, bootNonce, tagSeq.Add(1))
	tags := joinTags(baseTags, uniqueTag)

	dlTarget := firstNonEmpty(item.DownloadURL, item.ID, item.PageURL)
	if dlTarget == "" {
		return "", 0, false, errors.New("torrent has no download url or id")
	}

	extractedHash := ""
	if strings.HasPrefix(dlTarget, "magnet:") {
		extractedHash = extractMagnetInfoHash(dlTarget)
		if err := e.qb.AddTorrentURL(ctx, dlTarget, savePath, category, tags, willFraction, task.Rule.UploadLimitKB, task.Rule.DownloadLimitKB); err != nil {
			return "", 0, false, fmt.Errorf("add magnet url: %w", err)
		}
	} else {
		dlURL, err := e.mt.GenDownloadURL(ctx, dlTarget)
		if err != nil {
			return "", 0, false, fmt.Errorf("generate download url: %w", err)
		}
		if strings.HasPrefix(dlURL, "magnet:") {
			extractedHash = extractMagnetInfoHash(dlURL)
			if err := e.qb.AddTorrentURL(ctx, dlURL, savePath, category, tags, willFraction, task.Rule.UploadLimitKB, task.Rule.DownloadLimitKB); err != nil {
				return "", 0, false, fmt.Errorf("add magnet url: %w", err)
			}
		} else {
			data, err := e.mt.DownloadTorrentBytes(ctx, dlURL)
			if err != nil {
				return "", 0, false, fmt.Errorf("download torrent bytes: %w", err)
			}
			extractedHash = extractTorrentInfoHash(data)
			filename := "brush.torrent"
			if item.ID != "" {
				filename = fmt.Sprintf("mteam_%s.torrent", item.ID)
			}
			if err := e.qb.AddTorrentFile(ctx, filename, data, savePath, category, tags, willFraction, task.Rule.UploadLimitKB, task.Rule.DownloadLimitKB); err != nil {
				return "", 0, false, fmt.Errorf("add torrent file: %w", err)
			}
		}
	}

	// Use deterministic infohash directly for normal adds; for fraction downloads (or when
	// infohash could not be extracted locally), wait for qBittorrent to index the torrent.
	if !willFraction && extractedHash != "" {
		hash = extractedHash
	} else {
		hash, _ = e.findAddedTorrentHash(ctx, extractedHash, uniqueTag, category, item.Title)
		if hash == "" && extractedHash != "" {
			hash = extractedHash
		}
	}
	hash = strings.ToLower(strings.TrimSpace(hash))

	if willFraction {
		if hash == "" {
			e.cleanupLeakedTorrentByTag(ctx, uniqueTag)
			return "", 0, false, errors.New("fraction download enabled but failed to locate added torrent hash in qbittorrent")
		}
		fracRes, fracErr := e.ApplyFractionDownload(ctx, hash, task.FractionRule)
		if fracErr != nil {
			// Roll back paused torrent so we don't leave broken tasks behind
			_ = e.qb.DeleteTorrents(ctx, []string{hash}, true)
			e.cleanupLeakedTorrentByTag(ctx, uniqueTag)
			return "", 0, false, fmt.Errorf("apply fraction download: %w", fracErr)
		}
		recordedSize = fracRes.SelectedBytes
		fractionApplied = true
		if resumer, ok := e.qb.(qbResumer); ok {
			_ = resumer.ResumeTorrents(ctx, []string{hash})
		}
	}

	return hash, recordedSize, fractionApplied, nil
}

func (e *Engine) cleanupLeakedTorrentByTag(ctx context.Context, uniqueTag string) {
	if e.qb == nil || uniqueTag == "" {
		return
	}
	torrents, err := e.qb.ListTorrents(ctx, nil, "", uniqueTag)
	if err != nil || len(torrents) == 0 {
		return
	}
	hashes := make([]string, 0, len(torrents))
	for _, t := range torrents {
		if h := strings.TrimSpace(t.Hash); h != "" {
			hashes = append(hashes, h)
		}
	}
	if len(hashes) > 0 {
		_ = e.qb.DeleteTorrents(ctx, hashes, true)
	}
}

func (e *Engine) findAddedTorrentHash(ctx context.Context, extractedHash, uniqueTag, category, title string) (string, error) {
	const maxAttempts = 5
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		if extractedHash != "" {
			torrents, err := e.qb.ListTorrents(ctx, []string{extractedHash}, "", "")
			if err == nil && len(torrents) > 0 && strings.TrimSpace(torrents[0].Hash) != "" {
				return strings.ToLower(strings.TrimSpace(torrents[0].Hash)), nil
			}
			// Only fall back to uniqueTag lookup on the final poll attempt when infohash is already known.
			if attempt == maxAttempts {
				torrents, err := e.qb.ListTorrents(ctx, nil, "", uniqueTag)
				if err == nil && len(torrents) > 0 && strings.TrimSpace(torrents[0].Hash) != "" {
					return strings.ToLower(strings.TrimSpace(torrents[0].Hash)), nil
				}
			}
		} else {
			torrents, err := e.qb.ListTorrents(ctx, nil, "", uniqueTag)
			if err == nil && len(torrents) > 0 && strings.TrimSpace(torrents[0].Hash) != "" {
				return strings.ToLower(strings.TrimSpace(torrents[0].Hash)), nil
			}
		}
		if attempt < maxAttempts && e.pollWait > 0 {
			timer := time.NewTimer(e.pollWait)
			select {
			case <-ctx.Done():
				timer.Stop()
				return "", ctx.Err()
			case <-timer.C:
			}
		}
	}

	// Fallback: inspect category list and match extractedHash, uniqueTag, or exact title
	torrents, err := e.qb.ListTorrents(ctx, nil, category, "")
	if err != nil {
		return "", err
	}
	if extractedHash != "" {
		for _, t := range torrents {
			if strings.EqualFold(strings.TrimSpace(t.Hash), extractedHash) {
				return strings.ToLower(strings.TrimSpace(t.Hash)), nil
			}
		}
	}
	for _, t := range torrents {
		if hasTag(t.Tags, uniqueTag) && strings.TrimSpace(t.Hash) != "" {
			return strings.ToLower(strings.TrimSpace(t.Hash)), nil
		}
	}
	for _, t := range torrents {
		if title != "" && t.Name == title && strings.TrimSpace(t.Hash) != "" {
			return strings.ToLower(strings.TrimSpace(t.Hash)), nil
		}
	}
	return "", nil
}

// ApplyFractionDownload inspects a torrent's files in qBittorrent, selects files up to
// rule.TargetRatio / rule.MaxSizeGB, and sets the remaining file indices to priority 0 (skip).
func (e *Engine) ApplyFractionDownload(ctx context.Context, hash string, rule model.FractionRule) (*FractionResult, error) {
	if e.qb == nil {
		return nil, errors.New("qbittorrent client is nil")
	}
	if strings.TrimSpace(hash) == "" {
		return nil, errors.New("empty torrent hash")
	}

	files, err := e.qb.GetTorrentFiles(ctx, hash)
	if err != nil {
		return nil, fmt.Errorf("get torrent files for %s: %w", hash, err)
	}

	keepIDs, skipIDs, selectedBytes, totalBytes, err := SelectFractionFiles(files, rule)
	if err != nil {
		return nil, err
	}

	if len(skipIDs) > 0 {
		if err := e.qb.SetFilePriority(ctx, hash, skipIDs, 0); err != nil {
			return nil, fmt.Errorf("set file priority=0 for %s: %w", hash, err)
		}
	}

	return &FractionResult{
		Hash:          hash,
		TotalFiles:    len(files),
		SelectedFiles: len(keepIDs),
		SkippedFiles:  len(skipIDs),
		OriginalBytes: totalBytes,
		SelectedBytes: selectedBytes,
	}, nil
}

// CheckAndCleanTorrents inspects all active (state != "N") brush tasks' torrents in qBittorrent,
// enforces free-promotion deadlines (1 B/s throttling or deletion), evaluates BrushRemoveRule,
// guards protected torrents against deletion, and flushes SQLite state & task statistics in one batch.
func (e *Engine) CheckAndCleanTorrents(ctx context.Context) (res *CleanResult, err error) {
	if e.store == nil {
		return nil, errors.New("store is nil")
	}
	if e.qb == nil {
		return nil, errors.New("qbittorrent client is nil")
	}

	e.cleanMu.Lock()
	defer e.cleanMu.Unlock()
	defer func() {
		if err != nil {
			applog.Errorf("brush", "刷流自动删种巡检失败: %v", err)
			return
		}
		if res == nil {
			return
		}
		if len(res.Errors) > 0 {
			applog.Warnf("brush", "刷流清理结束（含 %d 条异常）：检查 %d 种子，清理 %d，限速 %d，保护跳过 %d（%s）",
				len(res.Errors), res.TorrentsChecked, res.Deleted, res.SpeedLimited, res.ProtectedSkipped, res.Errors[0])
		} else if res.Deleted > 0 || res.SpeedLimited > 0 || res.MissingRemoved > 0 {
			applog.Infof("brush", "刷流自动清理完成：检查 %d 种子，删除 %d，限速 %d，清除失踪记录 %d，保护跳过 %d",
				res.TorrentsChecked, res.Deleted, res.SpeedLimited, res.MissingRemoved, res.ProtectedSkipped)
		}
	}()

	cfg := e.getConfig()
	loc := e.location()
	now := e.now()

	tasks, err := e.store.ListBrushTasks()
	if err != nil {
		return nil, fmt.Errorf("list brush tasks: %w", err)
	}

	res = &CleanResult{}

	activeTasks := make([]model.BrushTask, 0, len(tasks))
	activeTaskSet := make(map[int64]struct{}, len(tasks))
	for _, task := range tasks {
		if task.State == "N" {
			continue
		}
		activeTasks = append(activeTasks, task)
		activeTaskSet[task.ID] = struct{}{}
	}
	if len(activeTasks) == 0 {
		return res, nil
	}
	if err := ctx.Err(); err != nil {
		return res, err
	}

	// Preload all active brush torrents in 1 query and group by task_id.
	allActive, err := e.store.ListActiveBrushTorrents(0)
	if err != nil {
		return res, fmt.Errorf("list active brush torrents: %w", err)
	}

	byTask := make(map[int64][]model.BrushTorrent, len(activeTasks))
	allHashes := make([]string, 0, len(allActive))
	seenHash := make(map[string]struct{}, len(allActive))
	for _, bt := range allActive {
		if _, ok := activeTaskSet[bt.TaskID]; !ok {
			continue
		}
		byTask[bt.TaskID] = append(byTask[bt.TaskID], bt)
		if h := strings.ToLower(strings.TrimSpace(bt.Hash)); h != "" {
			if _, seen := seenHash[h]; !seen {
				seenHash[h] = struct{}{}
				allHashes = append(allHashes, h)
			}
		}
	}

	if len(allHashes) == 0 {
		res.TasksChecked = len(activeTasks)
		return res, nil
	}

	// Preload protected hashes ONCE before checking any torrent.
	var (
		protectedHashes map[string]struct{}
		protErr         error
	)
	if cfg.Brush.ProtectSubscribed {
		protectedHashes, protErr = e.store.ListProtectedDownloadHashes()
	}

	// Fetch live qBittorrent states ONCE across all active brush hashes.
	qbTorrents, err := e.qb.ListTorrents(ctx, allHashes, "", "")
	if err != nil {
		res.TasksChecked = len(activeTasks)
		res.Errors = append(res.Errors, fmt.Sprintf("list qb torrents: %v", err))
		return res, nil
	}

	qbByHash := make(map[string]model.QBTorrent, len(qbTorrents))
	for _, qt := range qbTorrents {
		if h := strings.ToLower(strings.TrimSpace(qt.Hash)); h != "" {
			qbByHash[h] = qt
		}
	}

	type pendingUpdate struct {
		bt           model.BrushTorrent
		qt           model.QBTorrent
		qbHash       string
		speedLimited bool
	}

	var (
		updates         []store.BrushTorrentStateUpdate
		deltas          = make(map[int64]store.BrushTaskStatsDelta)
		deleteBatch     []pendingUpdate
		keepUpdates     []pendingUpdate
		throttleIndices []int
	)

	addTrafficDeltas := func(taskID int64, bt model.BrushTorrent, qt model.QBTorrent) {
		upDelta := qt.Uploaded - bt.Uploaded
		dlDelta := qt.Downloaded - bt.Downloaded
		if upDelta <= 0 && dlDelta <= 0 {
			return
		}
		d := deltas[taskID]
		if upDelta > 0 {
			d.UPBytes += upDelta
		}
		if dlDelta > 0 {
			d.DLBytes += dlDelta
		}
		deltas[taskID] = d
	}

	for _, task := range activeTasks {
		if err := ctx.Err(); err != nil {
			return res, err
		}
		res.TasksChecked++

		btList := byTask[task.ID]
		if len(btList) == 0 {
			continue
		}

		for _, bt := range btList {
			normHash := strings.ToLower(strings.TrimSpace(bt.Hash))
			if normHash == "" {
				continue
			}
			qt, exists := qbByHash[normHash]
			if !exists {
				// Torrent was removed manually outside VelaBox; mark removed in DB batch.
				updates = append(updates, store.BrushTorrentStateUpdate{
					ID:           bt.ID,
					SpeedLimited: bt.SpeedLimited,
					Removed:      true,
					Uploaded:     bt.Uploaded,
					Downloaded:   bt.Downloaded,
				})
				res.MissingRemoved++
				d := deltas[task.ID]
				d.RMCount++
				deltas[task.ID] = d
				continue
			}

			res.TorrentsChecked++
			qbHash := firstNonEmpty(qt.Hash, normHash)

			speedLimited := bt.SpeedLimited
			shouldDelete, _ := CheckRemoveRule(task.RemoveRule, qt, now)

			// Free deadline check for torrents still downloading (progress < 1)
			freeExpired := false
			if qt.Progress < 1.0 && strings.TrimSpace(bt.FreeDeadline) != "" {
				deadline, parseErr := ParseFreeDeadline(bt.FreeDeadline, loc)
				if parseErr != nil {
					res.Errors = append(res.Errors, fmt.Sprintf("parse free_deadline for %s: %v", normHash, parseErr))
				} else if !now.Before(deadline) {
					freeExpired = true
					if task.RemoveRule.DeleteOnFreeExp {
						shouldDelete = true
					}
				}
			}

			// Protection guard BEFORE deletion
			if shouldDelete && cfg.Brush.ProtectSubscribed {
				if protErr != nil {
					res.Errors = append(res.Errors, fmt.Sprintf("check protection %s: %v", normHash, protErr))
					shouldDelete = false
				} else if _, protected := protectedHashes[normHash]; protected {
					res.ProtectedSkipped++
					shouldDelete = false
				}
			}

			upd := pendingUpdate{
				bt:           bt,
				qt:           qt,
				qbHash:       qbHash,
				speedLimited: speedLimited,
			}
			if shouldDelete {
				deleteBatch = append(deleteBatch, upd)
			} else {
				idx := len(keepUpdates)
				keepUpdates = append(keepUpdates, upd)
				// Defer free-expired 1 B/s throttling to a single batched SetDownloadLimit call.
				if freeExpired && task.RemoveRule.LimitSpeedOnExp && !speedLimited {
					throttleIndices = append(throttleIndices, idx)
				}
			}
		}
	}

	const qbActionChunk = 100

	// Execute batched 1 B/s throttle across all free-expired retained torrents.
	if len(throttleIndices) > 0 {
		for start := 0; start < len(throttleIndices); start += qbActionChunk {
			end := min(start+qbActionChunk, len(throttleIndices))
			chunkIdx := throttleIndices[start:end]
			hashes := make([]string, 0, len(chunkIdx))
			seen := make(map[string]struct{}, len(chunkIdx))
			for _, idx := range chunkIdx {
				h := keepUpdates[idx].qbHash
				lh := strings.ToLower(h)
				if _, ok := seen[lh]; ok {
					continue
				}
				seen[lh] = struct{}{}
				hashes = append(hashes, h)
			}
			if err := e.qb.SetDownloadLimit(ctx, hashes, 1); err != nil {
				res.Errors = append(res.Errors, fmt.Sprintf("limit speed: %v", err))
			} else {
				for _, idx := range chunkIdx {
					keepUpdates[idx].speedLimited = true
					res.SpeedLimited++
				}
			}
		}
	}

	// Execute batched qB deletions across all active tasks.
	if len(deleteBatch) > 0 {
		for start := 0; start < len(deleteBatch); start += qbActionChunk {
			end := min(start+qbActionChunk, len(deleteBatch))
			chunk := deleteBatch[start:end]
			delHashes := make([]string, 0, len(chunk))
			seen := make(map[string]struct{}, len(chunk))
			for _, u := range chunk {
				lh := strings.ToLower(u.qbHash)
				if _, ok := seen[lh]; ok {
					continue
				}
				seen[lh] = struct{}{}
				delHashes = append(delHashes, u.qbHash)
			}
			if err := e.qb.DeleteTorrents(ctx, delHashes, true); err != nil {
				res.Errors = append(res.Errors, fmt.Sprintf("delete torrents: %v", err))
				// Persist dirty traffic stats without marking removed since deletion failed.
				for _, u := range chunk {
					if u.speedLimited != u.bt.SpeedLimited || u.qt.Uploaded != u.bt.Uploaded || u.qt.Downloaded != u.bt.Downloaded {
						updates = append(updates, store.BrushTorrentStateUpdate{
							ID:           u.bt.ID,
							SpeedLimited: u.speedLimited,
							Removed:      false,
							Uploaded:     u.qt.Uploaded,
							Downloaded:   u.qt.Downloaded,
						})
						addTrafficDeltas(u.bt.TaskID, u.bt, u.qt)
					}
				}
			} else {
				for _, u := range chunk {
					updates = append(updates, store.BrushTorrentStateUpdate{
						ID:           u.bt.ID,
						SpeedLimited: u.speedLimited,
						Removed:      true,
						Uploaded:     u.qt.Uploaded,
						Downloaded:   u.qt.Downloaded,
					})
					addTrafficDeltas(u.bt.TaskID, u.bt, u.qt)
					res.Deleted++
					d := deltas[u.bt.TaskID]
					d.RMCount++
					deltas[u.bt.TaskID] = d
				}
			}
		}
	}

	// Only persist retained torrents whose (SpeedLimited, Uploaded, Downloaded) actually changed.
	for _, u := range keepUpdates {
		if u.speedLimited == u.bt.SpeedLimited && u.qt.Uploaded == u.bt.Uploaded && u.qt.Downloaded == u.bt.Downloaded {
			continue
		}
		updates = append(updates, store.BrushTorrentStateUpdate{
			ID:           u.bt.ID,
			SpeedLimited: u.speedLimited,
			Removed:      false,
			Uploaded:     u.qt.Uploaded,
			Downloaded:   u.qt.Downloaded,
		})
		addTrafficDeltas(u.bt.TaskID, u.bt, u.qt)
	}

	if err := e.store.UpdateBrushTorrentStatesBatch(updates, deltas); err != nil {
		res.Errors = append(res.Errors, fmt.Sprintf("update brush torrent states batch: %v", err))
	}

	return res, nil
}

// --- Internal helpers ---

func needsRSSDetailEnrichment(item model.MTeamTorrent) bool {
	return item.Discount == "" || item.Size <= 0 || item.DiscountEndTime == ""
}

func ruleRequiresEnrichment(r model.BrushRule) bool {
	return r.ExcludeHR || r.FreeOnly || r.DoubleFreeOnly || r.MinSeeders > 0 || r.MaxSeeders > 0
}

func isMTeamDetailCandidate(target, id string) bool {
	if strings.TrimSpace(id) != "" {
		return true
	}
	lower := strings.ToLower(strings.TrimSpace(target))
	return strings.Contains(lower, "m-team") || strings.Contains(lower, "/detail/")
}

func mergeTorrentDetail(base, detail model.MTeamTorrent) model.MTeamTorrent {
	merged := base
	if detail.ID != "" {
		merged.ID = detail.ID
	}
	if merged.Title == "" && detail.Title != "" {
		merged.Title = detail.Title
	}
	if detail.SmallDescr != "" {
		merged.SmallDescr = detail.SmallDescr
	}
	if detail.Category != "" {
		merged.Category = detail.Category
	}
	if detail.Size > 0 {
		merged.Size = detail.Size
	}
	merged.Seeders = detail.Seeders
	merged.Leechers = detail.Leechers
	if detail.Discount != "" {
		merged.Discount = detail.Discount
	}
	if detail.DiscountEndTime != "" {
		merged.DiscountEndTime = detail.DiscountEndTime
	}
	merged.UploadVolumeFactor = detail.UploadVolumeFactor
	merged.DownloadVolumeFactor = detail.DownloadVolumeFactor
	merged.Free = detail.Free
	merged.DoubleFree = detail.DoubleFree
	merged.HR = detail.HR
	if merged.PageURL == "" && detail.PageURL != "" {
		merged.PageURL = detail.PageURL
	}
	if detail.IMDbID != "" {
		merged.IMDbID = detail.IMDbID
	}
	if merged.CreatedDate.IsZero() && !detail.CreatedDate.IsZero() {
		merged.CreatedDate = detail.CreatedDate
	}
	return merged
}

func shouldApplyFraction(rule model.FractionRule, torrentSize int64) bool {
	if !rule.Enabled || torrentSize <= 0 {
		return false
	}
	minBytes := int64(rule.MinTorrentGB * float64(bytesPerGB))
	return torrentSize >= minBytes
}

func estimateFractionBytes(torrentSize int64, rule model.FractionRule) int64 {
	if torrentSize <= 0 {
		return 0
	}
	target := float64(torrentSize)
	if rule.TargetRatio > 0 && rule.TargetRatio < 1.0 {
		target = float64(torrentSize) * rule.TargetRatio
	}
	if rule.MaxSizeGB > 0 {
		capBytes := rule.MaxSizeGB * float64(bytesPerGB)
		if capBytes < target {
			target = capBytes
		}
	}
	return int64(target)
}

type mediaExemptMatcher struct {
	nonBrushHashes map[string]struct{}
	tagPrefixLower string
	brushCat       string
	brushTags      map[string]struct{}
	mediaTagSet    map[string]struct{}
	mediaCats      []string
	mediaPaths     []string
}

func newMediaExemptMatcher(
	nonBrushHashes map[string]struct{},
	cfg *config.Config,
	brushSavePath, brushCategory, brushTags string,
) mediaExemptMatcher {
	tagPrefix := strings.TrimSpace(cfg.QBittorrent.TagPrefix)
	tagPrefixLower := strings.ToLower(tagPrefix)
	dp := cfg.QBittorrent.DownloadPlan
	mediaPlans := [3]config.DownloadCategoryPlan{dp.Movie, dp.TV, dp.Anime}

	mediaTagSet := make(map[string]struct{}, 6)
	mediaCats := make([]string, 0, 3)
	mediaPaths := make([]string, 0, 3)
	normBrushPath := strings.TrimRight(strings.TrimSpace(brushSavePath), "/")

	for _, mp := range mediaPlans {
		if cat := strings.TrimSpace(mp.Category); cat != "" {
			mediaCats = append(mediaCats, cat)
		}
		if mpPath := strings.TrimRight(strings.TrimSpace(mp.SavePath), "/"); mpPath != "" && mpPath != normBrushPath {
			mediaPaths = append(mediaPaths, mpPath)
		}
		for _, raw := range strings.Split(mp.Tags, ",") {
			t := strings.TrimSpace(raw)
			if t == "" || (tagPrefixLower != "" && strings.EqualFold(t, tagPrefix)) {
				continue
			}
			mediaTagSet[strings.ToLower(t)] = struct{}{}
		}
	}

	brushTagSet := make(map[string]struct{}, 4)
	for _, raw := range strings.Split(brushTags, ",") {
		t := strings.TrimSpace(raw)
		if t == "" {
			continue
		}
		lt := strings.ToLower(t)
		if tagPrefixLower != "" && lt == tagPrefixLower {
			continue
		}
		if _, isMedia := mediaTagSet[lt]; isMedia {
			continue
		}
		brushTagSet[lt] = struct{}{}
	}

	return mediaExemptMatcher{
		nonBrushHashes: nonBrushHashes,
		tagPrefixLower: tagPrefixLower,
		brushCat:       strings.TrimSpace(brushCategory),
		brushTags:      brushTagSet,
		mediaTagSet:    mediaTagSet,
		mediaCats:      mediaCats,
		mediaPaths:     mediaPaths,
	}
}

func (m *mediaExemptMatcher) isExempt(qt model.QBTorrent) bool {
	if lh := strings.ToLower(strings.TrimSpace(qt.Hash)); lh != "" {
		if _, exempt := m.nonBrushHashes[lh]; exempt {
			return true
		}
	}

	hasMediaTag := false
	for rest := qt.Tags; rest != ""; {
		var raw string
		if idx := strings.IndexByte(rest, ','); idx >= 0 {
			raw = rest[:idx]
			rest = rest[idx+1:]
		} else {
			raw = rest
			rest = ""
		}
		tag := strings.TrimSpace(raw)
		if tag == "" {
			continue
		}
		lt := strings.ToLower(tag)
		if strings.HasPrefix(lt, "nt_brush_") {
			return false
		}
		if m.tagPrefixLower != "" && lt == m.tagPrefixLower {
			continue
		}
		if _, isMedia := m.mediaTagSet[lt]; isMedia {
			hasMediaTag = true
			continue
		}
		if _, isBrush := m.brushTags[lt]; isBrush {
			return false
		}
	}

	qtCat := strings.TrimSpace(qt.Category)
	if m.brushCat != "" && strings.EqualFold(qtCat, m.brushCat) {
		return false
	}

	if qtCat != "" {
		for _, mc := range m.mediaCats {
			if strings.EqualFold(qtCat, mc) {
				return true
			}
		}
	}

	if qtPath := strings.TrimRight(strings.TrimSpace(qt.SavePath), "/"); qtPath != "" {
		for _, mpPath := range m.mediaPaths {
			if qtPath == mpPath || strings.HasPrefix(qtPath, mpPath+"/") {
				return true
			}
		}
	}

	return hasMediaTag
}

// isSubscribedOrMediaTorrent returns true if a qBittorrent torrent belongs to a subscribed,
// manually requested, or protected media download (movie/tv/anime), so brush size/concurrency/speed
// rules never apply to or count user-wanted media downloads.
func isSubscribedOrMediaTorrent(
	qt model.QBTorrent,
	nonBrushHashes map[string]struct{},
	cfg config.Config,
	brushSavePath, brushCategory, brushTags string,
) bool {
	m := newMediaExemptMatcher(nonBrushHashes, &cfg, brushSavePath, brushCategory, brushTags)
	return m.isExempt(qt)
}

func isDownloadingTorrent(qt model.QBTorrent) bool {
	if qt.Progress >= 1.0 {
		return false
	}
	switch strings.ToLower(strings.TrimSpace(qt.State)) {
	case "pauseddl", "stoppeddl", "pausedup", "stoppedup", "uploading", "stalledup", "queuedup", "forcedup", "error", "missingfiles":
		return false
	default:
		return true
	}
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if trimmed := strings.TrimSpace(v); trimmed != "" {
			return trimmed
		}
	}
	return ""
}

func joinTags(baseTags, extra string) string {
	var parts []string
	seen := make(map[string]struct{})
	for _, raw := range append(strings.Split(baseTags, ","), extra) {
		t := strings.TrimSpace(raw)
		if t == "" {
			continue
		}
		if _, ok := seen[t]; ok {
			continue
		}
		seen[t] = struct{}{}
		parts = append(parts, t)
	}
	return strings.Join(parts, ",")
}

func hasTag(tagsCSV, target string) bool {
	for _, raw := range strings.Split(tagsCSV, ",") {
		if strings.TrimSpace(raw) == target {
			return true
		}
	}
	return false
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

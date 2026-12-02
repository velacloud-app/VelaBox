package storage

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"velabox/internal/applog"
	"velabox/internal/config"
	"velabox/internal/model"
	"velabox/internal/qb"
)

var (
	// ErrAlreadyRunning is returned when a cleanup pass is already in progress.
	ErrAlreadyRunning = errors.New("storage guard cleanup already running")
	// ErrStatFSUnsupported is returned by StatFS on non-Unix platforms.
	ErrStatFSUnsupported = errors.New("statfs not supported on this platform")
)

const (
	defaultQuarantineDir = ".ai-organize-quarantine"
	legacyQuarantineDir  = ".nastools-quarantine"
	maxInMemoryReports   = 50
	maxStatusReportItems = 100
)

// FSUsage describes filesystem capacity and device identity for a path.
type FSUsage struct {
	TotalBytes  int64
	UsedBytes   int64
	FreeBytes   int64
	UsedPercent float64
	DeviceID    uint64
}

// StatFSFunc probes filesystem usage for a path. Injectable for deterministic unit tests.
type StatFSFunc func(path string) (FSUsage, error)

// FileLinkFunc inspects a single file entry without following symlinks.
// Injectable for deterministic unit tests.
type FileLinkFunc func(path string) (size int64, dev uint64, ino uint64, nlink uint64, mtime time.Time, err error)

// CleanupStore persists disk cleanup reports and historical reclaimed totals.
type CleanupStore interface {
	SaveDiskCleanupReport(report *model.DiskCleanupReport) error
	ListDiskCleanupReports(limit int) ([]model.DiskCleanupReport, error)
	GetDiskCleanupTotalFreed() (int64, error)
}

// BrushEvictor evicts brush torrents to reclaim space on a specific mount device.
type BrushEvictor interface {
	EvictForSpace(ctx context.Context, mountDev uint64, targetBytes int64, dryRun bool) ([]model.DiskCleanupItem, int64, error)
}

// MediaEvictionCandidate describes one media file eligible for evaluation by SpaceGuard.
type MediaEvictionCandidate struct {
	FileID        string
	ItemID        string
	SeriesID      string
	ItemType      string
	Title         string
	Path          string
	Size          int64
	Mtime         int64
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
	Dev           uint64
}

// MediaEvictor integrates SpaceGuard with the built-in media server without import cycles.
type MediaEvictor interface {
	ListEvictionCandidates(protectFavorites bool) ([]MediaEvictionCandidate, error)
	RemoveEvictedMediaFile(path string) error
	IsPathActivelyStreaming(path string) bool
	PruneTranscodeCache(dryRun bool) ([]model.DiskCleanupItem, int64)
	PruneArtworkCache(maxBytes int64, dryRun bool) ([]model.DiskCleanupItem, int64)
}

// SpaceGuard monitors managed NAS mounts and performs tiered, safety-guarded cleanup
// whenever a mount exceeds the configured usage threshold (default >96%).
type SpaceGuard struct {
	cfgMgr *config.Manager

	mu            sync.RWMutex
	store         CleanupStore
	storeHydrated bool
	brush         BrushEvictor
	media         MediaEvictor
	statFSFn      StatFSFunc
	fileLinkFn    FileLinkFunc
	nowFn         func() time.Time
	lastReport    *model.DiskCleanupReport
	memReports    []model.DiskCleanupReport
	totalFreed    int64

	circuitMu   sync.RWMutex
	circuitOpen map[uint64]bool

	running atomic.Bool
}

// NewSpaceGuard constructs a SpaceGuard. Optional collaborators (store, brush, media) may be nil.
func NewSpaceGuard(cfgMgr *config.Manager, store CleanupStore, brush BrushEvictor, media MediaEvictor) *SpaceGuard {
	return &SpaceGuard{
		cfgMgr:      cfgMgr,
		store:       store,
		brush:       brush,
		media:       media,
		statFSFn:    StatFS,
		fileLinkFn:  FileLinkInfo,
		nowFn:       time.Now,
		circuitOpen: make(map[uint64]bool),
	}
}

// SetStatFSFunc overrides filesystem probing (primarily for deterministic testing).
func (g *SpaceGuard) SetStatFSFunc(fn StatFSFunc) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if fn == nil {
		g.statFSFn = StatFS
		return
	}
	g.statFSFn = fn
}

// SetFileLinkFunc overrides per-file link/stat probing (primarily for deterministic testing).
func (g *SpaceGuard) SetFileLinkFunc(fn FileLinkFunc) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if fn == nil {
		g.fileLinkFn = FileLinkInfo
		return
	}
	g.fileLinkFn = fn
}

// SetNowFunc overrides the wall clock (primarily for deterministic testing).
func (g *SpaceGuard) SetNowFunc(fn func() time.Time) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if fn == nil {
		g.nowFn = time.Now
		return
	}
	g.nowFn = fn
}

// SetCleanupStore injects or replaces the CleanupStore persistence backend.
func (g *SpaceGuard) SetCleanupStore(store CleanupStore) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.store = store
	g.storeHydrated = false
}

// SetBrushEvictor injects or replaces the optional BrushEvictor.
func (g *SpaceGuard) SetBrushEvictor(brush BrushEvictor) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.brush = brush
}

// SetMediaEvictor injects or replaces the optional MediaEvictor.
func (g *SpaceGuard) SetMediaEvictor(media MediaEvictor) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.media = media
}

// IsRunning reports whether a cleanup check is currently executing.
func (g *SpaceGuard) IsRunning() bool {
	if g == nil {
		return false
	}
	return g.running.Load()
}

type guardDeps struct {
	store      CleanupStore
	brush      BrushEvictor
	media      MediaEvictor
	statFSFn   StatFSFunc
	fileLinkFn FileLinkFunc
	nowFn      func() time.Time
}

func (g *SpaceGuard) snapshotDeps() guardDeps {
	g.mu.RLock()
	defer g.mu.RUnlock()
	d := guardDeps{
		store:      g.store,
		brush:      g.brush,
		media:      g.media,
		statFSFn:   g.statFSFn,
		fileLinkFn: g.fileLinkFn,
		nowFn:      g.nowFn,
	}
	if d.statFSFn == nil {
		d.statFSFn = StatFS
	}
	if d.fileLinkFn == nil {
		d.fileLinkFn = FileLinkInfo
	}
	if d.nowFn == nil {
		d.nowFn = time.Now
	}
	return d
}

// RunCheck performs a scheduled/automatic or pre-organize check.
// In automatic mode, only mounts strictly exceeding TriggerPercent are cleaned.
func (g *SpaceGuard) RunCheck(ctx context.Context, trigger string, forceDryRun bool) (*model.DiskCleanupReport, error) {
	cfg := g.readConfig()
	if strings.TrimSpace(trigger) == "" {
		trigger = "auto"
	}
	dryRun := forceDryRun || cfg.StorageGuard.DryRun
	return g.RunCleanup(ctx, trigger, dryRun, false)
}

// RunCleanup inspects all watched mounts and runs the tiered cleanup ladder when needed.
// When forceRun is false, only mounts strictly above TriggerPercent are cleaned.
// When forceRun is true, mounts above TargetPercent reclaim down to TargetPercent, and
// safe Tier 1 housekeeping (caches, expired quarantine, old backups) may also run.
func (g *SpaceGuard) RunCleanup(ctx context.Context, trigger string, dryRun bool, forceRun bool) (*model.DiskCleanupReport, error) {
	if g == nil {
		return nil, errors.New("storage guard is nil")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if !g.running.CompareAndSwap(false, true) {
		return nil, ErrAlreadyRunning
	}
	defer g.running.Store(false)

	deps := g.snapshotDeps()
	cfg := g.readConfig()
	sgCfg := effectiveGuardConfig(cfg.StorageGuard)
	dryRun = dryRun || sgCfg.DryRun
	startedAt := deps.nowFn()

	trigger = strings.TrimSpace(trigger)
	if trigger == "" {
		if dryRun {
			trigger = "dry_run"
		} else if forceRun {
			trigger = "manual"
		} else {
			trigger = "auto"
		}
	}

	mountsBefore, rawPctBefore := g.inspectMountsLockedDeps(cfg, sgCfg, deps, startedAt, false)

	report := &model.DiskCleanupReport{
		ID:           generateReportID(startedAt),
		Trigger:      trigger,
		DryRun:       dryRun,
		StartedAt:    startedAt,
		MountsBefore: mountsBefore,
		Items:        []model.DiskCleanupItem{},
	}

	if !forceRun && !sgCfg.Enabled {
		g.syncCircuits(mountsBefore, rawPctBefore, sgCfg.TriggerPercent, false)
		report.MountsAfter = cloneMountStatuses(mountsBefore)
		report.FinishedAt = deps.nowFn()
		report.Summary = "storage guard disabled"
		return report, nil
	}

	hasCritical := false
	for _, m := range mountsBefore {
		if rawPctBefore[m.DeviceID] > sgCfg.TriggerPercent {
			hasCritical = true
			break
		}
	}

	if !forceRun && !hasCritical {
		// Healthy pass: clear any stale open circuits on mounts now <= TriggerPercent.
		if !dryRun {
			g.syncCircuits(mountsBefore, rawPctBefore, sgCfg.TriggerPercent, sgCfg.Enabled)
		}
		report.MountsAfter = cloneMountStatuses(mountsBefore)
		report.FinishedAt = deps.nowFn()
		report.Summary = fmt.Sprintf("all %d mount(s) at or below %.1f%% threshold", len(mountsBefore), sgCfg.TriggerPercent)
		applog.Debugf("storage", "空间守卫巡检正常 (%s): %s", trigger, report.Summary)
		return report, nil
	}

	allowedRoots := buildAllowedRoots(cfg)
	handledPaths := make(map[string]bool)

	var (
		mediaCandidatesLoaded bool
		mediaCandidates       []MediaEvictionCandidate
		mediaCandidatesErr    error
	)
	loadMediaCandidates := func() ([]MediaEvictionCandidate, error) {
		if !mediaCandidatesLoaded {
			mediaCandidatesLoaded = true
			if deps.media != nil {
				mediaCandidates, mediaCandidatesErr = deps.media.ListEvictionCandidates(sgCfg.ProtectFavorites)
			}
		}
		return mediaCandidates, mediaCandidatesErr
	}

	dataDir := cleanAbsPath(cfg.Server.DataDir)
	var transcodeCacheDir, artworkCacheDir string
	if dataDir != "" {
		transcodeCacheDir = filepath.Join(dataDir, "media_cache", "transcode")
		artworkCacheDir = filepath.Join(dataDir, "media_cache", "artwork")
	}
	transcodeDev, transcodeDevOK := resolvePathDevice(transcodeCacheDir, deps.statFSFn)
	artworkDev, artworkDevOK := resolvePathDevice(artworkCacheDir, deps.statFSFn)
	transcodePruned := false
	artworkPruned := false

	for _, mount := range mountsBefore {
		if ctx.Err() != nil {
			break
		}
		rawPct := rawPctBefore[mount.DeviceID]
		isCritical := rawPct > sgCfg.TriggerPercent
		if !forceRun && !isCritical {
			continue
		}

		bytesNeeded := computeBytesNeeded(mount, rawPct, sgCfg, isCritical)
		var freedOnMount int64

		// Tier 1: Transcode & artwork caches (independently resolved by mount device), quarantine directories, old SQLite backups.
		if ctx.Err() == nil && sgCfg.CleanCaches && deps.media != nil && !transcodePruned &&
			(isCritical || forceRun) && (!isCritical || freedOnMount < bytesNeeded) &&
			pathMatchesMount(transcodeCacheDir, transcodeDev, transcodeDevOK, mount) {
			transcodePruned = true
			items, freed := deps.media.PruneTranscodeCache(dryRun)
			for _, it := range items {
				it = normalizeTierItem(it, 1, "cache", mount.MountPoint)
				recordCleanupItem(report, it)
			}
			if freed > 0 {
				freedOnMount += freed
			}
		}
		if ctx.Err() == nil && sgCfg.CleanCaches && deps.media != nil && !artworkPruned &&
			(isCritical || forceRun) && (!isCritical || freedOnMount < bytesNeeded) &&
			pathMatchesMount(artworkCacheDir, artworkDev, artworkDevOK, mount) {
			artworkPruned = true
			maxArtwork := int64(cfg.Media.ArtworkCacheMaxMB) * 1024 * 1024
			if maxArtwork <= 0 {
				maxArtwork = 1024 * 1024 * 1024
			}
			artworkLimit := maxArtwork
			if isCritical {
				artworkLimit = maxArtwork / 4
			}
			items, freed := deps.media.PruneArtworkCache(artworkLimit, dryRun)
			for _, it := range items {
				it = normalizeTierItem(it, 1, "cache", mount.MountPoint)
				recordCleanupItem(report, it)
			}
			if freed > 0 {
				freedOnMount += freed
			}
		}

		if ctx.Err() == nil && sgCfg.CleanQuarantine && (!isCritical || freedOnMount < bytesNeeded) {
			freed := g.cleanQuarantineOnMount(ctx, cfg, sgCfg, mount, allowedRoots, deps, isCritical, bytesNeeded, freedOnMount, dryRun, report)
			freedOnMount += freed
		}

		if ctx.Err() == nil && sgCfg.CleanCaches && (!isCritical || freedOnMount < bytesNeeded) {
			freed := g.cleanBackupsOnMount(ctx, cfg, mount, allowedRoots, deps, isCritical, bytesNeeded, freedOnMount, dryRun, report)
			freedOnMount += freed
		}

		// Tiers 2-5 only run when there is actual byte pressure to reclaim (bytesNeeded > 0).
		if bytesNeeded <= 0 || freedOnMount >= bytesNeeded {
			report.TotalFreedBytes += freedOnMount
			continue
		}

		// Tier 2: Brush torrents.
		if ctx.Err() == nil && sgCfg.CleanBrushTorrents && deps.brush != nil && freedOnMount < bytesNeeded {
			remaining := bytesNeeded - freedOnMount
			items, freed, err := deps.brush.EvictForSpace(ctx, mount.DeviceID, remaining, dryRun)
			if err != nil {
				recordCleanupItem(report, model.DiskCleanupItem{
					Tier:       2,
					Category:   "brush",
					MountPoint: mount.MountPoint,
					Action:     "error",
					Reason:     "brush eviction failed",
					Error:      err.Error(),
				})
			} else {
				for _, it := range items {
					it = normalizeTierItem(it, 2, "brush", mount.MountPoint)
					recordCleanupItem(report, it)
				}
				if freed > 0 {
					freedOnMount += freed
				}
			}
		}

		if freedOnMount >= bytesNeeded || ctx.Err() != nil {
			report.TotalFreedBytes += freedOnMount
			continue
		}

		needMedia := deps.media != nil && (sgCfg.CleanDuplicateVersions || sgCfg.CleanWatchedMedia || sgCfg.CleanOldUnwatchedMedia)
		if !needMedia {
			report.TotalFreedBytes += freedOnMount
			continue
		}

		candidates, candErr := loadMediaCandidates()
		if candErr != nil {
			recordCleanupItem(report, model.DiskCleanupItem{
				Tier:       3,
				Category:   "duplicate",
				MountPoint: mount.MountPoint,
				Action:     "error",
				Reason:     "list media eviction candidates failed",
				Error:      candErr.Error(),
			})
			report.TotalFreedBytes += freedOnMount
			continue
		}

		// Tier 3: Duplicate versions (keep best version per ItemID, evict lower-priority redundant versions).
		if ctx.Err() == nil && sgCfg.CleanDuplicateVersions && freedOnMount < bytesNeeded {
			freed := g.cleanDuplicateVersionsOnMount(ctx, sgCfg, mount, allowedRoots, deps, candidates, handledPaths, bytesNeeded, freedOnMount, dryRun, report)
			freedOnMount += freed
		}

		// Tier 4: Watched media older than MinWatchedAgeDays (oldest watched first, tie-break largest).
		if ctx.Err() == nil && sgCfg.CleanWatchedMedia && freedOnMount < bytesNeeded {
			freed := g.cleanWatchedMediaOnMount(ctx, sgCfg, mount, allowedRoots, deps, candidates, handledPaths, bytesNeeded, freedOnMount, dryRun, report)
			freedOnMount += freed
		}

		// Tier 5: Old unwatched media (opt-in; default OFF).
		if ctx.Err() == nil && sgCfg.CleanOldUnwatchedMedia && freedOnMount < bytesNeeded {
			freed := g.cleanUnwatchedMediaOnMount(ctx, sgCfg, mount, allowedRoots, deps, candidates, handledPaths, bytesNeeded, freedOnMount, dryRun, report)
			freedOnMount += freed
		}

		report.TotalFreedBytes += freedOnMount
	}

	finishedAt := deps.nowFn()
	report.FinishedAt = finishedAt

	if dryRun {
		report.MountsAfter = cloneMountStatuses(mountsBefore)
	} else {
		mountsAfter, rawPctAfter := g.inspectMountsLockedDeps(cfg, sgCfg, deps, finishedAt, false)
		circuitTriggered := g.syncCircuits(mountsAfter, rawPctAfter, sgCfg.TriggerPercent, sgCfg.Enabled)
		report.MountsAfter = mountsAfter
		report.CircuitTriggered = circuitTriggered
	}

	report.Summary = buildReportSummary(report)
	g.recordCompletedReport(report, deps.store)
	errItems := 0
	for _, it := range report.Items {
		if it.Action == "error" || it.Error != "" {
			errItems++
		}
	}
	dryTag := ""
	if dryRun {
		dryTag = "·模拟"
	}
	freedMB := float64(report.TotalFreedBytes) / (1024 * 1024)
	switch {
	case report.CircuitTriggered:
		applog.Warnf("storage", "空间守卫触发熔断 (%s%s): 释放 %.1f MB，处理 %d 项，异常 %d 项 (%s)",
			trigger, dryTag, freedMB, len(report.Items), errItems, report.Summary)
	case errItems > 0:
		applog.Warnf("storage", "空间守卫清理含异常 (%s%s): 释放 %.1f MB，处理 %d 项，异常 %d 项 (%s)",
			trigger, dryTag, freedMB, len(report.Items), errItems, report.Summary)
	case report.TotalFreedBytes > 0 || len(report.Items) > 0 || forceRun:
		applog.Infof("storage", "空间守卫清理完成 (%s%s): 释放 %.1f MB，处理 %d 项 (%s)",
			trigger, dryTag, freedMB, len(report.Items), report.Summary)
	}
	return cloneReport(report), nil
}

// Status returns the current SpaceGuard configuration, mount health, circuit-breaker state,
// latest cleanup report, and cumulative all-time reclaimed bytes.
func (g *SpaceGuard) Status(ctx context.Context) model.StorageGuardStatus {
	if g == nil {
		return model.StorageGuardStatus{Mounts: []model.DiskMountStatus{}}
	}
	deps := g.snapshotDeps()
	cfg := g.readConfig()
	sgCfg := effectiveGuardConfig(cfg.StorageGuard)
	now := deps.nowFn()

	if !sgCfg.Enabled {
		g.circuitMu.Lock()
		clear(g.circuitOpen)
		g.circuitMu.Unlock()
	}

	mounts, rawPcts := g.inspectMountsLockedDeps(cfg, sgCfg, deps, now, true)
	anyOpen := false
	if sgCfg.Enabled {
		for _, m := range mounts {
			if m.CircuitOpen {
				anyOpen = true
				break
			}
		}
		// Also check if any tracked device outside current watch list still has an open circuit.
		if !anyOpen {
			g.circuitMu.RLock()
			for devID, open := range g.circuitOpen {
				if open {
					if _, seen := rawPcts[devID]; !seen {
						anyOpen = true
						break
					}
				}
			}
			g.circuitMu.RUnlock()
		}
	}

	g.mu.RLock()
	hydrated := g.storeHydrated
	last := cloneReportCapped(g.lastReport, maxStatusReportItems)
	totalFreed := g.totalFreed
	g.mu.RUnlock()

	if !hydrated && deps.store != nil {
		var (
			loadedLast    *model.DiskCleanupReport
			loadedFreed   int64
			loadedLastOK  bool
			loadedFreedOK bool
		)
		if list, err := deps.store.ListDiskCleanupReports(1); err == nil {
			loadedLastOK = true
			if len(list) > 0 {
				cp := list[0]
				loadedLast = cloneReport(&cp)
			}
		}
		if v, err := deps.store.GetDiskCleanupTotalFreed(); err == nil {
			loadedFreedOK = true
			loadedFreed = v
		}

		g.mu.Lock()
		if g.store == deps.store && !g.storeHydrated {
			if g.lastReport == nil && loadedLast != nil {
				g.lastReport = loadedLast
			}
			if loadedFreedOK {
				g.totalFreed = loadedFreed
			}
			if loadedLastOK && loadedFreedOK {
				g.storeHydrated = true
			}
		}
		last = cloneReportCapped(g.lastReport, maxStatusReportItems)
		totalFreed = g.totalFreed
		g.mu.Unlock()
	}

	return model.StorageGuardStatus{
		Enabled:           sgCfg.Enabled,
		DryRun:            sgCfg.DryRun,
		Running:           g.running.Load(),
		TriggerPercent:    sgCfg.TriggerPercent,
		TargetPercent:     sgCfg.TargetPercent,
		WarnPercent:       sgCfg.WarnPercent,
		AnyCircuitOpen:    anyOpen,
		Mounts:            mounts,
		LastReport:        last,
		TotalFreedAllTime: totalFreed,
	}
}

// InspectMounts returns the current deduplicated DiskMountStatus list across watched mounts.
func (g *SpaceGuard) InspectMounts() []model.DiskMountStatus {
	if g == nil {
		return []model.DiskMountStatus{}
	}
	deps := g.snapshotDeps()
	cfg := g.readConfig()
	sgCfg := effectiveGuardConfig(cfg.StorageGuard)
	mounts, _ := g.inspectMountsLockedDeps(cfg, sgCfg, deps, deps.nowFn(), false)
	return mounts
}

// ListLogs returns recent cleanup reports from the CleanupStore (or in-memory buffer if store is nil).
func (g *SpaceGuard) ListLogs(limit int) ([]model.DiskCleanupReport, error) {
	if g == nil {
		return []model.DiskCleanupReport{}, nil
	}
	if limit <= 0 {
		limit = 50
	}
	if limit > 500 {
		limit = 500
	}

	deps := g.snapshotDeps()
	if deps.store != nil {
		list, err := deps.store.ListDiskCleanupReports(limit)
		if err != nil {
			return nil, err
		}
		if list == nil {
			return []model.DiskCleanupReport{}, nil
		}
		return list, nil
	}

	g.mu.RLock()
	defer g.mu.RUnlock()
	if len(g.memReports) == 0 {
		return []model.DiskCleanupReport{}, nil
	}
	n := len(g.memReports)
	if limit < n {
		n = limit
	}
	out := make([]model.DiskCleanupReport, 0, n)
	for i := 0; i < n; i++ {
		if cp := cloneReport(&g.memReports[i]); cp != nil {
			out = append(out, *cp)
		}
	}
	return out, nil
}

// IsMountCircuitOpen reports whether the circuit breaker is currently tripped for the filesystem
// backing path (walking up to the closest existing parent directory if path does not exist yet).
func (g *SpaceGuard) IsMountCircuitOpen(path string) bool {
	if g == nil || strings.TrimSpace(path) == "" {
		return false
	}
	if !g.readConfig().StorageGuard.Enabled {
		return false
	}
	deps := g.snapshotDeps()
	devID, ok := resolvePathDevice(path, deps.statFSFn)
	if !ok {
		return false
	}
	g.circuitMu.RLock()
	defer g.circuitMu.RUnlock()
	return g.circuitOpen[devID]
}

// --- Mount discovery, status & circuit breaker helpers ---

func (g *SpaceGuard) readConfig() *config.Config {
	if g == nil || g.cfgMgr == nil {
		return config.Default()
	}
	return g.cfgMgr.ReadOnly()
}

func effectiveGuardConfig(sg config.StorageGuardConfig) config.StorageGuardConfig {
	if sg.CheckIntervalMinutes <= 0 {
		sg.CheckIntervalMinutes = 10
	}
	if sg.TriggerPercent <= 0 || sg.TriggerPercent > 99.5 {
		sg.TriggerPercent = 96
	}
	if sg.TargetPercent <= 0 || sg.TargetPercent >= sg.TriggerPercent {
		sg.TargetPercent = sg.TriggerPercent - 6
		if sg.TargetPercent < 50 {
			sg.TargetPercent = 50
		}
	}
	if sg.WarnPercent <= 0 || sg.WarnPercent > sg.TriggerPercent {
		sg.WarnPercent = sg.TargetPercent
	}
	if sg.QuarantineRetainDays < 0 {
		sg.QuarantineRetainDays = 7
	}
	if sg.MinWatchedAgeDays < 0 {
		sg.MinWatchedAgeDays = 7
	}
	if sg.MinUnwatchedAgeDays < 0 {
		sg.MinUnwatchedAgeDays = 30
	}
	return sg
}

func mapQBPathForStorage(rawPath string, mappings []config.PathMapping) string {
	trimmed := strings.TrimSpace(rawPath)
	if trimmed == "" {
		return ""
	}
	if len(mappings) == 0 {
		return trimmed
	}
	mapped, err := qb.MapToContainerPath(trimmed, mappings)
	if err != nil {
		return ""
	}
	return filepath.FromSlash(mapped)
}

func collectWatchCandidatePaths(cfg *config.Config) []string {
	var raw []string
	for _, p := range cfg.StorageGuard.WatchPaths {
		if trimmed := strings.TrimSpace(p); trimmed != "" {
			raw = append(raw, trimmed)
		}
	}
	if len(raw) == 0 {
		mappings := cfg.QBittorrent.PathMappings
		raw = append(raw,
			cfg.Server.DataDir,
			cfg.Organizer.MoviePath,
			cfg.Organizer.TVPath,
			cfg.Organizer.AnimePath,
			cfg.Organizer.EducationPath,
			cfg.Organizer.UnknownPath,
			mapQBPathForStorage(cfg.Brush.DefaultSavePath, mappings),
			mapQBPathForStorage(cfg.QBittorrent.DownloadPlan.Movie.SavePath, mappings),
			mapQBPathForStorage(cfg.QBittorrent.DownloadPlan.TV.SavePath, mappings),
			mapQBPathForStorage(cfg.QBittorrent.DownloadPlan.Anime.SavePath, mappings),
			mapQBPathForStorage(cfg.QBittorrent.DownloadPlan.Brush.SavePath, mappings),
		)
		for _, lib := range cfg.Media.CustomLibraries {
			if !lib.Enabled {
				continue
			}
			raw = append(raw, lib.Paths...)
		}
	}

	seen := make(map[string]bool, len(raw))
	out := make([]string, 0, len(raw))
	for _, p := range raw {
		clean := cleanAbsPath(p)
		if clean == "" || seen[clean] {
			continue
		}
		seen[clean] = true
		out = append(out, clean)
	}
	return out
}

// resolveStatFS attempts statFS on path and, if absent, walks up to the closest existing
// non-root ancestor directory (while still allowing explicit "/" if path itself is "/").
func resolveStatFS(path string, statFn StatFSFunc) (resolvedPath string, usage FSUsage, err error) {
	clean := cleanAbsPath(path)
	if clean == "" {
		return "", FSUsage{}, errors.New("empty path")
	}
	u, err := statFn(clean)
	if err == nil {
		return clean, normalizeFSUsage(u), nil
	}
	if clean == string(filepath.Separator) {
		return "", FSUsage{}, err
	}

	cur := filepath.Dir(clean)
	for cur != "" && cur != "." && cur != string(filepath.Separator) {
		if u, statErr := statFn(cur); statErr == nil {
			return cur, normalizeFSUsage(u), nil
		}
		next := filepath.Dir(cur)
		if next == cur {
			break
		}
		cur = next
	}
	return "", FSUsage{}, err
}

func resolvePathDevice(path string, statFn StatFSFunc) (uint64, bool) {
	_, u, err := resolveStatFS(path, statFn)
	if err != nil {
		return 0, false
	}
	return u.DeviceID, true
}

func normalizeFSUsage(u FSUsage) FSUsage {
	if u.UsedPercent <= 0 && u.UsedBytes > 0 {
		usable := u.UsedBytes + u.FreeBytes
		if usable > 0 {
			u.UsedPercent = clampPercent((float64(u.UsedBytes) / float64(usable)) * 100.0)
		}
	} else {
		u.UsedPercent = clampPercent(u.UsedPercent)
	}
	return u
}

func (g *SpaceGuard) inspectMountsLockedDeps(
	cfg *config.Config,
	sgCfg config.StorageGuardConfig,
	deps guardDeps,
	checkedAt time.Time,
	autoClearRecovered bool,
) ([]model.DiskMountStatus, map[uint64]float64) {
	candidates := collectWatchCandidatePaths(cfg)

	type mountGroup struct {
		usage   FSUsage
		paths   []string
		pathSet map[string]bool
	}
	groups := make(map[uint64]*mountGroup)

	for _, p := range candidates {
		resolved, u, err := resolveStatFS(p, deps.statFSFn)
		if err != nil {
			continue
		}
		grp := groups[u.DeviceID]
		if grp == nil {
			grp = &mountGroup{
				usage:   u,
				pathSet: make(map[string]bool),
			}
			groups[u.DeviceID] = grp
		}
		if !grp.pathSet[resolved] {
			grp.pathSet[resolved] = true
			grp.paths = append(grp.paths, resolved)
		}
	}

	mounts := make([]model.DiskMountStatus, 0, len(groups))
	rawPcts := make(map[uint64]float64, len(groups))

	for devID, grp := range groups {
		sort.Strings(grp.paths)
		mountPoint := pickMountPoint(grp.paths, devID, deps.statFSFn)
		rawPct := grp.usage.UsedPercent
		rawPcts[devID] = rawPct

		status := classifyMountStatus(rawPct, sgCfg.WarnPercent, sgCfg.TriggerPercent)
		if autoClearRecovered && rawPct <= sgCfg.TriggerPercent {
			g.circuitMu.Lock()
			delete(g.circuitOpen, devID)
			g.circuitMu.Unlock()
		}

		g.circuitMu.RLock()
		cOpen := sgCfg.Enabled && g.circuitOpen[devID]
		g.circuitMu.RUnlock()

		mounts = append(mounts, model.DiskMountStatus{
			MountPoint:     mountPoint,
			DeviceID:       devID,
			ManagedPaths:   grp.paths,
			TotalBytes:     grp.usage.TotalBytes,
			UsedBytes:      grp.usage.UsedBytes,
			FreeBytes:      grp.usage.FreeBytes,
			UsedPercent:    formatDisplayPercent(rawPct, sgCfg.TriggerPercent),
			WarnPercent:    sgCfg.WarnPercent,
			TriggerPercent: sgCfg.TriggerPercent,
			TargetPercent:  sgCfg.TargetPercent,
			Status:         status,
			CircuitOpen:    cOpen,
			CheckedAt:      checkedAt,
		})
	}

	sort.Slice(mounts, func(i, j int) bool {
		if mounts[i].MountPoint != mounts[j].MountPoint {
			return mounts[i].MountPoint < mounts[j].MountPoint
		}
		return mounts[i].DeviceID < mounts[j].DeviceID
	})

	return mounts, rawPcts
}

func (g *SpaceGuard) syncCircuits(mounts []model.DiskMountStatus, rawPcts map[uint64]float64, triggerPct float64, enabled bool) bool {
	anyTriggered := false
	g.circuitMu.Lock()
	defer g.circuitMu.Unlock()
	if !enabled {
		clear(g.circuitOpen)
		for i := range mounts {
			mounts[i].CircuitOpen = false
		}
		return false
	}
	seen := make(map[uint64]struct{}, len(mounts))
	for i := range mounts {
		devID := mounts[i].DeviceID
		seen[devID] = struct{}{}
		if rawPcts[devID] > triggerPct {
			g.circuitOpen[devID] = true
			mounts[i].CircuitOpen = true
			anyTriggered = true
		} else {
			delete(g.circuitOpen, devID)
			mounts[i].CircuitOpen = false
		}
	}
	for devID := range g.circuitOpen {
		if _, ok := seen[devID]; !ok {
			delete(g.circuitOpen, devID)
		}
	}
	return anyTriggered
}

func pickMountPoint(paths []string, devID uint64, statFn StatFSFunc) string {
	if len(paths) == 0 {
		return ""
	}
	if len(paths) == 1 {
		return paths[0]
	}
	common := longestCommonDir(paths)
	if common != "" && common != "." && common != string(filepath.Separator) {
		if u, err := statFn(common); err == nil && u.DeviceID == devID {
			return common
		}
	}
	shortest := paths[0]
	for _, p := range paths[1:] {
		if len(p) < len(shortest) || (len(p) == len(shortest) && p < shortest) {
			shortest = p
		}
	}
	return shortest
}

func longestCommonDir(paths []string) string {
	if len(paths) == 0 {
		return ""
	}
	splitPath := func(p string) []string {
		clean := filepath.Clean(p)
		if clean == string(filepath.Separator) {
			return nil
		}
		trimmed := strings.TrimPrefix(clean, string(filepath.Separator))
		if trimmed == "" {
			return nil
		}
		return strings.Split(trimmed, string(filepath.Separator))
	}

	isAbs := filepath.IsAbs(paths[0])
	prefix := splitPath(paths[0])
	for _, p := range paths[1:] {
		if filepath.IsAbs(p) != isAbs {
			return ""
		}
		parts := splitPath(p)
		n := len(prefix)
		if len(parts) < n {
			n = len(parts)
		}
		matched := 0
		for matched < n && prefix[matched] == parts[matched] {
			matched++
		}
		prefix = prefix[:matched]
		if len(prefix) == 0 {
			break
		}
	}
	if len(prefix) == 0 {
		if isAbs {
			return string(filepath.Separator)
		}
		return ""
	}
	joined := filepath.Join(prefix...)
	if isAbs {
		return string(filepath.Separator) + joined
	}
	return joined
}

func classifyMountStatus(usedPct, warnPct, triggerPct float64) string {
	if usedPct > triggerPct {
		return "critical"
	}
	if usedPct >= warnPct {
		return "warn"
	}
	return "ok"
}

func computeBytesNeeded(mount model.DiskMountStatus, rawUsedPct float64, sgCfg config.StorageGuardConfig, isCritical bool) int64 {
	// Compute target directly against usable capacity (UsedBytes + FreeBytes) whenever positive
	// so target bytes match df/StatFS UsedPercent semantics on filesystems with reserved blocks (e.g. ext4 5%).
	usable := mount.UsedBytes + mount.FreeBytes
	if usable <= 0 {
		usable = mount.TotalBytes
	}
	targetUsed := int64(float64(usable) * (sgCfg.TargetPercent / 100.0))
	bytesNeeded := mount.UsedBytes - targetUsed
	if bytesNeeded < 1 && isCritical {
		bytesNeeded = 1
	}
	if bytesNeeded < 0 {
		return 0
	}
	return bytesNeeded
}

// --- Tier 1: Quarantine & SQLite backups ---

type quarantineFileEntry struct {
	path  string
	qRoot string
	size  int64
	nlink uint64
	mtime time.Time
}

func (g *SpaceGuard) cleanQuarantineOnMount(
	ctx context.Context,
	cfg *config.Config,
	sgCfg config.StorageGuardConfig,
	mount model.DiskMountStatus,
	allowedRoots *rootSet,
	deps guardDeps,
	isCritical bool,
	bytesNeeded int64,
	alreadyFreed int64,
	dryRun bool,
	report *model.DiskCleanupReport,
) int64 {
	qDirs := collectQuarantineDirs(cfg)
	if len(qDirs) == 0 {
		return 0
	}

	now := deps.nowFn()
	cutoff := now.Add(-time.Duration(sgCfg.QuarantineRetainDays) * 24 * time.Hour)

	var expired, recent []quarantineFileEntry
	var touchedRoots []string

	for _, qDir := range qDirs {
		if ctx.Err() != nil {
			break
		}
		if !allowedRoots.isStrictlyInside(qDir) {
			continue
		}
		fi, err := os.Lstat(qDir)
		if err != nil || !fi.IsDir() {
			continue
		}
		qDev, qDevOK := resolvePathDevice(qDir, deps.statFSFn)
		if !pathMatchesMount(qDir, qDev, qDevOK, mount) {
			continue
		}
		touchedRoots = append(touchedRoots, qDir)

		_ = filepath.WalkDir(qDir, func(path string, d fs.DirEntry, walkErr error) error {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if walkErr != nil || d == nil || d.IsDir() {
				return nil
			}
			absPath := cleanAbsPath(path)
			if !isPathStrictlyInside(qDir, absPath) || !allowedRoots.isStrictlyInside(absPath) {
				return nil
			}
			size, dev, _, nlink, mtime, statErr := deps.fileLinkFn(absPath)
			if statErr != nil {
				return nil
			}
			if dev != 0 && mount.DeviceID != 0 && dev != mount.DeviceID {
				return nil
			}
			entry := quarantineFileEntry{
				path:  absPath,
				qRoot: qDir,
				size:  size,
				nlink: nlink,
				mtime: mtime,
			}
			if sgCfg.QuarantineRetainDays == 0 || mtime.Before(cutoff) {
				expired = append(expired, entry)
			} else {
				recent = append(recent, entry)
			}
			return nil
		})
	}

	sortQuarantineEntries(expired)
	sortQuarantineEntries(recent)

	var freed int64
	processBucket := func(entries []quarantineFileEntry, reason string, checkBudget bool, skipHardlinks bool) {
		for _, ent := range entries {
			if ctx.Err() != nil {
				return
			}
			if checkBudget && alreadyFreed+freed >= bytesNeeded {
				return
			}
			if !isPathStrictlyInside(ent.qRoot, ent.path) || !allowedRoots.isStrictlyInside(ent.path) {
				continue
			}
			if deps.media != nil && deps.media.IsPathActivelyStreaming(ent.path) {
				recordCleanupItem(report, model.DiskCleanupItem{
					Tier:             1,
					Category:         "quarantine",
					MountPoint:       mount.MountPoint,
					Path:             ent.path,
					Title:            filepath.Base(ent.path),
					SizeBytes:        ent.size,
					ReclaimableBytes: 0,
					Nlink:            ent.nlink,
					Action:           "skipped_active",
					Reason:           "file is actively streaming",
					Deleted:          false,
				})
				continue
			}

			// Re-check nlink immediately before removal so chained hardlinks in quarantine
			// count reclaimed bytes accurately on the final link only.
			size, _, _, nlink, _, statErr := deps.fileLinkFn(ent.path)
			if statErr != nil {
				if os.IsNotExist(statErr) {
					continue
				}
				size = ent.size
				nlink = ent.nlink
			}
			if skipHardlinks && nlink > 1 {
				recordCleanupItem(report, model.DiskCleanupItem{
					Tier:             1,
					Category:         "quarantine",
					MountPoint:       mount.MountPoint,
					Path:             ent.path,
					Title:            filepath.Base(ent.path),
					SizeBytes:        size,
					ReclaimableBytes: 0,
					Nlink:            nlink,
					Action:           "skipped_hardlink",
					Reason:           fmt.Sprintf("hardlinked recent quarantine file (nlink=%d); deleting would free 0 bytes", nlink),
					Deleted:          false,
				})
				continue
			}
			reclaimable := size
			if nlink > 1 {
				reclaimable = 0
			}

			if dryRun {
				recordCleanupItem(report, model.DiskCleanupItem{
					Tier:             1,
					Category:         "quarantine",
					MountPoint:       mount.MountPoint,
					Path:             ent.path,
					Title:            filepath.Base(ent.path),
					SizeBytes:        size,
					ReclaimableBytes: reclaimable,
					Nlink:            nlink,
					Action:           "would_delete",
					Reason:           reason,
					Deleted:          false,
				})
				freed += reclaimable
				continue
			}

			if err := os.Remove(ent.path); err != nil {
				if os.IsNotExist(err) {
					continue
				}
				recordCleanupItem(report, model.DiskCleanupItem{
					Tier:             1,
					Category:         "quarantine",
					MountPoint:       mount.MountPoint,
					Path:             ent.path,
					Title:            filepath.Base(ent.path),
					SizeBytes:        size,
					ReclaimableBytes: 0,
					Nlink:            nlink,
					Action:           "error",
					Reason:           reason,
					Deleted:          false,
					Error:            err.Error(),
				})
				continue
			}

			recordCleanupItem(report, model.DiskCleanupItem{
				Tier:             1,
				Category:         "quarantine",
				MountPoint:       mount.MountPoint,
				Path:             ent.path,
				Title:            filepath.Base(ent.path),
				SizeBytes:        size,
				ReclaimableBytes: reclaimable,
				Nlink:            nlink,
				Action:           "deleted",
				Reason:           reason,
				Deleted:          true,
			})
			freed += reclaimable
		}
	}

	processBucket(expired, "expired quarantine file", isCritical, false)
	if isCritical && alreadyFreed+freed < bytesNeeded {
		processBucket(recent, "quarantine file (critical disk pressure)", true, true)
	}

	if !dryRun {
		for _, qRoot := range touchedRoots {
			pruneEmptySubdirs(qRoot, allowedRoots)
		}
	}

	return freed
}

func sortQuarantineEntries(entries []quarantineFileEntry) {
	sort.Slice(entries, func(i, j int) bool {
		if !entries[i].mtime.Equal(entries[j].mtime) {
			return entries[i].mtime.Before(entries[j].mtime)
		}
		if entries[i].size != entries[j].size {
			return entries[i].size > entries[j].size
		}
		return entries[i].path < entries[j].path
	})
}

func collectQuarantineDirs(cfg *config.Config) []string {
	qName := strings.TrimSpace(cfg.Organizer.QuarantineDir)
	if qName == "" {
		qName = defaultQuarantineDir
	}
	var names []string
	if isSafeSingleDirName(qName) {
		names = append(names, qName)
	}
	if qName != legacyQuarantineDir {
		names = append(names, legacyQuarantineDir)
	}

	// Strictly use managed organizer/media library roots; NEVER include WatchPaths.
	var roots []string
	roots = append(roots,
		cfg.Organizer.MoviePath,
		cfg.Organizer.TVPath,
		cfg.Organizer.AnimePath,
		cfg.Organizer.EducationPath,
		cfg.Organizer.UnknownPath,
	)
	for _, lib := range cfg.Media.CustomLibraries {
		if lib.Enabled {
			roots = append(roots, lib.Paths...)
		}
	}

	seen := make(map[string]bool)
	var out []string
	for _, r := range roots {
		absRoot := cleanAbsPath(r)
		if absRoot == "" || absRoot == string(filepath.Separator) {
			continue
		}
		for _, name := range names {
			qDir := filepath.Join(absRoot, name)
			if !seen[qDir] {
				seen[qDir] = true
				out = append(out, qDir)
			}
		}
	}
	sort.Strings(out)
	return out
}

func (g *SpaceGuard) cleanBackupsOnMount(
	ctx context.Context,
	cfg *config.Config,
	mount model.DiskMountStatus,
	allowedRoots *rootSet,
	deps guardDeps,
	isCritical bool,
	bytesNeeded int64,
	alreadyFreed int64,
	dryRun bool,
	report *model.DiskCleanupReport,
) int64 {
	dataDir := cleanAbsPath(cfg.Server.DataDir)
	if dataDir == "" || dataDir == string(filepath.Separator) {
		return 0
	}
	backupsDir := filepath.Join(dataDir, "backups")
	if !allowedRoots.isStrictlyInside(backupsDir) {
		return 0
	}
	fi, err := os.Lstat(backupsDir)
	if err != nil || !fi.IsDir() {
		return 0
	}
	bDev, bDevOK := resolvePathDevice(backupsDir, deps.statFSFn)
	if !pathMatchesMount(backupsDir, bDev, bDevOK, mount) {
		return 0
	}

	type backupEntry struct {
		path  string
		size  int64
		nlink uint64
		mtime time.Time
	}
	var backups []backupEntry
	_ = filepath.WalkDir(backupsDir, func(path string, d fs.DirEntry, walkErr error) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if walkErr != nil || d == nil || d.IsDir() {
			return nil
		}
		if !isSQLiteBackupFile(d.Name()) {
			return nil
		}
		absPath := cleanAbsPath(path)
		if !isPathStrictlyInside(backupsDir, absPath) || !allowedRoots.isStrictlyInside(absPath) {
			return nil
		}
		size, dev, _, nlink, mtime, statErr := deps.fileLinkFn(absPath)
		if statErr != nil {
			return nil
		}
		if dev != 0 && mount.DeviceID != 0 && dev != mount.DeviceID {
			return nil
		}
		backups = append(backups, backupEntry{
			path:  absPath,
			size:  size,
			nlink: nlink,
			mtime: mtime,
		})
		return nil
	})

	retain := cfg.Organizer.BackupRetainCount
	if retain < 1 {
		retain = 1
	}
	if len(backups) <= retain {
		return 0
	}

	// Keep newest `retain` backups; delete older ones oldest-first.
	sort.Slice(backups, func(i, j int) bool {
		if !backups[i].mtime.Equal(backups[j].mtime) {
			return backups[i].mtime.After(backups[j].mtime)
		}
		return backups[i].path > backups[j].path
	})
	stale := backups[retain:]
	sort.Slice(stale, func(i, j int) bool {
		if !stale[i].mtime.Equal(stale[j].mtime) {
			return stale[i].mtime.Before(stale[j].mtime)
		}
		return stale[i].path < stale[j].path
	})

	var freed int64
	for _, b := range stale {
		if ctx.Err() != nil {
			break
		}
		if isCritical && alreadyFreed+freed >= bytesNeeded {
			break
		}
		if b.nlink > 1 {
			recordCleanupItem(report, model.DiskCleanupItem{
				Tier:             1,
				Category:         "cache",
				MountPoint:       mount.MountPoint,
				Path:             b.path,
				Title:            filepath.Base(b.path),
				SizeBytes:        b.size,
				ReclaimableBytes: 0,
				Nlink:            b.nlink,
				Action:           "skipped_hardlink",
				Reason:           fmt.Sprintf("hardlinked backup (nlink=%d); deleting would free 0 bytes", b.nlink),
				Deleted:          false,
			})
			continue
		}
		if dryRun {
			recordCleanupItem(report, model.DiskCleanupItem{
				Tier:             1,
				Category:         "cache",
				MountPoint:       mount.MountPoint,
				Path:             b.path,
				Title:            filepath.Base(b.path),
				SizeBytes:        b.size,
				ReclaimableBytes: b.size,
				Nlink:            b.nlink,
				Action:           "would_delete",
				Reason:           fmt.Sprintf("old sqlite backup (beyond retain=%d)", retain),
				Deleted:          false,
			})
			freed += b.size
			continue
		}
		if err := os.Remove(b.path); err != nil {
			if os.IsNotExist(err) {
				continue
			}
			recordCleanupItem(report, model.DiskCleanupItem{
				Tier:             1,
				Category:         "cache",
				MountPoint:       mount.MountPoint,
				Path:             b.path,
				Title:            filepath.Base(b.path),
				SizeBytes:        b.size,
				ReclaimableBytes: 0,
				Nlink:            b.nlink,
				Action:           "error",
				Reason:           "old sqlite backup",
				Deleted:          false,
				Error:            err.Error(),
			})
			continue
		}
		recordCleanupItem(report, model.DiskCleanupItem{
			Tier:             1,
			Category:         "cache",
			MountPoint:       mount.MountPoint,
			Path:             b.path,
			Title:            filepath.Base(b.path),
			SizeBytes:        b.size,
			ReclaimableBytes: b.size,
			Nlink:            b.nlink,
			Action:           "deleted",
			Reason:           fmt.Sprintf("old sqlite backup (beyond retain=%d)", retain),
			Deleted:          true,
		})
		freed += b.size
	}

	if !dryRun && freed > 0 {
		pruneEmptySubdirs(backupsDir, allowedRoots)
	}
	return freed
}

func isSQLiteBackupFile(name string) bool {
	ext := strings.ToLower(filepath.Ext(name))
	switch ext {
	case ".db", ".sqlite", ".sqlite3", ".bak":
		return true
	default:
		return false
	}
}

// --- Tiers 3, 4, 5: Media eviction ---

type resolvedCandidate struct {
	cand    MediaEvictionCandidate
	absPath string
	size    int64
	dev     uint64
	nlink   uint64
	mtime   time.Time
}

func (g *SpaceGuard) cleanDuplicateVersionsOnMount(
	ctx context.Context,
	sgCfg config.StorageGuardConfig,
	mount model.DiskMountStatus,
	allowedRoots *rootSet,
	deps guardDeps,
	candidates []MediaEvictionCandidate,
	handledPaths map[string]bool,
	bytesNeeded int64,
	alreadyFreed int64,
	dryRun bool,
	report *model.DiskCleanupReport,
) int64 {
	// Group existing duplicate candidates by ItemID across all mounts so we always keep the
	// globally best surviving version and only evict redundant copies on this mount.
	// Pre-filter SiblingCount > 1 BEFORE calling fileLinkFn to avoid stating singletons.
	groups := make(map[string][]resolvedCandidate)
	for _, c := range candidates {
		if c.ItemID == "" || c.SiblingCount <= 1 {
			continue
		}
		absPath := cleanAbsPath(c.Path)
		if absPath == "" || handledPaths[absPath] {
			continue
		}
		size, dev, _, nlink, mtime, err := deps.fileLinkFn(absPath)
		if err != nil {
			continue
		}
		if size <= 0 {
			size = c.Size
		}
		groups[c.ItemID] = append(groups[c.ItemID], resolvedCandidate{
			cand:    c,
			absPath: absPath,
			size:    size,
			dev:     dev,
			nlink:   nlink,
			mtime:   mtime,
		})
	}

	var redundant []resolvedCandidate
	for _, grp := range groups {
		if len(grp) < 2 {
			continue
		}

		// Sort best keeper first: KeepForever -> Favorited/InWatchlist -> InProgress -> highest Width*Height -> largest Size -> path.
		sort.Slice(grp, func(i, j int) bool {
			return duplicateKeepRankBetter(grp[i], grp[j], sgCfg.ProtectFavorites)
		})

		// Keep index 0; evaluate indices 1..len-1 that live on this mount.
		for _, rc := range grp[1:] {
			if !candidateOnMount(rc, mount) {
				continue
			}
			redundant = append(redundant, rc)
		}
	}

	// Evict lowest-resolution redundant versions first; tie-break by largest size to reclaim faster.
	sort.Slice(redundant, func(i, j int) bool {
		pi := int64(redundant[i].cand.Width) * int64(redundant[i].cand.Height)
		pj := int64(redundant[j].cand.Width) * int64(redundant[j].cand.Height)
		if pi != pj {
			return pi < pj
		}
		if redundant[i].size != redundant[j].size {
			return redundant[i].size > redundant[j].size
		}
		return redundant[i].absPath < redundant[j].absPath
	})

	var freed int64
	for _, rc := range redundant {
		if ctx.Err() != nil || alreadyFreed+freed >= bytesNeeded {
			break
		}
		if handledPaths[rc.absPath] {
			continue
		}
		f, handled := g.evictMediaCandidate(3, "duplicate", "redundant duplicate version", rc, sgCfg, mount, allowedRoots, deps, dryRun, report)
		if handled {
			handledPaths[rc.absPath] = true
		}
		freed += f
	}
	return freed
}

func duplicateKeepRankBetter(a, b resolvedCandidate, protectFavorites bool) bool {
	if a.cand.KeepForever != b.cand.KeepForever {
		return a.cand.KeepForever
	}
	aFav := a.cand.Favorited || a.cand.InWatchlist
	bFav := b.cand.Favorited || b.cand.InWatchlist
	if protectFavorites && aFav != bFav {
		return aFav
	}
	if a.cand.InProgress != b.cand.InProgress {
		return a.cand.InProgress
	}
	if !protectFavorites && aFav != bFav {
		return aFav
	}
	aPix := int64(a.cand.Width) * int64(a.cand.Height)
	bPix := int64(b.cand.Width) * int64(b.cand.Height)
	if aPix != bPix {
		return aPix > bPix
	}
	if a.size != b.size {
		return a.size > b.size
	}
	return a.absPath < b.absPath
}

func (g *SpaceGuard) cleanWatchedMediaOnMount(
	ctx context.Context,
	sgCfg config.StorageGuardConfig,
	mount model.DiskMountStatus,
	allowedRoots *rootSet,
	deps guardDeps,
	candidates []MediaEvictionCandidate,
	handledPaths map[string]bool,
	bytesNeeded int64,
	alreadyFreed int64,
	dryRun bool,
	report *model.DiskCleanupReport,
) int64 {
	now := deps.nowFn()
	cutoff := now.Add(-time.Duration(sgCfg.MinWatchedAgeDays) * 24 * time.Hour)

	var eligible []resolvedCandidate
	for _, c := range candidates {
		if !c.Watched {
			continue
		}
		if c.LastWatchedAt == nil {
			if sgCfg.MinWatchedAgeDays > 0 {
				continue
			}
		} else if c.LastWatchedAt.After(cutoff) {
			continue
		}
		if c.Dev != 0 && mount.DeviceID != 0 && c.Dev != mount.DeviceID {
			continue
		}
		absPath := cleanAbsPath(c.Path)
		if absPath == "" || handledPaths[absPath] {
			continue
		}
		size, dev, _, nlink, mtime, err := deps.fileLinkFn(absPath)
		if err != nil {
			continue
		}
		if size <= 0 {
			size = c.Size
		}
		rc := resolvedCandidate{
			cand:    c,
			absPath: absPath,
			size:    size,
			dev:     dev,
			nlink:   nlink,
			mtime:   mtime,
		}
		if !candidateOnMount(rc, mount) {
			continue
		}
		eligible = append(eligible, rc)
	}

	// Sort by LastWatchedAt ASC (oldest watched first), tie-break largest size DESC.
	sort.Slice(eligible, func(i, j int) bool {
		ti := watchedSortTime(eligible[i])
		tj := watchedSortTime(eligible[j])
		if !ti.Equal(tj) {
			return ti.Before(tj)
		}
		if eligible[i].size != eligible[j].size {
			return eligible[i].size > eligible[j].size
		}
		return eligible[i].absPath < eligible[j].absPath
	})

	var freed int64
	for _, rc := range eligible {
		if ctx.Err() != nil || alreadyFreed+freed >= bytesNeeded {
			break
		}
		if handledPaths[rc.absPath] {
			continue
		}
		reason := fmt.Sprintf("watched media older than %dd", sgCfg.MinWatchedAgeDays)
		f, handled := g.evictMediaCandidate(4, "watched", reason, rc, sgCfg, mount, allowedRoots, deps, dryRun, report)
		if handled {
			handledPaths[rc.absPath] = true
		}
		freed += f
	}
	return freed
}

func watchedSortTime(rc resolvedCandidate) time.Time {
	if rc.cand.LastWatchedAt != nil && !rc.cand.LastWatchedAt.IsZero() {
		return *rc.cand.LastWatchedAt
	}
	return candidateAgeTime(rc)
}

func (g *SpaceGuard) cleanUnwatchedMediaOnMount(
	ctx context.Context,
	sgCfg config.StorageGuardConfig,
	mount model.DiskMountStatus,
	allowedRoots *rootSet,
	deps guardDeps,
	candidates []MediaEvictionCandidate,
	handledPaths map[string]bool,
	bytesNeeded int64,
	alreadyFreed int64,
	dryRun bool,
	report *model.DiskCleanupReport,
) int64 {
	now := deps.nowFn()
	cutoff := now.Add(-time.Duration(sgCfg.MinUnwatchedAgeDays) * 24 * time.Hour)

	var eligible []resolvedCandidate
	for _, c := range candidates {
		if c.Watched {
			continue
		}
		if c.Dev != 0 && mount.DeviceID != 0 && c.Dev != mount.DeviceID {
			continue
		}
		// Pre-filter age against cutoff BEFORE calling fileLinkFn whenever DB metadata supplies AddedAt/Mtime.
		if metaAge := candidateMetaAgeTime(c); !metaAge.IsZero() && metaAge.After(cutoff) {
			continue
		}
		absPath := cleanAbsPath(c.Path)
		if absPath == "" || handledPaths[absPath] {
			continue
		}
		size, dev, _, nlink, mtime, err := deps.fileLinkFn(absPath)
		if err != nil {
			continue
		}
		if size <= 0 {
			size = c.Size
		}
		rc := resolvedCandidate{
			cand:    c,
			absPath: absPath,
			size:    size,
			dev:     dev,
			nlink:   nlink,
			mtime:   mtime,
		}
		if !candidateOnMount(rc, mount) {
			continue
		}
		ageTime := candidateAgeTime(rc)
		if ageTime.IsZero() || ageTime.After(cutoff) {
			continue
		}
		eligible = append(eligible, rc)
	}

	// Sort oldest first (AddedAt/Mtime ASC), tie-break largest size DESC.
	sort.Slice(eligible, func(i, j int) bool {
		ti := candidateAgeTime(eligible[i])
		tj := candidateAgeTime(eligible[j])
		if !ti.Equal(tj) {
			return ti.Before(tj)
		}
		if eligible[i].size != eligible[j].size {
			return eligible[i].size > eligible[j].size
		}
		return eligible[i].absPath < eligible[j].absPath
	})

	var freed int64
	for _, rc := range eligible {
		if ctx.Err() != nil || alreadyFreed+freed >= bytesNeeded {
			break
		}
		if handledPaths[rc.absPath] {
			continue
		}
		reason := fmt.Sprintf("unwatched media older than %dd", sgCfg.MinUnwatchedAgeDays)
		f, handled := g.evictMediaCandidate(5, "unwatched", reason, rc, sgCfg, mount, allowedRoots, deps, dryRun, report)
		if handled {
			handledPaths[rc.absPath] = true
		}
		freed += f
	}
	return freed
}

func candidateMetaAgeTime(c MediaEvictionCandidate) time.Time {
	if !c.AddedAt.IsZero() {
		return c.AddedAt
	}
	if c.Mtime > 0 {
		return time.Unix(c.Mtime, 0)
	}
	return time.Time{}
}

func candidateAgeTime(rc resolvedCandidate) time.Time {
	if t := candidateMetaAgeTime(rc.cand); !t.IsZero() {
		return t
	}
	return rc.mtime
}

func candidateOnMount(rc resolvedCandidate, mount model.DiskMountStatus) bool {
	if rc.dev != 0 && mount.DeviceID != 0 {
		return rc.dev == mount.DeviceID
	}
	return isPathInsideAnyRaw(rc.absPath, mount.ManagedPaths)
}

func protectionReason(c MediaEvictionCandidate, protectFavorites bool) (string, bool) {
	if c.KeepForever {
		return "protected: keep_forever", true
	}
	if protectFavorites && c.Favorited {
		return "protected: favorited", true
	}
	if protectFavorites && c.InWatchlist {
		return "in_watchlist", true
	}
	if c.InProgress {
		return "protected: playback in progress", true
	}
	return "", false
}

// evictMediaCandidate enforces all safety invariants (protection, active stream, path containment,
// hardlink count) and deletes the media file, matching sidecars, empty leaf directories, and DB index entry.
func (g *SpaceGuard) evictMediaCandidate(
	tier int,
	category string,
	reason string,
	rc resolvedCandidate,
	sgCfg config.StorageGuardConfig,
	mount model.DiskMountStatus,
	allowedRoots *rootSet,
	deps guardDeps,
	dryRun bool,
	report *model.DiskCleanupReport,
) (int64, bool) {
	title := strings.TrimSpace(rc.cand.Title)
	if title == "" {
		title = filepath.Base(rc.absPath)
	}

	// 1. Path containment guard — NEVER touch anything outside managed roots.
	if !allowedRoots.isStrictlyInside(rc.absPath) {
		recordCleanupItem(report, model.DiskCleanupItem{
			Tier:             tier,
			Category:         category,
			MountPoint:       mount.MountPoint,
			Path:             rc.absPath,
			Title:            title,
			SizeBytes:        rc.size,
			ReclaimableBytes: 0,
			Nlink:            rc.nlink,
			Action:           "skipped_protected",
			Reason:           "path outside managed storage roots",
			Deleted:          false,
		})
		return 0, true
	}

	// 2. Protection guard (KeepForever / Favorited / InProgress).
	if protReason, protected := protectionReason(rc.cand, sgCfg.ProtectFavorites); protected {
		recordCleanupItem(report, model.DiskCleanupItem{
			Tier:             tier,
			Category:         category,
			MountPoint:       mount.MountPoint,
			Path:             rc.absPath,
			Title:            title,
			SizeBytes:        rc.size,
			ReclaimableBytes: 0,
			Nlink:            rc.nlink,
			Action:           "skipped_protected",
			Reason:           protReason,
			Deleted:          false,
		})
		return 0, true
	}

	// 3. Active-stream guard.
	if deps.media != nil && (deps.media.IsPathActivelyStreaming(rc.absPath) ||
		(rc.cand.Path != "" && rc.cand.Path != rc.absPath && deps.media.IsPathActivelyStreaming(rc.cand.Path))) {
		recordCleanupItem(report, model.DiskCleanupItem{
			Tier:             tier,
			Category:         category,
			MountPoint:       mount.MountPoint,
			Path:             rc.absPath,
			Title:            title,
			SizeBytes:        rc.size,
			ReclaimableBytes: 0,
			Nlink:            rc.nlink,
			Action:           "skipped_active",
			Reason:           "file is actively streaming",
			Deleted:          false,
		})
		return 0, true
	}

	// 4. Hardlink awareness: re-check live link count right before removal.
	size, _, _, nlink, _, statErr := deps.fileLinkFn(rc.absPath)
	if statErr != nil {
		if os.IsNotExist(statErr) {
			return 0, true
		}
		recordCleanupItem(report, model.DiskCleanupItem{
			Tier:             tier,
			Category:         category,
			MountPoint:       mount.MountPoint,
			Path:             rc.absPath,
			Title:            title,
			SizeBytes:        rc.size,
			ReclaimableBytes: 0,
			Nlink:            rc.nlink,
			Action:           "error",
			Reason:           reason,
			Deleted:          false,
			Error:            statErr.Error(),
		})
		return 0, true
	}
	if size <= 0 {
		size = rc.size
	}
	if nlink > 1 {
		recordCleanupItem(report, model.DiskCleanupItem{
			Tier:             tier,
			Category:         category,
			MountPoint:       mount.MountPoint,
			Path:             rc.absPath,
			Title:            title,
			SizeBytes:        size,
			ReclaimableBytes: 0,
			Nlink:            nlink,
			Action:           "skipped_hardlink",
			Reason:           fmt.Sprintf("hardlinked (nlink=%d); deleting would free 0 bytes", nlink),
			Deleted:          false,
		})
		return 0, true
	}

	// 5. Dry-run preview (touches nothing on disk or DB).
	if dryRun {
		sidecarBytes := measureMatchingSidecars(rc.absPath, allowedRoots, deps.fileLinkFn)
		reclaimable := size + sidecarBytes
		recordCleanupItem(report, model.DiskCleanupItem{
			Tier:             tier,
			Category:         category,
			MountPoint:       mount.MountPoint,
			Path:             rc.absPath,
			Title:            title,
			SizeBytes:        size,
			ReclaimableBytes: reclaimable,
			Nlink:            nlink,
			Action:           "would_delete",
			Reason:           reason,
			Deleted:          false,
		})
		return reclaimable, true
	}

	// 6. Real deletion: remove file -> matching sidecars -> empty leaf dirs -> media index record.
	if err := os.Remove(rc.absPath); err != nil {
		if os.IsNotExist(err) {
			return 0, true
		}
		recordCleanupItem(report, model.DiskCleanupItem{
			Tier:             tier,
			Category:         category,
			MountPoint:       mount.MountPoint,
			Path:             rc.absPath,
			Title:            title,
			SizeBytes:        size,
			ReclaimableBytes: 0,
			Nlink:            nlink,
			Action:           "error",
			Reason:           reason,
			Deleted:          false,
			Error:            err.Error(),
		})
		return 0, true
	}

	sidecarFreed := removeMatchingSidecars(rc.absPath, allowedRoots, deps.fileLinkFn)
	pruneEmptyLeafDirs(filepath.Dir(rc.absPath), allowedRoots)

	var dbErrMsg string
	if deps.media != nil {
		if err := deps.media.RemoveEvictedMediaFile(rc.cand.Path); err != nil {
			dbErrMsg = fmt.Sprintf("remove media record: %v", err)
		}
	}

	reclaimable := size + sidecarFreed
	recordCleanupItem(report, model.DiskCleanupItem{
		Tier:             tier,
		Category:         category,
		MountPoint:       mount.MountPoint,
		Path:             rc.absPath,
		Title:            title,
		SizeBytes:        size,
		ReclaimableBytes: reclaimable,
		Nlink:            nlink,
		Action:           "deleted",
		Reason:           reason,
		Deleted:          true,
		Error:            dbErrMsg,
	})
	return reclaimable, true
}

// --- Sidecar & empty directory cleanup helpers ---

var sidecarExts = map[string]bool{
	".srt": true,
	".ass": true,
	".ssa": true,
	".vtt": true,
	".nfo": true,
}

var videoExts = map[string]bool{
	".mkv":  true,
	".mp4":  true,
	".m4v":  true,
	".avi":  true,
	".mov":  true,
	".wmv":  true,
	".flv":  true,
	".webm": true,
	".ts":   true,
	".m2ts": true,
	".mts":  true,
	".mpg":  true,
	".mpeg": true,
	".vob":  true,
	".iso":  true,
	".strm": true,
	".rmvb": true,
	".ogm":  true,
	".divx": true,
	".3gp":  true,
}

func stemMatchesSidecar(lowerStem, lowerName string) bool {
	if !strings.HasPrefix(lowerName, lowerStem) {
		return false
	}
	rest := lowerName[len(lowerStem):]
	if len(rest) == 0 {
		return false
	}
	return rest[0] == '.' || rest[0] == '-' || rest[0] == '_'
}

func findMatchingSidecars(videoPath string) []string {
	dir := filepath.Dir(videoPath)
	base := filepath.Base(videoPath)
	stem := strings.TrimSuffix(base, filepath.Ext(base))
	if stem == "" {
		return nil
	}
	lowerStem := strings.ToLower(stem)

	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil
	}

	// Collect stems of any other surviving video files in dir so we never delete a sidecar
	// belonging to a surviving sibling video with an equal or longer matching stem
	// (e.g. evicting "Dune (2021).mkv" must not delete "Dune (2021)-4K.zh.srt").
	var survivingVideoStems []string
	for _, ent := range entries {
		if ent.IsDir() {
			continue
		}
		name := ent.Name()
		if name == base {
			continue
		}
		ext := strings.ToLower(filepath.Ext(name))
		if !videoExts[ext] {
			continue
		}
		otherStem := strings.ToLower(strings.TrimSuffix(name, filepath.Ext(name)))
		if otherStem != "" {
			survivingVideoStems = append(survivingVideoStems, otherStem)
		}
	}

	var matched []string
	for _, ent := range entries {
		if ent.IsDir() {
			continue
		}
		name := ent.Name()
		if name == base {
			continue
		}
		ext := strings.ToLower(filepath.Ext(name))
		if !sidecarExts[ext] {
			continue
		}
		lowerName := strings.ToLower(name)
		if !stemMatchesSidecar(lowerStem, lowerName) {
			continue
		}
		ownedBySurvivor := false
		for _, otherStem := range survivingVideoStems {
			if len(otherStem) >= len(lowerStem) && stemMatchesSidecar(otherStem, lowerName) {
				ownedBySurvivor = true
				break
			}
		}
		if ownedBySurvivor {
			continue
		}
		matched = append(matched, filepath.Join(dir, name))
	}
	sort.Strings(matched)
	return matched
}

func measureMatchingSidecars(videoPath string, allowedRoots *rootSet, fileLinkFn FileLinkFunc) int64 {
	var total int64
	for _, p := range findMatchingSidecars(videoPath) {
		if !allowedRoots.isStrictlyInside(p) {
			continue
		}
		size, _, _, nlink, _, err := fileLinkFn(p)
		if err != nil || nlink > 1 || size <= 0 {
			continue
		}
		total += size
	}
	return total
}

func removeMatchingSidecars(videoPath string, allowedRoots *rootSet, fileLinkFn FileLinkFunc) int64 {
	var freed int64
	for _, p := range findMatchingSidecars(videoPath) {
		if !allowedRoots.isStrictlyInside(p) {
			continue
		}
		size, _, _, nlink, _, err := fileLinkFn(p)
		if err != nil || nlink > 1 {
			continue
		}
		if err := os.Remove(p); err == nil && size > 0 {
			freed += size
		}
	}
	return freed
}

// pruneEmptyLeafDirs removes empty ancestor directories starting at dir, stopping strictly
// before any configured root directory.
func pruneEmptyLeafDirs(dir string, allowedRoots *rootSet) {
	cur := cleanAbsPath(dir)
	for cur != "" && cur != string(filepath.Separator) {
		if !allowedRoots.isStrictlyInside(cur) {
			return
		}
		entries, err := os.ReadDir(cur)
		if err != nil || len(entries) > 0 {
			return
		}
		if err := os.Remove(cur); err != nil {
			return
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return
		}
		cur = parent
	}
}

// pruneEmptySubdirs removes all empty subdirectories strictly underneath baseDir,
// never removing baseDir itself.
func pruneEmptySubdirs(baseDir string, allowedRoots *rootSet) {
	absBase := cleanAbsPath(baseDir)
	if absBase == "" || !allowedRoots.isStrictlyInside(absBase) {
		return
	}
	var dirs []string
	_ = filepath.WalkDir(absBase, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d == nil || !d.IsDir() {
			return nil
		}
		absPath := cleanAbsPath(path)
		if absPath != absBase && isPathStrictlyInside(absBase, absPath) {
			dirs = append(dirs, absPath)
		}
		return nil
	})
	// Deepest directories first.
	sort.Slice(dirs, func(i, j int) bool {
		if len(dirs[i]) != len(dirs[j]) {
			return len(dirs[i]) > len(dirs[j])
		}
		return dirs[i] > dirs[j]
	})
	for _, d := range dirs {
		if !allowedRoots.isStrictlyInside(d) {
			continue
		}
		entries, err := os.ReadDir(d)
		if err == nil && len(entries) == 0 {
			_ = os.Remove(d)
		}
	}
}

// --- Path containment safety guards ---

type rootSet struct {
	rawRoots  []string
	realRoots []string
	allExact  map[string]bool
}

func buildAllowedRoots(cfg *config.Config) *rootSet {
	mappings := cfg.QBittorrent.PathMappings
	// Strictly derive deletion containment roots from managed application directories.
	// NEVER include cfg.StorageGuard.WatchPaths (monitoring paths must never widen deletion scope).
	candidates := []string{
		cfg.Server.DataDir,
		cfg.Organizer.MoviePath,
		cfg.Organizer.TVPath,
		cfg.Organizer.AnimePath,
		cfg.Organizer.EducationPath,
		cfg.Organizer.UnknownPath,
		mapQBPathForStorage(cfg.Brush.DefaultSavePath, mappings),
		mapQBPathForStorage(cfg.QBittorrent.DownloadPlan.Movie.SavePath, mappings),
		mapQBPathForStorage(cfg.QBittorrent.DownloadPlan.TV.SavePath, mappings),
		mapQBPathForStorage(cfg.QBittorrent.DownloadPlan.Anime.SavePath, mappings),
		mapQBPathForStorage(cfg.QBittorrent.DownloadPlan.Brush.SavePath, mappings),
	}
	for _, lib := range cfg.Media.CustomLibraries {
		if lib.Enabled {
			candidates = append(candidates, lib.Paths...)
		}
	}

	rs := &rootSet{
		allExact: make(map[string]bool),
	}
	rawSeen := make(map[string]bool)
	realSeen := make(map[string]bool)

	for _, c := range candidates {
		abs := cleanAbsPath(c)
		// Never permit filesystem root "/" as an unrestricted deletion root.
		if abs == "" || abs == string(filepath.Separator) {
			continue
		}
		if !rawSeen[abs] {
			rawSeen[abs] = true
			rs.rawRoots = append(rs.rawRoots, abs)
			rs.allExact[abs] = true
		}
		if realPath, err := filepath.EvalSymlinks(abs); err == nil {
			realAbs := cleanAbsPath(realPath)
			if realAbs != "" && realAbs != string(filepath.Separator) && !realSeen[realAbs] {
				realSeen[realAbs] = true
				rs.realRoots = append(rs.realRoots, realAbs)
				rs.allExact[realAbs] = true
			}
		}
	}
	return rs
}

func (rs *rootSet) isStrictlyInside(target string) bool {
	if rs == nil || (len(rs.rawRoots) == 0 && len(rs.realRoots) == 0) {
		return false
	}
	absTarget := cleanAbsPath(target)
	if absTarget == "" || absTarget == string(filepath.Separator) {
		return false
	}
	if rs.allExact[absTarget] {
		return false
	}

	inLexical := isPathInsideAnyRaw(absTarget, rs.rawRoots) || isPathInsideAnyRaw(absTarget, rs.realRoots)
	if !inLexical {
		return false
	}

	// Verify parent directory symlink resolution does not escape managed roots.
	parentDir := filepath.Dir(absTarget)
	if realParent, err := filepath.EvalSymlinks(parentDir); err == nil {
		resolvedTarget := filepath.Join(cleanAbsPath(realParent), filepath.Base(absTarget))
		if rs.allExact[resolvedTarget] {
			return false
		}
		if !isPathInsideAnyRaw(resolvedTarget, rs.realRoots) && !isPathInsideAnyRaw(resolvedTarget, rs.rawRoots) {
			return false
		}
	}
	return true
}

func isPathStrictlyInside(root, target string) bool {
	absRoot := cleanAbsPath(root)
	absTarget := cleanAbsPath(target)
	if absRoot == "" || absTarget == "" || absRoot == string(filepath.Separator) {
		return false
	}
	rel, err := filepath.Rel(absRoot, absTarget)
	if err != nil {
		return false
	}
	if rel == "." || rel == "" || rel == ".." {
		return false
	}
	if strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return false
	}
	return true
}

func isPathInsideAnyRaw(target string, roots []string) bool {
	for _, r := range roots {
		if isPathStrictlyInside(r, target) {
			return true
		}
	}
	return false
}

func pathMatchesMount(path string, dev uint64, devOK bool, mount model.DiskMountStatus) bool {
	if devOK && dev != 0 && mount.DeviceID != 0 {
		return dev == mount.DeviceID
	}
	absPath := cleanAbsPath(path)
	for _, mp := range mount.ManagedPaths {
		if absPath == mp || isPathStrictlyInside(mp, absPath) {
			return true
		}
	}
	return false
}

func cleanAbsPath(p string) string {
	trimmed := strings.TrimSpace(p)
	if trimmed == "" {
		return ""
	}
	abs, err := filepath.Abs(trimmed)
	if err != nil {
		return filepath.Clean(trimmed)
	}
	return filepath.Clean(abs)
}

func isSafeSingleDirName(name string) bool {
	if name == "" || name == "." || name == ".." {
		return false
	}
	if strings.ContainsAny(name, `/\`) {
		return false
	}
	return true
}

// --- Accounting, persistence & math helpers ---

func normalizeTierItem(it model.DiskCleanupItem, defaultTier int, defaultCat string, mountPoint string) model.DiskCleanupItem {
	if it.Tier == 0 {
		it.Tier = defaultTier
	}
	if strings.TrimSpace(it.Category) == "" {
		it.Category = defaultCat
	}
	if strings.TrimSpace(it.MountPoint) == "" {
		it.MountPoint = mountPoint
	}
	return it
}

func recordCleanupItem(report *model.DiskCleanupReport, it model.DiskCleanupItem) {
	report.Items = append(report.Items, it)
	if it.Deleted {
		report.DeletedCount++
	} else if it.Action == "would_delete" {
		report.WouldDeleteCount++
	} else if strings.HasPrefix(it.Action, "skipped_") {
		report.SkippedCount++
	} else if it.Action == "error" {
		report.ErrorCount++
	}
}

func (g *SpaceGuard) recordCompletedReport(report *model.DiskCleanupReport, store CleanupStore) {
	cp := cloneReport(report)

	if store != nil {
		_ = store.SaveDiskCleanupReport(cp)
	}

	g.mu.Lock()
	g.lastReport = cp
	if !report.DryRun && report.TotalFreedBytes > 0 {
		g.totalFreed += report.TotalFreedBytes
	}
	if cp != nil {
		g.memReports = append([]model.DiskCleanupReport{*cp}, g.memReports...)
		if len(g.memReports) > maxInMemoryReports {
			g.memReports = g.memReports[:maxInMemoryReports]
		}
	}
	g.mu.Unlock()
}

func buildReportSummary(report *model.DiskCleanupReport) string {
	if report.DryRun {
		wouldDelete := report.WouldDeleteCount
		if wouldDelete == 0 && len(report.Items) > 0 {
			for _, it := range report.Items {
				if it.Action == "would_delete" {
					wouldDelete++
				}
			}
		}
		return fmt.Sprintf("dry-run: would reclaim %s across %d item(s) (%d skipped)",
			formatBytesHuman(report.TotalFreedBytes), wouldDelete, report.SkippedCount)
	}
	msg := fmt.Sprintf("reclaimed %s (%d deleted, %d skipped, %d errors)",
		formatBytesHuman(report.TotalFreedBytes), report.DeletedCount, report.SkippedCount, report.ErrorCount)
	if report.CircuitTriggered {
		msg += "; circuit breaker OPEN"
	}
	return msg
}

func formatBytesHuman(b int64) string {
	const (
		kib = 1024.0
		mib = kib * 1024.0
		gib = mib * 1024.0
		tib = gib * 1024.0
	)
	fb := float64(b)
	switch {
	case fb >= tib:
		return fmt.Sprintf("%.2f TiB", fb/tib)
	case fb >= gib:
		return fmt.Sprintf("%.2f GiB", fb/gib)
	case fb >= mib:
		return fmt.Sprintf("%.1f MiB", fb/mib)
	case fb >= kib:
		return fmt.Sprintf("%.1f KiB", fb/kib)
	default:
		return fmt.Sprintf("%d B", b)
	}
}

func generateReportID(now time.Time) string {
	var buf [4]byte
	_, _ = rand.Read(buf[:])
	return fmt.Sprintf("sg-%s-%s", now.UTC().Format("20060102-150405"), hex.EncodeToString(buf[:]))
}

func computeUsedPercent(usedBlocks, availBlocks uint64) float64 {
	denom := float64(usedBlocks) + float64(availBlocks)
	if denom <= 0 {
		return 0
	}
	return clampPercent((float64(usedBlocks) / denom) * 100.0)
}

func clampPercent(v float64) float64 {
	if math.IsNaN(v) || v < 0 {
		return 0
	}
	if math.IsInf(v, 1) || v > 100 {
		return 100
	}
	return v
}

// formatDisplayPercent rounds to 1 decimal place for clean display while ensuring a value
// strictly above triggerPct does not visually round down onto or below triggerPct.
func formatDisplayPercent(rawPct, triggerPct float64) float64 {
	r1 := math.Round(rawPct*10) / 10
	if rawPct > triggerPct && r1 <= triggerPct {
		r2 := math.Round(rawPct*100) / 100
		if r2 > triggerPct {
			return r2
		}
		return rawPct
	}
	return r1
}

func mulClampInt64(a, b uint64) int64 {
	if a == 0 || b == 0 {
		return 0
	}
	if a > math.MaxInt64/b {
		return math.MaxInt64
	}
	return int64(a * b)
}

func cloneMountStatuses(in []model.DiskMountStatus) []model.DiskMountStatus {
	if in == nil {
		return []model.DiskMountStatus{}
	}
	out := make([]model.DiskMountStatus, len(in))
	for i, m := range in {
		if m.ManagedPaths != nil {
			paths := make([]string, len(m.ManagedPaths))
			copy(paths, m.ManagedPaths)
			m.ManagedPaths = paths
		}
		out[i] = m
	}
	return out
}

func cloneReport(in *model.DiskCleanupReport) *model.DiskCleanupReport {
	return cloneReportCapped(in, 0)
}

func cloneReportCapped(in *model.DiskCleanupReport, maxItems int) *model.DiskCleanupReport {
	if in == nil {
		return nil
	}
	cp := *in
	cp.MountsBefore = cloneMountStatuses(in.MountsBefore)
	cp.MountsAfter = cloneMountStatuses(in.MountsAfter)
	if in.Items != nil {
		n := len(in.Items)
		if maxItems > 0 && n > maxItems {
			n = maxItems
		}
		items := make([]model.DiskCleanupItem, n)
		copy(items, in.Items[:n])
		cp.Items = items
	}
	return &cp
}

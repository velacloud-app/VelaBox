package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"velabox/internal/ai"
	"velabox/internal/applog"
	"velabox/internal/bangumi"
	"velabox/internal/brush"
	"velabox/internal/config"
	"velabox/internal/douban"
	"velabox/internal/download"
	"velabox/internal/emby"
	"velabox/internal/embyaudit"
	"velabox/internal/fanart"
	"velabox/internal/media"
	"velabox/internal/mteam"
	"velabox/internal/organizer"
	"velabox/internal/qb"
	"velabox/internal/scheduler"
	"velabox/internal/server"
	"velabox/internal/storage"
	"velabox/internal/store"
	"velabox/internal/subscribe"
	"velabox/internal/transcode"
	"velabox/internal/updater"
	"velabox/internal/webdav"
)

var version = "v1.6.3"

type application struct {
	cfgMgr        *config.Manager
	logStore      *applog.Store
	store         *store.Store
	mteamClient   *mteam.Client
	qbClient      *qb.Client
	downloadMgr   *download.Manager
	brushEngine   *brush.Engine
	doubanClient  *douban.Client
	embyClient    *emby.Client
	aiAnalyzer    *ai.Analyzer
	transcodeMgr  *transcode.Manager
	mediaSvc      *media.Service
	webdavHandler *webdav.Handler
	spaceGuard    *storage.SpaceGuard
	hybridLib     *hybridLibraryAdapter
	subSvc        *subscribe.Service
	orgSvc        *organizer.Service
	auditSvc      *embyaudit.Service
	updaterMgr    *updater.Manager
	httpServer    *server.Server

	schedMu sync.Mutex
	sched   *scheduler.Scheduler
	runCtx  context.Context

	fpMu       sync.Mutex
	schedFP    string
	schedFPSet bool
	qbCatFP    string
	qbCatFPSet bool

	reloadMu      sync.Mutex
	reloadRunning bool
	reloadPending bool
	reloadClosed  bool
	reloadWg      sync.WaitGroup

	restartMu        sync.Mutex
	restartCancel    context.CancelFunc
	restartRequested atomic.Bool

	initialUpdateOnce      sync.Once
	initialUpdateDelay     time.Duration
	initialSpaceGuardOnce  sync.Once
	initialSpaceGuardDelay time.Duration
	initialMediaScanOnce   sync.Once

	closeOnce sync.Once
	bgCtx     context.Context
	bgCancel  context.CancelFunc
	bgWG      sync.WaitGroup
}

type syncDirSchedSpec struct {
	ID              string `json:"id"`
	Enabled         bool   `json:"enabled"`
	IntervalMinutes int    `json:"interval_minutes"`
}

type schedulerFingerprintSpec struct {
	QBEnabled         bool               `json:"qb_enabled"`
	QBSyncSec         int                `json:"qb_sync_sec"`
	OrgQBEnabled      bool               `json:"org_qb_enabled"`
	OrgQBSec          int                `json:"org_qb_sec"`
	OrgDirIntervalMin int                `json:"org_dir_interval_min"`
	OrgSyncDirs       []syncDirSchedSpec `json:"org_sync_dirs"`
	MTeamEnabled      bool               `json:"mteam_enabled"`
	BrushEnabled      bool               `json:"brush_enabled"`
	BrushCleanSec     int                `json:"brush_clean_sec"`
	DoubanEnabled     bool               `json:"douban_enabled"`
	DoubanIntervalMin int                `json:"douban_interval_min"`
	SubSearchHours    int                `json:"sub_search_hours"`
	EmbyEnabled       bool               `json:"emby_enabled"`
	EmbySyncHours     int                `json:"emby_sync_hours"`
	AutoRemoveEnabled    bool               `json:"auto_remove_enabled"`
	AutoRemoveSec        int                `json:"auto_remove_sec"`
	AutoUpdateEnabled    bool               `json:"auto_update_enabled"`
	AutoUpdateHours      int                `json:"auto_update_hours"`
	AutoUpdateApply      bool               `json:"auto_update_apply"`
	MediaEnabled         bool               `json:"media_enabled"`
	MediaScanIntervalMin int                `json:"media_scan_interval_min"`
	StorageGuardEnabled  bool               `json:"storage_guard_enabled"`
	StorageGuardIntMin   int                `json:"storage_guard_interval_min"`
}

type qbCategoryFingerprintSpec struct {
	Enabled              bool                      `json:"enabled"`
	AutoManageCategories bool                      `json:"auto_manage_categories"`
	Host                 string                    `json:"host"`
	Username             string                    `json:"username"`
	Password             string                    `json:"password"`
	DownloadPlan         config.DownloadPlanConfig `json:"download_plan"`
}

func computeSchedulerFingerprint(cfg *config.Config) string {
	spec := schedulerFingerprintSpec{
		QBEnabled:         cfg.QBittorrent.Enabled,
		QBSyncSec:         cfg.QBittorrent.SyncIntervalSeconds,
		OrgQBEnabled:      cfg.Organizer.QBCompletedSyncEnabled,
		OrgQBSec:          cfg.Organizer.QBCompletedSyncIntervalSec,
		OrgDirIntervalMin: cfg.Organizer.DirSyncIntervalMinutes,
		MTeamEnabled:      cfg.MTeam.Enabled,
		BrushEnabled:      cfg.Brush.Enabled,
		BrushCleanSec:     cfg.Brush.RemoveCheckIntervalSec,
		DoubanEnabled:     cfg.Douban.Enabled,
		DoubanIntervalMin: cfg.Douban.IntervalMinutes,
		SubSearchHours:    cfg.Subscribe.SearchIntervalHours,
		EmbyEnabled:       cfg.Emby.Enabled,
		EmbySyncHours:     cfg.Emby.SyncIntervalHours,
		AutoRemoveEnabled:    cfg.AutoRemove.Enabled,
		AutoRemoveSec:        cfg.AutoRemove.IntervalSec,
		AutoUpdateEnabled:    cfg.AutoUpdate.Enabled,
		AutoUpdateHours:      cfg.AutoUpdate.CheckIntervalHours,
		AutoUpdateApply:      cfg.AutoUpdate.AutoApply,
		MediaEnabled:         cfg.Media.Enabled,
		MediaScanIntervalMin: cfg.Media.ScanIntervalMinutes,
		StorageGuardEnabled:  cfg.StorageGuard.Enabled,
		StorageGuardIntMin:   cfg.StorageGuard.CheckIntervalMinutes,
	}
	if len(cfg.Organizer.SyncDirs) > 0 {
		spec.OrgSyncDirs = make([]syncDirSchedSpec, len(cfg.Organizer.SyncDirs))
		for i, sd := range cfg.Organizer.SyncDirs {
			spec.OrgSyncDirs[i] = syncDirSchedSpec{
				ID:              strings.TrimSpace(sd.ID),
				Enabled:         sd.Enabled,
				IntervalMinutes: sd.IntervalMinutes,
			}
		}
	}
	b, _ := json.Marshal(spec)
	return string(b)
}

func computeQBCatFingerprint(cfg *config.Config) string {
	spec := qbCategoryFingerprintSpec{
		Enabled:              cfg.QBittorrent.Enabled,
		AutoManageCategories: cfg.QBittorrent.AutoManageCategories,
		Host:                 cfg.QBittorrent.Host,
		Username:             cfg.QBittorrent.Username,
		Password:             cfg.QBittorrent.Password,
		DownloadPlan:         cfg.QBittorrent.DownloadPlan,
	}
	b, _ := json.Marshal(spec)
	return string(b)
}

func buildApplication(cfgPath string) (*application, error) {
	cfgMgr, err := config.NewManager(cfgPath)
	if err != nil {
		return nil, err
	}
	cfg := cfgMgr.Get()
	if cfg.Server.TZ != "" {
		_ = os.Setenv("TZ", cfg.Server.TZ)
	}

	logDir := filepath.Join(cfg.Server.DataDir, "logs")
	logStore, logErr := applog.NewStore(logDir, applog.Options{
		MaxTotalBytes: applog.DefaultMaxTotalBytes,
		SegmentBytes:  applog.DefaultSegmentBytes,
		MemCapacity:   applog.DefaultMemCapacity,
		Echo:          os.Stdout,
	})
	if logErr != nil {
		log.Printf("[Boot] warn: failed to initialize persistent log store (%s): %v", logDir, logErr)
	} else {
		applog.SetDefault(logStore)
		log.SetOutput(applog.StdLogWriter(logStore, os.Stdout))
		slog.SetDefault(slog.New(applog.NewSlogHandler(logStore, slog.NewTextHandler(os.Stdout, nil))))
	}

	dbPath := filepath.Join(cfg.Server.DataDir, "velabox.db")
	st, err := store.Open(dbPath)
	if err != nil {
		if logStore != nil {
			if applog.Default() == logStore {
				applog.SetDefault(nil)
			}
			_ = logStore.Close()
		}
		return nil, err
	}

	mteamClient := mteam.NewClient(cfgMgr)
	qbClient := qb.NewClient(cfgMgr)
	downloadMgr := download.NewManager(cfgMgr, st, qbClient)
	brushEngine := brush.NewEngine(cfgMgr, st, mteamClient, &brushQBAdapter{
		client:      qbClient,
		cfgMgr:      cfgMgr,
		downloadMgr: downloadMgr,
		onMutate:    downloadMgr.InvalidateTorrentCache,
	})
	doubanClient := douban.NewClient(cfgMgr)
	bangumiClient := bangumi.NewClient(cfgMgr, st)
	fanartClient := fanart.NewClient(cfgMgr, st)
	embyClient := emby.NewClient(cfgMgr)
	aiAnalyzer := ai.NewAnalyzer(cfgMgr, st)

	transcodeMgr := transcode.NewManager(cfgMgr)
	mediaSvc := media.NewService(cfgMgr, st, aiAnalyzer.TMDB(), transcodeMgr)
	mediaSvc.SetDoubanClient(doubanClient)
	mediaSvc.SetBangumiClient(bangumiClient)
	mediaSvc.SetFanartClient(fanartClient)
	if _, syncErr := mediaSvc.SyncConfiguredLibraries(); syncErr != nil {
		log.Printf("[Boot] sync configured media libraries warning: %v", syncErr)
	}
	webdavHandler := webdav.NewHandler(
		"/webdav",
		func() (bool, string, string, bool, string, []webdav.Root) {
			c := cfgMgr.ReadOnly()
			return c.Media.Enabled && c.Media.WebDAVEnabled,
				c.Media.WebDAVUsername,
				c.Media.WebDAVPassword,
				c.Media.WebDAVAllowAnonymous,
				c.Server.APIKey,
				mediaSvc.WebDAVRoots()
		},
		webdav.WithAuthConfigProvider(func() (bool, string, string, bool, string) {
			c := cfgMgr.ReadOnly()
			return c.Media.Enabled && c.Media.WebDAVEnabled,
				c.Media.WebDAVUsername,
				c.Media.WebDAVPassword,
				c.Media.WebDAVAllowAnonymous,
				c.Server.APIKey
		}),
		webdav.WithAllowedSymlinkRoots(func() ([]string, []string) {
			return collectWebDAVSymlinkRoots(cfgMgr.ReadOnly())
		}),
		webdav.WithStreamHook(webdav.ActiveStreamHook{
			OnStreamStart: mediaSvc.AcquireStream,
			OnStreamEnd:   mediaSvc.ReleaseStream,
		}),
	)
	spaceGuard := storage.NewSpaceGuard(cfgMgr, st, brushEngine, mediaSvc)
	downloadMgr.SetSpaceGuard(spaceGuard)
	brushEngine.SetSpaceGuard(spaceGuard)
	hybridLib := &hybridLibraryAdapter{
		cfgMgr: cfgMgr,
		st:     st,
		emby:   embyClient,
		media:  mediaSvc,
	}

	subSvc := subscribe.NewService(
		cfgMgr,
		st,
		doubanClient,
		hybridLib,
		&subscribeMTeamAdapter{client: mteamClient},
		&subscribeDownloaderAdapter{mgr: downloadMgr},
	)
	subSvc.SetTorrentVerifier(aiAnalyzer)

	orgSvc := organizer.NewService(
		cfgMgr,
		st,
		aiAnalyzer,
		hybridLib,
		&organizerQBAdapter{qbClient: qbClient, cfgMgr: cfgMgr},
	)
	orgSvc.SetMediaIndexer(mediaSvc)
	orgSvc.SetSpaceGuard(&organizerSpaceGuardAdapter{sg: spaceGuard, cfgMgr: cfgMgr})

	auditSvc := embyaudit.NewService(
		cfgMgr,
		st,
		hybridLib,
		&subscribeMTeamAdapter{client: mteamClient},
		subSvc,
		&auditDownloaderAdapter{mgr: downloadMgr},
		aiAnalyzer,
	)
	auditSvc.SetMediaIndexer(mediaSvc)

	bgCtx, bgCancel := context.WithCancel(context.Background())

	app := &application{
		cfgMgr:                 cfgMgr,
		logStore:               logStore,
		store:                  st,
		mteamClient:            mteamClient,
		qbClient:               qbClient,
		downloadMgr:            downloadMgr,
		brushEngine:            brushEngine,
		doubanClient:           doubanClient,
		embyClient:             embyClient,
		aiAnalyzer:             aiAnalyzer,
		transcodeMgr:           transcodeMgr,
		mediaSvc:               mediaSvc,
		webdavHandler:          webdavHandler,
		spaceGuard:             spaceGuard,
		hybridLib:              hybridLib,
		subSvc:                 subSvc,
		orgSvc:                 orgSvc,
		auditSvc:               auditSvc,
		initialUpdateDelay:     15 * time.Second,
		initialSpaceGuardDelay: 90 * time.Second,
		bgCtx:                  bgCtx,
		bgCancel:               bgCancel,
	}

	app.updaterMgr = updater.NewManager(
		version,
		updater.WithConfigProvider(func() updater.Settings {
			au := cfgMgr.ReadOnly().AutoUpdate
			return updater.Settings{
				Enabled:            au.Enabled,
				CheckIntervalHours: au.CheckIntervalHours,
				AutoApply:          au.AutoApply,
				Channel:            au.Channel,
				FeedURL:            au.FeedURL,
				SkippedVersion:     au.SkippedVersion,
			}
		}),
		updater.WithRestartHook(func() {
			app.requestGracefulRestart()
		}),
	)

	app.httpServer = server.New(cfgMgr, server.Dependencies{
		MTeam:             &serverMTeamAdapter{client: mteamClient, cfgMgr: cfgMgr},
		Brush:             &serverBrushAdapter{engine: brushEngine, st: st},
		Download:          &serverDownloadAdapter{mgr: downloadMgr, qbClient: qbClient, st: st},
		Subscribe: &serverSubscribeAdapter{
			svc:     subSvc,
			douban:  doubanClient,
			st:      st,
			emby:    hybridLib,
			ai:      aiAnalyzer,
			cfgMgr:  cfgMgr,
			posters: newPosterCache(cfgMgr),
		},
		Emby:              &serverEmbyAdapter{client: hybridLib, st: st},
		EmbyAudit:         auditSvc,
		Organizer:         &serverOrganizerAdapter{svc: orgSvc, st: st, downloadMgr: downloadMgr, cfgMgr: cfgMgr},
		Updater:           app.updaterMgr,
		Media:             &serverMediaAdapter{svc: mediaSvc, st: st},
		WebDAV:            webdavHandler,
		StorageGuard:      spaceGuard,
		Logs:              logStore,
		TMDBTester:        aiAnalyzer.TMDB(),
		FanartTester:      fanartClient,
		Version:           version,
		DashboardCacheTTL: 5 * time.Second,
		OnConfigUpdate: func(updated config.Config) {
			if app.downloadMgr != nil {
				app.downloadMgr.InvalidateTorrentCache()
			}
			if app.updaterMgr != nil {
				app.updaterMgr.SyncFromConfig()
			}
			if app.mediaSvc != nil {
				if _, syncErr := app.mediaSvc.SyncConfiguredLibraries(); syncErr != nil {
					log.Printf("[App] sync configured media libraries warning: %v", syncErr)
				}
				app.mediaSvc.RefreshCapabilities()
			}
			if tz := strings.TrimSpace(updated.Server.TZ); tz != "" && os.Getenv("TZ") != tz {
				_ = os.Setenv("TZ", tz)
			}
			nextSchedFP := computeSchedulerFingerprint(&updated)
			nextQBCatFP := computeQBCatFingerprint(&updated)

			app.fpMu.Lock()
			needSchedReload := !app.schedFPSet || app.schedFP != nextSchedFP
			needQBCatSync := updated.QBittorrent.Enabled && updated.QBittorrent.AutoManageCategories && (!app.qbCatFPSet || app.qbCatFP != nextQBCatFP)
			if !needSchedReload && needQBCatSync {
				app.qbCatFP = nextQBCatFP
				app.qbCatFPSet = true
			}
			app.fpMu.Unlock()

			if needSchedReload {
				log.Printf("[App] scheduler-relevant config updated, scheduling background scheduler reload")
				app.reloadSchedulerAsync()
			} else if needQBCatSync {
				log.Printf("[App] qB category config updated, scheduling background category sync")
				app.triggerQBCategorySync(nil)
			} else {
				log.Printf("[App] config updated (no scheduler or qB category changes)")
			}
		},
	})

	mediaSvc.SetEmbyWatchSource(embyClient)
	mediaSvc.SetOnScanComplete(app.httpServer.InvalidateDashboardCache)
	mediaSvc.SetOnMediaDeleted(func() {
		curCfg := cfgMgr.ReadOnly()
		if !curCfg.Emby.Enabled || strings.TrimSpace(curCfg.Emby.APIKey) == "" || embyClient == nil {
			return
		}
		app.reloadMu.Lock()
		if app.reloadClosed {
			app.reloadMu.Unlock()
			return
		}
		app.bgWG.Add(1)
		app.reloadMu.Unlock()

		go func() {
			defer app.bgWG.Done()
			refreshCtx, cancel := context.WithTimeout(app.bgCtx, 20*time.Second)
			defer cancel()
			if err := embyClient.RefreshLibrary(refreshCtx); err != nil {
				log.Printf("[Media] async external Emby refresh after delete warning: %v", err)
			}
		}()
	})
	mediaSvc.Start(app.bgCtx)

	return app, nil
}

func (a *application) triggerQBCategorySync(parentCtx context.Context) {
	if parentCtx != nil && parentCtx.Err() != nil {
		return
	}
	a.reloadMu.Lock()
	if a.reloadClosed {
		a.reloadMu.Unlock()
		return
	}
	a.bgWG.Add(1)
	a.reloadMu.Unlock()

	go func() {
		defer a.bgWG.Done()
		if parentCtx == nil {
			a.schedMu.Lock()
			parentCtx = a.runCtx
			a.schedMu.Unlock()
		}
		if parentCtx == nil || parentCtx.Err() != nil {
			return
		}
		syncCtx, cancel := context.WithTimeout(a.bgCtx, 20*time.Second)
		stopWatch := context.AfterFunc(parentCtx, cancel)
		defer func() {
			stopWatch()
			cancel()
		}()
		if n, err := a.downloadMgr.SyncCategories(syncCtx); err != nil {
			log.Printf("[Boot] qB category sync skipped/failed: %v", err)
		} else if n > 0 {
			log.Printf("[Boot] synced %d qBittorrent categories from download plan", n)
		}
	}()
}

func (a *application) setRestartCancel(cancel context.CancelFunc) {
	a.restartMu.Lock()
	a.restartCancel = cancel
	a.restartMu.Unlock()
}

func (a *application) requestGracefulRestart() {
	a.restartRequested.Store(true)
	a.restartMu.Lock()
	cancel := a.restartCancel
	a.restartMu.Unlock()
	if cancel != nil {
		log.Printf("[Updater] update applied, initiating graceful shutdown for process restart")
		cancel()
	}
}

func (a *application) resolveRestartExecPath() string {
	if a.updaterMgr != nil {
		if p := strings.TrimSpace(a.updaterMgr.ExecutablePath()); p != "" {
			return p
		}
	}
	if exe, err := os.Executable(); err == nil {
		exe = strings.TrimSpace(exe)
		if exe != "" && !strings.HasSuffix(exe, " (deleted)") {
			if resolved, rErr := filepath.EvalSymlinks(exe); rErr == nil && resolved != "" && !strings.HasSuffix(resolved, " (deleted)") {
				return resolved
			}
			return exe
		}
	}
	return ""
}

func (a *application) runScheduledUpdateCheck(ctx context.Context) error {
	if a.updaterMgr == nil {
		return nil
	}
	checkCtx, checkCancel := context.WithTimeout(ctx, 30*time.Second)
	defer checkCancel()

	snap, err := a.updaterMgr.Check(checkCtx)
	if err != nil {
		return err
	}
	if snap.UpdateAvailable && snap.Latest != nil {
		log.Printf("[Updater] new VelaBox release available: %s -> %s", snap.CurrentVersion, snap.Latest.Version)
		if a.cfgMgr.ReadOnly().AutoUpdate.AutoApply && snap.CanSelfUpdate {
			log.Printf("[Updater] auto_apply enabled; downloading and applying %s", snap.Latest.Version)
			parent := a.bgCtx
			if parent == nil {
				parent = ctx
			}
			applyCtx, applyCancel := context.WithTimeout(parent, 10*time.Minute)
			stopWatch := context.AfterFunc(ctx, applyCancel)
			defer func() {
				stopWatch()
				applyCancel()
			}()
			if _, applyErr := a.updaterMgr.ApplyUpdate(applyCtx, true); applyErr != nil {
				return fmt.Errorf("auto-apply %s: %w", snap.Latest.Version, applyErr)
			}
		}
	}
	return nil
}

func (a *application) scheduleDeferredInitialUpdateCheck(runCtx context.Context) {
	a.initialUpdateOnce.Do(func() {
		if a.updaterMgr == nil {
			return
		}
		delay := a.initialUpdateDelay
		if delay <= 0 {
			delay = 15 * time.Second
		}
		a.reloadMu.Lock()
		if a.reloadClosed {
			a.reloadMu.Unlock()
			return
		}
		a.bgWG.Add(1)
		a.reloadMu.Unlock()

		go func() {
			defer a.bgWG.Done()
			timer := time.NewTimer(delay)
			defer timer.Stop()
			select {
			case <-a.bgCtx.Done():
				return
			case <-runCtx.Done():
				return
			case <-timer.C:
			}
			if !a.cfgMgr.ReadOnly().AutoUpdate.Enabled {
				return
			}
			taskCtx, cancel := context.WithCancel(a.bgCtx)
			stopWatch := context.AfterFunc(runCtx, cancel)
			defer func() {
				stopWatch()
				cancel()
			}()
			if err := a.runScheduledUpdateCheck(taskCtx); err != nil {
				log.Printf("[Updater] deferred startup update check failed: %v", err)
			}
		}()
	})
}

func (a *application) scheduleDeferredInitialSpaceGuardCheck(runCtx context.Context) {
	a.initialSpaceGuardOnce.Do(func() {
		if a.spaceGuard == nil {
			return
		}
		delay := a.initialSpaceGuardDelay
		if delay <= 0 {
			delay = 90 * time.Second
		}
		a.reloadMu.Lock()
		if a.reloadClosed {
			a.reloadMu.Unlock()
			return
		}
		a.bgWG.Add(1)
		a.reloadMu.Unlock()

		go func() {
			defer a.bgWG.Done()
			timer := time.NewTimer(delay)
			defer timer.Stop()
			select {
			case <-a.bgCtx.Done():
				return
			case <-runCtx.Done():
				return
			case <-timer.C:
			}
			if !a.cfgMgr.ReadOnly().StorageGuard.Enabled {
				return
			}
			taskCtx, cancel := context.WithCancel(a.bgCtx)
			stopWatch := context.AfterFunc(runCtx, cancel)
			defer func() {
				stopWatch()
				cancel()
			}()
			if _, err := a.spaceGuard.RunCheck(taskCtx, "boot", false); err != nil && !errors.Is(err, storage.ErrAlreadyRunning) {
				log.Printf("[StorageGuard] deferred startup check failed: %v", err)
			}
		}()
	})
}

func (a *application) scheduleInitialMediaScan(runCtx context.Context) {
	a.initialMediaScanOnce.Do(func() {
		if a.mediaSvc == nil {
			return
		}
		cfg := a.cfgMgr.ReadOnly()
		if !cfg.Media.Enabled || cfg.Media.ScanIntervalMinutes <= 0 {
			return
		}
		a.reloadMu.Lock()
		if a.reloadClosed {
			a.reloadMu.Unlock()
			return
		}
		a.bgWG.Add(1)
		a.reloadMu.Unlock()

		go func() {
			defer a.bgWG.Done()
			if a.bgCtx.Err() != nil || (runCtx != nil && runCtx.Err() != nil) {
				return
			}
			taskCtx, cancel := context.WithCancel(a.bgCtx)
			var stopWatch func() bool
			if runCtx != nil {
				stopWatch = context.AfterFunc(runCtx, cancel)
			}
			defer func() {
				if stopWatch != nil {
					stopWatch()
				}
				cancel()
			}()
			if _, err := a.mediaSvc.ScanAll(taskCtx, false); err != nil && !errors.Is(err, media.ErrScanAlreadyRunning) && !errors.Is(err, context.Canceled) {
				log.Printf("[Media] initial startup library scan failed: %v", err)
			}
		}()
	})
}

func (a *application) startScheduler(ctx context.Context) {
	a.schedMu.Lock()
	a.runCtx = ctx
	a.schedMu.Unlock()
	a.reloadScheduler()
	a.scheduleDeferredInitialUpdateCheck(ctx)
	a.scheduleInitialMediaScan(ctx)
}

// reloadSchedulerAsync triggers a non-blocking, serialized, coalesced scheduler reload.
// Concurrent calls while a reload is in progress coalesce into a single follow-up reload.
func (a *application) reloadSchedulerAsync() {
	a.reloadMu.Lock()
	if a.reloadClosed {
		a.reloadMu.Unlock()
		return
	}
	if a.reloadRunning {
		a.reloadPending = true
		a.reloadMu.Unlock()
		return
	}
	a.reloadRunning = true
	a.reloadWg.Add(1)
	a.reloadMu.Unlock()

	go func() {
		defer a.reloadWg.Done()
		for {
			a.reloadScheduler()

			a.reloadMu.Lock()
			if !a.reloadPending || a.reloadClosed {
				a.reloadRunning = false
				a.reloadPending = false
				a.reloadMu.Unlock()
				return
			}
			a.reloadPending = false
			a.reloadMu.Unlock()
		}
	}()
}

func (a *application) reloadScheduler() {
	a.schedMu.Lock()
	defer a.schedMu.Unlock()

	if a.sched != nil {
		a.sched.Stop()
		a.sched = nil
	}

	a.reloadMu.Lock()
	closed := a.reloadClosed
	a.reloadMu.Unlock()
	if closed {
		return
	}

	runCtx := a.runCtx
	if runCtx == nil || runCtx.Err() != nil {
		return
	}

	cfg := a.cfgMgr.ReadOnly()
	nextSchedFP := computeSchedulerFingerprint(cfg)
	nextQBCatFP := computeQBCatFingerprint(cfg)
	a.fpMu.Lock()
	needQBCatSync := cfg.QBittorrent.Enabled && cfg.QBittorrent.AutoManageCategories && (!a.qbCatFPSet || a.qbCatFP != nextQBCatFP)
	a.schedFP = nextSchedFP
	a.schedFPSet = true
	a.qbCatFP = nextQBCatFP
	a.qbCatFPSet = true
	a.fpMu.Unlock()

	sched := scheduler.New()

	// 1. qBittorrent state sync & category plan initialization
	if cfg.QBittorrent.Enabled {
		if needQBCatSync {
			a.triggerQBCategorySync(runCtx)
		}
		sched.Register("qb-sync", time.Duration(cfg.QBittorrent.SyncIntervalSeconds)*time.Second, false, func(ctx context.Context) error {
			_, err := a.downloadMgr.SyncTorrents(ctx)
			return err
		})
	}

	// 2. qBittorrent completed downloads -> AI analyze -> Emby organize
	if cfg.QBittorrent.Enabled && cfg.Organizer.QBCompletedSyncEnabled {
		sched.Register("qb-to-emby-organize", time.Duration(cfg.Organizer.QBCompletedSyncIntervalSec)*time.Second, false, func(ctx context.Context) error {
			if err := a.downloadMgr.EnsureSyncedRecently(ctx, 15*time.Second); err != nil {
				return err
			}
			_, err := a.orgSvc.SyncCompletedDownloads(ctx, a.cfgMgr.ReadOnly().Organizer.DryRun)
			return err
		})
	}

	// 3. M-Team Brush tasks & clean / free-deadline throttling
	if cfg.MTeam.Enabled && cfg.Brush.Enabled {
		sched.Register("mteam-brush-run", 1*time.Minute, false, func(ctx context.Context) error {
			if a.spaceGuard != nil {
				checkPath := resolveBrushCircuitCheckPath(a.cfgMgr.ReadOnly())
				if checkPath != "" && a.spaceGuard.IsMountCircuitOpen(checkPath) {
					log.Printf("[Brush] skipping brush run: storage space guard circuit breaker is open for %q", checkPath)
					return nil
				}
			}
			_, err := a.brushEngine.RunAllActive(ctx)
			return err
		})
		sched.Register("mteam-brush-clean", time.Duration(cfg.Brush.RemoveCheckIntervalSec)*time.Second, false, func(ctx context.Context) error {
			_, err := a.brushEngine.CheckAndCleanTorrents(ctx)
			return err
		})
	}

	// 4. Douban user wish/do/collect sync
	if cfg.Douban.Enabled && cfg.Douban.IntervalMinutes > 0 {
		sched.Register("douban-sync", time.Duration(cfg.Douban.IntervalMinutes)*time.Minute, false, func(ctx context.Context) error {
			_, err := a.subSvc.SyncDouban(ctx)
			return err
		})
	}

	// 5. Subscription periodic M-Team search
	if cfg.MTeam.Enabled && cfg.Subscribe.SearchIntervalHours > 0 {
		sched.Register("subscribe-search", time.Duration(cfg.Subscribe.SearchIntervalHours)*time.Hour, false, func(ctx context.Context) error {
			_, err := a.subSvc.SearchAllActive(ctx)
			return err
		})
	}

	// 6. Emby library metadata & folder structure sync (mirrors built-in VelaCinema catalog when running Emby-free)
	if cfg.Emby.Enabled || cfg.Media.Enabled {
		syncHours := cfg.Emby.SyncIntervalHours
		if syncHours <= 0 && cfg.Media.Enabled {
			syncHours = 6
		}
		if syncHours > 0 {
			sched.Register("emby-library-sync", time.Duration(syncHours)*time.Hour, false, func(ctx context.Context) error {
				_, err := a.hybridLib.SyncLibrary(ctx, a.store)
				curCfg := a.cfgMgr.ReadOnly()
				if curCfg.Emby.Enabled && strings.TrimSpace(curCfg.Emby.APIKey) != "" && curCfg.Media.Enabled && a.mediaSvc != nil {
					if _, wErr := a.mediaSvc.SyncEmbyWatchHistory(ctx, "", "default"); wErr != nil {
						log.Printf("[Scheduler] emby watch-history sync warning: %v", wErr)
					}
				}
				return err
			})
		}
	}

	// 7. Scheduled directory sync to Emby (per enabled SyncDir with individual interval fallback)
	for i, sd := range cfg.Organizer.SyncDirs {
		if !sd.Enabled {
			continue
		}
		intervalMin := sd.IntervalMinutes
		if intervalMin <= 0 {
			intervalMin = cfg.Organizer.DirSyncIntervalMinutes
		}
		if intervalMin <= 0 {
			continue
		}
		dirID := strings.TrimSpace(sd.ID)
		jobName := fmt.Sprintf("scheduled-dir-sync:%s", dirID)
		if dirID == "" {
			jobName = fmt.Sprintf("scheduled-dir-sync:#%d", i+1)
		}
		sched.Register(jobName, time.Duration(intervalMin)*time.Minute, false, func(ctx context.Context) error {
			_, err := a.orgSvc.SyncDirectories(ctx, dirID, a.cfgMgr.ReadOnly().Organizer.DryRun)
			return err
		})
	}

	// 8. Auto-remove qBittorrent torrents
	if cfg.QBittorrent.Enabled && cfg.AutoRemove.Enabled && cfg.AutoRemove.IntervalSec > 0 {
		sched.Register("qb-auto-remove", time.Duration(cfg.AutoRemove.IntervalSec)*time.Second, false, func(ctx context.Context) error {
			_, err := a.downloadMgr.RunAutoRemove(ctx)
			return err
		})
	}

	// 9. Periodic SQLite maintenance (purge expired cache & aged history, PRAGMA optimize)
	if a.store != nil {
		sched.Register("sqlite-maintenance", 6*time.Hour, false, func(ctx context.Context) error {
			res, err := a.store.RunMaintenance(ctx)
			if err != nil {
				return err
			}
			if res.ExpiredCacheDeleted > 0 || res.OldRemovedDownloadsDeleted > 0 || res.OldRemovedBrushDeleted > 0 || res.OldNonSuccessOrgDeleted > 0 {
				log.Printf("[Maintenance] purged cache=%d downloads=%d brush=%d organize=%d",
					res.ExpiredCacheDeleted, res.OldRemovedDownloadsDeleted, res.OldRemovedBrushDeleted, res.OldNonSuccessOrgDeleted)
			}
			return nil
		})
	}

	// 10. Periodic auto-update check (optional auto-apply only when explicitly enabled)
	if cfg.AutoUpdate.Enabled && cfg.AutoUpdate.CheckIntervalHours > 0 && a.updaterMgr != nil {
		sched.Register("auto-update-check", time.Duration(cfg.AutoUpdate.CheckIntervalHours)*time.Hour, false, func(ctx context.Context) error {
			return a.runScheduledUpdateCheck(ctx)
		})
	}

	// 11. Built-in VelaCinema periodic library scan (runAtBoot=false so config reloads never wake NAS disks with a surprise full scan)
	if cfg.Media.Enabled && cfg.Media.ScanIntervalMinutes > 0 && a.mediaSvc != nil {
		sched.Register("media-library-scan", time.Duration(cfg.Media.ScanIntervalMinutes)*time.Minute, false, func(ctx context.Context) error {
			_, err := a.mediaSvc.ScanAll(ctx, false)
			if errors.Is(err, media.ErrScanAlreadyRunning) {
				return nil
			}
			return err
		})
	}

	// 12. Disk Space Guard periodic check (>96% auto-cleanup; runAtBoot=false so config reloads never trigger surprise cleanups)
	if cfg.StorageGuard.Enabled && cfg.StorageGuard.CheckIntervalMinutes > 0 && a.spaceGuard != nil {
		sched.Register("storage-space-guard", time.Duration(cfg.StorageGuard.CheckIntervalMinutes)*time.Minute, false, func(ctx context.Context) error {
			_, err := a.spaceGuard.RunCheck(ctx, "auto", false)
			if errors.Is(err, storage.ErrAlreadyRunning) {
				return nil
			}
			return err
		})
	}

	sched.Start(runCtx)
	a.sched = sched
	log.Printf("[Scheduler] started %d periodic jobs", len(sched.Jobs()))
}

func (a *application) close() {
	a.closeOnce.Do(func() {
		a.reloadMu.Lock()
		a.reloadClosed = true
		a.reloadPending = false
		a.reloadMu.Unlock()

		if a.updaterMgr != nil {
			a.updaterMgr.Shutdown()
		}

		a.reloadWg.Wait()

		a.schedMu.Lock()
		if a.sched != nil {
			a.sched.Stop()
			a.sched = nil
		}
		a.schedMu.Unlock()

		if a.bgCancel != nil {
			a.bgCancel()
		}

		a.bgWG.Wait()

		if a.mediaSvc != nil {
			_ = a.mediaSvc.Close()
		}

		if a.store != nil {
			_ = a.store.Close()
		}

		if a.logStore != nil {
			if applog.Default() == a.logStore {
				applog.SetDefault(nil)
			}
			_ = a.logStore.Close()
		}
	})
}

func run(cfgPath string) (restart bool, exePath string, err error) {
	app, err := buildApplication(cfgPath)
	if err != nil {
		return false, "", fmt.Errorf("failed to initialize application: %w", err)
	}
	defer app.close()

	sigCtx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	ctx, cancelRun := context.WithCancel(sigCtx)
	defer cancelRun()
	app.setRestartCancel(cancelRun)

	app.startScheduler(ctx)
	app.scheduleDeferredInitialSpaceGuardCheck(ctx)

	cfg := app.cfgMgr.Get()
	log.Printf("[Boot] VelaBox (%s) starting on %s:%d (config=%s, data=%s)",
		version, cfg.Server.Host, cfg.Server.Port, app.cfgMgr.Path(), cfg.Server.DataDir)

	if err := app.httpServer.Start(ctx); err != nil {
		return false, "", fmt.Errorf("http server exited with error: %w", err)
	}

	restart = app.restartRequested.Load()
	exePath = app.resolveRestartExecPath()
	app.close()
	log.Printf("[Boot] shutdown complete")
	return restart, exePath, nil
}

func main() {
	cfgFlag := flag.String("config", "", "path to YAML configuration file (defaults to $VELABOX_CONFIG or ./config/velabox.yaml)")
	versionFlag := flag.Bool("version", false, "print VelaBox version and exit")
	flag.Parse()

	if *versionFlag {
		fmt.Println(version)
		os.Exit(0)
	}

	restart, exePath, err := run(*cfgFlag)
	if err != nil {
		log.Fatalf("[Boot] %v", err)
	}
	if restart && !updater.DetectRunningInDocker() {
		if exePath == "" {
			log.Printf("[Updater] restart requested but executable path is unavailable; exiting with code 1 for supervisor recovery")
			os.Exit(1)
		}
		log.Printf("[Updater] re-executing updated binary in-place: %s", exePath)
		if execErr := reexecSelf(exePath, os.Args, os.Environ()); execErr != nil {
			log.Printf("[Updater] in-place re-exec %q failed: %v; exiting with code 1 for supervisor recovery", exePath, execErr)
			os.Exit(1)
		}
	}
}

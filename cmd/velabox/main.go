package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"velabox/internal/ai"
	"velabox/internal/brush"
	"velabox/internal/config"
	"velabox/internal/douban"
	"velabox/internal/download"
	"velabox/internal/emby"
	"velabox/internal/embyaudit"
	"velabox/internal/mteam"
	"velabox/internal/organizer"
	"velabox/internal/qb"
	"velabox/internal/scheduler"
	"velabox/internal/server"
	"velabox/internal/store"
	"velabox/internal/subscribe"
)

var version = "v1.1.2"

type application struct {
	cfgMgr       *config.Manager
	store        *store.Store
	mteamClient  *mteam.Client
	qbClient     *qb.Client
	downloadMgr  *download.Manager
	brushEngine  *brush.Engine
	doubanClient *douban.Client
	embyClient   *emby.Client
	aiAnalyzer   *ai.Analyzer
	subSvc       *subscribe.Service
	orgSvc       *organizer.Service
	auditSvc     *embyaudit.Service
	httpServer   *server.Server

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

	bgCtx    context.Context
	bgCancel context.CancelFunc
	bgWG     sync.WaitGroup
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
	AutoRemoveEnabled bool               `json:"auto_remove_enabled"`
	AutoRemoveSec     int                `json:"auto_remove_sec"`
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
		AutoRemoveEnabled: cfg.AutoRemove.Enabled,
		AutoRemoveSec:     cfg.AutoRemove.IntervalSec,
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

	dbPath := filepath.Join(cfg.Server.DataDir, "velabox.db")
	st, err := store.Open(dbPath)
	if err != nil {
		return nil, err
	}

	mteamClient := mteam.NewClient(cfgMgr)
	qbClient := qb.NewClient(cfgMgr)
	downloadMgr := download.NewManager(cfgMgr, st, qbClient)
	brushEngine := brush.NewEngine(cfgMgr, st, mteamClient, &brushQBAdapter{
		client:   qbClient,
		onMutate: downloadMgr.InvalidateTorrentCache,
	})
	doubanClient := douban.NewClient(cfgMgr)
	embyClient := emby.NewClient(cfgMgr)
	aiAnalyzer := ai.NewAnalyzer(cfgMgr, st)

	subSvc := subscribe.NewService(
		cfgMgr,
		st,
		doubanClient,
		embyClient,
		&subscribeMTeamAdapter{client: mteamClient},
		&subscribeDownloaderAdapter{mgr: downloadMgr},
	)
	subSvc.SetTorrentVerifier(aiAnalyzer)

	orgSvc := organizer.NewService(
		cfgMgr,
		st,
		aiAnalyzer,
		embyClient,
		&organizerQBAdapter{qbClient: qbClient, cfgMgr: cfgMgr},
	)

	auditSvc := embyaudit.NewService(
		cfgMgr,
		st,
		embyClient,
		&subscribeMTeamAdapter{client: mteamClient},
		subSvc,
		&auditDownloaderAdapter{mgr: downloadMgr},
		aiAnalyzer,
	)

	bgCtx, bgCancel := context.WithCancel(context.Background())

	app := &application{
		cfgMgr:       cfgMgr,
		store:        st,
		mteamClient:  mteamClient,
		qbClient:     qbClient,
		downloadMgr:  downloadMgr,
		brushEngine:  brushEngine,
		doubanClient: doubanClient,
		embyClient:   embyClient,
		aiAnalyzer:   aiAnalyzer,
		subSvc:       subSvc,
		orgSvc:       orgSvc,
		auditSvc:     auditSvc,
		bgCtx:        bgCtx,
		bgCancel:     bgCancel,
	}

	app.httpServer = server.New(cfgMgr, server.Dependencies{
		MTeam:             &serverMTeamAdapter{client: mteamClient},
		Brush:             &serverBrushAdapter{engine: brushEngine, st: st},
		Download:          &serverDownloadAdapter{mgr: downloadMgr, qbClient: qbClient, st: st},
		Subscribe: &serverSubscribeAdapter{
			svc:     subSvc,
			douban:  doubanClient,
			st:      st,
			emby:    embyClient,
			ai:      aiAnalyzer,
			cfgMgr:  cfgMgr,
			posters: newPosterCache(cfgMgr),
		},
		Emby:              &serverEmbyAdapter{client: embyClient, st: st},
		EmbyAudit:         auditSvc,
		Organizer:         &serverOrganizerAdapter{svc: orgSvc, st: st, downloadMgr: downloadMgr, cfgMgr: cfgMgr},
		Version:           version,
		DashboardCacheTTL: 3 * time.Second,
		OnConfigUpdate: func(updated config.Config) {
			if app.downloadMgr != nil {
				app.downloadMgr.InvalidateTorrentCache()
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

func (a *application) startScheduler(ctx context.Context) {
	a.schedMu.Lock()
	a.runCtx = ctx
	a.schedMu.Unlock()
	a.reloadScheduler()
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

	// 6. Emby library metadata & folder structure sync
	if cfg.Emby.Enabled && cfg.Emby.SyncIntervalHours > 0 {
		sched.Register("emby-library-sync", time.Duration(cfg.Emby.SyncIntervalHours)*time.Hour, false, func(ctx context.Context) error {
			_, err := a.embyClient.SyncLibrary(ctx, a.store)
			return err
		})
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

	sched.Start(runCtx)
	a.sched = sched
	log.Printf("[Scheduler] started %d periodic jobs", len(sched.Jobs()))
}

func (a *application) close() {
	a.reloadMu.Lock()
	a.reloadClosed = true
	a.reloadPending = false
	a.reloadMu.Unlock()

	if a.bgCancel != nil {
		a.bgCancel()
	}

	a.reloadWg.Wait()

	a.schedMu.Lock()
	if a.sched != nil {
		a.sched.Stop()
		a.sched = nil
	}
	a.schedMu.Unlock()

	a.bgWG.Wait()

	if a.store != nil {
		_ = a.store.Close()
	}
}

func run(cfgPath string) error {
	app, err := buildApplication(cfgPath)
	if err != nil {
		return fmt.Errorf("failed to initialize application: %w", err)
	}
	defer app.close()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	app.startScheduler(ctx)

	cfg := app.cfgMgr.Get()
	log.Printf("[Boot] VelaBox (%s) starting on %s:%d (config=%s, data=%s)",
		version, cfg.Server.Host, cfg.Server.Port, app.cfgMgr.Path(), cfg.Server.DataDir)

	if err := app.httpServer.Start(ctx); err != nil {
		return fmt.Errorf("http server exited with error: %w", err)
	}
	log.Printf("[Boot] shutdown complete")
	return nil
}

func main() {
	cfgFlag := flag.String("config", "", "path to YAML configuration file (defaults to $VELABOX_CONFIG or ./config/velabox.yaml)")
	flag.Parse()

	if err := run(*cfgFlag); err != nil {
		log.Fatalf("[Boot] %v", err)
	}
}

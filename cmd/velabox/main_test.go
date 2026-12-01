package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"velabox/internal/config"
	"velabox/internal/download"
	"velabox/internal/model"
	"velabox/internal/organizer"
	"velabox/internal/qb"
	"velabox/internal/scheduler"
	"velabox/internal/store"
	"velabox/internal/updater"
)

func TestBuildApplicationAndCoreEndpoints(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config.yaml")

	cfgMgr, err := config.NewManager(cfgPath)
	if err != nil {
		t.Fatalf("new config manager: %v", err)
	}
	cfg := cfgMgr.Get()
	cfg.Server.DataDir = dir
	cfg.Organizer.MoviePath = filepath.Join(dir, "media", "movies")
	cfg.Organizer.TVPath = filepath.Join(dir, "media", "tv")
	cfg.Organizer.AnimePath = filepath.Join(dir, "media", "anime")
	if err := cfgMgr.Update(cfg); err != nil {
		t.Fatalf("update config: %v", err)
	}

	app, err := buildApplication(cfgPath)
	if err != nil {
		t.Fatalf("buildApplication failed: %v", err)
	}
	defer app.close()

	handler := app.httpServer.Handler()

	// 1. Healthz
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on /healthz, got %d", rec.Code)
	}

	// 2. Embedded Chinese Web UI
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "Emby") {
		t.Fatalf("expected embedded HTML UI on /, got %d", rec.Code)
	}

	// 3. Create & list brush task via real SQLite store
	body := `{"name":"MTeam-Free-Test","source_type":"rss","rss_url":"https://rss.m-team.cc/mock","interval_min":10,"state":"Y"}`
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/v1/brush/tasks", bytes.NewBufferString(body)))
	if rec.Code != http.StatusOK {
		t.Fatalf("create brush task failed: %d %s", rec.Code, rec.Body.String())
	}

	// 4. Create & list subscription via real SQLite store
	subBody := `{"title":"诛仙","year":"2022","media_type":"anime","season":4,"total_episodes":26}`
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/v1/subscriptions", bytes.NewBufferString(subBody)))
	if rec.Code != http.StatusOK {
		t.Fatalf("create subscription failed: %d %s", rec.Code, rec.Body.String())
	}

	// 5. Organizer analyze preview (local heuristic + Emby folder planner)
	anBody := `{"filename":"Jade.Dynasty.S04E11.2160p.WEB-DL.mkv","parent_dir":"诛仙"}`
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/v1/organizer/analyze", bytes.NewBufferString(anBody)))
	if rec.Code != http.StatusOK {
		t.Fatalf("organizer analyze failed: %d %s", rec.Code, rec.Body.String())
	}
	var env struct {
		Code int            `json:"code"`
		Data map[string]any `json:"data"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil || env.Code != 0 {
		t.Fatalf("unexpected analyze envelope: %s", rec.Body.String())
	}
}

func TestSanitizeTorrentFilenameUTF8(t *testing.T) {
	// 150 Chinese characters = 450 UTF-8 bytes; byte slicing at 120 would corrupt UTF-8 or cut at 40 chars.
	longCN := strings.Repeat("繁花似锦", 40) // 160 runes
	got := sanitizeTorrentFilename(longCN+"/S01:E01", "12345")
	if !utf8.ValidString(got) {
		t.Fatalf("expected valid UTF-8 filename, got invalid bytes: %q", got)
	}
	if !strings.HasSuffix(got, ".torrent") {
		t.Fatalf("expected .torrent suffix, got %q", got)
	}
	base := strings.TrimSuffix(got, ".torrent")
	if gotRunes := len([]rune(base)); gotRunes != 120 {
		t.Fatalf("expected base length truncated to 120 runes, got %d runes", gotRunes)
	}

	// Empty title falls back to mteam-<id>.torrent
	if empty := sanitizeTorrentFilename("   ", "9988"); empty != "mteam-9988.torrent" {
		t.Fatalf("unexpected empty fallback: %q", empty)
	}
}

type fakeQBClient struct {
	torrents    []model.QBTorrent
	listCalls   atomic.Int32
	addedURLs   int
	addedFiles  int
}

func (f *fakeQBClient) GetVersion(ctx context.Context) (string, error) { return "v4.6.5", nil }
func (f *fakeQBClient) GetTransferInfo(ctx context.Context) (*qb.TransferInfo, error) {
	return &qb.TransferInfo{}, nil
}
func (f *fakeQBClient) ListTorrents(ctx context.Context, hashes []string, category string, tag string) ([]model.QBTorrent, error) {
	f.listCalls.Add(1)
	return append([]model.QBTorrent(nil), f.torrents...), nil
}
func (f *fakeQBClient) GetTorrentFiles(ctx context.Context, hash string) ([]model.QBTorrentFile, error) {
	return nil, nil
}
func (f *fakeQBClient) AddTorrentURL(ctx context.Context, torrentURL string, opts qb.AddOptions) error {
	f.addedURLs++
	return nil
}
func (f *fakeQBClient) AddTorrentFile(ctx context.Context, filename string, data []byte, opts qb.AddOptions) error {
	f.addedFiles++
	return nil
}
func (f *fakeQBClient) PauseTorrents(ctx context.Context, hashes []string) error   { return nil }
func (f *fakeQBClient) ResumeTorrents(ctx context.Context, hashes []string) error  { return nil }
func (f *fakeQBClient) RecheckTorrents(ctx context.Context, hashes []string) error { return nil }
func (f *fakeQBClient) DeleteTorrents(ctx context.Context, hashes []string, deleteFiles bool) error {
	return nil
}
func (f *fakeQBClient) SetDownloadLimit(ctx context.Context, hashes []string, limitBytesPerSec int64) error {
	return nil
}
func (f *fakeQBClient) SetUploadLimit(ctx context.Context, hashes []string, limitBytesPerSec int64) error {
	return nil
}
func (f *fakeQBClient) AddTags(ctx context.Context, hashes []string, tags []string) error {
	return nil
}
func (f *fakeQBClient) RemoveTags(ctx context.Context, hashes []string, tags []string) error {
	return nil
}
func (f *fakeQBClient) SetCategory(ctx context.Context, hashes []string, category string) error {
	return nil
}
func (f *fakeQBClient) SetFilePriority(ctx context.Context, hash string, fileIDs []int, priority int) error {
	return nil
}
func (f *fakeQBClient) ListCategories(ctx context.Context) (map[string]qb.CategoryInfo, error) {
	return map[string]qb.CategoryInfo{}, nil
}
func (f *fakeQBClient) SyncCategories(ctx context.Context, plan config.DownloadPlanConfig) (int, error) {
	return 0, nil
}

func TestAdaptersSourceEpisodesAndPreSync(t *testing.T) {
	dir := t.TempDir()
	cfgMgr, err := config.NewManager(filepath.Join(dir, "config.yaml"))
	if err != nil {
		t.Fatalf("new config manager: %v", err)
	}
	st, err := store.Open(filepath.Join(dir, "test.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	fqb := &fakeQBClient{}
	dlMgr := download.NewManagerWithQB(cfgMgr, st, fqb)

	// 1. serverDownloadAdapter sets Source="brush" when isBrush=true and "manual" when false.
	dlAdapter := &serverDownloadAdapter{mgr: dlMgr}
	taskBrushURL, err := dlAdapter.SubmitURL(context.Background(), "magnet:?xt=urn:btih:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", "BrushPack", model.MediaTypeOther, true)
	if err != nil {
		t.Fatalf("SubmitURL brush failed: %v", err)
	}
	if taskBrushURL.Source != "brush" || taskBrushURL.Protected {
		t.Fatalf("expected Source=brush Protected=false for brush URL, got source=%q protected=%v", taskBrushURL.Source, taskBrushURL.Protected)
	}

	taskManualBytes, err := dlAdapter.SubmitTorrentBytes(context.Background(), "movie.torrent", []byte("d8:announce4:test4:infod4:name5:movieee"), "Dune", model.MediaTypeMovie, false)
	if err != nil {
		t.Fatalf("SubmitTorrentBytes manual failed: %v", err)
	}
	if taskManualBytes.Source != "manual" || !taskManualBytes.Protected {
		t.Fatalf("expected Source=manual Protected=true for manual bytes, got source=%q protected=%v", taskManualBytes.Source, taskManualBytes.Protected)
	}

	taskBrushBytes, err := dlAdapter.SubmitTorrentBytes(context.Background(), "brush.torrent", []byte("d8:announce4:test4:infod4:name5:brushee"), "BrushBytes", model.MediaTypeOther, true)
	if err != nil {
		t.Fatalf("SubmitTorrentBytes brush failed: %v", err)
	}
	if taskBrushBytes.Source != "brush" {
		t.Fatalf("expected Source=brush for brush torrent bytes, got %q", taskBrushBytes.Source)
	}

	// 2. subscribeDownloaderAdapter populates Episodes for TV/Anime and leaves empty for movies.
	subAdapter := &subscribeDownloaderAdapter{mgr: dlMgr}
	tvTask, err := subAdapter.SubmitTorrentWithResult(
		context.Background(),
		model.Subscription{Title: "三体", MediaType: model.MediaTypeTV, Season: 1},
		model.MTeamTorrent{ID: "501", Title: "Three.Body.S01E05.2160p.WEB-DL"},
		[]byte("d8:announce4:test4:infod4:name5:ep005ee"),
		"https://dl.test/501",
	)
	if err != nil {
		t.Fatalf("subscribe SubmitTorrentWithResult tv failed: %v", err)
	}
	if tvTask.Episodes != "S01E05" {
		t.Fatalf("expected Episodes=S01E05, got %q", tvTask.Episodes)
	}

	movieTask, err := subAdapter.SubmitTorrentWithResult(
		context.Background(),
		model.Subscription{Title: "沙丘2", MediaType: model.MediaTypeMovie},
		model.MTeamTorrent{ID: "502", Title: "Dune.Part.Two.2024.2160p"},
		[]byte("d8:announce4:test4:infod4:name6:dune22ee"),
		"https://dl.test/502",
	)
	if err != nil {
		t.Fatalf("subscribe SubmitTorrentWithResult movie failed: %v", err)
	}
	if movieTask.Episodes != "" {
		t.Fatalf("expected empty Episodes for movie, got %q", movieTask.Episodes)
	}

	// 3. serverDownloadAdapter.GetTransferSummary avoids full ListTorrents RPC.
	callsBeforeTransfer := fqb.listCalls.Load()
	if st, err := dlAdapter.GetTransferSummary(context.Background()); err != nil || st == nil {
		t.Fatalf("GetTransferSummary failed: st=%v err=%v", st, err)
	}
	if fqb.listCalls.Load() != callsBeforeTransfer {
		t.Fatalf("expected GetTransferSummary to skip ListTorrents, calls went %d -> %d", callsBeforeTransfer, fqb.listCalls.Load())
	}

	// 4. serverOrganizerAdapter.SyncCompletedDownloads uses EnsureSyncedRecently(5s) before organizing.
	fqb.torrents = []model.QBTorrent{
		{Hash: "newcompletedhash", Name: "New.Completed.Movie.2024.mkv", Category: "movies", Progress: 1.0, State: "uploading", SavePath: dir, ContentPath: filepath.Join(dir, "missing.mkv")},
	}
	orgSvc := organizer.NewService(cfgMgr, st, nil, nil, nil)
	orgAdapter := &serverOrganizerAdapter{svc: orgSvc, st: st, downloadMgr: dlMgr, cfgMgr: cfgMgr}
	if _, err := orgAdapter.SyncCompletedDownloads(context.Background(), true); err != nil {
		t.Fatalf("SyncCompletedDownloads failed: %v", err)
	}
	syncedTask, err := st.GetDownloadTaskByHash("newcompletedhash")
	if err != nil || syncedTask == nil {
		t.Fatalf("expected SyncCompletedDownloads to pre-sync newly completed qB torrent into SQLite, err=%v", err)
	}
	callsAfterFirstOrg := fqb.listCalls.Load()
	if _, err := orgAdapter.SyncCompletedDownloads(context.Background(), true); err != nil {
		t.Fatalf("second SyncCompletedDownloads failed: %v", err)
	}
	if fqb.listCalls.Load() != callsAfterFirstOrg {
		t.Fatalf("expected rapid second SyncCompletedDownloads to reuse recent sync within 5s, listCalls %d -> %d", callsAfterFirstOrg, fqb.listCalls.Load())
	}
}

func TestSchedulerBrushIntervalAndPerSyncDirRegistration(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config.yaml")
	cfgMgr, err := config.NewManager(cfgPath)
	if err != nil {
		t.Fatalf("new config manager: %v", err)
	}
	cfg := cfgMgr.Get()
	cfg.Server.DataDir = dir
	cfg.QBittorrent.Enabled = false // avoid background category sync HTTP call
	cfg.Emby.Enabled = false
	cfg.MTeam.Enabled = true
	cfg.Brush.Enabled = true
	cfg.Organizer.DirSyncIntervalMinutes = 30
	cfg.Organizer.SyncDirs = []config.SyncDirConfig{
		{ID: "disabled-only", Name: "Disabled", SourceDir: dir, Enabled: false, IntervalMinutes: 10},
	}
	if err := cfgMgr.Update(cfg); err != nil {
		t.Fatalf("update config: %v", err)
	}

	app, err := buildApplication(cfgPath)
	if err != nil {
		t.Fatalf("buildApplication: %v", err)
	}
	defer app.close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	app.startScheduler(ctx)

	app.schedMu.Lock()
	jobs := app.sched.Jobs()
	app.schedMu.Unlock()

	var brushInterval time.Duration
	for _, j := range jobs {
		if j.Name == "mteam-brush-run" {
			brushInterval = j.Interval
		}
		if strings.HasPrefix(j.Name, "scheduled-dir-sync") {
			t.Fatalf("expected no scheduled-dir-sync job when all SyncDirs disabled, got %+v", j)
		}
	}
	if brushInterval != 1*time.Minute {
		t.Fatalf("expected mteam-brush-run interval=1m, got %v", brushInterval)
	}

	// Enable two SyncDirs: one with custom interval (12m), one with 0 (falls back to global 30m), plus one disabled.
	if _, err := app.cfgMgr.Modify(func(c *config.Config) error {
		c.Organizer.SyncDirs = []config.SyncDirConfig{
			{ID: "fast-inbox", SourceDir: dir, Enabled: true, IntervalMinutes: 12},
			{ID: "default-inbox", SourceDir: dir, Enabled: true, IntervalMinutes: 0},
			{ID: "off-inbox", SourceDir: dir, Enabled: false, IntervalMinutes: 5},
		}
		return nil
	}); err != nil {
		t.Fatalf("modify sync dirs: %v", err)
	}
	app.reloadScheduler()

	app.schedMu.Lock()
	jobs2 := app.sched.Jobs()
	app.schedMu.Unlock()

	dirIntervals := map[string]time.Duration{}
	for _, j := range jobs2 {
		if strings.HasPrefix(j.Name, "scheduled-dir-sync:") {
			dirIntervals[j.Name] = j.Interval
		}
	}
	if len(dirIntervals) != 2 {
		t.Fatalf("expected exactly 2 enabled sync-dir jobs, got %v", dirIntervals)
	}
	if dirIntervals["scheduled-dir-sync:fast-inbox"] != 12*time.Minute {
		t.Fatalf("expected fast-inbox=12m, got %v", dirIntervals["scheduled-dir-sync:fast-inbox"])
	}
	if dirIntervals["scheduled-dir-sync:default-inbox"] != 30*time.Minute {
		t.Fatalf("expected default-inbox fallback=30m, got %v", dirIntervals["scheduled-dir-sync:default-inbox"])
	}
}

func TestPutConfigTriggersNonBlockingReloadAndUpdatesTZ(t *testing.T) {
	origTZ := os.Getenv("TZ")
	t.Cleanup(func() {
		if origTZ == "" {
			_ = os.Unsetenv("TZ")
		} else {
			_ = os.Setenv("TZ", origTZ)
		}
	})

	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config.yaml")
	cfgMgr, err := config.NewManager(cfgPath)
	if err != nil {
		t.Fatalf("new config manager: %v", err)
	}
	cfg := cfgMgr.Get()
	cfg.Server.DataDir = dir
	cfg.QBittorrent.Enabled = false
	cfg.Emby.Enabled = false
	if err := cfgMgr.Update(cfg); err != nil {
		t.Fatalf("update config: %v", err)
	}

	app, err := buildApplication(cfgPath)
	if err != nil {
		t.Fatalf("buildApplication: %v", err)
	}
	defer app.close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Install a scheduler with a barrier-blocked job to prove deterministically that
	// PUT /api/v1/config does NOT block on sched.Stop().
	started := make(chan struct{})
	releaseJob := make(chan struct{})
	var releaseOnce sync.Once
	releaseSlowJob := func() {
		releaseOnce.Do(func() { close(releaseJob) })
	}
	defer releaseSlowJob()

	slowSched := scheduler.New()
	slowSched.Register("slow-job", time.Hour, true, func(jctx context.Context) error {
		close(started)
		<-releaseJob
		return nil
	})
	app.schedMu.Lock()
	app.runCtx = ctx
	app.sched = slowSched
	app.schedMu.Unlock()
	slowSched.Start(ctx)
	<-started

	handler := app.httpServer.Handler()
	putsDone := make(chan string, 1)
	go func() {
		for i := 0; i < 3; i++ {
			body := `{"server":{"tz":"UTC","log_level":"debug"}}`
			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodPut, "/api/v1/config", bytes.NewBufferString(body))
			req.Header.Set("Content-Type", "application/json")
			handler.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				putsDone <- rec.Body.String()
				return
			}
		}
		putsDone <- ""
	}()

	select {
	case errBody := <-putsDone:
		if errBody != "" {
			t.Fatalf("PUT /api/v1/config failed: %s", errBody)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("PUT /api/v1/config blocked on scheduler reload while slow-job was still running")
	}

	if os.Getenv("TZ") != "UTC" {
		t.Fatalf("expected TZ env updated to UTC, got %q", os.Getenv("TZ"))
	}

	// Release slow job and wait for coalesced async reload to finish cleanly.
	releaseSlowJob()
	app.reloadWg.Wait()
}

func TestConfigUpdateUnrelatedFieldDoesNotTeardownScheduler(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config.yaml")
	cfgMgr, err := config.NewManager(cfgPath)
	if err != nil {
		t.Fatalf("new config manager: %v", err)
	}
	cfg := cfgMgr.Get()
	cfg.Server.DataDir = dir
	cfg.QBittorrent.Enabled = false
	cfg.Emby.Enabled = false
	cfg.MTeam.Enabled = true
	cfg.Brush.Enabled = false
	if err := cfgMgr.Update(cfg); err != nil {
		t.Fatalf("update config: %v", err)
	}

	app, err := buildApplication(cfgPath)
	if err != nil {
		t.Fatalf("buildApplication: %v", err)
	}
	defer app.close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	app.startScheduler(ctx)

	app.schedMu.Lock()
	initialSched := app.sched
	jobs := initialSched.Jobs()
	app.schedMu.Unlock()

	// Verify periodic sqlite-maintenance job is registered (6h interval).
	hasMaint := false
	for _, j := range jobs {
		if j.Name == "sqlite-maintenance" && j.Interval == 6*time.Hour {
			hasMaint = true
		}
	}
	if !hasMaint {
		t.Fatalf("expected sqlite-maintenance (6h) job registered, got %+v", jobs)
	}

	handler := app.httpServer.Handler()

	// 1. Editing unrelated fields (log_level, ai.model, ai.timeout_seconds, emby.auto_refresh) MUST NOT tear down scheduler.
	unrelatedBody := `{"server":{"log_level":"debug"},"ai":{"model":"gpt-4o-mini","timeout_seconds":45},"emby":{"auto_refresh":false}}`
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPut, "/api/v1/config", bytes.NewBufferString(unrelatedBody))
	req.Header.Set("Content-Type", "application/json")
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("PUT unrelated config failed: %d %s", rec.Code, rec.Body.String())
	}
	app.reloadWg.Wait()

	app.schedMu.Lock()
	afterUnrelated := app.sched
	app.schedMu.Unlock()
	if afterUnrelated != initialSched {
		t.Fatalf("expected scheduler NOT reloaded on unrelated config edit")
	}

	// 2. Editing a scheduler-relevant field (brush.enabled) MUST reload the scheduler.
	schedBody := `{"brush":{"enabled":true}}`
	rec2 := httptest.NewRecorder()
	req2 := httptest.NewRequest(http.MethodPut, "/api/v1/config", bytes.NewBufferString(schedBody))
	req2.Header.Set("Content-Type", "application/json")
	handler.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusOK {
		t.Fatalf("PUT scheduler config failed: %d %s", rec2.Code, rec2.Body.String())
	}
	app.reloadWg.Wait()

	app.schedMu.Lock()
	afterSchedChange := app.sched
	app.schedMu.Unlock()
	if afterSchedChange == initialSched {
		t.Fatalf("expected scheduler to be reloaded when brush.enabled changed")
	}
}

func TestServerDownloadAdapterSnapshotCoalescingAndCacheInvalidations(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config.yaml")

	var (
		listCalls        atomic.Int32
		catCalls         atomic.Int32
		failNextAdd      atomic.Bool
		firstCallEntered = make(chan struct{})
		releaseFirstCall = make(chan struct{})
		releaseFirstOnce sync.Once
	)
	unblockFirstCall := func() {
		releaseFirstOnce.Do(func() { close(releaseFirstCall) })
	}
	defer unblockFirstCall()

	qbSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v2/auth/login":
			http.SetCookie(w, &http.Cookie{Name: "SID", Value: "test-sid", Path: "/"})
			_, _ = w.Write([]byte("Ok."))
		case "/api/v2/torrents/info":
			cat := r.URL.Query().Get("category")
			if cat != "" {
				catCalls.Add(1)
				_, _ = w.Write([]byte(`[{"hash":"h-cat","name":"Movie.Cat","category":"movies","state":"uploading"}]`))
				return
			}
			if listCalls.Add(1) == 1 {
				close(firstCallEntered)
				<-releaseFirstCall
			}
			_, _ = w.Write([]byte(`[{"hash":"h-all","name":"All.Torrent","category":"movies","state":"uploading"}]`))
		case "/api/v2/torrents/add":
			if failNextAdd.Swap(false) {
				http.Error(w, "Fails.", http.StatusInternalServerError)
				return
			}
			_, _ = w.Write([]byte("Ok."))
		case "/api/v2/torrents/setDownloadLimit",
			"/api/v2/torrents/setUploadLimit",
			"/api/v2/torrents/delete",
			"/api/v2/torrents/resume":
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusOK)
		}
	}))
	defer qbSrv.Close()

	cfgMgr, err := config.NewManager(cfgPath)
	if err != nil {
		t.Fatalf("new config manager: %v", err)
	}
	cfg := cfgMgr.Get()
	cfg.Server.DataDir = dir
	cfg.QBittorrent.Enabled = true
	cfg.QBittorrent.Host = qbSrv.URL
	cfg.QBittorrent.Username = "admin"
	cfg.QBittorrent.Password = "pass"
	cfg.QBittorrent.AutoManageCategories = false
	cfg.Emby.Enabled = false
	if err := cfgMgr.Update(cfg); err != nil {
		t.Fatalf("update config: %v", err)
	}

	app, err := buildApplication(cfgPath)
	if err != nil {
		t.Fatalf("buildApplication: %v", err)
	}
	defer app.close()

	dlAdapter := &serverDownloadAdapter{mgr: app.downloadMgr, qbClient: app.qbClient, st: app.store}

	// 1. Concurrent ListTorrents + ListTorrentsByCategory(ctx, "") coalesce through downloadMgr.ListTorrentsSnapshot into 1 RPC.
	var (
		wg        sync.WaitGroup
		startedWG sync.WaitGroup
	)
	errs := make(chan error, 6)
	for i := 0; i < 6; i++ {
		wg.Add(1)
		startedWG.Add(1)
		go func(idx int) {
			defer wg.Done()
			startedWG.Done()
			var (
				list []model.QBTorrent
				err  error
			)
			if idx%2 == 0 {
				list, err = dlAdapter.ListTorrents(context.Background())
			} else {
				list, err = dlAdapter.ListTorrentsByCategory(context.Background(), "  ")
			}
			if err != nil {
				errs <- err
				return
			}
			if len(list) != 1 || list[0].Hash != "h-all" {
				errs <- context.DeadlineExceeded
			}
		}(i)
	}
	startedWG.Wait()
	select {
	case <-firstCallEntered:
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for first qB /torrents/info call")
	}
	unblockFirstCall()
	wg.Wait()
	close(errs)
	for e := range errs {
		t.Fatalf("concurrent snapshot call failed: %v", e)
	}
	if listCalls.Load() != 1 {
		t.Fatalf("expected concurrent ListTorrents & ListTorrentsByCategory(\"\") to coalesce to 1 qB call, got %d", listCalls.Load())
	}

	// Subsequent call within TTL reuses cached snapshot (0 extra qB calls).
	if _, err := dlAdapter.ListTorrentsByCategory(context.Background(), ""); err != nil {
		t.Fatalf("cached ListTorrentsByCategory(\"\") failed: %v", err)
	}
	if listCalls.Load() != 1 {
		t.Fatalf("expected snapshot cache hit, got listCalls=%d", listCalls.Load())
	}

	// Non-empty category bypasses unfiltered snapshot and passes category directly to qbClient.
	catList, err := dlAdapter.ListTorrentsByCategory(context.Background(), "movies")
	if err != nil {
		t.Fatalf("ListTorrentsByCategory(movies) failed: %v", err)
	}
	if len(catList) != 1 || catList[0].Hash != "h-cat" || catCalls.Load() != 1 {
		t.Fatalf("expected category pushdown for non-empty category, got list=%+v catCalls=%d", catList, catCalls.Load())
	}

	// 2. brushQBAdapter invalidates downloadMgr snapshot on successful mutations (and does NOT invalidate on error).
	var mutateCount atomic.Int32
	brAdapter := &brushQBAdapter{
		client: app.qbClient,
		onMutate: func() {
			mutateCount.Add(1)
			app.downloadMgr.InvalidateTorrentCache()
		},
	}

	failNextAdd.Store(true)
	if err := brAdapter.AddTorrentURL(context.Background(), "magnet:?xt=urn:btih:1111", "/dl", "brush", "BRUSH", false, 0, 0); err == nil {
		t.Fatalf("expected AddTorrentURL error when qB returns 500")
	}
	if mutateCount.Load() != 0 {
		t.Fatalf("expected failed brush mutation NOT to trigger onMutate, got %d", mutateCount.Load())
	}

	if err := brAdapter.AddTorrentFile(context.Background(), "a.torrent", []byte("data"), "/dl", "brush", "BRUSH", false, 0, 0); err != nil {
		t.Fatalf("AddTorrentFile failed: %v", err)
	}
	if err := brAdapter.AddTorrentURL(context.Background(), "magnet:?xt=urn:btih:2222", "/dl", "brush", "BRUSH", false, 0, 0); err != nil {
		t.Fatalf("AddTorrentURL failed: %v", err)
	}
	if err := brAdapter.SetDownloadLimit(context.Background(), []string{"h-all"}, 1024); err != nil {
		t.Fatalf("SetDownloadLimit failed: %v", err)
	}
	if err := brAdapter.SetUploadLimit(context.Background(), []string{"h-all"}, 2048); err != nil {
		t.Fatalf("SetUploadLimit failed: %v", err)
	}
	if err := brAdapter.DeleteTorrents(context.Background(), []string{"h-all"}, false); err != nil {
		t.Fatalf("DeleteTorrents failed: %v", err)
	}
	if err := brAdapter.ResumeTorrents(context.Background(), []string{"h-all"}); err != nil {
		t.Fatalf("ResumeTorrents failed: %v", err)
	}
	if mutateCount.Load() != 6 {
		t.Fatalf("expected all 6 brush mutations to trigger onMutate, got %d", mutateCount.Load())
	}

	// Next ListTorrents must miss cache because brush mutation invalidated downloadMgr snapshot.
	if _, err := dlAdapter.ListTorrents(context.Background()); err != nil {
		t.Fatalf("post-brush ListTorrents failed: %v", err)
	}
	if listCalls.Load() != 2 {
		t.Fatalf("expected post-brush cache miss (listCalls=2), got %d", listCalls.Load())
	}

	// 3. PUT /api/v1/config (OnConfigUpdate) invalidates downloadMgr torrent snapshot cache.
	recPut := httptest.NewRecorder()
	reqPut := httptest.NewRequest(http.MethodPut, "/api/v1/config", bytes.NewBufferString(`{"server":{"log_level":"debug"}}`))
	reqPut.Header.Set("Content-Type", "application/json")
	app.httpServer.Handler().ServeHTTP(recPut, reqPut)
	if recPut.Code != http.StatusOK {
		t.Fatalf("PUT /api/v1/config failed: %d %s", recPut.Code, recPut.Body.String())
	}
	if _, err := dlAdapter.ListTorrents(context.Background()); err != nil {
		t.Fatalf("post-config ListTorrents failed: %v", err)
	}
	if listCalls.Load() != 3 {
		t.Fatalf("expected PUT /api/v1/config to invalidate downloadMgr torrent cache (listCalls=3), got %d", listCalls.Load())
	}
}

func TestAutoUpdateSchedulerWiringAndDeferredInitialCheck(t *testing.T) {
	var feedHits atomic.Int32
	feedHitCh := make(chan struct{}, 1)
	feedSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		feedHits.Add(1)
		select {
		case feedHitCh <- struct{}{}:
		default:
		}
		_ = json.NewEncoder(w).Encode(updater.Manifest{
			SchemaVersion: 1,
			Product:       "velabox",
			Version:       "1.2.0",
			Platforms: map[string]updater.PlatformAsset{
				updater.CurrentPlatform(): {Status: "available"},
			},
		})
	}))
	defer feedSrv.Close()

	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config.yaml")
	cfgMgr, err := config.NewManager(cfgPath)
	if err != nil {
		t.Fatalf("new config manager: %v", err)
	}
	cfg := cfgMgr.Get()
	cfg.Server.DataDir = dir
	cfg.QBittorrent.Enabled = false
	cfg.Emby.Enabled = false
	cfg.AutoUpdate.Enabled = true
	cfg.AutoUpdate.CheckIntervalHours = 12
	cfg.AutoUpdate.FeedURL = feedSrv.URL + "/latest.json"
	if err := cfgMgr.Update(cfg); err != nil {
		t.Fatalf("update config: %v", err)
	}

	app, err := buildApplication(cfgPath)
	if err != nil {
		t.Fatalf("buildApplication: %v", err)
	}
	defer app.close()
	app.initialUpdateDelay = 20 * time.Millisecond

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	app.setRestartCancel(cancel)
	app.startScheduler(ctx)

	// Verify auto-update-check periodic job registered with 12h interval.
	app.schedMu.Lock()
	jobs := app.sched.Jobs()
	app.schedMu.Unlock()
	foundAutoUpdate := false
	for _, j := range jobs {
		if j.Name == "auto-update-check" && j.Interval == 12*time.Hour {
			foundAutoUpdate = true
		}
	}
	if !foundAutoUpdate {
		t.Fatalf("expected auto-update-check (12h) job registered, got %+v", jobs)
	}

	// Wait deterministically for deferred initial check to hit local httptest server and finish updating status.
	select {
	case <-feedHitCh:
	case <-time.After(2 * time.Second):
		t.Fatalf("expected deferred initial update check to fire")
	}
	deadline := time.Now().Add(2 * time.Second)
	for app.updaterMgr.Status().Status == updater.StatusChecking && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}

	// Verify GET /api/v1/system/update works end-to-end.
	rec := httptest.NewRecorder()
	app.httpServer.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/system/update", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"up_to_date"`) {
		t.Fatalf("unexpected /api/v1/system/update response: %d %s", rec.Code, rec.Body.String())
	}

	// Verify disabling auto_update via PUT /api/v1/config removes auto-update-check job.
	recPut := httptest.NewRecorder()
	reqPut := httptest.NewRequest(http.MethodPut, "/api/v1/config", bytes.NewBufferString(`{"auto_update":{"enabled":false}}`))
	reqPut.Header.Set("Content-Type", "application/json")
	app.httpServer.Handler().ServeHTTP(recPut, reqPut)
	if recPut.Code != http.StatusOK {
		t.Fatalf("PUT auto_update failed: %d %s", recPut.Code, recPut.Body.String())
	}
	app.reloadWg.Wait()

	app.schedMu.Lock()
	jobsAfter := app.sched.Jobs()
	app.schedMu.Unlock()
	for _, j := range jobsAfter {
		if j.Name == "auto-update-check" {
			t.Fatalf("expected auto-update-check job removed when disabled")
		}
	}

	// Verify requestGracefulRestart sets restartRequested and cancels ctx cleanly.
	if app.restartRequested.Load() {
		t.Fatalf("expected restartRequested initially false")
	}
	app.requestGracefulRestart()
	if !app.restartRequested.Load() {
		t.Fatalf("expected requestGracefulRestart to set restartRequested=true")
	}
	select {
	case <-ctx.Done():
	case <-time.After(500 * time.Millisecond):
		t.Fatalf("expected requestGracefulRestart to cancel run context")
	}
	// Idempotent close must not panic or hang.
	app.close()
	app.close()
}

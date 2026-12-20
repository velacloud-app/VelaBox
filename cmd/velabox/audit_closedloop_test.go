package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"velabox/internal/config"
	"velabox/internal/emby"
	"velabox/internal/media"
	"velabox/internal/model"
	"velabox/internal/storage"
	"velabox/internal/store"
	"velabox/internal/transcode"
)

// TestHybridLibraryAdapter_BothDisabledReturnsNeutralErrorWithoutExternalCalls verifies Area 2 P1-2:
// When both Emby.Enabled=false and Media.Enabled=false, EVERY hybridLibraryAdapter method returns
// the neutral disabled error without making any HTTP calls to external Emby.
func TestHybridLibraryAdapter_BothDisabledReturnsNeutralErrorWithoutExternalCalls(t *testing.T) {
	var externalHits atomic.Int32
	mockEmbySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		externalHits.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer mockEmbySrv.Close()

	dir := t.TempDir()
	cfgMgr, err := config.NewManager(filepath.Join(dir, "config.yaml"))
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	if _, err := cfgMgr.Modify(func(c *config.Config) error {
		c.Server.DataDir = dir
		c.Emby.Enabled = false
		c.Emby.Host = mockEmbySrv.URL
		c.Emby.APIKey = "unused-key"
		c.Media.Enabled = false
		return nil
	}); err != nil {
		t.Fatalf("modify config: %v", err)
	}

	st, err := store.Open(filepath.Join(dir, "velabox.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	embyClient := emby.NewClient(cfgMgr)
	mediaSvc := media.NewService(cfgMgr, st, nil, transcode.NewManager(cfgMgr))
	defer func() { _ = mediaSvc.Close() }()

	hybrid := &hybridLibraryAdapter{
		cfgMgr: cfgMgr,
		st:     st,
		emby:   embyClient,
		media:  mediaSvc,
	}

	ctx := context.Background()
	const wantErr = "媒体库未启用（请在系统配置中开启内置影院或外部兼容服务）"
	assertDisabled := func(name string, gotErr error) {
		t.Helper()
		if gotErr == nil || gotErr.Error() != wantErr {
			t.Fatalf("%s: expected error %q, got %v", name, wantErr, gotErr)
		}
	}

	_, err = hybrid.TestConnection(ctx)
	assertDisabled("TestConnection", err)
	_, err = hybrid.GetCounts(ctx)
	assertDisabled("GetCounts", err)
	_, err = hybrid.GetLibraries(ctx)
	assertDisabled("GetLibraries", err)
	_, err = hybrid.SyncLibrary(ctx, st)
	assertDisabled("SyncLibrary", err)
	_, err = hybrid.ExistsMovie(ctx, "Dune", "2024", "693134")
	assertDisabled("ExistsMovie", err)
	_, err = hybrid.MissingEpisodes(ctx, "The Bear", "2022", "136315", 1, 8)
	assertDisabled("MissingEpisodes", err)
	_, err = hybrid.FetchLibraryExtraVideos(ctx)
	assertDisabled("FetchLibraryExtraVideos", err)
	_, err = hybrid.AddItemTags(ctx, "item-1", []string{"tag"})
	assertDisabled("AddItemTags", err)
	assertDisabled("RefreshLibrary", hybrid.RefreshLibrary(ctx))
	assertDisabled("RefreshByMedia", hybrid.RefreshByMedia(ctx, model.MediaTypeMovie, "Dune", "2024"))
	_, _, err = hybrid.FetchPrimaryImage(ctx, "item-1")
	assertDisabled("FetchPrimaryImage", err)

	if externalHits.Load() != 0 {
		t.Fatalf("expected ZERO external Emby HTTP calls when both services disabled, got %d", externalHits.Load())
	}
}

// TestReloadSchedulerMediaScanDoesNotFireOnConfigReload verifies Area 4 P1-3:
// initialMediaScanOnce runs once on boot, while reloadScheduler registers media-library-scan with
// runAtBoot=false so config reloads never wake NAS disks with a surprise full scan.
func TestReloadSchedulerMediaScanDoesNotFireOnConfigReload(t *testing.T) {
	dir := t.TempDir()
	moviesDir := filepath.Join(dir, "movies")
	movie1Dir := filepath.Join(moviesDir, "Arrival (2016)")
	if err := os.MkdirAll(movie1Dir, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(movie1Dir, "Arrival (2016) 1080p.mp4"), bytes.Repeat([]byte("M1"), 128), 0o644); err != nil {
		t.Fatalf("write movie 1: %v", err)
	}

	cfgPath := filepath.Join(dir, "config.yaml")
	cfgMgr, err := config.NewManager(cfgPath)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	if _, err := cfgMgr.Modify(func(c *config.Config) error {
		c.Server.DataDir = dir
		c.QBittorrent.Enabled = false
		c.Emby.Enabled = false
		c.MTeam.Enabled = false
		c.AutoUpdate.Enabled = false
		c.StorageGuard.Enabled = false
		c.Organizer.MoviePath = moviesDir
		c.Organizer.TVPath = ""
		c.Organizer.AnimePath = ""
		c.Organizer.EducationPath = ""
		c.Organizer.UnknownPath = ""
		c.Media.Enabled = true
		c.Media.WriteNFO = false
		c.Media.ScanIntervalMinutes = 60
		return nil
	}); err != nil {
		t.Fatalf("modify config: %v", err)
	}

	app, err := buildApplication(cfgPath)
	if err != nil {
		t.Fatalf("buildApplication: %v", err)
	}
	defer app.close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	app.startScheduler(ctx)

	// Wait for the one-time initial boot scan to finish.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		st := app.mediaSvc.GetScanStatus()
		if !st.Running && st.FinishedAt != nil && !st.FinishedAt.IsZero() {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	initialStatus := app.mediaSvc.GetScanStatus()
	if initialStatus.FinishedAt == nil || initialStatus.FinishedAt.IsZero() {
		t.Fatalf("expected initial boot media scan to complete")
	}

	// Add a second movie file, then trigger scheduler reload via PUT /api/v1/config.
	movie2Dir := filepath.Join(moviesDir, "Interstellar (2014)")
	if err := os.MkdirAll(movie2Dir, 0o755); err != nil {
		t.Fatalf("mkdir movie2: %v", err)
	}
	if err := os.WriteFile(filepath.Join(movie2Dir, "Interstellar (2014) 2160p.mp4"), bytes.Repeat([]byte("M2"), 128), 0o644); err != nil {
		t.Fatalf("write movie 2: %v", err)
	}

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPut, "/api/v1/config", bytes.NewBufferString(`{"media":{"scan_interval_minutes":30}}`))
	req.Header.Set("Content-Type", "application/json")
	app.httpServer.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("PUT /api/v1/config failed: %d %s", rec.Code, rec.Body.String())
	}
	app.reloadWg.Wait()

	// Brief wait to ensure media-library-scan does NOT fire immediately on reload.
	time.Sleep(80 * time.Millisecond)
	afterStatus := app.mediaSvc.GetScanStatus()
	if afterStatus.FinishedAt == nil || !afterStatus.FinishedAt.Equal(*initialStatus.FinishedAt) {
		t.Fatalf("expected reloadScheduler NOT to trigger media-library-scan immediately (runAtBoot=false), initial=%v after=%v",
			initialStatus.FinishedAt, afterStatus.FinishedAt)
	}
}

// TestServerMTeamAdapter_TestWithOverrideEndToEnd verifies Area 4 P2-1:
// POST /api/v1/mteam/test uses serverMTeamAdapter.TestWithOverride against unsaved domain/api_key/proxy.
func TestServerMTeamAdapter_TestWithOverrideEndToEnd(t *testing.T) {
	var gotKey atomic.Value
	overrideSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/member/profile" || r.Method != http.MethodPost {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		gotKey.Store(r.Header.Get("x-api-key"))
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"code":"0","message":"SUCCESS","data":{"username":"override-tester"}}`))
	}))
	defer overrideSrv.Close()

	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config.yaml")
	cfgMgr, err := config.NewManager(cfgPath)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	if _, err := cfgMgr.Modify(func(c *config.Config) error {
		c.Server.DataDir = dir
		c.MTeam.Domain = "http://127.0.0.1:1" // deliberately unreachable saved domain
		c.MTeam.APIKey = "saved-real-api-key"
		c.MTeam.Proxy = "http://127.0.0.1:1"
		return nil
	}); err != nil {
		t.Fatalf("modify config: %v", err)
	}

	app, err := buildApplication(cfgPath)
	if err != nil {
		t.Fatalf("buildApplication: %v", err)
	}
	defer app.close()

	// 1. Hardened secret-exfiltration boundary: changing domain/proxy with masked "***" must be rejected with 400.
	blockedPayload := fmt.Sprintf(`{"domain":%q,"api_key":"***","proxy":""}`, overrideSrv.URL)
	recBlocked := httptest.NewRecorder()
	reqBlocked := httptest.NewRequest(http.MethodPost, "/api/v1/mteam/test", strings.NewReader(blockedPayload))
	reqBlocked.Header.Set("Content-Type", "application/json")
	app.httpServer.Handler().ServeHTTP(recBlocked, reqBlocked)
	if recBlocked.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 rejecting saved key exfiltration to changed domain/proxy, got %d %s", recBlocked.Code, recBlocked.Body.String())
	}
	if gotKey.Load() != nil {
		t.Fatalf("expected zero upstream requests on blocked exfiltration attempt, got key=%v", gotKey.Load())
	}

	// 2. Providing a fresh plaintext API key against the unsaved override domain/proxy succeeds end-to-end.
	overridePayload := fmt.Sprintf(`{"domain":%q,"api_key":"override-fresh-key","proxy":""}`, overrideSrv.URL)
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/api/v1/mteam/test", strings.NewReader(overridePayload))
	req.Header.Set("Content-Type", "application/json")
	app.httpServer.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /api/v1/mteam/test with plaintext override failed: %d %s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "override-tester") {
		t.Fatalf("expected override username in response, got: %s", rec.Body.String())
	}
	if k, _ := gotKey.Load().(string); k != "override-fresh-key" {
		t.Fatalf("expected plaintext override api_key forwarded, got %q", k)
	}

	// 3. With unchanged saved domain and proxy, masked "***" resolves the saved key cleanly.
	if _, err := app.cfgMgr.Modify(func(c *config.Config) error {
		c.MTeam.Domain = overrideSrv.URL
		c.MTeam.Proxy = ""
		return nil
	}); err != nil {
		t.Fatalf("align saved config: %v", err)
	}
	recSaved := httptest.NewRecorder()
	reqSaved := httptest.NewRequest(http.MethodPost, "/api/v1/mteam/test", strings.NewReader(blockedPayload))
	reqSaved.Header.Set("Content-Type", "application/json")
	app.httpServer.Handler().ServeHTTP(recSaved, reqSaved)
	if recSaved.Code != http.StatusOK {
		t.Fatalf("POST /api/v1/mteam/test with unchanged target failed: %d %s", recSaved.Code, recSaved.Body.String())
	}
	if k, _ := gotKey.Load().(string); k != "saved-real-api-key" {
		t.Fatalf("expected masked '***' api_key resolved on unchanged target, got %q", k)
	}
}

// TestSubscribeExtraAdapter_EmbyFreePosterAndUncappedCatalogLookup verifies Area 3 P1-3 & P1-8:
// - ResolveSubscriptionPoster resolves local VelaCinema poster in Emby-free mode (Emby.Enabled=false, Media.Enabled=true).
// - findMatchingEmbyItem uses FindEmbyItemForSubscription (finds item beyond 500 rows).
func TestSubscribeExtraAdapter_EmbyFreePosterAndUncappedCatalogLookup(t *testing.T) {
	dir := t.TempDir()
	movieDir := filepath.Join(dir, "movies", "Dune Part Two (2024)")
	if err := os.MkdirAll(movieDir, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(movieDir, "Dune Part Two (2024) 2160p.mp4"), bytes.Repeat([]byte("M"), 256), 0o644); err != nil {
		t.Fatalf("write movie: %v", err)
	}
	posterBytes := append([]byte{0xFF, 0xD8, 0xFF, 0xE0}, bytes.Repeat([]byte("LOCALCINEMAPOSTER"), 32)...)
	if err := os.WriteFile(filepath.Join(movieDir, "poster.jpg"), posterBytes, 0o644); err != nil {
		t.Fatalf("write poster: %v", err)
	}

	cfgPath := filepath.Join(dir, "config.yaml")
	cfgMgr, err := config.NewManager(cfgPath)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	if _, err := cfgMgr.Modify(func(c *config.Config) error {
		c.Server.DataDir = dir
		c.Emby.Enabled = false
		c.Media.Enabled = true
		c.Media.WriteNFO = false
		c.Organizer.MoviePath = filepath.Join(dir, "movies")
		c.Organizer.TVPath = ""
		c.Organizer.AnimePath = ""
		c.Organizer.EducationPath = ""
		c.Organizer.UnknownPath = ""
		return nil
	}); err != nil {
		t.Fatalf("modify config: %v", err)
	}

	app, err := buildApplication(cfgPath)
	if err != nil {
		t.Fatalf("buildApplication: %v", err)
	}
	defer app.close()

	// Sync local media catalog into emby_items table (Emby-free!).
	mirrored, err := app.hybridLib.SyncLibrary(context.Background(), app.store)
	if err != nil || len(mirrored) == 0 {
		t.Fatalf("hybrid SyncLibrary: len=%d err=%v", len(mirrored), err)
	}

	// Add 550 filler items + target item at the end to verify uncapped FindEmbyItemForSubscription.
	extraItems := make([]model.EmbyItem, 0, len(mirrored)+551)
	extraItems = append(extraItems, mirrored...)
	for i := 0; i < 550; i++ {
		extraItems = append(extraItems, model.EmbyItem{
			ID:       fmt.Sprintf("filler-%04d", i),
			Name:     fmt.Sprintf("AAAA Filler Movie %04d", i),
			ItemType: "Movie",
			Year:     "2000",
		})
	}
	extraItems = append(extraItems, model.EmbyItem{
		ID:       "deep-movie-551",
		Name:     "ZZZZ Deep Catalog Film",
		ItemType: "Movie",
		Year:     "2025",
		TMDBID:   "777888",
	})
	if err := app.store.ReplaceEmbyItems(extraItems); err != nil {
		t.Fatalf("ReplaceEmbyItems: %v", err)
	}

	subAdapter := &serverSubscribeAdapter{
		svc:     app.subSvc,
		st:      app.store,
		emby:    app.hybridLib,
		cfgMgr:  app.cfgMgr,
		posters: newPosterCache(app.cfgMgr),
	}

	// 1. Uncapped catalog lookup finds item beyond 500 rows.
	matched := subAdapter.findMatchingEmbyItem(model.Subscription{
		Title:     "ZZZZ Deep Catalog Film",
		MediaType: model.MediaTypeMovie,
		Year:      "2025",
		TMDBID:    "777888",
	})
	if matched == nil || matched.ID != "deep-movie-551" {
		t.Fatalf("expected uncapped lookup to find deep-movie-551, got %+v", matched)
	}

	// 2. Emby-free poster resolution fetches local VelaCinema poster directly!
	subID, err := app.subSvc.AddOrUpdate(&model.Subscription{
		Title:     "Dune Part Two",
		Year:      "2024",
		MediaType: model.MediaTypeMovie,
		State:     "active",
	})
	if err != nil {
		t.Fatalf("AddOrUpdate sub: %v", err)
	}
	data, ct, _, err := subAdapter.ResolveSubscriptionPoster(context.Background(), subID)
	if err != nil || !bytes.Equal(data, posterBytes) || !strings.HasPrefix(ct, "image/") {
		t.Fatalf("expected Emby-free local VelaCinema poster resolved, len=%d ct=%q err=%v", len(data), ct, err)
	}
}

// TestBuildApplication_SpaceGuardAndMediaScanDashboardWiring verifies Area 1 P1-1 & Area 3 P0-2:
// - mediaSvc scan completion invokes srv.InvalidateDashboardCache() so dashboard immediately shows new items.
// - downloadMgr and brushEngine have spaceGuard wired so circuit-open mounts return HTTP 503.
func TestBuildApplication_SpaceGuardAndMediaScanDashboardWiring(t *testing.T) {
	dir := t.TempDir()
	moviesDir := filepath.Join(dir, "movies")
	dlDir := filepath.Join(dir, "downloads")
	if err := os.MkdirAll(moviesDir, 0o755); err != nil {
		t.Fatalf("mkdir movies: %v", err)
	}
	if err := os.MkdirAll(dlDir, 0o755); err != nil {
		t.Fatalf("mkdir downloads: %v", err)
	}

	cfgPath := filepath.Join(dir, "config.yaml")
	cfgMgr, err := config.NewManager(cfgPath)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	if _, err := cfgMgr.Modify(func(c *config.Config) error {
		c.Server.DataDir = dir
		c.QBittorrent.Enabled = false
		c.Emby.Enabled = false
		c.Organizer.MoviePath = moviesDir
		c.Organizer.TVPath = ""
		c.Organizer.AnimePath = ""
		c.Organizer.EducationPath = ""
		c.Organizer.UnknownPath = ""
		c.Media.Enabled = true
		c.Media.WriteNFO = false
		c.StorageGuard.Enabled = true
		c.StorageGuard.DryRun = false
		c.StorageGuard.TriggerPercent = 90
		c.StorageGuard.TargetPercent = 80
		c.StorageGuard.WatchPaths = []string{dlDir}
		c.QBittorrent.DownloadPlan.Movie.SavePath = dlDir
		c.Brush.DefaultSavePath = dlDir
		return nil
	}); err != nil {
		t.Fatalf("modify config: %v", err)
	}

	app, err := buildApplication(cfgPath)
	if err != nil {
		t.Fatalf("buildApplication: %v", err)
	}
	defer app.close()

	// 1. Prime dashboard cache with 0 movies.
	getDashMovies := func() int {
		rec := httptest.NewRecorder()
		app.httpServer.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/dashboard", nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("dashboard status=%d", rec.Code)
		}
		var env struct {
			Data struct {
				Media struct {
					MovieCount int `json:"movie_count"`
				} `json:"media"`
			} `json:"data"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil {
			t.Fatalf("decode dashboard: %v", err)
		}
		return env.Data.Media.MovieCount
	}
	if got := getDashMovies(); got != 0 {
		t.Fatalf("expected 0 movies initially, got %d", got)
	}

	// Write a movie and trigger a background scan directly on mediaSvc (NOT via HTTP handler).
	// SetOnScanComplete(srv.InvalidateDashboardCache) must bust the 3s dashboard cache!
	movieDir := filepath.Join(moviesDir, "Blade Runner 2049 (2017)")
	_ = os.MkdirAll(movieDir, 0o755)
	_ = os.WriteFile(filepath.Join(movieDir, "Blade Runner 2049 (2017).mp4"), bytes.Repeat([]byte("BR"), 128), 0o644)
	if _, err := app.mediaSvc.ScanAll(context.Background(), false); err != nil {
		t.Fatalf("ScanAll: %v", err)
	}
	if got := getDashMovies(); got != 1 {
		t.Fatalf("expected mediaSvc OnScanComplete callback to invalidate dashboard cache (movie_count=1), got %d", got)
	}

	// 2. Trip SpaceGuard circuit breaker on dlDir, verify POST /api/v1/qb/download returns HTTP 503!
	app.spaceGuard.SetStatFSFunc(func(path string) (storage.FSUsage, error) {
		return storage.FSUsage{
			TotalBytes:  1000,
			UsedBytes:   980,
			FreeBytes:   20,
			UsedPercent: 98.0,
			DeviceID:    77,
		}, nil
	})
	if _, err := app.spaceGuard.RunCleanup(context.Background(), "manual", false, true); err != nil {
		t.Fatalf("RunCleanup to trip circuit: %v", err)
	}
	if !app.spaceGuard.IsMountCircuitOpen(dlDir) {
		t.Fatalf("expected circuit open on %s after failed relief", dlDir)
	}

	recQB := httptest.NewRecorder()
	reqQB := httptest.NewRequest(http.MethodPost, "/api/v1/qb/download", strings.NewReader(`{"url":"magnet:?xt=urn:btih:1234","title":"Test","media_type":"movie"}`))
	reqQB.Header.Set("Content-Type", "application/json")
	app.httpServer.Handler().ServeHTTP(recQB, reqQB)
	if recQB.Code != http.StatusServiceUnavailable || !strings.Contains(recQB.Body.String(), "熔断保护") {
		t.Fatalf("expected HTTP 503 circuit breaker on /api/v1/qb/download, got %d: %s", recQB.Code, recQB.Body.String())
	}

	// Also verify brush task run returns HTTP 503 when circuit is open!
	taskID, err := app.brushEngine.SaveTask(&model.BrushTask{
		Name:       "CircuitBrush",
		SourceType: "mteam_large_pack",
		SavePath:   dlDir,
		State:      "Y",
	})
	if err != nil {
		t.Fatalf("SaveTask: %v", err)
	}
	recBrush := httptest.NewRecorder()
	app.httpServer.Handler().ServeHTTP(recBrush, httptest.NewRequest(http.MethodPost, fmt.Sprintf("/api/v1/brush/tasks/%d/run", taskID), nil))
	if recBrush.Code != http.StatusServiceUnavailable || !strings.Contains(recBrush.Body.String(), "熔断保护") {
		t.Fatalf("expected HTTP 503 circuit breaker on brush run, got %d: %s", recBrush.Code, recBrush.Body.String())
	}
}

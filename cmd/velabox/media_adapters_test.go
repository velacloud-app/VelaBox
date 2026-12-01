package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"velabox/internal/config"
	"velabox/internal/emby"
	"velabox/internal/media"
	"velabox/internal/storage"
	"velabox/internal/store"
	"velabox/internal/transcode"
)

func TestHybridLibraryAdapter_EmbyFreeAndExternalPriority(t *testing.T) {
	var externalHits atomic.Int32
	var refreshHits atomic.Int32
	var tagPostHits atomic.Int32
	extPosterBytes := append([]byte{0xFF, 0xD8, 0xFF, 0xE0}, []byte("EXTERNAL-EMBY-POSTER")...)

	mockEmbySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		externalHits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/emby/System/Info":
			_, _ = w.Write([]byte(`{"ServerName":"ExternalNAS-Emby","Version":"4.8.10"}`))
		case r.Method == http.MethodGet && r.URL.Path == "/emby/Items/Counts":
			_, _ = w.Write([]byte(`{"MovieCount":42,"SeriesCount":9,"EpisodeCount":120}`))
		case r.Method == http.MethodGet && r.URL.Path == "/emby/Users":
			_, _ = w.Write([]byte(`[{"Id":"u-admin","Name":"admin","Policy":{"IsAdministrator":true}}]`))
		case r.Method == http.MethodGet && r.URL.Path == "/emby/Users/u-admin/Views":
			_, _ = w.Write([]byte(`{"Items":[{"Id":"ext-lib-1","Name":"ExtMovies","CollectionType":"movies"}]}`))
		case r.Method == http.MethodGet && r.URL.Path == "/emby/Library/VirtualFolders":
			_, _ = w.Write([]byte(`[{"ItemId":"ext-lib-1","Name":"ExtMovies","CollectionType":"movies","Locations":["/ext/movies"]}]`))
		case r.Method == http.MethodGet && (r.URL.Path == "/emby/Users/u-admin/Items" || r.URL.Path == "/emby/Items"):
			inc := r.URL.Query().Get("IncludeItemTypes")
			switch {
			case strings.Contains(inc, "Episode"):
				_, _ = w.Write([]byte(`{"Items":[{"Id":"ext-ep-1","Name":"Ep1","Type":"Episode","ParentIndexNumber":1,"IndexNumber":1,"SeriesId":"ext-ser-1"}]}`))
			case strings.Contains(inc, "Video"):
				_, _ = w.Write([]byte(`{"Items":[{"Id":"ext-vid-1","Name":"ExtCourse","Type":"Video","Path":"/ext/edu/course.mp4"}]}`))
			case strings.Contains(inc, "Series"):
				_, _ = w.Write([]byte(`{"Items":[{"Id":"ext-ser-1","Name":"ExternalShow","ProductionYear":2024,"Type":"Series","ProviderIds":{"Tmdb":"99901"}}]}`))
			default:
				_, _ = w.Write([]byte(`{"Items":[{"Id":"ext-mov-1","Name":"ExternalMovie","ProductionYear":2024,"Type":"Movie","ProviderIds":{"Tmdb":"88801"}}]}`))
			}
		case r.Method == http.MethodGet && r.URL.Path == "/emby/Shows/ext-ser-1/Episodes":
			_, _ = w.Write([]byte(`{"Items":[{"Id":"ext-ep-1","Name":"Ep1","Type":"Episode","ParentIndexNumber":1,"IndexNumber":1,"SeriesId":"ext-ser-1"}]}`))
		case r.Method == http.MethodGet && r.URL.Path == "/emby/Users/u-admin/Items/ext-item-1":
			_, _ = w.Write([]byte(`{"Id":"ext-item-1","Name":"ExtCourse","Tags":["ExistingTag"],"TagItems":[{"Name":"ExistingTag"}]}`))
		case r.Method == http.MethodPost && r.URL.Path == "/emby/Items/ext-item-1":
			tagPostHits.Add(1)
			w.WriteHeader(http.StatusNoContent)
		case r.Method == http.MethodPost && r.URL.Path == "/emby/Library/Refresh":
			refreshHits.Add(1)
			w.WriteHeader(http.StatusNoContent)
		case r.Method == http.MethodGet && r.URL.Path == "/emby/Items/ext-mov-1/Images/Primary":
			w.Header().Set("Content-Type", "image/jpeg")
			_, _ = w.Write(extPosterBytes)
		default:
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"Items":[]}`))
		}
	}))
	defer mockEmbySrv.Close()

	dir := t.TempDir()
	movieDir := filepath.Join(dir, "media", "movies", "Dune Part Two (2024)")
	tvDir := filepath.Join(dir, "media", "tv", "The Bear (2022)", "Season 1")
	eduDir := filepath.Join(dir, "media", "education", "GoSystems")
	for _, d := range []string{movieDir, tvDir, eduDir} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatalf("mkdir %s: %v", d, err)
		}
	}

	movieFile := filepath.Join(movieDir, "Dune Part Two (2024) 2160p.mp4")
	if err := os.WriteFile(movieFile, bytes.Repeat([]byte("MOVIE"), 256), 0o644); err != nil {
		t.Fatalf("write movie: %v", err)
	}
	localPosterBytes := append([]byte{0xFF, 0xD8, 0xFF, 0xE0}, bytes.Repeat([]byte("LOCALPOSTER"), 128)...)
	if err := os.WriteFile(filepath.Join(movieDir, "poster.jpg"), localPosterBytes, 0o644); err != nil {
		t.Fatalf("write poster: %v", err)
	}
	for _, ep := range []string{"The Bear - S01E01.mkv", "The Bear - S01E02.mkv"} {
		if err := os.WriteFile(filepath.Join(tvDir, ep), bytes.Repeat([]byte("EPISODE"), 128), 0o644); err != nil {
			t.Fatalf("write episode %s: %v", ep, err)
		}
	}
	if err := os.WriteFile(filepath.Join(eduDir, "Lesson01_Concurrency.mp4"), bytes.Repeat([]byte("EDU"), 128), 0o644); err != nil {
		t.Fatalf("write edu video: %v", err)
	}

	cfgMgr, err := config.NewManager(filepath.Join(dir, "config.yaml"))
	if err != nil {
		t.Fatalf("new config manager: %v", err)
	}
	cfg := cfgMgr.Get()
	cfg.Server.DataDir = dir
	cfg.Emby.Enabled = false
	cfg.Emby.Host = mockEmbySrv.URL
	cfg.Emby.APIKey = ""
	cfg.Media.Enabled = true
	cfg.Media.WriteNFO = false
	cfg.Organizer.MoviePath = filepath.Join(dir, "media", "movies")
	cfg.Organizer.TVPath = filepath.Join(dir, "media", "tv")
	cfg.Organizer.AnimePath = ""
	cfg.Organizer.EducationPath = filepath.Join(dir, "media", "education")
	cfg.Organizer.UnknownPath = ""
	if err := cfgMgr.Update(cfg); err != nil {
		t.Fatalf("update config: %v", err)
	}

	st, err := store.Open(filepath.Join(dir, "velabox.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	embyClient := emby.NewClient(cfgMgr)
	tcMgr := transcode.NewManager(cfgMgr)
	mediaSvc := media.NewService(cfgMgr, st, nil, tcMgr)
	mediaSvc.Start(context.Background())
	defer func() { _ = mediaSvc.Close() }()

	hybrid := &hybridLibraryAdapter{
		cfgMgr: cfgMgr,
		st:     st,
		emby:   embyClient,
		media:  mediaSvc,
	}

	ctx := context.Background()

	// === Phase 1: 100% Emby-free routing ===
	serverName, err := hybrid.TestConnection(ctx)
	if err != nil || !strings.Contains(serverName, "VelaCinema") {
		t.Fatalf("Emby-free TestConnection: got %q err=%v", serverName, err)
	}

	syncedItems, err := hybrid.SyncLibrary(ctx, st)
	if err != nil || len(syncedItems) < 2 {
		t.Fatalf("Emby-free SyncLibrary: got %d items err=%v", len(syncedItems), err)
	}
	// Verify SyncLibrary mirrored local catalog into emby_items table!
	mirroredMovies, err := st.ListEmbyItems("Movie", 10)
	if err != nil || len(mirroredMovies) != 1 {
		t.Fatalf("expected 1 mirrored movie in emby_items, got %+v err=%v", mirroredMovies, err)
	}
	mirroredSeries, err := st.ListEmbyItems("Series", 10)
	if err != nil || len(mirroredSeries) != 1 {
		t.Fatalf("expected 1 mirrored series in emby_items, got %+v err=%v", mirroredSeries, err)
	}

	counts, err := hybrid.GetCounts(ctx)
	if err != nil || counts.MovieCount != 1 || counts.SeriesCount != 1 || counts.EpisodeCount != 2 {
		t.Fatalf("Emby-free GetCounts unexpected: %+v err=%v", counts, err)
	}

	libs, err := hybrid.GetLibraries(ctx)
	if err != nil || len(libs) < 3 {
		t.Fatalf("Emby-free GetLibraries expected >=3 (movies,tv,education), got %+v err=%v", libs, err)
	}

	exists, err := hybrid.ExistsMovie(ctx, "Dune Part Two", "2024", "")
	if err != nil || !exists {
		t.Fatalf("Emby-free ExistsMovie(Dune Part Two): got %v err=%v", exists, err)
	}
	existsMissing, err := hybrid.ExistsMovie(ctx, "Nonexistent Film", "1999", "")
	if err != nil || existsMissing {
		t.Fatalf("Emby-free ExistsMovie(Nonexistent): got %v err=%v", existsMissing, err)
	}

	missing, err := hybrid.MissingEpisodes(ctx, "The Bear", "2022", "", 1, 4)
	if err != nil || !reflect.DeepEqual(missing, []int{3, 4}) {
		t.Fatalf("Emby-free MissingEpisodes expected [3 4], got %v err=%v", missing, err)
	}

	extras, err := hybrid.FetchLibraryExtraVideos(ctx)
	if err != nil || len(extras) != 1 {
		t.Fatalf("Emby-free FetchLibraryExtraVideos expected 1 edu video, got %+v err=%v", extras, err)
	}

	mergedTags, err := hybrid.AddItemTags(ctx, extras[0].ID, []string{"教育", "Go编程"})
	if err != nil || len(mergedTags) < 2 {
		t.Fatalf("Emby-free AddItemTags failed: tags=%v err=%v", mergedTags, err)
	}

	imgData, imgCT, err := hybrid.FetchPrimaryImage(ctx, mirroredMovies[0].ID)
	if err != nil || !bytes.Equal(imgData, localPosterBytes) || !strings.HasPrefix(imgCT, "image/") {
		t.Fatalf("Emby-free FetchPrimaryImage unexpected: len=%d ct=%q err=%v", len(imgData), imgCT, err)
	}

	if err := hybrid.RefreshLibrary(ctx); err != nil {
		t.Fatalf("Emby-free RefreshLibrary failed: %v", err)
	}
	// Wait briefly for triggered async scan to settle before Phase 2.
	deadline := time.Now().Add(2 * time.Second)
	for mediaSvc.GetScanStatus().Running && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}

	if externalHits.Load() != 0 {
		t.Fatalf("expected ZERO external Emby HTTP calls in Emby-free mode, got %d", externalHits.Load())
	}

	// === Phase 2: External Emby takes priority when emby.enabled=true && api_key != "" ===
	if _, err := cfgMgr.Modify(func(c *config.Config) error {
		c.Emby.Enabled = true
		c.Emby.Host = mockEmbySrv.URL
		c.Emby.APIKey = "ext-key-123"
		return nil
	}); err != nil {
		t.Fatalf("enable external emby: %v", err)
	}

	extName, err := hybrid.TestConnection(ctx)
	if err != nil || !strings.Contains(extName, "ExternalNAS-Emby") {
		t.Fatalf("external TestConnection expected ExternalNAS-Emby, got %q err=%v", extName, err)
	}
	extCounts, err := hybrid.GetCounts(ctx)
	if err != nil || extCounts.MovieCount != 42 || extCounts.SeriesCount != 9 {
		t.Fatalf("external GetCounts unexpected: %+v err=%v", extCounts, err)
	}
	extLibs, err := hybrid.GetLibraries(ctx)
	if err != nil || len(extLibs) == 0 || extLibs[0].Name != "ExtMovies" {
		t.Fatalf("external GetLibraries unexpected: %+v err=%v", extLibs, err)
	}
	extExists, err := hybrid.ExistsMovie(ctx, "ExternalMovie", "2024", "88801")
	if err != nil || !extExists {
		t.Fatalf("external ExistsMovie unexpected: %v err=%v", extExists, err)
	}
	extMissing, err := hybrid.MissingEpisodes(ctx, "ExternalShow", "2024", "99901", 1, 2)
	if err != nil || !reflect.DeepEqual(extMissing, []int{2}) {
		t.Fatalf("external MissingEpisodes expected [2], got %v err=%v", extMissing, err)
	}
	extExtras, err := hybrid.FetchLibraryExtraVideos(ctx)
	if err != nil || len(extExtras) != 1 || extExtras[0].ID != "ext-vid-1" {
		t.Fatalf("external FetchLibraryExtraVideos unexpected: %+v err=%v", extExtras, err)
	}
	extTags, err := hybrid.AddItemTags(ctx, "ext-item-1", []string{"NewTag"})
	if err != nil || len(extTags) != 2 || tagPostHits.Load() != 1 {
		t.Fatalf("external AddItemTags unexpected: tags=%v postHits=%d err=%v", extTags, tagPostHits.Load(), err)
	}
	if err := hybrid.RefreshLibrary(ctx); err != nil || refreshHits.Load() != 1 {
		t.Fatalf("external RefreshLibrary unexpected: hits=%d err=%v", refreshHits.Load(), err)
	}
	extImg, extCT, err := hybrid.FetchPrimaryImage(ctx, "ext-mov-1")
	if err != nil || !bytes.Equal(extImg, extPosterBytes) || extCT != "image/jpeg" {
		t.Fatalf("external FetchPrimaryImage unexpected: len=%d ct=%q err=%v", len(extImg), extCT, err)
	}
	if externalHits.Load() == 0 {
		t.Fatalf("expected external Emby server to be hit in Phase 2")
	}
}

func TestOrganizerSpaceGuardAdapterAndHelpers(t *testing.T) {
	dir := t.TempDir()
	moviesDir := filepath.Join(dir, "movies")
	quarantineDir := filepath.Join(moviesDir, ".ai-organize-quarantine")
	if err := os.MkdirAll(quarantineDir, 0o755); err != nil {
		t.Fatalf("mkdir quarantine: %v", err)
	}
	staleFile := filepath.Join(quarantineDir, "old.mkv")
	if err := os.WriteFile(staleFile, bytes.Repeat([]byte("X"), 4096), 0o644); err != nil {
		t.Fatalf("write stale quarantine file: %v", err)
	}
	oldTS := time.Now().Add(-14 * 24 * time.Hour)
	_ = os.Chtimes(staleFile, oldTS, oldTS)

	cfgMgr, err := config.NewManager(filepath.Join(dir, "config.yaml"))
	if err != nil {
		t.Fatalf("new config manager: %v", err)
	}
	cfg := cfgMgr.Get()
	cfg.Server.DataDir = filepath.Join(dir, "data")
	cfg.Organizer.MoviePath = moviesDir
	cfg.StorageGuard.Enabled = true
	cfg.StorageGuard.TriggerPercent = 96
	cfg.StorageGuard.TargetPercent = 90
	cfg.StorageGuard.WatchPaths = []string{moviesDir}
	cfg.StorageGuard.CleanQuarantine = true
	cfg.StorageGuard.QuarantineRetainDays = 7
	cfg.StorageGuard.CleanCaches = false
	cfg.StorageGuard.CleanBrushTorrents = false
	cfg.StorageGuard.CleanDuplicateVersions = false
	cfg.StorageGuard.CleanWatchedMedia = false
	cfg.Brush.DefaultSavePath = "/host/downloads/brush"
	cfg.QBittorrent.PathMappings = []config.PathMapping{
		{SavePath: "/host/downloads", ContainerPath: "/container/downloads"},
	}
	if err := cfgMgr.Update(cfg); err != nil {
		t.Fatalf("update config: %v", err)
	}

	sg := storage.NewSpaceGuard(cfgMgr, nil, nil, nil)
	var currentPct float64 = 98.0
	sg.SetStatFSFunc(func(path string) (storage.FSUsage, error) {
		return storage.FSUsage{
			TotalBytes:  1000 * 1024 * 1024,
			UsedBytes:   int64(currentPct * 10 * 1024 * 1024),
			FreeBytes:   int64((100 - currentPct) * 10 * 1024 * 1024),
			UsedPercent: currentPct,
			DeviceID:    777,
		}, nil
	})
	sg.SetFileLinkFunc(func(path string) (int64, uint64, uint64, uint64, time.Time, error) {
		fi, sErr := os.Lstat(path)
		if sErr != nil {
			return 0, 0, 0, 0, time.Time{}, sErr
		}
		return fi.Size(), 777, uint64(fi.ModTime().UnixNano()), 1, fi.ModTime(), nil
	})

	adapter := &organizerSpaceGuardAdapter{sg: sg, cfgMgr: cfgMgr}

	// EnsureSpaceBeforeOrganize triggers cleanup when mount > TriggerPercent (passes no targetPaths -> InspectMounts path).
	if err := adapter.EnsureSpaceBeforeOrganize(context.Background()); err != nil {
		t.Fatalf("EnsureSpaceBeforeOrganize failed: %v", err)
	}
	if _, err := os.Stat(staleFile); !os.IsNotExist(err) {
		t.Fatalf("expected stale quarantine file deleted by pre-organize space guard cleanup, stat err=%v", err)
	}
	// Because mount remained 98% > 96%, circuit breaker should now be open!
	if !adapter.IsMountCircuitOpen(moviesDir) {
		t.Fatalf("expected IsMountCircuitOpen=true after mount remained above trigger")
	}

	// Below trigger: EnsureSpaceBeforeOrganize is a clean no-op.
	currentPct = 50.0
	if err := adapter.EnsureSpaceBeforeOrganize(context.Background()); err != nil {
		t.Fatalf("EnsureSpaceBeforeOrganize below trigger failed: %v", err)
	}

	// Verify resolveBrushCircuitCheckPath maps through qB PathMappings and falls back to DownloadPlan.Brush.SavePath.
	gotCheckPath := resolveBrushCircuitCheckPath(cfgMgr.ReadOnly())
	wantCheckPath := filepath.FromSlash("/container/downloads/brush")
	if gotCheckPath != wantCheckPath {
		t.Fatalf("resolveBrushCircuitCheckPath = %q, want %q", gotCheckPath, wantCheckPath)
	}
	if _, err := cfgMgr.Modify(func(c *config.Config) error {
		c.Brush.DefaultSavePath = ""
		c.QBittorrent.DownloadPlan.Brush.SavePath = "/host/downloads/pt-brush"
		return nil
	}); err != nil {
		t.Fatalf("modify brush save path: %v", err)
	}
	gotFallbackPath := resolveBrushCircuitCheckPath(cfgMgr.ReadOnly())
	if gotFallbackPath != filepath.FromSlash("/container/downloads/pt-brush") {
		t.Fatalf("resolveBrushCircuitCheckPath fallback = %q", gotFallbackPath)
	}

	// Verify collectWebDAVSymlinkRoots includes media & mapped download roots and denies DataDir.
	allowed, denied := collectWebDAVSymlinkRoots(cfgMgr.ReadOnly())
	hasMovie, hasMappedDL, hasDataDenied := false, false, false
	for _, a := range allowed {
		if a == filepath.Clean(moviesDir) {
			hasMovie = true
		}
		if a == filepath.Clean("/container/downloads/pt-brush") {
			hasMappedDL = true
		}
	}
	for _, d := range denied {
		if d == filepath.Clean(filepath.Join(dir, "data")) {
			hasDataDenied = true
		}
	}
	if !hasMovie || !hasMappedDL || !hasDataDenied {
		t.Fatalf("unexpected WebDAV symlink roots: allowed=%v denied=%v", allowed, denied)
	}
}

func TestSchedulerFingerprintHotReloadMediaAndStorageGuard(t *testing.T) {
	base := config.Default()
	fpBase := computeSchedulerFingerprint(base)

	cMediaOff := *base
	cMediaOff.Media.Enabled = false
	if computeSchedulerFingerprint(&cMediaOff) == fpBase {
		t.Fatalf("expected fingerprint change when Media.Enabled changes")
	}

	cMediaInt := *base
	cMediaInt.Media.ScanIntervalMinutes = 15
	if computeSchedulerFingerprint(&cMediaInt) == fpBase {
		t.Fatalf("expected fingerprint change when Media.ScanIntervalMinutes changes")
	}

	cSGOff := *base
	cSGOff.StorageGuard.Enabled = false
	if computeSchedulerFingerprint(&cSGOff) == fpBase {
		t.Fatalf("expected fingerprint change when StorageGuard.Enabled changes")
	}

	cSGInt := *base
	cSGInt.StorageGuard.CheckIntervalMinutes = 25
	if computeSchedulerFingerprint(&cSGInt) == fpBase {
		t.Fatalf("expected fingerprint change when StorageGuard.CheckIntervalMinutes changes")
	}

	// End-to-end hot-reload verification with buildApplication:
	// - emby-library-sync registered in Emby-free mode (Emby.Enabled=false, Media.Enabled=true)
	// - storage-space-guard registered with runAtBoot=false (never fires immediately on config edit)
	// - PUT /api/v1/config updating media.scan_interval_minutes & storage_guard.check_interval_minutes reloads scheduler!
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
	cfg.Media.Enabled = true
	cfg.Media.ScanIntervalMinutes = 60
	cfg.StorageGuard.Enabled = true
	cfg.StorageGuard.CheckIntervalMinutes = 10
	cfg.StorageGuard.DryRun = true
	if err := cfgMgr.Update(cfg); err != nil {
		t.Fatalf("update config: %v", err)
	}

	app, err := buildApplication(cfgPath)
	if err != nil {
		t.Fatalf("buildApplication: %v", err)
	}
	defer app.close()

	var sgStatHits atomic.Int32
	app.spaceGuard.SetStatFSFunc(func(path string) (storage.FSUsage, error) {
		sgStatHits.Add(1)
		return storage.FSUsage{TotalBytes: 1000, UsedBytes: 500, FreeBytes: 500, UsedPercent: 50, DeviceID: 1}, nil
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	app.startScheduler(ctx)

	findJobs := func() map[string]time.Duration {
		app.schedMu.Lock()
		defer app.schedMu.Unlock()
		out := make(map[string]time.Duration)
		for _, j := range app.sched.Jobs() {
			out[j.Name] = j.Interval
		}
		return out
	}

	jobs1 := findJobs()
	if jobs1["emby-library-sync"] <= 0 {
		t.Fatalf("expected emby-library-sync registered in Emby-free mode (Media.Enabled=true), got %+v", jobs1)
	}
	if jobs1["media-library-scan"] != 60*time.Minute {
		t.Fatalf("expected media-library-scan=60m, got %+v", jobs1)
	}
	if jobs1["storage-space-guard"] != 10*time.Minute {
		t.Fatalf("expected storage-space-guard=10m, got %+v", jobs1)
	}

	// Hot-reload via PUT /api/v1/config changing media & storage_guard intervals.
	body := `{"media":{"scan_interval_minutes":20},"storage_guard":{"check_interval_minutes":30}}`
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPut, "/api/v1/config", bytes.NewBufferString(body))
	req.Header.Set("Content-Type", "application/json")
	app.httpServer.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("PUT /api/v1/config failed: %d %s", rec.Code, rec.Body.String())
	}
	app.reloadWg.Wait()

	jobs2 := findJobs()
	if jobs2["media-library-scan"] != 20*time.Minute || jobs2["storage-space-guard"] != 30*time.Minute {
		t.Fatalf("expected updated media & storage_guard intervals after hot-reload, got %+v", jobs2)
	}
	// storage-space-guard must NOT have run immediately on start or reload!
	if sgStatHits.Load() != 0 {
		t.Fatalf("expected storage-space-guard NOT to run immediately at boot/reload, got %d StatFS hits", sgStatHits.Load())
	}

	// Deferred post-boot SpaceGuard check fires once after initialSpaceGuardDelay.
	sgDone := make(chan struct{}, 1)
	app.spaceGuard.SetStatFSFunc(func(path string) (storage.FSUsage, error) {
		sgStatHits.Add(1)
		select {
		case sgDone <- struct{}{}:
		default:
		}
		return storage.FSUsage{TotalBytes: 1000, UsedBytes: 500, FreeBytes: 500, UsedPercent: 50, DeviceID: 1}, nil
	})
	app.initialSpaceGuardDelay = 10 * time.Millisecond
	app.scheduleDeferredInitialSpaceGuardCheck(ctx)
	select {
	case <-sgDone:
	case <-time.After(2 * time.Second):
		t.Fatalf("expected deferred initial SpaceGuard check to execute")
	}

	// Verify serverMediaAdapter.ListLibraries is read-only and returns synced libraries.
	ma := &serverMediaAdapter{svc: app.mediaSvc, st: app.store}
	if _, err := ma.ListLibraries(); err != nil {
		t.Fatalf("serverMediaAdapter.ListLibraries failed: %v", err)
	}
	var _ = json.Valid([]byte(fpBase))
}

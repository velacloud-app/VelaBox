package server

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"velabox/internal/config"
	"velabox/internal/media"
	"velabox/internal/model"
	"velabox/internal/storage"
	"velabox/internal/store"
	"velabox/internal/transcode"
	"velabox/internal/webdav"
)

// testMediaServiceAdapter bridges real *media.Service + *store.Store to server.MediaService.
type testMediaServiceAdapter struct {
	svc *media.Service
	st  *store.Store
}

func (a *testMediaServiceAdapter) GetHub(ctx context.Context, profileID string) (*model.MediaHubResponse, error) {
	return a.svc.GetHub(ctx, profileID)
}
func (a *testMediaServiceAdapter) Capabilities() model.MediaCapabilities {
	return a.svc.Capabilities()
}
func (a *testMediaServiceAdapter) RefreshCapabilities() model.MediaCapabilities {
	return a.svc.RefreshCapabilities()
}
func (a *testMediaServiceAdapter) ListLibraries() ([]model.MediaLibrary, error) {
	return a.st.ListMediaLibraries()
}
func (a *testMediaServiceAdapter) QueryItems(q store.MediaItemQuery) ([]model.MediaItem, int, error) {
	return a.svc.QueryItems(q)
}
func (a *testMediaServiceAdapter) GetDetail(ctx context.Context, itemID, profileID, baseURL string) (*model.MediaDetailResponse, error) {
	return a.svc.GetDetail(ctx, itemID, profileID, baseURL)
}
func (a *testMediaServiceAdapter) BuildPlayInfo(ctx context.Context, itemID, fileID, profileID, baseURL string) (*model.MediaPlayInfo, error) {
	return a.svc.BuildPlayInfo(ctx, itemID, fileID, profileID, baseURL)
}
func (a *testMediaServiceAdapter) BuildVelaPlayQueue(ctx context.Context, itemID, profileID, baseURL string) (*model.VelaPlayQueueResponse, error) {
	return a.svc.BuildVelaPlayQueue(ctx, itemID, profileID, baseURL)
}
func (a *testMediaServiceAdapter) SetWatchFlags(profileID, itemID string, watched, favorited, inWatchlist, keepForever *bool) (*model.MediaWatchState, error) {
	return a.svc.SetWatchFlags(profileID, itemID, watched, favorited, inWatchlist, keepForever)
}
func (a *testMediaServiceAdapter) SaveMarker(itemID, kind string, startMS, endMS int64, applyToSeries bool) ([]model.MediaMarker, error) {
	return a.svc.SaveMarker(itemID, kind, startMS, endMS, applyToSeries)
}
func (a *testMediaServiceAdapter) HydrateItem(ctx context.Context, itemID string) (*model.MediaItem, error) {
	return a.svc.HydrateItem(ctx, itemID)
}
func (a *testMediaServiceAdapter) RecordProgress(profileID, itemID, fileID string, positionMS, durationMS int64, event string) (*model.MediaWatchState, error) {
	return a.svc.RecordProgress(profileID, itemID, fileID, positionMS, durationMS, event)
}
func (a *testMediaServiceAdapter) ScanAll(ctx context.Context, hydrate bool) (model.MediaScanStatus, error) {
	return a.svc.ScanAll(ctx, hydrate)
}
func (a *testMediaServiceAdapter) ScanAllWithOptions(ctx context.Context, hydrate, force bool) (model.MediaScanStatus, error) {
	return a.svc.ScanAllWithOptions(ctx, hydrate, force)
}
func (a *testMediaServiceAdapter) StartScanAsync(hydrate bool) (model.MediaScanStatus, error) {
	return a.svc.StartScanAsync(hydrate)
}
func (a *testMediaServiceAdapter) StartScanAsyncWithOptions(hydrate, force bool) (model.MediaScanStatus, error) {
	return a.svc.StartScanAsyncWithOptions(hydrate, force)
}
func (a *testMediaServiceAdapter) ReconcileDisk(ctx context.Context, triggerScanOnNew bool) (model.MediaReconcileResult, error) {
	return a.svc.ReconcileDisk(ctx, triggerScanOnNew)
}
func (a *testMediaServiceAdapter) ListEmbyUsers(ctx context.Context) ([]model.EmbyUserInfo, error) {
	return a.svc.ListEmbyUsers(ctx)
}
func (a *testMediaServiceAdapter) SyncEmbyWatchHistory(ctx context.Context, embyUserID, profileID string) (*model.EmbyWatchSyncResult, error) {
	return a.svc.SyncEmbyWatchHistory(ctx, embyUserID, profileID)
}
func (a *testMediaServiceAdapter) GetScanStatus() model.MediaScanStatus {
	return a.svc.GetScanStatus()
}
func (a *testMediaServiceAdapter) ListProfiles() ([]model.MediaProfile, error) {
	return a.svc.ListProfiles()
}
func (a *testMediaServiceAdapter) SaveProfile(p *model.MediaProfile) error {
	saved, err := a.svc.SaveProfile(p)
	if err != nil {
		return err
	}
	if saved != nil && p != nil {
		*p = *saved
	}
	return nil
}
func (a *testMediaServiceAdapter) DeleteProfile(id string) error {
	return a.svc.DeleteProfile(id)
}
func (a *testMediaServiceAdapter) ListCollections(profileID string) ([]model.MediaCollection, error) {
	return a.svc.ListCollections(profileID)
}
func (a *testMediaServiceAdapter) GetCollection(id, profileID string) (*model.MediaCollection, error) {
	return a.svc.GetCollection(id, profileID)
}
func (a *testMediaServiceAdapter) SaveCollection(c *model.MediaCollection, itemIDs []string) (*model.MediaCollection, error) {
	return a.svc.SaveCollection(c, itemIDs)
}
func (a *testMediaServiceAdapter) AddItemToCollection(collectionID, itemID string) error {
	return a.svc.AddItemToCollection(collectionID, itemID)
}
func (a *testMediaServiceAdapter) DeleteCollection(id string) error {
	return a.svc.DeleteCollection(id)
}
func (a *testMediaServiceAdapter) GetStats(profileID string) (model.MediaStats, error) {
	if profileID == "" {
		profileID = "default"
	}
	return a.st.GetMediaStats(profileID)
}
func (a *testMediaServiceAdapter) VerifyStreamToken(token, fileID string) (string, bool) {
	return a.svc.VerifyStreamToken(token, fileID)
}
func (a *testMediaServiceAdapter) VerifyScopeToken(token, scope, id string) bool {
	return a.svc.VerifyScopeToken(token, scope, id)
}
func (a *testMediaServiceAdapter) SignScopeToken(scope, id string) string {
	return a.svc.SignScopeToken(scope, id)
}
func (a *testMediaServiceAdapter) SessionBelongsToFile(sessionID, fileID string) bool {
	return a.svc.SessionBelongsToFile(sessionID, fileID)
}
func (a *testMediaServiceAdapter) FileBelongsToItem(fileID, itemID string) bool {
	return a.svc.FileBelongsToItem(fileID, itemID)
}
func (a *testMediaServiceAdapter) VerifySubtitleStreamToken(token, subID string) bool {
	sub, err := a.st.GetMediaSubtitle(subID)
	if err != nil || sub == nil || sub.FileID == "" {
		return false
	}
	_, ok := a.svc.VerifyStreamToken(token, sub.FileID)
	return ok
}
func (a *testMediaServiceAdapter) ServeDirectStream(w http.ResponseWriter, r *http.Request, fileID string) {
	a.svc.ServeDirectStream(w, r, fileID)
}
func (a *testMediaServiceAdapter) ServeRemuxStream(w http.ResponseWriter, r *http.Request, fileID string, audioIndex int, startSec float64) {
	a.svc.ServeRemuxStream(w, r, fileID, audioIndex, startSec)
}
func (a *testMediaServiceAdapter) ServeHLSPlaylist(w http.ResponseWriter, r *http.Request, fileID string, audioIndex int, token string) {
	a.svc.ServeHLSPlaylist(w, r, fileID, audioIndex, token)
}
func (a *testMediaServiceAdapter) ServeHLSSegment(w http.ResponseWriter, r *http.Request, sessionID, filename string) {
	a.svc.ServeHLSSegment(w, r, sessionID, filename)
}
func (a *testMediaServiceAdapter) ServeSubtitleVTT(w http.ResponseWriter, r *http.Request, subID string, offsetMS int64) {
	a.svc.ServeSubtitleVTT(w, r, subID, offsetMS)
}
func (a *testMediaServiceAdapter) ServeSubtitleRaw(w http.ResponseWriter, r *http.Request, subID string) {
	a.svc.ServeSubtitleRaw(w, r, subID)
}
func (a *testMediaServiceAdapter) ServeArtwork(w http.ResponseWriter, r *http.Request, itemID, kind, size string) {
	a.svc.ServeArtwork(w, r, itemID, kind, size)
}
func (a *testMediaServiceAdapter) ServeM3UPlaylist(w http.ResponseWriter, r *http.Request, itemID, fileID, baseURL, profileID string) {
	a.svc.ServeM3UPlaylist(w, r, itemID, fileID, baseURL, profileID)
}

var (
	_ MediaService                     = (*testMediaServiceAdapter)(nil)
	_ MediaCapabilitiesRefresher       = (*testMediaServiceAdapter)(nil)
	_ MediaSecurityService             = (*testMediaServiceAdapter)(nil)
	_ MediaSubtitleStreamTokenVerifier = (*testMediaServiceAdapter)(nil)
)

type mediaStorageTestEnv struct {
	dir           string
	movieFile     string
	moviePayload  []byte
	subFile       string
	posterFile    string
	quarantineDir string
	cfgMgr        *config.Manager
	st            *store.Store
	mediaSvc      *media.Service
	spaceGuard    *storage.SpaceGuard
	srv           *Server
}

func newMediaStorageTestEnv(t *testing.T, apiKey string) *mediaStorageTestEnv {
	t.Helper()
	dir := t.TempDir()
	moviesDir := filepath.Join(dir, "media", "movies")
	tvDir := filepath.Join(dir, "media", "tv")
	movieDir := filepath.Join(moviesDir, "Dune Part Two (2024)")
	epDir := filepath.Join(tvDir, "The Bear (2022)", "Season 1")
	quarantineDir := filepath.Join(moviesDir, ".ai-organize-quarantine")

	for _, d := range []string{movieDir, epDir, quarantineDir} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatalf("mkdir %s: %v", d, err)
		}
	}

	// Build a >= 4 KiB MP4-like test file (compressible pattern so gzip would trigger if not bypassed).
	moviePayload := bytes.Repeat([]byte("VELABOX-MP4-FRAME-DATA-0123456789abcdef"), 160) // 6240 bytes
	copy(moviePayload[4:12], []byte("ftypisom"))
	movieFile := filepath.Join(movieDir, "Dune Part Two (2024) 2160p.mp4")
	if err := os.WriteFile(movieFile, moviePayload, 0o644); err != nil {
		t.Fatalf("write movie file: %v", err)
	}

	// Write sidecar SRT subtitle.
	subContent := "1\n00:00:01,500 --> 00:00:04,250\n你好，沙丘。\n\n2\n00:00:05,000 --> 00:00:08,000\nWelcome to Arrakis.\n"
	subFile := filepath.Join(movieDir, "Dune Part Two (2024) 2160p.zh.srt")
	if err := os.WriteFile(subFile, []byte(subContent), 0o644); err != nil {
		t.Fatalf("write subtitle file: %v", err)
	}

	// Write sidecar poster image (> 2 KiB JPEG-like bytes).
	posterData := append([]byte{0xFF, 0xD8, 0xFF, 0xE0}, bytes.Repeat([]byte("JPEGART"), 400)...)
	posterFile := filepath.Join(movieDir, "poster.jpg")
	if err := os.WriteFile(posterFile, posterData, 0o644); err != nil {
		t.Fatalf("write poster file: %v", err)
	}

	// Write a TV episode for multi-item pagination & series tests.
	epFile := filepath.Join(epDir, "The Bear - S01E01.mkv")
	if err := os.WriteFile(epFile, bytes.Repeat([]byte("MKV-DATA"), 300), 0o644); err != nil {
		t.Fatalf("write episode file: %v", err)
	}

	// Write an expired quarantine file for SpaceGuard cleanup tests.
	oldQFile := filepath.Join(quarantineDir, "stale-leftover.mkv")
	if err := os.WriteFile(oldQFile, bytes.Repeat([]byte("Q"), 8192), 0o644); err != nil {
		t.Fatalf("write quarantine file: %v", err)
	}
	oldTime := time.Now().Add(-15 * 24 * time.Hour)
	if err := os.Chtimes(oldQFile, oldTime, oldTime); err != nil {
		t.Fatalf("chtimes quarantine file: %v", err)
	}

	cfgPath := filepath.Join(dir, "config.yaml")
	cfgMgr, err := config.NewManager(cfgPath)
	if err != nil {
		t.Fatalf("new config manager: %v", err)
	}
	cfg := cfgMgr.Get()
	cfg.Server.DataDir = dir
	cfg.Server.APIKey = apiKey
	cfg.Organizer.MoviePath = moviesDir
	cfg.Organizer.TVPath = tvDir
	cfg.Organizer.AnimePath = ""
	cfg.Organizer.EducationPath = ""
	cfg.Organizer.UnknownPath = ""
	cfg.Media.Enabled = true
	cfg.Media.WebDAVEnabled = true
	cfg.Media.WebDAVUsername = "davuser"
	cfg.Media.WebDAVPassword = "davpassword"
	cfg.Media.WriteNFO = false
	cfg.StorageGuard.Enabled = true
	cfg.StorageGuard.TriggerPercent = 96
	cfg.StorageGuard.TargetPercent = 90
	cfg.StorageGuard.WarnPercent = 90
	cfg.StorageGuard.WatchPaths = []string{moviesDir}
	cfg.StorageGuard.CleanQuarantine = true
	cfg.StorageGuard.QuarantineRetainDays = 7
	cfg.StorageGuard.CleanCaches = false
	cfg.StorageGuard.CleanBrushTorrents = false
	cfg.StorageGuard.CleanDuplicateVersions = false
	cfg.StorageGuard.CleanWatchedMedia = false
	if err := cfgMgr.Update(cfg); err != nil {
		t.Fatalf("update config: %v", err)
	}

	st, err := store.Open(filepath.Join(dir, "velabox.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}

	tcMgr := transcode.NewManager(cfgMgr)
	mediaSvc := media.NewService(cfgMgr, st, nil, tcMgr)
	_, _ = mediaSvc.SyncConfiguredLibraries()
	mediaSvc.Start(context.Background())

	davHandler := webdav.NewHandler(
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
		webdav.WithStreamHook(webdav.ActiveStreamHook{
			OnStreamStart: mediaSvc.AcquireStream,
			OnStreamEnd:   mediaSvc.ReleaseStream,
		}),
	)

	sg := storage.NewSpaceGuard(cfgMgr, st, nil, mediaSvc)
	// Deterministic StatFS reporting 97.5% used on the test mount.
	sg.SetStatFSFunc(func(path string) (storage.FSUsage, error) {
		return storage.FSUsage{
			TotalBytes:  1000 * 1024 * 1024,
			UsedBytes:   975 * 1024 * 1024,
			FreeBytes:   25 * 1024 * 1024,
			UsedPercent: 97.5,
			DeviceID:    4242,
		}, nil
	})
	sg.SetFileLinkFunc(func(path string) (int64, uint64, uint64, uint64, time.Time, error) {
		fi, statErr := os.Lstat(path)
		if statErr != nil {
			return 0, 0, 0, 0, time.Time{}, statErr
		}
		return fi.Size(), 4242, uint64(fi.ModTime().UnixNano()), 1, fi.ModTime(), nil
	})

	srv := New(cfgMgr, Dependencies{
		Media:        &testMediaServiceAdapter{svc: mediaSvc, st: st},
		WebDAV:       davHandler,
		StorageGuard: sg,
		Version:      "test-velacinema",
	})

	t.Cleanup(func() {
		_ = mediaSvc.Close()
		_ = st.Close()
	})

	return &mediaStorageTestEnv{
		dir:           dir,
		movieFile:     movieFile,
		moviePayload:  moviePayload,
		subFile:       subFile,
		posterFile:    posterFile,
		quarantineDir: quarantineDir,
		cfgMgr:        cfgMgr,
		st:            st,
		mediaSvc:      mediaSvc,
		spaceGuard:    sg,
		srv:           srv,
	}
}

func TestMediaAPIEndpointsEndToEnd(t *testing.T) {
	env := newMediaStorageTestEnv(t, "")
	h := env.srv.Handler()

	// 1. Scan library synchronously (explicit async=false; omitted async defaults to true)
	rec := doReq(t, h, http.MethodPost, "/api/v1/media/scan?async=false&hydrate=false&force=true", nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /api/v1/media/scan failed: %d %s", rec.Code, rec.Body.String())
	}
	var scanEnv struct {
		Code int                   `json:"code"`
		Data model.MediaScanStatus `json:"data"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &scanEnv); err != nil {
		t.Fatalf("decode scan status: %v", err)
	}
	if scanEnv.Data.ScannedFiles < 2 || scanEnv.Data.AddedItems < 2 {
		t.Fatalf("expected >=2 scanned files and items, got %+v", scanEnv.Data)
	}

	// 2. Scan status & capabilities & libraries
	rec = doReq(t, h, http.MethodGet, "/api/v1/media/scan/status", nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/media/scan/status failed: %d", rec.Code)
	}
	rec = doReq(t, h, http.MethodGet, "/api/v1/media/capabilities", nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/media/capabilities failed: %d", rec.Code)
	}
	var capEnv struct {
		Data model.MediaCapabilities `json:"data"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &capEnv)
	if !capEnv.Data.WebDAVEnabled {
		t.Fatalf("expected webdav_enabled=true, got %+v", capEnv.Data)
	}

	rec = doReq(t, h, http.MethodGet, "/api/v1/media/libraries", nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/media/libraries failed: %d", rec.Code)
	}
	var libEnv struct {
		Data []model.MediaLibrary `json:"data"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &libEnv)
	if len(libEnv.Data) < 2 {
		t.Fatalf("expected >=2 libraries (movies, tv), got %+v", libEnv.Data)
	}

	// 3. Hub endpoint
	rec = doReq(t, h, http.MethodGet, "/api/v1/media/hub?profile_id=default", nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/media/hub failed: %d %s", rec.Code, rec.Body.String())
	}
	var hubEnv struct {
		Data model.MediaHubResponse `json:"data"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &hubEnv); err != nil {
		t.Fatalf("decode hub: %v", err)
	}
	if hubEnv.Data.Stats.MovieCount != 1 || hubEnv.Data.Stats.SeriesCount != 1 {
		t.Fatalf("unexpected hub stats: %+v", hubEnv.Data.Stats)
	}
	if len(hubEnv.Data.Collections) < 4 {
		t.Fatalf("expected 4 built-in smart collections in hub, got %d", len(hubEnv.Data.Collections))
	}

	// 4. Paginated items list + filters
	rec = doReq(t, h, http.MethodGet, "/api/v1/media/items?page=1&page_size=1&type=movie&q=Dune", nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/media/items failed: %d %s", rec.Code, rec.Body.String())
	}
	var itemsEnv struct {
		Data struct {
			Items      []model.MediaItem `json:"items"`
			Total      int               `json:"total"`
			Page       int               `json:"page"`
			PageSize   int               `json:"page_size"`
			TotalPages int               `json:"total_pages"`
		} `json:"data"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &itemsEnv); err != nil {
		t.Fatalf("decode items: %v", err)
	}
	if itemsEnv.Data.Total != 1 || len(itemsEnv.Data.Items) != 1 || itemsEnv.Data.Page != 1 || itemsEnv.Data.PageSize != 1 {
		t.Fatalf("unexpected paginated items: %+v", itemsEnv.Data)
	}
	movieID := itemsEnv.Data.Items[0].ID

	// 5. Item detail
	rec = doReq(t, h, http.MethodGet, "/api/v1/media/items/"+movieID, nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/media/items/{id} failed: %d %s", rec.Code, rec.Body.String())
	}
	var detailEnv struct {
		Data model.MediaDetailResponse `json:"data"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &detailEnv)
	if detailEnv.Data.Item.ID != movieID || len(detailEnv.Data.Item.Files) != 1 || len(detailEnv.Data.Item.Subtitles) != 1 {
		t.Fatalf("unexpected item detail: %+v", detailEnv.Data)
	}

	// 6. PlayInfo with X-Forwarded-Proto & Host
	reqPI := httptest.NewRequest(http.MethodGet, "/api/v1/media/items/"+movieID+"/playinfo", nil)
	reqPI.Host = "nas.example.local:3000"
	reqPI.Header.Set("X-Forwarded-Proto", "https")
	recPI := httptest.NewRecorder()
	h.ServeHTTP(recPI, reqPI)
	if recPI.Code != http.StatusOK {
		t.Fatalf("GET playinfo failed: %d %s", recPI.Code, recPI.Body.String())
	}
	var piEnv struct {
		Data model.MediaPlayInfo `json:"data"`
	}
	_ = json.Unmarshal(recPI.Body.Bytes(), &piEnv)
	if !strings.HasPrefix(piEnv.Data.DirectPlayURL, "https://nas.example.local:3000/api/v1/media/stream/") {
		t.Fatalf("expected https baseURL in direct_play_url, got %q", piEnv.Data.DirectPlayURL)
	}
	if piEnv.Data.StreamToken == "" || len(piEnv.Data.ExternalPlayers) == 0 {
		t.Fatalf("expected signed stream token and external player links, got %+v", piEnv.Data)
	}
	fileID := piEnv.Data.SelectedFile.ID

	// 7. Record progress & verify watch state
	rec = doReq(t, h, http.MethodPost, "/api/v1/media/progress", map[string]any{
		"profile_id":  "default",
		"item_id":     movieID,
		"file_id":     fileID,
		"position_ms": 600000,
		"duration_ms": 3600000,
		"event":       "pause",
	}, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /api/v1/media/progress failed: %d %s", rec.Code, rec.Body.String())
	}

	// 8. Set watch flags (keep_forever lock + favorite + watchlist)
	rec = doReq(t, h, http.MethodPost, "/api/v1/media/items/"+movieID+"/state", map[string]any{
		"profile_id":   "default",
		"keep_forever": true,
		"favorited":    true,
		"in_watchlist": true,
	}, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /api/v1/media/items/{id}/state failed: %d %s", rec.Code, rec.Body.String())
	}
	var stateEnv struct {
		Data model.MediaWatchState `json:"data"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &stateEnv)
	if !stateEnv.Data.KeepForever || !stateEnv.Data.Favorited || !stateEnv.Data.InWatchlist {
		t.Fatalf("expected flags persisted, got %+v", stateEnv.Data)
	}

	// 9. Save intro skip marker
	rec = doReq(t, h, http.MethodPost, "/api/v1/media/items/"+movieID+"/markers", map[string]any{
		"kind":            "intro",
		"start_ms":        0,
		"end_ms":          85000,
		"apply_to_series": false,
	}, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /api/v1/media/items/{id}/markers failed: %d %s", rec.Code, rec.Body.String())
	}
	var markerEnv struct {
		Data []model.MediaMarker `json:"data"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &markerEnv)
	if len(markerEnv.Data) != 1 || markerEnv.Data[0].Kind != "intro" || markerEnv.Data[0].EndMS != 85000 {
		t.Fatalf("unexpected markers: %+v", markerEnv.Data)
	}

	// 10. Profiles CRUD + default protection
	rec = doReq(t, h, http.MethodPost, "/api/v1/media/profiles", map[string]any{
		"name":    "Kids",
		"is_kids": true,
	}, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /api/v1/media/profiles failed: %d %s", rec.Code, rec.Body.String())
	}
	var profEnv struct {
		Data model.MediaProfile `json:"data"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &profEnv)
	if profEnv.Data.ID == "" || profEnv.Data.Name != "Kids" || !profEnv.Data.IsKids {
		t.Fatalf("unexpected created profile: %+v", profEnv.Data)
	}
	rec = doReq(t, h, http.MethodGet, "/api/v1/media/profiles", nil, nil)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), profEnv.Data.ID) {
		t.Fatalf("GET profiles missing created profile: %d %s", rec.Code, rec.Body.String())
	}
	rec = doReq(t, h, http.MethodDelete, "/api/v1/media/profiles/default", nil, nil)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 deleting default profile, got %d", rec.Code)
	}
	rec = doReq(t, h, http.MethodDelete, "/api/v1/media/profiles/"+profEnv.Data.ID, nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("DELETE profile failed: %d %s", rec.Code, rec.Body.String())
	}

	// 11. Collections CRUD + add item + smart collection protection
	rec = doReq(t, h, http.MethodPost, "/api/v1/media/collections", map[string]any{
		"name":     "Sci-Fi Picks",
		"overview": "Top sci-fi films",
		"item_ids": []string{movieID},
	}, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("POST collections failed: %d %s", rec.Code, rec.Body.String())
	}
	var colEnv struct {
		Data model.MediaCollection `json:"data"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &colEnv)
	if colEnv.Data.ID == "" || colEnv.Data.ItemCount != 1 {
		t.Fatalf("unexpected collection: %+v", colEnv.Data)
	}
	rec = doReq(t, h, http.MethodGet, "/api/v1/media/collections/"+colEnv.Data.ID, nil, nil)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), movieID) {
		t.Fatalf("GET collection failed: %d %s", rec.Code, rec.Body.String())
	}
	rec = doReq(t, h, http.MethodPost, "/api/v1/media/collections/"+colEnv.Data.ID+"/items", map[string]any{
		"item_id": movieID,
	}, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("POST collection items failed: %d %s", rec.Code, rec.Body.String())
	}
	if rawCol, rErr := env.st.GetMediaCollectionRaw(colEnv.Data.ID); rErr != nil || rawCol.PosterPath != "" || rawCol.BackdropPath != "" {
		t.Fatalf("AddItemToCollection must not persist transient derived artwork: col=%+v err=%v", rawCol, rErr)
	}
	rec = doReq(t, h, http.MethodDelete, "/api/v1/media/collections/smart:4k", nil, nil)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 deleting smart collection, got %d", rec.Code)
	}
	rec = doReq(t, h, http.MethodDelete, "/api/v1/media/collections/"+colEnv.Data.ID, nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("DELETE collection failed: %d %s", rec.Code, rec.Body.String())
	}

	// 12. M3U playlist endpoint (both .m3u8 and .m3u)
	for _, suffix := range []string{"playlist.m3u8", "playlist.m3u"} {
		rec = doReq(t, h, http.MethodGet, "/api/v1/media/items/"+movieID+"/"+suffix, nil, nil)
		if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "#EXTM3U") {
			t.Fatalf("GET %s failed: %d %s", suffix, rec.Code, rec.Body.String())
		}
	}

	// 13. Default async scan endpoint (omitting async defaults to true)
	rec = doReq(t, h, http.MethodPost, "/api/v1/media/scan?hydrate=false", nil, nil)
	if rec.Code != http.StatusOK && rec.Code != http.StatusConflict {
		t.Fatalf("POST default async scan failed: %d %s", rec.Code, rec.Body.String())
	}
	// Wait briefly for async scan to finish before cleanup.
	deadline := time.Now().Add(2 * time.Second)
	for env.mediaSvc.GetScanStatus().Running && time.Now().Before(deadline) {
		time.Sleep(15 * time.Millisecond)
	}

	// 14. Scan returns 503 cleanly when Media.Enabled is false
	if _, err := env.cfgMgr.Modify(func(c *config.Config) error {
		c.Media.Enabled = false
		return nil
	}); err != nil {
		t.Fatalf("disable media: %v", err)
	}
	rec = doReq(t, h, http.MethodPost, "/api/v1/media/scan", nil, nil)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 when media disabled, got %d: %s", rec.Code, rec.Body.String())
	}
}

func TestMediaDirectStreamRangeGzipBypassAndHMACTokenAuth(t *testing.T) {
	const apiKey = "velabox-secret-key-999"
	env := newMediaStorageTestEnv(t, apiKey)
	h := env.srv.Handler()

	// Seed library via ScanAll directly.
	if _, err := env.mediaSvc.ScanAll(context.Background(), false); err != nil {
		t.Fatalf("scan: %v", err)
	}
	items, _, err := env.mediaSvc.QueryItems(store.MediaItemQuery{ItemType: "movie", Limit: 5})
	if err != nil || len(items) != 1 {
		t.Fatalf("query movies: %v, len=%d", err, len(items))
	}
	movieID := items[0].ID

	// Obtain signed PlayInfo using API Key header.
	recPI := doReq(t, h, http.MethodGet, "/api/v1/media/items/"+movieID+"/playinfo", nil, map[string]string{
		"X-API-Key": apiKey,
	})
	if recPI.Code != http.StatusOK {
		t.Fatalf("GET playinfo failed: %d %s", recPI.Code, recPI.Body.String())
	}
	var piEnv struct {
		Data model.MediaPlayInfo `json:"data"`
	}
	_ = json.Unmarshal(recPI.Body.Bytes(), &piEnv)
	fileID := piEnv.Data.SelectedFile.ID
	token := piEnv.Data.StreamToken
	if fileID == "" || token == "" {
		t.Fatalf("expected fileID and stream token, got %+v", piEnv.Data)
	}
	if strings.Contains(piEnv.Data.DirectPlayURL, apiKey) {
		t.Fatalf("direct_play_url must NEVER expose Server.APIKey: %q", piEnv.Data.DirectPlayURL)
	}

	// 1. Missing auth -> 401
	rec := doReq(t, h, http.MethodGet, "/api/v1/media/stream/"+fileID, nil, nil)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 for unauthenticated stream, got %d", rec.Code)
	}

	// 2. Tampered token -> 401
	rec = doReq(t, h, http.MethodGet, "/api/v1/media/stream/"+fileID+"?token=tampered-bad-token", nil, nil)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 for tampered token, got %d", rec.Code)
	}

	// 3. Valid token bound to wrong fileID -> 401
	rec = doReq(t, h, http.MethodGet, "/api/v1/media/stream/other-file-id?token="+token, nil, nil)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 for fileID mismatch token, got %d", rec.Code)
	}

	// 4. Valid HMAC token + Range + Accept-Encoding: gzip -> 206 Partial Content WITHOUT gzip!
	rec = doReq(t, h, http.MethodGet, "/api/v1/media/stream/"+fileID+"?token="+token, nil, map[string]string{
		"Range":           "bytes=10-73",
		"Accept-Encoding": "gzip",
	})
	if rec.Code != http.StatusPartialContent {
		t.Fatalf("expected 206 Partial Content, got %d: %s", rec.Code, rec.Body.String())
	}
	if ce := rec.Header().Get("Content-Encoding"); ce != "" {
		t.Fatalf("expected gzip bypass on direct stream, got Content-Encoding=%q", ce)
	}
	if !bytes.Equal(rec.Body.Bytes(), env.moviePayload[10:74]) {
		t.Fatalf("range payload mismatch: got %d bytes", rec.Body.Len())
	}

	// 5. Full stream with Accept-Encoding: gzip (no Range header) must ALSO bypass gzip!
	rec = doReq(t, h, http.MethodGet, "/api/v1/media/stream/"+fileID+"?token="+token, nil, map[string]string{
		"Accept-Encoding": "gzip",
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on full stream, got %d", rec.Code)
	}
	if ce := rec.Header().Get("Content-Encoding"); ce != "" {
		t.Fatalf("expected gzip bypass on full stream path, got Content-Encoding=%q", ce)
	}
	if !bytes.Equal(rec.Body.Bytes(), env.moviePayload) {
		t.Fatalf("full stream payload mismatch: got %d bytes, want %d", rec.Body.Len(), len(env.moviePayload))
	}

	// 6. HEAD stream -> 200 with empty body
	rec = doReq(t, h, http.MethodHead, "/api/v1/media/stream/"+fileID+"?token="+token, nil, nil)
	if rec.Code != http.StatusOK || rec.Body.Len() != 0 {
		t.Fatalf("HEAD stream unexpected: code=%d len=%d", rec.Code, rec.Body.Len())
	}

	// 7. Artwork endpoint: rejects unauth, allows ?apikey= and valid scope token, bypasses gzip
	rec = doReq(t, h, http.MethodGet, "/api/v1/media/artwork/"+movieID+"/poster", nil, nil)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 for unauthenticated artwork, got %d", rec.Code)
	}
	rec = doReq(t, h, http.MethodGet, "/api/v1/media/artwork/"+movieID+"/poster?apikey="+apiKey, nil, map[string]string{
		"Accept-Encoding": "gzip",
	})
	if rec.Code != http.StatusOK || rec.Header().Get("Content-Encoding") != "" {
		t.Fatalf("expected 200 uncompressed artwork via ?apikey=, got %d ce=%q", rec.Code, rec.Header().Get("Content-Encoding"))
	}
	artToken := env.mediaSvc.SignScopeToken("artwork", movieID)
	rec = doReq(t, h, http.MethodGet, "/api/v1/media/artwork/"+movieID+"/poster?token="+artToken, nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 artwork via valid scope token, got %d", rec.Code)
	}

	// 8. Infuse x-success callback progress endpoint with HMAC stream token
	rec = doReq(t, h, http.MethodGet, "/api/v1/media/callback/progress?item_id="+movieID+"&file_id="+fileID+"&position=123&duration=1000&token=bad", nil, nil)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 for invalid callback token, got %d", rec.Code)
	}
	rec = doReq(t, h, http.MethodGet, "/api/v1/media/callback/progress?item_id="+movieID+"&file_id="+fileID+"&position=123&duration=1000&token="+token, nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 for valid callback progress, got %d: %s", rec.Code, rec.Body.String())
	}
	var cbEnv struct {
		Data model.MediaWatchState `json:"data"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &cbEnv)
	if cbEnv.Data.PositionMS != 123000 || cbEnv.Data.DurationMS != 1000000 {
		t.Fatalf("unexpected callback progress state: %+v", cbEnv.Data)
	}
}

func TestMediaSubtitleVTTOffsetAndRawEndpoints(t *testing.T) {
	const apiKey = "sub-secret-key"
	env := newMediaStorageTestEnv(t, apiKey)
	h := env.srv.Handler()

	if _, err := env.mediaSvc.ScanAll(context.Background(), false); err != nil {
		t.Fatalf("scan: %v", err)
	}
	items, _, err := env.mediaSvc.QueryItems(store.MediaItemQuery{ItemType: "movie", Limit: 5})
	if err != nil || len(items) != 1 {
		t.Fatalf("query movies: %v", err)
	}
	detail, err := env.mediaSvc.GetDetail(context.Background(), items[0].ID, "default", "http://localhost:3000")
	if err != nil || len(detail.Item.Subtitles) == 0 || len(detail.Item.Files) == 0 {
		t.Fatalf("detail missing subtitle/file: %+v err=%v", detail, err)
	}
	subID := detail.Item.Subtitles[0].ID
	fileID := detail.Item.Files[0].ID

	// Reject unauthenticated access when API key is configured.
	rec := doReq(t, h, http.MethodGet, "/api/v1/media/subtitles/"+subID+"/vtt?offset_ms=1000", nil, nil)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 for unauthenticated subtitle VTT, got %d", rec.Code)
	}

	// Valid scoped subtitle token + ?offset_ms=1000 shifts 00:00:01.500 -> 00:00:02.500.
	subToken := env.mediaSvc.SignScopeToken("subtitle", subID)
	rec = doReq(t, h, http.MethodGet, "/api/v1/media/subtitles/"+subID+"/vtt?offset_ms=1000&token="+subToken, nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 for VTT subtitle, got %d: %s", rec.Code, rec.Body.String())
	}
	if ct := rec.Header().Get("Content-Type"); !strings.Contains(ct, "text/vtt") {
		t.Fatalf("expected text/vtt Content-Type, got %q", ct)
	}
	vttBody := rec.Body.String()
	if !strings.HasPrefix(vttBody, "WEBVTT") || !strings.Contains(vttBody, "00:00:02.500 --> 00:00:05.250") || !strings.Contains(vttBody, "你好，沙丘。") {
		t.Fatalf("unexpected VTT output with +1000ms offset:\n%s", vttBody)
	}

	// UI suffix alias (/api/v1/media/subtitles/{subID}.vtt) with file-bound stream token.
	streamToken := env.mediaSvc.SignStreamToken(fileID, "default")
	rec = doReq(t, h, http.MethodGet, "/api/v1/media/subtitles/"+subID+".vtt?offset_ms=1000&token="+streamToken, nil, nil)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "00:00:02.500 --> 00:00:05.250") {
		t.Fatalf("expected 200 for .vtt suffix with stream token, got %d: %s", rec.Code, rec.Body.String())
	}

	// Raw subtitle endpoint returns original SRT verbatim.
	rec = doReq(t, h, http.MethodGet, "/api/v1/media/subtitles/"+subID+"/raw?token="+subToken, nil, nil)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "00:00:01,500 --> 00:00:04,250") {
		t.Fatalf("expected 200 raw SRT subtitle, got %d: %s", rec.Code, rec.Body.String())
	}
}

func TestWebDAVThroughFullServerMiddlewareStack(t *testing.T) {
	env := newMediaStorageTestEnv(t, "api-key-does-not-block-webdav")
	h := env.srv.Handler()

	// 1. Unauthenticated WebDAV request receives WebDAV Basic challenge (NOT JSON API 401).
	req := httptest.NewRequest("OPTIONS", "/webdav", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized || !strings.Contains(rec.Header().Get("WWW-Authenticate"), "Basic") {
		t.Fatalf("expected WebDAV Basic 401, got %d headers=%v", rec.Code, rec.Header())
	}

	// 2. OPTIONS /webdav with Basic Auth -> 200 DAV: 1
	req = httptest.NewRequest("OPTIONS", "/webdav", nil)
	req.SetBasicAuth("davuser", "davpassword")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || rec.Header().Get("DAV") != "1" || !strings.Contains(rec.Header().Get("Allow"), "PROPFIND") {
		t.Fatalf("OPTIONS /webdav failed: code=%d headers=%v", rec.Code, rec.Header())
	}

	// 3. PROPFIND /webdav/ (Depth: 1) -> 207 Multi-Status listing virtual library folders (may gzip large XML)
	req = httptest.NewRequest("PROPFIND", "/webdav/", nil)
	req.SetBasicAuth("davuser", "davpassword")
	req.Header.Set("Depth", "1")
	req.Header.Set("Accept-Encoding", "gzip")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusMultiStatus {
		t.Fatalf("PROPFIND /webdav/ expected 207, got %d: %s", rec.Code, rec.Body.String())
	}
	propBody := rec.Body.Bytes()
	if rec.Header().Get("Content-Encoding") == "gzip" {
		gz, err := gzip.NewReader(bytes.NewReader(propBody))
		if err != nil {
			t.Fatalf("decode gzipped PROPFIND XML: %v", err)
		}
		propBody, err = io.ReadAll(gz)
		_ = gz.Close()
		if err != nil {
			t.Fatalf("read gzipped PROPFIND XML: %v", err)
		}
	}
	if !strings.Contains(string(propBody), "电影") {
		t.Fatalf("expected 电影 virtual root in PROPFIND XML, got: %s", string(propBody))
	}

	// 4. GET Range and full GET over WebDAV with Accept-Encoding: gzip -> strictly uncompressed
	req = httptest.NewRequest(http.MethodGet, "/webdav/电影/Dune%20Part%20Two%20(2024)/Dune%20Part%20Two%20(2024)%202160p.mp4", nil)
	req.SetBasicAuth("davuser", "davpassword")
	req.Header.Set("Range", "bytes=0-31")
	req.Header.Set("Accept-Encoding", "gzip")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusPartialContent {
		t.Fatalf("GET Range over WebDAV expected 206, got %d: %s", rec.Code, rec.Body.String())
	}
	if ce := rec.Header().Get("Content-Encoding"); ce != "" {
		t.Fatalf("expected gzip bypass on WebDAV GET Range, got Content-Encoding=%q", ce)
	}
	if !bytes.Equal(rec.Body.Bytes(), env.moviePayload[:32]) {
		t.Fatalf("WebDAV range bytes mismatch: got %d bytes", rec.Body.Len())
	}

	reqFull := httptest.NewRequest(http.MethodGet, "/webdav/电影/Dune%20Part%20Two%20(2024)/Dune%20Part%20Two%20(2024)%202160p.mp4", nil)
	reqFull.SetBasicAuth("davuser", "davpassword")
	reqFull.Header.Set("Accept-Encoding", "gzip")
	recFull := httptest.NewRecorder()
	h.ServeHTTP(recFull, reqFull)
	if recFull.Code != http.StatusOK || recFull.Header().Get("Content-Encoding") != "" {
		t.Fatalf("expected uncompressed 200 on full WebDAV GET, got %d ce=%q", recFull.Code, recFull.Header().Get("Content-Encoding"))
	}
	if !bytes.Equal(recFull.Body.Bytes(), env.moviePayload) {
		t.Fatalf("WebDAV full GET mismatch: got %d bytes", recFull.Body.Len())
	}

	// 5. Write methods are strictly rejected (405 Method Not Allowed)
	req = httptest.NewRequest(http.MethodPut, "/webdav/电影/readonly.txt", strings.NewReader("nope"))
	req.SetBasicAuth("davuser", "davpassword")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("expected 405 on WebDAV PUT, got %d", rec.Code)
	}
}

type fakeReaderFromResponseWriter struct {
	*httptest.ResponseRecorder
	readFromCalled bool
}

func (f *fakeReaderFromResponseWriter) ReadFrom(r io.Reader) (int64, error) {
	f.readFromCalled = true
	return io.Copy(f.ResponseRecorder, r)
}

func TestStatusTrackResponseWriterReadFromSendfilePassthrough(t *testing.T) {
	base := &fakeReaderFromResponseWriter{ResponseRecorder: httptest.NewRecorder()}
	tw := &statusTrackResponseWriter{ResponseWriter: base}

	// Wrap in plain io.Reader (matching io.LimitedReader used by http.ServeContent / io.CopyN)
	// so io.Copy routes through dst.(io.ReaderFrom) instead of strings.Reader.WriteTo.
	plainSrc := struct{ io.Reader }{strings.NewReader("zero-copy-payload")}
	n, err := io.Copy(tw, plainSrc)
	if err != nil {
		t.Fatalf("io.Copy failed: %v", err)
	}
	if n != int64(len("zero-copy-payload")) {
		t.Fatalf("expected %d bytes copied, got %d", len("zero-copy-payload"), n)
	}
	if !base.readFromCalled {
		t.Fatalf("expected statusTrackResponseWriter.ReadFrom to delegate to underlying io.ReaderFrom")
	}
	if !tw.committed {
		t.Fatalf("expected tw.committed=true after ReadFrom")
	}
	if base.Body.String() != "zero-copy-payload" {
		t.Fatalf("unexpected body: %q", base.Body.String())
	}

	// Fallback path when underlying ResponseWriter does NOT implement io.ReaderFrom.
	plainRec := httptest.NewRecorder()
	twFallback := &statusTrackResponseWriter{ResponseWriter: plainRec}
	n2, err := twFallback.ReadFrom(strings.NewReader("fallback-payload"))
	if err != nil {
		t.Fatalf("fallback ReadFrom failed: %v", err)
	}
	if n2 != int64(len("fallback-payload")) || !twFallback.committed || plainRec.Body.String() != "fallback-payload" {
		t.Fatalf("unexpected fallback result: n=%d committed=%v body=%q", n2, twFallback.committed, plainRec.Body.String())
	}
}

func TestStorageGuardEndpointsAndConflictHandling(t *testing.T) {
	env := newMediaStorageTestEnv(t, "")
	h := env.srv.Handler()

	// 1. GET /api/v1/storage/status
	rec := doReq(t, h, http.MethodGet, "/api/v1/storage/status", nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/storage/status failed: %d %s", rec.Code, rec.Body.String())
	}
	var stEnv struct {
		Data model.StorageGuardStatus `json:"data"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &stEnv); err != nil {
		t.Fatalf("decode storage status: %v", err)
	}
	if !stEnv.Data.Enabled || len(stEnv.Data.Mounts) == 0 || stEnv.Data.Mounts[0].Status != "critical" {
		t.Fatalf("expected critical mount status, got %+v", stEnv.Data)
	}

	qFile := filepath.Join(env.quarantineDir, "stale-leftover.mkv")

	// 2. POST /api/v1/storage/cleanup (dry_run: true) previews without deleting
	rec = doReq(t, h, http.MethodPost, "/api/v1/storage/cleanup", map[string]any{
		"dry_run": true,
		"force":   true,
	}, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("POST dry_run cleanup failed: %d %s", rec.Code, rec.Body.String())
	}
	var drEnv struct {
		Data model.DiskCleanupReport `json:"data"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &drEnv)
	if !drEnv.Data.DryRun || drEnv.Data.TotalFreedBytes < 8192 {
		t.Fatalf("expected dry_run preview >=8192 bytes, got %+v", drEnv.Data)
	}
	if _, err := os.Stat(qFile); err != nil {
		t.Fatalf("dry_run must NOT delete quarantine file: %v", err)
	}

	// 3. POST /api/v1/storage/cleanup (dry_run: false) deletes expired quarantine file
	rec = doReq(t, h, http.MethodPost, "/api/v1/storage/cleanup", map[string]any{
		"dry_run": false,
		"force":   true,
	}, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("POST live cleanup failed: %d %s", rec.Code, rec.Body.String())
	}
	var liveEnv struct {
		Data model.DiskCleanupReport `json:"data"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &liveEnv)
	if liveEnv.Data.DryRun || liveEnv.Data.DeletedCount < 1 || liveEnv.Data.TotalFreedBytes < 8192 {
		t.Fatalf("expected live cleanup to delete quarantine file, got %+v", liveEnv.Data)
	}
	if _, err := os.Stat(qFile); !os.IsNotExist(err) {
		t.Fatalf("expected quarantine file deleted after live cleanup, stat err=%v", err)
	}

	// 4. GET /api/v1/storage/logs returns persisted cleanup reports
	rec = doReq(t, h, http.MethodGet, "/api/v1/storage/logs?limit=10", nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/storage/logs failed: %d %s", rec.Code, rec.Body.String())
	}
	var logsEnv struct {
		Data []model.DiskCleanupReport `json:"data"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &logsEnv)
	if len(logsEnv.Data) < 2 {
		t.Fatalf("expected >=2 cleanup reports (dry_run + live), got %d", len(logsEnv.Data))
	}
}

type busyStorageGuardStub struct{}

func (busyStorageGuardStub) Status(ctx context.Context) model.StorageGuardStatus {
	return model.StorageGuardStatus{Enabled: true, Running: true}
}
func (busyStorageGuardStub) RunCleanup(ctx context.Context, trigger string, dryRun bool, forceRun bool) (*model.DiskCleanupReport, error) {
	return nil, storage.ErrAlreadyRunning
}
func (busyStorageGuardStub) ListLogs(limit int) ([]model.DiskCleanupReport, error) {
	return nil, nil
}

func TestStorageCleanup409AndNilServices503(t *testing.T) {
	cfgMgr, err := config.NewManager(filepath.Join(t.TempDir(), "config.yaml"))
	if err != nil {
		t.Fatalf("new config manager: %v", err)
	}

	// 409 Conflict when ErrAlreadyRunning
	srvBusy := New(cfgMgr, Dependencies{StorageGuard: busyStorageGuardStub{}})
	rec := doReq(t, srvBusy.Handler(), http.MethodPost, "/api/v1/storage/cleanup", map[string]any{"dry_run": false}, nil)
	if rec.Code != http.StatusConflict {
		t.Fatalf("expected 409 Conflict on ErrAlreadyRunning, got %d: %s", rec.Code, rec.Body.String())
	}

	// 503 when optional Media / WebDAV / StorageGuard dependencies are nil
	srvNil := New(cfgMgr, Dependencies{})
	for _, tc := range []struct{ method, path string }{
		{http.MethodGet, "/api/v1/media/hub"},
		{http.MethodGet, "/api/v1/storage/status"},
		{http.MethodPost, "/api/v1/storage/cleanup"},
		{http.MethodGet, "/webdav"},
	} {
		rec := doReq(t, srvNil.Handler(), tc.method, tc.path, nil, nil)
		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("%s %s expected 503 when nil, got %d", tc.method, tc.path, rec.Code)
		}
	}
}

func TestConfigWebDAVPasswordMaskingValidationAndDashboardEnrichment(t *testing.T) {
	env := newMediaStorageTestEnv(t, "")
	h := env.srv.Handler()

	// Seed media catalog so dashboard reflects movie count.
	if _, err := env.mediaSvc.ScanAll(context.Background(), false); err != nil {
		t.Fatalf("scan: %v", err)
	}

	// 1. GET /api/v1/config masks media.webdav_password as "***"
	rec := doReq(t, h, http.MethodGet, "/api/v1/config", nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET config failed: %d", rec.Code)
	}
	var cfgEnv struct {
		Data config.Config `json:"data"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &cfgEnv); err != nil {
		t.Fatalf("unmarshal config: %v", err)
	}
	if cfgEnv.Data.Media.WebDAVPassword != "***" {
		t.Fatalf("expected media.webdav_password masked as '***', got %q", cfgEnv.Data.Media.WebDAVPassword)
	}

	// 2. PUT /api/v1/config sending back "***" preserves real WebDAVPassword
	cfgEnv.Data.Media.WatchedThresholdPct = 85
	recPut := doReq(t, h, http.MethodPut, "/api/v1/config", cfgEnv.Data, nil)
	if recPut.Code != http.StatusOK {
		t.Fatalf("PUT config failed: %d %s", recPut.Code, recPut.Body.String())
	}
	persisted := env.cfgMgr.Get()
	if persisted.Media.WebDAVPassword != "davpassword" {
		t.Fatalf("expected WebDAVPassword preserved, got %q", persisted.Media.WebDAVPassword)
	}
	if persisted.Media.WatchedThresholdPct != 85 {
		t.Fatalf("expected WatchedThresholdPct=85, got %d", persisted.Media.WatchedThresholdPct)
	}

	// 3. Invalid Media / StorageGuard thresholds rejected with 400
	for _, bad := range []map[string]any{
		{"media": map[string]any{"watched_threshold_pct": 40}},
		{"media": map[string]any{"max_transcode_sessions": 12}},
		{"storage_guard": map[string]any{"trigger_percent": 45.0}},
		{"storage_guard": map[string]any{"trigger_percent": 90.0, "target_percent": 92.0}},
	} {
		recBad := doReq(t, h, http.MethodPut, "/api/v1/config", bad, nil)
		if recBad.Code != http.StatusBadRequest {
			t.Fatalf("expected 400 for invalid config %+v, got %d: %s", bad, recBad.Code, recBad.Body.String())
		}
	}

	// 4. Dashboard includes media and storage_guard summaries
	recDash := doReq(t, h, http.MethodGet, "/api/v1/dashboard", nil, nil)
	if recDash.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/dashboard failed: %d %s", recDash.Code, recDash.Body.String())
	}
	data := decodeAPIResp(t, recDash).Data.(map[string]any)
	mods := data["modules"].(map[string]any)
	if mods["media"] != true || mods["storage_guard"] != true {
		t.Fatalf("expected modules.media and modules.storage_guard true, got %+v", mods)
	}
	mediaSum, ok := data["media"].(map[string]any)
	if !ok || mediaSum["enabled"] != true || mediaSum["webdav_enabled"] != true || mediaSum["movie_count"].(float64) != 1 {
		t.Fatalf("unexpected dashboard media summary: %#v", data["media"])
	}
	sgSum, ok := data["storage_guard"].(map[string]any)
	if !ok || sgSum["enabled"] != true {
		t.Fatalf("unexpected dashboard storage_guard summary: %#v", data["storage_guard"])
	}
}


func writeFakeServerFFmpegScript(t *testing.T, dir, body string) string {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("POSIX shell mock ffmpeg script requires Unix")
	}
	scriptPath := filepath.Join(dir, "ffmpeg")
	if err := os.WriteFile(scriptPath, []byte("#!/bin/sh\n"+body+"\n"), 0o755); err != nil {
		t.Fatalf("write fake ffmpeg script: %v", err)
	}
	return scriptPath
}

func seedSecondMovieForSecurityTests(t *testing.T, env *mediaStorageTestEnv) (itemA, fileA, itemB, fileB string) {
	t.Helper()
	movieBDir := filepath.Join(env.dir, "media", "movies", "Arrival (2016)")
	if err := os.MkdirAll(movieBDir, 0o755); err != nil {
		t.Fatalf("mkdir second movie: %v", err)
	}
	movieBPath := filepath.Join(movieBDir, "Arrival (2016) 1080p.mkv")
	if err := os.WriteFile(movieBPath, bytes.Repeat([]byte("ARRIVAL-MKV-DATA"), 200), 0o644); err != nil {
		t.Fatalf("write second movie: %v", err)
	}

	if _, err := env.mediaSvc.ScanAll(context.Background(), false); err != nil {
		t.Fatalf("ScanAll: %v", err)
	}
	movies, _, err := env.mediaSvc.QueryItems(store.MediaItemQuery{ItemType: "movie", Limit: 10})
	if err != nil || len(movies) < 2 {
		t.Fatalf("expected >=2 movies after scan, got %d err=%v", len(movies), err)
	}
	for _, m := range movies {
		det, dErr := env.mediaSvc.GetDetail(context.Background(), m.ID, "default", "http://localhost:3000")
		if dErr != nil || len(det.Item.Files) == 0 {
			t.Fatalf("GetDetail %s: err=%v files=%d", m.ID, dErr, len(det.Item.Files))
		}
		if strings.Contains(det.Item.Files[0].Path, "Dune") {
			itemA = m.ID
			fileA = det.Item.Files[0].ID
		} else if strings.Contains(det.Item.Files[0].Path, "Arrival") {
			itemB = m.ID
			fileB = det.Item.Files[0].ID
		}
	}
	if itemA == "" || fileA == "" || itemB == "" || fileB == "" {
		t.Fatalf("failed to locate both seeded movies: A=(%s,%s) B=(%s,%s)", itemA, fileA, itemB, fileB)
	}
	return itemA, fileA, itemB, fileB
}

func TestMediaHLSEndpointsAuthAndOwnership(t *testing.T) {
	const apiKey = "hls-auth-secret-key"
	env := newMediaStorageTestEnv(t, apiKey)
	h := env.srv.Handler()

	fakeFFmpeg := writeFakeServerFFmpegScript(t, t.TempDir(), `
mode=""
last=""
for arg in "$@"; do
  if [ "$arg" = "hls" ]; then mode="hls"; fi
  last="$arg"
done
if [ "$mode" = "hls" ]; then
  dir=$(dirname "$last")
  # Emit >2KiB compressible payload so gzip middleware would compress if not bypassed.
  awk 'BEGIN{for(i=0;i<200;i++) printf "TSSEGMENTPAYLOAD1234"}' > "$dir/seg_00000.ts"
  printf '#EXTM3U\n#EXT-X-VERSION:3\n#EXT-X-TARGETDURATION:4\n#EXTINF:4.0,\nseg_00000.ts\n#EXT-X-ENDLIST\n' > "$last"
  exit 0
fi
exit 1
`)

	if _, err := env.cfgMgr.Modify(func(c *config.Config) error {
		c.Media.FFmpegPath = fakeFFmpeg
		c.Media.EnableTranscode = true
		return nil
	}); err != nil {
		t.Fatalf("configure fake ffmpeg: %v", err)
	}
	env.mediaSvc.RefreshCapabilities()

	_, fileA, _, fileB := seedSecondMovieForSecurityTests(t, env)
	tokA := env.mediaSvc.SignStreamToken(fileA, "default")
	tokB := env.mediaSvc.SignStreamToken(fileB, "default")

	// 1. Valid fileA token fetches playlist with gzip bypassed & session-scoped segment URLs.
	recPL := doReq(t, h, http.MethodGet, "/api/v1/media/hls/"+fileA+"/index.m3u8?token="+url.QueryEscape(tokA), nil, map[string]string{
		"Accept-Encoding": "gzip",
	})
	if recPL.Code != http.StatusOK {
		t.Fatalf("GET HLS playlist expected 200, got %d: %s", recPL.Code, recPL.Body.String())
	}
	if ce := recPL.Header().Get("Content-Encoding"); ce != "" {
		t.Fatalf("expected gzip bypass on HLS playlist, got Content-Encoding=%q", ce)
	}
	var segLine string
	for _, line := range strings.Split(recPL.Body.String(), "\n") {
		line = strings.TrimSpace(line)
		if strings.HasPrefix(line, "session/") {
			segLine = line
			break
		}
	}
	if segLine == "" {
		t.Fatalf("expected rewritten session/ segment line in playlist:\n%s", recPL.Body.String())
	}
	segParsed, err := url.Parse(segLine)
	if err != nil {
		t.Fatalf("parse segment URI %q: %v", segLine, err)
	}
	segParts := strings.Split(strings.TrimPrefix(segParsed.Path, "session/"), "/")
	if len(segParts) != 2 {
		t.Fatalf("unexpected segment URI parts: %q", segParsed.Path)
	}
	sid, segName, segTok := segParts[0], segParts[1], segParsed.Query().Get("token")
	if sid == "" || segName == "" || segTok == "" {
		t.Fatalf("missing sid/segName/segTok in %q", segLine)
	}

	// 2. Valid session-scoped token fetches segment on BOTH /hls/session/{sid}/{seg} and /hls/{fileA}/session/{sid}/{seg} without gzip.
	for _, segURL := range []string{
		"/api/v1/media/hls/session/" + sid + "/" + segName + "?token=" + url.QueryEscape(segTok),
		"/api/v1/media/hls/" + fileA + "/session/" + sid + "/" + segName + "?token=" + url.QueryEscape(segTok),
		"/api/v1/media/hls/" + fileA + "/session/" + sid + "/" + segName + "?token=" + url.QueryEscape(tokA),
	} {
		recSeg := doReq(t, h, http.MethodGet, segURL, nil, map[string]string{
			"Accept-Encoding": "gzip",
		})
		if recSeg.Code != http.StatusOK {
			t.Fatalf("GET %s expected 200, got %d: %s", segURL, recSeg.Code, recSeg.Body.String())
		}
		if ce := recSeg.Header().Get("Content-Encoding"); ce != "" {
			t.Fatalf("GET %s expected gzip bypass, got Content-Encoding=%q", segURL, ce)
		}
		if !strings.Contains(recSeg.Body.String(), "TSSEGMENTPAYLOAD1234") {
			t.Fatalf("GET %s unexpected segment body", segURL)
		}
	}

	// 3. Cross-file token replay (fileB token) MUST be rejected on BOTH route shapes (peekStreamTokenFileID bypass removed!).
	for _, tc := range []struct {
		name string
		path string
		hdrs map[string]string
	}{
		{
			name: "session route with cross-file stream token",
			path: "/api/v1/media/hls/session/" + sid + "/" + segName + "?token=" + url.QueryEscape(tokB),
		},
		{
			name: "session route with cross-file stream token + file_id query",
			path: "/api/v1/media/hls/session/" + sid + "/" + segName + "?file_id=" + url.QueryEscape(fileB) + "&token=" + url.QueryEscape(tokB),
		},
		{
			name: "session route with owning fileA stream token (must require hls scope token)",
			path: "/api/v1/media/hls/session/" + sid + "/" + segName + "?token=" + url.QueryEscape(tokA),
		},
		{
			name: "file-prefixed route with cross-file stream token",
			path: "/api/v1/media/hls/" + fileB + "/session/" + sid + "/" + segName + "?token=" + url.QueryEscape(tokB),
		},
		{
			name: "file-prefixed route with mismatched fileID + valid session scope token",
			path: "/api/v1/media/hls/" + fileB + "/session/" + sid + "/" + segName + "?token=" + url.QueryEscape(segTok),
		},
		{
			name: "file-prefixed route with mismatched fileID + API key header",
			path: "/api/v1/media/hls/" + fileB + "/session/" + sid + "/" + segName,
			hdrs: map[string]string{"X-API-Key": apiKey},
		},
	} {
		rec := doReq(t, h, http.MethodGet, tc.path, nil, tc.hdrs)
		if rec.Code != http.StatusUnauthorized && rec.Code != http.StatusForbidden {
			t.Fatalf("%s: expected 401/403, got %d: %s", tc.name, rec.Code, rec.Body.String())
		}
	}

	// 4. Path traversal in segment filename is rejected cleanly.
	for _, badSeg := range []string{"..", "..%2fsecret.ts", "..%5csecret.ts", "evil.txt"} {
		rec := doReq(t, h, http.MethodGet, "/api/v1/media/hls/session/"+sid+"/"+badSeg+"?token="+url.QueryEscape(segTok), nil, nil)
		if rec.Code == http.StatusOK {
			t.Fatalf("traversal/invalid segment %q unexpectedly returned 200", badSeg)
		}
	}

	// 5. Unavailable ffmpeg returns 503 Service Unavailable.
	if _, err := env.cfgMgr.Modify(func(c *config.Config) error {
		c.Media.EnableTranscode = false
		return nil
	}); err != nil {
		t.Fatalf("disable transcode: %v", err)
	}
	env.mediaSvc.RefreshCapabilities()

	rec503 := doReq(t, h, http.MethodGet, "/api/v1/media/hls/"+fileA+"/index.m3u8?token="+url.QueryEscape(tokA), nil, nil)
	if rec503.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 when transcode/ffmpeg unavailable, got %d: %s", rec503.Code, rec503.Body.String())
	}
}

func TestMediaLiveRemuxEndpoint(t *testing.T) {
	const apiKey = "remux-secret-key"
	env := newMediaStorageTestEnv(t, apiKey)
	h := env.srv.Handler()

	argsFile := filepath.Join(t.TempDir(), "ffmpeg-args.txt")
	fakeFFmpeg := writeFakeServerFFmpegScript(t, t.TempDir(), `
printf '%s\n' "$@" > "`+argsFile+`"
printf '\000\000\000\024ftypiso5\000\000\000\000iso5'
awk 'BEGIN{for(i=0;i<200;i++) printf "MOOFREMUXSTREAM01234"}'
exit 0
`)

	if _, err := env.cfgMgr.Modify(func(c *config.Config) error {
		c.Media.FFmpegPath = fakeFFmpeg
		c.Media.EnableTranscode = true
		return nil
	}); err != nil {
		t.Fatalf("configure fake ffmpeg: %v", err)
	}
	env.mediaSvc.RefreshCapabilities()

	_, fileA, _, fileB := seedSecondMovieForSecurityTests(t, env)
	tokA := env.mediaSvc.SignStreamToken(fileA, "default")
	tokB := env.mediaSvc.SignStreamToken(fileB, "default")

	// 1. Unauthenticated remux -> 401
	recUnauth := doReq(t, h, http.MethodGet, "/api/v1/media/remux/"+fileA+".mp4", nil, nil)
	if recUnauth.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 for unauthenticated remux, got %d", recUnauth.Code)
	}

	// 2. Wrong-file token -> 401
	recWrong := doReq(t, h, http.MethodGet, "/api/v1/media/remux/"+fileA+".mp4?token="+url.QueryEscape(tokB), nil, nil)
	if recWrong.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 for cross-file remux token, got %d", recWrong.Code)
	}

	// 3. Valid token with ?audio=1&start=30 streams video/mp4 with gzip bypassed!
	rec := doReq(t, h, http.MethodGet, "/api/v1/media/remux/"+fileA+".mp4?token="+url.QueryEscape(tokA)+"&audio=1&start=30", nil, map[string]string{
		"Accept-Encoding": "gzip",
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("GET remux expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	if ct := rec.Header().Get("Content-Type"); ct != "video/mp4" {
		t.Fatalf("expected Content-Type video/mp4, got %q", ct)
	}
	if ce := rec.Header().Get("Content-Encoding"); ce != "" {
		t.Fatalf("expected gzip bypass on /api/v1/media/remux/, got Content-Encoding=%q", ce)
	}
	if !bytes.Contains(rec.Body.Bytes(), []byte("MOOFREMUXSTREAM01234")) {
		t.Fatalf("remux response missing expected fMP4 payload")
	}
	rawArgs, err := os.ReadFile(argsFile)
	if err != nil {
		t.Fatalf("read logged ffmpeg args: %v", err)
	}
	argsStr := string(rawArgs)
	if !strings.Contains(argsStr, "-ss\n30") || !strings.Contains(argsStr, "0:a:1?") {
		t.Fatalf("expected ffmpeg args to include -ss 30 and audio stream 0:a:1?, got:\n%s", argsStr)
	}

	// 4. Route alias without .mp4 suffix also works.
	recAlias := doReq(t, h, http.MethodGet, "/api/v1/media/remux/"+fileA+"?token="+url.QueryEscape(tokA), nil, nil)
	if recAlias.Code != http.StatusOK || recAlias.Header().Get("Content-Type") != "video/mp4" {
		t.Fatalf("GET remux alias expected 200 video/mp4, got %d ct=%q", recAlias.Code, recAlias.Header().Get("Content-Type"))
	}
}

func TestMediaCallbackEndpointSecurityAndEdgeCases(t *testing.T) {
	const apiKey = "callback-secret-key"
	env := newMediaStorageTestEnv(t, apiKey)
	h := env.srv.Handler()

	itemA, fileA, itemB, _ := seedSecondMovieForSecurityTests(t, env)
	kidsProf, err := env.mediaSvc.SaveProfile(&model.MediaProfile{Name: "Kids", IsKids: true})
	if err != nil || kidsProf == nil {
		t.Fatalf("create kids profile: %v", err)
	}
	tokKidsA := env.mediaSvc.SignStreamToken(fileA, kidsProf.ID)

	// 1. Cross-item replay (fileA token paired with itemB) -> 403 Forbidden!
	recReplay := doReq(t, h, http.MethodGet,
		"/api/v1/media/callback?item_id="+url.QueryEscape(itemB)+"&file_id="+url.QueryEscape(fileA)+"&position=50&duration=1000&token="+url.QueryEscape(tokKidsA),
		nil, nil)
	if recReplay.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for cross-item callback replay, got %d: %s", recReplay.Code, recReplay.Body.String())
	}

	// 2. Enforces token's signed profile ("kids") even when query tampers with profile_id=default!
	recProf := doReq(t, h, http.MethodGet,
		"/api/v1/media/callback?item_id="+url.QueryEscape(itemA)+"&file_id="+url.QueryEscape(fileA)+"&profile_id=default&position=120&duration=1000&token="+url.QueryEscape(tokKidsA),
		nil, nil)
	if recProf.Code != http.StatusOK {
		t.Fatalf("expected 200 for valid callback, got %d: %s", recProf.Code, recProf.Body.String())
	}
	var cbEnv struct {
		Data model.MediaWatchState `json:"data"`
	}
	if err := json.Unmarshal(recProf.Body.Bytes(), &cbEnv); err != nil {
		t.Fatalf("decode callback state: %v", err)
	}
	if cbEnv.Data.ProfileID != kidsProf.ID || cbEnv.Data.PositionMS != 120000 {
		t.Fatalf("expected signed token profile %q and PositionMS=120000, got %+v", kidsProf.ID, cbEnv.Data)
	}
	if defWS, _ := env.st.GetMediaWatchState("default", itemA); defWS != nil && defWS.PositionMS > 0 {
		t.Fatalf("tampered query profile_id=default must NOT receive progress: %+v", defWS)
	}

	// 3. Omitting position/position_ms (non-ended) MUST preserve saved progress (never overwrite with 0)!
	recPreserveJSON := doReq(t, h, http.MethodGet,
		"/api/v1/media/callback?item_id="+url.QueryEscape(itemA)+"&file_id="+url.QueryEscape(fileA)+"&token="+url.QueryEscape(tokKidsA),
		nil, map[string]string{"Accept": "application/json"})
	if recPreserveJSON.Code != http.StatusOK {
		t.Fatalf("expected 200 preserving progress for JSON client, got %d: %s", recPreserveJSON.Code, recPreserveJSON.Body.String())
	}
	wsAfterJSON, err := env.st.GetMediaWatchState(kidsProf.ID, itemA)
	if err != nil || wsAfterJSON.PositionMS != 120000 {
		t.Fatalf("expected PositionMS preserved at 120000 after omitted-position callback, got %+v err=%v", wsAfterJSON, err)
	}

	// 4. Browser Accept: text/html with omitted position redirects 302 -> /#cinema AND preserves progress!
	recPreserveHTML := doReq(t, h, http.MethodGet,
		"/api/v1/media/callback?item_id="+url.QueryEscape(itemA)+"&file_id="+url.QueryEscape(fileA)+"&token="+url.QueryEscape(tokKidsA),
		nil, map[string]string{"Accept": "text/html,application/xhtml+xml,*/*;q=0.8"})
	if recPreserveHTML.Code != http.StatusFound || recPreserveHTML.Header().Get("Location") != "/#cinema" {
		t.Fatalf("expected 302 redirect to /#cinema for Accept: text/html, got %d Location=%q",
			recPreserveHTML.Code, recPreserveHTML.Header().Get("Location"))
	}
	wsAfterHTML, err := env.st.GetMediaWatchState(kidsProf.ID, itemA)
	if err != nil || wsAfterHTML.PositionMS != 120000 {
		t.Fatalf("expected PositionMS preserved at 120000 after HTML redirect callback, got %+v err=%v", wsAfterHTML, err)
	}

	// 5. NaN / Inf / negative position & duration inputs are safely clamped to 0.
	for _, query := range []string{
		"position=NaN&duration=-100",
		"position=Inf&duration=NaN",
		"position=-50&duration=-10",
		"position_ms=-999&duration_ms=-1",
	} {
		recEdge := doReq(t, h, http.MethodGet,
			"/api/v1/media/callback?item_id="+url.QueryEscape(itemA)+"&file_id="+url.QueryEscape(fileA)+"&"+query+"&token="+url.QueryEscape(tokKidsA),
			nil, nil)
		if recEdge.Code != http.StatusOK {
			t.Fatalf("callback with %q expected 200, got %d: %s", query, recEdge.Code, recEdge.Body.String())
		}
		var edgeEnv struct {
			Data model.MediaWatchState `json:"data"`
		}
		if err := json.Unmarshal(recEdge.Body.Bytes(), &edgeEnv); err != nil {
			t.Fatalf("decode edge callback: %v", err)
		}
		if edgeEnv.Data.PositionMS != 0 || edgeEnv.Data.DurationMS < 0 {
			t.Fatalf("expected non-negative clamped PositionMS=0 for %q, got %+v", query, edgeEnv.Data)
		}
	}
}

func TestMediaArtworkHTTPValidationAndEdgeCases(t *testing.T) {
	const apiKey = "artwork-secret-key"
	env := newMediaStorageTestEnv(t, apiKey)
	h := env.srv.Handler()

	if _, err := env.mediaSvc.ScanAll(context.Background(), false); err != nil {
		t.Fatalf("ScanAll: %v", err)
	}
	movies, _, err := env.mediaSvc.QueryItems(store.MediaItemQuery{ItemType: "movie", Limit: 5})
	if err != nil || len(movies) != 1 {
		t.Fatalf("query movies: %v len=%d", err, len(movies))
	}
	movieID := movies[0].ID
	validTok := env.mediaSvc.SignScopeToken("artwork", movieID)
	wrongItemTok := env.mediaSvc.SignScopeToken("artwork", "other-item-id")
	unknownItemTok := env.mediaSvc.SignScopeToken("artwork", "nonexistent-item")

	// 1. Unknown item -> 404
	rec404 := doReq(t, h, http.MethodGet, "/api/v1/media/artwork/nonexistent-item/poster?token="+url.QueryEscape(unknownItemTok), nil, nil)
	if rec404.Code != http.StatusNotFound {
		t.Fatalf("expected 404 for unknown item artwork, got %d", rec404.Code)
	}

	// 2. Invalid kind -> 400
	recBadKind := doReq(t, h, http.MethodGet, "/api/v1/media/artwork/"+movieID+"/evil?token="+url.QueryEscape(validTok), nil, nil)
	if recBadKind.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for invalid artwork kind, got %d: %s", recBadKind.Code, recBadKind.Body.String())
	}

	// 3. Traversal / invalid size -> 400
	for _, badSize := range []string{"../../etc/passwd", "../w500", "w9999"} {
		recBadSize := doReq(t, h, http.MethodGet, "/api/v1/media/artwork/"+movieID+"/poster?size="+url.QueryEscape(badSize)+"&token="+url.QueryEscape(validTok), nil, nil)
		if recBadSize.Code != http.StatusBadRequest {
			t.Fatalf("expected 400 for invalid size %q, got %d: %s", badSize, recBadSize.Code, recBadSize.Body.String())
		}
	}

	// 4. Cross-item scope token -> 401
	recCross := doReq(t, h, http.MethodGet, "/api/v1/media/artwork/"+movieID+"/poster?token="+url.QueryEscape(wrongItemTok), nil, nil)
	if recCross.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 for cross-item artwork scope token, got %d", recCross.Code)
	}

	// 5. Valid request returns 200 + ETag; If-None-Match returns 304 Not Modified with empty body.
	rec200 := doReq(t, h, http.MethodGet, "/api/v1/media/artwork/"+movieID+"/poster?size=w500&token="+url.QueryEscape(validTok), nil, nil)
	if rec200.Code != http.StatusOK {
		t.Fatalf("expected 200 for valid artwork, got %d: %s", rec200.Code, rec200.Body.String())
	}
	etag := rec200.Header().Get("ETag")
	if etag == "" {
		t.Fatalf("expected non-empty ETag header on artwork response")
	}
	rec304 := doReq(t, h, http.MethodGet, "/api/v1/media/artwork/"+movieID+"/poster?size=w500&token="+url.QueryEscape(validTok), nil, map[string]string{
		"If-None-Match": etag,
	})
	if rec304.Code != http.StatusNotModified || rec304.Body.Len() != 0 {
		t.Fatalf("expected 304 Not Modified with empty body, got %d len=%d", rec304.Code, rec304.Body.Len())
	}
}

func TestConfigFFmpegPathValidation(t *testing.T) {
	env := newMediaStorageTestEnv(t, "")
	h := env.srv.Handler()

	// 1. Reject arbitrary executables, traversal, relative paths, and shell metacharacters via PUT /api/v1/config.
	for _, bad := range []map[string]any{
		{"media": map[string]any{"ffmpeg_path": "/bin/sh"}},
		{"media": map[string]any{"ffmpeg_path": "../evil"}},
		{"media": map[string]any{"ffmpeg_path": "../ffmpeg"}},
		{"media": map[string]any{"ffmpeg_path": "bin/ffmpeg"}},
		{"media": map[string]any{"ffmpeg_path": "/tmp/evil/ffmpeg"}},
		{"media": map[string]any{"ffmpeg_path": "/usr/bin/ffmpeg;id"}},
		{"media": map[string]any{"ffprobe_path": "/bin/sh"}},
		{"media": map[string]any{"ffprobe_path": "./ffprobe"}},
		{"media": map[string]any{"ffprobe_path": "/var/tmp/ffprobe"}},
	} {
		rec := doReq(t, h, http.MethodPut, "/api/v1/config", bad, nil)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("expected 400 for unsafe binary path %+v, got %d: %s", bad, rec.Code, rec.Body.String())
		}
	}

	// 2. Allow empty, bare binary names, and standard system directories.
	for _, good := range []map[string]any{
		{"media": map[string]any{"ffmpeg_path": "", "ffprobe_path": ""}},
		{"media": map[string]any{"ffmpeg_path": "ffmpeg", "ffprobe_path": "ffprobe"}},
		{"media": map[string]any{"ffmpeg_path": "/usr/bin/ffmpeg", "ffprobe_path": "/usr/local/bin/ffprobe"}},
		{"media": map[string]any{"ffmpeg_path": "/opt/homebrew/bin/ffmpeg", "ffprobe_path": "/bin/ffprobe"}},
	} {
		rec := doReq(t, h, http.MethodPut, "/api/v1/config", good, nil)
		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200 for allowed binary path %+v, got %d: %s", good, rec.Code, rec.Body.String())
		}
	}
}

func TestEmbyFreeDashboardBuiltinMode(t *testing.T) {
	env := newMediaStorageTestEnv(t, "")
	h := env.srv.Handler()

	if _, err := env.mediaSvc.ScanAll(context.Background(), false); err != nil {
		t.Fatalf("ScanAll: %v", err)
	}
	if _, err := env.cfgMgr.Modify(func(c *config.Config) error {
		c.Emby.Enabled = false
		c.Media.Enabled = true
		return nil
	}); err != nil {
		t.Fatalf("set emby-free config: %v", err)
	}

	recDash := doReq(t, h, http.MethodGet, "/api/v1/dashboard", nil, nil)
	if recDash.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/dashboard failed: %d %s", recDash.Code, recDash.Body.String())
	}
	data := decodeAPIResp(t, recDash).Data.(map[string]any)
	embySum, ok := data["emby"].(map[string]any)
	if !ok {
		t.Fatalf("expected builtin emby summary in Emby-free mode, got %#v", data)
	}
	if embySum["mode"] != "builtin" || embySum["connected"] != true || embySum["enabled"] != true || embySum["server_name"] != "VelaCinema (内置媒体中心)" {
		t.Fatalf("unexpected builtin emby summary: %#v", embySum)
	}
	counts, ok := embySum["counts"].(map[string]any)
	if !ok || counts["MovieCount"].(float64) != 1 || counts["SeriesCount"].(float64) != 1 {
		t.Fatalf("unexpected builtin emby counts: %#v", embySum["counts"])
	}
}

func TestMediaReconcileEndpoint_HidesDeletedFileImmediately(t *testing.T) {
	env := newMediaStorageTestEnv(t, "")
	h := env.srv.Handler()

	if _, err := env.mediaSvc.ScanAll(context.Background(), false); err != nil {
		t.Fatalf("ScanAll: %v", err)
	}
	if err := os.Remove(env.movieFile); err != nil {
		t.Fatalf("remove movieFile: %v", err)
	}

	rec := doReq(t, h, http.MethodPost, "/api/v1/media/reconcile", map[string]any{"trigger_scan": false}, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /api/v1/media/reconcile failed: %d %s", rec.Code, rec.Body.String())
	}
	resData := decodeAPIResp(t, rec).Data.(map[string]any)
	if resData["marked_missing"].(float64) != 1 {
		t.Fatalf("expected marked_missing=1, got %#v", resData)
	}

	hubRec := doReq(t, h, http.MethodGet, "/api/v1/media/hub", nil, nil)
	if hubRec.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/media/hub failed: %d %s", hubRec.Code, hubRec.Body.String())
	}
	hubData := decodeAPIResp(t, hubRec).Data.(map[string]any)
	recent := hubData["recently_added"].([]any)
	for _, raw := range recent {
		if m, ok := raw.(map[string]any); ok && m["title"] == "Dune Part Two" {
			t.Fatalf("expected deleted Dune Part Two hidden from recently_added after reconcile, got %#v", recent)
		}
	}
}

type serverStubEmbyWatchSource struct {
	users   []model.EmbyUserInfo
	history *model.EmbyUserWatchHistory
}

func (s *serverStubEmbyWatchSource) ListUsers(context.Context) ([]model.EmbyUserInfo, error) {
	return s.users, nil
}
func (s *serverStubEmbyWatchSource) FetchUserWatchHistory(context.Context, string) (*model.EmbyUserWatchHistory, error) {
	return s.history, nil
}

func TestMediaEmbyWatchSyncEndpoints(t *testing.T) {
	env := newMediaStorageTestEnv(t, "")
	h := env.srv.Handler()

	if _, err := env.mediaSvc.ScanAll(context.Background(), false); err != nil {
		t.Fatalf("ScanAll: %v", err)
	}

	// When Emby is disabled, GET /api/v1/media/emby/users returns configured=false cleanly.
	recOff := doReq(t, h, http.MethodGet, "/api/v1/media/emby/users", nil, nil)
	if recOff.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/media/emby/users (disabled) failed: %d %s", recOff.Code, recOff.Body.String())
	}
	offData := decodeAPIResp(t, recOff).Data.(map[string]any)
	if offData["configured"] != false {
		t.Fatalf("expected configured=false when Emby disabled, got %#v", offData)
	}

	// Enable Emby in config and attach stub watch source.
	if _, err := env.cfgMgr.Modify(func(c *config.Config) error {
		c.Emby.Enabled = true
		c.Emby.Host = "http://127.0.0.1:8096"
		c.Emby.APIKey = "test-emby-key"
		return nil
	}); err != nil {
		t.Fatalf("enable emby: %v", err)
	}
	now := time.Now().UTC()
	env.mediaSvc.SetEmbyWatchSource(&serverStubEmbyWatchSource{
		users: []model.EmbyUserInfo{{ID: "u-admin", Name: "Admin", IsAdministrator: true}},
		history: &model.EmbyUserWatchHistory{
			UserID:   "u-admin",
			UserName: "Admin",
			Records: []model.EmbyWatchRecord{
				{
					EmbyItemID:   "e-dune",
					ItemType:     "Movie",
					Name:         "Dune Part Two",
					Path:         env.movieFile,
					Watched:      true,
					PlayCount:    1,
					Favorited:    true,
					LastPlayedAt: &now,
				},
			},
		},
	})

	recUsers := doReq(t, h, http.MethodGet, "/api/v1/media/emby/users", nil, nil)
	if recUsers.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/media/emby/users failed: %d %s", recUsers.Code, recUsers.Body.String())
	}
	usersData := decodeAPIResp(t, recUsers).Data.(map[string]any)
	if usersData["configured"] != true || len(usersData["users"].([]any)) != 1 {
		t.Fatalf("unexpected emby users payload: %#v", usersData)
	}

	recSync := doReq(t, h, http.MethodPost, "/api/v1/media/emby/sync-watch", map[string]any{
		"emby_user_id": "u-admin",
		"profile_id":   "default",
	}, nil)
	if recSync.Code != http.StatusOK {
		t.Fatalf("POST /api/v1/media/emby/sync-watch failed: %d %s", recSync.Code, recSync.Body.String())
	}
	syncData := decodeAPIResp(t, recSync).Data.(map[string]any)
	if syncData["matched"].(float64) != 1 || syncData["updated"].(float64) != 1 || syncData["watched_synced"].(float64) != 1 {
		t.Fatalf("unexpected sync-watch response: %#v", syncData)
	}
}

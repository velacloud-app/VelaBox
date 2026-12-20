package server

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"velabox/internal/config"
	"velabox/internal/media"
	"velabox/internal/model"
	"velabox/internal/store"
	"velabox/internal/transcode"
)

type stubVelaPlaySubscribe struct {
	mu           sync.Mutex
	subs         []model.Subscription
	nextID       int64
	searchCalled chan int64
	saveErr      error
}

func (s *stubVelaPlaySubscribe) SyncDouban(ctx context.Context) (any, error) { return nil, nil }
func (s *stubVelaPlaySubscribe) SearchDouban(ctx context.Context, keyword string) ([]model.DoubanItem, error) {
	return nil, nil
}
func (s *stubVelaPlaySubscribe) List(state string) ([]model.Subscription, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]model.Subscription, len(s.subs))
	copy(out, s.subs)
	return out, nil
}
func (s *stubVelaPlaySubscribe) Get(id int64) (*model.Subscription, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := range s.subs {
		if s.subs[i].ID == id {
			cp := s.subs[i]
			return &cp, nil
		}
	}
	return nil, sql.ErrNoRows
}
func (s *stubVelaPlaySubscribe) Save(sub *model.Subscription) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.saveErr != nil {
		return 0, s.saveErr
	}
	if sub.ID == 0 {
		s.nextID++
		sub.ID = s.nextID
		sub.UpdatedAt = time.Now().UTC()
		s.subs = append(s.subs, *sub)
		return sub.ID, nil
	}
	for i := range s.subs {
		if s.subs[i].ID == sub.ID {
			sub.UpdatedAt = time.Now().UTC()
			s.subs[i] = *sub
			return sub.ID, nil
		}
	}
	s.subs = append(s.subs, *sub)
	return sub.ID, nil
}
func (s *stubVelaPlaySubscribe) Delete(id int64) error { return nil }
func (s *stubVelaPlaySubscribe) SearchOne(ctx context.Context, subID int64) (any, error) {
	s.mu.Lock()
	ch := s.searchCalled
	s.mu.Unlock()
	if ch != nil {
		select {
		case ch <- subID:
		default:
		}
	}
	return map[string]any{"ok": true}, nil
}
func (s *stubVelaPlaySubscribe) SearchAll(ctx context.Context) (any, error)   { return nil, nil }
func (s *stubVelaPlaySubscribe) ListUnavailable() (any, error)                { return nil, nil }
func (s *stubVelaPlaySubscribe) ListHistory(status, mediaType string, limit int) ([]model.SubscriptionDownload, error) {
	return nil, nil
}
func (s *stubVelaPlaySubscribe) DeleteHistory(id int64) error { return nil }
func (s *stubVelaPlaySubscribe) ResubscribeFromHistory(id int64) (*model.Subscription, error) {
	return nil, nil
}

func TestVelaPlayRoutes_HealthWatchStatusDownloadQueueAndCallback(t *testing.T) {
	tmp := t.TempDir()
	tvDir := filepath.Join(tmp, "tv")
	dataDir := filepath.Join(tmp, "data")
	epDir := filepath.Join(tvDir, "Dune Prophecy (2024)", "Season 01")
	if err := os.MkdirAll(epDir, 0o755); err != nil {
		t.Fatalf("mkdir epDir: %v", err)
	}
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		t.Fatalf("mkdir dataDir: %v", err)
	}
	for _, name := range []string{"Dune Prophecy - S01E01.mp4", "Dune Prophecy - S01E02.mp4"} {
		if err := os.WriteFile(filepath.Join(epDir, name), []byte("0000ftypisom0000"), 0o644); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
	}

	cfgPath := filepath.Join(dataDir, "config.yaml")
	cfgMgr, err := config.NewManager(cfgPath)
	if err != nil {
		t.Fatalf("config.NewManager: %v", err)
	}
	cfg := cfgMgr.Get()
	cfg.Server.DataDir = dataDir
	cfg.Server.APIKey = "velabox-secret-key"
	cfg.Organizer.TVPath = tvDir
	cfg.Media.Enabled = true
	cfg.Media.WebDAVEnabled = true
	cfg.Media.WebDAVUsername = "family"
	cfg.Media.WebDAVPassword = "secret"
	if err := cfgMgr.Update(cfg); err != nil {
		t.Fatalf("cfgMgr.Update: %v", err)
	}

	st, err := store.Open(filepath.Join(dataDir, "velabox.db"))
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	tmMgr := transcode.NewManager(cfgMgr)
	t.Cleanup(func() { _ = tmMgr.Close() })

	mediaSvc := media.NewService(cfgMgr, st, nil, tmMgr)
	t.Cleanup(func() { _ = mediaSvc.Close() })
	if _, err := mediaSvc.ScanAll(context.Background(), false); err != nil {
		t.Fatalf("ScanAll: %v", err)
	}

	subStub := &stubVelaPlaySubscribe{
		nextID:       10,
		searchCalled: make(chan int64, 4),
		subs: []model.Subscription{
			{
				ID:              10,
				Title:           "Dune Prophecy",
				MediaType:       model.MediaTypeTV,
				DoubanID:        "36154853",
				TMDBID:          "90228",
				Season:          1,
				TotalEpisodes:   6,
				MissingEpisodes: []int{3, 4, 5, 6},
				State:           "active",
				UpdatedAt:       time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC),
			},
		},
	}

	srv := New(cfgMgr, Dependencies{
		Version:   "v1.3.3",
		Media:     &testMediaServiceAdapter{svc: mediaSvc, st: st},
		Subscribe: subStub,
	})
	handler := srv.Handler()

	// 1. GET /api/health without API key succeeds, hides webdav_username.
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/health", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/health unauth status=%d body=%s", rec.Code, rec.Body.String())
	}
	var hUnauth map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &hUnauth); err != nil {
		t.Fatalf("unmarshal health: %v", err)
	}
	if hUnauth["status"] != "ok" || hUnauth["version"] != "v1.3.3" {
		t.Fatalf("unexpected health payload: %+v", hUnauth)
	}
	if _, leaked := hUnauth["webdav_username"]; leaked {
		t.Fatalf("unauthenticated /api/health must not expose webdav_username: %+v", hUnauth)
	}

	// 2. GET /api/health with Bearer token exposes webdav_username and authenticated=true.
	recAuth := httptest.NewRecorder()
	reqAuth := httptest.NewRequest(http.MethodGet, "/api/health", nil)
	reqAuth.Header.Set("Authorization", "Bearer velabox-secret-key")
	handler.ServeHTTP(recAuth, reqAuth)
	var hAuth map[string]any
	_ = json.Unmarshal(recAuth.Body.Bytes(), &hAuth)
	if hAuth["authenticated"] != true || hAuth["webdav_username"] != "family" {
		t.Fatalf("expected authenticated health with webdav_username=family, got %+v", hAuth)
	}

	// 3. GET /api/velaplay/watch-status requires auth and returns matched subscription + media availability.
	recWSUnauth := httptest.NewRecorder()
	handler.ServeHTTP(recWSUnauth, httptest.NewRequest(http.MethodGet, "/api/velaplay/watch-status?tmdb_id=90228", nil))
	if recWSUnauth.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 without API key, got %d", recWSUnauth.Code)
	}

	recWS := httptest.NewRecorder()
	reqWS := httptest.NewRequest(http.MethodGet, "/api/velaplay/watch-status?tmdb_id=90228&title=Dune+Prophecy&season=1", nil)
	reqWS.Header.Set("Authorization", "Bearer velabox-secret-key")
	handler.ServeHTTP(recWS, reqWS)
	if recWS.Code != http.StatusOK {
		t.Fatalf("watch-status status=%d body=%s", recWS.Code, recWS.Body.String())
	}
	var ws model.VelaPlayWatchStatus
	if err := json.Unmarshal(recWS.Body.Bytes(), &ws); err != nil {
		t.Fatalf("unmarshal watch-status: %v", err)
	}
	if !ws.Tracked || ws.SubscriptionID != 10 || ws.MediaItemID == "" || len(ws.MissingEpisodes) != 4 {
		t.Fatalf("unexpected watch-status: %+v", ws)
	}
	if ws.AvailableEpisodes == nil || *ws.AvailableEpisodes != 2 {
		t.Fatalf("expected available_episodes=2 from scanned series, got %+v", ws.AvailableEpisodes)
	}
	if ws.DoubanURL == nil || !strings.Contains(*ws.DoubanURL, "36154853") {
		t.Fatalf("expected douban_url populated, got %+v", ws.DoubanURL)
	}

	// 4. POST /api/velaplay/download/search creates new subscription and dispatches async search.
	dlBody := `{"title":"三体","tmdb_id":"108545","season":1,"episodes":[1,2],"quality_preference":"4K REMUX"}`
	recDL := httptest.NewRecorder()
	reqDL := httptest.NewRequest(http.MethodPost, "/api/velaplay/download/search", bytes.NewBufferString(dlBody))
	reqDL.Header.Set("Authorization", "Bearer velabox-secret-key")
	reqDL.Header.Set("Content-Type", "application/json")
	handler.ServeHTTP(recDL, reqDL)
	if recDL.Code != http.StatusOK {
		t.Fatalf("download/search status=%d body=%s", recDL.Code, recDL.Body.String())
	}
	var dlResp model.VelaPlayDownloadResponse
	if err := json.Unmarshal(recDL.Body.Bytes(), &dlResp); err != nil {
		t.Fatalf("unmarshal download resp: %v", err)
	}
	if !dlResp.Accepted || dlResp.SubscriptionID != 11 || dlResp.TaskID != "sub-11" {
		t.Fatalf("unexpected download resp: %+v", dlResp)
	}
	select {
	case sid := <-subStub.searchCalled:
		if sid != 11 {
			t.Fatalf("expected SearchOne(11), got %d", sid)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for async SearchOne")
	}

	// 5. GET /api/velaplay/queue enforces signed velaplay_queue token bound to item_id|profile_id.
	eps, err := st.ListSeriesEpisodes(ws.MediaItemID, "default")
	if err != nil || len(eps) != 2 {
		t.Fatalf("expected 2 episodes, err=%v len=%d", err, len(eps))
	}
	playInfo, err := mediaSvc.BuildPlayInfo(context.Background(), eps[0].ID, "", "default", "http://nas.local:3000")
	if err != nil {
		t.Fatalf("BuildPlayInfo: %v", err)
	}
	queueParsed, err := url.Parse(playInfo.QueueURL)
	if err != nil {
		t.Fatalf("parse QueueURL %q: %v", playInfo.QueueURL, err)
	}

	// Bad token rejected
	recQBad := httptest.NewRecorder()
	handler.ServeHTTP(recQBad, httptest.NewRequest(http.MethodGet, "/api/velaplay/queue?item_id="+eps[0].ID+"&profile_id=default&token=bad", nil))
	if recQBad.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 for bad queue token, got %d", recQBad.Code)
	}

	// Tampered profile_id rejected
	tamperedQ := queueParsed.Query()
	tamperedQ.Set("profile_id", "kids")
	recQTampered := httptest.NewRecorder()
	handler.ServeHTTP(recQTampered, httptest.NewRequest(http.MethodGet, "/api/velaplay/queue?"+tamperedQ.Encode(), nil))
	if recQTampered.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 for tampered profile_id, got %d", recQTampered.Code)
	}

	// Valid signed QueueURL succeeds
	recQOK := httptest.NewRecorder()
	handler.ServeHTTP(recQOK, httptest.NewRequest(http.MethodGet, playInfo.QueueURL, nil))
	if recQOK.Code != http.StatusOK {
		t.Fatalf("expected 200 for valid queue token, got %d body=%s", recQOK.Code, recQOK.Body.String())
	}
	var qResp model.VelaPlayQueueResponse
	if err := json.Unmarshal(recQOK.Body.Bytes(), &qResp); err != nil {
		t.Fatalf("unmarshal queue resp: %v", err)
	}
	if qResp.CurrentItemID != eps[0].ID || len(qResp.Items) != 2 {
		t.Fatalf("unexpected queue response: %+v", qResp)
	}

	// 6. GET /api/v1/media/callback returns JSON for Accept: application/json and 302 redirect for Accept: text/html.
	cbBase := playInfo.CallbackURL + "&position=45&duration=100&event=stop"
	recCBJSON := httptest.NewRecorder()
	reqCBJSON := httptest.NewRequest(http.MethodGet, cbBase, nil)
	reqCBJSON.Header.Set("Accept", "application/json")
	handler.ServeHTTP(recCBJSON, reqCBJSON)
	if recCBJSON.Code != http.StatusOK {
		t.Fatalf("expected 200 JSON callback, got %d body=%s", recCBJSON.Code, recCBJSON.Body.String())
	}

	recCBHTML := httptest.NewRecorder()
	reqCBHTML := httptest.NewRequest(http.MethodGet, cbBase, nil)
	reqCBHTML.Header.Set("Accept", "text/html")
	handler.ServeHTTP(recCBHTML, reqCBHTML)
	if recCBHTML.Code != http.StatusFound || recCBHTML.Header().Get("Location") != "/#cinema" {
		t.Fatalf("expected 302 -> /#cinema for HTML callback, got %d loc=%q", recCBHTML.Code, recCBHTML.Header().Get("Location"))
	}
}

type testMediaDeleteAdapter struct {
	*testMediaServiceAdapter
}

func (a *testMediaDeleteAdapter) DeleteItem(ctx context.Context, itemID string, opts model.MediaDeleteOptions) (*model.MediaDeleteResult, error) {
	return a.svc.DeleteItem(ctx, itemID, opts)
}

func (a *testMediaDeleteAdapter) DeleteFile(ctx context.Context, fileID string, opts model.MediaDeleteOptions) (*model.MediaDeleteResult, error) {
	return a.svc.DeleteFile(ctx, fileID, opts)
}

var _ MediaDeleteService = (*testMediaDeleteAdapter)(nil)

func TestMediaDeleteHTTP_AuthStatusCodesAndOptions(t *testing.T) {
	tmp := t.TempDir()
	movieDir := filepath.Join(tmp, "movies")
	dataDir := filepath.Join(tmp, "data")
	outsideDir := filepath.Join(tmp, "outside")
	for _, d := range []string{movieDir, dataDir, outsideDir} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatalf("mkdir %s: %v", d, err)
		}
	}

	m1Dir := filepath.Join(movieDir, "Alpha (2024)")
	m2Dir := filepath.Join(movieDir, "Beta (2024)")
	m3Dir := filepath.Join(movieDir, "Gamma (2024)")
	for _, d := range []string{m1Dir, m2Dir, m3Dir} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatalf("mkdir %s: %v", d, err)
		}
	}
	m1Path := filepath.Join(m1Dir, "Alpha (2024).mp4")
	m2Path := filepath.Join(m2Dir, "Beta (2024).mp4")
	m3Path4K := filepath.Join(m3Dir, "Gamma (2024) - 4K.mp4")
	m3Path1080 := filepath.Join(m3Dir, "Gamma (2024) - 1080p.mp4")
	outsidePath := filepath.Join(outsideDir, "secret.mp4")
	for _, p := range []string{m1Path, m2Path, m3Path4K, m3Path1080, outsidePath} {
		if err := os.WriteFile(p, []byte("0000ftypisom0000payload"), 0o644); err != nil {
			t.Fatalf("write %s: %v", p, err)
		}
	}

	cfgMgr, err := config.NewManager(filepath.Join(dataDir, "config.yaml"))
	if err != nil {
		t.Fatalf("config.NewManager: %v", err)
	}
	cfg := cfgMgr.Get()
	cfg.Server.DataDir = dataDir
	cfg.Server.APIKey = "velabox-secret-key"
	cfg.Organizer.MoviePath = movieDir
	cfg.Media.Enabled = true
	cfg.Media.WebDAVEnabled = true
	if err := cfgMgr.Update(cfg); err != nil {
		t.Fatalf("cfgMgr.Update: %v", err)
	}

	st, err := store.Open(filepath.Join(dataDir, "velabox.db"))
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	tmMgr := transcode.NewManager(cfgMgr)
	t.Cleanup(func() { _ = tmMgr.Close() })

	mediaSvc := media.NewService(cfgMgr, st, nil, tmMgr)
	t.Cleanup(func() { _ = mediaSvc.Close() })
	if _, err := mediaSvc.ScanAll(context.Background(), false); err != nil {
		t.Fatalf("ScanAll: %v", err)
	}

	// Seed an unsafe outside-root item for 403 testing.
	if err := st.UpsertMediaItem(&model.MediaItem{
		ID:        "mov-unsafe",
		LibraryID: "lib-movies",
		ItemType:  "movie",
		Title:     "Unsafe",
	}); err != nil {
		t.Fatalf("seed unsafe item: %v", err)
	}
	if err := st.UpsertMediaFile(&model.MediaFile{
		ID:     "mf-unsafe",
		ItemID: "mov-unsafe",
		Path:   outsidePath,
		Size:   23,
	}); err != nil {
		t.Fatalf("seed unsafe file: %v", err)
	}

	movies, _, err := mediaSvc.QueryItems(store.MediaItemQuery{ItemType: "movie", Limit: 20})
	if err != nil {
		t.Fatalf("QueryItems: %v", err)
	}
	byTitle := make(map[string]model.MediaItem, len(movies))
	for _, m := range movies {
		byTitle[m.Title] = m
	}
	alphaID := byTitle["Alpha"].ID
	betaID := byTitle["Beta"].ID
	gammaID := byTitle["Gamma"].ID
	gammaDetail, err := st.GetMediaItem(gammaID, "default")
	if err != nil || len(gammaDetail.Files) != 2 {
		t.Fatalf("expected 2 files for Gamma, got %+v err=%v", gammaDetail, err)
	}
	gammaFileID := gammaDetail.Files[0].ID
	streamTok := mediaSvc.SignStreamToken(gammaFileID, "default")

	srv := New(cfgMgr, Dependencies{
		Version: "v1.6.0",
		Media:   &testMediaDeleteAdapter{testMediaServiceAdapter: &testMediaServiceAdapter{svc: mediaSvc, st: st}},
	})
	h := srv.Handler()

	// 1. Strict auth enforcement on DELETE: reject no key, ?apikey=, ?api_key=, and ?token=.
	for _, target := range []string{
		"/api/v1/media/items/" + alphaID,
		"/api/v1/media/items/" + alphaID + "?apikey=velabox-secret-key",
		"/api/v1/media/items/" + alphaID + "?api_key=velabox-secret-key",
		"/api/v1/media/items/" + alphaID + "?token=" + url.QueryEscape(streamTok),
		"/api/v1/media/files/" + gammaFileID + "?apikey=velabox-secret-key",
		"/api/v1/media/files/" + gammaFileID + "?token=" + url.QueryEscape(streamTok),
	} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodDelete, target, nil))
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("DELETE %s expected 401, got %d body=%s", target, rec.Code, rec.Body.String())
		}
	}

	authedDelete := func(path string, body string, useBearer bool) *httptest.ResponseRecorder {
		var r *http.Request
		if body != "" {
			r = httptest.NewRequest(http.MethodDelete, path, bytes.NewBufferString(body))
			r.Header.Set("Content-Type", "application/json")
		} else {
			r = httptest.NewRequest(http.MethodDelete, path, nil)
		}
		if useBearer {
			r.Header.Set("Authorization", "Bearer velabox-secret-key")
		} else {
			r.Header.Set("X-API-Key", "velabox-secret-key")
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, r)
		return rec
	}

	// 2. 404 Not Found for missing item / file / state / progress.
	if rec := authedDelete("/api/v1/media/items/does-not-exist", "", false); rec.Code != http.StatusNotFound {
		t.Fatalf("expected 404 for missing item, got %d body=%s", rec.Code, rec.Body.String())
	}
	if rec := authedDelete("/api/v1/media/files/does-not-exist", "", true); rec.Code != http.StatusNotFound {
		t.Fatalf("expected 404 for missing file, got %d body=%s", rec.Code, rec.Body.String())
	}
	{
		recState := httptest.NewRecorder()
		reqState := httptest.NewRequest(http.MethodPost, "/api/v1/media/items/does-not-exist/state", bytes.NewBufferString(`{"watched":true}`))
		reqState.Header.Set("X-API-Key", "velabox-secret-key")
		reqState.Header.Set("Content-Type", "application/json")
		h.ServeHTTP(recState, reqState)
		if recState.Code != http.StatusNotFound {
			t.Fatalf("POST /state on missing item expected 404, got %d body=%s", recState.Code, recState.Body.String())
		}

		recProg := httptest.NewRecorder()
		reqProg := httptest.NewRequest(http.MethodPost, "/api/v1/media/progress", bytes.NewBufferString(`{"item_id":"does-not-exist","position_ms":1000,"duration_ms":5000,"event":"pause"}`))
		reqProg.Header.Set("X-API-Key", "velabox-secret-key")
		reqProg.Header.Set("Content-Type", "application/json")
		h.ServeHTTP(recProg, reqProg)
		if recProg.Code != http.StatusNotFound {
			t.Fatalf("POST /progress on missing item expected 404, got %d body=%s", recProg.Code, recProg.Body.String())
		}
	}

	// 3. 403 Forbidden for path outside configured media library roots.
	if rec := authedDelete("/api/v1/media/items/mov-unsafe", "", false); rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for unsafe path, got %d body=%s", rec.Code, rec.Body.String())
	}
	if _, err := os.Stat(outsidePath); err != nil {
		t.Fatalf("outside file must remain untouched after 403: %v", err)
	}

	// 4. 423 Locked when keep_forever=true, overridden by force=true.
	tr := true
	if _, err := mediaSvc.SetWatchFlags("default", alphaID, nil, nil, nil, &tr); err != nil {
		t.Fatalf("lock alpha: %v", err)
	}
	if rec := authedDelete("/api/v1/media/items/"+alphaID, "", false); rec.Code != http.StatusLocked {
		t.Fatalf("expected 423 Locked for keep_forever item, got %d body=%s", rec.Code, rec.Body.String())
	}
	recAlphaOK := authedDelete("/api/v1/media/items/"+alphaID, `{"delete_files":true,"force":true}`, true)
	if recAlphaOK.Code != http.StatusOK {
		t.Fatalf("expected 200 with force=true, got %d body=%s", recAlphaOK.Code, recAlphaOK.Body.String())
	}
	var envAlpha struct {
		Code int                     `json:"code"`
		Data model.MediaDeleteResult `json:"data"`
	}
	if err := json.Unmarshal(recAlphaOK.Body.Bytes(), &envAlpha); err != nil {
		t.Fatalf("unmarshal delete alpha: %v", err)
	}
	if envAlpha.Code != 0 || !envAlpha.Data.Deleted || !envAlpha.Data.FilesDeletedOnDisk {
		t.Fatalf("unexpected alpha delete payload: %+v", envAlpha)
	}
	if _, err := os.Lstat(m1Path); !os.IsNotExist(err) {
		t.Fatalf("expected alpha file deleted on disk, err=%v", err)
	}

	// 5. 409 Conflict when actively streaming; ?delete_files=false succeeds without deleting disk file.
	mediaSvc.AcquireStream(m2Path)
	if rec := authedDelete("/api/v1/media/items/"+betaID, "", false); rec.Code != http.StatusConflict {
		t.Fatalf("expected 409 Conflict for actively streaming item, got %d body=%s", rec.Code, rec.Body.String())
	}
	mediaSvc.ReleaseStream(m2Path)

	recBetaDBOnly := authedDelete("/api/v1/media/items/"+betaID+"?delete_files=false", "", false)
	if recBetaDBOnly.Code != http.StatusOK {
		t.Fatalf("expected 200 for delete_files=false, got %d body=%s", recBetaDBOnly.Code, recBetaDBOnly.Body.String())
	}
	var envBeta struct {
		Code int                     `json:"code"`
		Data model.MediaDeleteResult `json:"data"`
	}
	_ = json.Unmarshal(recBetaDBOnly.Body.Bytes(), &envBeta)
	if !envBeta.Data.Deleted || envBeta.Data.FilesDeletedOnDisk {
		t.Fatalf("expected index-only delete result, got %+v", envBeta.Data)
	}
	if _, err := os.Stat(m2Path); err != nil {
		t.Fatalf("expected beta disk file preserved for delete_files=false: %v", err)
	}

	// 6. DELETE /api/v1/media/files/{fileID} removes only 1 version and preserves sibling.
	recFileDel := authedDelete("/api/v1/media/files/"+gammaFileID, "", true)
	if recFileDel.Code != http.StatusOK {
		t.Fatalf("expected 200 for DELETE file, got %d body=%s", recFileDel.Code, recFileDel.Body.String())
	}
	gammaAfter, err := st.GetMediaItem(gammaID, "default")
	if err != nil || len(gammaAfter.Files) != 1 {
		t.Fatalf("expected Gamma to retain 1 sibling file, got %+v err=%v", gammaAfter, err)
	}
}

func TestVelaPlayFixes_HealthCapabilitiesWatchStatusAndDownloadSearch(t *testing.T) {
	tmp := t.TempDir()
	movieDir := filepath.Join(tmp, "movies")
	tvDir := filepath.Join(tmp, "tv")
	dataDir := filepath.Join(tmp, "data")
	for _, d := range []string{movieDir, tvDir, dataDir} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatalf("mkdir %s: %v", d, err)
		}
	}

	cfgMgr, err := config.NewManager(filepath.Join(dataDir, "config.yaml"))
	if err != nil {
		t.Fatalf("config.NewManager: %v", err)
	}
	cfg := cfgMgr.Get()
	cfg.Server.DataDir = dataDir
	cfg.Server.APIKey = "velabox-secret-key"
	cfg.Organizer.MoviePath = movieDir
	cfg.Organizer.TVPath = tvDir
	cfg.Media.Enabled = true
	cfg.Media.WebDAVEnabled = true
	cfg.Media.EnableTranscode = true
	if err := cfgMgr.Update(cfg); err != nil {
		t.Fatalf("cfgMgr.Update: %v", err)
	}

	st, err := store.Open(filepath.Join(dataDir, "velabox.db"))
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	tmMgr := transcode.NewManager(cfgMgr)
	t.Cleanup(func() { _ = tmMgr.Close() })

	mediaSvc := media.NewService(cfgMgr, st, nil, tmMgr)
	t.Cleanup(func() { _ = mediaSvc.Close() })

	// Seed a movie AND a TV series sharing the SAME TMDB ID ("77777") + a movie with only DoubanID ("26999999").
	if err := st.UpsertMediaLibrary(&model.MediaLibrary{ID: "lib-movies", Name: "电影", MediaType: "movie", Paths: []string{movieDir}, Enabled: true}); err != nil {
		t.Fatalf("lib-movies: %v", err)
	}
	if err := st.UpsertMediaLibrary(&model.MediaLibrary{ID: "lib-tv", Name: "剧集", MediaType: "tv", Paths: []string{tvDir}, Enabled: true}); err != nil {
		t.Fatalf("lib-tv: %v", err)
	}
	if err := st.UpsertMediaItemsBatch([]model.MediaItem{
		{ID: "mov-77777", LibraryID: "lib-movies", ItemType: "movie", Title: "Collision Film", TMDBID: "77777"},
		{ID: "ser-77777", LibraryID: "lib-tv", ItemType: "series", Title: "Collision Show", TMDBID: "77777"},
		{ID: "sea-77777-s1", LibraryID: "lib-tv", ParentID: "ser-77777", SeriesID: "ser-77777", ItemType: "season", Title: "Season 1", SeasonNumber: 1},
		{ID: "ep-77777-s1e1", LibraryID: "lib-tv", ParentID: "sea-77777-s1", SeriesID: "ser-77777", ItemType: "episode", Title: "E1", SeasonNumber: 1, EpisodeNumber: 1},
		{ID: "ep-77777-s1e2", LibraryID: "lib-tv", ParentID: "sea-77777-s1", SeriesID: "ser-77777", ItemType: "episode", Title: "E2", SeasonNumber: 1, EpisodeNumber: 2},
		{ID: "mov-douban-only", LibraryID: "lib-movies", ItemType: "movie", Title: "豆瓣独享片", DoubanID: "26999999"},
	}); err != nil {
		t.Fatalf("seed items: %v", err)
	}
	if err := st.UpsertMediaFilesBatch([]model.MediaFile{
		{ID: "mf-mov-77777", ItemID: "mov-77777", Path: filepath.Join(movieDir, "Collision Film.mp4"), Size: 100},
		{ID: "mf-ep-1", ItemID: "ep-77777-s1e1", Path: filepath.Join(tvDir, "Collision Show", "Season 01", "S01E01.mp4"), Size: 100},
		{ID: "mf-ep-2", ItemID: "ep-77777-s1e2", Path: filepath.Join(tvDir, "Collision Show", "Season 01", "S01E02.mp4"), Size: 100},
		{ID: "mf-douban", ItemID: "mov-douban-only", Path: filepath.Join(movieDir, "DoubanOnly.mp4"), Size: 100},
	}); err != nil {
		t.Fatalf("seed files: %v", err)
	}

	subStub := &stubVelaPlaySubscribe{
		nextID:       50,
		searchCalled: make(chan int64, 4),
		subs: []model.Subscription{
			{
				ID:        50,
				Title:     "Existing Show",
				MediaType: model.MediaTypeTV,
				TMDBID:    "55555",
				State:     "paused",
			},
		},
	}

	srv := New(cfgMgr, Dependencies{
		Version:   "v1.6.0",
		Media:     &testMediaDeleteAdapter{testMediaServiceAdapter: &testMediaServiceAdapter{svc: mediaSvc, st: st}},
		Subscribe: subStub,
	})
	h := srv.Handler()

	// 1. /api/health advertises can_delete_media, webdav_enabled, ffmpeg_available, enable_transcode.
	recH1 := httptest.NewRecorder()
	h.ServeHTTP(recH1, httptest.NewRequest(http.MethodGet, "/api/health", nil))
	var h1 map[string]any
	if err := json.Unmarshal(recH1.Body.Bytes(), &h1); err != nil {
		t.Fatalf("unmarshal health 1: %v", err)
	}
	if h1["can_delete_media"] != true || h1["webdav_enabled"] != true || h1["enable_transcode"] != true {
		t.Fatalf("expected can_delete_media/webdav_enabled/enable_transcode true, got %+v", h1)
	}
	if _, hasFF := h1["ffmpeg_available"]; !hasFF {
		t.Fatalf("expected ffmpeg_available in /api/health, got %+v", h1)
	}

	// Disable Media while keeping WebDAVEnabled=true -> /api/health MUST report webdav_enabled=false & can_delete_media=false!
	cfgDisabled := cfgMgr.Get()
	cfgDisabled.Media.Enabled = false
	cfgDisabled.Media.WebDAVEnabled = true
	if err := cfgMgr.Update(cfgDisabled); err != nil {
		t.Fatalf("disable media: %v", err)
	}
	recH2 := httptest.NewRecorder()
	h.ServeHTTP(recH2, httptest.NewRequest(http.MethodGet, "/api/health", nil))
	var h2 map[string]any
	_ = json.Unmarshal(recH2.Body.Bytes(), &h2)
	if h2["media_enabled"] != false || h2["can_delete_media"] != false || h2["webdav_enabled"] != false {
		t.Fatalf("expected false capabilities when Media.Enabled=false, got %+v", h2)
	}
	// Re-enable Media for remaining checks.
	cfgDisabled.Media.Enabled = true
	if err := cfgMgr.Update(cfgDisabled); err != nil {
		t.Fatalf("re-enable media: %v", err)
	}

	// Nil cfgMgr guard on handleVelaPlayHealth must never panic.
	nilSrv := &Server{startedAt: time.Now(), deps: Dependencies{Version: "v1.6.0"}}
	recNil := httptest.NewRecorder()
	nilSrv.handleVelaPlayHealth(recNil, httptest.NewRequest(http.MethodGet, "/api/health", nil))
	if recNil.Code != http.StatusOK {
		t.Fatalf("expected 200 for nil cfgMgr health, got %d", recNil.Code)
	}

	getWatchStatus := func(rawQuery string) model.VelaPlayWatchStatus {
		t.Helper()
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/api/velaplay/watch-status?"+rawQuery, nil)
		req.Header.Set("Authorization", "Bearer velabox-secret-key")
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("watch-status %s status=%d body=%s", rawQuery, rec.Code, rec.Body.String())
		}
		var ws model.VelaPlayWatchStatus
		if err := json.Unmarshal(rec.Body.Bytes(), &ws); err != nil {
			t.Fatalf("unmarshal watch-status %s: %v", rawQuery, err)
		}
		return ws
	}

	// 2. tmdb_id-only lookup disambiguated by media_type=movie vs media_type=tv.
	wsMovie := getWatchStatus("tmdb_id=77777&media_type=movie")
	if wsMovie.MediaItemID != "mov-77777" || wsMovie.AvailableEpisodes == nil || *wsMovie.AvailableEpisodes != 1 {
		t.Fatalf("expected mov-77777 for media_type=movie, got %+v", wsMovie)
	}

	wsSeriesS1 := getWatchStatus("tmdb_id=77777&media_type=tv&season=1")
	if wsSeriesS1.MediaItemID != "ser-77777" || wsSeriesS1.AvailableEpisodes == nil || *wsSeriesS1.AvailableEpisodes != 2 {
		t.Fatalf("expected ser-77777 with 2 eps in S1, got %+v", wsSeriesS1)
	}

	// Season 2 has 0 episodes -> MUST return available_episodes=0 (NOT total 2 from S1!).
	wsSeriesS2 := getWatchStatus("tmdb_id=77777&season=2")
	if wsSeriesS2.MediaItemID != "ser-77777" || wsSeriesS2.AvailableEpisodes == nil || *wsSeriesS2.AvailableEpisodes != 0 {
		t.Fatalf("expected ser-77777 with available_episodes=0 for empty S2, got %+v", wsSeriesS2)
	}

	// 3. douban_id-only lookup (no title, no tmdb_id, no subscription) finds local movie!
	wsDouban := getWatchStatus("douban_id=26999999")
	if wsDouban.MediaItemID != "mov-douban-only" || wsDouban.AvailableEpisodes == nil || *wsDouban.AvailableEpisodes != 1 {
		t.Fatalf("expected mov-douban-only for douban_id-only query, got %+v", wsDouban)
	}

	// 4. POST /api/velaplay/download/search respects media_type="tv" even when season & episodes are omitted!
	recDLTV := httptest.NewRecorder()
	reqDLTV := httptest.NewRequest(http.MethodPost, "/api/velaplay/download/search", bytes.NewBufferString(`{"title":"无季数剧集","media_type":"tv","tmdb_id":"88888"}`))
	reqDLTV.Header.Set("Authorization", "Bearer velabox-secret-key")
	reqDLTV.Header.Set("Content-Type", "application/json")
	h.ServeHTTP(recDLTV, reqDLTV)
	if recDLTV.Code != http.StatusOK {
		t.Fatalf("download/search media_type=tv status=%d body=%s", recDLTV.Code, recDLTV.Body.String())
	}
	subs, _ := subStub.List("")
	var foundTV *model.Subscription
	for i := range subs {
		if subs[i].TMDBID == "88888" {
			foundTV = &subs[i]
			break
		}
	}
	if foundTV == nil || foundTV.MediaType != model.MediaTypeTV {
		t.Fatalf("expected TV subscription for media_type=tv without season, got %+v", foundTV)
	}

	// 5. Updating an existing subscription when Save fails MUST return HTTP 500 with accepted=false!
	subStub.mu.Lock()
	subStub.saveErr = errors.New("sqlite disk full")
	subStub.mu.Unlock()

	recDLFail := httptest.NewRecorder()
	reqDLFail := httptest.NewRequest(http.MethodPost, "/api/velaplay/download/search", bytes.NewBufferString(`{"title":"Existing Show","tmdb_id":"55555","media_type":"tv"}`))
	reqDLFail.Header.Set("Authorization", "Bearer velabox-secret-key")
	reqDLFail.Header.Set("Content-Type", "application/json")
	h.ServeHTTP(recDLFail, reqDLFail)
	if recDLFail.Code != http.StatusInternalServerError {
		t.Fatalf("expected 500 when updating existing subscription fails, got %d body=%s", recDLFail.Code, recDLFail.Body.String())
	}
	var failResp map[string]any
	_ = json.Unmarshal(recDLFail.Body.Bytes(), &failResp)
	if failResp["accepted"] != false {
		t.Fatalf("expected accepted=false on 500, got %+v", failResp)
	}
}

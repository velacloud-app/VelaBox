package server

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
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

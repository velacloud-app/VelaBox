package server

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"velabox/internal/config"
	"velabox/internal/embyaudit"
	"velabox/internal/model"
	"velabox/internal/updater"
)

func testBinaryForOS(tag string) []byte {
	var hdr []byte
	switch runtime.GOOS {
	case "darwin":
		hdr = []byte{0xcf, 0xfa, 0xed, 0xfe}
	case "windows":
		hdr = []byte{'M', 'Z', 0x90, 0x00}
	default:
		hdr = make([]byte, 20)
		copy(hdr[0:4], []byte{0x7f, 'E', 'L', 'F'})
		hdr[4] = 2 // ELFCLASS64
		hdr[5] = 1 // ELFDATA2LSB
		hdr[6] = 1
		var machine uint16 = updater.ELFMachineAMD64
		if runtime.GOARCH == "arm64" {
			machine = updater.ELFMachineARM64
		}
		hdr[18] = byte(machine & 0xff)
		hdr[19] = byte(machine >> 8)
	}
	out := append([]byte{}, hdr...)
	out = append(out, []byte("velabox-server-test:"+tag)...)
	out = append(out, bytes.Repeat([]byte{0x11}, 2048)...)
	return out
}

func TestSystemUpdateEndpointsAndHealthzIntegration(t *testing.T) {
	dir := t.TempDir()
	fakeExe := filepath.Join(dir, "velabox")
	oldBin := testBinaryForOS("1.2.0")
	if err := os.WriteFile(fakeExe, oldBin, 0o755); err != nil {
		t.Fatalf("write fake exe: %v", err)
	}
	newBin := testBinaryForOS("1.3.0")
	sum := sha256.Sum256(newBin)
	newSHA := hex.EncodeToString(sum[:])

	var feedSrv *httptest.Server
	feedSrv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/latest.json":
			w.Header().Set("ETag", `"v130"`)
			_ = json.NewEncoder(w).Encode(updater.Manifest{
				SchemaVersion: 1,
				Product:       "velabox",
				DisplayName:   "VelaBox",
				Channel:       "stable",
				Version:       "1.3.0",
				PublishedAt:   "2026-11-28T03:00:00Z",
				ReleaseNotes:  updater.ReleaseNotes{ZH: "新增自动更新", EN: "Auto update"},
				Platforms: map[string]updater.PlatformAsset{
					updater.CurrentPlatform(): {
						Status:   "available",
						URL:      feedSrv.URL + "/velabox-bin",
						Filename: "velabox-" + updater.CurrentPlatform(),
						SHA256:   newSHA,
						Size:     int64(len(newBin)),
						Format:   "binary",
					},
				},
			})
		case "/velabox-bin":
			_, _ = w.Write(newBin)
		default:
			http.NotFound(w, r)
		}
	}))
	defer feedSrv.Close()

	cfgMgr, err := config.NewManager(filepath.Join(dir, "config.yaml"))
	if err != nil {
		t.Fatalf("new config manager: %v", err)
	}
	if _, err := cfgMgr.Modify(func(c *config.Config) error {
		c.Server.Host = "127.0.0.1"
		c.AutoUpdate.FeedURL = feedSrv.URL + "/latest.json"
		return nil
	}); err != nil {
		t.Fatalf("set feed url: %v", err)
	}

	updMgr := updater.NewManager("v1.2.0",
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
		updater.WithDockerDetector(func() bool { return false }),
		updater.WithExecutablePath(func() (string, error) { return fakeExe, nil }),
		updater.WithEnvLookup(func(string) string { return "" }),
	)
	defer updMgr.Shutdown()

	srv := New(cfgMgr, Dependencies{
		Version: "v1.2.0",
		Updater: updMgr,
	})
	h := srv.Handler()

	// 1. Initial /healthz reports update_available=false.
	recH1 := doReq(t, h, http.MethodGet, "/healthz", nil, nil)
	if recH1.Code != http.StatusOK {
		t.Fatalf("/healthz failed: %d", recH1.Code)
	}
	hData1 := decodeAPIResp(t, recH1).Data.(map[string]any)
	if hData1["update_available"] != false {
		t.Fatalf("expected initial update_available=false, got %#v", hData1["update_available"])
	}

	// 2. GET /api/v1/system/update returns idle status + active_tasks summary.
	recStatus := doReq(t, h, http.MethodGet, "/api/v1/system/update", nil, nil)
	if recStatus.Code != http.StatusOK {
		t.Fatalf("GET update status failed: %d %s", recStatus.Code, recStatus.Body.String())
	}
	stData := decodeAPIResp(t, recStatus).Data.(map[string]any)
	if stData["status"] != "idle" || stData["current_version"] != "v1.2.0" {
		t.Fatalf("unexpected initial update status: %#v", stData)
	}
	if _, ok := stData["active_tasks"].(map[string]any); !ok {
		t.Fatalf("expected active_tasks summary in GET /api/v1/system/update, got %#v", stData)
	}

	// 3. POST /api/v1/system/update/check discovers 1.3.0 and flips /healthz update_available=true.
	recCheck := doReq(t, h, http.MethodPost, "/api/v1/system/update/check", nil, nil)
	if recCheck.Code != http.StatusOK {
		t.Fatalf("POST update check failed: %d %s", recCheck.Code, recCheck.Body.String())
	}
	chkData := decodeAPIResp(t, recCheck).Data.(map[string]any)
	if chkData["status"] != "available" || chkData["update_available"] != true {
		t.Fatalf("unexpected check snapshot: %#v", chkData)
	}
	recH2 := doReq(t, h, http.MethodGet, "/healthz", nil, nil)
	if decodeAPIResp(t, recH2).Data.(map[string]any)["update_available"] != true {
		t.Fatalf("expected /healthz update_available=true after check")
	}

	// 4. POST /api/v1/system/update/skip persists skipped_version to config & flips /healthz update_available=false.
	recSkip := doReq(t, h, http.MethodPost, "/api/v1/system/update/skip", map[string]any{"version": "1.3.0"}, nil)
	if recSkip.Code != http.StatusOK {
		t.Fatalf("POST update skip failed: %d %s", recSkip.Code, recSkip.Body.String())
	}
	if cfgMgr.Get().AutoUpdate.SkippedVersion != "1.3.0" {
		t.Fatalf("expected skipped_version persisted in config, got %q", cfgMgr.Get().AutoUpdate.SkippedVersion)
	}
	recH3 := doReq(t, h, http.MethodGet, "/healthz", nil, nil)
	if decodeAPIResp(t, recH3).Data.(map[string]any)["update_available"] != false {
		t.Fatalf("expected /healthz update_available=false after skip")
	}

	// Clear skip.
	recUnskip := doReq(t, h, http.MethodPost, "/api/v1/system/update/skip", map[string]any{"clear": true}, nil)
	if recUnskip.Code != http.StatusOK {
		t.Fatalf("POST update unskip failed: %d %s", recUnskip.Code, recUnskip.Body.String())
	}
	if cfgMgr.Get().AutoUpdate.SkippedVersion != "" {
		t.Fatalf("expected cleared skipped_version in config, got %q", cfgMgr.Get().AutoUpdate.SkippedVersion)
	}

	// 5. POST /api/v1/system/update/apply downloads, verifies, and swaps binary cleanly (loopback listen host).
	recApply := doReq(t, h, http.MethodPost, "/api/v1/system/update/apply", map[string]any{"restart": false}, nil)
	if recApply.Code != http.StatusOK {
		t.Fatalf("POST update apply failed: %d %s", recApply.Code, recApply.Body.String())
	}
	applyData := decodeAPIResp(t, recApply).Data.(map[string]any)
	if applyData["status"] != "ready_to_restart" {
		t.Fatalf("expected ready_to_restart, got %#v", applyData)
	}
	gotBin, err := os.ReadFile(fakeExe)
	if err != nil || !bytes.Equal(gotBin, newBin) {
		t.Fatalf("expected fake executable atomically updated")
	}

	// 6. Nil Updater gracefully returns 503 on update routes.
	srvNoUpd := New(cfgMgr, Dependencies{Version: "v1.2.0"})
	if rec503 := doReq(t, srvNoUpd.Handler(), http.MethodGet, "/api/v1/system/update", nil, nil); rec503.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 when Updater is nil, got %d", rec503.Code)
	}
}

func TestPutConfigImmutableFeedURL(t *testing.T) {
	dir := t.TempDir()
	cfgMgr, err := config.NewManager(filepath.Join(dir, "config.yaml"))
	if err != nil {
		t.Fatalf("new config manager: %v", err)
	}
	const initialFeed = "https://download.velacloud.app/velabox/latest.json"
	if _, err := cfgMgr.Modify(func(c *config.Config) error {
		c.AutoUpdate.FeedURL = initialFeed
		return nil
	}); err != nil {
		t.Fatalf("seed feed url: %v", err)
	}

	srv := New(cfgMgr, Dependencies{Version: "v1.2.0"})
	h := srv.Handler()

	// 1. Reject arbitrary HTTPS attacker host via Web API.
	for _, attempt := range []string{
		"https://attacker.example.com/velabox/latest.json",
		"http://evil.example.com/latest.json",
		"",
	} {
		rec := doReq(t, h, http.MethodPut, "/api/v1/config", map[string]any{
			"auto_update": map[string]any{
				"feed_url": attempt,
			},
		}, nil)
		if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "auto_update.feed_url") {
			t.Fatalf("expected 400 rejecting feed_url=%q change, got %d %s", attempt, rec.Code, rec.Body.String())
		}
		if got := cfgMgr.Get().AutoUpdate.FeedURL; got != initialFeed {
			t.Fatalf("feed_url mutated on rejected PUT: got %q, want %q", got, initialFeed)
		}
	}

	// 2. Saving unrelated fields or sending identical feed_url succeeds and preserves initialFeed.
	recOK1 := doReq(t, h, http.MethodPut, "/api/v1/config", map[string]any{
		"auto_update": map[string]any{
			"enabled":              true,
			"check_interval_hours": 12,
			"feed_url":             initialFeed,
		},
	}, nil)
	if recOK1.Code != http.StatusOK {
		t.Fatalf("expected 200 when feed_url unchanged, got %d %s", recOK1.Code, recOK1.Body.String())
	}
	if cfgMgr.Get().AutoUpdate.CheckIntervalHours != 12 || cfgMgr.Get().AutoUpdate.FeedURL != initialFeed {
		t.Fatalf("unexpected config after valid PUT: %+v", cfgMgr.Get().AutoUpdate)
	}

	// 3. Omitting auto_update.feed_url preserves existing feed_url.
	recOK2 := doReq(t, h, http.MethodPut, "/api/v1/config", map[string]any{
		"server": map[string]any{"log_level": "debug"},
	}, nil)
	if recOK2.Code != http.StatusOK || cfgMgr.Get().AutoUpdate.FeedURL != initialFeed {
		t.Fatalf("expected 200 preserving feed_url, got %d feed=%q", recOK2.Code, cfgMgr.Get().AutoUpdate.FeedURL)
	}
}

func TestSystemUpdateAuth401NonLoopback403AndCSRF(t *testing.T) {
	t.Setenv(envAllowWebSelfUpdate, "")

	dir := t.TempDir()
	fakeExe := filepath.Join(dir, "velabox")
	_ = os.WriteFile(fakeExe, testBinaryForOS("1.2.0"), 0o755)
	newBin := testBinaryForOS("1.3.0")
	sum := sha256.Sum256(newBin)
	newSHA := hex.EncodeToString(sum[:])

	var feedSrv *httptest.Server
	feedSrv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/latest.json":
			_ = json.NewEncoder(w).Encode(updater.Manifest{
				SchemaVersion: 1,
				Product:       "velabox",
				Version:       "1.3.0",
				Platforms: map[string]updater.PlatformAsset{
					updater.CurrentPlatform(): {
						Status: "available",
						URL:    feedSrv.URL + "/bin",
						SHA256: newSHA,
						Size:   int64(len(newBin)),
					},
				},
			})
		case "/bin":
			_, _ = w.Write(newBin)
		}
	}))
	defer feedSrv.Close()

	makeSrv := func(host, apiKey string) (*Server, *updater.Manager) {
		cfgMgr, err := config.NewManager(filepath.Join(t.TempDir(), "config.yaml"))
		if err != nil {
			t.Fatalf("new config manager: %v", err)
		}
		_, _ = cfgMgr.Modify(func(c *config.Config) error {
			c.Server.Host = host
			c.Server.APIKey = apiKey
			c.AutoUpdate.FeedURL = feedSrv.URL + "/latest.json"
			return nil
		})
		upd := updater.NewManager("v1.2.0",
			updater.WithConfigProvider(func() updater.Settings {
				au := cfgMgr.ReadOnly().AutoUpdate
				return updater.Settings{Enabled: au.Enabled, FeedURL: au.FeedURL}
			}),
			updater.WithDockerDetector(func() bool { return false }),
			updater.WithExecutablePath(func() (string, error) { return fakeExe, nil }),
			updater.WithEnvLookup(func(string) string { return "" }),
		)
		t.Cleanup(upd.Shutdown)
		return New(cfgMgr, Dependencies{Version: "v1.2.0", Updater: upd}), upd
	}

	// 1. Non-loopback (0.0.0.0) + empty server.api_key -> POST /apply refused with HTTP 403 & Chinese guidance.
	srvUnauth, _ := makeSrv("0.0.0.0", "")
	hUnauth := srvUnauth.Handler()
	if recChk := doReq(t, hUnauth, http.MethodPost, "/api/v1/system/update/check", nil, nil); recChk.Code != http.StatusOK {
		t.Fatalf("expected check allowed without apply, got %d %s", recChk.Code, recChk.Body.String())
	}
	rec403 := doReq(t, hUnauth, http.MethodPost, "/api/v1/system/update/apply", map[string]any{"restart": false}, nil)
	if rec403.Code != http.StatusForbidden || !strings.Contains(rec403.Body.String(), "server.api_key") {
		t.Fatalf("expected 403 advising server.api_key on non-loopback apply, got %d %s", rec403.Code, rec403.Body.String())
	}

	// GET /api/v1/system/update also surfaces web_self_update_blocked_reason.
	recGetUnauth := doReq(t, hUnauth, http.MethodGet, "/api/v1/system/update", nil, nil)
	if !strings.Contains(recGetUnauth.Body.String(), "web_self_update_blocked_reason") {
		t.Fatalf("expected web_self_update_blocked_reason in status response, got %s", recGetUnauth.Body.String())
	}

	// 2. Explicit VELABOX_ALLOW_WEB_SELF_UPDATE=true unlocks non-loopback apply.
	t.Setenv(envAllowWebSelfUpdate, "true")
	recOptIn := doReq(t, hUnauth, http.MethodPost, "/api/v1/system/update/apply", map[string]any{"restart": false}, nil)
	if recOptIn.Code != http.StatusOK {
		t.Fatalf("expected 200 with VELABOX_ALLOW_WEB_SELF_UPDATE=true, got %d %s", recOptIn.Code, recOptIn.Body.String())
	}
	t.Setenv(envAllowWebSelfUpdate, "")

	// 3. When server.api_key is configured, all /api/v1/system/update* routes enforce 401 without valid key.
	_ = os.WriteFile(fakeExe, testBinaryForOS("1.2.0"), 0o755)
	srvAuth, _ := makeSrv("0.0.0.0", "secret-update-key")
	hAuth := srvAuth.Handler()
	for _, ep := range []struct{ method, path string }{
		{http.MethodGet, "/api/v1/system/update"},
		{http.MethodPost, "/api/v1/system/update/check"},
		{http.MethodPost, "/api/v1/system/update/apply"},
		{http.MethodPost, "/api/v1/system/update/skip"},
		{http.MethodPost, "/api/v1/system/update/cancel"},
	} {
		if rec := doReq(t, hAuth, ep.method, ep.path, nil, nil); rec.Code != http.StatusUnauthorized {
			t.Fatalf("%s %s expected 401 without API key, got %d", ep.method, ep.path, rec.Code)
		}
		if rec := doReq(t, hAuth, ep.method, ep.path, nil, map[string]string{"X-API-Key": "wrong"}); rec.Code != http.StatusUnauthorized {
			t.Fatalf("%s %s expected 401 with wrong API key, got %d", ep.method, ep.path, rec.Code)
		}
	}

	// With valid API key, non-loopback apply succeeds!
	authHdr := map[string]string{"X-API-Key": "secret-update-key"}
	if rec := doReq(t, hAuth, http.MethodPost, "/api/v1/system/update/check", nil, authHdr); rec.Code != http.StatusOK {
		t.Fatalf("authenticated check failed: %d %s", rec.Code, rec.Body.String())
	}
	if rec := doReq(t, hAuth, http.MethodPost, "/api/v1/system/update/apply", map[string]any{"restart": false}, authHdr); rec.Code != http.StatusOK {
		t.Fatalf("authenticated non-loopback apply failed: %d %s", rec.Code, rec.Body.String())
	}

	// 4. Same-origin CSRF validation blocks cross-origin Origin / Sec-Fetch-Site on all mutating POST endpoints.
	for _, path := range []string{
		"/api/v1/system/update/check",
		"/api/v1/system/update/apply",
		"/api/v1/system/update/skip",
		"/api/v1/system/update/cancel",
	} {
		recCrossOrigin := doReq(t, hAuth, http.MethodPost, path, nil, map[string]string{
			"X-API-Key": "secret-update-key",
			"Origin":    "https://evil.attacker.invalid",
		})
		if recCrossOrigin.Code != http.StatusForbidden {
			t.Fatalf("POST %s expected 403 on cross-origin Origin, got %d %s", path, recCrossOrigin.Code, recCrossOrigin.Body.String())
		}

		recNullOrigin := doReq(t, hAuth, http.MethodPost, path, nil, map[string]string{
			"X-API-Key": "secret-update-key",
			"Origin":    "null",
		})
		if recNullOrigin.Code != http.StatusForbidden {
			t.Fatalf("POST %s expected 403 on Origin: null, got %d", path, recNullOrigin.Code)
		}

		recCrossSite := doReq(t, hAuth, http.MethodPost, path, nil, map[string]string{
			"X-API-Key":      "secret-update-key",
			"Sec-Fetch-Site": "cross-site",
		})
		if recCrossSite.Code != http.StatusForbidden {
			t.Fatalf("POST %s expected 403 on Sec-Fetch-Site: cross-site, got %d", path, recCrossSite.Code)
		}
	}

	// Same-origin headers match httptest default Host ("example.com") and succeed.
	recSameOrigin := doReq(t, hAuth, http.MethodPost, "/api/v1/system/update/check", nil, map[string]string{
		"X-API-Key":      "secret-update-key",
		"Origin":         "http://example.com",
		"Sec-Fetch-Site": "same-origin",
	})
	if recSameOrigin.Code != http.StatusOK {
		t.Fatalf("expected same-origin check to succeed, got %d %s", recSameOrigin.Code, recSameOrigin.Body.String())
	}
}

type mockOrganizerActivity struct {
	mockOrganizer
	active int
}

func (m *mockOrganizerActivity) ActiveRuns() int { return m.active }

type mockAuditRunning struct {
	mockEmbyAudit
	running bool
}

func (m *mockAuditRunning) GetStatus() embyaudit.AuditRunStatus {
	return embyaudit.AuditRunStatus{Running: m.running}
}

func TestSystemUpdateCancelEndpointAndActiveTasksSummary(t *testing.T) {
	dir := t.TempDir()
	fakeExe := filepath.Join(dir, "velabox")
	_ = os.WriteFile(fakeExe, testBinaryForOS("1.2.0"), 0o755)
	newBin := testBinaryForOS("1.3.0")
	sum := sha256.Sum256(newBin)
	newSHA := hex.EncodeToString(sum[:])

	dlStarted := make(chan struct{})
	var startOnce sync.Once
	var feedSrv *httptest.Server
	feedSrv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/latest.json":
			_ = json.NewEncoder(w).Encode(updater.Manifest{
				SchemaVersion: 1,
				Product:       "velabox",
				Version:       "1.3.0",
				Platforms: map[string]updater.PlatformAsset{
					updater.CurrentPlatform(): {
						Status: "available",
						URL:    feedSrv.URL + "/slow-bin",
						SHA256: newSHA,
						Size:   int64(len(newBin)),
					},
				},
			})
		case "/slow-bin":
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(newBin)))
			_, _ = w.Write(newBin[:64])
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
			startOnce.Do(func() { close(dlStarted) })
			<-r.Context().Done()
		}
	}))
	defer feedSrv.Close()

	cfgMgr, err := config.NewManager(filepath.Join(dir, "config.yaml"))
	if err != nil {
		t.Fatalf("new config manager: %v", err)
	}
	_, _ = cfgMgr.Modify(func(c *config.Config) error {
		c.Server.Host = "127.0.0.1"
		c.AutoUpdate.FeedURL = feedSrv.URL + "/latest.json"
		return nil
	})

	updMgr := updater.NewManager("v1.2.0",
		updater.WithConfigProvider(func() updater.Settings {
			return updater.Settings{Enabled: true, FeedURL: cfgMgr.ReadOnly().AutoUpdate.FeedURL}
		}),
		updater.WithDockerDetector(func() bool { return false }),
		updater.WithExecutablePath(func() (string, error) { return fakeExe, nil }),
		updater.WithEnvLookup(func(string) string { return "" }),
	)
	defer updMgr.Shutdown()

	srv := New(cfgMgr, Dependencies{
		Version: "v1.2.0",
		Updater: updMgr,
		Organizer: &mockOrganizerActivity{
			active: 1,
		},
		EmbyAudit: &mockAuditRunning{running: true},
		Brush: &mockBrush{
			tasks: map[int64]model.BrushTask{
				1: {ID: 1, Name: "ActiveBrush", State: "Y"},
				2: {ID: 2, Name: "PausedBrush", State: "N"},
			},
		},
		Download: &mockDownload{
			tasks: []model.DownloadTask{
				{Hash: "h1", Title: "Movie1", State: "downloading"},
				{Hash: "h2", Title: "Movie2", State: "metaDL"},
				{Hash: "h3", Title: "Done", State: "uploading"},
			},
		},
	})
	h := srv.Handler()

	// 1. GET /api/v1/system/update returns authoritative backend active_tasks breakdown.
	recStatus := doReq(t, h, http.MethodGet, "/api/v1/system/update", nil, nil)
	if recStatus.Code != http.StatusOK {
		t.Fatalf("GET status failed: %d %s", recStatus.Code, recStatus.Body.String())
	}
	data := decodeAPIResp(t, recStatus).Data.(map[string]any)
	at := data["active_tasks"].(map[string]any)
	if at["organizing"].(float64) != 1 || at["auditing"].(float64) != 1 || at["brushing"].(float64) != 1 || at["downloading"].(float64) != 2 || at["total"].(float64) != 5 {
		t.Fatalf("unexpected active_tasks summary: %#v", at)
	}

	// 2. Idle cancel returns canceled=false.
	recIdleCancel := doReq(t, h, http.MethodPost, "/api/v1/system/update/cancel", nil, nil)
	if recIdleCancel.Code != http.StatusOK {
		t.Fatalf("idle cancel failed: %d %s", recIdleCancel.Code, recIdleCancel.Body.String())
	}
	if decodeAPIResp(t, recIdleCancel).Data.(map[string]any)["canceled"] != false {
		t.Fatalf("expected canceled=false when idle")
	}

	// 3. Check + async apply + cancel mid-download.
	if recChk := doReq(t, h, http.MethodPost, "/api/v1/system/update/check", nil, nil); recChk.Code != http.StatusOK {
		t.Fatalf("check failed: %d", recChk.Code)
	}
	recAsync := doReq(t, h, http.MethodPost, "/api/v1/system/update/apply", map[string]any{"async": true, "restart": false}, nil)
	if recAsync.Code != http.StatusAccepted {
		t.Fatalf("async apply expected 202, got %d %s", recAsync.Code, recAsync.Body.String())
	}

	select {
	case <-dlStarted:
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for async download to start")
	}

	recCancel := doReq(t, h, http.MethodPost, "/api/v1/system/update/cancel", nil, nil)
	if recCancel.Code != http.StatusOK {
		t.Fatalf("POST /api/v1/system/update/cancel failed: %d %s", recCancel.Code, recCancel.Body.String())
	}
	cancelData := decodeAPIResp(t, recCancel).Data.(map[string]any)
	if cancelData["canceled"] != true || cancelData["status"] != "available" {
		t.Fatalf("expected canceled=true and status=available, got %#v", cancelData)
	}
}

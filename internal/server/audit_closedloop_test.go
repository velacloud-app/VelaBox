package server

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"velabox/internal/brush"
	"velabox/internal/config"
	"velabox/internal/download"
	"velabox/internal/embyaudit"
	"velabox/internal/model"
	"velabox/internal/organizer"
	"velabox/internal/storage"
	"velabox/internal/store"
	"velabox/internal/updater"
)

// TestPosterProxyEmptyDataNilErrNoPanic verifies Area 3 P0-1:
// ProxyAllowedPoster returning (nil, "", "", nil) must return 404 without panicking.
func TestPosterProxyEmptyDataNilErrNoPanic(t *testing.T) {
	cfgMgr, err := config.NewManager(filepath.Join(t.TempDir(), "config.yaml"))
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	mock := &interactiveSubMock{
		mockSubscribe: newMockSubscribe(),
		proxyFn: func(ctx context.Context, rawURL string) ([]byte, string, string, error) {
			return nil, "", "", nil
		},
	}
	srv := New(cfgMgr, Dependencies{Subscribe: mock})

	rec := doReq(t, srv.Handler(), http.MethodGet, "/api/v1/poster?url=https://img1.doubanio.com/view/photo/m_ratio_poster/public/p123.jpg", nil, nil)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("expected 404 when poster proxy returns empty data with nil error, got %d: %s", rec.Code, rec.Body.String())
	}
}

// TestMediaSubtitleVTTRemuxStartSecAndStartMSOffset verifies Area 2 P0-1:
// ?start_sec= (including >10min such as 1800s) and ?start_ms= subtract the remux -ss base offset
// before applying user fine-tune offset_ms, dropping cues whose shifted end <= 0 and clamping start >= 0.
func TestMediaSubtitleVTTRemuxStartSecAndStartMSOffset(t *testing.T) {
	env := newMediaStorageTestEnv(t, "")

	// Overwrite sidecar SRT with cues before, spanning, and after 30:00 (1800s).
	srt := strings.Join([]string{
		"1",
		"00:10:00,000 --> 00:10:05,000",
		"Before seek point (must be dropped)",
		"",
		"2",
		"00:29:58,000 --> 00:30:02,000",
		"Spans seek boundary",
		"",
		"3",
		"00:30:10,000 --> 00:30:15,000",
		"After seek point",
		"",
	}, "\n")
	if err := os.WriteFile(env.subFile, []byte(srt), 0o644); err != nil {
		t.Fatalf("write srt: %v", err)
	}
	if _, err := env.mediaSvc.ScanAll(context.Background(), false); err != nil {
		t.Fatalf("ScanAll: %v", err)
	}
	items, _, err := env.mediaSvc.QueryItems(store.MediaItemQuery{ItemType: "movie", Limit: 5})
	if err != nil || len(items) == 0 {
		t.Fatalf("QueryItems movies: %d err=%v", len(items), err)
	}
	detail, err := env.mediaSvc.GetDetail(context.Background(), items[0].ID, "default", "http://localhost:3000")
	if err != nil || len(detail.Item.Subtitles) == 0 {
		t.Fatalf("GetDetail subtitles: err=%v count=%d", err, len(detail.Item.Subtitles))
	}
	subID := detail.Item.Subtitles[0].ID

	// 1. start_sec=1800 (30m > 10m fine-tune clamp!) with no user offset_ms.
	rec := doReq(t, env.srv.Handler(), http.MethodGet, "/api/v1/media/subtitles/"+subID+"/vtt?start_sec=1800", nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET vtt start_sec=1800 status=%d body=%s", rec.Code, rec.Body.String())
	}
	vtt := rec.Body.String()
	if strings.Contains(vtt, "Before seek point") {
		t.Fatalf("expected cue ending before 1800s to be dropped, got:\n%s", vtt)
	}
	if !strings.Contains(vtt, "00:00:00.000 --> 00:00:02.000\nSpans seek boundary") {
		t.Fatalf("expected boundary cue clamped to 00:00:00.000 --> 00:00:02.000, got:\n%s", vtt)
	}
	if !strings.Contains(vtt, "00:00:10.000 --> 00:00:15.000\nAfter seek point") {
		t.Fatalf("expected post-seek cue shifted to 00:00:10.000 --> 00:00:15.000, got:\n%s", vtt)
	}

	// 2. start_sec=1800 combined with fine-tune offset_ms=+500.
	rec2 := doReq(t, env.srv.Handler(), http.MethodGet, "/api/v1/media/subtitles/"+subID+"/vtt?start_sec=1800&offset_ms=500", nil, nil)
	if rec2.Code != http.StatusOK {
		t.Fatalf("GET vtt start_sec=1800&offset_ms=500 status=%d", rec2.Code)
	}
	vtt2 := rec2.Body.String()
	if !strings.Contains(vtt2, "00:00:00.000 --> 00:00:02.500\nSpans seek boundary") {
		t.Fatalf("expected boundary cue shifted to 00:00:00.000 --> 00:00:02.500, got:\n%s", vtt2)
	}
	if !strings.Contains(vtt2, "00:00:10.500 --> 00:00:15.500\nAfter seek point") {
		t.Fatalf("expected post-seek cue shifted to 00:00:10.500 --> 00:00:15.500, got:\n%s", vtt2)
	}

	// 3. Suffix route /{subID}.vtt with start_ms=1800000 and negative fine-tune offset_ms=-2500
	// drops the boundary cue (end becomes -500ms <= 0) and shifts the 30:10 cue to 00:00:07.500.
	rec3 := doReq(t, env.srv.Handler(), http.MethodGet, "/api/v1/media/subtitles/"+subID+".vtt?start_ms=1800000&offset_ms=-2500", nil, nil)
	if rec3.Code != http.StatusOK {
		t.Fatalf("GET suffix vtt status=%d", rec3.Code)
	}
	vtt3 := rec3.Body.String()
	if strings.Contains(vtt3, "Spans seek boundary") {
		t.Fatalf("expected boundary cue with end <= 0 dropped, got:\n%s", vtt3)
	}
	if !strings.Contains(vtt3, "00:00:07.500 --> 00:00:12.500\nAfter seek point") {
		t.Fatalf("expected post-seek cue shifted to 00:00:07.500 --> 00:00:12.500, got:\n%s", vtt3)
	}
}

type spyCapabilitiesMedia struct {
	*testMediaServiceAdapter
	capsCalls    atomic.Int32
	refreshCalls atomic.Int32
	scanRunning  atomic.Bool
	activeXcodes atomic.Int32
	activeStream atomic.Int32
}

func (m *spyCapabilitiesMedia) Capabilities() model.MediaCapabilities {
	m.capsCalls.Add(1)
	return model.MediaCapabilities{
		FFmpegAvailable:  false,
		ActiveTranscodes: int(m.activeXcodes.Load()),
		ActiveStreams:    int(m.activeStream.Load()),
	}
}

func (m *spyCapabilitiesMedia) RefreshCapabilities() model.MediaCapabilities {
	m.refreshCalls.Add(1)
	return model.MediaCapabilities{
		FFmpegAvailable: true,
		FFmpegPath:      "/usr/bin/ffmpeg-refreshed",
	}
}

func (m *spyCapabilitiesMedia) GetScanStatus() model.MediaScanStatus {
	return model.MediaScanStatus{Running: m.scanRunning.Load()}
}

// TestMediaCapabilitiesRefreshParam verifies Area 2 P1-1:
// GET /api/v1/media/capabilities?refresh=1 (and refresh=true) invokes MediaCapabilitiesRefresher.
func TestMediaCapabilitiesRefreshParam(t *testing.T) {
	cfgMgr, err := config.NewManager(filepath.Join(t.TempDir(), "config.yaml"))
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	spy := &spyCapabilitiesMedia{}
	srv := New(cfgMgr, Dependencies{Media: spy})

	// Default call uses cached Capabilities().
	rec1 := doReq(t, srv.Handler(), http.MethodGet, "/api/v1/media/capabilities", nil, nil)
	if rec1.Code != http.StatusOK {
		t.Fatalf("GET capabilities status=%d", rec1.Code)
	}
	if spy.capsCalls.Load() != 1 || spy.refreshCalls.Load() != 0 {
		t.Fatalf("expected capsCalls=1 refreshCalls=0, got %d/%d", spy.capsCalls.Load(), spy.refreshCalls.Load())
	}

	// ?refresh=1 calls RefreshCapabilities().
	rec2 := doReq(t, srv.Handler(), http.MethodGet, "/api/v1/media/capabilities?refresh=1", nil, nil)
	if rec2.Code != http.StatusOK {
		t.Fatalf("GET capabilities?refresh=1 status=%d", rec2.Code)
	}
	if spy.refreshCalls.Load() != 1 || !strings.Contains(rec2.Body.String(), "ffmpeg-refreshed") {
		t.Fatalf("expected RefreshCapabilities called once, got refreshCalls=%d body=%s", spy.refreshCalls.Load(), rec2.Body.String())
	}

	// ?refresh=true also calls RefreshCapabilities().
	rec3 := doReq(t, srv.Handler(), http.MethodGet, "/api/v1/media/capabilities?refresh=true", nil, nil)
	if rec3.Code != http.StatusOK || spy.refreshCalls.Load() != 2 {
		t.Fatalf("expected refreshCalls=2 for refresh=true, got %d status=%d", spy.refreshCalls.Load(), rec3.Code)
	}
}

// TestMatchesQBTorrentFilterStoppedAliases verifies Area 3 P1-5:
// pausedDL <-> stoppedDL and pausedUP <-> stoppedUP match symmetrically for qBittorrent v5.
func TestMatchesQBTorrentFilterStoppedAliases(t *testing.T) {
	cases := []struct {
		state  string
		filter string
		want   bool
	}{
		{"stoppedDL", "pausedDL", true},
		{"pausedDL", "stoppedDL", true},
		{"stoppedDL", "stoppedDL", true},
		{"pausedDL", "pausedDL", true},
		{"stoppedUP", "pausedUP", true},
		{"pausedUP", "stoppedUP", true},
		{"stoppedUP", "stoppedUP", true},
		{"pausedUP", "pausedUP", true},
		{"stoppedDL", "pausedUP", false},
		{"stoppedUP", "pausedDL", false},
		{"downloading", "pausedDL", false},
		{"uploading", "uploading", true},
	}
	for _, tc := range cases {
		tor := &model.QBTorrent{Name: "Test", State: tc.state}
		if got := matchesQBTorrentFilter(tor, "", tc.filter, ""); got != tc.want {
			t.Errorf("matchesQBTorrentFilter(state=%q, filter=%q) = %v, want %v", tc.state, tc.filter, got, tc.want)
		}
	}

	// End-to-end check via GET /api/v1/qb/torrents?state=pausedDL
	env := newTestEnv(t)
	env.dl.torrents = []model.QBTorrent{
		{Hash: "h1", Name: "StoppedDLItem", State: "stoppedDL"},
		{Hash: "h2", Name: "StoppedUPItem", State: "stoppedUP"},
		{Hash: "h3", Name: "ActiveDLItem", State: "downloading"},
	}
	rec := doReq(t, env.srv.Handler(), http.MethodGet, "/api/v1/qb/torrents?state=pausedDL", nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET qb torrents status=%d", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), "StoppedDLItem") || strings.Contains(rec.Body.String(), "StoppedUPItem") || strings.Contains(rec.Body.String(), "ActiveDLItem") {
		t.Fatalf("unexpected filtered torrents body: %s", rec.Body.String())
	}
}

// TestFilterDownloadTasksInMemFailedFilter verifies Area 3 P2-4:
// organized="failed" and organized="error" match SQLite semantics.
func TestFilterDownloadTasksInMemFailedFilter(t *testing.T) {
	tasks := []model.DownloadTask{
		{Hash: "ok", Name: "Organized", Organized: true, OrganizeRetryCount: 2, OrganizeError: "old error"},
		{Hash: "pending", Name: "PendingClean", Organized: false, OrganizeRetryCount: 0, OrganizeError: ""},
		{Hash: "retry", Name: "RetryOnly", Organized: false, OrganizeRetryCount: 1, OrganizeError: ""},
		{Hash: "err", Name: "ErrOnly", Organized: false, OrganizeRetryCount: 0, OrganizeError: "ai parse failed"},
		{Hash: "both", Name: "BothFailed", Organized: false, OrganizeRetryCount: 3, OrganizeError: "permission denied"},
	}

	for _, filter := range []string{"failed", "error", "FAILED"} {
		got := filterDownloadTasksInMem(tasks, "", filter)
		if len(got) != 3 {
			t.Fatalf("filter=%q expected 3 failed tasks, got %d: %+v", filter, len(got), got)
		}
		for _, item := range got {
			if item.Hash == "ok" || item.Hash == "pending" {
				t.Fatalf("filter=%q unexpectedly included task %q", filter, item.Hash)
			}
		}
	}

	// Verify HTTP endpoint fallback path matches.
	env := newTestEnv(t)
	env.dl.tasks = tasks
	rec := doReq(t, env.srv.Handler(), http.MethodGet, "/api/v1/qb/tasks?organized=failed", nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/qb/tasks?organized=failed status=%d", rec.Code)
	}
	body := rec.Body.String()
	if strings.Contains(body, "PendingClean") || strings.Contains(body, `"Organized"`) ||
		!strings.Contains(body, "RetryOnly") || !strings.Contains(body, "ErrOnly") || !strings.Contains(body, "BothFailed") {
		t.Fatalf("unexpected failed tasks response: %s", body)
	}
}

// TestPutConfigFullJSONDeletesOptionalKeysAndPreservesSecretsAndFeedURL verifies Area 4 P1-5:
// Deleting optional keys in full JSON (like 高级 JSON) clears them instead of leaving stale values.
func TestPutConfigFullJSONDeletesOptionalKeysAndPreservesSecretsAndFeedURL(t *testing.T) {
	env := newTestEnv(t)
	const initialFeed = "https://download.velacloud.app/velabox/latest.json"
	if _, err := env.cfgMgr.Modify(func(c *config.Config) error {
		c.MTeam.APIKey = "mt-real-secret"
		c.MTeam.Proxy = "http://127.0.0.1:7890"
		c.TMDB.Proxy = "http://127.0.0.1:7891"
		c.Organizer.IgnoredPaths = []string{"/media/skip-me"}
		c.StorageGuard.WatchPaths = []string{"/mnt/disk1"}
		c.AutoUpdate.FeedURL = initialFeed
		return nil
	}); err != nil {
		t.Fatalf("seed config: %v", err)
	}

	// Fetch masked full config JSON as the Web UI 高级 JSON editor does.
	recGet := doReq(t, env.srv.Handler(), http.MethodGet, "/api/v1/config", nil, nil)
	if recGet.Code != http.StatusOK {
		t.Fatalf("GET config failed: %d", recGet.Code)
	}
	var rawEnv struct {
		Data map[string]any `json:"data"`
	}
	if err := json.Unmarshal(recGet.Body.Bytes(), &rawEnv); err != nil {
		t.Fatalf("unmarshal full config map: %v", err)
	}

	// Delete optional keys inside sections AND delete auto_update.feed_url (omitted) AND delete tmdb section.
	delete(rawEnv.Data["mteam"].(map[string]any), "proxy")
	delete(rawEnv.Data["organizer"].(map[string]any), "ignored_paths")
	delete(rawEnv.Data["storage_guard"].(map[string]any), "watch_paths")
	delete(rawEnv.Data["auto_update"].(map[string]any), "feed_url")
	delete(rawEnv.Data, "tmdb")

	recPut := doReq(t, env.srv.Handler(), http.MethodPut, "/api/v1/config", rawEnv.Data, nil)
	if recPut.Code != http.StatusOK {
		t.Fatalf("PUT full config with deleted optional keys failed: %d %s", recPut.Code, recPut.Body.String())
	}

	after := env.cfgMgr.Get()
	if after.MTeam.Proxy != "" {
		t.Fatalf("expected deleted mteam.proxy cleared, got %q", after.MTeam.Proxy)
	}
	if len(after.Organizer.IgnoredPaths) != 0 {
		t.Fatalf("expected deleted organizer.ignored_paths cleared, got %v", after.Organizer.IgnoredPaths)
	}
	if len(after.StorageGuard.WatchPaths) != 0 {
		t.Fatalf("expected deleted storage_guard.watch_paths cleared, got %v", after.StorageGuard.WatchPaths)
	}
	if after.TMDB.Proxy != "" {
		t.Fatalf("expected deleted tmdb section proxy cleared, got %q", after.TMDB.Proxy)
	}
	if after.MTeam.APIKey != "mt-real-secret" {
		t.Fatalf("expected masked mteam.api_key preserved, got %q", after.MTeam.APIKey)
	}
	if after.AutoUpdate.FeedURL != initialFeed {
		t.Fatalf("expected omitted auto_update.feed_url preserved, got %q", after.AutoUpdate.FeedURL)
	}
}

// TestValidateConfigUpdateStorageGuardTargetPercentFloor verifies Area 4 P2-6:
// StorageGuard.TargetPercent must be >= 50 (when non-zero) and < TriggerPercent.
func TestValidateConfigUpdateStorageGuardTargetPercentFloor(t *testing.T) {
	env := newTestEnv(t)

	for _, bad := range []float64{-10, 10, 49.9, 96, 98} {
		rec := doReq(t, env.srv.Handler(), http.MethodPut, "/api/v1/config", map[string]any{
			"storage_guard": map[string]any{
				"trigger_percent": 96.0,
				"target_percent":  bad,
			},
		}, nil)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("expected 400 for target_percent=%v, got %d: %s", bad, rec.Code, rec.Body.String())
		}
	}

	for _, good := range []float64{0, 50, 85} {
		rec := doReq(t, env.srv.Handler(), http.MethodPut, "/api/v1/config", map[string]any{
			"storage_guard": map[string]any{
				"trigger_percent": 96.0,
				"target_percent":  good,
			},
		}, nil)
		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200 for target_percent=%v, got %d: %s", good, rec.Code, rec.Body.String())
		}
	}
}

type configurableStorageGuardStub struct {
	report  *model.DiskCleanupReport
	err     error
	running bool
}

func (g *configurableStorageGuardStub) Status(ctx context.Context) model.StorageGuardStatus {
	return model.StorageGuardStatus{Enabled: true, Running: g.running}
}

func (g *configurableStorageGuardStub) RunCleanup(ctx context.Context, trigger string, dryRun bool, forceRun bool) (*model.DiskCleanupReport, error) {
	if g.err != nil {
		return nil, g.err
	}
	return g.report, nil
}

func (g *configurableStorageGuardStub) ListLogs(limit int) ([]model.DiskCleanupReport, error) {
	return nil, nil
}

type countingDownloadMock struct {
	mockDownload
	listCalls atomic.Int32
}

func (m *countingDownloadMock) ListTorrents(ctx context.Context) ([]model.QBTorrent, error) {
	m.listCalls.Add(1)
	return m.mockDownload.ListTorrents(ctx)
}

// TestStorageCleanupDryRunCachePreservationAnd409ChineseMessage verifies Area 1 P0-1 & P1-3:
// - When report.DryRun == true (even if request passed dry_run=false), caches are preserved.
// - When report.DryRun == false, BOTH dashboard cache and qB torrents cache are invalidated.
// - On storage.ErrAlreadyRunning, returns HTTP 409 with Chinese message "磁盘空间清理已在运行中，请稍候".
func TestStorageCleanupDryRunCachePreservationAnd409ChineseMessage(t *testing.T) {
	cfgMgr, err := config.NewManager(filepath.Join(t.TempDir(), "config.yaml"))
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	dl := &countingDownloadMock{
		mockDownload: mockDownload{
			torrents: []model.QBTorrent{{Hash: "h1", Name: "Pack", State: "uploading"}},
		},
	}
	sg := &configurableStorageGuardStub{}
	srv := New(cfgMgr, Dependencies{
		Download:          dl,
		StorageGuard:      sg,
		DashboardCacheTTL: 30 * time.Second,
	})
	h := srv.Handler()

	// Prime both dashboard cache and paged qB torrents cache.
	if rec := doReq(t, h, http.MethodGet, "/api/v1/dashboard", nil, nil); rec.Code != http.StatusOK {
		t.Fatalf("prime dashboard: %d", rec.Code)
	}
	if rec := doReq(t, h, http.MethodGet, "/api/v1/qb/torrents?page=1&page_size=20", nil, nil); rec.Code != http.StatusOK {
		t.Fatalf("prime qb torrents: %d", rec.Code)
	}
	baseDashStatus := dl.statusCalls.Load()
	baseQBLists := dl.listCalls.Load()

	// 1. Global dry-run override: request asks dry_run=false, but backend returns report.DryRun=true.
	sg.report = &model.DiskCleanupReport{DryRun: true, Trigger: "manual"}
	recDry := doReq(t, h, http.MethodPost, "/api/v1/storage/cleanup", map[string]any{"dry_run": false}, nil)
	if recDry.Code != http.StatusOK {
		t.Fatalf("dry-run cleanup failed: %d %s", recDry.Code, recDry.Body.String())
	}
	// Both caches must STILL be warm (zero extra probes).
	_ = doReq(t, h, http.MethodGet, "/api/v1/dashboard", nil, nil)
	_ = doReq(t, h, http.MethodGet, "/api/v1/qb/torrents?page=1&page_size=20", nil, nil)
	if dl.statusCalls.Load() != baseDashStatus {
		t.Fatalf("expected dashboard cache preserved when report.DryRun=true, statusCalls=%d want %d", dl.statusCalls.Load(), baseDashStatus)
	}
	if dl.listCalls.Load() != baseQBLists {
		t.Fatalf("expected qB cache preserved when report.DryRun=true, listCalls=%d want %d", dl.listCalls.Load(), baseQBLists)
	}

	// 2. Real cleanup (report.DryRun=false) MUST invalidate BOTH caches.
	sg.report = &model.DiskCleanupReport{DryRun: false, Trigger: "manual", DeletedCount: 1}
	recLive := doReq(t, h, http.MethodPost, "/api/v1/storage/cleanup", map[string]any{"dry_run": false}, nil)
	if recLive.Code != http.StatusOK {
		t.Fatalf("live cleanup failed: %d %s", recLive.Code, recLive.Body.String())
	}
	_ = doReq(t, h, http.MethodGet, "/api/v1/dashboard", nil, nil)
	_ = doReq(t, h, http.MethodGet, "/api/v1/qb/torrents?page=1&page_size=20", nil, nil)
	if dl.statusCalls.Load() != baseDashStatus+1 {
		t.Fatalf("expected dashboard cache invalidated on live cleanup, statusCalls=%d want %d", dl.statusCalls.Load(), baseDashStatus+1)
	}
	if dl.listCalls.Load() != baseQBLists+1 {
		t.Fatalf("expected qB cache invalidated on live cleanup, listCalls=%d want %d", dl.listCalls.Load(), baseQBLists+1)
	}

	// 3. 409 conflict returns clean Chinese message.
	sg.err = storage.ErrAlreadyRunning
	recBusy := doReq(t, h, http.MethodPost, "/api/v1/storage/cleanup", map[string]any{"dry_run": false}, nil)
	if recBusy.Code != http.StatusConflict {
		t.Fatalf("expected 409 Conflict, got %d", recBusy.Code)
	}
	if !strings.Contains(recBusy.Body.String(), "磁盘空间清理已在运行中，请稍候") {
		t.Fatalf("expected Chinese 409 conflict message, got: %s", recBusy.Body.String())
	}
}

type customTesterMTeamMock struct {
	mockMTeam
	overrideCalls int
	lastDomain    string
	lastAPIKey    string
	lastProxy     string
}

func (m *customTesterMTeamMock) TestWithOverride(ctx context.Context, domain, apiKey, proxy string) (bool, string, error) {
	m.overrideCalls++
	m.lastDomain = domain
	m.lastAPIKey = apiKey
	m.lastProxy = proxy
	return true, "连接成功 (override)", nil
}

// TestMTeamTestPostWithUnsavedOverrides verifies Area 4 P2-1:
// POST /api/v1/mteam/test tests unsaved {domain, api_key, proxy} overrides,
// resolving "***" from saved config and supporting empty proxy overrides.
func TestMTeamTestPostWithUnsavedOverrides(t *testing.T) {
	cfgMgr, err := config.NewManager(filepath.Join(t.TempDir(), "config.yaml"))
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	if _, err := cfgMgr.Modify(func(c *config.Config) error {
		c.MTeam.Domain = "https://kp.m-team.cc"
		c.MTeam.APIKey = "saved-secret-key"
		c.MTeam.Proxy = "http://127.0.0.1:7890"
		return nil
	}); err != nil {
		t.Fatalf("seed mteam config: %v", err)
	}

	mt := &customTesterMTeamMock{mockMTeam: mockMTeam{testOK: true, testMsg: "saved ok"}}
	srv := New(cfgMgr, Dependencies{MTeam: mt})
	h := srv.Handler()

	// 1a. POST with masked "***" api_key + changed domain/proxy MUST be rejected with 400 (prevents secret exfiltration).
	rec1Reject := doReq(t, h, http.MethodPost, "/api/v1/mteam/test", map[string]any{
		"domain":  "https://zp.m-team.io",
		"api_key": "***",
		"proxy":   "",
	}, nil)
	if rec1Reject.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 rejecting masked api_key on changed target, got status=%d body=%s", rec1Reject.Code, rec1Reject.Body.String())
	}
	if mt.overrideCalls != 0 {
		t.Fatalf("expected rejected test NOT to invoke TestWithOverride, got calls=%d", mt.overrideCalls)
	}

	// 1b. POST with masked "***" api_key on UNCHANGED domain & proxy resolves saved secret.
	rec1Same := doReq(t, h, http.MethodPost, "/api/v1/mteam/test", map[string]any{
		"domain":  "https://kp.m-team.cc/",
		"api_key": "***",
		"proxy":   "http://127.0.0.1:7890",
	}, nil)
	if rec1Same.Code != http.StatusOK {
		t.Fatalf("POST mteam/test unchanged target status=%d body=%s", rec1Same.Code, rec1Same.Body.String())
	}
	if mt.overrideCalls != 1 || mt.lastDomain != "https://kp.m-team.cc/" || mt.lastAPIKey != "saved-secret-key" || mt.lastProxy != "http://127.0.0.1:7890" {
		t.Fatalf("unexpected override args on unchanged target: calls=%d domain=%q key=%q proxy=%q", mt.overrideCalls, mt.lastDomain, mt.lastAPIKey, mt.lastProxy)
	}

	// 1c. POST with fresh plaintext api_key + new domain + cleared proxy "" succeeds.
	rec1Fresh := doReq(t, h, http.MethodPost, "/api/v1/mteam/test", map[string]any{
		"domain":  "https://zp.m-team.io",
		"api_key": "fresh-override-key",
		"proxy":   "",
	}, nil)
	if rec1Fresh.Code != http.StatusOK {
		t.Fatalf("POST mteam/test fresh key status=%d body=%s", rec1Fresh.Code, rec1Fresh.Body.String())
	}
	if mt.overrideCalls != 2 || mt.lastDomain != "https://zp.m-team.io" || mt.lastAPIKey != "fresh-override-key" || mt.lastProxy != "" {
		t.Fatalf("unexpected override args with fresh key: calls=%d domain=%q key=%q proxy=%q", mt.overrideCalls, mt.lastDomain, mt.lastAPIKey, mt.lastProxy)
	}

	// 2. POST with explicit new api_key and omitted proxy (inherits saved proxy).
	rec2 := doReq(t, h, http.MethodPost, "/api/v1/mteam/test", map[string]any{
		"api_key": "brand-new-key",
	}, nil)
	if rec2.Code != http.StatusOK {
		t.Fatalf("POST mteam/test 2 status=%d body=%s", rec2.Code, rec2.Body.String())
	}
	if mt.overrideCalls != 3 || mt.lastDomain != "https://kp.m-team.cc" || mt.lastAPIKey != "brand-new-key" || mt.lastProxy != "http://127.0.0.1:7890" {
		t.Fatalf("unexpected override args 2: calls=%d domain=%q key=%q proxy=%q", mt.overrideCalls, mt.lastDomain, mt.lastAPIKey, mt.lastProxy)
	}

	// 3. POST with empty api_key on matching domain reuses saved key; on different domain sends empty key.
	rec3 := doReq(t, h, http.MethodPost, "/api/v1/mteam/test", map[string]any{
		"domain":  "https://kp.m-team.cc/",
		"api_key": "",
	}, nil)
	if rec3.Code != http.StatusOK || mt.lastAPIKey != "saved-secret-key" {
		t.Fatalf("expected saved key reused on matching domain, status=%d key=%q", rec3.Code, mt.lastAPIKey)
	}
	rec4 := doReq(t, h, http.MethodPost, "/api/v1/mteam/test", map[string]any{
		"domain":  "https://other.example.com",
		"api_key": "",
	}, nil)
	if rec4.Code != http.StatusOK || mt.lastAPIKey != "" {
		t.Fatalf("expected empty key NOT reused on mismatched domain, status=%d key=%q", rec4.Code, mt.lastAPIKey)
	}

	// 4. POST with empty body falls back to saved TestConnection().
	rec5 := doReq(t, h, http.MethodPost, "/api/v1/mteam/test", nil, nil)
	if rec5.Code != http.StatusOK || mt.overrideCalls != 5 || !strings.Contains(rec5.Body.String(), "saved ok") {
		t.Fatalf("expected empty POST to call TestConnection, status=%d calls=%d body=%s", rec5.Code, mt.overrideCalls, rec5.Body.String())
	}
}

type seasonInteractiveSubMock struct {
	*interactiveSubMock
	lastSeasonOverride int
	seasonCalls        int
	defaultCalls       int
	seasonErr          error
}

func (m *seasonInteractiveSubMock) DownloadSelected(ctx context.Context, subID int64, torrents []model.MTeamTorrent) (*model.SubDownloadSelectionResult, error) {
	m.defaultCalls++
	return m.interactiveSubMock.DownloadSelected(ctx, subID, torrents)
}

func (m *seasonInteractiveSubMock) DownloadSelectedForSeason(ctx context.Context, subID int64, torrents []model.MTeamTorrent, seasonOverride int) (*model.SubDownloadSelectionResult, error) {
	m.seasonCalls++
	m.lastSeasonOverride = seasonOverride
	if m.seasonErr != nil {
		return nil, m.seasonErr
	}
	return &model.SubDownloadSelectionResult{
		SubscriptionID: subID,
		Submitted:      len(torrents),
	}, nil
}

type circuitOpenDownloadMock struct {
	*mockDownload
	submitErr error
}

func (m *circuitOpenDownloadMock) SubmitURL(ctx context.Context, url, title string, mediaType model.MediaType, isBrush bool) (*model.DownloadTask, error) {
	if m.submitErr != nil {
		return nil, m.submitErr
	}
	return m.mockDownload.SubmitURL(ctx, url, title, mediaType, isBrush)
}

func (m *circuitOpenDownloadMock) SubmitTorrentBytes(ctx context.Context, filename string, data []byte, title string, mediaType model.MediaType, isBrush bool) (*model.DownloadTask, error) {
	if m.submitErr != nil {
		return nil, m.submitErr
	}
	return m.mockDownload.SubmitTorrentBytes(ctx, filename, data, title, mediaType, isBrush)
}

// TestSubDownloadTorrentsSeasonOverrideAndCircuitOpen503 verifies Area 3 P1-6 & Area 3 P0-2.
func TestSubDownloadTorrentsSeasonOverrideAndCircuitOpen503(t *testing.T) {
	env := newTestEnv(t)

	subMock := &seasonInteractiveSubMock{
		interactiveSubMock: &interactiveSubMock{
			mockSubscribe: newMockSubscribe(),
			dlSelFn: func(ctx context.Context, subID int64, torrents []model.MTeamTorrent) (*model.SubDownloadSelectionResult, error) {
				return &model.SubDownloadSelectionResult{SubscriptionID: subID, Submitted: len(torrents)}, nil
			},
		},
	}
	env.srv.deps.Subscribe = subMock

	// 1. season > 0 routes to DownloadSelectedForSeason.
	recSeason := doReq(t, env.srv.Handler(), http.MethodPost, "/api/v1/subscriptions/12/download-torrents", map[string]any{
		"season":   3,
		"torrents": []map[string]any{{"id": "1001", "title": "Show S03E01"}},
	}, nil)
	if recSeason.Code != http.StatusOK {
		t.Fatalf("POST download-torrents with season=3 status=%d body=%s", recSeason.Code, recSeason.Body.String())
	}
	if subMock.seasonCalls != 1 || subMock.lastSeasonOverride != 3 || subMock.defaultCalls != 0 {
		t.Fatalf("expected DownloadSelectedForSeason(season=3), got seasonCalls=%d season=%d defaultCalls=%d",
			subMock.seasonCalls, subMock.lastSeasonOverride, subMock.defaultCalls)
	}

	// 2. Omitted season routes to DownloadSelected.
	recNoSeason := doReq(t, env.srv.Handler(), http.MethodPost, "/api/v1/subscriptions/12/download-torrents", map[string]any{
		"torrents": []map[string]any{{"id": "1002", "title": "Show S01E01"}},
	}, nil)
	if recNoSeason.Code != http.StatusOK || subMock.defaultCalls != 1 {
		t.Fatalf("expected DownloadSelected when season omitted, status=%d defaultCalls=%d", recNoSeason.Code, subMock.defaultCalls)
	}

	// 3. SpaceGuard circuit-open maps to HTTP 503 on brush run, mteam download, qb download, and sub download.
	env.brush.runErr = brush.ErrSpaceGuardCircuitOpen
	recBrush := doReq(t, env.srv.Handler(), http.MethodPost, "/api/v1/brush/tasks/1/run", nil, nil)
	if recBrush.Code != http.StatusServiceUnavailable || !strings.Contains(recBrush.Body.String(), "熔断保护") {
		t.Fatalf("expected 503 circuit open on brush run, got %d: %s", recBrush.Code, recBrush.Body.String())
	}

	env.srv.deps.Download = &circuitOpenDownloadMock{
		mockDownload: env.dl,
		submitErr:    download.ErrSpaceGuardCircuitOpen,
	}
	recMT := doReq(t, env.srv.Handler(), http.MethodPost, "/api/v1/mteam/download", map[string]any{
		"torrent_id": "88888",
		"title":      "Dune",
	}, nil)
	if recMT.Code != http.StatusServiceUnavailable || !strings.Contains(recMT.Body.String(), "熔断保护") {
		t.Fatalf("expected 503 circuit open on mteam download, got %d: %s", recMT.Code, recMT.Body.String())
	}

	recQB := doReq(t, env.srv.Handler(), http.MethodPost, "/api/v1/qb/download", map[string]any{
		"url":   "magnet:?xt=urn:btih:abc",
		"title": "Dune",
	}, nil)
	if recQB.Code != http.StatusServiceUnavailable || !strings.Contains(recQB.Body.String(), "熔断保护") {
		t.Fatalf("expected 503 circuit open on qb download, got %d: %s", recQB.Code, recQB.Body.String())
	}

	subMock.seasonErr = errors.New("磁盘空间超过安全阈值且熔断保护已开启")
	recSub := doReq(t, env.srv.Handler(), http.MethodPost, "/api/v1/subscriptions/12/download-torrents", map[string]any{
		"season":   2,
		"torrents": []map[string]any{{"id": "1003", "title": "Show S02E01"}},
	}, nil)
	if recSub.Code != http.StatusServiceUnavailable || !strings.Contains(recSub.Body.String(), "熔断保护") {
		t.Fatalf("expected 503 circuit open on sub download, got %d: %s", recSub.Code, recSub.Body.String())
	}
}

type failingEmbyMock struct {
	mockEmby
	connErr   error
	countsErr error
}

func (m *failingEmbyMock) TestConnection(ctx context.Context) (string, error) {
	if m.connErr != nil {
		return "", m.connErr
	}
	return m.mockEmby.TestConnection(ctx)
}

func (m *failingEmbyMock) GetCounts(ctx context.Context) (*model.EmbyCounts, error) {
	if m.countsErr != nil {
		return nil, m.countsErr
	}
	return m.mockEmby.GetCounts(ctx)
}

// TestDashboardRefreshBypassInvalidateAndNeutralMediaLibraryErrors verifies Area 1 P1-1, P1-6, and P1-8.
func TestDashboardRefreshBypassInvalidateAndNeutralMediaLibraryErrors(t *testing.T) {
	cfgMgr, err := config.NewManager(filepath.Join(t.TempDir(), "config.yaml"))
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	if _, err := cfgMgr.Modify(func(c *config.Config) error {
		c.Emby.Enabled = true
		return nil
	}); err != nil {
		t.Fatalf("enable emby: %v", err)
	}
	dl := &mockDownload{}
	em := &failingEmbyMock{
		connErr:   errors.New("emby unreachable"),
		countsErr: errors.New("emby connection refused"),
	}
	srv := New(cfgMgr, Dependencies{
		Download:          dl,
		Emby:              em,
		DashboardCacheTTL: 30 * time.Second,
	})
	h := srv.Handler()

	// 1. Prime cache, confirm second call hits cache.
	_ = doReq(t, h, http.MethodGet, "/api/v1/dashboard", nil, nil)
	_ = doReq(t, h, http.MethodGet, "/api/v1/dashboard", nil, nil)
	if dl.statusCalls.Load() != 1 {
		t.Fatalf("expected cached dashboard (statusCalls=1), got %d", dl.statusCalls.Load())
	}

	// 2. ?refresh=1 bypasses cache immediately.
	recRefresh := doReq(t, h, http.MethodGet, "/api/v1/dashboard?refresh=1", nil, nil)
	if recRefresh.Code != http.StatusOK || dl.statusCalls.Load() != 2 {
		t.Fatalf("expected ?refresh=1 to bypass cache (statusCalls=2), got status=%d calls=%d", recRefresh.Code, dl.statusCalls.Load())
	}

	// 3. Exported InvalidateDashboardCache() invalidates cache.
	_ = doReq(t, h, http.MethodGet, "/api/v1/dashboard", nil, nil) // populates cache (calls=3)
	srv.InvalidateDashboardCache()
	_ = doReq(t, h, http.MethodGet, "/api/v1/dashboard", nil, nil) // misses cache (calls=4)
	if dl.statusCalls.Load() != 4 {
		t.Fatalf("expected InvalidateDashboardCache() to bust cache (statusCalls=4), got %d", dl.statusCalls.Load())
	}

	// 4. Neutral error messages on /api/v1/emby/* and dashboard emby error field.
	if strings.Contains(strings.ToLower(recRefresh.Body.String()), `"emby `) {
		t.Fatalf("expected neutralized dashboard media service error, got: %s", recRefresh.Body.String())
	}
	recStatus := doReq(t, h, http.MethodGet, "/api/v1/emby/status", nil, nil)
	if recStatus.Code != http.StatusBadGateway || strings.Contains(strings.ToLower(recStatus.Body.String()), "emby") {
		t.Fatalf("expected neutralized /api/v1/emby/status error without 'emby', got %d: %s", recStatus.Code, recStatus.Body.String())
	}
}

type blockingOrganizeAuditMock struct {
	*mockEmbyAudit
	started chan struct{}
	release chan struct{}
}

func (m *blockingOrganizeAuditMock) OrganizeEducationResources(ctx context.Context, req embyaudit.OrganizeEducationRequest) (*embyaudit.OrganizeEducationResult, error) {
	close(m.started)
	<-m.release
	return &embyaudit.OrganizeEducationResult{}, nil
}

func (m *blockingOrganizeAuditMock) OrganizeUnrecognizedItems(ctx context.Context, req embyaudit.OrganizeUnrecognizedRequest) (*embyaudit.OrganizeUnrecognizedResult, error) {
	close(m.started)
	<-m.release
	return &embyaudit.OrganizeUnrecognizedResult{}, nil
}

type blockingRetryOrganizerMock struct {
	mockOrganizer
	started chan struct{}
	release chan struct{}
}

func (m *blockingRetryOrganizerMock) RetryFailed(ctx context.Context, req organizer.RetryRequest) (*organizer.RetryResult, error) {
	close(m.started)
	<-m.release
	return &organizer.RetryResult{}, nil
}

func (m *blockingRetryOrganizerMock) IgnoreFailed(ctx context.Context, req organizer.IgnoreRequest) error {
	return nil
}

// TestUpdateActiveTasksMediaStorageAndOrganizingInFlight verifies Area 4 P2-3:
// collectUpdateActiveTasks reports Media scan/transcode/stream, StorageGuard running,
// and organizingInFlight across education organize, unrecognized organize, and organizer retry.
func TestUpdateActiveTasksMediaStorageAndOrganizingInFlight(t *testing.T) {
	cfgMgr, err := config.NewManager(filepath.Join(t.TempDir(), "config.yaml"))
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	mediaSpy := &spyCapabilitiesMedia{}
	mediaSpy.scanRunning.Store(true)
	mediaSpy.activeXcodes.Store(2)
	mediaSpy.activeStream.Store(1)

	sgSpy := &configurableStorageGuardStub{running: true}
	updMgr := updater.NewManager("v1.3.1")
	defer updMgr.Shutdown()

	srv := New(cfgMgr, Dependencies{
		Updater:      updMgr,
		Media:        mediaSpy,
		StorageGuard: sgSpy,
	})

	sum := srv.collectUpdateActiveTasks()
	if sum.MediaScan != 1 || sum.Transcoding != 2 || sum.Streaming != 1 || sum.StorageGuard != 1 || sum.Total != 5 {
		t.Fatalf("unexpected active tasks summary: %+v", sum)
	}
	joined := strings.Join(sum.Details, "|")
	for _, want := range []string{"媒体库扫描进行中", "内置影院转码会话进行中", "内置影院视频播放进行中", "磁盘空间守卫清理进行中"} {
		if !strings.Contains(joined, want) {
			t.Fatalf("expected detail %q in %v", want, sum.Details)
		}
	}

	// Verify organizingInFlight increments during education organize, unrecognized organize, and organizer retry.
	assertOrganizingTracked := func(name, path string, body any, setup func() (started, release chan struct{})) {
		t.Helper()
		started, release := setup()
		done := make(chan int, 1)
		go func() {
			rec := doReq(t, srv.Handler(), http.MethodPost, path, body, nil)
			done <- rec.Code
		}()
		select {
		case <-started:
		case <-time.After(2 * time.Second):
			t.Fatalf("%s did not start in time", name)
		}
		if got := srv.collectUpdateActiveTasks().Organizing; got != 1 {
			close(release)
			t.Fatalf("%s expected organizingInFlight=1 while running, got %d", name, got)
		}
		close(release)
		if code := <-done; code != http.StatusOK {
			t.Fatalf("%s expected 200, got %d", name, code)
		}
		if got := srv.collectUpdateActiveTasks().Organizing; got != 0 {
			t.Fatalf("%s expected organizingInFlight=0 after return, got %d", name, got)
		}
	}

	assertOrganizingTracked("education-organize", "/api/v1/emby/analysis/education/organize", map[string]any{"dry_run": true}, func() (chan struct{}, chan struct{}) {
		st, rel := make(chan struct{}), make(chan struct{})
		srv.deps.EmbyAudit = &blockingOrganizeAuditMock{mockEmbyAudit: &mockEmbyAudit{}, started: st, release: rel}
		return st, rel
	})
	assertOrganizingTracked("unrecognized-organize", "/api/v1/emby/analysis/unrecognized/organize", map[string]any{"dry_run": true}, func() (chan struct{}, chan struct{}) {
		st, rel := make(chan struct{}), make(chan struct{})
		srv.deps.EmbyAudit = &blockingOrganizeAuditMock{mockEmbyAudit: &mockEmbyAudit{}, started: st, release: rel}
		return st, rel
	})
	assertOrganizingTracked("organizer-retry", "/api/v1/organizer/retry", map[string]any{"all_failed": true}, func() (chan struct{}, chan struct{}) {
		st, rel := make(chan struct{}), make(chan struct{})
		srv.deps.Organizer = &blockingRetryOrganizerMock{started: st, release: rel}
		return st, rel
	})
}

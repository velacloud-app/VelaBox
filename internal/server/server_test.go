package server

import (
	"bytes"
	"compress/gzip"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gopkg.in/yaml.v3"

	"velabox/internal/config"
	"velabox/internal/download"
	"velabox/internal/model"
	"velabox/internal/organizer"
	"velabox/internal/subscribe"
)

// --- Mock services ---

type mockMTeam struct {
	mu              sync.Mutex
	testOK          bool
	testMsg         string
	testErr         error
	searchItems     []model.MTeamTorrent
	searchTotal     int
	lastKeyword     string
	lastCats        []string
	lastPage        int
	largePacks      []model.MTeamTorrent
	lastMinGB       float64
	lastLargeCats   []string
	rssXML          []byte
	genURL          string
	torrentBytes    []byte
	lastGenTarget   string
	lastDownloadURL string
}

func (m *mockMTeam) TestConnection(ctx context.Context) (bool, string, error) {
	return m.testOK, m.testMsg, m.testErr
}

func (m *mockMTeam) Search(ctx context.Context, keyword string, categories []string, page int) ([]model.MTeamTorrent, int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.lastKeyword = keyword
	m.lastCats = append([]string(nil), categories...)
	m.lastPage = page
	return m.searchItems, m.searchTotal, nil
}

func (m *mockMTeam) FetchLargePacks(ctx context.Context, minGB float64, categories []string) ([]model.MTeamTorrent, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.lastMinGB = minGB
	m.lastLargeCats = append([]string(nil), categories...)
	return m.largePacks, nil
}

func (m *mockMTeam) BuildLargePackRSSXML(torrents []model.MTeamTorrent) ([]byte, error) {
	if len(m.rssXML) > 0 {
		return m.rssXML, nil
	}
	return []byte(`<?xml version="1.0" encoding="UTF-8"?><rss version="2.0"><channel><title>M-Team Large Packs</title></channel></rss>`), nil
}

func (m *mockMTeam) GenDownloadURL(ctx context.Context, torrentIDOrURL string) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.lastGenTarget = torrentIDOrURL
	if m.genURL != "" {
		return m.genURL, nil
	}
	return "https://dl.m-team.test/token/" + torrentIDOrURL, nil
}

func (m *mockMTeam) DownloadTorrentBytes(ctx context.Context, downloadURL string) ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.lastDownloadURL = downloadURL
	if len(m.torrentBytes) > 0 {
		return m.torrentBytes, nil
	}
	return []byte("d8:announce10:http://tr/e"), nil
}

type mockBrush struct {
	mu       sync.Mutex
	tasks    map[int64]model.BrushTask
	nextID   int64
	torrents []model.BrushTorrent
	ranIDs   []int64
	cleaned  bool
	runErr   error
}

func newMockBrush() *mockBrush {
	return &mockBrush{
		tasks:  make(map[int64]model.BrushTask),
		nextID: 1,
		torrents: []model.BrushTorrent{
			{ID: 1, TaskID: 1, MTeamID: "1001", Title: "Large.Pack.2024", Size: 50 << 30, Hash: "abc123"},
			{ID: 2, TaskID: 2, MTeamID: "1002", Title: "Another.Pack.2024", Size: 60 << 30, Hash: "def456"},
		},
	}
}

func (m *mockBrush) ListTasks() ([]model.BrushTask, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]model.BrushTask, 0, len(m.tasks))
	for _, t := range m.tasks {
		out = append(out, t)
	}
	return out, nil
}

func (m *mockBrush) GetTask(id int64) (*model.BrushTask, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	t, ok := m.tasks[id]
	if !ok {
		return nil, errors.New("not found")
	}
	return &t, nil
}

func (m *mockBrush) SaveTask(task *model.BrushTask) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if task.ID == 0 {
		task.ID = m.nextID
		m.nextID++
	}
	m.tasks[task.ID] = *task
	return task.ID, nil
}

func (m *mockBrush) DeleteTask(id int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.tasks, id)
	return nil
}

func (m *mockBrush) RunTask(ctx context.Context, taskID int64) (any, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.runErr != nil {
		return nil, m.runErr
	}
	m.ranIDs = append(m.ranIDs, taskID)
	return map[string]any{"task_id": taskID, "added": 2}, nil
}

func (m *mockBrush) CheckAndClean(ctx context.Context) (any, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.cleaned = true
	return map[string]any{"speed_limited": 1, "removed": 1}, nil
}

func (m *mockBrush) ListTorrents(taskID int64) ([]model.BrushTorrent, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if taskID == 0 {
		return append([]model.BrushTorrent(nil), m.torrents...), nil
	}
	var out []model.BrushTorrent
	for _, bt := range m.torrents {
		if bt.TaskID == taskID {
			out = append(out, bt)
		}
	}
	return out, nil
}

func (m *mockBrush) ListTorrentsDetailed(ctx context.Context, taskID int64, status string, limit int) ([]model.BrushTorrent, error) {
	return m.ListTorrents(taskID)
}

func (m *mockBrush) GetStats(ctx context.Context) (*model.BrushStats, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return &model.BrushStats{
		QBConnected:    true,
		TotalTasks:     len(m.tasks),
		ActiveTorrents: len(m.torrents),
		Tasks:          []model.BrushTaskStats{},
	}, nil
}

type mockDownload struct {
	mu                sync.Mutex
	status            any
	statusErr         error
	statusDelay       time.Duration
	statusCalls       atomic.Int32
	ctrlErr           error
	torrents          []model.QBTorrent
	tasks             []model.DownloadTask
	lastTasksLimit    int
	lastSubmittedFile string
	lastSubmittedData []byte
	lastSubmittedURL  string
	lastTitle         string
	lastMediaType     model.MediaType
	lastIsBrush       bool
	lastCtrlHash      string
	lastCtrlAction    string
	lastCtrlDelFiles  bool
	lastCtrlForce     bool
}

func (m *mockDownload) GetStatus(ctx context.Context) (any, error) {
	m.statusCalls.Add(1)
	if m.statusDelay > 0 {
		select {
		case <-time.After(m.statusDelay):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if m.statusErr != nil {
		return nil, m.statusErr
	}
	if m.status != nil {
		return m.status, nil
	}
	return map[string]any{"version": "v4.6.5", "dl_speed": 102400, "up_speed": 512000}, nil
}

func (m *mockDownload) ListTorrents(ctx context.Context) ([]model.QBTorrent, error) {
	return m.torrents, nil
}

func (m *mockDownload) ListSyncedTasks(limit int) ([]model.DownloadTask, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.lastTasksLimit = limit
	return m.tasks, nil
}

func (m *mockDownload) SyncTorrents(ctx context.Context) (any, error) {
	return map[string]any{"synced": len(m.torrents)}, nil
}

func (m *mockDownload) SyncCategories(ctx context.Context) (int, error) {
	return 4, nil
}

func (m *mockDownload) SubmitURL(ctx context.Context, url, title string, mediaType model.MediaType, isBrush bool) (*model.DownloadTask, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.lastSubmittedURL = url
	m.lastTitle = title
	m.lastMediaType = mediaType
	m.lastIsBrush = isBrush
	return &model.DownloadTask{
		Hash:      "urlhash01",
		Title:     title,
		MediaType: mediaType,
		State:     "downloading",
	}, nil
}

func (m *mockDownload) SubmitTorrentBytes(ctx context.Context, filename string, data []byte, title string, mediaType model.MediaType, isBrush bool) (*model.DownloadTask, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.lastSubmittedFile = filename
	m.lastSubmittedData = append([]byte(nil), data...)
	m.lastTitle = title
	m.lastMediaType = mediaType
	m.lastIsBrush = isBrush
	return &model.DownloadTask{
		Hash:      "byteshash01",
		Name:      filename,
		Title:     title,
		MediaType: mediaType,
		State:     "downloading",
	}, nil
}

func (m *mockDownload) Control(ctx context.Context, hash, action string, deleteFiles, force bool) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.lastCtrlHash = hash
	m.lastCtrlAction = action
	m.lastCtrlDelFiles = deleteFiles
	m.lastCtrlForce = force
	return m.ctrlErr
}

func (m *mockDownload) RunAutoRemove(ctx context.Context) (any, error) {
	return map[string]any{"removed": 2}, nil
}

type mockSubscribe struct {
	mu           sync.Mutex
	subs         map[int64]model.Subscription
	history      map[int64]model.SubscriptionDownload
	nextID       int64
	douban       []model.DoubanItem
	lastKw       string
	searched     []int64
	searchOneErr error
}

func newMockSubscribe() *mockSubscribe {
	return &mockSubscribe{
		subs: make(map[int64]model.Subscription),
		history: map[int64]model.SubscriptionDownload{
			1: {ID: 1, Title: "奥本海默", Year: "2023", MediaType: model.MediaTypeMovie, Status: "organized", Source: "subscribe"},
		},
		nextID: 1,
		douban: []model.DoubanItem{
			{DoubanID: "3541415", Title: "盗梦空间", Year: "2010", MediaType: model.MediaTypeMovie, Rating: 9.4},
		},
	}
}

func (m *mockSubscribe) SyncDouban(ctx context.Context) (any, error) {
	return map[string]any{"fetched": 5, "subscribed": 2}, nil
}

func (m *mockSubscribe) SearchDouban(ctx context.Context, keyword string) ([]model.DoubanItem, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.lastKw = keyword
	return m.douban, nil
}

func (m *mockSubscribe) List(state string) ([]model.Subscription, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []model.Subscription
	for _, s := range m.subs {
		if state == "" || s.State == state {
			out = append(out, s)
		}
	}
	return out, nil
}

func (m *mockSubscribe) Get(id int64) (*model.Subscription, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s, ok := m.subs[id]
	if !ok {
		return nil, errors.New("not found")
	}
	return &s, nil
}

func (m *mockSubscribe) Save(sub *model.Subscription) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if sub.ID == 0 {
		sub.ID = m.nextID
		m.nextID++
	}
	if sub.State == "" {
		sub.State = "active"
	}
	m.subs[sub.ID] = *sub
	return sub.ID, nil
}

func (m *mockSubscribe) Delete(id int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.subs, id)
	return nil
}

func (m *mockSubscribe) SearchOne(ctx context.Context, subID int64) (any, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.searchOneErr != nil {
		return nil, m.searchOneErr
	}
	m.searched = append(m.searched, subID)
	return map[string]any{"sub_id": subID, "downloaded": 1}, nil
}

func (m *mockSubscribe) SearchAll(ctx context.Context) (any, error) {
	return map[string]any{"checked": len(m.subs), "downloaded": 1}, nil
}

func (m *mockSubscribe) ListUnavailable() (any, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var items []model.Subscription
	for _, s := range m.subs {
		if s.State == "active" {
			items = append(items, s)
		}
	}
	return map[string]any{"total_active": len(items), "no_resource_count": len(items), "items": items}, nil
}

func (m *mockSubscribe) ListHistory(status, mediaType string, limit int) ([]model.SubscriptionDownload, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]model.SubscriptionDownload, 0, len(m.history))
	for _, h := range m.history {
		out = append(out, h)
	}
	return out, nil
}

func (m *mockSubscribe) DeleteHistory(id int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.history, id)
	return nil
}

func (m *mockSubscribe) ResubscribeFromHistory(id int64) (*model.Subscription, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	h, ok := m.history[id]
	if !ok {
		return nil, errors.New("history not found")
	}
	sub := model.Subscription{ID: m.nextID, Title: h.Title, Year: h.Year, MediaType: h.MediaType, State: "active"}
	m.nextID++
	m.subs[sub.ID] = sub
	return &sub, nil
}

type mockEmby struct {
	serverName  string
	counts      *model.EmbyCounts
	countsDelay time.Duration
	countsCalls atomic.Int32
	libraries   []model.EmbyLibrary
	items       []model.EmbyItem
	refreshed   bool
}

func (m *mockEmby) TestConnection(ctx context.Context) (string, error) {
	if m.serverName == "" {
		return "Home-Emby", nil
	}
	return m.serverName, nil
}

func (m *mockEmby) GetCounts(ctx context.Context) (*model.EmbyCounts, error) {
	m.countsCalls.Add(1)
	if m.countsDelay > 0 {
		select {
		case <-time.After(m.countsDelay):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if m.counts != nil {
		return m.counts, nil
	}
	return &model.EmbyCounts{MovieCount: 120, SeriesCount: 35, EpisodeCount: 840}, nil
}

func (m *mockEmby) GetLibraries(ctx context.Context) ([]model.EmbyLibrary, error) {
	return m.libraries, nil
}

func (m *mockEmby) ListItems(itemType string, limit int) ([]model.EmbyItem, error) {
	var out []model.EmbyItem
	for _, it := range m.items {
		if itemType == "" || it.ItemType == itemType {
			out = append(out, it)
		}
	}
	return out, nil
}

func (m *mockEmby) SyncLibrary(ctx context.Context) ([]model.EmbyItem, error) {
	return m.items, nil
}

func (m *mockEmby) RefreshLibrary(ctx context.Context) error {
	m.refreshed = true
	return nil
}

type mockOrganizer struct {
	mu            sync.Mutex
	records       []model.OrganizeRecord
	lastDryRun    bool
	lastSyncDirID string
	lastTargetDir string
	syncDirsErr   error
	aiOrgErr      error
}

func (m *mockOrganizer) AnalyzePreview(ctx context.Context, filename, parentDir string) (model.AIAnalysisResult, string, error) {
	return model.AIAnalysisResult{
		IsMedia:           true,
		MediaType:         model.MediaTypeMovie,
		Title:             "沙丘2",
		EnglishTitle:      "Dune Part Two",
		Year:              "2024",
		Resolution:        "2160p",
		SecondaryCategory: "欧美电影",
		Confidence:        0.96,
		UsedAI:            true,
		Reason:            "matched by AI",
	}, "/data/media/movies/欧美电影/沙丘2 (2024)/沙丘2 (2024) - 2160p.mkv", nil
}

func (m *mockOrganizer) SyncCompletedDownloads(ctx context.Context, dryRun bool) (*model.OrganizeRunSummary, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.lastDryRun = dryRun
	return &model.OrganizeRunSummary{
		RunID:      "run-qb-1",
		Trigger:    "qb",
		DryRun:     dryRun,
		StartedAt:  time.Now(),
		FinishedAt: time.Now(),
		Scanned:    3,
		Organized:  2,
		Skipped:    1,
	}, nil
}

func (m *mockOrganizer) SyncDirectories(ctx context.Context, syncDirID string, dryRun bool) (*model.OrganizeRunSummary, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.lastSyncDirID = syncDirID
	m.lastDryRun = dryRun
	if m.syncDirsErr != nil {
		return nil, m.syncDirsErr
	}
	return &model.OrganizeRunSummary{
		RunID:     "run-dir-1",
		Trigger:   "dir_sync",
		DryRun:    dryRun,
		Scanned:   4,
		Organized: 3,
	}, nil
}

func (m *mockOrganizer) RunAIOrganize(ctx context.Context, targetDir string, dryRun bool) (*model.OrganizeRunSummary, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.lastTargetDir = targetDir
	m.lastDryRun = dryRun
	if m.aiOrgErr != nil {
		return nil, m.aiOrgErr
	}
	return &model.OrganizeRunSummary{
		RunID:         "run-ai-1",
		Trigger:       "ai_calibrate",
		DryRun:        dryRun,
		Scanned:       5,
		Organized:     4,
		AICalls:       5,
		EmbyRefreshed: !dryRun,
	}, nil
}

func (m *mockOrganizer) ListRecords(limit int) ([]model.OrganizeRecord, error) {
	return m.records, nil
}

// --- Test fixtures & helpers ---

type testEnv struct {
	srv    *Server
	cfgMgr *config.Manager
	mteam  *mockMTeam
	brush  *mockBrush
	dl     *mockDownload
	sub    *mockSubscribe
	emby   *mockEmby
	org    *mockOrganizer
}

func newTestEnv(t *testing.T) *testEnv {
	t.Helper()
	cfgPath := filepath.Join(t.TempDir(), "config.yaml")
	cfgMgr, err := config.NewManager(cfgPath)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	mt := &mockMTeam{
		testOK:  true,
		testMsg: "mteam ok",
		searchItems: []model.MTeamTorrent{
			{ID: "88888", Title: "Dune.Part.Two.2024.2160p", Size: 42 << 30, Seeders: 120, Free: true, Discount: "FREE"},
		},
		searchTotal: 1,
		largePacks: []model.MTeamTorrent{
			{ID: "99999", Title: "Mega.Pack.4K.Complete", Size: 95 << 30, Seeders: 50, DoubleFree: true, Discount: "_2X_FREE"},
		},
	}
	br := newMockBrush()
	dl := &mockDownload{
		torrents: []model.QBTorrent{
			{Hash: "h1", Name: "Dune.2024", Category: "movies", Tags: "VELABOX,MOVIE", State: "uploading", Progress: 1.0, Ratio: 1.8},
			{Hash: "h2", Name: "Brush.Pack", Category: "brush", Tags: "VELABOX,BRUSH", State: "downloading", Progress: 0.4, Ratio: 0.2},
		},
		tasks: []model.DownloadTask{
			{ID: 1, Hash: "h1", Name: "Dune.2024", Progress: 1.0, Organized: true},
			{ID: 2, Hash: "h3", Name: "Pending.Movie", Progress: 1.0, Organized: false},
		},
	}
	sub := newMockSubscribe()
	em := &mockEmby{
		serverName: "NAS-Emby",
		libraries: []model.EmbyLibrary{
			{ID: "lib1", Name: "电影", CollectionType: "movies", Paths: []string{"/data/media/movies"}},
		},
		items: []model.EmbyItem{
			{ID: "e1", Name: "沙丘2", ItemType: "Movie", Year: "2024", TMDBID: "693134", LibraryName: "电影"},
			{ID: "e2", Name: "三体", ItemType: "Series", Year: "2023", TMDBID: "202250", LibraryName: "剧集", Episodes: []string{"S01E01"}},
		},
	}
	org := &mockOrganizer{
		records: []model.OrganizeRecord{
			{ID: 1, RunID: "r1", SourceType: "qb", Title: "沙丘2", Status: "success", UsedAI: true, AIConfidence: 0.95},
		},
	}

	srv := New(cfgMgr, Dependencies{
		MTeam:     mt,
		Brush:     br,
		Download:  dl,
		Subscribe: sub,
		Emby:      em,
		Organizer: org,
		Version:   "test-1.0.0",
	})

	return &testEnv{
		srv:    srv,
		cfgMgr: cfgMgr,
		mteam:  mt,
		brush:  br,
		dl:     dl,
		sub:    sub,
		emby:   em,
		org:    org,
	}
}

func doReq(t *testing.T, h http.Handler, method, target string, body any, headers map[string]string) *httptest.ResponseRecorder {
	t.Helper()
	var rdr io.Reader
	if body != nil {
		switch v := body.(type) {
		case string:
			rdr = strings.NewReader(v)
		default:
			b, err := json.Marshal(v)
			if err != nil {
				t.Fatalf("marshal body: %v", err)
			}
			rdr = bytes.NewReader(b)
		}
	}
	req := httptest.NewRequest(method, target, rdr)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func decodeAPIResp(t *testing.T, rec *httptest.ResponseRecorder) APIResponse {
	t.Helper()
	var resp APIResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode response JSON failed (status=%d, body=%q): %v", rec.Code, rec.Body.String(), err)
	}
	return resp
}

// --- Tests ---

func TestHealthzAndEmbeddedUI(t *testing.T) {
	env := newTestEnv(t)

	// GET /healthz
	rec := doReq(t, env.srv.Handler(), http.MethodGet, "/healthz", nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	resp := decodeAPIResp(t, rec)
	if resp.Code != 0 {
		t.Fatalf("expected code=0, got %d", resp.Code)
	}
	data := resp.Data.(map[string]any)
	if data["status"] != "ok" || data["version"] != "test-1.0.0" {
		t.Fatalf("unexpected healthz data: %#v", data)
	}

	// GET /
	recUI := doReq(t, env.srv.Handler(), http.MethodGet, "/", nil, nil)
	if recUI.Code != http.StatusOK {
		t.Fatalf("expected 200 for UI, got %d", recUI.Code)
	}
	ct := recUI.Header().Get("Content-Type")
	if !strings.Contains(ct, "text/html") {
		t.Fatalf("expected text/html content-type, got %q", ct)
	}
	html := recUI.Body.String()
	for _, want := range []string{
		"仪表盘总览",
		"馒头搜索与刷流",
		"qBittorrent 下载管理",
		"豆瓣与订阅",
		"媒体影院",
		"媒体库索引",
		"AI 整理",
		"系统配置",
	} {
		if !strings.Contains(html, want) {
			t.Errorf("embedded UI missing tab/title %q", want)
		}
	}
	// Verify offline (zero CDN imports)
	for _, forbidden := range []string{"cdn.jsdelivr.net", "unpkg.com", "cdnjs.cloudflare.com", "fonts.googleapis.com"} {
		if strings.Contains(html, forbidden) {
			t.Errorf("embedded UI must not reference external CDN %q", forbidden)
		}
	}
}

func TestDashboard(t *testing.T) {
	env := newTestEnv(t)
	if _, err := env.cfgMgr.Modify(func(c *config.Config) error {
		c.Emby.Enabled = true
		return nil
	}); err != nil {
		t.Fatalf("enable emby for dashboard test: %v", err)
	}

	rec := doReq(t, env.srv.Handler(), http.MethodGet, "/api/v1/dashboard", nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	resp := decodeAPIResp(t, rec)
	data := resp.Data.(map[string]any)
	if data["version"] != "test-1.0.0" {
		t.Fatalf("unexpected version: %v", data["version"])
	}
	qb := data["qb"].(map[string]any)
	if qb["connected"] != true || qb["pending_organize"].(float64) != 1 {
		t.Fatalf("unexpected qb dashboard stats: %#v", qb)
	}
	emby := data["emby"].(map[string]any)
	if emby["connected"] != true || emby["library_count"].(float64) != 1 {
		t.Fatalf("unexpected emby dashboard stats: %#v", emby)
	}

	// Verify dashboard degrades gracefully when qB returns an error
	env.dl.statusErr = errors.New("qb offline")
	rec2 := doReq(t, env.srv.Handler(), http.MethodGet, "/api/v1/dashboard", nil, nil)
	if rec2.Code != http.StatusOK {
		t.Fatalf("dashboard should still return 200 on qb failure, got %d", rec2.Code)
	}
	qb2 := decodeAPIResp(t, rec2).Data.(map[string]any)["qb"].(map[string]any)
	if qb2["connected"] != false {
		t.Fatalf("expected qb.connected=false, got %#v", qb2)
	}
}

func TestConfigSecretMaskingAndPreservation(t *testing.T) {
	env := newTestEnv(t)

	var hookCalled bool
	env.srv.deps.OnConfigUpdate = func(cfg config.Config) {
		hookCalled = true
	}

	// Seed real secrets in config manager
	cfg := env.cfgMgr.Get()
	cfg.Server.APIKey = "" // leave empty to confirm empty stays ""
	cfg.MTeam.APIKey = "mt-secret-123"
	cfg.QBittorrent.Password = "qb-pass-456"
	cfg.Douban.Cookie = "db-cookie-789"
	cfg.Emby.APIKey = "emby-key-abc"
	cfg.AI.APIKey = "sk-ai-def"
	cfg.TMDB.APIKey = "tmdb-key-ghi"
	if err := env.cfgMgr.Update(cfg); err != nil {
		t.Fatalf("seed config: %v", err)
	}

	// GET /api/v1/config must mask non-empty secrets and keep empty secret empty
	rec := doReq(t, env.srv.Handler(), http.MethodGet, "/api/v1/config", nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET config failed: %d %s", rec.Code, rec.Body.String())
	}
	var getEnvelope struct {
		Code int           `json:"code"`
		Data config.Config `json:"data"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &getEnvelope); err != nil {
		t.Fatalf("unmarshal get config: %v", err)
	}
	got := getEnvelope.Data
	if got.Server.APIKey != "" {
		t.Fatalf("empty Server.APIKey should remain empty, got %q", got.Server.APIKey)
	}
	for name, val := range map[string]string{
		"mteam.api_key":        got.MTeam.APIKey,
		"qbittorrent.password": got.QBittorrent.Password,
		"douban.cookie":        got.Douban.Cookie,
		"emby.api_key":         got.Emby.APIKey,
		"ai.api_key":           got.AI.APIKey,
		"tmdb.api_key":         got.TMDB.APIKey,
	} {
		if val != "***" {
			t.Errorf("%s expected masked '***', got %q", name, val)
		}
	}

	// PUT /api/v1/config sending back masked "***" for most secrets, updating one, clearing one
	got.MTeam.LargePackMinGB = 45
	got.AI.APIKey = "sk-ai-new-value"
	got.Douban.Cookie = "" // explicitly cleared
	recPut := doReq(t, env.srv.Handler(), http.MethodPut, "/api/v1/config", got, nil)
	if recPut.Code != http.StatusOK {
		t.Fatalf("PUT config failed: %d %s", recPut.Code, recPut.Body.String())
	}
	if !hookCalled {
		t.Errorf("expected OnConfigUpdate hook to be invoked")
	}

	persisted := env.cfgMgr.Get()
	if persisted.MTeam.LargePackMinGB != 45 {
		t.Errorf("expected LargePackMinGB=45, got %v", persisted.MTeam.LargePackMinGB)
	}
	if persisted.MTeam.APIKey != "mt-secret-123" {
		t.Errorf("expected MTeam.APIKey preserved, got %q", persisted.MTeam.APIKey)
	}
	if persisted.QBittorrent.Password != "qb-pass-456" {
		t.Errorf("expected QBittorrent.Password preserved, got %q", persisted.QBittorrent.Password)
	}
	if persisted.Emby.APIKey != "emby-key-abc" {
		t.Errorf("expected Emby.APIKey preserved, got %q", persisted.Emby.APIKey)
	}
	if persisted.TMDB.APIKey != "tmdb-key-ghi" {
		t.Errorf("expected TMDB.APIKey preserved, got %q", persisted.TMDB.APIKey)
	}
	if persisted.AI.APIKey != "sk-ai-new-value" {
		t.Errorf("expected AI.APIKey updated, got %q", persisted.AI.APIKey)
	}
	if persisted.Douban.Cookie != "" {
		t.Errorf("expected Douban.Cookie cleared, got %q", persisted.Douban.Cookie)
	}
}

func TestMTeamEndpoints(t *testing.T) {
	env := newTestEnv(t)

	// Test connection
	rec := doReq(t, env.srv.Handler(), http.MethodGet, "/api/v1/mteam/test", nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("mteam test status=%d", rec.Code)
	}
	if decodeAPIResp(t, rec).Data.(map[string]any)["ok"] != true {
		t.Fatalf("expected ok=true")
	}

	// Search
	recSearch := doReq(t, env.srv.Handler(), http.MethodPost, "/api/v1/mteam/search", map[string]any{
		"keyword":    "Dune",
		"categories": []string{"401", "419"},
		"page":       0,
	}, nil)
	if recSearch.Code != http.StatusOK {
		t.Fatalf("mteam search status=%d body=%s", recSearch.Code, recSearch.Body.String())
	}
	if env.mteam.lastKeyword != "Dune" || env.mteam.lastPage != 1 || len(env.mteam.lastCats) != 2 {
		t.Fatalf("unexpected search args: kw=%q page=%d cats=%v", env.mteam.lastKeyword, env.mteam.lastPage, env.mteam.lastCats)
	}

	// Download pipeline: GenDownloadURL -> DownloadTorrentBytes -> Download.SubmitTorrentBytes
	recDL := doReq(t, env.srv.Handler(), http.MethodPost, "/api/v1/mteam/download", map[string]any{
		"torrent_id": "88888",
		"title":      "Dune Part Two",
		"media_type": "movie",
		"is_brush":   false,
	}, nil)
	if recDL.Code != http.StatusOK {
		t.Fatalf("mteam download status=%d body=%s", recDL.Code, recDL.Body.String())
	}
	if env.mteam.lastGenTarget != "88888" {
		t.Errorf("expected GenDownloadURL target=88888, got %q", env.mteam.lastGenTarget)
	}
	if env.mteam.lastDownloadURL != "https://dl.m-team.test/token/88888" {
		t.Errorf("unexpected DownloadTorrentBytes url: %q", env.mteam.lastDownloadURL)
	}
	if env.dl.lastSubmittedFile != "mteam-88888.torrent" || len(env.dl.lastSubmittedData) == 0 || env.dl.lastMediaType != model.MediaTypeMovie {
		t.Errorf("unexpected qb submission: file=%q len=%d type=%q", env.dl.lastSubmittedFile, len(env.dl.lastSubmittedData), env.dl.lastMediaType)
	}

	// Missing target -> 400
	recBad := doReq(t, env.srv.Handler(), http.MethodPost, "/api/v1/mteam/download", map[string]any{"title": "no id"}, nil)
	if recBad.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d", recBad.Code)
	}

	// Large packs JSON
	recLP := doReq(t, env.srv.Handler(), http.MethodGet, "/api/v1/mteam/large-packs?min_gb=50&categories=401,419", nil, nil)
	if recLP.Code != http.StatusOK {
		t.Fatalf("large packs status=%d", recLP.Code)
	}
	if env.mteam.lastMinGB != 50 || len(env.mteam.lastLargeCats) != 2 {
		t.Errorf("unexpected large pack params: minGB=%v cats=%v", env.mteam.lastMinGB, env.mteam.lastLargeCats)
	}

	// Large packs RSS XML
	recRSS := doReq(t, env.srv.Handler(), http.MethodGet, "/api/v1/mteam/large-packs/rss?min_gb=40", nil, nil)
	if recRSS.Code != http.StatusOK {
		t.Fatalf("large packs rss status=%d", recRSS.Code)
	}
	if !strings.Contains(recRSS.Header().Get("Content-Type"), "application/rss+xml") {
		t.Errorf("expected rss+xml content-type, got %q", recRSS.Header().Get("Content-Type"))
	}
	if !strings.Contains(recRSS.Body.String(), "<rss") {
		t.Errorf("expected rss xml body, got %q", recRSS.Body.String())
	}
}

func TestResolveManualDownloadMediaType(t *testing.T) {
	tests := []struct {
		name      string
		requested model.MediaType
		title     string
		category  string
		want      model.MediaType
	}{
		{
			name:      "multi-season S01-S10 overrides stale movie selection",
			requested: model.MediaTypeMovie,
			title:     "Bearing Arms into the Song S01-S10 2026 1080p WEB-DL H.265 AAC",
			category:  "",
			want:      model.MediaTypeTV,
		},
		{
			name:      "cn season 第十一季 in auto mode",
			requested: "",
			title:     "持械入宋：第十一季.1080p.WEB-DL.H265.AAC",
			category:  "",
			want:      model.MediaTypeTV,
		},
		{
			name:      "cn season 第十一季 overrides stale movie selection",
			requested: model.MediaTypeMovie,
			title:     "持械入宋：第十一季.1080p.WEB-DL.H265.AAC",
			category:  "419",
			want:      model.MediaTypeTV,
		},
		{
			name:      "cn season 第一季 overrides movie",
			requested: model.MediaTypeMovie,
			title:     "庆余年 第一季 2019 2160p WEB-DL",
			category:  "",
			want:      model.MediaTypeTV,
		},
		{
			name:      "standalone S01 and S11 override movie",
			requested: model.MediaTypeMovie,
			title:     "Some.Short.Drama.S11.2026.1080p.WEB-DL",
			category:  "",
			want:      model.MediaTypeTV,
		},
		{
			name:      "S01E01 overrides movie",
			requested: model.MediaTypeMovie,
			title:     "Severance.S01E01.2160p.ATVP.WEB-DL",
			category:  "",
			want:      model.MediaTypeTV,
		},
		{
			name:      "Season 1 overrides movie",
			requested: model.MediaTypeMovie,
			title:     "Andor Season 1 2022 2160p WEB-DL",
			category:  "",
			want:      model.MediaTypeTV,
		},
		{
			name:      "cn total episodes 全100集 overrides movie",
			requested: model.MediaTypeMovie,
			title:     "某短剧 全100集 1080p WEB-DL",
			category:  "",
			want:      model.MediaTypeTV,
		},
		{
			name:      "EP range EP01-EP20 overrides movie",
			requested: model.MediaTypeMovie,
			title:     "Drama.Title.EP01-EP20.2026.1080p",
			category:  "",
			want:      model.MediaTypeTV,
		},
		{
			name:      "E range E01-E100 in auto mode",
			requested: "",
			title:     "Short.Drama.E01-E100.1080p.H265",
			category:  "",
			want:      model.MediaTypeTV,
		},
		{
			name:      "mteam anime category 405 in auto mode",
			requested: "",
			title:     "Frieren Beyond Journeys End S01E01 1080p",
			category:  "405",
			want:      model.MediaTypeAnime,
		},
		{
			name:      "mteam anime category 405 overrides movie",
			requested: model.MediaTypeMovie,
			title:     "Spirited Away 2001 1080p BluRay",
			category:  "405",
			want:      model.MediaTypeAnime,
		},
		{
			name:      "mteam tv category 402 in auto mode",
			requested: "",
			title:     "Three Body 2023 2160p WEB-DL",
			category:  "402",
			want:      model.MediaTypeTV,
		},
		{
			name:      "mteam tv category 449 in other/auto mode",
			requested: model.MediaTypeOther,
			title:     "Short Drama 2026 1080p",
			category:  "449",
			want:      model.MediaTypeTV,
		},
		{
			name:      "mteam movie category 419 in auto mode",
			requested: "",
			title:     "Dune.Part.Two.2024.2160p.WEB-DL",
			category:  "419",
			want:      model.MediaTypeMovie,
		},
		{
			name:      "Detective Conan movie stays movie",
			requested: model.MediaTypeMovie,
			title:     "Detective.Conan.Fallen.Angel.of.the.Highway.2026.1080p",
			category:  "",
			want:      model.MediaTypeMovie,
		},
		{
			name:      "movie 2012 does not false-positive as tv",
			requested: model.MediaTypeMovie,
			title:     "2012.2009.2160p.UHD.BluRay.x265",
			category:  "419",
			want:      model.MediaTypeMovie,
		},
		{
			name:      "movie Se7en does not false-positive as tv",
			requested: model.MediaTypeMovie,
			title:     "Se7en.1995.2160p.UHD.BluRay.Remux",
			category:  "439",
			want:      model.MediaTypeMovie,
		},
		{
			name:      "movie Blade Runner 2049 does not false-positive as tv",
			requested: model.MediaTypeMovie,
			title:     "Blade Runner 2049 2017 2160p BluRay DTS-HD MA 5.1",
			category:  "421",
			want:      model.MediaTypeMovie,
		},
		{
			name:      "movie Oppenheimer does not false-positive as tv",
			requested: model.MediaTypeMovie,
			title:     "Oppenheimer.2023.2160p.UHD.BluRay.HDR10.DTS-HD.MA.5.1",
			category:  "419",
			want:      model.MediaTypeMovie,
		},
		{
			name:      "movie Star Wars Episode 1 does not false-positive as tv",
			requested: model.MediaTypeMovie,
			title:     "Star.Wars.Episode.1.The.Phantom.Menace.1999.2160p",
			category:  "419",
			want:      model.MediaTypeMovie,
		},
		{
			name:      "explicit tv choice is preserved even on movie category",
			requested: model.MediaTypeTV,
			title:     "Some.Title.2025.1080p",
			category:  "419",
			want:      model.MediaTypeTV,
		},
		{
			name:      "explicit anime choice is preserved even on tv category",
			requested: model.MediaTypeAnime,
			title:     "Some.Anime.S01.1080p",
			category:  "402",
			want:      model.MediaTypeAnime,
		},
		{
			name:      "unknown category and non-episodic title in auto mode falls back to other",
			requested: "",
			title:     "Concert.Live.2025.1080p",
			category:  "406",
			want:      model.MediaTypeOther,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := resolveManualDownloadMediaType(tc.requested, tc.title, tc.category)
			if got != tc.want {
				t.Errorf("resolveManualDownloadMediaType(%q, %q, %q) = %q, want %q",
					tc.requested, tc.title, tc.category, got, tc.want)
			}
		})
	}
}

func TestMTeamDownloadMediaTypeInference(t *testing.T) {
	env := newTestEnv(t)

	cases := []struct {
		name      string
		payload   map[string]any
		wantMedia model.MediaType
	}{
		{
			name: "S01-S10 with stale movie auto-corrected to tv",
			payload: map[string]any{
				"torrent_id": "90001",
				"title":      "Bearing Arms into the Song S01-S10 2026 1080p WEB-DL H.265 AAC",
				"media_type": "movie",
			},
			wantMedia: model.MediaTypeTV,
		},
		{
			name: "第十一季 with empty media_type inferred as tv",
			payload: map[string]any{
				"torrent_id": "90002",
				"title":      "持械入宋：第十一季.1080p.WEB-DL.H265.AAC",
				"media_type": "",
			},
			wantMedia: model.MediaTypeTV,
		},
		{
			name: "第十一季 with movie auto-corrected to tv",
			payload: map[string]any{
				"torrent_id": "90003",
				"title":      "持械入宋：第十一季.1080p.WEB-DL.H265.AAC",
				"media_type": "movie",
			},
			wantMedia: model.MediaTypeTV,
		},
		{
			name: "category 405 with empty media_type inferred as anime",
			payload: map[string]any{
				"torrent_id": "90004",
				"title":      "Frieren 2023 1080p",
				"category":   "405",
				"media_type": "",
			},
			wantMedia: model.MediaTypeAnime,
		},
		{
			name: "category 402 with empty media_type inferred as tv",
			payload: map[string]any{
				"torrent_id": "90005",
				"title":      "Three Body 2023 1080p WEB-DL",
				"category":   "402",
				"media_type": "",
			},
			wantMedia: model.MediaTypeTV,
		},
		{
			name: "Detective Conan movie with movie stays movie",
			payload: map[string]any{
				"torrent_id": "90006",
				"title":      "Detective.Conan.Fallen.Angel.of.the.Highway.2026.1080p",
				"media_type": "movie",
			},
			wantMedia: model.MediaTypeMovie,
		},
		{
			name: "movie with empty media_type and category 419 inferred as movie",
			payload: map[string]any{
				"torrent_id": "90007",
				"title":      "Dune.Part.Two.2024.2160p.WEB-DL",
				"category":   "419",
				"media_type": "",
			},
			wantMedia: model.MediaTypeMovie,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := doReq(t, env.srv.Handler(), http.MethodPost, "/api/v1/mteam/download", tc.payload, nil)
			if rec.Code != http.StatusOK {
				t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
			}
			if env.dl.lastMediaType != tc.wantMedia {
				t.Errorf("submitted media_type=%q, want %q", env.dl.lastMediaType, tc.wantMedia)
			}
			data := decodeAPIResp(t, rec).Data.(map[string]any)
			if gotResp, _ := data["media_type"].(string); model.MediaType(gotResp) != tc.wantMedia {
				t.Errorf("response media_type=%q, want %q", gotResp, tc.wantMedia)
			}
		})
	}
}

func TestBrushCRUDAndActions(t *testing.T) {
	env := newTestEnv(t)

	// Validation: empty name -> 400
	recBad := doReq(t, env.srv.Handler(), http.MethodPost, "/api/v1/brush/tasks", map[string]any{"name": ""}, nil)
	if recBad.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d", recBad.Code)
	}

	// Create task
	recCreate := doReq(t, env.srv.Handler(), http.MethodPost, "/api/v1/brush/tasks", model.BrushTask{
		Name:       "Free Large Packs",
		SourceType: "mteam_large_pack",
		SavePath:   "/data/downloads/brush",
		State:      "Y",
	}, nil)
	if recCreate.Code != http.StatusOK {
		t.Fatalf("create brush task failed: %d %s", recCreate.Code, recCreate.Body.String())
	}

	// List tasks
	recList := doReq(t, env.srv.Handler(), http.MethodGet, "/api/v1/brush/tasks", nil, nil)
	if recList.Code != http.StatusOK {
		t.Fatalf("list brush tasks failed: %d", recList.Code)
	}
	tasks := decodeAPIResp(t, recList).Data.([]any)
	if len(tasks) != 1 {
		t.Fatalf("expected 1 task, got %d", len(tasks))
	}

	// Run task
	recRun := doReq(t, env.srv.Handler(), http.MethodPost, "/api/v1/brush/tasks/1/run", nil, nil)
	if recRun.Code != http.StatusOK {
		t.Fatalf("run brush task failed: %d", recRun.Code)
	}
	if len(env.brush.ranIDs) != 1 || env.brush.ranIDs[0] != 1 {
		t.Fatalf("expected task 1 ran, got %v", env.brush.ranIDs)
	}

	// Clean
	recClean := doReq(t, env.srv.Handler(), http.MethodPost, "/api/v1/brush/clean", nil, nil)
	if recClean.Code != http.StatusOK || !env.brush.cleaned {
		t.Fatalf("brush clean failed: status=%d cleaned=%v", recClean.Code, env.brush.cleaned)
	}

	// List brush torrents filtered by task_id
	recTor := doReq(t, env.srv.Handler(), http.MethodGet, "/api/v1/brush/torrents?task_id=2", nil, nil)
	if recTor.Code != http.StatusOK {
		t.Fatalf("list brush torrents failed: %d", recTor.Code)
	}
	btList := decodeAPIResp(t, recTor).Data.([]any)
	if len(btList) != 1 {
		t.Fatalf("expected 1 brush torrent for task 2, got %d", len(btList))
	}

	// Delete task
	recDel := doReq(t, env.srv.Handler(), http.MethodDelete, "/api/v1/brush/tasks/1", nil, nil)
	if recDel.Code != http.StatusOK {
		t.Fatalf("delete brush task failed: %d", recDel.Code)
	}
	recListAfter := doReq(t, env.srv.Handler(), http.MethodGet, "/api/v1/brush/tasks", nil, nil)
	if len(decodeAPIResp(t, recListAfter).Data.([]any)) != 0 {
		t.Fatalf("expected 0 tasks after delete")
	}
}

func TestQBEndpoints(t *testing.T) {
	env := newTestEnv(t)

	// Status
	recSt := doReq(t, env.srv.Handler(), http.MethodGet, "/api/v1/qb/status", nil, nil)
	if recSt.Code != http.StatusOK {
		t.Fatalf("qb status=%d", recSt.Code)
	}

	// Torrents with category filter
	recTor := doReq(t, env.srv.Handler(), http.MethodGet, "/api/v1/qb/torrents?category=movies", nil, nil)
	if recTor.Code != http.StatusOK {
		t.Fatalf("qb torrents=%d", recTor.Code)
	}
	if len(decodeAPIResp(t, recTor).Data.([]any)) != 1 {
		t.Fatalf("expected 1 movie torrent")
	}

	// Synced tasks
	recTasks := doReq(t, env.srv.Handler(), http.MethodGet, "/api/v1/qb/tasks?limit=50", nil, nil)
	if recTasks.Code != http.StatusOK || len(decodeAPIResp(t, recTasks).Data.([]any)) != 2 {
		t.Fatalf("qb tasks unexpected: %d %s", recTasks.Code, recTasks.Body.String())
	}

	// Submit URL
	recSub := doReq(t, env.srv.Handler(), http.MethodPost, "/api/v1/qb/download", map[string]any{
		"url":        "magnet:?xt=urn:btih:123456",
		"title":      "Inception",
		"media_type": "movie",
		"is_brush":   false,
	}, nil)
	if recSub.Code != http.StatusOK || env.dl.lastSubmittedURL != "magnet:?xt=urn:btih:123456" {
		t.Fatalf("qb submit url failed: %d %s", recSub.Code, recSub.Body.String())
	}

	// Control torrent
	recCtrl := doReq(t, env.srv.Handler(), http.MethodPost, "/api/v1/qb/torrents/h1/delete", map[string]any{
		"delete_files": true,
		"force":        true,
	}, nil)
	if recCtrl.Code != http.StatusOK {
		t.Fatalf("qb control failed: %d %s", recCtrl.Code, recCtrl.Body.String())
	}
	if env.dl.lastCtrlHash != "h1" || env.dl.lastCtrlAction != "delete" || !env.dl.lastCtrlDelFiles || !env.dl.lastCtrlForce {
		t.Fatalf("unexpected qb control args: hash=%q action=%q del=%v force=%v",
			env.dl.lastCtrlHash, env.dl.lastCtrlAction, env.dl.lastCtrlDelFiles, env.dl.lastCtrlForce)
	}

	// Sync, sync-categories, auto-remove
	for _, ep := range []string{"/api/v1/qb/sync", "/api/v1/qb/sync-categories", "/api/v1/qb/auto-remove"} {
		r := doReq(t, env.srv.Handler(), http.MethodPost, ep, nil, nil)
		if r.Code != http.StatusOK {
			t.Errorf("POST %s failed: %d %s", ep, r.Code, r.Body.String())
		}
	}
}

func TestDoubanAndSubscribeEndpoints(t *testing.T) {
	env := newTestEnv(t)

	// Douban sync
	recSync := doReq(t, env.srv.Handler(), http.MethodPost, "/api/v1/douban/sync", nil, nil)
	if recSync.Code != http.StatusOK {
		t.Fatalf("douban sync=%d", recSync.Code)
	}

	// Douban search missing q -> 400
	recBad := doReq(t, env.srv.Handler(), http.MethodGet, "/api/v1/douban/search", nil, nil)
	if recBad.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d", recBad.Code)
	}

	// Douban search ok
	recSearch := doReq(t, env.srv.Handler(), http.MethodGet, "/api/v1/douban/search?q=盗梦空间", nil, nil)
	if recSearch.Code != http.StatusOK || env.sub.lastKw != "盗梦空间" {
		t.Fatalf("douban search failed: %d kw=%q", recSearch.Code, env.sub.lastKw)
	}

	// Create subscription
	recSave := doReq(t, env.srv.Handler(), http.MethodPost, "/api/v1/subscriptions", model.Subscription{
		Title:         "三体",
		Year:          "2023",
		MediaType:     model.MediaTypeTV,
		Season:        1,
		TotalEpisodes: 30,
	}, nil)
	if recSave.Code != http.StatusOK {
		t.Fatalf("save sub=%d %s", recSave.Code, recSave.Body.String())
	}

	// List subscriptions
	recList := doReq(t, env.srv.Handler(), http.MethodGet, "/api/v1/subscriptions?state=active", nil, nil)
	if recList.Code != http.StatusOK || len(decodeAPIResp(t, recList).Data.([]any)) != 1 {
		t.Fatalf("list sub failed: %d %s", recList.Code, recList.Body.String())
	}

	// Search one & search all
	recOne := doReq(t, env.srv.Handler(), http.MethodPost, "/api/v1/subscriptions/1/search", nil, nil)
	if recOne.Code != http.StatusOK || len(env.sub.searched) != 1 || env.sub.searched[0] != 1 {
		t.Fatalf("search one failed: %d", recOne.Code)
	}
	recAll := doReq(t, env.srv.Handler(), http.MethodPost, "/api/v1/subscriptions/search-all", nil, nil)
	if recAll.Code != http.StatusOK {
		t.Fatalf("search all failed: %d", recAll.Code)
	}

	// Delete subscription
	recDel := doReq(t, env.srv.Handler(), http.MethodDelete, "/api/v1/subscriptions/1", nil, nil)
	if recDel.Code != http.StatusOK {
		t.Fatalf("delete sub failed: %d", recDel.Code)
	}
}

func TestEmbyAndOrganizerEndpoints(t *testing.T) {
	env := newTestEnv(t)

	// Emby status, libraries, items, sync, refresh
	recSt := doReq(t, env.srv.Handler(), http.MethodGet, "/api/v1/emby/status", nil, nil)
	if recSt.Code != http.StatusOK {
		t.Fatalf("emby status=%d", recSt.Code)
	}
	if decodeAPIResp(t, recSt).Data.(map[string]any)["server_name"] != "NAS-Emby" {
		t.Fatalf("unexpected emby server_name")
	}

	recLibs := doReq(t, env.srv.Handler(), http.MethodGet, "/api/v1/emby/libraries", nil, nil)
	if recLibs.Code != http.StatusOK || len(decodeAPIResp(t, recLibs).Data.([]any)) != 1 {
		t.Fatalf("emby libraries failed: %d", recLibs.Code)
	}

	recItems := doReq(t, env.srv.Handler(), http.MethodGet, "/api/v1/emby/items?type=Movie", nil, nil)
	if recItems.Code != http.StatusOK || len(decodeAPIResp(t, recItems).Data.([]any)) != 1 {
		t.Fatalf("emby items failed: %d", recItems.Code)
	}

	recSync := doReq(t, env.srv.Handler(), http.MethodPost, "/api/v1/emby/sync", nil, nil)
	if recSync.Code != http.StatusOK {
		t.Fatalf("emby sync failed: %d", recSync.Code)
	}

	recRef := doReq(t, env.srv.Handler(), http.MethodPost, "/api/v1/emby/refresh", nil, nil)
	if recRef.Code != http.StatusOK || !env.emby.refreshed {
		t.Fatalf("emby refresh failed: %d", recRef.Code)
	}

	// Organizer analyze
	recAn := doReq(t, env.srv.Handler(), http.MethodPost, "/api/v1/organizer/analyze", map[string]any{
		"filename":   "Dune.Part.Two.2024.2160p.mkv",
		"parent_dir": "/data/downloads/movies",
	}, nil)
	if recAn.Code != http.StatusOK {
		t.Fatalf("organizer analyze failed: %d %s", recAn.Code, recAn.Body.String())
	}
	anData := decodeAPIResp(t, recAn).Data.(map[string]any)
	if !strings.Contains(anData["target_path"].(string), "沙丘2") {
		t.Fatalf("unexpected target_path: %v", anData["target_path"])
	}

	// Organizer sync-qb with empty body (dry_run=false) and with dry_run=true
	recSQB := doReq(t, env.srv.Handler(), http.MethodPost, "/api/v1/organizer/sync-qb", nil, nil)
	if recSQB.Code != http.StatusOK || env.org.lastDryRun {
		t.Fatalf("organizer sync-qb failed: %d dryRun=%v", recSQB.Code, env.org.lastDryRun)
	}

	// Organizer sync-dirs
	recSD := doReq(t, env.srv.Handler(), http.MethodPost, "/api/v1/organizer/sync-dirs", map[string]any{
		"sync_dir_id": "manual-inbox",
		"dry_run":     true,
	}, nil)
	if recSD.Code != http.StatusOK || env.org.lastSyncDirID != "manual-inbox" || !env.org.lastDryRun {
		t.Fatalf("organizer sync-dirs failed: %d id=%q dry=%v", recSD.Code, env.org.lastSyncDirID, env.org.lastDryRun)
	}

	// Organizer ai-organize
	recAI := doReq(t, env.srv.Handler(), http.MethodPost, "/api/v1/organizer/ai-organize", map[string]any{
		"target_dir": "/data/media/unknown",
		"dry_run":    true,
	}, nil)
	if recAI.Code != http.StatusOK || env.org.lastTargetDir != "/data/media/unknown" || !env.org.lastDryRun {
		t.Fatalf("organizer ai-organize failed: %d dir=%q dry=%v", recAI.Code, env.org.lastTargetDir, env.org.lastDryRun)
	}

	// Organizer records
	recRec := doReq(t, env.srv.Handler(), http.MethodGet, "/api/v1/organizer/records?limit=50", nil, nil)
	if recRec.Code != http.StatusOK || len(decodeAPIResp(t, recRec).Data.([]any)) != 1 {
		t.Fatalf("organizer records failed: %d", recRec.Code)
	}
}

func TestAPIKeyAuthMiddleware(t *testing.T) {
	env := newTestEnv(t)

	cfg := env.cfgMgr.Get()
	cfg.Server.APIKey = "super-secret-token"
	if err := env.cfgMgr.Update(cfg); err != nil {
		t.Fatalf("update api key: %v", err)
	}

	// /healthz and / remain accessible without key
	if r := doReq(t, env.srv.Handler(), http.MethodGet, "/healthz", nil, nil); r.Code != http.StatusOK {
		t.Fatalf("/healthz should bypass auth, got %d", r.Code)
	}
	if r := doReq(t, env.srv.Handler(), http.MethodGet, "/", nil, nil); r.Code != http.StatusOK {
		t.Fatalf("/ should bypass auth, got %d", r.Code)
	}

	// Missing key -> 401
	if r := doReq(t, env.srv.Handler(), http.MethodGet, "/api/v1/dashboard", nil, nil); r.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 without key, got %d", r.Code)
	}
	// Wrong key -> 401
	if r := doReq(t, env.srv.Handler(), http.MethodGet, "/api/v1/dashboard", nil, map[string]string{"X-API-Key": "wrong"}); r.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 with wrong key, got %d", r.Code)
	}
	// Query param NOT allowed on normal /api/v1/* endpoints
	if r := doReq(t, env.srv.Handler(), http.MethodGet, "/api/v1/dashboard?apikey=super-secret-token", nil, nil); r.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 for query key on non-RSS endpoint, got %d", r.Code)
	}
	// Valid X-API-Key header -> 200
	if r := doReq(t, env.srv.Handler(), http.MethodGet, "/api/v1/dashboard", nil, map[string]string{"X-API-Key": "super-secret-token"}); r.Code != http.StatusOK {
		t.Fatalf("expected 200 with X-API-Key, got %d", r.Code)
	}
	// Valid Authorization Bearer header -> 200
	if r := doReq(t, env.srv.Handler(), http.MethodGet, "/api/v1/dashboard", nil, map[string]string{"Authorization": "Bearer super-secret-token"}); r.Code != http.StatusOK {
		t.Fatalf("expected 200 with Bearer token, got %d", r.Code)
	}

	// RSS endpoint supports ?apikey=
	if r := doReq(t, env.srv.Handler(), http.MethodGet, "/api/v1/mteam/large-packs/rss", nil, nil); r.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 on RSS without key, got %d", r.Code)
	}
	if r := doReq(t, env.srv.Handler(), http.MethodGet, "/api/v1/mteam/large-packs/rss?apikey=super-secret-token", nil, nil); r.Code != http.StatusOK {
		t.Fatalf("expected 200 on RSS with ?apikey=, got %d", r.Code)
	}
}

func TestNilServicesReturn503AndUnknownAPIReturns404(t *testing.T) {
	srv := New(nil, Dependencies{})

	cases := []struct {
		method string
		path   string
	}{
		{http.MethodGet, "/api/v1/config"},
		{http.MethodGet, "/api/v1/mteam/test"},
		{http.MethodGet, "/api/v1/brush/tasks"},
		{http.MethodGet, "/api/v1/qb/status"},
		{http.MethodGet, "/api/v1/subscriptions"},
		{http.MethodGet, "/api/v1/emby/status"},
		{http.MethodGet, "/api/v1/organizer/records"},
	}
	for _, tc := range cases {
		rec := doReq(t, srv.Handler(), tc.method, tc.path, nil, nil)
		if rec.Code != http.StatusServiceUnavailable {
			t.Errorf("%s %s expected 503 when service nil, got %d", tc.method, tc.path, rec.Code)
		}
		resp := decodeAPIResp(t, rec)
		if resp.Code != http.StatusServiceUnavailable {
			t.Errorf("%s %s expected code=503, got %d", tc.method, tc.path, resp.Code)
		}
	}

	rec404 := doReq(t, srv.Handler(), http.MethodGet, "/api/v1/does-not-exist", nil, nil)
	if rec404.Code != http.StatusNotFound {
		t.Fatalf("expected 404 for unknown API route, got %d", rec404.Code)
	}
}

func TestBrushEditStatsAndSubUnavailableHistoryRoutes(t *testing.T) {
	env := newTestEnv(t)

	// Create brush task, then GET and PUT edit it
	recCreate := doReq(t, env.srv.Handler(), http.MethodPost, "/api/v1/brush/tasks", map[string]any{
		"name":        "MTeam-Brush",
		"source_type": "rss",
		"state":       "Y",
		"rule":        map[string]any{"free_only": true, "max_seed_size_gb": 100, "max_size_gb": 50},
	}, nil)
	if recCreate.Code != http.StatusOK {
		t.Fatalf("create brush task failed: %d %s", recCreate.Code, recCreate.Body.String())
	}
	recPut := doReq(t, env.srv.Handler(), http.MethodPut, "/api/v1/brush/tasks/1", map[string]any{
		"name":        "MTeam-Brush-Updated",
		"source_type": "rss",
		"state":       "S",
		"rule":        map[string]any{"free_only": true, "max_seed_size_gb": 80, "max_size_gb": 40, "download_limit_kb": 5120},
	}, nil)
	if recPut.Code != http.StatusOK {
		t.Fatalf("PUT brush task failed: %d %s", recPut.Code, recPut.Body.String())
	}
	recStats := doReq(t, env.srv.Handler(), http.MethodGet, "/api/v1/brush/stats", nil, nil)
	if recStats.Code != http.StatusOK {
		t.Fatalf("GET brush stats failed: %d %s", recStats.Code, recStats.Body.String())
	}

	// Subscriptions unavailable & history endpoints
	recUnavail := doReq(t, env.srv.Handler(), http.MethodGet, "/api/v1/subscriptions/unavailable", nil, nil)
	if recUnavail.Code != http.StatusOK {
		t.Fatalf("GET subscriptions unavailable failed: %d %s", recUnavail.Code, recUnavail.Body.String())
	}
	recHist := doReq(t, env.srv.Handler(), http.MethodGet, "/api/v1/subscriptions/history", nil, nil)
	if recHist.Code != http.StatusOK {
		t.Fatalf("GET subscriptions history failed: %d %s", recHist.Code, recHist.Body.String())
	}
	recResub := doReq(t, env.srv.Handler(), http.MethodPost, "/api/v1/subscriptions/history/1/resubscribe", nil, nil)
	if recResub.Code != http.StatusOK {
		t.Fatalf("POST resubscribe failed: %d %s", recResub.Code, recResub.Body.String())
	}
	recDelHist := doReq(t, env.srv.Handler(), http.MethodDelete, "/api/v1/subscriptions/history/1", nil, nil)
	if recDelHist.Code != http.StatusOK {
		t.Fatalf("DELETE history failed: %d %s", recDelHist.Code, recDelHist.Body.String())
	}
}

func TestConfigExampleYAMLMatchesSchema(t *testing.T) {
	examplePath := filepath.Join("..", "..", "configs", "config.example.yaml")
	data, err := os.ReadFile(examplePath)
	if err != nil {
		t.Fatalf("read %s: %v", examplePath, err)
	}
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	var cfg config.Config
	if err := dec.Decode(&cfg); err != nil {
		t.Fatalf("config.example.yaml does not strictly match config.Config schema: %v", err)
	}
	if cfg.Server.Port != 3000 || cfg.Organizer.TransferMode != "hardlink" {
		t.Fatalf("unexpected decoded example values: port=%d mode=%q", cfg.Server.Port, cfg.Organizer.TransferMode)
	}
}

func TestServerStartGracefulShutdown(t *testing.T) {
	// Find a free localhost port
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen ephemeral: %v", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()

	env := newTestEnv(t)
	cfg := env.cfgMgr.Get()
	cfg.Server.Host = "127.0.0.1"
	cfg.Server.Port = port
	if err := env.cfgMgr.Update(cfg); err != nil {
		t.Fatalf("update port: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		errCh <- env.srv.Start(ctx)
	}()

	// Poll /healthz until listening
	url := "http://" + net.JoinHostPort("127.0.0.1", strings.TrimSpace(ln.Addr().String()[strings.LastIndex(ln.Addr().String(), ":")+1:])) + "/healthz"
	client := &http.Client{Timeout: time.Second}
	var ready bool
	for i := 0; i < 30; i++ {
		resp, reqErr := client.Get(url)
		if reqErr == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				ready = true
				break
			}
		}
		time.Sleep(25 * time.Millisecond)
	}
	if !ready {
		cancel()
		t.Fatalf("server did not become ready at %s", url)
	}

	cancel()
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("expected clean shutdown, got error: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for graceful shutdown")
	}
}

func TestAuthMiddlewareAllAPIPathsAndMultiCandidate(t *testing.T) {
	env := newTestEnv(t)
	cfg := env.cfgMgr.Get()
	cfg.Server.APIKey = "velabox-secret-key"
	if err := env.cfgMgr.Update(cfg); err != nil {
		t.Fatalf("update api key: %v", err)
	}

	// Non-v1 /api/ paths must ALSO be protected by auth middleware.
	for _, path := range []string{"/api/", "/api/unknown", "/api/v2/status"} {
		if r := doReq(t, env.srv.Handler(), http.MethodGet, path, nil, nil); r.Code != http.StatusUnauthorized {
			t.Fatalf("expected 401 for unauthenticated %s, got %d", path, r.Code)
		}
	}

	// Proxy Authorization header must NOT block a valid RSS ?apikey= or ?api_key=.
	if r := doReq(t, env.srv.Handler(), http.MethodGet, "/api/v1/mteam/large-packs/rss?apikey=velabox-secret-key", nil, map[string]string{
		"Authorization": "Bearer proxy-upstream-token",
	}); r.Code != http.StatusOK {
		t.Fatalf("expected 200 on RSS when proxy Authorization differs from valid ?apikey=, got %d (%s)", r.Code, r.Body.String())
	}
	if r := doReq(t, env.srv.Handler(), http.MethodGet, "/api/v1/mteam/large-packs/rss?api_key=velabox-secret-key", nil, map[string]string{
		"X-API-Key":     "wrong-key",
		"Authorization": "Bearer proxy-token",
	}); r.Code != http.StatusOK {
		t.Fatalf("expected 200 on RSS when valid ?api_key= matches alongside mismatched headers, got %d", r.Code)
	}

	// Valid Bearer header accepted even if X-API-Key header has another value.
	if r := doReq(t, env.srv.Handler(), http.MethodGet, "/api/v1/dashboard", nil, map[string]string{
		"X-API-Key":     "other-key",
		"Authorization": "Bearer velabox-secret-key",
	}); r.Code != http.StatusOK {
		t.Fatalf("expected 200 when Bearer matches alongside wrong X-API-Key, got %d", r.Code)
	}
}

func TestPutConfigValidationAtomicConcurrencyAndSecrets(t *testing.T) {
	t.Setenv("MTEAM_API_KEY", "env-only-mt-key")
	env := newTestEnv(t)

	// Invalid server.port -> 400
	for _, badPort := range []int{0, -5, 65536, 99999} {
		r := doReq(t, env.srv.Handler(), http.MethodPut, "/api/v1/config", map[string]any{
			"server": map[string]any{"port": badPort},
		}, nil)
		if r.Code != http.StatusBadRequest {
			t.Fatalf("expected 400 for server.port=%d, got %d (%s)", badPort, r.Code, r.Body.String())
		}
	}

	// Invalid organizer.transfer_mode -> 400
	rMode := doReq(t, env.srv.Handler(), http.MethodPut, "/api/v1/config", map[string]any{
		"organizer": map[string]any{"transfer_mode": "rsync"},
	}, nil)
	if rMode.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for invalid transfer_mode, got %d", rMode.Code)
	}

	// Unsafe organizer.quarantine_dir -> 400
	for _, badQ := range []string{"../escape", "/tmp/q", "a/b", `a\b`, "."} {
		r := doReq(t, env.srv.Handler(), http.MethodPut, "/api/v1/config", map[string]any{
			"organizer": map[string]any{"quarantine_dir": badQ},
		}, nil)
		if r.Code != http.StatusBadRequest {
			t.Fatalf("expected 400 for unsafe quarantine_dir=%q, got %d (%s)", badQ, r.Code, r.Body.String())
		}
	}

	// Submitting "***" when existing secret is empty keeps it "" (never persists literal "***")
	// and preserves env-only secret in memory without writing it to disk.
	rMask := doReq(t, env.srv.Handler(), http.MethodPut, "/api/v1/config", map[string]any{
		"server": map[string]any{"api_key": "***"},
		"mteam":  map[string]any{"api_key": "***", "large_pack_min_gb": 55},
	}, nil)
	if rMask.Code != http.StatusOK {
		t.Fatalf("expected 200 for masked update, got %d (%s)", rMask.Code, rMask.Body.String())
	}
	if env.cfgMgr.Get().Server.APIKey != "" {
		t.Fatalf("expected empty Server.APIKey to remain empty on '***', got %q", env.cfgMgr.Get().Server.APIKey)
	}
	if env.cfgMgr.Get().MTeam.APIKey != "env-only-mt-key" {
		t.Fatalf("expected runtime MTeam.APIKey preserved from env, got %q", env.cfgMgr.Get().MTeam.APIKey)
	}
	diskRaw, err := os.ReadFile(env.cfgMgr.Path())
	if err != nil {
		t.Fatalf("read yaml: %v", err)
	}
	if strings.Contains(string(diskRaw), "env-only-mt-key") {
		t.Fatalf("env-only MTEAM_API_KEY must not be persisted to disk YAML")
	}

	// Concurrent partial PUT /api/v1/config requests must not lose updates.
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		r := doReq(t, env.srv.Handler(), http.MethodPut, "/api/v1/config", map[string]any{
			"server": map[string]any{"log_level": "debug"},
		}, nil)
		if r.Code != http.StatusOK {
			t.Errorf("concurrent PUT 1 failed: %d %s", r.Code, r.Body.String())
		}
	}()
	go func() {
		defer wg.Done()
		r := doReq(t, env.srv.Handler(), http.MethodPut, "/api/v1/config", map[string]any{
			"mteam": map[string]any{"large_pack_min_gb": 88},
		}, nil)
		if r.Code != http.StatusOK {
			t.Errorf("concurrent PUT 2 failed: %d %s", r.Code, r.Body.String())
		}
	}()
	wg.Wait()

	final := env.cfgMgr.Get()
	if final.Server.LogLevel != "debug" || final.MTeam.LargePackMinGB != 88 {
		t.Fatalf("concurrent PUT /api/v1/config lost update: log_level=%q min_gb=%v", final.Server.LogLevel, final.MTeam.LargePackMinGB)
	}
}

func TestDashboardDisabledModulesConcurrencyAndBrushExclusion(t *testing.T) {
	env := newTestEnv(t)
	if _, err := env.cfgMgr.Modify(func(c *config.Config) error {
		c.Emby.Enabled = true
		return nil
	}); err != nil {
		t.Fatalf("enable emby for concurrency test: %v", err)
	}

	// Add a completed brush download task; it must NOT be counted in pending_organize.
	env.dl.tasks = []model.DownloadTask{
		{ID: 1, Hash: "h1", Name: "Dune.2024", Source: "subscribe", Progress: 1.0, Organized: true},
		{ID: 2, Hash: "h2", Name: "Pending.Movie", Source: "manual", Progress: 1.0, Organized: false},
		{ID: 3, Hash: "h3", Name: "Brush.Pack", Source: "brush", Progress: 1.0, Organized: false},
	}

	// Simulate both qB and Emby taking 120ms each; concurrent execution must finish well under 240ms.
	env.dl.statusDelay = 120 * time.Millisecond
	env.emby.countsDelay = 120 * time.Millisecond
	start := time.Now()
	rec := doReq(t, env.srv.Handler(), http.MethodGet, "/api/v1/dashboard", nil, nil)
	elapsed := time.Since(start)
	if rec.Code != http.StatusOK {
		t.Fatalf("dashboard failed: %d", rec.Code)
	}
	if elapsed >= 220*time.Millisecond {
		t.Fatalf("expected concurrent qB and Emby checks (~120ms), took %v", elapsed)
	}
	qbData := decodeAPIResp(t, rec).Data.(map[string]any)["qb"].(map[string]any)
	if qbData["pending_organize"].(float64) != 1 {
		t.Fatalf("expected pending_organize=1 (excluding brush), got %v", qbData["pending_organize"])
	}

	// Disable qB and Emby: dashboard must skip health checks completely.
	env.dl.statusDelay = 0
	env.emby.countsDelay = 0
	prevQBCalls := env.dl.statusCalls.Load()
	prevEmbyCalls := env.emby.countsCalls.Load()

	cfg := env.cfgMgr.Get()
	cfg.QBittorrent.Enabled = false
	cfg.Emby.Enabled = false
	if err := env.cfgMgr.Update(cfg); err != nil {
		t.Fatalf("disable qb/emby: %v", err)
	}

	rec2 := doReq(t, env.srv.Handler(), http.MethodGet, "/api/v1/dashboard", nil, nil)
	if rec2.Code != http.StatusOK {
		t.Fatalf("dashboard with disabled modules failed: %d", rec2.Code)
	}
	if env.dl.statusCalls.Load() != prevQBCalls {
		t.Fatalf("expected qB GetStatus skipped when disabled")
	}
	if env.emby.countsCalls.Load() != prevEmbyCalls {
		t.Fatalf("expected Emby GetCounts skipped when disabled")
	}
	data2 := decodeAPIResp(t, rec2).Data.(map[string]any)
	if data2["qb"].(map[string]any)["connected"] != false || data2["emby"].(map[string]any)["connected"] != false {
		t.Fatalf("expected disabled modules marked connected=false: %+v", data2)
	}
}

func TestMTeamTestNoDuplicateErrorMessage(t *testing.T) {
	env := newTestEnv(t)
	env.mteam.testOK = false
	env.mteam.testErr = errors.New("dial tcp 127.0.0.1:443: connection refused")
	env.mteam.testMsg = "连接失败：" + env.mteam.testErr.Error()

	rec := doReq(t, env.srv.Handler(), http.MethodGet, "/api/v1/mteam/test", nil, nil)
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("expected 502, got %d", rec.Code)
	}
	resp := decodeAPIResp(t, rec)
	if strings.Count(resp.Message, "connection refused") != 1 || strings.Count(resp.Message, "连接失败：") != 1 {
		t.Fatalf("unexpected duplicated error message: %q", resp.Message)
	}
}

func TestBrushValidationZeroStatsAndRunErrors(t *testing.T) {
	env := newTestEnv(t)

	// POST zeroes client-supplied ID and stats, and defaults empty SourceType / State.
	rec := doReq(t, env.srv.Handler(), http.MethodPost, "/api/v1/brush/tasks", map[string]any{
		"id":             999,
		"name":           "Auto Defaults",
		"download_count": 50,
		"remove_count":   20,
		"download_bytes": 123456,
		"upload_bytes":   654321,
	}, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d (%s)", rec.Code, rec.Body.String())
	}
	data := decodeAPIResp(t, rec).Data.(map[string]any)
	if int64(data["id"].(float64)) != 1 {
		t.Fatalf("expected server-assigned id=1, got %v", data["id"])
	}
	if data["source_type"] != "mteam_large_pack" || data["state"] != "Y" {
		t.Fatalf("expected defaults mteam_large_pack/Y, got %v/%v", data["source_type"], data["state"])
	}
	for _, field := range []string{"download_count", "remove_count", "download_bytes", "upload_bytes"} {
		if data[field].(float64) != 0 {
			t.Fatalf("expected POST %s zeroed, got %v", field, data[field])
		}
	}

	// Invalid SourceType, State, IncludeRegex, ExcludeRegex -> 400 on both POST and PUT.
	badPayloads := []map[string]any{
		{"name": "BadSource", "source_type": "invalid_src"},
		{"name": "BadState", "state": "Z"},
		{"name": "BadInclude", "rule": map[string]any{"include_regex": "[unclosed"}},
		{"name": "BadExclude", "rule": map[string]any{"exclude_regex": "(unclosed"}},
	}
	for _, payload := range badPayloads {
		if r := doReq(t, env.srv.Handler(), http.MethodPost, "/api/v1/brush/tasks", payload, nil); r.Code != http.StatusBadRequest {
			t.Fatalf("POST expected 400 for %v, got %d", payload, r.Code)
		}
		if r := doReq(t, env.srv.Handler(), http.MethodPut, "/api/v1/brush/tasks/1", payload, nil); r.Code != http.StatusBadRequest {
			t.Fatalf("PUT expected 400 for %v, got %d", payload, r.Code)
		}
	}

	// RunTask error mapping: sql.ErrNoRows -> 404, invalid regex -> 400.
	env.brush.runErr = fmt.Errorf("get brush task 99: %w", sql.ErrNoRows)
	if r := doReq(t, env.srv.Handler(), http.MethodPost, "/api/v1/brush/tasks/99/run", nil, nil); r.Code != http.StatusNotFound {
		t.Fatalf("expected 404 for sql.ErrNoRows, got %d", r.Code)
	}
	env.brush.runErr = errors.New(`invalid include_regex "[bad": error parsing regexp`)
	if r := doReq(t, env.srv.Handler(), http.MethodPost, "/api/v1/brush/tasks/1/run", nil, nil); r.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for invalid regex in RunTask, got %d", r.Code)
	}
}

func TestSubscriptionValidationUpdateProtectionAndErrors(t *testing.T) {
	env := newTestEnv(t)

	// POST zeroes ID and rejects invalid regex.
	if r := doReq(t, env.srv.Handler(), http.MethodPost, "/api/v1/subscriptions", map[string]any{
		"title":         "BadRegex",
		"include_regex": "[unclosed",
	}, nil); r.Code != http.StatusBadRequest {
		t.Fatalf("POST sub expected 400 for invalid include_regex, got %d", r.Code)
	}
	recCreate := doReq(t, env.srv.Handler(), http.MethodPost, "/api/v1/subscriptions", map[string]any{
		"id":             777,
		"title":          "三体",
		"media_type":     "tv",
		"season":         1,
		"start_episode":  1,
		"total_episodes": 12,
	}, nil)
	if recCreate.Code != http.StatusOK {
		t.Fatalf("POST sub failed: %d %s", recCreate.Code, recCreate.Body.String())
	}
	if int64(decodeAPIResp(t, recCreate).Data.(map[string]any)["id"].(float64)) != 1 {
		t.Fatalf("POST sub must zero client ID")
	}

	// Seed server-managed read-only fields & completed state in mock store.
	createdAt := time.Date(2025, 1, 1, 10, 0, 0, 0, time.UTC)
	searchedAt := time.Date(2025, 1, 2, 10, 0, 0, 0, time.UTC)
	completedAt := time.Date(2025, 1, 3, 10, 0, 0, 0, time.UTC)
	env.sub.mu.Lock()
	s1 := env.sub.subs[1]
	s1.CreatedAt = createdAt
	s1.LastSearchedAt = searchedAt
	s1.LastSearchStatus = "completed"
	s1.LastSearchMessage = "done"
	s1.LastCandidates = 10
	s1.LastMatched = 3
	s1.CompletedAt = completedAt
	s1.State = "completed"
	s1.MissingEpisodes = []int{11, 12}
	env.sub.subs[1] = s1
	env.sub.mu.Unlock()

	// PUT invalid regex -> 400
	if r := doReq(t, env.srv.Handler(), http.MethodPut, "/api/v1/subscriptions/1", map[string]any{
		"exclude_regex": "(bad",
	}, nil); r.Code != http.StatusBadRequest {
		t.Fatalf("PUT sub expected 400 for invalid regex, got %d", r.Code)
	}

	// PUT trying to forge read-only fields (without changing criteria/state) keeps server values intact.
	rForge := doReq(t, env.srv.Handler(), http.MethodPut, "/api/v1/subscriptions/1", map[string]any{
		"note":                "just a note",
		"last_search_status":  "forged",
		"last_search_message": "forged",
		"last_candidates":     999,
		"last_matched":        888,
	}, nil)
	if rForge.Code != http.StatusOK {
		t.Fatalf("PUT note failed: %d %s", rForge.Code, rForge.Body.String())
	}
	got1, _ := env.sub.Get(1)
	if got1.LastSearchStatus != "completed" || got1.LastCandidates != 10 || got1.LastMatched != 3 || !got1.CompletedAt.Equal(completedAt) || !got1.CreatedAt.Equal(createdAt) {
		t.Fatalf("read-only fields were not protected: %+v", got1)
	}

	// PUT reactivating from completed -> active AND increasing TotalEpisodes 12 -> 15:
	// clears CompletedAt & LastSearchStatus, and appends 13, 14, 15 to MissingEpisodes.
	rInc := doReq(t, env.srv.Handler(), http.MethodPut, "/api/v1/subscriptions/1", map[string]any{
		"state":          "active",
		"total_episodes": 15,
	}, nil)
	if rInc.Code != http.StatusOK {
		t.Fatalf("PUT reactivate + increase episodes failed: %d %s", rInc.Code, rInc.Body.String())
	}
	got2, _ := env.sub.Get(1)
	if !got2.CompletedAt.IsZero() || got2.LastSearchStatus != "" {
		t.Fatalf("expected CompletedAt & LastSearchStatus cleared on reactivation, got %+v", got2)
	}
	wantMissing := []int{11, 12, 13, 14, 15}
	if !reflect.DeepEqual(got2.MissingEpisodes, wantMissing) {
		t.Fatalf("expected MissingEpisodes=%v, got %v", wantMissing, got2.MissingEpisodes)
	}

	// PUT changing Season clears MissingEpisodes so AddOrUpdate regenerates them.
	rSeason := doReq(t, env.srv.Handler(), http.MethodPut, "/api/v1/subscriptions/1", map[string]any{
		"season": 2,
	}, nil)
	if rSeason.Code != http.StatusOK {
		t.Fatalf("PUT season change failed: %d", rSeason.Code)
	}
	got3, _ := env.sub.Get(1)
	if got3.MissingEpisodes != nil {
		t.Fatalf("expected MissingEpisodes cleared on season change, got %v", got3.MissingEpisodes)
	}

	// PUT changing MediaType to movie clears Season=0 and MissingEpisodes=nil.
	rMovie := doReq(t, env.srv.Handler(), http.MethodPut, "/api/v1/subscriptions/1", map[string]any{
		"media_type": "movie",
	}, nil)
	if rMovie.Code != http.StatusOK {
		t.Fatalf("PUT movie change failed: %d", rMovie.Code)
	}
	got4, _ := env.sub.Get(1)
	if got4.Season != 0 || got4.MissingEpisodes != nil {
		t.Fatalf("expected Season=0 & MissingEpisodes=nil for movie, got season=%d missing=%v", got4.Season, got4.MissingEpisodes)
	}

	// PUT manually marking an active subscription as completed sets CompletedAt, LastSearchStatus, and clears MissingEpisodes.
	rManualDone := doReq(t, env.srv.Handler(), http.MethodPut, "/api/v1/subscriptions/1", map[string]any{
		"state": "completed",
	}, nil)
	if rManualDone.Code != http.StatusOK {
		t.Fatalf("PUT mark completed failed: %d %s", rManualDone.Code, rManualDone.Body.String())
	}
	got5, _ := env.sub.Get(1)
	if got5.State != "completed" || got5.LastSearchStatus != "completed" || got5.CompletedAt.IsZero() || got5.MissingEpisodes != nil {
		t.Fatalf("expected completed metadata populated on manual completion, got %+v", got5)
	}

	// POST creating a completed subscription directly populates CompletedAt and LastSearchStatus.
	rPostDone := doReq(t, env.srv.Handler(), http.MethodPost, "/api/v1/subscriptions", map[string]any{
		"title":      "已完成电影",
		"media_type": "movie",
		"state":      "completed",
	}, nil)
	if rPostDone.Code != http.StatusOK {
		t.Fatalf("POST completed sub failed: %d %s", rPostDone.Code, rPostDone.Body.String())
	}
	doneID := int64(decodeAPIResp(t, rPostDone).Data.(map[string]any)["id"].(float64))
	gotDone, _ := env.sub.Get(doneID)
	if gotDone.State != "completed" || gotDone.LastSearchStatus != "completed" || gotDone.CompletedAt.IsZero() {
		t.Fatalf("expected POST completed sub to populate completion fields, got %+v", gotDone)
	}

	// Error code mapping for SearchOne and ResubscribeFromHistory -> 404.
	env.sub.searchOneErr = subscribe.ErrSubscriptionNotFound
	if r := doReq(t, env.srv.Handler(), http.MethodPost, "/api/v1/subscriptions/999/search", nil, nil); r.Code != http.StatusNotFound {
		t.Fatalf("expected 404 for ErrSubscriptionNotFound, got %d", r.Code)
	}
	if r := doReq(t, env.srv.Handler(), http.MethodPost, "/api/v1/subscriptions/history/999/resubscribe", nil, nil); r.Code != http.StatusNotFound {
		t.Fatalf("expected 404 for missing history resubscribe, got %d", r.Code)
	}
}

func TestQBControlErrorStatusCodesAndLimitCap(t *testing.T) {
	env := newTestEnv(t)

	// Protected torrent -> 409 Conflict
	env.dl.ctrlErr = fmt.Errorf("%w: h1", download.ErrTorrentProtected)
	if r := doReq(t, env.srv.Handler(), http.MethodPost, "/api/v1/qb/torrents/h1/delete", nil, nil); r.Code != http.StatusConflict {
		t.Fatalf("expected 409 for protected torrent, got %d", r.Code)
	}

	// Unsupported action -> 400 Bad Request
	env.dl.ctrlErr = errors.New(`unsupported download control action: "explode"`)
	if r := doReq(t, env.srv.Handler(), http.MethodPost, "/api/v1/qb/torrents/h1/explode", nil, nil); r.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for unsupported action, got %d", r.Code)
	}

	// parseQueryInt caps huge limit at 1000
	if r := doReq(t, env.srv.Handler(), http.MethodGet, "/api/v1/qb/tasks?limit=99999999", nil, nil); r.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", r.Code)
	}
	if env.dl.lastTasksLimit != 1000 {
		t.Fatalf("expected limit capped at 1000, got %d", env.dl.lastTasksLimit)
	}
}

func TestEmbyItemsTypeNormalizationAndSearchFields(t *testing.T) {
	env := newTestEnv(t)
	env.emby.items = []model.EmbyItem{
		{ID: "e1", Name: "沙丘2", ItemType: "Movie", Year: "2024", TMDBID: "693134", IMDbID: "tt15239678", LibraryName: "电影"},
		{ID: "e2", Name: "三体", ItemType: "Series", Year: "2023", TMDBID: "202250", IMDbID: "tt20242042", LibraryName: "剧集"},
	}

	// type=movie -> Movie, type=tv -> Series, type=SERIES -> Series
	if r := doReq(t, env.srv.Handler(), http.MethodGet, "/api/v1/emby/items?type=movie", nil, nil); r.Code != http.StatusOK || len(decodeAPIResp(t, r).Data.([]any)) != 1 {
		t.Fatalf("expected 1 Movie for type=movie, got %d %s", r.Code, r.Body.String())
	}
	if r := doReq(t, env.srv.Handler(), http.MethodGet, "/api/v1/emby/items?type=tv", nil, nil); r.Code != http.StatusOK || len(decodeAPIResp(t, r).Data.([]any)) != 1 {
		t.Fatalf("expected 1 Series for type=tv, got %d %s", r.Code, r.Body.String())
	}
	if r := doReq(t, env.srv.Handler(), http.MethodGet, "/api/v1/emby/items?type=SERIES", nil, nil); r.Code != http.StatusOK || len(decodeAPIResp(t, r).Data.([]any)) != 1 {
		t.Fatalf("expected 1 Series for type=SERIES, got %d %s", r.Code, r.Body.String())
	}

	// q matches IMDbID and Year
	if r := doReq(t, env.srv.Handler(), http.MethodGet, "/api/v1/emby/items?q=tt15239678", nil, nil); r.Code != http.StatusOK || len(decodeAPIResp(t, r).Data.([]any)) != 1 {
		t.Fatalf("expected 1 match for IMDbID query, got %d %s", r.Code, r.Body.String())
	}
	if r := doReq(t, env.srv.Handler(), http.MethodGet, "/api/v1/emby/items?q=2023", nil, nil); r.Code != http.StatusOK || len(decodeAPIResp(t, r).Data.([]any)) != 1 {
		t.Fatalf("expected 1 match for Year query, got %d %s", r.Code, r.Body.String())
	}
}

func TestOrganizerGlobalDryRunAndErrorStatusCodes(t *testing.T) {
	env := newTestEnv(t)

	// Enable global Organizer.DryRun: all 3 endpoints must force dry_run=true even if payload sets false.
	cfg := env.cfgMgr.Get()
	cfg.Organizer.DryRun = true
	if err := env.cfgMgr.Update(cfg); err != nil {
		t.Fatalf("enable global dry_run: %v", err)
	}

	for _, ep := range []string{"/api/v1/organizer/sync-qb", "/api/v1/organizer/sync-dirs", "/api/v1/organizer/ai-organize"} {
		r := doReq(t, env.srv.Handler(), http.MethodPost, ep, map[string]any{"dry_run": false}, nil)
		if r.Code != http.StatusOK {
			t.Fatalf("POST %s failed: %d %s", ep, r.Code, r.Body.String())
		}
		if !env.org.lastDryRun {
			t.Fatalf("POST %s did not enforce global Organizer.DryRun=true", ep)
		}
	}

	// SyncDirectories "not found" -> 404
	env.org.syncDirsErr = errors.New(`organizer: sync directory "missing" not found`)
	if r := doReq(t, env.srv.Handler(), http.MethodPost, "/api/v1/organizer/sync-dirs", map[string]any{"sync_dir_id": "missing"}, nil); r.Code != http.StatusNotFound {
		t.Fatalf("expected 404 for missing sync_dir, got %d", r.Code)
	}
	env.org.syncDirsErr = nil

	// RunAIOrganize "already running" / "already in progress" -> 409, empty target dir -> 400
	for _, msg := range []string{"organizer: already running", "organizer: AI organize run already in progress"} {
		env.org.aiOrgErr = errors.New(msg)
		if r := doReq(t, env.srv.Handler(), http.MethodPost, "/api/v1/organizer/ai-organize", nil, nil); r.Code != http.StatusConflict {
			t.Fatalf("expected 409 for %q, got %d", msg, r.Code)
		}
	}
	env.org.aiOrgErr = errors.New("organizer: targetDir and organizer.unknown_path are both empty")
	if r := doReq(t, env.srv.Handler(), http.MethodPost, "/api/v1/organizer/ai-organize", nil, nil); r.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for empty targetDir, got %d", r.Code)
	}
}

func TestPaginationEndpointsAndBackwardCompatibility(t *testing.T) {
	env := newTestEnv(t)
	h := env.srv.Handler()

	// Seed multiple records for pagination verification.
	env.dl.torrents = []model.QBTorrent{
		{Hash: "h1", Name: "T1", Category: "movies", State: "uploading"},
		{Hash: "h2", Name: "T2", Category: "movies", State: "uploading"},
		{Hash: "h3", Name: "T3", Category: "movies", State: "uploading"},
	}
	env.dl.tasks = []model.DownloadTask{
		{ID: 1, Hash: "h1", Name: "Task1", Organized: true},
		{ID: 2, Hash: "h2", Name: "Task2", Organized: false},
		{ID: 3, Hash: "h3", Name: "Task3", Organized: true},
	}
	_, _ = env.sub.Save(&model.Subscription{Title: "Alpha", MediaType: model.MediaTypeMovie, State: "active"})
	_, _ = env.sub.Save(&model.Subscription{Title: "Beta", MediaType: model.MediaTypeTV, State: "completed"})
	_, _ = env.sub.Save(&model.Subscription{Title: "Gamma", MediaType: model.MediaTypeMovie, State: "active"})
	env.emby.items = []model.EmbyItem{
		{ID: "e1", Name: "Movie 1", ItemType: "Movie"},
		{ID: "e2", Name: "Movie 2", ItemType: "Movie"},
		{ID: "e3", Name: "Show 3", ItemType: "Series"},
	}
	env.org.records = []model.OrganizeRecord{
		{ID: 1, Title: "Rec 1", Status: "success"},
		{ID: 2, Title: "Rec 2", Status: "failed"},
		{ID: 3, Title: "Rec 3", Status: "success"},
	}

	assertPaged := func(path string, wantTotal, wantLen, wantPage, wantTotalPages int) map[string]any {
		t.Helper()
		rec := doReq(t, h, http.MethodGet, path, nil, nil)
		if rec.Code != http.StatusOK {
			t.Fatalf("GET %s: status=%d body=%s", path, rec.Code, rec.Body.String())
		}
		data, ok := decodeAPIResp(t, rec).Data.(map[string]any)
		if !ok {
			t.Fatalf("GET %s: expected paged object, got %T (%s)", path, decodeAPIResp(t, rec).Data, rec.Body.String())
		}
		items := data["items"].([]any)
		if int(data["total"].(float64)) != wantTotal || len(items) != wantLen || int(data["page"].(float64)) != wantPage || int(data["total_pages"].(float64)) != wantTotalPages {
			t.Fatalf("GET %s: got total=%v len=%d page=%v total_pages=%v; want total=%d len=%d page=%d total_pages=%d",
				path, data["total"], len(items), data["page"], data["total_pages"], wantTotal, wantLen, wantPage, wantTotalPages)
		}
		return data
	}

	// Paged requests return standard envelope + clamp out-of-range page.
	assertPaged("/api/v1/brush/torrents?page=1&page_size=1", 2, 1, 1, 2)
	assertPaged("/api/v1/qb/torrents?page=2&page_size=2", 3, 1, 2, 2)
	assertPaged("/api/v1/qb/torrents?page=99&page_size=2", 3, 1, 2, 2) // clamped to last page
	assertPaged("/api/v1/qb/tasks?page=1&page_size=1&organized=organized", 2, 1, 1, 2)
	subData := assertPaged("/api/v1/subscriptions?page=1&page_size=1&state=active", 2, 1, 1, 2)
	stats := subData["stats"].(map[string]any)
	if int(stats["total"].(float64)) != 3 || int(stats["active"].(float64)) != 2 || int(stats["completed"].(float64)) != 1 {
		t.Fatalf("unexpected subscription stats: %+v", stats)
	}
	assertPaged("/api/v1/subscriptions?page=1&page_size=10&state=unfinished", 2, 2, 1, 1)
	recUnfinLegacy := doReq(t, h, http.MethodGet, "/api/v1/subscriptions?state=unfinished", nil, nil)
	if recUnfinLegacy.Code != http.StatusOK {
		t.Fatalf("legacy GET unfinished subscriptions failed: %d", recUnfinLegacy.Code)
	}
	if unfinItems, ok := decodeAPIResp(t, recUnfinLegacy).Data.([]any); !ok || len(unfinItems) != 2 {
		t.Fatalf("expected 2 unfinished subscriptions, got %s", recUnfinLegacy.Body.String())
	}
	assertPaged("/api/v1/subscriptions/history?page=1&page_size=1", 1, 1, 1, 1)
	assertPaged("/api/v1/emby/items?page=2&page_size=2", 3, 1, 2, 2)
	assertPaged("/api/v1/organizer/records?page=1&page_size=1&status=success", 2, 1, 1, 2)

	// Legacy requests without page/page_size still return raw arrays.
	for _, legacyPath := range []string{
		"/api/v1/brush/torrents",
		"/api/v1/qb/torrents",
		"/api/v1/qb/tasks",
		"/api/v1/subscriptions",
		"/api/v1/subscriptions/history",
		"/api/v1/emby/items",
		"/api/v1/organizer/records",
	} {
		rec := doReq(t, h, http.MethodGet, legacyPath, nil, nil)
		if rec.Code != http.StatusOK {
			t.Fatalf("legacy GET %s failed: %d", legacyPath, rec.Code)
		}
		if _, ok := decodeAPIResp(t, rec).Data.([]any); !ok {
			t.Fatalf("legacy GET %s should return array, got %s", legacyPath, rec.Body.String())
		}
	}
}

func TestHandleIndexPrecompressedGzipAndETag304(t *testing.T) {
	env := newTestEnv(t)
	h := env.srv.Handler()

	// 1. Plain request without Accept-Encoding returns raw HTML + ETag + Vary.
	recPlain := doReq(t, h, http.MethodGet, "/", nil, nil)
	if recPlain.Code != http.StatusOK {
		t.Fatalf("plain GET /: status=%d", recPlain.Code)
	}
	if recPlain.Header().Get("Content-Encoding") != "" {
		t.Fatalf("expected no Content-Encoding without Accept-Encoding, got %q", recPlain.Header().Get("Content-Encoding"))
	}
	etag := recPlain.Header().Get("ETag")
	if etag == "" {
		t.Fatal("expected non-empty ETag on GET /")
	}
	if !strings.Contains(recPlain.Header().Get("Vary"), "Accept-Encoding") {
		t.Fatalf("expected Vary: Accept-Encoding, got %q", recPlain.Header().Get("Vary"))
	}
	if !bytes.Equal(recPlain.Body.Bytes(), indexHTML) {
		t.Fatalf("plain GET / body mismatch: got %d want %d", recPlain.Body.Len(), len(indexHTML))
	}

	// 2. Request with Accept-Encoding: gzip serves pre-compressed gzip matching indexHTML.
	recGzip := doReq(t, h, http.MethodGet, "/", nil, map[string]string{"Accept-Encoding": "gzip, deflate"})
	if recGzip.Code != http.StatusOK {
		t.Fatalf("gzip GET /: status=%d", recGzip.Code)
	}
	if recGzip.Header().Get("Content-Encoding") != "gzip" {
		t.Fatalf("expected Content-Encoding: gzip, got %q", recGzip.Header().Get("Content-Encoding"))
	}
	if recGzip.Body.Len() >= len(indexHTML) {
		t.Fatalf("expected pre-compressed HTML smaller than raw (%d >= %d)", recGzip.Body.Len(), len(indexHTML))
	}
	gr, err := gzip.NewReader(bytes.NewReader(recGzip.Body.Bytes()))
	if err != nil {
		t.Fatalf("gzip reader: %v", err)
	}
	decompressed, err := io.ReadAll(gr)
	_ = gr.Close()
	if err != nil {
		t.Fatalf("gunzip body: %v", err)
	}
	if !bytes.Equal(decompressed, indexHTML) {
		t.Fatalf("decompressed HTML mismatch: got %d want %d", len(decompressed), len(indexHTML))
	}

	// 3. Explicit gzip;q=0 must NOT receive gzip.
	recNoGzip := doReq(t, h, http.MethodGet, "/", nil, map[string]string{"Accept-Encoding": "gzip;q=0"})
	if recNoGzip.Code != http.StatusOK || recNoGzip.Header().Get("Content-Encoding") != "" {
		t.Fatalf("gzip;q=0 should return uncompressed HTML: status=%d ce=%q", recNoGzip.Code, recNoGzip.Header().Get("Content-Encoding"))
	}

	// 4. Matching If-None-Match returns 304 Not Modified with empty body.
	rec304 := doReq(t, h, http.MethodGet, "/", nil, map[string]string{
		"Accept-Encoding": "gzip",
		"If-None-Match":   etag,
	})
	if rec304.Code != http.StatusNotModified {
		t.Fatalf("expected 304 Not Modified, got %d", rec304.Code)
	}
	if rec304.Body.Len() != 0 {
		t.Fatalf("expected empty body on 304, got %d bytes", rec304.Body.Len())
	}
}

func TestGzipMiddlewareCompressesLargeAndSkipsSmallResponses(t *testing.T) {
	env := newTestEnv(t)
	h := env.srv.Handler()

	// Small response (/healthz < 1024 bytes) should NOT be gzip-compressed.
	recSmall := doReq(t, h, http.MethodGet, "/healthz", nil, map[string]string{"Accept-Encoding": "gzip"})
	if recSmall.Code != http.StatusOK {
		t.Fatalf("GET /healthz: status=%d", recSmall.Code)
	}
	if recSmall.Header().Get("Content-Encoding") != "" {
		t.Fatalf("expected small response skipped by gzipMiddleware, got Content-Encoding=%q", recSmall.Header().Get("Content-Encoding"))
	}
	if !strings.Contains(recSmall.Header().Get("Content-Type"), "application/json") {
		t.Fatalf("expected JSON Content-Type preserved, got %q", recSmall.Header().Get("Content-Type"))
	}

	// Large JSON response (>= 1024 bytes) SHOULD be compressed when Accept-Encoding includes gzip.
	env.emby.items = make([]model.EmbyItem, 40)
	for i := range env.emby.items {
		env.emby.items[i] = model.EmbyItem{
			ID:          fmt.Sprintf("item-%03d", i),
			Name:        fmt.Sprintf("Very Long Sample Movie Title Number %03d", i),
			ItemType:    "Movie",
			Year:        "2025",
			Path:        fmt.Sprintf("/media/movies/Sample_Movie_%03d/Sample_Movie_%03d.2160p.WEB-DL.mkv", i, i),
			LibraryName: "Movies",
		}
	}
	recLarge := doReq(t, h, http.MethodGet, "/api/v1/emby/items", nil, map[string]string{"Accept-Encoding": "gzip"})
	if recLarge.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/emby/items: status=%d", recLarge.Code)
	}
	if recLarge.Header().Get("Content-Encoding") != "gzip" {
		t.Fatalf("expected large JSON response compressed with gzip, got %q", recLarge.Header().Get("Content-Encoding"))
	}
	if !strings.Contains(recLarge.Header().Get("Content-Type"), "application/json") {
		t.Fatalf("expected JSON Content-Type preserved on gzipped response, got %q", recLarge.Header().Get("Content-Type"))
	}
	if !strings.Contains(recLarge.Header().Get("Vary"), "Accept-Encoding") {
		t.Fatalf("expected Vary: Accept-Encoding on gzipped response, got %q", recLarge.Header().Get("Vary"))
	}
	gr, err := gzip.NewReader(bytes.NewReader(recLarge.Body.Bytes()))
	if err != nil {
		t.Fatalf("gzip reader for API response: %v", err)
	}
	rawJSON, err := io.ReadAll(gr)
	_ = gr.Close()
	if err != nil {
		t.Fatalf("gunzip API response: %v", err)
	}
	var envResp APIResponse
	if err := json.Unmarshal(rawJSON, &envResp); err != nil || envResp.Code != 0 {
		t.Fatalf("invalid gunzipped JSON response: err=%v body=%s", err, string(rawJSON))
	}
	items, ok := envResp.Data.([]any)
	if !ok || len(items) != 40 {
		t.Fatalf("expected 40 items after gunzip, got %T len=%d", envResp.Data, len(items))
	}
}

type mockRawAudit struct {
	mockEmbyAudit
	rawID        string
	rawJSON      []byte
	rawCalls     int
	unmarshalHit int
}

func (m *mockRawAudit) GetLatestReport() (*model.EmbyAuditReport, error) {
	m.unmarshalHit++
	return m.mockEmbyAudit.GetLatestReport()
}

func (m *mockRawAudit) GetLatestReportRaw() (string, []byte, error) {
	m.rawCalls++
	return m.rawID, m.rawJSON, nil
}

func TestEmbyAnalysisLatestRawJSONAndETag304(t *testing.T) {
	cfgMgr, err := config.NewManager(filepath.Join(t.TempDir(), "config.yaml"))
	if err != nil {
		t.Fatalf("new config manager: %v", err)
	}
	rawAudit := &mockRawAudit{
		rawID:   "audit-raw-42",
		rawJSON: []byte(`{"id":"audit-raw-42","summary":{"total_items":99,"headline":"zero-unmarshal"}}`),
	}
	srv := New(cfgMgr, Dependencies{EmbyAudit: rawAudit})
	h := srv.Handler()

	// 1. First request returns raw JSON payload directly + ETag without calling GetLatestReport().
	rec := doReq(t, h, http.MethodGet, "/api/v1/emby/analysis", nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/emby/analysis: status=%d body=%s", rec.Code, rec.Body.String())
	}
	if rawAudit.rawCalls != 1 || rawAudit.unmarshalHit != 0 {
		t.Fatalf("expected GetLatestReportRaw called once and GetLatestReport never called, got raw=%d unmarshal=%d", rawAudit.rawCalls, rawAudit.unmarshalHit)
	}
	etag := rec.Header().Get("ETag")
	if etag != `"audit-raw-42"` {
		t.Fatalf("expected ETag=\"audit-raw-42\", got %q", etag)
	}
	resp := decodeAPIResp(t, rec)
	dataMap, ok := resp.Data.(map[string]any)
	if !ok || dataMap["id"] != "audit-raw-42" {
		t.Fatalf("unexpected raw report response data: %+v", resp.Data)
	}

	// 2. Subsequent request with matching If-None-Match returns 304 Not Modified.
	rec304 := doReq(t, h, http.MethodGet, "/api/v1/emby/analysis", nil, map[string]string{"If-None-Match": etag})
	if rec304.Code != http.StatusNotModified {
		t.Fatalf("expected 304 Not Modified on matching ETag, got %d", rec304.Code)
	}
	if rec304.Body.Len() != 0 {
		t.Fatalf("expected empty body on 304, got %d bytes", rec304.Body.Len())
	}
}

type mockSyncSummaryDownload struct {
	mockDownload
	syncRes *download.SyncResult
}

func (m *mockSyncSummaryDownload) SyncTorrents(ctx context.Context) (any, error) {
	return m.syncRes, nil
}

func TestEmbyAndQBSyncSummaryOnly(t *testing.T) {
	env := newTestEnv(t)
	env.emby.items = []model.EmbyItem{
		{ID: "e1", Name: "Movie 1", ItemType: "Movie"},
		{ID: "e2", Name: "Movie 2", ItemType: "Movie"},
	}

	// Emby sync with summary_only=true omits items slice.
	recSum := doReq(t, env.srv.Handler(), http.MethodPost, "/api/v1/emby/sync?summary_only=true", nil, nil)
	if recSum.Code != http.StatusOK {
		t.Fatalf("emby sync summary_only failed: %d %s", recSum.Code, recSum.Body.String())
	}
	sumData := decodeAPIResp(t, recSum).Data.(map[string]any)
	if int(sumData["synced"].(float64)) != 2 {
		t.Fatalf("expected synced=2, got %+v", sumData)
	}
	if _, hasItems := sumData["items"]; hasItems {
		t.Fatalf("summary_only=true must omit items slice, got %+v", sumData)
	}

	// Emby sync without summary_only keeps items slice for backward compatibility.
	recFull := doReq(t, env.srv.Handler(), http.MethodPost, "/api/v1/emby/sync", nil, nil)
	if recFull.Code != http.StatusOK {
		t.Fatalf("emby sync full failed: %d", recFull.Code)
	}
	fullData := decodeAPIResp(t, recFull).Data.(map[string]any)
	if items, ok := fullData["items"].([]any); !ok || len(items) != 2 {
		t.Fatalf("default emby sync should return items slice, got %+v", fullData)
	}

	// qB sync with summary_only=true omits Torrents slice when service returns *download.SyncResult.
	dl := &mockSyncSummaryDownload{
		syncRes: &download.SyncResult{
			Total:                12,
			Downloading:          3,
			Seeding:              9,
			CompletedUnorganized: 2,
			Torrents:             []model.QBTorrent{{Hash: "h1", Name: "BigTorrent"}},
		},
	}
	srv := New(env.cfgMgr, Dependencies{Download: dl})
	recQBSum := doReq(t, srv.Handler(), http.MethodPost, "/api/v1/qb/sync?summary_only=true", nil, nil)
	if recQBSum.Code != http.StatusOK {
		t.Fatalf("qb sync summary_only failed: %d %s", recQBSum.Code, recQBSum.Body.String())
	}
	qbData := decodeAPIResp(t, recQBSum).Data.(map[string]any)
	if int(qbData["total"].(float64)) != 12 || int(qbData["completed_unorganized"].(float64)) != 2 {
		t.Fatalf("unexpected qb summary_only payload: %+v", qbData)
	}
	if _, hasTorrents := qbData["torrents"]; hasTorrents {
		t.Fatalf("qb sync summary_only=true must omit torrents slice, got %+v", qbData)
	}
}

type mockCategoryDownload struct {
	mockDownload
	listAllCalls atomic.Int32
	listCatCalls atomic.Int32
	lastCategory string
}

func (m *mockCategoryDownload) ListTorrents(ctx context.Context) ([]model.QBTorrent, error) {
	m.listAllCalls.Add(1)
	return m.mockDownload.ListTorrents(ctx)
}

func (m *mockCategoryDownload) ListTorrentsByCategory(ctx context.Context, category string) ([]model.QBTorrent, error) {
	m.listCatCalls.Add(1)
	m.mu.Lock()
	m.lastCategory = category
	torrents := append([]model.QBTorrent(nil), m.torrents...)
	m.mu.Unlock()
	if category == "" {
		return torrents, nil
	}
	var out []model.QBTorrent
	for _, t := range torrents {
		if t.Category == category {
			out = append(out, t)
		}
	}
	return out, nil
}

func TestQBTorrentsCategoryPushdownPagedCacheAndInvalidation(t *testing.T) {
	cfgMgr, err := config.NewManager(filepath.Join(t.TempDir(), "config.yaml"))
	if err != nil {
		t.Fatalf("new config manager: %v", err)
	}
	dl := &mockCategoryDownload{
		mockDownload: mockDownload{
			torrents: []model.QBTorrent{
				{Hash: "h1", Name: "Movie.1", Category: "movies", State: "uploading"},
				{Hash: "h2", Name: "Movie.2", Category: "movies", State: "uploading"},
				{Hash: "h3", Name: "Show.1", Category: "tv", State: "downloading"},
			},
		},
	}
	srv := New(cfgMgr, Dependencies{Download: dl})
	h := srv.Handler()

	// 1. Paged request with category pushes down category and populates 2s cache.
	rec1 := doReq(t, h, http.MethodGet, "/api/v1/qb/torrents?category=movies&page=1&page_size=1", nil, nil)
	if rec1.Code != http.StatusOK {
		t.Fatalf("page 1 failed: %d", rec1.Code)
	}
	if dl.listCatCalls.Load() != 1 || dl.listAllCalls.Load() != 0 || dl.lastCategory != "movies" {
		t.Fatalf("expected category pushdown once, got catCalls=%d allCalls=%d lastCat=%q",
			dl.listCatCalls.Load(), dl.listAllCalls.Load(), dl.lastCategory)
	}

	// 2. Rapid page 2 request for same category hits 2s cache (no extra qB call).
	rec2 := doReq(t, h, http.MethodGet, "/api/v1/qb/torrents?category=movies&page=2&page_size=1", nil, nil)
	if rec2.Code != http.StatusOK {
		t.Fatalf("page 2 failed: %d", rec2.Code)
	}
	if dl.listCatCalls.Load() != 1 {
		t.Fatalf("expected page 2 to hit 2s paged cache, got catCalls=%d", dl.listCatCalls.Load())
	}
	p2Data := decodeAPIResp(t, rec2).Data.(map[string]any)
	if int(p2Data["total"].(float64)) != 2 || int(p2Data["page"].(float64)) != 2 {
		t.Fatalf("unexpected page 2 data: %+v", p2Data)
	}

	// 3. Control mutation invalidates cache -> next paged request refetches live.
	recCtrl := doReq(t, h, http.MethodPost, "/api/v1/qb/torrents/h1/pause", nil, nil)
	if recCtrl.Code != http.StatusOK {
		t.Fatalf("qb control failed: %d", recCtrl.Code)
	}
	rec3 := doReq(t, h, http.MethodGet, "/api/v1/qb/torrents?category=movies&page=1&page_size=1", nil, nil)
	if rec3.Code != http.StatusOK {
		t.Fatalf("post-control page 1 failed: %d", rec3.Code)
	}
	if dl.listCatCalls.Load() != 2 {
		t.Fatalf("expected cache invalidated after control, got catCalls=%d", dl.listCatCalls.Load())
	}

	// 4. Non-paged request always fetches live (never served from cache).
	recLive := doReq(t, h, http.MethodGet, "/api/v1/qb/torrents?category=movies", nil, nil)
	if recLive.Code != http.StatusOK {
		t.Fatalf("non-paged request failed: %d", recLive.Code)
	}
	if dl.listCatCalls.Load() != 3 {
		t.Fatalf("expected non-paged request to fetch live, got catCalls=%d", dl.listCatCalls.Load())
	}
}

type mockFastDashboardDL struct {
	mockDownload
	statsCalls atomic.Int32
}

func (m *mockFastDashboardDL) GetDashboardStats() (DashboardDownloadStats, error) {
	m.statsCalls.Add(1)
	return DashboardDownloadStats{SyncedTasks: 15, OrganizedTasks: 10, PendingOrganize: 3}, nil
}

type mockFastDashboardBrush struct {
	*mockBrush
	statsCalls atomic.Int32
}

func (m *mockFastDashboardBrush) GetDashboardStats() (DashboardBrushStats, error) {
	m.statsCalls.Add(1)
	return DashboardBrushStats{
		TaskCount: 4, ActiveTasks: 2, ActiveTorrents: 7,
		UploadBytes: 1024, DownloadBytes: 512, DownloadCount: 9, RemoveCount: 2,
	}, nil
}

type mockFastDashboardSub struct {
	*mockSubscribe
	statsCalls atomic.Int32
}

func (m *mockFastDashboardSub) GetDashboardStats() (model.SubscriptionStats, error) {
	m.statsCalls.Add(1)
	return model.SubscriptionStats{Total: 20, Active: 8, Completed: 10, Paused: 2}, nil
}

type mockFastDashboardOrg struct {
	mockOrganizer
	statsCalls atomic.Int32
}

func (m *mockFastDashboardOrg) GetRecentDashboardStats(limit int) (DashboardOrganizeStats, error) {
	m.statsCalls.Add(1)
	return DashboardOrganizeStats{RecentTotal: 50, RecentSuccess: 45, RecentFailed: 2, RecentAIUsed: 12}, nil
}

func TestDashboardUsesFastAggregateServices(t *testing.T) {
	cfgMgr, err := config.NewManager(filepath.Join(t.TempDir(), "config.yaml"))
	if err != nil {
		t.Fatalf("new config manager: %v", err)
	}
	cfg := cfgMgr.Get()
	cfg.QBittorrent.Enabled = true
	cfg.Emby.Enabled = false
	if err := cfgMgr.Update(cfg); err != nil {
		t.Fatalf("update config: %v", err)
	}

	dl := &mockFastDashboardDL{}
	br := &mockFastDashboardBrush{mockBrush: newMockBrush()}
	sub := &mockFastDashboardSub{mockSubscribe: newMockSubscribe()}
	org := &mockFastDashboardOrg{}
	srv := New(cfgMgr, Dependencies{Download: dl, Brush: br, Subscribe: sub, Organizer: org})

	rec := doReq(t, srv.Handler(), http.MethodGet, "/api/v1/dashboard", nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/dashboard failed: %d %s", rec.Code, rec.Body.String())
	}
	if dl.statsCalls.Load() != 1 || br.statsCalls.Load() != 1 || sub.statsCalls.Load() != 1 || org.statsCalls.Load() != 1 {
		t.Fatalf("expected all 4 fast dashboard stats called once, got dl=%d br=%d sub=%d org=%d",
			dl.statsCalls.Load(), br.statsCalls.Load(), sub.statsCalls.Load(), org.statsCalls.Load())
	}
	data := decodeAPIResp(t, rec).Data.(map[string]any)
	qbMap := data["qb"].(map[string]any)
	if int(qbMap["synced_tasks"].(float64)) != 15 || int(qbMap["pending_organize"].(float64)) != 3 {
		t.Fatalf("unexpected qb dashboard stats: %+v", qbMap)
	}
	brMap := data["brush"].(map[string]any)
	if int(brMap["active_torrents"].(float64)) != 7 || int(brMap["upload_bytes"].(float64)) != 1024 {
		t.Fatalf("unexpected brush dashboard stats: %+v", brMap)
	}
	subMap := data["subscriptions"].(map[string]any)
	if int(subMap["total"].(float64)) != 20 || int(subMap["active"].(float64)) != 8 {
		t.Fatalf("unexpected subscriptions dashboard stats: %+v", subMap)
	}
	orgMap := data["organizer"].(map[string]any)
	if int(orgMap["recent_success"].(float64)) != 45 || int(orgMap["recent_ai_used"].(float64)) != 12 {
		t.Fatalf("unexpected organizer dashboard stats: %+v", orgMap)
	}
}

type mockETagRawAudit struct {
	mockEmbyAudit
	mu        sync.Mutex
	etag      string
	rawJSON   []byte
	etagCalls atomic.Int32
	rawCalls  atomic.Int32
}

func (m *mockETagRawAudit) GetLatestReportETag() (string, error) {
	m.etagCalls.Add(1)
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.etag, nil
}

func (m *mockETagRawAudit) GetLatestReportRaw() (string, []byte, error) {
	m.rawCalls.Add(1)
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.etag, m.rawJSON, nil
}

func TestEmbyAnalysisLatestZeroRead304AndDirectRawPassthrough(t *testing.T) {
	cfgMgr, err := config.NewManager(filepath.Join(t.TempDir(), "config.yaml"))
	if err != nil {
		t.Fatalf("new config manager: %v", err)
	}
	audit := &mockETagRawAudit{}
	srv := New(cfgMgr, Dependencies{EmbyAudit: audit})
	h := srv.Handler()

	// 1. Unconditional empty GET skips redundant GetLatestReportETag and returns 200 {"code":0,"message":"ok","data":null} with private, no-cache.
	recEmpty := doReq(t, h, http.MethodGet, "/api/v1/emby/analysis", nil, nil)
	if recEmpty.Code != http.StatusOK {
		t.Fatalf("empty analysis status=%d body=%s", recEmpty.Code, recEmpty.Body.String())
	}
	if audit.etagCalls.Load() != 0 || audit.rawCalls.Load() != 1 {
		t.Fatalf("expected etag=0 raw=1 on unconditional empty GET, got etag=%d raw=%d", audit.etagCalls.Load(), audit.rawCalls.Load())
	}
	if recEmpty.Header().Get("Cache-Control") != "private, no-cache" {
		t.Fatalf("expected Cache-Control=private, no-cache on empty analysis, got %q", recEmpty.Header().Get("Cache-Control"))
	}
	if strings.TrimSpace(recEmpty.Body.String()) != `{"code":0,"message":"ok","data":null}` {
		t.Fatalf("unexpected empty response body: %q", recEmpty.Body.String())
	}

	// 2. Seed report with distinctive raw formatting (spaces around colon) to prove direct passthrough without json.RawMessage re-encode.
	rawV1 := []byte(`{"id": "audit-1", "summary": { "total_items": 7 }}`)
	audit.mu.Lock()
	audit.etag = "audit-1-aaaa1111"
	audit.rawJSON = rawV1
	audit.mu.Unlock()

	rec1 := doReq(t, h, http.MethodGet, "/api/v1/emby/analysis", nil, nil)
	if rec1.Code != http.StatusOK {
		t.Fatalf("v1 analysis status=%d", rec1.Code)
	}
	if rec1.Header().Get("ETag") != `"audit-1-aaaa1111"` || rec1.Header().Get("Cache-Control") != "private, no-cache" {
		t.Fatalf("unexpected headers: ETag=%q Cache-Control=%q", rec1.Header().Get("ETag"), rec1.Header().Get("Cache-Control"))
	}
	if !bytes.Contains(rec1.Body.Bytes(), rawV1) {
		t.Fatalf("expected raw JSON written verbatim without re-compaction, got: %s", rec1.Body.String())
	}
	if audit.etagCalls.Load() != 0 || audit.rawCalls.Load() != 2 {
		t.Fatalf("expected etag=0 raw=2 after unconditional miss, got etag=%d raw=%d", audit.etagCalls.Load(), audit.rawCalls.Load())
	}

	// 3. Matching If-None-Match variants (exact quoted, weak W/"...", bare, comma-separated, *) ALL return 304 with ZERO additional GetLatestReportRaw reads!
	for _, inm := range []string{
		`"audit-1-aaaa1111"`,
		`W/"audit-1-aaaa1111"`,
		`audit-1-aaaa1111`,
		`"other-etag", W/"audit-1-aaaa1111", "third"`,
		`*`,
	} {
		rec304 := doReq(t, h, http.MethodGet, "/api/v1/emby/analysis", nil, map[string]string{"If-None-Match": inm})
		if rec304.Code != http.StatusNotModified {
			t.Fatalf("If-None-Match=%q expected 304, got %d", inm, rec304.Code)
		}
		if rec304.Header().Get("ETag") != `"audit-1-aaaa1111"` || rec304.Header().Get("Cache-Control") != "private, no-cache" {
			t.Fatalf("If-None-Match=%q missing 304 headers: ETag=%q Cache-Control=%q", inm, rec304.Header().Get("ETag"), rec304.Header().Get("Cache-Control"))
		}
		if rec304.Body.Len() != 0 {
			t.Fatalf("If-None-Match=%q expected empty 304 body, got %d bytes", inm, rec304.Body.Len())
		}
	}
	if audit.etagCalls.Load() != 5 || audit.rawCalls.Load() != 2 {
		t.Fatalf("zero-read 304 violated! expected etag=5 raw=2, got etag=%d raw=%d", audit.etagCalls.Load(), audit.rawCalls.Load())
	}

	// 4. Content ETag changes after mutation -> old If-None-Match misses and streams new raw JSON directly.
	rawV2 := []byte(`{"id": "audit-1", "summary": { "total_items": 8, "headline": "mutated" }}`)
	audit.mu.Lock()
	audit.etag = "audit-1-bbbb2222"
	audit.rawJSON = rawV2
	audit.mu.Unlock()

	rec2 := doReq(t, h, http.MethodGet, "/api/v1/emby/analysis", nil, map[string]string{"If-None-Match": `"audit-1-aaaa1111"`})
	if rec2.Code != http.StatusOK {
		t.Fatalf("post-mutation expected 200, got %d", rec2.Code)
	}
	if rec2.Header().Get("ETag") != `"audit-1-bbbb2222"` || rec2.Header().Get("Cache-Control") != "private, no-cache" {
		t.Fatalf("expected updated ETag and private, no-cache, got ETag=%q Cache-Control=%q", rec2.Header().Get("ETag"), rec2.Header().Get("Cache-Control"))
	}
	if !bytes.Contains(rec2.Body.Bytes(), rawV2) {
		t.Fatalf("expected updated raw JSON verbatim, got %s", rec2.Body.String())
	}
	if audit.rawCalls.Load() != 3 {
		t.Fatalf("expected rawCalls=3 after content ETag change, got %d", audit.rawCalls.Load())
	}
}

type mockDashboardTransferDL struct {
	mockFastDashboardDL
	transferCalls atomic.Int32
	transferDelay time.Duration
	transferGate  chan struct{}
	transferEnter chan struct{}
	transferSpeed atomic.Int64
}

func (m *mockDashboardTransferDL) GetTransferSummary(ctx context.Context) (any, error) {
	m.transferCalls.Add(1)
	if m.transferEnter != nil {
		select {
		case m.transferEnter <- struct{}{}:
		default:
		}
	}
	if m.transferGate != nil {
		select {
		case <-m.transferGate:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if m.transferDelay > 0 {
		select {
		case <-time.After(m.transferDelay):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return map[string]any{
		"connected": true,
		"version":   "v4.6.5",
		"transfer_info": map[string]any{
			"dl_info_speed": m.transferSpeed.Load(),
			"up_info_speed": 2048,
		},
	}, nil
}

type mockConcurrentEmby struct {
	mockEmby
	libsDelay    time.Duration
	countsErr    error
	libsCanceled atomic.Bool
	libsCalls    atomic.Int32
}

func (m *mockConcurrentEmby) GetCounts(ctx context.Context) (*model.EmbyCounts, error) {
	m.countsCalls.Add(1)
	if m.countsDelay > 0 {
		select {
		case <-time.After(m.countsDelay):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if m.countsErr != nil {
		return nil, m.countsErr
	}
	if m.counts != nil {
		return m.counts, nil
	}
	return &model.EmbyCounts{MovieCount: 120, SeriesCount: 35, EpisodeCount: 840}, nil
}

func (m *mockConcurrentEmby) GetLibraries(ctx context.Context) ([]model.EmbyLibrary, error) {
	m.libsCalls.Add(1)
	if m.libsDelay > 0 {
		select {
		case <-time.After(m.libsDelay):
		case <-ctx.Done():
			m.libsCanceled.Store(true)
			return nil, ctx.Err()
		}
	}
	return m.libraries, nil
}

func TestDashboardTransferSummaryConcurrentEmbyAndSingleflightCache(t *testing.T) {
	cfgMgr, err := config.NewManager(filepath.Join(t.TempDir(), "config.yaml"))
	if err != nil {
		t.Fatalf("new config manager: %v", err)
	}
	cfg := cfgMgr.Get()
	cfg.QBittorrent.Enabled = true
	cfg.Emby.Enabled = true
	if err := cfgMgr.Update(cfg); err != nil {
		t.Fatalf("update config: %v", err)
	}

	dl := &mockDashboardTransferDL{}
	dl.transferSpeed.Store(4096)
	em := &mockConcurrentEmby{
		mockEmby: mockEmby{
			countsDelay: 100 * time.Millisecond,
			libraries:   []model.EmbyLibrary{{ID: "l1", Name: "Movies"}},
		},
		libsDelay: 100 * time.Millisecond,
	}

	srv := New(cfgMgr, Dependencies{
		Download:          dl,
		Emby:              em,
		DashboardCacheTTL: 3 * time.Second,
	})
	h := srv.Handler()

	// 1. Concurrent requests coalesce via singleflight AND Emby GetCounts+GetLibraries run concurrently (~100ms, not 200ms).
	start := time.Now()
	const callers = 6
	var wg sync.WaitGroup
	errs := make(chan error, callers)
	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rec := doReq(t, h, http.MethodGet, "/api/v1/dashboard", nil, nil)
			if rec.Code != http.StatusOK {
				errs <- fmt.Errorf("status=%d", rec.Code)
				return
			}
			var env APIResponse
			if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil || env.Code != 0 {
				errs <- fmt.Errorf("bad body=%s err=%v", rec.Body.String(), err)
				return
			}
			data := env.Data.(map[string]any)
			qbMap := data["qb"].(map[string]any)
			stMap := qbMap["status"].(map[string]any)
			tiMap := stMap["transfer_info"].(map[string]any)
			if int(tiMap["dl_info_speed"].(float64)) != 4096 {
				errs <- fmt.Errorf("unexpected dl_info_speed: %v", tiMap["dl_info_speed"])
				return
			}
			emMap := data["emby"].(map[string]any)
			if emMap["connected"] != true || int(emMap["library_count"].(float64)) != 1 {
				errs <- fmt.Errorf("unexpected emby: %+v", emMap)
				return
			}
		}()
	}
	wg.Wait()
	close(errs)
	for e := range errs {
		t.Fatal(e)
	}
	elapsed := time.Since(start)
	if elapsed >= 185*time.Millisecond {
		t.Fatalf("expected concurrent Emby GetCounts+GetLibraries (~100ms), took %v", elapsed)
	}
	if dl.statusCalls.Load() != 0 || dl.transferCalls.Load() != 1 {
		t.Fatalf("expected GetTransferSummary called once and GetStatus 0 times, got transfer=%d status=%d",
			dl.transferCalls.Load(), dl.statusCalls.Load())
	}
	if em.countsCalls.Load() != 1 || em.libsCalls.Load() != 1 {
		t.Fatalf("expected singleflight to coalesce Emby probes to 1 call each, got counts=%d libs=%d",
			em.countsCalls.Load(), em.libsCalls.Load())
	}

	// 2. Subsequent request within TTL hits pre-marshaled cache (zero extra calls).
	recCached := doReq(t, h, http.MethodGet, "/api/v1/dashboard", nil, nil)
	if recCached.Code != http.StatusOK {
		t.Fatalf("cached dashboard failed: %d", recCached.Code)
	}
	if dl.transferCalls.Load() != 1 || em.countsCalls.Load() != 1 {
		t.Fatalf("expected cache hit with zero probe calls, got transfer=%d counts=%d",
			dl.transferCalls.Load(), em.countsCalls.Load())
	}

	// 3. Mutation invalidates dashboard cache -> next request refreshes live.
	dl.transferSpeed.Store(8192)
	em.countsDelay = 0
	em.libsDelay = 0
	recMut := doReq(t, h, http.MethodPost, "/api/v1/qb/sync", nil, nil)
	if recMut.Code != http.StatusOK {
		t.Fatalf("POST /api/v1/qb/sync failed: %d", recMut.Code)
	}
	recFresh := doReq(t, h, http.MethodGet, "/api/v1/dashboard", nil, nil)
	if recFresh.Code != http.StatusOK {
		t.Fatalf("post-mutation dashboard failed: %d", recFresh.Code)
	}
	if dl.transferCalls.Load() != 2 {
		t.Fatalf("expected mutation to invalidate cache and re-probe, got transferCalls=%d", dl.transferCalls.Load())
	}
	freshTI := decodeAPIResp(t, recFresh).Data.(map[string]any)["qb"].(map[string]any)["status"].(map[string]any)["transfer_info"].(map[string]any)
	if int(freshTI["dl_info_speed"].(float64)) != 8192 {
		t.Fatalf("expected refreshed dl_info_speed=8192, got %v", freshTI["dl_info_speed"])
	}

	// 4. Mid-flight invalidation prevents stale flight from poisoning cache.
	dl.transferGate = make(chan struct{})
	dl.transferEnter = make(chan struct{}, 1)
	dl.transferSpeed.Store(1111)
	srv.invalidateDashboardCache()

	doneStale := make(chan struct{})
	go func() {
		defer close(doneStale)
		_ = doReq(t, h, http.MethodGet, "/api/v1/dashboard", nil, nil)
	}()
	<-dl.transferEnter
	// Invalidate while flight is still running and update speed to 9999.
	dl.transferSpeed.Store(9999)
	srv.invalidateDashboardCache()
	close(dl.transferGate)
	<-doneStale
	dl.transferGate = nil
	dl.transferEnter = nil

	recAfterMid := doReq(t, h, http.MethodGet, "/api/v1/dashboard", nil, nil)
	afterTI := decodeAPIResp(t, recAfterMid).Data.(map[string]any)["qb"].(map[string]any)["status"].(map[string]any)["transfer_info"].(map[string]any)
	if int(afterTI["dl_info_speed"].(float64)) != 9999 {
		t.Fatalf("mid-flight invalidation should not cache stale 1111 payload, got %v", afterTI["dl_info_speed"])
	}

	// 5. When Emby GetCounts fails, sibling GetLibraries context is canceled promptly and library_count is omitted.
	em.countsErr = errors.New("emby unreachable")
	em.libsDelay = 2 * time.Second
	em.libsCanceled.Store(false)
	srv.invalidateDashboardCache()

	failStart := time.Now()
	recFail := doReq(t, h, http.MethodGet, "/api/v1/dashboard", nil, nil)
	if time.Since(failStart) >= 500*time.Millisecond {
		t.Fatalf("expected GetCounts error to cancel sibling GetLibraries promptly, took %v", time.Since(failStart))
	}
	if !em.libsCanceled.Load() {
		t.Fatalf("expected GetLibraries context to be canceled when GetCounts failed")
	}
	emFail := decodeAPIResp(t, recFail).Data.(map[string]any)["emby"].(map[string]any)
	if emFail["connected"] != false {
		t.Fatalf("expected emby.connected=false, got %+v", emFail)
	}
	if _, hasLibCnt := emFail["library_count"]; hasLibCnt {
		t.Fatalf("expected library_count omitted when Emby disconnected, got %+v", emFail)
	}
}

type mockSingleflightCategoryDL struct {
	mockCategoryDownload
	delay time.Duration
}

func (m *mockSingleflightCategoryDL) ListTorrentsByCategory(ctx context.Context, category string) ([]model.QBTorrent, error) {
	if m.delay > 0 {
		select {
		case <-time.After(m.delay):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return m.mockCategoryDownload.ListTorrentsByCategory(ctx, category)
}

func TestQBTorrentsUnfilteredCacheSatisfiesCategorySingleflightAndClamping(t *testing.T) {
	cfgMgr, err := config.NewManager(filepath.Join(t.TempDir(), "config.yaml"))
	if err != nil {
		t.Fatalf("new config manager: %v", err)
	}
	dl := &mockSingleflightCategoryDL{
		mockCategoryDownload: mockCategoryDownload{
			mockDownload: mockDownload{
				torrents: []model.QBTorrent{
					{Hash: "h1", Name: "Movie.Alpha", Category: "movies", State: "uploading"},
					{Hash: "h2", Name: "Movie.Beta", Category: "movies", State: "downloading"},
					{Hash: "h3", Name: "Movie.Gamma", Category: "movies", State: "uploading"},
					{Hash: "h4", Name: "Show.Delta", Category: "tv", State: "uploading"},
					{Hash: "h5", Name: "Show.Epsilon", Category: "tv", State: "downloading"},
				},
			},
		},
		delay: 60 * time.Millisecond,
	}
	srv := New(cfgMgr, Dependencies{Download: dl})
	h := srv.Handler()

	// 1. Concurrent unfiltered paged requests coalesce into a SINGLE qB call.
	var wg sync.WaitGroup
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rec := doReq(t, h, http.MethodGet, "/api/v1/qb/torrents?page=1&page_size=2", nil, nil)
			if rec.Code != http.StatusOK {
				t.Errorf("concurrent unfiltered status=%d", rec.Code)
			}
		}()
	}
	wg.Wait()
	if dl.listCatCalls.Load() != 1 {
		t.Fatalf("expected 5 concurrent unfiltered requests to coalesce to 1 qB call, got %d", dl.listCatCalls.Load())
	}

	// 2. Category-filtered paged requests within 2s TTL are satisfied by cached unfiltered snapshot (ZERO extra qB calls!).
	recMovies := doReq(t, h, http.MethodGet, "/api/v1/qb/torrents?category=movies&state=uploading&page=1&page_size=1", nil, nil)
	if recMovies.Code != http.StatusOK {
		t.Fatalf("filtered movies status=%d", recMovies.Code)
	}
	if dl.listCatCalls.Load() != 1 {
		t.Fatalf("expected unfiltered cache to satisfy category=movies without extra qB call, got %d", dl.listCatCalls.Load())
	}
	mData := decodeAPIResp(t, recMovies).Data.(map[string]any)
	if int(mData["total"].(float64)) != 2 || int(mData["total_pages"].(float64)) != 2 || len(mData["items"].([]any)) != 1 {
		t.Fatalf("unexpected filtered movies page 1: %+v", mData)
	}

	// 3. Out-of-range page clamping on filtered results returns exact last page (Movie.Gamma) in O(pageSize) space.
	recClamped := doReq(t, h, http.MethodGet, "/api/v1/qb/torrents?category=movies&state=uploading&page=99&page_size=1", nil, nil)
	if recClamped.Code != http.StatusOK {
		t.Fatalf("clamped filtered status=%d", recClamped.Code)
	}
	cData := decodeAPIResp(t, recClamped).Data.(map[string]any)
	if int(cData["page"].(float64)) != 2 || int(cData["total"].(float64)) != 2 {
		t.Fatalf("expected clamped page=2 total=2, got %+v", cData)
	}
	cItems := cData["items"].([]any)
	if len(cItems) != 1 || cItems[0].(map[string]any)["hash"] != "h3" {
		t.Fatalf("expected clamped last page item h3, got %+v", cItems)
	}
	if dl.listCatCalls.Load() != 1 {
		t.Fatalf("expected still 1 qB call, got %d", dl.listCatCalls.Load())
	}

	// 4. Another category ("tv") also served from the same unfiltered cache.
	recTV := doReq(t, h, http.MethodGet, "/api/v1/qb/torrents?category=tv&q=epsilon&page=1&page_size=5", nil, nil)
	tvData := decodeAPIResp(t, recTV).Data.(map[string]any)
	if int(tvData["total"].(float64)) != 1 || tvData["items"].([]any)[0].(map[string]any)["hash"] != "h5" {
		t.Fatalf("unexpected tv filtered data: %+v", tvData)
	}
	if dl.listCatCalls.Load() != 1 {
		t.Fatalf("expected tv filter satisfied by unfiltered cache (still 1 call), got %d", dl.listCatCalls.Load())
	}
}

func TestGzipMiddlewareContentLengthBestSpeedAndPooledReuse(t *testing.T) {
	env := newTestEnv(t)
	h := env.srv.Handler()

	// 1. Small response (< 1KB) skips compression and sets exact Content-Length.
	recSmall := doReq(t, h, http.MethodGet, "/healthz", nil, map[string]string{"Accept-Encoding": "gzip"})
	if recSmall.Code != http.StatusOK {
		t.Fatalf("small status=%d", recSmall.Code)
	}
	if recSmall.Header().Get("Content-Encoding") != "" {
		t.Fatalf("expected no Content-Encoding on small response, got %q", recSmall.Header().Get("Content-Encoding"))
	}
	wantCL := fmt.Sprintf("%d", recSmall.Body.Len())
	if recSmall.Header().Get("Content-Length") != wantCL {
		t.Fatalf("expected Content-Length=%q on uncompressed <1KB response, got %q", wantCL, recSmall.Header().Get("Content-Length"))
	}

	// 2. Concurrent large + small requests exercise pooled gzipResponseWriter and BestSpeed gzip.Writer reuse cleanly under -race.
	env.emby.items = make([]model.EmbyItem, 45)
	for i := range env.emby.items {
		env.emby.items[i] = model.EmbyItem{
			ID:       fmt.Sprintf("gz-%03d", i),
			Name:     fmt.Sprintf("Concurrent Gzip Pooled Item %03d", i),
			ItemType: "Movie",
			Path:     fmt.Sprintf("/media/movies/item_%03d/movie.mkv", i),
		}
	}
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			if idx%2 == 0 {
				rec := doReq(t, h, http.MethodGet, "/api/v1/emby/items", nil, map[string]string{"Accept-Encoding": "gzip"})
				if rec.Code != http.StatusOK || rec.Header().Get("Content-Encoding") != "gzip" {
					t.Errorf("large req %d failed: status=%d ce=%q", idx, rec.Code, rec.Header().Get("Content-Encoding"))
					return
				}
				if !strings.Contains(rec.Header().Get("Vary"), "Accept-Encoding") {
					t.Errorf("large req %d missing Vary: Accept-Encoding", idx)
					return
				}
				gr, err := gzip.NewReader(bytes.NewReader(rec.Body.Bytes()))
				if err != nil {
					t.Errorf("large req %d gzip reader: %v", idx, err)
					return
				}
				raw, err := io.ReadAll(gr)
				_ = gr.Close()
				if err != nil || !bytes.Contains(raw, []byte("Concurrent Gzip Pooled Item 044")) {
					t.Errorf("large req %d gunzip failed: err=%v len=%d", idx, err, len(raw))
				}
			} else {
				rec := doReq(t, h, http.MethodGet, "/healthz", nil, map[string]string{"Accept-Encoding": "gzip"})
				if rec.Code != http.StatusOK || rec.Header().Get("Content-Encoding") != "" {
					t.Errorf("small req %d failed: status=%d ce=%q", idx, rec.Code, rec.Header().Get("Content-Encoding"))
					return
				}
				if rec.Header().Get("Content-Length") != fmt.Sprintf("%d", rec.Body.Len()) {
					t.Errorf("small req %d bad Content-Length=%q want=%d", idx, rec.Header().Get("Content-Length"), rec.Body.Len())
				}
			}
		}(i)
	}
	wg.Wait()

	// 3. Direct Flush() and Unwrap() on gzipResponseWriter work cleanly without setting stale Content-Length.
	mw := env.srv.gzipMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if rc := http.NewResponseController(w); rc == nil {
			t.Errorf("expected ResponseController via Unwrap")
		}
		w.Header().Set("Content-Type", "text/plain")
		_, _ = w.Write([]byte("chunk1"))
		w.(http.Flusher).Flush()
		_, _ = w.Write([]byte("chunk2"))
	}))
	recFlush := httptest.NewRecorder()
	reqFlush := httptest.NewRequest(http.MethodGet, "/stream", nil)
	reqFlush.Header.Set("Accept-Encoding", "gzip")
	mw.ServeHTTP(recFlush, reqFlush)
	if recFlush.Code != http.StatusOK || recFlush.Body.String() != "chunk1chunk2" || !recFlush.Flushed {
		t.Fatalf("unexpected flush result: status=%d body=%q flushed=%v", recFlush.Code, recFlush.Body.String(), recFlush.Flushed)
	}
}

func TestGzipMiddlewareAndRecoverPanicSafety(t *testing.T) {
	env := newTestEnv(t)

	// 1. Panic after writing <1KB (buffered, not yet committed) returns clean HTTP 500 JSON without Content-Encoding or leaked partial bytes.
	hSmallPanic := env.srv.recoverMiddleware(env.srv.gzipMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		w.Header().Set("Content-Length", "9")
		w.Header().Set("ETag", `"stale-etag"`)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("partial!!"))
		panic("boom-small-buffered")
	})))
	recSmall := httptest.NewRecorder()
	reqSmall := httptest.NewRequest(http.MethodGet, "/panic-small", nil)
	reqSmall.Header.Set("Accept-Encoding", "gzip")
	hSmallPanic.ServeHTTP(recSmall, reqSmall)

	if recSmall.Code != http.StatusInternalServerError {
		t.Fatalf("expected HTTP 500 on panic during <1KB buffer, got %d body=%q", recSmall.Code, recSmall.Body.String())
	}
	if recSmall.Header().Get("Content-Encoding") != "" {
		t.Fatalf("expected no Content-Encoding on 500 JSON, got %q", recSmall.Header().Get("Content-Encoding"))
	}
	if recSmall.Header().Get("ETag") != "" {
		t.Fatalf("expected stale ETag cleared on 500 JSON, got %q", recSmall.Header().Get("ETag"))
	}
	if strings.Contains(recSmall.Body.String(), "partial!!") {
		t.Fatalf("buffered partial body leaked into 500 response: %q", recSmall.Body.String())
	}
	var envResp APIResponse
	if err := json.Unmarshal(recSmall.Body.Bytes(), &envResp); err != nil {
		t.Fatalf("expected valid 500 JSON response, err=%v body=%q", err, recSmall.Body.String())
	}
	if envResp.Code != http.StatusInternalServerError || envResp.Message != "internal server error" {
		t.Fatalf("unexpected 500 envelope: %+v", envResp)
	}

	// 2. Panic after streaming >=1KB (gzip headers already committed) must NOT append garbage JSON or emit valid gzip trailer.
	hLargePanic := env.srv.recoverMiddleware(env.srv.gzipMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(bytes.Repeat([]byte("A"), gzipMinLength+256))
		panic("boom-after-stream")
	})))
	recLarge := httptest.NewRecorder()
	reqLarge := httptest.NewRequest(http.MethodGet, "/panic-large", nil)
	reqLarge.Header.Set("Accept-Encoding", "gzip")
	hLargePanic.ServeHTTP(recLarge, reqLarge)

	if recLarge.Code != http.StatusOK {
		t.Fatalf("expected committed HTTP 200 status preserved, got %d", recLarge.Code)
	}
	if recLarge.Header().Get("Content-Encoding") != "gzip" {
		t.Fatalf("expected Content-Encoding=gzip on already-committed stream, got %q", recLarge.Header().Get("Content-Encoding"))
	}
	if bytes.Contains(recLarge.Body.Bytes(), []byte("internal server error")) {
		t.Fatalf("recoverMiddleware corrupted already-committed gzip stream by appending 500 JSON")
	}
	// Verify gzip trailer was NOT closed (decompression must fail with EOF/UnexpectedEOF rather than succeeding cleanly).
	if gr, err := gzip.NewReader(bytes.NewReader(recLarge.Body.Bytes())); err == nil {
		_, readErr := io.ReadAll(gr)
		_ = gr.Close()
		if readErr == nil {
			t.Fatalf("expected aborted gzip stream to lack closing trailer (incomplete stream), but gunzip succeeded cleanly")
		}
	}

	// 3. Pooled gzip writers/response writers remain healthy after panic aborts.
	hOK := env.srv.recoverMiddleware(env.srv.gzipMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		_, _ = w.Write(bytes.Repeat([]byte("OK-DATA-"), 256))
	})))
	recOK := httptest.NewRecorder()
	reqOK := httptest.NewRequest(http.MethodGet, "/healthy", nil)
	reqOK.Header.Set("Accept-Encoding", "gzip")
	hOK.ServeHTTP(recOK, reqOK)
	if recOK.Code != http.StatusOK || recOK.Header().Get("Content-Encoding") != "gzip" {
		t.Fatalf("post-panic healthy request failed: code=%d ce=%q", recOK.Code, recOK.Header().Get("Content-Encoding"))
	}
	gr, err := gzip.NewReader(bytes.NewReader(recOK.Body.Bytes()))
	if err != nil {
		t.Fatalf("post-panic gunzip reader failed: %v", err)
	}
	plain, err := io.ReadAll(gr)
	_ = gr.Close()
	if err != nil || !bytes.Equal(plain, bytes.Repeat([]byte("OK-DATA-"), 256)) {
		t.Fatalf("post-panic gunzip mismatch: err=%v len=%d", err, len(plain))
	}

	// 4. Non-gzip handler panic after committing body does not append 500 JSON.
	hPlainCommitted := env.srv.recoverMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("already-sent"))
		panic("boom-plain")
	}))
	recPlain := httptest.NewRecorder()
	hPlainCommitted.ServeHTTP(recPlain, httptest.NewRequest(http.MethodGet, "/panic-plain", nil))
	if recPlain.Code != http.StatusOK || recPlain.Body.String() != "already-sent" {
		t.Fatalf("non-gzip committed panic corrupted body: code=%d body=%q", recPlain.Code, recPlain.Body.String())
	}
}

type mockSQLPagedBrush struct {
	mockBrush
	lastOffset int
	total      int
	items      []model.BrushTorrent
}

func (m *mockSQLPagedBrush) ListTorrentsDetailedPaged(ctx context.Context, taskID int64, status string, limit, offset int) ([]model.BrushTorrent, int, error) {
	m.lastOffset = offset
	if offset < 0 {
		return nil, 0, fmt.Errorf("negative offset %d", offset)
	}
	if m.total == 0 {
		return []model.BrushTorrent{}, 0, nil
	}
	if offset >= len(m.items) {
		return []model.BrushTorrent{}, m.total, nil
	}
	end := offset + limit
	if end > len(m.items) {
		end = len(m.items)
	}
	return m.items[offset:end], m.total, nil
}

type mockSQLPagedDownload struct {
	mockDownload
	lastOffset int
	total      int
	items      []model.DownloadTask
}

func (m *mockSQLPagedDownload) ListSyncedTasksPaged(limit, offset int, keyword, organizedFilter string) ([]model.DownloadTask, int, error) {
	m.lastOffset = offset
	if offset < 0 {
		return nil, 0, fmt.Errorf("negative offset %d", offset)
	}
	if m.total == 0 {
		return []model.DownloadTask{}, 0, nil
	}
	if offset >= len(m.items) {
		return []model.DownloadTask{}, m.total, nil
	}
	end := offset + limit
	if end > len(m.items) {
		end = len(m.items)
	}
	return m.items[offset:end], m.total, nil
}

type mockSQLPagedSubscribe struct {
	mockSubscribe
	lastSubOffset  int
	lastHistOffset int
	subTotal       int
	histTotal      int
}

func (m *mockSQLPagedSubscribe) ListPaged(state, searchStatus, keyword string, limit, offset int) ([]model.Subscription, int, model.SubscriptionStats, error) {
	m.lastSubOffset = offset
	if offset < 0 {
		return nil, 0, model.SubscriptionStats{}, fmt.Errorf("negative offset %d", offset)
	}
	return []model.Subscription{}, m.subTotal, model.SubscriptionStats{}, nil
}

func (m *mockSQLPagedSubscribe) ListHistoryPaged(status, mediaType string, limit, offset int) ([]model.SubscriptionDownload, int, model.SubscriptionHistoryStats, error) {
	m.lastHistOffset = offset
	if offset < 0 {
		return nil, 0, model.SubscriptionHistoryStats{}, fmt.Errorf("negative offset %d", offset)
	}
	return []model.SubscriptionDownload{}, m.histTotal, model.SubscriptionHistoryStats{}, nil
}

type mockSQLPagedEmby struct {
	mockEmby
	lastOffset int
	total      int
}

func (m *mockSQLPagedEmby) ListItemsPaged(itemType, keyword string, limit, offset int) ([]model.EmbyItem, int, error) {
	m.lastOffset = offset
	if offset < 0 {
		return nil, 0, fmt.Errorf("negative offset %d", offset)
	}
	return []model.EmbyItem{}, m.total, nil
}

type mockSQLPagedOrganizer struct {
	mockOrganizer
	lastOffset int
	total      int
}

func (m *mockSQLPagedOrganizer) ListRecordsPaged(status, keyword string, limit, offset int) ([]model.OrganizeRecord, int, error) {
	m.lastOffset = offset
	if offset < 0 {
		return nil, 0, fmt.Errorf("negative offset %d", offset)
	}
	return []model.OrganizeRecord{}, m.total, nil
}

func TestPaginationOverflowCapAndEmptyTotalNormalization(t *testing.T) {
	cfgMgr, err := config.NewManager(filepath.Join(t.TempDir(), "config.yaml"))
	if err != nil {
		t.Fatalf("new config manager: %v", err)
	}
	br := &mockSQLPagedBrush{}
	dl := &mockSQLPagedDownload{}
	sub := &mockSQLPagedSubscribe{}
	em := &mockSQLPagedEmby{}
	org := &mockSQLPagedOrganizer{}

	srv := New(cfgMgr, Dependencies{
		Brush:     br,
		Download:  dl,
		Subscribe: sub,
		Emby:      em,
		Organizer: org,
	})
	h := srv.Handler()

	// 1. All 6 SQL-paged endpoints normalize page=1 when total==0, even with ?page=5 or huge overflow ?page=999999999999999999.
	endpoints := []string{
		"/api/v1/brush/torrents",
		"/api/v1/qb/tasks",
		"/api/v1/subscriptions",
		"/api/v1/subscriptions/history",
		"/api/v1/emby/items",
		"/api/v1/organizer/records",
	}
	for _, ep := range endpoints {
		for _, rawPage := range []string{"5", "999999999999999999", "99999999999999999999999"} {
			rec := doReq(t, h, http.MethodGet, ep+"?page="+rawPage+"&page_size=20", nil, nil)
			if rec.Code != http.StatusOK {
				t.Fatalf("%s?page=%s status=%d body=%s", ep, rawPage, rec.Code, rec.Body.String())
			}
			data := decodeAPIResp(t, rec).Data.(map[string]any)
			if int(data["page"].(float64)) != 1 {
				t.Fatalf("%s?page=%s with total=0 expected normalized page=1, got %v", ep, rawPage, data["page"])
			}
			if int(data["total"].(float64)) != 0 || int(data["total_pages"].(float64)) != 0 {
				t.Fatalf("%s?page=%s expected total=0 total_pages=0, got %+v", ep, rawPage, data)
			}
		}
	}

	// Verify offsets passed to SQL paged services were capped and non-negative.
	maxExpectedOffset := (maxPaginationPage - 1) * 20
	for name, off := range map[string]int{
		"brush": br.lastOffset, "qb_tasks": dl.lastOffset,
		"sub": sub.lastSubOffset, "sub_hist": sub.lastHistOffset,
		"emby": em.lastOffset, "organizer": org.lastOffset,
	} {
		if off < 0 || off > maxExpectedOffset {
			t.Fatalf("%s offset out of safe bounds [0, %d]: got %d", name, maxExpectedOffset, off)
		}
	}

	// 2. Non-empty dataset with huge overflow page clamps cleanly to last page without signed int overflow.
	br.items = []model.BrushTorrent{{Hash: "h1"}, {Hash: "h2"}, {Hash: "h3"}}
	br.total = 3
	recOverflow := doReq(t, h, http.MethodGet, "/api/v1/brush/torrents?page=999999999999999999&page_size=2", nil, nil)
	if recOverflow.Code != http.StatusOK {
		t.Fatalf("overflow non-empty status=%d body=%s", recOverflow.Code, recOverflow.Body.String())
	}
	ovData := decodeAPIResp(t, recOverflow).Data.(map[string]any)
	if int(ovData["page"].(float64)) != 2 || int(ovData["total"].(float64)) != 3 || len(ovData["items"].([]any)) != 1 {
		t.Fatalf("expected clamped last page 2 with 1 item, got %+v", ovData)
	}
}

func TestDoubanSyncInvalidatesQBTorrentsCache(t *testing.T) {
	cfgMgr, err := config.NewManager(filepath.Join(t.TempDir(), "config.yaml"))
	if err != nil {
		t.Fatalf("new config manager: %v", err)
	}
	dl := &mockCategoryDownload{
		mockDownload: mockDownload{
			torrents: []model.QBTorrent{{Hash: "h1", Name: "BeforeSync", Category: "movies"}},
		},
	}
	sub := &mockSubscribe{}
	srv := New(cfgMgr, Dependencies{Download: dl, Subscribe: sub})
	h := srv.Handler()

	// Warm paged qB torrents cache
	rec1 := doReq(t, h, http.MethodGet, "/api/v1/qb/torrents?page=1&page_size=20", nil, nil)
	if rec1.Code != http.StatusOK || dl.listCatCalls.Load() != 1 {
		t.Fatalf("initial qb torrents load failed: code=%d calls=%d", rec1.Code, dl.listCatCalls.Load())
	}

	// Douban sync (AutoSearch may push torrents to qB) must invalidate qB torrents cache
	recSync := doReq(t, h, http.MethodPost, "/api/v1/douban/sync", nil, nil)
	if recSync.Code != http.StatusOK {
		t.Fatalf("douban sync failed: %d %s", recSync.Code, recSync.Body.String())
	}

	rec2 := doReq(t, h, http.MethodGet, "/api/v1/qb/torrents?page=1&page_size=20", nil, nil)
	if rec2.Code != http.StatusOK || dl.listCatCalls.Load() != 2 {
		t.Fatalf("expected Douban sync to invalidate qB torrents cache and re-fetch (calls=2), got code=%d calls=%d", rec2.Code, dl.listCatCalls.Load())
	}
}

type mockOrganizerRetryControl struct {
	mockOrganizer
	lastRetryReq  organizer.RetryRequest
	lastIgnoreReq organizer.IgnoreRequest
	retryCalls    int
	ignoreCalls   int
}

func (m *mockOrganizerRetryControl) RetryFailed(ctx context.Context, req organizer.RetryRequest) (*organizer.RetryResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.retryCalls++
	m.lastRetryReq = req
	return &organizer.RetryResult{
		ResetTasks: 1,
		QBSummary:  &model.OrganizeRunSummary{RunID: "retry-run-1", Organized: 1},
	}, nil
}

func (m *mockOrganizerRetryControl) IgnoreFailed(ctx context.Context, req organizer.IgnoreRequest) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.ignoreCalls++
	m.lastIgnoreReq = req
	return nil
}

func TestOrganizerRetryAndIgnoreEndpoints(t *testing.T) {
	cfgMgr, err := config.NewManager(filepath.Join(t.TempDir(), "config.yaml"))
	if err != nil {
		t.Fatalf("new config manager: %v", err)
	}

	// 1. Base Organizer without retry-control extension returns 503.
	baseSrv := New(cfgMgr, Dependencies{Organizer: &mockOrganizer{}})
	rec503 := doReq(t, baseSrv.Handler(), http.MethodPost, "/api/v1/organizer/retry", map[string]any{"all_failed": true}, nil)
	if rec503.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 without retry control, got %d %s", rec503.Code, rec503.Body.String())
	}

	// 2. Organizer with retry-control handles validation and forwards requests cleanly.
	org := &mockOrganizerRetryControl{}
	srv := New(cfgMgr, Dependencies{Organizer: org})
	h := srv.Handler()

	recBadRetry := doReq(t, h, http.MethodPost, "/api/v1/organizer/retry", map[string]any{}, nil)
	if recBadRetry.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 on empty retry payload, got %d", recBadRetry.Code)
	}
	recRetry := doReq(t, h, http.MethodPost, "/api/v1/organizer/retry", map[string]any{
		"torrent_hash": "hash-123",
		"source_path":  "/dl/ep1.mkv",
	}, nil)
	if recRetry.Code != http.StatusOK {
		t.Fatalf("retry status=%d body=%s", recRetry.Code, recRetry.Body.String())
	}
	if org.retryCalls != 1 || org.lastRetryReq.TorrentHash != "hash-123" || org.lastRetryReq.SourcePath != "/dl/ep1.mkv" {
		t.Fatalf("unexpected retry invocation: calls=%d req=%+v", org.retryCalls, org.lastRetryReq)
	}

	recBadIgnore := doReq(t, h, http.MethodPost, "/api/v1/organizer/ignore", map[string]any{}, nil)
	if recBadIgnore.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 on empty ignore payload, got %d", recBadIgnore.Code)
	}
	recIgnore := doReq(t, h, http.MethodPost, "/api/v1/organizer/ignore", map[string]any{
		"torrent_hash": "hash-123",
		"reason":       "already in emby",
	}, nil)
	if recIgnore.Code != http.StatusOK {
		t.Fatalf("ignore status=%d body=%s", recIgnore.Code, recIgnore.Body.String())
	}
	if org.ignoreCalls != 1 || org.lastIgnoreReq.TorrentHash != "hash-123" || org.lastIgnoreReq.Reason != "already in emby" {
		t.Fatalf("unexpected ignore invocation: calls=%d req=%+v", org.ignoreCalls, org.lastIgnoreReq)
	}
}

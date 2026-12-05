package server

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"velabox/internal/config"
	"velabox/internal/model"
)

func TestSWRCache_FreshStaleBackgroundRefreshAndInvalidate(t *testing.T) {
	var nowMu sync.Mutex
	curNow := time.Date(2026, 12, 5, 19, 0, 0, 0, time.UTC)
	getNow := func() time.Time {
		nowMu.Lock()
		defer nowMu.Unlock()
		return curNow
	}
	advance := func(d time.Duration) {
		nowMu.Lock()
		curNow = curNow.Add(d)
		nowMu.Unlock()
	}

	cache := newSWRCache[int](5*time.Second, 30*time.Second, 2*time.Second)
	cache.nowFn = getNow

	var calls atomic.Int32
	// 1. Cold miss fetches once and caches.
	v, err := cache.Get(context.Background(), false, func(ctx context.Context) (int, error) {
		return int(calls.Add(1)), nil
	})
	if err != nil || v != 1 || calls.Load() != 1 {
		t.Fatalf("cold miss: v=%d err=%v calls=%d", v, err, calls.Load())
	}

	// 2. Fresh hit within freshTTL does not invoke fetch.
	advance(2 * time.Second)
	v, err = cache.Get(context.Background(), false, func(ctx context.Context) (int, error) {
		return int(calls.Add(1)), nil
	})
	if err != nil || v != 1 || calls.Load() != 1 {
		t.Fatalf("fresh hit: v=%d err=%v calls=%d", v, err, calls.Load())
	}

	// 3. Stale hit (between freshTTL and staleTTL) returns stale immediately AND refreshes asynchronously.
	advance(5 * time.Second) // age = 7s (fresh=5s, stale=30s)
	bgStarted := make(chan struct{})
	bgRelease := make(chan struct{})
	start := time.Now()
	v, err = cache.Get(context.Background(), false, func(ctx context.Context) (int, error) {
		close(bgStarted)
		<-bgRelease
		return int(calls.Add(1)), nil
	})
	if err != nil || v != 1 {
		t.Fatalf("stale hit should return previous value 1 immediately: v=%d err=%v", v, err)
	}
	if time.Since(start) > 100*time.Millisecond {
		t.Fatalf("stale hit blocked unexpectedly for %v", time.Since(start))
	}
	<-bgStarted
	close(bgRelease)

	// Wait for background flight to store value 2.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		got, gErr := cache.Get(context.Background(), false, func(ctx context.Context) (int, error) {
			return int(calls.Add(1)), nil
		})
		if gErr == nil && got == 2 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if calls.Load() != 2 {
		t.Fatalf("expected 1 background refresh call (total=2), got %d", calls.Load())
	}

	// 4. forceRefresh bypasses fresh cache and updates stored value.
	v, err = cache.Get(context.Background(), true, func(ctx context.Context) (int, error) {
		return int(calls.Add(1)), nil
	})
	if err != nil || v != 3 || calls.Load() != 3 {
		t.Fatalf("forceRefresh: v=%d err=%v calls=%d", v, err, calls.Load())
	}

	// 5. Invalidate clears cache AND prevents mid-flight stale result from poisoning cache.
	cache.Invalidate()
	inFlightEntered := make(chan struct{})
	inFlightRelease := make(chan struct{})
	doneOld := make(chan struct{})
	go func() {
		defer close(doneOld)
		_, _ = cache.Get(context.Background(), false, func(ctx context.Context) (int, error) {
			close(inFlightEntered)
			<-inFlightRelease
			return 111, nil
		})
	}()
	<-inFlightEntered
	cache.Invalidate()
	close(inFlightRelease)
	<-doneOld

	v, err = cache.Get(context.Background(), false, func(ctx context.Context) (int, error) {
		return 222, nil
	})
	if err != nil || v != 222 {
		t.Fatalf("mid-flight invalidate should prevent stale 111 from caching, got v=%d err=%v", v, err)
	}

	// 6. Errors are never cached.
	cache.Invalidate()
	_, err = cache.Get(context.Background(), false, func(ctx context.Context) (int, error) {
		return 0, errors.New("upstream fail")
	})
	if err == nil {
		t.Fatal("expected error from failing fetch")
	}
	v, err = cache.Get(context.Background(), false, func(ctx context.Context) (int, error) {
		return 333, nil
	})
	if err != nil || v != 333 {
		t.Fatalf("subsequent call after error should succeed fresh, got v=%d err=%v", v, err)
	}
}

func TestKeyedSWRCache_PerKeyAndInvalidateAll(t *testing.T) {
	kc := newKeyedSWRCache[string](time.Minute, 5*time.Minute, 2*time.Second, 8)
	var calls atomic.Int32

	v1, err := kc.Get(context.Background(), "k1", false, func(ctx context.Context) (string, error) {
		calls.Add(1)
		return "v1", nil
	})
	if err != nil || v1 != "v1" {
		t.Fatalf("k1 cold: v=%q err=%v", v1, err)
	}
	v2, err := kc.Get(context.Background(), "k2", false, func(ctx context.Context) (string, error) {
		calls.Add(1)
		return "v2", nil
	})
	if err != nil || v2 != "v2" {
		t.Fatalf("k2 cold: v=%q err=%v", v2, err)
	}
	// Cached hits for both keys.
	_, _ = kc.Get(context.Background(), "k1", false, func(ctx context.Context) (string, error) {
		calls.Add(1)
		return "stale", nil
	})
	_, _ = kc.Get(context.Background(), "k2", false, func(ctx context.Context) (string, error) {
		calls.Add(1)
		return "stale", nil
	})
	if calls.Load() != 2 {
		t.Fatalf("expected 2 total fetch calls across cached keys, got %d", calls.Load())
	}

	kc.InvalidateAll()
	v1New, err := kc.Get(context.Background(), "k1", false, func(ctx context.Context) (string, error) {
		calls.Add(1)
		return "v1-new", nil
	})
	if err != nil || v1New != "v1-new" || calls.Load() != 3 {
		t.Fatalf("post-InvalidateAll k1: v=%q err=%v calls=%d", v1New, err, calls.Load())
	}
}

type slowLogRecord struct {
	msg        string
	method     string
	path       string
	status     int64
	durationMS int64
}

type captureSlowLogHandler struct {
	mu      sync.Mutex
	records []slowLogRecord
}

func (h *captureSlowLogHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h *captureSlowLogHandler) Handle(_ context.Context, r slog.Record) error {
	rec := slowLogRecord{msg: r.Message}
	r.Attrs(func(a slog.Attr) bool {
		switch a.Key {
		case "method":
			rec.method = a.Value.String()
		case "path":
			rec.path = a.Value.String()
		case "status":
			rec.status = a.Value.Int64()
		case "duration_ms":
			rec.durationMS = a.Value.Int64()
		}
		return true
	})
	h.mu.Lock()
	h.records = append(h.records, rec)
	h.mu.Unlock()
	return nil
}
func (h *captureSlowLogHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *captureSlowLogHandler) WithGroup(string) slog.Handler      { return h }

func TestSlowRequestMiddleware_LogsSlowAndSkipsStreaming(t *testing.T) {
	capH := &captureSlowLogHandler{}
	prev := slog.Default()
	slog.SetDefault(slog.New(capH))
	defer slog.SetDefault(prev)

	cfgMgr, err := config.NewManager(filepath.Join(t.TempDir(), "config.yaml"))
	if err != nil {
		t.Fatalf("config manager: %v", err)
	}
	srv := New(cfgMgr, Dependencies{})
	srv.slowReqThreshold = 25 * time.Millisecond

	inner := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/slow" || r.URL.Path == "/api/v1/media/stream/file1" {
			time.Sleep(40 * time.Millisecond)
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	wrapped := srv.slowRequestMiddleware(inner)

	// 1. Fast request -> no warning.
	recFast := httptest.NewRecorder()
	wrapped.ServeHTTP(recFast, httptest.NewRequest(http.MethodGet, "/api/v1/fast", nil))
	// 2. Streaming request -> skipped even when slow.
	recStream := httptest.NewRecorder()
	wrapped.ServeHTTP(recStream, httptest.NewRequest(http.MethodGet, "/api/v1/media/stream/file1", nil))
	// 3. Slow API request -> logged with method, path, status, duration_ms.
	recSlow := httptest.NewRecorder()
	wrapped.ServeHTTP(recSlow, httptest.NewRequest(http.MethodGet, "/api/v1/slow?apikey=secret", nil))

	capH.mu.Lock()
	defer capH.mu.Unlock()
	if len(capH.records) != 1 {
		t.Fatalf("expected exactly 1 slow request log, got %d: %+v", len(capH.records), capH.records)
	}
	got := capH.records[0]
	if got.msg != "slow http request" || got.method != http.MethodGet || got.path != "/api/v1/slow" || got.status != 200 || got.durationMS < 25 {
		t.Fatalf("unexpected slow request log record: %+v", got)
	}
}

type countingBrushStatsMock struct {
	mockBrush
	statsCalls atomic.Int32
}

func (m *countingBrushStatsMock) GetStats(ctx context.Context) (*model.BrushStats, error) {
	n := int(m.statsCalls.Add(1))
	return &model.BrushStats{QBConnected: true, TotalTasks: n}, nil
}

type countingMTeamLargePacksMock struct {
	mockMTeam
	lpCalls atomic.Int32
}

func (m *countingMTeamLargePacksMock) FetchLargePacks(ctx context.Context, minGB float64, categories []string) ([]model.MTeamTorrent, error) {
	n := m.lpCalls.Add(1)
	return []model.MTeamTorrent{{ID: "lp1", Title: "Pack", Size: int64(n) * 1024}}, nil
}

type countingStorageGuardMock struct {
	statusCalls atomic.Int32
}

func (m *countingStorageGuardMock) Status(ctx context.Context) model.StorageGuardStatus {
	m.statusCalls.Add(1)
	return model.StorageGuardStatus{Enabled: true}
}

func (m *countingStorageGuardMock) RunCleanup(ctx context.Context, trigger string, dryRun bool, forceRun bool) (*model.DiskCleanupReport, error) {
	return &model.DiskCleanupReport{DryRun: dryRun, Trigger: trigger}, nil
}

func (m *countingStorageGuardMock) ListLogs(limit int) ([]model.DiskCleanupReport, error) {
	return []model.DiskCleanupReport{}, nil
}

func TestServerSWR_BrushStatsQBStatusEmbyStatusStorageAndLargePacks(t *testing.T) {
	cfgMgr, err := config.NewManager(filepath.Join(t.TempDir(), "config.yaml"))
	if err != nil {
		t.Fatalf("config manager: %v", err)
	}
	br := &countingBrushStatsMock{
		mockBrush: mockBrush{
			tasks:  map[int64]model.BrushTask{},
			nextID: 1,
		},
	}
	mt := &countingMTeamLargePacksMock{}
	dl := &mockDashboardTransferDL{}
	em := &mockConcurrentEmby{
		mockEmby: mockEmby{counts: &model.EmbyCounts{MovieCount: 10}},
	}
	sg := &countingStorageGuardMock{}

	srv := New(cfgMgr, Dependencies{
		MTeam:        mt,
		Brush:        br,
		Download:     dl,
		Emby:         em,
		StorageGuard: sg,
	})
	h := srv.Handler()

	// 1. /api/v1/brush/stats caches, ?refresh=1 bypasses, POST /api/v1/brush/tasks invalidates.
	_ = doReq(t, h, http.MethodGet, "/api/v1/brush/stats", nil, nil)
	_ = doReq(t, h, http.MethodGet, "/api/v1/brush/stats", nil, nil)
	if br.statsCalls.Load() != 1 {
		t.Fatalf("expected /api/v1/brush/stats cache hit (1 call), got %d", br.statsCalls.Load())
	}
	_ = doReq(t, h, http.MethodGet, "/api/v1/brush/stats?refresh=1", nil, nil)
	if br.statsCalls.Load() != 2 {
		t.Fatalf("expected ?refresh=1 to bypass brush stats cache (2 calls), got %d", br.statsCalls.Load())
	}
	recSave := doReq(t, h, http.MethodPost, "/api/v1/brush/tasks", map[string]any{"name": "t1", "source_type": "mteam_large_pack", "state": "Y"}, nil)
	if recSave.Code != http.StatusOK {
		t.Fatalf("POST /api/v1/brush/tasks failed: %d %s", recSave.Code, recSave.Body.String())
	}
	_ = doReq(t, h, http.MethodGet, "/api/v1/brush/stats", nil, nil)
	if br.statsCalls.Load() != 3 {
		t.Fatalf("expected brush task save to invalidate brush stats cache (3 calls), got %d", br.statsCalls.Load())
	}

	// 2. /api/v1/qb/status caches and POST /api/v1/qb/sync invalidates.
	_ = doReq(t, h, http.MethodGet, "/api/v1/qb/status", nil, nil)
	_ = doReq(t, h, http.MethodGet, "/api/v1/qb/status", nil, nil)
	if dl.statusCalls.Load() != 1 {
		t.Fatalf("expected /api/v1/qb/status cache hit (1 call), got %d", dl.statusCalls.Load())
	}
	_ = doReq(t, h, http.MethodPost, "/api/v1/qb/sync", nil, nil)
	_ = doReq(t, h, http.MethodGet, "/api/v1/qb/status", nil, nil)
	if dl.statusCalls.Load() != 2 {
		t.Fatalf("expected qb sync to invalidate qb status cache (2 calls), got %d", dl.statusCalls.Load())
	}

	// 3. /api/v1/emby/status caches and POST /api/v1/emby/refresh invalidates.
	recEm1 := doReq(t, h, http.MethodGet, "/api/v1/emby/status", nil, nil)
	recEm2 := doReq(t, h, http.MethodGet, "/api/v1/emby/status", nil, nil)
	if recEm1.Code != http.StatusOK || recEm2.Code != http.StatusOK || em.countsCalls.Load() != 1 {
		t.Fatalf("expected /api/v1/emby/status cache hit (1 call), got codes=%d/%d calls=%d", recEm1.Code, recEm2.Code, em.countsCalls.Load())
	}
	_ = doReq(t, h, http.MethodPost, "/api/v1/emby/refresh", nil, nil)
	_ = doReq(t, h, http.MethodGet, "/api/v1/emby/status", nil, nil)
	if em.countsCalls.Load() != 2 {
		t.Fatalf("expected emby refresh to invalidate emby status cache (2 calls), got %d", em.countsCalls.Load())
	}

	// 4. /api/v1/storage/status caches and live cleanup invalidates.
	_ = doReq(t, h, http.MethodGet, "/api/v1/storage/status", nil, nil)
	_ = doReq(t, h, http.MethodGet, "/api/v1/storage/status", nil, nil)
	if sg.statusCalls.Load() != 1 {
		t.Fatalf("expected /api/v1/storage/status cache hit (1 call), got %d", sg.statusCalls.Load())
	}
	_ = doReq(t, h, http.MethodPost, "/api/v1/storage/cleanup", map[string]any{"dry_run": false, "force": true}, nil)
	_ = doReq(t, h, http.MethodGet, "/api/v1/storage/status", nil, nil)
	if sg.statusCalls.Load() != 2 {
		t.Fatalf("expected live storage cleanup to invalidate storage status cache (2 calls), got %d", sg.statusCalls.Load())
	}

	// 5. /api/v1/mteam/large-packs caches per query key and ?refresh=1 bypasses.
	recLP1 := doReq(t, h, http.MethodGet, "/api/v1/mteam/large-packs?min_gb=50", nil, nil)
	recLP2 := doReq(t, h, http.MethodGet, "/api/v1/mteam/large-packs?min_gb=50", nil, nil)
	if recLP1.Code != http.StatusOK || recLP2.Code != http.StatusOK || mt.lpCalls.Load() != 1 {
		t.Fatalf("expected large-packs cache hit (1 call), got %d", mt.lpCalls.Load())
	}
	recLP3 := doReq(t, h, http.MethodGet, "/api/v1/mteam/large-packs?min_gb=80", nil, nil)
	if recLP3.Code != http.StatusOK || mt.lpCalls.Load() != 2 {
		t.Fatalf("expected distinct min_gb to fetch separately (2 calls), got %d", mt.lpCalls.Load())
	}
	recLP4 := doReq(t, h, http.MethodGet, "/api/v1/mteam/large-packs?min_gb=50&refresh=1", nil, nil)
	var lpEnv APIResponse
	_ = json.Unmarshal(recLP4.Body.Bytes(), &lpEnv)
	if recLP4.Code != http.StatusOK || lpEnv.Code != 0 || mt.lpCalls.Load() != 3 {
		t.Fatalf("expected ?refresh=1 to bypass large-packs cache (3 calls), got code=%d calls=%d", recLP4.Code, mt.lpCalls.Load())
	}
}

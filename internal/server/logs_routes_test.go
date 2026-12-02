package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"velabox/internal/applog"
	"velabox/internal/config"
)

func TestLogRoutesQueryFilterClearAndDownload(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config.yaml")
	cfgMgr, err := config.NewManager(cfgPath)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	logStore, err := applog.NewStore(filepath.Join(dir, "logs"), applog.Options{
		MaxTotalBytes: applog.DefaultMaxTotalBytes,
	})
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	defer logStore.Close()

	logStore.Record(applog.LevelInfo, "media", "[1/3] 刮削正常: 《星际穿越》 [TMDB:157336 | 海报✓ 背景✓ Logo✓]", false)
	logStore.Record(applog.LevelWarn, "subscribe", "订阅《三体》暂未匹配到可下载种子", false)
	logStore.Record(applog.LevelError, "brush", "刷流任务「免费大包」执行异常: timeout", false)
	logStore.Record(applog.LevelInfo, "download", "提交下载成功: 《沙丘2》", false)

	srv := New(cfgMgr, Dependencies{
		Logs:    logStore,
		Version: "v1.5.0",
	})

	// 1. Unfiltered query
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/v1/logs?limit=10", nil)
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/logs status=%d body=%s", rec.Code, rec.Body.String())
	}
	var env struct {
		Code int                `json:"code"`
		Data applog.QueryResult `json:"data"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil {
		t.Fatalf("unmarshal response: %v", err)
	}
	if len(env.Data.Items) != 4 {
		t.Fatalf("expected 4 items, got %d", len(env.Data.Items))
	}
	if env.Data.Stats.MaxBytes != applog.DefaultMaxTotalBytes {
		t.Fatalf("expected max_bytes=%d, got %d", applog.DefaultMaxTotalBytes, env.Data.Stats.MaxBytes)
	}

	// 2. Module + keyword + warn+ filtering
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/api/v1/logs?level=warn%2B", nil)
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET warn+ status=%d", rec.Code)
	}
	env.Data = applog.QueryResult{}
	if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil {
		t.Fatalf("unmarshal warn+: %v", err)
	}
	if len(env.Data.Items) != 2 {
		t.Fatalf("expected 2 warn+ items, got %d", len(env.Data.Items))
	}

	// 3. Incremental polling via after_id
	latestID := env.Data.LatestID
	logStore.Record(applog.LevelInfo, "organizer", "整理成功: Interstellar.mkv -> /media/movies/Interstellar.mkv (hardlink)", false)
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/api/v1/logs?after_id="+strconvFormatInt(latestID), nil)
	srv.Handler().ServeHTTP(rec, req)
	env.Data = applog.QueryResult{}
	_ = json.Unmarshal(rec.Body.Bytes(), &env)
	if len(env.Data.Items) != 1 || env.Data.Items[0].Module != "organizer" {
		t.Fatalf("expected 1 incremental organizer item, got %+v", env.Data.Items)
	}

	// 4. Download text export
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/api/v1/logs/download?module=media", nil)
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/logs/download status=%d", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); !strings.Contains(ct, "text/plain") {
		t.Fatalf("unexpected Content-Type: %q", ct)
	}
	body := rec.Body.String()
	if !strings.Contains(body, "星际穿越") || strings.Contains(body, "免费大包") {
		t.Fatalf("unexpected filtered export body: %q", body)
	}

	// 5. Clear logs
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodDelete, "/api/v1/logs", nil)
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("DELETE /api/v1/logs status=%d body=%s", rec.Code, rec.Body.String())
	}
	if st := logStore.Stats(); st.TotalEntries != 0 || st.TotalBytes != 0 {
		t.Fatalf("expected cleared store, got %+v", st)
	}
}

func TestLogRoutesUnavailableWhenNil(t *testing.T) {
	dir := t.TempDir()
	cfgMgr, err := config.NewManager(filepath.Join(dir, "config.yaml"))
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	srv := New(cfgMgr, Dependencies{})

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/v1/logs", nil)
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 when Logs is nil, got %d", rec.Code)
	}
}

func strconvFormatInt(v int64) string {
	return json.Number(strings.TrimSpace(string(mustJSON(v)))).String()
}

func mustJSON(v any) []byte {
	b, _ := json.Marshal(v)
	return b
}

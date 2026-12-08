package server

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"velabox/internal/config"
	"velabox/internal/model"
	"velabox/internal/store"
)

type bloatedReportStorageGuardStub struct {
	status model.StorageGuardStatus
}

func (s *bloatedReportStorageGuardStub) Status(context.Context) model.StorageGuardStatus {
	return s.status
}
func (s *bloatedReportStorageGuardStub) RunCleanup(context.Context, string, bool, bool) (*model.DiskCleanupReport, error) {
	return s.status.LastReport, nil
}
func (s *bloatedReportStorageGuardStub) ListLogs(int) ([]model.DiskCleanupReport, error) {
	if s.status.LastReport == nil {
		return nil, nil
	}
	return []model.DiskCleanupReport{*s.status.LastReport}, nil
}

func TestDashboardPreGzipAndTrimmedStorageReport(t *testing.T) {
	cfgMgr, err := config.NewManager(t.TempDir() + "/config.yaml")
	if err != nil {
		t.Fatalf("new config manager: %v", err)
	}

	items := make([]model.DiskCleanupItem, 80)
	for i := range items {
		items[i] = model.DiskCleanupItem{
			Category:  "watched_media",
			Path:      "/mnt/media/movies/Sample.Movie.2025.2160p.REMUX/Sample.Movie.mkv",
			SizeBytes: 25 << 30,
			Reason:    "already watched 60 days ago",
			Deleted:   false,
		}
	}
	sg := &bloatedReportStorageGuardStub{
		status: model.StorageGuardStatus{
			Enabled: true,
			DryRun:  true,
			LastReport: &model.DiskCleanupReport{
				ID:        "rep-1",
				Trigger:   "scheduled",
				DryRun:    true,
				StartedAt: time.Now().Add(-time.Minute),
				Items:     items,
				Summary:   "dry-run complete",
			},
		},
	}

	srv := New(cfgMgr, Dependencies{
		Version:           "v1.6.0-test",
		StorageGuard:      sg,
		DashboardCacheTTL: 30 * time.Second,
	})
	h := srv.Handler()

	// First request with Accept-Encoding: gzip populates pre-gzipped dashboard cache.
	recGz := doReq(t, h, http.MethodGet, "/api/v1/dashboard", nil, map[string]string{
		"Accept-Encoding": "gzip",
	})
	if recGz.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/dashboard (gzip): status=%d body=%s", recGz.Code, recGz.Body.String())
	}
	if !strings.Contains(recGz.Header().Get("Vary"), "Accept-Encoding") {
		t.Fatalf("expected Vary: Accept-Encoding on cached dashboard, got %q", recGz.Header().Get("Vary"))
	}

	var rawBody []byte
	if recGz.Header().Get("Content-Encoding") == "gzip" {
		gr, err := gzip.NewReader(bytes.NewReader(recGz.Body.Bytes()))
		if err != nil {
			t.Fatalf("gunzip dashboard: %v", err)
		}
		rawBody, err = io.ReadAll(gr)
		_ = gr.Close()
		if err != nil {
			t.Fatalf("read gunzip dashboard: %v", err)
		}
	} else {
		rawBody = recGz.Body.Bytes()
	}

	var env struct {
		Code int `json:"code"`
		Data struct {
			StorageGuard model.StorageGuardStatus `json:"storage_guard"`
		} `json:"data"`
	}
	if err := json.Unmarshal(rawBody, &env); err != nil {
		t.Fatalf("unmarshal dashboard: %v", err)
	}
	if env.Data.StorageGuard.LastReport == nil {
		t.Fatalf("expected storage_guard.last_report present")
	}
	if len(env.Data.StorageGuard.LastReport.Items) != 0 {
		t.Fatalf("expected dashboard storage_guard.last_report.items trimmed, got %d items", len(env.Data.StorageGuard.LastReport.Items))
	}
	if env.Data.StorageGuard.LastReport.WouldDeleteCount != len(items) {
		t.Fatalf("expected would_delete_count preserved as %d, got %d", len(items), env.Data.StorageGuard.LastReport.WouldDeleteCount)
	}

	// Second request without Accept-Encoding serves uncompressed cached bytes cleanly.
	recPlain := doReq(t, h, http.MethodGet, "/api/v1/dashboard", nil, nil)
	if recPlain.Code != http.StatusOK || recPlain.Header().Get("Content-Encoding") != "" {
		t.Fatalf("plain cached dashboard failed: code=%d ce=%q", recPlain.Code, recPlain.Header().Get("Content-Encoding"))
	}
	if !bytes.Equal(recPlain.Body.Bytes(), rawBody) {
		t.Fatalf("plain cached dashboard body differs from gunzipped cached body")
	}

	// Full /api/v1/storage/status endpoint still retains LastReport.Items intact.
	recStatus := doReq(t, h, http.MethodGet, "/api/v1/storage/status", nil, nil)
	if recStatus.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/storage/status: %d", recStatus.Code)
	}
	var stEnv struct {
		Data model.StorageGuardStatus `json:"data"`
	}
	if err := json.Unmarshal(recStatus.Body.Bytes(), &stEnv); err != nil {
		t.Fatalf("unmarshal storage status: %v", err)
	}
	if stEnv.Data.LastReport == nil || len(stEnv.Data.LastReport.Items) != len(items) {
		t.Fatalf("expected /api/v1/storage/status to retain %d items, got %v", len(items), stEnv.Data.LastReport)
	}
}

func TestMediaStatsLibrariesCollectionsETag304(t *testing.T) {
	env := newMediaStorageTestEnv(t, "")
	h := env.srv.Handler()

	paths := []string{
		"/api/v1/media/stats",
		"/api/v1/media/libraries",
		"/api/v1/media/collections",
	}
	for _, p := range paths {
		rec := doReq(t, h, http.MethodGet, p, nil, nil)
		if rec.Code != http.StatusOK {
			t.Fatalf("GET %s: status=%d body=%s", p, rec.Code, rec.Body.String())
		}
		etag := rec.Header().Get("ETag")
		if etag == "" {
			t.Fatalf("GET %s: expected non-empty ETag header", p)
		}
		rec304 := doReq(t, h, http.MethodGet, p, nil, map[string]string{
			"If-None-Match": etag,
		})
		if rec304.Code != http.StatusNotModified {
			t.Fatalf("GET %s with If-None-Match=%s: expected 304, got %d", p, etag, rec304.Code)
		}
		if rec304.Body.Len() != 0 {
			t.Fatalf("GET %s 304 expected empty body, got %d bytes", p, rec304.Body.Len())
		}
	}
}

func TestGzipMiddlewareCompressesSubtitlesAndSkipsImages(t *testing.T) {
	cfgMgr, err := config.NewManager(t.TempDir() + "/config.yaml")
	if err != nil {
		t.Fatalf("new config manager: %v", err)
	}
	srv := New(cfgMgr, Dependencies{})

	// 1. WebVTT subtitle path >= 1 KiB should be gzip-compressed when client accepts gzip.
	vttPayload := "WEBVTT\n\n" + strings.Repeat("00:00:01.000 --> 00:00:03.000\n你好，这是测试字幕行。\n\n", 40)
	hSub := srv.gzipMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/vtt; charset=utf-8")
		_, _ = w.Write([]byte(vttPayload))
	}))
	reqSub := httptest.NewRequest(http.MethodGet, "/api/v1/media/subtitles/sub-1.vtt", nil)
	reqSub.Header.Set("Accept-Encoding", "gzip")
	recSub := httptest.NewRecorder()
	hSub.ServeHTTP(recSub, reqSub)
	if recSub.Header().Get("Content-Encoding") != "gzip" {
		t.Fatalf("expected WebVTT subtitle to be gzip-compressed, got Content-Encoding=%q", recSub.Header().Get("Content-Encoding"))
	}
	gr, err := gzip.NewReader(bytes.NewReader(recSub.Body.Bytes()))
	if err != nil {
		t.Fatalf("gunzip subtitle: %v", err)
	}
	gotVTT, err := io.ReadAll(gr)
	_ = gr.Close()
	if err != nil || string(gotVTT) != vttPayload {
		t.Fatalf("subtitle gunzip mismatch: err=%v len=%d want=%d", err, len(gotVTT), len(vttPayload))
	}

	// 2. image/jpeg Content-Type must bypass gzip even on arbitrary non-artwork paths.
	imgPayload := bytes.Repeat([]byte{0xFF, 0xD8, 0xFF, 0xE0}, 1024)
	hImg := srv.gzipMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "image/jpeg")
		_, _ = w.Write(imgPayload)
	}))
	reqImg := httptest.NewRequest(http.MethodGet, "/api/v1/custom/photo", nil)
	reqImg.Header.Set("Accept-Encoding", "gzip")
	recImg := httptest.NewRecorder()
	hImg.ServeHTTP(recImg, reqImg)
	if ce := recImg.Header().Get("Content-Encoding"); ce != "" {
		t.Fatalf("expected image/jpeg to bypass gzip, got Content-Encoding=%q", ce)
	}
	if !bytes.Equal(recImg.Body.Bytes(), imgPayload) {
		t.Fatalf("image/jpeg body corrupted when bypassing gzip")
	}

	// 3. /api/v1/poster bypasses gzip immediately by path.
	reqPoster := httptest.NewRequest(http.MethodGet, "/api/v1/poster?url=https://example.com/a.jpg", nil)
	if !shouldBypassGzip(reqPoster) {
		t.Fatalf("expected /api/v1/poster to bypass gzip")
	}
}

func TestVelaPlayWatchStatusSeriesSeasonZeroSkipsDetail(t *testing.T) {
	env := newMediaStorageTestEnv(t, "")
	// Seed a series and 2 episodes with active files so CatalogSnapshot rolls up EpisodeCount=2.
	if err := env.st.UpsertMediaItem(&model.MediaItem{
		ID:        "ser-fast-1",
		LibraryID: "lib-tv",
		ItemType:  "series",
		Title:     "快速剧集测试",
	}); err != nil {
		t.Fatalf("upsert series: %v", err)
	}
	for ep := 1; ep <= 2; ep++ {
		epID := "ep-fast-" + string(rune('0'+ep))
		if err := env.st.UpsertMediaItem(&model.MediaItem{
			ID:            epID,
			LibraryID:     "lib-tv",
			ItemType:      "episode",
			SeriesID:      "ser-fast-1",
			SeasonNumber:  1,
			EpisodeNumber: ep,
			Title:         "第" + string(rune('0'+ep)) + "集",
		}); err != nil {
			t.Fatalf("upsert episode %d: %v", ep, err)
		}
		if err := env.st.UpsertMediaFile(&model.MediaFile{
			ID:     "mf-fast-" + string(rune('0'+ep)),
			ItemID: epID,
			Path:   "/tmp/fast-ep-" + string(rune('0'+ep)) + ".mkv",
			Size:   1024,
		}); err != nil {
			t.Fatalf("upsert file %d: %v", ep, err)
		}
	}
	rec := doReq(t, env.srv.Handler(), http.MethodGet, "/api/velaplay/watch-status?title=%E5%BF%AB%E9%80%9F%E5%89%A7%E9%9B%86%E6%B5%8B%E8%AF%95", nil, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("watch-status: code=%d body=%s", rec.Code, rec.Body.String())
	}
	var resp model.VelaPlayWatchStatus
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal watch-status: %v", err)
	}
	if resp.MediaItemID != "ser-fast-1" || resp.AvailableEpisodes == nil || *resp.AvailableEpisodes != 2 {
		t.Fatalf("expected MediaItemID=ser-fast-1 AvailableEpisodes=2, got id=%q avail=%v", resp.MediaItemID, resp.AvailableEpisodes)
	}
	_ = store.MediaItemQuery{}
}

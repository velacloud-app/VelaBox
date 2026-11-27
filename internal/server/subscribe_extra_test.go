package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"velabox/internal/config"
	"velabox/internal/model"
	"velabox/internal/subscribe"
)

type interactiveSubMock struct {
	*mockSubscribe
	detailFn  func(ctx context.Context, subID int64) (*model.SubDetailResponse, error)
	previewFn func(ctx context.Context, subID int64, opts subscribe.PreviewSearchOptions) (*model.SubSearchPreviewResult, error)
	dlSelFn   func(ctx context.Context, subID int64, torrents []model.MTeamTorrent) (*model.SubDownloadSelectionResult, error)
	posterFn  func(ctx context.Context, subID int64) ([]byte, string, string, error)
	proxyFn   func(ctx context.Context, rawURL string) ([]byte, string, string, error)
}

func (m *interactiveSubMock) GetDetail(ctx context.Context, subID int64) (*model.SubDetailResponse, error) {
	return m.detailFn(ctx, subID)
}
func (m *interactiveSubMock) PreviewSearch(ctx context.Context, subID int64, opts subscribe.PreviewSearchOptions) (*model.SubSearchPreviewResult, error) {
	return m.previewFn(ctx, subID, opts)
}
func (m *interactiveSubMock) DownloadSelected(ctx context.Context, subID int64, torrents []model.MTeamTorrent) (*model.SubDownloadSelectionResult, error) {
	return m.dlSelFn(ctx, subID, torrents)
}
func (m *interactiveSubMock) ResolveSubscriptionPoster(ctx context.Context, subID int64) ([]byte, string, string, error) {
	return m.posterFn(ctx, subID)
}
func (m *interactiveSubMock) ProxyAllowedPoster(ctx context.Context, rawURL string) ([]byte, string, string, error) {
	return m.proxyFn(ctx, rawURL)
}

func TestSubscriptionInteractiveDetailPosterAndEpisodeUpdateEndpoints(t *testing.T) {
	cfgMgr, err := config.NewManager(filepath.Join(t.TempDir(), "config.yaml"))
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	cfg := cfgMgr.Get()
	cfg.Server.APIKey = "secret-key"
	if err := cfgMgr.Update(cfg); err != nil {
		t.Fatalf("Update cfg: %v", err)
	}

	baseSub := newMockSubscribe()
	baseSub.subs[43] = model.Subscription{
		ID:            43,
		Title:         "全职法师",
		MediaType:     model.MediaTypeAnime,
		Season:        1,
		TotalEpisodes: 12,
		State:         "active",
	}

	var lastPreviewOpts subscribe.PreviewSearchOptions
	var lastSelected []model.MTeamTorrent

	mock := &interactiveSubMock{
		mockSubscribe: baseSub,
		detailFn: func(ctx context.Context, subID int64) (*model.SubDetailResponse, error) {
			return &model.SubDetailResponse{
				Subscription: baseSub.subs[subID],
				EmbyMatched:  true,
				Seasons: []model.SubSeasonOverview{
					{Season: 1, EpisodeCount: 12, EmbyEpisodes: []int{1, 2}, SubscriptionID: 43, SubscriptionState: "active"},
					{Season: 2, EpisodeCount: 12},
				},
			}, nil
		},
		previewFn: func(ctx context.Context, subID int64, opts subscribe.PreviewSearchOptions) (*model.SubSearchPreviewResult, error) {
			lastPreviewOpts = opts
			return &model.SubSearchPreviewResult{
				SubscriptionID:   subID,
				Title:            "全职法师",
				MediaType:        model.MediaTypeAnime,
				Season:           1,
				KeywordsUsed:     []string{"全职法师 S01"},
				TotalCandidates:  1,
				MatchedCount:     1,
				RecommendedCount: 1,
				Candidates: []model.SubSearchCandidate{{
					Torrent:     model.MTeamTorrent{ID: "711273", Title: "Quan Zhi Fa Shi S01"},
					Matched:     true,
					Recommended: true,
				}},
			}, nil
		},
		dlSelFn: func(ctx context.Context, subID int64, torrents []model.MTeamTorrent) (*model.SubDownloadSelectionResult, error) {
			lastSelected = torrents
			return &model.SubDownloadSelectionResult{
				SubscriptionID: subID,
				Title:          "全职法师",
				Submitted:      len(torrents),
				StateAfter:     "completed",
				Items:          []model.SubDownloadedItem{{TorrentID: torrents[0].ID, TorrentTitle: torrents[0].Title, Status: "submitted"}},
			}, nil
		},
		posterFn: func(ctx context.Context, subID int64) ([]byte, string, string, error) {
			return []byte{0xFF, 0xD8, 0xFF, 0xE0}, "image/jpeg", "etag43", nil
		},
		proxyFn: func(ctx context.Context, rawURL string) ([]byte, string, string, error) {
			if !strings.Contains(rawURL, "doubanio.com") {
				return nil, "", "", errors.New("poster url host is not allowed")
			}
			return []byte{0x89, 0x50, 0x4E, 0x47}, "image/png", "etagpx", nil
		},
	}

	srv := New(cfgMgr, Dependencies{Subscribe: mock})

	// 1. Detail endpoint
	req := httptest.NewRequest(http.MethodGet, "/api/v1/subscriptions/43/detail", nil)
	req.Header.Set("X-API-Key", "secret-key")
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET detail HTTP %d: %s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), `"emby_matched":true`) {
		t.Fatalf("expected emby_matched in detail response: %s", rec.Body.String())
	}

	// 2. Preview search endpoint
	req = httptest.NewRequest(http.MethodPost, "/api/v1/subscriptions/43/preview-search", bytes.NewBufferString(`{"keyword":"全职法师","season":1,"use_ai_verify":true}`))
	req.Header.Set("X-API-Key", "secret-key")
	rec = httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("POST preview-search HTTP %d: %s", rec.Code, rec.Body.String())
	}
	if lastPreviewOpts.Keyword != "全职法师" || !lastPreviewOpts.UseAIVerify {
		t.Fatalf("unexpected preview opts: %+v", lastPreviewOpts)
	}

	// 3. Download selected torrents endpoint
	req = httptest.NewRequest(http.MethodPost, "/api/v1/subscriptions/43/download-torrents", bytes.NewBufferString(`{"torrents":[{"id":"711273","title":"Quan Zhi Fa Shi S01"}]}`))
	req.Header.Set("X-API-Key", "secret-key")
	rec = httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || len(lastSelected) != 1 || lastSelected[0].ID != "711273" {
		t.Fatalf("POST download-torrents failed HTTP %d body=%s selected=%+v", rec.Code, rec.Body.String(), lastSelected)
	}

	// 4. Poster endpoint with ?apikey= auth and ETag 304
	req = httptest.NewRequest(http.MethodGet, "/api/v1/subscriptions/43/poster?apikey=secret-key", nil)
	rec = httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || rec.Header().Get("Content-Type") != "image/jpeg" {
		t.Fatalf("GET poster HTTP %d ct=%s", rec.Code, rec.Header().Get("Content-Type"))
	}
	req304 := httptest.NewRequest(http.MethodGet, "/api/v1/subscriptions/43/poster?apikey=secret-key", nil)
	req304.Header.Set("If-None-Match", rec.Header().Get("ETag"))
	rec304 := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec304, req304)
	if rec304.Code != http.StatusNotModified {
		t.Fatalf("expected 304 Not Modified on ETag match, got %d", rec304.Code)
	}

	// 5. Poster proxy rejects disallowed hosts (SSRF guard)
	req = httptest.NewRequest(http.MethodGet, "/api/v1/poster?apikey=secret-key&url=http://169.254.169.254/latest", nil)
	rec = httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 on disallowed poster host, got %d", rec.Code)
	}

	// 6. Explicit missing_episodes update via PUT preserves selected episodes (deduped & sorted)
	req = httptest.NewRequest(http.MethodPut, "/api/v1/subscriptions/43", bytes.NewBufferString(`{"total_episodes":12,"missing_episodes":[5,3,5,4]}`))
	req.Header.Set("X-API-Key", "secret-key")
	rec = httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("PUT missing_episodes HTTP %d: %s", rec.Code, rec.Body.String())
	}
	var env struct {
		Data model.Subscription `json:"data"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil {
		t.Fatalf("decode PUT response: %v", err)
	}
	if len(env.Data.MissingEpisodes) != 3 || env.Data.MissingEpisodes[0] != 3 || env.Data.MissingEpisodes[1] != 4 || env.Data.MissingEpisodes[2] != 5 {
		t.Fatalf("expected sorted deduped missing_episodes [3 4 5], got %v", env.Data.MissingEpisodes)
	}
}

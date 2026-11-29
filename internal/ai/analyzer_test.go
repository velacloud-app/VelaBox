package ai

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"velabox/internal/config"
	"velabox/internal/model"
	"velabox/internal/store"
)

func newTestAIConfig(t *testing.T, aiEnabled bool, aiURL, aiKey string, tmdbDomain, tmdbKey string) (*config.Manager, *store.Store) {
	t.Helper()
	dir := t.TempDir()
	mgr, err := config.NewManager(filepath.Join(dir, "config.yaml"))
	if err != nil {
		t.Fatalf("new config manager: %v", err)
	}
	cfg := mgr.Get()
	cfg.AI.Enabled = aiEnabled
	cfg.AI.APIURL = aiURL
	cfg.AI.APIKey = aiKey
	cfg.AI.Model = "test-model"
	cfg.AI.MaxRetries = 1
	cfg.AI.TimeoutSeconds = 5
	cfg.TMDB.Domain = tmdbDomain
	cfg.TMDB.APIKey = tmdbKey
	cfg.TMDB.Language = "zh-CN"
	if err := mgr.Update(cfg); err != nil {
		t.Fatalf("update config: %v", err)
	}
	st, err := store.Open(filepath.Join(dir, "test.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return mgr, st
}

func TestParseFilenameAndUtilities(t *testing.T) {
	// NormalizeTitle & SanitizeFilename
	if NormalizeTitle("Re：从零开始的异世界生活") != NormalizeTitle("Re - 从零开始的异世界生活") {
		t.Fatalf("expected punctuation-insensitive normalization match")
	}
	if got := SanitizeFilename("Re：从零开始的异世界生活"); got != "Re - 从零开始的异世界生活" {
		t.Fatalf("SanitizeFilename = %q, want %q", got, "Re - 从零开始的异世界生活")
	}

	cases := []struct {
		name      string
		file      string
		parent    string
		isMedia   bool
		mediaType model.MediaType
		title     string
		engTitle  string
		year      string
		season    int
		episode   int
		res       string
		edition   string
	}{
		{
			name:      "Jade Dynasty keeps Jade prefix",
			file:      "Jade.Dynasty.S04E05.2026.2160p.WEB-DL.H265.AAC-Group.mkv",
			isMedia:   true,
			mediaType: model.MediaTypeTV,
			title:     "Jade Dynasty",
			year:      "2026",
			season:    4,
			episode:   5,
			res:       "2160p",
			edition:   "WEB-DL",
		},
		{
			name:      "Fansub anime dashed episode",
			file:      "[LoliHouse] Sousou no Frieren - 01 [WebRip 1080p HEVC-10bit AAC].mkv",
			isMedia:   true,
			mediaType: model.MediaTypeAnime,
			title:     "Sousou no Frieren",
			season:    1,
			episode:   1,
			res:       "1080p",
			edition:   "WEBRip",
		},
		{
			name:      "Fansub anime bracketed episode",
			file:      "[ANi] 葬送的芙莉莲 [12][1080P][WEB-DL].mp4",
			isMedia:   true,
			mediaType: model.MediaTypeAnime,
			title:     "葬送的芙莉莲",
			season:    1,
			episode:   12,
			res:       "1080p",
			edition:   "WEB-DL",
		},
		{
			name:      "Chinese season and episode",
			file:      "诛仙.第四季.第05集.4K.mkv",
			isMedia:   true,
			mediaType: model.MediaTypeTV,
			title:     "诛仙",
			season:    4,
			episode:   5,
			res:       "2160p",
		},
		{
			name:      "Bilingual movie REMUX",
			file:      "流浪地球2.The.Wandering.Earth.II.2023.2160p.BluRay.REMUX.mkv",
			isMedia:   true,
			mediaType: model.MediaTypeMovie,
			title:     "流浪地球2",
			engTitle:  "The Wandering Earth II",
			year:      "2023",
			res:       "2160p",
			edition:   "REMUX",
		},
		{
			name:      "Title containing futuristic year",
			file:      "Blade.Runner.2049.2017.2160p.UHD.BluRay.mkv",
			isMedia:   true,
			mediaType: model.MediaTypeMovie,
			title:     "Blade Runner 2049",
			year:      "2017",
			res:       "2160p",
			edition:   "BluRay",
		},
		{
			name:      "Numeric episode resolved from parent dir",
			file:      "05.mkv",
			parent:    "诛仙 (2022) Season 4",
			isMedia:   true,
			mediaType: model.MediaTypeTV,
			title:     "诛仙",
			year:      "2022",
			season:    4,
			episode:   5,
		},
		{name: "Sample rejected", file: "Movie.2024.SAMPLE.1080p.mkv", isMedia: false},
		{name: "Trailer rejected", file: "Oppenheimer.2023.Trailer.1080p.mp4", isMedia: false},
		{name: "NCOP rejected", file: "Anime.NCOP01.1080p.mkv", isMedia: false},
		{name: "Text file rejected", file: "readme.txt", isMedia: false},
		{name: "Generic unit filename rejected", file: "Unit_01_ake.mp4", isMedia: false},
		{name: "Educational dir rejected", file: "01.mp4", parent: "课程", isMedia: false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := ParseFilename(tc.file, tc.parent)
			if got.IsMedia != tc.isMedia {
				t.Fatalf("IsMedia = %v, want %v (reason=%q)", got.IsMedia, tc.isMedia, got.Reason)
			}
			if !tc.isMedia {
				return
			}
			if got.MediaType != tc.mediaType {
				t.Errorf("MediaType = %q, want %q", got.MediaType, tc.mediaType)
			}
			if got.Title != tc.title {
				t.Errorf("Title = %q, want %q", got.Title, tc.title)
			}
			if tc.engTitle != "" && got.EnglishTitle != tc.engTitle {
				t.Errorf("EnglishTitle = %q, want %q", got.EnglishTitle, tc.engTitle)
			}
			if got.Year != tc.year {
				t.Errorf("Year = %q, want %q", got.Year, tc.year)
			}
			if got.Season != tc.season || got.Episode != tc.episode {
				t.Errorf("S%02dE%02d, want S%02dE%02d", got.Season, got.Episode, tc.season, tc.episode)
			}
			if tc.res != "" && got.Resolution != tc.res {
				t.Errorf("Resolution = %q, want %q", got.Resolution, tc.res)
			}
			if tc.edition != "" && got.Edition != tc.edition {
				t.Errorf("Edition = %q, want %q", got.Edition, tc.edition)
			}
		})
	}
}

func TestNormalizeAPIURL(t *testing.T) {
	tests := map[string]string{
		"":                                                         "https://api.openai.com/v1",
		"https://api.openai.com":                                   "https://api.openai.com/v1",
		"https://api.openai.com/v1/":                               "https://api.openai.com/v1",
		"https://opencode.ai/inference/openai/v1/chat/completions": "https://opencode.ai/inference/openai/v1",
		"http://127.0.0.1:8080/proxy/":                             "http://127.0.0.1:8080/proxy/v1",
		"https://open.bigmodel.cn/api/paas/v4":                     "https://open.bigmodel.cn/api/paas/v4",
		"https://open.bigmodel.cn/api/paas/v4/chat/completions":    "https://open.bigmodel.cn/api/paas/v4",
		"https://ark.cn-beijing.volces.com/api/v3":                 "https://ark.cn-beijing.volces.com/api/v3",
		"https://generativelanguage.googleapis.com/v1beta/openai":  "https://generativelanguage.googleapis.com/v1beta/openai",
		"https://generativelanguage.googleapis.com/v1beta/openai/chat/completions": "https://generativelanguage.googleapis.com/v1beta/openai",
	}
	for in, want := range tests {
		if got := NormalizeAPIURL(in); got != want {
			t.Errorf("NormalizeAPIURL(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestAnalyzerOpenAIPrivacyCacheAndEmbyReuse(t *testing.T) {
	var aiCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/chat/completions" {
			t.Errorf("unexpected path: %s", r.URL.Path)
		}
		if r.Header.Get("Authorization") != "Bearer sk-secret-token" {
			t.Errorf("missing/wrong auth header: %q", r.Header.Get("Authorization"))
		}
		bodyBytes, _ := io.ReadAll(r.Body)
		bodyStr := string(bodyBytes)

		var reqPayload struct {
			MaxTokens int `json:"max_tokens"`
			Messages  []struct {
				Role    string `json:"role"`
				Content string `json:"content"`
			} `json:"messages"`
		}
		if err := json.Unmarshal(bodyBytes, &reqPayload); err != nil {
			t.Errorf("unmarshal AI request body: %v", err)
		}
		if reqPayload.MaxTokens < 2048 {
			t.Errorf("expected max_tokens >= 2048 for reasoning models, got %d", reqPayload.MaxTokens)
		}
		if len(reqPayload.Messages) < 2 || reqPayload.Messages[1].Role != "user" {
			t.Errorf("expected system + user messages, got %+v", reqPayload.Messages)
		} else if !strings.Contains(reqPayload.Messages[1].Content, "Return ONLY a single valid JSON object") {
			t.Errorf("expected user message to include schema instructions for gateways that drop system role")
		}

		// Privacy assertions: full paths and API key must NEVER appear in prompt payload.
		if strings.Contains(bodyStr, "/secret/nas/downloads") {
			t.Errorf("privacy violation: full path leaked in AI payload: %s", bodyStr)
		}
		if strings.Contains(bodyStr, "sk-secret-token") {
			t.Errorf("privacy violation: API key leaked in AI payload")
		}
		if strings.Contains(bodyStr, "/media/anime/国漫/诛仙 (2022)") {
			t.Errorf("privacy violation: full Emby path leaked in AI payload")
		}
		if !strings.Contains(bodyStr, "诛仙 (2022)") {
			t.Errorf("expected Emby folder name candidate in AI payload: %s", bodyStr)
		}

		aiCalls.Add(1)
		// Return markdown-fenced JSON to verify resilient JSON extraction.
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{
				{
					"message": map[string]any{
						"content": "```json\n{\"is_media\":true,\"media_type\":\"anime\",\"title\":\"诛仙\",\"english_title\":\"Jade Dynasty\",\"year\":\"2022\",\"season\":4,\"episode\":5,\"secondary_category\":\"国漫\",\"matched_emby_dir\":\"诛仙 (2022)\",\"confidence\":0.96,\"reason\":\"Jade Dynasty maps to existing Emby anime 诛仙 (2022)\"}\n```",
					},
				},
			},
		})
	}))
	defer srv.Close()

	mgr, st := newTestAIConfig(t, true, srv.URL+"/v1/chat/completions", "sk-secret-token", "", "")
	analyzer := NewAnalyzer(mgr, st, WithHTTPClient(srv.Client()))

	embyItems := []model.EmbyItem{
		{
			ID:       "ser-1",
			Name:     "诛仙",
			ItemType: "Series",
			Year:     "2022",
			TMDBID:   "206484",
			Path:     "/media/anime/国漫/诛仙 (2022)",
		},
	}
	subs := []model.Subscription{
		{
			ID:            1,
			Title:         "诛仙",
			Year:          "2022",
			MediaType:     model.MediaTypeAnime,
			TMDBID:        "206484",
			Season:        4,
			TotalEpisodes: 26,
			State:         "active",
		},
	}

	// Pass full paths deliberately to prove analyzer strips them before sending to AI.
	res1, usedAI1, err := analyzer.Analyze(
		context.Background(),
		"/secret/nas/downloads/Jade.Dynasty.S04E05.2026.2160p.WEB-DL.mkv",
		"/secret/nas/downloads/Jade.Dynasty.S04",
		embyItems,
		subs,
	)
	if err != nil {
		t.Fatalf("Analyze first call: %v", err)
	}
	if !usedAI1 || !res1.UsedAI {
		t.Fatalf("expected usedAI=true")
	}
	if res1.Title != "诛仙" || res1.Year != "2022" || res1.MediaType != model.MediaTypeAnime {
		t.Fatalf("unexpected AI analysis result: %+v", res1)
	}
	if res1.MatchedEmbyDir != "诛仙 (2022)" || res1.TMDBID != "206484" || res1.SecondaryCategory != "国漫" {
		t.Fatalf("expected Emby dir reuse & TMDB match: %+v", res1)
	}
	if res1.Season != 4 || res1.Episode != 5 {
		t.Fatalf("expected S04E05, got S%02dE%02d", res1.Season, res1.Episode)
	}

	// Second identical call must hit SQLite cache — zero additional HTTP requests!
	res2, usedAI2, err := analyzer.Analyze(
		context.Background(),
		"Jade.Dynasty.S04E05.2026.2160p.WEB-DL.mkv",
		"Jade.Dynasty.S04",
		embyItems,
		subs,
	)
	if err != nil || !usedAI2 || res2.Title != "诛仙" {
		t.Fatalf("cached Analyze failed: res=%+v usedAI=%v err=%v", res2, usedAI2, err)
	}
	if aiCalls.Load() != 1 {
		t.Fatalf("expected exactly 1 OpenAI HTTP call (second from SQLite cache), got %d", aiCalls.Load())
	}
}

func TestAnalyzerSafetyGuardsAndNoOverwriteSeasonEpisode(t *testing.T) {
	t.Run("reject path traversal title and preserve local parse", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"choices": []map[string]any{
					{"message": map[string]any{"content": `{"is_media":true,"media_type":"tv","title":"../../etc/passwd","year":"2022","season":4,"episode":5}`}},
				},
			})
		}))
		defer srv.Close()

		mgr, st := newTestAIConfig(t, true, srv.URL, "k", "", "")
		an := NewAnalyzer(mgr, st, WithHTTPClient(srv.Client()))

		res, usedAI, err := an.Analyze(context.Background(), "Jade.Dynasty.S04E05.2026.mkv", "", nil, nil)
		if err == nil {
			t.Fatalf("expected validation error for path traversal title")
		}
		if usedAI {
			t.Fatalf("expected usedAI=false for rejected output")
		}
		if res.Title != "Jade Dynasty" {
			t.Fatalf("expected safe local title preserved, got %q", res.Title)
		}
	})

	t.Run("reject invalid year", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"choices": []map[string]any{
					{"message": map[string]any{"content": `{"is_media":true,"media_type":"movie","title":"TestMovie","year":"99999"}`}},
				},
			})
		}))
		defer srv.Close()

		mgr, st := newTestAIConfig(t, true, srv.URL, "k", "", "")
		an := NewAnalyzer(mgr, st, WithHTTPClient(srv.Client()))

		res, usedAI, err := an.Analyze(context.Background(), "TestMovie.2024.1080p.mkv", "", nil, nil)
		if err == nil || usedAI {
			t.Fatalf("expected invalid year rejected, got usedAI=%v err=%v", usedAI, err)
		}
		if res.Year != "2024" {
			t.Fatalf("expected local year 2024 preserved, got %q", res.Year)
		}
	})

	t.Run("never overwrite explicit filename season/episode with conflicting AI guess", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"choices": []map[string]any{
					{"message": map[string]any{"content": `{"is_media":true,"media_type":"anime","title":"诛仙","year":"2022","season":1,"episode":99,"secondary_category":"国漫"}`}},
				},
			})
		}))
		defer srv.Close()

		mgr, st := newTestAIConfig(t, true, srv.URL, "k", "", "")
		an := NewAnalyzer(mgr, st, WithHTTPClient(srv.Client()))

		res, usedAI, err := an.Analyze(context.Background(), "Jade.Dynasty.S04E05.2026.2160p.mkv", "", nil, nil)
		if err != nil || !usedAI {
			t.Fatalf("unexpected error: usedAI=%v err=%v", usedAI, err)
		}
		if res.Title != "诛仙" || res.Year != "2022" {
			t.Fatalf("expected AI canonical title/year adopted: %+v", res)
		}
		if res.Season != 4 || res.Episode != 5 {
			t.Fatalf("explicit filename S04E05 was overwritten to S%02dE%02d!", res.Season, res.Episode)
		}
	})
}

func TestAnalyzerRetryAndAuthNoRetry(t *testing.T) {
	t.Run("401 never retried", func(t *testing.T) {
		var calls atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			calls.Add(1)
			http.Error(w, "invalid api key", http.StatusUnauthorized)
		}))
		defer srv.Close()

		mgr, st := newTestAIConfig(t, true, srv.URL, "bad-key", "", "")
		an := NewAnalyzer(mgr, st, WithHTTPClient(srv.Client()))
		_, usedAI, err := an.Analyze(context.Background(), "SomeMovie.2024.1080p.mkv", "", nil, nil)
		if err == nil || usedAI {
			t.Fatalf("expected auth error, got usedAI=%v err=%v", usedAI, err)
		}
		if calls.Load() != 1 {
			t.Fatalf("401 must NEVER be retried, got %d calls", calls.Load())
		}
	})

	t.Run("500 retried once and succeeds", func(t *testing.T) {
		var calls atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			n := calls.Add(1)
			if n == 1 {
				http.Error(w, "server busy", http.StatusInternalServerError)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"choices": []map[string]any{
					{"message": map[string]any{"content": `{"is_media":true,"media_type":"movie","title":"奥本海默","english_title":"Oppenheimer","year":"2023","secondary_category":"外语电影"}`}},
				},
			})
		}))
		defer srv.Close()

		mgr, st := newTestAIConfig(t, true, srv.URL, "ok-key", "", "")
		an := NewAnalyzer(mgr, st, WithHTTPClient(srv.Client()))
		res, usedAI, err := an.Analyze(context.Background(), "Oppenheimer.2023.2160p.BluRay.mkv", "", nil, nil)
		if err != nil || !usedAI {
			t.Fatalf("expected retry success, got usedAI=%v err=%v", usedAI, err)
		}
		if calls.Load() != 2 || res.Title != "奥本海默" {
			t.Fatalf("expected 2 attempts and 奥本海默, got calls=%d title=%q", calls.Load(), res.Title)
		}
	})
}

func TestTMDBVerificationAndAnimeClassification(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/3/search/tv":
			q := r.URL.Query().Get("query")
			if q == "Jade Dynasty" || q == "诛仙" {
				_ = json.NewEncoder(w).Encode(map[string]any{
					"results": []map[string]any{
						{
							"id":                206484,
							"name":              "诛仙",
							"original_name":     "Jade Dynasty",
							"first_air_date":    "2022-08-02",
							"genre_ids":         []int{16, 10759},
							"origin_country":    []string{"CN"},
							"original_language": "zh",
							"popularity":        88.5,
						},
					},
				})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"results": []map[string]any{
					{
						"id":                206484,
						"name":              "诛仙",
						"original_name":     "Jade Dynasty",
						"first_air_date":    "2022-08-02",
						"genre_ids":         []int{16},
						"origin_country":    []string{"CN"},
						"original_language": "zh",
					},
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	mgr, st := newTestAIConfig(t, false, "", "", srv.URL, "tmdb-key")
	an := NewAnalyzer(mgr, st, WithHTTPClient(srv.Client()))

	// TMDB enriches TV with genre 16 -> MediaTypeAnime + 国漫 + first_air_year 2022
	res, usedAI, err := an.Analyze(context.Background(), "Jade.Dynasty.S04E05.2026.2160p.mkv", "", nil, nil)
	if err != nil || usedAI {
		t.Fatalf("unexpected err=%v usedAI=%v", err, usedAI)
	}
	if res.MediaType != model.MediaTypeAnime || res.Title != "诛仙" || res.Year != "2022" || res.TMDBID != "206484" || res.SecondaryCategory != "国漫" {
		t.Fatalf("unexpected TMDB-enriched result: %+v", res)
	}

	// Unrelated short query "Dynasty" must NOT falsely verify against "Jade Dynasty"
	tc := NewTMDBClient(mgr, srv.Client())
	info, err := tc.SearchAndVerify(context.Background(), "Dynasty", "2022", model.MediaTypeTV)
	if err != nil {
		t.Fatalf("SearchAndVerify: %v", err)
	}
	if info != nil {
		t.Fatalf("expected nil for non-matching query 'Dynasty', got %+v", info)
	}
}

func TestAnalyzerNonMediaShortCircuitAndCaching(t *testing.T) {
	var aiCalls atomic.Int32
	var tmdbCalls atomic.Int32

	aiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		aiCalls.Add(1)
		// LLM marks as non-media with empty title!
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{
				{"message": map[string]any{"content": `{"is_media":false,"title":"","reason":"personal home recording"}`}},
			},
		})
	}))
	defer aiSrv.Close()

	tmdbSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tmdbCalls.Add(1)
		_ = json.NewEncoder(w).Encode(map[string]any{"results": []any{}})
	}))
	defer tmdbSrv.Close()

	mgr, st := newTestAIConfig(t, true, aiSrv.URL, "k", tmdbSrv.URL, "tmdb-k")
	an := NewAnalyzer(mgr, st, WithHTTPClient(aiSrv.Client()))

	// First call: AI returns is_media:false with empty title -> immediate return, no TMDB call
	res1, used1, err := an.Analyze(context.Background(), "FamilyVacation2024.mkv", "", nil, nil)
	if err != nil {
		t.Fatalf("Analyze non-media failed: %v", err)
	}
	if !used1 || res1.IsMedia {
		t.Fatalf("expected usedAI=true IsMedia=false, got used=%v res=%+v", used1, res1)
	}
	if tmdbCalls.Load() != 0 {
		t.Fatalf("expected 0 TMDB calls for non-media AI result, got %d", tmdbCalls.Load())
	}

	// Second call: must hit SQLite cache for is_media:false (no extra AI call)
	res2, used2, err := an.Analyze(context.Background(), "FamilyVacation2024.mkv", "", nil, nil)
	if err != nil || !used2 || res2.IsMedia {
		t.Fatalf("cached non-media failed: used=%v res=%+v err=%v", used2, res2, err)
	}
	if aiCalls.Load() != 1 {
		t.Fatalf("expected 1 AI HTTP call (second cached), got %d", aiCalls.Load())
	}
}

func TestAnalyzerHTTP400RetriesWithoutResponseFormat(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := calls.Add(1)
		body, _ := io.ReadAll(r.Body)
		if n == 1 {
			if !strings.Contains(string(body), `"response_format"`) {
				t.Errorf("expected response_format on first attempt")
			}
			http.Error(w, "response_format not supported", http.StatusBadRequest)
			return
		}
		if strings.Contains(string(body), `"response_format"`) {
			t.Errorf("expected response_format omitted on retry after HTTP 400")
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{
				{"message": map[string]any{"content": `{"is_media":true,"media_type":"movie","title":"星际穿越","year":"2014"}`}},
			},
		})
	}))
	defer srv.Close()

	mgr, st := newTestAIConfig(t, true, srv.URL, "k", "", "")
	an := NewAnalyzer(mgr, st, WithHTTPClient(srv.Client()))

	res, used, err := an.Analyze(context.Background(), "Interstellar.2014.1080p.mkv", "", nil, nil)
	if err != nil || !used || res.Title != "星际穿越" {
		t.Fatalf("expected HTTP 400 fallback success, got used=%v res=%+v err=%v", used, res, err)
	}
	if calls.Load() != 2 {
		t.Fatalf("expected 2 calls (initial 400 + retry without response_format), got %d", calls.Load())
	}
}

func TestParserAnimeMovieSxxEPxxEmbyTypeGuardAndRuneTruncation(t *testing.T) {
	// AI-3: Standalone anime movie stays MediaTypeMovie with secondary category "动画电影"
	mov := ParseFilename("Your.Name.2016.1080p.BluRay.mkv", "动画")
	if !mov.IsMedia || mov.MediaType != model.MediaTypeMovie || mov.SecondaryCategory != "动画电影" {
		t.Fatalf("AI-3: expected anime movie classified as movie/动画电影, got %+v", mov)
	}

	// AI-5: S01EP05 and S02EP03-EP04 support
	ep := ParseFilename("Show.Name.S01EP05.1080p.WEB-DL.mkv", "")
	if !ep.IsMedia || ep.MediaType != model.MediaTypeTV || ep.Title != "Show Name" || ep.Season != 1 || ep.Episode != 5 {
		t.Fatalf("AI-5: S01EP05 parse mismatch: %+v", ep)
	}
	epRange := ParseFilename("Show.Name.S02EP03-EP04.1080p.mkv", "")
	if epRange.Season != 2 || epRange.Episode != 3 || epRange.EndEpisode != 4 {
		t.Fatalf("AI-5: S02EP03-EP04 parse mismatch: %+v", epRange)
	}

	// AI-5: mergeAIResult checks embyTypeMatches before accepting MatchedEmbyDir
	res := model.AIAnalysisResult{
		IsMedia:   true,
		MediaType: model.MediaTypeTV,
		Title:     "Dune",
		Season:    1,
		Episode:   1,
	}
	embyCtx := []model.EmbyItem{
		{ID: "mov-1", Name: "Dune", ItemType: "Movie", Year: "2021", TMDBID: "438631", Path: "/media/movies/Dune (2021)/Dune (2021).mkv"},
	}
	mergeAIResult(&res, &validatedAIOutput{
		Title:          "Dune",
		MediaType:      model.MediaTypeTV,
		MatchedEmbyDir: "Dune (2021)",
	}, parseDetails{result: res, explicitSeason: true, explicitEpisode: true}, embyCtx)
	if res.MatchedEmbyDir != "" || res.TMDBID != "" {
		t.Fatalf("AI-5: TV episode must NOT match Movie Emby item in mergeAIResult, got dir=%q tmdb=%q", res.MatchedEmbyDir, res.TMDBID)
	}

	// AI-5: sanitizePrivacyName truncates by []rune without splitting multi-byte UTF-8
	longCN := strings.Repeat("中", 350) + ".mkv"
	sanitized := sanitizePrivacyName(longCN)
	if !utf8.ValidString(sanitized) {
		t.Fatalf("AI-5: sanitized string has invalid UTF-8")
	}
	if len([]rune(sanitized)) != 300 {
		t.Fatalf("AI-5: expected 300 runes, got %d", len([]rune(sanitized)))
	}
}

func TestAIAndTMDBHTTPClientCachingAndTMDBSecretScrubbing(t *testing.T) {
	mgr, st := newTestAIConfig(t, false, "", "", "", "")
	an := NewAnalyzer(mgr, st)

	// AI-4: OpenAI client cached by (proxy, timeout)
	c1 := an.openAIClient(config.AIConfig{Proxy: "http://127.0.0.1:18080", TimeoutSeconds: 10})
	c2 := an.openAIClient(config.AIConfig{Proxy: "http://127.0.0.1:18080", TimeoutSeconds: 10})
	if c1 != c2 {
		t.Fatal("expected Analyzer.openAIClient to reuse cached http.Client for identical (proxy, timeout)")
	}
	c3 := an.openAIClient(config.AIConfig{Proxy: "http://127.0.0.1:18081", TimeoutSeconds: 10})
	if c3 == c1 {
		t.Fatal("expected Analyzer.openAIClient to replace client when proxy changes")
	}

	// AI-4: TMDB client cached by (proxy, timeout) & concurrent safe under -race
	tc := NewTMDBClient(mgr, nil)
	t1 := tc.clientFor(config.TMDBConfig{Proxy: "http://127.0.0.1:18080", TimeoutSeconds: 15})
	t2 := tc.clientFor(config.TMDBConfig{Proxy: "http://127.0.0.1:18080", TimeoutSeconds: 15})
	if t1 != t2 {
		t.Fatal("expected TMDBClient.clientFor to reuse cached http.Client")
	}
	t3 := tc.clientFor(config.TMDBConfig{Proxy: "http://127.0.0.1:18080", TimeoutSeconds: 25})
	if t3 == t1 {
		t.Fatal("expected TMDBClient.clientFor to replace client when timeout changes")
	}

	var wg sync.WaitGroup
	for i := 0; i < 12; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			timeout := 10 + (idx % 2)
			if an.openAIClient(config.AIConfig{TimeoutSeconds: timeout}) == nil {
				t.Errorf("nil AI client")
			}
			if tc.clientFor(config.TMDBConfig{TimeoutSeconds: timeout}) == nil {
				t.Errorf("nil TMDB client")
			}
		}(i)
	}
	wg.Wait()

	// AI-4 / EMB-1: TMDB api_key must NEVER leak in *url.Error
	closedSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	closedURL := closedSrv.URL
	closedSrv.Close()

	secretKey := "tmdb-super-secret+key/999"
	mgr2, _ := newTestAIConfig(t, false, "", "", closedURL, secretKey)
	tc2 := NewTMDBClient(mgr2, closedSrv.Client())
	_, err := tc2.SearchAndVerify(context.Background(), "Oppenheimer", "2023", model.MediaTypeMovie)
	if err == nil {
		t.Fatal("expected error against closed TMDB server")
	}
	errStr := err.Error()
	if strings.Contains(errStr, secretKey) || strings.Contains(errStr, url.QueryEscape(secretKey)) {
		t.Fatalf("TMDB api_key leaked in error: %s", errStr)
	}
	if !strings.Contains(errStr, "api_key=***") {
		t.Fatalf("expected api_key=*** redaction in TMDB error, got: %s", errStr)
	}
}

func naiveSelectTopEmbyFolders(parsed model.AIAnalysisResult, items []model.EmbyItem, limit int) []string {
	type sf struct {
		name  string
		score float64
	}
	isMovie := parsed.MediaType == model.MediaTypeMovie
	seen := make(map[string]struct{})
	var scored []sf
	for _, it := range items {
		folder := EmbyItemFolderName(it)
		if folder == "" || !isSafeSingleSegment(folder) {
			continue
		}
		if _, ok := seen[folder]; ok {
			continue
		}
		seen[folder] = struct{}{}
		score := maxTitleSimilarity(parsed.Title, it.Name, it.OrigTitle, folder)
		if parsed.EnglishTitle != "" {
			if s2 := maxTitleSimilarity(parsed.EnglishTitle, it.Name, it.OrigTitle, folder); s2 > score {
				score = s2
			}
		}
		if embyTypeMatches(isMovie, it.ItemType) {
			score += 0.15
		}
		if parsed.Year != "" && it.Year == parsed.Year {
			score += 0.10
		}
		scored = append(scored, sf{name: folder, score: score})
	}
	sort.Slice(scored, func(i, j int) bool {
		if scored[i].score != scored[j].score {
			return scored[i].score > scored[j].score
		}
		return scored[i].name < scored[j].name
	})
	if len(scored) > limit {
		scored = scored[:limit]
	}
	out := make([]string, len(scored))
	for i, s := range scored {
		out[i] = s.name
	}
	return out
}

func TestEmbyIndexAnalyzeWithIndexAndSelectTopFolders(t *testing.T) {
	items := []model.EmbyItem{
		{ID: "m1", Name: "沙丘", OrigTitle: "Dune", ItemType: "Movie", Year: "1984", TMDBID: "841", Path: "/movies/Dune (1984)/Dune (1984).mkv"},
		{ID: "m2", Name: "沙丘", OrigTitle: "Dune", ItemType: "Movie", Year: "2021", TMDBID: "438631", Path: "/movies/沙丘 (2021)/沙丘 (2021).mkv"},
		{ID: "s1", Name: "诛仙", OrigTitle: "Jade Dynasty", ItemType: "Series", Year: "2022", TMDBID: "206484", Path: "/anime/诛仙 (2022)"},
		{ID: "s2", Name: "凡人修仙传", OrigTitle: "A Record of a Mortal's Journey to Immortality", ItemType: "Series", Year: "2020", TMDBID: "106449", Path: "/anime/凡人修仙传 (2020)"},
		{ID: "s3", Name: "仙逆", OrigTitle: "Renegade Immortal", ItemType: "Series", Year: "2023", TMDBID: "235758", Path: "/anime/仙逆 (2023)"},
	}
	for i := 0; i < 200; i++ {
		items = append(items, model.EmbyItem{
			ID:        fmt.Sprintf("extra-%d", i),
			Name:      fmt.Sprintf("测试影片%03d", i),
			OrigTitle: fmt.Sprintf("Sample Title %03d", i),
			ItemType:  "Movie",
			Year:      fmt.Sprintf("%d", 1990+(i%35)),
			Path:      fmt.Sprintf("/movies/测试影片%03d (%d)/file.mkv", i, 1990+(i%35)),
		})
	}

	idx := BuildEmbyIndex(items)
	mgr, st := newTestAIConfig(t, false, "", "", "", "")
	an := NewAnalyzer(mgr, st)

	// O(1) exact title + year disambiguation via AnalyzeWithIndex
	resMovie, err := an.AnalyzeWithIndex(context.Background(), "Dune.2021.2160p.BluRay.mkv", "", idx, nil)
	if err != nil {
		t.Fatalf("AnalyzeWithIndex movie: %v", err)
	}
	if resMovie.MatchedEmbyDir != "沙丘 (2021)" || resMovie.TMDBID != "438631" || resMovie.Title != "沙丘" {
		t.Fatalf("unexpected EmbyIndex movie match: %+v", resMovie)
	}

	// O(1) series match by English OriginalTitle
	resSeries, err := an.AnalyzeWithIndex(context.Background(), "Jade.Dynasty.S04E05.2026.2160p.mkv", "", idx, nil)
	if err != nil {
		t.Fatalf("AnalyzeWithIndex series: %v", err)
	}
	if resSeries.MatchedEmbyDir != "诛仙 (2022)" || resSeries.TMDBID != "206484" || resSeries.Title != "诛仙" || resSeries.Year != "2022" {
		t.Fatalf("unexpected EmbyIndex series match: %+v", resSeries)
	}

	// Nil index safety
	resNil, err := an.AnalyzeWithIndex(context.Background(), "Oppenheimer.2023.1080p.mkv", "", nil, nil)
	if err != nil || !resNil.IsMedia || resNil.Title != "Oppenheimer" {
		t.Fatalf("nil EmbyIndex failed: res=%+v err=%v", resNil, err)
	}

	// Verify fast selectTopEmbyFoldersFromIndex matches naive full-scan reference identically
	queries := []model.AIAnalysisResult{
		{Title: "Jade Dynasty", MediaType: model.MediaTypeAnime, Year: "2022"},
		{Title: "沙丘", EnglishTitle: "Dune", MediaType: model.MediaTypeMovie, Year: "2021"},
		{Title: "仙逆传", MediaType: model.MediaTypeTV, Year: "2023"},
		{Title: "Completely Unrelated XYZ", MediaType: model.MediaTypeMovie, Year: "2025"},
		{Title: "测试影片042", MediaType: model.MediaTypeMovie, Year: "2000"},
	}
	for _, q := range queries {
		got := selectTopEmbyFoldersFromIndex(q, idx, maxCandidateContext)
		want := naiveSelectTopEmbyFolders(q, items, maxCandidateContext)
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("selectTopEmbyFoldersFromIndex mismatch for %+v:\ngot:  %v\nwant: %v", q, got, want)
		}
	}
}

func TestSeriesStemCacheReusesIdentityAcrossEpisodes(t *testing.T) {
	var aiCalls atomic.Int32
	var tmdbCalls atomic.Int32

	aiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		aiCalls.Add(1)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{
				{
					"message": map[string]any{
						"content": `{"is_media":true,"media_type":"anime","title":"诛仙","english_title":"Jade Dynasty","year":"2022","secondary_category":"国漫","confidence":0.95,"reason":"canonical title"}`,
					},
				},
			},
		})
	}))
	defer aiSrv.Close()

	tmdbSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tmdbCalls.Add(1)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"results": []map[string]any{
				{
					"id":                206484,
					"name":              "诛仙",
					"original_name":     "Jade Dynasty",
					"first_air_date":    "2022-08-02",
					"genre_ids":         []int{16, 10759},
					"origin_country":    []string{"CN"},
					"original_language": "zh",
					"popularity":        90.0,
				},
			},
		})
	}))
	defer tmdbSrv.Close()

	mgr, st := newTestAIConfig(t, true, aiSrv.URL, "k", tmdbSrv.URL, "tmdb-k")
	an := NewAnalyzer(mgr, st, WithHTTPClient(aiSrv.Client()))
	idx := BuildEmbyIndex([]model.EmbyItem{
		{ID: "ser-1", Name: "诛仙", ItemType: "Series", Year: "2022", TMDBID: "206484", Path: "/anime/诛仙 (2022)"},
	})

	episodes := []struct {
		file       string
		wantEp     int
		wantEndEp  int
		wantRes    string
		wantEd     string
	}{
		{"Jade.Dynasty.S04E01.2026.2160p.WEB-DL.mkv", 1, 0, "2160p", "WEB-DL"},
		{"Jade.Dynasty.S04E02.2026.1080p.BluRay.mkv", 2, 0, "1080p", "BluRay"},
		{"Jade.Dynasty.S04E03.2026.2160p.WEB-DL.mkv", 3, 0, "2160p", "WEB-DL"},
		{"Jade.Dynasty.S04E04-E05.2026.1080p.WEBRip.mkv", 4, 5, "1080p", "WEBRip"},
	}

	for _, ep := range episodes {
		res, err := an.AnalyzeWithIndex(context.Background(), ep.file, "/downloads/Jade.Dynasty.S04", idx, nil)
		if err != nil {
			t.Fatalf("AnalyzeWithIndex(%s): %v", ep.file, err)
		}
		if res.Title != "诛仙" || res.Year != "2022" || res.MediaType != model.MediaTypeAnime || res.SecondaryCategory != "国漫" || res.TMDBID != "206484" {
			t.Fatalf("unexpected series identity for %s: %+v", ep.file, res)
		}
		if res.MatchedEmbyDir != "诛仙 (2022)" {
			t.Fatalf("expected MatchedEmbyDir for %s, got %q", ep.file, res.MatchedEmbyDir)
		}
		if res.Season != 4 || res.Episode != ep.wantEp || res.EndEpisode != ep.wantEndEp {
			t.Fatalf("episode metadata mismatch for %s: got S%02dE%02d-%d, want S04E%02d-%d",
				ep.file, res.Season, res.Episode, res.EndEpisode, ep.wantEp, ep.wantEndEp)
		}
		if res.Resolution != ep.wantRes || res.Edition != ep.wantEd {
			t.Fatalf("per-file media tags lost for %s: got res=%q ed=%q, want res=%q ed=%q",
				ep.file, res.Resolution, res.Edition, ep.wantRes, ep.wantEd)
		}
		wantEpCode := fmt.Sprintf("S04E%02d", ep.wantEp)
		if !strings.Contains(res.SuggestedRelPath, wantEpCode) {
			t.Fatalf("SuggestedRelPath %q should contain %s", res.SuggestedRelPath, wantEpCode)
		}
	}

	if aiCalls.Load() != 1 {
		t.Fatalf("expected exactly 1 AI HTTP call across 4 episodes (series stem cache), got %d", aiCalls.Load())
	}
	if tmdbCalls.Load() != 0 {
		t.Fatalf("expected 0 TMDB calls when Emby+AI already populated TMDBID+Title+Year+SecondaryCategory, got %d", tmdbCalls.Load())
	}
}

func TestNeedsAISkipsHighConfSubscriptionAndSkipsRedundantTMDB(t *testing.T) {
	var aiCalls atomic.Int32
	var tmdbCalls atomic.Int32

	aiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		aiCalls.Add(1)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{
				{"message": map[string]any{"content": `{"is_media":true,"media_type":"anime","title":"诛仙","year":"2022"}`}},
			},
		})
	}))
	defer aiSrv.Close()

	tmdbSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tmdbCalls.Add(1)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"results": []map[string]any{
				{
					"id":                206484,
					"name":              "诛仙",
					"original_name":     "Jade Dynasty",
					"first_air_date":    "2022-08-02",
					"genre_ids":         []int{16},
					"origin_country":    []string{"CN"},
					"original_language": "zh",
				},
			},
		})
	}))
	defer tmdbSrv.Close()

	mgr, st := newTestAIConfig(t, true, aiSrv.URL, "k", tmdbSrv.URL, "tmdb-k")
	an := NewAnalyzer(mgr, st, WithHTTPClient(aiSrv.Client()))

	// Brand-new subscribed show NOT yet in Emby (MatchedEmbyDir == "").
	// High-confidence subscription with Year must NOT trigger OpenAI solely because MatchedEmbyDir is empty.
	subs := []model.Subscription{
		{
			ID:            1,
			Title:         "诛仙",
			OriginalTitle: "Jade Dynasty",
			Year:          "2022",
			MediaType:     model.MediaTypeAnime,
			TMDBID:        "206484",
			Season:        1,
			TotalEpisodes: 26,
			State:         "active",
		},
	}

	res, usedAI, err := an.Analyze(context.Background(), "诛仙.S01E01.2160p.WEB-DL.mkv", "", nil, subs)
	if err != nil {
		t.Fatalf("Analyze subscribed show: %v", err)
	}
	if usedAI || aiCalls.Load() != 0 {
		t.Fatalf("expected 0 OpenAI calls for high-confidence subscription match, got usedAI=%v calls=%d", usedAI, aiCalls.Load())
	}
	if res.Title != "诛仙" || res.Year != "2022" || res.TMDBID != "206484" || res.SecondaryCategory != "国漫" {
		t.Fatalf("unexpected result: %+v", res)
	}
}

func TestTMDBSearchCacheNegativeCacheSingleflightAndTransportPool(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		time.Sleep(35 * time.Millisecond)
		q := r.URL.Query().Get("query")
		if q == "Oppenheimer" {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"results": []map[string]any{
					{
						"id":                872585,
						"title":             "奥本海默",
						"original_title":    "Oppenheimer",
						"release_date":      "2023-07-19",
						"genre_ids":         []int{18, 36},
						"origin_country":    []string{"US"},
						"original_language": "en",
						"popularity":        120.0,
					},
				},
			})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"results": []any{}})
	}))
	defer srv.Close()

	mgr, st := newTestAIConfig(t, false, "", "", srv.URL, "tmdb-k")
	tc := NewTMDBClient(mgr, srv.Client())
	tc.SetStore(st)

	// 1. Singleflight deduplication across 8 concurrent identical searches -> exactly 1 HTTP call!
	const workers = 8
	var wg sync.WaitGroup
	results := make([]*TMDBInfo, workers)
	errs := make([]error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			results[idx], errs[idx] = tc.SearchAndVerify(context.Background(), "Oppenheimer", "2023", model.MediaTypeMovie)
		}(i)
	}
	wg.Wait()
	if hits.Load() != 1 {
		t.Fatalf("expected exactly 1 TMDB HTTP call via singleflight, got %d", hits.Load())
	}
	for i := 0; i < workers; i++ {
		if errs[i] != nil || results[i] == nil || results[i].TMDBID != "872585" {
			t.Fatalf("worker %d failed: res=%+v err=%v", i, results[i], errs[i])
		}
	}

	// 2. Second TMDBClient instance sharing kv_cache gets positive hit with 0 HTTP calls!
	tc2 := NewTMDBClient(mgr, srv.Client())
	tc2.SetStore(st)
	info2, err := tc2.SearchAndVerify(context.Background(), "Oppenheimer", "2023", model.MediaTypeMovie)
	if err != nil || info2 == nil || info2.TMDBID != "872585" || hits.Load() != 1 {
		t.Fatalf("expected kv_cache positive hit with 0 extra calls: info=%+v err=%v hits=%d", info2, err, hits.Load())
	}

	// 3. Negative cache: miss is cached in memory and kv_cache (30m TTL) -> 0 extra calls!
	miss1, err := tc.SearchAndVerify(context.Background(), "NonExistentFilmXYZ", "2025", model.MediaTypeMovie)
	if err != nil || miss1 != nil || hits.Load() != 2 {
		t.Fatalf("expected first miss with 1 call: miss=%+v err=%v hits=%d", miss1, err, hits.Load())
	}
	miss2, err := tc.SearchAndVerify(context.Background(), "NonExistentFilmXYZ", "2025", model.MediaTypeMovie)
	if err != nil || miss2 != nil || hits.Load() != 2 {
		t.Fatalf("expected in-memory negative cache hit (0 extra calls): miss=%+v err=%v hits=%d", miss2, err, hits.Load())
	}
	miss3, err := tc2.SearchAndVerify(context.Background(), "NonExistentFilmXYZ", "2025", model.MediaTypeMovie)
	if err != nil || miss3 != nil || hits.Load() != 2 {
		t.Fatalf("expected kv_cache negative cache hit (0 extra calls): miss=%+v err=%v hits=%d", miss3, err, hits.Load())
	}

	// 4. Verify transport pooling on both Analyzer and TMDBClient
	an := NewAnalyzer(mgr, st)
	aiHC := an.openAIClient(config.AIConfig{TimeoutSeconds: 20})
	aiTr := aiHC.Transport.(*http.Transport)
	if aiTr.MaxIdleConns != 64 || aiTr.MaxIdleConnsPerHost != 16 || aiTr.IdleConnTimeout != 90*time.Second {
		t.Fatalf("unexpected Analyzer transport pool settings: %d/%d/%v", aiTr.MaxIdleConns, aiTr.MaxIdleConnsPerHost, aiTr.IdleConnTimeout)
	}
	tmdbPooled := NewTMDBClient(mgr, nil)
	tmdbHC := tmdbPooled.clientFor(config.TMDBConfig{TimeoutSeconds: 15})
	tmdbTr := tmdbHC.Transport.(*http.Transport)
	if tmdbTr.MaxIdleConns != 64 || tmdbTr.MaxIdleConnsPerHost != 16 || tmdbTr.IdleConnTimeout != 90*time.Second {
		t.Fatalf("unexpected TMDBClient transport pool settings: %d/%d/%v", tmdbTr.MaxIdleConns, tmdbTr.MaxIdleConnsPerHost, tmdbTr.IdleConnTimeout)
	}
}

func TestAnalyzerRemembersNoJSONResponseFormatAcrossCalls(t *testing.T) {
	var totalCalls atomic.Int32
	var badReqCalls atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		totalCalls.Add(1)
		body, _ := io.ReadAll(r.Body)
		bodyStr := string(body)
		if strings.Contains(bodyStr, `"response_format"`) {
			badReqCalls.Add(1)
			http.Error(w, "response_format unsupported", http.StatusBadRequest)
			return
		}
		if strings.Contains(bodyStr, "top_missing_series") {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"choices": []map[string]any{
					{"message": map[string]any{"content": `{"headline":"ok","narrative":"ok","recommendations":["r1"]}`}},
				},
			})
			return
		}
		title := "星际穿越"
		year := "2014"
		if strings.Contains(bodyStr, "Inception") {
			title = "盗梦空间"
			year = "2010"
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{
				{"message": map[string]any{"content": fmt.Sprintf(`{"is_media":true,"media_type":"movie","title":%q,"year":%q}`, title, year)}},
			},
		})
	}))
	defer srv.Close()

	mgr, st := newTestAIConfig(t, true, srv.URL, "k", "", "")
	an := NewAnalyzer(mgr, st, WithHTTPClient(srv.Client()))

	// Call 1: sends response_format -> 400 -> retries without -> 200 (2 HTTP calls, 1 bad request).
	res1, used1, err := an.Analyze(context.Background(), "Interstellar.2014.1080p.mkv", "", nil, nil)
	if err != nil || !used1 || res1.Title != "星际穿越" {
		t.Fatalf("first Analyze failed: res=%+v used=%v err=%v", res1, used1, err)
	}
	if totalCalls.Load() != 2 || badReqCalls.Load() != 1 {
		t.Fatalf("after first call expected total=2 badReq=1, got total=%d badReq=%d", totalCalls.Load(), badReqCalls.Load())
	}

	// Call 2 (different movie): remembers gateway rejects response_format -> 1 HTTP call, 0 new 400s!
	res2, used2, err := an.Analyze(context.Background(), "Inception.2010.1080p.mkv", "", nil, nil)
	if err != nil || !used2 || res2.Title != "盗梦空间" {
		t.Fatalf("second Analyze failed: res=%+v used=%v err=%v", res2, used2, err)
	}
	if totalCalls.Load() != 3 || badReqCalls.Load() != 1 {
		t.Fatalf("expected remembered noJSONResponseFormat (total=3, badReq=1), got total=%d badReq=%d", totalCalls.Load(), badReqCalls.Load())
	}

	// Call 3 (callChatJSON via GenerateAuditBriefing): also shares the remembered cache -> 0 new 400s!
	_, _, _, usedBrief, err := an.GenerateAuditBriefing(context.Background(), model.EmbyAuditSummary{TotalItems: 1}, nil, nil)
	if err != nil || !usedBrief {
		t.Fatalf("GenerateAuditBriefing failed: used=%v err=%v", usedBrief, err)
	}
	if totalCalls.Load() != 4 || badReqCalls.Load() != 1 {
		t.Fatalf("expected callChatJSON to share noJSONResponseFormat cache (total=4, badReq=1), got total=%d badReq=%d", totalCalls.Load(), badReqCalls.Load())
	}
}

func TestSubIndexAnalyzeWithIndexesAndLazyEmbyFuzzyInit(t *testing.T) {
	items := []model.EmbyItem{
		{ID: "s1", Name: "诛仙", OrigTitle: "Jade Dynasty", ItemType: "Series", Year: "2022", TMDBID: "206484", Path: "/anime/诛仙 (2022)"},
		{ID: "m1", Name: "沙丘", OrigTitle: "Dune", ItemType: "Movie", Year: "2021", TMDBID: "438631", Path: "/movies/沙丘 (2021)/沙丘 (2021).mkv"},
	}
	embyIdx := BuildEmbyIndex(items)
	// Fuzzy fields MUST remain uninitialized immediately after BuildEmbyIndex.
	if len(embyIdx.uniqueDirs) != 0 || embyIdx.fingerprint != "" {
		t.Fatalf("expected lazy EmbyIndex fuzzy fields uninitialized, got uniqueDirs=%d fp=%q", len(embyIdx.uniqueDirs), embyIdx.fingerprint)
	}

	subs := []model.Subscription{
		{ID: 1, Title: "凡人修仙传", OriginalTitle: "A Record of a Mortal's Journey to Immortality", SearchKeyword: "FanRen", Year: "2020", MediaType: model.MediaTypeAnime, TMDBID: "106449", Season: 1, TotalEpisodes: 120, State: "active"},
		{ID: 2, Title: "已暂停剧集", Year: "2019", MediaType: model.MediaTypeTV, State: "paused"},
		{ID: 3, Title: "重名剧", Year: "2020", MediaType: model.MediaTypeTV, TMDBID: "1001", State: "active"},
		{ID: 4, Title: "重名剧", Year: "2024", MediaType: model.MediaTypeTV, TMDBID: "1002", State: "active"},
	}
	subIdx := BuildSubIndex(subs)
	if len(subIdx.active) != 3 || subIdx.fingerprint == "" {
		t.Fatalf("unexpected SubIndex: active=%d fp=%q", len(subIdx.active), subIdx.fingerprint)
	}

	mgr, st := newTestAIConfig(t, false, "", "", "", "")
	an := NewAnalyzer(mgr, st)

	// Match active subscription via SearchKeyword using AnalyzeWithIndexes.
	resSub, err := an.AnalyzeWithIndexes(context.Background(), "FanRen.S01E15.2160p.WEB-DL.mkv", "", embyIdx, subIdx)
	if err != nil {
		t.Fatalf("AnalyzeWithIndexes sub: %v", err)
	}
	if resSub.Title != "凡人修仙传" || resSub.TMDBID != "106449" || resSub.MediaType != model.MediaTypeAnime {
		t.Fatalf("unexpected sub match: %+v", resSub)
	}

	// Ambiguous multi-identity subscriptions must NOT match.
	resAmb, err := an.AnalyzeWithIndexes(context.Background(), "重名剧.S01E01.1080p.mkv", "", embyIdx, subIdx)
	if err != nil {
		t.Fatalf("AnalyzeWithIndexes ambiguous: %v", err)
	}
	if resAmb.TMDBID != "" {
		t.Fatalf("ambiguous subscription should not match, got %+v", resAmb)
	}

	// Exact Emby match without OpenAI must STILL leave lazy fuzzy fields untouched!
	resEmby, err := an.AnalyzeWithIndexes(context.Background(), "Dune.2021.2160p.BluRay.mkv", "", embyIdx, subIdx)
	if err != nil || resEmby.MatchedEmbyDir != "沙丘 (2021)" {
		t.Fatalf("AnalyzeWithIndexes emby: res=%+v err=%v", resEmby, err)
	}
	if len(embyIdx.uniqueDirs) != 0 || embyIdx.fingerprint != "" {
		t.Fatalf("expected EmbyIndex fuzzy fields STILL uninitialized when OpenAI not called, got uniqueDirs=%d fp=%q", len(embyIdx.uniqueDirs), embyIdx.fingerprint)
	}

	// Concurrent fuzzy selection triggers sync.Once safely and produces identical hints.
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			folders := selectTopEmbyFoldersFromIndex(model.AIAnalysisResult{Title: "Jade Dynasty", MediaType: model.MediaTypeAnime}, embyIdx, 5)
			if len(folders) == 0 || folders[0] != "诛仙 (2022)" {
				t.Errorf("unexpected fuzzy folders: %v", folders)
			}
		}()
	}
	wg.Wait()
	if len(embyIdx.uniqueDirs) != 2 || embyIdx.fingerprint == "" {
		t.Fatalf("expected fuzzy fields initialized after selectTopEmbyFoldersFromIndex, got uniqueDirs=%d fp=%q", len(embyIdx.uniqueDirs), embyIdx.fingerprint)
	}

	// selectTopSubHintsFromIndex matches selectTopSubHints identically.
	q := model.AIAnalysisResult{Title: "凡人修仙", MediaType: model.MediaTypeAnime, Season: 1}
	gotHints := selectTopSubHintsFromIndex(q, subIdx, 5)
	wantHints := selectTopSubHints(q, subs, 5)
	if !reflect.DeepEqual(gotHints, wantHints) {
		t.Fatalf("selectTopSubHintsFromIndex mismatch: got=%+v want=%+v", gotHints, wantHints)
	}
}

func TestSystemPromptDeduplicationOpenAI429BackoffAndSingleflight(t *testing.T) {
	t.Run("system prompt deduplicated and 429 Retry-After respected", func(t *testing.T) {
		var calls atomic.Int32
		var gotSystem, gotUser string
		var mu sync.Mutex

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			n := calls.Add(1)
			raw, _ := io.ReadAll(r.Body)
			var payload struct {
				Messages []struct {
					Role    string `json:"role"`
					Content string `json:"content"`
				} `json:"messages"`
			}
			_ = json.Unmarshal(raw, &payload)
			mu.Lock()
			if len(payload.Messages) >= 2 {
				gotSystem = payload.Messages[0].Content
				gotUser = payload.Messages[1].Content
			}
			mu.Unlock()

			switch n {
			case 1:
				// 429 without Retry-After -> default 500ms floor
				http.Error(w, "rate limited", http.StatusTooManyRequests)
				return
			case 2:
				// 429 with Retry-After: 60 -> capped at openAIMaxRetryAfter (10s)
				w.Header().Set("Retry-After", "60")
				http.Error(w, "rate limited", http.StatusTooManyRequests)
				return
			default:
				_ = json.NewEncoder(w).Encode(map[string]any{
					"choices": []map[string]any{
						{"message": map[string]any{"content": `{"is_media":true,"media_type":"movie","title":"奥本海默","year":"2023"}`}},
					},
				})
			}
		}))
		defer srv.Close()

		mgr, st := newTestAIConfig(t, true, srv.URL, "sk-k", "", "")
		cfg := mgr.Get()
		cfg.AI.MaxRetries = 2
		_ = mgr.Update(cfg)

		an := NewAnalyzer(mgr, st, WithHTTPClient(srv.Client()))
		var observedWaits []time.Duration
		an.retryWait = func(ctx context.Context, d time.Duration) error {
			observedWaits = append(observedWaits, d)
			return ctx.Err()
		}

		res, used, err := an.Analyze(context.Background(), "Oppenheimer.2023.1080p.mkv", "", nil, nil)
		if err != nil || !used || res.Title != "奥本海默" {
			t.Fatalf("expected 429 retry success: res=%+v used=%v err=%v", res, used, err)
		}
		if calls.Load() != 3 {
			t.Fatalf("expected 3 attempts, got %d", calls.Load())
		}
		if len(observedWaits) != 2 || observedWaits[0] != openAIRetry429Floor || observedWaits[1] != openAIMaxRetryAfter {
			t.Fatalf("unexpected 429 backoff waits: %v (want [%v, %v])", observedWaits, openAIRetry429Floor, openAIMaxRetryAfter)
		}

		// Verify systemPrompt is NOT duplicated in the system message (~45% token savings).
		if gotSystem != shortSystemRoleStub {
			t.Fatalf("expected short system role stub, got %q", gotSystem)
		}
		if strings.Contains(gotSystem, "Return ONLY a single valid JSON object") {
			t.Fatalf("system message should NOT duplicate full schema instructions")
		}
		if !strings.Contains(gotUser, "Return ONLY a single valid JSON object") {
			t.Fatalf("user message MUST retain complete schema instructions")
		}

		// Custom test retryBackoff skips the 500ms floor when Retry-After is absent.
		an.retryBackoff = 5 * time.Millisecond
		if d := an.computeRetryDelay(1, http.StatusTooManyRequests, ""); d != 5*time.Millisecond {
			t.Fatalf("expected custom retryBackoff 5ms without 500ms floor, got %v", d)
		}
		if d := an.computeRetryDelay(1, http.StatusTooManyRequests, "2"); d != 2*time.Second {
			t.Fatalf("expected explicit Retry-After 2s honored even with custom backoff, got %v", d)
		}
	})

	t.Run("singleflight coalesces concurrent identical OpenAI calls", func(t *testing.T) {
		var calls atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			calls.Add(1)
			time.Sleep(35 * time.Millisecond)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"choices": []map[string]any{
					{"message": map[string]any{"content": `{"is_media":true,"media_type":"movie","title":"星际穿越","year":"2014"}`}},
				},
			})
		}))
		defer srv.Close()

		mgr, st := newTestAIConfig(t, true, srv.URL, "sk-k", "", "")
		an := NewAnalyzer(mgr, st, WithHTTPClient(srv.Client()))

		const workers = 8
		var wg sync.WaitGroup
		for i := 0; i < workers; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				res, used, err := an.Analyze(context.Background(), "Interstellar.2014.2160p.mkv", "", nil, nil)
				if err != nil || !used || res.Title != "星际穿越" {
					t.Errorf("concurrent Analyze failed: res=%+v used=%v err=%v", res, used, err)
				}
			}()
		}
		wg.Wait()
		if calls.Load() != 1 {
			t.Fatalf("expected exactly 1 OpenAI HTTP call via singleflight, got %d", calls.Load())
		}
	})
}

func TestTMDBRetry429And5xxWithRetryAfterAndStreamingDecode(t *testing.T) {
	var searchCalls atomic.Int32
	var detailCalls atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/3/search/movie":
			n := searchCalls.Add(1)
			if n == 1 {
				w.Header().Set("Retry-After", "2")
				http.Error(w, "rate limited", http.StatusTooManyRequests)
				return
			}
			if n == 2 {
				w.Header().Set("Retry-After", "99")
				http.Error(w, "upstream busy", http.StatusServiceUnavailable)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"results":[{"id":872585,"title":"奥本海默","original_title":"Oppenheimer","release_date":"2023-07-19","genre_ids":[18],"origin_country":["US"],"original_language":"en","popularity":100}]}   ` + "\n"))
		case "/3/tv/206484":
			n := detailCalls.Add(1)
			if n == 1 {
				w.Header().Set("Retry-After", "3")
				http.Error(w, "rate limited", http.StatusTooManyRequests)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":                206484,
				"name":              "诛仙",
				"number_of_seasons": 2,
			})
		case "/3/tv/500500":
			detailCalls.Add(1)
			http.Error(w, "persistent failure", http.StatusBadGateway)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	mgr, _ := newTestAIConfig(t, false, "", "", srv.URL, "tmdb-key")
	tc := NewTMDBClient(mgr, srv.Client())
	var waits []time.Duration
	tc.retryWait = func(ctx context.Context, d time.Duration) error {
		waits = append(waits, d)
		return ctx.Err()
	}

	info, err := tc.SearchAndVerify(context.Background(), "Oppenheimer", "2023", model.MediaTypeMovie)
	if err != nil || info == nil || info.TMDBID != "872585" {
		t.Fatalf("expected SearchAndVerify retry success: info=%+v err=%v", info, err)
	}
	if searchCalls.Load() != 3 {
		t.Fatalf("expected 3 search attempts (429 + 503 + 200), got %d", searchCalls.Load())
	}
	if len(waits) != 2 || waits[0] != 2*time.Second || waits[1] != tmdbMaxRetryAfter {
		t.Fatalf("unexpected TMDB search waits: %v (want [2s, %v])", waits, tmdbMaxRetryAfter)
	}

	waits = nil
	det, err := tc.GetTVDetails(context.Background(), "206484")
	if err != nil || det == nil || det.TMDBID != "206484" {
		t.Fatalf("expected GetTVDetails retry success: det=%+v err=%v", det, err)
	}
	if len(waits) != 1 || waits[0] != 3*time.Second {
		t.Fatalf("unexpected GetTVDetails waits: %v (want [3s])", waits)
	}

	// Bounded retry stops after max 2 retries (3 total attempts) on persistent 502.
	before := detailCalls.Load()
	waits = nil
	_, err = tc.GetTVDetails(context.Background(), "500500")
	if err == nil || !strings.Contains(err.Error(), "HTTP 502") {
		t.Fatalf("expected HTTP 502 after bounded retries, got %v", err)
	}
	if detailCalls.Load()-before != 3 || len(waits) != 2 {
		t.Fatalf("expected 3 attempts and 2 waits on persistent 502, got attempts=%d waits=%d", detailCalls.Load()-before, len(waits))
	}
}

func TestAmortizedBatchCacheEviction(t *testing.T) {
	// 1. TMDB searchCache batch eviction (expired + ~10% oldest in single pass).
	tc := NewTMDBClient(nil, nil)
	now := time.Now()
	tc.cacheMu.Lock()
	for i := 0; i < 50; i++ {
		tc.searchCache[fmt.Sprintf("exp-%d", i)] = tmdbSearchCacheEntry{
			expiresAt: now.Add(-time.Minute),
		}
	}
	for i := 50; i < tmdbSearchMemMaxEntries; i++ {
		tc.searchCache[fmt.Sprintf("live-%d", i)] = tmdbSearchCacheEntry{
			info:      &TMDBInfo{TMDBID: fmt.Sprintf("%d", i)},
			expiresAt: now.Add(time.Minute + time.Duration(i)*time.Millisecond),
		}
	}
	tc.cacheMu.Unlock()

	tc.putSearchMemCache("newest", &TMDBInfo{TMDBID: "new"}, time.Hour)
	tc.cacheMu.RLock()
	tmdbLen := len(tc.searchCache)
	_, expStill := tc.searchCache["exp-0"]
	_, oldLiveStill := tc.searchCache["live-50"]
	_, newLiveStill := tc.searchCache["newest"]
	tc.cacheMu.RUnlock()

	wantTMDBMax := tmdbSearchMemMaxEntries - tmdbSearchMemMaxEntries/10 + 1
	if tmdbLen > wantTMDBMax || expStill || oldLiveStill || !newLiveStill {
		t.Fatalf("unexpected TMDB searchCache eviction: len=%d want<=%d exp=%v oldLive=%v new=%v",
			tmdbLen, wantTMDBMax, expStill, oldLiveStill, newLiveStill)
	}

	// 2. Analyzer seriesCache batch eviction (~10% oldest in single pass).
	an := NewAnalyzer(nil, nil)
	an.seriesCacheMu.Lock()
	for i := 0; i < seriesCacheMaxEntries; i++ {
		an.seriesCache[fmt.Sprintf("s-%d", i)] = seriesCacheEntry{
			Title:     fmt.Sprintf("Show%d", i),
			expiresAt: now.Add(time.Minute + time.Duration(i)*time.Millisecond),
		}
	}
	an.seriesCacheMu.Unlock()

	an.putSeriesCache("s-newest", seriesCacheEntry{Title: "Newest"})
	an.seriesCacheMu.RLock()
	seriesLen := len(an.seriesCache)
	_, oldSeriesStill := an.seriesCache["s-0"]
	_, newSeriesStill := an.seriesCache["s-newest"]
	an.seriesCacheMu.RUnlock()

	wantSeriesMax := seriesCacheMaxEntries - seriesCacheMaxEntries/10 + 1
	if seriesLen > wantSeriesMax || oldSeriesStill || !newSeriesStill {
		t.Fatalf("unexpected seriesCache eviction: len=%d want<=%d old=%v new=%v",
			seriesLen, wantSeriesMax, oldSeriesStill, newSeriesStill)
	}
}

func TestParserExtractEditionParityAndHotPathPolish(t *testing.T) {
	editionCases := []struct {
		in   string
		want string
	}{
		{"Movie.2023.2160p.BluRay.REMUX.mkv", "REMUX"},
		{"Movie.2023.2160p.REMUX.BluRay.mkv", "REMUX"},
		{"[BluRay][REMUX] Movie", "REMUX"},
		{"[BluRay]REMUX Movie", "BluRay"},
		{"Movie.2023.1080p.Blu-Ray.x264", "BluRay"},
		{"Movie.2023.1080p.BDRip.HEVC", "BluRay"},
		{"Movie.2023.BDMV", "BluRay"},
		{"Show.S01E01.WEB-DL.HDTV.mkv", "WEB-DL"},
		{"Show.S01E01.WEBDL.1080p", "WEB-DL"},
		{"Show.S01E01.Web-Rip.1080p", "WEBRip"},
		{"Show.S01E01.WEBRip.HDRip", "WEBRip"},
		{"Show.S01E01.HDTVRip.720p", "HDTV"},
		{"Show.S01E01.HDTV.720p", "HDTV"},
		{"Movie.HDRip.DVDRip.avi", "DVD"},
		{"Movie.2020.HDRip.mkv", "HDRip"},
		{"诛仙.第四季.第05集.4K", ""},
		{"BluRayREMUX", ""},
	}
	for _, tc := range editionCases {
		if got := extractEdition(tc.in); got != tc.want {
			t.Errorf("extractEdition(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}

	// NormalizeTitle ASCII zero-alloc fast-path, mixed ASCII, full-width, and CJK parity.
	normCases := []struct {
		in   string
		want string
	}{
		{"already123", "already123"},
		{"  already123  ", "already123"},
		{"Jade.Dynasty - S04", "jadedynastys04"},
		{"Ｒｅ：从零开始的异世界生活！", "re从零开始的异世界生活"},
		{"   ", ""},
	}
	for _, tc := range normCases {
		if got := NormalizeTitle(tc.in); got != tc.want {
			t.Errorf("NormalizeTitle(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}

	// Stacked leading fansub tags stripped cleanly via FindStringIndex slicing.
	title, _ := extractTitleFromText("[LoliHouse][SubGroup]【字幕组】葬送的芙莉莲 - 01 [1080p]")
	if title != "葬送的芙莉莲" {
		t.Fatalf("extractTitleFromText stacked tags = %q, want 葬送的芙莉莲", title)
	}

	// Split nonMedia CJK / ASCII keyword check.
	if !isSampleOrTrailer("剧集花絮01") || !isSampleOrTrailer("sample") || isSampleOrTrailer("Oppenheimer.2023") {
		t.Fatalf("unexpected isSampleOrTrailer results")
	}
}

func TestSeriesStemCacheSeparatesYearMediaTypeAndAPIURL(t *testing.T) {
	// 1. Direct unit checks on buildSeriesStemCacheKey dimensions.
	k2023 := buildSeriesStemCacheKey("三体", "", "2023", model.MediaTypeTV, "/downloads", true, "https://gw-a.example/v1", "gpt-4o-mini", false, "", "")
	k2024 := buildSeriesStemCacheKey("三体", "", "2024", model.MediaTypeTV, "/downloads", true, "https://gw-a.example/v1", "gpt-4o-mini", false, "", "")
	if k2023 == "" || k2023 == k2024 {
		t.Fatalf("expected distinct seriesCache keys for different years: 2023=%q 2024=%q", k2023, k2024)
	}

	kAnime := buildSeriesStemCacheKey("三体", "", "2023", model.MediaTypeAnime, "/downloads", true, "https://gw-a.example/v1", "gpt-4o-mini", false, "", "")
	if kAnime == k2023 {
		t.Fatalf("expected distinct seriesCache keys for Anime vs TV: tv=%q anime=%q", k2023, kAnime)
	}

	kOtherURL := buildSeriesStemCacheKey("三体", "", "2023", model.MediaTypeTV, "/downloads", true, "https://gw-b.example/v1", "gpt-4o-mini", false, "", "")
	if kOtherURL == k2023 {
		t.Fatalf("expected distinct seriesCache keys for different AI APIURLs: a=%q b=%q", k2023, kOtherURL)
	}

	// Equivalent normalized APIURL forms must share the same key.
	kNorm1 := buildSeriesStemCacheKey("三体", "", "2023", model.MediaTypeTV, "/downloads", true, "https://gw-a.example", "gpt-4o-mini", false, "", "")
	kNorm2 := buildSeriesStemCacheKey("三体", "", "2023", model.MediaTypeTV, "/downloads", true, "HTTPS://GW-A.EXAMPLE/v1/chat/completions/", "gpt-4o-mini", false, "", "")
	if kNorm1 != k2023 || kNorm2 != k2023 {
		t.Fatalf("expected normalized equivalent APIURLs to share key: base=%q norm1=%q norm2=%q", k2023, kNorm1, kNorm2)
	}

	// 2. End-to-end AnalyzeWithIndexes separation for same-title remakes, Anime vs TV, and APIURL change.
	var aiACalls atomic.Int32
	aiSrvA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		aiACalls.Add(1)
		body, _ := io.ReadAll(r.Body)
		bodyStr := string(body)
		content := `{"is_media":true,"media_type":"tv","title":"三体","year":"2023","secondary_category":"国产剧"}`
		switch {
		case strings.Contains(bodyStr, "2024"):
			content = `{"is_media":true,"media_type":"tv","title":"三体","english_title":"3 Body Problem","year":"2024","secondary_category":"欧美剧"}`
		case strings.Contains(bodyStr, "2001"):
			content = `{"is_media":true,"media_type":"tv","title":"办公室","english_title":"The Office","year":"2001","secondary_category":"欧美剧"}`
		case strings.Contains(bodyStr, "2005"):
			content = `{"is_media":true,"media_type":"tv","title":"办公室","english_title":"The Office","year":"2005","secondary_category":"欧美剧"}`
		case strings.Contains(bodyStr, "Fansub"):
			content = `{"is_media":true,"media_type":"anime","title":"三体","year":"2022","secondary_category":"国漫"}`
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{
				{"message": map[string]any{"content": content}},
			},
		})
	}))
	defer aiSrvA.Close()

	var aiBCalls atomic.Int32
	aiSrvB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		aiBCalls.Add(1)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{
				{"message": map[string]any{"content": `{"is_media":true,"media_type":"tv","title":"三体·新网关","year":"2023","secondary_category":"国产剧"}`}},
			},
		})
	}))
	defer aiSrvB.Close()

	mgr, st := newTestAIConfig(t, true, aiSrvA.URL, "sk-test", "", "")
	an := NewAnalyzer(mgr, st, WithHTTPClient(aiSrvA.Client()))

	// Same folder /downloads: 三体.2023 vs 三体.2024 must NOT collide.
	r2023e1, err := an.AnalyzeWithIndexes(context.Background(), "三体.2023.S01E01.1080p.mkv", "/downloads", nil, nil)
	if err != nil || r2023e1.Year != "2023" || r2023e1.SecondaryCategory != "国产剧" {
		t.Fatalf("unexpected 三体 2023 E01: res=%+v err=%v", r2023e1, err)
	}
	r2024e1, err := an.AnalyzeWithIndexes(context.Background(), "三体.2024.S01E01.1080p.mkv", "/downloads", nil, nil)
	if err != nil || r2024e1.Year != "2024" || r2024e1.SecondaryCategory != "欧美剧" {
		t.Fatalf("unexpected 三体 2024 E01 (must not reuse 2023 cache): res=%+v err=%v", r2024e1, err)
	}
	if aiACalls.Load() != 2 {
		t.Fatalf("expected 2 AI calls for 2023 vs 2024, got %d", aiACalls.Load())
	}

	// Same year E02 MUST reuse 2023 seriesCache (0 extra AI calls).
	r2023e2, err := an.AnalyzeWithIndexes(context.Background(), "三体.2023.S01E02.1080p.mkv", "/downloads", nil, nil)
	if err != nil || r2023e2.Year != "2023" || r2023e2.Episode != 2 || aiACalls.Load() != 2 {
		t.Fatalf("expected E02 to reuse 2023 seriesCache: res=%+v err=%v calls=%d", r2023e2, err, aiACalls.Load())
	}

	// The Office 2001 vs 2005 must NOT collide.
	off2001, err := an.AnalyzeWithIndexes(context.Background(), "The.Office.2001.S01E01.1080p.mkv", "/downloads", nil, nil)
	if err != nil || off2001.Year != "2001" {
		t.Fatalf("unexpected The Office 2001: res=%+v err=%v", off2001, err)
	}
	off2005, err := an.AnalyzeWithIndexes(context.Background(), "The.Office.2005.S01E01.1080p.mkv", "/downloads", nil, nil)
	if err != nil || off2005.Year != "2005" {
		t.Fatalf("unexpected The Office 2005 (must not reuse 2001 cache): res=%+v err=%v", off2005, err)
	}
	if aiACalls.Load() != 4 {
		t.Fatalf("expected 4 AI calls after The Office 2001 & 2005, got %d", aiACalls.Load())
	}

	// Anime vs TV with same title & no year in same folder must NOT collide.
	tvNoYear, err := an.AnalyzeWithIndexes(context.Background(), "三体.S01E01.1080p.mkv", "/downloads", nil, nil)
	if err != nil || tvNoYear.MediaType != model.MediaTypeTV {
		t.Fatalf("unexpected TV 三体: res=%+v err=%v", tvNoYear, err)
	}
	animeNoYear, err := an.AnalyzeWithIndexes(context.Background(), "[Fansub] 三体 - 01 [1080p].mkv", "/downloads", nil, nil)
	if err != nil || animeNoYear.MediaType != model.MediaTypeAnime || animeNoYear.SecondaryCategory != "国漫" {
		t.Fatalf("unexpected Anime 三体 (must not reuse TV cache): res=%+v err=%v", animeNoYear, err)
	}
	if aiACalls.Load() != 6 {
		t.Fatalf("expected 6 AI calls after TV vs Anime, got %d", aiACalls.Load())
	}

	// Switching cfg.AI.APIURL to aiSrvB must NOT reuse aiSrvA's seriesCache entry.
	cfg := mgr.Get()
	cfg.AI.APIURL = aiSrvB.URL
	if err := mgr.Update(cfg); err != nil {
		t.Fatalf("update AI.APIURL: %v", err)
	}
	rNewGW, err := an.AnalyzeWithIndexes(context.Background(), "三体.2023.S01E03.1080p.mkv", "/downloads", nil, nil)
	if err != nil || rNewGW.Title != "三体·新网关" || aiBCalls.Load() != 1 {
		t.Fatalf("expected APIURL change to miss old seriesCache and call new gateway: res=%+v err=%v bCalls=%d", rNewGW, err, aiBCalls.Load())
	}
}

func TestSubIndexFingerprintOrderIndependentAndIncludesSearchKeyword(t *testing.T) {
	sub1 := model.Subscription{
		ID: 1, Title: "凡人修仙传", OriginalTitle: "Mortal's Journey", SearchKeyword: "FanRen",
		Year: "2020", MediaType: model.MediaTypeAnime, Season: 1, State: "active",
	}
	sub2 := model.Subscription{
		ID: 2, Title: "诛仙", OriginalTitle: "Jade Dynasty", SearchKeyword: "ZhuXian",
		Year: "2022", MediaType: model.MediaTypeAnime, Season: 4, State: "active",
	}
	sub3 := model.Subscription{
		ID: 3, Title: "三体", OriginalTitle: "Three-Body", SearchKeyword: "SanTi",
		Year: "2023", MediaType: model.MediaTypeTV, Season: 1, State: "active",
	}
	paused := model.Subscription{
		ID: 4, Title: "已暂停", Year: "2019", MediaType: model.MediaTypeTV, Season: 1, State: "paused",
	}

	idxA := BuildSubIndex([]model.Subscription{sub1, sub2, sub3, paused})
	idxB := BuildSubIndex([]model.Subscription{sub3, paused, sub1, sub2})
	if idxA.fingerprint == "" || idxA.fingerprint != idxB.fingerprint {
		t.Fatalf("expected order-independent SubIndex.fingerprint: A=%q B=%q", idxA.fingerprint, idxB.fingerprint)
	}

	fastA := buildAIFastCacheKey("gpt-4o-mini", "Ep01.mkv", "Dir", nil, idxA)
	fastB := buildAIFastCacheKey("gpt-4o-mini", "Ep01.mkv", "Dir", nil, idxB)
	if fastA != fastB {
		t.Fatalf("expected identical ai:fast:v1 key across reordered subscriptions: A=%q B=%q", fastA, fastB)
	}

	// Editing SearchKeyword MUST change SubIndex.fingerprint and ai:fast:v1 cache key.
	sub1Edited := sub1
	sub1Edited.SearchKeyword = "RenJianXian"
	idxEdited := BuildSubIndex([]model.Subscription{sub1Edited, sub2, sub3})
	if idxEdited.fingerprint == idxA.fingerprint {
		t.Fatalf("expected editing SearchKeyword to change SubIndex.fingerprint, still %q", idxEdited.fingerprint)
	}
	fastEdited := buildAIFastCacheKey("gpt-4o-mini", "Ep01.mkv", "Dir", nil, idxEdited)
	if fastEdited == fastA {
		t.Fatalf("expected editing SearchKeyword to invalidate ai:fast:v1 key")
	}
}

func TestSeriesCachePopulatedOnTMDBVerifyDespiteTransientAI503(t *testing.T) {
	var aiCalls atomic.Int32
	aiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		aiCalls.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"error":"upstream overloaded"}`))
	}))
	defer aiSrv.Close()

	var tmdbCalls atomic.Int32
	tmdbSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tmdbCalls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.Contains(r.URL.Path, "/search/tv"):
			_, _ = w.Write([]byte(`{"results":[{"id":336651,"name":"持械入宋","original_name":"持械入宋","first_air_date":"2026-01-01","origin_country":["CN"],"genre_ids":[16]}]}`))
		case strings.Contains(r.URL.Path, "/tv/336651"):
			_, _ = w.Write([]byte(`{"id":336651,"name":"持械入宋","original_name":"持械入宋","first_air_date":"2026-01-01","origin_country":["CN"],"genres":[{"id":16,"name":"动画"}]}`))
		default:
			_, _ = w.Write([]byte(`{"results":[]}`))
		}
	}))
	defer tmdbSrv.Close()

	mgr, st := newTestAIConfig(t, true, aiSrv.URL, "sk-test", tmdbSrv.URL, "tmdb-key")
	cfg := mgr.Get()
	cfg.AI.MaxRetries = 0
	if err := mgr.Update(cfg); err != nil {
		t.Fatalf("update cfg: %v", err)
	}

	an := NewAnalyzer(mgr, st, WithHTTPClient(aiSrv.Client()))
	an.retryBackoff = time.Millisecond

	r1, err1 := an.AnalyzeWithIndexes(context.Background(), "1.mp4", "持械入宋：第一季.720p.WEB-DL.H.265.AAC", nil, nil)
	if err1 == nil {
		t.Fatalf("expected transient AI error on E01, got nil")
	}
	if r1.Title != "持械入宋" || r1.Year != "2026" || r1.TMDBID != "336651" || r1.MediaType != model.MediaTypeAnime || r1.Season != 1 || r1.Episode != 1 {
		t.Fatalf("unexpected TMDB-verified E01 result: %+v", r1)
	}
	aiCallsAfterE1 := aiCalls.Load()
	if aiCallsAfterE1 == 0 {
		t.Fatalf("expected E01 to attempt AI call")
	}

	// E02 in the same season folder MUST hit seriesCache with 0 extra AI calls despite E01's transient 503.
	r2, err2 := an.AnalyzeWithIndexes(context.Background(), "2.mp4", "持械入宋：第一季.720p.WEB-DL.H.265.AAC", nil, nil)
	if err2 != nil {
		t.Fatalf("expected cached E02 without error, got %v", err2)
	}
	if r2.Title != "持械入宋" || r2.Year != "2026" || r2.TMDBID != "336651" || r2.MediaType != model.MediaTypeAnime || r2.Season != 1 || r2.Episode != 2 {
		t.Fatalf("unexpected cached E02 result: %+v", r2)
	}
	if aiCalls.Load() != aiCallsAfterE1 {
		t.Fatalf("expected 0 extra AI calls for E02 via seriesCache, before=%d after=%d", aiCallsAfterE1, aiCalls.Load())
	}
}

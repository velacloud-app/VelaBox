package ai

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"velabox/internal/config"
	"velabox/internal/model"
	"velabox/internal/store"
)

func TestVerifySubscriptionTorrents_IMDbFastPathLLMAndCache(t *testing.T) {
	var llmCalls atomic.Int32
	hc := &http.Client{
		Transport: rtFunc(func(r *http.Request) (*http.Response, error) {
			llmCalls.Add(1)
			rawBody, _ := io.ReadAll(r.Body)
			bodyStr := string(rawBody)
			if !strings.Contains(bodyStr, "Dune.1984") {
				t.Errorf("expected uncached Dune.1984 candidate in LLM payload, got %s", bodyStr)
			}
			// IMDb fast-path candidate t-exact should NOT be sent to LLM.
			if strings.Contains(bodyStr, "t-exact") {
				t.Errorf("IMDb exact-match candidate should not be sent to LLM: %s", bodyStr)
			}
			content, _ := json.Marshal(map[string]any{
				"results": []map[string]any{
					{
						"torrent_id": "t-1984",
						"match":      false,
						"confidence": 0.96,
						"reason":     "1984年老版沙丘，与2021年版订阅年份不符",
					},
					{
						"torrent_id": "t-2021",
						"match":      true,
						"confidence": 0.94,
						"reason":     "2021年版沙丘，与订阅一致",
					},
				},
			})
			return makeJSONResp(http.StatusOK, map[string]any{
				"choices": []map[string]any{
					{"message": map[string]any{"content": string(content)}},
				},
			}), nil
		}),
	}

	dir := t.TempDir()
	cfgMgr, err := config.NewManager(filepath.Join(dir, "config.yaml"))
	if err != nil {
		t.Fatalf("new config mgr: %v", err)
	}
	cfg := cfgMgr.Get()
	cfg.AI.Enabled = true
	cfg.AI.APIURL = "https://llm.test/v1"
	cfg.AI.APIKey = "sk-test"
	cfg.AI.Model = "gpt-4o-mini"
	_ = cfgMgr.Update(cfg)

	st, err := store.Open(filepath.Join(dir, "verify.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	analyzer := NewAnalyzer(cfgMgr, st, WithHTTPClient(hc))
	sub := model.Subscription{
		ID:            10,
		Title:         "沙丘",
		OriginalTitle: "Dune",
		Year:          "2021",
		MediaType:     model.MediaTypeMovie,
		IMDbID:        "tt1160419",
	}
	cands := []model.MTeamTorrent{
		{ID: "t-exact", Title: "Dune.2021.REMUX.2160p", IMDbID: "tt1160419", Size: 60 << 30},
		{ID: "t-1984", Title: "Dune.1984.1080p.BluRay", Size: 12 << 30},
		{ID: "t-2021", Title: "Dune.Part.One.2021.2160p.WEB-DL", Size: 18 << 30},
	}

	verdicts, usedAI, err := analyzer.VerifySubscriptionTorrents(context.Background(), sub, cands)
	if err != nil {
		t.Fatalf("VerifySubscriptionTorrents failed: %v", err)
	}
	if !usedAI || llmCalls.Load() != 1 {
		t.Fatalf("expected 1 LLM call, got usedAI=%v calls=%d", usedAI, llmCalls.Load())
	}
	if !verdicts["t-exact"].Match || verdicts["t-exact"].Confidence != 1.0 {
		t.Fatalf("expected IMDb fast-path match for t-exact: %+v", verdicts["t-exact"])
	}
	if verdicts["t-1984"].Match || verdicts["t-1984"].Confidence < 0.9 {
		t.Fatalf("expected AI to reject t-1984 remake: %+v", verdicts["t-1984"])
	}
	if !verdicts["t-2021"].Match {
		t.Fatalf("expected AI to approve t-2021: %+v", verdicts["t-2021"])
	}

	// Second identical call should hit SQLite KV cache with 0 additional LLM calls.
	verdicts2, usedAI2, err := analyzer.VerifySubscriptionTorrents(context.Background(), sub, cands)
	if err != nil {
		t.Fatalf("second VerifySubscriptionTorrents failed: %v", err)
	}
	if usedAI2 || llmCalls.Load() != 1 {
		t.Fatalf("expected KV cache hit with 0 extra LLM calls, got usedAI=%v calls=%d", usedAI2, llmCalls.Load())
	}
	if verdicts2["t-1984"].Match || !verdicts2["t-2021"].Match {
		t.Fatalf("cached verdicts mismatch: %+v", verdicts2)
	}
}

func TestAuditSubscriptions_TMDBGenreAIInvalidRegexAndMTeamRejection(t *testing.T) {
	var llmSubAuditCalls atomic.Int32
	var llmVerifyCalls atomic.Int32

	hc := &http.Client{
		Transport: rtFunc(func(r *http.Request) (*http.Response, error) {
			if strings.HasPrefix(r.URL.Path, "/3/search/tv") {
				return makeJSONResp(http.StatusOK, map[string]any{
					"results": []map[string]any{
						{
							"id":             206484,
							"name":           "诛仙",
							"original_name":  "Jade Dynasty",
							"first_air_date": "2022-08-02",
							"genre_ids":      []int{16, 10759},
						},
					},
				}), nil
			}
			if strings.HasPrefix(r.URL.Path, "/3/search/movie") {
				return makeJSONResp(http.StatusOK, map[string]any{
					"results": []map[string]any{
						{
							"id":             438631,
							"title":          "沙丘",
							"original_title": "Dune",
							"release_date":   "2021-09-15",
							"genre_ids":      []int{878},
						},
					},
				}), nil
			}
			rawBody, _ := io.ReadAll(r.Body)
			bodyStr := string(rawBody)
			if strings.Contains(bodyStr, "subscriptions") && !strings.Contains(bodyStr, "candidates") {
				llmSubAuditCalls.Add(1)
				content, _ := json.Marshal(map[string]any{
					"items": []map[string]any{
						{
							"subscription_id":         1,
							"status":                  "warning",
							"risk_level":              "high",
							"confidence":              0.91,
							"summary":                 "中文短片名容易匹配真人剧或电影版",
							"issues":                  []string{"存在同名真人剧与电影版本"},
							"suggested_keyword":       "诛仙 动画",
							"suggested_exclude_regex": "(?!invalid-lookahead)", // invalid RE2 -> must be stripped
						},
						{
							"subscription_id":         2,
							"status":                  "accurate",
							"risk_level":              "low",
							"confidence":              0.9,
							"summary":                 "元数据清晰",
							"suggested_exclude_regex": "(?i)1984",
						},
					},
				})
				return makeJSONResp(http.StatusOK, map[string]any{
					"choices": []map[string]any{
						{"message": map[string]any{"content": string(content)}},
					},
				}), nil
			}
			// Torrent candidate verification call
			llmVerifyCalls.Add(1)
			content, _ := json.Marshal(map[string]any{
				"results": []map[string]any{
					{
						"torrent_id": "mt-wrong",
						"match":      false,
						"confidence": 0.95,
						"reason":     "这是2019年真人电影《诛仙1》，与动漫剧集订阅不符",
					},
				},
			})
			return makeJSONResp(http.StatusOK, map[string]any{
				"choices": []map[string]any{
					{"message": map[string]any{"content": string(content)}},
				},
			}), nil
		}),
	}

	dir := t.TempDir()
	cfgMgr, err := config.NewManager(filepath.Join(dir, "config.yaml"))
	if err != nil {
		t.Fatalf("new config mgr: %v", err)
	}
	cfg := cfgMgr.Get()
	cfg.AI.Enabled = true
	cfg.AI.APIURL = "https://llm.test/v1"
	cfg.AI.APIKey = "sk-test"
	cfg.AI.Model = "gpt-4o-mini"
	cfg.TMDB.APIKey = "tmdb-test-key"
	_ = cfgMgr.Update(cfg)

	st, err := store.Open(filepath.Join(dir, "audit.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	analyzer := NewAnalyzer(cfgMgr, st, WithHTTPClient(hc))
	subs := []model.Subscription{
		{ID: 1, Title: "诛仙", MediaType: model.MediaTypeTV, Season: 1, Source: "douban"},
		{ID: 2, Title: "沙丘", Year: "2021", MediaType: model.MediaTypeMovie, Source: "douban"},
	}
	mteamMatched := map[int64][]model.MTeamTorrent{
		1: {{ID: "mt-wrong", Title: "Jade.Dynasty.2019.1080p.BluRay", SmallDescr: "诛仙1 电影版", Size: 10 << 30}},
	}
	mteamTotals := map[int64]int{1: 5}

	items, aiCalls, usedAI, usedTMDB, err := analyzer.AuditSubscriptions(context.Background(), subs, mteamMatched, mteamTotals, false)
	if err != nil {
		t.Fatalf("AuditSubscriptions failed: %v", err)
	}
	if !usedAI || !usedTMDB || aiCalls < 2 {
		t.Fatalf("expected usedAI=true usedTMDB=true aiCalls>=2, got usedAI=%v usedTMDB=%v aiCalls=%d", usedAI, usedTMDB, aiCalls)
	}
	if len(items) != 2 {
		t.Fatalf("expected 2 audited items, got %d", len(items))
	}

	// Sub #1: TMDB detected genre 16 -> anime, invalid RE2 lookahead stripped, M-Team AI rejection elevated status to mismatch!
	it1 := items[0]
	if it1.Status != "mismatch" {
		t.Fatalf("expected sub #1 elevated to mismatch after AI rejected M-Team candidate, got %q (%+v)", it1.Status, it1)
	}
	if it1.SuggestedMediaType != model.MediaTypeAnime {
		t.Fatalf("expected TMDB genre 16 to suggest anime media_type, got %q", it1.SuggestedMediaType)
	}
	if it1.SuggestedTMDBID != "206484" || it1.SuggestedOriginalTitle != "Jade Dynasty" {
		t.Fatalf("expected TMDB enrichment suggestions on sub #1, got %+v", it1)
	}
	if it1.SuggestedExcludeRegex != "" {
		t.Fatalf("invalid RE2 lookahead must be filtered out, got %q", it1.SuggestedExcludeRegex)
	}
	if it1.MTeamRejected != 1 || !it1.HasSuggestion {
		t.Fatalf("expected MTeamRejected=1 & HasSuggestion=true, got %+v", it1)
	}

	// Sub #2: valid RE2 exclude regex kept
	it2 := items[1]
	if it2.SuggestedExcludeRegex != "(?i)1984" {
		t.Fatalf("expected valid RE2 regex preserved on sub #2, got %q", it2.SuggestedExcludeRegex)
	}
	if it2.SuggestedTMDBID != "438631" || it2.SuggestedOriginalTitle != "Dune" {
		t.Fatalf("expected TMDB enrichment on sub #2, got %+v", it2)
	}
}

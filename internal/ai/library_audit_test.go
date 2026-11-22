package ai

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"velabox/internal/config"
	"velabox/internal/model"
	"velabox/internal/store"
)

type rtFunc func(*http.Request) (*http.Response, error)

func (f rtFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func makeJSONResp(status int, payload any) *http.Response {
	b, _ := json.Marshal(payload)
	return &http.Response{
		StatusCode: status,
		Header:     http.Header{"Content-Type": []string{"application/json"}},
		Body:       io.NopCloser(bytes.NewReader(b)),
	}
}

func TestClassifyItemLocalAndNormalizeEducationTitle(t *testing.T) {
	eduCases := []struct {
		name        string
		input       LibraryAuditInput
		wantEdu     bool
		wantSubject string
		wantGroup   string
		wantLesson  int
	}{
		{
			name: "untagged New Concept English lesson",
			input: LibraryAuditInput{
				ItemID:   "e1",
				Name:     "新概念英语第一册 第01课 Excuse me",
				ItemType: "Video",
			},
			wantEdu:     true,
			wantSubject: "语言学习",
			wantGroup:   "新概念英语第一册",
			wantLesson:  1,
		},
		{
			name: "untagged Python tutorial with noise brackets",
			input: LibraryAuditInput{
				ItemID:   "e2",
				Name:     "【高清完整版】Python零基础入门教程 第03讲 函数与模块.mp4",
				ItemType: "Movie",
			},
			wantEdu:     true,
			wantSubject: "编程开发",
			wantGroup:   "Python零基础入门教程",
			wantLesson:  3,
		},
		{
			name: "kids early learning without tags",
			input: LibraryAuditInput{
				ItemID:   "e3",
				Name:     "洪恩识字 05 认识汉字",
				ItemType: "Video",
			},
			wantEdu:     true,
			wantSubject: "儿童启蒙",
			wantGroup:   "洪恩识字",
			wantLesson:  0,
		},
		{
			name: "K12 math course",
			input: LibraryAuditInput{
				ItemID:   "e4",
				Name:     "学而思 小学三年级数学思维训练 第2讲",
				ItemType: "Video",
			},
			wantEdu:     true,
			wantSubject: "K12学科",
			wantGroup:   "学而思 小学三年级数学思维训练",
			wantLesson:  2,
		},
		{
			name: "MIT university course",
			input: LibraryAuditInput{
				ItemID:   "e5",
				Name:     "MIT 6.824 Distributed Systems Lecture 04",
				ItemType: "Video",
			},
			wantEdu:     true,
			wantSubject: "编程开发",
			wantGroup:   "MIT 6.824 Distributed Systems",
			wantLesson:  4,
		},
		{
			name: "zero-padded CJK lesson inside course folder",
			input: LibraryAuditInput{
				ItemID:      "e6",
				Name:        "001三年级语文下册第1课《古诗三首--绝句》",
				ItemType:    "Movie",
				LibraryName: "教育",
				FolderName:  "三年级语文下册同步视频课堂-部编人教版2020-69讲",
			},
			wantEdu:     true,
			wantSubject: "K12学科",
			wantGroup:   "三年级语文下册同步视频课堂-部编人教版2020",
			wantLesson:  1,
		},
		{
			name: "colon-separated numbered lesson inside course folder",
			input: LibraryAuditInput{
				ItemID:      "e7",
				Name:        "01：1~10各数的初步认识",
				ItemType:    "Movie",
				LibraryName: "教育",
				FolderName:  "1年级数学【上册】",
			},
			wantEdu:     true,
			wantSubject: "K12学科",
			wantGroup:   "1年级数学【上册】",
			wantLesson:  1,
		},
		{
			name: "normal movie must NOT be marked as education",
			input: LibraryAuditInput{
				ItemID:      "m1",
				Name:        "流浪地球2",
				OrigTitle:   "The Wandering Earth II",
				ItemType:    "Movie",
				LibraryName: "电影",
				HasTMDB:     true,
			},
			wantEdu: false,
		},
		{
			name: "anime containing subject-like word with TMDB must NOT be education",
			input: LibraryAuditInput{
				ItemID:      "s1",
				Name:        "物理魔法使马修",
				ItemType:    "Series",
				LibraryName: "动漫",
				Genres:      []string{"Animation", "Comedy"},
				HasTMDB:     true,
			},
			wantEdu: false,
		},
	}

	for _, tc := range eduCases {
		t.Run(tc.name, func(t *testing.T) {
			cls := ClassifyItemLocal(tc.input)
			if cls.IsEducation != tc.wantEdu {
				t.Fatalf("IsEducation = %v, want %v (reason=%q)", cls.IsEducation, tc.wantEdu, cls.Reason)
			}
			if tc.wantEdu {
				if cls.EducationSubject != tc.wantSubject {
					t.Errorf("Subject = %q, want %q", cls.EducationSubject, tc.wantSubject)
				}
				if cls.EducationGroupTitle != tc.wantGroup {
					t.Errorf("GroupTitle = %q, want %q", cls.EducationGroupTitle, tc.wantGroup)
				}
				if len(cls.SuggestedTags) == 0 || cls.SuggestedTags[0] != "教育" {
					t.Errorf("SuggestedTags should start with 教育, got %v", cls.SuggestedTags)
				}
				if tc.wantLesson > 0 {
					if got := ExtractLessonNumber(tc.input.Name); got != tc.wantLesson {
						t.Errorf("ExtractLessonNumber(%q) = %d, want %d", tc.input.Name, got, tc.wantLesson)
					}
				}
			}
		})
	}
}

func TestTMDBLookupTVDetailsCachingAndSecretScrubbing(t *testing.T) {
	var calls atomic.Int32
	hc := &http.Client{
		Transport: rtFunc(func(r *http.Request) (*http.Response, error) {
			calls.Add(1)
			if r.URL.Path == "/3/tv/206484" {
				return makeJSONResp(http.StatusOK, map[string]any{
					"id":                 206484,
					"name":               "诛仙",
					"original_name":      "诛仙",
					"first_air_date":     "2022-08-02",
					"status":             "Returning Series",
					"in_production":      true,
					"number_of_seasons":  2,
					"number_of_episodes": 52,
					"genres":             []map[string]any{{"id": 16, "name": "动画"}},
					"last_episode_to_air": map[string]any{
						"season_number":  2,
						"episode_number": 10,
						"air_date":       "2025-05-01",
					},
					"seasons": []map[string]any{
						{"season_number": 1, "name": "第 1 季", "episode_count": 26, "air_date": "2022-08-02"},
						{"season_number": 2, "name": "第 2 季", "episode_count": 26, "air_date": "2024-03-30"},
					},
				}), nil
			}
			return makeJSONResp(http.StatusNotFound, nil), nil
		}),
	}

	dir := t.TempDir()
	cfgMgr, err := config.NewManager(filepath.Join(dir, "config.yaml"))
	if err != nil {
		t.Fatalf("new config mgr: %v", err)
	}
	cfg := cfgMgr.Get()
	cfg.TMDB.APIKey = "tmdb-secret-999"
	cfg.TMDB.Domain = "https://tmdb.test"
	_ = cfgMgr.Update(cfg)

	st, err := store.Open(filepath.Join(dir, "test.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	analyzer := NewAnalyzer(cfgMgr, st, WithHTTPClient(hc))
	details, madeCall, err := analyzer.LookupTVDetails(context.Background(), "诛仙", "Jade Dynasty", "2022", "206484", false)
	if err != nil || details == nil || !madeCall {
		t.Fatalf("first LookupTVDetails failed: details=%+v madeCall=%v err=%v", details, madeCall, err)
	}
	if details.LastAirSeason != 2 || details.LastAirEpisode != 10 || len(details.Seasons) != 2 {
		t.Fatalf("unexpected TV details: %+v", details)
	}

	// Second call hits SQLite cache without making network calls.
	details2, madeCall2, err := analyzer.LookupTVDetails(context.Background(), "诛仙", "Jade Dynasty", "2022", "206484", false)
	if err != nil || details2 == nil || madeCall2 || calls.Load() != 1 {
		t.Fatalf("expected cache hit with 1 total call, got madeCall=%v calls=%d err=%v", madeCall2, calls.Load(), err)
	}

	// Verify API key is scrubbed on transport error.
	failAnalyzer := NewAnalyzer(cfgMgr, st, WithHTTPClient(&http.Client{
		Transport: rtFunc(func(r *http.Request) (*http.Response, error) {
			return nil, errors.New("failed to reach " + r.URL.String())
		}),
	}))
	_, _, err = failAnalyzer.LookupTVDetails(context.Background(), "诛仙", "", "", "206484", true)
	if err == nil || strings.Contains(err.Error(), "tmdb-secret-999") {
		t.Fatalf("expected scrubbed error, got: %v", err)
	}
}

func TestAuditClassifyItemsAndBriefingWithAIPrivacyAndCache(t *testing.T) {
	var aiCalls atomic.Int32
	hc := &http.Client{
		Transport: rtFunc(func(r *http.Request) (*http.Response, error) {
			aiCalls.Add(1)
			rawReq, _ := io.ReadAll(r.Body)
			reqText := string(rawReq)
			// Privacy guarantee: full local filesystem paths must NEVER be sent to LLM!
			if strings.Contains(reqText, "/mnt/secret-nas-volume") {
				t.Errorf("full host path leaked to LLM request: %s", reqText)
			}
			if strings.Contains(reqText, "top_missing_series") {
				return makeJSONResp(http.StatusOK, map[string]any{
					"choices": []map[string]any{
						{
							"message": map[string]any{
								"content": `{"headline":"发现 1 部剧集缺集，1 组教育资源无 Tag","narrative":"《三体》第 1 季缺第 3 集，馒头已有资源可一键补全；《高数精讲》缺少标签已按标题单独整理。","recommendations":["一键通过馒头补充《三体》","为《高数精讲》写入教育 Tag"]}`,
							},
						},
					},
				}), nil
			}
			return makeJSONResp(http.StatusOK, map[string]any{
				"choices": []map[string]any{
					{
						"message": map[string]any{
							"content": `{
								"items": [
									{
										"item_id": "edu-untagged",
										"is_education": true,
										"education_subject": "K12学科",
										"education_stage": "大学/职业",
										"education_group_title": "高等数学精讲",
										"suggested_tags": ["教育", "K12学科", "高等数学精讲"],
										"confidence": 0.96,
										"reason": "大学数学课程视频"
									},
									{
										"item_id": "tv-notmdb",
										"is_education": false,
										"media_type": "tv",
										"expected_seasons": [{"season": 1, "total_episodes": 30}],
										"recommend_supplement": true,
										"search_keyword": "三体",
										"advice": "第1季缺少部分剧集，建议在馒头检索补齐",
										"confidence": 0.93
									}
								]
							}`,
						},
					},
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
	cfg.AI.APIKey = "sk-test-123"
	cfg.AI.Model = "gpt-4o-mini"
	_ = cfgMgr.Update(cfg)

	st, err := store.Open(filepath.Join(dir, "ai.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	analyzer := NewAnalyzer(cfgMgr, st, WithHTTPClient(hc))
	inputs := []LibraryAuditInput{
		{
			ItemID:     "edu-untagged",
			Name:       "微积分极限与连续",
			ItemType:   "Video",
			FolderName: "高等数学精讲",
			PathHint:   "/mnt/secret-nas-volume/raw/高等数学精讲/01.mp4",
		},
		{
			ItemID:          "tv-notmdb",
			Name:            "三体",
			ItemType:        "Series",
			PathHint:        "/mnt/secret-nas-volume/tv/三体",
			EpisodesSummary: "S01:E01-E02, E04(3集)",
		},
	}

	clsMap, calls1, err := analyzer.AuditClassifyItems(context.Background(), inputs, false)
	if err != nil || calls1 != 1 {
		t.Fatalf("AuditClassifyItems first call: calls=%d err=%v", calls1, err)
	}
	if !clsMap["edu-untagged"].IsEducation || clsMap["edu-untagged"].EducationGroupTitle != "高等数学精讲" {
		t.Fatalf("unexpected AI education classification: %+v", clsMap["edu-untagged"])
	}
	if len(clsMap["tv-notmdb"].ExpectedSeasons) != 1 || clsMap["tv-notmdb"].ExpectedSeasons[0].TotalEpisodes != 30 {
		t.Fatalf("unexpected AI TV expected seasons: %+v", clsMap["tv-notmdb"])
	}

	// Second call hits cache -> 0 new network calls.
	_, calls2, err := analyzer.AuditClassifyItems(context.Background(), inputs, false)
	if err != nil || calls2 != 0 {
		t.Fatalf("expected cached audit batch (0 calls), got calls=%d err=%v", calls2, err)
	}

	// AI briefing call.
	h, n, recs, usedAI, err := analyzer.GenerateAuditBriefing(
		context.Background(),
		model.EmbyAuditSummary{TotalItems: 2, MissingSeriesCount: 1, EducationGroupCount: 1, EducationUntagged: 1},
		[]model.EmbyMissingSeries{{Title: "三体", MissingSummary: "S01 缺 E03"}},
		[]model.EmbyEducationGroup{{Title: "高等数学精讲", Subject: "K12学科", ItemCount: 1, MissingTagCount: 1}},
	)
	if err != nil || !usedAI || !strings.Contains(h, "剧集") || !strings.Contains(n, "馒头") || len(recs) != 2 {
		t.Fatalf("unexpected briefing: h=%q n=%q recs=%v usedAI=%v err=%v", h, n, recs, usedAI, err)
	}
}

func TestLookupTVDetailsNegativeCachingForSearchMissAndHTTP404(t *testing.T) {
	var searchCalls atomic.Int32
	var detailCalls atomic.Int32

	hc := &http.Client{
		Transport: rtFunc(func(r *http.Request) (*http.Response, error) {
			if r.URL.Path == "/3/search/tv" {
				searchCalls.Add(1)
				return makeJSONResp(http.StatusOK, map[string]any{"results": []any{}}), nil
			}
			if r.URL.Path == "/3/tv/999999" {
				detailCalls.Add(1)
				return makeJSONResp(http.StatusNotFound, map[string]any{"status_code": 34}), nil
			}
			return makeJSONResp(http.StatusNotFound, nil), nil
		}),
	}

	dir := t.TempDir()
	cfgMgr, err := config.NewManager(filepath.Join(dir, "config.yaml"))
	if err != nil {
		t.Fatalf("new config mgr: %v", err)
	}
	cfg := cfgMgr.Get()
	cfg.TMDB.APIKey = "tmdb-test-key"
	cfg.TMDB.Domain = "https://tmdb.test"
	_ = cfgMgr.Update(cfg)

	st, err := store.Open(filepath.Join(dir, "neg.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	analyzer := NewAnalyzer(cfgMgr, st, WithHTTPClient(hc))
	ctx := context.Background()

	// 1. Search miss negative cache
	d1, net1, err := analyzer.LookupTVDetails(ctx, "完全不存在的剧集XYZ", "", "2025", "", false)
	if err != nil || d1 != nil || !net1 || searchCalls.Load() != 1 {
		t.Fatalf("first search miss: d=%+v net=%v calls=%d err=%v", d1, net1, searchCalls.Load(), err)
	}
	d2, net2, err := analyzer.LookupTVDetails(ctx, "完全不存在的剧集XYZ", "", "2025", "", false)
	if err != nil || d2 != nil || net2 || searchCalls.Load() != 1 {
		t.Fatalf("second search miss must hit negative cache (0 calls): d=%+v net=%v calls=%d err=%v", d2, net2, searchCalls.Load(), err)
	}

	// 2. HTTP 404 negative cache
	d3, net3, err := analyzer.LookupTVDetails(ctx, "已删除剧集", "", "2022", "999999", false)
	if err != nil || d3 != nil || !net3 || detailCalls.Load() != 1 {
		t.Fatalf("first 404 detail: d=%+v net=%v calls=%d err=%v", d3, net3, detailCalls.Load(), err)
	}
	d4, net4, err := analyzer.LookupTVDetails(ctx, "已删除剧集", "", "2022", "999999", false)
	if err != nil || d4 != nil || net4 || detailCalls.Load() != 1 {
		t.Fatalf("second 404 detail must hit negative cache (0 calls): d=%+v net=%v calls=%d err=%v", d4, net4, detailCalls.Load(), err)
	}

	// 3. forceRefresh=true bypasses negative cache
	_, net5, err := analyzer.LookupTVDetails(ctx, "已删除剧集", "", "2022", "999999", true)
	if err != nil || !net5 || detailCalls.Load() != 2 {
		t.Fatalf("forceRefresh should bypass 404 negative cache: net=%v calls=%d err=%v", net5, detailCalls.Load(), err)
	}
}

func TestAuditClassifyItemsPerItemCacheAndBriefingMaxTokensAndCache(t *testing.T) {
	var classifyCalls atomic.Int32
	var briefCalls atomic.Int32
	var lastClassifyReq string
	var lastBriefMaxTokens atomic.Int32

	hc := &http.Client{
		Transport: rtFunc(func(r *http.Request) (*http.Response, error) {
			rawReq, _ := io.ReadAll(r.Body)
			var reqObj struct {
				MaxTokens int `json:"max_tokens"`
				Messages  []struct {
					Role    string `json:"role"`
					Content string `json:"content"`
				} `json:"messages"`
			}
			_ = json.Unmarshal(rawReq, &reqObj)
			userContent := ""
			if len(reqObj.Messages) > 0 {
				userContent = reqObj.Messages[len(reqObj.Messages)-1].Content
			}

			if strings.Contains(userContent, "top_missing_series") {
				briefCalls.Add(1)
				lastBriefMaxTokens.Store(int32(reqObj.MaxTokens))
				return makeJSONResp(http.StatusOK, map[string]any{
					"choices": []map[string]any{
						{
							"message": map[string]any{
								"content": `{"headline":"简报标题","narrative":"简报正文","recommendations":["建议1"]}`,
							},
						},
					},
				}), nil
			}

			classifyCalls.Add(1)
			lastClassifyReq = userContent
			var respItems []map[string]any
			if strings.Contains(userContent, `"item-a"`) {
				respItems = append(respItems, map[string]any{
					"item_id":               "item-a",
					"is_education":          true,
					"education_subject":     "编程开发",
					"education_stage":       "大学/职业",
					"education_group_title": "Go并发实战",
					"suggested_tags":        []string{"教育", "编程开发"},
					"confidence":            0.95,
				})
			}
			if strings.Contains(userContent, `"item-b"`) {
				respItems = append(respItems, map[string]any{
					"item_id":              "item-b",
					"is_education":         false,
					"media_type":           "tv",
					"search_keyword":       "三体",
					"recommend_supplement": true,
					"confidence":           0.92,
				})
			}
			if strings.Contains(userContent, `"item-c"`) {
				respItems = append(respItems, map[string]any{
					"item_id":              "item-c",
					"is_education":         false,
					"media_type":           "anime",
					"search_keyword":       "仙逆",
					"recommend_supplement": true,
					"confidence":           0.94,
				})
			}
			contentBytes, _ := json.Marshal(map[string]any{"items": respItems})
			return makeJSONResp(http.StatusOK, map[string]any{
				"choices": []map[string]any{
					{"message": map[string]any{"content": string(contentBytes)}},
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

	st, err := store.Open(filepath.Join(dir, "peritem.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	analyzer := NewAnalyzer(cfgMgr, st, WithHTTPClient(hc))
	ctx := context.Background()

	itemA := LibraryAuditInput{ItemID: "item-a", Name: "Go并发精讲01", ItemType: "Video", FolderName: "Go并发实战"}
	itemB := LibraryAuditInput{ItemID: "item-b", Name: "三体", ItemType: "Series"}
	itemC := LibraryAuditInput{ItemID: "item-c", Name: "仙逆", ItemType: "Series"}

	// Call 1: classifies item-a and item-b in 1 batch call and caches each individually.
	cls1, calls1, err := analyzer.AuditClassifyItems(ctx, []LibraryAuditInput{itemA, itemB}, false)
	if err != nil || calls1 != 1 || classifyCalls.Load() != 1 {
		t.Fatalf("first AuditClassifyItems: calls=%d net=%d err=%v", calls1, classifyCalls.Load(), err)
	}
	if !cls1["item-a"].IsEducation || cls1["item-b"].SearchKeyword != "三体" {
		t.Fatalf("unexpected first classifications: %+v", cls1)
	}

	// Call 2: add item-c -> item-a & item-b MUST hit per-item cache; ONLY item-c is sent to LLM!
	cls2, calls2, err := analyzer.AuditClassifyItems(ctx, []LibraryAuditInput{itemA, itemB, itemC}, false)
	if err != nil || calls2 != 1 || classifyCalls.Load() != 2 {
		t.Fatalf("second AuditClassifyItems: calls=%d net=%d err=%v", calls2, classifyCalls.Load(), err)
	}
	if strings.Contains(lastClassifyReq, `"item-a"`) || strings.Contains(lastClassifyReq, `"item-b"`) {
		t.Fatalf("cached items must NOT be re-sent to LLM: %s", lastClassifyReq)
	}
	if !strings.Contains(lastClassifyReq, `"item-c"`) {
		t.Fatalf("expected cache-miss item-c in LLM request: %s", lastClassifyReq)
	}
	if !cls2["item-a"].IsEducation || cls2["item-b"].SearchKeyword != "三体" || cls2["item-c"].SearchKeyword != "仙逆" {
		t.Fatalf("merged per-item results incomplete: %+v", cls2)
	}

	// Call 3: all 3 now hit per-item cache -> 0 LLM calls!
	_, calls3, err := analyzer.AuditClassifyItems(ctx, []LibraryAuditInput{itemA, itemB, itemC}, false)
	if err != nil || calls3 != 0 || classifyCalls.Load() != 2 {
		t.Fatalf("expected 0 calls when all 3 cached, got calls=%d net=%d err=%v", calls3, classifyCalls.Load(), err)
	}

	// Briefing max_tokens == 1536 for standard model + cached on identical second call
	sum := model.EmbyAuditSummary{TotalItems: 3, MissingSeriesCount: 1, EducationGroupCount: 1}
	h1, _, _, used1, err := analyzer.GenerateAuditBriefing(ctx, sum, nil, nil)
	if err != nil || !used1 || h1 != "简报标题" {
		t.Fatalf("first GenerateAuditBriefing: h=%q used=%v err=%v", h1, used1, err)
	}
	if lastBriefMaxTokens.Load() != 1536 {
		t.Fatalf("expected standard briefing max_tokens=1536, got %d", lastBriefMaxTokens.Load())
	}
	h2, _, _, used2, err := analyzer.GenerateAuditBriefing(ctx, sum, nil, nil)
	if err != nil || !used2 || h2 != "简报标题" || briefCalls.Load() != 1 {
		t.Fatalf("second identical briefing should hit cache: h=%q used=%v calls=%d err=%v", h2, used2, briefCalls.Load(), err)
	}

	// Reasoning model gets higher max_tokens headroom (4096)
	cfg.AI.Model = "deepseek-reasoner"
	_ = cfgMgr.Update(cfg)
	_, _, _, used3, err := analyzer.GenerateAuditBriefing(ctx, sum, nil, nil)
	if err != nil || !used3 || briefCalls.Load() != 2 {
		t.Fatalf("reasoning model briefing failed: used=%v calls=%d err=%v", used3, briefCalls.Load(), err)
	}
	if lastBriefMaxTokens.Load() != 4096 {
		t.Fatalf("expected reasoning briefing max_tokens=4096, got %d", lastBriefMaxTokens.Load())
	}
}

func TestLookupTVDetailsErrorPropagationAndDomainLanguageCacheScope(t *testing.T) {
	var searchCalls atomic.Int32
	var detailCalls atomic.Int32

	hc := &http.Client{
		Transport: rtFunc(func(r *http.Request) (*http.Response, error) {
			switch r.URL.Path {
			case "/3/search/tv":
				searchCalls.Add(1)
				return makeJSONResp(http.StatusServiceUnavailable, map[string]any{"status_message": "busy"}), nil
			case "/3/tv/206484":
				detailCalls.Add(1)
				lang := r.URL.Query().Get("language")
				name := "诛仙"
				if lang == "en-US" {
					name = "Jade Dynasty"
				}
				return makeJSONResp(http.StatusOK, map[string]any{
					"id":                206484,
					"name":              name,
					"number_of_seasons": 2,
				}), nil
			default:
				return makeJSONResp(http.StatusNotFound, nil), nil
			}
		}),
	}

	dir := t.TempDir()
	cfgMgr, err := config.NewManager(filepath.Join(dir, "config.yaml"))
	if err != nil {
		t.Fatalf("new config mgr: %v", err)
	}
	cfg := cfgMgr.Get()
	cfg.TMDB.APIKey = "tmdb-k"
	cfg.TMDB.Domain = "https://tmdb-a.test"
	cfg.TMDB.Language = "zh-CN"
	_ = cfgMgr.Update(cfg)

	st, err := store.Open(filepath.Join(dir, "audit_err.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	an := NewAnalyzer(cfgMgr, st, WithHTTPClient(hc))
	an.tmdb.retryWait = func(ctx context.Context, _ time.Duration) error { return ctx.Err() }

	// 1. Search error MUST be propagated (not silently swallowed as nil error) and NOT negative-cached.
	det, netCall, err := an.LookupTVDetails(context.Background(), "故障剧集", "", "2024", "", false)
	if err == nil || det != nil || !netCall {
		t.Fatalf("expected LookupTVDetails to propagate searchErr: det=%+v net=%v err=%v", det, netCall, err)
	}
	if !strings.Contains(err.Error(), "HTTP 503") {
		t.Fatalf("expected HTTP 503 error, got %v", err)
	}
	if searchCalls.Load() != 3 {
		t.Fatalf("expected 3 TMDB search attempts (1 + 2 retries), got %d", searchCalls.Load())
	}

	// 2. tmdb:tv:v1: cache key includes TMDB domain and language.
	d1, made1, err := an.LookupTVDetails(context.Background(), "诛仙", "", "2022", "206484", false)
	if err != nil || !made1 || d1 == nil || d1.Name != "诛仙" {
		t.Fatalf("first zh-CN lookup: d=%+v made=%v err=%v", d1, made1, err)
	}
	// Changing Language must miss the zh-CN cache and fetch en-US.
	cfg.TMDB.Language = "en-US"
	_ = cfgMgr.Update(cfg)
	d2, made2, err := an.LookupTVDetails(context.Background(), "诛仙", "", "2022", "206484", false)
	if err != nil || !made2 || d2 == nil || d2.Name != "Jade Dynasty" {
		t.Fatalf("expected en-US cache miss after language change: d=%+v made=%v err=%v", d2, made2, err)
	}
	// Changing Domain must also miss previous cache entry.
	cfg.TMDB.Domain = "https://tmdb-b.test"
	_ = cfgMgr.Update(cfg)
	d3, made3, err := an.LookupTVDetails(context.Background(), "诛仙", "", "2022", "206484", false)
	if err != nil || !made3 || d3 == nil || detailCalls.Load() != 3 {
		t.Fatalf("expected domain change cache miss: d=%+v made=%v calls=%d err=%v", d3, made3, detailCalls.Load(), err)
	}
}

type fakeBatchCache struct {
	mu      sync.Mutex
	calls   int
	entries map[string]string
	lastTTL time.Duration
}

func (f *fakeBatchCache) CacheSetBatch(entries map[string]string, ttl time.Duration) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	f.lastTTL = ttl
	if f.entries == nil {
		f.entries = make(map[string]string, len(entries))
	}
	for k, v := range entries {
		f.entries[k] = v
	}
	return nil
}

func TestAuditBatchCacheWritesAndCallChatJSONPromptDedupAnd429(t *testing.T) {
	var netCalls atomic.Int32
	var gotSystem, gotUser string
	var mu sync.Mutex

	hc := &http.Client{
		Transport: rtFunc(func(r *http.Request) (*http.Response, error) {
			n := netCalls.Add(1)
			rawReq, _ := io.ReadAll(r.Body)
			var reqObj struct {
				Messages []struct {
					Role    string `json:"role"`
					Content string `json:"content"`
				} `json:"messages"`
			}
			_ = json.Unmarshal(rawReq, &reqObj)
			mu.Lock()
			if len(reqObj.Messages) >= 2 {
				gotSystem = reqObj.Messages[0].Content
				gotUser = reqObj.Messages[1].Content
			}
			mu.Unlock()

			if n == 1 {
				resp := makeJSONResp(http.StatusTooManyRequests, map[string]any{"error": "rate limit"})
				resp.Header.Set("Retry-After", "4")
				return resp, nil
			}
			return makeJSONResp(http.StatusOK, map[string]any{
				"choices": []map[string]any{
					{
						"message": map[string]any{
							"content": `{"items":[{"item_id":"s1","is_education":false,"media_type":"tv","search_keyword":"三体","recommend_supplement":true,"confidence":0.95},{"item_id":"s2","is_education":false,"media_type":"anime","search_keyword":"仙逆","recommend_supplement":true,"confidence":0.94}]}`,
						},
					},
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
	cfg.AI.MaxRetries = 1
	_ = cfgMgr.Update(cfg)

	st, err := store.Open(filepath.Join(dir, "batch.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	fbc := &fakeBatchCache{}
	an := NewAnalyzer(cfgMgr, st, WithHTTPClient(hc))
	an.batchCache = fbc
	var observedWaits []time.Duration
	an.retryWait = func(ctx context.Context, d time.Duration) error {
		observedWaits = append(observedWaits, d)
		return ctx.Err()
	}

	inputs := []LibraryAuditInput{
		{ItemID: "s1", Name: "三体", ItemType: "Series"},
		{ItemID: "s2", Name: "仙逆", ItemType: "Series"},
	}
	cls, calls, err := an.AuditClassifyItems(context.Background(), inputs, false)
	if err != nil || calls != 1 {
		t.Fatalf("AuditClassifyItems: calls=%d err=%v", calls, err)
	}
	if cls["s1"].SearchKeyword != "三体" || cls["s2"].SearchKeyword != "仙逆" {
		t.Fatalf("unexpected classifications: %+v", cls)
	}
	if netCalls.Load() != 2 {
		t.Fatalf("expected 2 HTTP calls (429 + retry), got %d", netCalls.Load())
	}
	if len(observedWaits) != 1 || observedWaits[0] != 4*time.Second {
		t.Fatalf("expected 4s Retry-After wait in callChatJSON, got %v", observedWaits)
	}
	if gotSystem != shortSystemRoleStub || strings.Contains(gotSystem, "Return ONLY a single valid JSON object") {
		t.Fatalf("callChatJSON system message should use short stub without duplicating prompt: %q", gotSystem)
	}
	if !strings.Contains(gotUser, "Return ONLY a single valid JSON object") {
		t.Fatalf("callChatJSON user message must retain full instructions")
	}

	// Verify both items were written in ONE batched CacheSetBatch call with exact precomputed keys.
	fbc.mu.Lock()
	batchCalls := fbc.calls
	batchEntries := len(fbc.entries)
	_, hasS1 := fbc.entries[buildAuditItemCacheKey("gpt-4o-mini", inputs[0])]
	_, hasS2 := fbc.entries[buildAuditItemCacheKey("gpt-4o-mini", inputs[1])]
	fbc.mu.Unlock()
	if batchCalls != 1 || batchEntries != 2 || !hasS1 || !hasS2 {
		t.Fatalf("expected 1 CacheSetBatch call with both item keys, got calls=%d len=%d s1=%v s2=%v",
			batchCalls, batchEntries, hasS1, hasS2)
	}
}

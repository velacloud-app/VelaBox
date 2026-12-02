package bangumi

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"velabox/internal/config"
	"velabox/internal/store"
)

func newTestConfigAndStore(t *testing.T, enabled bool, baseURL string) (*config.Manager, *store.Store) {
	t.Helper()
	dir := t.TempDir()
	cfgMgr, err := config.NewManager(filepath.Join(dir, "config.yaml"))
	if err != nil {
		t.Fatalf("NewManager failed: %v", err)
	}
	cfg := cfgMgr.Get()
	cfg.Bangumi.Enabled = enabled
	if baseURL != "" {
		cfg.Bangumi.BaseURL = baseURL
	}
	if err := cfgMgr.Update(cfg); err != nil {
		t.Fatalf("Update config failed: %v", err)
	}
	st, err := store.Open(filepath.Join(dir, "velabox.db"))
	if err != nil {
		t.Fatalf("store.Open failed: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return cfgMgr, st
}

func TestSearchAnimeV0MatchAndFields(t *testing.T) {
	var gotUA string
	var gotReq v0SearchRequest

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v0/search/subjects" || r.URL.Query().Get("limit") != "10" {
			t.Errorf("unexpected v0 request: %s %s", r.Method, r.URL.String())
			w.WriteHeader(http.StatusNotFound)
			return
		}
		gotUA = r.Header.Get("User-Agent")
		if err := json.NewDecoder(r.Body).Decode(&gotReq); err != nil {
			t.Errorf("decode request body: %v", err)
		}

		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{
			"data": [
				{
					"id": 999999,
					"type": 2,
					"name": "葬送のフリーレン 特別編",
					"name_cn": "葬送的芙莉莲 特别篇",
					"date": "2026-01-01",
					"rating": {"score": 7.1}
				},
				{
					"id": 400602,
					"type": 2,
					"name": "葬送のフリーレン",
					"name_cn": "葬送的芙莉莲",
					"summary": "  打倒魔王之后的旅途。  ",
					"date": "2023-09-29",
					"images": {
						"large": "http://lain.bgm.tv/pic/cover/l/13/c5/400602_ZI8Y9.jpg",
						"common": "http://lain.bgm.tv/pic/cover/c/13/c5/400602_ZI8Y9.jpg",
						"medium": "http://lain.bgm.tv/pic/cover/m/13/c5/400602_ZI8Y9.jpg"
					},
					"rating": {"score": 8.6},
					"tags": [
						{"name": "公路片", "count": 800},
						{"name": "奇幻", "count": 5000},
						{"name": "漫画改", "count": 4200},
						{"name": "治愈", "count": 3100},
						{"name": "MADHOUSE", "count": 2900},
						{"name": "2023年10月", "count": 2000},
						{"name": "奇幻", "count": 5000}
					]
				}
			]
		}`))
	}))
	defer srv.Close()

	cfgMgr, st := newTestConfigAndStore(t, true, srv.URL)
	client := NewClient(cfgMgr, st).WithHTTPClient(srv.Client())

	subj, err := client.SearchAnime(context.Background(), "葬送的芙莉莲", "2023")
	if err != nil {
		t.Fatalf("SearchAnime failed: %v", err)
	}
	if subj == nil {
		t.Fatal("expected non-nil Subject")
	}
	if gotUA != defaultUserAgent {
		t.Errorf("User-Agent = %q, want %q", gotUA, defaultUserAgent)
	}
	if gotReq.Keyword != "葬送的芙莉莲" || len(gotReq.Filter.Type) != 1 || gotReq.Filter.Type[0] != 2 {
		t.Errorf("unexpected v0 request payload: %+v", gotReq)
	}
	if subj.ID != 400602 || subj.Name != "葬送のフリーレン" || subj.NameCN != "葬送的芙莉莲" {
		t.Errorf("unexpected subject identity: %+v", subj)
	}
	if subj.Date != "2023-09-29" || subj.Year != "2023" || subj.Rating != 8.6 {
		t.Errorf("unexpected date/year/rating: %+v", subj)
	}
	if subj.Summary != "打倒魔王之后的旅途。" {
		t.Errorf("unexpected summary: %q", subj.Summary)
	}
	if subj.PosterURL != "https://lain.bgm.tv/pic/cover/l/13/c5/400602_ZI8Y9.jpg" {
		t.Errorf("unexpected poster URL (expected https upgrade): %q", subj.PosterURL)
	}
	wantTags := []string{"奇幻", "漫画改", "治愈", "MADHOUSE", "2023年10月"}
	if len(subj.Tags) != len(wantTags) {
		t.Fatalf("tags len = %d (%v), want %d (%v)", len(subj.Tags), subj.Tags, len(wantTags), wantTags)
	}
	for i, wt := range wantTags {
		if subj.Tags[i] != wt {
			t.Errorf("tag[%d] = %q, want %q", i, subj.Tags[i], wt)
		}
	}
}

func TestSearchAnimeLegacyFallback(t *testing.T) {
	cases := []struct {
		name     string
		v0Status int
		v0Body   string
	}{
		{name: "v0 404", v0Status: http.StatusNotFound, v0Body: `{"title":"Not Found"}`},
		{name: "v0 405", v0Status: http.StatusMethodNotAllowed, v0Body: `{"title":"Method Not Allowed"}`},
		{name: "v0 502", v0Status: http.StatusBadGateway, v0Body: `bad gateway`},
		{name: "v0 empty 200", v0Status: http.StatusOK, v0Body: `{"data":[]}`},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var legacyCalls atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("User-Agent") != defaultUserAgent {
					t.Errorf("missing Bangumi User-Agent on %s: %q", r.URL.Path, r.Header.Get("User-Agent"))
				}
				switch {
				case r.Method == http.MethodPost && r.URL.Path == "/v0/search/subjects":
					w.WriteHeader(tc.v0Status)
					_, _ = w.Write([]byte(tc.v0Body))
				case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/search/subject/"):
					legacyCalls.Add(1)
					if r.URL.Query().Get("type") != "2" || r.URL.Query().Get("responseGroup") != "large" {
						t.Errorf("unexpected legacy query: %s", r.URL.RawQuery)
					}
					_, _ = w.Write([]byte(`{
						"results": 1,
						"list": [
							{
								"id": 10380,
								"type": 2,
								"name": "STEINS;GATE",
								"name_cn": "命运石之门",
								"summary": "时间机器悬疑物语。",
								"air_date": "2011-04-05",
								"rating": {"score": 8.8},
								"images": {
									"common": "http://lain.bgm.tv/pic/cover/c/a9/79/10380_YwP4R.jpg",
									"medium": "http://lain.bgm.tv/pic/cover/m/a9/79/10380_YwP4R.jpg"
								}
							}
						]
					}`))
				default:
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer srv.Close()

			cfgMgr, st := newTestConfigAndStore(t, true, "")
			client := NewClient(cfgMgr, st).WithHTTPClient(srv.Client()).WithBaseURL(srv.URL)

			subj, err := client.SearchAnime(context.Background(), "Steins;Gate", "2011")
			if err != nil {
				t.Fatalf("SearchAnime fallback failed: %v", err)
			}
			if legacyCalls.Load() != 1 {
				t.Fatalf("expected 1 legacy fallback call, got %d", legacyCalls.Load())
			}
			if subj == nil || subj.ID != 10380 || subj.Year != "2011" || subj.Rating != 8.8 {
				t.Fatalf("unexpected legacy subject: %+v", subj)
			}
			if subj.PosterURL != "https://lain.bgm.tv/pic/cover/c/a9/79/10380_YwP4R.jpg" {
				t.Errorf("expected common poster fallback upgraded to https, got %q", subj.PosterURL)
			}
		})
	}

	t.Run("v0 and legacy both 5xx returns error without negative caching", func(t *testing.T) {
		var calls atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			calls.Add(1)
			w.WriteHeader(http.StatusServiceUnavailable)
		}))
		defer srv.Close()

		cfgMgr, st := newTestConfigAndStore(t, true, srv.URL)
		client := NewClient(cfgMgr, st).WithHTTPClient(srv.Client())

		subj, err := client.SearchAnime(context.Background(), "葬送的芙莉莲", "2023")
		if err == nil || subj != nil {
			t.Fatalf("expected error on dual 503, got subj=%+v err=%v", subj, err)
		}
		if calls.Load() != 2 {
			t.Fatalf("expected 2 upstream attempts (v0 + legacy), got %d", calls.Load())
		}
		key := buildCacheKey(srv.URL, "葬送的芙莉莲", "2023")
		if _, ok := st.CacheGet(key); ok {
			t.Fatalf("transient 503 must not be negative-cached in SQLite")
		}
	})
}

func TestSearchAnimeMismatchRejection(t *testing.T) {
	var v0Calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v0/search/subjects" {
			v0Calls.Add(1)
			var req v0SearchRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			switch req.Keyword {
			case "葬送的芙莉莲":
				// Unrelated anime in the exact same year must still be rejected.
				_, _ = w.Write([]byte(`{
					"data": [
						{"id": 1001, "type": 2, "name": "無職転生", "name_cn": "无职转生", "date": "2023-07-02"},
						{"id": 1002, "type": 1, "name": "葬送のフリーレン", "name_cn": "葬送的芙莉莲", "date": "2023-09-29"}
					]
				}`))
			case "光":
				// Single-char substring trap must be rejected.
				_, _ = w.Write([]byte(`{
					"data": [
						{"id": 2001, "type": 2, "name": "时光代理人", "name_cn": "时光代理人", "date": "2021-04-30"}
					]
				}`))
			case "进击的巨人 最终季":
				// Partial title with a large year mismatch should be penalized below threshold.
				_, _ = w.Write([]byte(`{
					"data": [
						{"id": 3001, "type": 2, "name": "进击的巨人", "name_cn": "进击的巨人", "date": "2013-04-07"}
					]
				}`))
			default:
				_, _ = w.Write([]byte(`{"data": []}`))
			}
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()

	cfgMgr, st := newTestConfigAndStore(t, true, srv.URL)
	client := NewClient(cfgMgr, st).WithHTTPClient(srv.Client())

	for _, tc := range []struct {
		title string
		year  string
	}{
		{"葬送的芙莉莲", "2023"},
		{"光", "2021"},
		{"进击的巨人 最终季", "2023"},
	} {
		subj, err := client.SearchAnime(context.Background(), tc.title, tc.year)
		if err != nil {
			t.Fatalf("SearchAnime(%q, %q) returned unexpected error: %v", tc.title, tc.year, err)
		}
		if subj != nil {
			t.Fatalf("SearchAnime(%q, %q) should have rejected mismatch, got %+v", tc.title, tc.year, subj)
		}
	}

	// Verify negative sentinel is persisted in SQLite and prevents repeat HTTP requests on a fresh Client.
	callsBefore := v0Calls.Load()
	freshClient := NewClient(cfgMgr, st).WithHTTPClient(srv.Client())
	subj, err := freshClient.SearchAnime(context.Background(), "葬送的芙莉莲", "2023")
	if err != nil || subj != nil {
		t.Fatalf("expected cached negative miss, got subj=%+v err=%v", subj, err)
	}
	if v0Calls.Load() != callsBefore {
		t.Fatalf("expected SQLite negative cache hit with 0 new HTTP calls, got %d new calls", v0Calls.Load()-callsBefore)
	}
}

func TestSearchAnimeCachingAndSingleflight(t *testing.T) {
	var hits atomic.Int32
	gate := make(chan struct{})

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		<-gate
		_, _ = w.Write([]byte(`{
			"data": [
				{
					"id": 245665,
					"type": 2,
					"name": "鬼滅の刃",
					"name_cn": "鬼灭之刃",
					"date": "2019-04-06",
					"score": 7.5,
					"images": {"medium": "http://lain.bgm.tv/pic/cover/m/245665.jpg"},
					"tags": ["热血", "奇幻"]
				}
			]
		}`))
	}))
	defer srv.Close()

	cfgMgr, st := newTestConfigAndStore(t, true, srv.URL)
	client := NewClient(cfgMgr, st).WithHTTPClient(srv.Client())

	const workers = 10
	results := make([]*Subject, workers)
	errs := make([]error, workers)
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			results[idx], errs[idx] = client.SearchAnime(context.Background(), "鬼灭之刃", "2019")
		}(i)
	}

	time.Sleep(40 * time.Millisecond)
	close(gate)
	wg.Wait()

	if hits.Load() != 1 {
		t.Fatalf("expected singleflight to coalesce %d concurrent requests into 1 upstream call, got %d", workers, hits.Load())
	}
	for i := 0; i < workers; i++ {
		if errs[i] != nil || results[i] == nil || results[i].ID != 245665 || results[i].Rating != 7.5 {
			t.Fatalf("worker %d unexpected result: subj=%+v err=%v", i, results[i], errs[i])
		}
		if results[i].PosterURL != "https://lain.bgm.tv/pic/cover/m/245665.jpg" {
			t.Fatalf("worker %d unexpected medium fallback poster: %q", i, results[i].PosterURL)
		}
	}

	// Mutating caller result must not corrupt cached data.
	results[0].NameCN = "MUTATED"
	results[0].Tags[0] = "MUTATED"

	// Fresh client sharing the same SQLite store must hit kv_cache without network calls.
	freshClient := NewClient(cfgMgr, st).WithHTTPClient(srv.Client())
	cached, err := freshClient.SearchAnime(context.Background(), "鬼灭之刃", "2019")
	if err != nil || cached == nil {
		t.Fatalf("fresh client SQLite cache read failed: subj=%+v err=%v", cached, err)
	}
	if hits.Load() != 1 {
		t.Fatalf("expected 0 new network calls on SQLite cache hit, got %d total", hits.Load())
	}
	if cached.NameCN != "鬼灭之刃" || len(cached.Tags) != 2 || cached.Tags[0] != "热血" {
		t.Fatalf("cache corruption detected: %+v", cached)
	}
}

func TestSearchAnimeDisabledAndEmpty(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	// nil client
	var nilClient *Client
	if s, err := nilClient.SearchAnime(context.Background(), "葬送的芙莉莲", "2023"); s != nil || err != nil {
		t.Fatalf("nil client expected (nil, nil), got (%+v, %v)", s, err)
	}

	// disabled in config
	cfgMgr, st := newTestConfigAndStore(t, false, srv.URL)
	client := NewClient(cfgMgr, st).WithHTTPClient(srv.Client())
	if s, err := client.SearchAnime(context.Background(), "葬送的芙莉莲", "2023"); s != nil || err != nil {
		t.Fatalf("disabled client expected (nil, nil), got (%+v, %v)", s, err)
	}

	// empty title with enabled config
	cfg := cfgMgr.Get()
	cfg.Bangumi.Enabled = true
	if err := cfgMgr.Update(cfg); err != nil {
		t.Fatalf("Update config failed: %v", err)
	}
	if s, err := client.SearchAnime(context.Background(), "   ", "2023"); s != nil || err != nil {
		t.Fatalf("empty title expected (nil, nil), got (%+v, %v)", s, err)
	}

	if calls.Load() != 0 {
		t.Fatalf("expected 0 HTTP calls for disabled/empty searches, got %d", calls.Load())
	}
}

func TestClientProxyConfiguration(t *testing.T) {
	cfgMgr, _ := newTestConfigAndStore(t, true, "https://api.bgm.tv")
	client := NewClient(cfgMgr, nil)

	remoteReq, _ := http.NewRequest(http.MethodPost, "https://api.bgm.tv/v0/search/subjects?limit=10", nil)
	localReq, _ := http.NewRequest(http.MethodPost, "http://127.0.0.1:8080/v0/search/subjects", nil)

	cases := []struct {
		name       string
		proxy      string
		timeout    int
		wantScheme string
		wantHost   string
	}{
		{name: "http proxy", proxy: "http://192.168.1.2:7890", timeout: 15, wantScheme: "http", wantHost: "192.168.1.2:7890"},
		{name: "socks5 proxy", proxy: "socks5://192.168.1.2:1080", timeout: 20, wantScheme: "socks5", wantHost: "192.168.1.2:1080"},
		{name: "socks alias", proxy: "socks://10.0.0.2:1080", timeout: 20, wantScheme: "socks5", wantHost: "10.0.0.2:1080"},
		{name: "socks5h with auth", proxy: "socks5h://user:secret@10.0.0.3:1080", timeout: 25, wantScheme: "socks5h", wantHost: "10.0.0.3:1080"},
	}

	var prevClient *http.Client
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := config.BangumiConfig{
				Enabled:        true,
				BaseURL:        "https://api.bgm.tv",
				Proxy:          tc.proxy,
				TimeoutSeconds: tc.timeout,
			}
			hc1, err := client.clientFor(cfg)
			if err != nil {
				t.Fatalf("clientFor(%q) failed: %v", tc.proxy, err)
			}
			hc2, err := client.clientFor(cfg)
			if err != nil {
				t.Fatalf("second clientFor(%q) failed: %v", tc.proxy, err)
			}
			if hc1 != hc2 {
				t.Fatalf("expected cached http.Client for identical proxy/timeout")
			}
			if prevClient != nil && hc1 == prevClient {
				t.Fatalf("expected recreated http.Client when proxy/timeout changed")
			}
			prevClient = hc1

			if hc1.Timeout != time.Duration(tc.timeout)*time.Second {
				t.Fatalf("timeout = %v, want %ds", hc1.Timeout, tc.timeout)
			}
			tr := hc1.Transport.(*http.Transport)
			gotRemote, err := tr.Proxy(remoteReq)
			if err != nil || gotRemote == nil {
				t.Fatalf("Proxy(remote) failed: url=%v err=%v", gotRemote, err)
			}
			if gotRemote.Scheme != tc.wantScheme || gotRemote.Host != tc.wantHost {
				t.Fatalf("Proxy(remote) = %s://%s, want %s://%s", gotRemote.Scheme, gotRemote.Host, tc.wantScheme, tc.wantHost)
			}
			if gotLocal, err := tr.Proxy(localReq); err != nil || gotLocal != nil {
				t.Fatalf("expected loopback bypass, got url=%v err=%v", gotLocal, err)
			}
		})
	}

	// Invalid proxy must return an error without leaking credentials.
	_, err := client.clientFor(config.BangumiConfig{
		Enabled:        true,
		Proxy:          "ftp://alice:my-secret-pass@192.168.1.2:21",
		TimeoutSeconds: 10,
	})
	if err == nil {
		t.Fatal("expected error for unsupported proxy scheme")
	}
	if strings.Contains(err.Error(), "my-secret-pass") {
		t.Fatalf("proxy secret leaked in error: %v", err)
	}
}

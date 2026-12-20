package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"velabox/internal/ai"
	"velabox/internal/config"
	"velabox/internal/model"
	"velabox/internal/store"
	"velabox/internal/subscribe"
)

func newTestPosterConfigManager(t *testing.T, mutate func(*config.Config)) (*config.Manager, string) {
	t.Helper()
	dir := t.TempDir()
	mgr, err := config.NewManager(filepath.Join(dir, "config.yaml"))
	if err != nil {
		t.Fatalf("new config manager: %v", err)
	}
	cfg := mgr.Get()
	cfg.Server.DataDir = dir
	if mutate != nil {
		mutate(&cfg)
	}
	if err := mgr.Update(cfg); err != nil {
		t.Fatalf("update config: %v", err)
	}
	return mgr, dir
}

func testMinimalPNGBytes() []byte {
	// Valid 1x1 PNG header/payload recognized by http.DetectContentType as image/png.
	return []byte{
		0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a,
		0x00, 0x00, 0x00, 0x0d, 0x49, 0x48, 0x44, 0x52,
		0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01,
		0x08, 0x06, 0x00, 0x00, 0x00, 0x1f, 0x15, 0xc4,
		0x89, 0x00, 0x00, 0x00, 0x0a, 0x49, 0x44, 0x41,
		0x54, 0x78, 0x9c, 0x63, 0x00, 0x01, 0x00, 0x00,
		0x05, 0x00, 0x01, 0x0d, 0x0a, 0x2d, 0xb4, 0x00,
		0x00, 0x00, 0x00, 0x49, 0x45, 0x4e, 0x44, 0xae,
		0x42, 0x60, 0x82,
	}
}

func TestPosterCacheHostToProxyRouting(t *testing.T) {
	mgr, _ := newTestPosterConfigManager(t, func(cfg *config.Config) {
		cfg.Douban.Proxy = "http://192.168.1.10:7890"
		cfg.Bangumi.Proxy = "socks5://192.168.1.11:1080"
		cfg.Fanart.Proxy = "socks5h://192.168.1.12:1080"
		cfg.TMDB.Proxy = "socks://192.168.1.13:1080"
		cfg.TMDB.ImageDomain = "https://img-mirror.example.com:8443/t/p"
	})
	pc := newPosterCache(mgr)

	cases := []struct {
		name      string
		targetURL string
		wantProxy string
	}{
		{name: "douban", targetURL: "https://img1.doubanio.com/view/photo/m_ratio_poster/public/p1.jpg", wantProxy: "http://192.168.1.10:7890"},
		{name: "bangumi lain", targetURL: "https://lain.bgm.tv/pic/cover/l/00/11/123.jpg", wantProxy: "socks5://192.168.1.11:1080"},
		{name: "bangumi subdomain", targetURL: "https://img.bgm.tv/pic/cover/l/00/11/456.jpg", wantProxy: "socks5://192.168.1.11:1080"},
		{name: "fanart explicit", targetURL: "https://assets.fanart.tv/fanart/movies/1/hdmovielogo/x.png", wantProxy: "socks5h://192.168.1.12:1080"},
		{name: "tmdb official", targetURL: "https://image.tmdb.org/t/p/w342/a.jpg", wantProxy: "socks5://192.168.1.13:1080"},
		{name: "tmdb custom mirror", targetURL: "https://img-mirror.example.com:8443/t/p/w342/a.jpg", wantProxy: "socks5://192.168.1.13:1080"},
	}

	localReq, _ := http.NewRequest(http.MethodGet, "http://127.0.0.1:8080/t/p/w342/a.jpg", nil)

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req, err := http.NewRequest(http.MethodGet, tc.targetURL, nil)
			if err != nil {
				t.Fatalf("new request: %v", err)
			}
			hc := pc.clientForHost(req.URL.Hostname())
			if hc.Timeout != 6*time.Second {
				t.Fatalf("client timeout = %v, want 6s", hc.Timeout)
			}
			tr, ok := hc.Transport.(*http.Transport)
			if !ok || tr == nil || tr.Proxy == nil {
				t.Fatalf("expected *http.Transport with Proxy for %s", tc.targetURL)
			}
			gotProxy, err := tr.Proxy(req)
			if err != nil || gotProxy == nil || gotProxy.String() != tc.wantProxy {
				t.Fatalf("proxy for %s = %v (err=%v), want %s", tc.targetURL, gotProxy, err, tc.wantProxy)
			}
			// Loopback must bypass proxy.
			if gotLocal, lErr := tr.Proxy(localReq); lErr != nil || gotLocal != nil {
				t.Fatalf("expected loopback bypass, got %v err=%v", gotLocal, lErr)
			}
		})
	}

	t.Run("fanart falls back to tmdb proxy when fanart proxy empty", func(t *testing.T) {
		cfg := mgr.Get()
		cfg.Fanart.Proxy = ""
		if err := mgr.Update(cfg); err != nil {
			t.Fatalf("update config: %v", err)
		}
		req, _ := http.NewRequest(http.MethodGet, "https://assets.fanart.tv/fanart/tv/1/hdtvlogo/a.png", nil)
		hc := pc.clientForHost(req.URL.Hostname())
		tr := hc.Transport.(*http.Transport)
		gotProxy, err := tr.Proxy(req)
		if err != nil || gotProxy == nil || gotProxy.String() != "socks5://192.168.1.13:1080" {
			t.Fatalf("fanart fallback proxy = %v (err=%v), want socks5://192.168.1.13:1080", gotProxy, err)
		}
		// Shared proxy string reuses the cached *http.Client instance.
		if hcTMDB := pc.clientForHost("image.tmdb.org"); hcTMDB != hc {
			t.Fatalf("expected identical proxy key to reuse cached *http.Client")
		}
	})

	t.Run("client cache concurrent access and redirect limit preserved", func(t *testing.T) {
		var wg sync.WaitGroup
		hosts := []string{"img1.doubanio.com", "lain.bgm.tv", "assets.fanart.tv", "image.tmdb.org", "unknown.local"}
		for i := 0; i < 15; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				if pc.clientForHost(hosts[idx%len(hosts)]) == nil {
					t.Errorf("nil client for host %s", hosts[idx%len(hosts)])
				}
			}(i)
		}
		wg.Wait()

		// Verify 2 redirects within an allowed host succeed, 4 redirects fail.
		pngBytes := testMinimalPNGBytes()
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/ok-r1":
				http.Redirect(w, r, "/ok-r2", http.StatusFound)
			case "/ok-r2":
				http.Redirect(w, r, "/img.png", http.StatusFound)
			case "/img.png":
				w.Header().Set("Content-Type", "image/png")
				_, _ = w.Write(pngBytes)
			case "/loop1":
				http.Redirect(w, r, "/loop2", http.StatusFound)
			case "/loop2":
				http.Redirect(w, r, "/loop3", http.StatusFound)
			case "/loop3":
				http.Redirect(w, r, "/loop4", http.StatusFound)
			case "/loop4":
				http.Redirect(w, r, "/img.png", http.StatusFound)
			default:
				http.NotFound(w, r)
			}
		}))
		defer srv.Close()

		redirectMgr, _ := newTestPosterConfigManager(t, func(cfg *config.Config) {
			cfg.TMDB.ImageDomain = srv.URL
		})
		redirectPC := newPosterCache(redirectMgr)

		data, ct, err := redirectPC.fetchHTTPImage(context.Background(), srv.URL+"/ok-r1")
		if err != nil || len(data) == 0 || ct != "image/png" {
			t.Fatalf("2 redirects should succeed, got len=%d ct=%q err=%v", len(data), ct, err)
		}
		if _, _, err := redirectPC.fetchHTTPImage(context.Background(), srv.URL+"/loop1"); err == nil || !strings.Contains(err.Error(), "too many redirects") {
			t.Fatalf("expected too many redirects error on 4th hop, got %v", err)
		}
	})
}

func TestTMDBImageDomainAllowlistAndURLGeneration(t *testing.T) {
	t.Run("tmdbPosterBaseURL normalization", func(t *testing.T) {
		if got := tmdbPosterBaseURL(nil); got != "https://image.tmdb.org/t/p/w342" {
			t.Fatalf("nil cfg got %q", got)
		}
		if got := tmdbPosterBaseURL(&config.Config{}); got != "https://image.tmdb.org/t/p/w342" {
			t.Fatalf("empty ImageDomain got %q", got)
		}
		if got := tmdbPosterBaseURL(&config.Config{TMDB: config.TMDBConfig{ImageDomain: "img.mirror.local"}}); got != "https://img.mirror.local/t/p/w342" {
			t.Fatalf("bare host got %q", got)
		}
		if got := tmdbPosterBaseURL(&config.Config{TMDB: config.TMDBConfig{ImageDomain: "http://192.168.1.9:8080/t/p/"}}); got != "http://192.168.1.9:8080/t/p/w342" {
			t.Fatalf("mirror /t/p/ got %q", got)
		}
	})

	t.Run("custom TMDB.ImageDomain allowlist and end-to-end poster/detail URLs", func(t *testing.T) {
		pngBytes := testMinimalPNGBytes()
		var mirrorPosterHits atomic.Int32

		mirrorSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/t/p/w342/mirror_poster.jpg" || r.URL.Path == "/custom/direct.png" {
				mirrorPosterHits.Add(1)
				w.Header().Set("Content-Type", "image/png")
				_, _ = w.Write(pngBytes)
				return
			}
			http.NotFound(w, r)
		}))
		defer mirrorSrv.Close()

		tmdbAPISrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/3/search/movie":
				_ = json.NewEncoder(w).Encode(map[string]any{
					"results": []map[string]any{
						{
							"id":                872585,
							"title":             "奥本海默",
							"original_title":    "Oppenheimer",
							"release_date":      "2023-07-19",
							"poster_path":       "/mirror_poster.jpg",
							"genre_ids":         []int{18},
							"origin_country":    []string{"US"},
							"original_language": "en",
							"popularity":        100.0,
						},
					},
				})
			case "/3/tv/231542":
				_ = json.NewEncoder(w).Encode(map[string]any{
					"id":                 231542,
					"name":               "仙逆",
					"original_name":      "仙逆",
					"first_air_date":     "2023-09-25",
					"number_of_seasons":  1,
					"number_of_episodes": 76,
					"seasons": []map[string]any{
						{
							"season_number": 1,
							"name":          "第 1 季",
							"episode_count": 76,
							"air_date":      "2023-09-25",
							"poster_path":   "/season1_mirror.jpg",
						},
					},
				})
			default:
				http.NotFound(w, r)
			}
		}))
		defer tmdbAPISrv.Close()

		mgr, dir := newTestPosterConfigManager(t, func(cfg *config.Config) {
			cfg.TMDB.Domain = tmdbAPISrv.URL
			cfg.TMDB.ImageDomain = mirrorSrv.URL
			cfg.TMDB.APIKey = "tmdb-test-key"
			cfg.TMDB.Language = "zh-CN"
		})
		st, err := store.Open(filepath.Join(dir, "test.db"))
		if err != nil {
			t.Fatalf("open store: %v", err)
		}
		t.Cleanup(func() { _ = st.Close() })

		subSvc := subscribe.NewService(mgr, st, nil, nil, nil, nil)
		analyzer := ai.NewAnalyzer(mgr, st)
		adapter := &serverSubscribeAdapter{
			svc:     subSvc,
			st:      st,
			ai:      analyzer,
			cfgMgr:  mgr,
			posters: newPosterCache(mgr),
		}

		// Allowlist checks with custom config.
		cfgSnap := mgr.ReadOnly()
		if !isAllowedPublicPosterURLForConfig(mirrorSrv.URL+"/custom/direct.png", cfgSnap) {
			t.Fatalf("expected configured TMDB.ImageDomain host to be allowed")
		}
		if isAllowedPublicPosterURL(mirrorSrv.URL + "/custom/direct.png") {
			t.Fatalf("without config, arbitrary custom host without /t/p/ must not be allowed")
		}
		if !isAllowedStoredPosterURLForConfig(mirrorSrv.URL+"/custom/direct.png", cfgSnap) {
			t.Fatalf("expected stored poster URL on configured TMDB.ImageDomain to be allowed")
		}

		// ProxyAllowedPoster works on custom TMDB.ImageDomain and blocks unrelated host.
		data, ct, _, err := adapter.ProxyAllowedPoster(context.Background(), mirrorSrv.URL+"/custom/direct.png")
		if err != nil || len(data) == 0 || ct != "image/png" {
			t.Fatalf("ProxyAllowedPoster on configured mirror failed: len=%d ct=%q err=%v", len(data), ct, err)
		}
		if _, _, _, err := adapter.ProxyAllowedPoster(context.Background(), "https://evil.example.com/a.jpg"); err == nil {
			t.Fatalf("expected disallowed host to fail ProxyAllowedPoster")
		}

		// ResolveSubscriptionPoster falls back to TMDB using custom ImageDomain (/t/p/w342/...).
		movieSubID, err := subSvc.AddOrUpdate(&model.Subscription{
			Title:     "奥本海默",
			Year:      "2023",
			MediaType: model.MediaTypeMovie,
			State:     "active",
		})
		if err != nil {
			t.Fatalf("create movie subscription: %v", err)
		}
		pData, pCT, _, err := adapter.ResolveSubscriptionPoster(context.Background(), movieSubID)
		if err != nil || len(pData) == 0 || pCT != "image/png" {
			t.Fatalf("ResolveSubscriptionPoster via TMDB mirror failed: len=%d ct=%q err=%v", len(pData), pCT, err)
		}
		if mirrorPosterHits.Load() < 2 {
			t.Fatalf("expected mirror server to serve both proxy and TMDB fallback posters, hits=%d", mirrorPosterHits.Load())
		}

		// GetDetail populates TV season poster URL using custom TMDB.ImageDomain.
		tvSubID, err := subSvc.AddOrUpdate(&model.Subscription{
			Title:     "仙逆",
			Year:      "2023",
			MediaType: model.MediaTypeTV,
			TMDBID:    "231542",
			Season:    1,
			State:     "active",
		})
		if err != nil {
			t.Fatalf("create tv subscription: %v", err)
		}
		detail, err := adapter.GetDetail(context.Background(), tvSubID)
		if err != nil || detail == nil || len(detail.Seasons) == 0 {
			t.Fatalf("GetDetail failed: detail=%+v err=%v", detail, err)
		}
		wantSeasonPoster := fmt.Sprintf("%s/t/p/w342/season1_mirror.jpg", strings.TrimRight(mirrorSrv.URL, "/"))
		if detail.Seasons[0].PosterURL != wantSeasonPoster {
			t.Fatalf("season[0].PosterURL = %q, want %q", detail.Seasons[0].PosterURL, wantSeasonPoster)
		}
	})
}

func TestNormalizeExternalPosterURLAndAllowlistHosts(t *testing.T) {
	t.Run("normalizeExternalPosterURL", func(t *testing.T) {
		gotDouban := normalizeExternalPosterURL("  https://img9-sign.doubanio.com/view/photo/s_ratio_poster/public/p12345.jpg?sign=abc  ")
		wantDouban := "https://img1.doubanio.com/view/photo/m_ratio_poster/public/p12345.jpg"
		if gotDouban != wantDouban {
			t.Fatalf("douban normalized = %q, want %q", gotDouban, wantDouban)
		}

		gotQnmob := normalizeExternalPosterURL("https://qnmob3.doubanio.com/view/photo/large/public/p67890.jpg")
		wantQnmob := "https://img1.doubanio.com/view/photo/m_ratio_poster/public/p67890.jpg"
		if gotQnmob != wantQnmob {
			t.Fatalf("qnmob normalized = %q, want %q", gotQnmob, wantQnmob)
		}

		bgmURL := "https://lain.bgm.tv/pic/cover/l/ab/cd/12345.jpg?v=1"
		if got := normalizeExternalPosterURL(bgmURL); got != bgmURL {
			t.Fatalf("bgm URL mutated: got %q, want %q", got, bgmURL)
		}

		fanartURL := "https://assets.fanart.tv/fanart/movies/123/hdmovielogo/logo.png"
		if got := normalizeExternalPosterURL(fanartURL); got != fanartURL {
			t.Fatalf("fanart URL mutated: got %q, want %q", got, fanartURL)
		}
	})

	t.Run("allowlist checks for tmdb douban bgm fanart and rejected hosts", func(t *testing.T) {
		allowedPublic := []string{
			"https://image.tmdb.org/t/p/w342/poster.jpg",
			"https://img1.doubanio.com/view/photo/m_ratio_poster/public/p1.jpg",
			"https://lain.bgm.tv/pic/cover/l/11/22/33.jpg",
			"https://img.bgm.tv/pic/cover/l/11/22/33.jpg",
			"https://ASSETS.FANART.TV/fanart/movies/1/hdmovielogo/a.png",
		}
		for _, u := range allowedPublic {
			if !isAllowedPublicPosterURL(u) {
				t.Errorf("isAllowedPublicPosterURL(%q) = false, want true", u)
			}
			if !isAllowedStoredPosterURL(u) {
				t.Errorf("isAllowedStoredPosterURL(%q) = false, want true", u)
			}
		}

		disallowedPublic := []string{
			"",
			"javascript:alert(1)",
			"ftp://image.tmdb.org/t/p/w342/a.jpg",
			"https://user:pass@image.tmdb.org/t/p/w342/a.jpg",
			"https://evilbgm.tv/pic/cover/1.jpg",
			"https://assets.fanart.tv.evil.com/a.png",
			"https://evil.doubanio.com.attacker.org/a.jpg",
			"https://example.com/poster.jpg",
			"http://192.168.1.5:8080/t/p/w500/migrated.jpg",
			"http://127.0.0.1:8080/t/p/w500/local.jpg",
			"http://[::1]:8080/t/p/w500/local6.jpg",
			"http://169.254.169.254/t/p/latest/meta-data",
		}
		for _, u := range disallowedPublic {
			if isAllowedPublicPosterURL(u) {
				t.Errorf("isAllowedPublicPosterURL(%q) = true, want false", u)
			}
			if isAllowedStoredPosterURL(u) {
				t.Errorf("isAllowedStoredPosterURL(%q) = true, want false", u)
			}
		}

		// Custom self-hosted mirror URLs require explicit TMDB.ImageDomain match (host + port).
		mirrorCfg := &config.Config{TMDB: config.TMDBConfig{ImageDomain: "http://192.168.1.5:8080/t/p"}}
		if !isAllowedStoredPosterURLForConfig("http://192.168.1.5:8080/t/p/w500/migrated.jpg", mirrorCfg) {
			t.Errorf("expected configured TMDB.ImageDomain mirror URL to be allowed by isAllowedStoredPosterURLForConfig")
		}
		if isAllowedStoredPosterURLForConfig("http://192.168.1.5:9090/t/p/w500/migrated.jpg", mirrorCfg) {
			t.Errorf("unexpected different-port URL allowed for configured TMDB.ImageDomain")
		}
		if isAllowedStoredPosterURLForConfig("http://127.0.0.1:8080/t/p/w500/local.jpg", mirrorCfg) {
			t.Errorf("unexpected loopback URL allowed when TMDB.ImageDomain points elsewhere")
		}
		// Link-local metadata IPs are unconditionally blocked even if configured.
		linkLocalCfg := &config.Config{TMDB: config.TMDBConfig{ImageDomain: "http://169.254.169.254"}}
		if isAllowedStoredPosterURLForConfig("http://169.254.169.254/t/p/w500/a.jpg", linkLocalCfg) {
			t.Errorf("link-local metadata IP must never be allowed")
		}
	})
}

func TestPosterRedirectSSRFBlocked(t *testing.T) {
	pngBytes := testMinimalPNGBytes()
	var internalHits atomic.Int32
	internalSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		internalHits.Add(1)
		w.Header().Set("Content-Type", "image/png")
		_, _ = w.Write(pngBytes)
	}))
	defer internalSrv.Close()

	allowedSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/to-loopback":
			http.Redirect(w, r, internalSrv.URL+"/secret.png", http.StatusFound)
		case "/to-metadata":
			http.Redirect(w, r, "http://169.254.169.254/latest/meta-data/", http.StatusFound)
		case "/to-evil":
			http.Redirect(w, r, "https://evil.example.com/poster.png", http.StatusFound)
		default:
			http.NotFound(w, r)
		}
	}))
	defer allowedSrv.Close()

	mgr, _ := newTestPosterConfigManager(t, func(cfg *config.Config) {
		cfg.TMDB.ImageDomain = allowedSrv.URL
	})
	pc := newPosterCache(mgr)
	adapter := &serverSubscribeAdapter{
		cfgMgr:  mgr,
		posters: pc,
	}

	for _, path := range []string{"/to-loopback", "/to-metadata", "/to-evil"} {
		t.Run(path, func(t *testing.T) {
			_, _, _, err := adapter.ProxyAllowedPoster(context.Background(), allowedSrv.URL+path)
			if err == nil {
				t.Fatalf("expected redirect SSRF for %s to be rejected", path)
			}
			if !strings.Contains(err.Error(), "not allowed") {
				t.Fatalf("expected redirect allowlist rejection for %s, got: %v", path, err)
			}
		})
	}
	if internalHits.Load() != 0 {
		t.Fatalf("disallowed loopback redirect target should receive 0 requests, got %d", internalHits.Load())
	}
}

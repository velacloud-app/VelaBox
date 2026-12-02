package fanart

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"velabox/internal/config"
	"velabox/internal/store"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func newTestConfigAndStore(t *testing.T, enabled bool, apiKey, baseURL string) (*config.Manager, *store.Store) {
	t.Helper()
	dir := t.TempDir()
	cfgMgr, err := config.NewManager(filepath.Join(dir, "config.yaml"))
	if err != nil {
		t.Fatalf("NewManager failed: %v", err)
	}
	cfg := cfgMgr.Get()
	cfg.Fanart.Enabled = enabled
	cfg.Fanart.APIKey = apiKey
	if baseURL != "" {
		cfg.Fanart.BaseURL = baseURL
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

func TestGetMovieArtworkRanking(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("api_key") != "fanart-test-key" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		switch r.URL.Path {
		case "/movies/27205":
			_, _ = w.Write([]byte(`{
				"name": "Inception",
				"tmdb_id": "27205",
				"hdmovielogo": [
					{"id": "1", "url": "http://assets.fanart.tv/fanart/movies/27205/hdmovielogo/en-top.png", "lang": "en", "likes": "99"},
					{"id": "2", "url": "http://assets.fanart.tv/fanart/movies/27205/hdmovielogo/cn-low.png", "lang": "cn", "likes": "50"},
					{"id": "3", "url": "http://assets.fanart.tv/fanart/movies/27205/hdmovielogo/zh-low.png", "lang": "zh", "likes": "3"},
					{"id": "4", "url": "http://assets.fanart.tv/fanart/movies/27205/hdmovielogo/zh-high.png", "lang": "zh", "likes": "12"}
				],
				"movielogo": [
					{"id": "5", "url": "http://assets.fanart.tv/fanart/movies/27205/movielogo/zh-sd.png", "lang": "zh", "likes": "999"}
				],
				"movieposter": [
					{"id": "6", "url": "http://assets.fanart.tv/fanart/movies/27205/movieposter/fr.jpg", "lang": "fr", "likes": 40},
					{"id": "7", "url": "http://assets.fanart.tv/fanart/movies/27205/movieposter/00.jpg", "lang": "00", "likes": 30},
					{"id": "8", "url": "http://assets.fanart.tv/fanart/movies/27205/movieposter/en.jpg", "lang": "en", "likes": 10},
					{"id": "9", "url": "http://assets.fanart.tv/fanart/movies/27205/movieposter/cn-best.jpg", "lang": "cn", "likes": "5"}
				],
				"moviebackground": [
					{"id": "10", "url": "http://assets.fanart.tv/fanart/movies/27205/moviebackground/zh.jpg", "lang": "zh", "likes": "99"},
					{"id": "11", "url": "http://assets.fanart.tv/fanart/movies/27205/moviebackground/00-low.jpg", "lang": "00", "likes": "2"},
					{"id": "12", "url": "http://assets.fanart.tv/fanart/movies/27205/moviebackground/empty-high.jpg", "lang": "", "likes": "8"}
				],
				"moviethumb": [
					{"id": "13", "url": "http://assets.fanart.tv/fanart/movies/27205/moviethumb/en-low.jpg", "lang": "en", "likes": "2"},
					{"id": "14", "url": "http://assets.fanart.tv/fanart/movies/27205/moviethumb/en-high.jpg", "lang": "en", "likes": "11"},
					{"id": "15", "url": "http://assets.fanart.tv/fanart/movies/27205/moviethumb/00.jpg", "lang": "00", "likes": "50"}
				]
			}`))
		case "/movies/tt0137523":
			// No hdmovielogo -> falls back to movielogo; backdrop prefers zh over en when 00/empty is absent.
			_, _ = w.Write([]byte(`{
				"name": "Fight Club",
				"imdb_id": "tt0137523",
				"movielogo": [
					{"id": "20", "url": "http://assets.fanart.tv/fanart/movies/550/movielogo/en.png", "lang": "en", "likes": "5"}
				],
				"moviebackground": [
					{"id": "21", "url": "http://assets.fanart.tv/fanart/movies/550/moviebackground/en.jpg", "lang": "en", "likes": "20"},
					{"id": "22", "url": "http://assets.fanart.tv/fanart/movies/550/moviebackground/zh.jpg", "lang": "zh", "likes": "1"}
				]
			}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	cfgMgr, st := newTestConfigAndStore(t, true, "fanart-test-key", srv.URL)
	client := NewClient(cfgMgr, st).WithHTTPClient(srv.Client())

	art, err := client.GetMovieArtwork(context.Background(), "27205")
	if err != nil {
		t.Fatalf("GetMovieArtwork(27205) failed: %v", err)
	}
	if art == nil {
		t.Fatal("expected non-nil Artwork")
	}
	if art.LogoURL != "https://assets.fanart.tv/fanart/movies/27205/hdmovielogo/zh-high.png" {
		t.Errorf("LogoURL = %q", art.LogoURL)
	}
	if art.PosterURL != "https://assets.fanart.tv/fanart/movies/27205/movieposter/cn-best.jpg" {
		t.Errorf("PosterURL = %q", art.PosterURL)
	}
	if art.BackdropURL != "https://assets.fanart.tv/fanart/movies/27205/moviebackground/empty-high.jpg" {
		t.Errorf("BackdropURL = %q", art.BackdropURL)
	}
	if art.ThumbURL != "https://assets.fanart.tv/fanart/movies/27205/moviethumb/en-high.jpg" {
		t.Errorf("ThumbURL = %q", art.ThumbURL)
	}

	// IMDb ID + movielogo fallback + zh backdrop preference over en
	art2, err := client.GetMovieArtwork(context.Background(), "tt0137523")
	if err != nil || art2 == nil {
		t.Fatalf("GetMovieArtwork(tt0137523) failed: art=%+v err=%v", art2, err)
	}
	if art2.LogoURL != "https://assets.fanart.tv/fanart/movies/550/movielogo/en.png" {
		t.Errorf("fallback movielogo = %q", art2.LogoURL)
	}
	if art2.BackdropURL != "https://assets.fanart.tv/fanart/movies/550/moviebackground/zh.jpg" {
		t.Errorf("zh backdrop = %q", art2.BackdropURL)
	}
}

func TestGetTVArtworkRanking(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("api_key") != "fanart-tv-key" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		switch r.URL.Path {
		case "/tv/81189":
			_, _ = w.Write([]byte(`{
				"name": "Breaking Bad",
				"thetvdb_id": "81189",
				"hdtvlogo": [
					{"id": "1", "url": "http://assets.fanart.tv/fanart/tv/81189/hdtvlogo/en-high.png", "lang": "en", "likes": "25"},
					{"id": "2", "url": "http://assets.fanart.tv/fanart/tv/81189/hdtvlogo/en-low.png", "lang": "en", "likes": "4"},
					{"id": "3", "url": "http://assets.fanart.tv/fanart/tv/81189/hdtvlogo/00.png", "lang": "00", "likes": "90"}
				],
				"clearlogo": [
					{"id": "4", "url": "http://assets.fanart.tv/fanart/tv/81189/clearlogo/zh.png", "lang": "zh", "likes": "100"}
				],
				"tvposter": [
					{"id": "5", "url": "http://assets.fanart.tv/fanart/tv/81189/tvposter/zh.jpg", "lang": "zh", "likes": "3"},
					{"id": "6", "url": "http://assets.fanart.tv/fanart/tv/81189/tvposter/en.jpg", "lang": "en", "likes": "99"}
				],
				"showbackground": [
					{"id": "7", "url": "http://assets.fanart.tv/fanart/tv/81189/showbackground/00.jpg", "lang": "00", "likes": "7"},
					{"id": "8", "url": "http://assets.fanart.tv/fanart/tv/81189/showbackground/en.jpg", "lang": "en", "likes": "50"}
				],
				"tvthumb": [
					{"id": "9", "url": "http://assets.fanart.tv/fanart/tv/81189/tvthumb/ja.jpg", "lang": "ja", "likes": "9"},
					{"id": "10", "url": "http://assets.fanart.tv/fanart/tv/81189/tvthumb/00.jpg", "lang": "00", "likes": "1"}
				]
			}`))
		case "/tv/400602":
			// Only clearlogo available -> should fall back cleanly.
			_, _ = w.Write([]byte(`{
				"name": "Frieren",
				"thetvdb_id": "400602",
				"clearlogo": [
					{"id": "11", "url": "http://assets.fanart.tv/fanart/tv/400602/clearlogo/zh.png", "lang": "zh", "likes": "6"}
				]
			}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	cfgMgr, st := newTestConfigAndStore(t, true, "fanart-tv-key", "")
	client := NewClient(cfgMgr, st).WithHTTPClient(srv.Client()).WithBaseURL(srv.URL)

	art, err := client.GetTVArtwork(context.Background(), "81189")
	if err != nil || art == nil {
		t.Fatalf("GetTVArtwork(81189) failed: art=%+v err=%v", art, err)
	}
	if art.LogoURL != "https://assets.fanart.tv/fanart/tv/81189/hdtvlogo/en-high.png" {
		t.Errorf("TV LogoURL = %q", art.LogoURL)
	}
	if art.PosterURL != "https://assets.fanart.tv/fanart/tv/81189/tvposter/zh.jpg" {
		t.Errorf("TV PosterURL = %q", art.PosterURL)
	}
	if art.BackdropURL != "https://assets.fanart.tv/fanart/tv/81189/showbackground/00.jpg" {
		t.Errorf("TV BackdropURL = %q", art.BackdropURL)
	}
	if art.ThumbURL != "https://assets.fanart.tv/fanart/tv/81189/tvthumb/00.jpg" {
		t.Errorf("TV ThumbURL = %q", art.ThumbURL)
	}

	art2, err := client.GetTVArtwork(context.Background(), "400602")
	if err != nil || art2 == nil {
		t.Fatalf("GetTVArtwork(400602) failed: art=%+v err=%v", art2, err)
	}
	if art2.LogoURL != "https://assets.fanart.tv/fanart/tv/400602/clearlogo/zh.png" {
		t.Errorf("TV clearlogo fallback = %q", art2.LogoURL)
	}
}

func TestArtworkNegativeCachingSingleflightAndDisabled(t *testing.T) {
	var hits404 atomic.Int32
	var hitsOK atomic.Int32
	var hits500 atomic.Int32
	gate := make(chan struct{})

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/movies/404404":
			hits404.Add(1)
			w.WriteHeader(http.StatusNotFound)
		case "/movies/200000":
			// 200 with empty artwork -> also negative-cached
			hits404.Add(1)
			_, _ = w.Write([]byte(`{"name": "Empty Movie"}`))
		case "/movies/500500":
			hits500.Add(1)
			w.WriteHeader(http.StatusInternalServerError)
		case "/tv/777":
			hitsOK.Add(1)
			<-gate
			_, _ = w.Write([]byte(`{
				"name": "Concurrent Show",
				"hdtvlogo": [{"url": "https://assets.fanart.tv/fanart/tv/777/hdtvlogo/zh.png", "lang": "zh", "likes": "5"}]
			}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	// Disabled / empty key / nil client guard checks.
	var nilClient *Client
	if art, err := nilClient.GetMovieArtwork(context.Background(), "550"); art != nil || err != nil {
		t.Fatalf("nil client expected (nil, nil), got (%+v, %v)", art, err)
	}

	cfgMgr, st := newTestConfigAndStore(t, false, "k1", srv.URL)
	client := NewClient(cfgMgr, st).WithHTTPClient(srv.Client())
	if art, err := client.GetMovieArtwork(context.Background(), "404404"); art != nil || err != nil {
		t.Fatalf("disabled client expected (nil, nil), got (%+v, %v)", art, err)
	}
	if hits404.Load() != 0 {
		t.Fatalf("disabled client must not make HTTP calls")
	}

	// Enable with empty API key -> still returns (nil, nil) without calls.
	cfg := cfgMgr.Get()
	cfg.Fanart.Enabled = true
	cfg.Fanart.APIKey = ""
	if err := cfgMgr.Update(cfg); err != nil {
		t.Fatalf("update config: %v", err)
	}
	if art, err := client.GetMovieArtwork(context.Background(), "404404"); art != nil || err != nil {
		t.Fatalf("empty API key expected (nil, nil), got (%+v, %v)", art, err)
	}

	// Configure valid key.
	cfg.Fanart.APIKey = "valid-key"
	if err := cfgMgr.Update(cfg); err != nil {
		t.Fatalf("update config: %v", err)
	}

	// 1. 404 negative caching persisted in SQLite kv_cache.
	if art, err := client.GetMovieArtwork(context.Background(), "404404"); art != nil || err != nil {
		t.Fatalf("404 expected (nil, nil), got (%+v, %v)", art, err)
	}
	if hits404.Load() != 1 {
		t.Fatalf("expected 1 upstream 404 call, got %d", hits404.Load())
	}
	freshClient := NewClient(cfgMgr, st).WithHTTPClient(srv.Client())
	if art, err := freshClient.GetMovieArtwork(context.Background(), "404404"); art != nil || err != nil {
		t.Fatalf("cached 404 expected (nil, nil), got (%+v, %v)", art, err)
	}
	if hits404.Load() != 1 {
		t.Fatalf("expected 0 new upstream calls after SQLite negative cache, got %d", hits404.Load())
	}

	// 2. Empty 200 payload is also negative-cached.
	if art, err := client.GetMovieArtwork(context.Background(), "200000"); art != nil || err != nil {
		t.Fatalf("empty 200 expected (nil, nil), got (%+v, %v)", art, err)
	}
	if hits404.Load() != 2 {
		t.Fatalf("expected 2 total miss calls, got %d", hits404.Load())
	}
	if art, err := freshClient.GetMovieArtwork(context.Background(), "200000"); art != nil || err != nil {
		t.Fatalf("cached empty 200 expected (nil, nil), got (%+v, %v)", art, err)
	}
	if hits404.Load() != 2 {
		t.Fatalf("expected SQLite negative cache hit for empty 200, got %d", hits404.Load())
	}

	// 3. 500 server error returns error and is NOT negative-cached.
	if art, err := client.GetMovieArtwork(context.Background(), "500500"); err == nil || art != nil {
		t.Fatalf("expected 500 error, got art=%+v err=%v", art, err)
	}
	if _, ok := st.CacheGet(buildCacheKey(srv.URL, "movie", "500500")); ok {
		t.Fatalf("500 error must not be negative-cached in SQLite")
	}

	// 4. Singleflight deduplication + SQLite positive cache persistence.
	const workers = 8
	var wg sync.WaitGroup
	results := make([]*Artwork, workers)
	errs := make([]error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			results[idx], errs[idx] = client.GetTVArtwork(context.Background(), "777")
		}(i)
	}
	time.Sleep(40 * time.Millisecond)
	close(gate)
	wg.Wait()

	if hitsOK.Load() != 1 {
		t.Fatalf("expected singleflight to make 1 upstream TV call, got %d", hitsOK.Load())
	}
	for i := 0; i < workers; i++ {
		if errs[i] != nil || results[i] == nil || results[i].LogoURL == "" {
			t.Fatalf("worker %d failed: art=%+v err=%v", i, results[i], errs[i])
		}
	}
	results[0].LogoURL = "MUTATED"

	cached, err := freshClient.GetTVArtwork(context.Background(), "777")
	if err != nil || cached == nil {
		t.Fatalf("fresh client SQLite cache read failed: art=%+v err=%v", cached, err)
	}
	if hitsOK.Load() != 1 {
		t.Fatalf("expected 0 new upstream calls after SQLite positive cache hit, got %d", hitsOK.Load())
	}
	if cached.LogoURL != "https://assets.fanart.tv/fanart/tv/777/hdtvlogo/zh.png" {
		t.Fatalf("cache mutation leaked: %+v", cached)
	}
}

func TestProxyFallbackToTMDBAndSOCKS5(t *testing.T) {
	cfgMgr, _ := newTestConfigAndStore(t, true, "key", "https://webservice.fanart.tv/v3")
	client := NewClient(cfgMgr, nil)

	remoteReq, _ := http.NewRequest(http.MethodGet, "https://webservice.fanart.tv/v3/movies/550?api_key=x", nil)
	localReq, _ := http.NewRequest(http.MethodGet, "http://127.0.0.1:8080/movies/550", nil)

	// 1. Fanart.Proxy empty -> falls back to TMDB.Proxy (socks5://)
	cfg := cfgMgr.Get()
	cfg.Fanart.Proxy = ""
	cfg.TMDB.Proxy = "socks5://192.168.1.2:1080"
	cfg.Fanart.TimeoutSeconds = 12
	if err := cfgMgr.Update(cfg); err != nil {
		t.Fatalf("update config: %v", err)
	}

	hc1, proxy1, err := client.clientFor(cfgMgr.ReadOnly())
	if err != nil {
		t.Fatalf("clientFor fallback failed: %v", err)
	}
	if proxy1 != "socks5://192.168.1.2:1080" {
		t.Fatalf("effective proxy = %q, want TMDB proxy", proxy1)
	}
	tr1 := hc1.Transport.(*http.Transport)
	gotRemote, err := tr1.Proxy(remoteReq)
	if err != nil || gotRemote == nil || gotRemote.String() != "socks5://192.168.1.2:1080" {
		t.Fatalf("expected TMDB socks5 proxy for remote host, got url=%v err=%v", gotRemote, err)
	}
	if gotLocal, err := tr1.Proxy(localReq); err != nil || gotLocal != nil {
		t.Fatalf("expected loopback bypass, got url=%v err=%v", gotLocal, err)
	}

	// 2. Fanart.Proxy set (socks:// alias) -> overrides TMDB.Proxy and normalizes to socks5://
	cfg.Fanart.Proxy = "socks://10.0.0.5:1080"
	if err := cfgMgr.Update(cfg); err != nil {
		t.Fatalf("update fanart proxy: %v", err)
	}
	hc2, proxy2, err := client.clientFor(cfgMgr.ReadOnly())
	if err != nil {
		t.Fatalf("clientFor fanart override failed: %v", err)
	}
	if hc2 == hc1 {
		t.Fatal("expected recreated http.Client when effective proxy changes")
	}
	if proxy2 != "socks://10.0.0.5:1080" {
		t.Fatalf("effective proxy = %q, want fanart proxy override", proxy2)
	}
	tr2 := hc2.Transport.(*http.Transport)
	gotRemote2, err := tr2.Proxy(remoteReq)
	if err != nil || gotRemote2 == nil || gotRemote2.String() != "socks5://10.0.0.5:1080" {
		t.Fatalf("expected normalized socks5://10.0.0.5:1080, got url=%v err=%v", gotRemote2, err)
	}
}

func TestSecretScrubbing(t *testing.T) {
	const (
		secretKey   = "fanart-super-secret-api-key-98765"
		secretPass  = "proxy-ultra-secret-pass-4321"
		secretProxy = "socks5://alice:" + secretPass + "@192.168.1.9:1080"
	)

	cfgMgr, _ := newTestConfigAndStore(t, true, secretKey, "https://webservice.fanart.tv/v3")
	cfg := cfgMgr.Get()
	cfg.Fanart.Proxy = secretProxy
	if err := cfgMgr.Update(cfg); err != nil {
		t.Fatalf("update config: %v", err)
	}

	failingHC := &http.Client{
		Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			return nil, &url.Error{
				Op:  "Get",
				URL: req.URL.String(),
				Err: errors.New("proxyconnect tcp: dial " + secretProxy + " refused with api_key=" + secretKey),
			}
		}),
	}

	client := NewClient(cfgMgr, nil).WithHTTPClient(failingHC)

	_, err := client.GetMovieArtwork(context.Background(), "550")
	if err == nil {
		t.Fatal("expected transport error")
	}
	errMsg := err.Error()
	if strings.Contains(errMsg, secretKey) {
		t.Fatalf("api_key leaked in GetMovieArtwork error: %s", errMsg)
	}
	if strings.Contains(errMsg, secretPass) {
		t.Fatalf("proxy password leaked in GetMovieArtwork error: %s", errMsg)
	}

	ok, detail, tcErr := client.TestConnection(context.Background(), "", "", "")
	if ok || tcErr == nil {
		t.Fatalf("expected TestConnection failure, got ok=%v detail=%q err=%v", ok, detail, tcErr)
	}
	for _, s := range []string{detail, tcErr.Error()} {
		if strings.Contains(s, secretKey) {
			t.Fatalf("api_key leaked in TestConnection output: %s", s)
		}
		if strings.Contains(s, secretPass) {
			t.Fatalf("proxy password leaked in TestConnection output: %s", s)
		}
	}
}

func TestTestConnection(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/movies/550" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		switch r.URL.Query().Get("api_key") {
		case "good-key":
			_, _ = w.Write([]byte(`{"name": "Fight Club", "tmdb_id": "550"}`))
		case "bad-key":
			w.WriteHeader(http.StatusUnauthorized)
		default:
			w.WriteHeader(http.StatusBadGateway)
		}
	}))
	defer srv.Close()

	cfgMgr, _ := newTestConfigAndStore(t, false, "", srv.URL)
	client := NewClient(cfgMgr, nil).WithHTTPClient(srv.Client())

	// 1. Missing API key
	ok, detail, err := client.TestConnection(context.Background(), srv.URL, "", "")
	if ok || err != nil || detail == "" {
		t.Fatalf("missing key: got ok=%v detail=%q err=%v", ok, detail, err)
	}

	// 2. Valid override key succeeds even when Fanart is not yet enabled in config.
	ok, detail, err = client.TestConnection(context.Background(), srv.URL, "good-key", "socks5://192.168.1.2:1080")
	if !ok || err != nil || !strings.Contains(detail, "Fight Club") {
		t.Fatalf("valid key: got ok=%v detail=%q err=%v", ok, detail, err)
	}

	// 3. Invalid key (401)
	ok, detail, err = client.TestConnection(context.Background(), srv.URL, "bad-key", "")
	if ok || err != nil || !strings.Contains(detail, "401") {
		t.Fatalf("bad key: got ok=%v detail=%q err=%v", ok, detail, err)
	}

	// 4. Invalid proxy scheme returns scrubbed error
	ok, detail, err = client.TestConnection(context.Background(), srv.URL, "good-key", "ftp://u:secret-pw@192.168.1.2:21")
	if ok || err == nil {
		t.Fatalf("invalid proxy: got ok=%v detail=%q err=%v", ok, detail, err)
	}
	if strings.Contains(detail, "secret-pw") || strings.Contains(err.Error(), "secret-pw") {
		t.Fatalf("proxy secret leaked: detail=%q err=%v", detail, err)
	}
}

package ai

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"velabox/internal/config"
	"velabox/internal/model"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func TestTMDBEnUSFallbackErrorNotNegativeCached(t *testing.T) {
	var zhCalls atomic.Int32
	var enCalls atomic.Int32
	var failEn atomic.Bool
	failEn.Store(true)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/3/search/tv" {
			http.NotFound(w, r)
			return
		}
		lang := r.URL.Query().Get("language")
		if strings.EqualFold(lang, "en-US") {
			enCalls.Add(1)
			if failEn.Load() {
				http.Error(w, "upstream overloaded", http.StatusServiceUnavailable)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"results": []map[string]any{
					{
						"id":                231542,
						"name":              "Renegade Immortal",
						"original_name":     "仙逆",
						"first_air_date":    "2023-09-25",
						"genre_ids":         []int{16},
						"origin_country":    []string{"CN"},
						"original_language": "zh",
						"popularity":        85.0,
					},
				},
			})
			return
		}
		zhCalls.Add(1)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"results": []map[string]any{
				{
					"id":                231542,
					"name":              "仙逆",
					"original_name":     "仙逆",
					"first_air_date":    "2023-09-25",
					"genre_ids":         []int{16},
					"origin_country":    []string{"CN"},
					"original_language": "zh",
					"popularity":        85.0,
				},
			},
		})
	}))
	defer srv.Close()

	mgr, st := newTestAIConfig(t, false, "", "", srv.URL, "tmdb-secret-key")
	tc := NewTMDBClient(mgr, srv.Client())
	tc.SetStore(st)
	tc.retryWait = func(ctx context.Context, _ time.Duration) error { return ctx.Err() }

	// 1. en-US fallback fails with 503 -> must return error AND NOT store __TMDB_MISS__ in memory or kv_cache.
	info, err := tc.SearchAndVerify(context.Background(), "Renegade Immortal", "", model.MediaTypeTV)
	if err == nil || info != nil {
		t.Fatalf("expected en-US fallback error (nil info), got info=%+v err=%v", info, err)
	}
	if zhCalls.Load() != 1 || enCalls.Load() != tmdbMaxRetries+1 {
		t.Fatalf("unexpected call counts during failing fallback: zh=%d en=%d", zhCalls.Load(), enCalls.Load())
	}

	cacheKey := buildTMDBSearchCacheKey(strings.TrimRight(srv.URL, "/"), "zh-CN", false, "Renegade Immortal", "")
	if _, hit := tc.getSearchMemCache(cacheKey); hit {
		t.Fatalf("transient en-US fallback error must NOT be negative-cached in memory")
	}
	if raw, ok := st.CacheGet(cacheKey); ok {
		t.Fatalf("transient en-US fallback error must NOT be negative-cached in kv_cache, got %q", raw)
	}

	// 2. Once en-US recovers, subsequent SearchAndVerify must succeed and map back to zh-CN result by ID.
	failEn.Store(false)
	info2, err := tc.SearchAndVerify(context.Background(), "Renegade Immortal", "", model.MediaTypeTV)
	if err != nil || info2 == nil {
		t.Fatalf("expected recovery after en-US succeeds, got info=%+v err=%v", info2, err)
	}
	if info2.TMDBID != "231542" || info2.Title != "仙逆" || info2.MediaType != model.MediaTypeAnime {
		t.Fatalf("unexpected recovered TMDBInfo: %+v", info2)
	}
	if zhCalls.Load() != 2 || enCalls.Load() != tmdbMaxRetries+2 {
		t.Fatalf("expected recovery to re-query zh-CN and en-US once, got zh=%d en=%d", zhCalls.Load(), enCalls.Load())
	}
}

func TestTMDBDoGetJSONRetriesTransportErrors(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"results": []map[string]any{
				{
					"id":                872585,
					"title":             "奥本海默",
					"original_title":    "Oppenheimer",
					"release_date":      "2023-07-19",
					"genre_ids":         []int{18},
					"origin_country":    []string{"US"},
					"original_language": "en",
					"popularity":        100.0,
				},
			},
		})
	}))
	defer srv.Close()

	t.Run("transient transport error retries with backoff and succeeds", func(t *testing.T) {
		var attempts atomic.Int32
		hc := &http.Client{
			Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
				n := attempts.Add(1)
				if n <= 2 {
					return nil, &url.Error{Op: "Get", URL: req.URL.String(), Err: io.ErrUnexpectedEOF}
				}
				return srv.Client().Transport.RoundTrip(req)
			}),
		}

		mgr, _ := newTestAIConfig(t, false, "", "", srv.URL, "tmdb-secret-123")
		tc := NewTMDBClient(mgr, hc)
		var waits []time.Duration
		tc.retryWait = func(ctx context.Context, d time.Duration) error {
			waits = append(waits, d)
			return ctx.Err()
		}

		info, err := tc.SearchAndVerify(context.Background(), "Oppenheimer", "2023", model.MediaTypeMovie)
		if err != nil || info == nil || info.TMDBID != "872585" {
			t.Fatalf("expected transport retry success, got info=%+v err=%v", info, err)
		}
		if attempts.Load() != 3 {
			t.Fatalf("expected 3 attempts (2 transport errors + 1 success), got %d", attempts.Load())
		}
		wantWaits := []time.Duration{tmdbDefaultBackoff, 2 * tmdbDefaultBackoff}
		if len(waits) != len(wantWaits) || waits[0] != wantWaits[0] || waits[1] != wantWaits[1] {
			t.Fatalf("unexpected transport retry waits: got %v, want %v", waits, wantWaits)
		}
	})

	t.Run("persistent transport error stops after max retries and scrubs API key", func(t *testing.T) {
		var attempts atomic.Int32
		secret := "tmdb-super-secret-xyz"
		hc := &http.Client{
			Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
				attempts.Add(1)
				return nil, &url.Error{Op: "Get", URL: req.URL.String(), Err: errors.New("connection reset by peer")}
			}),
		}

		mgr, _ := newTestAIConfig(t, false, "", "", srv.URL, secret)
		tc := NewTMDBClient(mgr, hc)
		var waits []time.Duration
		tc.retryWait = func(ctx context.Context, d time.Duration) error {
			waits = append(waits, d)
			return ctx.Err()
		}

		info, err := tc.SearchAndVerify(context.Background(), "Dune", "2021", model.MediaTypeMovie)
		if err == nil || info != nil {
			t.Fatalf("expected persistent transport error, got info=%+v err=%v", info, err)
		}
		if attempts.Load() != tmdbMaxRetries+1 || len(waits) != tmdbMaxRetries {
			t.Fatalf("expected %d attempts and %d waits, got attempts=%d waits=%d",
				tmdbMaxRetries+1, tmdbMaxRetries, attempts.Load(), len(waits))
		}
		if strings.Contains(err.Error(), secret) {
			t.Fatalf("API key leaked in transport error: %v", err)
		}
	})

	t.Run("canceled context does not retry transport error", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		var attempts atomic.Int32
		hc := &http.Client{
			Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
				attempts.Add(1)
				cancel()
				return nil, &url.Error{Op: "Get", URL: req.URL.String(), Err: context.Canceled}
			}),
		}

		mgr, _ := newTestAIConfig(t, false, "", "", srv.URL, "tmdb-key")
		tc := NewTMDBClient(mgr, hc)
		var waits []time.Duration
		tc.retryWait = func(ctx context.Context, d time.Duration) error {
			waits = append(waits, d)
			return ctx.Err()
		}

		_, err := tc.SearchAndVerify(ctx, "Interstellar", "2014", model.MediaTypeMovie)
		if err == nil {
			t.Fatal("expected error on canceled context")
		}
		if attempts.Load() != 1 || len(waits) != 0 {
			t.Fatalf("expected 1 attempt and 0 waits when ctx canceled, got attempts=%d waits=%d", attempts.Load(), len(waits))
		}
	})
}

func TestTMDBImageSelectionHelpers(t *testing.T) {
	t.Run("include_image_language deduplicates and includes fallbacks", func(t *testing.T) {
		got := buildTMDBIncludeImageLanguages("zh-CN")
		want := "zh-CN,zh,zh-TW,zh-HK,null,en"
		if got != want {
			t.Fatalf("buildTMDBIncludeImageLanguages(zh-CN) = %q, want %q", got, want)
		}
		gotJA := buildTMDBIncludeImageLanguages("ja-JP")
		wantJA := "ja-JP,ja,zh,zh-CN,zh-TW,zh-HK,null,en"
		if gotJA != wantJA {
			t.Fatalf("buildTMDBIncludeImageLanguages(ja-JP) = %q, want %q", gotJA, wantJA)
		}
		gotEmpty := buildTMDBIncludeImageLanguages("")
		wantEmpty := "zh,zh-CN,zh-TW,zh-HK,null,en"
		if gotEmpty != wantEmpty {
			t.Fatalf("buildTMDBIncludeImageLanguages('') = %q, want %q", gotEmpty, wantEmpty)
		}
	})

	t.Run("selectBestTMDBPoster ranking and tie-breakers", func(t *testing.T) {
		imgs := []tmdbImageAsset{
			{FilePath: "no-slash.jpg", ISO6391: "zh", VoteAverage: 9.9, VoteCount: 100, Width: 2000},
			{FilePath: "/", ISO6391: "zh", VoteAverage: 9.9, VoteCount: 100, Width: 2000},
			{FilePath: "/en_poster.jpg", ISO6391: "en", VoteAverage: 9.5, VoteCount: 200, Width: 2000},
			{FilePath: "/textless.jpg", ISO6391: "", VoteAverage: 9.0, VoteCount: 50, Width: 2000},
			{FilePath: "/zh_tw.jpg", ISO6391: "zh-TW", VoteAverage: 8.8, VoteCount: 40, Width: 1500},
			{FilePath: "/zh_cn_low.jpg", ISO6391: "zh", ISO31661: "CN", VoteAverage: 5.5, VoteCount: 10, Width: 1000},
			{FilePath: "/zh_cn_high_votes.jpg", ISO6391: "zh", VoteAverage: 5.5, VoteCount: 25, Width: 1000},
			{FilePath: "/zh_cn_best.jpg", ISO6391: "zh-CN", VoteAverage: 5.5, VoteCount: 25, Width: 2000},
		}
		if got := selectBestTMDBPoster(imgs, "zh-CN", "/fallback.jpg"); got != "/zh_cn_best.jpg" {
			t.Fatalf("selectBestTMDBPoster = %q, want /zh_cn_best.jpg", got)
		}
		// Fallback when no zh-CN/zh exists: zh-TW > textless > en > other.
		if got := selectBestTMDBPoster(imgs[:5], "zh-CN", "/fallback.jpg"); got != "/zh_tw.jpg" {
			t.Fatalf("expected zh-TW poster, got %q", got)
		}
		if got := selectBestTMDBPoster(imgs[:4], "zh-CN", "/fallback.jpg"); got != "/textless.jpg" {
			t.Fatalf("expected textless poster, got %q", got)
		}
		if got := selectBestTMDBPoster(imgs[:2], "zh-CN", "/fallback.jpg"); got != "/fallback.jpg" {
			t.Fatalf("expected fallback poster, got %q", got)
		}
	})

	t.Run("selectBestTMDBBackdrop prefers textless HD", func(t *testing.T) {
		imgs := []tmdbImageAsset{
			{FilePath: "/zh_hd.jpg", ISO6391: "zh", VoteAverage: 9.2, VoteCount: 100, Width: 1920},
			{FilePath: "/en_hd.jpg", ISO6391: "en", VoteAverage: 9.5, VoteCount: 120, Width: 3840},
			{FilePath: "/textless_sd.jpg", ISO6391: "", VoteAverage: 9.9, VoteCount: 500, Width: 780},
			{FilePath: "/textless_hd_1280.jpg", ISO6391: "null", VoteAverage: 6.5, VoteCount: 20, Width: 1280},
			{FilePath: "/textless_hd_1920.jpg", ISO6391: "", VoteAverage: 6.5, VoteCount: 20, Width: 1920},
		}
		if got := selectBestTMDBBackdrop(imgs, "zh-CN", "/fallback_bg.jpg"); got != "/textless_hd_1920.jpg" {
			t.Fatalf("selectBestTMDBBackdrop = %q, want /textless_hd_1920.jpg", got)
		}
		// Without textless, prefer zh over en.
		if got := selectBestTMDBBackdrop(imgs[:2], "zh-CN", "/fallback_bg.jpg"); got != "/zh_hd.jpg" {
			t.Fatalf("expected zh backdrop when textless absent, got %q", got)
		}
		// Empty list falls back.
		if got := selectBestTMDBBackdrop(nil, "zh-CN", "/fallback_bg.jpg"); got != "/fallback_bg.jpg" {
			t.Fatalf("expected fallback backdrop, got %q", got)
		}
	})

	t.Run("selectBestTMDBLogo prefers zh PNG over SVG and follows language hierarchy", func(t *testing.T) {
		imgs := []tmdbImageAsset{
			{FilePath: "/ja_logo.png", ISO6391: "ja", VoteAverage: 9.0, VoteCount: 30, Width: 1000},
			{FilePath: "/null_logo.png", ISO6391: "", VoteAverage: 8.5, VoteCount: 30, Width: 1000},
			{FilePath: "/en_logo.png", ISO6391: "en", VoteAverage: 9.2, VoteCount: 80, Width: 1200},
			{FilePath: "/zh_tw_logo.png", ISO6391: "zh", ISO31661: "TW", VoteAverage: 8.0, VoteCount: 20, Width: 800},
			{FilePath: "/zh_logo.svg", ISO6391: "zh", VoteAverage: 9.9, VoteCount: 200, Width: 2000},
			{FilePath: "/zh_logo.png", ISO6391: "zh-CN", VoteAverage: 5.0, VoteCount: 5, Width: 600},
		}
		if got := selectBestTMDBLogo(imgs, "zh-CN"); got != "/zh_logo.png" {
			t.Fatalf("selectBestTMDBLogo = %q, want /zh_logo.png", got)
		}
		// Without zh-CN/zh: zh-TW > en > null > ja.
		if got := selectBestTMDBLogo(imgs[:4], "zh-CN"); got != "/zh_tw_logo.png" {
			t.Fatalf("expected zh-TW logo, got %q", got)
		}
		if got := selectBestTMDBLogo(imgs[:3], "zh-CN"); got != "/en_logo.png" {
			t.Fatalf("expected en logo, got %q", got)
		}
		if got := selectBestTMDBLogo(imgs[:2], "zh-CN"); got != "/null_logo.png" {
			t.Fatalf("expected textless logo, got %q", got)
		}
		if got := selectBestTMDBLogo(nil, "zh-CN"); got != "" {
			t.Fatalf("expected empty logo, got %q", got)
		}
	})
}

func TestTMDBGetMovieAndTVDetailsSelectBestImagesAndExternalIDs(t *testing.T) {
	var movieCalls atomic.Int32
	var tvCalls atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/3/movie/872585":
			movieCalls.Add(1)
			if got := r.URL.Query().Get("append_to_response"); got != "credits,images" {
				t.Errorf("movie append_to_response = %q, want credits,images", got)
			}
			if got := r.URL.Query().Get("include_image_language"); got != "zh-CN,zh,zh-TW,zh-HK,null,en" {
				t.Errorf("movie include_image_language = %q", got)
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":                872585,
				"imdb_id":           "tt15398776",
				"title":             "奥本海默",
				"original_title":    "Oppenheimer",
				"release_date":      "2023-07-19",
				"runtime":           181,
				"poster_path":       "/fallback_movie_poster.jpg",
				"backdrop_path":     "/fallback_movie_bg.jpg",
				"original_language": "en",
				"images": map[string]any{
					"posters": []map[string]any{
						{"file_path": "/en_poster.jpg", "iso_639_1": "en", "vote_average": 9.5, "vote_count": 100, "width": 2000},
						{"file_path": "/zh_poster_best.jpg", "iso_639_1": "zh", "vote_average": 6.2, "vote_count": 15, "width": 1500},
						{"file_path": "/zh_tw_poster.jpg", "iso_639_1": "zh-TW", "vote_average": 8.0, "vote_count": 30, "width": 1500},
					},
					"backdrops": []map[string]any{
						{"file_path": "/zh_bg.jpg", "iso_639_1": "zh", "vote_average": 9.0, "vote_count": 40, "width": 1920},
						{"file_path": "/clean_bg_sd.jpg", "iso_639_1": nil, "vote_average": 9.8, "vote_count": 60, "width": 780},
						{"file_path": "/clean_bg_hd.jpg", "iso_639_1": nil, "vote_average": 7.5, "vote_count": 20, "width": 1920},
					},
					"logos": []map[string]any{
						{"file_path": "/zh_logo.svg", "iso_639_1": "zh", "vote_average": 9.5, "vote_count": 50, "width": 1000},
						{"file_path": "/zh_logo.png", "iso_639_1": "zh", "vote_average": 6.0, "vote_count": 10, "width": 800},
						{"file_path": "/en_logo.png", "iso_639_1": "en", "vote_average": 9.0, "vote_count": 90, "width": 1200},
					},
				},
			})
		case "/3/tv/231542":
			tvCalls.Add(1)
			if got := r.URL.Query().Get("append_to_response"); got != "credits,images,external_ids" {
				t.Errorf("tv append_to_response = %q, want credits,images,external_ids", got)
			}
			if got := r.URL.Query().Get("include_image_language"); got != "zh-CN,zh,zh-TW,zh-HK,null,en" {
				t.Errorf("tv include_image_language = %q", got)
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":                 231542,
				"name":               "仙逆",
				"original_name":      "仙逆",
				"first_air_date":     "2023-09-25",
				"poster_path":        "/fallback_tv_poster.jpg",
				"backdrop_path":      "/fallback_tv_bg.jpg",
				"number_of_seasons":  1,
				"number_of_episodes": 76,
				"external_ids": map[string]any{
					"imdb_id": "tt29345678",
					"tvdb_id": 438901,
				},
				"images": map[string]any{
					"posters": []map[string]any{
						{"file_path": "/tv_en_poster.jpg", "iso_639_1": "en", "vote_average": 8.0, "vote_count": 40, "width": 1200},
						{"file_path": "/tv_zh_poster.jpg", "iso_639_1": "zh-CN", "vote_average": 7.0, "vote_count": 12, "width": 1000},
					},
					"backdrops": []map[string]any{
						{"file_path": "/tv_en_bg.jpg", "iso_639_1": "en", "vote_average": 8.5, "vote_count": 50, "width": 1920},
						{"file_path": "/tv_clean_bg.jpg", "iso_639_1": "", "vote_average": 7.0, "vote_count": 10, "width": 1920},
					},
					"logos": []map[string]any{
						{"file_path": "/tv_zh_logo.svg", "iso_639_1": "zh", "vote_average": 9.0, "vote_count": 10, "width": 1000},
						{"file_path": "/tv_zh_logo.png", "iso_639_1": "zh", "vote_average": 6.5, "vote_count": 8, "width": 900},
					},
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	mgr, st := newTestAIConfig(t, false, "", "", srv.URL, "tmdb-key-123")
	tc := NewTMDBClient(mgr, srv.Client())
	tc.SetStore(st)

	// Seed stale v1 cache entries to verify v2 keys bypass old cached JSON cleanly.
	_ = st.CacheSet("tmdb:movie_detail:v1:zh-cn:872585", `{"tmdb_id":"872585","poster_path":"/stale_v1.jpg"}`, time.Hour)
	_ = st.CacheSet("tmdb:tv_detail:v1:"+strings.ToLower(strings.TrimRight(srv.URL, "/"))+":zh-cn:231542", `{"tmdb_id":"231542","poster_path":"/stale_tv_v1.jpg"}`, time.Hour)

	md, err := tc.GetMovieDetails(context.Background(), "872585")
	if err != nil || md == nil {
		t.Fatalf("GetMovieDetails failed: md=%+v err=%v", md, err)
	}
	if md.PosterPath != "/zh_poster_best.jpg" {
		t.Fatalf("movie PosterPath = %q, want /zh_poster_best.jpg", md.PosterPath)
	}
	if md.BackdropPath != "/clean_bg_hd.jpg" {
		t.Fatalf("movie BackdropPath = %q, want /clean_bg_hd.jpg", md.BackdropPath)
	}
	if md.LogoPath != "/zh_logo.png" {
		t.Fatalf("movie LogoPath = %q, want /zh_logo.png", md.LogoPath)
	}
	// Second movie call should hit v2 SQLite cache.
	mdCached, err := tc.GetMovieDetails(context.Background(), "872585")
	if err != nil || mdCached == nil || mdCached.LogoPath != "/zh_logo.png" || movieCalls.Load() != 1 {
		t.Fatalf("expected cached v2 movie details, calls=%d md=%+v err=%v", movieCalls.Load(), mdCached, err)
	}

	tvd, err := tc.GetTVDetails(context.Background(), "231542")
	if err != nil || tvd == nil {
		t.Fatalf("GetTVDetails failed: tvd=%+v err=%v", tvd, err)
	}
	if tvd.IMDBID != "tt29345678" || tvd.TVDBID != "438901" {
		t.Fatalf("unexpected TV external_ids: imdb=%q tvdb=%q", tvd.IMDBID, tvd.TVDBID)
	}
	if tvd.PosterPath != "/tv_zh_poster.jpg" || tvd.BackdropPath != "/tv_clean_bg.jpg" || tvd.LogoPath != "/tv_zh_logo.png" {
		t.Fatalf("unexpected TV images: poster=%q backdrop=%q logo=%q", tvd.PosterPath, tvd.BackdropPath, tvd.LogoPath)
	}
	// Second TV call should hit v2 SQLite cache with external_ids and logo intact.
	tvdCached, err := tc.GetTVDetails(context.Background(), "231542")
	if err != nil || tvdCached == nil || tvdCached.TVDBID != "438901" || tvdCached.LogoPath != "/tv_zh_logo.png" || tvCalls.Load() != 1 {
		t.Fatalf("expected cached v2 TV details, calls=%d tvd=%+v err=%v", tvCalls.Load(), tvdCached, err)
	}
}

func TestTMDBClientTestConnection(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/3/configuration" {
			http.NotFound(w, r)
			return
		}
		if r.URL.Query().Get("api_key") != "valid-tmdb-key" {
			http.Error(w, `{"status_message":"Invalid API key"}`, http.StatusUnauthorized)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"images": map[string]any{
				"secure_base_url": "https://image.tmdb.org/t/p/",
			},
		})
	}))
	defer srv.Close()

	mgr, _ := newTestAIConfig(t, false, "", "", srv.URL, "valid-tmdb-key")
	tc := NewTMDBClient(mgr, nil)

	t.Run("valid mock server direct", func(t *testing.T) {
		ok, msg, err := tc.TestConnection(context.Background(), srv.URL, "img.mirror.local", "valid-tmdb-key", "")
		if !ok || err != nil {
			t.Fatalf("TestConnection failed: ok=%v msg=%q err=%v", ok, msg, err)
		}
		if !strings.Contains(msg, "https://img.mirror.local/t/p") || !strings.Contains(msg, "直连") {
			t.Fatalf("unexpected TestConnection summary: %q", msg)
		}
	})

	t.Run("valid mock server with socks5 proxy scrubs proxy password in summary", func(t *testing.T) {
		ok, msg, err := tc.TestConnection(context.Background(), srv.URL, "", "valid-tmdb-key", "socks5://alice:topsecretpass@192.168.1.9:1080")
		if !ok || err != nil {
			t.Fatalf("TestConnection with socks5 failed: ok=%v msg=%q err=%v", ok, msg, err)
		}
		if strings.Contains(msg, "topsecretpass") {
			t.Fatalf("proxy password leaked in summary: %q", msg)
		}
		if !strings.Contains(msg, "socks5://alice:") || !strings.Contains(msg, "@192.168.1.9:1080") {
			t.Fatalf("expected scrubbed proxy in summary: %q", msg)
		}
	})

	t.Run("empty api key rejected", func(t *testing.T) {
		ok, _, err := tc.TestConnection(context.Background(), srv.URL, "", "  ", "")
		if ok || err == nil {
			t.Fatalf("expected error for empty api key, got ok=%v err=%v", ok, err)
		}
	})

	t.Run("invalid proxy scheme rejected and secrets scrubbed", func(t *testing.T) {
		ok, msg, err := tc.TestConnection(context.Background(), srv.URL, "", "api-secret-999", "ftp://bob:secretpass123@192.168.1.2:21")
		if ok || err == nil {
			t.Fatalf("expected error for invalid proxy scheme, got ok=%v err=%v", ok, err)
		}
		if strings.Contains(msg, "secretpass123") || strings.Contains(err.Error(), "secretpass123") {
			t.Fatalf("proxy secret leaked: msg=%q err=%v", msg, err)
		}
		if strings.Contains(msg, "api-secret-999") || strings.Contains(err.Error(), "api-secret-999") {
			t.Fatalf("api key leaked: msg=%q err=%v", msg, err)
		}
	})

	t.Run("invalid image domain rejected", func(t *testing.T) {
		ok, _, err := tc.TestConnection(context.Background(), srv.URL, "ftp://bad.mirror", "valid-tmdb-key", "")
		if ok || err == nil {
			t.Fatalf("expected error for invalid image domain, got ok=%v err=%v", ok, err)
		}
	})

	t.Run("connection error scrubs API key", func(t *testing.T) {
		closedSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
		closedURL := closedSrv.URL
		closedSrv.Close()

		secretKey := "tmdb-super-secret+key/777"
		ok, msg, err := tc.TestConnection(context.Background(), closedURL, "", secretKey, "")
		if ok || err == nil {
			t.Fatalf("expected error against closed server, got ok=%v err=%v", ok, err)
		}
		for _, text := range []string{msg, err.Error()} {
			if strings.Contains(text, secretKey) || strings.Contains(text, url.QueryEscape(secretKey)) {
				t.Fatalf("API key leaked in error output: %q", text)
			}
		}
	})
}

func TestTMDBClientForProxySchemesAndLoopbackBypass(t *testing.T) {
	mgr, _ := newTestAIConfig(t, false, "", "", "", "")
	tc := NewTMDBClient(mgr, nil)

	cases := []struct {
		name     string
		proxy    string
		wantURL  string
	}{
		{name: "http", proxy: "http://192.168.1.2:7890", wantURL: "http://192.168.1.2:7890"},
		{name: "https", proxy: "https://user:pass@192.168.1.2:8443", wantURL: "https://user:pass@192.168.1.2:8443"},
		{name: "socks5", proxy: "socks5://192.168.1.2:1080", wantURL: "socks5://192.168.1.2:1080"},
		{name: "socks5h", proxy: "socks5h://192.168.1.2:1080", wantURL: "socks5h://192.168.1.2:1080"},
		{name: "socks alias", proxy: "socks://192.168.1.2:1080", wantURL: "socks5://192.168.1.2:1080"},
	}

	remoteReq, _ := http.NewRequest(http.MethodGet, "https://api.tmdb.org/3/configuration", nil)
	localReq, _ := http.NewRequest(http.MethodGet, "http://127.0.0.1:8080/3/configuration", nil)

	for _, tcCase := range cases {
		t.Run(tcCase.name, func(t *testing.T) {
			hc := tc.clientFor(config.TMDBConfig{Proxy: tcCase.proxy, TimeoutSeconds: 15})
			tr, ok := hc.Transport.(*http.Transport)
			if !ok || tr == nil || tr.Proxy == nil {
				t.Fatalf("expected *http.Transport with Proxy func for %q", tcCase.proxy)
			}
			gotRemote, err := tr.Proxy(remoteReq)
			if err != nil || gotRemote == nil || gotRemote.String() != tcCase.wantURL {
				t.Fatalf("remote proxy = %v (err=%v), want %s", gotRemote, err, tcCase.wantURL)
			}
			gotLocal, err := tr.Proxy(localReq)
			if err != nil || gotLocal != nil {
				t.Fatalf("expected loopback bypass, got %v err=%v", gotLocal, err)
			}
		})
	}
}

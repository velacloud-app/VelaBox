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

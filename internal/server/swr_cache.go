package server

import (
	"context"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"
)

const (
	slowRequestThreshold = 300 * time.Millisecond

	brushStatsFreshTTL   = 3 * time.Second
	brushStatsStaleTTL   = 30 * time.Second
	qbStatusFreshTTL     = 3 * time.Second
	qbStatusStaleTTL     = 30 * time.Second
	embyStatusFreshTTL   = 15 * time.Second
	embyStatusStaleTTL   = 90 * time.Second
	storageStatusFresh   = 15 * time.Second
	storageStatusStale   = 90 * time.Second
	largePacksFreshTTL   = 60 * time.Second
	largePacksStaleTTL   = 5 * time.Minute
	maxLargePacksKeySize = 32
)

type swrFlight[T any] struct {
	done       chan struct{}
	gen        uint64
	val        T
	err        error
	waiters    int
	background bool
	cancel     context.CancelFunc
}

// swrCache is a lightweight, zero-dependency in-process Stale-While-Revalidate cache
// with singleflight coalescing and generation-guarded invalidation.
//   - age < freshTTL: returns cached value immediately.
//   - freshTTL <= age < staleTTL: returns stale value immediately and refreshes once in background.
//   - cold, invalidated, or age >= staleTTL: coalesces callers on a single live fetch.
// Errors are never cached.
type swrCache[T any] struct {
	mu           sync.Mutex
	freshTTL     time.Duration
	staleTTL     time.Duration
	fetchTimeout time.Duration
	nowFn        func() time.Time

	gen    uint64
	hasVal bool
	val    T
	at     time.Time
	flight *swrFlight[T]
}

func newSWRCache[T any](freshTTL, staleTTL, fetchTimeout time.Duration) *swrCache[T] {
	if staleTTL < freshTTL {
		staleTTL = freshTTL
	}
	if fetchTimeout <= 0 {
		fetchTimeout = 10 * time.Second
	}
	return &swrCache[T]{
		freshTTL:     freshTTL,
		staleTTL:     staleTTL,
		fetchTimeout: fetchTimeout,
		nowFn:        time.Now,
	}
}

func (c *swrCache[T]) now() time.Time {
	if c.nowFn != nil {
		return c.nowFn()
	}
	return time.Now()
}

// Invalidate clears any cached snapshot and prevents older in-flight fetches from repopulating it.
func (c *swrCache[T]) Invalidate() {
	if c == nil {
		return
	}
	var zero T
	c.mu.Lock()
	c.gen++
	c.hasVal = false
	c.val = zero
	c.at = time.Time{}
	c.flight = nil
	c.mu.Unlock()
}

// Get returns a cached value when fresh, serves stale while refreshing asynchronously when
// within staleTTL, or runs a singleflight live fetch on cold miss / forceRefresh.
func (c *swrCache[T]) Get(ctx context.Context, forceRefresh bool, fetch func(context.Context) (T, error)) (T, error) {
	var zero T
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	if c == nil || c.freshTTL <= 0 {
		return fetch(ctx)
	}
	if forceRefresh {
		c.Invalidate()
		c.mu.Lock()
		gen := c.gen
		c.mu.Unlock()

		val, err := fetch(ctx)
		if err != nil {
			return zero, err
		}
		c.mu.Lock()
		if c.gen == gen {
			c.hasVal = true
			c.val = val
			c.at = c.now()
		}
		c.mu.Unlock()
		return val, nil
	}

	now := c.now()
	c.mu.Lock()
	if c.hasVal {
		age := now.Sub(c.at)
		if age < c.freshTTL {
			val := c.val
			c.mu.Unlock()
			return val, nil
		}
		if c.staleTTL > c.freshTTL && age < c.staleTTL {
			val := c.val
			if c.flight == nil {
				c.startFlightLocked(true, fetch)
			}
			c.mu.Unlock()
			return val, nil
		}
	}

	if f := c.flight; f != nil {
		f.waiters++
		c.mu.Unlock()
		return c.waitFlight(ctx, f)
	}

	f := c.startFlightLocked(false, fetch)
	c.mu.Unlock()
	return c.waitFlight(ctx, f)
}

func (c *swrCache[T]) startFlightLocked(background bool, fetch func(context.Context) (T, error)) *swrFlight[T] {
	flightCtx, cancel := context.WithTimeout(context.Background(), c.fetchTimeout)
	waiters := 1
	if background {
		waiters = 0
	}
	f := &swrFlight[T]{
		done:       make(chan struct{}),
		gen:        c.gen,
		waiters:    waiters,
		background: background,
		cancel:     cancel,
	}
	c.flight = f

	go func() {
		defer cancel()
		val, err := fetch(flightCtx)

		c.mu.Lock()
		f.val = val
		f.err = err
		if err == nil && c.gen == f.gen {
			c.hasVal = true
			c.val = val
			c.at = c.now()
		}
		if c.flight == f {
			c.flight = nil
		}
		close(f.done)
		c.mu.Unlock()
	}()
	return f
}

func (c *swrCache[T]) waitFlight(ctx context.Context, f *swrFlight[T]) (T, error) {
	var zero T
	select {
	case <-f.done:
		return f.val, f.err
	case <-ctx.Done():
		c.mu.Lock()
		f.waiters--
		if !f.background && f.waiters <= 0 {
			if c.flight == f {
				c.flight = nil
			}
			f.cancel()
		}
		c.mu.Unlock()
		return zero, ctx.Err()
	}
}

// keyedSWRCache manages a bounded set of per-key SWR caches (e.g. M-Team large-packs query variants).
type keyedSWRCache[T any] struct {
	mu           sync.Mutex
	freshTTL     time.Duration
	staleTTL     time.Duration
	fetchTimeout time.Duration
	maxKeys      int
	entries      map[string]*swrCache[T]
}

func newKeyedSWRCache[T any](freshTTL, staleTTL, fetchTimeout time.Duration, maxKeys int) *keyedSWRCache[T] {
	if maxKeys <= 0 {
		maxKeys = 32
	}
	return &keyedSWRCache[T]{
		freshTTL:     freshTTL,
		staleTTL:     staleTTL,
		fetchTimeout: fetchTimeout,
		maxKeys:      maxKeys,
		entries:      make(map[string]*swrCache[T]),
	}
}

func (k *keyedSWRCache[T]) Get(ctx context.Context, key string, forceRefresh bool, fetch func(context.Context) (T, error)) (T, error) {
	k.mu.Lock()
	entry := k.entries[key]
	if entry == nil {
		if len(k.entries) >= k.maxKeys {
			k.entries = make(map[string]*swrCache[T])
		}
		entry = newSWRCache[T](k.freshTTL, k.staleTTL, k.fetchTimeout)
		k.entries[key] = entry
	}
	k.mu.Unlock()
	return entry.Get(ctx, forceRefresh, fetch)
}

func (k *keyedSWRCache[T]) InvalidateAll() {
	if k == nil {
		return
	}
	k.mu.Lock()
	for _, entry := range k.entries {
		entry.Invalidate()
	}
	k.entries = make(map[string]*swrCache[T])
	k.mu.Unlock()
}

func shouldSkipSlowRequestLog(path string) bool {
	if path == "/webdav" || strings.HasPrefix(path, "/webdav/") {
		return true
	}
	return strings.HasPrefix(path, "/api/v1/media/stream/") ||
		strings.HasPrefix(path, "/api/v1/media/remux/") ||
		strings.HasPrefix(path, "/api/v1/media/hls/")
}

func (s *Server) slowRequestMiddleware(next http.Handler) http.Handler {
	threshold := s.slowReqThreshold
	if threshold <= 0 {
		threshold = slowRequestThreshold
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if shouldSkipSlowRequestLog(r.URL.Path) {
			next.ServeHTTP(w, r)
			return
		}
		start := time.Now()
		tw, reused := w.(*statusTrackResponseWriter)
		if !reused {
			tw = &statusTrackResponseWriter{
				ResponseWriter: w,
				statusCode:     http.StatusOK,
			}
			next.ServeHTTP(tw, r)
		} else {
			next.ServeHTTP(w, r)
		}
		elapsed := time.Since(start)
		if elapsed >= threshold {
			slog.Warn("slow http request",
				"method", r.Method,
				"path", r.URL.Path,
				"status", tw.statusCode,
				"duration_ms", elapsed.Milliseconds(),
			)
		}
	})
}

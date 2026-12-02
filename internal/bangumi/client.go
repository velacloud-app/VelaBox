package bangumi

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"

	"velabox/internal/config"
	"velabox/internal/netutil"
	"velabox/internal/store"
)

const (
	defaultBaseURL        = "https://api.bgm.tv"
	defaultUserAgent      = "VelaBox/1.4 (https://github.com/velacloud/velabox)"
	defaultTimeoutSeconds = 15

	searchPositiveTTL   = 24 * time.Hour
	searchNegativeTTL   = 30 * time.Minute
	searchMemMaxEntries = 2048
	negativeSentinel    = "__BGM_MISS__"
	maxBodyBytes        = 4 * 1024 * 1024
	drainTailBytes      = 64 * 1024
	maxTags             = 5
)

// Subject represents normalized anime metadata returned by Bangumi.
type Subject struct {
	ID        int      `json:"id"`
	Name      string   `json:"name"`
	NameCN    string   `json:"name_cn"`
	Summary   string   `json:"summary"`
	Date      string   `json:"date"`
	Year      string   `json:"year"`
	Rating    float64  `json:"rating"`
	PosterURL string   `json:"poster_url"`
	Tags      []string `json:"tags,omitempty"`
}

type searchCacheEntry struct {
	subject   *Subject // nil indicates a cached negative miss
	expiresAt time.Time
}

type cacheEvictCandidate struct {
	key string
	exp time.Time
}

type sfCall[T any] struct {
	done    chan struct{}
	val     T
	err     error
	waiters int
	cancel  context.CancelFunc
}

type singleflightGroup[T any] struct {
	mu    sync.Mutex
	calls map[string]*sfCall[T]
}

func (g *singleflightGroup[T]) Do(ctx context.Context, key string, fn func(context.Context) (T, error)) (T, error) {
	if err := ctx.Err(); err != nil {
		var zero T
		return zero, err
	}
	g.mu.Lock()
	if g.calls == nil {
		g.calls = make(map[string]*sfCall[T])
	}
	if c, ok := g.calls[key]; ok {
		c.waiters++
		g.mu.Unlock()
		return g.wait(ctx, key, c)
	}
	workCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	c := &sfCall[T]{
		done:    make(chan struct{}),
		waiters: 1,
		cancel:  cancel,
	}
	g.calls[key] = c
	g.mu.Unlock()

	go func() {
		defer func() {
			cancel()
			g.mu.Lock()
			if g.calls[key] == c {
				delete(g.calls, key)
			}
			g.mu.Unlock()
			close(c.done)
		}()
		c.val, c.err = fn(workCtx)
	}()

	return g.wait(ctx, key, c)
}

func (g *singleflightGroup[T]) wait(ctx context.Context, key string, c *sfCall[T]) (T, error) {
	select {
	case <-c.done:
		return c.val, c.err
	case <-ctx.Done():
		g.mu.Lock()
		c.waiters--
		shouldCancel := c.waiters == 0
		if shouldCancel && g.calls[key] == c {
			delete(g.calls, key)
		}
		g.mu.Unlock()
		if shouldCancel {
			c.cancel()
		}
		var zero T
		return zero, ctx.Err()
	}
}

// Client queries Bangumi APIs for anime metadata with caching and singleflight deduplication.
type Client struct {
	cfgMgr *config.Manager
	store  *store.Store

	mu         sync.RWMutex
	httpClient *http.Client
	baseURL    string

	clientMu      sync.Mutex
	cachedClient  *http.Client
	cachedProxy   string
	cachedTimeout int

	cacheMu  sync.RWMutex
	memCache map[string]searchCacheEntry

	sf singleflightGroup[*Subject]
}

// NewClient creates a Bangumi API client backed by optional SQLite kv_cache storage.
func NewClient(cfgMgr *config.Manager, st *store.Store) *Client {
	return &Client{
		cfgMgr:   cfgMgr,
		store:    st,
		memCache: make(map[string]searchCacheEntry),
	}
}

// WithHTTPClient overrides the HTTP client (primarily for tests) and returns the Client for chaining.
func (c *Client) WithHTTPClient(hc *http.Client) *Client {
	if c == nil {
		return nil
	}
	c.mu.Lock()
	c.httpClient = hc
	c.mu.Unlock()
	return c
}

// WithBaseURL overrides the Bangumi API base URL (primarily for tests) and returns the Client for chaining.
func (c *Client) WithBaseURL(baseURL string) *Client {
	if c == nil {
		return nil
	}
	c.mu.Lock()
	c.baseURL = strings.TrimSpace(baseURL)
	c.mu.Unlock()
	return c
}

func (c *Client) resolveBaseURL(cfg config.BangumiConfig) string {
	c.mu.RLock()
	override := c.baseURL
	c.mu.RUnlock()
	if override != "" {
		return netutil.NormalizeBaseURL(override, defaultBaseURL)
	}
	return netutil.NormalizeBaseURL(cfg.BaseURL, defaultBaseURL)
}

func (c *Client) clientFor(cfg config.BangumiConfig) (*http.Client, error) {
	c.mu.RLock()
	custom := c.httpClient
	c.mu.RUnlock()
	if custom != nil {
		return custom, nil
	}

	timeout := cfg.TimeoutSeconds
	if timeout <= 0 {
		timeout = defaultTimeoutSeconds
	}
	proxyStr := strings.TrimSpace(cfg.Proxy)

	c.clientMu.Lock()
	defer c.clientMu.Unlock()
	if c.cachedClient != nil && c.cachedProxy == proxyStr && c.cachedTimeout == timeout {
		return c.cachedClient, nil
	}

	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.MaxIdleConns = 32
	tr.MaxIdleConnsPerHost = 8
	tr.IdleConnTimeout = 90 * time.Second
	if err := netutil.ApplyProxyToTransport(tr, proxyStr); err != nil {
		return nil, fmt.Errorf("bangumi: %w", err)
	}
	if c.cachedClient != nil {
		c.cachedClient.CloseIdleConnections()
	}
	c.cachedClient = &http.Client{
		Timeout:   time.Duration(timeout) * time.Second,
		Transport: tr,
	}
	c.cachedProxy = proxyStr
	c.cachedTimeout = timeout
	return c.cachedClient, nil
}

func cloneSubject(in *Subject) *Subject {
	if in == nil {
		return nil
	}
	cp := *in
	if len(in.Tags) > 0 {
		cp.Tags = append([]string(nil), in.Tags...)
	}
	return &cp
}

func buildCacheKey(baseURL, title, year string) string {
	normTitle := strings.ToLower(strings.Join(strings.Fields(strings.TrimSpace(title)), " "))
	h := sha256.New()
	h.Write([]byte(strings.ToLower(strings.TrimSpace(baseURL))))
	h.Write([]byte("|"))
	h.Write([]byte(normTitle))
	h.Write([]byte("|"))
	h.Write([]byte(strings.TrimSpace(year)))
	return "bangumi:anime:v1:" + hex.EncodeToString(h.Sum(nil))
}

func (c *Client) getMemCache(key string) (*Subject, bool) {
	c.cacheMu.RLock()
	entry, ok := c.memCache[key]
	c.cacheMu.RUnlock()
	if !ok || time.Now().After(entry.expiresAt) {
		return nil, false
	}
	return cloneSubject(entry.subject), true
}

func (c *Client) putMemCache(key string, subj *Subject, ttl time.Duration) {
	now := time.Now()
	c.cacheMu.Lock()
	if c.memCache == nil {
		c.memCache = make(map[string]searchCacheEntry)
	}
	if _, exists := c.memCache[key]; !exists && len(c.memCache) >= searchMemMaxEntries {
		evictTarget := searchMemMaxEntries / 10
		if evictTarget < 1 {
			evictTarget = 1
		}
		oldest := make([]cacheEvictCandidate, 0, len(c.memCache))
		for k, v := range c.memCache {
			if now.After(v.expiresAt) {
				delete(c.memCache, k)
				continue
			}
			oldest = append(oldest, cacheEvictCandidate{key: k, exp: v.expiresAt})
		}
		targetLen := searchMemMaxEntries - evictTarget
		if need := len(c.memCache) - targetLen; need > 0 && len(oldest) > 0 {
			sort.Slice(oldest, func(i, j int) bool {
				return oldest[i].exp.Before(oldest[j].exp)
			})
			if need < len(oldest) {
				oldest = oldest[:need]
			}
			for _, cand := range oldest {
				delete(c.memCache, cand.key)
			}
		}
	}
	c.memCache[key] = searchCacheEntry{
		subject:   cloneSubject(subj),
		expiresAt: now.Add(ttl),
	}
	c.cacheMu.Unlock()
}

func (c *Client) readCache(key string) (*Subject, bool) {
	if subj, hit := c.getMemCache(key); hit {
		return subj, true
	}
	if c.store != nil {
		if raw, ok := c.store.CacheGet(key); ok {
			if raw == negativeSentinel {
				c.putMemCache(key, nil, searchNegativeTTL)
				return nil, true
			}
			var cached Subject
			if err := json.Unmarshal([]byte(raw), &cached); err == nil && cached.ID > 0 {
				c.putMemCache(key, &cached, searchPositiveTTL)
				return cloneSubject(&cached), true
			}
		}
	}
	return nil, false
}

func (c *Client) storeCache(key string, subj *Subject) {
	if subj != nil {
		c.putMemCache(key, subj, searchPositiveTTL)
		if c.store != nil {
			if encoded, err := json.Marshal(subj); err == nil {
				_ = c.store.CacheSet(key, string(encoded), searchPositiveTTL)
			}
		}
		return
	}
	c.putMemCache(key, nil, searchNegativeTTL)
	if c.store != nil {
		_ = c.store.CacheSet(key, negativeSentinel, searchNegativeTTL)
	}
}

// SearchAnime searches Bangumi for an anime subject matching title and optional release year.
// Returns (nil, nil) when disabled, title is empty, or no candidate passes conservative verification.
func (c *Client) SearchAnime(ctx context.Context, title, year string) (*Subject, error) {
	if c == nil {
		return nil, nil
	}
	title = strings.TrimSpace(title)
	if title == "" {
		return nil, nil
	}
	cfg := c.cfgMgr.ReadOnly().Bangumi
	if !cfg.Enabled {
		return nil, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	baseURL := c.resolveBaseURL(cfg)
	trimYear := strings.TrimSpace(year)
	cacheKey := buildCacheKey(baseURL, title, trimYear)

	if cached, hit := c.readCache(cacheKey); hit {
		return cached, nil
	}

	subj, err := c.sf.Do(ctx, cacheKey, func(callCtx context.Context) (*Subject, error) {
		if cached, hit := c.readCache(cacheKey); hit {
			return cached, nil
		}

		hc, err := c.clientFor(cfg)
		if err != nil {
			return nil, err
		}

		items, err := c.fetchSearchCandidates(callCtx, hc, baseURL, title, cfg.Proxy)
		if err != nil {
			return nil, err
		}

		best := selectBestCandidate(title, trimYear, items)
		if best == nil {
			c.storeCache(cacheKey, nil)
			return nil, nil
		}

		res := best.toSubject()
		c.storeCache(cacheKey, res)
		return res, nil
	})
	if err != nil {
		return nil, err
	}
	return cloneSubject(subj), nil
}

// --- API Wire Types & Requests ---

type v0SearchRequest struct {
	Keyword string         `json:"keyword"`
	Filter  v0SearchFilter `json:"filter"`
}

type v0SearchFilter struct {
	Type []int `json:"type"`
}

type v0SearchResponse struct {
	Data []rawSubject `json:"data"`
}

type legacySearchResponse struct {
	Results int          `json:"results"`
	List    []rawSubject `json:"list"`
}

type rawImages struct {
	Large  string `json:"large"`
	Common string `json:"common"`
	Medium string `json:"medium"`
	Small  string `json:"small"`
	Grid   string `json:"grid"`
}

type rawRating struct {
	Score float64 `json:"score"`
	Total int     `json:"total"`
	Rank  int     `json:"rank"`
}

type rawTag struct {
	Name  string `json:"name"`
	Count int    `json:"count"`
}

func (t *rawTag) UnmarshalJSON(b []byte) error {
	b = bytes.TrimSpace(b)
	if len(b) == 0 || bytes.Equal(b, []byte("null")) {
		*t = rawTag{}
		return nil
	}
	if b[0] == '"' {
		var name string
		if err := json.Unmarshal(b, &name); err != nil {
			return err
		}
		t.Name = name
		t.Count = 0
		return nil
	}
	type alias rawTag
	var a alias
	if err := json.Unmarshal(b, &a); err != nil {
		return err
	}
	*t = rawTag(a)
	return nil
}

type rawSubject struct {
	ID      int        `json:"id"`
	Type    int        `json:"type"`
	Name    string     `json:"name"`
	NameCN  string     `json:"name_cn"`
	Summary string     `json:"summary"`
	Date    string     `json:"date"`
	AirDate string     `json:"air_date"`
	Score   float64    `json:"score"`
	Rating  *rawRating `json:"rating"`
	Image   string     `json:"image"`
	Images  *rawImages `json:"images"`
	Tags    []rawTag   `json:"tags"`
}

func (r *rawSubject) effectiveDate() string {
	if d := strings.TrimSpace(r.Date); d != "" {
		return d
	}
	return strings.TrimSpace(r.AirDate)
}

func (r *rawSubject) effectiveYear() string {
	d := r.effectiveDate()
	if len(d) < 4 {
		return ""
	}
	y := d[:4]
	for i := 0; i < 4; i++ {
		if y[i] < '0' || y[i] > '9' {
			return ""
		}
	}
	return y
}

func (r *rawSubject) effectiveRating() float64 {
	if r.Rating != nil && r.Rating.Score > 0 {
		return r.Rating.Score
	}
	if r.Score > 0 {
		return r.Score
	}
	return 0
}

func (r *rawSubject) effectivePoster() string {
	if r.Images != nil {
		for _, cand := range []string{r.Images.Large, r.Images.Common, r.Images.Medium} {
			if u := upgradeBangumiURL(cand); u != "" {
				return u
			}
		}
	}
	return upgradeBangumiURL(r.Image)
}

func (r *rawSubject) effectiveTags() []string {
	if len(r.Tags) == 0 {
		return nil
	}
	type tagEntry struct {
		name  string
		count int
		order int
	}
	byKey := make(map[string]int, len(r.Tags))
	dedup := make([]tagEntry, 0, len(r.Tags))
	for i, tg := range r.Tags {
		name := strings.TrimSpace(tg.Name)
		if name == "" {
			continue
		}
		key := strings.ToLower(name)
		if idx, exists := byKey[key]; exists {
			if tg.Count > dedup[idx].count {
				dedup[idx].count = tg.Count
			}
			continue
		}
		byKey[key] = len(dedup)
		dedup = append(dedup, tagEntry{name: name, count: tg.Count, order: i})
	}
	if len(dedup) == 0 {
		return nil
	}
	sort.SliceStable(dedup, func(i, j int) bool {
		if dedup[i].count != dedup[j].count {
			return dedup[i].count > dedup[j].count
		}
		return dedup[i].order < dedup[j].order
	})
	limit := maxTags
	if len(dedup) < limit {
		limit = len(dedup)
	}
	out := make([]string, limit)
	for i := 0; i < limit; i++ {
		out[i] = dedup[i].name
	}
	return out
}

func (r *rawSubject) toSubject() *Subject {
	return &Subject{
		ID:        r.ID,
		Name:      strings.TrimSpace(r.Name),
		NameCN:    strings.TrimSpace(r.NameCN),
		Summary:   strings.TrimSpace(r.Summary),
		Date:      r.effectiveDate(),
		Year:      r.effectiveYear(),
		Rating:    r.effectiveRating(),
		PosterURL: r.effectivePoster(),
		Tags:      r.effectiveTags(),
	}
}

func upgradeBangumiURL(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	lower := strings.ToLower(s)
	const httpPrefix = "http://lain.bgm.tv"
	if strings.HasPrefix(lower, httpPrefix) {
		return "https://lain.bgm.tv" + s[len(httpPrefix):]
	}
	const protoRel = "//lain.bgm.tv"
	if strings.HasPrefix(lower, protoRel) {
		return "https:" + s
	}
	return s
}

func (c *Client) fetchSearchCandidates(ctx context.Context, hc *http.Client, baseURL, title, proxyStr string) ([]rawSubject, error) {
	v0Items, v0Status, v0Err := c.searchV0(ctx, hc, baseURL, title, proxyStr)
	if v0Err == nil && len(v0Items) > 0 {
		return v0Items, nil
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}

	v0CleanEmpty := v0Err == nil && v0Status >= 200 && v0Status < 300 && len(v0Items) == 0
	v0FallbackStatus := v0Status == http.StatusNotFound || v0Status == http.StatusMethodNotAllowed || v0Status >= 500
	shouldFallback := v0CleanEmpty || v0FallbackStatus || v0Err != nil
	if !shouldFallback {
		return v0Items, v0Err
	}

	legacyItems, legacyStatus, legacyErr := c.searchLegacy(ctx, hc, baseURL, title, proxyStr)
	if legacyErr == nil {
		return legacyItems, nil
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if legacyStatus == http.StatusNotFound && (v0CleanEmpty || v0Status == http.StatusNotFound || v0Status == http.StatusMethodNotAllowed) {
		return nil, nil
	}
	if v0CleanEmpty {
		// v0 already succeeded with an empty dataset; do not turn a missing/failing legacy fallback into an error.
		return nil, nil
	}
	if v0Err != nil {
		return nil, v0Err
	}
	return nil, legacyErr
}

func (c *Client) searchV0(ctx context.Context, hc *http.Client, baseURL, title, proxyStr string) ([]rawSubject, int, error) {
	payload, err := json.Marshal(v0SearchRequest{
		Keyword: title,
		Filter:  v0SearchFilter{Type: []int{2}},
	})
	if err != nil {
		return nil, 0, fmt.Errorf("bangumi: encode v0 search body: %w", err)
	}

	endpoint := baseURL + "/v0/search/subjects?limit=10"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(payload))
	if err != nil {
		return nil, 0, fmt.Errorf("bangumi: build v0 request: %w", scrubProxyErr(err, proxyStr))
	}
	req.Header.Set("User-Agent", defaultUserAgent)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")

	resp, err := hc.Do(req)
	if err != nil {
		return nil, 0, fmt.Errorf("bangumi: v0 request failed: %w", scrubProxyErr(err, proxyStr))
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, drainTailBytes))
		_ = resp.Body.Close()
	}()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, resp.StatusCode, fmt.Errorf("bangumi: v0 HTTP %d", resp.StatusCode)
	}

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxBodyBytes))
	if err != nil {
		return nil, resp.StatusCode, fmt.Errorf("bangumi: read v0 response: %w", scrubProxyErr(err, proxyStr))
	}
	body = bytes.TrimSpace(body)
	if len(body) == 0 {
		return nil, resp.StatusCode, errors.New("bangumi: empty v0 response")
	}

	var parsed v0SearchResponse
	if err := json.Unmarshal(body, &parsed); err != nil {
		return nil, resp.StatusCode, fmt.Errorf("bangumi: decode v0 response: %w", err)
	}
	return parsed.Data, resp.StatusCode, nil
}

func (c *Client) searchLegacy(ctx context.Context, hc *http.Client, baseURL, title, proxyStr string) ([]rawSubject, int, error) {
	endpoint := fmt.Sprintf("%s/search/subject/%s?type=2&responseGroup=large", baseURL, url.PathEscape(title))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, 0, fmt.Errorf("bangumi: build legacy request: %w", scrubProxyErr(err, proxyStr))
	}
	req.Header.Set("User-Agent", defaultUserAgent)
	req.Header.Set("Accept", "application/json")

	resp, err := hc.Do(req)
	if err != nil {
		return nil, 0, fmt.Errorf("bangumi: legacy request failed: %w", scrubProxyErr(err, proxyStr))
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, drainTailBytes))
		_ = resp.Body.Close()
	}()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, resp.StatusCode, fmt.Errorf("bangumi: legacy HTTP %d", resp.StatusCode)
	}

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxBodyBytes))
	if err != nil {
		return nil, resp.StatusCode, fmt.Errorf("bangumi: read legacy response: %w", scrubProxyErr(err, proxyStr))
	}
	body = bytes.TrimSpace(body)
	if len(body) == 0 || bytes.Equal(body, []byte("null")) {
		return nil, resp.StatusCode, nil
	}

	var parsed legacySearchResponse
	if err := json.Unmarshal(body, &parsed); err != nil {
		return nil, resp.StatusCode, fmt.Errorf("bangumi: decode legacy response: %w", err)
	}
	return parsed.List, resp.StatusCode, nil
}

// --- Conservative Candidate Verification ---

const (
	minBaseTitleScore  = 0.68
	minFinalMatchScore = 0.68
)

func selectBestCandidate(queryTitle, queryYear string, items []rawSubject) *rawSubject {
	if len(items) == 0 {
		return nil
	}
	qCompact, qTokens := normalizeTitle(queryTitle)
	if qCompact == "" {
		return nil
	}
	qYearInt := parseYear4(queryYear)

	var best *rawSubject
	bestScore := -1.0
	bestExactYear := false
	bestRating := -1.0
	bestHasPoster := false

	for i := range items {
		it := &items[i]
		if it.ID <= 0 {
			continue
		}
		// Reject explicitly non-anime entries (Bangumi type 2 = Anime).
		if it.Type != 0 && it.Type != 2 {
			continue
		}

		baseSim := maxCandidateSimilarity(qCompact, qTokens, it.NameCN, it.Name)
		if baseSim < minBaseTitleScore {
			continue
		}

		yearAdj := 0.0
		exactYear := false
		if qYearInt > 0 {
			if cYearInt := parseYear4(it.effectiveYear()); cYearInt > 0 {
				diff := cYearInt - qYearInt
				if diff < 0 {
					diff = -diff
				}
				switch {
				case diff == 0:
					yearAdj = 0.12
					exactYear = true
				case diff == 1:
					yearAdj = 0.03
				case diff == 2:
					yearAdj = -0.08
				default:
					yearAdj = -0.20
				}
			}
		}

		finalScore := baseSim + yearAdj
		if finalScore < minFinalMatchScore {
			continue
		}

		rating := it.effectiveRating()
		hasPoster := it.effectivePoster() != ""

		better := false
		switch {
		case best == nil:
			better = true
		case finalScore > bestScore+1e-9:
			better = true
		case absFloat(finalScore-bestScore) <= 1e-9:
			if exactYear != bestExactYear {
				better = exactYear
			} else if rating > bestRating+1e-9 {
				better = true
			} else if absFloat(rating-bestRating) <= 1e-9 && hasPoster && !bestHasPoster {
				better = true
			}
		}

		if better {
			best = it
			bestScore = finalScore
			bestExactYear = exactYear
			bestRating = rating
			bestHasPoster = hasPoster
		}
	}

	return best
}

func maxCandidateSimilarity(qCompact string, qTokens []string, candidates ...string) float64 {
	best := 0.0
	for _, cand := range candidates {
		cCompact, cTokens := normalizeTitle(cand)
		if cCompact == "" {
			continue
		}
		sim := computeTitleSimilarity(qCompact, qTokens, cCompact, cTokens)
		if sim > best {
			best = sim
		}
		if best >= 1.0 {
			return 1.0
		}
	}
	return best
}

func computeTitleSimilarity(qCompact string, qTokens []string, cCompact string, cTokens []string) float64 {
	if qCompact == cCompact {
		return 1.0
	}

	best := 0.0

	// 1. Substring / prefix match with conservative length and coverage ratio guards.
	qRunes := []rune(qCompact)
	cRunes := []rune(cCompact)
	shorter, longer := qCompact, cCompact
	ls, ll := len(qRunes), len(cRunes)
	if ls > ll {
		shorter, longer = cCompact, qCompact
		ls, ll = ll, ls
	}
	minSubLen := 4
	if containsCJK(shorter) {
		minSubLen = 2
	}
	if ls >= minSubLen && strings.Contains(longer, shorter) {
		ratio := float64(ls) / float64(ll)
		if strings.HasPrefix(longer, shorter) && ratio >= 0.40 {
			score := 0.55 + 0.40*ratio
			if score > best {
				best = score
			}
		} else if ratio >= 0.50 {
			score := 0.50 + 0.40*ratio
			if score > best {
				best = score
			}
		}
	}

	// 2. Token Dice similarity (effective for multi-word Latin/mixed titles with minor word differences).
	if len(qTokens) >= 2 && len(cTokens) >= 2 {
		if sim := tokenDiceSimilarity(qTokens, cTokens); sim > best {
			best = sim
		}
	}

	// 3. Rune-level normalized Levenshtein similarity.
	if sim := runeSimilarity(qRunes, cRunes); sim > best {
		best = sim
	}

	return best
}

func normalizeTitle(raw string) (compact string, tokens []string) {
	var compBuf strings.Builder
	var tokBuf strings.Builder
	flushTok := func() {
		if tokBuf.Len() > 0 {
			tokens = append(tokens, tokBuf.String())
			tokBuf.Reset()
		}
	}

	for _, r := range raw {
		// Convert full-width ASCII variants (！..～) and full-width space to half-width.
		if r >= 0xFF01 && r <= 0xFF5E {
			r -= 0xFEE0
		} else if r == 0x3000 {
			r = ' '
		}
		if r == '×' {
			r = 'x'
		}
		r = unicode.ToLower(r)

		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			compBuf.WriteRune(r)
			tokBuf.WriteRune(r)
		} else {
			flushTok()
		}
	}
	flushTok()
	return compBuf.String(), tokens
}

func tokenDiceSimilarity(a, b []string) float64 {
	if len(a) == 0 || len(b) == 0 {
		return 0
	}
	counts := make(map[string]int, len(a))
	for _, t := range a {
		counts[t]++
	}
	matches := 0
	for _, t := range b {
		if counts[t] > 0 {
			matches++
			counts[t]--
		}
	}
	return float64(2*matches) / float64(len(a)+len(b))
}

func runeSimilarity(ra, rb []rune) float64 {
	la, lb := len(ra), len(rb)
	if la == 0 || lb == 0 {
		return 0
	}
	prev := make([]int, lb+1)
	curr := make([]int, lb+1)
	for j := 0; j <= lb; j++ {
		prev[j] = j
	}
	for i := 1; i <= la; i++ {
		curr[0] = i
		for j := 1; j <= lb; j++ {
			cost := 1
			if ra[i-1] == rb[j-1] {
				cost = 0
			}
			m := prev[j] + 1
			if ins := curr[j-1] + 1; ins < m {
				m = ins
			}
			if sub := prev[j-1] + cost; sub < m {
				m = sub
			}
			curr[j] = m
		}
		prev, curr = curr, prev
	}
	maxLen := la
	if lb > maxLen {
		maxLen = lb
	}
	return 1.0 - float64(prev[lb])/float64(maxLen)
}

func containsCJK(s string) bool {
	for _, r := range s {
		if unicode.Is(unicode.Han, r) || unicode.Is(unicode.Hiragana, r) || unicode.Is(unicode.Katakana, r) || unicode.Is(unicode.Hangul, r) {
			return true
		}
	}
	return false
}

func parseYear4(s string) int {
	s = strings.TrimSpace(s)
	if len(s) < 4 {
		return 0
	}
	y, err := strconv.Atoi(s[:4])
	if err != nil || y < 1900 || y > 2100 {
		return 0
	}
	return y
}

func absFloat(v float64) float64 {
	if v < 0 {
		return -v
	}
	return v
}

// --- Secret Scrubbing ---

var reURLCreds = regexp.MustCompile(`([a-zA-Z][a-zA-Z0-9+.-]*://[^/\s:@]+:)([^/\s@]+)(@)`)

func scrubProxyString(msg, proxyStr string) string {
	msg = reURLCreds.ReplaceAllString(msg, "${1}***${3}")
	trimmed := strings.TrimSpace(proxyStr)
	if trimmed == "" {
		return msg
	}
	if scrubbed := netutil.ScrubProxySecret(trimmed); scrubbed != "" && scrubbed != trimmed {
		msg = strings.ReplaceAll(msg, trimmed, scrubbed)
	}
	if u, err := url.Parse(trimmed); err == nil && u != nil && u.User != nil {
		if pass, ok := u.User.Password(); ok && pass != "" {
			msg = strings.ReplaceAll(msg, pass, "***")
			if escaped := url.QueryEscape(pass); escaped != "" && escaped != pass {
				msg = strings.ReplaceAll(msg, escaped, "***")
			}
		}
	}
	return msg
}

func scrubProxyErr(err error, proxyStr string) error {
	if err == nil {
		return nil
	}
	var urlErr *url.Error
	if errors.As(err, &urlErr) && urlErr != nil {
		return &url.Error{
			Op:  urlErr.Op,
			URL: scrubProxyString(urlErr.URL, proxyStr),
			Err: scrubProxyErr(urlErr.Err, proxyStr),
		}
	}
	orig := err.Error()
	redacted := scrubProxyString(orig, proxyStr)
	if redacted == orig {
		return err
	}
	return errors.New(redacted)
}

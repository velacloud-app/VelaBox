package fanart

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

	"velabox/internal/config"
	"velabox/internal/netutil"
	"velabox/internal/store"
)

const (
	defaultBaseURL        = "https://webservice.fanart.tv/v3"
	defaultTimeoutSeconds = 15
	testConnectionMovieID = "550"

	artworkPositiveTTL   = 72 * time.Hour
	artworkNegativeTTL   = 6 * time.Hour
	artworkMemMaxEntries = 2048
	negativeSentinel     = "__FANART_MISS__"
	maxBodyBytes         = 4 * 1024 * 1024
	drainTailBytes       = 64 * 1024
)

// Artwork holds the highest-ranked Fanart.tv URLs selected for a movie or TV series.
type Artwork struct {
	LogoURL     string `json:"logo_url,omitempty"`
	PosterURL   string `json:"poster_url,omitempty"`
	BackdropURL string `json:"backdrop_url,omitempty"`
	ThumbURL    string `json:"thumb_url,omitempty"`
}

func (a *Artwork) isEmpty() bool {
	return a == nil || (a.LogoURL == "" && a.PosterURL == "" && a.BackdropURL == "" && a.ThumbURL == "")
}

type cacheEntry struct {
	artwork   *Artwork // nil represents a cached negative miss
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

// Client queries Fanart.tv v3 movie and TV artwork endpoints with SQLite kv_cache and singleflight deduplication.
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
	memCache map[string]cacheEntry

	sf singleflightGroup[*Artwork]
}

// NewClient constructs a Fanart.tv v3 client backed by optional SQLite kv_cache storage.
func NewClient(cfgMgr *config.Manager, st *store.Store) *Client {
	return &Client{
		cfgMgr:   cfgMgr,
		store:    st,
		memCache: make(map[string]cacheEntry),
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

// WithBaseURL overrides the Fanart.tv API base URL (primarily for tests) and returns the Client for chaining.
func (c *Client) WithBaseURL(baseURL string) *Client {
	if c == nil {
		return nil
	}
	c.mu.Lock()
	c.baseURL = strings.TrimSpace(baseURL)
	c.mu.Unlock()
	return c
}

func (c *Client) resolveBaseURL(override string, cfg config.FanartConfig) string {
	if trimmed := strings.TrimSpace(override); trimmed != "" {
		return netutil.NormalizeBaseURL(trimmed, defaultBaseURL)
	}
	c.mu.RLock()
	clientBase := c.baseURL
	c.mu.RUnlock()
	if clientBase != "" {
		return netutil.NormalizeBaseURL(clientBase, defaultBaseURL)
	}
	return netutil.NormalizeBaseURL(cfg.BaseURL, defaultBaseURL)
}

func effectiveProxy(cfg *config.Config) string {
	if cfg == nil {
		return ""
	}
	if p := strings.TrimSpace(cfg.Fanart.Proxy); p != "" {
		return p
	}
	return strings.TrimSpace(cfg.TMDB.Proxy)
}

func (c *Client) clientFor(cfg *config.Config) (*http.Client, string, error) {
	proxyStr := effectiveProxy(cfg)

	c.mu.RLock()
	custom := c.httpClient
	c.mu.RUnlock()
	if custom != nil {
		return custom, proxyStr, nil
	}

	timeout := defaultTimeoutSeconds
	if cfg != nil && cfg.Fanart.TimeoutSeconds > 0 {
		timeout = cfg.Fanart.TimeoutSeconds
	}

	c.clientMu.Lock()
	defer c.clientMu.Unlock()
	if c.cachedClient != nil && c.cachedProxy == proxyStr && c.cachedTimeout == timeout {
		return c.cachedClient, proxyStr, nil
	}

	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.MaxIdleConns = 32
	tr.MaxIdleConnsPerHost = 8
	tr.IdleConnTimeout = 90 * time.Second
	if err := netutil.ApplyProxyToTransport(tr, proxyStr); err != nil {
		return nil, proxyStr, fmt.Errorf("fanart: %w", err)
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
	return c.cachedClient, proxyStr, nil
}

func cloneArtwork(in *Artwork) *Artwork {
	if in == nil {
		return nil
	}
	cp := *in
	return &cp
}

func buildCacheKey(baseURL, kind, id string) string {
	h := sha256.New()
	h.Write([]byte(strings.ToLower(strings.TrimSpace(baseURL))))
	h.Write([]byte("|"))
	h.Write([]byte(kind))
	h.Write([]byte("|"))
	h.Write([]byte(strings.ToLower(strings.TrimSpace(id))))
	return "fanart:" + kind + ":v1:" + hex.EncodeToString(h.Sum(nil))
}

func (c *Client) getMemCache(key string) (*Artwork, bool) {
	c.cacheMu.RLock()
	entry, ok := c.memCache[key]
	c.cacheMu.RUnlock()
	if !ok || time.Now().After(entry.expiresAt) {
		return nil, false
	}
	return cloneArtwork(entry.artwork), true
}

func (c *Client) putMemCache(key string, art *Artwork, ttl time.Duration) {
	now := time.Now()
	c.cacheMu.Lock()
	if c.memCache == nil {
		c.memCache = make(map[string]cacheEntry)
	}
	if _, exists := c.memCache[key]; !exists && len(c.memCache) >= artworkMemMaxEntries {
		evictTarget := artworkMemMaxEntries / 10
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
		targetLen := artworkMemMaxEntries - evictTarget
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
	c.memCache[key] = cacheEntry{
		artwork:   cloneArtwork(art),
		expiresAt: now.Add(ttl),
	}
	c.cacheMu.Unlock()
}

func (c *Client) readCache(key string) (*Artwork, bool) {
	if art, hit := c.getMemCache(key); hit {
		return art, true
	}
	if c.store != nil {
		if raw, ok := c.store.CacheGet(key); ok {
			if raw == negativeSentinel {
				c.putMemCache(key, nil, artworkNegativeTTL)
				return nil, true
			}
			var cached Artwork
			if err := json.Unmarshal([]byte(raw), &cached); err == nil && !cached.isEmpty() {
				c.putMemCache(key, &cached, artworkPositiveTTL)
				return cloneArtwork(&cached), true
			}
		}
	}
	return nil, false
}

func (c *Client) storeCache(key string, art *Artwork) {
	if !art.isEmpty() {
		c.putMemCache(key, art, artworkPositiveTTL)
		if c.store != nil {
			if encoded, err := json.Marshal(art); err == nil {
				_ = c.store.CacheSet(key, string(encoded), artworkPositiveTTL)
			}
		}
		return
	}
	c.putMemCache(key, nil, artworkNegativeTTL)
	if c.store != nil {
		_ = c.store.CacheSet(key, negativeSentinel, artworkNegativeTTL)
	}
}

// GetMovieArtwork fetches the highest-ranked logo, poster, backdrop, and thumb for a movie
// identified by TMDB ID or IMDb ID via GET {baseURL}/movies/{id}?api_key={key}.
func (c *Client) GetMovieArtwork(ctx context.Context, tmdbOrIMDBID string) (*Artwork, error) {
	return c.getArtwork(ctx, "movie", "movies", tmdbOrIMDBID)
}

// GetTVArtwork fetches the highest-ranked logo, poster, backdrop, and thumb for a TV series
// identified by TheTVDB ID via GET {baseURL}/tv/{tvdbID}?api_key={key}.
func (c *Client) GetTVArtwork(ctx context.Context, tvdbID string) (*Artwork, error) {
	return c.getArtwork(ctx, "tv", "tv", tvdbID)
}

func (c *Client) getArtwork(ctx context.Context, kind, pathSegment, id string) (*Artwork, error) {
	if c == nil {
		return nil, nil
	}
	id = strings.TrimSpace(id)
	if id == "" {
		return nil, nil
	}
	cfg := c.cfgMgr.ReadOnly()
	if !cfg.Fanart.Enabled {
		return nil, nil
	}
	apiKey := strings.TrimSpace(cfg.Fanart.APIKey)
	if apiKey == "" {
		return nil, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	baseURL := c.resolveBaseURL("", cfg.Fanart)
	cacheKey := buildCacheKey(baseURL, kind, id)

	if cached, hit := c.readCache(cacheKey); hit {
		return cached, nil
	}

	art, err := c.sf.Do(ctx, cacheKey, func(callCtx context.Context) (*Artwork, error) {
		if cached, hit := c.readCache(cacheKey); hit {
			return cached, nil
		}

		hc, proxyStr, err := c.clientFor(cfg)
		if err != nil {
			return nil, scrubSecretErr(err, apiKey, proxyStr)
		}

		q := url.Values{}
		q.Set("api_key", apiKey)
		endpoint := fmt.Sprintf("%s/%s/%s?%s", baseURL, pathSegment, url.PathEscape(id), q.Encode())

		body, status, err := doGet(callCtx, hc, endpoint, apiKey, proxyStr)
		if err != nil {
			return nil, err
		}
		if status == http.StatusNotFound {
			c.storeCache(cacheKey, nil)
			return nil, nil
		}
		if status < 200 || status >= 300 {
			return nil, fmt.Errorf("fanart: %s HTTP %d", kind, status)
		}

		var selected *Artwork
		if kind == "movie" {
			var resp movieResponse
			if err := json.Unmarshal(body, &resp); err != nil {
				return nil, fmt.Errorf("fanart: decode movie response: %w", scrubSecretErr(err, apiKey, proxyStr))
			}
			selected = selectMovieArtwork(&resp)
		} else {
			var resp tvResponse
			if err := json.Unmarshal(body, &resp); err != nil {
				return nil, fmt.Errorf("fanart: decode tv response: %w", scrubSecretErr(err, apiKey, proxyStr))
			}
			selected = selectTVArtwork(&resp)
		}

		if selected.isEmpty() {
			c.storeCache(cacheKey, nil)
			return nil, nil
		}
		c.storeCache(cacheKey, selected)
		return selected, nil
	})
	if err != nil {
		return nil, err
	}
	return cloneArtwork(art), nil
}

// TestConnection verifies Fanart.tv connectivity and API key validity using optional overrides.
// Empty baseURL, apiKey, or proxy parameters fall back to the saved configuration (with proxy
// falling back to TMDB proxy if Fanart proxy is also unset).
func (c *Client) TestConnection(ctx context.Context, baseURL, apiKey, proxy string) (bool, string, error) {
	if c == nil {
		return false, "Fanart 客户端未初始化", errors.New("fanart: client is nil")
	}
	cfg := c.cfgMgr.ReadOnly()

	effectiveKey := strings.TrimSpace(apiKey)
	if effectiveKey == "" {
		effectiveKey = strings.TrimSpace(cfg.Fanart.APIKey)
	}
	if effectiveKey == "" {
		return false, "未配置 Fanart API Key", nil
	}

	effectiveBase := c.resolveBaseURL(baseURL, cfg.Fanart)
	effProxy := strings.TrimSpace(proxy)
	if effProxy == "" {
		effProxy = effectiveProxy(cfg)
	}

	timeout := time.Duration(defaultTimeoutSeconds) * time.Second
	if cfg.Fanart.TimeoutSeconds > 0 {
		timeout = time.Duration(cfg.Fanart.TimeoutSeconds) * time.Second
	}

	c.mu.RLock()
	custom := c.httpClient
	c.mu.RUnlock()

	var hc *http.Client
	if custom != nil {
		if effProxy != "" {
			if _, err := netutil.ParseProxyURL(effProxy); err != nil {
				scrubbed := scrubSecretErr(err, effectiveKey, effProxy)
				return false, "代理配置无效：" + scrubbed.Error(), scrubbed
			}
		}
		hc = custom
	} else {
		var err error
		hc, err = netutil.NewHTTPClient(effProxy, timeout)
		if err != nil {
			scrubbed := scrubSecretErr(err, effectiveKey, effProxy)
			return false, "代理配置无效：" + scrubbed.Error(), scrubbed
		}
		defer hc.CloseIdleConnections()
	}

	q := url.Values{}
	q.Set("api_key", effectiveKey)
	endpoint := fmt.Sprintf("%s/movies/%s?%s", effectiveBase, testConnectionMovieID, q.Encode())

	body, status, err := doGet(ctx, hc, endpoint, effectiveKey, effProxy)
	if err != nil {
		scrubbed := scrubSecretErr(err, effectiveKey, effProxy)
		return false, "连接失败：" + scrubbed.Error(), scrubbed
	}
	if status == http.StatusUnauthorized || status == http.StatusForbidden {
		return false, fmt.Sprintf("API Key 无效或无权限 (HTTP %d)", status), nil
	}
	if status != http.StatusOK {
		return false, fmt.Sprintf("连接失败：HTTP %d", status), nil
	}

	var resp movieResponse
	if err := json.Unmarshal(body, &resp); err != nil {
		scrubbed := scrubSecretErr(err, effectiveKey, effProxy)
		return false, "连接失败：响应解析错误", scrubbed
	}
	if name := strings.TrimSpace(resp.Name); name != "" {
		return true, fmt.Sprintf("连接成功 (%s)", name), nil
	}
	return true, "连接成功", nil
}

func doGet(ctx context.Context, hc *http.Client, endpoint, apiKey, proxyStr string) ([]byte, int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, 0, fmt.Errorf("fanart: build request: %w", scrubSecretErr(err, apiKey, proxyStr))
	}
	req.Header.Set("Accept", "application/json")

	resp, err := hc.Do(req)
	if err != nil {
		return nil, 0, fmt.Errorf("fanart: request failed: %w", scrubSecretErr(err, apiKey, proxyStr))
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, drainTailBytes))
		_ = resp.Body.Close()
	}()

	if resp.StatusCode == http.StatusNotFound || resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, resp.StatusCode, nil
	}

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxBodyBytes))
	if err != nil {
		return nil, resp.StatusCode, fmt.Errorf("fanart: read response: %w", scrubSecretErr(err, apiKey, proxyStr))
	}
	return body, resp.StatusCode, nil
}

// --- Fanart.tv v3 Wire Types & Ranking ---

type flexInt int

func (f *flexInt) UnmarshalJSON(b []byte) error {
	b = bytes.TrimSpace(b)
	if len(b) == 0 || bytes.Equal(b, []byte("null")) {
		*f = 0
		return nil
	}
	if b[0] == '"' {
		var s string
		if err := json.Unmarshal(b, &s); err != nil {
			return err
		}
		s = strings.TrimSpace(s)
		if s == "" {
			*f = 0
			return nil
		}
		n, err := strconv.Atoi(s)
		if err != nil {
			*f = 0
			return nil
		}
		*f = flexInt(n)
		return nil
	}
	var n int
	if err := json.Unmarshal(b, &n); err != nil {
		var fl float64
		if fErr := json.Unmarshal(b, &fl); fErr == nil {
			*f = flexInt(int(fl))
			return nil
		}
		return err
	}
	*f = flexInt(n)
	return nil
}

type assetItem struct {
	ID    string  `json:"id"`
	URL   string  `json:"url"`
	Lang  string  `json:"lang"`
	Likes flexInt `json:"likes"`
}

type movieResponse struct {
	Name            string      `json:"name"`
	TMDBID          string      `json:"tmdb_id"`
	IMDBID          string      `json:"imdb_id"`
	HDMovieLogo     []assetItem `json:"hdmovielogo"`
	MovieLogo       []assetItem `json:"movielogo"`
	MoviePoster     []assetItem `json:"movieposter"`
	MovieBackground []assetItem `json:"moviebackground"`
	MovieThumb      []assetItem `json:"moviethumb"`
}

type tvResponse struct {
	Name           string      `json:"name"`
	TheTVDBID      string      `json:"thetvdb_id"`
	HDTVLogo       []assetItem `json:"hdtvlogo"`
	ClearLogo      []assetItem `json:"clearlogo"`
	TVPoster       []assetItem `json:"tvposter"`
	ShowBackground []assetItem `json:"showbackground"`
	TVThumb        []assetItem `json:"tvthumb"`
}

func selectMovieArtwork(resp *movieResponse) *Artwork {
	if resp == nil {
		return &Artwork{}
	}
	logo := pickBestAsset(resp.HDMovieLogo, langRankTitle)
	if logo == "" {
		logo = pickBestAsset(resp.MovieLogo, langRankTitle)
	}
	return &Artwork{
		LogoURL:     logo,
		PosterURL:   pickBestAsset(resp.MoviePoster, langRankTitle),
		BackdropURL: pickBestAsset(resp.MovieBackground, langRankBackdrop),
		ThumbURL:    pickBestAsset(resp.MovieThumb, langRankTitle),
	}
}

func selectTVArtwork(resp *tvResponse) *Artwork {
	if resp == nil {
		return &Artwork{}
	}
	logo := pickBestAsset(resp.HDTVLogo, langRankTitle)
	if logo == "" {
		logo = pickBestAsset(resp.ClearLogo, langRankTitle)
	}
	return &Artwork{
		LogoURL:     logo,
		PosterURL:   pickBestAsset(resp.TVPoster, langRankTitle),
		BackdropURL: pickBestAsset(resp.ShowBackground, langRankBackdrop),
		ThumbURL:    pickBestAsset(resp.TVThumb, langRankTitle),
	}
}

func pickBestAsset(items []assetItem, rankFn func(string) int) string {
	bestURL := ""
	bestRank := 0
	bestLikes := 0
	found := false

	for _, it := range items {
		u := upgradeFanartURL(it.URL)
		if u == "" {
			continue
		}
		rank := rankFn(it.Lang)
		likes := int(it.Likes)
		if !found || rank < bestRank || (rank == bestRank && likes > bestLikes) {
			bestURL = u
			bestRank = rank
			bestLikes = likes
			found = true
		}
	}
	return bestURL
}

// langRankTitle ranks language preference for logos, posters, and thumbs:
// zh > cn > en > 00/empty > others.
func langRankTitle(lang string) int {
	l := strings.ToLower(strings.TrimSpace(lang))
	switch {
	case l == "zh" || strings.HasPrefix(l, "zh-") || strings.HasPrefix(l, "zh_"):
		return 0
	case l == "cn":
		return 1
	case l == "en" || strings.HasPrefix(l, "en-") || strings.HasPrefix(l, "en_"):
		return 2
	case l == "" || l == "00":
		return 3
	default:
		return 4
	}
}

// langRankBackdrop ranks language preference for backdrops:
// 00/empty > zh > en > others (with cn ordered between zh and en).
func langRankBackdrop(lang string) int {
	l := strings.ToLower(strings.TrimSpace(lang))
	switch {
	case l == "" || l == "00":
		return 0
	case l == "zh" || strings.HasPrefix(l, "zh-") || strings.HasPrefix(l, "zh_"):
		return 1
	case l == "cn":
		return 2
	case l == "en" || strings.HasPrefix(l, "en-") || strings.HasPrefix(l, "en_"):
		return 3
	default:
		return 4
	}
}

func upgradeFanartURL(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	lower := strings.ToLower(s)
	const httpPrefix = "http://assets.fanart.tv"
	if strings.HasPrefix(lower, httpPrefix) {
		return "https://assets.fanart.tv" + s[len(httpPrefix):]
	}
	const protoRel = "//assets.fanart.tv"
	if strings.HasPrefix(lower, protoRel) {
		return "https:" + s
	}
	return s
}

// --- Secret Scrubbing ---

var (
	reAPIKeyQuery = regexp.MustCompile(`(?i)([?&]api_key=)[^&\s"']+`)
	reURLCreds    = regexp.MustCompile(`([a-zA-Z][a-zA-Z0-9+.-]*://[^/\s:@]+:)([^/\s@]+)(@)`)
)

func scrubSecretString(s, apiKey, proxyStr string) string {
	s = reAPIKeyQuery.ReplaceAllString(s, "${1}***")
	s = reURLCreds.ReplaceAllString(s, "${1}***${3}")
	if apiKey != "" {
		s = strings.ReplaceAll(s, apiKey, "***")
		if escaped := url.QueryEscape(apiKey); escaped != "" && escaped != apiKey {
			s = strings.ReplaceAll(s, escaped, "***")
		}
	}
	trimmedProxy := strings.TrimSpace(proxyStr)
	if trimmedProxy != "" {
		if scrubbed := netutil.ScrubProxySecret(trimmedProxy); scrubbed != "" && scrubbed != trimmedProxy {
			s = strings.ReplaceAll(s, trimmedProxy, scrubbed)
		}
		if u, err := url.Parse(trimmedProxy); err == nil && u != nil && u.User != nil {
			if pass, ok := u.User.Password(); ok && pass != "" {
				s = strings.ReplaceAll(s, pass, "***")
				if escaped := url.QueryEscape(pass); escaped != "" && escaped != pass {
					s = strings.ReplaceAll(s, escaped, "***")
				}
			}
		}
	}
	return s
}

func scrubSecretErr(err error, apiKey, proxyStr string) error {
	if err == nil {
		return nil
	}
	var urlErr *url.Error
	if errors.As(err, &urlErr) && urlErr != nil {
		return &url.Error{
			Op:  urlErr.Op,
			URL: scrubSecretString(urlErr.URL, apiKey, proxyStr),
			Err: scrubSecretErr(urlErr.Err, apiKey, proxyStr),
		}
	}
	orig := err.Error()
	redacted := scrubSecretString(orig, apiKey, proxyStr)
	if redacted == orig {
		return err
	}
	return errors.New(redacted)
}

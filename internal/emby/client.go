package emby

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"

	"velabox/internal/config"
	"velabox/internal/model"
	"velabox/internal/store"
)

// Option configures a Client instance.
type Option func(*Client)

// WithHTTPClient injects a custom HTTP client (useful for testing or custom transports).
func WithHTTPClient(hc *http.Client) Option {
	return func(c *Client) {
		if hc != nil {
			c.httpClient = hc
		}
	}
}

const (
	embyLibrariesCacheTTL     = 30 * time.Second
	embyLookupCacheTTL        = 60 * time.Second
	embyLookupCacheMaxEntries = 2000
	embyEpisodePageSize       = 1000
	embyEpisodeWorkers        = 6
	maxEmbyBodyBytes          = 16 * 1024 * 1024
	embyDrainTailBytes        = 64 * 1024
	embyErrorSnippetBytes     = 4 * 1024
)

type embySFCall[T any] struct {
	done    chan struct{}
	val     T
	err     error
	waiters int
	cancel  context.CancelFunc
}

type embySingleflight[T any] struct {
	mu    sync.Mutex
	calls map[string]*embySFCall[T]
}

func (g *embySingleflight[T]) Do(ctx context.Context, key string, fn func(context.Context) (T, error)) (T, error) {
	if err := ctx.Err(); err != nil {
		var zero T
		return zero, err
	}
	g.mu.Lock()
	if g.calls == nil {
		g.calls = make(map[string]*embySFCall[T])
	}
	if c, ok := g.calls[key]; ok {
		c.waiters++
		g.mu.Unlock()
		return g.wait(ctx, key, c)
	}
	workCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	c := &embySFCall[T]{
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

func (g *embySingleflight[T]) wait(ctx context.Context, key string, c *embySFCall[T]) (T, error) {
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

type embyLookupEntry struct {
	item      *embyAPIItem
	episodes  []int
	expiresAt time.Time
}

type embyEvictCandidate struct {
	key string
	exp time.Time
}

func pushOldestEmbyCandidate(h []embyEvictCandidate, limit int, key string, exp time.Time) []embyEvictCandidate {
	if limit <= 0 {
		return h
	}
	if len(h) < limit {
		h = append(h, embyEvictCandidate{key: key, exp: exp})
		i := len(h) - 1
		for i > 0 {
			p := (i - 1) / 2
			if !h[i].exp.After(h[p].exp) {
				break
			}
			h[i], h[p] = h[p], h[i]
			i = p
		}
		return h
	}
	if !exp.Before(h[0].exp) {
		return h
	}
	h[0] = embyEvictCandidate{key: key, exp: exp}
	i := 0
	n := len(h)
	for {
		l := 2*i + 1
		if l >= n {
			break
		}
		largest := l
		if r := l + 1; r < n && h[r].exp.After(h[l].exp) {
			largest = r
		}
		if !h[largest].exp.After(h[i].exp) {
			break
		}
		h[i], h[largest] = h[largest], h[i]
		i = largest
	}
	return h
}

// Client interacts with an Emby Media Server via its REST API.
type Client struct {
	cfgMgr     *config.Manager
	httpClient *http.Client

	clientMu      sync.Mutex
	cachedHTTP    *http.Client
	cachedTimeout int

	mu            sync.RWMutex
	cachedUserID  string
	cachedHost    string
	cachedAPIKey  string
	cachedLibs    []model.EmbyLibrary
	cachedLibsKey string
	cachedLibsExp time.Time

	lookupMu     sync.RWMutex
	lookupCache  map[string]embyLookupEntry
	lookupGen    uint64
	itemLookupSF embySingleflight[*embyAPIItem]
	seasonEpSF   embySingleflight[[]int]
}

// NewClient creates a new Emby API client backed by the given config manager.
func NewClient(cfgMgr *config.Manager, opts ...Option) *Client {
	c := &Client{
		cfgMgr: cfgMgr,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(c)
		}
	}
	return c
}

func (c *Client) embyConfig() (baseURL string, apiKey string, cfg config.EmbyConfig, err error) {
	if c.cfgMgr == nil {
		return "", "", config.EmbyConfig{}, errors.New("emby: config manager is nil")
	}
	cfg = c.cfgMgr.ReadOnly().Emby
	host := strings.TrimSpace(cfg.Host)
	if host == "" {
		return "", "", cfg, errors.New("emby: host is not configured")
	}
	if !strings.HasPrefix(host, "http://") && !strings.HasPrefix(host, "https://") {
		host = "http://" + host
	}
	host = normalizeEmbyHost(host)
	apiKey = strings.TrimSpace(cfg.APIKey)
	if apiKey == "" {
		return "", "", cfg, errors.New("emby: api_key is not configured")
	}
	return host, apiKey, cfg, nil
}

func (c *Client) knownUserID(baseURL, apiKey string, cfg config.EmbyConfig) string {
	if uid := strings.TrimSpace(cfg.UserID); uid != "" {
		return uid
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.cachedUserID != "" && c.cachedHost == baseURL && c.cachedAPIKey == apiKey {
		return c.cachedUserID
	}
	return ""
}

func (c *Client) currentLookupGen() uint64 {
	c.lookupMu.RLock()
	gen := c.lookupGen
	c.lookupMu.RUnlock()
	return gen
}

func (c *Client) invalidateLookupCache() {
	c.lookupMu.Lock()
	c.lookupCache = nil
	c.lookupGen++
	c.lookupMu.Unlock()
}

func (c *Client) evictLookupCacheLocked(key string, now time.Time) {
	if _, exists := c.lookupCache[key]; exists || len(c.lookupCache) < embyLookupCacheMaxEntries {
		return
	}
	evictTarget := embyLookupCacheMaxEntries / 10
	if evictTarget < 1 {
		evictTarget = 1
	}
	oldest := make([]embyEvictCandidate, 0, evictTarget)
	for k, v := range c.lookupCache {
		if now.After(v.expiresAt) {
			delete(c.lookupCache, k)
			continue
		}
		oldest = pushOldestEmbyCandidate(oldest, evictTarget, k, v.expiresAt)
	}
	targetLen := embyLookupCacheMaxEntries - evictTarget
	if need := len(c.lookupCache) - targetLen; need > 0 && len(oldest) > 0 {
		if need < len(oldest) {
			sort.Slice(oldest, func(i, j int) bool {
				return oldest[i].exp.Before(oldest[j].exp)
			})
			oldest = oldest[:need]
		}
		for _, cand := range oldest {
			delete(c.lookupCache, cand.key)
		}
	}
}

func (c *Client) getLookupItem(key string) (*embyAPIItem, bool) {
	c.lookupMu.RLock()
	entry, ok := c.lookupCache[key]
	c.lookupMu.RUnlock()
	if !ok || time.Now().After(entry.expiresAt) {
		return nil, false
	}
	return cloneEmbyAPIItem(entry.item), true
}

func (c *Client) putLookupItem(key string, item *embyAPIItem, expectedGen uint64) {
	now := time.Now()
	c.lookupMu.Lock()
	if c.lookupGen != expectedGen {
		c.lookupMu.Unlock()
		return
	}
	if c.lookupCache == nil {
		c.lookupCache = make(map[string]embyLookupEntry)
	}
	c.evictLookupCacheLocked(key, now)
	c.lookupCache[key] = embyLookupEntry{
		item:      cloneEmbyAPIItem(item),
		expiresAt: now.Add(embyLookupCacheTTL),
	}
	c.lookupMu.Unlock()
}

func (c *Client) getLookupSeasonEpisodes(key string) ([]int, bool) {
	c.lookupMu.RLock()
	entry, ok := c.lookupCache[key]
	c.lookupMu.RUnlock()
	if !ok || time.Now().After(entry.expiresAt) {
		return nil, false
	}
	return append([]int(nil), entry.episodes...), true
}

func (c *Client) putLookupSeasonEpisodes(key string, eps []int, expectedGen uint64) {
	now := time.Now()
	c.lookupMu.Lock()
	if c.lookupGen != expectedGen {
		c.lookupMu.Unlock()
		return
	}
	if c.lookupCache == nil {
		c.lookupCache = make(map[string]embyLookupEntry)
	}
	c.evictLookupCacheLocked(key, now)
	c.lookupCache[key] = embyLookupEntry{
		episodes:  append([]int(nil), eps...),
		expiresAt: now.Add(embyLookupCacheTTL),
	}
	c.lookupMu.Unlock()
}

func cloneEmbyAPIItem(in *embyAPIItem) *embyAPIItem {
	if in == nil {
		return nil
	}
	cp := *in
	if len(in.ProviderIDs) > 0 {
		cp.ProviderIDs = make(map[string]string, len(in.ProviderIDs))
		for k, v := range in.ProviderIDs {
			cp.ProviderIDs[k] = v
		}
	}
	if len(in.Tags) > 0 {
		cp.Tags = append([]string(nil), in.Tags...)
	}
	if len(in.TagItems) > 0 {
		cp.TagItems = append([]embyTagItem(nil), in.TagItems...)
	}
	if len(in.Genres) > 0 {
		cp.Genres = append([]string(nil), in.Genres...)
	}
	if in.ParentIndexNumber != nil {
		v := *in.ParentIndexNumber
		cp.ParentIndexNumber = &v
	}
	if in.IndexNumber != nil {
		v := *in.IndexNumber
		cp.IndexNumber = &v
	}
	return &cp
}

func normalizeEmbyHost(host string) string {
	host = strings.TrimRight(strings.TrimSpace(host), "/")
	u, err := url.Parse(host)
	if err != nil || u.Host == "" {
		return host
	}
	p := strings.TrimRight(u.Path, "/")
	for {
		lower := strings.ToLower(p)
		switch {
		case strings.HasSuffix(lower, "/web/index.html"):
			p = strings.TrimRight(p[:len(p)-len("/web/index.html")], "/")
		case strings.HasSuffix(lower, "/emby"):
			p = strings.TrimRight(p[:len(p)-len("/emby")], "/")
		case strings.HasSuffix(lower, "/web"):
			p = strings.TrimRight(p[:len(p)-len("/web")], "/")
		default:
			u.Path = p
			u.RawPath = ""
			u.RawQuery = ""
			u.Fragment = ""
			return strings.TrimRight(u.String(), "/")
		}
	}
}

var reAPIKeyQuery = regexp.MustCompile(`(?i)([?&]api_key=)[^&\s"']+`)

func scrubSecretString(s, secret string) string {
	s = reAPIKeyQuery.ReplaceAllString(s, "${1}***")
	if secret != "" {
		s = strings.ReplaceAll(s, secret, "***")
		if escaped := url.QueryEscape(secret); escaped != "" && escaped != secret {
			s = strings.ReplaceAll(s, escaped, "***")
		}
	}
	return s
}

func scrubSecretErr(err error, secret string) error {
	if err == nil {
		return nil
	}
	var urlErr *url.Error
	if errors.As(err, &urlErr) && urlErr != nil {
		return &url.Error{
			Op:  urlErr.Op,
			URL: scrubSecretString(urlErr.URL, secret),
			Err: scrubSecretErr(urlErr.Err, secret),
		}
	}
	msg := err.Error()
	redacted := scrubSecretString(msg, secret)
	if redacted == msg {
		return err
	}
	return errors.New(redacted)
}

func (c *Client) clientFor(cfg config.EmbyConfig) *http.Client {
	if c.httpClient != nil {
		return c.httpClient
	}
	timeout := cfg.TimeoutSeconds
	if timeout <= 0 {
		timeout = 20
	}

	c.clientMu.Lock()
	defer c.clientMu.Unlock()
	if c.cachedHTTP != nil && c.cachedTimeout == timeout {
		return c.cachedHTTP
	}
	if c.cachedHTTP != nil {
		c.cachedHTTP.CloseIdleConnections()
	}
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.MaxIdleConns = 64
	tr.MaxIdleConnsPerHost = 16
	tr.IdleConnTimeout = 90 * time.Second
	c.cachedHTTP = &http.Client{
		Timeout:   time.Duration(timeout) * time.Second,
		Transport: tr,
	}
	c.cachedTimeout = timeout
	return c.cachedHTTP
}

func (c *Client) doRequest(ctx context.Context, method, endpoint string, query url.Values) ([]byte, int, error) {
	return c.doJSONRequest(ctx, method, endpoint, query, nil)
}

func (c *Client) sendJSONRequest(ctx context.Context, method, endpoint string, query url.Values, payload any) (*http.Response, string, error) {
	baseURL, apiKey, cfg, err := c.embyConfig()
	if err != nil {
		return nil, "", err
	}
	q := url.Values{}
	for k, vals := range query {
		q[k] = append([]string(nil), vals...)
	}
	q.Set("api_key", apiKey)

	if !strings.HasPrefix(endpoint, "/") {
		endpoint = "/" + endpoint
	}
	fullURL := baseURL + endpoint + "?" + q.Encode()

	var bodyReader io.Reader
	if payload != nil {
		b, mErr := json.Marshal(payload)
		if mErr != nil {
			return nil, apiKey, fmt.Errorf("emby: encode request %s %s: %w", method, endpoint, mErr)
		}
		bodyReader = bytes.NewReader(b)
	}

	req, err := http.NewRequestWithContext(ctx, method, fullURL, bodyReader)
	if err != nil {
		return nil, apiKey, fmt.Errorf("emby: build request: %w", scrubSecretErr(err, apiKey))
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("X-Emby-Token", apiKey)
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}

	resp, err := c.clientFor(cfg).Do(req)
	if err != nil {
		return nil, apiKey, fmt.Errorf("emby: request %s %s: %w", method, endpoint, scrubSecretErr(err, apiKey))
	}
	return resp, apiKey, nil
}

func (c *Client) doJSONRequest(ctx context.Context, method, endpoint string, query url.Values, payload any) ([]byte, int, error) {
	resp, apiKey, err := c.sendJSONRequest(ctx, method, endpoint, query, payload)
	if err != nil {
		return nil, 0, err
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxEmbyBodyBytes))
	if err != nil {
		return nil, resp.StatusCode, fmt.Errorf("emby: read response %s: %w", endpoint, scrubSecretErr(err, apiKey))
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return body, resp.StatusCode, fmt.Errorf("emby: %s %s returned HTTP %d", method, endpoint, resp.StatusCode)
	}
	return body, resp.StatusCode, nil
}

// doJSONDecode sends an HTTP request and streams 2xx JSON responses directly into dst
// without buffering the whole payload in memory, draining up to 64 KiB of trailing bytes
// for HTTP keep-alive connection reuse.
func (c *Client) doJSONDecode(ctx context.Context, method, endpoint string, query url.Values, payload any, dst any) (int, error) {
	resp, apiKey, err := c.sendJSONRequest(ctx, method, endpoint, query, payload)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		_, _ = io.ReadAll(io.LimitReader(resp.Body, embyErrorSnippetBytes))
		return resp.StatusCode, fmt.Errorf("emby: %s %s returned HTTP %d", method, endpoint, resp.StatusCode)
	}
	if dst != nil {
		dec := json.NewDecoder(io.LimitReader(resp.Body, maxEmbyBodyBytes))
		if err := dec.Decode(dst); err != nil {
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, embyDrainTailBytes))
			return resp.StatusCode, fmt.Errorf("emby: decode response %s: %w", endpoint, scrubSecretErr(err, apiKey))
		}
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, embyDrainTailBytes))
	return resp.StatusCode, nil
}

type systemInfoResp struct {
	ServerName string `json:"ServerName"`
	Version    string `json:"Version"`
	ID         string `json:"Id"`
}

// TestConnection verifies Emby connectivity and returns "ServerName/Version".
func (c *Client) TestConnection(ctx context.Context) (string, error) {
	var info systemInfoResp
	if _, err := c.doJSONDecode(ctx, http.MethodGet, "/emby/System/Info", nil, nil, &info); err != nil {
		return "", err
	}
	name := strings.TrimSpace(info.ServerName)
	ver := strings.TrimSpace(info.Version)
	switch {
	case name != "" && ver != "":
		return name + "/" + ver, nil
	case name != "":
		return name, nil
	case ver != "":
		return "Emby/" + ver, nil
	default:
		return "Emby", nil
	}
}

// GetCounts returns movie, series, and episode counts from Emby.
func (c *Client) GetCounts(ctx context.Context) (*model.EmbyCounts, error) {
	var counts model.EmbyCounts
	if _, err := c.doJSONDecode(ctx, http.MethodGet, "/emby/Items/Counts", nil, nil, &counts); err != nil {
		return nil, err
	}
	return &counts, nil
}

type embyUser struct {
	ID     string `json:"Id"`
	Name   string `json:"Name"`
	Policy struct {
		IsAdministrator bool `json:"IsAdministrator"`
	} `json:"Policy"`
}

// GetAdminUserID returns the configured UserID or discovers the first administrator user ID.
func (c *Client) GetAdminUserID(ctx context.Context) (string, error) {
	baseURL, apiKey, cfg, err := c.embyConfig()
	if err != nil {
		return "", err
	}
	if uid := strings.TrimSpace(cfg.UserID); uid != "" {
		return uid, nil
	}

	c.mu.RLock()
	if c.cachedUserID != "" && c.cachedHost == baseURL && c.cachedAPIKey == apiKey {
		uid := c.cachedUserID
		c.mu.RUnlock()
		return uid, nil
	}
	c.mu.RUnlock()

	var users []embyUser
	if _, err := c.doJSONDecode(ctx, http.MethodGet, "/emby/Users", nil, nil, &users); err != nil {
		return "", err
	}
	var selected string
	for _, u := range users {
		if u.Policy.IsAdministrator && strings.TrimSpace(u.ID) != "" {
			selected = strings.TrimSpace(u.ID)
			break
		}
	}
	if selected == "" {
		for _, u := range users {
			if strings.TrimSpace(u.ID) != "" {
				selected = strings.TrimSpace(u.ID)
				break
			}
		}
	}
	if selected == "" {
		return "", errors.New("emby: no administrator user found")
	}

	c.mu.Lock()
	c.cachedUserID = selected
	c.cachedHost = baseURL
	c.cachedAPIKey = apiKey
	c.mu.Unlock()
	return selected, nil
}

type selectableMediaFolder struct {
	ID             string `json:"Id"`
	Name           string `json:"Name"`
	CollectionType string `json:"CollectionType"`
	SubFolders     []struct {
		ID   string `json:"Id"`
		Name string `json:"Name"`
		Path string `json:"Path"`
	} `json:"SubFolders"`
}

type userViewsResp struct {
	Items []struct {
		ID             string `json:"Id"`
		Name           string `json:"Name"`
		CollectionType string `json:"CollectionType"`
		Path           string `json:"Path"`
	} `json:"Items"`
}

// GetLibraries queries Emby's SelectableMediaFolders and User Views to build the library list.
func (c *Client) GetLibraries(ctx context.Context) ([]model.EmbyLibrary, error) {
	baseURL, apiKey, cfg, cfgErr := c.embyConfig()
	var cacheKey string
	if cfgErr == nil {
		cacheKey = baseURL + "|" + apiKey + "|" + strings.TrimSpace(cfg.UserID)
		c.mu.RLock()
		if c.cachedLibsKey == cacheKey && time.Now().Before(c.cachedLibsExp) {
			cached := cloneEmbyLibraries(c.cachedLibs)
			c.mu.RUnlock()
			return cached, nil
		}
		c.mu.RUnlock()
	}

	byID := make(map[string]*model.EmbyLibrary)
	byName := make(map[string]*model.EmbyLibrary)
	var order []string

	addOrMerge := func(id, name, collType string, paths []string) {
		var lib *model.EmbyLibrary
		if id != "" {
			lib = byID[id]
		}
		if lib == nil && name != "" {
			lib = byName[strings.ToLower(name)]
		}
		if lib == nil {
			key := id
			if key == "" {
				key = "name:" + strings.ToLower(name)
			}
			lib = &model.EmbyLibrary{
				ID:             id,
				Name:           name,
				CollectionType: collType,
			}
			if id != "" {
				byID[id] = lib
			}
			if name != "" {
				byName[strings.ToLower(name)] = lib
			}
			order = append(order, key)
		} else {
			if lib.ID == "" && id != "" {
				lib.ID = id
				byID[id] = lib
			}
			if lib.Name == "" && name != "" {
				lib.Name = name
				byName[strings.ToLower(name)] = lib
			}
			if lib.CollectionType == "" && collType != "" {
				lib.CollectionType = collType
			}
		}
		for _, p := range paths {
			p = strings.TrimSpace(p)
			if p == "" {
				continue
			}
			if !containsString(lib.Paths, p) {
				lib.Paths = append(lib.Paths, p)
			}
		}
	}

	var errs []error

	// 1. User Views (gives CollectionType and library IDs)
	if uid, err := c.GetAdminUserID(ctx); err == nil && uid != "" {
		var views userViewsResp
		if _, vErr := c.doJSONDecode(ctx, http.MethodGet, fmt.Sprintf("/emby/Users/%s/Views", url.PathEscape(uid)), nil, nil, &views); vErr == nil {
			for _, item := range views.Items {
				var ps []string
				if item.Path != "" {
					ps = append(ps, item.Path)
				}
				addOrMerge(item.ID, item.Name, item.CollectionType, ps)
			}
		} else {
			errs = append(errs, vErr)
		}
	} else if err != nil {
		errs = append(errs, err)
	}

	// 2. SelectableMediaFolders (gives full SubFolders paths)
	var folders []selectableMediaFolder
	if _, fErr := c.doJSONDecode(ctx, http.MethodGet, "/emby/Library/SelectableMediaFolders", nil, nil, &folders); fErr == nil {
		for _, f := range folders {
			var ps []string
			for _, sf := range f.SubFolders {
				if sf.Path != "" {
					ps = append(ps, sf.Path)
				}
			}
			addOrMerge(f.ID, f.Name, f.CollectionType, ps)
		}
	} else {
		errs = append(errs, fErr)
	}

	if len(order) == 0 && len(errs) > 0 {
		return nil, errs[0]
	}

	result := make([]model.EmbyLibrary, 0, len(order))
	seen := make(map[*model.EmbyLibrary]bool, len(order))
	for _, key := range order {
		var lib *model.EmbyLibrary
		if strings.HasPrefix(key, "name:") {
			lib = byName[strings.TrimPrefix(key, "name:")]
		} else {
			lib = byID[key]
		}
		if lib != nil && !seen[lib] {
			seen[lib] = true
			result = append(result, *lib)
		}
	}
	if cfgErr == nil && len(errs) == 0 {
		c.mu.Lock()
		c.cachedLibs = cloneEmbyLibraries(result)
		c.cachedLibsKey = cacheKey
		c.cachedLibsExp = time.Now().Add(embyLibrariesCacheTTL)
		c.mu.Unlock()
	}
	return result, nil
}

func cloneEmbyLibraries(src []model.EmbyLibrary) []model.EmbyLibrary {
	if src == nil {
		return nil
	}
	out := make([]model.EmbyLibrary, len(src))
	for i, lib := range src {
		out[i] = lib
		if len(lib.Paths) > 0 {
			out[i].Paths = append([]string(nil), lib.Paths...)
		}
	}
	return out
}

func (c *Client) invalidateLibrariesCache() {
	c.mu.Lock()
	c.cachedLibs = nil
	c.cachedLibsKey = ""
	c.cachedLibsExp = time.Time{}
	c.mu.Unlock()
}

type embyTagItem struct {
	Name string `json:"Name"`
	ID   any    `json:"Id,omitempty"`
}

type embyAPIItem struct {
	ID                string            `json:"Id"`
	Name              string            `json:"Name"`
	OriginalTitle     string            `json:"OriginalTitle"`
	Type              string            `json:"Type"`
	SeriesID          string            `json:"SeriesId"`
	ProductionYear    int               `json:"ProductionYear"`
	Path              string            `json:"Path"`
	ProviderIDs       map[string]string `json:"ProviderIds"`
	Tags              []string          `json:"Tags"`
	TagItems          []embyTagItem     `json:"TagItems"`
	Genres            []string          `json:"Genres"`
	Status            string            `json:"Status"`
	ParentIndexNumber *int              `json:"ParentIndexNumber"`
	IndexNumber       *int              `json:"IndexNumber"`
}

type embyItemsResp struct {
	Items            []embyAPIItem `json:"Items"`
	TotalRecordCount int           `json:"TotalRecordCount"`
}

type embyEpisodeItem struct {
	SeriesID          string `json:"SeriesId"`
	ParentIndexNumber *int   `json:"ParentIndexNumber"`
	IndexNumber       *int   `json:"IndexNumber"`
}

type embyEpisodeItemsResp struct {
	Items            []embyEpisodeItem `json:"Items"`
	TotalRecordCount int               `json:"TotalRecordCount"`
}

func packSeasonEpisode(season, ep int) uint64 {
	return (uint64(uint32(season)) << 32) | uint64(uint32(ep))
}

func formatPackedEpisodes(keys []uint64) []string {
	if len(keys) == 0 {
		return nil
	}
	slices.Sort(keys)
	codes := make([]string, len(keys))
	for i, k := range keys {
		season := int(k >> 32)
		ep := int(uint32(k))
		codes[i] = fmt.Sprintf("S%02dE%02d", season, ep)
	}
	return codes
}

// SyncLibrary fetches all Movies and Series (with existing episode codes SxxExx) from Emby
// and persists the snapshot into st if st is non-nil.
func (c *Client) SyncLibrary(ctx context.Context, st *store.Store) ([]model.EmbyItem, error) {
	uid, err := c.GetAdminUserID(ctx)
	if err != nil {
		return nil, err
	}

	// Best-effort library lookup to tag LibraryName by path prefix.
	libs, _ := c.GetLibraries(ctx)
	libMatchers := compileLibraryMatchers(libs)

	const pageSize = 500
	startIndex := 0
	var rawItems []embyAPIItem

	for {
		q := url.Values{}
		q.Set("IncludeItemTypes", "Movie,Series")
		q.Set("Recursive", "true")
		q.Set("Fields", "Path,ProviderIds,OriginalTitle,ProductionYear,Tags,Genres,Status")
		q.Set("StartIndex", strconv.Itoa(startIndex))
		q.Set("Limit", strconv.Itoa(pageSize))

		endpoint := fmt.Sprintf("/emby/Users/%s/Items", url.PathEscape(uid))
		var page embyItemsResp
		if _, err := c.doJSONDecode(ctx, http.MethodGet, endpoint, q, nil, &page); err != nil {
			return nil, err
		}
		rawItems = append(rawItems, page.Items...)
		if len(page.Items) == 0 || page.TotalRecordCount <= 0 || startIndex+len(page.Items) >= page.TotalRecordCount {
			break
		}
		startIndex += len(page.Items)
	}

	now := time.Now()
	items := make([]model.EmbyItem, 0, len(rawItems))
	var seriesIndices []int
	for _, raw := range rawItems {
		if raw.Type != "Movie" && raw.Type != "Series" {
			continue
		}
		item := model.EmbyItem{
			ID:          raw.ID,
			Name:        raw.Name,
			OrigTitle:   raw.OriginalTitle,
			ItemType:    raw.Type,
			TMDBID:      providerID(raw.ProviderIDs, "Tmdb"),
			IMDbID:      providerID(raw.ProviderIDs, "Imdb"),
			Path:        raw.Path,
			LibraryName: matchLibraryNameCompiled(raw.Path, libMatchers),
			Tags:        mergeEmbyTags(raw.Tags, raw.TagItems),
			Genres:      cleanStringList(raw.Genres),
			Status:      strings.TrimSpace(raw.Status),
			UpdatedAt:   now,
		}
		if raw.ProductionYear > 0 {
			item.Year = strconv.Itoa(raw.ProductionYear)
		}
		if raw.Type == "Series" && raw.ID != "" {
			seriesIndices = append(seriesIndices, len(items))
		}
		items = append(items, item)
	}

	// Primary path: bulk-fetch all episodes in paginated requests and group by SeriesId.
	if len(seriesIndices) > 0 {
		bulkBySeries, bulkErr := c.fetchAllSeriesEpisodeCodes(ctx, uid)
		if bulkErr != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			log.Printf("[emby] warn: bulk episode fetch failed, falling back to per-series fetch: %v", bulkErr)
		}

		var fallbackIndices []int
		for _, idx := range seriesIndices {
			if codes := bulkBySeries[items[idx].ID]; len(codes) > 0 {
				items[idx].Episodes = codes
			} else {
				fallbackIndices = append(fallbackIndices, idx)
			}
		}

		// Fallback path: ONLY for series that got 0 episodes from the bulk query,
		// fetch via /emby/Shows/{id}/Episodes using a bounded worker pool.
		if len(fallbackIndices) > 0 {
			workers := embyEpisodeWorkers
			if len(fallbackIndices) < workers {
				workers = len(fallbackIndices)
			}
			jobs := make(chan int, len(fallbackIndices))
			for _, idx := range fallbackIndices {
				jobs <- idx
			}
			close(jobs)

			var wg sync.WaitGroup
			for w := 0; w < workers; w++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for itemIdx := range jobs {
						if ctx.Err() != nil {
							return
						}
						epCodes, epErr := c.fetchSeriesEpisodeCodes(ctx, items[itemIdx].ID, uid)
						if epErr != nil {
							if ctx.Err() != nil {
								return
							}
							log.Printf("[emby] warn: fetch episodes for series %s (%s) failed, skipping episode list: %v", items[itemIdx].Name, items[itemIdx].ID, epErr)
							continue
						}
						items[itemIdx].Episodes = epCodes
					}
				}()
			}
			wg.Wait()
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
		}
	}

	if st != nil {
		if err := st.ReplaceEmbyItems(items); err != nil {
			return nil, fmt.Errorf("emby: save synced items: %w", err)
		}
	}
	c.invalidateLookupCache()
	return items, nil
}

// FetchLibraryExtraVideos queries standalone Video items (e.g. educational courses or homevideos
// not classified as Movie/Series) from Emby for library audit and education organization.
func (c *Client) FetchLibraryExtraVideos(ctx context.Context) ([]model.EmbyItem, error) {
	uid, err := c.GetAdminUserID(ctx)
	if err != nil {
		return nil, err
	}
	libs, _ := c.GetLibraries(ctx)
	libMatchers := compileLibraryMatchers(libs)

	const (
		pageSize = 500
		maxItems = 2000
	)
	startIndex := 0
	var out []model.EmbyItem
	now := time.Now()

	for len(out) < maxItems {
		q := url.Values{}
		q.Set("IncludeItemTypes", "Video")
		q.Set("Recursive", "true")
		q.Set("Fields", "Path,ProviderIds,OriginalTitle,ProductionYear,Tags,Genres,Status")
		q.Set("StartIndex", strconv.Itoa(startIndex))
		q.Set("Limit", strconv.Itoa(pageSize))

		endpoint := fmt.Sprintf("/emby/Users/%s/Items", url.PathEscape(uid))
		var page embyItemsResp
		if _, err := c.doJSONDecode(ctx, http.MethodGet, endpoint, q, nil, &page); err != nil {
			return nil, err
		}
		for _, raw := range page.Items {
			// Skip episodes or movies returned under Video queries.
			if raw.Type != "" && !strings.EqualFold(raw.Type, "Video") {
				continue
			}
			item := model.EmbyItem{
				ID:          raw.ID,
				Name:        raw.Name,
				OrigTitle:   raw.OriginalTitle,
				ItemType:    "Video",
				TMDBID:      providerID(raw.ProviderIDs, "Tmdb"),
				IMDbID:      providerID(raw.ProviderIDs, "Imdb"),
				Path:        raw.Path,
				LibraryName: matchLibraryNameCompiled(raw.Path, libMatchers),
				Tags:        mergeEmbyTags(raw.Tags, raw.TagItems),
				Genres:      cleanStringList(raw.Genres),
				Status:      strings.TrimSpace(raw.Status),
				UpdatedAt:   now,
			}
			if raw.ProductionYear > 0 {
				item.Year = strconv.Itoa(raw.ProductionYear)
			}
			out = append(out, item)
			if len(out) >= maxItems {
				break
			}
		}
		if len(page.Items) == 0 || page.TotalRecordCount <= 0 || startIndex+len(page.Items) >= page.TotalRecordCount {
			break
		}
		startIndex += len(page.Items)
	}
	return out, nil
}

// AddItemTags fetches the full Emby BaseItemDto, merges newTags into Tags and TagItems
// (preserving existing tags and locking the Tags field against metadata overwrites),
// and submits the updated item via POST /emby/Items/{itemID}.
func (c *Client) AddItemTags(ctx context.Context, itemID string, newTags []string) ([]string, error) {
	itemID = strings.TrimSpace(itemID)
	if itemID == "" {
		return nil, errors.New("emby: itemID is required")
	}
	cleanedNew := cleanStringList(newTags)
	if len(cleanedNew) == 0 {
		return nil, errors.New("emby: at least one tag is required")
	}

	uid, err := c.GetAdminUserID(ctx)
	if err != nil {
		return nil, err
	}

	getEndpoint := fmt.Sprintf("/emby/Users/%s/Items/%s", url.PathEscape(uid), url.PathEscape(itemID))
	var dto map[string]any
	if _, err := c.doJSONDecode(ctx, http.MethodGet, getEndpoint, nil, nil, &dto); err != nil {
		return nil, err
	}
	if dto == nil {
		return nil, errors.New("emby: empty item dto")
	}

	existingTags := extractDTOTags(dto)
	merged := mergeUniqueStrings(existingTags, cleanedNew)

	// Build updated TagItems preserving any existing Id metadata.
	existingTagObjs := make(map[string]map[string]any)
	if rawItems, ok := dto["TagItems"].([]any); ok {
		for _, elem := range rawItems {
			if m, ok := elem.(map[string]any); ok {
				if name, ok := m["Name"].(string); ok && strings.TrimSpace(name) != "" {
					existingTagObjs[strings.ToLower(strings.TrimSpace(name))] = m
				}
			}
		}
	}
	tagItemsOut := make([]map[string]any, 0, len(merged))
	for _, t := range merged {
		if prev, ok := existingTagObjs[strings.ToLower(t)]; ok {
			tagItemsOut = append(tagItemsOut, prev)
		} else {
			tagItemsOut = append(tagItemsOut, map[string]any{"Name": t})
		}
	}

	dto["Tags"] = merged
	dto["TagItems"] = tagItemsOut

	// Protect Tags from being wiped by automatic metadata refresh without locking other fields.
	locked := extractDTOStringSlice(dto["LockedFields"])
	dto["LockedFields"] = mergeUniqueStrings(locked, []string{"Tags"})

	postEndpoint := fmt.Sprintf("/emby/Items/%s", url.PathEscape(itemID))
	if _, _, err := c.doJSONRequest(ctx, http.MethodPost, postEndpoint, nil, dto); err != nil {
		return nil, err
	}
	c.invalidateLookupCache()
	return merged, nil
}

func (c *Client) fetchAllSeriesEpisodeCodes(ctx context.Context, userID string) (map[string][]string, error) {
	endpoint := fmt.Sprintf("/emby/Users/%s/Items", url.PathEscape(userID))
	startIndex := 0
	seenBySeries := make(map[string]map[uint64]struct{})
	packedBySeries := make(map[string][]uint64)

	for {
		q := url.Values{}
		q.Set("IncludeItemTypes", "Episode")
		q.Set("Recursive", "true")
		q.Set("IsMissing", "false")
		q.Set("Fields", "SeriesId,ParentIndexNumber,IndexNumber")
		q.Set("StartIndex", strconv.Itoa(startIndex))
		q.Set("Limit", strconv.Itoa(embyEpisodePageSize))

		var page embyEpisodeItemsResp
		if _, err := c.doJSONDecode(ctx, http.MethodGet, endpoint, q, nil, &page); err != nil {
			return nil, err
		}
		for _, ep := range page.Items {
			seriesID := strings.TrimSpace(ep.SeriesID)
			if seriesID == "" || ep.IndexNumber == nil || *ep.IndexNumber <= 0 {
				continue
			}
			season := 0
			if ep.ParentIndexNumber != nil && *ep.ParentIndexNumber >= 0 {
				season = *ep.ParentIndexNumber
			}
			packed := packSeasonEpisode(season, *ep.IndexNumber)
			seen := seenBySeries[seriesID]
			if seen == nil {
				seen = make(map[uint64]struct{})
				seenBySeries[seriesID] = seen
			}
			if _, ok := seen[packed]; !ok {
				seen[packed] = struct{}{}
				packedBySeries[seriesID] = append(packedBySeries[seriesID], packed)
			}
		}
		if len(page.Items) == 0 {
			break
		}
		if page.TotalRecordCount > 0 {
			if startIndex+len(page.Items) >= page.TotalRecordCount {
				break
			}
		} else if len(page.Items) < embyEpisodePageSize {
			break
		}
		startIndex += len(page.Items)
	}

	codesBySeries := make(map[string][]string, len(packedBySeries))
	for seriesID, keys := range packedBySeries {
		codesBySeries[seriesID] = formatPackedEpisodes(keys)
	}
	return codesBySeries, nil
}

func (c *Client) fetchSeriesEpisodeCodes(ctx context.Context, seriesID, userID string) ([]string, error) {
	endpoint := fmt.Sprintf("/emby/Shows/%s/Episodes", url.PathEscape(seriesID))
	uid := strings.TrimSpace(userID)
	startIndex := 0
	seen := make(map[uint64]struct{})
	var keys []uint64

	for {
		q := url.Values{}
		q.Set("IsMissing", "false")
		q.Set("Fields", "ParentIndexNumber,IndexNumber")
		q.Set("StartIndex", strconv.Itoa(startIndex))
		q.Set("Limit", strconv.Itoa(embyEpisodePageSize))
		if uid != "" {
			q.Set("UserId", uid)
		}
		var resp embyEpisodeItemsResp
		if _, err := c.doJSONDecode(ctx, http.MethodGet, endpoint, q, nil, &resp); err != nil {
			return nil, err
		}
		for _, ep := range resp.Items {
			if ep.IndexNumber == nil || *ep.IndexNumber <= 0 {
				continue
			}
			season := 0
			if ep.ParentIndexNumber != nil && *ep.ParentIndexNumber >= 0 {
				season = *ep.ParentIndexNumber
			}
			packed := packSeasonEpisode(season, *ep.IndexNumber)
			if _, ok := seen[packed]; !ok {
				seen[packed] = struct{}{}
				keys = append(keys, packed)
			}
		}
		if len(resp.Items) == 0 {
			break
		}
		if resp.TotalRecordCount > 0 {
			if startIndex+len(resp.Items) >= resp.TotalRecordCount {
				break
			}
		} else if len(resp.Items) < embyEpisodePageSize {
			break
		}
		startIndex += len(resp.Items)
	}
	return formatPackedEpisodes(keys), nil
}

// ExistsMovie checks whether a movie matching title+year or TMDB ID exists in Emby.
func (c *Client) ExistsMovie(ctx context.Context, title, year, tmdbID string) (bool, error) {
	item, err := c.findMediaItem(ctx, "Movie", title, year, tmdbID)
	if err != nil {
		return false, err
	}
	return item != nil, nil
}

// MissingEpisodes queries Emby for a series and computes missing episode numbers in [1..totalEpisodes].
func (c *Client) MissingEpisodes(ctx context.Context, title, year, tmdbID string, season, totalEpisodes int) ([]int, error) {
	if totalEpisodes <= 0 {
		return nil, nil
	}
	if season <= 0 {
		season = 1
	}

	series, err := c.findMediaItem(ctx, "Series", title, year, tmdbID)
	if err != nil {
		return nil, err
	}
	if series == nil {
		missing := make([]int, totalEpisodes)
		for i := 1; i <= totalEpisodes; i++ {
			missing[i-1] = i
		}
		return missing, nil
	}

	existingList, err := c.fetchSeasonExistingEpisodes(ctx, series.ID, season)
	if err != nil {
		return nil, err
	}

	existing := make(map[int]struct{}, len(existingList))
	for _, ep := range existingList {
		existing[ep] = struct{}{}
	}

	var missing []int
	for ep := 1; ep <= totalEpisodes; ep++ {
		if _, ok := existing[ep]; !ok {
			missing = append(missing, ep)
		}
	}
	return missing, nil
}

func (c *Client) fetchSeasonExistingEpisodes(ctx context.Context, seriesID string, season int) ([]int, error) {
	baseURL, apiKey, cfg, err := c.embyConfig()
	if err != nil {
		return nil, err
	}
	uid := c.knownUserID(baseURL, apiKey, cfg)
	cacheKey := baseURL + "|" + apiKey + "|" + uid + "|season_eps|" + seriesID + "|" + strconv.Itoa(season)

	if cached, hit := c.getLookupSeasonEpisodes(cacheKey); hit {
		return cached, nil
	}

	startGen := c.currentLookupGen()
	sfKey := cacheKey + "|g" + strconv.FormatUint(startGen, 10)
	eps, err := c.seasonEpSF.Do(ctx, sfKey, func(callCtx context.Context) ([]int, error) {
		if cached, hit := c.getLookupSeasonEpisodes(cacheKey); hit {
			return cached, nil
		}
		endpoint := fmt.Sprintf("/emby/Shows/%s/Episodes", url.PathEscape(seriesID))
		startIndex := 0
		seen := make(map[int]struct{})
		var existing []int

		for {
			q := url.Values{}
			q.Set("Season", strconv.Itoa(season))
			q.Set("IsMissing", "false")
			q.Set("Fields", "ParentIndexNumber,IndexNumber")
			q.Set("StartIndex", strconv.Itoa(startIndex))
			q.Set("Limit", strconv.Itoa(embyEpisodePageSize))
			if uid != "" {
				q.Set("UserId", uid)
			}

			var resp embyEpisodeItemsResp
			if _, err := c.doJSONDecode(callCtx, http.MethodGet, endpoint, q, nil, &resp); err != nil {
				return nil, err
			}
			for _, ep := range resp.Items {
				if ep.IndexNumber == nil || *ep.IndexNumber <= 0 {
					continue
				}
				// If ParentIndexNumber is provided, ensure it belongs to the requested season.
				if ep.ParentIndexNumber != nil && *ep.ParentIndexNumber != season {
					continue
				}
				if _, ok := seen[*ep.IndexNumber]; !ok {
					seen[*ep.IndexNumber] = struct{}{}
					existing = append(existing, *ep.IndexNumber)
				}
			}
			if len(resp.Items) == 0 {
				break
			}
			if resp.TotalRecordCount > 0 {
				if startIndex+len(resp.Items) >= resp.TotalRecordCount {
					break
				}
			} else if len(resp.Items) < embyEpisodePageSize {
				break
			}
			startIndex += len(resp.Items)
		}
		slices.Sort(existing)
		c.putLookupSeasonEpisodes(cacheKey, existing, startGen)
		return existing, nil
	})
	if err != nil {
		return nil, err
	}
	return append([]int(nil), eps...), nil
}

func (c *Client) findMediaItem(ctx context.Context, itemType, title, year, tmdbID string) (*embyAPIItem, error) {
	title = strings.TrimSpace(title)
	year = strings.TrimSpace(year)
	tmdbID = strings.TrimSpace(tmdbID)
	if title == "" && tmdbID == "" {
		return nil, nil
	}

	baseURL, apiKey, cfg, err := c.embyConfig()
	if err != nil {
		return nil, err
	}
	uid := c.knownUserID(baseURL, apiKey, cfg)
	cacheKey := baseURL + "|" + apiKey + "|" + uid + "|item|" + itemType + "|" + strings.ToLower(title) + "|" + year + "|" + tmdbID

	if cached, hit := c.getLookupItem(cacheKey); hit {
		return cached, nil
	}

	startGen := c.currentLookupGen()
	sfKey := cacheKey + "|g" + strconv.FormatUint(startGen, 10)
	item, err := c.itemLookupSF.Do(ctx, sfKey, func(callCtx context.Context) (*embyAPIItem, error) {
		if cached, hit := c.getLookupItem(cacheKey); hit {
			return cached, nil
		}
		found, err := c.findMediaItemUncached(callCtx, itemType, title, year, tmdbID)
		if err != nil {
			return nil, err
		}
		c.putLookupItem(cacheKey, found, startGen)
		return found, nil
	})
	if err != nil {
		return nil, err
	}
	return cloneEmbyAPIItem(item), nil
}

func (c *Client) findMediaItemUncached(ctx context.Context, itemType, title, year, tmdbID string) (*embyAPIItem, error) {
	// 1. When TMDB ID is available, query by AnyProviderIdEquals first for an exact match.
	if tmdbID != "" {
		q := url.Values{}
		q.Set("IncludeItemTypes", itemType)
		q.Set("Fields", "ProductionYear,ProviderIds,OriginalTitle,Path")
		q.Set("StartIndex", "0")
		q.Set("Recursive", "true")
		q.Set("Limit", "50")
		q.Set("IncludeSearchTypes", "false")
		q.Set("AnyProviderIdEquals", "tmdb."+tmdbID)

		var resp embyItemsResp
		if _, err := c.doJSONDecode(ctx, http.MethodGet, "/emby/Items", q, nil, &resp); err != nil {
			return nil, err
		}
		for i := range resp.Items {
			it := &resp.Items[i]
			if providerID(it.ProviderIDs, "Tmdb") == tmdbID {
				return it, nil
			}
		}
		if title == "" {
			return nil, nil
		}
	}

	// 2. Fallback to SearchTerm=title (with Limit=50) if TMDB lookup returned no match.
	q := url.Values{}
	q.Set("IncludeItemTypes", itemType)
	q.Set("Fields", "ProductionYear,ProviderIds,OriginalTitle,Path")
	q.Set("StartIndex", "0")
	q.Set("Recursive", "true")
	q.Set("Limit", "50")
	q.Set("IncludeSearchTypes", "false")
	q.Set("SearchTerm", title)

	var resp embyItemsResp
	if _, err := c.doJSONDecode(ctx, http.MethodGet, "/emby/Items", q, nil, &resp); err != nil {
		return nil, err
	}

	normQuery := normalizeKey(title)
	var titleFallback *embyAPIItem

	for i := range resp.Items {
		it := &resp.Items[i]
		itTMDB := providerID(it.ProviderIDs, "Tmdb")

		// Exact TMDB match wins immediately.
		if tmdbID != "" && itTMDB != "" {
			if itTMDB == tmdbID {
				return it, nil
			}
			// Explicit conflicting TMDB ID — do not match by title.
			continue
		}

		if normQuery == "" {
			continue
		}
		nameMatch := normalizeKey(it.Name) == normQuery || (it.OriginalTitle != "" && normalizeKey(it.OriginalTitle) == normQuery)
		if !nameMatch {
			continue
		}
		if year != "" && it.ProductionYear > 0 {
			if strconv.Itoa(it.ProductionYear) != year {
				continue
			}
			return it, nil
		}
		if titleFallback == nil {
			titleFallback = it
		}
	}
	return titleFallback, nil
}

// RefreshLibrary triggers a full Emby library scan.
func (c *Client) RefreshLibrary(ctx context.Context) error {
	c.invalidateLibrariesCache()
	c.invalidateLookupCache()
	_, _, err := c.doRequest(ctx, http.MethodPost, "/emby/Library/Refresh", nil)
	if err != nil {
		return err
	}
	c.invalidateLibrariesCache()
	c.invalidateLookupCache()
	return nil
}

// RefreshItem triggers a recursive metadata/library refresh for a specific Emby item ID.
func (c *Client) RefreshItem(ctx context.Context, itemID string) error {
	itemID = strings.TrimSpace(itemID)
	if itemID == "" {
		return errors.New("emby: itemID is required")
	}
	c.invalidateLookupCache()
	q := url.Values{}
	q.Set("Recursive", "true")
	endpoint := fmt.Sprintf("/emby/Items/%s/Refresh", url.PathEscape(itemID))
	_, _, err := c.doRequest(ctx, http.MethodPost, endpoint, q)
	if err != nil {
		return err
	}
	c.invalidateLookupCache()
	return nil
}

// TryRefreshByMedia looks up an existing Movie or Series item in Emby and triggers
// a targeted recursive refresh if found. Returns (false, nil) without triggering a
// full RefreshLibrary scan when the item does not yet exist in Emby.
func (c *Client) TryRefreshByMedia(ctx context.Context, mediaType model.MediaType, title, year string) (bool, error) {
	embyType := "Series"
	if mediaType == model.MediaTypeMovie {
		embyType = "Movie"
	}
	if strings.TrimSpace(title) == "" {
		return false, nil
	}
	item, err := c.findMediaItem(ctx, embyType, title, year, "")
	if err != nil {
		return false, err
	}
	if item == nil || item.ID == "" {
		return false, nil
	}
	if err := c.RefreshItem(ctx, item.ID); err != nil {
		return true, err
	}
	return true, nil
}

// FetchPrimaryImage fetches an Emby item's Primary poster image bytes and content-type.
func (c *Client) FetchPrimaryImage(ctx context.Context, itemID string) ([]byte, string, error) {
	itemID = strings.TrimSpace(itemID)
	if itemID == "" {
		return nil, "", errors.New("emby: itemID is required")
	}
	baseURL, apiKey, cfg, err := c.embyConfig()
	if err != nil {
		return nil, "", err
	}
	q := url.Values{}
	q.Set("maxWidth", "400")
	q.Set("quality", "88")
	q.Set("api_key", apiKey)
	reqURL := fmt.Sprintf("%s/emby/Items/%s/Images/Primary?%s", baseURL, url.PathEscape(itemID), q.Encode())
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, reqURL, nil)
	if err != nil {
		return nil, "", scrubSecretErr(err, apiKey)
	}
	req.Header.Set("X-Emby-Token", apiKey)
	resp, err := c.clientFor(cfg).Do(req)
	if err != nil {
		return nil, "", scrubSecretErr(err, apiKey)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, embyDrainTailBytes))
		return nil, "", fmt.Errorf("emby image HTTP %d", resp.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, 4*1024*1024))
	if err != nil {
		return nil, "", err
	}
	ct := strings.TrimSpace(resp.Header.Get("Content-Type"))
	if ct == "" {
		ct = http.DetectContentType(data)
	}
	return data, ct, nil
}

// RefreshByMedia finds an existing Movie or Series item in Emby for targeted refresh,
// falling back to RefreshLibrary for brand-new media.
func (c *Client) RefreshByMedia(ctx context.Context, mediaType model.MediaType, title, year string) error {
	found, err := c.TryRefreshByMedia(ctx, mediaType, title, year)
	if found {
		return err
	}
	return c.RefreshLibrary(ctx)
}

func providerID(ids map[string]string, key string) string {
	if len(ids) == 0 {
		return ""
	}
	if v, ok := ids[key]; ok {
		return strings.TrimSpace(v)
	}
	for k, v := range ids {
		if strings.EqualFold(k, key) {
			return strings.TrimSpace(v)
		}
	}
	return ""
}

func normalizeKey(s string) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return ""
	}
	var b strings.Builder
	b.Grow(len(s))
	for _, r := range s {
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			b.WriteRune(unicode.ToLower(r))
		}
	}
	return b.String()
}

func containsString(list []string, target string) bool {
	for _, s := range list {
		if s == target {
			return true
		}
	}
	return false
}

type libraryMatcher struct {
	cleanPath   string
	prefixSep   string
	prefixSlash string
	name        string
}

func compileLibraryMatchers(libs []model.EmbyLibrary) []libraryMatcher {
	if len(libs) == 0 {
		return nil
	}
	sep := string(filepath.Separator)
	matchers := make([]libraryMatcher, 0, len(libs))
	for _, lib := range libs {
		for _, p := range lib.Paths {
			cleanLib := filepath.Clean(p)
			if cleanLib == "." || cleanLib == "" {
				continue
			}
			matchers = append(matchers, libraryMatcher{
				cleanPath:   cleanLib,
				prefixSep:   cleanLib + sep,
				prefixSlash: cleanLib + "/",
				name:        lib.Name,
			})
		}
	}
	sort.SliceStable(matchers, func(i, j int) bool {
		return len(matchers[i].cleanPath) > len(matchers[j].cleanPath)
	})
	return matchers
}

func matchLibraryNameCompiled(itemPath string, matchers []libraryMatcher) string {
	if itemPath == "" || len(matchers) == 0 {
		return ""
	}
	cleanItem := filepath.Clean(itemPath)
	for _, m := range matchers {
		if cleanItem == m.cleanPath || strings.HasPrefix(cleanItem, m.prefixSep) || (m.prefixSlash != m.prefixSep && strings.HasPrefix(cleanItem, m.prefixSlash)) {
			return m.name
		}
	}
	return ""
}

func matchLibraryName(itemPath string, libs []model.EmbyLibrary) string {
	return matchLibraryNameCompiled(itemPath, compileLibraryMatchers(libs))
}

func mergeEmbyTags(tags []string, tagItems []embyTagItem) []string {
	var all []string
	all = append(all, tags...)
	for _, ti := range tagItems {
		if strings.TrimSpace(ti.Name) != "" {
			all = append(all, ti.Name)
		}
	}
	return cleanStringList(all)
}

func cleanStringList(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(in))
	out := make([]string, 0, len(in))
	for _, s := range in {
		s = strings.TrimSpace(s)
		if s == "" {
			continue
		}
		key := strings.ToLower(s)
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		out = append(out, s)
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func mergeUniqueStrings(base, extra []string) []string {
	all := make([]string, 0, len(base)+len(extra))
	all = append(all, base...)
	all = append(all, extra...)
	return cleanStringList(all)
}

func extractDTOStringSlice(raw any) []string {
	arr, ok := raw.([]any)
	if !ok {
		return nil
	}
	out := make([]string, 0, len(arr))
	for _, v := range arr {
		if s, ok := v.(string); ok && strings.TrimSpace(s) != "" {
			out = append(out, strings.TrimSpace(s))
		}
	}
	return out
}

func extractDTOTags(dto map[string]any) []string {
	tags := extractDTOStringSlice(dto["Tags"])
	if rawItems, ok := dto["TagItems"].([]any); ok {
		for _, elem := range rawItems {
			if m, ok := elem.(map[string]any); ok {
				if name, ok := m["Name"].(string); ok && strings.TrimSpace(name) != "" {
					tags = append(tags, strings.TrimSpace(name))
				}
			}
		}
	}
	return cleanStringList(tags)
}

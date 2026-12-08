package qb

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	"path"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"velabox/internal/config"
	"velabox/internal/model"
)

const (
	maxResponseBodyBytes     = 32 << 20 // 32 MiB safety cap
	maxListTorrentsHashBatch = 50       // prevents HTTP 414 URI Too Long on /api/v2/torrents/info
	maxListTorrentsWorkers   = 4
	defaultLoginFailBackoff  = 2 * time.Second
)

// APIError represents a non-2xx response returned by the qBittorrent Web API.
type APIError struct {
	Endpoint   string
	StatusCode int
	Body       string
}

func (e *APIError) Error() string {
	if e.Body != "" {
		return fmt.Sprintf("qbittorrent %s returned HTTP %d: %s", e.Endpoint, e.StatusCode, e.Body)
	}
	return fmt.Sprintf("qbittorrent %s returned HTTP %d", e.Endpoint, e.StatusCode)
}

// TransferInfo models the payload of GET /api/v2/transfer/info.
type TransferInfo struct {
	DlInfoSpeed      int64  `json:"dl_info_speed"`
	UpInfoSpeed      int64  `json:"up_info_speed"`
	DlInfoData       int64  `json:"dl_info_data"`
	UpInfoData       int64  `json:"up_info_data"`
	ConnectionStatus string `json:"connection_status"`
}

// CategoryInfo models a category entry returned by GET /api/v2/torrents/categories.
type CategoryInfo struct {
	Name     string `json:"name"`
	SavePath string `json:"savePath"`
}

// AddOptions configures optional parameters when adding a torrent to qBittorrent.
type AddOptions struct {
	SavePath         string
	Category         string
	Tags             string
	Paused           bool
	UpLimitKB        int64
	DLLimitKB        int64
	RatioLimit       float64
	SeedingTimeLimit int // minutes
	AutoTMM          bool
}

// Option customizes a Client created by NewClient.
type Option func(*Client)

// WithHTTPClient sets a custom HTTP client for qBittorrent requests (primarily for testing or custom TLS/transport).
// The passed client is shallow-copied; if its Jar is nil, an internal cookie jar is attached automatically.
func WithHTTPClient(hc *http.Client) Option {
	return func(c *Client) {
		if hc == nil {
			return
		}
		cloned := *hc
		if cloned.Jar == nil {
			cloned.Jar = c.jar
		}
		c.httpClient = &cloned
	}
}

type loginFlight struct {
	fp      string
	done    chan struct{}
	gen     uint64
	err     error
	waiters int
	cancel  context.CancelFunc
}

// Client is a thread-safe qBittorrent Web API v2 client with automatic login and 403 re-login retry.
type Client struct {
	cfgMgr     *config.Manager
	jar        http.CookieJar
	httpClient *http.Client

	targetMu        sync.RWMutex
	hasCachedTarget bool
	cachedRawHost   string
	cachedRawUser   string
	cachedRawPass   string
	cachedRawTO     int
	cachedBaseURL   string
	cachedOrigin    string
	cachedFP        string
	cachedTimeout   time.Duration

	loginMu          sync.RWMutex
	loggedIn         bool
	authFingerprint  string
	authGen          uint64
	inFlightLogin    *loginFlight
	loginFailFP      string
	loginFailErr     error
	loginFailUntil   time.Time
	loginFailBackoff time.Duration

	v5Mu           sync.RWMutex
	v5BaseURL      string
	useV5StopStart map[string]bool // primary endpoint -> prefer v5 fallback endpoint
}

type qbTarget struct {
	cfg     *config.QBittorrentConfig
	baseURL string
	origin  string
	fp      string
	timeout time.Duration
}

func (t qbTarget) authFP() string {
	if t.fp != "" {
		return t.fp
	}
	if t.cfg == nil {
		return authFingerprint(t.baseURL, "", "")
	}
	return authFingerprint(t.baseURL, t.cfg.Username, t.cfg.Password)
}

func newDefaultTransport() *http.Transport {
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.MaxIdleConns = 64
	tr.MaxIdleConnsPerHost = 16
	tr.IdleConnTimeout = 90 * time.Second
	return tr
}

// NewClient constructs a new qBittorrent Web API v2 client backed by cfgMgr.
func NewClient(cfgMgr *config.Manager, opts ...Option) *Client {
	jar, _ := cookiejar.New(nil)
	c := &Client{
		cfgMgr: cfgMgr,
		jar:    jar,
		httpClient: &http.Client{
			Jar:       jar,
			Transport: newDefaultTransport(),
		},
		loginFailBackoff: defaultLoginFailBackoff,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(c)
		}
	}
	return c
}

// Login authenticates with qBittorrent via POST /api/v2/auth/login and stores the session cookie.
// Explicit Login always performs a fresh authentication attempt, bypassing any negative-cache backoff.
func (c *Client) Login(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	target, err := c.qbConfig()
	if err != nil {
		return err
	}
	_, err = c.doLoginSingleflight(ctx, target, true)
	return err
}

func (c *Client) performLoginHTTP(ctx context.Context, target qbTarget) error {
	form := url.Values{}
	form.Set("username", target.cfg.Username)
	form.Set("password", target.cfg.Password)

	status, body, err := c.executeOnce(ctx, target, http.MethodPost, "/api/v2/auth/login",
		"application/x-www-form-urlencoded", []byte(form.Encode()))
	if err != nil {
		return fmt.Errorf("qbittorrent login request: %w", err)
	}
	trimmed := strings.TrimSpace(string(body))
	if status == http.StatusForbidden {
		return &APIError{Endpoint: "/api/v2/auth/login", StatusCode: status, Body: trimmed}
	}
	if status < 200 || status >= 300 {
		return &APIError{Endpoint: "/api/v2/auth/login", StatusCode: status, Body: trimmed}
	}
	if !strings.HasPrefix(strings.ToLower(trimmed), "ok") {
		return fmt.Errorf("qbittorrent login failed: %s", trimmed)
	}
	return nil
}

func (c *Client) runLoginFlight(flightCtx context.Context, target qbTarget, f *loginFlight) {
	defer f.cancel()

	err := c.performLoginHTTP(flightCtx, target)

	c.loginMu.Lock()
	isCurrent := c.inFlightLogin == f
	if err != nil {
		f.err = err
		if isCurrent {
			c.inFlightLogin = nil
			c.loggedIn = false
			// Only negative-cache real auth/HTTP/network failures, never waiter cancellations.
			if flightCtx.Err() == nil && c.loginFailBackoff > 0 {
				c.loginFailFP = f.fp
				c.loginFailErr = err
				c.loginFailUntil = time.Now().Add(c.loginFailBackoff)
			}
		}
	} else {
		if isCurrent {
			c.inFlightLogin = nil
			c.loggedIn = true
			c.authFingerprint = f.fp
			c.authGen++
			c.loginFailFP = ""
			c.loginFailErr = nil
			c.loginFailUntil = time.Time{}
			f.gen = c.authGen
		} else {
			// A newer login flight superseded this one; avoid clobbering newer state.
			f.gen = c.authGen
		}
	}
	c.loginMu.Unlock()

	close(f.done)
}

func (c *Client) waitLoginFlight(ctx context.Context, f *loginFlight) (uint64, error) {
	select {
	case <-f.done:
		return f.gen, f.err
	case <-ctx.Done():
		c.loginMu.Lock()
		f.waiters--
		if f.waiters == 0 {
			if c.inFlightLogin == f {
				c.inFlightLogin = nil
			}
			f.cancel()
		}
		c.loginMu.Unlock()
		return 0, ctx.Err()
	}
}

func (c *Client) doLoginSingleflight(ctx context.Context, target qbTarget, forceFresh bool) (uint64, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	fp := target.authFP()

	c.loginMu.Lock()
	if !forceFresh {
		if c.loggedIn && c.authFingerprint == fp {
			gen := c.authGen
			c.loginMu.Unlock()
			return gen, nil
		}
		if c.loginFailFP == fp && c.loginFailErr != nil && time.Now().Before(c.loginFailUntil) {
			failErr := c.loginFailErr
			c.loginMu.Unlock()
			return 0, failErr
		}
	}

	// Reset negative cache immediately when credentials/host fingerprint changes or on explicit Login.
	if forceFresh || (c.loginFailFP != "" && c.loginFailFP != fp) {
		c.loginFailFP = ""
		c.loginFailErr = nil
		c.loginFailUntil = time.Time{}
	}

	var f *loginFlight
	if !forceFresh && c.inFlightLogin != nil && c.inFlightLogin.fp == fp {
		f = c.inFlightLogin
		f.waiters++
	} else {
		flightCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
		f = &loginFlight{
			fp:      fp,
			done:    make(chan struct{}),
			waiters: 1,
			cancel:  cancel,
		}
		c.inFlightLogin = f
		go c.runLoginFlight(flightCtx, target, f)
	}
	c.loginMu.Unlock()

	return c.waitLoginFlight(ctx, f)
}

func (c *Client) ensureLogin(ctx context.Context, target qbTarget) (uint64, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	fp := target.authFP()

	// Fast path: concurrent readers proceed under RLock once logged in, or
	// short-circuit immediately during negative-cache backoff for the same credentials.
	c.loginMu.RLock()
	if c.loggedIn && c.authFingerprint == fp {
		gen := c.authGen
		c.loginMu.RUnlock()
		return gen, nil
	}
	if c.loginFailFP == fp && c.loginFailErr != nil && time.Now().Before(c.loginFailUntil) {
		failErr := c.loginFailErr
		c.loginMu.RUnlock()
		return 0, failErr
	}
	c.loginMu.RUnlock()

	return c.doLoginSingleflight(ctx, target, false)
}

func (c *Client) reloginIfNeeded(ctx context.Context, failedGen uint64) (qbTarget, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return qbTarget{}, err
	}
	target, err := c.qbConfig()
	if err != nil {
		return qbTarget{}, err
	}
	fp := target.authFP()

	c.loginMu.Lock()
	// Another goroutine already refreshed the session with the latest config while our request was in flight.
	if c.loggedIn && c.authGen != failedGen && c.authFingerprint == fp {
		c.loginMu.Unlock()
		return target, nil
	}
	// Reset negative cache immediately when credentials/host fingerprint changes.
	if c.loginFailFP != "" && c.loginFailFP != fp {
		c.loginFailFP = ""
		c.loginFailErr = nil
		c.loginFailUntil = time.Time{}
	}
	if c.loginFailFP == fp && c.loginFailErr != nil && time.Now().Before(c.loginFailUntil) {
		failErr := c.loginFailErr
		c.loginMu.Unlock()
		return target, failErr
	}

	var f *loginFlight
	if c.inFlightLogin != nil && c.inFlightLogin.fp == fp {
		f = c.inFlightLogin
		f.waiters++
	} else {
		if c.authGen == failedGen {
			c.loggedIn = false
		}
		flightCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
		f = &loginFlight{
			fp:      fp,
			done:    make(chan struct{}),
			waiters: 1,
			cancel:  cancel,
		}
		c.inFlightLogin = f
		go c.runLoginFlight(flightCtx, target, f)
	}
	c.loginMu.Unlock()

	if _, loginErr := c.waitLoginFlight(ctx, f); loginErr != nil {
		return target, loginErr
	}
	return target, nil
}

func (c *Client) doRequest(ctx context.Context, method, endpoint, contentType string, body []byte) (int, []byte, string, error) {
	target, err := c.qbConfig()
	if err != nil {
		return 0, nil, "", err
	}
	return c.doRequestWithTarget(ctx, target, method, endpoint, contentType, body)
}

func (c *Client) doRequestWithTarget(ctx context.Context, target qbTarget, method, endpoint, contentType string, body []byte) (int, []byte, string, error) {
	gen, err := c.ensureLogin(ctx, target)
	if err != nil {
		return 0, nil, target.baseURL, err
	}

	usedBaseURL := target.baseURL
	status, respBody, err := c.executeOnce(ctx, target, method, endpoint, contentType, body)
	if err != nil {
		return 0, nil, usedBaseURL, err
	}
	if status == http.StatusForbidden {
		latestTarget, reloginErr := c.reloginIfNeeded(ctx, gen)
		if reloginErr != nil {
			return status, respBody, usedBaseURL, reloginErr
		}
		usedBaseURL = latestTarget.baseURL
		status, respBody, err = c.executeOnce(ctx, latestTarget, method, endpoint, contentType, body)
		if err != nil {
			return 0, nil, usedBaseURL, err
		}
	}
	return status, respBody, usedBaseURL, nil
}

func (c *Client) doOK(ctx context.Context, method, endpoint, contentType string, body []byte) ([]byte, error) {
	status, respBody, _, err := c.doRequest(ctx, method, endpoint, contentType, body)
	if err != nil {
		return nil, err
	}
	if status < 200 || status >= 300 {
		return respBody, &APIError{
			Endpoint:   endpoint,
			StatusCode: status,
			Body:       strings.TrimSpace(string(respBody)),
		}
	}
	return respBody, nil
}

func (c *Client) executeOnce(
	ctx context.Context,
	target qbTarget,
	method, endpoint, contentType string,
	body []byte,
) (int, []byte, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	timeout := target.timeout
	if timeout <= 0 {
		timeout = time.Duration(target.cfg.TimeoutSeconds) * time.Second
		if timeout <= 0 {
			timeout = 30 * time.Second
		}
	}
	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	var bodyReader io.Reader
	if len(body) > 0 {
		bodyReader = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(reqCtx, method, target.baseURL+endpoint, bodyReader)
	if err != nil {
		return 0, nil, fmt.Errorf("create request %s: %w", endpoint, err)
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	req.Header.Set("Referer", target.baseURL+"/")
	req.Header.Set("Origin", target.origin)

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer func() { _ = resp.Body.Close() }()

	data, err := readLimitedBody(resp, maxResponseBodyBytes)
	if err != nil {
		return resp.StatusCode, nil, fmt.Errorf("read response %s: %w", endpoint, err)
	}
	return resp.StatusCode, data, nil
}

func readLimitedBody(resp *http.Response, maxBytes int64) ([]byte, error) {
	lr := io.LimitReader(resp.Body, maxBytes)
	if resp.ContentLength > 0 && resp.ContentLength <= maxBytes {
		buf := make([]byte, 0, int(resp.ContentLength)+1)
		for {
			if len(buf) == cap(buf) {
				grown := make([]byte, len(buf), cap(buf)*2)
				copy(grown, buf)
				buf = grown
			}
			n, err := lr.Read(buf[len(buf):cap(buf)])
			buf = buf[:len(buf)+n]
			if err != nil {
				if err == io.EOF {
					return buf, nil
				}
				return buf, err
			}
		}
	}
	return io.ReadAll(lr)
}

func (c *Client) qbConfig() (qbTarget, error) {
	if c.cfgMgr == nil {
		return qbTarget{}, errors.New("qbittorrent config manager is nil")
	}
	cfg := &c.cfgMgr.ReadOnly().QBittorrent

	c.targetMu.RLock()
	if c.hasCachedTarget &&
		c.cachedRawHost == cfg.Host &&
		c.cachedRawUser == cfg.Username &&
		c.cachedRawPass == cfg.Password &&
		c.cachedRawTO == cfg.TimeoutSeconds {
		t := qbTarget{
			cfg:     cfg,
			baseURL: c.cachedBaseURL,
			origin:  c.cachedOrigin,
			fp:      c.cachedFP,
			timeout: c.cachedTimeout,
		}
		c.targetMu.RUnlock()
		return t, nil
	}
	c.targetMu.RUnlock()

	baseURL, origin, err := normalizeBaseURLAndOrigin(cfg.Host)
	if err != nil {
		return qbTarget{cfg: cfg}, err
	}
	fp := authFingerprint(baseURL, cfg.Username, cfg.Password)
	timeout := time.Duration(cfg.TimeoutSeconds) * time.Second
	if timeout <= 0 {
		timeout = 30 * time.Second
	}

	c.targetMu.Lock()
	c.cachedRawHost = cfg.Host
	c.cachedRawUser = cfg.Username
	c.cachedRawPass = cfg.Password
	c.cachedRawTO = cfg.TimeoutSeconds
	c.cachedBaseURL = baseURL
	c.cachedOrigin = origin
	c.cachedFP = fp
	c.cachedTimeout = timeout
	c.hasCachedTarget = true
	c.targetMu.Unlock()

	return qbTarget{
		cfg:     cfg,
		baseURL: baseURL,
		origin:  origin,
		fp:      fp,
		timeout: timeout,
	}, nil
}

func normalizeBaseURLAndOrigin(raw string) (string, string, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return "", "", errors.New("qbittorrent host is not configured")
	}
	if !strings.HasPrefix(s, "http://") && !strings.HasPrefix(s, "https://") {
		s = "http://" + s
	}
	u, err := url.Parse(s)
	if err != nil || u.Host == "" {
		return "", "", fmt.Errorf("invalid qbittorrent host %q", raw)
	}
	baseURL := strings.TrimRight(u.String(), "/")
	origin := baseURL
	if u.Scheme != "" && u.Host != "" {
		origin = u.Scheme + "://" + u.Host
	}
	return baseURL, origin, nil
}

func authFingerprint(baseURL, username, password string) string {
	return baseURL + "\x00" + username + "\x00" + password
}

// GetVersion returns the qBittorrent application version via GET /api/v2/app/version.
func (c *Client) GetVersion(ctx context.Context) (string, error) {
	body, err := c.doOK(ctx, http.MethodGet, "/api/v2/app/version", "", nil)
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(body)), nil
}

// TestConnection performs a fresh login and queries the application version.
func (c *Client) TestConnection(ctx context.Context) (string, error) {
	if err := c.Login(ctx); err != nil {
		return "", err
	}
	return c.GetVersion(ctx)
}

// GetTransferInfo returns global transfer speed/volume/connection info via GET /api/v2/transfer/info.
func (c *Client) GetTransferInfo(ctx context.Context) (*TransferInfo, error) {
	body, err := c.doOK(ctx, http.MethodGet, "/api/v2/transfer/info", "", nil)
	if err != nil {
		return nil, err
	}
	var info TransferInfo
	if err := json.Unmarshal(body, &info); err != nil {
		return nil, fmt.Errorf("decode transfer info: %w", err)
	}
	return &info, nil
}

// MainDataResponse models a qBittorrent /api/v2/sync/maindata incremental delta payload.
type MainDataResponse struct {
	RID             int64                      `json:"rid"`
	FullUpdate      bool                       `json:"full_update"`
	Torrents        map[string]json.RawMessage `json:"torrents,omitempty"`
	TorrentsRemoved []string                   `json:"torrents_removed,omitempty"`
}

// SyncMainData queries GET /api/v2/sync/maindata?rid=<rid> for incremental torrent state deltas.
// Pass rid=0 on the initial call (or after host change/reset) to receive full_update=true.
func (c *Client) SyncMainData(ctx context.Context, rid int64) (*MainDataResponse, error) {
	if rid < 0 {
		rid = 0
	}
	endpoint := fmt.Sprintf("/api/v2/sync/maindata?rid=%d", rid)
	body, err := c.doOK(ctx, http.MethodGet, endpoint, "", nil)
	if err != nil {
		return nil, err
	}
	var resp MainDataResponse
	if err := json.Unmarshal(body, &resp); err != nil {
		return nil, fmt.Errorf("decode sync maindata: %w", err)
	}
	return &resp, nil
}

// ListTorrents queries GET /api/v2/torrents/info optionally filtered by hashes, category, and tag.
// Large hash slices are automatically chunked into batches of 50 to avoid HTTP 414 URI Too Long
// and fetched concurrently with bounded workers while preserving deterministic chunk order.
func (c *Client) ListTorrents(ctx context.Context, hashes []string, category string, tag string) ([]model.QBTorrent, error) {
	cleaned := cleanNonEmpty(hashes)
	if len(cleaned) <= maxListTorrentsHashBatch {
		return c.listTorrentsBatch(ctx, cleaned, category, tag)
	}
	if ctx == nil {
		ctx = context.Background()
	}

	// Ensure session is authenticated once before fanning out so workers hit the RLock fast path.
	target, err := c.qbConfig()
	if err != nil {
		return nil, err
	}
	if _, err := c.ensureLogin(ctx, target); err != nil {
		return nil, err
	}

	numChunks := (len(cleaned) + maxListTorrentsHashBatch - 1) / maxListTorrentsHashBatch
	chunks := make([][]string, 0, numChunks)
	for start := 0; start < len(cleaned); start += maxListTorrentsHashBatch {
		end := start + maxListTorrentsHashBatch
		if end > len(cleaned) {
			end = len(cleaned)
		}
		chunks = append(chunks, cleaned[start:end])
	}

	workers := maxListTorrentsWorkers
	if len(chunks) < workers {
		workers = len(chunks)
	}

	batchCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	results := make([][]model.QBTorrent, len(chunks))
	var (
		nextIdx  atomic.Int64
		wg       sync.WaitGroup
		errOnce  sync.Once
		firstErr error
	)

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				idx := int(nextIdx.Add(1) - 1)
				if idx >= len(chunks) {
					return
				}
				if err := batchCtx.Err(); err != nil {
					errOnce.Do(func() { firstErr = err })
					return
				}
				batch, err := c.listTorrentsBatch(batchCtx, chunks[idx], category, tag)
				if err != nil {
					errOnce.Do(func() {
						firstErr = err
						cancel()
					})
					return
				}
				results[idx] = batch
			}
		}()
	}
	wg.Wait()

	if firstErr != nil {
		return nil, firstErr
	}

	all := make([]model.QBTorrent, 0, len(cleaned))
	seen := make(map[string]struct{}, len(cleaned))
	for _, batch := range results {
		for _, t := range batch {
			key := strings.ToLower(strings.TrimSpace(t.Hash))
			if key != "" {
				if _, dup := seen[key]; dup {
					continue
				}
				seen[key] = struct{}{}
			}
			all = append(all, t)
		}
	}
	return all, nil
}

func (c *Client) listTorrentsBatch(ctx context.Context, hashes []string, category string, tag string) ([]model.QBTorrent, error) {
	q := url.Values{}
	if len(hashes) > 0 {
		q.Set("hashes", strings.Join(hashes, "|"))
	}
	if cat := strings.TrimSpace(category); cat != "" {
		q.Set("category", cat)
	}
	if t := strings.TrimSpace(tag); t != "" {
		q.Set("tag", t)
	}

	endpoint := "/api/v2/torrents/info"
	if encoded := q.Encode(); encoded != "" {
		endpoint += "?" + encoded
	}
	body, err := c.doOK(ctx, http.MethodGet, endpoint, "", nil)
	if err != nil {
		return nil, err
	}
	var torrents []model.QBTorrent
	if len(bytes.TrimSpace(body)) == 0 {
		return []model.QBTorrent{}, nil
	}
	if err := json.Unmarshal(body, &torrents); err != nil {
		return nil, fmt.Errorf("decode torrents list: %w", err)
	}
	if torrents == nil {
		torrents = []model.QBTorrent{}
	}
	return torrents, nil
}

// GetTorrentFiles returns the file list for a torrent via GET /api/v2/torrents/files.
func (c *Client) GetTorrentFiles(ctx context.Context, hash string) ([]model.QBTorrentFile, error) {
	hash = strings.TrimSpace(hash)
	if hash == "" {
		return nil, errors.New("empty torrent hash")
	}
	q := url.Values{}
	q.Set("hash", hash)
	body, err := c.doOK(ctx, http.MethodGet, "/api/v2/torrents/files?"+q.Encode(), "", nil)
	if err != nil {
		return nil, err
	}

	type rawTorrentFile struct {
		Index    *int    `json:"index"`
		Name     string  `json:"name"`
		Size     int64   `json:"size"`
		Progress float64 `json:"progress"`
		Priority int     `json:"priority"`
	}

	var raw []rawTorrentFile
	if len(bytes.TrimSpace(body)) == 0 {
		return []model.QBTorrentFile{}, nil
	}
	if err := json.Unmarshal(body, &raw); err != nil {
		return nil, fmt.Errorf("decode torrent files: %w", err)
	}
	files := make([]model.QBTorrentFile, len(raw))
	for i, rf := range raw {
		idx := i
		if rf.Index != nil {
			idx = *rf.Index
		}
		files[i] = model.QBTorrentFile{
			Index:    idx,
			Name:     rf.Name,
			Size:     rf.Size,
			Progress: rf.Progress,
			Priority: rf.Priority,
		}
	}
	return files, nil
}

// AddTorrentURL adds a torrent by magnet link or HTTP(S) torrent URL via POST /api/v2/torrents/add.
func (c *Client) AddTorrentURL(ctx context.Context, torrentURL string, opts AddOptions) error {
	torrentURL = strings.TrimSpace(torrentURL)
	if torrentURL == "" {
		return errors.New("empty torrent URL")
	}

	var buf bytes.Buffer
	buf.Grow(len(torrentURL) + 512)
	mw := multipart.NewWriter(&buf)
	if err := mw.WriteField("urls", torrentURL); err != nil {
		return err
	}
	if err := writeAddOptions(mw, opts); err != nil {
		return err
	}
	if err := mw.Close(); err != nil {
		return err
	}
	return c.postTorrentAdd(ctx, mw.FormDataContentType(), buf.Bytes())
}

// AddTorrentFile uploads raw .torrent file bytes via POST /api/v2/torrents/add.
func (c *Client) AddTorrentFile(ctx context.Context, filename string, data []byte, opts AddOptions) error {
	if len(data) == 0 {
		return errors.New("empty torrent file data")
	}
	filename = strings.TrimSpace(filename)
	if filename == "" {
		filename = "torrent.torrent"
	}

	var buf bytes.Buffer
	buf.Grow(len(data) + 1024)
	mw := multipart.NewWriter(&buf)
	part, err := mw.CreateFormFile("torrents", filename)
	if err != nil {
		return err
	}
	if _, err := part.Write(data); err != nil {
		return err
	}
	if err := writeAddOptions(mw, opts); err != nil {
		return err
	}
	if err := mw.Close(); err != nil {
		return err
	}
	return c.postTorrentAdd(ctx, mw.FormDataContentType(), buf.Bytes())
}

func writeAddOptions(mw *multipart.Writer, opts AddOptions) error {
	write := func(k, v string) error {
		if v == "" {
			return nil
		}
		return mw.WriteField(k, v)
	}
	if err := write("savepath", strings.TrimSpace(opts.SavePath)); err != nil {
		return err
	}
	if err := write("category", strings.TrimSpace(opts.Category)); err != nil {
		return err
	}
	if err := write("tags", strings.TrimSpace(opts.Tags)); err != nil {
		return err
	}
	if opts.Paused {
		// qBittorrent v4 uses "paused"; v5 introduced "stopped" (keeping "paused" as alias).
		if err := mw.WriteField("paused", "true"); err != nil {
			return err
		}
		if err := mw.WriteField("stopped", "true"); err != nil {
			return err
		}
	}
	if opts.UpLimitKB > 0 {
		if err := mw.WriteField("upLimit", strconv.FormatInt(opts.UpLimitKB*1024, 10)); err != nil {
			return err
		}
	}
	if opts.DLLimitKB > 0 {
		if err := mw.WriteField("dlLimit", strconv.FormatInt(opts.DLLimitKB*1024, 10)); err != nil {
			return err
		}
	}
	if opts.RatioLimit > 0 {
		if err := mw.WriteField("ratioLimit", strconv.FormatFloat(opts.RatioLimit, 'f', 2, 64)); err != nil {
			return err
		}
	}
	if opts.SeedingTimeLimit > 0 {
		if err := mw.WriteField("seedingTimeLimit", strconv.Itoa(opts.SeedingTimeLimit)); err != nil {
			return err
		}
	}
	if opts.AutoTMM {
		if err := mw.WriteField("autoTMM", "true"); err != nil {
			return err
		}
	} else if strings.TrimSpace(opts.SavePath) != "" {
		if err := mw.WriteField("autoTMM", "false"); err != nil {
			return err
		}
	}
	return nil
}

func (c *Client) postTorrentAdd(ctx context.Context, contentType string, payload []byte) error {
	body, err := c.doOK(ctx, http.MethodPost, "/api/v2/torrents/add", contentType, payload)
	if err != nil {
		return err
	}
	trimmed := strings.TrimSpace(string(body))
	if strings.HasPrefix(strings.ToLower(trimmed), "fail") {
		return fmt.Errorf("qbittorrent rejected torrent add: %s", trimmed)
	}
	return nil
}

// PauseTorrents pauses/stops the specified torrents.
// It tries qB v4 /api/v2/torrents/pause and falls back to qB v5 /api/v2/torrents/stop on HTTP 404.
func (c *Client) PauseTorrents(ctx context.Context, hashes []string) error {
	cleaned := cleanNonEmpty(hashes)
	if len(cleaned) == 0 {
		return nil
	}
	form := url.Values{}
	form.Set("hashes", strings.Join(cleaned, "|"))
	return c.postFormWithFallback(ctx, "/api/v2/torrents/pause", "/api/v2/torrents/stop", form)
}

// ResumeTorrents resumes/starts the specified torrents.
// It tries qB v4 /api/v2/torrents/resume and falls back to qB v5 /api/v2/torrents/start on HTTP 404.
func (c *Client) ResumeTorrents(ctx context.Context, hashes []string) error {
	cleaned := cleanNonEmpty(hashes)
	if len(cleaned) == 0 {
		return nil
	}
	form := url.Values{}
	form.Set("hashes", strings.Join(cleaned, "|"))
	return c.postFormWithFallback(ctx, "/api/v2/torrents/resume", "/api/v2/torrents/start", form)
}

func (c *Client) shouldUseV5Fallback(baseURL, primary string) bool {
	c.v5Mu.RLock()
	defer c.v5Mu.RUnlock()
	return c.v5BaseURL == baseURL && c.useV5StopStart[primary]
}

func (c *Client) setUseV5Fallback(baseURL, primary string, useFallback bool) {
	c.v5Mu.Lock()
	defer c.v5Mu.Unlock()
	if c.v5BaseURL != baseURL || c.useV5StopStart == nil {
		c.v5BaseURL = baseURL
		c.useV5StopStart = make(map[string]bool, 2)
	}
	c.useV5StopStart[primary] = useFallback
}

func (c *Client) postFormWithFallback(ctx context.Context, primary, fallback string, form url.Values) error {
	encoded := []byte(form.Encode())
	target, err := c.qbConfig()
	if err != nil {
		return err
	}

	preferFallback := fallback != "" && c.shouldUseV5Fallback(target.baseURL, primary)
	first, second := primary, fallback
	if preferFallback {
		first, second = fallback, primary
	}

	status, respBody, usedBaseURL, err := c.doRequestWithTarget(ctx, target, http.MethodPost, first, "application/x-www-form-urlencoded", encoded)
	if err != nil {
		return err
	}
	if status == http.StatusNotFound && second != "" {
		status2, respBody2, usedBaseURL2, err2 := c.doRequest(ctx, http.MethodPost, second, "application/x-www-form-urlencoded", encoded)
		if err2 != nil {
			return err2
		}
		if status2 < 200 || status2 >= 300 {
			return &APIError{
				Endpoint:   second,
				StatusCode: status2,
				Body:       strings.TrimSpace(string(respBody2)),
			}
		}
		c.setUseV5Fallback(usedBaseURL2, primary, second == fallback)
		return nil
	}
	if status < 200 || status >= 300 {
		return &APIError{
			Endpoint:   first,
			StatusCode: status,
			Body:       strings.TrimSpace(string(respBody)),
		}
	}
	if !preferFallback && fallback != "" && c.shouldUseV5Fallback(usedBaseURL, primary) {
		c.setUseV5Fallback(usedBaseURL, primary, false)
	}
	return nil
}

// RecheckTorrents triggers a force-recheck of the specified torrents via POST /api/v2/torrents/recheck.
func (c *Client) RecheckTorrents(ctx context.Context, hashes []string) error {
	cleaned := cleanNonEmpty(hashes)
	if len(cleaned) == 0 {
		return nil
	}
	form := url.Values{}
	form.Set("hashes", strings.Join(cleaned, "|"))
	_, err := c.doOK(ctx, http.MethodPost, "/api/v2/torrents/recheck", "application/x-www-form-urlencoded", []byte(form.Encode()))
	return err
}

// DeleteTorrents removes torrents from qBittorrent via POST /api/v2/torrents/delete.
func (c *Client) DeleteTorrents(ctx context.Context, hashes []string, deleteFiles bool) error {
	cleaned := cleanNonEmpty(hashes)
	if len(cleaned) == 0 {
		return nil
	}
	form := url.Values{}
	form.Set("hashes", strings.Join(cleaned, "|"))
	form.Set("deleteFiles", strconv.FormatBool(deleteFiles))
	_, err := c.doOK(ctx, http.MethodPost, "/api/v2/torrents/delete", "application/x-www-form-urlencoded", []byte(form.Encode()))
	return err
}

// SetDownloadLimit sets the download speed limit (in bytes/sec; 0 = unlimited) via POST /api/v2/torrents/setDownloadLimit.
func (c *Client) SetDownloadLimit(ctx context.Context, hashes []string, limitBytesPerSec int64) error {
	cleaned := cleanNonEmpty(hashes)
	if len(cleaned) == 0 {
		return nil
	}
	if limitBytesPerSec < 0 {
		limitBytesPerSec = 0
	}
	form := url.Values{}
	form.Set("hashes", strings.Join(cleaned, "|"))
	form.Set("limit", strconv.FormatInt(limitBytesPerSec, 10))
	_, err := c.doOK(ctx, http.MethodPost, "/api/v2/torrents/setDownloadLimit", "application/x-www-form-urlencoded", []byte(form.Encode()))
	return err
}

// SetUploadLimit sets the upload speed limit (in bytes/sec; 0 = unlimited) via POST /api/v2/torrents/setUploadLimit.
func (c *Client) SetUploadLimit(ctx context.Context, hashes []string, limitBytesPerSec int64) error {
	cleaned := cleanNonEmpty(hashes)
	if len(cleaned) == 0 {
		return nil
	}
	if limitBytesPerSec < 0 {
		limitBytesPerSec = 0
	}
	form := url.Values{}
	form.Set("hashes", strings.Join(cleaned, "|"))
	form.Set("limit", strconv.FormatInt(limitBytesPerSec, 10))
	_, err := c.doOK(ctx, http.MethodPost, "/api/v2/torrents/setUploadLimit", "application/x-www-form-urlencoded", []byte(form.Encode()))
	return err
}

// AddTags attaches comma-separated tags to torrents via POST /api/v2/torrents/addTags.
func (c *Client) AddTags(ctx context.Context, hashes []string, tags []string) error {
	cleanedHashes := cleanNonEmpty(hashes)
	cleanedTags := cleanNonEmpty(tags)
	if len(cleanedHashes) == 0 || len(cleanedTags) == 0 {
		return nil
	}
	form := url.Values{}
	form.Set("hashes", strings.Join(cleanedHashes, "|"))
	form.Set("tags", strings.Join(cleanedTags, ","))
	_, err := c.doOK(ctx, http.MethodPost, "/api/v2/torrents/addTags", "application/x-www-form-urlencoded", []byte(form.Encode()))
	return err
}

// RemoveTags removes comma-separated tags from torrents via POST /api/v2/torrents/removeTags.
func (c *Client) RemoveTags(ctx context.Context, hashes []string, tags []string) error {
	cleanedHashes := cleanNonEmpty(hashes)
	cleanedTags := cleanNonEmpty(tags)
	if len(cleanedHashes) == 0 || len(cleanedTags) == 0 {
		return nil
	}
	form := url.Values{}
	form.Set("hashes", strings.Join(cleanedHashes, "|"))
	form.Set("tags", strings.Join(cleanedTags, ","))
	_, err := c.doOK(ctx, http.MethodPost, "/api/v2/torrents/removeTags", "application/x-www-form-urlencoded", []byte(form.Encode()))
	return err
}

// SetCategory sets the category of torrents via POST /api/v2/torrents/setCategory.
func (c *Client) SetCategory(ctx context.Context, hashes []string, category string) error {
	cleanedHashes := cleanNonEmpty(hashes)
	if len(cleanedHashes) == 0 {
		return nil
	}
	form := url.Values{}
	form.Set("hashes", strings.Join(cleanedHashes, "|"))
	form.Set("category", strings.TrimSpace(category))
	_, err := c.doOK(ctx, http.MethodPost, "/api/v2/torrents/setCategory", "application/x-www-form-urlencoded", []byte(form.Encode()))
	return err
}

// SetFilePriority sets the download priority (0=skip, 1=normal, 6=high, 7=max) of specific files in a torrent.
func (c *Client) SetFilePriority(ctx context.Context, hash string, fileIDs []int, priority int) error {
	hash = strings.TrimSpace(hash)
	if hash == "" || len(fileIDs) == 0 {
		return nil
	}
	ids := make([]string, 0, len(fileIDs))
	for _, id := range fileIDs {
		ids = append(ids, strconv.Itoa(id))
	}
	form := url.Values{}
	form.Set("hash", hash)
	form.Set("id", strings.Join(ids, "|"))
	form.Set("priority", strconv.Itoa(priority))
	_, err := c.doOK(ctx, http.MethodPost, "/api/v2/torrents/filePrio", "application/x-www-form-urlencoded", []byte(form.Encode()))
	return err
}

// ListCategories returns all configured categories from GET /api/v2/torrents/categories.
func (c *Client) ListCategories(ctx context.Context) (map[string]CategoryInfo, error) {
	body, err := c.doOK(ctx, http.MethodGet, "/api/v2/torrents/categories", "", nil)
	if err != nil {
		return nil, err
	}
	cats := make(map[string]CategoryInfo)
	if len(bytes.TrimSpace(body)) == 0 {
		return cats, nil
	}
	if err := json.Unmarshal(body, &cats); err != nil {
		return nil, fmt.Errorf("decode categories: %w", err)
	}
	return cats, nil
}

// CreateCategory creates a new category in qBittorrent via POST /api/v2/torrents/createCategory.
func (c *Client) CreateCategory(ctx context.Context, name, savePath string) error {
	name = strings.TrimSpace(name)
	if name == "" {
		return errors.New("empty category name")
	}
	form := url.Values{}
	form.Set("category", name)
	form.Set("savePath", strings.TrimSpace(savePath))
	_, err := c.doOK(ctx, http.MethodPost, "/api/v2/torrents/createCategory", "application/x-www-form-urlencoded", []byte(form.Encode()))
	return err
}

// EditCategory updates an existing category's savePath via POST /api/v2/torrents/editCategory.
func (c *Client) EditCategory(ctx context.Context, name, savePath string) error {
	name = strings.TrimSpace(name)
	if name == "" {
		return errors.New("empty category name")
	}
	form := url.Values{}
	form.Set("category", name)
	form.Set("savePath", strings.TrimSpace(savePath))
	_, err := c.doOK(ctx, http.MethodPost, "/api/v2/torrents/editCategory", "application/x-www-form-urlencoded", []byte(form.Encode()))
	return err
}

// SyncCategories creates or updates qBittorrent categories for Movie, TV, Anime, and Brush
// according to the configured DownloadPlanConfig, returning the number of categories created or updated.
func (c *Client) SyncCategories(ctx context.Context, plan config.DownloadPlanConfig) (int, error) {
	existing, err := c.ListCategories(ctx)
	if err != nil {
		return 0, err
	}

	plans := []config.DownloadCategoryPlan{
		plan.Movie,
		plan.TV,
		plan.Anime,
		plan.Brush,
	}

	seen := make(map[string]struct{}, len(plans))
	changed := 0
	for _, p := range plans {
		name := strings.TrimSpace(p.Category)
		savePath := strings.TrimSpace(p.SavePath)
		if name == "" {
			continue
		}
		if _, dup := seen[name]; dup {
			continue
		}
		seen[name] = struct{}{}

		cur, ok := existing[name]
		if !ok {
			if err := c.CreateCategory(ctx, name, savePath); err != nil {
				return changed, fmt.Errorf("create category %q: %w", name, err)
			}
			changed++
			continue
		}
		if savePath != "" && normalizeCategorySavePath(cur.SavePath) != normalizeCategorySavePath(savePath) {
			if err := c.EditCategory(ctx, name, savePath); err != nil {
				return changed, fmt.Errorf("edit category %q: %w", name, err)
			}
			changed++
		}
	}
	return changed, nil
}

func normalizeCategorySavePath(p string) string {
	p = strings.TrimSpace(p)
	if p == "" {
		return ""
	}
	s := strings.ReplaceAll(p, "\\", "/")
	return path.Clean(s)
}

func cleanNonEmpty(items []string) []string {
	if len(items) == 0 {
		return nil
	}
	out := make([]string, 0, len(items))
	for _, item := range items {
		if trimmed := strings.TrimSpace(item); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}

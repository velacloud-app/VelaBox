package mteam

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"velabox/internal/config"
	"velabox/internal/model"
)

const (
	defaultDomain         = "https://kp.m-team.cc"
	defaultUserAgent      = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
	defaultTimeoutSeconds = 15
	defaultMaxRetries     = 3
	defaultRetryBaseDelay = time.Second
	bytesPerGB            = 1024 * 1024 * 1024
	maxResponseBodyBytes  = 32 << 20 // 32 MiB safety cap
	maxLargePackWorkers   = 3
)

var (
	imdbIDPattern = regexp.MustCompile(`tt\d+`)
	locationCache sync.Map // tz string -> *time.Location
	knownModes    = map[string]bool{
		"normal":    true,
		"adult":     true,
		"movie":     true,
		"tvshow":    true,
		"waterfall": true,
		"rankings":  true,
		"music":     true,
		"game":      true,
	}
	mteamRFC3339Layouts = []string{
		time.RFC3339Nano,
		time.RFC3339,
	}
	mteamLocalDateLayouts = []string{
		"2006-01-02 15:04:05",
		"2006-01-02T15:04:05",
		"2006-01-02 15:04",
		"20060102_1504",
	}
)

// Option configures an M-Team API Client.
type Option func(*Client)

// WithHTTPClient injects a custom *http.Client (useful for testing).
func WithHTTPClient(hc *http.Client) Option {
	return func(c *Client) {
		if hc != nil {
			c.customHTTP = hc
		}
	}
}

// WithRetryBaseDelay overrides the base backoff duration between retry attempts.
func WithRetryBaseDelay(d time.Duration) Option {
	return func(c *Client) {
		if d >= 0 {
			c.retryBaseDelay = d
		}
	}
}

// SearchOptions defines parameters for POST /api/torrent/search.
type SearchOptions struct {
	Keyword    string   `json:"keyword"`
	Categories []string `json:"categories"`
	Mode       string   `json:"mode"`        // normal, adult, movie, tvshow
	PageNumber int      `json:"page_number"` // 1-based, defaults to 1
	PageSize   int      `json:"page_size"`   // defaults to 100
	Visible    int      `json:"visible"`     // defaults to 1
	Discount   string   `json:"discount,omitempty"`
}

// Client interacts with M-Team's v2 JSON API and RSS feeds.
type Client struct {
	cfgMgr         *config.Manager
	customHTTP     *http.Client
	retryBaseDelay time.Duration

	mu          sync.RWMutex
	cachedHTTP  *http.Client
	cachedProxy string
	cachedTO    int
}

// NewClient constructs a new M-Team API client backed by the given config.Manager.
func NewClient(cfgMgr *config.Manager, opts ...Option) *Client {
	c := &Client{
		cfgMgr:         cfgMgr,
		retryBaseDelay: defaultRetryBaseDelay,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(c)
		}
	}
	return c
}

func (c *Client) getConfig() *config.Config {
	return c.cfgMgr.ReadOnly()
}

func loadCachedLocation(tz string) *time.Location {
	tz = strings.TrimSpace(tz)
	if tz == "" {
		tz = "Asia/Shanghai"
	}
	if v, ok := locationCache.Load(tz); ok {
		return v.(*time.Location)
	}
	loc, err := time.LoadLocation(tz)
	if err != nil {
		return time.Local
	}
	actual, _ := locationCache.LoadOrStore(tz, loc)
	return actual.(*time.Location)
}

func (c *Client) location() *time.Location {
	return loadCachedLocation(c.getConfig().Server.TZ)
}

// mteamRootDomain returns the canonical "m-team.<tld>" root domain if host is an
// actual M-Team domain (e.g. "kp.m-team.cc", "m-team.cc", "xp.m-team.io"), and false
// for unrelated hosts or custom proxy domains merely containing the substring "m-team".
func mteamRootDomain(host string) (string, bool) {
	lowerHost := strings.ToLower(strings.TrimSuffix(strings.TrimSpace(host), "."))
	if lowerHost == "" {
		return "", false
	}
	lastDot := strings.LastIndexByte(lowerHost, '.')
	if lastDot <= 0 || lastDot == len(lowerHost)-1 {
		return "", false
	}
	tld := lowerHost[lastDot+1:]
	prefix := lowerHost[:lastDot]
	prevDot := strings.LastIndexByte(prefix, '.')
	secondLabel := prefix[prevDot+1:]
	if secondLabel == "m-team" && tld != "" {
		return "m-team." + tld, true
	}
	return "", false
}

func isMTeamDomain(raw string) bool {
	s := strings.TrimSpace(raw)
	if s == "" {
		return false
	}
	if !strings.Contains(s, "://") {
		s = "https://" + s
	}
	u, err := url.Parse(s)
	if err != nil || u.Host == "" {
		return false
	}
	_, ok := mteamRootDomain(u.Hostname())
	return ok
}

func effectivePort(port, scheme string) string {
	if port != "" {
		return port
	}
	if strings.EqualFold(scheme, "https") {
		return "443"
	}
	if strings.EqualFold(scheme, "http") {
		return "80"
	}
	return ""
}

func sameSchemeHostPort(schemeA, hostA, portA, schemeB, hostB, portB string) bool {
	return strings.EqualFold(schemeA, schemeB) &&
		strings.EqualFold(hostA, hostB) &&
		effectivePort(portA, schemeA) == effectivePort(portB, schemeB)
}

func shouldAttachAPIKey(targetURL, cfgDomain string) bool {
	tu, err := url.Parse(strings.TrimSpace(targetURL))
	if err != nil || tu.Host == "" {
		return false
	}
	return shouldAttachAPIKeyURL(tu, cfgDomain)
}

func shouldAttachAPIKeyURL(tu *url.URL, cfgDomain string) bool {
	if tu == nil || tu.Host == "" {
		return false
	}
	targetHost := tu.Hostname()
	targetPort := tu.Port()

	trimmedCfg := strings.TrimSpace(cfgDomain)
	rawCfg := trimmedCfg
	if rawCfg == "" {
		rawCfg = defaultDomain
	}
	if !strings.Contains(rawCfg, "://") {
		rawCfg = "https://" + rawCfg
	}

	cu, err := url.Parse(rawCfg)
	if err != nil || cu.Host == "" {
		return false
	}
	cfgHost := cu.Hostname()
	cfgPort := cu.Port()

	// Match configured site base URL directly.
	if sameSchemeHostPort(cu.Scheme, cfgHost, cfgPort, tu.Scheme, targetHost, targetPort) {
		return true
	}

	// If configured domain is an official M-Team domain (or default), also match
	// its derived API host and any HTTPS *.m-team.<tld> host.
	if rootDomain, ok := mteamRootDomain(cfgHost); ok {
		if sameSchemeHostPort(cu.Scheme, "api."+rootDomain, cfgPort, tu.Scheme, targetHost, targetPort) {
			return true
		}
		if strings.EqualFold(tu.Scheme, "https") {
			if _, targetOK := mteamRootDomain(targetHost); targetOK {
				return true
			}
		}
	}
	return false
}

// APIBaseURL derives the M-Team API base URL from a site domain or URL.
//
// Examples:
//   - "https://kp.m-team.cc"           -> "https://api.m-team.cc"
//   - "https://xp.m-team.io/detail/1"  -> "https://api.m-team.io"
//   - "http://127.0.0.1:18080"         -> "http://127.0.0.1:18080"
func APIBaseURL(domain string) string {
	raw := strings.TrimSpace(domain)
	if raw == "" {
		raw = defaultDomain
	}
	if !strings.Contains(raw, "://") {
		raw = "https://" + raw
	}
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" {
		return strings.TrimRight(raw, "/")
	}

	if rootDomain, ok := mteamRootDomain(u.Hostname()); ok {
		apiHost := "api." + rootDomain
		if port := u.Port(); port != "" {
			apiHost += ":" + port
		}
		return u.Scheme + "://" + apiHost
	}

	return strings.TrimRight(raw, "/")
}

// siteBaseURL returns the base site URL (scheme + host + optional base path) without trailing slash.
func siteBaseURL(domain string) string {
	raw := strings.TrimSpace(domain)
	if raw == "" {
		raw = defaultDomain
	}
	if !strings.Contains(raw, "://") {
		raw = "https://" + raw
	}
	return strings.TrimRight(raw, "/")
}

// resolveAPIBase picks the API base URL for an operation that may also receive a torrent URL.
// When the configured domain is a custom/mock host (not an official m-team.* host), it always takes
// precedence so tests and custom proxies receive all API traffic.
func (c *Client) resolveAPIBase(torrentIDOrURL string) string {
	cfgDomain := strings.TrimSpace(c.getConfig().MTeam.Domain)
	if cfgDomain != "" {
		if !isMTeamDomain(cfgDomain) {
			return APIBaseURL(cfgDomain)
		}
		if isHTTPURL(torrentIDOrURL) && isMTeamDomain(torrentIDOrURL) {
			return APIBaseURL(torrentIDOrURL)
		}
		return APIBaseURL(cfgDomain)
	}
	if isHTTPURL(torrentIDOrURL) {
		return APIBaseURL(torrentIDOrURL)
	}
	return APIBaseURL(defaultDomain)
}

func isHTTPURL(s string) bool {
	ls := strings.ToLower(strings.TrimSpace(s))
	return strings.HasPrefix(ls, "http://") || strings.HasPrefix(ls, "https://")
}

// ExtractTorrentID extracts the numeric/string torrent ID from a raw ID or M-Team URL.
func ExtractTorrentID(torrentIDOrURL string) string {
	s := strings.TrimSpace(torrentIDOrURL)
	if s == "" {
		return ""
	}
	if isHTTPURL(s) {
		u, err := url.Parse(s)
		if err == nil {
			if id := strings.TrimSpace(u.Query().Get("id")); id != "" {
				return id
			}
			trimmed := strings.TrimRight(u.Path, "/")
			if trimmed != "" {
				parts := strings.Split(trimmed, "/")
				return strings.TrimSpace(parts[len(parts)-1])
			}
		}
		return ""
	}
	s = strings.Trim(s, "/")
	if idx := strings.LastIndex(s, "/"); idx != -1 {
		return strings.TrimSpace(s[idx+1:])
	}
	return s
}

// ParseDiscount maps M-Team's discount enum string into upload/download volume factors
// and boolean Free / DoubleFree flags.
func ParseDiscount(discount string) (upFactor, downFactor float64, free, doubleFree bool) {
	switch strings.ToUpper(strings.TrimSpace(discount)) {
	case "FREE":
		return 1.0, 0.0, true, false
	case "_2X_FREE":
		return 2.0, 0.0, true, true
	case "PERCENT_50":
		return 1.0, 0.5, false, false
	case "PERCENT_70":
		return 1.0, 0.7, false, false
	case "_2X":
		return 2.0, 1.0, false, false
	case "_2X_PERCENT_50":
		return 2.0, 0.5, false, false
	case "NORMAL", "":
		return 1.0, 1.0, false, false
	default:
		return 1.0, 1.0, false, false
	}
}

func (c *Client) httpClient(cfg *config.MTeamConfig) *http.Client {
	if c.customHTTP != nil {
		return c.customHTTP
	}
	timeoutSec := cfg.TimeoutSeconds
	if timeoutSec <= 0 {
		timeoutSec = defaultTimeoutSeconds
	}
	proxyStr := strings.TrimSpace(cfg.Proxy)

	c.mu.RLock()
	if c.cachedHTTP != nil && c.cachedProxy == proxyStr && c.cachedTO == timeoutSec {
		hc := c.cachedHTTP
		c.mu.RUnlock()
		return hc
	}
	c.mu.RUnlock()

	c.mu.Lock()
	defer c.mu.Unlock()

	if c.cachedHTTP != nil && c.cachedProxy == proxyStr && c.cachedTO == timeoutSec {
		return c.cachedHTTP
	}

	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.MaxIdleConns = 32
	transport.MaxIdleConnsPerHost = 8
	transport.IdleConnTimeout = 90 * time.Second
	if proxyStr != "" {
		if parsedProxy, err := url.Parse(proxyStr); err == nil {
			transport.Proxy = func(req *http.Request) (*url.URL, error) {
				if req != nil && req.URL != nil {
					host := strings.ToLower(req.URL.Hostname())
					if host == "127.0.0.1" || host == "localhost" || host == "::1" {
						return nil, nil
					}
				}
				return parsedProxy, nil
			}
		}
	}

	oldHTTP := c.cachedHTTP
	c.cachedHTTP = &http.Client{
		Timeout:   time.Duration(timeoutSec) * time.Second,
		Transport: transport,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= 10 {
				return errors.New("stopped after 10 redirects")
			}
			if req != nil && req.URL != nil && !shouldAttachAPIKeyURL(req.URL, c.getConfig().MTeam.Domain) {
				req.Header.Del("x-api-key")
			}
			return nil
		},
	}
	c.cachedProxy = proxyStr
	c.cachedTO = timeoutSec
	if oldHTTP != nil {
		oldHTTP.CloseIdleConnections()
	}
	return c.cachedHTTP
}

// doRequest executes an HTTP request with M-Team headers and up to maxRetries attempts
// using linear backoff on network errors, HTTP 429, or HTTP >= 500.
func (c *Client) doRequest(ctx context.Context, method, targetURL string, body []byte, contentType, accept string) (int, []byte, error) {
	cfg := &c.getConfig().MTeam
	hc := c.httpClient(cfg)

	maxAttempts := cfg.MaxRetries
	if maxAttempts <= 0 {
		maxAttempts = defaultMaxRetries
	}
	ua := strings.TrimSpace(cfg.UserAgent)
	if ua == "" {
		ua = defaultUserAgent
	}
	apiKey := strings.TrimSpace(cfg.APIKey)
	attachAPIKey := apiKey != "" && shouldAttachAPIKey(targetURL, cfg.Domain)

	var lastErr error
	var lastStatus int
	var lastBody []byte

	for attempt := 1; attempt <= maxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return 0, nil, err
		}

		var bodyReader io.Reader
		if len(body) > 0 {
			bodyReader = bytes.NewReader(body)
		}
		req, err := http.NewRequestWithContext(ctx, method, targetURL, bodyReader)
		if err != nil {
			return 0, nil, fmt.Errorf("create request: %w", err)
		}
		req.Header.Set("User-Agent", ua)
		if attachAPIKey {
			req.Header.Set("x-api-key", apiKey)
		}
		if contentType != "" {
			req.Header.Set("Content-Type", contentType)
		}
		if accept != "" {
			req.Header.Set("Accept", accept)
		}

		resp, err := hc.Do(req)
		if err != nil {
			lastErr = err
			lastStatus = 0
			lastBody = nil
			if ctx.Err() != nil {
				return 0, nil, ctx.Err()
			}
			if attempt == maxAttempts {
				return 0, nil, fmt.Errorf("request %s %s failed after %d attempts: %w", method, targetURL, maxAttempts, err)
			}
			if sleepErr := sleepContext(ctx, c.retryBaseDelay*time.Duration(attempt)); sleepErr != nil {
				return 0, nil, sleepErr
			}
			continue
		}

		respBody, readErr := readLimitedBody(resp, maxResponseBodyBytes)
		_ = resp.Body.Close()
		if readErr != nil {
			lastErr = readErr
			lastStatus = resp.StatusCode
			if attempt == maxAttempts {
				return resp.StatusCode, nil, fmt.Errorf("read response %s %s: %w", method, targetURL, readErr)
			}
			if sleepErr := sleepContext(ctx, c.retryBaseDelay*time.Duration(attempt)); sleepErr != nil {
				return 0, nil, sleepErr
			}
			continue
		}

		lastStatus = resp.StatusCode
		lastBody = respBody
		lastErr = nil

		shouldRetry := resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= http.StatusInternalServerError
		if !shouldRetry || attempt == maxAttempts {
			return resp.StatusCode, respBody, nil
		}

		if sleepErr := sleepContext(ctx, c.retryBaseDelay*time.Duration(attempt)); sleepErr != nil {
			return 0, nil, sleepErr
		}
	}

	return lastStatus, lastBody, lastErr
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

func sleepContext(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// --- Flexible JSON helpers for M-Team API ---

type flexString string

func (f *flexString) UnmarshalJSON(b []byte) error {
	b = bytes.TrimSpace(b)
	if len(b) == 0 || bytes.Equal(b, []byte("null")) {
		*f = ""
		return nil
	}
	if b[0] == '"' {
		if len(b) >= 2 && b[len(b)-1] == '"' {
			inner := b[1 : len(b)-1]
			if bytes.IndexByte(inner, '\\') < 0 {
				*f = flexString(inner)
				return nil
			}
		}
		var s string
		if err := json.Unmarshal(b, &s); err != nil {
			return err
		}
		*f = flexString(s)
		return nil
	}
	*f = flexString(string(b))
	return nil
}

// parseASCIIInt64 parses a plain base-10 integer (up to 18 digits) without allocating.
// Larger or non-integer inputs return ok=false so callers fall back to strconv.
func parseASCIIInt64(b []byte) (int64, bool) {
	if len(b) == 0 {
		return 0, false
	}
	neg := false
	if b[0] == '-' {
		neg = true
		b = b[1:]
	}
	if len(b) == 0 || len(b) > 18 {
		return 0, false
	}
	var n int64
	for _, c := range b {
		if c < '0' || c > '9' {
			return 0, false
		}
		n = n*10 + int64(c-'0')
	}
	if neg {
		return -n, true
	}
	return n, true
}

type flexInt64 int64

func (f *flexInt64) UnmarshalJSON(b []byte) error {
	b = bytes.TrimSpace(b)
	if len(b) == 0 || bytes.Equal(b, []byte("null")) {
		*f = 0
		return nil
	}
	if b[0] == '"' {
		if len(b) < 2 || b[len(b)-1] != '"' {
			return fmt.Errorf("invalid flexInt64 %q", string(b))
		}
		inner := b[1 : len(b)-1]
		if bytes.IndexByte(inner, '\\') < 0 {
			inner = bytes.TrimSpace(inner)
			if len(inner) == 0 {
				*f = 0
				return nil
			}
			if v, ok := parseASCIIInt64(inner); ok {
				*f = flexInt64(v)
				return nil
			}
			s := string(inner)
			if v, err := strconv.ParseInt(s, 10, 64); err == nil {
				*f = flexInt64(v)
				return nil
			}
			if fv, err := strconv.ParseFloat(s, 64); err == nil && !math.IsNaN(fv) && !math.IsInf(fv, 0) {
				*f = flexInt64(int64(fv))
				return nil
			}
			return fmt.Errorf("invalid flexInt64 %q", s)
		}
		var s string
		if err := json.Unmarshal(b, &s); err != nil {
			return err
		}
		s = strings.TrimSpace(s)
		if s == "" {
			*f = 0
			return nil
		}
		if v, err := strconv.ParseInt(s, 10, 64); err == nil {
			*f = flexInt64(v)
			return nil
		}
		if fv, err := strconv.ParseFloat(s, 64); err == nil && !math.IsNaN(fv) && !math.IsInf(fv, 0) {
			*f = flexInt64(int64(fv))
			return nil
		}
		return fmt.Errorf("invalid flexInt64 %q", s)
	}
	if v, ok := parseASCIIInt64(b); ok {
		*f = flexInt64(v)
		return nil
	}
	if b[0] == '-' || (b[0] >= '0' && b[0] <= '9') {
		s := string(b)
		if v, err := strconv.ParseInt(s, 10, 64); err == nil {
			*f = flexInt64(v)
			return nil
		}
		if fv, err := strconv.ParseFloat(s, 64); err == nil && !math.IsNaN(fv) && !math.IsInf(fv, 0) {
			*f = flexInt64(int64(fv))
			return nil
		}
	}
	return fmt.Errorf("invalid flexInt64 %q", string(b))
}

type flexBool bool

func (f *flexBool) UnmarshalJSON(b []byte) error {
	b = bytes.TrimSpace(b)
	if len(b) == 0 || bytes.Equal(b, []byte("null")) {
		*f = false
		return nil
	}
	switch b[0] {
	case 't':
		if bytes.Equal(b, []byte("true")) {
			*f = true
			return nil
		}
	case 'f':
		if bytes.Equal(b, []byte("false")) {
			*f = false
			return nil
		}
	case '"':
		if len(b) >= 2 && b[len(b)-1] == '"' {
			inner := b[1 : len(b)-1]
			if bytes.IndexByte(inner, '\\') < 0 {
				inner = bytes.TrimSpace(inner)
				*f = flexBool(bytes.EqualFold(inner, []byte("true")) ||
					bytes.Equal(inner, []byte("1")) ||
					bytes.EqualFold(inner, []byte("yes")) ||
					bytes.EqualFold(inner, []byte("y")))
				return nil
			}
			var s string
			if err := json.Unmarshal(b, &s); err == nil {
				ls := strings.ToLower(strings.TrimSpace(s))
				*f = flexBool(ls == "true" || ls == "1" || ls == "yes" || ls == "y")
				return nil
			}
		}
	default:
		if v, ok := parseASCIIInt64(b); ok {
			*f = flexBool(v != 0)
			return nil
		}
		if v, err := strconv.ParseInt(string(b), 10, 64); err == nil {
			*f = flexBool(v != 0)
			return nil
		}
	}
	*f = false
	return nil
}

type apiEnvelope struct {
	Code    flexString      `json:"code"`
	Message string          `json:"message"`
	Data    json.RawMessage `json:"data"`
}

type rawMallSingleFree struct {
	EndDate string `json:"endDate"`
}

type rawTorrentStatus struct {
	Seeders         flexInt64          `json:"seeders"`
	Leechers        flexInt64          `json:"leechers"`
	Discount        string             `json:"discount"`
	DiscountEndTime string             `json:"discountEndTime"`
	ToppingEndTime  string             `json:"toppingEndTime"`
	MallSingleFree  *rawMallSingleFree `json:"mallSingleFree"`
	HR              flexBool           `json:"hr"`
}

type rawEpisodeInfo struct {
	IMDb string `json:"imdb"`
}

type rawTorrent struct {
	ID          flexString        `json:"id"`
	Name        string            `json:"name"`
	SmallDescr  string            `json:"smallDescr"`
	Category    flexString        `json:"category"`
	Size        flexInt64         `json:"size"`
	CreatedDate flexString        `json:"createdDate"`
	IMDb        string            `json:"imdb"`
	EpisodeInfo *rawEpisodeInfo   `json:"episode_info"`
	Status      *rawTorrentStatus `json:"status"`
	HR          flexBool          `json:"hr"`
}

type rawSearchPage struct {
	PageNumber flexInt64    `json:"pageNumber"`
	PageSize   flexInt64    `json:"pageSize"`
	Total      flexInt64    `json:"total"`
	TotalPages flexInt64    `json:"totalPages"`
	Data       []rawTorrent `json:"data"`
}

func (c *Client) parseRawTorrent(rt rawTorrent) model.MTeamTorrent {
	snap := c.getConfig()
	return parseRawTorrent(rt, siteBaseURL(snap.MTeam.Domain), loadCachedLocation(snap.Server.TZ))
}

func parseRawTorrent(rt rawTorrent, siteBase string, loc *time.Location) model.MTeamTorrent {
	id := strings.TrimSpace(string(rt.ID))

	var (
		seeders         int
		leechers        int
		discount        string
		discountEndTime string
		hr              = bool(rt.HR)
	)
	if rt.Status != nil {
		seeders = int(rt.Status.Seeders)
		leechers = int(rt.Status.Leechers)
		discount = strings.TrimSpace(rt.Status.Discount)
		discountEndTime = strings.TrimSpace(rt.Status.DiscountEndTime)
		if bool(rt.Status.HR) {
			hr = true
		}
	}

	upFactor, downFactor, free, doubleFree := ParseDiscount(discount)
	if rt.Status != nil && discountEndTime == "" && (free || doubleFree) {
		discountEndTime = strings.TrimSpace(rt.Status.ToppingEndTime)
	}

	// Handle mallSingleFree (personal/site single-torrent temporary free)
	if rt.Status != nil && rt.Status.MallSingleFree != nil {
		endDate := strings.TrimSpace(rt.Status.MallSingleFree.EndDate)
		if endDate != "" {
			wasFree := free
			endTime, err := parseMTeamDateTime(endDate, loc)
			if err == nil && !time.Now().After(endTime) {
				free = true
				downFactor = 0.0
				if discount == "" || strings.EqualFold(discount, "NORMAL") {
					discount = "FREE"
				}
				if discountEndTime == "" || !wasFree {
					discountEndTime = endDate
				}
			}
		}
	}

	imdb := ""
	if rt.EpisodeInfo != nil && strings.TrimSpace(rt.EpisodeInfo.IMDb) != "" {
		imdb = extractIMDbID(rt.EpisodeInfo.IMDb)
	}
	if imdb == "" && strings.TrimSpace(rt.IMDb) != "" {
		imdb = extractIMDbID(rt.IMDb)
	}

	pageURL := ""
	if id != "" {
		pageURL = siteBase + "/detail/" + id
	}

	createdAt, _ := parseMTeamDateTime(string(rt.CreatedDate), loc)

	return model.MTeamTorrent{
		ID:                   id,
		Title:                strings.TrimSpace(rt.Name),
		SmallDescr:           strings.TrimSpace(rt.SmallDescr),
		Category:             strings.TrimSpace(string(rt.Category)),
		Size:                 int64(rt.Size),
		Seeders:              seeders,
		Leechers:             leechers,
		Discount:             discount,
		DiscountEndTime:      discountEndTime,
		UploadVolumeFactor:   upFactor,
		DownloadVolumeFactor: downFactor,
		Free:                 free,
		DoubleFree:           doubleFree,
		HR:                   hr,
		PageURL:              pageURL,
		IMDbID:               imdb,
		CreatedDate:          createdAt,
	}
}

func extractIMDbID(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	if match := imdbIDPattern.FindString(s); match != "" {
		return match
	}
	return s
}

func parseMTeamDateTime(raw string, loc *time.Location) (time.Time, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return time.Time{}, errors.New("empty datetime")
	}
	if loc == nil {
		loc = time.Local
	}
	// Unix timestamp (ms or s)
	if n, err := strconv.ParseInt(s, 10, 64); err == nil {
		if n > 1e12 {
			return time.UnixMilli(n).In(loc), nil
		}
		if n > 1e9 {
			return time.Unix(n, 0).In(loc), nil
		}
	}
	for _, layout := range mteamRFC3339Layouts {
		if t, err := time.Parse(layout, s); err == nil {
			return t, nil
		}
	}
	for _, layout := range mteamLocalDateLayouts {
		if t, err := time.ParseInLocation(layout, s, loc); err == nil {
			return t, nil
		}
	}
	return time.Time{}, fmt.Errorf("unrecognized datetime format %q", s)
}

// TestConnection verifies M-Team API credentials via POST /api/member/profile.
func (c *Client) TestConnection(ctx context.Context) (bool, string, error) {
	apiURL := c.resolveAPIBase("") + "/api/member/profile"
	status, body, err := c.doRequest(ctx, http.MethodPost, apiURL, nil, "application/x-www-form-urlencoded; charset=UTF-8", "application/json")
	if err != nil {
		return false, "连接失败：" + err.Error(), err
	}
	if status != http.StatusOK {
		return false, fmt.Sprintf("连接失败：%d", status), nil
	}
	var env apiEnvelope
	if err := json.Unmarshal(body, &env); err != nil {
		return false, "连接失败：响应解析错误", err
	}
	if code := strings.TrimSpace(string(env.Code)); code != "" && code != "0" {
		msg := strings.TrimSpace(env.Message)
		if msg == "" {
			msg = "code=" + code
		}
		return false, "连接失败：" + msg, nil
	}
	dataTrim := bytes.TrimSpace(env.Data)
	if len(dataTrim) == 0 || bytes.Equal(dataTrim, []byte("null")) || bytes.Equal(dataTrim, []byte("{}")) {
		return false, "连接失败：未获取到用户信息", nil
	}

	var profile struct {
		Username string `json:"username"`
	}
	if err := json.Unmarshal(dataTrim, &profile); err == nil && strings.TrimSpace(profile.Username) != "" {
		return true, fmt.Sprintf("连接成功 (%s)", strings.TrimSpace(profile.Username)), nil
	}
	return true, "连接成功", nil
}

// Search queries M-Team torrents via POST /api/torrent/search.
func (c *Client) Search(ctx context.Context, opts SearchOptions) ([]model.MTeamTorrent, int, error) {
	mode := strings.TrimSpace(opts.Mode)
	if mode == "" {
		mode = "normal"
	}
	pageNum := opts.PageNumber
	if pageNum <= 0 {
		pageNum = 1
	}
	pageSize := opts.PageSize
	if pageSize <= 0 {
		pageSize = 100
	}
	visible := opts.Visible
	if visible <= 0 {
		visible = 1
	}
	cats := opts.Categories
	if cats == nil {
		cats = []string{}
	}

	payload := struct {
		Categories []string `json:"categories"`
		Keyword    string   `json:"keyword"`
		Mode       string   `json:"mode"`
		PageNumber int      `json:"pageNumber"`
		PageSize   int      `json:"pageSize"`
		Visible    int      `json:"visible"`
		Discount   string   `json:"discount,omitempty"`
	}{
		Categories: cats,
		Keyword:    opts.Keyword,
		Mode:       mode,
		PageNumber: pageNum,
		PageSize:   pageSize,
		Visible:    visible,
		Discount:   opts.Discount,
	}

	reqBody, err := json.Marshal(payload)
	if err != nil {
		return nil, 0, fmt.Errorf("marshal search payload: %w", err)
	}

	apiURL := c.resolveAPIBase("") + "/api/torrent/search"
	status, body, err := c.doRequest(ctx, http.MethodPost, apiURL, reqBody, "application/json", "application/json")
	if err != nil {
		return nil, 0, err
	}
	if status != http.StatusOK {
		return nil, 0, fmt.Errorf("mteam search failed with HTTP %d", status)
	}

	var env apiEnvelope
	if err := json.Unmarshal(body, &env); err != nil {
		return nil, 0, fmt.Errorf("decode search response: %w", err)
	}
	if code := strings.TrimSpace(string(env.Code)); code != "" && code != "0" {
		return nil, 0, fmt.Errorf("mteam search api error (code=%s): %s", code, env.Message)
	}

	dataTrim := bytes.TrimSpace(env.Data)
	if len(dataTrim) == 0 || bytes.Equal(dataTrim, []byte("null")) {
		return []model.MTeamTorrent{}, 0, nil
	}

	var page rawSearchPage
	if err := json.Unmarshal(dataTrim, &page); err != nil {
		return nil, 0, fmt.Errorf("decode search data: %w", err)
	}

	snap := c.getConfig()
	siteBase := siteBaseURL(snap.MTeam.Domain)
	loc := loadCachedLocation(snap.Server.TZ)

	torrents := make([]model.MTeamTorrent, 0, len(page.Data))
	for _, rt := range page.Data {
		torrents = append(torrents, parseRawTorrent(rt, siteBase, loc))
	}

	total := int(page.Total)
	if total == 0 && len(torrents) > 0 {
		total = len(torrents)
	}
	return torrents, total, nil
}

// GetDetail fetches detailed metadata for a torrent via POST /api/torrent/detail?id={id}.
func (c *Client) GetDetail(ctx context.Context, torrentIDOrURL string) (*model.MTeamTorrent, error) {
	id := ExtractTorrentID(torrentIDOrURL)
	if id == "" {
		return nil, fmt.Errorf("invalid torrent id or url: %q", torrentIDOrURL)
	}

	apiURL := fmt.Sprintf("%s/api/torrent/detail?id=%s", c.resolveAPIBase(torrentIDOrURL), url.QueryEscape(id))
	status, body, err := c.doRequest(ctx, http.MethodPost, apiURL, nil, "application/x-www-form-urlencoded; charset=UTF-8", "application/json")
	if err != nil {
		return nil, err
	}
	if status != http.StatusOK {
		return nil, fmt.Errorf("mteam detail(%s) failed with HTTP %d", id, status)
	}

	var env apiEnvelope
	if err := json.Unmarshal(body, &env); err != nil {
		return nil, fmt.Errorf("decode detail response: %w", err)
	}
	if code := strings.TrimSpace(string(env.Code)); code != "" && code != "0" {
		return nil, fmt.Errorf("mteam detail(%s) api error (code=%s): %s", id, code, env.Message)
	}

	dataTrim := bytes.TrimSpace(env.Data)
	if len(dataTrim) == 0 || bytes.Equal(dataTrim, []byte("null")) {
		return nil, fmt.Errorf("mteam detail(%s): empty data", id)
	}

	var rt rawTorrent
	if err := json.Unmarshal(dataTrim, &rt); err != nil {
		return nil, fmt.Errorf("decode detail data: %w", err)
	}

	snap := c.getConfig()
	t := parseRawTorrent(rt, siteBaseURL(snap.MTeam.Domain), loadCachedLocation(snap.Server.TZ))
	if t.ID == "" {
		t.ID = id
	}
	if t.PageURL == "" && isHTTPURL(torrentIDOrURL) {
		t.PageURL = torrentIDOrURL
	}
	return &t, nil
}

// GenDownloadURL returns a direct torrent download URL.
// If torrentIDOrURL already contains "api/rss/dl", it is returned as-is without an API call.
// Otherwise it calls POST /api/torrent/genDlToken?id={id}.
func (c *Client) GenDownloadURL(ctx context.Context, torrentIDOrURL string) (string, error) {
	raw := strings.TrimSpace(torrentIDOrURL)
	if raw == "" {
		return "", errors.New("empty torrent id or url")
	}
	if strings.Contains(raw, "api/rss/dl") {
		return raw, nil
	}

	id := ExtractTorrentID(raw)
	if id == "" {
		return "", fmt.Errorf("cannot extract torrent id from %q", raw)
	}

	apiURL := fmt.Sprintf("%s/api/torrent/genDlToken?id=%s", c.resolveAPIBase(raw), url.QueryEscape(id))
	status, body, err := c.doRequest(ctx, http.MethodPost, apiURL, nil, "application/x-www-form-urlencoded; charset=UTF-8", "application/json")
	if err != nil {
		return "", err
	}
	if status != http.StatusOK {
		return "", fmt.Errorf("mteam genDlToken(%s) failed with HTTP %d", id, status)
	}

	var env apiEnvelope
	if err := json.Unmarshal(body, &env); err != nil {
		return "", fmt.Errorf("decode genDlToken response: %w", err)
	}
	if code := strings.TrimSpace(string(env.Code)); code != "" && code != "0" {
		return "", fmt.Errorf("mteam genDlToken(%s) api error (code=%s): %s", id, code, env.Message)
	}

	var dlURL flexString
	if err := json.Unmarshal(env.Data, &dlURL); err != nil {
		return "", fmt.Errorf("decode genDlToken url: %w", err)
	}
	result := strings.TrimSpace(string(dlURL))
	if result == "" {
		return "", fmt.Errorf("mteam genDlToken(%s): empty download url", id)
	}
	return result, nil
}

// DownloadTorrentBytes downloads the raw .torrent file bytes from downloadURL.
func (c *Client) DownloadTorrentBytes(ctx context.Context, downloadURL string) ([]byte, error) {
	target := strings.TrimSpace(downloadURL)
	if target == "" {
		return nil, errors.New("empty download url")
	}
	status, body, err := c.doRequest(ctx, http.MethodGet, target, nil, "", "application/x-bittorrent, */*")
	if err != nil {
		return nil, err
	}
	if status != http.StatusOK {
		return nil, fmt.Errorf("download torrent failed with HTTP %d", status)
	}
	if len(body) == 0 {
		return nil, errors.New("downloaded torrent file is empty")
	}
	validDict := len(body) >= 2 && body[0] == 'd' && body[len(body)-1] == 'e' &&
		((len(body) == 2 && body[1] == 'e') || (body[1] >= '0' && body[1] <= '9'))
	if !validDict {
		preview := strings.TrimSpace(string(body))
		if len(preview) > 120 {
			preview = preview[:120] + "..."
		}
		return nil, fmt.Errorf("downloaded torrent payload is not a valid bencoded dictionary: %q", preview)
	}
	return body, nil
}

// FetchLargePacks searches M-Team and filters for FREE / 2X_FREE torrents >= minGB.
// Categories may contain M-Team search modes (e.g. "normal", "adult", "movie", "tvshow")
// and/or numeric category IDs (e.g. "401", "419").
func (c *Client) FetchLargePacks(ctx context.Context, minGB float64, categories []string) ([]model.MTeamTorrent, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	cfg := &c.getConfig().MTeam
	if minGB < 0 && cfg.LargePackMinGB > 0 {
		minGB = cfg.LargePackMinGB
	}
	if minGB < 0 {
		minGB = 0
	}
	if len(categories) == 0 {
		categories = cfg.LargePackCategories
	}

	var modes []string
	var catIDs []string
	seenModes := make(map[string]struct{})
	for _, entry := range categories {
		trimmed := strings.TrimSpace(entry)
		if trimmed == "" {
			continue
		}
		lower := strings.ToLower(trimmed)
		if knownModes[lower] {
			if _, dup := seenModes[lower]; !dup {
				seenModes[lower] = struct{}{}
				modes = append(modes, lower)
			}
		} else {
			catIDs = append(catIDs, trimmed)
		}
	}
	if len(modes) == 0 {
		modes = []string{"normal"}
	}

	modeResults := make([][]model.MTeamTorrent, len(modes))
	if len(modes) == 1 {
		torrents, _, err := c.Search(ctx, SearchOptions{
			Categories: catIDs,
			Mode:       modes[0],
			PageNumber: 1,
			PageSize:   100,
			Visible:    1,
		})
		if err != nil {
			return nil, fmt.Errorf("fetch large packs (mode=%s): %w", modes[0], err)
		}
		modeResults[0] = torrents
	} else {
		workers := maxLargePackWorkers
		if len(modes) < workers {
			workers = len(modes)
		}
		searchCtx, cancel := context.WithCancel(ctx)
		defer cancel()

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
					if idx >= len(modes) {
						return
					}
					if err := searchCtx.Err(); err != nil {
						errOnce.Do(func() { firstErr = err })
						return
					}
					mode := modes[idx]
					torrents, _, err := c.Search(searchCtx, SearchOptions{
						Categories: catIDs,
						Mode:       mode,
						PageNumber: 1,
						PageSize:   100,
						Visible:    1,
					})
					if err != nil {
						errOnce.Do(func() {
							firstErr = fmt.Errorf("fetch large packs (mode=%s): %w", mode, err)
							cancel()
						})
						return
					}
					modeResults[idx] = torrents
				}
			}()
		}
		wg.Wait()

		if firstErr != nil {
			return nil, firstErr
		}
	}

	minBytes := int64(minGB * float64(bytesPerGB))
	seen := make(map[string]struct{})
	var matched []model.MTeamTorrent

	for _, torrents := range modeResults {
		for _, t := range torrents {
			if t.ID != "" {
				if _, dup := seen[t.ID]; dup {
					continue
				}
				seen[t.ID] = struct{}{}
			}
			if !(t.Free || t.DoubleFree) {
				continue
			}
			if t.Size < minBytes {
				continue
			}
			matched = append(matched, t)
		}
	}

	return matched, nil
}

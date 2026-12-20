package media

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"velabox/internal/config"
	"velabox/internal/netutil"
	"velabox/internal/transcode"
)

const (
	defaultTMDBImageBase     = "https://image.tmdb.org/t/p"
	defaultBrowserArtworkUA  = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
	defaultBangumiArtworkUA  = "VelaBox (https://github.com/velacloud-app/VelaBox)"
	doubanArtworkReferer     = "https://movie.douban.com/"
	maxArtworkBytes          = 16 * 1024 * 1024 // 16 MiB safety cap
	defaultAutoPruneCooldown = 60 * time.Second
	artworkTouchMinAge       = time.Hour
	defaultVideoThumbMaxDim  = 960
	defaultThumbFailTTL      = 5 * time.Minute
	maxThumbFailEntries      = 2048
)

var (
	allowedArtworkSizes = map[string]bool{
		"w342":     true,
		"w500":     true,
		"w780":     true,
		"w1280":    true,
		"original": true,
	}

	supportedArtworkExts = []string{".jpg", ".jpeg", ".png", ".webp"}

	reSafeTMDBPath = regexp.MustCompile(`^/[A-Za-z0-9][A-Za-z0-9._-]{0,120}\.(jpg|jpeg|png|webp)$`)
	reSeasonDir    = regexp.MustCompile(`(?i)^(?:season\s*0*(\d+)|s0*(\d+)|specials)$`)
	reSeasonPoster = regexp.MustCompile(`(?i)^season(?:\d+|-specials)-poster\.(jpg|jpeg|png|webp)$`)
)

// FindLocalArtwork scans local sidecar image files (poster, backdrop, logo, still)
// matching Kodi/Emby/Jellyfin naming conventions in dirPath / videoPath's directory.
func FindLocalArtwork(dirPath, videoPath string, itemType string) (poster, backdrop, logo, still string) {
	dir := strings.TrimSpace(dirPath)
	if dir == "" && videoPath != "" {
		dir = filepath.Dir(videoPath)
	}
	if dir == "" {
		return "", "", "", ""
	}

	var stem string
	if videoPath != "" {
		base := filepath.Base(videoPath)
		stem = strings.ToLower(strings.TrimSuffix(base, filepath.Ext(base)))
	}

	entries, err := os.ReadDir(dir)
	if err != nil {
		return "", "", "", ""
	}

	// Build case-insensitive filename -> full path map for supported image extensions.
	files := make(map[string]string, len(entries))
	var entryNames []string
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		name := e.Name()
		ext := strings.ToLower(filepath.Ext(name))
		if !isSupportedArtworkExt(ext) {
			continue
		}
		low := strings.ToLower(name)
		if _, exists := files[low]; !exists {
			files[low] = filepath.Join(dir, name)
			entryNames = append(entryNames, low)
		}
	}
	sort.Strings(entryNames)

	findByStems := func(stems ...string) string {
		for _, s := range stems {
			if s == "" {
				continue
			}
			for _, ext := range supportedArtworkExts {
				if p, ok := files[s+ext]; ok {
					return p
				}
			}
		}
		return ""
	}

	itemType = strings.ToLower(strings.TrimSpace(itemType))
	switch itemType {
	case "episode":
		still = findByStems(stem+"-thumb", stem, "thumb", "still")
		poster = findByStems(stem+"-poster", "poster", "folder")
		backdrop = findByStems(stem+"-fanart", stem+"-backdrop", "fanart", "backdrop")
		logo = findByStems("clearlogo", "logo")

	case "season":
		poster = findByStems("poster", "folder", "cover")
		if poster == "" {
			for _, name := range entryNames {
				if reSeasonPoster.MatchString(name) {
					poster = files[name]
					break
				}
			}
		}
		if poster == "" {
			// Check parent series folder for seasonXX-poster.jpg matching this season folder.
			poster = findSeasonPosterInParent(dir)
		}
		backdrop = findByStems("fanart", "backdrop", "background")
		logo = findByStems("clearlogo", "logo")
		still = findByStems("landscape", "thumb")

	default: // movie, series, video
		if stem != "" {
			poster = findByStems(stem+"-poster", "poster", "folder", "cover", "movie")
			backdrop = findByStems(stem+"-fanart", stem+"-backdrop", "fanart", "backdrop", "background")
			logo = findByStems(stem+"-clearlogo", stem+"-logo", "clearlogo", "logo")
			still = findByStems(stem+"-thumb", stem+"-landscape", "landscape", "thumb")
		} else {
			poster = findByStems("poster", "folder", "cover", "movie")
			backdrop = findByStems("fanart", "backdrop", "background")
			logo = findByStems("clearlogo", "logo")
			still = findByStems("landscape", "thumb")
		}
		if poster == "" {
			for _, name := range entryNames {
				if reSeasonPoster.MatchString(name) {
					poster = files[name]
					break
				}
			}
		}
	}

	return poster, backdrop, logo, still
}

func findSeasonPosterInParent(seasonDir string) string {
	base := filepath.Base(seasonDir)
	m := reSeasonDir.FindStringSubmatch(base)
	if m == nil {
		return ""
	}
	parent := filepath.Dir(seasonDir)
	if parent == "" || parent == seasonDir {
		return ""
	}
	entries, err := os.ReadDir(parent)
	if err != nil {
		return ""
	}
	parentFiles := make(map[string]string, len(entries))
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		name := e.Name()
		if isSupportedArtworkExt(strings.ToLower(filepath.Ext(name))) {
			parentFiles[strings.ToLower(name)] = filepath.Join(parent, name)
		}
	}

	var candidates []string
	if strings.EqualFold(base, "specials") {
		candidates = []string{"season-specials-poster", "season00-poster"}
	} else {
		numStr := m[1]
		if numStr == "" {
			numStr = m[2]
		}
		if n, err := strconv.Atoi(numStr); err == nil {
			candidates = []string{
				fmt.Sprintf("season%02d-poster", n),
				fmt.Sprintf("season%d-poster", n),
			}
		}
	}
	for _, stem := range candidates {
		for _, ext := range supportedArtworkExts {
			if p, ok := parentFiles[stem+ext]; ok {
				return p
			}
		}
	}
	return ""
}

func isSupportedArtworkExt(ext string) bool {
	switch strings.ToLower(ext) {
	case ".jpg", ".jpeg", ".png", ".webp":
		return true
	default:
		return false
	}
}

// ---------- Singleflight Helper (zero external dependencies) ----------

type artworkResult struct {
	data        []byte
	contentType string
	etag        string
}

type artworkSFCall struct {
	done    chan struct{}
	val     artworkResult
	err     error
	waiters int
	cancel  context.CancelFunc
}

type artworkSFGroup struct {
	mu    sync.Mutex
	calls map[string]*artworkSFCall
}

func (g *artworkSFGroup) Do(ctx context.Context, key string, fn func(context.Context) (artworkResult, error)) (artworkResult, error) {
	if err := ctx.Err(); err != nil {
		return artworkResult{}, err
	}
	g.mu.Lock()
	if g.calls == nil {
		g.calls = make(map[string]*artworkSFCall)
	}
	if c, ok := g.calls[key]; ok {
		c.waiters++
		g.mu.Unlock()
		return g.wait(ctx, key, c)
	}
	workCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	c := &artworkSFCall{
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

func (g *artworkSFGroup) wait(ctx context.Context, key string, c *artworkSFCall) (artworkResult, error) {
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
		return artworkResult{}, ctx.Err()
	}
}

func (g *artworkSFGroup) waiterCount(key string) int {
	g.mu.Lock()
	defer g.mu.Unlock()
	if c, ok := g.calls[key]; ok {
		return c.waiters
	}
	return 0
}

// ---------- ArtworkManager ----------

// ArtworkManager resolves local media artwork first and falls back to a bounded,
// singleflight-protected LRU disk cache of TMDB, remote URL, and resized thumbnail
// images under <DataDir>/media_cache/artwork/.
type ArtworkManager struct {
	cfgMgr            *config.Manager
	customClient      *http.Client
	mu                sync.RWMutex
	cacheDir          string
	imageBaseURL      string
	imageBaseOverride bool
	allowedRemoteHost string
	maxBytes          int64 // optional explicit override; <=0 uses config Media.ArtworkCacheMaxMB
	thumbMinBytes     int64 // optional override; <=0 uses localThumbMinBytes
	pathPolicy        func(path string) bool

	clientMu       sync.Mutex
	proxyClients   map[string]*http.Client
	proxyConfigSig string

	sf                artworkSFGroup
	pruneMu           sync.Mutex
	cacheBytes        atomic.Int64
	cacheBytesReady   atomic.Bool
	pruneRunning      atomic.Bool
	lastAutoPruneUnix atomic.Int64
	autoPruneCooldown time.Duration
	pruneWG           sync.WaitGroup

	thumbFailMu  sync.Mutex
	thumbFailAt  map[string]time.Time
	thumbFailTTL time.Duration

	localStatMu        sync.RWMutex
	localStatCache     map[string]localStatEntry
	localStatTTL       time.Duration
	localSmallMemBytes int64

	memLRU    *artworkMemLRU
	remoteSem chan struct{}
	resizeSem chan struct{}
}

const (
	defaultLocalStatCacheTTL   = 5 * time.Minute
	maxLocalStatCacheEntries   = 4096
	maxLocalSmallMemCacheBytes = 16 << 20 // 16 MiB RAM cap for small local posters (< thumb threshold)
)

type localStatEntry struct {
	ext         string
	size        int64
	mtime       int64
	etag        string
	verifiedAt  time.Time
	smallBytes  []byte
	smallCT     string
}

// NewArtworkManager constructs an ArtworkManager backed by cfgMgr and an optional custom http.Client.
func NewArtworkManager(cfgMgr *config.Manager, httpClient *http.Client) *ArtworkManager {
	resizeConc := runtime.NumCPU() / 2
	if resizeConc < 2 {
		resizeConc = 2
	}
	if resizeConc > 4 {
		resizeConc = 4
	}
	return &ArtworkManager{
		cfgMgr:            cfgMgr,
		customClient:      httpClient,
		proxyClients:      make(map[string]*http.Client),
		autoPruneCooldown: defaultAutoPruneCooldown,
		thumbFailTTL:      defaultThumbFailTTL,
		localStatTTL:      defaultLocalStatCacheTTL,
		memLRU:            newArtworkMemLRU(defaultArtworkMemLRUBytes),
		remoteSem:         make(chan struct{}, 8),
		resizeSem:         make(chan struct{}, resizeConc),
	}
}

// SetPathPolicy configures an optional custom path containment predicate for ReadLocal.
// When nil, ReadLocal enforces isSafeMediaPath against cfgMgr (if non-nil) plus CacheDir().
func (m *ArtworkManager) SetPathPolicy(fn func(path string) bool) {
	m.mu.Lock()
	m.pathPolicy = fn
	m.mu.Unlock()
	m.ClearLocalStatCache()
}

// ClearLocalStatCache clears cached local artwork file metadata and small in-memory poster copies.
func (m *ArtworkManager) ClearLocalStatCache() {
	if m == nil {
		return
	}
	m.localStatMu.Lock()
	m.localStatCache = nil
	m.localSmallMemBytes = 0
	m.localStatMu.Unlock()
	m.memLRU.Clear()
}

// InvalidateLocalStatCache evicts a single local artwork path from the stat/small-poster cache.
func (m *ArtworkManager) InvalidateLocalStatCache(path string) {
	if m == nil {
		return
	}
	clean := filepath.Clean(strings.TrimSpace(path))
	if clean == "" || clean == "." {
		return
	}
	m.localStatMu.Lock()
	if e, ok := m.localStatCache[clean]; ok {
		m.localSmallMemBytes -= int64(len(e.smallBytes))
		if m.localSmallMemBytes < 0 {
			m.localSmallMemBytes = 0
		}
		delete(m.localStatCache, clean)
	}
	m.localStatMu.Unlock()
}

func (m *ArtworkManager) lookupLocalStatCache(clean string) (localStatEntry, bool) {
	if m == nil || m.localStatTTL <= 0 {
		return localStatEntry{}, false
	}
	m.localStatMu.RLock()
	e, ok := m.localStatCache[clean]
	m.localStatMu.RUnlock()
	if !ok || time.Since(e.verifiedAt) >= m.localStatTTL {
		return localStatEntry{}, false
	}
	return e, true
}

func (m *ArtworkManager) storeLocalStatCache(clean, ext string, fi os.FileInfo, smallData []byte, smallCT string) {
	if m == nil || m.localStatTTL <= 0 || fi == nil {
		return
	}
	now := time.Now()
	entry := localStatEntry{
		ext:        ext,
		size:       fi.Size(),
		mtime:      fi.ModTime().UnixNano(),
		etag:       computeLocalFileETag(fi),
		verifiedAt: now,
	}
	m.localStatMu.Lock()
	defer m.localStatMu.Unlock()
	if m.localStatCache == nil {
		m.localStatCache = make(map[string]localStatEntry)
	}
	if prev, ok := m.localStatCache[clean]; ok {
		m.localSmallMemBytes -= int64(len(prev.smallBytes))
		if m.localSmallMemBytes < 0 {
			m.localSmallMemBytes = 0
		}
		// Preserve previously cached small bytes if metadata still matches and caller didn't supply new bytes.
		if len(smallData) == 0 && len(prev.smallBytes) > 0 && prev.size == entry.size && prev.mtime == entry.mtime {
			smallData = prev.smallBytes
			smallCT = prev.smallCT
		}
	}
	if len(m.localStatCache) >= maxLocalStatCacheEntries {
		for k, v := range m.localStatCache {
			if now.Sub(v.verifiedAt) >= m.localStatTTL {
				m.localSmallMemBytes -= int64(len(v.smallBytes))
				delete(m.localStatCache, k)
			}
		}
		if len(m.localStatCache) >= maxLocalStatCacheEntries {
			m.localStatCache = make(map[string]localStatEntry)
			m.localSmallMemBytes = 0
		}
	}
	if len(smallData) > 0 && int64(len(smallData)) < m.thumbMinSourceBytes() {
		if m.localSmallMemBytes+int64(len(smallData)) > maxLocalSmallMemCacheBytes {
			// Drop cached byte payloads while retaining lightweight stat entries.
			for k, v := range m.localStatCache {
				if len(v.smallBytes) > 0 {
					v.smallBytes = nil
					v.smallCT = ""
					m.localStatCache[k] = v
				}
			}
			m.localSmallMemBytes = 0
		}
		if m.localSmallMemBytes+int64(len(smallData)) <= maxLocalSmallMemCacheBytes {
			entry.smallBytes = smallData
			entry.smallCT = smallCT
			m.localSmallMemBytes += int64(len(smallData))
		}
	}
	m.localStatCache[clean] = entry
}

// Close waits for any in-flight asynchronous cache prune goroutine to finish cleanly.
func (m *ArtworkManager) Close() {
	if m == nil {
		return
	}
	m.pruneWG.Wait()
}

// SetCacheDir overrides the disk cache directory (useful for tests).
func (m *ArtworkManager) SetCacheDir(dir string) {
	m.mu.Lock()
	m.cacheDir = strings.TrimSpace(dir)
	m.mu.Unlock()
	m.cacheBytes.Store(0)
	m.cacheBytesReady.Store(false)
	m.lastAutoPruneUnix.Store(0)
	m.ClearLocalStatCache()
}

// SetImageBaseURL overrides the TMDB image CDN base URL (useful for tests).
// Passing an empty string clears the override so TMDB.ImageDomain from config is used dynamically.
func (m *ArtworkManager) SetImageBaseURL(baseURL string) {
	m.mu.Lock()
	baseURL = strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if baseURL == "" {
		m.imageBaseURL = ""
		m.imageBaseOverride = false
	} else {
		m.imageBaseURL = baseURL
		m.imageBaseOverride = true
	}
	m.mu.Unlock()
}

// SetAllowedRemoteHost registers an additional allowed remote artwork host (or host:port) for testing.
func (m *ArtworkManager) SetAllowedRemoteHost(host string) {
	h := strings.TrimSpace(host)
	if strings.Contains(h, "://") {
		if u, err := url.Parse(h); err == nil && u.Host != "" {
			h = u.Host
		}
	}
	h = strings.ToLower(strings.TrimSuffix(h, "."))
	m.mu.Lock()
	m.allowedRemoteHost = h
	m.mu.Unlock()
}

// SetMaxCacheBytes overrides the automatic LRU cache byte cap (<= 0 falls back to config).
func (m *ArtworkManager) SetMaxCacheBytes(maxBytes int64) {
	m.mu.Lock()
	m.maxBytes = maxBytes
	m.mu.Unlock()
}

// CacheDir returns the active artwork cache directory (<DataDir>/media_cache/artwork/).
func (m *ArtworkManager) CacheDir() string {
	m.mu.RLock()
	override := m.cacheDir
	m.mu.RUnlock()
	if override != "" {
		return override
	}
	dataDir := "/config"
	if m.cfgMgr != nil {
		if d := strings.TrimSpace(m.cfgMgr.ReadOnly().Server.DataDir); d != "" {
			dataDir = d
		}
	}
	return filepath.Join(dataDir, "media_cache", "artwork")
}

func (m *ArtworkManager) configuredMaxBytes() int64 {
	m.mu.RLock()
	override := m.maxBytes
	m.mu.RUnlock()
	if override > 0 {
		return override
	}
	if m.cfgMgr != nil {
		mb := m.cfgMgr.ReadOnly().Media.ArtworkCacheMaxMB
		if mb > 0 {
			return int64(mb) * 1024 * 1024
		}
	}
	return 1024 * 1024 * 1024 // 1 GiB default
}

func (m *ArtworkManager) getImageBaseURL() string {
	m.mu.RLock()
	override := m.imageBaseOverride
	u := m.imageBaseURL
	m.mu.RUnlock()
	if override && u != "" {
		return u
	}
	if m.cfgMgr != nil {
		if domain := strings.TrimSpace(m.cfgMgr.ReadOnly().TMDB.ImageDomain); domain != "" {
			return netutil.NormalizeTMDBImageBaseURL(domain)
		}
	}
	return defaultTMDBImageBase
}

// IsAllowedRemoteArtworkURL enforces an SSRF allowlist for remote artwork URLs.
// Only http/https URLs targeting known artwork CDNs, the configured TMDB.ImageDomain host,
// or an explicitly registered test host are permitted.
func (m *ArtworkManager) IsAllowedRemoteArtworkURL(raw string) bool {
	s := stripRemoteArtworkPrefix(raw)
	if s == "" || strings.ContainsAny(s, "\r\n\x00") {
		return false
	}
	u, err := url.Parse(s)
	if err != nil || u == nil {
		return false
	}
	scheme := strings.ToLower(strings.TrimSpace(u.Scheme))
	if scheme != "http" && scheme != "https" {
		return false
	}
	if u.User != nil {
		return false
	}
	host := strings.ToLower(strings.TrimSuffix(strings.TrimSpace(u.Hostname()), "."))
	if host == "" {
		return false
	}
	hostPort := strings.ToLower(strings.TrimSpace(u.Host))

	m.mu.RLock()
	allowedTestHost := m.allowedRemoteHost
	m.mu.RUnlock()
	if allowedTestHost != "" {
		if _, _, splitErr := net.SplitHostPort(allowedTestHost); splitErr == nil {
			if hostPort == allowedTestHost {
				return true
			}
		} else if host == strings.Trim(allowedTestHost, "[]") {
			return true
		}
	}

	if host == "image.tmdb.org" ||
		host == "assets.fanart.tv" ||
		host == "lain.bgm.tv" ||
		matchDomainSuffix(host, ".bgm.tv") ||
		matchDomainSuffix(host, ".doubanio.com") {
		return true
	}

	if m.cfgMgr != nil {
		if cfgDomain := strings.TrimSpace(m.cfgMgr.ReadOnly().TMDB.ImageDomain); cfgDomain != "" {
			norm := netutil.NormalizeTMDBImageBaseURL(cfgDomain)
			if cfgURL, pErr := url.Parse(norm); pErr == nil && cfgURL != nil {
				cfgHost := strings.ToLower(strings.TrimSuffix(strings.TrimSpace(cfgURL.Hostname()), "."))
				if cfgHost != "" && host == cfgHost {
					return true
				}
			}
		}
	}

	return false
}

func matchDomainSuffix(host, suffix string) bool {
	if len(host) <= len(suffix) || !strings.HasSuffix(host, suffix) {
		return false
	}
	prefix := host[:len(host)-len(suffix)]
	return prefix != "" && !strings.HasPrefix(prefix, ".") && !strings.HasSuffix(prefix, ".")
}

func stripRemoteArtworkPrefix(raw string) string {
	s := strings.TrimSpace(raw)
	if len(s) >= 4 && strings.EqualFold(s[:4], "url:") {
		s = strings.TrimSpace(s[4:])
	}
	return s
}

func isRemoteArtworkRef(raw string) bool {
	lower := strings.ToLower(strings.TrimSpace(raw))
	return strings.HasPrefix(lower, "url:") ||
		strings.HasPrefix(lower, "http://") ||
		strings.HasPrefix(lower, "https://")
}

// ValidateArtworkSize verifies size is in the allowed TMDB image size set.
func ValidateArtworkSize(size string) (string, error) {
	s := strings.ToLower(strings.TrimSpace(size))
	if s == "" {
		return "w500", nil
	}
	if !allowedArtworkSizes[s] {
		return "", fmt.Errorf("invalid artwork size %q", size)
	}
	return s, nil
}

// ValidateTMDBImagePath validates a TMDB image path (e.g. "/abc123.jpg") against traversal or injection.
func ValidateTMDBImagePath(tmdbPath string) (string, error) {
	p := strings.TrimSpace(tmdbPath)
	p = strings.TrimPrefix(p, "tmdb:")
	if p == "" {
		return "", errors.New("empty tmdb artwork path")
	}
	if strings.Contains(p, "..") || strings.ContainsAny(p, "\\?&#%\x00") {
		return "", fmt.Errorf("unsafe tmdb artwork path %q", tmdbPath)
	}
	if !reSafeTMDBPath.MatchString(p) {
		return "", fmt.Errorf("invalid tmdb artwork path %q", tmdbPath)
	}
	return p, nil
}

// ResolveRefWithETag is the unified artwork entry point handling tmdb:, url:, raw http(s)://,
// bare TMDB paths (when absent on disk), and sized local files with ETag/304 support.
func (m *ArtworkManager) ResolveRefWithETag(ctx context.Context, ref, size, ifNoneMatch string) (data []byte, contentType string, etag string, notModified bool, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	r := strings.TrimSpace(ref)
	if r == "" {
		return nil, "", "", false, os.ErrNotExist
	}
	lower := strings.ToLower(r)
	switch {
	case strings.HasPrefix(lower, "tmdb:"):
		return m.fetchTMDBConditional(ctx, r[len("tmdb:"):], size, ifNoneMatch)
	case strings.HasPrefix(lower, "url:"):
		return m.FetchRemoteURLConditional(ctx, strings.TrimSpace(r[len("url:"):]), size, ifNoneMatch)
	case strings.HasPrefix(lower, "http://") || strings.HasPrefix(lower, "https://"):
		return m.FetchRemoteURLConditional(ctx, r, size, ifNoneMatch)
	}

	// Check in-memory local stat cache BEFORE calling os.Lstat so sleeping NAS
	// drives are never woken up on hot artwork hits. Also, any multi-segment path
	// cannot match a bare single-segment TMDB path (/abc123.jpg) and can go straight
	// to local resolution without an extra Lstat syscall.
	cleanRef := filepath.Clean(r)
	if _, ok := m.lookupLocalStatCache(cleanRef); ok {
		return m.readLocalSizedConditional(ctx, r, size, ifNoneMatch)
	}
	if strings.Count(r, "/") > 1 || strings.ContainsRune(r, '\\') {
		return m.readLocalSizedConditional(ctx, r, size, ifNoneMatch)
	}
	if _, lErr := os.Lstat(r); lErr == nil {
		return m.readLocalSizedConditional(ctx, r, size, ifNoneMatch)
	}
	if cleanTMDB, tErr := ValidateTMDBImagePath(r); tErr == nil {
		return m.fetchTMDBConditional(ctx, cleanTMDB, size, ifNoneMatch)
	}
	return m.readLocalSizedConditional(ctx, r, size, ifNoneMatch)
}

// Resolve loads artwork by checking localPath first, then falling back to cached/fetched TMDB image.
func (m *ArtworkManager) Resolve(ctx context.Context, localPath, tmdbPath, size string) (data []byte, contentType string, etag string, err error) {
	d, ct, tag, _, err := m.ResolveWithETag(ctx, localPath, tmdbPath, size, "")
	return d, ct, tag, err
}

// ResolveWithETag resolves artwork with metadata-only If-None-Match 304 short-circuiting so
// browser revalidations avoid reading image bytes or hashing payloads on cache hits.
func (m *ArtworkManager) ResolveWithETag(ctx context.Context, localPath, tmdbPath, size, ifNoneMatch string) (data []byte, contentType string, etag string, notModified bool, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if lp := strings.TrimSpace(localPath); lp != "" {
		var (
			rawData []byte
			ct, tag string
			nm      bool
			lErr    error
		)
		if isRemoteArtworkRef(lp) {
			rawData, ct, tag, nm, lErr = m.FetchRemoteURLConditional(ctx, lp, size, ifNoneMatch)
		} else {
			rawData, ct, tag, nm, lErr = m.readLocalSizedConditional(ctx, lp, size, ifNoneMatch)
		}
		if lErr == nil {
			return rawData, ct, tag, nm, nil
		}
		if strings.TrimSpace(tmdbPath) == "" {
			return nil, "", "", false, lErr
		}
	}
	tp := strings.TrimSpace(tmdbPath)
	if tp == "" {
		return nil, "", "", false, os.ErrNotExist
	}
	if isRemoteArtworkRef(tp) {
		return m.FetchRemoteURLConditional(ctx, tp, size, ifNoneMatch)
	}
	return m.fetchTMDBConditional(ctx, tp, size, ifNoneMatch)
}

func (m *ArtworkManager) isLocalPathAllowed(clean string) bool {
	m.mu.RLock()
	policy := m.pathPolicy
	m.mu.RUnlock()
	if policy != nil {
		return policy(clean)
	}
	if m.cfgMgr == nil {
		return true
	}
	cfg := m.cfgMgr.ReadOnly()
	if isSafeMediaPath(clean, cfg) {
		return true
	}
	// Also permit reading directly from an explicitly configured/overridden CacheDir.
	if cacheRoot := evalSymlinksBestEffort(m.CacheDir()); cacheRoot != "" {
		if resolved, err := filepath.EvalSymlinks(clean); err == nil {
			if isPathUnderDir(cacheRoot, filepath.Clean(resolved)) {
				return true
			}
		}
	}
	return false
}

// ReadLocal safely reads a local artwork image file from disk.
func (m *ArtworkManager) ReadLocal(localPath string) (data []byte, contentType string, etag string, err error) {
	d, ct, tag, _, err := m.readLocalConditional(localPath, "")
	return d, ct, tag, err
}

func (m *ArtworkManager) statValidatedLocalArtwork(localPath string) (clean, ext string, fi os.FileInfo, err error) {
	p := strings.TrimSpace(localPath)
	if p == "" {
		return "", "", nil, os.ErrNotExist
	}
	// Reject explicit path traversal segments.
	if hasPathTraversalSegment(p) {
		return "", "", nil, fmt.Errorf("unsafe local artwork path: %q", localPath)
	}
	clean = filepath.Clean(p)
	ext = strings.ToLower(filepath.Ext(clean))
	if !isSupportedArtworkExt(ext) {
		return "", "", nil, fmt.Errorf("unsupported artwork file extension: %s", ext)
	}

	// Enforce symlink containment before opening local artwork.
	if _, lErr := os.Lstat(clean); lErr != nil {
		return "", "", nil, lErr
	}
	if !m.isLocalPathAllowed(clean) {
		return "", "", nil, fmt.Errorf("forbidden local artwork path: %q", localPath)
	}

	fi, err = os.Stat(clean)
	if err != nil {
		return "", "", nil, err
	}
	if !fi.Mode().IsRegular() {
		return "", "", nil, fmt.Errorf("artwork path is not a regular file: %s", clean)
	}
	if fi.Size() <= 0 {
		return "", "", nil, errors.New("empty artwork file")
	}
	if fi.Size() > maxArtworkBytes {
		return "", "", nil, fmt.Errorf("artwork file too large: %d bytes", fi.Size())
	}
	return clean, ext, fi, nil
}

func (m *ArtworkManager) readLocalConditional(localPath, ifNoneMatch string) (data []byte, contentType string, etag string, notModified bool, err error) {
	clean, ext, fi, err := m.statValidatedLocalArtwork(localPath)
	if err != nil {
		return nil, "", "", false, err
	}
	return readLocalValidatedConditional(clean, ext, fi, ifNoneMatch)
}

func (m *ArtworkManager) readLocalSizedConditional(ctx context.Context, localPath, size, ifNoneMatch string) (data []byte, contentType string, etag string, notModified bool, err error) {
	cleanSize := strings.ToLower(strings.TrimSpace(size))
	targetWidth := artworkTargetWidth(cleanSize)
	if p := strings.TrimSpace(localPath); p != "" && !hasPathTraversalSegment(p) && targetWidth > 0 {
		clean := filepath.Clean(p)
		if cached, ok := m.lookupLocalStatCache(clean); ok {
			// Fast path: serve cached SSD thumbnails or in-memory small posters without calling
			// os.Lstat/os.Stat on potentially sleeping NAS mechanical array drives.
			if cached.size >= m.thumbMinSourceBytes() && !strings.EqualFold(cached.ext, ".webp") {
				basePath, keyHash := m.thumbCacheBasePath(clean, cached.size, cached.mtime, cleanSize)
				memKey := "thb:" + keyHash
				if d, ct, tag, hit := m.memLRU.Get(memKey); hit && len(d) > 0 {
					if ifNoneMatch != "" && etagHeaderMatches(ifNoneMatch, tag) {
						return nil, "", tag, true, nil
					}
					return d, ct, tag, false, nil
				}
				if thumbPath, thumbExt, tfi, found := m.findCachedThumbFile(basePath, cached.ext); found {
					touchCacheFileIfStale(thumbPath, tfi.ModTime())
					tag := computeCachedThumbETag(keyHash, tfi.Size())
					if ifNoneMatch != "" && etagHeaderMatches(ifNoneMatch, tag) {
						return nil, "", tag, true, nil
					}
					if d, rErr := os.ReadFile(thumbPath); rErr == nil && len(d) > 0 && len(d) <= maxArtworkBytes {
						ct := detectArtworkContentType(thumbExt, d)
						tag = computeCachedThumbETag(keyHash, int64(len(d)))
						m.memLRU.Put(memKey, d, ct, tag)
						return d, ct, tag, false, nil
					}
				}
			} else {
				if ifNoneMatch != "" && etagHeaderMatches(ifNoneMatch, cached.etag) {
					return nil, "", cached.etag, true, nil
				}
				if len(cached.smallBytes) > 0 {
					return cached.smallBytes, cached.smallCT, cached.etag, false, nil
				}
			}
		}
	}

	clean, ext, fi, err := m.statValidatedLocalArtwork(localPath)
	if err != nil {
		return nil, "", "", false, err
	}
	if targetWidth > 0 && fi.Size() >= m.thumbMinSourceBytes() && !strings.EqualFold(ext, ".webp") {
		m.storeLocalStatCache(clean, ext, fi, nil, "")
		return m.serveCachedThumbnailConditional(
			ctx,
			clean,
			ext,
			clean,
			fi.Size(),
			fi.ModTime().UnixNano(),
			computeLocalFileETag(fi),
			cleanSize,
			targetWidth,
			ifNoneMatch,
		)
	}
	data, contentType, etag, notModified, err = readLocalValidatedConditional(clean, ext, fi, ifNoneMatch)
	if err == nil {
		if notModified {
			m.storeLocalStatCache(clean, ext, fi, nil, "")
		} else {
			m.storeLocalStatCache(clean, ext, fi, data, contentType)
		}
	}
	return data, contentType, etag, notModified, err
}

func readLocalValidatedConditional(clean, ext string, fi os.FileInfo, ifNoneMatch string) (data []byte, contentType string, etag string, notModified bool, err error) {
	etag = computeLocalFileETag(fi)
	if ifNoneMatch != "" && etagHeaderMatches(ifNoneMatch, etag) {
		return nil, "", etag, true, nil
	}
	data, err = readBoundedArtworkFile(clean)
	if err != nil {
		return nil, "", "", false, err
	}
	contentType = detectArtworkContentType(ext, data)
	return data, contentType, etag, false, nil
}

// FetchTMDB returns a TMDB artwork image from the LRU disk cache or fetches it via singleflight.
func (m *ArtworkManager) FetchTMDB(ctx context.Context, tmdbPath, size string) (data []byte, contentType string, etag string, err error) {
	d, ct, tag, _, err := m.fetchTMDBConditional(ctx, tmdbPath, size, "")
	return d, ct, tag, err
}

func (m *ArtworkManager) fetchTMDBConditional(ctx context.Context, tmdbPath, size, ifNoneMatch string) (data []byte, contentType string, etag string, notModified bool, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	cleanSize, err := ValidateArtworkSize(size)
	if err != nil {
		return nil, "", "", false, err
	}
	cleanPath, err := ValidateTMDBImagePath(tmdbPath)
	if err != nil {
		return nil, "", "", false, err
	}

	cacheFile, ext, keyHash := m.cachePathForWithHash(cleanSize, cleanPath)
	memKey := "tmdb:" + keyHash
	if d, ct, tag, ok := m.memLRU.Get(memKey); ok && len(d) > 0 {
		if ifNoneMatch != "" && etagHeaderMatches(ifNoneMatch, tag) {
			return nil, "", tag, true, nil
		}
		return d, ct, tag, false, nil
	}
	if fi, sErr := os.Stat(cacheFile); sErr == nil && fi.Mode().IsRegular() && fi.Size() > 0 && fi.Size() <= maxArtworkBytes {
		touchCacheFileIfStale(cacheFile, fi.ModTime())
		tag := computeCachedTMDBETag(keyHash, fi.Size())
		if ifNoneMatch != "" && etagHeaderMatches(ifNoneMatch, tag) {
			return nil, "", tag, true, nil
		}
		if d, rErr := os.ReadFile(cacheFile); rErr == nil && len(d) > 0 && len(d) <= maxArtworkBytes {
			ct := detectArtworkContentType(ext, d)
			tag = computeCachedTMDBETag(keyHash, int64(len(d)))
			m.memLRU.Put(memKey, d, ct, tag)
			return d, ct, tag, false, nil
		}
	}

	sfKey := cleanSize + ":" + cleanPath
	res, err := m.sf.Do(ctx, sfKey, func(workCtx context.Context) (artworkResult, error) {
		if d, ct, tag, ok := m.memLRU.Get(memKey); ok && len(d) > 0 {
			return artworkResult{data: d, contentType: ct, etag: tag}, nil
		}
		// Double-check cache after winning singleflight in case another caller just finished.
		if fi, sErr := os.Stat(cacheFile); sErr == nil && fi.Mode().IsRegular() && fi.Size() > 0 && fi.Size() <= maxArtworkBytes {
			touchCacheFileIfStale(cacheFile, fi.ModTime())
			if d, rErr := os.ReadFile(cacheFile); rErr == nil && len(d) > 0 && len(d) <= maxArtworkBytes {
				ct := detectArtworkContentType(ext, d)
				tag := computeCachedTMDBETag(keyHash, int64(len(d)))
				m.memLRU.Put(memKey, d, ct, tag)
				return artworkResult{
					data:        d,
					contentType: ct,
					etag:        tag,
				}, nil
			}
		}

		targetURL := m.getImageBaseURL() + "/" + cleanSize + cleanPath
		d, ct, fErr := m.downloadImage(workCtx, targetURL, ext)
		if fErr != nil {
			return artworkResult{}, fErr
		}
		if wErr := writeFileAtomically(cacheFile, d); wErr == nil {
			newTotal := m.cacheBytes.Add(int64(len(d)))
			if capBytes := m.configuredMaxBytes(); capBytes > 0 && (!m.cacheBytesReady.Load() || newTotal > capBytes) {
				m.scheduleAutoPrune(capBytes)
			}
		}
		tag := computeCachedTMDBETag(keyHash, int64(len(d)))
		m.memLRU.Put(memKey, d, ct, tag)
		return artworkResult{
			data:        d,
			contentType: ct,
			etag:        tag,
		}, nil
	})
	if err != nil {
		return nil, "", "", false, err
	}
	if ifNoneMatch != "" && etagHeaderMatches(ifNoneMatch, res.etag) {
		return nil, "", res.etag, true, nil
	}
	return res.data, res.contentType, res.etag, false, nil
}

// FetchRemoteURLConditional downloads and caches an SSRF-allowlisted remote artwork URL
// under <CacheDir>/remote/ via singleflight + LRU auto-prune, optionally serving a
// pure-Go resized thumbnail when size is bounded and the source image is large.
func (m *ArtworkManager) FetchRemoteURLConditional(ctx context.Context, rawURL, size, ifNoneMatch string) (data []byte, contentType string, etag string, notModified bool, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	raw := stripRemoteArtworkPrefix(rawURL)
	if !m.IsAllowedRemoteArtworkURL(raw) {
		return nil, "", "", false, fmt.Errorf("disallowed remote artwork url")
	}
	parsed, err := url.Parse(raw)
	if err != nil {
		return nil, "", "", false, fmt.Errorf("invalid remote artwork url: %w", err)
	}

	cleanSize := strings.ToLower(strings.TrimSpace(size))
	if cleanSize != "" {
		cleanSize, err = ValidateArtworkSize(cleanSize)
		if err != nil {
			return nil, "", "", false, err
		}
	}
	targetWidth := artworkTargetWidth(cleanSize)

	sum := sha256.Sum256([]byte(raw))
	hashHex := hex.EncodeToString(sum[:])
	urlExt := strings.ToLower(filepath.Ext(parsed.Path))
	if !isSupportedArtworkExt(urlExt) {
		urlExt = ""
	}

	remMemKey := "rem:" + hashHex + ":" + cleanSize
	if d, ct, tag, ok := m.memLRU.Get(remMemKey); ok && len(d) > 0 {
		if ifNoneMatch != "" && etagHeaderMatches(ifNoneMatch, tag) {
			return nil, "", tag, true, nil
		}
		return d, ct, tag, false, nil
	}

	if cacheFile, ext, cfi, ok := m.findCachedRemoteFile(hashHex, urlExt); ok {
		touchCacheFileIfStale(cacheFile, cfi.ModTime())
		rawTag := computeCachedRemoteETag(hashHex, cfi.Size())
		if targetWidth > 0 && cfi.Size() >= m.thumbMinSourceBytes() && !strings.EqualFold(ext, ".webp") {
			d, ct, tag, nm, tErr := m.serveCachedThumbnailConditional(
				ctx,
				cacheFile,
				ext,
				"remote:"+hashHex,
				cfi.Size(),
				0,
				rawTag,
				cleanSize,
				targetWidth,
				ifNoneMatch,
			)
			if tErr == nil && !nm && len(d) > 0 {
				m.memLRU.Put(remMemKey, d, ct, tag)
			}
			return d, ct, tag, nm, tErr
		}
		if ifNoneMatch != "" && etagHeaderMatches(ifNoneMatch, rawTag) {
			return nil, "", rawTag, true, nil
		}
		if d, rErr := os.ReadFile(cacheFile); rErr == nil && len(d) > 0 && len(d) <= maxArtworkBytes {
			ct := detectArtworkContentType(ext, d)
			tag := computeCachedRemoteETag(hashHex, int64(len(d)))
			m.memLRU.Put(remMemKey, d, ct, tag)
			return d, ct, tag, false, nil
		}
	}

	sfKey := "remote:" + hashHex
	res, err := m.sf.Do(ctx, sfKey, func(workCtx context.Context) (artworkResult, error) {
		if cacheFile, ext, cfi, ok := m.findCachedRemoteFile(hashHex, urlExt); ok {
			touchCacheFileIfStale(cacheFile, cfi.ModTime())
			if d, rErr := os.ReadFile(cacheFile); rErr == nil && len(d) > 0 && len(d) <= maxArtworkBytes {
				return artworkResult{
					data:        d,
					contentType: detectArtworkContentType(ext, d),
					etag:        computeCachedRemoteETag(hashHex, int64(len(d))),
				}, nil
			}
		}

		d, ct, fErr := m.downloadImage(workCtx, raw, urlExt)
		if fErr != nil {
			return artworkResult{}, fErr
		}
		ext := canonicalArtworkExt(ct, d, urlExt)
		cacheFile := filepath.Join(m.CacheDir(), "remote", hashHex+ext)
		if wErr := writeFileAtomically(cacheFile, d); wErr == nil {
			newTotal := m.cacheBytes.Add(int64(len(d)))
			if capBytes := m.configuredMaxBytes(); capBytes > 0 && (!m.cacheBytesReady.Load() || newTotal > capBytes) {
				m.scheduleAutoPrune(capBytes)
			}
		}
		return artworkResult{
			data:        d,
			contentType: ct,
			etag:        computeCachedRemoteETag(hashHex, int64(len(d))),
		}, nil
	})
	if err != nil {
		return nil, "", "", false, err
	}

	// Resize directly from in-memory res.data (eliminates redundant disk re-read after download).
	if targetWidth > 0 && int64(len(res.data)) >= m.thumbMinSourceBytes() && !strings.EqualFold(canonicalArtworkExt(res.contentType, res.data, urlExt), ".webp") {
		basePath, thumbHash := m.thumbCacheBasePath("remote:"+hashHex, int64(len(res.data)), 0, cleanSize)
		if resizedData, resizedCT, resizedExt, resized := m.resizeArtworkBounded(ctx, res.data, targetWidth); resized && len(resizedData) > 0 && len(resizedData) <= maxArtworkBytes {
			thumbPath := basePath + resizedExt
			if wErr := writeFileAtomically(thumbPath, resizedData); wErr == nil {
				newTotal := m.cacheBytes.Add(int64(len(resizedData)))
				if capBytes := m.configuredMaxBytes(); capBytes > 0 && (!m.cacheBytesReady.Load() || newTotal > capBytes) {
					m.scheduleAutoPrune(capBytes)
				}
			}
			thumbTag := computeCachedThumbETag(thumbHash, int64(len(resizedData)))
			m.memLRU.Put("thb:"+thumbHash, resizedData, resizedCT, thumbTag)
			m.memLRU.Put(remMemKey, resizedData, resizedCT, thumbTag)
			if ifNoneMatch != "" && etagHeaderMatches(ifNoneMatch, thumbTag) {
				return nil, "", thumbTag, true, nil
			}
			return resizedData, resizedCT, thumbTag, false, nil
		}
	}

	m.memLRU.Put(remMemKey, res.data, res.contentType, res.etag)
	if ifNoneMatch != "" && etagHeaderMatches(ifNoneMatch, res.etag) {
		return nil, "", res.etag, true, nil
	}
	return res.data, res.contentType, res.etag, false, nil
}

func (m *ArtworkManager) findCachedRemoteFile(hashHex, preferredExt string) (path, ext string, fi os.FileInfo, ok bool) {
	dir := filepath.Join(m.CacheDir(), "remote")
	check := func(candidateExt string) (string, string, os.FileInfo, bool) {
		p := filepath.Join(dir, hashHex+candidateExt)
		cfi, err := os.Stat(p)
		if err == nil && cfi.Mode().IsRegular() && cfi.Size() > 0 && cfi.Size() <= maxArtworkBytes {
			return p, candidateExt, cfi, true
		}
		return "", "", nil, false
	}
	if isSupportedArtworkExt(preferredExt) {
		if p, e, cfi, found := check(preferredExt); found {
			return p, e, cfi, true
		}
	}
	for _, candidateExt := range supportedArtworkExts {
		if candidateExt == preferredExt {
			continue
		}
		if p, e, cfi, found := check(candidateExt); found {
			return p, e, cfi, true
		}
	}
	return "", "", nil, false
}

// WriteSidecarFromRef fetches remote artwork (tmdb:, url:, or http(s)://) and atomically writes
// a Kodi/Emby-compatible local sidecar file (<targetDir>/<baseName>.<ext>).
// When overwrite is false, any existing non-empty sidecar for baseName is preserved untouched.
func (m *ArtworkManager) WriteSidecarFromRef(ctx context.Context, targetDir, baseName, ref, fetchSize string, overwrite bool) (string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	dir := strings.TrimSpace(targetDir)
	if dir == "" || hasPathTraversalSegment(dir) {
		return "", fmt.Errorf("invalid sidecar target directory: %q", targetDir)
	}
	cleanDir := filepath.Clean(dir)
	if fi, err := os.Stat(cleanDir); err == nil && !fi.IsDir() {
		return "", fmt.Errorf("sidecar target path is not a directory: %q", targetDir)
	}

	name := strings.TrimSpace(baseName)
	if name == "" || name == "." || name == ".." ||
		strings.ContainsAny(name, "/\\\x00") || strings.Contains(name, "..") {
		return "", fmt.Errorf("invalid sidecar base name: %q", baseName)
	}

	if !overwrite {
		for _, ext := range supportedArtworkExts {
			cand := filepath.Join(cleanDir, name+ext)
			if fi, err := os.Stat(cand); err == nil && fi.Mode().IsRegular() && fi.Size() > 0 {
				return cand, nil
			}
		}
	}

	rawRef := strings.TrimSpace(ref)
	if rawRef == "" {
		return "", errors.New("empty artwork reference")
	}

	size := strings.TrimSpace(fetchSize)
	if size == "" {
		if strings.Contains(strings.ToLower(name), "logo") {
			size = "original"
		} else {
			size = "w780"
		}
	}

	var (
		data []byte
		ct   string
		err  error
	)
	lowerRef := strings.ToLower(rawRef)
	switch {
	case strings.HasPrefix(lowerRef, "tmdb:"):
		data, ct, _, err = m.FetchTMDB(ctx, rawRef[len("tmdb:"):], size)
	case strings.HasPrefix(lowerRef, "url:") || strings.HasPrefix(lowerRef, "http://") || strings.HasPrefix(lowerRef, "https://"):
		data, ct, _, _, err = m.FetchRemoteURLConditional(ctx, rawRef, size, "")
	default:
		return "", fmt.Errorf("sidecar artwork ref must be remote (tmdb: or url:): %q", ref)
	}
	if err != nil {
		return "", err
	}
	if len(data) == 0 {
		return "", errors.New("empty remote artwork payload")
	}

	ext := canonicalArtworkExt(ct, data, "")
	finalPath := filepath.Join(cleanDir, name+ext)
	if err := writeFileAtomically(finalPath, data); err != nil {
		return "", err
	}
	m.InvalidateLocalStatCache(finalPath)

	if overwrite {
		for _, otherExt := range supportedArtworkExts {
			if otherExt == ext {
				continue
			}
			oldPath := filepath.Join(cleanDir, name+otherExt)
			if fi, sErr := os.Lstat(oldPath); sErr == nil && fi.Mode().IsRegular() {
				_ = os.Remove(oldPath)
				m.InvalidateLocalStatCache(oldPath)
			}
		}
	}
	return finalPath, nil
}

// VideoThumbnailExtractor extracts a single JPEG frame from cleanPath at seekSec (seconds),
// scaling the longer dimension to at most maxDim pixels.
type VideoThumbnailExtractor func(ctx context.Context, cleanPath string, seekSec float64, maxDim int) ([]byte, error)

// ResolveVideoThumbnailWithETag resolves an on-demand video-frame JPEG thumbnail for videoPath
// from the bounded LRU artwork disk cache, generating it via singleflight + extract on cache miss.
func (m *ArtworkManager) ResolveVideoThumbnailWithETag(
	ctx context.Context,
	videoPath string,
	fileSize, fileMtime, durationMS int64,
	ifNoneMatch string,
	extract VideoThumbnailExtractor,
) (data []byte, contentType string, etag string, notModified bool, err error) {
	return m.ResolveVideoThumbnailWithSizeAndETag(ctx, videoPath, fileSize, fileMtime, durationMS, defaultVideoThumbMaxDim, ifNoneMatch, extract)
}

// ResolveVideoThumbnailWithSizeAndETag resolves a video-frame thumbnail with an explicit maxDim
// (defaulting to 960 when <= 0), checking RAM LRU and disk cache before stat'ing the video file
// on NAS drives when fileSize & fileMtime are already known from the CatalogSnapshot.
func (m *ArtworkManager) ResolveVideoThumbnailWithSizeAndETag(
	ctx context.Context,
	videoPath string,
	fileSize, fileMtime, durationMS int64,
	maxDim int,
	ifNoneMatch string,
	extract VideoThumbnailExtractor,
) (data []byte, contentType string, etag string, notModified bool, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	p := strings.TrimSpace(videoPath)
	if p == "" {
		return nil, "", "", false, os.ErrNotExist
	}
	if hasPathTraversalSegment(p) {
		return nil, "", "", false, fmt.Errorf("unsafe video thumbnail path: %q", videoPath)
	}
	if maxDim <= 0 || maxDim > defaultVideoThumbMaxDim {
		maxDim = defaultVideoThumbMaxDim
	}
	clean := filepath.Clean(p)

	// Zero-HDD-wakeup fast path: when fileSize & fileMtime are supplied from the snapshot
	// and the cache file already exists (written only after prior path validation), serve
	// directly from RAM LRU or local cache disk without Lstat/Stat on spinning NAS HDDs.
	if fileSize > 0 && fileMtime != 0 {
		cacheFile, keyHash := m.videoThumbCachePath(clean, fileSize, fileMtime)
		memKey := "vid:" + keyHash
		if d, ct, tag, ok := m.memLRU.Get(memKey); ok && len(d) > 0 {
			if ifNoneMatch != "" && etagHeaderMatches(ifNoneMatch, tag) {
				return nil, "", tag, true, nil
			}
			return d, ct, tag, false, nil
		}
		if cfi, cErr := os.Stat(cacheFile); cErr == nil && cfi.Mode().IsRegular() && cfi.Size() > 0 && cfi.Size() <= maxArtworkBytes {
			touchCacheFileIfStale(cacheFile, cfi.ModTime())
			tag := computeCachedVideoThumbETag(keyHash, cfi.Size())
			if ifNoneMatch != "" && etagHeaderMatches(ifNoneMatch, tag) {
				return nil, "", tag, true, nil
			}
			if d, rErr := os.ReadFile(cacheFile); rErr == nil && len(d) > 0 && len(d) <= maxArtworkBytes {
				ct := detectArtworkContentType(".jpg", d)
				tag = computeCachedVideoThumbETag(keyHash, int64(len(d)))
				m.memLRU.Put(memKey, d, ct, tag)
				return d, ct, tag, false, nil
			}
		}
	}

	if _, lErr := os.Lstat(clean); lErr != nil {
		return nil, "", "", false, lErr
	}
	if !m.isLocalPathAllowed(clean) {
		return nil, "", "", false, fmt.Errorf("forbidden video thumbnail path: %q", videoPath)
	}
	fi, sErr := os.Stat(clean)
	if sErr != nil {
		return nil, "", "", false, sErr
	}
	if !fi.Mode().IsRegular() || fi.Size() <= 0 {
		return nil, "", "", false, fmt.Errorf("video thumbnail source is not a readable regular file: %s", clean)
	}
	if fileSize <= 0 {
		fileSize = fi.Size()
	}
	if fileMtime == 0 {
		fileMtime = fi.ModTime().Unix()
	}

	cacheFile, keyHash := m.videoThumbCachePath(clean, fileSize, fileMtime)
	memKey := "vid:" + keyHash
	if d, ct, tag, ok := m.memLRU.Get(memKey); ok && len(d) > 0 {
		if ifNoneMatch != "" && etagHeaderMatches(ifNoneMatch, tag) {
			return nil, "", tag, true, nil
		}
		return d, ct, tag, false, nil
	}
	if cfi, cErr := os.Stat(cacheFile); cErr == nil && cfi.Mode().IsRegular() && cfi.Size() > 0 && cfi.Size() <= maxArtworkBytes {
		touchCacheFileIfStale(cacheFile, cfi.ModTime())
		tag := computeCachedVideoThumbETag(keyHash, cfi.Size())
		if ifNoneMatch != "" && etagHeaderMatches(ifNoneMatch, tag) {
			return nil, "", tag, true, nil
		}
		if d, rErr := os.ReadFile(cacheFile); rErr == nil && len(d) > 0 && len(d) <= maxArtworkBytes {
			ct := detectArtworkContentType(".jpg", d)
			tag = computeCachedVideoThumbETag(keyHash, int64(len(d)))
			m.memLRU.Put(memKey, d, ct, tag)
			return d, ct, tag, false, nil
		}
	}

	if extract == nil {
		return nil, "", "", false, transcode.ErrTranscodeUnavailable
	}
	if m.isVideoThumbFailedRecently(keyHash) {
		return nil, "", "", false, os.ErrNotExist
	}

	seekSec := chooseThumbnailSeekSec(durationMS)
	sfKey := "video:" + keyHash
	res, err := m.sf.Do(ctx, sfKey, func(workCtx context.Context) (artworkResult, error) {
		if d, ct, tag, ok := m.memLRU.Get(memKey); ok && len(d) > 0 {
			return artworkResult{data: d, contentType: ct, etag: tag}, nil
		}
		if cfi, cErr := os.Stat(cacheFile); cErr == nil && cfi.Mode().IsRegular() && cfi.Size() > 0 && cfi.Size() <= maxArtworkBytes {
			touchCacheFileIfStale(cacheFile, cfi.ModTime())
			if d, rErr := os.ReadFile(cacheFile); rErr == nil && len(d) > 0 && len(d) <= maxArtworkBytes {
				ct := detectArtworkContentType(".jpg", d)
				tag := computeCachedVideoThumbETag(keyHash, int64(len(d)))
				m.memLRU.Put(memKey, d, ct, tag)
				return artworkResult{
					data:        d,
					contentType: ct,
					etag:        tag,
				}, nil
			}
		}

		d, eErr := extract(workCtx, clean, seekSec, maxDim)
		if eErr != nil {
			if shouldNegativeCacheThumbError(eErr) {
				m.recordVideoThumbFailure(keyHash)
			}
			return artworkResult{}, eErr
		}
		if len(d) == 0 || len(d) > maxArtworkBytes {
			m.recordVideoThumbFailure(keyHash)
			return artworkResult{}, errors.New("invalid extracted video thumbnail size")
		}
		m.clearVideoThumbFailure(keyHash)

		if wErr := writeFileAtomically(cacheFile, d); wErr == nil {
			newTotal := m.cacheBytes.Add(int64(len(d)))
			if capBytes := m.configuredMaxBytes(); capBytes > 0 && (!m.cacheBytesReady.Load() || newTotal > capBytes) {
				m.scheduleAutoPrune(capBytes)
			}
		}
		ct := detectArtworkContentType(".jpg", d)
		tag := computeCachedVideoThumbETag(keyHash, int64(len(d)))
		m.memLRU.Put(memKey, d, ct, tag)
		return artworkResult{
			data:        d,
			contentType: ct,
			etag:        tag,
		}, nil
	})
	if err != nil {
		return nil, "", "", false, err
	}
	if ifNoneMatch != "" && etagHeaderMatches(ifNoneMatch, res.etag) {
		return nil, "", res.etag, true, nil
	}
	return res.data, res.contentType, res.etag, false, nil
}

func (m *ArtworkManager) videoThumbCachePath(cleanPath string, fileSize, fileMtime int64) (string, string) {
	key := fmt.Sprintf("v1|%s|%d|%d", cleanPath, fileSize, fileMtime)
	sum := sha256.Sum256([]byte(key))
	hashHex := hex.EncodeToString(sum[:])
	return filepath.Join(m.CacheDir(), "video", hashHex+".jpg"), hashHex
}

func chooseThumbnailSeekSec(durationMS int64) float64 {
	if durationMS <= 0 {
		return 10.0
	}
	durSec := float64(durationMS) / 1000.0
	if durSec <= 2.0 {
		return 0
	}
	if durSec <= 15.0 {
		return durSec * 0.25
	}
	seek := durSec * 0.10
	if seek < 3.0 {
		seek = 3.0
	}
	if seek > 300.0 {
		seek = 300.0
	}
	if seek >= durSec-1.0 {
		seek = durSec * 0.25
	}
	return seek
}

func shouldNegativeCacheThumbError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.Canceled) ||
		errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, transcode.ErrTranscodeUnavailable) ||
		errors.Is(err, transcode.ErrManagerClosed) {
		return false
	}
	return true
}

func (m *ArtworkManager) isVideoThumbFailedRecently(keyHash string) bool {
	ttl := m.thumbFailTTL
	if ttl <= 0 {
		ttl = defaultThumbFailTTL
	}
	m.thumbFailMu.Lock()
	defer m.thumbFailMu.Unlock()
	if m.thumbFailAt == nil {
		return false
	}
	ts, ok := m.thumbFailAt[keyHash]
	if !ok {
		return false
	}
	if time.Since(ts) > ttl {
		delete(m.thumbFailAt, keyHash)
		return false
	}
	return true
}

func (m *ArtworkManager) recordVideoThumbFailure(keyHash string) {
	ttl := m.thumbFailTTL
	if ttl <= 0 {
		ttl = defaultThumbFailTTL
	}
	now := time.Now()
	m.thumbFailMu.Lock()
	defer m.thumbFailMu.Unlock()
	if m.thumbFailAt == nil {
		m.thumbFailAt = make(map[string]time.Time)
	}
	if len(m.thumbFailAt) >= maxThumbFailEntries {
		for k, ts := range m.thumbFailAt {
			if now.Sub(ts) > ttl {
				delete(m.thumbFailAt, k)
			}
		}
		if len(m.thumbFailAt) >= maxThumbFailEntries {
			m.thumbFailAt = make(map[string]time.Time)
		}
	}
	m.thumbFailAt[keyHash] = now
}

func (m *ArtworkManager) clearVideoThumbFailure(keyHash string) {
	m.thumbFailMu.Lock()
	if m.thumbFailAt != nil {
		delete(m.thumbFailAt, keyHash)
	}
	m.thumbFailMu.Unlock()
}

func computeCachedVideoThumbETag(keyHash string, fileSize int64) string {
	prefix := keyHash
	if len(prefix) > 24 {
		prefix = prefix[:24]
	}
	return fmt.Sprintf("\"vid-%s-%x\"", prefix, fileSize)
}

func (m *ArtworkManager) scheduleAutoPrune(capBytes int64) {
	if capBytes <= 0 {
		return
	}
	cooldown := m.autoPruneCooldown
	if cooldown <= 0 {
		cooldown = defaultAutoPruneCooldown
	}
	now := time.Now().UnixNano()
	if last := m.lastAutoPruneUnix.Load(); last > 0 && now-last < int64(cooldown) {
		return
	}
	if !m.pruneRunning.CompareAndSwap(false, true) {
		return
	}
	if last := m.lastAutoPruneUnix.Load(); last > 0 && now-last < int64(cooldown) {
		m.pruneRunning.Store(false)
		return
	}
	m.lastAutoPruneUnix.Store(now)
	m.pruneWG.Add(1)
	go func() {
		defer m.pruneWG.Done()
		defer m.pruneRunning.Store(false)
		m.PruneCache(capBytes, false)
	}()
}

func touchCacheFileIfStale(path string, modTime time.Time) {
	if time.Since(modTime) >= artworkTouchMinAge {
		now := time.Now()
		_ = os.Chtimes(path, now, now)
	}
}

func (m *ArtworkManager) cachePathFor(size, tmdbPath string) (string, string) {
	p, ext, _ := m.cachePathForWithHash(size, tmdbPath)
	return p, ext
}

func (m *ArtworkManager) cachePathForWithHash(size, tmdbPath string) (string, string, string) {
	ext := strings.ToLower(filepath.Ext(tmdbPath))
	if ext == "" {
		ext = ".jpg"
	}
	sum := sha256.Sum256([]byte(size + ":" + tmdbPath))
	hashHex := hex.EncodeToString(sum[:])
	return filepath.Join(m.CacheDir(), size, hashHex+ext), ext, hashHex
}

func (m *ArtworkManager) downloadImage(ctx context.Context, targetURL, ext string) ([]byte, string, error) {
	if m != nil && m.remoteSem != nil {
		select {
		case m.remoteSem <- struct{}{}:
			defer func() { <-m.remoteSem }()
		case <-ctx.Done():
			return nil, "", ctx.Err()
		}
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, targetURL, nil)
	if err != nil {
		return nil, "", err
	}
	host := normalizeHostname(req.URL.Host)
	req.Header.Set("Accept", "image/*")
	switch {
	case host == "doubanio.com" || matchDomainSuffix(host, ".doubanio.com"):
		req.Header.Set("Referer", doubanArtworkReferer)
		req.Header.Set("User-Agent", defaultBrowserArtworkUA)
	case host == "bgm.tv" || matchDomainSuffix(host, ".bgm.tv"):
		req.Header.Set("User-Agent", defaultBangumiArtworkUA)
	default:
		req.Header.Set("User-Agent", defaultBrowserArtworkUA)
	}

	resp, err := m.httpClientForHost(host).Do(req)
	if err != nil {
		return nil, "", err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		return nil, "", fmt.Errorf("artwork http %d", resp.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxArtworkBytes+1))
	if err != nil {
		return nil, "", err
	}
	if len(data) == 0 {
		return nil, "", errors.New("empty artwork response")
	}
	if len(data) > maxArtworkBytes {
		return nil, "", fmt.Errorf("artwork exceeds %d bytes", maxArtworkBytes)
	}

	ct := strings.TrimSpace(resp.Header.Get("Content-Type"))
	if idx := strings.IndexByte(ct, ';'); idx >= 0 {
		ct = strings.TrimSpace(ct[:idx])
	}
	if !strings.HasPrefix(strings.ToLower(ct), "image/") {
		ct = detectArtworkContentType(ext, data)
	}
	return data, ct, nil
}

func normalizeHostname(rawHost string) string {
	h := strings.TrimSpace(rawHost)
	if h == "" {
		return ""
	}
	if hostOnly, _, err := net.SplitHostPort(h); err == nil {
		h = hostOnly
	}
	h = strings.Trim(h, "[]")
	return strings.ToLower(strings.TrimSuffix(strings.TrimSpace(h), "."))
}

func (m *ArtworkManager) httpClient() *http.Client {
	return m.httpClientForHost("")
}

func (m *ArtworkManager) httpClientForHost(host string) *http.Client {
	if m.customClient != nil {
		return m.customClient
	}

	var (
		tmdbProxy     string
		tmdbTimeout   = 15
		doubanProxy   string
		doubanTimeout = 15
		bgmProxy      string
		bgmTimeout    = 15
		fanartProxy   string
		fanartTimeout = 15
	)
	if m.cfgMgr != nil {
		cfg := m.cfgMgr.ReadOnly()
		tmdbProxy = strings.TrimSpace(cfg.TMDB.Proxy)
		if cfg.TMDB.TimeoutSeconds > 0 {
			tmdbTimeout = cfg.TMDB.TimeoutSeconds
		}
		doubanProxy = strings.TrimSpace(cfg.Douban.Proxy)
		bgmProxy = strings.TrimSpace(cfg.Bangumi.Proxy)
		if cfg.Bangumi.TimeoutSeconds > 0 {
			bgmTimeout = cfg.Bangumi.TimeoutSeconds
		}
		fanartProxy = strings.TrimSpace(cfg.Fanart.Proxy)
		if fanartProxy == "" {
			fanartProxy = tmdbProxy
		}
		if cfg.Fanart.TimeoutSeconds > 0 {
			fanartTimeout = cfg.Fanart.TimeoutSeconds
		}
	}

	h := normalizeHostname(host)
	proxyStr := tmdbProxy
	timeoutSec := tmdbTimeout
	switch {
	case h == "doubanio.com" || matchDomainSuffix(h, ".doubanio.com"):
		proxyStr = doubanProxy
		timeoutSec = doubanTimeout
	case h == "bgm.tv" || matchDomainSuffix(h, ".bgm.tv"):
		proxyStr = bgmProxy
		timeoutSec = bgmTimeout
	case h == "assets.fanart.tv" || h == "fanart.tv" || matchDomainSuffix(h, ".fanart.tv"):
		proxyStr = fanartProxy
		timeoutSec = fanartTimeout
	}

	tmdbKey := tmdbProxy + "|" + strconv.Itoa(tmdbTimeout)
	doubanKey := doubanProxy + "|" + strconv.Itoa(doubanTimeout)
	bgmKey := bgmProxy + "|" + strconv.Itoa(bgmTimeout)
	fanartKey := fanartProxy + "|" + strconv.Itoa(fanartTimeout)
	configSig := tmdbKey + ";" + doubanKey + ";" + bgmKey + ";" + fanartKey
	key := proxyStr + "|" + strconv.Itoa(timeoutSec)

	m.clientMu.Lock()
	defer m.clientMu.Unlock()

	if m.proxyClients == nil {
		m.proxyClients = make(map[string]*http.Client)
	}
	if m.proxyConfigSig != configSig {
		activeKeys := map[string]bool{
			tmdbKey:   true,
			doubanKey: true,
			bgmKey:    true,
			fanartKey: true,
		}
		for k, cl := range m.proxyClients {
			if !activeKeys[k] {
				cl.CloseIdleConnections()
				delete(m.proxyClients, k)
			}
		}
		m.proxyConfigSig = configSig
	}

	if cl, ok := m.proxyClients[key]; ok {
		return cl
	}

	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.MaxIdleConns = 32
	tr.MaxIdleConnsPerHost = 8
	tr.IdleConnTimeout = 90 * time.Second
	if proxyStr != "" {
		_ = netutil.ApplyProxyToTransport(tr, proxyStr)
	}
	cl := &http.Client{
		Transport: tr,
		Timeout:   time.Duration(timeoutSec) * time.Second,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= 5 {
				return errors.New("stopped after 5 redirects")
			}
			if req.URL == nil {
				return errors.New("redirect missing url")
			}
			if m.IsAllowedRemoteArtworkURL(req.URL.String()) {
				return nil
			}
			if len(via) > 0 && via[0].URL != nil && strings.EqualFold(req.URL.Host, via[0].URL.Host) {
				return nil
			}
			return fmt.Errorf("redirect to disallowed artwork host %q", req.URL.Hostname())
		},
	}
	m.proxyClients[key] = cl
	return cl
}

type cachedArtworkEntry struct {
	path    string
	size    int64
	modTime time.Time
}

// PruneCache evicts the least-recently-used cached artwork files until total size <= maxBytes.
// When dryRun is true, no files are deleted and the would-be freed bytes and paths are returned.
func (m *ArtworkManager) PruneCache(maxBytes int64, dryRun bool) (freed int64, deletedPaths []string) {
	if maxBytes < 0 {
		maxBytes = 0
	}
	m.pruneMu.Lock()
	defer m.pruneMu.Unlock()

	root := m.CacheDir()
	var entries []cachedArtworkEntry
	var totalBytes int64

	_ = filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		name := d.Name()
		// Clean up abandoned temp files older than 10 minutes.
		if strings.HasPrefix(name, ".art-") && strings.HasSuffix(name, ".tmp") {
			if !dryRun {
				if fi, sErr := d.Info(); sErr == nil && time.Since(fi.ModTime()) > 10*time.Minute {
					_ = os.Remove(path)
				}
			}
			return nil
		}
		fi, sErr := d.Info()
		if sErr != nil {
			return nil
		}
		entries = append(entries, cachedArtworkEntry{
			path:    path,
			size:    fi.Size(),
			modTime: fi.ModTime(),
		})
		totalBytes += fi.Size()
		return nil
	})

	if totalBytes <= maxBytes {
		m.cacheBytes.Store(totalBytes)
		m.cacheBytesReady.Store(true)
		return 0, nil
	}

	sort.Slice(entries, func(i, j int) bool {
		if !entries[i].modTime.Equal(entries[j].modTime) {
			return entries[i].modTime.Before(entries[j].modTime)
		}
		return entries[i].path < entries[j].path
	})

	for _, e := range entries {
		if totalBytes-freed <= maxBytes {
			break
		}
		if dryRun {
			freed += e.size
			deletedPaths = append(deletedPaths, e.path)
			continue
		}
		if err := os.Remove(e.path); err == nil {
			freed += e.size
			deletedPaths = append(deletedPaths, e.path)
		}
	}
	if !dryRun {
		remaining := totalBytes - freed
		if remaining < 0 {
			remaining = 0
		}
		m.cacheBytes.Store(remaining)
		m.cacheBytesReady.Store(true)
	}
	return freed, deletedPaths
}

// CacheStats returns the current file count and total size in bytes of the artwork cache.
func (m *ArtworkManager) CacheStats() (fileCount int, totalBytes int64) {
	root := m.CacheDir()
	_ = filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		if strings.HasPrefix(d.Name(), ".art-") && strings.HasSuffix(d.Name(), ".tmp") {
			return nil
		}
		if fi, sErr := d.Info(); sErr == nil {
			fileCount++
			totalBytes += fi.Size()
		}
		return nil
	})
	m.cacheBytes.Store(totalBytes)
	m.cacheBytesReady.Store(true)
	return fileCount, totalBytes
}

func hasPathTraversalSegment(p string) bool {
	if strings.ContainsRune(p, '\x00') {
		return true
	}
	norm := strings.ReplaceAll(p, "\\", "/")
	for _, seg := range strings.Split(norm, "/") {
		if seg == ".." {
			return true
		}
	}
	return false
}

func detectMagicImageContentType(data []byte) string {
	if len(data) >= 8 && bytes.Equal(data[:8], []byte{0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A}) {
		return "image/png"
	}
	if len(data) >= 12 && string(data[:4]) == "RIFF" && string(data[8:12]) == "WEBP" {
		return "image/webp"
	}
	if len(data) >= 3 && data[0] == 0xFF && data[1] == 0xD8 && data[2] == 0xFF {
		return "image/jpeg"
	}
	return ""
}

func detectArtworkContentType(ext string, data []byte) string {
	if magic := detectMagicImageContentType(data); magic != "" {
		return magic
	}
	switch strings.ToLower(ext) {
	case ".jpg", ".jpeg":
		return "image/jpeg"
	case ".png":
		return "image/png"
	case ".webp":
		return "image/webp"
	}
	if len(data) > 0 {
		return http.DetectContentType(data)
	}
	return "application/octet-stream"
}

func canonicalArtworkExt(contentType string, data []byte, fallbackExt string) string {
	if magic := detectMagicImageContentType(data); magic != "" {
		switch magic {
		case "image/png":
			return ".png"
		case "image/webp":
			return ".webp"
		case "image/jpeg":
			return ".jpg"
		}
	}
	ct := strings.ToLower(strings.TrimSpace(contentType))
	if idx := strings.IndexByte(ct, ';'); idx >= 0 {
		ct = strings.TrimSpace(ct[:idx])
	}
	switch ct {
	case "image/png":
		return ".png"
	case "image/webp":
		return ".webp"
	case "image/jpeg", "image/jpg":
		return ".jpg"
	}
	switch strings.ToLower(strings.TrimSpace(fallbackExt)) {
	case ".png":
		return ".png"
	case ".webp":
		return ".webp"
	case ".jpg", ".jpeg":
		return ".jpg"
	}
	return ".jpg"
}

func computeLocalFileETag(fi os.FileInfo) string {
	return fmt.Sprintf("\"loc-%x-%x\"", fi.Size(), fi.ModTime().UnixNano())
}

func computeCachedTMDBETag(keyHash string, fileSize int64) string {
	prefix := keyHash
	if len(prefix) > 24 {
		prefix = prefix[:24]
	}
	return fmt.Sprintf("\"tmdb-%s-%x\"", prefix, fileSize)
}

func computeCachedRemoteETag(keyHash string, fileSize int64) string {
	prefix := keyHash
	if len(prefix) > 24 {
		prefix = prefix[:24]
	}
	return fmt.Sprintf("\"rem-%s-%x\"", prefix, fileSize)
}

func writeFileAtomically(path string, data []byte) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".art-*.tmp")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Chmod(tmpPath, 0o644); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return err
	}
	cleanup = false
	return nil
}

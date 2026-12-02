package media

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"velabox/internal/config"
	"velabox/internal/transcode"
)

const (
	defaultTMDBImageBase     = "https://image.tmdb.org/t/p"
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
// singleflight-protected LRU disk cache of TMDB images under <DataDir>/media_cache/artwork/.
type ArtworkManager struct {
	cfgMgr       *config.Manager
	customClient *http.Client
	mu           sync.RWMutex
	cacheDir     string
	imageBaseURL string
	maxBytes     int64 // optional explicit override; <=0 uses config Media.ArtworkCacheMaxMB
	pathPolicy   func(path string) bool

	clientMu      sync.Mutex
	cachedClient  *http.Client
	cachedProxy   string
	cachedTimeout int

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
}

// NewArtworkManager constructs an ArtworkManager backed by cfgMgr and an optional custom http.Client.
func NewArtworkManager(cfgMgr *config.Manager, httpClient *http.Client) *ArtworkManager {
	return &ArtworkManager{
		cfgMgr:            cfgMgr,
		customClient:      httpClient,
		imageBaseURL:      defaultTMDBImageBase,
		autoPruneCooldown: defaultAutoPruneCooldown,
		thumbFailTTL:      defaultThumbFailTTL,
	}
}

// SetPathPolicy configures an optional custom path containment predicate for ReadLocal.
// When nil, ReadLocal enforces isSafeMediaPath against cfgMgr (if non-nil) plus CacheDir().
func (m *ArtworkManager) SetPathPolicy(fn func(path string) bool) {
	m.mu.Lock()
	m.pathPolicy = fn
	m.mu.Unlock()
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
}

// SetImageBaseURL overrides the TMDB image CDN base URL (defaults to https://image.tmdb.org/t/p).
func (m *ArtworkManager) SetImageBaseURL(baseURL string) {
	m.mu.Lock()
	baseURL = strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if baseURL == "" {
		baseURL = defaultTMDBImageBase
	}
	m.imageBaseURL = baseURL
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
	u := m.imageBaseURL
	m.mu.RUnlock()
	if u == "" {
		return defaultTMDBImageBase
	}
	return u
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
	if strings.TrimSpace(localPath) != "" {
		d, ct, tag, nm, lErr := m.readLocalConditional(localPath, ifNoneMatch)
		if lErr == nil {
			return d, ct, tag, nm, nil
		}
		if strings.TrimSpace(tmdbPath) == "" {
			return nil, "", "", false, lErr
		}
	}
	if strings.TrimSpace(tmdbPath) == "" {
		return nil, "", "", false, os.ErrNotExist
	}
	return m.fetchTMDBConditional(ctx, tmdbPath, size, ifNoneMatch)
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

func (m *ArtworkManager) readLocalConditional(localPath, ifNoneMatch string) (data []byte, contentType string, etag string, notModified bool, err error) {
	p := strings.TrimSpace(localPath)
	if p == "" {
		return nil, "", "", false, os.ErrNotExist
	}
	// Reject explicit path traversal segments.
	if hasPathTraversalSegment(p) {
		return nil, "", "", false, fmt.Errorf("unsafe local artwork path: %q", localPath)
	}
	clean := filepath.Clean(p)
	ext := strings.ToLower(filepath.Ext(clean))
	if !isSupportedArtworkExt(ext) {
		return nil, "", "", false, fmt.Errorf("unsupported artwork file extension: %s", ext)
	}

	// Enforce symlink containment before opening local artwork.
	if _, lErr := os.Lstat(clean); lErr != nil {
		return nil, "", "", false, lErr
	}
	if !m.isLocalPathAllowed(clean) {
		return nil, "", "", false, fmt.Errorf("forbidden local artwork path: %q", localPath)
	}

	fi, err := os.Stat(clean)
	if err != nil {
		return nil, "", "", false, err
	}
	if !fi.Mode().IsRegular() {
		return nil, "", "", false, fmt.Errorf("artwork path is not a regular file: %s", clean)
	}
	if fi.Size() <= 0 {
		return nil, "", "", false, errors.New("empty artwork file")
	}
	if fi.Size() > maxArtworkBytes {
		return nil, "", "", false, fmt.Errorf("artwork file too large: %d bytes", fi.Size())
	}

	etag = computeLocalFileETag(fi)
	if ifNoneMatch != "" && etagHeaderMatches(ifNoneMatch, etag) {
		return nil, "", etag, true, nil
	}

	f, err := os.Open(clean)
	if err != nil {
		return nil, "", "", false, err
	}
	defer func() { _ = f.Close() }()

	data, err = io.ReadAll(io.LimitReader(f, maxArtworkBytes+1))
	if err != nil {
		return nil, "", "", false, err
	}
	if len(data) == 0 {
		return nil, "", "", false, errors.New("empty artwork file")
	}
	if len(data) > maxArtworkBytes {
		return nil, "", "", false, fmt.Errorf("artwork file exceeds %d bytes", maxArtworkBytes)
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
	if fi, sErr := os.Stat(cacheFile); sErr == nil && fi.Mode().IsRegular() && fi.Size() > 0 && fi.Size() <= maxArtworkBytes {
		touchCacheFileIfStale(cacheFile, fi.ModTime())
		tag := computeCachedTMDBETag(keyHash, fi.Size())
		if ifNoneMatch != "" && etagHeaderMatches(ifNoneMatch, tag) {
			return nil, "", tag, true, nil
		}
		if d, rErr := os.ReadFile(cacheFile); rErr == nil && len(d) > 0 && len(d) <= maxArtworkBytes {
			return d, detectArtworkContentType(ext, d), computeCachedTMDBETag(keyHash, int64(len(d))), false, nil
		}
	}

	sfKey := cleanSize + ":" + cleanPath
	res, err := m.sf.Do(ctx, sfKey, func(workCtx context.Context) (artworkResult, error) {
		// Double-check cache after winning singleflight in case another caller just finished.
		if fi, sErr := os.Stat(cacheFile); sErr == nil && fi.Mode().IsRegular() && fi.Size() > 0 && fi.Size() <= maxArtworkBytes {
			touchCacheFileIfStale(cacheFile, fi.ModTime())
			if d, rErr := os.ReadFile(cacheFile); rErr == nil && len(d) > 0 && len(d) <= maxArtworkBytes {
				return artworkResult{
					data:        d,
					contentType: detectArtworkContentType(ext, d),
					etag:        computeCachedTMDBETag(keyHash, int64(len(d))),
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
		return artworkResult{
			data:        d,
			contentType: ct,
			etag:        computeCachedTMDBETag(keyHash, int64(len(d))),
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
	clean := filepath.Clean(p)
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
	if cfi, cErr := os.Stat(cacheFile); cErr == nil && cfi.Mode().IsRegular() && cfi.Size() > 0 && cfi.Size() <= maxArtworkBytes {
		touchCacheFileIfStale(cacheFile, cfi.ModTime())
		tag := computeCachedVideoThumbETag(keyHash, cfi.Size())
		if ifNoneMatch != "" && etagHeaderMatches(ifNoneMatch, tag) {
			return nil, "", tag, true, nil
		}
		if d, rErr := os.ReadFile(cacheFile); rErr == nil && len(d) > 0 && len(d) <= maxArtworkBytes {
			return d, detectArtworkContentType(".jpg", d), computeCachedVideoThumbETag(keyHash, int64(len(d))), false, nil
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
		if cfi, cErr := os.Stat(cacheFile); cErr == nil && cfi.Mode().IsRegular() && cfi.Size() > 0 && cfi.Size() <= maxArtworkBytes {
			touchCacheFileIfStale(cacheFile, cfi.ModTime())
			if d, rErr := os.ReadFile(cacheFile); rErr == nil && len(d) > 0 && len(d) <= maxArtworkBytes {
				return artworkResult{
					data:        d,
					contentType: detectArtworkContentType(".jpg", d),
					etag:        computeCachedVideoThumbETag(keyHash, int64(len(d))),
				}, nil
			}
		}

		d, eErr := extract(workCtx, clean, seekSec, defaultVideoThumbMaxDim)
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
		return artworkResult{
			data:        d,
			contentType: detectArtworkContentType(".jpg", d),
			etag:        computeCachedVideoThumbETag(keyHash, int64(len(d))),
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
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, targetURL, nil)
	if err != nil {
		return nil, "", err
	}
	req.Header.Set("Accept", "image/*")
	req.Header.Set("User-Agent", "VelaBox-Artwork/1.0")

	resp, err := m.httpClient().Do(req)
	if err != nil {
		return nil, "", err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		return nil, "", fmt.Errorf("tmdb artwork http %d", resp.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxArtworkBytes+1))
	if err != nil {
		return nil, "", err
	}
	if len(data) == 0 {
		return nil, "", errors.New("empty artwork response")
	}
	if len(data) > maxArtworkBytes {
		return nil, "", fmt.Errorf("tmdb artwork exceeds %d bytes", maxArtworkBytes)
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

func (m *ArtworkManager) httpClient() *http.Client {
	if m.customClient != nil {
		return m.customClient
	}
	var proxyStr string
	timeoutSec := 15
	if m.cfgMgr != nil {
		tmdb := m.cfgMgr.ReadOnly().TMDB
		proxyStr = strings.TrimSpace(tmdb.Proxy)
		if tmdb.TimeoutSeconds > 0 {
			timeoutSec = tmdb.TimeoutSeconds
		}
	}

	m.clientMu.Lock()
	defer m.clientMu.Unlock()
	if m.cachedClient != nil && m.cachedProxy == proxyStr && m.cachedTimeout == timeoutSec {
		return m.cachedClient
	}
	if m.cachedClient != nil {
		m.cachedClient.CloseIdleConnections()
	}

	tr := http.DefaultTransport.(*http.Transport).Clone()
	if proxyStr != "" {
		if u, err := url.Parse(proxyStr); err == nil && u.Scheme != "" && u.Host != "" {
			tr.Proxy = http.ProxyURL(u)
		}
	}
	client := &http.Client{
		Transport: tr,
		Timeout:   time.Duration(timeoutSec) * time.Second,
	}
	m.cachedClient = client
	m.cachedProxy = proxyStr
	m.cachedTimeout = timeoutSec
	return client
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

func detectArtworkContentType(ext string, data []byte) string {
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

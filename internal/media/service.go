package media

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"velabox/internal/ai"
	"velabox/internal/bangumi"
	"velabox/internal/config"
	"velabox/internal/douban"
	"velabox/internal/fanart"
	"velabox/internal/model"
	"velabox/internal/qb"
	"velabox/internal/storage"
	"velabox/internal/store"
	"velabox/internal/transcode"
	"velabox/internal/webdav"
)

const (
	mediaTokenSecretCacheKey   = "velabox:media_token_secret"
	mediaTokenSecretTTL        = 10 * 365 * 24 * time.Hour
	defaultStreamTokenTTL      = 24 * time.Hour
	defaultScopeTokenTTL       = 24 * time.Hour
	defaultProgressFlushFreq   = 30 * time.Second
	defaultHydrateWorkers      = 2
	defaultHydrateQueueSize    = 256
	defaultMissingGraceWindow  = 48 * time.Hour
	defaultWebDAVRootsCacheTTL = 5 * time.Second
	maxSubtitleReadBytes       = 16 * 1024 * 1024
)

var (
	// ErrScanAlreadyRunning is returned when a library scan is already in progress.
	ErrScanAlreadyRunning = errors.New("media library scan already running")
	// ErrNoPlayableFiles is returned when a media item has no playable files on disk.
	ErrNoPlayableFiles = errors.New("media item has no playable files")
)

// Service orchestrates the built-in VelaCinema media server: library scanning,
// metadata/NFO hydration, artwork/subtitle/direct/HLS playback serving,
// coalesced watch-progress tracking, active stream accounting, and local catalog queries.
type Service struct {
	cfgMgr    *config.Manager
	store     *store.Store
	tmdb      *ai.TMDBClient
	douban    *douban.Client
	bangumi   *bangumi.Client
	fanart    *fanart.Client
	embyWatch EmbyWatchSource
	transcode *transcode.Manager
	artwork   *ArtworkManager
	subCache  *subtitleCache
	signer    *StreamTokenSigner
	logger    *slog.Logger

	flushMu               sync.Mutex
	progressMu            sync.Mutex
	pendingProgress       map[string]model.MediaWatchState
	inFlightProgress      map[string]model.MediaWatchState
	progressFlushInterval time.Duration

	streamMu      sync.RWMutex
	activeStreams map[string]int

	webdavMu       sync.RWMutex
	webdavRoots    []webdav.Root
	webdavRootsExp time.Time

	readCacheMu      sync.RWMutex
	localHubGen      atomic.Uint64
	hubCache         map[string]cachedMediaHub
	hubFlights       map[string]*mediaHubFlight
	collectionsCache map[string]cachedMediaCollections
	librariesCache   cachedMediaLibraries
	statsCache       map[string]cachedMediaStats

	catalogSnapMu sync.Mutex
	catalogSnap   atomic.Pointer[catalogSnapshot]
	watchSnapMu   sync.Mutex
	watchSnap     atomic.Pointer[watchSnapshot]
	profilesMu    sync.RWMutex
	profilesGen   uint64
	profilesCache []model.MediaProfile

	hubRecMu      sync.Mutex
	hubRecNonce   uint64
	hubLastHeroID map[string]string

	scanMu                 sync.Mutex
	scanStatus             model.MediaScanStatus
	scanRunning            atomic.Bool
	missingGraceWindow     time.Duration
	onScanComplete         func()
	onMediaDeleted         func()
	quickReconcileInterval time.Duration
	watchDebounceQuiet     time.Duration
	watchDebounceMax       time.Duration
	watchActive            atomic.Bool
	watchRefreshCh         chan struct{}

	hydrateMu      sync.Mutex
	hydrateStarted bool
	hydrateCh      chan string
	hydrateQueued  map[string]struct{}

	lifecycleMu sync.Mutex
	started     bool
	closed      bool
	stopCh      chan struct{}
	closeOnce   sync.Once
	bgWG        sync.WaitGroup
	baseCtx     context.Context
	baseCancel  context.CancelFunc
}

// NewService constructs a VelaCinema media Service, ensuring the default profile
// and persistent HMAC stream-token secret are initialized.
func NewService(cfgMgr *config.Manager, st *store.Store, tmdbClient *ai.TMDBClient, transcodeMgr *transcode.Manager) *Service {
	if transcodeMgr == nil && cfgMgr != nil {
		transcodeMgr = transcode.NewManager(cfgMgr)
	}

	if st != nil {
		_, _ = st.EnsureDefaultMediaProfile()
	}

	secret := loadOrInitTokenSecret(st)
	baseCtx, baseCancel := context.WithCancel(context.Background())

	return &Service{
		cfgMgr:                cfgMgr,
		store:                 st,
		tmdb:                  tmdbClient,
		transcode:             transcodeMgr,
		artwork:               NewArtworkManager(cfgMgr, nil),
		subCache:              newSubtitleCache(cfgMgr),
		signer:                NewStreamTokenSigner(secret),
		logger:                slog.Default(),
		pendingProgress:       make(map[string]model.MediaWatchState),
		inFlightProgress:      make(map[string]model.MediaWatchState),
		progressFlushInterval: defaultProgressFlushFreq,
		activeStreams:         make(map[string]int),
		hubCache:              make(map[string]cachedMediaHub),
		hubFlights:            make(map[string]*mediaHubFlight),
		collectionsCache:      make(map[string]cachedMediaCollections),
		statsCache:            make(map[string]cachedMediaStats),
		hubLastHeroID:         make(map[string]string),
		missingGraceWindow:     defaultMissingGraceWindow,
		quickReconcileInterval: defaultQuickReconcileInterval,
		watchDebounceQuiet:     defaultWatchDebounceQuiet,
		watchDebounceMax:       defaultWatchDebounceMax,
		watchRefreshCh:         make(chan struct{}, 1),
		hydrateCh:              make(chan string, defaultHydrateQueueSize),
		hydrateQueued:         make(map[string]struct{}),
		stopCh:                make(chan struct{}),
		baseCtx:               baseCtx,
		baseCancel:            baseCancel,
	}
}

func loadOrInitTokenSecret(st *store.Store) string {
	if st != nil {
		if existing, ok := st.CacheGet(mediaTokenSecretCacheKey); ok && strings.TrimSpace(existing) != "" {
			return strings.TrimSpace(existing)
		}
	}

	raw := make([]byte, 32)
	if _, err := rand.Read(raw); err != nil {
		return ""
	}
	secret := hex.EncodeToString(raw)
	if st != nil {
		_ = st.CacheSet(mediaTokenSecretCacheKey, secret, mediaTokenSecretTTL)
	}
	return secret
}

// Artwork returns the service's ArtworkManager (useful for configuration or testing).
func (s *Service) Artwork() *ArtworkManager {
	if s == nil {
		return nil
	}
	return s.artwork
}

// SetDoubanClient attaches an optional Douban client used as a metadata & Chinese poster fallback.
func (s *Service) SetDoubanClient(c *douban.Client) {
	if s == nil {
		return
	}
	s.douban = c
}

// SetBangumiClient attaches an optional Bangumi client used as an anime metadata & poster fallback.
func (s *Service) SetBangumiClient(c *bangumi.Client) {
	if s == nil {
		return
	}
	s.bangumi = c
}

// SetFanartClient attaches an optional Fanart.tv client used to enrich ClearLogo and high-res artwork.
func (s *Service) SetFanartClient(c *fanart.Client) {
	if s == nil {
		return
	}
	s.fanart = c
}

// Catalog returns a LocalCatalog adapter implementing Emby-free catalog operations.
func (s *Service) Catalog() *LocalCatalog {
	return NewLocalCatalog(s)
}

// SetOnScanComplete registers a callback invoked outside internal locks whenever a library scan finishes.
func (s *Service) SetOnScanComplete(fn func()) {
	if s == nil {
		return
	}
	s.scanMu.Lock()
	s.onScanComplete = fn
	s.scanMu.Unlock()
}

// SetOnMediaDeleted registers an optional callback invoked outside internal locks after media deletion succeeds.
func (s *Service) SetOnMediaDeleted(fn func()) {
	if s == nil {
		return
	}
	s.scanMu.Lock()
	s.onMediaDeleted = fn
	s.scanMu.Unlock()
}

func (s *Service) notifyMediaDeleted() {
	if s == nil {
		return
	}
	s.scanMu.Lock()
	fn := s.onMediaDeleted
	s.scanMu.Unlock()
	if fn != nil {
		fn()
	}
}

// Start launches the background watch-progress flusher and the transcode idle reaper.
func (s *Service) Start(ctx context.Context) {
	if s == nil {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}

	s.lifecycleMu.Lock()
	if s.started || s.closed {
		s.lifecycleMu.Unlock()
		return
	}
	s.started = true
	interval := s.progressFlushInterval
	if interval <= 0 {
		interval = defaultProgressFlushFreq
	}
	reconcileInterval := s.quickReconcileInterval
	s.bgWG.Add(1)
	if reconcileInterval > 0 {
		s.bgWG.Add(1)
	}
	s.lifecycleMu.Unlock()

	if s.transcode != nil {
		s.transcode.Start(ctx)
	}
	s.ensureHydrateWorkersStarted()
	if reconcileInterval > 0 {
		go s.runQuickReconcileLoop(ctx, reconcileInterval)
	}
	s.startFSWatcher(ctx)

	go func() {
		defer s.bgWG.Done()
		ticker := time.NewTicker(interval)
		defer ticker.Stop()

		for {
			select {
			case <-ticker.C:
				if err := s.FlushPendingProgress(); err != nil && s.logger != nil {
					s.logger.Warn("flush media watch progress failed", "err", err)
				}
			case <-ctx.Done():
				_ = s.FlushPendingProgress()
				return
			case <-s.stopCh:
				_ = s.FlushPendingProgress()
				return
			}
		}
	}()
}

// Close flushes all pending watch-progress states, waits for background goroutines,
// and shuts down the transcode manager cleanly.
func (s *Service) Close() error {
	if s == nil {
		return nil
	}
	var firstErr error
	s.closeOnce.Do(func() {
		s.lifecycleMu.Lock()
		s.closed = true
		close(s.stopCh)
		s.lifecycleMu.Unlock()

		if s.baseCancel != nil {
			s.baseCancel()
		}
		s.bgWG.Wait()

		if err := s.FlushPendingProgress(); err != nil {
			firstErr = err
		}
		if s.artwork != nil {
			s.artwork.Close()
		}
		if s.transcode != nil {
			if err := s.transcode.Close(); err != nil && firstErr == nil {
				firstErr = err
			}
		}
	})
	return firstErr
}

// ---------- Active Stream Tracking ----------

func normalizeStreamPath(path string) string {
	p := strings.TrimSpace(path)
	if p == "" {
		return ""
	}
	if abs, err := filepath.Abs(p); err == nil {
		return filepath.Clean(abs)
	}
	return filepath.Clean(p)
}

// AcquireStream increments the active streaming refcount for path.
func (s *Service) AcquireStream(path string) {
	if s == nil {
		return
	}
	p := normalizeStreamPath(path)
	if p == "" {
		return
	}
	s.streamMu.Lock()
	s.activeStreams[p]++
	s.streamMu.Unlock()
}

// ReleaseStream decrements the active streaming refcount for path.
func (s *Service) ReleaseStream(path string) {
	if s == nil {
		return
	}
	p := normalizeStreamPath(path)
	if p == "" {
		return
	}
	s.streamMu.Lock()
	if cur := s.activeStreams[p]; cur <= 1 {
		delete(s.activeStreams, p)
	} else {
		s.activeStreams[p] = cur - 1
	}
	s.streamMu.Unlock()
}

// IsPathActivelyStreaming reports whether path currently has one or more active direct,
// WebDAV, HLS remux, or live fragmented-MP4 remux streams.
func (s *Service) IsPathActivelyStreaming(path string) bool {
	if s == nil {
		return false
	}
	if s.isDirectOrWebDAVStreaming(path) {
		return true
	}
	p := normalizeStreamPath(path)
	if p == "" {
		return false
	}
	return s.transcode != nil && s.transcode.IsSourcePathActive(p)
}

func (s *Service) isDirectOrWebDAVStreaming(path string) bool {
	if s == nil {
		return false
	}
	p := normalizeStreamPath(path)
	if p == "" {
		return false
	}
	s.streamMu.RLock()
	active := s.activeStreams[p] > 0
	if !active {
		if resolved, err := filepath.EvalSymlinks(p); err == nil {
			rp := normalizeStreamPath(resolved)
			if rp != "" && rp != p {
				active = s.activeStreams[rp] > 0
			}
		}
	}
	s.streamMu.RUnlock()
	return active
}

// ActiveStreamCount returns the total number of concurrent active direct/WebDAV streams.
func (s *Service) ActiveStreamCount() int {
	if s == nil {
		return 0
	}
	s.streamMu.RLock()
	total := 0
	for _, n := range s.activeStreams {
		if n > 0 {
			total += n
		}
	}
	s.streamMu.RUnlock()
	return total
}

// ---------- Capabilities, WebDAV Roots, Symlink Security & Tokens ----------

// Capabilities returns current FFmpeg/FFprobe/HW accel, WebDAV, and stream status.
func (s *Service) Capabilities() model.MediaCapabilities {
	var caps model.MediaCapabilities
	if s != nil && s.transcode != nil {
		caps = s.transcode.DetectCapabilities()
	}
	return s.enrichCapabilities(caps)
}

// RefreshCapabilities forces re-probing FFmpeg, FFprobe, and HW accel devices
// and returns enriched WebDAV and active stream capabilities.
func (s *Service) RefreshCapabilities() model.MediaCapabilities {
	var caps model.MediaCapabilities
	if s != nil && s.transcode != nil {
		caps = s.transcode.RefreshCapabilities()
	}
	return s.enrichCapabilities(caps)
}

func (s *Service) enrichCapabilities(caps model.MediaCapabilities) model.MediaCapabilities {
	caps.WebDAVPath = "/webdav/"
	if s != nil {
		caps.ActiveStreams = s.ActiveStreamCount()
		caps.WatchActive = s.watchActive.Load()
		if s.quickReconcileInterval > 0 {
			caps.QuickSyncIntervalSec = int(s.quickReconcileInterval.Seconds())
		}
		if s.cfgMgr != nil {
			cfg := s.cfgMgr.ReadOnly()
			caps.EnableTranscode = cfg.Media.EnableTranscode
			caps.CanDeleteMedia = cfg.Media.Enabled && s.store != nil
			caps.WebDAVEnabled = cfg.Media.Enabled && cfg.Media.WebDAVEnabled
			user := strings.TrimSpace(cfg.Media.WebDAVUsername)
			pass := strings.TrimSpace(cfg.Media.WebDAVPassword)
			apiKey := strings.TrimSpace(cfg.Server.APIKey)
			caps.WebDAVUsername = user
			switch {
			case user != "" || pass != "":
				caps.WebDAVAuthMode = "credentials"
			case apiKey != "" && !cfg.Media.WebDAVAllowAnonymous:
				caps.WebDAVAuthMode = "api_key"
			case cfg.Media.WebDAVAllowAnonymous:
				caps.WebDAVAuthMode = "anonymous"
			default:
				caps.WebDAVAuthMode = "locked"
			}
		} else if s.store != nil {
			caps.CanDeleteMedia = true
		}
	}
	return caps
}

// SessionBelongsToFile reports whether sessionID is an active tracked HLS session belonging to fileID.
func (s *Service) SessionBelongsToFile(sessionID, fileID string) bool {
	if s == nil || s.transcode == nil {
		return false
	}
	return s.transcode.SessionBelongsToFile(sessionID, fileID)
}

// FileBelongsToItem reports whether fileID exists in SQLite and belongs to itemID.
func (s *Service) FileBelongsToItem(fileID, itemID string) bool {
	if s == nil || s.store == nil {
		return false
	}
	fileID = strings.TrimSpace(fileID)
	itemID = strings.TrimSpace(itemID)
	if fileID == "" || itemID == "" {
		return false
	}
	if snap, err := s.getCatalogSnapshot(); err == nil && snap != nil {
		if f, ok := snap.filesByID[fileID]; ok {
			return f.ItemID == itemID
		}
		return false
	}
	mf, err := s.store.GetMediaFileLight(fileID)
	if err != nil || mf == nil {
		return false
	}
	return mf.ItemID == itemID
}

// AddItemToCollection adds itemID to collectionID without rewriting collection artwork or metadata.
func (s *Service) AddItemToCollection(collectionID, itemID string) error {
	if s == nil || s.store == nil {
		return errors.New("media service store unavailable")
	}
	collectionID = strings.TrimSpace(collectionID)
	itemID = strings.TrimSpace(itemID)
	if collectionID == "" || itemID == "" {
		return errors.New("collection id and item id are required")
	}
	if strings.HasPrefix(collectionID, "smart:") {
		return errors.New("cannot modify built-in smart collection")
	}
	col, err := s.store.GetMediaCollectionRaw(collectionID)
	if err != nil {
		return err
	}
	if col.Kind == "smart" {
		return errors.New("cannot modify built-in smart collection")
	}
	return s.store.AddItemToCollection(collectionID, itemID)
}

func (s *Service) invalidateWebDAVRootsCache() {
	if s == nil {
		return
	}
	s.webdavMu.Lock()
	s.webdavRoots = nil
	s.webdavRootsExp = time.Time{}
	s.webdavMu.Unlock()
}

// WebDAVRoots builds clean, deduplicated read-only WebDAV virtual roots for active libraries
// whose directories currently exist on disk (cached in memory for 5 seconds).
func (s *Service) WebDAVRoots() []webdav.Root {
	if s == nil {
		return nil
	}

	now := time.Now()
	s.webdavMu.RLock()
	if !s.webdavRootsExp.IsZero() && now.Before(s.webdavRootsExp) {
		cached := make([]webdav.Root, len(s.webdavRoots))
		copy(cached, s.webdavRoots)
		s.webdavMu.RUnlock()
		return cached
	}
	s.webdavMu.RUnlock()

	var libs []model.MediaLibrary
	if s.store != nil {
		if stored, err := s.store.ListMediaLibraryConfigs(); err == nil && len(stored) > 0 {
			libs = stored
		}
	}
	if len(libs) == 0 {
		libs = s.buildConfiguredLibraries()
	}

	seenDirs := make(map[string]struct{})
	usedNames := make(map[string]int)
	roots := make([]webdav.Root, 0, len(libs))

	for _, lib := range libs {
		if !lib.Enabled {
			continue
		}
		baseName := sanitizeWebDAVRootName(lib.Name)
		if baseName == "" {
			baseName = sanitizeWebDAVRootName(lib.ID)
		}
		if baseName == "" {
			continue
		}

		for _, rawPath := range lib.Paths {
			dir := strings.TrimSpace(rawPath)
			if dir == "" {
				continue
			}
			cleanDir := filepath.Clean(dir)
			if _, dup := seenDirs[cleanDir]; dup {
				continue
			}
			fi, err := os.Stat(cleanDir)
			if err != nil || !fi.IsDir() {
				continue
			}
			seenDirs[cleanDir] = struct{}{}

			name := baseName
			if len(lib.Paths) > 1 {
				if sub := sanitizeWebDAVRootName(filepath.Base(cleanDir)); sub != "" {
					name = sub
				}
			}
			if usedNames[name] > 0 {
				suffix := sanitizeWebDAVRootName(filepath.Base(cleanDir))
				if suffix != "" && suffix != name {
					cand := name + "-" + suffix
					if usedNames[cand] == 0 {
						name = cand
					}
				}
				for usedNames[name] > 0 {
					usedNames[baseName]++
					name = fmt.Sprintf("%s (%d)", baseName, usedNames[baseName])
				}
			}
			usedNames[name]++
			roots = append(roots, webdav.Root{
				Name: name,
				Dir:  cleanDir,
			})
		}
	}

	s.webdavMu.Lock()
	s.webdavRoots = make([]webdav.Root, len(roots))
	copy(s.webdavRoots, roots)
	s.webdavRootsExp = time.Now().Add(defaultWebDAVRootsCacheTTL)
	s.webdavMu.Unlock()
	return roots
}

func cleanAbsPath(p string) string {
	trimmed := strings.TrimSpace(p)
	if trimmed == "" {
		return ""
	}
	if abs, err := filepath.Abs(trimmed); err == nil {
		return filepath.Clean(abs)
	}
	return filepath.Clean(trimmed)
}

func evalSymlinksBestEffort(p string) string {
	clean := cleanAbsPath(p)
	if clean == "" {
		return ""
	}
	if resolved, err := filepath.EvalSymlinks(clean); err == nil {
		return filepath.Clean(resolved)
	}
	var suffix []string
	cur := clean
	for {
		parent := filepath.Dir(cur)
		if parent == cur {
			return clean
		}
		suffix = append(suffix, filepath.Base(cur))
		cur = parent
		if resolved, err := filepath.EvalSymlinks(cur); err == nil {
			parts := make([]string, 0, len(suffix)+1)
			parts = append(parts, resolved)
			for i := len(suffix) - 1; i >= 0; i-- {
				parts = append(parts, suffix[i])
			}
			return filepath.Clean(filepath.Join(parts...))
		}
	}
}

func collectAllowedMediaRoots(cfg *config.Config) []string {
	if cfg == nil {
		return nil
	}
	var raw []string
	add := func(p string) {
		p = strings.TrimSpace(p)
		if p != "" {
			raw = append(raw, p)
		}
	}

	add(cfg.Organizer.MoviePath)
	add(cfg.Organizer.TVPath)
	add(cfg.Organizer.AnimePath)
	add(cfg.Organizer.EducationPath)
	add(cfg.Organizer.UnknownPath)
	for _, sd := range cfg.Organizer.SyncDirs {
		add(sd.SourceDir)
		add(sd.TargetDir)
	}
	for _, cl := range cfg.Media.CustomLibraries {
		for _, p := range cl.Paths {
			add(p)
		}
	}

	mappings := cfg.QBittorrent.PathMappings
	addDownload := func(p string) {
		p = strings.TrimSpace(p)
		if p == "" {
			return
		}
		add(p)
		if len(mappings) > 0 {
			if mapped, err := qb.MapToContainerPath(p, mappings); err == nil && strings.TrimSpace(mapped) != "" {
				add(filepath.FromSlash(mapped))
			}
		}
	}
	addDownload(cfg.Brush.DefaultSavePath)
	addDownload(cfg.QBittorrent.DownloadPlan.Movie.SavePath)
	addDownload(cfg.QBittorrent.DownloadPlan.TV.SavePath)
	addDownload(cfg.QBittorrent.DownloadPlan.Anime.SavePath)
	addDownload(cfg.QBittorrent.DownloadPlan.Brush.SavePath)
	for _, pm := range mappings {
		add(pm.ContainerPath)
		add(pm.SavePath)
	}

	seen := make(map[string]struct{}, len(raw)*2)
	out := make([]string, 0, len(raw)*2)
	appendNorm := func(p string) {
		if p == "" || p == "." || p == string(filepath.Separator) {
			return
		}
		if _, ok := seen[p]; ok {
			return
		}
		seen[p] = struct{}{}
		out = append(out, p)
	}
	for _, p := range raw {
		if c := cleanAbsPath(p); c != "" {
			appendNorm(c)
		}
		if r := evalSymlinksBestEffort(p); r != "" {
			appendNorm(r)
		}
	}
	return out
}

type cachedMediaRootsEntry struct {
	fingerprint      string
	allowedRoots     []string
	dataDirResolved  string
	cacheDirResolved string
	expiresAt        time.Time
}

var (
	mediaRootsCacheMu sync.RWMutex
	mediaRootsCache   cachedMediaRootsEntry
)

const mediaRootsCacheTTL = 5 * time.Second

func mediaRootsConfigFingerprint(cfg *config.Config) string {
	if cfg == nil {
		return ""
	}
	var b strings.Builder
	b.Grow(256)
	writeSep := func(s string) {
		b.WriteString(strings.TrimSpace(s))
		b.WriteByte('|')
	}
	writeSep(cfg.Server.DataDir)
	writeSep(cfg.Organizer.MoviePath)
	writeSep(cfg.Organizer.TVPath)
	writeSep(cfg.Organizer.AnimePath)
	writeSep(cfg.Organizer.EducationPath)
	writeSep(cfg.Organizer.UnknownPath)
	for _, sd := range cfg.Organizer.SyncDirs {
		writeSep(sd.SourceDir)
		writeSep(sd.TargetDir)
	}
	for _, cl := range cfg.Media.CustomLibraries {
		for _, p := range cl.Paths {
			writeSep(p)
		}
	}
	writeSep(cfg.Brush.DefaultSavePath)
	writeSep(cfg.QBittorrent.DownloadPlan.Movie.SavePath)
	writeSep(cfg.QBittorrent.DownloadPlan.TV.SavePath)
	writeSep(cfg.QBittorrent.DownloadPlan.Anime.SavePath)
	writeSep(cfg.QBittorrent.DownloadPlan.Brush.SavePath)
	for _, pm := range cfg.QBittorrent.PathMappings {
		writeSep(pm.ContainerPath)
		writeSep(pm.SavePath)
	}
	return b.String()
}

func resolveAllowedMediaRootsCached(cfg *config.Config) (allowedRoots []string, dataDirResolved, cacheDirResolved string) {
	if cfg == nil {
		return nil, "", ""
	}
	fp := mediaRootsConfigFingerprint(cfg)
	now := time.Now()

	mediaRootsCacheMu.RLock()
	if mediaRootsCache.fingerprint == fp && now.Before(mediaRootsCache.expiresAt) {
		ar := mediaRootsCache.allowedRoots
		dd := mediaRootsCache.dataDirResolved
		cd := mediaRootsCache.cacheDirResolved
		mediaRootsCacheMu.RUnlock()
		return ar, dd, cd
	}
	mediaRootsCacheMu.RUnlock()

	ar := collectAllowedMediaRoots(cfg)
	var dd, cd string
	if rawDD := strings.TrimSpace(cfg.Server.DataDir); rawDD != "" {
		if cand := evalSymlinksBestEffort(rawDD); cand != "" && cand != string(filepath.Separator) {
			dd = cand
			cd = filepath.Join(cand, "media_cache")
		}
	}

	mediaRootsCacheMu.Lock()
	mediaRootsCache = cachedMediaRootsEntry{
		fingerprint:      fp,
		allowedRoots:     ar,
		dataDirResolved:  dd,
		cacheDirResolved: cd,
		expiresAt:        now.Add(mediaRootsCacheTTL),
	}
	mediaRootsCacheMu.Unlock()
	return ar, dd, cd
}

// isSafeMediaPath resolves symlinks and enforces strict path containment:
//   - Rejects empty paths, NUL bytes, traversal ("..") segments, and dangling symlinks.
//   - Unconditionally denies any path inside cfg.Server.DataDir (except <DataDir>/media_cache
//     or an explicitly configured media root strictly nested below DataDir).
//   - Requires symlink targets (and resolved paths) to reside inside configured media,
//     download, sync, or custom library roots.
func isSafeMediaPath(path string, cfg *config.Config) bool {
	trimmed := strings.TrimSpace(path)
	if trimmed == "" || hasPathTraversalSegment(trimmed) {
		return false
	}
	clean := cleanAbsPath(trimmed)
	if clean == "" {
		return false
	}

	resolved, err := filepath.EvalSymlinks(clean)
	if err != nil {
		// Dangling symlinks must always be denied.
		if lfi, lErr := os.Lstat(clean); lErr == nil && lfi.Mode()&os.ModeSymlink != 0 {
			return false
		}
		if !os.IsNotExist(err) {
			return false
		}
		resolved = evalSymlinksBestEffort(clean)
	}
	resolved = filepath.Clean(resolved)

	if cfg == nil {
		return true
	}

	allowedRoots, dataDirResolved, cacheDirResolved := resolveAllowedMediaRootsCached(cfg)

	inCache := cacheDirResolved != "" && isPathUnderDir(cacheDirResolved, resolved)

	// Unconditionally deny DataDir (config, SQLite DB, backups) except <DataDir>/media_cache
	// or an explicitly configured media root strictly deeper than DataDir.
	if !inCache && dataDirResolved != "" && isPathUnderDir(dataDirResolved, resolved) {
		allowedNested := false
		for _, root := range allowedRoots {
			if root != dataDirResolved && isPathUnderDir(dataDirResolved, root) && isPathUnderDir(root, resolved) {
				allowedNested = true
				break
			}
		}
		if !allowedNested {
			return false
		}
	}

	if inCache {
		return true
	}

	if len(allowedRoots) == 0 {
		// No roots configured: deny any symlink escaping its parent directory.
		if lfi, lErr := os.Lstat(clean); lErr == nil && lfi.Mode()&os.ModeSymlink != 0 {
			return false
		}
		return true
	}

	for _, root := range allowedRoots {
		if isPathUnderDir(root, resolved) {
			return true
		}
	}
	return false
}

func (s *Service) checkMediaPathAllowed(path string) (exists bool, allowed bool) {
	trimmed := strings.TrimSpace(path)
	if trimmed == "" || hasPathTraversalSegment(trimmed) {
		return true, false
	}
	if _, err := os.Lstat(trimmed); err != nil {
		if os.IsNotExist(err) {
			return false, false
		}
		return true, false
	}
	var cfg *config.Config
	if s != nil && s.cfgMgr != nil {
		cfg = s.cfgMgr.ReadOnly()
	}
	return true, isSafeMediaPath(trimmed, cfg)
}

func sanitizeWebDAVRootName(raw string) string {
	s := strings.TrimSpace(raw)
	s = strings.ReplaceAll(s, "/", "-")
	s = strings.ReplaceAll(s, "\\", "-")
	s = strings.ReplaceAll(s, "\x00", "")
	s = strings.TrimLeft(s, ".")
	s = strings.TrimSpace(s)
	if s == "" || s == "." || s == ".." {
		return ""
	}
	return s
}

// SignStreamToken issues a 24h signed playback token for (fileID, profileID).
func (s *Service) SignStreamToken(fileID, profileID string) string {
	if s == nil || s.signer == nil {
		return ""
	}
	return s.signer.Sign(strings.TrimSpace(fileID), normalizeProfileID(profileID), defaultStreamTokenTTL)
}

// VerifyStreamToken validates a signed stream token against fileID and returns its profileID.
func (s *Service) VerifyStreamToken(token, fileID string) (string, bool) {
	if s == nil || s.signer == nil {
		return "", false
	}
	return s.signer.Verify(strings.TrimSpace(token), strings.TrimSpace(fileID))
}

// SignScopeToken issues a 24h scoped token (artwork, subtitle, m3u).
func (s *Service) SignScopeToken(scope, id string) string {
	if s == nil || s.signer == nil {
		return ""
	}
	return s.signer.SignScope(strings.TrimSpace(scope), strings.TrimSpace(id), defaultScopeTokenTTL)
}

// VerifyScopeToken validates a scoped token against expected scope and id.
func (s *Service) VerifyScopeToken(token, scope, id string) bool {
	if s == nil || s.signer == nil {
		return false
	}
	return s.signer.VerifyScope(strings.TrimSpace(token), strings.TrimSpace(scope), strings.TrimSpace(id))
}

// ---------- Playback Info & Streaming Handlers ----------

// BuildPlayInfo resolves the playable target (auto-picking Continue Watching / Next Up / S01E01
// when itemID is a series or season), signs playback/subtitle/M3U tokens, evaluates browser
// compatibility, and builds external player deep links.
func (s *Service) BuildPlayInfo(ctx context.Context, itemID, requestedFileID, profileID, baseURL string) (*model.MediaPlayInfo, error) {
	if s == nil || s.store == nil {
		return nil, errors.New("media service store unavailable")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	profileID = normalizeProfileID(profileID)
	itemID = strings.TrimSpace(itemID)
	requestedFileID = strings.TrimSpace(requestedFileID)
	if itemID == "" {
		return nil, errors.New("item id is required")
	}

	item, err := s.store.GetMediaItem(itemID, profileID)
	if err != nil {
		return nil, err
	}

	var preloadedSeriesEps []model.MediaItem

	// Auto-select episode when user clicks Play on a series or season container.
	switch item.ItemType {
	case "series":
		episodes, epErr := s.store.ListSeriesEpisodes(item.ID, profileID)
		if epErr != nil {
			return nil, epErr
		}
		s.overlayPendingWatchStates(profileID, episodes)
		chosen := pickPlayableSeriesEpisode(episodes)
		if chosen == nil {
			return nil, ErrNoPlayableFiles
		}
		preloadedSeriesEps = episodes
		item, err = s.store.GetMediaItem(chosen.ID, profileID)
		if err != nil {
			return nil, err
		}
	case "season":
		episodes, epErr := s.store.ListMediaChildren(item.ID, "episode", profileID)
		if epErr != nil {
			return nil, epErr
		}
		s.overlayPendingWatchStates(profileID, episodes)
		chosen := pickPlayableSeriesEpisode(episodes)
		if chosen == nil {
			return nil, ErrNoPlayableFiles
		}
		item, err = s.store.GetMediaItem(chosen.ID, profileID)
		if err != nil {
			return nil, err
		}
	}

	return s.buildPlayInfoForLoadedItem(item, preloadedSeriesEps, requestedFileID, profileID, baseURL)
}

func (s *Service) buildPlayInfoForLoadedItem(
	item *model.MediaItem,
	preloadedSeriesEps []model.MediaItem,
	requestedFileID, profileID, baseURL string,
) (*model.MediaPlayInfo, error) {
	if item == nil {
		return nil, sql.ErrNoRows
	}
	profileID = normalizeProfileID(profileID)
	requestedFileID = strings.TrimSpace(requestedFileID)

	s.overlayPendingWatchState(profileID, item)

	item.Files = s.filterLiveFilesOnAccess(item.Files)
	if len(item.Files) == 0 {
		return nil, ErrNoPlayableFiles
	}

	// Choose active file version.
	selected := item.Files[0]
	if requestedFileID != "" {
		for _, f := range item.Files {
			if f.ID == requestedFileID {
				selected = f
				break
			}
		}
	} else if item.WatchState != nil && strings.TrimSpace(item.WatchState.FileID) != "" {
		for _, f := range item.Files {
			if f.ID == item.WatchState.FileID {
				selected = f
				break
			}
		}
	}

	// Collect subtitles for the selected file.
	subs := make([]model.MediaSubtitle, 0, len(item.Subtitles))
	for _, sub := range item.Subtitles {
		if sub.FileID == selected.ID {
			subs = append(subs, sub)
		}
	}
	if len(subs) == 0 && len(item.Files) == 1 && len(item.Subtitles) > 0 {
		subs = append(subs, item.Subtitles...)
	}

	// Load next episode in series when playing an episode (reusing preloaded episodes when provided).
	var nextEp *model.MediaItem
	if item.ItemType == "episode" && item.SeriesID != "" {
		if preloadedSeriesEps != nil {
			nextEp = findNextEpisodeAfter(preloadedSeriesEps, item.ID, item.SeasonNumber, item.EpisodeNumber)
		} else if eps, epErr := s.store.ListSeriesEpisodes(item.SeriesID, profileID); epErr == nil {
			s.overlayPendingWatchStates(profileID, eps)
			nextEp = findNextEpisodeAfter(eps, item.ID, item.SeasonNumber, item.EpisodeNumber)
		}
	}

	// Sign 24h playback and scoped tokens.
	streamToken := s.SignStreamToken(selected.ID, profileID)
	m3uToken := s.SignScopeToken("m3u", item.ID)

	caps := s.Capabilities()
	enableTranscode := true
	if s.cfgMgr != nil {
		enableTranscode = s.cfgMgr.ReadOnly().Media.EnableTranscode
	}
	ffmpegReady := caps.FFmpegAvailable && enableTranscode
	hint, note, canRemux := EvaluateBrowserPlayback(selected, ffmpegReady)

	directPath := fmt.Sprintf("/api/v1/media/stream/%s?token=%s", url.PathEscape(selected.ID), url.QueryEscape(streamToken))
	directURL := resolvePlaybackURL(baseURL, directPath)

	var directRemuxURL string
	var hlsURL string
	if canRemux && ffmpegReady {
		remuxPath := fmt.Sprintf("/api/v1/media/remux/%s.mp4?token=%s", url.PathEscape(selected.ID), url.QueryEscape(streamToken))
		directRemuxURL = resolvePlaybackURL(baseURL, remuxPath)
		hlsPath := fmt.Sprintf("/api/v1/media/hls/%s/index.m3u8?token=%s", url.PathEscape(selected.ID), url.QueryEscape(streamToken))
		hlsURL = resolvePlaybackURL(baseURL, hlsPath)
	}

	m3uPath := fmt.Sprintf("/api/v1/media/items/%s/playlist.m3u?file_id=%s&profile_id=%s&token=%s",
		url.PathEscape(item.ID), url.QueryEscape(selected.ID), url.QueryEscape(profileID), url.QueryEscape(m3uToken))
	m3uURL := resolvePlaybackURL(baseURL, m3uPath)

	cbPath := fmt.Sprintf("/api/v1/media/callback?item_id=%s&file_id=%s&profile_id=%s&token=%s",
		url.PathEscape(item.ID), url.QueryEscape(selected.ID), url.QueryEscape(profileID), url.QueryEscape(streamToken))
	callbackURL := resolvePlaybackURL(baseURL, cbPath)

	var primarySubURL string
	if primarySub := pickPrimaryExternalSubtitle(subs); primarySub != nil {
		subToken := s.SignScopeToken("subtitle", primarySub.ID)
		subPath := fmt.Sprintf("/api/v1/media/subtitles/%s/raw?token=%s",
			url.PathEscape(primarySub.ID), url.QueryEscape(subToken))
		primarySubURL = resolvePlaybackURL(baseURL, subPath)
	}

	var posSec int64
	if item.WatchState != nil && !item.WatchState.Watched && item.WatchState.PositionMS > 0 {
		posSec = item.WatchState.PositionMS / 1000
	}

	var queueURL string
	if item.ItemType == "episode" && strings.TrimSpace(item.SeriesID) != "" {
		queueToken := s.SignScopeToken("velaplay_queue", url.QueryEscape(item.ID)+"/"+url.QueryEscape(profileID))
		queuePath := fmt.Sprintf("/api/velaplay/queue?item_id=%s&profile_id=%s&token=%s",
			url.QueryEscape(item.ID), url.QueryEscape(profileID), url.QueryEscape(queueToken))
		queueURL = resolvePlaybackURL(baseURL, queuePath)
	}

	displayTitle := formatPlaybackDisplayTitle(item)
	extPlayers := BuildExternalPlayerLinksWithQueue(baseURL, selected, displayTitle, posSec, directURL, primarySubURL, callbackURL, queueURL)

	filesCopy := make([]model.MediaFile, len(item.Files))
	copy(filesCopy, item.Files)

	return &model.MediaPlayInfo{
		Item:              *item,
		SelectedFile:      selected,
		Files:             filesCopy,
		Subtitles:         subs,
		Markers:           item.Markers,
		WatchState:        item.WatchState,
		NextEpisode:       nextEp,
		DirectPlayURL:     directURL,
		DirectRemuxURL:    directRemuxURL,
		HLSRemuxURL:       hlsURL,
		M3UURL:            m3uURL,
		StreamToken:       streamToken,
		BrowserDirectHint: hint,
		BrowserDirectNote: note,
		CanRemux:          canRemux,
		ExternalPlayers:   extPlayers,
		CallbackURL:       callbackURL,
		QueueURL:          queueURL,
	}, nil
}

// BuildVelaPlayQueue builds an ordered series episode queue with signed playback, subtitle,
// artwork, and progress-callback URLs so VelaPlay can auto-play next episodes and sync watch
// state back to VelaBox when launched via velaplay:// deep links.
func (s *Service) BuildVelaPlayQueue(ctx context.Context, itemID, profileID, baseURL string) (*model.VelaPlayQueueResponse, error) {
	if s == nil || s.store == nil {
		return nil, errors.New("media service store unavailable")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	profileID = normalizeProfileID(profileID)
	itemID = strings.TrimSpace(itemID)
	if itemID == "" {
		return nil, errors.New("item id is required")
	}

	item, err := s.store.GetMediaItem(itemID, profileID)
	if err != nil {
		return nil, err
	}
	s.overlayPendingWatchState(profileID, item)

	var (
		seriesID    string
		seriesTitle string
		episodes    []model.MediaItem
	)
	switch item.ItemType {
	case "series":
		seriesID = item.ID
		seriesTitle = item.Title
		eps, eErr := s.store.ListSeriesEpisodes(item.ID, profileID)
		if eErr != nil {
			return nil, eErr
		}
		s.overlayPendingWatchStates(profileID, eps)
		episodes = eps
		if chosen := pickPlayableSeriesEpisode(episodes); chosen != nil {
			itemID = chosen.ID
		}
	case "season":
		seriesID = item.SeriesID
		seriesTitle = item.SeriesTitle
		if seriesID == "" {
			seriesID = item.ID
		}
		eps, eErr := s.store.ListMediaChildren(item.ID, "episode", profileID)
		if eErr != nil {
			return nil, eErr
		}
		s.overlayPendingWatchStates(profileID, eps)
		episodes = eps
		if chosen := pickPlayableSeriesEpisode(episodes); chosen != nil {
			itemID = chosen.ID
		}
	case "episode":
		seriesID = strings.TrimSpace(item.SeriesID)
		seriesTitle = strings.TrimSpace(item.SeriesTitle)
		if seriesID != "" {
			if eps, eErr := s.store.ListSeriesEpisodes(seriesID, profileID); eErr == nil && len(eps) > 0 {
				s.overlayPendingWatchStates(profileID, eps)
				episodes = eps
			}
		}
		if len(episodes) == 0 {
			episodes = []model.MediaItem{*item}
		}
	default:
		episodes = []model.MediaItem{*item}
	}

	if seriesTitle == "" && len(episodes) > 0 {
		seriesTitle = strings.TrimSpace(episodes[0].SeriesTitle)
	}

	const maxQueueItems = 500
	if len(episodes) > maxQueueItems {
		curIdx := -1
		for i := range episodes {
			if episodes[i].ID == itemID {
				curIdx = i
				break
			}
		}
		start := 0
		if curIdx >= 0 {
			start = curIdx - maxQueueItems/2
			if start < 0 {
				start = 0
			}
		}
		end := start + maxQueueItems
		if end > len(episodes) {
			end = len(episodes)
			start = end - maxQueueItems
			if start < 0 {
				start = 0
			}
		}
		episodes = episodes[start:end]
	}

	// Pre-resolve active files from in-memory CatalogSnapshot (or single batch SQL fallback)
	// and preload all subtitles in ONE batch IN (...) query instead of up to 1,000 N+1 queries.
	snap, _ := s.getCatalogSnapshot()
	selectedFiles := make([]model.MediaFile, len(episodes))
	hasSelected := make([]bool, len(episodes))
	var missingFileItemIDs []string
	for i := range episodes {
		ep := episodes[i]
		if len(ep.Files) > 0 {
			selectedFiles[i] = pickEpisodeFile(ep.Files, ep.WatchState)
			hasSelected[i] = true
			continue
		}
		if snap != nil {
			if sfiles := snap.filesByItem[ep.ID]; len(sfiles) > 0 {
				mfiles := make([]model.MediaFile, len(sfiles))
				for k, sf := range sfiles {
					mfiles[k] = snap.toModelFile(sf)
				}
				selectedFiles[i] = pickEpisodeFile(mfiles, ep.WatchState)
				hasSelected[i] = true
				continue
			}
		}
		missingFileItemIDs = append(missingFileItemIDs, ep.ID)
	}
	if len(missingFileItemIDs) > 0 {
		if batchFiles, fErr := s.store.ListMediaFilesLightByItemIDs(missingFileItemIDs); fErr == nil {
			for i := range episodes {
				if hasSelected[i] {
					continue
				}
				if fl := batchFiles[episodes[i].ID]; len(fl) > 0 {
					selectedFiles[i] = pickEpisodeFile(fl, episodes[i].WatchState)
					hasSelected[i] = true
				}
			}
		}
	}

	var subFileIDs []string
	for i := range episodes {
		if hasSelected[i] && len(episodes[i].Subtitles) == 0 {
			subFileIDs = append(subFileIDs, selectedFiles[i].ID)
		}
	}
	var subsByFile map[string][]model.MediaSubtitle
	if len(subFileIDs) > 0 {
		subsByFile, _ = s.store.ListMediaSubtitlesByFileIDs(subFileIDs)
	}

	queueItems := make([]model.VelaPlayQueueItem, 0, len(episodes))
	for i := range episodes {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if !hasSelected[i] {
			continue
		}
		ep := episodes[i]
		selected := selectedFiles[i]
		subs := ep.Subtitles
		if len(subs) == 0 && subsByFile != nil {
			subs = subsByFile[selected.ID]
		}

		streamToken := s.SignStreamToken(selected.ID, profileID)
		directPath := fmt.Sprintf("/api/v1/media/stream/%s?token=%s", url.PathEscape(selected.ID), url.QueryEscape(streamToken))
		directURL := resolvePlaybackURL(baseURL, directPath)

		cbPath := fmt.Sprintf("/api/v1/media/callback?item_id=%s&file_id=%s&profile_id=%s&token=%s",
			url.QueryEscape(ep.ID), url.QueryEscape(selected.ID), url.QueryEscape(profileID), url.QueryEscape(streamToken))
		callbackURL := resolvePlaybackURL(baseURL, cbPath)

		var primarySubURL string
		if primarySub := pickPrimaryExternalSubtitle(subs); primarySub != nil {
			subToken := s.SignScopeToken("subtitle", primarySub.ID)
			subPath := fmt.Sprintf("/api/v1/media/subtitles/%s/raw?token=%s",
				url.PathEscape(primarySub.ID), url.QueryEscape(subToken))
			primarySubURL = resolvePlaybackURL(baseURL, subPath)
		}

		var artURL string
		artKind := "poster"
		if ep.ItemType == "episode" {
			artKind = "still"
		}
		if ep.ID != "" && (ep.StillPath != "" || ep.PosterPath != "" || ep.BackdropPath != "" || selected.ID != "") {
			artToken := s.SignScopeToken("artwork", ep.ID)
			artPath := fmt.Sprintf("/api/v1/media/artwork/%s/%s?size=w500&token=%s",
				url.PathEscape(ep.ID), artKind, url.QueryEscape(artToken))
			artURL = resolvePlaybackURL(baseURL, artPath)
		}

		durMS := selected.DurationMS
		if durMS <= 0 {
			durMS = ep.RuntimeMS
		}
		var posSec int64
		var watched bool
		if ep.WatchState != nil {
			watched = ep.WatchState.Watched
			if !watched && ep.WatchState.PositionMS > 0 {
				posSec = ep.WatchState.PositionMS / 1000
			}
		}

		queueItems = append(queueItems, model.VelaPlayQueueItem{
			ItemID:        ep.ID,
			FileID:        selected.ID,
			SeriesID:      ep.SeriesID,
			SeriesTitle:   ep.SeriesTitle,
			Title:         formatPlaybackDisplayTitle(&ep),
			SeasonNumber:  ep.SeasonNumber,
			EpisodeNumber: ep.EpisodeNumber,
			DurationMS:    durMS,
			PositionSec:   posSec,
			Watched:       watched,
			DirectPlayURL: directURL,
			SubtitleURL:   primarySubURL,
			CallbackURL:   callbackURL,
			ArtworkURL:    artURL,
		})
	}

	if len(queueItems) == 0 {
		return nil, ErrNoPlayableFiles
	}

	return &model.VelaPlayQueueResponse{
		SeriesID:      seriesID,
		SeriesTitle:   seriesTitle,
		CurrentItemID: itemID,
		ProfileID:     profileID,
		Items:         queueItems,
	}, nil
}

func pickEpisodeFile(files []model.MediaFile, ws *model.MediaWatchState) model.MediaFile {
	selected := files[0]
	if ws != nil && strings.TrimSpace(ws.FileID) != "" {
		for _, f := range files {
			if f.ID == ws.FileID {
				return f
			}
		}
	}
	return selected
}

func formatPlaybackDisplayTitle(item *model.MediaItem) string {
	if item == nil {
		return ""
	}
	if item.ItemType == "episode" && strings.TrimSpace(item.SeriesTitle) != "" {
		code := fmt.Sprintf("S%02dE%02d", item.SeasonNumber, item.EpisodeNumber)
		if t := strings.TrimSpace(item.Title); t != "" && !strings.EqualFold(t, code) {
			return fmt.Sprintf("%s %s - %s", strings.TrimSpace(item.SeriesTitle), code, t)
		}
		return fmt.Sprintf("%s %s", strings.TrimSpace(item.SeriesTitle), code)
	}
	return strings.TrimSpace(item.Title)
}

func pickPrimaryExternalSubtitle(subs []model.MediaSubtitle) *model.MediaSubtitle {
	var best *model.MediaSubtitle
	bestScore := -1
	for i := range subs {
		sub := &subs[i]
		if sub.Source != "external" || strings.TrimSpace(sub.Path) == "" {
			continue
		}
		score := 10
		if sub.IsDefault {
			score += 100
		}
		switch strings.ToLower(sub.Language) {
		case "zh-hans":
			score += 50
		case "zh":
			score += 45
		case "zh-hant":
			score += 40
		case "en":
			score += 20
		}
		// Prefer text subtitle formats over bitmap formats for broad player support.
		switch strings.ToLower(sub.Format) {
		case "srt", "ass", "ssa", "vtt":
			score += 10
		}
		if score > bestScore {
			bestScore = score
			best = sub
		}
	}
	return best
}

func episodesSliceIsEnriched(episodes []model.MediaItem) bool {
	for i := range episodes {
		if episodes[i].VersionCount > 0 || len(episodes[i].Files) > 0 {
			return true
		}
	}
	return false
}

func episodeIsPlayable(ep *model.MediaItem, enriched bool) bool {
	if ep == nil {
		return false
	}
	if !enriched {
		return true
	}
	return ep.VersionCount > 0 || len(ep.Files) > 0
}

func pickPlayableSeriesEpisode(episodes []model.MediaItem) *model.MediaItem {
	if len(episodes) == 0 {
		return nil
	}
	enriched := episodesSliceIsEnriched(episodes)

	// 1. Continue Watching: most recently watched in-progress episode.
	var resume *model.MediaItem
	var resumeTime time.Time
	for i := range episodes {
		ep := &episodes[i]
		if !episodeIsPlayable(ep, enriched) {
			continue
		}
		if ep.WatchState == nil || ep.WatchState.Watched || ep.WatchState.PositionMS <= 0 {
			continue
		}
		t := ep.WatchState.UpdatedAt
		if ep.WatchState.LastWatchedAt != nil && !ep.WatchState.LastWatchedAt.IsZero() {
			t = *ep.WatchState.LastWatchedAt
		}
		if resume == nil || t.After(resumeTime) {
			resume = ep
			resumeTime = t
		}
	}
	if resume != nil {
		cp := *resume
		return &cp
	}

	// 2. Next Up: first unwatched regular episode after the highest watched regular episode.
	maxWatchedSE := -1
	for i := range episodes {
		ep := &episodes[i]
		if ep.SeasonNumber <= 0 {
			continue
		}
		if ep.WatchState != nil && ep.WatchState.Watched {
			se := ep.SeasonNumber*100000 + ep.EpisodeNumber
			if se > maxWatchedSE {
				maxWatchedSE = se
			}
		}
	}
	if maxWatchedSE >= 0 {
		for i := range episodes {
			ep := &episodes[i]
			if !episodeIsPlayable(ep, enriched) || ep.SeasonNumber <= 0 {
				continue
			}
			se := ep.SeasonNumber*100000 + ep.EpisodeNumber
			if se > maxWatchedSE && (ep.WatchState == nil || !ep.WatchState.Watched) {
				cp := *ep
				return &cp
			}
		}
	}

	// 3. First unwatched regular episode (S01E01 etc.).
	for i := range episodes {
		ep := &episodes[i]
		if episodeIsPlayable(ep, enriched) && ep.SeasonNumber > 0 && (ep.WatchState == nil || !ep.WatchState.Watched) {
			cp := *ep
			return &cp
		}
	}

	// 4. First regular episode (e.g. series fully watched -> restart from S01E01).
	for i := range episodes {
		ep := &episodes[i]
		if episodeIsPlayable(ep, enriched) && ep.SeasonNumber > 0 {
			cp := *ep
			return &cp
		}
	}

	// 5. Fallback to first playable episode (e.g. Specials only).
	for i := range episodes {
		ep := &episodes[i]
		if episodeIsPlayable(ep, enriched) {
			cp := *ep
			return &cp
		}
	}
	cp := episodes[0]
	return &cp
}

func findNextEpisodeAfter(episodes []model.MediaItem, currentID string, seasonNum, epNum int) *model.MediaItem {
	if len(episodes) == 0 {
		return nil
	}
	enriched := episodesSliceIsEnriched(episodes)
	currentID = strings.TrimSpace(currentID)
	curSE := seasonNum*100000 + epNum

	// Primary match: next playable episode with strictly greater (season, episode) key.
	if seasonNum > 0 || epNum > 0 {
		for i := range episodes {
			ep := &episodes[i]
			if currentID != "" && ep.ID == currentID {
				continue
			}
			if !episodeIsPlayable(ep, enriched) {
				continue
			}
			if seasonNum > 0 && ep.SeasonNumber <= 0 {
				continue
			}
			if ep.SeasonNumber*100000+ep.EpisodeNumber > curSE {
				cp := *ep
				return &cp
			}
		}
	}

	// Fallback for unnumbered episodes (S00E00) or same-(season, episode) multi-part splits:
	// walk forward from currentID in the pre-sorted episode list.
	if currentID != "" {
		foundCur := false
		for i := range episodes {
			ep := &episodes[i]
			if !foundCur {
				if ep.ID == currentID {
					foundCur = true
				}
				continue
			}
			if !episodeIsPlayable(ep, enriched) {
				continue
			}
			if seasonNum > 0 && ep.SeasonNumber <= 0 {
				continue
			}
			cp := *ep
			return &cp
		}
	}
	return nil
}

func (s *Service) lookupMediaFileLight(fileID string) (*model.MediaFile, error) {
	if snap, err := s.getCatalogSnapshot(); err == nil && snap != nil {
		if sf, ok := snap.filesByID[fileID]; ok {
			mf := snap.toModelFile(sf)
			return &mf, nil
		}
	}
	return s.store.GetMediaFileLight(fileID)
}

// ServeDirectStream streams a media file directly with HTTP Range (206 Partial Content),
// zero write deadline, and active stream reference counting.
func (s *Service) ServeDirectStream(w http.ResponseWriter, r *http.Request, fileID string) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
		return
	}
	if s == nil || s.store == nil {
		http.Error(w, "Media Service Unavailable", http.StatusServiceUnavailable)
		return
	}

	mf, err := s.lookupMediaFileLight(fileID)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			http.NotFound(w, r)
			return
		}
		http.Error(w, "Failed to look up media file", http.StatusInternalServerError)
		return
	}

	exists, allowed := s.checkMediaPathAllowed(mf.Path)
	if !exists {
		s.reconcileMissingFileOnAccess(*mf)
		http.NotFound(w, r)
		return
	}
	if !allowed {
		http.Error(w, "Forbidden media path", http.StatusForbidden)
		return
	}

	f, err := os.Open(mf.Path)
	if err != nil {
		if os.IsNotExist(err) {
			s.reconcileMissingFileOnAccess(*mf)
			http.NotFound(w, r)
			return
		}
		http.Error(w, "Failed to open media file", http.StatusInternalServerError)
		return
	}
	defer func() { _ = f.Close() }()

	fi, err := f.Stat()
	if err != nil || !fi.Mode().IsRegular() {
		http.NotFound(w, r)
		return
	}

	rc := http.NewResponseController(w)
	_ = rc.SetWriteDeadline(time.Time{})

	s.AcquireStream(mf.Path)
	defer s.ReleaseStream(mf.Path)

	base := filepath.Base(mf.Path)
	w.Header().Set("Content-Type", videoContentType(base))
	if disp := mime.FormatMediaType("inline", map[string]string{"filename": base}); disp != "" {
		w.Header().Set("Content-Disposition", disp)
	} else {
		w.Header().Set("Content-Disposition", "inline")
	}
	http.ServeContent(w, r, base, fi.ModTime(), f)
}

func videoContentType(filename string) string {
	switch strings.ToLower(filepath.Ext(filename)) {
	case ".mp4", ".m4v":
		return "video/mp4"
	case ".mkv":
		return "video/x-matroska"
	case ".webm":
		return "video/webm"
	case ".mov":
		return "video/quicktime"
	case ".ts", ".m2ts":
		return "video/mp2t"
	case ".avi":
		return "video/x-msvideo"
	case ".flv":
		return "video/x-flv"
	case ".wmv":
		return "video/x-ms-wmv"
	case ".rmvb":
		return "application/vnd.rn-realmedia-vbr"
	default:
		if ct := mime.TypeByExtension(strings.ToLower(filepath.Ext(filename))); ct != "" {
			return ct
		}
		return "application/octet-stream"
	}
}

type headerTrackResponseWriter struct {
	w           http.ResponseWriter
	wroteHeader bool
}

func (h *headerTrackResponseWriter) Header() http.Header {
	return h.w.Header()
}

func (h *headerTrackResponseWriter) WriteHeader(code int) {
	h.wroteHeader = true
	h.w.WriteHeader(code)
}

func (h *headerTrackResponseWriter) Write(p []byte) (int, error) {
	h.wroteHeader = true
	return h.w.Write(p)
}

func (h *headerTrackResponseWriter) Flush() {
	if f, ok := h.w.(http.Flusher); ok {
		f.Flush()
	}
}

func (h *headerTrackResponseWriter) Unwrap() http.ResponseWriter {
	return h.w
}

// ServeRemuxStream streams a live piped fragmented-MP4 remux (video stream copy + AAC stereo)
// for cross-browser playback (Chrome/Firefox/Edge/Safari) with zero temporary segment disk I/O.
func (s *Service) ServeRemuxStream(w http.ResponseWriter, r *http.Request, fileID string, audioIndex int, startSec float64) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
		return
	}
	if s == nil || s.store == nil || s.transcode == nil {
		http.Error(w, "Transcode Unavailable", http.StatusServiceUnavailable)
		return
	}

	mf, err := s.lookupMediaFileLight(fileID)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			http.NotFound(w, r)
			return
		}
		http.Error(w, "Failed to look up media file", http.StatusInternalServerError)
		return
	}

	exists, allowed := s.checkMediaPathAllowed(mf.Path)
	if !exists {
		s.reconcileMissingFileOnAccess(*mf)
		http.NotFound(w, r)
		return
	}
	if !allowed {
		http.Error(w, "Forbidden media path", http.StatusForbidden)
		return
	}

	tw := &headerTrackResponseWriter{w: w}
	if err := s.transcode.ServeRemuxStreamForFile(tw, r, mf.ID, mf.Path, audioIndex, startSec); err != nil && !tw.wroteHeader {
		switch {
		case errors.Is(err, transcode.ErrTranscodeUnavailable), errors.Is(err, transcode.ErrManagerClosed):
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
		case errors.Is(err, transcode.ErrTooManySessions):
			http.Error(w, err.Error(), http.StatusTooManyRequests)
		case errors.Is(err, os.ErrNotExist):
			s.reconcileMissingFileOnAccess(*mf)
			http.NotFound(w, r)
		case errors.Is(err, context.Canceled):
			return
		default:
			http.Error(w, "Failed to start remux stream: "+err.Error(), http.StatusInternalServerError)
		}
	}
}

// ServeHLSPlaylist ensures an HLS Remux session for fileID and serves index.m3u8
// with segment URIs rewritten to `session/<sid>/<seg>?token=<sessionScopedToken>`.
func (s *Service) ServeHLSPlaylist(w http.ResponseWriter, r *http.Request, fileID string, audioIndex int, token string) {
	_ = token // Always mint a session-scoped token for HLS segments instead of reusing broader tokens.
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
		return
	}
	if s == nil || s.store == nil || s.transcode == nil {
		http.Error(w, "Transcode Unavailable", http.StatusServiceUnavailable)
		return
	}

	mf, err := s.lookupMediaFileLight(fileID)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			http.NotFound(w, r)
			return
		}
		http.Error(w, "Failed to look up media file", http.StatusInternalServerError)
		return
	}

	exists, allowed := s.checkMediaPathAllowed(mf.Path)
	if !exists {
		s.reconcileMissingFileOnAccess(*mf)
		http.NotFound(w, r)
		return
	}
	if !allowed {
		http.Error(w, "Forbidden media path", http.StatusForbidden)
		return
	}

	var startSec float64
	if rawStart := strings.TrimSpace(r.URL.Query().Get("start")); rawStart != "" {
		if v, pErr := strconv.ParseFloat(rawStart, 64); pErr == nil && v > 0 {
			startSec = v
		}
	}

	sid, playlistPath, err := s.transcode.EnsureHLSSession(r.Context(), mf.ID, mf.Path, audioIndex, startSec)
	if err != nil {
		switch {
		case errors.Is(err, transcode.ErrTranscodeUnavailable):
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
		case errors.Is(err, transcode.ErrTooManySessions):
			http.Error(w, err.Error(), http.StatusTooManyRequests)
		case errors.Is(err, context.Canceled):
			return
		default:
			http.Error(w, "Failed to start HLS session: "+err.Error(), http.StatusInternalServerError)
		}
		return
	}

	rawPlaylist, err := os.ReadFile(playlistPath)
	if err != nil {
		if os.IsNotExist(err) {
			http.NotFound(w, r)
			return
		}
		http.Error(w, "Failed to read HLS playlist", http.StatusInternalServerError)
		return
	}

	segToken := s.SignScopeToken("hls", sid)
	rewritten := rewriteHLSPlaylistSegments(string(rawPlaylist), sid, segToken)
	w.Header().Set("Content-Type", "application/vnd.apple.mpegurl")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Content-Length", strconv.Itoa(len(rewritten)))
	w.WriteHeader(http.StatusOK)
	if r.Method != http.MethodHead {
		_, _ = io.WriteString(w, rewritten)
	}
}

func rewriteHLSPlaylistSegments(playlist, sessionID, token string) string {
	lines := strings.Split(strings.ReplaceAll(playlist, "\r\n", "\n"), "\n")
	var out strings.Builder
	out.Grow(len(playlist) + len(lines)*48)

	escapedSID := url.PathEscape(sessionID)
	tokenSuffix := ""
	if token != "" {
		tokenSuffix = "?token=" + url.QueryEscape(token)
	}

	for i, rawLine := range lines {
		line := strings.TrimSpace(rawLine)
		if line != "" && !strings.HasPrefix(line, "#") &&
			!strings.Contains(line, "://") && !strings.HasPrefix(line, "/") {
			// Strip any prior query string and route via session/<sid>/<segment>?token=<token>.
			segName := line
			if qIdx := strings.IndexByte(segName, '?'); qIdx >= 0 {
				segName = segName[:qIdx]
			}
			out.WriteString("session/")
			out.WriteString(escapedSID)
			out.WriteByte('/')
			out.WriteString(url.PathEscape(filepath.Base(segName)))
			out.WriteString(tokenSuffix)
		} else {
			out.WriteString(rawLine)
		}
		if i < len(lines)-1 {
			out.WriteByte('\n')
		}
	}
	return out.String()
}

// ServeHLSSegment serves a generated HLS segment or session playlist via the transcode manager.
func (s *Service) ServeHLSSegment(w http.ResponseWriter, r *http.Request, sessionID, filename string) {
	if s == nil || s.transcode == nil {
		http.Error(w, "Transcode Unavailable", http.StatusServiceUnavailable)
		return
	}
	s.transcode.ServeHLSFile(w, r, sessionID, filename)
}

// ServeSubtitleVTT converts an external subtitle file (SRT/ASS/SSA/VTT) or extracts an
// embedded text subtitle stream via FFmpeg to UTF-8 WebVTT with optional millisecond timing offset.
func (s *Service) ServeSubtitleVTT(w http.ResponseWriter, r *http.Request, subID string, offsetMS int64) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
		return
	}
	if s == nil || s.store == nil {
		http.Error(w, "Media Service Unavailable", http.StatusServiceUnavailable)
		return
	}

	sub, err := s.store.GetMediaSubtitle(subID)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			http.NotFound(w, r)
			return
		}
		http.Error(w, "Failed to look up subtitle", http.StatusInternalServerError)
		return
	}

	ifNoneMatch := r.Header.Get("If-None-Match")

	switch sub.Source {
	case "embedded":
		fmtNorm := strings.TrimSpace(sub.Format)
		if isBitmapSubtitleFormat(fmtNorm) || !isExtractableTextSubtitleFormat(fmtNorm) {
			http.Error(w, fmt.Sprintf("unsupported embedded subtitle format for WebVTT: %s", sub.Format), http.StatusUnsupportedMediaType)
			return
		}
		if s.transcode == nil {
			http.Error(w, transcode.ErrTranscodeUnavailable.Error(), http.StatusServiceUnavailable)
			return
		}
		mf, fErr := s.lookupMediaFileLight(sub.FileID)
		if fErr != nil {
			if errors.Is(fErr, sql.ErrNoRows) {
				http.NotFound(w, r)
				return
			}
			http.Error(w, "Failed to look up subtitle media file", http.StatusInternalServerError)
			return
		}
		exists, allowed := s.checkMediaPathAllowed(mf.Path)
		if !exists {
			http.NotFound(w, r)
			return
		}
		if !allowed {
			http.Error(w, "Forbidden media path", http.StatusForbidden)
			return
		}
		baseVTT, extErr := s.extractEmbeddedSubtitleCached(r.Context(), mf, sub.StreamIndex)
		if extErr != nil {
			switch {
			case errors.Is(extErr, transcode.ErrTranscodeUnavailable):
				http.Error(w, extErr.Error(), http.StatusServiceUnavailable)
			case errors.Is(extErr, os.ErrNotExist):
				http.NotFound(w, r)
			case errors.Is(extErr, context.Canceled):
				return
			default:
				http.Error(w, "Failed to extract embedded subtitle: "+extErr.Error(), http.StatusInternalServerError)
			}
			return
		}
		vtt := baseVTT
		if offsetMS != 0 {
			var convErr error
			vtt, convErr = ConvertToWebVTT(baseVTT, "vtt", offsetMS)
			if convErr != nil {
				http.Error(w, convErr.Error(), http.StatusUnsupportedMediaType)
				return
			}
		}
		keyHash := subtitleCacheKeyHash("emb", mf.Path, mf.Size, mf.Mtime, sub.StreamIndex)
		etag := computeSubtitleETag(keyHash, offsetMS, len(vtt))
		w.Header().Set("ETag", etag)
		w.Header().Set("Cache-Control", "public, max-age=86400")
		if etagHeaderMatches(ifNoneMatch, etag) {
			w.WriteHeader(http.StatusNotModified)
			return
		}
		w.Header().Set("Content-Type", "text/vtt; charset=utf-8")
		w.Header().Set("Content-Length", strconv.Itoa(len(vtt)))
		w.WriteHeader(http.StatusOK)
		if r.Method != http.MethodHead {
			_, _ = w.Write(vtt)
		}
		return

	case "external":
		if strings.TrimSpace(sub.Path) == "" {
			http.NotFound(w, r)
			return
		}
		format := strings.TrimSpace(sub.Format)
		if format == "" {
			format = strings.TrimPrefix(filepath.Ext(sub.Path), ".")
		}
		if isBitmapSubtitleFormat(format) {
			http.Error(w, fmt.Sprintf("unsupported subtitle format for WebVTT conversion: %s", format), http.StatusUnsupportedMediaType)
			return
		}

		exists, allowed := s.checkMediaPathAllowed(sub.Path)
		if !exists {
			http.NotFound(w, r)
			return
		}
		if !allowed {
			http.Error(w, "Forbidden subtitle path", http.StatusForbidden)
			return
		}

		fi, err := os.Stat(sub.Path)
		if err != nil {
			if os.IsNotExist(err) {
				http.NotFound(w, r)
				return
			}
			http.Error(w, "Failed to open subtitle", http.StatusInternalServerError)
			return
		}
		if !fi.Mode().IsRegular() {
			http.NotFound(w, r)
			return
		}
		if fi.Size() > maxSubtitleReadBytes {
			http.Error(w, "Subtitle file too large", http.StatusRequestEntityTooLarge)
			return
		}

		keyHash := subtitleCacheKeyHash("ext", sub.Path, fi.Size(), fi.ModTime().Unix(), -1)
		loadExternal := func(_ context.Context) ([]byte, error) {
			f, oErr := os.Open(sub.Path)
			if oErr != nil {
				return nil, oErr
			}
			defer func() { _ = f.Close() }()
			raw, rErr := io.ReadAll(io.LimitReader(f, maxSubtitleReadBytes+1))
			if rErr != nil {
				return nil, rErr
			}
			if len(raw) > maxSubtitleReadBytes {
				return nil, errors.New("subtitle file too large")
			}
			return ConvertToWebVTT(raw, format, 0)
		}

		var baseVTT []byte
		if s.subCache != nil {
			baseVTT, err = s.subCache.getOrLoad(r.Context(), keyHash, loadExternal)
		} else {
			baseVTT, err = loadExternal(r.Context())
		}
		if err != nil {
			if os.IsNotExist(err) {
				http.NotFound(w, r)
				return
			}
			http.Error(w, err.Error(), http.StatusUnsupportedMediaType)
			return
		}

		vtt := baseVTT
		if offsetMS != 0 {
			vtt, err = ConvertToWebVTT(baseVTT, "vtt", offsetMS)
			if err != nil {
				http.Error(w, err.Error(), http.StatusUnsupportedMediaType)
				return
			}
		}

		etag := computeSubtitleETag(keyHash, offsetMS, len(vtt))
		w.Header().Set("ETag", etag)
		w.Header().Set("Cache-Control", "public, max-age=86400")
		if etagHeaderMatches(ifNoneMatch, etag) {
			w.WriteHeader(http.StatusNotModified)
			return
		}
		w.Header().Set("Content-Type", "text/vtt; charset=utf-8")
		w.Header().Set("Content-Length", strconv.Itoa(len(vtt)))
		w.WriteHeader(http.StatusOK)
		if r.Method != http.MethodHead {
			_, _ = w.Write(vtt)
		}
		return

	default:
		http.NotFound(w, r)
		return
	}
}

// ServeSubtitleRaw serves an external subtitle file verbatim for Infuse/IINA/VLC/MPV.
func (s *Service) ServeSubtitleRaw(w http.ResponseWriter, r *http.Request, subID string) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
		return
	}
	if s == nil || s.store == nil {
		http.Error(w, "Media Service Unavailable", http.StatusServiceUnavailable)
		return
	}

	sub, err := s.store.GetMediaSubtitle(subID)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			http.NotFound(w, r)
			return
		}
		http.Error(w, "Failed to look up subtitle", http.StatusInternalServerError)
		return
	}
	if sub.Source != "external" || strings.TrimSpace(sub.Path) == "" {
		http.NotFound(w, r)
		return
	}

	exists, allowed := s.checkMediaPathAllowed(sub.Path)
	if !exists {
		http.NotFound(w, r)
		return
	}
	if !allowed {
		http.Error(w, "Forbidden subtitle path", http.StatusForbidden)
		return
	}

	f, err := os.Open(sub.Path)
	if err != nil {
		if os.IsNotExist(err) {
			http.NotFound(w, r)
			return
		}
		http.Error(w, "Failed to open subtitle", http.StatusInternalServerError)
		return
	}
	defer func() { _ = f.Close() }()

	fi, err := f.Stat()
	if err != nil || !fi.Mode().IsRegular() {
		http.NotFound(w, r)
		return
	}

	base := filepath.Base(sub.Path)
	w.Header().Set("Content-Type", subtitleRawContentType(base))
	if disp := mime.FormatMediaType("inline", map[string]string{"filename": base}); disp != "" {
		w.Header().Set("Content-Disposition", disp)
	}
	http.ServeContent(w, r, base, fi.ModTime(), f)
}

func subtitleRawContentType(filename string) string {
	switch strings.ToLower(filepath.Ext(filename)) {
	case ".vtt":
		return "text/vtt; charset=utf-8"
	case ".srt":
		return "application/x-subrip; charset=utf-8"
	case ".ass", ".ssa":
		return "text/x-ssa; charset=utf-8"
	default:
		return "application/octet-stream"
	}
}

// ServeArtwork resolves and serves an item's poster, backdrop, logo, or still artwork
// (falling back to parent season/series artwork and on-demand FFmpeg video-frame thumbnails
// when local/TMDB artwork is unavailable) with ETag + 304 support.
func (s *Service) ServeArtwork(w http.ResponseWriter, r *http.Request, itemID, kind, size string) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
		return
	}
	if s == nil || s.store == nil || s.artwork == nil {
		http.Error(w, "Media Service Unavailable", http.StatusServiceUnavailable)
		return
	}

	kind = strings.ToLower(strings.TrimSpace(kind))
	if kind == "" {
		kind = "poster"
	}
	switch kind {
	case "poster", "backdrop", "logo", "still":
	default:
		http.Error(w, "Invalid artwork kind", http.StatusBadRequest)
		return
	}

	if strings.TrimSpace(size) == "" {
		switch kind {
		case "backdrop":
			size = "w1280"
		case "still":
			size = "w780"
		default:
			size = "w500"
		}
	}

	// Resolve artwork refs & primary source file from immutable CatalogSnapshot (0 SQLite queries).
	var (
		refs *store.MediaArtworkRefs
		snap *catalogSnapshot
	)
	if cs, sErr := s.getCatalogSnapshot(); sErr == nil && cs != nil {
		snap = cs
		if it, ok := cs.itemsByID[itemID]; ok {
			rObj := &store.MediaArtworkRefs{
				ItemType:     it.raw.ItemType,
				PosterPath:   it.raw.PosterPath,
				BackdropPath: it.raw.BackdropPath,
				LogoPath:     it.raw.LogoPath,
				StillPath:    it.raw.StillPath,
			}
			if it.raw.ParentID != "" {
				if p, ok := cs.itemsByID[it.raw.ParentID]; ok {
					rObj.ParentPoster = p.raw.PosterPath
					rObj.ParentBackdrop = p.raw.BackdropPath
				}
			}
			if it.raw.SeriesID != "" {
				if ser, ok := cs.itemsByID[it.raw.SeriesID]; ok {
					rObj.SeriesPoster = ser.raw.PosterPath
					rObj.SeriesBackdrop = ser.raw.BackdropPath
				}
			}
			refs = rObj
		}
	}
	if refs == nil {
		var err error
		refs, err = s.store.GetMediaArtworkRefs(itemID)
		if err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				w.Header().Set("Cache-Control", "public, max-age=60")
				http.NotFound(w, r)
				return
			}
			http.Error(w, "Failed to look up media item", http.StatusInternalServerError)
			return
		}
	}

	plan := buildArtworkResolutionPlan(refs, kind)
	ifNoneMatch := r.Header.Get("If-None-Match")
	var (
		data        []byte
		contentType string
		etag        string
		notModified bool
		resolved    bool
	)
	triedRefs := make(map[string]struct{}, len(plan.primaryRefs)+len(plan.fallbackRefs))
	tryRefs := func(candidates []string) bool {
		for _, ref := range candidates {
			if _, seen := triedRefs[ref]; seen {
				continue
			}
			triedRefs[ref] = struct{}{}
			d, ct, tag, nm, rErr := s.artwork.ResolveRefWithETag(r.Context(), ref, size, ifNoneMatch)
			if rErr == nil && (nm || len(d) > 0) {
				data, contentType, etag, notModified, resolved = d, ct, tag, nm, true
				return true
			}
		}
		return false
	}

	tryVideoThumb := func() bool {
		var src *store.MediaArtworkSourceFile
		if snap != nil {
			switch refs.ItemType {
			case "movie", "episode", "video":
				if fl := snap.filesByItem[itemID]; len(fl) > 0 {
					src = &store.MediaArtworkSourceFile{
						Path:       fl[0].Path,
						Size:       fl[0].Size,
						Mtime:      fl[0].Mtime,
						DurationMS: fl[0].DurationMS,
					}
				}
			case "series":
				for _, ep := range snap.episodesBySeries[itemID] {
					if fl := snap.filesByItem[ep.raw.ID]; len(fl) > 0 {
						src = &store.MediaArtworkSourceFile{
							Path:       fl[0].Path,
							Size:       fl[0].Size,
							Mtime:      fl[0].Mtime,
							DurationMS: fl[0].DurationMS,
						}
						break
					}
				}
			}
		}
		if src == nil {
			var fErr error
			src, fErr = s.store.GetMediaArtworkSourceFile(itemID, refs.ItemType)
			if fErr != nil || src == nil || strings.TrimSpace(src.Path) == "" {
				return false
			}
		}
		var extractor VideoThumbnailExtractor
		if s.transcode != nil {
			extractor = s.transcode.ExtractVideoThumbnail
		}
		d, ct, tag, nm, rErr := s.artwork.ResolveVideoThumbnailWithETag(
			r.Context(), src.Path, src.Size, src.Mtime, src.DurationMS, ifNoneMatch, extractor,
		)
		if rErr == nil && (nm || len(d) > 0) {
			data, contentType, etag, notModified, resolved = d, ct, tag, nm, true
			return true
		}
		return false
	}

	if !tryRefs(plan.primaryRefs) {
		if plan.videoFirst {
			if !tryVideoThumb() {
				tryRefs(plan.fallbackRefs)
			}
		} else {
			if !tryRefs(plan.fallbackRefs) && plan.videoLast {
				tryVideoThumb()
			}
		}
	}
	if !resolved {
		w.Header().Set("Cache-Control", "public, max-age=60")
		http.NotFound(w, r)
		return
	}

	w.Header().Set("ETag", etag)
	w.Header().Set("Cache-Control", "public, max-age=604800, stale-while-revalidate=86400")
	if notModified || etagHeaderMatches(ifNoneMatch, etag) {
		w.WriteHeader(http.StatusNotModified)
		return
	}

	w.Header().Set("Content-Type", contentType)
	w.Header().Set("Content-Length", strconv.Itoa(len(data)))
	w.WriteHeader(http.StatusOK)
	if r.Method != http.MethodHead {
		_, _ = w.Write(data)
	}
}

type artworkResolutionPlan struct {
	primaryRefs  []string
	videoFirst   bool
	fallbackRefs []string
	videoLast    bool
}

func dedupArtworkRefs(raw []string) []string {
	if len(raw) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(raw))
	out := make([]string, 0, len(raw))
	for _, r := range raw {
		r = strings.TrimSpace(r)
		if r == "" {
			continue
		}
		if _, ok := seen[r]; ok {
			continue
		}
		seen[r] = struct{}{}
		out = append(out, r)
	}
	return out
}

func buildArtworkResolutionPlan(refs *store.MediaArtworkRefs, kind string) artworkResolutionPlan {
	if refs == nil {
		return artworkResolutionPlan{}
	}
	var primary, fallback []string
	var videoFirst, videoLast bool
	isChild := refs.ItemType == "episode" || refs.ItemType == "season"

	switch kind {
	case "poster":
		primary = append(primary, refs.PosterPath)
		if isChild {
			primary = append(primary, refs.ParentPoster, refs.SeriesPoster)
		}
		if refs.ItemType == "episode" {
			primary = append(primary, refs.StillPath)
		}
		fallback = append(fallback, refs.BackdropPath, refs.StillPath)
		if isChild {
			fallback = append(fallback, refs.ParentBackdrop, refs.SeriesBackdrop)
		}
		videoLast = true
	case "backdrop":
		primary = append(primary, refs.BackdropPath)
		if isChild {
			primary = append(primary, refs.ParentBackdrop, refs.SeriesBackdrop)
		}
		primary = append(primary, refs.StillPath)
		videoFirst = true
		fallback = append(fallback, refs.PosterPath)
		if isChild {
			fallback = append(fallback, refs.ParentPoster, refs.SeriesPoster)
		}
	case "logo":
		primary = append(primary, refs.LogoPath)
	case "still":
		primary = append(primary, refs.StillPath, refs.BackdropPath)
		if isChild {
			fallback = append(fallback, refs.ParentBackdrop, refs.SeriesBackdrop, refs.SeriesPoster, refs.ParentPoster)
		}
		fallback = append(fallback, refs.PosterPath)
		if refs.ItemType == "episode" || refs.ItemType == "movie" || refs.ItemType == "video" {
			videoFirst = true
		} else {
			videoLast = true
		}
	}

	return artworkResolutionPlan{
		primaryRefs:  dedupArtworkRefs(primary),
		videoFirst:   videoFirst,
		fallbackRefs: dedupArtworkRefs(fallback),
		videoLast:    videoLast,
	}
}

func splitArtworkRef(ref string) (localPath, tmdbPath string) {
	ref = strings.TrimSpace(ref)
	if ref == "" {
		return "", ""
	}
	if strings.HasPrefix(ref, "tmdb:") {
		return "", strings.TrimPrefix(ref, "tmdb:")
	}
	if fi, err := os.Stat(ref); err == nil && !fi.IsDir() {
		return ref, ""
	}
	if cleanTMDB, err := ValidateTMDBImagePath(ref); err == nil {
		return "", cleanTMDB
	}
	return ref, ""
}

func etagHeaderMatches(ifNoneMatch, etag string) bool {
	if strings.TrimSpace(ifNoneMatch) == "" || strings.TrimSpace(etag) == "" {
		return false
	}
	normTarget := strings.TrimPrefix(strings.TrimSpace(etag), "W/")
	for _, part := range strings.Split(ifNoneMatch, ",") {
		cand := strings.TrimSpace(part)
		if cand == "*" {
			return true
		}
		if strings.TrimPrefix(cand, "W/") == normTarget {
			return true
		}
	}
	return false
}

// ServeM3UPlaylist writes a downloadable #EXTM3U playlist targeting the item's signed Direct Play stream.
func (s *Service) ServeM3UPlaylist(w http.ResponseWriter, r *http.Request, itemID, fileID, baseURL, profileID string) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
		return
	}
	info, err := s.BuildPlayInfo(r.Context(), itemID, fileID, profileID, baseURL)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) || errors.Is(err, ErrNoPlayableFiles) {
			http.NotFound(w, r)
			return
		}
		http.Error(w, "Failed to build playlist", http.StatusInternalServerError)
		return
	}

	title := formatPlaybackDisplayTitle(&info.Item)
	durationSec := info.SelectedFile.DurationMS / 1000
	data := BuildM3UPlaylist(title, durationSec, info.DirectPlayURL)

	fileTitle := ai.SanitizeFilename(title)
	if fileTitle == "" {
		fileTitle = "velabox"
	}
	w.Header().Set("Content-Type", "audio/x-mpegurl; charset=utf-8")
	if disp := mime.FormatMediaType("attachment", map[string]string{"filename": fileTitle + ".m3u"}); disp != "" {
		w.Header().Set("Content-Disposition", disp)
	}
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Content-Length", strconv.Itoa(len(data)))
	w.WriteHeader(http.StatusOK)
	if r.Method != http.MethodHead {
		_, _ = w.Write(data)
	}
}

// ---------- Watch Progress Coalescing, Watch Flags & Markers ----------

func progressKey(profileID, itemID string) string {
	return normalizeProfileID(profileID) + "|" + strings.TrimSpace(itemID)
}

func normalizeProfileID(profileID string) string {
	p := strings.TrimSpace(profileID)
	if p == "" {
		return "default"
	}
	return p
}

// lookupBufferedProgressLocked returns the newest in-memory watch state for key,
// consulting pendingProgress first and inFlightProgress second. Caller must hold progressMu.
func (s *Service) lookupBufferedProgressLocked(key string) (model.MediaWatchState, bool) {
	if st, ok := s.pendingProgress[key]; ok {
		return st, true
	}
	if st, ok := s.inFlightProgress[key]; ok {
		return st, true
	}
	return model.MediaWatchState{}, false
}

// RecordProgress records a playback position heartbeat, coalescing frequent timeupdate events
// in memory and flushing immediately on pause/seek/ended/stop or watched-state transitions.
func (s *Service) RecordProgress(profileID, itemID, fileID string, positionMS, durationMS int64, event string) (*model.MediaWatchState, error) {
	if s == nil || s.store == nil {
		return nil, errors.New("media service store unavailable")
	}
	profileID = normalizeProfileID(profileID)
	itemID = strings.TrimSpace(itemID)
	fileID = strings.TrimSpace(fileID)
	event = strings.ToLower(strings.TrimSpace(event))
	if itemID == "" {
		return nil, errors.New("item id is required")
	}

	itemExists := false
	if snap, snapErr := s.getCatalogSnapshot(); snapErr == nil && snap != nil {
		_, itemExists = snap.itemsByID[itemID]
	}
	if !itemExists {
		exists, vErr := s.store.VerifyMediaItemExists(itemID)
		if vErr != nil {
			return nil, vErr
		}
		if !exists {
			return nil, sql.ErrNoRows
		}
	}

	if positionMS < 0 {
		positionMS = 0
	}
	if durationMS < 0 {
		durationMS = 0
	}

	thresholdPct := 90
	if s.cfgMgr != nil {
		if pct := s.cfgMgr.ReadOnly().Media.WatchedThresholdPct; pct >= 50 && pct <= 99 {
			thresholdPct = pct
		}
	}

	key := progressKey(profileID, itemID)

	// Load prior persisted state outside progressMu if not already cached in memory (pending or in-flight).
	s.progressMu.Lock()
	prev, hasBuffered := s.lookupBufferedProgressLocked(key)
	s.progressMu.Unlock()

	if !hasBuffered {
		if ws, wErr := s.getWatchSnapshot(); wErr == nil && ws != nil {
			if pm := ws.byProfile[profileID]; pm != nil {
				if st, ok := pm[itemID]; ok {
					prev = st
					hasBuffered = true
				}
			}
		}
	}
	if !hasBuffered {
		if stored, err := s.store.GetMediaWatchState(profileID, itemID); err == nil && stored != nil {
			prev = *stored
		}
	}

	// Re-acquire lock to build & buffer the updated state atomically.
	s.progressMu.Lock()
	if latestBuffered, ok := s.lookupBufferedProgressLocked(key); ok {
		prev = latestBuffered
	}

	if durationMS <= 0 {
		durationMS = prev.DurationMS
	}
	if fileID == "" {
		fileID = prev.FileID
	}
	if event == "ended" && positionMS == 0 && durationMS > 0 {
		positionMS = durationMS
	}

	prevWatched := prev.Watched
	watched := prevWatched
	if event == "ended" {
		watched = true
	} else if durationMS > 0 && (float64(positionMS)/float64(durationMS))*100.0 >= float64(thresholdPct) {
		watched = true
	}

	playCount := prev.PlayCount
	if !prevWatched && watched {
		playCount++
	}

	now := time.Now().UTC()
	lastWatched := now
	state := model.MediaWatchState{
		ProfileID:     profileID,
		ItemID:        itemID,
		FileID:        fileID,
		PositionMS:    positionMS,
		DurationMS:    durationMS,
		Watched:       watched,
		PlayCount:     playCount,
		InWatchlist:   prev.InWatchlist,
		Favorited:     prev.Favorited,
		KeepForever:   prev.KeepForever,
		LastWatchedAt: &lastWatched,
		UpdatedAt:     now,
	}
	s.pendingProgress[key] = state
	s.progressMu.Unlock()
	s.localHubGen.Add(1)

	immediate := event == "pause" || event == "seek" || event == "ended" || event == "stop" || (!prevWatched && watched)
	if immediate {
		if err := s.FlushPendingProgress(); err != nil {
			return &state, err
		}
	}
	return &state, nil
}

// FlushPendingProgress writes all buffered watch-progress updates to SQLite in a single batch transaction,
// serialized with SetWatchFlags via flushMu while keeping swapped entries visible in inFlightProgress.
func (s *Service) FlushPendingProgress() error {
	if s == nil || s.store == nil {
		return nil
	}
	s.flushMu.Lock()
	defer s.flushMu.Unlock()
	return s.flushPendingProgressLocked()
}

// flushPendingProgressLocked executes a single serialized batch flush. Caller MUST hold s.flushMu.
func (s *Service) flushPendingProgressLocked() error {
	s.progressMu.Lock()
	if len(s.pendingProgress) == 0 {
		s.progressMu.Unlock()
		return nil
	}
	snapshot := s.pendingProgress
	s.pendingProgress = make(map[string]model.MediaWatchState)
	s.inFlightProgress = snapshot
	s.progressMu.Unlock()

	batch := make([]model.MediaWatchState, 0, len(snapshot))
	for _, st := range snapshot {
		batch = append(batch, st)
	}
	err := s.store.UpsertMediaWatchStatesBatch(batch)

	s.progressMu.Lock()
	if err != nil {
		// Re-queue failed entries unless superseded by a newer update.
		for k, st := range snapshot {
			if _, exists := s.pendingProgress[k]; !exists {
				s.pendingProgress[k] = st
			}
		}
	}
	s.inFlightProgress = nil
	s.progressMu.Unlock()
	return err
}

func (s *Service) overlayPendingWatchState(profileID string, item *model.MediaItem) {
	if s == nil || item == nil {
		return
	}
	key := progressKey(profileID, item.ID)
	s.progressMu.Lock()
	st, ok := s.lookupBufferedProgressLocked(key)
	s.progressMu.Unlock()
	if ok {
		cp := st
		item.WatchState = &cp
	}
}

func (s *Service) overlayPendingWatchStates(profileID string, items []model.MediaItem) {
	if s == nil || len(items) == 0 {
		return
	}
	profileID = normalizeProfileID(profileID)
	s.progressMu.Lock()
	if len(s.pendingProgress) == 0 && len(s.inFlightProgress) == 0 {
		s.progressMu.Unlock()
		return
	}
	for i := range items {
		if st, ok := s.lookupBufferedProgressLocked(progressKey(profileID, items[i].ID)); ok {
			cp := st
			items[i].WatchState = &cp
		}
	}
	s.progressMu.Unlock()
}

// purgeBufferedProgress removes all pending or in-flight buffered watch states across
// every profile for itemIDs so deleted/evicted media can never be resurrected by a flush.
func (s *Service) purgeBufferedProgress(itemIDs ...string) {
	if s == nil || len(itemIDs) == 0 {
		return
	}
	targets := make(map[string]struct{}, len(itemIDs))
	for _, raw := range itemIDs {
		if id := strings.TrimSpace(raw); id != "" {
			targets[id] = struct{}{}
		}
	}
	if len(targets) == 0 {
		return
	}
	s.progressMu.Lock()
	for k, st := range s.pendingProgress {
		if _, ok := targets[st.ItemID]; ok {
			delete(s.pendingProgress, k)
		}
	}
	for k, st := range s.inFlightProgress {
		if _, ok := targets[st.ItemID]; ok {
			delete(s.inFlightProgress, k)
		}
	}
	s.progressMu.Unlock()
	s.localHubGen.Add(1)
}

// SetWatchFlags atomically updates watched, favorited, in_watchlist, and keep_forever flags,
// serialized against FlushPendingProgress so in-flight batches never overwrite flag mutations.
func (s *Service) SetWatchFlags(profileID, itemID string, watched, favorited, inWatchlist, keepForever *bool) (*model.MediaWatchState, error) {
	if s == nil || s.store == nil {
		return nil, errors.New("media service store unavailable")
	}
	profileID = normalizeProfileID(profileID)
	itemID = strings.TrimSpace(itemID)
	if itemID == "" {
		return nil, errors.New("item id is required")
	}

	s.flushMu.Lock()
	defer s.flushMu.Unlock()

	exists, err := s.store.VerifyMediaItemExists(itemID)
	if err != nil {
		return nil, err
	}
	if !exists {
		return nil, sql.ErrNoRows
	}

	// Flush pending progress first so stale buffered progress never clobbers explicit flag updates.
	_ = s.flushPendingProgressLocked()
	key := progressKey(profileID, itemID)
	s.progressMu.Lock()
	delete(s.pendingProgress, key)
	delete(s.inFlightProgress, key)
	s.progressMu.Unlock()

	updated, err := s.store.SetMediaWatchFlags(profileID, itemID, watched, favorited, inWatchlist, keepForever)
	if err != nil {
		return nil, err
	}
	s.localHubGen.Add(1)
	// If a concurrent RecordProgress tick arrived during SetMediaWatchFlags, carry the newly
	// written flags onto the buffered entry so the next flush preserves them.
	if updated != nil {
		s.progressMu.Lock()
		if cur, ok := s.pendingProgress[key]; ok {
			if watched != nil {
				cur.Watched = updated.Watched
				cur.PlayCount = updated.PlayCount
			}
			if favorited != nil {
				cur.Favorited = updated.Favorited
			}
			if inWatchlist != nil {
				cur.InWatchlist = updated.InWatchlist
			}
			if keepForever != nil {
				cur.KeepForever = updated.KeepForever
			}
			s.pendingProgress[key] = cur
		}
		s.progressMu.Unlock()
	}
	return updated, nil
}

// SaveMarker persists an intro or credits skip marker for an item, optionally saving it
// as the series_default fallback across all episodes of the series.
func (s *Service) SaveMarker(itemID, kind string, startMS, endMS int64, applyToSeries bool) ([]model.MediaMarker, error) {
	if s == nil || s.store == nil {
		return nil, errors.New("media service store unavailable")
	}
	itemID = strings.TrimSpace(itemID)
	kind = strings.ToLower(strings.TrimSpace(kind))
	if itemID == "" {
		return nil, errors.New("item id is required")
	}
	if kind != "intro" && kind != "credits" {
		return nil, fmt.Errorf("unsupported marker kind %q (must be intro or credits)", kind)
	}
	if startMS < 0 || endMS <= startMS {
		return nil, errors.New("marker end_ms must be greater than start_ms (>= 0)")
	}

	item, err := s.store.GetMediaItem(itemID, "default")
	if err != nil {
		return nil, err
	}

	upsertSourceMarker := func(targetID, source string) error {
		existing, lErr := s.store.ListMediaMarkers(targetID, "")
		if lErr != nil {
			return lErr
		}
		updated := make([]model.MediaMarker, 0, len(existing)+1)
		for _, m := range existing {
			if m.ItemID == targetID && m.Source == source && !strings.EqualFold(m.Kind, kind) {
				updated = append(updated, m)
			}
		}
		updated = append(updated, model.MediaMarker{
			ItemID:  targetID,
			Kind:    kind,
			StartMS: startMS,
			EndMS:   endMS,
			Source:  source,
		})
		return s.store.ReplaceMediaMarkers(targetID, source, updated)
	}

	if applyToSeries {
		seriesTarget := item.SeriesID
		if seriesTarget == "" && item.ItemType == "series" {
			seriesTarget = item.ID
		}
		if seriesTarget != "" {
			if err := upsertSourceMarker(seriesTarget, "series_default"); err != nil {
				return nil, err
			}
		}
		if item.ID != seriesTarget {
			if err := upsertSourceMarker(item.ID, "manual"); err != nil {
				return nil, err
			}
		}
	} else {
		if err := upsertSourceMarker(item.ID, "manual"); err != nil {
			return nil, err
		}
	}

	return s.store.ListMediaMarkers(item.ID, item.SeriesID)
}

// ---------- SpaceGuard MediaEvictor Adapter Methods ----------

// ListEvictionCandidates returns all non-missing media files with complete protection flags
// (KeepForever, Favorited, InWatchlist, InProgress) and Dev ID for Disk Space Guard,
// flushing any pending watch progress first so newly in-progress items are always protected
// and dry-run/cleanup reports accurately audit skipped_protected items.
func (s *Service) ListEvictionCandidates(protectFavorites bool) ([]storage.MediaEvictionCandidate, error) {
	_ = protectFavorites // SpaceGuard evaluates protection flags directly so skipped_protected audits stay accurate.
	if s == nil || s.store == nil {
		return nil, nil
	}
	_ = s.FlushPendingProgress()
	if snap, err := s.getCatalogSnapshot(); err == nil && snap != nil {
		if ws, wErr := s.getWatchSnapshot(); wErr == nil && ws != nil {
			return snap.listEvictionCandidates(ws), nil
		}
	}
	rows, err := s.store.ListAllEvictionCandidates()
	if err != nil {
		return nil, err
	}
	out := make([]storage.MediaEvictionCandidate, len(rows))
	for i, r := range rows {
		out[i] = storage.MediaEvictionCandidate{
			FileID:        r.FileID,
			ItemID:        r.ItemID,
			SeriesID:      r.SeriesID,
			ItemType:      r.ItemType,
			Title:         r.Title,
			Path:          r.Path,
			Size:          r.Size,
			Mtime:         r.Mtime,
			Width:         r.Width,
			Height:        r.Height,
			AddedAt:       r.AddedAt,
			Watched:       r.Watched,
			LastWatchedAt: r.LastWatchedAt,
			Favorited:     r.Favorited,
			InWatchlist:   r.InWatchlist,
			KeepForever:   r.KeepForever,
			InProgress:    r.InProgress,
			SiblingCount:  r.SiblingCount,
			Dev:           r.Dev,
		}
	}
	return out, nil
}

// RemoveEvictedMediaFile deletes the SQLite media file record (and orphan parent item if empty)
// after Disk Space Guard removes a media file from disk, mirroring updates to emby_items in Emby-free mode.
func (s *Service) RemoveEvictedMediaFile(path string) error {
	if s == nil || s.store == nil {
		return nil
	}
	s.flushMu.Lock()
	_ = s.flushPendingProgressLocked()
	removedItemID, err := s.store.DeleteMediaFileByPath(path)
	if err == nil && removedItemID != "" {
		s.purgeBufferedProgress(removedItemID)
	}
	s.flushMu.Unlock()
	if err != nil {
		return err
	}
	if removedItemID != "" {
		_ = s.store.SyncTMDBCollections()
	}
	s.mirrorCatalogToEmbyItems()
	s.notifyScanComplete()
	return nil
}

// PruneTranscodeCache reclaims inactive temporary HLS remux session caches.
func (s *Service) PruneTranscodeCache(dryRun bool) ([]model.DiskCleanupItem, int64) {
	if s == nil || s.transcode == nil {
		return nil, 0
	}
	freed, paths := s.transcode.PruneCache(dryRun)
	return buildCacheCleanupItems(paths, freed, dryRun, "HLS 转码缓存", "清理闲置 HLS 临时转码缓存"), freed
}

// PruneArtworkCache evicts least-recently-used cached TMDB artwork files above maxBytes.
func (s *Service) PruneArtworkCache(maxBytes int64, dryRun bool) ([]model.DiskCleanupItem, int64) {
	if s == nil || s.artwork == nil {
		return nil, 0
	}
	freed, paths := s.artwork.PruneCache(maxBytes, dryRun)
	return buildCacheCleanupItems(paths, freed, dryRun, "封面海报缓存", "按 LRU 淘汰超出配额的 TMDB 封面缓存"), freed
}

func buildCacheCleanupItems(paths []string, totalFreed int64, dryRun bool, title, reason string) []model.DiskCleanupItem {
	if len(paths) == 0 {
		return nil
	}
	action := "deleted"
	if dryRun {
		action = "would_delete"
	}

	items := make([]model.DiskCleanupItem, 0, len(paths))
	var accounted int64
	for i, p := range paths {
		var sz int64
		if dryRun {
			sz = measurePathBytes(p)
		} else if len(paths) == 1 {
			sz = totalFreed
		} else {
			share := totalFreed / int64(len(paths))
			if i == len(paths)-1 {
				sz = totalFreed - accounted
			} else {
				sz = share
			}
		}
		accounted += sz
		items = append(items, model.DiskCleanupItem{
			Tier:             1,
			Category:         "cache",
			Path:             p,
			Title:            title,
			SizeBytes:        sz,
			ReclaimableBytes: sz,
			Action:           action,
			Reason:           reason,
			Deleted:          !dryRun,
		})
	}
	return items
}

func measurePathBytes(root string) int64 {
	fi, err := os.Stat(root)
	if err != nil {
		return 0
	}
	if !fi.IsDir() {
		return fi.Size()
	}
	var total int64
	_ = filepath.WalkDir(root, func(_ string, d os.DirEntry, wErr error) error {
		if wErr != nil || d.IsDir() {
			return nil
		}
		if info, iErr := d.Info(); iErr == nil {
			total += info.Size()
		}
		return nil
	})
	return total
}

package transcode

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"os"
	"os/exec"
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
	"velabox/internal/model"
)

var (
	// ErrTranscodeUnavailable is returned when ffmpeg is not installed/configured
	// or transcoding is disabled in configuration.
	ErrTranscodeUnavailable = errors.New("transcode unavailable: ffmpeg not available or transcoding disabled")

	// ErrTooManySessions is returned when active transcode sessions are at capacity
	// and all sessions have been accessed within the active protection window.
	ErrTooManySessions = errors.New("too many active transcode sessions")

	// ErrManagerClosed is returned when attempting to start a session on a closed Manager.
	ErrManagerClosed = errors.New("transcode manager closed")
)

const (
	defaultIdleTimeout          = 60 * time.Second
	defaultActiveGrace          = 10 * time.Second
	defaultReapInterval         = 15 * time.Second
	defaultStartupTimeout       = 10 * time.Second
	defaultPollInterval         = 100 * time.Millisecond
	defaultStderrMaxBytes       = 8 << 10  // 8 KiB
	defaultSubtitleTimeout      = 90 * time.Second
	defaultSubtitleMaxBytes     = 16 << 20 // 16 MiB
	defaultThumbnailTimeout     = 15 * time.Second
	defaultThumbnailMaxBytes    = 4 << 20 // 4 MiB
	defaultThumbnailConcurrency = 2
	defaultThumbnailMaxDim      = 960
	remuxCopyBufSize            = 256 << 10 // 256 KiB
	remuxFlushMinBytes          = 128 << 10 // coalesce Flusher.Flush to >=128 KiB or >=50ms
	remuxFlushMaxInterval       = 50 * time.Millisecond
)

var remuxBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, remuxCopyBufSize)
		return &b
	},
}

var (
	sessionIDPattern   = regexp.MustCompile(`^[a-f0-9]{16,64}$`)
	segmentFilePattern = regexp.MustCompile(`^seg_[0-9]{1,10}\.ts$`)
)

type sessionKey struct {
	fileID      string
	audioIndex  int
	startBucket int64
}

type cachedCaps struct {
	valid       bool
	cfgFFmpeg   string
	cfgFFprobe  string
	ffmpegOK    bool
	ffprobeOK   bool
	ffmpegPath  string
	ffprobePath string
	hwAccels    []string
}

type tailBuffer struct {
	mu  sync.Mutex
	max int
	buf []byte
}

func newTailBuffer(max int) *tailBuffer {
	if max <= 0 {
		max = defaultStderrMaxBytes
	}
	return &tailBuffer{max: max}
}

func (b *tailBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(p) >= b.max {
		b.buf = append(b.buf[:0], p[len(p)-b.max:]...)
		return len(p), nil
	}
	b.buf = append(b.buf, p...)
	if len(b.buf) > b.max {
		excess := len(b.buf) - b.max
		copy(b.buf, b.buf[excess:])
		b.buf = b.buf[:b.max]
	}
	return len(p), nil
}

func (b *tailBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return strings.TrimSpace(string(b.buf))
}

type hlsSession struct {
	id           string
	key          sessionKey
	sourcePath   string
	audioIndex   int
	startSec     float64
	dir          string
	playlistPath string

	createdAt  time.Time
	lastAccess atomic.Int64 // unix nanos

	readyCh       chan struct{}
	readyDone     bool
	waiters       int
	startupCancel context.CancelFunc
	startErr      error

	procMu   sync.Mutex
	cmd      *exec.Cmd
	procStop context.CancelFunc
	exitedCh chan struct{}
	exited   bool
	exitErr  error
	stderr   *tailBuffer
	stopped  bool
}

func (s *hlsSession) touch() {
	s.lastAccess.Store(time.Now().UnixNano())
}

func (s *hlsSession) lastAccessTime() time.Time {
	return time.Unix(0, s.lastAccess.Load())
}

func (s *hlsSession) stopAndCleanup() {
	s.procMu.Lock()
	if s.stopped {
		exitedCh := s.exitedCh
		dir := s.dir
		s.procMu.Unlock()
		if exitedCh != nil {
			<-exitedCh
		}
		if dir != "" {
			_ = os.RemoveAll(dir)
		}
		return
	}
	s.stopped = true
	stopFn := s.procStop
	cmd := s.cmd
	exitedCh := s.exitedCh
	dir := s.dir
	s.procMu.Unlock()

	if stopFn != nil {
		stopFn()
	}
	if cmd != nil && cmd.Process != nil {
		_ = cmd.Process.Kill()
	}
	if exitedCh != nil {
		<-exitedCh
	}
	if dir != "" {
		_ = os.RemoveAll(dir)
	}
}

type activeRemux struct {
	cancel     context.CancelFunc
	fileID     string
	sourcePath string
}

// Manager handles optional FFmpeg/FFprobe capability detection, Tier-1 HLS Remux
// sessions, concurrency enforcement, idle reaping, and temp cache pruning.
type Manager struct {
	cfgMgr *config.Manager
	logger *slog.Logger

	// Tunables (overridable in unit tests for deterministic fast execution).
	idleTimeout       time.Duration
	activeGrace       time.Duration
	reapInterval      time.Duration
	startupTimeout    time.Duration
	pollInterval      time.Duration
	subtitleTimeout   time.Duration
	subtitleMaxBytes  int64
	thumbnailTimeout  time.Duration
	thumbnailMaxBytes int64
	cacheMaxBytes     int64 // optional test override; 0 uses cfg.Media.TranscodeCacheMaxMB
	driDevicePath     string
	nvidiaDevicePath  string

	capsMu   sync.RWMutex
	caps     cachedCaps
	thumbSem chan struct{}

	mu               sync.Mutex
	sessions         map[string]*hlsSession
	byKey            map[sessionKey]*hlsSession
	activeRemuxes    int
	activeRemuxPaths map[string]int
	remuxCancels     map[uint64]activeRemux
	nextRemuxID      uint64
	started          bool
	closed           bool
	closeCh          chan struct{}
	closeOnce        sync.Once
	reaperWG         sync.WaitGroup
	inflightWG       sync.WaitGroup
}

// NewManager creates a new Transcode Manager backed by cfgMgr.
func NewManager(cfgMgr *config.Manager) *Manager {
	thumbConc := runtime.NumCPU() / 4
	if thumbConc < defaultThumbnailConcurrency {
		thumbConc = defaultThumbnailConcurrency
	}
	if thumbConc > 6 {
		thumbConc = 6
	}
	return &Manager{
		cfgMgr:            cfgMgr,
		logger:            slog.Default(),
		idleTimeout:       defaultIdleTimeout,
		activeGrace:       defaultActiveGrace,
		reapInterval:      defaultReapInterval,
		startupTimeout:    defaultStartupTimeout,
		pollInterval:      defaultPollInterval,
		subtitleTimeout:   defaultSubtitleTimeout,
		subtitleMaxBytes:  defaultSubtitleMaxBytes,
		thumbnailTimeout:  defaultThumbnailTimeout,
		thumbnailMaxBytes: defaultThumbnailMaxBytes,
		driDevicePath:     "/dev/dri/renderD128",
		nvidiaDevicePath:  "/dev/nvidia0",
		thumbSem:          make(chan struct{}, thumbConc),
		sessions:          make(map[string]*hlsSession),
		byKey:             make(map[sessionKey]*hlsSession),
		activeRemuxPaths:  make(map[string]int),
		remuxCancels:      make(map[uint64]activeRemux),
		closeCh:           make(chan struct{}),
	}
}

// CacheDir returns the base directory for temporary HLS remux session caches.
// Supports VELABOX_TRANSCODE_DIR override and automatically places ephemeral HLS
// segments in container tmpdir when DataDir is the default "/config" mount (often
// backed by FUSE/mechanical NAS arrays) so HLS playback never thrashes HDDs.
func (m *Manager) CacheDir() string {
	if envDir := strings.TrimSpace(os.Getenv("VELABOX_TRANSCODE_DIR")); envDir != "" {
		return filepath.Clean(envDir)
	}
	cfg := m.cfgMgr.ReadOnly()
	dataDir := strings.TrimSpace(cfg.Server.DataDir)
	if dataDir == "" || filepath.Clean(dataDir) == "/config" {
		return filepath.Join(os.TempDir(), "velabox-transcode")
	}
	return filepath.Join(dataDir, "media_cache", "transcode")
}

// ActiveTranscodes returns the number of currently tracked HLS remux sessions plus
// active live fragmented-MP4 remux streams.
func (m *Manager) ActiveTranscodes() int {
	if m == nil {
		return 0
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.sessions) + m.activeRemuxes
}

// SessionBelongsToFile reports whether sessionID is a valid tracked HLS session belonging to fileID.
func (m *Manager) SessionBelongsToFile(sessionID, fileID string) bool {
	if m == nil || !isValidSessionID(sessionID) {
		return false
	}
	fileID = strings.TrimSpace(fileID)
	if fileID == "" {
		return false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	sess, ok := m.sessions[sessionID]
	return ok && sess != nil && sess.key.fileID == fileID
}

// IsSourcePathActive reports whether path is currently in use by any active HLS session
// or live fragmented-MP4 remux stream (for Disk Space Guard active-stream protection).
func (m *Manager) IsSourcePathActive(path string) bool {
	if m == nil {
		return false
	}
	target := normalizeSourcePath(path)
	if target == "" {
		return false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.activeRemuxPaths[target] > 0 {
		return true
	}
	for _, s := range m.sessions {
		if normalizeSourcePath(s.sourcePath) == target {
			return true
		}
	}
	return false
}

// StopSessionsForFile immediately terminates and cleans up all active HLS sessions
// and live fragmented-MP4 remux streams bound to fileID, returning the number stopped.
func (m *Manager) StopSessionsForFile(fileID string) int {
	if m == nil {
		return 0
	}
	fileID = strings.TrimSpace(fileID)
	if fileID == "" {
		return 0
	}

	var (
		stoppedHLS []*hlsSession
		cancels    []context.CancelFunc
	)

	m.mu.Lock()
	for id, s := range m.sessions {
		if s != nil && s.key.fileID == fileID {
			delete(m.sessions, id)
			if cur, ok := m.byKey[s.key]; ok && cur == s {
				delete(m.byKey, s.key)
			}
			stoppedHLS = append(stoppedHLS, s)
		}
	}
	for rid, ar := range m.remuxCancels {
		if ar.fileID == fileID {
			if ar.cancel != nil {
				cancels = append(cancels, ar.cancel)
			}
			delete(m.remuxCancels, rid)
		}
	}
	m.mu.Unlock()

	for _, cancelFn := range cancels {
		cancelFn()
	}
	for _, s := range stoppedHLS {
		if s.startupCancel != nil {
			s.startupCancel()
		}
		s.stopAndCleanup()
	}
	return len(stoppedHLS) + len(cancels)
}

// StopSessionsForPath immediately terminates and cleans up all active HLS sessions
// and live fragmented-MP4 remux streams reading from path, returning the number stopped.
func (m *Manager) StopSessionsForPath(path string) int {
	if m == nil {
		return 0
	}
	target := normalizeSourcePath(path)
	if target == "" {
		return 0
	}
	resolvedTarget := ""
	if r, err := filepath.EvalSymlinks(target); err == nil {
		if nr := normalizeSourcePath(r); nr != "" && nr != target {
			resolvedTarget = nr
		}
	}
	matchesPath := func(candidate string) bool {
		nc := normalizeSourcePath(candidate)
		if nc == "" {
			return false
		}
		if nc == target || (resolvedTarget != "" && nc == resolvedTarget) {
			return true
		}
		if resolvedTarget != "" {
			if r, err := filepath.EvalSymlinks(nc); err == nil && normalizeSourcePath(r) == resolvedTarget {
				return true
			}
		}
		return false
	}

	var (
		stoppedHLS []*hlsSession
		cancels    []context.CancelFunc
	)

	m.mu.Lock()
	for id, s := range m.sessions {
		if s != nil && matchesPath(s.sourcePath) {
			delete(m.sessions, id)
			if cur, ok := m.byKey[s.key]; ok && cur == s {
				delete(m.byKey, s.key)
			}
			stoppedHLS = append(stoppedHLS, s)
		}
	}
	for rid, ar := range m.remuxCancels {
		if matchesPath(ar.sourcePath) {
			if ar.cancel != nil {
				cancels = append(cancels, ar.cancel)
			}
			delete(m.remuxCancels, rid)
		}
	}
	m.mu.Unlock()

	for _, cancelFn := range cancels {
		cancelFn()
	}
	for _, s := range stoppedHLS {
		if s.startupCancel != nil {
			s.startupCancel()
		}
		s.stopAndCleanup()
	}
	return len(stoppedHLS) + len(cancels)
}

func normalizeSourcePath(p string) string {
	trimmed := strings.TrimSpace(p)
	if trimmed == "" {
		return ""
	}
	if abs, err := filepath.Abs(trimmed); err == nil {
		return filepath.Clean(abs)
	}
	return filepath.Clean(trimmed)
}

// DetectCapabilities returns FFmpeg/FFprobe availability and Linux HW accel capabilities.
// Detection results are cached per configured binary paths and work cleanly with zero error
// when ffmpeg/ffprobe are absent.
func (m *Manager) DetectCapabilities() model.MediaCapabilities {
	return m.detectCapabilities(false)
}

// RefreshCapabilities forces re-probing FFmpeg, FFprobe, and HW accel devices.
func (m *Manager) RefreshCapabilities() model.MediaCapabilities {
	return m.detectCapabilities(true)
}

func (m *Manager) detectCapabilities(force bool) model.MediaCapabilities {
	cfg := m.cfgMgr.ReadOnly()
	cfgFFmpeg := strings.TrimSpace(cfg.Media.FFmpegPath)
	cfgFFprobe := strings.TrimSpace(cfg.Media.FFprobePath)

	if !force {
		m.capsMu.RLock()
		c := m.caps
		m.capsMu.RUnlock()
		if c.valid && c.cfgFFmpeg == cfgFFmpeg && c.cfgFFprobe == cfgFFprobe {
			return m.buildCapabilities(c, cfg)
		}
	}

	ffmpegPath, ffmpegOK := resolveBinary(cfgFFmpeg, "ffmpeg")
	ffprobePath, ffprobeOK := resolveBinary(cfgFFprobe, "ffprobe")
	hwAccels := m.probeHWAccels()

	fresh := cachedCaps{
		valid:       true,
		cfgFFmpeg:   cfgFFmpeg,
		cfgFFprobe:  cfgFFprobe,
		ffmpegOK:    ffmpegOK,
		ffprobeOK:   ffprobeOK,
		ffmpegPath:  ffmpegPath,
		ffprobePath: ffprobePath,
		hwAccels:    hwAccels,
	}

	m.capsMu.Lock()
	m.caps = fresh
	m.capsMu.Unlock()

	return m.buildCapabilities(fresh, cfg)
}

func (m *Manager) buildCapabilities(c cachedCaps, cfg *config.Config) model.MediaCapabilities {
	var hw []string
	if len(c.hwAccels) > 0 {
		hw = make([]string, len(c.hwAccels))
		copy(hw, c.hwAccels)
	}
	return model.MediaCapabilities{
		FFmpegAvailable:  c.ffmpegOK,
		FFprobeAvailable: c.ffprobeOK,
		EnableTranscode:  cfg.Media.EnableTranscode,
		FFmpegPath:       c.ffmpegPath,
		FFprobePath:      c.ffprobePath,
		HWAccels:         hw,
		WebDAVEnabled:    cfg.Media.WebDAVEnabled,
		WebDAVPath:       "/webdav",
		ActiveTranscodes: m.ActiveTranscodes(),
	}
}

func resolveBinary(configured, defaultName string) (string, bool) {
	if configured != "" {
		if strings.ContainsRune(configured, filepath.Separator) || strings.ContainsRune(configured, '/') {
			info, err := os.Stat(configured)
			if err != nil || info.IsDir() || info.Mode()&0o111 == 0 {
				return "", false
			}
			abs, err := filepath.Abs(configured)
			if err != nil {
				return configured, true
			}
			return abs, true
		}
		p, err := exec.LookPath(configured)
		if err != nil {
			return "", false
		}
		return p, true
	}
	p, err := exec.LookPath(defaultName)
	if err != nil {
		return "", false
	}
	return p, true
}

func (m *Manager) probeHWAccels() []string {
	var accels []string
	if m.driDevicePath != "" {
		if _, err := os.Stat(m.driDevicePath); err == nil {
			accels = append(accels, "vaapi", "qsv")
		}
	}
	if m.nvidiaDevicePath != "" {
		if _, err := os.Stat(m.nvidiaDevicePath); err == nil {
			accels = append(accels, "nvenc")
		}
	}
	return accels
}

// EnsureHLSSession returns an existing or newly spawned Tier-1 HLS Remux session
// (video stream copy + AAC stereo audio) for (fileID, audioIndex).
// It waits up to 10s (honoring ctx.Done()) until index.m3u8 exists with at least 1 segment.
func (m *Manager) EnsureHLSSession(ctx context.Context, fileID, sourcePath string, audioIndex int, startSec float64) (string, string, error) {
	if ctx == nil {
		ctx = context.Background()
	}

	cfg := m.cfgMgr.ReadOnly()
	if !cfg.Media.EnableTranscode {
		return "", "", ErrTranscodeUnavailable
	}
	caps := m.DetectCapabilities()
	if !caps.FFmpegAvailable || caps.FFmpegPath == "" {
		return "", "", ErrTranscodeUnavailable
	}

	fileID = strings.TrimSpace(fileID)
	sourcePath = strings.TrimSpace(sourcePath)
	if fileID == "" || sourcePath == "" {
		return "", "", errors.New("fileID and sourcePath are required")
	}
	srcInfo, err := os.Stat(sourcePath)
	if err != nil {
		return "", "", fmt.Errorf("stat source media: %w", err)
	}
	if !srcInfo.Mode().IsRegular() {
		return "", "", fmt.Errorf("source media is not a regular file: %s", sourcePath)
	}
	if audioIndex < 0 {
		audioIndex = 0
	}
	if startSec < 0 || math.IsNaN(startSec) || math.IsInf(startSec, 0) {
		startSec = 0
	}
	var startBucket int64
	if startSec > 0 {
		startBucket = int64(math.Floor(startSec))
	}

	key := sessionKey{fileID: fileID, audioIndex: audioIndex, startBucket: startBucket}
	maxSessions := cfg.Media.MaxTranscodeSessions
	if maxSessions <= 0 {
		maxSessions = 2
	}

	var (
		sess    *hlsSession
		evicted []*hlsSession
	)

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return "", "", ErrManagerClosed
	}

	// Check for an existing active session for (fileID, audioIndex, startBucket).
	if existing, ok := m.byKey[key]; ok {
		if existing.readyDone {
			// Verify playlist still exists on disk; otherwise evict and recreate.
			if _, statErr := os.Stat(existing.playlistPath); statErr == nil {
				existing.touch()
				sid, pl := existing.id, existing.playlistPath
				m.mu.Unlock()
				return sid, pl, nil
			}
			delete(m.sessions, existing.id)
			delete(m.byKey, key)
			evicted = append(evicted, existing)
		} else {
			// Startup already in flight; coalesce waiter onto existing session.
			existing.touch()
			existing.waiters++
			sess = existing
		}
	}

	if sess == nil {
		// Enforce concurrency cap across HLS sessions + live fMP4 remux streams;
		// evict oldest idle ready HLS session(s) idle >= activeGrace, or an older
		// superseded session for the same fileID (e.g. user scrubbing/seeking).
		now := time.Now()
		for len(m.sessions)+m.activeRemuxes >= maxSessions {
			victim := m.findOldestIdleLocked(now)
			if victim == nil {
				victim = m.findOldestSameFileLocked(fileID)
			}
			if victim == nil {
				m.mu.Unlock()
				for _, e := range evicted {
					e.stopAndCleanup()
				}
				return "", "", ErrTooManySessions
			}
			delete(m.sessions, victim.id)
			if cur, ok := m.byKey[victim.key]; ok && cur == victim {
				delete(m.byKey, victim.key)
			}
			evicted = append(evicted, victim)
		}

		sid, err := generateSessionID()
		if err != nil {
			m.mu.Unlock()
			for _, e := range evicted {
				e.stopAndCleanup()
			}
			return "", "", fmt.Errorf("generate session id: %w", err)
		}

		sessionDir := filepath.Join(m.CacheDir(), sid)
		playlistPath := filepath.Join(sessionDir, "index.m3u8")
		startupCtx, startupCancel := context.WithTimeout(context.Background(), m.startupTimeout)

		sess = &hlsSession{
			id:            sid,
			key:           key,
			sourcePath:    sourcePath,
			audioIndex:    audioIndex,
			startSec:      startSec,
			dir:           sessionDir,
			playlistPath:  playlistPath,
			createdAt:     now,
			readyCh:       make(chan struct{}),
			waiters:       1,
			startupCancel: startupCancel,
			stderr:        newTailBuffer(defaultStderrMaxBytes),
		}
		sess.lastAccess.Store(now.UnixNano())
		m.sessions[sid] = sess
		m.byKey[key] = sess
		m.inflightWG.Add(1)

		go m.runSessionStartup(startupCtx, sess, caps.FFmpegPath)
	}
	m.mu.Unlock()

	for _, e := range evicted {
		e.stopAndCleanup()
	}

	// Wait for startup readiness or caller context cancellation.
	select {
	case <-sess.readyCh:
		m.mu.Lock()
		if sess.waiters > 0 {
			sess.waiters--
		}
		err := sess.startErr
		m.mu.Unlock()
		if err != nil {
			return "", "", err
		}
		sess.touch()
		return sess.id, sess.playlistPath, nil

	case <-ctx.Done():
		m.mu.Lock()
		if sess.waiters > 0 {
			sess.waiters--
		}
		shouldAbort := !sess.readyDone && sess.waiters == 0
		cancelFn := sess.startupCancel
		m.mu.Unlock()
		if shouldAbort && cancelFn != nil {
			cancelFn()
		}
		return "", "", ctx.Err()
	}
}

func (m *Manager) runSessionStartup(startupCtx context.Context, sess *hlsSession, ffmpegPath string) {
	defer m.inflightWG.Done()
	defer sess.startupCancel()

	fail := func(err error) {
		m.mu.Lock()
		if cur, ok := m.sessions[sess.id]; ok && cur == sess {
			delete(m.sessions, sess.id)
		}
		if cur, ok := m.byKey[sess.key]; ok && cur == sess {
			delete(m.byKey, sess.key)
		}
		sess.startErr = err
		sess.readyDone = true
		m.mu.Unlock()

		sess.stopAndCleanup()
		close(sess.readyCh)
	}

	if err := os.MkdirAll(sess.dir, 0o755); err != nil {
		fail(fmt.Errorf("create transcode dir: %w", err))
		return
	}

	procCtx, procCancel := context.WithCancel(context.Background())
	segPattern := filepath.Join(sess.dir, "seg_%05d.ts")
	args := []string{
		"-hide_banner",
		"-loglevel", "warning",
	}
	if sess.startSec > 0 {
		args = append(args, "-ss", strconv.FormatFloat(sess.startSec, 'f', 3, 64))
	}
	args = append(args,
		"-i", sess.sourcePath,
		"-map", "0:v:0",
		"-map", fmt.Sprintf("0:a:%d?", sess.audioIndex),
		"-c:v", "copy",
		"-c:a", "aac",
		"-ac", "2",
		"-b:a", "192k",
		"-f", "hls",
		"-hls_playlist_type", "event",
		"-hls_time", "4",
		"-hls_list_size", "0",
		"-hls_flags", "independent_segments",
		"-hls_segment_filename", segPattern,
		sess.playlistPath,
	)

	cmd := exec.CommandContext(procCtx, ffmpegPath, args...)
	cmd.Stdout = io.Discard
	cmd.Stderr = sess.stderr
	cmd.WaitDelay = 500 * time.Millisecond

	sess.procMu.Lock()
	if sess.stopped {
		sess.procMu.Unlock()
		procCancel()
		fail(ErrManagerClosed)
		return
	}
	if err := cmd.Start(); err != nil {
		sess.procMu.Unlock()
		procCancel()
		fail(fmt.Errorf("start ffmpeg: %w", err))
		return
	}
	exitedCh := make(chan struct{})
	sess.cmd = cmd
	sess.procStop = procCancel
	sess.exitedCh = exitedCh
	sess.procMu.Unlock()

	// Dedicated wait goroutine guarantees every started process is reaped (zero zombies).
	go func() {
		waitErr := cmd.Wait()
		sess.procMu.Lock()
		sess.exited = true
		sess.exitErr = waitErr
		sess.procMu.Unlock()
		close(exitedCh)
	}()

	ticker := time.NewTicker(m.pollInterval)
	defer ticker.Stop()

	markReady := func() (bool, error) {
		m.mu.Lock()
		if m.closed {
			m.mu.Unlock()
			return false, ErrManagerClosed
		}
		if cur, ok := m.sessions[sess.id]; !ok || cur != sess {
			m.mu.Unlock()
			return false, errors.New("transcode session superseded during startup")
		}
		sess.readyDone = true
		sess.touch()
		m.mu.Unlock()
		close(sess.readyCh)
		return true, nil
	}

	for {
		if playlistHasReadySegment(sess.dir, sess.playlistPath) {
			if ok, readyErr := markReady(); ok {
				return
			} else {
				fail(readyErr)
				return
			}
		}

		select {
		case <-m.closeCh:
			fail(ErrManagerClosed)
			return
		case <-exitedCh:
			// Check one final time in case ffmpeg finished fast and wrote playlist + segment cleanly.
			if playlistHasReadySegment(sess.dir, sess.playlistPath) {
				if ok, readyErr := markReady(); ok {
					return
				} else {
					fail(readyErr)
					return
				}
			}
			sess.procMu.Lock()
			exitErr := sess.exitErr
			sess.procMu.Unlock()
			tail := sess.stderr.String()
			if exitErr != nil {
				if tail != "" {
					fail(fmt.Errorf("ffmpeg exited (%w): %s", exitErr, tail))
				} else {
					fail(fmt.Errorf("ffmpeg exited: %w", exitErr))
				}
				return
			}
			if tail != "" {
				fail(fmt.Errorf("ffmpeg exited without producing HLS segments: %s", tail))
			} else {
				fail(errors.New("ffmpeg exited without producing HLS segments"))
			}
			return
		case <-startupCtx.Done():
			tail := sess.stderr.String()
			if tail != "" {
				fail(fmt.Errorf("ffmpeg HLS startup timed out/cancelled (%w): %s", startupCtx.Err(), tail))
			} else {
				fail(fmt.Errorf("ffmpeg HLS startup timed out/cancelled: %w", startupCtx.Err()))
			}
			return
		case <-ticker.C:
		}
	}
}

func (m *Manager) findOldestIdleLocked(now time.Time) *hlsSession {
	var oldest *hlsSession
	var oldestTime time.Time
	for _, s := range m.sessions {
		if !s.readyDone {
			continue
		}
		last := s.lastAccessTime()
		if now.Sub(last) < m.activeGrace {
			continue
		}
		if oldest == nil || last.Before(oldestTime) {
			oldest = s
			oldestTime = last
		}
	}
	return oldest
}

func (m *Manager) findOldestSameFileLocked(fileID string) *hlsSession {
	var oldest *hlsSession
	var oldestTime time.Time
	for _, s := range m.sessions {
		if !s.readyDone || s.key.fileID != fileID {
			continue
		}
		last := s.lastAccessTime()
		if oldest == nil || last.Before(oldestTime) {
			oldest = s
			oldestTime = last
		}
	}
	return oldest
}

// ServeRemuxStream streams a live piped fragmented-MP4 remux (video stream copy + stereo AAC)
// directly to w with zero temporary segment disk I/O. It enforces MaxTranscodeSessions,
// registers sourcePath in activeRemuxPaths for SpaceGuard protection, clears HTTP write
// deadlines, and kills & reaps ffmpeg immediately upon client disconnect or Manager.Close.
func (m *Manager) ServeRemuxStream(w http.ResponseWriter, r *http.Request, sourcePath string, audioIndex int, startSec float64) error {
	return m.ServeRemuxStreamForFile(w, r, "", sourcePath, audioIndex, startSec)
}

// ServeRemuxStreamForFile behaves like ServeRemuxStream while also tagging the active remux
// stream with fileID so StopSessionsForFile can cancel it cleanly prior to media deletion.
func (m *Manager) ServeRemuxStreamForFile(w http.ResponseWriter, r *http.Request, fileID, sourcePath string, audioIndex int, startSec float64) error {
	if m == nil {
		return ErrTranscodeUnavailable
	}
	cfg := m.cfgMgr.ReadOnly()
	if !cfg.Media.EnableTranscode {
		return ErrTranscodeUnavailable
	}
	caps := m.DetectCapabilities()
	if !caps.FFmpegAvailable || caps.FFmpegPath == "" {
		return ErrTranscodeUnavailable
	}

	fileID = strings.TrimSpace(fileID)
	sourcePath = strings.TrimSpace(sourcePath)
	if sourcePath == "" {
		return errors.New("sourcePath is required")
	}
	srcInfo, err := os.Stat(sourcePath)
	if err != nil {
		return fmt.Errorf("stat source media: %w", err)
	}
	if !srcInfo.Mode().IsRegular() {
		return fmt.Errorf("source media is not a regular file: %s", sourcePath)
	}
	if audioIndex < 0 {
		audioIndex = 0
	}
	if startSec < 0 || math.IsNaN(startSec) || math.IsInf(startSec, 0) {
		startSec = 0
	}

	if r != nil && r.Method == http.MethodHead {
		m.mu.Lock()
		closed := m.closed
		m.mu.Unlock()
		if closed {
			return ErrManagerClosed
		}
		w.Header().Set("Content-Type", "video/mp4")
		w.Header().Set("Cache-Control", "no-store")
		w.WriteHeader(http.StatusOK)
		return nil
	}

	reqCtx := context.Background()
	if r != nil && r.Context() != nil {
		reqCtx = r.Context()
	}
	if err := reqCtx.Err(); err != nil {
		return err
	}

	maxSessions := cfg.Media.MaxTranscodeSessions
	if maxSessions <= 0 {
		maxSessions = 2
	}

	normPath := normalizeSourcePath(sourcePath)
	procCtx, procCancel := context.WithCancel(reqCtx)

	var (
		remuxID uint64
		evicted []*hlsSession
	)
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		procCancel()
		return ErrManagerClosed
	}
	now := time.Now()
	for len(m.sessions)+m.activeRemuxes >= maxSessions {
		victim := m.findOldestIdleLocked(now)
		if victim == nil {
			m.mu.Unlock()
			procCancel()
			for _, e := range evicted {
				e.stopAndCleanup()
			}
			return ErrTooManySessions
		}
		delete(m.sessions, victim.id)
		if cur, ok := m.byKey[victim.key]; ok && cur == victim {
			delete(m.byKey, victim.key)
		}
		evicted = append(evicted, victim)
	}
	m.nextRemuxID++
	remuxID = m.nextRemuxID
	m.activeRemuxes++
	if normPath != "" {
		m.activeRemuxPaths[normPath]++
	}
	m.remuxCancels[remuxID] = activeRemux{
		cancel:     procCancel,
		fileID:     fileID,
		sourcePath: normPath,
	}
	m.inflightWG.Add(1)
	m.mu.Unlock()

	defer func() {
		procCancel()
		m.mu.Lock()
		delete(m.remuxCancels, remuxID)
		if m.activeRemuxes > 0 {
			m.activeRemuxes--
		}
		if normPath != "" {
			if cnt := m.activeRemuxPaths[normPath] - 1; cnt <= 0 {
				delete(m.activeRemuxPaths, normPath)
			} else {
				m.activeRemuxPaths[normPath] = cnt
			}
		}
		m.mu.Unlock()
		m.inflightWG.Done()
	}()

	for _, e := range evicted {
		e.stopAndCleanup()
	}

	args := []string{
		"-hide_banner",
		"-loglevel", "warning",
	}
	if startSec > 0 {
		args = append(args, "-ss", strconv.FormatFloat(startSec, 'f', 3, 64))
	}
	args = append(args,
		"-i", sourcePath,
		"-map", "0:v:0",
		"-map", fmt.Sprintf("0:a:%d?", audioIndex),
		"-c:v", "copy",
		"-c:a", "aac",
		"-ac", "2",
		"-b:a", "192k",
		"-f", "mp4",
		"-movflags", "frag_keyframe+empty_moov+default_base_moof",
		"pipe:1",
	)

	cmd := exec.CommandContext(procCtx, caps.FFmpegPath, args...)
	stderr := newTailBuffer(defaultStderrMaxBytes)
	cmd.Stderr = stderr
	cmd.WaitDelay = 500 * time.Millisecond

	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return fmt.Errorf("remux stdout pipe: %w", err)
	}
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("start ffmpeg remux: %w", err)
	}

	reap := func() error {
		procCancel()
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
		}
		return cmd.Wait()
	}

	bufPtr := remuxBufPool.Get().(*[]byte)
	defer remuxBufPool.Put(bufPtr)
	buf := *bufPtr
	firstN, firstErr := stdout.Read(buf)
	if firstN == 0 {
		waitErr := reap()
		if reqCtx.Err() != nil {
			return reqCtx.Err()
		}
		select {
		case <-m.closeCh:
			return ErrManagerClosed
		default:
		}
		tail := stderr.String()
		if waitErr != nil {
			if tail != "" {
				return fmt.Errorf("ffmpeg remux exited (%w): %s", waitErr, tail)
			}
			return fmt.Errorf("ffmpeg remux exited: %w", waitErr)
		}
		if firstErr != nil && !errors.Is(firstErr, io.EOF) {
			return fmt.Errorf("read remux stream: %w", firstErr)
		}
		if tail != "" {
			return fmt.Errorf("ffmpeg remux produced empty output: %s", tail)
		}
		return errors.New("ffmpeg remux produced empty output")
	}

	rc := http.NewResponseController(w)
	_ = rc.SetWriteDeadline(time.Time{})

	w.Header().Set("Content-Type", "video/mp4")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)

	flusher, canFlush := w.(http.Flusher)
	var unflushed int
	lastFlush := time.Now()

	writeChunk := func(p []byte, forceFlush bool) error {
		if _, wErr := w.Write(p); wErr != nil {
			return wErr
		}
		unflushed += len(p)
		if canFlush && (forceFlush || unflushed >= remuxFlushMinBytes || time.Since(lastFlush) >= remuxFlushMaxInterval) {
			flusher.Flush()
			unflushed = 0
			lastFlush = time.Now()
		}
		return nil
	}

	var writeErr error
	if err := writeChunk(buf[:firstN], true); err != nil {
		writeErr = err
	}

	if writeErr == nil && firstErr == nil {
		for {
			n, rErr := stdout.Read(buf)
			if n > 0 {
				if err := writeChunk(buf[:n], false); err != nil {
					writeErr = err
					break
				}
			}
			if rErr != nil {
				if !errors.Is(rErr, io.EOF) {
					writeErr = rErr
				}
				break
			}
		}
	}
	if writeErr == nil && canFlush && unflushed > 0 {
		flusher.Flush()
	}

	var waitErr error
	if writeErr != nil || procCtx.Err() != nil {
		waitErr = reap()
	} else {
		waitErr = cmd.Wait()
	}

	if reqCtx.Err() != nil {
		return reqCtx.Err()
	}
	select {
	case <-m.closeCh:
		return ErrManagerClosed
	default:
	}
	if writeErr != nil {
		return writeErr
	}
	if waitErr != nil {
		tail := stderr.String()
		if tail != "" {
			return fmt.Errorf("ffmpeg remux exited (%w): %s", waitErr, tail)
		}
		return fmt.Errorf("ffmpeg remux exited: %w", waitErr)
	}
	return nil
}

// ExtractEmbeddedSubtitleVTT extracts an embedded text subtitle stream from sourcePath
// into WebVTT format using ffmpeg with a bounded 20s timeout and 16 MiB output cap.
func (m *Manager) ExtractEmbeddedSubtitleVTT(ctx context.Context, sourcePath string, streamIndex int) ([]byte, error) {
	if m == nil {
		return nil, ErrTranscodeUnavailable
	}
	if ctx == nil {
		ctx = context.Background()
	}

	caps := m.DetectCapabilities()
	if !caps.FFmpegAvailable || caps.FFmpegPath == "" {
		return nil, ErrTranscodeUnavailable
	}

	sourcePath = strings.TrimSpace(sourcePath)
	if sourcePath == "" {
		return nil, errors.New("sourcePath is required")
	}
	if streamIndex < 0 {
		return nil, fmt.Errorf("invalid subtitle stream index: %d", streamIndex)
	}
	srcInfo, err := os.Stat(sourcePath)
	if err != nil {
		return nil, fmt.Errorf("stat source media: %w", err)
	}
	if !srcInfo.Mode().IsRegular() {
		return nil, fmt.Errorf("source media is not a regular file: %s", sourcePath)
	}

	timeout := m.subtitleTimeout
	if timeout <= 0 {
		timeout = defaultSubtitleTimeout
	}
	maxBytes := m.subtitleMaxBytes
	if maxBytes <= 0 {
		maxBytes = defaultSubtitleMaxBytes
	}

	subCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	stopWatch := make(chan struct{})
	defer close(stopWatch)
	go func() {
		select {
		case <-m.closeCh:
			cancel()
		case <-stopWatch:
		}
	}()

	args := []string{
		"-hide_banner",
		"-loglevel", "error",
		"-i", sourcePath,
		"-map", fmt.Sprintf("0:%d", streamIndex),
		"-f", "webvtt",
		"pipe:1",
	}

	cmd := exec.CommandContext(subCtx, caps.FFmpegPath, args...)
	stderr := newTailBuffer(defaultStderrMaxBytes)
	cmd.Stderr = stderr
	cmd.WaitDelay = 500 * time.Millisecond

	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, fmt.Errorf("subtitle stdout pipe: %w", err)
	}
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("start ffmpeg subtitle extraction: %w", err)
	}

	data, readErr := io.ReadAll(io.LimitReader(stdout, maxBytes+1))
	exceeded := int64(len(data)) > maxBytes
	if exceeded {
		cancel()
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
		}
	}
	waitErr := cmd.Wait()

	if exceeded {
		return nil, fmt.Errorf("extracted subtitle exceeds %d byte limit", maxBytes)
	}
	if readErr != nil {
		return nil, fmt.Errorf("read subtitle output: %w", readErr)
	}
	if subCtx.Err() != nil {
		return nil, subCtx.Err()
	}
	if waitErr != nil {
		tail := stderr.String()
		if tail != "" {
			return nil, fmt.Errorf("ffmpeg subtitle extraction failed (%w): %s", waitErr, tail)
		}
		return nil, fmt.Errorf("ffmpeg subtitle extraction failed: %w", waitErr)
	}
	return data, nil
}

// ExtractAllEmbeddedSubtitlesVTT extracts multiple embedded text subtitle streams from
// sourcePath in a SINGLE sequential FFmpeg pass, returning a map from streamIndex to
// raw WebVTT bytes. This avoids re-reading multi-GB MKV/MP4 files for each subtitle track.
func (m *Manager) ExtractAllEmbeddedSubtitlesVTT(ctx context.Context, sourcePath string, streamIndices []int) (map[int][]byte, error) {
	if m == nil {
		return nil, ErrTranscodeUnavailable
	}
	if ctx == nil {
		ctx = context.Background()
	}
	caps := m.DetectCapabilities()
	if !caps.FFmpegAvailable || caps.FFmpegPath == "" {
		return nil, ErrTranscodeUnavailable
	}

	sourcePath = strings.TrimSpace(sourcePath)
	if sourcePath == "" {
		return nil, errors.New("sourcePath is required")
	}
	srcInfo, err := os.Stat(sourcePath)
	if err != nil {
		return nil, fmt.Errorf("stat source media: %w", err)
	}
	if !srcInfo.Mode().IsRegular() {
		return nil, fmt.Errorf("source media is not a regular file: %s", sourcePath)
	}

	// Deduplicate and validate stream indices.
	seen := make(map[int]bool, len(streamIndices))
	cleanIndices := make([]int, 0, len(streamIndices))
	for _, idx := range streamIndices {
		if idx < 0 || seen[idx] {
			continue
		}
		seen[idx] = true
		cleanIndices = append(cleanIndices, idx)
	}
	if len(cleanIndices) == 0 {
		return nil, errors.New("no valid subtitle stream indices provided")
	}

	tmpDir, err := os.MkdirTemp("", "velabox-sub-*")
	if err != nil {
		return nil, fmt.Errorf("create subtitle temp dir: %w", err)
	}
	defer func() { _ = os.RemoveAll(tmpDir) }()

	timeout := m.subtitleTimeout
	if timeout <= 0 {
		timeout = defaultSubtitleTimeout
	}
	maxBytes := m.subtitleMaxBytes
	if maxBytes <= 0 {
		maxBytes = defaultSubtitleMaxBytes
	}

	subCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	stopWatch := make(chan struct{})
	defer close(stopWatch)
	go func() {
		select {
		case <-m.closeCh:
			cancel()
		case <-stopWatch:
		}
	}()

	args := make([]string, 0, 8+len(cleanIndices)*5)
	args = append(args,
		"-hide_banner",
		"-loglevel", "error",
		"-nostdin",
		"-i", sourcePath,
	)
	outPaths := make(map[int]string, len(cleanIndices))
	for _, idx := range cleanIndices {
		outPath := filepath.Join(tmpDir, fmt.Sprintf("%d.vtt", idx))
		outPaths[idx] = outPath
		args = append(args,
			"-map", fmt.Sprintf("0:%d", idx),
			"-f", "webvtt",
			"-y",
			outPath,
		)
	}

	cmd := exec.CommandContext(subCtx, caps.FFmpegPath, args...)
	stderr := newTailBuffer(defaultStderrMaxBytes)
	cmd.Stdout = io.Discard
	cmd.Stderr = stderr
	cmd.WaitDelay = 500 * time.Millisecond

	runErr := cmd.Run()
	if subCtx.Err() != nil {
		return nil, subCtx.Err()
	}

	result := make(map[int][]byte, len(cleanIndices))
	for _, idx := range cleanIndices {
		p := outPaths[idx]
		fi, sErr := os.Stat(p)
		if sErr != nil || fi.Size() <= 0 || fi.Size() > maxBytes {
			continue
		}
		if b, rErr := os.ReadFile(p); rErr == nil && len(b) > 0 {
			result[idx] = b
		}
	}
	if len(result) == 0 {
		if runErr != nil {
			tail := stderr.String()
			if tail != "" {
				return nil, fmt.Errorf("ffmpeg multi-subtitle extraction failed (%w): %s", runErr, tail)
			}
			return nil, fmt.Errorf("ffmpeg multi-subtitle extraction failed: %w", runErr)
		}
		return nil, errors.New("ffmpeg produced no subtitle outputs")
	}
	return result, nil
}

// ExtractVideoThumbnail extracts a single JPEG frame from sourcePath at seekSec (seconds),
// scaling the longer dimension to at most maxDimension pixels without upscaling.
// Concurrency is bounded via a semaphore so bursts of artwork requests never starve the host.
// If seeking past zero fails or returns no image, it retries once from 0s.
func (m *Manager) ExtractVideoThumbnail(ctx context.Context, sourcePath string, seekSec float64, maxDimension int) ([]byte, error) {
	if m == nil {
		return nil, ErrTranscodeUnavailable
	}
	if ctx == nil {
		ctx = context.Background()
	}

	caps := m.DetectCapabilities()
	if !caps.FFmpegAvailable || caps.FFmpegPath == "" {
		return nil, ErrTranscodeUnavailable
	}

	sourcePath = strings.TrimSpace(sourcePath)
	if sourcePath == "" {
		return nil, errors.New("sourcePath is required")
	}
	srcInfo, err := os.Stat(sourcePath)
	if err != nil {
		return nil, fmt.Errorf("stat source media: %w", err)
	}
	if !srcInfo.Mode().IsRegular() {
		return nil, fmt.Errorf("source media is not a regular file: %s", sourcePath)
	}

	if seekSec < 0 || math.IsNaN(seekSec) || math.IsInf(seekSec, 0) {
		seekSec = 0
	}
	if maxDimension <= 0 {
		maxDimension = defaultThumbnailMaxDim
	}
	if maxDimension > 1920 {
		maxDimension = 1920
	}

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil, ErrManagerClosed
	}
	sem := m.thumbSem
	m.inflightWG.Add(1)
	m.mu.Unlock()
	defer m.inflightWG.Done()

	if sem != nil {
		select {
		case sem <- struct{}{}:
			defer func() { <-sem }()
		case <-m.closeCh:
			return nil, ErrManagerClosed
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}

	data, err := m.runFFmpegThumbnail(ctx, caps.FFmpegPath, sourcePath, seekSec, maxDimension)
	if err == nil {
		return data, nil
	}
	if seekSec > 0 && ctx.Err() == nil {
		select {
		case <-m.closeCh:
			return nil, ErrManagerClosed
		default:
		}
		if retryData, retryErr := m.runFFmpegThumbnail(ctx, caps.FFmpegPath, sourcePath, 0, maxDimension); retryErr == nil {
			return retryData, nil
		}
	}
	return nil, err
}

func (m *Manager) runFFmpegThumbnail(ctx context.Context, ffmpegPath, sourcePath string, seekSec float64, maxDimension int) ([]byte, error) {
	timeout := m.thumbnailTimeout
	if timeout <= 0 {
		timeout = defaultThumbnailTimeout
	}
	maxBytes := m.thumbnailMaxBytes
	if maxBytes <= 0 {
		maxBytes = defaultThumbnailMaxBytes
	}

	thumbCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	stopWatch := make(chan struct{})
	defer close(stopWatch)
	go func() {
		select {
		case <-m.closeCh:
			cancel()
		case <-stopWatch:
		}
	}()

	vf := fmt.Sprintf("scale='if(gt(iw,ih),min(%d,iw),-2)':'if(gt(iw,ih),-2,min(%d,ih))',format=yuvj420p", maxDimension, maxDimension)
	args := []string{
		"-hide_banner",
		"-loglevel", "error",
		"-nostdin",
		"-noaccurate_seek",
		"-discard", "nokey",
	}
	if seekSec > 0 {
		args = append(args, "-ss", strconv.FormatFloat(seekSec, 'f', 2, 64))
	}
	args = append(args,
		"-i", sourcePath,
		"-an",
		"-sn",
		"-dn",
		"-threads", "2",
		"-map", "0:v:0",
		"-frames:v", "1",
		"-vf", vf,
		"-q:v", "4",
		"-f", "image2pipe",
		"-vcodec", "mjpeg",
		"pipe:1",
	)

	cmd := exec.CommandContext(thumbCtx, ffmpegPath, args...)
	stderr := newTailBuffer(defaultStderrMaxBytes)
	cmd.Stderr = stderr
	cmd.WaitDelay = 500 * time.Millisecond

	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, fmt.Errorf("thumbnail stdout pipe: %w", err)
	}
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("start ffmpeg thumbnail extraction: %w", err)
	}

	data, readErr := io.ReadAll(io.LimitReader(stdout, maxBytes+1))
	exceeded := int64(len(data)) > maxBytes
	if exceeded {
		cancel()
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
		}
	}
	waitErr := cmd.Wait()

	if exceeded {
		return nil, fmt.Errorf("extracted thumbnail exceeds %d byte limit", maxBytes)
	}
	if readErr != nil {
		return nil, fmt.Errorf("read thumbnail output: %w", readErr)
	}
	if thumbCtx.Err() != nil {
		return nil, thumbCtx.Err()
	}
	if waitErr != nil {
		tail := stderr.String()
		if tail != "" {
			return nil, fmt.Errorf("ffmpeg thumbnail extraction failed (%w): %s", waitErr, tail)
		}
		return nil, fmt.Errorf("ffmpeg thumbnail extraction failed: %w", waitErr)
	}
	if len(data) < 4 || data[0] != 0xFF || data[1] != 0xD8 {
		return nil, errors.New("ffmpeg thumbnail extraction produced invalid jpeg")
	}
	return data, nil
}

// ServeHLSFile validates sessionID & filename against a strict allowlist (zero path traversal),
// updates the session's lastAccess timestamp, sets HLS headers, and serves index.m3u8 or seg_*.ts.
func (m *Manager) ServeHLSFile(w http.ResponseWriter, r *http.Request, sessionID, filename string) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
		return
	}

	if !isValidSessionID(sessionID) || !isValidHLSFilename(filename) {
		http.Error(w, "Invalid HLS path", http.StatusBadRequest)
		return
	}

	m.mu.Lock()
	sess, ok := m.sessions[sessionID]
	var sessDir string
	if ok {
		sess.touch()
		sessDir = sess.dir
	}
	m.mu.Unlock()

	if !ok || sessDir == "" {
		http.NotFound(w, r)
		return
	}

	cleanDir := filepath.Clean(sessDir)
	target := filepath.Clean(filepath.Join(cleanDir, filename))
	if filepath.Dir(target) != cleanDir {
		http.Error(w, "Invalid HLS path", http.StatusBadRequest)
		return
	}

	if filename == "index.m3u8" {
		data, err := os.ReadFile(target)
		if err != nil {
			if os.IsNotExist(err) {
				http.NotFound(w, r)
				return
			}
			http.Error(w, "Failed to read playlist", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/vnd.apple.mpegurl")
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		w.WriteHeader(http.StatusOK)
		if r.Method != http.MethodHead {
			_, _ = w.Write(data)
		}
		return
	}

	f, err := os.Open(target)
	if err != nil {
		if os.IsNotExist(err) {
			http.NotFound(w, r)
			return
		}
		http.Error(w, "Failed to open segment", http.StatusInternalServerError)
		return
	}
	defer func() { _ = f.Close() }()

	stat, err := f.Stat()
	if err != nil || !stat.Mode().IsRegular() {
		http.NotFound(w, r)
		return
	}

	rc := http.NewResponseController(w)
	_ = rc.SetWriteDeadline(time.Time{})

	w.Header().Set("Content-Type", "video/mp2t")
	w.Header().Set("Cache-Control", "public, max-age=3600")
	http.ServeContent(w, r, filename, stat.ModTime(), f)
}

// Start launches the background idle reaper loop that terminates ffmpeg processes
// idle for longer than 60s, removes their temporary directories, enforces cache quota,
// and immediately sweeps any crash-orphaned temp directories from prior runs.
func (m *Manager) Start(ctx context.Context) {
	if ctx == nil {
		ctx = context.Background()
	}
	m.mu.Lock()
	if m.started || m.closed {
		m.mu.Unlock()
		return
	}
	m.started = true
	interval := m.reapInterval
	if interval <= 0 {
		interval = defaultReapInterval
	}
	m.reaperWG.Add(1)
	m.mu.Unlock()

	// Sweep crash-orphaned temp directories from previous runs immediately.
	m.PruneCache(false)

	go func() {
		defer m.reaperWG.Done()
		ticker := time.NewTicker(interval)
		defer ticker.Stop()

		for {
			select {
			case <-ticker.C:
				m.reapIdleSessions()
			case <-ctx.Done():
				m.stopAllSessions()
				return
			case <-m.closeCh:
				m.stopAllSessions()
				return
			}
		}
	}()
}

// Close immediately terminates all running ffmpeg processes (HLS and live remux), waits for
// them to be reaped, and removes all session temp directories so zero zombie processes survive shutdown.
func (m *Manager) Close() error {
	m.closeOnce.Do(func() {
		m.mu.Lock()
		m.closed = true
		close(m.closeCh)
		for _, ar := range m.remuxCancels {
			if ar.cancel != nil {
				ar.cancel()
			}
		}
		m.mu.Unlock()

		m.inflightWG.Wait()
		m.reaperWG.Wait()
		m.stopAllSessions()
	})
	return nil
}

func (m *Manager) effectiveCacheMaxBytes() int64 {
	if m.cacheMaxBytes > 0 {
		return m.cacheMaxBytes
	}
	if m.cfgMgr == nil {
		return 0
	}
	mb := m.cfgMgr.ReadOnly().Media.TranscodeCacheMaxMB
	if mb <= 0 {
		return 0
	}
	return int64(mb) * 1024 * 1024
}

func (m *Manager) reapIdleSessions() {
	now := time.Now()
	var expired []*hlsSession

	m.mu.Lock()
	for id, s := range m.sessions {
		if !s.readyDone {
			continue
		}
		if now.Sub(s.lastAccessTime()) > m.idleTimeout {
			delete(m.sessions, id)
			if cur, ok := m.byKey[s.key]; ok && cur == s {
				delete(m.byKey, s.key)
			}
			expired = append(expired, s)
		}
	}
	remainingSessions := len(m.sessions)
	m.mu.Unlock()

	for _, s := range expired {
		s.stopAndCleanup()
	}

	// Avoid walking CacheDir every 15 seconds when idle with zero active/expired sessions.
	if remainingSessions > 0 || len(expired) > 0 {
		if maxBytes := m.effectiveCacheMaxBytes(); maxBytes > 0 {
			if pathSize(m.CacheDir()) > maxBytes {
				m.PruneCache(false)
			}
		}
	}
}

func (m *Manager) stopAllSessions() {
	m.mu.Lock()
	var all []*hlsSession
	for id, s := range m.sessions {
		all = append(all, s)
		delete(m.sessions, id)
	}
	clear(m.byKey)
	for _, ar := range m.remuxCancels {
		if ar.cancel != nil {
			ar.cancel()
		}
	}
	m.mu.Unlock()

	for _, s := range all {
		s.stopAndCleanup()
	}
}

// PruneCache removes inactive temporary session directories under <DataDir>/media_cache/transcode/
// and enforces TranscodeCacheMaxMB against idle-past-grace sessions while never deleting
// currently active sessions within activeGrace. When dryRun is true, it calculates reclaimable
// bytes and candidate paths without terminating processes or removing files.
func (m *Manager) PruneCache(dryRun bool) (int64, []string) {
	cacheDir := m.CacheDir()
	entries, err := os.ReadDir(cacheDir)
	if err != nil {
		return 0, nil
	}

	type survivingDir struct {
		name       string
		fullPath   string
		size       int64
		lastAccess time.Time
		evictable  bool
	}

	now := time.Now()
	var (
		freed          int64
		deleted        []string
		surviving      []survivingDir
		survivingBytes int64
	)

	for _, entry := range entries {
		name := entry.Name()
		fullPath := filepath.Join(cacheDir, name)

		var expiredSess *hlsSession
		var keep bool
		var lastAcc time.Time
		var evictable bool

		m.mu.Lock()
		if sess, ok := m.sessions[name]; ok {
			lastAcc = sess.lastAccessTime()
			if !sess.readyDone || now.Sub(lastAcc) <= m.idleTimeout {
				// Currently tracked session within idleTimeout.
				keep = true
				evictable = sess.readyDone && now.Sub(lastAcc) >= m.activeGrace
			} else if !dryRun {
				// Idle past idleTimeout: eligible for immediate pruning.
				delete(m.sessions, name)
				if cur, exists := m.byKey[sess.key]; exists && cur == sess {
					delete(m.byKey, sess.key)
				}
				expiredSess = sess
			}
		}
		m.mu.Unlock()

		size := pathSize(fullPath)
		if keep {
			survivingBytes += size
			surviving = append(surviving, survivingDir{
				name:       name,
				fullPath:   fullPath,
				size:       size,
				lastAccess: lastAcc,
				evictable:  evictable,
			})
			continue
		}

		if dryRun {
			freed += size
			deleted = append(deleted, fullPath)
			continue
		}

		if expiredSess != nil {
			expiredSess.stopAndCleanup()
		}
		if err := os.RemoveAll(fullPath); err == nil {
			freed += size
			deleted = append(deleted, fullPath)
		}
	}

	// Enforce TranscodeCacheMaxMB by evicting oldest idle-past-grace sessions if over quota.
	if maxBytes := m.effectiveCacheMaxBytes(); maxBytes > 0 && survivingBytes > maxBytes {
		sort.Slice(surviving, func(i, j int) bool {
			if !surviving[i].lastAccess.Equal(surviving[j].lastAccess) {
				return surviving[i].lastAccess.Before(surviving[j].lastAccess)
			}
			return surviving[i].name < surviving[j].name
		})
		for _, sd := range surviving {
			if survivingBytes <= maxBytes {
				break
			}
			if !sd.evictable {
				continue
			}
			if dryRun {
				freed += sd.size
				deleted = append(deleted, sd.fullPath)
				survivingBytes -= sd.size
				continue
			}

			var victim *hlsSession
			m.mu.Lock()
			if sess, ok := m.sessions[sd.name]; ok && sess.readyDone && time.Since(sess.lastAccessTime()) >= m.activeGrace {
				delete(m.sessions, sd.name)
				if cur, exists := m.byKey[sess.key]; exists && cur == sess {
					delete(m.byKey, sess.key)
				}
				victim = sess
			}
			m.mu.Unlock()

			if victim == nil {
				continue
			}
			victim.stopAndCleanup()
			_ = os.RemoveAll(sd.fullPath)
			freed += sd.size
			deleted = append(deleted, sd.fullPath)
			survivingBytes -= sd.size
		}
	}

	return freed, deleted
}

func isValidSessionID(id string) bool {
	return sessionIDPattern.MatchString(id)
}

func isValidHLSFilename(name string) bool {
	if name == "index.m3u8" {
		return true
	}
	return segmentFilePattern.MatchString(name)
}

func generateSessionID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}

func playlistHasReadySegment(dir, playlistPath string) bool {
	data, err := os.ReadFile(playlistPath)
	if err != nil || len(data) == 0 {
		return false
	}
	if !bytes.Contains(data, []byte("#EXTM3U")) {
		return false
	}
	for _, rawLine := range strings.Split(string(data), "\n") {
		line := strings.TrimSpace(rawLine)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if !segmentFilePattern.MatchString(line) {
			continue
		}
		info, statErr := os.Stat(filepath.Join(dir, line))
		if statErr == nil && info.Mode().IsRegular() && info.Size() > 0 {
			return true
		}
	}
	return false
}

func pathSize(root string) int64 {
	var total int64
	_ = filepath.WalkDir(root, func(_ string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		if info, infoErr := d.Info(); infoErr == nil {
			total += info.Size()
		}
		return nil
	})
	return total
}

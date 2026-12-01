package updater

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	// DefaultFeedURL is the official VelaCloud release manifest endpoint for VelaBox.
	DefaultFeedURL = "https://download.velacloud.app/velabox/latest.json"
	// EnvUpdateURL optionally overrides the update manifest URL via environment variable.
	EnvUpdateURL = "VELABOX_UPDATE_URL"
	// EnvAllowDockerSelfUpdate explicitly opts in to in-container binary self-updates when set to "true".
	EnvAllowDockerSelfUpdate = "VELABOX_ALLOW_DOCKER_SELF_UPDATE"
	// SupportedSchemaVersion is the manifest schema version understood by this updater.
	SupportedSchemaVersion = 1

	defaultCheckTimeout     = 20 * time.Second
	defaultDownloadTimeout  = 10 * time.Minute
	defaultSmokeTestTimeout = 3 * time.Second
	defaultRestartDelay     = 1200 * time.Millisecond
	progressSyncInterval    = 100 * time.Millisecond
	maxHTTPRedirects        = 5
)

// Status represents the lifecycle state of the updater state machine.
type Status string

const (
	StatusIdle           Status = "idle"
	StatusChecking       Status = "checking"
	StatusUpToDate       Status = "up_to_date"
	StatusAvailable      Status = "available"
	StatusComingSoon     Status = "coming_soon"
	StatusDownloading    Status = "downloading"
	StatusVerifying      Status = "verifying"
	StatusReadyToRestart Status = "ready_to_restart"
	StatusError          Status = "error"
)

var (
	// ErrUpdateInProgress is returned when an update apply is already executing.
	ErrUpdateInProgress = errors.New("update apply already in progress")
	// ErrNoUpdateAvailable is returned when ApplyUpdate is invoked without an installable update.
	ErrNoUpdateAvailable = errors.New("no update available")
	// ErrPlatformComingSoon is returned when ApplyUpdate is invoked while the current platform is coming_soon.
	ErrPlatformComingSoon = errors.New("release for current platform is coming soon")
	// ErrDockerReadOnly is returned when running in a Docker container where self-update is disabled or read-only.
	ErrDockerReadOnly = errors.New("docker executable directory is not writable")
	// ErrNotWritable is returned when the target executable directory cannot be written.
	ErrNotWritable = errors.New("executable directory is not writable")
	// ErrBinaryDeleted is returned when /proc/self/exe indicates the binary was already replaced on disk.
	ErrBinaryDeleted = errors.New("binary was already replaced on disk; restart required")
	// ErrShutdown is returned when an operation is attempted while the updater Manager is shutting down.
	ErrShutdown = errors.New("updater is shutting down")
)

// ReleaseNotes contains bilingual release notes from the unified VelaCloud manifest.
type ReleaseNotes struct {
	ZH string `json:"zh"`
	EN string `json:"en"`
}

// PlatformAsset describes a downloadable binary artifact for a single os-arch target.
type PlatformAsset struct {
	Status   string `json:"status"`
	URL      string `json:"url"`
	Filename string `json:"filename"`
	SHA256   string `json:"sha256"`
	Size     int64  `json:"size"`
	Format   string `json:"format"`
}

// Manifest represents the VelaCloud unified Auto-Update manifest (schema_version: 1).
type Manifest struct {
	SchemaVersion   int                      `json:"schema_version"`
	Product         string                   `json:"product"`
	DisplayName     string                   `json:"display_name"`
	Channel         string                   `json:"channel"`
	Version         string                   `json:"version"`
	PublishedAt     string                   `json:"published_at"`
	ReleaseNotes    ReleaseNotes             `json:"release_notes"`
	HomepageURL     string                   `json:"homepage_url"`
	DownloadPageURL string                   `json:"download_page_url"`
	Mandatory       bool                     `json:"mandatory"`
	Platforms       map[string]PlatformAsset `json:"platforms"`
}

// ReleaseInfo exposes relevant metadata for the latest manifest release in API snapshots.
type ReleaseInfo struct {
	Version         string         `json:"version"`
	Channel         string         `json:"channel,omitempty"`
	PublishedAt     string         `json:"published_at,omitempty"`
	ReleaseNotes    ReleaseNotes   `json:"release_notes"`
	HomepageURL     string         `json:"homepage_url,omitempty"`
	DownloadPageURL string         `json:"download_page_url,omitempty"`
	Mandatory       bool           `json:"mandatory"`
	Platform        *PlatformAsset `json:"platform,omitempty"`
}

// DownloadProgress tracks live streaming binary download progress.
type DownloadProgress struct {
	BytesDownloaded int64   `json:"bytes_downloaded"`
	TotalBytes      int64   `json:"total_bytes"`
	Percent         float64 `json:"percent"`
}

// Settings holds runtime auto-update configuration decoupled from YAML/config package imports.
type Settings struct {
	Enabled            bool   `json:"enabled"`
	CheckIntervalHours int    `json:"check_interval_hours"`
	AutoApply          bool   `json:"auto_apply"`
	Channel            string `json:"channel"`
	FeedURL            string `json:"feed_url"`
	SkippedVersion     string `json:"skipped_version,omitempty"`
}

// DefaultSettings returns conservative NAS-friendly defaults.
func DefaultSettings() Settings {
	return Settings{
		Enabled:            true,
		CheckIntervalHours: 24,
		AutoApply:          false,
		Channel:            "stable",
		FeedURL:            "",
	}
}

// Snapshot is the thread-safe point-in-time status returned by the updater API.
type Snapshot struct {
	CurrentVersion  string           `json:"current_version"`
	Platform        string           `json:"platform"`
	RunningInDocker bool             `json:"running_in_docker"`
	CanSelfUpdate   bool             `json:"can_self_update"`
	SelfUpdateHint  string           `json:"self_update_hint,omitempty"`
	FeedURL         string           `json:"feed_url"`
	Config          Settings         `json:"config"`
	Status          Status           `json:"status"`
	UpdateAvailable bool             `json:"update_available"`
	ApplyRunning    bool             `json:"apply_running,omitempty"`
	LastCheckedAt   *time.Time       `json:"last_checked_at,omitempty"`
	SkippedVersion  string           `json:"skipped_version,omitempty"`
	Latest          *ReleaseInfo     `json:"latest,omitempty"`
	Progress        DownloadProgress `json:"progress"`
	Error           string           `json:"error,omitempty"`
}

type checkFlight struct {
	done    chan struct{}
	snap    Snapshot
	err     error
	waiters int
	cancel  context.CancelFunc
}

// Option customizes a Manager instance.
type Option func(*Manager)

// WithConfigProvider injects a live configuration reader.
func WithConfigProvider(fn func() Settings) Option {
	return func(m *Manager) {
		if fn != nil {
			m.configProvider = fn
		}
	}
}

// WithHTTPClient injects a custom base HTTP client (its Transport is reused with fail-closed redirect validation).
func WithHTTPClient(c *http.Client) Option {
	return func(m *Manager) {
		if c != nil {
			m.baseClient = c
		}
	}
}

// WithPlatform overrides the runtime OS and architecture (useful in deterministic tests).
func WithPlatform(goos, goarch string) Option {
	return func(m *Manager) {
		if goos != "" {
			m.targetOS = strings.ToLower(strings.TrimSpace(goos))
		}
		if goarch != "" {
			m.targetArch = strings.ToLower(strings.TrimSpace(goarch))
		}
	}
}

// WithExecutablePath overrides os.Executable lookup (useful in temp-file swap tests).
func WithExecutablePath(fn func() (string, error)) Option {
	return func(m *Manager) {
		if fn != nil {
			m.exePathFn = fn
		}
	}
}

// WithDockerDetector overrides container detection (useful in tests).
func WithDockerDetector(fn func() bool) Option {
	return func(m *Manager) {
		if fn != nil {
			m.dockerDetector = fn
		}
	}
}

// WithRestartHook registers an optional callback invoked after a successful self-update when restart=true.
func WithRestartHook(fn func()) Option {
	return func(m *Manager) {
		m.restartHook = fn
	}
}

// WithRestartDelay sets the delay before invoking the restart hook after ApplyUpdate completes.
func WithRestartDelay(d time.Duration) Option {
	return func(m *Manager) {
		if d >= 0 {
			m.restartDelay = d
		}
	}
}

// WithEnvLookup overrides environment variable lookup (defaults to os.Getenv).
func WithEnvLookup(fn func(string) string) Option {
	return func(m *Manager) {
		if fn != nil {
			m.envLookup = fn
		}
	}
}

// WithMaxBinaryBytes overrides the maximum allowed binary download size (defaults to 200 MiB).
func WithMaxBinaryBytes(limit int64) Option {
	return func(m *Manager) {
		if limit > 0 {
			m.maxBinaryBytes = limit
		}
	}
}

// WithCheckTimeout overrides manifest fetch timeout (defaults to 20s).
func WithCheckTimeout(d time.Duration) Option {
	return func(m *Manager) {
		if d > 0 {
			m.checkTimeout = d
		}
	}
}

// WithDownloadTimeout overrides binary download timeout (defaults to 10m).
func WithDownloadTimeout(d time.Duration) Option {
	return func(m *Manager) {
		if d > 0 {
			m.downloadTimeout = d
		}
	}
}

// WithSmokeTest overrides the pre-swap executable smoke test (pass nil to disable, or DefaultSmokeTest to force enable).
func WithSmokeTest(fn func(ctx context.Context, binaryPath string) error) Option {
	return func(m *Manager) {
		m.smokeTestFn = fn
		m.smokeTestSet = true
	}
}

// DefaultSmokeTest runs "<binaryPath> -version" with a 3-second timeout to verify the downloaded
// binary executes cleanly on the current host before replacing the existing executable.
func DefaultSmokeTest(ctx context.Context, binaryPath string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	smokeCtx, cancel := context.WithTimeout(ctx, defaultSmokeTestTimeout)
	defer cancel()

	cmd := exec.CommandContext(smokeCtx, binaryPath, "-version")
	cmd.Dir = filepath.Dir(binaryPath)
	cmd.Env = os.Environ()
	out, err := cmd.CombinedOutput()
	if err != nil {
		trimmed := strings.TrimSpace(string(out))
		if trimmed != "" {
			return fmt.Errorf("%w: pre-swap -version smoke test failed: %v (%s)", ErrSecurityViolation, err, trimmed)
		}
		return fmt.Errorf("%w: pre-swap -version smoke test failed: %v", ErrSecurityViolation, err)
	}
	if strings.TrimSpace(string(out)) == "" {
		return fmt.Errorf("%w: pre-swap -version smoke test produced empty output", ErrSecurityViolation)
	}
	return nil
}

func isRunningUnderGoTest() bool {
	if flag.Lookup("test.v") != nil {
		return true
	}
	if len(os.Args) > 0 && strings.HasSuffix(os.Args[0], ".test") {
		return true
	}
	return false
}

// Manager coordinates manifest checking, state tracking, verification, and atomic binary self-update.
type Manager struct {
	currentVersion  string
	targetOS        string
	targetArch      string
	runningInDocker bool

	configProvider  func() Settings
	baseClient      *http.Client
	exePathFn       func() (string, error)
	dockerDetector  func() bool
	envLookup       func(string) string
	restartHook     func()
	restartDelay    time.Duration
	maxBinaryBytes  int64
	checkTimeout    time.Duration
	downloadTimeout time.Duration
	smokeTestFn     func(ctx context.Context, binaryPath string) error
	smokeTestSet    bool

	shutdownCtx    context.Context
	shutdownCancel context.CancelFunc
	applyWG        sync.WaitGroup

	dlBytes atomic.Int64
	dlTotal atomic.Int64

	mu                 sync.Mutex
	status             Status
	lastCheckedAt      time.Time
	lastETag           string
	lastFeedURL        string
	lastManifest       *Manifest
	latest             *ReleaseInfo
	skippedVersion     string
	progress           DownloadProgress
	lastErr            string
	checkFlight        *checkFlight
	applyRunning       bool
	applyCancel        context.CancelFunc
	applyDone          chan struct{}
	applyCanceled      bool
	restartTimer       *time.Timer
	cachedExePath      string
	cachedExeErr       error
	cachedCanUpdate    bool
	cachedUpdateHint   string
	lastAppliedExePath string
}

// NewManager creates a thread-safe updater Manager for the given currentVersion.
func NewManager(currentVersion string, opts ...Option) *Manager {
	shutdownCtx, shutdownCancel := context.WithCancel(context.Background())
	m := &Manager{
		currentVersion:  strings.TrimSpace(currentVersion),
		targetOS:        runtime.GOOS,
		targetArch:      runtime.GOARCH,
		configProvider:  DefaultSettings,
		baseClient:      &http.Client{},
		exePathFn:       os.Executable,
		dockerDetector:  DetectRunningInDocker,
		envLookup:       os.Getenv,
		restartDelay:    defaultRestartDelay,
		maxBinaryBytes:  MaxBinaryBytes,
		checkTimeout:    defaultCheckTimeout,
		downloadTimeout: defaultDownloadTimeout,
		shutdownCtx:     shutdownCtx,
		shutdownCancel:  shutdownCancel,
		status:          StatusIdle,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(m)
		}
	}
	if m.currentVersion == "" {
		m.currentVersion = "dev"
	}
	m.runningInDocker = m.dockerDetector()
	initialCfg := m.readSettings()
	if skip := strings.TrimSpace(initialCfg.SkippedVersion); skip != "" {
		m.skippedVersion = NormalizeVersion(skip)
	}
	m.refreshCapability()
	return m
}

// ExecutablePath returns the cached executable path (preferring the last atomically replaced path)
// so callers can re-exec cleanly even after /proc/self/exe transitions to " (deleted)" on Linux.
func (m *Manager) ExecutablePath() string {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.lastAppliedExePath != "" {
		return m.lastAppliedExePath
	}
	return m.cachedExePath
}

// Shutdown cancels any in-progress async apply or pending restart timer and waits for background apply goroutines.
func (m *Manager) Shutdown() {
	if m.shutdownCancel != nil {
		m.shutdownCancel()
	}
	m.mu.Lock()
	if m.restartTimer != nil {
		m.restartTimer.Stop()
		m.restartTimer = nil
	}
	cancel := m.applyCancel
	m.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	m.applyWG.Wait()
}

func (m *Manager) shouldRunSmokeTest() (func(ctx context.Context, binaryPath string) error, bool) {
	if m.smokeTestSet {
		return m.smokeTestFn, m.smokeTestFn != nil
	}
	if m.targetOS == runtime.GOOS && m.targetArch == runtime.GOARCH && !isRunningUnderGoTest() {
		return DefaultSmokeTest, true
	}
	return nil, false
}

func (m *Manager) allowDockerSelfUpdate() bool {
	if m.envLookup == nil {
		return false
	}
	v := strings.TrimSpace(m.envLookup(EnvAllowDockerSelfUpdate))
	return strings.EqualFold(v, "true") || v == "1"
}

// Platform returns the target "<os>-<arch>" key.
func (m *Manager) Platform() string {
	return m.targetOS + "-" + m.targetArch
}

// SyncFromConfig reconciles in-memory skip/ETag state when runtime configuration changes.
func (m *Manager) SyncFromConfig() {
	cfg := m.readSettings()
	nextFeed := m.effectiveFeedURLFromSettings(cfg)

	m.mu.Lock()
	if skip := strings.TrimSpace(cfg.SkippedVersion); skip != "" {
		m.skippedVersion = NormalizeVersion(skip)
	} else {
		m.skippedVersion = ""
	}
	if m.lastFeedURL != "" && m.lastFeedURL != nextFeed {
		m.lastETag = ""
	}
	m.mu.Unlock()
	m.refreshCapability()
}

func (m *Manager) readSettings() Settings {
	cfg := DefaultSettings()
	if m.configProvider != nil {
		cfg = m.configProvider()
	}
	if cfg.CheckIntervalHours <= 0 {
		cfg.CheckIntervalHours = 24
	}
	cfg.Channel = strings.ToLower(strings.TrimSpace(cfg.Channel))
	if cfg.Channel == "" {
		cfg.Channel = "stable"
	}
	cfg.FeedURL = strings.TrimSpace(cfg.FeedURL)
	cfg.SkippedVersion = strings.TrimSpace(cfg.SkippedVersion)
	return cfg
}

func (m *Manager) effectiveFeedURLFromSettings(cfg Settings) string {
	if m.envLookup != nil {
		if v := strings.TrimSpace(m.envLookup(EnvUpdateURL)); v != "" {
			return v
		}
	}
	if cfg.FeedURL != "" {
		return cfg.FeedURL
	}
	return DefaultFeedURL
}

// EffectiveFeedURL resolves the active manifest feed URL (env override > config > default).
func (m *Manager) EffectiveFeedURL() string {
	return m.effectiveFeedURLFromSettings(m.readSettings())
}

// Status returns a consistent point-in-time snapshot of the updater state.
func (m *Manager) Status() Snapshot {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.snapshotLocked()
}

// HasUpdateAvailable reports whether a non-skipped update is currently available.
func (m *Manager) HasUpdateAvailable() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.updateAvailableLocked()
}

func (m *Manager) updateAvailableLocked() bool {
	if m.status != StatusAvailable || m.latest == nil {
		return false
	}
	if m.latest.Mandatory {
		return true
	}
	if m.skippedVersion != "" && SameVersion(m.latest.Version, m.skippedVersion) {
		return false
	}
	return true
}

func (m *Manager) evaluateCapability(exePath string, exeErr error) (bool, string) {
	if m.runningInDocker && !m.allowDockerSelfUpdate() {
		return false, "当前运行在 Docker 容器环境中，已禁用容器内二进制自更新（容器重建会被镜像还原）；请通过拉取最新镜像升级（docker compose pull && docker compose up -d）"
	}
	if exeErr != nil {
		if errors.Is(exeErr, ErrBinaryDeleted) {
			return false, "当前运行中的二进制文件已在磁盘上被替换，请先重启 VelaBox 服务后再执行更新"
		}
		if m.runningInDocker {
			return false, "Docker 容器环境中无法定位可执行文件，请通过拉取新镜像升级（docker compose pull && docker compose up -d）"
		}
		return false, fmt.Sprintf("无法定位当前可执行文件：%v", exeErr)
	}
	if !isDirWritable(filepath.Dir(exePath)) {
		if m.runningInDocker {
			return false, "当前运行在 Docker 容器中且程序目录不可写，请通过更新容器镜像升级（docker compose pull && docker compose up -d）"
		}
		return false, fmt.Sprintf("程序所在目录 %s 不可写，请检查目录权限或手动替换二进制文件", filepath.Dir(exePath))
	}
	if m.runningInDocker {
		return true, "已通过 VELABOX_ALLOW_DOCKER_SELF_UPDATE 启用容器内自更新，注意容器重建后二进制覆盖会被镜像还原；推荐优先通过 docker compose pull && docker compose up -d 升级"
	}
	return true, ""
}

// refreshCapability probes the executable path and directory writability outside m.mu and caches the result.
func (m *Manager) refreshCapability() (exePath string, exeErr error, canSelfUpdate bool, hint string) {
	exePath, exeErr = m.resolveExecutablePath()
	canSelfUpdate, hint = m.evaluateCapability(exePath, exeErr)
	m.mu.Lock()
	m.cachedExePath = exePath
	m.cachedExeErr = exeErr
	m.cachedCanUpdate = canSelfUpdate
	m.cachedUpdateHint = hint
	m.mu.Unlock()
	return exePath, exeErr, canSelfUpdate, hint
}

func buildDownloadProgress(written, total int64, completed bool) DownloadProgress {
	var pct float64
	if completed {
		pct = 100
		if total <= 0 {
			total = written
		}
	} else if total > 0 {
		pct = float64(written) * 100 / float64(total)
		if pct > 99.9 {
			pct = 99.9
		}
	}
	return DownloadProgress{
		BytesDownloaded: written,
		TotalBytes:      total,
		Percent:         pct,
	}
}

func (m *Manager) snapshotLocked() Snapshot {
	cfg := m.readSettings()
	feedURL := m.effectiveFeedURLFromSettings(cfg)

	var checkedAt *time.Time
	if !m.lastCheckedAt.IsZero() {
		t := m.lastCheckedAt
		checkedAt = &t
	}

	var latestCopy *ReleaseInfo
	if m.latest != nil {
		cp := *m.latest
		if m.latest.Platform != nil {
			p := *m.latest.Platform
			cp.Platform = &p
		}
		latestCopy = &cp
	}

	prog := m.progress
	if m.status == StatusDownloading {
		liveBytes := m.dlBytes.Load()
		liveTotal := m.dlTotal.Load()
		if liveBytes > prog.BytesDownloaded || (liveTotal > 0 && prog.TotalBytes == 0) {
			if liveBytes < prog.BytesDownloaded {
				liveBytes = prog.BytesDownloaded
			}
			if liveTotal <= 0 {
				liveTotal = prog.TotalBytes
			}
			prog = buildDownloadProgress(liveBytes, liveTotal, false)
		}
	}

	cfg.SkippedVersion = m.skippedVersion

	return Snapshot{
		CurrentVersion:  m.currentVersion,
		Platform:        m.Platform(),
		RunningInDocker: m.runningInDocker,
		CanSelfUpdate:   m.cachedCanUpdate,
		SelfUpdateHint:  m.cachedUpdateHint,
		FeedURL:         feedURL,
		Config:          cfg,
		Status:          m.status,
		UpdateAvailable: m.updateAvailableLocked(),
		ApplyRunning:    m.applyRunning,
		LastCheckedAt:   checkedAt,
		SkippedVersion:  m.skippedVersion,
		Latest:          latestCopy,
		Progress:        prog,
		Error:           m.lastErr,
	}
}

// SkipVersion marks a semantic version as skipped (or clears the skip if version is empty).
func (m *Manager) SkipVersion(version string) (Snapshot, error) {
	trimmed := strings.TrimSpace(version)
	normalized := ""
	if trimmed != "" {
		v, err := ParseSemVer(trimmed)
		if err != nil {
			return m.Status(), fmt.Errorf("invalid version to skip %q: %w", trimmed, err)
		}
		normalized = v.String()
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	m.skippedVersion = normalized
	return m.snapshotLocked(), nil
}

// Check fetches the release manifest and updates state. Concurrent calls coalesce into a single HTTP request.
func (m *Manager) Check(ctx context.Context) (Snapshot, error) {
	if ctx == nil {
		ctx = context.Background()
	}

	m.mu.Lock()
	if m.applyRunning {
		snap := m.snapshotLocked()
		m.mu.Unlock()
		return snap, nil
	}
	if f := m.checkFlight; f != nil {
		f.waiters++
		m.mu.Unlock()
		return m.waitCheckFlight(ctx, f)
	}

	flightCtx, cancel := context.WithTimeout(context.Background(), m.checkTimeout)
	f := &checkFlight{
		done:    make(chan struct{}),
		waiters: 1,
		cancel:  cancel,
	}
	m.checkFlight = f
	m.status = StatusChecking
	m.lastErr = ""
	m.mu.Unlock()

	go func() {
		defer cancel()
		snap, err := m.performCheck(flightCtx)
		m.mu.Lock()
		f.snap = snap
		f.err = err
		if m.checkFlight == f {
			m.checkFlight = nil
		}
		close(f.done)
		m.mu.Unlock()
	}()

	return m.waitCheckFlight(ctx, f)
}

func (m *Manager) waitCheckFlight(ctx context.Context, f *checkFlight) (Snapshot, error) {
	select {
	case <-f.done:
		return f.snap, f.err
	case <-ctx.Done():
		m.mu.Lock()
		f.waiters--
		if f.waiters == 0 {
			if m.checkFlight == f {
				m.checkFlight = nil
			}
			f.cancel()
		}
		snap := m.snapshotLocked()
		m.mu.Unlock()
		return snap, ctx.Err()
	}
}

func (m *Manager) newPinnedHTTPClient(feedURL *url.URL, timeout time.Duration) *http.Client {
	client := &http.Client{
		Timeout: timeout,
	}
	if m.baseClient != nil {
		client.Transport = m.baseClient.Transport
		client.Jar = m.baseClient.Jar
	}
	client.CheckRedirect = func(req *http.Request, via []*http.Request) error {
		if len(via) >= maxHTTPRedirects {
			return fmt.Errorf("%w: stopped after %d redirects", ErrSecurityViolation, maxHTTPRedirects)
		}
		if _, err := ValidateDownloadURL(req.URL.String(), feedURL); err != nil {
			return fmt.Errorf("redirect blocked: %w", err)
		}
		return nil
	}
	return client
}

func (m *Manager) performCheck(ctx context.Context) (Snapshot, error) {
	m.refreshCapability()

	rawFeedURL := m.EffectiveFeedURL()
	feedURL, err := ValidateFeedURL(rawFeedURL)
	if err != nil {
		return m.recordCheckError(err)
	}

	m.mu.Lock()
	prevETag := m.lastETag
	prevFeedURL := m.lastFeedURL
	prevManifest := m.lastManifest
	m.mu.Unlock()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, feedURL.String(), nil)
	if err != nil {
		return m.recordCheckError(fmt.Errorf("create update check request: %w", err))
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", fmt.Sprintf("VelaBox/%s (%s)", m.currentVersion, m.Platform()))
	if prevETag != "" && prevFeedURL == rawFeedURL && prevManifest != nil {
		req.Header.Set("If-None-Match", prevETag)
	}

	client := m.newPinnedHTTPClient(feedURL, m.checkTimeout)
	resp, err := client.Do(req)
	if err != nil {
		return m.recordCheckError(fmt.Errorf("fetch update manifest: %w", err))
	}
	defer resp.Body.Close()

	now := time.Now().UTC()

	if resp.StatusCode == http.StatusNotModified {
		if prevManifest == nil {
			return m.recordCheckError(errors.New("update feed returned 304 Not Modified without cached manifest"))
		}
		return m.evaluateAndStoreManifest(prevManifest, feedURL, rawFeedURL, prevETag, now)
	}

	if resp.StatusCode != http.StatusOK {
		snippet, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		msg := strings.TrimSpace(string(snippet))
		if msg != "" {
			return m.recordCheckError(fmt.Errorf("update feed returned HTTP %d: %s", resp.StatusCode, msg))
		}
		return m.recordCheckError(fmt.Errorf("update feed returned HTTP %d", resp.StatusCode))
	}

	body, err := io.ReadAll(io.LimitReader(resp.Body, MaxManifestBytes+1))
	if err != nil {
		return m.recordCheckError(fmt.Errorf("read update manifest: %w", err))
	}
	if int64(len(body)) > MaxManifestBytes {
		return m.recordCheckError(fmt.Errorf("%w: update manifest exceeds maximum size (%d bytes)", ErrSecurityViolation, MaxManifestBytes))
	}

	var manifest Manifest
	if err := json.Unmarshal(body, &manifest); err != nil {
		return m.recordCheckError(fmt.Errorf("parse update manifest JSON: %w", err))
	}

	etag := strings.TrimSpace(resp.Header.Get("ETag"))
	return m.evaluateAndStoreManifest(&manifest, feedURL, rawFeedURL, etag, now)
}

func (m *Manager) evaluateAndStoreManifest(manifest *Manifest, feedURL *url.URL, rawFeedURL, etag string, checkedAt time.Time) (Snapshot, error) {
	if manifest.SchemaVersion != SupportedSchemaVersion {
		return m.recordCheckError(fmt.Errorf("unsupported manifest schema_version %d (expected %d)", manifest.SchemaVersion, SupportedSchemaVersion))
	}
	if prod := strings.TrimSpace(manifest.Product); !strings.EqualFold(prod, "velabox") {
		return m.recordCheckError(fmt.Errorf("%w: manifest product %q does not match velabox", ErrSecurityViolation, prod))
	}
	remoteVer, err := ParseSemVer(manifest.Version)
	if err != nil {
		return m.recordCheckError(fmt.Errorf("invalid manifest version %q: %w", manifest.Version, err))
	}

	manifestCopy := *manifest
	manifestCopy.Version = remoteVer.String()
	if manifest.Platforms != nil {
		manifestCopy.Platforms = make(map[string]PlatformAsset, len(manifest.Platforms))
		for k, v := range manifest.Platforms {
			manifestCopy.Platforms[k] = v
		}
	}

	platformKey := m.Platform()
	asset, hasPlatform := manifestCopy.Platforms[platformKey]
	var assetPtr *PlatformAsset
	if hasPlatform {
		a := asset
		assetPtr = &a
	}

	info := &ReleaseInfo{
		Version:         manifestCopy.Version,
		Channel:         strings.TrimSpace(manifestCopy.Channel),
		PublishedAt:     strings.TrimSpace(manifestCopy.PublishedAt),
		ReleaseNotes:    manifestCopy.ReleaseNotes,
		HomepageURL:     strings.TrimSpace(manifestCopy.HomepageURL),
		DownloadPageURL: strings.TrimSpace(manifestCopy.DownloadPageURL),
		Mandatory:       manifestCopy.Mandatory,
		Platform:        assetPtr,
	}

	// Compare semantic version BEFORE checking coming_soon so an already up-to-date host
	// never reports coming_soon when current >= manifest.version.
	cmp, err := CompareSemVer(manifestCopy.Version, m.currentVersion)
	if err != nil {
		return m.recordCheckError(fmt.Errorf("compare remote version %q against current %q: %w", manifestCopy.Version, m.currentVersion, err))
	}
	if cmp <= 0 {
		m.mu.Lock()
		m.lastCheckedAt = checkedAt
		m.lastETag = etag
		m.lastFeedURL = rawFeedURL
		m.lastManifest = &manifestCopy
		m.latest = info
		m.status = StatusUpToDate
		m.lastErr = ""
		snap := m.snapshotLocked()
		m.mu.Unlock()
		return snap, nil
	}

	assetStatus := strings.ToLower(strings.TrimSpace(asset.Status))
	if !hasPlatform || assetStatus == "coming_soon" {
		m.mu.Lock()
		m.lastCheckedAt = checkedAt
		m.lastETag = etag
		m.lastFeedURL = rawFeedURL
		m.lastManifest = &manifestCopy
		m.latest = info
		m.status = StatusComingSoon
		m.lastErr = ""
		snap := m.snapshotLocked()
		m.mu.Unlock()
		return snap, nil
	}

	// Remote version is strictly newer; verify asset availability & fail-closed security fields.
	switch assetStatus {
	case "", "available", "ready", "published", "stable":
	default:
		// Gracefully treat unknown/unreleased platform statuses as coming_soon rather than crashing.
		m.mu.Lock()
		m.lastCheckedAt = checkedAt
		m.lastETag = etag
		m.lastFeedURL = rawFeedURL
		m.lastManifest = &manifestCopy
		m.latest = info
		m.status = StatusComingSoon
		m.lastErr = ""
		snap := m.snapshotLocked()
		m.mu.Unlock()
		return snap, nil
	}

	if _, err := ValidateDownloadURL(asset.URL, feedURL); err != nil {
		return m.recordCheckError(err)
	}
	normalizedSHA, err := ValidateSHA256Hex(asset.SHA256)
	if err != nil {
		return m.recordCheckError(err)
	}
	if err := ValidateAssetFormat(asset.Format); err != nil {
		return m.recordCheckError(err)
	}
	if asset.Size < 0 || asset.Size > m.maxBinaryBytes {
		return m.recordCheckError(fmt.Errorf("%w: manifest binary size %d exceeds allowed limit %d", ErrSecurityViolation, asset.Size, m.maxBinaryBytes))
	}

	asset.SHA256 = normalizedSHA
	manifestCopy.Platforms[platformKey] = asset
	assetCopy := asset
	info.Platform = &assetCopy

	m.mu.Lock()
	m.lastCheckedAt = checkedAt
	m.lastETag = etag
	m.lastFeedURL = rawFeedURL
	m.lastManifest = &manifestCopy
	m.latest = info
	m.status = StatusAvailable
	m.lastErr = ""
	snap := m.snapshotLocked()
	m.mu.Unlock()
	return snap, nil
}

func (m *Manager) recordCheckError(err error) (Snapshot, error) {
	m.mu.Lock()
	m.lastCheckedAt = time.Now().UTC()
	m.status = StatusError
	m.lastErr = err.Error()
	snap := m.snapshotLocked()
	m.mu.Unlock()
	return snap, err
}

func (m *Manager) resolveExecutablePath() (string, error) {
	exePath, err := m.exePathFn()
	if err != nil {
		return "", err
	}
	exePath = strings.TrimSpace(exePath)
	if exePath == "" {
		return "", errors.New("empty executable path")
	}
	if strings.HasSuffix(exePath, " (deleted)") {
		return "", ErrBinaryDeleted
	}
	if resolved, err := filepath.EvalSymlinks(exePath); err == nil && resolved != "" {
		if strings.HasSuffix(resolved, " (deleted)") {
			return "", ErrBinaryDeleted
		}
		return resolved, nil
	}
	return exePath, nil
}

func (m *Manager) dockerDisabledError() error {
	return fmt.Errorf("%w: self-update is disabled inside Docker containers; please upgrade by pulling the latest image (docker compose pull && docker compose up -d)", ErrDockerReadOnly)
}

// CancelApply cancels an in-progress update download/apply and restores the updater state.
// Returns the updated snapshot and true if an active apply was canceled.
func (m *Manager) CancelApply() (Snapshot, bool) {
	m.mu.Lock()
	if !m.applyRunning || m.applyCancel == nil {
		snap := m.snapshotLocked()
		m.mu.Unlock()
		return snap, false
	}
	m.applyCanceled = true
	cancel := m.applyCancel
	done := m.applyDone
	m.mu.Unlock()

	cancel()
	if done != nil {
		select {
		case <-done:
		case <-time.After(2 * time.Second):
		}
	}
	return m.Status(), true
}

// StartApplyAsync starts ApplyUpdate in a background goroutine if not already running.
func (m *Manager) StartApplyAsync(restart bool) (Snapshot, error) {
	if m.shutdownCtx.Err() != nil {
		return m.Status(), ErrShutdown
	}
	_, exeErr, _, _ := m.refreshCapability()
	if m.runningInDocker && !m.allowDockerSelfUpdate() {
		return m.Status(), m.dockerDisabledError()
	}
	if errors.Is(exeErr, ErrBinaryDeleted) {
		return m.Status(), ErrBinaryDeleted
	}

	m.mu.Lock()
	if m.applyRunning {
		snap := m.snapshotLocked()
		m.mu.Unlock()
		return snap, ErrUpdateInProgress
	}
	if m.status == StatusReadyToRestart {
		snap := m.snapshotLocked()
		m.mu.Unlock()
		return snap, nil
	}
	if m.status == StatusComingSoon {
		snap := m.snapshotLocked()
		m.mu.Unlock()
		return snap, ErrPlatformComingSoon
	}
	if m.status == StatusUpToDate {
		snap := m.snapshotLocked()
		m.mu.Unlock()
		return snap, ErrNoUpdateAvailable
	}

	applyCtx, cancel := context.WithTimeout(m.shutdownCtx, m.downloadTimeout)
	needCheck := m.lastManifest == nil || m.status == StatusIdle || m.status == StatusError || m.status == StatusChecking
	m.applyRunning = true
	m.applyCancel = cancel
	m.applyCanceled = false
	m.applyDone = make(chan struct{})
	if !needCheck {
		m.status = StatusDownloading
	} else {
		m.status = StatusChecking
	}
	m.lastErr = ""
	m.progress = DownloadProgress{}
	m.dlBytes.Store(0)
	m.dlTotal.Store(0)
	m.applyWG.Add(1)
	snap := m.snapshotLocked()
	m.mu.Unlock()

	go func() {
		defer m.applyWG.Done()
		defer cancel()
		_, _ = m.applyUpdateLockedStarted(applyCtx, restart, needCheck)
	}()

	return snap, nil
}

// ApplyUpdate downloads the latest binary for the current platform, verifies its magic header
// and SHA-256 digest, runs the pre-swap smoke test, atomically replaces the executable
// (keeping <exe>.bak), and optionally invokes the configured restart hook.
func (m *Manager) ApplyUpdate(ctx context.Context, restart bool) (Snapshot, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if m.shutdownCtx.Err() != nil {
		return m.Status(), ErrShutdown
	}
	_, exeErr, _, _ := m.refreshCapability()
	if m.runningInDocker && !m.allowDockerSelfUpdate() {
		return m.Status(), m.dockerDisabledError()
	}
	if errors.Is(exeErr, ErrBinaryDeleted) {
		return m.Status(), ErrBinaryDeleted
	}

	applyCtx, cancel := context.WithCancel(ctx)
	stopShutdown := context.AfterFunc(m.shutdownCtx, cancel)

	m.mu.Lock()
	if m.applyRunning {
		snap := m.snapshotLocked()
		m.mu.Unlock()
		stopShutdown()
		cancel()
		return snap, ErrUpdateInProgress
	}
	if m.status == StatusReadyToRestart {
		snap := m.snapshotLocked()
		m.mu.Unlock()
		stopShutdown()
		cancel()
		return snap, nil
	}
	needCheck := m.lastManifest == nil || m.status == StatusIdle || m.status == StatusError || m.status == StatusChecking
	m.applyRunning = true
	m.applyCancel = cancel
	m.applyCanceled = false
	m.applyDone = make(chan struct{})
	m.mu.Unlock()

	defer func() {
		stopShutdown()
		cancel()
	}()

	return m.applyUpdateLockedStarted(applyCtx, restart, needCheck)
}

func (m *Manager) isApplyCanceled() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.applyCanceled
}

func (m *Manager) recordApplyCanceled() (Snapshot, error) {
	m.dlBytes.Store(0)
	m.dlTotal.Store(0)
	m.mu.Lock()
	if m.lastManifest != nil && m.latest != nil {
		m.status = StatusAvailable
	} else {
		m.status = StatusIdle
	}
	m.lastErr = ""
	m.progress = DownloadProgress{}
	snap := m.snapshotLocked()
	m.mu.Unlock()
	return snap, context.Canceled
}

func (m *Manager) applyUpdateLockedStarted(ctx context.Context, restart bool, needCheck bool) (retSnap Snapshot, retErr error) {
	defer func() {
		m.mu.Lock()
		m.applyRunning = false
		m.applyCancel = nil
		m.applyCanceled = false
		if done := m.applyDone; done != nil {
			close(done)
			m.applyDone = nil
		}
		m.mu.Unlock()
		retSnap.ApplyRunning = false
	}()

	if needCheck {
		if snap, err := m.performCheck(ctx); err != nil {
			if m.isApplyCanceled() && errors.Is(err, context.Canceled) {
				return m.recordApplyCanceled()
			}
			return snap, err
		}
	}

	m.mu.Lock()
	curStatus := m.status
	manifest := m.lastManifest
	rawFeedURL := m.lastFeedURL
	m.mu.Unlock()

	if curStatus == StatusComingSoon {
		return m.Status(), ErrPlatformComingSoon
	}
	if curStatus != StatusAvailable && curStatus != StatusDownloading {
		return m.Status(), ErrNoUpdateAvailable
	}
	if manifest == nil {
		return m.Status(), ErrNoUpdateAvailable
	}

	asset, ok := manifest.Platforms[m.Platform()]
	if !ok || strings.EqualFold(strings.TrimSpace(asset.Status), "coming_soon") {
		return m.Status(), ErrPlatformComingSoon
	}

	feedURL, err := ValidateFeedURL(rawFeedURL)
	if err != nil {
		return m.recordApplyError(err)
	}
	dlURL, err := ValidateDownloadURL(asset.URL, feedURL)
	if err != nil {
		return m.recordApplyError(err)
	}
	expectedSHA, err := ValidateSHA256Hex(asset.SHA256)
	if err != nil {
		return m.recordApplyError(err)
	}
	if err := ValidateAssetFormat(asset.Format); err != nil {
		return m.recordApplyError(err)
	}
	if asset.Size < 0 || asset.Size > m.maxBinaryBytes {
		return m.recordApplyError(fmt.Errorf("%w: binary size %d exceeds limit %d", ErrSecurityViolation, asset.Size, m.maxBinaryBytes))
	}

	exePath, err := m.resolveExecutablePath()
	if err != nil {
		if errors.Is(err, ErrBinaryDeleted) {
			return m.recordApplyError(ErrBinaryDeleted)
		}
		return m.recordApplyError(fmt.Errorf("locate current executable: %w", err))
	}
	exeDir := filepath.Dir(exePath)

	tmpFile, err := os.CreateTemp(exeDir, ".velabox-update-*.tmp")
	if err != nil {
		if m.runningInDocker {
			return m.recordApplyError(fmt.Errorf("%w: running in Docker container and executable directory %q is not writable; please upgrade by pulling the latest image (docker compose pull && docker compose up -d): %v", ErrDockerReadOnly, exeDir, err))
		}
		return m.recordApplyError(fmt.Errorf("%w: cannot create temp file in %q: %v", ErrNotWritable, exeDir, err))
	}
	tmpPath := tmpFile.Name()
	cleanupTmp := true
	defer func() {
		if tmpFile != nil {
			_ = tmpFile.Close()
		}
		if cleanupTmp && tmpPath != "" {
			_ = os.Remove(tmpPath)
		}
	}()

	m.dlBytes.Store(0)
	m.dlTotal.Store(asset.Size)
	m.mu.Lock()
	m.status = StatusDownloading
	m.lastErr = ""
	m.progress = DownloadProgress{BytesDownloaded: 0, TotalBytes: asset.Size, Percent: 0}
	m.mu.Unlock()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, dlURL.String(), nil)
	if err != nil {
		return m.recordApplyError(fmt.Errorf("create download request: %w", err))
	}
	req.Header.Set("User-Agent", fmt.Sprintf("VelaBox/%s (%s)", m.currentVersion, m.Platform()))

	client := m.newPinnedHTTPClient(feedURL, m.downloadTimeout)
	resp, err := client.Do(req)
	if err != nil {
		if m.isApplyCanceled() && (errors.Is(err, context.Canceled) || ctx.Err() == context.Canceled) {
			return m.recordApplyCanceled()
		}
		return m.recordApplyError(fmt.Errorf("download update binary: %w", err))
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return m.recordApplyError(fmt.Errorf("binary download returned HTTP %d", resp.StatusCode))
	}
	if resp.ContentLength > m.maxBinaryBytes {
		return m.recordApplyError(fmt.Errorf("%w: remote content length %d exceeds max binary size %d", ErrSecurityViolation, resp.ContentLength, m.maxBinaryBytes))
	}

	totalExpected := asset.Size
	if totalExpected <= 0 && resp.ContentLength > 0 {
		totalExpected = resp.ContentLength
	}
	m.dlTotal.Store(totalExpected)

	hasher := sha256.New()
	limitedReader := io.LimitReader(resp.Body, m.maxBinaryBytes+1)
	buf := make([]byte, 32*1024)
	magicHeader := make([]byte, 0, executableHeaderProbeBytes)
	magicChecked := false
	headerChecked := false
	var written int64
	lastProgressSync := time.Now()

	for {
		n, readErr := limitedReader.Read(buf)
		if n > 0 {
			chunk := buf[:n]
			if len(magicHeader) < executableHeaderProbeBytes {
				need := executableHeaderProbeBytes - len(magicHeader)
				if n < need {
					need = n
				}
				magicHeader = append(magicHeader, chunk[:need]...)
			}
			if !magicChecked && len(magicHeader) >= 4 {
				if err := ValidateExecutableMagic(magicHeader, m.targetOS); err != nil {
					return m.recordApplyError(err)
				}
				magicChecked = true
			}
			if !headerChecked && len(magicHeader) >= executableHeaderProbeBytes {
				if err := ValidateExecutableHeader(magicHeader, m.targetOS, m.targetArch); err != nil {
					return m.recordApplyError(err)
				}
				headerChecked = true
			}

			written += int64(n)
			if written > m.maxBinaryBytes {
				return m.recordApplyError(fmt.Errorf("%w: downloaded binary exceeds max allowed size (%d bytes)", ErrSecurityViolation, m.maxBinaryBytes))
			}
			if _, wErr := tmpFile.Write(chunk); wErr != nil {
				return m.recordApplyError(fmt.Errorf("write update temp file: %w", wErr))
			}
			_, _ = hasher.Write(chunk)

			m.dlBytes.Store(written)
			if now := time.Now(); now.Sub(lastProgressSync) >= progressSyncInterval {
				m.mu.Lock()
				m.progress = buildDownloadProgress(written, totalExpected, false)
				m.mu.Unlock()
				lastProgressSync = now
			}
		}
		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				break
			}
			if m.isApplyCanceled() && (errors.Is(readErr, context.Canceled) || ctx.Err() == context.Canceled) {
				return m.recordApplyCanceled()
			}
			return m.recordApplyError(fmt.Errorf("read update binary stream: %w", readErr))
		}
	}

	m.mu.Lock()
	m.status = StatusVerifying
	m.progress = buildDownloadProgress(written, totalExpected, false)
	m.mu.Unlock()

	if err := ValidateExecutableHeader(magicHeader, m.targetOS, m.targetArch); err != nil {
		return m.recordApplyError(err)
	}
	if asset.Size > 0 && written != asset.Size {
		return m.recordApplyError(fmt.Errorf("%w: downloaded size %d does not match manifest size %d", ErrSecurityViolation, written, asset.Size))
	}

	actualSHA := hex.EncodeToString(hasher.Sum(nil))
	if subtle.ConstantTimeCompare([]byte(actualSHA), []byte(expectedSHA)) != 1 {
		return m.recordApplyError(fmt.Errorf("%w: sha256 mismatch (expected %s, got %s)", ErrSecurityViolation, expectedSHA, actualSHA))
	}

	if err := tmpFile.Sync(); err != nil {
		return m.recordApplyError(fmt.Errorf("sync update temp file: %w", err))
	}
	if err := tmpFile.Close(); err != nil {
		tmpFile = nil
		return m.recordApplyError(fmt.Errorf("close update temp file: %w", err))
	}
	tmpFile = nil

	if err := os.Chmod(tmpPath, 0o755); err != nil {
		return m.recordApplyError(fmt.Errorf("chmod update binary 0755: %w", err))
	}

	if smokeFn, ok := m.shouldRunSmokeTest(); ok {
		if err := smokeFn(ctx, tmpPath); err != nil {
			if m.isApplyCanceled() && (errors.Is(err, context.Canceled) || ctx.Err() == context.Canceled) {
				return m.recordApplyCanceled()
			}
			return m.recordApplyError(err)
		}
	}

	// Point of no return: stop accepting cancellation during the atomic rename itself.
	m.mu.Lock()
	if m.applyCanceled {
		m.mu.Unlock()
		return m.recordApplyCanceled()
	}
	m.applyCancel = nil
	m.mu.Unlock()

	if err := replaceBinaryAtomically(exePath, tmpPath); err != nil {
		if m.runningInDocker {
			return m.recordApplyError(fmt.Errorf("%w: failed to replace binary in Docker container; please upgrade image (docker compose pull && docker compose up -d): %v", ErrDockerReadOnly, err))
		}
		return m.recordApplyError(fmt.Errorf("replace executable atomically: %w", err))
	}
	cleanupTmp = false

	m.dlBytes.Store(written)
	m.dlTotal.Store(written)
	m.mu.Lock()
	m.lastAppliedExePath = exePath
	m.status = StatusReadyToRestart
	m.lastErr = ""
	m.progress = buildDownloadProgress(written, written, true)
	snap := m.snapshotLocked()
	hook := m.restartHook
	delay := m.restartDelay
	shuttingDown := m.shutdownCtx.Err() != nil
	if restart && hook != nil && !shuttingDown {
		if delay > 0 {
			m.restartTimer = time.AfterFunc(delay, hook)
		} else {
			go hook()
		}
	}
	m.mu.Unlock()

	return snap, nil
}

func (m *Manager) recordApplyError(err error) (Snapshot, error) {
	m.dlBytes.Store(0)
	m.dlTotal.Store(0)
	m.mu.Lock()
	m.status = StatusError
	m.lastErr = err.Error()
	m.progress = DownloadProgress{}
	snap := m.snapshotLocked()
	m.mu.Unlock()
	return snap, err
}

func randomHexSuffix() string {
	var b [6]byte
	if _, err := rand.Read(b[:]); err == nil {
		return hex.EncodeToString(b[:])
	}
	return fmt.Sprintf("%d", time.Now().UnixNano())
}

func syncDir(dir string) {
	d, err := os.Open(dir)
	if err != nil {
		return
	}
	_ = d.Sync()
	_ = d.Close()
}

func replaceBinaryAtomically(exePath, tmpPath string) error {
	return replaceBinaryAtomicallyWithOps(exePath, tmpPath, os.Link, os.Rename)
}

func replaceBinaryAtomicallyWithOps(
	exePath, tmpPath string,
	linkFn func(oldname, newname string) error,
	renameFn func(oldpath, newpath string) error,
) error {
	dir := filepath.Dir(exePath)
	backupPath := exePath + ".bak"
	stagedBak := filepath.Join(dir, fmt.Sprintf(".%s.bak.tmp.%s", filepath.Base(exePath), randomHexSuffix()))

	// Prefer zero-window hardlink backup + atomic rename overwrite.
	// Prior .bak is NEVER removed before the new binary swap succeeds.
	if err := linkFn(exePath, stagedBak); err == nil {
		if rErr := renameFn(tmpPath, exePath); rErr != nil {
			_ = os.Remove(stagedBak)
			return rErr
		}
		if bErr := renameFn(stagedBak, backupPath); bErr != nil {
			_ = os.Remove(backupPath)
			if bErr2 := renameFn(stagedBak, backupPath); bErr2 != nil {
				_ = os.Remove(stagedBak)
			}
		}
		syncDir(dir)
		return nil
	}

	// Fallback for filesystems without hardlink support: stage old -> stagedBak, rename tmp -> exe,
	// and promote stagedBak -> .bak only after swap succeeds (rolling back exe on failure).
	hadOriginal := false
	if _, statErr := os.Stat(exePath); statErr == nil {
		if err := renameFn(exePath, stagedBak); err != nil {
			return err
		}
		hadOriginal = true
	}
	if err := renameFn(tmpPath, exePath); err != nil {
		if hadOriginal {
			_ = renameFn(stagedBak, exePath)
		}
		return err
	}
	if hadOriginal {
		if bErr := renameFn(stagedBak, backupPath); bErr != nil {
			_ = os.Remove(backupPath)
			if bErr2 := renameFn(stagedBak, backupPath); bErr2 != nil {
				_ = os.Remove(stagedBak)
			}
		}
	}
	syncDir(dir)
	return nil
}

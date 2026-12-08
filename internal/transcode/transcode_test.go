package transcode

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"velabox/internal/config"
)

func newTestConfigManager(t *testing.T, modify func(*config.Config)) *config.Manager {
	t.Helper()
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "velabox.yaml")
	cfgMgr, err := config.NewManager(cfgPath)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	if _, err := cfgMgr.Modify(func(c *config.Config) error {
		c.Server.DataDir = filepath.Join(dir, "data")
		c.Media.EnableTranscode = true
		c.Media.MaxTranscodeSessions = 2
		if modify != nil {
			modify(c)
		}
		return nil
	}); err != nil {
		t.Fatalf("Modify config: %v", err)
	}
	return cfgMgr
}

func createFakeMediaFile(t *testing.T) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "movie.mkv")
	if err := os.WriteFile(p, []byte("fake-mkv-stream-bytes"), 0o644); err != nil {
		t.Fatalf("write fake media: %v", err)
	}
	return p
}

// writeFakeFFmpeg creates an executable shell script emulating ffmpeg HLS output,
// logging invocations, recording its PID, and sleeping until killed.
func writeFakeFFmpeg(t *testing.T, mode string, logFile, pidFile string) string {
	t.Helper()
	scriptPath := filepath.Join(t.TempDir(), "fake-ffmpeg.sh")

	var script string
	switch mode {
	case "hls_sleep":
		script = fmt.Sprintf(`#!/bin/sh
echo "$$" >> %q
printf '%%s\n' "$*" >> %q
out=""
for arg in "$@"; do
  out="$arg"
done
dir=$(dirname "$out")
printf 'TS_SEGMENT_0_PAYLOAD' > "$dir/seg_00000.ts"
cat > "$out" << 'EOF'
#EXTM3U
#EXT-X-VERSION:3
#EXT-X-TARGETDURATION:4
#EXT-X-MEDIA-SEQUENCE:0
#EXT-X-PLAYLIST-TYPE:EVENT
#EXTINF:4.000000,
seg_00000.ts
EOF
exec sleep 30
`, pidFile, logFile)

	case "fail_stderr":
		script = `#!/bin/sh
echo "fatal codec error: invalid stream" >&2
exit 1
`
	case "hang_no_output":
		script = fmt.Sprintf(`#!/bin/sh
echo "$$" >> %q
exec sleep 30
`, pidFile)

	case "remux_once":
		script = fmt.Sprintf(`#!/bin/sh
echo "$$" >> %q
printf '%%s\n' "$*" >> %q
printf 'FTYP_MOOV_MOOF_MDAT_FMP4_STREAM'
`, pidFile, logFile)

	case "remux_stream_sleep":
		script = fmt.Sprintf(`#!/bin/sh
echo "$$" >> %q
printf '%%s\n' "$*" >> %q
printf 'FMP4_LIVE_CHUNK_0'
exec sleep 30
`, pidFile, logFile)

	case "sub_vtt":
		script = fmt.Sprintf(`#!/bin/sh
printf '%%s\n' "$*" >> %q
printf 'WEBVTT\n\n00:00:01.000 --> 00:00:03.000\nHello VelaBox\n'
`, logFile)

	case "sub_huge":
		script = `#!/bin/sh
head -c 2048 /dev/zero | tr '\0' 'A'
`

	default:
		t.Fatalf("unknown fake ffmpeg mode %q", mode)
	}

	if err := os.WriteFile(scriptPath, []byte(script), 0o755); err != nil {
		t.Fatalf("write fake ffmpeg: %v", err)
	}
	return scriptPath
}

func waitForPIDDead(t *testing.T, pid int, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		err := syscall.Kill(pid, 0)
		if errors.Is(err, syscall.ESRCH) {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("process %d still alive after %v", pid, timeout)
}

func waitForPIDFile(t *testing.T, pidFile string, timeout time.Duration) int {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if data, err := os.ReadFile(pidFile); err == nil {
			lines := strings.Split(strings.TrimSpace(string(data)), "\n")
			if len(lines) > 0 && strings.TrimSpace(lines[len(lines)-1]) != "" {
				if pid, err := strconv.Atoi(strings.TrimSpace(lines[len(lines)-1])); err == nil && pid > 0 {
					return pid
				}
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for pidFile %s after %v", pidFile, timeout)
	return 0
}

func TestDetectCapabilitiesWhenAbsentAndHWAccels(t *testing.T) {
	// Empty PATH ensures LookPath cannot find system ffmpeg/ffprobe.
	t.Setenv("PATH", t.TempDir())

	cfgMgr := newTestConfigManager(t, func(c *config.Config) {
		c.Media.FFmpegPath = ""
		c.Media.FFprobePath = ""
		c.Media.WebDAVEnabled = true
	})

	m := NewManager(cfgMgr)
	m.driDevicePath = filepath.Join(t.TempDir(), "no-dri")
	m.nvidiaDevicePath = filepath.Join(t.TempDir(), "no-nvidia")

	caps := m.DetectCapabilities()
	if caps.FFmpegAvailable || caps.FFprobeAvailable {
		t.Fatalf("expected ffmpeg/ffprobe unavailable, got %+v", caps)
	}
	if caps.FFmpegPath != "" || caps.FFprobePath != "" {
		t.Fatalf("expected empty binary paths, got %+v", caps)
	}
	if len(caps.HWAccels) != 0 {
		t.Fatalf("expected empty HWAccels, got %v", caps.HWAccels)
	}
	if !caps.WebDAVEnabled || caps.WebDAVPath != "/webdav" {
		t.Fatalf("unexpected WebDAV capability fields: %+v", caps)
	}

	// Simulate Linux HW accel devices + refresh cache
	driDev := filepath.Join(t.TempDir(), "renderD128")
	nvDev := filepath.Join(t.TempDir(), "nvidia0")
	if err := os.WriteFile(driDev, []byte{}, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(nvDev, []byte{}, 0o644); err != nil {
		t.Fatal(err)
	}
	m.driDevicePath = driDev
	m.nvidiaDevicePath = nvDev

	// Cached DetectCapabilities still returns previous empty HWAccels until RefreshCapabilities
	cached := m.DetectCapabilities()
	if len(cached.HWAccels) != 0 {
		t.Fatalf("expected cached empty HWAccels before refresh, got %v", cached.HWAccels)
	}

	refreshed := m.RefreshCapabilities()
	for _, want := range []string{"vaapi", "qsv", "nvenc"} {
		if !slices.Contains(refreshed.HWAccels, want) {
			t.Fatalf("expected HWAccels to contain %q, got %v", want, refreshed.HWAccels)
		}
	}

	// Changing configured FFmpegPath auto-invalidates cache
	fakeFF := writeFakeFFmpeg(t, "fail_stderr", "", "")
	if _, err := cfgMgr.Modify(func(c *config.Config) error {
		c.Media.FFmpegPath = fakeFF
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	updated := m.DetectCapabilities()
	if !updated.FFmpegAvailable || updated.FFmpegPath != fakeFF {
		t.Fatalf("expected auto-refreshed ffmpeg path %q, got %+v", fakeFF, updated)
	}
}

func TestErrTranscodeUnavailable(t *testing.T) {
	mediaFile := createFakeMediaFile(t)

	t.Run("ffmpeg missing", func(t *testing.T) {
		cfgMgr := newTestConfigManager(t, func(c *config.Config) {
			c.Media.EnableTranscode = true
			c.Media.FFmpegPath = filepath.Join(t.TempDir(), "missing-ffmpeg")
		})
		m := NewManager(cfgMgr)
		defer func() { _ = m.Close() }()

		_, _, err := m.EnsureHLSSession(context.Background(), "file-1", mediaFile, 0, 0)
		if !errors.Is(err, ErrTranscodeUnavailable) {
			t.Fatalf("expected ErrTranscodeUnavailable, got %v", err)
		}
	})

	t.Run("transcode disabled in config", func(t *testing.T) {
		fakeFF := writeFakeFFmpeg(t, "fail_stderr", "", "")
		cfgMgr := newTestConfigManager(t, func(c *config.Config) {
			c.Media.EnableTranscode = false
			c.Media.FFmpegPath = fakeFF
		})
		m := NewManager(cfgMgr)
		defer func() { _ = m.Close() }()

		_, _, err := m.EnsureHLSSession(context.Background(), "file-1", mediaFile, 0, 0)
		if !errors.Is(err, ErrTranscodeUnavailable) {
			t.Fatalf("expected ErrTranscodeUnavailable when disabled, got %v", err)
		}
	})
}

func TestHLSSessionLifecycleDeduplicationServeAndCloseCleanup(t *testing.T) {
	tmp := t.TempDir()
	logFile := filepath.Join(tmp, "ffmpeg.args.log")
	pidFile := filepath.Join(tmp, "ffmpeg.pid")
	fakeFF := writeFakeFFmpeg(t, "hls_sleep", logFile, pidFile)
	mediaFile := createFakeMediaFile(t)

	cfgMgr := newTestConfigManager(t, func(c *config.Config) {
		c.Media.FFmpegPath = fakeFF
	})
	m := NewManager(cfgMgr)
	m.pollInterval = 20 * time.Millisecond
	m.startupTimeout = 3 * time.Second

	// Concurrent EnsureHLSSession calls for the same (fileID, audioIndex) must deduplicate.
	var (
		wg  sync.WaitGroup
		sid [2]string
		pl  [2]string
		err [2]error
	)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			sid[idx], pl[idx], err[idx] = m.EnsureHLSSession(context.Background(), "file-42", mediaFile, 1, 15.5)
		}(i)
	}
	wg.Wait()

	for i := 0; i < 2; i++ {
		if err[i] != nil {
			t.Fatalf("caller %d failed: %v", i, err[i])
		}
	}
	if sid[0] == "" || sid[0] != sid[1] {
		t.Fatalf("expected deduplicated session ID, got %q vs %q", sid[0], sid[1])
	}
	if pl[0] != pl[1] {
		t.Fatalf("expected identical playlist path, got %q vs %q", pl[0], pl[1])
	}
	if m.ActiveTranscodes() != 1 {
		t.Fatalf("expected 1 active transcode session, got %d", m.ActiveTranscodes())
	}

	// Verify ffmpeg was invoked once with expected Tier-1 HLS remux flags.
	argBytes, readErr := os.ReadFile(logFile)
	if readErr != nil {
		t.Fatalf("read ffmpeg log: %v", readErr)
	}
	lines := strings.Split(strings.TrimSpace(string(argBytes)), "\n")
	if len(lines) != 1 {
		t.Fatalf("expected exactly 1 ffmpeg spawn (deduplicated), got %d: %v", len(lines), lines)
	}
	argLine := lines[0]
	for _, flag := range []string{
		"-hide_banner",
		"-loglevel warning",
		"-ss 15.500",
		"-map 0:v:0",
		"-map 0:a:1?",
		"-c:v copy",
		"-c:a aac",
		"-ac 2",
		"-b:a 192k",
		"-f hls",
		"-hls_playlist_type event",
		"-hls_time 4",
		"-hls_list_size 0",
		"-hls_flags independent_segments",
	} {
		if !strings.Contains(argLine, flag) {
			t.Fatalf("expected ffmpeg args to contain %q, got: %s", flag, argLine)
		}
	}
	if strings.Contains(argLine, "delete_segments") {
		t.Fatalf("event VOD HLS must not set delete_segments, got: %s", argLine)
	}
	// Verify SessionBelongsToFile & IsSourcePathActive while HLS session is live.
	if !m.SessionBelongsToFile(sid[0], "file-42") {
		t.Fatalf("expected SessionBelongsToFile(%q, file-42) == true", sid[0])
	}
	if m.SessionBelongsToFile(sid[0], "other-file") {
		t.Fatalf("expected SessionBelongsToFile(%q, other-file) == false", sid[0])
	}
	if !m.IsSourcePathActive(mediaFile) {
		t.Fatalf("expected IsSourcePathActive(%q) == true while HLS session active", mediaFile)
	}
	if m.IsSourcePathActive(filepath.Join(tmp, "unrelated.mkv")) {
		t.Fatalf("expected IsSourcePathActive false for unrelated file")
	}

	pid := waitForPIDFile(t, pidFile, 2*time.Second)
	sessionDir := filepath.Dir(pl[0])

	// Serve index.m3u8
	req := httptest.NewRequest(http.MethodGet, "/hls/"+sid[0]+"/index.m3u8", nil)
	rec := httptest.NewRecorder()
	m.ServeHLSFile(rec, req, sid[0], "index.m3u8")
	if rec.Code != http.StatusOK {
		t.Fatalf("ServeHLSFile index.m3u8 expected 200, got %d", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/vnd.apple.mpegurl" {
		t.Fatalf("unexpected m3u8 Content-Type: %q", ct)
	}
	if cc := rec.Header().Get("Cache-Control"); cc != "no-cache" {
		t.Fatalf("unexpected m3u8 Cache-Control: %q", cc)
	}
	if !strings.Contains(rec.Body.String(), "seg_00000.ts") {
		t.Fatalf("unexpected playlist body: %s", rec.Body.String())
	}

	// Serve seg_00000.ts full + Range 206
	req = httptest.NewRequest(http.MethodGet, "/hls/"+sid[0]+"/seg_00000.ts", nil)
	rec = httptest.NewRecorder()
	m.ServeHLSFile(rec, req, sid[0], "seg_00000.ts")
	if rec.Code != http.StatusOK {
		t.Fatalf("ServeHLSFile seg_00000.ts expected 200, got %d", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "video/mp2t" {
		t.Fatalf("unexpected ts Content-Type: %q", ct)
	}
	if cc := rec.Header().Get("Cache-Control"); cc != "public, max-age=3600" {
		t.Fatalf("unexpected ts Cache-Control: %q", cc)
	}
	if rec.Body.String() != "TS_SEGMENT_0_PAYLOAD" {
		t.Fatalf("unexpected segment content: %q", rec.Body.String())
	}

	req = httptest.NewRequest(http.MethodGet, "/hls/"+sid[0]+"/seg_00000.ts", nil)
	req.Header.Set("Range", "bytes=0-9")
	rec = httptest.NewRecorder()
	m.ServeHLSFile(rec, req, sid[0], "seg_00000.ts")
	if rec.Code != http.StatusPartialContent || rec.Body.String() != "TS_SEGMENT" {
		t.Fatalf("segment Range expected 206 'TS_SEGMENT', got %d %q", rec.Code, rec.Body.String())
	}

	// Path traversal & allowlist rejections in ServeHLSFile
	badCases := []struct {
		sid  string
		file string
	}{
		{"../escape", "index.m3u8"},
		{"abc/def", "index.m3u8"},
		{"not-valid-hex-id!", "index.m3u8"},
		{sid[0], "../index.m3u8"},
		{sid[0], "seg_00000.ts/../../etc/passwd"},
		{sid[0], "secret.txt"},
		{sid[0], "seg_.ts"},
		{sid[0], "index.m3u8.bak"},
		{sid[0], ".hidden"},
	}
	for _, bc := range badCases {
		req = httptest.NewRequest(http.MethodGet, "/hls/x", nil)
		rec = httptest.NewRecorder()
		m.ServeHLSFile(rec, req, bc.sid, bc.file)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("ServeHLSFile(%q, %q) expected 400, got %d", bc.sid, bc.file, rec.Code)
		}
	}

	// Unknown valid-format session -> 404
	req = httptest.NewRequest(http.MethodGet, "/hls/unknown", nil)
	rec = httptest.NewRecorder()
	m.ServeHLSFile(rec, req, "0123456789abcdef0123456789abcdef", "index.m3u8")
	if rec.Code != http.StatusNotFound {
		t.Fatalf("expected 404 for unknown session, got %d", rec.Code)
	}

	// Disallowed HTTP method -> 405
	req = httptest.NewRequest(http.MethodDelete, "/hls/x", nil)
	rec = httptest.NewRecorder()
	m.ServeHLSFile(rec, req, sid[0], "index.m3u8")
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("expected 405 for DELETE, got %d", rec.Code)
	}

	// Close() must kill ffmpeg immediately and remove temp dir!
	if closeErr := m.Close(); closeErr != nil {
		t.Fatalf("Close error: %v", closeErr)
	}
	if m.ActiveTranscodes() != 0 {
		t.Fatalf("expected 0 active sessions after Close, got %d", m.ActiveTranscodes())
	}
	if m.IsSourcePathActive(mediaFile) {
		t.Fatalf("expected IsSourcePathActive == false after Close")
	}
	if m.SessionBelongsToFile(sid[0], "file-42") {
		t.Fatalf("expected SessionBelongsToFile == false after Close")
	}
	if _, statErr := os.Stat(sessionDir); !os.IsNotExist(statErr) {
		t.Fatalf("expected session dir %s to be deleted on Close, statErr=%v", sessionDir, statErr)
	}
	waitForPIDDead(t, pid, 2*time.Second)

	// Calling Close() twice must be idempotent
	if closeErr := m.Close(); closeErr != nil {
		t.Fatalf("second Close error: %v", closeErr)
	}
}

func TestFFmpegFailureReturnsStderrTail(t *testing.T) {
	fakeFF := writeFakeFFmpeg(t, "fail_stderr", "", "")
	mediaFile := createFakeMediaFile(t)

	cfgMgr := newTestConfigManager(t, func(c *config.Config) {
		c.Media.FFmpegPath = fakeFF
	})
	m := NewManager(cfgMgr)
	m.pollInterval = 20 * time.Millisecond
	defer func() { _ = m.Close() }()

	_, _, err := m.EnsureHLSSession(context.Background(), "bad-file", mediaFile, 0, 0)
	if err == nil {
		t.Fatalf("expected error from failing ffmpeg")
	}
	if !strings.Contains(err.Error(), "fatal codec error: invalid stream") {
		t.Fatalf("expected stderr tail in error, got: %v", err)
	}
	if m.ActiveTranscodes() != 0 {
		t.Fatalf("expected 0 sessions after failed startup, got %d", m.ActiveTranscodes())
	}
}

func TestMaxSessionsEnforcementAndEviction(t *testing.T) {
	tmp := t.TempDir()
	logFile := filepath.Join(tmp, "ffmpeg.log")
	pidFile := filepath.Join(tmp, "ffmpeg.pid")
	fakeFF := writeFakeFFmpeg(t, "hls_sleep", logFile, pidFile)
	mediaFile := createFakeMediaFile(t)

	cfgMgr := newTestConfigManager(t, func(c *config.Config) {
		c.Media.FFmpegPath = fakeFF
		c.Media.MaxTranscodeSessions = 1
	})
	m := NewManager(cfgMgr)
	m.pollInterval = 20 * time.Millisecond
	// Large activeGrace prevents flakiness under CPU load or -race; we backdate lastAccess deterministically below.
	m.activeGrace = 10 * time.Second
	defer func() { _ = m.Close() }()

	sid1, pl1, err := m.EnsureHLSSession(context.Background(), "file-1", mediaFile, 0, 0)
	if err != nil {
		t.Fatalf("session 1 failed: %v", err)
	}
	pid1 := waitForPIDFile(t, pidFile, 2*time.Second)
	dir1 := filepath.Dir(pl1)

	// Immediate second distinct session within activeGrace -> ErrTooManySessions
	_, _, err = m.EnsureHLSSession(context.Background(), "file-2", mediaFile, 0, 0)
	if !errors.Is(err, ErrTooManySessions) {
		t.Fatalf("expected ErrTooManySessions, got %v", err)
	}

	// Deterministically backdate session 1's lastAccess past activeGrace (no fragile sleep!).
	m.mu.Lock()
	if s1, ok := m.sessions[sid1]; ok {
		s1.lastAccess.Store(time.Now().Add(-30 * time.Second).UnixNano())
	}
	m.mu.Unlock()

	sid2, _, err := m.EnsureHLSSession(context.Background(), "file-2", mediaFile, 0, 0)
	if err != nil {
		t.Fatalf("session 2 after grace failed: %v", err)
	}
	if sid2 == sid1 {
		t.Fatalf("expected distinct session ID for file-2")
	}
	if m.ActiveTranscodes() != 1 {
		t.Fatalf("expected 1 active session after eviction, got %d", m.ActiveTranscodes())
	}
	if _, statErr := os.Stat(dir1); !os.IsNotExist(statErr) {
		t.Fatalf("expected evicted session dir %s to be deleted", dir1)
	}
	waitForPIDDead(t, pid1, 2*time.Second)
}

func TestIdleReaperKillsAndCleansUpIdleSessions(t *testing.T) {
	tmp := t.TempDir()
	logFile := filepath.Join(tmp, "ffmpeg.log")
	pidFile := filepath.Join(tmp, "ffmpeg.pid")
	fakeFF := writeFakeFFmpeg(t, "hls_sleep", logFile, pidFile)
	mediaFile := createFakeMediaFile(t)

	cfgMgr := newTestConfigManager(t, func(c *config.Config) {
		c.Media.FFmpegPath = fakeFF
	})
	m := NewManager(cfgMgr)
	m.pollInterval = 20 * time.Millisecond
	m.idleTimeout = 5 * time.Second
	m.reapInterval = 25 * time.Millisecond

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	m.Start(ctx)
	defer func() { _ = m.Close() }()

	sid, pl, err := m.EnsureHLSSession(context.Background(), "file-idle", mediaFile, 0, 0)
	if err != nil {
		t.Fatalf("EnsureHLSSession failed: %v", err)
	}
	pid := waitForPIDFile(t, pidFile, 2*time.Second)
	dir := filepath.Dir(pl)

	// Deterministically backdate lastAccess past idleTimeout so the next reaper tick reaps it.
	m.mu.Lock()
	if s, ok := m.sessions[sid]; ok {
		s.lastAccess.Store(time.Now().Add(-30 * time.Second).UnixNano())
	}
	m.mu.Unlock()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		_, statErr := os.Stat(dir)
		if m.ActiveTranscodes() == 0 && os.IsNotExist(statErr) {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if m.ActiveTranscodes() != 0 {
		t.Fatalf("idle reaper did not clean up session, active=%d", m.ActiveTranscodes())
	}
	if _, statErr := os.Stat(dir); !os.IsNotExist(statErr) {
		t.Fatalf("expected idle session dir %s removed", dir)
	}
	waitForPIDDead(t, pid, 2*time.Second)
}

func TestPruneCacheProtectsActiveSessions(t *testing.T) {
	tmp := t.TempDir()
	logFile := filepath.Join(tmp, "ffmpeg.log")
	pidFile := filepath.Join(tmp, "ffmpeg.pid")
	fakeFF := writeFakeFFmpeg(t, "hls_sleep", logFile, pidFile)
	mediaFile := createFakeMediaFile(t)

	cfgMgr := newTestConfigManager(t, func(c *config.Config) {
		c.Media.FFmpegPath = fakeFF
	})
	m := NewManager(cfgMgr)
	m.pollInterval = 20 * time.Millisecond
	defer func() { _ = m.Close() }()

	activeSID, activePL, err := m.EnsureHLSSession(context.Background(), "active-file", mediaFile, 0, 0)
	if err != nil {
		t.Fatalf("EnsureHLSSession: %v", err)
	}
	activeDir := filepath.Dir(activePL)

	// Create an orphaned cache directory on disk (not tracked in m.sessions)
	orphanDir := filepath.Join(m.CacheDir(), "deadbeef000000001111111122222222")
	if err := os.MkdirAll(orphanDir, 0o755); err != nil {
		t.Fatal(err)
	}
	orphanData := make([]byte, 2048)
	if err := os.WriteFile(filepath.Join(orphanDir, "seg_00000.ts"), orphanData, 0o644); err != nil {
		t.Fatal(err)
	}

	// 1. Dry-run must report orphan bytes/path without deleting anything
	freedDry, deletedDry := m.PruneCache(true)
	if freedDry != 2048 {
		t.Fatalf("dry-run expected freed=2048, got %d", freedDry)
	}
	if len(deletedDry) != 1 || deletedDry[0] != orphanDir {
		t.Fatalf("dry-run expected [%s], got %v", orphanDir, deletedDry)
	}
	if _, err := os.Stat(orphanDir); err != nil {
		t.Fatalf("dry-run must not delete orphan dir: %v", err)
	}

	// 2. Real prune must delete ONLY the orphan dir and protect active session
	freed, deleted := m.PruneCache(false)
	if freed != 2048 {
		t.Fatalf("prune expected freed=2048, got %d", freed)
	}
	if len(deleted) != 1 || deleted[0] != orphanDir {
		t.Fatalf("prune expected [%s], got %v", orphanDir, deleted)
	}
	if _, err := os.Stat(orphanDir); !os.IsNotExist(err) {
		t.Fatalf("expected orphan dir deleted, stat err=%v", err)
	}
	if _, err := os.Stat(activeDir); err != nil {
		t.Fatalf("active session dir must NOT be deleted: %v", err)
	}

	// Active session must remain servable
	req := httptest.NewRequest(http.MethodGet, "/hls/"+activeSID+"/index.m3u8", nil)
	rec := httptest.NewRecorder()
	m.ServeHLSFile(rec, req, activeSID, "index.m3u8")
	if rec.Code != http.StatusOK {
		t.Fatalf("active session broken after PruneCache: status=%d", rec.Code)
	}
}

func TestContextCancellationDuringStartupCleansUp(t *testing.T) {
	tmp := t.TempDir()
	pidFile := filepath.Join(tmp, "hang.pid")
	fakeFF := writeFakeFFmpeg(t, "hang_no_output", "", pidFile)
	mediaFile := createFakeMediaFile(t)

	cfgMgr := newTestConfigManager(t, func(c *config.Config) {
		c.Media.FFmpegPath = fakeFF
	})
	m := NewManager(cfgMgr)
	m.pollInterval = 20 * time.Millisecond
	m.startupTimeout = 5 * time.Second
	defer func() { _ = m.Close() }()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	errCh := make(chan error, 1)
	go func() {
		_, _, err := m.EnsureHLSSession(ctx, "hanging-file", mediaFile, 0, 0)
		errCh <- err
	}()

	// Wait deterministically for ffmpeg to actually start and write its PID before canceling!
	pid := waitForPIDFile(t, pidFile, 3*time.Second)

	// While startup is still in flight (!readyDone), findOldestIdleLocked MUST NOT evict it.
	m.mu.Lock()
	for _, s := range m.sessions {
		s.lastAccess.Store(time.Now().Add(-time.Hour).UnixNano())
	}
	victim := m.findOldestIdleLocked(time.Now())
	m.mu.Unlock()
	if victim != nil {
		t.Fatalf("findOldestIdleLocked must never evict a session with !readyDone")
	}

	cancel()

	err := <-errCh
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}

	// Wait for startup goroutine to finish teardown and verify process is dead.
	m.inflightWG.Wait()
	if m.ActiveTranscodes() != 0 {
		t.Fatalf("expected 0 active transcodes after cancelled startup, got %d", m.ActiveTranscodes())
	}
	waitForPIDDead(t, pid, 2*time.Second)
}

func TestServeRemuxStream_SuccessCancelAndConcurrency(t *testing.T) {
	t.Run("streams fMP4 stdout with exact ffmpeg args and headers", func(t *testing.T) {
		tmp := t.TempDir()
		logFile := filepath.Join(tmp, "remux.args.log")
		pidFile := filepath.Join(tmp, "remux.pid")
		fakeFF := writeFakeFFmpeg(t, "remux_once", logFile, pidFile)
		mediaFile := createFakeMediaFile(t)

		cfgMgr := newTestConfigManager(t, func(c *config.Config) {
			c.Media.FFmpegPath = fakeFF
		})
		m := NewManager(cfgMgr)
		defer func() { _ = m.Close() }()

		req := httptest.NewRequest(http.MethodGet, "/remux", nil)
		rec := httptest.NewRecorder()
		if err := m.ServeRemuxStream(rec, req, mediaFile, 2, 42.25); err != nil {
			t.Fatalf("ServeRemuxStream failed: %v", err)
		}
		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200 OK, got %d", rec.Code)
		}
		if ct := rec.Header().Get("Content-Type"); ct != "video/mp4" {
			t.Fatalf("Content-Type = %q, want video/mp4", ct)
		}
		if cc := rec.Header().Get("Cache-Control"); cc != "no-store" {
			t.Fatalf("Cache-Control = %q, want no-store", cc)
		}
		if rec.Body.String() != "FTYP_MOOV_MOOF_MDAT_FMP4_STREAM" {
			t.Fatalf("unexpected streamed body: %q", rec.Body.String())
		}
		if m.ActiveTranscodes() != 0 {
			t.Fatalf("expected 0 ActiveTranscodes after remux EOF, got %d", m.ActiveTranscodes())
		}
		if m.IsSourcePathActive(mediaFile) {
			t.Fatalf("expected IsSourcePathActive false after remux EOF")
		}

		argBytes, err := os.ReadFile(logFile)
		if err != nil {
			t.Fatalf("read remux args log: %v", err)
		}
		argLine := strings.TrimSpace(string(argBytes))
		for _, want := range []string{
			"-hide_banner",
			"-loglevel warning",
			"-ss 42.250",
			"-i " + mediaFile,
			"-map 0:v:0",
			"-map 0:a:2?",
			"-c:v copy",
			"-c:a aac",
			"-ac 2",
			"-b:a 192k",
			"-f mp4",
			"-movflags frag_keyframe+empty_moov+default_base_moof",
			"pipe:1",
		} {
			if !strings.Contains(argLine, want) {
				t.Fatalf("expected remux args to contain %q, got: %s", want, argLine)
			}
		}
	})

	t.Run("tracks IsSourcePathActive, enforces MaxTranscodeSessions, and kills on context cancel", func(t *testing.T) {
		tmp := t.TempDir()
		logFile := filepath.Join(tmp, "remux-live.args.log")
		pidFile := filepath.Join(tmp, "remux-live.pid")
		fakeFF := writeFakeFFmpeg(t, "remux_stream_sleep", logFile, pidFile)
		mediaFile := createFakeMediaFile(t)

		cfgMgr := newTestConfigManager(t, func(c *config.Config) {
			c.Media.FFmpegPath = fakeFF
			c.Media.MaxTranscodeSessions = 1
		})
		m := NewManager(cfgMgr)
		defer func() { _ = m.Close() }()

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		req := httptest.NewRequest(http.MethodGet, "/remux", nil).WithContext(ctx)
		rec := httptest.NewRecorder()
		errCh := make(chan error, 1)
		go func() {
			errCh <- m.ServeRemuxStream(rec, req, mediaFile, 0, 0)
		}()

		pid := waitForPIDFile(t, pidFile, 3*time.Second)

		// Active remux must be counted in ActiveTranscodes and protect sourcePath via IsSourcePathActive!
		if got := m.ActiveTranscodes(); got != 1 {
			t.Fatalf("expected ActiveTranscodes == 1 while remux streaming, got %d", got)
		}
		if !m.IsSourcePathActive(mediaFile) {
			t.Fatalf("expected IsSourcePathActive == true while remux streaming")
		}

		// Second concurrent remux (or HLS session) must fail with ErrTooManySessions!
		rec2 := httptest.NewRecorder()
		req2 := httptest.NewRequest(http.MethodGet, "/remux", nil)
		if err := m.ServeRemuxStream(rec2, req2, mediaFile, 0, 0); !errors.Is(err, ErrTooManySessions) {
			t.Fatalf("expected ErrTooManySessions for 2nd concurrent remux, got %v", err)
		}
		if _, _, err := m.EnsureHLSSession(context.Background(), "other", mediaFile, 0, 0); !errors.Is(err, ErrTooManySessions) {
			t.Fatalf("expected ErrTooManySessions for HLS while remux holds sole slot, got %v", err)
		}

		// Canceling client request context must immediately kill & reap ffmpeg and release tracking.
		cancel()
		err := <-errCh
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled on canceled remux, got %v", err)
		}
		waitForPIDDead(t, pid, 2*time.Second)
		if got := m.ActiveTranscodes(); got != 0 {
			t.Fatalf("expected ActiveTranscodes == 0 after cancel, got %d", got)
		}
		if m.IsSourcePathActive(mediaFile) {
			t.Fatalf("expected IsSourcePathActive == false after cancel")
		}
	})

	t.Run("unavailable when transcode disabled or ffmpeg missing", func(t *testing.T) {
		mediaFile := createFakeMediaFile(t)
		cfgMgr := newTestConfigManager(t, func(c *config.Config) {
			c.Media.EnableTranscode = false
			c.Media.FFmpegPath = filepath.Join(t.TempDir(), "missing-ffmpeg")
		})
		m := NewManager(cfgMgr)
		defer func() { _ = m.Close() }()

		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/remux", nil)
		if err := m.ServeRemuxStream(rec, req, mediaFile, 0, 0); !errors.Is(err, ErrTranscodeUnavailable) {
			t.Fatalf("expected ErrTranscodeUnavailable, got %v", err)
		}
	})
}

func TestExtractEmbeddedSubtitleVTT(t *testing.T) {
	mediaFile := createFakeMediaFile(t)

	t.Run("extracts WebVTT and verifies CLI arguments", func(t *testing.T) {
		tmp := t.TempDir()
		logFile := filepath.Join(tmp, "sub.args.log")
		fakeFF := writeFakeFFmpeg(t, "sub_vtt", logFile, "")

		cfgMgr := newTestConfigManager(t, func(c *config.Config) {
			c.Media.FFmpegPath = fakeFF
		})
		m := NewManager(cfgMgr)
		defer func() { _ = m.Close() }()

		vtt, err := m.ExtractEmbeddedSubtitleVTT(context.Background(), mediaFile, 3)
		if err != nil {
			t.Fatalf("ExtractEmbeddedSubtitleVTT: %v", err)
		}
		if !strings.HasPrefix(string(vtt), "WEBVTT") || !strings.Contains(string(vtt), "Hello VelaBox") {
			t.Fatalf("unexpected VTT content: %q", string(vtt))
		}
		argBytes, err := os.ReadFile(logFile)
		if err != nil {
			t.Fatalf("read sub args log: %v", err)
		}
		argLine := strings.TrimSpace(string(argBytes))
		for _, want := range []string{
			"-hide_banner",
			"-loglevel error",
			"-i " + mediaFile,
			"-map 0:3",
			"-f webvtt",
			"pipe:1",
		} {
			if !strings.Contains(argLine, want) {
				t.Fatalf("expected subtitle args to contain %q, got: %s", want, argLine)
			}
		}
	})

	t.Run("returns ErrTranscodeUnavailable when ffmpeg absent", func(t *testing.T) {
		cfgMgr := newTestConfigManager(t, func(c *config.Config) {
			c.Media.FFmpegPath = filepath.Join(t.TempDir(), "no-ffmpeg")
		})
		m := NewManager(cfgMgr)
		defer func() { _ = m.Close() }()

		_, err := m.ExtractEmbeddedSubtitleVTT(context.Background(), mediaFile, 0)
		if !errors.Is(err, ErrTranscodeUnavailable) {
			t.Fatalf("expected ErrTranscodeUnavailable, got %v", err)
		}
	})

	t.Run("enforces stdout byte cap", func(t *testing.T) {
		fakeFF := writeFakeFFmpeg(t, "sub_huge", "", "")
		cfgMgr := newTestConfigManager(t, func(c *config.Config) {
			c.Media.FFmpegPath = fakeFF
		})
		m := NewManager(cfgMgr)
		m.subtitleMaxBytes = 512
		defer func() { _ = m.Close() }()

		_, err := m.ExtractEmbeddedSubtitleVTT(context.Background(), mediaFile, 0)
		if err == nil || !strings.Contains(err.Error(), "exceeds") {
			t.Fatalf("expected subtitle size cap error, got %v", err)
		}
	})
}

func TestStartSweepsCrashOrphansAndPruneCacheEnforcesQuotaAndStartSecSeek(t *testing.T) {
	tmp := t.TempDir()
	logFile := filepath.Join(tmp, "hls.args.log")
	pidFile := filepath.Join(tmp, "hls.pid")
	fakeFF := writeFakeFFmpeg(t, "hls_sleep", logFile, pidFile)
	mediaFile := createFakeMediaFile(t)

	cfgMgr := newTestConfigManager(t, func(c *config.Config) {
		c.Media.FFmpegPath = fakeFF
		c.Media.MaxTranscodeSessions = 3
	})
	m := NewManager(cfgMgr)
	m.pollInterval = 20 * time.Millisecond
	m.activeGrace = 10 * time.Second
	m.idleTimeout = 10 * time.Minute

	// Seed a crash-orphaned directory BEFORE Start(ctx).
	orphanDir := filepath.Join(m.CacheDir(), "abcdef0123456789abcdef0123456789")
	if err := os.MkdirAll(orphanDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(orphanDir, "seg_00000.ts"), make([]byte, 1024), 0o644); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	m.Start(ctx)
	defer func() { _ = m.Close() }()

	// Start(ctx) MUST have immediately swept the crash-orphaned temp directory!
	if _, err := os.Stat(orphanDir); !os.IsNotExist(err) {
		t.Fatalf("expected Start() to sweep crash-orphaned dir %s, stat err=%v", orphanDir, err)
	}

	// Seeking to a distinct startSec bucket creates a distinct HLS session while same bucket reuses.
	sid0, pl0, err := m.EnsureHLSSession(context.Background(), "movie-1", mediaFile, 0, 0)
	if err != nil {
		t.Fatalf("EnsureHLSSession start=0: %v", err)
	}
	sid120, pl120, err := m.EnsureHLSSession(context.Background(), "movie-1", mediaFile, 0, 120.4)
	if err != nil {
		t.Fatalf("EnsureHLSSession start=120.4: %v", err)
	}
	if sid0 == sid120 {
		t.Fatalf("expected distinct session for distinct startSec bucket (0 vs 120)")
	}
	sid120Again, _, err := m.EnsureHLSSession(context.Background(), "movie-1", mediaFile, 0, 120.9)
	if err != nil {
		t.Fatalf("EnsureHLSSession start=120.9: %v", err)
	}
	if sid120Again != sid120 {
		t.Fatalf("expected same-bucket startSec (120.9 vs 120.4) to reuse session %s, got %s", sid120, sid120Again)
	}

	// Write extra bytes to sid0 & sid120 dirs, backdate sid0 past activeGrace, set small cache quota ->
	// PruneCache must evict older idle-past-grace sid0 while keeping active sid120!
	dir0 := filepath.Dir(pl0)
	dir120 := filepath.Dir(pl120)
	if err := os.WriteFile(filepath.Join(dir0, "seg_00001.ts"), make([]byte, 4096), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir120, "seg_00001.ts"), make([]byte, 4096), 0o644); err != nil {
		t.Fatal(err)
	}
	m.mu.Lock()
	m.sessions[sid0].lastAccess.Store(time.Now().Add(-30 * time.Second).UnixNano())
	m.mu.Unlock()
	m.cacheMaxBytes = 5000 // ~5 KB: two dirs (~8.3 KB total) exceed quota, one dir (~4.1 KB) fits!

	freed, deleted := m.PruneCache(false)
	if freed < 4096 || len(deleted) != 1 || deleted[0] != dir0 {
		t.Fatalf("expected quota prune to evict only idle sid0 (%s), got freed=%d deleted=%v", dir0, freed, deleted)
	}
	if _, err := os.Stat(dir0); !os.IsNotExist(err) {
		t.Fatalf("expected sid0 dir removed on quota prune")
	}
	if _, err := os.Stat(dir120); err != nil {
		t.Fatalf("expected active sid120 dir preserved on quota prune: %v", err)
	}
	if !m.SessionBelongsToFile(sid120, "movie-1") || m.SessionBelongsToFile(sid0, "movie-1") {
		t.Fatalf("unexpected SessionBelongsToFile results after quota prune")
	}
}

func TestExtractVideoThumbnail(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX shell mock ffmpeg script requires Unix")
	}

	// 1. Missing ffmpeg -> ErrTranscodeUnavailable.
	noFFCfg := newTestConfigManager(t, func(c *config.Config) {
		c.Media.FFmpegPath = filepath.Join(t.TempDir(), "missing-ffmpeg")
	})
	noFFMgr := NewManager(noFFCfg)
	defer func() { _ = noFFMgr.Close() }()
	mediaFile := createFakeMediaFile(t)
	if _, err := noFFMgr.ExtractVideoThumbnail(context.Background(), mediaFile, 5, 780); !errors.Is(err, ErrTranscodeUnavailable) {
		t.Fatalf("expected ErrTranscodeUnavailable, got %v", err)
	}

	writeThumbScript := func(body string) string {
		t.Helper()
		p := filepath.Join(t.TempDir(), "fake-thumb-ffmpeg.sh")
		if err := os.WriteFile(p, []byte(body), 0o755); err != nil {
			t.Fatalf("write fake thumb script: %v", err)
		}
		return p
	}

	// 2. Mock ffmpeg that verifies flags, fails when -ss 99 is passed (short video), and emits valid JPEG on retry at 0s.
	argsLog := filepath.Join(t.TempDir(), "thumb-args.log")
	fakeFF := writeThumbScript(fmt.Sprintf(`#!/bin/sh
echo "$*" >> %q
has_ss99=0
for arg in "$@"; do
  if [ "$arg" = "99.00" ]; then
    has_ss99=1
  fi
done
if [ "$has_ss99" = "1" ]; then
  echo "seek past EOF" >&2
  exit 1
fi
printf '\377\330\377\340\000\020JFIF\000\001\001\000\000\001\000\001\000\000\377\331'
exit 0
`, argsLog))

	cfgMgr := newTestConfigManager(t, func(c *config.Config) {
		c.Media.FFmpegPath = fakeFF
		c.Media.EnableTranscode = false // thumbnail extraction must work even if live transcoding is disabled
	})
	m := NewManager(cfgMgr)
	defer func() { _ = m.Close() }()

	jpg, err := m.ExtractVideoThumbnail(context.Background(), mediaFile, 12.5, 960)
	if err != nil {
		t.Fatalf("ExtractVideoThumbnail(12.5s): %v", err)
	}
	if len(jpg) < 4 || jpg[0] != 0xFF || jpg[1] != 0xD8 {
		t.Fatalf("expected valid JPEG magic bytes, got %x", jpg)
	}

	// Retry fallback at 0s when non-zero seek fails.
	jpgRetry, err := m.ExtractVideoThumbnail(context.Background(), mediaFile, 99, 780)
	if err != nil {
		t.Fatalf("ExtractVideoThumbnail(99s retry): %v", err)
	}
	if len(jpgRetry) < 4 || jpgRetry[0] != 0xFF || jpgRetry[1] != 0xD8 {
		t.Fatalf("expected valid JPEG after 0s retry, got %x", jpgRetry)
	}

	logBytes, err := os.ReadFile(argsLog)
	if err != nil {
		t.Fatalf("read args log: %v", err)
	}
	logStr := string(logBytes)
	if !strings.Contains(logStr, "-ss 12.50") || !strings.Contains(logStr, "-frames:v 1") || !strings.Contains(logStr, "format=yuvj420p") || !strings.Contains(logStr, "-vcodec mjpeg") {
		t.Fatalf("unexpected ffmpeg thumbnail args:\n%s", logStr)
	}

	// 3. Invalid non-JPEG output is rejected cleanly.
	badFF := writeThumbScript(`#!/bin/sh
printf 'NOT-A-JPEG'
exit 0
`)
	badCfg := newTestConfigManager(t, func(c *config.Config) {
		c.Media.FFmpegPath = badFF
	})
	badMgr := NewManager(badCfg)
	defer func() { _ = badMgr.Close() }()
	if _, err := badMgr.ExtractVideoThumbnail(context.Background(), mediaFile, 0, 780); err == nil {
		t.Fatalf("expected error for invalid non-JPEG thumbnail output")
	}

	// 4. Closed manager returns ErrManagerClosed.
	_ = m.Close()
	if _, err := m.ExtractVideoThumbnail(context.Background(), mediaFile, 0, 780); !errors.Is(err, ErrManagerClosed) {
		t.Fatalf("expected ErrManagerClosed after Close(), got %v", err)
	}
}

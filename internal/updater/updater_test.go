package updater

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func sha256Hex(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func fakeELFPayload(arch, tag string) []byte {
	hdr := make([]byte, 20)
	copy(hdr[0:4], []byte{0x7f, 'E', 'L', 'F'})
	hdr[4] = elfClass64
	hdr[5] = elfData2LSB
	hdr[6] = 1 // EV_CURRENT
	var machine uint16 = ELFMachineAMD64
	if strings.EqualFold(arch, "arm64") {
		machine = ELFMachineARM64
	}
	hdr[18] = byte(machine & 0xff)
	hdr[19] = byte(machine >> 8)
	payload := append([]byte{}, hdr...)
	payload = append(payload, []byte("velabox-test-binary:"+tag)...)
	payload = append(payload, bytes.Repeat([]byte{0x42}, 4096)...)
	return payload
}

func fakeExecutablePayload(targetOS string, tag string) []byte {
	return fakeExecutablePayloadFor(targetOS, runtime.GOARCH, tag)
}

func fakeExecutablePayloadFor(targetOS, targetArch, tag string) []byte {
	var header []byte
	switch targetOS {
	case "darwin":
		header = []byte{0xcf, 0xfa, 0xed, 0xfe} // Mach-O 64-bit LE
	case "windows":
		header = []byte{'M', 'Z', 0x90, 0x00}
	default:
		return fakeELFPayload(targetArch, tag)
	}
	payload := append([]byte{}, header...)
	payload = append(payload, []byte("velabox-test-binary:"+tag)...)
	payload = append(payload, bytes.Repeat([]byte{0x42}, 4096)...)
	return payload
}

func TestSemVerParsingAndComparison(t *testing.T) {
	cases := []struct {
		a, b string
		want int
	}{
		{"v1.2.0", "1.2.0", 0},
		{"V1.2.0", "1.2.0", 0},
		{"1.2.0", "1.2.1", -1},
		{"1.2.1", "1.2.0", 1},
		{"1.10.0", "1.2.9", 1},
		{"2.0.0", "1.99.99", 1},
		{"1.2.0-alpha", "1.2.0", -1},
		{"1.2.0", "1.2.0-rc.1", 1},
		{"1.2.0-alpha", "1.2.0-alpha.1", -1},
		{"1.2.0-alpha.1", "1.2.0-alpha.beta", -1},
		{"1.2.0-beta", "1.2.0-beta.2", -1},
		{"1.2.0-beta.2", "1.2.0-beta.11", -1},
		{"1.2.0-beta.11", "1.2.0-rc.1", -1},
		{"1.2.0-rc.1", "1.2.0", -1},
		{"1.2.0+build.1", "1.2.0+build.2", 0},
		{"v1.2.0-rc.1+abc", "1.2.0-rc.1+def", 0},
	}

	for _, tc := range cases {
		got, err := CompareSemVer(tc.a, tc.b)
		if err != nil {
			t.Fatalf("CompareSemVer(%q, %q) unexpected error: %v", tc.a, tc.b, err)
		}
		if got != tc.want {
			t.Errorf("CompareSemVer(%q, %q) = %d, want %d", tc.a, tc.b, got, tc.want)
		}
	}

	for _, invalid := range []string{"", "v", "dev", "1.2", "1.2.3.4", "01.2.3", "1.02.3", "1.2.3-", "1.2.3+", "1.2.x", "1.2.3-rc..1", "1.2.3-rc!1"} {
		if _, err := ParseSemVer(invalid); err == nil {
			t.Errorf("ParseSemVer(%q) expected error, got nil", invalid)
		}
	}

	newer, err := IsNewer("v1.2.1", "1.2.0")
	if err != nil || !newer {
		t.Fatalf("IsNewer(v1.2.1, 1.2.0) = %v, %v", newer, err)
	}
	if !SameVersion("v1.2.0", "1.2.0+20261128") {
		t.Fatalf("expected SameVersion true for v1.2.0 and 1.2.0+20261128")
	}
}

func TestSecurityURLAndMagicValidation(t *testing.T) {
	// Valid feed URLs
	for _, u := range []string{
		"https://download.velacloud.app/velabox/latest.json",
		"https://mirror.example.org/velabox/latest.json",
		"http://127.0.0.1:8080/latest.json",
		"http://localhost:8080/latest.json",
		"http://[::1]:8080/latest.json",
	} {
		if _, err := ValidateFeedURL(u); err != nil {
			t.Errorf("ValidateFeedURL(%q) unexpectedly rejected: %v", u, err)
		}
	}

	// Rejected feed URLs
	for _, u := range []string{
		"",
		"http://download.velacloud.app/velabox/latest.json",
		"http://evil.example.com/latest.json",
		"ftp://download.velacloud.app/latest.json",
		"file:///etc/passwd",
		"https://download.velacloud.app@evil.com/latest.json",
		"https:///missing-host",
	} {
		if _, err := ValidateFeedURL(u); !errors.Is(err, ErrSecurityViolation) {
			t.Errorf("ValidateFeedURL(%q) expected ErrSecurityViolation, got %v", u, err)
		}
	}

	officialFeed, _ := url.Parse("https://download.velacloud.app/velabox/latest.json")
	mirrorFeed, _ := url.Parse("https://mirror.example.org/velabox/latest.json")
	loopbackFeed, _ := url.Parse("http://127.0.0.1:9999/latest.json")

	// Valid download URLs
	for _, tc := range []struct {
		dl   string
		feed *url.URL
	}{
		{"https://download.velacloud.app/velabox/v1.3.0/velabox-linux-amd64", officialFeed},
		{"https://mirror.example.org/velabox/velabox-linux-amd64", mirrorFeed},
		{"https://download.velacloud.app/velabox/velabox-linux-amd64", mirrorFeed},
		{"http://127.0.0.1:9999/velabox-linux-amd64", loopbackFeed},
	} {
		if _, err := ValidateDownloadURL(tc.dl, tc.feed); err != nil {
			t.Errorf("ValidateDownloadURL(%q, %q) unexpectedly failed: %v", tc.dl, tc.feed, err)
		}
	}

	// Rejected download URLs (downgrade & cross-host)
	for _, tc := range []struct {
		dl   string
		feed *url.URL
	}{
		{"http://download.velacloud.app/velabox/velabox-linux-amd64", officialFeed},
		{"http://127.0.0.1:8080/velabox", officialFeed},
		{"https://evil.example.com/velabox", officialFeed},
		{"https://evil.example.com/velabox", loopbackFeed},
		{"http://evil.example.com/velabox", loopbackFeed},
	} {
		if _, err := ValidateDownloadURL(tc.dl, tc.feed); !errors.Is(err, ErrSecurityViolation) {
			t.Errorf("ValidateDownloadURL(%q, %q) expected ErrSecurityViolation, got %v", tc.dl, tc.feed, err)
		}
	}

	// Magic headers
	if err := ValidateExecutableMagic([]byte{0x7f, 'E', 'L', 'F', 0x02}, "linux"); err != nil {
		t.Errorf("valid ELF rejected: %v", err)
	}
	if err := ValidateExecutableMagic([]byte{0xcf, 0xfa, 0xed, 0xfe, 0x01}, "darwin"); err != nil {
		t.Errorf("valid Mach-O 64 LE rejected: %v", err)
	}
	if err := ValidateExecutableMagic([]byte{0xca, 0xfe, 0xba, 0xbe, 0x00}, "darwin"); err != nil {
		t.Errorf("valid Mach-O Universal rejected: %v", err)
	}
	if err := ValidateExecutableMagic([]byte("<html>err"), "linux"); !errors.Is(err, ErrSecurityViolation) {
		t.Errorf("HTML payload should fail Linux ELF check, got %v", err)
	}
	if err := ValidateExecutableMagic([]byte{0x7f, 'E', 'L', 'F'}, "darwin"); !errors.Is(err, ErrSecurityViolation) {
		t.Errorf("ELF payload should fail macOS Mach-O check, got %v", err)
	}
	if err := ValidateExecutableMagic([]byte{0x7f, 'E'}, "linux"); !errors.Is(err, ErrSecurityViolation) {
		t.Errorf("short payload should fail magic check, got %v", err)
	}
}

func TestCheckETag304NotModifiedAndCoalescing(t *testing.T) {
	var manifestHits atomic.Int32
	var notModHits atomic.Int32
	const etagVal = `"velabox-v130-etag"`

	handlerEntered := make(chan struct{})
	releaseHandler := make(chan struct{})
	var enterOnce sync.Once

	binBytes := fakeELFPayload("amd64", "1.3.0")
	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/latest.json" {
			if r.Header.Get("If-None-Match") == etagVal {
				notModHits.Add(1)
				w.WriteHeader(http.StatusNotModified)
				return
			}
			enterOnce.Do(func() { close(handlerEntered) })
			<-releaseHandler
			manifestHits.Add(1)
			w.Header().Set("ETag", etagVal)
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(Manifest{
				SchemaVersion: 1,
				Product:       "velabox",
				DisplayName:   "VelaBox",
				Channel:       "stable",
				Version:       "1.3.0",
				PublishedAt:   "2026-11-28T00:00:00Z",
				ReleaseNotes:  ReleaseNotes{ZH: "新增自动更新", EN: "Added auto update"},
				Platforms: map[string]PlatformAsset{
					"linux-amd64": {
						Status:   "available",
						URL:      srv.URL + "/velabox-linux-amd64",
						Filename: "velabox-linux-amd64",
						SHA256:   sha256Hex(binBytes),
						Size:     int64(len(binBytes)),
						Format:   "binary",
					},
				},
			})
		}
	}))
	defer srv.Close()

	mgr := NewManager("v1.2.0",
		WithPlatform("linux", "amd64"),
		WithDockerDetector(func() bool { return false }),
		WithEnvLookup(func(string) string { return "" }),
		WithConfigProvider(func() Settings {
			s := DefaultSettings()
			s.FeedURL = srv.URL + "/latest.json"
			return s
		}),
	)

	// 1. Concurrent Check calls coalesce to 1 HTTP request using deterministic channel barrier.
	const callers = 6
	var wg sync.WaitGroup
	errs := make(chan error, callers)
	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			snap, err := mgr.Check(context.Background())
			if err != nil {
				errs <- err
				return
			}
			if snap.Status != StatusAvailable || !snap.UpdateAvailable || snap.Latest == nil || snap.Latest.Version != "1.3.0" {
				errs <- fmt.Errorf("unexpected snapshot: %+v", snap)
			}
		}()
	}

	// Wait until HTTP handler is entered AND all callers have joined the shared checkFlight.
	select {
	case <-handlerEntered:
	case <-time.After(3 * time.Second):
		close(releaseHandler)
		t.Fatalf("timed out waiting for manifest handler entry")
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		mgr.mu.Lock()
		waiters := 0
		if mgr.checkFlight != nil {
			waiters = mgr.checkFlight.waiters
		}
		mgr.mu.Unlock()
		if waiters == callers {
			break
		}
		runtime.Gosched()
	}
	close(releaseHandler)

	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent Check failed: %v", err)
	}
	if manifestHits.Load() != 1 {
		t.Fatalf("expected concurrent checks to coalesce to 1 HTTP hit, got %d", manifestHits.Load())
	}

	// 2. Subsequent Check sends If-None-Match and handles 304 Not Modified cleanly.
	snap2, err := mgr.Check(context.Background())
	if err != nil {
		t.Fatalf("second Check failed: %v", err)
	}
	if notModHits.Load() != 1 || manifestHits.Load() != 1 {
		t.Fatalf("expected 1 304 hit and 1 200 hit, got 304=%d 200=%d", notModHits.Load(), manifestHits.Load())
	}
	if snap2.Status != StatusAvailable || !snap2.UpdateAvailable || snap2.Latest.Version != "1.3.0" {
		t.Fatalf("unexpected snapshot after 304: %+v", snap2)
	}
}

func TestApplyUpdateSuccessAtomicSwapAndBackup(t *testing.T) {
	dir := t.TempDir()
	fakeExe := filepath.Join(dir, "velabox")
	oldBytes := fakeExecutablePayload(runtime.GOOS, "1.2.0")
	if err := os.WriteFile(fakeExe, oldBytes, 0o755); err != nil {
		t.Fatalf("write fake exe: %v", err)
	}

	newBytes := fakeExecutablePayload(runtime.GOOS, "1.3.0")
	newSHA := sha256Hex(newBytes)

	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/latest.json":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(Manifest{
				SchemaVersion: 1,
				Product:       "velabox",
				DisplayName:   "VelaBox",
				Channel:       "stable",
				Version:       "1.3.0",
				PublishedAt:   "2026-11-28T03:00:00Z",
				ReleaseNotes:  ReleaseNotes{ZH: "性能优化与自动更新", EN: "Perf and auto-update"},
				Platforms: map[string]PlatformAsset{
					CurrentPlatform(): {
						Status:   "available",
						URL:      srv.URL + "/downloads/velabox",
						Filename: "velabox-" + CurrentPlatform(),
						SHA256:   newSHA,
						Size:     int64(len(newBytes)),
						Format:   "binary",
					},
				},
			})
		case "/downloads/velabox":
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(newBytes)))
			_, _ = w.Write(newBytes)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	restarted := make(chan struct{}, 1)
	mgr := NewManager("v1.2.0",
		WithDockerDetector(func() bool { return false }),
		WithExecutablePath(func() (string, error) { return fakeExe, nil }),
		WithRestartDelay(10*time.Millisecond),
		WithRestartHook(func() {
			restarted <- struct{}{}
		}),
		WithEnvLookup(func(key string) string {
			if key == EnvUpdateURL {
				return srv.URL + "/latest.json"
			}
			return ""
		}),
	)

	snap, err := mgr.ApplyUpdate(context.Background(), true)
	if err != nil {
		t.Fatalf("ApplyUpdate failed: %v", err)
	}
	if snap.Status != StatusReadyToRestart || snap.Progress.Percent != 100 || snap.Progress.BytesDownloaded != int64(len(newBytes)) {
		t.Fatalf("unexpected post-apply snapshot: %+v", snap)
	}
	if snap.UpdateAvailable {
		t.Fatalf("expected UpdateAvailable=false after ready_to_restart")
	}
	if snap.ApplyRunning || mgr.Status().ApplyRunning {
		t.Fatalf("expected ApplyRunning=false after ApplyUpdate returns, snap=%+v status=%+v", snap, mgr.Status())
	}

	// Verify executable atomically replaced and chmod 0755.
	gotExe, err := os.ReadFile(fakeExe)
	if err != nil {
		t.Fatalf("read replaced exe: %v", err)
	}
	if !bytes.Equal(gotExe, newBytes) {
		t.Fatalf("replaced binary content mismatch")
	}
	info, err := os.Stat(fakeExe)
	if err != nil {
		t.Fatalf("stat replaced exe: %v", err)
	}
	if info.Mode().Perm() != 0o755 {
		t.Fatalf("expected replaced exe perm 0755, got %o", info.Mode().Perm())
	}

	// Verify <exe>.bak preserved exact previous binary.
	gotBak, err := os.ReadFile(fakeExe + ".bak")
	if err != nil {
		t.Fatalf("read backup exe: %v", err)
	}
	if !bytes.Equal(gotBak, oldBytes) {
		t.Fatalf("backup binary content mismatch")
	}

	// Verify no leftover temp files.
	entries, _ := os.ReadDir(dir)
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), ".velabox-update-") {
			t.Fatalf("leftover temp file found: %s", e.Name())
		}
	}

	// Verify restart hook fired.
	select {
	case <-restarted:
	case <-time.After(1 * time.Second):
		t.Fatalf("expected restart hook to be invoked")
	}
}

func TestApplyUpdateCorruptSHA256CleansTempAndLeavesOriginalIntact(t *testing.T) {
	dir := t.TempDir()
	fakeExe := filepath.Join(dir, "velabox")
	oldBytes := fakeExecutablePayload(runtime.GOOS, "1.2.0")
	if err := os.WriteFile(fakeExe, oldBytes, 0o755); err != nil {
		t.Fatalf("write fake exe: %v", err)
	}

	corruptBytes := fakeExecutablePayload(runtime.GOOS, "tampered")
	expectedBytes := fakeExecutablePayload(runtime.GOOS, "1.3.0-legit")
	wrongSHA := sha256Hex(expectedBytes)

	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/latest.json":
			_ = json.NewEncoder(w).Encode(Manifest{
				SchemaVersion: 1,
				Product:       "velabox",
				Version:       "1.3.0",
				Platforms: map[string]PlatformAsset{
					CurrentPlatform(): {
						Status: "available",
						URL:    srv.URL + "/bin",
						SHA256: wrongSHA,
						Size:   int64(len(corruptBytes)),
						Format: "binary",
					},
				},
			})
		case "/bin":
			_, _ = w.Write(corruptBytes)
		}
	}))
	defer srv.Close()

	var restarted atomic.Bool
	mgr := NewManager("v1.2.0",
		WithDockerDetector(func() bool { return false }),
		WithExecutablePath(func() (string, error) { return fakeExe, nil }),
		WithRestartHook(func() { restarted.Store(true) }),
		WithEnvLookup(func(string) string { return "" }),
		WithConfigProvider(func() Settings {
			s := DefaultSettings()
			s.FeedURL = srv.URL + "/latest.json"
			return s
		}),
	)

	snap, err := mgr.ApplyUpdate(context.Background(), true)
	if !errors.Is(err, ErrSecurityViolation) || !strings.Contains(err.Error(), "sha256 mismatch") {
		t.Fatalf("expected sha256 mismatch ErrSecurityViolation, got %v", err)
	}
	if snap.Status != StatusError {
		t.Fatalf("expected status=error, got %s", snap.Status)
	}
	if restarted.Load() {
		t.Fatalf("restart hook must NOT fire on sha256 mismatch")
	}

	// Original binary untouched.
	gotExe, _ := os.ReadFile(fakeExe)
	if !bytes.Equal(gotExe, oldBytes) {
		t.Fatalf("original binary was modified on sha256 failure!")
	}
	// Zero leftover temp files.
	entries, _ := os.ReadDir(dir)
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), ".velabox-update-") {
			t.Fatalf("temp file leaked after sha256 failure: %s", e.Name())
		}
	}
}

func TestApplyUpdateRejectsInvalidMagicAndOversizedPayload(t *testing.T) {
	dir := t.TempDir()
	fakeExe := filepath.Join(dir, "velabox")
	oldBytes := fakeExecutablePayload("linux", "1.2.0")
	if err := os.WriteFile(fakeExe, oldBytes, 0o755); err != nil {
		t.Fatalf("write fake exe: %v", err)
	}

	htmlPayload := []byte("<!DOCTYPE html><html><body>502 Bad Gateway</body></html>")
	htmlSHA := sha256Hex(htmlPayload)

	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/bad-magic.json":
			_ = json.NewEncoder(w).Encode(Manifest{
				SchemaVersion: 1,
				Product:       "velabox",
				Version:       "1.3.0",
				Platforms: map[string]PlatformAsset{
					"linux-amd64": {
						Status: "available",
						URL:    srv.URL + "/html",
						SHA256: htmlSHA,
						Size:   int64(len(htmlPayload)),
					},
				},
			})
		case "/html":
			_, _ = w.Write(htmlPayload)
		case "/oversize.json":
			big := fakeELFPayload("amd64", "huge")
			_ = json.NewEncoder(w).Encode(Manifest{
				SchemaVersion: 1,
				Product:       "velabox",
				Version:       "1.3.0",
				Platforms: map[string]PlatformAsset{
					"linux-amd64": {
						Status: "available",
						URL:    srv.URL + "/big",
						SHA256: sha256Hex(big),
						Size:   0, // force stream size enforcement
					},
				},
			})
		case "/big":
			_, _ = w.Write(fakeELFPayload("amd64", "huge"))
		}
	}))
	defer srv.Close()

	// 1. Bad magic header rejected and temp cleaned.
	mgr1 := NewManager("v1.2.0",
		WithPlatform("linux", "amd64"),
		WithDockerDetector(func() bool { return false }),
		WithExecutablePath(func() (string, error) { return fakeExe, nil }),
		WithEnvLookup(func(string) string { return "" }),
		WithConfigProvider(func() Settings {
			s := DefaultSettings()
			s.FeedURL = srv.URL + "/bad-magic.json"
			return s
		}),
	)
	if _, err := mgr1.ApplyUpdate(context.Background(), false); !errors.Is(err, ErrSecurityViolation) || !strings.Contains(err.Error(), "ELF magic") {
		t.Fatalf("expected ELF magic violation, got %v", err)
	}

	// 2. Oversized download rejected by stream limit.
	mgr2 := NewManager("v1.2.0",
		WithPlatform("linux", "amd64"),
		WithMaxBinaryBytes(128),
		WithDockerDetector(func() bool { return false }),
		WithExecutablePath(func() (string, error) { return fakeExe, nil }),
		WithEnvLookup(func(string) string { return "" }),
		WithConfigProvider(func() Settings {
			s := DefaultSettings()
			s.FeedURL = srv.URL + "/oversize.json"
			return s
		}),
	)
	if _, err := mgr2.ApplyUpdate(context.Background(), false); !errors.Is(err, ErrSecurityViolation) || !strings.Contains(err.Error(), "exceeds max allowed size") {
		t.Fatalf("expected oversize ErrSecurityViolation, got %v", err)
	}

	// Verify zero temp files leaked and original untouched.
	entries, _ := os.ReadDir(dir)
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), ".velabox-update-") {
			t.Fatalf("temp file leaked: %s", e.Name())
		}
	}
	got, _ := os.ReadFile(fakeExe)
	if !bytes.Equal(got, oldBytes) {
		t.Fatalf("original binary altered on rejected updates")
	}
}

func TestSecurityNonHTTPSCrossHostAndRedirectBlocking(t *testing.T) {
	binBytes := fakeExecutablePayload("linux", "1.3.0")
	validSHA := sha256Hex(binBytes)

	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/cross-host.json":
			_ = json.NewEncoder(w).Encode(Manifest{
				SchemaVersion: 1,
				Product:       "velabox",
				Version:       "1.3.0",
				Platforms: map[string]PlatformAsset{
					"linux-amd64": {
						Status: "available",
						URL:    "https://evil.attacker.invalid/velabox",
						SHA256: validSHA,
					},
				},
			})
		case "/non-https-dl.json":
			_ = json.NewEncoder(w).Encode(Manifest{
				SchemaVersion: 1,
				Product:       "velabox",
				Version:       "1.3.0",
				Platforms: map[string]PlatformAsset{
					"linux-amd64": {
						Status: "available",
						URL:    "http://download.velacloud.app/velabox",
						SHA256: validSHA,
					},
				},
			})
		case "/redirect-feed":
			http.Redirect(w, r, "https://evil.attacker.invalid/latest.json", http.StatusFound)
		case "/redirect-dl.json":
			_ = json.NewEncoder(w).Encode(Manifest{
				SchemaVersion: 1,
				Product:       "velabox",
				Version:       "1.3.0",
				Platforms: map[string]PlatformAsset{
					"linux-amd64": {
						Status: "available",
						URL:    srv.URL + "/redirect-bin",
						SHA256: validSHA,
					},
				},
			})
		case "/redirect-bin":
			http.Redirect(w, r, "https://evil.attacker.invalid/velabox", http.StatusFound)
		}
	}))
	defer srv.Close()

	// 1. Non-HTTPS remote feed URL rejected before network I/O.
	mgrNonHTTPS := NewManager("v1.2.0",
		WithPlatform("linux", "amd64"),
		WithEnvLookup(func(string) string { return "" }),
		WithConfigProvider(func() Settings {
			s := DefaultSettings()
			s.FeedURL = "http://download.velacloud.app/velabox/latest.json"
			return s
		}),
	)
	if _, err := mgrNonHTTPS.Check(context.Background()); !errors.Is(err, ErrSecurityViolation) {
		t.Fatalf("expected non-HTTPS feed rejection, got %v", err)
	}

	// 2. Cross-host download URL in manifest rejected.
	mgrCrossHost := NewManager("v1.2.0",
		WithPlatform("linux", "amd64"),
		WithEnvLookup(func(string) string { return "" }),
		WithConfigProvider(func() Settings {
			s := DefaultSettings()
			s.FeedURL = srv.URL + "/cross-host.json"
			return s
		}),
	)
	if _, err := mgrCrossHost.Check(context.Background()); !errors.Is(err, ErrSecurityViolation) {
		t.Fatalf("expected cross-host download URL rejection, got %v", err)
	}

	// 3. Non-HTTPS download URL in manifest rejected.
	mgrNonHTTPSDL := NewManager("v1.2.0",
		WithPlatform("linux", "amd64"),
		WithEnvLookup(func(string) string { return "" }),
		WithConfigProvider(func() Settings {
			s := DefaultSettings()
			s.FeedURL = srv.URL + "/non-https-dl.json"
			return s
		}),
	)
	if _, err := mgrNonHTTPSDL.Check(context.Background()); !errors.Is(err, ErrSecurityViolation) {
		t.Fatalf("expected non-HTTPS download URL rejection, got %v", err)
	}

	// 4. Cross-host redirect on manifest fetch rejected.
	mgrRedirectFeed := NewManager("v1.2.0",
		WithPlatform("linux", "amd64"),
		WithEnvLookup(func(string) string { return "" }),
		WithConfigProvider(func() Settings {
			s := DefaultSettings()
			s.FeedURL = srv.URL + "/redirect-feed"
			return s
		}),
	)
	if _, err := mgrRedirectFeed.Check(context.Background()); !errors.Is(err, ErrSecurityViolation) {
		t.Fatalf("expected cross-host manifest redirect blocked, got %v", err)
	}

	// 5. Cross-host redirect on binary download rejected.
	dir := t.TempDir()
	fakeExe := filepath.Join(dir, "velabox")
	_ = os.WriteFile(fakeExe, fakeExecutablePayload("linux", "1.2.0"), 0o755)
	mgrRedirectDL := NewManager("v1.2.0",
		WithPlatform("linux", "amd64"),
		WithDockerDetector(func() bool { return false }),
		WithExecutablePath(func() (string, error) { return fakeExe, nil }),
		WithEnvLookup(func(string) string { return "" }),
		WithConfigProvider(func() Settings {
			s := DefaultSettings()
			s.FeedURL = srv.URL + "/redirect-dl.json"
			return s
		}),
	)
	if _, err := mgrRedirectDL.ApplyUpdate(context.Background(), false); !errors.Is(err, ErrSecurityViolation) {
		t.Fatalf("expected cross-host binary redirect blocked, got %v", err)
	}
}

func TestComingSoonMissingPlatformAndSkipVersion(t *testing.T) {
	binBytes := fakeExecutablePayload("linux", "1.3.0")
	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/coming-soon.json":
			_ = json.NewEncoder(w).Encode(Manifest{
				SchemaVersion: 1,
				Product:       "velabox",
				Version:       "1.3.0",
				ReleaseNotes:  ReleaseNotes{ZH: "即将发布", EN: "Coming soon"},
				Platforms: map[string]PlatformAsset{
					"linux-arm64": {Status: "coming_soon"},
				},
			})
		case "/available.json":
			_ = json.NewEncoder(w).Encode(Manifest{
				SchemaVersion: 1,
				Product:       "velabox",
				Version:       "1.3.0",
				Platforms: map[string]PlatformAsset{
					"linux-amd64": {
						Status: "available",
						URL:    srv.URL + "/bin",
						SHA256: sha256Hex(binBytes),
					},
				},
			})
		}
	}))
	defer srv.Close()

	// 1. Explicit coming_soon platform status -> no error, StatusComingSoon.
	mgrSoon := NewManager("v1.2.0",
		WithPlatform("linux", "arm64"),
		WithEnvLookup(func(string) string { return "" }),
		WithConfigProvider(func() Settings {
			s := DefaultSettings()
			s.FeedURL = srv.URL + "/coming-soon.json"
			return s
		}),
	)
	snap, err := mgrSoon.Check(context.Background())
	if err != nil {
		t.Fatalf("coming_soon check should not return error, got %v", err)
	}
	if snap.Status != StatusComingSoon || snap.UpdateAvailable {
		t.Fatalf("expected StatusComingSoon and UpdateAvailable=false, got %+v", snap)
	}
	if _, err := mgrSoon.ApplyUpdate(context.Background(), false); !errors.Is(err, ErrPlatformComingSoon) {
		t.Fatalf("expected ErrPlatformComingSoon on ApplyUpdate, got %v", err)
	}

	// 2. Missing platform entry -> gracefully reported as coming_soon.
	mgrMissing := NewManager("v1.2.0",
		WithPlatform("darwin", "arm64"),
		WithEnvLookup(func(string) string { return "" }),
		WithConfigProvider(func() Settings {
			s := DefaultSettings()
			s.FeedURL = srv.URL + "/coming-soon.json"
			return s
		}),
	)
	snapMissing, err := mgrMissing.Check(context.Background())
	if err != nil {
		t.Fatalf("missing platform check should not error, got %v", err)
	}
	if snapMissing.Status != StatusComingSoon || snapMissing.UpdateAvailable {
		t.Fatalf("expected missing platform to report coming_soon, got %+v", snapMissing)
	}

	// 3. SkipVersion suppresses UpdateAvailable until cleared.
	mgrSkip := NewManager("v1.2.0",
		WithPlatform("linux", "amd64"),
		WithEnvLookup(func(string) string { return "" }),
		WithConfigProvider(func() Settings {
			s := DefaultSettings()
			s.FeedURL = srv.URL + "/available.json"
			return s
		}),
	)
	snapAvail, err := mgrSkip.Check(context.Background())
	if err != nil || !snapAvail.UpdateAvailable {
		t.Fatalf("expected update available, snap=%+v err=%v", snapAvail, err)
	}
	snapSkipped, err := mgrSkip.SkipVersion("v1.3.0")
	if err != nil {
		t.Fatalf("SkipVersion failed: %v", err)
	}
	if snapSkipped.SkippedVersion != "1.3.0" || snapSkipped.UpdateAvailable || mgrSkip.HasUpdateAvailable() {
		t.Fatalf("expected skipped version to suppress UpdateAvailable, got %+v", snapSkipped)
	}
	snapCleared, err := mgrSkip.SkipVersion("")
	if err != nil || !snapCleared.UpdateAvailable {
		t.Fatalf("expected clearing skip to re-enable UpdateAvailable, got %+v err=%v", snapCleared, err)
	}
}

func TestMalformedJSONHTTP500AndTimeoutErrors(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/malformed":
			_, _ = w.Write([]byte("{not valid json"))
		case "/bad-schema":
			_, _ = w.Write([]byte(`{"schema_version":99,"product":"velabox","version":"1.3.0"}`))
		case "/wrong-product":
			_, _ = w.Write([]byte(`{"schema_version":1,"product":"velaplay","version":"1.3.0"}`))
		case "/500":
			http.Error(w, "upstream failure", http.StatusInternalServerError)
		case "/slow":
			select {
			case <-r.Context().Done():
			case <-time.After(2 * time.Second):
			}
			_, _ = w.Write([]byte(`{}`))
		}
	}))
	defer srv.Close()

	for _, tc := range []struct {
		name string
		path string
		want string
	}{
		{"malformed JSON", "/malformed", "parse update manifest JSON"},
		{"bad schema", "/bad-schema", "unsupported manifest schema_version"},
		{"wrong product", "/wrong-product", "does not match velabox"},
		{"http 500", "/500", "HTTP 500"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mgr := NewManager("v1.2.0",
				WithPlatform("linux", "amd64"),
				WithEnvLookup(func(string) string { return "" }),
				WithConfigProvider(func() Settings {
					s := DefaultSettings()
					s.FeedURL = srv.URL + tc.path
					return s
				}),
			)
			snap, err := mgr.Check(context.Background())
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("expected error containing %q, got %v", tc.want, err)
			}
			if snap.Status != StatusError || snap.Error == "" {
				t.Fatalf("expected StatusError with message, got %+v", snap)
			}
		})
	}

	// Timeout error
	mgrSlow := NewManager("v1.2.0",
		WithPlatform("linux", "amd64"),
		WithCheckTimeout(80*time.Millisecond),
		WithEnvLookup(func(string) string { return "" }),
		WithConfigProvider(func() Settings {
			s := DefaultSettings()
			s.FeedURL = srv.URL + "/slow"
			return s
		}),
	)
	snapSlow, err := mgrSlow.Check(context.Background())
	if err == nil {
		t.Fatalf("expected timeout error on slow feed")
	}
	if snapSlow.Status != StatusError {
		t.Fatalf("expected StatusError after timeout, got %+v", snapSlow)
	}
}

func TestDockerReadOnlyDirectoryGuidance(t *testing.T) {
	// 1. Even on a WRITABLE directory, Docker defaults to CanSelfUpdate=false and immediately rejects
	// ApplyUpdate and StartApplyAsync with ErrDockerReadOnly (without network I/O).
	writableDir := t.TempDir()
	fakeExeWritable := filepath.Join(writableDir, "velabox")
	if err := os.WriteFile(fakeExeWritable, fakeELFPayload("amd64", "1.2.0"), 0o755); err != nil {
		t.Fatalf("write fake exe: %v", err)
	}

	var downloadHits atomic.Int32
	binBytes := fakeELFPayload("amd64", "1.3.0")
	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/latest.json":
			_ = json.NewEncoder(w).Encode(Manifest{
				SchemaVersion: 1,
				Product:       "velabox",
				Version:       "1.3.0",
				Platforms: map[string]PlatformAsset{
					"linux-amd64": {
						Status: "available",
						URL:    srv.URL + "/bin",
						SHA256: sha256Hex(binBytes),
						Size:   int64(len(binBytes)),
					},
				},
			})
		case "/bin":
			downloadHits.Add(1)
			_, _ = w.Write(binBytes)
		}
	}))
	defer srv.Close()

	mgrDefault := NewManager("v1.2.0",
		WithPlatform("linux", "amd64"),
		WithDockerDetector(func() bool { return true }),
		WithExecutablePath(func() (string, error) { return fakeExeWritable, nil }),
		WithEnvLookup(func(string) string { return "" }),
		WithConfigProvider(func() Settings {
			s := DefaultSettings()
			s.FeedURL = srv.URL + "/latest.json"
			return s
		}),
	)

	status := mgrDefault.Status()
	if !status.RunningInDocker || status.CanSelfUpdate || !strings.Contains(status.SelfUpdateHint, "docker compose pull") {
		t.Fatalf("expected Docker CanSelfUpdate=false even on writable dir, got %+v", status)
	}
	if _, err := mgrDefault.ApplyUpdate(context.Background(), false); !errors.Is(err, ErrDockerReadOnly) || !strings.Contains(err.Error(), "docker compose pull") {
		t.Fatalf("expected immediate ErrDockerReadOnly on ApplyUpdate, got %v", err)
	}
	if _, err := mgrDefault.StartApplyAsync(false); !errors.Is(err, ErrDockerReadOnly) {
		t.Fatalf("expected immediate ErrDockerReadOnly on StartApplyAsync, got %v", err)
	}
	if downloadHits.Load() != 0 {
		t.Fatalf("expected zero binary download attempts when Docker self-update disabled, got %d", downloadHits.Load())
	}

	// 2. With VELABOX_ALLOW_DOCKER_SELF_UPDATE=true on a writable dir, CanSelfUpdate=true with guidance.
	mgrOptIn := NewManager("v1.2.0",
		WithPlatform("linux", "amd64"),
		WithDockerDetector(func() bool { return true }),
		WithExecutablePath(func() (string, error) { return fakeExeWritable, nil }),
		WithEnvLookup(func(k string) string {
			if k == EnvAllowDockerSelfUpdate {
				return "true"
			}
			return ""
		}),
		WithConfigProvider(func() Settings {
			s := DefaultSettings()
			s.FeedURL = srv.URL + "/latest.json"
			return s
		}),
	)
	optInStatus := mgrOptIn.Status()
	if !optInStatus.CanSelfUpdate || !strings.Contains(optInStatus.SelfUpdateHint, EnvAllowDockerSelfUpdate) {
		t.Fatalf("expected opt-in Docker self-update enabled with hint, got %+v", optInStatus)
	}

	// 3. Even with VELABOX_ALLOW_DOCKER_SELF_UPDATE=true, non-writable dir still reports CanSelfUpdate=false.
	if os.Geteuid() != 0 {
		roDir := t.TempDir()
		fakeExeRO := filepath.Join(roDir, "velabox")
		if err := os.WriteFile(fakeExeRO, fakeELFPayload("amd64", "1.2.0"), 0o755); err != nil {
			t.Fatalf("write ro fake exe: %v", err)
		}
		if err := os.Chmod(roDir, 0o555); err != nil {
			t.Fatalf("chmod roDir: %v", err)
		}
		t.Cleanup(func() { _ = os.Chmod(roDir, 0o755) })

		mgrRO := NewManager("v1.2.0",
			WithPlatform("linux", "amd64"),
			WithDockerDetector(func() bool { return true }),
			WithExecutablePath(func() (string, error) { return fakeExeRO, nil }),
			WithEnvLookup(func(k string) string {
				if k == EnvAllowDockerSelfUpdate {
					return "true"
				}
				return ""
			}),
			WithConfigProvider(func() Settings {
				s := DefaultSettings()
				s.FeedURL = srv.URL + "/latest.json"
				return s
			}),
		)
		roStatus := mgrRO.Status()
		if roStatus.CanSelfUpdate {
			t.Fatalf("expected CanSelfUpdate=false on read-only dir even with opt-in, got %+v", roStatus)
		}
		if _, err := mgrRO.ApplyUpdate(context.Background(), false); !errors.Is(err, ErrDockerReadOnly) {
			t.Fatalf("expected ErrDockerReadOnly on RO dir apply, got %v", err)
		}
	}
}

func TestEmptyAndMissingProductRejected(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/empty":
			_, _ = w.Write([]byte(`{"schema_version":1,"product":"","version":"1.3.0","platforms":{}}`))
		case "/missing":
			_, _ = w.Write([]byte(`{"schema_version":1,"version":"1.3.0","platforms":{}}`))
		case "/spaces":
			_, _ = w.Write([]byte(`{"schema_version":1,"product":"   ","version":"1.3.0","platforms":{}}`))
		}
	}))
	defer srv.Close()

	for _, path := range []string{"/empty", "/missing", "/spaces"} {
		t.Run(path, func(t *testing.T) {
			mgr := NewManager("v1.2.0",
				WithPlatform("linux", "amd64"),
				WithEnvLookup(func(string) string { return "" }),
				WithConfigProvider(func() Settings {
					s := DefaultSettings()
					s.FeedURL = srv.URL + path
					return s
				}),
			)
			snap, err := mgr.Check(context.Background())
			if !errors.Is(err, ErrSecurityViolation) || !strings.Contains(err.Error(), "does not match velabox") {
				t.Fatalf("expected fail-closed product ErrSecurityViolation for %s, got %v", path, err)
			}
			if snap.Status != StatusError {
				t.Fatalf("expected StatusError, got %s", snap.Status)
			}
		})
	}
}

func TestVersionLessOrEqualCurrentPrecedesComingSoon(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/equal-soon":
			_ = json.NewEncoder(w).Encode(Manifest{
				SchemaVersion: 1,
				Product:       "velabox",
				Version:       "1.2.0",
				Platforms: map[string]PlatformAsset{
					"linux-arm64": {Status: "coming_soon"},
				},
			})
		case "/older-missing":
			_ = json.NewEncoder(w).Encode(Manifest{
				SchemaVersion: 1,
				Product:       "velabox",
				Version:       "1.1.9",
				Platforms:     map[string]PlatformAsset{},
			})
		}
	}))
	defer srv.Close()

	for _, path := range []string{"/equal-soon", "/older-missing"} {
		mgr := NewManager("v1.2.0",
			WithPlatform("linux", "arm64"),
			WithEnvLookup(func(string) string { return "" }),
			WithConfigProvider(func() Settings {
				s := DefaultSettings()
				s.FeedURL = srv.URL + path
				return s
			}),
		)
		snap, err := mgr.Check(context.Background())
		if err != nil {
			t.Fatalf("%s unexpected error: %v", path, err)
		}
		if snap.Status != StatusUpToDate || snap.UpdateAvailable {
			t.Fatalf("%s expected StatusUpToDate even when platform is coming_soon/missing, got %+v", path, snap)
		}
	}
}

func TestELFMachineAndHeaderValidation(t *testing.T) {
	amd64Bin := fakeELFPayload("amd64", "1.3.0")
	arm64Bin := fakeELFPayload("arm64", "1.3.0")

	// Valid pairs
	if err := ValidateExecutableHeader(amd64Bin, "linux", "amd64"); err != nil {
		t.Fatalf("valid linux-amd64 ELF rejected: %v", err)
	}
	if err := ValidateExecutableHeader(arm64Bin, "linux", "arm64"); err != nil {
		t.Fatalf("valid linux-arm64 ELF rejected: %v", err)
	}

	// Mismatched e_machine
	if err := ValidateExecutableHeader(arm64Bin, "linux", "amd64"); !errors.Is(err, ErrSecurityViolation) || !strings.Contains(err.Error(), "e_machine") {
		t.Fatalf("expected e_machine violation for arm64 ELF on amd64, got %v", err)
	}
	if err := ValidateExecutableHeader(amd64Bin, "linux", "arm64"); !errors.Is(err, ErrSecurityViolation) || !strings.Contains(err.Error(), "e_machine") {
		t.Fatalf("expected e_machine violation for amd64 ELF on arm64, got %v", err)
	}

	// 32-bit ELF rejected
	elf32 := append([]byte{}, amd64Bin...)
	elf32[4] = 1 // ELFCLASS32
	if err := ValidateExecutableHeader(elf32, "linux", "amd64"); !errors.Is(err, ErrSecurityViolation) || !strings.Contains(err.Error(), "ELF class") {
		t.Fatalf("expected ELF class violation, got %v", err)
	}

	// Big-endian ELF rejected
	elfBE := append([]byte{}, amd64Bin...)
	elfBE[5] = 2 // ELFDATA2MSB
	if err := ValidateExecutableHeader(elfBE, "linux", "amd64"); !errors.Is(err, ErrSecurityViolation) || !strings.Contains(err.Error(), "endianness") {
		t.Fatalf("expected ELF endianness violation, got %v", err)
	}

	// Short ELF header rejected
	if err := ValidateExecutableHeader([]byte{0x7f, 'E', 'L', 'F', 2, 1}, "linux", "amd64"); !errors.Is(err, ErrSecurityViolation) {
		t.Fatalf("expected short ELF header violation, got %v", err)
	}

	// End-to-end ApplyUpdate rejects arm64 ELF when target is linux-amd64
	dir := t.TempDir()
	fakeExe := filepath.Join(dir, "velabox")
	_ = os.WriteFile(fakeExe, amd64Bin, 0o755)

	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/latest.json":
			_ = json.NewEncoder(w).Encode(Manifest{
				SchemaVersion: 1,
				Product:       "velabox",
				Version:       "1.3.0",
				Platforms: map[string]PlatformAsset{
					"linux-amd64": {
						Status: "available",
						URL:    srv.URL + "/wrong-arch",
						SHA256: sha256Hex(arm64Bin),
						Size:   int64(len(arm64Bin)),
					},
				},
			})
		case "/wrong-arch":
			_, _ = w.Write(arm64Bin)
		}
	}))
	defer srv.Close()

	mgr := NewManager("v1.2.0",
		WithPlatform("linux", "amd64"),
		WithDockerDetector(func() bool { return false }),
		WithExecutablePath(func() (string, error) { return fakeExe, nil }),
		WithEnvLookup(func(string) string { return "" }),
		WithConfigProvider(func() Settings {
			s := DefaultSettings()
			s.FeedURL = srv.URL + "/latest.json"
			return s
		}),
	)
	if _, err := mgr.ApplyUpdate(context.Background(), false); !errors.Is(err, ErrSecurityViolation) || !strings.Contains(err.Error(), "e_machine") {
		t.Fatalf("expected ApplyUpdate to reject wrong e_machine ELF, got %v", err)
	}
}

func TestTLSServerHTTPStoHTTPRedirectRejected(t *testing.T) {
	httpSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"schema_version":1,"product":"velabox","version":"1.3.0"}`))
	}))
	defer httpSrv.Close()

	tlsSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, httpSrv.URL+"/latest.json", http.StatusFound)
	}))
	defer tlsSrv.Close()

	mgr := NewManager("v1.2.0",
		WithPlatform("linux", "amd64"),
		WithHTTPClient(tlsSrv.Client()),
		WithEnvLookup(func(string) string { return "" }),
		WithConfigProvider(func() Settings {
			s := DefaultSettings()
			s.FeedURL = tlsSrv.URL + "/latest.json"
			return s
		}),
	)
	_, err := mgr.Check(context.Background())
	if !errors.Is(err, ErrSecurityViolation) || !strings.Contains(err.Error(), "protocol downgrade") {
		t.Fatalf("expected HTTPS->HTTP redirect rejection with protocol downgrade, got %v", err)
	}
}

func TestCheck304WithoutCacheHTTPStatusesAndOversizedManifest(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/304":
			w.WriteHeader(http.StatusNotModified)
		case "/404":
			http.Error(w, "not found", http.StatusNotFound)
		case "/502":
			http.Error(w, "bad gateway", http.StatusBadGateway)
		case "/520":
			w.WriteHeader(520)
			_, _ = w.Write([]byte("cloudflare origin error"))
		case "/oversized":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write(bytes.Repeat([]byte(" "), int(MaxManifestBytes)+64))
		}
	}))
	defer srv.Close()

	for _, tc := range []struct {
		path    string
		want    string
		wantSec bool
	}{
		{"/304", "304 Not Modified without cached manifest", false},
		{"/404", "HTTP 404", false},
		{"/502", "HTTP 502", false},
		{"/520", "HTTP 520", false},
		{"/oversized", "exceeds maximum size", true},
	} {
		t.Run(tc.path, func(t *testing.T) {
			mgr := NewManager("v1.2.0",
				WithPlatform("linux", "amd64"),
				WithEnvLookup(func(string) string { return "" }),
				WithConfigProvider(func() Settings {
					s := DefaultSettings()
					s.FeedURL = srv.URL + tc.path
					return s
				}),
			)
			snap, err := mgr.Check(context.Background())
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("%s expected error containing %q, got %v", tc.path, tc.want, err)
			}
			if tc.wantSec && !errors.Is(err, ErrSecurityViolation) {
				t.Fatalf("%s expected ErrSecurityViolation, got %v", tc.path, err)
			}
			if snap.Status != StatusError {
				t.Fatalf("%s expected StatusError, got %s", tc.path, snap.Status)
			}
		})
	}
}

func TestReplaceBinaryAtomicallyRollbackAndBackupPreservation(t *testing.T) {
	// 1. Hardlink path: if final rename(tmp -> exe) fails, BOTH exe and prior .bak remain untouched!
	t.Run("hardlink rename failure preserves exe and prior bak", func(t *testing.T) {
		dir := t.TempDir()
		exePath := filepath.Join(dir, "velabox")
		bakPath := exePath + ".bak"
		tmpPath := filepath.Join(dir, ".velabox-new.tmp")

		origData := []byte("v1.2.0-orig")
		priorBakData := []byte("v1.1.0-prior-bak")
		newData := []byte("v1.3.0-new")
		_ = os.WriteFile(exePath, origData, 0o755)
		_ = os.WriteFile(bakPath, priorBakData, 0o755)
		_ = os.WriteFile(tmpPath, newData, 0o755)

		boom := errors.New("simulated rename failure")
		err := replaceBinaryAtomicallyWithOps(exePath, tmpPath, os.Link, func(oldpath, newpath string) error {
			if oldpath == tmpPath && newpath == exePath {
				return boom
			}
			return os.Rename(oldpath, newpath)
		})
		if !errors.Is(err, boom) {
			t.Fatalf("expected simulated rename failure, got %v", err)
		}
		if got, _ := os.ReadFile(exePath); !bytes.Equal(got, origData) {
			t.Fatalf("original executable modified on failure: %q", got)
		}
		if got, _ := os.ReadFile(bakPath); !bytes.Equal(got, priorBakData) {
			t.Fatalf("prior .bak destroyed on failure: %q", got)
		}
		entries, _ := os.ReadDir(dir)
		for _, e := range entries {
			if strings.Contains(e.Name(), ".bak.tmp.") {
				t.Fatalf("leftover staged backup file found: %s", e.Name())
			}
		}
	})

	// 2. Fallback path (hardlink unsupported): if rename(tmp -> exe) fails, exe is rolled back AND prior .bak preserved!
	t.Run("fallback rename failure rolls back exe and preserves prior bak", func(t *testing.T) {
		dir := t.TempDir()
		exePath := filepath.Join(dir, "velabox")
		bakPath := exePath + ".bak"
		tmpPath := filepath.Join(dir, ".velabox-new.tmp")

		origData := []byte("v1.2.0-orig")
		priorBakData := []byte("v1.1.0-prior-bak")
		newData := []byte("v1.3.0-new")
		_ = os.WriteFile(exePath, origData, 0o755)
		_ = os.WriteFile(bakPath, priorBakData, 0o755)
		_ = os.WriteFile(tmpPath, newData, 0o755)

		noLink := func(string, string) error { return errors.New("hardlinks unsupported") }
		boom := errors.New("simulated fallback swap failure")
		err := replaceBinaryAtomicallyWithOps(exePath, tmpPath, noLink, func(oldpath, newpath string) error {
			if oldpath == tmpPath && newpath == exePath {
				return boom
			}
			return os.Rename(oldpath, newpath)
		})
		if !errors.Is(err, boom) {
			t.Fatalf("expected fallback swap error, got %v", err)
		}
		if got, _ := os.ReadFile(exePath); !bytes.Equal(got, origData) {
			t.Fatalf("expected rollback to restore original executable, got %q", got)
		}
		if got, _ := os.ReadFile(bakPath); !bytes.Equal(got, priorBakData) {
			t.Fatalf("expected prior .bak untouched after fallback rollback, got %q", got)
		}
	})

	// 3. Fallback path success replaces exe and updates .bak cleanly.
	t.Run("fallback path success updates exe and bak", func(t *testing.T) {
		dir := t.TempDir()
		exePath := filepath.Join(dir, "velabox")
		bakPath := exePath + ".bak"
		tmpPath := filepath.Join(dir, ".velabox-new.tmp")

		_ = os.WriteFile(exePath, []byte("v1.2.0"), 0o755)
		_ = os.WriteFile(bakPath, []byte("v1.1.0"), 0o755)
		_ = os.WriteFile(tmpPath, []byte("v1.3.0"), 0o755)

		noLink := func(string, string) error { return errors.New("hardlinks unsupported") }
		if err := replaceBinaryAtomicallyWithOps(exePath, tmpPath, noLink, os.Rename); err != nil {
			t.Fatalf("fallback replace failed: %v", err)
		}
		if got, _ := os.ReadFile(exePath); string(got) != "v1.3.0" {
			t.Fatalf("expected new binary v1.3.0, got %q", got)
		}
		if got, _ := os.ReadFile(bakPath); string(got) != "v1.2.0" {
			t.Fatalf("expected updated backup v1.2.0, got %q", got)
		}
	})
}

func TestDeletedExecutablePathRejected(t *testing.T) {
	mgr := NewManager("v1.2.0",
		WithPlatform("linux", "amd64"),
		WithDockerDetector(func() bool { return false }),
		WithExecutablePath(func() (string, error) { return "/usr/local/bin/velabox (deleted)", nil }),
		WithEnvLookup(func(string) string { return "" }),
	)

	st := mgr.Status()
	if st.CanSelfUpdate {
		t.Fatalf("expected CanSelfUpdate=false when /proc/self/exe ends with (deleted)")
	}
	if _, err := mgr.ApplyUpdate(context.Background(), false); !errors.Is(err, ErrBinaryDeleted) {
		t.Fatalf("expected ErrBinaryDeleted on ApplyUpdate, got %v", err)
	}
	if _, err := mgr.StartApplyAsync(false); !errors.Is(err, ErrBinaryDeleted) {
		t.Fatalf("expected ErrBinaryDeleted on StartApplyAsync, got %v", err)
	}
}

func TestPreSwapSmokeTestPassFailAndTimeout(t *testing.T) {
	if runtime.GOOS != "windows" {
		dir := t.TempDir()
		okScript := filepath.Join(dir, "ok.sh")
		_ = os.WriteFile(okScript, []byte("#!/bin/sh\necho v1.3.0\n"), 0o755)
		if err := DefaultSmokeTest(context.Background(), okScript); err != nil {
			t.Fatalf("DefaultSmokeTest expected pass, got %v", err)
		}

		failScript := filepath.Join(dir, "fail.sh")
		_ = os.WriteFile(failScript, []byte("#!/bin/sh\necho broken >&2\nexit 2\n"), 0o755)
		if err := DefaultSmokeTest(context.Background(), failScript); !errors.Is(err, ErrSecurityViolation) {
			t.Fatalf("DefaultSmokeTest expected ErrSecurityViolation on exit 2, got %v", err)
		}

		emptyScript := filepath.Join(dir, "empty.sh")
		_ = os.WriteFile(emptyScript, []byte("#!/bin/sh\nexit 0\n"), 0o755)
		if err := DefaultSmokeTest(context.Background(), emptyScript); !errors.Is(err, ErrSecurityViolation) {
			t.Fatalf("DefaultSmokeTest expected ErrSecurityViolation on empty output, got %v", err)
		}

		hangScript := filepath.Join(dir, "hang.sh")
		_ = os.WriteFile(hangScript, []byte("#!/bin/sh\nsleep 5\n"), 0o755)
		ctx, cancel := context.WithTimeout(context.Background(), 120*time.Millisecond)
		defer cancel()
		if err := DefaultSmokeTest(ctx, hangScript); !errors.Is(err, ErrSecurityViolation) {
			t.Fatalf("DefaultSmokeTest expected ErrSecurityViolation on timeout, got %v", err)
		}
	}

	// End-to-end ApplyUpdate with failing injected smoke test leaves original binary untouched.
	dir := t.TempDir()
	fakeExe := filepath.Join(dir, "velabox")
	oldBin := fakeExecutablePayload(runtime.GOOS, "1.2.0")
	newBin := fakeExecutablePayload(runtime.GOOS, "1.3.0")
	_ = os.WriteFile(fakeExe, oldBin, 0o755)

	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/latest.json":
			_ = json.NewEncoder(w).Encode(Manifest{
				SchemaVersion: 1,
				Product:       "velabox",
				Version:       "1.3.0",
				Platforms: map[string]PlatformAsset{
					CurrentPlatform(): {
						Status: "available",
						URL:    srv.URL + "/bin",
						SHA256: sha256Hex(newBin),
						Size:   int64(len(newBin)),
					},
				},
			})
		case "/bin":
			_, _ = w.Write(newBin)
		}
	}))
	defer srv.Close()

	smokeCalled := false
	mgr := NewManager("v1.2.0",
		WithDockerDetector(func() bool { return false }),
		WithExecutablePath(func() (string, error) { return fakeExe, nil }),
		WithSmokeTest(func(ctx context.Context, path string) error {
			smokeCalled = true
			return fmt.Errorf("%w: pre-swap -version smoke test failed: simulated crash", ErrSecurityViolation)
		}),
		WithEnvLookup(func(string) string { return "" }),
		WithConfigProvider(func() Settings {
			s := DefaultSettings()
			s.FeedURL = srv.URL + "/latest.json"
			return s
		}),
	)
	if _, err := mgr.ApplyUpdate(context.Background(), false); !errors.Is(err, ErrSecurityViolation) || !smokeCalled {
		t.Fatalf("expected smoke test ErrSecurityViolation (called=%v), got %v", smokeCalled, err)
	}
	if got, _ := os.ReadFile(fakeExe); !bytes.Equal(got, oldBin) {
		t.Fatalf("original executable altered after failed smoke test")
	}
}

func TestCancelApplyAndShutdownDuringDownload(t *testing.T) {
	dir := t.TempDir()
	fakeExe := filepath.Join(dir, "velabox")
	oldBin := fakeExecutablePayload(runtime.GOOS, "1.2.0")
	newBin := fakeExecutablePayload(runtime.GOOS, "1.3.0")
	_ = os.WriteFile(fakeExe, oldBin, 0o755)

	dlStarted := make(chan struct{})
	var dlStartOnce sync.Once
	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/latest.json":
			_ = json.NewEncoder(w).Encode(Manifest{
				SchemaVersion: 1,
				Product:       "velabox",
				Version:       "1.3.0",
				Platforms: map[string]PlatformAsset{
					CurrentPlatform(): {
						Status: "available",
						URL:    srv.URL + "/slow-bin",
						SHA256: sha256Hex(newBin),
						Size:   int64(len(newBin)),
					},
				},
			})
		case "/slow-bin":
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(newBin)))
			_, _ = w.Write(newBin[:64])
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
			dlStartOnce.Do(func() { close(dlStarted) })
			<-r.Context().Done()
		}
	}))
	defer srv.Close()

	mgr := NewManager("v1.2.0",
		WithDockerDetector(func() bool { return false }),
		WithExecutablePath(func() (string, error) { return fakeExe, nil }),
		WithEnvLookup(func(string) string { return "" }),
		WithConfigProvider(func() Settings {
			s := DefaultSettings()
			s.FeedURL = srv.URL + "/latest.json"
			return s
		}),
	)
	defer mgr.Shutdown()

	if _, err := mgr.Check(context.Background()); err != nil {
		t.Fatalf("Check failed: %v", err)
	}
	if mgr.Status().ApplyRunning {
		t.Fatalf("expected ApplyRunning=false before StartApplyAsync")
	}
	snapStart, err := mgr.StartApplyAsync(false)
	if err != nil || snapStart.Status != StatusDownloading {
		t.Fatalf("StartApplyAsync failed: snap=%+v err=%v", snapStart, err)
	}
	if !snapStart.ApplyRunning {
		t.Fatalf("expected snapStart.ApplyRunning=true during async apply, got false")
	}

	select {
	case <-dlStarted:
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for download start")
	}
	if liveSnap := mgr.Status(); !liveSnap.ApplyRunning {
		t.Fatalf("expected Status().ApplyRunning=true while download is in progress, got %+v", liveSnap)
	}

	// CancelApply stops in-flight download, cleans temp file, and restores StatusAvailable.
	snapCanceled, canceled := mgr.CancelApply()
	if !canceled {
		t.Fatalf("expected CancelApply to return canceled=true")
	}
	if snapCanceled.Status != StatusAvailable || snapCanceled.Error != "" || snapCanceled.ApplyRunning {
		t.Fatalf("expected StatusAvailable with empty error and ApplyRunning=false after cancel, got %+v", snapCanceled)
	}

	// Idle cancel returns false.
	if _, ok := mgr.CancelApply(); ok {
		t.Fatalf("expected second CancelApply to return false")
	}

	// Shutdown cleanly cancels and waits for async goroutine.
	mgr.Shutdown()
	if _, err := mgr.StartApplyAsync(false); !errors.Is(err, ErrShutdown) {
		t.Fatalf("expected ErrShutdown after Shutdown(), got %v", err)
	}
}

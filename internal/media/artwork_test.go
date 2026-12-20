package media

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"image"
	"image/color"
	"image/jpeg"
	"image/png"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"velabox/internal/config"
	"velabox/internal/transcode"
)

func TestFindLocalArtwork(t *testing.T) {
	// Movie folder with stem poster, fanart, clearlogo.
	movieDir := t.TempDir()
	movieVideo := filepath.Join(movieDir, "Blade.Runner.2049.mkv")
	for _, name := range []string{
		"Blade.Runner.2049.mkv",
		"Blade.Runner.2049-poster.webp",
		"poster.jpg",
		"fanart.jpg",
		"clearlogo.png",
		"Blade.Runner.2049-thumb.jpg",
	} {
		if err := os.WriteFile(filepath.Join(movieDir, name), []byte("img"), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	poster, backdrop, logo, still := FindLocalArtwork(movieDir, movieVideo, "movie")
	if filepath.Base(poster) != "Blade.Runner.2049-poster.webp" {
		t.Errorf("movie poster = %q, want stem poster", poster)
	}
	if filepath.Base(backdrop) != "fanart.jpg" {
		t.Errorf("movie backdrop = %q, want fanart.jpg", backdrop)
	}
	if filepath.Base(logo) != "clearlogo.png" {
		t.Errorf("movie logo = %q, want clearlogo.png", logo)
	}
	if filepath.Base(still) != "Blade.Runner.2049-thumb.jpg" {
		t.Errorf("movie still = %q, want Blade.Runner.2049-thumb.jpg", still)
	}

	// Season folder inheriting season02-poster.jpg from parent series dir.
	seriesDir := t.TempDir()
	seasonDir := filepath.Join(seriesDir, "Season 02")
	if err := os.MkdirAll(seasonDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(seriesDir, "season02-poster.jpg"), []byte("s2"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(seriesDir, "folder.jpg"), []byte("series"), 0o644); err != nil {
		t.Fatal(err)
	}

	sPoster, _, _, _ := FindLocalArtwork(seasonDir, "", "season")
	if filepath.Base(sPoster) != "season02-poster.jpg" {
		t.Errorf("season poster = %q, want season02-poster.jpg", sPoster)
	}
	seriesPoster, _, _, _ := FindLocalArtwork(seriesDir, "", "series")
	if filepath.Base(seriesPoster) != "folder.jpg" {
		t.Errorf("series poster = %q, want folder.jpg", seriesPoster)
	}
}

func TestArtworkManager_LocalPriorityTMDBCacheSingleflightAndLRUPrune(t *testing.T) {
	var hits atomic.Int32
	fakeJPEG := append([]byte{0xFF, 0xD8, 0xFF, 0xE0}, bytes.Repeat([]byte("A"), 2048)...)
	fakePNG := append([]byte{0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A}, bytes.Repeat([]byte("B"), 2048)...)

	var gateEnabled atomic.Bool
	gateEnabled.Store(true)
	gateEntered := make(chan struct{})
	releaseGate := make(chan struct{})
	var gateOnce sync.Once

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		if r.URL.Path == "/w500/poster1.jpg" && gateEnabled.Load() {
			gateOnce.Do(func() { close(gateEntered) })
			<-releaseGate
		}
		switch r.URL.Path {
		case "/w500/poster1.jpg":
			w.Header().Set("Content-Type", "image/jpeg")
			_, _ = w.Write(fakeJPEG)
		case "/w780/backdrop2.png":
			w.Header().Set("Content-Type", "image/png")
			_, _ = w.Write(fakePNG)
		case "/w342/poster3.jpg":
			w.Header().Set("Content-Type", "image/jpeg")
			_, _ = w.Write(fakeJPEG)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	cacheDir := filepath.Join(t.TempDir(), "artwork")
	mgr := NewArtworkManager(nil, srv.Client())
	defer mgr.Close()
	mgr.SetCacheDir(cacheDir)
	mgr.SetImageBaseURL(srv.URL)
	mgr.SetMaxCacheBytes(10 * 1024 * 1024)

	// 1. Local artwork takes priority over TMDB without touching network.
	localFile := filepath.Join(t.TempDir(), "poster.jpg")
	if err := os.WriteFile(localFile, []byte{0xFF, 0xD8, 0xFF, 0xD9}, 0o644); err != nil {
		t.Fatal(err)
	}
	data, ct, etag, err := mgr.Resolve(context.Background(), localFile, "/poster1.jpg", "w500")
	if err != nil {
		t.Fatalf("Resolve local failed: %v", err)
	}
	if len(data) != 4 || ct != "image/jpeg" || etag == "" || hits.Load() != 0 {
		t.Fatalf("Expected local hit without network: len=%d ct=%q etag=%q hits=%d", len(data), ct, etag, hits.Load())
	}

	// Verify metadata-only 304 short-circuit on local file.
	d304, _, tag304, nm, err := mgr.ResolveWithETag(context.Background(), localFile, "/poster1.jpg", "w500", etag)
	if err != nil || !nm || len(d304) != 0 || tag304 != etag {
		t.Fatalf("ResolveWithETag local 304 failed: len=%d nm=%v tag=%q err=%v", len(d304), nm, tag304, err)
	}

	// 2. Concurrent fetches for same TMDB image coalesce deterministically via singleflight -> 1 upstream call.
	const concurrency = 8
	var wg sync.WaitGroup
	errs := make(chan error, concurrency)
	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			d, contentType, tag, fErr := mgr.Resolve(context.Background(), "", "/poster1.jpg", "w500")
			if fErr != nil {
				errs <- fErr
				return
			}
			if !bytes.Equal(d, fakeJPEG) || contentType != "image/jpeg" || tag == "" {
				errs <- os.ErrInvalid
			}
		}()
	}

	// Wait until the single upstream request is in flight and all 8 callers have attached as waiters.
	<-gateEntered
	waitDeadline := time.Now().Add(5 * time.Second)
	for mgr.sf.waiterCount("w500:/poster1.jpg") < concurrency && time.Now().Before(waitDeadline) {
		time.Sleep(1 * time.Millisecond)
	}
	gateEnabled.Store(false)
	close(releaseGate)

	wg.Wait()
	close(errs)
	for e := range errs {
		t.Fatalf("Concurrent FetchTMDB error: %v", e)
	}
	if got := hits.Load(); got != 1 {
		t.Fatalf("Singleflight upstream hits = %d, want 1", got)
	}

	// 3. Subsequent fetch hits disk cache (upstream hits stay 1), skips redundant Chtimes (<1h), and supports fast 304.
	p1, _ := mgr.cachePathFor("w500", "/poster1.jpg")
	fiBefore, err := os.Stat(p1)
	if err != nil {
		t.Fatalf("stat cached p1: %v", err)
	}
	data, ct, etag2, err := mgr.FetchTMDB(context.Background(), "/poster1.jpg", "w500")
	if err != nil || !bytes.Equal(data, fakeJPEG) || ct != "image/jpeg" || etag2 == "" {
		t.Fatalf("Disk cache hit failed: err=%v ct=%q", err, ct)
	}
	if hits.Load() != 1 {
		t.Fatalf("Expected disk cache hit, got %d upstream hits", hits.Load())
	}
	fiAfter, _ := os.Stat(p1)
	if !fiAfter.ModTime().Equal(fiBefore.ModTime()) {
		t.Fatalf("Expected recent cache hit (<1h) to skip redundant Chtimes: before=%v after=%v", fiBefore.ModTime(), fiAfter.ModTime())
	}
	dTMDB304, _, tagTMDB304, nmTMDB, err := mgr.ResolveWithETag(context.Background(), "", "/poster1.jpg", "w500", etag2)
	if err != nil || !nmTMDB || len(dTMDB304) != 0 || tagTMDB304 != etag2 {
		t.Fatalf("ResolveWithETag TMDB 304 failed: len=%d nm=%v tag=%q err=%v", len(dTMDB304), nmTMDB, tagTMDB304, err)
	}

	// 4. Fetch two more images and set distinct mtimes to test LRU pruning.
	if _, _, _, err := mgr.FetchTMDB(context.Background(), "/backdrop2.png", "w780"); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := mgr.FetchTMDB(context.Background(), "/poster3.jpg", "w342"); err != nil {
		t.Fatal(err)
	}
	mgr.Close() // ensure any async auto-prune completes before setting synthetic mtimes

	p2, _ := mgr.cachePathFor("w780", "/backdrop2.png")
	p3, _ := mgr.cachePathFor("w342", "/poster3.jpg")

	now := time.Now()
	_ = os.Chtimes(p1, now.Add(-3*time.Hour), now.Add(-3*time.Hour)) // oldest -> evicted first
	_ = os.Chtimes(p2, now.Add(-2*time.Hour), now.Add(-2*time.Hour)) // second oldest
	_ = os.Chtimes(p3, now.Add(-1*time.Minute), now.Add(-1*time.Minute))

	// Dry-run prune to ~2500 bytes (fits only 1 file -> should mark p1 and p2).
	dryFreed, dryPaths := mgr.PruneCache(2500, true)
	if len(dryPaths) != 2 || dryFreed < 4000 {
		t.Fatalf("DryRun PruneCache = freed=%d paths=%v, want 2 oldest files", dryFreed, dryPaths)
	}
	if _, err := os.Stat(p1); err != nil {
		t.Fatalf("DryRun deleted file %s!", p1)
	}

	// Real prune: p1 and p2 deleted, p3 survives.
	freed, deleted := mgr.PruneCache(2500, false)
	if len(deleted) != 2 || freed != dryFreed {
		t.Fatalf("Real PruneCache = freed=%d deleted=%v", freed, deleted)
	}
	if _, err := os.Stat(p1); !os.IsNotExist(err) {
		t.Errorf("Expected oldest %s to be evicted", p1)
	}
	if _, err := os.Stat(p2); !os.IsNotExist(err) {
		t.Errorf("Expected second oldest %s to be evicted", p2)
	}
	if _, err := os.Stat(p3); err != nil {
		t.Errorf("Expected newest %s to remain cached: %v", p3, err)
	}
}

func TestArtworkManager_PathAndSizeValidation(t *testing.T) {
	mgr := NewArtworkManager(nil, nil)
	mgr.SetCacheDir(t.TempDir())

	badSizes := []string{"w999", "../etc", "w500/../../x", "original;rm"}
	for _, sz := range badSizes {
		if _, _, _, err := mgr.FetchTMDB(context.Background(), "/abc.jpg", sz); err == nil {
			t.Errorf("Expected error for invalid size %q", sz)
		}
	}

	badPaths := []string{
		"",
		"no-leading-slash.jpg",
		"/../etc/passwd.jpg",
		"/sub/dir/abc.jpg",
		"/abc.jpg?api_key=1",
		"/abc.exe",
		"/..\\evil.jpg",
	}
	for _, p := range badPaths {
		if _, _, _, err := mgr.FetchTMDB(context.Background(), p, "w500"); err == nil {
			t.Errorf("Expected error for unsafe TMDB path %q", p)
		}
	}

	if _, _, _, err := mgr.ReadLocal("/media/../etc/passwd.jpg"); err == nil {
		t.Error("Expected error for local path traversal")
	}
	if _, _, _, err := mgr.ReadLocal("/etc/passwd"); err == nil {
		t.Error("Expected error for non-image local extension")
	}
}

func TestArtworkManager_VideoThumbnailCacheSingleflightETagAndNegativeCache(t *testing.T) {
	fakeJPEG := append([]byte{0xFF, 0xD8, 0xFF, 0xE0}, bytes.Repeat([]byte("V"), 2048)...)
	videoDir := t.TempDir()
	videoPath := filepath.Join(videoDir, "ep01.mp4")
	if err := os.WriteFile(videoPath, bytes.Repeat([]byte("M"), 512), 0o644); err != nil {
		t.Fatal(err)
	}
	fi, err := os.Stat(videoPath)
	if err != nil {
		t.Fatal(err)
	}

	mgr := NewArtworkManager(nil, nil)
	defer mgr.Close()
	mgr.SetCacheDir(filepath.Join(t.TempDir(), "artwork"))
	mgr.SetMaxCacheBytes(10 * 1024 * 1024)

	// 1. Concurrent extractions coalesce via singleflight -> extractor runs once.
	var calls atomic.Int32
	gateEntered := make(chan struct{})
	releaseGate := make(chan struct{})
	var gateOnce sync.Once

	extractor := func(ctx context.Context, cleanPath string, seekSec float64, maxDim int) ([]byte, error) {
		calls.Add(1)
		if seekSec < 10 || seekSec > 15 {
			return nil, errors.New("unexpected seekSec for 120s video")
		}
		gateOnce.Do(func() { close(gateEntered) })
		<-releaseGate
		return fakeJPEG, nil
	}

	const concurrency = 6
	var wg sync.WaitGroup
	errs := make(chan error, concurrency)
	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			d, ct, tag, nm, rErr := mgr.ResolveVideoThumbnailWithETag(
				context.Background(), videoPath, fi.Size(), fi.ModTime().Unix(), 120_000, "", extractor,
			)
			if rErr != nil {
				errs <- rErr
				return
			}
			if nm || !bytes.Equal(d, fakeJPEG) || ct != "image/jpeg" || tag == "" {
				errs <- errors.New("unexpected video thumbnail response")
			}
		}()
	}

	<-gateEntered
	close(releaseGate)
	wg.Wait()
	close(errs)
	for e := range errs {
		t.Fatalf("concurrent video thumbnail error: %v", e)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("expected singleflight to invoke extractor once, got %d", got)
	}

	// 2. Subsequent hit reads from disk cache (extractor untouched) and supports 304 ETag short-circuit.
	d2, ct2, tag2, nm2, err := mgr.ResolveVideoThumbnailWithETag(
		context.Background(), videoPath, fi.Size(), fi.ModTime().Unix(), 120_000, "", nil,
	)
	if err != nil || nm2 || !bytes.Equal(d2, fakeJPEG) || ct2 != "image/jpeg" || tag2 == "" {
		t.Fatalf("disk cache hit failed: err=%v nm=%v ct=%q tag=%q", err, nm2, ct2, tag2)
	}
	d304, _, tag304, nm304, err := mgr.ResolveVideoThumbnailWithETag(
		context.Background(), videoPath, fi.Size(), fi.ModTime().Unix(), 120_000, tag2, nil,
	)
	if err != nil || !nm304 || len(d304) != 0 || tag304 != tag2 {
		t.Fatalf("expected 304 short-circuit, got len=%d nm=%v tag=%q err=%v", len(d304), nm304, tag304, err)
	}

	// 3. Disk cache is accounted for by CacheStats & PruneCache.
	count, totalBytes := mgr.CacheStats()
	if count != 1 || totalBytes != int64(len(fakeJPEG)) {
		t.Fatalf("unexpected CacheStats: count=%d bytes=%d", count, totalBytes)
	}

	// 4. Negative caching avoids repeatedly extracting a corrupt video, while ErrTranscodeUnavailable is not negatively cached.
	badVideo := filepath.Join(videoDir, "corrupt.mp4")
	if err := os.WriteFile(badVideo, []byte("corrupt"), 0o644); err != nil {
		t.Fatal(err)
	}
	var unavailCalls atomic.Int32
	for i := 0; i < 2; i++ {
		_, _, _, _, err = mgr.ResolveVideoThumbnailWithETag(context.Background(), badVideo, 7, 100, 30_000, "",
			func(ctx context.Context, cleanPath string, seekSec float64, maxDim int) ([]byte, error) {
				unavailCalls.Add(1)
				return nil, transcode.ErrTranscodeUnavailable
			})
		if !errors.Is(err, transcode.ErrTranscodeUnavailable) {
			t.Fatalf("expected ErrTranscodeUnavailable, got %v", err)
		}
	}
	if unavailCalls.Load() != 2 {
		t.Fatalf("ErrTranscodeUnavailable must not be negatively cached, calls=%d", unavailCalls.Load())
	}

	var failCalls atomic.Int32
	for i := 0; i < 3; i++ {
		_, _, _, _, _ = mgr.ResolveVideoThumbnailWithETag(context.Background(), badVideo, 7, 100, 30_000, "",
			func(ctx context.Context, cleanPath string, seekSec float64, maxDim int) ([]byte, error) {
				failCalls.Add(1)
				return nil, errors.New("decode error")
			})
	}
	if failCalls.Load() != 1 {
		t.Fatalf("expected decode failure to be negatively cached (1 call), got %d", failCalls.Load())
	}

	// 5. Path traversal is rejected.
	if _, _, _, _, err := mgr.ResolveVideoThumbnailWithETag(context.Background(), "/media/../etc/passwd", 10, 1, 1000, "", extractor); err == nil {
		t.Fatalf("expected path traversal to be rejected")
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func newTestConfigManager(t *testing.T) *config.Manager {
	t.Helper()
	cfgPath := filepath.Join(t.TempDir(), "velabox.yaml")
	cfgMgr, err := config.NewManager(cfgPath)
	if err != nil {
		t.Fatalf("config.NewManager: %v", err)
	}
	return cfgMgr
}

func makeSyntheticLargeJPEG(t *testing.T, w, h int) []byte {
	t.Helper()
	img := image.NewNRGBA(image.Rect(0, 0, w, h))
	var rng uint32 = 0x12345678
	for y := 0; y < h; y++ {
		row := img.Pix[y*img.Stride:]
		for x := 0; x < w; x++ {
			rng = rng*1664525 + 1013904223
			off := x * 4
			row[off] = uint8((rng >> 24) ^ uint32(x&0xFF))
			row[off+1] = uint8((rng >> 16) ^ uint32(y&0xFF))
			row[off+2] = uint8((rng >> 8) ^ uint32((x+y)&0xFF))
			row[off+3] = 255
		}
	}
	var buf bytes.Buffer
	if err := jpeg.Encode(&buf, img, &jpeg.Options{Quality: 90}); err != nil {
		t.Fatalf("jpeg.Encode: %v", err)
	}
	return buf.Bytes()
}

func makeSyntheticLargeTransparentPNG(t *testing.T, w, h int) []byte {
	t.Helper()
	img := image.NewNRGBA(image.Rect(0, 0, w, h))
	band1 := h / 4
	band2 := h / 2
	var rng uint32 = 0x87654321
	for y := 0; y < h; y++ {
		row := img.Pix[y*img.Stride:]
		switch {
		case y < band1:
			// Fully transparent top band (0, 0, 0, 0)
			continue
		case y < band2:
			// Semi-transparent middle band (200, 80, 40, 128)
			for x := 0; x < w; x++ {
				off := x * 4
				row[off] = 200
				row[off+1] = 80
				row[off+2] = 40
				row[off+3] = 128
			}
		default:
			// High-entropy opaque bottom half to keep encoded PNG > 200 KiB
			for x := 0; x < w; x++ {
				rng = rng*1664525 + 1013904223
				off := x * 4
				row[off] = uint8(rng >> 24)
				row[off+1] = uint8(rng >> 16)
				row[off+2] = uint8(rng >> 8)
				row[off+3] = 255
			}
		}
	}
	var buf bytes.Buffer
	enc := png.Encoder{CompressionLevel: png.BestSpeed}
	if err := enc.Encode(&buf, img); err != nil {
		t.Fatalf("png.Encode: %v", err)
	}
	return buf.Bytes()
}

func TestArtworkManager_DynamicTMDBImageDomain(t *testing.T) {
	imgA := append([]byte{0xFF, 0xD8, 0xFF, 0xE0}, bytes.Repeat([]byte("A"), 512)...)
	imgB := append([]byte{0xFF, 0xD8, 0xFF, 0xE0}, bytes.Repeat([]byte("B"), 512)...)

	var hitsA, hitsB atomic.Int32
	mirrorA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hitsA.Add(1)
		if r.URL.Path == "/t/p/w500/posterA.jpg" {
			w.Header().Set("Content-Type", "image/jpeg")
			_, _ = w.Write(imgA)
			return
		}
		http.NotFound(w, r)
	}))
	defer mirrorA.Close()

	mirrorB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hitsB.Add(1)
		if r.URL.Path == "/t/p/w500/posterB.jpg" {
			w.Header().Set("Content-Type", "image/jpeg")
			_, _ = w.Write(imgB)
			return
		}
		http.NotFound(w, r)
	}))
	defer mirrorB.Close()

	cfgMgr := newTestConfigManager(t)
	mgr := NewArtworkManager(cfgMgr, nil)
	defer mgr.Close()
	mgr.SetCacheDir(filepath.Join(t.TempDir(), "artwork"))

	// Default config points to https://image.tmdb.org/t/p.
	if got := mgr.getImageBaseURL(); got != "https://image.tmdb.org/t/p" {
		t.Fatalf("default getImageBaseURL() = %q, want https://image.tmdb.org/t/p", got)
	}

	// 1. Mirror WITHOUT /t/p suffix: normalized automatically to <mirrorA>/t/p.
	if _, err := cfgMgr.Modify(func(c *config.Config) error {
		c.TMDB.ImageDomain = mirrorA.URL
		return nil
	}); err != nil {
		t.Fatalf("Modify mirrorA: %v", err)
	}
	if got := mgr.getImageBaseURL(); got != mirrorA.URL+"/t/p" {
		t.Fatalf("mirrorA getImageBaseURL() = %q, want %q", got, mirrorA.URL+"/t/p")
	}
	dataA, ctA, tagA, nmA, err := mgr.ResolveRefWithETag(context.Background(), "tmdb:/posterA.jpg", "w500", "")
	if err != nil || nmA || ctA != "image/jpeg" || tagA == "" || !bytes.Equal(dataA, imgA) {
		t.Fatalf("mirrorA fetch failed: err=%v nm=%v ct=%q tag=%q len=%d", err, nmA, ctA, tagA, len(dataA))
	}
	if hitsA.Load() != 1 {
		t.Fatalf("mirrorA hits = %d, want 1", hitsA.Load())
	}

	// 2. Mirror WITH /t/p suffix: must not double-append /t/p.
	if _, err := cfgMgr.Modify(func(c *config.Config) error {
		c.TMDB.ImageDomain = mirrorB.URL + "/t/p"
		return nil
	}); err != nil {
		t.Fatalf("Modify mirrorB: %v", err)
	}
	if got := mgr.getImageBaseURL(); got != mirrorB.URL+"/t/p" {
		t.Fatalf("mirrorB getImageBaseURL() = %q, want %q", got, mirrorB.URL+"/t/p")
	}
	// Bare TMDB path (not existing on disk) resolves via ResolveRefWithETag against mirrorB.
	dataB, ctB, _, nmB, err := mgr.ResolveRefWithETag(context.Background(), "/posterB.jpg", "w500", "")
	if err != nil || nmB || ctB != "image/jpeg" || !bytes.Equal(dataB, imgB) {
		t.Fatalf("mirrorB fetch failed: err=%v nm=%v ct=%q len=%d", err, nmB, ctB, len(dataB))
	}
	if hitsB.Load() != 1 {
		t.Fatalf("mirrorB hits = %d, want 1", hitsB.Load())
	}

	// 3. Explicit SetImageBaseURL override takes precedence, and empty string clears override.
	mgr.SetImageBaseURL("http://override.local:8080")
	if got := mgr.getImageBaseURL(); got != "http://override.local:8080" {
		t.Fatalf("override getImageBaseURL() = %q", got)
	}
	mgr.SetImageBaseURL("")
	if got := mgr.getImageBaseURL(); got != mirrorB.URL+"/t/p" {
		t.Fatalf("cleared override getImageBaseURL() = %q, want %q", got, mirrorB.URL+"/t/p")
	}
}

func TestArtworkManager_RemoteURLSSRFHeadersAndLRUCache(t *testing.T) {
	cfgMgr := newTestConfigManager(t)
	if _, err := cfgMgr.Modify(func(c *config.Config) error {
		c.TMDB.ImageDomain = "https://tmdb-mirror.example.org"
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	// 1. SSRF allowlist validation.
	guardMgr := NewArtworkManager(cfgMgr, nil)
	allowed := []string{
		"https://image.tmdb.org/t/p/w500/abc.jpg",
		"https://tmdb-mirror.example.org/t/p/w780/xyz.jpg",
		"https://img9.doubanio.com/view/photo/s_ratio_poster/public/p12345.jpg",
		"url:https://img1.doubanio.com/view/photo/l/public/p999.webp",
		"https://lain.bgm.tv/pic/cover/l/ab/cd/12345.jpg",
		"https://cdn.bgm.tv/pic/cover/m/1.png",
		"https://assets.fanart.tv/fanart/movies/27205/hdmovielogo/inception.png",
	}
	for _, u := range allowed {
		if !guardMgr.IsAllowedRemoteArtworkURL(u) {
			t.Errorf("expected allowed remote URL: %q", u)
		}
	}
	blocked := []string{
		"",
		"http://127.0.0.1:3000/api/v1/config",
		"http://localhost:8080/secret.jpg",
		"http://169.254.169.254/latest/meta-data",
		"https://evil.example.com/poster.jpg",
		"https://evil-doubanio.com/poster.jpg",
		"https://doubanio.com.evil.com/poster.jpg",
		"https://notbgm.tv/a.jpg",
		"file:///etc/passwd",
		"ftp://image.tmdb.org/a.jpg",
		"https://user:pass@image.tmdb.org/t/p/w500/a.jpg",
	}
	for _, u := range blocked {
		if guardMgr.IsAllowedRemoteArtworkURL(u) {
			t.Errorf("expected blocked remote URL: %q", u)
		}
		if _, _, _, _, err := guardMgr.FetchRemoteURLConditional(context.Background(), u, "", ""); err == nil {
			t.Errorf("expected FetchRemoteURLConditional error for blocked URL %q", u)
		}
	}

	// 2. Douban Referer + User-Agent and Bangumi User-Agent verification + disk cache hit + 304.
	fakeJPEG := append([]byte{0xFF, 0xD8, 0xFF, 0xE0}, bytes.Repeat([]byte("D"), 2048)...)
	fakePNG := append([]byte{0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A}, bytes.Repeat([]byte("B"), 2048)...)

	var doubanHits, bgmHits atomic.Int32
	var gotDoubanReferer, gotDoubanUA, gotBgmUA, gotBgmReferer string
	var hdrMu sync.Mutex

	mockClient := &http.Client{
		Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			hdrMu.Lock()
			defer hdrMu.Unlock()
			switch req.URL.Hostname() {
			case "img9.doubanio.com":
				doubanHits.Add(1)
				gotDoubanReferer = req.Header.Get("Referer")
				gotDoubanUA = req.Header.Get("User-Agent")
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": []string{"image/jpeg"}},
					Body:       io.NopCloser(bytes.NewReader(fakeJPEG)),
				}, nil
			case "lain.bgm.tv":
				bgmHits.Add(1)
				gotBgmUA = req.Header.Get("User-Agent")
				gotBgmReferer = req.Header.Get("Referer")
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": []string{"image/png"}},
					Body:       io.NopCloser(bytes.NewReader(fakePNG)),
				}, nil
			default:
				return nil, errors.New("unexpected upstream host: " + req.URL.Hostname())
			}
		}),
	}

	mgr := NewArtworkManager(cfgMgr, mockClient)
	defer mgr.Close()
	mgr.SetCacheDir(filepath.Join(t.TempDir(), "artwork"))
	mgr.SetMaxCacheBytes(10 * 1024 * 1024)

	doubanRef := "url:https://img9.doubanio.com/view/photo/s_ratio_poster/public/p2561716440.jpg"
	d1, ct1, tag1, nm1, err := mgr.ResolveRefWithETag(context.Background(), doubanRef, "w500", "")
	if err != nil || nm1 || ct1 != "image/jpeg" || !bytes.Equal(d1, fakeJPEG) || !strings.HasPrefix(tag1, "\"rem-") {
		t.Fatalf("douban remote fetch failed: err=%v nm=%v ct=%q tag=%q len=%d", err, nm1, ct1, tag1, len(d1))
	}
	if gotDoubanReferer != "https://movie.douban.com/" {
		t.Fatalf("douban Referer = %q, want https://movie.douban.com/", gotDoubanReferer)
	}
	if !strings.HasPrefix(gotDoubanUA, "Mozilla/5.0") {
		t.Fatalf("douban User-Agent = %q, want Mozilla/5.0 ...", gotDoubanUA)
	}

	// Second call hits disk cache (upstream hits stay 1) and supports metadata-only 304.
	d2, ct2, tag2, nm2, err := mgr.ResolveRefWithETag(context.Background(), doubanRef, "w500", "")
	if err != nil || nm2 || ct2 != "image/jpeg" || !bytes.Equal(d2, fakeJPEG) || tag2 != tag1 {
		t.Fatalf("douban cache hit failed: err=%v nm=%v ct=%q tag=%q", err, nm2, ct2, tag2)
	}
	if doubanHits.Load() != 1 {
		t.Fatalf("expected disk cache hit for douban, got %d upstream hits", doubanHits.Load())
	}
	d304, _, tag304, nm304, err := mgr.ResolveRefWithETag(context.Background(), doubanRef, "w500", tag1)
	if err != nil || !nm304 || len(d304) != 0 || tag304 != tag1 {
		t.Fatalf("douban 304 failed: len=%d nm=%v tag=%q err=%v", len(d304), nm304, tag304, err)
	}

	// Bangumi User-Agent check.
	bgmRef := "url:https://lain.bgm.tv/pic/cover/l/aa/bb/12345.png"
	b1, bct, _, _, err := mgr.ResolveRefWithETag(context.Background(), bgmRef, "", "")
	if err != nil || bct != "image/png" || !bytes.Equal(b1, fakePNG) {
		t.Fatalf("bangumi fetch failed: err=%v ct=%q len=%d", err, bct, len(b1))
	}
	if gotBgmUA != defaultBangumiArtworkUA || gotBgmReferer != "" {
		t.Fatalf("bangumi headers = UA:%q Referer:%q, want %q and empty Referer", gotBgmUA, gotBgmReferer, defaultBangumiArtworkUA)
	}
	if bgmHits.Load() != 1 {
		t.Fatalf("bangumi hits = %d, want 1", bgmHits.Load())
	}

	// 3. Local httptest server + SetAllowedRemoteHost + LRU pruning of remote/ cache entries.
	var srvHits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		srvHits.Add(1)
		w.Header().Set("Content-Type", "image/jpeg")
		_, _ = w.Write(fakeJPEG)
	}))
	defer srv.Close()
	parsedSrv, _ := url.Parse(srv.URL)

	lruMgr := NewArtworkManager(nil, srv.Client())
	defer lruMgr.Close()
	lruMgr.SetCacheDir(filepath.Join(t.TempDir(), "remote-lru"))
	lruMgr.SetAllowedRemoteHost(parsedSrv.Host)

	u1 := "url:" + srv.URL + "/one.jpg"
	u2 := "url:" + srv.URL + "/two.jpg"
	if _, _, _, _, err := lruMgr.ResolveRefWithETag(context.Background(), u1, "", ""); err != nil {
		t.Fatalf("u1 fetch: %v", err)
	}
	if _, _, _, _, err := lruMgr.ResolveRefWithETag(context.Background(), u2, "", ""); err != nil {
		t.Fatalf("u2 fetch: %v", err)
	}
	lruMgr.Close()
	if srvHits.Load() != 2 {
		t.Fatalf("expected 2 upstream hits, got %d", srvHits.Load())
	}

	// Verify both files exist under <CacheDir>/remote/ and LRU prune evicts oldest.
	remoteDir := filepath.Join(lruMgr.CacheDir(), "remote")
	entries, err := os.ReadDir(remoteDir)
	if err != nil || len(entries) != 2 {
		t.Fatalf("expected 2 cached remote files, got %d (err=%v)", len(entries), err)
	}
	now := time.Now()
	oldest := filepath.Join(remoteDir, entries[0].Name())
	newest := filepath.Join(remoteDir, entries[1].Name())
	_ = os.Chtimes(oldest, now.Add(-2*time.Hour), now.Add(-2*time.Hour))
	_ = os.Chtimes(newest, now.Add(-1*time.Minute), now.Add(-1*time.Minute))

	freed, deleted := lruMgr.PruneCache(int64(len(fakeJPEG)+100), false)
	if len(deleted) != 1 || freed != int64(len(fakeJPEG)) || deleted[0] != oldest {
		t.Fatalf("PruneCache remote = freed=%d deleted=%v, want %s", freed, deleted, oldest)
	}
	if _, err := os.Stat(newest); err != nil {
		t.Fatalf("expected newest remote cache file to remain: %v", err)
	}
}

func TestArtworkManager_PureGoThumbnailJPEGAndTransparentPNG(t *testing.T) {
	srcDir := t.TempDir()
	cacheDir := filepath.Join(t.TempDir(), "artwork")

	origJPEG := makeSyntheticLargeJPEG(t, 1600, 2400)
	if len(origJPEG) <= localThumbMinBytes {
		t.Fatalf("synthetic JPEG too small for threshold test: %d <= %d", len(origJPEG), localThumbMinBytes)
	}
	jpegPath := filepath.Join(srcDir, "poster.jpg")
	if err := os.WriteFile(jpegPath, origJPEG, 0o644); err != nil {
		t.Fatal(err)
	}

	origPNG := makeSyntheticLargeTransparentPNG(t, 1600, 2400)
	if len(origPNG) <= localThumbMinBytes {
		t.Fatalf("synthetic PNG too small for threshold test: %d <= %d", len(origPNG), localThumbMinBytes)
	}
	pngPath := filepath.Join(srcDir, "clearlogo.png")
	if err := os.WriteFile(pngPath, origPNG, 0o644); err != nil {
		t.Fatal(err)
	}

	mgr := NewArtworkManager(nil, nil)
	defer mgr.Close()
	mgr.SetCacheDir(cacheDir)
	mgr.SetMaxCacheBytes(50 * 1024 * 1024)

	// 1. Large JPEG requested at w342 -> resized 342x513 JPEG, significantly smaller, cached on disk.
	thumbJPG, ctJPG, etagJPG, nmJPG, err := mgr.ResolveRefWithETag(context.Background(), jpegPath, "w342", "")
	if err != nil || nmJPG || ctJPG != "image/jpeg" {
		t.Fatalf("JPEG w342 failed: err=%v nm=%v ct=%q", err, nmJPG, ctJPG)
	}
	if !strings.HasPrefix(etagJPG, "\"thb-") {
		t.Fatalf("expected thb- ETag, got %q", etagJPG)
	}
	if len(thumbJPG) >= len(origJPEG)/2 {
		t.Fatalf("expected resized JPEG significantly smaller: thumb=%d orig=%d", len(thumbJPG), len(origJPEG))
	}
	decJPG, decFmt, err := image.Decode(bytes.NewReader(thumbJPG))
	if err != nil || decFmt != "jpeg" {
		t.Fatalf("decode JPEG thumb failed: fmt=%q err=%v", decFmt, err)
	}
	if decJPG.Bounds().Dx() != 342 || decJPG.Bounds().Dy() != 513 {
		t.Fatalf("JPEG thumb dimensions = %dx%d, want 342x513", decJPG.Bounds().Dx(), decJPG.Bounds().Dy())
	}

	// Verify If-None-Match returns 304 without reading payload.
	d304, _, tag304, nm304, err := mgr.ResolveRefWithETag(context.Background(), jpegPath, "w342", etagJPG)
	if err != nil || !nm304 || len(d304) != 0 || tag304 != etagJPG {
		t.Fatalf("JPEG w342 304 failed: len=%d nm=%v tag=%q err=%v", len(d304), nm304, tag304, err)
	}

	// Verify original size returns byte-identical source bytes and loc- ETag.
	rawJPG, rawCT, rawTag, rawNM, err := mgr.ResolveRefWithETag(context.Background(), jpegPath, "original", "")
	if err != nil || rawNM || rawCT != "image/jpeg" || !strings.HasPrefix(rawTag, "\"loc-") || !bytes.Equal(rawJPG, origJPEG) {
		t.Fatalf("JPEG original mismatch: err=%v nm=%v ct=%q tag=%q len=%d", err, rawNM, rawCT, rawTag, len(rawJPG))
	}

	// Exercise bilinear path (ratio 1600/1280 = 1.25 <= 2.0).
	bilinJPG, bilinCT, _, _, err := mgr.ResolveRefWithETag(context.Background(), jpegPath, "w1280", "")
	if err != nil || bilinCT != "image/jpeg" {
		t.Fatalf("JPEG w1280 failed: err=%v ct=%q", err, bilinCT)
	}
	bilinCfg, _, err := image.DecodeConfig(bytes.NewReader(bilinJPG))
	if err != nil || bilinCfg.Width != 1280 || bilinCfg.Height != 1920 {
		t.Fatalf("JPEG w1280 dimensions = %dx%d (err=%v), want 1280x1920", bilinCfg.Width, bilinCfg.Height, err)
	}

	// 2. Large transparent PNG requested at w342 -> resized 342x513 PNG preserving alpha.
	thumbPNG, ctPNG, etagPNG, nmPNG, err := mgr.ResolveRefWithETag(context.Background(), pngPath, "w342", "")
	if err != nil || nmPNG || ctPNG != "image/png" {
		t.Fatalf("PNG w342 failed: err=%v nm=%v ct=%q", err, nmPNG, ctPNG)
	}
	if !strings.HasPrefix(etagPNG, "\"thb-") {
		t.Fatalf("expected thb- ETag for PNG, got %q", etagPNG)
	}
	if len(thumbPNG) >= len(origPNG)/2 {
		t.Fatalf("expected resized PNG significantly smaller: thumb=%d orig=%d", len(thumbPNG), len(origPNG))
	}
	decPNG, pngFmt, err := image.Decode(bytes.NewReader(thumbPNG))
	if err != nil || pngFmt != "png" {
		t.Fatalf("decode PNG thumb failed: fmt=%q err=%v", pngFmt, err)
	}
	if decPNG.Bounds().Dx() != 342 || decPNG.Bounds().Dy() != 513 {
		t.Fatalf("PNG thumb dimensions = %dx%d, want 342x513", decPNG.Bounds().Dx(), decPNG.Bounds().Dy())
	}
	topPixel := color.NRGBAModel.Convert(decPNG.At(171, 20)).(color.NRGBA)
	midPixel := color.NRGBAModel.Convert(decPNG.At(171, 190)).(color.NRGBA)
	botPixel := color.NRGBAModel.Convert(decPNG.At(171, 450)).(color.NRGBA)
	if topPixel.A != 0 {
		t.Fatalf("expected transparent top band A=0, got %+v", topPixel)
	}
	if midPixel.A < 115 || midPixel.A > 140 {
		t.Fatalf("expected semi-transparent mid band A~128, got %+v", midPixel)
	}
	if botPixel.A != 255 {
		t.Fatalf("expected opaque bottom band A=255, got %+v", botPixel)
	}

	// PNG 304 and original check.
	p304, _, pTag304, pNM304, err := mgr.ResolveRefWithETag(context.Background(), pngPath, "w342", etagPNG)
	if err != nil || !pNM304 || len(p304) != 0 || pTag304 != etagPNG {
		t.Fatalf("PNG w342 304 failed: len=%d nm=%v tag=%q err=%v", len(p304), pNM304, pTag304, err)
	}
	rawPNG, _, _, _, err := mgr.ResolveRefWithETag(context.Background(), pngPath, "original", "")
	if err != nil || !bytes.Equal(rawPNG, origPNG) {
		t.Fatalf("PNG original bytes mismatch: err=%v len=%d", err, len(rawPNG))
	}

	// Verify cached thumbnails exist under <CacheDir>/thumb/ and are accounted for in CacheStats.
	thumbEntries, err := os.ReadDir(filepath.Join(cacheDir, "thumb"))
	if err != nil || len(thumbEntries) < 3 {
		t.Fatalf("expected >=3 cached thumb files, got %d (err=%v)", len(thumbEntries), err)
	}

	// 2b. Remote large JPEG fetched via url: at w342 also serves resized cached thumbnail + 304.
	var remoteLargeHits atomic.Int32
	remSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		remoteLargeHits.Add(1)
		w.Header().Set("Content-Type", "image/jpeg")
		_, _ = w.Write(origJPEG)
	}))
	defer remSrv.Close()
	remURL, _ := url.Parse(remSrv.URL)
	remMgr := NewArtworkManager(nil, remSrv.Client())
	defer remMgr.Close()
	remMgr.SetCacheDir(filepath.Join(t.TempDir(), "remote-thumb"))
	remMgr.SetAllowedRemoteHost(remURL.Host)

	remThumb, remCT, remTag, remNM, err := remMgr.ResolveRefWithETag(context.Background(), "url:"+remSrv.URL+"/big.jpg", "w342", "")
	if err != nil || remNM || remCT != "image/jpeg" || !strings.HasPrefix(remTag, "\"thb-") {
		t.Fatalf("remote w342 thumb failed: err=%v nm=%v ct=%q tag=%q", err, remNM, remCT, remTag)
	}
	remCfg, _, err := image.DecodeConfig(bytes.NewReader(remThumb))
	if err != nil || remCfg.Width != 342 || remCfg.Height != 513 {
		t.Fatalf("remote w342 dimensions = %dx%d (err=%v), want 342x513", remCfg.Width, remCfg.Height, err)
	}
	rem304, _, remTag304, remNM304, err := remMgr.ResolveRefWithETag(context.Background(), "url:"+remSrv.URL+"/big.jpg", "w342", remTag)
	if err != nil || !remNM304 || len(rem304) != 0 || remTag304 != remTag || remoteLargeHits.Load() != 1 {
		t.Fatalf("remote w342 304 failed: len=%d nm=%v tag=%q hits=%d err=%v", len(rem304), remNM304, remTag304, remoteLargeHits.Load(), err)
	}

	// 3. Guardrail: never upscale narrow images, graceful fallback for WebP, and 40 MP dimension cap.
	smallW := makeSyntheticLargeJPEG(t, 200, 300)
	if _, _, _, resized := resizeArtworkImage(smallW, 342); resized {
		t.Fatalf("must not upscale 200px image to 342px")
	}

	fakeLargeWebP := append([]byte("RIFF\x00\x00\x00\x00WEBP"), bytes.Repeat([]byte("W"), localThumbMinBytes+4096)...)
	webpPath := filepath.Join(srcDir, "poster.webp")
	if err := os.WriteFile(webpPath, fakeLargeWebP, 0o644); err != nil {
		t.Fatal(err)
	}
	gotWebP, ctWebP, _, _, err := mgr.ResolveRefWithETag(context.Background(), webpPath, "w342", "")
	if err != nil || ctWebP != "image/webp" || !bytes.Equal(gotWebP, fakeLargeWebP) {
		t.Fatalf("expected graceful WebP fallback: err=%v ct=%q len=%d", err, ctWebP, len(gotWebP))
	}

	// Craft a minimal valid PNG IHDR header declaring 10000x10000 (100 MP > 40 MP guardrail).
	hugeHeader := make([]byte, 33)
	copy(hugeHeader[0:8], []byte{0x89, 'P', 'N', 'G', '\r', '\n', 0x1a, '\n'})
	binary.BigEndian.PutUint32(hugeHeader[8:12], 13)
	copy(hugeHeader[12:16], []byte("IHDR"))
	binary.BigEndian.PutUint32(hugeHeader[16:20], 10000)
	binary.BigEndian.PutUint32(hugeHeader[20:24], 10000)
	hugeHeader[24] = 8 // bit depth
	hugeHeader[25] = 6 // RGBA
	if _, _, _, resized := resizeArtworkImage(hugeHeader, 342); resized {
		t.Fatalf("expected 40 MP guardrail to skip decoding 10000x10000 PNG")
	}
}

func TestArtworkManager_WriteSidecarFromRef(t *testing.T) {
	posterV1 := append([]byte{0xFF, 0xD8, 0xFF, 0xE0}, bytes.Repeat([]byte("P1"), 512)...)
	posterV2PNG := append([]byte{0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A}, bytes.Repeat([]byte("P2"), 512)...)
	logoPNG := append([]byte{0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A}, bytes.Repeat([]byte("LG"), 512)...)

	var tmdbHits, remoteHits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/w780/movie_v1.jpg":
			tmdbHits.Add(1)
			w.Header().Set("Content-Type", "image/jpeg")
			_, _ = w.Write(posterV1)
		case "/w780/movie_v2.png":
			tmdbHits.Add(1)
			w.Header().Set("Content-Type", "image/png")
			_, _ = w.Write(posterV2PNG)
		case "/remote/clearlogo":
			remoteHits.Add(1)
			w.Header().Set("Content-Type", "image/png")
			_, _ = w.Write(logoPNG)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	parsedSrv, _ := url.Parse(srv.URL)

	mgr := NewArtworkManager(nil, srv.Client())
	defer mgr.Close()
	mgr.SetCacheDir(filepath.Join(t.TempDir(), "artwork"))
	mgr.SetImageBaseURL(srv.URL)
	mgr.SetAllowedRemoteHost(parsedSrv.Host)

	movieDir := t.TempDir()

	// 1. Write poster.jpg from tmdb: ref (defaults to w780).
	p1, err := mgr.WriteSidecarFromRef(context.Background(), movieDir, "poster", "tmdb:/movie_v1.jpg", "", false)
	if err != nil {
		t.Fatalf("WriteSidecarFromRef poster.jpg failed: %v", err)
	}
	if filepath.Base(p1) != "poster.jpg" {
		t.Fatalf("poster path = %q, want poster.jpg", p1)
	}
	got1, err := os.ReadFile(p1)
	if err != nil || !bytes.Equal(got1, posterV1) {
		t.Fatalf("poster.jpg content mismatch: err=%v len=%d", err, len(got1))
	}

	// 2. Write clearlogo.png from url: ref (defaults to original for logo, detects PNG).
	logoPath, err := mgr.WriteSidecarFromRef(context.Background(), movieDir, "clearlogo", "url:"+srv.URL+"/remote/clearlogo", "", false)
	if err != nil {
		t.Fatalf("WriteSidecarFromRef clearlogo.png failed: %v", err)
	}
	if filepath.Base(logoPath) != "clearlogo.png" {
		t.Fatalf("logo path = %q, want clearlogo.png", logoPath)
	}
	gotLogo, err := os.ReadFile(logoPath)
	if err != nil || !bytes.Equal(gotLogo, logoPNG) || remoteHits.Load() != 1 {
		t.Fatalf("clearlogo.png mismatch: err=%v len=%d hits=%d", err, len(gotLogo), remoteHits.Load())
	}

	// 3. Non-destructive overwrite=false preserves existing poster.jpg without hitting upstream.
	hitsBefore := tmdbHits.Load()
	kept, err := mgr.WriteSidecarFromRef(context.Background(), movieDir, "poster", "tmdb:/movie_v2.png", "", false)
	if err != nil {
		t.Fatalf("WriteSidecarFromRef overwrite=false failed: %v", err)
	}
	if kept != p1 {
		t.Fatalf("overwrite=false returned %q, want existing %q", kept, p1)
	}
	if tmdbHits.Load() != hitsBefore {
		t.Fatalf("overwrite=false unexpectedly fetched upstream: before=%d after=%d", hitsBefore, tmdbHits.Load())
	}
	stillOrig, _ := os.ReadFile(p1)
	if !bytes.Equal(stillOrig, posterV1) {
		t.Fatalf("overwrite=false mutated existing poster.jpg")
	}

	// 4. overwrite=true writes new poster.png and cleans up old poster.jpg.
	replaced, err := mgr.WriteSidecarFromRef(context.Background(), movieDir, "poster", "tmdb:/movie_v2.png", "", true)
	if err != nil {
		t.Fatalf("WriteSidecarFromRef overwrite=true failed: %v", err)
	}
	if filepath.Base(replaced) != "poster.png" {
		t.Fatalf("overwrite=true path = %q, want poster.png", replaced)
	}
	got2, err := os.ReadFile(replaced)
	if err != nil || !bytes.Equal(got2, posterV2PNG) {
		t.Fatalf("poster.png content mismatch: err=%v len=%d", err, len(got2))
	}
	if _, err := os.Stat(p1); !os.IsNotExist(err) {
		t.Fatalf("expected old poster.jpg to be removed after extension change, stat err=%v", err)
	}

	// 5. Validation rejections.
	badCases := []struct {
		dir, name, ref string
	}{
		{"", "poster", "tmdb:/movie_v1.jpg"},
		{movieDir, "", "tmdb:/movie_v1.jpg"},
		{movieDir, "../poster", "tmdb:/movie_v1.jpg"},
		{movieDir, "sub/poster", "tmdb:/movie_v1.jpg"},
		{movieDir, `sub\poster`, "tmdb:/movie_v1.jpg"},
		{movieDir, "poster", "/local/file/poster.jpg"},
	}
	for _, bc := range badCases {
		if _, err := mgr.WriteSidecarFromRef(context.Background(), bc.dir, bc.name, bc.ref, "", true); err == nil {
			t.Errorf("expected error for invalid WriteSidecarFromRef(%q, %q, %q)", bc.dir, bc.name, bc.ref)
		}
	}
}

func TestArtworkManager_PerHostProxyClientPool(t *testing.T) {
	cfgMgr := newTestConfigManager(t)
	if _, err := cfgMgr.Modify(func(c *config.Config) error {
		c.TMDB.Proxy = "http://192.0.2.10:7890"
		c.TMDB.TimeoutSeconds = 20
		c.Douban.Proxy = "socks5://192.0.2.11:1080"
		c.Bangumi.Proxy = "socks5h://192.0.2.12:1080"
		c.Bangumi.TimeoutSeconds = 12
		c.Fanart.Proxy = "" // fallback to TMDB.Proxy
		c.Fanart.TimeoutSeconds = 20
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	mgr := NewArtworkManager(cfgMgr, nil)
	defer mgr.Close()

	assertClientProxy := func(t *testing.T, cl *http.Client, targetURL, wantProxy string, wantTimeout time.Duration) {
		t.Helper()
		if cl == nil {
			t.Fatalf("expected non-nil client for %s", targetURL)
		}
		if cl.Timeout != wantTimeout {
			t.Fatalf("client timeout for %s = %v, want %v", targetURL, cl.Timeout, wantTimeout)
		}
		tr, ok := cl.Transport.(*http.Transport)
		if !ok || tr == nil || tr.Proxy == nil {
			t.Fatalf("expected *http.Transport with Proxy func for %s", targetURL)
		}
		req, _ := http.NewRequest(http.MethodGet, targetURL, nil)
		gotProxy, err := tr.Proxy(req)
		if err != nil {
			t.Fatalf("tr.Proxy(%s) error: %v", targetURL, err)
		}
		gotStr := ""
		if gotProxy != nil {
			gotStr = gotProxy.String()
		}
		if gotStr != wantProxy {
			t.Fatalf("tr.Proxy(%s) = %q, want %q", targetURL, gotStr, wantProxy)
		}
		// Loopback must always bypass proxy.
		localReq, _ := http.NewRequest(http.MethodGet, "http://127.0.0.1:8080/img.jpg", nil)
		if lp, err := tr.Proxy(localReq); err != nil || lp != nil {
			t.Fatalf("expected loopback bypass, got %v err=%v", lp, err)
		}
	}

	tmdbCl := mgr.httpClientForHost("image.tmdb.org")
	assertClientProxy(t, tmdbCl, "https://image.tmdb.org/t/p/w500/a.jpg", "http://192.0.2.10:7890", 20*time.Second)

	// Fanart falls back to TMDB proxy and shares the pooled client when timeout matches.
	fanartCl := mgr.httpClientForHost("assets.fanart.tv")
	if fanartCl != tmdbCl {
		t.Fatalf("expected Fanart fallback to reuse TMDB pooled client")
	}

	// Douban uses SOCKS5 proxy and reuses same client across img*.doubanio.com subdomains.
	doubanCl1 := mgr.httpClientForHost("img9.doubanio.com")
	doubanCl2 := mgr.httpClientForHost("img1.doubanio.com:443")
	if doubanCl1 != doubanCl2 {
		t.Fatalf("expected pooled client reuse across *.doubanio.com hosts")
	}
	assertClientProxy(t, doubanCl1, "https://img9.doubanio.com/view/photo/l/public/p1.jpg", "socks5://192.0.2.11:1080", 15*time.Second)

	// Bangumi uses SOCKS5h proxy with Bangumi.TimeoutSeconds.
	bgmCl := mgr.httpClientForHost("lain.bgm.tv")
	assertClientProxy(t, bgmCl, "https://lain.bgm.tv/pic/cover/l/1.jpg", "socks5h://192.0.2.12:1080", 12*time.Second)

	// Updating config sets explicit Fanart socks:// proxy and evicts stale Douban client entry.
	if _, err := cfgMgr.Modify(func(c *config.Config) error {
		c.Fanart.Proxy = "socks://192.0.2.13:1080"
		c.Douban.Proxy = "http://192.0.2.99:8888"
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	fanartCl2 := mgr.httpClientForHost("assets.fanart.tv")
	if fanartCl2 == tmdbCl {
		t.Fatalf("expected distinct client after configuring Fanart.Proxy")
	}
	assertClientProxy(t, fanartCl2, "https://assets.fanart.tv/fanart/movies/1/logo.png", "socks5://192.0.2.13:1080", 20*time.Second)

	doubanCl3 := mgr.httpClientForHost("img9.doubanio.com")
	if doubanCl3 == doubanCl1 {
		t.Fatalf("expected new Douban client after proxy config change")
	}
	assertClientProxy(t, doubanCl3, "https://img9.doubanio.com/view/photo/l/public/p1.jpg", "http://192.0.2.99:8888", 15*time.Second)

	mgr.clientMu.Lock()
	_, staleExists := mgr.proxyClients["socks5://192.0.2.11:1080|15"]
	mgr.clientMu.Unlock()
	if staleExists {
		t.Fatalf("expected stale Douban proxy client entry to be evicted on config change")
	}

	// Custom client always takes precedence when injected.
	custom := &http.Client{Timeout: 3 * time.Second}
	customMgr := NewArtworkManager(cfgMgr, custom)
	if got := customMgr.httpClientForHost("img9.doubanio.com"); got != custom {
		t.Fatalf("expected customClient to be returned verbatim")
	}
}

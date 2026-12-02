package media

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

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

package storage

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"velabox/internal/config"
	"velabox/internal/model"
)

// --- Test doubles ---

type memCleanupStore struct {
	mu           sync.Mutex
	reports      []model.DiskCleanupReport
	listCalls    int
	totalCalls   int
	saveCalls    int
}

func (s *memCleanupStore) SaveDiskCleanupReport(report *model.DiskCleanupReport) error {
	if report == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.saveCalls++
	cp := cloneReport(report)
	s.reports = append([]model.DiskCleanupReport{*cp}, s.reports...)
	return nil
}

func (s *memCleanupStore) ListDiskCleanupReports(limit int) ([]model.DiskCleanupReport, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.listCalls++
	if limit <= 0 || limit > len(s.reports) {
		limit = len(s.reports)
	}
	out := make([]model.DiskCleanupReport, 0, limit)
	for i := 0; i < limit; i++ {
		out = append(out, *cloneReport(&s.reports[i]))
	}
	return out, nil
}

func (s *memCleanupStore) GetDiskCleanupTotalFreed() (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.totalCalls++
	var total int64
	for _, r := range s.reports {
		if !r.DryRun {
			total += r.TotalFreedBytes
		}
	}
	return total, nil
}

type mockBrushEvictor struct {
	mu         sync.Mutex
	calls      int
	lastDev    uint64
	lastTarget int64
	lastDryRun bool
	evictFn    func(ctx context.Context, mountDev uint64, targetBytes int64, dryRun bool) ([]model.DiskCleanupItem, int64, error)
}

func (b *mockBrushEvictor) EvictForSpace(ctx context.Context, mountDev uint64, targetBytes int64, dryRun bool) ([]model.DiskCleanupItem, int64, error) {
	b.mu.Lock()
	b.calls++
	b.lastDev = mountDev
	b.lastTarget = targetBytes
	b.lastDryRun = dryRun
	fn := b.evictFn
	b.mu.Unlock()
	if fn != nil {
		return fn(ctx, mountDev, targetBytes, dryRun)
	}
	return nil, 0, nil
}

func (b *mockBrushEvictor) CallCount() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.calls
}

type mockMediaEvictor struct {
	mu               sync.Mutex
	candidates       []MediaEvictionCandidate
	listCalls        int
	activePaths      map[string]bool
	removedPaths     []string
	transcodeItems   []model.DiskCleanupItem
	transcodeFreed   int64
	transcodeCalls   int
	artworkItems     []model.DiskCleanupItem
	artworkFreed     int64
	artworkCalls     int
	lastArtworkLimit int64
	listErr          error
}

func (m *mockMediaEvictor) ListEvictionCandidates(protectFavorites bool) ([]MediaEvictionCandidate, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.listCalls++
	if m.listErr != nil {
		return nil, m.listErr
	}
	out := make([]MediaEvictionCandidate, len(m.candidates))
	copy(out, m.candidates)
	return out, nil
}

func (m *mockMediaEvictor) RemoveEvictedMediaFile(path string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.removedPaths = append(m.removedPaths, path)
	return nil
}

func (m *mockMediaEvictor) IsPathActivelyStreaming(path string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.activePaths == nil {
		return false
	}
	return m.activePaths[path] || m.activePaths[cleanAbsPath(path)]
}

func (m *mockMediaEvictor) PruneTranscodeCache(dryRun bool) ([]model.DiskCleanupItem, int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.transcodeCalls++
	out := make([]model.DiskCleanupItem, len(m.transcodeItems))
	for i, it := range m.transcodeItems {
		if dryRun {
			it.Action = "would_delete"
			it.Deleted = false
		}
		out[i] = it
	}
	return out, m.transcodeFreed
}

func (m *mockMediaEvictor) PruneArtworkCache(maxBytes int64, dryRun bool) ([]model.DiskCleanupItem, int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.artworkCalls++
	m.lastArtworkLimit = maxBytes
	out := make([]model.DiskCleanupItem, len(m.artworkItems))
	for i, it := range m.artworkItems {
		if dryRun {
			it.Action = "would_delete"
			it.Deleted = false
		}
		out[i] = it
	}
	return out, m.artworkFreed
}

// --- Helpers ---

func newTestConfigManager(t *testing.T, mutate func(cfg *config.Config)) *config.Manager {
	t.Helper()
	cfgPath := filepath.Join(t.TempDir(), "velabox.yaml")
	mgr, err := config.NewManager(cfgPath)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	if mutate != nil {
		if _, err := mgr.Modify(func(c *config.Config) error {
			mutate(c)
			return nil
		}); err != nil {
			t.Fatalf("Modify config: %v", err)
		}
	}
	return mgr
}

func writeSizedFile(t *testing.T, path string, size int, mtime time.Time) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", filepath.Dir(path), err)
	}
	buf := make([]byte, size)
	for i := range buf {
		buf[i] = byte('a' + (i % 26))
	}
	if err := os.WriteFile(path, buf, 0o644); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
	if !mtime.IsZero() {
		if err := os.Chtimes(path, mtime, mtime); err != nil {
			t.Fatalf("chtimes %s: %v", path, err)
		}
	}
}

func mustExist(t *testing.T, path string) {
	t.Helper()
	if _, err := os.Lstat(path); err != nil {
		t.Fatalf("expected path %q to exist, got err: %v", path, err)
	}
}

func mustNotExist(t *testing.T, path string) {
	t.Helper()
	if _, err := os.Lstat(path); !os.IsNotExist(err) {
		t.Fatalf("expected path %q to NOT exist, got err: %v", path, err)
	}
}

func fixedFileLinkWithDev(dev uint64) FileLinkFunc {
	return func(path string) (int64, uint64, uint64, uint64, time.Time, error) {
		size, _, ino, nlink, mtime, err := FileLinkInfo(path)
		return size, dev, ino, nlink, mtime, err
	}
}

func timePtr(ts time.Time) *time.Time { return &ts }

// --- Tests ---

func TestStatFSAndFileLinkInfo_RealFilesystem(t *testing.T) {
	dir := t.TempDir()

	usage, err := StatFS(dir)
	if err != nil {
		t.Fatalf("StatFS(%s): %v", dir, err)
	}
	if usage.TotalBytes <= 0 {
		t.Fatalf("expected TotalBytes > 0, got %d", usage.TotalBytes)
	}
	if usage.UsedPercent < 0 || usage.UsedPercent > 100 {
		t.Fatalf("UsedPercent out of [0,100]: %v", usage.UsedPercent)
	}
	if usage.DeviceID == 0 {
		t.Fatalf("expected non-zero DeviceID on Unix")
	}

	p1 := filepath.Join(dir, "video.mkv")
	now := time.Now().Truncate(time.Second)
	writeSizedFile(t, p1, 4096, now)

	size, dev1, ino1, nlink1, mtime1, err := FileLinkInfo(p1)
	if err != nil {
		t.Fatalf("FileLinkInfo(%s): %v", p1, err)
	}
	if size != 4096 || nlink1 != 1 || dev1 != usage.DeviceID {
		t.Fatalf("unexpected FileLinkInfo: size=%d dev=%d (want %d) ino=%d nlink=%d", size, dev1, usage.DeviceID, ino1, nlink1)
	}
	if mtime1.Sub(now).Abs() > 2*time.Second {
		t.Fatalf("unexpected mtime=%v want~=%v", mtime1, now)
	}

	p2 := filepath.Join(dir, "video-hardlink.mkv")
	if err := os.Link(p1, p2); err != nil {
		t.Fatalf("os.Link: %v", err)
	}
	_, dev2, ino2, nlink2, _, err := FileLinkInfo(p1)
	if err != nil {
		t.Fatalf("FileLinkInfo after link: %v", err)
	}
	if nlink2 != 2 || dev2 != dev1 || ino2 != ino1 {
		t.Fatalf("expected nlink=2 same dev/ino after os.Link: dev=%d ino=%d nlink=%d", dev2, ino2, nlink2)
	}
}

func TestMountDiscoveryAndDeduplication(t *testing.T) {
	base := t.TempDir()
	disk1 := filepath.Join(base, "disk1")
	movies := filepath.Join(disk1, "movies")
	tv := filepath.Join(disk1, "tv")
	missingLeaf := filepath.Join(disk1, "anime") // does not exist yet -> resolves to disk1
	disk2 := filepath.Join(base, "disk2")
	dataDir := filepath.Join(disk2, "config")
	for _, d := range []string{movies, tv, dataDir} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatalf("mkdir %s: %v", d, err)
		}
	}

	mgr := newTestConfigManager(t, func(c *config.Config) {
		c.Server.DataDir = dataDir
		c.Organizer.MoviePath = movies
		c.Organizer.TVPath = tv
		c.Organizer.AnimePath = missingLeaf
		c.Organizer.EducationPath = "/nonexistent-velabox-test-root/edu"
		c.Organizer.UnknownPath = "/nonexistent-velabox-test-root/unknown"
		c.Brush.DefaultSavePath = "/nonexistent-velabox-test-root/brush"
		c.QBittorrent.DownloadPlan.Movie.SavePath = "/nonexistent-velabox-test-root/dl/m"
		c.QBittorrent.DownloadPlan.TV.SavePath = "/nonexistent-velabox-test-root/dl/t"
		c.QBittorrent.DownloadPlan.Anime.SavePath = "/nonexistent-velabox-test-root/dl/a"
		c.QBittorrent.DownloadPlan.Brush.SavePath = "/nonexistent-velabox-test-root/dl/b"
		c.StorageGuard.WatchPaths = nil
		c.StorageGuard.TriggerPercent = 96
		c.StorageGuard.TargetPercent = 90
		c.StorageGuard.WarnPercent = 90
	})

	g := NewSpaceGuard(mgr, nil, nil, nil)
	g.SetStatFSFunc(func(path string) (FSUsage, error) {
		if _, err := os.Stat(path); err != nil {
			return FSUsage{}, err
		}
		if path == disk1 || isPathStrictlyInside(disk1, path) {
			return FSUsage{TotalBytes: 1000, UsedBytes: 961, FreeBytes: 39, UsedPercent: 96.1, DeviceID: 101}, nil
		}
		if path == disk2 || isPathStrictlyInside(disk2, path) {
			return FSUsage{TotalBytes: 1000, UsedBytes: 900, FreeBytes: 100, UsedPercent: 90.0, DeviceID: 202}, nil
		}
		return FSUsage{}, os.ErrNotExist
	})

	mounts := g.InspectMounts()
	if len(mounts) != 2 {
		t.Fatalf("expected 2 deduplicated mounts, got %d: %+v", len(mounts), mounts)
	}

	var m1, m2 *model.DiskMountStatus
	for i := range mounts {
		switch mounts[i].DeviceID {
		case 101:
			m1 = &mounts[i]
		case 202:
			m2 = &mounts[i]
		}
	}
	if m1 == nil || m2 == nil {
		t.Fatalf("expected devices 101 and 202, got %+v", mounts)
	}
	if m1.Status != "critical" {
		t.Fatalf("device 101 status = %q, want critical", m1.Status)
	}
	if m1.MountPoint != disk1 {
		t.Fatalf("device 101 MountPoint = %q, want %q", m1.MountPoint, disk1)
	}
	if len(m1.ManagedPaths) != 3 { // disk1 (resolved from missing anime), movies, tv
		t.Fatalf("expected 3 deduplicated managed paths on device 101, got %v", m1.ManagedPaths)
	}
	if m2.Status != "warn" {
		t.Fatalf("device 202 status = %q, want warn (90.0%% >= 90%%)", m2.Status)
	}

	// Verify status classification edge values directly.
	if got := classifyMountStatus(89.9, 90, 96); got != "ok" {
		t.Fatalf("89.9%% status = %q, want ok", got)
	}
	if got := classifyMountStatus(95.9, 90, 96); got != "warn" {
		t.Fatalf("95.9%% status = %q, want warn", got)
	}
	if got := classifyMountStatus(96.0, 90, 96); got != "warn" {
		t.Fatalf("96.0%% status = %q, want warn", got)
	}
	if got := classifyMountStatus(96.1, 90, 96); got != "critical" {
		t.Fatalf("96.1%% status = %q, want critical", got)
	}
}

func TestThresholdBoundary_959DoesNotTrigger_961TriggersAndStopsAtTarget(t *testing.T) {
	base := t.TempDir()
	movies := filepath.Join(base, "movies")
	if err := os.MkdirAll(movies, 0o755); err != nil {
		t.Fatal(err)
	}

	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	const kib = 1024
	f1 := filepath.Join(movies, "Old1", "old1.mkv")
	f2 := filepath.Join(movies, "Old2", "old2.mkv")
	f3 := filepath.Join(movies, "Old3", "old3.mkv")
	writeSizedFile(t, f1, 35*kib, now.Add(-60*24*time.Hour))
	writeSizedFile(t, f2, 35*kib, now.Add(-40*24*time.Hour))
	writeSizedFile(t, f3, 35*kib, now.Add(-20*24*time.Hour))

	mgr := newTestConfigManager(t, func(c *config.Config) {
		c.Server.DataDir = filepath.Join(base, "data")
		c.Organizer.MoviePath = movies
		c.StorageGuard.Enabled = true
		c.StorageGuard.WatchPaths = []string{movies}
		c.StorageGuard.TriggerPercent = 96
		c.StorageGuard.TargetPercent = 90
		c.StorageGuard.WarnPercent = 90
		c.StorageGuard.MinWatchedAgeDays = 7
		c.StorageGuard.CleanWatchedMedia = true
	})

	media := &mockMediaEvictor{
		candidates: []MediaEvictionCandidate{
			{FileID: "1", ItemID: "i1", Title: "Old1", Path: f1, Size: 35 * kib, Watched: true, LastWatchedAt: timePtr(now.Add(-30 * 24 * time.Hour))},
			{FileID: "2", ItemID: "i2", Title: "Old2", Path: f2, Size: 35 * kib, Watched: true, LastWatchedAt: timePtr(now.Add(-20 * 24 * time.Hour))},
			{FileID: "3", ItemID: "i3", Title: "Old3", Path: f3, Size: 35 * kib, Watched: true, LastWatchedAt: timePtr(now.Add(-10 * 24 * time.Hour))},
		},
	}
	brush := &mockBrushEvictor{}
	st := &memCleanupStore{}

	const devID uint64 = 777
	currentUsage := FSUsage{TotalBytes: 1000 * kib, UsedBytes: 959 * kib, FreeBytes: 41 * kib, UsedPercent: 95.9, DeviceID: devID}

	g := NewSpaceGuard(mgr, st, brush, media)
	g.SetNowFunc(func() time.Time { return now })
	g.SetFileLinkFunc(fixedFileLinkWithDev(devID))
	g.SetStatFSFunc(func(path string) (FSUsage, error) {
		return currentUsage, nil
	})

	// 1. At 95.9% -> MUST NOT trigger auto cleanup.
	rep959, err := g.RunCheck(context.Background(), "auto", false)
	if err != nil {
		t.Fatalf("RunCheck 95.9%%: %v", err)
	}
	if rep959.DeletedCount != 0 || rep959.TotalFreedBytes != 0 || len(rep959.Items) != 0 {
		t.Fatalf("95.9%% should not trigger cleanup, got %+v", rep959)
	}
	if brush.CallCount() != 0 || media.listCalls != 0 {
		t.Fatalf("95.9%% should not invoke evictors: brush=%d media=%d", brush.CallCount(), media.listCalls)
	}
	mustExist(t, f1)
	mustExist(t, f2)
	mustExist(t, f3)

	// 2. At exact 96.0% -> strictly >96%, so MUST NOT trigger.
	currentUsage = FSUsage{TotalBytes: 1000 * kib, UsedBytes: 960 * kib, FreeBytes: 40 * kib, UsedPercent: 96.0, DeviceID: devID}
	rep960, err := g.RunCheck(context.Background(), "auto", false)
	if err != nil {
		t.Fatalf("RunCheck 96.0%%: %v", err)
	}
	if rep960.DeletedCount != 0 || len(rep960.Items) != 0 {
		t.Fatalf("96.0%% must not trigger cleanup (requires strictly >96%%), got %+v", rep960)
	}

	// 3. At 96.1% -> bytesNeeded = 961 KiB - 900 KiB = 61 KiB.
	// Should delete f1 (35 KiB) + f2 (35 KiB) = 70 KiB >= 61 KiB and STOP without touching f3!
	currentUsage = FSUsage{TotalBytes: 1000 * kib, UsedBytes: 961 * kib, FreeBytes: 39 * kib, UsedPercent: 96.1, DeviceID: devID}
	g.SetStatFSFunc(func(path string) (FSUsage, error) {
		// Simulate disk reflecting actual remaining space dynamically.
		var present int64
		for _, p := range []string{f1, f2, f3} {
			if fi, err := os.Stat(p); err == nil {
				present += fi.Size()
			}
		}
		freed := (105 * kib) - present
		used := (961 * kib) - freed
		free := (1000 * kib) - used
		return FSUsage{
			TotalBytes:  1000 * kib,
			UsedBytes:   used,
			FreeBytes:   free,
			UsedPercent: float64(used) / float64(1000*kib) * 100.0,
			DeviceID:    devID,
		}, nil
	})

	rep961, err := g.RunCheck(context.Background(), "auto", false)
	if err != nil {
		t.Fatalf("RunCheck 96.1%%: %v", err)
	}
	if rep961.DeletedCount != 2 {
		t.Fatalf("expected 2 deleted items to satisfy 61 KiB target, got %d (items=%+v)", rep961.DeletedCount, rep961.Items)
	}
	if rep961.TotalFreedBytes != 70*kib {
		t.Fatalf("TotalFreedBytes = %d, want %d", rep961.TotalFreedBytes, 70*kib)
	}
	if rep961.CircuitTriggered {
		t.Fatalf("expected circuit NOT triggered after dropping to 89.1%%")
	}
	mustNotExist(t, f1)
	mustNotExist(t, f2)
	mustExist(t, f3)
	if len(media.removedPaths) != 2 || media.removedPaths[0] != f1 || media.removedPaths[1] != f2 {
		t.Fatalf("expected RemoveEvictedMediaFile for f1 and f2 in order, got %v", media.removedPaths)
	}
}

func TestHardlinkAwareness_SkippedWithZeroReclaimable(t *testing.T) {
	base := t.TempDir()
	movies := filepath.Join(base, "movies")
	downloads := filepath.Join(base, "downloads")
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)

	seedFile := filepath.Join(downloads, "seed.mkv")
	hardlinkedMovie := filepath.Join(movies, "Seeded", "seeded.mkv")
	normalMovie := filepath.Join(movies, "Standalone", "standalone.mkv")
	qDir := filepath.Join(movies, ".ai-organize-quarantine", "run-1")
	qSeed := filepath.Join(downloads, "qseed.mkv")
	qHardlink := filepath.Join(qDir, "qfile.mkv")

	const kib = 1024
	writeSizedFile(t, seedFile, 50*kib, now.Add(-30*24*time.Hour))
	if err := os.MkdirAll(filepath.Dir(hardlinkedMovie), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(seedFile, hardlinkedMovie); err != nil {
		t.Fatalf("os.Link movie: %v", err)
	}
	writeSizedFile(t, normalMovie, 50*kib, now.Add(-20*24*time.Hour))

	writeSizedFile(t, qSeed, 40*kib, now.Add(-30*24*time.Hour))
	if err := os.MkdirAll(qDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(qSeed, qHardlink); err != nil {
		t.Fatalf("os.Link quarantine: %v", err)
	}

	mgr := newTestConfigManager(t, func(c *config.Config) {
		c.Server.DataDir = filepath.Join(base, "data")
		c.Organizer.MoviePath = movies
		c.StorageGuard.Enabled = true
		c.StorageGuard.WatchPaths = []string{movies}
		c.StorageGuard.TriggerPercent = 96
		c.StorageGuard.TargetPercent = 90
		c.StorageGuard.CleanQuarantine = true
		c.StorageGuard.QuarantineRetainDays = 7
		c.StorageGuard.CleanWatchedMedia = true
		c.StorageGuard.MinWatchedAgeDays = 7
	})

	media := &mockMediaEvictor{
		candidates: []MediaEvictionCandidate{
			{FileID: "h1", ItemID: "ih1", Title: "Seeded", Path: hardlinkedMovie, Size: 50 * kib, Watched: true, LastWatchedAt: timePtr(now.Add(-30 * 24 * time.Hour))},
			{FileID: "n1", ItemID: "in1", Title: "Standalone", Path: normalMovie, Size: 50 * kib, Watched: true, LastWatchedAt: timePtr(now.Add(-20 * 24 * time.Hour))},
		},
	}

	// Use real FileLinkInfo (so real nlink==2 from os.Link is exercised!) and match its real DeviceID.
	_, realDev, _, _, _, err := FileLinkInfo(hardlinkedMovie)
	if err != nil {
		t.Fatalf("FileLinkInfo: %v", err)
	}

	g := NewSpaceGuard(mgr, nil, nil, media)
	g.SetNowFunc(func() time.Time { return now })
	g.SetStatFSFunc(func(path string) (FSUsage, error) {
		return FSUsage{TotalBytes: 1000 * kib, UsedBytes: 970 * kib, FreeBytes: 30 * kib, UsedPercent: 97.0, DeviceID: realDev}, nil
	})

	rep, err := g.RunCheck(context.Background(), "auto", false)
	if err != nil {
		t.Fatalf("RunCheck: %v", err)
	}

	// Hardlinked media file MUST NOT be deleted and MUST be recorded as skipped_hardlink with 0 reclaimable bytes.
	mustExist(t, hardlinkedMovie)
	mustExist(t, seedFile)
	// Normal media file MUST be deleted.
	mustNotExist(t, normalMovie)
	// Hardlinked quarantine file IS unlinked, with 0 reclaimable bytes (so it did NOT satisfy target!).
	mustNotExist(t, qHardlink)
	mustExist(t, qSeed)

	var foundSkippedHL, foundQHL, foundNormal bool
	for _, it := range rep.Items {
		switch it.Path {
		case cleanAbsPath(hardlinkedMovie):
			foundSkippedHL = true
			if it.Action != "skipped_hardlink" || it.ReclaimableBytes != 0 || it.Nlink != 2 || it.Deleted {
				t.Fatalf("unexpected hardlinked media item: %+v", it)
			}
		case cleanAbsPath(qHardlink):
			foundQHL = true
			if it.Action != "deleted" || it.ReclaimableBytes != 0 || it.Nlink != 2 || !it.Deleted {
				t.Fatalf("unexpected hardlinked quarantine item: %+v", it)
			}
		case cleanAbsPath(normalMovie):
			foundNormal = true
			if it.Action != "deleted" || it.ReclaimableBytes != 50*kib || !it.Deleted {
				t.Fatalf("unexpected normal media item: %+v", it)
			}
		}
	}
	if !foundSkippedHL || !foundQHL || !foundNormal {
		t.Fatalf("missing expected items: skippedHL=%v qHL=%v normal=%v items=%+v", foundSkippedHL, foundQHL, foundNormal, rep.Items)
	}
	if rep.TotalFreedBytes != 50*kib {
		t.Fatalf("TotalFreedBytes = %d, want %d (hardlinked quarantine must contribute 0)", rep.TotalFreedBytes, 50*kib)
	}
}

func TestActiveStreamGuard_SkippedActive(t *testing.T) {
	base := t.TempDir()
	movies := filepath.Join(base, "movies")
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	const kib = 1024

	activeFile := filepath.Join(movies, "Active", "active.mkv")
	idleFile := filepath.Join(movies, "Idle", "idle.mkv")
	writeSizedFile(t, activeFile, 60*kib, now.Add(-30*24*time.Hour))
	writeSizedFile(t, idleFile, 60*kib, now.Add(-20*24*time.Hour))

	mgr := newTestConfigManager(t, func(c *config.Config) {
		c.Server.DataDir = filepath.Join(base, "data")
		c.Organizer.MoviePath = movies
		c.StorageGuard.Enabled = true
		c.StorageGuard.WatchPaths = []string{movies}
		c.StorageGuard.TriggerPercent = 96
		c.StorageGuard.TargetPercent = 90
		c.StorageGuard.CleanWatchedMedia = true
		c.StorageGuard.MinWatchedAgeDays = 7
	})

	media := &mockMediaEvictor{
		activePaths: map[string]bool{activeFile: true},
		candidates: []MediaEvictionCandidate{
			{FileID: "a", ItemID: "ia", Title: "Active", Path: activeFile, Size: 60 * kib, Watched: true, LastWatchedAt: timePtr(now.Add(-30 * 24 * time.Hour))},
			{FileID: "i", ItemID: "ii", Title: "Idle", Path: idleFile, Size: 60 * kib, Watched: true, LastWatchedAt: timePtr(now.Add(-20 * 24 * time.Hour))},
		},
	}

	const devID uint64 = 303
	g := NewSpaceGuard(mgr, nil, nil, media)
	g.SetNowFunc(func() time.Time { return now })
	g.SetFileLinkFunc(fixedFileLinkWithDev(devID))
	g.SetStatFSFunc(func(path string) (FSUsage, error) {
		return FSUsage{TotalBytes: 1000 * kib, UsedBytes: 965 * kib, FreeBytes: 35 * kib, UsedPercent: 96.5, DeviceID: devID}, nil
	})

	rep, err := g.RunCheck(context.Background(), "auto", false)
	if err != nil {
		t.Fatalf("RunCheck: %v", err)
	}
	mustExist(t, activeFile)
	mustNotExist(t, idleFile)

	foundActiveSkip := false
	for _, it := range rep.Items {
		if it.Path == cleanAbsPath(activeFile) {
			foundActiveSkip = true
			if it.Action != "skipped_active" || it.Deleted || it.ReclaimableBytes != 0 {
				t.Fatalf("unexpected active stream item: %+v", it)
			}
		}
	}
	if !foundActiveSkip {
		t.Fatalf("expected skipped_active record for %s, got %+v", activeFile, rep.Items)
	}
}

func TestProtectionGuard_FavoritesKeepForeverInProgressNeverDeleted(t *testing.T) {
	base := t.TempDir()
	movies := filepath.Join(base, "movies")
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	const kib = 1024

	pKeep := filepath.Join(movies, "Keep", "keep.mkv")
	pFav := filepath.Join(movies, "Fav", "fav.mkv")
	pProg := filepath.Join(movies, "Prog", "prog.mkv")
	pDupFav := filepath.Join(movies, "Dup", "dup-1080p.mkv")
	pDupKeep := filepath.Join(movies, "Dup", "dup-4k.mkv")
	pNorm := filepath.Join(movies, "Norm", "norm.mkv")
	for _, p := range []string{pKeep, pFav, pProg, pDupFav, pDupKeep, pNorm} {
		writeSizedFile(t, p, 30*kib, now.Add(-60*24*time.Hour))
	}

	mgr := newTestConfigManager(t, func(c *config.Config) {
		c.Server.DataDir = filepath.Join(base, "data")
		c.Organizer.MoviePath = movies
		c.StorageGuard.Enabled = true
		c.StorageGuard.WatchPaths = []string{movies}
		c.StorageGuard.TriggerPercent = 96
		c.StorageGuard.TargetPercent = 50 // demand far more space than available
		c.StorageGuard.ProtectFavorites = true
		c.StorageGuard.CleanDuplicateVersions = true
		c.StorageGuard.CleanWatchedMedia = true
		c.StorageGuard.CleanOldUnwatchedMedia = true
		c.StorageGuard.MinWatchedAgeDays = 7
		c.StorageGuard.MinUnwatchedAgeDays = 30
	})

	old := now.Add(-45 * 24 * time.Hour)
	media := &mockMediaEvictor{
		candidates: []MediaEvictionCandidate{
			{FileID: "1", ItemID: "i1", Title: "KeepForever", Path: pKeep, Size: 30 * kib, AddedAt: old, Watched: true, LastWatchedAt: timePtr(old), KeepForever: true},
			{FileID: "2", ItemID: "i2", Title: "Favorited", Path: pFav, Size: 30 * kib, AddedAt: old, Watched: true, LastWatchedAt: timePtr(old), Favorited: true},
			{FileID: "3", ItemID: "i3", Title: "InProgress", Path: pProg, Size: 30 * kib, AddedAt: old, Watched: false, InProgress: true},
			{FileID: "4a", ItemID: "idup", Title: "Dup 4K", Path: pDupKeep, Size: 30 * kib, Width: 3840, Height: 2160, AddedAt: old, KeepForever: true, SiblingCount: 2},
			{FileID: "4b", ItemID: "idup", Title: "Dup 1080p Fav", Path: pDupFav, Size: 30 * kib, Width: 1920, Height: 1080, AddedAt: old, Favorited: true, SiblingCount: 2},
			{FileID: "5", ItemID: "i5", Title: "Normal", Path: pNorm, Size: 30 * kib, AddedAt: old, Watched: true, LastWatchedAt: timePtr(old)},
		},
	}

	const devID uint64 = 404
	g := NewSpaceGuard(mgr, nil, nil, media)
	g.SetNowFunc(func() time.Time { return now })
	g.SetFileLinkFunc(fixedFileLinkWithDev(devID))
	g.SetStatFSFunc(func(path string) (FSUsage, error) {
		return FSUsage{TotalBytes: 1000 * kib, UsedBytes: 980 * kib, FreeBytes: 20 * kib, UsedPercent: 98.0, DeviceID: devID}, nil
	})

	rep, err := g.RunCheck(context.Background(), "auto", false)
	if err != nil {
		t.Fatalf("RunCheck: %v", err)
	}

	mustExist(t, pKeep)
	mustExist(t, pFav)
	mustExist(t, pProg)
	mustExist(t, pDupKeep)
	mustExist(t, pDupFav)
	mustNotExist(t, pNorm)

	if rep.DeletedCount != 1 {
		t.Fatalf("expected only 1 unprotected file deleted, got %d (items=%+v)", rep.DeletedCount, rep.Items)
	}
	protectedSkipped := 0
	for _, it := range rep.Items {
		if it.Action == "skipped_protected" {
			protectedSkipped++
			if it.Deleted || it.ReclaimableBytes != 0 {
				t.Fatalf("protected item must not be deleted or counted: %+v", it)
			}
		}
	}
	if protectedSkipped < 4 {
		t.Fatalf("expected >=4 skipped_protected items (KeepForever, Favorited, InProgress, DupFav), got %d (%+v)", protectedSkipped, rep.Items)
	}
}

func TestTierOrdering_1Through5_AndUnwatchedOptIn(t *testing.T) {
	setupScenario := func(t *testing.T, allowUnwatched bool, targetPct float64) (
		*SpaceGuard, *mockBrushEvictor, *mockMediaEvictor, map[string]string,
	) {
		t.Helper()
		base := t.TempDir()
		dataDir := filepath.Join(base, "data")
		movies := filepath.Join(base, "movies")
		now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
		const kib = 1024

		// Tier 1: Quarantine (expired + nested empty run dir) & SQLite backups (keep 2, 1 old).
		qExpired := filepath.Join(movies, ".ai-organize-quarantine", "run-old", "Movie", "old-q.mkv")
		writeSizedFile(t, qExpired, 10*kib, now.Add(-20*24*time.Hour))

		bakOld := filepath.Join(dataDir, "backups", "ai-organize", "run-1", "velabox.db")
		bakMid := filepath.Join(dataDir, "backups", "ai-organize", "run-2", "velabox.db")
		bakNew := filepath.Join(dataDir, "backups", "ai-organize", "run-3", "velabox.db")
		writeSizedFile(t, bakOld, 10*kib, now.Add(-10*24*time.Hour))
		writeSizedFile(t, bakMid, 10*kib, now.Add(-5*24*time.Hour))
		writeSizedFile(t, bakNew, 10*kib, now.Add(-1*24*time.Hour))

		// Tier 3: Duplicate versions (4K keeper vs 1080p redundant).
		dup4k := filepath.Join(movies, "Dune (2021)", "Dune (2021) 2160p.mkv")
		dup1080 := filepath.Join(movies, "Dune (2021)", "Dune (2021) 1080p.mkv")
		writeSizedFile(t, dup4k, 40*kib, now.Add(-50*24*time.Hour))
		writeSizedFile(t, dup1080, 20*kib, now.Add(-50*24*time.Hour))

		// Tier 4: Watched movie with matching sidecars (.zh.srt, .nfo) inside leaf folder.
		watchedDir := filepath.Join(movies, "Watched Film (2020)")
		watchedVid := filepath.Join(watchedDir, "Watched Film (2020).mkv")
		watchedSrt := filepath.Join(watchedDir, "Watched Film (2020).zh.srt")
		watchedNfo := filepath.Join(watchedDir, "Watched Film (2020).nfo")
		writeSizedFile(t, watchedVid, 20*kib, now.Add(-40*24*time.Hour))
		writeSizedFile(t, watchedSrt, 2*kib, now.Add(-40*24*time.Hour))
		writeSizedFile(t, watchedNfo, 1*kib, now.Add(-40*24*time.Hour))

		// Tier 5: Old unwatched (60d) and recent unwatched (5d, should be skipped by MinUnwatchedAgeDays=30).
		unwatchedOld := filepath.Join(movies, "Old Unwatched (2019)", "old-unwatched.mkv")
		unwatchedNew := filepath.Join(movies, "New Unwatched (2026)", "new-unwatched.mkv")
		writeSizedFile(t, unwatchedOld, 50*kib, now.Add(-60*24*time.Hour))
		writeSizedFile(t, unwatchedNew, 50*kib, now.Add(-5*24*time.Hour))

		mgr := newTestConfigManager(t, func(c *config.Config) {
			c.Server.DataDir = dataDir
			c.Organizer.MoviePath = movies
			c.Organizer.BackupRetainCount = 2
			c.StorageGuard.Enabled = true
			c.StorageGuard.WatchPaths = []string{base}
			c.StorageGuard.TriggerPercent = 96
			c.StorageGuard.TargetPercent = targetPct
			c.StorageGuard.CleanCaches = true
			c.StorageGuard.CleanQuarantine = true
			c.StorageGuard.QuarantineRetainDays = 7
			c.StorageGuard.CleanBrushTorrents = true
			c.StorageGuard.CleanDuplicateVersions = true
			c.StorageGuard.CleanWatchedMedia = true
			c.StorageGuard.CleanOldUnwatchedMedia = allowUnwatched
			c.StorageGuard.MinWatchedAgeDays = 7
			c.StorageGuard.MinUnwatchedAgeDays = 30
			c.StorageGuard.ProtectFavorites = true
		})

		brush := &mockBrushEvictor{
			evictFn: func(ctx context.Context, mountDev uint64, targetBytes int64, dryRun bool) ([]model.DiskCleanupItem, int64, error) {
				action := "deleted"
				deleted := true
				if dryRun {
					action = "would_delete"
					deleted = false
				}
				return []model.DiskCleanupItem{{
					Tier:             2,
					Category:         "brush",
					Path:             filepath.Join(base, "brush", "free-pack.mkv"),
					Title:            "free-pack",
					SizeBytes:        20 * kib,
					ReclaimableBytes: 20 * kib,
					Action:           action,
					Deleted:          deleted,
				}}, 20 * kib, nil
			},
		}

		media := &mockMediaEvictor{
			transcodeItems: []model.DiskCleanupItem{{
				Path:             filepath.Join(dataDir, "transcode", "seg0.ts"),
				SizeBytes:        10 * kib,
				ReclaimableBytes: 10 * kib,
				Action:           "deleted",
				Deleted:          true,
			}},
			transcodeFreed: 10 * kib,
			artworkItems: []model.DiskCleanupItem{{
				Path:             filepath.Join(dataDir, "artwork", "old.jpg"),
				SizeBytes:        10 * kib,
				ReclaimableBytes: 10 * kib,
				Action:           "deleted",
				Deleted:          true,
			}},
			artworkFreed: 10 * kib,
			candidates: []MediaEvictionCandidate{
				{FileID: "d4k", ItemID: "dune", Title: "Dune 4K", Path: dup4k, Size: 40 * kib, Width: 3840, Height: 2160, AddedAt: now.Add(-50 * 24 * time.Hour), SiblingCount: 2},
				{FileID: "d1080", ItemID: "dune", Title: "Dune 1080p", Path: dup1080, Size: 20 * kib, Width: 1920, Height: 1080, AddedAt: now.Add(-50 * 24 * time.Hour), SiblingCount: 2},
				{FileID: "w1", ItemID: "watched1", Title: "Watched Film", Path: watchedVid, Size: 20 * kib, AddedAt: now.Add(-40 * 24 * time.Hour), Watched: true, LastWatchedAt: timePtr(now.Add(-15 * 24 * time.Hour))},
				{FileID: "uold", ItemID: "uold", Title: "Old Unwatched", Path: unwatchedOld, Size: 50 * kib, AddedAt: now.Add(-60 * 24 * time.Hour), Watched: false},
				{FileID: "unew", ItemID: "unew", Title: "New Unwatched", Path: unwatchedNew, Size: 50 * kib, AddedAt: now.Add(-5 * 24 * time.Hour), Watched: false},
			},
		}

		const devID uint64 = 505
		g := NewSpaceGuard(mgr, nil, brush, media)
		g.SetNowFunc(func() time.Time { return now })
		g.SetFileLinkFunc(fixedFileLinkWithDev(devID))
		g.SetStatFSFunc(func(path string) (FSUsage, error) {
			return FSUsage{TotalBytes: 1000 * kib, UsedBytes: 970 * kib, FreeBytes: 30 * kib, UsedPercent: 97.0, DeviceID: devID}, nil
		})

		paths := map[string]string{
			"movies":       movies,
			"qExpired":     qExpired,
			"qRunDir":      filepath.Join(movies, ".ai-organize-quarantine", "run-old"),
			"bakOld":       bakOld,
			"bakMid":       bakMid,
			"bakNew":       bakNew,
			"dup4k":        dup4k,
			"dup1080":      dup1080,
			"watchedDir":   watchedDir,
			"watchedVid":   watchedVid,
			"watchedSrt":   watchedSrt,
			"watchedNfo":   watchedNfo,
			"unwatchedOld": unwatchedOld,
			"unwatchedNew": unwatchedNew,
		}
		return g, brush, media, paths
	}

	t.Run("tiers 1 to 4 in strict order and tier 5 off by default", func(t *testing.T) {
		// Target 80% -> bytesNeeded = 170 KiB (more than Tiers 1-4 total ~103 KiB).
		g, _, _, p := setupScenario(t, false, 80)
		rep, err := g.RunCheck(context.Background(), "auto", false)
		if err != nil {
			t.Fatalf("RunCheck: %v", err)
		}

		// Verify strict monotonic tier ordering across recorded items: 1 -> 2 -> 3 -> 4.
		lastTier := 0
		seenTiers := map[int]bool{}
		for _, it := range rep.Items {
			if it.Tier < lastTier {
				t.Fatalf("tier order violated: saw tier %d after tier %d (items=%+v)", it.Tier, lastTier, rep.Items)
			}
			lastTier = it.Tier
			seenTiers[it.Tier] = true
		}
		for _, wantTier := range []int{1, 2, 3, 4} {
			if !seenTiers[wantTier] {
				t.Fatalf("expected tier %d to run, seen=%v", wantTier, seenTiers)
			}
		}
		if seenTiers[5] {
			t.Fatalf("tier 5 must NOT run when CleanOldUnwatchedMedia is false")
		}

		// Tier 1 checks: quarantine deleted + empty run dir pruned; oldest backup deleted, newest 2 kept.
		mustNotExist(t, p["qExpired"])
		mustNotExist(t, p["qRunDir"])
		mustNotExist(t, p["bakOld"])
		mustExist(t, p["bakMid"])
		mustExist(t, p["bakNew"])

		// Tier 3 checks: 4K keeper kept, 1080p duplicate removed.
		mustExist(t, p["dup4k"])
		mustNotExist(t, p["dup1080"])

		// Tier 4 checks: watched video + sidecars + empty leaf dir removed, library root preserved!
		mustNotExist(t, p["watchedVid"])
		mustNotExist(t, p["watchedSrt"])
		mustNotExist(t, p["watchedNfo"])
		mustNotExist(t, p["watchedDir"])
		mustExist(t, p["movies"])

		// Tier 5 checks: unwatched files completely untouched!
		mustExist(t, p["unwatchedOld"])
		mustExist(t, p["unwatchedNew"])
	})

	t.Run("tier 5 runs only when opted-in and respects MinUnwatchedAgeDays", func(t *testing.T) {
		g, _, _, p := setupScenario(t, true, 80)
		rep, err := g.RunCheck(context.Background(), "auto", false)
		if err != nil {
			t.Fatalf("RunCheck: %v", err)
		}
		mustNotExist(t, p["unwatchedOld"])
		mustExist(t, p["unwatchedNew"]) // only 5 days old < MinUnwatchedAgeDays (30)

		seenTier5 := false
		for _, it := range rep.Items {
			if it.Tier == 5 && it.Category == "unwatched" && it.Deleted {
				seenTier5 = true
			}
		}
		if !seenTier5 {
			t.Fatalf("expected tier 5 deletion item, got %+v", rep.Items)
		}
	})

	t.Run("early stop inside tier 1 skips later tiers", func(t *testing.T) {
		// Target 95.5% -> bytesNeeded = 15 KiB; transcode (10 KiB) + artwork (10 KiB) = 20 KiB >= 15 KiB!
		g, brush, media, p := setupScenario(t, true, 95.5)
		rep, err := g.RunCheck(context.Background(), "auto", false)
		if err != nil {
			t.Fatalf("RunCheck: %v", err)
		}
		if brush.CallCount() != 0 {
			t.Fatalf("expected Tier 2 brush evictor NOT called after Tier 1 met target, calls=%d", brush.CallCount())
		}
		if media.listCalls != 0 {
			t.Fatalf("expected Tiers 3-5 ListEvictionCandidates NOT called, calls=%d", media.listCalls)
		}
		mustExist(t, p["qExpired"])
		mustExist(t, p["dup1080"])
		mustExist(t, p["watchedVid"])
		if rep.TotalFreedBytes != 20*1024 {
			t.Fatalf("TotalFreedBytes = %d, want %d", rep.TotalFreedBytes, 20*1024)
		}
	})
}

func TestDryRun_NeverDeletesRealFilesAndDoesNotTripCircuit(t *testing.T) {
	base := t.TempDir()
	dataDir := filepath.Join(base, "data")
	movies := filepath.Join(base, "movies")
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	const kib = 1024

	qFile := filepath.Join(movies, ".ai-organize-quarantine", "r1", "old.mkv")
	watchedVid := filepath.Join(movies, "Film", "film.mkv")
	watchedSrt := filepath.Join(movies, "Film", "film.zh.srt")
	bak1 := filepath.Join(dataDir, "backups", "r1", "velabox.db")
	bak2 := filepath.Join(dataDir, "backups", "r2", "velabox.db")
	writeSizedFile(t, qFile, 15*kib, now.Add(-30*24*time.Hour))
	writeSizedFile(t, watchedVid, 40*kib, now.Add(-30*24*time.Hour))
	writeSizedFile(t, watchedSrt, 2*kib, now.Add(-30*24*time.Hour))
	writeSizedFile(t, bak1, 10*kib, now.Add(-20*24*time.Hour))
	writeSizedFile(t, bak2, 10*kib, now.Add(-1*24*time.Hour))

	mgr := newTestConfigManager(t, func(c *config.Config) {
		c.Server.DataDir = dataDir
		c.Organizer.MoviePath = movies
		c.Organizer.BackupRetainCount = 1
		c.StorageGuard.Enabled = true
		c.StorageGuard.WatchPaths = []string{base}
		c.StorageGuard.TriggerPercent = 96
		c.StorageGuard.TargetPercent = 85
		c.StorageGuard.CleanCaches = true
		c.StorageGuard.CleanQuarantine = true
		c.StorageGuard.CleanWatchedMedia = true
		c.StorageGuard.MinWatchedAgeDays = 7
	})

	media := &mockMediaEvictor{
		candidates: []MediaEvictionCandidate{
			{FileID: "w", ItemID: "iw", Title: "Film", Path: watchedVid, Size: 40 * kib, Watched: true, LastWatchedAt: timePtr(now.Add(-20 * 24 * time.Hour))},
		},
	}

	const devID uint64 = 606
	g := NewSpaceGuard(mgr, nil, nil, media)
	g.SetNowFunc(func() time.Time { return now })
	g.SetFileLinkFunc(fixedFileLinkWithDev(devID))
	g.SetStatFSFunc(func(path string) (FSUsage, error) {
		return FSUsage{TotalBytes: 1000 * kib, UsedBytes: 970 * kib, FreeBytes: 30 * kib, UsedPercent: 97.0, DeviceID: devID}, nil
	})

	rep, err := g.RunCheck(context.Background(), "dry_run", true)
	if err != nil {
		t.Fatalf("RunCheck dry_run: %v", err)
	}
	if !rep.DryRun {
		t.Fatalf("expected report.DryRun = true")
	}
	if rep.DeletedCount != 0 {
		t.Fatalf("dry-run must report DeletedCount=0, got %d", rep.DeletedCount)
	}
	if rep.TotalFreedBytes != (15+10+40+2)*kib {
		t.Fatalf("dry-run projected TotalFreedBytes = %d, want %d", rep.TotalFreedBytes, (15+10+40+2)*kib)
	}
	if rep.CircuitTriggered {
		t.Fatalf("dry-run must NOT trigger circuit breaker")
	}
	if g.IsMountCircuitOpen(movies) {
		t.Fatalf("dry-run must NOT open circuit breaker")
	}

	for _, it := range rep.Items {
		if it.Deleted || it.Action != "would_delete" {
			t.Fatalf("expected would_delete with Deleted=false in dry-run, got %+v", it)
		}
	}

	// Verify ZERO real files were removed and RemoveEvictedMediaFile was never called.
	mustExist(t, qFile)
	mustExist(t, watchedVid)
	mustExist(t, watchedSrt)
	mustExist(t, bak1)
	mustExist(t, bak2)
	if len(media.removedPaths) != 0 {
		t.Fatalf("dry-run must not call RemoveEvictedMediaFile, got %v", media.removedPaths)
	}
}

func TestCircuitBreaker_OpensWhenStillOver96_AndClearsAtOrBelow96(t *testing.T) {
	base := t.TempDir()
	movies := filepath.Join(base, "movies")
	if err := os.MkdirAll(movies, 0o755); err != nil {
		t.Fatal(err)
	}

	mgr := newTestConfigManager(t, func(c *config.Config) {
		c.Server.DataDir = filepath.Join(base, "data")
		c.Organizer.MoviePath = movies
		c.StorageGuard.Enabled = true
		c.StorageGuard.WatchPaths = []string{movies}
		c.StorageGuard.TriggerPercent = 96
		c.StorageGuard.TargetPercent = 90
	})

	const devID uint64 = 808
	var mu sync.Mutex
	usage := FSUsage{TotalBytes: 1000, UsedBytes: 975, FreeBytes: 25, UsedPercent: 97.5, DeviceID: devID}

	g := NewSpaceGuard(mgr, nil, nil, nil)
	g.SetStatFSFunc(func(path string) (FSUsage, error) {
		mu.Lock()
		defer mu.Unlock()
		return usage, nil
	})

	if g.IsMountCircuitOpen(movies) {
		t.Fatalf("circuit should start closed")
	}

	// 1. Nothing to delete, mount remains 97.5% > 96% -> circuit MUST open.
	rep, err := g.RunCheck(context.Background(), "auto", false)
	if err != nil {
		t.Fatalf("RunCheck: %v", err)
	}
	if !rep.CircuitTriggered {
		t.Fatalf("expected CircuitTriggered=true when mount remains >96%%")
	}
	if !g.IsMountCircuitOpen(movies) {
		t.Fatalf("expected IsMountCircuitOpen(%s) == true", movies)
	}
	// Non-existent target file path inside the mount should also report circuit open!
	futureTarget := filepath.Join(movies, "Upcoming (2026)", "Upcoming.mkv")
	if !g.IsMountCircuitOpen(futureTarget) {
		t.Fatalf("expected IsMountCircuitOpen for non-existent target inside mount to return true")
	}
	st := g.Status(context.Background())
	if !st.AnyCircuitOpen || len(st.Mounts) != 1 || !st.Mounts[0].CircuitOpen {
		t.Fatalf("expected Status().AnyCircuitOpen == true, got %+v", st)
	}

	// 2. Usage drops to 96.0% (<= TriggerPercent) -> circuit MUST clear!
	mu.Lock()
	usage = FSUsage{TotalBytes: 1000, UsedBytes: 960, FreeBytes: 40, UsedPercent: 96.0, DeviceID: devID}
	mu.Unlock()

	rep2, err := g.RunCheck(context.Background(), "auto", false)
	if err != nil {
		t.Fatalf("RunCheck after recovery: %v", err)
	}
	if rep2.CircuitTriggered {
		t.Fatalf("expected CircuitTriggered=false after dropping to 96.0%%")
	}
	if g.IsMountCircuitOpen(movies) {
		t.Fatalf("expected circuit cleared once usage dropped <=96%%")
	}
	st2 := g.Status(context.Background())
	if st2.AnyCircuitOpen {
		t.Fatalf("expected Status().AnyCircuitOpen == false after recovery, got %+v", st2)
	}
}

func TestPathContainmentGuard_NeverDeletesOutsideManagedRoots(t *testing.T) {
	managed := t.TempDir()
	outside := t.TempDir()
	movies := filepath.Join(managed, "movies")
	if err := os.MkdirAll(movies, 0o755); err != nil {
		t.Fatal(err)
	}

	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	const kib = 1024

	outsideFile := filepath.Join(outside, "precious.mkv")
	writeSizedFile(t, outsideFile, 50*kib, now.Add(-60*24*time.Hour))

	// Symlink directory inside movies pointing to outside directory.
	escapeLink := filepath.Join(movies, "escape")
	if err := os.Symlink(outside, escapeLink); err != nil {
		t.Fatalf("os.Symlink: %v", err)
	}
	escapedPath := filepath.Join(escapeLink, "precious.mkv")

	mgr := newTestConfigManager(t, func(c *config.Config) {
		c.Server.DataDir = filepath.Join(managed, "data")
		c.Organizer.MoviePath = movies
		c.StorageGuard.Enabled = true
		c.StorageGuard.WatchPaths = []string{movies}
		c.StorageGuard.TriggerPercent = 96
		c.StorageGuard.TargetPercent = 80
		c.StorageGuard.CleanWatchedMedia = true
		c.StorageGuard.MinWatchedAgeDays = 7
	})

	old := now.Add(-30 * 24 * time.Hour)
	media := &mockMediaEvictor{
		candidates: []MediaEvictionCandidate{
			{FileID: "o1", ItemID: "io1", Title: "Outside", Path: outsideFile, Size: 50 * kib, Watched: true, LastWatchedAt: timePtr(old)},
			{FileID: "o2", ItemID: "io2", Title: "EscapedSymlink", Path: escapedPath, Size: 50 * kib, Watched: true, LastWatchedAt: timePtr(old)},
		},
	}

	const devID uint64 = 909
	g := NewSpaceGuard(mgr, nil, nil, media)
	g.SetNowFunc(func() time.Time { return now })
	g.SetFileLinkFunc(fixedFileLinkWithDev(devID))
	g.SetStatFSFunc(func(path string) (FSUsage, error) {
		return FSUsage{TotalBytes: 1000 * kib, UsedBytes: 980 * kib, FreeBytes: 20 * kib, UsedPercent: 98.0, DeviceID: devID}, nil
	})

	rep, err := g.RunCheck(context.Background(), "auto", false)
	if err != nil {
		t.Fatalf("RunCheck: %v", err)
	}
	mustExist(t, outsideFile)
	if rep.DeletedCount != 0 {
		t.Fatalf("outside files must NEVER be deleted, got DeletedCount=%d items=%+v", rep.DeletedCount, rep.Items)
	}
}

func TestConcurrencyGuard_ErrAlreadyRunning(t *testing.T) {
	base := t.TempDir()
	movies := filepath.Join(base, "movies")
	if err := os.MkdirAll(movies, 0o755); err != nil {
		t.Fatal(err)
	}

	mgr := newTestConfigManager(t, func(c *config.Config) {
		c.Server.DataDir = filepath.Join(base, "data")
		c.Organizer.MoviePath = movies
		c.StorageGuard.Enabled = true
		c.StorageGuard.WatchPaths = []string{movies}
		c.StorageGuard.TriggerPercent = 96
		c.StorageGuard.TargetPercent = 90
		c.StorageGuard.CleanBrushTorrents = true
	})

	entered := make(chan struct{})
	release := make(chan struct{})
	brush := &mockBrushEvictor{
		evictFn: func(ctx context.Context, mountDev uint64, targetBytes int64, dryRun bool) ([]model.DiskCleanupItem, int64, error) {
			close(entered)
			<-release
			return nil, 0, nil
		},
	}

	const devID uint64 = 1111
	g := NewSpaceGuard(mgr, nil, brush, nil)
	g.SetStatFSFunc(func(path string) (FSUsage, error) {
		return FSUsage{TotalBytes: 1000, UsedBytes: 970, FreeBytes: 30, UsedPercent: 97.0, DeviceID: devID}, nil
	})

	done := make(chan error, 1)
	go func() {
		_, err := g.RunCheck(context.Background(), "auto", false)
		done <- err
	}()

	<-entered
	if !g.IsRunning() {
		t.Fatalf("expected IsRunning() == true while cleanup is in flight")
	}

	if _, err := g.RunCheck(context.Background(), "manual", false); !errors.Is(err, ErrAlreadyRunning) {
		t.Fatalf("expected ErrAlreadyRunning for overlapping run, got %v", err)
	}

	close(release)
	if err := <-done; err != nil {
		t.Fatalf("first RunCheck failed: %v", err)
	}
	if g.IsRunning() {
		t.Fatalf("expected IsRunning() == false after cleanup finishes")
	}
}

func TestQuarantineLegacyDirAndCriticalRecentFallback(t *testing.T) {
	base := t.TempDir()
	movies := filepath.Join(base, "movies")
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	const kib = 1024

	// Expired file in legacy .nastools-quarantine (20 KiB) + recent file in .ai-organize-quarantine (25 KiB)
	// + newer recent file (25 KiB). Target needs 40 KiB -> deletes expired (20) + older recent (25) = 45 >= 40, keeps newest recent!
	legacyOld := filepath.Join(movies, ".nastools-quarantine", "run-legacy", "a.mkv")
	recentOlder := filepath.Join(movies, ".ai-organize-quarantine", "run-recent-1", "b.mkv")
	recentNewer := filepath.Join(movies, ".ai-organize-quarantine", "run-recent-2", "c.mkv")
	writeSizedFile(t, legacyOld, 20*kib, now.Add(-15*24*time.Hour))
	writeSizedFile(t, recentOlder, 25*kib, now.Add(-3*24*time.Hour))
	writeSizedFile(t, recentNewer, 25*kib, now.Add(-1*24*time.Hour))

	mgr := newTestConfigManager(t, func(c *config.Config) {
		c.Server.DataDir = filepath.Join(base, "data")
		c.Organizer.MoviePath = movies
		c.StorageGuard.Enabled = true
		c.StorageGuard.WatchPaths = []string{movies}
		c.StorageGuard.TriggerPercent = 96
		c.StorageGuard.TargetPercent = 93 // 97 - 93 = 40 KiB needed on 1000 KiB disk
		c.StorageGuard.CleanQuarantine = true
		c.StorageGuard.QuarantineRetainDays = 7
	})

	const devID uint64 = 1212
	g := NewSpaceGuard(mgr, nil, nil, nil)
	g.SetNowFunc(func() time.Time { return now })
	g.SetFileLinkFunc(fixedFileLinkWithDev(devID))
	g.SetStatFSFunc(func(path string) (FSUsage, error) {
		return FSUsage{TotalBytes: 1000 * kib, UsedBytes: 970 * kib, FreeBytes: 30 * kib, UsedPercent: 97.0, DeviceID: devID}, nil
	})

	rep, err := g.RunCheck(context.Background(), "auto", false)
	if err != nil {
		t.Fatalf("RunCheck: %v", err)
	}
	mustNotExist(t, legacyOld)
	mustNotExist(t, filepath.Dir(legacyOld)) // empty run subdir pruned
	mustNotExist(t, recentOlder)
	mustNotExist(t, filepath.Dir(recentOlder))
	mustExist(t, recentNewer)
	mustExist(t, filepath.Join(movies, ".nastools-quarantine"))    // quarantine root preserved
	mustExist(t, filepath.Join(movies, ".ai-organize-quarantine")) // quarantine root preserved
	if rep.TotalFreedBytes != 45*kib {
		t.Fatalf("TotalFreedBytes = %d, want %d", rep.TotalFreedBytes, 45*kib)
	}
}

func TestStorePersistenceAndListLogs(t *testing.T) {
	base := t.TempDir()
	movies := filepath.Join(base, "movies")
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	const kib = 1024

	qFile := filepath.Join(movies, ".ai-organize-quarantine", "r1", "old.mkv")
	writeSizedFile(t, qFile, 70*kib, now.Add(-20*24*time.Hour))

	mgr := newTestConfigManager(t, func(c *config.Config) {
		c.Server.DataDir = filepath.Join(base, "data")
		c.Organizer.MoviePath = movies
		c.StorageGuard.Enabled = true
		c.StorageGuard.WatchPaths = []string{movies}
		c.StorageGuard.TriggerPercent = 96
		c.StorageGuard.TargetPercent = 90
		c.StorageGuard.CleanQuarantine = true
	})

	st := &memCleanupStore{}
	const devID uint64 = 1313
	g := NewSpaceGuard(mgr, st, nil, nil)
	g.SetNowFunc(func() time.Time { return now })
	g.SetFileLinkFunc(fixedFileLinkWithDev(devID))
	g.SetStatFSFunc(func(path string) (FSUsage, error) {
		if _, err := os.Stat(qFile); err == nil {
			return FSUsage{TotalBytes: 1000 * kib, UsedBytes: 970 * kib, FreeBytes: 30 * kib, UsedPercent: 97.0, DeviceID: devID}, nil
		}
		return FSUsage{TotalBytes: 1000 * kib, UsedBytes: 900 * kib, FreeBytes: 100 * kib, UsedPercent: 90.0, DeviceID: devID}, nil
	})

	rep, err := g.RunCheck(context.Background(), "auto", false)
	if err != nil {
		t.Fatalf("RunCheck: %v", err)
	}
	if rep.TotalFreedBytes != 70*kib {
		t.Fatalf("TotalFreedBytes = %d, want %d", rep.TotalFreedBytes, 70*kib)
	}

	// Simulate restart with fresh SpaceGuard reading from the same CleanupStore.
	g2 := NewSpaceGuard(mgr, st, nil, nil)
	g2.SetStatFSFunc(func(path string) (FSUsage, error) {
		return FSUsage{TotalBytes: 1000 * kib, UsedBytes: 900 * kib, FreeBytes: 100 * kib, UsedPercent: 90.0, DeviceID: devID}, nil
	})

	logs, err := g2.ListLogs(10)
	if err != nil {
		t.Fatalf("ListLogs: %v", err)
	}
	if len(logs) != 1 || logs[0].ID != rep.ID {
		t.Fatalf("expected 1 persisted log with ID %q, got %+v", rep.ID, logs)
	}

	status := g2.Status(context.Background())
	if status.LastReport == nil || status.LastReport.ID != rep.ID {
		t.Fatalf("expected LastReport loaded from store, got %+v", status.LastReport)
	}
	if status.TotalFreedAllTime != 70*kib {
		t.Fatalf("TotalFreedAllTime = %d, want %d", status.TotalFreedAllTime, 70*kib)
	}

	// Repeated Status() calls must use cached DB state without hitting SQLite again.
	st.mu.Lock()
	listAfterFirst := st.listCalls
	totalAfterFirst := st.totalCalls
	st.mu.Unlock()

	for i := 0; i < 5; i++ {
		s2 := g2.Status(context.Background())
		if s2.LastReport == nil || s2.LastReport.ID != rep.ID || s2.TotalFreedAllTime != 70*kib {
			t.Fatalf("cached Status() mismatch on poll %d: %+v", i, s2)
		}
	}
	st.mu.Lock()
	if st.listCalls != listAfterFirst || st.totalCalls != totalAfterFirst {
		t.Fatalf("expected cached Status() to avoid extra DB queries; list=%d->%d total=%d->%d",
			listAfterFirst, st.listCalls, totalAfterFirst, st.totalCalls)
	}
	st.mu.Unlock()
}

func TestGlobalDryRunCannotBeBypassedAndWouldDeleteCount(t *testing.T) {
	base := t.TempDir()
	movies := filepath.Join(base, "movies")
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	const kib = 1024

	f1 := filepath.Join(movies, "A", "a.mkv")
	f2 := filepath.Join(movies, "B", "b.mkv")
	writeSizedFile(t, f1, 40*kib, now.Add(-40*24*time.Hour))
	writeSizedFile(t, f2, 40*kib, now.Add(-30*24*time.Hour))

	mgr := newTestConfigManager(t, func(c *config.Config) {
		c.Server.DataDir = filepath.Join(base, "data")
		c.Organizer.MoviePath = movies
		c.StorageGuard.Enabled = true
		c.StorageGuard.DryRun = true // global dry-run enabled!
		c.StorageGuard.WatchPaths = []string{movies}
		c.StorageGuard.TriggerPercent = 96
		c.StorageGuard.TargetPercent = 85
		c.StorageGuard.CleanWatchedMedia = true
		c.StorageGuard.MinWatchedAgeDays = 7
	})

	media := &mockMediaEvictor{
		candidates: []MediaEvictionCandidate{
			{FileID: "1", ItemID: "i1", Title: "A", Path: f1, Size: 40 * kib, Watched: true, LastWatchedAt: timePtr(now.Add(-20 * 24 * time.Hour))},
			{FileID: "2", ItemID: "i2", Title: "B", Path: f2, Size: 40 * kib, Watched: true, LastWatchedAt: timePtr(now.Add(-15 * 24 * time.Hour))},
		},
	}

	const devID uint64 = 1414
	g := NewSpaceGuard(mgr, nil, nil, media)
	g.SetNowFunc(func() time.Time { return now })
	g.SetFileLinkFunc(fixedFileLinkWithDev(devID))
	g.SetStatFSFunc(func(path string) (FSUsage, error) {
		return FSUsage{TotalBytes: 1000 * kib, UsedBytes: 970 * kib, FreeBytes: 30 * kib, UsedPercent: 97.0, DeviceID: devID}, nil
	})

	// Explicitly pass dryRun=false, forceRun=true — global DryRun MUST override!
	rep, err := g.RunCleanup(context.Background(), "manual", false, true)
	if err != nil {
		t.Fatalf("RunCleanup: %v", err)
	}
	if !rep.DryRun {
		t.Fatalf("global StorageGuard.DryRun must force report.DryRun=true even when caller passes dryRun=false")
	}
	if rep.DeletedCount != 0 {
		t.Fatalf("expected DeletedCount=0 under global DryRun, got %d", rep.DeletedCount)
	}
	if rep.WouldDeleteCount != 2 {
		t.Fatalf("expected WouldDeleteCount=2, got %d (items=%+v)", rep.WouldDeleteCount, rep.Items)
	}
	if rep.CircuitTriggered || g.IsMountCircuitOpen(movies) {
		t.Fatalf("enforced global DryRun must not trigger circuit breaker")
	}
	mustExist(t, f1)
	mustExist(t, f2)
}

func TestInWatchlistProtection(t *testing.T) {
	base := t.TempDir()
	movies := filepath.Join(base, "movies")
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	const kib = 1024

	pWatch := filepath.Join(movies, "WatchlistFilm", "watchlist.mkv")
	pPlain := filepath.Join(movies, "PlainFilm", "plain.mkv")
	writeSizedFile(t, pWatch, 40*kib, now.Add(-60*24*time.Hour))
	writeSizedFile(t, pPlain, 40*kib, now.Add(-50*24*time.Hour))

	mgr := newTestConfigManager(t, func(c *config.Config) {
		c.Server.DataDir = filepath.Join(base, "data")
		c.Organizer.MoviePath = movies
		c.StorageGuard.Enabled = true
		c.StorageGuard.WatchPaths = []string{movies}
		c.StorageGuard.TriggerPercent = 96
		c.StorageGuard.TargetPercent = 80
		c.StorageGuard.ProtectFavorites = true
		c.StorageGuard.CleanWatchedMedia = true
		c.StorageGuard.MinWatchedAgeDays = 7
	})

	old := now.Add(-30 * 24 * time.Hour)
	media := &mockMediaEvictor{
		candidates: []MediaEvictionCandidate{
			{FileID: "w1", ItemID: "iw1", Title: "WatchlistFilm", Path: pWatch, Size: 40 * kib, Watched: true, LastWatchedAt: timePtr(old), InWatchlist: true},
			{FileID: "p1", ItemID: "ip1", Title: "PlainFilm", Path: pPlain, Size: 40 * kib, Watched: true, LastWatchedAt: timePtr(old)},
		},
	}

	const devID uint64 = 1515
	g := NewSpaceGuard(mgr, nil, nil, media)
	g.SetNowFunc(func() time.Time { return now })
	g.SetFileLinkFunc(fixedFileLinkWithDev(devID))
	g.SetStatFSFunc(func(path string) (FSUsage, error) {
		return FSUsage{TotalBytes: 1000 * kib, UsedBytes: 980 * kib, FreeBytes: 20 * kib, UsedPercent: 98.0, DeviceID: devID}, nil
	})

	rep, err := g.RunCheck(context.Background(), "auto", false)
	if err != nil {
		t.Fatalf("RunCheck: %v", err)
	}
	mustExist(t, pWatch)
	mustNotExist(t, pPlain)

	foundWatchSkip := false
	for _, it := range rep.Items {
		if it.Path == cleanAbsPath(pWatch) {
			foundWatchSkip = true
			if it.Action != "skipped_protected" || it.Reason != "in_watchlist" || it.Deleted {
				t.Fatalf("unexpected watchlist skip item: %+v", it)
			}
		}
	}
	if !foundWatchSkip {
		t.Fatalf("expected skipped_protected/in_watchlist for %s, got %+v", pWatch, rep.Items)
	}
}

func TestWatchPathsNeverWidenDeletionOrQuarantineContainment(t *testing.T) {
	base := t.TempDir()
	movies := filepath.Join(base, "movies")
	watchOnly := filepath.Join(base, "watch-only-root")
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	const kib = 1024

	// Put BOTH a media file and an expired quarantine file inside watchOnly (NOT in Organizer/Media roots).
	watchOnlyMedia := filepath.Join(watchOnly, "private", "personal.mkv")
	watchOnlyQuarantine := filepath.Join(watchOnly, ".ai-organize-quarantine", "r1", "personal-q.mkv")
	writeSizedFile(t, watchOnlyMedia, 50*kib, now.Add(-60*24*time.Hour))
	writeSizedFile(t, watchOnlyQuarantine, 50*kib, now.Add(-60*24*time.Hour))
	if err := os.MkdirAll(movies, 0o755); err != nil {
		t.Fatal(err)
	}

	mgr := newTestConfigManager(t, func(c *config.Config) {
		c.Server.DataDir = filepath.Join(base, "data")
		c.Organizer.MoviePath = movies
		c.StorageGuard.Enabled = true
		c.StorageGuard.WatchPaths = []string{watchOnly}
		c.StorageGuard.TriggerPercent = 96
		c.StorageGuard.TargetPercent = 80
		c.StorageGuard.CleanQuarantine = true
		c.StorageGuard.CleanWatchedMedia = true
		c.StorageGuard.MinWatchedAgeDays = 7
	})

	media := &mockMediaEvictor{
		candidates: []MediaEvictionCandidate{
			{FileID: "wo", ItemID: "iwo", Title: "Personal", Path: watchOnlyMedia, Size: 50 * kib, Watched: true, LastWatchedAt: timePtr(now.Add(-30 * 24 * time.Hour))},
		},
	}

	const devID uint64 = 1616
	g := NewSpaceGuard(mgr, nil, nil, media)
	g.SetNowFunc(func() time.Time { return now })
	g.SetFileLinkFunc(fixedFileLinkWithDev(devID))
	g.SetStatFSFunc(func(path string) (FSUsage, error) {
		return FSUsage{TotalBytes: 1000 * kib, UsedBytes: 980 * kib, FreeBytes: 20 * kib, UsedPercent: 98.0, DeviceID: devID}, nil
	})

	rep, err := g.RunCheck(context.Background(), "auto", false)
	if err != nil {
		t.Fatalf("RunCheck: %v", err)
	}
	mustExist(t, watchOnlyMedia)
	mustExist(t, watchOnlyQuarantine)
	if rep.DeletedCount != 0 {
		t.Fatalf("WatchPaths must never allow deletion outside managed roots, got DeletedCount=%d items=%+v", rep.DeletedCount, rep.Items)
	}
}

func TestSidecarPreservesSurvivingSiblingWithLongerStem(t *testing.T) {
	base := t.TempDir()
	movies := filepath.Join(base, "movies")
	duneDir := filepath.Join(movies, "Dune (2021)")
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	const kib = 1024

	sdVideo := filepath.Join(duneDir, "Dune (2021).mkv")
	sdSrt := filepath.Join(duneDir, "Dune (2021).zh.srt")
	sdNfo := filepath.Join(duneDir, "Dune (2021).nfo")
	uhdVideo := filepath.Join(duneDir, "Dune (2021)-4K.mkv")
	uhdSrt := filepath.Join(duneDir, "Dune (2021)-4K.zh.srt")

	writeSizedFile(t, sdVideo, 20*kib, now.Add(-40*24*time.Hour))
	writeSizedFile(t, sdSrt, 2*kib, now.Add(-40*24*time.Hour))
	writeSizedFile(t, sdNfo, 1*kib, now.Add(-40*24*time.Hour))
	writeSizedFile(t, uhdVideo, 80*kib, now.Add(-40*24*time.Hour))
	writeSizedFile(t, uhdSrt, 3*kib, now.Add(-40*24*time.Hour))

	mgr := newTestConfigManager(t, func(c *config.Config) {
		c.Server.DataDir = filepath.Join(base, "data")
		c.Organizer.MoviePath = movies
		c.StorageGuard.Enabled = true
		c.StorageGuard.WatchPaths = []string{movies}
		c.StorageGuard.TriggerPercent = 96
		c.StorageGuard.TargetPercent = 90
		c.StorageGuard.CleanDuplicateVersions = true
		c.StorageGuard.CleanWatchedMedia = false
	})

	media := &mockMediaEvictor{
		candidates: []MediaEvictionCandidate{
			{FileID: "uhd", ItemID: "dune", Title: "Dune 4K", Path: uhdVideo, Size: 80 * kib, Width: 3840, Height: 2160, SiblingCount: 2},
			{FileID: "sd", ItemID: "dune", Title: "Dune SD", Path: sdVideo, Size: 20 * kib, Width: 1920, Height: 1080, SiblingCount: 2},
		},
	}

	const devID uint64 = 1717
	g := NewSpaceGuard(mgr, nil, nil, media)
	g.SetNowFunc(func() time.Time { return now })
	g.SetFileLinkFunc(fixedFileLinkWithDev(devID))
	g.SetStatFSFunc(func(path string) (FSUsage, error) {
		return FSUsage{TotalBytes: 1000 * kib, UsedBytes: 970 * kib, FreeBytes: 30 * kib, UsedPercent: 97.0, DeviceID: devID}, nil
	})

	rep, err := g.RunCheck(context.Background(), "auto", false)
	if err != nil {
		t.Fatalf("RunCheck: %v", err)
	}
	if rep.DeletedCount != 1 {
		t.Fatalf("expected 1 evicted duplicate, got %d (%+v)", rep.DeletedCount, rep.Items)
	}
	mustNotExist(t, sdVideo)
	mustNotExist(t, sdSrt)
	mustNotExist(t, sdNfo)
	mustExist(t, uhdVideo)
	mustExist(t, uhdSrt) // MUST survive because Dune (2021)-4K.mkv has a longer matching stem!
}

func TestForceRunAndMultiMountIsolationAndCacheDeviceResolution(t *testing.T) {
	base := t.TempDir()
	diskA := filepath.Join(base, "diskA")
	diskB := filepath.Join(base, "diskB")
	dataDir := filepath.Join(diskA, "data")
	transcodeDir := filepath.Join(dataDir, "media_cache", "transcode")
	artworkDir := filepath.Join(dataDir, "media_cache", "artwork")
	moviesA := filepath.Join(diskA, "movies")
	tvB := filepath.Join(diskB, "tv")
	for _, d := range []string{transcodeDir, artworkDir, moviesA, tvB} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}

	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	const kib = 1024

	watchedA := filepath.Join(moviesA, "MovieA", "a.mkv")
	watchedB := filepath.Join(tvB, "ShowB", "b.mkv")
	qExpiredB := filepath.Join(tvB, ".ai-organize-quarantine", "r1", "old-b.mkv")
	writeSizedFile(t, watchedA, 50*kib, now.Add(-40*24*time.Hour))
	writeSizedFile(t, watchedB, 50*kib, now.Add(-40*24*time.Hour))
	writeSizedFile(t, qExpiredB, 15*kib, now.Add(-20*24*time.Hour))

	mgr := newTestConfigManager(t, func(c *config.Config) {
		c.Server.DataDir = dataDir
		c.Organizer.MoviePath = moviesA
		c.Organizer.TVPath = tvB
		c.Organizer.AnimePath = ""
		c.Organizer.EducationPath = ""
		c.Organizer.UnknownPath = ""
		c.Brush.DefaultSavePath = ""
		c.QBittorrent.DownloadPlan.Movie.SavePath = ""
		c.QBittorrent.DownloadPlan.TV.SavePath = ""
		c.QBittorrent.DownloadPlan.Anime.SavePath = ""
		c.QBittorrent.DownloadPlan.Brush.SavePath = ""
		c.Media.ArtworkCacheMaxMB = 400
		c.StorageGuard.Enabled = true
		c.StorageGuard.WatchPaths = []string{moviesA, tvB}
		c.StorageGuard.TriggerPercent = 96
		c.StorageGuard.TargetPercent = 90
		c.StorageGuard.CleanCaches = true
		c.StorageGuard.CleanQuarantine = true
		c.StorageGuard.QuarantineRetainDays = 7
		c.StorageGuard.CleanWatchedMedia = true
		c.StorageGuard.MinWatchedAgeDays = 7
	})

	const (
		devA         uint64 = 2001
		devB         uint64 = 2002
		devTranscode uint64 = 2003 // Separate device for transcode cache!
	)

	media := &mockMediaEvictor{
		transcodeItems: []model.DiskCleanupItem{{Path: filepath.Join(transcodeDir, "seg.ts"), SizeBytes: 10 * kib, ReclaimableBytes: 10 * kib, Action: "deleted", Deleted: true}},
		transcodeFreed: 10 * kib,
		artworkItems:   []model.DiskCleanupItem{{Path: filepath.Join(artworkDir, "p.jpg"), SizeBytes: 10 * kib, ReclaimableBytes: 10 * kib, Action: "deleted", Deleted: true}},
		artworkFreed:   10 * kib,
		candidates: []MediaEvictionCandidate{
			{FileID: "a", ItemID: "ia", Title: "MovieA", Path: watchedA, Size: 50 * kib, Watched: true, LastWatchedAt: timePtr(now.Add(-20 * 24 * time.Hour)), Dev: devA},
			{FileID: "b", ItemID: "ib", Title: "ShowB", Path: watchedB, Size: 50 * kib, Watched: true, LastWatchedAt: timePtr(now.Add(-20 * 24 * time.Hour)), Dev: devB},
		},
	}

	var diskBPercent float64 = 50.0
	g := NewSpaceGuard(mgr, nil, nil, media)
	g.SetNowFunc(func() time.Time { return now })
	g.SetFileLinkFunc(func(path string) (int64, uint64, uint64, uint64, time.Time, error) {
		size, _, ino, nlink, mtime, err := FileLinkInfo(path)
		if err != nil {
			return 0, 0, 0, 0, time.Time{}, err
		}
		if path == diskB || isPathStrictlyInside(diskB, path) {
			return size, devB, ino, nlink, mtime, nil
		}
		return size, devA, ino, nlink, mtime, nil
	})
	g.SetStatFSFunc(func(path string) (FSUsage, error) {
		if path == transcodeDir || isPathStrictlyInside(transcodeDir, path) {
			return FSUsage{TotalBytes: 1000 * kib, UsedBytes: 100 * kib, FreeBytes: 900 * kib, UsedPercent: 10.0, DeviceID: devTranscode}, nil
		}
		if path == diskB || isPathStrictlyInside(diskB, path) {
			used := int64(float64(1000*kib) * (diskBPercent / 100.0))
			return FSUsage{TotalBytes: 1000 * kib, UsedBytes: used, FreeBytes: 1000*kib - used, UsedPercent: diskBPercent, DeviceID: devB}, nil
		}
		// diskA (and artworkDir under diskA) is critical at 97%!
		return FSUsage{TotalBytes: 1000 * kib, UsedBytes: 970 * kib, FreeBytes: 30 * kib, UsedPercent: 97.0, DeviceID: devA}, nil
	})

	// 1. Auto check: ONLY diskA (97%) is critical; diskB (50%) and transcodeDir (dev 2003) MUST NOT be touched!
	rep, err := g.RunCheck(context.Background(), "auto", false)
	if err != nil {
		t.Fatalf("RunCheck: %v", err)
	}
	mustNotExist(t, watchedA)
	mustExist(t, watchedB)
	mustExist(t, qExpiredB)
	if media.transcodeCalls != 0 {
		t.Fatalf("transcode cache on separate device 2003 must not be pruned when only device 2001 is critical, calls=%d", media.transcodeCalls)
	}
	wantCriticalArtworkLimit := int64(400*1024*1024) / 4
	if media.artworkCalls != 1 || media.lastArtworkLimit != wantCriticalArtworkLimit {
		t.Fatalf("expected artwork cache pruned with critical limit %d, got calls=%d limit=%d",
			wantCriticalArtworkLimit, media.artworkCalls, media.lastArtworkLimit)
	}
	if rep.TotalFreedBytes != 60*kib {
		t.Fatalf("expected 60 KiB reclaimed on diskA (10 artwork + 50 MovieA), got %d", rep.TotalFreedBytes)
	}

	// 2. forceRun=true when diskB is healthy (50% < TargetPercent 90%):
	// Should clean expired quarantine on diskB (Tier 1 safe housekeeping) while keeping watchedB untouched!
	g.SetStatFSFunc(func(path string) (FSUsage, error) {
		if path == transcodeDir || isPathStrictlyInside(transcodeDir, path) {
			return FSUsage{TotalBytes: 1000 * kib, UsedBytes: 100 * kib, FreeBytes: 900 * kib, UsedPercent: 10.0, DeviceID: devTranscode}, nil
		}
		if path == diskB || isPathStrictlyInside(diskB, path) {
			return FSUsage{TotalBytes: 1000 * kib, UsedBytes: 500 * kib, FreeBytes: 500 * kib, UsedPercent: 50.0, DeviceID: devB}, nil
		}
		return FSUsage{TotalBytes: 1000 * kib, UsedBytes: 500 * kib, FreeBytes: 500 * kib, UsedPercent: 50.0, DeviceID: devA}, nil
	})
	repForce, err := g.RunCleanup(context.Background(), "manual", false, true)
	if err != nil {
		t.Fatalf("RunCleanup forceRun: %v", err)
	}
	mustNotExist(t, qExpiredB)
	mustExist(t, watchedB) // Tier 4 must NOT run on a 50% mount even with forceRun=true!
	wantNormalArtworkLimit := int64(400 * 1024 * 1024)
	if media.lastArtworkLimit != wantNormalArtworkLimit {
		t.Fatalf("expected non-critical forceRun artwork limit %d, got %d", wantNormalArtworkLimit, media.lastArtworkLimit)
	}
	if repForce.TotalFreedBytes != (10+15)*kib {
		t.Fatalf("expected forceRun housekeeping to free 25 KiB (10 artwork + 15 expired quarantine), got %d", repForce.TotalFreedBytes)
	}
}

func TestExt4ReservedBytesNeededAndDisabledCircuitAndPreFiltersAndStatusCap(t *testing.T) {
	// 1. ext4 5%-reserved computeBytesNeeded matches df usable semantics
	ext4Mount := model.DiskMountStatus{
		TotalBytes: 1000,
		UsedBytes:  920,
		FreeBytes:  30, // usable = 950 -> 920/950 = 96.84%
	}
	sgCfg := config.StorageGuardConfig{TriggerPercent: 96, TargetPercent: 90}
	if got := computeBytesNeeded(ext4Mount, 96.84, sgCfg, true); got != 65 {
		t.Fatalf("ext4 computeBytesNeeded = %d, want 65 (920 - 950*0.90)", got)
	}

	// 2. Disabled guard returns false for IsMountCircuitOpen & clears circuits;
	// Status() caps LastReport.Items at 100 while preserving full report in store.
	base := t.TempDir()
	movies := filepath.Join(base, "movies")
	if err := os.MkdirAll(movies, 0o755); err != nil {
		t.Fatal(err)
	}
	mgr := newTestConfigManager(t, func(c *config.Config) {
		c.Server.DataDir = filepath.Join(base, "data")
		c.Organizer.MoviePath = movies
		c.StorageGuard.Enabled = true
		c.StorageGuard.WatchPaths = []string{movies}
		c.StorageGuard.TriggerPercent = 96
		c.StorageGuard.TargetPercent = 90
	})
	st := &memCleanupStore{}
	const devID uint64 = 3001
	g := NewSpaceGuard(mgr, st, nil, nil)
	g.SetStatFSFunc(func(path string) (FSUsage, error) {
		return FSUsage{TotalBytes: 1000, UsedBytes: 980, FreeBytes: 20, UsedPercent: 98.0, DeviceID: devID}, nil
	})

	if _, err := g.RunCheck(context.Background(), "auto", false); err != nil {
		t.Fatalf("RunCheck: %v", err)
	}
	if !g.IsMountCircuitOpen(movies) {
		t.Fatalf("expected circuit open while enabled")
	}

	// Disable StorageGuard -> IsMountCircuitOpen must immediately return false!
	if _, err := mgr.Modify(func(c *config.Config) error {
		c.StorageGuard.Enabled = false
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if g.IsMountCircuitOpen(movies) {
		t.Fatalf("expected IsMountCircuitOpen == false when StorageGuard.Enabled == false")
	}
	disabledStatus := g.Status(context.Background())
	if disabledStatus.AnyCircuitOpen {
		t.Fatalf("expected AnyCircuitOpen == false when disabled")
	}

	// Verify Status() caps LastReport.Items to 100 while DB retains all 150 items.
	bigItems := make([]model.DiskCleanupItem, 150)
	for i := range bigItems {
		bigItems[i] = model.DiskCleanupItem{Tier: 1, Category: "cache", Path: fmt.Sprintf("/tmp/item-%03d", i), Action: "deleted", Deleted: true}
	}
	bigRep := &model.DiskCleanupReport{
		ID:           "sg-big",
		Trigger:      "manual",
		DeletedCount: 150,
		Items:        bigItems,
	}
	g.recordCompletedReport(bigRep, st)
	cappedStatus := g.Status(context.Background())
	if cappedStatus.LastReport == nil || len(cappedStatus.LastReport.Items) != 100 {
		t.Fatalf("expected Status().LastReport.Items capped at 100, got %d", len(cappedStatus.LastReport.Items))
	}
	logs, err := g.ListLogs(10)
	if err != nil || len(logs) == 0 || len(logs[0].Items) != 150 {
		t.Fatalf("expected full 150 items preserved in store, got err=%v len=%d", err, len(logs))
	}

	// 3. Verify Tier 3 filters SiblingCount<=1 and Tier 5 filters recent unwatched BEFORE calling fileLinkFn!
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	singletonPath := filepath.Join(movies, "Single", "single.mkv")
	recentUnwatchedPath := filepath.Join(movies, "Fresh", "fresh.mkv")
	writeSizedFile(t, singletonPath, 4096, now.Add(-2*24*time.Hour))
	writeSizedFile(t, recentUnwatchedPath, 4096, now.Add(-2*24*time.Hour))

	if _, err := mgr.Modify(func(c *config.Config) error {
		c.StorageGuard.Enabled = true
		c.StorageGuard.CleanDuplicateVersions = true
		c.StorageGuard.CleanWatchedMedia = false
		c.StorageGuard.CleanOldUnwatchedMedia = true
		c.StorageGuard.MinUnwatchedAgeDays = 30
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	mediaPre := &mockMediaEvictor{
		candidates: []MediaEvictionCandidate{
			{FileID: "s1", ItemID: "is1", Path: singletonPath, Size: 4096, AddedAt: now.Add(-2 * 24 * time.Hour), SiblingCount: 1},
			{FileID: "u1", ItemID: "iu1", Path: recentUnwatchedPath, Size: 4096, AddedAt: now.Add(-2 * 24 * time.Hour), SiblingCount: 1},
		},
	}
	var statCalls atomic.Int32
	gPre := NewSpaceGuard(mgr, nil, nil, mediaPre)
	gPre.SetNowFunc(func() time.Time { return now })
	gPre.SetStatFSFunc(func(path string) (FSUsage, error) {
		return FSUsage{TotalBytes: 1000, UsedBytes: 980, FreeBytes: 20, UsedPercent: 98.0, DeviceID: devID}, nil
	})
	gPre.SetFileLinkFunc(func(path string) (int64, uint64, uint64, uint64, time.Time, error) {
		statCalls.Add(1)
		return fixedFileLinkWithDev(devID)(path)
	})
	if _, err := gPre.RunCheck(context.Background(), "auto", false); err != nil {
		t.Fatalf("RunCheck pre-filter: %v", err)
	}
	if got := statCalls.Load(); got != 0 {
		t.Fatalf("expected 0 fileLinkFn calls for SiblingCount<=1 and recent unwatched candidates, got %d", got)
	}
}

func TestRecentQuarantineSkipsHardlinksUnderCriticalPressure(t *testing.T) {
	base := t.TempDir()
	movies := filepath.Join(base, "movies")
	downloads := filepath.Join(base, "downloads")
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	const kib = 1024

	seed := filepath.Join(downloads, "seed.mkv")
	recentHL := filepath.Join(movies, ".ai-organize-quarantine", "r-recent", "linked.mkv")
	recentNormal := filepath.Join(movies, ".ai-organize-quarantine", "r-recent", "normal.mkv")
	writeSizedFile(t, seed, 40*kib, now.Add(-2*24*time.Hour))
	if err := os.MkdirAll(filepath.Dir(recentHL), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(seed, recentHL); err != nil {
		t.Fatalf("os.Link: %v", err)
	}
	writeSizedFile(t, recentNormal, 40*kib, now.Add(-1*24*time.Hour))

	mgr := newTestConfigManager(t, func(c *config.Config) {
		c.Server.DataDir = filepath.Join(base, "data")
		c.Organizer.MoviePath = movies
		c.StorageGuard.Enabled = true
		c.StorageGuard.WatchPaths = []string{movies}
		c.StorageGuard.TriggerPercent = 96
		c.StorageGuard.TargetPercent = 90
		c.StorageGuard.CleanQuarantine = true
		c.StorageGuard.QuarantineRetainDays = 7
	})

	_, realDev, _, _, _, err := FileLinkInfo(recentHL)
	if err != nil {
		t.Fatal(err)
	}
	g := NewSpaceGuard(mgr, nil, nil, nil)
	g.SetNowFunc(func() time.Time { return now })
	g.SetStatFSFunc(func(path string) (FSUsage, error) {
		return FSUsage{TotalBytes: 1000 * kib, UsedBytes: 970 * kib, FreeBytes: 30 * kib, UsedPercent: 97.0, DeviceID: realDev}, nil
	})

	rep, err := g.RunCheck(context.Background(), "auto", false)
	if err != nil {
		t.Fatalf("RunCheck: %v", err)
	}
	mustExist(t, recentHL)
	mustNotExist(t, recentNormal)

	foundSkip := false
	for _, it := range rep.Items {
		if it.Path == cleanAbsPath(recentHL) {
			foundSkip = true
			if it.Action != "skipped_hardlink" || it.Deleted || it.Nlink != 2 {
				t.Fatalf("unexpected recent quarantine hardlink item: %+v", it)
			}
		}
	}
	if !foundSkip {
		t.Fatalf("expected skipped_hardlink for recent quarantine file, got %+v", rep.Items)
	}
}

func TestStatusReflectsDryRunConfig(t *testing.T) {
	base := t.TempDir()
	movies := filepath.Join(base, "movies")
	if err := os.MkdirAll(movies, 0o755); err != nil {
		t.Fatal(err)
	}
	mgr := newTestConfigManager(t, func(c *config.Config) {
		c.Server.DataDir = filepath.Join(base, "data")
		c.Organizer.MoviePath = movies
		c.StorageGuard.Enabled = true
		c.StorageGuard.DryRun = false
		c.StorageGuard.WatchPaths = []string{movies}
	})

	g := NewSpaceGuard(mgr, nil, nil, nil)
	g.SetStatFSFunc(func(path string) (FSUsage, error) {
		return FSUsage{TotalBytes: 1000, UsedBytes: 500, FreeBytes: 500, UsedPercent: 50.0, DeviceID: 4201}, nil
	})

	if st := g.Status(context.Background()); st.DryRun {
		t.Fatalf("expected initial Status().DryRun == false, got true")
	}

	if _, err := mgr.Modify(func(c *config.Config) error {
		c.StorageGuard.DryRun = true
		return nil
	}); err != nil {
		t.Fatalf("enable DryRun: %v", err)
	}
	if st := g.Status(context.Background()); !st.DryRun {
		t.Fatalf("expected Status().DryRun == true after config update, got false")
	}

	if _, err := mgr.Modify(func(c *config.Config) error {
		c.StorageGuard.DryRun = false
		return nil
	}); err != nil {
		t.Fatalf("disable DryRun: %v", err)
	}
	if st := g.Status(context.Background()); st.DryRun {
		t.Fatalf("expected Status().DryRun == false after disabling DryRun, got true")
	}
}

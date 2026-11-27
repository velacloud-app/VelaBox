package organizer

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"velabox/internal/config"
	"velabox/internal/model"
	"velabox/internal/qb"
	"velabox/internal/store"
)

func newRetryTestSetup(t *testing.T, transferMode string) (*Service, *store.Store, string, string, string, *time.Time) {
	t.Helper()
	root := t.TempDir()
	dataDir := filepath.Join(root, "data")
	qbRoot := filepath.Join(root, "downloads")
	tvRoot := filepath.Join(root, "media", "tv")

	cfgMgr, err := config.NewManager(filepath.Join(dataDir, "config.yaml"))
	if err != nil {
		t.Fatalf("new config manager: %v", err)
	}
	cfg := cfgMgr.Get()
	cfg.Server.DataDir = dataDir
	cfg.Emby.Enabled = false
	cfg.AI.Enabled = false
	cfg.Organizer.TVPath = tvRoot
	cfg.Organizer.MoviePath = filepath.Join(root, "media", "movies")
	cfg.Organizer.AnimePath = filepath.Join(root, "media", "anime")
	cfg.Organizer.TransferMode = transferMode
	cfg.Organizer.MinFileSizeMB = 0
	cfg.Organizer.EnableSecondaryCategory = true
	if err := cfgMgr.Update(cfg); err != nil {
		t.Fatalf("update config: %v", err)
	}

	st, err := store.Open(filepath.Join(dataDir, "velabox.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	now := time.Date(2026, 11, 27, 23, 0, 0, 0, time.UTC)
	qbProv := &mockQB{files: map[string][]model.QBTorrentFile{}}
	svc := NewService(cfgMgr, st, nil, nil, qbProv)
	svc.nowFunc = func() time.Time { return now }

	return svc, st, qbRoot, tvRoot, dataDir, &now
}

func TestSyncCompletedDownloads_PermanentConflictStopsImmediatelyAndManualRetryRecovers(t *testing.T) {
	svc, st, qbRoot, tvRoot, _, now := newRetryTestSetup(t, "copy")
	qbProv := svc.qb.(*mockQB)

	srcDir := filepath.Join(qbRoot, "Today.Is.Sunshower.2026")
	ep1 := filepath.Join(srcDir, "今天是太阳雨.2026.S01E01.1080p.mkv")
	ep2 := filepath.Join(srcDir, "今天是太阳雨.2026.S01E02.1080p.mkv")
	writeFileBytes(t, ep1, []byte("new-ep1-bytes"))
	writeFileBytes(t, ep2, []byte("new-ep2-bytes"))

	// Seed conflicting existing files at planned Emby target paths with DIFFERENT content.
	targetDir := filepath.Join(tvRoot, "国产剧", "今天是太阳雨 (2026)", "Season 1")
	dst1 := filepath.Join(targetDir, "今天是太阳雨 - S01E01 - 第1集.mkv")
	dst2 := filepath.Join(targetDir, "今天是太阳雨 - S01E02 - 第2集.mkv")
	writeFileBytes(t, dst1, []byte("existing-different-ep1"))
	writeFileBytes(t, dst2, []byte("existing-different-ep2"))

	const hash = "hash-sunshower-conflict"
	qbProv.files[hash] = []model.QBTorrentFile{
		{Index: 0, Name: filepath.Join("Today.Is.Sunshower.2026", filepath.Base(ep1)), Size: 13, Progress: 1, Priority: 1},
		{Index: 1, Name: filepath.Join("Today.Is.Sunshower.2026", filepath.Base(ep2)), Size: 13, Progress: 1, Priority: 1},
	}
	if err := st.UpsertDownloadTask(&model.DownloadTask{
		Hash:        hash,
		Name:        "Today.Is.Sunshower.2026",
		Source:      "subscribe",
		MediaType:   model.MediaTypeTV,
		Title:       "今天是太阳雨",
		Year:        "2026",
		Season:      1,
		SavePath:    qbRoot,
		ContentPath: srcDir,
		Progress:    1.0,
		State:       "stalledUP",
		Protected:   true,
	}); err != nil {
		t.Fatalf("upsert task: %v", err)
	}

	// Run 1: fails immediately with ErrTargetConflict (permanent) -> recorded once and auto-retry stopped.
	sum1, err := svc.SyncCompletedDownloads(context.Background(), false)
	if err != nil {
		t.Fatalf("run 1: %v", err)
	}
	if sum1.Failed != 2 || sum1.Organized != 0 {
		t.Fatalf("run 1 got failed=%d organized=%d, want failed=2 organized=0", sum1.Failed, sum1.Organized)
	}
	task1, err := st.GetDownloadTaskByHash(hash)
	if err != nil {
		t.Fatalf("get task1: %v", err)
	}
	if task1.Organized || task1.OrganizeRetryCount != MaxOrganizeAutoRetries || !task1.OrganizeNextRetryAt.IsZero() {
		t.Fatalf("expected permanent stop (retry_count=%d, next_retry=zero), got %+v", MaxOrganizeAutoRetries, task1)
	}
	if !strings.Contains(task1.OrganizeError, ErrTargetConflict.Error()) {
		t.Fatalf("expected conflict error stored, got %q", task1.OrganizeError)
	}

	// Run 2 (5 min later) and Run 3 (24 hours later): MUST skip completely with 0 failures and 0 new organize_records.
	*now = now.Add(5 * time.Minute)
	sum2, err := svc.SyncCompletedDownloads(context.Background(), false)
	if err != nil {
		t.Fatalf("run 2: %v", err)
	}
	if sum2.Scanned != 0 || sum2.Failed != 0 || sum2.Skipped != 1 {
		t.Fatalf("run 2 should skip permanently failed task without scanning, got %+v", sum2)
	}
	*now = now.Add(24 * time.Hour)
	sum3, err := svc.SyncCompletedDownloads(context.Background(), false)
	if err != nil {
		t.Fatalf("run 3: %v", err)
	}
	if sum3.Scanned != 0 || sum3.Failed != 0 {
		t.Fatalf("run 3 after 24h must still not auto-retry permanent conflict, got %+v", sum3)
	}

	recsBeforeRetry, err := st.ListOrganizeRecords(50)
	if err != nil {
		t.Fatalf("list records: %v", err)
	}
	if len(recsBeforeRetry) != 2 {
		t.Fatalf("expected exactly 2 failed records (no flood), got %d", len(recsBeforeRetry))
	}

	// User removes the conflicting files in Emby and triggers manual RetryFailed -> succeeds cleanly!
	_ = os.Remove(dst1)
	_ = os.Remove(dst2)
	retryRes, err := svc.RetryFailed(context.Background(), RetryRequest{TorrentHash: hash})
	if err != nil {
		t.Fatalf("RetryFailed: %v", err)
	}
	if retryRes.ResetTasks != 1 || retryRes.QBSummary == nil || retryRes.QBSummary.Organized != 2 || retryRes.QBSummary.Failed != 0 {
		t.Fatalf("unexpected RetryFailed result: %+v", retryRes)
	}
	taskAfter, err := st.GetDownloadTaskByHash(hash)
	if err != nil {
		t.Fatalf("get task after retry: %v", err)
	}
	if !taskAfter.Organized || taskAfter.Protected || taskAfter.OrganizeRetryCount != 0 || taskAfter.OrganizeError != "" {
		t.Fatalf("expected organized & reset task after manual retry, got %+v", taskAfter)
	}
	if fails, err := st.ListOrganizeFailures(""); err != nil || len(fails) != 0 {
		t.Fatalf("expected organize_failures cleared on success, got %+v err=%v", fails, err)
	}
}

func TestSyncCompletedDownloads_TransientBackoffAndCapThenStop(t *testing.T) {
	svc, st, qbRoot, tvRoot, _, now := newRetryTestSetup(t, "copy")
	qbProv := svc.qb.(*mockQB)

	srcDir := filepath.Join(qbRoot, "Transient.Show.2026")
	ep1 := filepath.Join(srcDir, "尚公主.2026.S01E01.1080p.mkv")
	writeFileBytes(t, ep1, []byte("ep1-video-payload"))

	// Create a regular file at the parent directory path so os.MkdirAll fails with ENOTDIR (transient/IO error).
	blockingFile := filepath.Join(tvRoot, "国产剧")
	writeFileBytes(t, blockingFile, []byte("not-a-directory"))

	const hash = "hash-transient-io"
	qbProv.files[hash] = []model.QBTorrentFile{
		{Index: 0, Name: filepath.Join("Transient.Show.2026", filepath.Base(ep1)), Size: 17, Progress: 1, Priority: 1},
	}
	if err := st.UpsertDownloadTask(&model.DownloadTask{
		Hash:        hash,
		Name:        "Transient.Show.2026",
		Source:      "subscribe",
		MediaType:   model.MediaTypeTV,
		Title:       "尚公主",
		Year:        "2026",
		Season:      1,
		SavePath:    qbRoot,
		ContentPath: srcDir,
		Progress:    1.0,
		State:       "stalledUP",
		Protected:   true,
	}); err != nil {
		t.Fatalf("upsert task: %v", err)
	}

	// Attempt 1 (T+0): fails -> retryCount=1, nextRetry=T+10m.
	s1, err := svc.SyncCompletedDownloads(context.Background(), false)
	if err != nil || s1.Failed != 1 {
		t.Fatalf("attempt 1: sum=%+v err=%v", s1, err)
	}
	dt1, _ := st.GetDownloadTaskByHash(hash)
	if dt1.OrganizeRetryCount != 1 || !dt1.OrganizeNextRetryAt.Equal(now.Add(10*time.Minute)) {
		t.Fatalf("attempt 1 expected retry_count=1 next=+10m, got count=%d next=%v", dt1.OrganizeRetryCount, dt1.OrganizeNextRetryAt)
	}

	// T+5m (still cooling down): MUST skip without retrying.
	*now = now.Add(5 * time.Minute)
	sCool1, err := svc.SyncCompletedDownloads(context.Background(), false)
	if err != nil || sCool1.Scanned != 0 || sCool1.Failed != 0 {
		t.Fatalf("during 10m cooldown should skip, got sum=%+v err=%v", sCool1, err)
	}

	// Attempt 2 (T+10m): cooldown expired -> retries -> fails -> retryCount=2, nextRetry=T+40m (+30m).
	*now = now.Add(5 * time.Minute)
	s2, err := svc.SyncCompletedDownloads(context.Background(), false)
	if err != nil || s2.Failed != 1 {
		t.Fatalf("attempt 2: sum=%+v err=%v", s2, err)
	}
	dt2, _ := st.GetDownloadTaskByHash(hash)
	if dt2.OrganizeRetryCount != 2 || !dt2.OrganizeNextRetryAt.Equal(now.Add(30*time.Minute)) {
		t.Fatalf("attempt 2 expected retry_count=2 next=+30m, got count=%d next=%v", dt2.OrganizeRetryCount, dt2.OrganizeNextRetryAt)
	}

	// T+25m (still in 30m cooldown): skips.
	*now = now.Add(15 * time.Minute)
	sCool2, err := svc.SyncCompletedDownloads(context.Background(), false)
	if err != nil || sCool2.Scanned != 0 || sCool2.Failed != 0 {
		t.Fatalf("during 30m cooldown should skip, got sum=%+v err=%v", sCool2, err)
	}

	// Attempt 3 (T+40m): final automatic attempt -> fails -> retryCount=3 (exhausted), nextRetry=zero.
	*now = now.Add(15 * time.Minute)
	s3, err := svc.SyncCompletedDownloads(context.Background(), false)
	if err != nil || s3.Failed != 1 {
		t.Fatalf("attempt 3: sum=%+v err=%v", s3, err)
	}
	dt3, _ := st.GetDownloadTaskByHash(hash)
	if dt3.OrganizeRetryCount != MaxOrganizeAutoRetries || !dt3.OrganizeNextRetryAt.IsZero() {
		t.Fatalf("attempt 3 expected exhausted count=%d next=zero, got count=%d next=%v", MaxOrganizeAutoRetries, dt3.OrganizeRetryCount, dt3.OrganizeNextRetryAt)
	}

	// T+10h: MUST remain stopped forever (0 scans, 0 new failed records).
	*now = now.Add(10 * time.Hour)
	s4, err := svc.SyncCompletedDownloads(context.Background(), false)
	if err != nil || s4.Scanned != 0 || s4.Failed != 0 {
		t.Fatalf("after exhaustion must stop auto-retrying, got sum=%+v err=%v", s4, err)
	}

	recs, _ := st.ListOrganizeRecords(50)
	if len(recs) != MaxOrganizeAutoRetries {
		t.Fatalf("expected exactly %d failed organize_records across full backoff lifecycle, got %d", MaxOrganizeAutoRetries, len(recs))
	}
}

func TestSyncCompletedDownloads_PartialPermanentAndTransientAndIgnore(t *testing.T) {
	svc, st, qbRoot, tvRoot, _, now := newRetryTestSetup(t, "copy")
	qbProv := svc.qb.(*mockQB)

	srcDir := filepath.Join(qbRoot, "Mixed.Show.2026")
	ep1 := filepath.Join(srcDir, "尚公主.2026.S01E01.mkv")
	ep2 := filepath.Join(srcDir, "尚公主.2026.S01E02.mkv")
	ep3 := filepath.Join(srcDir, "尚公主.2026.S02E01.mkv")
	writeFileBytes(t, ep1, []byte("ep1-ok"))
	writeFileBytes(t, ep2, []byte("ep2-new-conflict"))
	writeFileBytes(t, ep3, []byte("ep3-transient"))

	showDir := filepath.Join(tvRoot, "国产剧", "尚公主 (2026)")
	dst2 := filepath.Join(showDir, "Season 1", "尚公主 - S01E02 - 第2集.mkv")
	season2Blocker := filepath.Join(showDir, "Season 2")
	// Ep 2: conflicting file at target path (permanent ErrTargetConflict).
	writeFileBytes(t, dst2, []byte("ep2-existing-different"))
	// Ep 3: regular file blocking "Season 2" directory creation (transient ENOTDIR, works even as root).
	writeFileBytes(t, season2Blocker, []byte("temporary-dir-blocker"))

	const hash = "hash-mixed"
	qbProv.files[hash] = []model.QBTorrentFile{
		{Index: 0, Name: filepath.Join("Mixed.Show.2026", filepath.Base(ep1)), Size: 6, Progress: 1, Priority: 1},
		{Index: 1, Name: filepath.Join("Mixed.Show.2026", filepath.Base(ep2)), Size: 16, Progress: 1, Priority: 1},
		{Index: 2, Name: filepath.Join("Mixed.Show.2026", filepath.Base(ep3)), Size: 13, Progress: 1, Priority: 1},
	}
	if err := st.UpsertDownloadTask(&model.DownloadTask{
		Hash:        hash,
		Name:        "Mixed.Show.2026",
		Source:      "subscribe",
		MediaType:   model.MediaTypeTV,
		Title:       "尚公主",
		Year:        "2026",
		Season:      1,
		SavePath:    qbRoot,
		ContentPath: srcDir,
		Progress:    1.0,
		State:       "stalledUP",
		Protected:   true,
	}); err != nil {
		t.Fatalf("upsert mixed task: %v", err)
	}

	// Run 1: Ep1 succeeds, Ep2 permanent conflict, Ep3 transient error -> task schedules 10m retry.
	s1, err := svc.SyncCompletedDownloads(context.Background(), false)
	if err != nil {
		t.Fatalf("run 1: %v", err)
	}
	if s1.Organized != 1 || s1.Failed != 2 {
		t.Fatalf("run 1 got organized=%d failed=%d, want 1 and 2", s1.Organized, s1.Failed)
	}
	dt1, _ := st.GetDownloadTaskByHash(hash)
	if dt1.OrganizeRetryCount != 1 || dt1.OrganizeNextRetryAt.IsZero() {
		t.Fatalf("run 1 expected retry_count=1 with next_retry_at set, got %+v", dt1)
	}

	// Fix Ep3 transient obstacle before retry; leave Ep2 conflict untouched.
	_ = os.Remove(season2Blocker)
	*now = now.Add(10 * time.Minute)

	// Run 2: Ep1 skipped (already organized), Ep2 skipped (permanent failure - NOT re-failed!), Ep3 succeeds!
	// Task must NOT be marked organized=true because Ep2 is still unresolved; it transitions to exhausted/stopped.
	s2, err := svc.SyncCompletedDownloads(context.Background(), false)
	if err != nil {
		t.Fatalf("run 2: %v", err)
	}
	if s2.Organized != 1 || s2.Failed != 0 {
		t.Fatalf("run 2 should organize ep3 without re-failing ep2: got %+v", s2)
	}
	dt2, _ := st.GetDownloadTaskByHash(hash)
	if dt2.Organized || dt2.OrganizeRetryCount != MaxOrganizeAutoRetries || !dt2.OrganizeNextRetryAt.IsZero() {
		t.Fatalf("run 2 expected task unorganized & stopped (exhausted) due to unresolved ep2, got %+v", dt2)
	}

	// User ignores the remaining conflict via IgnoreFailed -> task marked organized=true, protected=false, failures cleared.
	if err := svc.IgnoreFailed(context.Background(), IgnoreRequest{TorrentHash: hash}); err != nil {
		t.Fatalf("IgnoreFailed: %v", err)
	}
	dt3, _ := st.GetDownloadTaskByHash(hash)
	if !dt3.Organized || dt3.Protected || dt3.OrganizeRetryCount != 0 {
		t.Fatalf("after IgnoreFailed expected organized=true protected=false retry=0, got %+v", dt3)
	}
}

func TestSyncCompletedDownloads_ResolveFailureBackoffAndPermanentTraversal(t *testing.T) {
	svc, st, qbRoot, _, _, now := newRetryTestSetup(t, "copy")
	qbProv := svc.qb.(*mockQB)

	// 1. Permanent path traversal stops after 1 attempt.
	const travHash = "hash-trav"
	qbProv.files[travHash] = []model.QBTorrentFile{
		{Index: 0, Name: "../escape.mkv", Size: 100, Progress: 1, Priority: 1},
	}
	_ = st.UpsertDownloadTask(&model.DownloadTask{
		Hash: travHash, Name: "escape", Source: "manual", SavePath: qbRoot, ContentPath: filepath.Join(qbRoot, "missing-trav"), Progress: 1.0, State: "stalledUP",
	})

	// 2. Transient missing path backs off and stops at MaxOrganizeAutoRetries.
	const missHash = "hash-missing-path"
	_ = st.UpsertDownloadTask(&model.DownloadTask{
		Hash: missHash, Name: "missing", Source: "manual", SavePath: qbRoot, ContentPath: filepath.Join(qbRoot, "does-not-exist"), Progress: 1.0, State: "stalledUP",
	})

	s1, err := svc.SyncCompletedDownloads(context.Background(), false)
	if err != nil || s1.Failed != 2 {
		t.Fatalf("run 1: sum=%+v err=%v", s1, err)
	}
	dtTrav, _ := st.GetDownloadTaskByHash(travHash)
	if dtTrav.OrganizeRetryCount != MaxOrganizeAutoRetries || !strings.Contains(dtTrav.OrganizeError, qb.ErrPathTraversal.Error()) {
		t.Fatalf("expected permanent stop for traversal, got %+v", dtTrav)
	}
	dtMiss, _ := st.GetDownloadTaskByHash(missHash)
	if dtMiss.OrganizeRetryCount != 1 || dtMiss.OrganizeNextRetryAt.IsZero() {
		t.Fatalf("expected transient backoff for missing path, got %+v", dtMiss)
	}

	// Advance through remaining attempts -> stops after attempt 3.
	*now = now.Add(10 * time.Minute)
	s2, _ := svc.SyncCompletedDownloads(context.Background(), false)
	if s2.Failed != 1 {
		t.Fatalf("run 2 should only retry missing path once, got %+v", s2)
	}
	*now = now.Add(30 * time.Minute)
	s3, _ := svc.SyncCompletedDownloads(context.Background(), false)
	if s3.Failed != 1 {
		t.Fatalf("run 3 final attempt should fail once, got %+v", s3)
	}
	*now = now.Add(5 * time.Hour)
	s4, _ := svc.SyncCompletedDownloads(context.Background(), false)
	if s4.Failed != 0 {
		t.Fatalf("run 4 must not retry either exhausted task, got %+v", s4)
	}
}

func TestSyncDirectories_StopsRetryingPermanentAndExhaustedFailures(t *testing.T) {
	svc, st, _, tvRoot, _, now := newRetryTestSetup(t, "copy")
	syncSrc := filepath.Join(filepath.Dir(tvRoot), "sync_in")

	conflictFile := filepath.Join(syncSrc, "今天是太阳雨.2026.S01E01.mkv")
	unknownFile := filepath.Join(syncSrc, "Some.Show.S01.2026.1080p.mkv")
	writeFileBytes(t, conflictFile, []byte("sync-conflict-new"))
	writeFileBytes(t, unknownFile, []byte("sync-unknown-video"))

	// Seed conflicting destination for conflictFile.
	dstConflict := filepath.Join(tvRoot, "国产剧", "今天是太阳雨 (2026)", "Season 1", "今天是太阳雨 - S01E01 - 第1集.mkv")
	writeFileBytes(t, dstConflict, []byte("existing-different-target"))

	cfg := svc.cfgMgr.Get()
	cfg.Organizer.SyncDirs = []config.SyncDirConfig{{
		ID:        "sd-1",
		Name:      "SyncTest",
		SourceDir: syncSrc,
		Mode:      "copy",
		Enabled:   true,
		UseAI:     false,
	}}
	if err := svc.cfgMgr.Update(cfg); err != nil {
		t.Fatalf("update sync_dirs: %v", err)
	}

	// Run 1: conflictFile -> failed (permanent), unknownFile -> unknown (deterministic without AI -> permanent).
	sum1, err := svc.SyncDirectories(context.Background(), "sd-1", false)
	if err != nil {
		t.Fatalf("dir sync 1: %v", err)
	}
	if sum1.Failed != 1 || sum1.Unknown != 1 {
		t.Fatalf("dir sync 1 got failed=%d unknown=%d, want 1 and 1", sum1.Failed, sum1.Unknown)
	}

	// Run 2: MUST skip both via failCache with ZERO lstat calls and ZERO new records!
	var statCalls atomic.Int32
	origInfo := dirEntryInfoFunc
	dirEntryInfoFunc = func(d fs.DirEntry) (fs.FileInfo, error) {
		statCalls.Add(1)
		return d.Info()
	}
	t.Cleanup(func() { dirEntryInfoFunc = origInfo })

	*now = now.Add(2 * time.Hour)
	sum2, err := svc.SyncDirectories(context.Background(), "sd-1", false)
	if err != nil {
		t.Fatalf("dir sync 2: %v", err)
	}
	if sum2.Failed != 0 || sum2.Unknown != 0 || sum2.Skipped != 2 {
		t.Fatalf("dir sync 2 should skip both permanent failures, got %+v", sum2)
	}
	if statCalls.Load() != 0 {
		t.Fatalf("expected 0 dirEntryInfoFunc calls for skipped failed files, got %d", statCalls.Load())
	}

	// Resolve conflictFile and call RetryFailed(SourcePath=conflictFile) -> organizes conflictFile only!
	_ = os.Remove(dstConflict)
	res, err := svc.RetryFailed(context.Background(), RetryRequest{SourcePath: conflictFile, SourceType: "dir_sync"})
	if err != nil {
		t.Fatalf("RetryFailed dir_sync: %v", err)
	}
	if res.ResetFiles != 1 || res.DirSummary == nil || res.DirSummary.Organized != 1 || res.DirSummary.Unknown != 0 {
		t.Fatalf("unexpected RetryFailed dir_sync result: %+v", res)
	}
	failsAfter, err := st.ListOrganizeFailures("")
	if err != nil || len(failsAfter) != 1 {
		t.Fatalf("expected only unknownFile remaining in organize_failures, got %+v err=%v", failsAfter, err)
	}
	if _, ok := failsAfter[unknownFile]; !ok {
		t.Fatalf("expected unknownFile still tracked in organize_failures, got %+v", failsAfter)
	}

	// Verify IsPermanentOrganizeError sentinel wrapping.
	_, _, tErr := TransferFile(conflictFile, dstConflict, "copy", true)
	if tErr != nil {
		// Same content now -> should actually skip, not error.
		t.Fatalf("expected identical skip after successful copy, got %v", tErr)
	}
	writeFileBytes(t, dstConflict, []byte("mutated-diff"))
	_, _, conflictErr := TransferFile(conflictFile, dstConflict, "copy", true)
	if !errors.Is(conflictErr, ErrTargetConflict) || !IsPermanentOrganizeError(conflictErr) {
		t.Fatalf("expected ErrTargetConflict wrapped and permanent, got %v", conflictErr)
	}
}

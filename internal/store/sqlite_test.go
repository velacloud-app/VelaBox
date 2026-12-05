package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"velabox/internal/model"
)

func TestStoreCRUDAndBackup(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "velabox.db")
	st, err := Open(dbPath)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	// BrushTask
	taskID, err := st.UpsertBrushTask(&model.BrushTask{
		Name:       "MTeam-Free",
		SourceType: "rss",
		RSSURL:     "https://rss.m-team.cc/test",
		State:      "Y",
	})
	if err != nil || taskID == 0 {
		t.Fatalf("upsert brush task: id=%d err=%v", taskID, err)
	}
	tasks, err := st.ListBrushTasks()
	if err != nil || len(tasks) != 1 {
		t.Fatalf("list brush tasks: len=%d err=%v", len(tasks), err)
	}

	// DownloadTask & Protection: completed subscribe torrent should be unorganized,
	// whereas completed brush torrent MUST NEVER be returned by ListUnorganizedCompletedDownloads.
	if err := st.UpsertDownloadTask(&model.DownloadTask{
		Hash:      "abc123",
		Name:      "Movie.2025.2160p.mkv",
		Source:    "subscribe",
		Progress:  1.0,
		State:     "stalledUP",
		Protected: true,
	}); err != nil {
		t.Fatalf("upsert subscribe download task: %v", err)
	}
	if err := st.UpsertDownloadTask(&model.DownloadTask{
		Hash:     "brush999",
		Name:     "Brush.Pack.2025.mkv",
		Source:   "brush",
		Progress: 1.0,
		State:    "stalledUP",
	}); err != nil {
		t.Fatalf("upsert brush download task: %v", err)
	}
	prot, err := st.IsTorrentProtected("abc123")
	if err != nil || !prot {
		t.Fatalf("expected protected=true, got %v err=%v", prot, err)
	}
	unorg, err := st.ListUnorganizedCompletedDownloads()
	if err != nil || len(unorg) != 1 || unorg[0].Hash != "abc123" {
		t.Fatalf("expected only non-brush unorganized download abc123, got %+v err=%v", unorg, err)
	}

	// Subscription & episode subtraction
	subID, err := st.UpsertSubscription(&model.Subscription{
		Title:           "诛仙",
		Year:            "2022",
		MediaType:       model.MediaTypeAnime,
		DoubanID:        "35769000",
		Season:          4,
		TotalEpisodes:   2,
		MissingEpisodes: []int{1, 2},
		State:           "active",
	})
	if err != nil || subID == 0 {
		t.Fatalf("upsert subscription: %v", err)
	}
	if err := st.SubtractSubscriptionEpisode(subID, 1); err != nil {
		t.Fatalf("subtract ep 1: %v", err)
	}
	if err := st.SubtractSubscriptionEpisode(subID, 2); err != nil {
		t.Fatalf("subtract ep 2: %v", err)
	}
	subs, err := st.ListSubscriptions("completed")
	if err != nil || len(subs) != 1 {
		t.Fatalf("expected completed subscription, got %d err=%v", len(subs), err)
	}

	// Consistent Backup retention (keep latest 3)
	backupRoot := filepath.Join(dir, "backups")
	for _, runID := range []string{"run-1", "run-2", "run-3", "run-4"} {
		if _, err := st.BackupConsistent(context.Background(), backupRoot, runID, 3); err != nil {
			t.Fatalf("backup %s: %v", runID, err)
		}
	}
	dbCount := 0
	entries, _ := os.ReadDir(backupRoot)
	for _, e := range entries {
		if _, err := os.Stat(filepath.Join(backupRoot, e.Name(), "velabox.db")); err == nil {
			dbCount++
		}
	}
	if dbCount != 3 {
		t.Fatalf("expected 3 retained backups, got %d", dbCount)
	}
}

func TestStoreHashNormalizationAndLegacyMixedCase(t *testing.T) {
	st, err := Open(filepath.Join(t.TempDir(), "hash.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	dt := &model.DownloadTask{
		Hash:      "  AABBCC1122  ",
		Name:      "MixedCase.Movie.mkv",
		Source:    "subscribe",
		Progress:  1.0,
		State:     "stalledUP",
		Protected: true,
	}
	if err := st.UpsertDownloadTask(dt); err != nil {
		t.Fatalf("upsert mixed-case task: %v", err)
	}
	if dt.Hash != "aabbcc1122" {
		t.Fatalf("expected normalized lowercase hash, got %q", dt.Hash)
	}
	got, err := st.GetDownloadTaskByHash("AABBCC1122")
	if err != nil || got.Hash != "aabbcc1122" {
		t.Fatalf("GetDownloadTaskByHash uppercase lookup failed: got=%+v err=%v", got, err)
	}
	if prot, err := st.IsTorrentProtected("AaBbCc1122"); err != nil || !prot {
		t.Fatalf("IsTorrentProtected mixed-case failed: prot=%v err=%v", prot, err)
	}

	// Simulate a legacy row with uppercase hash inserted directly in SQLite.
	now := time.Now()
	if _, err := st.db.Exec(`INSERT INTO download_tasks (hash, name, source, media_type, progress, state, organized, protected, created_at, updated_at)
		VALUES ('LEGACYUPPER99', 'Legacy.mkv', 'manual', 'movie', 1.0, 'stalledUP', 0, 1, ?, ?)`, now, now); err != nil {
		t.Fatalf("insert legacy row: %v", err)
	}
	if prot, err := st.IsTorrentProtected("legacyupper99"); err != nil || !prot {
		t.Fatalf("expected legacy uppercase row protected=true, got %v err=%v", prot, err)
	}
	if err := st.MarkDownloadOrganized("legacyupper99", true, ""); err != nil {
		t.Fatalf("MarkDownloadOrganized legacy: %v", err)
	}
	legacyTask, err := st.GetDownloadTaskByHash("legacyupper99")
	if err != nil || !legacyTask.Organized || legacyTask.Protected {
		t.Fatalf("expected legacy row organized=true protected=false, got %+v err=%v", legacyTask, err)
	}
	if err := st.SetDownloadProtected("LEGACYUPPER99", true); err != nil {
		t.Fatalf("SetDownloadProtected legacy: %v", err)
	}
	nonBrush, err := st.ListNonBrushTorrentHashes()
	if err != nil {
		t.Fatalf("ListNonBrushTorrentHashes: %v", err)
	}
	if _, ok := nonBrush["legacyupper99"]; !ok {
		t.Fatalf("expected lowercase legacyupper99 in nonBrush hashes, got %+v", nonBrush)
	}

	// BrushTorrent hash normalization
	bt := &model.BrushTorrent{TaskID: 1, MTeamID: "m1", Title: "B1", Hash: "  DEADbeef01 "}
	if _, err := st.AddBrushTorrent(bt); err != nil {
		t.Fatalf("AddBrushTorrent: %v", err)
	}
	if bt.Hash != "deadbeef01" {
		t.Fatalf("expected normalized brush hash, got %q", bt.Hash)
	}
}

func TestStoreBrushTaskUpsertNotFoundAndCascadeDelete(t *testing.T) {
	st, err := Open(filepath.Join(t.TempDir(), "brush.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	// Updating non-existent brush task ID must return sql.ErrNoRows (M-5).
	if _, err := st.UpsertBrushTask(&model.BrushTask{ID: 99999, Name: "Ghost"}); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("expected sql.ErrNoRows for missing brush task ID, got %v", err)
	}

	t1, err := st.UpsertBrushTask(&model.BrushTask{Name: "Task-1"})
	if err != nil {
		t.Fatalf("create task 1: %v", err)
	}
	t2, err := st.UpsertBrushTask(&model.BrushTask{Name: "Task-2"})
	if err != nil {
		t.Fatalf("create task 2: %v", err)
	}
	_, _ = st.AddBrushTorrent(&model.BrushTorrent{TaskID: t1, MTeamID: "1", Title: "T1A", Hash: "h1a"})
	_, _ = st.AddBrushTorrent(&model.BrushTorrent{TaskID: t1, MTeamID: "2", Title: "T1B", Hash: "h1b"})
	_, _ = st.AddBrushTorrent(&model.BrushTorrent{TaskID: t2, MTeamID: "3", Title: "T2A", Hash: "h2a"})

	// DeleteBrushTask must remove orphaned brush_torrents for t1 inside a transaction (M-7).
	if err := st.DeleteBrushTask(t1); err != nil {
		t.Fatalf("DeleteBrushTask(t1): %v", err)
	}
	t1Torrents, err := st.ListBrushTorrents(t1, "all", 0)
	if err != nil || len(t1Torrents) != 0 {
		t.Fatalf("expected 0 brush_torrents for deleted task %d, got %d err=%v", t1, len(t1Torrents), err)
	}
	t2Torrents, err := st.ListBrushTorrents(t2, "all", 0)
	if err != nil || len(t2Torrents) != 1 {
		t.Fatalf("expected task 2 torrent untouched, got %d err=%v", len(t2Torrents), err)
	}
}

func TestStoreUpsertOrganizedPromotionAndPruneMissing(t *testing.T) {
	st, err := Open(filepath.Join(t.TempDir(), "prune.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	// M-11: UpsertDownloadTask promotes organized=1 and never reverts organized=1 back to 0.
	if err := st.UpsertDownloadTask(&model.DownloadTask{
		Hash:      "org1",
		Name:      "Film.mkv",
		Source:    "manual",
		Progress:  1.0,
		State:     "stalledUP",
		Organized: false,
	}); err != nil {
		t.Fatalf("upsert initial: %v", err)
	}
	if err := st.UpsertDownloadTask(&model.DownloadTask{
		Hash:      "org1",
		Name:      "Film.mkv",
		Source:    "manual",
		Progress:  1.0,
		State:     "stalledUP",
		Organized: true,
	}); err != nil {
		t.Fatalf("upsert promote organized: %v", err)
	}
	got, _ := st.GetDownloadTaskByHash("org1")
	if !got.Organized {
		t.Fatalf("expected organized=true after promotion, got %+v", got)
	}
	if err := st.UpsertDownloadTask(&model.DownloadTask{
		Hash:      "org1",
		Name:      "Film.mkv",
		Source:    "manual",
		Progress:  1.0,
		State:     "stalledUP",
		Organized: false,
	}); err != nil {
		t.Fatalf("upsert keep organized: %v", err)
	}
	got, _ = st.GetDownloadTaskByHash("org1")
	if !got.Organized {
		t.Fatalf("expected organized=true preserved, got %+v", got)
	}

	// H-8: DeleteDownloadTask + PruneMissingDownloadTasks
	_ = st.UpsertDownloadTask(&model.DownloadTask{Hash: "keep1", Name: "Keep", Source: "subscribe", Progress: 1.0, State: "stalledUP", Protected: true})
	_ = st.UpsertDownloadTask(&model.DownloadTask{Hash: "gone1", Name: "Gone", Source: "subscribe", Progress: 1.0, State: "stalledUP", Protected: true})
	_ = st.UpsertDownloadTask(&model.DownloadTask{Hash: "explicit1", Name: "Del", Source: "manual", Progress: 1.0, State: "stalledUP"})
	_ = st.UpsertDownloadTask(&model.DownloadTask{Hash: "pending-fresh1", Name: "FreshPending", Source: "subscribe", CreatedAt: time.Now()})
	_ = st.UpsertDownloadTask(&model.DownloadTask{Hash: "pending-stale1", Name: "StalePending", Source: "subscribe", CreatedAt: time.Now().Add(-2 * time.Hour)})

	if err := st.DeleteDownloadTask("EXPLICIT1"); err != nil {
		t.Fatalf("DeleteDownloadTask: %v", err)
	}
	if _, err := st.GetDownloadTaskByHash("explicit1"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("expected explicit1 deleted, got err=%v", err)
	}

	if err := st.PruneMissingDownloadTasks(map[string]struct{}{"KEEP1": {}, "org1": {}}); err != nil {
		t.Fatalf("PruneMissingDownloadTasks: %v", err)
	}
	gone, err := st.GetDownloadTaskByHash("gone1")
	if err != nil || gone.State != "removed" || gone.Protected {
		t.Fatalf("expected gone1 marked state=removed protected=false, got %+v err=%v", gone, err)
	}
	unorg, err := st.ListUnorganizedCompletedDownloads()
	if err != nil || len(unorg) != 1 || unorg[0].Hash != "keep1" {
		t.Fatalf("expected only keep1 in unorganized list, got %+v err=%v", unorg, err)
	}
	if _, err := st.GetDownloadTaskByHash("pending-fresh1"); err != nil {
		t.Fatalf("expected fresh pending row preserved, got err=%v", err)
	}
	if _, err := st.GetDownloadTaskByHash("pending-stale1"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("expected stale pending row deleted, got err=%v", err)
	}
}

func TestStoreSpecialDSNEmbyDuplicatesNonNullJSONAndUnmaskedErrors(t *testing.T) {
	// M-15: dbPath containing ?, #, %, and spaces opens cleanly.
	specialDir := filepath.Join(t.TempDir(), "dir with space")
	dbPath := filepath.Join(specialDir, "vela?box#1%20.db")
	st, err := Open(dbPath)
	if err != nil {
		t.Fatalf("open store with special characters in path: %v", err)
	}
	if _, statErr := os.Stat(dbPath); statErr != nil {
		_ = st.Close()
		t.Fatalf("expected sqlite file at exact path %q: %v", dbPath, statErr)
	}

	// Verify idx_brush_torrents_mteam index exists.
	var idxCnt int
	if err := st.db.QueryRow(`SELECT COUNT(1) FROM sqlite_master WHERE type='index' AND name='idx_brush_torrents_mteam'`).Scan(&idxCnt); err != nil || idxCnt != 1 {
		_ = st.Close()
		t.Fatalf("expected idx_brush_torrents_mteam index to exist, got cnt=%d err=%v", idxCnt, err)
	}

	// EMB-3: ReplaceEmbyItems handles duplicate IDs via INSERT OR REPLACE, and stores [] for nil Episodes.
	if err := st.ReplaceEmbyItems([]model.EmbyItem{
		{ID: "e1", Name: "Movie Old", ItemType: "Movie", Episodes: nil},
		{ID: "e1", Name: "Movie New", ItemType: "Movie", Episodes: nil},
	}); err != nil {
		_ = st.Close()
		t.Fatalf("ReplaceEmbyItems duplicate IDs: %v", err)
	}
	var epJSON string
	if err := st.db.QueryRow(`SELECT episodes_json FROM emby_items WHERE id='e1'`).Scan(&epJSON); err != nil || epJSON != "[]" {
		_ = st.Close()
		t.Fatalf("expected episodes_json='[]', got %q err=%v", epJSON, err)
	}

	// L-7: Nil slices serialize as "[]" rather than "null".
	taskID, err := st.UpsertBrushTask(&model.BrushTask{Name: "NilCats", Categories: nil})
	if err != nil {
		_ = st.Close()
		t.Fatalf("UpsertBrushTask nil cats: %v", err)
	}
	var catsJSON string
	if err := st.db.QueryRow(`SELECT categories_json FROM brush_tasks WHERE id=?`, taskID).Scan(&catsJSON); err != nil || catsJSON != "[]" {
		_ = st.Close()
		t.Fatalf("expected categories_json='[]', got %q err=%v", catsJSON, err)
	}
	subID, err := st.UpsertSubscription(&model.Subscription{Title: "NilEps", MissingEpisodes: nil})
	if err != nil {
		_ = st.Close()
		t.Fatalf("UpsertSubscription nil missing: %v", err)
	}
	var missingJSON string
	if err := st.db.QueryRow(`SELECT missing_episodes_json FROM subscriptions WHERE id=?`, subID).Scan(&missingJSON); err != nil || missingJSON != "[]" {
		_ = st.Close()
		t.Fatalf("expected missing_episodes_json='[]', got %q err=%v", missingJSON, err)
	}

	// Unmasked errors: missing rows return sql.ErrNoRows, real DB errors are NOT masked as sql.ErrNoRows.
	if _, err := st.GetDownloadTaskByHash("nonexistent"); !errors.Is(err, sql.ErrNoRows) {
		_ = st.Close()
		t.Fatalf("expected sql.ErrNoRows for missing download task, got %v", err)
	}
	if _, err := st.FindSubscriptionByDouban("no-such-douban", 1); !errors.Is(err, sql.ErrNoRows) {
		_ = st.Close()
		t.Fatalf("expected sql.ErrNoRows for missing douban sub, got %v", err)
	}
	if err := st.SubtractSubscriptionEpisode(99999, 1); !errors.Is(err, sql.ErrNoRows) {
		_ = st.Close()
		t.Fatalf("expected sql.ErrNoRows for missing sub id, got %v", err)
	}

	// Close DB and verify errors are propagated (not masked as sql.ErrNoRows).
	_ = st.Close()
	if _, err := st.GetDownloadTaskByHash("any"); err == nil || errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("expected non-ErrNoRows error on closed DB for GetDownloadTaskByHash, got %v", err)
	}
	if _, err := st.FindSubscriptionByDouban("any", 0); err == nil || errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("expected non-ErrNoRows error on closed DB for FindSubscriptionByDouban, got %v", err)
	}
	if err := st.SubtractSubscriptionEpisode(1, 1); err == nil || errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("expected non-ErrNoRows error on closed DB for SubtractSubscriptionEpisode, got %v", err)
	}
}

func TestEmbyTagsAndAuditReportsPersistence(t *testing.T) {
	st, err := Open(filepath.Join(t.TempDir(), "audit-store.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	// Empty audit reports returns (nil, nil)
	latest, err := st.GetLatestEmbyAuditReport()
	if err != nil || latest != nil {
		t.Fatalf("expected (nil, nil) when empty, got (%+v, %v)", latest, err)
	}

	// Emby items persist tags, genres, status and support UpdateEmbyItemTags.
	if err := st.ReplaceEmbyItems([]model.EmbyItem{
		{
			ID:       "item-1",
			Name:     "新概念英语",
			ItemType: "Video",
			Tags:     nil,
			Genres:   []string{"Education"},
			Status:   "Ended",
		},
	}); err != nil {
		t.Fatalf("ReplaceEmbyItems: %v", err)
	}
	if err := st.UpdateEmbyItemTags("item-1", []string{"教育", "语言学习"}); err != nil {
		t.Fatalf("UpdateEmbyItemTags: %v", err)
	}
	items, err := st.ListEmbyItems("", 10)
	if err != nil || len(items) != 1 || len(items[0].Tags) != 2 || items[0].Status != "Ended" {
		t.Fatalf("unexpected emby item after tag update: %+v err=%v", items, err)
	}

	// Save 12 audit reports and verify retention keeps latest 10 and GetLatest returns newest.
	base := time.Now().Add(-time.Hour)
	for i := 1; i <= 12; i++ {
		rep := &model.EmbyAuditReport{
			ID:         fmt.Sprintf("audit-%02d", i),
			StartedAt:  base.Add(time.Duration(i) * time.Minute),
			FinishedAt: base.Add(time.Duration(i) * time.Minute),
			Summary:    model.EmbyAuditSummary{TotalItems: i, Headline: fmt.Sprintf("report %d", i)},
		}
		if err := st.SaveEmbyAuditReport(rep); err != nil {
			t.Fatalf("SaveEmbyAuditReport %d: %v", i, err)
		}
	}
	latest, err = st.GetLatestEmbyAuditReport()
	if err != nil || latest == nil || latest.ID != "audit-12" {
		t.Fatalf("expected latest audit-12, got %+v err=%v", latest, err)
	}
	all, err := st.ListEmbyAuditReports(20)
	if err != nil || len(all) != 10 {
		t.Fatalf("expected 10 retained audit reports, got len=%d err=%v", len(all), err)
	}
}

func TestStorePaginationQueries(t *testing.T) {
	st, err := Open(filepath.Join(t.TempDir(), "velabox.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	// 1. Brush torrents pagination
	for i := 1; i <= 5; i++ {
		if _, err := st.AddBrushTorrent(&model.BrushTorrent{
			TaskID:  int64(i%2 + 1),
			MTeamID: fmt.Sprintf("mt-%d", i),
			Title:   fmt.Sprintf("Brush Pack %d", i),
			Hash:    fmt.Sprintf("hash-b-%d", i),
			Removed: i > 3,
		}); err != nil {
			t.Fatalf("AddBrushTorrent %d: %v", i, err)
		}
	}
	btPage, btTotal, err := st.ListBrushTorrentsPaged(0, "all", 2, 2)
	if err != nil || btTotal != 5 || len(btPage) != 2 {
		t.Fatalf("ListBrushTorrentsPaged all: total=%d len=%d err=%v", btTotal, len(btPage), err)
	}
	btActive, btActTotal, err := st.ListBrushTorrentsPaged(0, "active", 2, 0)
	if err != nil || btActTotal != 3 || len(btActive) != 2 {
		t.Fatalf("ListBrushTorrentsPaged active: total=%d len=%d err=%v", btActTotal, len(btActive), err)
	}

	// 2. Download tasks pagination & filters
	for i := 1; i <= 4; i++ {
		if err := st.UpsertDownloadTask(&model.DownloadTask{
			Hash:      fmt.Sprintf("dlhash%d", i),
			Name:      fmt.Sprintf("Movie.%d.1080p", i),
			Title:     fmt.Sprintf("Movie %d", i),
			Source:    "manual",
			Organized: i%2 == 0,
		}); err != nil {
			t.Fatalf("UpsertDownloadTask %d: %v", i, err)
		}
	}
	dlPage, dlTotal, err := st.ListDownloadTasksPaged(2, 0, "", "organized")
	if err != nil || dlTotal != 2 || len(dlPage) != 2 {
		t.Fatalf("ListDownloadTasksPaged organized: total=%d len=%d err=%v", dlTotal, len(dlPage), err)
	}
	dlSearch, dlSearchTotal, err := st.ListDownloadTasksPaged(10, 0, "Movie.3", "")
	if err != nil || dlSearchTotal != 1 || len(dlSearch) != 1 {
		t.Fatalf("ListDownloadTasksPaged search: total=%d len=%d err=%v", dlSearchTotal, len(dlSearch), err)
	}

	// 3. Subscriptions pagination & stats
	states := []string{"active", "active", "completed", "paused"}
	for i, sv := range states {
		if _, err := st.UpsertSubscription(&model.Subscription{
			Title:     fmt.Sprintf("Show %d", i+1),
			MediaType: model.MediaTypeTV,
			State:     sv,
		}); err != nil {
			t.Fatalf("UpsertSubscription %d: %v", i, err)
		}
	}
	subPage, subTotal, subStats, err := st.ListSubscriptionsPaged("active", "", "", 1, 1)
	if err != nil || subTotal != 2 || len(subPage) != 1 || subStats.Total != 4 || subStats.Active != 2 || subStats.Completed != 1 || subStats.Paused != 1 {
		t.Fatalf("ListSubscriptionsPaged: total=%d len=%d stats=%+v err=%v", subTotal, len(subPage), subStats, err)
	}
	unfinAll, err := st.ListSubscriptions("unfinished")
	if err != nil || len(unfinAll) != 3 {
		t.Fatalf("ListSubscriptions(unfinished): len=%d err=%v", len(unfinAll), err)
	}
	for _, s := range unfinAll {
		if s.State == "completed" {
			t.Fatalf("ListSubscriptions(unfinished) must exclude completed, got %+v", s)
		}
	}
	unfinPage, unfinTotal, _, err := st.ListSubscriptionsPaged("unfinished", "", "", 2, 0)
	if err != nil || unfinTotal != 3 || len(unfinPage) != 2 {
		t.Fatalf("ListSubscriptionsPaged(unfinished): total=%d len=%d err=%v", unfinTotal, len(unfinPage), err)
	}
	for _, s := range unfinPage {
		if s.State == "completed" {
			t.Fatalf("ListSubscriptionsPaged(unfinished) must exclude completed, got %+v", s)
		}
	}

	// 4. Subscription history pagination & stats
	for i, sv := range []string{"downloading", "completed", "organized"} {
		if _, err := st.AddSubscriptionDownload(&model.SubscriptionDownload{
			Title:     fmt.Sprintf("Hist %d", i+1),
			MediaType: model.MediaTypeMovie,
			Status:    sv,
		}); err != nil {
			t.Fatalf("AddSubscriptionDownload %d: %v", i, err)
		}
	}
	hPage, hTotal, hStats, err := st.ListSubscriptionDownloadsPaged("done", "", 1, 0)
	if err != nil || hTotal != 2 || len(hPage) != 1 || hStats.Total != 3 || hStats.Downloading != 1 || hStats.Completed != 1 || hStats.Organized != 1 {
		t.Fatalf("ListSubscriptionDownloadsPaged: total=%d len=%d stats=%+v err=%v", hTotal, len(hPage), hStats, err)
	}

	// 5. Emby items pagination + LIKE wildcard escaping
	if err := st.ReplaceEmbyItems([]model.EmbyItem{
		{ID: "e1", Name: "100% 语文", ItemType: "Movie", Year: "2024", Tags: []string{"教育"}},
		{ID: "e2", Name: "1000 语文", ItemType: "Movie", Year: "2024", Tags: []string{"科幻"}},
		{ID: "e3", Name: "三体", ItemType: "Series", Year: "2023"},
	}); err != nil {
		t.Fatalf("ReplaceEmbyItems: %v", err)
	}
	embyEsc, embyEscTotal, err := st.ListEmbyItemsPaged("Movie", "100%", 10, 0)
	if err != nil || embyEscTotal != 1 || len(embyEsc) != 1 || embyEsc[0].ID != "e1" {
		t.Fatalf("ListEmbyItemsPaged LIKE escape failed: total=%d items=%+v err=%v", embyEscTotal, embyEsc, err)
	}
	embyPage, embyTotal, err := st.ListEmbyItemsPaged("", "", 2, 1)
	if err != nil || embyTotal != 3 || len(embyPage) != 2 {
		t.Fatalf("ListEmbyItemsPaged page: total=%d len=%d err=%v", embyTotal, len(embyPage), err)
	}

	// 6. Organize records pagination & status filter
	for i, sv := range []string{"success", "failed", "success"} {
		if _, err := st.AddOrganizeRecord(&model.OrganizeRecord{
			RunID:      "r1",
			SourceType: "qb",
			Title:      fmt.Sprintf("Org %d", i+1),
			SourcePath: fmt.Sprintf("/src/%d.mkv", i+1),
			Status:     sv,
		}); err != nil {
			t.Fatalf("AddOrganizeRecord %d: %v", i, err)
		}
	}
	orgPage, orgTotal, err := st.ListOrganizeRecordsPaged("success", "", 1, 1)
	if err != nil || orgTotal != 2 || len(orgPage) != 1 {
		t.Fatalf("ListOrganizeRecordsPaged: total=%d len=%d err=%v", orgTotal, len(orgPage), err)
	}
}

func TestStoreWALPragmasAndReadWriteSplitConcurrency(t *testing.T) {
	st, err := Open(filepath.Join(t.TempDir(), "wal-split.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	// Verify WAL & split-pool PRAGMAs on writer (db) and reader (readDB) pools.
	var journalMode string
	if err := st.db.QueryRow(`PRAGMA journal_mode`).Scan(&journalMode); err != nil || strings.ToLower(journalMode) != "wal" {
		t.Fatalf("writer: expected journal_mode=wal, got %q err=%v", journalMode, err)
	}
	var fk, syncMode, cacheSize, tempStore, walAuto, queryOnly, busyTimeout int
	if err := st.db.QueryRow(`PRAGMA foreign_keys`).Scan(&fk); err != nil || fk != 1 {
		t.Fatalf("writer: expected foreign_keys=1, got %d err=%v", fk, err)
	}
	if err := st.db.QueryRow(`PRAGMA synchronous`).Scan(&syncMode); err != nil || syncMode != 1 {
		t.Fatalf("writer: expected synchronous=1 (NORMAL), got %d err=%v", syncMode, err)
	}
	if err := st.db.QueryRow(`PRAGMA cache_size`).Scan(&cacheSize); err != nil || cacheSize != -16000 {
		t.Fatalf("writer: expected cache_size=-16000, got %d err=%v", cacheSize, err)
	}
	if err := st.db.QueryRow(`PRAGMA temp_store`).Scan(&tempStore); err != nil || tempStore != 2 {
		t.Fatalf("writer: expected temp_store=2 (MEMORY), got %d err=%v", tempStore, err)
	}
	if err := st.db.QueryRow(`PRAGMA wal_autocheckpoint`).Scan(&walAuto); err != nil || walAuto != 1000 {
		t.Fatalf("writer: expected wal_autocheckpoint=1000, got %d err=%v", walAuto, err)
	}
	if err := st.db.QueryRow(`PRAGMA busy_timeout`).Scan(&busyTimeout); err != nil || busyTimeout != 5000 {
		t.Fatalf("writer: expected busy_timeout=5000, got %d err=%v", busyTimeout, err)
	}
	if err := st.db.QueryRow(`PRAGMA query_only`).Scan(&queryOnly); err != nil || queryOnly != 0 {
		t.Fatalf("writer: expected query_only=0, got %d err=%v", queryOnly, err)
	}

	// Reader pool uses lean RAM cache (-4000 KiB) and omits write-only pragmas.
	if err := st.readDB.QueryRow(`PRAGMA journal_mode`).Scan(&journalMode); err != nil || strings.ToLower(journalMode) != "wal" {
		t.Fatalf("reader: expected journal_mode=wal, got %q err=%v", journalMode, err)
	}
	if err := st.readDB.QueryRow(`PRAGMA cache_size`).Scan(&cacheSize); err != nil || cacheSize != -4000 {
		t.Fatalf("reader: expected cache_size=-4000, got %d err=%v", cacheSize, err)
	}
	if err := st.readDB.QueryRow(`PRAGMA temp_store`).Scan(&tempStore); err != nil || tempStore != 2 {
		t.Fatalf("reader: expected temp_store=2 (MEMORY), got %d err=%v", tempStore, err)
	}
	if err := st.readDB.QueryRow(`PRAGMA busy_timeout`).Scan(&busyTimeout); err != nil || busyTimeout != 5000 {
		t.Fatalf("reader: expected busy_timeout=5000, got %d err=%v", busyTimeout, err)
	}
	if err := st.readDB.QueryRow(`PRAGMA query_only`).Scan(&queryOnly); err != nil || queryOnly != 1 {
		t.Fatalf("reader: expected query_only=1, got %d err=%v", queryOnly, err)
	}

	// Confirm readDB rejects write attempts because query_only=ON.
	if _, err := st.readDB.Exec(`INSERT INTO kv_cache (key, value, expires_at) VALUES ('ro', '1', ?)`, time.Now().Add(time.Hour)); err == nil {
		t.Fatalf("expected readDB write to fail with query_only=ON")
	}

	// Seed baseline rows.
	if err := st.UpsertDownloadTask(&model.DownloadTask{
		Hash: "seed1", Name: "Seed.Movie.mkv", Source: "subscribe", Progress: 1.0, State: "stalledUP", Protected: true,
	}); err != nil {
		t.Fatalf("seed download task: %v", err)
	}
	if err := st.CacheSet("seed-k", "seed-v", time.Hour); err != nil {
		t.Fatalf("seed cache: %v", err)
	}

	// Hold an uncommitted IMMEDIATE write transaction on st.db and verify concurrent readers on st.readDB do NOT block.
	tx, err := st.db.Begin()
	if err != nil {
		t.Fatalf("begin write tx: %v", err)
	}
	if _, err := tx.Exec(`INSERT INTO kv_cache (key, value, expires_at) VALUES ('in-flight', 'yes', ?)`, time.Now().Add(time.Hour)); err != nil {
		_ = tx.Rollback()
		t.Fatalf("in-flight insert: %v", err)
	}

	readDone := make(chan error, 8)
	for i := 0; i < 8; i++ {
		go func() {
			dt, err := st.GetDownloadTaskByHash("seed1")
			if err != nil || dt.Hash != "seed1" {
				readDone <- fmt.Errorf("GetDownloadTaskByHash during write tx: dt=%+v err=%v", dt, err)
				return
			}
			if v, ok := st.CacheGet("seed-k"); !ok || v != "seed-v" {
				readDone <- fmt.Errorf("CacheGet during write tx: ok=%v v=%q", ok, v)
				return
			}
			if _, err := st.GetDownloadDashboardStats(); err != nil {
				readDone <- fmt.Errorf("GetDownloadDashboardStats during write tx: %v", err)
				return
			}
			readDone <- nil
		}()
	}
	for i := 0; i < 8; i++ {
		select {
		case rErr := <-readDone:
			if rErr != nil {
				_ = tx.Rollback()
				t.Fatalf("reader failed while write tx open: %v", rErr)
			}
		case <-time.After(2 * time.Second):
			_ = tx.Rollback()
			t.Fatalf("reader blocked behind uncommitted write transaction")
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit write tx: %v", err)
	}

	// Hammer concurrent writers and readers under -race.
	var wg sync.WaitGroup
	var errCount atomic.Int64
	reportErr := func(format string, args ...any) {
		errCount.Add(1)
		t.Errorf(format, args...)
	}

	// 4 writer goroutines
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := 0; i < 20; i++ {
				h := fmt.Sprintf("w%d-h%d", worker, i)
				if err := st.UpsertDownloadTask(&model.DownloadTask{
					Hash: h, Name: fmt.Sprintf("Movie-%d-%d", worker, i), Source: "manual", Progress: 1.0, State: "stalledUP",
				}); err != nil {
					reportErr("UpsertDownloadTask(%s): %v", h, err)
				}
				if err := st.CacheSet(fmt.Sprintf("k-%d-%d", worker, i), "val", time.Hour); err != nil {
					reportErr("CacheSet: %v", err)
				}
				if err := st.AddOrganizeRecordsBatch([]*model.OrganizeRecord{
					{RunID: "conc", SourceType: "qb", SourcePath: fmt.Sprintf("/src/%d/%d.mkv", worker, i), Status: "success"},
				}); err != nil {
					reportErr("AddOrganizeRecordsBatch: %v", err)
				}
			}
		}(w)
	}

	// 8 reader goroutines
	for r := 0; r < 8; r++ {
		wg.Add(1)
		go func(reader int) {
			defer wg.Done()
			for i := 0; i < 30; i++ {
				if _, _, err := st.ListDownloadTasksPaged(10, 0, "", ""); err != nil {
					reportErr("ListDownloadTasksPaged: %v", err)
				}
				if _, err := st.GetDownloadDashboardStats(); err != nil {
					reportErr("GetDownloadDashboardStats: %v", err)
				}
				if _, err := st.GetBrushDashboardStats(); err != nil {
					reportErr("GetBrushDashboardStats: %v", err)
				}
				if _, err := st.GetRecentOrganizeStats(50); err != nil {
					reportErr("GetRecentOrganizeStats: %v", err)
				}
				_, _ = st.CacheGet("seed-k")
			}
		}(r)
	}
	wg.Wait()
	if errCount.Load() > 0 {
		t.Fatalf("concurrent read/write test encountered %d errors", errCount.Load())
	}
}

func TestStoreBackupConsistentConcurrencyAndCachePurge(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(filepath.Join(dir, "backup-conc.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	if err := st.UpsertDownloadTask(&model.DownloadTask{
		Hash: "keep-hash", Name: "Backup.Movie.mkv", Source: "subscribe", Progress: 1.0, State: "stalledUP",
	}); err != nil {
		t.Fatalf("seed task: %v", err)
	}
	if err := st.CacheSet("expired-key", "old", -time.Minute); err != nil {
		t.Fatalf("seed expired cache: %v", err)
	}
	if err := st.CacheSet("live-key", "fresh", time.Hour); err != nil {
		t.Fatalf("seed live cache: %v", err)
	}

	// Run continuous writes and reads concurrently while taking consistent backups.
	stop := make(chan struct{})
	var wg sync.WaitGroup
	var bgErrs atomic.Int64

	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
				if err := st.UpsertDownloadTask(&model.DownloadTask{
					Hash: fmt.Sprintf("bg-%d", i%15), Name: "BG.mkv", Source: "manual", Progress: 0.5, State: "downloading",
				}); err != nil {
					bgErrs.Add(1)
					t.Errorf("background writer error: %v", err)
					return
				}
			}
		}
	}()
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				if _, err := st.GetDownloadTaskByHash("keep-hash"); err != nil {
					bgErrs.Add(1)
					t.Errorf("background reader error: %v", err)
					return
				}
			}
		}
	}()

	backupRoot := filepath.Join(dir, "backups")
	var lastBackup string
	for i := 1; i <= 3; i++ {
		p, bErr := st.BackupConsistent(context.Background(), backupRoot, fmt.Sprintf("run-%d", i), 2)
		if bErr != nil {
			close(stop)
			wg.Wait()
			t.Fatalf("BackupConsistent run-%d failed under concurrent load: %v", i, bErr)
		}
		lastBackup = p
	}
	close(stop)
	wg.Wait()

	if bgErrs.Load() > 0 {
		t.Fatalf("background read/write had %d errors during BackupConsistent", bgErrs.Load())
	}

	// Open backup DB and verify expired kv_cache was purged while live data is intact.
	bk, err := Open(lastBackup)
	if err != nil {
		t.Fatalf("open backup db: %v", err)
	}
	defer bk.Close()

	if dt, err := bk.GetDownloadTaskByHash("keep-hash"); err != nil || dt.Name != "Backup.Movie.mkv" {
		t.Fatalf("backup missing committed task: dt=%+v err=%v", dt, err)
	}
	var expiredCnt int
	if err := bk.readDB.QueryRow(`SELECT COUNT(1) FROM kv_cache WHERE key='expired-key'`).Scan(&expiredCnt); err != nil || expiredCnt != 0 {
		t.Fatalf("expected expired-key purged before backup, got cnt=%d err=%v", expiredCnt, err)
	}
	if v, ok := bk.CacheGet("live-key"); !ok || v != "fresh" {
		t.Fatalf("expected live-key preserved in backup, got ok=%v v=%q", ok, v)
	}
}

func explainQueryPlan(t *testing.T, db *sql.DB, query string, args ...any) string {
	t.Helper()
	rows, err := db.Query("EXPLAIN QUERY PLAN "+query, args...)
	if err != nil {
		t.Fatalf("EXPLAIN QUERY PLAN failed for %q: %v", query, err)
	}
	defer rows.Close()
	var lines []string
	for rows.Next() {
		var id, parent, notused int
		var detail string
		if err := rows.Scan(&id, &parent, &notused, &detail); err != nil {
			t.Fatalf("scan query plan: %v", err)
		}
		lines = append(lines, detail)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("query plan rows err: %v", err)
	}
	return strings.Join(lines, " | ")
}

func TestStoreQueryPlansUseIndexes(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "plans.db")
	st, err := Open(dbPath)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer func() { _ = st.Close() }()

	// Verify all performance indexes exist in sqlite_master.
	wantIndexes := []string{
		"idx_download_tasks_lower_hash",
		"idx_sub_downloads_lower_hash",
		"idx_sub_downloads_sort",
		"idx_kv_cache_expires",
		"idx_brush_torrents_removed_id",
		"idx_brush_torrents_task_removed_id",
		"idx_brush_torrents_removed_upd",
		"idx_download_tasks_updated",
		"idx_download_tasks_org_updated",
		"idx_download_tasks_pending_org",
		"idx_download_tasks_active_prune",
		"idx_download_tasks_protected",
		"idx_download_tasks_removed_upd",
		"idx_download_tasks_nonbrush",
		"idx_douban_sync_user_type",
		"idx_emby_items_type_name",
		"idx_emby_items_name_id",
		"idx_emby_audit_reports_created_etag",
		"idx_organize_records_source_mode",
		"idx_organize_records_status_id",
		"idx_organize_records_nonsucc_cr",
		"idx_subscriptions_state_updated",
		"idx_subscriptions_updated",
	}
	for _, idxName := range wantIndexes {
		var cnt int
		if err := st.readDB.QueryRow(`SELECT COUNT(1) FROM sqlite_master WHERE type='index' AND name=?`, idxName).Scan(&cnt); err != nil || cnt != 1 {
			t.Fatalf("expected index %q to exist in sqlite_master, got cnt=%d err=%v", idxName, cnt, err)
		}
	}
	droppedIndexes := []string{
		"idx_download_tasks_unorg_completed",
		"idx_download_tasks_state",
		"idx_brush_torrents_task",
		"idx_subscriptions_state",
		"idx_emby_audit_reports_created",
		"idx_organize_records_source",
	}
	for _, idxName := range droppedIndexes {
		var cnt int
		if err := st.readDB.QueryRow(`SELECT COUNT(1) FROM sqlite_master WHERE type='index' AND name=?`, idxName).Scan(&cnt); err != nil || cnt != 0 {
			t.Fatalf("expected legacy/redundant index %q NOT to exist in sqlite_master, got cnt=%d err=%v", idxName, cnt, err)
		}
	}

	// Seed realistic row distribution (mostly brush/removed/organized/downloading) and run ANALYZE
	// so SQLite's planner uses real selectivity stats (matching production after PRAGMA optimize).
	var seedTasks []*model.DownloadTask
	for i := 0; i < 60; i++ {
		seedTasks = append(seedTasks, &model.DownloadTask{
			Hash:      fmt.Sprintf("brush-org-%03d", i),
			Name:      fmt.Sprintf("Brush.%03d.mkv", i),
			Source:    "brush",
			Progress:  1.0,
			State:     "stalledUP",
			Organized: true,
		})
	}
	for i := 0; i < 60; i++ {
		seedTasks = append(seedTasks, &model.DownloadTask{
			Hash:      fmt.Sprintf("brush-dl-%03d", i),
			Name:      fmt.Sprintf("BrushDL.%03d.mkv", i),
			Source:    "brush",
			Progress:  0.4,
			State:     "downloading",
			Organized: false,
		})
	}
	for i := 0; i < 20; i++ {
		seedTasks = append(seedTasks, &model.DownloadTask{
			Hash:      fmt.Sprintf("removed-%03d", i),
			Name:      fmt.Sprintf("Removed.%03d.mkv", i),
			Source:    "brush",
			Progress:  1.0,
			State:     "removed",
			Organized: false,
		})
	}
	for i := 0; i < 2; i++ {
		seedTasks = append(seedTasks, &model.DownloadTask{
			Hash:      fmt.Sprintf("ready-%03d", i),
			Name:      fmt.Sprintf("Ready.%03d.mkv", i),
			Source:    "subscribe",
			Progress:  1.0,
			State:     "stalledUP",
			Organized: false,
			Protected: true,
		})
	}
	if err := st.SyncDownloadTasksBatch(DownloadSyncBatchInput{Tasks: seedTasks}); err != nil {
		t.Fatalf("seed tasks for query plan: %v", err)
	}
	for i := 0; i < 20; i++ {
		_ = st.RecordDoubanSync(model.DoubanItem{
			DoubanID: fmt.Sprintf("db-%03d", i), UserID: fmt.Sprintf("u-%d", i%3), InterestType: "wish", Title: "T",
		}, "subscribed")
		sdStatus := "organized"
		if i < 3 {
			sdStatus = "downloading"
		} else if i < 6 {
			sdStatus = "completed"
		}
		_, _ = st.AddSubscriptionDownload(&model.SubscriptionDownload{
			SubscriptionID: int64(i%10 + 1), Title: fmt.Sprintf("SD-%03d", i), TorrentHash: fmt.Sprintf("ready-%03d", i%2), Status: sdStatus,
		})
		_, _ = st.AddBrushTorrent(&model.BrushTorrent{
			TaskID: 1, MTeamID: fmt.Sprintf("mt-%03d", i), Hash: fmt.Sprintf("bh-%03d", i), Removed: i%2 == 0,
		})
	}
	var orgSeed []*model.OrganizeRecord
	for i := 0; i < 30; i++ {
		status := "success"
		mode := "hardlink"
		switch i {
		case 0, 10:
			status = "failed"
			mode = "hardlink"
		case 5, 15:
			status = "skipped"
			mode = "exists"
		case 20, 25:
			status = "skipped"
			mode = "dry_run"
		}
		orgSeed = append(orgSeed, &model.OrganizeRecord{
			RunID: "qp", SourcePath: fmt.Sprintf("/src/item-%03d.mkv", i), Status: status, TransferMode: mode,
		})
	}
	if err := st.AddOrganizeRecordsBatch(orgSeed); err != nil {
		t.Fatalf("seed organize records for query plan: %v", err)
	}
	if err := st.SaveEmbyAuditReport(&model.EmbyAuditReport{
		ID: "audit-qp-1", FinishedAt: time.Now(), Summary: model.EmbyAuditSummary{TotalItems: 10},
	}); err != nil {
		t.Fatalf("seed audit report for query plan: %v", err)
	}
	if _, err := st.db.Exec(`ANALYZE`); err != nil {
		t.Fatalf("ANALYZE: %v", err)
	}
	// Reopen so the reader pool loads freshly computed sqlite_stat1 statistics.
	if err := st.Close(); err != nil {
		t.Fatalf("close before reopen: %v", err)
	}
	st, err = Open(dbPath)
	if err != nil {
		t.Fatalf("reopen store: %v", err)
	}

	assertPlanContains := func(name, query, wantSubstr string, forbidSubstr string, args ...any) {
		t.Helper()
		plan := explainQueryPlan(t, st.readDB, query, args...)
		if !strings.Contains(plan, wantSubstr) {
			t.Errorf("[%s] expected plan to contain %q, got: %s", name, wantSubstr, plan)
		}
		if forbidSubstr != "" && strings.Contains(plan, forbidSubstr) {
			t.Errorf("[%s] expected plan NOT to contain %q, got: %s", name, forbidSubstr, plan)
		}
	}

	// Download task queries
	assertPlanContains("GetDownloadTaskByHash",
		`SELECT id FROM download_tasks WHERE LOWER(hash)=?`,
		"idx_download_tasks_lower_hash", "", "abc123")
	assertPlanContains("IsTorrentProtected",
		`SELECT protected FROM download_tasks WHERE LOWER(hash)=? ORDER BY protected DESC LIMIT 1`,
		"idx_download_tasks_lower_hash", "USE TEMP B-TREE", "abc123")
	assertPlanContains("ListPendingDownloadTasks",
		`SELECT id FROM download_tasks WHERE (LOWER(hash) >= 'pending-' AND LOWER(hash) < 'pending.')`,
		"idx_download_tasks_lower_hash", "")
	assertPlanContains("ListUnorganizedCompletedDownloads",
		`SELECT id FROM download_tasks INDEXED BY idx_download_tasks_pending_org WHERE organized=0 AND progress >= 0.9999 AND LOWER(source) != 'brush' AND state != 'removed' AND state NOT IN ('error','missingFiles','checkingDL','checkingUP','checkingResumeData','moving','metaDL') ORDER BY updated_at ASC`,
		"idx_download_tasks_pending_org", "USE TEMP B-TREE")
	assertPlanContains("ListUnorganizedCompletedHashes",
		`SELECT hash FROM download_tasks INDEXED BY idx_download_tasks_pending_org WHERE organized=0 AND progress >= 0.9999 AND LOWER(source) != 'brush' AND state != 'removed' AND state NOT IN ('error','missingFiles','checkingDL','checkingUP','checkingResumeData','moving','metaDL') ORDER BY updated_at ASC`,
		"idx_download_tasks_pending_org", "USE TEMP B-TREE")
	assertPlanContains("PruneMissingDownloadTasks-active-branch",
		`SELECT hash, state, created_at, id FROM download_tasks WHERE state != 'removed' UNION SELECT hash, state, created_at, id FROM download_tasks WHERE LOWER(hash) >= 'pending-' AND LOWER(hash) < 'pending.'`,
		"COVERING INDEX idx_download_tasks_active_prune", "")
	assertPlanContains("PruneMissingDownloadTasks-pending-branch",
		`SELECT hash, state, created_at, id FROM download_tasks WHERE state != 'removed' UNION SELECT hash, state, created_at, id FROM download_tasks WHERE LOWER(hash) >= 'pending-' AND LOWER(hash) < 'pending.'`,
		"idx_download_tasks_lower_hash", "")
	assertPlanContains("ListNonBrushTorrentHashes",
		`SELECT hash FROM download_tasks WHERE state != 'removed' AND (protected=1 OR source IN ('subscribe','manual'))`,
		"idx_download_tasks_nonbrush", "")
	assertPlanContains("ListProtectedDownloadHashes",
		`SELECT LOWER(hash) FROM download_tasks WHERE protected=1`,
		"idx_download_tasks_protected", "")
	assertPlanContains("ListDownloadTasksPaged-all",
		`SELECT id FROM download_tasks WHERE 1=1 ORDER BY updated_at DESC, id DESC LIMIT 20 OFFSET 0`,
		"idx_download_tasks_updated", "USE TEMP B-TREE")
	assertPlanContains("ListDownloadTasksPaged-organized",
		`SELECT id FROM download_tasks WHERE 1=1 AND organized=1 ORDER BY updated_at DESC, id DESC LIMIT 20 OFFSET 0`,
		"idx_download_tasks_org_updated", "USE TEMP B-TREE")
	assertPlanContains("Maintenance-removed-downloads",
		`SELECT id FROM download_tasks WHERE state='removed' AND updated_at < ?`,
		"idx_download_tasks_removed_upd", "", time.Now())

	// Subscription & subscription_downloads queries
	assertPlanContains("ListSubscriptionsPaged-all",
		`SELECT id FROM subscriptions WHERE 1=1 ORDER BY updated_at DESC, id DESC LIMIT 20 OFFSET 0`,
		"idx_subscriptions_updated", "USE TEMP B-TREE")
	assertPlanContains("ListSubscriptionsPaged-state",
		`SELECT id FROM subscriptions WHERE 1=1 AND state=? ORDER BY updated_at DESC, id DESC LIMIT 20 OFFSET 0`,
		"idx_subscriptions_state_updated", "USE TEMP B-TREE", "active")
	assertPlanContains("ListSubscriptionsPaged-unfinished",
		`SELECT id FROM subscriptions WHERE 1=1 AND state != 'completed' ORDER BY updated_at DESC, id DESC LIMIT 20 OFFSET 0`,
		"idx_subscriptions_updated", "USE TEMP B-TREE")
	assertPlanContains("SubDownloadByLowerHash",
		`SELECT id FROM subscription_downloads WHERE LOWER(torrent_hash)=? AND status='downloading'`,
		"idx_sub_downloads_lower_hash", "", "abc123")
	assertPlanContains("SubDownloadJoinDownloadTasks",
		`SELECT sd.id, dt.organized, dt.progress `+subDownloadJoinFrom,
		"idx_download_tasks_lower_hash", "")
	assertPlanContains("ListSubscriptionDownloadsPaged-sort",
		`SELECT sd.id `+subDownloadJoinFrom+` WHERE 1=1 ORDER BY COALESCE(sd.completed_at, sd.downloaded_at) DESC, sd.id DESC LIMIT 20 OFFSET 0`,
		"idx_sub_downloads_sort", "USE TEMP B-TREE")
	assertPlanContains("ListSubscriptionDownloadsBySubID",
		`SELECT id FROM subscription_downloads WHERE subscription_id=? ORDER BY id DESC`,
		"idx_sub_downloads_sub", "USE TEMP B-TREE", 1)
	assertPlanContains("HasOrganizedSubscriptionDownload",
		`SELECT 1 FROM subscription_downloads WHERE subscription_id=? AND status='organized' LIMIT 1`,
		"idx_sub_downloads_sub", "", 1)

	// Douban sync history
	assertPlanContains("ListSyncedDoubanIDs",
		`SELECT douban_id FROM douban_sync_history WHERE user_id=? AND interest_type=?`,
		"COVERING INDEX idx_douban_sync_user_type", "", "u-0", "wish")

	// Brush torrent queries
	assertPlanContains("IsBrushTorrentHandled-enclosure",
		`SELECT 1 FROM brush_torrents WHERE enclosure = ? LIMIT 1`,
		"idx_brush_torrents_enclosure", "", "https://example.com/1")
	assertPlanContains("IsBrushTorrentHandled-mteam",
		`SELECT 1 FROM brush_torrents WHERE mteam_id = ? LIMIT 1`,
		"idx_brush_torrents_mteam", "", "12345")
	assertPlanContains("ListBrushTorrentsPaged-active",
		`SELECT id FROM brush_torrents WHERE 1=1 AND removed=0 ORDER BY id DESC LIMIT 20 OFFSET 0`,
		"idx_brush_torrents_removed_id", "USE TEMP B-TREE")
	assertPlanContains("ListBrushTorrentsPaged-task-active",
		`SELECT id, title FROM brush_torrents WHERE 1=1 AND removed=0 AND task_id=? ORDER BY id DESC LIMIT 20 OFFSET 0`,
		"idx_brush_torrents_task_removed_id", "USE TEMP B-TREE", 1)
	assertPlanContains("Maintenance-removed-brush",
		`SELECT id FROM brush_torrents WHERE removed=1 AND updated_at < ?`,
		"idx_brush_torrents_removed_upd", "", time.Now())

	// Emby items queries
	assertPlanContains("ListEmbyItemSummaries",
		`SELECT id, name FROM emby_items ORDER BY name ASC, id ASC`,
		"idx_emby_items_name_id", "USE TEMP B-TREE")
	assertPlanContains("ListEmbyItemsPaged-type",
		`SELECT id, name FROM emby_items WHERE 1=1 AND item_type=? ORDER BY name ASC, id ASC LIMIT 20 OFFSET 0`,
		"idx_emby_items_type_name", "USE TEMP B-TREE", "Movie")

	// Organize records queries
	assertPlanContains("ListOrganizeRecordsPaged-status",
		`SELECT id FROM organize_records WHERE 1=1 AND status=? ORDER BY id DESC LIMIT 20 OFFSET 0`,
		"idx_organize_records_status_id", "USE TEMP B-TREE", "success")
	assertPlanContains("HasOrganizedSource",
		`SELECT 1 FROM organize_records WHERE source_path=? AND `+organizedRecordPredicate+` LIMIT 1`,
		"COVERING INDEX idx_organize_records_source_mode", "", "/src/a.mkv")
	assertPlanContains("HasOrganizedSourcesBatch",
		`SELECT DISTINCT source_path FROM organize_records WHERE source_path IN (?, ?) AND `+organizedRecordPredicate,
		"COVERING INDEX idx_organize_records_source_mode", "USE TEMP B-TREE", "/src/item-001.mkv", "/src/item-002.mkv")
	assertPlanContains("ListOrganizedSources-all",
		`SELECT DISTINCT source_path FROM organize_records WHERE `+organizedRecordPredicate,
		"COVERING INDEX idx_organize_records_source_mode", "USE TEMP B-TREE")
	assertPlanContains("ListOrganizedSources-prefix",
		`SELECT DISTINCT source_path FROM organize_records WHERE source_path >= ? AND source_path < ? AND `+organizedRecordPredicate,
		"COVERING INDEX idx_organize_records_source_mode", "USE TEMP B-TREE", "/src/", "/src0")
	assertPlanContains("Maintenance-nonsucc-organize",
		`SELECT id FROM organize_records WHERE status != 'success' AND NOT (status = 'skipped' AND transfer_mode = 'exists') AND created_at < ?`,
		"idx_organize_records_nonsucc_cr", "", time.Now())

	// KV cache & audit reports queries
	assertPlanContains("PurgeExpiredCache-select",
		`SELECT key FROM kv_cache WHERE expires_at < ?`,
		"idx_kv_cache_expires", "", time.Now())
	assertPlanContains("GetLatestEmbyAuditReportID",
		`SELECT id FROM emby_audit_reports ORDER BY created_at DESC LIMIT 1`,
		"COVERING INDEX idx_emby_audit_reports_created_etag", "USE TEMP B-TREE")
	assertPlanContains("GetLatestEmbyAuditReportETag",
		`SELECT CASE WHEN etag != '' THEN etag ELSE id END FROM emby_audit_reports ORDER BY created_at DESC LIMIT 1`,
		"COVERING INDEX idx_emby_audit_reports_created_etag", "USE TEMP B-TREE")
}

func TestStoreNewPointBatchSummaryAndMaintenanceMethods(t *testing.T) {
	st, err := Open(filepath.Join(t.TempDir(), "methods.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	// --- Empty-table stats & audit report defaults ---
	if id, err := st.GetLatestEmbyAuditReportID(); err != nil || id != "" {
		t.Fatalf("empty GetLatestEmbyAuditReportID: id=%q err=%v", id, err)
	}
	if id, raw, err := st.GetLatestEmbyAuditReportRaw(); err != nil || id != "" || raw != nil {
		t.Fatalf("empty GetLatestEmbyAuditReportRaw: id=%q raw=%v err=%v", id, raw, err)
	}
	if bs, err := st.GetBrushDashboardStats(); err != nil || bs.TaskCount != 0 || bs.ActiveTorrents != 0 {
		t.Fatalf("empty GetBrushDashboardStats: %+v err=%v", bs, err)
	}
	if ds, err := st.GetDownloadDashboardStats(); err != nil || ds.SyncedTasks != 0 {
		t.Fatalf("empty GetDownloadDashboardStats: %+v err=%v", ds, err)
	}
	if osStats, err := st.GetRecentOrganizeStats(100); err != nil || osStats.RecentTotal != 0 {
		t.Fatalf("empty GetRecentOrganizeStats: %+v err=%v", osStats, err)
	}
	if list, total, stats, err := st.ListSubscriptionsPaged("", "", "", 20, 0); err != nil || len(list) != 0 || total != 0 || stats.Total != 0 {
		t.Fatalf("empty ListSubscriptionsPaged: len=%d total=%d stats=%+v err=%v", len(list), total, stats, err)
	}
	if list, total, stats, err := st.ListSubscriptionDownloadsPaged("", "", 20, 0); err != nil || len(list) != 0 || total != 0 || stats.Total != 0 {
		t.Fatalf("empty ListSubscriptionDownloadsPaged: len=%d total=%d stats=%+v err=%v", len(list), total, stats, err)
	}

	// --- 1. GetSubscription, SubtractSubscriptionEpisodes, GetSubscriptionStats, ListSubscriptionsPaged short-circuit ---
	if _, err := st.GetSubscription(9999); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("expected sql.ErrNoRows for missing GetSubscription, got %v", err)
	}
	sub1ID, err := st.UpsertSubscription(&model.Subscription{
		Title:           "三体",
		Year:            "2023",
		MediaType:       model.MediaTypeTV,
		TotalEpisodes:   5,
		MissingEpisodes: []int{1, 2, 3, 4, 5},
		State:           "active",
	})
	if err != nil {
		t.Fatalf("upsert sub1: %v", err)
	}
	sub2ID, err := st.UpsertSubscription(&model.Subscription{
		Title:     "Paused Show",
		MediaType: model.MediaTypeTV,
		State:     "paused",
	})
	if err != nil {
		t.Fatalf("upsert sub2: %v", err)
	}
	gotSub, err := st.GetSubscription(sub1ID)
	if err != nil || gotSub.Title != "三体" || len(gotSub.MissingEpisodes) != 5 {
		t.Fatalf("GetSubscription: got=%+v err=%v", gotSub, err)
	}
	// Empty episodes slice is a no-op
	if err := st.SubtractSubscriptionEpisodes(sub1ID, nil); err != nil {
		t.Fatalf("SubtractSubscriptionEpisodes(nil): %v", err)
	}
	// Subtract 3 episodes at once
	if err := st.SubtractSubscriptionEpisodes(sub1ID, []int{1, 3, 5}); err != nil {
		t.Fatalf("SubtractSubscriptionEpisodes([1,3,5]): %v", err)
	}
	gotSub, _ = st.GetSubscription(sub1ID)
	if gotSub.State != "active" || len(gotSub.MissingEpisodes) != 2 || gotSub.MissingEpisodes[0] != 2 || gotSub.MissingEpisodes[1] != 4 {
		t.Fatalf("unexpected remaining episodes: %+v", gotSub)
	}
	// Subtract remaining episodes -> transitions to completed
	if err := st.SubtractSubscriptionEpisodes(sub1ID, []int{2, 4}); err != nil {
		t.Fatalf("SubtractSubscriptionEpisodes([2,4]): %v", err)
	}
	gotSub, _ = st.GetSubscription(sub1ID)
	if gotSub.State != "completed" || gotSub.LastSearchStatus != "completed" || gotSub.CompletedAt.IsZero() || len(gotSub.MissingEpisodes) != 0 {
		t.Fatalf("expected completed subscription, got %+v", gotSub)
	}
	if err := st.SubtractSubscriptionEpisodes(99999, []int{1}); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("expected sql.ErrNoRows for missing sub, got %v", err)
	}

	subStats, err := st.GetSubscriptionStats()
	if err != nil || subStats.Total != 2 || subStats.Completed != 1 || subStats.Paused != 1 || subStats.Active != 0 {
		t.Fatalf("GetSubscriptionStats: %+v err=%v", subStats, err)
	}
	for _, tc := range []struct {
		state string
		want  int
	}{
		{"", 2},
		{"active", 0},
		{"completed", 1},
		{"paused", 1},
		{"custom_other", 0},
	} {
		_, tot, _, err := st.ListSubscriptionsPaged(tc.state, "", "", 10, 0)
		if err != nil || tot != tc.want {
			t.Fatalf("ListSubscriptionsPaged(state=%q): got total=%d want=%d err=%v", tc.state, tot, tc.want, err)
		}
	}

	// --- 2. ListSubscriptionDownloadsBySubID & HasOrganizedSubscriptionDownload & Paged short-circuit ---
	if has, err := st.HasOrganizedSubscriptionDownload(sub1ID); err != nil || has {
		t.Fatalf("expected HasOrganizedSubscriptionDownload=false initially, got %v err=%v", has, err)
	}
	_, err = st.AddSubscriptionDownload(&model.SubscriptionDownload{
		SubscriptionID: sub1ID, Title: "三体 E01", MediaType: model.MediaTypeTV, TorrentHash: "SUBHASH1", Status: "downloading",
	})
	if err != nil {
		t.Fatalf("AddSubscriptionDownload 1: %v", err)
	}
	_, err = st.AddSubscriptionDownload(&model.SubscriptionDownload{
		SubscriptionID: sub1ID, Title: "三体 E02", MediaType: model.MediaTypeTV, TorrentHash: "SUBHASH2", Status: "organized",
	})
	if err != nil {
		t.Fatalf("AddSubscriptionDownload 2: %v", err)
	}
	_, err = st.AddSubscriptionDownload(&model.SubscriptionDownload{
		SubscriptionID: sub2ID, Title: "Other", MediaType: model.MediaTypeMovie, TorrentHash: "SUBHASH3", Status: "completed",
	})
	if err != nil {
		t.Fatalf("AddSubscriptionDownload 3: %v", err)
	}
	sub1DLs, err := st.ListSubscriptionDownloadsBySubID(sub1ID)
	if err != nil || len(sub1DLs) != 2 {
		t.Fatalf("ListSubscriptionDownloadsBySubID: len=%d err=%v", len(sub1DLs), err)
	}
	if has, err := st.HasOrganizedSubscriptionDownload(sub1ID); err != nil || !has {
		t.Fatalf("expected HasOrganizedSubscriptionDownload(sub1)=true, got %v err=%v", has, err)
	}
	if has, err := st.HasOrganizedSubscriptionDownload(sub2ID); err != nil || has {
		t.Fatalf("expected HasOrganizedSubscriptionDownload(sub2)=false, got %v err=%v", has, err)
	}
	for _, tc := range []struct {
		status string
		want   int
	}{
		{"", 3},
		{"all", 3},
		{"downloading", 1},
		{"completed", 1},
		{"organized", 1},
		{"done", 2},
	} {
		_, tot, _, err := st.ListSubscriptionDownloadsPaged(tc.status, "", 10, 0)
		if err != nil || tot != tc.want {
			t.Fatalf("ListSubscriptionDownloadsPaged(status=%q): got total=%d want=%d err=%v", tc.status, tot, tc.want, err)
		}
	}

	// --- 3. SyncDownloadTasksBatch, ListProtectedDownloadHashes, DeleteDownloadTasksBatch, GetDownloadDashboardStats ---
	now := time.Now()
	// Pre-seed tasks to exercise pruning, pending deletion, protection, and sub status transitions.
	_ = st.UpsertDownloadTask(&model.DownloadTask{Hash: "old-gone", Name: "Gone", Source: "manual", Progress: 1.0, State: "stalledUP", Protected: true})
	_ = st.UpsertDownloadTask(&model.DownloadTask{Hash: "pending-reconciled", Name: "RecPending", Source: "subscribe", CreatedAt: now})
	_ = st.UpsertDownloadTask(&model.DownloadTask{Hash: "pending-stale", Name: "StalePending", Source: "subscribe", CreatedAt: now.Add(-2 * time.Hour)})
	_ = st.UpsertDownloadTask(&model.DownloadTask{Hash: "pending-fresh", Name: "FreshPending", Source: "subscribe", CreatedAt: now})
	_ = st.UpsertDownloadTask(&model.DownloadTask{Hash: "subhash1", Name: "Sub1", Source: "subscribe", Progress: 0.5, State: "downloading", Protected: false})

	completedAt := now.Add(-5 * time.Minute).Truncate(time.Second)
	err = st.SyncDownloadTasksBatch(DownloadSyncBatchInput{
		Tasks: []*model.DownloadTask{
			{Hash: "SUBHASH1", Name: "Sub1", Source: "subscribe", Progress: 1.0, State: "stalledUP", Organized: false},
			{Hash: "SUBHASH2", Name: "Sub2", Source: "subscribe", Progress: 1.0, State: "stalledUP", Organized: true},
			{Hash: "BRUSHHASH1", Name: "Brush1", Source: "brush", Progress: 1.0, State: "stalledUP", Organized: false},
			{Hash: "DELME1", Name: "DelMe1", Source: "manual", Progress: 0.3, State: "downloading"},
			{Hash: "DELME2", Name: "DelMe2", Source: "manual", Progress: 0.3, State: "downloading"},
		},
		ProtectedHashes:     []string{"SUBHASH1"},
		DeletePendingHashes: []string{"PENDING-RECONCILED"},
		CompletedHashes:     []string{"SUBHASH1", "SUBHASH2", "BRUSHHASH1"},
		CompletedAt:         completedAt,
		ActiveHashes: map[string]struct{}{
			"subhash1":   {},
			"subhash2":   {},
			"brushhash1": {},
			"delme1":     {},
			"delme2":     {},
		},
	})
	if err != nil {
		t.Fatalf("SyncDownloadTasksBatch: %v", err)
	}

	// Verify pending-reconciled and pending-stale deleted; pending-fresh preserved; old-gone marked removed & unprotected.
	if _, err := st.GetDownloadTaskByHash("pending-reconciled"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("expected pending-reconciled deleted, got err=%v", err)
	}
	if _, err := st.GetDownloadTaskByHash("pending-stale"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("expected pending-stale deleted, got err=%v", err)
	}
	if _, err := st.GetDownloadTaskByHash("pending-fresh"); err != nil {
		t.Fatalf("expected pending-fresh preserved, got err=%v", err)
	}
	oldGone, err := st.GetDownloadTaskByHash("old-gone")
	if err != nil || oldGone.State != "removed" || oldGone.Protected {
		t.Fatalf("expected old-gone state=removed protected=false, got %+v err=%v", oldGone, err)
	}

	// Verify subscription_downloads: subhash1 transitioned downloading -> completed; subhash2 remained organized!
	sub1DLs, err = st.ListSubscriptionDownloadsBySubID(sub1ID)
	if err != nil || len(sub1DLs) != 2 {
		t.Fatalf("ListSubscriptionDownloadsBySubID after sync: len=%d err=%v", len(sub1DLs), err)
	}
	statusByHash := map[string]string{}
	for _, sd := range sub1DLs {
		statusByHash[sd.TorrentHash] = sd.Status
	}
	if statusByHash["subhash1"] != "completed" || statusByHash["subhash2"] != "organized" {
		t.Fatalf("unexpected sub download statuses after batch sync: %+v", statusByHash)
	}

	// Verify ListProtectedDownloadHashes
	protSet, err := st.ListProtectedDownloadHashes()
	if err != nil || len(protSet) != 1 {
		t.Fatalf("ListProtectedDownloadHashes: got %+v err=%v", protSet, err)
	}
	if _, ok := protSet["subhash1"]; !ok {
		t.Fatalf("expected subhash1 in protected hashes, got %+v", protSet)
	}

	// Verify DeleteDownloadTasksBatch
	if err := st.DeleteDownloadTasksBatch([]string{"DELME1", "delme2", "delme1", ""}); err != nil {
		t.Fatalf("DeleteDownloadTasksBatch: %v", err)
	}
	if _, err := st.GetDownloadTaskByHash("delme1"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("expected delme1 deleted, got %v", err)
	}
	if _, err := st.GetDownloadTaskByHash("delme2"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("expected delme2 deleted, got %v", err)
	}

	// Verify ActiveHashes: nil does NOT prune existing rows
	if err := st.SyncDownloadTasksBatch(DownloadSyncBatchInput{
		Tasks:        []*model.DownloadTask{{Hash: "subhash1", Name: "Sub1-v2", Source: "subscribe", Progress: 1.0, State: "stalledUP"}},
		ActiveHashes: nil,
	}); err != nil {
		t.Fatalf("SyncDownloadTasksBatch(nil ActiveHashes): %v", err)
	}
	if dt, err := st.GetDownloadTaskByHash("subhash2"); err != nil || dt.State == "removed" {
		t.Fatalf("expected subhash2 untouched when ActiveHashes=nil, got %+v err=%v", dt, err)
	}

	// Verify GetDownloadDashboardStats:
	// Surviving rows: old-gone (removed), pending-fresh (0), subhash1 (completed non-brush unorganized), subhash2 (organized), brushhash1 (completed brush)
	// => SyncedTasks=5, OrganizedTasks=1, PendingOrganize=1 (only subhash1!)
	dlDash, err := st.GetDownloadDashboardStats()
	if err != nil || dlDash.SyncedTasks != 5 || dlDash.OrganizedTasks != 1 || dlDash.PendingOrganize != 1 {
		t.Fatalf("GetDownloadDashboardStats: got %+v err=%v", dlDash, err)
	}

	// --- 4. Brush batch updates, chunked FindHandledBrushTorrents, IsBrushTorrentHandled, GetBrushDashboardStats ---
	btTask1, err := st.UpsertBrushTask(&model.BrushTask{Name: "ActiveTask", State: "Y"})
	if err != nil {
		t.Fatalf("upsert brush task 1: %v", err)
	}
	btTask2, err := st.UpsertBrushTask(&model.BrushTask{Name: "StoppedTask", State: "N"})
	if err != nil {
		t.Fatalf("upsert brush task 2: %v", err)
	}
	bt1ID, _ := st.AddBrushTorrent(&model.BrushTorrent{TaskID: btTask1, MTeamID: "mt-1", Enclosure: "enc-1", Title: "B1", Hash: "bh1"})
	bt2ID, _ := st.AddBrushTorrent(&model.BrushTorrent{TaskID: btTask1, MTeamID: "mt-2", Enclosure: "enc-2", Title: "B2", Hash: "bh2"})

	if err := st.UpdateBrushTorrentStatesBatch(
		[]BrushTorrentStateUpdate{
			{ID: bt1ID, SpeedLimited: true, Removed: false, Uploaded: 1000, Downloaded: 500},
			{ID: bt2ID, SpeedLimited: false, Removed: true, Uploaded: 2000, Downloaded: 1000},
		},
		map[int64]BrushTaskStatsDelta{
			btTask1: {DLCount: 2, RMCount: 1, DLBytes: 1500, UPBytes: 3000},
			btTask2: {}, // zero delta skipped cleanly
		},
	); err != nil {
		t.Fatalf("UpdateBrushTorrentStatesBatch: %v", err)
	}
	t1After, err := st.GetBrushTask(btTask1)
	if err != nil || t1After.DownloadCount != 2 || t1After.RemoveCount != 1 || t1After.DownloadBytes != 1500 || t1After.UploadBytes != 3000 {
		t.Fatalf("unexpected btTask1 stats after batch: %+v err=%v", t1After, err)
	}
	bDash, err := st.GetBrushDashboardStats()
	if err != nil || bDash.TaskCount != 2 || bDash.ActiveTasks != 1 || bDash.ActiveTorrents != 1 || bDash.UploadBytes != 3000 || bDash.DownloadBytes != 1500 || bDash.DownloadCount != 2 || bDash.RemoveCount != 1 {
		t.Fatalf("GetBrushDashboardStats: got %+v err=%v", bDash, err)
	}

	// Test IsBrushTorrentHandled branches
	if ok, err := st.IsBrushTorrentHandled("", ""); err != nil || ok {
		t.Fatalf("IsBrushTorrentHandled('', ''): ok=%v err=%v", ok, err)
	}
	if ok, err := st.IsBrushTorrentHandled("enc-1", ""); err != nil || !ok {
		t.Fatalf("IsBrushTorrentHandled(enc-1, ''): ok=%v err=%v", ok, err)
	}
	if ok, err := st.IsBrushTorrentHandled("", "mt-2"); err != nil || !ok {
		t.Fatalf("IsBrushTorrentHandled('', mt-2): ok=%v err=%v", ok, err)
	}
	if ok, err := st.IsBrushTorrentHandled("miss", "mt-2"); err != nil || !ok {
		t.Fatalf("IsBrushTorrentHandled(miss, mt-2): ok=%v err=%v", ok, err)
	}
	if ok, err := st.IsBrushTorrentHandled("miss", "miss-mt"); err != nil || ok {
		t.Fatalf("IsBrushTorrentHandled(miss, miss-mt): ok=%v err=%v", ok, err)
	}

	// Test FindHandledBrushTorrents across chunk boundary (> 400 elements)
	enclosures := make([]string, 0, 500)
	mteamIDs := make([]string, 0, 450)
	for i := 0; i < 480; i++ {
		enclosures = append(enclosures, fmt.Sprintf("miss-enc-%d", i))
	}
	enclosures = append(enclosures, "enc-1", "enc-2", "enc-1", "")
	for i := 0; i < 440; i++ {
		mteamIDs = append(mteamIDs, fmt.Sprintf("miss-mt-%d", i))
	}
	mteamIDs = append(mteamIDs, "mt-2", "")

	hEnc, hMT, err := st.FindHandledBrushTorrents(enclosures, mteamIDs)
	if err != nil {
		t.Fatalf("FindHandledBrushTorrents: %v", err)
	}
	if len(hEnc) != 2 || len(hMT) != 1 {
		t.Fatalf("FindHandledBrushTorrents unexpected sizes: enc=%+v mt=%+v", hEnc, hMT)
	}
	if _, ok := hEnc["enc-1"]; !ok {
		t.Fatalf("missing enc-1 in handledEnc")
	}
	if _, ok := hEnc["enc-2"]; !ok {
		t.Fatalf("missing enc-2 in handledEnc")
	}
	if _, ok := hMT["mt-2"]; !ok {
		t.Fatalf("missing mt-2 in handledMT")
	}

	// --- 5. ListSyncedDoubanIDs ---
	_ = st.RecordDoubanSync(model.DoubanItem{DoubanID: "d1", UserID: "u1", InterestType: "wish", Title: "M1"}, "subscribed")
	_ = st.RecordDoubanSync(model.DoubanItem{DoubanID: "d2", UserID: "u1", InterestType: "wish", Title: "M2"}, "in_emby")
	_ = st.RecordDoubanSync(model.DoubanItem{DoubanID: "d3", UserID: "u1", InterestType: "do", Title: "M3"}, "subscribed")
	_ = st.RecordDoubanSync(model.DoubanItem{DoubanID: "d4", UserID: "u2", InterestType: "wish", Title: "M4"}, "subscribed")
	syncedIDs, err := st.ListSyncedDoubanIDs("u1", "wish")
	if err != nil || len(syncedIDs) != 2 {
		t.Fatalf("ListSyncedDoubanIDs: got %+v err=%v", syncedIDs, err)
	}
	if _, ok := syncedIDs["d1"]; !ok {
		t.Fatalf("expected d1 in syncedIDs")
	}
	if _, ok := syncedIDs["d2"]; !ok {
		t.Fatalf("expected d2 in syncedIDs")
	}
	if synced, err := st.IsDoubanItemSynced("d1", "u1", "wish"); err != nil || !synced {
		t.Fatalf("IsDoubanItemSynced(d1): %v %v", synced, err)
	}
	if synced, err := st.IsDoubanItemSynced("d999", "u1", "wish"); err != nil || synced {
		t.Fatalf("IsDoubanItemSynced(d999): %v %v", synced, err)
	}

	// --- 6. AddOrganizeRecordsBatch, HasOrganizedSource, ListOrganizedSources (with %/_ and Unicode), GetRecentOrganizeStats ---
	recs := []*model.OrganizeRecord{
		{RunID: "r1", SourceType: "qb", SourcePath: "/media/100%_movies/a.mkv", Status: "success", UsedAI: true},
		{RunID: "r1", SourceType: "qb", SourcePath: "/media/1000_movies/b.mkv", Status: "success", UsedAI: false},
		{RunID: "r1", SourceType: "qb", SourcePath: "/media/中文目录/c.mkv", Status: "success", UsedAI: true},
		{RunID: "r1", SourceType: "qb", SourcePath: "/media/中文目录/fail.mkv", Status: "failed", UsedAI: false},
		{RunID: "r1", SourceType: "qb", SourcePath: "/media/other/skip.mkv", Status: "skipped", UsedAI: true},
	}
	if err := st.AddOrganizeRecordsBatch(recs); err != nil {
		t.Fatalf("AddOrganizeRecordsBatch: %v", err)
	}
	for i, r := range recs {
		if r.ID == 0 {
			t.Fatalf("expected recs[%d].ID populated by AddOrganizeRecordsBatch", i)
		}
	}
	if ok, err := st.HasOrganizedSource("/media/100%_movies/a.mkv"); err != nil || !ok {
		t.Fatalf("HasOrganizedSource success path: ok=%v err=%v", ok, err)
	}
	if ok, err := st.HasOrganizedSource("/media/中文目录/fail.mkv"); err != nil || ok {
		t.Fatalf("HasOrganizedSource failed path should be false: ok=%v err=%v", ok, err)
	}

	allOrg, err := st.ListOrganizedSources("")
	if err != nil || len(allOrg) != 3 {
		t.Fatalf("ListOrganizedSources(''): got %+v err=%v", allOrg, err)
	}
	// Prefix with % and _ must NOT match /media/1000_movies/b.mkv!
	pctOrg, err := st.ListOrganizedSources("/media/100%_movies/")
	if err != nil || len(pctOrg) != 1 {
		t.Fatalf("ListOrganizedSources('/media/100%%_movies/'): got %+v err=%v", pctOrg, err)
	}
	if _, ok := pctOrg["/media/100%_movies/a.mkv"]; !ok {
		t.Fatalf("expected /media/100%%_movies/a.mkv in pctOrg")
	}
	// Unicode prefix
	zhOrg, err := st.ListOrganizedSources("/media/中文目录")
	if err != nil || len(zhOrg) != 1 {
		t.Fatalf("ListOrganizedSources('/media/中文目录'): got %+v err=%v", zhOrg, err)
	}
	if _, ok := zhOrg["/media/中文目录/c.mkv"]; !ok {
		t.Fatalf("expected /media/中文目录/c.mkv in zhOrg")
	}

	// GetRecentOrganizeStats(3) should examine ONLY the 3 newest records (c.mkv success+AI, fail.mkv failed, skip.mkv skipped+AI).
	recent3, err := st.GetRecentOrganizeStats(3)
	if err != nil || recent3.RecentTotal != 3 || recent3.RecentSuccess != 1 || recent3.RecentFailed != 1 || recent3.RecentAIUsed != 2 {
		t.Fatalf("GetRecentOrganizeStats(3): got %+v err=%v", recent3, err)
	}
	recentAll, err := st.GetRecentOrganizeStats(100)
	if err != nil || recentAll.RecentTotal != 5 || recentAll.RecentSuccess != 3 || recentAll.RecentFailed != 1 || recentAll.RecentAIUsed != 3 {
		t.Fatalf("GetRecentOrganizeStats(100): got %+v err=%v", recentAll, err)
	}

	// --- 7. BatchUpdateEmbyItemTags & ListEmbyItemSummaries ---
	embySeed := []model.EmbyItem{
		{ID: "em1", Name: "Alpha", OrigTitle: "Alpha Orig", ItemType: "Series", Year: "2024", TMDBID: "101", IMDbID: "tt1", Path: "/emby/alpha", LibraryName: "TV", Status: "Ended", Episodes: []string{"S01E01", "S01E02"}, Tags: []string{"old"}, Genres: []string{"Sci-Fi"}},
		{ID: "em2", Name: "Beta", ItemType: "Movie", Year: "2025", TMDBID: "102", Path: "/emby/beta", LibraryName: "Movies", Tags: []string{"t0"}},
	}
	if err := st.ReplaceEmbyItems(embySeed); err != nil {
		t.Fatalf("ReplaceEmbyItems: %v", err)
	}
	if err := st.BatchUpdateEmbyItemTags(map[string][]string{
		"em1": {"教育", "科幻"},
		"em2": nil,
		"  ":  {"ignored"},
	}); err != nil {
		t.Fatalf("BatchUpdateEmbyItemTags: %v", err)
	}
	fullEmby, err := st.ListEmbyItems("", 10)
	if err != nil || len(fullEmby) != 2 || len(fullEmby[0].Tags) != 2 || len(fullEmby[1].Tags) != 0 {
		t.Fatalf("unexpected emby items after BatchUpdateEmbyItemTags: %+v err=%v", fullEmby, err)
	}
	summaries, err := st.ListEmbyItemSummaries()
	if err != nil || len(summaries) != 2 {
		t.Fatalf("ListEmbyItemSummaries: len=%d err=%v", len(summaries), err)
	}
	if summaries[0].ID != "em1" || summaries[0].OrigTitle != "Alpha Orig" || summaries[0].TMDBID != "101" || summaries[0].Status != "Ended" {
		t.Fatalf("ListEmbyItemSummaries missing core metadata: %+v", summaries[0])
	}
	if len(summaries[0].Episodes) != 0 || len(summaries[0].Tags) != 0 || len(summaries[0].Genres) != 0 {
		t.Fatalf("ListEmbyItemSummaries should NOT load Episodes/Tags/Genres: %+v", summaries[0])
	}

	// --- 8. GetLatestEmbyAuditReportID, GetLatestEmbyAuditReportETag & GetLatestEmbyAuditReportRaw ---
	rep1 := &model.EmbyAuditReport{ID: "rep-older", FinishedAt: now.Add(-time.Hour), Summary: model.EmbyAuditSummary{Headline: "old"}}
	rep2 := &model.EmbyAuditReport{ID: "rep-newer", FinishedAt: now, Summary: model.EmbyAuditSummary{Headline: "new", TotalItems: 42}}
	if err := st.SaveEmbyAuditReport(rep1); err != nil {
		t.Fatalf("SaveEmbyAuditReport rep1: %v", err)
	}
	if err := st.SaveEmbyAuditReport(rep2); err != nil {
		t.Fatalf("SaveEmbyAuditReport rep2: %v", err)
	}
	latestID, err := st.GetLatestEmbyAuditReportID()
	if err != nil || latestID != "rep-newer" {
		t.Fatalf("GetLatestEmbyAuditReportID: got %q err=%v", latestID, err)
	}
	latestETag, err := st.GetLatestEmbyAuditReportETag()
	if err != nil || !strings.HasPrefix(latestETag, "rep-newer-") {
		t.Fatalf("GetLatestEmbyAuditReportETag: got %q err=%v", latestETag, err)
	}
	rawETag, rawBytes, err := st.GetLatestEmbyAuditReportRaw()
	if err != nil || rawETag != latestETag || len(rawBytes) == 0 {
		t.Fatalf("GetLatestEmbyAuditReportRaw: etag=%q want=%q len=%d err=%v", rawETag, latestETag, len(rawBytes), err)
	}
	var decoded model.EmbyAuditReport
	if err := json.Unmarshal(rawBytes, &decoded); err != nil || decoded.ID != "rep-newer" || decoded.Summary.TotalItems != 42 {
		t.Fatalf("raw audit report JSON mismatch: decoded=%+v err=%v", decoded, err)
	}

	// --- 9. PurgeExpiredCache & RunMaintenance ---
	// Seed expired + live kv_cache
	_ = st.CacheSet("exp1", "v", -2*time.Hour)
	_ = st.CacheSet("exp2", "v", -time.Minute)
	_ = st.CacheSet("alive1", "v", time.Hour)
	purged, err := st.PurgeExpiredCache()
	if err != nil || purged != 2 {
		t.Fatalf("PurgeExpiredCache: purged=%d err=%v", purged, err)
	}
	if _, ok := st.CacheGet("alive1"); !ok {
		t.Fatalf("expected alive1 to survive PurgeExpiredCache")
	}

	// Seed aged and fresh rows for RunMaintenance
	_ = st.CacheSet("exp3", "v", -time.Minute)
	// download_tasks: 1 old removed (35d), 1 recent removed (5d), 1 old active (60d)
	_, err = st.db.Exec(`INSERT INTO download_tasks (hash, name, source, media_type, state, created_at, updated_at) VALUES
		('rm-old', 'OldRm', 'manual', 'movie', 'removed', ?, ?),
		('rm-new', 'NewRm', 'manual', 'movie', 'removed', ?, ?),
		('act-old', 'OldAct', 'manual', 'movie', 'stalledUP', ?, ?)`,
		now.Add(-40*24*time.Hour), now.Add(-35*24*time.Hour),
		now.Add(-10*24*time.Hour), now.Add(-5*24*time.Hour),
		now.Add(-65*24*time.Hour), now.Add(-60*24*time.Hour),
	)
	if err != nil {
		t.Fatalf("seed maintenance download_tasks: %v", err)
	}
	// brush_torrents: 1 old removed (200d), 1 recent removed (30d), 1 old active (200d)
	_, err = st.db.Exec(`INSERT INTO brush_torrents (task_id, mteam_id, title, removed, created_at, updated_at) VALUES
		(?, 'm-old-rm', 'OldRm', 1, ?, ?),
		(?, 'm-new-rm', 'NewRm', 1, ?, ?),
		(?, 'm-old-act', 'OldAct', 0, ?, ?)`,
		btTask1, now.Add(-210*24*time.Hour), now.Add(-200*24*time.Hour),
		btTask1, now.Add(-40*24*time.Hour), now.Add(-30*24*time.Hour),
		btTask1, now.Add(-210*24*time.Hour), now.Add(-200*24*time.Hour),
	)
	if err != nil {
		t.Fatalf("seed maintenance brush_torrents: %v", err)
	}
	// organize_records: 2 old non-success (failed + skipped @ 100d), 1 recent failed (10d), 1 old success (200d)
	if err := st.AddOrganizeRecordsBatch([]*model.OrganizeRecord{
		{RunID: "m", SourcePath: "/old/fail", Status: "failed", CreatedAt: now.Add(-100 * 24 * time.Hour)},
		{RunID: "m", SourcePath: "/old/skip", Status: "skipped", CreatedAt: now.Add(-100 * 24 * time.Hour)},
		{RunID: "m", SourcePath: "/new/fail", Status: "failed", CreatedAt: now.Add(-10 * 24 * time.Hour)},
		{RunID: "m", SourcePath: "/old/ok", Status: "success", CreatedAt: now.Add(-200 * 24 * time.Hour)},
	}); err != nil {
		t.Fatalf("seed maintenance organize_records: %v", err)
	}

	mRes, err := st.RunMaintenance(context.Background())
	if err != nil {
		t.Fatalf("RunMaintenance: %v", err)
	}
	if mRes.ExpiredCacheDeleted != 1 || mRes.OldRemovedDownloadsDeleted != 1 || mRes.OldRemovedBrushDeleted != 1 || mRes.OldNonSuccessOrgDeleted != 2 {
		t.Fatalf("unexpected MaintenanceResult: %+v", mRes)
	}
	// Verify surviving rows
	if _, err := st.GetDownloadTaskByHash("rm-old"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("expected rm-old deleted")
	}
	if _, err := st.GetDownloadTaskByHash("rm-new"); err != nil {
		t.Fatalf("expected rm-new kept: %v", err)
	}
	if _, err := st.GetDownloadTaskByHash("act-old"); err != nil {
		t.Fatalf("expected act-old kept: %v", err)
	}
	if ok, err := st.HasOrganizedSource("/old/ok"); err != nil || !ok {
		t.Fatalf("expected old success organize_record preserved: ok=%v err=%v", ok, err)
	}
	if ok, err := st.IsBrushTorrentHandled("", "m-old-rm"); err != nil || ok {
		t.Fatalf("expected m-old-rm deleted: ok=%v err=%v", ok, err)
	}
	if ok, err := st.IsBrushTorrentHandled("", "m-old-act"); err != nil || !ok {
		t.Fatalf("expected m-old-act preserved: ok=%v err=%v", ok, err)
	}
}

func TestEmbyAuditReportETagMutationAndLegacyFallback(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "audit-etag.db")

	// 1. Simulate a pre-migration DB whose emby_audit_reports table lacks the etag column.
	legacyDB, err := sql.Open("sqlite", sqliteWriterDSN(dbPath))
	if err != nil {
		t.Fatalf("open legacy sqlite: %v", err)
	}
	if _, err := legacyDB.Exec(`CREATE TABLE emby_audit_reports (
		id TEXT PRIMARY KEY,
		created_at DATETIME NOT NULL,
		report_json TEXT NOT NULL
	)`); err != nil {
		_ = legacyDB.Close()
		t.Fatalf("create legacy table: %v", err)
	}
	legacyTime := time.Now().Add(-2 * time.Hour).Truncate(time.Second)
	if _, err := legacyDB.Exec(`INSERT INTO emby_audit_reports (id, created_at, report_json) VALUES (?, ?, ?)`,
		"legacy-audit-1", legacyTime, `{"id":"legacy-audit-1","summary":{"total_items":3}}`); err != nil {
		_ = legacyDB.Close()
		t.Fatalf("insert legacy audit row: %v", err)
	}
	_ = legacyDB.Close()

	// Opening through Store must idempotently add etag column and fall back to id for legacy rows.
	st, err := Open(dbPath)
	if err != nil {
		t.Fatalf("open store over legacy schema: %v", err)
	}
	defer st.Close()

	etagLegacy, err := st.GetLatestEmbyAuditReportETag()
	if err != nil || etagLegacy != "legacy-audit-1" {
		t.Fatalf("expected legacy ETag fallback to id 'legacy-audit-1', got %q err=%v", etagLegacy, err)
	}
	rawETagLegacy, rawBytesLegacy, err := st.GetLatestEmbyAuditReportRaw()
	if err != nil || rawETagLegacy != "legacy-audit-1" || len(rawBytesLegacy) == 0 {
		t.Fatalf("expected legacy raw fallback to id 'legacy-audit-1', got etag=%q len=%d err=%v", rawETagLegacy, len(rawBytesLegacy), err)
	}

	// 2. Empty DB returns ("", nil)
	emptySt, err := Open(filepath.Join(dir, "empty-audit.db"))
	if err != nil {
		t.Fatalf("open empty store: %v", err)
	}
	defer emptySt.Close()
	if etag, err := emptySt.GetLatestEmbyAuditReportETag(); err != nil || etag != "" {
		t.Fatalf("expected empty ETag on empty store, got %q err=%v", etag, err)
	}

	// 3. Save a report, verify ETag format, determinism, and in-place mutation invalidation.
	now := time.Now().Truncate(time.Second)
	rep := &model.EmbyAuditReport{
		ID:         "audit-mutable-1",
		StartedAt:  now,
		FinishedAt: now,
		Summary:    model.EmbyAuditSummary{TotalItems: 10, Headline: "initial scan"},
	}
	if err := st.SaveEmbyAuditReport(rep); err != nil {
		t.Fatalf("SaveEmbyAuditReport v1: %v", err)
	}
	etagV1, err := st.GetLatestEmbyAuditReportETag()
	if err != nil || !strings.HasPrefix(etagV1, "audit-mutable-1-") || len(etagV1) != len("audit-mutable-1-")+16 {
		t.Fatalf("unexpected v1 ETag: %q err=%v", etagV1, err)
	}
	rawETagV1, _, err := st.GetLatestEmbyAuditReportRaw()
	if err != nil || rawETagV1 != etagV1 {
		t.Fatalf("GetLatestEmbyAuditReportRaw ETag mismatch: raw=%q etag=%q err=%v", rawETagV1, etagV1, err)
	}

	// Re-saving identical report keeps exact same ETag.
	if err := st.SaveEmbyAuditReport(rep); err != nil {
		t.Fatalf("SaveEmbyAuditReport identical: %v", err)
	}
	etagV1Repeat, err := st.GetLatestEmbyAuditReportETag()
	if err != nil || etagV1Repeat != etagV1 {
		t.Fatalf("expected identical ETag on identical report, got %q vs %q err=%v", etagV1Repeat, etagV1, err)
	}

	// Mutating report content in-place under the SAME report.ID MUST produce a new ETag.
	repMut := *rep
	repMut.Summary.Headline = "after tag apply"
	repMut.Summary.TotalItems = 11
	if err := st.SaveEmbyAuditReport(&repMut); err != nil {
		t.Fatalf("SaveEmbyAuditReport v2: %v", err)
	}
	idAfterMut, err := st.GetLatestEmbyAuditReportID()
	if err != nil || idAfterMut != "audit-mutable-1" {
		t.Fatalf("expected ID unchanged after in-place mutation, got %q err=%v", idAfterMut, err)
	}
	etagV2, err := st.GetLatestEmbyAuditReportETag()
	if err != nil || !strings.HasPrefix(etagV2, "audit-mutable-1-") || etagV2 == etagV1 {
		t.Fatalf("expected ETag to change on in-place mutation: v1=%q v2=%q err=%v", etagV1, etagV2, err)
	}
	rawETagV2, rawBytesV2, err := st.GetLatestEmbyAuditReportRaw()
	if err != nil || rawETagV2 != etagV2 {
		t.Fatalf("GetLatestEmbyAuditReportRaw v2 mismatch: raw=%q etag=%q err=%v", rawETagV2, etagV2, err)
	}
	var decoded model.EmbyAuditReport
	if err := json.Unmarshal(rawBytesV2, &decoded); err != nil || decoded.Summary.Headline != "after tag apply" {
		t.Fatalf("unexpected mutated payload: %+v err=%v", decoded, err)
	}
}

func TestReplaceEmbyItemsIncrementalDiff(t *testing.T) {
	st, err := Open(filepath.Join(t.TempDir(), "emby-diff.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	// Seed 3 initial items.
	initial := []model.EmbyItem{
		{ID: "e1", Name: "Unchanged Movie", ItemType: "Movie", Year: "2024", TMDBID: "100", Path: "/m/e1.mkv", LibraryName: "Movies", Episodes: nil, Tags: []string{}, Genres: nil, Status: ""},
		{ID: "e2", Name: "Will Update", ItemType: "Series", Year: "2023", TMDBID: "200", Path: "/tv/e2", LibraryName: "TV", Episodes: []string{"S01E01"}, Tags: []string{"sci-fi"}, Genres: []string{"Drama"}, Status: "Continuing"},
		{ID: "e3", Name: "Will Delete", ItemType: "Movie", Year: "2022", Path: "/m/e3.mkv", LibraryName: "Movies"},
	}
	if err := st.ReplaceEmbyItems(initial); err != nil {
		t.Fatalf("initial ReplaceEmbyItems: %v", err)
	}

	// Backdate all updated_at timestamps to 1 hour ago so any touched row is immediately detectable.
	oldTS := time.Now().Add(-time.Hour).UTC().Truncate(time.Second)
	if _, err := st.db.Exec(`UPDATE emby_items SET updated_at=?`, oldTS); err != nil {
		t.Fatalf("backdate emby_items updated_at: %v", err)
	}
	getUpdatedAt := func(id string) time.Time {
		t.Helper()
		var ts time.Time
		if err := st.readDB.QueryRow(`SELECT updated_at FROM emby_items WHERE id=?`, id).Scan(&ts); err != nil {
			t.Fatalf("read updated_at for %s: %v", id, err)
		}
		return ts
	}
	e1OldTS := getUpdatedAt("e1")

	// Incremental sync: e1 unchanged (nil/empty slices must match "[]"), e2 updated, e3 removed, e4 added (with duplicate ID last-wins).
	next := []model.EmbyItem{
		{ID: "e1", Name: "Unchanged Movie", ItemType: "Movie", Year: "2024", TMDBID: "100", Path: "/m/e1.mkv", LibraryName: "Movies", Episodes: []string{}, Tags: nil, Genres: []string{}, Status: ""},
		{ID: "e2", Name: "Will Update", ItemType: "Series", Year: "2023", TMDBID: "200", Path: "/tv/e2", LibraryName: "TV", Episodes: []string{"S01E01", "S01E02"}, Tags: []string{"sci-fi"}, Genres: []string{"Drama"}, Status: "Ended"},
		{ID: "e4", Name: "Dup First", ItemType: "Movie", Year: "2025"},
		{ID: "e4", Name: "Dup Last Wins", ItemType: "Movie", Year: "2025", Tags: []string{"new"}},
	}
	if err := st.ReplaceEmbyItems(next); err != nil {
		t.Fatalf("incremental ReplaceEmbyItems: %v", err)
	}

	// e1 must NOT have been rewritten (updated_at unchanged).
	if got := getUpdatedAt("e1"); !got.Equal(e1OldTS) {
		t.Fatalf("expected unchanged item e1 updated_at preserved (%v), got %v", e1OldTS, got)
	}
	// e2 must have been updated (updated_at advanced).
	if got := getUpdatedAt("e2"); !got.After(e1OldTS) {
		t.Fatalf("expected modified item e2 updated_at advanced past %v, got %v", e1OldTS, got)
	}
	items, err := st.ListEmbyItems("", 20)
	if err != nil || len(items) != 3 {
		t.Fatalf("expected 3 items after diff, got len=%d err=%v", len(items), err)
	}
	byID := make(map[string]model.EmbyItem, len(items))
	for _, it := range items {
		byID[it.ID] = it
	}
	if _, stillHasE3 := byID["e3"]; stillHasE3 {
		t.Fatalf("expected stale item e3 deleted")
	}
	if byID["e2"].Status != "Ended" || len(byID["e2"].Episodes) != 2 {
		t.Fatalf("unexpected e2 after update: %+v", byID["e2"])
	}
	if byID["e4"].Name != "Dup Last Wins" || len(byID["e4"].Tags) != 1 || byID["e4"].Tags[0] != "new" {
		t.Fatalf("unexpected e4 after duplicate last-wins insert: %+v", byID["e4"])
	}

	// Identical re-sync must perform 0 SQLite row writes.
	var changesBefore, changesAfter int
	if err := st.db.QueryRow(`SELECT total_changes()`).Scan(&changesBefore); err != nil {
		t.Fatalf("total_changes before: %v", err)
	}
	if err := st.ReplaceEmbyItems(next); err != nil {
		t.Fatalf("no-op ReplaceEmbyItems: %v", err)
	}
	if err := st.db.QueryRow(`SELECT total_changes()`).Scan(&changesAfter); err != nil {
		t.Fatalf("total_changes after: %v", err)
	}
	if changesAfter != changesBefore {
		t.Fatalf("expected 0 SQLite row changes on identical ReplaceEmbyItems, got delta=%d", changesAfter-changesBefore)
	}

	// Empty slice clears all existing rows.
	if err := st.ReplaceEmbyItems(nil); err != nil {
		t.Fatalf("empty ReplaceEmbyItems: %v", err)
	}
	remaining, err := st.ListEmbyItems("", 20)
	if err != nil || len(remaining) != 0 {
		t.Fatalf("expected 0 items after empty ReplaceEmbyItems, got len=%d err=%v", len(remaining), err)
	}
}

func TestSyncDownloadTasksBatchNoOpGuardAndUnorganizedHashes(t *testing.T) {
	st, err := Open(filepath.Join(t.TempDir(), "sync-noop.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	baseTasks := []*model.DownloadTask{
		{
			Hash: "seed-sub-1", Name: "Movie.A.mkv", Source: "subscribe", MediaType: model.MediaTypeMovie,
			Title: "Movie A", Year: "2024", TMDBID: "123", Category: "movie", Tags: "sub",
			SavePath: "/dl", ContentPath: "/dl/Movie.A.mkv", Size: 1000, Progress: 1.0,
			State: "stalledUP", Ratio: 2.5, Uploaded: 2500, Downloaded: 1000,
			Organized: false, Protected: true,
		},
		{
			Hash: "seed-sub-2", Name: "Movie.B.mkv", Source: "manual", MediaType: model.MediaTypeMovie,
			Progress: 1.0, State: "uploading", Organized: false, Protected: false,
		},
		{
			Hash: "seed-brush-1", Name: "Brush.Pack.mkv", Source: "brush", MediaType: model.MediaTypeOther,
			Progress: 1.0, State: "stalledUP", Organized: false,
		},
		{
			Hash: "seed-org-1", Name: "Already.Org.mkv", Source: "subscribe", MediaType: model.MediaTypeMovie,
			Progress: 1.0, State: "stalledUP", Organized: true,
		},
		{
			Hash: "seed-err-1", Name: "Broken.mkv", Source: "subscribe", MediaType: model.MediaTypeMovie,
			Progress: 1.0, State: "missingFiles", Organized: false,
		},
		{
			Hash: "seed-removed-1", Name: "Removed.mkv", Source: "subscribe", MediaType: model.MediaTypeMovie,
			Progress: 1.0, State: "removed", Organized: false,
		},
	}
	if err := st.SyncDownloadTasksBatch(DownloadSyncBatchInput{Tasks: baseTasks}); err != nil {
		t.Fatalf("seed SyncDownloadTasksBatch: %v", err)
	}

	// Backdate updated_at with deterministic ordering so seed-sub-1 < seed-sub-2.
	t1 := time.Now().Add(-2 * time.Hour).UTC().Truncate(time.Second)
	t2 := time.Now().Add(-1 * time.Hour).UTC().Truncate(time.Second)
	if _, err := st.db.Exec(`UPDATE download_tasks SET updated_at=?`, t1); err != nil {
		t.Fatalf("backdate all: %v", err)
	}
	if _, err := st.db.Exec(`UPDATE download_tasks SET updated_at=? WHERE hash='seed-sub-2'`, t2); err != nil {
		t.Fatalf("backdate seed-sub-2: %v", err)
	}

	// Verify ListUnorganizedCompletedHashes returns ONLY completed, non-brush, non-errored, non-removed, unorganized hashes in updated_at ASC order.
	hashes, err := st.ListUnorganizedCompletedHashes()
	if err != nil {
		t.Fatalf("ListUnorganizedCompletedHashes: %v", err)
	}
	if len(hashes) != 2 || hashes[0] != "seed-sub-1" || hashes[1] != "seed-sub-2" {
		t.Fatalf("expected [seed-sub-1 seed-sub-2], got %v", hashes)
	}

	// Re-sync identical tasks (plus already-protected hash and an already-organized task passed with Organized=false):
	// MUST perform 0 SQLite row writes and preserve updated_at!
	var changesBefore, changesAfter int
	if err := st.db.QueryRow(`SELECT total_changes()`).Scan(&changesBefore); err != nil {
		t.Fatalf("total_changes before: %v", err)
	}
	noopTasks := []*model.DownloadTask{
		{
			Hash: "seed-sub-1", Name: "Movie.A.mkv", Source: "external", MediaType: model.MediaTypeOther,
			Title: "", Year: "", TMDBID: "", Category: "movie", Tags: "sub",
			SavePath: "/dl", ContentPath: "/dl/Movie.A.mkv", Size: 1000, Progress: 1.0,
			State: "stalledUP", Ratio: 2.5, Uploaded: 2500, Downloaded: 1000,
			Organized: false,
		},
		{
			Hash: "seed-org-1", Name: "Already.Org.mkv", Source: "subscribe", MediaType: model.MediaTypeMovie,
			Progress: 1.0, State: "stalledUP", Organized: false,
		},
	}
	if err := st.SyncDownloadTasksBatch(DownloadSyncBatchInput{
		Tasks:           noopTasks,
		ProtectedHashes: []string{"seed-sub-1"},
	}); err != nil {
		t.Fatalf("no-op SyncDownloadTasksBatch: %v", err)
	}
	if err := st.db.QueryRow(`SELECT total_changes()`).Scan(&changesAfter); err != nil {
		t.Fatalf("total_changes after: %v", err)
	}
	if changesAfter != changesBefore {
		t.Fatalf("expected 0 SQLite row changes on identical re-sync, got delta=%d", changesAfter-changesBefore)
	}
	gotSub1, err := st.GetDownloadTaskByHash("seed-sub-1")
	if err != nil || !gotSub1.UpdatedAt.Equal(t1) || gotSub1.Source != "subscribe" || gotSub1.Title != "Movie A" {
		t.Fatalf("expected seed-sub-1 untouched on no-op sync, got %+v err=%v", gotSub1, err)
	}

	// Now mutate a real field (Uploaded & Ratio) and promote Organized=true -> MUST update!
	if err := st.SyncDownloadTasksBatch(DownloadSyncBatchInput{
		Tasks: []*model.DownloadTask{
			{
				Hash: "seed-sub-1", Name: "Movie.A.mkv", Source: "subscribe", MediaType: model.MediaTypeMovie,
				Title: "Movie A", Year: "2024", TMDBID: "123", Category: "movie", Tags: "sub",
				SavePath: "/dl", ContentPath: "/dl/Movie.A.mkv", Size: 1000, Progress: 1.0,
				State: "stalledUP", Ratio: 3.0, Uploaded: 3000, Downloaded: 1000,
				Organized: true,
			},
		},
	}); err != nil {
		t.Fatalf("mutating SyncDownloadTasksBatch: %v", err)
	}
	gotSub1, err = st.GetDownloadTaskByHash("seed-sub-1")
	if err != nil || !gotSub1.Organized || gotSub1.Uploaded != 3000 || !gotSub1.UpdatedAt.After(t1) {
		t.Fatalf("expected seed-sub-1 updated after real change, got %+v err=%v", gotSub1, err)
	}
	hashesAfter, err := st.ListUnorganizedCompletedHashes()
	if err != nil || len(hashesAfter) != 1 || hashesAfter[0] != "seed-sub-2" {
		t.Fatalf("expected only [seed-sub-2] after seed-sub-1 organized, got %v err=%v", hashesAfter, err)
	}
}

func TestHasOrganizedSourcesBatchCacheSetBatchAndSubscriptionDoneShortCircuit(t *testing.T) {
	st, err := Open(filepath.Join(t.TempDir(), "batch-helpers.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	// --- 1. HasOrganizedSourcesBatch across chunk boundary (> 400 paths) ---
	emptySet, err := st.HasOrganizedSourcesBatch(nil)
	if err != nil || len(emptySet) != 0 {
		t.Fatalf("HasOrganizedSourcesBatch(nil): got %+v err=%v", emptySet, err)
	}
	var recs []*model.OrganizeRecord
	queryPaths := make([]string, 0, 500)
	for i := 0; i < 460; i++ {
		p := fmt.Sprintf("/downloads/item-%03d.mkv", i)
		queryPaths = append(queryPaths, p)
		switch {
		case i == 0 || i == 250 || i == 455:
			recs = append(recs, &model.OrganizeRecord{RunID: "b", SourcePath: p, Status: "success"})
		case i == 100:
			recs = append(recs, &model.OrganizeRecord{RunID: "b", SourcePath: p, Status: "failed"})
		case i == 200:
			recs = append(recs, &model.OrganizeRecord{RunID: "b", SourcePath: p, Status: "skipped"})
		}
	}
	// Duplicate + empty input paths must be handled cleanly.
	queryPaths = append(queryPaths, "/downloads/item-000.mkv", "")
	if err := st.AddOrganizeRecordsBatch(recs); err != nil {
		t.Fatalf("AddOrganizeRecordsBatch: %v", err)
	}
	found, err := st.HasOrganizedSourcesBatch(queryPaths)
	if err != nil {
		t.Fatalf("HasOrganizedSourcesBatch: %v", err)
	}
	if len(found) != 3 {
		t.Fatalf("expected exactly 3 organized paths, got %+v", found)
	}
	for _, want := range []string{"/downloads/item-000.mkv", "/downloads/item-250.mkv", "/downloads/item-455.mkv"} {
		if _, ok := found[want]; !ok {
			t.Fatalf("missing expected organized path %q in %+v", want, found)
		}
	}

	// --- 2. CacheSetBatch + opportunistic 512th-write expired cache purge ---
	if err := st.CacheSetBatch(nil, time.Hour); err != nil {
		t.Fatalf("CacheSetBatch(nil): %v", err)
	}
	if err := st.CacheSetBatch(map[string]string{
		"":   "ignored",
		"k1": "v1",
		"k2": "v2",
	}, time.Hour); err != nil {
		t.Fatalf("CacheSetBatch initial: %v", err)
	}
	if v, ok := st.CacheGet("k1"); !ok || v != "v1" {
		t.Fatalf("CacheGet(k1): ok=%v v=%q", ok, v)
	}
	// Overwrite existing key via CacheSetBatch.
	if err := st.CacheSetBatch(map[string]string{"k1": "v1-updated", "k3": "v3"}, time.Hour); err != nil {
		t.Fatalf("CacheSetBatch overwrite: %v", err)
	}
	if v, ok := st.CacheGet("k1"); !ok || v != "v1-updated" {
		t.Fatalf("CacheGet(k1) after overwrite: ok=%v v=%q", ok, v)
	}

	// Seed an expired cache row directly and test opportunistic cleanup at write #512.
	if _, err := st.db.Exec(`INSERT INTO kv_cache (key, value, expires_at) VALUES ('stale-exp', 'old', ?)`, time.Now().Add(-time.Minute)); err != nil {
		t.Fatalf("insert stale kv_cache: %v", err)
	}
	countKey := func(k string) int {
		t.Helper()
		var c int
		if err := st.readDB.QueryRow(`SELECT COUNT(1) FROM kv_cache WHERE key=?`, k).Scan(&c); err != nil {
			t.Fatalf("count kv_cache key %q: %v", k, err)
		}
		return c
	}
	st.cacheWrites.Store(cachePurgeEveryWrites - 2)
	if err := st.CacheSet("k-511", "v", time.Hour); err != nil {
		t.Fatalf("CacheSet 511th: %v", err)
	}
	if countKey("stale-exp") != 1 {
		t.Fatalf("expected stale-exp still present on 511th write")
	}
	if err := st.CacheSetBatch(map[string]string{"k-512": "v"}, time.Hour); err != nil {
		t.Fatalf("CacheSetBatch 512th: %v", err)
	}
	if countKey("stale-exp") != 0 {
		t.Fatalf("expected stale-exp opportunistically purged on 512th write")
	}
	if v, ok := st.CacheGet("k-512"); !ok || v != "v" {
		t.Fatalf("expected live key k-512 preserved after opportunistic purge")
	}

	// --- 3. ListSubscriptionDownloadsPaged("done", ...) short-circuit with live JOIN status ---
	_ = st.UpsertDownloadTask(&model.DownloadTask{Hash: "h-dl-active", Name: "A", Source: "subscribe", Progress: 0.4, State: "downloading"})
	_ = st.UpsertDownloadTask(&model.DownloadTask{Hash: "h-dl-done", Name: "B", Source: "subscribe", Progress: 1.0, State: "stalledUP"})
	_ = st.UpsertDownloadTask(&model.DownloadTask{Hash: "h-dl-org", Name: "C", Source: "subscribe", Progress: 1.0, State: "stalledUP", Organized: true})
	_, _ = st.AddSubscriptionDownload(&model.SubscriptionDownload{Title: "Still DL", MediaType: model.MediaTypeMovie, TorrentHash: "h-dl-active", Status: "downloading"})
	_, _ = st.AddSubscriptionDownload(&model.SubscriptionDownload{Title: "Live Completed", MediaType: model.MediaTypeMovie, TorrentHash: "h-dl-done", Status: "downloading"})
	_, _ = st.AddSubscriptionDownload(&model.SubscriptionDownload{Title: "Live Organized", MediaType: model.MediaTypeTV, TorrentHash: "h-dl-org", Status: "downloading"})
	_, _ = st.AddSubscriptionDownload(&model.SubscriptionDownload{Title: "Persisted Completed", MediaType: model.MediaTypeTV, Status: "completed"})
	_, _ = st.AddSubscriptionDownload(&model.SubscriptionDownload{Title: "Persisted Organized", MediaType: model.MediaTypeMovie, Status: "organized"})

	doneRows, doneTotal, doneStats, err := st.ListSubscriptionDownloadsPaged("done", "", 10, 0)
	if err != nil {
		t.Fatalf("ListSubscriptionDownloadsPaged(done): %v", err)
	}
	if doneStats.Total != 5 || doneStats.Downloading != 1 || doneStats.Completed != 2 || doneStats.Organized != 2 {
		t.Fatalf("unexpected subscription history stats: %+v", doneStats)
	}
	if doneTotal != 4 || len(doneRows) != 4 {
		t.Fatalf("ListSubscriptionDownloadsPaged(done, all): total=%d len=%d want=4", doneTotal, len(doneRows))
	}
	// With mediaType filter ("movie"), should NOT short-circuit and must return 2 (Live Completed + Persisted Organized).
	doneMovies, doneMovieTotal, _, err := st.ListSubscriptionDownloadsPaged("done", "movie", 10, 0)
	if err != nil || doneMovieTotal != 2 || len(doneMovies) != 2 {
		t.Fatalf("ListSubscriptionDownloadsPaged(done, movie): total=%d len=%d err=%v", doneMovieTotal, len(doneMovies), err)
	}
}

func TestEnrichedSubscriptionStatsAndPagedStats(t *testing.T) {
	st, err := Open(filepath.Join(t.TempDir(), "sub-stats-enriched.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	// Empty DB: all SubscriptionStats fields must be 0.
	emptyStats, err := st.GetSubscriptionStats()
	if err != nil {
		t.Fatalf("empty GetSubscriptionStats: %v", err)
	}
	if emptyStats != (model.SubscriptionStats{}) {
		t.Fatalf("expected zero SubscriptionStats on empty DB, got %+v", emptyStats)
	}

	// Seed subscription_downloads + download_tasks BEFORE any subscriptions exist,
	// verifying ListSubscriptionsPaged still returns populated History* counts when stats.Total == 0.
	_ = st.UpsertDownloadTask(&model.DownloadTask{Hash: "h-dl", Name: "DL", Source: "subscribe", Progress: 0.5, State: "downloading"})
	_ = st.UpsertDownloadTask(&model.DownloadTask{Hash: "h-comp", Name: "Comp", Source: "subscribe", Progress: 1.0, State: "stalledUP", Organized: false})
	_ = st.UpsertDownloadTask(&model.DownloadTask{Hash: "h-org", Name: "Org", Source: "subscribe", Progress: 1.0, State: "stalledUP", Organized: true})

	_, _ = st.AddSubscriptionDownload(&model.SubscriptionDownload{Title: "LiveDL", MediaType: model.MediaTypeMovie, TorrentHash: "h-dl", Status: "downloading"})
	_, _ = st.AddSubscriptionDownload(&model.SubscriptionDownload{Title: "LiveComp", MediaType: model.MediaTypeMovie, TorrentHash: "h-comp", Status: "downloading"})
	_, _ = st.AddSubscriptionDownload(&model.SubscriptionDownload{Title: "LiveOrg", MediaType: model.MediaTypeTV, TorrentHash: "h-org", Status: "downloading"})
	_, _ = st.AddSubscriptionDownload(&model.SubscriptionDownload{Title: "PersistedComp", MediaType: model.MediaTypeTV, Status: "completed"})
	_, _ = st.AddSubscriptionDownload(&model.SubscriptionDownload{Title: "PersistedOrg1", MediaType: model.MediaTypeMovie, Status: "organized"})
	_, _ = st.AddSubscriptionDownload(&model.SubscriptionDownload{Title: "PersistedOrg2", MediaType: model.MediaTypeAnime, Status: "organized"})

	emptyList, emptyTotal, statsNoSubs, err := st.ListSubscriptionsPaged("", "", "", 20, 0)
	if err != nil || len(emptyList) != 0 || emptyTotal != 0 {
		t.Fatalf("ListSubscriptionsPaged with 0 subs: len=%d total=%d err=%v", len(emptyList), emptyTotal, err)
	}
	if statsNoSubs.HistoryDownloading != 1 || statsNoSubs.HistoryCompleted != 2 || statsNoSubs.HistoryOrganized != 3 {
		t.Fatalf("expected HistoryDownloading=1 HistoryCompleted=2 HistoryOrganized=3 with 0 subs, got %+v", statsNoSubs)
	}

	// Seed subscriptions matching every branch of subscribe.Service.ListUnavailable():
	subs := []*model.Subscription{
		// Active unavailable: 2 no_resource, 1 error, 2 unsearched (""), 2 partial (tv + anime with missing episodes)
		{Title: "NoRes-1", MediaType: model.MediaTypeMovie, State: "active", LastSearchStatus: "no_resource"},
		{Title: "NoRes-2", MediaType: model.MediaTypeTV, State: "active", LastSearchStatus: "no_resource"},
		{Title: "Err-1", MediaType: model.MediaTypeMovie, State: "active", LastSearchStatus: "error"},
		{Title: "Unsearched-1", MediaType: model.MediaTypeMovie, State: "active", LastSearchStatus: ""},
		{Title: "Unsearched-2", MediaType: model.MediaTypeAnime, State: "active", LastSearchStatus: ""},
		{Title: "Partial-TV", MediaType: model.MediaTypeTV, State: "active", LastSearchStatus: "downloaded", TotalEpisodes: 10, MissingEpisodes: []int{9, 10}},
		{Title: "Partial-Anime", MediaType: model.MediaTypeAnime, State: "active", LastSearchStatus: "downloaded", TotalEpisodes: 12, MissingEpisodes: []int{12}},

		// Active available (MUST NOT count as unavailable):
		{Title: "Downloaded-Movie", MediaType: model.MediaTypeMovie, State: "active", LastSearchStatus: "downloaded", MissingEpisodes: []int{1}},
		{Title: "Downloaded-TV-Full", MediaType: model.MediaTypeTV, State: "active", LastSearchStatus: "downloaded", TotalEpisodes: 10, MissingEpisodes: nil},
		{Title: "Active-CompletedSearch", MediaType: model.MediaTypeMovie, State: "active", LastSearchStatus: "completed"},

		// Non-active states (MUST NOT count in any unavailable counters):
		{Title: "Paused-NoRes", MediaType: model.MediaTypeMovie, State: "paused", LastSearchStatus: "no_resource"},
		{Title: "Paused-Unsearched", MediaType: model.MediaTypeTV, State: "paused", LastSearchStatus: ""},
		{Title: "Completed-Err", MediaType: model.MediaTypeMovie, State: "completed", LastSearchStatus: "error"},
	}
	for i, sub := range subs {
		if _, err := st.UpsertSubscription(sub); err != nil {
			t.Fatalf("UpsertSubscription[%d] %s: %v", i, sub.Title, err)
		}
	}

	// Inject two edge-case active downloaded TV rows with malformed / null missing_episodes_json
	// directly in SQLite to ensure json_valid + json_type guards never error or miscount.
	now := time.Now()
	if _, err := st.db.Exec(`INSERT INTO subscriptions (title, media_type, state, last_search_status, missing_episodes_json, created_at, updated_at) VALUES
		('BadJSON-TV', 'tv', 'active', 'downloaded', '{not-json', ?, ?),
		('NullJSON-TV', 'tv', 'active', 'downloaded', 'null', ?, ?)`,
		now, now, now, now); err != nil {
		t.Fatalf("insert edge-case missing_episodes_json rows: %v", err)
	}

	want := model.SubscriptionStats{
		Total:              15, // 13 + 2 edge-case rows
		Active:             12, // 7 unavailable + 3 available + 2 edge-case
		Completed:          1,
		Paused:             2,
		UnavailableTotal:   7, // 2 no_resource + 1 error + 2 unsearched + 2 partial
		NoResource:         2,
		ErrorCount:         1,
		Unsearched:         2,
		HistoryDownloading: 1,
		HistoryCompleted:   2,
		HistoryOrganized:   3,
	}

	got, err := st.GetSubscriptionStats()
	if err != nil {
		t.Fatalf("GetSubscriptionStats: %v", err)
	}
	if got != want {
		t.Fatalf("GetSubscriptionStats mismatch:\n got: %+v\nwant: %+v", got, want)
	}

	// ListSubscriptionsPaged must return the exact same enriched SubscriptionStats regardless of page filter.
	pagedList, pagedTotal, pagedStats, err := st.ListSubscriptionsPaged("paused", "", "", 10, 0)
	if err != nil || pagedTotal != 2 || len(pagedList) != 2 {
		t.Fatalf("ListSubscriptionsPaged(paused): total=%d len=%d err=%v", pagedTotal, len(pagedList), err)
	}
	if pagedStats != want {
		t.Fatalf("ListSubscriptionsPaged stats mismatch:\n got: %+v\nwant: %+v", pagedStats, want)
	}

	// Verify JSON tags match expected API contract.
	raw, err := json.Marshal(got)
	if err != nil {
		t.Fatalf("marshal SubscriptionStats: %v", err)
	}
	var m map[string]int
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatalf("unmarshal SubscriptionStats map: %v", err)
	}
	for k, v := range map[string]int{
		"total":               want.Total,
		"active":              want.Active,
		"completed":           want.Completed,
		"paused":              want.Paused,
		"unavailable_total":   want.UnavailableTotal,
		"no_resource":         want.NoResource,
		"error_count":         want.ErrorCount,
		"unsearched":          want.Unsearched,
		"history_downloading": want.HistoryDownloading,
		"history_completed":   want.HistoryCompleted,
		"history_organized":   want.HistoryOrganized,
	} {
		if m[k] != v {
			t.Fatalf("json field %q = %d, want %d (raw=%s)", k, m[k], v, string(raw))
		}
	}
}

func TestMigrateDropsLegacyAndRedundantIndexes(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "legacy-indexes.db")

	// 1. Initialize schema via Open, then close and recreate the 5 redundant indexes + old idx_organize_records_source.
	st, err := Open(dbPath)
	if err != nil {
		t.Fatalf("initial open: %v", err)
	}
	if err := st.Close(); err != nil {
		t.Fatalf("initial close: %v", err)
	}

	rawDB, err := sql.Open("sqlite", sqliteWriterDSN(dbPath))
	if err != nil {
		t.Fatalf("open raw sqlite: %v", err)
	}
	legacyStmts := []string{
		`CREATE INDEX idx_download_tasks_unorg_completed ON download_tasks(updated_at ASC) WHERE organized=0 AND progress >= 0.9999;`,
		`CREATE INDEX idx_download_tasks_state ON download_tasks(state, organized);`,
		`CREATE INDEX idx_brush_torrents_task ON brush_torrents(task_id, removed);`,
		`CREATE INDEX idx_subscriptions_state ON subscriptions(state);`,
		`CREATE INDEX idx_emby_audit_reports_created ON emby_audit_reports(created_at DESC);`,
		`CREATE INDEX idx_organize_records_source ON organize_records(source_path, status);`,
	}
	for _, stmt := range legacyStmts {
		if _, err := rawDB.Exec(stmt); err != nil {
			_ = rawDB.Close()
			t.Fatalf("seed legacy index %q: %v", stmt, err)
		}
	}
	legacyNames := []string{
		"idx_download_tasks_unorg_completed",
		"idx_download_tasks_state",
		"idx_brush_torrents_task",
		"idx_subscriptions_state",
		"idx_emby_audit_reports_created",
		"idx_organize_records_source",
	}
	for _, name := range legacyNames {
		var cnt int
		if err := rawDB.QueryRow(`SELECT COUNT(1) FROM sqlite_master WHERE type='index' AND name=?`, name).Scan(&cnt); err != nil || cnt != 1 {
			_ = rawDB.Close()
			t.Fatalf("expected seeded legacy index %q to exist before migration, cnt=%d err=%v", name, cnt, err)
		}
	}
	if err := rawDB.Close(); err != nil {
		t.Fatalf("close raw sqlite: %v", err)
	}

	// 2. Re-opening via Open() must drop all 6 legacy/redundant indexes while preserving their replacements.
	st, err = Open(dbPath)
	if err != nil {
		t.Fatalf("reopen store for migration: %v", err)
	}
	defer st.Close()

	for _, name := range legacyNames {
		var cnt int
		if err := st.readDB.QueryRow(`SELECT COUNT(1) FROM sqlite_master WHERE type='index' AND name=?`, name).Scan(&cnt); err != nil || cnt != 0 {
			t.Fatalf("expected migrate() to drop legacy index %q, got cnt=%d err=%v", name, cnt, err)
		}
	}
	replacementNames := []string{
		"idx_download_tasks_pending_org",
		"idx_brush_torrents_task_removed_id",
		"idx_subscriptions_state_updated",
		"idx_emby_audit_reports_created_etag",
		"idx_organize_records_source_mode",
	}
	for _, name := range replacementNames {
		var cnt int
		if err := st.readDB.QueryRow(`SELECT COUNT(1) FROM sqlite_master WHERE type='index' AND name=?`, name).Scan(&cnt); err != nil || cnt != 1 {
			t.Fatalf("expected replacement index %q to exist after migration, got cnt=%d err=%v", name, cnt, err)
		}
	}
}

func TestOrganizedExistsSkipSemanticsAndMaintenancePreservation(t *testing.T) {
	st, err := Open(filepath.Join(t.TempDir(), "exists-skip.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	now := time.Now()
	oldTime := now.Add(-120 * 24 * time.Hour)
	recentTime := now.Add(-5 * 24 * time.Hour)

	recs := []*model.OrganizeRecord{
		{RunID: "r1", SourcePath: "/media/movies/succ-old.mkv", Status: "success", TransferMode: "hardlink", CreatedAt: oldTime},
		{RunID: "r1", SourcePath: "/media/movies/exists-old.mkv", Status: "skipped", TransferMode: "exists", CreatedAt: oldTime},
		{RunID: "r1", SourcePath: "/media/movies/exists-new.mkv", Status: "skipped", TransferMode: "exists", CreatedAt: recentTime},
		{RunID: "r1", SourcePath: "/media/movies/dryrun-old.mkv", Status: "skipped", TransferMode: "dry_run", CreatedAt: oldTime},
		{RunID: "r1", SourcePath: "/media/movies/dryrun-new.mkv", Status: "skipped", TransferMode: "dry_run", CreatedAt: recentTime},
		{RunID: "r1", SourcePath: "/media/movies/empty-skip-old.mkv", Status: "skipped", TransferMode: "", CreatedAt: oldTime},
		{RunID: "r1", SourcePath: "/media/movies/fail-old.mkv", Status: "failed", TransferMode: "copy", CreatedAt: oldTime},
		{RunID: "r1", SourcePath: "/media/movies/wrong-status-old.mkv", Status: "dry_run", TransferMode: "exists", CreatedAt: oldTime},
		{RunID: "r1", SourcePath: "/media/tv/exists-tv.mkv", Status: "skipped", TransferMode: "exists", CreatedAt: oldTime},
	}
	if err := st.AddOrganizeRecordsBatch(recs); err != nil {
		t.Fatalf("AddOrganizeRecordsBatch: %v", err)
	}

	// 1. HasOrganizedSource: success + (skipped, exists) => true; all other combinations => false.
	wantOrg := map[string]bool{
		"/media/movies/succ-old.mkv":         true,
		"/media/movies/exists-old.mkv":       true,
		"/media/movies/exists-new.mkv":       true,
		"/media/tv/exists-tv.mkv":            true,
		"/media/movies/dryrun-old.mkv":       false,
		"/media/movies/dryrun-new.mkv":       false,
		"/media/movies/empty-skip-old.mkv":   false,
		"/media/movies/fail-old.mkv":         false,
		"/media/movies/wrong-status-old.mkv": false,
		"/media/movies/missing.mkv":          false,
	}
	allPaths := make([]string, 0, len(wantOrg))
	for p, want := range wantOrg {
		allPaths = append(allPaths, p)
		got, err := st.HasOrganizedSource(p)
		if err != nil || got != want {
			t.Fatalf("HasOrganizedSource(%q): got %v err=%v, want %v", p, got, err, want)
		}
	}

	// 2. HasOrganizedSourcesBatch matches the exact same organized set.
	batchSet, err := st.HasOrganizedSourcesBatch(allPaths)
	if err != nil {
		t.Fatalf("HasOrganizedSourcesBatch: %v", err)
	}
	if len(batchSet) != 4 {
		t.Fatalf("HasOrganizedSourcesBatch: got %d entries (%+v), want 4", len(batchSet), batchSet)
	}
	for p, want := range wantOrg {
		_, ok := batchSet[p]
		if ok != want {
			t.Fatalf("HasOrganizedSourcesBatch[%q] = %v, want %v", p, ok, want)
		}
	}

	// 3. ListOrganizedSources (empty prefix + prefix scan) matches the exact same organized set.
	listAll, err := st.ListOrganizedSources("")
	if err != nil || len(listAll) != 4 {
		t.Fatalf("ListOrganizedSources(''): got %+v err=%v, want 4", listAll, err)
	}
	listMovies, err := st.ListOrganizedSources("/media/movies/")
	if err != nil || len(listMovies) != 3 {
		t.Fatalf("ListOrganizedSources('/media/movies/'): got %+v err=%v, want 3", listMovies, err)
	}
	for _, wantPath := range []string{"/media/movies/succ-old.mkv", "/media/movies/exists-old.mkv", "/media/movies/exists-new.mkv"} {
		if _, ok := listMovies[wantPath]; !ok {
			t.Fatalf("ListOrganizedSources('/media/movies/') missing %q: %+v", wantPath, listMovies)
		}
	}

	// 4. RunMaintenance must purge aged non-success non-exists skips (4 rows: dryrun-old, empty-skip-old, fail-old, wrong-status-old)
	//    while preserving BOTH aged status='success' AND aged (status='skipped', transfer_mode='exists') rows!
	mRes, err := st.RunMaintenance(context.Background())
	if err != nil {
		t.Fatalf("RunMaintenance: %v", err)
	}
	if mRes.OldNonSuccessOrgDeleted != 4 {
		t.Fatalf("RunMaintenance OldNonSuccessOrgDeleted = %d, want 4", mRes.OldNonSuccessOrgDeleted)
	}
	for _, keepPath := range []string{
		"/media/movies/succ-old.mkv",
		"/media/movies/exists-old.mkv",
		"/media/movies/exists-new.mkv",
		"/media/tv/exists-tv.mkv",
	} {
		if ok, err := st.HasOrganizedSource(keepPath); err != nil || !ok {
			t.Fatalf("expected %q preserved after RunMaintenance: ok=%v err=%v", keepPath, ok, err)
		}
	}
	// Verify recent dryrun-new row survived while aged dryrun-old, empty-skip-old, fail-old, wrong-status-old were deleted.
	var remainingCount int
	if err := st.readDB.QueryRow(`SELECT COUNT(1) FROM organize_records`).Scan(&remainingCount); err != nil || remainingCount != 5 {
		t.Fatalf("expected 5 surviving organize_records after RunMaintenance (4 organized + 1 recent dry_run), got %d err=%v", remainingCount, err)
	}
}

func TestStoreBrushToSubscribePromotion(t *testing.T) {
	st, err := Open(filepath.Join(t.TempDir(), "brush_claim.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	const hash = "6aaa6f84bac02cc5cbc949713c0ed38a9cabec1b"

	// 1. Seed a completed brush torrent that was even previously marked organized=1 ("skipped: brush torrent").
	if err := st.UpsertDownloadTask(&model.DownloadTask{
		Hash:          hash,
		Name:          "[诛仙].Jade.Dynasty.S04.2026.2160p.WEB-DL.H265.AAC-CMCTV",
		Source:        "brush",
		MediaType:     model.MediaTypeOther,
		Tags:          "PT馒头, nt_brush_1_90",
		SavePath:      "/download/MT/PT刷流",
		ContentPath:   "/download/MT/PT刷流/[诛仙].Jade.Dynasty.S04.2026.2160p.WEB-DL.H265.AAC-CMCTV/[诛仙].Jade.Dynasty.S04E17.2026.2160p.WEB-DL.H265.AAC-CMCTV.mkv",
		Progress:      1.0,
		State:         "stalledUP",
		Organized:     true,
		Protected:     false,
		OrganizeError: "skipped: brush torrent",
	}); err != nil {
		t.Fatalf("seed brush task: %v", err)
	}
	if err := st.MarkDownloadOrganized(hash, true, "skipped: brush torrent"); err != nil {
		t.Fatalf("mark brush skipped: %v", err)
	}

	// Verify brush task is excluded from pending organize list and non-brush protection list.
	if unorg, err := st.ListUnorganizedCompletedDownloads(); err != nil || len(unorg) != 0 {
		t.Fatalf("expected 0 unorganized before claim, got %+v err=%v", unorg, err)
	}
	if nonBrush, err := st.ListNonBrushTorrentHashes(); err != nil || len(nonBrush) != 0 {
		t.Fatalf("expected 0 non-brush hashes before claim, got %+v err=%v", nonBrush, err)
	}

	// 2. Claim the existing brush torrent for a subscription via SyncDownloadTasksBatch.
	if err := st.SyncDownloadTasksBatch(DownloadSyncBatchInput{
		Tasks: []*model.DownloadTask{{
			Hash:        hash,
			Name:        "[诛仙].Jade.Dynasty.S04.2026.2160p.WEB-DL.H265.AAC-CMCTV",
			Source:      "subscribe",
			MediaType:   model.MediaTypeTV,
			Title:       "诛仙",
			Year:        "2022",
			TMDBID:      "206484",
			Season:      4,
			Episodes:    "S04E17",
			Tags:        "PT馒头, nt_brush_1_90, VELABOX, TV",
			SavePath:    "/download/MT/PT刷流",
			ContentPath: "/download/MT/PT刷流/[诛仙].Jade.Dynasty.S04.2026.2160p.WEB-DL.H265.AAC-CMCTV/[诛仙].Jade.Dynasty.S04E17.2026.2160p.WEB-DL.H265.AAC-CMCTV.mkv",
			Progress:    1.0,
			State:       "stalledUP",
			Organized:   false,
			Protected:   true,
		}},
		ProtectedHashes: []string{hash},
	}); err != nil {
		t.Fatalf("claim brush task: %v", err)
	}

	claimed, err := st.GetDownloadTaskByHash(hash)
	if err != nil {
		t.Fatalf("get claimed task: %v", err)
	}
	if claimed.Source != "subscribe" || !claimed.Protected || claimed.Organized || claimed.OrganizeError != "" {
		t.Fatalf("expected promoted unorganized protected subscribe task, got %+v", claimed)
	}
	if claimed.MediaType != model.MediaTypeTV || claimed.Title != "诛仙" || claimed.Season != 4 || claimed.Episodes != "S04E17" {
		t.Fatalf("expected subscription metadata persisted, got %+v", claimed)
	}

	// Must now appear in BOTH ListUnorganizedCompletedDownloads and ListNonBrushTorrentHashes.
	unorg, err := st.ListUnorganizedCompletedDownloads()
	if err != nil || len(unorg) != 1 || unorg[0].Hash != hash {
		t.Fatalf("expected claimed task in ListUnorganizedCompletedDownloads, got %+v err=%v", unorg, err)
	}
	nonBrush, err := st.ListNonBrushTorrentHashes()
	if err != nil {
		t.Fatalf("ListNonBrushTorrentHashes: %v", err)
	}
	if _, ok := nonBrush[hash]; !ok {
		t.Fatalf("expected claimed task in ListNonBrushTorrentHashes, got %+v", nonBrush)
	}

	// 3. Subsequent qB SyncTorrents classifying it as "brush" (due to lingering brush tags) must NOT downgrade it!
	if err := st.SyncDownloadTasksBatch(DownloadSyncBatchInput{
		Tasks: []*model.DownloadTask{{
			Hash:        hash,
			Name:        "[诛仙].Jade.Dynasty.S04.2026.2160p.WEB-DL.H265.AAC-CMCTV",
			Source:      "brush",
			MediaType:   model.MediaTypeOther,
			Tags:        "PT馒头, nt_brush_1_90, VELABOX, TV",
			SavePath:    "/download/MT/PT刷流",
			ContentPath: "/download/MT/PT刷流/[诛仙].Jade.Dynasty.S04.2026.2160p.WEB-DL.H265.AAC-CMCTV/[诛仙].Jade.Dynasty.S04E17.2026.2160p.WEB-DL.H265.AAC-CMCTV.mkv",
			Progress:    1.0,
			State:       "stalledUP",
			Ratio:       0.5,
			Organized:   false,
		}},
		ActiveHashes: map[string]struct{}{hash: {}},
	}); err != nil {
		t.Fatalf("subsequent sync: %v", err)
	}
	afterSync, err := st.GetDownloadTaskByHash(hash)
	if err != nil {
		t.Fatalf("get task after sync: %v", err)
	}
	if afterSync.Source != "subscribe" || !afterSync.Protected || afterSync.Title != "诛仙" || afterSync.Season != 4 || afterSync.Ratio != 0.5 {
		t.Fatalf("subsequent brush sync must preserve subscribe ownership and metadata, got %+v", afterSync)
	}
}

func TestStoreOrganizeRetryAndFailuresPersistence(t *testing.T) {
	st, err := Open(filepath.Join(t.TempDir(), "retry.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	const hash1 = "aaaa1111bbbb2222cccc3333dddd4444eeee5555"
	const hash2 = "ffff1111bbbb2222cccc3333dddd4444eeee5555"
	now := time.Now().Truncate(time.Second)

	for _, h := range []string{hash1, hash2} {
		if err := st.UpsertDownloadTask(&model.DownloadTask{
			Hash: h, Name: "Show-" + h[:4], Source: "subscribe", Progress: 1.0, State: "stalledUP", Protected: true,
		}); err != nil {
			t.Fatalf("upsert %s: %v", h, err)
		}
	}

	nextAt := now.Add(10 * time.Minute)
	if err := st.RecordDownloadOrganizeFailure(hash1, "disk full", 1, nextAt); err != nil {
		t.Fatalf("RecordDownloadOrganizeFailure: %v", err)
	}
	if err := st.RecordDownloadOrganizeFailure(hash2, "target conflict", 3, time.Time{}); err != nil {
		t.Fatalf("RecordDownloadOrganizeFailure permanent: %v", err)
	}

	got1, err := st.GetDownloadTaskByHash(hash1)
	if err != nil || got1.OrganizeRetryCount != 1 || !got1.OrganizeNextRetryAt.Equal(nextAt) || got1.OrganizeError != "disk full" {
		t.Fatalf("unexpected task1: %+v err=%v", got1, err)
	}
	got2, err := st.GetDownloadTaskByHash(hash2)
	if err != nil || got2.OrganizeRetryCount != 3 || !got2.OrganizeNextRetryAt.IsZero() {
		t.Fatalf("unexpected task2: %+v err=%v", got2, err)
	}

	// ListDownloadTasksPaged("failed") returns both failed unorganized tasks.
	failedList, total, err := st.ListDownloadTasksPaged(20, 0, "", "failed")
	if err != nil || total != 2 || len(failedList) != 2 {
		t.Fatalf("ListDownloadTasksPaged failed: total=%d len=%d err=%v", total, len(failedList), err)
	}

	// Upsert & query organize_failures (batch + prefix scan).
	if err := st.UpsertOrganizeFailuresBatch([]*model.OrganizeFailure{
		{SourcePath: "/dl/show1/ep1.mkv", SourceType: "qb", TorrentHash: hash1, Status: "failed", Message: "disk full", Attempts: 1, Permanent: false, LastFailedAt: now, NextRetryAt: nextAt},
		{SourcePath: "/dl/show2/ep1.mkv", SourceType: "qb", TorrentHash: hash2, Status: "failed", Message: "target conflict", Attempts: 1, Permanent: true, LastFailedAt: now},
		{SourcePath: "/sync/dir/a.mkv", SourceType: "dir_sync", Status: "unknown", Message: "missing ep", Attempts: 1, Permanent: true, LastFailedAt: now},
	}); err != nil {
		t.Fatalf("UpsertOrganizeFailuresBatch: %v", err)
	}

	batch, err := st.GetOrganizeFailuresBatch([]string{"/dl/show1/ep1.mkv", "/dl/show2/ep1.mkv", "/nonexistent.mkv"})
	if err != nil || len(batch) != 2 || batch["/dl/show1/ep1.mkv"].Permanent || !batch["/dl/show2/ep1.mkv"].Permanent {
		t.Fatalf("GetOrganizeFailuresBatch unexpected: %+v err=%v", batch, err)
	}
	syncOnly, err := st.ListOrganizeFailures("/sync/")
	if err != nil || len(syncOnly) != 1 || syncOnly["/sync/dir/a.mkv"].Status != "unknown" {
		t.Fatalf("ListOrganizeFailures('/sync/') unexpected: %+v err=%v", syncOnly, err)
	}

	// ResetDownloadOrganizeRetry clears hash1 task retry state AND hash1 organize_failures only.
	if err := st.ResetDownloadOrganizeRetry(hash1); err != nil {
		t.Fatalf("ResetDownloadOrganizeRetry: %v", err)
	}
	got1After, _ := st.GetDownloadTaskByHash(hash1)
	if got1After.OrganizeRetryCount != 0 || !got1After.OrganizeNextRetryAt.IsZero() || got1After.OrganizeError != "" {
		t.Fatalf("expected hash1 retry reset, got %+v", got1After)
	}
	remAfterReset, _ := st.ListOrganizeFailures("")
	if _, ok := remAfterReset["/dl/show1/ep1.mkv"]; ok {
		t.Fatalf("expected hash1 failure row deleted on reset")
	}
	if _, ok := remAfterReset["/dl/show2/ep1.mkv"]; !ok {
		t.Fatalf("expected hash2 failure row preserved")
	}

	// MarkDownloadOrganized(hash2, true, ...) clears retry state and hash2 organize_failures.
	if err := st.MarkDownloadOrganized(hash2, true, "已手动忽略"); err != nil {
		t.Fatalf("MarkDownloadOrganized: %v", err)
	}
	got2After, _ := st.GetDownloadTaskByHash(hash2)
	if !got2After.Organized || got2After.Protected || got2After.OrganizeRetryCount != 0 {
		t.Fatalf("expected hash2 marked organized and reset, got %+v", got2After)
	}
	remAfterOrg, _ := st.ListOrganizeFailures("")
	if len(remAfterOrg) != 1 {
		t.Fatalf("expected only dir_sync failure remaining, got %+v", remAfterOrg)
	}

	// DeleteAllOrganizeFailures clears remaining dir_sync failure.
	n, err := st.DeleteAllOrganizeFailures("dir_sync")
	if err != nil || n != 1 {
		t.Fatalf("DeleteAllOrganizeFailures(dir_sync): n=%d err=%v", n, err)
	}
}

func TestGetDownloadTasksByHashesAndBrushTaskIndex(t *testing.T) {
	st, err := Open(filepath.Join(t.TempDir(), "batch.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer func() { _ = st.Close() }()

	if m, err := st.GetDownloadTasksByHashes(nil); err != nil || len(m) != 0 {
		t.Fatalf("empty GetDownloadTasksByHashes: m=%v err=%v", m, err)
	}
	if err := st.UpsertDownloadTask(&model.DownloadTask{
		Hash:          "AbCdEf01",
		Name:          "Show.S01E01.mkv",
		Source:        "subscribe",
		State:         "uploading",
		Progress:      1.0,
		Organized:     true,
		OrganizeError: "",
	}); err != nil {
		t.Fatalf("upsert task 1: %v", err)
	}
	if err := st.UpsertDownloadTask(&model.DownloadTask{
		Hash:          "99887766",
		Name:          "Show.S01E02.mkv",
		Source:        "subscribe",
		State:         "downloading",
		Progress:      0.5,
		OrganizeError: "pending",
	}); err != nil {
		t.Fatalf("upsert task 2: %v", err)
	}

	got, err := st.GetDownloadTasksByHashes([]string{"abcdef01", "ABCDEF01", "99887766", "missing-hash", ""})
	if err != nil {
		t.Fatalf("GetDownloadTasksByHashes: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("expected 2 matched download tasks, got %d: %+v", len(got), got)
	}
	if !got["abcdef01"].Organized || got["99887766"].OrganizeError != "pending" {
		t.Fatalf("unexpected batch download tasks: %+v", got)
	}

	// Verify idx_brush_torrents_task_id covers status=all filtered by task_id.
	var planDetail string
	rows, err := st.readDB.Query(`EXPLAIN QUERY PLAN SELECT id FROM brush_torrents WHERE task_id = ? ORDER BY id DESC LIMIT 20 OFFSET 0`, 1)
	if err != nil {
		t.Fatalf("explain brush_torrents plan: %v", err)
	}
	defer rows.Close()
	for rows.Next() {
		var id, parent, notused int
		var detail string
		if err := rows.Scan(&id, &parent, &notused, &detail); err == nil {
			planDetail += detail + " | "
		}
	}
	if !strings.Contains(planDetail, "idx_brush_torrents_task_id") {
		t.Fatalf("expected idx_brush_torrents_task_id in query plan, got: %s", planDetail)
	}
}

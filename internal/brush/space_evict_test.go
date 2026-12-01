package brush

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"velabox/internal/config"
	"velabox/internal/model"
	"velabox/internal/storage"
)

func createSizedFile(t *testing.T, path string, size int) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", path, err)
	}
	if err := os.WriteFile(path, bytes.Repeat([]byte("A"), size), 0o644); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

func realDirDeviceID(t *testing.T, dir string) uint64 {
	t.Helper()
	u, err := storage.StatFS(dir)
	if err != nil {
		t.Fatalf("storage.StatFS(%s): %v", dir, err)
	}
	return u.DeviceID
}

func seedBrushTask(t *testing.T, eng *Engine) int64 {
	t.Helper()
	id, err := eng.SaveTask(&model.BrushTask{
		Name:       "SpaceEvictTask",
		SourceType: "rss",
		State:      "Y",
	})
	if err != nil {
		t.Fatalf("SaveTask: %v", err)
	}
	return id
}

func TestEvictForSpace_NilAndZeroGuards(t *testing.T) {
	ctx := context.Background()

	var nilEng *Engine
	if items, freed, err := nilEng.EvictForSpace(ctx, 1, 1024, false); err != nil || freed != 0 || len(items) != 0 {
		t.Fatalf("nil engine: got (%v, %d, %v)", items, freed, err)
	}

	cfgMgr, st := setupTestEnv(t)
	engNoQB := NewEngine(cfgMgr, st, &mockMTeam{}, nil)
	if items, freed, err := engNoQB.EvictForSpace(ctx, 1, 1024, false); err != nil || freed != 0 || len(items) != 0 {
		t.Fatalf("nil qb: got (%v, %d, %v)", items, freed, err)
	}

	engNoStore := NewEngine(cfgMgr, nil, &mockMTeam{}, newMockQB())
	if items, freed, err := engNoStore.EvictForSpace(ctx, 1, 1024, false); err != nil || freed != 0 || len(items) != 0 {
		t.Fatalf("nil store: got (%v, %d, %v)", items, freed, err)
	}

	eng := NewEngine(cfgMgr, st, &mockMTeam{}, newMockQB())
	if items, freed, err := eng.EvictForSpace(ctx, 1, 0, false); err != nil || freed != 0 || len(items) != 0 {
		t.Fatalf("zero targetBytes: got (%v, %d, %v)", items, freed, err)
	}
	if items, freed, err := eng.EvictForSpace(ctx, 1, -100, false); err != nil || freed != 0 || len(items) != 0 {
		t.Fatalf("negative targetBytes: got (%v, %d, %v)", items, freed, err)
	}
	if items, freed, err := eng.EvictForSpace(ctx, 1, 1024, false); err != nil || freed != 0 || len(items) != 0 {
		t.Fatalf("empty active brush torrents: got (%v, %d, %v)", items, freed, err)
	}
}

func TestEvictForSpace_ProtectedAndNonBrushImmunity(t *testing.T) {
	cfgMgr, st := setupTestEnv(t)
	qbMock := newMockQB()
	eng := NewEngine(cfgMgr, st, &mockMTeam{}, qbMock)
	taskID := seedBrushTask(t, eng)

	dlDir := t.TempDir()
	devID := realDirDeviceID(t, dlDir)

	addTorrent := func(hash, name string, size int, inBrush bool) string {
		p := filepath.Join(dlDir, name)
		createSizedFile(t, p, size)
		qbMock.torrents[hash] = model.QBTorrent{
			Hash:        hash,
			Name:        name,
			Size:        int64(size),
			Progress:    1.0,
			State:       "stalledUP",
			SavePath:    dlDir,
			ContentPath: p,
			UpSpeed:     0,
			Ratio:       2.0,
			AddedOn:     1000,
		}
		if inBrush {
			if _, err := st.AddBrushTorrent(&model.BrushTorrent{
				TaskID:    taskID,
				MTeamID:   "mt-" + hash,
				Title:     name,
				Size:      int64(size),
				Enclosure: "https://example.invalid/" + hash,
				Hash:      hash,
			}); err != nil {
				t.Fatalf("AddBrushTorrent %s: %v", hash, err)
			}
		}
		return p
	}

	addTorrent("h_prot", "protected-brush.mkv", 4096, true)
	addTorrent("h_sub", "claimed-sub-brush.mkv", 4096, true)
	addTorrent("h_manual", "manual-brush.mkv", 4096, true)
	addTorrent("h_nonbrush_only", "external-movie.mkv", 4096, false)
	addTorrent("h_evict_ok", "normal-brush.mkv", 4096, true)

	// Mark protected / subscribe / manual hashes in download_tasks.
	for _, dt := range []*model.DownloadTask{
		{Hash: "h_prot", Name: "protected-brush.mkv", Source: "brush", Protected: true, State: "uploading"},
		{Hash: "h_sub", Name: "claimed-sub-brush.mkv", Source: "subscribe", Protected: false, State: "uploading"},
		{Hash: "h_manual", Name: "manual-brush.mkv", Source: "manual", Protected: false, State: "uploading"},
	} {
		if err := st.UpsertDownloadTask(dt); err != nil {
			t.Fatalf("UpsertDownloadTask %s: %v", dt.Hash, err)
		}
	}

	items, freed, err := eng.EvictForSpace(context.Background(), devID, 100*1024, false)
	if err != nil {
		t.Fatalf("EvictForSpace: %v", err)
	}
	if freed != 4096 {
		t.Fatalf("expected freed=4096 (only normal-brush.mkv), got %d", freed)
	}
	if len(items) != 1 || items[0].Action != "deleted" || !items[0].Deleted || items[0].Title != "normal-brush.mkv" {
		t.Fatalf("unexpected cleanup items: %+v", items)
	}
	if len(qbMock.deleteCalls) != 1 || !qbMock.deleteCalls[0].deleteFiles || !reflect.DeepEqual(qbMock.deleteCalls[0].hashes, []string{"h_evict_ok"}) {
		t.Fatalf("unexpected qB delete calls: %+v", qbMock.deleteCalls)
	}

	// Protected / subscribed / manual / non-brush torrents must still exist in qBittorrent.
	for _, keepHash := range []string{"h_prot", "h_sub", "h_manual", "h_nonbrush_only"} {
		if _, ok := qbMock.torrents[keepHash]; !ok {
			t.Fatalf("immune torrent %s was wrongly deleted from qB", keepHash)
		}
	}
	if _, ok := qbMock.torrents["h_evict_ok"]; ok {
		t.Fatalf("evicted torrent h_evict_ok should be deleted from qB")
	}

	activeAfter, err := st.ListActiveBrushTorrents(0)
	if err != nil {
		t.Fatalf("ListActiveBrushTorrents: %v", err)
	}
	if len(activeAfter) != 3 {
		t.Fatalf("expected 3 remaining active brush rows (h_prot, h_sub, h_manual), got %d", len(activeAfter))
	}
}

func TestEvictForSpace_MountDeviceFilteringAndPathMappings(t *testing.T) {
	origFileLink := spaceEvictFileLinkFn
	origStatFS := spaceEvictStatFSFn
	t.Cleanup(func() {
		spaceEvictFileLinkFn = origFileLink
		spaceEvictStatFSFn = origStatFS
	})

	cfgMgr, st := setupTestEnv(t)
	localRoot := t.TempDir()
	mountADir := filepath.Join(localRoot, "mountA")
	mountBDir := filepath.Join(localRoot, "mountB")
	fileA := filepath.Join(mountADir, "brushA.mkv")
	fileBDir := filepath.Join(mountBDir, "DeepPack")
	fileB := filepath.Join(fileBDir, "sub", "brushB.mkv")
	createSizedFile(t, fileA, 5000)
	createSizedFile(t, fileB, 8000)

	if _, err := cfgMgr.Modify(func(c *config.Config) error {
		c.QBittorrent.PathMappings = []config.PathMapping{
			{SavePath: "/remote/downloads", ContainerPath: localRoot},
		}
		return nil
	}); err != nil {
		t.Fatalf("Modify PathMappings: %v", err)
	}

	spaceEvictStatFSFn = func(p string) (storage.FSUsage, error) {
		if p == mountADir || strings.HasPrefix(p, mountADir+string(filepath.Separator)) {
			return storage.FSUsage{TotalBytes: 100000, UsedBytes: 97000, FreeBytes: 3000, UsedPercent: 97, DeviceID: 100}, nil
		}
		if p == mountBDir || strings.HasPrefix(p, mountBDir+string(filepath.Separator)) {
			return storage.FSUsage{TotalBytes: 100000, UsedBytes: 50000, FreeBytes: 50000, UsedPercent: 50, DeviceID: 200}, nil
		}
		return storage.FSUsage{DeviceID: 999}, nil
	}

	var mountBLinkCalls int
	spaceEvictFileLinkFn = func(p string) (int64, uint64, uint64, uint64, time.Time, error) {
		size, _, ino, nlink, mtime, err := storage.FileLinkInfo(p)
		if err != nil {
			return 0, 0, 0, 0, time.Time{}, err
		}
		if strings.HasPrefix(p, mountADir) {
			return size, 100, ino, nlink, mtime, nil
		}
		if strings.HasPrefix(p, mountBDir) {
			mountBLinkCalls++
			return size, 200, ino, nlink, mtime, nil
		}
		return size, 999, ino, nlink, mtime, nil
	}

	qbMock := newMockQB()
	eng := NewEngine(cfgMgr, st, &mockMTeam{}, qbMock)
	taskID := seedBrushTask(t, eng)

	qbMock.torrents["h_mount_a"] = model.QBTorrent{
		Hash:        "h_mount_a",
		Name:        "brushA.mkv",
		Size:        5000,
		Progress:    1.0,
		State:       "stalledUP",
		SavePath:    "/remote/downloads/mountA",
		ContentPath: "/remote/downloads/mountA/brushA.mkv",
	}
	qbMock.torrents["h_mount_b"] = model.QBTorrent{
		Hash:        "h_mount_b",
		Name:        "DeepPack",
		Size:        8000,
		Progress:    1.0,
		State:       "stalledUP",
		SavePath:    "/remote/downloads/mountB",
		ContentPath: "/remote/downloads/mountB/DeepPack",
	}
	for _, bt := range []*model.BrushTorrent{
		{TaskID: taskID, MTeamID: "mta", Title: "brushA.mkv", Size: 5000, Enclosure: "https://ex/a", Hash: "h_mount_a"},
		{TaskID: taskID, MTeamID: "mtb", Title: "DeepPack", Size: 8000, Enclosure: "https://ex/b", Hash: "h_mount_b"},
	} {
		if _, err := st.AddBrushTorrent(bt); err != nil {
			t.Fatalf("AddBrushTorrent: %v", err)
		}
	}

	items, freed, err := eng.EvictForSpace(context.Background(), 100, 100000, false)
	if err != nil {
		t.Fatalf("EvictForSpace: %v", err)
	}
	if freed != 5000 {
		t.Fatalf("expected freed=5000 (mount 100 only), got %d", freed)
	}
	if len(items) != 1 || items[0].Path != fileA || items[0].Action != "deleted" {
		t.Fatalf("expected only mapped fileA evicted, got %+v", items)
	}
	if _, ok := qbMock.torrents["h_mount_b"]; !ok {
		t.Fatalf("mount 200 torrent must not be touched when evicting mount 100")
	}
	if mountBLinkCalls != 0 {
		t.Fatalf("expected SavePath mount pre-check to skip walking mountB tree, got %d FileLink calls on mountB", mountBLinkCalls)
	}
}

func TestEvictForSpace_HardlinkSafeRealFS(t *testing.T) {
	cfgMgr, st := setupTestEnv(t)
	qbMock := newMockQB()
	eng := NewEngine(cfgMgr, st, &mockMTeam{}, qbMock)
	taskID := seedBrushTask(t, eng)

	root := t.TempDir()
	dlDir := filepath.Join(root, "brush")
	mediaDir := filepath.Join(root, "media")
	if err := os.MkdirAll(dlDir, 0o755); err != nil {
		t.Fatalf("mkdir dlDir: %v", err)
	}
	if err := os.MkdirAll(mediaDir, 0o755); err != nil {
		t.Fatalf("mkdir mediaDir: %v", err)
	}
	devID := realDirDeviceID(t, dlDir)

	// 1. Single-file brush torrent hardlinked into mediaDir (real nlink == 2).
	hlSingle := filepath.Join(dlDir, "linked-single.mkv")
	createSizedFile(t, hlSingle, 6000)
	if err := os.Link(hlSingle, filepath.Join(mediaDir, "linked-single.mkv")); err != nil {
		t.Fatalf("os.Link single: %v", err)
	}

	// 2. Multi-file directory brush torrent where all files are hardlinked (real nlink == 2).
	hlDir := filepath.Join(dlDir, "LinkedPack")
	hlPackEp1 := filepath.Join(hlDir, "ep01.mkv")
	hlPackEp2 := filepath.Join(hlDir, "ep02.mkv")
	createSizedFile(t, hlPackEp1, 3000)
	createSizedFile(t, hlPackEp2, 3000)
	if err := os.Link(hlPackEp1, filepath.Join(mediaDir, "ep01.mkv")); err != nil {
		t.Fatalf("os.Link ep1: %v", err)
	}
	if err := os.Link(hlPackEp2, filepath.Join(mediaDir, "ep02.mkv")); err != nil {
		t.Fatalf("os.Link ep2: %v", err)
	}

	// 3. Normal unlinked brush torrent (nlink == 1, reclaimable = 4096).
	unlinked := filepath.Join(dlDir, "reclaimable.mkv")
	createSizedFile(t, unlinked, 4096)

	torrents := []struct {
		hash string
		name string
		path string
		size int64
	}{
		{"h_hl_single", "linked-single.mkv", hlSingle, 6000},
		{"h_hl_pack", "LinkedPack", hlDir, 6000},
		{"h_reclaim", "reclaimable.mkv", unlinked, 4096},
	}
	for _, tc := range torrents {
		qbMock.torrents[tc.hash] = model.QBTorrent{
			Hash:        tc.hash,
			Name:        tc.name,
			Size:        tc.size,
			Progress:    1.0,
			State:       "stalledUP",
			SavePath:    dlDir,
			ContentPath: tc.path,
		}
		if _, err := st.AddBrushTorrent(&model.BrushTorrent{
			TaskID:    taskID,
			MTeamID:   "mt-" + tc.hash,
			Title:     tc.name,
			Size:      tc.size,
			Enclosure: "https://ex/" + tc.hash,
			Hash:      tc.hash,
		}); err != nil {
			t.Fatalf("AddBrushTorrent %s: %v", tc.hash, err)
		}
	}

	items, freed, err := eng.EvictForSpace(context.Background(), devID, 20000, false)
	if err != nil {
		t.Fatalf("EvictForSpace: %v", err)
	}
	if freed != 4096 {
		t.Fatalf("expected freed=4096 (only unlinked torrent), got %d", freed)
	}

	skippedHardlink := 0
	deletedCount := 0
	for _, it := range items {
		if it.Tier != 2 || it.Category != "brush" {
			t.Fatalf("expected Tier=2 Category=brush, got %+v", it)
		}
		switch it.Action {
		case "skipped_hardlink":
			skippedHardlink++
			if it.Nlink < 2 || it.ReclaimableBytes != 0 || it.Deleted {
				t.Fatalf("invalid skipped_hardlink item: %+v", it)
			}
		case "deleted":
			deletedCount++
			if !it.Deleted || it.ReclaimableBytes != 4096 || it.Title != "reclaimable.mkv" {
				t.Fatalf("invalid deleted item: %+v", it)
			}
		default:
			t.Fatalf("unexpected item action: %+v", it)
		}
	}
	if skippedHardlink != 2 || deletedCount != 1 {
		t.Fatalf("expected 2 skipped_hardlink and 1 deleted, got skipped=%d deleted=%d items=%+v",
			skippedHardlink, deletedCount, items)
	}

	// Hardlinked torrents MUST remain untouched in qB and SQLite.
	if _, ok := qbMock.torrents["h_hl_single"]; !ok {
		t.Fatalf("hardlinked single-file torrent was wrongly deleted")
	}
	if _, ok := qbMock.torrents["h_hl_pack"]; !ok {
		t.Fatalf("hardlinked pack torrent was wrongly deleted")
	}
	if _, ok := qbMock.torrents["h_reclaim"]; ok {
		t.Fatalf("reclaimable torrent should have been deleted")
	}
}

func TestEvictForSpace_PriorityOrderAndTieBreakers(t *testing.T) {
	cfgMgr, st := setupTestEnv(t)
	qbMock := newMockQB()
	now := time.Date(2026, 6, 15, 12, 0, 0, 0, time.UTC)
	eng := NewEngine(cfgMgr, st, &mockMTeam{}, qbMock).WithClock(func() time.Time { return now })
	taskID := seedBrushTask(t, eng)

	dlDir := t.TempDir()
	devID := realDirDeviceID(t, dlDir)

	type spec struct {
		hash         string
		title        string
		progress     float64
		state        string
		freeDeadline string
		speedLimited bool
		upSpeed      int64
		ratio        float64
		addedOn      int64
	}

	// Deliberately insert in scrambled order.
	specs := []spec{
		{hash: "p3_dl_fast", title: "p3_dl_fast", progress: 0.5, state: "downloading", freeDeadline: now.Add(4 * time.Hour).Format(time.RFC3339), upSpeed: 5000, addedOn: 500},
		{hash: "p2_seed_fast", title: "p2_seed_fast", progress: 1.0, state: "uploading", upSpeed: 102400, ratio: 5.0, addedOn: 500},
		{hash: "p2_seed_slow_lowratio_new", title: "p2_seed_slow_lowratio_new", progress: 1.0, state: "stalledUP", upSpeed: 0, ratio: 1.2, addedOn: 3000},
		{hash: "p1_exp_free", title: "p1_exp_free", progress: 0.4, state: "downloading", freeDeadline: now.Add(-1 * time.Hour).Format(time.RFC3339), upSpeed: 50000, addedOn: 2000},
		{hash: "p3_dl_slow_new", title: "p3_dl_slow_new", progress: 0.6, state: "downloading", freeDeadline: now.Add(2 * time.Hour).Format(time.RFC3339), upSpeed: 100, addedOn: 2000},
		{hash: "p2_seed_slow_highratio", title: "p2_seed_slow_highratio", progress: 1.0, state: "stalledUP", upSpeed: 0, ratio: 3.5, addedOn: 2000},
		{hash: "p3_dl_slow_old", title: "p3_dl_slow_old", progress: 0.2, state: "downloading", upSpeed: 100, addedOn: 1000},
		{hash: "p2_seed_slow_lowratio_old", title: "p2_seed_slow_lowratio_old", progress: 1.0, state: "stalledUP", upSpeed: 0, ratio: 1.2, addedOn: 1000},
		{hash: "p1_speedlim", title: "p1_speedlim", progress: 0.3, state: "downloading", speedLimited: true, upSpeed: 0, addedOn: 4000},
	}

	for _, sp := range specs {
		p := filepath.Join(dlDir, sp.title+".mkv")
		createSizedFile(t, p, 1000)
		qbMock.torrents[sp.hash] = model.QBTorrent{
			Hash:        sp.hash,
			Name:        sp.title,
			Size:        1000,
			Progress:    sp.progress,
			State:       sp.state,
			SavePath:    dlDir,
			ContentPath: p,
			UpSpeed:     sp.upSpeed,
			Ratio:       sp.ratio,
			AddedOn:     sp.addedOn,
		}
		id, err := st.AddBrushTorrent(&model.BrushTorrent{
			TaskID:       taskID,
			MTeamID:      "mt-" + sp.hash,
			Title:        sp.title,
			Size:         1000,
			Enclosure:    "https://ex/" + sp.hash,
			Hash:         sp.hash,
			FreeDeadline: sp.freeDeadline,
		})
		if err != nil {
			t.Fatalf("AddBrushTorrent %s: %v", sp.hash, err)
		}
		if sp.speedLimited {
			if err := st.UpdateBrushTorrentState(id, true, false, 0, 0); err != nil {
				t.Fatalf("UpdateBrushTorrentState %s: %v", sp.hash, err)
			}
		}
	}

	items, freed, err := eng.EvictForSpace(context.Background(), devID, 100000, true)
	if err != nil {
		t.Fatalf("EvictForSpace dryRun: %v", err)
	}
	if freed != 9000 {
		t.Fatalf("expected freed=9000, got %d", freed)
	}

	gotOrder := make([]string, 0, len(items))
	for _, it := range items {
		if it.Action != "would_delete" || it.Deleted {
			t.Fatalf("dryRun item must have Action=would_delete Deleted=false, got %+v", it)
		}
		gotOrder = append(gotOrder, it.Title)
	}

	wantOrder := []string{
		// Priority 1: Expired free incomplete (UpSpeed ASC)
		"p1_speedlim",
		"p1_exp_free",
		// Priority 2: Completed/seeding (UpSpeed ASC, Ratio DESC, AddedOn ASC)
		"p2_seed_slow_highratio",
		"p2_seed_slow_lowratio_old",
		"p2_seed_slow_lowratio_new",
		"p2_seed_fast",
		// Priority 3: Downloading (UpSpeed ASC, AddedOn ASC)
		"p3_dl_slow_old",
		"p3_dl_slow_new",
		"p3_dl_fast",
	}
	if !reflect.DeepEqual(gotOrder, wantOrder) {
		t.Fatalf("eviction order mismatch:\ngot:  %v\nwant: %v", gotOrder, wantOrder)
	}
}

func TestEvictForSpace_TargetBytesEarlyStopAndDryRunVsReal(t *testing.T) {
	cfgMgr, st := setupTestEnv(t)
	qbMock := newMockQB()
	eng := NewEngine(cfgMgr, st, &mockMTeam{}, qbMock)
	taskID := seedBrushTask(t, eng)

	dlDir := t.TempDir()
	devID := realDirDeviceID(t, dlDir)

	for i, sp := range []struct {
		hash    string
		upSpeed int64
	}{
		{"h1", 10},
		{"h2", 20},
		{"h3", 30},
		{"h4", 40},
	} {
		p := filepath.Join(dlDir, sp.hash+".mkv")
		createSizedFile(t, p, 2000)
		qbMock.torrents[sp.hash] = model.QBTorrent{
			Hash:        sp.hash,
			Name:        sp.hash,
			Size:        2000,
			Progress:    1.0,
			State:       "stalledUP",
			SavePath:    dlDir,
			ContentPath: p,
			UpSpeed:     sp.upSpeed,
			Uploaded:    int64((i + 1) * 500),
			Downloaded:  2000,
			AddedOn:     1000,
		}
		if _, err := st.AddBrushTorrent(&model.BrushTorrent{
			TaskID:    taskID,
			MTeamID:   "mt-" + sp.hash,
			Title:     sp.hash,
			Size:      2000,
			Enclosure: "https://ex/" + sp.hash,
			Hash:      sp.hash,
		}); err != nil {
			t.Fatalf("AddBrushTorrent %s: %v", sp.hash, err)
		}
	}

	// Step 1: Dry-run targeting 3500 bytes -> should stop after 2 torrents (4000 bytes), touch nothing.
	dryItems, dryFreed, err := eng.EvictForSpace(context.Background(), devID, 3500, true)
	if err != nil {
		t.Fatalf("EvictForSpace dryRun: %v", err)
	}
	if dryFreed != 4000 || len(dryItems) != 2 {
		t.Fatalf("expected dryFreed=4000 and 2 items, got freed=%d items=%+v", dryFreed, dryItems)
	}
	if dryItems[0].Title != "h1" || dryItems[1].Title != "h2" {
		t.Fatalf("expected h1 then h2, got %+v", dryItems)
	}
	if len(qbMock.deleteCalls) != 0 {
		t.Fatalf("dryRun must not call DeleteTorrents, got %+v", qbMock.deleteCalls)
	}
	activeAfterDry, _ := st.ListActiveBrushTorrents(taskID)
	if len(activeAfterDry) != 4 {
		t.Fatalf("dryRun must not mark torrents removed in SQLite, got %d active", len(activeAfterDry))
	}

	// Step 2: Real run targeting 3500 bytes -> deletes ONLY h1 & h2 with deleteFiles=true, updates SQLite.
	realItems, realFreed, err := eng.EvictForSpace(context.Background(), devID, 3500, false)
	if err != nil {
		t.Fatalf("EvictForSpace real: %v", err)
	}
	if realFreed != 4000 || len(realItems) != 2 {
		t.Fatalf("expected realFreed=4000 and 2 items, got freed=%d items=%+v", realFreed, realItems)
	}
	for i, wantTitle := range []string{"h1", "h2"} {
		if realItems[i].Action != "deleted" || !realItems[i].Deleted || realItems[i].Title != wantTitle {
			t.Fatalf("unexpected real item %d: %+v", i, realItems[i])
		}
	}
	if len(qbMock.deleteCalls) != 2 {
		t.Fatalf("expected 2 DeleteTorrents calls, got %d", len(qbMock.deleteCalls))
	}
	for _, dc := range qbMock.deleteCalls {
		if !dc.deleteFiles {
			t.Fatalf("DeleteTorrents must be called with deleteFiles=true: %+v", dc)
		}
	}

	// Verify h3 & h4 remain untouched in qB and SQLite, and task remove_count incremented by 2.
	if _, ok := qbMock.torrents["h3"]; !ok {
		t.Fatalf("h3 should remain in qB after targetBytes reached")
	}
	if _, ok := qbMock.torrents["h4"]; !ok {
		t.Fatalf("h4 should remain in qB after targetBytes reached")
	}
	activeAfterReal, _ := st.ListActiveBrushTorrents(taskID)
	if len(activeAfterReal) != 2 {
		t.Fatalf("expected 2 active brush torrents remaining, got %d", len(activeAfterReal))
	}
	task, err := st.GetBrushTask(taskID)
	if err != nil {
		t.Fatalf("GetBrushTask: %v", err)
	}
	if task.RemoveCount != 2 {
		t.Fatalf("expected task RemoveCount=2, got %d", task.RemoveCount)
	}
}

func TestEvictForSpace_FlatLayoutGetTorrentFilesPartialHardlinkAndIncompleteExt(t *testing.T) {
	cfgMgr, st := setupTestEnv(t)
	qbMock := newMockQB()
	eng := NewEngine(cfgMgr, st, &mockMTeam{}, qbMock)
	taskID := seedBrushTask(t, eng)

	root := t.TempDir()
	dlDir := filepath.Join(root, "brush")
	mediaDir := filepath.Join(root, "media")
	if err := os.MkdirAll(dlDir, 0o755); err != nil {
		t.Fatalf("mkdir dlDir: %v", err)
	}
	if err := os.MkdirAll(mediaDir, 0o755); err != nil {
		t.Fatalf("mkdir mediaDir: %v", err)
	}
	devID := realDirDeviceID(t, dlDir)

	// 1. Flat-layout torrent (ContentPath == SavePath) with 1 hardlinked file (3000B, nlink=2) +
	// 1 small incomplete .!qB file (1500B, nlink=1): reclaimable (1500B) < max(64 MiB, total/2),
	// so it MUST be skipped_hardlink rather than destroying a seeding hardlinked torrent!
	linkedFile := filepath.Join(dlDir, "linked.mkv")
	partialFile := filepath.Join(dlDir, "extra.mkv.!qB")
	createSizedFile(t, linkedFile, 3000)
	createSizedFile(t, partialFile, 1500)
	if err := os.Link(linkedFile, filepath.Join(mediaDir, "linked.mkv")); err != nil {
		t.Fatalf("os.Link: %v", err)
	}

	// 2. Flat-layout unlinked torrent with regular file + incomplete .!qB file -> fully reclaimable!
	flatMain := filepath.Join(dlDir, "unlinked-main.mkv")
	flatPart := filepath.Join(dlDir, "unlinked-part.mkv.!qB")
	createSizedFile(t, flatMain, 2000)
	createSizedFile(t, flatPart, 1500)

	qbMock.torrents["h_flat_hl"] = model.QBTorrent{
		Hash:        "h_flat_hl",
		Name:        "FlatHardlinked",
		Size:        4500,
		Progress:    0.8,
		State:       "downloading",
		SavePath:    dlDir,
		ContentPath: dlDir, // flat layout: ContentPath == SavePath
	}
	qbMock.filesByHash["h_flat_hl"] = []model.QBTorrentFile{
		{Index: 0, Name: "linked.mkv", Size: 3000, Progress: 1.0, Priority: 1},
		{Index: 1, Name: "extra.mkv", Size: 1500, Progress: 0.5, Priority: 1},
	}

	qbMock.torrents["h_flat_free"] = model.QBTorrent{
		Hash:        "h_flat_free",
		Name:        "FlatUnlinked",
		Size:        3500,
		Progress:    0.8,
		State:       "downloading",
		SavePath:    dlDir,
		ContentPath: dlDir,
	}
	qbMock.filesByHash["h_flat_free"] = []model.QBTorrentFile{
		{Index: 0, Name: "unlinked-main.mkv", Size: 2000, Progress: 1.0, Priority: 1},
		{Index: 1, Name: "unlinked-part.mkv", Size: 1500, Progress: 0.5, Priority: 1},
	}

	for _, bt := range []*model.BrushTorrent{
		{TaskID: taskID, MTeamID: "mt-flat-hl", Title: "FlatHardlinked", Size: 4500, Enclosure: "https://ex/flat-hl", Hash: "h_flat_hl"},
		{TaskID: taskID, MTeamID: "mt-flat-free", Title: "FlatUnlinked", Size: 3500, Enclosure: "https://ex/flat-free", Hash: "h_flat_free"},
	} {
		if _, err := st.AddBrushTorrent(bt); err != nil {
			t.Fatalf("AddBrushTorrent: %v", err)
		}
	}

	items, freed, err := eng.EvictForSpace(context.Background(), devID, 5000, true)
	if err != nil {
		t.Fatalf("EvictForSpace: %v", err)
	}
	if freed != 3500 {
		t.Fatalf("expected reclaimable freed=3500 (flat unlinked + .!qB only), got %d (items=%+v)", freed, items)
	}
	var gotSkipped, gotWouldDelete bool
	for _, it := range items {
		switch it.Title {
		case "FlatHardlinked":
			gotSkipped = true
			if it.Action != "skipped_hardlink" || it.ReclaimableBytes != 0 || it.SizeBytes != 4500 {
				t.Fatalf("expected FlatHardlinked skipped_hardlink with 0 reclaimable, got %+v", it)
			}
		case "FlatUnlinked":
			gotWouldDelete = true
			if it.Action != "would_delete" || it.ReclaimableBytes != 3500 || it.SizeBytes != 3500 {
				t.Fatalf("expected FlatUnlinked would_delete 3500B, got %+v", it)
			}
		}
	}
	if !gotSkipped || !gotWouldDelete {
		t.Fatalf("expected both FlatHardlinked (skipped_hardlink) and FlatUnlinked (would_delete), got %+v", items)
	}
}

func TestEvictForSpace_HardlinkedVideoPlusTinyNfoSkippedAndLargeMajorityReclaimable(t *testing.T) {
	origFileLink := spaceEvictFileLinkFn
	origStatFS := spaceEvictStatFSFn
	t.Cleanup(func() {
		spaceEvictFileLinkFn = origFileLink
		spaceEvictStatFSFn = origStatFS
	})

	cfgMgr, st := setupTestEnv(t)
	qbMock := newMockQB()
	eng := NewEngine(cfgMgr, st, &mockMTeam{}, qbMock)
	taskID := seedBrushTask(t, eng)

	dlDir := t.TempDir()
	// 1. 40 GiB hardlinked video + 20 KiB unlinked .nfo sidecar -> MUST be skipped_hardlink!
	packTinySidecar := filepath.Join(dlDir, "Remux.4K.Movie")
	bigVideo := filepath.Join(packTinySidecar, "movie.mkv")
	tinyNfo := filepath.Join(packTinySidecar, "movie.nfo")
	createSizedFile(t, bigVideo, 1024)
	createSizedFile(t, tinyNfo, 256)

	// 2. Pack with 100 MiB hardlinked episode + 200 MiB unlinked episodes -> reclaimable 200 MiB >= max(64 MiB, 150 MiB) -> evicted!
	packMostlyUnlinked := filepath.Join(dlDir, "MostlyUnlinkedPack")
	epLinked := filepath.Join(packMostlyUnlinked, "ep01.mkv")
	epUnlinked := filepath.Join(packMostlyUnlinked, "ep02.mkv")
	createSizedFile(t, epLinked, 512)
	createSizedFile(t, epUnlinked, 512)

	const (
		devID   uint64 = 707
		gib40   int64  = 40 << 30
		kib20   int64  = 20 << 10
		mib100  int64  = 100 << 20
		mib200  int64  = 200 << 20
	)

	spaceEvictStatFSFn = func(_ string) (storage.FSUsage, error) {
		return storage.FSUsage{TotalBytes: 100 << 30, UsedBytes: 97 << 30, FreeBytes: 3 << 30, UsedPercent: 97, DeviceID: devID}, nil
	}
	spaceEvictFileLinkFn = func(p string) (int64, uint64, uint64, uint64, time.Time, error) {
		switch p {
		case bigVideo:
			return gib40, devID, 1001, 2, time.Now(), nil
		case tinyNfo:
			return kib20, devID, 1002, 1, time.Now(), nil
		case epLinked:
			return mib100, devID, 2001, 2, time.Now(), nil
		case epUnlinked:
			return mib200, devID, 2002, 1, time.Now(), nil
		default:
			return 0, 0, 0, 0, time.Time{}, os.ErrNotExist
		}
	}

	qbMock.torrents["h_40g_nfo"] = model.QBTorrent{
		Hash:        "h_40g_nfo",
		Name:        "Remux.4K.Movie",
		Size:        gib40 + kib20,
		Progress:    1.0,
		State:       "stalledUP",
		SavePath:    dlDir,
		ContentPath: packTinySidecar,
	}
	qbMock.torrents["h_majority_free"] = model.QBTorrent{
		Hash:        "h_majority_free",
		Name:        "MostlyUnlinkedPack",
		Size:        mib100 + mib200,
		Progress:    1.0,
		State:       "stalledUP",
		SavePath:    dlDir,
		ContentPath: packMostlyUnlinked,
	}
	for _, bt := range []*model.BrushTorrent{
		{TaskID: taskID, MTeamID: "mt-40g", Title: "Remux.4K.Movie", Size: gib40 + kib20, Enclosure: "https://ex/40g", Hash: "h_40g_nfo"},
		{TaskID: taskID, MTeamID: "mt-maj", Title: "MostlyUnlinkedPack", Size: mib100 + mib200, Enclosure: "https://ex/maj", Hash: "h_majority_free"},
	} {
		if _, err := st.AddBrushTorrent(bt); err != nil {
			t.Fatalf("AddBrushTorrent: %v", err)
		}
	}

	items, freed, err := eng.EvictForSpace(context.Background(), devID, 1<<30, false)
	if err != nil {
		t.Fatalf("EvictForSpace: %v", err)
	}
	if freed != mib200 {
		t.Fatalf("expected freed=%d (only MostlyUnlinkedPack unlinked portion), got %d", mib200, freed)
	}
	if _, ok := qbMock.torrents["h_40g_nfo"]; !ok {
		t.Fatalf("40 GiB hardlinked torrent with tiny 20 KiB .nfo MUST NOT be deleted!")
	}
	if _, ok := qbMock.torrents["h_majority_free"]; ok {
		t.Fatalf("MostlyUnlinkedPack (>=64 MiB and >=50%% reclaimable) should be deleted")
	}

	var saw40GSkip, sawMajDel bool
	for _, it := range items {
		switch it.Title {
		case "Remux.4K.Movie":
			saw40GSkip = true
			if it.Action != "skipped_hardlink" || it.Deleted || it.ReclaimableBytes != 0 || it.Nlink != 2 {
				t.Fatalf("unexpected 40G hardlink item: %+v", it)
			}
		case "MostlyUnlinkedPack":
			sawMajDel = true
			if it.Action != "deleted" || !it.Deleted || it.ReclaimableBytes != mib200 || it.SizeBytes != mib100+mib200 {
				t.Fatalf("unexpected MostlyUnlinkedPack item: %+v", it)
			}
		}
	}
	if !saw40GSkip || !sawMajDel {
		t.Fatalf("missing expected items: 40GSkip=%v majDel=%v items=%+v", saw40GSkip, sawMajDel, items)
	}
}

type failFirstDeleteQB struct {
	*mockQB
	failHash string
}

func (q *failFirstDeleteQB) DeleteTorrents(ctx context.Context, hashes []string, deleteFiles bool) error {
	for _, h := range hashes {
		if h == q.failHash {
			return errors.New("qb timeout deleting torrent")
		}
	}
	return q.mockQB.DeleteTorrents(ctx, hashes, deleteFiles)
}

func TestEvictForSpace_DeleteErrorPreservesRowAndContinues(t *testing.T) {
	cfgMgr, st := setupTestEnv(t)
	baseQB := newMockQB()
	qbMock := &failFirstDeleteQB{mockQB: baseQB, failHash: "h_fail"}
	eng := NewEngine(cfgMgr, st, &mockMTeam{}, qbMock)
	taskID := seedBrushTask(t, eng)

	dlDir := t.TempDir()
	devID := realDirDeviceID(t, dlDir)

	for _, tc := range []struct {
		hash    string
		upSpeed int64
	}{
		{"h_fail", 10},
		{"h_ok", 20},
	} {
		p := filepath.Join(dlDir, tc.hash+".mkv")
		createSizedFile(t, p, 3000)
		baseQB.torrents[tc.hash] = model.QBTorrent{
			Hash:        tc.hash,
			Name:        tc.hash,
			Size:        3000,
			Progress:    1.0,
			State:       "stalledUP",
			SavePath:    dlDir,
			ContentPath: p,
			UpSpeed:     tc.upSpeed,
		}
		if _, err := st.AddBrushTorrent(&model.BrushTorrent{
			TaskID:    taskID,
			MTeamID:   "mt-" + tc.hash,
			Title:     tc.hash,
			Size:      3000,
			Enclosure: "https://ex/" + tc.hash,
			Hash:      tc.hash,
		}); err != nil {
			t.Fatalf("AddBrushTorrent %s: %v", tc.hash, err)
		}
	}

	items, freed, err := eng.EvictForSpace(context.Background(), devID, 2500, false)
	if err != nil {
		t.Fatalf("EvictForSpace should not fail fatally on single torrent delete error: %v", err)
	}
	if freed != 3000 {
		t.Fatalf("expected freed=3000 from h_ok, got %d", freed)
	}
	if len(items) != 2 || items[0].Action != "error" || items[0].Deleted || items[1].Action != "deleted" || !items[1].Deleted {
		t.Fatalf("expected error for h_fail then deleted for h_ok, got %+v", items)
	}

	activeAfter, _ := st.ListActiveBrushTorrents(taskID)
	if len(activeAfter) != 1 || activeAfter[0].Hash != "h_fail" {
		t.Fatalf("expected h_fail to remain active in SQLite, got %+v", activeAfter)
	}
}

func TestEvictForSpace_EndToEndWithSpaceGuard(t *testing.T) {
	cfgMgr, st := setupTestEnv(t)
	qbMock := newMockQB()
	eng := NewEngine(cfgMgr, st, &mockMTeam{}, qbMock)
	taskID := seedBrushTask(t, eng)

	root := t.TempDir()
	brushDir := filepath.Join(root, "brush")
	mediaDir := filepath.Join(root, "movies")
	if err := os.MkdirAll(brushDir, 0o755); err != nil {
		t.Fatalf("mkdir brushDir: %v", err)
	}
	if err := os.MkdirAll(mediaDir, 0o755); err != nil {
		t.Fatalf("mkdir mediaDir: %v", err)
	}
	devID := realDirDeviceID(t, brushDir)

	if _, err := cfgMgr.Modify(func(c *config.Config) error {
		c.Organizer.MoviePath = mediaDir
		c.Brush.DefaultSavePath = brushDir
		c.StorageGuard.Enabled = true
		c.StorageGuard.WatchPaths = []string{brushDir}
		c.StorageGuard.TriggerPercent = 96
		c.StorageGuard.TargetPercent = 90
		c.StorageGuard.CleanCaches = false
		c.StorageGuard.CleanQuarantine = false
		c.StorageGuard.CleanBrushTorrents = true
		c.StorageGuard.CleanDuplicateVersions = false
		c.StorageGuard.CleanWatchedMedia = false
		c.StorageGuard.CleanOldUnwatchedMedia = false
		return nil
	}); err != nil {
		t.Fatalf("Modify config: %v", err)
	}

	p := filepath.Join(brushDir, "big-brush.mkv")
	createSizedFile(t, p, 8192)
	qbMock.torrents["h_sg"] = model.QBTorrent{
		Hash:        "h_sg",
		Name:        "big-brush.mkv",
		Size:        8192,
		Progress:    1.0,
		State:       "stalledUP",
		SavePath:    brushDir,
		ContentPath: p,
		UpSpeed:     0,
		Ratio:       2.5,
	}
	if _, err := st.AddBrushTorrent(&model.BrushTorrent{
		TaskID:    taskID,
		MTeamID:   "mt-sg",
		Title:     "big-brush.mkv",
		Size:      8192,
		Enclosure: "https://ex/sg",
		Hash:      "h_sg",
	}); err != nil {
		t.Fatalf("AddBrushTorrent: %v", err)
	}

	sg := storage.NewSpaceGuard(cfgMgr, nil, eng, nil)
	statCalls := 0
	sg.SetStatFSFunc(func(_ string) (storage.FSUsage, error) {
		statCalls++
		if statCalls <= 2 {
			// Before cleanup: 97% used (>96% trigger), needs 7000 bytes to reach 90%.
			return storage.FSUsage{
				TotalBytes:  100000,
				UsedBytes:   97000,
				FreeBytes:   3000,
				UsedPercent: 97.0,
				DeviceID:    devID,
			}, nil
		}
		// After cleanup: recovered to 88%.
		return storage.FSUsage{
			TotalBytes:  100000,
			UsedBytes:   88000,
			FreeBytes:   12000,
			UsedPercent: 88.0,
			DeviceID:    devID,
		}, nil
	})

	report, err := sg.RunCleanup(context.Background(), "auto", false, false)
	if err != nil {
		t.Fatalf("SpaceGuard.RunCleanup: %v", err)
	}
	if report.TotalFreedBytes != 8192 || report.DeletedCount != 1 || report.CircuitTriggered {
		t.Fatalf("unexpected SpaceGuard report: %+v", report)
	}
	if len(report.Items) != 1 || report.Items[0].Tier != 2 || report.Items[0].Category != "brush" || report.Items[0].Action != "deleted" {
		t.Fatalf("unexpected report items: %+v", report.Items)
	}
	if _, exists := qbMock.torrents["h_sg"]; exists {
		t.Fatalf("expected h_sg deleted from qB via SpaceGuard Tier 2")
	}
	activeAfter, _ := st.ListActiveBrushTorrents(taskID)
	if len(activeAfter) != 0 {
		t.Fatalf("expected 0 active brush torrents after SpaceGuard eviction, got %d", len(activeAfter))
	}
}

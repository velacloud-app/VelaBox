package brush

import (
	"context"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"velabox/internal/config"
	"velabox/internal/model"
	"velabox/internal/mteam"
	"velabox/internal/store"
)

// Compile-time check that *mteam.Client satisfies brush.MTeamClient.
var _ MTeamClient = (*mteam.Client)(nil)

// --- Mock MTeamClient ---

type mockMTeam struct {
	mu           sync.Mutex
	rssItems     []model.MTeamTorrent
	searchItems  []model.MTeamTorrent
	largePacks   []model.MTeamTorrent
	details      map[string]*model.MTeamTorrent
	detailCalls  []string
	genDLCalls   []string
	torrentBytes map[string][]byte
}

func (m *mockMTeam) ParseRSS(ctx context.Context, rssURL string) ([]model.MTeamTorrent, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	cp := append([]model.MTeamTorrent(nil), m.rssItems...)
	return cp, nil
}

func (m *mockMTeam) GetDetail(ctx context.Context, torrentIDOrURL string) (*model.MTeamTorrent, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.detailCalls = append(m.detailCalls, torrentIDOrURL)
	id := mteam.ExtractTorrentID(torrentIDOrURL)
	if d, ok := m.details[torrentIDOrURL]; ok {
		cp := *d
		return &cp, nil
	}
	if d, ok := m.details[id]; ok {
		cp := *d
		return &cp, nil
	}
	return nil, fmt.Errorf("detail not found for %s", torrentIDOrURL)
}

func (m *mockMTeam) Search(ctx context.Context, opts mteam.SearchOptions) ([]model.MTeamTorrent, int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	cp := append([]model.MTeamTorrent(nil), m.searchItems...)
	return cp, len(cp), nil
}

func (m *mockMTeam) FetchLargePacks(ctx context.Context, minGB float64, categories []string) ([]model.MTeamTorrent, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	cp := append([]model.MTeamTorrent(nil), m.largePacks...)
	return cp, nil
}

func (m *mockMTeam) GenDownloadURL(ctx context.Context, torrentIDOrURL string) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.genDLCalls = append(m.genDLCalls, torrentIDOrURL)
	if strings.Contains(torrentIDOrURL, "api/rss/dl") {
		return torrentIDOrURL, nil
	}
	id := mteam.ExtractTorrentID(torrentIDOrURL)
	return "https://api.m-team.cc/dl/" + id + ".torrent", nil
}

func (m *mockMTeam) DownloadTorrentBytes(ctx context.Context, downloadURL string) ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if b, ok := m.torrentBytes[downloadURL]; ok {
		return b, nil
	}
	return []byte("d8:announce10:http://pt/e"), nil
}

// --- Mock QBClient (also implements optional qbResumer) ---

type addedFileCall struct {
	filename  string
	savePath  string
	category  string
	tags      string
	paused    bool
	upLimitKB int64
	dlLimitKB int64
}

type priorityCall struct {
	hash     string
	fileIDs  []int
	priority int
}

type limitCall struct {
	hashes []string
	limit  int64
}

type deleteCall struct {
	hashes      []string
	deleteFiles bool
}

type mockQB struct {
	mu            sync.Mutex
	torrents      map[string]model.QBTorrent
	filesByHash   map[string][]model.QBTorrentFile
	nextHashSeq   int
	addedFiles    []addedFileCall
	priorityCalls []priorityCall
	limitCalls    []limitCall
	deleteCalls   []deleteCall
	resumedHashes []string
	defaultFiles  []model.QBTorrentFile
	failNextAdd   error
}

func newMockQB() *mockQB {
	return &mockQB{
		torrents:    make(map[string]model.QBTorrent),
		filesByHash: make(map[string][]model.QBTorrentFile),
	}
}

func (q *mockQB) ListTorrents(ctx context.Context, hashes []string, category string, tag string) ([]model.QBTorrent, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	hashSet := make(map[string]struct{}, len(hashes))
	for _, h := range hashes {
		hashSet[h] = struct{}{}
	}
	var out []model.QBTorrent
	for _, t := range q.torrents {
		if len(hashSet) > 0 {
			if _, ok := hashSet[t.Hash]; !ok {
				continue
			}
		}
		if category != "" && t.Category != category {
			continue
		}
		if tag != "" && !hasTag(t.Tags, tag) {
			continue
		}
		out = append(out, t)
	}
	return out, nil
}

func (q *mockQB) GetTorrentFiles(ctx context.Context, hash string) ([]model.QBTorrentFile, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if f, ok := q.filesByHash[hash]; ok {
		return append([]model.QBTorrentFile(nil), f...), nil
	}
	if len(q.defaultFiles) > 0 {
		return append([]model.QBTorrentFile(nil), q.defaultFiles...), nil
	}
	return nil, errors.New("no files")
}

func (q *mockQB) AddTorrentFile(ctx context.Context, filename string, data []byte, savePath, category, tags string, paused bool, upLimitKB, dlLimitKB int64) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.failNextAdd != nil {
		err := q.failNextAdd
		q.failNextAdd = nil
		return err
	}
	q.addedFiles = append(q.addedFiles, addedFileCall{
		filename:  filename,
		savePath:  savePath,
		category:  category,
		tags:      tags,
		paused:    paused,
		upLimitKB: upLimitKB,
		dlLimitKB: dlLimitKB,
	})
	q.nextHashSeq++
	hash := fmt.Sprintf("hash_%03d", q.nextHashSeq)
	state := "downloading"
	if paused {
		state = "pausedDL"
	}
	q.torrents[hash] = model.QBTorrent{
		Hash:     hash,
		Name:     filename,
		Category: category,
		Tags:     tags,
		SavePath: savePath,
		Progress: 0.0,
		State:    state,
	}
	if len(q.defaultFiles) > 0 {
		q.filesByHash[hash] = append([]model.QBTorrentFile(nil), q.defaultFiles...)
	}
	return nil
}

func (q *mockQB) AddTorrentURL(ctx context.Context, url, savePath, category, tags string, paused bool, upLimitKB, dlLimitKB int64) error {
	return q.AddTorrentFile(ctx, url, nil, savePath, category, tags, paused, upLimitKB, dlLimitKB)
}

func (q *mockQB) SetFilePriority(ctx context.Context, hash string, fileIDs []int, priority int) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.priorityCalls = append(q.priorityCalls, priorityCall{
		hash:     hash,
		fileIDs:  append([]int(nil), fileIDs...),
		priority: priority,
	})
	return nil
}

func (q *mockQB) SetDownloadLimit(ctx context.Context, hashes []string, limitBytesPerSec int64) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.limitCalls = append(q.limitCalls, limitCall{
		hashes: append([]string(nil), hashes...),
		limit:  limitBytesPerSec,
	})
	for _, h := range hashes {
		if t, ok := q.torrents[h]; ok {
			t.DlLimit = limitBytesPerSec
			q.torrents[h] = t
		}
	}
	return nil
}

func (q *mockQB) DeleteTorrents(ctx context.Context, hashes []string, deleteFiles bool) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.deleteCalls = append(q.deleteCalls, deleteCall{
		hashes:      append([]string(nil), hashes...),
		deleteFiles: deleteFiles,
	})
	for _, h := range hashes {
		delete(q.torrents, h)
	}
	return nil
}

func (q *mockQB) ResumeTorrents(ctx context.Context, hashes []string) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.resumedHashes = append(q.resumedHashes, hashes...)
	for _, h := range hashes {
		if t, ok := q.torrents[h]; ok {
			t.State = "downloading"
			q.torrents[h] = t
		}
	}
	return nil
}

func setupTestEnv(t *testing.T) (*config.Manager, *store.Store) {
	t.Helper()
	dir := t.TempDir()
	cfgMgr, err := config.NewManager(filepath.Join(dir, "config.yaml"))
	if err != nil {
		t.Fatalf("new config manager: %v", err)
	}
	st, err := store.Open(filepath.Join(dir, "velabox.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return cfgMgr, st
}

func TestRunTaskRSSDetailEnrichmentFilteringAndDedup(t *testing.T) {
	cfgMgr, st := setupTestEnv(t)
	now := time.Date(2026, 5, 10, 12, 0, 0, 0, time.FixedZone("CST", 8*3600))

	mt := &mockMTeam{
		rssItems: []model.MTeamTorrent{
			// 1. M-Team new RSS without enclosure -> needs detail enrichment, passes all rules
			{
				ID:          "101",
				Title:       "HotMovie.2026.2160p.REMUX",
				PageURL:     "https://kp.m-team.cc/detail/101",
				CreatedDate: now.Add(-1 * time.Hour),
			},
			// 2. Non-free -> filtered out by FreeOnly
			{
				ID:          "102",
				Title:       "PaidMovie.2026.2160p",
				PageURL:     "https://kp.m-team.cc/detail/102",
				CreatedDate: now.Add(-1 * time.Hour),
			},
			// 3. HR torrent -> filtered out by ExcludeHR
			{
				ID:          "103",
				Title:       "HRMovie.2026.2160p",
				PageURL:     "https://kp.m-team.cc/detail/103",
				CreatedDate: now.Add(-1 * time.Hour),
			},
			// 4. Excluded by regex
			{
				ID:          "104",
				Title:       "HotMovie.CAM.2026.2160p",
				PageURL:     "https://kp.m-team.cc/detail/104",
				CreatedDate: now.Add(-1 * time.Hour),
			},
			// 5. Too old (> MaxPubAgeHours)
			{
				ID:          "105",
				Title:       "OldMovie.2020.2160p",
				PageURL:     "https://kp.m-team.cc/detail/105",
				CreatedDate: now.Add(-48 * time.Hour),
			},
		},
		details: map[string]*model.MTeamTorrent{
			"101": {
				ID:              "101",
				Size:            25 * bytesPerGB,
				Seeders:         10,
				Discount:        "FREE",
				DiscountEndTime: "2026-05-12 12:00:00",
				Free:            true,
			},
			"102": {
				ID:       "102",
				Size:     20 * bytesPerGB,
				Seeders:  10,
				Discount: "NORMAL",
				Free:     false,
			},
			"103": {
				ID:              "103",
				Size:            20 * bytesPerGB,
				Seeders:         10,
				Discount:        "FREE",
				DiscountEndTime: "2026-05-12 12:00:00",
				Free:            true,
				HR:              true,
			},
			"104": {
				ID:              "104",
				Size:            20 * bytesPerGB,
				Seeders:         10,
				Discount:        "FREE",
				DiscountEndTime: "2026-05-12 12:00:00",
				Free:            true,
			},
			"105": {
				ID:              "105",
				Size:            20 * bytesPerGB,
				Seeders:         10,
				Discount:        "FREE",
				DiscountEndTime: "2026-05-12 12:00:00",
				Free:            true,
			},
		},
	}
	qb := newMockQB()

	eng := NewEngine(cfgMgr, st, mt, qb).WithClock(func() time.Time { return now }).WithPollWait(0)
	taskID, err := eng.SaveTask(&model.BrushTask{
		Name:       "MTeam-RSS",
		SourceType: "rss",
		RSSURL:     "https://rss.m-team.cc/feed",
		State:      "Y",
		Rule: model.BrushRule{
			FreeOnly:       true,
			ExcludeHR:      true,
			MinSizeGB:      10,
			MaxSizeGB:      50,
			MinSeeders:     2,
			MaxSeeders:     30,
			MaxPubAgeHours: 24,
			IncludeRegex:   `2160p`,
			ExcludeRegex:   `CAM|TS`,
		},
	})
	if err != nil {
		t.Fatalf("SaveTask error: %v", err)
	}

	res, err := eng.RunTask(context.Background(), taskID)
	if err != nil {
		t.Fatalf("RunTask error: %v", err)
	}
	// Items 104 (ExcludeRegex) and 105 (MaxPubAgeHours) are cheaply pre-filtered before GetDetail,
	// so only items 101, 102, 103 incur remote GetDetail calls.
	if res.Fetched != 5 || res.Enriched != 3 || res.FilteredOut != 4 || res.Added != 1 || res.Duplicates != 0 {
		t.Fatalf("unexpected RunResult: %+v", res)
	}
	if len(mt.detailCalls) != 3 {
		t.Errorf("expected 3 GetDetail calls (pre-filtering regex/age rejects), got %d (%v)", len(mt.detailCalls), mt.detailCalls)
	}

	// Verify DB record & task stats
	torrents, err := eng.ListTorrents(taskID)
	if err != nil || len(torrents) != 1 {
		t.Fatalf("expected 1 active brush torrent, got len=%d err=%v", len(torrents), err)
	}
	if torrents[0].MTeamID != "101" || torrents[0].FreeDeadline != "2026-05-12 12:00:00" || torrents[0].Hash != "hash_001" {
		t.Errorf("unexpected stored brush torrent: %+v", torrents[0])
	}
	task, err := eng.GetTask(taskID)
	if err != nil || task.DownloadCount != 1 {
		t.Fatalf("expected DownloadCount=1, got %+v err=%v", task, err)
	}

	// Running again deduplicates torrent 101 without calling GetDetail on it
	mt.detailCalls = nil
	res2, err := eng.RunTask(context.Background(), taskID)
	if err != nil {
		t.Fatalf("second RunTask error: %v", err)
	}
	if res2.Duplicates != 1 || res2.Added != 0 {
		t.Fatalf("expected Duplicates=1 Added=0 on second run, got %+v", res2)
	}
}

func TestRunTaskFractionDownloadSelectionAndRollback(t *testing.T) {
	cfgMgr, st := setupTestEnv(t)

	// 10 files of 10GB each = 100GB total
	tenGB := int64(10 * bytesPerGB)
	files := make([]model.QBTorrentFile, 10)
	for i := 0; i < 10; i++ {
		files[i] = model.QBTorrentFile{
			Index:    i,
			Name:     fmt.Sprintf("ep%02d.mkv", i+1),
			Size:     tenGB,
			Priority: 1,
		}
	}

	futureDeadline := time.Now().Add(48 * time.Hour).Format("2006-01-02 15:04:05")
	mt := &mockMTeam{
		largePacks: []model.MTeamTorrent{
			// 100GB >= MinTorrentGB(50) -> triggers fraction download!
			{
				ID:              "501",
				Title:           "Giant.Pack.100GB",
				Size:            100 * bytesPerGB,
				Discount:        "_2X_FREE",
				DiscountEndTime: futureDeadline,
				Free:            true,
				DoubleFree:      true,
				PageURL:         "https://kp.m-team.cc/detail/501",
			},
			// 20GB < MinTorrentGB(50) -> normal non-paused download
			{
				ID:              "502",
				Title:           "Medium.Pack.20GB",
				Size:            20 * bytesPerGB,
				Discount:        "FREE",
				DiscountEndTime: futureDeadline,
				Free:            true,
				PageURL:         "https://kp.m-team.cc/detail/502",
			},
		},
	}
	qb := newMockQB()
	qb.defaultFiles = files

	eng := NewEngine(cfgMgr, st, mt, qb).WithPollWait(0)
	taskID, err := eng.SaveTask(&model.BrushTask{
		Name:       "LargePack-Fraction",
		SourceType: "mteam_large_pack",
		Categories: []string{"movie"},
		State:      "Y",
		Rule: model.BrushRule{
			FreeOnly: true,
		},
		FractionRule: model.FractionRule{
			Enabled:      true,
			MinTorrentGB: 50,
			TargetRatio:  0.35, // 35GB -> 3 files (30GB) kept, 7 files skipped
			MaxSizeGB:    32,   // cap 32GB -> still 3 files (30GB)
		},
	})
	if err != nil {
		t.Fatalf("SaveTask: %v", err)
	}

	res, err := eng.RunTask(context.Background(), taskID)
	if err != nil {
		t.Fatalf("RunTask: %v", err)
	}
	if res.Added != 2 || res.Fractioned != 1 {
		t.Fatalf("expected Added=2 Fractioned=1, got %+v", res)
	}

	// Verify 1st torrent added paused, priority set to 0 for indices 3..9, then resumed
	if len(qb.addedFiles) != 2 {
		t.Fatalf("expected 2 added files, got %d", len(qb.addedFiles))
	}
	if !qb.addedFiles[0].paused {
		t.Errorf("expected large torrent to be added paused")
	}
	if qb.addedFiles[1].paused {
		t.Errorf("expected medium torrent (<MinTorrentGB) to be added unpaused")
	}

	if len(qb.priorityCalls) != 1 {
		t.Fatalf("expected 1 SetFilePriority call, got %d", len(qb.priorityCalls))
	}
	wantSkip := []int{3, 4, 5, 6, 7, 8, 9}
	if qb.priorityCalls[0].priority != 0 || !reflect.DeepEqual(qb.priorityCalls[0].fileIDs, wantSkip) {
		t.Errorf("SetFilePriority = %+v, want priority=0 fileIDs=%v", qb.priorityCalls[0], wantSkip)
	}
	if !reflect.DeepEqual(qb.resumedHashes, []string{"hash_001"}) {
		t.Errorf("expected hash_001 resumed after fraction, got %v", qb.resumedHashes)
	}

	// Recorded size in DB for fractioned torrent should be 30GB (SelectedBytes), not 100GB
	torrents, _ := eng.ListTorrents(taskID)
	var found501 *model.BrushTorrent
	for i := range torrents {
		if torrents[i].MTeamID == "501" {
			found501 = &torrents[i]
		}
	}
	if found501 == nil || found501.Size != 30*bytesPerGB {
		t.Fatalf("expected stored size=30GB for fractioned torrent 501, got %+v", found501)
	}

	// Test direct ApplyFractionDownload with tighter MaxSizeGB overriding TargetRatio
	qb.priorityCalls = nil
	fracRes, err := eng.ApplyFractionDownload(context.Background(), "hash_001", model.FractionRule{
		Enabled:     true,
		TargetRatio: 0.80, // 80GB
		MaxSizeGB:   20,   // capped at 20GB -> only files 0,1 kept; 2..9 skipped
	})
	if err != nil {
		t.Fatalf("ApplyFractionDownload error: %v", err)
	}
	if fracRes.SelectedFiles != 2 || fracRes.SkippedFiles != 8 || fracRes.SelectedBytes != 20*bytesPerGB {
		t.Errorf("unexpected FractionResult: %+v", fracRes)
	}
	wantSkip2 := []int{2, 3, 4, 5, 6, 7, 8, 9}
	if !reflect.DeepEqual(qb.priorityCalls[0].fileIDs, wantSkip2) {
		t.Errorf("expected skipIDs=%v, got %v", wantSkip2, qb.priorityCalls[0].fileIDs)
	}

	// Test rollback when no files fit inside fraction limit (single 100GB file vs 20GB cap)
	qb.defaultFiles = []model.QBTorrentFile{{Index: 0, Name: "huge.iso", Size: 100 * bytesPerGB}}
	mt.largePacks = []model.MTeamTorrent{
		{ID: "503", Title: "SingleFile.100GB", Size: 100 * bytesPerGB, Free: true, Discount: "FREE"},
	}
	resFail, err := eng.RunTask(context.Background(), taskID)
	if err != nil {
		t.Fatalf("RunTask rollback case error: %v", err)
	}
	if resFail.Added != 0 || len(resFail.Errors) == 0 {
		t.Fatalf("expected fraction failure without adding to DB, got %+v", resFail)
	}
	if len(qb.deleteCalls) != 1 || !qb.deleteCalls[0].deleteFiles {
		t.Fatalf("expected paused torrent to be rolled back & deleted, got deleteCalls=%+v", qb.deleteCalls)
	}
}

func TestRunTaskCapacityLimitsAndRunAllActive(t *testing.T) {
	cfgMgr, st := setupTestEnv(t)
	mt := &mockMTeam{
		searchItems: []model.MTeamTorrent{
			{ID: "601", Title: "T1", Size: 10 * bytesPerGB, Free: true, DoubleFree: true, Discount: "_2X_FREE"},
			{ID: "602", Title: "T2", Size: 10 * bytesPerGB, Free: true, DoubleFree: true, Discount: "_2X_FREE"},
			{ID: "603", Title: "T3", Size: 10 * bytesPerGB, Free: true, DoubleFree: true, Discount: "_2X_FREE"},
		},
	}
	qb := newMockQB()
	// Pre-populate 1 currently downloading torrent
	qb.torrents["existing_dl"] = model.QBTorrent{
		Hash:     "existing_dl",
		Progress: 0.5,
		State:    "downloading",
	}

	eng := NewEngine(cfgMgr, st, mt, qb).WithPollWait(0)
	// Task 1: active, MaxDownloading=2 -> only 1 new torrent can be added
	_, _ = eng.SaveTask(&model.BrushTask{
		Name:       "Search-Active",
		SourceType: "mteam_search",
		State:      "Y",
		Rule: model.BrushRule{
			DoubleFreeOnly: true,
			MaxDownloading: 2,
			MaxSeedSizeGB:  100,
		},
	})
	// Task 2: seed-only ("S") -> should not be executed by RunAllActive
	_, _ = eng.SaveTask(&model.BrushTask{
		Name:       "SeedOnly",
		SourceType: "mteam_search",
		State:      "S",
	})

	results, err := eng.RunAllActive(context.Background())
	if err != nil {
		t.Fatalf("RunAllActive error: %v", err)
	}
	if len(results) != 1 {
		t.Fatalf("expected 1 active task run, got %d", len(results))
	}
	if results[0].Added != 1 {
		t.Fatalf("expected MaxDownloading=2 (with 1 existing) to add 1 torrent, got %+v", results[0])
	}
}

func TestCheckAndCleanFreeDeadlineThrottlingAndDelete(t *testing.T) {
	cfgMgr, st := setupTestEnv(t)
	shanghai, _ := time.LoadLocation("Asia/Shanghai")
	now := time.Date(2026, 5, 10, 15, 0, 0, 0, shanghai)

	qb := newMockQB()
	eng := NewEngine(cfgMgr, st, &mockMTeam{}, qb).WithClock(func() time.Time { return now })

	// Task 1: LimitSpeedOnExp=true, DeleteOnFreeExp=false
	task1ID, _ := eng.SaveTask(&model.BrushTask{
		Name:  "ThrottleOnExp",
		State: "Y",
		RemoveRule: model.BrushRemoveRule{
			LimitSpeedOnExp: true,
			DeleteOnFreeExp: false,
		},
	})
	// Torrent A: expired (local Asia/Shanghai format), still downloading -> should throttle to 1 B/s
	_, _ = st.AddBrushTorrent(&model.BrushTorrent{
		TaskID:       task1ID,
		MTeamID:      "701",
		Title:        "Expired-Downloading",
		Hash:         "h_exp_dl",
		FreeDeadline: "2026-05-10 14:30:00",
	})
	// Torrent B: expired (RFC3339), already completed (progress=1.0) -> should NOT throttle
	_, _ = st.AddBrushTorrent(&model.BrushTorrent{
		TaskID:       task1ID,
		MTeamID:      "702",
		Title:        "Expired-Completed",
		Hash:         "h_exp_done",
		FreeDeadline: "2026-05-10T14:00:00+08:00",
	})
	// Torrent C: future deadline -> should NOT throttle
	_, _ = st.AddBrushTorrent(&model.BrushTorrent{
		TaskID:       task1ID,
		MTeamID:      "703",
		Title:        "Active-Free",
		Hash:         "h_future",
		FreeDeadline: "2026-05-10 18:00:00",
	})

	// Task 2: DeleteOnFreeExp=true (in state "S" seed-only, still cleaned!)
	task2ID, _ := eng.SaveTask(&model.BrushTask{
		Name:  "DeleteOnExp",
		State: "S",
		RemoveRule: model.BrushRemoveRule{
			DeleteOnFreeExp: true,
		},
	})
	_, _ = st.AddBrushTorrent(&model.BrushTorrent{
		TaskID:       task2ID,
		MTeamID:      "704",
		Title:        "Expired-DeleteMe",
		Hash:         "h_exp_del",
		FreeDeadline: "2026-05-10T06:00:00Z", // 14:00 +08:00 -> expired
	})

	qb.torrents["h_exp_dl"] = model.QBTorrent{Hash: "h_exp_dl", Progress: 0.45, Uploaded: 500, Downloaded: 1000}
	qb.torrents["h_exp_done"] = model.QBTorrent{Hash: "h_exp_done", Progress: 1.0, Uploaded: 2000, Downloaded: 2000}
	qb.torrents["h_future"] = model.QBTorrent{Hash: "h_future", Progress: 0.2, Uploaded: 100, Downloaded: 300}
	qb.torrents["h_exp_del"] = model.QBTorrent{Hash: "h_exp_del", Progress: 0.3, Uploaded: 100, Downloaded: 400}

	res, err := eng.CheckAndCleanTorrents(context.Background())
	if err != nil {
		t.Fatalf("CheckAndCleanTorrents error: %v", err)
	}
	if res.TasksChecked != 2 || res.TorrentsChecked != 4 || res.SpeedLimited != 1 || res.Deleted != 1 {
		t.Fatalf("unexpected CleanResult: %+v", res)
	}
	if len(qb.limitCalls) != 1 || qb.limitCalls[0].limit != 1 || !reflect.DeepEqual(qb.limitCalls[0].hashes, []string{"h_exp_dl"}) {
		t.Fatalf("expected 1 SetDownloadLimit(1 B/s) for h_exp_dl, got %+v", qb.limitCalls)
	}
	if len(qb.deleteCalls) != 1 || !reflect.DeepEqual(qb.deleteCalls[0].hashes, []string{"h_exp_del"}) {
		t.Fatalf("expected 1 DeleteTorrents for h_exp_del, got %+v", qb.deleteCalls)
	}

	// Verify DB SpeedLimited=true persisted
	active1, _ := st.ListActiveBrushTorrents(task1ID)
	for _, bt := range active1 {
		if bt.Hash == "h_exp_dl" && !bt.SpeedLimited {
			t.Errorf("expected h_exp_dl SpeedLimited=true in DB")
		}
	}

	// Second clean run must NOT call SetDownloadLimit again for already-limited torrent
	qb.limitCalls = nil
	res2, err := eng.CheckAndCleanTorrents(context.Background())
	if err != nil {
		t.Fatalf("second CheckAndCleanTorrents error: %v", err)
	}
	if res2.SpeedLimited != 0 || len(qb.limitCalls) != 0 {
		t.Fatalf("expected 0 duplicate limit calls, got res2=%+v calls=%+v", res2, qb.limitCalls)
	}
}

func TestCheckAndCleanRemoveRulesAndStats(t *testing.T) {
	now := time.Date(2026, 5, 10, 12, 0, 0, 0, time.UTC)

	cases := []struct {
		name       string
		rule       model.BrushRemoveRule
		qt         model.QBTorrent
		wantDelete bool
	}{
		{
			name: "MaxSeedingHours exceeded",
			rule: model.BrushRemoveRule{MaxSeedingHours: 24},
			qt: model.QBTorrent{
				Hash:        "h1",
				Progress:    1.0,
				SeedingTime: 25 * 3600,
			},
			wantDelete: true,
		},
		{
			name: "MinRatio reached",
			rule: model.BrushRemoveRule{MinRatio: 2.0},
			qt: model.QBTorrent{
				Hash:     "h2",
				Progress: 1.0,
				Ratio:    2.5,
			},
			wantDelete: true,
		},
		{
			name: "MaxDownloadHours exceeded while downloading",
			rule: model.BrushRemoveRule{MaxDownloadHours: 6},
			qt: model.QBTorrent{
				Hash:     "h3",
				Progress: 0.4,
				AddedOn:  now.Add(-7 * time.Hour).Unix(),
			},
			wantDelete: true,
		},
		{
			name: "MinAvgUpSpeedKB below threshold",
			rule: model.BrushRemoveRule{MinAvgUpSpeedKB: 100},
			qt: model.QBTorrent{
				Hash:     "h4",
				Progress: 1.0,
				AddedOn:  now.Add(-2 * time.Hour).Unix(),
				Uploaded: 10 * 1024 * 1024, // ~1.4 KB/s < 100 KB/s
			},
			wantDelete: true,
		},
		{
			name: "MaxInactiveHours exceeded",
			rule: model.BrushRemoveRule{MaxInactiveHours: 12},
			qt: model.QBTorrent{
				Hash:         "h5",
				Progress:     1.0,
				LastActivity: now.Add(-15 * time.Hour).Unix(),
			},
			wantDelete: true,
		},
		{
			name: "MaxUploadedGB reached",
			rule: model.BrushRemoveRule{MaxUploadedGB: 50},
			qt: model.QBTorrent{
				Hash:     "h6",
				Progress: 1.0,
				Uploaded: 60 * bytesPerGB,
			},
			wantDelete: true,
		},
		{
			name: "Healthy seeding torrent kept",
			rule: model.BrushRemoveRule{
				MaxSeedingHours:  48,
				MinRatio:         3.0,
				MaxDownloadHours: 12,
				MinAvgUpSpeedKB:  50,
				MaxInactiveHours: 24,
				MaxUploadedGB:    100,
			},
			qt: model.QBTorrent{
				Hash:         "h7",
				Progress:     1.0,
				SeedingTime:  2 * 3600,
				Ratio:        1.2,
				AddedOn:      now.Add(-2 * time.Hour).Unix(),
				LastActivity: now.Add(-10 * time.Minute).Unix(),
				Uploaded:     10 * bytesPerGB, // ~1.4 MB/s > 50 KB/s
			},
			wantDelete: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, reason := CheckRemoveRule(tc.rule, tc.qt, now)
			if got != tc.wantDelete {
				t.Errorf("CheckRemoveRule() = (%v, %q), want %v", got, reason, tc.wantDelete)
			}
		})
	}

	// Verify task stats accumulation without double-counting, missing torrent cleanup, and stopped task skipping
	cfgMgr, st := setupTestEnv(t)
	qb := newMockQB()
	eng := NewEngine(cfgMgr, st, &mockMTeam{}, qb).WithClock(func() time.Time { return now })

	activeID, _ := eng.SaveTask(&model.BrushTask{
		Name:       "ActiveStats",
		State:      "Y",
		RemoveRule: model.BrushRemoveRule{MinRatio: 5.0},
	})
	stoppedID, _ := eng.SaveTask(&model.BrushTask{
		Name:       "StoppedTask",
		State:      "N",
		RemoveRule: model.BrushRemoveRule{MinRatio: 0.1},
	})
	_, _ = st.AddBrushTorrent(&model.BrushTorrent{TaskID: activeID, Hash: "alive_h", Title: "Alive"})
	_, _ = st.AddBrushTorrent(&model.BrushTorrent{TaskID: activeID, Hash: "missing_h", Title: "Missing"})
	_, _ = st.AddBrushTorrent(&model.BrushTorrent{TaskID: stoppedID, Hash: "stopped_h", Title: "Stopped"})

	qb.torrents["alive_h"] = model.QBTorrent{Hash: "alive_h", Progress: 1.0, Ratio: 1.0, Uploaded: 1000, Downloaded: 500}
	qb.torrents["stopped_h"] = model.QBTorrent{Hash: "stopped_h", Progress: 1.0, Ratio: 10.0}

	res1, err := eng.CheckAndCleanTorrents(context.Background())
	if err != nil {
		t.Fatalf("clean 1 error: %v", err)
	}
	if res1.TasksChecked != 1 || res1.MissingRemoved != 1 || res1.Deleted != 0 {
		t.Fatalf("unexpected clean 1 result: %+v", res1)
	}
	task, _ := eng.GetTask(activeID)
	if task.UploadBytes != 1000 || task.DownloadBytes != 500 || task.RemoveCount != 1 {
		t.Fatalf("unexpected stats after run 1: up=%d dl=%d rm=%d", task.UploadBytes, task.DownloadBytes, task.RemoveCount)
	}

	// Increase upload by +300 -> task UploadBytes should become 1300 (not 2300!)
	qb.torrents["alive_h"] = model.QBTorrent{Hash: "alive_h", Progress: 1.0, Ratio: 1.3, Uploaded: 1300, Downloaded: 500}
	_, err = eng.CheckAndCleanTorrents(context.Background())
	if err != nil {
		t.Fatalf("clean 2 error: %v", err)
	}
	task, _ = eng.GetTask(activeID)
	if task.UploadBytes != 1300 || task.DownloadBytes != 500 {
		t.Fatalf("expected delta stats up=1300 dl=500, got up=%d dl=%d", task.UploadBytes, task.DownloadBytes)
	}
}

func TestCheckAndCleanProtectionGuard(t *testing.T) {
	cfgMgr, st := setupTestEnv(t)
	now := time.Date(2026, 5, 10, 12, 0, 0, 0, time.UTC)

	qb := newMockQB()
	eng := NewEngine(cfgMgr, st, &mockMTeam{}, qb).WithClock(func() time.Time { return now })

	taskID, _ := eng.SaveTask(&model.BrushTask{
		Name:  "ProtectedGuardTask",
		State: "Y",
		RemoveRule: model.BrushRemoveRule{
			MinRatio:        1.0,
			DeleteOnFreeExp: true,
			LimitSpeedOnExp: true,
		},
	})

	// Torrent 1: Protected subscribed torrent that hits MinRatio & expired free deadline
	_, _ = st.AddBrushTorrent(&model.BrushTorrent{
		TaskID:       taskID,
		MTeamID:      "901",
		Title:        "Subscribed.Movie.2026",
		Hash:         "h_protected",
		FreeDeadline: "2026-05-10T10:00:00Z",
	})
	if err := st.UpsertDownloadTask(&model.DownloadTask{
		Hash:      "h_protected",
		Name:      "Subscribed.Movie.2026",
		Source:    "subscribe",
		Protected: true,
	}); err != nil {
		t.Fatalf("upsert protected download task: %v", err)
	}

	// Torrent 2: Unprotected brush torrent meeting remove rule
	_, _ = st.AddBrushTorrent(&model.BrushTorrent{
		TaskID:  taskID,
		MTeamID: "902",
		Title:   "Normal.Brush.2026",
		Hash:    "h_unprotected",
	})

	qb.torrents["h_protected"] = model.QBTorrent{Hash: "h_protected", Progress: 0.5, Ratio: 2.0}
	qb.torrents["h_unprotected"] = model.QBTorrent{Hash: "h_unprotected", Progress: 1.0, Ratio: 2.0}

	// Default config has ProtectSubscribed = true
	res, err := eng.CheckAndCleanTorrents(context.Background())
	if err != nil {
		t.Fatalf("CheckAndCleanTorrents error: %v", err)
	}
	if res.ProtectedSkipped != 1 || res.Deleted != 1 || res.SpeedLimited != 1 {
		t.Fatalf("expected ProtectedSkipped=1 Deleted=1 SpeedLimited=1, got %+v", res)
	}
	if _, exists := qb.torrents["h_protected"]; !exists {
		t.Fatalf("protected torrent MUST NOT be deleted from qB")
	}
	if _, exists := qb.torrents["h_unprotected"]; exists {
		t.Fatalf("unprotected torrent should have been deleted from qB")
	}
	// Protected torrent with expired free + LimitSpeedOnExp should still be throttled to 1 B/s
	if len(qb.limitCalls) != 1 || qb.limitCalls[0].limit != 1 || !reflect.DeepEqual(qb.limitCalls[0].hashes, []string{"h_protected"}) {
		t.Fatalf("expected protected expired torrent to be throttled to 1 B/s, got %+v", qb.limitCalls)
	}

	// Disable ProtectSubscribed -> now h_protected CAN be deleted
	cfg := cfgMgr.Get()
	cfg.Brush.ProtectSubscribed = false
	if err := cfgMgr.Update(cfg); err != nil {
		t.Fatalf("update config: %v", err)
	}
	res2, err := eng.CheckAndCleanTorrents(context.Background())
	if err != nil {
		t.Fatalf("second CheckAndCleanTorrents error: %v", err)
	}
	if res2.ProtectedSkipped != 0 || res2.Deleted != 1 {
		t.Fatalf("expected ProtectedSkipped=0 Deleted=1 when ProtectSubscribed=false, got %+v", res2)
	}
}

func TestEngineCRUDMethods(t *testing.T) {
	cfgMgr, st := setupTestEnv(t)
	eng := NewEngine(cfgMgr, st, &mockMTeam{}, newMockQB())

	id, err := eng.SaveTask(&model.BrushTask{Name: "CRUD-Task", SourceType: "rss", State: "Y"})
	if err != nil || id <= 0 {
		t.Fatalf("SaveTask failed: id=%d err=%v", id, err)
	}
	tasks, err := eng.ListTasks()
	if err != nil || len(tasks) != 1 {
		t.Fatalf("ListTasks failed: len=%d err=%v", len(tasks), err)
	}
	if err := eng.DeleteTask(id); err != nil {
		t.Fatalf("DeleteTask failed: %v", err)
	}
	tasks, err = eng.ListTasks()
	if err != nil || len(tasks) != 0 {
		t.Fatalf("expected 0 tasks after delete, got len=%d err=%v", len(tasks), err)
	}
}

func TestEndToEndBrushWithRealMTeamClientAndMaxSeedSize(t *testing.T) {
	futureDeadline := time.Now().Add(48 * time.Hour).Format("2006-01-02 15:04:05")
	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/rss.xml":
			w.Header().Set("Content-Type", "application/xml")
			_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0"><channel><title>M-Team</title>
  <item>
    <title>FitTorrent.20GB</title>
    <link>https://kp.m-team.cc/detail/801</link>
  </item>
  <item>
    <title>OversizeTorrent.15GB</title>
    <link>https://kp.m-team.cc/detail/802</link>
  </item>
  <item>
    <title>SmallFitTorrent.4GB</title>
    <link>https://kp.m-team.cc/detail/803</link>
  </item>
</channel></rss>`))
		case "/api/torrent/detail":
			w.Header().Set("Content-Type", "application/json")
			id := r.URL.Query().Get("id")
			sizes := map[string]int64{
				"801": 20 * bytesPerGB,
				"802": 15 * bytesPerGB,
				"803": 4 * bytesPerGB,
			}
			_, _ = fmt.Fprintf(w, `{"code":"0","data":{"id":"%s","name":"T-%s","size":"%d","status":{"seeders":"12","discount":"FREE","discountEndTime":"%s"}}}`, id, id, sizes[id], futureDeadline)
		case "/api/torrent/genDlToken":
			w.Header().Set("Content-Type", "application/json")
			id := r.URL.Query().Get("id")
			_, _ = fmt.Fprintf(w, `{"code":"0","data":"%s/dl/%s.torrent"}`, srv.URL, id)
		default:
			if strings.HasPrefix(r.URL.Path, "/dl/") {
				_, _ = w.Write([]byte("d8:announce10:http://pt/e"))
				return
			}
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	cfgMgr, st := setupTestEnv(t)
	cfg := cfgMgr.Get()
	cfg.MTeam.Domain = srv.URL
	cfg.MTeam.APIKey = "e2e-key"
	if err := cfgMgr.Update(cfg); err != nil {
		t.Fatalf("update cfg: %v", err)
	}

	realMT := mteam.NewClient(cfgMgr, mteam.WithHTTPClient(srv.Client()), mteam.WithRetryBaseDelay(time.Millisecond))
	qb := newMockQB()
	eng := NewEngine(cfgMgr, st, realMT, qb).WithPollWait(0)

	taskID, err := eng.SaveTask(&model.BrushTask{
		Name:       "E2E-RSS-SeedCap",
		SourceType: "rss",
		RSSURL:     srv.URL + "/rss.xml",
		State:      "Y",
		Rule: model.BrushRule{
			FreeOnly:      true,
			MaxSeedSizeGB: 25, // 20GB fits, 15GB skipped (35>25), 4GB fits (24<=25)
		},
	})
	if err != nil {
		t.Fatalf("SaveTask: %v", err)
	}

	res, err := eng.RunTask(context.Background(), taskID)
	if err != nil {
		t.Fatalf("RunTask: %v", err)
	}
	if res.Fetched != 3 || res.Enriched != 3 || res.Added != 2 || res.FilteredOut != 1 {
		t.Fatalf("expected Fetched=3 Enriched=3 Added=2 FilteredOut=1, got %+v", res)
	}
	torrents, _ := eng.ListTorrents(taskID)
	if len(torrents) != 2 {
		t.Fatalf("expected 2 stored brush torrents, got %d", len(torrents))
	}
}

func TestBrushTaskEditPreservesStatsAndIsolatesSubscribedMedia(t *testing.T) {
	cfgMgr, st := setupTestEnv(t)
	mt := &mockMTeam{
		searchItems: []model.MTeamTorrent{
			{ID: "801", Title: "TooBig.Pack.60G", Size: 60 * bytesPerGB, Free: true, Discount: "FREE"},
			{ID: "802", Title: "JustRight.20G", Size: 20 * bytesPerGB, Free: true, Discount: "FREE"},
			{ID: "803", Title: "SecondRight.15G", Size: 15 * bytesPerGB, Free: true, Discount: "FREE"},
		},
	}
	qb := newMockQB()

	// Pre-populate 3 subscribed movie downloads in qB (150GB total, actively downloading).
	// Brush size cap (30GB) and concurrency limit (MaxDownloading=2) MUST NOT count or throttle them.
	for i := 1; i <= 3; i++ {
		h := fmt.Sprintf("sub_movie_%d", i)
		qb.torrents[h] = model.QBTorrent{
			Hash:     h,
			Name:     fmt.Sprintf("Subscribed.Movie.%d.2025", i),
			Size:     50 * bytesPerGB,
			Progress: 0.4,
			State:    "downloading",
			Category: "movies",
			SavePath: "/downloads/movies",
			DlSpeed:  20 * 1024 * 1024,
			UpSpeed:  5 * 1024 * 1024,
		}
		_ = st.UpsertDownloadTask(&model.DownloadTask{
			Hash:      h,
			Name:      fmt.Sprintf("Subscribed.Movie.%d.2025", i),
			Source:    "subscribe",
			MediaType: model.MediaTypeMovie,
			Protected: true,
			Size:      50 * bytesPerGB,
			Progress:  0.4,
			State:     "downloading",
		})
	}

	eng := NewEngine(cfgMgr, st, mt, qb).WithPollWait(0)
	task := &model.BrushTask{
		Name:       "Brush-Isolated",
		SourceType: "mteam_search",
		State:      "Y",
		SavePath:   "/downloads/brush",
		Category:   "brush",
		Tags:       "BRUSH",
		Rule: model.BrushRule{
			FreeOnly:        true,
			MaxSizeGB:       25, // skips 60G
			MaxSeedSizeGB:   30, // allows 20G, skips 15G (20+15=35>30)
			MaxDownloading:  2,  // must ignore the 3 subscribed movies!
			DownloadLimitKB: 4096,
			UploadLimitKB:   2048,
		},
	}
	taskID, err := eng.SaveTask(task)
	if err != nil {
		t.Fatalf("SaveTask: %v", err)
	}
	// Seed prior stats to verify editing preserves them.
	if err := st.IncrementBrushTaskStats(taskID, 100, 95, 500*bytesPerGB, 800*bytesPerGB); err != nil {
		t.Fatalf("IncrementBrushTaskStats: %v", err)
	}

	res, err := eng.RunTask(context.Background(), taskID)
	if err != nil {
		t.Fatalf("RunTask: %v", err)
	}
	if res.Added != 1 || res.FilteredOut != 2 {
		t.Fatalf("expected Added=1 (20G) FilteredOut=2 (60G + 15G cap), got %+v", res)
	}

	// Verify editing the task preserves DownloadCount / UploadBytes / DownloadBytes AND syncs download limit ONLY to brush torrents.
	qb.limitCalls = nil
	edited := &model.BrushTask{
		ID:         taskID,
		Name:       "Brush-Isolated-Edited",
		SourceType: "mteam_search",
		State:      "Y",
		SavePath:   "/downloads/brush",
		Category:   "brush",
		Tags:       "BRUSH",
		Rule: model.BrushRule{
			FreeOnly:        true,
			MaxSizeGB:       30,
			MaxSeedSizeGB:   100,
			MaxDownloading:  3,
			DownloadLimitKB: 8192,
		},
	}
	if _, err := eng.SaveTask(edited); err != nil {
		t.Fatalf("SaveTask edit: %v", err)
	}
	if edited.Name != "Brush-Isolated-Edited" || edited.DownloadCount != 101 || edited.RemoveCount != 95 || edited.UploadBytes != 800*bytesPerGB {
		t.Fatalf("editing brush task must preserve cumulative stats, got %+v", edited)
	}
	if len(qb.limitCalls) != 1 || qb.limitCalls[0].limit != 8192*1024 {
		t.Fatalf("expected updated download limit synced to brush torrent only, got %+v", qb.limitCalls)
	}
	for _, h := range qb.limitCalls[0].hashes {
		if strings.HasPrefix(h, "sub_movie_") {
			t.Fatalf("subscribed movie %s must NEVER be speed-limited by brush task", h)
		}
	}

	// Verify GetStats strictly counts brush torrents (excluding the 3 subscribed movies).
	stats, err := eng.GetStats(context.Background())
	if err != nil {
		t.Fatalf("GetStats: %v", err)
	}
	if !stats.QBConnected || stats.ActiveTorrents != 1 || stats.TotalTasks != 1 || stats.ActiveTasks != 1 {
		t.Fatalf("unexpected global brush stats: %+v", stats)
	}
	if stats.LiveDownloadSpeed >= 20*1024*1024 {
		t.Fatalf("brush stats must NOT include subscribed movies speed: %+v", stats)
	}
	if len(stats.Tasks) != 1 || stats.Tasks[0].MaxSeedSizeBytes != 100*bytesPerGB {
		t.Fatalf("unexpected per-task brush stats: %+v", stats.Tasks)
	}
}

func TestConcurrentRunTaskAndCheckAndCleanNoDuplicateOrDoubleCount(t *testing.T) {
	cfgMgr, st := setupTestEnv(t)
	mt := &mockMTeam{
		searchItems: []model.MTeamTorrent{
			{ID: "901", Title: "Concurrent.Pack.10G", Size: 10 * bytesPerGB, Free: true, Discount: "FREE"},
		},
	}
	qb := newMockQB()
	eng := NewEngine(cfgMgr, st, mt, qb).WithPollWait(0)

	taskID, err := eng.SaveTask(&model.BrushTask{
		Name:       "Concurrent-Task",
		SourceType: "mteam_search",
		State:      "Y",
		Rule: model.BrushRule{
			FreeOnly:       true,
			MaxDownloading: 1,
		},
		RemoveRule: model.BrushRemoveRule{
			MinRatio: 5.0,
		},
	})
	if err != nil {
		t.Fatalf("SaveTask: %v", err)
	}

	// Run 5 concurrent RunTask calls -> must add the torrent exactly ONCE.
	const workers = 5
	var wg sync.WaitGroup
	var totalAdded int
	var mu sync.Mutex
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			res, runErr := eng.RunTask(context.Background(), taskID)
			if runErr != nil {
				t.Errorf("concurrent RunTask error: %v", runErr)
				return
			}
			mu.Lock()
			totalAdded += res.Added
			mu.Unlock()
		}()
	}
	wg.Wait()

	if totalAdded != 1 {
		t.Fatalf("expected totalAdded=1 across %d concurrent RunTask calls, got %d", workers, totalAdded)
	}
	task, _ := eng.GetTask(taskID)
	if task.DownloadCount != 1 {
		t.Fatalf("expected DownloadCount=1, got %d", task.DownloadCount)
	}

	// Run 5 concurrent CheckAndCleanTorrents calls -> upload/download deltas must not be double-counted.
	qb.mu.Lock()
	for h, qt := range qb.torrents {
		qt.Uploaded = 2500
		qt.Downloaded = 1500
		qt.Progress = 1.0
		qt.Ratio = 1.5
		qb.torrents[h] = qt
	}
	qb.mu.Unlock()

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, cleanErr := eng.CheckAndCleanTorrents(context.Background()); cleanErr != nil {
				t.Errorf("concurrent CheckAndCleanTorrents error: %v", cleanErr)
			}
		}()
	}
	wg.Wait()

	task, _ = eng.GetTask(taskID)
	if task.UploadBytes != 2500 || task.DownloadBytes != 1500 {
		t.Fatalf("expected exact stats up=2500 dl=1500 without double-counting, got up=%d dl=%d", task.UploadBytes, task.DownloadBytes)
	}
}

type slowIndexingMockQB struct {
	*mockQB
	hideOnList bool
}

func (s *slowIndexingMockQB) ListTorrents(ctx context.Context, hashes []string, category string, tag string) ([]model.QBTorrent, error) {
	if s.hideOnList {
		return []model.QBTorrent{}, nil
	}
	return s.mockQB.ListTorrents(ctx, hashes, category, tag)
}

func TestSubmitTorrentDeterministicHashUniqueTagAndCaseInsensitiveClean(t *testing.T) {
	cfgMgr, st := setupTestEnv(t)

	infoDict := "d6:lengthi4096e4:name12:BrushTest.mk6:pieces20:01234567890123456789e"
	validTorrent := []byte("d8:announce15:http://pt.local4:info" + infoDict + "e")
	wantSum := sha1.Sum([]byte(infoDict))
	wantHash := hex.EncodeToString(wantSum[:])

	mt := &mockMTeam{
		searchItems: []model.MTeamTorrent{
			{ID: "1201", Title: "BrushTest", Size: 5 * bytesPerGB, Free: true, Discount: "FREE"},
		},
		torrentBytes: map[string][]byte{
			"https://api.m-team.cc/dl/1201.torrent": validTorrent,
		},
	}

	// Simulate slow qB that does not list newly added torrent immediately.
	baseQB := newMockQB()
	slowQB := &slowIndexingMockQB{mockQB: baseQB, hideOnList: true}
	eng := NewEngine(cfgMgr, st, mt, slowQB).WithPollWait(0)

	taskID, err := eng.SaveTask(&model.BrushTask{
		Name:       "Deterministic-Hash",
		SourceType: "mteam_search",
		State:      "Y",
		Rule:       model.BrushRule{FreeOnly: true},
		RemoveRule: model.BrushRemoveRule{MinRatio: 1.5},
	})
	if err != nil {
		t.Fatalf("SaveTask: %v", err)
	}

	res, err := eng.RunTask(context.Background(), taskID)
	if err != nil || res.Added != 1 {
		t.Fatalf("RunTask: res=%+v err=%v", res, err)
	}

	// Verify restart-safe uniqueTag format: nt_brush_<taskID>_<bootNonce>_<seq>
	if len(baseQB.addedFiles) != 1 {
		t.Fatalf("expected 1 added file, got %d", len(baseQB.addedFiles))
	}
	wantTagPrefix := fmt.Sprintf("nt_brush_%d_%d_", taskID, bootNonce)
	if !strings.Contains(baseQB.addedFiles[0].tags, wantTagPrefix) {
		t.Fatalf("expected restart-safe uniqueTag containing %q, got tags=%q", wantTagPrefix, baseQB.addedFiles[0].tags)
	}

	// Verify deterministic SHA-1 infohash persisted even though qB returned empty list.
	stored, err := eng.ListTorrents(taskID)
	if err != nil || len(stored) != 1 || stored[0].Hash != wantHash {
		t.Fatalf("expected deterministic hash %q, got %+v err=%v", wantHash, stored, err)
	}

	// H-9: Verify case-insensitive hash matching in CheckAndCleanTorrents when qB returns UPPERCASE hash.
	slowQB.hideOnList = false
	baseQB.mu.Lock()
	upperHash := strings.ToUpper(wantHash)
	baseQB.torrents = map[string]model.QBTorrent{
		upperHash: {Hash: upperHash, Progress: 1.0, Ratio: 2.0, Uploaded: 5000, Downloaded: 2500},
	}
	baseQB.mu.Unlock()
	// Make mockQB.ListTorrents case-insensitive by querying all or matching uppercase via custom wrapper.
	cleanQB := &caseInsensitiveMockQB{mockQB: baseQB}
	engClean := NewEngine(cfgMgr, st, mt, cleanQB).WithPollWait(0)
	cleanRes, err := engClean.CheckAndCleanTorrents(context.Background())
	if err != nil {
		t.Fatalf("CheckAndCleanTorrents: %v", err)
	}
	if cleanRes.TorrentsChecked != 1 || cleanRes.Deleted != 1 || cleanRes.MissingRemoved != 0 {
		t.Fatalf("expected uppercase qB hash matched and deleted, got %+v", cleanRes)
	}
}

type caseInsensitiveMockQB struct {
	*mockQB
}

func (c *caseInsensitiveMockQB) ListTorrents(ctx context.Context, hashes []string, category string, tag string) ([]model.QBTorrent, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	hashSet := make(map[string]struct{}, len(hashes))
	for _, h := range hashes {
		hashSet[strings.ToLower(strings.TrimSpace(h))] = struct{}{}
	}
	var out []model.QBTorrent
	for _, t := range c.torrents {
		if len(hashSet) > 0 {
			if _, ok := hashSet[strings.ToLower(strings.TrimSpace(t.Hash))]; !ok {
				continue
			}
		}
		out = append(out, t)
	}
	return out, nil
}

func TestIsSubscribedOrMediaTorrentSharedTagPrefix(t *testing.T) {
	cfg := *config.Default()
	// Default config has TagPrefix="VELABOX", Movie.Tags="VELABOX,MOVIE", Brush.Tags="VELABOX,BRUSH".
	nonBrush := map[string]struct{}{}

	movieSharedPrefix := model.QBTorrent{
		Hash:     "m1",
		Category: "movies",
		Tags:     "VELABOX,MOVIE",
		SavePath: "/downloads/movies",
	}
	if !isSubscribedOrMediaTorrent(movieSharedPrefix, nonBrush, cfg, "/downloads/brush", "brush", "VELABOX,BRUSH") {
		t.Fatal("movie torrent sharing VELABOX tag prefix MUST be recognized as media (exempt from brush)")
	}

	animeByTagOnly := model.QBTorrent{
		Hash:     "a1",
		Category: "",
		Tags:     "VELABOX,ANIME",
		SavePath: "/custom/path",
	}
	if !isSubscribedOrMediaTorrent(animeByTagOnly, nonBrush, cfg, "/downloads/brush", "brush", "VELABOX,BRUSH") {
		t.Fatal("anime torrent with VELABOX,ANIME tag MUST be recognized as media (exempt from brush)")
	}

	brushTorrent := model.QBTorrent{
		Hash:     "b1",
		Category: "brush",
		Tags:     "VELABOX,BRUSH,nt_brush_1_12345_1",
		SavePath: "/downloads/brush",
	}
	if isSubscribedOrMediaTorrent(brushTorrent, nonBrush, cfg, "/downloads/brush", "brush", "VELABOX,BRUSH") {
		t.Fatal("brush torrent MUST NOT be treated as subscribed media")
	}
}

func TestCheckRemoveRuleGracePeriodAndParseFreeDeadlineUnix(t *testing.T) {
	now := time.Date(2026, 5, 10, 12, 0, 0, 0, time.UTC)
	rule := model.BrushRemoveRule{MinAvgUpSpeedKB: 100}

	// H-5: Brand-new torrent (3 minutes old, 0 upload) must NOT be deleted during 10-minute grace period.
	brandNew := model.QBTorrent{
		Hash:     "new1",
		Progress: 0.05,
		AddedOn:  now.Add(-3 * time.Minute).Unix(),
		Uploaded: 0,
	}
	if del, reason := CheckRemoveRule(rule, brandNew, now); del {
		t.Fatalf("brand-new torrent should be protected by grace period, got delete=true reason=%q", reason)
	}

	// Torrent older than 10 minutes with low average upload speed IS deleted.
	pastGrace := model.QBTorrent{
		Hash:     "old1",
		Progress: 0.2,
		AddedOn:  now.Add(-15 * time.Minute).Unix(),
		Uploaded: 1024, // ~1 B/s < 100 KB/s
	}
	if del, reason := CheckRemoveRule(rule, pastGrace, now); !del || reason != "min_avg_up_speed" {
		t.Fatalf("expected delete after grace period, got del=%v reason=%q", del, reason)
	}

	// H-12: ParseFreeDeadline supports Unix seconds and milliseconds.
	target := time.Date(2026, 5, 10, 18, 0, 0, 0, time.UTC)
	secParsed, err := ParseFreeDeadline(fmt.Sprintf("%d", target.Unix()), time.UTC)
	if err != nil || !secParsed.Equal(target) {
		t.Fatalf("ParseFreeDeadline unix seconds: got=%v err=%v want=%v", secParsed, err, target)
	}
	msParsed, err := ParseFreeDeadline(fmt.Sprintf("%d", target.UnixMilli()), time.UTC)
	if err != nil || !msParsed.Equal(target) {
		t.Fatalf("ParseFreeDeadline unix millis: got=%v err=%v want=%v", msParsed, err, target)
	}
}

func TestRunAllActiveRespectsIntervalAndManualRunTaskBypasses(t *testing.T) {
	cfgMgr, st := setupTestEnv(t)
	curTime := time.Date(2026, 5, 10, 12, 0, 0, 0, time.UTC)
	mt := &mockMTeam{searchItems: []model.MTeamTorrent{}}
	qb := newMockQB()
	eng := NewEngine(cfgMgr, st, mt, qb).WithClock(func() time.Time { return curTime }).WithPollWait(0)

	taskID, err := eng.SaveTask(&model.BrushTask{
		Name:        "Interval-15m",
		SourceType:  "mteam_search",
		IntervalMin: 15,
		State:       "Y",
	})
	if err != nil {
		t.Fatalf("SaveTask: %v", err)
	}

	// 1st RunAllActive executes immediately.
	res1, err := eng.RunAllActive(context.Background())
	if err != nil || len(res1) != 1 {
		t.Fatalf("1st RunAllActive: len=%d err=%v", len(res1), err)
	}

	// 2nd RunAllActive 5 minutes later (< 15m) skips the task.
	curTime = curTime.Add(5 * time.Minute)
	res2, err := eng.RunAllActive(context.Background())
	if err != nil || len(res2) != 0 {
		t.Fatalf("2nd RunAllActive within interval should skip, got len=%d err=%v", len(res2), err)
	}

	// Manual RunTask bypasses interval and runs immediately (updating lastRunAt).
	if _, err := eng.RunTask(context.Background(), taskID); err != nil {
		t.Fatalf("manual RunTask: %v", err)
	}

	// 10 minutes after manual run (< 15m) -> RunAllActive skips.
	curTime = curTime.Add(10 * time.Minute)
	res3, err := eng.RunAllActive(context.Background())
	if err != nil || len(res3) != 0 {
		t.Fatalf("3rd RunAllActive within 15m of manual run should skip, got len=%d err=%v", len(res3), err)
	}

	// 16 minutes after manual run (>= 15m) -> RunAllActive executes again.
	curTime = curTime.Add(6 * time.Minute)
	res4, err := eng.RunAllActive(context.Background())
	if err != nil || len(res4) != 1 {
		t.Fatalf("4th RunAllActive past interval should execute, got len=%d err=%v", len(res4), err)
	}
}

func TestRSSDetailFailureSkipsEnrichmentRulesAndExpiredFreeRejected(t *testing.T) {
	cfgMgr, st := setupTestEnv(t)
	now := time.Date(2026, 5, 10, 12, 0, 0, 0, time.FixedZone("CST", 8*3600))

	mt := &mockMTeam{
		rssItems: []model.MTeamTorrent{
			// Detail call will fail (not in mt.details) -> must NOT bypass ExcludeHR!
			{ID: "999", Title: "MissingDetail.HR.Candidate", Size: 20 * bytesPerGB, PageURL: "https://kp.m-team.cc/detail/999"},
			// Detail succeeds with expired free deadline -> must be rejected by MatchBrushRule (M-9)!
			{ID: "998", Title: "ExpiredFree.Candidate", Size: 20 * bytesPerGB, PageURL: "https://kp.m-team.cc/detail/998"},
		},
		details: map[string]*model.MTeamTorrent{
			"998": {
				ID:              "998",
				Size:            20 * bytesPerGB,
				Seeders:         10,
				Discount:        "FREE",
				Free:            true,
				DiscountEndTime: "2026-05-10 11:00:00", // 1 hour in the past
			},
		},
	}
	qb := newMockQB()
	eng := NewEngine(cfgMgr, st, mt, qb).WithClock(func() time.Time { return now }).WithPollWait(0)

	// Task 1: ExcludeHR=true (without FreeOnly) -> missing detail MUST skip rather than bypass ExcludeHR!
	task1ID, _ := eng.SaveTask(&model.BrushTask{
		Name:       "ExcludeHR-Only",
		SourceType: "rss",
		RSSURL:     "https://rss.m-team.cc/feed",
		State:      "Y",
		Rule:       model.BrushRule{ExcludeHR: true, FreeOnly: true},
	})
	res, err := eng.RunTask(context.Background(), task1ID)
	if err != nil {
		t.Fatalf("RunTask: %v", err)
	}
	if res.Added != 0 || len(res.Errors) == 0 || res.FilteredOut != 1 {
		t.Fatalf("expected 0 added, 1 detail error skipped, 1 expired-free filtered out; got %+v", res)
	}

	// Direct MatchBrushRule test for expired DiscountEndTime
	ok, reason, err := MatchBrushRule(model.BrushRule{FreeOnly: true}, model.MTeamTorrent{
		Title:           "Expired",
		Free:            true,
		Discount:        "FREE",
		DiscountEndTime: "2026-05-10 11:59:59",
	}, now)
	if err != nil || ok || reason != "free_expired" {
		t.Fatalf("expected MatchBrushRule to reject expired free with free_expired, got ok=%v reason=%q err=%v", ok, reason, err)
	}
}

func TestGetStatsExcludesMissingSpeedLimitedAndSpeedLimitAbortsOnStoreError(t *testing.T) {
	cfgMgr, st := setupTestEnv(t)
	qb := newMockQB()
	eng := NewEngine(cfgMgr, st, &mockMTeam{}, qb)

	taskID, _ := eng.SaveTask(&model.BrushTask{
		Name:  "StatsTask",
		State: "Y",
		Rule:  model.BrushRule{DownloadLimitKB: 1024},
	})
	_, _ = st.AddBrushTorrent(&model.BrushTorrent{TaskID: taskID, Hash: "present_h", Title: "Present", Size: 1000, SpeedLimited: true})
	_, _ = st.AddBrushTorrent(&model.BrushTorrent{TaskID: taskID, Hash: "missing_h", Title: "Missing", Size: 2000, SpeedLimited: true})
	qb.torrents["present_h"] = model.QBTorrent{Hash: "present_h", Size: 1000, Progress: 0.5, State: "downloading"}

	// L-1: missing_h is absent from qB -> SpeedLimitedCount must be 1, NOT 2!
	stats, err := eng.GetStats(context.Background())
	if err != nil {
		t.Fatalf("GetStats: %v", err)
	}
	if stats.SpeedLimitedCount != 1 || stats.ActiveTorrents != 1 {
		t.Fatalf("expected SpeedLimitedCount=1 ActiveTorrents=1 (excluding missing_h), got %+v", stats)
	}

	// M-6: If store fails (closed DB), ApplyTaskSpeedLimits aborts and does not call SetDownloadLimit.
	qb.limitCalls = nil
	_ = st.Close()
	if err := eng.ApplyTaskSpeedLimits(context.Background(), &model.BrushTask{ID: taskID, Rule: model.BrushRule{DownloadLimitKB: 512}}); err == nil {
		t.Fatal("expected ApplyTaskSpeedLimits to fail when store returns error")
	}
	if len(qb.limitCalls) != 0 {
		t.Fatalf("expected 0 SetDownloadLimit calls on store error, got %+v", qb.limitCalls)
	}
}

type instrumentedMockQB struct {
	*mockQB
	listCalls    [][]string
	tagCalls     []string
	versionCalls int
	uploadCalls  []limitCall
	onLimit      func() // optional hook to assert concurrency
}

func (q *instrumentedMockQB) ListTorrents(ctx context.Context, hashes []string, category string, tag string) ([]model.QBTorrent, error) {
	q.mu.Lock()
	var cp []string
	if hashes != nil {
		cp = append([]string(nil), hashes...)
	}
	q.listCalls = append(q.listCalls, cp)
	if tag != "" {
		q.tagCalls = append(q.tagCalls, tag)
	}
	q.mu.Unlock()
	return q.mockQB.ListTorrents(ctx, hashes, category, tag)
}

func (q *instrumentedMockQB) GetVersion(_ context.Context) (string, error) {
	q.mu.Lock()
	q.versionCalls++
	q.mu.Unlock()
	return "v5.0.0", nil
}

func (q *instrumentedMockQB) SetDownloadLimit(ctx context.Context, hashes []string, limitBytesPerSec int64) error {
	if q.onLimit != nil {
		q.onLimit()
	}
	return q.mockQB.SetDownloadLimit(ctx, hashes, limitBytesPerSec)
}

func (q *instrumentedMockQB) SetUploadLimit(_ context.Context, hashes []string, limitBytesPerSec int64) error {
	if q.onLimit != nil {
		q.onLimit()
	}
	q.mu.Lock()
	q.uploadCalls = append(q.uploadCalls, limitCall{
		hashes: append([]string(nil), hashes...),
		limit:  limitBytesPerSec,
	})
	q.mu.Unlock()
	return nil
}

func TestCheckAndCleanSingleQBFetchBatchedThrottleAndSkipUnchanged(t *testing.T) {
	cfgMgr, st := setupTestEnv(t)
	shanghai := loadCachedLocation("Asia/Shanghai")
	now := time.Date(2026, 5, 10, 15, 0, 0, 0, shanghai)

	iqb := &instrumentedMockQB{mockQB: newMockQB()}
	eng := NewEngine(cfgMgr, st, &mockMTeam{}, iqb).WithClock(func() time.Time { return now })

	t1, _ := eng.SaveTask(&model.BrushTask{
		Name:       "Task1",
		State:      "Y",
		RemoveRule: model.BrushRemoveRule{LimitSpeedOnExp: true},
	})
	t2, _ := eng.SaveTask(&model.BrushTask{
		Name:       "Task2",
		State:      "Y",
		RemoveRule: model.BrushRemoveRule{LimitSpeedOnExp: true},
	})

	_, _ = st.AddBrushTorrent(&model.BrushTorrent{TaskID: t1, Hash: "h_exp_1", Title: "Exp1", FreeDeadline: "2026-05-10 14:00:00"})
	_, _ = st.AddBrushTorrent(&model.BrushTorrent{TaskID: t2, Hash: "h_exp_2", Title: "Exp2", FreeDeadline: "2026-05-10 14:15:00"})
	_, _ = st.AddBrushTorrent(&model.BrushTorrent{TaskID: t2, Hash: "h_idle", Title: "Idle", Uploaded: 100, Downloaded: 200})

	iqb.torrents["h_exp_1"] = model.QBTorrent{Hash: "h_exp_1", Progress: 0.3, Uploaded: 50, Downloaded: 100}
	iqb.torrents["h_exp_2"] = model.QBTorrent{Hash: "h_exp_2", Progress: 0.4, Uploaded: 60, Downloaded: 120}
	iqb.torrents["h_idle"] = model.QBTorrent{Hash: "h_idle", Progress: 1.0, Uploaded: 100, Downloaded: 200}

	res, err := eng.CheckAndCleanTorrents(context.Background())
	if err != nil {
		t.Fatalf("CheckAndCleanTorrents: %v", err)
	}
	if res.TasksChecked != 2 || res.TorrentsChecked != 3 || res.SpeedLimited != 2 {
		t.Fatalf("unexpected CleanResult: %+v", res)
	}
	// Single qB ListTorrents call across both active tasks.
	if len(iqb.listCalls) != 1 || len(iqb.listCalls[0]) != 3 {
		t.Fatalf("expected 1 ListTorrents call for all 3 active hashes, got %+v", iqb.listCalls)
	}
	// Single batched SetDownloadLimit call across both free-expired torrents.
	if len(iqb.limitCalls) != 1 || iqb.limitCalls[0].limit != 1 || len(iqb.limitCalls[0].hashes) != 2 {
		t.Fatalf("expected 1 batched SetDownloadLimit(1 B/s) for 2 torrents, got %+v", iqb.limitCalls)
	}

	// Verify idle torrent UpdatedAt is NOT bumped on a second clean pass when stats didn't change.
	before, _ := st.ListActiveBrushTorrents(t2)
	var idleUpdatedBefore time.Time
	for _, bt := range before {
		if bt.Hash == "h_idle" {
			idleUpdatedBefore = bt.UpdatedAt
		}
	}
	time.Sleep(10 * time.Millisecond)
	iqb.limitCalls = nil
	res2, err := eng.CheckAndCleanTorrents(context.Background())
	if err != nil {
		t.Fatalf("second CheckAndCleanTorrents: %v", err)
	}
	if res2.SpeedLimited != 0 || len(iqb.limitCalls) != 0 {
		t.Fatalf("expected 0 throttle calls on unchanged run, got res=%+v calls=%+v", res2, iqb.limitCalls)
	}
	after, _ := st.ListActiveBrushTorrents(t2)
	for _, bt := range after {
		if bt.Hash == "h_idle" && !bt.UpdatedAt.Equal(idleUpdatedBefore) {
			t.Fatalf("expected unchanged retained torrent to skip DB write (before=%v after=%v)", idleUpdatedBefore, bt.UpdatedAt)
		}
	}
}

func TestGetStatsUsesVersionerWhenNoBrushHashesAndFiltersNonBrushFirst(t *testing.T) {
	cfgMgr, st := setupTestEnv(t)
	iqb := &instrumentedMockQB{mockQB: newMockQB()}
	eng := NewEngine(cfgMgr, st, &mockMTeam{}, iqb)

	taskID, _ := eng.SaveTask(&model.BrushTask{Name: "EmptyStats", State: "Y"})

	// Case 1: 0 active brush torrents -> prefers GetVersion over ListTorrents(nil).
	stats, err := eng.GetStats(context.Background())
	if err != nil {
		t.Fatalf("GetStats empty: %v", err)
	}
	if !stats.QBConnected || iqb.versionCalls != 1 || len(iqb.listCalls) != 0 {
		t.Fatalf("expected GetVersion called once and 0 ListTorrents calls, got connected=%v ver=%d list=%d",
			stats.QBConnected, iqb.versionCalls, len(iqb.listCalls))
	}

	// Case 2: Only active brush torrent is actually a protected/subscribed non-brush hash ->
	// filtered out BEFORE building hashes, so ListTorrents is still NOT called.
	_, _ = st.AddBrushTorrent(&model.BrushTorrent{TaskID: taskID, Hash: "sub_exempt_1", Title: "SubMovie"})
	_ = st.UpsertDownloadTask(&model.DownloadTask{Hash: "sub_exempt_1", Source: "subscribe", Protected: true})

	iqb.versionCalls = 0
	iqb.listCalls = nil
	stats2, err := eng.GetStats(context.Background())
	if err != nil {
		t.Fatalf("GetStats exempt-only: %v", err)
	}
	if !stats2.QBConnected || stats2.ActiveTorrents != 0 || iqb.versionCalls != 1 || len(iqb.listCalls) != 0 {
		t.Fatalf("expected nonBrush filtered before qB query (ver=1 list=0), got stats=%+v ver=%d list=%+v",
			stats2, iqb.versionCalls, iqb.listCalls)
	}
}

func TestRunTaskBatchDedupPreFilterTargetedSeedQueryAndConcurrentLimits(t *testing.T) {
	cfgMgr, st := setupTestEnv(t)
	now := time.Date(2026, 5, 10, 12, 0, 0, 0, loadCachedLocation("Asia/Shanghai"))

	mt := &mockMTeam{
		rssItems: []model.MTeamTorrent{
			// 1. Oversized item already carrying Size > MaxSizeGB -> cheaply pre-filtered before GetDetail.
			{ID: "910", Title: "Huge.2160p", Size: 80 * bytesPerGB, PageURL: "https://kp.m-team.cc/detail/910"},
			// 2. Valid candidate.
			{ID: "911", Title: "Good.2160p", Size: 10 * bytesPerGB, PageURL: "https://kp.m-team.cc/detail/911"},
			// 3. Duplicate of 911 in the SAME RSS batch -> deduplicated via updated local map!
			{ID: "911", Title: "Good.2160p", Size: 10 * bytesPerGB, PageURL: "https://kp.m-team.cc/detail/911"},
		},
		details: map[string]*model.MTeamTorrent{
			"911": {ID: "911", Size: 10 * bytesPerGB, Free: true, Discount: "FREE", DiscountEndTime: "2026-05-12 12:00:00"},
		},
	}

	iqb := &instrumentedMockQB{mockQB: newMockQB()}
	eng := NewEngine(cfgMgr, st, mt, iqb).WithClock(func() time.Time { return now }).WithPollWait(0)

	// MaxDownloading=0, MaxSeedSizeGB=50 -> should query ONLY active brush hashes, NOT nil!
	taskID, _ := eng.SaveTask(&model.BrushTask{
		Name:       "Targeted-Seed-Task",
		SourceType: "rss",
		RSSURL:     "https://rss.m-team.cc/feed",
		State:      "Y",
		Rule: model.BrushRule{
			FreeOnly:        true,
			MaxSizeGB:       40,
			MaxSeedSizeGB:   50,
			MaxDownloading:  0,
			DownloadLimitKB: 2048,
			UploadLimitKB:   1024,
		},
	})
	_, _ = st.AddBrushTorrent(&model.BrushTorrent{TaskID: taskID, MTeamID: "900", Hash: "existing_active_1", Size: 5 * bytesPerGB})
	iqb.torrents["existing_active_1"] = model.QBTorrent{Hash: "existing_active_1", Size: 5 * bytesPerGB, Progress: 1.0, State: "stalledUP"}

	res, err := eng.RunTask(context.Background(), taskID)
	if err != nil {
		t.Fatalf("RunTask: %v", err)
	}
	if res.Added != 1 || res.Duplicates != 1 || res.FilteredOut != 1 || res.Enriched != 1 {
		t.Fatalf("expected Added=1 Duplicates=1 FilteredOut=1 Enriched=1, got %+v", res)
	}
	if len(mt.detailCalls) != 1 {
		t.Fatalf("expected only 1 GetDetail call (skipping pre-filtered oversize & intra-run dup), got %v", mt.detailCalls)
	}
	// First ListTorrents call during capacity check must pass targeted activeHashes, not nil.
	if len(iqb.listCalls) == 0 || !reflect.DeepEqual(iqb.listCalls[0], []string{"existing_active_1"}) {
		t.Fatalf("expected targeted ListTorrents([existing_active_1]) when MaxDownloading=0, got %+v", iqb.listCalls)
	}

	// Verify ApplyTaskSpeedLimits runs download & upload limits concurrently.
	var entered sync.WaitGroup
	entered.Add(2)
	iqb.onLimit = func() {
		entered.Done()
		entered.Wait() // would deadlock if SetDownloadLimit & SetUploadLimit were sequential!
	}
	task, _ := eng.GetTask(taskID)
	if err := eng.ApplyTaskSpeedLimits(context.Background(), task); err != nil {
		t.Fatalf("ApplyTaskSpeedLimits: %v", err)
	}
	iqb.onLimit = nil
	if len(iqb.limitCalls) != 1 || len(iqb.uploadCalls) != 1 {
		t.Fatalf("expected 1 DL and 1 UL limit call, got dl=%+v ul=%+v", iqb.limitCalls, iqb.uploadCalls)
	}

	// Verify findAddedTorrentHash with known extractedHash queries ONLY by hash on attempts 1..4
	// and falls back to uniqueTag only on final attempt 5.
	iqb.listCalls = nil
	iqb.tagCalls = nil
	_, _ = eng.findAddedTorrentHash(context.Background(), "deadbeef1234", "nt_brush_tag_1", "brush", "Title")
	if len(iqb.tagCalls) != 1 {
		t.Fatalf("expected uniqueTag queried only on final attempt (1 time), got %d (%v)", len(iqb.tagCalls), iqb.tagCalls)
	}
}

type concurrentMockMTeam struct {
	*mockMTeam
	onDetail func(ctx context.Context, torrentIDOrURL string)
	searchFn func(ctx context.Context, opts mteam.SearchOptions) ([]model.MTeamTorrent, int, error)
}

func (m *concurrentMockMTeam) GetDetail(ctx context.Context, torrentIDOrURL string) (*model.MTeamTorrent, error) {
	if m.onDetail != nil {
		m.onDetail(ctx, torrentIDOrURL)
	}
	return m.mockMTeam.GetDetail(ctx, torrentIDOrURL)
}

func (m *concurrentMockMTeam) Search(ctx context.Context, opts mteam.SearchOptions) ([]model.MTeamTorrent, int, error) {
	if m.searchFn != nil {
		return m.searchFn(ctx, opts)
	}
	return m.mockMTeam.Search(ctx, opts)
}

func TestRunTaskRSSConcurrentDetailChunkingOrderAndEarlyStop(t *testing.T) {
	cfgMgr, st := setupTestEnv(t)
	now := time.Date(2026, 5, 10, 12, 0, 0, 0, loadCachedLocation("Asia/Shanghai"))

	// Create 16 unenriched RSS candidates (2 chunks of 8).
	// With MaxDownloading=2, chunk 0 (8 items) prefetches concurrently with <=3 workers,
	// adds items 1001 and 1002 in deterministic order despite 1001 taking longer to enrich,
	// and stops before chunk 1 (1009..1016) ever calls GetDetail!
	rssItems := make([]model.MTeamTorrent, 16)
	details := make(map[string]*model.MTeamTorrent, 16)
	for i := 0; i < 16; i++ {
		id := fmt.Sprintf("%d", 1001+i)
		rssItems[i] = model.MTeamTorrent{
			ID:          id,
			Title:       fmt.Sprintf("RSS.Item.%s.2160p", id),
			PageURL:     "https://kp.m-team.cc/detail/" + id,
			CreatedDate: now.Add(-1 * time.Hour),
		}
		details[id] = &model.MTeamTorrent{
			ID:              id,
			Size:            10 * bytesPerGB,
			Seeders:         15,
			Discount:        "FREE",
			DiscountEndTime: "2026-05-12 12:00:00",
			Free:            true,
		}
	}

	var inFlight atomic.Int32
	var maxInFlight atomic.Int32
	baseMT := &mockMTeam{rssItems: rssItems, details: details}
	mt := &concurrentMockMTeam{
		mockMTeam: baseMT,
		onDetail: func(_ context.Context, target string) {
			cur := inFlight.Add(1)
			for {
				prev := maxInFlight.Load()
				if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
					break
				}
			}
			// Make item 1001 slowest to prove deterministic candidate ordering is preserved.
			if strings.HasSuffix(target, "/1001") {
				time.Sleep(35 * time.Millisecond)
			} else {
				time.Sleep(15 * time.Millisecond)
			}
			inFlight.Add(-1)
		},
	}

	qb := newMockQB()
	eng := NewEngine(cfgMgr, st, mt, qb).WithClock(func() time.Time { return now }).WithPollWait(0)

	taskID, err := eng.SaveTask(&model.BrushTask{
		Name:       "RSS-Chunked-Concurrent",
		SourceType: "rss",
		RSSURL:     "https://rss.m-team.cc/feed",
		State:      "Y",
		Rule: model.BrushRule{
			FreeOnly:       true,
			MaxDownloading: 2,
		},
	})
	if err != nil {
		t.Fatalf("SaveTask: %v", err)
	}

	res, err := eng.RunTask(context.Background(), taskID)
	if err != nil {
		t.Fatalf("RunTask: %v", err)
	}
	if res.Fetched != 16 || res.Added != 2 {
		t.Fatalf("expected Fetched=16 Added=2, got %+v", res)
	}

	peak := maxInFlight.Load()
	if peak < 2 || peak > rssDetailWorkers {
		t.Fatalf("expected concurrent GetDetail peak in [2, %d], got %d", rssDetailWorkers, peak)
	}

	baseMT.mu.Lock()
	detailCalls := append([]string(nil), baseMT.detailCalls...)
	baseMT.mu.Unlock()
	if len(detailCalls) != rssDetailChunkSize {
		t.Fatalf("expected exactly 1 chunk (%d) of GetDetail calls before early capacity stop, got %d (%v)",
			rssDetailChunkSize, len(detailCalls), detailCalls)
	}
	for _, call := range detailCalls {
		if strings.HasSuffix(call, "/1009") || strings.HasSuffix(call, "/1016") {
			t.Fatalf("chunk 1 item %s must NOT be fetched after chunk 0 hit capacity", call)
		}
	}

	// Verify deterministic candidate order: items 1001 and 1002 added first in exact order.
	if len(qb.addedFiles) != 2 || qb.addedFiles[0].filename != "mteam_1001.torrent" || qb.addedFiles[1].filename != "mteam_1002.torrent" {
		t.Fatalf("expected deterministic submission order [1001, 1002], got %+v", qb.addedFiles)
	}
}

func TestRunTaskMultiModeSearchConcurrentDeterministicOrderAndDedup(t *testing.T) {
	cfgMgr, st := setupTestEnv(t)
	now := time.Date(2026, 5, 10, 12, 0, 0, 0, loadCachedLocation("Asia/Shanghai"))

	var inFlight atomic.Int32
	var maxInFlight atomic.Int32
	mt := &concurrentMockMTeam{
		mockMTeam: &mockMTeam{},
		searchFn: func(ctx context.Context, opts mteam.SearchOptions) ([]model.MTeamTorrent, int, error) {
			cur := inFlight.Add(1)
			for {
				prev := maxInFlight.Load()
				if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
					break
				}
			}
			defer inFlight.Add(-1)

			// Make "normal" slowest so faster modes finish first; output order must still match task.Categories!
			switch opts.Mode {
			case "normal":
				time.Sleep(35 * time.Millisecond)
				return []model.MTeamTorrent{
					{ID: "m_shared", Title: "Shared.From.Normal", Size: 5 * bytesPerGB, Free: true, Discount: "FREE"},
					{ID: "m_norm", Title: "Normal.Only", Size: 5 * bytesPerGB, Free: true, Discount: "FREE"},
				}, 2, nil
			case "adult":
				time.Sleep(15 * time.Millisecond)
				return []model.MTeamTorrent{
					{ID: "m_shared", Title: "Shared.From.Adult.Dup", Size: 5 * bytesPerGB, Free: true, Discount: "FREE"},
					{ID: "m_adult", Title: "Adult.Only", Size: 5 * bytesPerGB, Free: true, Discount: "FREE"},
				}, 2, nil
			case "movie":
				time.Sleep(10 * time.Millisecond)
				return []model.MTeamTorrent{
					{ID: "m_movie", Title: "Movie.Only", Size: 5 * bytesPerGB, Free: true, Discount: "FREE"},
				}, 1, nil
			case "tvshow":
				time.Sleep(10 * time.Millisecond)
				return []model.MTeamTorrent{
					{ID: "m_tv", Title: "TV.Only", Size: 5 * bytesPerGB, Free: true, Discount: "FREE"},
				}, 1, nil
			default:
				return nil, 0, nil
			}
		},
	}

	qb := newMockQB()
	eng := NewEngine(cfgMgr, st, mt, qb).WithClock(func() time.Time { return now }).WithPollWait(0)

	taskID, err := eng.SaveTask(&model.BrushTask{
		Name:       "MultiMode-Search",
		SourceType: "mteam_search",
		Categories: []string{"normal", "adult", "movie", "tvshow", "Normal", "401"}, // duplicate "Normal" deduped
		State:      "Y",
		Rule:       model.BrushRule{FreeOnly: true},
	})
	if err != nil {
		t.Fatalf("SaveTask: %v", err)
	}

	res, err := eng.RunTask(context.Background(), taskID)
	if err != nil {
		t.Fatalf("RunTask: %v", err)
	}
	if res.Fetched != 5 || res.Added != 5 {
		t.Fatalf("expected 5 deduplicated items added, got %+v", res)
	}
	peak := maxInFlight.Load()
	if peak < 2 || peak > maxSearchModeWorkers {
		t.Fatalf("expected concurrent mode search peak in [2, %d], got %d", maxSearchModeWorkers, peak)
	}

	wantOrder := []string{
		"mteam_m_shared.torrent",
		"mteam_m_norm.torrent",
		"mteam_m_adult.torrent",
		"mteam_m_movie.torrent",
		"mteam_m_tv.torrent",
	}
	gotOrder := make([]string, len(qb.addedFiles))
	for i, f := range qb.addedFiles {
		gotOrder[i] = f.filename
	}
	if !reflect.DeepEqual(gotOrder, wantOrder) {
		t.Fatalf("expected deterministic merged order %v, got %v", wantOrder, gotOrder)
	}
	// Verify first mode's item won dedup for m_shared.
	stored, _ := eng.ListTorrents(taskID)
	for _, bt := range stored {
		if bt.MTeamID == "m_shared" && bt.Title != "Shared.From.Normal" {
			t.Fatalf("expected first mode (normal) item to win dedup, got title=%q", bt.Title)
		}
	}
}

func TestRunAllActiveSharedPassCacheReusesQBSnapshotAndUpdatesDownloading(t *testing.T) {
	cfgMgr, st := setupTestEnv(t)
	now := time.Date(2026, 5, 10, 12, 0, 0, 0, loadCachedLocation("Asia/Shanghai"))

	// Use distinct modes so Task1 and Task2 receive distinct candidates.
	mt := &concurrentMockMTeam{
		mockMTeam: &mockMTeam{},
		searchFn: func(_ context.Context, opts mteam.SearchOptions) ([]model.MTeamTorrent, int, error) {
			if opts.Mode == "movie" {
				return []model.MTeamTorrent{
					{ID: "p1", Title: "Pass.Task1.Item1", Size: 5 * bytesPerGB, Free: true, Discount: "FREE"},
				}, 1, nil
			}
			return []model.MTeamTorrent{
				{ID: "p2", Title: "Pass.Task2.Item1", Size: 5 * bytesPerGB, Free: true, Discount: "FREE"},
				{ID: "p3", Title: "Pass.Task2.Item2", Size: 5 * bytesPerGB, Free: true, Discount: "FREE"},
				{ID: "p4", Title: "Pass.Task2.Item3", Size: 5 * bytesPerGB, Free: true, Discount: "FREE"},
			}, 3, nil
		},
	}

	iqb := &instrumentedMockQB{mockQB: newMockQB()}
	eng := NewEngine(cfgMgr, st, mt, iqb).WithClock(func() time.Time { return now }).WithPollWait(0)

	// Task1 & Task2 both have MaxDownloading=2.
	// Task1 adds 1 torrent -> passCache updates downloading count to 1.
	// Task2 reuses Task1's full qB ListTorrents(nil) snapshot (no 2nd full ListTorrents(nil)!)
	// and sees downloading=1, so it adds ONLY 1 torrent (total 2 <= MaxDownloading=2).
	_, _ = eng.SaveTask(&model.BrushTask{
		Name:       "Pass-Task-1",
		SourceType: "mteam_search",
		Categories: []string{"movie"},
		State:      "Y",
		Rule:       model.BrushRule{FreeOnly: true, MaxDownloading: 2},
	})
	_, _ = eng.SaveTask(&model.BrushTask{
		Name:       "Pass-Task-2",
		SourceType: "mteam_search",
		Categories: []string{"tvshow"},
		State:      "Y",
		Rule:       model.BrushRule{FreeOnly: true, MaxDownloading: 2},
	})

	results, err := eng.RunAllActive(context.Background())
	if err != nil {
		t.Fatalf("RunAllActive: %v", err)
	}
	if len(results) != 2 {
		t.Fatalf("expected 2 results, got %d", len(results))
	}
	if results[0].Added != 1 || results[1].Added != 1 {
		t.Fatalf("expected Task1 Added=1 and Task2 Added=1 (respecting shared downloading count), got %+v", results)
	}

	// Count full (unfiltered hashes==nil && tag=="") ListTorrents calls:
	// Note that submitTorrent uses tag!="" when finding hash without deterministic bencode.
	fullListCalls := 0
	for _, call := range iqb.listCalls {
		if call == nil {
			fullListCalls++
		}
	}
	// Each added torrent also triggers 1 ListTorrents(nil, "", uniqueTag) inside findAddedTorrentHash.
	// Subtract iqb.tagCalls to count unfiltered capacity-check full ListTorrents(nil, "", "") calls.
	unfilteredCapacityCalls := fullListCalls - len(iqb.tagCalls)
	if unfilteredCapacityCalls != 1 {
		t.Fatalf("expected exactly 1 shared full qB ListTorrents(nil) across both tasks, got %d (listCalls=%d tagCalls=%d)",
			unfilteredCapacityCalls, len(iqb.listCalls), len(iqb.tagCalls))
	}
}

func TestSaveTaskSkipsApplySpeedLimitsWhenUnchanged(t *testing.T) {
	cfgMgr, st := setupTestEnv(t)
	iqb := &instrumentedMockQB{mockQB: newMockQB()}
	eng := NewEngine(cfgMgr, st, &mockMTeam{}, iqb)

	task := &model.BrushTask{
		Name:       "Speed-Task",
		SourceType: "mteam_search",
		State:      "Y",
		Rule: model.BrushRule{
			FreeOnly:        true,
			DownloadLimitKB: 4096,
			UploadLimitKB:   1024,
		},
	}
	taskID, err := eng.SaveTask(task)
	if err != nil {
		t.Fatalf("SaveTask create: %v", err)
	}
	_, _ = st.AddBrushTorrent(&model.BrushTorrent{TaskID: taskID, Hash: "brush_h1", Title: "Brush1"})
	iqb.torrents["brush_h1"] = model.QBTorrent{Hash: "brush_h1", State: "downloading"}

	// 1. Editing non-speed fields with identical DownloadLimitKB & UploadLimitKB MUST skip ApplyTaskSpeedLimits.
	task.Name = "Speed-Task-Renamed"
	task.Rule.FreeOnly = false
	if _, err := eng.SaveTask(task); err != nil {
		t.Fatalf("SaveTask unchanged limits: %v", err)
	}
	if len(iqb.limitCalls) != 0 || len(iqb.uploadCalls) != 0 {
		t.Fatalf("expected 0 speed-limit RPCs when limits unchanged, got dl=%+v ul=%+v", iqb.limitCalls, iqb.uploadCalls)
	}

	// 2. Changing UploadLimitKB triggers ApplyTaskSpeedLimits.
	task.Rule.UploadLimitKB = 2048
	if _, err := eng.SaveTask(task); err != nil {
		t.Fatalf("SaveTask changed upload limit: %v", err)
	}
	if len(iqb.limitCalls) != 1 || len(iqb.uploadCalls) != 1 || iqb.uploadCalls[0].limit != 2048*1024 {
		t.Fatalf("expected ApplyTaskSpeedLimits invoked on UploadLimitKB change, got dl=%+v ul=%+v", iqb.limitCalls, iqb.uploadCalls)
	}

	// 3. Saving again with same updated limits skips ApplyTaskSpeedLimits.
	iqb.limitCalls = nil
	iqb.uploadCalls = nil
	task.State = "S"
	if _, err := eng.SaveTask(task); err != nil {
		t.Fatalf("SaveTask state-only change: %v", err)
	}
	if len(iqb.limitCalls) != 0 || len(iqb.uploadCalls) != 0 {
		t.Fatalf("expected 0 speed-limit RPCs on state-only update, got dl=%+v ul=%+v", iqb.limitCalls, iqb.uploadCalls)
	}
}

func TestExtractInfoHashV1V2HybridAndBtmhFirstMagnet(t *testing.T) {
	// 1. BT v1 .torrent -> SHA-1 of info dict.
	v1Info := "d6:lengthi4096e4:name8:v1.brush12:piece lengthi16384e6:pieces20:01234567890123456789e"
	v1Data := []byte("d8:announce15:http://pt.local4:info" + v1Info + "e")
	wantV1Sum := sha1.Sum([]byte(v1Info))
	wantV1 := hex.EncodeToString(wantV1Sum[:])
	if got := extractTorrentInfoHash(v1Data); got != wantV1 {
		t.Fatalf("v1 torrent hash = %q, want %q", got, wantV1)
	}

	// 2. BT v2-only .torrent (BEP 52: "meta version": 2, NO top-level "pieces", even with nested "pieces" in "file tree").
	v2Info := "d9:file treed6:piecesd0:d6:lengthi4096e11:pieces root32:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbeee12:meta versioni2e4:name8:v2.brush12:piece lengthi16384ee"
	v2Data := []byte("d8:announce15:http://pt.local4:info" + v2Info + "e")
	wantV2Sum := sha256.Sum256([]byte(v2Info))
	wantV2 := hex.EncodeToString(wantV2Sum[:20])
	if got := extractTorrentInfoHash(v2Data); got != wantV2 {
		t.Fatalf("v2-only torrent hash = %q, want %q", got, wantV2)
	}

	// 3. BT v1+v2 hybrid .torrent (both "pieces" and "meta version": 2) -> SHA-1 matching qBittorrent torrent.hash.
	hybridInfo := "d9:file treed4:demo0:e6:lengthi4096e12:meta versioni2e4:name12:hybrid.brush12:piece lengthi16384e6:pieces20:01234567890123456789e"
	hybridData := []byte("d8:announce15:http://pt.local4:info" + hybridInfo + "e")
	wantHybridSum := sha1.Sum([]byte(hybridInfo))
	wantHybrid := hex.EncodeToString(wantHybridSum[:])
	if got := extractTorrentInfoHash(hybridData); got != wantHybrid {
		t.Fatalf("hybrid torrent hash = %q, want %q", got, wantHybrid)
	}

	// 4. Unknown / incomplete info dict -> "" (safe fallback to qB lookup).
	unknownData := []byte("d8:announce15:http://pt.local4:infod6:lengthi4096e4:name7:unknown12:meta versioni1eee")
	if got := extractTorrentInfoHash(unknownData); got != "" {
		t.Fatalf("unknown torrent hash = %q, want empty fallback", got)
	}

	// 5. Magnet URI: btmh-first hybrid prefers urn:btih over urn:btmh:1220.
	v2Full64 := "fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210"
	v1Hex40 := "aabbccddeeff00112233445566778899aabbccdd"

	btmhFirstHybrid := "magnet:?xt=urn:btmh:1220" + strings.ToUpper(v2Full64) + "&xt=urn:btih:" + strings.ToUpper(v1Hex40)
	if got := extractMagnetInfoHash(btmhFirstHybrid); got != v1Hex40 {
		t.Fatalf("btmh-first hybrid magnet = %q, want btih %q", got, v1Hex40)
	}

	btmhFirstBase32 := "magnet:?xt=urn:btmh:1220" + v2Full64 + "&xt=urn:btih:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
	if got := extractMagnetInfoHash(btmhFirstBase32); got != strings.Repeat("00", 20) {
		t.Fatalf("btmh-first base32 hybrid magnet = %q, want 40 zeros", got)
	}

	// v2-only magnet falls back to first 40 hex chars of urn:btmh:1220.
	v2OnlyMagnet := "magnet:?xt=urn:btmh:1220" + strings.ToUpper(v2Full64)
	if got := extractMagnetInfoHash(v2OnlyMagnet); got != v2Full64[:40] {
		t.Fatalf("v2-only magnet = %q, want %q", got, v2Full64[:40])
	}
}

type delayedIndexMockQB struct {
	*mockQB
	hideAdded bool
}

func (q *delayedIndexMockQB) AddTorrentFile(ctx context.Context, filename string, data []byte, savePath, category, tags string, paused bool, upLimitKB, dlLimitKB int64) error {
	if !q.hideAdded {
		return q.mockQB.AddTorrentFile(ctx, filename, data, savePath, category, tags, paused, upLimitKB, dlLimitKB)
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	q.addedFiles = append(q.addedFiles, addedFileCall{
		filename:  filename,
		savePath:  savePath,
		category:  category,
		tags:      tags,
		paused:    paused,
		upLimitKB: upLimitKB,
		dlLimitKB: dlLimitKB,
	})
	// Intentionally do NOT insert into q.torrents to simulate slow qB indexing after instant-hash add.
	return nil
}

func TestRunAllActivePassCacheMergesAddedFromZeroMaxDownloadingTask(t *testing.T) {
	v1Info1 := "d6:lengthi1024e4:name10:Instant.T112:piece lengthi16384e6:pieces20:11111111111111111111e"
	v1Bytes1 := []byte("d8:announce15:http://pt.local4:info" + v1Info1 + "e")
	h1Sum := sha1.Sum([]byte(v1Info1))
	h1 := hex.EncodeToString(h1Sum[:])

	v1Info2 := "d6:lengthi1024e4:name10:Instant.T212:piece lengthi16384e6:pieces20:22222222222222222222e"
	v1Bytes2 := []byte("d8:announce15:http://pt.local4:info" + v1Info2 + "e")

	v1Info3 := "d6:lengthi1024e4:name10:Instant.T312:piece lengthi16384e6:pieces20:33333333333333333333e"
	v1Bytes3 := []byte("d8:announce15:http://pt.local4:info" + v1Info3 + "e")

	t.Run("merges unindexed instant-hash torrent from MaxDownloading=0 task into later MaxDownloading>0 task", func(t *testing.T) {
		cfgMgr, st := setupTestEnv(t)
		now := time.Date(2026, 5, 10, 12, 0, 0, 0, loadCachedLocation("Asia/Shanghai"))

		mt := &concurrentMockMTeam{
			mockMTeam: &mockMTeam{
				torrentBytes: map[string][]byte{
					"https://api.m-team.cc/dl/z1.torrent": v1Bytes1,
					"https://api.m-team.cc/dl/z2.torrent": v1Bytes2,
					"https://api.m-team.cc/dl/z3.torrent": v1Bytes3,
				},
			},
			searchFn: func(_ context.Context, opts mteam.SearchOptions) ([]model.MTeamTorrent, int, error) {
				if opts.Mode == "movie" {
					return []model.MTeamTorrent{
						{ID: "z1", Title: "Task1.ZeroCap.Item", Size: 5 * bytesPerGB, Free: true, Discount: "FREE"},
					}, 1, nil
				}
				return []model.MTeamTorrent{
					{ID: "z2", Title: "Task2.Capped.Item1", Size: 5 * bytesPerGB, Free: true, Discount: "FREE"},
					{ID: "z3", Title: "Task2.Capped.Item2", Size: 5 * bytesPerGB, Free: true, Discount: "FREE"},
				}, 2, nil
			},
		}

		// Simulate qB not yet returning Task1's instant-hash torrent when Task2 calls ListTorrents(nil).
		dqb := &delayedIndexMockQB{mockQB: newMockQB(), hideAdded: true}
		eng := NewEngine(cfgMgr, st, mt, dqb).WithClock(func() time.Time { return now }).WithPollWait(0)

		// Task 1: MaxDownloading == 0 (never fetches allQB, so passCache.hasAllQB stays false).
		_, _ = eng.SaveTask(&model.BrushTask{
			Name:       "ZeroCap-Task1",
			SourceType: "mteam_search",
			Categories: []string{"movie"},
			State:      "Y",
			Rule:       model.BrushRule{FreeOnly: true, MaxDownloading: 0},
		})
		// Task 2: MaxDownloading == 2 (populates passCache.allQB from qB and merges passCache.added).
		_, _ = eng.SaveTask(&model.BrushTask{
			Name:       "Capped-Task2",
			SourceType: "mteam_search",
			Categories: []string{"tvshow"},
			State:      "Y",
			Rule:       model.BrushRule{FreeOnly: true, MaxDownloading: 2},
		})

		results, err := eng.RunAllActive(context.Background())
		if err != nil {
			t.Fatalf("RunAllActive: %v", err)
		}
		if len(results) != 2 {
			t.Fatalf("expected 2 results, got %d", len(results))
		}
		// Task1 adds z1 (1 downloading). Task2 merges z1 from passCache.added and sees 1 downloading,
		// so Task2 MUST add only 1 torrent (total 2 == MaxDownloading), NOT 2!
		if results[0].Added != 1 || results[1].Added != 1 {
			t.Fatalf("expected Task1 Added=1 and Task2 Added=1 (merged passCache.added), got %+v", results)
		}
	})

	t.Run("does not double-count torrent already indexed in qB with uppercase hash", func(t *testing.T) {
		cfgMgr, st := setupTestEnv(t)
		now := time.Date(2026, 5, 10, 12, 0, 0, 0, loadCachedLocation("Asia/Shanghai"))

		mt := &concurrentMockMTeam{
			mockMTeam: &mockMTeam{
				torrentBytes: map[string][]byte{
					"https://api.m-team.cc/dl/z1.torrent": v1Bytes1,
					"https://api.m-team.cc/dl/z2.torrent": v1Bytes2,
					"https://api.m-team.cc/dl/z3.torrent": v1Bytes3,
				},
			},
			searchFn: func(_ context.Context, opts mteam.SearchOptions) ([]model.MTeamTorrent, int, error) {
				if opts.Mode == "movie" {
					return []model.MTeamTorrent{
						{ID: "z1", Title: "Task1.ZeroCap.Item", Size: 5 * bytesPerGB, Free: true, Discount: "FREE"},
					}, 1, nil
				}
				return []model.MTeamTorrent{
					{ID: "z2", Title: "Task2.Capped.Item1", Size: 5 * bytesPerGB, Free: true, Discount: "FREE"},
					{ID: "z3", Title: "Task2.Capped.Item2", Size: 5 * bytesPerGB, Free: true, Discount: "FREE"},
				}, 2, nil
			},
		}

		// Pre-index h1 in uppercase in qB so Task2's ListTorrents(nil) already contains it;
		// merging passCache.added must deduplicate by normalized hash and NOT double-count h1 as 2!
		dqb := &delayedIndexMockQB{mockQB: newMockQB(), hideAdded: true}
		dqb.torrents[strings.ToUpper(h1)] = model.QBTorrent{
			Hash:     strings.ToUpper(h1),
			Name:     "Task1.ZeroCap.Item",
			Category: "brush",
			Tags:     "BRUSH",
			State:    "downloading",
			Progress: 0.1,
		}
		eng := NewEngine(cfgMgr, st, mt, dqb).WithClock(func() time.Time { return now }).WithPollWait(0)

		_, _ = eng.SaveTask(&model.BrushTask{
			Name:       "ZeroCap-Task1-Indexed",
			SourceType: "mteam_search",
			Categories: []string{"movie"},
			State:      "Y",
			Rule:       model.BrushRule{FreeOnly: true, MaxDownloading: 0},
		})
		_, _ = eng.SaveTask(&model.BrushTask{
			Name:       "Capped-Task2-Indexed",
			SourceType: "mteam_search",
			Categories: []string{"tvshow"},
			State:      "Y",
			Rule:       model.BrushRule{FreeOnly: true, MaxDownloading: 2},
		})

		results, err := eng.RunAllActive(context.Background())
		if err != nil {
			t.Fatalf("RunAllActive: %v", err)
		}
		// h1 is counted once (not twice), so Task2 still has 1 slot left and adds z2!
		if results[0].Added != 1 || results[1].Added != 1 {
			t.Fatalf("expected Task1 Added=1 and Task2 Added=1 (no double count of h1), got %+v", results)
		}
	})
}

type mockBrushSpaceGuard struct {
	mu      sync.Mutex
	openFor map[string]bool
	checked []string
}

func (g *mockBrushSpaceGuard) IsMountCircuitOpen(path string) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.checked = append(g.checked, path)
	return g.openFor[path]
}

func TestRunTaskSpaceGuardCircuitOpenPerTaskSavePath(t *testing.T) {
	cfgMgr, st := setupTestEnv(t)
	if _, err := cfgMgr.Modify(func(c *config.Config) error {
		c.Brush.DefaultSavePath = "/qb-disk1/default"
		c.QBittorrent.PathMappings = []config.PathMapping{
			{SavePath: "/qb-disk1", ContainerPath: "/mnt/disk1"},
			{SavePath: "/qb-disk2", ContainerPath: "/mnt/disk2"},
		}
		return nil
	}); err != nil {
		t.Fatalf("modify config: %v", err)
	}

	mt := &mockMTeam{
		searchItems: []model.MTeamTorrent{
			{ID: "9001", Title: "FreePack.2026", Size: 5 * bytesPerGB, Free: true, Discount: "FREE"},
		},
	}
	mqb := newMockQB()
	sg := &mockBrushSpaceGuard{
		openFor: map[string]bool{
			"/mnt/disk2/brush-hot": true,
		},
	}

	eng := NewEngine(cfgMgr, st, mt, mqb).WithPollWait(0)
	eng.SetSpaceGuard(sg)

	blockedID, err := eng.SaveTask(&model.BrushTask{
		Name:       "Blocked-Disk2",
		SourceType: "mteam_search",
		State:      "Y",
		SavePath:   "/qb-disk2/brush-hot",
		Rule:       model.BrushRule{FreeOnly: true},
	})
	if err != nil {
		t.Fatalf("save blocked task: %v", err)
	}
	healthyID, err := eng.SaveTask(&model.BrushTask{
		Name:       "Healthy-Disk1",
		SourceType: "mteam_search",
		State:      "Y",
		// Empty SavePath falls back to cfg.Brush.DefaultSavePath (/qb-disk1/default -> /mnt/disk1/default).
		Rule: model.BrushRule{FreeOnly: true},
	})
	if err != nil {
		t.Fatalf("save healthy task: %v", err)
	}

	// Manual RunTask on blocked per-task mount must abort with ErrSpaceGuardCircuitOpen.
	resBlocked, err := eng.RunTask(context.Background(), blockedID)
	if !errors.Is(err, ErrSpaceGuardCircuitOpen) {
		t.Fatalf("expected ErrSpaceGuardCircuitOpen, got res=%+v err=%v", resBlocked, err)
	}
	if resBlocked != nil {
		t.Fatalf("expected nil RunResult on circuit-open abort, got %+v", resBlocked)
	}
	if !strings.Contains(err.Error(), "/mnt/disk2/brush-hot") {
		t.Fatalf("expected mapped host path in error, got: %v", err)
	}
	if len(mqb.addedFiles) != 0 {
		t.Fatalf("expected 0 torrents submitted when circuit is open, got %d", len(mqb.addedFiles))
	}

	// RunAllActive must block Disk2 task while still running healthy Disk1 task.
	results, err := eng.RunAllActive(context.Background())
	if err != nil {
		t.Fatalf("RunAllActive: %v", err)
	}
	if len(results) != 2 {
		t.Fatalf("expected 2 results from RunAllActive, got %d", len(results))
	}
	byID := make(map[int64]RunResult, len(results))
	for _, r := range results {
		byID[r.TaskID] = r
	}
	if len(byID[blockedID].Errors) == 0 || !strings.Contains(byID[blockedID].Errors[0], ErrSpaceGuardCircuitOpen.Error()) {
		t.Fatalf("expected blocked task error in RunAllActive, got %+v", byID[blockedID])
	}
	if byID[healthyID].Added != 1 || len(byID[healthyID].Errors) != 0 {
		t.Fatalf("expected healthy task to add 1 torrent, got %+v", byID[healthyID])
	}

	// Raw fallback when savePath does not match any PathMapping.
	sg.mu.Lock()
	sg.openFor["/raw/unmapped/brush"] = true
	sg.mu.Unlock()
	rawID, err := eng.SaveTask(&model.BrushTask{
		Name:       "Blocked-Raw",
		SourceType: "mteam_search",
		State:      "Y",
		SavePath:   "/raw/unmapped/brush",
		Rule:       model.BrushRule{FreeOnly: true},
	})
	if err != nil {
		t.Fatalf("save raw task: %v", err)
	}
	if _, err := eng.RunTask(context.Background(), rawID); !errors.Is(err, ErrSpaceGuardCircuitOpen) {
		t.Fatalf("expected raw unmapped path circuit open error, got %v", err)
	}
}

func TestRunTaskSkipReasons(t *testing.T) {
	cfgMgr, st := setupTestEnv(t)
	mt := &mockMTeam{
		searchItems: []model.MTeamTorrent{
			{ID: "9101", Title: "Candidate.1", Size: 10 * bytesPerGB, Free: true, Discount: "FREE"},
		},
	}
	mqb := newMockQB()
	eng := NewEngine(cfgMgr, st, mt, mqb).WithPollWait(0)

	// 1. Seed-only state ("S")
	seedOnlyID, err := eng.SaveTask(&model.BrushTask{
		Name:       "SeedOnly",
		SourceType: "mteam_search",
		State:      "S",
	})
	if err != nil {
		t.Fatalf("save seed-only task: %v", err)
	}
	resS, err := eng.RunTask(context.Background(), seedOnlyID)
	if err != nil {
		t.Fatalf("RunTask(S): %v", err)
	}
	if resS.SkipReason != "任务当前为仅保种 (S)，不会拉取新种" {
		t.Fatalf("unexpected SkipReason for state S: %q", resS.SkipReason)
	}

	// 2. Stopped state ("N")
	stoppedID, err := eng.SaveTask(&model.BrushTask{
		Name:       "Stopped",
		SourceType: "mteam_search",
		State:      "N",
	})
	if err != nil {
		t.Fatalf("save stopped task: %v", err)
	}
	resN, err := eng.RunTask(context.Background(), stoppedID)
	if err != nil {
		t.Fatalf("RunTask(N): %v", err)
	}
	if resN.SkipReason != "任务已停用 (N)" {
		t.Fatalf("unexpected SkipReason for state N: %q", resN.SkipReason)
	}

	// 3. MaxSeedSizeGB reached
	seedCapID, err := eng.SaveTask(&model.BrushTask{
		Name:       "SeedCap",
		SourceType: "mteam_search",
		State:      "Y",
		Rule:       model.BrushRule{FreeOnly: true, MaxSeedSizeGB: 20},
	})
	if err != nil {
		t.Fatalf("save seed-cap task: %v", err)
	}
	if _, err := st.AddBrushTorrent(&model.BrushTorrent{
		TaskID: seedCapID,
		Title:  "AlreadySeeding",
		Hash:   "h_seed_full",
		Size:   25 * bytesPerGB,
	}); err != nil {
		t.Fatalf("seed active brush torrent: %v", err)
	}
	mqb.torrents["h_seed_full"] = model.QBTorrent{
		Hash:     "h_seed_full",
		Size:     25 * bytesPerGB,
		Progress: 1.0,
		State:    "uploading",
	}
	resSeedCap, err := eng.RunTask(context.Background(), seedCapID)
	if err != nil {
		t.Fatalf("RunTask(seedCap): %v", err)
	}
	if resSeedCap.SkipReason != "已达最大做种体积上限，跳过新增" {
		t.Fatalf("unexpected SkipReason for seed cap: %q", resSeedCap.SkipReason)
	}

	// 4. MaxDownloading reached
	dlCapID, err := eng.SaveTask(&model.BrushTask{
		Name:       "DLCap",
		SourceType: "mteam_search",
		State:      "Y",
		Rule:       model.BrushRule{FreeOnly: true, MaxDownloading: 1},
	})
	if err != nil {
		t.Fatalf("save dl-cap task: %v", err)
	}
	mqb.torrents["h_dl_1"] = model.QBTorrent{
		Hash:     "h_dl_1",
		Category: "brush",
		Tags:     "BRUSH",
		Progress: 0.3,
		State:    "downloading",
	}
	resDLCap, err := eng.RunTask(context.Background(), dlCapID)
	if err != nil {
		t.Fatalf("RunTask(dlCap): %v", err)
	}
	if resDLCap.SkipReason != "已达最大同时下载数上限，跳过新增" {
		t.Fatalf("unexpected SkipReason for max downloading: %q", resDLCap.SkipReason)
	}
}

type snapshotFastPathMockQB struct {
	*mockQB
	snapCalls atomic.Int32
	liveCalls atomic.Int32
}

func (q *snapshotFastPathMockQB) ListTorrents(ctx context.Context, hashes []string, category string, tag string) ([]model.QBTorrent, error) {
	q.liveCalls.Add(1)
	return q.mockQB.ListTorrents(ctx, hashes, category, tag)
}

func (q *snapshotFastPathMockQB) ListTorrentsSnapshot(ctx context.Context) ([]model.QBTorrent, error) {
	q.snapCalls.Add(1)
	return q.mockQB.ListTorrents(ctx, nil, "", "")
}

func TestBrushEngine_UsesQBSnapshotListerForStatsAndTorrents(t *testing.T) {
	cfgMgr, st := setupTestEnv(t)
	baseQB := newMockQB()
	baseQB.torrents["snap_hash_1"] = model.QBTorrent{
		Hash:       "snap_hash_1",
		Name:       "BrushPack",
		Size:       20 * bytesPerGB,
		Progress:   0.75,
		State:      "downloading",
		DlSpeed:    50 << 20,
		UpSpeed:    30 << 20,
		Uploaded:   15 * bytesPerGB,
		Downloaded: 10 * bytesPerGB,
		Ratio:      1.5,
		Category:   "brush",
		Tags:       "VELABOX,BRUSH",
	}
	mqb := &snapshotFastPathMockQB{mockQB: baseQB}
	eng := NewEngine(cfgMgr, st, &mockMTeam{}, mqb)

	taskID, err := eng.SaveTask(&model.BrushTask{
		Name:       "FastStats",
		SourceType: "mteam_large_pack",
		State:      "Y",
	})
	if err != nil {
		t.Fatalf("save task: %v", err)
	}
	if _, err := st.AddBrushTorrent(&model.BrushTorrent{
		TaskID: taskID,
		Title:  "BrushPack",
		Size:   20 * bytesPerGB,
		Hash:   "snap_hash_1",
	}); err != nil {
		t.Fatalf("add brush torrent: %v", err)
	}

	// 1. GetStats uses qbSnapshotLister instead of live multi-batch ListTorrents.
	stats, err := eng.GetStats(context.Background())
	if err != nil || !stats.QBConnected || stats.LiveUploadSpeed != 30<<20 || stats.DownloadingCount != 1 {
		t.Fatalf("GetStats snapshot fast-path failed: stats=%+v err=%v", stats, err)
	}
	if mqb.snapCalls.Load() != 1 || mqb.liveCalls.Load() != 0 {
		t.Fatalf("expected GetStats to call ListTorrentsSnapshot=1 and live ListTorrents=0, got snap=%d live=%d",
			mqb.snapCalls.Load(), mqb.liveCalls.Load())
	}

	// 2. ListTorrentsDetailedPaged also uses qbSnapshotLister.
	page, total, err := eng.ListTorrentsDetailedPaged(context.Background(), taskID, "active", 20, 0)
	if err != nil || total != 1 || len(page) != 1 || page[0].UpSpeed != 30<<20 || page[0].Progress != 0.75 {
		t.Fatalf("ListTorrentsDetailedPaged snapshot fast-path failed: total=%d page=%+v err=%v", total, page, err)
	}
	if mqb.snapCalls.Load() != 2 || mqb.liveCalls.Load() != 0 {
		t.Fatalf("expected ListTorrentsDetailedPaged to call ListTorrentsSnapshot=2 and live ListTorrents=0, got snap=%d live=%d",
			mqb.snapCalls.Load(), mqb.liveCalls.Load())
	}

	// 3. CheckAndCleanTorrents still uses live ListTorrents for deletion/limit safety.
	if _, err := eng.CheckAndCleanTorrents(context.Background()); err != nil {
		t.Fatalf("CheckAndCleanTorrents: %v", err)
	}
	if mqb.liveCalls.Load() == 0 {
		t.Fatalf("expected CheckAndCleanTorrents to query live ListTorrents directly")
	}
}

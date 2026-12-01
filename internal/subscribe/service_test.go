package subscribe

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"velabox/internal/config"
	"velabox/internal/model"
	"velabox/internal/store"
)

// --- Mocks ---

type mockDouban struct {
	mu             sync.Mutex
	rssByUser      map[string][]model.DoubanItem
	collByUserType map[string][]model.DoubanItem
	details        map[string]*model.DoubanItem
	detailCalls    map[string]int
	collDaysSeen   int
}

func (m *mockDouban) FetchUserRSS(_ context.Context, userID string, interestTypes []string) ([]model.DoubanItem, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	items := m.rssByUser[userID]
	if len(interestTypes) == 0 {
		return append([]model.DoubanItem(nil), items...), nil
	}
	allowed := make(map[string]bool, len(interestTypes))
	for _, t := range interestTypes {
		allowed[t] = true
	}
	var out []model.DoubanItem
	for _, it := range items {
		if allowed[it.InterestType] {
			out = append(out, it)
		}
	}
	return out, nil
}

func (m *mockDouban) FetchUserCollection(_ context.Context, userID, interestType string, maxDays int) ([]model.DoubanItem, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.collDaysSeen = maxDays
	key := userID + ":" + interestType
	return append([]model.DoubanItem(nil), m.collByUserType[key]...), nil
}

func (m *mockDouban) GetDetail(_ context.Context, doubanID string) (*model.DoubanItem, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.detailCalls == nil {
		m.detailCalls = make(map[string]int)
	}
	m.detailCalls[doubanID]++
	d, ok := m.details[doubanID]
	if !ok {
		return nil, errors.New("douban detail not found")
	}
	cp := *d
	return &cp, nil
}

type mockEmby struct {
	existingMovies map[string]bool
	missingByKey   map[string][]int
	existsCalls    atomic.Int32
	missingCalls   atomic.Int32
}

func (m *mockEmby) ExistsMovie(_ context.Context, title, year, _ string) (bool, error) {
	m.existsCalls.Add(1)
	if m.existingMovies[title+"|"+year] || m.existingMovies[title] {
		return true, nil
	}
	return false, nil
}

func (m *mockEmby) MissingEpisodes(_ context.Context, title, _, _ string, season, totalEpisodes int) ([]int, error) {
	m.missingCalls.Add(1)
	key := title + "|S" + string(rune('0'+season))
	if eps, ok := m.missingByKey[key]; ok {
		return append([]int(nil), eps...), nil
	}
	if eps, ok := m.missingByKey[title]; ok {
		return append([]int(nil), eps...), nil
	}
	// Default: all episodes missing
	if totalEpisodes <= 0 {
		return nil, nil
	}
	out := make([]int, totalEpisodes)
	for i := 0; i < totalEpisodes; i++ {
		out[i] = i + 1
	}
	return out, nil
}

type mockMTeam struct {
	mu           sync.Mutex
	resultsByKW  map[string][]model.MTeamTorrent
	defaultCands []model.MTeamTorrent
	searchErr    error
	searchCalls  []string
}

func (m *mockMTeam) Search(_ context.Context, keyword string, _ []string) ([]model.MTeamTorrent, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.searchCalls = append(m.searchCalls, keyword)
	if m.searchErr != nil {
		return nil, m.searchErr
	}
	if m.resultsByKW != nil {
		for k, v := range m.resultsByKW {
			if strings.Contains(strings.ToLower(keyword), strings.ToLower(k)) {
				return append([]model.MTeamTorrent(nil), v...), nil
			}
		}
	}
	return append([]model.MTeamTorrent(nil), m.defaultCands...), nil
}

func (m *mockMTeam) GenDownloadURL(_ context.Context, torrentIDOrURL string) (string, error) {
	return "https://mteam.local/dl/" + torrentIDOrURL + ".torrent", nil
}

func (m *mockMTeam) DownloadTorrentBytes(_ context.Context, downloadURL string) ([]byte, error) {
	return []byte("d8:announce10:http://a.b4:info" + downloadURL + "e"), nil
}

type submittedItem struct {
	Sub         model.Subscription
	Torrent     model.MTeamTorrent
	TorrentData []byte
	DownloadURL string
}

type mockDownloader struct {
	mu        sync.Mutex
	submitted []submittedItem
	failIDs   map[string]error
}

func (m *mockDownloader) SubmitTorrent(_ context.Context, sub model.Subscription, torrent model.MTeamTorrent, torrentData []byte, downloadURL string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err, ok := m.failIDs[torrent.ID]; ok {
		return err
	}
	m.submitted = append(m.submitted, submittedItem{
		Sub:         sub,
		Torrent:     torrent,
		TorrentData: torrentData,
		DownloadURL: downloadURL,
	})
	return nil
}

func newTestEnv(t *testing.T) (*config.Manager, *store.Store) {
	t.Helper()
	dir := t.TempDir()
	cfgMgr, err := config.NewManager(filepath.Join(dir, "config.yaml"))
	if err != nil {
		t.Fatalf("NewManager failed: %v", err)
	}
	st, err := store.Open(filepath.Join(dir, "velabox.db"))
	if err != nil {
		t.Fatalf("store.Open failed: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return cfgMgr, st
}

// --- Filter Tests ---

func TestParseTorrentSeasonEpisodes(t *testing.T) {
	tests := []struct {
		title      string
		smallDescr string
		wantSn     []int
		wantEps    []int
		wantPack   bool
	}{
		{
			title:      "Joy.of.Life.S02.Complete.2160p.WEB-DL.H265-LeagueWEB",
			smallDescr: "庆余年 第二季 全36集",
			wantSn:     []int{2},
			wantEps:    nil,
			wantPack:   true,
		},
		{
			title:      "The.Boys.S04E05.2160p.AMZN.WEB-DL.DDP5.1-NTb",
			smallDescr: "黑袍纠察队 第四季 第5集",
			wantSn:     []int{4},
			wantEps:    []int{5},
			wantPack:   false,
		},
		{
			title:      "Three.Body.S01E01-E06.1080p.WEB-DL",
			smallDescr: "三体 第1-6集",
			wantSn:     []int{1},
			wantEps:    []int{1, 2, 3, 4, 5, 6},
			wantPack:   false,
		},
		{
			title:      "Game.of.Thrones.S01-S03.1080p.BluRay",
			smallDescr: "权力的游戏 第1-3季合集",
			wantSn:     []int{1, 2, 3},
			wantEps:    nil,
			wantPack:   true,
		},
		{
			title:      "[Lilith-Raws] Frieren [08] [1080p][Baha]",
			smallDescr: "葬送的芙莉莲 第08话",
			wantSn:     nil,
			wantEps:    []int{8},
			wantPack:   false,
		},
	}

	for _, tc := range tests {
		got := ParseTorrentSeasonEpisodes(tc.title, tc.smallDescr)
		if !reflect.DeepEqual(got.Seasons, tc.wantSn) || !reflect.DeepEqual(got.Episodes, tc.wantEps) || got.IsSeasonPack != tc.wantPack {
			t.Errorf("ParseTorrentSeasonEpisodes(%q, %q) = %+v, want seasons=%v eps=%v pack=%v",
				tc.title, tc.smallDescr, got, tc.wantSn, tc.wantEps, tc.wantPack)
		}
	}
}

func TestMatchAndRankTorrents_MovieFiltersAndSorting(t *testing.T) {
	gb := func(n float64) int64 { return int64(n * bytesPerGB) }

	sub := model.Subscription{
		Title:         "奥本海默",
		OriginalTitle: "Oppenheimer",
		Year:          "2023",
		MediaType:     model.MediaTypeMovie,
		Resolution:    "4k",
		Quality:       "REMUX",
		IncludeRegex:  `HDR|DV`,
		ExcludeRegex:  `(?i)CAM|TS`,
		PreferFree:    true,
	}

	defaultFilter := config.FilterRule{
		MinSizeGB:  10,
		MaxSizeGB:  90,
		MinSeeders: 5,
		PreferFree: true,
	}

	candidates := []model.MTeamTorrent{
		{ID: "1", Title: "Oppenheimer.2023.2160p.UHD.BluRay.REMUX.HDR10-FGT", Size: gb(75), Seeders: 120, Discount: "NORMAL"},
		{ID: "2", Title: "Oppenheimer.2023.2160p.UHD.BluRay.REMUX.DV.HDR-Framestor", Size: gb(68), Seeders: 40, Free: true, Discount: "FREE"},
		{ID: "3", Title: "Oppenheimer.2023.2160p.UHD.BluRay.REMUX.HDR10-EPSiLON", Size: gb(70), Seeders: 30, Free: true, DoubleFree: true, Discount: "_2X_FREE"},
		// Rejected: wrong resolution (1080p)
		{ID: "4", Title: "Oppenheimer.2023.1080p.BluRay.REMUX.HDR-FGT", Size: gb(35), Seeders: 200, Free: true},
		// Rejected: wrong quality (WEB-DL)
		{ID: "5", Title: "Oppenheimer.2023.2160p.WEB-DL.HDR-NTb", Size: gb(25), Seeders: 200, Free: true},
		// Rejected: too small
		{ID: "6", Title: "Oppenheimer.2023.2160p.REMUX.HDR-Tiny", Size: gb(5), Seeders: 100, Free: true},
		// Rejected: too few seeders
		{ID: "7", Title: "Oppenheimer.2023.2160p.REMUX.HDR-Dead", Size: gb(60), Seeders: 2, Free: true},
		// Rejected: excluded regex
		{ID: "8", Title: "Oppenheimer.2023.2160p.REMUX.HDR.CAM-Bad", Size: gb(60), Seeders: 50, Free: true},
		// Rejected: missing include regex (no HDR/DV)
		{ID: "9", Title: "Oppenheimer.2023.2160p.UHD.BluRay.REMUX.SDR-Plain", Size: gb(65), Seeders: 50, Free: true},
		// Rejected: wrong title
		{ID: "10", Title: "Interstellar.2014.2160p.UHD.BluRay.REMUX.HDR-FGT", Size: gb(70), Seeders: 99, Free: true},
		// Rejected: wrong year
		{ID: "11", Title: "Oppenheimer.1980.2160p.UHD.BluRay.REMUX.HDR-Old", Size: gb(70), Seeders: 99, Free: true},
	}

	// PreferFree=true, orderBy=seeder -> _2X_FREE (3) > FREE (2) > NORMAL (1)
	ranked := MatchAndRankTorrents(sub, defaultFilter, "seeder", candidates)
	if len(ranked) != 3 {
		t.Fatalf("expected 3 matched candidates, got %d: %+v", len(ranked), ranked)
	}
	gotIDs := []string{ranked[0].ID, ranked[1].ID, ranked[2].ID}
	wantIDs := []string{"3", "2", "1"}
	if !reflect.DeepEqual(gotIDs, wantIDs) {
		t.Errorf("orderBy=seeder with preferFree: got %v, want %v", gotIDs, wantIDs)
	}

	// PreferFree=false, orderBy=seeder -> 1 (120) > 2 (40) > 3 (30)
	subNoFree := sub
	subNoFree.PreferFree = false
	filterNoFree := defaultFilter
	filterNoFree.PreferFree = false
	rankedSeeder := MatchAndRankTorrents(subNoFree, filterNoFree, "seeder", candidates)
	gotSeeder := []string{rankedSeeder[0].ID, rankedSeeder[1].ID, rankedSeeder[2].ID}
	if !reflect.DeepEqual(gotSeeder, []string{"1", "2", "3"}) {
		t.Errorf("orderBy=seeder no preferFree: got %v, want [1 2 3]", gotSeeder)
	}

	// PreferFree=false, orderBy=size -> 1 (75GB) > 3 (70GB) > 2 (68GB)
	rankedSize := MatchAndRankTorrents(subNoFree, filterNoFree, "size", candidates)
	gotSize := []string{rankedSize[0].ID, rankedSize[1].ID, rankedSize[2].ID}
	if !reflect.DeepEqual(gotSize, []string{"1", "3", "2"}) {
		t.Errorf("orderBy=size no preferFree: got %v, want [1 3 2]", gotSize)
	}

	// PreferFree=false, orderBy=free -> always free first: 3 (_2X_FREE) > 2 (FREE) > 1 (NORMAL)
	rankedFree := MatchAndRankTorrents(subNoFree, filterNoFree, "free", candidates)
	gotFree := []string{rankedFree[0].ID, rankedFree[1].ID, rankedFree[2].ID}
	if !reflect.DeepEqual(gotFree, []string{"3", "2", "1"}) {
		t.Errorf("orderBy=free: got %v, want [3 2 1]", gotFree)
	}
}

func TestMatchAndRankTorrents_TVSeasonAndEpisodes(t *testing.T) {
	sub := model.Subscription{
		Title:           "庆余年",
		OriginalTitle:   "Joy of Life",
		MediaType:       model.MediaTypeTV,
		Season:          2,
		TotalEpisodes:   36,
		MissingEpisodes: []int{5, 6},
	}

	candidates := []model.MTeamTorrent{
		// Wrong season S01 -> MUST REJECT
		{ID: "s1", Title: "Joy.of.Life.S01.Complete.2160p.WEB-DL", SmallDescr: "庆余年 第一季 全46集", Seeders: 100},
		// Wrong season S03 -> MUST REJECT
		{ID: "s3", Title: "Joy.of.Life.S03E05.2160p.WEB-DL", SmallDescr: "庆余年 第三季 第5集", Seeders: 100},
		// Wrong episode E01 (not in missing [5, 6]) -> MUST REJECT
		{ID: "e1", Title: "Joy.of.Life.S02E01.2160p.WEB-DL", SmallDescr: "庆余年 第二季 第1集", Seeders: 90},
		// Matching missing episode E05 -> ACCEPT
		{ID: "e5", Title: "Joy.of.Life.S02E05.2160p.WEB-DL", SmallDescr: "庆余年 第二季 第5集", Seeders: 50, Free: true},
		// Matching full season S02 pack -> ACCEPT
		{ID: "pack", Title: "Joy.of.Life.S02.Complete.2160p.WEB-DL", SmallDescr: "庆余年 第二季 全36集", Seeders: 80, Free: true},
		// Matching multi-season pack S01-S02 -> ACCEPT
		{ID: "multi", Title: "Joy.of.Life.S01-S02.2160p.WEB-DL", SmallDescr: "庆余年 第1-2季", Seeders: 30},
	}

	matched := MatchAndRankTorrents(sub, config.FilterRule{PreferFree: true}, "seeder", candidates)
	gotIDs := make([]string, len(matched))
	for i, m := range matched {
		gotIDs[i] = m.ID
	}
	wantIDs := []string{"pack", "e5", "multi"}
	if !reflect.DeepEqual(gotIDs, wantIDs) {
		t.Errorf("TV match got %v, want %v", gotIDs, wantIDs)
	}
}

// --- Service Tests ---

func TestService_AddListDelete(t *testing.T) {
	cfgMgr, st := newTestEnv(t)
	svc := NewService(cfgMgr, st, nil, nil, nil, nil)

	tvSub := &model.Subscription{
		Title:         "三体",
		Year:          "2023",
		MediaType:     model.MediaTypeTV,
		Season:        1,
		StartEpisode:  3,
		TotalEpisodes: 6,
	}
	id, err := svc.AddOrUpdate(tvSub)
	if err != nil {
		t.Fatalf("AddOrUpdate failed: %v", err)
	}
	if id <= 0 {
		t.Fatalf("expected positive id, got %d", id)
	}

	got, err := svc.Get(id)
	if err != nil {
		t.Fatalf("Get failed: %v", err)
	}
	if !reflect.DeepEqual(got.MissingEpisodes, []int{3, 4, 5, 6}) {
		t.Errorf("expected initialized MissingEpisodes [3 4 5 6], got %v", got.MissingEpisodes)
	}
	if got.State != "active" {
		t.Errorf("expected active state, got %q", got.State)
	}

	list, err := svc.List("active")
	if err != nil || len(list) != 1 {
		t.Fatalf("List(active) = %v, %v; want 1 item", list, err)
	}

	if err := svc.Delete(id); err != nil {
		t.Fatalf("Delete failed: %v", err)
	}
	listAfter, err := svc.List("")
	if err != nil || len(listAfter) != 0 {
		t.Fatalf("expected 0 items after delete, got %d (err=%v)", len(listAfter), err)
	}
}

func TestService_SyncDouban_RSS_EmbySkip_Dedup_AutoSearch(t *testing.T) {
	cfgMgr, st := newTestEnv(t)
	cfg := cfgMgr.Get()
	cfg.Douban.Enabled = true
	cfg.Douban.Users = []string{"user1"}
	cfg.Douban.Types = []string{"wish", "do"}
	cfg.Douban.SyncMode = "rss"
	cfg.Douban.AutoSubscribe = true
	cfg.Douban.AutoSearch = true
	if err := cfgMgr.Update(cfg); err != nil {
		t.Fatalf("Update config failed: %v", err)
	}

	db := &mockDouban{
		rssByUser: map[string][]model.DoubanItem{
			"user1": {
				{DoubanID: "1001", Title: "已有电影", UserID: "user1", InterestType: "wish"},
				{DoubanID: "1002", Title: "奥本海默", UserID: "user1", InterestType: "wish"},
				{DoubanID: "1003", Title: "庆余年 第二季", UserID: "user1", InterestType: "do"},
			},
			"user2": {
				// Duplicate DoubanID marked by another user should not duplicate subscription
				{DoubanID: "1003", Title: "庆余年 第二季", UserID: "user2", InterestType: "wish"},
			},
		},
		details: map[string]*model.DoubanItem{
			"1001": {DoubanID: "1001", Title: "已有电影", Year: "2022", MediaType: model.MediaTypeMovie},
			"1002": {DoubanID: "1002", Title: "奥本海默", OriginalTitle: "Oppenheimer", Year: "2023", MediaType: model.MediaTypeMovie, IMDbID: "tt15398776"},
			"1003": {DoubanID: "1003", Title: "庆余年", OriginalTitle: "Joy of Life", Year: "2024", MediaType: model.MediaTypeTV, Season: 2, EpisodesCount: 10},
		},
	}

	emby := &mockEmby{
		existingMovies: map[string]bool{"已有电影|2022": true},
		// 庆余年 S02 already has E01-E08 in Emby, missing E09 & E10
		missingByKey: map[string][]int{"庆余年": {9, 10}},
	}

	mt := &mockMTeam{
		resultsByKW: map[string][]model.MTeamTorrent{
			"奥本海默": {
				{ID: "mt-opp", Title: "Oppenheimer.2023.2160p.UHD.BluRay.REMUX-FGT", SmallDescr: "奥本海默", Seeders: 80, Free: true},
			},
			"庆余年": {
				{ID: "mt-ep9", Title: "Joy.of.Life.S02E09.2160p.WEB-DL", SmallDescr: "庆余年 第二季 第9集", Seeders: 50, Free: true},
				{ID: "mt-ep10", Title: "Joy.of.Life.S02E10.2160p.WEB-DL", SmallDescr: "庆余年 第二季 第10集", Seeders: 45, Free: true},
			},
		},
	}
	dl := &mockDownloader{}

	svc := NewService(cfgMgr, st, db, emby, mt, dl)
	ctx := context.Background()

	// First sync run
	res1, err := svc.SyncDouban(ctx)
	if err != nil {
		t.Fatalf("SyncDouban run 1 failed: %v", err)
	}
	if res1.Fetched != 3 || res1.SkippedEmby != 1 || res1.Subscribed != 2 || res1.Searched != 2 || res1.Downloaded != 3 {
		t.Fatalf("unexpected run 1 stats: %+v", res1)
	}
	if len(dl.submitted) != 3 {
		t.Fatalf("expected 3 submitted torrents (1 movie + 2 missing episodes), got %d", len(dl.submitted))
	}

	// Verify both subscriptions exist and are marked completed after downloading all missing content
	subs, err := svc.List("")
	if err != nil {
		t.Fatalf("List failed: %v", err)
	}
	if len(subs) != 2 {
		t.Fatalf("expected 2 subscriptions, got %d", len(subs))
	}
	for _, sub := range subs {
		if sub.State != "completed" {
			t.Errorf("expected subscription %q to be completed, got %q (missing=%v)", sub.Title, sub.State, sub.MissingEpisodes)
		}
	}

	// Second sync run: everything should be skipped via IsDoubanItemSynced without calling GetDetail again
	callsBefore := db.detailCalls["1002"]
	res2, err := svc.SyncDouban(ctx)
	if err != nil {
		t.Fatalf("SyncDouban run 2 failed: %v", err)
	}
	if res2.Fetched != 3 || res2.SkippedSynced != 3 || res2.Subscribed != 0 || res2.Searched != 0 {
		t.Fatalf("unexpected run 2 stats (expected all skipped): %+v", res2)
	}
	if db.detailCalls["1002"] != callsBefore {
		t.Errorf("expected no redundant GetDetail call for already-synced item")
	}

	// Add user2 who also marked DoubanID 1003 -> should NOT duplicate subscription or re-trigger auto-search
	cfg = cfgMgr.Get()
	cfg.Douban.Users = []string{"user1", "user2"}
	if err := cfgMgr.Update(cfg); err != nil {
		t.Fatalf("Update config failed: %v", err)
	}
	res3, err := svc.SyncDouban(ctx)
	if err != nil {
		t.Fatalf("SyncDouban run 3 failed: %v", err)
	}
	if res3.Subscribed != 0 || res3.Searched != 0 {
		t.Errorf("expected no duplicate subscription/search for user2's existing douban item: %+v", res3)
	}
	subsAfter, _ := svc.List("")
	if len(subsAfter) != 2 {
		t.Errorf("expected still 2 unique subscriptions, got %d", len(subsAfter))
	}
}

func TestService_SyncDouban_FullMode(t *testing.T) {
	cfgMgr, st := newTestEnv(t)
	cfg := cfgMgr.Get()
	cfg.Douban.Users = []string{"u99"}
	cfg.Douban.Types = []string{"wish", "collect"}
	cfg.Douban.SyncMode = "full"
	cfg.Douban.Days = 14
	cfg.Douban.AutoSubscribe = true
	cfg.Douban.AutoSearch = false
	if err := cfgMgr.Update(cfg); err != nil {
		t.Fatalf("Update config failed: %v", err)
	}

	db := &mockDouban{
		collByUserType: map[string][]model.DoubanItem{
			"u99:wish":    {{DoubanID: "2001", Title: "沙丘2", UserID: "u99", InterestType: "wish"}},
			"u99:collect": {{DoubanID: "2002", Title: "葬送的芙莉莲", UserID: "u99", InterestType: "collect"}},
		},
		details: map[string]*model.DoubanItem{
			"2001": {DoubanID: "2001", Title: "沙丘2", Year: "2024", MediaType: model.MediaTypeMovie},
			"2002": {DoubanID: "2002", Title: "葬送的芙莉莲", Year: "2023", MediaType: model.MediaTypeAnime, Season: 1, EpisodesCount: 28},
		},
	}

	svc := NewService(cfgMgr, st, db, nil, nil, nil)
	res, err := svc.SyncDouban(context.Background())
	if err != nil {
		t.Fatalf("SyncDouban full mode failed: %v", err)
	}
	if db.collDaysSeen != 14 {
		t.Errorf("expected maxDays=14 passed to FetchUserCollection, got %d", db.collDaysSeen)
	}
	if res.Fetched != 2 || res.Subscribed != 2 || res.Searched != 0 {
		t.Fatalf("unexpected full mode result: %+v", res)
	}
	subs, _ := svc.List("active")
	if len(subs) != 2 {
		t.Fatalf("expected 2 active subscriptions, got %d", len(subs))
	}
}

func TestService_SearchSubscription_EmbyCompletesSubscription(t *testing.T) {
	cfgMgr, st := newTestEnv(t)
	emby := &mockEmby{
		existingMovies: map[string]bool{"沙丘2|2024": true},
		missingByKey:   map[string][]int{"三体": {}}, // 0 missing episodes -> complete!
	}
	mt := &mockMTeam{}
	dl := &mockDownloader{}
	svc := NewService(cfgMgr, st, nil, emby, mt, dl)

	movID, _ := svc.AddOrUpdate(&model.Subscription{Title: "沙丘2", Year: "2024", MediaType: model.MediaTypeMovie})
	tvID, _ := svc.AddOrUpdate(&model.Subscription{Title: "三体", Year: "2023", MediaType: model.MediaTypeTV, Season: 1, TotalEpisodes: 30})

	rMov, err := svc.SearchSubscription(context.Background(), movID)
	if err != nil {
		t.Fatalf("SearchSubscription movie failed: %v", err)
	}
	if rMov.Status != "completed" {
		t.Errorf("expected movie status=completed, got %+v", rMov)
	}
	gotMov, _ := svc.Get(movID)
	if gotMov.State != "completed" {
		t.Errorf("expected persisted movie state=completed, got %q", gotMov.State)
	}

	rTV, err := svc.SearchSubscription(context.Background(), tvID)
	if err != nil {
		t.Fatalf("SearchSubscription tv failed: %v", err)
	}
	if rTV.Status != "completed" {
		t.Errorf("expected tv status=completed, got %+v", rTV)
	}
	gotTV, _ := svc.Get(tvID)
	if gotTV.State != "completed" || len(gotTV.MissingEpisodes) != 0 {
		t.Errorf("expected persisted tv completed with 0 missing, got state=%q missing=%v", gotTV.State, gotTV.MissingEpisodes)
	}
	if len(mt.searchCalls) != 0 || len(dl.submitted) != 0 {
		t.Errorf("expected zero M-Team/Downloader calls when Emby already has content")
	}
}

func TestService_SearchSubscription_TVPackAndSingleEpisodes(t *testing.T) {
	t.Run("FullSeasonPackForMultipleMissing", func(t *testing.T) {
		cfgMgr, st := newTestEnv(t)
		mt := &mockMTeam{
			defaultCands: []model.MTeamTorrent{
				{ID: "ep1", Title: "The.Boys.S04E01.2160p.WEB-DL", Seeders: 100, Free: true},
				{ID: "pack", Title: "The.Boys.S04.Complete.2160p.WEB-DL", Seeders: 80, Free: true},
			},
		}
		dl := &mockDownloader{}
		svc := NewService(cfgMgr, st, nil, nil, mt, dl)

		subID, _ := svc.AddOrUpdate(&model.Subscription{
			Title:         "黑袍纠察队",
			OriginalTitle: "The Boys",
			MediaType:     model.MediaTypeTV,
			Season:        4,
			TotalEpisodes: 8,
		})

		res, err := svc.SearchSubscription(context.Background(), subID)
		if err != nil {
			t.Fatalf("SearchSubscription failed: %v", err)
		}
		if res.Status != "downloaded" || res.Downloaded != 1 {
			t.Fatalf("expected 1 pack download, got %+v", res)
		}
		if len(dl.submitted) != 1 || dl.submitted[0].Torrent.ID != "pack" {
			t.Errorf("expected full season pack downloaded, got %+v", dl.submitted)
		}
		got, _ := svc.Get(subID)
		if got.State != "completed" || len(got.MissingEpisodes) != 0 {
			t.Errorf("expected completed subscription after season pack, got state=%q missing=%v", got.State, got.MissingEpisodes)
		}
	})

	t.Run("PartialSingleEpisodesGreedyDedup", func(t *testing.T) {
		cfgMgr, st := newTestEnv(t)
		mt := &mockMTeam{
			defaultCands: []model.MTeamTorrent{
				{ID: "e5-normal", Title: "Three.Body.S01E05.1080p.WEB-DL", SmallDescr: "三体", Seeders: 90, Discount: "NORMAL"},
				{ID: "e5-free", Title: "Three.Body.S01E05.1080p.WEB-DL", SmallDescr: "三体", Seeders: 40, Free: true, Discount: "FREE"},
				{ID: "e6-free", Title: "Three.Body.S01E06.1080p.WEB-DL", SmallDescr: "三体", Seeders: 30, Free: true, Discount: "FREE"},
				{ID: "e1-owned", Title: "Three.Body.S01E01.1080p.WEB-DL", SmallDescr: "三体", Seeders: 100, Free: true},
			},
		}
		dl := &mockDownloader{}
		svc := NewService(cfgMgr, st, nil, nil, mt, dl)

		subID, _ := svc.AddOrUpdate(&model.Subscription{
			Title:           "三体",
			OriginalTitle:   "Three Body",
			MediaType:       model.MediaTypeTV,
			Season:          1,
			TotalEpisodes:   10,
			MissingEpisodes: []int{5, 6, 7},
			PreferFree:      true,
		})

		res, err := svc.SearchSubscription(context.Background(), subID)
		if err != nil {
			t.Fatalf("SearchSubscription failed: %v", err)
		}
		if res.Downloaded != 2 {
			t.Fatalf("expected 2 episodes downloaded (E05 free + E06 free), got %+v", res)
		}
		if dl.submitted[0].Torrent.ID != "e5-free" || dl.submitted[1].Torrent.ID != "e6-free" {
			t.Errorf("expected [e5-free, e6-free], got [%s, %s]", dl.submitted[0].Torrent.ID, dl.submitted[1].Torrent.ID)
		}
		got, _ := svc.Get(subID)
		if got.State != "active" || !reflect.DeepEqual(got.MissingEpisodes, []int{7}) {
			t.Errorf("expected state=active missing=[7], got state=%q missing=%v", got.State, got.MissingEpisodes)
		}
		if got.LastSearchedAt.IsZero() {
			t.Errorf("expected LastSearchedAt updated")
		}
	})

	t.Run("SingleMissingPrefersSingleEpOverPack", func(t *testing.T) {
		cfgMgr, st := newTestEnv(t)
		mt := &mockMTeam{
			defaultCands: []model.MTeamTorrent{
				{ID: "pack", Title: "Three.Body.S01.Complete.2160p.WEB-DL", SmallDescr: "三体 全10集", Seeders: 150, Free: true},
				{ID: "ep10", Title: "Three.Body.S01E10.2160p.WEB-DL", SmallDescr: "三体 第10集", Seeders: 50, Free: true},
			},
		}
		dl := &mockDownloader{}
		svc := NewService(cfgMgr, st, nil, nil, mt, dl)

		subID, _ := svc.AddOrUpdate(&model.Subscription{
			Title:           "三体",
			OriginalTitle:   "Three Body",
			MediaType:       model.MediaTypeTV,
			Season:          1,
			TotalEpisodes:   10,
			MissingEpisodes: []int{10},
		})

		res, err := svc.SearchSubscription(context.Background(), subID)
		if err != nil {
			t.Fatalf("SearchSubscription failed: %v", err)
		}
		if res.Downloaded != 1 || dl.submitted[0].Torrent.ID != "ep10" {
			t.Fatalf("expected single episode ep10 instead of full pack, got %+v", dl.submitted)
		}
		got, _ := svc.Get(subID)
		if got.State != "completed" {
			t.Errorf("expected completed after final episode downloaded, got %q", got.State)
		}
	})
}

func TestService_SearchAllActive(t *testing.T) {
	cfgMgr, st := newTestEnv(t)
	mt := &mockMTeam{
		resultsByKW: map[string][]model.MTeamTorrent{
			"电影A": {{ID: "tA", Title: "电影A.2024.1080p.WEB-DL", Seeders: 20, Free: true}},
		},
	}
	dl := &mockDownloader{}
	svc := NewService(cfgMgr, st, nil, nil, mt, dl)

	_, _ = svc.AddOrUpdate(&model.Subscription{Title: "电影A", Year: "2024", MediaType: model.MediaTypeMovie, State: "active"})
	_, _ = svc.AddOrUpdate(&model.Subscription{Title: "电影B", Year: "2024", MediaType: model.MediaTypeMovie, State: "active"})
	_, _ = svc.AddOrUpdate(&model.Subscription{Title: "已完成电影", Year: "2024", MediaType: model.MediaTypeMovie, State: "completed"})
	_, _ = svc.AddOrUpdate(&model.Subscription{Title: "已暂停电影", Year: "2024", MediaType: model.MediaTypeMovie, State: "paused"})

	results, err := svc.SearchAllActive(context.Background())
	if err != nil {
		t.Fatalf("SearchAllActive failed: %v", err)
	}
	if len(results) != 2 {
		t.Fatalf("expected 2 active subscriptions searched, got %d: %+v", len(results), results)
	}

	statusByTitle := make(map[string]string)
	for _, r := range results {
		statusByTitle[r.Title] = r.Status
	}
	if statusByTitle["电影A"] != "downloaded" || statusByTitle["电影B"] != "no_match" {
		t.Errorf("unexpected SearchAllActive statuses: %+v", statusByTitle)
	}
}

func TestMatchAndRankTorrents_IMDbAndTeams(t *testing.T) {
	sub := model.Subscription{
		Title:     "沙丘2",
		Year:      "2024",
		MediaType: model.MediaTypeMovie,
		IMDbID:    "tt15239678",
	}
	filter := config.FilterRule{
		Teams: []string{"FRDS", "CHD"},
	}
	cands := []model.MTeamTorrent{
		// Matches by IMDb even though title is English, and team matches FRDS
		{ID: "ok", Title: "Dune.Part.Two.2024.2160p.BluRay-FRDS", IMDbID: "tt15239678", Seeders: 50},
		// Rejected: explicit IMDb mismatch
		{ID: "bad-imdb", Title: "Dune.2021.2160p.BluRay-FRDS", IMDbID: "tt1160419", Seeders: 90},
		// Rejected: team not in allow-list
		{ID: "bad-team", Title: "Dune.Part.Two.2024.2160p.BluRay-OtherGrp", IMDbID: "tt15239678", Seeders: 80},
	}

	got := MatchAndRankTorrents(sub, filter, "seeder", cands)
	if len(got) != 1 || got[0].ID != "ok" {
		t.Fatalf("expected only [ok], got %+v", got)
	}
}

func TestService_SearchSubscription_FallbackOnSubmitError(t *testing.T) {
	cfgMgr, st := newTestEnv(t)
	mt := &mockMTeam{
		defaultCands: []model.MTeamTorrent{
			{ID: "first", Title: "Oppenheimer.2023.2160p.REMUX-A", Seeders: 100, Free: true},
			{ID: "second", Title: "Oppenheimer.2023.2160p.REMUX-B", Seeders: 50, Free: true},
		},
	}
	dl := &mockDownloader{
		failIDs: map[string]error{"first": errors.New("qb temporary error")},
	}
	svc := NewService(cfgMgr, st, nil, nil, mt, dl)

	id, _ := svc.AddOrUpdate(&model.Subscription{
		Title:         "奥本海默",
		OriginalTitle: "Oppenheimer",
		Year:          "2023",
		MediaType:     model.MediaTypeMovie,
	})

	res, err := svc.SearchSubscription(context.Background(), id)
	if err != nil {
		t.Fatalf("expected fallback to succeed, got error: %v", err)
	}
	if res.Status != "downloaded" || res.Downloaded != 1 {
		t.Fatalf("unexpected result: %+v", res)
	}
	if len(dl.submitted) != 1 || dl.submitted[0].Torrent.ID != "second" {
		t.Fatalf("expected fallback to submit second candidate, got %+v", dl.submitted)
	}
}

func TestSubscriptionUnavailableAndHistoryLifecycle(t *testing.T) {
	cfgMgr, st := newTestEnv(t)
	mt := &mockMTeam{
		resultsByKW: map[string][]model.MTeamTorrent{
			"无资源影片": {},
			"奥本海默": {
				{ID: "mt-999", Title: "Oppenheimer.2023.2160p.BluRay.REMUX", Size: 65 << 30, Seeders: 80, Free: true, Discount: "FREE"},
			},
		},
	}
	dl := &mockDownloader{}
	svc := NewService(cfgMgr, st, &mockDouban{}, &mockEmby{}, mt, dl)

	noResID, err := svc.AddOrUpdate(&model.Subscription{
		Title:     "无资源影片",
		Year:      "2026",
		MediaType: model.MediaTypeMovie,
		State:     "active",
	})
	if err != nil {
		t.Fatalf("AddOrUpdate noRes: %v", err)
	}
	hitID, err := svc.AddOrUpdate(&model.Subscription{
		Title:         "奥本海默",
		OriginalTitle: "Oppenheimer",
		Year:          "2023",
		MediaType:     model.MediaTypeMovie,
		State:         "active",
	})
	if err != nil {
		t.Fatalf("AddOrUpdate hit: %v", err)
	}

	// Search 1: no resources found
	sr1, err := svc.SearchSubscription(context.Background(), noResID)
	if err != nil || sr1.Status != "no_match" {
		t.Fatalf("expected no_match for unavailable movie, got res=%+v err=%v", sr1, err)
	}
	unavail, err := svc.ListUnavailable()
	if err != nil {
		t.Fatalf("ListUnavailable: %v", err)
	}
	if unavail.NoResourceCount != 1 || unavail.UnsearchedCount != 1 || len(unavail.Items) != 2 {
		t.Fatalf("unexpected unavailable summary: %+v", unavail)
	}
	if unavail.Items[0].ID != noResID || unavail.Items[0].LastSearchStatus != "no_resource" || unavail.Items[0].LastSearchMessage == "" {
		t.Fatalf("expected no_resource item first with reason, got %+v", unavail.Items[0])
	}

	// Search 2: matched & downloaded -> creates subscription_downloads record
	sr2, err := svc.SearchSubscription(context.Background(), hitID)
	if err != nil || sr2.Status != "downloaded" {
		t.Fatalf("expected downloaded for matched movie, got res=%+v err=%v", sr2, err)
	}
	hist, err := svc.ListHistory("all", "", 50)
	if err != nil || len(hist) != 1 {
		t.Fatalf("expected 1 subscription download history record, got len=%d err=%v", len(hist), err)
	}
	if hist[0].Title != "奥本海默" || hist[0].TorrentID != "mt-999" || hist[0].Status != "downloading" {
		t.Fatalf("unexpected history record: %+v", hist[0])
	}

	// Resubscribe from history reactivates subscription
	resub, err := svc.ResubscribeFromHistory(hist[0].ID)
	if err != nil || resub.State != "active" {
		t.Fatalf("ResubscribeFromHistory failed: sub=%+v err=%v", resub, err)
	}
}

func TestService_SyncDouban_RSSDaysCutoff(t *testing.T) {
	cfgMgr, st := newTestEnv(t)
	cfg := cfgMgr.Get()
	cfg.Douban.Enabled = true
	cfg.Douban.Users = []string{"u1"}
	cfg.Douban.Types = []string{"wish"}
	cfg.Douban.SyncMode = "rss"
	cfg.Douban.Days = 7
	cfg.Douban.AutoSubscribe = true
	cfg.Douban.AutoSearch = false
	if err := cfgMgr.Update(cfg); err != nil {
		t.Fatalf("Update config failed: %v", err)
	}

	now := time.Now()
	db := &mockDouban{
		rssByUser: map[string][]model.DoubanItem{
			"u1": {
				{DoubanID: "3001", Title: "近期电影", UserID: "u1", InterestType: "wish", MarkedAt: now.AddDate(0, 0, -2)},
				{DoubanID: "3002", Title: "很久以前", UserID: "u1", InterestType: "wish", MarkedAt: now.AddDate(0, 0, -30)},
				{DoubanID: "3003", Title: "无时间电影", UserID: "u1", InterestType: "wish"},
			},
		},
		details: map[string]*model.DoubanItem{
			"3001": {DoubanID: "3001", Title: "近期电影", Year: "2024", MediaType: model.MediaTypeMovie},
			"3002": {DoubanID: "3002", Title: "很久以前", Year: "2020", MediaType: model.MediaTypeMovie},
			"3003": {DoubanID: "3003", Title: "无时间电影", Year: "2025", MediaType: model.MediaTypeMovie},
		},
	}

	svc := NewService(cfgMgr, st, db, nil, nil, nil)
	res, err := svc.SyncDouban(context.Background())
	if err != nil {
		t.Fatalf("SyncDouban failed: %v", err)
	}
	if res.Fetched != 2 || res.Subscribed != 2 {
		t.Fatalf("expected 2 items (old 30d item filtered out by Days=7), got %+v", res)
	}
	if db.detailCalls["3002"] != 0 {
		t.Errorf("expected no GetDetail call for expired RSS item 3002")
	}
}

func TestService_SearchSubscription_EmbyDoesNotRestoreInFlightEpisodes(t *testing.T) {
	cfgMgr, st := newTestEnv(t)
	// Emby still reports [5, 6, 7] missing because E05 and E06 are still downloading in qBittorrent.
	emby := &mockEmby{
		missingByKey: map[string][]int{"三体": {5, 6, 7}},
	}
	mt := &mockMTeam{
		defaultCands: []model.MTeamTorrent{
			{ID: "ep5", Title: "Three.Body.S01E05.1080p.WEB-DL", SmallDescr: "三体", Seeders: 80, Free: true},
			{ID: "ep6", Title: "Three.Body.S01E06.1080p.WEB-DL", SmallDescr: "三体", Seeders: 70, Free: true},
		},
	}
	dl := &mockDownloader{}
	svc := NewService(cfgMgr, st, nil, emby, mt, dl)

	subID, err := svc.AddOrUpdate(&model.Subscription{
		Title:           "三体",
		OriginalTitle:   "Three Body",
		MediaType:       model.MediaTypeTV,
		Season:          1,
		TotalEpisodes:   10,
		MissingEpisodes: []int{5, 6, 7},
	})
	if err != nil {
		t.Fatalf("AddOrUpdate: %v", err)
	}

	// Run 1: downloads E05 & E06 -> sub.MissingEpisodes becomes [7]
	r1, err := svc.SearchSubscription(context.Background(), subID)
	if err != nil || r1.Downloaded != 2 {
		t.Fatalf("run 1 expected 2 downloads, got res=%+v err=%v", r1, err)
	}
	subAfter1, _ := svc.Get(subID)
	if !reflect.DeepEqual(subAfter1.MissingEpisodes, []int{7}) {
		t.Fatalf("after run 1 missing=%v, want [7]", subAfter1.MissingEpisodes)
	}

	// Run 2: Emby still reports [5, 6, 7] missing, M-Team still returns ep5 & ep6.
	// Must NOT restore 5/6 into MissingEpisodes and must NOT re-download ep5/ep6!
	r2, err := svc.SearchSubscription(context.Background(), subID)
	if err != nil {
		t.Fatalf("run 2 failed: %v", err)
	}
	if r2.Downloaded != 0 || len(dl.submitted) != 2 {
		t.Fatalf("run 2 must not re-download in-flight episodes: r2=%+v submitted=%d", r2, len(dl.submitted))
	}
	subAfter2, _ := svc.Get(subID)
	if !reflect.DeepEqual(subAfter2.MissingEpisodes, []int{7}) {
		t.Fatalf("after run 2 missing=%v, want [7] (must not restore 5/6)", subAfter2.MissingEpisodes)
	}

	// Also verify: if Emby reports [1..7] missing while sub tracks [6, 7] and ep6 is already downloading in subscription_downloads,
	// only ep7 should remain missing and get downloaded.
	subID2, _ := svc.AddOrUpdate(&model.Subscription{
		Title:           "三体",
		OriginalTitle:   "Three Body",
		MediaType:       model.MediaTypeTV,
		Season:          1,
		TotalEpisodes:   10,
		MissingEpisodes: []int{6, 7},
	})
	_, _ = st.AddSubscriptionDownload(&model.SubscriptionDownload{
		SubscriptionID: subID2,
		Title:          "三体",
		MediaType:      model.MediaTypeTV,
		Season:         1,
		Episodes:       "S01E06",
		TorrentID:      "ep6-inflight",
		TorrentTitle:   "Three.Body.S01E06.1080p.WEB-DL",
		Status:         "downloading",
	})
	mt.defaultCands = []model.MTeamTorrent{
		{ID: "ep6-inflight", Title: "Three.Body.S01E06.1080p.WEB-DL", SmallDescr: "三体", Seeders: 70, Free: true},
		{ID: "ep7", Title: "Three.Body.S01E07.1080p.WEB-DL", SmallDescr: "三体", Seeders: 60, Free: true},
	}
	r3, err := svc.SearchSubscription(context.Background(), subID2)
	if err != nil || r3.Downloaded != 1 {
		t.Fatalf("expected only ep7 downloaded, got r3=%+v err=%v", r3, err)
	}
	if dl.submitted[len(dl.submitted)-1].Torrent.ID != "ep7" {
		t.Fatalf("expected ep7 submitted, got %s", dl.submitted[len(dl.submitted)-1].Torrent.ID)
	}
}

func TestService_SearchSubscription_OngoingSeriesNoRedownloadLoop(t *testing.T) {
	cfgMgr, st := newTestEnv(t)
	mt := &mockMTeam{
		defaultCands: []model.MTeamTorrent{
			{ID: "ongoing-ep1", Title: "Frieren.S01E01.1080p.WEB-DL", SmallDescr: "葬送的芙莉莲 第1集", Seeders: 80, Free: true},
		},
	}
	dl := &mockDownloader{}
	svc := NewService(cfgMgr, st, nil, nil, mt, dl)

	subID, err := svc.AddOrUpdate(&model.Subscription{
		Title:         "葬送的芙莉莲",
		OriginalTitle: "Frieren",
		MediaType:     model.MediaTypeAnime,
		Season:        1,
		TotalEpisodes: 0, // Ongoing series!
	})
	if err != nil {
		t.Fatalf("AddOrUpdate: %v", err)
	}

	// Run 1: pushes ongoing-ep1, subscription remains active
	r1, err := svc.SearchSubscription(context.Background(), subID)
	if err != nil || r1.Downloaded != 1 || r1.Status != "downloaded" {
		t.Fatalf("run 1 expected 1 download, got r1=%+v err=%v", r1, err)
	}
	sub1, _ := svc.Get(subID)
	if sub1.State != "active" {
		t.Fatalf("ongoing series should stay active, got %q", sub1.State)
	}

	// Run 2: same torrent returned -> must NOT re-download; should set helpful LastSearchMessage
	r2, err := svc.SearchSubscription(context.Background(), subID)
	if err != nil {
		t.Fatalf("run 2 failed: %v", err)
	}
	if r2.Downloaded != 0 || r2.Status != "skipped" || len(dl.submitted) != 1 {
		t.Fatalf("run 2 must skip already-submitted torrent: r2=%+v submitted=%d", r2, len(dl.submitted))
	}
	sub2, _ := svc.Get(subID)
	if sub2.LastSearchMessage == "" || !strings.Contains(sub2.LastSearchMessage, "已推送") {
		t.Fatalf("expected helpful LastSearchMessage for already-pushed ongoing torrent, got %q", sub2.LastSearchMessage)
	}

	// Run 3: a new episode S01E02 appears alongside another group's S01E01 -> downloads S01E02 only
	mt.defaultCands = []model.MTeamTorrent{
		{ID: "ongoing-ep1", Title: "Frieren.S01E01.1080p.WEB-DL", SmallDescr: "葬送的芙莉莲 第1集", Seeders: 100, Free: true},
		{ID: "ongoing-ep1-alt", Title: "Frieren.S01E01.1080p.WEB-DL-Alt", SmallDescr: "葬送的芙莉莲 第1集", Seeders: 90, Free: true},
		{ID: "ongoing-ep2", Title: "Frieren.S01E02.1080p.WEB-DL", SmallDescr: "葬送的芙莉莲 第2集", Seeders: 60, Free: true},
	}
	r3, err := svc.SearchSubscription(context.Background(), subID)
	if err != nil || r3.Downloaded != 1 {
		t.Fatalf("run 3 expected 1 download (ep2), got r3=%+v err=%v", r3, err)
	}
	if dl.submitted[1].Torrent.ID != "ongoing-ep2" {
		t.Fatalf("expected ongoing-ep2 submitted, got %s", dl.submitted[1].Torrent.ID)
	}
}

func TestService_SearchCandidates_FallbackKeywordsAndSeason1RejectsMovie(t *testing.T) {
	t.Run("FallbackKeywordWhenFirstKeywordFailsFilter", func(t *testing.T) {
		cfgMgr, st := newTestEnv(t)
		mt := &mockMTeam{
			resultsByKW: map[string][]model.MTeamTorrent{
				"庆余年 S02": {
					// Does NOT satisfy 4k resolution filter!
					{ID: "lowres", Title: "Joy.of.Life.S02E05.720p.WEB-DL", SmallDescr: "庆余年 第二季 第5集", Seeders: 50, Free: true},
				},
				"Joy of Life S02": {
					// Duplicate ID from first query + matching 4k torrent
					{ID: "lowres", Title: "Joy.of.Life.S02E05.720p.WEB-DL", SmallDescr: "庆余年 第二季 第5集", Seeders: 50, Free: true},
					{ID: "uhd-ep5", Title: "Joy.of.Life.S02E05.2160p.WEB-DL", SmallDescr: "庆余年 第二季 第5集", Seeders: 40, Free: true},
				},
			},
		}
		dl := &mockDownloader{}
		svc := NewService(cfgMgr, st, nil, nil, mt, dl)

		subID, _ := svc.AddOrUpdate(&model.Subscription{
			Title:           "庆余年",
			OriginalTitle:   "Joy of Life",
			MediaType:       model.MediaTypeTV,
			Season:          2,
			TotalEpisodes:   36,
			MissingEpisodes: []int{5},
			Resolution:      "4k",
		})

		res, err := svc.SearchSubscription(context.Background(), subID)
		if err != nil || res.Status != "downloaded" || res.Downloaded != 1 {
			t.Fatalf("expected fallback keyword to find 4k match, got res=%+v err=%v calls=%v", res, err, mt.searchCalls)
		}
		if dl.submitted[0].Torrent.ID != "uhd-ep5" {
			t.Fatalf("expected uhd-ep5 submitted, got %+v", dl.submitted)
		}
		if res.Candidates != 2 {
			t.Fatalf("expected deduplicated candidates=2, got %d", res.Candidates)
		}
	})

	t.Run("Season1TVRejectsNonEpisodicMovieTorrent", func(t *testing.T) {
		cfgMgr, st := newTestEnv(t)
		mt := &mockMTeam{
			defaultCands: []model.MTeamTorrent{
				// Movie torrent with same title, NO season/episode/pack indicator
				{ID: "movie-only", Title: "Three.Body.2023.2160p.BluRay.REMUX", SmallDescr: "三体 电影版", Seeders: 120, Free: true},
			},
		}
		dl := &mockDownloader{}
		svc := NewService(cfgMgr, st, nil, nil, mt, dl)

		subID, _ := svc.AddOrUpdate(&model.Subscription{
			Title:         "三体",
			OriginalTitle: "Three Body",
			MediaType:     model.MediaTypeTV,
			Season:        1,
			TotalEpisodes: 30,
		})

		res, err := svc.SearchSubscription(context.Background(), subID)
		if err != nil {
			t.Fatalf("SearchSubscription failed: %v", err)
		}
		if res.Status != "no_match" || res.Downloaded != 0 || len(dl.submitted) != 0 {
			t.Fatalf("Season 1 TV must reject non-episodic movie torrent, got res=%+v submitted=%d", res, len(dl.submitted))
		}
		sub, _ := svc.Get(subID)
		if sub.State != "active" || len(sub.MissingEpisodes) != 30 {
			t.Fatalf("TV subscription must NOT be marked completed by movie torrent: state=%q missing=%d", sub.State, len(sub.MissingEpisodes))
		}
	})
}

func TestService_EmbyDisabledSkipsEmbyCalls(t *testing.T) {
	cfgMgr, st := newTestEnv(t)
	cfg := cfgMgr.Get()
	cfg.Emby.Enabled = false
	cfg.Media.Enabled = false
	cfg.Douban.Enabled = true
	cfg.Douban.Users = []string{"u1"}
	cfg.Douban.Types = []string{"wish"}
	cfg.Douban.SyncMode = "rss"
	cfg.Douban.AutoSubscribe = true
	cfg.Douban.AutoSearch = false
	if err := cfgMgr.Update(cfg); err != nil {
		t.Fatalf("Update config failed: %v", err)
	}

	db := &mockDouban{
		rssByUser: map[string][]model.DoubanItem{
			"u1": {{DoubanID: "5001", Title: "沙丘2", UserID: "u1", InterestType: "wish"}},
		},
		details: map[string]*model.DoubanItem{
			"5001": {DoubanID: "5001", Title: "沙丘2", Year: "2024", MediaType: model.MediaTypeMovie},
		},
	}
	emby := &mockEmby{
		existingMovies: map[string]bool{"沙丘2|2024": true},
	}
	mt := &mockMTeam{
		defaultCands: []model.MTeamTorrent{
			{ID: "dune2", Title: "Dune.Part.Two.2024.2160p.WEB-DL", SmallDescr: "沙丘2", Seeders: 90, Free: true},
		},
	}
	dl := &mockDownloader{}
	svc := NewService(cfgMgr, st, db, emby, mt, dl)

	syncRes, err := svc.SyncDouban(context.Background())
	if err != nil {
		t.Fatalf("SyncDouban failed: %v", err)
	}
	if syncRes.Subscribed != 1 || syncRes.SkippedEmby != 0 {
		t.Fatalf("expected Emby disabled to skip Emby check in SyncDouban, got %+v", syncRes)
	}
	subs, _ := svc.List("active")
	if len(subs) != 1 {
		t.Fatalf("expected 1 active sub, got %d", len(subs))
	}

	sr, err := svc.SearchSubscription(context.Background(), subs[0].ID)
	if err != nil || sr.Status != "downloaded" {
		t.Fatalf("expected SearchSubscription to bypass disabled Emby and download, got sr=%+v err=%v", sr, err)
	}
	if emby.existsCalls.Load() != 0 || emby.missingCalls.Load() != 0 {
		t.Fatalf("expected 0 Emby calls when Emby.Enabled=false, got exists=%d missing=%d", emby.existsCalls.Load(), emby.missingCalls.Load())
	}
}

func TestService_GetNotFoundAndEmbyCompletedHistoryDedup(t *testing.T) {
	cfgMgr, st := newTestEnv(t)
	svc := NewService(cfgMgr, st, nil, nil, nil, nil)

	if _, err := svc.Get(999999); !errors.Is(err, ErrSubscriptionNotFound) {
		t.Fatalf("expected ErrSubscriptionNotFound for missing ID, got %v", err)
	}

	sub := &model.Subscription{Title: "沙丘2", Year: "2024", MediaType: model.MediaTypeMovie}
	id, err := svc.AddOrUpdate(sub)
	if err != nil {
		t.Fatalf("AddOrUpdate: %v", err)
	}
	sub.ID = id

	// Calling recordEmbyCompletedHistory twice must insert only ONE organized record via HasOrganizedSubscriptionDownload.
	svc.recordEmbyCompletedHistory(*sub, "first")
	svc.recordEmbyCompletedHistory(*sub, "second")

	recs, err := st.ListSubscriptionDownloadsBySubID(id)
	if err != nil || len(recs) != 1 || recs[0].Status != "organized" {
		t.Fatalf("expected exactly 1 organized history record, got len=%d recs=%+v err=%v", len(recs), recs, err)
	}
}

func TestService_SyncDouban_MixedInterestPreloadIntraRunDedupAndSkipRedundantEmby(t *testing.T) {
	cfgMgr, st := newTestEnv(t)
	cfg := cfgMgr.Get()
	cfg.Emby.Enabled = true
	cfg.Douban.Enabled = true
	cfg.Douban.Users = []string{"u1"}
	cfg.Douban.Types = []string{"wish", "do"}
	cfg.Douban.SyncMode = "rss"
	cfg.Douban.AutoSubscribe = true
	cfg.Douban.AutoSearch = true
	if err := cfgMgr.Update(cfg); err != nil {
		t.Fatalf("Update config: %v", err)
	}

	db := &mockDouban{
		rssByUser: map[string][]model.DoubanItem{
			"u1": {
				{DoubanID: "7001", Title: "已有电影", UserID: "u1", InterestType: "wish"},
				{DoubanID: "7002", Title: "奥本海默", UserID: "u1", InterestType: "wish"},
				// Duplicate within the same RSS batch for the same (userID, interestType)
				{DoubanID: "7002", Title: "奥本海默", UserID: "u1", InterestType: "wish"},
				{DoubanID: "7003", Title: "庆余年", UserID: "u1", InterestType: "do"},
			},
		},
		details: map[string]*model.DoubanItem{
			"7001": {DoubanID: "7001", Title: "已有电影", Year: "2022", MediaType: model.MediaTypeMovie},
			"7002": {DoubanID: "7002", Title: "奥本海默", OriginalTitle: "Oppenheimer", Year: "2023", MediaType: model.MediaTypeMovie},
			"7003": {DoubanID: "7003", Title: "庆余年", OriginalTitle: "Joy of Life", Year: "2024", MediaType: model.MediaTypeTV, Season: 2, EpisodesCount: 10},
		},
	}
	emby := &mockEmby{
		existingMovies: map[string]bool{"已有电影|2022": true},
		missingByKey:   map[string][]int{"庆余年": {9, 10}},
	}
	mt := &mockMTeam{
		resultsByKW: map[string][]model.MTeamTorrent{
			"奥本海默": {{ID: "mt-7002", Title: "Oppenheimer.2023.2160p.REMUX", SmallDescr: "奥本海默", Seeders: 60, Free: true}},
			"庆余年":  {{ID: "mt-7003", Title: "Joy.of.Life.S02.Complete.2160p.WEB-DL", SmallDescr: "庆余年 第二季 全10集", Seeders: 50, Free: true}},
		},
	}
	dl := &mockDownloader{}
	svc := NewService(cfgMgr, st, db, emby, mt, dl)

	res, err := svc.SyncDouban(context.Background())
	if err != nil {
		t.Fatalf("SyncDouban: %v", err)
	}
	if res.Fetched != 4 || res.SkippedSynced != 1 || res.SkippedEmby != 1 || res.Subscribed != 2 || res.Searched != 2 || res.Downloaded != 2 {
		t.Fatalf("unexpected SyncDouban stats: %+v", res)
	}
	if db.detailCalls["7002"] != 1 {
		t.Fatalf("expected intra-run duplicate 7002 to call GetDetail once, got %d", db.detailCalls["7002"])
	}
	// AutoSearch after SyncDouban must skip redundant Emby RPCs:
	// ExistsMovie called twice (7001 + 7002), MissingEpisodes called once (7003).
	if got := emby.existsCalls.Load(); got != 2 {
		t.Fatalf("expected 2 ExistsMovie calls (no redundant check in AutoSearch), got %d", got)
	}
	if got := emby.missingCalls.Load(); got != 1 {
		t.Fatalf("expected 1 MissingEpisodes call (no redundant check in AutoSearch), got %d", got)
	}
}

func TestCompiledSubMatcherIncrementalFallbackAndParseEdgeCases(t *testing.T) {
	// Verify ParseTorrentSeasonEpisodes on pure ASCII, Chinese numerals, brackets, and codec guard.
	cases := []struct {
		title    string
		descr    string
		wantSn   []int
		wantEps  []int
		wantPack bool
	}{
		{
			title:    "Breaking.Bad.S05E01-E03.1080p.BluRay.x264",
			descr:    "",
			wantSn:   []int{5},
			wantEps:  []int{1, 2, 3},
			wantPack: false,
		},
		{
			title:    "Anime.Show [01-04] [1080p]",
			descr:    "",
			wantSn:   nil,
			wantEps:  []int{1, 2, 3, 4},
			wantPack: false,
		},
		{
			title:    "Movie.Name [264] [1080p]",
			descr:    "",
			wantSn:   nil,
			wantEps:  nil,
			wantPack: false,
		},
		{
			title:    "Long.Running.Show",
			descr:    "第十二季 全24集",
			wantSn:   []int{12},
			wantEps:  nil,
			wantPack: true,
		},
	}
	for _, tc := range cases {
		got := ParseTorrentSeasonEpisodes(tc.title, tc.descr)
		if !reflect.DeepEqual(got.Seasons, tc.wantSn) || !reflect.DeepEqual(got.Episodes, tc.wantEps) || got.IsSeasonPack != tc.wantPack {
			t.Errorf("ParseTorrentSeasonEpisodes(%q, %q) = %+v, want sn=%v eps=%v pack=%v",
				tc.title, tc.descr, got, tc.wantSn, tc.wantEps, tc.wantPack)
		}
	}

	// Verify searchCandidates incremental filtering across fallback keywords when keyword 1
	// only yields already-submitted torrent IDs and keyword 2 yields a fresh episode match.
	cfgMgr, st := newTestEnv(t)
	mt := &mockMTeam{
		resultsByKW: map[string][]model.MTeamTorrent{
			"黑袍纠察队 S04": {
				{ID: "pushed-ep1", Title: "The.Boys.S04E01.2160p.WEB-DL", SmallDescr: "黑袍纠察队 第四季 第1集", Seeders: 100, Free: true},
			},
			"The Boys S04": {
				{ID: "pushed-ep1", Title: "The.Boys.S04E01.2160p.WEB-DL", SmallDescr: "黑袍纠察队 第四季 第1集", Seeders: 100, Free: true},
				{ID: "fresh-ep2", Title: "The.Boys.S04E02.2160p.WEB-DL", SmallDescr: "黑袍纠察队 第四季 第2集", Seeders: 40, Free: true, DoubleFree: true, Discount: "_2X_FREE"},
			},
		},
	}
	dl := &mockDownloader{}
	svc := NewService(cfgMgr, st, nil, nil, mt, dl)

	subID, _ := svc.AddOrUpdate(&model.Subscription{
		Title:           "黑袍纠察队",
		OriginalTitle:   "The Boys",
		MediaType:       model.MediaTypeTV,
		Season:          4,
		TotalEpisodes:   8,
		MissingEpisodes: []int{1, 2},
	})
	_, _ = st.AddSubscriptionDownload(&model.SubscriptionDownload{
		SubscriptionID: subID,
		Title:          "黑袍纠察队",
		MediaType:      model.MediaTypeTV,
		Season:         4,
		Episodes:       "S04E01",
		TorrentID:      "pushed-ep1",
		TorrentTitle:   "The.Boys.S04E01.2160p.WEB-DL",
		Status:         "downloading",
	})

	res, err := svc.SearchSubscription(context.Background(), subID)
	if err != nil || res.Downloaded != 1 {
		t.Fatalf("expected fresh-ep2 downloaded via fallback keyword, got res=%+v err=%v", res, err)
	}
	if len(dl.submitted) != 1 || dl.submitted[0].Torrent.ID != "fresh-ep2" {
		t.Fatalf("expected fresh-ep2 submitted, got %+v", dl.submitted)
	}
}

type concurrentSubMTeam struct {
	searchFn func(ctx context.Context, keyword string, categories []string) ([]model.MTeamTorrent, error)
}

func (m *concurrentSubMTeam) Search(ctx context.Context, keyword string, categories []string) ([]model.MTeamTorrent, error) {
	return m.searchFn(ctx, keyword, categories)
}

func (m *concurrentSubMTeam) GenDownloadURL(_ context.Context, torrentIDOrURL string) (string, error) {
	return "https://mteam.local/dl/" + torrentIDOrURL + ".torrent", nil
}

func (m *concurrentSubMTeam) DownloadTorrentBytes(_ context.Context, downloadURL string) ([]byte, error) {
	return []byte("d8:announce10:http://a.b4:info" + downloadURL + "e"), nil
}

func TestService_SearchAllActiveConcurrentDeterministicOrderAndCtxCancel(t *testing.T) {
	cfgMgr, st := newTestEnv(t)

	// Add 6 active subscriptions so bounded worker pool (maxSearchAllWorkers=3) exercises concurrency.
	for i := 1; i <= 6; i++ {
		_, err := st.UpsertSubscription(&model.Subscription{
			Title:     fmt.Sprintf("并发电影%d", i),
			Year:      "2024",
			MediaType: model.MediaTypeMovie,
			State:     "active",
		})
		if err != nil {
			t.Fatalf("seed sub %d: %v", i, err)
		}
	}

	listed, err := st.ListSubscriptions("active")
	if err != nil || len(listed) != 6 {
		t.Fatalf("ListSubscriptions: len=%d err=%v", len(listed), err)
	}

	var inFlight atomic.Int32
	var maxInFlight atomic.Int32
	mt := &concurrentSubMTeam{
		searchFn: func(ctx context.Context, keyword string, _ []string) ([]model.MTeamTorrent, error) {
			cur := inFlight.Add(1)
			for {
				prev := maxInFlight.Load()
				if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
					break
				}
			}
			defer inFlight.Add(-1)

			// Reverse latency by index so later subscriptions finish faster than earlier ones.
			for i := 1; i <= 6; i++ {
				title := fmt.Sprintf("并发电影%d", i)
				if strings.Contains(keyword, title) {
					time.Sleep(time.Duration(7-i) * 8 * time.Millisecond)
					if i == 3 {
						return nil, errors.New("simulated mteam failure")
					}
					if i%2 == 1 {
						return []model.MTeamTorrent{{
							ID:      fmt.Sprintf("mt-%d", i),
							Title:   fmt.Sprintf("%s.2024.2160p.WEB-DL", title),
							Seeders: 50,
							Free:    true,
						}}, nil
					}
					return nil, nil
				}
			}
			return nil, nil
		},
	}

	dl := &mockDownloader{}
	svc := NewService(cfgMgr, st, nil, nil, mt, dl)

	results, err := svc.SearchAllActive(context.Background())
	if err != nil {
		t.Fatalf("SearchAllActive: %v", err)
	}
	if len(results) != len(listed) {
		t.Fatalf("expected %d results, got %d", len(listed), len(results))
	}

	peak := maxInFlight.Load()
	if peak < 2 || peak > maxSearchAllWorkers {
		t.Fatalf("expected SearchAllActive concurrency peak in [2, %d], got %d", maxSearchAllWorkers, peak)
	}

	// Verify deterministic result ordering strictly matches List("active") order despite reversed latencies.
	for i, sub := range listed {
		if results[i].SubscriptionID != sub.ID || results[i].Title != sub.Title {
			t.Fatalf("order mismatch at index %d: got (id=%d title=%q), want (id=%d title=%q)",
				i, results[i].SubscriptionID, results[i].Title, sub.ID, sub.Title)
		}
	}

	statusByTitle := make(map[string]string, len(results))
	for _, r := range results {
		statusByTitle[r.Title] = r.Status
	}
	if statusByTitle["并发电影1"] != "downloaded" ||
		statusByTitle["并发电影2"] != "no_match" ||
		statusByTitle["并发电影3"] != "error" ||
		statusByTitle["并发电影5"] != "downloaded" {
		t.Fatalf("unexpected mixed statuses across concurrent SearchAllActive: %+v", statusByTitle)
	}

	// Verify SearchAllActive uses preloaded subscription directly (does NOT fail if subscription row is removed
	// before searchLoadedSubscription reads it, proving zero redundant GetSubscription RPC!).
	// We verify directly via searchLoadedSubscription with a synthetic unsaved subscription ID=999999 + preloaded emptyHist.
	srDirect, err := svc.searchLoadedSubscription(context.Background(), model.Subscription{
		ID:        999999,
		Title:     "并发电影2",
		Year:      "2024",
		MediaType: model.MediaTypeMovie,
		State:     "active",
	}, true, newEmptySubDownloadHistory())
	if err != nil || srDirect == nil || srDirect.SubscriptionID != 999999 || srDirect.Status != "no_match" {
		t.Fatalf("expected searchLoadedSubscription to avoid GetSubscription, got sr=%+v err=%v", srDirect, err)
	}

	// Verify canceled context returns context.Canceled cleanly.
	cancelCtx, cancel := context.WithCancel(context.Background())
	cancel()
	_, cancelErr := svc.SearchAllActive(cancelCtx)
	if !errors.Is(cancelErr, context.Canceled) {
		t.Fatalf("expected context.Canceled on pre-canceled ctx, got %v", cancelErr)
	}
}

func TestLoadSubDownloadHistorySkipsEpisodeRegexForMovies(t *testing.T) {
	cfgMgr, st := newTestEnv(t)
	svc := NewService(cfgMgr, st, nil, nil, nil, nil)

	subID, err := svc.AddOrUpdate(&model.Subscription{
		Title:     "测试影片",
		Year:      "2024",
		MediaType: model.MediaTypeMovie,
		State:     "active",
	})
	if err != nil {
		t.Fatalf("AddOrUpdate: %v", err)
	}

	// Seed history rows whose titles/episodes contain episode & season-pack patterns.
	_, err = st.AddSubscriptionDownload(&model.SubscriptionDownload{
		SubscriptionID: subID,
		Title:          "测试影片",
		MediaType:      model.MediaTypeMovie,
		Episodes:       "S01E05",
		TorrentID:      "mt-mov-1",
		TorrentTitle:   "Test.Title.S01E05.2024.2160p.REMUX",
		Status:         "downloading",
	})
	if err != nil {
		t.Fatalf("AddSubscriptionDownload 1: %v", err)
	}
	_, err = st.AddSubscriptionDownload(&model.SubscriptionDownload{
		SubscriptionID: subID,
		Title:          "测试影片",
		MediaType:      model.MediaTypeMovie,
		Episodes:       "S01 全季",
		TorrentID:      "mt-mov-2",
		TorrentTitle:   "Test.Title.S01.Complete.2024.2160p",
		Status:         "downloading",
	})
	if err != nil {
		t.Fatalf("AddSubscriptionDownload 2: %v", err)
	}

	// For MediaTypeMovie, torrentIDs are still collected for dedup, while episode regex parsing is skipped!
	movHist := svc.loadSubDownloadHistory(subID, model.MediaTypeMovie)
	if len(movHist.torrentIDs) != 2 {
		t.Fatalf("expected 2 torrentIDs for movie history, got %+v", movHist.torrentIDs)
	}
	if _, ok := movHist.torrentIDs["mt-mov-1"]; !ok {
		t.Fatalf("expected mt-mov-1 in movie torrentIDs")
	}
	if len(movHist.submittedEpisodes) != 0 || len(movHist.inFlightEpisodes) != 0 || movHist.inFlightFullPack {
		t.Fatalf("expected movie history to skip episode/pack parsing, got submitted=%v inFlight=%v fullPack=%v",
			movHist.submittedEpisodes, movHist.inFlightEpisodes, movHist.inFlightFullPack)
	}

	// For MediaTypeTV on the exact same rows, episode & pack parsing still runs as expected.
	tvHist := svc.loadSubDownloadHistory(subID, model.MediaTypeTV)
	if len(tvHist.torrentIDs) != 2 {
		t.Fatalf("expected 2 torrentIDs for tv history, got %+v", tvHist.torrentIDs)
	}
	if _, ok := tvHist.submittedEpisodes[5]; !ok {
		t.Fatalf("expected episode 5 parsed in tv submittedEpisodes, got %+v", tvHist.submittedEpisodes)
	}
	if _, ok := tvHist.inFlightEpisodes[5]; !ok {
		t.Fatalf("expected episode 5 parsed in tv inFlightEpisodes, got %+v", tvHist.inFlightEpisodes)
	}
	if !tvHist.inFlightFullPack {
		t.Fatalf("expected tv inFlightFullPack=true for Complete season pack row")
	}
}

func TestService_SearchAllActiveSkipsPausedAndDeletedMidSweep(t *testing.T) {
	cfgMgr, st := newTestEnv(t)

	for i := 1; i <= 5; i++ {
		if _, err := st.UpsertSubscription(&model.Subscription{
			Title:     fmt.Sprintf("动态扫描电影%d", i),
			Year:      "2024",
			MediaType: model.MediaTypeMovie,
			State:     "active",
		}); err != nil {
			t.Fatalf("seed sub %d: %v", i, err)
		}
	}

	listed, err := st.ListSubscriptions("active")
	if err != nil || len(listed) != 5 {
		t.Fatalf("ListSubscriptions: len=%d err=%v", len(listed), err)
	}
	// Workers pick indices 0, 1, 2 first (maxSearchAllWorkers=3). While all 3 are blocked,
	// we pause listed[3] and delete listed[4], then release workers so indices 3 and 4 must be skipped.
	pausedSub := listed[3]
	deletedSub := listed[4]

	var (
		mu             sync.Mutex
		searchedTitles = make(map[string]int)
		enteredCount   atomic.Int32
		allThreeIn     = make(chan struct{})
		releaseGate    = make(chan struct{})
		closeEntered   sync.Once
	)

	mt := &concurrentSubMTeam{
		searchFn: func(ctx context.Context, keyword string, _ []string) ([]model.MTeamTorrent, error) {
			mu.Lock()
			searchedTitles[keyword]++
			mu.Unlock()
			if enteredCount.Add(1) <= maxSearchAllWorkers {
				if enteredCount.Load() >= maxSearchAllWorkers {
					closeEntered.Do(func() { close(allThreeIn) })
				}
				<-releaseGate
			}
			return nil, nil
		},
	}

	dl := &mockDownloader{}
	svc := NewService(cfgMgr, st, nil, nil, mt, dl)

	done := make(chan struct{})
	var (
		results []SubSearchResult
		runErr  error
	)
	go func() {
		defer close(done)
		results, runErr = svc.SearchAllActive(context.Background())
	}()

	select {
	case <-allThreeIn:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for initial 3 workers to enter Search")
	}

	// Pause listed[3] and delete listed[4] mid-sweep before any worker pulls them.
	pRow, err := svc.Get(pausedSub.ID)
	if err != nil {
		t.Fatalf("Get pausedSub: %v", err)
	}
	pRow.State = "paused"
	if _, err := st.UpsertSubscription(pRow); err != nil {
		t.Fatalf("pause sub: %v", err)
	}
	if err := svc.Delete(deletedSub.ID); err != nil {
		t.Fatalf("delete sub: %v", err)
	}

	close(releaseGate)
	<-done

	if runErr != nil {
		t.Fatalf("SearchAllActive: %v", runErr)
	}
	if len(results) != 3 {
		t.Fatalf("expected 3 results (skipping paused & deleted), got %d: %+v", len(results), results)
	}
	for _, r := range results {
		if r.SubscriptionID == pausedSub.ID || r.SubscriptionID == deletedSub.ID {
			t.Fatalf("paused/deleted sub must not appear in results: %+v", r)
		}
	}

	mu.Lock()
	for kw := range searchedTitles {
		if strings.Contains(kw, pausedSub.Title) || strings.Contains(kw, deletedSub.Title) {
			mu.Unlock()
			t.Fatalf("paused or deleted subscription must NOT be searched, saw keyword %q", kw)
		}
	}
	mu.Unlock()

	if gotPaused, err := svc.Get(pausedSub.ID); err != nil || gotPaused.State != "paused" {
		t.Fatalf("expected pausedSub to remain paused, got %+v err=%v", gotPaused, err)
	}
	if _, err := svc.Get(deletedSub.ID); !errors.Is(err, ErrSubscriptionNotFound) {
		t.Fatalf("expected deletedSub to remain deleted, got err=%v", err)
	}

	// Also verify single-sub fast path / searchActiveSubscription skips paused & deleted rows cleanly.
	if sr, err := svc.searchActiveSubscription(context.Background(), pausedSub); err != nil || sr != nil {
		t.Fatalf("expected paused sub skipped cleanly, got sr=%+v err=%v", sr, err)
	}
	if sr, err := svc.searchActiveSubscription(context.Background(), deletedSub); err != nil || sr != nil {
		t.Fatalf("expected deleted sub skipped cleanly, got sr=%+v err=%v", sr, err)
	}
}

func TestService_SearchPreservesConcurrentUserEditsPausedAndDeleted(t *testing.T) {
	cfgMgr, st := newTestEnv(t)
	dl := &mockDownloader{}

	// 1. Series: mid-search user edits + organizer episode subtraction + search download merge cleanly.
	seriesID, err := st.UpsertSubscription(&model.Subscription{
		Title:           "并发剧集",
		Year:            "2024",
		MediaType:       model.MediaTypeTV,
		Season:          1,
		TotalEpisodes:   4,
		StartEpisode:    1,
		MissingEpisodes: []int{1, 2, 3, 4},
		Resolution:      "1080p",
		Quality:         "WEB-DL",
		SearchKeyword:   "old-kw",
		State:           "active",
	})
	if err != nil {
		t.Fatalf("seed series: %v", err)
	}

	var editedOnce sync.Once
	mtSeries := &concurrentSubMTeam{
		searchFn: func(ctx context.Context, keyword string, _ []string) ([]model.MTeamTorrent, error) {
			editedOnce.Do(func() {
				// Simulate concurrent user edits to filter/metadata fields.
				live, getErr := st.GetSubscription(seriesID)
				if getErr != nil {
					t.Errorf("GetSubscription mid-search: %v", getErr)
					return
				}
				live.Title = "并发剧集-新标题"
				live.Year = "2025"
				live.Resolution = "2160p"
				live.Quality = "REMUX"
				live.SearchKeyword = "new-kw"
				live.IncludeRegex = "H265"
				live.ExcludeRegex = "CAM"
				live.Note = "user-edited-note"
				if _, upErr := st.UpsertSubscription(live); upErr != nil {
					t.Errorf("UpsertSubscription mid-search edit: %v", upErr)
					return
				}
				// Simulate organizer finishing Ep 1 mid-search.
				if subErr := st.SubtractSubscriptionEpisodes(seriesID, []int{1}); subErr != nil {
					t.Errorf("SubtractSubscriptionEpisodes mid-search: %v", subErr)
				}
			})
			return []model.MTeamTorrent{
				{
					ID:         "mt-ep2",
					Title:      "Series.S01E02.1080p.WEB-DL",
					SmallDescr: "并发剧集 第1季 第2集",
					Seeders:    50,
					Free:       true,
				},
			}, nil
		},
	}

	svcSeries := NewService(cfgMgr, st, nil, nil, mtSeries, dl)
	sr, err := svcSeries.SearchSubscription(context.Background(), seriesID)
	if err != nil || sr == nil || sr.Downloaded != 1 {
		t.Fatalf("SearchSubscription series: sr=%+v err=%v", sr, err)
	}
	afterSeries, err := st.GetSubscription(seriesID)
	if err != nil {
		t.Fatalf("GetSubscription after series search: %v", err)
	}
	if afterSeries.Title != "并发剧集-新标题" || afterSeries.Year != "2025" ||
		afterSeries.Resolution != "2160p" || afterSeries.Quality != "REMUX" ||
		afterSeries.SearchKeyword != "new-kw" || afterSeries.IncludeRegex != "H265" ||
		afterSeries.ExcludeRegex != "CAM" || afterSeries.Note != "user-edited-note" {
		t.Fatalf("concurrent user edits were clobbered: %+v", afterSeries)
	}
	if !reflect.DeepEqual(afterSeries.MissingEpisodes, []int{3, 4}) {
		t.Fatalf("expected merged MissingEpisodes=[3 4] (keeping organizer Ep1 subtraction + search Ep2 download), got %v", afterSeries.MissingEpisodes)
	}
	if !reflect.DeepEqual(sr.MissingAfter, []int{3, 4}) {
		t.Fatalf("expected result MissingAfter=[3 4], got %v", sr.MissingAfter)
	}

	// 2. Movie paused mid-search: must keep State="paused" even when search downloads a match or gets no_match.
	moviePauseID, err := st.UpsertSubscription(&model.Subscription{
		Title:     "暂停影片",
		Year:      "2024",
		MediaType: model.MediaTypeMovie,
		State:     "active",
	})
	if err != nil {
		t.Fatalf("seed moviePause: %v", err)
	}
	var pauseOnce sync.Once
	mtPause := &concurrentSubMTeam{
		searchFn: func(ctx context.Context, keyword string, _ []string) ([]model.MTeamTorrent, error) {
			pauseOnce.Do(func() {
				live, _ := st.GetSubscription(moviePauseID)
				live.State = "paused"
				live.Note = "paused-mid-search"
				_, _ = st.UpsertSubscription(live)
			})
			return []model.MTeamTorrent{
				{ID: "mt-pause-1", Title: "暂停影片.2024.2160p.WEB-DL", Seeders: 40, Free: true},
			}, nil
		},
	}
	svcPause := NewService(cfgMgr, st, nil, nil, mtPause, dl)
	if _, err := svcPause.SearchSubscription(context.Background(), moviePauseID); err != nil {
		t.Fatalf("SearchSubscription paused movie: %v", err)
	}
	afterPause, err := st.GetSubscription(moviePauseID)
	if err != nil {
		t.Fatalf("GetSubscription paused movie: %v", err)
	}
	if afterPause.State != "paused" || !afterPause.CompletedAt.IsZero() || afterPause.Note != "paused-mid-search" {
		t.Fatalf("paused subscription must not be resurrected or completed: %+v", afterPause)
	}

	// 3. Movie deleted mid-search: must NOT resurrect deleted row.
	movieDelID, err := st.UpsertSubscription(&model.Subscription{
		Title:     "删除影片",
		Year:      "2024",
		MediaType: model.MediaTypeMovie,
		State:     "active",
	})
	if err != nil {
		t.Fatalf("seed movieDel: %v", err)
	}
	var delOnce sync.Once
	mtDel := &concurrentSubMTeam{
		searchFn: func(ctx context.Context, keyword string, _ []string) ([]model.MTeamTorrent, error) {
			delOnce.Do(func() {
				_ = st.DeleteSubscription(movieDelID)
			})
			return nil, nil
		},
	}
	svcDel := NewService(cfgMgr, st, nil, nil, mtDel, dl)
	if _, err := svcDel.SearchSubscription(context.Background(), movieDelID); err != nil {
		t.Fatalf("SearchSubscription deleted movie: %v", err)
	}
	if _, err := svcDel.Get(movieDelID); !errors.Is(err, ErrSubscriptionNotFound) {
		t.Fatalf("deleted subscription must not be resurrected by UpsertSubscription, got err=%v", err)
	}
}

func TestService_PerSubOverlapGuardPreventsDuplicateConcurrentSearch(t *testing.T) {
	cfgMgr, st := newTestEnv(t)

	subID, err := st.UpsertSubscription(&model.Subscription{
		Title:     "重入电影",
		Year:      "2024",
		MediaType: model.MediaTypeMovie,
		State:     "active",
	})
	if err != nil {
		t.Fatalf("seed subID: %v", err)
	}
	otherID, err := st.UpsertSubscription(&model.Subscription{
		Title:     "独立电影",
		Year:      "2024",
		MediaType: model.MediaTypeMovie,
		State:     "active",
	})
	if err != nil {
		t.Fatalf("seed otherID: %v", err)
	}

	entered := make(chan struct{})
	release := make(chan struct{})
	var (
		enterOnce      sync.Once
		subSearchCalls atomic.Int32
		otherCalls     atomic.Int32
	)

	mt := &concurrentSubMTeam{
		searchFn: func(ctx context.Context, keyword string, _ []string) ([]model.MTeamTorrent, error) {
			if strings.Contains(keyword, "重入电影") {
				subSearchCalls.Add(1)
				enterOnce.Do(func() { close(entered) })
				<-release
				return []model.MTeamTorrent{
					{ID: "mt-reentry-1", Title: "重入电影.2024.2160p.WEB-DL", Seeders: 60, Free: true},
				}, nil
			}
			if strings.Contains(keyword, "独立电影") {
				otherCalls.Add(1)
				return nil, nil
			}
			return nil, nil
		},
	}
	dl := &mockDownloader{}
	svc := NewService(cfgMgr, st, nil, nil, mt, dl)

	firstDone := make(chan struct{})
	var (
		firstRes *SubSearchResult
		firstErr error
	)
	go func() {
		defer close(firstDone)
		firstRes, firstErr = svc.SearchSubscription(context.Background(), subID)
	}()

	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for first SearchSubscription to enter M-Team Search")
	}

	// Concurrent manual SearchSubscription on the SAME ID must be skipped cleanly without hitting M-Team.
	dupRes, dupErr := svc.SearchSubscription(context.Background(), subID)
	if dupErr != nil || dupRes == nil || dupRes.Status != "skipped" || dupRes.SubscriptionID != subID ||
		dupRes.Message != "该订阅正在搜索中，请稍候" {
		t.Fatalf("expected clean skipped result for overlapping SearchSubscription, got res=%+v err=%v", dupRes, dupErr)
	}

	// Concurrent SearchAllActive skips the in-flight subID while STILL searching otherID.
	allRes, allErr := svc.SearchAllActive(context.Background())
	if allErr != nil {
		t.Fatalf("SearchAllActive while subID in-flight: %v", allErr)
	}
	seenSubSkipped := false
	seenOtherSearched := false
	for _, r := range allRes {
		if r.SubscriptionID == subID && r.Status == "skipped" && r.Message == "该订阅正在搜索中，请稍候" {
			seenSubSkipped = true
		}
		if r.SubscriptionID == otherID && r.Status == "no_match" {
			seenOtherSearched = true
		}
	}
	if !seenSubSkipped || !seenOtherSearched {
		t.Fatalf("expected SearchAllActive to skip subID and search otherID, got %+v", allRes)
	}
	if otherCalls.Load() == 0 {
		t.Fatal("expected otherID to run concurrently without being blocked by subID's guard")
	}

	close(release)
	<-firstDone

	if firstErr != nil || firstRes == nil || firstRes.Downloaded != 1 {
		t.Fatalf("expected first SearchSubscription to download 1 torrent, got res=%+v err=%v", firstRes, firstErr)
	}
	if got := subSearchCalls.Load(); got != 1 {
		t.Fatalf("expected M-Team Search called once for subID (no duplicate search), got %d", got)
	}
	dl.mu.Lock()
	subCount := len(dl.submitted)
	dl.mu.Unlock()
	if subCount != 1 {
		t.Fatalf("expected exactly 1 torrent submission, got %d", subCount)
	}

	// Guard is released after first search completes.
	afterRes, afterErr := svc.SearchSubscription(context.Background(), subID)
	if afterErr != nil || afterRes == nil || afterRes.Message == "该订阅正在搜索中，请稍候" {
		t.Fatalf("expected per-sub guard released after completion, got res=%+v err=%v", afterRes, afterErr)
	}
}

type mockTorrentVerifier struct {
	verdicts map[string]model.AITorrentVerifyVerdict
	usedAI   bool
	err      error
	calls    int
}

func (m *mockTorrentVerifier) VerifySubscriptionTorrents(_ context.Context, _ model.Subscription, candidates []model.MTeamTorrent) (map[string]model.AITorrentVerifyVerdict, bool, error) {
	m.calls++
	if m.err != nil {
		return nil, m.usedAI, m.err
	}
	out := make(map[string]model.AITorrentVerifyVerdict, len(candidates))
	for _, c := range candidates {
		if v, ok := m.verdicts[c.ID]; ok {
			out[c.ID] = v
		}
	}
	return out, m.usedAI, nil
}

func TestSearchSubscription_AITorrentVerifierBlocksMismatchAndAllowsMatch(t *testing.T) {
	dir := t.TempDir()
	cfgMgr, err := config.NewManager(filepath.Join(dir, "config.yaml"))
	if err != nil {
		t.Fatalf("new config mgr: %v", err)
	}
	st, err := store.Open(filepath.Join(dir, "sub-verify.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	// Case 1: AI rejects the only rule-matched candidate -> 0 downloads submitted, persisted as no_resource with AI intercept message.
	sub1ID, err := st.UpsertSubscription(&model.Subscription{
		Title:     "沙丘",
		Year:      "2021",
		MediaType: model.MediaTypeMovie,
		Source:    "douban",
		State:     "active",
	})
	if err != nil {
		t.Fatalf("seed sub1: %v", err)
	}

	mt := &mockMTeam{
		resultsByKW: map[string][]model.MTeamTorrent{
			"沙丘": {
				{ID: "t-wrong", Title: "沙丘.Dune.2021.FakeRemake.1080p.WEB-DL", Seeders: 80, Free: true},
			},
		},
	}
	dl := &mockDownloader{}
	svc := NewService(cfgMgr, st, nil, nil, mt, dl)
	verifier := &mockTorrentVerifier{
		usedAI: true,
		verdicts: map[string]model.AITorrentVerifyVerdict{
			"t-wrong": {
				TorrentID:    "t-wrong",
				TorrentTitle: "沙丘.Dune.2021.FakeRemake.1080p.WEB-DL",
				Match:        false,
				Confidence:   0.92,
				Reason:       "与订阅影片不符（纪录片花絮/错误版本）",
			},
		},
	}
	svc.SetTorrentVerifier(verifier)

	res1, err := svc.SearchSubscription(context.Background(), sub1ID)
	if err != nil {
		t.Fatalf("SearchSubscription sub1 failed: %v", err)
	}
	if res1.Downloaded != 0 || res1.Status != "no_match" {
		t.Fatalf("expected AI to block download with no_match, got %+v", res1)
	}
	if !strings.Contains(res1.Message, "AI 核验拦截") {
		t.Fatalf("expected AI intercept message, got %q", res1.Message)
	}
	if len(dl.submitted) != 0 {
		t.Fatalf("expected 0 downloads submitted when AI rejected all candidates, got %d", len(dl.submitted))
	}
	persisted, err := st.GetSubscription(sub1ID)
	if err != nil || persisted == nil || persisted.LastSearchStatus != "no_resource" || !strings.Contains(persisted.LastSearchMessage, "AI 核验拦截") {
		t.Fatalf("expected persisted LastSearchStatus=no_resource with AI message, got %+v err=%v", persisted, err)
	}

	// Case 2: Mix of 1 mismatched (higher seeders!) and 1 verified match -> AI skips wrong torrent and downloads ONLY the verified one.
	sub2ID, err := st.UpsertSubscription(&model.Subscription{
		Title:     "三体",
		Year:      "2023",
		MediaType: model.MediaTypeMovie,
		Source:    "douban",
		State:     "active",
	})
	if err != nil {
		t.Fatalf("seed sub2: %v", err)
	}
	mt.resultsByKW["三体"] = []model.MTeamTorrent{
		{ID: "t-bad-highseed", Title: "三体.2023.动画版.2160p.WEB-DL", Seeders: 200, Free: true},
		{ID: "t-good", Title: "三体.Three.Body.2023.1080p.BluRay", Seeders: 40, Free: true},
	}
	verifier.verdicts["t-bad-highseed"] = model.AITorrentVerifyVerdict{
		TorrentID: "t-bad-highseed", Match: false, Confidence: 0.91, Reason: "动画版本与目标不符",
	}
	verifier.verdicts["t-good"] = model.AITorrentVerifyVerdict{
		TorrentID: "t-good", Match: true, Confidence: 0.96, Reason: "完全匹配",
	}

	res2, err := svc.SearchSubscription(context.Background(), sub2ID)
	if err != nil {
		t.Fatalf("SearchSubscription sub2 failed: %v", err)
	}
	if res2.Downloaded != 1 {
		t.Fatalf("expected 1 verified torrent downloaded, got %+v", res2)
	}
	if len(dl.submitted) != 1 || dl.submitted[0].Torrent.ID != "t-good" {
		t.Fatalf("expected only t-good submitted (skipping t-bad-highseed), got %+v", dl.submitted)
	}
}

func TestService_EmbyDisabledMediaEnabledQueriesLocalCatalog(t *testing.T) {
	cfgMgr, st := newTestEnv(t)
	cfg := cfgMgr.Get()
	cfg.Emby.Enabled = false
	cfg.Media.Enabled = true
	cfg.Douban.Enabled = true
	cfg.Douban.Users = []string{"u1"}
	cfg.Douban.Types = []string{"wish"}
	cfg.Douban.SyncMode = "rss"
	cfg.Douban.AutoSubscribe = true
	cfg.Douban.AutoSearch = false
	if err := cfgMgr.Update(cfg); err != nil {
		t.Fatalf("Update config failed: %v", err)
	}

	db := &mockDouban{
		rssByUser: map[string][]model.DoubanItem{
			"u1": {
				{DoubanID: "9001", Title: "流浪地球2", UserID: "u1", InterestType: "wish"},
				{DoubanID: "9002", Title: "漫长的季节", UserID: "u1", InterestType: "wish"},
				{DoubanID: "9003", Title: "庆余年", UserID: "u1", InterestType: "wish"},
			},
		},
		details: map[string]*model.DoubanItem{
			"9001": {DoubanID: "9001", Title: "流浪地球2", Year: "2023", MediaType: model.MediaTypeMovie},
			"9002": {DoubanID: "9002", Title: "漫长的季节", Year: "2023", MediaType: model.MediaTypeTV, Season: 1, EpisodesCount: 12},
			"9003": {DoubanID: "9003", Title: "庆余年", Year: "2019", MediaType: model.MediaTypeTV, Season: 1, EpisodesCount: 10},
		},
	}
	localCatalog := &mockEmby{
		existingMovies: map[string]bool{
			"流浪地球2|2023": true,
			"奥本海默|2023":  true,
		},
		missingByKey: map[string][]int{
			"漫长的季节|S1": {},           // Complete in built-in VelaCinema catalog
			"庆余年|S1":   {8, 9, 10},   // Partial in built-in VelaCinema catalog
		},
	}
	mt := &mockMTeam{
		resultsByKW: map[string][]model.MTeamTorrent{
			"奥本海默": {
				{ID: "opp-1", Title: "Oppenheimer.2023.2160p.WEB-DL", SmallDescr: "奥本海默", Seeders: 120, Free: true},
			},
			"庆余年": {
				{ID: "qyn-e08", Title: "Joy.of.Life.S01E08.2019.1080p.WEB-DL", SmallDescr: "庆余年 第08集", Seeders: 40, Free: true},
				{ID: "qyn-e01", Title: "Joy.of.Life.S01E01.2019.1080p.WEB-DL", SmallDescr: "庆余年 第01集", Seeders: 80, Free: true},
			},
		},
	}
	dl := &mockDownloader{}
	svc := NewService(cfgMgr, st, db, localCatalog, mt, dl)

	// 1. SyncDouban must query local catalog when emby.enabled=false && media.enabled=true:
	//    - skip existing movie (流浪地球2) and complete series (漫长的季节)
	//    - subscribe partial series (庆余年) with MissingEpisodes=[8, 9, 10]
	syncRes, err := svc.SyncDouban(context.Background())
	if err != nil {
		t.Fatalf("SyncDouban failed: %v", err)
	}
	if syncRes.SkippedEmby != 2 || syncRes.Subscribed != 1 {
		t.Fatalf("expected SkippedEmby=2 Subscribed=1 in Emby-free mode, got %+v", syncRes)
	}
	subs, err := svc.List("active")
	if err != nil || len(subs) != 1 || subs[0].Title != "庆余年" {
		t.Fatalf("expected only 庆余年 subscribed, got subs=%+v err=%v", subs, err)
	}
	if len(subs[0].MissingEpisodes) != 3 || subs[0].MissingEpisodes[0] != 8 || subs[0].MissingEpisodes[2] != 10 {
		t.Fatalf("expected MissingEpisodes=[8 9 10] from local catalog, got %v", subs[0].MissingEpisodes)
	}

	// 2. PreviewSearchSubscription must query local catalog in Emby-free mode for both movies and series.
	movieSubID, err := svc.AddOrUpdate(&model.Subscription{
		Title:     "奥本海默",
		Year:      "2023",
		MediaType: model.MediaTypeMovie,
		State:     "active",
	})
	if err != nil {
		t.Fatalf("add movie sub: %v", err)
	}
	moviePreview, err := svc.PreviewSearchSubscription(context.Background(), movieSubID, PreviewSearchOptions{})
	if err != nil {
		t.Fatalf("PreviewSearchSubscription movie failed: %v", err)
	}
	if !moviePreview.EmbyAlreadyComplete {
		t.Fatalf("expected EmbyAlreadyComplete=true for movie existing in local catalog, got %+v", moviePreview)
	}
	seriesPreview, err := svc.PreviewSearchSubscription(context.Background(), subs[0].ID, PreviewSearchOptions{})
	if err != nil {
		t.Fatalf("PreviewSearchSubscription series failed: %v", err)
	}
	if seriesPreview.EmbyAlreadyComplete {
		t.Fatalf("expected EmbyAlreadyComplete=false for partial series, got %+v", seriesPreview)
	}
	if len(seriesPreview.MissingEpisodes) != 3 || seriesPreview.MissingEpisodes[0] != 8 || seriesPreview.MissingEpisodes[2] != 10 {
		t.Fatalf("expected preview MissingEpisodes=[8 9 10], got %v", seriesPreview.MissingEpisodes)
	}

	// 3. SearchSubscription must query local catalog to complete existing movie without downloading
	//    and only download missing episode E08 (ignoring already-owned E01) for partial series.
	movieSearchRes, err := svc.SearchSubscription(context.Background(), movieSubID)
	if err != nil {
		t.Fatalf("SearchSubscription movie failed: %v", err)
	}
	if movieSearchRes.Status != "completed" || movieSearchRes.Downloaded != 0 {
		t.Fatalf("expected existing movie completed via local catalog without download, got %+v", movieSearchRes)
	}

	seriesSearchRes, err := svc.SearchSubscription(context.Background(), subs[0].ID)
	if err != nil {
		t.Fatalf("SearchSubscription series failed: %v", err)
	}
	if seriesSearchRes.Downloaded != 1 || len(dl.submitted) != 1 || dl.submitted[0].Torrent.ID != "qyn-e08" {
		t.Fatalf("expected only missing episode qyn-e08 downloaded, got res=%+v submitted=%+v", seriesSearchRes, dl.submitted)
	}
	if localCatalog.existsCalls.Load() < 3 || localCatalog.missingCalls.Load() < 4 {
		t.Fatalf("expected local catalog queried across SyncDouban/Preview/Search, got exists=%d missing=%d",
			localCatalog.existsCalls.Load(), localCatalog.missingCalls.Load())
	}
}

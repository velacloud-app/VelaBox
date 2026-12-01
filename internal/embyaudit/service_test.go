package embyaudit

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"velabox/internal/ai"
	"velabox/internal/config"
	"velabox/internal/model"
	"velabox/internal/store"
	"velabox/internal/subscribe"
)

type fakeEmby struct {
	mu           sync.Mutex
	items        []model.EmbyItem
	extraVideos  []model.EmbyItem
	appliedTags  map[string][]string
	refreshCalls int
	syncCalls    int
	extraCalls   int
	syncErr      error
}

func (f *fakeEmby) SyncLibrary(ctx context.Context, st *store.Store) ([]model.EmbyItem, error) {
	f.mu.Lock()
	f.syncCalls++
	syncErr := f.syncErr
	items := append([]model.EmbyItem(nil), f.items...)
	f.mu.Unlock()
	if syncErr != nil {
		return nil, syncErr
	}
	if st != nil {
		_ = st.ReplaceEmbyItems(items)
	}
	return items, nil
}

func (f *fakeEmby) FetchLibraryExtraVideos(ctx context.Context) ([]model.EmbyItem, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.extraCalls++
	return append([]model.EmbyItem(nil), f.extraVideos...), nil
}

func (f *fakeEmby) AddItemTags(ctx context.Context, itemID string, newTags []string) ([]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.appliedTags == nil {
		f.appliedTags = make(map[string][]string)
	}
	f.appliedTags[itemID] = append([]string(nil), newTags...)
	return append([]string(nil), newTags...), nil
}

func (f *fakeEmby) RefreshLibrary(ctx context.Context) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.refreshCalls++
	return nil
}

type fakeMTeam struct {
	results map[string][]model.MTeamTorrent
}

func (f *fakeMTeam) Search(ctx context.Context, keyword string, categories []string) ([]model.MTeamTorrent, error) {
	for k, v := range f.results {
		if strings.Contains(strings.ToLower(keyword), strings.ToLower(k)) {
			return append([]model.MTeamTorrent(nil), v...), nil
		}
	}
	return nil, nil
}

func (f *fakeMTeam) GenDownloadURL(ctx context.Context, torrentIDOrURL string) (string, error) {
	return "https://dl.m-team.test/" + torrentIDOrURL, nil
}

func (f *fakeMTeam) DownloadTorrentBytes(ctx context.Context, downloadURL string) ([]byte, error) {
	return []byte("d8:announce4:test4:infod4:name4:showee"), nil
}

type fakeSubSvc struct {
	subs        []model.Subscription
	nextID      int64
	searchCalls []int64
	listCalls   int
}

func (f *fakeSubSvc) List(state string) ([]model.Subscription, error) {
	f.listCalls++
	if state == "" {
		return append([]model.Subscription(nil), f.subs...), nil
	}
	var out []model.Subscription
	for _, s := range f.subs {
		if s.State == state {
			out = append(out, s)
		}
	}
	return out, nil
}

func (f *fakeSubSvc) AddOrUpdate(sub *model.Subscription) (int64, error) {
	if sub.ID == 0 {
		f.nextID++
		sub.ID = f.nextID
		f.subs = append(f.subs, *sub)
		return sub.ID, nil
	}
	for i := range f.subs {
		if f.subs[i].ID == sub.ID {
			f.subs[i] = *sub
			return sub.ID, nil
		}
	}
	f.subs = append(f.subs, *sub)
	return sub.ID, nil
}

func (f *fakeSubSvc) SearchSubscription(ctx context.Context, subID int64) (*subscribe.SubSearchResult, error) {
	f.searchCalls = append(f.searchCalls, subID)
	return &subscribe.SubSearchResult{
		SubscriptionID: subID,
		Status:         "downloaded",
		Downloaded:     1,
		Message:        "已推送 1 个种子",
	}, nil
}

type fakeDirectDL struct {
	submitted []DirectDownloadRequest
}

func (f *fakeDirectDL) SubmitDirect(ctx context.Context, req DirectDownloadRequest) (*model.DownloadTask, error) {
	f.submitted = append(f.submitted, req)
	return &model.DownloadTask{Hash: "deadbeef1234", Title: req.Title}, nil
}

type fakeAuditor struct {
	tvDetails map[string]*ai.TMDBTVDetails
	aiMap     map[string]ai.LibraryAuditClassification
}

func (f *fakeAuditor) LookupTVDetails(ctx context.Context, title, origTitle, year, tmdbID string, forceRefresh bool) (*ai.TMDBTVDetails, bool, error) {
	if d, ok := f.tvDetails[tmdbID]; ok {
		return d, true, nil
	}
	if d, ok := f.tvDetails[title]; ok {
		return d, true, nil
	}
	return nil, false, nil
}

func (f *fakeAuditor) AuditClassifyItems(ctx context.Context, items []ai.LibraryAuditInput, forceRefresh bool) (map[string]ai.LibraryAuditClassification, int, error) {
	out := make(map[string]ai.LibraryAuditClassification, len(items))
	for _, it := range items {
		if custom, ok := f.aiMap[it.ItemID]; ok {
			out[it.ItemID] = custom
		} else {
			out[it.ItemID] = ai.ClassifyItemLocal(it)
		}
	}
	return out, 1, nil
}

func (f *fakeAuditor) GenerateAuditBriefing(ctx context.Context, summary model.EmbyAuditSummary, missing []model.EmbyMissingSeries, eduGroups []model.EmbyEducationGroup) (string, string, []string, bool, error) {
	h, n, r := ai.BuildLocalAuditBriefing(summary, missing, eduGroups)
	return "[AI] " + h, n, r, true, nil
}

func TestAnalyzeLibraryMissingEpisodesMTeamAndEducationGrouping(t *testing.T) {
	dir := t.TempDir()
	cfgMgr, err := config.NewManager(filepath.Join(dir, "config.yaml"))
	if err != nil {
		t.Fatalf("new config mgr: %v", err)
	}
	cfg := cfgMgr.Get()
	cfg.Server.DataDir = dir
	cfg.Emby.Enabled = true
	cfg.MTeam.Enabled = true
	cfg.AI.Enabled = true
	cfg.AI.APIKey = "sk-fake"
	cfg.Organizer.MoviePath = filepath.Join(dir, "media", "movies")
	cfg.Organizer.TVPath = filepath.Join(dir, "media", "tv")
	cfg.Organizer.EducationPath = filepath.Join(dir, "media", "education")
	_ = cfgMgr.Update(cfg)

	st, err := store.Open(filepath.Join(dir, "audit.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	// Create real sample education files on disk so we can also test OrganizeEducationResources below!
	eduSrcDir := filepath.Join(dir, "raw_edu")
	if err := os.MkdirAll(eduSrcDir, 0o755); err != nil {
		t.Fatalf("mkdir eduSrcDir: %v", err)
	}
	eduFile1 := filepath.Join(eduSrcDir, "新概念英语第一册 第01课.mp4")
	eduFile2 := filepath.Join(eduSrcDir, "新概念英语第一册 第02课.mp4")
	eduFile4 := filepath.Join(eduSrcDir, "新概念英语第一册 第04课.mp4")
	for _, p := range []string{eduFile1, eduFile2, eduFile4} {
		if err := os.WriteFile(p, []byte("fake video content"), 0o644); err != nil {
			t.Fatalf("write %s: %v", p, err)
		}
	}

	embyMock := &fakeEmby{
		items: []model.EmbyItem{
			{
				ID: "mov-1", Name: "流浪地球2", ItemType: "Movie", Year: "2023", TMDBID: "842675",
				LibraryName: "电影", Path: "/media/movies/流浪地球2 (2023)/流浪地球2.mkv",
			},
			{
				// Complete series: S01 has all 3/3 episodes.
				ID: "ser-complete", Name: "完整短剧", ItemType: "Series", Year: "2024", TMDBID: "111",
				LibraryName: "剧集", Episodes: []string{"S01E01", "S01E02", "S01E03"},
			},
			{
				// Missing series with TMDB: S01 has E01, E02, E04 (missing E03, E05 of 5), S02 full missing (aired 4 eps), S03 unaired (must NOT be flagged!)
				ID: "ser-missing", Name: "诛仙", OrigTitle: "Jade Dynasty", ItemType: "Series", Year: "2022", TMDBID: "206484",
				LibraryName: "动漫", Episodes: []string{"S01E01", "S01E02", "S01E04"},
			},
			{
				// Unscraped series without TMDB: internal gap E02 missing between E01 and E03.
				ID: "ser-gap", Name: "无刮削老剧", ItemType: "Series", Year: "2018",
				LibraryName: "剧集", Episodes: []string{"S01E01", "S01E03"},
			},
		},
		extraVideos: []model.EmbyItem{
			{ID: "edu-1", Name: "新概念英语第一册 第01课.mp4", ItemType: "Video", Path: eduFile1, Tags: nil},
			{ID: "edu-2", Name: "新概念英语第一册 第02课.mp4", ItemType: "Video", Path: eduFile2, Tags: nil},
			{ID: "edu-4", Name: "新概念英语第一册 第04课.mp4", ItemType: "Video", Path: eduFile4, Tags: nil},
		},
	}

	mteamMock := &fakeMTeam{
		results: map[string][]model.MTeamTorrent{
			"诛仙": {
				{
					ID: "9001", Title: "Jade.Dynasty.诛仙.S01E03.2160p.WEB-DL", SmallDescr: "诛仙 第1季 第03集",
					Size: 2 << 30, Seeders: 40, Discount: "FREE", Free: true,
				},
				{
					ID: "9002", Title: "Jade.Dynasty.诛仙.S01.Complete.2160p", SmallDescr: "诛仙 第一季 全5集",
					Size: 10 << 30, Seeders: 85, Discount: "_2X_FREE", Free: true, DoubleFree: true,
				},
			},
		},
	}

	subMock := &fakeSubSvc{nextID: 10}
	dlMock := &fakeDirectDL{}
	auditorMock := &fakeAuditor{
		tvDetails: map[string]*ai.TMDBTVDetails{
			"111": {
				TMDBID: "111", Name: "完整短剧", Status: "Ended", NumberOfSeasons: 1,
				Seasons: []ai.TMDBSeasonInfo{{SeasonNumber: 1, EpisodeCount: 3, AirDate: "2024-01-01"}},
			},
			"206484": {
				TMDBID: "206484", Name: "诛仙", Status: "Returning Series", NumberOfSeasons: 3,
				GenreIDs: []int{16}, LastAirSeason: 2, LastAirEpisode: 4,
				Seasons: []ai.TMDBSeasonInfo{
					{SeasonNumber: 0, EpisodeCount: 2, AirDate: "2022-07-01"},  // Specials skipped
					{SeasonNumber: 1, EpisodeCount: 5, AirDate: "2022-08-02"},  // missing E03, E05
					{SeasonNumber: 2, EpisodeCount: 10, AirDate: "2024-03-30"}, // airing up to E04 -> missing 1..4 (NOT 5..10!)
					{SeasonNumber: 3, EpisodeCount: 20, AirDate: "2029-01-01"}, // future unaired -> skipped!
				},
			},
		},
	}

	svc := NewService(cfgMgr, st, embyMock, mteamMock, subMock, dlMock, auditorMock)

	// 1. Run full AI library audit.
	rep, err := svc.AnalyzeLibrary(context.Background(), AnalyzeOptions{
		SyncEmby:   true,
		CheckMTeam: true,
		UseAI:      true,
	})
	if err != nil {
		t.Fatalf("AnalyzeLibrary: %v", err)
	}
	if !rep.SyncedFromEmby || !rep.Summary.UsedAI || !rep.Summary.UsedTMDB {
		t.Fatalf("expected SyncedFromEmby+UsedAI+UsedTMDB true, got %+v", rep.Summary)
	}
	if rep.Summary.MovieCount != 1 || rep.Summary.CompleteSeriesCount != 1 || rep.Summary.MissingSeriesCount != 2 {
		t.Fatalf("unexpected media counts: %+v", rep.Summary)
	}
	if rep.Summary.EducationItemCount != 3 || rep.Summary.EducationGroupCount != 1 || rep.Summary.EducationUntagged != 3 {
		t.Fatalf("unexpected education counts: %+v", rep.Summary)
	}

	// Verify 诛仙 missing seasons/episodes: S01 missing [3,5], S02 missing [1,2,3,4], S03 NOT included!
	var zhuxian *model.EmbyMissingSeries
	for i := range rep.MissingSeries {
		if rep.MissingSeries[i].EmbyItemID == "ser-missing" {
			zhuxian = &rep.MissingSeries[i]
		}
	}
	if zhuxian == nil {
		t.Fatalf("expected 诛仙 in MissingSeries, got %+v", rep.MissingSeries)
	}
	if zhuxian.MediaType != model.MediaTypeAnime || len(zhuxian.Seasons) != 2 {
		t.Fatalf("expected anime with 2 missing seasons (S01, S02), got type=%s seasons=%+v", zhuxian.MediaType, zhuxian.Seasons)
	}
	if !reflect.DeepEqual(zhuxian.Seasons[0].MissingEpisodes, []int{3, 5}) {
		t.Fatalf("S01 missing = %v, want [3 5]", zhuxian.Seasons[0].MissingEpisodes)
	}
	if !reflect.DeepEqual(zhuxian.Seasons[1].MissingEpisodes, []int{1, 2, 3, 4}) || !zhuxian.Seasons[1].MissingFull {
		t.Fatalf("S02 missing = %+v, want full [1 2 3 4]", zhuxian.Seasons[1])
	}
	if !zhuxian.MTeamChecked || !zhuxian.MTeamAvailable || len(zhuxian.MTeamCandidates) != 2 {
		t.Fatalf("expected M-Team check available with 2 candidates, got %+v", zhuxian)
	}

	// Verify untagged education group grouped by title + detected missing lesson 3!
	grp := rep.EducationGroups[0]
	if grp.Title != "新概念英语第一册" || grp.Subject != "语言学习" || grp.ItemCount != 3 || grp.MissingTagCount != 3 {
		t.Fatalf("unexpected education group: %+v", grp)
	}
	if !strings.Contains(grp.MissingSummary, "E03") {
		t.Fatalf("expected missing lesson E03 hint, got %q", grp.MissingSummary)
	}

	// Verify latest report persisted in SQLite.
	loaded, err := svc.GetLatestReport()
	if err != nil || loaded == nil || loaded.ID != rep.ID {
		t.Fatalf("GetLatestReport mismatch: loaded=%+v err=%v", loaded, err)
	}

	// 2. Test user-confirmed M-Team supplement modes!
	// 2a. subscribe_and_search
	sup1, err := svc.SupplementSeries(context.Background(), SupplementRequest{
		EmbyItemID: "ser-missing",
		Mode:       "subscribe_and_search",
	})
	if err != nil || sup1.Status != "downloaded" || sup1.SubscriptionID == 0 || len(subMock.searchCalls) != 1 {
		t.Fatalf("subscribe_and_search failed: %+v err=%v", sup1, err)
	}
	// 2b. download_torrent (direct pick from M-Team candidates)
	sup2, err := svc.SupplementSeries(context.Background(), SupplementRequest{
		EmbyItemID:   "ser-missing",
		Season:       1,
		Mode:         "download_torrent",
		TorrentID:    "9001",
		TorrentTitle: "Jade.Dynasty.诛仙.S01E03.2160p.WEB-DL",
		TorrentSize:  2 << 30,
	})
	if err != nil || sup2.Status != "downloaded" || sup2.TaskHash != "deadbeef1234" || len(dlMock.submitted) != 1 {
		t.Fatalf("download_torrent failed: %+v err=%v", sup2, err)
	}
	// 2c. ignore
	sup3, err := svc.SupplementSeries(context.Background(), SupplementRequest{
		EmbyItemID: "ser-gap",
		Mode:       "ignore",
	})
	if err != nil || sup3.Status != "ignored" {
		t.Fatalf("ignore failed: %+v err=%v", sup3, err)
	}

	// 3. Test ApplyEducationTags: dry-run then real!
	tagDry, err := svc.ApplyEducationTags(context.Background(), ApplyEducationTagsRequest{
		UntaggedOnly: true,
		DryRun:       true,
	})
	if err != nil || tagDry.Applied != 3 || len(embyMock.appliedTags) != 0 {
		t.Fatalf("tag dry run unexpected: %+v applied=%v err=%v", tagDry, embyMock.appliedTags, err)
	}
	tagReal, err := svc.ApplyEducationTags(context.Background(), ApplyEducationTagsRequest{
		UntaggedOnly: true,
		DryRun:       false,
	})
	if err != nil || tagReal.Applied != 3 || len(embyMock.appliedTags) != 3 {
		t.Fatalf("tag real run unexpected: %+v applied=%v err=%v", tagReal, embyMock.appliedTags, err)
	}
	loadedAfterTag, _ := svc.GetLatestReport()
	if loadedAfterTag.Summary.EducationUntagged != 0 || loadedAfterTag.EducationGroups[0].MissingTagCount != 0 {
		t.Fatalf("expected untagged count updated to 0, got summary=%d grp=%d",
			loadedAfterTag.Summary.EducationUntagged, loadedAfterTag.EducationGroups[0].MissingTagCount)
	}

	// 4. Test OrganizeEducationResources: dry-run then real with SQLite backup & hardlink transfer!
	orgDry, err := svc.OrganizeEducationResources(context.Background(), OrganizeEducationRequest{
		GroupKeys: []string{grp.GroupKey},
		DryRun:    true,
	})
	if err != nil || orgDry.Organized != 3 || orgDry.BackupPath != "" {
		t.Fatalf("education organize dry run unexpected: %+v err=%v", orgDry, err)
	}

	orgReal, err := svc.OrganizeEducationResources(context.Background(), OrganizeEducationRequest{
		GroupKeys: []string{grp.GroupKey},
		DryRun:    false,
	})
	if err != nil || orgReal.Organized != 3 || orgReal.Failed != 0 || orgReal.BackupPath == "" || !orgReal.EmbyRefreshed {
		t.Fatalf("education organize real run unexpected: %+v err=%v", orgReal, err)
	}
	expectedDst := filepath.Join(cfg.Organizer.EducationPath, "语言学习", "新概念英语第一册", "新概念英语第一册 第01课.mp4")
	if _, statErr := os.Stat(expectedDst); statErr != nil {
		t.Fatalf("expected organized education file at %s: %v", expectedDst, statErr)
	}
	recs, err := st.ListOrganizeRecords(20)
	if err != nil || len(recs) != 3 || recs[0].SourceType != "education_organize" {
		t.Fatalf("expected 3 education_organize records, got len=%d recs=%+v err=%v", len(recs), recs, err)
	}
}

type blockingEmby struct {
	fakeEmby
	entered chan struct{}
	release chan struct{}
}

func (b *blockingEmby) SyncLibrary(ctx context.Context, st *store.Store) ([]model.EmbyItem, error) {
	if b.entered != nil {
		select {
		case b.entered <- struct{}{}:
		default:
		}
	}
	if b.release != nil {
		select {
		case <-b.release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return b.fakeEmby.SyncLibrary(ctx, st)
}

func TestGetStatusFastIDPreservationAndGetLatestReportRaw(t *testing.T) {
	dir := t.TempDir()
	cfgMgr, err := config.NewManager(filepath.Join(dir, "config.yaml"))
	if err != nil {
		t.Fatalf("new config mgr: %v", err)
	}
	cfg := cfgMgr.Get()
	cfg.Emby.Enabled = true
	_ = cfgMgr.Update(cfg)

	st, err := store.Open(filepath.Join(dir, "audit.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	seed := &model.EmbyAuditReport{
		ID:         "audit-seed-001",
		StartedAt:  time.Now().Add(-2 * time.Minute),
		FinishedAt: time.Now().Add(-1 * time.Minute),
		Summary:    model.EmbyAuditSummary{TotalItems: 5, Headline: "seed headline"},
	}
	if err := st.SaveEmbyAuditReport(seed); err != nil {
		t.Fatalf("SaveEmbyAuditReport: %v", err)
	}

	embyMock := &blockingEmby{
		fakeEmby: fakeEmby{
			items: []model.EmbyItem{{ID: "m1", Name: "Inception", ItemType: "Movie", Year: "2010"}},
		},
		entered: make(chan struct{}, 1),
		release: make(chan struct{}),
	}
	svc := NewService(cfgMgr, st, embyMock, nil, nil, nil, nil)

	// 1. GetLatestReportRaw and GetLatestReportETag return matching content-hash ETag <id>-<16hex>.
	rawETag, rawBytes, err := svc.GetLatestReportRaw()
	if err != nil || !strings.HasPrefix(rawETag, "audit-seed-001-") || len(strings.TrimPrefix(rawETag, "audit-seed-001-")) != 16 || len(rawBytes) == 0 {
		t.Fatalf("GetLatestReportRaw unexpected: etag=%q len=%d err=%v", rawETag, len(rawBytes), err)
	}
	fastETag, err := svc.GetLatestReportETag()
	if err != nil || fastETag != rawETag {
		t.Fatalf("GetLatestReportETag = (%q, %v), want %q", fastETag, err, rawETag)
	}
	var decoded model.EmbyAuditReport
	if err := json.Unmarshal(rawBytes, &decoded); err != nil || decoded.Summary.Headline != "seed headline" {
		t.Fatalf("GetLatestReportRaw invalid json: decoded=%+v err=%v", decoded, err)
	}

	// Mutating the same report ID in-place MUST change its content-hash ETag.
	seed.Summary.Headline = "seed headline mutated"
	if err := st.SaveEmbyAuditReport(seed); err != nil {
		t.Fatalf("SaveEmbyAuditReport mutated: %v", err)
	}
	mutETag, err := svc.GetLatestReportETag()
	if err != nil || !strings.HasPrefix(mutETag, "audit-seed-001-") || mutETag == rawETag {
		t.Fatalf("expected ETag to change on in-place report mutation: before=%q after=%q err=%v", rawETag, mutETag, err)
	}
	mutRawETag, _, err := svc.GetLatestReportRaw()
	if err != nil || mutRawETag != mutETag {
		t.Fatalf("GetLatestReportRaw mutated etag = (%q, %v), want %q", mutRawETag, err, mutETag)
	}

	// 2. GetStatus loads and caches LatestReportID without unmarshaling report_json.
	st0 := svc.GetStatus()
	if st0.LatestReportID != "audit-seed-001" || st0.Running {
		t.Fatalf("initial GetStatus unexpected: %+v", st0)
	}

	// 3. StartAnalyzeAsync preserves LatestReportID while running!
	started, err := svc.StartAnalyzeAsync(AnalyzeOptions{SyncEmby: true})
	if err != nil {
		t.Fatalf("StartAnalyzeAsync: %v", err)
	}
	if !started.Running || started.LatestReportID != "audit-seed-001" {
		t.Fatalf("expected Running=true and preserved LatestReportID=audit-seed-001, got %+v", started)
	}
	<-embyMock.entered
	mid := svc.GetStatus()
	if !mid.Running || mid.LatestReportID != "audit-seed-001" {
		t.Fatalf("expected mid-run preserved LatestReportID=audit-seed-001, got %+v", mid)
	}
	close(embyMock.release)

	// Wait for background run to finish.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		cur := svc.GetStatus()
		if !cur.Running {
			if cur.LatestReportID == "" || cur.LatestReportID == "audit-seed-001" {
				t.Fatalf("expected updated LatestReportID after completion, got %+v", cur)
			}
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("timed out waiting for async audit to finish")
}

func TestLoadEmbyItemsForceSyncAndFallback(t *testing.T) {
	dir := t.TempDir()
	cfgMgr, err := config.NewManager(filepath.Join(dir, "config.yaml"))
	if err != nil {
		t.Fatalf("new config mgr: %v", err)
	}
	cfg := cfgMgr.Get()
	cfg.Emby.Enabled = true
	_ = cfgMgr.Update(cfg)

	st, err := store.Open(filepath.Join(dir, "audit.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	// Seed cached Emby items in SQLite.
	if err := st.ReplaceEmbyItems([]model.EmbyItem{
		{ID: "cached-1", Name: "CachedMovie", ItemType: "Movie", Year: "2020"},
	}); err != nil {
		t.Fatalf("ReplaceEmbyItems: %v", err)
	}

	// 1. forceSync=true uses live items directly when SyncLibrary succeeds.
	embyLive := &fakeEmby{
		items: []model.EmbyItem{
			{ID: "live-1", Name: "LiveMovie1", ItemType: "Movie", Year: "2024"},
			{ID: "live-2", Name: "LiveMovie2", ItemType: "Movie", Year: "2025"},
		},
	}
	svc := NewService(cfgMgr, st, embyLive, nil, nil, nil, nil)
	items, synced, warns, err := svc.loadEmbyItems(context.Background(), cfgMgr.ReadOnly(), true)
	if err != nil || !synced || len(items) != 2 || len(warns) != 0 {
		t.Fatalf("forceSync live unexpected: items=%d synced=%v warns=%v err=%v", len(items), synced, warns, err)
	}

	// 2. forceSync=true falls back to SQLite cache when SyncLibrary fails.
	embyFail := &fakeEmby{syncErr: errors.New("emby unreachable")}
	svcFail := NewService(cfgMgr, st, embyFail, nil, nil, nil, nil)
	fallbackItems, syncedFail, warnsFail, err := svcFail.loadEmbyItems(context.Background(), cfgMgr.ReadOnly(), true)
	if err != nil || syncedFail || len(fallbackItems) != 2 || len(warnsFail) == 0 {
		t.Fatalf("forceSync fallback unexpected: items=%d synced=%v warns=%v err=%v", len(fallbackItems), syncedFail, warnsFail, err)
	}
}

func TestSupplementBatchSingleLoadAndSingleSave(t *testing.T) {
	dir := t.TempDir()
	cfgMgr, err := config.NewManager(filepath.Join(dir, "config.yaml"))
	if err != nil {
		t.Fatalf("new config mgr: %v", err)
	}
	st, err := store.Open(filepath.Join(dir, "audit.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	rep := &model.EmbyAuditReport{
		ID:         "audit-batch-1",
		StartedAt:  time.Now(),
		FinishedAt: time.Now(),
		MissingSeries: []model.EmbyMissingSeries{
			{
				EmbyItemID: "ser-1", Title: "剧集A", Year: "2024", MediaType: model.MediaTypeTV, TMDBID: "1001",
				Seasons: []model.EmbySeasonGap{{Season: 1, ExpectedEpisodes: 10, MissingEpisodes: []int{3, 4}}},
			},
			{
				EmbyItemID: "ser-2", Title: "剧集B", Year: "2024", MediaType: model.MediaTypeTV, TMDBID: "1002",
				Seasons: []model.EmbySeasonGap{{Season: 1, ExpectedEpisodes: 8, MissingEpisodes: []int{5}}},
			},
			{
				EmbyItemID: "ser-3", Title: "剧集C", Year: "2023", MediaType: model.MediaTypeTV, TMDBID: "1003",
				Seasons: []model.EmbySeasonGap{{Season: 2, ExpectedEpisodes: 12, MissingEpisodes: []int{1, 2}}},
			},
		},
	}
	if err := st.SaveEmbyAuditReport(rep); err != nil {
		t.Fatalf("SaveEmbyAuditReport: %v", err)
	}

	subMock := &fakeSubSvc{nextID: 100}
	svc := NewService(cfgMgr, st, nil, nil, subMock, nil, nil)

	results, err := svc.SupplementBatch(context.Background(), []SupplementRequest{
		{EmbyItemID: "ser-1", Mode: "subscribe_only"},
		{EmbyItemID: "ser-2", Mode: "subscribe_and_search"},
		{EmbyItemID: "ser-1", Mode: "subscribe_only"}, // reuses subscription created in step 1 in memory!
		{EmbyItemID: "ser-3", Mode: "ignore"},
	})
	if err != nil {
		t.Fatalf("SupplementBatch: %v", err)
	}
	if len(results) != 4 {
		t.Fatalf("expected 4 results, got %d", len(results))
	}
	if subMock.listCalls != 1 {
		t.Fatalf("expected s.sub.List called ONCE for entire batch, got %d", subMock.listCalls)
	}
	if results[0].SubscriptionID == 0 || results[0].SubscriptionID != results[2].SubscriptionID {
		t.Fatalf("expected duplicate series in batch to reuse subscription ID, got %d vs %d", results[0].SubscriptionID, results[2].SubscriptionID)
	}
	if results[1].Status != "downloaded" || results[3].Status != "ignored" {
		t.Fatalf("unexpected batch statuses: %+v", results)
	}

	// Verify all report mutations were persisted cleanly in the single final save.
	saved, err := st.GetLatestEmbyAuditReport()
	if err != nil || saved == nil {
		t.Fatalf("GetLatestEmbyAuditReport: %v", err)
	}
	if saved.MissingSeries[0].SupplementStatus != "subscribed" ||
		saved.MissingSeries[1].SupplementStatus != "downloaded" ||
		saved.MissingSeries[2].SupplementStatus != "ignored" {
		t.Fatalf("unexpected persisted supplement states: %+v", saved.MissingSeries)
	}
}

type concurrentCountingEmby struct {
	fakeEmby
	delay       time.Duration
	inFlight    atomic.Int32
	maxInFlight atomic.Int32
}

func (c *concurrentCountingEmby) AddItemTags(ctx context.Context, itemID string, newTags []string) ([]string, error) {
	cur := c.inFlight.Add(1)
	for {
		prev := c.maxInFlight.Load()
		if cur <= prev || c.maxInFlight.CompareAndSwap(prev, cur) {
			break
		}
	}
	defer c.inFlight.Add(-1)
	if c.delay > 0 {
		select {
		case <-time.After(c.delay):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return c.fakeEmby.AddItemTags(ctx, itemID, newTags)
}

func TestApplyEducationTagsParallelDeterministicAndBatchDB(t *testing.T) {
	dir := t.TempDir()
	cfgMgr, err := config.NewManager(filepath.Join(dir, "config.yaml"))
	if err != nil {
		t.Fatalf("new config mgr: %v", err)
	}
	st, err := store.Open(filepath.Join(dir, "audit.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	const count = 12
	var dbItems []model.EmbyItem
	var eduItems []model.EmbyEducationItem
	for i := 0; i < count; i++ {
		id := fmt.Sprintf("edu-%02d", i)
		title := fmt.Sprintf("Python 课程 第%02d课", i+1)
		dbItems = append(dbItems, model.EmbyItem{ID: id, Name: title, ItemType: "Video"})
		eduItems = append(eduItems, model.EmbyEducationItem{
			EmbyItemID:    id,
			Title:         title,
			MissingTags:   true,
			SuggestedTags: []string{"教育", "编程", fmt.Sprintf("第%02d课", i+1)},
		})
	}
	// Insert a skipped item in the middle with no suggested tags to verify deterministic slot ordering.
	eduItems = append(eduItems, model.EmbyEducationItem{
		EmbyItemID:    "edu-skip",
		Title:         "无标签项",
		MissingTags:   true,
		SuggestedTags: nil,
	})
	if err := st.ReplaceEmbyItems(dbItems); err != nil {
		t.Fatalf("ReplaceEmbyItems: %v", err)
	}

	rep := &model.EmbyAuditReport{
		ID:         "audit-tags-1",
		StartedAt:  time.Now(),
		FinishedAt: time.Now(),
		Summary:    model.EmbyAuditSummary{EducationItemCount: len(eduItems), EducationUntagged: len(eduItems)},
		EducationGroups: []model.EmbyEducationGroup{
			{GroupKey: "python", Title: "Python 课程", Subject: "编程", ItemCount: len(eduItems), MissingTagCount: len(eduItems), Items: eduItems},
		},
	}
	if err := st.SaveEmbyAuditReport(rep); err != nil {
		t.Fatalf("SaveEmbyAuditReport: %v", err)
	}

	embyMock := &concurrentCountingEmby{delay: 15 * time.Millisecond}
	svc := NewService(cfgMgr, st, embyMock, nil, nil, nil, nil)

	res, err := svc.ApplyEducationTags(context.Background(), ApplyEducationTagsRequest{UntaggedOnly: true})
	if err != nil {
		t.Fatalf("ApplyEducationTags: %v", err)
	}
	if res.Total != count || res.Applied != count || res.Skipped != 1 || res.Failed != 0 {
		t.Fatalf("unexpected ApplyEducationTags counts: %+v", res)
	}
	if len(res.Items) != count+1 {
		t.Fatalf("expected %d outcomes, got %d", count+1, len(res.Items))
	}
	// Verify deterministic ordering matches input order exactly.
	for i := 0; i < count; i++ {
		wantID := fmt.Sprintf("edu-%02d", i)
		if res.Items[i].EmbyItemID != wantID || res.Items[i].Status != "applied" {
			t.Fatalf("outcome[%d] = %+v, want id=%s applied", i, res.Items[i], wantID)
		}
	}
	if res.Items[count].EmbyItemID != "edu-skip" || res.Items[count].Status != "skipped" {
		t.Fatalf("outcome[%d] = %+v, want edu-skip skipped", count, res.Items[count])
	}
	// Verify bounded concurrency <= 6 and > 1.
	if maxC := embyMock.maxInFlight.Load(); maxC < 2 || maxC > applyEducationTagWorkers {
		t.Fatalf("expected concurrency in [2..%d], got maxInFlight=%d", applyEducationTagWorkers, maxC)
	}

	// Verify BatchUpdateEmbyItemTags persisted tags for all 12 items in SQLite.
	persisted, err := st.ListEmbyItems("", 100)
	if err != nil || len(persisted) != count {
		t.Fatalf("ListEmbyItems: len=%d err=%v", len(persisted), err)
	}
	for _, it := range persisted {
		if len(it.Tags) != 3 {
			t.Fatalf("expected 3 persisted tags for %s, got %v", it.ID, it.Tags)
		}
	}

	// Test context cancellation handling (already-canceled context marks items failed without calling Emby).
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	// Reset report so items are untagged again.
	if err := st.SaveEmbyAuditReport(rep); err != nil {
		t.Fatalf("re-save rep: %v", err)
	}
	embyCanceled := &concurrentCountingEmby{}
	svcCanceled := NewService(cfgMgr, st, embyCanceled, nil, nil, nil, nil)
	resCancel, err := svcCanceled.ApplyEducationTags(canceledCtx, ApplyEducationTagsRequest{UntaggedOnly: true})
	if err != nil || resCancel.Failed != count || resCancel.Applied != 0 || len(embyCanceled.appliedTags) != 0 {
		t.Fatalf("canceled ApplyEducationTags unexpected: res=%+v applied=%d err=%v", resCancel, len(embyCanceled.appliedTags), err)
	}
}

type countingMTeam struct {
	mu          sync.Mutex
	inFlight    atomic.Int32
	maxInFlight atomic.Int32
	delay       time.Duration
	results     map[string][]model.MTeamTorrent
	calls       []string
}

func (c *countingMTeam) Search(ctx context.Context, keyword string, categories []string) ([]model.MTeamTorrent, error) {
	cur := c.inFlight.Add(1)
	for {
		prev := c.maxInFlight.Load()
		if cur <= prev || c.maxInFlight.CompareAndSwap(prev, cur) {
			break
		}
	}
	defer c.inFlight.Add(-1)

	c.mu.Lock()
	c.calls = append(c.calls, keyword)
	c.mu.Unlock()

	if c.delay > 0 {
		select {
		case <-time.After(c.delay):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	for k, v := range c.results {
		if strings.EqualFold(strings.TrimSpace(keyword), strings.TrimSpace(k)) {
			return append([]model.MTeamTorrent(nil), v...), nil
		}
	}
	return nil, nil
}
func (c *countingMTeam) GenDownloadURL(ctx context.Context, torrentIDOrURL string) (string, error) {
	return "", nil
}
func (c *countingMTeam) DownloadTorrentBytes(ctx context.Context, downloadURL string) ([]byte, error) {
	return nil, nil
}

func TestMTeamPreCheckClamp25ConcurrentAndNewRawOnly(t *testing.T) {
	dir := t.TempDir()
	cfgMgr, err := config.NewManager(filepath.Join(dir, "config.yaml"))
	if err != nil {
		t.Fatalf("new config mgr: %v", err)
	}
	cfg := cfgMgr.Get()
	cfg.Emby.Enabled = true
	cfg.MTeam.Enabled = true
	_ = cfgMgr.Update(cfg)

	st, err := store.Open(filepath.Join(dir, "audit.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	// Create 30 series each missing E02 (between E01 and E03).
	items := make([]model.EmbyItem, 30)
	for i := 0; i < 30; i++ {
		items[i] = model.EmbyItem{
			ID:       fmt.Sprintf("ser-%02d", i),
			Name:     fmt.Sprintf("测试剧集%02d", i),
			ItemType: "Series",
			Year:     "2024",
			Episodes: []string{"S01E01", "S01E03"},
		}
	}

	embyMock := &fakeEmby{items: items}
	mtMock := &countingMTeam{delay: 10 * time.Millisecond}
	svc := NewService(cfgMgr, st, embyMock, mtMock, nil, nil, nil)

	rep, err := svc.AnalyzeLibrary(context.Background(), AnalyzeOptions{
		SyncEmby:       true,
		CheckMTeam:     true,
		MaxMTeamChecks: 50, // exceeds cap of 25
		UseAI:          false,
	})
	if err != nil {
		t.Fatalf("AnalyzeLibrary: %v", err)
	}
	if rep.Summary.MissingSeriesCount != 30 {
		t.Fatalf("expected 30 missing series, got %d", rep.Summary.MissingSeriesCount)
	}
	if rep.Summary.MTeamCheckedCount != hardMaxMTeamChecks {
		t.Fatalf("expected MTeamCheckedCount clamped to %d, got %d", hardMaxMTeamChecks, rep.Summary.MTeamCheckedCount)
	}
	if maxC := mtMock.maxInFlight.Load(); maxC < 2 || maxC > mteamCheckWorkers {
		t.Fatalf("expected M-Team concurrency in [2..%d], got %d", mteamCheckWorkers, maxC)
	}

	// Verify searchMTeamForSeason matches on keyword #2 when keyword #1 returns non-matching items,
	// and accurately reports totalRawCount when no keyword matches.
	mtMulti := &countingMTeam{
		results: map[string][]model.MTeamTorrent{
			"测试剧集 S01": {
				{ID: "t1", Title: "WrongShow.S01E02.1080p", Seeders: 10},
			},
			"测试剧集": {
				{ID: "t1", Title: "WrongShow.S01E02.1080p", Seeders: 10}, // duplicate ID skipped
				{ID: "t2", Title: "测试剧集.S01E02.1080p.WEB-DL", SmallDescr: "测试剧集 第1季 第2集", Seeders: 25, Free: true},
			},
		},
	}
	svcMulti := NewService(cfgMgr, st, nil, mtMulti, nil, nil, nil)
	cands, avail, _, err := svcMulti.searchMTeamForSeason(context.Background(), cfgMgr.ReadOnly(), MTeamCheckRequest{
		Title:           "测试剧集",
		MediaType:       model.MediaTypeTV,
		Season:          1,
		MissingEpisodes: []int{2},
	})
	if err != nil || !avail || len(cands) != 1 || cands[0].TorrentID != "t2" {
		t.Fatalf("searchMTeamForSeason keyword #2 match unexpected: cands=%+v avail=%v err=%v", cands, avail, err)
	}

	mtMiss := &countingMTeam{
		results: map[string][]model.MTeamTorrent{
			"缺失剧 S01": {{ID: "x1", Title: "Other.S01E01"}},
			"缺失剧":     {{ID: "x1", Title: "Other.S01E01"}, {ID: "x2", Title: "Other.S01E02"}},
		},
	}
	svcMiss := NewService(cfgMgr, st, nil, mtMiss, nil, nil, nil)
	_, availMiss, msgMiss, err := svcMiss.searchMTeamForSeason(context.Background(), cfgMgr.ReadOnly(), MTeamCheckRequest{
		Title:           "缺失剧",
		MediaType:       model.MediaTypeTV,
		Season:          1,
		MissingEpisodes: []int{2},
	})
	if err != nil || availMiss || !strings.Contains(msgMiss, "2 条结果") {
		t.Fatalf("searchMTeamForSeason miss message unexpected: avail=%v msg=%q err=%v", availMiss, msgMiss, err)
	}
}

func TestFastEpisodeParserSubIndexLessonSortAndEducationMoveSize(t *testing.T) {
	// 1. Fast byte parser for SxxExx codes.
	validCases := []struct {
		code   string
		sn, ep int
	}{
		{"S01E01", 1, 1},
		{"s00e12", 0, 12},
		{" S10E105 ", 10, 105},
		{"S2E3", 2, 3},
	}
	for _, tc := range validCases {
		sn, ep, ok := parseSxxExxCode(tc.code)
		if !ok || sn != tc.sn || ep != tc.ep {
			t.Fatalf("parseSxxExxCode(%q) = (%d,%d,%v), want (%d,%d,true)", tc.code, sn, ep, ok, tc.sn, tc.ep)
		}
	}
	for _, bad := range []string{"", "S01E00", "S01E", "SE01", "S01E05x", "X01E01", "S999999999999E01"} {
		if _, _, ok := parseSxxExxCode(bad); ok {
			t.Fatalf("parseSxxExxCode(%q) expected false, got true", bad)
		}
	}

	// 2. activeSubIndex matches exact semantics of matchActiveSubscription.
	subs := []model.Subscription{
		{ID: 1, Title: "电影", MediaType: model.MediaTypeMovie, State: "active"},
		{ID: 2, Title: "旧剧", MediaType: model.MediaTypeTV, State: "completed", Season: 1},
		{ID: 3, Title: "暗黑", OriginalTitle: "Dark", TMDBID: "70523", MediaType: model.MediaTypeTV, State: "active", Season: 2},
		{ID: 4, Title: "暗黑", OriginalTitle: "Dark", MediaType: model.MediaTypeTV, State: "active", Season: 1},
	}
	subIdx := buildActiveSubIndex(subs)
	got := matchActiveSubscriptionWithIndex(
		model.EmbyItem{Name: "Dark", ItemType: "Series"},
		"70523",
		[]model.EmbySeasonGap{{Season: 2}},
		subIdx,
	)
	if got == nil || got.ID != 3 {
		t.Fatalf("expected sub #3 via TMDB+season match, got %+v", got)
	}
	gotS1 := matchActiveSubscriptionWithIndex(
		model.EmbyItem{Name: "暗黑", ItemType: "Series"},
		"",
		[]model.EmbySeasonGap{{Season: 1}},
		subIdx,
	)
	if gotS1 == nil || gotS1.ID != 4 {
		t.Fatalf("expected sub #4 via title+season match, got %+v", gotS1)
	}

	// 3. buildEducationGroups precomputed lesson sort orders 第1课, 第2课, 第10课 properly.
	groups := buildEducationGroups([]model.EmbyEducationItem{
		{EmbyItemID: "e10", Title: "数学思维 第10课", NormalizedTitle: "数学思维", Subject: "数学"},
		{EmbyItemID: "e2", Title: "数学思维 第2课", NormalizedTitle: "数学思维", Subject: "数学"},
		{EmbyItemID: "e1", Title: "数学思维 第1课", NormalizedTitle: "数学思维", Subject: "数学"},
		{EmbyItemID: "e4", Title: "数学思维 第4课", NormalizedTitle: "数学思维", Subject: "数学"},
	})
	if len(groups) != 1 || len(groups[0].Items) != 4 {
		t.Fatalf("unexpected groups: %+v", groups)
	}
	gotOrder := []string{groups[0].Items[0].EmbyItemID, groups[0].Items[1].EmbyItemID, groups[0].Items[2].EmbyItemID, groups[0].Items[3].EmbyItemID}
	if !reflect.DeepEqual(gotOrder, []string{"e1", "e2", "e4", "e10"}) {
		t.Fatalf("expected sorted lesson order [e1 e2 e4 e10], got %v", gotOrder)
	}
	if !strings.Contains(groups[0].MissingSummary, "E03") {
		t.Fatalf("expected missing lesson E03 summary, got %q", groups[0].MissingSummary)
	}

	// 4. OrganizeEducationResources in move mode captures exact FileSize before moving & co-transfers sidecars via SidecarCache.
	dir := t.TempDir()
	cfgMgr, err := config.NewManager(filepath.Join(dir, "config.yaml"))
	if err != nil {
		t.Fatalf("new config mgr: %v", err)
	}
	cfg := cfgMgr.Get()
	cfg.Server.DataDir = dir
	cfg.Emby.Enabled = false
	cfg.Organizer.EducationPath = filepath.Join(dir, "edu_out")
	cfg.Organizer.TransferMode = "move"
	_ = cfgMgr.Update(cfg)

	st, err := store.Open(filepath.Join(dir, "audit.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	rawDir := filepath.Join(dir, "raw")
	_ = os.MkdirAll(rawDir, 0o755)
	vid1 := filepath.Join(rawDir, "Lesson01.mp4")
	sub1 := filepath.Join(rawDir, "Lesson01.zh.srt")
	payload := []byte("0123456789-education-video")
	_ = os.WriteFile(vid1, payload, 0o644)
	_ = os.WriteFile(sub1, []byte("subtitle"), 0o644)

	eduRep := &model.EmbyAuditReport{
		ID:         "audit-edu-move",
		StartedAt:  time.Now(),
		FinishedAt: time.Now(),
		EducationGroups: []model.EmbyEducationGroup{
			{
				GroupKey: "math", Title: "奥数精讲", Subject: "数学",
				Items: []model.EmbyEducationItem{{EmbyItemID: "m1", Title: "Lesson01.mp4", Path: vid1}},
			},
		},
	}
	_ = st.SaveEmbyAuditReport(eduRep)

	svc := NewService(cfgMgr, st, nil, nil, nil, nil, nil)
	orgRes, err := svc.OrganizeEducationResources(context.Background(), OrganizeEducationRequest{})
	if err != nil || orgRes.Organized != 1 || orgRes.Failed != 0 {
		t.Fatalf("OrganizeEducationResources move unexpected: res=%+v err=%v", orgRes, err)
	}
	dstSub := filepath.Join(cfg.Organizer.EducationPath, "数学", "奥数精讲", "Lesson01.zh.srt")
	if _, statErr := os.Stat(dstSub); statErr != nil {
		t.Fatalf("expected sidecar moved to %s: %v", dstSub, statErr)
	}
	recs, err := st.ListOrganizeRecords(10)
	if err != nil || len(recs) != 1 || recs[0].FileSize != int64(len(payload)) {
		t.Fatalf("expected FileSize=%d captured before move, got recs=%+v err=%v", len(payload), recs, err)
	}
}

func TestRound2Perf_OOMBombGuardAndOmittedReportBloat(t *testing.T) {
	dir := t.TempDir()
	cfgMgr, err := config.NewManager(filepath.Join(dir, "config.yaml"))
	if err != nil {
		t.Fatalf("new config mgr: %v", err)
	}
	cfg := cfgMgr.Get()
	cfg.Emby.Enabled = true
	_ = cfgMgr.Update(cfg)

	st, err := store.Open(filepath.Join(dir, "audit.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	// Huge date-parsed episode outlier S01E20240901 must NEVER OOM or hang!
	embyMock := &fakeEmby{
		items: []model.EmbyItem{
			{
				// Without TMDB: S01 has outlier E20240901 -> skipped cleanly instead of allocating 20M ints.
				ID: "ser-outlier-notmdb", Name: "日期异常无刮削剧", ItemType: "Series", Year: "2024",
				Episodes: []string{"S01E01", "S01E02", "S01E20240901"},
			},
			{
				// With TMDB expected 5 eps + ongoing LastAirEpisode=4: outlier E20240901 capped to TMDB count (4), missing [3,4].
				ID: "ser-outlier-tmdb", Name: "日期异常有TMDB剧", ItemType: "Series", Year: "2024", TMDBID: "55501",
				Episodes: []string{"S01E01", "S01E02", "S01E20240901"},
			},
			{
				// Education series with outlier S01E20240901 AND normal S02 gap (E01, E03 -> missing E02).
				ID: "edu-outlier", Name: "新概念英语公开课", ItemType: "Series", LibraryName: "教育课程",
				Path:     "/media/education/新概念英语公开课",
				Episodes: []string{"S01E01", "S01E20240901", "S02E01", "S02E03"},
			},
		},
	}

	auditorMock := &fakeAuditor{
		tvDetails: map[string]*ai.TMDBTVDetails{
			"55501": {
				TMDBID: "55501", Name: "日期异常有TMDB剧", Status: "Returning Series", NumberOfSeasons: 1,
				LastAirSeason: 1, LastAirEpisode: 4,
				Seasons: []ai.TMDBSeasonInfo{
					{SeasonNumber: 1, EpisodeCount: 12, AirDate: "2024-01-01"},
				},
			},
		},
	}

	svc := NewService(cfgMgr, st, embyMock, nil, nil, nil, auditorMock)
	start := time.Now()
	rep, err := svc.AnalyzeLibrary(context.Background(), AnalyzeOptions{SyncEmby: true, UseAI: false})
	if err != nil {
		t.Fatalf("AnalyzeLibrary: %v", err)
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Fatalf("AnalyzeLibrary took too long (%v); outlier episode guard may have failed", elapsed)
	}

	// Only ser-outlier-tmdb should appear in MissingSeries with S01 missing [3, 4] (NOT 1..20240901!).
	if len(rep.MissingSeries) != 1 || rep.MissingSeries[0].EmbyItemID != "ser-outlier-tmdb" {
		t.Fatalf("unexpected MissingSeries: %+v", rep.MissingSeries)
	}
	gap := rep.MissingSeries[0].Seasons[0]
	if gap.ExpectedEpisodes != 4 || !reflect.DeepEqual(gap.MissingEpisodes, []int{3, 4}) {
		t.Fatalf("outlier TMDB gap = %+v, want expected=4 missing=[3 4]", gap)
	}
	if len(gap.ExistingEpisodes) != 0 {
		t.Fatalf("P1-8: EmbySeasonGap.ExistingEpisodes should not be populated, got %v", gap.ExistingEpisodes)
	}

	// Education item must skip S01 outlier expansion, still catch S02 missing [2], keep EpisodeCount=4, and omit Episodes slice!
	if len(rep.EducationGroups) != 1 || len(rep.EducationGroups[0].Items) != 1 {
		t.Fatalf("unexpected EducationGroups: %+v", rep.EducationGroups)
	}
	eduItem := rep.EducationGroups[0].Items[0]
	if eduItem.EpisodeCount != 4 {
		t.Fatalf("expected eduItem.EpisodeCount=4, got %d", eduItem.EpisodeCount)
	}
	if len(eduItem.Episodes) != 0 {
		t.Fatalf("P1-8: EmbyEducationItem.Episodes should not be populated, got %v", eduItem.Episodes)
	}
	if !reflect.DeepEqual(eduItem.MissingEpisodes, []int{2}) {
		t.Fatalf("expected eduItem.MissingEpisodes=[2] (S01 outlier skipped), got %v", eduItem.MissingEpisodes)
	}

	// Verify persisted report_json omits "existing_episodes" inside seasons and "episodes" inside education items.
	_, rawJSON, err := svc.GetLatestReportRaw()
	if err != nil {
		t.Fatalf("GetLatestReportRaw: %v", err)
	}
	var rawMap map[string]any
	if err := json.Unmarshal(rawJSON, &rawMap); err != nil {
		t.Fatalf("unmarshal rawJSON: %v", err)
	}
	seasonsRaw := rawMap["missing_series"].([]any)[0].(map[string]any)["seasons"].([]any)
	if _, hasExisting := seasonsRaw[0].(map[string]any)["existing_episodes"]; hasExisting {
		t.Fatalf("persisted season JSON must omit existing_episodes, got %v", seasonsRaw[0])
	}
	eduItemsRaw := rawMap["education_groups"].([]any)[0].(map[string]any)["items"].([]any)
	if _, hasEps := eduItemsRaw[0].(map[string]any)["episodes"]; hasEps {
		t.Fatalf("persisted education item JSON must omit episodes, got %v", eduItemsRaw[0])
	}

	// Verify compactIntRanges works identically for pre-sorted and unsorted slices without mutating caller slice.
	preSorted := []int{1, 2, 3, 5, 7, 8}
	if got := compactIntRanges(preSorted); got != "E01-E03, E05, E07-E08" {
		t.Fatalf("compactIntRanges(preSorted) = %q", got)
	}
	unsorted := []int{8, 2, 7, 1, 5, 3}
	if got := compactIntRanges(unsorted); got != "E01-E03, E05, E07-E08" {
		t.Fatalf("compactIntRanges(unsorted) = %q", got)
	}
	if !reflect.DeepEqual(unsorted, []int{8, 2, 7, 1, 5, 3}) {
		t.Fatalf("compactIntRanges mutated caller slice: %v", unsorted)
	}
}

type cancellingAuditor struct {
	fakeAuditor
	calls  atomic.Int32
	cancel context.CancelFunc
	onCall int32
}

func (a *cancellingAuditor) LookupTVDetails(ctx context.Context, title, origTitle, year, tmdbID string, forceRefresh bool) (*ai.TMDBTVDetails, bool, error) {
	n := a.calls.Add(1)
	if n == a.onCall && a.cancel != nil {
		a.cancel()
	}
	select {
	case <-time.After(15 * time.Millisecond):
	case <-ctx.Done():
		return nil, false, ctx.Err()
	}
	return nil, false, nil
}

type cancellingMTeam struct {
	countingMTeam
	calls  atomic.Int32
	cancel context.CancelFunc
	onCall int32
}

func (m *cancellingMTeam) Search(ctx context.Context, keyword string, categories []string) ([]model.MTeamTorrent, error) {
	n := m.calls.Add(1)
	if n == m.onCall && m.cancel != nil {
		m.cancel()
	}
	return m.countingMTeam.Search(ctx, keyword, categories)
}

func TestRound2Perf_CtxCancelDoesNotPersistCorruptedReport(t *testing.T) {
	dir := t.TempDir()
	cfgMgr, err := config.NewManager(filepath.Join(dir, "config.yaml"))
	if err != nil {
		t.Fatalf("new config mgr: %v", err)
	}
	cfg := cfgMgr.Get()
	cfg.Emby.Enabled = true
	cfg.MTeam.Enabled = true
	_ = cfgMgr.Update(cfg)

	st, err := store.Open(filepath.Join(dir, "audit.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	// Seed a known good report so we can assert cancellation never overwrites it.
	seed := &model.EmbyAuditReport{
		ID:         "audit-good-seed",
		StartedAt:  time.Now().Add(-5 * time.Minute),
		FinishedAt: time.Now().Add(-4 * time.Minute),
		Summary:    model.EmbyAuditSummary{Headline: "good-seed"},
	}
	if err := st.SaveEmbyAuditReport(seed); err != nil {
		t.Fatalf("SaveEmbyAuditReport seed: %v", err)
	}

	items := make([]model.EmbyItem, 20)
	for i := range items {
		items[i] = model.EmbyItem{
			ID: fmt.Sprintf("ser-%02d", i), Name: fmt.Sprintf("取消测试剧%02d", i),
			ItemType: "Series", Year: "2024", Episodes: []string{"S01E01", "S01E03"},
		}
	}

	// Case 1: Cancel midway through Phase 4 (series TMDB analysis).
	ctx4, cancel4 := context.WithCancel(context.Background())
	defer cancel4()
	aud4 := &cancellingAuditor{cancel: cancel4, onCall: 2}
	svc4 := NewService(cfgMgr, st, &fakeEmby{items: items}, nil, nil, nil, aud4)
	rep4, err4 := svc4.AnalyzeLibrary(ctx4, AnalyzeOptions{SyncEmby: true, UseAI: false})
	if !errors.Is(err4, context.Canceled) || rep4 != nil {
		t.Fatalf("Phase 4 cancel expected (nil, context.Canceled), got rep=%v err=%v", rep4, err4)
	}
	latestID, err := st.GetLatestEmbyAuditReportID()
	if err != nil || latestID != "audit-good-seed" {
		t.Fatalf("Phase 4 cancel must NOT persist partial report; latestID=%q err=%v", latestID, err)
	}

	// Case 2: Cancel midway through Phase 5 (M-Team pre-check).
	ctx5, cancel5 := context.WithCancel(context.Background())
	defer cancel5()
	mt5 := &cancellingMTeam{
		countingMTeam: countingMTeam{delay: 15 * time.Millisecond},
		cancel:        cancel5,
		onCall:        2,
	}
	svc5 := NewService(cfgMgr, st, &fakeEmby{items: items}, mt5, nil, nil, nil)
	rep5, err5 := svc5.AnalyzeLibrary(ctx5, AnalyzeOptions{SyncEmby: true, CheckMTeam: true, MaxMTeamChecks: 10, UseAI: false})
	if !errors.Is(err5, context.Canceled) || rep5 != nil {
		t.Fatalf("Phase 5 cancel expected (nil, context.Canceled), got rep=%v err=%v", rep5, err5)
	}
	latestID2, err := st.GetLatestEmbyAuditReportID()
	if err != nil || latestID2 != "audit-good-seed" {
		t.Fatalf("Phase 5 cancel must NOT persist partial report; latestID=%q err=%v", latestID2, err)
	}
}

type delayedThreadSafeSub struct {
	mu          sync.Mutex
	subs        []model.Subscription
	nextID      int64
	delay       time.Duration
}

func (d *delayedThreadSafeSub) List(state string) ([]model.Subscription, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]model.Subscription(nil), d.subs...), nil
}

func (d *delayedThreadSafeSub) AddOrUpdate(sub *model.Subscription) (int64, error) {
	if d.delay > 0 {
		time.Sleep(d.delay)
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if sub.ID == 0 {
		d.nextID++
		sub.ID = d.nextID
	}
	d.subs = append(d.subs, *sub)
	return sub.ID, nil
}

func (d *delayedThreadSafeSub) SearchSubscription(ctx context.Context, subID int64) (*subscribe.SubSearchResult, error) {
	return &subscribe.SubSearchResult{SubscriptionID: subID, Status: "downloaded", Downloaded: 1}, nil
}

func TestRound2Perf_ReportMuConcurrentMutationsPreserved(t *testing.T) {
	dir := t.TempDir()
	cfgMgr, err := config.NewManager(filepath.Join(dir, "config.yaml"))
	if err != nil {
		t.Fatalf("new config mgr: %v", err)
	}
	cfg := cfgMgr.Get()
	cfg.Server.DataDir = dir
	cfg.Emby.Enabled = true
	cfg.MTeam.Enabled = true
	cfg.Organizer.EducationPath = filepath.Join(dir, "edu_out")
	_ = cfgMgr.Update(cfg)

	st, err := store.Open(filepath.Join(dir, "audit.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	// Create education video file on disk for concurrent OrganizeEducationResources.
	rawEduFile := filepath.Join(dir, "raw_edu", "Course01.mp4")
	if err := os.MkdirAll(filepath.Dir(rawEduFile), 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if err := os.WriteFile(rawEduFile, []byte("course-video"), 0o644); err != nil {
		t.Fatalf("write: %v", err)
	}

	_ = st.ReplaceEmbyItems([]model.EmbyItem{
		{ID: "edu-1", Name: "Course01.mp4", ItemType: "Video", Path: rawEduFile},
	})

	rep := &model.EmbyAuditReport{
		ID:         "audit-concurrent-1",
		StartedAt:  time.Now(),
		FinishedAt: time.Now(),
		Summary:    model.EmbyAuditSummary{MissingSeriesCount: 2, EducationItemCount: 1, EducationUntagged: 1},
		MissingSeries: []model.EmbyMissingSeries{
			{
				EmbyItemID: "ser-a", Title: "并发剧A", MediaType: model.MediaTypeTV, TMDBID: "7001",
				Seasons: []model.EmbySeasonGap{{Season: 1, ExpectedEpisodes: 6, MissingEpisodes: []int{2}}},
			},
			{
				EmbyItemID: "ser-b", Title: "并发剧B", MediaType: model.MediaTypeTV, TMDBID: "7002",
				Seasons: []model.EmbySeasonGap{{Season: 1, ExpectedEpisodes: 8, MissingEpisodes: []int{3}}},
			},
		},
		EducationGroups: []model.EmbyEducationGroup{
			{
				GroupKey: "course", Title: "并发课程", Subject: "编程", ItemCount: 1, MissingTagCount: 1,
				Items: []model.EmbyEducationItem{
					{EmbyItemID: "edu-1", Title: "Course01.mp4", Path: rawEduFile, MissingTags: true, SuggestedTags: []string{"教育", "编程"}},
				},
			},
		},
	}
	if err := st.SaveEmbyAuditReport(rep); err != nil {
		t.Fatalf("SaveEmbyAuditReport: %v", err)
	}

	initialETag, err := st.GetLatestEmbyAuditReportETag()
	if err != nil {
		t.Fatalf("GetLatestEmbyAuditReportETag: %v", err)
	}

	embyMock := &concurrentCountingEmby{delay: 25 * time.Millisecond}
	mteamMock := &countingMTeam{
		delay: 25 * time.Millisecond,
		results: map[string][]model.MTeamTorrent{
			"并发剧A S01": {{ID: "t99", Title: "并发剧A.S01E02.1080p", Seeders: 20, Free: true}},
		},
	}
	subMock := &delayedThreadSafeSub{nextID: 50, delay: 25 * time.Millisecond}
	svc := NewService(cfgMgr, st, embyMock, mteamMock, subMock, nil, nil)

	// Launch 4 concurrent report-mutating operations whose I/O overlaps!
	var wg sync.WaitGroup
	errs := make(chan error, 4)

	wg.Add(4)
	go func() {
		defer wg.Done()
		_, e := svc.SearchMTeamForMissing(context.Background(), MTeamCheckRequest{EmbyItemID: "ser-a"})
		if e != nil {
			errs <- fmt.Errorf("SearchMTeamForMissing: %w", e)
		}
	}()
	go func() {
		defer wg.Done()
		_, e := svc.SupplementSeries(context.Background(), SupplementRequest{EmbyItemID: "ser-b", Mode: "subscribe_only"})
		if e != nil {
			errs <- fmt.Errorf("SupplementSeries: %w", e)
		}
	}()
	go func() {
		defer wg.Done()
		_, e := svc.ApplyEducationTags(context.Background(), ApplyEducationTagsRequest{UntaggedOnly: true})
		if e != nil {
			errs <- fmt.Errorf("ApplyEducationTags: %w", e)
		}
	}()
	go func() {
		defer wg.Done()
		_, e := svc.OrganizeEducationResources(context.Background(), OrganizeEducationRequest{})
		if e != nil {
			errs <- fmt.Errorf("OrganizeEducationResources: %w", e)
		}
	}()
	wg.Wait()
	close(errs)
	for e := range errs {
		t.Fatal(e)
	}

	// Reload final report: ALL 4 concurrent mutations MUST be preserved without any lost update!
	finalRep, err := svc.GetLatestReport()
	if err != nil || finalRep == nil {
		t.Fatalf("GetLatestReport: %v", err)
	}
	if !finalRep.MissingSeries[0].MTeamChecked || !finalRep.MissingSeries[0].MTeamAvailable {
		t.Fatalf("lost SearchMTeamForMissing update on ser-a: %+v", finalRep.MissingSeries[0])
	}
	if finalRep.MissingSeries[1].SupplementStatus != "subscribed" || !finalRep.MissingSeries[1].AlreadySubscribed {
		t.Fatalf("lost SupplementSeries update on ser-b: %+v", finalRep.MissingSeries[1])
	}
	eduFinal := finalRep.EducationGroups[0].Items[0]
	if !eduFinal.TagApplied || eduFinal.MissingTags || finalRep.Summary.EducationUntagged != 0 {
		t.Fatalf("lost ApplyEducationTags update on edu-1: item=%+v untagged=%d", eduFinal, finalRep.Summary.EducationUntagged)
	}
	if !eduFinal.Organized {
		t.Fatalf("lost OrganizeEducationResources update on edu-1: %+v", eduFinal)
	}
	finalETag, err := svc.GetLatestReportETag()
	if err != nil || finalETag == initialETag || !strings.HasPrefix(finalETag, "audit-concurrent-1-") {
		t.Fatalf("expected updated content ETag, initial=%q final=%q err=%v", initialETag, finalETag, err)
	}

	// Verify existingSubIndex O(1) lookup by TMDB/Title/OriginalTitle and upsert index update.
	subIdx := buildExistingSubIndex([]model.Subscription{
		{ID: 1, Title: "测试电影", MediaType: model.MediaTypeMovie, Season: 1},
		{ID: 2, Title: "暗黑", OriginalTitle: "Dark", MediaType: model.MediaTypeTV, Season: 1},
	})
	if got := subIdx.find("Dark", "", "", 1); got == nil || got.ID != 2 {
		t.Fatalf("existingSubIndex title lookup failed: %+v", got)
	}
	subIdx.upsert(model.Subscription{ID: 2, Title: "暗黑", OriginalTitle: "Dark", TMDBID: "70523", MediaType: model.MediaTypeTV, Season: 1})
	if got := subIdx.find("OtherName", "", "70523", 1); got == nil || got.ID != 2 {
		t.Fatalf("existingSubIndex TMDB lookup after upsert failed: %+v", got)
	}
	if got := subIdx.find("暗黑", "", "70523", 2); got != nil {
		t.Fatalf("existingSubIndex wrong season should return nil, got %+v", got)
	}
}

type fakeFullAuditor struct {
	fakeAuditor
	recognizeFn func(filename, parentDir string) model.AIAnalysisResult
	auditSubFn  func(subs []model.Subscription, mteamRuleMatched map[int64][]model.MTeamTorrent, mteamTotalCounts map[int64]int) ([]model.AISubscriptionAuditItem, int, bool, bool, error)
}

func (f *fakeFullAuditor) AnalyzeWithIndexes(_ context.Context, filename, parentDir string, _ *ai.EmbyIndex, _ *ai.SubIndex) (model.AIAnalysisResult, error) {
	if f.recognizeFn != nil {
		return f.recognizeFn(filename, parentDir), nil
	}
	return model.AIAnalysisResult{IsMedia: true, MediaType: model.MediaType("unknown")}, nil
}

func (f *fakeFullAuditor) AuditSubscriptions(
	_ context.Context,
	subs []model.Subscription,
	mteamRuleMatched map[int64][]model.MTeamTorrent,
	mteamTotalCounts map[int64]int,
	_ bool,
) ([]model.AISubscriptionAuditItem, int, bool, bool, error) {
	if f.auditSubFn != nil {
		return f.auditSubFn(subs, mteamRuleMatched, mteamTotalCounts)
	}
	return nil, 0, false, false, nil
}

func TestAnalyzeLibrary_UnrecognizedDetectionAndOrganize(t *testing.T) {
	dir := t.TempDir()
	unknownDir := filepath.Join(dir, "media", "未识别")
	movieDir := filepath.Join(dir, "media", "movies")
	tvDir := filepath.Join(dir, "media", "tv")
	animeDir := filepath.Join(dir, "media", "anime")
	eduDir := filepath.Join(dir, "media", "education")
	for _, d := range []string{unknownDir, movieDir, tvDir, animeDir, eduDir} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatalf("mkdir %s: %v", d, err)
		}
	}

	// Create real video files (> 1 KB) and a sidecar subtitle.
	bigBytes := make([]byte, 2048)
	// 1. Misplaced item inside Emby "未识别" library (even WITH a TMDB ID!)
	file1 := filepath.Join(unknownDir, "Doctor-X.FINAL.2024.1080p.mkv")
	sub1 := filepath.Join(unknownDir, "Doctor-X.FINAL.2024.1080p.srt")
	// 2. Unscraped movie in "电影" lacking TMDB & IMDb
	file2 := filepath.Join(movieDir, "RandomFilm.2023.1080p.mkv")
	// 3. Raw disk file in unknown_path NOT yet indexed by Emby
	file3 := filepath.Join(unknownDir, "Dune.Part.Two.2024.2160p.mkv")
	for _, p := range []string{file1, sub1, file2, file3} {
		if err := os.WriteFile(p, bigBytes, 0o644); err != nil {
			t.Fatalf("write %s: %v", p, err)
		}
	}

	cfgMgr, err := config.NewManager(filepath.Join(dir, "config.yaml"))
	if err != nil {
		t.Fatalf("new config mgr: %v", err)
	}
	cfg := cfgMgr.Get()
	cfg.Server.DataDir = dir
	cfg.Emby.Enabled = true
	cfg.AI.Enabled = true
	cfg.AI.APIKey = "sk-test"
	cfg.Organizer.MoviePath = movieDir
	cfg.Organizer.TVPath = tvDir
	cfg.Organizer.AnimePath = animeDir
	cfg.Organizer.EducationPath = eduDir
	cfg.Organizer.UnknownPath = unknownDir
	cfg.Organizer.TransferMode = "copy"
	cfg.Organizer.MinFileSizeMB = 0
	cfg.Organizer.EnableSecondaryCategory = false
	_ = cfgMgr.Update(cfg)

	st, err := store.Open(filepath.Join(dir, "unrec.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	embyMock := &fakeEmby{
		items: []model.EmbyItem{
			{
				ID: "emby-unrec-1", Name: "Doctor-X FINAL", ItemType: "Movie", Year: "2024", TMDBID: "123456",
				LibraryName: "未识别", Path: file1,
			},
			{
				ID: "emby-unscraped-2", Name: "RandomFilm", ItemType: "Movie", Year: "", TMDBID: "", IMDbID: "",
				LibraryName: "电影", Path: file2,
			},
			{
				// Normal scraped movie -> MUST NOT be flagged as unrecognized
				ID: "emby-ok-1", Name: "流浪地球2", ItemType: "Movie", Year: "2023", TMDBID: "842675",
				LibraryName: "电影", Path: filepath.Join(movieDir, "流浪地球2 (2023)", "流浪地球2.mkv"),
			},
			{
				// Non-film libraries -> MUST be excluded from unrecognized
				ID: "emby-music-1", Name: "Jay Chou Album", ItemType: "Video",
				LibraryName: "音乐", Path: filepath.Join(dir, "music", "track.mp4"),
			},
			{
				ID: "emby-bg-1", Name: "Ambient Rain", ItemType: "Video",
				LibraryName: "背景音", Path: filepath.Join(dir, "bg", "rain.mp4"),
			},
			{
				ID: "emby-edu-1", Name: "新概念英语第一册 第01课", ItemType: "Video",
				LibraryName: "教育", Path: filepath.Join(eduDir, "01.mp4"),
			},
		},
	}

	auditor := &fakeFullAuditor{
		recognizeFn: func(filename, parentDir string) model.AIAnalysisResult {
			switch {
			case strings.Contains(filename, "Doctor-X"):
				return model.AIAnalysisResult{
					IsMedia: true, MediaType: model.MediaTypeMovie, Title: "剧场版 X医生", Year: "2024",
					TMDBID: "123456", Resolution: "1080p", Confidence: 0.95, UsedAI: true, Reason: "AI+TMDB 识别成功",
				}
			case strings.Contains(filename, "RandomFilm"):
				return model.AIAnalysisResult{
					IsMedia: true, MediaType: model.MediaTypeMovie, Title: "随机电影", Year: "2023",
					TMDBID: "654321", Resolution: "1080p", Confidence: 0.90, UsedAI: true, Reason: "AI 识别",
				}
			case strings.Contains(filename, "Dune.Part.Two"):
				return model.AIAnalysisResult{
					IsMedia: true, MediaType: model.MediaTypeMovie, Title: "沙丘2", Year: "2024",
					TMDBID: "693134", Resolution: "2160p", Confidence: 0.98, UsedAI: true, Reason: "AI+TMDB 识别",
				}
			default:
				return model.AIAnalysisResult{IsMedia: true, MediaType: model.MediaType("unknown")}
			}
		},
	}

	svc := NewService(cfgMgr, st, embyMock, nil, nil, nil, auditor)
	rep, err := svc.AnalyzeLibrary(context.Background(), AnalyzeOptions{SyncEmby: true, CheckMTeam: false})
	if err != nil {
		t.Fatalf("AnalyzeLibrary failed: %v", err)
	}
	if rep.Summary.UnrecognizedCount != 3 || rep.Summary.UnrecognizedRecognizedCount != 3 {
		t.Fatalf("expected 3 unrecognized & 3 recognized, got summary=%+v items=%+v", rep.Summary, rep.UnrecognizedItems)
	}
	// Verify music/bg/edu/ok items were excluded.
	seenIDs := map[string]model.EmbyUnrecognizedItem{}
	for _, it := range rep.UnrecognizedItems {
		seenIDs[it.EmbyItemID] = it
	}
	if _, ok := seenIDs["emby-unrec-1"]; !ok {
		t.Fatalf("expected emby-unrec-1 (in 未识别 lib even with TMDB ID) in unrecognized_items: %+v", rep.UnrecognizedItems)
	}
	if _, ok := seenIDs["emby-unscraped-2"]; !ok {
		t.Fatalf("expected emby-unscraped-2 (no TMDB/IMDb) in unrecognized_items: %+v", rep.UnrecognizedItems)
	}
	diskKey := "disk:" + filepath.Clean(file3)
	if _, ok := seenIDs[diskKey]; !ok {
		t.Fatalf("expected unindexed disk file %q in unrecognized_items: %+v", diskKey, rep.UnrecognizedItems)
	}
	for _, excluded := range []string{"emby-ok-1", "emby-music-1", "emby-bg-1", "emby-edu-1"} {
		if _, found := seenIDs[excluded]; found {
			t.Fatalf("item %q must be excluded from unrecognized_items", excluded)
		}
	}

	// 1. Dry-Run organize must NOT modify files or refresh Emby.
	dryRes, err := svc.OrganizeUnrecognizedItems(context.Background(), OrganizeUnrecognizedRequest{
		ItemIDs: []string{"emby-unrec-1"},
		DryRun:  true,
	})
	if err != nil {
		t.Fatalf("DryRun OrganizeUnrecognizedItems failed: %v", err)
	}
	if !dryRes.DryRun || dryRes.Organized != 1 || dryRes.EmbyRefreshed {
		t.Fatalf("unexpected dry-run result: %+v", dryRes)
	}
	if _, err := os.Stat(file1); err != nil {
		t.Fatalf("dry-run must not remove source file: %v", err)
	}

	// 2. Real organize moves/copies file + sidecar, creates SQLite backup, quarantines misplaced source, logs OrganizeRecord, refreshes Emby, and patches latest report.
	realRes, err := svc.OrganizeUnrecognizedItems(context.Background(), OrganizeUnrecognizedRequest{
		ItemIDs: []string{"emby-unrec-1", diskKey},
		DryRun:  false,
	})
	if err != nil {
		t.Fatalf("Real OrganizeUnrecognizedItems failed: %v", err)
	}
	if realRes.DryRun || realRes.Organized != 2 || realRes.Failed != 0 || !realRes.EmbyRefreshed || realRes.BackupPath == "" {
		t.Fatalf("unexpected real organize result: %+v", realRes)
	}
	if realRes.Quarantined != 2 {
		t.Fatalf("expected 2 misplaced source files quarantined from unknown_path, got %+v", realRes)
	}
	for _, out := range realRes.Items {
		if out.Status != "success" {
			t.Fatalf("expected item success: %+v", out)
		}
		if _, err := os.Stat(out.TargetPath); err != nil {
			t.Fatalf("expected organized target file at %s: %v", out.TargetPath, err)
		}
		if out.QuarantinePath == "" {
			t.Fatalf("expected quarantine path recorded for %+v", out)
		}
		if _, err := os.Stat(out.QuarantinePath); err != nil {
			t.Fatalf("expected quarantined source at %s: %v", out.QuarantinePath, err)
		}
	}
	// Check sidecar subtitle was also transferred beside file1's target.
	targetSub := strings.TrimSuffix(realRes.Items[0].TargetPath, filepath.Ext(realRes.Items[0].TargetPath)) + ".srt"
	if _, err := os.Stat(targetSub); err != nil {
		t.Fatalf("expected sidecar subtitle at %s: %v", targetSub, err)
	}
	if embyMock.refreshCalls != 1 {
		t.Fatalf("expected Emby RefreshLibrary called once, got %d", embyMock.refreshCalls)
	}

	// Verify OrganizeRecord persisted with source_type="emby_unrecognized".
	recs, err := st.ListOrganizeRecords(10)
	if err != nil || len(recs) < 2 {
		t.Fatalf("expected organize records persisted, got len=%d err=%v", len(recs), err)
	}
	unrecRecCount := 0
	for _, r := range recs {
		if r.SourceType == "emby_unrecognized" && r.Status == "success" {
			unrecRecCount++
		}
	}
	if unrecRecCount != 2 {
		t.Fatalf("expected 2 emby_unrecognized success records, got %d (%+v)", unrecRecCount, recs)
	}

	// Verify latest report patched Organized=true for both items.
	latestRep, err := svc.GetLatestReport()
	if err != nil || latestRep == nil {
		t.Fatalf("GetLatestReport failed: %v", err)
	}
	organizedFlagged := 0
	for _, it := range latestRep.UnrecognizedItems {
		if it.EmbyItemID == "emby-unrec-1" || it.EmbyItemID == diskKey {
			if !it.Organized {
				t.Fatalf("expected latest report item %s marked Organized=true: %+v", it.EmbyItemID, it)
			}
			organizedFlagged++
		}
	}
	if organizedFlagged != 2 {
		t.Fatalf("expected 2 items patched Organized=true, got %d", organizedFlagged)
	}
}

func TestAuditSubscriptions_ReadOnlyMTeamAndPersistence(t *testing.T) {
	dir := t.TempDir()
	cfgMgr, err := config.NewManager(filepath.Join(dir, "config.yaml"))
	if err != nil {
		t.Fatalf("new config mgr: %v", err)
	}
	cfg := cfgMgr.Get()
	cfg.MTeam.Enabled = true
	cfg.AI.Enabled = true
	cfg.AI.APIKey = "sk-test"
	_ = cfgMgr.Update(cfg)

	st, err := store.Open(filepath.Join(dir, "subaudit.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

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
	// Completed subscription should be skipped by default when SubscriptionIDs is empty.
	_, err = st.UpsertSubscription(&model.Subscription{
		Title:     "已完成电影",
		Year:      "2020",
		MediaType: model.MediaTypeMovie,
		Source:    "douban",
		State:     "completed",
	})
	if err != nil {
		t.Fatalf("seed completed sub: %v", err)
	}

	mteamMock := &fakeMTeam{
		results: map[string][]model.MTeamTorrent{
			"沙丘": {
				{ID: "t-bad", Title: "沙丘.Dune.2021.Fake.1080p.WEB-DL", Seeders: 50, Free: true},
				{ID: "t-ok", Title: "沙丘.Dune.2021.2160p.BluRay", Seeders: 80, Free: true},
			},
		},
	}

	var seenMatchedCount int
	auditor := &fakeFullAuditor{
		auditSubFn: func(subs []model.Subscription, mteamRuleMatched map[int64][]model.MTeamTorrent, mteamTotalCounts map[int64]int) ([]model.AISubscriptionAuditItem, int, bool, bool, error) {
			if len(subs) != 1 || subs[0].ID != sub1ID {
				t.Errorf("expected only active sub1ID=%d audited, got %+v", sub1ID, subs)
			}
			seenMatchedCount = len(mteamRuleMatched[sub1ID])
			return []model.AISubscriptionAuditItem{
				{
					SubscriptionID:         sub1ID,
					Title:                  "沙丘",
					Year:                   "2021",
					MediaType:              model.MediaTypeMovie,
					Source:                 "douban",
					Status:                 "mismatch",
					Summary:                "拦截了 1 个错配种子",
					HasSuggestion:          true,
					SuggestedOriginalTitle: "Dune",
					MTeamChecked:           true,
					MTeamTotal:             mteamTotalCounts[sub1ID],
					MTeamRuleMatched:       seenMatchedCount,
					MTeamVerifiedOK:        1,
					MTeamRejected:          1,
				},
			}, 2, true, true, nil
		},
	}

	svc := NewService(cfgMgr, st, nil, mteamMock, nil, nil, auditor)
	report, err := svc.AuditSubscriptions(context.Background(), SubscriptionAuditRequest{
		CheckMTeam:   true,
		ForceRefresh: true,
	})
	if err != nil {
		t.Fatalf("AuditSubscriptions failed: %v", err)
	}
	if seenMatchedCount == 0 {
		t.Fatal("expected read-only M-Team search to feed matched candidates into auditor")
	}
	if report.TotalChecked != 1 || report.MismatchCount != 1 || report.RejectedTorrents != 1 || !report.UsedAI || !report.UsedTMDB {
		t.Fatalf("unexpected subscription audit report: %+v", report)
	}

	// Fresh service instance backed by same SQLite store should retrieve cached latest report.
	svc2 := NewService(cfgMgr, st, nil, mteamMock, nil, nil, auditor)
	loaded, err := svc2.GetLatestSubscriptionAudit()
	if err != nil || loaded == nil || loaded.TotalChecked != 1 || loaded.MismatchCount != 1 {
		t.Fatalf("expected persisted subscription audit report from SQLite KV, got %+v err=%v", loaded, err)
	}
}

type fakeAuditMediaIndexer struct {
	mu    sync.Mutex
	calls []struct {
		rec      model.OrganizeRecord
		analysis model.AIAnalysisResult
	}
}

func (f *fakeAuditMediaIndexer) IndexOrganizedFile(_ context.Context, rec model.OrganizeRecord, analysis model.AIAnalysisResult) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, struct {
		rec      model.OrganizeRecord
		analysis model.AIAnalysisResult
	}{rec: rec, analysis: analysis})
	return nil
}

func (f *fakeAuditMediaIndexer) snapshot() []struct {
	rec      model.OrganizeRecord
	analysis model.AIAnalysisResult
} {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]struct {
		rec      model.OrganizeRecord
		analysis model.AIAnalysisResult
	}, len(f.calls))
	copy(out, f.calls)
	return out
}

func TestEmbyFreeMode_SyncLocalCatalogAndMediaIndexer(t *testing.T) {
	dir := t.TempDir()
	cfgMgr, err := config.NewManager(filepath.Join(dir, "config.yaml"))
	if err != nil {
		t.Fatalf("new config mgr: %v", err)
	}
	movieDir := filepath.Join(dir, "media", "movies")
	tvDir := filepath.Join(dir, "media", "tv")
	animeDir := filepath.Join(dir, "media", "anime")
	eduDir := filepath.Join(dir, "media", "education")
	unknownDir := filepath.Join(dir, "media", "unknown")
	for _, p := range []string{movieDir, tvDir, animeDir, eduDir, unknownDir} {
		if err := os.MkdirAll(p, 0o755); err != nil {
			t.Fatalf("mkdir %s: %v", p, err)
		}
	}

	cfg := cfgMgr.Get()
	cfg.Server.DataDir = dir
	cfg.Emby.Enabled = false
	cfg.Emby.AutoRefresh = false
	cfg.Media.Enabled = true
	cfg.Organizer.MoviePath = movieDir
	cfg.Organizer.TVPath = tvDir
	cfg.Organizer.AnimePath = animeDir
	cfg.Organizer.EducationPath = eduDir
	cfg.Organizer.UnknownPath = unknownDir
	cfg.Organizer.TransferMode = "hardlink"
	cfg.Organizer.EnableSecondaryCategory = true
	if err := cfgMgr.Update(cfg); err != nil {
		t.Fatalf("update config: %v", err)
	}

	st, err := store.Open(filepath.Join(dir, "audit.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	eduSrc := filepath.Join(dir, "raw_edu", "奥数思维 第1课.mp4")
	if err := os.MkdirAll(filepath.Dir(eduSrc), 0o755); err != nil {
		t.Fatalf("mkdir raw_edu: %v", err)
	}
	if err := os.WriteFile(eduSrc, []byte("education-video-payload"), 0o644); err != nil {
		t.Fatalf("write eduSrc: %v", err)
	}
	unrecSrc := filepath.Join(unknownDir, "Inception.2010.1080p.BluRay.mkv")
	if err := os.WriteFile(unrecSrc, []byte("inception-video-payload"), 0o644); err != nil {
		t.Fatalf("write unrecSrc: %v", err)
	}

	localCatalog := &fakeEmby{
		items: []model.EmbyItem{
			{
				ID:       "local-series-1",
				Name:     "庆余年",
				ItemType: "Series",
				Year:     "2019",
				Path:     filepath.Join(tvDir, "国产剧", "庆余年 (2019)"),
				Episodes: []string{"S01E01", "S01E02"},
			},
		},
		extraVideos: []model.EmbyItem{
			{
				ID:          "local-edu-1",
				Name:        "奥数思维 第1课",
				ItemType:    "Video",
				Path:        eduSrc,
				LibraryName: "教育",
			},
		},
	}
	indexer := &fakeAuditMediaIndexer{}
	svc := NewService(cfgMgr, st, localCatalog, nil, nil, nil, nil)
	svc.SetMediaIndexer(indexer)

	// 1. AnalyzeLibrary with emby.enabled=false && media.enabled=true MUST sync local catalog & extra videos.
	report, err := svc.AnalyzeLibrary(context.Background(), AnalyzeOptions{
		SyncEmby: true,
		UseAI:    false,
	})
	if err != nil {
		t.Fatalf("AnalyzeLibrary emby-free failed: %v", err)
	}
	if !report.SyncedFromEmby || localCatalog.syncCalls != 1 || localCatalog.extraCalls != 1 {
		t.Fatalf("expected local catalog syncCalls=1 extraCalls=1 SyncedFromEmby=true, got synced=%v sync=%d extra=%d",
			report.SyncedFromEmby, localCatalog.syncCalls, localCatalog.extraCalls)
	}
	if report.Summary.TotalItems != 2 || len(report.EducationGroups) == 0 {
		t.Fatalf("expected 2 synced items including education video, got summary=%+v eduGroups=%+v",
			report.Summary, report.EducationGroups)
	}

	// 2. OrganizeEducationResources must NOT index/refresh on dry-run, and MUST invoke MediaIndexer + RefreshLibrary on real run.
	dryEduRes, err := svc.OrganizeEducationResources(context.Background(), OrganizeEducationRequest{DryRun: true})
	if err != nil || dryEduRes.Organized != 1 || dryEduRes.EmbyRefreshed {
		t.Fatalf("dry-run OrganizeEducationResources unexpected: res=%+v err=%v", dryEduRes, err)
	}
	if got := len(indexer.snapshot()); got != 0 {
		t.Fatalf("expected 0 indexer calls during dry-run education organize, got %d", got)
	}

	eduRes, err := svc.OrganizeEducationResources(context.Background(), OrganizeEducationRequest{DryRun: false})
	if err != nil || eduRes.Organized != 1 || eduRes.Failed != 0 || !eduRes.EmbyRefreshed {
		t.Fatalf("OrganizeEducationResources emby-free unexpected: res=%+v err=%v", eduRes, err)
	}
	callsAfterEdu := indexer.snapshot()
	if len(callsAfterEdu) != 1 || callsAfterEdu[0].rec.SourceType != "education_organize" || callsAfterEdu[0].rec.Status != "success" || callsAfterEdu[0].analysis.MediaType != model.MediaTypeOther {
		t.Fatalf("expected 1 MediaIndexer call after education organize, got %+v", callsAfterEdu)
	}
	if localCatalog.refreshCalls != 1 {
		t.Fatalf("expected RefreshLibrary called once after education organize in media-enabled mode, got %d", localCatalog.refreshCalls)
	}

	// 3. OrganizeUnrecognizedItems must invoke MediaIndexer + RefreshLibrary in emby-free mode.
	unrecReport := &model.EmbyAuditReport{
		ID:         "audit-unrec-emby-free",
		StartedAt:  time.Now(),
		FinishedAt: time.Now(),
		UnrecognizedItems: []model.EmbyUnrecognizedItem{
			{
				EmbyItemID:     "local-unrec-1",
				RawTitle:       "Inception.2010.1080p.BluRay",
				SourcePath:     unrecSrc,
				Recognized:     true,
				SuggestedTitle: "Inception",
				Year:           "2010",
				MediaType:      model.MediaTypeMovie,
				NeedsMove:      true,
			},
		},
	}
	if err := st.SaveEmbyAuditReport(unrecReport); err != nil {
		t.Fatalf("SaveEmbyAuditReport: %v", err)
	}

	dryUnrecRes, err := svc.OrganizeUnrecognizedItems(context.Background(), OrganizeUnrecognizedRequest{DryRun: true})
	if err != nil || dryUnrecRes.Organized != 1 || dryUnrecRes.EmbyRefreshed {
		t.Fatalf("dry-run OrganizeUnrecognizedItems unexpected: res=%+v err=%v", dryUnrecRes, err)
	}
	if got := len(indexer.snapshot()); got != 1 {
		t.Fatalf("expected no extra indexer calls during dry-run unrecognized organize, got %d", got)
	}

	unrecRes, err := svc.OrganizeUnrecognizedItems(context.Background(), OrganizeUnrecognizedRequest{DryRun: false})
	if err != nil || unrecRes.Organized != 1 || unrecRes.Failed != 0 || !unrecRes.EmbyRefreshed {
		t.Fatalf("OrganizeUnrecognizedItems emby-free unexpected: res=%+v err=%v", unrecRes, err)
	}
	callsAfterUnrec := indexer.snapshot()
	if len(callsAfterUnrec) != 2 || callsAfterUnrec[1].rec.SourceType != "emby_unrecognized" || callsAfterUnrec[1].rec.Status != "success" || callsAfterUnrec[1].analysis.Title != "Inception" {
		t.Fatalf("expected second MediaIndexer call for unrecognized organize, got %+v", callsAfterUnrec)
	}
	if localCatalog.refreshCalls != 2 {
		t.Fatalf("expected RefreshLibrary called twice (edu + unrecognized), got %d", localCatalog.refreshCalls)
	}

	// 4. When BOTH emby.enabled=false AND media.enabled=false, AnalyzeLibrary must NOT call SyncLibrary or FetchLibraryExtraVideos.
	cfg2 := cfgMgr.Get()
	cfg2.Emby.Enabled = false
	cfg2.Media.Enabled = false
	if err := cfgMgr.Update(cfg2); err != nil {
		t.Fatalf("disable both emby & media: %v", err)
	}
	prevSync, prevExtra := localCatalog.syncCalls, localCatalog.extraCalls
	repOff, err := svc.AnalyzeLibrary(context.Background(), AnalyzeOptions{SyncEmby: true, UseAI: false})
	if err != nil {
		t.Fatalf("AnalyzeLibrary both disabled: %v", err)
	}
	if repOff.SyncedFromEmby || localCatalog.syncCalls != prevSync || localCatalog.extraCalls != prevExtra {
		t.Fatalf("expected 0 catalog sync/extra calls when both Emby & Media disabled, got synced=%v sync=%d->%d extra=%d->%d",
			repOff.SyncedFromEmby, prevSync, localCatalog.syncCalls, prevExtra, localCatalog.extraCalls)
	}
}

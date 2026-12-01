package organizer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"

	"velabox/internal/ai"
	"velabox/internal/config"
	"velabox/internal/emby"
	"velabox/internal/model"
	"velabox/internal/qb"
	"velabox/internal/store"
)

// Compile-time checks that *emby.Client satisfies EmbyProvider, tryMediaRefresher, and itemRefresher.
var (
	_ EmbyProvider      = (*emby.Client)(nil)
	_ tryMediaRefresher = (*emby.Client)(nil)
	_ itemRefresher     = (*emby.Client)(nil)
)

type mockEmby struct {
	items        []model.EmbyItem
	syncCalls    int
	refreshedBy  []string
	fullRefresh  int
	refreshError error
}

func (m *mockEmby) SyncLibrary(ctx context.Context, st *store.Store) ([]model.EmbyItem, error) {
	m.syncCalls++
	if st != nil && len(m.items) > 0 {
		_ = st.ReplaceEmbyItems(m.items)
	}
	return m.items, nil
}

func (m *mockEmby) RefreshByMedia(ctx context.Context, mediaType model.MediaType, title, year string) error {
	m.refreshedBy = append(m.refreshedBy, string(mediaType)+":"+title+":"+year)
	return m.refreshError
}

func (m *mockEmby) RefreshLibrary(ctx context.Context) error {
	m.fullRefresh++
	return nil
}

type mockQB struct {
	files   map[string][]model.QBTorrentFile
	mapFrom string
	mapTo   string
	mapErr  error
}

func (q *mockQB) ListTorrents(ctx context.Context) ([]model.QBTorrent, error) {
	return nil, nil
}

func (q *mockQB) GetTorrentFiles(ctx context.Context, hash string) ([]model.QBTorrentFile, error) {
	return q.files[hash], nil
}

func (q *mockQB) MapPath(qbPath string) (string, error) {
	if q.mapErr != nil {
		return "", q.mapErr
	}
	if q.mapFrom != "" && strings.HasPrefix(qbPath, q.mapFrom) {
		return filepath.Join(q.mapTo, strings.TrimPrefix(qbPath, q.mapFrom)), nil
	}
	return qbPath, nil
}

func writeFileBytes(t *testing.T, path string, data []byte) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", path, err)
	}
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

func TestPlanTargetPathEmbyAlignmentAndSafety(t *testing.T) {
	root := t.TempDir()
	movieRoot := filepath.Join(root, "movies")
	tvRoot := filepath.Join(root, "tv")
	animeRoot := filepath.Join(root, "anime")

	cfg := config.OrganizerConfig{
		MoviePath:               movieRoot,
		TVPath:                  tvRoot,
		AnimePath:               animeRoot,
		EnableSecondaryCategory: true,
	}

	// 1. Movie with resolution & secondary category
	gotMovie, secCat, err := PlanTargetPath(cfg, model.AIAnalysisResult{
		IsMedia:           true,
		MediaType:         model.MediaTypeMovie,
		Title:             "流浪地球2",
		Year:              "2023",
		Resolution:        "2160p",
		SecondaryCategory: "华语电影",
	}, ".mkv", nil)
	if err != nil {
		t.Fatalf("PlanTargetPath movie: %v", err)
	}
	wantMovie := filepath.Join(movieRoot, "华语电影", "流浪地球2 (2023)", "流浪地球2 (2023) - 2160p.mkv")
	if gotMovie != wantMovie || secCat != "华语电影" {
		t.Fatalf("got (%q, %q), want (%q, 华语电影)", gotMovie, secCat, wantMovie)
	}

	// 2. Movie without resolution omits resolution suffix cleanly
	gotMovieNoRes, _, err := PlanTargetPath(cfg, model.AIAnalysisResult{
		IsMedia:   true,
		MediaType: model.MediaTypeMovie,
		Title:     "Inception",
		Year:      "2010",
	}, ".mp4", nil)
	if err != nil {
		t.Fatalf("PlanTargetPath movie no res: %v", err)
	}
	wantMovieNoRes := filepath.Join(movieRoot, "外语电影", "Inception (2010)", "Inception (2010).mp4")
	if gotMovieNoRes != wantMovieNoRes {
		t.Fatalf("got %q, want %q", gotMovieNoRes, wantMovieNoRes)
	}

	// 3. Emby folder alignment: reuse exact existing Emby show folder (even when mediaType initially tv!)
	existingEmby := []model.EmbyItem{
		{
			ID:       "ser-206484",
			Name:     "诛仙",
			ItemType: "Series",
			Year:     "2022",
			TMDBID:   "206484",
			Path:     filepath.Join(animeRoot, "国漫", "诛仙 (2022)"),
		},
	}
	gotEp, epSec, err := PlanTargetPath(cfg, model.AIAnalysisResult{
		IsMedia:   true,
		MediaType: model.MediaTypeTV,
		Title:     "诛仙",
		Year:      "2022",
		TMDBID:    "206484",
		Season:    4,
		Episode:   5,
	}, ".mkv", existingEmby)
	if err != nil {
		t.Fatalf("PlanTargetPath aligned anime: %v", err)
	}
	wantEp := filepath.Join(animeRoot, "国漫", "诛仙 (2022)", "Season 4", "诛仙 - S04E05 - 第5集.mkv")
	if gotEp != wantEp || epSec != "国漫" {
		t.Fatalf("got (%q, %q), want (%q, 国漫)", gotEp, epSec, wantEp)
	}

	// 4. Anime falls back to TVPath if AnimePath is empty
	cfgNoAnime := cfg
	cfgNoAnime.AnimePath = ""
	cfgNoAnime.EnableSecondaryCategory = false
	gotFallback, _, err := PlanTargetPath(cfgNoAnime, model.AIAnalysisResult{
		IsMedia:   true,
		MediaType: model.MediaTypeAnime,
		Title:     "葬送的芙莉莲",
		Year:      "2023",
		Season:    1,
		Episode:   12,
	}, ".mkv", nil)
	if err != nil {
		t.Fatalf("PlanTargetPath anime fallback: %v", err)
	}
	wantFallback := filepath.Join(tvRoot, "葬送的芙莉莲 (2023)", "Season 1", "葬送的芙莉莲 - S01E12 - 第12集.mkv")
	if gotFallback != wantFallback {
		t.Fatalf("got %q, want %q", gotFallback, wantFallback)
	}

	// 5. Reject missing episode on TV and reject unsafe extension traversal
	if _, _, err := PlanTargetPath(cfg, model.AIAnalysisResult{
		IsMedia: true, MediaType: model.MediaTypeTV, Title: "Test", Season: 1, Episode: 0,
	}, ".mkv", nil); err == nil {
		t.Fatalf("expected error for missing TV episode")
	}
	if _, _, err := PlanTargetPath(cfg, model.AIAnalysisResult{
		IsMedia: true, MediaType: model.MediaTypeMovie, Title: "Test", Year: "2024",
	}, "/../../evil", nil); err == nil {
		t.Fatalf("expected error for traversal extension")
	}
}

func TestTransferFileProtectionEXDEVSidecarsAndQuarantine(t *testing.T) {
	root := t.TempDir()
	srcDir := filepath.Join(root, "downloads")
	dstDir := filepath.Join(root, "emby")

	srcVideo := filepath.Join(srcDir, "Movie.2024.2160p.mkv")
	srcSub := filepath.Join(srcDir, "Movie.2024.2160p.zh.srt")
	srcAud := filepath.Join(srcDir, "Movie.2024.2160p.mka")
	payload := []byte("0123456789abcdef-video-content")
	writeFileBytes(t, srcVideo, payload)
	writeFileBytes(t, srcSub, []byte("1\n00:00:01,000 --> 00:00:02,000\n你好\n"))
	writeFileBytes(t, srcAud, []byte("external-audio-track"))

	// 1. Seeding protection: move with protectSource=true downgrades to hardlink & preserves source
	dst1 := filepath.Join(dstDir, "Movie (2024)", "Movie (2024) - 2160p.mkv")
	mode, status, err := TransferFile(srcVideo, dst1, "move", true)
	if err != nil || mode != "hardlink" || status != "success" {
		t.Fatalf("protected move got (%q, %q, %v), want (hardlink, success, nil)", mode, status, err)
	}
	if _, err := os.Stat(srcVideo); err != nil {
		t.Fatalf("seeding source must remain intact: %v", err)
	}

	// 2. Identical target already exists -> ("exists", "skipped", nil)
	mode2, status2, err := TransferFile(srcVideo, dst1, "hardlink", true)
	if err != nil || mode2 != "exists" || status2 != "skipped" {
		t.Fatalf("existing identical got (%q, %q, %v), want (exists, skipped, nil)", mode2, status2, err)
	}

	// 3. Different target content -> error, NEVER overwrite!
	dstDiff := filepath.Join(dstDir, "Movie (2024)", "Different.mkv")
	writeFileBytes(t, dstDiff, []byte("completely-different-content-keep-me"))
	if _, _, err := TransferFile(srcVideo, dstDiff, "copy", true); err == nil {
		t.Fatalf("expected error refusing to overwrite different content")
	}
	kept, _ := os.ReadFile(dstDiff)
	if string(kept) != "completely-different-content-keep-me" {
		t.Fatalf("existing different file was overwritten!")
	}

	// 4. Cross-device EXDEV on hardlink automatically falls back to atomic copy
	origLink := linkFileFunc
	linkFileFunc = func(oldname, newname string) error {
		return &os.LinkError{Op: "link", Old: oldname, New: newname, Err: syscall.EXDEV}
	}
	dstEXDEV := filepath.Join(dstDir, "CrossDevice", "Movie (2024).mkv")
	modeEX, statusEX, err := TransferFile(srcVideo, dstEXDEV, "hardlink", true)
	linkFileFunc = origLink
	if err != nil || modeEX != "copy" || statusEX != "success" {
		t.Fatalf("EXDEV fallback got (%q, %q, %v), want (copy, success, nil)", modeEX, statusEX, err)
	}
	copiedData, _ := os.ReadFile(dstEXDEV)
	if string(copiedData) != string(payload) {
		t.Fatalf("atomic copy data mismatch")
	}
	// Ensure no leftover .partial files remain.
	entries, _ := os.ReadDir(filepath.Dir(dstEXDEV))
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".partial") {
			t.Fatalf("leftover partial temp file found: %s", e.Name())
		}
	}

	// 5. Sidecar subtitles & audio co-transferred with renamed target stem
	sidecars, err := TransferSidecars(srcVideo, dst1, "hardlink", true)
	if err != nil {
		t.Fatalf("TransferSidecars: %v", err)
	}
	if len(sidecars) != 2 {
		t.Fatalf("expected 2 sidecars transferred, got %d: %v", len(sidecars), sidecars)
	}
	wantSub := filepath.Join(dstDir, "Movie (2024)", "Movie (2024) - 2160p.zh.srt")
	wantAud := filepath.Join(dstDir, "Movie (2024)", "Movie (2024) - 2160p.mka")
	if _, err := os.Stat(wantSub); err != nil {
		t.Fatalf("missing sidecar subtitle %s: %v", wantSub, err)
	}
	if _, err := os.Stat(wantAud); err != nil {
		t.Fatalf("missing sidecar audio %s: %v", wantAud, err)
	}

	// 6. QuarantineFile moves misplaced file safely under mediaRoot/.ai-organize-quarantine/<runID>/<relPath>
	misplaced := filepath.Join(dstDir, "WrongShow", "Season 1", "old.mkv")
	writeFileBytes(t, misplaced, []byte("misplaced-video-bytes"))
	qPath, err := QuarantineFile(dstDir, ".ai-organize-quarantine", "20261122-010203-deadbeef", misplaced)
	if err != nil {
		t.Fatalf("QuarantineFile: %v", err)
	}
	wantQ := filepath.Join(dstDir, ".ai-organize-quarantine", "20261122-010203-deadbeef", "WrongShow", "Season 1", "old.mkv")
	if qPath != wantQ {
		t.Fatalf("quarantine path = %q, want %q", qPath, wantQ)
	}
	if _, err := os.Stat(misplaced); !os.IsNotExist(err) {
		t.Fatalf("expected old misplaced file removed after quarantine")
	}
	qBytes, err := os.ReadFile(qPath)
	if err != nil || string(qBytes) != "misplaced-video-bytes" {
		t.Fatalf("quarantine content mismatch: %q err=%v", string(qBytes), err)
	}
	// Rejects file outside mediaRoot
	if _, err := QuarantineFile(dstDir, ".ai-organize-quarantine", "run-1", srcVideo); err == nil {
		t.Fatalf("expected error quarantining file outside mediaRoot")
	}
}

func TestSyncCompletedDownloadsAndSubReconcile(t *testing.T) {
	root := t.TempDir()
	dataDir := filepath.Join(root, "data")
	qbDownloadHost := filepath.Join(root, "qb_downloads")
	movieRoot := filepath.Join(root, "media", "movies")
	tvRoot := filepath.Join(root, "media", "tv")
	animeRoot := filepath.Join(root, "media", "anime")

	// Mock OpenAI translating Jade Dynasty -> 诛仙 (2022)
	aiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{
				{
					"message": map[string]any{
						"content": `{"is_media":true,"media_type":"anime","title":"诛仙","english_title":"Jade Dynasty","year":"2022","season":4,"episode":5,"secondary_category":"国漫","matched_emby_dir":"诛仙 (2022)","confidence":0.97}`,
					},
				},
			},
		})
	}))
	defer aiSrv.Close()

	mgr, err := config.NewManager(filepath.Join(dataDir, "config.yaml"))
	if err != nil {
		t.Fatalf("new config manager: %v", err)
	}
	cfg := mgr.Get()
	cfg.Server.DataDir = dataDir
	cfg.Emby.Enabled = true
	cfg.Emby.AutoRefresh = true
	cfg.AI.Enabled = true
	cfg.AI.APIURL = aiSrv.URL
	cfg.AI.APIKey = "test-key"
	cfg.Organizer.MoviePath = movieRoot
	cfg.Organizer.TVPath = tvRoot
	cfg.Organizer.AnimePath = animeRoot
	cfg.Organizer.TransferMode = "move" // deliberately set "move" to verify seeding protection downgrades to hardlink!
	cfg.Organizer.MinFileSizeMB = 0     // allow small test files
	cfg.Organizer.EnableSecondaryCategory = true
	if err := mgr.Update(cfg); err != nil {
		t.Fatalf("update config: %v", err)
	}

	st, err := store.Open(filepath.Join(dataDir, "velabox.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	// Seed existing Emby show so folder alignment reuses it.
	if err := st.ReplaceEmbyItems([]model.EmbyItem{
		{
			ID:       "ser-206484",
			Name:     "诛仙",
			ItemType: "Series",
			Year:     "2022",
			TMDBID:   "206484",
			Path:     filepath.Join(animeRoot, "国漫", "诛仙 (2022)"),
		},
	}); err != nil {
		t.Fatalf("ReplaceEmbyItems: %v", err)
	}

	// Seed active subscription for 诛仙 S04 missing [4, 5, 6].
	subID, err := st.UpsertSubscription(&model.Subscription{
		Title:           "诛仙",
		Year:            "2022",
		MediaType:       model.MediaTypeAnime,
		TMDBID:          "206484",
		Season:          4,
		TotalEpisodes:   26,
		MissingEpisodes: []int{4, 5, 6},
		State:           "active",
	})
	if err != nil || subID == 0 {
		t.Fatalf("UpsertSubscription: %v", err)
	}

	// Create downloaded files under mapped host path.
	torrentDir := filepath.Join(qbDownloadHost, "Jade.Dynasty.S04")
	epFile := filepath.Join(torrentDir, "Jade.Dynasty.S04E05.2026.2160p.WEB-DL.mkv")
	subFile := filepath.Join(torrentDir, "Jade.Dynasty.S04E05.2026.2160p.WEB-DL.zh.srt")
	sampleFile := filepath.Join(torrentDir, "Jade.Dynasty.SAMPLE.mkv")
	writeFileBytes(t, epFile, []byte("episode-5-video-data"))
	writeFileBytes(t, subFile, []byte("subtitle-ep-5"))
	writeFileBytes(t, sampleFile, []byte("sample-data"))

	if err := st.UpsertDownloadTask(&model.DownloadTask{
		Hash:        "hash-ep5",
		Name:        "Jade.Dynasty.S04",
		Source:      "subscribe",
		SavePath:    "/qb/downloads",
		ContentPath: "/qb/downloads/Jade.Dynasty.S04",
		Progress:    1.0,
		State:       "stalledUP",
		Protected:   true,
	}); err != nil {
		t.Fatalf("UpsertDownloadTask: %v", err)
	}

	qb := &mockQB{
		mapFrom: "/qb/downloads",
		mapTo:   qbDownloadHost,
		files: map[string][]model.QBTorrentFile{
			"hash-ep5": {
				{Index: 0, Name: "Jade.Dynasty.S04/Jade.Dynasty.S04E05.2026.2160p.WEB-DL.mkv", Progress: 1.0, Priority: 1},
				{Index: 1, Name: "Jade.Dynasty.S04/Jade.Dynasty.SAMPLE.mkv", Progress: 1.0, Priority: 1},
				{Index: 2, Name: "Jade.Dynasty.S04/ignored_unselected.mkv", Progress: 0.0, Priority: 0},
			},
		},
	}
	embyMock := &mockEmby{}
	analyzer := ai.NewAnalyzer(mgr, st, ai.WithHTTPClient(aiSrv.Client()))
	svc := NewService(mgr, st, analyzer, embyMock, qb)

	// Preview check first (no disk changes)
	prevRes, prevPath, err := svc.AnalyzePreview(context.Background(), "Jade.Dynasty.S04E05.2026.2160p.WEB-DL.mkv", "Jade.Dynasty.S04")
	if err != nil {
		t.Fatalf("AnalyzePreview: %v", err)
	}
	wantTarget := filepath.Join(animeRoot, "国漫", "诛仙 (2022)", "Season 4", "诛仙 - S04E05 - 第5集.mkv")
	if prevRes.Title != "诛仙" || prevPath != wantTarget {
		t.Fatalf("AnalyzePreview got (%q, %q), want (诛仙, %q)", prevRes.Title, prevPath, wantTarget)
	}

	// Execute completed download sync
	summary, err := svc.SyncCompletedDownloads(context.Background(), false)
	if err != nil {
		t.Fatalf("SyncCompletedDownloads: %v", err)
	}
	if summary.Organized != 1 || summary.Failed != 0 || !summary.EmbyRefreshed {
		t.Fatalf("unexpected summary: %+v", summary)
	}

	// Verify target video + sidecar exist and seeding source STILL exists
	if _, err := os.Stat(wantTarget); err != nil {
		t.Fatalf("missing organized target: %v", err)
	}
	wantSub := filepath.Join(animeRoot, "国漫", "诛仙 (2022)", "Season 4", "诛仙 - S04E05 - 第5集.zh.srt")
	if _, err := os.Stat(wantSub); err != nil {
		t.Fatalf("missing co-transferred subtitle: %v", err)
	}
	if _, err := os.Stat(epFile); err != nil {
		t.Fatalf("seeding source file MUST be preserved: %v", err)
	}

	// Verify DownloadTask marked organized & unprotected
	dt, err := st.GetDownloadTaskByHash("hash-ep5")
	if err != nil || !dt.Organized || dt.Protected {
		t.Fatalf("expected task organized=true protected=false, got %+v err=%v", dt, err)
	}

	// Verify subscription episode 5 deducted -> missing [4, 6]
	subs, err := st.ListSubscriptions("active")
	if err != nil || len(subs) != 1 || !reflect.DeepEqual(subs[0].MissingEpisodes, []int{4, 6}) {
		t.Fatalf("expected missing [4, 6], got %+v err=%v", subs, err)
	}

	// Verify Emby RefreshByMedia called
	if len(embyMock.refreshedBy) != 1 || embyMock.refreshedBy[0] != "anime:诛仙:2022" {
		t.Fatalf("unexpected emby refresh calls: %v", embyMock.refreshedBy)
	}
}

func TestSyncDirectoriesScheduledAndIdempotent(t *testing.T) {
	root := t.TempDir()
	dataDir := filepath.Join(root, "data")
	srcDir := filepath.Join(root, "incoming")
	movieRoot := filepath.Join(root, "media", "movies")
	tvRoot := filepath.Join(root, "media", "tv")

	mgr, err := config.NewManager(filepath.Join(dataDir, "config.yaml"))
	if err != nil {
		t.Fatalf("new config manager: %v", err)
	}
	cfg := mgr.Get()
	cfg.Server.DataDir = dataDir
	cfg.Emby.Enabled = true
	cfg.Emby.AutoRefresh = true
	cfg.Organizer.MoviePath = movieRoot
	cfg.Organizer.TVPath = tvRoot
	cfg.Organizer.MinFileSizeMB = 0
	cfg.Organizer.EnableSecondaryCategory = true
	cfg.Organizer.SyncDirs = []config.SyncDirConfig{
		{
			ID:              "sd-1",
			Name:            "Incoming Movies",
			SourceDir:       srcDir,
			Mode:            "hardlink",
			Enabled:         true,
			UseAI:           false,
			IgnoredKeywords: []string{"camrip"},
		},
	}
	if err := mgr.Update(cfg); err != nil {
		t.Fatalf("update config: %v", err)
	}

	st, err := store.Open(filepath.Join(dataDir, "velabox.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	movFile := filepath.Join(srcDir, "流浪地球2.2023.2160p.BluRay.mkv")
	ignFile := filepath.Join(srcDir, "Leak.2025.CAMRIP.mkv")
	writeFileBytes(t, movFile, []byte("wandering-earth-2-bytes"))
	writeFileBytes(t, ignFile, []byte("camrip-ignored"))

	embyMock := &mockEmby{}
	svc := NewService(mgr, st, ai.NewAnalyzer(mgr, st), embyMock, nil)

	// First sync organizes movie and skips CAMRIP
	s1, err := svc.SyncDirectories(context.Background(), "sd-1", false)
	if err != nil {
		t.Fatalf("SyncDirectories first: %v", err)
	}
	if s1.Scanned != 1 || s1.Organized != 1 || !s1.EmbyRefreshed {
		t.Fatalf("unexpected first dir sync summary: %+v", s1)
	}
	wantMov := filepath.Join(movieRoot, "华语电影", "流浪地球2 (2023)", "流浪地球2 (2023) - 2160p.mkv")
	if _, err := os.Stat(wantMov); err != nil {
		t.Fatalf("expected organized movie at %s: %v", wantMov, err)
	}

	// Second sync skips already-organized source cleanly
	s2, err := svc.SyncDirectories(context.Background(), "", false)
	if err != nil {
		t.Fatalf("SyncDirectories second: %v", err)
	}
	if s2.Scanned != 1 || s2.Organized != 0 || s2.Skipped != 1 {
		t.Fatalf("expected second sync skipped=1 organized=0, got %+v", s2)
	}
}

func TestRunAIOrganizeBackupRetentionQuarantineAndAbortOnBackupFailure(t *testing.T) {
	root := t.TempDir()
	dataDir := filepath.Join(root, "data")
	movieRoot := filepath.Join(root, "media", "movies")
	tvRoot := filepath.Join(root, "media", "tv")
	animeRoot := filepath.Join(root, "media", "anime")

	aiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{
				{
					"message": map[string]any{
						"content": `{"is_media":true,"media_type":"anime","title":"诛仙","english_title":"Jade Dynasty","year":"2022","season":4,"episode":5,"secondary_category":"国漫","matched_emby_dir":"诛仙 (2022)","confidence":0.95}`,
					},
				},
			},
		})
	}))
	defer aiSrv.Close()

	mgr, err := config.NewManager(filepath.Join(dataDir, "config.yaml"))
	if err != nil {
		t.Fatalf("new config manager: %v", err)
	}
	cfg := mgr.Get()
	cfg.Server.DataDir = dataDir
	cfg.Emby.Enabled = true
	cfg.Emby.AutoRefresh = true
	cfg.AI.Enabled = true
	cfg.AI.APIURL = aiSrv.URL
	cfg.AI.APIKey = "k"
	cfg.Organizer.MoviePath = movieRoot
	cfg.Organizer.TVPath = tvRoot
	cfg.Organizer.AnimePath = animeRoot
	cfg.Organizer.QuarantineDir = ".ai-organize-quarantine"
	cfg.Organizer.MinFileSizeMB = 0
	cfg.Organizer.BackupRetainCount = 3
	cfg.Organizer.EnableSecondaryCategory = true
	if err := mgr.Update(cfg); err != nil {
		t.Fatalf("update config: %v", err)
	}

	st, err := store.Open(filepath.Join(dataDir, "velabox.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	// Seed existing Emby folder for 诛仙 (2022)
	_ = st.ReplaceEmbyItems([]model.EmbyItem{
		{
			ID:       "ser-206484",
			Name:     "诛仙",
			ItemType: "Series",
			Year:     "2022",
			TMDBID:   "206484",
			Path:     filepath.Join(animeRoot, "国漫", "诛仙 (2022)"),
		},
	})

	// Misplaced file inside Emby TV root (simulating historical Jade Dynasty -> Dynasty misrecognition!)
	misplacedVideo := filepath.Join(tvRoot, "欧美剧", "Dynasty (2017)", "Season 4", "Jade.Dynasty.S04E05.2026.2160p.mkv")
	misplacedSub := filepath.Join(tvRoot, "欧美剧", "Dynasty (2017)", "Season 4", "Jade.Dynasty.S04E05.2026.2160p.zh.srt")
	writeFileBytes(t, misplacedVideo, []byte("jade-dynasty-s04e05-real-video"))
	writeFileBytes(t, misplacedSub, []byte("jade-dynasty-s04e05-sub"))

	embyMock := &mockEmby{}
	svc := NewService(mgr, st, ai.NewAnalyzer(mgr, st, ai.WithHTTPClient(aiSrv.Client())), embyMock, nil)

	summary, err := svc.RunAIOrganize(context.Background(), tvRoot, false)
	if err != nil {
		t.Fatalf("RunAIOrganize: %v", err)
	}
	if summary.Organized != 1 || summary.Quarantined != 1 || summary.BackupPath == "" || !summary.EmbyRefreshed {
		t.Fatalf("unexpected AI organize summary: %+v", summary)
	}

	// 1. Consistent SQLite backup exists
	if _, err := os.Stat(summary.BackupPath); err != nil {
		t.Fatalf("missing SQLite backup %s: %v", summary.BackupPath, err)
	}

	// 2. Video moved to proper Emby anime folder; old misplaced path quarantined (not deleted!)
	wantRightPath := filepath.Join(animeRoot, "国漫", "诛仙 (2022)", "Season 4", "诛仙 - S04E05 - 第5集.mkv")
	if _, err := os.Stat(wantRightPath); err != nil {
		t.Fatalf("missing corrected Emby file %s: %v", wantRightPath, err)
	}
	if _, err := os.Stat(misplacedVideo); !os.IsNotExist(err) {
		t.Fatalf("misplaced old video should have been relocated to quarantine")
	}
	wantQuarantine := filepath.Join(tvRoot, ".ai-organize-quarantine", summary.RunID, "欧美剧", "Dynasty (2017)", "Season 4", "Jade.Dynasty.S04E05.2026.2160p.mkv")
	qData, err := os.ReadFile(wantQuarantine)
	if err != nil || string(qData) != "jade-dynasty-s04e05-real-video" {
		t.Fatalf("missing or corrupted quarantined file at %s: err=%v", wantQuarantine, err)
	}

	// 3. JSON audit report written under <DataDir>/backups/ai-organize/<runID>/report.json
	reportPath := filepath.Join(dataDir, "backups", "ai-organize", summary.RunID, "report.json")
	reportBytes, err := os.ReadFile(reportPath)
	if err != nil {
		t.Fatalf("read audit report %s: %v", reportPath, err)
	}
	var decoded model.OrganizeRunSummary
	if err := json.Unmarshal(reportBytes, &decoded); err != nil || decoded.RunID != summary.RunID || decoded.Quarantined != 1 {
		t.Fatalf("invalid audit report: %+v err=%v", decoded, err)
	}

	// 4. Backup retention: run 3 more times (4 total) -> only 3 velabox.db backups retained!
	for i := 0; i < 3; i++ {
		if _, err := svc.RunAIOrganize(context.Background(), tvRoot, false); err != nil {
			t.Fatalf("repeat RunAIOrganize %d: %v", i, err)
		}
	}
	backupRoot := filepath.Join(dataDir, "backups", "ai-organize")
	entries, err := os.ReadDir(backupRoot)
	if err != nil {
		t.Fatalf("readdir backupRoot: %v", err)
	}
	dbBackups := 0
	for _, e := range entries {
		if _, err := os.Stat(filepath.Join(backupRoot, e.Name(), "velabox.db")); err == nil {
			dbBackups++
		}
	}
	if dbBackups != 3 {
		t.Fatalf("expected 3 retained SQLite backups, got %d", dbBackups)
	}

	// 5. Backup failure MUST abort immediately before touching any files!
	blockerFile := filepath.Join(root, "not-a-directory")
	writeFileBytes(t, blockerFile, []byte("blocker"))
	cfg2 := mgr.Get()
	cfg2.Server.DataDir = blockerFile // impossible to create backups/ai-organize under a regular file
	_ = mgr.Update(cfg2)

	untouched := filepath.Join(tvRoot, "ShouldStayUntouched.2024.1080p.mkv")
	writeFileBytes(t, untouched, []byte("do-not-touch"))
	if _, err := svc.RunAIOrganize(context.Background(), tvRoot, false); err == nil {
		t.Fatalf("expected RunAIOrganize to abort when backup fails")
	} else if !errors.Is(err, os.ErrExist) && !strings.Contains(err.Error(), "backup failed") {
		t.Fatalf("unexpected backup failure error: %v", err)
	}
	if _, err := os.Stat(untouched); err != nil {
		t.Fatalf("file should remain completely untouched after aborted backup: %v", err)
	}
}

func TestRunAIOrganize_SoftlinkDowngradeUnknownIdempotencyAndTargetValidation(t *testing.T) {
	root := t.TempDir()
	dataDir := filepath.Join(root, "data")
	movieRoot := filepath.Join(root, "media", "movies")
	tvRoot := filepath.Join(root, "media", "tv")
	animeRoot := filepath.Join(root, "media", "anime")
	unknownRoot := filepath.Join(root, "media", "unknown")
	outsideDir := filepath.Join(root, "outside-secret")
	writeFileBytes(t, filepath.Join(outsideDir, "Secret.2024.mkv"), []byte("secret"))

	mgr, err := config.NewManager(filepath.Join(dataDir, "config.yaml"))
	if err != nil {
		t.Fatalf("new config manager: %v", err)
	}
	cfg := mgr.Get()
	cfg.Server.DataDir = dataDir
	cfg.Emby.Enabled = false // Also verify Emby disabled prevents refresh & sync (ORG-8)
	cfg.Emby.AutoRefresh = true
	cfg.AI.Enabled = false
	cfg.Organizer.MoviePath = movieRoot
	cfg.Organizer.TVPath = tvRoot
	cfg.Organizer.AnimePath = animeRoot
	cfg.Organizer.UnknownPath = unknownRoot
	cfg.Organizer.TransferMode = "softlink" // ORG-1: must downgrade to hardlink/copy before quarantine!
	cfg.Organizer.MinFileSizeMB = 0
	cfg.Organizer.EnableSecondaryCategory = true
	if err := mgr.Update(cfg); err != nil {
		t.Fatalf("update config: %v", err)
	}

	st, err := store.Open(filepath.Join(dataDir, "velabox.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	// ORG-4: Reject targetDir outside configured roots before touching disk or creating backups
	embyMock := &mockEmby{}
	svc := NewService(mgr, st, ai.NewAnalyzer(mgr, st), embyMock, nil)
	if _, err := svc.RunAIOrganize(context.Background(), outsideDir, false); err == nil {
		t.Fatal("expected error rejecting targetDir outside configured media/sync roots")
	}

	// ORG-1 & ORG-5: Organize file from default UnknownPath using softlink mode
	// Must downgrade softlink -> hardlink so target is readable after source is quarantined!
	unknownMovie := filepath.Join(unknownRoot, "Inception.2010.1080p.BluRay.mkv")
	payload := []byte("inception-full-movie-bytes")
	writeFileBytes(t, unknownMovie, payload)

	// Run 1 on default UnknownPath (empty targetDir)
	s1, err := svc.RunAIOrganize(context.Background(), "", false)
	if err != nil {
		t.Fatalf("RunAIOrganize(unknown) run 1: %v", err)
	}
	if s1.Organized != 1 || s1.Quarantined != 1 {
		t.Fatalf("expected organized=1 quarantined=1, got %+v", s1)
	}
	// ORG-8: Emby disabled -> zero Emby calls
	if embyMock.syncCalls != 0 || len(embyMock.refreshedBy) != 0 || embyMock.fullRefresh != 0 || s1.EmbyRefreshed {
		t.Fatalf("expected 0 Emby calls when Emby.Enabled=false, got sync=%d ref=%v full=%d", embyMock.syncCalls, embyMock.refreshedBy, embyMock.fullRefresh)
	}

	wantDst := filepath.Join(movieRoot, "外语电影", "Inception (2010)", "Inception (2010) - 1080p.mkv")
	linfo, err := os.Lstat(wantDst)
	if err != nil {
		t.Fatalf("missing organized target %s: %v", wantDst, err)
	}
	if linfo.Mode()&os.ModeSymlink != 0 {
		t.Fatalf("ORG-1 violated: target must NOT be a symlink when source is quarantined")
	}
	gotBytes, err := os.ReadFile(wantDst)
	if err != nil || string(gotBytes) != string(payload) {
		t.Fatalf("organized target corrupted or unreadable after quarantine: %q err=%v", string(gotBytes), err)
	}
	if _, err := os.Stat(unknownMovie); !os.IsNotExist(err) {
		t.Fatalf("source in UnknownPath should have been moved to quarantine")
	}

	// Run 2 on default UnknownPath must be idempotent (0 scanned, 0 organized)
	s2, err := svc.RunAIOrganize(context.Background(), "", false)
	if err != nil {
		t.Fatalf("RunAIOrganize(unknown) run 2: %v", err)
	}
	if s2.Scanned != 0 || s2.Organized != 0 {
		t.Fatalf("expected idempotent second RunAIOrganize on UnknownPath, got %+v", s2)
	}
}

func TestSyncCompletedDownloads_BrushSkipEmptySkipAndPathTraversal(t *testing.T) {
	root := t.TempDir()
	dataDir := filepath.Join(root, "data")
	dlRoot := filepath.Join(root, "downloads")
	movieRoot := filepath.Join(root, "media", "movies")
	tvRoot := filepath.Join(root, "media", "tv")

	mgr, err := config.NewManager(filepath.Join(dataDir, "config.yaml"))
	if err != nil {
		t.Fatalf("new config manager: %v", err)
	}
	cfg := mgr.Get()
	cfg.Server.DataDir = dataDir
	cfg.Organizer.MoviePath = movieRoot
	cfg.Organizer.TVPath = tvRoot
	cfg.Organizer.MinFileSizeMB = 0
	if err := mgr.Update(cfg); err != nil {
		t.Fatalf("update config: %v", err)
	}

	st, err := store.Open(filepath.Join(dataDir, "velabox.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	// 1. Completed brush task (ORG-2): must never be organized into Emby (filtered by SQL and defensively in SyncCompletedDownloads)
	brushFile := filepath.Join(dlRoot, "BrushMovie.2024.1080p.mkv")
	writeFileBytes(t, brushFile, []byte("brush-data"))
	_ = st.UpsertDownloadTask(&model.DownloadTask{
		Hash:        "hash-brush",
		Name:        "BrushMovie.2024.1080p.mkv",
		Source:      "brush",
		SavePath:    dlRoot,
		ContentPath: brushFile,
		Progress:    1.0,
		State:       "stalledUP",
	})
	// Also test whitespace-padded " brush " so our defensive check inside SyncCompletedDownloads is directly exercised
	brushFile2 := filepath.Join(dlRoot, "BrushMovie2.2024.1080p.mkv")
	writeFileBytes(t, brushFile2, []byte("brush-data-2"))
	_ = st.UpsertDownloadTask(&model.DownloadTask{
		Hash:        "hash-brush-padded",
		Name:        "BrushMovie2.2024.1080p.mkv",
		Source:      " brush ",
		SavePath:    dlRoot,
		ContentPath: brushFile2,
		Progress:    1.0,
		State:       "stalledUP",
	})

	// 2. Completed non-brush task with ONLY non-video/sample files (ORG-2): must be marked organized
	sampleOnlyDir := filepath.Join(dlRoot, "SampleOnly")
	writeFileBytes(t, filepath.Join(sampleOnlyDir, "readme.txt"), []byte("notes"))
	writeFileBytes(t, filepath.Join(sampleOnlyDir, "Movie.SAMPLE.mkv"), []byte("sample"))
	_ = st.UpsertDownloadTask(&model.DownloadTask{
		Hash:        "hash-sample-only",
		Name:        "SampleOnly",
		Source:      "subscribe",
		SavePath:    dlRoot,
		ContentPath: sampleOnlyDir,
		Progress:    1.0,
		State:       "stalledUP",
	})

	// 3. Completed task whose QB file path attempts path traversal (ORG-4)
	_ = st.UpsertDownloadTask(&model.DownloadTask{
		Hash:        "hash-traversal",
		Name:        "EvilTorrent",
		Source:      "subscribe",
		SavePath:    "/qb/downloads",
		ContentPath: "/qb/downloads/EvilTorrent",
		Progress:    1.0,
		State:       "stalledUP",
	})

	qbMock := &mockQB{
		files: map[string][]model.QBTorrentFile{
			"hash-traversal": {
				{Index: 0, Name: "../../etc/passwd", Progress: 1.0, Priority: 1},
			},
		},
	}

	svc := NewService(mgr, st, ai.NewAnalyzer(mgr, st), nil, qbMock)
	sum, err := svc.SyncCompletedDownloads(context.Background(), false)
	if err != nil {
		t.Fatalf("SyncCompletedDownloads: %v", err)
	}
	if sum.Organized != 0 || sum.Skipped < 1 || sum.Failed != 1 {
		t.Fatalf("unexpected summary: %+v", sum)
	}
	if _, err := os.Stat(movieRoot); !os.IsNotExist(err) {
		t.Fatalf("brush torrents must never be organized into movieRoot %s", movieRoot)
	}

	dtBrushPadded, _ := st.GetDownloadTaskByHash("hash-brush-padded")
	if !dtBrushPadded.Organized || !strings.Contains(dtBrushPadded.OrganizeError, "brush") {
		t.Fatalf("expected defensive brush skip in SyncCompletedDownloads, got %+v", dtBrushPadded)
	}
	dtSample, _ := st.GetDownloadTaskByHash("hash-sample-only")
	if !dtSample.Organized || !strings.Contains(dtSample.OrganizeError, "no eligible media files") {
		t.Fatalf("expected sample-only task marked organized to stop re-scan loop, got %+v", dtSample)
	}
	dtTrav, _ := st.GetDownloadTaskByHash("hash-traversal")
	if dtTrav.Organized || !strings.Contains(dtTrav.OrganizeError, qb.ErrPathTraversal.Error()) {
		t.Fatalf("expected traversal task failed with path traversal error, got %+v", dtTrav)
	}

	// Verify mapQBPath directly propagates qb.ErrPathTraversal from QBProvider.MapPath
	svcTrav := NewService(mgr, st, ai.NewAnalyzer(mgr, st), nil, &mockQB{mapErr: qb.ErrPathTraversal})
	if _, err := svcTrav.mapQBPath("/qb/downloads/test.mkv"); !errors.Is(err, qb.ErrPathTraversal) {
		t.Fatalf("expected mapQBPath to propagate qb.ErrPathTraversal, got %v", err)
	}
}

func TestGlobalDryRunSafetyAndNoDryRunAuditReport(t *testing.T) {
	root := t.TempDir()
	dataDir := filepath.Join(root, "data")
	srcDir := filepath.Join(root, "incoming")
	movieRoot := filepath.Join(root, "media", "movies")
	tvRoot := filepath.Join(root, "media", "tv")
	unknownRoot := filepath.Join(root, "media", "unknown")

	mgr, err := config.NewManager(filepath.Join(dataDir, "config.yaml"))
	if err != nil {
		t.Fatalf("new config manager: %v", err)
	}
	cfg := mgr.Get()
	cfg.Server.DataDir = dataDir
	cfg.Organizer.DryRun = true // Global DryRun enabled!
	cfg.Organizer.MoviePath = movieRoot
	cfg.Organizer.TVPath = tvRoot
	cfg.Organizer.UnknownPath = unknownRoot
	cfg.Organizer.MinFileSizeMB = 0
	cfg.Organizer.SyncDirs = []config.SyncDirConfig{
		{ID: "sd1", SourceDir: srcDir, Enabled: true, Mode: "move"},
	}
	if err := mgr.Update(cfg); err != nil {
		t.Fatalf("update config: %v", err)
	}

	st, err := store.Open(filepath.Join(dataDir, "velabox.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	inFile := filepath.Join(srcDir, "Inception.2010.1080p.mkv")
	unkFile := filepath.Join(unknownRoot, "Interstellar.2014.1080p.mkv")
	writeFileBytes(t, inFile, []byte("inception"))
	writeFileBytes(t, unkFile, []byte("interstellar"))
	_ = st.UpsertDownloadTask(&model.DownloadTask{
		Hash: "h1", Name: "Inception.2010.1080p.mkv", Source: "subscribe",
		SavePath: srcDir, ContentPath: inFile, Progress: 1.0, State: "stalledUP",
	})

	svc := NewService(mgr, st, ai.NewAnalyzer(mgr, st), nil, nil)

	// Pass dryRun=false to all three; global cfg.Organizer.DryRun=true MUST force dry-run!
	sQB, err := svc.SyncCompletedDownloads(context.Background(), false)
	if err != nil || !sQB.DryRun {
		t.Fatalf("expected SyncCompletedDownloads forced dryRun=true, got %+v err=%v", sQB, err)
	}
	sDir, err := svc.SyncDirectories(context.Background(), "", false)
	if err != nil || !sDir.DryRun {
		t.Fatalf("expected SyncDirectories forced dryRun=true, got %+v err=%v", sDir, err)
	}
	sAI, err := svc.RunAIOrganize(context.Background(), unknownRoot, false)
	if err != nil || !sAI.DryRun || sAI.BackupPath != "" {
		t.Fatalf("expected RunAIOrganize forced dryRun=true without backup, got %+v err=%v", sAI, err)
	}

	// Verify NO report.json was written under backups/ai-organize during dry-run!
	reportPath := filepath.Join(dataDir, "backups", "ai-organize", sAI.RunID, "report.json")
	if _, err := os.Stat(reportPath); !os.IsNotExist(err) {
		t.Fatalf("ORG-3 violated: report.json must NOT be written during dry-run: %s", reportPath)
	}
	// Source files untouched, nothing created in movieRoot
	if _, err := os.Stat(movieRoot); !os.IsNotExist(err) {
		t.Fatalf("movieRoot should not have been created during dry-run")
	}
}

func TestShouldIgnorePathBoundariesAndSeasonParentDirAndSyncTargetDir(t *testing.T) {
	// ORG-6: ASCII keyword token boundaries
	defaultIgnored := []string{"sample", "trailer", "ncop", "nced"}
	shouldKeep := []string{
		"/downloads/Enhanced.2024.1080p.mkv",
		"/downloads/Silenced.2011.BluRay.mkv",
		"/downloads/Advanced.Warfare.2023.mkv",
		"/downloads/Balanced.2022.1080p.mkv",
		"/downloads/Resampled.2024.mkv",
		"/data/downloads/brush2/GoodMovie.2024.mkv",
	}
	for _, p := range shouldKeep {
		if shouldIgnorePath(p, []string{"/data/downloads/brush"}, defaultIgnored, nil) {
			t.Errorf("ORG-6: false positive ignore on %q", p)
		}
	}

	shouldDrop := []string{
		"/downloads/Show.NCED.1080p.mkv",
		"/downloads/Silenced.NCED.1080p.mkv",
		"/downloads/Movie.SAMPLE.2024.mkv",
		"/downloads/[Sub] Show [ncop].mkv",
		"/data/downloads/brush/AnyMovie.2024.mkv",
		"/downloads/预告片.mkv",
	}
	for _, p := range shouldDrop {
		if !shouldIgnorePath(p, []string{"/data/downloads/brush"}, append(defaultIgnored, "预告"), nil) {
			t.Errorf("ORG-6: expected %q to be ignored", p)
		}
	}

	// ORG-5: Season-only parent directory preserves grandparent show name
	if got := effectiveParentDir("/downloads/Show (2022)/Season 1/01.mkv"); got != "Show (2022) Season 1" {
		t.Errorf("effectiveParentDir Season 1 = %q, want %q", got, "Show (2022) Season 1")
	}
	if got := effectiveParentDir("/downloads/庆余年/第2季/05.mkv"); got != "庆余年 第2季" {
		t.Errorf("effectiveParentDir 第2季 = %q, want %q", got, "庆余年 第2季")
	}
	if got := effectiveParentDir("/downloads/Dark/S02/03.mkv"); got != "Dark S02" {
		t.Errorf("effectiveParentDir S02 = %q, want %q", got, "Dark S02")
	}

	// ORG-8 + ORG-5 end-to-end in SyncDirectories:
	// TargetDir is parent "/root/media" of MoviePath/TVPath/AnimePath -> must NOT flatten!
	root := t.TempDir()
	dataDir := filepath.Join(root, "data")
	srcDir := filepath.Join(root, "incoming")
	mediaRoot := filepath.Join(root, "media")
	movieRoot := filepath.Join(mediaRoot, "movies")
	tvRoot := filepath.Join(mediaRoot, "tv")
	animeRoot := filepath.Join(mediaRoot, "anime")

	mgr, err := config.NewManager(filepath.Join(dataDir, "config.yaml"))
	if err != nil {
		t.Fatalf("new config manager: %v", err)
	}
	cfg := mgr.Get()
	cfg.Server.DataDir = dataDir
	cfg.Organizer.MoviePath = movieRoot
	cfg.Organizer.TVPath = tvRoot
	cfg.Organizer.AnimePath = animeRoot
	cfg.Organizer.MinFileSizeMB = 0
	cfg.Organizer.EnableSecondaryCategory = false
	cfg.Organizer.SyncDirs = []config.SyncDirConfig{
		{
			ID:        "sd-parent",
			SourceDir: srcDir,
			TargetDir: mediaRoot, // Parent of movies/tv/anime!
			Mode:      "hardlink",
			Enabled:   true,
		},
	}
	if err := mgr.Update(cfg); err != nil {
		t.Fatalf("update config: %v", err)
	}

	st, err := store.Open(filepath.Join(dataDir, "velabox.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	writeFileBytes(t, filepath.Join(srcDir, "Inception.2010.1080p.mkv"), []byte("mov"))
	writeFileBytes(t, filepath.Join(srcDir, "Dark (2017)", "Season 1", "01.mkv"), []byte("ep1"))

	svc := NewService(mgr, st, ai.NewAnalyzer(mgr, st), nil, nil)
	sum, err := svc.SyncDirectories(context.Background(), "sd-parent", false)
	if err != nil || sum.Organized != 2 {
		t.Fatalf("SyncDirectories failed: sum=%+v err=%v", sum, err)
	}
	wantMovie := filepath.Join(movieRoot, "Inception (2010)", "Inception (2010) - 1080p.mkv")
	wantTV := filepath.Join(tvRoot, "Dark (2017)", "Season 1", "Dark - S01E01 - 第1集.mkv")
	if _, err := os.Stat(wantMovie); err != nil {
		t.Fatalf("ORG-8 violated: movie not placed under MoviePath %s: %v", wantMovie, err)
	}
	if _, err := os.Stat(wantTV); err != nil {
		t.Fatalf("ORG-5/ORG-8 violated: episode not placed under TVPath %s: %v", wantTV, err)
	}
}

func TestPlannerIndexMatchesLinearAndCachesRootStat(t *testing.T) {
	root := t.TempDir()
	movieRoot := filepath.Join(root, "movies")
	tvRoot := filepath.Join(root, "tv")
	animeRoot := filepath.Join(root, "anime")
	unknownRoot := filepath.Join(root, "unknown")

	// Create unified "动漫" directory under animeRoot (without "国漫") to test alignment & stat cache.
	if err := os.MkdirAll(filepath.Join(animeRoot, "动漫"), 0o755); err != nil {
		t.Fatalf("mkdir anime/动漫: %v", err)
	}

	cfg := config.OrganizerConfig{
		MoviePath:               movieRoot,
		TVPath:                  tvRoot,
		AnimePath:               animeRoot,
		UnknownPath:             unknownRoot,
		QuarantineDir:           ".ai-organize-quarantine",
		EnableSecondaryCategory: true,
	}

	embyItems := []model.EmbyItem{
		{
			// Excluded unknown path: must never be matched.
			ID: "unk-1", Name: "诛仙", ItemType: "Series", Year: "2022", TMDBID: "206484",
			Path: filepath.Join(unknownRoot, "诛仙 (2022)"),
		},
		{
			// Excluded quarantine path: must never be matched.
			ID: "quar-1", Name: "诛仙", ItemType: "Series", Year: "2022", TMDBID: "206484",
			Path: filepath.Join(animeRoot, ".ai-organize-quarantine", "run1", "诛仙 (2022)"),
		},
		{
			ID: "ser-1", Name: "诛仙", OrigTitle: "Jade Dynasty", ItemType: "Series", Year: "2022", TMDBID: "206484",
			Path: filepath.Join(animeRoot, "动漫", "诛仙 (2022)"),
		},
		{
			ID: "ser-dup-1", Name: "暗黑", OrigTitle: "Dark", ItemType: "Series", Year: "2017",
			Path: filepath.Join(tvRoot, "欧美剧", "Dark (2017)"),
		},
		{
			ID: "ser-dup-2", Name: "暗黑", OrigTitle: "Dark", ItemType: "Series", Year: "2017",
			Path: filepath.Join(tvRoot, "欧美剧", "Dark Copy (2017)"),
		},
		{
			ID: "mov-1", Name: "盗梦空间", OrigTitle: "Inception", ItemType: "Movie", Year: "2010", TMDBID: "27205",
			Path: filepath.Join(movieRoot, "外语电影", "Inception (2010)", "Inception (2010).mkv"),
		},
	}

	idx := BuildPlannerIndex(cfg, embyItems)

	cases := []struct {
		name     string
		analysis model.AIAnalysisResult
		wantPath string
		wantSec  string
	}{
		{
			name: "tmdb match skips excluded unknown and quarantine",
			analysis: model.AIAnalysisResult{
				IsMedia: true, MediaType: model.MediaTypeTV, Title: "诛仙", Year: "2022", TMDBID: "206484", Season: 2, Episode: 3,
			},
			wantPath: filepath.Join(animeRoot, "动漫", "诛仙 (2022)", "Season 2", "诛仙 - S02E03 - 第3集.mkv"),
			wantSec:  "动漫",
		},
		{
			name: "conflicting TMDB never aligns to existing folder",
			analysis: model.AIAnalysisResult{
				IsMedia: true, MediaType: model.MediaTypeAnime, Title: "诛仙", Year: "2022", TMDBID: "999999",
				MatchedEmbyDir: "诛仙 (2022)", Season: 1, Episode: 1,
			},
			// Falls back to root alignment ("国漫" aligned to existing "动漫").
			wantPath: filepath.Join(animeRoot, "动漫", "诛仙 (2022)", "Season 1", "诛仙 - S01E01 - 第1集.mkv"),
			wantSec:  "动漫",
		},
		{
			name: "title tie-breaking prefers first item in slice order",
			analysis: model.AIAnalysisResult{
				IsMedia: true, MediaType: model.MediaTypeTV, Title: "暗黑", Year: "2017", Season: 1, Episode: 2,
			},
			wantPath: filepath.Join(tvRoot, "欧美剧", "Dark (2017)", "Season 1", "暗黑 - S01E02 - 第2集.mkv"),
			wantSec:  "欧美剧",
		},
		{
			name: "movie EnglishTitle match aligns to movie folder",
			analysis: model.AIAnalysisResult{
				IsMedia: true, MediaType: model.MediaTypeMovie, Title: "盗梦空间", EnglishTitle: "Inception", Year: "2010", Resolution: "2160p",
			},
			wantPath: filepath.Join(movieRoot, "外语电影", "Inception (2010)", "盗梦空间 (2010) - 2160p.mkv"),
			wantSec:  "外语电影",
		},
		{
			name: "new chinese anime aligns to existing 动漫 directory",
			analysis: model.AIAnalysisResult{
				IsMedia: true, MediaType: model.MediaTypeAnime, Title: "凡人修仙传", Year: "2020", Season: 1, Episode: 1,
			},
			wantPath: filepath.Join(animeRoot, "动漫", "凡人修仙传 (2020)", "Season 1", "凡人修仙传 - S01E01 - 第1集.mkv"),
			wantSec:  "动漫",
		},
	}

	for _, tc := range cases {
		gotIdx, secIdx, errIdx := PlanTargetPathWithIndex(cfg, tc.analysis, ".mkv", idx)
		gotLin, secLin, errLin := PlanTargetPath(cfg, tc.analysis, ".mkv", embyItems)
		if errIdx != nil || errLin != nil {
			t.Fatalf("%s: unexpected error idx=%v lin=%v", tc.name, errIdx, errLin)
		}
		if gotIdx != tc.wantPath || secIdx != tc.wantSec {
			t.Fatalf("%s: PlanTargetPathWithIndex = (%q, %q), want (%q, %q)", tc.name, gotIdx, secIdx, tc.wantPath, tc.wantSec)
		}
		if gotIdx != gotLin || secIdx != secLin {
			t.Fatalf("%s: index vs PlanTargetPath mismatch: (%q,%q) vs (%q,%q)", tc.name, gotIdx, secIdx, gotLin, secLin)
		}
	}

	// Verify run-scoped dirExistsCache populated for root/国漫 and root/动漫.
	idx.mu.Lock()
	guomanCached, ok1 := idx.dirExistsCache[filepath.Join(animeRoot, "国漫")]
	dongmanCached, ok2 := idx.dirExistsCache[filepath.Join(animeRoot, "动漫")]
	idx.mu.Unlock()
	if !ok1 || guomanCached || !ok2 || !dongmanCached {
		t.Fatalf("expected dirExistsCache populated (国漫=false, 动漫=true), got ok1=%v(%v) ok2=%v(%v)", ok1, guomanCached, ok2, dongmanCached)
	}
}

func TestTransferOptimizations_SidecarCacheCrossDeviceMoveAndFastCompare(t *testing.T) {
	root := t.TempDir()
	srcDir := filepath.Join(root, "src")
	dstDir := filepath.Join(root, "dst")

	// 1. SidecarCache: 10 videos with 20 sidecars in one dir -> os.ReadDir called ONCE.
	for i := 1; i <= 10; i++ {
		stem := fmt.Sprintf("Show.S01E%02d", i)
		writeFileBytes(t, filepath.Join(srcDir, stem+".mkv"), []byte(fmt.Sprintf("video-%d", i)))
		writeFileBytes(t, filepath.Join(srcDir, stem+".zh.srt"), []byte(fmt.Sprintf("zh-%d", i)))
		writeFileBytes(t, filepath.Join(srcDir, stem+".eng.ass"), []byte(fmt.Sprintf("en-%d", i)))
	}

	var readDirCalls atomic.Int32
	origReadDir := readDirFunc
	readDirFunc = func(name string) ([]os.DirEntry, error) {
		readDirCalls.Add(1)
		return origReadDir(name)
	}
	t.Cleanup(func() { readDirFunc = origReadDir })

	cache := NewSidecarCache()
	totalSidecars := 0
	for i := 1; i <= 10; i++ {
		srcVid := filepath.Join(srcDir, fmt.Sprintf("Show.S01E%02d.mkv", i))
		dstVid := filepath.Join(dstDir, fmt.Sprintf("剧集 - S01E%02d.mkv", i))
		writeFileBytes(t, dstVid, []byte(fmt.Sprintf("video-%d", i)))
		got, err := TransferSidecarsCached(srcVid, dstVid, "hardlink", true, cache)
		if err != nil {
			t.Fatalf("TransferSidecarsCached ep %d: %v", i, err)
		}
		totalSidecars += len(got)
	}
	if totalSidecars != 20 {
		t.Fatalf("expected 20 sidecars transferred, got %d", totalSidecars)
	}
	if gotCalls := readDirCalls.Load(); gotCalls != 1 {
		t.Fatalf("expected ReadDir called exactly 1 time with SidecarCache, got %d", gotCalls)
	}

	// 2. Cross-device move (EXDEV on os.Rename) uses atomicCopy + verifyTargetHash and removes source.
	moveSrc := filepath.Join(root, "move_src.mkv")
	moveDst := filepath.Join(root, "moved", "move_dst.mkv")
	movePayload := bytesRepeatPattern(300*1024, 0x3A) // 300 KiB
	writeFileBytes(t, moveSrc, movePayload)

	origRename := renameFileFunc
	renameFileFunc = func(oldpath, newpath string) error {
		return &os.LinkError{Op: "rename", Old: oldpath, New: newpath, Err: syscall.EXDEV}
	}
	mode, status, err := TransferFile(moveSrc, moveDst, "move", false)
	renameFileFunc = origRename
	if err != nil || mode != "move" || status != "success" {
		t.Fatalf("cross-device move got (%q, %q, %v), want (move, success, nil)", mode, status, err)
	}
	if _, statErr := os.Stat(moveSrc); !os.IsNotExist(statErr) {
		t.Fatalf("expected move source removed after verified cross-device copy")
	}
	gotMoved, err := os.ReadFile(moveDst)
	if err != nil || len(gotMoved) != len(movePayload) || gotMoved[0] != movePayload[0] || gotMoved[len(gotMoved)-1] != movePayload[len(movePayload)-1] {
		t.Fatalf("moved target content mismatch: len=%d err=%v", len(gotMoved), err)
	}

	// 3. Cross-device QuarantineFile (EXDEV on link) uses atomicCopy + verifyTargetHash.
	qRoot := filepath.Join(root, "qroot")
	qOld := filepath.Join(qRoot, "bad", "ep.mkv")
	writeFileBytes(t, qOld, movePayload)
	origLink := linkFileFunc
	linkFileFunc = func(oldname, newname string) error {
		return &os.LinkError{Op: "link", Old: oldname, New: newname, Err: syscall.EXDEV}
	}
	qPath, qErr := QuarantineFile(qRoot, ".ai-organize-quarantine", "run-exdev", qOld)
	linkFileFunc = origLink
	if qErr != nil {
		t.Fatalf("cross-device QuarantineFile: %v", qErr)
	}
	if _, statErr := os.Stat(qOld); !os.IsNotExist(statErr) {
		t.Fatalf("expected quarantined source removed")
	}
	if same, sErr := sameFileContent(qPath, moveDst); sErr != nil || !same {
		t.Fatalf("expected quarantined file identical to original payload: same=%v err=%v", same, sErr)
	}

	// 4. sameFileContent fast spot-check & streaming comparison across sizes and mismatch positions.
	cmpDir := filepath.Join(root, "cmp")
	baseLarge := bytesRepeatPattern(300*1024, 0x55) // > 2 * 64 KiB
	fA := filepath.Join(cmpDir, "a.bin")
	fSame := filepath.Join(cmpDir, "same.bin")
	fHeadDiff := filepath.Join(cmpDir, "head_diff.bin")
	fTailDiff := filepath.Join(cmpDir, "tail_diff.bin")
	fMidDiff := filepath.Join(cmpDir, "mid_diff.bin")
	fMedA := filepath.Join(cmpDir, "med_a.bin")
	fMedDiff := filepath.Join(cmpDir, "med_diff.bin")
	fEmptyA := filepath.Join(cmpDir, "empty_a.bin")
	fEmptyB := filepath.Join(cmpDir, "empty_b.bin")

	headDiff := append([]byte(nil), baseLarge...)
	headDiff[10] ^= 0xFF
	tailDiff := append([]byte(nil), baseLarge...)
	tailDiff[len(tailDiff)-10] ^= 0xFF
	midDiff := append([]byte(nil), baseLarge...)
	midDiff[150*1024] ^= 0xFF

	medBase := bytesRepeatPattern(100*1024, 0x22) // between 64 KiB and 128 KiB
	medDiff := append([]byte(nil), medBase...)
	medDiff[90*1024] ^= 0xFF

	writeFileBytes(t, fA, baseLarge)
	writeFileBytes(t, fSame, baseLarge)
	writeFileBytes(t, fHeadDiff, headDiff)
	writeFileBytes(t, fTailDiff, tailDiff)
	writeFileBytes(t, fMidDiff, midDiff)
	writeFileBytes(t, fMedA, medBase)
	writeFileBytes(t, fMedDiff, medDiff)
	writeFileBytes(t, fEmptyA, nil)
	writeFileBytes(t, fEmptyB, nil)

	checks := []struct {
		name string
		a, b string
		want bool
	}{
		{"empty identical", fEmptyA, fEmptyB, true},
		{"large identical", fA, fSame, true},
		{"large head diff", fA, fHeadDiff, false},
		{"large tail diff", fA, fTailDiff, false},
		{"large middle diff", fA, fMidDiff, false},
		{"medium tail diff", fMedA, fMedDiff, false},
	}
	for _, ck := range checks {
		got, err := sameFileContent(ck.a, ck.b)
		if err != nil || got != ck.want {
			t.Fatalf("sameFileContent(%s): got (%v, %v), want (%v, nil)", ck.name, got, err, ck.want)
		}
	}
}

func bytesRepeatPattern(n int, seed byte) []byte {
	out := make([]byte, n)
	for i := range out {
		out[i] = seed ^ byte(i*31)
	}
	return out
}

type mockTryEmby struct {
	foundTitles map[string]bool
	tryCalls    []string
	fullCalls   int
}

func (m *mockTryEmby) SyncLibrary(ctx context.Context, st *store.Store) ([]model.EmbyItem, error) {
	return nil, nil
}
func (m *mockTryEmby) RefreshByMedia(ctx context.Context, mediaType model.MediaType, title, year string) error {
	return nil
}
func (m *mockTryEmby) TryRefreshByMedia(ctx context.Context, mediaType model.MediaType, title, year string) (bool, error) {
	m.tryCalls = append(m.tryCalls, title)
	return m.foundTitles[title], nil
}
func (m *mockTryEmby) RefreshLibrary(ctx context.Context) error {
	m.fullCalls++
	return nil
}

func TestRefreshEmbyTargets_TryRefreshBreakAndBulkThreshold(t *testing.T) {
	dir := t.TempDir()
	mgr, err := config.NewManager(filepath.Join(dir, "config.yaml"))
	if err != nil {
		t.Fatalf("new config mgr: %v", err)
	}
	cfg := mgr.Get()
	cfg.Emby.Enabled = true
	_ = mgr.Update(cfg)

	// Case A: 3 existing targets -> 3 targeted refreshes, 0 full scans.
	embyA := &mockTryEmby{foundTitles: map[string]bool{"A": true, "B": true, "C": true}}
	svcA := NewService(mgr, nil, nil, embyA, nil)
	okA := svcA.refreshEmbyTargets(context.Background(), []refreshTarget{
		{mediaType: model.MediaTypeMovie, title: "A", year: "2020"},
		{mediaType: model.MediaTypeMovie, title: "B", year: "2021"},
		{mediaType: model.MediaTypeMovie, title: "C", year: "2022"},
	})
	if !okA || len(embyA.tryCalls) != 3 || embyA.fullCalls != 0 {
		t.Fatalf("Case A unexpected: ok=%v try=%v full=%d", okA, embyA.tryCalls, embyA.fullCalls)
	}

	// Case B: Brand-new item #2 returns found=false -> breaks immediately and runs 1 full scan.
	embyB := &mockTryEmby{foundTitles: map[string]bool{"A": true, "NewShow": false, "C": true, "D": true}}
	svcB := NewService(mgr, nil, nil, embyB, nil)
	okB := svcB.refreshEmbyTargets(context.Background(), []refreshTarget{
		{mediaType: model.MediaTypeTV, title: "A", year: "2020"},
		{mediaType: model.MediaTypeTV, title: "NewShow", year: "2025"},
		{mediaType: model.MediaTypeTV, title: "C", year: "2022"},
		{mediaType: model.MediaTypeTV, title: "D", year: "2023"},
	})
	if !okB || len(embyB.tryCalls) != 2 || embyB.fullCalls != 1 {
		t.Fatalf("Case B unexpected: ok=%v try=%v full=%d (want 2 try calls + 1 full scan)", okB, embyB.tryCalls, embyB.fullCalls)
	}

	// Case C: >10 unique targets -> skips TryRefreshByMedia entirely, calls RefreshLibrary ONCE.
	embyC := &mockTryEmby{foundTitles: map[string]bool{}}
	svcC := NewService(mgr, nil, nil, embyC, nil)
	manyTargets := make([]refreshTarget, 11)
	for i := range manyTargets {
		title := fmt.Sprintf("Movie-%d", i+1)
		embyC.foundTitles[title] = true
		manyTargets[i] = refreshTarget{mediaType: model.MediaTypeMovie, title: title, year: "2024"}
	}
	okC := svcC.refreshEmbyTargets(context.Background(), manyTargets)
	if !okC || len(embyC.tryCalls) != 0 || embyC.fullCalls != 1 {
		t.Fatalf("Case C unexpected: ok=%v try=%v full=%d (want 0 try calls + 1 full scan)", okC, embyC.tryCalls, embyC.fullCalls)
	}

	// Case D: 15 episodes of the SAME show deduplicate to 1 unique target -> 1 targeted refresh, 0 full scans.
	embyD := &mockTryEmby{foundTitles: map[string]bool{"诛仙": true}}
	svcD := NewService(mgr, nil, nil, embyD, nil)
	sameShow := make([]refreshTarget, 15)
	for i := range sameShow {
		sameShow[i] = refreshTarget{mediaType: model.MediaTypeAnime, title: "诛仙", year: "2022"}
	}
	okD := svcD.refreshEmbyTargets(context.Background(), sameShow)
	if !okD || len(embyD.tryCalls) != 1 || embyD.fullCalls != 0 {
		t.Fatalf("Case D unexpected: ok=%v try=%v full=%d (want 1 try call + 0 full scans)", okD, embyD.tryCalls, embyD.fullCalls)
	}
}

type trackingMapQB struct {
	mockQB
	mappedInputs []string
}

func (q *trackingMapQB) MapPath(qbPath string) (string, error) {
	q.mappedInputs = append(q.mappedInputs, qbPath)
	return q.mockQB.MapPath(qbPath)
}

func TestBatchRecordsMultiEpReconcileAndVideoFilterBeforeStat(t *testing.T) {
	root := t.TempDir()
	dataDir := filepath.Join(root, "data")
	srcDir := filepath.Join(root, "incoming")
	movieRoot := filepath.Join(root, "media", "movies")
	tvRoot := filepath.Join(root, "media", "tv")

	mgr, err := config.NewManager(filepath.Join(dataDir, "config.yaml"))
	if err != nil {
		t.Fatalf("new config mgr: %v", err)
	}
	cfg := mgr.Get()
	cfg.Server.DataDir = dataDir
	cfg.Emby.Enabled = false
	cfg.Organizer.MoviePath = movieRoot
	cfg.Organizer.TVPath = tvRoot
	cfg.Organizer.MinFileSizeMB = 0
	cfg.Organizer.EnableSecondaryCategory = false
	cfg.Organizer.SyncDirs = []config.SyncDirConfig{
		{ID: "batch", SourceDir: srcDir, Mode: "hardlink", Enabled: true, UseAI: false},
	}
	_ = mgr.Update(cfg)

	st, err := store.Open(filepath.Join(dataDir, "velabox.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	// 1. Batch organize 105 files (> organizeRecordBatchSize=100) to exercise chunked AddOrganizeRecordsBatch + end flush.
	const totalFiles = 105
	for i := 1; i <= totalFiles; i++ {
		p := filepath.Join(srcDir, fmt.Sprintf("TestShow.S01E%03d.1080p.mkv", i))
		writeFileBytes(t, p, []byte(fmt.Sprintf("ep-%03d", i)))
	}

	svc := NewService(mgr, st, ai.NewAnalyzer(mgr, st), nil, nil)

	// Fast empty SyncCompletedDownloads returns cleanly before loading context.
	emptyQB, err := svc.SyncCompletedDownloads(context.Background(), false)
	if err != nil || emptyQB.Scanned != 0 {
		t.Fatalf("empty SyncCompletedDownloads: sum=%+v err=%v", emptyQB, err)
	}

	s1, err := svc.SyncDirectories(context.Background(), "batch", false)
	if err != nil || s1.Organized != totalFiles || len(s1.Records) != totalFiles {
		t.Fatalf("batch SyncDirectories: organized=%d records=%d err=%v", s1.Organized, len(s1.Records), err)
	}
	for i, rec := range s1.Records {
		if rec.ID == 0 {
			t.Fatalf("expected flushed DB ID populated on summary.Records[%d], got 0", i)
		}
	}
	dbRecs, err := st.ListOrganizeRecords(200)
	if err != nil || len(dbRecs) != totalFiles {
		t.Fatalf("expected %d records in SQLite, got %d err=%v", totalFiles, len(dbRecs), err)
	}

	// Second SyncDirectories skips all 105 using preloaded ListOrganizedSources without re-analyzing.
	s2, err := svc.SyncDirectories(context.Background(), "batch", false)
	if err != nil || s2.Scanned != totalFiles || s2.Skipped != totalFiles || s2.Organized != 0 {
		t.Fatalf("second batch SyncDirectories unexpected: %+v err=%v", s2, err)
	}

	// 2. Multi-episode subscription reconciliation updates DB in one call AND marks in-memory activeSubs completed.
	subID, err := st.UpsertSubscription(&model.Subscription{
		Title:           "TestShow",
		Year:            "2024",
		MediaType:       model.MediaTypeTV,
		TMDBID:          "777001",
		Season:          2,
		TotalEpisodes:   3,
		MissingEpisodes: []int{1, 2, 3},
		State:           "active",
	})
	if err != nil || subID == 0 {
		t.Fatalf("UpsertSubscription: %v", err)
	}
	octx := svc.loadContext(mgr.ReadOnly(), false)
	svc.reconcileSubscriptionsWithIndex(model.AIAnalysisResult{
		IsMedia:    true,
		MediaType:  model.MediaTypeTV,
		Title:      "TestShow",
		TMDBID:     "777001",
		Season:     2,
		Episode:    1,
		EndEpisode: 3,
	}, octx.subIdx)

	if len(octx.activeSubs) != 1 || octx.activeSubs[0].State != "completed" || len(octx.activeSubs[0].MissingEpisodes) != 0 {
		t.Fatalf("expected in-memory activeSub updated to completed, got %+v", octx.activeSubs)
	}
	subDB, err := st.GetSubscription(subID)
	if err != nil || subDB.State != "completed" || len(subDB.MissingEpisodes) != 0 {
		t.Fatalf("expected DB subscription completed, got %+v err=%v", subDB, err)
	}

	// 3. resolveDownloadFiles filters non-video files BEFORE MapPath and os.Stat.
	dlHost := filepath.Join(root, "dl_host")
	vidPath := filepath.Join(dlHost, "Show", "Show.S01E01.mkv")
	writeFileBytes(t, vidPath, []byte("vid-bytes"))
	tqb := &trackingMapQB{
		mockQB: mockQB{
			mapFrom: "/qb",
			mapTo:   dlHost,
			files: map[string][]model.QBTorrentFile{
				"h-filter": {
					{Index: 0, Name: "Show/readme.txt", Progress: 1.0, Priority: 1},
					{Index: 1, Name: "Show/poster.jpg", Progress: 1.0, Priority: 1},
					{Index: 2, Name: "Show/Show.S01E01.nfo", Progress: 1.0, Priority: 1},
					{Index: 3, Name: "Show/Show.S01E01.mkv", Progress: 1.0, Priority: 1},
				},
			},
		},
	}
	svcQB := NewService(mgr, st, ai.NewAnalyzer(mgr, st), nil, tqb)
	resolved, rErr := svcQB.resolveDownloadFiles(context.Background(), model.DownloadTask{
		Hash:     "h-filter",
		SavePath: "/qb",
	})
	if rErr != nil || len(resolved) != 1 || resolved[0].path != vidPath || !resolved[0].hasSize || resolved[0].size != 9 {
		t.Fatalf("resolveDownloadFiles unexpected: resolved=%+v err=%v", resolved, rErr)
	}
	if len(tqb.mappedInputs) != 1 || !strings.HasSuffix(tqb.mappedInputs[0], ".mkv") {
		t.Fatalf("expected MapPath/os.Stat skipped for non-video files, got mappedInputs=%v", tqb.mappedInputs)
	}
}

type mockItemRefresherEmby struct {
	mockTryEmby
	refreshedItemIDs []string
	itemErr          error
}

func (m *mockItemRefresherEmby) RefreshItem(ctx context.Context, itemID string) error {
	m.refreshedItemIDs = append(m.refreshedItemIDs, itemID)
	return m.itemErr
}

func TestRound2Perf_AtomicCopyPrefixSkipDirZeroStatBatchedSubAndStreamingReport(t *testing.T) {
	root := t.TempDir()
	dataDir := filepath.Join(root, "data")
	movieRoot := filepath.Join(root, "media", "movies")
	tvRoot := filepath.Join(root, "media", "tv")

	// 1. atomicCopy: !needHash (zero-copy fast path, zero hash) vs needHash (SHA-256 verified).
	srcCopy := filepath.Join(root, "src_copy.mkv")
	payload := bytesRepeatPattern(128*1024+77, 0x42)
	writeFileBytes(t, srcCopy, payload)

	dstNoHash := filepath.Join(root, "dst_no_hash.mkv")
	w1, h1, err := atomicCopy(srcCopy, dstNoHash, false)
	if err != nil {
		t.Fatalf("atomicCopy(!needHash): %v", err)
	}
	var zeroHash [32]byte
	if w1 != int64(len(payload)) || h1 != zeroHash {
		t.Fatalf("atomicCopy(!needHash) got written=%d hash=%x, want written=%d zeroHash", w1, h1, len(payload))
	}
	if same, sErr := sameFileContent(srcCopy, dstNoHash); sErr != nil || !same {
		t.Fatalf("atomicCopy(!needHash) content mismatch: same=%v err=%v", same, sErr)
	}

	dstWithHash := filepath.Join(root, "dst_with_hash.mkv")
	w2, h2, err := atomicCopy(srcCopy, dstWithHash, true)
	if err != nil {
		t.Fatalf("atomicCopy(needHash): %v", err)
	}
	if w2 != int64(len(payload)) || h2 == zeroHash {
		t.Fatalf("atomicCopy(needHash) got written=%d hash=%x, want non-zero hash", w2, h2)
	}
	if ok, vErr := verifyTargetHash(dstWithHash, w2, h2); vErr != nil || !ok {
		t.Fatalf("verifyTargetHash failed: ok=%v err=%v", ok, vErr)
	}

	// 2. organizedPrefixForDir appends trailing separator so /mnt/media never matches /mnt/media_backup.
	sep := string(filepath.Separator)
	if got := organizedPrefixForDir("/mnt/media"); got != "/mnt/media"+sep {
		t.Fatalf("organizedPrefixForDir(/mnt/media) = %q, want %q", got, "/mnt/media"+sep)
	}
	if got := organizedPrefixForDir("/mnt/media/"); got != "/mnt/media"+sep {
		t.Fatalf("organizedPrefixForDir(/mnt/media/) = %q, want %q", got, "/mnt/media"+sep)
	}
	if got := organizedPrefixForDir("/"); got != "/" {
		t.Fatalf("organizedPrefixForDir(/) = %q, want /", got)
	}
	if got := organizedPrefixForDir(""); got != "" {
		t.Fatalf("organizedPrefixForDir('') = %q, want ''", got)
	}

	st, err := store.Open(filepath.Join(dataDir, "velabox.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	mediaDir := filepath.Join(root, "scan_media")
	mediaBackupDir := filepath.Join(root, "scan_media_backup")
	fInMedia := filepath.Join(mediaDir, "A.mkv")
	fInBackup := filepath.Join(mediaBackupDir, "B.mkv")
	if err := st.AddOrganizeRecordsBatch([]*model.OrganizeRecord{
		{RunID: "r1", SourceType: "dir_sync", SourcePath: fInMedia, TargetPath: "/t/a.mkv", Status: "success"},
		{RunID: "r1", SourceType: "dir_sync", SourcePath: fInBackup, TargetPath: "/t/b.mkv", Status: "success"},
	}); err != nil {
		t.Fatalf("AddOrganizeRecordsBatch: %v", err)
	}
	cache := &organizedSourceCache{st: st, prefix: organizedPrefixForDir(mediaDir)}
	if !cache.has(fInMedia) {
		t.Fatalf("expected cache to contain %s", fInMedia)
	}
	if cache.has(fInBackup) {
		t.Fatalf("prefix %q must NOT load sibling directory record %s", cache.prefix, fInBackup)
	}
	if len(cache.set) != 1 {
		t.Fatalf("expected exactly 1 cached source under %q, got %d (%v)", cache.prefix, len(cache.set), cache.set)
	}

	// 3. ignoreMatcher SkipDir + zero d.Info() syscalls on already-organized files + batched subscription reconcile.
	srcDir := filepath.Join(root, "incoming_r2")
	ignoredSubDir := filepath.Join(srcDir, "brush_ignored")
	writeFileBytes(t, filepath.Join(ignoredSubDir, "Nested", "ShouldNeverBeVisited.2024.mkv"), []byte("ignored-dir-file"))
	for ep := 1; ep <= 4; ep++ {
		writeFileBytes(t, filepath.Join(srcDir, fmt.Sprintf("BatchShow.S01E%02d.1080p.mkv", ep)), []byte(fmt.Sprintf("ep-%d", ep)))
	}

	mgr, err := config.NewManager(filepath.Join(dataDir, "config.yaml"))
	if err != nil {
		t.Fatalf("new config mgr: %v", err)
	}
	cfg := mgr.Get()
	cfg.Server.DataDir = dataDir
	cfg.Emby.Enabled = true
	cfg.Emby.AutoRefresh = true
	cfg.Organizer.MoviePath = movieRoot
	cfg.Organizer.TVPath = tvRoot
	cfg.Organizer.MinFileSizeMB = 0
	cfg.Organizer.EnableSecondaryCategory = false
	cfg.Organizer.IgnoredPaths = []string{ignoredSubDir}
	cfg.Organizer.SyncDirs = []config.SyncDirConfig{
		{ID: "r2", SourceDir: srcDir, Mode: "hardlink", Enabled: true, UseAI: false},
	}
	_ = mgr.Update(cfg)

	// Seed existing Emby series so PlannerIndex returns matchedEmbyID -> RefreshItem called directly!
	if err := st.ReplaceEmbyItems([]model.EmbyItem{
		{
			ID:       "emby-batch-show-99",
			Name:     "BatchShow",
			ItemType: "Series",
			Year:     "2024",
			Path:     filepath.Join(tvRoot, "BatchShow (2024)"),
		},
	}); err != nil {
		t.Fatalf("ReplaceEmbyItems: %v", err)
	}

	// Seed active subscription for BatchShow S01 missing [1,2,3,4].
	subID, err := st.UpsertSubscription(&model.Subscription{
		Title:           "BatchShow",
		MediaType:       model.MediaTypeTV,
		Season:          1,
		TotalEpisodes:   4,
		MissingEpisodes: []int{1, 2, 3, 4},
		State:           "active",
	})
	if err != nil || subID == 0 {
		t.Fatalf("UpsertSubscription: %v", err)
	}

	// Verify loadContext(forPreview=true) skips subReconcileIndex while populating aiSubIdx.
	prevCtx := svcPreviewCheck(t, mgr, st)
	if prevCtx.subIdx != nil || prevCtx.aiSubIdx == nil || prevCtx.plannerIdx == nil {
		t.Fatalf("loadContext(forPreview=true) unexpected: subIdx=%v aiSubIdx=%v plannerIdx=%v", prevCtx.subIdx, prevCtx.aiSubIdx, prevCtx.plannerIdx)
	}

	embyRef := &mockItemRefresherEmby{}
	svc := NewService(mgr, st, ai.NewAnalyzer(mgr, st), embyRef, nil)

	// Hook dirEntryInfoFunc to count lstat syscalls.
	var infoCalls atomic.Int32
	origInfo := dirEntryInfoFunc
	dirEntryInfoFunc = func(d os.DirEntry) (os.FileInfo, error) {
		infoCalls.Add(1)
		return origInfo(d)
	}
	t.Cleanup(func() { dirEntryInfoFunc = origInfo })

	// Run 1: organizes 4 episodes, prunes ignoredSubDir via SkipDir (never stats ignored file),
	// flushes subscription reconcile once (completing all 4 eps), and refreshes Emby via RefreshItem(itemID)!
	s1, err := svc.SyncDirectories(context.Background(), "r2", false)
	if err != nil || s1.Organized != 4 || s1.Scanned != 4 || !s1.EmbyRefreshed {
		t.Fatalf("Run 1 SyncDirectories unexpected: sum=%+v err=%v", s1, err)
	}
	if got := infoCalls.Load(); got != 4 {
		t.Fatalf("Run 1 expected 4 d.Info() calls (ignored dir pruned via SkipDir), got %d", got)
	}
	if len(embyRef.refreshedItemIDs) != 1 || embyRef.refreshedItemIDs[0] != "emby-batch-show-99" || len(embyRef.tryCalls) != 0 || embyRef.fullCalls != 0 {
		t.Fatalf("expected direct RefreshItem(emby-batch-show-99) with 0 search/full calls, got itemIDs=%v try=%v full=%d",
			embyRef.refreshedItemIDs, embyRef.tryCalls, embyRef.fullCalls)
	}
	subDB, err := st.GetSubscription(subID)
	if err != nil || subDB.State != "completed" || len(subDB.MissingEpisodes) != 0 {
		t.Fatalf("expected batched subscription flush to complete sub #%d, got %+v err=%v", subID, subDB, err)
	}

	// Run 2: all 4 files already organized -> ZERO d.Info() syscalls!
	infoCalls.Store(0)
	s2, err := svc.SyncDirectories(context.Background(), "r2", false)
	if err != nil || s2.Scanned != 4 || s2.Skipped != 4 || s2.Organized != 0 {
		t.Fatalf("Run 2 SyncDirectories unexpected: sum=%+v err=%v", s2, err)
	}
	if got := infoCalls.Load(); got != 0 {
		t.Fatalf("Run 2 expected ZERO d.Info() syscalls for already-organized files + SkipDir, got %d", got)
	}

	// 4. Verify refreshEmbyTargets falls back to TryRefreshByMedia when RefreshItem fails (stale ID).
	embyStale := &mockItemRefresherEmby{
		mockTryEmby: mockTryEmby{foundTitles: map[string]bool{"BatchShow": true}},
		itemErr:     errors.New("404 not found"),
	}
	svcStale := NewService(mgr, st, nil, embyStale, nil)
	if !svcStale.refreshEmbyTargets(context.Background(), []refreshTarget{
		{itemID: "stale-id", mediaType: model.MediaTypeTV, title: "BatchShow", year: "2024"},
	}) {
		t.Fatalf("expected refreshEmbyTargets fallback to succeed")
	}
	if len(embyStale.refreshedItemIDs) != 1 || len(embyStale.tryCalls) != 1 || embyStale.fullCalls != 0 {
		t.Fatalf("unexpected stale fallback calls: itemIDs=%v try=%v full=%d", embyStale.refreshedItemIDs, embyStale.tryCalls, embyStale.fullCalls)
	}

	// 5. Verify deferred subscription reconcile accumulates without DB writes until flush.
	subID2, err := st.UpsertSubscription(&model.Subscription{
		Title:           "DeferredShow",
		MediaType:       model.MediaTypeTV,
		TMDBID:          "888123",
		Season:          1,
		TotalEpisodes:   3,
		MissingEpisodes: []int{1, 2, 3},
		State:           "active",
	})
	if err != nil {
		t.Fatalf("UpsertSubscription 2: %v", err)
	}
	octx := svc.loadContext(mgr.ReadOnly(), false)
	pending := make(map[int64][]int)
	for ep := 1; ep <= 3; ep++ {
		svc.reconcileSubscriptionsDeferred(model.AIAnalysisResult{
			IsMedia: true, MediaType: model.MediaTypeTV, Title: "DeferredShow", TMDBID: "888123", Season: 1, Episode: ep,
		}, octx.subIdx, pending)
	}
	// In-memory activeSubs updated immediately; DB still untouched before flush.
	if len(pending[subID2]) != 3 {
		t.Fatalf("expected 3 pending episodes for sub #%d, got %v", subID2, pending[subID2])
	}
	beforeFlush, _ := st.GetSubscription(subID2)
	if beforeFlush.State != "active" || len(beforeFlush.MissingEpisodes) != 3 {
		t.Fatalf("expected DB unchanged before flush, got %+v", beforeFlush)
	}
	svc.flushPendingSubReconciles(pending)
	afterFlush, _ := st.GetSubscription(subID2)
	if afterFlush.State != "completed" || len(afterFlush.MissingEpisodes) != 0 {
		t.Fatalf("expected DB completed after single flush, got %+v", afterFlush)
	}

	// 6. Verify streaming writeAuditReport produces valid compact JSON and leaves no temp files.
	auditDir := filepath.Join(dataDir, "backups", "stream-test")
	wantSummary := &model.OrganizeRunSummary{
		RunID:     "run-stream-001",
		Trigger:   "ai_organize",
		Scanned:   4,
		Organized: 4,
		Records:   s1.Records,
	}
	if err := writeAuditReport(auditDir, "run-stream-001", wantSummary); err != nil {
		t.Fatalf("writeAuditReport: %v", err)
	}
	reportPath := filepath.Join(auditDir, "run-stream-001", "report.json")
	rawReport, err := os.ReadFile(reportPath)
	if err != nil {
		t.Fatalf("read streamed report: %v", err)
	}
	var gotSummary model.OrganizeRunSummary
	if err := json.Unmarshal(rawReport, &gotSummary); err != nil {
		t.Fatalf("unmarshal streamed report: %v", err)
	}
	if gotSummary.RunID != "run-stream-001" || len(gotSummary.Records) != 4 {
		t.Fatalf("streamed report content mismatch: %+v", gotSummary)
	}
	dirEnts, _ := os.ReadDir(filepath.Join(auditDir, "run-stream-001"))
	if len(dirEnts) != 1 || dirEnts[0].Name() != "report.json" {
		t.Fatalf("expected only report.json (no temp files), got %v", dirEnts)
	}

	// 7. Verify SyncCompletedDownloads checks organized sources via HasOrganizedSourcesBatch
	// (skipping pre-existing organized files AND deduplicating within the same batch run).
	dlDir := filepath.Join(root, "qb_batch_dl")
	alreadyFile := filepath.Join(dlDir, "OldMovie.2020.1080p.mkv")
	dupNewFile := filepath.Join(dlDir, "FreshMovie.2025.1080p.mkv")
	writeFileBytes(t, alreadyFile, []byte("old-movie"))
	writeFileBytes(t, dupNewFile, []byte("fresh-movie"))
	if err := st.AddOrganizeRecordsBatch([]*model.OrganizeRecord{
		{RunID: "hist", SourceType: "qb", SourcePath: alreadyFile, TargetPath: "/already/old.mkv", Status: "success"},
	}); err != nil {
		t.Fatalf("seed historical organize record: %v", err)
	}
	_ = st.UpsertDownloadTask(&model.DownloadTask{
		Hash: "h-already", Name: "OldMovie.2020.1080p.mkv", Source: "subscribe",
		SavePath: dlDir, ContentPath: alreadyFile, Progress: 1.0, State: "stalledUP",
	})
	_ = st.UpsertDownloadTask(&model.DownloadTask{
		Hash: "h-fresh-1", Name: "FreshMovie.2025.1080p.mkv", Source: "subscribe",
		SavePath: dlDir, ContentPath: dupNewFile, Progress: 1.0, State: "stalledUP",
	})
	_ = st.UpsertDownloadTask(&model.DownloadTask{
		Hash: "h-fresh-2", Name: "FreshMovie.2025.1080p.mkv", Source: "subscribe",
		SavePath: dlDir, ContentPath: dupNewFile, Progress: 1.0, State: "stalledUP",
	})
	qbSum, err := svc.SyncCompletedDownloads(context.Background(), false)
	if err != nil {
		t.Fatalf("SyncCompletedDownloads batch check: %v", err)
	}
	if qbSum.Scanned != 3 || qbSum.Organized != 1 || qbSum.Skipped != 2 || qbSum.Failed != 0 {
		t.Fatalf("expected scanned=3 organized=1 skipped=2 (1 DB batch hit + 1 intra-run dedup), got %+v", qbSum)
	}
}

func svcPreviewCheck(t *testing.T, mgr *config.Manager, st *store.Store) *organizeContext {
	t.Helper()
	s := NewService(mgr, st, ai.NewAnalyzer(mgr, st), nil, nil)
	return s.loadContext(mgr.ReadOnly(), true)
}

func TestRound3AtomicCopyPermsReconcileEmptyMissingConcurrentSyncsAndExistsCache(t *testing.T) {
	t.Run("atomicCopy sets group/world readable permissions", func(t *testing.T) {
		root := t.TempDir()
		cases := []struct {
			name     string
			srcPerm  os.FileMode
			wantPerm os.FileMode
			needHash bool
		}{
			{"0600_upgraded_to_0644", 0o600, 0o644, false},
			{"0400_upgraded_to_0644", 0o400, 0o644, false},
			{"0640_upgraded_to_0644", 0o640, 0o644, true},
			{"0664_preserved", 0o664, 0o664, true},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				src := filepath.Join(root, tc.name+".src.mkv")
				dst := filepath.Join(root, tc.name+".dst.mkv")
				if err := os.WriteFile(src, []byte("video-payload-"+tc.name), 0o600); err != nil {
					t.Fatalf("write src: %v", err)
				}
				if err := os.Chmod(src, tc.srcPerm); err != nil {
					t.Fatalf("chmod src: %v", err)
				}
				// Ensure cleanup can remove read-only source file if needed.
				t.Cleanup(func() { _ = os.Chmod(src, 0o644) })

				if _, _, err := atomicCopy(src, dst, tc.needHash); err != nil {
					t.Fatalf("atomicCopy: %v", err)
				}
				info, err := os.Stat(dst)
				if err != nil {
					t.Fatalf("stat dst: %v", err)
				}
				gotPerm := info.Mode().Perm()
				if gotPerm != tc.wantPerm {
					t.Fatalf("atomicCopy(%o) produced mode %o, want %o", tc.srcPerm, gotPerm, tc.wantPerm)
				}
				if gotPerm&0o444 != 0o444 {
					t.Fatalf("copied file must be readable by owner/group/other, got %o", gotPerm)
				}
			})
		}
	})

	t.Run("reconcileSubscriptionsDeferred skips empty MissingEpisodes for finite and ongoing subs", func(t *testing.T) {
		root := t.TempDir()
		dataDir := filepath.Join(root, "data")
		st, err := store.Open(filepath.Join(dataDir, "velabox.db"))
		if err != nil {
			t.Fatalf("open store: %v", err)
		}
		defer st.Close()

		mgr, err := config.NewManager(filepath.Join(dataDir, "config.yaml"))
		if err != nil {
			t.Fatalf("new config mgr: %v", err)
		}
		svc := NewService(mgr, st, ai.NewAnalyzer(mgr, st), nil, nil)

		// Finite subscription whose MissingEpisodes hasn't been populated yet (e.g. newly added).
		finiteID, err := st.UpsertSubscription(&model.Subscription{
			Title:           "NewFiniteShow",
			MediaType:       model.MediaTypeTV,
			TMDBID:          "777001",
			Season:          1,
			TotalEpisodes:   24,
			MissingEpisodes: nil,
			State:           "active",
		})
		if err != nil {
			t.Fatalf("upsert finite sub: %v", err)
		}

		// Ongoing subscription with TotalEpisodes == 0 and empty MissingEpisodes.
		ongoingID, err := st.UpsertSubscription(&model.Subscription{
			Title:           "OngoingAnime",
			MediaType:       model.MediaTypeAnime,
			TMDBID:          "777002",
			Season:          1,
			TotalEpisodes:   0,
			MissingEpisodes: nil,
			State:           "active",
		})
		if err != nil {
			t.Fatalf("upsert ongoing sub: %v", err)
		}

		octx := svc.loadContext(mgr.ReadOnly(), false)
		pending := make(map[int64][]int)

		svc.reconcileSubscriptionsDeferred(model.AIAnalysisResult{
			IsMedia: true, MediaType: model.MediaTypeTV, Title: "NewFiniteShow", TMDBID: "777001", Season: 1, Episode: 1,
		}, octx.subIdx, pending)
		svc.reconcileSubscriptionsDeferred(model.AIAnalysisResult{
			IsMedia: true, MediaType: model.MediaTypeAnime, Title: "OngoingAnime", TMDBID: "777002", Season: 1, Episode: 1,
		}, octx.subIdx, pending)

		if len(pending) != 0 {
			t.Fatalf("expected 0 pending DB reconciles for empty MissingEpisodes, got %v", pending)
		}
		for _, e := range octx.subIdx.entries {
			if e.done {
				t.Fatalf("expected e.done=false when MissingEpisodes is empty, got entry=%+v", e)
			}
		}

		// Direct (non-deferred) reconcile must also leave finite sub active in DB.
		svc.reconcileSubscriptionsWithIndex(model.AIAnalysisResult{
			IsMedia: true, MediaType: model.MediaTypeTV, Title: "NewFiniteShow", TMDBID: "777001", Season: 1, Episode: 1,
		}, octx.subIdx)

		finiteDB, err := st.GetSubscription(finiteID)
		if err != nil || finiteDB.State != "active" {
			t.Fatalf("finite sub with empty MissingEpisodes must NOT be marked completed prematurely: sub=%+v err=%v", finiteDB, err)
		}
		ongoingDB, err := st.GetSubscription(ongoingID)
		if err != nil || ongoingDB.State != "active" {
			t.Fatalf("ongoing sub must remain active: sub=%+v err=%v", ongoingDB, err)
		}
	})

	t.Run("concurrent SyncDirectories and SyncCompletedDownloads serialize cleanly without EEXIST races", func(t *testing.T) {
		root := t.TempDir()
		dataDir := filepath.Join(root, "data")
		movieRoot := filepath.Join(root, "movies")
		tvRoot := filepath.Join(root, "tv")
		syncSrc := filepath.Join(root, "sync_src")
		dlSrc := filepath.Join(root, "dl_src")

		st, err := store.Open(filepath.Join(dataDir, "velabox.db"))
		if err != nil {
			t.Fatalf("open store: %v", err)
		}
		defer st.Close()

		const dirFiles = 8
		for i := 1; i <= dirFiles; i++ {
			writeFileBytes(t, filepath.Join(syncSrc, fmt.Sprintf("RaceShow.S01E%02d.1080p.mkv", i)), []byte(fmt.Sprintf("dir-ep-%d", i)))
		}

		const dlFiles = 6
		for i := 1; i <= dlFiles; i++ {
			p := filepath.Join(dlSrc, fmt.Sprintf("RaceMovie%d.2024.1080p.mkv", i))
			writeFileBytes(t, p, []byte(fmt.Sprintf("dl-mov-%d", i)))
			if err := st.UpsertDownloadTask(&model.DownloadTask{
				Hash:        fmt.Sprintf("race-hash-%d", i),
				Name:        filepath.Base(p),
				Source:      "subscribe",
				SavePath:    dlSrc,
				ContentPath: p,
				Progress:    1.0,
				State:       "stalledUP",
			}); err != nil {
				t.Fatalf("UpsertDownloadTask %d: %v", i, err)
			}
		}

		mgr, err := config.NewManager(filepath.Join(dataDir, "config.yaml"))
		if err != nil {
			t.Fatalf("new config mgr: %v", err)
		}
		cfg := mgr.Get()
		cfg.Server.DataDir = dataDir
		cfg.Organizer.MoviePath = movieRoot
		cfg.Organizer.TVPath = tvRoot
		cfg.Organizer.MinFileSizeMB = 0
		cfg.Organizer.EnableSecondaryCategory = false
		cfg.Organizer.TransferMode = "hardlink"
		cfg.Organizer.SyncDirs = []config.SyncDirConfig{
			{ID: "conc", SourceDir: syncSrc, Mode: "hardlink", Enabled: true, UseAI: false},
		}
		if err := mgr.Update(cfg); err != nil {
			t.Fatalf("update cfg: %v", err)
		}

		svc := NewService(mgr, st, ai.NewAnalyzer(mgr, st), nil, nil)

		// 1. Concurrent SyncDirectories calls must serialize without EEXIST errors.
		const workers = 6
		dirSums := make([]*model.OrganizeRunSummary, workers)
		dirErrs := make([]error, workers)
		var wg sync.WaitGroup
		startDir := make(chan struct{})
		for i := 0; i < workers; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				<-startDir
				dirSums[idx], dirErrs[idx] = svc.SyncDirectories(context.Background(), "conc", false)
			}(i)
		}
		close(startDir)
		wg.Wait()

		totalDirOrganized := 0
		for i := 0; i < workers; i++ {
			if dirErrs[i] != nil {
				t.Fatalf("SyncDirectories worker %d err: %v", i, dirErrs[i])
			}
			if dirSums[i].Failed != 0 {
				t.Fatalf("SyncDirectories worker %d had failures (race?): %+v", i, dirSums[i])
			}
			totalDirOrganized += dirSums[i].Organized
		}
		if totalDirOrganized != dirFiles {
			t.Fatalf("expected total organized across concurrent SyncDirectories == %d, got %d", dirFiles, totalDirOrganized)
		}

		// 2. Concurrent SyncCompletedDownloads calls must serialize without EEXIST errors.
		dlSums := make([]*model.OrganizeRunSummary, workers)
		dlErrs := make([]error, workers)
		startDL := make(chan struct{})
		for i := 0; i < workers; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				<-startDL
				dlSums[idx], dlErrs[idx] = svc.SyncCompletedDownloads(context.Background(), false)
			}(i)
		}
		close(startDL)
		wg.Wait()

		totalDLOrganized := 0
		for i := 0; i < workers; i++ {
			if dlErrs[i] != nil {
				t.Fatalf("SyncCompletedDownloads worker %d err: %v", i, dlErrs[i])
			}
			if dlSums[i].Failed != 0 {
				t.Fatalf("SyncCompletedDownloads worker %d had failures (race?): %+v", i, dlSums[i])
			}
			totalDLOrganized += dlSums[i].Organized
		}
		if totalDLOrganized != dlFiles {
			t.Fatalf("expected total organized across concurrent SyncCompletedDownloads == %d, got %d", dlFiles, totalDLOrganized)
		}
	})

	t.Run("exists skip marks in-memory organized cache", func(t *testing.T) {
		root := t.TempDir()
		dataDir := filepath.Join(root, "data")
		movieRoot := filepath.Join(root, "movies")
		dlDir := filepath.Join(root, "dl_exists")

		st, err := store.Open(filepath.Join(dataDir, "velabox.db"))
		if err != nil {
			t.Fatalf("open store: %v", err)
		}
		defer st.Close()

		// Direct organizedSourceCache.add check.
		oc := &organizedSourceCache{st: st, prefix: organizedPrefixForDir(dlDir)}
		srcPath := filepath.Join(dlDir, "IdenticalMovie.2024.1080p.mkv")
		if oc.has(srcPath) {
			t.Fatalf("expected path not yet in orgCache")
		}
		oc.add(srcPath)
		if !oc.has(srcPath) {
			t.Fatalf("expected path present in orgCache after add")
		}

		// Pre-create identical target file so TransferFile returns ("exists", "skipped", nil).
		payload := []byte("identical-movie-bytes")
		writeFileBytes(t, srcPath, payload)
		targetPath := filepath.Join(movieRoot, "IdenticalMovie (2024)", "IdenticalMovie (2024) - 1080p.mkv")
		writeFileBytes(t, targetPath, payload)

		mgr, err := config.NewManager(filepath.Join(dataDir, "config.yaml"))
		if err != nil {
			t.Fatalf("new config mgr: %v", err)
		}
		cfg := mgr.Get()
		cfg.Server.DataDir = dataDir
		cfg.Organizer.MoviePath = movieRoot
		cfg.Organizer.MinFileSizeMB = 0
		cfg.Organizer.EnableSecondaryCategory = false
		cfg.Organizer.SyncDirs = []config.SyncDirConfig{
			{ID: "exists-dir", SourceDir: dlDir, Mode: "hardlink", Enabled: true, UseAI: false},
		}
		_ = mgr.Update(cfg)

		svc := NewService(mgr, st, ai.NewAnalyzer(mgr, st), nil, nil)

		// SyncDirectories records TransferMode=="exists", Status=="skipped".
		dirSum, err := svc.SyncDirectories(context.Background(), "exists-dir", false)
		if err != nil || dirSum.Skipped != 1 || dirSum.Organized != 0 || len(dirSum.Records) != 1 {
			t.Fatalf("unexpected SyncDirectories exists summary: sum=%+v err=%v", dirSum, err)
		}
		if dirSum.Records[0].TransferMode != "exists" || dirSum.Records[0].Status != "skipped" {
			t.Fatalf("expected transfer_mode=exists status=skipped, got %+v", dirSum.Records[0])
		}

		// SyncCompletedDownloads with two tasks referencing a separate already-existing identical file:
		// task 1 verifies exists and inserts into organizedThisRun; task 2 short-circuits without creating a second record.
		dlSrcPath := filepath.Join(dlDir, "IdenticalDLMovie.2024.1080p.mkv")
		dlTargetPath := filepath.Join(movieRoot, "IdenticalDLMovie (2024)", "IdenticalDLMovie (2024) - 1080p.mkv")
		writeFileBytes(t, dlSrcPath, payload)
		writeFileBytes(t, dlTargetPath, payload)
		_ = st.UpsertDownloadTask(&model.DownloadTask{
			Hash: "ex-1", Name: filepath.Base(dlSrcPath), Source: "subscribe",
			SavePath: dlDir, ContentPath: dlSrcPath, Progress: 1.0, State: "stalledUP",
		})
		_ = st.UpsertDownloadTask(&model.DownloadTask{
			Hash: "ex-2", Name: filepath.Base(dlSrcPath), Source: "subscribe",
			SavePath: dlDir, ContentPath: dlSrcPath, Progress: 1.0, State: "stalledUP",
		})
		qbSum, err := svc.SyncCompletedDownloads(context.Background(), false)
		if err != nil || qbSum.Scanned != 2 || qbSum.Skipped != 2 || qbSum.Failed != 0 {
			t.Fatalf("unexpected SyncCompletedDownloads exists summary: sum=%+v err=%v", qbSum, err)
		}
		if len(qbSum.Records) != 1 || qbSum.Records[0].TransferMode != "exists" || qbSum.Records[0].Status != "skipped" {
			t.Fatalf("expected second task deduplicated via organizedThisRun after exists skip (1 record), got %+v", qbSum.Records)
		}
	})
}

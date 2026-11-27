package organizer

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"velabox/internal/ai"
	"velabox/internal/config"
	"velabox/internal/model"
	"velabox/internal/store"
)

func TestSyncCompletedDownloads_ClaimedBrushTorrentInIgnoredPath(t *testing.T) {
	tmp := t.TempDir()
	brushRoot := filepath.Join(tmp, "download", "MT")
	claimedDir := filepath.Join(brushRoot, "PT刷流", "[诛仙].Jade.Dynasty.S04.2026.2160p.WEB-DL.H265.AAC-CMCTV")
	externalIgnoredDir := filepath.Join(brushRoot, "PT刷流", "External.Movie.2024")
	mediaRoot := filepath.Join(tmp, "mnt")
	existingShowDir := filepath.Join(mediaRoot, "动漫", "诛仙 (2022)")

	for _, dir := range []string{claimedDir, externalIgnoredDir, existingShowDir} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatalf("mkdir %s: %v", dir, err)
		}
	}

	epFile := filepath.Join(claimedDir, "[诛仙].Jade.Dynasty.S04E17.2026.2160p.WEB-DL.H265.AAC-CMCTV.mkv")
	sampleFile := filepath.Join(claimedDir, "sample.mkv")
	extFile := filepath.Join(externalIgnoredDir, "External.Movie.2024.1080p.mkv")
	for _, p := range []string{epFile, sampleFile, extFile} {
		if err := os.WriteFile(p, []byte("video-bytes-"+filepath.Base(p)), 0o644); err != nil {
			t.Fatalf("write %s: %v", p, err)
		}
	}

	cfgMgr, err := config.NewManager(filepath.Join(tmp, "config.yaml"))
	if err != nil {
		t.Fatalf("config manager: %v", err)
	}
	cfg := cfgMgr.Get()
	cfg.Server.DataDir = tmp
	cfg.Organizer.MoviePath = mediaRoot
	cfg.Organizer.TVPath = mediaRoot
	cfg.Organizer.AnimePath = mediaRoot
	cfg.Organizer.MinFileSizeMB = 0
	cfg.Organizer.TransferMode = "copy"
	cfg.Organizer.EnableSecondaryCategory = true
	cfg.Organizer.IgnoredPaths = []string{brushRoot}
	cfg.Organizer.IgnoredFiles = []string{"sample", "trailer"}
	cfg.Emby.Enabled = false
	cfg.AI.Enabled = false
	if err := cfgMgr.Update(cfg); err != nil {
		t.Fatalf("update cfg: %v", err)
	}

	st, err := store.Open(filepath.Join(tmp, "velabox.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	// Seed existing Emby series so target aligns to /mnt/动漫/诛仙 (2022)/Season 4/.
	if err := st.ReplaceEmbyItems([]model.EmbyItem{{
		ID:       "33589",
		Name:     "诛仙",
		ItemType: "Series",
		Year:     "2022",
		TMDBID:   "206484",
		Path:     existingShowDir,
	}}); err != nil {
		t.Fatalf("seed emby item: %v", err)
	}

	// Seed active subscription for 诛仙 S04 missing [17, 18].
	subID, err := st.UpsertSubscription(&model.Subscription{
		Title:           "诛仙",
		Year:            "2022",
		MediaType:       model.MediaTypeTV,
		TMDBID:          "206484",
		Season:          4,
		TotalEpisodes:   26,
		MissingEpisodes: []int{17, 18},
		State:           "active",
	})
	if err != nil {
		t.Fatalf("seed subscription: %v", err)
	}

	now := time.Now()
	const claimedHash = "6aaa6f84bac02cc5cbc949713c0ed38a9cabec1b"
	const externalHash = "9999999999999999999999999999999999999999"

	// 1. Subscription-claimed brush torrent living under IgnoredPaths (/download/MT/PT刷流).
	if err := st.UpsertDownloadTask(&model.DownloadTask{
		Hash:        claimedHash,
		Name:        "[诛仙].Jade.Dynasty.S04.2026.2160p.WEB-DL.H265.AAC-CMCTV",
		Source:      "subscribe",
		MediaType:   model.MediaTypeTV,
		Title:       "诛仙",
		Year:        "2022",
		TMDBID:      "206484",
		Season:      4,
		Episodes:    "S04E17",
		SavePath:    filepath.Join(brushRoot, "PT刷流"),
		ContentPath: claimedDir,
		Progress:    1.0,
		State:       "stalledUP",
		Organized:   false,
		Protected:   true,
		CreatedAt:   now,
		UpdatedAt:   now,
	}); err != nil {
		t.Fatalf("upsert claimed task: %v", err)
	}

	if _, err := st.AddSubscriptionDownload(&model.SubscriptionDownload{
		SubscriptionID: subID,
		Title:          "诛仙",
		Year:           "2022",
		MediaType:      model.MediaTypeTV,
		TMDBID:         "206484",
		Season:         4,
		Episodes:       "S04E17",
		TorrentID:      "1300162",
		TorrentTitle:   "Jade Dynasty S04E17 2026 2160p WEB-DL H265 AAC-CMCTV",
		TorrentHash:    claimedHash,
		Status:         "completed",
		Source:         "subscribe",
		DownloadedAt:   now,
		CompletedAt:    now,
	}); err != nil {
		t.Fatalf("add subscription download: %v", err)
	}

	// 2. Unclaimed external torrent in the same ignored path must still be ignored.
	if err := st.UpsertDownloadTask(&model.DownloadTask{
		Hash:        externalHash,
		Name:        "External.Movie.2024",
		Source:      "external",
		MediaType:   model.MediaTypeMovie,
		SavePath:    filepath.Join(brushRoot, "PT刷流"),
		ContentPath: externalIgnoredDir,
		Progress:    1.0,
		State:       "stalledUP",
		Organized:   false,
		CreatedAt:   now,
		UpdatedAt:   now,
	}); err != nil {
		t.Fatalf("upsert external task: %v", err)
	}

	svc := NewService(cfgMgr, st, ai.NewAnalyzer(cfgMgr, st), nil, nil)
	sum, err := svc.SyncCompletedDownloads(context.Background(), false)
	if err != nil {
		t.Fatalf("SyncCompletedDownloads: %v", err)
	}
	if sum.Organized != 1 {
		t.Fatalf("expected exactly 1 organized file (S04E17, skipping sample.mkv and external ignored dir), got organized=%d skipped=%d failed=%d records=%+v",
			sum.Organized, sum.Skipped, sum.Failed, sum.Records)
	}

	wantTarget := filepath.Join(existingShowDir, "Season 4", "诛仙 - S04E17 - 第17集.mkv")
	if _, err := os.Stat(wantTarget); err != nil {
		t.Fatalf("expected organized episode at %s (records=%+v): %v", wantTarget, sum.Records, err)
	}

	// Claimed task marked organized=true, protection released after successful copy.
	gotClaimed, err := st.GetDownloadTaskByHash(claimedHash)
	if err != nil || !gotClaimed.Organized || gotClaimed.Protected || gotClaimed.OrganizeError != "" {
		t.Fatalf("unexpected claimed task after organize: %+v err=%v", gotClaimed, err)
	}

	// External task inside IgnoredPaths must NOT have been copied into mediaRoot.
	gotExt, err := st.GetDownloadTaskByHash(externalHash)
	if err != nil || !gotExt.Organized || gotExt.OrganizeError != "skipped: no eligible media files" {
		t.Fatalf("expected external task under ignored_paths to be skipped, got %+v err=%v", gotExt, err)
	}

	// Subscription missing episodes reconciled (17 removed, 18 remains).
	gotSub, err := st.GetSubscription(subID)
	if err != nil {
		t.Fatalf("reload subscription: %v", err)
	}
	if len(gotSub.MissingEpisodes) != 1 || gotSub.MissingEpisodes[0] != 18 {
		t.Fatalf("expected missing_episodes=[18], got %+v", gotSub.MissingEpisodes)
	}

	// Subscription download history status progressed to "organized".
	hist, err := st.ListSubscriptionDownloadsBySubID(subID)
	if err != nil || len(hist) != 1 || hist[0].Status != "organized" {
		t.Fatalf("expected subscription_downloads status=organized, got %+v err=%v", hist, err)
	}
}

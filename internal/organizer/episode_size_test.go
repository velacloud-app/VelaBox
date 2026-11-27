package organizer

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"velabox/internal/ai"
	"velabox/internal/config"
	"velabox/internal/model"
	"velabox/internal/store"
)

func TestEffectiveMinFileBytes(t *testing.T) {
	const mb = int64(1024 * 1024)

	// Subscribed anime episode (e.g. 全职法师 58MB) caps 150MB threshold down to 10MB.
	if got := effectiveMinFileBytes(150*mb, "/download/Nastools/全职法师.S01E01.mp4", model.MediaTypeAnime, true); got != 10*mb {
		t.Fatalf("subscribed anime effectiveMinFileBytes = %d, want %d", got, 10*mb)
	}
	// General episodic file in SyncDirectories caps 150MB down to 20MB.
	if got := effectiveMinFileBytes(150*mb, "/download/Nastools/全职法师.S01E01.mp4", "", false); got != 20*mb {
		t.Fatalf("episodic effectiveMinFileBytes = %d, want %d", got, 20*mb)
	}
	// Movie retains full 150MB threshold so 100MB extras/trailers stay filtered out.
	if got := effectiveMinFileBytes(150*mb, "/download/Nastools/Dune.2021.1080p.mkv", model.MediaTypeMovie, true); got != 150*mb {
		t.Fatalf("movie effectiveMinFileBytes = %d, want %d", got, 150*mb)
	}
	// Smaller user-configured threshold (e.g. 5MB) is preserved.
	if got := effectiveMinFileBytes(5*mb, "/download/Nastools/全职法师.S01E01.mp4", model.MediaTypeAnime, true); got != 5*mb {
		t.Fatalf("small threshold effectiveMinFileBytes = %d, want %d", got, 5*mb)
	}
}

func TestSyncCompletedDownloads_ShortAnimeEpisodesOrganizedWithDefault150MBMinSize(t *testing.T) {
	tmp := t.TempDir()
	dlDir := filepath.Join(tmp, "download", "Nastools", "全职法师.Quan.Zhi.Fa.Shi.S01.2016.1080p.WEB-DL.H265.AAC-ADWeb")
	mediaRoot := filepath.Join(tmp, "mnt")
	animeDir := filepath.Join(mediaRoot, "动漫")
	if err := os.MkdirAll(dlDir, 0o755); err != nil {
		t.Fatalf("mkdir dlDir: %v", err)
	}
	if err := os.MkdirAll(animeDir, 0o755); err != nil {
		t.Fatalf("mkdir animeDir: %v", err)
	}

	// Create a 58 MiB sparse file (realistic size of a 15-min H.265 1080p Chinese anime episode).
	epPath := filepath.Join(dlDir, "全职法师.Quan.Zhi.Fa.Shi.S01E01.2016.1080p.WEB-DL.H265.AAC-ADWeb.mp4")
	f, err := os.Create(epPath)
	if err != nil {
		t.Fatalf("create ep file: %v", err)
	}
	if err := f.Truncate(58 * 1024 * 1024); err != nil {
		_ = f.Close()
		t.Fatalf("truncate ep file: %v", err)
	}
	_ = f.Close()

	cfgPath := filepath.Join(tmp, "config.yaml")
	cfgMgr, err := config.NewManager(cfgPath)
	if err != nil {
		t.Fatalf("config manager: %v", err)
	}
	cfg := cfgMgr.Get()
	cfg.Server.DataDir = tmp
	cfg.Organizer.MoviePath = mediaRoot
	cfg.Organizer.TVPath = mediaRoot
	cfg.Organizer.AnimePath = mediaRoot
	cfg.Organizer.MinFileSizeMB = 150
	cfg.Organizer.TransferMode = "hardlink"
	cfg.Organizer.EnableSecondaryCategory = true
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

	now := time.Now()
	dt := &model.DownloadTask{
		Hash:        "b4acdbcda9a839953afbcd27519701385b22a900",
		Name:        "全职法师.Quan.Zhi.Fa.Shi.S01.2016.1080p.WEB-DL.H265.AAC-ADWeb",
		Source:      "subscribe",
		MediaType:   model.MediaTypeAnime,
		Title:       "全职法师",
		Year:        "2016",
		Season:      1,
		Episodes:    "S01 全季",
		SavePath:    filepath.Join(tmp, "download", "Nastools"),
		ContentPath: dlDir,
		Size:        58 * 1024 * 1024,
		Progress:    1.0,
		State:       "stalledUP",
		Organized:   false,
		Protected:   true,
		CreatedAt:   now,
		UpdatedAt:   now,
	}
	if err := st.UpsertDownloadTask(dt); err != nil {
		t.Fatalf("upsert download task: %v", err)
	}

	svc := NewService(cfgMgr, st, ai.NewAnalyzer(cfgMgr, st), nil, nil)
	sum, err := svc.SyncCompletedDownloads(context.Background(), false)
	if err != nil {
		t.Fatalf("SyncCompletedDownloads failed: %v", err)
	}
	if sum.Organized != 1 {
		t.Fatalf("expected 1 organized episode despite MinFileSizeMB=150, got organized=%d skipped=%d failed=%d records=%+v",
			sum.Organized, sum.Skipped, sum.Failed, sum.Records)
	}
	expectedTarget := filepath.Join(mediaRoot, "动漫", "全职法师 (2016)", "Season 1", "全职法师 - S01E01 - 第1集.mp4")
	if _, err := os.Stat(expectedTarget); err != nil {
		t.Fatalf("expected organized file at %s: %v", expectedTarget, err)
	}

	updated, err := st.GetDownloadTaskByHash(dt.Hash)
	if err != nil || updated == nil {
		t.Fatalf("reload download task: %v", err)
	}
	if !updated.Organized || updated.OrganizeError != "" {
		t.Fatalf("expected organized=true and empty organize_error, got organized=%v err=%q", updated.Organized, updated.OrganizeError)
	}

	// Verify tiny 2 MiB clip records an explicit descriptive skip reason instead of silent drop.
	tinyDir := filepath.Join(tmp, "download", "Nastools", "TinySample")
	_ = os.MkdirAll(tinyDir, 0o755)
	tinyFile := filepath.Join(tinyDir, "FullMovie.2024.mkv")
	tf, _ := os.Create(tinyFile)
	_ = tf.Truncate(2 * 1024 * 1024)
	_ = tf.Close()

	tinyTask := &model.DownloadTask{
		Hash:        "1111111111111111111111111111111111111111",
		Name:        "TinySample",
		Source:      "manual",
		MediaType:   model.MediaTypeMovie,
		Title:       "TinySample",
		SavePath:    filepath.Join(tmp, "download", "Nastools"),
		ContentPath: tinyDir,
		Size:        2 * 1024 * 1024,
		Progress:    1.0,
		State:       "stalledUP",
		Organized:   false,
		CreatedAt:   now,
		UpdatedAt:   now,
	}
	_ = st.UpsertDownloadTask(tinyTask)
	sum2, err := svc.SyncCompletedDownloads(context.Background(), false)
	if err != nil {
		t.Fatalf("second SyncCompletedDownloads failed: %v", err)
	}
	if sum2.Organized != 0 || sum2.Skipped == 0 {
		t.Fatalf("expected tiny movie to be skipped, got organized=%d skipped=%d", sum2.Organized, sum2.Skipped)
	}
	reTiny, _ := st.GetDownloadTaskByHash(tinyTask.Hash)
	if reTiny == nil || !strings.Contains(reTiny.OrganizeError, "小于最小整理阈值") {
		t.Fatalf("expected descriptive size threshold skip message, got %+v", reTiny)
	}
}

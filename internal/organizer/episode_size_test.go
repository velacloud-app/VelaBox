package organizer

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"velabox/internal/ai"
	"velabox/internal/config"
	"velabox/internal/model"
	"velabox/internal/store"
)

func createSparseFile(t *testing.T, path string, size int64) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", filepath.Dir(path), err)
	}
	f, err := os.Create(path)
	if err != nil {
		t.Fatalf("create %s: %v", path, err)
	}
	if err := f.Truncate(size); err != nil {
		_ = f.Close()
		t.Fatalf("truncate %s: %v", path, err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close %s: %v", path, err)
	}
}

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
	// Numeric episode filename inside Chinese or English season dir drops to 20MB when taskMediaType != movie.
	numericSeasonCases := []string{
		"/download/Nastools/持械入宋：第十一季.1080p.WEB-DL.H265.AAC/113.MP4",
		"/download/Nastools/持械入宋：第一季.720p.WEB-DL.H.265.AAC/1.mp4",
		"/download/Nastools/Show/Season 1/01.MP4",
		"/download/Nastools/Show.S01/001.mp4",
		"/download/Nastools/Show.S01-S10/47.MP4",
	}
	for _, p := range numericSeasonCases {
		if got := effectiveMinFileBytes(150*mb, p, "", false); got != 20*mb {
			t.Fatalf("numeric season path %q: effectiveMinFileBytes = %d, want %d", p, got, 20*mb)
		}
	}
	// Standalone numeric file stays at 150MB when taskMediaType is explicitly movie, or when stem is a year/0,
	// or when parent dir has no season/episodic cue.
	nonEpisodicSingleCases := []struct {
		path      string
		mediaType model.MediaType
	}{
		{"/download/Nastools/持械入宋：第十一季.1080p.WEB-DL.H265.AAC/113.MP4", model.MediaTypeMovie},
		{"/download/Nastools/Show/Season 1/2024.mp4", ""},
		{"/download/Nastools/Show/Season 1/0.mp4", ""},
		{"/download/Nastools/Dune.2021/1.mp4", ""},
		{"/download/Nastools/1.mp4", ""},
		{"1.mp4", ""},
	}
	for _, tc := range nonEpisodicSingleCases {
		if got := effectiveMinFileBytes(150*mb, tc.path, tc.mediaType, false); got != 150*mb {
			t.Fatalf("non-episodic single path %q (type=%q): effectiveMinFileBytes = %d, want %d", tc.path, tc.mediaType, got, 150*mb)
		}
	}
}

func TestIsEpisodicPackFile(t *testing.T) {
	wantTrue := []string{
		"/download/Nastools/持械入宋：第一季.720p.WEB-DL.H.265.AAC/1.mp4",
		"/download/Nastools/持械入宋：第四季.720p.WEB-DL.H.265.AAC/第01集.mp4",
		"/download/Nastools/持械入宋：第九季.1080p.WEB-DL.H265.AAC/持械入宋：第九季.E001.1080p.WEB-DL.H265.AAC-HHWEB.mp4",
		"/download/Nastools/持械入宋：第十一季.1080p.WEB-DL.H265.AAC/01.MP4",
		"/download/Nastools/持械入宋/88.mp4",
		"/download/Nastools/持械入宋/Season 1/01.mp4",
	}
	for _, p := range wantTrue {
		if !isEpisodicPackFile(p) {
			t.Fatalf("isEpisodicPackFile(%q) = false, want true", p)
		}
	}

	wantFalse := []string{
		"/download/Nastools/Dune.2021/Dune.2021.1080p.mkv",
		"/download/Nastools/Dune.2021/Extras/01.mp4",
		"/download/Nastools/Dune.2021/BDMV/STREAM/00001.m2ts",
		"/download/Nastools/Dune.2021/BDMV/STREAM/0001.m2ts",
		"/download/Nastools/01.mp4",
		"/download/01.mp4",
		"/download/Python课程/01.mp4",
		"/download/Nastools/持械入宋/2024.mp4",
	}
	for _, p := range wantFalse {
		if isEpisodicPackFile(p) {
			t.Fatalf("isEpisodicPackFile(%q) = true, want false", p)
		}
	}
}

func TestApplyDownloadTaskHints_MislabeledMovieDoesNotOverrideTV(t *testing.T) {
	analysis := model.AIAnalysisResult{
		IsMedia:   true,
		MediaType: model.MediaTypeTV,
		Title:     "持械入宋",
		Season:    9,
		Episode:   1,
	}
	task := model.DownloadTask{
		Source:    "manual",
		MediaType: model.MediaTypeMovie,
		Title:     "持械入宋.全集",
		Year:      "2023",
		TMDBID:    "999999",
	}
	applyDownloadTaskHints(&analysis, task)

	if analysis.MediaType != model.MediaTypeTV {
		t.Fatalf("MediaType = %q, want %q", analysis.MediaType, model.MediaTypeTV)
	}
	if analysis.Title != "持械入宋" {
		t.Fatalf("Title = %q, want %q", analysis.Title, "持械入宋")
	}
	if analysis.TMDBID != "" {
		t.Fatalf("TMDBID = %q, want empty (movie TMDBID must not pollute TV)", analysis.TMDBID)
	}
	if analysis.Year != "" {
		t.Fatalf("Year = %q, want empty when mislabeled movie task has TMDBID", analysis.Year)
	}

	// Empty mediaType with parsed season/episode must still resolve to TV instead of movie.
	unknownType := model.AIAnalysisResult{
		IsMedia: true,
		Title:   "持械入宋",
		Season:  1,
		Episode: 2,
	}
	applyDownloadTaskHints(&unknownType, model.DownloadTask{
		Source:    "manual",
		MediaType: model.MediaTypeMovie,
	})
	if unknownType.MediaType != model.MediaTypeTV {
		t.Fatalf("empty MediaType with episode resolved to %q, want %q", unknownType.MediaType, model.MediaTypeTV)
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

func TestSyncCompletedDownloads_ShortDramaMultiSeasonMislabeledAsMovie(t *testing.T) {
	const (
		kb = int64(1024)
		mb = int64(1024 * 1024)
	)
	tmp := t.TempDir()
	saveRoot := filepath.Join(tmp, "download", "Nastools")
	packRoot := filepath.Join(saveRoot, "持械入宋.全集")
	mediaRoot := filepath.Join(tmp, "mnt")
	for _, sub := range []string{"国产剧", "外语电影"} {
		if err := os.MkdirAll(filepath.Join(mediaRoot, sub), 0o755); err != nil {
			t.Fatalf("mkdir %s: %v", sub, err)
		}
	}

	type epFixture struct {
		rel  string
		size int64
	}
	validFixtures := []epFixture{
		{filepath.Join("持械入宋：第一季.720p.WEB-DL.H.265.AAC", "1.mp4"), 600 * kb},
		{filepath.Join("持械入宋：第一季.720p.WEB-DL.H.265.AAC", "2.mp4"), 1200 * kb},
		{filepath.Join("持械入宋：第一季.720p.WEB-DL.H.265.AAC", "3.mp4"), 2500 * kb},
		{filepath.Join("持械入宋：第四季.720p.WEB-DL.H.265.AAC", "第01集.mp4"), 800 * kb},
		{filepath.Join("持械入宋：第四季.720p.WEB-DL.H.265.AAC", "第02集.mp4"), 3 * mb},
		{filepath.Join("持械入宋：第四季.720p.WEB-DL.H.265.AAC", "第03集.mp4"), 5 * mb},
		{filepath.Join("持械入宋：第九季.1080p.WEB-DL.H265.AAC", "持械入宋：第九季.E001.1080p.WEB-DL.H265.AAC-HHWEB.mp4"), 1500 * kb},
		{filepath.Join("持械入宋：第九季.1080p.WEB-DL.H265.AAC", "持械入宋：第九季.E002.1080p.WEB-DL.H265.AAC-HHWEB.mp4"), 4 * mb},
		{filepath.Join("持械入宋：第九季.1080p.WEB-DL.H265.AAC", "持械入宋：第九季.E003.1080p.WEB-DL.H265.AAC-HHWEB.mp4"), 8 * mb},
		{filepath.Join("持械入宋：第十一季.1080p.WEB-DL.H265.AAC", "01.MP4"), 700 * kb},
		{filepath.Join("持械入宋：第十一季.1080p.WEB-DL.H265.AAC", "02.MP4"), 2 * mb},
		{filepath.Join("持械入宋：第十一季.1080p.WEB-DL.H265.AAC", "03.MP4"), 6 * mb},
	}
	for _, fx := range validFixtures {
		createSparseFile(t, filepath.Join(packRoot, fx.rel), fx.size)
	}
	// Corrupt 100 KiB stub inside the same short-drama pack must still be filtered out (< 256 KiB).
	stubPath := filepath.Join(packRoot, "持械入宋：第十一季.1080p.WEB-DL.H265.AAC", "04.MP4")
	createSparseFile(t, stubPath, 100*kb)

	// Movie torrent with 1 main movie (160 MiB) + two 30 MiB extras must keep full 150 MiB threshold.
	movieDir := filepath.Join(saveRoot, "Dune.2021.1080p.BluRay")
	mainMoviePath := filepath.Join(movieDir, "Dune.2021.1080p.BluRay.mkv")
	extra1Path := filepath.Join(movieDir, "01.mp4")
	extra2Path := filepath.Join(movieDir, "02.mp4")
	createSparseFile(t, mainMoviePath, 160*mb)
	createSparseFile(t, extra1Path, 30*mb)
	createSparseFile(t, extra2Path, 30*mb)

	// Short-drama pack where all 6 files are < 256 KiB stubs should report 256KB threshold accurately.
	allStubDir := filepath.Join(saveRoot, "短剧残片：第一季.1080p")
	for i := 1; i <= 6; i++ {
		createSparseFile(t, filepath.Join(allStubDir, fmt.Sprintf("%02d.mp4", i)), 100*kb)
	}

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
	shortDramaTask := &model.DownloadTask{
		Hash:        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		Name:        "持械入宋.全集",
		Source:      "manual",
		MediaType:   model.MediaTypeMovie, // accidentally mislabeled as movie at submit time
		Title:       "持械入宋",
		SavePath:    saveRoot,
		ContentPath: packRoot,
		Size:        40 * mb,
		Progress:    1.0,
		State:       "stalledUP",
		Organized:   false,
		Protected:   true,
		CreatedAt:   now,
		UpdatedAt:   now,
	}
	movieTask := &model.DownloadTask{
		Hash:        "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
		Name:        "Dune.2021.1080p.BluRay",
		Source:      "manual",
		MediaType:   model.MediaTypeMovie,
		Title:       "Dune",
		Year:        "2021",
		SavePath:    saveRoot,
		ContentPath: movieDir,
		Size:        220 * mb,
		Progress:    1.0,
		State:       "stalledUP",
		Organized:   false,
		Protected:   true,
		CreatedAt:   now,
		UpdatedAt:   now,
	}
	allStubTask := &model.DownloadTask{
		Hash:        "cccccccccccccccccccccccccccccccccccccccc",
		Name:        "短剧残片：第一季.1080p",
		Source:      "manual",
		MediaType:   model.MediaTypeMovie,
		Title:       "短剧残片",
		SavePath:    saveRoot,
		ContentPath: allStubDir,
		Size:        600 * kb,
		Progress:    1.0,
		State:       "stalledUP",
		Organized:   false,
		Protected:   true,
		CreatedAt:   now,
		UpdatedAt:   now,
	}
	for _, dt := range []*model.DownloadTask{shortDramaTask, movieTask, allStubTask} {
		if err := st.UpsertDownloadTask(dt); err != nil {
			t.Fatalf("upsert download task %s: %v", dt.Hash, err)
		}
	}

	svc := NewService(cfgMgr, st, ai.NewAnalyzer(cfgMgr, st), nil, nil)
	sum, err := svc.SyncCompletedDownloads(context.Background(), false)
	if err != nil {
		t.Fatalf("SyncCompletedDownloads failed: %v", err)
	}

	// Expect 12 short-drama episodes + 1 main movie = 13 organized files.
	if sum.Organized != 13 {
		t.Fatalf("expected 13 organized files (12 short drama + 1 movie), got organized=%d skipped=%d failed=%d unknown=%d records=%+v",
			sum.Organized, sum.Skipped, sum.Failed, sum.Unknown, sum.Records)
	}

	organizedSources := make(map[string]model.OrganizeRecord, len(sum.Records))
	for _, rec := range sum.Records {
		if rec.Status == "success" {
			organizedSources[rec.SourcePath] = rec
			if _, statErr := os.Stat(rec.TargetPath); statErr != nil {
				t.Fatalf("organized target missing %s (from %s): %v", rec.TargetPath, rec.SourcePath, statErr)
			}
		}
	}

	for _, fx := range validFixtures {
		src := filepath.Join(packRoot, fx.rel)
		rec, ok := organizedSources[src]
		if !ok {
			t.Fatalf("expected short-drama episode %s to be organized", src)
		}
		if rec.MediaType != model.MediaTypeTV {
			t.Fatalf("episode %s organized with MediaType=%q, want %q", src, rec.MediaType, model.MediaTypeTV)
		}
	}
	if _, ok := organizedSources[stubPath]; ok {
		t.Fatalf("100 KiB stub %s must not be organized", stubPath)
	}
	if _, ok := organizedSources[mainMoviePath]; !ok {
		t.Fatalf("main movie %s should be organized", mainMoviePath)
	}
	if _, ok := organizedSources[extra1Path]; ok {
		t.Fatalf("30 MiB movie extra %s must stay filtered at 150 MiB", extra1Path)
	}
	if _, ok := organizedSources[extra2Path]; ok {
		t.Fatalf("30 MiB movie extra %s must stay filtered at 150 MiB", extra2Path)
	}

	reDrama, _ := st.GetDownloadTaskByHash(shortDramaTask.Hash)
	if reDrama == nil || !reDrama.Organized || reDrama.OrganizeError != "" {
		t.Fatalf("shortDramaTask state = %+v, want organized=true err=''", reDrama)
	}
	reStub, _ := st.GetDownloadTaskByHash(allStubTask.Hash)
	if reStub == nil || !reStub.Organized || !strings.Contains(reStub.OrganizeError, "256KB") {
		t.Fatalf("allStubTask should report 256KB threshold in OrganizeError, got %+v", reStub)
	}
}

func TestSyncDirectories_ShortDramaPackLazyCache(t *testing.T) {
	const (
		kb = int64(1024)
		mb = int64(1024 * 1024)
	)
	tmp := t.TempDir()
	srcRoot := filepath.Join(tmp, "download", "Nastools")
	mediaRoot := filepath.Join(tmp, "mnt")
	for _, sub := range []string{"国产剧", "外语电影"} {
		if err := os.MkdirAll(filepath.Join(mediaRoot, sub), 0o755); err != nil {
			t.Fatalf("mkdir %s: %v", sub, err)
		}
	}

	dramaDir := filepath.Join(srcRoot, "持械入宋：第十一季.1080p.WEB-DL.H265.AAC")
	episodeSizes := []int64{600 * kb, 900 * kb, 1500 * kb, 2 * mb, 3500 * kb, 5 * mb}
	validDramaPaths := make([]string, 0, len(episodeSizes))
	for i, sz := range episodeSizes {
		p := filepath.Join(dramaDir, fmt.Sprintf("%02d.MP4", i+1))
		createSparseFile(t, p, sz)
		validDramaPaths = append(validDramaPaths, p)
	}
	// 100 KiB stub inside the same directory must stay skipped.
	stubPath := filepath.Join(dramaDir, "07.MP4")
	createSparseFile(t, stubPath, 100*kb)

	// Movie dir with 160 MiB main movie + two 30 MiB extras.
	movieDir := filepath.Join(srcRoot, "Dune.2021.1080p.BluRay")
	mainMoviePath := filepath.Join(movieDir, "Dune.2021.1080p.BluRay.mkv")
	extra1Path := filepath.Join(movieDir, "01.mp4")
	extra2Path := filepath.Join(movieDir, "02.mp4")
	createSparseFile(t, mainMoviePath, 160*mb)
	createSparseFile(t, extra1Path, 30*mb)
	createSparseFile(t, extra2Path, 30*mb)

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
	cfg.Organizer.SyncDirs = []config.SyncDirConfig{
		{
			ID:        "sd-short-drama",
			Name:      "downloads",
			SourceDir: srcRoot,
			Mode:      "hardlink",
			Enabled:   true,
		},
	}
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

	var dramaDirReads atomic.Int32
	var movieDirReads atomic.Int32
	origReadDir := readDirPackFunc
	readDirPackFunc = func(name string) ([]os.DirEntry, error) {
		switch filepath.Clean(name) {
		case filepath.Clean(dramaDir):
			dramaDirReads.Add(1)
		case filepath.Clean(movieDir):
			movieDirReads.Add(1)
		}
		return origReadDir(name)
	}
	t.Cleanup(func() { readDirPackFunc = origReadDir })

	svc := NewService(cfgMgr, st, ai.NewAnalyzer(cfgMgr, st), nil, nil)
	sum, err := svc.SyncDirectories(context.Background(), "sd-short-drama", false)
	if err != nil {
		t.Fatalf("SyncDirectories failed: %v", err)
	}

	// 6 short-drama episodes + 1 main movie = 7 organized.
	if sum.Organized != 7 {
		t.Fatalf("expected 7 organized files (6 short drama + 1 movie), got organized=%d skipped=%d failed=%d unknown=%d records=%+v",
			sum.Organized, sum.Skipped, sum.Failed, sum.Unknown, sum.Records)
	}
	if got := dramaDirReads.Load(); got != 1 {
		t.Fatalf("expected packDirCache to inspect dramaDir exactly once, got %d os.ReadDir calls", got)
	}
	if got := movieDirReads.Load(); got != 1 {
		t.Fatalf("expected packDirCache to inspect movieDir at most once for its two extras, got %d os.ReadDir calls", got)
	}

	organized := make(map[string]model.OrganizeRecord, len(sum.Records))
	for _, rec := range sum.Records {
		if rec.Status == "success" {
			organized[rec.SourcePath] = rec
			if _, statErr := os.Stat(rec.TargetPath); statErr != nil {
				t.Fatalf("target missing %s: %v", rec.TargetPath, statErr)
			}
		}
	}
	for _, p := range validDramaPaths {
		rec, ok := organized[p]
		if !ok {
			t.Fatalf("expected short-drama episode %s to be organized by SyncDirectories", p)
		}
		if rec.MediaType != model.MediaTypeTV || rec.Season != 11 {
			t.Fatalf("episode %s organized with type=%q season=%d, want tv season 11", p, rec.MediaType, rec.Season)
		}
	}
	if _, ok := organized[stubPath]; ok {
		t.Fatalf("100 KiB stub %s must not be organized", stubPath)
	}
	if _, ok := organized[mainMoviePath]; !ok {
		t.Fatalf("main movie %s should be organized", mainMoviePath)
	}
	if _, ok := organized[extra1Path]; ok {
		t.Fatalf("30 MiB extra %s must not be organized", extra1Path)
	}
	if _, ok := organized[extra2Path]; ok {
		t.Fatalf("30 MiB extra %s must not be organized", extra2Path)
	}
}

func TestRunAIOrganize_ShortDramaPackLazyCache(t *testing.T) {
	const (
		kb = int64(1024)
		mb = int64(1024 * 1024)
	)
	tmp := t.TempDir()
	unknownRoot := filepath.Join(tmp, "unknown")
	mediaRoot := filepath.Join(tmp, "mnt")
	if err := os.MkdirAll(filepath.Join(mediaRoot, "国产剧"), 0o755); err != nil {
		t.Fatalf("mkdir 国产剧: %v", err)
	}

	dramaDir := filepath.Join(unknownRoot, "持械入宋：第一季.720p.WEB-DL.H.265.AAC")
	for i := 1; i <= 6; i++ {
		createSparseFile(t, filepath.Join(dramaDir, fmt.Sprintf("%d.mp4", i)), int64(i)*700*kb)
	}
	stubPath := filepath.Join(dramaDir, "7.mp4")
	createSparseFile(t, stubPath, 100*kb)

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
	cfg.Organizer.UnknownPath = unknownRoot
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

	var dramaDirReads atomic.Int32
	origReadDir := readDirPackFunc
	readDirPackFunc = func(name string) ([]os.DirEntry, error) {
		if filepath.Clean(name) == filepath.Clean(dramaDir) {
			dramaDirReads.Add(1)
		}
		return origReadDir(name)
	}
	t.Cleanup(func() { readDirPackFunc = origReadDir })

	svc := NewService(cfgMgr, st, ai.NewAnalyzer(cfgMgr, st), nil, nil)
	sum, err := svc.RunAIOrganize(context.Background(), unknownRoot, true)
	if err != nil {
		t.Fatalf("RunAIOrganize failed: %v", err)
	}
	if sum.Organized != 6 {
		t.Fatalf("expected 6 dry-run organized short-drama episodes, got organized=%d skipped=%d unknown=%d records=%+v",
			sum.Organized, sum.Skipped, sum.Unknown, sum.Records)
	}
	if got := dramaDirReads.Load(); got != 1 {
		t.Fatalf("expected packDirCache to inspect dramaDir exactly once in RunAIOrganize, got %d calls", got)
	}
	for _, rec := range sum.Records {
		if rec.SourcePath == stubPath {
			t.Fatalf("100 KiB stub %s must not appear in organized records", stubPath)
		}
		if rec.MediaType != model.MediaTypeTV || rec.Season != 1 {
			t.Fatalf("record %s has type=%q season=%d, want tv season 1", rec.SourcePath, rec.MediaType, rec.Season)
		}
	}
}

package media

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"velabox/internal/config"
	"velabox/internal/model"
	"velabox/internal/store"
)

func TestMediaService_HubCollectionsLibrariesStatsCacheAndWriteGenInvalidation(t *testing.T) {
	tmp := t.TempDir()
	cfgMgr, err := config.NewManager(filepath.Join(tmp, "config.yaml"))
	if err != nil {
		t.Fatalf("config manager: %v", err)
	}
	st, err := store.Open(filepath.Join(tmp, "velabox.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer func() { _ = st.Close() }()

	svc := NewService(cfgMgr, st, nil, nil)
	defer func() { _ = svc.Close() }()

	now := time.Now().UTC()
	if err := st.UpsertMediaLibrary(&model.MediaLibrary{
		ID:        "lib-movies",
		Name:      "电影库",
		MediaType: "movie",
		Paths:     []string{tmp},
		Enabled:   true,
	}); err != nil {
		t.Fatalf("upsert library: %v", err)
	}
	if err := st.UpsertMediaItem(&model.MediaItem{
		ID:        "mov-1",
		LibraryID: "lib-movies",
		ItemType:  "movie",
		Title:     "Inception",
		Year:      "2010",
		Rating:    8.8,
		AddedAt:   now,
	}); err != nil {
		t.Fatalf("upsert mov-1: %v", err)
	}
	if err := st.UpsertMediaFile(&model.MediaFile{
		ID:     "file-1",
		ItemID: "mov-1",
		Path:   filepath.Join(tmp, "Inception.mkv"),
		Size:   10 << 30,
		Width:  3840,
		Height: 2160,
	}); err != nil {
		t.Fatalf("upsert file-1: %v", err)
	}

	// 1. Concurrent GetHub calls coalesce cleanly and return accurate stats & smart collections.
	const callers = 8
	var wg sync.WaitGroup
	errs := make(chan error, callers)
	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			hub, hErr := svc.GetHub(context.Background(), "default")
			if hErr != nil {
				errs <- hErr
				return
			}
			if hub.Stats.MovieCount != 1 || len(hub.RecentlyAdded) != 1 || len(hub.Collections) < 4 {
				errs <- os.ErrInvalid
			}
		}()
	}
	wg.Wait()
	close(errs)
	for e := range errs {
		t.Fatalf("concurrent GetHub error: %v", e)
	}

	libs1, err := svc.ListLibraries()
	if err != nil || len(libs1) != 1 || libs1[0].ItemCount != 1 {
		t.Fatalf("ListLibraries #1: libs=%+v err=%v", libs1, err)
	}
	stats1, err := svc.GetStats("default")
	if err != nil || stats1.MovieCount != 1 {
		t.Fatalf("GetStats #1: stats=%+v err=%v", stats1, err)
	}

	// 2. Direct store write automatically bumps MediaWriteGen and invalidates hub/stats/libraries/collections caches.
	genBefore := st.MediaWriteGen()
	if err := st.UpsertMediaItem(&model.MediaItem{
		ID:        "mov-2",
		LibraryID: "lib-movies",
		ItemType:  "movie",
		Title:     "Interstellar",
		Year:      "2014",
		Rating:    9.1,
		AddedAt:   now.Add(time.Minute),
	}); err != nil {
		t.Fatalf("upsert mov-2: %v", err)
	}
	if st.MediaWriteGen() <= genBefore {
		t.Fatalf("expected MediaWriteGen to increment after UpsertMediaItem: before=%d after=%d", genBefore, st.MediaWriteGen())
	}

	hub2, err := svc.GetHub(context.Background(), "default")
	if err != nil || hub2.Stats.MovieCount != 2 || len(hub2.RecentlyAdded) != 2 {
		t.Fatalf("GetHub after direct store write should reflect MovieCount=2, got %+v (err=%v)", hub2, err)
	}
	libs2, err := svc.ListLibraries()
	if err != nil || len(libs2) != 1 || libs2[0].ItemCount != 2 {
		t.Fatalf("ListLibraries after direct store write should reflect ItemCount=2, got %+v (err=%v)", libs2, err)
	}

	// 3. Buffered RecordProgress invalidates hub cache immediately via localHubGen without waiting for SQLite flush.
	if _, err := svc.RecordProgress("default", "mov-1", "file-1", 600_000, 7_200_000, "timeupdate"); err != nil {
		t.Fatalf("RecordProgress: %v", err)
	}
	hub3, err := svc.GetHub(context.Background(), "default")
	if err != nil {
		t.Fatalf("GetHub after RecordProgress: %v", err)
	}
	var foundPos int64
	for _, it := range hub3.RecentlyAdded {
		if it.ID == "mov-1" && it.WatchState != nil {
			foundPos = it.WatchState.PositionMS
		}
	}
	if foundPos != 600_000 {
		t.Fatalf("expected buffered RecordProgress position 600000 overlaid in GetHub, got %d", foundPos)
	}
}

func TestArtworkManager_LocalStatCacheAvoidsHDDStatOnCachedThumbAndInvalidates(t *testing.T) {
	srcDir := t.TempDir()
	cacheDir := filepath.Join(t.TempDir(), "artwork")

	origJPEG := makeSyntheticLargeJPEG(t, 1200, 1800)
	posterPath := filepath.Join(srcDir, "poster.jpg")
	if err := os.WriteFile(posterPath, origJPEG, 0o644); err != nil {
		t.Fatal(err)
	}

	mgr := NewArtworkManager(nil, nil)
	defer mgr.Close()
	mgr.SetCacheDir(cacheDir)

	// 1. Prime SSD thumbnail cache & local stat cache.
	thumb1, ct1, etag1, nm1, err := mgr.ResolveRefWithETag(context.Background(), posterPath, "w342", "")
	if err != nil || nm1 || ct1 != "image/jpeg" || len(thumb1) == 0 {
		t.Fatalf("prime thumb failed: err=%v nm=%v ct=%q len=%d", err, nm1, ct1, len(thumb1))
	}

	// 2. Remove the source file to prove subsequent w342 requests hit SSD thumbnail cache + localStatCache
	// with ZERO os.Lstat/os.Stat syscalls touching the source directory!
	if err := os.Remove(posterPath); err != nil {
		t.Fatal(err)
	}

	thumb2, ct2, etag2, nm2, err := mgr.ResolveRefWithETag(context.Background(), posterPath, "w342", "")
	if err != nil || nm2 || ct2 != "image/jpeg" || etag2 != etag1 || !bytes.Equal(thumb2, thumb1) {
		t.Fatalf("expected cached SSD thumb hit without stating removed source: err=%v nm=%v tag=%q/%q", err, nm2, etag2, etag1)
	}
	// ETag 304 also succeeds without stating source file.
	d304, _, tag304, nm304, err := mgr.ResolveRefWithETag(context.Background(), posterPath, "w342", etag1)
	if err != nil || !nm304 || len(d304) != 0 || tag304 != etag1 {
		t.Fatalf("expected 304 without stating removed source: err=%v nm=%v len=%d tag=%q", err, nm304, len(d304), tag304)
	}

	// 3. InvalidateLocalStatCache forces re-statting disk -> now reports file missing.
	mgr.InvalidateLocalStatCache(posterPath)
	if _, _, _, _, err := mgr.ResolveRefWithETag(context.Background(), posterPath, "w342", ""); err == nil {
		t.Fatalf("expected error after InvalidateLocalStatCache on deleted source file")
	}
}

func TestMediaService_DynamicHubRecommendationsRotateAndPrioritizeNewSeries(t *testing.T) {
	tmp := t.TempDir()
	cfgMgr, err := config.NewManager(filepath.Join(tmp, "config.yaml"))
	if err != nil {
		t.Fatalf("config manager: %v", err)
	}
	st, err := store.Open(filepath.Join(tmp, "velabox.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer func() { _ = st.Close() }()

	svc := NewService(cfgMgr, st, nil, nil)
	defer func() { _ = svc.Close() }()

	if err := st.UpsertMediaLibrary(&model.MediaLibrary{
		ID:        "lib-mixed",
		Name:      "主库",
		MediaType: "mixed",
		Paths:     []string{tmp},
		Enabled:   true,
	}); err != nil {
		t.Fatalf("upsert lib: %v", err)
	}

	// Seed 24 backdrop-bearing high-rated items (> Hero limit 5 & > TopRated limit 16)
	// plus 2 items without backdrops to verify artwork tier priority.
	base := time.Date(2026, 6, 1, 10, 0, 0, 0, time.UTC)
	items := make([]model.MediaItem, 0, 26)
	for i := 0; i < 24; i++ {
		itemType := "movie"
		if i%2 == 0 {
			itemType = "series"
		}
		items = append(items, model.MediaItem{
			ID:           "bd-" + string(rune('a'+i)),
			LibraryID:    "lib-mixed",
			ItemType:     itemType,
			Title:        "高分影片 " + string(rune('A'+i)),
			Rating:       7.2 + float64(i%10)*0.25,
			BackdropPath: "/backdrop.jpg",
			PosterPath:   "/poster.jpg",
			AddedAt:      base.Add(time.Duration(i) * time.Hour),
		})
	}
	items = append(items,
		model.MediaItem{ID: "no-art-1", LibraryID: "lib-mixed", ItemType: "movie", Title: "无图片1", Rating: 9.9, AddedAt: base.Add(48 * time.Hour)},
		model.MediaItem{ID: "no-art-2", LibraryID: "lib-mixed", ItemType: "series", Title: "无图剧2", Rating: 9.8, AddedAt: base.Add(49 * time.Hour)},
	)
	if err := st.UpsertMediaItemsBatch(items); err != nil {
		t.Fatalf("UpsertMediaItemsBatch: %v", err)
	}

	leadIDs := make(map[string]struct{})
	topRatedSignatures := make(map[string]struct{})
	var prevLead string
	for round := 0; round < 10; round++ {
		hub, err := svc.GetHub(context.Background(), "default")
		if err != nil {
			t.Fatalf("GetHub round %d: %v", round, err)
		}
		if len(hub.Hero) != hubHeroLimit {
			t.Fatalf("round %d: expected %d Hero items, got %d", round, hubHeroLimit, len(hub.Hero))
		}
		for _, h := range hub.Hero {
			if h.BackdropPath == "" {
				t.Fatalf("round %d: backdrop-less item %q leaked into Hero when 24 backdrop items exist", round, h.ID)
			}
		}
		if prevLead != "" && hub.Hero[0].ID == prevLead {
			t.Fatalf("round %d: Hero[0] repeated previous lead %q back-to-back", round, prevLead)
		}
		prevLead = hub.Hero[0].ID
		leadIDs[hub.Hero[0].ID] = struct{}{}

		if len(hub.TopRated) != hubTopRatedLimit {
			t.Fatalf("round %d: expected %d TopRated items, got %d", round, hubTopRatedLimit, len(hub.TopRated))
		}
		var sig bytes.Buffer
		for _, tr := range hub.TopRated {
			sig.WriteString(tr.ID)
			sig.WriteByte(',')
		}
		topRatedSignatures[sig.String()] = struct{}{}
	}
	if len(leadIDs) < 3 {
		t.Fatalf("expected diverse Hero lead rotation across 10 calls, only saw %d unique leads: %v", len(leadIDs), leadIDs)
	}
	if len(topRatedSignatures) < 3 {
		t.Fatalf("expected dynamic TopRated rotation across 10 calls, only saw %d distinct orderings", len(topRatedSignatures))
	}
}

func TestIndexOrganizedFile_OldHardlinkMtimeStillSurfacesSeriesFirst(t *testing.T) {
	env := newTestMediaEnv(t, nil)
	ctx := context.Background()

	// Seed an older series (1 year old) and a newer movie (1 day old) via ScanAll.
	oldTime := time.Now().UTC().Add(-365 * 24 * time.Hour)
	midTime := time.Now().UTC().Add(-24 * time.Hour)

	ep1Path := filepath.Join(env.tvDir, "灵笼 (2019)", "Season 1", "灵笼 - S01E01.mp4")
	writeSyntheticMP4(t, ep1Path, 1920, 1080, 1800, 1024)
	_ = os.Chtimes(ep1Path, oldTime, oldTime)

	movPath := filepath.Join(env.movieDir, "新电影 (2025)", "新电影 (2025).mp4")
	writeSyntheticMP4(t, movPath, 1920, 1080, 5400, 1024)
	_ = os.Chtimes(movPath, midTime, midTime)

	if _, err := env.svc.ScanAll(ctx, false); err != nil {
		t.Fatalf("ScanAll: %v", err)
	}
	recent1, err := env.st.ListRecentlyAdded("default", 10)
	if err != nil || len(recent1) != 2 || recent1[0].ItemType != "movie" {
		t.Fatalf("before new ep expected movie first, got %+v err=%v", recent1, err)
	}

	// Now organize S02E01 into the existing series, even with an OLD file mtime (simulating hardlink of old torrent).
	ep2Path := filepath.Join(env.tvDir, "灵笼 (2019)", "Season 2", "灵笼 - S02E01.mp4")
	writeSyntheticMP4(t, ep2Path, 1920, 1080, 1900, 1024)
	oldTorrentTime := time.Now().UTC().Add(-90 * 24 * time.Hour)
	_ = os.Chtimes(ep2Path, oldTorrentTime, oldTorrentTime)

	if err := env.svc.IndexOrganizedFile(ctx, model.OrganizeRecord{
		SourcePath:   "/download/linglong_s02e01.mp4",
		TargetPath:   ep2Path,
		MediaType:    model.MediaTypeTV,
		Title:        "灵笼",
		Year:         "2019",
		Season:       2,
		Episode:      1,
		TransferMode: "hardlink",
	}, model.AIAnalysisResult{
		IsMedia:   true,
		MediaType: model.MediaTypeTV,
		Title:     "灵笼",
		Year:      "2019",
		Season:    2,
		Episode:   1,
	}); err != nil {
		t.Fatalf("IndexOrganizedFile: %v", err)
	}

	recent2, err := env.st.ListRecentlyAdded("default", 10)
	if err != nil || len(recent2) != 2 {
		t.Fatalf("ListRecentlyAdded after organize: %+v err=%v", recent2, err)
	}
	if recent2[0].ItemType != "series" || recent2[0].Title != "灵笼" {
		t.Fatalf("expected newly imported episode's series 灵笼 to jump to RecentlyAdded[0], got %+v", recent2)
	}
}

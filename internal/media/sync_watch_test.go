package media

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"velabox/internal/model"
	"velabox/internal/store"
)

func TestSoftMissingImmediatelyHiddenAcrossAllViewsAndRestorableWithinGrace(t *testing.T) {
	env := newTestMediaEnv(t, nil)
	ctx := context.Background()

	movKeep := filepath.Join(env.movieDir, "Keep Movie (2024)", "Keep Movie (2024).mp4")
	movDel := filepath.Join(env.movieDir, "Deleted Movie (2024)", "Deleted Movie (2024).mp4")
	ep1 := filepath.Join(env.tvDir, "Show Alpha (2024)", "Season 1", "Show Alpha - S01E01.mp4")
	ep2 := filepath.Join(env.tvDir, "Show Alpha (2024)", "Season 1", "Show Alpha - S01E02.mp4")
	writeSyntheticMP4(t, movKeep, 1920, 1080, 7200, 256)
	writeSyntheticMP4(t, movDel, 1920, 1080, 6400, 256)
	writeSyntheticMP4(t, ep1, 1920, 1080, 2400, 256)
	writeSyntheticMP4(t, ep2, 1920, 1080, 2400, 256)

	if _, err := env.svc.ScanAll(ctx, false); err != nil {
		t.Fatalf("ScanAll initial: %v", err)
	}

	// Mark Deleted Movie with rating, in-progress watch state, favorite, and manual collection membership.
	movies, _, err := env.svc.QueryItems(store.MediaItemQuery{ItemType: "movie"})
	if err != nil || len(movies) != 2 {
		t.Fatalf("expected 2 movies initially, got %d err=%v", len(movies), err)
	}
	var delMovie model.MediaItem
	for _, m := range movies {
		if m.Title == "Deleted Movie" {
			delMovie = m
		}
	}
	if delMovie.ID == "" {
		t.Fatalf("Deleted Movie not found in %+v", movies)
	}
	delMovie.Rating = 8.8
	if err := env.st.UpsertMediaItem(&delMovie); err != nil {
		t.Fatalf("update rating: %v", err)
	}
	tr := true
	if _, err := env.svc.SetWatchFlags("default", delMovie.ID, nil, &tr, &tr, nil); err != nil {
		t.Fatalf("SetWatchFlags: %v", err)
	}
	if _, err := env.svc.RecordProgress("default", delMovie.ID, "", 120_000, 6400_000, "pause"); err != nil {
		t.Fatalf("RecordProgress: %v", err)
	}
	_ = env.svc.FlushPendingProgress()

	col := &model.MediaCollection{ID: "col-manual-sync", Name: "同步测试合集", Kind: "manual"}
	if err := env.st.UpsertMediaCollection(col); err != nil {
		t.Fatalf("UpsertMediaCollection: %v", err)
	}
	if err := env.st.AddItemToCollection(col.ID, delMovie.ID); err != nil {
		t.Fatalf("AddItemToCollection: %v", err)
	}

	// Mark ep1 watched so ep2 appears in Next Up.
	seriesList, _, _ := env.svc.QueryItems(store.MediaItemQuery{ItemType: "series"})
	if len(seriesList) != 1 {
		t.Fatalf("expected 1 series, got %d", len(seriesList))
	}
	eps, err := env.st.ListSeriesEpisodes(seriesList[0].ID, "default")
	if err != nil || len(eps) != 2 {
		t.Fatalf("expected 2 episodes, got %d err=%v", len(eps), err)
	}
	if _, err := env.svc.SetWatchFlags("default", eps[0].ID, &tr, nil, nil, nil); err != nil {
		t.Fatalf("mark ep1 watched: %v", err)
	}

	// Delete Deleted Movie and ep2 from disk, then run regular scan (48h grace window active!).
	if err := os.Remove(movDel); err != nil {
		t.Fatalf("remove movDel: %v", err)
	}
	if err := os.Remove(ep2); err != nil {
		t.Fatalf("remove ep2: %v", err)
	}
	stGrace, err := env.svc.ScanAll(ctx, false)
	if err != nil {
		t.Fatalf("ScanAll after delete: %v", err)
	}
	if stGrace.MissingFiles != 2 {
		t.Fatalf("expected 2 missing files marked, got %+v", stGrace)
	}

	// 1. Deleted Movie must immediately disappear from ALL Media Cinema views & counts!
	hub, err := env.svc.GetHub(ctx, "default")
	if err != nil {
		t.Fatalf("GetHub: %v", err)
	}
	for _, it := range hub.RecentlyAdded {
		if it.ID == delMovie.ID {
			t.Fatalf("soft-missing Deleted Movie leaked into RecentlyAdded: %+v", hub.RecentlyAdded)
		}
	}
	for _, it := range hub.TopRated {
		if it.ID == delMovie.ID {
			t.Fatalf("soft-missing Deleted Movie leaked into TopRated")
		}
	}
	for _, it := range hub.Watchlist {
		if it.ID == delMovie.ID {
			t.Fatalf("soft-missing Deleted Movie leaked into Watchlist/Favorites")
		}
	}
	for _, it := range hub.ContinueWatching {
		if it.ID == delMovie.ID {
			t.Fatalf("soft-missing Deleted Movie leaked into ContinueWatching")
		}
	}
	for _, it := range hub.NextUp {
		if it.ID == eps[1].ID {
			t.Fatalf("soft-missing ep2 leaked into NextUp")
		}
	}
	if hub.Stats.MovieCount != 1 || hub.Stats.SeriesCount != 1 || hub.Stats.EpisodeCount != 1 {
		t.Fatalf("expected stats 1 movie / 1 series / 1 episode after soft-missing, got %+v", hub.Stats)
	}

	// QueryItems, library item_count, collection items, series episodes, and Emby-free catalog must exclude deleted items.
	qMovies, qTotal, err := env.svc.QueryItems(store.MediaItemQuery{ItemType: "movie"})
	if err != nil || qTotal != 1 || len(qMovies) != 1 || qMovies[0].Title != "Keep Movie" {
		t.Fatalf("expected only Keep Movie in QueryItems, got total=%d items=%+v err=%v", qTotal, qMovies, err)
	}
	colItems, err := env.st.ListMediaCollectionItems(col.ID, "default")
	if err != nil || len(colItems) != 0 {
		t.Fatalf("expected 0 visible items in collection after soft-missing, got %d err=%v", len(colItems), err)
	}
	liveEps, err := env.st.ListSeriesEpisodes(seriesList[0].ID, "default")
	if err != nil || len(liveEps) != 1 || liveEps[0].EpisodeNumber != 1 {
		t.Fatalf("expected only S01E01 visible after S01E02 soft-missing, got %+v err=%v", liveEps, err)
	}
	catalogItems, err := env.st.ListAllMediaItemsForCatalog()
	if err != nil {
		t.Fatalf("ListAllMediaItemsForCatalog: %v", err)
	}
	for _, ci := range catalogItems {
		if ci.ID == delMovie.ID {
			t.Fatalf("soft-missing movie leaked into local catalog")
		}
		if ci.ID == seriesList[0].ID && len(ci.Episodes) != 1 {
			t.Fatalf("expected 1 active episode in series catalog, got %+v", ci.Episodes)
		}
	}

	// 2. Deleting the last remaining episode of Show Alpha hides the entire series immediately!
	if err := os.Remove(ep1); err != nil {
		t.Fatalf("remove ep1: %v", err)
	}
	recRes, err := env.svc.ReconcileDisk(ctx, false)
	if err != nil {
		t.Fatalf("ReconcileDisk after ep1 delete: %v", err)
	}
	if recRes.MarkedMissing != 1 {
		t.Fatalf("expected ReconcileDisk to mark 1 newly missing file, got %+v", recRes)
	}
	seriesAfter, seriesTotal, err := env.svc.QueryItems(store.MediaItemQuery{ItemType: "series"})
	if err != nil || seriesTotal != 0 || len(seriesAfter) != 0 {
		t.Fatalf("expected series with all episodes missing to be hidden immediately, got total=%d items=%+v err=%v", seriesTotal, seriesAfter, err)
	}

	// 3. Recreating Deleted Movie within the 48h grace window restores it with watch state & favorite intact!
	writeSyntheticMP4(t, movDel, 1920, 1080, 6400, 256)
	recRestore, err := env.svc.ReconcileDisk(ctx, false)
	if err != nil {
		t.Fatalf("ReconcileDisk restore: %v", err)
	}
	if recRestore.RestoredFiles != 1 {
		t.Fatalf("expected 1 restored file, got %+v", recRestore)
	}
	restoredMovies, restoredTotal, err := env.svc.QueryItems(store.MediaItemQuery{ItemType: "movie", ProfileID: "default"})
	if err != nil || restoredTotal != 2 {
		t.Fatalf("expected 2 visible movies after restore, got total=%d err=%v", restoredTotal, err)
	}
	var foundRestored *model.MediaItem
	for i := range restoredMovies {
		if restoredMovies[i].ID == delMovie.ID {
			foundRestored = &restoredMovies[i]
		}
	}
	if foundRestored == nil || foundRestored.WatchState == nil || !foundRestored.WatchState.Favorited || foundRestored.WatchState.PositionMS != 120_000 {
		t.Fatalf("expected restored movie with preserved watch state & favorite, got %+v", foundRestored)
	}
}

func TestReconcileDisk_ProtectsUnmountedRootAndTriggersIncrementalScanOnNewFile(t *testing.T) {
	env := newTestMediaEnv(t, nil)
	ctx := context.Background()

	mov1 := filepath.Join(env.movieDir, "Dune (2021)", "Dune (2021).mp4")
	writeSyntheticMP4(t, mov1, 1920, 1080, 9000, 256)
	if _, err := env.svc.ScanAll(ctx, false); err != nil {
		t.Fatalf("ScanAll: %v", err)
	}

	// Simulate unmounted library root by moving the entire movie root directory aside temporarily.
	tempAside := env.movieDir + ".unmounted"
	if err := os.Rename(env.movieDir, tempAside); err != nil {
		t.Fatalf("rename movieDir aside: %v", err)
	}
	resUnmounted, err := env.svc.ReconcileDisk(ctx, false)
	if err != nil {
		t.Fatalf("ReconcileDisk unmounted: %v", err)
	}
	if resUnmounted.MarkedMissing != 0 || resUnmounted.PrunedFiles != 0 {
		t.Fatalf("expected unmounted root to protect indexed files, got %+v", resUnmounted)
	}
	_, total, _ := env.svc.QueryItems(store.MediaItemQuery{ItemType: "movie"})
	if total != 1 {
		t.Fatalf("expected movie preserved when root unmounted, got total=%d", total)
	}

	// Restore root directory and drop a new movie with a future mtime so dir mtime > last_scanned_at.
	if err := os.Rename(tempAside, env.movieDir); err != nil {
		t.Fatalf("restore movieDir: %v", err)
	}
	newMovDir := filepath.Join(env.movieDir, "Arrival (2016)")
	newMov := filepath.Join(newMovDir, "Arrival (2016).mp4")
	writeSyntheticMP4(t, newMov, 1920, 1080, 6900, 256)
	future := time.Now().Add(5 * time.Second)
	_ = os.Chtimes(env.movieDir, future, future)

	resNew, err := env.svc.ReconcileDisk(ctx, true)
	if err != nil {
		t.Fatalf("ReconcileDisk with new file: %v", err)
	}
	if !resNew.ScanTriggered {
		t.Fatalf("expected ReconcileDisk to detect root mtime change and trigger async scan, got %+v", resNew)
	}

	// Wait for background scan to finish and verify Arrival is indexed.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if !env.svc.GetScanStatus().Running {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	_, totalAfter, err := env.svc.QueryItems(store.MediaItemQuery{ItemType: "movie"})
	if err != nil || totalAfter != 2 {
		t.Fatalf("expected 2 movies after triggered incremental scan, got total=%d err=%v", totalAfter, err)
	}
}

func TestOnAccessSelfHealing_PlayInfoDetailAndStreamHideDeletedFilesImmediately(t *testing.T) {
	env := newTestMediaEnv(t, nil)
	ctx := context.Background()

	mv1 := filepath.Join(env.movieDir, "Matrix (1999)", "Matrix (1999).mp4")
	mv2 := filepath.Join(env.movieDir, "Blade Runner (1982)", "Blade Runner (1982).mp4")
	mv3a := filepath.Join(env.movieDir, "Interstellar (2014)", "Interstellar (2014) - 4K.mp4")
	mv3b := filepath.Join(env.movieDir, "Interstellar (2014)", "Interstellar (2014) - 1080p.mp4")
	writeSyntheticMP4(t, mv1, 1920, 1080, 8100, 256)
	writeSyntheticMP4(t, mv2, 1920, 1080, 7000, 256)
	writeSyntheticMP4(t, mv3a, 3840, 2160, 10100, 512)
	writeSyntheticMP4(t, mv3b, 1920, 1080, 10100, 256)

	if _, err := env.svc.ScanAll(ctx, false); err != nil {
		t.Fatalf("ScanAll: %v", err)
	}

	movies, _, _ := env.svc.QueryItems(store.MediaItemQuery{ItemType: "movie"})
	byTitle := make(map[string]model.MediaItem)
	for _, m := range movies {
		byTitle[m.Title] = m
	}

	// 1. Delete Matrix without scanning -> BuildPlayInfo self-heals & hides it immediately!
	if err := os.Remove(mv1); err != nil {
		t.Fatalf("remove mv1: %v", err)
	}
	if _, err := env.svc.BuildPlayInfo(ctx, byTitle["Matrix"].ID, "", "default", "http://example.local"); !errors.Is(err, ErrNoPlayableFiles) {
		t.Fatalf("expected ErrNoPlayableFiles for deleted Matrix, got %v", err)
	}
	recent1, _ := env.st.ListRecentlyAdded("default", 20)
	for _, it := range recent1 {
		if it.ID == byTitle["Matrix"].ID {
			t.Fatalf("expected Matrix hidden from RecentlyAdded after BuildPlayInfo self-heal")
		}
	}

	// 2. Delete Blade Runner without scanning -> ServeStream returns 404 AND hides it immediately!
	brDetail, err := env.st.GetMediaItem(byTitle["Blade Runner"].ID, "default")
	if err != nil || len(brDetail.Files) == 0 {
		t.Fatalf("load Blade Runner file: %v", err)
	}
	brFileID := brDetail.Files[0].ID
	if err := os.Remove(mv2); err != nil {
		t.Fatalf("remove mv2: %v", err)
	}
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/v1/media/stream/"+brFileID, nil)
	env.svc.ServeDirectStream(rec, req, brFileID)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("expected 404 from ServeDirectStream for deleted file, got %d", rec.Code)
	}
	recent2, _ := env.st.ListRecentlyAdded("default", 20)
	for _, it := range recent2 {
		if it.ID == byTitle["Blade Runner"].ID {
			t.Fatalf("expected Blade Runner hidden from RecentlyAdded after ServeStream self-heal")
		}
	}

	// 3. Delete only 4K version of Interstellar -> BuildPlayInfo & GetDetail fall back seamlessly to 1080p!
	if err := os.Remove(mv3a); err != nil {
		t.Fatalf("remove mv3a: %v", err)
	}
	playInfo, err := env.svc.BuildPlayInfo(ctx, byTitle["Interstellar"].ID, "", "default", "http://example.local")
	if err != nil {
		t.Fatalf("expected BuildPlayInfo to fall back to surviving 1080p version, got %v", err)
	}
	if filepath.Base(playInfo.SelectedFile.Path) != "Interstellar (2014) - 1080p.mp4" {
		t.Fatalf("expected 1080p fallback file, got %s", playInfo.SelectedFile.Path)
	}
}

func TestWatchRelevantNameFilterAndBackgroundQuickReconcileLoop(t *testing.T) {
	quarantine := map[string]bool{".ai-organize-quarantine": true}
	if !isWatchRelevantName("Movie.2024.mkv", false, quarantine) {
		t.Fatalf("expected video file to be watch-relevant")
	}
	if !isWatchRelevantName("Movie.2024.zh.ass", false, quarantine) {
		t.Fatalf("expected subtitle file to be watch-relevant")
	}
	if !isWatchRelevantName("Season 1", true, quarantine) {
		t.Fatalf("expected normal directory to be watch-relevant")
	}
	for _, ignored := range []string{"movie.nfo", "poster.jpg", "fanart.png", ".DS_Store", "video.mkv.!qB", "video.mkv.part", "sample.mkv"} {
		if isWatchRelevantName(ignored, false, quarantine) {
			t.Fatalf("expected %q to be ignored by watcher filter", ignored)
		}
	}
	if isWatchRelevantName(".ai-organize-quarantine", true, quarantine) || isWatchRelevantName(".hidden", true, quarantine) {
		t.Fatalf("expected hidden/quarantine dirs to be ignored by watcher filter")
	}

	// Verify background quick-reconcile ticker automatically hides deleted files and shuts down cleanly under -race.
	env := newTestMediaEnv(t, nil)
	env.svc.quickReconcileInterval = 40 * time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	mov := filepath.Join(env.movieDir, "AutoSync (2025)", "AutoSync (2025).mp4")
	writeSyntheticMP4(t, mov, 1920, 1080, 5000, 256)
	if _, err := env.svc.ScanAll(ctx, false); err != nil {
		t.Fatalf("ScanAll: %v", err)
	}

	env.svc.Start(ctx)
	defer func() { _ = env.svc.Close() }()

	if err := os.Remove(mov); err != nil {
		t.Fatalf("remove mov: %v", err)
	}

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		_, total, err := env.svc.QueryItems(store.MediaItemQuery{ItemType: "movie"})
		if err == nil && total == 0 {
			return
		}
		time.Sleep(30 * time.Millisecond)
	}
	t.Fatalf("expected background quick-reconcile loop to hide deleted movie automatically")
}

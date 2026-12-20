package media

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"velabox/internal/config"
	"velabox/internal/model"
	"velabox/internal/store"
)

func TestDeleteItem_MovieSidecarsArtworkAndProtectedCategoryBoundary(t *testing.T) {
	env := newTestMediaEnv(t, nil)
	ctx := context.Background()

	catDir := filepath.Join(env.movieDir, "华语电影")
	movDir := filepath.Join(catDir, "Inception (2010)")
	subsDir := filepath.Join(movDir, "Subs")
	stemSubDir := filepath.Join(subsDir, "Inception (2010)")
	if err := os.MkdirAll(stemSubDir, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}

	movPath := filepath.Join(movDir, "Inception (2010).mp4")
	writeSyntheticMP4(t, movPath, 1920, 1080, 7200, 1024)

	sidecars := []string{
		filepath.Join(movDir, "Inception (2010).zh.srt"),
		filepath.Join(movDir, "Inception (2010).nfo"),
		filepath.Join(movDir, "Inception (2010)-poster.jpg"),
		filepath.Join(movDir, "Inception (2010)-thumb.jpg"),
		filepath.Join(subsDir, "Inception (2010).en.srt"),
		filepath.Join(stemSubDir, "2_English.srt"),
		filepath.Join(movDir, "movie.nfo"),
		filepath.Join(movDir, "poster.jpg"),
		filepath.Join(movDir, "fanart.jpg"),
		filepath.Join(movDir, "clearlogo.png"),
		filepath.Join(movDir, ".DS_Store"),
	}
	for _, p := range sidecars {
		if err := os.WriteFile(p, []byte("sidecar-content"), 0o644); err != nil {
			t.Fatalf("write sidecar %s: %v", p, err)
		}
	}

	// Seed an organized_sources entry that must survive media deletion so qB won't re-import.
	origSrc := "/downloads/Inception.2010.1080p.mkv"
	if _, err := env.st.AddOrganizeRecord(&model.OrganizeRecord{
		RunID:        "run-1",
		SourceType:   "qb",
		SourcePath:   origSrc,
		TargetPath:   movPath,
		TransferMode: "hardlink",
		MediaType:    model.MediaTypeMovie,
		Title:        "Inception",
		Status:       "success",
		CreatedAt:    time.Now().UTC(),
	}); err != nil {
		t.Fatalf("AddOrganizeRecord: %v", err)
	}

	var deletedHookCalls atomic.Int32
	env.svc.SetOnMediaDeleted(func() {
		deletedHookCalls.Add(1)
	})

	if _, err := env.svc.ScanAll(ctx, false); err != nil {
		t.Fatalf("ScanAll: %v", err)
	}

	movies, total, err := env.svc.QueryItems(store.MediaItemQuery{ItemType: "movie"})
	if err != nil || total != 1 {
		t.Fatalf("expected 1 movie, total=%d err=%v", total, err)
	}
	movieID := movies[0].ID

	res, err := env.svc.DeleteItem(ctx, movieID, model.MediaDeleteOptions{DeleteFiles: true})
	if err != nil {
		t.Fatalf("DeleteItem: %v", err)
	}
	if !res.Deleted || !res.FilesDeletedOnDisk {
		t.Fatalf("unexpected delete result: %+v", res)
	}
	if res.ItemID != movieID || !slices.Contains(res.RemovedItemIDs, movieID) {
		t.Fatalf("expected removed_item_ids to include %s, got %+v", movieID, res.RemovedItemIDs)
	}
	if res.DeletedBytes <= 0 || res.ReclaimedBytes != res.DeletedBytes {
		t.Fatalf("expected positive matching deleted/reclaimed bytes, got deleted=%d reclaimed=%d", res.DeletedBytes, res.ReclaimedBytes)
	}
	if deletedHookCalls.Load() != 1 {
		t.Fatalf("expected onMediaDeleted called once, got %d", deletedHookCalls.Load())
	}

	// Video, all sidecars, and empty movie dir must be removed.
	for _, gone := range append([]string{movPath, movDir}, sidecars...) {
		if _, err := os.Lstat(gone); !os.IsNotExist(err) {
			t.Fatalf("expected %s removed, lstat err=%v", gone, err)
		}
	}

	// Protected category dir and library root MUST remain intact.
	for _, keep := range []string{catDir, env.movieDir} {
		fi, err := os.Stat(keep)
		if err != nil || !fi.IsDir() {
			t.Fatalf("expected protected dir %s preserved, err=%v", keep, err)
		}
	}

	// DB & CatalogSnapshot must both reflect removal immediately.
	if _, err := env.st.GetMediaItem(movieID, "default"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("expected sql.ErrNoRows for deleted movie, got %v", err)
	}
	if items, tot, err := env.svc.QueryItems(store.MediaItemQuery{ItemType: "movie"}); err != nil || tot != 0 || len(items) != 0 {
		t.Fatalf("expected 0 movies in snapshot, got tot=%d len=%d err=%v", tot, len(items), err)
	}

	// organized_sources ledger MUST remain intact.
	if ok, err := env.st.HasOrganizedSource(origSrc); err != nil || !ok {
		t.Fatalf("expected organized_sources entry preserved, ok=%v err=%v", ok, err)
	}

	// Unknown user file inside a movie directory must NOT be deleted (dir stays non-empty).
	userMovDir := filepath.Join(env.movieDir, "KeepNotes (2023)")
	userMovPath := filepath.Join(userMovDir, "KeepNotes (2023).mp4")
	writeSyntheticMP4(t, userMovPath, 1920, 1080, 3600, 256)
	notesPath := filepath.Join(userMovDir, "notes.txt")
	if err := os.WriteFile(notesPath, []byte("personal note"), 0o644); err != nil {
		t.Fatalf("write notes: %v", err)
	}
	if _, err := env.svc.ScanAll(ctx, false); err != nil {
		t.Fatalf("ScanAll 2: %v", err)
	}
	movies2, _, _ := env.svc.QueryItems(store.MediaItemQuery{ItemType: "movie"})
	if len(movies2) != 1 {
		t.Fatalf("expected 1 movie, got %d", len(movies2))
	}
	if _, err := env.svc.DeleteItem(ctx, movies2[0].ID, model.MediaDeleteOptions{DeleteFiles: true}); err != nil {
		t.Fatalf("DeleteItem KeepNotes: %v", err)
	}
	if _, err := os.Stat(notesPath); err != nil {
		t.Fatalf("expected unknown user file notes.txt preserved, err=%v", err)
	}
}

func TestDeleteFile_MultiVersionPreservesSiblingAndRemovesItemOnLastFile(t *testing.T) {
	env := newTestMediaEnv(t, nil)
	ctx := context.Background()

	movDir := filepath.Join(env.movieDir, "Dune (2021)")
	p4K := filepath.Join(movDir, "Dune (2021) - 4K.mp4")
	p1080 := filepath.Join(movDir, "Dune (2021) - 1080p.mp4")
	writeSyntheticMP4(t, p4K, 3840, 2160, 9300, 1024)
	writeSyntheticMP4(t, p1080, 1920, 1080, 9300, 512)

	sub4K := filepath.Join(movDir, "Dune (2021) - 4K.zh.srt")
	nfo4K := filepath.Join(movDir, "Dune (2021) - 4K.nfo")
	sub1080 := filepath.Join(movDir, "Dune (2021) - 1080p.zh.srt")
	movieNFO := filepath.Join(movDir, "movie.nfo")
	posterJPG := filepath.Join(movDir, "poster.jpg")
	for _, p := range []string{sub4K, nfo4K, sub1080, movieNFO, posterJPG} {
		if err := os.WriteFile(p, []byte("test"), 0o644); err != nil {
			t.Fatalf("write %s: %v", p, err)
		}
	}

	if _, err := env.svc.ScanAll(ctx, false); err != nil {
		t.Fatalf("ScanAll: %v", err)
	}

	movies, _, err := env.svc.QueryItems(store.MediaItemQuery{ItemType: "movie"})
	if err != nil || len(movies) != 1 {
		t.Fatalf("expected 1 multi-version movie, got %d err=%v", len(movies), err)
	}
	movieID := movies[0].ID
	item, err := env.st.GetMediaItem(movieID, "default")
	if err != nil || len(item.Files) != 2 {
		t.Fatalf("expected 2 versions, got %d err=%v", len(item.Files), err)
	}

	f4KID := fileIDForPath(p4K)
	f1080ID := fileIDForPath(p1080)

	// 1. Delete only 4K file -> sibling 1080p, sibling sidecar, movie.nfo, poster.jpg, and item remain!
	res1, err := env.svc.DeleteFile(ctx, f4KID, model.MediaDeleteOptions{DeleteFiles: true})
	if err != nil {
		t.Fatalf("DeleteFile 4K: %v", err)
	}
	if !res1.Deleted || len(res1.RemovedItemIDs) != 0 || res1.FileID != f4KID {
		t.Fatalf("unexpected DeleteFile 4K result: %+v", res1)
	}
	for _, gone := range []string{p4K, sub4K, nfo4K} {
		if _, err := os.Lstat(gone); !os.IsNotExist(err) {
			t.Fatalf("expected %s removed, err=%v", gone, err)
		}
	}
	for _, keep := range []string{p1080, sub1080, movieNFO, posterJPG, movDir} {
		if _, err := os.Stat(keep); err != nil {
			t.Fatalf("expected sibling/shared asset %s preserved, err=%v", keep, err)
		}
	}
	itemAfter1, err := env.st.GetMediaItem(movieID, "default")
	if err != nil || len(itemAfter1.Files) != 1 || itemAfter1.Files[0].ID != f1080ID {
		t.Fatalf("expected movie intact with 1080p version, got %+v err=%v", itemAfter1, err)
	}

	// 2. Delete last remaining file (1080p) -> movie item + shared artwork + empty dir all removed!
	res2, err := env.svc.DeleteFile(ctx, f1080ID, model.MediaDeleteOptions{DeleteFiles: true})
	if err != nil {
		t.Fatalf("DeleteFile 1080p: %v", err)
	}
	if !res2.Deleted || !slices.Contains(res2.RemovedItemIDs, movieID) {
		t.Fatalf("expected movieID removed after last file deleted, got %+v", res2)
	}
	for _, gone := range []string{p1080, sub1080, movieNFO, posterJPG, movDir} {
		if _, err := os.Lstat(gone); !os.IsNotExist(err) {
			t.Fatalf("expected %s removed after last version deleted, err=%v", gone, err)
		}
	}
	if _, err := env.st.GetMediaItem(movieID, "default"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("expected sql.ErrNoRows for movie, got %v", err)
	}
}

func TestDeleteItem_EpisodePrunesEmptySeasonAndEmptySeriesNoPhantoms(t *testing.T) {
	env := newTestMediaEnv(t, nil)
	ctx := context.Background()

	seriesDir := filepath.Join(env.tvDir, "Andor (2022)")
	s1Dir := filepath.Join(seriesDir, "Season 01")
	s2Dir := filepath.Join(seriesDir, "Season 02")
	epS1E1 := filepath.Join(s1Dir, "Andor - S01E01.mp4")
	epS1E2 := filepath.Join(s1Dir, "Andor - S01E02.mp4")
	epS2E1 := filepath.Join(s2Dir, "Andor - S02E01.mp4")
	writeSyntheticMP4(t, epS1E1, 1920, 1080, 2700, 256)
	writeSyntheticMP4(t, epS1E2, 1920, 1080, 2700, 256)
	writeSyntheticMP4(t, epS2E1, 1920, 1080, 2700, 256)

	for _, meta := range []string{
		filepath.Join(seriesDir, "tvshow.nfo"),
		filepath.Join(seriesDir, "poster.jpg"),
		filepath.Join(s1Dir, "season.nfo"),
		filepath.Join(s1Dir, "season01-poster.jpg"),
		filepath.Join(s2Dir, "season02-poster.jpg"),
	} {
		if err := os.WriteFile(meta, []byte("meta"), 0o644); err != nil {
			t.Fatalf("write %s: %v", meta, err)
		}
	}

	if _, err := env.svc.ScanAll(ctx, false); err != nil {
		t.Fatalf("ScanAll: %v", err)
	}

	seriesList, _, err := env.svc.QueryItems(store.MediaItemQuery{ItemType: "series"})
	if err != nil || len(seriesList) != 1 {
		t.Fatalf("expected 1 series, got %d err=%v", len(seriesList), err)
	}
	seriesID := seriesList[0].ID

	eps, err := env.st.ListSeriesEpisodes(seriesID, "default")
	if err != nil || len(eps) != 3 {
		t.Fatalf("expected 3 episodes, got %d err=%v", len(eps), err)
	}
	var idS1E1, idS1E2, idS2E1, season1ID, season2ID string
	for _, ep := range eps {
		switch {
		case ep.SeasonNumber == 1 && ep.EpisodeNumber == 1:
			idS1E1, season1ID = ep.ID, ep.ParentID
		case ep.SeasonNumber == 1 && ep.EpisodeNumber == 2:
			idS1E2 = ep.ID
		case ep.SeasonNumber == 2 && ep.EpisodeNumber == 1:
			idS2E1, season2ID = ep.ID, ep.ParentID
		}
	}

	// 1. Delete sole episode in Season 02 -> prunes Season 02, preserves Season 01 and series!
	resS2, err := env.svc.DeleteItem(ctx, idS2E1, model.MediaDeleteOptions{DeleteFiles: true})
	if err != nil {
		t.Fatalf("DeleteItem S02E01: %v", err)
	}
	if !slices.Contains(resS2.RemovedItemIDs, idS2E1) || !slices.Contains(resS2.RemovedItemIDs, season2ID) {
		t.Fatalf("expected S02E01 & season02 removed, got %+v", resS2.RemovedItemIDs)
	}
	if slices.Contains(resS2.RemovedItemIDs, seriesID) {
		t.Fatalf("series must NOT be removed while Season 01 still has episodes: %+v", resS2.RemovedItemIDs)
	}
	if _, err := os.Lstat(s2Dir); !os.IsNotExist(err) {
		t.Fatalf("expected empty Season 02 dir removed, err=%v", err)
	}
	if _, err := os.Stat(filepath.Join(seriesDir, "tvshow.nfo")); err != nil {
		t.Fatalf("expected series tvshow.nfo preserved while Season 01 exists, err=%v", err)
	}

	// 2. Delete S01E01 -> S01E02 keeps Season 01 & series alive.
	resS1E1, err := env.svc.DeleteItem(ctx, idS1E1, model.MediaDeleteOptions{DeleteFiles: true})
	if err != nil {
		t.Fatalf("DeleteItem S01E01: %v", err)
	}
	if len(resS1E1.RemovedItemIDs) != 1 || resS1E1.RemovedItemIDs[0] != idS1E1 {
		t.Fatalf("expected only S01E01 removed, got %+v", resS1E1.RemovedItemIDs)
	}

	// 3. Delete last episode S01E02 -> prunes Season 01, an extra empty Season 03, AND Series on disk & DB (zero phantoms!).
	if err := env.st.UpsertMediaItem(&model.MediaItem{
		ID:           "sea-empty-extra",
		LibraryID:    "lib-tv",
		ParentID:     seriesID,
		SeriesID:     seriesID,
		ItemType:     "season",
		Title:        "Season 03",
		SeasonNumber: 3,
	}); err != nil {
		t.Fatalf("seed empty season 03: %v", err)
	}
	resLast, err := env.svc.DeleteItem(ctx, idS1E2, model.MediaDeleteOptions{DeleteFiles: true})
	if err != nil {
		t.Fatalf("DeleteItem S01E02: %v", err)
	}
	for _, wantID := range []string{idS1E2, season1ID, "sea-empty-extra", seriesID} {
		if !slices.Contains(resLast.RemovedItemIDs, wantID) {
			t.Fatalf("expected %s in removed_item_ids, got %+v", wantID, resLast.RemovedItemIDs)
		}
	}
	if _, err := env.st.GetMediaItem("sea-empty-extra", "default"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("expected empty Season 03 pruned along with series, got %v", err)
	}
	if _, err := os.Lstat(seriesDir); !os.IsNotExist(err) {
		t.Fatalf("expected empty series dir %s removed, err=%v", seriesDir, err)
	}
	if _, err := os.Stat(env.tvDir); err != nil {
		t.Fatalf("expected tv library root preserved, err=%v", err)
	}

	// Verify ZERO phantom 0-episode series in CatalogSnapshot or SQLite!
	seriesAfter, totalAfter, err := env.svc.QueryItems(store.MediaItemQuery{ItemType: "series"})
	if err != nil || totalAfter != 0 || len(seriesAfter) != 0 {
		t.Fatalf("expected 0 series in snapshot (no phantom), got total=%d len=%d err=%v", totalAfter, len(seriesAfter), err)
	}
	if _, err := env.st.GetMediaItem(seriesID, "default"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("expected sql.ErrNoRows for pruned series, got %v", err)
	}
}

func TestDeleteItem_SeriesCascadeAndNoProgressResurrection(t *testing.T) {
	env := newTestMediaEnv(t, nil)
	ctx := context.Background()

	s1Dir := filepath.Join(env.tvDir, "Severance (2022)", "Season 01")
	p1 := filepath.Join(s1Dir, "Severance - S01E01.mp4")
	p2 := filepath.Join(s1Dir, "Severance - S01E02.mp4")
	writeSyntheticMP4(t, p1, 1920, 1080, 3000, 256)
	writeSyntheticMP4(t, p2, 1920, 1080, 3000, 256)

	if _, err := env.svc.ScanAll(ctx, false); err != nil {
		t.Fatalf("ScanAll: %v", err)
	}

	seriesList, _, _ := env.svc.QueryItems(store.MediaItemQuery{ItemType: "series"})
	seriesID := seriesList[0].ID
	eps, err := env.st.ListSeriesEpisodes(seriesID, "default")
	if err != nil || len(eps) != 2 {
		t.Fatalf("expected 2 episodes, got %d err=%v", len(eps), err)
	}

	// Add markers, collection membership, and buffered (unflushed!) timeupdate watch states across profiles.
	if _, err := env.svc.SaveMarker(eps[0].ID, "intro", 10_000, 90_000, true); err != nil {
		t.Fatalf("SaveMarker: %v", err)
	}
	if _, err := env.svc.RecordProgress("default", eps[0].ID, fileIDForPath(p1), 450_000, 3_000_000, "timeupdate"); err != nil {
		t.Fatalf("RecordProgress default: %v", err)
	}
	if _, err := env.svc.RecordProgress("kids", eps[1].ID, fileIDForPath(p2), 200_000, 3_000_000, "timeupdate"); err != nil {
		t.Fatalf("RecordProgress kids: %v", err)
	}

	res, err := env.svc.DeleteItem(ctx, seriesID, model.MediaDeleteOptions{DeleteFiles: true})
	if err != nil {
		t.Fatalf("DeleteItem series: %v", err)
	}
	if !res.Deleted || len(res.RemovedItemIDs) < 4 {
		t.Fatalf("expected series + season + 2 episodes removed, got %+v", res.RemovedItemIDs)
	}

	// Simulate the 30s background progress flusher running after deletion — MUST NOT resurrect watch state!
	if err := env.svc.FlushPendingProgress(); err != nil {
		t.Fatalf("FlushPendingProgress: %v", err)
	}
	for _, checkID := range []string{seriesID, eps[0].ID, eps[1].ID} {
		for _, prof := range []string{"default", "kids"} {
			if ws, err := env.st.GetMediaWatchState(prof, checkID); !errors.Is(err, sql.ErrNoRows) {
				t.Fatalf("watch state resurrected for (%s, %s): %+v err=%v", prof, checkID, ws, err)
			}
		}
		if markers, err := env.st.ListMediaMarkers(checkID, ""); err != nil || len(markers) != 0 {
			t.Fatalf("expected 0 markers for %s, got %+v err=%v", checkID, markers, err)
		}
	}

	// Late heartbeats or watch-flag writes against deleted items must return sql.ErrNoRows.
	if _, err := env.svc.RecordProgress("default", eps[0].ID, "", 500_000, 3_000_000, "pause"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("expected sql.ErrNoRows for late RecordProgress on deleted ep, got %v", err)
	}
	tr := true
	if _, err := env.svc.SetWatchFlags("default", seriesID, &tr, nil, nil, nil); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("expected sql.ErrNoRows for SetWatchFlags on deleted series, got %v", err)
	}
}

func TestDeleteItem_KeepForeverHierarchyProtectionAndForce(t *testing.T) {
	env := newTestMediaEnv(t, nil)
	ctx := context.Background()

	s1Dir := filepath.Join(env.tvDir, "LockedShow (2024)", "Season 01")
	p1 := filepath.Join(s1Dir, "LockedShow - S01E01.mp4")
	p2 := filepath.Join(s1Dir, "LockedShow - S01E02.mp4")
	writeSyntheticMP4(t, p1, 1920, 1080, 2400, 256)
	writeSyntheticMP4(t, p2, 1920, 1080, 2400, 256)

	if _, err := env.svc.ScanAll(ctx, false); err != nil {
		t.Fatalf("ScanAll: %v", err)
	}

	seriesList, _, _ := env.svc.QueryItems(store.MediaItemQuery{ItemType: "series"})
	seriesID := seriesList[0].ID
	eps, _ := env.st.ListSeriesEpisodes(seriesID, "default")
	seasonID := eps[0].ParentID

	tr := true
	fa := false

	// 1. Upward protection: lock series on non-default profile "kids" -> blocks deleting child episode, season, and series!
	if _, err := env.svc.SetWatchFlags("kids", seriesID, nil, nil, nil, &tr); err != nil {
		t.Fatalf("lock series: %v", err)
	}
	for _, targetID := range []string{eps[0].ID, seasonID, seriesID} {
		if _, err := env.svc.DeleteItem(ctx, targetID, model.MediaDeleteOptions{DeleteFiles: true}); !errors.Is(err, ErrMediaItemLocked) {
			t.Fatalf("expected ErrMediaItemLocked deleting %s under locked series, got %v", targetID, err)
		}
	}
	if _, err := env.svc.DeleteFile(ctx, fileIDForPath(p1), model.MediaDeleteOptions{DeleteFiles: true}); !errors.Is(err, ErrMediaItemLocked) {
		t.Fatalf("expected ErrMediaItemLocked deleting file under locked series, got %v", err)
	}
	if _, err := os.Stat(p1); err != nil {
		t.Fatalf("locked episode file must stay on disk: %v", err)
	}

	// Unlock series.
	if _, err := env.svc.SetWatchFlags("kids", seriesID, nil, nil, nil, &fa); err != nil {
		t.Fatalf("unlock series: %v", err)
	}

	// 2. Downward protection: lock E02 -> blocks deleting series and season, allows deleting unlocked sibling E01!
	if _, err := env.svc.SetWatchFlags("default", eps[1].ID, nil, nil, nil, &tr); err != nil {
		t.Fatalf("lock E02: %v", err)
	}
	if _, err := env.svc.DeleteItem(ctx, seriesID, model.MediaDeleteOptions{DeleteFiles: true}); !errors.Is(err, ErrMediaItemLocked) {
		t.Fatalf("expected ErrMediaItemLocked deleting series with locked episode, got %v", err)
	}
	if _, err := env.svc.DeleteItem(ctx, seasonID, model.MediaDeleteOptions{DeleteFiles: true}); !errors.Is(err, ErrMediaItemLocked) {
		t.Fatalf("expected ErrMediaItemLocked deleting season with locked episode, got %v", err)
	}

	// Unlocked sibling E01 CAN be deleted!
	if _, err := env.svc.DeleteItem(ctx, eps[0].ID, model.MediaDeleteOptions{DeleteFiles: true}); err != nil {
		t.Fatalf("expected unlocked sibling E01 deletable, got %v", err)
	}

	// 3. force=true overrides keep_forever protection.
	resForce, err := env.svc.DeleteItem(ctx, seriesID, model.MediaDeleteOptions{DeleteFiles: true, Force: true})
	if err != nil {
		t.Fatalf("expected force=true delete to override lock, got %v", err)
	}
	if !resForce.Deleted {
		t.Fatalf("expected deleted=true with force, got %+v", resForce)
	}
	if _, err := os.Lstat(p2); !os.IsNotExist(err) {
		t.Fatalf("expected p2 deleted with force=true, err=%v", err)
	}
}

func TestDeleteItem_HardlinkUnlinkSucceedsWithZeroReclaimedBytes(t *testing.T) {
	env := newTestMediaEnv(t, nil)
	ctx := context.Background()

	seedDir := filepath.Join(env.rootDir, "seed")
	seedFile := filepath.Join(seedDir, "origin.mp4")
	writeSyntheticMP4(t, seedFile, 1920, 1080, 5400, 2048)

	movDir := filepath.Join(env.movieDir, "HardlinkMovie (2024)")
	if err := os.MkdirAll(movDir, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	linkedPath := filepath.Join(movDir, "HardlinkMovie (2024).mp4")
	if err := os.Link(seedFile, linkedPath); err != nil {
		t.Fatalf("os.Link: %v", err)
	}

	if _, err := env.svc.ScanAll(ctx, false); err != nil {
		t.Fatalf("ScanAll: %v", err)
	}
	movies, _, _ := env.svc.QueryItems(store.MediaItemQuery{ItemType: "movie"})
	if len(movies) != 1 {
		t.Fatalf("expected 1 movie, got %d", len(movies))
	}

	res, err := env.svc.DeleteItem(ctx, movies[0].ID, model.MediaDeleteOptions{DeleteFiles: true})
	if err != nil {
		t.Fatalf("DeleteItem hardlink: %v", err)
	}
	if !res.Deleted || !res.FilesDeletedOnDisk {
		t.Fatalf("expected hardlink deletion to succeed, got %+v", res)
	}
	if res.DeletedBytes <= 0 {
		t.Fatalf("expected positive DeletedBytes for hardlink, got %d", res.DeletedBytes)
	}
	if res.ReclaimedBytes != 0 {
		t.Fatalf("expected ReclaimedBytes == 0 for nlink>1 hardlink, got %d", res.ReclaimedBytes)
	}
	if _, err := os.Lstat(linkedPath); !os.IsNotExist(err) {
		t.Fatalf("expected hardlink removed from library, err=%v", err)
	}
	if _, err := os.Stat(seedFile); err != nil {
		t.Fatalf("expected original seeding source preserved, err=%v", err)
	}
}

func TestDeleteItem_ActiveStreamAndPathContainmentSecurity(t *testing.T) {
	env := newTestMediaEnv(t, nil)
	ctx := context.Background()

	// 1. Active direct/WebDAV stream protection & force override.
	movPath := filepath.Join(env.movieDir, "StreamMovie (2024)", "StreamMovie (2024).mp4")
	writeSyntheticMP4(t, movPath, 1920, 1080, 3600, 256)
	if _, err := env.svc.ScanAll(ctx, false); err != nil {
		t.Fatalf("ScanAll: %v", err)
	}
	movies, _, _ := env.svc.QueryItems(store.MediaItemQuery{ItemType: "movie"})
	streamItemID := movies[0].ID

	env.svc.AcquireStream(movPath)
	if _, err := env.svc.DeleteItem(ctx, streamItemID, model.MediaDeleteOptions{DeleteFiles: true}); !errors.Is(err, ErrMediaActivelyStreaming) {
		t.Fatalf("expected ErrMediaActivelyStreaming, got %v", err)
	}
	if _, err := os.Stat(movPath); err != nil {
		t.Fatalf("streaming file must remain intact on 409: %v", err)
	}
	// Force overrides active stream check.
	if _, err := env.svc.DeleteItem(ctx, streamItemID, model.MediaDeleteOptions{DeleteFiles: true, Force: true}); err != nil {
		t.Fatalf("expected force=true to override active stream, got %v", err)
	}
	env.svc.ReleaseStream(movPath)

	// 2. Path outside library root -> ErrMediaPathUnsafe (403).
	outsideDir := filepath.Join(env.rootDir, "outside")
	outsideFile := filepath.Join(outsideDir, "secret.mp4")
	writeSyntheticMP4(t, outsideFile, 1280, 720, 600, 128)
	seedSyntheticItem := func(id, fileID, path string) {
		if err := env.st.UpsertMediaItem(&model.MediaItem{
			ID:        id,
			LibraryID: "lib-movies",
			ItemType:  "movie",
			Title:     id,
		}); err != nil {
			t.Fatalf("UpsertMediaItem %s: %v", id, err)
		}
		if err := env.st.UpsertMediaFile(&model.MediaFile{
			ID:     fileID,
			ItemID: id,
			Path:   path,
			Size:   1024,
		}); err != nil {
			t.Fatalf("UpsertMediaFile %s: %v", fileID, err)
		}
	}

	seedSyntheticItem("mov-outside", "mf-outside", outsideFile)
	if _, err := env.svc.DeleteItem(ctx, "mov-outside", model.MediaDeleteOptions{DeleteFiles: true}); !errors.Is(err, ErrMediaPathUnsafe) {
		t.Fatalf("expected ErrMediaPathUnsafe for outside path, got %v", err)
	}
	if _, err := os.Stat(outsideFile); err != nil {
		t.Fatalf("outside file must NEVER be deleted: %v", err)
	}

	// 3. Path inside DataDir -> ErrMediaPathUnsafe (403).
	dataSecret := filepath.Join(env.dataDir, "secret.db")
	if err := os.WriteFile(dataSecret, []byte("secret"), 0o600); err != nil {
		t.Fatalf("write dataSecret: %v", err)
	}
	seedSyntheticItem("mov-datadir", "mf-datadir", dataSecret)
	if _, err := env.svc.DeleteItem(ctx, "mov-datadir", model.MediaDeleteOptions{DeleteFiles: true}); !errors.Is(err, ErrMediaPathUnsafe) {
		t.Fatalf("expected ErrMediaPathUnsafe for DataDir path, got %v", err)
	}
	if _, err := os.Stat(dataSecret); err != nil {
		t.Fatalf("DataDir file must NEVER be deleted: %v", err)
	}

	// 4. Parent symlink escaping outside library root -> ErrMediaPathUnsafe (403).
	escapeLink := filepath.Join(env.movieDir, "escape_parent")
	if err := os.Symlink(outsideDir, escapeLink); err != nil {
		t.Fatalf("symlink escape_parent: %v", err)
	}
	seedSyntheticItem("mov-escape", "mf-escape", filepath.Join(escapeLink, "secret.mp4"))
	if _, err := env.svc.DeleteItem(ctx, "mov-escape", model.MediaDeleteOptions{DeleteFiles: true}); !errors.Is(err, ErrMediaPathUnsafe) {
		t.Fatalf("expected ErrMediaPathUnsafe for escaping parent symlink, got %v", err)
	}
	if _, err := os.Stat(outsideFile); err != nil {
		t.Fatalf("outside file via parent symlink must NEVER be deleted: %v", err)
	}

	// 5. Leaf symlink inside library root -> unlinks ONLY symlink, leaves target intact!
	symDir := filepath.Join(env.movieDir, "LeafSymlink (2024)")
	if err := os.MkdirAll(symDir, 0o755); err != nil {
		t.Fatalf("mkdir symDir: %v", err)
	}
	leafLink := filepath.Join(symDir, "LeafSymlink (2024).mp4")
	if err := os.Symlink(outsideFile, leafLink); err != nil {
		t.Fatalf("symlink leafLink: %v", err)
	}
	seedSyntheticItem("mov-leafsym", "mf-leafsym", leafLink)
	resSym, err := env.svc.DeleteItem(ctx, "mov-leafsym", model.MediaDeleteOptions{DeleteFiles: true})
	if err != nil {
		t.Fatalf("expected leaf symlink deletion to succeed, got %v", err)
	}
	if !resSym.Deleted || resSym.ReclaimedBytes != 0 {
		t.Fatalf("unexpected leaf symlink delete result: %+v", resSym)
	}
	if _, err := os.Lstat(leafLink); !os.IsNotExist(err) {
		t.Fatalf("expected leaf symlink removed, err=%v", err)
	}
	if _, err := os.Stat(outsideFile); err != nil {
		t.Fatalf("symlink target outside root must remain untouched: %v", err)
	}

	// 6. DeleteFiles=false removes DB record without touching disk.
	dbOnlyPath := filepath.Join(env.movieDir, "DBOnly (2024)", "DBOnly (2024).mp4")
	writeSyntheticMP4(t, dbOnlyPath, 1920, 1080, 1800, 128)
	seedSyntheticItem("mov-dbonly", "mf-dbonly", dbOnlyPath)
	resDB, err := env.svc.DeleteItem(ctx, "mov-dbonly", model.MediaDeleteOptions{DeleteFiles: false})
	if err != nil {
		t.Fatalf("DeleteItem delete_files=false: %v", err)
	}
	if !resDB.Deleted || resDB.FilesDeletedOnDisk || resDB.DeletedBytes != 0 {
		t.Fatalf("unexpected delete_files=false result: %+v", resDB)
	}
	if _, err := os.Stat(dbOnlyPath); err != nil {
		t.Fatalf("expected disk file untouched when delete_files=false: %v", err)
	}

	// 7. Missing file on disk with DeleteFiles=true skips unlink gracefully and cleans DB.
	missingPath := filepath.Join(env.movieDir, "GoneMovie (2024)", "GoneMovie (2024).mp4")
	seedSyntheticItem("mov-gone", "mf-gone", missingPath)
	resGone, err := env.svc.DeleteItem(ctx, "mov-gone", model.MediaDeleteOptions{DeleteFiles: true})
	if err != nil {
		t.Fatalf("DeleteItem missing file: %v", err)
	}
	if !resGone.Deleted || resGone.Warning == "" {
		t.Fatalf("expected deleted=true with warning for already-missing file, got %+v", resGone)
	}
}

func TestDeleteItem_StopsActiveTranscodeRemuxAndHLSSessions(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("shell stub ffmpeg test requires POSIX shell")
	}
	env := newTestMediaEnv(t, nil)
	ctx := context.Background()

	// Create a fake ffmpeg binary supporting both piped remux (-f mp4 pipe:1) and HLS (-f hls <playlist>).
	binDir := t.TempDir()
	fakeFFmpeg := filepath.Join(binDir, "ffmpeg")
	script := `#!/bin/sh
last=""
for arg in "$@"; do last="$arg"; done
case "$last" in
  *.m3u8)
    dir=$(dirname "$last")
    printf 'tsdata' > "$dir/seg_00000.ts"
    printf '#EXTM3U\n#EXT-X-VERSION:3\n#EXTINF:4.0,\nseg_00000.ts\n' > "$last"
    sleep 30
    ;;
  *)
    printf '00000018ftypmp4200000000'
    sleep 30
    ;;
esac
`
	if err := os.WriteFile(fakeFFmpeg, []byte(script), 0o755); err != nil {
		t.Fatalf("write fake ffmpeg: %v", err)
	}
	if _, err := env.cfgMgr.Modify(func(c *config.Config) error {
		c.Media.EnableTranscode = true
		c.Media.FFmpegPath = fakeFFmpeg
		c.Media.MaxTranscodeSessions = 4
		return nil
	}); err != nil {
		t.Fatalf("cfgMgr.Modify: %v", err)
	}
	env.tmMgr.RefreshCapabilities()

	movPath := filepath.Join(env.movieDir, "RemuxMovie (2024)", "RemuxMovie (2024).mp4")
	writeSyntheticMP4(t, movPath, 1920, 1080, 3600, 256)
	if _, err := env.svc.ScanAll(ctx, false); err != nil {
		t.Fatalf("ScanAll: %v", err)
	}
	movies, _, _ := env.svc.QueryItems(store.MediaItemQuery{ItemType: "movie"})
	movieID := movies[0].ID
	fileID := fileIDForPath(movPath)

	// Start an active HLS session for fileID.
	sid, playlistPath, err := env.tmMgr.EnsureHLSSession(ctx, fileID, movPath, 0, 0)
	if err != nil || sid == "" {
		t.Fatalf("EnsureHLSSession: sid=%q err=%v", sid, err)
	}
	hlsDir := filepath.Dir(playlistPath)
	if _, err := os.Stat(hlsDir); err != nil {
		t.Fatalf("expected HLS session dir %s to exist: %v", hlsDir, err)
	}

	// Start a live remux stream in background goroutine.
	remuxDone := make(chan struct{})
	go func() {
		defer close(remuxDone)
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/api/v1/media/remux/"+fileID+".mp4", nil)
		env.svc.ServeRemuxStream(rec, req, fileID, 0, 0)
	}()

	// Wait until both HLS and remux are registered as active.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if env.tmMgr.ActiveTranscodes() >= 2 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if env.tmMgr.ActiveTranscodes() < 2 {
		t.Fatalf("expected >=2 active transcodes (HLS + remux) before delete, got %d", env.tmMgr.ActiveTranscodes())
	}

	// DeleteItem must terminate BOTH the HLS session (cleaning its temp dir) AND the live remux stream!
	res, err := env.svc.DeleteItem(ctx, movieID, model.MediaDeleteOptions{DeleteFiles: true})
	if err != nil {
		t.Fatalf("DeleteItem while remuxing: %v", err)
	}
	if !res.Deleted {
		t.Fatalf("expected deleted=true, got %+v", res)
	}

	select {
	case <-remuxDone:
	case <-time.After(3 * time.Second):
		t.Fatalf("expected remux goroutine to terminate promptly after DeleteItem")
	}
	if env.tmMgr.ActiveTranscodes() != 0 {
		t.Fatalf("expected 0 active transcodes after delete, got %d", env.tmMgr.ActiveTranscodes())
	}
	if _, err := os.Lstat(hlsDir); !os.IsNotExist(err) {
		t.Fatalf("expected HLS session temp dir %s removed on delete, err=%v", hlsDir, err)
	}
}

func TestBuildVelaPlayQueue_CentersLargeSeriesWindowAndEmptyReturnsErrNoPlayableFiles(t *testing.T) {
	env := newTestMediaEnv(t, nil)
	ctx := context.Background()

	if err := env.st.UpsertMediaLibrary(&model.MediaLibrary{
		ID:        "lib-tv",
		Name:      "剧集",
		MediaType: "tv",
		Paths:     []string{env.tvDir},
		Enabled:   true,
	}); err != nil {
		t.Fatalf("UpsertMediaLibrary: %v", err)
	}

	seriesID := "ser-long-600"
	seasonID := "sea-long-600-s1"
	items := make([]model.MediaItem, 0, 602)
	files := make([]model.MediaFile, 0, 600)
	items = append(items,
		model.MediaItem{ID: seriesID, LibraryID: "lib-tv", ItemType: "series", Title: "Long Anime"},
		model.MediaItem{ID: seasonID, LibraryID: "lib-tv", ParentID: seriesID, SeriesID: seriesID, ItemType: "season", Title: "Season 1", SeasonNumber: 1},
	)
	for ep := 1; ep <= 600; ep++ {
		epID := fmt.Sprintf("ep-long-%03d", ep)
		items = append(items, model.MediaItem{
			ID:            epID,
			LibraryID:     "lib-tv",
			ParentID:      seasonID,
			SeriesID:      seriesID,
			ItemType:      "episode",
			Title:         fmt.Sprintf("Episode %d", ep),
			SeasonNumber:  1,
			EpisodeNumber: ep,
		})
		files = append(files, model.MediaFile{
			ID:     fmt.Sprintf("mf-long-%03d", ep),
			ItemID: epID,
			Path:   filepath.Join(env.tvDir, "Long Anime", "Season 01", fmt.Sprintf("S01E%03d.mp4", ep)),
			Size:   1024,
		})
	}
	if err := env.st.UpsertMediaItemsBatch(items); err != nil {
		t.Fatalf("UpsertMediaItemsBatch: %v", err)
	}
	if err := env.st.UpsertMediaFilesBatch(files); err != nil {
		t.Fatalf("UpsertMediaFilesBatch: %v", err)
	}

	for _, epNum := range []int{10, 300, 550, 600} {
		targetID := fmt.Sprintf("ep-long-%03d", epNum)
		q, err := env.svc.BuildVelaPlayQueue(ctx, targetID, "default", "http://nas.local:3000")
		if err != nil {
			t.Fatalf("BuildVelaPlayQueue(%s): %v", targetID, err)
		}
		if len(q.Items) != 500 {
			t.Fatalf("expected 500 items for %s, got %d", targetID, len(q.Items))
		}
		if q.CurrentItemID != targetID {
			t.Fatalf("expected CurrentItemID=%s, got %s", targetID, q.CurrentItemID)
		}
		found := false
		for _, qi := range q.Items {
			if qi.ItemID == targetID {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("expected currentItemID %s to be inside 500-episode window [%s..%s]", targetID, q.Items[0].ItemID, q.Items[len(q.Items)-1].ItemID)
		}
	}

	// Empty playable files must return ErrNoPlayableFiles.
	if err := env.st.UpsertMediaItem(&model.MediaItem{
		ID:        "mov-no-files",
		LibraryID: "lib-tv",
		ItemType:  "movie",
		Title:     "Ghost Movie",
	}); err != nil {
		t.Fatalf("UpsertMediaItem empty: %v", err)
	}
	if _, err := env.svc.BuildVelaPlayQueue(ctx, "mov-no-files", "default", "http://nas.local:3000"); !errors.Is(err, ErrNoPlayableFiles) {
		t.Fatalf("expected ErrNoPlayableFiles for 0-file item, got %v", err)
	}
}

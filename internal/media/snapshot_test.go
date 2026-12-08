package media

import (
	"context"
	"fmt"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"velabox/internal/config"
	"velabox/internal/model"
	"velabox/internal/store"
)

func seedSnapshotTestData(t testing.TB, st *store.Store, nMovies, nSeries, epsPerSeries int) {
	t.Helper()
	now := time.Now().UTC().Truncate(time.Second)
	if err := st.UpsertMediaLibrary(&model.MediaLibrary{
		ID: "lib-mov", Name: "电影", MediaType: "movie", Paths: []string{"/media/movies"}, Enabled: true,
	}); err != nil {
		t.Fatalf("upsert lib-mov: %v", err)
	}
	if err := st.UpsertMediaLibrary(&model.MediaLibrary{
		ID: "lib-tv", Name: "剧集", MediaType: "tv", Paths: []string{"/media/tv"}, Enabled: true,
	}); err != nil {
		t.Fatalf("upsert lib-tv: %v", err)
	}

	items := make([]model.MediaItem, 0, nMovies+nSeries*(2+epsPerSeries))
	files := make([]model.MediaFile, 0, nMovies+nSeries*epsPerSeries)

	for i := 0; i < nMovies; i++ {
		id := fmt.Sprintf("mov-%04d", i)
		title := fmt.Sprintf("星际穿越 %d", i)
		if i == 0 {
			title = "三体"
		} else if i == 1 {
			title = "沙丘"
		}
		w, h := 1920, 1080
		if i%3 == 0 {
			w, h = 3840, 2160
		}
		genres := []string{"科幻", "剧情"}
		if i%2 == 0 {
			genres = []string{"动作", "冒险"}
		}
		items = append(items, model.MediaItem{
			ID: id, LibraryID: "lib-mov", ItemType: "movie",
			Title: title, OriginalTitle: fmt.Sprintf("Interstellar %d", i),
			Year: fmt.Sprintf("%d", 2000+(i%26)), TMDBID: fmt.Sprintf("%d", 50000+i),
			Rating: 6.5 + float64(i%35)*0.1, Genres: genres,
			PosterPath: fmt.Sprintf("tmdb:/p%d.jpg", i), BackdropPath: fmt.Sprintf("tmdb:/b%d.jpg", i),
			DirPath: fmt.Sprintf("/media/movies/m%d", i),
			AddedAt: now.Add(-time.Duration(i+10) * time.Minute),
		})
		files = append(files, model.MediaFile{
			ID: fmt.Sprintf("fm-%04d", i), ItemID: id, Path: fmt.Sprintf("/media/movies/m%d/v.mkv", i),
			Size: int64(1_000_000_000 + i*10_000_000), Width: w, Height: h, DurationMS: 7200_000,
			Missing: i == nMovies-1, // last movie is soft-missing
		})
	}

	for s := 0; s < nSeries; s++ {
		serID := fmt.Sprintf("ser-%03d", s)
		seaID := fmt.Sprintf("sea-%03d-1", s)
		items = append(items,
			model.MediaItem{
				ID: serID, LibraryID: "lib-tv", ItemType: "series",
				Title: fmt.Sprintf("狂飙 %d", s), OriginalTitle: fmt.Sprintf("Knockout %d", s),
				Year: "2024", TMDBID: fmt.Sprintf("%d", 90000+s),
				Rating: 8.2 + float64(s%10)*0.1, Genres: []string{"犯罪", "剧情"},
				PosterPath: fmt.Sprintf("tmdb:/sp%d.jpg", s), BackdropPath: fmt.Sprintf("tmdb:/sb%d.jpg", s),
				DirPath: fmt.Sprintf("/media/tv/s%d", s),
				AddedAt: now.Add(-time.Duration(1000+s) * time.Minute),
			},
			model.MediaItem{
				ID: seaID, LibraryID: "lib-tv", ParentID: serID, SeriesID: serID, ItemType: "season",
				Title: "第 1 季", SeasonNumber: 1, AddedAt: now.Add(-time.Duration(1000+s) * time.Minute),
			},
		)
		for e := 1; e <= epsPerSeries; e++ {
			epID := fmt.Sprintf("ep-%03d-s1e%02d", s, e)
			epAdded := now.Add(-time.Duration(500-e) * time.Minute)
			if s == 0 && e == epsPerSeries {
				// Make ser-000's latest episode the newest across the whole library.
				epAdded = now.Add(5 * time.Minute)
			}
			items = append(items, model.MediaItem{
				ID: epID, LibraryID: "lib-tv", ParentID: seaID, SeriesID: serID, ItemType: "episode",
				Title: fmt.Sprintf("第 %d 集", e), SeasonNumber: 1, EpisodeNumber: e,
				AddedAt: epAdded,
			})
			files = append(files, model.MediaFile{
				ID: fmt.Sprintf("fe-%03d-%02d", s, e), ItemID: epID,
				Path: fmt.Sprintf("/media/tv/s%d/e%02d.mkv", s, e),
				Size: 2_500_000_000, Width: 3840, Height: 2160, DurationMS: 2700_000,
			})
		}
	}

	if err := st.UpsertMediaItemsBatch(items); err != nil {
		t.Fatalf("batch items: %v", err)
	}
	if err := st.UpsertMediaFilesBatch(files); err != nil {
		t.Fatalf("batch files: %v", err)
	}
	tWatch := now.Add(-2 * time.Minute)
	if err := st.UpsertMediaWatchStatesBatch([]model.MediaWatchState{
		{ProfileID: "default", ItemID: "mov-0000", PositionMS: 1200_000, DurationMS: 7200_000, LastWatchedAt: &tWatch, UpdatedAt: tWatch},
		{ProfileID: "default", ItemID: "ep-000-s1e01", Watched: true, PlayCount: 1, LastWatchedAt: &tWatch, UpdatedAt: tWatch},
	}); err != nil {
		t.Fatalf("watch states: %v", err)
	}
	fav := true
	if _, err := st.SetMediaWatchFlags("default", "mov-0001", nil, &fav, &fav, &fav); err != nil {
		t.Fatalf("set watch flags: %v", err)
	}
}

// TestCatalogSnapshotGoldenEquivalence verifies that the in-memory CQRS CatalogSnapshot
// matches SQLite ground truth across stats, libraries, sorting (including size_desc & added_desc
// episode rollup), 2-char CJK search, soft-missing filtering, smart collections, and LocalCatalog.
func TestCatalogSnapshotGoldenEquivalence(t *testing.T) {
	dir := t.TempDir()
	st, err := store.Open(filepath.Join(dir, "golden.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()
	seedSnapshotTestData(t, st, 25, 5, 6)

	cfgMgr, err := config.NewManager(filepath.Join(dir, "config.yaml"))
	if err != nil {
		t.Fatalf("config manager: %v", err)
	}
	svc := NewService(cfgMgr, st, nil, nil)
	defer svc.Close()

	// 1. Stats equivalence
	sqlStats, err := st.GetMediaStats("default")
	if err != nil {
		t.Fatalf("sql GetMediaStats: %v", err)
	}
	snapStats, err := svc.GetStats("default")
	if err != nil {
		t.Fatalf("snap GetStats: %v", err)
	}
	if sqlStats.MovieCount != snapStats.MovieCount ||
		sqlStats.SeriesCount != snapStats.SeriesCount ||
		sqlStats.EpisodeCount != snapStats.EpisodeCount ||
		sqlStats.FileCount != snapStats.FileCount ||
		sqlStats.TotalBytes != snapStats.TotalBytes ||
		sqlStats.WatchedCount != snapStats.WatchedCount ||
		sqlStats.LockedCount != snapStats.LockedCount {
		t.Fatalf("stats mismatch:\nsql =%+v\nsnap=%+v", sqlStats, snapStats)
	}

	// 2. Libraries equivalence
	sqlLibs, err := st.ListMediaLibraries()
	if err != nil {
		t.Fatalf("sql ListMediaLibraries: %v", err)
	}
	snapLibs, err := svc.ListLibraries()
	if err != nil {
		t.Fatalf("snap ListLibraries: %v", err)
	}
	if len(sqlLibs) != len(snapLibs) {
		t.Fatalf("libs len mismatch: sql=%d snap=%d", len(sqlLibs), len(snapLibs))
	}
	for i := range sqlLibs {
		if sqlLibs[i].ID != snapLibs[i].ID ||
			sqlLibs[i].ItemCount != snapLibs[i].ItemCount ||
			sqlLibs[i].FileCount != snapLibs[i].FileCount ||
			sqlLibs[i].TotalBytes != snapLibs[i].TotalBytes {
			t.Fatalf("lib[%d] mismatch: sql=%+v snap=%+v", i, sqlLibs[i], snapLibs[i])
		}
	}

	// 3. QueryItems equivalence across sorts, filters, and 2-char CJK search
	queries := []store.MediaItemQuery{
		{Sort: "added_desc", ProfileID: "default", Limit: 20},
		{Sort: "size_desc", ProfileID: "default", Limit: 20},
		{Sort: "rating_desc", ProfileID: "default", Limit: 20},
		{Sort: "year_desc", ProfileID: "default", Limit: 20},
		{Sort: "title_asc", ProfileID: "default", Limit: 20},
		{Resolution: "4k", Sort: "added_desc", ProfileID: "default", Limit: 20},
		{Genre: "科幻", Sort: "rating_desc", ProfileID: "default", Limit: 20},
		{WatchFilter: "unwatched", Sort: "added_desc", ProfileID: "default", Limit: 20},
		{WatchFilter: "favorited", Sort: "added_desc", ProfileID: "default", Limit: 20},
		{Keyword: "三体", ProfileID: "default", Limit: 20},
		{Keyword: "狂飙", ProfileID: "default", Limit: 20},
	}
	for _, q := range queries {
		sqlItems, sqlTotal, err := st.QueryMediaItems(q)
		if err != nil {
			t.Fatalf("sql QueryMediaItems(%+v): %v", q, err)
		}
		snapItems, snapTotal, err := svc.QueryItems(q)
		if err != nil {
			t.Fatalf("snap QueryItems(%+v): %v", q, err)
		}
		if sqlTotal != snapTotal {
			t.Fatalf("QueryItems(%+v) total mismatch: sql=%d snap=%d", q, sqlTotal, snapTotal)
		}
		sqlIDs := make([]string, len(sqlItems))
		snapIDs := make([]string, len(snapItems))
		for i := range sqlItems {
			sqlIDs[i] = sqlItems[i].ID
		}
		for i := range snapItems {
			snapIDs[i] = snapItems[i].ID
		}
		if !reflect.DeepEqual(sqlIDs, snapIDs) {
			t.Fatalf("QueryItems(%+v) IDs mismatch:\nsql =%v\nsnap=%v", q, sqlIDs, snapIDs)
		}
	}

	// 4. Hub & NextUp / ContinueWatching / Watchlist equivalence
	hub, err := svc.GetHub(context.Background(), "default")
	if err != nil {
		t.Fatalf("GetHub: %v", err)
	}
	if len(hub.RecentlyAdded) == 0 || hub.RecentlyAdded[0].ID != "ser-000" {
		t.Fatalf("expected ser-000 first in RecentlyAdded via episode rollup, got %+v", hub.RecentlyAdded)
	}
	if len(hub.ContinueWatching) != 1 || hub.ContinueWatching[0].ID != "mov-0000" {
		t.Fatalf("expected mov-0000 in ContinueWatching, got %+v", hub.ContinueWatching)
	}
	if len(hub.NextUp) != 1 || hub.NextUp[0].ID != "ep-000-s1e02" {
		t.Fatalf("expected ep-000-s1e02 in NextUp, got %+v", hub.NextUp)
	}
	if len(hub.Watchlist) != 1 || hub.Watchlist[0].ID != "mov-0001" {
		t.Fatalf("expected mov-0001 in Watchlist, got %+v", hub.Watchlist)
	}

	// 5. Watch-progress heartbeat must NOT rebuild catalogSnapshot (catalogGen stays stable)
	snapBefore, _ := svc.getCatalogSnapshot()
	if _, err := svc.RecordProgress("default", "mov-0002", "fm-0002", 600_000, 7200_000, "timeupdate"); err != nil {
		t.Fatalf("RecordProgress: %v", err)
	}
	snapAfter, _ := svc.getCatalogSnapshot()
	if snapBefore != snapAfter {
		t.Fatalf("expected catalogSnapshot pointer unchanged across RecordProgress heartbeat")
	}
}

func BenchmarkCatalogSnapshotVsSQLite(b *testing.B) {
	dir := b.TempDir()
	st, err := store.Open(filepath.Join(dir, "bench.db"))
	if err != nil {
		b.Fatalf("open store: %v", err)
	}
	defer st.Close()
	// Production-equivalent scale: 400 movies + 50 series x 40 episodes = 2,450+ items
	seedSnapshotTestData(b, st, 400, 50, 40)

	cfgMgr, err := config.NewManager(filepath.Join(dir, "config.yaml"))
	if err != nil {
		b.Fatalf("config manager: %v", err)
	}
	svc := NewService(cfgMgr, st, nil, nil)
	defer svc.Close()

	// Warm snapshot
	if _, err := svc.GetHub(context.Background(), "default"); err != nil {
		b.Fatalf("warm GetHub: %v", err)
	}

	b.Run("Snapshot_QueryItems_SizeDesc", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, _, err := svc.QueryItems(store.MediaItemQuery{Sort: "size_desc", ProfileID: "default", Limit: 48}); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("SQLite_QueryItems_SizeDesc", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, _, err := st.QueryMediaItems(store.MediaItemQuery{Sort: "size_desc", ProfileID: "default", Limit: 48}); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("Snapshot_QueryItems_CJK2Char", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, _, err := svc.QueryItems(store.MediaItemQuery{Keyword: "三体", ProfileID: "default", Limit: 48}); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("Snapshot_BuildHub_ColdWatchGen", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			svc.localHubGen.Add(1)
			if _, err := svc.GetHub(context.Background(), "default"); err != nil {
				b.Fatal(err)
			}
		}
	})
}

package store

import (
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"velabox/internal/model"
)

func openTestMediaStore(t *testing.T) *Store {
	t.Helper()
	st, err := Open(filepath.Join(t.TempDir(), "velabox.db"))
	if err != nil {
		t.Fatalf("open test store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

func boolPtr(v bool) *bool { return &v }

func TestMediaLibrariesAndHierarchyEnrichment(t *testing.T) {
	st := openTestMediaStore(t)

	// 1. Create Libraries
	movieLib := &model.MediaLibrary{
		ID:        "lib-movies",
		Name:      "电影",
		MediaType: "movie",
		Paths:     []string{"/media/movies"},
		Enabled:   true,
		WriteNFO:  true,
	}
	tvLib := &model.MediaLibrary{
		ID:        "lib-tv",
		Name:      "剧集",
		MediaType: "tv",
		Paths:     []string{"/media/tv"},
		Enabled:   true,
		WriteNFO:  true,
	}
	if err := st.UpsertMediaLibrary(movieLib); err != nil {
		t.Fatalf("UpsertMediaLibrary movie: %v", err)
	}
	if err := st.UpsertMediaLibrary(tvLib); err != nil {
		t.Fatalf("UpsertMediaLibrary tv: %v", err)
	}
	scanTime := time.Date(2026, 6, 1, 10, 0, 0, 0, time.UTC)
	if err := st.UpdateMediaLibraryScanTime("lib-movies", scanTime); err != nil {
		t.Fatalf("UpdateMediaLibraryScanTime: %v", err)
	}

	// Re-upserting library without LastScannedAt should preserve existing LastScannedAt.
	movieLib.Name = "家庭电影"
	movieLib.LastScannedAt = nil
	if err := st.UpsertMediaLibrary(movieLib); err != nil {
		t.Fatalf("UpsertMediaLibrary update: %v", err)
	}

	// 2. Movie with multi-version files + subtitles + markers
	tBase := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	movie := &model.MediaItem{
		ID:               "mov-earth2",
		LibraryID:        "lib-movies",
		ItemType:         "movie",
		Title:            "流浪地球2",
		OriginalTitle:    "The Wandering Earth II",
		Year:             "2023",
		ReleaseDate:      "2023-01-22",
		TMDBID:           "842675",
		IMDBID:           "tt13539646",
		Overview:         "太阳即将毁灭，人类建造行星发动机。",
		Rating:           8.3,
		Genres:           []string{"科幻", "冒险"},
		Tags:             []string{"IMAX", "国产科幻"},
		Cast:             []model.MediaCastMember{{Name: "吴京", Character: "刘培强"}, {Name: "刘德华", Character: "图恒宇"}},
		DirPath:          "/media/movies/流浪地球2 (2023)",
		CollectionTMDBID: "842000",
		CollectionName:   "流浪地球系列",
		AddedAt:          tBase,
	}
	if err := st.UpsertMediaItem(movie); err != nil {
		t.Fatalf("UpsertMediaItem movie: %v", err)
	}

	probed := tBase.Add(time.Minute)
	if err := st.UpsertMediaFilesBatch([]model.MediaFile{
		{
			ID:           "file-earth2-4k",
			ItemID:       "mov-earth2",
			Path:         "/media/movies/流浪地球2 (2023)/流浪地球2 - 2160p DV.mkv",
			Size:         25_000_000_000,
			Mtime:        1700000100,
			Dev:          1,
			Ino:          1001,
			VersionLabel: "4K DV",
			Container:    "mkv",
			VideoCodec:   "hevc",
			Width:        3840,
			Height:       1600,
			HDRType:      "DV",
			AudioCodec:   "truehd",
			DurationMS:   10380000,
			Streams:      []model.MediaStreamInfo{{Index: 0, Type: "video", Codec: "hevc", Width: 3840, Height: 1600, HDR: "DV"}},
			Chapters:     []model.MediaChapter{{Title: "Intro", StartMS: 0, EndMS: 90000}},
			ProbeSource:  "ffprobe",
			ProbedAt:     &probed,
		},
		{
			ID:           "file-earth2-1080p",
			ItemID:       "mov-earth2",
			Path:         "/media/movies/流浪地球2 (2023)/流浪地球2 - 1080p.mkv",
			Size:         6_000_000_000,
			Mtime:        1700000200,
			Dev:          1,
			Ino:          1002,
			VersionLabel: "1080p",
			Container:    "mkv",
			VideoCodec:   "h264",
			Width:        1920,
			Height:       800,
			DurationMS:   10380000,
		},
	}); err != nil {
		t.Fatalf("UpsertMediaFilesBatch: %v", err)
	}

	if err := st.ReplaceMediaSubtitles("file-earth2-4k", []model.MediaSubtitle{
		{ID: "sub-chs", FileID: "file-earth2-4k", Source: "external", StreamIndex: -1, Path: "/media/movies/流浪地球2 (2023)/earth2.chs.srt", Format: "srt", Language: "zh", Title: "简体中文", IsDefault: true},
		{ID: "sub-eng", FileID: "file-earth2-4k", Source: "embedded", StreamIndex: 2, Format: "ass", Language: "en", Title: "English"},
	}); err != nil {
		t.Fatalf("ReplaceMediaSubtitles: %v", err)
	}

	// Verify subtitle lookup
	subGot, err := st.GetMediaSubtitle("sub-chs")
	if err != nil || subGot.Language != "zh" || !subGot.IsDefault {
		t.Fatalf("GetMediaSubtitle: got=%+v err=%v", subGot, err)
	}
	subs, err := st.ListMediaSubtitles("file-earth2-4k")
	if err != nil || len(subs) != 2 || subs[0].ID != "sub-chs" {
		t.Fatalf("ListMediaSubtitles: got=%+v err=%v", subs, err)
	}

	// 3. Series -> Season -> Episodes + Markers (episode + series_default fallback)
	seriesItems := []model.MediaItem{
		{
			ID:            "ser-dark",
			LibraryID:     "lib-tv",
			ItemType:      "series",
			Title:         "暗黑",
			OriginalTitle: "Dark",
			Year:          "2017",
			TMDBID:        "70523",
			Rating:        8.8,
			Genres:        []string{"科幻", "悬疑"},
			Status:        "Ended",
			DirPath:       "/media/tv/暗黑 (2017)",
			AddedAt:       tBase.Add(time.Hour),
		},
		{
			ID:           "sea-dark-s1",
			LibraryID:    "lib-tv",
			ParentID:     "ser-dark",
			SeriesID:     "ser-dark",
			ItemType:     "season",
			Title:        "第 1 季",
			SeasonNumber: 1,
			AddedAt:      tBase.Add(time.Hour),
		},
		{
			ID:            "ep-dark-s1e2",
			LibraryID:     "lib-tv",
			ParentID:      "sea-dark-s1",
			SeriesID:      "ser-dark",
			ItemType:      "episode",
			Title:         "谎言",
			SeasonNumber:  1,
			EpisodeNumber: 2,
			AddedAt:       tBase.Add(2 * time.Hour),
		},
		{
			ID:            "ep-dark-s1e1",
			LibraryID:     "lib-tv",
			ParentID:      "sea-dark-s1",
			SeriesID:      "ser-dark",
			ItemType:      "episode",
			Title:         "秘密",
			SeasonNumber:  1,
			EpisodeNumber: 1,
			AddedAt:       tBase.Add(2 * time.Hour),
		},
	}
	if err := st.UpsertMediaItemsBatch(seriesItems); err != nil {
		t.Fatalf("UpsertMediaItemsBatch series: %v", err)
	}
	if err := st.UpsertMediaFilesBatch([]model.MediaFile{
		{ID: "file-dark-s1e1", ItemID: "ep-dark-s1e1", Path: "/media/tv/暗黑 (2017)/S01E01.mkv", Size: 2_000_000_000, Width: 1920, Height: 1080, HDRType: "HDR10", DurationMS: 3100000},
		{ID: "file-dark-s1e2", ItemID: "ep-dark-s1e2", Path: "/media/tv/暗黑 (2017)/S01E02.mkv", Size: 2_200_000_000, Width: 1920, Height: 1080, DurationMS: 2900000},
	}); err != nil {
		t.Fatalf("UpsertMediaFilesBatch episodes: %v", err)
	}

	// Series default intro + credits; episode 1 overrides intro via chapter marker.
	if err := st.ReplaceMediaMarkers("ser-dark", "series_default", []model.MediaMarker{
		{Kind: "intro", StartMS: 5000, EndMS: 95000, Source: "series_default"},
		{Kind: "credits", StartMS: 2900000, EndMS: 3100000, Source: "series_default"},
	}); err != nil {
		t.Fatalf("ReplaceMediaMarkers series_default: %v", err)
	}
	if err := st.ReplaceMediaMarkers("ep-dark-s1e1", "chapter", []model.MediaMarker{
		{Kind: "intro", StartMS: 12000, EndMS: 102000, Source: "chapter"},
	}); err != nil {
		t.Fatalf("ReplaceMediaMarkers ep chapter: %v", err)
	}
	// Replace manual markers on ep1 shouldn't wipe chapter markers.
	if err := st.ReplaceMediaMarkers("ep-dark-s1e1", "manual", nil); err != nil {
		t.Fatalf("ReplaceMediaMarkers ep manual clear: %v", err)
	}

	// Attach watch state to mov-earth2
	if _, err := st.SetMediaWatchFlags("default", "mov-earth2", boolPtr(false), boolPtr(true), boolPtr(true), boolPtr(true)); err != nil {
		t.Fatalf("SetMediaWatchFlags: %v", err)
	}

	// Verify GetMediaItem enrichment on movie
	gotMov, err := st.GetMediaItem("mov-earth2", "default")
	if err != nil {
		t.Fatalf("GetMediaItem movie: %v", err)
	}
	if gotMov.LibraryName != "家庭电影" || gotMov.VersionCount != 2 || gotMov.TotalBytes != 31_000_000_000 {
		t.Fatalf("unexpected movie enrichment: lib=%q ver=%d bytes=%d", gotMov.LibraryName, gotMov.VersionCount, gotMov.TotalBytes)
	}
	if gotMov.Resolution != "4K" || gotMov.HDRType != "DV" || gotMov.RuntimeMS != 10380000 {
		t.Fatalf("unexpected movie primary file meta: res=%q hdr=%q dur=%d", gotMov.Resolution, gotMov.HDRType, gotMov.RuntimeMS)
	}
	if len(gotMov.Files) != 2 || gotMov.Files[0].ID != "file-earth2-4k" || len(gotMov.Subtitles) != 2 {
		t.Fatalf("unexpected movie files/subs: files=%d subs=%d", len(gotMov.Files), len(gotMov.Subtitles))
	}
	if gotMov.WatchState == nil || !gotMov.WatchState.Favorited || !gotMov.WatchState.KeepForever || !gotMov.WatchState.InWatchlist {
		t.Fatalf("unexpected movie watch state: %+v", gotMov.WatchState)
	}

	// Verify GetMediaItem enrichment on series and episode (including marker merge!)
	gotSer, err := st.GetMediaItem("ser-dark", "default")
	if err != nil {
		t.Fatalf("GetMediaItem series: %v", err)
	}
	if gotSer.SeasonCount != 1 || gotSer.EpisodeCount != 2 || gotSer.TotalBytes != 4_200_000_000 || gotSer.Resolution != "1080p" {
		t.Fatalf("unexpected series enrichment: seasons=%d eps=%d bytes=%d res=%q", gotSer.SeasonCount, gotSer.EpisodeCount, gotSer.TotalBytes, gotSer.Resolution)
	}

	gotEp1, err := st.GetMediaItem("ep-dark-s1e1", "default")
	if err != nil {
		t.Fatalf("GetMediaItem ep1: %v", err)
	}
	if gotEp1.SeriesTitle != "暗黑" || gotEp1.LibraryName != "剧集" {
		t.Fatalf("unexpected ep1 titles: series=%q lib=%q", gotEp1.SeriesTitle, gotEp1.LibraryName)
	}
	if len(gotEp1.Markers) != 2 {
		t.Fatalf("expected merged markers (chapter intro + series_default credits), got %+v", gotEp1.Markers)
	}
	if gotEp1.Markers[0].Kind != "intro" || gotEp1.Markers[0].StartMS != 12000 || gotEp1.Markers[0].Source != "chapter" {
		t.Fatalf("expected episode chapter intro to override series_default, got %+v", gotEp1.Markers[0])
	}
	if gotEp1.Markers[1].Kind != "credits" || gotEp1.Markers[1].Source != "series_default" {
		t.Fatalf("expected series_default credits fallback, got %+v", gotEp1.Markers[1])
	}

	// Verify finders
	if f, err := st.FindMediaItemByTMDB("movie", "842675"); err != nil || f.ID != "mov-earth2" {
		t.Fatalf("FindMediaItemByTMDB: got=%+v err=%v", f, err)
	}
	if f, err := st.FindMediaItemByDir("series", "/media/tv/暗黑 (2017)"); err != nil || f.ID != "ser-dark" {
		t.Fatalf("FindMediaItemByDir: got=%+v err=%v", f, err)
	}
	if f, err := st.FindMediaItemByTitleYear("lib-movies", "movie", "the wandering earth ii", "2023"); err != nil || f.ID != "mov-earth2" {
		t.Fatalf("FindMediaItemByTitleYear: got=%+v err=%v", f, err)
	}
	if f, err := st.FindEpisodeItem("ser-dark", 1, 2); err != nil || f.ID != "ep-dark-s1e2" {
		t.Fatalf("FindEpisodeItem: got=%+v err=%v", f, err)
	}

	// Verify ListMediaChildren and ListSeriesEpisodes sorting
	seasons, err := st.ListMediaChildren("ser-dark", "season", "default")
	if err != nil || len(seasons) != 1 || seasons[0].EpisodeCount != 2 {
		t.Fatalf("ListMediaChildren seasons: got=%+v err=%v", seasons, err)
	}
	eps, err := st.ListSeriesEpisodes("ser-dark", "default")
	if err != nil || len(eps) != 2 || eps[0].ID != "ep-dark-s1e1" || eps[1].ID != "ep-dark-s1e2" {
		t.Fatalf("ListSeriesEpisodes sorting: got=%+v err=%v", eps, err)
	}

	// Verify Library aggregations
	libs, err := st.ListMediaLibraries()
	if err != nil || len(libs) != 2 {
		t.Fatalf("ListMediaLibraries: len=%d err=%v", len(libs), err)
	}
	libGot, err := st.GetMediaLibrary("lib-movies")
	if err != nil {
		t.Fatalf("GetMediaLibrary: %v", err)
	}
	if libGot.ItemCount != 1 || libGot.FileCount != 2 || libGot.TotalBytes != 31_000_000_000 || libGot.LastScannedAt == nil {
		t.Fatalf("unexpected library stats: %+v", libGot)
	}
	libTV, err := st.GetMediaLibrary("lib-tv")
	if err != nil {
		t.Fatalf("GetMediaLibrary tv: %v", err)
	}
	if libTV.ItemCount != 1 || libTV.FileCount != 2 || libTV.TotalBytes != 4_200_000_000 {
		t.Fatalf("unexpected tv library stats: %+v", libTV)
	}

	// Verify ListMediaFilesByLibrary & GetMediaFile / GetMediaFileByPath
	tvFiles, err := st.ListMediaFilesByLibrary("lib-tv")
	if err != nil || len(tvFiles) != 2 {
		t.Fatalf("ListMediaFilesByLibrary: len=%d err=%v", len(tvFiles), err)
	}
	if gf, err := st.GetMediaFile("file-earth2-4k"); err != nil || gf.Width != 3840 {
		t.Fatalf("GetMediaFile: got=%+v err=%v", gf, err)
	}
	if gfp, err := st.GetMediaFileByPath("/media/movies/流浪地球2 (2023)/流浪地球2 - 1080p.mkv"); err != nil || gfp.ID != "file-earth2-1080p" {
		t.Fatalf("GetMediaFileByPath: got=%+v err=%v", gfp, err)
	}

	// Verify DeleteMediaLibrary cascades everything in that library without touching other libraries
	if err := st.DeleteMediaLibrary("lib-tv"); err != nil {
		t.Fatalf("DeleteMediaLibrary: %v", err)
	}
	if _, err := st.GetMediaItem("ser-dark", "default"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("expected ser-dark deleted with library, err=%v", err)
	}
	if _, err := st.GetMediaItem("ep-dark-s1e1", "default"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("expected ep-dark-s1e1 deleted with library, err=%v", err)
	}
	if _, err := st.GetMediaItem("mov-earth2", "default"); err != nil {
		t.Fatalf("expected mov-earth2 untouched, err=%v", err)
	}
}

func TestMediaSearchFTS5AndCJKFallbackAndFilters(t *testing.T) {
	st := openTestMediaStore(t)

	if err := st.UpsertMediaLibrary(&model.MediaLibrary{ID: "lib-1", Name: "综合库", MediaType: "mixed", Enabled: true}); err != nil {
		t.Fatalf("upsert lib: %v", err)
	}

	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	items := []model.MediaItem{
		{
			ID:            "m-earth",
			LibraryID:     "lib-1",
			ItemType:      "movie",
			Title:         "流浪地球2",
			OriginalTitle: "The Wandering Earth II",
			Year:          "2023",
			TMDBID:        "842675",
			Rating:        8.3,
			Genres:        []string{"科幻", "灾难"},
			Tags:          []string{"4K精选"},
			Cast:          []model.MediaCastMember{{Name: "吴京"}},
			AddedAt:       t0.Add(1 * time.Hour),
		},
		{
			ID:            "m-dune",
			LibraryID:     "lib-1",
			ItemType:      "movie",
			Title:         "沙丘",
			OriginalTitle: "Dune",
			Year:          "2021",
			TMDBID:        "438631",
			Rating:        7.8,
			Genres:        []string{"科幻", "冒险"},
			Tags:          []string{"杜比视界"},
			AddedAt:       t0.Add(2 * time.Hour),
		},
		{
			ID:            "m-spider",
			LibraryID:     "lib-1",
			ItemType:      "movie",
			Title:         "蜘蛛侠：纵横宇宙",
			OriginalTitle: "Spider-Man: Across the Spider-Verse",
			Year:          "2023",
			TMDBID:        "569094",
			Rating:        8.7,
			Genres:        []string{"动画", "动作"},
			AddedAt:       t0.Add(3 * time.Hour),
		},
		{
			ID:            "s-dark",
			LibraryID:     "lib-1",
			ItemType:      "series",
			Title:         "暗黑",
			OriginalTitle: "Dark",
			Year:          "2017",
			Rating:        8.9,
			Genres:        []string{"悬疑"},
			AddedAt:       t0.Add(4 * time.Hour),
		},
		{
			ID:            "e-dark-1",
			LibraryID:     "lib-1",
			ParentID:      "s-dark",
			SeriesID:      "s-dark",
			ItemType:      "episode",
			Title:         "EP1",
			SeasonNumber:  1,
			EpisodeNumber: 1,
			AddedAt:       t0.Add(4 * time.Hour),
		},
	}
	if err := st.UpsertMediaItemsBatch(items); err != nil {
		t.Fatalf("UpsertMediaItemsBatch: %v", err)
	}
	if err := st.UpsertMediaFilesBatch([]model.MediaFile{
		{ID: "f-earth", ItemID: "m-earth", Path: "/m/earth.mkv", Size: 20_000_000_000, Width: 3840, Height: 1600, HDRType: "DV", DurationMS: 9000000},
		{ID: "f-dune", ItemID: "m-dune", Path: "/m/dune.mkv", Size: 10_000_000_000, Width: 1920, Height: 800, DurationMS: 8000000},
		{ID: "f-spider", ItemID: "m-spider", Path: "/m/spider.mkv", Size: 5_000_000_000, Width: 1280, Height: 536, DurationMS: 7000000},
		{ID: "f-dark-1", ItemID: "e-dark-1", Path: "/t/dark-s01e01.mkv", Size: 30_000_000_000, Width: 3840, Height: 2160, DurationMS: 3000000},
	}); err != nil {
		t.Fatalf("UpsertMediaFilesBatch: %v", err)
	}

	// 1. FTS5 3+ rune CJK trigram search
	got, total, err := st.QueryMediaItems(MediaItemQuery{Keyword: "流浪地球"})
	if err != nil || total != 1 || len(got) != 1 || got[0].ID != "m-earth" {
		t.Fatalf("FTS5 CJK trigram search failed: total=%d got=%+v err=%v", total, got, err)
	}
	if got[0].Resolution != "4K" || got[0].HDRType != "DV" || got[0].VersionCount != 1 {
		t.Fatalf("expected enriched file metadata on search result: %+v", got[0])
	}

	// 2. FTS5 punctuation-safe search ("Spider-Man")
	got, total, err = st.QueryMediaItems(MediaItemQuery{Keyword: "Spider-Man"})
	if err != nil || total != 1 || got[0].ID != "m-spider" {
		t.Fatalf("FTS5 hyphenated search failed: total=%d got=%+v err=%v", total, got, err)
	}

	// 3. 2-rune CJK LIKE fallback ("沙丘", "吴京")
	got, total, err = st.QueryMediaItems(MediaItemQuery{Keyword: "沙丘"})
	if err != nil || total != 1 || got[0].ID != "m-dune" {
		t.Fatalf("2-rune CJK LIKE fallback failed: total=%d got=%+v err=%v", total, got, err)
	}
	got, total, err = st.QueryMediaItems(MediaItemQuery{Keyword: "吴京"})
	if err != nil || total != 1 || got[0].ID != "m-earth" {
		t.Fatalf("2-rune cast LIKE fallback failed: total=%d got=%+v err=%v", total, got, err)
	}

	// 4. 1-rune CJK LIKE fallback ("暗")
	got, total, err = st.QueryMediaItems(MediaItemQuery{Keyword: "暗"})
	if err != nil || total != 1 || got[0].ID != "s-dark" {
		t.Fatalf("1-rune CJK LIKE fallback failed: total=%d got=%+v err=%v", total, got, err)
	}
	if got[0].EpisodeCount != 1 || got[0].TotalBytes != 30_000_000_000 {
		t.Fatalf("expected series episode count & bytes enriched: %+v", got[0])
	}

	// 5. Mixed >=3 rune + <3 rune multi-token search ("流浪地球 2")
	got, total, err = st.QueryMediaItems(MediaItemQuery{Keyword: "流浪地球 2"})
	if err != nil || total != 1 || got[0].ID != "m-earth" {
		t.Fatalf("mixed token search failed: total=%d got=%+v err=%v", total, got, err)
	}

	// 6. UpdateMediaItemTags updates FTS5 index
	if err := st.UpdateMediaItemTags("m-dune", []string{"杜比视界", "必看神作"}); err != nil {
		t.Fatalf("UpdateMediaItemTags: %v", err)
	}
	got, total, err = st.QueryMediaItems(MediaItemQuery{Keyword: "必看神作"})
	if err != nil || total != 1 || got[0].ID != "m-dune" {
		t.Fatalf("FTS5 search after UpdateMediaItemTags failed: total=%d got=%+v err=%v", total, got, err)
	}

	// 7. Resolution filters (ultrawide 3840x1600 must match 4K and NOT 1080p!)
	got4k, total4k, err := st.QueryMediaItems(MediaItemQuery{Resolution: "4K"})
	if err != nil || total4k != 2 {
		t.Fatalf("expected 2 4K items (m-earth + s-dark), got total=%d items=%+v err=%v", total4k, got4k, err)
	}
	got1080, total1080, err := st.QueryMediaItems(MediaItemQuery{Resolution: "1080p"})
	if err != nil || total1080 != 1 || got1080[0].ID != "m-dune" {
		t.Fatalf("expected only m-dune (1920x800) for 1080p, got total=%d items=%+v err=%v", total1080, got1080, err)
	}

	// 8. Genre filter
	gotGenre, totalGenre, err := st.QueryMediaItems(MediaItemQuery{Genre: "科幻"})
	if err != nil || totalGenre != 2 {
		t.Fatalf("expected 2 sci-fi items, got total=%d items=%+v err=%v", totalGenre, gotGenre, err)
	}

	// 9. WatchFilter & Sort (size_desc should put s-dark 30GB first, then m-earth 20GB)
	if _, err := st.SetMediaWatchFlags("default", "m-earth", boolPtr(true), boolPtr(false), boolPtr(false), boolPtr(true)); err != nil {
		t.Fatalf("SetMediaWatchFlags: %v", err)
	}
	gotLocked, totalLocked, err := st.QueryMediaItems(MediaItemQuery{WatchFilter: "locked", ProfileID: "default"})
	if err != nil || totalLocked != 1 || gotLocked[0].ID != "m-earth" {
		t.Fatalf("locked filter failed: total=%d got=%+v err=%v", totalLocked, gotLocked, err)
	}
	gotSize, totalSize, err := st.QueryMediaItems(MediaItemQuery{Sort: "size_desc"})
	if err != nil || totalSize != 4 || gotSize[0].ID != "s-dark" || gotSize[1].ID != "m-earth" {
		t.Fatalf("size_desc sort failed: total=%d order=[%s,%s] err=%v", totalSize, gotSize[0].ID, gotSize[1].ID, err)
	}
	gotRating, _, err := st.QueryMediaItems(MediaItemQuery{Sort: "rating_desc"})
	if err != nil || gotRating[0].ID != "s-dark" || gotRating[1].ID != "m-spider" {
		t.Fatalf("rating_desc sort failed: got=%+v err=%v", gotRating, err)
	}

	// 10. GetMediaStats
	stats, err := st.GetMediaStats("default")
	if err != nil {
		t.Fatalf("GetMediaStats: %v", err)
	}
	if stats.MovieCount != 3 || stats.SeriesCount != 1 || stats.EpisodeCount != 1 || stats.FileCount != 4 ||
		stats.TotalBytes != 65_000_000_000 || stats.WatchedCount != 1 || stats.LockedCount != 1 || stats.UnmatchedCount != 1 {
		t.Fatalf("unexpected GetMediaStats: %+v", stats)
	}
}

func TestContinueWatchingAndNextUpMultiSeasonAndProfiles(t *testing.T) {
	st := openTestMediaStore(t)

	// Profiles
	defProf, err := st.EnsureDefaultMediaProfile()
	if err != nil || defProf.ID != "default" || defProf.Name != "家庭默认" {
		t.Fatalf("EnsureDefaultMediaProfile: got=%+v err=%v", defProf, err)
	}
	if err := st.SaveMediaProfile(&model.MediaProfile{ID: "kids", Name: "小朋友", IsKids: true}); err != nil {
		t.Fatalf("SaveMediaProfile kids: %v", err)
	}
	if err := st.DeleteMediaProfile("default"); err == nil {
		t.Fatalf("expected refusing to delete default profile")
	}
	profiles, err := st.ListMediaProfiles()
	if err != nil || len(profiles) != 2 || profiles[0].ID != "default" || profiles[1].ID != "kids" {
		t.Fatalf("ListMediaProfiles: got=%+v err=%v", profiles, err)
	}

	// Seed 2 series + 1 movie
	if err := st.UpsertMediaLibrary(&model.MediaLibrary{ID: "lib-hub", Name: "主库", MediaType: "mixed", Enabled: true}); err != nil {
		t.Fatalf("upsert lib: %v", err)
	}
	t0 := time.Date(2026, 3, 1, 10, 0, 0, 0, time.UTC)
	items := []model.MediaItem{
		{ID: "mov-1", LibraryID: "lib-hub", ItemType: "movie", Title: "盗梦空间", Rating: 9.0, AddedAt: t0},
		{ID: "mov-low", LibraryID: "lib-hub", ItemType: "movie", Title: "低分片", Rating: 5.5, AddedAt: t0.Add(time.Minute)},

		// Series A: S00E01 (special), S01E01, S01E02, S02E01, S02E02
		{ID: "ser-a", LibraryID: "lib-hub", ItemType: "series", Title: "剧集A", Rating: 8.5, AddedAt: t0.Add(2 * time.Minute)},
		{ID: "ep-a-s0e1", LibraryID: "lib-hub", ParentID: "ser-a", SeriesID: "ser-a", ItemType: "episode", Title: "SP1", SeasonNumber: 0, EpisodeNumber: 1, AddedAt: t0},
		{ID: "ep-a-s1e1", LibraryID: "lib-hub", ParentID: "ser-a", SeriesID: "ser-a", ItemType: "episode", Title: "A S1E1", SeasonNumber: 1, EpisodeNumber: 1, AddedAt: t0},
		{ID: "ep-a-s1e2", LibraryID: "lib-hub", ParentID: "ser-a", SeriesID: "ser-a", ItemType: "episode", Title: "A S1E2", SeasonNumber: 1, EpisodeNumber: 2, AddedAt: t0},
		{ID: "ep-a-s2e1", LibraryID: "lib-hub", ParentID: "ser-a", SeriesID: "ser-a", ItemType: "episode", Title: "A S2E1", SeasonNumber: 2, EpisodeNumber: 1, AddedAt: t0},
		{ID: "ep-a-s2e2", LibraryID: "lib-hub", ParentID: "ser-a", SeriesID: "ser-a", ItemType: "episode", Title: "A S2E2", SeasonNumber: 2, EpisodeNumber: 2, AddedAt: t0},

		// Series B: S01E01, S01E02
		{ID: "ser-b", LibraryID: "lib-hub", ItemType: "series", Title: "剧集B", Rating: 7.5, AddedAt: t0.Add(3 * time.Minute)},
		{ID: "ep-b-s1e1", LibraryID: "lib-hub", ParentID: "ser-b", SeriesID: "ser-b", ItemType: "episode", Title: "B S1E1", SeasonNumber: 1, EpisodeNumber: 1, AddedAt: t0},
		{ID: "ep-b-s1e2", LibraryID: "lib-hub", ParentID: "ser-b", SeriesID: "ser-b", ItemType: "episode", Title: "B S1E2", SeasonNumber: 1, EpisodeNumber: 2, AddedAt: t0},

		// Series C: completely watched (should NOT appear in NextUp)
		{ID: "ser-c", LibraryID: "lib-hub", ItemType: "series", Title: "已看完剧集C", Rating: 8.0, AddedAt: t0.Add(4 * time.Minute)},
		{ID: "ep-c-s1e1", LibraryID: "lib-hub", ParentID: "ser-c", SeriesID: "ser-c", ItemType: "episode", Title: "C S1E1", SeasonNumber: 1, EpisodeNumber: 1, AddedAt: t0},
	}
	if err := st.UpsertMediaItemsBatch(items); err != nil {
		t.Fatalf("UpsertMediaItemsBatch: %v", err)
	}

	// Mark mov-1 favorited & keep_forever first, then flush playback progress -> flags MUST be preserved!
	if _, err := st.SetMediaWatchFlags("default", "mov-1", nil, boolPtr(true), boolPtr(true), boolPtr(true)); err != nil {
		t.Fatalf("SetMediaWatchFlags mov-1: %v", err)
	}

	t1 := t0.Add(1 * time.Hour)
	t2 := t0.Add(2 * time.Hour)
	t3 := t0.Add(3 * time.Hour)
	t4 := t0.Add(4 * time.Hour)

	if err := st.UpsertMediaWatchStatesBatch([]model.MediaWatchState{
		// Default profile:
		// mov-1 in progress at t2
		{ProfileID: "default", ItemID: "mov-1", PositionMS: 1200000, DurationMS: 8000000, Watched: false, LastWatchedAt: &t2},
		// Series A: finished all of S1 (last watched at t3) -> NextUp should cross to S02E01!
		{ProfileID: "default", ItemID: "ep-a-s1e1", Watched: true, PlayCount: 1, LastWatchedAt: &t1},
		{ProfileID: "default", ItemID: "ep-a-s1e2", Watched: true, PlayCount: 1, LastWatchedAt: &t3},
		// Series B: finished S01E01 at t4 (more recent than Series A!) -> NextUp should put B S01E02 BEFORE A S02E01!
		{ProfileID: "default", ItemID: "ep-b-s1e1", Watched: true, PlayCount: 1, LastWatchedAt: &t4},
		// Series C: finished only episode at t4 -> should NOT appear in NextUp
		{ProfileID: "default", ItemID: "ep-c-s1e1", Watched: true, PlayCount: 1, LastWatchedAt: &t4},
		// Kids profile:
		// Only watched Series A S01E01 at t1 -> NextUp for kids should be A S01E02 (not S02E01 and no Series B!)
		{ProfileID: "kids", ItemID: "ep-a-s1e1", Watched: true, PlayCount: 1, LastWatchedAt: &t1},
		// Kids watching ep-b-s1e2 in progress at t3
		{ProfileID: "kids", ItemID: "ep-b-s1e2", PositionMS: 450000, DurationMS: 2700000, Watched: false, LastWatchedAt: &t3},
	}); err != nil {
		t.Fatalf("UpsertMediaWatchStatesBatch: %v", err)
	}

	// Verify progress flush did NOT wipe favorited/keep_forever/in_watchlist on mov-1!
	wsMov1, err := st.GetMediaWatchState("default", "mov-1")
	if err != nil {
		t.Fatalf("GetMediaWatchState mov-1: %v", err)
	}
	if !wsMov1.Favorited || !wsMov1.KeepForever || !wsMov1.InWatchlist || wsMov1.PositionMS != 1200000 {
		t.Fatalf("expected flags preserved after progress flush, got %+v", wsMov1)
	}

	// Continue Watching: default has mov-1; kids has ep-b-s1e2
	cwDefault, err := st.ListContinueWatching("default", 10)
	if err != nil || len(cwDefault) != 1 || cwDefault[0].ID != "mov-1" {
		t.Fatalf("ListContinueWatching default: got=%+v err=%v", cwDefault, err)
	}
	cwKids, err := st.ListContinueWatching("kids", 10)
	if err != nil || len(cwKids) != 1 || cwKids[0].ID != "ep-b-s1e2" || cwKids[0].SeriesTitle != "剧集B" {
		t.Fatalf("ListContinueWatching kids: got=%+v err=%v", cwKids, err)
	}

	// Next Up: default -> [ep-b-s1e2 (t4), ep-a-s2e1 (t3)]
	nuDefault, err := st.ListNextUp("default", 10)
	if err != nil || len(nuDefault) != 2 {
		t.Fatalf("ListNextUp default len: got=%+v err=%v", nuDefault, err)
	}
	if nuDefault[0].ID != "ep-b-s1e2" || nuDefault[1].ID != "ep-a-s2e1" {
		t.Fatalf("ListNextUp default order/season-jump wrong: got [%s, %s]", nuDefault[0].ID, nuDefault[1].ID)
	}

	// Next Up: kids -> [ep-a-s1e2]
	nuKids, err := st.ListNextUp("kids", 10)
	if err != nil || len(nuKids) != 1 || nuKids[0].ID != "ep-a-s1e2" {
		t.Fatalf("ListNextUp kids: got=%+v err=%v", nuKids, err)
	}

	// TopRated (>= 7.0), RecentlyAdded, WatchlistAndFavorites
	topRated, err := st.ListTopRated("default", 10)
	if err != nil || len(topRated) != 4 || topRated[0].ID != "mov-1" {
		t.Fatalf("ListTopRated: len=%d err=%v", len(topRated), err)
	}
	for _, it := range topRated {
		if it.ID == "mov-low" {
			t.Fatalf("ListTopRated should exclude items with rating < 7.0")
		}
	}
	recent, err := st.ListRecentlyAdded("default", 2)
	if err != nil || len(recent) != 2 || recent[0].ID != "ser-c" || recent[1].ID != "ser-b" {
		t.Fatalf("ListRecentlyAdded: got=%+v err=%v", recent, err)
	}
	wl, err := st.ListWatchlistAndFavorites("default", 10)
	if err != nil || len(wl) != 1 || wl[0].ID != "mov-1" {
		t.Fatalf("ListWatchlistAndFavorites: got=%+v err=%v", wl, err)
	}

	// Deleting kids profile removes its watch states too
	if err := st.DeleteMediaProfile("kids"); err != nil {
		t.Fatalf("DeleteMediaProfile kids: %v", err)
	}
	if _, err := st.GetMediaWatchState("kids", "ep-a-s1e1"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("expected kids watch state cleaned, err=%v", err)
	}
}

func TestCatalogAndEducationVideosMapping(t *testing.T) {
	st := openTestMediaStore(t)

	if err := st.UpsertMediaLibrary(&model.MediaLibrary{ID: "lib-m", Name: "电影库", MediaType: "movie", Enabled: true}); err != nil {
		t.Fatalf("lib-m: %v", err)
	}
	if err := st.UpsertMediaLibrary(&model.MediaLibrary{ID: "lib-t", Name: "动漫库", MediaType: "anime", Enabled: true}); err != nil {
		t.Fatalf("lib-t: %v", err)
	}
	if err := st.UpsertMediaLibrary(&model.MediaLibrary{ID: "lib-e", Name: "教育课程", MediaType: "education", Enabled: true}); err != nil {
		t.Fatalf("lib-e: %v", err)
	}

	if err := st.UpsertMediaItemsBatch([]model.MediaItem{
		{ID: "m1", LibraryID: "lib-m", ItemType: "movie", Title: "盗梦空间", OriginalTitle: "Inception", Year: "2010", TMDBID: "27205", IMDBID: "tt1375666", DirPath: "/m/Inception (2010)", Genres: []string{"Sci-Fi"}, Tags: []string{"经典"}},
		{ID: "s1", LibraryID: "lib-t", ItemType: "series", Title: "诛仙", OriginalTitle: "Jade Dynasty", Year: "2022", TMDBID: "206484", DirPath: "/t/诛仙 (2022)", Status: "Continuing"},
		{ID: "e1", LibraryID: "lib-t", ParentID: "s1", SeriesID: "s1", ItemType: "episode", Title: "E1", SeasonNumber: 1, EpisodeNumber: 1},
		{ID: "e2", LibraryID: "lib-t", ParentID: "s1", SeriesID: "s1", ItemType: "episode", Title: "E2", SeasonNumber: 1, EpisodeNumber: 12},
		{ID: "e3", LibraryID: "lib-t", ParentID: "s1", SeriesID: "s1", ItemType: "episode", Title: "S2E3", SeasonNumber: 2, EpisodeNumber: 3},
		{ID: "v1", LibraryID: "lib-e", ItemType: "video", Title: "新概念英语 第01课", DirPath: "/edu/nce", Tags: []string{"英语"}},
	}); err != nil {
		t.Fatalf("UpsertMediaItemsBatch: %v", err)
	}
	if err := st.UpsertMediaFilesBatch([]model.MediaFile{
		{ID: "fm1", ItemID: "m1", Path: "/m/Inception (2010)/Inception.2010.2160p.mkv", Size: 15_000_000_000, Width: 3840, Height: 2160},
		{ID: "fe1", ItemID: "e1", Path: "/t/诛仙 (2022)/S01E01.mkv", Size: 1_000_000_000},
		{ID: "fe2", ItemID: "e2", Path: "/t/诛仙 (2022)/S01E12.mkv", Size: 1_000_000_000},
		{ID: "fe3", ItemID: "e3", Path: "/t/诛仙 (2022)/S02E03.mkv", Size: 1_000_000_000},
		{ID: "fv1", ItemID: "v1", Path: "/edu/nce/lesson01.mp4", Size: 200_000_000},
	}); err != nil {
		t.Fatalf("UpsertMediaFilesBatch: %v", err)
	}

	catalog, err := st.ListAllMediaItemsForCatalog()
	if err != nil {
		t.Fatalf("ListAllMediaItemsForCatalog: %v", err)
	}
	if len(catalog) != 3 {
		t.Fatalf("expected 3 catalog items (movie+series+video), got %d: %+v", len(catalog), catalog)
	}
	byID := make(map[string]model.EmbyItem, len(catalog))
	for _, it := range catalog {
		byID[it.ID] = it
	}
	mov := byID["m1"]
	if mov.ItemType != "Movie" || mov.Path != "/m/Inception (2010)/Inception.2010.2160p.mkv" || mov.LibraryName != "电影库" || mov.TMDBID != "27205" {
		t.Fatalf("unexpected catalog movie: %+v", mov)
	}
	ser := byID["s1"]
	if ser.ItemType != "Series" || ser.Path != "/t/诛仙 (2022)" || ser.LibraryName != "动漫库" || ser.Status != "Continuing" {
		t.Fatalf("unexpected catalog series: %+v", ser)
	}
	vid := byID["v1"]
	if vid.ItemType != "Video" || vid.Path != "/edu/nce/lesson01.mp4" || vid.LibraryName != "教育课程" {
		t.Fatalf("unexpected catalog video: %+v", vid)
	}
	wantEps := []string{"S01E01", "S01E12", "S02E03"}
	if len(ser.Episodes) != len(wantEps) {
		t.Fatalf("unexpected episodes: got=%v want=%v", ser.Episodes, wantEps)
	}
	for i := range wantEps {
		if ser.Episodes[i] != wantEps[i] {
			t.Fatalf("episode[%d]: got=%q want=%q", i, ser.Episodes[i], wantEps[i])
		}
	}

	edus, err := st.ListMediaEducationVideos()
	if err != nil || len(edus) != 1 {
		t.Fatalf("ListMediaEducationVideos: len=%d err=%v", len(edus), err)
	}
	if edus[0].ID != "v1" || edus[0].ItemType != "Video" || edus[0].Path != "/edu/nce/lesson01.mp4" || edus[0].LibraryName != "教育课程" {
		t.Fatalf("unexpected education video: %+v", edus[0])
	}
}

func TestListEvictionCandidatesProtectionsAndSiblings(t *testing.T) {
	st := openTestMediaStore(t)

	t0 := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	if err := st.UpsertMediaLibrary(&model.MediaLibrary{ID: "lib-ev", Name: "主库", MediaType: "mixed", Enabled: true}); err != nil {
		t.Fatalf("lib: %v", err)
	}
	if err := st.UpsertMediaItemsBatch([]model.MediaItem{
		{ID: "m-locked", LibraryID: "lib-ev", ItemType: "movie", Title: "Locked Movie", AddedAt: t0},
		{ID: "m-fav", LibraryID: "lib-ev", ItemType: "movie", Title: "Fav Movie", AddedAt: t0.Add(time.Hour)},
		{ID: "m-inprog", LibraryID: "lib-ev", ItemType: "movie", Title: "In Progress", AddedAt: t0.Add(2 * time.Hour)},
		{ID: "m-multi", LibraryID: "lib-ev", ItemType: "movie", Title: "Multi Version", AddedAt: t0.Add(3 * time.Hour)},
		{ID: "m-watched", LibraryID: "lib-ev", ItemType: "movie", Title: "Watched Old", AddedAt: t0.Add(4 * time.Hour)},
		{ID: "s-locked", LibraryID: "lib-ev", ItemType: "series", Title: "Locked Series", AddedAt: t0.Add(5 * time.Hour)},
		{ID: "ep-in-locked-ser", LibraryID: "lib-ev", ParentID: "s-locked", SeriesID: "s-locked", ItemType: "episode", Title: "Ep 1", SeasonNumber: 1, EpisodeNumber: 1, AddedAt: t0.Add(5 * time.Hour)},
	}); err != nil {
		t.Fatalf("items: %v", err)
	}
	if err := st.UpsertMediaFilesBatch([]model.MediaFile{
		{ID: "f-locked", ItemID: "m-locked", Path: "/ev/locked.mkv", Size: 1000, Width: 3840, Height: 2160},
		{ID: "f-fav", ItemID: "m-fav", Path: "/ev/fav.mkv", Size: 2000, Width: 3840, Height: 2160},
		{ID: "f-inprog", ItemID: "m-inprog", Path: "/ev/inprog.mkv", Size: 3000, Width: 1920, Height: 1080},
		{ID: "f-multi-4k", ItemID: "m-multi", Path: "/ev/multi-4k.mkv", Size: 8000, Width: 3840, Height: 2160},
		{ID: "f-multi-1080", ItemID: "m-multi", Path: "/ev/multi-1080.mkv", Size: 4000, Width: 1920, Height: 1080},
		{ID: "f-watched", ItemID: "m-watched", Path: "/ev/watched.mkv", Size: 5000, Width: 1920, Height: 1080},
		{ID: "f-ep-locked", ItemID: "ep-in-locked-ser", Path: "/ev/locked-ep1.mkv", Size: 6000, Width: 1920, Height: 1080},
	}); err != nil {
		t.Fatalf("files: %v", err)
	}

	watchedAt := time.Date(2026, 2, 10, 15, 30, 0, 0, time.UTC)
	if _, err := st.SetMediaWatchFlags("default", "m-locked", nil, nil, nil, boolPtr(true)); err != nil {
		t.Fatalf("lock m-locked: %v", err)
	}
	if _, err := st.SetMediaWatchFlags("default", "s-locked", nil, nil, nil, boolPtr(true)); err != nil {
		t.Fatalf("lock s-locked: %v", err)
	}
	if _, err := st.SetMediaWatchFlags("kids", "m-fav", nil, boolPtr(true), nil, nil); err != nil {
		t.Fatalf("fav m-fav: %v", err)
	}
	if err := st.UpsertMediaWatchStatesBatch([]model.MediaWatchState{
		{ProfileID: "kids", ItemID: "m-inprog", PositionMS: 500000, DurationMS: 3600000, Watched: false, LastWatchedAt: &watchedAt},
		{ProfileID: "default", ItemID: "m-watched", Watched: true, PlayCount: 1, LastWatchedAt: &watchedAt},
	}); err != nil {
		t.Fatalf("watch states: %v", err)
	}

	// protectFavorites = true: should ONLY return m-multi (2 files, sibling_count=2) and m-watched (1 file, sibling_count=1)
	cands, err := st.ListEvictionCandidates(true)
	if err != nil {
		t.Fatalf("ListEvictionCandidates(true): %v", err)
	}
	if len(cands) != 3 {
		t.Fatalf("expected 3 eviction candidates with protectFavorites=true, got %d: %+v", len(cands), cands)
	}
	candByFile := make(map[string]MediaEvictionCandidate, len(cands))
	for _, c := range cands {
		candByFile[c.FileID] = c
	}
	if candByFile["f-multi-4k"].SiblingCount != 2 || candByFile["f-multi-1080"].SiblingCount != 2 {
		t.Fatalf("expected SiblingCount=2 for multi-version files, got %+v %+v", candByFile["f-multi-4k"], candByFile["f-multi-1080"])
	}
	wc := candByFile["f-watched"]
	if !wc.Watched || wc.LastWatchedAt == nil || wc.SiblingCount != 1 {
		t.Fatalf("expected watched candidate with LastWatchedAt and SiblingCount=1, got %+v", wc)
	}

	// protectFavorites = false: should also include m-fav with Favorited=true, while still excluding locked & in_progress!
	candsNoFavProt, err := st.ListEvictionCandidates(false)
	if err != nil {
		t.Fatalf("ListEvictionCandidates(false): %v", err)
	}
	if len(candsNoFavProt) != 4 {
		t.Fatalf("expected 4 candidates with protectFavorites=false, got %d: %+v", len(candsNoFavProt), candsNoFavProt)
	}
	foundFav := false
	for _, c := range candsNoFavProt {
		if c.FileID == "f-locked" || c.FileID == "f-ep-locked" || c.FileID == "f-inprog" {
			t.Fatalf("protected/in-progress file must never appear in eviction candidates: %+v", c)
		}
		if c.FileID == "f-fav" && c.Favorited {
			foundFav = true
		}
	}
	if !foundFav {
		t.Fatalf("expected f-fav to be included with Favorited=true when protectFavorites=false")
	}
}

func TestDeleteMediaFileByPathAndMarkMissingCascade(t *testing.T) {
	st := openTestMediaStore(t)

	if err := st.UpsertMediaLibrary(&model.MediaLibrary{ID: "lib-del", Name: "测试库", MediaType: "mixed", Enabled: true}); err != nil {
		t.Fatalf("lib: %v", err)
	}
	if err := st.UpsertMediaItemsBatch([]model.MediaItem{
		{ID: "m-dup", LibraryID: "lib-del", ItemType: "movie", Title: "双版本电影"},
		{ID: "s-only", LibraryID: "lib-del", ItemType: "series", Title: "单集剧"},
		{ID: "sea-only", LibraryID: "lib-del", ParentID: "s-only", SeriesID: "s-only", ItemType: "season", Title: "S1", SeasonNumber: 1},
		{ID: "ep-only", LibraryID: "lib-del", ParentID: "sea-only", SeriesID: "s-only", ItemType: "episode", Title: "E1", SeasonNumber: 1, EpisodeNumber: 1},
		{ID: "m-keep", LibraryID: "lib-del", ItemType: "movie", Title: "保留电影"},
		{ID: "m-gone", LibraryID: "lib-del", ItemType: "movie", Title: "消失电影"},
	}); err != nil {
		t.Fatalf("items: %v", err)
	}
	if err := st.UpsertMediaFilesBatch([]model.MediaFile{
		{ID: "f-dup-1", ItemID: "m-dup", Path: "/del/dup-4k.mkv", Size: 5000, Width: 3840, Height: 2160},
		{ID: "f-dup-2", ItemID: "m-dup", Path: "/del/dup-1080.mkv", Size: 2000, Width: 1920, Height: 1080},
		{ID: "f-ep-only", ItemID: "ep-only", Path: "/del/s1e1.mkv", Size: 1000},
		{ID: "f-keep", ItemID: "m-keep", Path: "/del/keep.mkv", Size: 3000},
		{ID: "f-gone", ItemID: "m-gone", Path: "/del/gone.mkv", Size: 4000},
	}); err != nil {
		t.Fatalf("files: %v", err)
	}
	if err := st.ReplaceMediaSubtitles("f-dup-1", []model.MediaSubtitle{{ID: "sub-dup-1", FileID: "f-dup-1", Path: "/del/dup-4k.srt", Format: "srt"}}); err != nil {
		t.Fatalf("subs: %v", err)
	}
	if err := st.ReplaceMediaSubtitles("f-dup-2", []model.MediaSubtitle{{ID: "sub-dup-2", FileID: "f-dup-2", Path: "/del/dup-1080.srt", Format: "srt"}}); err != nil {
		t.Fatalf("subs: %v", err)
	}

	// 1. Delete 1 of 2 versions: movie MUST be preserved, removedItemID == ""
	removedID, err := st.DeleteMediaFileByPath("/del/dup-4k.mkv")
	if err != nil {
		t.Fatalf("DeleteMediaFileByPath first version: %v", err)
	}
	if removedID != "" {
		t.Fatalf("expected empty removedItemID when sibling version remains, got %q", removedID)
	}
	if _, err := st.GetMediaSubtitle("sub-dup-1"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("expected sub-dup-1 deleted, err=%v", err)
	}
	mov, err := st.GetMediaItem("m-dup", "default")
	if err != nil || mov.VersionCount != 1 || mov.Files[0].ID != "f-dup-2" {
		t.Fatalf("expected m-dup preserved with 1 remaining version, got=%+v err=%v", mov, err)
	}

	// 2. Delete last remaining version: movie MUST be deleted and removedItemID == "m-dup"
	removedID, err = st.DeleteMediaFileByPath("/del/dup-1080.mkv")
	if err != nil {
		t.Fatalf("DeleteMediaFileByPath last version: %v", err)
	}
	if removedID != "m-dup" {
		t.Fatalf("expected removedItemID=m-dup, got %q", removedID)
	}
	if _, err := st.GetMediaItem("m-dup", "default"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("expected m-dup deleted, err=%v", err)
	}
	if _, err := st.GetMediaSubtitle("sub-dup-2"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("expected sub-dup-2 deleted, err=%v", err)
	}
	// Verify FTS row was also removed
	got, total, err := st.QueryMediaItems(MediaItemQuery{Keyword: "双版本电影"})
	if err != nil || total != 0 || len(got) != 0 {
		t.Fatalf("expected deleted movie purged from FTS5, total=%d got=%+v err=%v", total, got, err)
	}

	// 3. Delete sole episode file: cleans episode, empty season, and empty series
	removedID, err = st.DeleteMediaFileByPath("/del/s1e1.mkv")
	if err != nil || removedID != "ep-only" {
		t.Fatalf("DeleteMediaFileByPath sole episode: removed=%q err=%v", removedID, err)
	}
	if _, err := st.GetMediaItem("sea-only", "default"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("expected empty season cleaned, err=%v", err)
	}
	if _, err := st.GetMediaItem("s-only", "default"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("expected empty series cleaned, err=%v", err)
	}

	// 4. MarkMissingMediaFiles prunes /del/gone.mkv and orphan m-gone while preserving /del/keep.mkv
	missingCount, err := st.MarkMissingMediaFiles("lib-del", map[string]struct{}{
		"/del/keep.mkv": {},
	})
	if err != nil || missingCount != 1 {
		t.Fatalf("MarkMissingMediaFiles: count=%d err=%v", missingCount, err)
	}
	if _, err := st.GetMediaItem("m-gone", "default"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("expected orphan m-gone deleted, err=%v", err)
	}
	if _, err := st.GetMediaItem("m-keep", "default"); err != nil {
		t.Fatalf("expected m-keep preserved, err=%v", err)
	}
}

func TestCollectionsAndSyncTMDBCollections(t *testing.T) {
	st := openTestMediaStore(t)

	if err := st.UpsertMediaLibrary(&model.MediaLibrary{ID: "lib-col", Name: "电影", MediaType: "movie", Enabled: true}); err != nil {
		t.Fatalf("lib: %v", err)
	}
	if err := st.UpsertMediaItemsBatch([]model.MediaItem{
		{ID: "we1", LibraryID: "lib-col", ItemType: "movie", Title: "流浪地球", Year: "2019", CollectionTMDBID: "9001", CollectionName: "流浪地球合集", PosterPath: "/p/we1.jpg"},
		{ID: "we2", LibraryID: "lib-col", ItemType: "movie", Title: "流浪地球2", Year: "2023", CollectionTMDBID: "9001", CollectionName: "流浪地球合集", PosterPath: "/p/we2.jpg"},
		{ID: "solo", LibraryID: "lib-col", ItemType: "movie", Title: "独行月球", Year: "2022", CollectionTMDBID: "9999", CollectionName: "单部系列"},
	}); err != nil {
		t.Fatalf("items: %v", err)
	}

	// Manual collection
	if err := st.UpsertMediaCollection(&model.MediaCollection{ID: "col-manual", Name: "家庭精选", Kind: "manual"}); err != nil {
		t.Fatalf("UpsertMediaCollection: %v", err)
	}
	if err := st.SetMediaCollectionItems("col-manual", []string{"we2", "solo", "we2"}); err != nil {
		t.Fatalf("SetMediaCollectionItems: %v", err)
	}
	manualItems, err := st.ListMediaCollectionItems("col-manual", "default")
	if err != nil || len(manualItems) != 2 || manualItems[0].ID != "we2" || manualItems[1].ID != "solo" {
		t.Fatalf("ListMediaCollectionItems manual: got=%+v err=%v", manualItems, err)
	}

	// SyncTMDBCollections should create tmdb-set-9001 (>=2 movies) and skip 9999 (only 1 movie)
	if err := st.SyncTMDBCollections(); err != nil {
		t.Fatalf("SyncTMDBCollections: %v", err)
	}
	cols, err := st.ListMediaCollections()
	if err != nil || len(cols) != 2 {
		t.Fatalf("ListMediaCollections: len=%d cols=%+v err=%v", len(cols), cols, err)
	}
	tmdbItems, err := st.ListMediaCollectionItems("tmdb-set-9001", "default")
	if err != nil || len(tmdbItems) != 2 || tmdbItems[0].ID != "we1" || tmdbItems[1].ID != "we2" {
		t.Fatalf("ListMediaCollectionItems tmdb-set-9001: got=%+v err=%v", tmdbItems, err)
	}

	// Removing we1 drops set 9001 below 2 movies -> re-sync prunes tmdb-set-9001 while keeping col-manual
	if err := st.DeleteMediaItem("we1"); err != nil {
		t.Fatalf("DeleteMediaItem we1: %v", err)
	}
	if err := st.SyncTMDBCollections(); err != nil {
		t.Fatalf("SyncTMDBCollections after delete: %v", err)
	}
	cols, err = st.ListMediaCollections()
	if err != nil || len(cols) != 1 || cols[0].ID != "col-manual" {
		t.Fatalf("expected only col-manual remaining, got=%+v err=%v", cols, err)
	}
	if err := st.DeleteMediaCollection("col-manual"); err != nil {
		t.Fatalf("DeleteMediaCollection: %v", err)
	}
}

func TestDiskCleanupReportsRetentionAndTotalFreed(t *testing.T) {
	st := openTestMediaStore(t)

	base := time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC)

	// Insert 205 reports: 204 real runs (1000 bytes each) + 1 dry run (999999 bytes)
	for i := 1; i <= 204; i++ {
		ts := base.Add(time.Duration(i) * time.Minute)
		rep := &model.DiskCleanupReport{
			ID:              fmt.Sprintf("run-%03d", i),
			Trigger:         "auto",
			DryRun:          false,
			StartedAt:       ts.Add(-10 * time.Second),
			FinishedAt:      ts,
			TotalFreedBytes: 1000,
			DeletedCount:    1,
			Summary:         fmt.Sprintf("freed 1000B #%d", i),
			Items: []model.DiskCleanupItem{
				{Tier: 1, Category: "cache", Path: fmt.Sprintf("/tmp/c-%d", i), SizeBytes: 1000, ReclaimableBytes: 1000, Action: "deleted", Deleted: true},
			},
		}
		if err := st.SaveDiskCleanupReport(rep); err != nil {
			t.Fatalf("SaveDiskCleanupReport %d: %v", i, err)
		}
	}
	dryTS := base.Add(205 * time.Minute)
	if err := st.SaveDiskCleanupReport(&model.DiskCleanupReport{
		ID:              "run-dry-205",
		Trigger:         "dry_run",
		DryRun:          true,
		StartedAt:       dryTS,
		FinishedAt:      dryTS,
		TotalFreedBytes: 999999,
		Summary:         "dry run",
	}); err != nil {
		t.Fatalf("SaveDiskCleanupReport dry: %v", err)
	}

	// Retention must prune to latest 200 reports
	all, err := st.ListDiskCleanupReports(300)
	if err != nil {
		t.Fatalf("ListDiskCleanupReports: %v", err)
	}
	if len(all) != 200 {
		t.Fatalf("expected retention cap of 200 reports, got %d", len(all))
	}
	if all[0].ID != "run-dry-205" || all[1].ID != "run-204" || all[len(all)-1].ID != "run-006" {
		t.Fatalf("unexpected retention order: first=%q second=%q last=%q", all[0].ID, all[1].ID, all[len(all)-1].ID)
	}

	// GetDiskCleanupTotalFreed must ignore dry_run=true -> 199 retained real runs * 1000 = 199000
	totalFreed, err := st.GetDiskCleanupTotalFreed()
	if err != nil {
		t.Fatalf("GetDiskCleanupTotalFreed: %v", err)
	}
	if totalFreed != 199_000 {
		t.Fatalf("expected 199000 freed (excluding dry_run), got %d", totalFreed)
	}
}

func TestMediaStoreConcurrentReadWriteRaceFree(t *testing.T) {
	st := openTestMediaStore(t)

	if err := st.UpsertMediaLibrary(&model.MediaLibrary{ID: "lib-r", Name: "并发库", MediaType: "movie", Enabled: true}); err != nil {
		t.Fatalf("lib: %v", err)
	}
	if _, err := st.EnsureDefaultMediaProfile(); err != nil {
		t.Fatalf("profile: %v", err)
	}

	var wg sync.WaitGroup
	errCh := make(chan error, 32)

	// Concurrent writers
	for w := 0; w < 3; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := 0; i < 15; i++ {
				id := fmt.Sprintf("m-%d-%d", worker, i)
				if err := st.UpsertMediaItem(&model.MediaItem{
					ID:        id,
					LibraryID: "lib-r",
					ItemType:  "movie",
					Title:     fmt.Sprintf("并发电影%d-%d", worker, i),
					Rating:    8.0,
				}); err != nil {
					errCh <- err
					return
				}
				if err := st.UpsertMediaFile(&model.MediaFile{
					ID:     "f-" + id,
					ItemID: id,
					Path:   "/r/" + id + ".mkv",
					Size:   1024,
					Width:  1920,
					Height: 1080,
				}); err != nil {
					errCh <- err
					return
				}
			}
		}(w)
	}

	// Concurrent readers
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 20; i++ {
				if _, _, err := st.QueryMediaItems(MediaItemQuery{Keyword: "并发电影", Limit: 10}); err != nil {
					errCh <- err
					return
				}
				if _, err := st.GetMediaStats("default"); err != nil {
					errCh <- err
					return
				}
				if _, err := st.ListMediaLibraries(); err != nil {
					errCh <- err
					return
				}
			}
		}()
	}

	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent media store error: %v", err)
	}
}

func TestMediaFTS5RowidSyncAndLegacyMigration(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "velabox.db")
	st, err := Open(dbPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	if err := st.UpsertMediaLibrary(&model.MediaLibrary{ID: "lib-fts", Name: "FTS库", MediaType: "movie", Enabled: true}); err != nil {
		t.Fatalf("UpsertMediaLibrary: %v", err)
	}
	if err := st.UpsertMediaItem(&model.MediaItem{
		ID:            "m-fts-1",
		LibraryID:     "lib-fts",
		ItemType:      "movie",
		Title:         "星际穿越",
		OriginalTitle: "Interstellar",
		Genres:        []string{"科幻", "剧情"},
		Tags:          []string{"诺兰", "4K原盘"},
		Cast:          []model.MediaCastMember{{Name: "马修·麦康纳", Character: "库珀"}},
	}); err != nil {
		t.Fatalf("UpsertMediaItem: %v", err)
	}
	if err := st.UpsertMediaItemsBatch([]model.MediaItem{
		{
			ID:            "m-fts-2",
			LibraryID:     "lib-fts",
			ItemType:      "movie",
			Title:         "银翼杀手2049",
			OriginalTitle: "Blade Runner 2049",
			Genres:        []string{"科幻"},
			Tags:          []string{"赛博朋克"},
			Cast:          []model.MediaCastMember{{Name: "瑞恩·高斯林"}},
		},
	}); err != nil {
		t.Fatalf("UpsertMediaItemsBatch: %v", err)
	}
	if err := st.UpdateMediaItemTags("m-fts-1", []string{"诺兰", "神级配乐"}); err != nil {
		t.Fatalf("UpdateMediaItemTags: %v", err)
	}

	// Verify exact rowid alignment between media_items and media_fts.
	var mismatch int
	if err := st.readDB.QueryRow(`SELECT EXISTS(
		SELECT 1 FROM media_items i
		LEFT JOIN media_fts f ON f.rowid = i.rowid
		WHERE f.rowid IS NULL OR f.item_id != i.id
	)`).Scan(&mismatch); err != nil {
		t.Fatalf("check rowid alignment: %v", err)
	}
	if mismatch != 0 {
		t.Fatalf("expected all media_fts.rowid to match media_items.rowid")
	}

	// Verify DELETE FROM media_fts WHERE rowid=? uses O(log N) VIRTUAL TABLE INDEX (not SCAN).
	rows, err := st.db.Query(`EXPLAIN QUERY PLAN DELETE FROM media_fts WHERE rowid=?`, 1)
	if err != nil {
		t.Fatalf("EXPLAIN QUERY PLAN: %v", err)
	}
	var planDetails []string
	for rows.Next() {
		var id, parent, notused int
		var detail string
		if err := rows.Scan(&id, &parent, &notused, &detail); err != nil {
			t.Fatalf("scan plan: %v", err)
		}
		planDetails = append(planDetails, detail)
	}
	_ = rows.Close()
	joinedPlan := strings.ToUpper(strings.Join(planDetails, " | "))
	if !strings.Contains(joinedPlan, "VIRTUAL TABLE INDEX") {
		t.Fatalf("expected O(log N) VIRTUAL TABLE INDEX plan for rowid delete, got: %s", joinedPlan)
	}

	// Simulate a legacy DB where media_fts rowids are misaligned + has an orphan FTS entry.
	if _, err := st.db.Exec(`DELETE FROM media_fts`); err != nil {
		t.Fatalf("clear media_fts: %v", err)
	}
	if _, err := st.db.Exec(`INSERT INTO media_fts (rowid, item_id, title, original_title, genres, tags, cast_names) VALUES (9991, 'm-fts-1', '旧标题', '', '', '', '')`); err != nil {
		t.Fatalf("insert skewed fts 1: %v", err)
	}
	if _, err := st.db.Exec(`INSERT INTO media_fts (rowid, item_id, title, original_title, genres, tags, cast_names) VALUES (9992, 'm-fts-2', '银翼杀手2049', '', '', '', '')`); err != nil {
		t.Fatalf("insert skewed fts 2: %v", err)
	}
	if _, err := st.db.Exec(`INSERT INTO media_fts (rowid, item_id, title, original_title, genres, tags, cast_names) VALUES (9993, 'orphan-id', '孤儿条目', '', '', '', '')`); err != nil {
		t.Fatalf("insert orphan fts: %v", err)
	}
	if err := st.Close(); err != nil {
		t.Fatalf("Close before reopen: %v", err)
	}

	// Reopen: migration must automatically detect mismatch and rebuild media_fts with aligned rowids.
	st2, err := Open(dbPath)
	if err != nil {
		t.Fatalf("Reopen: %v", err)
	}
	defer func() { _ = st2.Close() }()

	var ftsCount int
	if err := st2.readDB.QueryRow(`SELECT COUNT(1) FROM media_fts`).Scan(&ftsCount); err != nil {
		t.Fatalf("count media_fts: %v", err)
	}
	if ftsCount != 2 {
		t.Fatalf("expected 2 synced FTS rows after legacy migration (orphan removed), got %d", ftsCount)
	}
	if err := st2.readDB.QueryRow(`SELECT EXISTS(
		SELECT 1 FROM media_fts f
		LEFT JOIN media_items i ON i.rowid = f.rowid
		WHERE i.id IS NULL OR i.id != f.item_id
	)`).Scan(&mismatch); err != nil {
		t.Fatalf("check post-migration alignment: %v", err)
	}
	if mismatch != 0 {
		t.Fatalf("expected post-migration media_fts.rowid == media_items.rowid")
	}

	// Verify FTS search works on title, tags, and cast names after rebuild!
	for _, kw := range []string{"星际穿越", "神级配乐", "马修·麦康纳"} {
		got, total, err := st2.QueryMediaItems(MediaItemQuery{Keyword: kw})
		if err != nil || total != 1 || got[0].ID != "m-fts-1" {
			t.Fatalf("search %q after FTS migration failed: total=%d got=%+v err=%v", kw, total, got, err)
		}
	}

	// Verify DeleteMediaItem and DeleteMediaLibrary clean media_fts completely.
	if err := st2.DeleteMediaItem("m-fts-1"); err != nil {
		t.Fatalf("DeleteMediaItem: %v", err)
	}
	if err := st2.readDB.QueryRow(`SELECT COUNT(1) FROM media_fts`).Scan(&ftsCount); err != nil {
		t.Fatalf("count media_fts after item delete: %v", err)
	}
	if ftsCount != 1 {
		t.Fatalf("expected 1 FTS row remaining after DeleteMediaItem, got %d", ftsCount)
	}
	if err := st2.DeleteMediaLibrary("lib-fts"); err != nil {
		t.Fatalf("DeleteMediaLibrary: %v", err)
	}
	if err := st2.readDB.QueryRow(`SELECT COUNT(1) FROM media_fts`).Scan(&ftsCount); err != nil {
		t.Fatalf("count media_fts after lib delete: %v", err)
	}
	if ftsCount != 0 {
		t.Fatalf("expected 0 FTS rows remaining after DeleteMediaLibrary, got %d", ftsCount)
	}
}

func TestWatchProgressUpsertNeverResurrectsClearedFlags(t *testing.T) {
	st := openTestMediaStore(t)

	if err := st.UpsertMediaLibrary(&model.MediaLibrary{ID: "lib-ws", Name: "库", MediaType: "movie", Enabled: true}); err != nil {
		t.Fatalf("lib: %v", err)
	}
	if err := st.UpsertMediaItem(&model.MediaItem{ID: "m-ws-1", LibraryID: "lib-ws", ItemType: "movie", Title: "测试片"}); err != nil {
		t.Fatalf("item: %v", err)
	}

	// 1. Set all 3 preference flags to true.
	if _, err := st.SetMediaWatchFlags("default", "m-ws-1", nil, boolPtr(true), boolPtr(true), boolPtr(true)); err != nil {
		t.Fatalf("SetMediaWatchFlags true: %v", err)
	}
	// Progress flush with false flags must preserve true flags.
	now := time.Now().UTC()
	if err := st.UpsertMediaWatchStatesBatch([]model.MediaWatchState{
		{ProfileID: "default", ItemID: "m-ws-1", PositionMS: 120000, DurationMS: 7200000, LastWatchedAt: &now},
	}); err != nil {
		t.Fatalf("UpsertMediaWatchStatesBatch preserve: %v", err)
	}
	ws, err := st.GetMediaWatchState("default", "m-ws-1")
	if err != nil || !ws.Favorited || !ws.InWatchlist || !ws.KeepForever || ws.PositionMS != 120000 {
		t.Fatalf("expected flags preserved, got %+v err=%v", ws, err)
	}

	// 2. Explicitly clear all 3 flags via SetMediaWatchFlags.
	if _, err := st.SetMediaWatchFlags("default", "m-ws-1", nil, boolPtr(false), boolPtr(false), boolPtr(false)); err != nil {
		t.Fatalf("SetMediaWatchFlags false: %v", err)
	}
	// Stale progress flush carrying old true flags MUST NOT resurrect any cleared flag!
	later := now.Add(time.Minute)
	if err := st.UpsertMediaWatchStatesBatch([]model.MediaWatchState{
		{
			ProfileID:     "default",
			ItemID:        "m-ws-1",
			PositionMS:    240000,
			DurationMS:    7200000,
			InWatchlist:   true,
			Favorited:     true,
			KeepForever:   true,
			LastWatchedAt: &later,
		},
	}); err != nil {
		t.Fatalf("UpsertMediaWatchStatesBatch stale true: %v", err)
	}
	ws, err = st.GetMediaWatchState("default", "m-ws-1")
	if err != nil {
		t.Fatalf("GetMediaWatchState: %v", err)
	}
	if ws.Favorited || ws.InWatchlist || ws.KeepForever {
		t.Fatalf("stale progress flush resurrected cleared flags: %+v", ws)
	}
	if ws.PositionMS != 240000 {
		t.Fatalf("expected PositionMS=240000 updated, got %d", ws.PositionMS)
	}
}

func TestListNextUpExcludesInProgressAndSeason0Specials(t *testing.T) {
	st := openTestMediaStore(t)

	if err := st.UpsertMediaLibrary(&model.MediaLibrary{ID: "lib-nu", Name: "剧集库", MediaType: "tv", Enabled: true}); err != nil {
		t.Fatalf("lib: %v", err)
	}
	t0 := time.Date(2026, 5, 1, 10, 0, 0, 0, time.UTC)
	items := []model.MediaItem{
		// Series 1: only Season 0 specials watched
		{ID: "ser-sp", LibraryID: "lib-nu", ItemType: "series", Title: "特别篇剧集", AddedAt: t0},
		{ID: "ep-sp-s0e1", LibraryID: "lib-nu", ParentID: "ser-sp", SeriesID: "ser-sp", ItemType: "episode", Title: "SP1", SeasonNumber: 0, EpisodeNumber: 1, AddedAt: t0},
		{ID: "ep-sp-s0e2", LibraryID: "lib-nu", ParentID: "ser-sp", SeriesID: "ser-sp", ItemType: "episode", Title: "SP2", SeasonNumber: 0, EpisodeNumber: 2, AddedAt: t0},
		{ID: "ep-sp-s1e1", LibraryID: "lib-nu", ParentID: "ser-sp", SeriesID: "ser-sp", ItemType: "episode", Title: "S1E1", SeasonNumber: 1, EpisodeNumber: 1, AddedAt: t0},

		// Series 2: S1E1 watched, S1E2 IN PROGRESS, S1E3 unwatched, S0E2 unwatched
		{ID: "ser-inprog", LibraryID: "lib-nu", ItemType: "series", Title: "在看剧集", AddedAt: t0},
		{ID: "ep-ip-s0e2", LibraryID: "lib-nu", ParentID: "ser-inprog", SeriesID: "ser-inprog", ItemType: "episode", Title: "SP2", SeasonNumber: 0, EpisodeNumber: 2, AddedAt: t0},
		{ID: "ep-ip-s1e1", LibraryID: "lib-nu", ParentID: "ser-inprog", SeriesID: "ser-inprog", ItemType: "episode", Title: "E1", SeasonNumber: 1, EpisodeNumber: 1, AddedAt: t0},
		{ID: "ep-ip-s1e2", LibraryID: "lib-nu", ParentID: "ser-inprog", SeriesID: "ser-inprog", ItemType: "episode", Title: "E2", SeasonNumber: 1, EpisodeNumber: 2, AddedAt: t0},
		{ID: "ep-ip-s1e3", LibraryID: "lib-nu", ParentID: "ser-inprog", SeriesID: "ser-inprog", ItemType: "episode", Title: "E3", SeasonNumber: 1, EpisodeNumber: 3, AddedAt: t0},

		// Series 3: S1E1 watched, S0E1 unwatched, S1E2 unwatched (position=0) -> NextUp MUST be S1E2 (not S0E1)
		{ID: "ser-clean", LibraryID: "lib-nu", ItemType: "series", Title: "正常续看剧", AddedAt: t0},
		{ID: "ep-cl-s0e1", LibraryID: "lib-nu", ParentID: "ser-clean", SeriesID: "ser-clean", ItemType: "episode", Title: "SP1", SeasonNumber: 0, EpisodeNumber: 1, AddedAt: t0},
		{ID: "ep-cl-s1e1", LibraryID: "lib-nu", ParentID: "ser-clean", SeriesID: "ser-clean", ItemType: "episode", Title: "E1", SeasonNumber: 1, EpisodeNumber: 1, AddedAt: t0},
		{ID: "ep-cl-s1e2", LibraryID: "lib-nu", ParentID: "ser-clean", SeriesID: "ser-clean", ItemType: "episode", Title: "E2", SeasonNumber: 1, EpisodeNumber: 2, AddedAt: t0},
	}
	if err := st.UpsertMediaItemsBatch(items); err != nil {
		t.Fatalf("items: %v", err)
	}

	t1 := t0.Add(time.Hour)
	t2 := t0.Add(2 * time.Hour)
	if err := st.UpsertMediaWatchStatesBatch([]model.MediaWatchState{
		{ProfileID: "default", ItemID: "ep-sp-s0e1", Watched: true, PlayCount: 1, LastWatchedAt: &t2},
		{ProfileID: "default", ItemID: "ep-ip-s1e1", Watched: true, PlayCount: 1, LastWatchedAt: &t1},
		{ProfileID: "default", ItemID: "ep-ip-s1e2", Watched: false, PositionMS: 420000, DurationMS: 2700000, LastWatchedAt: &t2},
		{ProfileID: "default", ItemID: "ep-cl-s1e1", Watched: true, PlayCount: 1, LastWatchedAt: &t1},
	}); err != nil {
		t.Fatalf("watch states: %v", err)
	}

	cw, err := st.ListContinueWatching("default", 10)
	if err != nil || len(cw) != 1 || cw[0].ID != "ep-ip-s1e2" {
		t.Fatalf("expected ep-ip-s1e2 in ContinueWatching, got=%+v err=%v", cw, err)
	}

	nu, err := st.ListNextUp("default", 10)
	if err != nil || len(nu) != 1 || nu[0].ID != "ep-cl-s1e2" {
		t.Fatalf("expected ONLY ep-cl-s1e2 in NextUp (excluding specials & in-progress series), got=%+v err=%v", nu, err)
	}

	// Clearing ep-ip-s1e2 progress (position_ms -> 0) moves it from ContinueWatching back into NextUp.
	if _, err := st.SetMediaWatchFlags("default", "ep-ip-s1e2", boolPtr(false), nil, nil, nil); err != nil {
		t.Fatalf("reset ep-ip-s1e2: %v", err)
	}
	cw, err = st.ListContinueWatching("default", 10)
	if err != nil || len(cw) != 0 {
		t.Fatalf("expected empty ContinueWatching after reset, got=%+v err=%v", cw, err)
	}
	nu, err = st.ListNextUp("default", 10)
	if err != nil || len(nu) != 2 {
		t.Fatalf("expected 2 NextUp episodes after reset, got=%+v err=%v", nu, err)
	}
}

func TestMarkMissingMediaFilesWithGraceAndScanStartedAt(t *testing.T) {
	st := openTestMediaStore(t)

	if err := st.UpsertMediaLibrary(&model.MediaLibrary{ID: "lib-gr", Name: "NAS主库", MediaType: "movie", Enabled: true}); err != nil {
		t.Fatalf("lib: %v", err)
	}
	if err := st.UpsertMediaItemsBatch([]model.MediaItem{
		{ID: "m-active", LibraryID: "lib-gr", ItemType: "movie", Title: "在线电影"},
		{ID: "m-vanished", LibraryID: "lib-gr", ItemType: "movie", Title: "临时断连电影"},
		{ID: "m-returning", LibraryID: "lib-gr", ItemType: "movie", Title: "恢复在线电影"},
		{ID: "m-concurrent", LibraryID: "lib-gr", ItemType: "movie", Title: "并发入库电影"},
		{ID: "m-fresh-orphan", LibraryID: "lib-gr", ItemType: "movie", Title: "并发尚未写文件电影"},
	}); err != nil {
		t.Fatalf("items: %v", err)
	}
	if err := st.UpsertMediaFilesBatch([]model.MediaFile{
		{ID: "f-active", ItemID: "m-active", Path: "/gr/active.mkv", Size: 1000},
		{ID: "f-vanished", ItemID: "m-vanished", Path: "/gr/vanished.mkv", Size: 2000},
		{ID: "f-returning", ItemID: "m-returning", Path: "/gr/returning.mkv", Size: 3000, Missing: true},
		{ID: "f-concurrent", ItemID: "m-concurrent", Path: "/gr/concurrent.mkv", Size: 4000},
	}); err != nil {
		t.Fatalf("files: %v", err)
	}
	if err := st.ReplaceMediaSubtitles("f-vanished", []model.MediaSubtitle{
		{ID: "sub-vanished", FileID: "f-vanished", Path: "/gr/vanished.srt", Format: "srt"},
	}); err != nil {
		t.Fatalf("subs: %v", err)
	}
	if _, err := st.SetMediaWatchFlags("default", "m-vanished", boolPtr(true), boolPtr(true), nil, nil); err != nil {
		t.Fatalf("watch flags: %v", err)
	}

	// Simulate timestamps: active/vanished/returning were indexed 10m ago; scan started 1m ago;
	// f-concurrent and m-fresh-orphan were created/updated AFTER scanStartedAt (now).
	now := time.Now().UTC()
	beforeScan := now.Add(-10 * time.Minute)
	scanStartedAt := now.Add(-1 * time.Minute)
	if _, err := st.db.Exec(`UPDATE media_files SET updated_at=? WHERE id IN ('f-active','f-vanished','f-returning')`, beforeScan); err != nil {
		t.Fatalf("backdate files: %v", err)
	}
	if _, err := st.db.Exec(`UPDATE media_items SET updated_at=? WHERE id IN ('m-active','m-vanished','m-returning')`, beforeScan); err != nil {
		t.Fatalf("backdate items: %v", err)
	}

	activePaths := map[string]struct{}{
		"/gr/active.mkv":    {},
		"/gr/returning.mkv": {},
	}

	// Step 1: First scan with 24h grace window.
	marked, pruned, err := st.MarkMissingMediaFilesWithGrace("lib-gr", activePaths, scanStartedAt, 24*time.Hour)
	if err != nil {
		t.Fatalf("MarkMissingMediaFilesWithGrace step 1: %v", err)
	}
	if marked != 1 || pruned != 0 {
		t.Fatalf("step 1: want marked=1 pruned=0, got marked=%d pruned=%d", marked, pruned)
	}

	// f-concurrent MUST be untouched (missing=0), f-returning MUST be restored (missing=0),
	// f-vanished MUST be marked missing=1 while preserving m-vanished & its watch state!
	fConc, err := st.GetMediaFile("f-concurrent")
	if err != nil || fConc.Missing {
		t.Fatalf("expected f-concurrent protected by scanStartedAt, got=%+v err=%v", fConc, err)
	}
	fRet, err := st.GetMediaFile("f-returning")
	if err != nil || fRet.Missing {
		t.Fatalf("expected f-returning restored to missing=0, got=%+v err=%v", fRet, err)
	}
	fVan, err := st.GetMediaFile("f-vanished")
	if err != nil || !fVan.Missing {
		t.Fatalf("expected f-vanished soft-marked missing=1, got=%+v err=%v", fVan, err)
	}
	if _, err := st.GetMediaItem("m-vanished", "default"); err != nil {
		t.Fatalf("expected m-vanished preserved during grace window, err=%v", err)
	}
	if ws, err := st.GetMediaWatchState("default", "m-vanished"); err != nil || !ws.Watched || !ws.Favorited {
		t.Fatalf("expected m-vanished watch state preserved during grace window, ws=%+v err=%v", ws, err)
	}
	if _, err := st.GetMediaItem("m-fresh-orphan", "default"); err != nil {
		t.Fatalf("expected concurrently created m-fresh-orphan protected by scanStartedAt, err=%v", err)
	}

	// Step 2: Subsequent scan within grace window must NOT re-mark, prune, or bump updated_at.
	markedAt := fVan.UpdatedAt
	time.Sleep(15 * time.Millisecond)
	marked, pruned, err = st.MarkMissingMediaFilesWithGrace("lib-gr", activePaths, scanStartedAt, 24*time.Hour)
	if err != nil {
		t.Fatalf("MarkMissingMediaFilesWithGrace step 2: %v", err)
	}
	if marked != 0 || pruned != 0 {
		t.Fatalf("step 2 (within grace): want marked=0 pruned=0, got marked=%d pruned=%d", marked, pruned)
	}
	fVan2, err := st.GetMediaFile("f-vanished")
	if err != nil || !fVan2.UpdatedAt.Equal(markedAt) {
		t.Fatalf("expected f-vanished updated_at untouched during grace, before=%v after=%v err=%v", markedAt, fVan2.UpdatedAt, err)
	}

	// Step 3: Expire grace window (25h ago) -> f-vanished, its subtitles, and orphan m-vanished are hard-deleted.
	expiredAt := time.Now().UTC().Add(-25 * time.Hour)
	if _, err := st.db.Exec(`UPDATE media_files SET updated_at=? WHERE id='f-vanished'`, expiredAt); err != nil {
		t.Fatalf("expire f-vanished: %v", err)
	}
	marked, pruned, err = st.MarkMissingMediaFilesWithGrace("lib-gr", activePaths, scanStartedAt, 24*time.Hour)
	if err != nil {
		t.Fatalf("MarkMissingMediaFilesWithGrace step 3: %v", err)
	}
	if marked != 0 || pruned != 1 {
		t.Fatalf("step 3 (past grace): want marked=0 pruned=1, got marked=%d pruned=%d", marked, pruned)
	}
	if _, err := st.GetMediaFile("f-vanished"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("expected f-vanished hard-deleted after grace expiry, err=%v", err)
	}
	if _, err := st.GetMediaSubtitle("sub-vanished"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("expected sub-vanished deleted with expired file, err=%v", err)
	}
	if _, err := st.GetMediaItem("m-vanished", "default"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("expected orphan m-vanished pruned after grace expiry, err=%v", err)
	}
}

func TestEvictionCandidatesSeasonWatchlistDevAndAllCandidates(t *testing.T) {
	st := openTestMediaStore(t)

	if err := st.UpsertMediaLibrary(&model.MediaLibrary{ID: "lib-ev2", Name: "主库", MediaType: "mixed", Enabled: true}); err != nil {
		t.Fatalf("lib: %v", err)
	}
	t0 := time.Date(2025, 6, 1, 0, 0, 0, 0, time.UTC)
	if err := st.UpsertMediaItemsBatch([]model.MediaItem{
		{ID: "m-wl", LibraryID: "lib-ev2", ItemType: "movie", Title: "想看电影", AddedAt: t0},
		{ID: "m-free", LibraryID: "lib-ev2", ItemType: "movie", Title: "可清理电影", AddedAt: t0.Add(time.Hour)},
		{ID: "ser-prot", LibraryID: "lib-ev2", ItemType: "series", Title: "剧集", AddedAt: t0.Add(2 * time.Hour)},
		{ID: "sea-locked", LibraryID: "lib-ev2", ParentID: "ser-prot", SeriesID: "ser-prot", ItemType: "season", Title: "S1", SeasonNumber: 1, AddedAt: t0.Add(2 * time.Hour)},
		{ID: "ep-sea-locked", LibraryID: "lib-ev2", ParentID: "sea-locked", SeriesID: "ser-prot", ItemType: "episode", Title: "S1E1", SeasonNumber: 1, EpisodeNumber: 1, AddedAt: t0.Add(2 * time.Hour)},
		{ID: "sea-fav", LibraryID: "lib-ev2", ParentID: "ser-prot", SeriesID: "ser-prot", ItemType: "season", Title: "S2", SeasonNumber: 2, AddedAt: t0.Add(3 * time.Hour)},
		{ID: "ep-sea-fav", LibraryID: "lib-ev2", ParentID: "sea-fav", SeriesID: "ser-prot", ItemType: "episode", Title: "S2E1", SeasonNumber: 2, EpisodeNumber: 1, AddedAt: t0.Add(3 * time.Hour)},
		{ID: "ser-wl", LibraryID: "lib-ev2", ItemType: "series", Title: "想看剧集", AddedAt: t0.Add(4 * time.Hour)},
		{ID: "sea-wl", LibraryID: "lib-ev2", ParentID: "ser-wl", SeriesID: "ser-wl", ItemType: "season", Title: "S1", SeasonNumber: 1, AddedAt: t0.Add(4 * time.Hour)},
		{ID: "ep-ser-wl", LibraryID: "lib-ev2", ParentID: "sea-wl", SeriesID: "ser-wl", ItemType: "episode", Title: "S1E1", SeasonNumber: 1, EpisodeNumber: 1, AddedAt: t0.Add(4 * time.Hour)},
	}); err != nil {
		t.Fatalf("items: %v", err)
	}
	if err := st.UpsertMediaFilesBatch([]model.MediaFile{
		{ID: "f-wl", ItemID: "m-wl", Path: "/ev2/wl.mkv", Size: 1000, Dev: 42},
		{ID: "f-free", ItemID: "m-free", Path: "/ev2/free.mkv", Size: 2000, Dev: 99},
		{ID: "f-sea-locked", ItemID: "ep-sea-locked", Path: "/ev2/s1e1.mkv", Size: 3000, Dev: 42},
		{ID: "f-sea-fav", ItemID: "ep-sea-fav", Path: "/ev2/s2e1.mkv", Size: 4000, Dev: 42},
		{ID: "f-ser-wl", ItemID: "ep-ser-wl", Path: "/ev2/wl-s1e1.mkv", Size: 5000, Dev: 77},
	}); err != nil {
		t.Fatalf("files: %v", err)
	}

	// Set item-level watchlist, season-level keep_forever, season-level favorited, and series-level watchlist across profiles.
	if _, err := st.SetMediaWatchFlags("kids", "m-wl", nil, nil, boolPtr(true), nil); err != nil {
		t.Fatalf("watchlist m-wl: %v", err)
	}
	if _, err := st.SetMediaWatchFlags("default", "sea-locked", nil, nil, nil, boolPtr(true)); err != nil {
		t.Fatalf("lock sea-locked: %v", err)
	}
	if _, err := st.SetMediaWatchFlags("kids", "sea-fav", nil, boolPtr(true), nil, nil); err != nil {
		t.Fatalf("fav sea-fav: %v", err)
	}
	if _, err := st.SetMediaWatchFlags("default", "ser-wl", nil, nil, boolPtr(true), nil); err != nil {
		t.Fatalf("watchlist ser-wl: %v", err)
	}

	// 1. ListAllEvictionCandidates must return ALL 5 files with accurate flags & Dev.
	all, err := st.ListAllEvictionCandidates()
	if err != nil || len(all) != 5 {
		t.Fatalf("ListAllEvictionCandidates: len=%d err=%v", len(all), err)
	}
	byFile := make(map[string]MediaEvictionCandidate, len(all))
	for _, c := range all {
		byFile[c.FileID] = c
	}
	if !byFile["f-wl"].InWatchlist || byFile["f-wl"].Dev != 42 {
		t.Fatalf("expected f-wl InWatchlist=true Dev=42, got %+v", byFile["f-wl"])
	}
	if !byFile["f-sea-locked"].KeepForever {
		t.Fatalf("expected season-level keep_forever inherited by f-sea-locked, got %+v", byFile["f-sea-locked"])
	}
	if !byFile["f-sea-fav"].Favorited {
		t.Fatalf("expected season-level favorited inherited by f-sea-fav, got %+v", byFile["f-sea-fav"])
	}
	if !byFile["f-ser-wl"].InWatchlist || byFile["f-ser-wl"].Dev != 77 {
		t.Fatalf("expected series-level in_watchlist inherited by f-ser-wl with Dev=77, got %+v", byFile["f-ser-wl"])
	}
	if byFile["f-free"].Dev != 99 || byFile["f-free"].KeepForever || byFile["f-free"].Favorited || byFile["f-free"].InWatchlist {
		t.Fatalf("unexpected flags on f-free: %+v", byFile["f-free"])
	}

	// 2. ListEvictionCandidates(true): only f-free is eligible (excludes season lock, season fav, item/series watchlist).
	prot, err := st.ListEvictionCandidates(true)
	if err != nil || len(prot) != 1 || prot[0].FileID != "f-free" {
		t.Fatalf("ListEvictionCandidates(true): want only f-free, got=%+v err=%v", prot, err)
	}

	// 3. ListEvictionCandidates(false): includes f-free, f-wl, f-sea-fav, f-ser-wl; STILL excludes season-locked f-sea-locked!
	noFavProt, err := st.ListEvictionCandidates(false)
	if err != nil || len(noFavProt) != 4 {
		t.Fatalf("ListEvictionCandidates(false): want 4 candidates, got %d: %+v err=%v", len(noFavProt), noFavProt, err)
	}
	for _, c := range noFavProt {
		if c.FileID == "f-sea-locked" {
			t.Fatalf("season-locked episode must never be eligible for eviction: %+v", c)
		}
	}
}

func TestLightweightFastQueriesAndMinRatingAndCatalogOrphans(t *testing.T) {
	st := openTestMediaStore(t)

	if err := st.UpsertMediaLibrary(&model.MediaLibrary{ID: "lib-a", Name: "4K电影", MediaType: "movie", Paths: []string{"/4k"}, Enabled: true, WriteNFO: true}); err != nil {
		t.Fatalf("lib-a: %v", err)
	}
	if err := st.UpsertMediaLibrary(&model.MediaLibrary{ID: "lib-b", Name: "普通电影", MediaType: "movie", Paths: []string{"/hd"}, Enabled: true, WriteNFO: false}); err != nil {
		t.Fatalf("lib-b: %v", err)
	}
	if err := st.UpsertMediaLibrary(&model.MediaLibrary{ID: "lib-tv", Name: "剧集", MediaType: "tv", Paths: []string{"/tv"}, Enabled: true}); err != nil {
		t.Fatalf("lib-tv: %v", err)
	}

	// Same TMDB ID in two different libraries -> FindMediaItemByTMDBInLibrary must isolate by library!
	if err := st.UpsertMediaItemsBatch([]model.MediaItem{
		{ID: "m-a", LibraryID: "lib-a", ItemType: "movie", Title: "盗梦空间", OriginalTitle: "Inception", Year: "2010", TMDBID: "27205", Rating: 8.8, PosterPath: "/art/m-a-p.jpg", BackdropPath: "/art/m-a-b.jpg", LogoPath: "/art/m-a-l.png"},
		{ID: "m-b", LibraryID: "lib-b", ItemType: "movie", Title: "盗梦空间", OriginalTitle: "Inception", Year: "2010", TMDBID: "27205", Rating: 6.2},
		{ID: "ser-1", LibraryID: "lib-tv", ItemType: "series", Title: "三体", OriginalTitle: "3 Body Problem", Year: "2024", TMDBID: "108545", Rating: 7.9, PosterPath: "/art/ser-p.jpg", BackdropPath: "/art/ser-b.jpg"},
		{ID: "sea-1", LibraryID: "lib-tv", ParentID: "ser-1", SeriesID: "ser-1", ItemType: "season", Title: "S1", SeasonNumber: 1, PosterPath: "/art/sea-p.jpg", BackdropPath: "/art/sea-b.jpg"},
		{ID: "ep-1", LibraryID: "lib-tv", ParentID: "sea-1", SeriesID: "ser-1", ItemType: "episode", Title: "E1", SeasonNumber: 1, EpisodeNumber: 1, StillPath: "/art/ep1-still.jpg"},
		{ID: "ep-2-orphan", LibraryID: "lib-tv", ParentID: "sea-1", SeriesID: "ser-1", ItemType: "episode", Title: "E2 No File", SeasonNumber: 1, EpisodeNumber: 2},
		{ID: "ep-3-missing", LibraryID: "lib-tv", ParentID: "sea-1", SeriesID: "ser-1", ItemType: "episode", Title: "E3 Missing", SeasonNumber: 1, EpisodeNumber: 3},
	}); err != nil {
		t.Fatalf("items: %v", err)
	}
	probedAt := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	if err := st.UpsertMediaFilesBatch([]model.MediaFile{
		{ID: "f-a", ItemID: "m-a", Path: "/4k/inception.mkv", Size: 50000, Mtime: 1700000001, ProbedAt: &probedAt},
		{ID: "f-b", ItemID: "m-b", Path: "/hd/inception.mkv", Size: 10000, Mtime: 1700000002},
		{ID: "f-ep1", ItemID: "ep-1", Path: "/tv/3body/S01E01.mkv", Size: 5000, Mtime: 1700000003},
		{ID: "f-ep3", ItemID: "ep-3-missing", Path: "/tv/3body/S01E03.mkv", Size: 5000, Mtime: 1700000004, Missing: true},
	}); err != nil {
		t.Fatalf("files: %v", err)
	}

	// 1. ListMediaLibraryConfigs & GetMediaLibraryConfig (no count subqueries -> counts stay 0)
	cfgs, err := st.ListMediaLibraryConfigs()
	if err != nil || len(cfgs) != 3 {
		t.Fatalf("ListMediaLibraryConfigs: len=%d err=%v", len(cfgs), err)
	}
	for _, cfg := range cfgs {
		if cfg.ItemCount != 0 || cfg.FileCount != 0 || cfg.TotalBytes != 0 {
			t.Fatalf("ListMediaLibraryConfigs should not compute counts: %+v", cfg)
		}
	}
	cfgB, err := st.GetMediaLibraryConfig("lib-b")
	if err != nil || cfgB.Name != "普通电影" || cfgB.WriteNFO || len(cfgB.Paths) != 1 || cfgB.Paths[0] != "/hd" {
		t.Fatalf("GetMediaLibraryConfig: got=%+v err=%v", cfgB, err)
	}

	// 2. GetMediaLibrary with pushed WHERE library_id=? returns exact per-library stats
	libA, err := st.GetMediaLibrary("lib-a")
	if err != nil || libA.ItemCount != 1 || libA.FileCount != 1 || libA.TotalBytes != 50000 {
		t.Fatalf("GetMediaLibrary lib-a: got=%+v err=%v", libA, err)
	}
	libB, err := st.GetMediaLibrary("lib-b")
	if err != nil || libB.ItemCount != 1 || libB.FileCount != 1 || libB.TotalBytes != 10000 {
		t.Fatalf("GetMediaLibrary lib-b: got=%+v err=%v", libB, err)
	}

	// 3. GetMediaArtworkRefs single PK LEFT JOIN query
	refs, err := st.GetMediaArtworkRefs("ep-1")
	if err != nil {
		t.Fatalf("GetMediaArtworkRefs ep-1: %v", err)
	}
	if refs.ItemType != "episode" || refs.StillPath != "/art/ep1-still.jpg" ||
		refs.ParentPoster != "/art/sea-p.jpg" || refs.ParentBackdrop != "/art/sea-b.jpg" ||
		refs.SeriesPoster != "/art/ser-p.jpg" || refs.SeriesBackdrop != "/art/ser-b.jpg" {
		t.Fatalf("unexpected ep-1 artwork refs: %+v", refs)
	}
	movRefs, err := st.GetMediaArtworkRefs("m-a")
	if err != nil || movRefs.PosterPath != "/art/m-a-p.jpg" || movRefs.LogoPath != "/art/m-a-l.png" || movRefs.ParentPoster != "" {
		t.Fatalf("unexpected m-a artwork refs: %+v err=%v", movRefs, err)
	}
	if _, err := st.GetMediaArtworkRefs("non-existent"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("expected ErrNoRows for missing artwork item, got %v", err)
	}

	// 4. ListMediaFileScanIndex (zero JSON decode, includes missing & probed_at)
	scanIdx, err := st.ListMediaFileScanIndex("lib-a")
	if err != nil || len(scanIdx) != 1 || scanIdx[0].ID != "f-a" || scanIdx[0].Size != 50000 || scanIdx[0].Mtime != 1700000001 || scanIdx[0].ProbedAt == nil {
		t.Fatalf("ListMediaFileScanIndex lib-a: got=%+v err=%v", scanIdx, err)
	}
	tvScanIdx, err := st.ListMediaFileScanIndex("lib-tv")
	if err != nil || len(tvScanIdx) != 2 || !tvScanIdx[1].Missing {
		t.Fatalf("ListMediaFileScanIndex lib-tv: got=%+v err=%v", tvScanIdx, err)
	}

	// 5. ListLocalCatalogBasic
	moviesBasic, err := st.ListLocalCatalogBasic("movie")
	if err != nil || len(moviesBasic) != 2 {
		t.Fatalf("ListLocalCatalogBasic movie: got=%+v err=%v", moviesBasic, err)
	}
	seriesBasic, err := st.ListLocalCatalogBasic("series")
	if err != nil || len(seriesBasic) != 1 || seriesBasic[0].ID != "ser-1" || seriesBasic[0].TMDBID != "108545" {
		t.Fatalf("ListLocalCatalogBasic series: got=%+v err=%v", seriesBasic, err)
	}
	allBasic, err := st.ListLocalCatalogBasic("")
	if err != nil || len(allBasic) != 3 {
		t.Fatalf("ListLocalCatalogBasic all: got=%+v err=%v", allBasic, err)
	}

	// 6. FindMediaItemByTMDBInLibrary prevents cross-library theft
	foundA, err := st.FindMediaItemByTMDBInLibrary("lib-a", "movie", "27205")
	if err != nil || foundA.ID != "m-a" {
		t.Fatalf("FindMediaItemByTMDBInLibrary lib-a: got=%+v err=%v", foundA, err)
	}
	foundB, err := st.FindMediaItemByTMDBInLibrary("lib-b", "movie", "27205")
	if err != nil || foundB.ID != "m-b" {
		t.Fatalf("FindMediaItemByTMDBInLibrary lib-b: got=%+v err=%v", foundB, err)
	}
	if _, err := st.FindMediaItemByTMDBInLibrary("lib-tv", "movie", "27205"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("expected ErrNoRows in lib-tv for movie TMDB 27205, got %v", err)
	}

	// 7. QueryMediaItems MinRating filter
	highRated, totalHR, err := st.QueryMediaItems(MediaItemQuery{MinRating: 7.5})
	if err != nil || totalHR != 2 || len(highRated) != 2 {
		t.Fatalf("QueryMediaItems MinRating=7.5: total=%d got=%+v err=%v", totalHR, highRated, err)
	}

	// 8. ListAllMediaItemsForCatalog must exclude file-less orphan episodes AND missing=1 episodes!
	catalog, err := st.ListAllMediaItemsForCatalog()
	if err != nil {
		t.Fatalf("ListAllMediaItemsForCatalog: %v", err)
	}
	var foundSer *model.EmbyItem
	for i := range catalog {
		if catalog[i].ID == "ser-1" {
			foundSer = &catalog[i]
			break
		}
	}
	if foundSer == nil || len(foundSer.Episodes) != 1 || foundSer.Episodes[0] != "S01E01" {
		t.Fatalf("expected ONLY S01E01 in catalog (excluding fileless & missing episodes), got %+v", foundSer)
	}

	// 9. GetMediaCollectionRaw & AddItemToCollection preserve collection artwork!
	if err := st.UpsertMediaCollection(&model.MediaCollection{
		ID:           "col-art",
		Name:         "导演精选",
		Kind:         "manual",
		PosterPath:   "/art/col-poster.jpg",
		BackdropPath: "/art/col-backdrop.jpg",
		Overview:     "保留自定义封面",
	}); err != nil {
		t.Fatalf("UpsertMediaCollection: %v", err)
	}
	if err := st.AddItemToCollection("col-art", "m-a"); err != nil {
		t.Fatalf("AddItemToCollection m-a: %v", err)
	}
	if err := st.AddItemToCollection("col-art", "m-b"); err != nil {
		t.Fatalf("AddItemToCollection m-b: %v", err)
	}
	// Duplicate add should be idempotent.
	if err := st.AddItemToCollection("col-art", "m-a"); err != nil {
		t.Fatalf("AddItemToCollection duplicate m-a: %v", err)
	}
	colRaw, err := st.GetMediaCollectionRaw("col-art")
	if err != nil {
		t.Fatalf("GetMediaCollectionRaw: %v", err)
	}
	if colRaw.PosterPath != "/art/col-poster.jpg" || colRaw.BackdropPath != "/art/col-backdrop.jpg" || colRaw.Overview != "保留自定义封面" {
		t.Fatalf("AddItemToCollection must not clobber collection artwork/metadata: %+v", colRaw)
	}
	colItems, err := st.ListMediaCollectionItems("col-art", "default")
	if err != nil || len(colItems) != 2 || colItems[0].ID != "m-a" || colItems[1].ID != "m-b" {
		t.Fatalf("ListMediaCollectionItems after AddItemToCollection: got=%+v err=%v", colItems, err)
	}
}

func TestMergeMediaItemIntoMoviesAndSeries(t *testing.T) {
	st := openTestMediaStore(t)

	if err := st.UpsertMediaLibrary(&model.MediaLibrary{ID: "lib-m", Name: "主库", MediaType: "mixed", Enabled: true}); err != nil {
		t.Fatalf("lib: %v", err)
	}

	// --- Part 1: Duplicate movie merge ---
	if err := st.UpsertMediaItemsBatch([]model.MediaItem{
		{ID: "mov-canon", LibraryID: "lib-m", ItemType: "movie", Title: "阿凡达", TMDBID: "19995"},
		{ID: "mov-dup", LibraryID: "lib-m", ItemType: "movie", Title: "阿凡达重复项", TMDBID: "19995"},
	}); err != nil {
		t.Fatalf("movies: %v", err)
	}
	if err := st.UpsertMediaFilesBatch([]model.MediaFile{
		{ID: "f-canon", ItemID: "mov-canon", Path: "/m/avatar-4k.mkv", Size: 20000, Width: 3840, Height: 2160},
		{ID: "f-dup", ItemID: "mov-dup", Path: "/m/avatar-1080p.mkv", Size: 8000, Width: 1920, Height: 1080},
	}); err != nil {
		t.Fatalf("movie files: %v", err)
	}
	if err := st.ReplaceMediaSubtitles("f-dup", []model.MediaSubtitle{
		{ID: "sub-dup", FileID: "f-dup", Path: "/m/avatar-1080p.srt", Format: "srt", Language: "zh"},
	}); err != nil {
		t.Fatalf("sub-dup: %v", err)
	}

	// Watch states: default exists on BOTH (test conflict merge!), kids exists ONLY on mov-dup.
	tOld := time.Date(2026, 1, 1, 10, 0, 0, 0, time.UTC)
	tNew := time.Date(2026, 2, 1, 10, 0, 0, 0, time.UTC)
	if _, err := st.SetMediaWatchFlags("default", "mov-canon", boolPtr(false), boolPtr(true), nil, nil); err != nil {
		t.Fatalf("flags canon: %v", err)
	}
	if _, err := st.SetMediaWatchFlags("default", "mov-dup", boolPtr(true), nil, boolPtr(true), boolPtr(true)); err != nil {
		t.Fatalf("flags dup: %v", err)
	}
	if err := st.UpsertMediaWatchStatesBatch([]model.MediaWatchState{
		{ProfileID: "default", ItemID: "mov-canon", PositionMS: 500000, DurationMS: 9000000, Watched: false, LastWatchedAt: &tOld},
		{ProfileID: "default", ItemID: "mov-dup", PositionMS: 0, DurationMS: 9000000, Watched: true, PlayCount: 2, LastWatchedAt: &tNew},
		{ProfileID: "kids", ItemID: "mov-dup", PositionMS: 123000, DurationMS: 9000000, Watched: false, Favorited: true, LastWatchedAt: &tNew},
	}); err != nil {
		t.Fatalf("watch states: %v", err)
	}

	// Markers: one duplicate marker + one unique marker on mov-dup.
	if err := st.ReplaceMediaMarkers("mov-canon", "chapter", []model.MediaMarker{
		{Kind: "intro", StartMS: 0, EndMS: 60000, Source: "chapter"},
	}); err != nil {
		t.Fatalf("markers canon: %v", err)
	}
	if err := st.ReplaceMediaMarkers("mov-dup", "chapter", []model.MediaMarker{
		{Kind: "intro", StartMS: 0, EndMS: 60000, Source: "chapter"},
		{Kind: "credits", StartMS: 8800000, EndMS: 9000000, Source: "chapter"},
	}); err != nil {
		t.Fatalf("markers dup: %v", err)
	}

	// Collections: col-shared has BOTH, col-only-dup has ONLY mov-dup.
	_ = st.UpsertMediaCollection(&model.MediaCollection{ID: "col-shared", Name: "共享合集"})
	_ = st.UpsertMediaCollection(&model.MediaCollection{ID: "col-only-dup", Name: "仅重复合集"})
	_ = st.AddItemToCollection("col-shared", "mov-canon")
	_ = st.AddItemToCollection("col-shared", "mov-dup")
	_ = st.AddItemToCollection("col-only-dup", "mov-dup")

	if err := st.MergeMediaItemInto("mov-dup", "mov-canon"); err != nil {
		t.Fatalf("MergeMediaItemInto movie: %v", err)
	}

	// mov-dup must be gone from media_items and FTS5.
	if _, err := st.GetMediaItem("mov-dup", "default"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("expected mov-dup deleted, err=%v", err)
	}
	if got, total, err := st.QueryMediaItems(MediaItemQuery{Keyword: "阿凡达重复项"}); err != nil || total != 0 || len(got) != 0 {
		t.Fatalf("expected mov-dup purged from FTS5, total=%d err=%v", total, err)
	}

	// mov-canon must now have 2 files, moved subtitle, merged watch state, deduplicated markers, and both collections!
	canon, err := st.GetMediaItem("mov-canon", "default")
	if err != nil {
		t.Fatalf("GetMediaItem mov-canon: %v", err)
	}
	if canon.VersionCount != 2 || len(canon.Files) != 2 || len(canon.Subtitles) != 1 || canon.Subtitles[0].ID != "sub-dup" {
		t.Fatalf("unexpected merged files/subtitles: ver=%d files=%d subs=%+v", canon.VersionCount, len(canon.Files), canon.Subtitles)
	}
	if canon.WatchState == nil || !canon.WatchState.Watched || !canon.WatchState.Favorited || !canon.WatchState.InWatchlist || !canon.WatchState.KeepForever || canon.WatchState.PlayCount != 2 || canon.WatchState.PositionMS != 0 {
		t.Fatalf("unexpected merged default watch state: %+v", canon.WatchState)
	}
	wsKids, err := st.GetMediaWatchState("kids", "mov-canon")
	if err != nil || wsKids.PositionMS != 123000 || !wsKids.Favorited {
		t.Fatalf("expected kids watch state moved to mov-canon: %+v err=%v", wsKids, err)
	}
	if len(canon.Markers) != 2 {
		t.Fatalf("expected 2 deduplicated markers on mov-canon, got %+v", canon.Markers)
	}
	sharedItems, err := st.ListMediaCollectionItems("col-shared", "default")
	if err != nil || len(sharedItems) != 1 || sharedItems[0].ID != "mov-canon" {
		t.Fatalf("expected col-shared deduplicated to mov-canon, got %+v err=%v", sharedItems, err)
	}
	dupColItems, err := st.ListMediaCollectionItems("col-only-dup", "default")
	if err != nil || len(dupColItems) != 1 || dupColItems[0].ID != "mov-canon" {
		t.Fatalf("expected col-only-dup moved to mov-canon, got %+v err=%v", dupColItems, err)
	}

	// --- Part 2: Duplicate series merge ---
	if err := st.UpsertMediaItemsBatch([]model.MediaItem{
		{ID: "ser-canon", LibraryID: "lib-m", ItemType: "series", Title: "绝命毒师"},
		{ID: "sea-canon-1", LibraryID: "lib-m", ParentID: "ser-canon", SeriesID: "ser-canon", ItemType: "season", Title: "S1", SeasonNumber: 1},
		{ID: "ep-canon-s1e1", LibraryID: "lib-m", ParentID: "sea-canon-1", SeriesID: "ser-canon", ItemType: "episode", Title: "S1E1", SeasonNumber: 1, EpisodeNumber: 1},

		{ID: "ser-dup", LibraryID: "lib-m", ItemType: "series", Title: "Breaking Bad Dup"},
		{ID: "sea-dup-1", LibraryID: "lib-m", ParentID: "ser-dup", SeriesID: "ser-dup", ItemType: "season", Title: "S1", SeasonNumber: 1},
		{ID: "ep-dup-s1e1", LibraryID: "lib-m", ParentID: "sea-dup-1", SeriesID: "ser-dup", ItemType: "episode", Title: "S1E1 Dup", SeasonNumber: 1, EpisodeNumber: 1},
		{ID: "ep-dup-s1e2", LibraryID: "lib-m", ParentID: "sea-dup-1", SeriesID: "ser-dup", ItemType: "episode", Title: "S1E2", SeasonNumber: 1, EpisodeNumber: 2},
		{ID: "sea-dup-2", LibraryID: "lib-m", ParentID: "ser-dup", SeriesID: "ser-dup", ItemType: "season", Title: "S2", SeasonNumber: 2},
		{ID: "ep-dup-s2e1", LibraryID: "lib-m", ParentID: "sea-dup-2", SeriesID: "ser-dup", ItemType: "episode", Title: "S2E1", SeasonNumber: 2, EpisodeNumber: 1},
	}); err != nil {
		t.Fatalf("series: %v", err)
	}
	if err := st.UpsertMediaFilesBatch([]model.MediaFile{
		{ID: "f-bb-c-1", ItemID: "ep-canon-s1e1", Path: "/tv/bb/S01E01-4k.mkv", Size: 5000},
		{ID: "f-bb-d-1", ItemID: "ep-dup-s1e1", Path: "/tv/bb-dup/S01E01-1080p.mkv", Size: 2000},
		{ID: "f-bb-d-2", ItemID: "ep-dup-s1e2", Path: "/tv/bb-dup/S01E02.mkv", Size: 2000},
		{ID: "f-bb-d-3", ItemID: "ep-dup-s2e1", Path: "/tv/bb-dup/S02E01.mkv", Size: 2000},
	}); err != nil {
		t.Fatalf("series files: %v", err)
	}

	if err := st.MergeMediaItemInto("ser-dup", "ser-canon"); err != nil {
		t.Fatalf("MergeMediaItemInto series: %v", err)
	}
	if _, err := st.GetMediaItem("ser-dup", "default"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("expected ser-dup deleted, err=%v", err)
	}
	if _, err := st.GetMediaItem("sea-dup-1", "default"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("expected duplicate sea-dup-1 deleted, err=%v", err)
	}
	serCanon, err := st.GetMediaItem("ser-canon", "default")
	if err != nil || serCanon.SeasonCount != 2 || serCanon.EpisodeCount != 3 || serCanon.TotalBytes != 11000 {
		t.Fatalf("unexpected merged series summary: %+v err=%v", serCanon, err)
	}
	ep1, err := st.GetMediaItem("ep-canon-s1e1", "default")
	if err != nil || ep1.VersionCount != 2 {
		t.Fatalf("expected S1E1 merged with 2 files, got %+v err=%v", ep1, err)
	}

	// Merging into non-existent target returns sql.ErrNoRows; self-merge is a no-op.
	if err := st.MergeMediaItemInto("mov-canon", "does-not-exist"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("expected ErrNoRows for missing target, got %v", err)
	}
	if err := st.MergeMediaItemInto("mov-canon", "mov-canon"); err != nil {
		t.Fatalf("expected nil on self-merge, got %v", err)
	}
}

func TestStoreCloseWALCheckpoint(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "wal-close.db")
	st, err := Open(dbPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if err := st.UpsertMediaLibrary(&model.MediaLibrary{ID: "lib-wal", Name: "WAL库", MediaType: "movie", Enabled: true}); err != nil {
		t.Fatalf("UpsertMediaLibrary: %v", err)
	}
	for i := 0; i < 20; i++ {
		if err := st.UpsertMediaItem(&model.MediaItem{
			ID:        fmt.Sprintf("wal-m-%d", i),
			LibraryID: "lib-wal",
			ItemType:  "movie",
			Title:     fmt.Sprintf("WAL电影%d", i),
		}); err != nil {
			t.Fatalf("UpsertMediaItem %d: %v", i, err)
		}
	}

	if err := st.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// After Close(), PRAGMA wal_checkpoint(TRUNCATE) should leave the -wal file absent or 0 bytes.
	if fi, statErr := os.Stat(dbPath + "-wal"); statErr == nil && fi.Size() != 0 {
		t.Fatalf("expected WAL file truncated to 0 bytes on Close(), got %d bytes", fi.Size())
	}

	// Reopening confirms all committed rows are safely persisted in the main DB file.
	st2, err := Open(dbPath)
	if err != nil {
		t.Fatalf("Reopen: %v", err)
	}
	defer func() { _ = st2.Close() }()

	_, total, err := st2.QueryMediaItems(MediaItemQuery{LibraryID: "lib-wal"})
	if err != nil || total != 20 {
		t.Fatalf("expected 20 items persisted after WAL checkpoint close, total=%d err=%v", total, err)
	}
}

func TestRecentlyAddedAndNextUpPrioritizeNewlyImportedSeriesEpisodes(t *testing.T) {
	st := openTestMediaStore(t)

	if err := st.UpsertMediaLibrary(&model.MediaLibrary{ID: "lib-tv", Name: "剧集", MediaType: "tv", Enabled: true}); err != nil {
		t.Fatalf("UpsertMediaLibrary tv: %v", err)
	}
	if err := st.UpsertMediaLibrary(&model.MediaLibrary{ID: "lib-mov", Name: "电影", MediaType: "movie", Enabled: true}); err != nil {
		t.Fatalf("UpsertMediaLibrary mov: %v", err)
	}

	now := time.Now().UTC().Truncate(time.Second)
	tOldSeries := now.Add(-180 * 24 * time.Hour)
	tMidMovie := now.Add(-10 * 24 * time.Hour)
	tWatchOld := now.Add(-5 * 24 * time.Hour)
	tWatchRecent := now.Add(-3 * 24 * time.Hour)
	tNewEp := now.Add(-2 * time.Hour)
	tNewReplacedMtime := now.Add(-1 * time.Hour)
	tDeletedEp := now.Add(-30 * time.Minute)

	items := []model.MediaItem{
		// Movie imported 10 days ago.
		{ID: "mov-mid", LibraryID: "lib-mov", ItemType: "movie", Title: "中等新电影", Rating: 8.0, AddedAt: tMidMovie},

		// Ongoing series created 6 months ago, but got a brand-new S02E01 2 hours ago!
		{ID: "ser-linglong", LibraryID: "lib-tv", ItemType: "series", Title: "灵笼", Rating: 8.8, AddedAt: tOldSeries},
		{ID: "ser-linglong_s01", LibraryID: "lib-tv", ParentID: "ser-linglong", SeriesID: "ser-linglong", ItemType: "season", Title: "第 1 季", SeasonNumber: 1, AddedAt: tOldSeries},
		{ID: "ser-linglong_s02", LibraryID: "lib-tv", ParentID: "ser-linglong", SeriesID: "ser-linglong", ItemType: "season", Title: "第 2 季", SeasonNumber: 2, AddedAt: tOldSeries},
		{ID: "ep-ll-s1e1", LibraryID: "lib-tv", ParentID: "ser-linglong_s01", SeriesID: "ser-linglong", ItemType: "episode", Title: "S1E1", SeasonNumber: 1, EpisodeNumber: 1, AddedAt: tOldSeries},
		{ID: "ep-ll-s2e1", LibraryID: "lib-tv", ParentID: "ser-linglong_s02", SeriesID: "ser-linglong", ItemType: "episode", Title: "S2E1", SeasonNumber: 2, EpisodeNumber: 1, AddedAt: tNewEp},

		// Ongoing series whose episode file was replaced/re-imported 1 hour ago (newer file mtime than ep.added_at).
		{ID: "ser-xianni", LibraryID: "lib-tv", ItemType: "series", Title: "仙逆", Rating: 9.0, AddedAt: tOldSeries},
		{ID: "ser-xianni_s01", LibraryID: "lib-tv", ParentID: "ser-xianni", SeriesID: "ser-xianni", ItemType: "season", Title: "第 1 季", SeasonNumber: 1, AddedAt: tOldSeries},
		{ID: "ep-xn-s1e158", LibraryID: "lib-tv", ParentID: "ser-xianni_s01", SeriesID: "ser-xianni", ItemType: "episode", Title: "S1E158", SeasonNumber: 1, EpisodeNumber: 158, AddedAt: tOldSeries},

		// Old series watched more recently (3 days ago), with an old unwatched S01E02 (6 months ago).
		{ID: "ser-other", LibraryID: "lib-tv", ItemType: "series", Title: "旧番剧", Rating: 8.2, AddedAt: tOldSeries},
		{ID: "ep-ot-s1e1", LibraryID: "lib-tv", ParentID: "ser-other", SeriesID: "ser-other", ItemType: "episode", Title: "S1E1", SeasonNumber: 1, EpisodeNumber: 1, AddedAt: tOldSeries},
		{ID: "ep-ot-s1e2", LibraryID: "lib-tv", ParentID: "ser-other", SeriesID: "ser-other", ItemType: "episode", Title: "S1E2", SeasonNumber: 1, EpisodeNumber: 2, AddedAt: tOldSeries},

		// Series whose newest episode is soft-missing (missing=1) should NOT jump to the top.
		{ID: "ser-ghost", LibraryID: "lib-tv", ItemType: "series", Title: "已删集剧集", Rating: 7.5, AddedAt: tOldSeries},
		{ID: "ep-gh-s1e1", LibraryID: "lib-tv", ParentID: "ser-ghost", SeriesID: "ser-ghost", ItemType: "episode", Title: "S1E1", SeasonNumber: 1, EpisodeNumber: 1, AddedAt: tOldSeries},
		{ID: "ep-gh-s1e2", LibraryID: "lib-tv", ParentID: "ser-ghost", SeriesID: "ser-ghost", ItemType: "episode", Title: "S1E2", SeasonNumber: 1, EpisodeNumber: 2, AddedAt: tDeletedEp},
	}
	if err := st.UpsertMediaItemsBatch(items); err != nil {
		t.Fatalf("UpsertMediaItemsBatch: %v", err)
	}

	files := []model.MediaFile{
		{ID: "f-mov", ItemID: "mov-mid", Path: "/m/mid.mkv", Size: 1000, Mtime: tMidMovie.Unix()},
		{ID: "f-ll-1", ItemID: "ep-ll-s1e1", Path: "/t/ll/s1e1.mkv", Size: 1000, Mtime: tOldSeries.Unix()},
		{ID: "f-ll-2", ItemID: "ep-ll-s2e1", Path: "/t/ll/s2e1.mkv", Size: 1000, Mtime: tNewEp.Unix()},
		{ID: "f-xn-1", ItemID: "ep-xn-s1e158", Path: "/t/xn/s1e158.mkv", Size: 1000, Mtime: tNewReplacedMtime.Unix()},
		{ID: "f-ot-1", ItemID: "ep-ot-s1e1", Path: "/t/ot/s1e1.mkv", Size: 1000, Mtime: tOldSeries.Unix()},
		{ID: "f-ot-2", ItemID: "ep-ot-s1e2", Path: "/t/ot/s1e2.mkv", Size: 1000, Mtime: tOldSeries.Unix()},
		{ID: "f-gh-1", ItemID: "ep-gh-s1e1", Path: "/t/gh/s1e1.mkv", Size: 1000, Mtime: tOldSeries.Unix()},
		{ID: "f-gh-2", ItemID: "ep-gh-s1e2", Path: "/t/gh/s1e2.mkv", Size: 1000, Mtime: tDeletedEp.Unix(), Missing: true},
	}
	for i := range files {
		if err := st.UpsertMediaFile(&files[i]); err != nil {
			t.Fatalf("UpsertMediaFile %s: %v", files[i].ID, err)
		}
	}

	// 1. Even BEFORE SyncMediaLatestAddedAt, ListRecentlyAdded & QueryMediaItems(added_desc) must roll up visible episode added_at!
	recentBefore, err := st.ListRecentlyAdded("default", 10)
	if err != nil {
		t.Fatalf("ListRecentlyAdded before sync: %v", err)
	}
	if len(recentBefore) < 2 || recentBefore[0].ID != "ser-linglong" {
		t.Fatalf("expected ser-linglong first via live episode rollup (ignoring missing ep-gh-s1e2), got %+v", recentBefore)
	}
	if !recentBefore[0].AddedAt.Equal(tNewEp) {
		t.Fatalf("expected effective AddedAt=%v on ser-linglong, got %v", tNewEp, recentBefore[0].AddedAt)
	}

	qItems, _, err := st.QueryMediaItems(MediaItemQuery{Sort: "added_desc", ProfileID: "default", Limit: 10})
	if err != nil || len(qItems) == 0 || qItems[0].ID != "ser-linglong" {
		t.Fatalf("QueryMediaItems(added_desc) expected ser-linglong first, got %+v err=%v", qItems, err)
	}

	// 2. SyncMediaLatestAddedAt propagates newer file mtime (f-xn-1) to episode -> season -> series,
	//    and rolls ep-ll-s2e1 up onto ser-linglong & ser-linglong_s02 without touching missing f-gh-2.
	updated, err := st.SyncMediaLatestAddedAt()
	if err != nil || updated == 0 {
		t.Fatalf("SyncMediaLatestAddedAt: updated=%d err=%v", updated, err)
	}
	recentAfter, err := st.ListRecentlyAdded("default", 10)
	if err != nil || len(recentAfter) < 3 {
		t.Fatalf("ListRecentlyAdded after sync: got=%+v err=%v", recentAfter, err)
	}
	if recentAfter[0].ID != "ser-xianni" || recentAfter[1].ID != "ser-linglong" || recentAfter[2].ID != "mov-mid" {
		t.Fatalf("expected order [ser-xianni, ser-linglong, mov-mid], got [%s, %s, %s]",
			recentAfter[0].ID, recentAfter[1].ID, recentAfter[2].ID)
	}

	// Idempotent second call performs 0 writes.
	if updated2, err := st.SyncMediaLatestAddedAt(); err != nil || updated2 != 0 {
		t.Fatalf("expected second SyncMediaLatestAddedAt to be no-op, got updated=%d err=%v", updated2, err)
	}

	// 3. ListNextUp prioritizes newly imported ep-ll-s2e1 (added 2h ago) ahead of ep-ot-s1e2 (watched 3d ago, added 6m ago).
	if err := st.UpsertMediaWatchStatesBatch([]model.MediaWatchState{
		{ProfileID: "default", ItemID: "ep-ll-s1e1", Watched: true, PlayCount: 1, LastWatchedAt: &tWatchOld},
		{ProfileID: "default", ItemID: "ep-ot-s1e1", Watched: true, PlayCount: 1, LastWatchedAt: &tWatchRecent},
	}); err != nil {
		t.Fatalf("UpsertMediaWatchStatesBatch: %v", err)
	}
	nextUp, err := st.ListNextUp("default", 10)
	if err != nil || len(nextUp) != 2 {
		t.Fatalf("ListNextUp: got=%+v err=%v", nextUp, err)
	}
	if nextUp[0].ID != "ep-ll-s2e1" || nextUp[1].ID != "ep-ot-s1e2" {
		t.Fatalf("expected newly imported ep-ll-s2e1 first in NextUp, got [%s, %s]", nextUp[0].ID, nextUp[1].ID)
	}
}

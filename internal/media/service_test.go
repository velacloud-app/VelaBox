package media

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"velabox/internal/ai"
	"velabox/internal/config"
	"velabox/internal/model"
	"velabox/internal/storage"
	"velabox/internal/store"
	"velabox/internal/transcode"
)

// Compile-time check: *Service satisfies storage.MediaEvictor.
var _ storage.MediaEvictor = (*Service)(nil)

type testMediaEnv struct {
	rootDir   string
	dataDir   string
	movieDir  string
	tvDir     string
	animeDir  string
	eduDir    string
	unknown   string
	cfgMgr    *config.Manager
	st        *store.Store
	tmMgr     *transcode.Manager
	tmdb      *ai.TMDBClient
	svc       *Service
}

func newTestMediaEnv(t *testing.T, tmdbServer *httptest.Server) *testMediaEnv {
	t.Helper()
	root := t.TempDir()
	dataDir := filepath.Join(root, "data")
	movieDir := filepath.Join(root, "media", "movies")
	tvDir := filepath.Join(root, "media", "tv")
	animeDir := filepath.Join(root, "media", "anime")
	eduDir := filepath.Join(root, "media", "education")
	unknownDir := filepath.Join(root, "media", "unknown")

	for _, d := range []string{dataDir, movieDir, tvDir, animeDir, eduDir, unknownDir} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatalf("mkdir %s: %v", d, err)
		}
	}

	cfgPath := filepath.Join(dataDir, "velabox.yaml")
	cfgMgr, err := config.NewManager(cfgPath)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	if _, err := cfgMgr.Modify(func(c *config.Config) error {
		c.Server.DataDir = dataDir
		c.Organizer.MoviePath = movieDir
		c.Organizer.TVPath = tvDir
		c.Organizer.AnimePath = animeDir
		c.Organizer.EducationPath = eduDir
		c.Organizer.UnknownPath = unknownDir
		c.Media.Enabled = true
		c.Media.WriteNFO = true
		c.Media.WebDAVEnabled = true
		c.Media.WatchedThresholdPct = 90
		if tmdbServer != nil {
			c.TMDB.APIKey = "test-tmdb-key"
			c.TMDB.Domain = tmdbServer.URL
			c.TMDB.Language = "zh-CN"
		} else {
			c.TMDB.APIKey = ""
		}
		return nil
	}); err != nil {
		t.Fatalf("cfgMgr.Modify: %v", err)
	}

	st, err := store.Open(filepath.Join(dataDir, "velabox.db"))
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}

	var tmdbClient *ai.TMDBClient
	if tmdbServer != nil {
		tmdbClient = ai.NewTMDBClient(cfgMgr, tmdbServer.Client())
		tmdbClient.SetStore(st)
	}

	tmMgr := transcode.NewManager(cfgMgr)
	svc := NewService(cfgMgr, st, tmdbClient, tmMgr)

	t.Cleanup(func() {
		_ = svc.Close()
		_ = st.Close()
	})

	return &testMediaEnv{
		rootDir:  root,
		dataDir:  dataDir,
		movieDir: movieDir,
		tvDir:    tvDir,
		animeDir: animeDir,
		eduDir:   eduDir,
		unknown:  unknownDir,
		cfgMgr:   cfgMgr,
		st:       st,
		tmMgr:    tmMgr,
		tmdb:     tmdbClient,
		svc:      svc,
	}
}

func writeSyntheticMP4(t *testing.T, path string, width, height int, durationSec uint32, padBytes int) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", path, err)
	}
	ftyp := makeMP4Box("ftyp", []byte("isom\x00\x00\x02\x00isommp41"))
	mdatPayload := make([]byte, max(64, padBytes))
	for i := range mdatPayload {
		mdatPayload[i] = byte(i % 251)
	}
	mdat := makeMP4Box("mdat", mdatPayload)

	videoTrack := makeMP4Box("trak", concatBytes(
		makeMP4TKHDv0(width, height),
		makeMP4Box("mdia", concatBytes(
			makeMP4MDHDv0(1000, durationSec*1000, "eng"),
			makeMP4HDLR("vide", "Main Video"),
			makeMP4Box("minf", makeMP4Box("stbl", makeMP4STSDVideo("avc1", width, height, nil))),
		)),
	))
	audioTrack := makeMP4Box("trak", concatBytes(
		makeMP4TKHDv0(0, 0),
		makeMP4Box("mdia", concatBytes(
			makeMP4MDHDv0(48000, durationSec*48000, "eng"),
			makeMP4HDLR("soun", "Stereo AAC"),
			makeMP4Box("minf", makeMP4Box("stbl", makeMP4STSDAudio("mp4a", 2))),
		)),
	))
	moov := makeMP4Box("moov", concatBytes(
		makeMP4MVHDv0(1000, durationSec*1000),
		videoTrack,
		audioTrack,
	))

	data := concatBytes(ftyp, mdat, moov)
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatalf("write mp4 %s: %v", path, err)
	}
}

func writeSyntheticMKVWithChapters(t *testing.T, path string, width, height int, durationMS float64, padBytes int) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", path, err)
	}
	ebmlHdr := makeEBMLElem(ebmlIDHeader, makeEBMLString(ebmlIDDocType, "matroska"))
	info := makeEBMLElem(mkvIDInfo, concatBytes(
		makeEBMLUint(mkvIDTimestampScale, 1_000_000),
		makeEBMLFloat64(mkvIDDuration, durationMS),
	))
	videoTrack := makeEBMLElem(mkvIDTrackEntry, concatBytes(
		makeEBMLUint(mkvIDTrackNumber, 1),
		makeEBMLUint(mkvIDTrackType, 1),
		makeEBMLString(mkvIDCodecID, "V_MPEGH/ISO/HEVC"),
		makeEBMLString(mkvIDLanguage, "eng"),
		makeEBMLUint(mkvIDFlagDefault, 1),
		makeEBMLElem(mkvIDVideo, concatBytes(
			makeEBMLUint(mkvIDPixelWidth, uint64(width)),
			makeEBMLUint(mkvIDPixelHeight, uint64(height)),
			makeEBMLElem(mkvIDColour, makeEBMLUint(mkvIDTransferChar, 16)), // HDR10
		)),
	))
	audioTrack := makeEBMLElem(mkvIDTrackEntry, concatBytes(
		makeEBMLUint(mkvIDTrackNumber, 2),
		makeEBMLUint(mkvIDTrackType, 2),
		makeEBMLString(mkvIDCodecID, "A_TRUEHD"),
		makeEBMLString(mkvIDLanguage, "eng"),
		makeEBMLUint(mkvIDFlagDefault, 1),
		makeEBMLElem(mkvIDAudio, makeEBMLUint(mkvIDChannels, 8)),
	))
	tracks := makeEBMLElem(mkvIDTracks, concatBytes(videoTrack, audioTrack))
	chapters := makeEBMLElem(mkvIDChapters, makeEBMLElem(mkvIDEditionEntry, concatBytes(
		makeEBMLElem(mkvIDChapterAtom, concatBytes(
			makeEBMLUint(mkvIDChapterTimeStart, 0),
			makeEBMLUint(mkvIDChapterTimeEnd, 90_000_000_000),
			makeEBMLElem(mkvIDChapterDisplay, makeEBMLString(mkvIDChapString, "Opening")),
		)),
		makeEBMLElem(mkvIDChapterAtom, concatBytes(
			makeEBMLUint(mkvIDChapterTimeStart, 90_000_000_000),
			makeEBMLUint(mkvIDChapterTimeEnd, 1_350_000_000_000),
			makeEBMLElem(mkvIDChapterDisplay, makeEBMLString(mkvIDChapString, "Main Feature")),
		)),
		makeEBMLElem(mkvIDChapterAtom, concatBytes(
			makeEBMLUint(mkvIDChapterTimeStart, 1_350_000_000_000),
			makeEBMLElem(mkvIDChapterDisplay, makeEBMLString(mkvIDChapString, "End Credits")),
		)),
	)))
	cluster := makeEBMLElem(mkvIDCluster, make([]byte, max(64, padBytes)))
	segment := makeEBMLElem(mkvIDSegment, concatBytes(info, tracks, chapters, cluster))
	data := concatBytes(ebmlHdr, segment)
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatalf("write mkv %s: %v", path, err)
	}
}

func writeFakeJPEG(t *testing.T, path string, tag byte) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", path, err)
	}
	// Minimal JPEG header + payload bytes so DetectContentType recognizes image/jpeg.
	data := []byte{0xFF, 0xD8, 0xFF, 0xE0, 0x00, 0x10, 'J', 'F', 'I', 'F', 0x00, 0x01, 0x01, 0x00, 0x00, 0x01, 0x00, 0x01, 0x00, 0x00, tag, 0xFF, 0xD9}
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatalf("write jpg %s: %v", path, err)
	}
}

func TestIndexOrganizedFile_MultiVersionMovieAndSeriesEpisodes(t *testing.T) {
	env := newTestMediaEnv(t, nil)
	ctx := context.Background()

	// 1. Multi-version Movie: 4K HDR10 MKV (with chapters + sidecar SRT) + 1080p MP4.
	duneDir := filepath.Join(env.movieDir, "外语电影", "Dune Part Two (2024)")
	dune4K := filepath.Join(duneDir, "Dune Part Two (2024) - 4K HDR REMUX.mkv")
	dune1080 := filepath.Join(duneDir, "Dune Part Two (2024) - 1080p WEB-DL.mp4")
	duneSub := filepath.Join(duneDir, "Dune Part Two (2024) - 4K HDR REMUX.chs.default.srt")

	writeSyntheticMKVWithChapters(t, dune4K, 3840, 2160, 1440000.0, 4096)
	writeSyntheticMP4(t, dune1080, 1920, 1080, 1440, 1024)
	if err := os.WriteFile(duneSub, []byte("1\n00:00:01,000 --> 00:00:04,000\n你好，厄拉科斯！\n"), 0o644); err != nil {
		t.Fatalf("write srt: %v", err)
	}
	writeFakeJPEG(t, filepath.Join(duneDir, "poster.jpg"), 0x01)
	writeFakeJPEG(t, filepath.Join(duneDir, "fanart.jpg"), 0x02)

	rec1 := model.OrganizeRecord{
		TargetPath: dune4K,
		MediaType:  model.MediaTypeMovie,
		Title:      "沙丘2",
		Year:       "2024",
		TMDBID:     "693134",
	}
	analysis1 := model.AIAnalysisResult{
		IsMedia:      true,
		MediaType:    model.MediaTypeMovie,
		Title:        "沙丘2",
		EnglishTitle: "Dune: Part Two",
		Year:         "2024",
		TMDBID:       "693134",
	}
	if err := env.svc.IndexOrganizedFile(ctx, rec1, analysis1); err != nil {
		t.Fatalf("IndexOrganizedFile dune4K: %v", err)
	}

	rec2 := model.OrganizeRecord{
		TargetPath: dune1080,
		MediaType:  model.MediaTypeMovie,
		Title:      "沙丘2",
		Year:       "2024",
		TMDBID:     "693134",
	}
	if err := env.svc.IndexOrganizedFile(ctx, rec2, analysis1); err != nil {
		t.Fatalf("IndexOrganizedFile dune1080: %v", err)
	}

	// Verify ONE canonical Movie with TWO MediaFiles, subtitles, local artwork, and chapter markers.
	movies, total, err := env.svc.QueryItems(store.MediaItemQuery{ItemType: "movie"})
	if err != nil {
		t.Fatalf("QueryItems movie: %v", err)
	}
	if total != 1 || len(movies) != 1 {
		t.Fatalf("expected 1 canonical movie, got total=%d len=%d", total, len(movies))
	}
	fullMovie, err := env.st.GetMediaItem(movies[0].ID, "default")
	if err != nil {
		t.Fatalf("GetMediaItem movie: %v", err)
	}
	if fullMovie.VersionCount != 2 || len(fullMovie.Files) != 2 {
		t.Fatalf("expected 2 multi-version files, got count=%d len=%d", fullMovie.VersionCount, len(fullMovie.Files))
	}
	if fullMovie.Files[0].Width != 3840 || fullMovie.Files[0].HDRType != "HDR10" {
		t.Fatalf("expected primary file 4K HDR10, got %+v", fullMovie.Files[0])
	}
	if fullMovie.Files[1].Width != 1920 || fullMovie.Files[1].VideoCodec != "h264" {
		t.Fatalf("expected secondary file 1080p h264, got %+v", fullMovie.Files[1])
	}
	if len(fullMovie.Subtitles) != 1 || fullMovie.Subtitles[0].Language != "zh-Hans" || !fullMovie.Subtitles[0].IsDefault {
		t.Fatalf("unexpected movie subtitles: %+v", fullMovie.Subtitles)
	}
	if len(fullMovie.Markers) != 2 {
		t.Fatalf("expected 2 chapter markers (intro+credits), got %+v", fullMovie.Markers)
	}
	if fullMovie.PosterPath == "" || fullMovie.BackdropPath == "" {
		t.Fatalf("expected local poster & backdrop discovered, got poster=%q backdrop=%q", fullMovie.PosterPath, fullMovie.BackdropPath)
	}

	// 2. TV Series Episodes: S01E01 & S01E02.
	showDir := filepath.Join(env.tvDir, "欧美剧", "Shogun (2024)")
	s1Dir := filepath.Join(showDir, "Season 1")
	ep1Path := filepath.Join(s1Dir, "Shogun - S01E01.mp4")
	ep2Path := filepath.Join(s1Dir, "Shogun - S01E02.mp4")
	writeSyntheticMP4(t, ep1Path, 1920, 1080, 3600, 512)
	writeSyntheticMP4(t, ep2Path, 1920, 1080, 3550, 512)
	writeFakeJPEG(t, filepath.Join(showDir, "poster.jpg"), 0x03)

	for epNum, p := range map[int]string{1: ep1Path, 2: ep2Path} {
		err := env.svc.IndexOrganizedFile(ctx, model.OrganizeRecord{
			TargetPath: p,
			MediaType:  model.MediaTypeTV,
			Title:      "幕府将军",
			Year:       "2024",
			TMDBID:     "126308",
			Season:     1,
			Episode:    epNum,
		}, model.AIAnalysisResult{
			IsMedia:      true,
			MediaType:    model.MediaTypeTV,
			Title:        "幕府将军",
			EnglishTitle: "Shōgun",
			Year:         "2024",
			TMDBID:       "126308",
			Season:       1,
			Episode:      epNum,
		})
		if err != nil {
			t.Fatalf("IndexOrganizedFile ep %d: %v", epNum, err)
		}
	}

	seriesList, serTotal, err := env.svc.QueryItems(store.MediaItemQuery{ItemType: "series"})
	if err != nil || serTotal != 1 {
		t.Fatalf("QueryItems series: total=%d err=%v", serTotal, err)
	}
	if seriesList[0].EpisodeCount != 2 || seriesList[0].SeasonCount != 1 {
		t.Fatalf("expected 1 season & 2 episodes, got seasons=%d episodes=%d", seriesList[0].SeasonCount, seriesList[0].EpisodeCount)
	}

	// Verify HMAC token secret persisted in kv_cache across Service restarts.
	tok := env.svc.SignStreamToken(fullMovie.Files[0].ID, "default")
	svc2 := NewService(env.cfgMgr, env.st, nil, nil)
	defer svc2.Close()
	if profID, ok := svc2.VerifyStreamToken(tok, fullMovie.Files[0].ID); !ok || profID != "default" {
		t.Fatalf("expected persisted HMAC secret to verify token across restart, got ok=%v prof=%q", ok, profID)
	}
}

func TestScanAll_IncrementalSkipNewAndPruneDeleted(t *testing.T) {
	env := newTestMediaEnv(t, nil)
	env.svc.missingGraceWindow = 0 // test immediate deletion pruning here; 48h grace tested separately
	ctx := context.Background()

	// Seed multi-version movie using generic name ("Movie (2024) - 4K.mkv" & "Movie (2024) - 1080p.mp4"),
	// a TV series with 2 episodes, an education video, plus hidden/quarantine/unknown junk that MUST be skipped.
	mvDir := filepath.Join(env.movieDir, "Movie (2024)")
	mv4K := filepath.Join(mvDir, "Movie (2024) - 4K.mkv")
	mv1080 := filepath.Join(mvDir, "Movie (2024) - 1080p.mp4")
	writeSyntheticMKVWithChapters(t, mv4K, 3840, 2160, 600000, 1024)
	writeSyntheticMP4(t, mv1080, 1920, 1080, 600, 512)

	ep1 := filepath.Join(env.tvDir, "Andor (2022)", "Season 1", "Andor - S01E01.mp4")
	ep2 := filepath.Join(env.tvDir, "Andor (2022)", "Season 1", "Andor - S01E02.mp4")
	writeSyntheticMP4(t, ep1, 1920, 1080, 2400, 512)
	writeSyntheticMP4(t, ep2, 1920, 1080, 2500, 512)

	eduFile := filepath.Join(env.eduDir, "Go 实战", "01 并发编程.mp4")
	writeSyntheticMP4(t, eduFile, 1280, 720, 900, 256)

	// Junk that must be ignored:
	writeSyntheticMP4(t, filepath.Join(env.movieDir, ".hidden", "Hidden (2024).mp4"), 1920, 1080, 100, 128)
	writeSyntheticMP4(t, filepath.Join(env.movieDir, ".ai-organize-quarantine", "Quarantined (2024).mp4"), 1920, 1080, 100, 128)
	writeSyntheticMP4(t, filepath.Join(env.unknown, "Unknown (2024).mp4"), 1920, 1080, 100, 128)
	if err := os.WriteFile(filepath.Join(mvDir, "readme.txt"), []byte("ignore me"), 0o644); err != nil {
		t.Fatalf("write txt: %v", err)
	}

	// Scan 1: initial discovery (5 valid video files: 2 movie versions -> 1 movie, 2 episodes -> 1 series, 1 edu video).
	st1, err := env.svc.ScanAll(ctx, false)
	if err != nil {
		t.Fatalf("ScanAll #1: %v", err)
	}
	if st1.Running || st1.Phase != "done" || st1.ScannedFiles != 5 {
		t.Fatalf("unexpected ScanAll #1 status: %+v", st1)
	}
	if st1.AddedItems != 4 { // 1 movie + 2 episodes + 1 video
		t.Fatalf("expected 4 new leaf items (1 movie + 2 eps + 1 video), got added=%d updated=%d", st1.AddedItems, st1.UpdatedItems)
	}
	stats, err := env.st.GetMediaStats("default")
	if err != nil {
		t.Fatalf("GetMediaStats: %v", err)
	}
	if stats.MovieCount != 1 || stats.SeriesCount != 1 || stats.EpisodeCount != 2 || stats.VideoCount != 1 || stats.FileCount != 5 {
		t.Fatalf("unexpected stats after scan #1: %+v", stats)
	}

	// Scan 2: unchanged files MUST be skipped cleanly (0 added, 0 updated, 0 missing).
	st2, err := env.svc.ScanAll(ctx, false)
	if err != nil {
		t.Fatalf("ScanAll #2: %v", err)
	}
	if st2.ScannedFiles != 5 || st2.AddedItems != 0 || st2.UpdatedItems != 0 || st2.MissingFiles != 0 {
		t.Fatalf("expected incremental skip on unchanged scan #2, got %+v", st2)
	}

	// Scan 3: add one new movie and remove one existing movie (both versions) -> detect new & prune deleted!
	newMovie := filepath.Join(env.movieDir, "Inception (2010)", "Inception (2010) - 1080p.mp4")
	writeSyntheticMP4(t, newMovie, 1920, 1080, 8880, 512)
	if err := os.Remove(mv4K); err != nil {
		t.Fatalf("remove mv4K: %v", err)
	}
	if err := os.Remove(mv1080); err != nil {
		t.Fatalf("remove mv1080: %v", err)
	}

	st3, err := env.svc.ScanAll(ctx, false)
	if err != nil {
		t.Fatalf("ScanAll #3: %v", err)
	}
	if st3.ScannedFiles != 4 || st3.AddedItems != 1 || st3.MissingFiles != 2 {
		t.Fatalf("unexpected ScanAll #3 status: %+v", st3)
	}

	movies, total, err := env.svc.QueryItems(store.MediaItemQuery{ItemType: "movie"})
	if err != nil {
		t.Fatalf("QueryItems after prune: %v", err)
	}
	if total != 1 || movies[0].Title != "Inception" {
		t.Fatalf("expected only Inception to remain, got total=%d movies=%+v", total, movies)
	}
}

func TestHydrateItem_TMDBMovieAndSeriesNFO(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/3/search/movie":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"results": []map[string]any{{
					"id":             27205,
					"title":          "盗梦空间",
					"original_title": "Inception",
					"release_date":   "2010-07-16",
					"poster_path":    "/inception_poster.jpg",
					"overview":       "梦境盗窃行动",
					"popularity":     99.5,
				}},
			})
		case r.URL.Path == "/3/movie/27205":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":             27205,
				"imdb_id":        "tt1375666",
				"title":          "盗梦空间",
				"original_title": "Inception",
				"release_date":   "2010-07-16",
				"runtime":        148,
				"poster_path":    "/inception_poster.jpg",
				"backdrop_path":  "/inception_bg.jpg",
				"overview":       "造梦师科布潜入他人潜意识窃取机密。",
				"tagline":        "你的意识就是犯罪现场",
				"vote_average":   8.8,
				"status":         "Released",
				"genres":         []map[string]any{{"id": 878, "name": "科幻"}, {"id": 28, "name": "动作"}},
				"credits": map[string]any{
					"cast": []map[string]any{{"name": "Leonardo DiCaprio", "character": "Cobb", "profile_path": "/leo.jpg"}},
				},
			})
		case r.URL.Path == "/3/tv/126308":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":             126308,
				"name":           "幕府将军",
				"original_name":  "Shōgun",
				"first_air_date": "2024-02-27",
				"poster_path":    "/shogun_poster.jpg",
				"backdrop_path":  "/shogun_bg.jpg",
				"overview":       "1600年日本战国史诗。",
				"vote_average":   8.7,
				"status":         "Returning Series",
				"genres":         []map[string]any{{"id": 18, "name": "剧情"}},
				"seasons":        []map[string]any{{"season_number": 1, "name": "第一季", "episode_count": 10, "air_date": "2024-02-27", "poster_path": "/s1.jpg"}},
			})
		case r.URL.Path == "/3/tv/126308/season/1":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"episodes": []map[string]any{
					{"season_number": 1, "episode_number": 1, "name": "按针", "overview": "首集剧情", "air_date": "2024-02-27", "still_path": "/ep1_still.jpg", "vote_average": 8.6},
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	env := newTestMediaEnv(t, srv)
	ctx := context.Background()

	movPath := filepath.Join(env.movieDir, "Inception (2010)", "Inception (2010).mp4")
	writeSyntheticMP4(t, movPath, 1920, 1080, 8880, 256)

	epPath := filepath.Join(env.tvDir, "Shogun (2024)", "Season 1", "Shogun - S01E01.mp4")
	writeSyntheticMP4(t, epPath, 1920, 1080, 3600, 256)
	// Seed tvshow.nfo with TMDB ID so ScanAll picks up TMDBID immediately.
	if err := WriteTVShowNFO(filepath.Join(env.tvDir, "Shogun (2024)", "tvshow.nfo"), NFOMetadata{
		Title:  "幕府将军",
		Year:   "2024",
		TMDBID: "126308",
	}); err != nil {
		t.Fatalf("WriteTVShowNFO: %v", err)
	}

	if _, err := env.svc.ScanAll(ctx, false); err != nil {
		t.Fatalf("ScanAll: %v", err)
	}

	// Hydrate Movie by SearchAndVerify -> GetMovieDetails + write Kodi NFO.
	movies, _, _ := env.svc.QueryItems(store.MediaItemQuery{ItemType: "movie"})
	if len(movies) != 1 {
		t.Fatalf("expected 1 movie, got %d", len(movies))
	}
	hydratedMovie, err := env.svc.HydrateItem(ctx, movies[0].ID)
	if err != nil {
		t.Fatalf("HydrateItem movie: %v", err)
	}
	if hydratedMovie.TMDBID != "27205" || hydratedMovie.IMDBID != "tt1375666" || hydratedMovie.Rating != 8.8 || hydratedMovie.PosterPath != "tmdb:/inception_poster.jpg" {
		t.Fatalf("unexpected hydrated movie: %+v", hydratedMovie)
	}
	nfoPath := strings.TrimSuffix(movPath, ".mp4") + ".nfo"
	nfo, err := ReadNFOFile(nfoPath)
	if err != nil {
		t.Fatalf("expected movie NFO written at %s: %v", nfoPath, err)
	}
	if nfo.TMDBID != "27205" || nfo.IMDBID != "tt1375666" || len(nfo.Cast) != 1 {
		t.Fatalf("unexpected written movie NFO: %+v", nfo)
	}

	// Hydrate Series -> GetTVDetails + GetTVSeasonEpisodes + write Episode NFO.
	series, _, _ := env.svc.QueryItems(store.MediaItemQuery{ItemType: "series"})
	if len(series) != 1 {
		t.Fatalf("expected 1 series, got %d", len(series))
	}
	hydratedSeries, err := env.svc.HydrateItem(ctx, series[0].ID)
	if err != nil {
		t.Fatalf("HydrateItem series: %v", err)
	}
	if hydratedSeries.Rating != 8.7 || hydratedSeries.Overview == "" {
		t.Fatalf("unexpected hydrated series: %+v", hydratedSeries)
	}
	eps, err := env.st.ListSeriesEpisodes(hydratedSeries.ID, "default")
	if err != nil || len(eps) != 1 {
		t.Fatalf("ListSeriesEpisodes: len=%d err=%v", len(eps), err)
	}
	if eps[0].Title != "按针" || eps[0].StillPath != "tmdb:/ep1_still.jpg" {
		t.Fatalf("expected hydrated episode title/still, got %+v", eps[0])
	}
	epNFO, err := ReadNFOFile(strings.TrimSuffix(epPath, ".mp4") + ".nfo")
	if err != nil || epNFO.Title != "按针" {
		t.Fatalf("expected episode NFO written, got %+v err=%v", epNFO, err)
	}
}

func TestGetHub_Detail_SmartCollections_AndProfiles(t *testing.T) {
	env := newTestMediaEnv(t, nil)
	ctx := context.Background()

	// Seed 2 movies (one 4K rating 8.9 with backdrop, one 1080p rating 7.2) + 1 TV series (E01 + E02).
	m1Dir := filepath.Join(env.movieDir, "Interstellar (2014)")
	m1Path := filepath.Join(m1Dir, "Interstellar (2014) - 4K.mkv")
	writeSyntheticMKVWithChapters(t, m1Path, 3840, 2160, 10140000, 8192)
	writeFakeJPEG(t, filepath.Join(m1Dir, "poster.jpg"), 0x11)
	writeFakeJPEG(t, filepath.Join(m1Dir, "backdrop.jpg"), 0x12)
	_ = WriteMovieNFO(strings.TrimSuffix(m1Path, ".mkv")+".nfo", NFOMetadata{
		Title:  "星际穿越",
		Year:   "2014",
		Rating: 8.9,
		TMDBID: "157336",
		Genres: []string{"科幻", "冒险"},
	})

	m2Dir := filepath.Join(env.movieDir, "Arrival (2016)")
	m2Path := filepath.Join(m2Dir, "Arrival (2016) - 1080p.mp4")
	writeSyntheticMP4(t, m2Path, 1920, 1080, 6960, 2048)
	_ = WriteMovieNFO(strings.TrimSuffix(m2Path, ".mp4")+".nfo", NFOMetadata{
		Title:  "降临",
		Year:   "2016",
		Rating: 7.5,
		TMDBID: "329865",
		Genres: []string{"科幻", "剧情"},
	})

	showDir := filepath.Join(env.tvDir, "Severance (2022)")
	s1Dir := filepath.Join(showDir, "Season 1")
	ep1Path := filepath.Join(s1Dir, "Severance - S01E01.mp4")
	ep2Path := filepath.Join(s1Dir, "Severance - S01E02.mp4")
	writeSyntheticMP4(t, ep1Path, 1920, 1080, 3400, 1024)
	writeSyntheticMP4(t, ep2Path, 1920, 1080, 3500, 1024)
	writeFakeJPEG(t, filepath.Join(showDir, "poster.jpg"), 0x13)
	_ = WriteTVShowNFO(filepath.Join(showDir, "tvshow.nfo"), NFOMetadata{
		Title:  "人生切割术",
		Year:   "2022",
		Rating: 8.6,
		TMDBID: "95396",
		Genres: []string{"科幻", "悬疑"},
	})

	if _, err := env.svc.ScanAll(ctx, false); err != nil {
		t.Fatalf("ScanAll: %v", err)
	}

	m1, err := env.st.FindMediaItemByTMDB("movie", "157336")
	if err != nil {
		t.Fatalf("find Interstellar: %v", err)
	}
	m2, err := env.st.FindMediaItemByTMDB("movie", "329865")
	if err != nil {
		t.Fatalf("find Arrival: %v", err)
	}
	ser, err := env.st.FindMediaItemByTMDB("series", "95396")
	if err != nil {
		t.Fatalf("find Severance: %v", err)
	}
	eps, err := env.st.ListSeriesEpisodes(ser.ID, "default")
	if err != nil || len(eps) != 2 {
		t.Fatalf("ListSeriesEpisodes: len=%d err=%v", len(eps), err)
	}

	// Put Interstellar in progress (pause flushes immediately) + watchlist/favorite.
	if _, err := env.svc.RecordProgress("default", m1.ID, fileIDForPath(m1Path), 1200_000, 10140_000, "pause"); err != nil {
		t.Fatalf("RecordProgress Interstellar: %v", err)
	}
	tr := true
	if _, err := env.svc.SetWatchFlags("default", m1.ID, nil, &tr, &tr, nil); err != nil {
		t.Fatalf("SetWatchFlags Interstellar: %v", err)
	}

	// Mark S01E01 watched -> Next Up MUST surface S01E02!
	if _, err := env.svc.SetWatchFlags("default", eps[0].ID, &tr, nil, nil, nil); err != nil {
		t.Fatalf("SetWatchFlags E01: %v", err)
	}

	// Save a manual collection.
	manualCol, err := env.svc.SaveCollection(&model.MediaCollection{
		Name:     "诺兰精选",
		Overview: "导演精选合集",
	}, []string{m1.ID, m2.ID})
	if err != nil {
		t.Fatalf("SaveCollection: %v", err)
	}
	if manualCol.ItemCount != 2 || len(manualCol.Items) != 2 {
		t.Fatalf("expected 2 items in manual collection, got %+v", manualCol)
	}

	hub, err := env.svc.GetHub(ctx, "default")
	if err != nil {
		t.Fatalf("GetHub: %v", err)
	}
	if hub.Profile.ID != "default" {
		t.Fatalf("expected default profile, got %+v", hub.Profile)
	}
	if len(hub.Hero) == 0 || hub.Hero[0].ID != m1.ID {
		t.Fatalf("expected backdrop-bearing high-rated Interstellar as Hero[0], got %+v", hub.Hero)
	}
	if len(hub.ContinueWatching) != 1 || hub.ContinueWatching[0].ID != m1.ID {
		t.Fatalf("expected Interstellar in ContinueWatching, got %+v", hub.ContinueWatching)
	}
	if len(hub.NextUp) != 1 || hub.NextUp[0].ID != eps[1].ID {
		t.Fatalf("expected S01E02 in NextUp after marking E01 watched, got %+v", hub.NextUp)
	}
	if len(hub.RecentlyAdded) != 3 {
		t.Fatalf("expected 3 top-level items in RecentlyAdded, got %d", len(hub.RecentlyAdded))
	}
	if len(hub.Watchlist) != 1 || hub.Watchlist[0].ID != m1.ID {
		t.Fatalf("expected Interstellar in Watchlist, got %+v", hub.Watchlist)
	}

	// Verify all 4 Smart Collections + manual collection exist and have accurate counts.
	colByID := make(map[string]model.MediaCollection, len(hub.Collections))
	for _, c := range hub.Collections {
		colByID[c.ID] = c
	}
	if colByID[smartCol4K].ItemCount != 1 {
		t.Fatalf("expected smart:4k ItemCount=1, got %+v", colByID[smartCol4K])
	}
	if colByID[smartColTopRated].ItemCount != 2 { // Interstellar (8.9) + Severance (8.6); Arrival (7.5) excluded
		t.Fatalf("expected smart:top_rated (8.0+) ItemCount=2, got %+v", colByID[smartColTopRated])
	}
	if colByID[smartColLargest].ItemCount != 3 {
		t.Fatalf("expected smart:largest ItemCount=3, got %+v", colByID[smartColLargest])
	}
	if _, ok := colByID[manualCol.ID]; !ok {
		t.Fatalf("expected manual collection in hub.Collections")
	}

	// Verify GetCollection on smart:4k returns full items list.
	col4K, err := env.svc.GetCollection(smartCol4K, "default")
	if err != nil || len(col4K.Items) != 1 || col4K.Items[0].ID != m1.ID {
		t.Fatalf("GetCollection(smart:4k): %+v err=%v", col4K, err)
	}

	// Verify GetDetail on series includes Seasons, Episodes, NextEpisode=E02, ExternalPlayers, and Related!
	detail, err := env.svc.GetDetail(ctx, ser.ID, "default", "http://nas.local:3000")
	if err != nil {
		t.Fatalf("GetDetail series: %v", err)
	}
	if len(detail.Seasons) != 1 || len(detail.Episodes) != 2 {
		t.Fatalf("expected 1 season & 2 episodes in detail, got seasons=%d eps=%d", len(detail.Seasons), len(detail.Episodes))
	}
	if detail.NextEpisode == nil || detail.NextEpisode.ID != eps[1].ID {
		t.Fatalf("expected NextEpisode=E02, got %+v", detail.NextEpisode)
	}
	if len(detail.ExternalPlayers) == 0 {
		t.Fatalf("expected ExternalPlayers attached to series detail")
	}
	if len(detail.Related) < 1 {
		t.Fatalf("expected Related items sharing 科幻 genre, got %+v", detail.Related)
	}

	// Verify profile CRUD and default profile deletion guard.
	kids, err := env.svc.SaveProfile(&model.MediaProfile{Name: "小朋友", IsKids: true})
	if err != nil || kids.ID == "" {
		t.Fatalf("SaveProfile: %+v err=%v", kids, err)
	}
	profiles, err := env.svc.ListProfiles()
	if err != nil || len(profiles) != 2 {
		t.Fatalf("ListProfiles: len=%d err=%v", len(profiles), err)
	}
	if err := env.svc.DeleteProfile("default"); err == nil {
		t.Fatalf("expected error deleting default profile")
	}
	if err := env.svc.DeleteProfile(kids.ID); err != nil {
		t.Fatalf("DeleteProfile kids: %v", err)
	}
	if err := env.svc.DeleteCollection(smartCol4K); err == nil {
		t.Fatalf("expected error deleting built-in smart collection")
	}
	if err := env.svc.DeleteCollection(manualCol.ID); err != nil {
		t.Fatalf("DeleteCollection manual: %v", err)
	}
}

// blockingResponseWriter pauses on first Write so tests can observe active stream counters mid-stream.
type blockingResponseWriter struct {
	header      http.Header
	statusCode  int
	writeCalled chan struct{}
	unblock     chan struct{}
	once        sync.Once
	body        []byte
}

func (b *blockingResponseWriter) Header() http.Header { return b.header }
func (b *blockingResponseWriter) WriteHeader(code int) {
	b.statusCode = code
}
func (b *blockingResponseWriter) Write(p []byte) (int, error) {
	b.once.Do(func() {
		close(b.writeCalled)
		<-b.unblock
	})
	b.body = append(b.body, p...)
	return len(p), nil
}

func TestBuildPlayInfo_DirectStreamRangeActiveCounter_SubtitleVTT_Artwork304_AndMarkers(t *testing.T) {
	env := newTestMediaEnv(t, nil)
	ctx := context.Background()

	movDir := filepath.Join(env.movieDir, "Oppenheimer (2023)")
	movPath := filepath.Join(movDir, "Oppenheimer (2023) - 1080p.mp4")
	subPath := filepath.Join(movDir, "Oppenheimer (2023) - 1080p.chs.srt")
	writeSyntheticMP4(t, movPath, 1920, 1080, 10800, 4096)
	srtBody := "1\n00:00:02,000 --> 00:00:05,000\n现在我成了死神\n"
	if err := os.WriteFile(subPath, []byte(srtBody), 0o644); err != nil {
		t.Fatalf("write srt: %v", err)
	}
	writeFakeJPEG(t, filepath.Join(movDir, "poster.jpg"), 0x21)

	// Also seed a TV series to test series auto-play selection, series poster fallback, and series_default markers.
	showDir := filepath.Join(env.tvDir, "Dark (2017)")
	s1Dir := filepath.Join(showDir, "Season 1")
	ep1Path := filepath.Join(s1Dir, "Dark - S01E01.mp4")
	ep2Path := filepath.Join(s1Dir, "Dark - S01E02.mp4")
	writeSyntheticMP4(t, ep1Path, 1920, 1080, 3000, 1024)
	writeSyntheticMP4(t, ep2Path, 1920, 1080, 3100, 1024)
	writeFakeJPEG(t, filepath.Join(showDir, "poster.jpg"), 0x22)

	if _, err := env.svc.ScanAll(ctx, false); err != nil {
		t.Fatalf("ScanAll: %v", err)
	}

	movies, _, _ := env.svc.QueryItems(store.MediaItemQuery{ItemType: "movie"})
	if len(movies) != 1 {
		t.Fatalf("expected 1 movie, got %d", len(movies))
	}
	movieID := movies[0].ID

	// 1. BuildPlayInfo on movie.
	playInfo, err := env.svc.BuildPlayInfo(ctx, movieID, "", "default", "https://cinema.example.local:3000")
	if err != nil {
		t.Fatalf("BuildPlayInfo movie: %v", err)
	}
	if !strings.HasPrefix(playInfo.DirectPlayURL, "https://cinema.example.local:3000/api/v1/media/stream/") {
		t.Fatalf("unexpected DirectPlayURL: %q", playInfo.DirectPlayURL)
	}
	if playInfo.BrowserDirectHint != "direct" {
		t.Fatalf("expected direct browser hint for H.264/AAC MP4, got %q (%q)", playInfo.BrowserDirectHint, playInfo.BrowserDirectNote)
	}
	if profID, ok := env.svc.VerifyStreamToken(playInfo.StreamToken, playInfo.SelectedFile.ID); !ok || profID != "default" {
		t.Fatalf("VerifyStreamToken failed: ok=%v prof=%q", ok, profID)
	}
	if _, ok := env.svc.VerifyStreamToken(playInfo.StreamToken, "wrong-file-id"); ok {
		t.Fatalf("VerifyStreamToken must reject mismatched file ID")
	}
	if len(playInfo.Subtitles) != 1 {
		t.Fatalf("expected 1 subtitle, got %+v", playInfo.Subtitles)
	}
	// External players include VelaPlay/Infuse/VidHub/IINA/VLC/PotPlayer/nPlayer/MPV with raw subtitle URL attached.
	if len(playInfo.ExternalPlayers) != 8 {
		t.Fatalf("expected 8 external players, got %d", len(playInfo.ExternalPlayers))
	}
	velaplay := playInfo.ExternalPlayers[0]
	if velaplay.ID != "velaplay" || !strings.Contains(velaplay.URL, "sub=") || !strings.Contains(velaplay.URL, "x-success=") {
		t.Fatalf("expected VelaPlay link with sub and x-success callback, got %+v", velaplay)
	}
	infuse := playInfo.ExternalPlayers[1]
	if infuse.ID != "infuse" || !strings.Contains(infuse.URL, "sub=") || strings.Contains(infuse.URL, "x-success=") {
		t.Fatalf("expected Infuse link with sub and without raw JSON x-success, got %+v", infuse)
	}
	if playInfo.CallbackURL == "" {
		t.Fatalf("expected CallbackURL preserved on MediaPlayInfo for explicit API callers")
	}
	if !strings.Contains(playInfo.M3UURL, "profile_id=default") {
		t.Fatalf("expected M3UURL to include profile_id, got %q", playInfo.M3UURL)
	}

	// 2. ServeSubtitleVTT with +1500ms offset + ServeSubtitleRaw.
	subID := playInfo.Subtitles[0].ID
	recVTT := httptest.NewRecorder()
	reqVTT := httptest.NewRequest(http.MethodGet, "/api/v1/media/subtitles/"+subID+".vtt?offset_ms=1500", nil)
	env.svc.ServeSubtitleVTT(recVTT, reqVTT, subID, 1500)
	if recVTT.Code != http.StatusOK {
		t.Fatalf("ServeSubtitleVTT status=%d body=%s", recVTT.Code, recVTT.Body.String())
	}
	if ct := recVTT.Header().Get("Content-Type"); ct != "text/vtt; charset=utf-8" {
		t.Fatalf("unexpected VTT content-type: %q", ct)
	}
	vttStr := recVTT.Body.String()
	if !strings.HasPrefix(vttStr, "WEBVTT") || !strings.Contains(vttStr, "00:00:03.500 --> 00:00:06.500") || !strings.Contains(vttStr, "现在我成了死神") {
		t.Fatalf("unexpected VTT content:\n%s", vttStr)
	}

	recRaw := httptest.NewRecorder()
	reqRaw := httptest.NewRequest(http.MethodGet, "/api/v1/media/subtitles/"+subID+"/raw", nil)
	env.svc.ServeSubtitleRaw(recRaw, reqRaw, subID)
	if recRaw.Code != http.StatusOK || recRaw.Body.String() != srtBody {
		t.Fatalf("ServeSubtitleRaw code=%d body=%q", recRaw.Code, recRaw.Body.String())
	}

	// 3. ServeDirectStream: 206 Partial Content Range test.
	recRange := httptest.NewRecorder()
	reqRange := httptest.NewRequest(http.MethodGet, "/api/v1/media/stream/"+playInfo.SelectedFile.ID, nil)
	reqRange.Header.Set("Range", "bytes=0-63")
	env.svc.ServeDirectStream(recRange, reqRange, playInfo.SelectedFile.ID)
	if recRange.Code != http.StatusPartialContent {
		t.Fatalf("expected 206 Partial Content, got %d", recRange.Code)
	}
	if recRange.Body.Len() != 64 {
		t.Fatalf("expected 64 ranged bytes, got %d", recRange.Body.Len())
	}
	if cr := recRange.Header().Get("Content-Range"); !strings.HasPrefix(cr, "bytes 0-63/") {
		t.Fatalf("unexpected Content-Range: %q", cr)
	}
	if ct := recRange.Header().Get("Content-Type"); ct != "video/mp4" {
		t.Fatalf("unexpected video Content-Type: %q", ct)
	}

	// 4. Active stream counter during active ServeDirectStream!
	bw := &blockingResponseWriter{
		header:      make(http.Header),
		writeCalled: make(chan struct{}),
		unblock:     make(chan struct{}),
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		req := httptest.NewRequest(http.MethodGet, "/api/v1/media/stream/"+playInfo.SelectedFile.ID, nil)
		env.svc.ServeDirectStream(bw, req, playInfo.SelectedFile.ID)
	}()

	<-bw.writeCalled
	if !env.svc.IsPathActivelyStreaming(movPath) {
		t.Fatalf("expected IsPathActivelyStreaming(movPath) == true during active stream")
	}
	if got := env.svc.ActiveStreamCount(); got != 1 {
		t.Fatalf("expected ActiveStreamCount == 1 during active stream, got %d", got)
	}
	close(bw.unblock)
	<-done
	if env.svc.IsPathActivelyStreaming(movPath) || env.svc.ActiveStreamCount() != 0 {
		t.Fatalf("expected active stream count to return to 0 after stream finished, got %d", env.svc.ActiveStreamCount())
	}

	// 5. ServeM3UPlaylist.
	recM3U := httptest.NewRecorder()
	reqM3U := httptest.NewRequest(http.MethodGet, "/api/v1/media/items/"+movieID+"/playlist.m3u", nil)
	env.svc.ServeM3UPlaylist(recM3U, reqM3U, movieID, "", "https://cinema.example.local:3000", "default")
	if recM3U.Code != http.StatusOK || !strings.Contains(recM3U.Body.String(), "#EXTM3U") || !strings.Contains(recM3U.Body.String(), "/api/v1/media/stream/") {
		t.Fatalf("unexpected M3U response: code=%d body=%q", recM3U.Code, recM3U.Body.String())
	}

	// 6. ServeArtwork + ETag + 304 Not Modified + episode fallback to series poster!
	seriesList, _, _ := env.svc.QueryItems(store.MediaItemQuery{ItemType: "series"})
	if len(seriesList) != 1 {
		t.Fatalf("expected 1 series, got %d", len(seriesList))
	}
	eps, _ := env.st.ListSeriesEpisodes(seriesList[0].ID, "default")
	if len(eps) != 2 {
		t.Fatalf("expected 2 episodes, got %d", len(eps))
	}

	recArt := httptest.NewRecorder()
	reqArt := httptest.NewRequest(http.MethodGet, "/api/v1/media/artwork/"+eps[0].ID+"/poster", nil)
	env.svc.ServeArtwork(recArt, reqArt, eps[0].ID, "poster", "w500")
	if recArt.Code != http.StatusOK {
		t.Fatalf("expected 200 OK for episode poster falling back to series poster, got %d", recArt.Code)
	}
	etag := recArt.Header().Get("ETag")
	if etag == "" || recArt.Header().Get("Content-Type") != "image/jpeg" {
		t.Fatalf("unexpected artwork headers: ETag=%q CT=%q", etag, recArt.Header().Get("Content-Type"))
	}

	rec304 := httptest.NewRecorder()
	req304 := httptest.NewRequest(http.MethodGet, "/api/v1/media/artwork/"+eps[0].ID+"/poster", nil)
	req304.Header.Set("If-None-Match", etag)
	env.svc.ServeArtwork(rec304, req304, eps[0].ID, "poster", "w500")
	if rec304.Code != http.StatusNotModified {
		t.Fatalf("expected 304 Not Modified for matching ETag, got %d", rec304.Code)
	}

	// 7. BuildPlayInfo on series auto-selects S01E01, then E02 after E01 watched.
	serPlay1, err := env.svc.BuildPlayInfo(ctx, seriesList[0].ID, "", "default", "https://cinema.example.local:3000")
	if err != nil || serPlay1.Item.ID != eps[0].ID {
		t.Fatalf("expected series BuildPlayInfo to auto-select S01E01, got %+v err=%v", serPlay1, err)
	}
	if serPlay1.NextEpisode == nil || serPlay1.NextEpisode.ID != eps[1].ID {
		t.Fatalf("expected NextEpisode=E02 when playing E01, got %+v", serPlay1.NextEpisode)
	}
	tr := true
	_, _ = env.svc.SetWatchFlags("default", eps[0].ID, &tr, nil, nil, nil)
	serPlay2, err := env.svc.BuildPlayInfo(ctx, seriesList[0].ID, "", "default", "https://cinema.example.local:3000")
	if err != nil || serPlay2.Item.ID != eps[1].ID {
		t.Fatalf("expected series BuildPlayInfo to auto-select Next Up E02, got %+v err=%v", serPlay2, err)
	}

	// 8. SaveMarker with applyToSeries=true propagates series_default to E02!
	markers, err := env.svc.SaveMarker(eps[0].ID, "intro", 15_000, 105_000, true)
	if err != nil || len(markers) != 1 {
		t.Fatalf("SaveMarker: markers=%+v err=%v", markers, err)
	}
	ep2Full, err := env.st.GetMediaItem(eps[1].ID, "default")
	if err != nil {
		t.Fatalf("GetMediaItem E02: %v", err)
	}
	if len(ep2Full.Markers) != 1 || ep2Full.Markers[0].Source != "series_default" || ep2Full.Markers[0].EndMS != 105_000 {
		t.Fatalf("expected E02 to inherit series_default intro marker, got %+v", ep2Full.Markers)
	}

	// 9. WebDAVRoots and Capabilities.
	roots := env.svc.WebDAVRoots()
	if len(roots) < 3 {
		t.Fatalf("expected WebDAVRoots for existing library dirs, got %+v", roots)
	}
	caps := env.svc.Capabilities()
	if !caps.WebDAVEnabled || caps.WebDAVPath != "/webdav/" {
		t.Fatalf("unexpected Capabilities: %+v", caps)
	}

	// 10. SpaceGuard RemoveEvictedMediaFile adapter.
	if err := env.svc.RemoveEvictedMediaFile(movPath); err != nil {
		t.Fatalf("RemoveEvictedMediaFile: %v", err)
	}
	if _, err := env.st.GetMediaItem(movieID, "default"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("expected movie removed after last file evicted, got err=%v", err)
	}
}

func TestRecordProgress_CoalescingAndAutoWatched(t *testing.T) {
	env := newTestMediaEnv(t, nil)
	ctx := context.Background()

	movPath := filepath.Join(env.movieDir, "The Matrix (1999)", "The Matrix (1999).mp4")
	writeSyntheticMP4(t, movPath, 1920, 1080, 1000, 256)
	if _, err := env.svc.ScanAll(ctx, false); err != nil {
		t.Fatalf("ScanAll: %v", err)
	}
	movies, _, _ := env.svc.QueryItems(store.MediaItemQuery{ItemType: "movie"})
	itemID := movies[0].ID
	fileID := fileIDForPath(movPath)

	// 1. Multiple timeupdate ticks coalesce in memory without hitting SQLite immediately.
	for _, pos := range []int64{100_000, 250_000, 400_000} {
		ws, err := env.svc.RecordProgress("default", itemID, fileID, pos, 1_000_000, "timeupdate")
		if err != nil {
			t.Fatalf("RecordProgress timeupdate %d: %v", pos, err)
		}
		if ws.Watched {
			t.Fatalf("should not be watched at %d/1000000", pos)
		}
	}
	if _, err := env.st.GetMediaWatchState("default", itemID); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("expected timeupdate ticks to stay coalesced in memory before flush, got err=%v", err)
	}

	// 2. pause event flushes immediately to SQLite!
	wsPause, err := env.svc.RecordProgress("default", itemID, fileID, 420_000, 1_000_000, "pause")
	if err != nil {
		t.Fatalf("RecordProgress pause: %v", err)
	}
	if wsPause.PositionMS != 420_000 || wsPause.Watched {
		t.Fatalf("unexpected pause state: %+v", wsPause)
	}
	persisted, err := env.st.GetMediaWatchState("default", itemID)
	if err != nil {
		t.Fatalf("expected persisted state after pause: %v", err)
	}
	if persisted.PositionMS != 420_000 || persisted.Watched {
		t.Fatalf("unexpected persisted pause state: %+v", persisted)
	}

	// 3. Crossing >= 90% threshold auto-marks Watched=true, increments PlayCount, and flushes immediately!
	wsAuto, err := env.svc.RecordProgress("default", itemID, fileID, 910_000, 1_000_000, "timeupdate")
	if err != nil {
		t.Fatalf("RecordProgress >=90%%: %v", err)
	}
	if !wsAuto.Watched || wsAuto.PlayCount != 1 {
		t.Fatalf("expected auto-watched=true play_count=1 at 91%%, got %+v", wsAuto)
	}
	persisted2, err := env.st.GetMediaWatchState("default", itemID)
	if err != nil || !persisted2.Watched || persisted2.PlayCount != 1 {
		t.Fatalf("expected watched transition flushed immediately to SQLite, got %+v err=%v", persisted2, err)
	}

	// 4. Concurrent timeupdate ticks + Close() final flush under -race.
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		pos := int64(500_000 + i*10_000)
		go func(p int64) {
			defer wg.Done()
			_, _ = env.svc.RecordProgress("default", itemID, fileID, p, 1_000_000, "timeupdate")
		}(pos)
	}
	wg.Wait()

	if err := env.svc.Close(); err != nil {
		t.Fatalf("svc.Close: %v", err)
	}
	persistedAfterClose, err := env.st.GetMediaWatchState("default", itemID)
	if err != nil || persistedAfterClose.PositionMS < 500_000 {
		t.Fatalf("expected pending progress flushed on Close(), got %+v err=%v", persistedAfterClose, err)
	}
}

func TestLocalCatalog_ZeroExternalEmby(t *testing.T) {
	env := newTestMediaEnv(t, nil)
	ctx := context.Background()

	// Seed a movie, a 2-episode TV series (S01E01 & S01E02), and an education video — ZERO external Emby!
	movDir := filepath.Join(env.movieDir, "Dune Part Two (2024)")
	movPath := filepath.Join(movDir, "Dune Part Two (2024).mp4")
	writeSyntheticMP4(t, movPath, 1920, 1080, 9960, 512)
	if err := WriteMovieNFO(strings.TrimSuffix(movPath, ".mp4")+".nfo", NFOMetadata{
		Title:         "沙丘2",
		OriginalTitle: "Dune: Part Two",
		Year:          "2024",
		TMDBID:        "693134",
		Plot:          "保罗·厄崔迪与弗雷曼人同行。",
	}); err != nil {
		t.Fatalf("WriteMovieNFO: %v", err)
	}

	showDir := filepath.Join(env.tvDir, "Three-Body (2023)")
	s1Dir := filepath.Join(showDir, "Season 1")
	writeSyntheticMP4(t, filepath.Join(s1Dir, "Three-Body - S01E01.mp4"), 1920, 1080, 2700, 256)
	writeSyntheticMP4(t, filepath.Join(s1Dir, "Three-Body - S01E02.mp4"), 1920, 1080, 2700, 256)
	if err := WriteTVShowNFO(filepath.Join(showDir, "tvshow.nfo"), NFOMetadata{
		Title:         "三体",
		OriginalTitle: "Three-Body",
		Year:          "2023",
		TMDBID:        "208825",
	}); err != nil {
		t.Fatalf("WriteTVShowNFO: %v", err)
	}

	eduPath := filepath.Join(env.eduDir, "高等数学", "01 极限与连续.mp4")
	writeSyntheticMP4(t, eduPath, 1280, 720, 1800, 256)

	if _, err := env.svc.ScanAll(ctx, false); err != nil {
		t.Fatalf("ScanAll: %v", err)
	}

	cat := env.svc.Catalog()

	// 1. GetCounts
	counts, err := cat.GetCounts()
	if err != nil {
		t.Fatalf("GetCounts: %v", err)
	}
	if counts.MovieCount != 1 || counts.SeriesCount != 1 || counts.EpisodeCount != 2 {
		t.Fatalf("unexpected GetCounts: %+v", counts)
	}

	// 2. GetLibraries
	libs, err := cat.GetLibraries()
	if err != nil || len(libs) < 3 {
		t.Fatalf("GetLibraries: len=%d err=%v", len(libs), err)
	}

	// 3. ListCatalogItems & FetchExtraVideos
	catalogItems, err := cat.ListCatalogItems()
	if err != nil || len(catalogItems) != 3 {
		t.Fatalf("ListCatalogItems: len=%d err=%v", len(catalogItems), err)
	}
	var seriesEntry *model.EmbyItem
	var movieEntry *model.EmbyItem
	var videoEntry *model.EmbyItem
	for i := range catalogItems {
		switch catalogItems[i].ItemType {
		case "Series":
			seriesEntry = &catalogItems[i]
		case "Movie":
			movieEntry = &catalogItems[i]
		case "Video":
			videoEntry = &catalogItems[i]
		}
	}
	if seriesEntry == nil || !reflect.DeepEqual(seriesEntry.Episodes, []string{"S01E01", "S01E02"}) {
		t.Fatalf("unexpected series catalog entry: %+v", seriesEntry)
	}
	if movieEntry == nil || movieEntry.TMDBID != "693134" {
		t.Fatalf("unexpected movie catalog entry: %+v", movieEntry)
	}
	if videoEntry == nil || videoEntry.ItemType != "Video" {
		t.Fatalf("unexpected video catalog entry: %+v", videoEntry)
	}

	extraVideos, err := cat.FetchExtraVideos()
	if err != nil || len(extraVideos) != 1 || extraVideos[0].ItemType != "Video" {
		t.Fatalf("FetchExtraVideos: %+v err=%v", extraVideos, err)
	}

	// 4. ExistsMovie: TMDB match, title+year match, normalized punctuation match, and conflicting TMDB rejection.
	if ok, it, err := cat.ExistsMovie("693134", "", ""); err != nil || !ok || it == nil || it.ID != movieEntry.ID {
		t.Fatalf("ExistsMovie by TMDB: ok=%v it=%+v err=%v", ok, it, err)
	}
	if ok, it, err := cat.ExistsMovie("", "Dune Part Two", "2024"); err != nil || !ok || it == nil {
		t.Fatalf("ExistsMovie by normalized original title: ok=%v it=%+v err=%v", ok, it, err)
	}
	if ok, _, err := cat.ExistsMovie("999999", "沙丘2", "2024"); err != nil || ok {
		t.Fatalf("ExistsMovie must reject conflicting TMDB ID: ok=%v err=%v", ok, err)
	}

	// 5. MissingEpisodes: existing series with E01+E02, custom startEpisode, and nonexistent series.
	missing, found, err := cat.MissingEpisodes("208825", "三体", 1, 5, 1)
	if err != nil || !found || !reflect.DeepEqual(missing, []int{3, 4, 5}) {
		t.Fatalf("MissingEpisodes(S1, 1..5): missing=%v found=%v err=%v", missing, found, err)
	}
	missingFrom4, found, err := cat.MissingEpisodes("", "Three Body", 1, 5, 4)
	if err != nil || !found || !reflect.DeepEqual(missingFrom4, []int{4, 5}) {
		t.Fatalf("MissingEpisodes(S1, 4..5 normalized title): missing=%v found=%v err=%v", missingFrom4, found, err)
	}
	missingAbsent, found, err := cat.MissingEpisodes("111111", "不存在的剧", 1, 4, 1)
	if err != nil || found || !reflect.DeepEqual(missingAbsent, []int{1, 2, 3, 4}) {
		t.Fatalf("MissingEpisodes(absent): missing=%v found=%v err=%v", missingAbsent, found, err)
	}

	// 6. AddItemTags updates SQLite media_items.tags_json + Kodi .nfo on disk!
	if err := cat.AddItemTags(movieEntry.ID, []string{"IMAX", "年度必看", "imax"}); err != nil {
		t.Fatalf("AddItemTags: %v", err)
	}
	updatedMovie, err := env.st.GetMediaItem(movieEntry.ID, "default")
	if err != nil {
		t.Fatalf("GetMediaItem after AddItemTags: %v", err)
	}
	if !reflect.DeepEqual(updatedMovie.Tags, []string{"IMAX", "年度必看"}) {
		t.Fatalf("unexpected tags in SQLite: %+v", updatedMovie.Tags)
	}
	nfoAfter, err := ReadNFOFile(strings.TrimSuffix(movPath, ".mp4") + ".nfo")
	if err != nil {
		t.Fatalf("ReadNFOFile after AddItemTags: %v", err)
	}
	if !reflect.DeepEqual(nfoAfter.Tags, []string{"IMAX", "年度必看"}) || nfoAfter.Plot != "保罗·厄崔迪与弗雷曼人同行。" {
		t.Fatalf("expected NFO tags updated while preserving plot, got %+v", nfoAfter)
	}
}

func TestService_BackgroundFlusher_HLSRewrite_AsyncScan_AndCachePrune(t *testing.T) {
	env := newTestMediaEnv(t, nil)
	env.svc.progressFlushInterval = 25 * time.Millisecond

	runCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	env.svc.Start(runCtx)

	movPath := filepath.Join(env.movieDir, "Blade Runner 2049 (2017)", "Blade Runner 2049 (2017).mp4")
	writeSyntheticMP4(t, movPath, 3840, 2160, 9840, 512)

	// StartScanAsync + wait for completion.
	if _, err := env.svc.StartScanAsync(false); err != nil {
		t.Fatalf("StartScanAsync: %v", err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		st := env.svc.GetScanStatus()
		if !st.Running && st.Phase == "done" {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if st := env.svc.GetScanStatus(); st.Running || st.Phase != "done" || st.ScannedFiles != 1 {
		t.Fatalf("unexpected async scan final status: %+v", st)
	}

	movies, _, _ := env.svc.QueryItems(store.MediaItemQuery{ItemType: "movie"})
	if len(movies) != 1 {
		t.Fatalf("expected 1 movie, got %d", len(movies))
	}
	itemID := movies[0].ID

	// Report timeupdate (does not flush synchronously) and wait for periodic flusher to persist it!
	if _, err := env.svc.RecordProgress("default", itemID, fileIDForPath(movPath), 300_000, 9_840_000, "timeupdate"); err != nil {
		t.Fatalf("RecordProgress: %v", err)
	}
	flushed := false
	flushDeadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(flushDeadline) {
		if ws, err := env.st.GetMediaWatchState("default", itemID); err == nil && ws.PositionMS == 300_000 {
			flushed = true
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if !flushed {
		t.Fatalf("expected background progress flusher to persist buffered progress within 2s")
	}

	// Verify ListEvictionCandidates returns full candidate metadata (including InProgress=true & Dev)
	// so SpaceGuard can emit accurate skipped_protected audit records!
	cands, err := env.svc.ListEvictionCandidates(true)
	if err != nil {
		t.Fatalf("ListEvictionCandidates: %v", err)
	}
	if len(cands) != 1 || !cands[0].InProgress {
		t.Fatalf("expected 1 candidate marked InProgress=true for SpaceGuard protection audit, got %+v", cands)
	}

	// Verify HLS playlist segment rewriting includes session ID and signed token.
	rawM3U8 := "#EXTM3U\n#EXT-X-VERSION:3\n#EXT-X-TARGETDURATION:4\n#EXTINF:4.0,\nseg_00000.ts\n#EXTINF:4.0,\nseg_00001.ts\n"
	rewritten := rewriteHLSPlaylistSegments(rawM3U8, "0123456789abcdef0123456789abcdef", "tok+abc/123")
	if !strings.Contains(rewritten, "session/0123456789abcdef0123456789abcdef/seg_00000.ts?token=tok%2Babc%2F123") ||
		!strings.Contains(rewritten, "session/0123456789abcdef0123456789abcdef/seg_00001.ts?token=tok%2Babc%2F123") {
		t.Fatalf("unexpected rewritten HLS playlist:\n%s", rewritten)
	}

	// Verify Artwork & Transcode cache pruning adapter methods.
	artFile := filepath.Join(env.svc.Artwork().CacheDir(), "w500", "old.jpg")
	writeFakeJPEG(t, artFile, 0x33)
	dryItems, dryFreed := env.svc.PruneArtworkCache(0, true)
	if dryFreed <= 0 || len(dryItems) != 1 || dryItems[0].Action != "would_delete" || dryItems[0].Deleted {
		t.Fatalf("unexpected dryRun PruneArtworkCache: items=%+v freed=%d", dryItems, dryFreed)
	}
	realItems, realFreed := env.svc.PruneArtworkCache(0, false)
	if realFreed != dryFreed || len(realItems) != 1 || realItems[0].Action != "deleted" || !realItems[0].Deleted {
		t.Fatalf("unexpected real PruneArtworkCache: items=%+v freed=%d", realItems, realFreed)
	}

	staleTranscode := filepath.Join(env.tmMgr.CacheDir(), "deadbeef0123456789abcdef01234567", "seg_00000.ts")
	if err := os.MkdirAll(filepath.Dir(staleTranscode), 0o755); err != nil {
		t.Fatalf("mkdir stale transcode: %v", err)
	}
	if err := os.WriteFile(staleTranscode, make([]byte, 2048), 0o644); err != nil {
		t.Fatalf("write stale transcode: %v", err)
	}
	tcItems, tcFreed := env.svc.PruneTranscodeCache(false)
	if tcFreed != 2048 || len(tcItems) != 1 || !tcItems[0].Deleted {
		t.Fatalf("unexpected PruneTranscodeCache: items=%+v freed=%d", tcItems, tcFreed)
	}
}

func TestFindNextEpisodeAfter_SkipsUnplayableAndSupportsUnnumbered(t *testing.T) {
	// 1. Enriched slice skips zero-file episodes (E02 missing -> jumps to E03).
	enriched := []model.MediaItem{
		{ID: "ep-1", SeasonNumber: 1, EpisodeNumber: 1, VersionCount: 1},
		{ID: "ep-2", SeasonNumber: 1, EpisodeNumber: 2, VersionCount: 0},
		{ID: "ep-3", SeasonNumber: 1, EpisodeNumber: 3, VersionCount: 1},
	}
	next := findNextEpisodeAfter(enriched, "ep-1", 1, 1)
	if next == nil || next.ID != "ep-3" {
		t.Fatalf("expected ep-3 when ep-2 has 0 files, got %+v", next)
	}

	// 2. Unnumbered episodes (S00E00) fall back to sorted list order after currentID.
	unnumbered := []model.MediaItem{
		{ID: "ep-a", SeasonNumber: 0, EpisodeNumber: 0, Title: "Part 1", VersionCount: 1},
		{ID: "ep-b", SeasonNumber: 0, EpisodeNumber: 0, Title: "Part 2", VersionCount: 1},
	}
	nextUnnum := findNextEpisodeAfter(unnumbered, "ep-a", 0, 0)
	if nextUnnum == nil || nextUnnum.ID != "ep-b" {
		t.Fatalf("expected ep-b for unnumbered fallback, got %+v", nextUnnum)
	}
}

func TestBuildVelaPlayQueue_AndPlayInfoQueueURL(t *testing.T) {
	env := newTestMediaEnv(t, nil)
	epDir := filepath.Join(env.tvDir, "Short Drama (2025)", "Season 01")
	if err := os.MkdirAll(epDir, 0o755); err != nil {
		t.Fatalf("mkdir epDir: %v", err)
	}
	ep1 := filepath.Join(epDir, "Short Drama - S01E01.mp4")
	ep2 := filepath.Join(epDir, "Short Drama - S01E02.mp4")
	if err := os.WriteFile(ep1, []byte("0000ftypisom0000"), 0o644); err != nil {
		t.Fatalf("write ep1: %v", err)
	}
	if err := os.WriteFile(ep2, []byte("0000ftypisom0000"), 0o644); err != nil {
		t.Fatalf("write ep2: %v", err)
	}
	if err := os.WriteFile(filepath.Join(epDir, "Short Drama - S01E02.zh.srt"), []byte("1\n00:00:01,000 --> 00:00:03,000\n第二集字幕\n"), 0o644); err != nil {
		t.Fatalf("write srt: %v", err)
	}

	if _, err := env.svc.ScanAll(context.Background(), false); err != nil {
		t.Fatalf("ScanAll: %v", err)
	}

	items, _, err := env.svc.QueryItems(store.MediaItemQuery{ItemType: "series", Limit: 10})
	if err != nil || len(items) == 0 {
		t.Fatalf("expected scanned series, err=%v items=%d", err, len(items))
	}
	eps, err := env.st.ListSeriesEpisodes(items[0].ID, "default")
	if err != nil || len(eps) != 2 {
		t.Fatalf("expected 2 episodes, err=%v len=%d", err, len(eps))
	}

	playInfo, err := env.svc.BuildPlayInfo(context.Background(), eps[0].ID, "", "default", "http://nas.local:3000")
	if err != nil {
		t.Fatalf("BuildPlayInfo: %v", err)
	}
	if playInfo.QueueURL == "" || !strings.Contains(playInfo.QueueURL, "/api/velaplay/queue?") {
		t.Fatalf("expected signed QueueURL on episode PlayInfo, got %q", playInfo.QueueURL)
	}
	if len(playInfo.ExternalPlayers) == 0 || playInfo.ExternalPlayers[0].ID != "velaplay" || !strings.Contains(playInfo.ExternalPlayers[0].URL, "queue=") {
		t.Fatalf("expected VelaPlay first external player with queue param, got %+v", playInfo.ExternalPlayers)
	}

	q, err := env.svc.BuildVelaPlayQueue(context.Background(), eps[0].ID, "default", "http://nas.local:3000")
	if err != nil {
		t.Fatalf("BuildVelaPlayQueue: %v", err)
	}
	if q.CurrentItemID != eps[0].ID || len(q.Items) != 2 {
		t.Fatalf("unexpected queue: %+v", q)
	}
	if q.Items[1].SubtitleURL == "" || !strings.Contains(q.Items[1].CallbackURL, "/api/v1/media/callback?") {
		t.Fatalf("expected subtitle and callback URLs on queued episode 2, got %+v", q.Items[1])
	}
}

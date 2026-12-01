package media

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"velabox/internal/ai"
	"velabox/internal/config"
	"velabox/internal/model"
	"velabox/internal/storage"
	"velabox/internal/store"
)

func writeFakeFFmpegScript(t *testing.T, dir string, scriptBody string) string {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("POSIX shell mock ffmpeg script requires Unix")
	}
	scriptPath := filepath.Join(dir, "fake-ffmpeg.sh")
	if err := os.WriteFile(scriptPath, []byte("#!/bin/sh\n"+scriptBody+"\n"), 0o755); err != nil {
		t.Fatalf("write fake ffmpeg script: %v", err)
	}
	return scriptPath
}

func TestScanAll_Season0Preservation(t *testing.T) {
	env := newTestMediaEnv(t, nil)
	ctx := context.Background()

	showDir := filepath.Join(env.tvDir, "Doctor Who (2005)")
	cases := []struct {
		relPath string
		nfoXML  string
		wantEp  int
	}{
		{relPath: filepath.Join("Season 0", "Doctor Who - S00E01.mp4"), wantEp: 1},
		{relPath: filepath.Join("Season 00", "Doctor Who - E02.mp4"), wantEp: 2},
		{relPath: filepath.Join("S00", "Doctor Who - E03.mp4"), wantEp: 3},
		{relPath: filepath.Join("Specials", "Doctor Who - E04.mp4"), wantEp: 4},
		{relPath: "Doctor Who - S00E05.mp4", wantEp: 5},
		{
			relPath: "Doctor Who - Christmas Special.mp4",
			nfoXML:  `<?xml version="1.0" encoding="UTF-8"?><episodedetails><title>圣诞特别篇</title><season>0</season><episode>6</episode></episodedetails>`,
			wantEp:  6,
		},
	}

	for _, tc := range cases {
		full := filepath.Join(showDir, tc.relPath)
		writeSyntheticMP4(t, full, 1920, 1080, 1800, 256)
		if tc.nfoXML != "" {
			nfoPath := strings.TrimSuffix(full, filepath.Ext(full)) + ".nfo"
			if err := os.WriteFile(nfoPath, []byte(tc.nfoXML), 0o644); err != nil {
				t.Fatalf("write episode nfo %s: %v", nfoPath, err)
			}
		}
	}

	// Also add a regular Season 1 episode to verify both Season 0 and Season 1 coexist cleanly.
	writeSyntheticMP4(t, filepath.Join(showDir, "Season 1", "Doctor Who - S01E01.mp4"), 1920, 1080, 2700, 256)

	st, err := env.svc.ScanAll(ctx, false)
	if err != nil {
		t.Fatalf("ScanAll: %v", err)
	}
	if st.ScannedFiles != len(cases)+1 {
		t.Fatalf("ScannedFiles = %d, want %d", st.ScannedFiles, len(cases)+1)
	}

	series, total, err := env.svc.QueryItems(store.MediaItemQuery{ItemType: "series"})
	if err != nil || total != 1 {
		t.Fatalf("QueryItems series: total=%d err=%v", total, err)
	}
	seasons, err := env.st.ListMediaChildren(series[0].ID, "season", "default")
	if err != nil {
		t.Fatalf("ListMediaChildren seasons: %v", err)
	}
	hasSeason0, hasSeason1 := false, false
	for _, s := range seasons {
		if s.SeasonNumber == 0 {
			hasSeason0 = true
		}
		if s.SeasonNumber == 1 {
			hasSeason1 = true
		}
	}
	if !hasSeason0 || !hasSeason1 {
		t.Fatalf("expected both Season 0 and Season 1, got %+v", seasons)
	}

	eps, err := env.st.ListSeriesEpisodes(series[0].ID, "default")
	if err != nil {
		t.Fatalf("ListSeriesEpisodes: %v", err)
	}
	s0Eps := make(map[int]bool)
	s1Eps := make(map[int]bool)
	for _, ep := range eps {
		switch ep.SeasonNumber {
		case 0:
			s0Eps[ep.EpisodeNumber] = true
		case 1:
			s1Eps[ep.EpisodeNumber] = true
		default:
			t.Errorf("unexpected season number %d on episode %+v", ep.SeasonNumber, ep)
		}
	}
	for _, tc := range cases {
		if !s0Eps[tc.wantEp] {
			t.Errorf("missing Season 0 episode %d (source %s); got s0=%v s1=%v", tc.wantEp, tc.relPath, s0Eps, s1Eps)
		}
	}
	if !s1Eps[1] {
		t.Errorf("missing Season 1 episode 1; got s1=%v", s1Eps)
	}
}

func TestHydrateItem_CategoryDirNFOProtection_MovieNFOReuse_AndNonDestructiveAutoHydrate(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/3/search/tv":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"results": []map[string]any{{
					"id": 99001, "name": "三体", "original_name": "Three-Body",
					"first_air_date": "2023-01-15", "popularity": 80.0,
				}},
			})
		case "/3/tv/99001":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id": 99001, "name": "三体", "original_name": "Three-Body",
				"first_air_date": "2023-01-15", "overview": "TMDB 剧情简介",
				"vote_average": 8.4, "status": "Ended",
				"genres":  []map[string]any{{"id": 18, "name": "剧情"}},
				"seasons": []map[string]any{{"season_number": 1, "name": "第一季"}},
			})
		case "/3/tv/99001/season/1":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"episodes": []map[string]any{{
					"season_number": 1, "episode_number": 1, "name": "科学边界",
				}},
			})
		case "/3/movie/693134":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id": 693134, "imdb_id": "tt15239678", "title": "TMDB 标题覆盖测试",
				"original_title": "Dune: Part Two", "release_date": "2024-03-01",
				"overview": "TMDB 官方简介", "tagline": "长生不老", "vote_average": 8.3,
				"status": "Released", "poster_path": "/dune2.jpg", "backdrop_path": "/dune2_bg.jpg",
				"genres": []map[string]any{{"id": 878, "name": "科幻"}},
				"credits": map[string]any{
					"cast": []map[string]any{{"name": "Timothée Chalamet", "character": "Paul"}},
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	env := newTestMediaEnv(t, srv)
	ctx := context.Background()

	// 1. Episode placed directly inside secondary category directory "国产剧" without a show subfolder.
	catDir := filepath.Join(env.tvDir, "国产剧")
	flatEp := filepath.Join(catDir, "三体 - S01E01.mp4")
	writeSyntheticMP4(t, flatEp, 1920, 1080, 2700, 256)

	// 2. Movie with hand-edited movie.nfo (custom Title & Plot, missing IMDB/Rating/Tagline/Cast).
	movDir := filepath.Join(env.movieDir, "外语电影", "Dune Part Two (2024)")
	movFile := filepath.Join(movDir, "Dune Part Two (2024) - 4K.mp4")
	writeSyntheticMP4(t, movFile, 3840, 2160, 9960, 256)
	movieNFOPath := filepath.Join(movDir, "movie.nfo")
	if err := WriteMovieNFO(movieNFOPath, NFOMetadata{
		Title:  "用户自定义收藏标题",
		Plot:   "用户手写影评，自动刮削绝不能覆盖！",
		Year:   "2024",
		TMDBID: "693134",
		Tags:   []string{"珍藏版"},
	}); err != nil {
		t.Fatalf("WriteMovieNFO: %v", err)
	}

	// Run ScanAll with automatic hydration (overwrite == false).
	if _, err := env.svc.ScanAll(ctx, true); err != nil {
		t.Fatalf("ScanAll(hydrate=true): %v", err)
	}

	// Verify category directory "国产剧" was NEVER poisoned with tvshow.nfo!
	poisonNFO := filepath.Join(catDir, "tvshow.nfo")
	if _, err := os.Stat(poisonNFO); !os.IsNotExist(err) {
		t.Fatalf("category directory %s MUST NOT have tvshow.nfo written, stat err=%v", catDir, err)
	}

	// Verify movie.nfo was reused (NO duplicate <stem>.nfo created) and user edits were preserved!
	stemNFO := strings.TrimSuffix(movFile, ".mp4") + ".nfo"
	if _, err := os.Stat(stemNFO); !os.IsNotExist(err) {
		t.Fatalf("expected existing movie.nfo to be reused without creating duplicate %s", stemNFO)
	}
	nfoAfter, err := ReadNFOFile(movieNFOPath)
	if err != nil {
		t.Fatalf("ReadNFOFile(movie.nfo): %v", err)
	}
	if nfoAfter.Title != "用户自定义收藏标题" {
		t.Errorf("auto-hydration clobbered user NFO title: got %q", nfoAfter.Title)
	}
	if nfoAfter.Plot != "用户手写影评，自动刮削绝不能覆盖！" {
		t.Errorf("auto-hydration clobbered user NFO plot: got %q", nfoAfter.Plot)
	}
	if nfoAfter.IMDBID != "tt15239678" || nfoAfter.Rating != 8.3 || nfoAfter.Tagline != "长生不老" || len(nfoAfter.Cast) != 1 {
		t.Errorf("auto-hydration failed to fill empty NFO fields: %+v", nfoAfter)
	}
	if len(nfoAfter.Tags) != 1 || nfoAfter.Tags[0] != "珍藏版" {
		t.Errorf("auto-hydration lost user tags: %+v", nfoAfter.Tags)
	}

	// Verify DB record also preserved user title & plot during automatic hydration.
	movDB, err := env.st.FindMediaItemByTMDBInLibrary("lib-movies", "movie", "693134")
	if err != nil {
		t.Fatalf("FindMediaItemByTMDBInLibrary: %v", err)
	}
	if movDB.Title != "用户自定义收藏标题" || movDB.Overview != "用户手写影评，自动刮削绝不能覆盖！" {
		t.Errorf("DB fields clobbered by auto-hydration: title=%q overview=%q", movDB.Title, movDB.Overview)
	}
	if movDB.IMDBID != "tt15239678" || movDB.Rating != 8.3 {
		t.Errorf("DB missing fields not populated: imdb=%q rating=%v", movDB.IMDBID, movDB.Rating)
	}
}

func TestServeSubtitleVTT_EmbeddedTextExtractionAndBitmap415(t *testing.T) {
	env := newTestMediaEnv(t, nil)
	ctx := context.Background()

	// Create mock ffmpeg script that outputs valid WebVTT when invoked with -f webvtt.
	fakeFFmpeg := writeFakeFFmpegScript(t, t.TempDir(), `
printf 'WEBVTT\n\n00:00:01.000 --> 00:00:03.500\n内封简体字幕测试\n'
`)
	if _, err := env.cfgMgr.Modify(func(c *config.Config) error {
		c.Media.FFmpegPath = fakeFFmpeg
		c.Media.EnableTranscode = true
		return nil
	}); err != nil {
		t.Fatalf("cfgMgr.Modify: %v", err)
	}
	env.svc.RefreshCapabilities()

	movDir := filepath.Join(env.movieDir, "EmbeddedSubTest (2024)")
	movPath := filepath.Join(movDir, "EmbeddedSubTest (2024).mkv")
	supPath := filepath.Join(movDir, "EmbeddedSubTest (2024).chs.sup")
	writeSyntheticMKVWithChapters(t, movPath, 1920, 1080, 600000, 512)
	if err := os.WriteFile(supPath, []byte("PG\x00\x01bitmap"), 0o644); err != nil {
		t.Fatalf("write sup: %v", err)
	}

	if _, err := env.svc.ScanAll(ctx, false); err != nil {
		t.Fatalf("ScanAll: %v", err)
	}
	fileID := fileIDForPath(movPath)

	// Seed embedded text subtitle (subrip) + embedded bitmap subtitle (hdmv_pgs_subtitle) + external .sup.
	subs := []model.MediaSubtitle{
		{
			ID: "sub-emb-text", FileID: fileID, Source: "embedded", StreamIndex: 2,
			Format: "subrip", Language: "zh-Hans", Title: "内封简中", IsDefault: true,
		},
		{
			ID: "sub-emb-pgs", FileID: fileID, Source: "embedded", StreamIndex: 3,
			Format: "hdmv_pgs_subtitle", Language: "en", Title: "PGS",
		},
		{
			ID: "sub-ext-sup", FileID: fileID, Source: "external", StreamIndex: -1,
			Path: supPath, Format: "sup", Language: "zh-Hans", Title: "外挂PGS",
		},
	}
	if err := env.st.ReplaceMediaSubtitles(fileID, subs); err != nil {
		t.Fatalf("ReplaceMediaSubtitles: %v", err)
	}

	// 1. Embedded text subtitle extracts via ffmpeg and applies +1000ms offset!
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/v1/media/subtitles/sub-emb-text/vtt?offset_ms=1000", nil)
	env.svc.ServeSubtitleVTT(rec, req, "sub-emb-text", 1000)
	if rec.Code != http.StatusOK {
		t.Fatalf("embedded text subtitle status=%d body=%q", rec.Code, rec.Body.String())
	}
	if ct := rec.Header().Get("Content-Type"); ct != "text/vtt; charset=utf-8" {
		t.Fatalf("unexpected Content-Type: %q", ct)
	}
	body := rec.Body.String()
	if !strings.HasPrefix(body, "WEBVTT") || !strings.Contains(body, "00:00:02.000 --> 00:00:04.500") || !strings.Contains(body, "内封简体字幕测试") {
		t.Fatalf("unexpected extracted VTT body:\n%s", body)
	}

	// 2. Embedded bitmap subtitle returns 415 Unsupported Media Type.
	recPGS := httptest.NewRecorder()
	reqPGS := httptest.NewRequest(http.MethodGet, "/api/v1/media/subtitles/sub-emb-pgs/vtt", nil)
	env.svc.ServeSubtitleVTT(recPGS, reqPGS, "sub-emb-pgs", 0)
	if recPGS.Code != http.StatusUnsupportedMediaType {
		t.Fatalf("expected 415 for embedded PGS bitmap subtitle, got %d (%s)", recPGS.Code, recPGS.Body.String())
	}

	// 3. External .sup bitmap subtitle returns 415 Unsupported Media Type.
	recSup := httptest.NewRecorder()
	reqSup := httptest.NewRequest(http.MethodGet, "/api/v1/media/subtitles/sub-ext-sup/vtt", nil)
	env.svc.ServeSubtitleVTT(recSup, reqSup, "sub-ext-sup", 0)
	if recSup.Code != http.StatusUnsupportedMediaType {
		t.Fatalf("expected 415 for external .sup subtitle, got %d (%s)", recSup.Code, recSup.Body.String())
	}
}

func TestRemuxStream_HLSSessionBinding_ActiveStreamProtection_AndPlayInfoURLs(t *testing.T) {
	env := newTestMediaEnv(t, nil)
	ctx := context.Background()

	// Mock ffmpeg handles both fMP4 pipe remux (-f mp4 ... pipe:1) and HLS (-f hls ... index.m3u8).
	fakeFFmpeg := writeFakeFFmpegScript(t, t.TempDir(), `
mode=""
last=""
for arg in "$@"; do
  if [ "$arg" = "mp4" ]; then mode="mp4"; fi
  if [ "$arg" = "hls" ]; then mode="hls"; fi
  last="$arg"
done
if [ "$mode" = "mp4" ]; then
  printf '\000\000\000\024ftypiso5\000\000\000\000iso5'
  printf 'MOOF-REMUX-PAYLOAD-BYTES'
  exit 0
fi
if [ "$mode" = "hls" ]; then
  dir=$(dirname "$last")
  printf 'TSSEGMENTDATA' > "$dir/seg_00000.ts"
  printf '#EXTM3U\n#EXT-X-VERSION:3\n#EXT-X-TARGETDURATION:4\n#EXTINF:4.0,\nseg_00000.ts\n#EXT-X-ENDLIST\n' > "$last"
  exit 0
fi
exit 1
`)

	if _, err := env.cfgMgr.Modify(func(c *config.Config) error {
		c.Media.FFmpegPath = fakeFFmpeg
		c.Media.EnableTranscode = true
		c.Media.WebDAVEnabled = true
		c.Media.WebDAVUsername = "family"
		c.Media.WebDAVPassword = "secret"
		return nil
	}); err != nil {
		t.Fatalf("cfgMgr.Modify: %v", err)
	}

	// Verify RefreshCapabilities + WebDAVAuthMode transitions.
	capsCreds := env.svc.RefreshCapabilities()
	if !capsCreds.FFmpegAvailable || capsCreds.WebDAVAuthMode != "credentials" || capsCreds.WebDAVUsername != "family" || capsCreds.WebDAVPath != "/webdav/" {
		t.Fatalf("unexpected credentials capabilities: %+v", capsCreds)
	}

	movPath := filepath.Join(env.movieDir, "RemuxMovie (2024)", "RemuxMovie (2024) - 4K.mkv")
	writeSyntheticMKVWithChapters(t, movPath, 3840, 2160, 600000, 1024)
	if _, err := env.svc.ScanAll(ctx, false); err != nil {
		t.Fatalf("ScanAll: %v", err)
	}
	movies, _, _ := env.svc.QueryItems(store.MediaItemQuery{ItemType: "movie"})
	if len(movies) != 1 {
		t.Fatalf("expected 1 movie, got %d", len(movies))
	}
	movieID := movies[0].ID
	fileID := fileIDForPath(movPath)

	// 1. BuildPlayInfo populates BOTH DirectRemuxURL & HLSRemuxURL + profile_id on M3UURL!
	info, err := env.svc.BuildPlayInfo(ctx, movieID, "", "kids", "https://box.local:3000")
	if err != nil {
		t.Fatalf("BuildPlayInfo: %v", err)
	}
	if !info.CanRemux {
		t.Fatalf("expected CanRemux=true for MKV with ffmpeg available")
	}
	if !strings.HasPrefix(info.DirectRemuxURL, "https://box.local:3000/api/v1/media/remux/"+fileID+".mp4?token=") {
		t.Fatalf("unexpected DirectRemuxURL: %q", info.DirectRemuxURL)
	}
	if !strings.HasPrefix(info.HLSRemuxURL, "https://box.local:3000/api/v1/media/hls/"+fileID+"/index.m3u8?token=") {
		t.Fatalf("unexpected HLSRemuxURL: %q", info.HLSRemuxURL)
	}
	if !strings.Contains(info.M3UURL, "profile_id=kids") {
		t.Fatalf("expected M3UURL to include profile_id=kids, got %q", info.M3UURL)
	}

	// 2. FileBelongsToItem security helper.
	if !env.svc.FileBelongsToItem(fileID, movieID) {
		t.Fatalf("expected FileBelongsToItem=true for matching pair")
	}
	if env.svc.FileBelongsToItem(fileID, "other-item-id") {
		t.Fatalf("expected FileBelongsToItem=false for mismatched item")
	}

	// 3. AddItemToCollection does NOT overwrite/persist transient artwork onto collection.
	col, err := env.svc.SaveCollection(&model.MediaCollection{Name: "测试合集"}, nil)
	if err != nil {
		t.Fatalf("SaveCollection: %v", err)
	}
	if err := env.svc.AddItemToCollection(col.ID, movieID); err != nil {
		t.Fatalf("AddItemToCollection: %v", err)
	}
	rawCol, err := env.st.GetMediaCollectionRaw(col.ID)
	if err != nil {
		t.Fatalf("GetMediaCollectionRaw: %v", err)
	}
	if rawCol.PosterPath != "" || rawCol.BackdropPath != "" {
		t.Fatalf("AddItemToCollection must not persist transient artwork, got poster=%q backdrop=%q", rawCol.PosterPath, rawCol.BackdropPath)
	}

	// 4. ServeRemuxStream streams live fMP4 and registers active stream protection while streaming!
	bw := &blockingResponseWriter{
		header:      make(http.Header),
		writeCalled: make(chan struct{}),
		unblock:     make(chan struct{}),
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		req := httptest.NewRequest(http.MethodGet, "/api/v1/media/remux/"+fileID+".mp4", nil)
		env.svc.ServeRemuxStream(bw, req, fileID, 0, 0)
	}()
	<-bw.writeCalled
	if !env.svc.IsPathActivelyStreaming(movPath) {
		t.Errorf("expected IsPathActivelyStreaming==true during live fMP4 remux")
	}
	close(bw.unblock)
	<-done
	if bw.statusCode != http.StatusOK || bw.Header().Get("Content-Type") != "video/mp4" || !bytes.Contains(bw.body, []byte("MOOF-REMUX-PAYLOAD-BYTES")) {
		t.Fatalf("unexpected ServeRemuxStream response: status=%d ct=%q body=%q", bw.statusCode, bw.Header().Get("Content-Type"), string(bw.body))
	}

	// 5. ServeHLSPlaylist signs segments with session-scoped token (NOT caller stream token) + active stream protection!
	recHLS := httptest.NewRecorder()
	reqHLS := httptest.NewRequest(http.MethodGet, "/api/v1/media/hls/"+fileID+"/index.m3u8?token="+url.QueryEscape(info.StreamToken), nil)
	env.svc.ServeHLSPlaylist(recHLS, reqHLS, fileID, 0, info.StreamToken)
	if recHLS.Code != http.StatusOK {
		t.Fatalf("ServeHLSPlaylist status=%d body=%q", recHLS.Code, recHLS.Body.String())
	}
	playlist := recHLS.Body.String()
	var segLine string
	for _, line := range strings.Split(playlist, "\n") {
		line = strings.TrimSpace(line)
		if strings.HasPrefix(line, "session/") {
			segLine = line
			break
		}
	}
	if segLine == "" {
		t.Fatalf("expected rewritten session/ segment line in playlist:\n%s", playlist)
	}
	segURL, err := url.Parse(segLine)
	if err != nil {
		t.Fatalf("parse segment URI %q: %v", segLine, err)
	}
	parts := strings.Split(strings.TrimPrefix(segURL.Path, "session/"), "/")
	if len(parts) != 2 {
		t.Fatalf("unexpected segment path %q", segURL.Path)
	}
	sid := parts[0]
	segTok := segURL.Query().Get("token")
	if segTok == "" || segTok == info.StreamToken {
		t.Fatalf("segment token must be freshly minted session-bound token, got %q", segTok)
	}
	if !env.svc.VerifyScopeToken(segTok, "hls", sid) {
		t.Fatalf("segment token failed VerifyScopeToken(hls, %s)", sid)
	}
	if _, ok := env.svc.VerifyStreamToken(segTok, fileID); ok {
		t.Fatalf("HLS session token must NOT validate as a file stream token")
	}
	if !env.svc.SessionBelongsToFile(sid, fileID) {
		t.Fatalf("expected SessionBelongsToFile(%s, %s)==true", sid, fileID)
	}
	if env.svc.SessionBelongsToFile(sid, "other-file-id") {
		t.Fatalf("expected SessionBelongsToFile(%s, other-file-id)==false", sid)
	}
	if !env.svc.IsPathActivelyStreaming(movPath) {
		t.Fatalf("expected IsPathActivelyStreaming==true while HLS session is active")
	}

	// 6. Verify remaining WebDAVAuthMode branches (api_key, anonymous, locked).
	_, _ = env.cfgMgr.Modify(func(c *config.Config) error {
		c.Media.WebDAVUsername = ""
		c.Media.WebDAVPassword = ""
		c.Media.WebDAVAllowAnonymous = false
		c.Server.APIKey = "top-secret-key"
		return nil
	})
	if got := env.svc.Capabilities().WebDAVAuthMode; got != "api_key" {
		t.Fatalf("WebDAVAuthMode = %q, want api_key", got)
	}
	_, _ = env.cfgMgr.Modify(func(c *config.Config) error {
		c.Media.WebDAVAllowAnonymous = true
		return nil
	})
	if got := env.svc.Capabilities().WebDAVAuthMode; got != "anonymous" {
		t.Fatalf("WebDAVAuthMode = %q, want anonymous", got)
	}
	_, _ = env.cfgMgr.Modify(func(c *config.Config) error {
		c.Media.WebDAVAllowAnonymous = false
		c.Server.APIKey = ""
		return nil
	})
	if got := env.svc.Capabilities().WebDAVAuthMode; got != "locked" {
		t.Fatalf("WebDAVAuthMode = %q, want locked", got)
	}
}

func TestSymlinkContainmentSecurity(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symlink containment test uses Unix symlinks")
	}
	env := newTestMediaEnv(t, nil)

	// Prepare an external forbidden secret file outside all roots, a DataDir config file,
	// and a legitimate download directory configured in DownloadPlan.Movie.SavePath.
	outsideDir := t.TempDir()
	outsideSecret := filepath.Join(outsideDir, "secret.txt")
	if err := os.WriteFile(outsideSecret, []byte("TOP-SECRET"), 0o644); err != nil {
		t.Fatal(err)
	}
	dataSecret := filepath.Join(env.dataDir, "velabox.yaml")
	downloadDir := filepath.Join(env.rootDir, "downloads", "movies")
	if err := os.MkdirAll(downloadDir, 0o755); err != nil {
		t.Fatal(err)
	}
	dlVideo := filepath.Join(downloadDir, "LegitSoftlink.mp4")
	writeSyntheticMP4(t, dlVideo, 1920, 1080, 1200, 256)

	if _, err := env.cfgMgr.Modify(func(c *config.Config) error {
		c.QBittorrent.DownloadPlan.Movie.SavePath = downloadDir
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	movDir := filepath.Join(env.movieDir, "SymlinkCheck (2024)")
	if err := os.MkdirAll(movDir, 0o755); err != nil {
		t.Fatal(err)
	}
	evilDataLink := filepath.Join(movDir, "evil_data.mp4")
	evilOutsideLink := filepath.Join(movDir, "evil_outside.mp4")
	evilSubLink := filepath.Join(movDir, "evil_sub.srt")
	evilArtLink := filepath.Join(movDir, "evil_poster.jpg")
	goodSoftLink := filepath.Join(movDir, "good_softlink.mp4")

	if err := os.Symlink(dataSecret, evilDataLink); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outsideSecret, evilOutsideLink); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(dataSecret, evilSubLink); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(dataSecret, evilArtLink); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(dlVideo, goodSoftLink); err != nil {
		t.Fatal(err)
	}

	cfg := env.cfgMgr.ReadOnly()
	if isSafeMediaPath(evilDataLink, cfg) {
		t.Fatalf("symlink pointing into DataDir MUST be denied")
	}
	if isSafeMediaPath(evilOutsideLink, cfg) {
		t.Fatalf("symlink pointing outside configured roots MUST be denied")
	}
	if !isSafeMediaPath(goodSoftLink, cfg) {
		t.Fatalf("legitimate softlink pointing to configured download root MUST be allowed")
	}

	// Manually inject malicious rows into SQLite to verify HTTP serving handlers enforce containment!
	if err := env.st.UpsertMediaFile(&model.MediaFile{
		ID: "mf-evil-data", ItemID: "mov-evil", Path: evilDataLink, Size: 100, Container: "mp4",
	}); err != nil {
		t.Fatal(err)
	}
	if err := env.st.ReplaceMediaSubtitles("mf-evil-data", []model.MediaSubtitle{{
		ID: "sub-evil-data", FileID: "mf-evil-data", Source: "external", StreamIndex: -1, Path: evilSubLink, Format: "srt",
	}}); err != nil {
		t.Fatal(err)
	}

	// DirectStream -> 403
	recDS := httptest.NewRecorder()
	env.svc.ServeDirectStream(recDS, httptest.NewRequest(http.MethodGet, "/api/v1/media/stream/mf-evil-data", nil), "mf-evil-data")
	if recDS.Code != http.StatusForbidden {
		t.Fatalf("ServeDirectStream symlink escape status = %d, want 403", recDS.Code)
	}

	// RemuxStream -> 403
	recRM := httptest.NewRecorder()
	env.svc.ServeRemuxStream(recRM, httptest.NewRequest(http.MethodGet, "/api/v1/media/remux/mf-evil-data.mp4", nil), "mf-evil-data", 0, 0)
	if recRM.Code != http.StatusForbidden {
		t.Fatalf("ServeRemuxStream symlink escape status = %d, want 403", recRM.Code)
	}

	// SubtitleVTT -> 403
	recSubVTT := httptest.NewRecorder()
	env.svc.ServeSubtitleVTT(recSubVTT, httptest.NewRequest(http.MethodGet, "/api/v1/media/subtitles/sub-evil-data/vtt", nil), "sub-evil-data", 0)
	if recSubVTT.Code != http.StatusForbidden {
		t.Fatalf("ServeSubtitleVTT symlink escape status = %d, want 403", recSubVTT.Code)
	}

	// SubtitleRaw -> 403
	recSubRaw := httptest.NewRecorder()
	env.svc.ServeSubtitleRaw(recSubRaw, httptest.NewRequest(http.MethodGet, "/api/v1/media/subtitles/sub-evil-data/raw", nil), "sub-evil-data")
	if recSubRaw.Code != http.StatusForbidden {
		t.Fatalf("ServeSubtitleRaw symlink escape status = %d, want 403", recSubRaw.Code)
	}

	// ArtworkManager.ReadLocal -> error
	if _, _, _, err := env.svc.Artwork().ReadLocal(evilArtLink); err == nil {
		t.Fatalf("ArtworkManager.ReadLocal MUST deny symlink pointing into DataDir")
	}

	// Scanner skips evil symlinks while indexing legitimate softlink to download root!
	st, err := env.svc.ScanAll(context.Background(), false)
	if err != nil {
		t.Fatalf("ScanAll: %v", err)
	}
	if st.ScannedFiles != 1 {
		t.Fatalf("expected scanner to index only the 1 safe softlink and skip evil symlinks, got ScannedFiles=%d", st.ScannedFiles)
	}

	// Verify an explicitly configured media root strictly nested inside DataDir is permitted,
	// while files in DataDir itself (e.g. velabox.db/config.yaml) remain unconditionally denied.
	nestedRoot := filepath.Join(env.dataDir, "nested_media", "movies")
	nestedFile := filepath.Join(nestedRoot, "Inside.mp4")
	writeSyntheticMP4(t, nestedFile, 1280, 720, 600, 128)
	nestedCfg := config.Default()
	nestedCfg.Server.DataDir = env.dataDir
	nestedCfg.Organizer.MoviePath = nestedRoot
	if !isSafeMediaPath(nestedFile, nestedCfg) {
		t.Fatalf("expected media file under explicitly configured nested root inside DataDir to be allowed")
	}
	if isSafeMediaPath(dataSecret, nestedCfg) {
		t.Fatalf("DataDir root config file MUST remain denied even when a nested media root exists")
	}
}

func TestWatchProgressCoalescer_RaceFreeWithSetWatchFlagsAndInFlight(t *testing.T) {
	env := newTestMediaEnv(t, nil)
	ctx := context.Background()

	movPath := filepath.Join(env.movieDir, "RaceMovie (2024)", "RaceMovie (2024).mp4")
	writeSyntheticMP4(t, movPath, 1920, 1080, 3600, 256)
	if _, err := env.svc.ScanAll(ctx, false); err != nil {
		t.Fatalf("ScanAll: %v", err)
	}
	movies, _, _ := env.svc.QueryItems(store.MediaItemQuery{ItemType: "movie"})
	itemID := movies[0].ID
	fileID := fileIDForPath(movPath)

	// Hammer RecordProgress, FlushPendingProgress, SetWatchFlags, and overlay reads concurrently under -race.
	var wg sync.WaitGroup
	tr := true
	wg.Add(4)
	go func() {
		defer wg.Done()
		for i := 1; i <= 40; i++ {
			_, _ = env.svc.RecordProgress("default", itemID, fileID, int64(i*5000), 3_600_000, "timeupdate")
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 20; i++ {
			_ = env.svc.FlushPendingProgress()
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 15; i++ {
			_, _ = env.svc.SetWatchFlags("default", itemID, nil, &tr, &tr, &tr)
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 20; i++ {
			_, _ = env.svc.GetHub(ctx, "default")
		}
	}()
	wg.Wait()

	// Final explicit SetWatchFlags followed by a FlushPendingProgress must preserve all flags.
	if _, err := env.svc.SetWatchFlags("default", itemID, nil, &tr, &tr, &tr); err != nil {
		t.Fatalf("SetWatchFlags: %v", err)
	}
	if err := env.svc.FlushPendingProgress(); err != nil {
		t.Fatalf("FlushPendingProgress: %v", err)
	}
	ws, err := env.st.GetMediaWatchState("default", itemID)
	if err != nil {
		t.Fatalf("GetMediaWatchState: %v", err)
	}
	if !ws.Favorited || !ws.InWatchlist || !ws.KeepForever {
		t.Fatalf("explicit watch flags were clobbered: %+v", ws)
	}
}

func TestScanAll_MissingGraceWindow_CustomLibPrune_AndEmbyMirror(t *testing.T) {
	env := newTestMediaEnv(t, nil)
	ctx := context.Background()

	// Ensure Emby-free mode is active.
	_, _ = env.cfgMgr.Modify(func(c *config.Config) error {
		c.Emby.Enabled = false
		c.Emby.APIKey = ""
		return nil
	})

	customDir := filepath.Join(env.rootDir, "media", "custom4k")
	customMovie := filepath.Join(customDir, "Avatar (2009)", "Avatar (2009).mp4")
	writeSyntheticMP4(t, customMovie, 3840, 2160, 9720, 256)

	movPath := filepath.Join(env.movieDir, "Tenet (2020)", "Tenet (2020).mp4")
	writeSyntheticMP4(t, movPath, 1920, 1080, 9000, 256)

	_, _ = env.cfgMgr.Modify(func(c *config.Config) error {
		c.Media.CustomLibraries = []config.MediaLibraryConfig{{
			ID: "lib-custom-4k", Name: "4K精选", MediaType: "movie", Paths: []string{customDir}, Enabled: true,
		}}
		return nil
	})

	if _, err := env.svc.ScanAll(ctx, false); err != nil {
		t.Fatalf("ScanAll #1: %v", err)
	}

	// Verify Emby-free mirror populated emby_items!
	mirrored, err := env.st.ListEmbyItems("", 50)
	if err != nil {
		t.Fatalf("ListEmbyItems: %v", err)
	}
	if len(mirrored) != 2 {
		t.Fatalf("expected 2 mirrored emby_items in Emby-free mode, got %d: %+v", len(mirrored), mirrored)
	}

	// Record watch state on Tenet, delete file from disk, and verify default 48h grace window preserves item & watch state!
	tenetItems, _, _ := env.svc.QueryItems(store.MediaItemQuery{LibraryID: "lib-movies", ItemType: "movie"})
	if len(tenetItems) != 1 {
		t.Fatalf("expected 1 movie in lib-movies, got %d", len(tenetItems))
	}
	tr := true
	if _, err := env.svc.SetWatchFlags("default", tenetItems[0].ID, &tr, &tr, nil, nil); err != nil {
		t.Fatalf("SetWatchFlags: %v", err)
	}
	if err := os.Remove(movPath); err != nil {
		t.Fatalf("remove Tenet: %v", err)
	}
	stGrace, err := env.svc.ScanAll(ctx, false)
	if err != nil {
		t.Fatalf("ScanAll grace: %v", err)
	}
	if stGrace.MissingFiles != 1 {
		t.Fatalf("expected 1 missing file marked during grace scan, got %+v", stGrace)
	}
	// Item & watch state must STILL exist during 48h grace window!
	preserved, err := env.st.GetMediaItem(tenetItems[0].ID, "default")
	if err != nil || preserved.WatchState == nil || !preserved.WatchState.Favorited {
		t.Fatalf("expected item & watch state preserved during 48h grace window, got item=%+v err=%v", preserved, err)
	}

	// Force rescan (grace = 0) prunes missing item immediately AND updates mirrored emby_items!
	if _, err := env.svc.ScanAllWithOptions(ctx, false, true); err != nil {
		t.Fatalf("ScanAllWithOptions force: %v", err)
	}
	if _, err := env.st.GetMediaItem(tenetItems[0].ID, "default"); err == nil {
		t.Fatalf("expected force scan (grace=0) to prune missing item immediately")
	}
	mirroredAfterPrune, _ := env.st.ListEmbyItems("", 50)
	if len(mirroredAfterPrune) != 1 {
		t.Fatalf("expected mirrored emby_items updated to 1 after prune, got %d", len(mirroredAfterPrune))
	}

	// Verify WebDAVRoots caches custom library, then removing custom library prunes it & invalidates WebDAVRoots cache!
	rootsBefore := env.svc.WebDAVRoots()
	hasCustomRoot := false
	for _, r := range rootsBefore {
		if r.Dir == filepath.Clean(customDir) {
			hasCustomRoot = true
		}
	}
	if !hasCustomRoot {
		t.Fatalf("expected custom library in WebDAVRoots, got %+v", rootsBefore)
	}

	_, _ = env.cfgMgr.Modify(func(c *config.Config) error {
		c.Media.CustomLibraries = nil
		return nil
	})
	libsAfter, err := env.svc.SyncConfiguredLibraries()
	if err != nil {
		t.Fatalf("SyncConfiguredLibraries after removal: %v", err)
	}
	for _, l := range libsAfter {
		if l.ID == "lib-custom-4k" {
			t.Fatalf("removed custom library lib-custom-4k should have been pruned")
		}
	}
	rootsAfter := env.svc.WebDAVRoots()
	for _, r := range rootsAfter {
		if r.Dir == filepath.Clean(customDir) {
			t.Fatalf("cached WebDAVRoots was not invalidated after SyncConfiguredLibraries removal")
		}
	}
}

func TestHydrateItem_CrossLibraryTMDBIsolation_DuplicateMerge_AndTMDBTVCache(t *testing.T) {
	var tvDetailHits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/3/search/movie":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"results": []map[string]any{{
					"id": 27205, "title": "盗梦空间", "original_title": "Inception",
					"release_date": "2010-07-16", "popularity": 95.0,
				}},
			})
		case "/3/movie/27205":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id": 27205, "imdb_id": "tt1375666", "title": "盗梦空间",
				"original_title": "Inception", "release_date": "2010-07-16",
				"vote_average": 8.8, "overview": "梦境盗窃",
			})
		case "/3/tv/126308":
			tvDetailHits.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id": 126308, "name": "幕府将军", "original_name": "Shōgun",
				"first_air_date": "2024-02-27", "vote_average": 8.7, "overview": "战国史诗",
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	env := newTestMediaEnv(t, srv)
	ctx := context.Background()

	// 1. Same TMDB movie in two distinct libraries MUST stay isolated per library (Arch P1-2)!
	customDir := filepath.Join(env.rootDir, "media", "hdr_movies")
	_, _ = env.cfgMgr.Modify(func(c *config.Config) error {
		c.Media.CustomLibraries = []config.MediaLibraryConfig{{
			ID: "lib-custom-hdr", Name: "HDR专库", MediaType: "movie", Paths: []string{customDir}, Enabled: true,
		}}
		return nil
	})
	m1 := filepath.Join(env.movieDir, "Inception (2010)", "Inception (2010).mp4")
	m2 := filepath.Join(customDir, "Inception (2010)", "Inception (2010) 4K.mp4")
	writeSyntheticMP4(t, m1, 1920, 1080, 8880, 256)
	writeSyntheticMP4(t, m2, 3840, 2160, 8880, 256)
	_ = WriteMovieNFO(strings.TrimSuffix(m1, ".mp4")+".nfo", NFOMetadata{Title: "盗梦空间", Year: "2010", TMDBID: "27205"})
	_ = WriteMovieNFO(strings.TrimSuffix(m2, ".mp4")+".nfo", NFOMetadata{Title: "盗梦空间", Year: "2010", TMDBID: "27205"})

	// Also add an unmatched duplicate of Inception in lib-movies (different localized filename, no NFO) to test HydrateItem merge (Arch P1-3)!
	mDup := filepath.Join(env.movieDir, "Inception Special (2010)", "Inception (2010) - IMAX.mp4")
	writeSyntheticMP4(t, mDup, 3840, 2160, 8880, 256)
	_ = WriteMovieNFO(strings.TrimSuffix(mDup, ".mp4")+".nfo", NFOMetadata{Title: "Inception", Year: "2010"})

	if _, err := env.svc.ScanAll(ctx, false); err != nil {
		t.Fatalf("ScanAll: %v", err)
	}

	// Verify both libraries have their own isolated movie entry.
	inStd, _, _ := env.svc.QueryItems(store.MediaItemQuery{LibraryID: "lib-movies", ItemType: "movie"})
	inCustom, _, _ := env.svc.QueryItems(store.MediaItemQuery{LibraryID: "lib-custom-hdr", ItemType: "movie"})
	if len(inCustom) != 1 {
		t.Fatalf("expected 1 isolated movie in lib-custom-hdr, got %d", len(inCustom))
	}
	if len(inStd) != 2 {
		t.Fatalf("expected 2 movies in lib-movies before hydration merge, got %d", len(inStd))
	}

	// Hydrate the unmatched duplicate -> resolves TMDB 27205 -> merges into canonical lib-movies item!
	var dupID string
	for _, it := range inStd {
		if it.TMDBID == "" {
			dupID = it.ID
		}
	}
	if dupID == "" {
		t.Fatalf("expected unmatched duplicate item in lib-movies")
	}
	merged, err := env.svc.HydrateItem(ctx, dupID)
	if err != nil {
		t.Fatalf("HydrateItem duplicate merge: %v", err)
	}
	if len(merged.Files) != 2 {
		t.Fatalf("expected merged canonical movie to own both files, got %d files", len(merged.Files))
	}
	inStdAfter, _, _ := env.svc.QueryItems(store.MediaItemQuery{LibraryID: "lib-movies", ItemType: "movie"})
	if len(inStdAfter) != 1 {
		t.Fatalf("expected 1 canonical movie in lib-movies after merge, got %d", len(inStdAfter))
	}
	// Custom library entry MUST still remain untouched!
	inCustomAfter, _, _ := env.svc.QueryItems(store.MediaItemQuery{LibraryID: "lib-custom-hdr", ItemType: "movie"})
	if len(inCustomAfter) != 1 {
		t.Fatalf("expected lib-custom-hdr movie unaffected by lib-movies merge, got %d", len(inCustomAfter))
	}

	// 2. TMDBClient.GetTVDetails SQLite kv_cache check (Perf P1-7):
	// Two calls across distinct TMDBClient instances share the 24h kv_cache -> 1 HTTP call!
	d1, err := env.tmdb.GetTVDetails(ctx, "126308")
	if err != nil || d1 == nil || d1.Name != "幕府将军" {
		t.Fatalf("GetTVDetails #1: d=%+v err=%v", d1, err)
	}
	tmdb2 := ai.NewTMDBClient(env.cfgMgr, srv.Client())
	tmdb2.SetStore(env.st)
	d2, err := tmdb2.GetTVDetails(ctx, "126308")
	if err != nil || d2 == nil || d2.Name != "幕府将军" {
		t.Fatalf("GetTVDetails #2 (kv_cache): d=%+v err=%v", d2, err)
	}
	if tvDetailHits.Load() != 1 {
		t.Fatalf("expected GetTVDetails kv_cache hit across clients (1 HTTP call), got %d", tvDetailHits.Load())
	}
	// GetTVDetailsFresh forces a live upstream fetch.
	if _, err := tmdb2.GetTVDetailsFresh(ctx, "126308"); err != nil {
		t.Fatalf("GetTVDetailsFresh: %v", err)
	}
	if tvDetailHits.Load() != 2 {
		t.Fatalf("expected GetTVDetailsFresh to bypass cache (2 HTTP calls), got %d", tvDetailHits.Load())
	}
}

func TestConcurrentScanPlaybackAndSpaceGuardEviction_Race(t *testing.T) {
	env := newTestMediaEnv(t, nil)
	env.svc.progressFlushInterval = 20 * time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	env.svc.Start(ctx)

	// Seed several watched & protected movies.
	var paths []string
	for i := 1; i <= 4; i++ {
		p := filepath.Join(env.movieDir, fmt.Sprintf("Film %d (202%d)", i, i), fmt.Sprintf("Film %d (202%d).mp4", i, i))
		writeSyntheticMP4(t, p, 1920, 1080, 5400, 4096)
		writeFakeJPEG(t, filepath.Join(filepath.Dir(p), "poster.jpg"), byte(i))
		paths = append(paths, p)
	}
	if _, err := env.svc.ScanAll(ctx, false); err != nil {
		t.Fatalf("initial ScanAll: %v", err)
	}

	movies, _, _ := env.svc.QueryItems(store.MediaItemQuery{ItemType: "movie"})
	if len(movies) != 4 {
		t.Fatalf("expected 4 movies, got %d", len(movies))
	}

	// Mark Film 1 keep_forever, Film 2 in_watchlist, Film 3 watched (evictable unless actively streaming).
	tr := true
	_, _ = env.svc.SetWatchFlags("default", movies[0].ID, &tr, nil, nil, &tr)
	_, _ = env.svc.SetWatchFlags("default", movies[1].ID, &tr, nil, &tr, nil)
	_, _ = env.svc.SetWatchFlags("default", movies[2].ID, &tr, nil, nil, nil)

	_, mockDev, _, _, _, err := storage.FileLinkInfo(paths[0])
	if err != nil || mockDev == 0 {
		mockDev = 777
	}
	sg := storage.NewSpaceGuard(env.cfgMgr, env.st, nil, env.svc)
	sg.SetNowFunc(func() time.Time { return time.Now().Add(60 * 24 * time.Hour) })
	sg.SetStatFSFunc(func(path string) (storage.FSUsage, error) {
		return storage.FSUsage{
			TotalBytes:  1000 * 1024 * 1024,
			UsedBytes:   975 * 1024 * 1024,
			FreeBytes:   25 * 1024 * 1024,
			UsedPercent: 97.5,
			DeviceID:    mockDev,
		}, nil
	})
	sg.SetFileLinkFunc(func(path string) (int64, uint64, uint64, uint64, time.Time, error) {
		fi, err := os.Stat(path)
		if err != nil {
			return 0, 0, 0, 0, time.Time{}, err
		}
		return fi.Size(), mockDev, 1, 1, time.Now().Add(-30 * 24 * time.Hour), nil
	})

	_, _ = env.cfgMgr.Modify(func(c *config.Config) error {
		c.StorageGuard.Enabled = true
		c.StorageGuard.DryRun = true
		c.StorageGuard.CleanWatchedMedia = true
		c.StorageGuard.MinWatchedAgeDays = 0
		c.StorageGuard.ProtectFavorites = true
		return nil
	})

	var wg sync.WaitGroup
	// Goroutine 1: Concurrent scans
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 6; i++ {
			_, _ = env.svc.ScanAll(ctx, false)
		}
	}()
	// Goroutine 2: Concurrent direct streaming & artwork requests
	wg.Add(1)
	go func() {
		defer wg.Done()
		fid := fileIDForPath(paths[2])
		for i := 0; i < 12; i++ {
			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodGet, "/api/v1/media/stream/"+fid, nil)
			req.Header.Set("Range", "bytes=0-127")
			env.svc.ServeDirectStream(rec, req, fid)

			recArt := httptest.NewRecorder()
			reqArt := httptest.NewRequest(http.MethodGet, "/api/v1/media/artwork/"+movies[0].ID+"/poster", nil)
			env.svc.ServeArtwork(recArt, reqArt, movies[0].ID, "poster", "w500")
		}
	}()
	// Goroutine 3: Concurrent progress heartbeats & flag toggles
	wg.Add(1)
	go func() {
		defer wg.Done()
		fid := fileIDForPath(paths[3])
		for i := 1; i <= 15; i++ {
			_, _ = env.svc.RecordProgress("default", movies[3].ID, fid, int64(i*10_000), 5_400_000, "timeupdate")
			if i%5 == 0 {
				_, _ = env.svc.GetDetail(ctx, movies[3].ID, "default", "http://nas.local:3000")
			}
		}
	}()
	// Goroutine 4: Concurrent SpaceGuard cleanup dry-runs
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 6; i++ {
			rep, err := sg.RunCleanup(ctx, "auto", true, true)
			if err != nil && err != storage.ErrAlreadyRunning {
				t.Errorf("SpaceGuard RunCleanup unexpected error: %v", err)
			}
			if rep != nil && i == 0 {
				// Confirm skipped_protected audit records are emitted thanks to ListAllEvictionCandidates!
				sawProtected := false
				for _, it := range rep.Items {
					if it.Action == "skipped_protected" {
						sawProtected = true
						break
					}
				}
				if !sawProtected {
					t.Errorf("expected SpaceGuard dry-run to emit skipped_protected for locked/watchlist items, items=%+v", rep.Items)
				}
			}
		}
	}()
	wg.Wait()
}

func TestProbeMKV_SharedEBMLBudget(t *testing.T) {
	// Construct a nested EBML chapters buffer with many atoms; shared budget must cap total visits at mkvMaxElements.
	var atoms bytes.Buffer
	atom := makeEBMLElem(mkvIDChapterAtom, makeEBMLElem(mkvIDChapterDisplay, makeEBMLString(mkvIDChapString, "Ch")))
	for i := 0; i < 3000; i++ {
		atoms.Write(atom)
	}
	budget := 0
	visits := 0
	walkEBMLBytes(atoms.Bytes(), 0, &budget, func(id uint32, body []byte) {
		visits++
		walkEBMLBytes(body, 1, &budget, func(_ uint32, inner []byte) {
			visits++
			walkEBMLBytes(inner, 2, &budget, func(_ uint32, _ []byte) {
				visits++
			})
		})
	})
	if budget > mkvMaxElements || visits > mkvMaxElements {
		t.Fatalf("shared EBML budget exceeded mkvMaxElements=%d: budget=%d visits=%d", mkvMaxElements, budget, visits)
	}
	if budget != mkvMaxElements {
		t.Fatalf("expected budget to saturate cleanly at %d, got %d", mkvMaxElements, budget)
	}
}

func TestSharedRootSecondaryCategoryAutoPartitionAndSelfHeal(t *testing.T) {
	tmp := t.TempDir()
	sharedRoot := filepath.Join(tmp, "media")
	movieFile := filepath.Join(sharedRoot, "华语电影", "流浪地球2 (2023)", "流浪地球2 (2023).mp4")
	tvFile := filepath.Join(sharedRoot, "国产剧", "三体 (2023)", "Season 1", "三体 - S01E01.mp4")
	animeFile := filepath.Join(sharedRoot, "动漫", "全职法师 (2016)", "Season 1", "全职法师 - S01E01.mp4")
	eduFile := filepath.Join(sharedRoot, "教育", "数学课", "01.mp4")
	unknownFile := filepath.Join(sharedRoot, "未识别", "random.mp4")
	for _, f := range []string{movieFile, tvFile, animeFile, eduFile, unknownFile} {
		writeSyntheticMP4(t, f, 1920, 1080, 120, 256)
	}

	cfgPath := filepath.Join(tmp, "config.yaml")
	cfgMgr, err := config.NewManager(cfgPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cfgMgr.Modify(func(c *config.Config) error {
		c.Server.DataDir = filepath.Join(tmp, "data")
		c.Organizer.MoviePath = sharedRoot
		c.Organizer.TVPath = sharedRoot
		c.Organizer.AnimePath = sharedRoot
		c.Organizer.EducationPath = filepath.Join(sharedRoot, "教育")
		c.Organizer.UnknownPath = filepath.Join(sharedRoot, "未识别")
		c.Media.Enabled = true
		c.Media.WriteNFO = false
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	st, err := store.Open(filepath.Join(tmp, "data", "velabox.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()

	// Seed a stale phantom movie item with zero media_files (simulating pre-partition DB state).
	if err := st.UpsertMediaLibrary(&model.MediaLibrary{
		ID: "lib-movies", Name: "电影", MediaType: "movie", Paths: []string{sharedRoot}, Enabled: true,
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.UpsertMediaItem(&model.MediaItem{
		ID: "phantom-mov-1", LibraryID: "lib-movies", ItemType: "movie", Title: "三体", Year: "2023",
	}); err != nil {
		t.Fatal(err)
	}

	svc := NewService(cfgMgr, st, nil, nil)
	defer func() { _ = svc.Close() }()

	status, err := svc.ScanAll(context.Background(), false)
	if err != nil {
		t.Fatalf("ScanAll failed: %v", err)
	}
	// Exactly 4 valid files scanned (movie + tv + anime + edu); unknown skipped; NO 3x scanning!
	if status.ScannedFiles != 4 {
		t.Fatalf("expected exactly 4 scanned files across partitioned roots, got %d", status.ScannedFiles)
	}

	libs, err := st.ListMediaLibraries()
	if err != nil {
		t.Fatal(err)
	}
	byID := make(map[string]model.MediaLibrary, len(libs))
	for _, l := range libs {
		byID[l.ID] = l
	}
	if byID["lib-movies"].ItemCount != 1 || byID["lib-tv"].ItemCount != 1 || byID["lib-anime"].ItemCount != 1 || byID["lib-education"].ItemCount != 1 {
		t.Fatalf("expected exact 1 item per partitioned library, got libs=%+v", byID)
	}
	// Phantom zero-file movie row must be self-healed!
	if _, err := st.GetMediaItem("phantom-mov-1", "default"); err == nil {
		t.Fatalf("expected phantom zero-file item to be pruned on self-heal")
	}

	// Verify fast CTE size_desc & smart collections work cleanly!
	cols, err := svc.ListCollections("default")
	if err != nil {
		t.Fatalf("ListCollections failed: %v", err)
	}
	if len(cols) < 4 {
		t.Fatalf("expected 4 smart collections, got %d", len(cols))
	}
}

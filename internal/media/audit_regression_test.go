package media

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"

	"velabox/internal/config"
	"velabox/internal/model"
	"velabox/internal/store"
)

func TestEnsureVideoItemDoesNotCollapseEducationLessons(t *testing.T) {
	env := newTestMediaEnv(t, nil)
	courseDir := filepath.Join(env.eduDir, "数学", "奥数精讲")
	if err := os.MkdirAll(courseDir, 0o755); err != nil {
		t.Fatalf("mkdir course: %v", err)
	}
	lessons := []string{"Lesson01.mp4", "Lesson02.mp4", "Lesson03.mp4"}
	for _, name := range lessons {
		p := filepath.Join(courseDir, name)
		if err := os.WriteFile(p, []byte("video-lesson-"+name), 0o644); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
		err := env.svc.IndexOrganizedFile(context.Background(), model.OrganizeRecord{
			SourcePath:   p,
			TargetPath:   p,
			Title:        "奥数精讲",
			MediaType:    model.MediaTypeOther,
			TransferMode: "hardlink",
		}, model.AIAnalysisResult{
			Title:     "奥数精讲",
			MediaType: model.MediaTypeOther,
		})
		if err != nil {
			t.Fatalf("IndexOrganizedFile %s: %v", name, err)
		}
	}

	items, total, err := env.st.QueryMediaItems(store.MediaItemQuery{
		ItemType: "video",
		Limit:    50,
	})
	if err != nil {
		t.Fatalf("QueryMediaItems: %v", err)
	}
	if total != 3 || len(items) != 3 {
		t.Fatalf("expected 3 distinct video media_items for 3 lessons, got total=%d len=%d", total, len(items))
	}
}

func TestIndexOrganizedFileDeletesVanishedMovedSource(t *testing.T) {
	env := newTestMediaEnv(t, nil)
	srcPath := filepath.Join(env.eduDir, "Inception.2010.1080p.mkv")
	if err := os.WriteFile(srcPath, []byte("inception-video-bytes"), 0o644); err != nil {
		t.Fatalf("write src: %v", err)
	}
	if _, err := env.svc.ScanAll(context.Background(), false); err != nil {
		t.Fatalf("initial scan: %v", err)
	}
	if _, err := env.st.GetMediaFileByPath(srcPath); err != nil {
		t.Fatalf("expected source file indexed before move: %v", err)
	}

	dstDir := filepath.Join(env.movieDir, "Inception (2010)")
	if err := os.MkdirAll(dstDir, 0o755); err != nil {
		t.Fatalf("mkdir dst: %v", err)
	}
	dstPath := filepath.Join(dstDir, "Inception (2010).mkv")
	if err := os.Rename(srcPath, dstPath); err != nil {
		t.Fatalf("rename: %v", err)
	}

	err := env.svc.IndexOrganizedFile(context.Background(), model.OrganizeRecord{
		SourcePath:   srcPath,
		TargetPath:   dstPath,
		Title:        "Inception",
		Year:         "2010",
		MediaType:    model.MediaTypeMovie,
		TransferMode: "move",
	}, model.AIAnalysisResult{
		Title:     "Inception",
		Year:      "2010",
		MediaType: model.MediaTypeMovie,
	})
	if err != nil {
		t.Fatalf("IndexOrganizedFile: %v", err)
	}

	if _, err := env.st.GetMediaFileByPath(srcPath); err == nil {
		t.Fatalf("expected vanished moved source %s to be deleted immediately from media_files", srcPath)
	}
	if _, err := env.st.GetMediaFileByPath(dstPath); err != nil {
		t.Fatalf("expected moved target %s indexed in media_files: %v", dstPath, err)
	}
}

func TestGetHubEnabledAndScanCompleteHookAndMissingTMDBWarning(t *testing.T) {
	env := newTestMediaEnv(t, nil)

	hub, err := env.svc.GetHub(context.Background(), "")
	if err != nil {
		t.Fatalf("GetHub enabled: %v", err)
	}
	if !hub.Enabled {
		t.Fatalf("expected Hub.Enabled == true when Media.Enabled == true")
	}

	if _, err := env.cfgMgr.Modify(func(c *config.Config) error {
		c.TMDB.APIKey = ""
		return nil
	}); err != nil {
		t.Fatalf("clear tmdb key: %v", err)
	}

	var hookCalls atomic.Int32
	env.svc.SetOnScanComplete(func() {
		hookCalls.Add(1)
	})

	st, err := env.svc.ScanAll(context.Background(), true)
	if err != nil {
		t.Fatalf("ScanAll(hydrate=true): %v", err)
	}
	if hookCalls.Load() != 1 {
		t.Fatalf("expected onScanComplete hook called once, got %d", hookCalls.Load())
	}
	hasTMDBWarn := false
	for _, w := range st.Warnings {
		if strings.Contains(w, "TMDB API Key") {
			hasTMDBWarn = true
		}
	}
	if !hasTMDBWarn {
		t.Fatalf("expected missing TMDB API Key warning in ScanStatus.Warnings, got %+v", st.Warnings)
	}

	if _, err := env.cfgMgr.Modify(func(c *config.Config) error {
		c.Media.Enabled = false
		return nil
	}); err != nil {
		t.Fatalf("disable media: %v", err)
	}
	hubDisabled, err := env.svc.GetHub(context.Background(), "")
	if err != nil {
		t.Fatalf("GetHub disabled: %v", err)
	}
	if hubDisabled.Enabled {
		t.Fatalf("expected Hub.Enabled == false when Media.Enabled == false")
	}
}

func TestServeArtwork_VideoThumbnailFallbackForEpisodesMoviesAndSeries(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX shell mock ffmpeg script requires Unix")
	}

	env := newTestMediaEnv(t, nil)

	// Create a short-drama series with 2 episodes and ZERO local artwork / NFO.
	sDir := filepath.Join(env.animeDir, "持械入宋 (2026)", "Season 1")
	if err := os.MkdirAll(sDir, 0o755); err != nil {
		t.Fatal(err)
	}
	ep1Path := filepath.Join(sDir, "持械入宋 - S01E01 - 第1集.mp4")
	ep2Path := filepath.Join(sDir, "持械入宋 - S01E02 - 第2集.mp4")
	if err := os.WriteFile(ep1Path, bytes.Repeat([]byte("1"), 2048), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(ep2Path, bytes.Repeat([]byte("2"), 2048), 0o644); err != nil {
		t.Fatal(err)
	}

	if _, err := env.svc.ScanAll(context.Background(), false); err != nil {
		t.Fatalf("ScanAll: %v", err)
	}

	seriesList, _, err := env.st.QueryMediaItems(store.MediaItemQuery{ItemType: "series", Limit: 10})
	if err != nil || len(seriesList) != 1 {
		t.Fatalf("query series: err=%v len=%d", err, len(seriesList))
	}
	seriesID := seriesList[0].ID
	eps, err := env.st.ListSeriesEpisodes(seriesID, "default")
	if err != nil || len(eps) != 2 {
		t.Fatalf("ListSeriesEpisodes: err=%v len=%d", err, len(eps))
	}

	// 1. Without FFmpeg: episode still and series poster return 404 (graceful miss).
	recMiss := httptest.NewRecorder()
	env.svc.ServeArtwork(recMiss, httptest.NewRequest(http.MethodGet, "/api/v1/media/artwork/"+eps[0].ID+"/still", nil), eps[0].ID, "still", "w780")
	if recMiss.Code != http.StatusNotFound {
		t.Fatalf("expected 404 without local/TMDB art and without ffmpeg, got %d", recMiss.Code)
	}

	// 2. Configure mock FFmpeg producing distinct JPEG payloads keyed by episode filename.
	fakeFF := writeFakeFFmpegScript(t, t.TempDir(), `#!/bin/sh
tag="GENERIC"
for arg in "$@"; do
  case "$arg" in
    *S01E01*) tag="EP01" ;;
    *S01E02*) tag="EP02" ;;
  esac
done
printf '\377\330\377\340\000\020JFIF-THUMB-%s\377\331' "$tag"
exit 0
`)
	if _, err := env.cfgMgr.Modify(func(c *config.Config) error {
		c.Media.FFmpegPath = fakeFF
		return nil
	}); err != nil {
		t.Fatalf("configure fake ffmpeg: %v", err)
	}
	env.svc.RefreshCapabilities()

	// 3. Episode stills return distinct per-episode extracted JPEGs + ETag + 304.
	recEp1 := httptest.NewRecorder()
	env.svc.ServeArtwork(recEp1, httptest.NewRequest(http.MethodGet, "/api/v1/media/artwork/"+eps[0].ID+"/still", nil), eps[0].ID, "still", "w780")
	if recEp1.Code != http.StatusOK || recEp1.Header().Get("Content-Type") != "image/jpeg" || !bytes.Contains(recEp1.Body.Bytes(), []byte("EP01")) {
		t.Fatalf("unexpected ep1 still: code=%d ct=%q body=%q", recEp1.Code, recEp1.Header().Get("Content-Type"), recEp1.Body.String())
	}
	etag1 := recEp1.Header().Get("ETag")
	if etag1 == "" {
		t.Fatalf("expected ETag on video-extracted thumbnail")
	}
	req304 := httptest.NewRequest(http.MethodGet, "/api/v1/media/artwork/"+eps[0].ID+"/still", nil)
	req304.Header.Set("If-None-Match", etag1)
	rec304 := httptest.NewRecorder()
	env.svc.ServeArtwork(rec304, req304, eps[0].ID, "still", "w780")
	if rec304.Code != http.StatusNotModified {
		t.Fatalf("expected 304 Not Modified for cached video thumbnail, got %d", rec304.Code)
	}

	recEp2 := httptest.NewRecorder()
	env.svc.ServeArtwork(recEp2, httptest.NewRequest(http.MethodGet, "/api/v1/media/artwork/"+eps[1].ID+"/still", nil), eps[1].ID, "still", "w780")
	if recEp2.Code != http.StatusOK || !bytes.Contains(recEp2.Body.Bytes(), []byte("EP02")) {
		t.Fatalf("expected distinct EP02 thumbnail, got code=%d body=%q", recEp2.Code, recEp2.Body.String())
	}

	// 4. Series poster & backdrop fall back to first playable episode's extracted frame (reusing disk cache).
	recSerPoster := httptest.NewRecorder()
	env.svc.ServeArtwork(recSerPoster, httptest.NewRequest(http.MethodGet, "/api/v1/media/artwork/"+seriesID+"/poster", nil), seriesID, "poster", "w342")
	if recSerPoster.Code != http.StatusOK || !bytes.Contains(recSerPoster.Body.Bytes(), []byte("EP01")) {
		t.Fatalf("expected series poster fallback to EP01 frame, got code=%d body=%q", recSerPoster.Code, recSerPoster.Body.String())
	}

	// 5. Logo MUST still return 404 (never serves video frame as transparent logo).
	recLogo := httptest.NewRecorder()
	env.svc.ServeArtwork(recLogo, httptest.NewRequest(http.MethodGet, "/api/v1/media/artwork/"+seriesID+"/logo", nil), seriesID, "logo", "w500")
	if recLogo.Code != http.StatusNotFound {
		t.Fatalf("expected 404 for missing logo, got %d", recLogo.Code)
	}

	// 6. VelaPlay queue emits ArtworkURL even when StillPath & PosterPath are empty in DB.
	qResp, err := env.svc.BuildVelaPlayQueue(context.Background(), eps[0].ID, "default", "http://nas.local:3000")
	if err != nil || len(qResp.Items) != 2 {
		t.Fatalf("BuildVelaPlayQueue: err=%v len=%d", err, len(qResp.Items))
	}
	if !strings.Contains(qResp.Items[0].ArtworkURL, "/api/v1/media/artwork/"+eps[0].ID+"/still") {
		t.Fatalf("expected VelaPlay queue item ArtworkURL to point to episode still endpoint, got %q", qResp.Items[0].ArtworkURL)
	}
}

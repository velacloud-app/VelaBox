package media

import (
	"context"
	"os"
	"path/filepath"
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

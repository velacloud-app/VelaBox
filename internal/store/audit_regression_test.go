package store

import (
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"velabox/internal/model"
)

func TestFindEmbyItemForSubscriptionBeyond500Rows(t *testing.T) {
	st, err := Open(filepath.Join(t.TempDir(), "velabox.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	// Seed 550 ASCII-named items (which sort before UTF-8 Chinese titles) plus 2 target Chinese items past row 500.
	items := make([]model.EmbyItem, 0, 552)
	for i := 0; i < 550; i++ {
		items = append(items, model.EmbyItem{
			ID:       fmt.Sprintf("item-%04d", i),
			Name:     fmt.Sprintf("Alpha Movie %04d", i),
			ItemType: "Movie",
			Year:     "2020",
			TMDBID:   fmt.Sprintf("10%04d", i),
		})
	}
	items = append(items,
		model.EmbyItem{
			ID:        "target-tmdb",
			Name:      "流浪地球2",
			OrigTitle: "The Wandering Earth II",
			ItemType:  "Movie",
			Year:      "2023",
			TMDBID:    "842675",
		},
		model.EmbyItem{
			ID:        "target-title",
			Name:      "漫长的季节",
			OrigTitle: "The Long Season",
			ItemType:  "Series",
			Year:      "2023",
		},
	)
	if err := st.ReplaceEmbyItems(items); err != nil {
		t.Fatalf("ReplaceEmbyItems: %v", err)
	}

	gotTMDB, err := st.FindEmbyItemForSubscription("Movie", "842675", "完全不同标题", "", 2023)
	if err != nil {
		t.Fatalf("FindEmbyItemForSubscription by tmdb: %v", err)
	}
	if gotTMDB == nil || gotTMDB.ID != "target-tmdb" {
		t.Fatalf("expected target-tmdb past 500 rows, got %+v", gotTMDB)
	}

	gotTitle, err := st.FindEmbyItemForSubscription("Series", "", "漫长的季节", "The Long Season", 2023)
	if err != nil {
		t.Fatalf("FindEmbyItemForSubscription by title: %v", err)
	}
	if gotTitle == nil || gotTitle.ID != "target-title" {
		t.Fatalf("expected target-title past 500 rows, got %+v", gotTitle)
	}
}

func TestMarkOrganizeRecordsIgnored(t *testing.T) {
	st, err := Open(filepath.Join(t.TempDir(), "velabox.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	recs := []*model.OrganizeRecord{
		{SourcePath: "/dl/a.mkv", TorrentHash: "hash1", Status: "failed", Message: "err1", SourceType: "qb"},
		{SourcePath: "/dl/b.mkv", TorrentHash: "hash1", Status: "unknown", Message: "err2", SourceType: "qb"},
		{SourcePath: "/dl/c.mkv", TorrentHash: "hash1", Status: "success", Message: "ok", SourceType: "qb"},
		{SourcePath: "/dl/d.mkv", Status: "failed", Message: "err3", SourceType: "dir_sync"},
	}
	for _, r := range recs {
		if _, err := st.AddOrganizeRecord(r); err != nil {
			t.Fatalf("AddOrganizeRecord: %v", err)
		}
	}

	affected, err := st.MarkOrganizeRecordsIgnored("hash1", "")
	if err != nil {
		t.Fatalf("MarkOrganizeRecordsIgnored hash: %v", err)
	}
	if affected != 2 {
		t.Fatalf("expected 2 rows updated for hash1, got %d", affected)
	}

	affected2, err := st.MarkOrganizeRecordsIgnored("", "/dl/d.mkv")
	if err != nil {
		t.Fatalf("MarkOrganizeRecordsIgnored path: %v", err)
	}
	if affected2 != 1 {
		t.Fatalf("expected 1 row updated for /dl/d.mkv, got %d", affected2)
	}

	all, err := st.ListOrganizeRecords(20)
	if err != nil {
		t.Fatalf("ListOrganizeRecords: %v", err)
	}
	statusByPath := map[string]string{}
	for _, r := range all {
		statusByPath[r.SourcePath] = r.Status
	}
	if statusByPath["/dl/a.mkv"] != "ignored" || statusByPath["/dl/b.mkv"] != "ignored" || statusByPath["/dl/d.mkv"] != "ignored" {
		t.Fatalf("expected failed/unknown rows to be ignored, got %+v", statusByPath)
	}
	if statusByPath["/dl/c.mkv"] != "success" {
		t.Fatalf("expected success row untouched, got %q", statusByPath["/dl/c.mkv"])
	}
}

func TestListAllMediaItemsForCatalogIncludesVideo(t *testing.T) {
	st, err := Open(filepath.Join(t.TempDir(), "velabox.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	now := time.Now().UTC()
	lib := &model.MediaLibrary{ID: "lib-edu", Name: "教育", MediaType: "education", Paths: []string{"/edu"}, Enabled: true}
	if err := st.UpsertMediaLibrary(lib); err != nil {
		t.Fatalf("UpsertMediaLibrary: %v", err)
	}
	for _, it := range []*model.MediaItem{
		{ID: "m1", LibraryID: "lib-edu", ItemType: "movie", Title: "Movie A", AddedAt: now, UpdatedAt: now},
		{ID: "v1", LibraryID: "lib-edu", ItemType: "video", Title: "奥数第01课", AddedAt: now, UpdatedAt: now},
	} {
		if err := st.UpsertMediaItem(it); err != nil {
			t.Fatalf("UpsertMediaItem %s: %v", it.ID, err)
		}
	}

	catalog, err := st.ListAllMediaItemsForCatalog()
	if err != nil {
		t.Fatalf("ListAllMediaItemsForCatalog: %v", err)
	}
	foundVideo := false
	for _, it := range catalog {
		if it.ID == "v1" && it.ItemType == "Video" {
			foundVideo = true
		}
	}
	if !foundVideo {
		t.Fatalf("expected video item v1 with ItemType=Video in ListAllMediaItemsForCatalog, got %+v", catalog)
	}
}

package subscribe

import (
	"context"
	"path/filepath"
	"testing"

	"velabox/internal/config"
	"velabox/internal/model"
	"velabox/internal/store"
)

func TestAddOrUpdatePreservesExplicitEmptyMissingEpisodes(t *testing.T) {
	tmp := t.TempDir()
	cfgMgr, err := config.NewManager(filepath.Join(tmp, "config.yaml"))
	if err != nil {
		t.Fatalf("config manager: %v", err)
	}
	st, err := store.Open(filepath.Join(tmp, "velabox.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()
	svc := NewService(cfgMgr, st, nil, nil, nil, nil)

	id, err := svc.AddOrUpdate(&model.Subscription{
		Title:         "三体",
		MediaType:     model.MediaTypeTV,
		Season:        1,
		TotalEpisodes: 12,
		State:         "active",
	})
	if err != nil {
		t.Fatalf("initial AddOrUpdate: %v", err)
	}
	created, err := svc.Get(id)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if len(created.MissingEpisodes) != 12 {
		t.Fatalf("expected initial 12 missing episodes, got %v", created.MissingEpisodes)
	}

	// Update existing subscription with explicit empty non-nil MissingEpisodes slice.
	created.MissingEpisodes = []int{}
	if _, err := svc.AddOrUpdate(created); err != nil {
		t.Fatalf("update with explicit empty MissingEpisodes: %v", err)
	}
	updated, err := svc.Get(id)
	if err != nil {
		t.Fatalf("Get updated: %v", err)
	}
	if len(updated.MissingEpisodes) != 0 {
		t.Fatalf("expected explicit empty MissingEpisodes preserved, got %v", updated.MissingEpisodes)
	}
}

func TestAddOrUpdateDeduplicatesSameDoubanSeason(t *testing.T) {
	tmp := t.TempDir()
	cfgMgr, err := config.NewManager(filepath.Join(tmp, "config.yaml"))
	if err != nil {
		t.Fatalf("config manager: %v", err)
	}
	st, err := store.Open(filepath.Join(tmp, "velabox.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()
	svc := NewService(cfgMgr, st, nil, nil, nil, nil)

	id1, err := svc.AddOrUpdate(&model.Subscription{
		DoubanID:      "3541415",
		Title:         "盗梦空间",
		MediaType:     model.MediaTypeMovie,
		State:         "active",
		SearchKeyword: "盗梦空间",
	})
	if err != nil {
		t.Fatalf("first AddOrUpdate: %v", err)
	}
	id2, err := svc.AddOrUpdate(&model.Subscription{
		DoubanID:      "3541415",
		Title:         "盗梦空间",
		MediaType:     model.MediaTypeMovie,
		State:         "active",
		SearchKeyword: "盗梦空间",
	})
	if err != nil {
		t.Fatalf("second AddOrUpdate: %v", err)
	}
	if id1 != id2 {
		t.Fatalf("expected deduplicated subscription ID %d, got %d", id1, id2)
	}
	all, err := st.ListSubscriptions("")
	if err != nil {
		t.Fatalf("ListSubscriptions: %v", err)
	}
	if len(all) != 1 {
		t.Fatalf("expected exactly 1 subscription row, got %d", len(all))
	}
}

func TestDownloadSelectedTorrentsForSeasonOverrideDoesNotCorruptSourceSeason(t *testing.T) {
	tmp := t.TempDir()
	cfgMgr, err := config.NewManager(filepath.Join(tmp, "config.yaml"))
	if err != nil {
		t.Fatalf("config manager: %v", err)
	}
	st, err := store.Open(filepath.Join(tmp, "velabox.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	mt := &mockMTeam{}
	dl := &mockDownloader{}
	svc := NewService(cfgMgr, st, nil, nil, mt, dl)

	subID, err := svc.AddOrUpdate(&model.Subscription{
		Title:           "凡人修仙传",
		MediaType:       model.MediaTypeAnime,
		Season:          1,
		TotalEpisodes:   3,
		MissingEpisodes: []int{1, 2, 3},
		State:           "active",
	})
	if err != nil {
		t.Fatalf("AddOrUpdate: %v", err)
	}

	res, err := svc.DownloadSelectedTorrentsForSeason(context.Background(), subID, []model.MTeamTorrent{
		{
			ID:         "999002",
			Title:      "A Record of a Mortal's Journey to Immortality S02E01-E03 1080p WEB-DL",
			SmallDescr: "凡人修仙传 第二季 第01-03集",
			Size:       2048000000,
			Seeders:    15,
		},
	}, 2)
	if err != nil {
		t.Fatalf("DownloadSelectedTorrentsForSeason: %v", err)
	}
	if res.Submitted != 1 {
		t.Fatalf("expected 1 submitted torrent, got %+v", res)
	}

	// Verify Season 1 subscription MissingEpisodes [1,2,3] was NOT corrupted by Season 2 override download.
	subAfter, err := svc.Get(subID)
	if err != nil {
		t.Fatalf("Get subAfter: %v", err)
	}
	if len(subAfter.MissingEpisodes) != 3 {
		t.Fatalf("expected Season 1 MissingEpisodes [1 2 3] untouched, got %v", subAfter.MissingEpisodes)
	}

	hist, err := st.ListSubscriptionDownloads("", "", 10)
	if err != nil {
		t.Fatalf("ListSubscriptionDownloads: %v", err)
	}
	if len(hist) != 1 || hist[0].Season != 2 {
		t.Fatalf("expected history recorded with Season=2, got %+v", hist)
	}
}

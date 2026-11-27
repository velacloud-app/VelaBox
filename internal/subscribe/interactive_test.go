package subscribe

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	"velabox/internal/config"
	"velabox/internal/model"
	"velabox/internal/store"
)

func TestFilterRejectsSPForRegularSeriesSubscription(t *testing.T) {
	sub := model.Subscription{
		Title:     "全职法师",
		MediaType: model.MediaTypeAnime,
		Season:    1,
	}
	cands := []model.MTeamTorrent{
		{
			ID:         "711273",
			Title:      "Quan Zhi Fa Shi S01 2016 1080p WEB-DL H.265 AAC-ADWeb",
			SmallDescr: "全职法师 第一季 全12集",
			Seeders:    5,
		},
		{
			ID:         "829854",
			Title:      "The Almighty Wizard SP A Mysterious Commission S01 2024 1080p WEB-DL H.265 DDP2.0-ADWeb",
			SmallDescr: "全职法师特别篇之神秘委托 第1季 全6集",
			Seeders:    10,
		},
	}

	matched := MatchAndRankTorrents(sub, config.FilterRule{}, "seeder", cands)
	if len(matched) != 1 || matched[0].ID != "711273" {
		t.Fatalf("expected only main S01 torrent 711273 to match, got %+v", matched)
	}

	// Verify explicit SP subscription still matches SP torrent.
	spSub := model.Subscription{
		Title:     "全职法师特别篇之神秘委托",
		MediaType: model.MediaTypeAnime,
		Season:    1,
	}
	spMatched := MatchAndRankTorrents(spSub, config.FilterRule{}, "seeder", cands)
	if len(spMatched) != 1 || spMatched[0].ID != "829854" {
		t.Fatalf("expected explicit SP subscription to match 829854, got %+v", spMatched)
	}
}

func TestPreviewSearchAndDownloadSelectedTorrents(t *testing.T) {
	tmp := t.TempDir()
	cfgMgr, err := config.NewManager(filepath.Join(tmp, "config.yaml"))
	if err != nil {
		t.Fatalf("config manager: %v", err)
	}
	cfg := cfgMgr.Get()
	cfg.Emby.Enabled = false
	_ = cfgMgr.Update(cfg)

	st, err := store.Open(filepath.Join(tmp, "velabox.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	mt := &mockMTeam{
		defaultCands: []model.MTeamTorrent{
			{
				ID:         "711273",
				Title:      "Quan Zhi Fa Shi S01 2016 1080p WEB-DL H.265 AAC-ADWeb",
				SmallDescr: "全职法师 第一季 全12集",
				Size:       698509569,
				Seeders:    8,
				Free:       true,
			},
			{
				ID:         "829854",
				Title:      "The Almighty Wizard SP A Mysterious Commission S01 2024 1080p WEB-DL H.265 DDP2.0-ADWeb",
				SmallDescr: "全职法师特别篇之神秘委托 第1季",
				Size:       1406871390,
				Seeders:    12,
			},
			{
				ID:         "1216540",
				Title:      "Versatile Mage 2026 S07 2160p WEB-DL H.265 AAC-ZmWeb",
				SmallDescr: "全职法师 第七季 全12集",
				Size:       5470168961,
				Seeders:    4,
			},
		},
	}
	dl := &mockDownloader{}
	svc := NewService(cfgMgr, st, nil, nil, mt, dl)

	subID, err := svc.AddOrUpdate(&model.Subscription{
		Title:         "全职法师",
		MediaType:     model.MediaTypeAnime,
		Season:        1,
		TotalEpisodes: 12,
		State:         "active",
	})
	if err != nil {
		t.Fatalf("add subscription: %v", err)
	}

	preview, err := svc.PreviewSearchSubscription(context.Background(), subID, PreviewSearchOptions{})
	if err != nil {
		t.Fatalf("PreviewSearchSubscription failed: %v", err)
	}
	if len(dl.submitted) != 0 {
		t.Fatalf("preview search must NEVER auto-download, got %d downloads", len(dl.submitted))
	}
	if preview.TotalCandidates != 3 || preview.MatchedCount != 1 || preview.RecommendedCount != 1 {
		t.Fatalf("unexpected preview counts: total=%d matched=%d rec=%d",
			preview.TotalCandidates, preview.MatchedCount, preview.RecommendedCount)
	}
	if preview.Candidates[0].Torrent.ID != "711273" || !preview.Candidates[0].Recommended {
		t.Fatalf("expected 711273 to be ranked first & recommended, got %+v", preview.Candidates[0])
	}

	// Verify reject reasons on SP and S07 candidates.
	var foundSPReason, foundS07Reason bool
	for _, c := range preview.Candidates {
		joined := strings.Join(c.RejectReasons, "; ")
		if c.Torrent.ID == "829854" && strings.Contains(joined, "特别篇") {
			foundSPReason = true
		}
		if c.Torrent.ID == "1216540" && strings.Contains(joined, "S07") {
			foundS07Reason = true
		}
	}
	if !foundSPReason || !foundS07Reason {
		t.Fatalf("expected clear Chinese reject reasons for SP=%v and S07=%v, cands=%+v",
			foundSPReason, foundS07Reason, preview.Candidates)
	}

	// Now explicitly download torrent 711273.
	selRes, err := svc.DownloadSelectedTorrents(context.Background(), subID, []model.MTeamTorrent{preview.Candidates[0].Torrent})
	if err != nil {
		t.Fatalf("DownloadSelectedTorrents failed: %v", err)
	}
	if selRes.Submitted != 1 || selRes.Failed != 0 || selRes.StateAfter != "completed" {
		t.Fatalf("unexpected download selection result: %+v", selRes)
	}
	if len(dl.submitted) != 1 || dl.submitted[0].Torrent.ID != "711273" {
		t.Fatalf("expected torrent 711273 submitted to downloader, got %+v", dl.submitted)
	}
}

package media

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"velabox/internal/model"
	"velabox/internal/store"
)

type stubEmbyWatchSource struct {
	users   []model.EmbyUserInfo
	history *model.EmbyUserWatchHistory
}

func (s *stubEmbyWatchSource) ListUsers(context.Context) ([]model.EmbyUserInfo, error) {
	return s.users, nil
}

func (s *stubEmbyWatchSource) FetchUserWatchHistory(context.Context, string) (*model.EmbyUserWatchHistory, error) {
	return s.history, nil
}

func TestSyncEmbyWatchHistory_MatchingMergeProtectionAndIdempotency(t *testing.T) {
	env := newTestMediaEnv(t, nil)
	ctx := context.Background()

	movExact := filepath.Join(env.movieDir, "Inception (2010)", "Inception (2010).mp4")
	movPrefix := filepath.Join(env.movieDir, "Tenet (2020)", "Tenet (2020).mp4")
	movLocalNewer := filepath.Join(env.movieDir, "Arrival (2016)", "Arrival (2016).mp4")
	ep1 := filepath.Join(env.tvDir, "Andor (2022)", "Season 1", "Andor - S01E01.mp4")
	ep2 := filepath.Join(env.tvDir, "Andor (2022)", "Season 1", "Andor - S01E02.mp4")
	eduVid := filepath.Join(env.eduDir, "Math Course", "06 Tons Lesson.mp4")

	for _, p := range []string{movExact, movPrefix, movLocalNewer, ep1, ep2, eduVid} {
		writeSyntheticMP4(t, p, 1920, 1080, 3600, 256)
	}
	if _, err := env.svc.ScanAll(ctx, false); err != nil {
		t.Fatalf("ScanAll: %v", err)
	}

	// Attach TMDB ID to Andor series to test episode matching by SeriesTMDBID + S/E even when path differs.
	seriesList, _, _ := env.svc.QueryItems(store.MediaItemQuery{ItemType: "series"})
	if len(seriesList) != 1 {
		t.Fatalf("expected 1 series, got %d", len(seriesList))
	}
	andorSeries := seriesList[0]
	andorSeries.TMDBID = "83867"
	if err := env.st.UpsertMediaItem(&andorSeries); err != nil {
		t.Fatalf("update Andor TMDBID: %v", err)
	}

	// Pre-set local watch state on Arrival (newer local resume + keep_forever + in_watchlist)
	// so we verify Emby sync NEVER clobbers newer local progress or protection flags.
	movies, _, _ := env.svc.QueryItems(store.MediaItemQuery{ItemType: "movie"})
	movieByTitle := make(map[string]model.MediaItem)
	for _, m := range movies {
		movieByTitle[m.Title] = m
	}
	tr := true
	if _, err := env.svc.SetWatchFlags("default", movieByTitle["Arrival"].ID, nil, nil, &tr, &tr); err != nil {
		t.Fatalf("SetWatchFlags Arrival: %v", err)
	}
	if _, err := env.svc.RecordProgress("default", movieByTitle["Arrival"].ID, "", 900_000, 3600_000, "pause"); err != nil {
		t.Fatalf("RecordProgress Arrival: %v", err)
	}
	_ = env.svc.FlushPendingProgress()

	olderTime := time.Now().UTC().Add(-24 * time.Hour)
	recentTime := time.Now().UTC().Add(-10 * time.Minute)

	env.svc.SetEmbyWatchSource(&stubEmbyWatchSource{
		users: []model.EmbyUserInfo{{ID: "u1", Name: "Owner", IsAdministrator: true}},
		history: &model.EmbyUserWatchHistory{
			UserID:   "u1",
			UserName: "Owner",
			Records: []model.EmbyWatchRecord{
				// 1. Exact path match: watched + favorited
				{
					EmbyItemID:   "e-mov-1",
					ItemType:     "Movie",
					Name:         "Inception",
					Path:         movExact,
					Watched:      true,
					PlayCount:    2,
					Favorited:    true,
					DurationMS:   3600_000,
					LastPlayedAt: &recentTime,
				},
				// 2. Different Docker mount prefix -> tail-2 match, in-progress resume
				{
					EmbyItemID:   "e-mov-2",
					ItemType:     "Movie",
					Name:         "Tenet",
					Path:         "/other-mount/movies/Tenet (2020)/Tenet (2020).mp4",
					Watched:      false,
					PositionMS:   450_000,
					DurationMS:   3600_000,
					LastPlayedAt: &recentTime,
				},
				// 3. Older Emby resume on Arrival must NOT overwrite newer local resume (900_000),
				//    while Emby favorite IS merged additively and keep_forever/in_watchlist stay intact!
				{
					EmbyItemID:   "e-mov-3",
					ItemType:     "Movie",
					Name:         "Arrival",
					Path:         movLocalNewer,
					Watched:      false,
					PositionMS:   120_000,
					Favorited:    true,
					LastPlayedAt: &olderTime,
				},
				// 4. Episode matched by SeriesTMDBID + S01E01 despite completely different path
				{
					EmbyItemID:    "e-ep-1",
					ItemType:      "Episode",
					Name:          "Kassa",
					Path:          "/totally-different/show/ep1.mkv",
					SeriesTMDBID:  "83867",
					SeasonNumber:  1,
					EpisodeNumber: 1,
					Watched:       true,
					PlayCount:     1,
					LastPlayedAt:  &recentTime,
				},
				// 5. Cross-type match: Emby calls education file "Movie", VelaBox indexes it as "video"
				{
					EmbyItemID:   "e-edu-1",
					ItemType:     "Movie",
					Name:         "06 Tons Lesson",
					Path:         eduVid,
					Watched:      false,
					PositionMS:   333_000,
					LastPlayedAt: &recentTime,
				},
				// 6. Series favorite match by TMDB ID
				{
					EmbyItemID: "e-ser-1",
					ItemType:   "Series",
					Name:       "Andor",
					TMDBID:     "83867",
					Favorited:  true,
				},
				// 7. Unmatched item that no longer exists in VelaCinema
				{
					EmbyItemID: "e-missing",
					ItemType:   "Movie",
					Name:       "Nonexistent Film",
					Path:       "/mnt/movies/Does Not Exist (1999)/nope.mkv",
					Watched:    true,
				},
			},
		},
	})

	// Run sync #1
	res1, err := env.svc.SyncEmbyWatchHistory(ctx, "", "default")
	if err != nil {
		t.Fatalf("SyncEmbyWatchHistory #1: %v", err)
	}
	if res1.Fetched != 7 || res1.Matched != 6 || res1.Updated != 6 || res1.Unmatched != 1 || res1.Skipped != 0 {
		t.Fatalf("unexpected sync #1 result: %+v", res1)
	}
	if res1.WatchedSynced != 2 || res1.ResumeSynced != 2 || res1.FavoriteSynced != 3 {
		t.Fatalf("unexpected sync #1 breakdown: %+v", res1)
	}

	// Verify Inception watched + favorited
	incWS, err := env.st.GetMediaWatchState("default", movieByTitle["Inception"].ID)
	if err != nil || !incWS.Watched || !incWS.Favorited || incWS.PlayCount != 2 {
		t.Fatalf("unexpected Inception watch state: %+v err=%v", incWS, err)
	}

	// Verify Tenet resumable
	tenetWS, err := env.st.GetMediaWatchState("default", movieByTitle["Tenet"].ID)
	if err != nil || tenetWS.Watched || tenetWS.PositionMS != 450_000 {
		t.Fatalf("unexpected Tenet watch state: %+v err=%v", tenetWS, err)
	}

	// Verify Arrival kept newer local 900s position + KeepForever + InWatchlist AND gained Favorited!
	arrWS, err := env.st.GetMediaWatchState("default", movieByTitle["Arrival"].ID)
	if err != nil || arrWS.PositionMS != 900_000 || !arrWS.KeepForever || !arrWS.InWatchlist || !arrWS.Favorited {
		t.Fatalf("unexpected Arrival merged watch state: %+v err=%v", arrWS, err)
	}

	// Verify Andor S01E01 watched -> S01E02 now appears in NextUp!
	hub, err := env.svc.GetHub(ctx, "default")
	if err != nil {
		t.Fatalf("GetHub: %v", err)
	}
	if len(hub.NextUp) != 1 || hub.NextUp[0].EpisodeNumber != 2 {
		t.Fatalf("expected Andor S01E02 in NextUp after syncing S01E01 watched, got %+v", hub.NextUp)
	}

	// Verify Andor series favorited
	serWS, err := env.st.GetMediaWatchState("default", andorSeries.ID)
	if err != nil || !serWS.Favorited {
		t.Fatalf("expected Andor series favorited, got %+v err=%v", serWS, err)
	}

	// Run sync #2 (idempotency check): 0 updates, 6 skipped!
	res2, err := env.svc.SyncEmbyWatchHistory(ctx, "", "default")
	if err != nil {
		t.Fatalf("SyncEmbyWatchHistory #2: %v", err)
	}
	if res2.Updated != 0 || res2.Skipped != 6 || res2.Unmatched != 1 {
		t.Fatalf("expected idempotent second sync (updated=0, skipped=6), got %+v", res2)
	}
}

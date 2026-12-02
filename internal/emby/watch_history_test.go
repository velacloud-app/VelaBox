package emby

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestListUsersAndFetchUserWatchHistory(t *testing.T) {
	seenFilters := make(map[string]int)
	var batchSeriesIDs string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/emby/Users":
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{"Id": "u-guest", "Name": "Guest", "Policy": map[string]any{"IsAdministrator": false}},
				{"Id": "u-admin", "Name": "AdminUser", "Policy": map[string]any{"IsAdministrator": true}},
			})
		case "/emby/Users/u-admin/Items":
			if ids := r.URL.Query().Get("Ids"); ids != "" {
				batchSeriesIDs = ids
				_ = json.NewEncoder(w).Encode(map[string]any{
					"TotalRecordCount": 1,
					"Items": []map[string]any{
						{
							"Id":             "ser-100",
							"Name":           "Andor",
							"Type":           "Series",
							"ProductionYear": 2022,
							"ProviderIds":    map[string]string{"Tmdb": "83867", "Imdb": "tt9253284"},
						},
					},
				})
				return
			}
			f := r.URL.Query().Get("Filters")
			seenFilters[f]++
			switch f {
			case "IsPlayed":
				_ = json.NewEncoder(w).Encode(map[string]any{
					"TotalRecordCount": 2,
					"Items": []map[string]any{
						{
							"Id":             "mov-1",
							"Name":           "Inception",
							"Type":           "Movie",
							"ProductionYear": 2010,
							"Path":           "/mnt/movies/Inception (2010)/Inception (2010).mkv",
							"RunTimeTicks":   88800000000,
							"ProviderIds":    map[string]string{"Tmdb": "27205"},
							"UserData": map[string]any{
								"Played":                true,
								"PlayCount":             0,
								"PlaybackPositionTicks": 0,
								"IsFavorite":            false,
								"LastPlayedDate":        "2026-11-20T12:30:00.0000000Z",
							},
						},
						{
							"Id":                "ep-1",
							"Name":              "Kassa",
							"Type":              "Episode",
							"SeriesId":          "ser-100",
							"SeriesName":        "Andor",
							"ParentIndexNumber": 1,
							"IndexNumber":       1,
							"Path":              "/mnt/tv/Andor (2022)/Season 1/Andor - S01E01.mkv",
							"RunTimeTicks":      24000000000,
							"UserData": map[string]any{
								"Played":         true,
								"PlayCount":      2,
								"IsFavorite":     false,
								"LastPlayedDate": "2026-11-21T08:00:00Z",
							},
						},
					},
				})
			case "IsResumable":
				_ = json.NewEncoder(w).Encode(map[string]any{
					"TotalRecordCount": 1,
					"Items": []map[string]any{
						{
							"Id":                "ep-2",
							"Name":              "That Would Be Me",
							"Type":              "Episode",
							"SeriesId":          "ser-100",
							"SeriesName":        "Andor",
							"ParentIndexNumber": 1,
							"IndexNumber":       2,
							"Path":              "/mnt/tv/Andor (2022)/Season 1/Andor - S01E02.mkv",
							"RunTimeTicks":      25000000000,
							"UserData": map[string]any{
								"Played":                false,
								"PlayCount":             0,
								"PlaybackPositionTicks": 9123400000, // 912,340 ms
								"IsFavorite":            false,
								"LastPlayedDate":        "2026-12-01T14:00:00Z",
							},
						},
					},
				})
			case "IsFavorite":
				_ = json.NewEncoder(w).Encode(map[string]any{
					"TotalRecordCount": 1,
					"Items": []map[string]any{
						{
							"Id":             "mov-1",
							"Name":           "Inception",
							"Type":           "Movie",
							"ProductionYear": 2010,
							"Path":           "/mnt/movies/Inception (2010)/Inception (2010).mkv",
							"ProviderIds":    map[string]string{"Tmdb": "27205"},
							"UserData": map[string]any{
								"Played":     true,
								"IsFavorite": true,
							},
						},
					},
				})
			default:
				t.Errorf("unexpected Filters query: %q", f)
				w.WriteHeader(http.StatusBadRequest)
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	cfgMgr := newTestConfigManager(t, srv.URL, "secret-key", "")
	client := NewClient(cfgMgr)

	users, err := client.ListUsers(context.Background())
	if err != nil || len(users) != 2 {
		t.Fatalf("ListUsers: got %+v err=%v", users, err)
	}

	hist, err := client.FetchUserWatchHistory(context.Background(), "")
	if err != nil {
		t.Fatalf("FetchUserWatchHistory: %v", err)
	}
	if hist.UserID != "u-admin" || hist.UserName != "AdminUser" {
		t.Fatalf("unexpected resolved user: %+v", hist)
	}
	if seenFilters["IsPlayed"] != 1 || seenFilters["IsResumable"] != 1 || seenFilters["IsFavorite"] != 1 {
		t.Fatalf("expected 3 separate filter passes, got %+v", seenFilters)
	}
	if batchSeriesIDs != "ser-100" {
		t.Fatalf("expected batch series provider enrichment for ser-100, got %q", batchSeriesIDs)
	}
	if len(hist.Records) != 3 {
		t.Fatalf("expected 3 deduplicated watch records, got %d: %+v", len(hist.Records), hist.Records)
	}

	byID := make(map[string]int)
	for i, r := range hist.Records {
		byID[r.EmbyItemID] = i
	}
	mov := hist.Records[byID["mov-1"]]
	if !mov.Watched || !mov.Favorited || mov.PlayCount != 1 || mov.DurationMS != 8880000 || mov.LastPlayedAt == nil {
		t.Fatalf("unexpected merged mov-1 record: %+v", mov)
	}
	ep2 := hist.Records[byID["ep-2"]]
	if ep2.Watched || ep2.PositionMS != 912340 || ep2.SeriesTMDBID != "83867" || ep2.SeasonNumber != 1 || ep2.EpisodeNumber != 2 {
		t.Fatalf("unexpected ep-2 record: %+v", ep2)
	}
}

package emby

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"velabox/internal/config"
	"velabox/internal/model"
	"velabox/internal/store"
)

func newTestConfigManager(t *testing.T, embyHost, apiKey, userID string) *config.Manager {
	t.Helper()
	cfgPath := filepath.Join(t.TempDir(), "config.yaml")
	mgr, err := config.NewManager(cfgPath)
	if err != nil {
		t.Fatalf("new config manager: %v", err)
	}
	cfg := mgr.Get()
	cfg.Emby.Enabled = true
	cfg.Emby.Host = embyHost
	cfg.Emby.APIKey = apiKey
	cfg.Emby.UserID = userID
	cfg.Emby.TimeoutSeconds = 5
	if err := mgr.Update(cfg); err != nil {
		t.Fatalf("update config: %v", err)
	}
	return mgr
}

func TestEmbyConnectionCountsAndUsers(t *testing.T) {
	var usersCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("api_key") != "test-key" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		switch r.URL.Path {
		case "/emby/System/Info":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"ServerName": "HomeEmby",
				"Version":    "4.8.10.0",
				"Id":         "srv-1",
			})
		case "/emby/Items/Counts":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"MovieCount":   42,
				"SeriesCount":  15,
				"EpisodeCount": 320,
			})
		case "/emby/Users":
			usersCalls.Add(1)
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{"Id": "u-guest", "Name": "guest", "Policy": map[string]any{"IsAdministrator": false}},
				{"Id": "u-admin", "Name": "admin", "Policy": map[string]any{"IsAdministrator": true}},
			})
		case "/emby/Users/u-admin/Views":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"Items": []map[string]any{
					{"Id": "lib-mov", "Name": "电影", "CollectionType": "movies", "Path": "/media/movies"},
					{"Id": "lib-ani", "Name": "动漫", "CollectionType": "tvshows"},
				},
			})
		case "/emby/Library/SelectableMediaFolders":
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{
					"Id":   "lib-mov",
					"Name": "电影",
					"SubFolders": []map[string]any{
						{"Id": "sf-1", "Name": "movies", "Path": "/media/movies"},
					},
				},
				{
					"Id":   "lib-ani",
					"Name": "动漫",
					"SubFolders": []map[string]any{
						{"Id": "sf-2", "Name": "国漫", "Path": "/media/anime/国漫"},
						{"Id": "sf-3", "Name": "动漫", "Path": "/media/anime/动漫"},
					},
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	mgr := newTestConfigManager(t, srv.URL, "test-key", "")
	client := NewClient(mgr, WithHTTPClient(srv.Client()))
	ctx := context.Background()

	info, err := client.TestConnection(ctx)
	if err != nil {
		t.Fatalf("TestConnection: %v", err)
	}
	if info != "HomeEmby/4.8.10.0" {
		t.Fatalf("unexpected server info: %q", info)
	}

	counts, err := client.GetCounts(ctx)
	if err != nil {
		t.Fatalf("GetCounts: %v", err)
	}
	if counts.MovieCount != 42 || counts.SeriesCount != 15 || counts.EpisodeCount != 320 {
		t.Fatalf("unexpected counts: %+v", counts)
	}

	uid, err := client.GetAdminUserID(ctx)
	if err != nil || uid != "u-admin" {
		t.Fatalf("expected u-admin, got %q err=%v", uid, err)
	}
	// Second call should hit cache.
	uid2, err := client.GetAdminUserID(ctx)
	if err != nil || uid2 != "u-admin" || usersCalls.Load() != 1 {
		t.Fatalf("expected cached u-admin with 1 request, got %q calls=%d err=%v", uid2, usersCalls.Load(), err)
	}

	libs, err := client.GetLibraries(ctx)
	if err != nil {
		t.Fatalf("GetLibraries: %v", err)
	}
	if len(libs) != 2 {
		t.Fatalf("expected 2 libraries, got %d: %+v", len(libs), libs)
	}
	if libs[0].CollectionType != "movies" || !reflect.DeepEqual(libs[0].Paths, []string{"/media/movies"}) {
		t.Fatalf("unexpected movie library: %+v", libs[0])
	}
	if libs[1].CollectionType != "tvshows" || len(libs[1].Paths) != 2 {
		t.Fatalf("unexpected anime library: %+v", libs[1])
	}

	// Explicit UserID in config bypasses /emby/Users.
	mgr2 := newTestConfigManager(t, srv.URL, "test-key", "configured-uid")
	c2 := NewClient(mgr2, WithHTTPClient(srv.Client()))
	gotUID, err := c2.GetAdminUserID(ctx)
	if err != nil || gotUID != "configured-uid" {
		t.Fatalf("expected configured-uid, got %q err=%v", gotUID, err)
	}
}

func TestEmbySyncLibraryPersistsMoviesSeriesAndEpisodes(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/emby/Users/u-admin/Views":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"Items": []map[string]any{
					{"Id": "lib-1", "Name": "电影", "CollectionType": "movies", "Path": "/media/movies"},
					{"Id": "lib-2", "Name": "动漫", "CollectionType": "tvshows", "Path": "/media/anime"},
				},
			})
		case "/emby/Library/SelectableMediaFolders":
			_ = json.NewEncoder(w).Encode([]map[string]any{})
		case "/emby/Users/u-admin/Items":
			if r.URL.Query().Get("IncludeItemTypes") == "Episode" {
				http.NotFound(w, r)
				return
			}
			if r.URL.Query().Get("IncludeItemTypes") != "Movie,Series" {
				t.Errorf("unexpected IncludeItemTypes: %s", r.URL.Query().Get("IncludeItemTypes"))
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"TotalRecordCount": 2,
				"Items": []map[string]any{
					{
						"Id":             "mov-1",
						"Name":           "流浪地球2",
						"OriginalTitle":  "The Wandering Earth II",
						"Type":           "Movie",
						"ProductionYear": 2023,
						"Path":           "/media/movies/华语电影/流浪地球2 (2023)/流浪地球2 (2023) - 2160p.mkv",
						"ProviderIds":    map[string]string{"Tmdb": "842675", "Imdb": "tt13539646"},
					},
					{
						"Id":             "ser-1",
						"Name":           "诛仙",
						"OriginalTitle":  "Jade Dynasty",
						"Type":           "Series",
						"ProductionYear": 2022,
						"Path":           "/media/anime/国漫/诛仙 (2022)",
						"ProviderIds":    map[string]string{"Tmdb": "206484"},
					},
				},
			})
		case "/emby/Shows/ser-1/Episodes":
			if r.URL.Query().Get("IsMissing") != "false" {
				t.Errorf("expected IsMissing=false, got %q", r.URL.Query().Get("IsMissing"))
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"Items": []map[string]any{
					{"Id": "ep-10", "ParentIndexNumber": 4, "IndexNumber": 10},
					{"Id": "ep-1", "ParentIndexNumber": 4, "IndexNumber": 1},
					{"Id": "ep-2", "ParentIndexNumber": 4, "IndexNumber": 2},
					{"Id": "ep-s1", "ParentIndexNumber": 1, "IndexNumber": 1},
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	mgr := newTestConfigManager(t, srv.URL, "secret-key", "u-admin")
	st, err := store.Open(filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	client := NewClient(mgr, WithHTTPClient(srv.Client()))
	items, err := client.SyncLibrary(context.Background(), st)
	if err != nil {
		t.Fatalf("SyncLibrary: %v", err)
	}
	if len(items) != 2 {
		t.Fatalf("expected 2 items, got %d", len(items))
	}

	persisted, err := st.ListEmbyItems("", 100)
	if err != nil {
		t.Fatalf("ListEmbyItems: %v", err)
	}
	if len(persisted) != 2 {
		t.Fatalf("expected 2 persisted items, got %d", len(persisted))
	}

	var series *model.EmbyItem
	for i := range persisted {
		if persisted[i].ItemType == "Series" {
			series = &persisted[i]
		}
	}
	if series == nil {
		t.Fatal("series item not found in store")
	}
	wantEpisodes := []string{"S01E01", "S04E01", "S04E02", "S04E10"}
	if !reflect.DeepEqual(series.Episodes, wantEpisodes) {
		t.Fatalf("series episodes = %v, want %v", series.Episodes, wantEpisodes)
	}
	if series.TMDBID != "206484" || series.LibraryName != "动漫" {
		t.Fatalf("unexpected series metadata: %+v", series)
	}
}

func TestEmbyExistsMovieMissingEpisodesAndRefresh(t *testing.T) {
	var refreshedItemID string
	var fullRefreshCount atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/emby/Items":
			itype := r.URL.Query().Get("IncludeItemTypes")
			term := r.URL.Query().Get("SearchTerm")
			if itype == "Movie" && term == "流浪地球2" {
				_ = json.NewEncoder(w).Encode(map[string]any{
					"Items": []map[string]any{
						{
							"Id":             "mov-1",
							"Name":           "流浪地球2",
							"ProductionYear": 2023,
							"ProviderIds":    map[string]string{"Tmdb": "842675"},
						},
					},
				})
				return
			}
			if itype == "Series" && term == "诛仙" {
				_ = json.NewEncoder(w).Encode(map[string]any{
					"Items": []map[string]any{
						{
							"Id":             "ser-206484",
							"Name":           "诛仙",
							"OriginalTitle":  "Jade Dynasty",
							"ProductionYear": 2022,
							"ProviderIds":    map[string]string{"Tmdb": "206484"},
						},
					},
				})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"Items": []any{}})

		case r.Method == http.MethodGet && r.URL.Path == "/emby/Shows/ser-206484/Episodes":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"Items": []map[string]any{
					{"Id": "e1", "ParentIndexNumber": 4, "IndexNumber": 1},
					{"Id": "e2", "ParentIndexNumber": 4, "IndexNumber": 2},
					{"Id": "e4", "ParentIndexNumber": 4, "IndexNumber": 4},
					// Another season's episode should be ignored when checking Season 4.
					{"Id": "s1e3", "ParentIndexNumber": 1, "IndexNumber": 3},
				},
			})

		case r.Method == http.MethodPost && r.URL.Path == "/emby/Items/ser-206484/Refresh":
			if r.URL.Query().Get("Recursive") != "true" {
				t.Errorf("expected Recursive=true")
			}
			refreshedItemID = "ser-206484"
			w.WriteHeader(http.StatusNoContent)

		case r.Method == http.MethodPost && r.URL.Path == "/emby/Library/Refresh":
			fullRefreshCount.Add(1)
			w.WriteHeader(http.StatusNoContent)

		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	mgr := newTestConfigManager(t, srv.URL, "k", "u-admin")
	client := NewClient(mgr, WithHTTPClient(srv.Client()))
	ctx := context.Background()

	// Movie exists (exact match + TMDB match)
	exists, err := client.ExistsMovie(ctx, "流浪地球2", "2023", "842675")
	if err != nil || !exists {
		t.Fatalf("expected movie to exist, got %v err=%v", exists, err)
	}
	// Conflicting TMDB ID must not match
	existsWrongTMDB, err := client.ExistsMovie(ctx, "流浪地球2", "2023", "999999")
	if err != nil || existsWrongTMDB {
		t.Fatalf("expected conflicting TMDB not to match, got %v err=%v", existsWrongTMDB, err)
	}
	// Missing movie
	existsNew, err := client.ExistsMovie(ctx, "全新电影", "2025", "")
	if err != nil || existsNew {
		t.Fatalf("expected new movie false, got %v err=%v", existsNew, err)
	}

	// Missing episodes for existing series
	missing, err := client.MissingEpisodes(ctx, "诛仙", "2022", "206484", 4, 6)
	if err != nil {
		t.Fatalf("MissingEpisodes: %v", err)
	}
	wantMissing := []int{3, 5, 6}
	if !reflect.DeepEqual(missing, wantMissing) {
		t.Fatalf("missing = %v, want %v", missing, wantMissing)
	}

	// Missing episodes for brand-new series -> all [1..4]
	missingNew, err := client.MissingEpisodes(ctx, "不存在的剧", "2026", "", 1, 4)
	if err != nil {
		t.Fatalf("MissingEpisodes new: %v", err)
	}
	if !reflect.DeepEqual(missingNew, []int{1, 2, 3, 4}) {
		t.Fatalf("missingNew = %v, want [1 2 3 4]", missingNew)
	}

	// RefreshByMedia targets existing series item instead of full scan
	if err := client.RefreshByMedia(ctx, model.MediaTypeAnime, "诛仙", "2022"); err != nil {
		t.Fatalf("RefreshByMedia existing: %v", err)
	}
	if refreshedItemID != "ser-206484" || fullRefreshCount.Load() != 0 {
		t.Fatalf("expected targeted refresh ser-206484 without full refresh, got id=%q full=%d", refreshedItemID, fullRefreshCount.Load())
	}

	// RefreshByMedia falls back to RefreshLibrary for brand-new movie
	if err := client.RefreshByMedia(ctx, model.MediaTypeMovie, "全新电影", "2025"); err != nil {
		t.Fatalf("RefreshByMedia new: %v", err)
	}
	if fullRefreshCount.Load() != 1 {
		t.Fatalf("expected 1 full library refresh fallback, got %d", fullRefreshCount.Load())
	}
}

func TestEmbyScrubsAPIKeyFromErrors(t *testing.T) {
	// Create a closed server so http.Client.Do returns a *url.Error containing the full URL with api_key.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	closedURL := srv.URL
	srv.Close()

	secretKey := "super-secret-emby-token+xyz/123"
	mgr := newTestConfigManager(t, closedURL, secretKey, "u-admin")
	client := NewClient(mgr, WithHTTPClient(srv.Client()))

	_, err := client.TestConnection(context.Background())
	if err == nil {
		t.Fatal("expected connection error against closed server")
	}
	errStr := err.Error()
	if strings.Contains(errStr, secretKey) || strings.Contains(errStr, url.QueryEscape(secretKey)) {
		t.Fatalf("API key leaked in error string: %s", errStr)
	}
	if !strings.Contains(errStr, "api_key=***") {
		t.Fatalf("expected api_key=*** redaction in error string, got: %s", errStr)
	}

	// Verify scrubSecretErr preserves wrapped sentinel errors like context.DeadlineExceeded
	uErr := &url.Error{
		Op:  "Get",
		URL: "http://127.0.0.1:8096/emby/Items?SearchTerm=foo&api_key=" + url.QueryEscape(secretKey) + "&Limit=50",
		Err: context.DeadlineExceeded,
	}
	scrubbed := scrubSecretErr(uErr, secretKey)
	if !errors.Is(scrubbed, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded preserved, got %v", scrubbed)
	}
	if strings.Contains(scrubbed.Error(), secretKey) || strings.Contains(scrubbed.Error(), url.QueryEscape(secretKey)) {
		t.Fatalf("secret leaked in scrubbed url.Error: %s", scrubbed.Error())
	}
}

func TestEmbyFindMediaItemTMDBFirstAndSearchFallbackLimit50(t *testing.T) {
	var tmdbQueries atomic.Int32
	var termQueries atomic.Int32
	var seenFallbackLimit string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/emby/Items" {
			http.NotFound(w, r)
			return
		}
		q := r.URL.Query()
		if provider := q.Get("AnyProviderIdEquals"); provider != "" {
			tmdbQueries.Add(1)
			if provider == "tmdb.842675" {
				// Emby has English title only, matched purely via TMDB provider ID!
				_ = json.NewEncoder(w).Encode(map[string]any{
					"Items": []map[string]any{
						{
							"Id":             "mov-tmdb-hit",
							"Name":           "The Wandering Earth II",
							"ProductionYear": 2023,
							"ProviderIds":    map[string]string{"Tmdb": "842675"},
						},
					},
				})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"Items": []any{}})
			return
		}
		if q.Get("SearchTerm") != "" {
			termQueries.Add(1)
			seenFallbackLimit = q.Get("Limit")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"Items": []map[string]any{
					{
						"Id":             "mov-fallback",
						"Name":           "无TMDB电影",
						"ProductionYear": 2024,
					},
				},
			})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"Items": []any{}})
	}))
	defer srv.Close()

	mgr := newTestConfigManager(t, srv.URL, "k", "u-admin")
	client := NewClient(mgr, WithHTTPClient(srv.Client()))

	// 1. TMDB ID match returns immediately without calling SearchTerm
	exists, err := client.ExistsMovie(context.Background(), "流浪地球2", "2023", "842675")
	if err != nil || !exists {
		t.Fatalf("expected TMDB-first match, got exists=%v err=%v", exists, err)
	}
	if tmdbQueries.Load() != 1 || termQueries.Load() != 0 {
		t.Fatalf("expected 1 TMDB query and 0 SearchTerm queries, got tmdb=%d term=%d", tmdbQueries.Load(), termQueries.Load())
	}

	// 2. When TMDB lookup returns no match, falls back to SearchTerm with Limit=50
	exists2, err := client.ExistsMovie(context.Background(), "无TMDB电影", "2024", "777777")
	if err != nil || !exists2 {
		t.Fatalf("expected fallback SearchTerm match, got exists=%v err=%v", exists2, err)
	}
	if seenFallbackLimit != "50" || termQueries.Load() != 1 {
		t.Fatalf("expected fallback Limit=50 and 1 term query, got limit=%q term=%d", seenFallbackLimit, termQueries.Load())
	}
}

func TestEmbySyncLibraryPassesFieldsUserIDAndSkipsSingleSeriesError(t *testing.T) {
	var gotFields, gotUserID string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/emby/Users/u-admin/Views":
			_ = json.NewEncoder(w).Encode(map[string]any{"Items": []any{}})
		case "/emby/Library/SelectableMediaFolders":
			_ = json.NewEncoder(w).Encode([]any{})
		case "/emby/Users/u-admin/Items":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"TotalRecordCount": 3,
				"Items": []map[string]any{
					{"Id": "mov-1", "Name": "电影A", "Type": "Movie", "ProductionYear": 2024},
					{"Id": "ser-bad", "Name": "损坏剧集", "Type": "Series", "ProductionYear": 2023},
					{"Id": "ser-ok", "Name": "正常剧集", "Type": "Series", "ProductionYear": 2024},
				},
			})
		case "/emby/Shows/ser-bad/Episodes":
			http.Error(w, "internal error", http.StatusInternalServerError)
		case "/emby/Shows/ser-ok/Episodes":
			gotFields = r.URL.Query().Get("Fields")
			gotUserID = r.URL.Query().Get("UserId")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"Items": []map[string]any{
					{"Id": "e1", "ParentIndexNumber": 1, "IndexNumber": 1},
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	mgr := newTestConfigManager(t, srv.URL, "k", "u-admin")
	st, err := store.Open(filepath.Join(t.TempDir(), "emby.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	client := NewClient(mgr, WithHTTPClient(srv.Client()))
	items, err := client.SyncLibrary(context.Background(), st)
	if err != nil {
		t.Fatalf("SyncLibrary should not abort on single series episode failure: %v", err)
	}
	if len(items) != 3 {
		t.Fatalf("expected all 3 items synced, got %d", len(items))
	}
	if gotFields != "ParentIndexNumber,IndexNumber" || gotUserID != "u-admin" {
		t.Fatalf("expected Fields=ParentIndexNumber,IndexNumber & UserId=u-admin, got Fields=%q UserId=%q", gotFields, gotUserID)
	}
	byID := make(map[string]model.EmbyItem)
	for _, it := range items {
		byID[it.ID] = it
	}
	if !reflect.DeepEqual(byID["ser-ok"].Episodes, []string{"S01E01"}) {
		t.Fatalf("expected ser-ok episodes [S01E01], got %v", byID["ser-ok"].Episodes)
	}
	if len(byID["ser-bad"].Episodes) != 0 {
		t.Fatalf("expected ser-bad episodes skipped (empty), got %v", byID["ser-bad"].Episodes)
	}
}

func TestEmbyHostNormalizationStripsSuffixes(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/emby/System/Info" {
			t.Errorf("unexpected path %q (doubled /emby?)", r.URL.Path)
			http.NotFound(w, r)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"ServerName": "HomeEmby", "Version": "4.8"})
	}))
	defer srv.Close()

	for _, suffix := range []string{"", "/", "/emby", "/emby/", "/web", "/web/", "/emby/web/", "/web/index.html"} {
		mgr := newTestConfigManager(t, srv.URL+suffix, "k", "u-admin")
		client := NewClient(mgr, WithHTTPClient(srv.Client()))
		info, err := client.TestConnection(context.Background())
		if err != nil || info != "HomeEmby/4.8" {
			t.Fatalf("host with suffix %q failed: info=%q err=%v", suffix, info, err)
		}
	}

	// Ensure hostname "emby" without port or subpath is NOT stripped
	if got := normalizeEmbyHost("http://emby"); got != "http://emby" {
		t.Fatalf("normalizeEmbyHost(http://emby) = %q, want http://emby", got)
	}
	if got := normalizeEmbyHost("https://nas.example.com/proxy/emby/"); got != "https://nas.example.com/proxy" {
		t.Fatalf("normalizeEmbyHost reverse proxy = %q", got)
	}
}

func TestEmbySyncLibraryBulkEpisodesPaginationAndPartialFallback(t *testing.T) {
	var bulkCalls atomic.Int32
	var show1Calls atomic.Int32
	var show2Calls atomic.Int32
	var show3Calls atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/emby/Users/u-admin/Views":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"Items": []map[string]any{
					{"Id": "lib-ani", "Name": "动漫", "CollectionType": "tvshows", "Path": "/media/anime"},
					{"Id": "lib-gm", "Name": "国漫", "CollectionType": "tvshows", "Path": "/media/anime/国漫"},
				},
			})
		case "/emby/Library/SelectableMediaFolders":
			_ = json.NewEncoder(w).Encode([]any{})
		case "/emby/Users/u-admin/Items":
			itypes := r.URL.Query().Get("IncludeItemTypes")
			if itypes == "Movie,Series" {
				_ = json.NewEncoder(w).Encode(map[string]any{
					"TotalRecordCount": 3,
					"Items": []map[string]any{
						{"Id": "ser-1", "Name": "诛仙", "Type": "Series", "ProductionYear": 2022, "Path": "/media/anime/国漫/诛仙 (2022)"},
						{"Id": "ser-2", "Name": "凡人修仙传", "Type": "Series", "ProductionYear": 2020, "Path": "/media/anime/凡人修仙传 (2020)"},
						{"Id": "ser-3", "Name": "柯南", "Type": "Series", "ProductionYear": 1996, "Path": "/media/anime/柯南 (1996)"},
					},
				})
				return
			}
			if itypes == "Episode" {
				bulkCalls.Add(1)
				if r.URL.Query().Get("IsMissing") != "false" {
					t.Errorf("expected IsMissing=false, got %q", r.URL.Query().Get("IsMissing"))
				}
				if !strings.Contains(r.URL.Query().Get("Fields"), "SeriesId") {
					t.Errorf("expected SeriesId in bulk Fields, got %q", r.URL.Query().Get("Fields"))
				}
				start, _ := strconv.Atoi(r.URL.Query().Get("StartIndex"))
				// Page 1 (start=0): 2 episodes (TotalRecordCount=4 forces pagination!)
				if start == 0 {
					_ = json.NewEncoder(w).Encode(map[string]any{
						"TotalRecordCount": 4,
						"Items": []map[string]any{
							{"Id": "ep-1", "SeriesId": "ser-1", "ParentIndexNumber": 1, "IndexNumber": 2},
							{"Id": "ep-2", "SeriesId": "ser-1", "ParentIndexNumber": 1, "IndexNumber": 1},
						},
					})
					return
				}
				// Page 2 (start=2): duplicate + ser-2 episode; ser-3 intentionally omitted to test partial fallback!
				_ = json.NewEncoder(w).Encode(map[string]any{
					"TotalRecordCount": 4,
					"Items": []map[string]any{
						{"Id": "ep-dup", "SeriesId": "ser-1", "ParentIndexNumber": 1, "IndexNumber": 1},
						{"Id": "ep-3", "SeriesId": "ser-2", "ParentIndexNumber": 2, "IndexNumber": 5},
					},
				})
				return
			}
			http.NotFound(w, r)
		case "/emby/Shows/ser-1/Episodes":
			show1Calls.Add(1)
			http.NotFound(w, r)
		case "/emby/Shows/ser-2/Episodes":
			show2Calls.Add(1)
			http.NotFound(w, r)
		case "/emby/Shows/ser-3/Episodes":
			show3Calls.Add(1)
			start, _ := strconv.Atoi(r.URL.Query().Get("StartIndex"))
			// Paginated fallback for long-running anime (TotalRecordCount=3 across 2 pages)
			if start == 0 {
				_ = json.NewEncoder(w).Encode(map[string]any{
					"TotalRecordCount": 3,
					"Items": []map[string]any{
						{"Id": "c1", "ParentIndexNumber": 1, "IndexNumber": 1},
						{"Id": "c2", "ParentIndexNumber": 1, "IndexNumber": 1001},
					},
				})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"TotalRecordCount": 3,
				"Items": []map[string]any{
					{"Id": "c3", "ParentIndexNumber": 1, "IndexNumber": 1002},
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	mgr := newTestConfigManager(t, srv.URL, "k", "u-admin")
	client := NewClient(mgr, WithHTTPClient(srv.Client()))

	items, err := client.SyncLibrary(context.Background(), nil)
	if err != nil {
		t.Fatalf("SyncLibrary bulk: %v", err)
	}
	if len(items) != 3 {
		t.Fatalf("expected 3 items, got %d", len(items))
	}
	if bulkCalls.Load() != 2 {
		t.Fatalf("expected 2 paginated bulk episode calls, got %d", bulkCalls.Load())
	}
	if show1Calls.Load() != 0 || show2Calls.Load() != 0 {
		t.Fatalf("series covered by bulk query must NOT hit /Shows/{id}/Episodes: ser1=%d ser2=%d", show1Calls.Load(), show2Calls.Load())
	}
	if show3Calls.Load() != 2 {
		t.Fatalf("expected 2 paginated fallback calls for ser-3, got %d", show3Calls.Load())
	}

	byID := make(map[string]model.EmbyItem, len(items))
	for _, it := range items {
		byID[it.ID] = it
	}
	if !reflect.DeepEqual(byID["ser-1"].Episodes, []string{"S01E01", "S01E02"}) {
		t.Fatalf("ser-1 episodes = %v, want [S01E01 S01E02]", byID["ser-1"].Episodes)
	}
	if !reflect.DeepEqual(byID["ser-2"].Episodes, []string{"S02E05"}) {
		t.Fatalf("ser-2 episodes = %v, want [S02E05]", byID["ser-2"].Episodes)
	}
	if !reflect.DeepEqual(byID["ser-3"].Episodes, []string{"S01E01", "S01E1001", "S01E1002"}) {
		t.Fatalf("ser-3 episodes = %v, want [S01E01 S01E1001 S01E1002]", byID["ser-3"].Episodes)
	}
	// Verify longest-prefix compiled library matcher picked 国漫 over 动漫 for ser-1.
	if byID["ser-1"].LibraryName != "国漫" || byID["ser-2"].LibraryName != "动漫" {
		t.Fatalf("unexpected LibraryName matching: ser-1=%q ser-2=%q", byID["ser-1"].LibraryName, byID["ser-2"].LibraryName)
	}
}

func TestEmbyGetLibrariesCacheTryRefreshAndHTTPPooling(t *testing.T) {
	var viewsCalls atomic.Int32
	var refreshLibCalls atomic.Int32
	var refreshItemCalls atomic.Int32
	var failViews atomic.Bool

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/emby/Users/u-admin/Views":
			viewsCalls.Add(1)
			if failViews.Load() {
				http.Error(w, "temporary error", http.StatusInternalServerError)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"Items": []map[string]any{
					{"Id": "lib-1", "Name": "电影", "CollectionType": "movies", "Path": "/media/movies"},
				},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/emby/Library/SelectableMediaFolders":
			_ = json.NewEncoder(w).Encode([]any{})
		case r.Method == http.MethodPost && r.URL.Path == "/emby/Library/Refresh":
			refreshLibCalls.Add(1)
			w.WriteHeader(http.StatusNoContent)
		case r.Method == http.MethodGet && r.URL.Path == "/emby/Items":
			if r.URL.Query().Get("SearchTerm") == "流浪地球2" {
				_ = json.NewEncoder(w).Encode(map[string]any{
					"Items": []map[string]any{
						{"Id": "mov-1", "Name": "流浪地球2", "ProductionYear": 2023},
					},
				})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"Items": []any{}})
		case r.Method == http.MethodPost && r.URL.Path == "/emby/Items/mov-1/Refresh":
			refreshItemCalls.Add(1)
			w.WriteHeader(http.StatusNoContent)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	mgr := newTestConfigManager(t, srv.URL, "k", "u-admin")
	client := NewClient(mgr, WithHTTPClient(srv.Client()))
	ctx := context.Background()

	// 1. GetLibraries caches for 30s on clean success.
	libs1, err := client.GetLibraries(ctx)
	if err != nil || len(libs1) != 1 {
		t.Fatalf("first GetLibraries: libs=%+v err=%v", libs1, err)
	}
	// Mutating returned slice must not corrupt cache.
	libs1[0].Name = "MUTATED"
	libs1[0].Paths[0] = "/mutated"

	libs2, err := client.GetLibraries(ctx)
	if err != nil || len(libs2) != 1 || libs2[0].Name != "电影" || libs2[0].Paths[0] != "/media/movies" {
		t.Fatalf("cached GetLibraries corrupted or missed: %+v err=%v", libs2, err)
	}
	if viewsCalls.Load() != 1 {
		t.Fatalf("expected 1 Views call due to 30s cache, got %d", viewsCalls.Load())
	}

	// 2. RefreshLibrary invalidates GetLibraries cache.
	if err := client.RefreshLibrary(ctx); err != nil {
		t.Fatalf("RefreshLibrary: %v", err)
	}
	if _, err := client.GetLibraries(ctx); err != nil {
		t.Fatalf("GetLibraries after refresh: %v", err)
	}
	if viewsCalls.Load() != 2 {
		t.Fatalf("expected cache invalidated after RefreshLibrary (2 Views calls), got %d", viewsCalls.Load())
	}

	// 3. Partial error in GetLibraries bypasses cache (does not cache degraded response).
	client.invalidateLibrariesCache()
	failViews.Store(true)
	_, _ = client.GetLibraries(ctx)
	failViews.Store(false)
	libs3, err := client.GetLibraries(ctx)
	if err != nil || len(libs3) != 1 {
		t.Fatalf("expected uncached retry after error to succeed: libs=%+v err=%v", libs3, err)
	}

	// 4. TryRefreshByMedia refreshes existing item without RefreshLibrary, and returns (false, nil) for missing item without RefreshLibrary.
	prevFullRefresh := refreshLibCalls.Load()
	found, err := client.TryRefreshByMedia(ctx, model.MediaTypeMovie, "流浪地球2", "2023")
	if err != nil || !found || refreshItemCalls.Load() != 1 || refreshLibCalls.Load() != prevFullRefresh {
		t.Fatalf("TryRefreshByMedia existing: found=%v err=%v itemCalls=%d fullCalls=%d", found, err, refreshItemCalls.Load(), refreshLibCalls.Load())
	}
	found2, err := client.TryRefreshByMedia(ctx, model.MediaTypeMovie, "不存在的电影", "2026")
	if err != nil || found2 || refreshLibCalls.Load() != prevFullRefresh {
		t.Fatalf("TryRefreshByMedia missing should NOT trigger full refresh: found=%v err=%v fullCalls=%d", found2, err, refreshLibCalls.Load())
	}

	// 5. HTTP client pooling keyed by TimeoutSeconds with dedicated transport.
	pooled := NewClient(mgr)
	hc1 := pooled.clientFor(config.EmbyConfig{TimeoutSeconds: 15})
	hc2 := pooled.clientFor(config.EmbyConfig{TimeoutSeconds: 15})
	if hc1 != hc2 {
		t.Fatal("expected pooled http.Client reused for identical TimeoutSeconds")
	}
	tr, ok := hc1.Transport.(*http.Transport)
	if !ok {
		t.Fatalf("expected *http.Transport, got %T", hc1.Transport)
	}
	if tr.MaxIdleConns != 64 || tr.MaxIdleConnsPerHost != 16 || tr.IdleConnTimeout != 90*time.Second {
		t.Fatalf("unexpected transport pool settings: MaxIdleConns=%d PerHost=%d Idle=%v", tr.MaxIdleConns, tr.MaxIdleConnsPerHost, tr.IdleConnTimeout)
	}
	hc3 := pooled.clientFor(config.EmbyConfig{TimeoutSeconds: 30})
	if hc3 == hc1 {
		t.Fatal("expected new http.Client when TimeoutSeconds changes")
	}
	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			if pooled.clientFor(config.EmbyConfig{TimeoutSeconds: 10 + (n % 2)}) == nil {
				t.Errorf("nil client")
			}
		}(i)
	}
	wg.Wait()
}

func TestEmbyLookupCacheSingleflightInvalidationAndScoping(t *testing.T) {
	var itemCalls atomic.Int32
	var epCalls atomic.Int32
	var slowLookup atomic.Bool

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/emby/Items":
			itemCalls.Add(1)
			if slowLookup.Load() {
				time.Sleep(30 * time.Millisecond)
			}
			q := r.URL.Query()
			if q.Get("AnyProviderIdEquals") == "tmdb.842675" {
				_ = json.NewEncoder(w).Encode(map[string]any{
					"Items": []map[string]any{
						{"Id": "mov-1", "Name": "流浪地球2", "ProductionYear": 2023, "ProviderIds": map[string]string{"Tmdb": "842675"}},
					},
				})
				return
			}
			if q.Get("AnyProviderIdEquals") == "tmdb.206484" {
				_ = json.NewEncoder(w).Encode(map[string]any{
					"Items": []map[string]any{
						{"Id": "ser-1", "Name": "诛仙", "ProductionYear": 2022, "ProviderIds": map[string]string{"Tmdb": "206484"}},
					},
				})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"Items": []any{}})

		case r.Method == http.MethodGet && r.URL.Path == "/emby/Shows/ser-1/Episodes":
			epCalls.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"TotalRecordCount": 2,
				"Items": []map[string]any{
					{"Id": "e1", "ParentIndexNumber": 1, "IndexNumber": 1},
					{"Id": "e2", "ParentIndexNumber": 1, "IndexNumber": 2},
				},
			})

		case r.Method == http.MethodPost && r.URL.Path == "/emby/Library/Refresh":
			w.WriteHeader(http.StatusNoContent)

		case r.Method == http.MethodPost && r.URL.Path == "/emby/Items/mov-1/Refresh":
			w.WriteHeader(http.StatusNoContent)

		case r.Method == http.MethodGet && r.URL.Path == "/emby/Users/u-admin/Views":
			_ = json.NewEncoder(w).Encode(map[string]any{"Items": []any{}})
		case r.Method == http.MethodGet && r.URL.Path == "/emby/Library/SelectableMediaFolders":
			_ = json.NewEncoder(w).Encode([]any{})
		case r.Method == http.MethodGet && r.URL.Path == "/emby/Users/u-admin/Items":
			_ = json.NewEncoder(w).Encode(map[string]any{"TotalRecordCount": 0, "Items": []any{}})

		case r.Method == http.MethodGet && r.URL.Path == "/emby/Users/u-admin/Items/mov-1":
			_ = json.NewEncoder(w).Encode(map[string]any{"Id": "mov-1", "Name": "流浪地球2", "Tags": []string{}})
		case r.Method == http.MethodPost && r.URL.Path == "/emby/Items/mov-1":
			w.WriteHeader(http.StatusNoContent)

		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	mgr := newTestConfigManager(t, srv.URL, "k1", "u-admin")
	client := NewClient(mgr, WithHTTPClient(srv.Client()))
	ctx := context.Background()

	// 1. Singleflight coalescing on concurrent identical ExistsMovie lookups -> 1 HTTP call!
	slowLookup.Store(true)
	const workers = 8
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ok, err := client.ExistsMovie(ctx, "流浪地球2", "2023", "842675")
			if err != nil || !ok {
				t.Errorf("concurrent ExistsMovie failed: ok=%v err=%v", ok, err)
			}
		}()
	}
	wg.Wait()
	slowLookup.Store(false)
	if itemCalls.Load() != 1 {
		t.Fatalf("expected 1 coalesced ExistsMovie HTTP call, got %d", itemCalls.Load())
	}

	// 2. Positive lookup cache hit -> 0 extra HTTP calls.
	ok, err := client.ExistsMovie(ctx, "流浪地球2", "2023", "842675")
	if err != nil || !ok || itemCalls.Load() != 1 {
		t.Fatalf("expected cached ExistsMovie hit, got ok=%v err=%v calls=%d", ok, err, itemCalls.Load())
	}

	// 3. Negative lookup cache hit -> 1 HTTP call total for two misses.
	beforeMiss := itemCalls.Load()
	okMiss1, err := client.ExistsMovie(ctx, "不存在的电影", "2025", "")
	if err != nil || okMiss1 {
		t.Fatalf("first miss failed: ok=%v err=%v", okMiss1, err)
	}
	okMiss2, err := client.ExistsMovie(ctx, "不存在的电影", "2025", "")
	if err != nil || okMiss2 {
		t.Fatalf("second miss failed: ok=%v err=%v", okMiss2, err)
	}
	if itemCalls.Load()-beforeMiss != 1 {
		t.Fatalf("expected negative cache to keep miss at 1 HTTP call, got %d", itemCalls.Load()-beforeMiss)
	}

	// 4. MissingEpisodes caches both series lookup and season episodes across different totalEpisodes.
	m1, err := client.MissingEpisodes(ctx, "诛仙", "2022", "206484", 1, 4)
	if err != nil || !reflect.DeepEqual(m1, []int{3, 4}) {
		t.Fatalf("first MissingEpisodes: m=%v err=%v", m1, err)
	}
	beforeEpCalls := epCalls.Load()
	beforeItemCalls := itemCalls.Load()
	m2, err := client.MissingEpisodes(ctx, "诛仙", "2022", "206484", 1, 5)
	if err != nil || !reflect.DeepEqual(m2, []int{3, 4, 5}) {
		t.Fatalf("cached MissingEpisodes: m=%v err=%v", m2, err)
	}
	if epCalls.Load() != beforeEpCalls || itemCalls.Load() != beforeItemCalls {
		t.Fatalf("expected 0 extra calls on cached MissingEpisodes, got ep=%d->%d item=%d->%d",
			beforeEpCalls, epCalls.Load(), beforeItemCalls, itemCalls.Load())
	}

	// 5. RefreshLibrary invalidates both item and season-episode lookup caches.
	if err := client.RefreshLibrary(ctx); err != nil {
		t.Fatalf("RefreshLibrary: %v", err)
	}
	if _, err := client.MissingEpisodes(ctx, "诛仙", "2022", "206484", 1, 4); err != nil {
		t.Fatalf("MissingEpisodes after RefreshLibrary: %v", err)
	}
	if epCalls.Load() != beforeEpCalls+1 || itemCalls.Load() != beforeItemCalls+1 {
		t.Fatalf("expected RefreshLibrary to invalidate lookup cache: ep=%d item=%d", epCalls.Load(), itemCalls.Load())
	}

	// 6. RefreshItem, SyncLibrary, and AddItemTags each invalidate lookup cache.
	before := itemCalls.Load()
	if err := client.RefreshItem(ctx, "mov-1"); err != nil {
		t.Fatalf("RefreshItem: %v", err)
	}
	_, _ = client.ExistsMovie(ctx, "流浪地球2", "2023", "842675")
	if itemCalls.Load() != before+1 {
		t.Fatalf("expected RefreshItem to invalidate lookup cache")
	}

	before = itemCalls.Load()
	if _, err := client.SyncLibrary(ctx, nil); err != nil {
		t.Fatalf("SyncLibrary: %v", err)
	}
	_, _ = client.ExistsMovie(ctx, "流浪地球2", "2023", "842675")
	if itemCalls.Load() != before+1 {
		t.Fatalf("expected SyncLibrary to invalidate lookup cache")
	}

	before = itemCalls.Load()
	if _, err := client.AddItemTags(ctx, "mov-1", []string{"4K"}); err != nil {
		t.Fatalf("AddItemTags: %v", err)
	}
	_, _ = client.ExistsMovie(ctx, "流浪地球2", "2023", "842675")
	if itemCalls.Load() != before+1 {
		t.Fatalf("expected AddItemTags to invalidate lookup cache")
	}

	// 7. Lookup cache is scoped by host|apiKey|userID.
	before = itemCalls.Load()
	cfg := mgr.Get()
	cfg.Emby.APIKey = "k2"
	if err := mgr.Update(cfg); err != nil {
		t.Fatalf("update apiKey: %v", err)
	}
	_, _ = client.ExistsMovie(ctx, "流浪地球2", "2023", "842675")
	if itemCalls.Load() != before+1 {
		t.Fatalf("expected apiKey change to bypass old lookup cache scope")
	}

	// 8. Bounded capacity batch eviction keeps lookupCache under embyLookupCacheMaxEntries.
	gen := client.currentLookupGen()
	client.lookupMu.Lock()
	client.lookupCache = make(map[string]embyLookupEntry, embyLookupCacheMaxEntries)
	baseTime := time.Now().Add(time.Minute)
	for i := 0; i < embyLookupCacheMaxEntries; i++ {
		client.lookupCache["k-"+strconv.Itoa(i)] = embyLookupEntry{
			expiresAt: baseTime.Add(time.Duration(i) * time.Millisecond),
		}
	}
	client.lookupMu.Unlock()
	client.putLookupItem("k-new", &embyAPIItem{ID: "new"}, gen)
	client.lookupMu.RLock()
	gotLen := len(client.lookupCache)
	_, oldestStillThere := client.lookupCache["k-0"]
	_, newestStillThere := client.lookupCache["k-new"]
	client.lookupMu.RUnlock()
	wantMax := embyLookupCacheMaxEntries - embyLookupCacheMaxEntries/10 + 1
	if gotLen > wantMax || oldestStillThere || !newestStillThere {
		t.Fatalf("unexpected lookupCache eviction: len=%d want<=%d oldest=%v newest=%v", gotLen, wantMax, oldestStillThere, newestStillThere)
	}
}

func TestEmbyStreamingDecodeAndPaginatedMissingEpisodes(t *testing.T) {
	var pageCalls atomic.Int32
	var seenUserIDs []string
	var mu sync.Mutex

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/emby/Items":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"Items": []map[string]any{
					{"Id": "ser-long", "Name": "柯南", "ProductionYear": 1996, "ProviderIds": map[string]string{"Tmdb": "30983"}},
				},
			})
		case "/emby/Shows/ser-long/Episodes":
			pageCalls.Add(1)
			q := r.URL.Query()
			mu.Lock()
			seenUserIDs = append(seenUserIDs, q.Get("UserId"))
			mu.Unlock()
			if q.Get("Limit") != strconv.Itoa(embyEpisodePageSize) {
				t.Errorf("expected Limit=%d, got %q", embyEpisodePageSize, q.Get("Limit"))
			}
			start, _ := strconv.Atoi(q.Get("StartIndex"))
			w.Header().Set("Content-Type", "application/json")
			if start == 0 {
				// Include trailing whitespace/bytes to verify doJSONDecode drains tail cleanly.
				_, _ = w.Write([]byte(`{"TotalRecordCount":5,"Items":[{"ParentIndexNumber":1,"IndexNumber":1},{"ParentIndexNumber":1,"IndexNumber":2},{"ParentIndexNumber":2,"IndexNumber":3}]}   ` + "\n"))
				return
			}
			_, _ = w.Write([]byte(`{"TotalRecordCount":5,"Items":[{"ParentIndexNumber":1,"IndexNumber":4},{"ParentIndexNumber":1,"IndexNumber":4}]}`))
		case "/emby/Broken":
			http.Error(w, "upstream failure details", http.StatusBadGateway)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	mgr := newTestConfigManager(t, srv.URL, "secret-token-abc", "u-admin")
	client := NewClient(mgr, WithHTTPClient(srv.Client()))
	ctx := context.Background()

	missing, err := client.MissingEpisodes(ctx, "柯南", "1996", "30983", 1, 6)
	if err != nil {
		t.Fatalf("MissingEpisodes paginated: %v", err)
	}
	want := []int{3, 5, 6}
	if !reflect.DeepEqual(missing, want) {
		t.Fatalf("paginated missing = %v, want %v", missing, want)
	}
	if pageCalls.Load() != 2 {
		t.Fatalf("expected 2 paginated episode pages, got %d", pageCalls.Load())
	}
	for _, uid := range seenUserIDs {
		if uid != "u-admin" {
			t.Fatalf("expected UserId=u-admin on MissingEpisodes pages, got %v", seenUserIDs)
		}
	}

	// Verify doJSONDecode non-2xx error handling scrubs API key and reports status code.
	var dummy map[string]any
	status, err := client.doJSONDecode(ctx, http.MethodGet, "/emby/Broken", nil, nil, &dummy)
	if status != http.StatusBadGateway || err == nil || !strings.Contains(err.Error(), "HTTP 502") {
		t.Fatalf("expected HTTP 502 error from doJSONDecode, got status=%d err=%v", status, err)
	}
	if strings.Contains(err.Error(), "secret-token-abc") {
		t.Fatalf("API key leaked in doJSONDecode error: %v", err)
	}
}

func TestEmbyGenerationScopedSingleflightAndPostPOSTInvalidation(t *testing.T) {
	t.Run("post-invalidation ExistsMovie does not coalesce onto stale itemLookupSF flight", func(t *testing.T) {
		var itemCalls atomic.Int32
		var movieAdded atomic.Bool
		firstStarted := make(chan struct{})
		releaseFirst := make(chan struct{})

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/emby/Items" {
				http.NotFound(w, r)
				return
			}
			callNum := itemCalls.Add(1)
			if callNum == 1 {
				close(firstStarted)
				<-releaseFirst
				// Stale pre-invalidation response: movie not found yet.
				_ = json.NewEncoder(w).Encode(map[string]any{"Items": []any{}})
				return
			}
			if movieAdded.Load() {
				_ = json.NewEncoder(w).Encode(map[string]any{
					"Items": []map[string]any{
						{"Id": "mov-new", "Name": "流浪地球2", "ProductionYear": 2023, "ProviderIds": map[string]string{"Tmdb": "842675"}},
					},
				})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"Items": []any{}})
		}))
		defer srv.Close()

		mgr := newTestConfigManager(t, srv.URL, "k", "u-admin")
		client := NewClient(mgr, WithHTTPClient(srv.Client()))
		ctx := context.Background()

		// Caller 1 starts under gen 0 and blocks mid-flight.
		// Pass empty title so findMediaItemUncached performs a single AnyProviderIdEquals lookup.
		c1Done := make(chan bool, 1)
		go func() {
			ok, err := client.ExistsMovie(ctx, "", "2023", "842675")
			if err != nil {
				t.Errorf("caller 1 error: %v", err)
			}
			c1Done <- ok
		}()

		<-firstStarted

		// Invalidate cache (advances lookupGen) and publish the new movie on Emby.
		movieAdded.Store(true)
		client.invalidateLookupCache()

		// Caller 2 starts under gen 1 while Caller 1 is STILL blocked: must NOT coalesce onto gen 0!
		c2Ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		ok2, err := client.ExistsMovie(c2Ctx, "", "2023", "842675")
		if err != nil || !ok2 {
			t.Fatalf("caller 2 should bypass stale gen-0 singleflight and observe new movie: ok=%v err=%v", ok2, err)
		}
		if itemCalls.Load() != 2 {
			t.Fatalf("expected 2 independent HTTP calls across gen 0 and gen 1, got %d", itemCalls.Load())
		}

		// Release stale Caller 1; its result must NOT overwrite gen-1 cache.
		close(releaseFirst)
		if ok1 := <-c1Done; ok1 {
			t.Fatalf("expected stale caller 1 to return false, got true")
		}

		ok3, err := client.ExistsMovie(ctx, "", "2023", "842675")
		if err != nil || !ok3 || itemCalls.Load() != 2 {
			t.Fatalf("expected cached gen-1 hit (true, 0 extra calls) after stale caller 1 finished: ok=%v err=%v calls=%d", ok3, err, itemCalls.Load())
		}
	})

	t.Run("post-invalidation MissingEpisodes does not coalesce onto stale seasonEpSF flight", func(t *testing.T) {
		var epCalls atomic.Int32
		var ep2Added atomic.Bool
		firstEpStarted := make(chan struct{})
		releaseFirstEp := make(chan struct{})

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/emby/Items":
				_ = json.NewEncoder(w).Encode(map[string]any{
					"Items": []map[string]any{
						{"Id": "ser-sf", "Name": "诛仙", "ProductionYear": 2022, "ProviderIds": map[string]string{"Tmdb": "206484"}},
					},
				})
			case "/emby/Shows/ser-sf/Episodes":
				n := epCalls.Add(1)
				if n == 1 {
					close(firstEpStarted)
					<-releaseFirstEp
					// Stale pre-invalidation response: only episode 1 exists.
					_ = json.NewEncoder(w).Encode(map[string]any{
						"TotalRecordCount": 1,
						"Items":            []map[string]any{{"ParentIndexNumber": 1, "IndexNumber": 1}},
					})
					return
				}
				items := []map[string]any{{"ParentIndexNumber": 1, "IndexNumber": 1}}
				if ep2Added.Load() {
					items = append(items, map[string]any{"ParentIndexNumber": 1, "IndexNumber": 2})
				}
				_ = json.NewEncoder(w).Encode(map[string]any{
					"TotalRecordCount": len(items),
					"Items":            items,
				})
			default:
				http.NotFound(w, r)
			}
		}))
		defer srv.Close()

		mgr := newTestConfigManager(t, srv.URL, "k", "u-admin")
		client := NewClient(mgr, WithHTTPClient(srv.Client()))
		ctx := context.Background()

		c1Done := make(chan []int, 1)
		go func() {
			missing, err := client.MissingEpisodes(ctx, "诛仙", "2022", "206484", 1, 3)
			if err != nil {
				t.Errorf("caller 1 MissingEpisodes error: %v", err)
			}
			c1Done <- missing
		}()

		<-firstEpStarted

		ep2Added.Store(true)
		client.invalidateLookupCache()

		c2Ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		m2, err := client.MissingEpisodes(c2Ctx, "诛仙", "2022", "206484", 1, 3)
		if err != nil || !reflect.DeepEqual(m2, []int{3}) {
			t.Fatalf("caller 2 should bypass stale gen-0 seasonEpSF and see only ep 3 missing: got %v err=%v", m2, err)
		}
		if epCalls.Load() != 2 {
			t.Fatalf("expected 2 independent episode HTTP calls across generations, got %d", epCalls.Load())
		}

		close(releaseFirstEp)
		m1 := <-c1Done
		if !reflect.DeepEqual(m1, []int{2, 3}) {
			t.Fatalf("expected stale caller 1 to return [2 3], got %v", m1)
		}

		m3, err := client.MissingEpisodes(ctx, "诛仙", "2022", "206484", 1, 3)
		if err != nil || !reflect.DeepEqual(m3, []int{3}) || epCalls.Load() != 2 {
			t.Fatalf("expected cached gen-1 episode result [3] with 0 extra calls: got %v err=%v epCalls=%d", m3, err, epCalls.Load())
		}
	})

	t.Run("RefreshLibrary invalidates lookup and libraries caches post-POST", func(t *testing.T) {
		var itemCalls atomic.Int32
		var viewsCalls atomic.Int32
		var refreshed atomic.Bool
		postEntered := make(chan struct{})
		releasePost := make(chan struct{})

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodPost && r.URL.Path == "/emby/Library/Refresh":
				close(postEntered)
				<-releasePost
				w.WriteHeader(http.StatusNoContent)
			case r.Method == http.MethodGet && r.URL.Path == "/emby/Items":
				itemCalls.Add(1)
				if refreshed.Load() {
					_ = json.NewEncoder(w).Encode(map[string]any{
						"Items": []map[string]any{
							{"Id": "mov-after", "Name": "沙丘2", "ProductionYear": 2024, "ProviderIds": map[string]string{"Tmdb": "693134"}},
						},
					})
					return
				}
				_ = json.NewEncoder(w).Encode(map[string]any{"Items": []any{}})
			case r.Method == http.MethodGet && r.URL.Path == "/emby/Users/u-admin/Views":
				viewsCalls.Add(1)
				name := "旧媒体库"
				if refreshed.Load() {
					name = "新媒体库"
				}
				_ = json.NewEncoder(w).Encode(map[string]any{
					"Items": []map[string]any{{"Id": "lib-1", "Name": name, "CollectionType": "movies", "Path": "/media/movies"}},
				})
			case r.Method == http.MethodGet && r.URL.Path == "/emby/Library/SelectableMediaFolders":
				_ = json.NewEncoder(w).Encode([]any{})
			default:
				http.NotFound(w, r)
			}
		}))
		defer srv.Close()

		mgr := newTestConfigManager(t, srv.URL, "k", "u-admin")
		client := NewClient(mgr, WithHTTPClient(srv.Client()))
		ctx := context.Background()

		refreshErrCh := make(chan error, 1)
		go func() {
			refreshErrCh <- client.RefreshLibrary(ctx)
		}()

		<-postEntered

		// Lookups racing with the in-flight RefreshLibrary POST populate stale entries under the pre-POST gen.
		okBefore, err := client.ExistsMovie(ctx, "沙丘2", "2024", "693134")
		if err != nil || okBefore {
			t.Fatalf("expected stale false during in-flight POST: ok=%v err=%v", okBefore, err)
		}
		libsBefore, err := client.GetLibraries(ctx)
		if err != nil || len(libsBefore) != 1 || libsBefore[0].Name != "旧媒体库" {
			t.Fatalf("expected stale library during in-flight POST: libs=%+v err=%v", libsBefore, err)
		}

		// Emby finishes scan and POST returns 204 -> post-POST invalidation must wipe the racing stale entries!
		callsBeforePostDone := itemCalls.Load()
		refreshed.Store(true)
		close(releasePost)
		if err := <-refreshErrCh; err != nil {
			t.Fatalf("RefreshLibrary failed: %v", err)
		}

		okAfter, err := client.ExistsMovie(ctx, "沙丘2", "2024", "693134")
		if err != nil || !okAfter || itemCalls.Load() != callsBeforePostDone+1 {
			t.Fatalf("expected post-POST invalidation to fetch fresh ExistsMovie=true: ok=%v err=%v calls=%d (before=%d)", okAfter, err, itemCalls.Load(), callsBeforePostDone)
		}
		libsAfter, err := client.GetLibraries(ctx)
		if err != nil || len(libsAfter) != 1 || libsAfter[0].Name != "新媒体库" || viewsCalls.Load() != 2 {
			t.Fatalf("expected post-POST invalidation to fetch fresh GetLibraries: libs=%+v err=%v viewsCalls=%d", libsAfter, err, viewsCalls.Load())
		}
	})

	t.Run("RefreshItem invalidates lookup cache post-POST", func(t *testing.T) {
		var itemCalls atomic.Int32
		var refreshed atomic.Bool
		postEntered := make(chan struct{})
		releasePost := make(chan struct{})

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodPost && r.URL.Path == "/emby/Items/mov-1/Refresh":
				close(postEntered)
				<-releasePost
				w.WriteHeader(http.StatusNoContent)
			case r.Method == http.MethodGet && r.URL.Path == "/emby/Items":
				itemCalls.Add(1)
				if refreshed.Load() {
					_ = json.NewEncoder(w).Encode(map[string]any{
						"Items": []map[string]any{
							{"Id": "mov-1", "Name": "奥本海默", "ProductionYear": 2023, "ProviderIds": map[string]string{"Tmdb": "872585"}},
						},
					})
					return
				}
				_ = json.NewEncoder(w).Encode(map[string]any{"Items": []any{}})
			default:
				http.NotFound(w, r)
			}
		}))
		defer srv.Close()

		mgr := newTestConfigManager(t, srv.URL, "k", "u-admin")
		client := NewClient(mgr, WithHTTPClient(srv.Client()))
		ctx := context.Background()

		refreshErrCh := make(chan error, 1)
		go func() {
			refreshErrCh <- client.RefreshItem(ctx, "mov-1")
		}()

		<-postEntered

		// Lookup racing during RefreshItem POST caches stale false under intermediate generation.
		okDuring, err := client.ExistsMovie(ctx, "奥本海默", "2023", "872585")
		if err != nil || okDuring {
			t.Fatalf("expected stale false during RefreshItem POST: ok=%v err=%v", okDuring, err)
		}

		callsBeforePostDone := itemCalls.Load()
		refreshed.Store(true)
		close(releasePost)
		if err := <-refreshErrCh; err != nil {
			t.Fatalf("RefreshItem failed: %v", err)
		}

		okAfter, err := client.ExistsMovie(ctx, "奥本海默", "2023", "872585")
		if err != nil || !okAfter || itemCalls.Load() != callsBeforePostDone+1 {
			t.Fatalf("expected post-POST invalidation in RefreshItem to fetch fresh true: ok=%v err=%v calls=%d (before=%d)", okAfter, err, itemCalls.Load(), callsBeforePostDone)
		}
	})
}

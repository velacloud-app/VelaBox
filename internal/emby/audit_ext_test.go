package emby

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"velabox/internal/store"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func jsonResponse(status int, body any) *http.Response {
	var raw []byte
	if body != nil {
		raw, _ = json.Marshal(body)
	}
	return &http.Response{
		StatusCode: status,
		Header:     http.Header{"Content-Type": []string{"application/json"}},
		Body:       io.NopCloser(bytes.NewReader(raw)),
	}
}

func TestEmbySyncLibraryExtractsTagsGenresStatusAndExtraVideos(t *testing.T) {
	hc := &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			switch r.URL.Path {
			case "/emby/Users/u-admin/Views":
				return jsonResponse(http.StatusOK, map[string]any{
					"Items": []map[string]any{
						{"Id": "lib-tv", "Name": "剧集", "CollectionType": "tvshows", "Path": "/media/tv"},
						{"Id": "lib-edu", "Name": "教育课程", "CollectionType": "homevideos", "Path": "/media/edu"},
					},
				}), nil
			case "/emby/Library/SelectableMediaFolders":
				return jsonResponse(http.StatusOK, []any{}), nil
			case "/emby/Users/u-admin/Items":
				if r.URL.Query().Get("IncludeItemTypes") == "Movie,Series" {
					if !strings.Contains(r.URL.Query().Get("Fields"), "Tags") {
						t.Errorf("expected Tags in Fields, got %q", r.URL.Query().Get("Fields"))
					}
					return jsonResponse(http.StatusOK, map[string]any{
						"TotalRecordCount": 2,
						"Items": []map[string]any{
							{
								"Id":             "ser-1",
								"Name":           "三体",
								"OriginalTitle":  "Three-Body",
								"Type":           "Series",
								"ProductionYear": 2023,
								"Path":           "/media/tv/国产剧/三体 (2023)",
								"ProviderIds":    map[string]string{"Tmdb": "197067"},
								"Tags":           []string{"科幻"},
								"TagItems":       []map[string]any{{"Name": "科幻", "Id": 10}, {"Name": "国产", "Id": 11}},
								"Genres":         []string{"Sci-Fi", "Drama"},
								"Status":         "Ended",
							},
							{
								"Id":   "mov-edu",
								"Name": "新概念英语第一册 第01课",
								"Type": "Movie",
								"Path": "/media/edu/新概念英语第一册 第01课.mp4",
							},
						},
					}), nil
				}
				if r.URL.Query().Get("IncludeItemTypes") == "Video" {
					return jsonResponse(http.StatusOK, map[string]any{
						"TotalRecordCount": 2,
						"Items": []map[string]any{
							{
								"Id":   "vid-1",
								"Name": "Python零基础入门教程 第01讲",
								"Type": "Video",
								"Path": "/media/edu/Python零基础入门教程/01.mp4",
							},
							{
								"Id":   "ep-skip",
								"Name": "Ignored Episode",
								"Type": "Episode",
								"Path": "/media/tv/三体/S01E01.mkv",
							},
						},
					}), nil
				}
				return jsonResponse(http.StatusNotFound, nil), nil
			case "/emby/Shows/ser-1/Episodes":
				return jsonResponse(http.StatusOK, map[string]any{
					"Items": []map[string]any{
						{"Id": "e1", "ParentIndexNumber": 1, "IndexNumber": 1},
						{"Id": "e2", "ParentIndexNumber": 1, "IndexNumber": 2},
					},
				}), nil
			default:
				return jsonResponse(http.StatusNotFound, nil), nil
			}
		}),
	}

	mgr := newTestConfigManager(t, "http://emby.local:8096", "secret-token", "u-admin")
	st, err := store.Open(filepath.Join(t.TempDir(), "emby-ext.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	client := NewClient(mgr, WithHTTPClient(hc))
	items, err := client.SyncLibrary(context.Background(), st)
	if err != nil {
		t.Fatalf("SyncLibrary: %v", err)
	}
	if len(items) != 2 {
		t.Fatalf("expected 2 items, got %d", len(items))
	}

	persisted, err := st.ListEmbyItems("Series", 50)
	if err != nil || len(persisted) != 1 {
		t.Fatalf("ListEmbyItems Series: %v len=%d", err, len(persisted))
	}
	if !reflect.DeepEqual(persisted[0].Tags, []string{"科幻", "国产"}) {
		t.Fatalf("expected merged tags [科幻 国产], got %v", persisted[0].Tags)
	}
	if !reflect.DeepEqual(persisted[0].Genres, []string{"Sci-Fi", "Drama"}) || persisted[0].Status != "Ended" {
		t.Fatalf("unexpected genres/status: genres=%v status=%q", persisted[0].Genres, persisted[0].Status)
	}

	videos, err := client.FetchLibraryExtraVideos(context.Background())
	if err != nil {
		t.Fatalf("FetchLibraryExtraVideos: %v", err)
	}
	if len(videos) != 1 || videos[0].ID != "vid-1" || videos[0].LibraryName != "教育课程" {
		t.Fatalf("unexpected extra videos: %+v", videos)
	}
}

func TestEmbyAddItemTagsPreservesFullDTOAndLocksTags(t *testing.T) {
	var postedDTO map[string]any
	hc := &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			if r.Method == http.MethodGet && r.URL.Path == "/emby/Users/u-admin/Items/item-edu-1" {
				return jsonResponse(http.StatusOK, map[string]any{
					"Id":          "item-edu-1",
					"Name":        "新概念英语第一册",
					"Overview":    "Keep this overview intact",
					"Path":        "/media/edu/nce1.mp4",
					"Tags":        []string{},
					"TagItems":    []map[string]any{{"Name": "已有标签", "Id": 42}},
					"LockedFields": []string{"Name"},
				}), nil
			}
			if r.Method == http.MethodPost && r.URL.Path == "/emby/Items/item-edu-1" {
				body, _ := io.ReadAll(r.Body)
				if err := json.Unmarshal(body, &postedDTO); err != nil {
					t.Errorf("unmarshal posted DTO: %v", err)
				}
				return jsonResponse(http.StatusNoContent, nil), nil
			}
			return jsonResponse(http.StatusNotFound, nil), nil
		}),
	}

	mgr := newTestConfigManager(t, "http://emby.local:8096", "secret-key-xyz", "u-admin")
	client := NewClient(mgr, WithHTTPClient(hc))

	merged, err := client.AddItemTags(context.Background(), "item-edu-1", []string{"教育", "语言学习", "已有标签"})
	if err != nil {
		t.Fatalf("AddItemTags: %v", err)
	}
	wantTags := []string{"已有标签", "教育", "语言学习"}
	if !reflect.DeepEqual(merged, wantTags) {
		t.Fatalf("merged tags = %v, want %v", merged, wantTags)
	}
	if postedDTO == nil {
		t.Fatal("expected POST /emby/Items/item-edu-1 to be called")
	}
	if postedDTO["Overview"] != "Keep this overview intact" {
		t.Fatalf("existing Overview field was lost: %v", postedDTO["Overview"])
	}
	// Verify LockedFields preserved Name and added Tags.
	locked := extractDTOStringSlice(postedDTO["LockedFields"])
	if !reflect.DeepEqual(locked, []string{"Name", "Tags"}) {
		t.Fatalf("LockedFields = %v, want [Name Tags]", locked)
	}
	// Verify TagItems kept existing Id=42 for "已有标签".
	tagItems, ok := postedDTO["TagItems"].([]any)
	if !ok || len(tagItems) != 3 {
		t.Fatalf("expected 3 TagItems, got %#v", postedDTO["TagItems"])
	}
	firstObj := tagItems[0].(map[string]any)
	if firstObj["Name"] != "已有标签" || firstObj["Id"] != float64(42) {
		t.Fatalf("expected preserved TagItem Id=42, got %#v", firstObj)
	}

	// Verify secret scrubbing on network failure.
	failClient := NewClient(mgr, WithHTTPClient(&http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			return nil, errors.New("dial failed for " + r.URL.String())
		}),
	}))
	_, err = failClient.AddItemTags(context.Background(), "item-edu-1", []string{"教育"})
	if err == nil {
		t.Fatal("expected error from failing transport")
	}
	if strings.Contains(err.Error(), "secret-key-xyz") {
		t.Fatalf("API key leaked in error: %s", err.Error())
	}
}

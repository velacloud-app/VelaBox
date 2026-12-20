package media

import (
	"bytes"
	"context"
	"encoding/json"
	"image"
	"image/color"
	"image/jpeg"
	"image/png"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"velabox/internal/ai"
	"velabox/internal/bangumi"
	"velabox/internal/config"
	"velabox/internal/douban"
	"velabox/internal/fanart"
	"velabox/internal/store"
)

func makeTestJPEGBytes(t *testing.T, w, h int) []byte {
	t.Helper()
	img := image.NewRGBA(image.Rect(0, 0, w, h))
	for y := 0; y < h; y++ {
		for x := 0; x < w; x++ {
			img.SetRGBA(x, y, color.RGBA{R: uint8((x * 3) % 255), G: uint8((y * 5) % 255), B: 140, A: 255})
		}
	}
	var buf bytes.Buffer
	if err := jpeg.Encode(&buf, img, &jpeg.Options{Quality: 85}); err != nil {
		t.Fatalf("encode jpeg: %v", err)
	}
	return buf.Bytes()
}

func makeTestTransparentPNGBytes(t *testing.T, w, h int) []byte {
	t.Helper()
	img := image.NewNRGBA(image.Rect(0, 0, w, h))
	for y := 0; y < h; y++ {
		for x := 0; x < w; x++ {
			alpha := uint8(0)
			if x > w/4 && x < 3*w/4 && y > h/4 && y < 3*h/4 {
				alpha = 220
			}
			img.SetNRGBA(x, y, color.NRGBA{R: 38, G: 184, B: 171, A: alpha})
		}
	}
	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		t.Fatalf("encode png: %v", err)
	}
	return buf.Bytes()
}

func TestHydrateItem_MultiSourceFallbackClearLogoAndSidecarDownload(t *testing.T) {
	tmp := t.TempDir()
	movieDir := filepath.Join(tmp, "movies", "盗梦空间 (2010)")
	animeDir := filepath.Join(tmp, "anime", "葬送的芙莉莲 (2023)", "Season 01")
	cnMovieDir := filepath.Join(tmp, "movies", "隐入尘烟 (2022)")
	seriesDir := filepath.Join(tmp, "tv", "幕府将军 (2024)", "Season 01")
	for _, d := range []string{movieDir, animeDir, cnMovieDir, seriesDir} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatalf("mkdir %s: %v", d, err)
		}
	}

	writeDummyVideo := func(path string) {
		t.Helper()
		if err := os.WriteFile(path, bytes.Repeat([]byte("V"), 4096), 0o644); err != nil {
			t.Fatalf("write video %s: %v", path, err)
		}
	}
	writeDummyVideo(filepath.Join(movieDir, "盗梦空间 (2010).mkv"))
	writeDummyVideo(filepath.Join(animeDir, "葬送的芙莉莲 S01E01.mkv"))
	writeDummyVideo(filepath.Join(cnMovieDir, "隐入尘烟 (2022).mkv"))
	writeDummyVideo(filepath.Join(seriesDir, "幕府将军 S01E01.mkv"))

	posterJPG := makeTestJPEGBytes(t, 400, 600)
	backdropJPG := makeTestJPEGBytes(t, 640, 360)
	logoPNG := makeTestTransparentPNGBytes(t, 320, 120)

	// 1. Mock TMDB API + TMDB Image CDN server
	var tmdbSrv *httptest.Server
	tmdbSrv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasPrefix(r.URL.Path, "/t/p/"):
			if strings.HasSuffix(r.URL.Path, ".png") {
				w.Header().Set("Content-Type", "image/png")
				_, _ = w.Write(logoPNG)
				return
			}
			w.Header().Set("Content-Type", "image/jpeg")
			if strings.Contains(r.URL.Path, "bg") {
				_, _ = w.Write(backdropJPG)
			} else {
				_, _ = w.Write(posterJPG)
			}
		case r.URL.Path == "/3/search/movie":
			q := r.URL.Query().Get("query")
			if strings.Contains(q, "盗梦空间") {
				_ = json.NewEncoder(w).Encode(map[string]any{
					"results": []map[string]any{{
						"id":             27205,
						"title":          "盗梦空间",
						"original_title": "Inception",
						"release_date":   "2010-07-16",
						"poster_path":    "/inc_default.jpg",
					}},
				})
				return
			}
			// Simulate TMDB miss for 隐入尘烟 so Douban fallback triggers
			_ = json.NewEncoder(w).Encode(map[string]any{"results": []any{}})
		case r.URL.Path == "/3/movie/27205":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":             27205,
				"imdb_id":        "tt1375666",
				"title":          "盗梦空间",
				"original_title": "Inception",
				"release_date":   "2010-07-16",
				"overview":       "梦境盗贼的故事",
				"vote_average":   8.8,
				"poster_path":    "/inc_default.jpg",
				"backdrop_path":  "/inc_bg_default.jpg",
				"images": map[string]any{
					"posters": []map[string]any{
						{"file_path": "/inc_zh_poster.jpg", "iso_639_1": "zh", "vote_average": 9.0, "vote_count": 30, "width": 1000},
					},
					"backdrops": []map[string]any{
						{"file_path": "/inc_clean_bg.jpg", "iso_639_1": nil, "vote_average": 9.1, "vote_count": 20, "width": 1920},
					},
					"logos": []map[string]any{
						{"file_path": "/inc_zh_logo.png", "iso_639_1": "zh", "vote_average": 8.7, "vote_count": 10, "width": 800},
					},
				},
			})
		case r.URL.Path == "/3/search/tv":
			q := r.URL.Query().Get("query")
			if strings.Contains(q, "幕府将军") {
				_ = json.NewEncoder(w).Encode(map[string]any{
					"results": []map[string]any{{
						"id":             126308,
						"name":           "幕府将军",
						"original_name":  "Shōgun",
						"first_air_date": "2024-02-27",
						"poster_path":    "/shogun_poster.jpg",
					}},
				})
				return
			}
			// Simulate TMDB miss for 葬送的芙莉莲 so Bangumi fallback triggers
			_ = json.NewEncoder(w).Encode(map[string]any{"results": []any{}})
		case r.URL.Path == "/3/tv/126308":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":             126308,
				"name":           "幕府将军",
				"original_name":  "Shōgun",
				"first_air_date": "2024-02-27",
				"overview":       "战国风云",
				"vote_average":   8.7,
				"poster_path":    "/shogun_poster.jpg",
				"backdrop_path":  "/shogun_bg.jpg",
				"external_ids": map[string]any{
					"imdb_id": "tt2788316",
					"tvdb_id": 392256,
				},
				// Intentionally no TMDB logos so Fanart.tv enriches ClearLogo!
				"seasons": []map[string]any{{
					"season_number": 1,
					"name":          "第一季",
					"episode_count": 10,
					"air_date":      "2024-02-27",
					"poster_path":   "/shogun_s1.jpg",
				}},
			})
		case r.URL.Path == "/3/tv/126308/season/1":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"episodes": []map[string]any{{
					"season_number":  1,
					"episode_number": 1,
					"name":           "按针",
					"still_path":     "/shogun_e01.jpg",
				}},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer tmdbSrv.Close()

	// 2. Mock remote image/API server for Bangumi + Douban + Fanart.tv
	var extSrv *httptest.Server
	extSrv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/img/frieren.jpg" || r.URL.Path == "/img/douban_cn.jpg":
			w.Header().Set("Content-Type", "image/jpeg")
			_, _ = w.Write(posterJPG)
		case r.URL.Path == "/img/shogun_fanart_logo.png":
			w.Header().Set("Content-Type", "image/png")
			_, _ = w.Write(logoPNG)
		case r.URL.Path == "/v0/search/subjects":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": []map[string]any{{
					"id":      400602,
					"type":    2,
					"name":    "葬送のフリーレン",
					"name_cn": "葬送的芙莉莲",
					"summary": "打倒魔王之后的奇幻旅程",
					"date":    "2023-09-29",
					"rating":  map[string]any{"score": 9.1},
					"images":  map[string]any{"large": extSrv.URL + "/img/frieren.jpg"},
				}},
			})
		case r.URL.Path == "/tv/392256":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"hdtvlogo": []map[string]any{{
					"url":   extSrv.URL + "/img/shogun_fanart_logo.png",
					"lang":  "zh",
					"likes": "15",
				}},
			})
		case strings.HasPrefix(r.URL.Path, "/api/v2/search/weixin"):
			_ = json.NewEncoder(w).Encode(map[string]any{
				"subjects": map[string]any{
					"items": []map[string]any{{
						"target_type": "movie",
						"target": map[string]any{
							"id":        "35131346",
							"title":     "隐入尘烟",
							"year":      "2022",
							"type":      "movie",
							"rating":    map[string]any{"value": 8.5},
							"cover_url": extSrv.URL + "/img/douban_cn.jpg",
						},
					}},
				},
			})
		case strings.HasPrefix(r.URL.Path, "/api/v2/movie/35131346"):
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":        "35131346",
				"title":     "隐入尘烟",
				"year":      "2022",
				"type":      "movie",
				"intro":     "西北农村的相濡以沫",
				"rating":    map[string]any{"value": 8.5},
				"cover_url": extSrv.URL + "/img/douban_cn.jpg",
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer extSrv.Close()

	extParsed, _ := url.Parse(extSrv.URL)

	cfgPath := filepath.Join(tmp, "config.yaml")
	cfgMgr, err := config.NewManager(cfgPath)
	if err != nil {
		t.Fatalf("new config manager: %v", err)
	}
	if _, err := cfgMgr.Modify(func(c *config.Config) error {
		c.Server.DataDir = filepath.Join(tmp, "data")
		c.Organizer.MoviePath = filepath.Join(tmp, "movies")
		c.Organizer.TVPath = filepath.Join(tmp, "tv")
		c.Organizer.AnimePath = filepath.Join(tmp, "anime")
		c.TMDB.APIKey = "test-tmdb-key"
		c.TMDB.Domain = tmdbSrv.URL
		c.TMDB.ImageDomain = tmdbSrv.URL
		c.Bangumi.Enabled = true
		c.Bangumi.BaseURL = extSrv.URL
		c.Fanart.Enabled = true
		c.Fanart.APIKey = "test-fanart-key"
		c.Fanart.BaseURL = extSrv.URL
		c.Media.Enabled = true
		c.Media.WriteNFO = true
		c.Media.DownloadArtwork = true
		return nil
	}); err != nil {
		t.Fatalf("modify config: %v", err)
	}

	st, err := store.Open(filepath.Join(tmp, "data", "velabox.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	tmdbClient := ai.NewTMDBClient(cfgMgr, tmdbSrv.Client())
	tmdbClient.SetStore(st)
	bgmClient := bangumi.NewClient(cfgMgr, st).WithBaseURL(extSrv.URL).WithHTTPClient(extSrv.Client())
	fanartClient := fanart.NewClient(cfgMgr, st).WithBaseURL(extSrv.URL).WithHTTPClient(extSrv.Client())
	doubanClient := douban.NewClient(cfgMgr,
		douban.WithBaseURLs(extSrv.URL, extSrv.URL),
		douban.WithHTTPClient(extSrv.Client()),
		douban.WithFrodoCredentials("test-frodo-key", "test-frodo-secret", "https://example.invalid/frodo"),
	)

	svc := NewService(cfgMgr, st, tmdbClient, nil)
	svc.SetBangumiClient(bgmClient)
	svc.SetFanartClient(fanartClient)
	svc.SetDoubanClient(doubanClient)
	svc.Artwork().SetAllowedRemoteHost(extParsed.Hostname())
	defer svc.Close()

	ctx := context.Background()
	if _, err := svc.ScanAll(ctx, true); err != nil {
		t.Fatalf("ScanAll(hydrate=true): %v", err)
	}

	// Verify 1: Inception hydrated with TMDB ClearLogo + written sidecar poster.jpg, fanart.jpg, clearlogo.png
	movies, _, err := svc.QueryItems(store.MediaItemQuery{ItemType: "movie", Limit: 20})
	if err != nil || len(movies) != 2 {
		t.Fatalf("query movies: len=%d err=%v", len(movies), err)
	}
	var incID, cnID string
	for _, m := range movies {
		if m.Title == "盗梦空间" {
			incID = m.ID
			if !strings.HasSuffix(m.PosterPath, "poster.jpg") {
				t.Errorf("Inception PosterPath should be local sidecar poster.jpg, got %q", m.PosterPath)
			}
			if !strings.HasSuffix(m.BackdropPath, "fanart.jpg") {
				t.Errorf("Inception BackdropPath should be local sidecar fanart.jpg, got %q", m.BackdropPath)
			}
			if !strings.HasSuffix(m.LogoPath, "clearlogo.png") {
				t.Errorf("Inception LogoPath should be local sidecar clearlogo.png, got %q", m.LogoPath)
			}
		} else if strings.Contains(m.Title, "隐入尘烟") {
			cnID = m.ID
			if m.DoubanID != "35131346" {
				t.Errorf("expected DoubanID 35131346 via Douban fallback, got %q", m.DoubanID)
			}
			if !strings.HasSuffix(m.PosterPath, "poster.jpg") {
				t.Errorf("expected Douban fallback poster saved locally as poster.jpg, got %q", m.PosterPath)
			}
		}
	}
	if incID == "" || cnID == "" {
		t.Fatalf("missing hydrated movies: incID=%q cnID=%q", incID, cnID)
	}
	for _, f := range []string{
		filepath.Join(movieDir, "poster.jpg"),
		filepath.Join(movieDir, "fanart.jpg"),
		filepath.Join(movieDir, "clearlogo.png"),
		filepath.Join(cnMovieDir, "poster.jpg"),
	} {
		if fi, sErr := os.Stat(f); sErr != nil || fi.Size() == 0 {
			t.Errorf("expected local sidecar artwork file %s to exist, err=%v", f, sErr)
		}
	}

	// Verify 2: ServeArtwork serves ClearLogo PNG cleanly
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/v1/media/artwork/"+incID+"/logo?size=w500", nil)
	svc.ServeArtwork(rec, req, incID, "logo", "w500")
	if rec.Code != http.StatusOK || !strings.Contains(rec.Header().Get("Content-Type"), "image/png") {
		t.Fatalf("ServeArtwork logo failed: status=%d ct=%q", rec.Code, rec.Header().Get("Content-Type"))
	}

	// Verify 3: Anime (葬送的芙莉莲) hydrated via Bangumi fallback + local poster.jpg
	// Verify 4: Series (幕府将军) enriched via Fanart.tv HD ClearLogo + season poster + episode thumb
	seriesList, _, err := svc.QueryItems(store.MediaItemQuery{ItemType: "series", Limit: 20})
	if err != nil || len(seriesList) != 2 {
		t.Fatalf("query series: len=%d err=%v", len(seriesList), err)
	}
	for _, ser := range seriesList {
		if strings.Contains(ser.Title, "葬送的芙莉莲") {
			if ser.Rating < 9.0 || !strings.Contains(ser.Overview, "魔王") {
				t.Errorf("expected Bangumi fallback overview/rating, got rating=%.1f overview=%q", ser.Rating, ser.Overview)
			}
			if !strings.HasSuffix(ser.PosterPath, "poster.jpg") {
				t.Errorf("expected Bangumi fallback poster written locally, got %q", ser.PosterPath)
			}
		} else if ser.Title == "幕府将军" {
			if !strings.HasSuffix(ser.LogoPath, "clearlogo.png") {
				t.Errorf("expected Fanart.tv HD ClearLogo written locally as clearlogo.png, got %q", ser.LogoPath)
			}
			if fi, sErr := os.Stat(filepath.Join(seriesDir, "poster.jpg")); sErr != nil || fi.Size() == 0 {
				t.Errorf("expected season sidecar poster.jpg in Season 01, err=%v", sErr)
			}
			if fi, sErr := os.Stat(filepath.Join(seriesDir, "幕府将军 S01E01-thumb.jpg")); sErr != nil || fi.Size() == 0 {
				t.Errorf("expected episode sidecar thumb in Season 01, err=%v", sErr)
			}
		}
	}
}

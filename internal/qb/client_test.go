package qb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"velabox/internal/config"
	"velabox/internal/model"
)

func newTestConfigManager(t *testing.T, host, user, pass string) *config.Manager {
	t.Helper()
	cfgPath := filepath.Join(t.TempDir(), "config.yaml")
	mgr, err := config.NewManager(cfgPath)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	cfg := mgr.Get()
	cfg.QBittorrent.Host = host
	cfg.QBittorrent.Username = user
	cfg.QBittorrent.Password = pass
	cfg.QBittorrent.TimeoutSeconds = 5
	if err := mgr.Update(cfg); err != nil {
		t.Fatalf("Update config: %v", err)
	}
	return mgr
}

func TestClientLoginAndVersion(t *testing.T) {
	var loginCount atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v2/auth/login":
			loginCount.Add(1)
			_ = r.ParseForm()
			if r.FormValue("username") == "admin" && r.FormValue("password") == "secret" {
				http.SetCookie(w, &http.Cookie{Name: "SID", Value: "valid-sid", Path: "/"})
				_, _ = w.Write([]byte("Ok."))
				return
			}
			_, _ = w.Write([]byte("Fails."))
		case "/api/v2/app/version":
			c, err := r.Cookie("SID")
			if err != nil || c.Value != "valid-sid" {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			_, _ = w.Write([]byte("v4.6.5\n"))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	mgr := newTestConfigManager(t, srv.URL, "admin", "secret")
	client := NewClient(mgr, WithHTTPClient(srv.Client()))

	ver, err := client.TestConnection(context.Background())
	if err != nil {
		t.Fatalf("TestConnection failed: %v", err)
	}
	if ver != "v4.6.5" {
		t.Fatalf("expected version v4.6.5, got %q", ver)
	}
	if loginCount.Load() != 1 {
		t.Fatalf("expected 1 login call, got %d", loginCount.Load())
	}

	// Bad credentials should fail cleanly.
	cfg := mgr.Get()
	cfg.QBittorrent.Password = "wrong"
	if err := mgr.Update(cfg); err != nil {
		t.Fatalf("update cfg: %v", err)
	}
	if _, err := client.TestConnection(context.Background()); err == nil {
		t.Fatal("expected error for wrong password, got nil")
	}
}

func TestClientAutoReloginOn403(t *testing.T) {
	var (
		mu          sync.Mutex
		activeSID   = ""
		loginCalls  = 0
		tagPostBody = ""
		always403   = false
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		switch r.URL.Path {
		case "/api/v2/auth/login":
			loginCalls++
			activeSID = "sid-" + string(rune('0'+loginCalls))
			http.SetCookie(w, &http.Cookie{Name: "SID", Value: activeSID, Path: "/"})
			_, _ = w.Write([]byte("Ok."))
		case "/api/v2/torrents/addTags":
			if always403 {
				w.WriteHeader(http.StatusForbidden)
				_, _ = w.Write([]byte("Forbidden"))
				return
			}
			c, err := r.Cookie("SID")
			if err != nil || c.Value != activeSID {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			raw, _ := io.ReadAll(r.Body)
			tagPostBody = string(raw)
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	mgr := newTestConfigManager(t, srv.URL, "admin", "secret")
	client := NewClient(mgr, WithHTTPClient(srv.Client()))

	// Initial login establishes sid-1.
	if err := client.Login(context.Background()); err != nil {
		t.Fatalf("initial login: %v", err)
	}

	// Expire sid-1 server-side; AddTags POST body must be replayed after automatic re-login.
	mu.Lock()
	activeSID = "expired-on-server"
	mu.Unlock()

	if err := client.AddTags(context.Background(), []string{"hash1", "hash2"}, []string{"VELABOX", "MOVIE"}); err != nil {
		t.Fatalf("AddTags after 403 should succeed, got: %v", err)
	}

	mu.Lock()
	gotLogins := loginCalls
	gotBody := tagPostBody
	mu.Unlock()

	if gotLogins != 2 {
		t.Fatalf("expected 2 login calls (initial + relogin), got %d", gotLogins)
	}
	if !strings.Contains(gotBody, "hashes=hash1%7Chash2") || !strings.Contains(gotBody, "tags=VELABOX%2CMOVIE") {
		t.Fatalf("unexpected replayed POST body: %q", gotBody)
	}

	// Verify single retry cap: if server keeps returning 403, client must NOT loop forever.
	mu.Lock()
	always403 = true
	beforeLogins := loginCalls
	mu.Unlock()

	err := client.AddTags(context.Background(), []string{"hash1"}, []string{"TAG"})
	if err == nil {
		t.Fatal("expected 403 APIError, got nil")
	}
	var apiErr *APIError
	if !errors.As(err, &apiErr) || apiErr.StatusCode != http.StatusForbidden {
		t.Fatalf("expected APIError 403, got %v", err)
	}
	mu.Lock()
	afterLogins := loginCalls
	mu.Unlock()
	if afterLogins-beforeLogins != 1 {
		t.Fatalf("expected exactly 1 relogin attempt on persistent 403, got %d", afterLogins-beforeLogins)
	}
}

func TestClientConcurrent403Relogin(t *testing.T) {
	var (
		mu         sync.Mutex
		activeSID  = "sid-init"
		loginCalls atomic.Int32
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v2/auth/login":
			n := loginCalls.Add(1)
			mu.Lock()
			activeSID = "sid-" + string(rune('a'+n))
			sid := activeSID
			mu.Unlock()
			http.SetCookie(w, &http.Cookie{Name: "SID", Value: sid, Path: "/"})
			_, _ = w.Write([]byte("Ok."))
		case "/api/v2/app/version":
			mu.Lock()
			want := activeSID
			mu.Unlock()
			c, err := r.Cookie("SID")
			if err != nil || c.Value != want {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			_, _ = w.Write([]byte("v5.0.0"))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	mgr := newTestConfigManager(t, srv.URL, "admin", "secret")
	client := NewClient(mgr, WithHTTPClient(srv.Client()))
	if err := client.Login(context.Background()); err != nil {
		t.Fatalf("initial login: %v", err)
	}

	// Expire current session.
	mu.Lock()
	activeSID = "invalidated"
	mu.Unlock()

	const workers = 10
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ver, err := client.GetVersion(context.Background())
			if err != nil {
				errs <- err
				return
			}
			if ver != "v5.0.0" {
				errs <- errors.New("unexpected version: " + ver)
			}
		}()
	}
	wg.Wait()
	close(errs)

	for err := range errs {
		t.Fatalf("concurrent GetVersion failed: %v", err)
	}
	if loginCalls.Load() < 2 {
		t.Fatalf("expected relogin to occur, loginCalls=%d", loginCalls.Load())
	}
}

func TestClientTransferTorrentsAndFiles(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v2/auth/login":
			http.SetCookie(w, &http.Cookie{Name: "SID", Value: "ok", Path: "/"})
			_, _ = w.Write([]byte("Ok."))
		case "/api/v2/transfer/info":
			_ = json.NewEncoder(w).Encode(TransferInfo{
				DlInfoSpeed:      1024000,
				UpInfoSpeed:      2048000,
				DlInfoData:       9999999,
				UpInfoData:       8888888,
				ConnectionStatus: "connected",
			})
		case "/api/v2/torrents/info":
			q := r.URL.Query()
			if q.Get("hashes") != "h1|h2" || q.Get("category") != "movies" || q.Get("tag") != "VELABOX" {
				t.Errorf("unexpected query params: %v", q)
			}
			_ = json.NewEncoder(w).Encode([]model.QBTorrent{
				{Hash: "h1", Name: "Movie.1", Category: "movies", Tags: "VELABOX,MOVIE", Progress: 1.0, State: "stalledUP"},
			})
		case "/api/v2/torrents/files":
			if r.URL.Query().Get("hash") != "h1" {
				t.Errorf("unexpected hash param: %s", r.URL.Query().Get("hash"))
			}
			// Return one entry with explicit index and one without index to verify backfill.
			_, _ = w.Write([]byte(`[
				{"index": 0, "name": "Movie/video.mkv", "size": 5000, "progress": 1.0, "priority": 1},
				{"name": "Movie/sample.mkv", "size": 100, "progress": 0.0, "priority": 0}
			]`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	mgr := newTestConfigManager(t, srv.URL, "admin", "secret")
	client := NewClient(mgr, WithHTTPClient(srv.Client()))

	info, err := client.GetTransferInfo(context.Background())
	if err != nil {
		t.Fatalf("GetTransferInfo: %v", err)
	}
	if info.DlInfoSpeed != 1024000 || info.UpInfoSpeed != 2048000 || info.ConnectionStatus != "connected" {
		t.Fatalf("unexpected TransferInfo: %+v", info)
	}

	torrents, err := client.ListTorrents(context.Background(), []string{"h1", "h2"}, "movies", "VELABOX")
	if err != nil {
		t.Fatalf("ListTorrents: %v", err)
	}
	if len(torrents) != 1 || torrents[0].Hash != "h1" {
		t.Fatalf("unexpected torrents: %+v", torrents)
	}

	files, err := client.GetTorrentFiles(context.Background(), "h1")
	if err != nil {
		t.Fatalf("GetTorrentFiles: %v", err)
	}
	if len(files) != 2 || files[0].Index != 0 || files[1].Index != 1 || files[1].Priority != 0 {
		t.Fatalf("unexpected files: %+v", files)
	}
}

func TestClientAddTorrentURLAndFile(t *testing.T) {
	var (
		mu           sync.Mutex
		gotFields    map[string]string
		gotFileName  string
		gotFileBytes []byte
		rejectAdd    bool
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v2/auth/login":
			http.SetCookie(w, &http.Cookie{Name: "SID", Value: "ok", Path: "/"})
			_, _ = w.Write([]byte("Ok."))
		case "/api/v2/torrents/add":
			if err := r.ParseMultipartForm(8 << 20); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			mu.Lock()
			defer mu.Unlock()
			gotFields = map[string]string{}
			for k, vals := range r.MultipartForm.Value {
				if len(vals) > 0 {
					gotFields[k] = vals[0]
				}
			}
			gotFileName = ""
			gotFileBytes = nil
			if fhs := r.MultipartForm.File["torrents"]; len(fhs) > 0 {
				gotFileName = fhs[0].Filename
				f, err := fhs[0].Open()
				if err == nil {
					gotFileBytes, _ = io.ReadAll(f)
					_ = f.Close()
				}
			}
			if rejectAdd {
				_, _ = w.Write([]byte("Fails."))
				return
			}
			_, _ = w.Write([]byte("Ok."))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	mgr := newTestConfigManager(t, srv.URL, "admin", "secret")
	client := NewClient(mgr, WithHTTPClient(srv.Client()))

	opts := AddOptions{
		SavePath:         "/downloads/movies",
		Category:         "movies",
		Tags:             "VELABOX,MOVIE",
		Paused:           true,
		UpLimitKB:        500,
		DLLimitKB:        1000,
		RatioLimit:       2.5,
		SeedingTimeLimit: 1440,
		AutoTMM:          false,
	}
	if err := client.AddTorrentURL(context.Background(), "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567", opts); err != nil {
		t.Fatalf("AddTorrentURL: %v", err)
	}

	mu.Lock()
	if gotFields["urls"] != "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567" ||
		gotFields["savepath"] != "/downloads/movies" ||
		gotFields["category"] != "movies" ||
		gotFields["tags"] != "VELABOX,MOVIE" ||
		gotFields["paused"] != "true" ||
		gotFields["stopped"] != "true" ||
		gotFields["upLimit"] != "512000" ||
		gotFields["dlLimit"] != "1024000" ||
		gotFields["ratioLimit"] != "2.50" ||
		gotFields["seedingTimeLimit"] != "1440" ||
		gotFields["autoTMM"] != "false" {
		t.Fatalf("unexpected AddTorrentURL fields: %+v", gotFields)
	}
	mu.Unlock()

	payload := []byte("d8:announce4:test4:infod4:name4:demoee")
	opts.AutoTMM = true
	opts.Paused = false
	if err := client.AddTorrentFile(context.Background(), "demo.torrent", payload, opts); err != nil {
		t.Fatalf("AddTorrentFile: %v", err)
	}
	mu.Lock()
	if gotFileName != "demo.torrent" || string(gotFileBytes) != string(payload) || gotFields["autoTMM"] != "true" {
		t.Fatalf("unexpected AddTorrentFile result: name=%q data=%q fields=%+v", gotFileName, string(gotFileBytes), gotFields)
	}
	rejectAdd = true
	mu.Unlock()

	if err := client.AddTorrentURL(context.Background(), "https://example.com/bad.torrent", AddOptions{}); err == nil {
		t.Fatal("expected error when qB returns Fails.")
	}
}

func TestClientPauseResumeV4AndV5Fallback(t *testing.T) {
	t.Run("v4 pause and resume", func(t *testing.T) {
		var paths []string
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/api/v2/auth/login" {
				http.SetCookie(w, &http.Cookie{Name: "SID", Value: "ok", Path: "/"})
				_, _ = w.Write([]byte("Ok."))
				return
			}
			_ = r.ParseForm()
			if r.FormValue("hashes") != "h1|h2" {
				t.Errorf("unexpected hashes form value: %q", r.FormValue("hashes"))
			}
			paths = append(paths, r.URL.Path)
			w.WriteHeader(http.StatusOK)
		}))
		defer srv.Close()

		mgr := newTestConfigManager(t, srv.URL, "admin", "secret")
		client := NewClient(mgr, WithHTTPClient(srv.Client()))

		if err := client.PauseTorrents(context.Background(), []string{"h1", "h2"}); err != nil {
			t.Fatalf("PauseTorrents: %v", err)
		}
		if err := client.ResumeTorrents(context.Background(), []string{"h1", "h2"}); err != nil {
			t.Fatalf("ResumeTorrents: %v", err)
		}
		if len(paths) != 2 || paths[0] != "/api/v2/torrents/pause" || paths[1] != "/api/v2/torrents/resume" {
			t.Fatalf("unexpected v4 paths: %v", paths)
		}
	})

	t.Run("v5 stop and start fallback on 404", func(t *testing.T) {
		var paths []string
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/api/v2/auth/login" {
				http.SetCookie(w, &http.Cookie{Name: "SID", Value: "ok", Path: "/"})
				_, _ = w.Write([]byte("Ok."))
				return
			}
			paths = append(paths, r.URL.Path)
			switch r.URL.Path {
			case "/api/v2/torrents/pause", "/api/v2/torrents/resume":
				w.WriteHeader(http.StatusNotFound)
			case "/api/v2/torrents/stop", "/api/v2/torrents/start":
				_ = r.ParseForm()
				if r.FormValue("hashes") != "h9" {
					t.Errorf("unexpected hashes: %q", r.FormValue("hashes"))
				}
				w.WriteHeader(http.StatusOK)
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		defer srv.Close()

		mgr := newTestConfigManager(t, srv.URL, "admin", "secret")
		client := NewClient(mgr, WithHTTPClient(srv.Client()))

		if err := client.PauseTorrents(context.Background(), []string{"h9"}); err != nil {
			t.Fatalf("PauseTorrents v5 fallback: %v", err)
		}
		if err := client.ResumeTorrents(context.Background(), []string{"h9"}); err != nil {
			t.Fatalf("ResumeTorrents v5 fallback: %v", err)
		}
		want := []string{
			"/api/v2/torrents/pause",
			"/api/v2/torrents/stop",
			"/api/v2/torrents/resume",
			"/api/v2/torrents/start",
		}
		if strings.Join(paths, ",") != strings.Join(want, ",") {
			t.Fatalf("expected paths %v, got %v", want, paths)
		}
	})
}

func TestClientControlLimitsTagsCategoryPriority(t *testing.T) {
	got := map[string]map[string]string{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v2/auth/login" {
			http.SetCookie(w, &http.Cookie{Name: "SID", Value: "ok", Path: "/"})
			_, _ = w.Write([]byte("Ok."))
			return
		}
		_ = r.ParseForm()
		m := map[string]string{}
		for k, v := range r.PostForm {
			if len(v) > 0 {
				m[k] = v[0]
			}
		}
		got[r.URL.Path] = m
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	mgr := newTestConfigManager(t, srv.URL, "admin", "secret")
	client := NewClient(mgr, WithHTTPClient(srv.Client()))
	ctx := context.Background()

	if err := client.DeleteTorrents(ctx, []string{"h1", "h2"}, true); err != nil {
		t.Fatalf("DeleteTorrents: %v", err)
	}
	if err := client.SetDownloadLimit(ctx, []string{"h1"}, 1); err != nil {
		t.Fatalf("SetDownloadLimit: %v", err)
	}
	if err := client.SetUploadLimit(ctx, []string{"h1"}, 2048); err != nil {
		t.Fatalf("SetUploadLimit: %v", err)
	}
	if err := client.AddTags(ctx, []string{"h1"}, []string{"T1", "T2"}); err != nil {
		t.Fatalf("AddTags: %v", err)
	}
	if err := client.RemoveTags(ctx, []string{"h1"}, []string{"T1"}); err != nil {
		t.Fatalf("RemoveTags: %v", err)
	}
	if err := client.SetCategory(ctx, []string{"h1"}, "tv"); err != nil {
		t.Fatalf("SetCategory: %v", err)
	}
	if err := client.SetFilePriority(ctx, "h1", []int{0, 2, 5}, 0); err != nil {
		t.Fatalf("SetFilePriority: %v", err)
	}

	if got["/api/v2/torrents/delete"]["deleteFiles"] != "true" || got["/api/v2/torrents/delete"]["hashes"] != "h1|h2" {
		t.Fatalf("unexpected delete form: %+v", got["/api/v2/torrents/delete"])
	}
	if got["/api/v2/torrents/setDownloadLimit"]["limit"] != "1" {
		t.Fatalf("unexpected dl limit form: %+v", got["/api/v2/torrents/setDownloadLimit"])
	}
	if got["/api/v2/torrents/setUploadLimit"]["limit"] != "2048" {
		t.Fatalf("unexpected up limit form: %+v", got["/api/v2/torrents/setUploadLimit"])
	}
	if got["/api/v2/torrents/addTags"]["tags"] != "T1,T2" {
		t.Fatalf("unexpected addTags form: %+v", got["/api/v2/torrents/addTags"])
	}
	if got["/api/v2/torrents/removeTags"]["tags"] != "T1" {
		t.Fatalf("unexpected removeTags form: %+v", got["/api/v2/torrents/removeTags"])
	}
	if got["/api/v2/torrents/setCategory"]["category"] != "tv" {
		t.Fatalf("unexpected setCategory form: %+v", got["/api/v2/torrents/setCategory"])
	}
	if got["/api/v2/torrents/filePrio"]["hash"] != "h1" || got["/api/v2/torrents/filePrio"]["id"] != "0|2|5" || got["/api/v2/torrents/filePrio"]["priority"] != "0" {
		t.Fatalf("unexpected filePrio form: %+v", got["/api/v2/torrents/filePrio"])
	}
}

func TestClientSyncCategories(t *testing.T) {
	cats := map[string]CategoryInfo{
		"movies": {Name: "movies", SavePath: "/old/movies"},
		"anime":  {Name: "anime", SavePath: "/downloads/anime/"},
	}
	var created, edited []string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v2/auth/login":
			http.SetCookie(w, &http.Cookie{Name: "SID", Value: "ok", Path: "/"})
			_, _ = w.Write([]byte("Ok."))
		case "/api/v2/torrents/categories":
			_ = json.NewEncoder(w).Encode(cats)
		case "/api/v2/torrents/createCategory":
			_ = r.ParseForm()
			name := r.FormValue("category")
			sp := r.FormValue("savePath")
			cats[name] = CategoryInfo{Name: name, SavePath: sp}
			created = append(created, name+"="+sp)
			w.WriteHeader(http.StatusOK)
		case "/api/v2/torrents/editCategory":
			_ = r.ParseForm()
			name := r.FormValue("category")
			sp := r.FormValue("savePath")
			cats[name] = CategoryInfo{Name: name, SavePath: sp}
			edited = append(edited, name+"="+sp)
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	mgr := newTestConfigManager(t, srv.URL, "admin", "secret")
	client := NewClient(mgr, WithHTTPClient(srv.Client()))

	plan := config.DownloadPlanConfig{
		Movie: config.DownloadCategoryPlan{Category: "movies", SavePath: "/downloads/movies"},
		TV:    config.DownloadCategoryPlan{Category: "tv", SavePath: "/downloads/tv"},
		Anime: config.DownloadCategoryPlan{Category: "anime", SavePath: "/downloads/anime"},
		Brush: config.DownloadCategoryPlan{Category: "brush", SavePath: "/downloads/brush"},
	}

	changed, err := client.SyncCategories(context.Background(), plan)
	if err != nil {
		t.Fatalf("SyncCategories: %v", err)
	}
	// movies edited (1), tv created (2), brush created (3); anime unchanged (normalized path equal).
	if changed != 3 {
		t.Fatalf("expected 3 changed categories, got %d (created=%v edited=%v)", changed, created, edited)
	}
	if len(edited) != 1 || edited[0] != "movies=/downloads/movies" {
		t.Fatalf("unexpected edited categories: %v", edited)
	}
	if len(created) != 2 {
		t.Fatalf("unexpected created categories: %v", created)
	}
}

func TestMapToContainerPath(t *testing.T) {
	mappings := []config.PathMapping{
		{SavePath: "/downloads", ContainerPath: "/data"},
		{SavePath: "/downloads/movies", ContainerPath: "/mnt/movies_dl"},
		{SavePath: `D:\PT\Brush`, ContainerPath: "/mnt/brush"},
	}

	cases := []struct {
		name     string
		qbPath   string
		mappings []config.PathMapping
		want     string
		wantErr  error
	}{
		{
			name:     "longest prefix wins",
			qbPath:   "/downloads/movies/Inception (2010)/Inception.mkv",
			mappings: mappings,
			want:     "/mnt/movies_dl/Inception (2010)/Inception.mkv",
		},
		{
			name:     "general prefix matches non-movies",
			qbPath:   "/downloads/tv/Show/S01E01.mkv",
			mappings: mappings,
			want:     "/data/tv/Show/S01E01.mkv",
		},
		{
			name:     "exact prefix match",
			qbPath:   "/downloads/movies/",
			mappings: mappings,
			want:     "/mnt/movies_dl",
		},
		{
			name:     "prefix boundary safety",
			qbPath:   "/downloads2/file.mkv",
			mappings: mappings,
			want:     "/downloads2/file.mkv",
		},
		{
			name:     "windows slash normalization",
			qbPath:   `d:\PT\Brush\Pack\ep01.mkv`,
			mappings: mappings,
			want:     "/mnt/brush/Pack/ep01.mkv",
		},
		{
			name:     "double dots inside filename allowed",
			qbPath:   "/downloads/movies/Movie..2024.mkv",
			mappings: mappings,
			want:     "/mnt/movies_dl/Movie..2024.mkv",
		},
		{
			name:     "no mapping configured returns cleaned path",
			qbPath:   "/downloads//movies/./a.mkv",
			mappings: nil,
			want:     "/downloads/movies/a.mkv",
		},
		{
			name:     "rejects traversal escaping container",
			qbPath:   "/downloads/movies/../../etc/passwd",
			mappings: mappings,
			wantErr:  ErrPathTraversal,
		},
		{
			name:     "rejects backslash traversal",
			qbPath:   `/downloads/movies\..\..\etc\passwd`,
			mappings: mappings,
			wantErr:  ErrPathTraversal,
		},
		{
			name:     "rejects traversal even without mappings",
			qbPath:   "/downloads/../etc/shadow",
			mappings: nil,
			wantErr:  ErrPathTraversal,
		},
		{
			name:     "rejects null byte",
			qbPath:   "/downloads/movies/file\x00.mkv",
			mappings: mappings,
			wantErr:  ErrPathTraversal,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := MapToContainerPath(tc.qbPath, tc.mappings)
			if tc.wantErr != nil {
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("expected error %v, got %v (path=%q)", tc.wantErr, err, got)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got != tc.want {
				t.Fatalf("got %q, want %q", got, tc.want)
			}
		})
	}
}

func TestMapToContainerPathSymlinkEscape(t *testing.T) {
	root := t.TempDir()
	container := filepath.Join(root, "container")
	outside := filepath.Join(root, "outside")
	if err := os.MkdirAll(filepath.Join(container, "inner"), 0o755); err != nil {
		t.Fatalf("mkdir container: %v", err)
	}
	if err := os.MkdirAll(outside, 0o755); err != nil {
		t.Fatalf("mkdir outside: %v", err)
	}
	secret := filepath.Join(outside, "secret.txt")
	if err := os.WriteFile(secret, []byte("top-secret"), 0o600); err != nil {
		t.Fatalf("write secret: %v", err)
	}
	safeFile := filepath.Join(container, "inner", "ok.mkv")
	if err := os.WriteFile(safeFile, []byte("ok"), 0o600); err != nil {
		t.Fatalf("write safe: %v", err)
	}

	// Symlink escaping container root.
	if err := os.Symlink(outside, filepath.Join(container, "evil")); err != nil {
		t.Fatalf("symlink evil: %v", err)
	}
	// Dangling symlink pointing outside container root.
	if err := os.Symlink(filepath.Join(outside, "nonexistent.txt"), filepath.Join(container, "dangling")); err != nil {
		t.Fatalf("symlink dangling: %v", err)
	}
	// Safe symlink staying within container root.
	if err := os.Symlink(safeFile, filepath.Join(container, "good_link.mkv")); err != nil {
		t.Fatalf("symlink good: %v", err)
	}

	mappings := []config.PathMapping{
		{SavePath: "/downloads", ContainerPath: filepath.ToSlash(container)},
	}

	if _, err := MapToContainerPath("/downloads/evil/secret.txt", mappings); !errors.Is(err, ErrPathTraversal) {
		t.Fatalf("expected ErrPathTraversal for escaping symlink, got %v", err)
	}
	if _, err := MapToContainerPath("/downloads/dangling", mappings); !errors.Is(err, ErrPathTraversal) {
		t.Fatalf("expected ErrPathTraversal for dangling escape symlink, got %v", err)
	}
	got, err := MapToContainerPath("/downloads/good_link.mkv", mappings)
	if err != nil {
		t.Fatalf("expected safe internal symlink to succeed, got %v", err)
	}
	want := filepath.ToSlash(filepath.Join(container, "good_link.mkv"))
	if got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
}

func TestMapTorrentFile(t *testing.T) {
	mappings := []config.PathMapping{
		{SavePath: "/downloads/brush", ContainerPath: "/mnt/brush"},
	}
	got, err := MapTorrentFile("/downloads/brush", "Pack/S01E01.mkv", mappings)
	if err != nil {
		t.Fatalf("MapTorrentFile: %v", err)
	}
	if got != "/mnt/brush/Pack/S01E01.mkv" {
		t.Fatalf("got %q, want /mnt/brush/Pack/S01E01.mkv", got)
	}

	if _, err := MapTorrentFile("/downloads/brush", "/etc/passwd", mappings); !errors.Is(err, ErrPathTraversal) {
		t.Fatalf("expected ErrPathTraversal for absolute relPath, got %v", err)
	}
	if _, err := MapTorrentFile("/downloads/brush", "../movies/a.mkv", mappings); !errors.Is(err, ErrPathTraversal) {
		t.Fatalf("expected ErrPathTraversal for ../ in relPath, got %v", err)
	}
}

func TestClientRecheckListChunkingOriginSubpathAndReloginConfigRefresh(t *testing.T) {
	t.Run("RecheckTorrents", func(t *testing.T) {
		var gotHashes string
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/api/v2/auth/login":
				http.SetCookie(w, &http.Cookie{Name: "SID", Value: "ok", Path: "/"})
				_, _ = w.Write([]byte("Ok."))
			case "/api/v2/torrents/recheck":
				_ = r.ParseForm()
				gotHashes = r.FormValue("hashes")
				w.WriteHeader(http.StatusOK)
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		defer srv.Close()

		mgr := newTestConfigManager(t, srv.URL, "admin", "secret")
		client := NewClient(mgr, WithHTTPClient(srv.Client()))
		if err := client.RecheckTorrents(context.Background(), []string{"h1", "h2"}); err != nil {
			t.Fatalf("RecheckTorrents: %v", err)
		}
		if gotHashes != "h1|h2" {
			t.Fatalf("expected hashes h1|h2, got %q", gotHashes)
		}
	})

	t.Run("ListTorrents chunks batches of 50", func(t *testing.T) {
		var (
			mu         sync.Mutex
			batchSizes []int
		)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/api/v2/auth/login":
				http.SetCookie(w, &http.Cookie{Name: "SID", Value: "ok", Path: "/"})
				_, _ = w.Write([]byte("Ok."))
			case "/api/v2/torrents/info":
				parts := strings.Split(r.URL.Query().Get("hashes"), "|")
				mu.Lock()
				batchSizes = append(batchSizes, len(parts))
				mu.Unlock()
				out := make([]model.QBTorrent, 0, len(parts))
				for _, h := range parts {
					out = append(out, model.QBTorrent{Hash: h, Name: "T-" + h})
				}
				_ = json.NewEncoder(w).Encode(out)
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		defer srv.Close()

		mgr := newTestConfigManager(t, srv.URL, "admin", "secret")
		client := NewClient(mgr, WithHTTPClient(srv.Client()))

		hashes := make([]string, 120)
		for i := range hashes {
			hashes[i] = fmt.Sprintf("hash_%03d", i)
		}
		list, err := client.ListTorrents(context.Background(), hashes, "", "")
		if err != nil {
			t.Fatalf("ListTorrents chunked: %v", err)
		}
		if len(list) != 120 {
			t.Fatalf("expected 120 torrents, got %d", len(list))
		}
		for i, item := range list {
			want := fmt.Sprintf("hash_%03d", i)
			if item.Hash != want {
				t.Fatalf("order mismatch at index %d: got %q, want %q", i, item.Hash, want)
			}
		}
		mu.Lock()
		gotSizes := append([]int(nil), batchSizes...)
		mu.Unlock()
		sort.Slice(gotSizes, func(i, j int) bool { return gotSizes[i] > gotSizes[j] })
		if len(gotSizes) != 3 || gotSizes[0] != 50 || gotSizes[1] != 50 || gotSizes[2] != 20 {
			t.Fatalf("expected 3 batches [50 50 20], got %v", gotSizes)
		}
	})

	t.Run("Origin header strips reverse-proxy subpath", func(t *testing.T) {
		var gotOrigin, gotReferer string
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			gotOrigin = r.Header.Get("Origin")
			gotReferer = r.Header.Get("Referer")
			switch r.URL.Path {
			case "/qb/api/v2/auth/login":
				http.SetCookie(w, &http.Cookie{Name: "SID", Value: "ok", Path: "/"})
				_, _ = w.Write([]byte("Ok."))
			case "/qb/api/v2/app/version":
				_, _ = w.Write([]byte("v5.0.0"))
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		defer srv.Close()

		mgr := newTestConfigManager(t, srv.URL+"/qb", "admin", "secret")
		client := NewClient(mgr, WithHTTPClient(srv.Client()))
		if _, err := client.GetVersion(context.Background()); err != nil {
			t.Fatalf("GetVersion subpath: %v", err)
		}
		if gotOrigin != srv.URL {
			t.Fatalf("expected Origin=%q (without /qb subpath), got %q", srv.URL, gotOrigin)
		}
		if gotReferer != srv.URL+"/qb/" {
			t.Fatalf("expected Referer=%q, got %q", srv.URL+"/qb/", gotReferer)
		}
	})

	t.Run("Relogin re-reads latest config after mid-flight credential update", func(t *testing.T) {
		var (
			mu           sync.Mutex
			expectedPass = "pass-v1"
			activeSID    = ""
			mgr          *config.Manager
		)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			defer mu.Unlock()
			switch r.URL.Path {
			case "/api/v2/auth/login":
				_ = r.ParseForm()
				if r.FormValue("password") != expectedPass {
					_, _ = w.Write([]byte("Fails."))
					return
				}
				activeSID = "sid-" + expectedPass
				http.SetCookie(w, &http.Cookie{Name: "SID", Value: activeSID, Path: "/"})
				_, _ = w.Write([]byte("Ok."))
			case "/api/v2/app/version":
				// On first version call with pass-v1 session, simulate mid-flight password rotation + 403!
				if expectedPass == "pass-v1" {
					expectedPass = "pass-v2"
					activeSID = "rotated"
					cfg := mgr.Get()
					cfg.QBittorrent.Password = "pass-v2"
					_ = mgr.Update(cfg)
					w.WriteHeader(http.StatusForbidden)
					return
				}
				c, err := r.Cookie("SID")
				if err != nil || c.Value != activeSID {
					w.WriteHeader(http.StatusForbidden)
					return
				}
				_, _ = w.Write([]byte("v5.0.1"))
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		defer srv.Close()

		mgr = newTestConfigManager(t, srv.URL, "admin", "pass-v1")
		client := NewClient(mgr, WithHTTPClient(srv.Client()))
		if err := client.Login(context.Background()); err != nil {
			t.Fatalf("initial Login: %v", err)
		}
		ver, err := client.GetVersion(context.Background())
		if err != nil || ver != "v5.0.1" {
			t.Fatalf("expected relogin with updated password to succeed with v5.0.1, got ver=%q err=%v", ver, err)
		}
	})
}

func TestMapToContainerPathWindowsCaseInsensitiveAndLstatFailClosed(t *testing.T) {
	mappings := []config.PathMapping{
		{SavePath: `D:\PT\Brush`, ContainerPath: "/mnt/brush"},
	}

	// Case-insensitive Windows prefix match preserving relative case.
	got, err := MapToContainerPath(`d:\pt\brush\SubDir\Movie.MKV`, mappings)
	if err != nil {
		t.Fatalf("MapToContainerPath windows case-insensitive: %v", err)
	}
	if got != "/mnt/brush/SubDir/Movie.MKV" {
		t.Fatalf("got %q, want /mnt/brush/SubDir/Movie.MKV", got)
	}

	// Boundary safety still holds case-insensitively.
	gotNoMatch, err := MapToContainerPath(`d:\pt\brush2\file.mkv`, mappings)
	if err != nil {
		t.Fatalf("MapToContainerPath boundary: %v", err)
	}
	if gotNoMatch != "D:/pt/brush2/file.mkv" {
		t.Fatalf("expected unmapped cleaned path, got %q", gotNoMatch)
	}

	// Fail closed on non-IsNotExist os.Lstat errors (e.g. ENOTDIR when traversing through a regular file).
	root := t.TempDir()
	container := filepath.Join(root, "container")
	if err := os.MkdirAll(container, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	blocker := filepath.Join(container, "not_a_dir")
	if err := os.WriteFile(blocker, []byte("x"), 0o600); err != nil {
		t.Fatalf("write blocker: %v", err)
	}
	realMappings := []config.PathMapping{
		{SavePath: "/downloads", ContainerPath: filepath.ToSlash(container)},
	}
	if _, err := MapToContainerPath("/downloads/not_a_dir/child.mkv", realMappings); !errors.Is(err, ErrPathTraversal) {
		t.Fatalf("expected ErrPathTraversal on non-IsNotExist lstat error (ENOTDIR), got %v", err)
	}
}

func TestClientV5EndpointCachingAndFallback(t *testing.T) {
	var (
		mu     sync.Mutex
		v5Mode = true
		paths  []string
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v2/auth/login" {
			http.SetCookie(w, &http.Cookie{Name: "SID", Value: "ok", Path: "/"})
			_, _ = w.Write([]byte("Ok."))
			return
		}
		mu.Lock()
		isV5 := v5Mode
		paths = append(paths, r.URL.Path)
		mu.Unlock()

		switch r.URL.Path {
		case "/api/v2/torrents/pause", "/api/v2/torrents/resume":
			if isV5 {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.WriteHeader(http.StatusOK)
		case "/api/v2/torrents/stop", "/api/v2/torrents/start":
			if !isV5 {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	mgr := newTestConfigManager(t, srv.URL, "admin", "secret")
	client := NewClient(mgr, WithHTTPClient(srv.Client()))
	ctx := context.Background()

	// 1. First Pause & Resume discover v5 via 404 fallback.
	if err := client.PauseTorrents(ctx, []string{"h1"}); err != nil {
		t.Fatalf("first PauseTorrents: %v", err)
	}
	if err := client.ResumeTorrents(ctx, []string{"h1"}); err != nil {
		t.Fatalf("first ResumeTorrents: %v", err)
	}

	// 2. Subsequent Pause & Resume go directly to /stop and /start without hitting /pause or /resume.
	mu.Lock()
	paths = nil
	mu.Unlock()

	if err := client.PauseTorrents(ctx, []string{"h2"}); err != nil {
		t.Fatalf("cached PauseTorrents: %v", err)
	}
	if err := client.ResumeTorrents(ctx, []string{"h2"}); err != nil {
		t.Fatalf("cached ResumeTorrents: %v", err)
	}
	mu.Lock()
	gotCached := append([]string(nil), paths...)
	paths = nil
	v5Mode = false // Simulate server downgrade/switch to v4 on same baseURL.
	mu.Unlock()

	wantCached := []string{"/api/v2/torrents/stop", "/api/v2/torrents/start"}
	if strings.Join(gotCached, ",") != strings.Join(wantCached, ",") {
		t.Fatalf("expected direct v5 endpoints %v, got %v", wantCached, gotCached)
	}

	// 3. When /stop now 404s on same host, client falls back to /pause and resets cache.
	if err := client.PauseTorrents(ctx, []string{"h3"}); err != nil {
		t.Fatalf("downgrade PauseTorrents: %v", err)
	}
	if err := client.PauseTorrents(ctx, []string{"h4"}); err != nil {
		t.Fatalf("post-downgrade PauseTorrents: %v", err)
	}
	mu.Lock()
	gotDowngrade := append([]string(nil), paths...)
	mu.Unlock()

	wantDowngrade := []string{
		"/api/v2/torrents/stop",
		"/api/v2/torrents/pause",
		"/api/v2/torrents/pause",
	}
	if strings.Join(gotDowngrade, ",") != strings.Join(wantDowngrade, ",") {
		t.Fatalf("expected downgrade fallback & recache %v, got %v", wantDowngrade, gotDowngrade)
	}
}

func TestClientListTorrentsConcurrentMultiChunk(t *testing.T) {
	var (
		inFlight    atomic.Int32
		maxInFlight atomic.Int32
		reqCount    atomic.Int32
		failChunk3  atomic.Bool
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v2/auth/login":
			http.SetCookie(w, &http.Cookie{Name: "SID", Value: "ok", Path: "/"})
			_, _ = w.Write([]byte("Ok."))
		case "/api/v2/torrents/info":
			cur := inFlight.Add(1)
			for {
				prev := maxInFlight.Load()
				if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
					break
				}
			}
			defer inFlight.Add(-1)
			reqCount.Add(1)

			time.Sleep(25 * time.Millisecond)

			parts := strings.Split(r.URL.Query().Get("hashes"), "|")
			if failChunk3.Load() && len(parts) > 0 && parts[0] == "hash_100" {
				w.WriteHeader(http.StatusInternalServerError)
				_, _ = w.Write([]byte("boom"))
				return
			}
			out := make([]model.QBTorrent, 0, len(parts))
			for _, h := range parts {
				out = append(out, model.QBTorrent{Hash: h, Name: "T-" + h})
			}
			_ = json.NewEncoder(w).Encode(out)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	mgr := newTestConfigManager(t, srv.URL, "admin", "secret")
	client := NewClient(mgr, WithHTTPClient(srv.Client()))

	// 225 hashes (5 chunks: 50, 50, 50, 50, 25) plus a duplicate across chunks.
	hashes := make([]string, 0, 226)
	for i := 0; i < 225; i++ {
		hashes = append(hashes, fmt.Sprintf("hash_%03d", i))
	}
	hashes = append(hashes, "HASH_005") // case-insensitive duplicate of hash_005

	list, err := client.ListTorrents(context.Background(), hashes, "", "")
	if err != nil {
		t.Fatalf("ListTorrents concurrent: %v", err)
	}
	if len(list) != 225 {
		t.Fatalf("expected 225 deduplicated torrents, got %d", len(list))
	}
	for i := 0; i < 225; i++ {
		want := fmt.Sprintf("hash_%03d", i)
		if list[i].Hash != want {
			t.Fatalf("deterministic order broken at %d: got %q, want %q", i, list[i].Hash, want)
		}
	}
	if reqCount.Load() != 5 {
		t.Fatalf("expected 5 chunk requests, got %d", reqCount.Load())
	}
	peak := maxInFlight.Load()
	if peak < 2 || peak > maxListTorrentsWorkers {
		t.Fatalf("expected bounded concurrency in [2..%d], got peak=%d", maxListTorrentsWorkers, peak)
	}

	// Verify chunk error propagates cleanly.
	failChunk3.Store(true)
	if _, err := client.ListTorrents(context.Background(), hashes, "", ""); err == nil {
		t.Fatal("expected error when chunk fails")
	}

	// Verify pre-canceled context fails promptly.
	failChunk3.Store(false)
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := client.ListTorrents(canceledCtx, hashes, "", ""); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}

func TestClientEnsureLoginSingleflightAndNegativeBackoff(t *testing.T) {
	t.Run("4 concurrent callers on failing login coalesce into 1 login POST", func(t *testing.T) {
		var (
			loginCalls  atomic.Int32
			loginGate   = make(chan struct{})
			loginHit    = make(chan struct{}, 4)
			allowSecret atomic.Bool
		)

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/api/v2/auth/login":
				n := loginCalls.Add(1)
				if n == 1 {
					loginHit <- struct{}{}
					<-loginGate
				}
				_ = r.ParseForm()
				if allowSecret.Load() && r.FormValue("password") == "fixed-secret" {
					http.SetCookie(w, &http.Cookie{Name: "SID", Value: "sid-ok", Path: "/"})
					_, _ = w.Write([]byte("Ok."))
					return
				}
				_, _ = w.Write([]byte("Fails."))
			case "/api/v2/app/version":
				c, err := r.Cookie("SID")
				if err != nil || c.Value != "sid-ok" {
					w.WriteHeader(http.StatusForbidden)
					return
				}
				_, _ = w.Write([]byte("v5.0.2"))
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		defer srv.Close()

		mgr := newTestConfigManager(t, srv.URL, "admin", "bad-pass")
		client := NewClient(mgr, WithHTTPClient(srv.Client()))

		const callers = 4
		errs := make([]error, callers)
		var wg sync.WaitGroup
		wg.Add(callers)
		for i := 0; i < callers; i++ {
			go func(idx int) {
				defer wg.Done()
				_, errs[idx] = client.GetVersion(context.Background())
			}(i)
		}

		// Wait for the single in-flight login to reach the server, give peers time to join, then release.
		<-loginHit
		time.Sleep(30 * time.Millisecond)
		close(loginGate)
		wg.Wait()

		if got := loginCalls.Load(); got != 1 {
			t.Fatalf("expected exactly 1 login POST across %d concurrent callers, got %d", callers, got)
		}
		for i, err := range errs {
			if err == nil || !strings.Contains(err.Error(), "Fails.") {
				t.Fatalf("caller %d expected login failure error, got %v", i, err)
			}
		}

		// Immediate follow-up with unchanged credentials hits negative-cache backoff without hitting server.
		if _, err := client.GetVersion(context.Background()); err == nil || !strings.Contains(err.Error(), "Fails.") {
			t.Fatalf("expected negative-cached login failure, got %v", err)
		}
		if got := loginCalls.Load(); got != 1 {
			t.Fatalf("expected negative backoff to prevent extra login POST, got %d", got)
		}

		// Updating credentials resets negative cache immediately (no wait for 2s backoff).
		allowSecret.Store(true)
		cfg := mgr.Get()
		cfg.QBittorrent.Password = "fixed-secret"
		if err := mgr.Update(cfg); err != nil {
			t.Fatalf("Update password: %v", err)
		}
		ver, err := client.GetVersion(context.Background())
		if err != nil || ver != "v5.0.2" {
			t.Fatalf("expected immediate login recovery after fingerprint change, got ver=%q err=%v", ver, err)
		}
		if got := loginCalls.Load(); got != 2 {
			t.Fatalf("expected 2 total login POSTs after credential change, got %d", got)
		}
	})

	t.Run("waiter ctx cancellation does not break peer and all-cancel skips negative cache", func(t *testing.T) {
		var (
			loginCalls atomic.Int32
			gate1      = make(chan struct{})
			hit1       = make(chan struct{}, 2)
			gate2      = make(chan struct{})
			hit2       = make(chan struct{}, 2)
		)

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/api/v2/auth/login":
				n := loginCalls.Add(1)
				switch n {
				case 1:
					hit1 <- struct{}{}
					select {
					case <-gate1:
					case <-r.Context().Done():
						return
					}
					http.SetCookie(w, &http.Cookie{Name: "SID", Value: "sid-1", Path: "/"})
					_, _ = w.Write([]byte("Ok."))
				case 2:
					hit2 <- struct{}{}
					select {
					case <-gate2:
					case <-r.Context().Done():
						return
					}
					http.SetCookie(w, &http.Cookie{Name: "SID", Value: "sid-2", Path: "/"})
					_, _ = w.Write([]byte("Ok."))
				default:
					http.SetCookie(w, &http.Cookie{Name: "SID", Value: "sid-3", Path: "/"})
					_, _ = w.Write([]byte("Ok."))
				}
			case "/api/v2/app/version":
				_, _ = w.Write([]byte("v5.0.3"))
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		defer srv.Close()

		mgr := newTestConfigManager(t, srv.URL, "admin", "secret")
		client := NewClient(mgr, WithHTTPClient(srv.Client()))

		// Part A: Caller 1 cancels while Caller 2 keeps waiting -> Caller 2 still succeeds on the same single flight.
		ctx1, cancel1 := context.WithCancel(context.Background())
		errCh1 := make(chan error, 1)
		errCh2 := make(chan error, 1)

		go func() {
			_, err := client.GetVersion(ctx1)
			errCh1 <- err
		}()
		<-hit1

		go func() {
			_, err := client.GetVersion(context.Background())
			errCh2 <- err
		}()
		time.Sleep(25 * time.Millisecond)
		cancel1()

		if err := <-errCh1; !errors.Is(err, context.Canceled) {
			t.Fatalf("expected canceled waiter to get context.Canceled, got %v", err)
		}
		close(gate1)
		if err := <-errCh2; err != nil {
			t.Fatalf("expected remaining waiter to succeed, got %v", err)
		}
		if got := loginCalls.Load(); got != 1 {
			t.Fatalf("expected 1 login call for shared flight, got %d", got)
		}

		// Part B: Solo caller cancels while login is in flight -> must NOT populate negative cache.
		client.loginMu.Lock()
		client.loggedIn = false
		client.loginMu.Unlock()

		soloCtx, soloCancel := context.WithCancel(context.Background())
		soloErrCh := make(chan error, 1)
		go func() {
			_, err := client.GetVersion(soloCtx)
			soloErrCh <- err
		}()
		<-hit2
		soloCancel()
		if err := <-soloErrCh; !errors.Is(err, context.Canceled) {
			t.Fatalf("expected solo canceled caller to get context.Canceled, got %v", err)
		}
		close(gate2)

		// Next caller immediately starts a fresh login and succeeds (not negative-cached).
		ver, err := client.GetVersion(context.Background())
		if err != nil || ver != "v5.0.3" {
			t.Fatalf("expected immediate retry after caller cancel to succeed, got ver=%q err=%v", ver, err)
		}
	})

	t.Run("explicit Login bypasses negative backoff and backoff expires cleanly", func(t *testing.T) {
		var (
			loginCalls atomic.Int32
			healthy    atomic.Bool
		)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/api/v2/auth/login":
				loginCalls.Add(1)
				if !healthy.Load() {
					w.WriteHeader(http.StatusForbidden)
					_, _ = w.Write([]byte("IP is banned"))
					return
				}
				http.SetCookie(w, &http.Cookie{Name: "SID", Value: "sid-ok", Path: "/"})
				_, _ = w.Write([]byte("Ok."))
			case "/api/v2/app/version":
				_, _ = w.Write([]byte("v5.0.4"))
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		defer srv.Close()

		mgr := newTestConfigManager(t, srv.URL, "admin", "secret")
		client := NewClient(mgr, WithHTTPClient(srv.Client()))
		client.loginFailBackoff = 60 * time.Millisecond

		// Initial failure populates negative cache.
		if _, err := client.GetVersion(context.Background()); err == nil {
			t.Fatal("expected initial banned 403 login error")
		}
		if loginCalls.Load() != 1 {
			t.Fatalf("expected 1 login call, got %d", loginCalls.Load())
		}

		// Fix server; ensureLogin is still in backoff, but explicit TestConnection (Login) bypasses backoff immediately.
		healthy.Store(true)
		if _, err := client.GetVersion(context.Background()); err == nil {
			t.Fatal("expected GetVersion within backoff window to return cached failure")
		}
		if loginCalls.Load() != 1 {
			t.Fatalf("expected backoff to suppress GetVersion login, got %d", loginCalls.Load())
		}
		ver, err := client.TestConnection(context.Background())
		if err != nil || ver != "v5.0.4" {
			t.Fatalf("expected explicit TestConnection to bypass backoff and succeed, got ver=%q err=%v", ver, err)
		}
		if loginCalls.Load() != 2 {
			t.Fatalf("expected 2 login calls after explicit TestConnection, got %d", loginCalls.Load())
		}

		// Now test expiry of negative backoff on ensureLogin.
		healthy.Store(false)
		client.loginMu.Lock()
		client.loggedIn = false
		client.loginMu.Unlock()

		if _, err := client.GetVersion(context.Background()); err == nil {
			t.Fatal("expected failure after server became unhealthy")
		}
		healthy.Store(true)
		time.Sleep(80 * time.Millisecond)
		ver, err = client.GetVersion(context.Background())
		if err != nil || ver != "v5.0.4" {
			t.Fatalf("expected GetVersion to succeed after backoff expiry, got ver=%q err=%v", ver, err)
		}
	})
}

func TestClientQBConfigCacheAndInvalidation(t *testing.T) {
	mgr := newTestConfigManager(t, "http://127.0.0.1:8080/qb/", "user1", "pass1")
	cfg := mgr.Get()
	cfg.QBittorrent.TimeoutSeconds = 7
	if err := mgr.Update(cfg); err != nil {
		t.Fatalf("Update initial cfg: %v", err)
	}
	client := NewClient(mgr)

	t1, err := client.qbConfig()
	if err != nil {
		t.Fatalf("first qbConfig: %v", err)
	}
	if t1.baseURL != "http://127.0.0.1:8080/qb" || t1.origin != "http://127.0.0.1:8080" || t1.timeout != 7*time.Second {
		t.Fatalf("unexpected initial target: %+v", t1)
	}
	wantFP1 := authFingerprint("http://127.0.0.1:8080/qb", "user1", "pass1")
	if t1.fp != wantFP1 {
		t.Fatalf("unexpected initial fp: got %q want %q", t1.fp, wantFP1)
	}

	// Second call hits read fast-path with identical cached values.
	t2, err := client.qbConfig()
	if err != nil {
		t.Fatalf("cached qbConfig: %v", err)
	}
	if t2.baseURL != t1.baseURL || t2.origin != t1.origin || t2.fp != t1.fp || t2.timeout != t1.timeout {
		t.Fatalf("cached target mismatch: %+v vs %+v", t2, t1)
	}

	// Host change invalidates cache immediately.
	cfg = mgr.Get()
	cfg.QBittorrent.Host = "https://nas.local:9443/subpath/"
	if err := mgr.Update(cfg); err != nil {
		t.Fatalf("Update host: %v", err)
	}
	t3, err := client.qbConfig()
	if err != nil {
		t.Fatalf("qbConfig after host change: %v", err)
	}
	if t3.baseURL != "https://nas.local:9443/subpath" || t3.origin != "https://nas.local:9443" {
		t.Fatalf("host change not reflected: %+v", t3)
	}
	if t3.fp == t1.fp {
		t.Fatalf("expected fingerprint to change when host changes")
	}

	// Password & timeout change invalidate cache immediately.
	cfg = mgr.Get()
	cfg.QBittorrent.Password = "pass2"
	cfg.QBittorrent.TimeoutSeconds = 19
	if err := mgr.Update(cfg); err != nil {
		t.Fatalf("Update pass/timeout: %v", err)
	}
	t4, err := client.qbConfig()
	if err != nil {
		t.Fatalf("qbConfig after pass/timeout change: %v", err)
	}
	if t4.fp == t3.fp || t4.timeout != 19*time.Second {
		t.Fatalf("pass/timeout change not reflected: %+v", t4)
	}

	// Invalid/empty host returns error instead of stale cached target.
	cfg = mgr.Get()
	cfg.QBittorrent.Host = "   "
	if err := mgr.Update(cfg); err != nil {
		t.Fatalf("Update empty host: %v", err)
	}
	if _, err := client.qbConfig(); err == nil {
		t.Fatal("expected error for empty host, got nil")
	}

	// Concurrent reads + config updates under -race.
	cfg = mgr.Get()
	cfg.QBittorrent.Host = "http://127.0.0.1:8081"
	_ = mgr.Update(cfg)
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			if idx%4 == 0 {
				c := mgr.Get()
				c.QBittorrent.Host = fmt.Sprintf("http://127.0.0.1:%d", 8081+idx)
				_ = mgr.Update(c)
			}
			if tgt, err := client.qbConfig(); err != nil || tgt.baseURL == "" || tgt.fp == "" {
				t.Errorf("concurrent qbConfig failed: tgt=%+v err=%v", tgt, err)
			}
		}(i)
	}
	wg.Wait()
}

func TestPathMapCompiledMappingCacheParity(t *testing.T) {
	mappingsA := []config.PathMapping{
		{SavePath: "/downloads/", ContainerPath: "/data"},
		{SavePath: "", ContainerPath: "/ignored"},
		{SavePath: "/downloads/movies/", ContainerPath: "/mnt/movies"},
		{SavePath: `D:\PT\Brush`, ContainerPath: "/mnt/brush"},
	}

	// Verify cached slice reuse and exact parity with fresh compilation.
	fresh, err := compilePathMappings(mappingsA)
	if err != nil {
		t.Fatalf("compilePathMappings: %v", err)
	}
	c1, err := getCompiledMappings(mappingsA)
	if err != nil {
		t.Fatalf("first getCompiledMappings: %v", err)
	}
	c2, err := getCompiledMappings(mappingsA)
	if err != nil {
		t.Fatalf("second getCompiledMappings: %v", err)
	}
	if len(c1) != len(fresh) || len(c2) != len(fresh) {
		t.Fatalf("compiled length mismatch: fresh=%d c1=%d c2=%d", len(fresh), len(c1), len(c2))
	}
	if &c1[0] != &c2[0] {
		t.Fatal("expected second getCompiledMappings call to return cached slice backing array")
	}
	for i := range fresh {
		if c1[i] != fresh[i] {
			t.Fatalf("entry %d mismatch: got %+v want %+v", i, c1[i], fresh[i])
		}
	}

	// Repeated MapToContainerPath and MapTorrentFile calls produce identical mapped results.
	for round := 0; round < 3; round++ {
		got1, err := MapToContainerPath("/downloads/movies/Film/film.mkv", mappingsA)
		if err != nil || got1 != "/mnt/movies/Film/film.mkv" {
			t.Fatalf("round %d MapToContainerPath longest prefix: got %q err=%v", round, got1, err)
		}
		got2, err := MapTorrentFile("/downloads/tv", "Show/S01E01.mkv", mappingsA)
		if err != nil || got2 != "/data/tv/Show/S01E01.mkv" {
			t.Fatalf("round %d MapTorrentFile: got %q err=%v", round, got2, err)
		}
		got3, err := MapToContainerPath(`d:\pt\brush\Pack\01.mkv`, mappingsA)
		if err != nil || got3 != "/mnt/brush/Pack/01.mkv" {
			t.Fatalf("round %d MapToContainerPath windows: got %q err=%v", round, got3, err)
		}
	}

	// Equal-length prefix order preservation: swapping order must produce distinct cached results.
	order1 := []config.PathMapping{
		{SavePath: "/dl/a", ContainerPath: "/mnt/first"},
		{SavePath: "/dl/a/", ContainerPath: "/mnt/second"},
	}
	order2 := []config.PathMapping{
		{SavePath: "/dl/a/", ContainerPath: "/mnt/second"},
		{SavePath: "/dl/a", ContainerPath: "/mnt/first"},
	}
	g1, err := MapToContainerPath("/dl/a/x.mkv", order1)
	if err != nil || g1 != "/mnt/first/x.mkv" {
		t.Fatalf("order1 mismatch: got %q err=%v", g1, err)
	}
	g2, err := MapToContainerPath("/dl/a/x.mkv", order2)
	if err != nil || g2 != "/mnt/second/x.mkv" {
		t.Fatalf("order2 mismatch: got %q err=%v", g2, err)
	}

	// Null-byte injection in mapping must never collide with a cached multi-entry key.
	validTwo := []config.PathMapping{
		{SavePath: "/a", ContainerPath: "/b"},
		{SavePath: "/c", ContainerPath: "/d"},
	}
	if got, err := MapToContainerPath("/a/file.mkv", validTwo); err != nil || got != "/b/file.mkv" {
		t.Fatalf("validTwo failed: got %q err=%v", got, err)
	}
	nullInjected := []config.PathMapping{
		{SavePath: "/a\x00/b", ContainerPath: "/c\x00/d"},
	}
	if _, err := MapToContainerPath("/a/file.mkv", nullInjected); !errors.Is(err, ErrPathTraversal) {
		t.Fatalf("expected ErrPathTraversal for null-byte mapping collision attempt, got %v", err)
	}

	// Invalid traversal mapping must return error and not poison cache.
	badTraversal := []config.PathMapping{
		{SavePath: "/downloads/../etc", ContainerPath: "/mnt/bad"},
	}
	if _, err := MapToContainerPath("/downloads/a.mkv", badTraversal); !errors.Is(err, ErrPathTraversal) {
		t.Fatalf("expected ErrPathTraversal for invalid save_path, got %v", err)
	}

	// Concurrent stress across > compiledMappingsCacheMax unique mapping sets under -race.
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				id := worker*20 + j
				ms := []config.PathMapping{
					{SavePath: fmt.Sprintf("/vol%d/dl", id), ContainerPath: fmt.Sprintf("/mnt%d", id)},
				}
				got, err := MapTorrentFile(fmt.Sprintf("/vol%d/dl", id), "sub/ep.mkv", ms)
				want := fmt.Sprintf("/mnt%d/sub/ep.mkv", id)
				if err != nil || got != want {
					t.Errorf("concurrent MapTorrentFile id=%d: got %q err=%v want %q", id, got, err, want)
				}
			}
		}(i)
	}
	wg.Wait()
}

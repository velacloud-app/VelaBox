package download

import (
	"context"
	"crypto/sha1"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"velabox/internal/config"
	"velabox/internal/model"
	"velabox/internal/qb"
	"velabox/internal/store"
)

type fakeQBServer struct {
	mu             sync.Mutex
	version        string
	transfer       qb.TransferInfo
	torrents       []model.QBTorrent
	torrentFiles   map[string][]model.QBTorrentFile
	categories     map[string]qb.CategoryInfo
	addBehavior    func(r *http.Request) // optional hook on /api/v2/torrents/add
	listHook       func(r *http.Request) // optional hook on /api/v2/torrents/info
	addFails       bool                  // when true, /api/v2/torrents/add responds "Fails."
	addCalls       int
	failCategories bool
	deleted        map[string]bool // hash -> deleteFiles
	paused         []string
	resumed        []string
	rechecked      []string
	addedTags      map[string][]string
	filePrioCalls  []string
	lastAddForm    map[string]string
	server         *httptest.Server
}

func newFakeQBServer(t *testing.T) *fakeQBServer {
	t.Helper()
	f := &fakeQBServer{
		version: "v4.6.5",
		transfer: qb.TransferInfo{
			DlInfoSpeed:      512000,
			UpInfoSpeed:      1024000,
			DlInfoData:       10000000,
			UpInfoData:       20000000,
			ConnectionStatus: "connected",
		},
		categories: map[string]qb.CategoryInfo{
			"movies": {Name: "movies", SavePath: "/downloads/movies"},
		},
		torrentFiles: map[string][]model.QBTorrentFile{},
		deleted:      map[string]bool{},
		addedTags:    map[string][]string{},
		lastAddForm:  map[string]string{},
	}

	f.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()

		switch r.URL.Path {
		case "/api/v2/auth/login":
			http.SetCookie(w, &http.Cookie{Name: "SID", Value: "test-sid", Path: "/"})
			_, _ = w.Write([]byte("Ok."))
		case "/api/v2/app/version":
			_, _ = w.Write([]byte(f.version))
		case "/api/v2/transfer/info":
			_ = json.NewEncoder(w).Encode(f.transfer)
		case "/api/v2/torrents/info":
			if f.listHook != nil {
				f.listHook(r)
			}
			q := r.URL.Query()
			hashFilter := map[string]bool{}
			if h := q.Get("hashes"); h != "" {
				for _, part := range strings.Split(h, "|") {
					hashFilter[strings.ToLower(part)] = true
				}
			}
			catFilter := q.Get("category")
			tagFilter := q.Get("tag")
			var out []model.QBTorrent
			for _, tor := range f.torrents {
				if len(hashFilter) > 0 && !hashFilter[strings.ToLower(tor.Hash)] {
					continue
				}
				if catFilter != "" && tor.Category != catFilter {
					continue
				}
				if tagFilter != "" && !hasTag(tor.Tags, tagFilter) {
					continue
				}
				out = append(out, tor)
			}
			if out == nil {
				out = []model.QBTorrent{}
			}
			_ = json.NewEncoder(w).Encode(out)
		case "/api/v2/torrents/add":
			f.addCalls++
			_ = r.ParseMultipartForm(8 << 20)
			f.lastAddForm = map[string]string{}
			if r.MultipartForm != nil {
				for k, v := range r.MultipartForm.Value {
					if len(v) > 0 {
						f.lastAddForm[k] = v[0]
					}
				}
			}
			if f.addBehavior != nil {
				f.addBehavior(r)
			}
			if f.addFails {
				_, _ = w.Write([]byte("Fails."))
				return
			}
			_, _ = w.Write([]byte("Ok."))
		case "/api/v2/torrents/addTags":
			_ = r.ParseForm()
			hashes := strings.Split(r.FormValue("hashes"), "|")
			rawTags := strings.Split(r.FormValue("tags"), ",")
			for _, h := range hashes {
				lh := strings.ToLower(strings.TrimSpace(h))
				for _, tg := range rawTags {
					tg = strings.TrimSpace(tg)
					if tg != "" {
						f.addedTags[lh] = append(f.addedTags[lh], tg)
					}
				}
				for i := range f.torrents {
					if strings.EqualFold(f.torrents[i].Hash, lh) {
						for _, tg := range rawTags {
							tg = strings.TrimSpace(tg)
							if tg != "" && !hasTag(f.torrents[i].Tags, tg) {
								if strings.TrimSpace(f.torrents[i].Tags) == "" {
									f.torrents[i].Tags = tg
								} else {
									f.torrents[i].Tags += ", " + tg
								}
							}
						}
					}
				}
			}
			w.WriteHeader(http.StatusOK)
		case "/api/v2/torrents/files":
			lh := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("hash")))
			files := f.torrentFiles[lh]
			if files == nil {
				files = []model.QBTorrentFile{}
			}
			_ = json.NewEncoder(w).Encode(files)
		case "/api/v2/torrents/filePrio":
			_ = r.ParseForm()
			f.filePrioCalls = append(f.filePrioCalls, r.FormValue("hash")+":"+r.FormValue("id")+":"+r.FormValue("priority"))
			w.WriteHeader(http.StatusOK)
		case "/api/v2/torrents/pause":
			_ = r.ParseForm()
			f.paused = append(f.paused, strings.Split(r.FormValue("hashes"), "|")...)
			w.WriteHeader(http.StatusOK)
		case "/api/v2/torrents/resume":
			_ = r.ParseForm()
			f.resumed = append(f.resumed, strings.Split(r.FormValue("hashes"), "|")...)
			w.WriteHeader(http.StatusOK)
		case "/api/v2/torrents/recheck":
			_ = r.ParseForm()
			f.rechecked = append(f.rechecked, strings.Split(r.FormValue("hashes"), "|")...)
			w.WriteHeader(http.StatusOK)
		case "/api/v2/torrents/delete":
			_ = r.ParseForm()
			delFiles := r.FormValue("deleteFiles") == "true"
			hashes := strings.Split(r.FormValue("hashes"), "|")
			delSet := map[string]bool{}
			for _, h := range hashes {
				f.deleted[h] = delFiles
				delSet[h] = true
			}
			var remaining []model.QBTorrent
			for _, tor := range f.torrents {
				if !delSet[tor.Hash] {
					remaining = append(remaining, tor)
				}
			}
			f.torrents = remaining
			w.WriteHeader(http.StatusOK)
		case "/api/v2/torrents/categories":
			if f.failCategories {
				w.WriteHeader(http.StatusInternalServerError)
				_, _ = w.Write([]byte("categories unavailable"))
				return
			}
			_ = json.NewEncoder(w).Encode(f.categories)
		case "/api/v2/torrents/createCategory":
			_ = r.ParseForm()
			name := r.FormValue("category")
			f.categories[name] = qb.CategoryInfo{Name: name, SavePath: r.FormValue("savePath")}
			w.WriteHeader(http.StatusOK)
		case "/api/v2/torrents/editCategory":
			_ = r.ParseForm()
			name := r.FormValue("category")
			f.categories[name] = qb.CategoryInfo{Name: name, SavePath: r.FormValue("savePath")}
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(f.server.Close)
	return f
}

func newTestEnv(t *testing.T, fqb *fakeQBServer) (*config.Manager, *store.Store, *Manager) {
	t.Helper()
	dir := t.TempDir()
	cfgMgr, err := config.NewManager(filepath.Join(dir, "config.yaml"))
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	cfg := cfgMgr.Get()
	cfg.QBittorrent.Host = fqb.server.URL
	cfg.QBittorrent.Username = "admin"
	cfg.QBittorrent.Password = "pass"
	if err := cfgMgr.Update(cfg); err != nil {
		t.Fatalf("Update config: %v", err)
	}

	st, err := store.Open(filepath.Join(dir, "test.db"))
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	qbClient := qb.NewClient(cfgMgr, qb.WithHTTPClient(fqb.server.Client()))
	mgr := NewManager(cfgMgr, st, qbClient)
	return cfgMgr, st, mgr
}

func TestPlanDownload(t *testing.T) {
	fqb := newFakeQBServer(t)
	cfgMgr, _, mgr := newTestEnv(t, fqb)

	// Customize movie plan with limits and clear TV/Brush plans to verify fallbacks.
	cfg := cfgMgr.Get()
	cfg.QBittorrent.TagPrefix = "VELABOX"
	cfg.QBittorrent.DownloadPlan.Movie = config.DownloadCategoryPlan{
		Category:         "cinema",
		Tags:             "MOVIE,4K",
		SavePath:         "/dl/cinema",
		UpLimitKB:        2048,
		DLLimitKB:        10240,
		RatioLimit:       2.0,
		SeedingTimeLimit: 4320,
		Paused:           true,
	}
	cfg.QBittorrent.DownloadPlan.TV = config.DownloadCategoryPlan{}
	cfg.QBittorrent.DownloadPlan.Brush = config.DownloadCategoryPlan{}
	cfg.Brush.DefaultCategory = "pt-brush"
	cfg.Brush.DefaultSavePath = "/dl/pt-brush"
	cfg.Brush.DefaultTag = "FREE"
	if err := cfgMgr.Update(cfg); err != nil {
		t.Fatalf("Update config: %v", err)
	}

	moviePlan := mgr.PlanDownload(model.MediaTypeMovie, false)
	if moviePlan.Category != "cinema" || moviePlan.SavePath != "/dl/cinema" ||
		moviePlan.Tags != "VELABOX,MOVIE,4K" || moviePlan.UpLimitKB != 2048 ||
		moviePlan.DLLimitKB != 10240 || moviePlan.RatioLimit != 2.0 ||
		moviePlan.SeedingTimeLimit != 4320 || !moviePlan.Paused {
		t.Fatalf("unexpected movie plan: %+v", moviePlan)
	}

	tvPlan := mgr.PlanDownload(model.MediaTypeTV, false)
	if tvPlan.Category != "tv" || tvPlan.SavePath != "/downloads/tv" || tvPlan.Tags != "VELABOX,TV" {
		t.Fatalf("unexpected tv fallback plan: %+v", tvPlan)
	}

	brushPlan := mgr.PlanDownload(model.MediaTypeMovie, true)
	if brushPlan.Category != "pt-brush" || brushPlan.SavePath != "/dl/pt-brush" || brushPlan.Tags != "VELABOX,FREE" {
		t.Fatalf("unexpected brush fallback plan: %+v", brushPlan)
	}

	otherPlan := mgr.PlanDownload(model.MediaTypeOther, false)
	if otherPlan.Category != "other" || otherPlan.SavePath != "/downloads/other" || otherPlan.Tags != "VELABOX,OTHER" {
		t.Fatalf("unexpected other fallback plan: %+v", otherPlan)
	}
}

func TestSyncCategories(t *testing.T) {
	fqb := newFakeQBServer(t)
	_, _, mgr := newTestEnv(t, fqb)

	changed, err := mgr.SyncCategories(context.Background())
	if err != nil {
		t.Fatalf("SyncCategories: %v", err)
	}
	// movies already existed with /downloads/movies; tv, anime, brush created => 3 changes.
	if changed != 3 {
		t.Fatalf("expected 3 categories created, got %d", changed)
	}
	fqb.mu.Lock()
	defer fqb.mu.Unlock()
	if _, ok := fqb.categories["brush"]; !ok {
		t.Fatalf("expected brush category to exist, got %+v", fqb.categories)
	}
}

func TestSubmitAndProtection(t *testing.T) {
	fqb := newFakeQBServer(t)
	_, st, mgr := newTestEnv(t, fqb)
	ctx := context.Background()

	// 1. Submit a movie URL where qB immediately exposes the added torrent.
	fqb.addBehavior = func(r *http.Request) {
		fqb.torrents = append(fqb.torrents, model.QBTorrent{
			Hash:        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
			Name:        "Inception.2010.2160p.mkv",
			Category:    "movies",
			Tags:        "VELABOX,MOVIE",
			SavePath:    "/downloads/movies",
			ContentPath: "/downloads/movies/Inception.2010.2160p.mkv",
			Size:        45_000_000_000,
			Progress:    0.05,
			State:       "downloading",
			AddedOn:     time.Now().Unix(),
		})
	}

	task, err := mgr.Submit(ctx, SubmitRequest{
		URL:       "https://tracker.example/download/1001",
		Source:    "subscribe",
		MediaType: model.MediaTypeMovie,
		Title:     "Inception",
		Year:      "2010",
		TMDBID:    "27205",
	})
	if err != nil {
		t.Fatalf("Submit movie: %v", err)
	}
	if task.Hash != "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" {
		t.Fatalf("expected matched hash aaaa..., got %q", task.Hash)
	}
	if !task.Protected {
		t.Fatal("expected non-brush media download to be protected=true")
	}
	if task.Title != "Inception" || task.TMDBID != "27205" || task.Source != "subscribe" {
		t.Fatalf("unexpected persisted task metadata: %+v", task)
	}
	protected, err := st.IsTorrentProtected(task.Hash)
	if err != nil || !protected {
		t.Fatalf("expected store IsTorrentProtected=true, got %v, err=%v", protected, err)
	}

	// 2. Submit a brush .torrent file (valid bencode v1 -> exact SHA-1 infohash, Protected=false).
	infoDict := "d6:lengthi1024e4:name10:Brush.Pack6:pieces20:01234567890123456789e"
	torrentBytes := []byte("d8:announce15:http://pt.local4:info" + infoDict + "e")
	wantSum := sha1.Sum([]byte(infoDict))
	wantHash := hex.EncodeToString(wantSum[:])
	fqb.addBehavior = nil // simulate qB not yet listing it immediately

	brushTask, err := mgr.Submit(ctx, SubmitRequest{
		Filename:    "brush.torrent",
		TorrentData: torrentBytes,
		IsBrush:     true,
		Title:       "Brush Pack",
	})
	if err != nil {
		t.Fatalf("Submit brush: %v", err)
	}
	if brushTask.Hash != wantHash {
		t.Fatalf("expected bencode infohash %q, got %q", wantHash, brushTask.Hash)
	}
	if brushTask.Protected {
		t.Fatal("expected brush download to be protected=false")
	}
	if brushTask.Source != "brush" || brushTask.Category != "brush" {
		t.Fatalf("unexpected brush task: %+v", brushTask)
	}

	// 3. Deferred URL without infohash -> deterministic placeholder hash + overrides applied.
	reqDeferred := SubmitRequest{
		URL:              "https://tracker.example/deferred/999",
		MediaType:        model.MediaTypeTV,
		Title:            "Deferred Show",
		OverrideSavePath: "/custom/tv",
		OverrideCategory: "custom-tv",
		OverrideTags:     "CUSTOM",
		Paused:           true,
	}
	defTask1, err := mgr.Submit(ctx, reqDeferred)
	if err != nil {
		t.Fatalf("Submit deferred 1: %v", err)
	}
	if !strings.HasPrefix(defTask1.Hash, "pending-") {
		t.Fatalf("expected deterministic pending-* hash, got %q", defTask1.Hash)
	}
	if defTask1.SavePath != "/custom/tv" || defTask1.Category != "custom-tv" || defTask1.Tags != "CUSTOM" || defTask1.State != "pausedDL" {
		t.Fatalf("unexpected deferred task overrides: %+v", defTask1)
	}
	defTask2, err := mgr.Submit(ctx, reqDeferred)
	if err != nil {
		t.Fatalf("Submit deferred 2: %v", err)
	}
	if defTask1.Hash != defTask2.Hash {
		t.Fatalf("placeholder hash not deterministic: %q vs %q", defTask1.Hash, defTask2.Hash)
	}

	// 4. Magnet URI base32 & hex hash extraction.
	if got := extractMagnetInfoHash("magnet:?xt=urn:btih:0123456789ABCDEF0123456789ABCDEF01234567&dn=test"); got != "0123456789abcdef0123456789abcdef01234567" {
		t.Fatalf("unexpected hex magnet hash: %q", got)
	}
	// base32 of 20 zero bytes is 32 'A's
	if got := extractMagnetInfoHash("magnet:?xt=urn:btih:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"); got != strings.Repeat("00", 20) {
		t.Fatalf("unexpected base32 magnet hash: %q", got)
	}
}

func TestSyncTorrents(t *testing.T) {
	fqb := newFakeQBServer(t)
	_, st, mgr := newTestEnv(t, fqb)

	// Pre-persist tracked task for h1 so we verify Upsert preserves Title/TMDBID/Protected.
	if err := st.UpsertDownloadTask(&model.DownloadTask{
		Hash:      "h1",
		Name:      "Inception.mkv",
		Source:    "subscribe",
		MediaType: model.MediaTypeMovie,
		Title:     "Inception",
		TMDBID:    "27205",
		Protected: true,
	}); err != nil {
		t.Fatalf("seed h1: %v", err)
	}
	// Pre-persist h2 as already organized.
	if err := st.UpsertDownloadTask(&model.DownloadTask{
		Hash:      "h2",
		Name:      "AlreadyDone.mkv",
		Source:    "manual",
		MediaType: model.MediaTypeMovie,
		Organized: true,
	}); err != nil {
		t.Fatalf("seed h2: %v", err)
	}

	now := time.Now().Unix()
	fqb.torrents = []model.QBTorrent{
		{
			Hash: "h1", Name: "Inception.mkv", Category: "movies", Tags: "VELABOX,MOVIE",
			SavePath: "/downloads/movies", ContentPath: "/downloads/movies/Inception.mkv",
			Size: 1000, Progress: 1.0, State: "stalledUP", Ratio: 1.5, Uploaded: 1500, Downloaded: 1000, AddedOn: now - 3600,
		},
		{
			Hash: "h2", Name: "AlreadyDone.mkv", Category: "movies", Tags: "VELABOX,MOVIE",
			SavePath: "/downloads/movies", ContentPath: "/downloads/movies/AlreadyDone.mkv",
			Size: 2000, Progress: 1.0, State: "uploading", Ratio: 2.0, AddedOn: now - 7200,
		},
		{
			Hash: "h3", Name: "DownloadingShow", Category: "tv", Tags: "VELABOX,TV",
			SavePath: "/downloads/tv", Progress: 0.45, State: "downloading", Size: 3000, AddedOn: now - 600,
		},
		{
			Hash: "h4", Name: "BrokenTorrent", Category: "movies",
			SavePath: "/downloads/movies", Progress: 1.0, State: "error", Size: 500, AddedOn: now - 600,
		},
		{
			Hash: "h5", Name: "ExternallyOrganized.mkv", Category: "movies", Tags: "已整理",
			SavePath: "/downloads/movies", Progress: 1.0, State: "pausedUP", Size: 900, AddedOn: now - 600,
		},
	}

	res, err := mgr.SyncTorrents(context.Background())
	if err != nil {
		t.Fatalf("SyncTorrents: %v", err)
	}
	if res.Total != 5 {
		t.Fatalf("expected Total=5, got %d", res.Total)
	}
	if res.Downloading != 1 {
		t.Fatalf("expected Downloading=1, got %d", res.Downloading)
	}
	if res.Seeding != 2 {
		t.Fatalf("expected Seeding=2 (stalledUP + uploading), got %d", res.Seeding)
	}
	if res.CompletedUnorganized != 1 || len(res.UnorganizedTasks) != 1 || res.UnorganizedTasks[0].Hash != "h1" {
		t.Fatalf("expected only h1 as CompletedUnorganized, got count=%d tasks=%+v", res.CompletedUnorganized, res.UnorganizedTasks)
	}

	// Verify h1 retained Title, TMDBID, Source, and Protected in SQLite.
	h1Task, err := st.GetDownloadTaskByHash("h1")
	if err != nil {
		t.Fatalf("GetDownloadTaskByHash(h1): %v", err)
	}
	if h1Task.Title != "Inception" || h1Task.TMDBID != "27205" || h1Task.Source != "subscribe" || !h1Task.Protected || h1Task.Progress != 1.0 {
		t.Fatalf("h1 fields not properly preserved/updated: %+v", h1Task)
	}
}

func TestControlProtection(t *testing.T) {
	fqb := newFakeQBServer(t)
	_, st, mgr := newTestEnv(t, fqb)
	ctx := context.Background()

	if err := st.UpsertDownloadTask(&model.DownloadTask{
		Hash:      "h_prot",
		Name:      "Protected.Movie",
		Source:    "subscribe",
		Protected: true,
	}); err != nil {
		t.Fatalf("seed h_prot: %v", err)
	}
	if err := st.UpsertDownloadTask(&model.DownloadTask{
		Hash:      "h_free",
		Name:      "Brush.Pack",
		Source:    "brush",
		Protected: false,
	}); err != nil {
		t.Fatalf("seed h_free: %v", err)
	}

	if err := mgr.Control(ctx, "h_prot", "pause", false, false); err != nil {
		t.Fatalf("pause: %v", err)
	}
	if err := mgr.Control(ctx, "h_prot", "resume", false, false); err != nil {
		t.Fatalf("resume: %v", err)
	}

	// Deleting protected torrent without force MUST fail and MUST NOT call qB delete.
	err := mgr.Control(ctx, "h_prot", "delete", true, false)
	if !errors.Is(err, ErrTorrentProtected) {
		t.Fatalf("expected ErrTorrentProtected, got %v", err)
	}
	fqb.mu.Lock()
	_, wasDeleted := fqb.deleted["h_prot"]
	fqb.mu.Unlock()
	if wasDeleted {
		t.Fatal("protected torrent should NOT have been deleted in qB")
	}

	// Deleting protected torrent WITH force=true succeeds.
	if err := mgr.Control(ctx, "h_prot", "delete", true, true); err != nil {
		t.Fatalf("forced delete failed: %v", err)
	}
	// Deleting unprotected torrent without force succeeds.
	if err := mgr.Control(ctx, "h_free", "delete", false, false); err != nil {
		t.Fatalf("unprotected delete failed: %v", err)
	}

	fqb.mu.Lock()
	defer fqb.mu.Unlock()
	if delFiles, ok := fqb.deleted["h_prot"]; !ok || !delFiles {
		t.Fatalf("expected h_prot deleted with deleteFiles=true, got ok=%v delFiles=%v", ok, delFiles)
	}
	if delFiles, ok := fqb.deleted["h_free"]; !ok || delFiles {
		t.Fatalf("expected h_free deleted with deleteFiles=false, got ok=%v delFiles=%v", ok, delFiles)
	}
}

func TestRunAutoRemoveAndProtection(t *testing.T) {
	fqb := newFakeQBServer(t)
	cfgMgr, st, mgr := newTestEnv(t, fqb)
	ctx := context.Background()

	fixedNow := time.Date(2026, 11, 22, 12, 0, 0, 0, time.UTC)
	mgr.now = func() time.Time { return fixedNow }

	// Mark h_protected as protected in SQLite.
	if err := st.UpsertDownloadTask(&model.DownloadTask{
		Hash:      "h_protected",
		Name:      "ProtectedMovie",
		Source:    "subscribe",
		Protected: true,
	}); err != nil {
		t.Fatalf("seed protected task: %v", err)
	}

	fqb.torrents = []model.QBTorrent{
		{
			Hash: "h_protected", Name: "ProtectedMovie", Category: "movies", Tags: "VELABOX,MOVIE",
			Progress: 1.0, State: "stalledUP", SeedingTime: 100 * 3600, Ratio: 2.5, LastActivity: fixedNow.Add(-5 * time.Hour).Unix(),
		},
		{
			Hash: "h_brush_eligible", Name: "BrushReady", Category: "brush", Tags: "VELABOX,BRUSH",
			Progress: 1.0, State: "stalledUP", SeedingTime: 80 * 3600, Ratio: 1.8, LastActivity: fixedNow.Add(-2 * time.Hour).Unix(),
		},
		{
			Hash: "h_brush_low_ratio", Name: "BrushLowRatio", Category: "brush", Tags: "VELABOX,BRUSH",
			Progress: 1.0, State: "stalledUP", SeedingTime: 80 * 3600, Ratio: 0.4, LastActivity: fixedNow.Add(-2 * time.Hour).Unix(),
		},
		{
			Hash: "h_brush_incomplete", Name: "BrushDownloading", Category: "brush", Tags: "VELABOX,BRUSH",
			Progress: 0.5, State: "downloading", SeedingTime: 80 * 3600, Ratio: 2.0, LastActivity: fixedNow.Add(-2 * time.Hour).Unix(),
		},
		{
			Hash: "h_inactive", Name: "StaleTV", Category: "tv", Tags: "STALE",
			Progress: 1.0, State: "stalledUP", SeedingTime: 10 * 3600, Ratio: 0.2, LastActivity: fixedNow.Add(-40 * time.Hour).Unix(),
		},
		{
			Hash: "h_other", Name: "OtherTorrent", Category: "other", Tags: "MISC",
			Progress: 1.0, State: "stalledUP", SeedingTime: 500 * 3600, Ratio: 10.0, LastActivity: fixedNow.Add(-200 * time.Hour).Unix(),
		},
	}

	// First check disabled config does nothing.
	resDisabled, err := mgr.RunAutoRemove(ctx)
	if err != nil {
		t.Fatalf("RunAutoRemove disabled: %v", err)
	}
	if resDisabled.Checked != 0 || resDisabled.Deleted != 0 {
		t.Fatalf("expected no-op when disabled, got %+v", resDisabled)
	}

	// Enable auto-remove rules.
	cfg := cfgMgr.Get()
	cfg.AutoRemove = config.AutoRemoveConfig{
		Enabled: true,
		Rules: []config.AutoRemoveRule{
			{
				Name:              "empty-threshold-guard",
				Enabled:           true,
				Categories:        []string{"other"},
				RespectProtection: true,
				// All thresholds 0 -> must NEVER delete!
			},
			{
				Name:              "seeded-movies-and-brush",
				Enabled:           true,
				Categories:        []string{"movies", "brush"},
				MaxSeedingHours:   72,
				MinRatio:          1.0,
				DeleteFiles:       true,
				OnlyCompleted:     true,
				RespectProtection: true,
			},
			{
				Name:              "inactive-stale",
				Enabled:           true,
				Tags:              []string{"STALE"},
				MaxInactiveHours:  24,
				DeleteFiles:       false,
				OnlyCompleted:     true,
				RespectProtection: true,
			},
		},
	}
	if err := cfgMgr.Update(cfg); err != nil {
		t.Fatalf("Update auto_remove config: %v", err)
	}

	res, err := mgr.RunAutoRemove(ctx)
	if err != nil {
		t.Fatalf("RunAutoRemove: %v", err)
	}
	if res.Checked != 6 {
		t.Fatalf("expected Checked=6, got %d", res.Checked)
	}
	if res.SkippedProtected != 1 {
		t.Fatalf("expected SkippedProtected=1, got %d (details=%+v)", res.SkippedProtected, res.Details)
	}
	if res.Deleted != 2 {
		t.Fatalf("expected Deleted=2, got %d (details=%+v)", res.Deleted, res.Details)
	}
	if res.Failed != 0 {
		t.Fatalf("expected Failed=0, got %d", res.Failed)
	}

	fqb.mu.Lock()
	defer fqb.mu.Unlock()
	if _, ok := fqb.deleted["h_protected"]; ok {
		t.Fatal("h_protected must NOT be deleted")
	}
	if delFiles, ok := fqb.deleted["h_brush_eligible"]; !ok || !delFiles {
		t.Fatalf("expected h_brush_eligible deleted with deleteFiles=true, got ok=%v delFiles=%v", ok, delFiles)
	}
	if delFiles, ok := fqb.deleted["h_inactive"]; !ok || delFiles {
		t.Fatalf("expected h_inactive deleted with deleteFiles=false, got ok=%v delFiles=%v", ok, delFiles)
	}
	if _, ok := fqb.deleted["h_brush_low_ratio"]; ok {
		t.Fatal("h_brush_low_ratio must NOT be deleted")
	}
	if _, ok := fqb.deleted["h_brush_incomplete"]; ok {
		t.Fatal("h_brush_incomplete must NOT be deleted")
	}
	if _, ok := fqb.deleted["h_other"]; ok {
		t.Fatal("h_other must NOT be deleted by zero-threshold rule")
	}
}

func TestGetStatus(t *testing.T) {
	fqb := newFakeQBServer(t)
	_, st, mgr := newTestEnv(t, fqb)

	fqb.torrents = []model.QBTorrent{
		{Hash: "t1", Name: "DL", State: "downloading", Progress: 0.2},
		{Hash: "t2", Name: "Seed", State: "uploading", Progress: 1.0},
		{Hash: "t3", Name: "Paused", State: "stoppedUP", Progress: 1.0},
		{Hash: "t4", Name: "Err", State: "error", Progress: 1.0},
	}
	if _, err := mgr.SyncTorrents(context.Background()); err != nil {
		t.Fatalf("SyncTorrents: %v", err)
	}
	// Mark t3 organized; leave t2 unorganized.
	if err := st.MarkDownloadOrganized("t3", true, ""); err != nil {
		t.Fatalf("MarkDownloadOrganized: %v", err)
	}

	status, err := mgr.GetStatus(context.Background())
	if err != nil {
		t.Fatalf("GetStatus: %v", err)
	}
	if !status.Connected || status.Version != "v4.6.5" {
		t.Fatalf("unexpected connection/version: %+v", status)
	}
	if status.TransferInfo == nil || status.TransferInfo.UpInfoSpeed != 1024000 {
		t.Fatalf("unexpected transfer info: %+v", status.TransferInfo)
	}
	if status.Counts.Total != 4 || status.Counts.Downloading != 1 || status.Counts.Seeding != 1 ||
		status.Counts.Paused != 1 || status.Counts.Errored != 1 || status.Counts.CompletedUnorganized != 1 {
		t.Fatalf("unexpected counts: %+v", status.Counts)
	}
	if _, ok := status.Categories["movies"]; !ok {
		t.Fatalf("expected movies category in status, got %+v", status.Categories)
	}
}

func TestControlRecheckAndDeleteCleansStore(t *testing.T) {
	fqb := newFakeQBServer(t)
	cfgMgr, st, mgr := newTestEnv(t, fqb)
	ctx := context.Background()

	_ = st.UpsertDownloadTask(&model.DownloadTask{Hash: "h_ctrl", Name: "CtrlMovie", Source: "manual", Progress: 1.0, State: "stalledUP"})
	_ = st.UpsertDownloadTask(&model.DownloadTask{Hash: "h_auto", Name: "AutoMovie", Source: "brush", Progress: 1.0, State: "stalledUP"})

	// H-7: recheck action invokes /api/v2/torrents/recheck.
	if err := mgr.Control(ctx, "h_ctrl", "recheck", false, false); err != nil {
		t.Fatalf("Control recheck: %v", err)
	}
	fqb.mu.Lock()
	rechecked := append([]string(nil), fqb.rechecked...)
	fqb.mu.Unlock()
	if len(rechecked) != 1 || rechecked[0] != "h_ctrl" {
		t.Fatalf("expected h_ctrl rechecked, got %v", rechecked)
	}

	// H-8: Control delete removes task from store immediately.
	if err := mgr.Control(ctx, "h_ctrl", "delete", true, true); err != nil {
		t.Fatalf("Control delete: %v", err)
	}
	if _, err := st.GetDownloadTaskByHash("h_ctrl"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("expected h_ctrl removed from store after Control delete, got err=%v", err)
	}

	// H-8: RunAutoRemove removes deleted task from store immediately.
	fqb.mu.Lock()
	fqb.torrents = []model.QBTorrent{
		{Hash: "h_auto", Name: "AutoMovie", Category: "brush", Progress: 1.0, State: "stalledUP", Ratio: 3.0},
	}
	fqb.mu.Unlock()
	cfg := cfgMgr.Get()
	cfg.AutoRemove = config.AutoRemoveConfig{
		Enabled: true,
		Rules: []config.AutoRemoveRule{
			{Name: "brush-ratio", Enabled: true, Categories: []string{"brush"}, MinRatio: 1.0, OnlyCompleted: true},
		},
	}
	_ = cfgMgr.Update(cfg)

	res, err := mgr.RunAutoRemove(ctx)
	if err != nil || res.Deleted != 1 {
		t.Fatalf("RunAutoRemove: res=%+v err=%v", res, err)
	}
	if _, err := st.GetDownloadTaskByHash("h_auto"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("expected h_auto removed from store after RunAutoRemove, got err=%v", err)
	}
}

func TestSyncTorrentsPendingReconcilePruneMissingBrushDetectionAndCase(t *testing.T) {
	fqb := newFakeQBServer(t)
	cfgMgr, st, mgr := newTestEnv(t, fqb)
	mgr.pollWait = time.Millisecond
	ctx := context.Background()

	// Customize brush plan tag to verify dp.Brush.Tags detection while keeping shared TagPrefix="VELABOX".
	cfg := cfgMgr.Get()
	cfg.QBittorrent.TagPrefix = "VELABOX"
	cfg.QBittorrent.DownloadPlan.Brush.Tags = "VELABOX,CUSTOM_BRUSH"
	_ = cfgMgr.Update(cfg)

	// 1. Seed a pending-* task from a deferred Submit, plus a stale pending-* task and a deleted ghost task.
	_ = st.UpsertDownloadTask(&model.DownloadTask{
		Hash:      "pending-reconcile1",
		Name:      "Interstellar",
		Title:     "Interstellar",
		Year:      "2014",
		TMDBID:    "157336",
		Source:    "subscribe",
		MediaType: model.MediaTypeMovie,
		Category:  "movies",
		SavePath:  "/downloads/movies",
		Protected: true,
		CreatedAt: time.Now(),
	})
	_ = st.UpsertDownloadTask(&model.DownloadTask{
		Hash:      "pending-oldstale",
		Name:      "NeverArrived",
		Source:    "manual",
		CreatedAt: time.Now().Add(-2 * time.Hour),
	})
	_ = st.UpsertDownloadTask(&model.DownloadTask{
		Hash:      "deleted_in_qb",
		Name:      "DeletedOutside.mkv",
		Source:    "manual",
		Progress:  1.0,
		State:     "stalledUP",
		Protected: true,
	})

	// 2. qB returns:
	//    - UPPERCASE hash for newly appeared Interstellar (reconciles pending-reconcile1)
	//    - Brush torrent with nt_brush_* tag (source='brush', excluded from unorganized)
	//    - Brush torrent with CUSTOM_BRUSH tag from dp.Brush.Tags (source='brush', excluded from unorganized)
	//    - Movie torrent sharing VELABOX prefix (MUST remain movie, NOT brush!)
	now := time.Now().Unix()
	fqb.torrents = []model.QBTorrent{
		{
			Hash: "ABCDEF123456", Name: "Interstellar.2014.2160p.mkv", Category: "movies", Tags: "VELABOX,MOVIE",
			SavePath: "/downloads/movies", Progress: 1.0, State: "stalledUP", Size: 5000, AddedOn: now,
		},
		{
			Hash: "brush_tag_prefix", Name: "BrushPack1.mkv", Category: "other", Tags: "nt_brush_1_999_1",
			SavePath: "/downloads/other", Progress: 1.0, State: "stalledUP", Size: 5000, AddedOn: now,
		},
		{
			Hash: "brush_plan_tag", Name: "BrushPack2.mkv", Category: "other", Tags: "VELABOX,CUSTOM_BRUSH",
			SavePath: "/downloads/other", Progress: 1.0, State: "stalledUP", Size: 5000, AddedOn: now,
		},
	}

	syncRes, err := mgr.SyncTorrents(ctx)
	if err != nil {
		t.Fatalf("SyncTorrents: %v", err)
	}
	// Only Interstellar (abcdef123456) should be in UnorganizedTasks (brush packs excluded, deleted_in_qb pruned).
	if syncRes.CompletedUnorganized != 1 || len(syncRes.UnorganizedTasks) != 1 || syncRes.UnorganizedTasks[0].Hash != "abcdef123456" {
		t.Fatalf("expected only abcdef123456 unorganized, got count=%d tasks=%+v", syncRes.CompletedUnorganized, syncRes.UnorganizedTasks)
	}

	// Verify pending-reconcile1 metadata carried over to abcdef123456 and placeholder deleted.
	recTask, err := st.GetDownloadTaskByHash("abcdef123456")
	if err != nil {
		t.Fatalf("GetDownloadTaskByHash(abcdef123456): %v", err)
	}
	if recTask.Title != "Interstellar" || recTask.TMDBID != "157336" || recTask.Source != "subscribe" || !recTask.Protected {
		t.Fatalf("expected reconciled metadata on abcdef123456, got %+v", recTask)
	}
	if _, err := st.GetDownloadTaskByHash("pending-reconcile1"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("expected reconciled pending-reconcile1 deleted, got err=%v", err)
	}
	if _, err := st.GetDownloadTaskByHash("pending-oldstale"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("expected stale pending-oldstale pruned, got err=%v", err)
	}

	// Verify deleted_in_qb marked state='removed' and no longer returned by ListUnorganizedCompletedDownloads.
	ghost, err := st.GetDownloadTaskByHash("deleted_in_qb")
	if err != nil || ghost.State != "removed" || ghost.Protected {
		t.Fatalf("expected deleted_in_qb marked removed & unprotected, got %+v err=%v", ghost, err)
	}

	// Verify brush detection via nt_brush_ and dp.Brush.Tags.
	b1, _ := st.GetDownloadTaskByHash("brush_tag_prefix")
	b2, _ := st.GetDownloadTaskByHash("brush_plan_tag")
	if b1 == nil || b1.Source != "brush" || b2 == nil || b2.Source != "brush" {
		t.Fatalf("expected both brush torrents inferred as source=brush, got b1=%+v b2=%+v", b1, b2)
	}
}

func TestSubmitPollsUntilTorrentAppearsAndGetStatusDegradesCategoriesError(t *testing.T) {
	fqb := newFakeQBServer(t)
	_, _, mgr := newTestEnv(t, fqb)
	mgr.pollWait = 5 * time.Millisecond
	ctx := context.Background()

	// Simulate torrent appearing on the 3rd post-add /torrents/info poll (4th total including pre-snapshot).
	listCalls := 0
	fqb.listHook = func(r *http.Request) {
		listCalls++
		if listCalls == 4 {
			fqb.torrents = append(fqb.torrents, model.QBTorrent{
				Hash:     "FEEDFACE1234567890",
				Name:     "Delayed.Show.S01.mkv",
				Category: "tv",
				SavePath: "/downloads/tv",
				State:    "downloading",
			})
		}
	}

	task, err := mgr.Submit(ctx, SubmitRequest{
		URL:       "https://tracker.example/delayed/42",
		MediaType: model.MediaTypeTV,
		Title:     "Delayed Show",
	})
	if err != nil {
		t.Fatalf("Submit delayed: %v", err)
	}
	if task.Hash != "feedface1234567890" {
		t.Fatalf("expected polled lowercase hash feedface1234567890, got %q", task.Hash)
	}

	// L-5: GetStatus degrades ListCategories failure gracefully.
	fqb.mu.Lock()
	fqb.listHook = nil
	fqb.failCategories = true
	fqb.mu.Unlock()

	status, err := mgr.GetStatus(ctx)
	if err != nil {
		t.Fatalf("GetStatus should degrade ListCategories error gracefully, got err=%v", err)
	}
	if !status.Connected || status.Version != "v4.6.5" || status.Counts.Total != 1 || len(status.Categories) != 0 {
		t.Fatalf("unexpected degraded status: %+v", status)
	}
}

func TestSyncTorrentsIfStaleConcurrentAndSubscriptionCompletion(t *testing.T) {
	fqb := newFakeQBServer(t)
	_, st, mgr := newTestEnv(t, fqb)
	ctx := context.Background()

	curTime := time.Date(2026, 11, 22, 10, 0, 0, 0, time.UTC)
	var timeMu sync.Mutex
	mgr.now = func() time.Time {
		timeMu.Lock()
		defer timeMu.Unlock()
		return curTime
	}

	var listCalls atomic.Int32
	fqb.listHook = func(r *http.Request) {
		listCalls.Add(1)
	}
	fqb.torrents = []model.QBTorrent{
		{Hash: "sub_done_1", Name: "SubMovie.mkv", Category: "movies", Progress: 1.0, State: "stalledUP", Size: 2048},
	}

	// Seed a downloading subscription_downloads row to verify batch sync transitions it to completed.
	if _, err := st.AddSubscriptionDownload(&model.SubscriptionDownload{
		SubscriptionID: 42,
		Title:          "SubMovie",
		MediaType:      model.MediaTypeMovie,
		TorrentID:      "mt-42",
		TorrentHash:    "sub_done_1",
		Status:         "downloading",
	}); err != nil {
		t.Fatalf("AddSubscriptionDownload: %v", err)
	}

	// 5 concurrent SyncTorrentsIfStale calls should coalesce into a single qB ListTorrents RPC.
	var wg sync.WaitGroup
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			res, err := mgr.SyncTorrentsIfStale(ctx, 30*time.Second)
			if err != nil {
				t.Errorf("SyncTorrentsIfStale: %v", err)
				return
			}
			if res.Total != 1 {
				t.Errorf("expected Total=1, got %d", res.Total)
			}
			// P2-3: cached SyncTorrentsIfStale summary must NOT pin/return the full Torrents slice.
			if res.Torrents != nil {
				t.Errorf("expected lightweight summary with nil Torrents, got len=%d", len(res.Torrents))
			}
			// Mutate returned UnorganizedTasks slice to confirm cached summary is defensively cloned.
			if len(res.UnorganizedTasks) != 1 {
				t.Errorf("expected 1 unorganized task, got %d", len(res.UnorganizedTasks))
				return
			}
			res.UnorganizedTasks[0].Name = "mutated"
		}()
	}
	wg.Wait()

	if got := listCalls.Load(); got != 1 {
		t.Fatalf("expected concurrent SyncTorrentsIfStale to invoke qB once, got %d", got)
	}

	// Verify subscription_downloads transitioned to completed inside SyncDownloadTasksBatch.
	recs, err := st.ListSubscriptionDownloadsBySubID(42)
	if err != nil || len(recs) != 1 || recs[0].Status != "completed" {
		t.Fatalf("expected subscription download transitioned to completed, got recs=%+v err=%v", recs, err)
	}

	// Cached lightweight summary should not be affected by caller mutations and must not pin Torrents.
	cached, err := mgr.SyncTorrentsIfStale(ctx, 30*time.Second)
	if err != nil || cached.Torrents != nil || len(cached.UnorganizedTasks) != 1 || cached.UnorganizedTasks[0].Name != "SubMovie.mkv" {
		t.Fatalf("expected unmutated lightweight cached summary, got %+v err=%v", cached, err)
	}
	if got := listCalls.Load(); got != 1 {
		t.Fatalf("expected cached SyncTorrentsIfStale not to call qB, got %d", got)
	}

	// EnsureSyncedRecently reuses the fresh sync without issuing any qB RPC.
	if err := mgr.EnsureSyncedRecently(ctx, 30*time.Second); err != nil {
		t.Fatalf("EnsureSyncedRecently fresh: %v", err)
	}
	if got := listCalls.Load(); got != 1 {
		t.Fatalf("expected fresh EnsureSyncedRecently not to call qB, got %d", got)
	}

	// Explicit SyncTorrents always runs a fresh sync even within maxAge and returns full Torrents.
	fullRes, err := mgr.SyncTorrents(ctx)
	if err != nil {
		t.Fatalf("explicit SyncTorrents: %v", err)
	}
	if len(fullRes.Torrents) != 1 || fullRes.Torrents[0].Name != "SubMovie.mkv" {
		t.Fatalf("expected explicit SyncTorrents to return full Torrents slice, got %+v", fullRes.Torrents)
	}
	if got := listCalls.Load(); got != 2 {
		t.Fatalf("expected explicit SyncTorrents to bypass cache (calls=2), got %d", got)
	}

	// Advance clock past maxAge -> SyncTorrentsIfStale refreshes.
	timeMu.Lock()
	curTime = curTime.Add(31 * time.Second)
	timeMu.Unlock()
	if _, err := mgr.SyncTorrentsIfStale(ctx, 30*time.Second); err != nil {
		t.Fatalf("stale SyncTorrentsIfStale: %v", err)
	}
	if got := listCalls.Load(); got != 3 {
		t.Fatalf("expected stale SyncTorrentsIfStale to call qB (calls=3), got %d", got)
	}

	// Advance clock past maxAge -> EnsureSyncedRecently refreshes.
	timeMu.Lock()
	curTime = curTime.Add(31 * time.Second)
	timeMu.Unlock()
	if err := mgr.EnsureSyncedRecently(ctx, 30*time.Second); err != nil {
		t.Fatalf("stale EnsureSyncedRecently: %v", err)
	}
	if got := listCalls.Load(); got != 4 {
		t.Fatalf("expected stale EnsureSyncedRecently to call qB (calls=4), got %d", got)
	}
}

type mockDeleteBatchQB struct {
	QBClient
	mu          sync.Mutex
	torrents    []model.QBTorrent
	deleteCalls []struct {
		hashes      []string
		deleteFiles bool
	}
	failHash      string
	versionErr    error
	transferErr   error
	listErr       error
	categoriesErr error
}

func (m *mockDeleteBatchQB) GetVersion(_ context.Context) (string, error) {
	if m.versionErr != nil {
		return "", m.versionErr
	}
	return "v5.0.0", nil
}

func (m *mockDeleteBatchQB) GetTransferInfo(_ context.Context) (*qb.TransferInfo, error) {
	if m.transferErr != nil {
		return nil, m.transferErr
	}
	return &qb.TransferInfo{UpInfoSpeed: 100}, nil
}

func (m *mockDeleteBatchQB) ListCategories(_ context.Context) (map[string]qb.CategoryInfo, error) {
	if m.categoriesErr != nil {
		return nil, m.categoriesErr
	}
	return map[string]qb.CategoryInfo{"movies": {Name: "movies"}}, nil
}

func (m *mockDeleteBatchQB) ListTorrents(_ context.Context, _ []string, _ string, _ string) ([]model.QBTorrent, error) {
	if m.listErr != nil {
		return nil, m.listErr
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]model.QBTorrent(nil), m.torrents...), nil
}

func (m *mockDeleteBatchQB) DeleteTorrents(_ context.Context, hashes []string, deleteFiles bool) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.deleteCalls = append(m.deleteCalls, struct {
		hashes      []string
		deleteFiles bool
	}{hashes: append([]string(nil), hashes...), deleteFiles: deleteFiles})
	if m.failHash != "" {
		for _, h := range hashes {
			if h == m.failHash {
				return errors.New("simulated delete error for " + h)
			}
		}
	}
	return nil
}

func TestRunAutoRemoveBatchedByDeleteFilesAndFallbackOnBatchError(t *testing.T) {
	fqb := newFakeQBServer(t)
	cfgMgr, st, _ := newTestEnv(t, fqb)
	ctx := context.Background()

	mockQB := &mockDeleteBatchQB{
		torrents: []model.QBTorrent{
			{Hash: "del_f1", Name: "F1", Category: "brush", Progress: 1.0, State: "stalledUP", Ratio: 2.0},
			{Hash: "del_k1", Name: "K1", Category: "tv", Tags: "STALE", Progress: 1.0, State: "stalledUP", Ratio: 2.0},
			{Hash: "del_f2", Name: "F2", Category: "brush", Progress: 1.0, State: "stalledUP", Ratio: 2.0},
			{Hash: "del_k2", Name: "K2", Category: "tv", Tags: "STALE", Progress: 1.0, State: "stalledUP", Ratio: 2.0},
		},
	}
	for _, tor := range mockQB.torrents {
		_ = st.UpsertDownloadTask(&model.DownloadTask{Hash: tor.Hash, Name: tor.Name, Source: "brush", Progress: 1.0, State: "stalledUP"})
	}

	cfg := cfgMgr.Get()
	cfg.AutoRemove = config.AutoRemoveConfig{
		Enabled: true,
		Rules: []config.AutoRemoveRule{
			{Name: "brush-del-files", Enabled: true, Categories: []string{"brush"}, MinRatio: 1.0, DeleteFiles: true, OnlyCompleted: true, RespectProtection: true},
			{Name: "tv-keep-files", Enabled: true, Tags: []string{"STALE"}, MinRatio: 1.0, DeleteFiles: false, OnlyCompleted: true, RespectProtection: true},
		},
	}
	if err := cfgMgr.Update(cfg); err != nil {
		t.Fatalf("Update config: %v", err)
	}

	mgr := NewManagerWithQB(cfgMgr, st, mockQB)
	res, err := mgr.RunAutoRemove(ctx)
	if err != nil {
		t.Fatalf("RunAutoRemove: %v", err)
	}
	if res.Deleted != 4 || res.Failed != 0 {
		t.Fatalf("expected Deleted=4 Failed=0, got %+v", res)
	}
	// Verify exactly 2 batched DeleteTorrents calls (one deleteFiles=true, one deleteFiles=false).
	if len(mockQB.deleteCalls) != 2 {
		t.Fatalf("expected 2 batched DeleteTorrents calls, got %d: %+v", len(mockQB.deleteCalls), mockQB.deleteCalls)
	}
	if !mockQB.deleteCalls[0].deleteFiles || len(mockQB.deleteCalls[0].hashes) != 2 ||
		mockQB.deleteCalls[1].deleteFiles || len(mockQB.deleteCalls[1].hashes) != 2 {
		t.Fatalf("unexpected batch delete calls: %+v", mockQB.deleteCalls)
	}
	// Verify SQLite rows batch-deleted.
	for _, h := range []string{"del_f1", "del_f2", "del_k1", "del_k2"} {
		if _, err := st.GetDownloadTaskByHash(h); !errors.Is(err, sql.ErrNoRows) {
			t.Fatalf("expected %s deleted from SQLite, got err=%v", h, err)
		}
	}

	// Verify per-torrent fallback when one hash inside a batch fails.
	mockQB.deleteCalls = nil
	mockQB.failHash = "del_f2"
	res2, err := mgr.RunAutoRemove(ctx)
	if err != nil {
		t.Fatalf("RunAutoRemove fallback: %v", err)
	}
	if res2.Deleted != 3 || res2.Failed != 1 {
		t.Fatalf("expected Deleted=3 Failed=1 on fallback, got %+v", res2)
	}
	if res2.Details[0].Hash != "del_f1" || res2.Details[0].Action != "deleted" ||
		res2.Details[2].Hash != "del_f2" || res2.Details[2].Action != "failed" {
		t.Fatalf("expected deterministic detail ordering with del_f2 failed, got %+v", res2.Details)
	}
}

func TestSubmitKnownHashSkipsPreSnapshotAndUpgradesExistingProtection(t *testing.T) {
	fqb := newFakeQBServer(t)
	_, st, mgr := newTestEnv(t, fqb)
	mgr.pollWait = 5 * time.Millisecond
	ctx := context.Background()

	infoDict := "d6:lengthi2048e4:name12:KnownHash.mk6:pieces20:01234567890123456789e"
	torrentBytes := []byte("d8:announce15:http://pt.local4:info" + infoDict + "e")
	wantSum := sha1.Sum([]byte(infoDict))
	wantHash := hex.EncodeToString(wantSum[:])

	// Pre-populate an unrelated torrent in the same category AND an existing unprotected DB row for wantHash.
	fqb.torrents = []model.QBTorrent{
		{Hash: "existing_unrelated_hash", Name: "Other.Movie.mkv", Category: "movies", SavePath: "/downloads/movies", State: "seeding"},
	}
	if err := st.UpsertDownloadTask(&model.DownloadTask{
		Hash:      wantHash,
		Name:      "KnownHash.mk",
		Source:    "external",
		Protected: false,
	}); err != nil {
		t.Fatalf("seed unprotected row: %v", err)
	}

	var listQueries []string
	var added atomic.Bool
	fqb.addBehavior = func(r *http.Request) {
		added.Store(true)
	}
	fqb.listHook = func(r *http.Request) {
		if !added.Load() {
			t.Errorf("Submit with deterministic infohash must NOT call ListTorrents before add (got %s)", r.URL.RawQuery)
		}
		listQueries = append(listQueries, r.URL.RawQuery)
		// Appear on the 2nd targeted hash lookup attempt.
		if len(listQueries) == 2 {
			fqb.torrents = append(fqb.torrents, model.QBTorrent{
				Hash:     wantHash,
				Name:     "KnownHash.mk",
				Category: "movies",
				SavePath: "/downloads/movies",
				State:    "downloading",
				Size:     2048,
			})
		}
	}

	task, err := mgr.Submit(ctx, SubmitRequest{
		Filename:    "known.torrent",
		TorrentData: torrentBytes,
		Source:      "subscribe",
		MediaType:   model.MediaTypeMovie,
		Title:       "KnownHash",
	})
	if err != nil {
		t.Fatalf("Submit known hash: %v", err)
	}
	if task.Hash != wantHash || !task.Protected {
		t.Fatalf("expected hash=%s protected=true, got %+v", wantHash, task)
	}
	if len(listQueries) != 2 || !strings.Contains(listQueries[0], "hashes="+wantHash) || !strings.Contains(listQueries[1], "hashes="+wantHash) {
		t.Fatalf("expected exactly 2 targeted hash queries without category scan, got %v", listQueries)
	}
	// Verify existing unprotected row in SQLite was upgraded to protected=true atomically.
	prot, err := st.IsTorrentProtected(wantHash)
	if err != nil || !prot {
		t.Fatalf("expected existing row upgraded to protected=true, got prot=%v err=%v", prot, err)
	}
}

func TestGetStatusConcurrentErrorSemantics(t *testing.T) {
	fqb := newFakeQBServer(t)
	cfgMgr, st, _ := newTestEnv(t, fqb)
	ctx := context.Background()

	// 1. GetVersion failure -> Connected=false
	m1 := NewManagerWithQB(cfgMgr, st, &mockDeleteBatchQB{versionErr: errors.New("conn refused")})
	st1, err := m1.GetStatus(ctx)
	if err == nil || st1.Connected {
		t.Fatalf("expected GetVersion error with Connected=false, got st=%+v err=%v", st1, err)
	}

	// 2. GetTransferInfo failure -> Connected=true, Version set, error returned
	m2 := NewManagerWithQB(cfgMgr, st, &mockDeleteBatchQB{transferErr: errors.New("transfer fail")})
	st2, err := m2.GetStatus(ctx)
	if err == nil || !st2.Connected || st2.Version != "v5.0.0" {
		t.Fatalf("expected GetTransferInfo error with Connected=true Version=v5.0.0, got st=%+v err=%v", st2, err)
	}

	// 3. ListTorrents failure -> Connected=true, TransferInfo set, error returned
	m3 := NewManagerWithQB(cfgMgr, st, &mockDeleteBatchQB{listErr: errors.New("list fail")})
	st3, err := m3.GetStatus(ctx)
	if err == nil || !st3.Connected || st3.TransferInfo == nil {
		t.Fatalf("expected ListTorrents error with TransferInfo set, got st=%+v err=%v", st3, err)
	}
}

type instrumentedStatusQB struct {
	QBClient
	verFn  func(ctx context.Context) (string, error)
	infoFn func(ctx context.Context) (*qb.TransferInfo, error)
	listFn func(ctx context.Context, hashes []string, category, tag string) ([]model.QBTorrent, error)
	catsFn func(ctx context.Context) (map[string]qb.CategoryInfo, error)

	verCalls  atomic.Int32
	infoCalls atomic.Int32
	listCalls atomic.Int32
	catsCalls atomic.Int32
}

func (q *instrumentedStatusQB) GetVersion(ctx context.Context) (string, error) {
	q.verCalls.Add(1)
	if q.verFn != nil {
		return q.verFn(ctx)
	}
	return "v5.0.0", nil
}

func (q *instrumentedStatusQB) GetTransferInfo(ctx context.Context) (*qb.TransferInfo, error) {
	q.infoCalls.Add(1)
	if q.infoFn != nil {
		return q.infoFn(ctx)
	}
	return &qb.TransferInfo{DlInfoSpeed: 2048, UpInfoSpeed: 4096}, nil
}

func (q *instrumentedStatusQB) ListTorrents(ctx context.Context, hashes []string, category, tag string) ([]model.QBTorrent, error) {
	q.listCalls.Add(1)
	if q.listFn != nil {
		return q.listFn(ctx, hashes, category, tag)
	}
	return []model.QBTorrent{}, nil
}

func (q *instrumentedStatusQB) ListCategories(ctx context.Context) (map[string]qb.CategoryInfo, error) {
	q.catsCalls.Add(1)
	if q.catsFn != nil {
		return q.catsFn(ctx)
	}
	return map[string]qb.CategoryInfo{"movies": {Name: "movies"}}, nil
}

func TestGetStatusSiblingCancelAndUnorganizedHashes(t *testing.T) {
	fqb := newFakeQBServer(t)
	cfgMgr, st, _ := newTestEnv(t, fqb)
	ctx := context.Background()

	// 1. When GetVersion fails while siblings are in-flight, GetTransferInfo / ListTorrents / ListCategories
	// must all receive prompt cancellation via the shared child context.
	var siblingsReady sync.WaitGroup
	siblingsReady.Add(3)
	infoCanceled := make(chan struct{})
	listCanceled := make(chan struct{})
	catsCanceled := make(chan struct{})

	cancelQB := &instrumentedStatusQB{
		verFn: func(ctx context.Context) (string, error) {
			siblingsReady.Wait()
			return "", errors.New("version boom")
		},
		infoFn: func(ctx context.Context) (*qb.TransferInfo, error) {
			siblingsReady.Done()
			<-ctx.Done()
			close(infoCanceled)
			return nil, ctx.Err()
		},
		listFn: func(ctx context.Context, _ []string, _, _ string) ([]model.QBTorrent, error) {
			siblingsReady.Done()
			<-ctx.Done()
			close(listCanceled)
			return nil, ctx.Err()
		},
		catsFn: func(ctx context.Context) (map[string]qb.CategoryInfo, error) {
			siblingsReady.Done()
			<-ctx.Done()
			close(catsCanceled)
			return nil, ctx.Err()
		},
	}

	mgr := NewManagerWithQB(cfgMgr, st, cancelQB)
	done := make(chan error, 1)
	go func() {
		_, err := mgr.GetStatus(ctx)
		done <- err
	}()

	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), "version boom") {
			t.Fatalf("expected version boom error, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("GetStatus did not cancel sibling goroutines promptly on GetVersion failure")
	}

	for name, ch := range map[string]chan struct{}{
		"GetTransferInfo": infoCanceled,
		"ListTorrents":    listCanceled,
		"ListCategories":  catsCanceled,
	} {
		select {
		case <-ch:
		case <-time.After(2 * time.Second):
			t.Fatalf("expected sibling %s to be canceled", name)
		}
	}

	// 2. When ListTorrents fails while GetVersion is in-flight, GetVersion is canceled
	// and GetStatus returns the root ListTorrents error (not spurious context.Canceled).
	verEntered := make(chan struct{})
	verCanceled := make(chan struct{})
	listFailQB := &instrumentedStatusQB{
		verFn: func(ctx context.Context) (string, error) {
			close(verEntered)
			<-ctx.Done()
			close(verCanceled)
			return "", ctx.Err()
		},
		listFn: func(ctx context.Context, _ []string, _, _ string) ([]model.QBTorrent, error) {
			<-verEntered
			return nil, errors.New("list boom")
		},
	}
	mgr2 := NewManagerWithQB(cfgMgr, st, listFailQB)
	_, err := mgr2.GetStatus(ctx)
	if err == nil || !strings.Contains(err.Error(), "list boom") {
		t.Fatalf("expected root list boom error, got %v", err)
	}
	select {
	case <-verCanceled:
	case <-time.After(2 * time.Second):
		t.Fatal("expected GetVersion canceled when ListTorrents failed")
	}

	// 3. Verify CompletedUnorganized count via ListUnorganizedCompletedHashes filters correctly.
	_ = st.UpsertDownloadTask(&model.DownloadTask{Hash: "unorg_1", Name: "Movie1.mkv", Source: "subscribe", Progress: 1.0, State: "stalledUP", Organized: false})
	_ = st.UpsertDownloadTask(&model.DownloadTask{Hash: "unorg_2", Name: "Movie2.mkv", Source: "manual", Progress: 1.0, State: "uploading", Organized: false})
	_ = st.UpsertDownloadTask(&model.DownloadTask{Hash: "org_done", Name: "Movie3.mkv", Source: "manual", Progress: 1.0, State: "stalledUP", Organized: true})
	_ = st.UpsertDownloadTask(&model.DownloadTask{Hash: "brush_done", Name: "Brush.mkv", Source: "brush", Progress: 1.0, State: "stalledUP", Organized: false})
	_ = st.UpsertDownloadTask(&model.DownloadTask{Hash: "ghost_unorg", Name: "Ghost.mkv", Source: "manual", Progress: 1.0, State: "stalledUP", Organized: false})

	hashQB := &instrumentedStatusQB{
		listFn: func(ctx context.Context, _ []string, _, _ string) ([]model.QBTorrent, error) {
			return []model.QBTorrent{
				{Hash: "UNORG_1", State: "stalledUP", Progress: 1.0},
				{Hash: "unorg_2", State: "uploading", Progress: 1.0},
				{Hash: "org_done", State: "stalledUP", Progress: 1.0},
				{Hash: "brush_done", State: "stalledUP", Progress: 1.0},
			}, nil
		},
	}
	mgr3 := NewManagerWithQB(cfgMgr, st, hashQB)
	status, err := mgr3.GetStatus(ctx)
	if err != nil {
		t.Fatalf("GetStatus: %v", err)
	}
	if status.Counts.Total != 4 || status.Counts.CompletedUnorganized != 2 {
		t.Fatalf("expected Total=4 CompletedUnorganized=2 (excluding organized, brush, ghost), got %+v", status.Counts)
	}
}

func TestGetTransferSummaryLightweightAndVersionCaching(t *testing.T) {
	fqb := newFakeQBServer(t)
	cfgMgr, st, _ := newTestEnv(t, fqb)
	ctx := context.Background()

	var transferErr atomic.Pointer[error]
	iqb := &instrumentedStatusQB{
		infoFn: func(ctx context.Context) (*qb.TransferInfo, error) {
			if p := transferErr.Load(); p != nil && *p != nil {
				return nil, *p
			}
			return &qb.TransferInfo{DlInfoSpeed: 12345, UpInfoSpeed: 67890}, nil
		},
		listFn: func(ctx context.Context, _ []string, _, _ string) ([]model.QBTorrent, error) {
			t.Errorf("GetTransferSummary must NEVER call ListTorrents")
			return nil, errors.New("unexpected ListTorrents")
		},
		catsFn: func(ctx context.Context) (map[string]qb.CategoryInfo, error) {
			t.Errorf("GetTransferSummary must NEVER call ListCategories")
			return nil, errors.New("unexpected ListCategories")
		},
	}

	mgr := NewManagerWithQB(cfgMgr, st, iqb)
	curTime := time.Date(2026, 11, 22, 12, 0, 0, 0, time.UTC)
	var timeMu sync.Mutex
	mgr.now = func() time.Time {
		timeMu.Lock()
		defer timeMu.Unlock()
		return curTime
	}

	// First call fetches GetVersion + GetTransferInfo (no ListTorrents / ListCategories).
	st1, err := mgr.GetTransferSummary(ctx)
	if err != nil {
		t.Fatalf("GetTransferSummary 1: %v", err)
	}
	if !st1.Connected || st1.Version != "v5.0.0" || st1.TransferInfo == nil || st1.TransferInfo.DlInfoSpeed != 12345 {
		t.Fatalf("unexpected GetTransferSummary 1: %+v", st1)
	}
	if iqb.verCalls.Load() != 1 || iqb.infoCalls.Load() != 1 || iqb.listCalls.Load() != 0 || iqb.catsCalls.Load() != 0 {
		t.Fatalf("unexpected call counts after call 1: ver=%d info=%d list=%d cats=%d",
			iqb.verCalls.Load(), iqb.infoCalls.Load(), iqb.listCalls.Load(), iqb.catsCalls.Load())
	}

	// Second call within 60s reuses cached version and calls ONLY GetTransferInfo.
	st2, err := mgr.GetTransferSummary(ctx)
	if err != nil || !st2.Connected || st2.Version != "v5.0.0" {
		t.Fatalf("GetTransferSummary 2: st=%+v err=%v", st2, err)
	}
	if iqb.verCalls.Load() != 1 || iqb.infoCalls.Load() != 2 {
		t.Fatalf("expected version cached (ver=1 info=2), got ver=%d info=%d", iqb.verCalls.Load(), iqb.infoCalls.Load())
	}

	// Advance clock past 60s -> refreshes GetVersion.
	timeMu.Lock()
	curTime = curTime.Add(61 * time.Second)
	timeMu.Unlock()
	if _, err := mgr.GetTransferSummary(ctx); err != nil {
		t.Fatalf("GetTransferSummary 3: %v", err)
	}
	if iqb.verCalls.Load() != 2 || iqb.infoCalls.Load() != 3 {
		t.Fatalf("expected version refreshed after TTL (ver=2 info=3), got ver=%d info=%d", iqb.verCalls.Load(), iqb.infoCalls.Load())
	}

	// GetTransferInfo failure clears cached version and reports Connected=false.
	boom := errors.New("qb offline")
	transferErr.Store(&boom)
	stErr, err := mgr.GetTransferSummary(ctx)
	if err == nil || stErr.Connected {
		t.Fatalf("expected error & Connected=false when offline, got st=%+v err=%v", stErr, err)
	}
	transferErr.Store(nil)
	if _, err := mgr.GetTransferSummary(ctx); err != nil {
		t.Fatalf("GetTransferSummary recovery: %v", err)
	}
	if iqb.verCalls.Load() != 3 {
		t.Fatalf("expected version re-fetched after error recovery (ver=3), got %d", iqb.verCalls.Load())
	}
}

func TestListTorrentsCachedSingleflightAndInvalidation(t *testing.T) {
	fqb := newFakeQBServer(t)
	cfgMgr, st, mgr := newTestEnv(t, fqb)
	ctx := context.Background()

	curTime := time.Date(2026, 11, 22, 12, 0, 0, 0, time.UTC)
	var timeMu sync.Mutex
	mgr.now = func() time.Time {
		timeMu.Lock()
		defer timeMu.Unlock()
		return curTime
	}

	fqb.torrents = []model.QBTorrent{
		{Hash: "snap_1", Name: "Movie.mkv", Category: "movies", State: "downloading", Progress: 0.5, Ratio: 2.0},
	}

	var listCalls atomic.Int32
	gate := make(chan struct{})
	firstEntered := make(chan struct{})
	var enterOnce sync.Once
	fqb.listHook = func(r *http.Request) {
		n := listCalls.Add(1)
		if n == 1 {
			enterOnce.Do(func() { close(firstEntered) })
			<-gate
		}
	}

	// 1. Concurrent GetStatus + 4 ListTorrentsSnapshot calls share ONE singleflight qB ListTorrents RPC.
	var wg sync.WaitGroup
	wg.Add(5)
	go func() {
		defer wg.Done()
		stRes, err := mgr.GetStatus(ctx)
		if err != nil || stRes.Counts.Total != 1 {
			t.Errorf("GetStatus coalesced failed: st=%+v err=%v", stRes, err)
		}
	}()
	for i := 0; i < 4; i++ {
		go func() {
			defer wg.Done()
			list, err := mgr.ListTorrentsSnapshot(ctx)
			if err != nil || len(list) != 1 {
				t.Errorf("ListTorrentsSnapshot coalesced failed: len=%d err=%v", len(list), err)
				return
			}
			// Mutate returned slice to confirm defensive cloning.
			list[0].Name = "mutated"
		}()
	}

	<-firstEntered
	joinDeadline := time.Now().Add(2 * time.Second)
	for {
		mgr.torCacheMu.Lock()
		w := 0
		if mgr.torFlight != nil {
			w = mgr.torFlight.waiters
		}
		mgr.torCacheMu.Unlock()
		if w >= 5 {
			break
		}
		if time.Now().After(joinDeadline) {
			t.Fatalf("timed out waiting for all 5 callers to join singleflight (got %d)", w)
		}
		time.Sleep(time.Millisecond)
	}
	close(gate)
	wg.Wait()

	if got := listCalls.Load(); got != 1 {
		t.Fatalf("expected simultaneous GetStatus + 4 ListTorrentsSnapshot to make 1 RPC, got %d", got)
	}

	// 2. Subsequent call within 2s hits cache and sees unmutated data.
	cached, err := mgr.ListTorrentsCached(ctx, 2*time.Second)
	if err != nil || len(cached) != 1 || cached[0].Name != "Movie.mkv" {
		t.Fatalf("expected unmutated cached snapshot, got %+v err=%v", cached, err)
	}
	if got := listCalls.Load(); got != 1 {
		t.Fatalf("expected cache hit with 1 total RPC, got %d", got)
	}

	// 3. TTL expiry (>2s) triggers fresh RPC.
	timeMu.Lock()
	curTime = curTime.Add(3 * time.Second)
	timeMu.Unlock()
	if _, err := mgr.ListTorrentsSnapshot(ctx); err != nil {
		t.Fatalf("expired snapshot: %v", err)
	}
	if got := listCalls.Load(); got != 2 {
		t.Fatalf("expected 2 RPCs after TTL expiry, got %d", got)
	}

	// 4. Explicit InvalidateTorrentCache forces fresh RPC within TTL.
	mgr.InvalidateTorrentCache()
	if _, err := mgr.ListTorrentsSnapshot(ctx); err != nil {
		t.Fatalf("post-invalidate snapshot: %v", err)
	}
	if got := listCalls.Load(); got != 3 {
		t.Fatalf("expected 3 RPCs after InvalidateTorrentCache, got %d", got)
	}

	// 5. Control mutation invalidates cache.
	if err := mgr.Control(ctx, "snap_1", "pause", false, false); err != nil {
		t.Fatalf("Control pause: %v", err)
	}
	if _, err := mgr.ListTorrentsSnapshot(ctx); err != nil {
		t.Fatalf("post-Control snapshot: %v", err)
	}
	if got := listCalls.Load(); got != 4 {
		t.Fatalf("expected 4 RPCs after Control invalidation, got %d", got)
	}

	// 6. SyncTorrents seeds snapshot cache (1 RPC in SyncTorrents + 0 RPC on next snapshot within 2s).
	if _, err := mgr.SyncTorrents(ctx); err != nil {
		t.Fatalf("SyncTorrents: %v", err)
	}
	if _, err := mgr.ListTorrentsSnapshot(ctx); err != nil {
		t.Fatalf("post-SyncTorrents snapshot: %v", err)
	}
	if got := listCalls.Load(); got != 5 {
		t.Fatalf("expected 5 RPCs after SyncTorrents seeded snapshot cache, got %d", got)
	}

	// 7. Submit invalidates cache.
	mgr.pollWait = 0
	if _, err := mgr.Submit(ctx, SubmitRequest{
		URL:       "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567",
		MediaType: model.MediaTypeMovie,
		Title:     "MagnetTest",
	}); err != nil {
		t.Fatalf("Submit: %v", err)
	}
	beforeSnap := listCalls.Load()
	if _, err := mgr.ListTorrentsSnapshot(ctx); err != nil {
		t.Fatalf("post-Submit snapshot: %v", err)
	}
	if got := listCalls.Load(); got != beforeSnap+1 {
		t.Fatalf("expected Submit to invalidate snapshot cache (before=%d after=%d)", beforeSnap, got)
	}

	// 8. RunAutoRemove invalidates cache when torrents are deleted.
	fqb.mu.Lock()
	fqb.torrents = []model.QBTorrent{
		{Hash: "ar_1", Name: "AutoRem", Category: "brush", Progress: 1.0, State: "stalledUP", Ratio: 3.0},
	}
	fqb.mu.Unlock()
	cfg := cfgMgr.Get()
	cfg.AutoRemove = config.AutoRemoveConfig{
		Enabled: true,
		Rules: []config.AutoRemoveRule{
			{Name: "brush-del", Enabled: true, Categories: []string{"brush"}, MinRatio: 1.0, OnlyCompleted: true},
		},
	}
	_ = cfgMgr.Update(cfg)
	// Warm cache before RunAutoRemove.
	if _, err := mgr.ListTorrentsSnapshot(ctx); err != nil {
		t.Fatalf("warm cache before RunAutoRemove: %v", err)
	}
	if res, err := mgr.RunAutoRemove(ctx); err != nil || res.Deleted != 1 {
		t.Fatalf("RunAutoRemove: res=%+v err=%v", res, err)
	}
	beforeARSnap := listCalls.Load()
	if list, err := mgr.ListTorrentsSnapshot(ctx); err != nil || len(list) != 0 {
		t.Fatalf("post-RunAutoRemove snapshot: len=%d err=%v", len(list), err)
	}
	if got := listCalls.Load(); got != beforeARSnap+1 {
		t.Fatalf("expected RunAutoRemove deletion to invalidate snapshot cache (before=%d after=%d)", beforeARSnap, got)
	}

	// 9. Singleflight waiter cancellation: canceling 1 of 2 waiters lets the healthy waiter succeed;
	// canceling the sole waiter cancels the underlying flight RPC.
	flightStarted := make(chan struct{})
	flightRelease := make(chan struct{})
	soleStarted := make(chan struct{})
	flightCanceled := make(chan struct{})
	var flightAttempt atomic.Int32
	mockSF := &instrumentedStatusQB{
		listFn: func(ctx context.Context, _ []string, _, _ string) ([]model.QBTorrent, error) {
			if flightAttempt.Add(1) == 1 {
				close(flightStarted)
				select {
				case <-flightRelease:
					return []model.QBTorrent{{Hash: "ok_1"}}, nil
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			close(soleStarted)
			<-ctx.Done()
			close(flightCanceled)
			return nil, ctx.Err()
		},
	}
	sfMgr := NewManagerWithQB(cfgMgr, st, mockSF)

	ctxCancel, cancel1 := context.WithCancel(ctx)
	errCh1 := make(chan error, 1)
	go func() {
		_, err := sfMgr.ListTorrentsSnapshot(ctxCancel)
		errCh1 <- err
	}()
	<-flightStarted

	errCh2 := make(chan error, 1)
	go func() {
		list, err := sfMgr.ListTorrentsSnapshot(ctx)
		if err == nil && len(list) != 1 {
			err = errors.New("expected 1 torrent")
		}
		errCh2 <- err
	}()
	// Wait until waiter #2 has joined the active flight before canceling waiter #1.
	deadline := time.Now().Add(2 * time.Second)
	for {
		sfMgr.torCacheMu.Lock()
		w := 0
		if sfMgr.torFlight != nil {
			w = sfMgr.torFlight.waiters
		}
		sfMgr.torCacheMu.Unlock()
		if w >= 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for second singleflight waiter to join")
		}
		time.Sleep(time.Millisecond)
	}
	cancel1()
	if err := <-errCh1; !errors.Is(err, context.Canceled) {
		t.Fatalf("expected canceled waiter to get context.Canceled, got %v", err)
	}
	close(flightRelease)
	if err := <-errCh2; err != nil {
		t.Fatalf("expected healthy waiter to succeed despite sibling cancel, got %v", err)
	}

	// Sole waiter cancellation cancels underlying RPC.
	sfMgr.InvalidateTorrentCache()
	soleCtx, soleCancel := context.WithCancel(ctx)
	soleErr := make(chan error, 1)
	go func() {
		_, err := sfMgr.ListTorrentsSnapshot(soleCtx)
		soleErr <- err
	}()
	<-soleStarted
	soleCancel()
	if err := <-soleErr; !errors.Is(err, context.Canceled) {
		t.Fatalf("expected sole waiter context.Canceled, got %v", err)
	}
	select {
	case <-flightCanceled:
	case <-time.After(2 * time.Second):
		t.Fatal("expected underlying singleflight RPC canceled when sole waiter canceled")
	}
}

func TestSyncTorrentsSeedsSnapshotCacheAndHostChangeInvalidates(t *testing.T) {
	fqb1 := newFakeQBServer(t)
	cfgMgr, _, mgr := newTestEnv(t, fqb1)
	ctx := context.Background()

	curTime := time.Date(2026, 11, 22, 12, 0, 0, 0, time.UTC)
	var timeMu sync.Mutex
	mgr.now = func() time.Time {
		timeMu.Lock()
		defer timeMu.Unlock()
		return curTime
	}

	fqb1.torrents = []model.QBTorrent{
		{Hash: "host1_a", Name: "Host1.Movie.mkv", Category: "movies", State: "downloading", Progress: 0.4},
	}
	var host1ListCalls atomic.Int32
	fqb1.listHook = func(r *http.Request) {
		host1ListCalls.Add(1)
	}

	// 1. SyncTorrents fetches once and seeds ListTorrentsSnapshot + GetStatus cache.
	syncRes, err := mgr.SyncTorrents(ctx)
	if err != nil || syncRes.Total != 1 {
		t.Fatalf("SyncTorrents: res=%+v err=%v", syncRes, err)
	}
	if got := host1ListCalls.Load(); got != 1 {
		t.Fatalf("expected 1 qB ListTorrents RPC during SyncTorrents, got %d", got)
	}

	snap, err := mgr.ListTorrentsSnapshot(ctx)
	if err != nil || len(snap) != 1 || snap[0].Hash != "host1_a" {
		t.Fatalf("ListTorrentsSnapshot after SyncTorrents: snap=%+v err=%v", snap, err)
	}
	snap[0].Name = "mutated-by-caller"

	status, err := mgr.GetStatus(ctx)
	if err != nil || status.Counts.Total != 1 {
		t.Fatalf("GetStatus after SyncTorrents: st=%+v err=%v", status, err)
	}
	if got := host1ListCalls.Load(); got != 1 {
		t.Fatalf("expected zero redundant ListTorrents RPCs within 2s after SyncTorrents, got %d", got)
	}

	// Verify defensive clone protected the seeded snapshot.
	snap2, err := mgr.ListTorrentsSnapshot(ctx)
	if err != nil || len(snap2) != 1 || snap2[0].Name != "Host1.Movie.mkv" {
		t.Fatalf("expected unmutated seeded snapshot, got %+v err=%v", snap2, err)
	}

	// 2. Host change in config invalidates torrent snapshot cache immediately (without explicit InvalidateTorrentCache).
	fqb2 := newFakeQBServer(t)
	fqb2.torrents = []model.QBTorrent{
		{Hash: "host2_b", Name: "Host2.Series.mkv", Category: "tv", State: "uploading", Progress: 1.0},
		{Hash: "host2_c", Name: "Host2.Anime.mkv", Category: "anime", State: "stalledUP", Progress: 1.0},
	}
	var host2ListCalls atomic.Int32
	fqb2.listHook = func(r *http.Request) {
		host2ListCalls.Add(1)
	}

	cfg := cfgMgr.Get()
	cfg.QBittorrent.Host = fqb2.server.URL + "/" // trailing slash exercises host normalization
	if err := cfgMgr.Update(cfg); err != nil {
		t.Fatalf("Update host to fqb2: %v", err)
	}

	// Still within 2s of fqb1's SyncTorrents, but host changed -> must query fqb2 and return host2 torrents!
	snapHost2, err := mgr.ListTorrentsSnapshot(ctx)
	if err != nil || len(snapHost2) != 2 || snapHost2[0].Hash != "host2_b" {
		t.Fatalf("expected host2 torrents after host change, got %+v err=%v", snapHost2, err)
	}
	if got := host2ListCalls.Load(); got != 1 {
		t.Fatalf("expected 1 ListTorrents RPC to fqb2 after host change, got %d", got)
	}

	// Subsequent snapshot on same normalized host (with/without trailing slash) hits cache.
	cfg = cfgMgr.Get()
	cfg.QBittorrent.Host = fqb2.server.URL
	if err := cfgMgr.Update(cfg); err != nil {
		t.Fatalf("Update normalized host: %v", err)
	}
	if snapHost2Cached, err := mgr.ListTorrentsSnapshot(ctx); err != nil || len(snapHost2Cached) != 2 {
		t.Fatalf("expected normalized host cache hit, got %+v err=%v", snapHost2Cached, err)
	}
	if got := host2ListCalls.Load(); got != 1 {
		t.Fatalf("expected normalized host to reuse fqb2 cache (calls=1), got %d", got)
	}
}

func TestExtractInfoHashV1V2HybridAndBtmhFirstMagnet(t *testing.T) {
	// 1. BT v1 .torrent (has "pieces") -> SHA-1 of info dict.
	v1Info := "d6:lengthi1024e4:name8:v1.movie12:piece lengthi16384e6:pieces20:01234567890123456789e"
	v1Data := []byte("d8:announce15:http://pt.local4:info" + v1Info + "e")
	wantV1Sum := sha1.Sum([]byte(v1Info))
	wantV1 := hex.EncodeToString(wantV1Sum[:])
	if got := extractTorrentInfoHash(v1Data); got != wantV1 {
		t.Fatalf("v1 torrent hash = %q, want %q", got, wantV1)
	}

	// 2. BT v2-only .torrent (BEP 52: "meta version": 2, NO top-level "pieces", even with nested "pieces" inside "file tree").
	v2Info := "d9:file treed6:piecesd0:d6:lengthi1024e11:pieces root32:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaeee12:meta versioni2e4:name8:v2.movie12:piece lengthi16384ee"
	v2Data := []byte("d8:announce15:http://pt.local4:info" + v2Info + "e")
	wantV2Sum := sha256.Sum256([]byte(v2Info))
	wantV2 := hex.EncodeToString(wantV2Sum[:20])
	if got := extractTorrentInfoHash(v2Data); got != wantV2 {
		t.Fatalf("v2-only torrent hash = %q, want %q", got, wantV2)
	}

	// 3. BT v1+v2 hybrid .torrent (has BOTH "pieces" AND "meta version": 2) -> SHA-1 matching qBittorrent torrent.hash.
	hybridInfo := "d9:file treed4:demo0:e6:lengthi1024e12:meta versioni2e4:name12:hybrid.movie12:piece lengthi16384e6:pieces20:01234567890123456789e"
	hybridData := []byte("d8:announce15:http://pt.local4:info" + hybridInfo + "e")
	wantHybridSum := sha1.Sum([]byte(hybridInfo))
	wantHybrid := hex.EncodeToString(wantHybridSum[:])
	if got := extractTorrentInfoHash(hybridData); got != wantHybrid {
		t.Fatalf("hybrid torrent hash = %q, want %q", got, wantHybrid)
	}

	// 4. Unknown / incomplete info dict (no "pieces" and no "meta version": 2) -> "" (safe fallback).
	unknownData := []byte("d8:announce15:http://pt.local4:infod6:lengthi1024e4:name7:unknown12:meta versioni1eee")
	if got := extractTorrentInfoHash(unknownData); got != "" {
		t.Fatalf("unknown torrent hash = %q, want empty fallback", got)
	}
	nonDictInfo := []byte("d4:info4:spame")
	if got := extractTorrentInfoHash(nonDictInfo); got != "" {
		t.Fatalf("non-dict info hash = %q, want empty", got)
	}

	// 5. Magnet URI: btmh-first hybrid MUST prefer urn:btih over urn:btmh:1220.
	v2Full64 := "abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789"
	v1Hex40 := "11223344556677889900aabbccddeeff11223344"

	btmhFirstHybrid := "magnet:?xt=urn:btmh:1220" + strings.ToUpper(v2Full64) + "&xt=urn:btih:" + strings.ToUpper(v1Hex40) + "&dn=Hybrid"
	if got := extractMagnetInfoHash(btmhFirstHybrid); got != v1Hex40 {
		t.Fatalf("btmh-first hybrid magnet = %q, want btih %q", got, v1Hex40)
	}

	// btmh-first hybrid with base32 btih (32 'A's = 20 zero bytes) still prefers btih.
	btmhFirstBase32 := "magnet:?xt=urn:btmh:1220" + v2Full64 + "&xt=urn:btih:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
	if got := extractMagnetInfoHash(btmhFirstBase32); got != strings.Repeat("00", 20) {
		t.Fatalf("btmh-first base32 hybrid magnet = %q, want 40 zeros", got)
	}

	// v2-only magnet (no valid urn:btih) returns first 40 lowercase hex chars of urn:btmh:1220.
	v2OnlyMagnet := "magnet:?xt=urn:btmh:1220" + strings.ToUpper(v2Full64) + "&dn=V2Only"
	if got := extractMagnetInfoHash(v2OnlyMagnet); got != v2Full64[:40] {
		t.Fatalf("v2-only magnet = %q, want %q", got, v2Full64[:40])
	}

	// v2 magnet with malformed btih falls back cleanly to btmh[:40].
	v2BadBtih := "magnet:?xt=urn:btmh:1220" + v2Full64 + "&xt=urn:btih:not-a-valid-hash"
	if got := extractMagnetInfoHash(v2BadBtih); got != v2Full64[:40] {
		t.Fatalf("v2 with bad btih = %q, want %q", got, v2Full64[:40])
	}
}

func TestSubmitClaimsExistingBrushTorrent(t *testing.T) {
	fqb := newFakeQBServer(t)
	cfgMgr, st, mgr := newTestEnv(t, fqb)
	ctx := context.Background()

	cfg := cfgMgr.Get()
	cfg.Brush.DefaultTag = "PT馒头"
	cfg.QBittorrent.DownloadPlan.Brush.Tags = "PT馒头"
	cfg.QBittorrent.DownloadPlan.Anime.Tags = "VELABOX,ANIME"
	cfg.QBittorrent.DownloadPlan.Anime.Category = "动漫"
	cfg.QBittorrent.DownloadPlan.Anime.SavePath = "/download/Nastools"
	if err := cfgMgr.Update(cfg); err != nil {
		t.Fatalf("update cfg: %v", err)
	}

	// Build a valid bencode v1 .torrent whose SHA-1 hash matches an already-downloaded brush torrent.
	torrentName := "[诛仙].Jade.Dynasty.S04E17.2026.2160p.WEB-DL.H265.mkv"
	infoDict := fmt.Sprintf("d6:lengthi635072768e4:name%d:%s6:pieces20:01234567890123456789e", len(torrentName), torrentName)
	torrentBytes := []byte("d8:announce15:http://pt.local4:info" + infoDict + "e")
	wantSum := sha1.Sum([]byte(infoDict))
	wantHash := hex.EncodeToString(wantSum[:])

	// Simulate qBittorrent v5.1.4 rejecting duplicate /torrents/add with "Fails.".
	fqb.addFails = true
	fqb.torrents = []model.QBTorrent{{
		Hash:        wantHash,
		Name:        "[诛仙].Jade.Dynasty.S04.2026.2160p.WEB-DL.H265.AAC-CMCTV",
		Category:    "",
		Tags:        "nt_brush_1_90, PT馒头",
		SavePath:    "/download/MT/PT刷流",
		ContentPath: "/download/MT/PT刷流/[诛仙].Jade.Dynasty.S04.2026.2160p.WEB-DL.H265.AAC-CMCTV/[诛仙].Jade.Dynasty.S04E17.2026.2160p.WEB-DL.H265.AAC-CMCTV.mkv",
		Size:        635072768,
		Progress:    1.0,
		State:       "stalledUP",
	}}
	fqb.torrentFiles[wantHash] = []model.QBTorrentFile{{
		Index:    0,
		Name:     "[诛仙].Jade.Dynasty.S04.2026.2160p.WEB-DL.H265.AAC-CMCTV/[诛仙].Jade.Dynasty.S04E17.2026.2160p.WEB-DL.H265.AAC-CMCTV.mkv",
		Size:     635072768,
		Progress: 1.0,
		Priority: 1,
	}}

	// Seed SQLite with the pre-existing brush download task.
	if _, err := mgr.SyncTorrents(ctx); err != nil {
		t.Fatalf("initial SyncTorrents: %v", err)
	}
	pre, err := st.GetDownloadTaskByHash(wantHash)
	if err != nil || pre.Source != "brush" || pre.Protected {
		t.Fatalf("expected initial brush unprotected task, got %+v err=%v", pre, err)
	}

	// Submit via subscription -> qB v5 returns "Fails.", Manager recovers & claims existing brush torrent!
	task, err := mgr.Submit(ctx, SubmitRequest{
		Filename:    "Jade.Dynasty.S04E17.torrent",
		TorrentData: torrentBytes,
		Source:      "subscribe",
		MediaType:   model.MediaTypeAnime,
		Title:       "诛仙",
		Year:        "2022",
		TMDBID:      "206484",
		Season:      4,
		Episodes:    "S04E17",
	})
	if err != nil {
		t.Fatalf("Submit claiming existing brush torrent failed: %v", err)
	}
	if fqb.addCalls != 1 {
		t.Fatalf("expected single /torrents/add attempt before claim fallback, got addCalls=%d", fqb.addCalls)
	}
	if task.Hash != wantHash || task.Source != "subscribe" || !task.Protected || task.Progress != 1.0 {
		t.Fatalf("unexpected claimed task: %+v", task)
	}
	if task.SavePath != "/download/MT/PT刷流" {
		t.Fatalf("expected original SavePath preserved for seeding, got %q", task.SavePath)
	}
	if !hasTag(task.Tags, "VELABOX") || !hasTag(task.Tags, "ANIME") {
		t.Fatalf("expected subscription tags added, got %q", task.Tags)
	}

	// Verify DB upgraded and visible to organizer.
	persisted, err := st.GetDownloadTaskByHash(wantHash)
	if err != nil || persisted.Source != "subscribe" || !persisted.Protected || persisted.Organized {
		t.Fatalf("unexpected persisted claimed task: %+v err=%v", persisted, err)
	}
	unorg, err := st.ListUnorganizedCompletedDownloads()
	if err != nil || len(unorg) != 1 || unorg[0].Hash != wantHash {
		t.Fatalf("expected claimed task in ListUnorganizedCompletedDownloads, got %+v err=%v", unorg, err)
	}

	// Subsequent SyncTorrents must NOT downgrade source back to brush despite lingering PT馒头 tag.
	if _, err := mgr.SyncTorrents(ctx); err != nil {
		t.Fatalf("post-claim SyncTorrents: %v", err)
	}
	afterSync, _ := st.GetDownloadTaskByHash(wantHash)
	if afterSync == nil || afterSync.Source != "subscribe" || !afterSync.Protected || afterSync.Title != "诛仙" {
		t.Fatalf("post-claim SyncTorrents downgraded task: %+v", afterSync)
	}

	// Test race-condition fallback: pre-check misses, /add returns "Fails." while torrent appears right before /add.
	raceInfo := "d6:lengthi2048e4:name12:Race.Ep1.mkv6:pieces20:11111111112222222222e"
	raceBytes := []byte("d8:announce15:http://pt.local4:info" + raceInfo + "e")
	raceSum := sha1.Sum([]byte(raceInfo))
	raceHash := hex.EncodeToString(raceSum[:])
	fqb.addBehavior = func(r *http.Request) {
		fqb.torrents = append(fqb.torrents, model.QBTorrent{
			Hash:        raceHash,
			Name:        "Race.Ep1.mkv",
			Tags:        "PT馒头",
			SavePath:    "/download/MT/PT刷流",
			ContentPath: "/download/MT/PT刷流/Race.Ep1.mkv",
			Size:        2048,
			Progress:    1.0,
			State:       "stalledUP",
		})
	}
	raceTask, err := mgr.Submit(ctx, SubmitRequest{
		Filename:    "race.torrent",
		TorrentData: raceBytes,
		Source:      "subscribe",
		MediaType:   model.MediaTypeTV,
		Title:       "RaceShow",
		Season:      1,
		Episodes:    "S01E01",
	})
	if err != nil {
		t.Fatalf("race-condition fallback claim failed: %v", err)
	}
	if raceTask.Hash != raceHash || raceTask.Source != "subscribe" || !raceTask.Protected {
		t.Fatalf("unexpected race claimed task: %+v", raceTask)
	}

	// Test claiming a fraction-downloaded brush torrent (priority=0 skipped files must be restored and resumed).
	fracInfo := "d6:lengthi4096e4:name13:Frac.Pack.mkv6:pieces20:33333333334444444444e"
	fracBytes := []byte("d8:announce15:http://pt.local4:info" + fracInfo + "e")
	fracSum := sha1.Sum([]byte(fracInfo))
	fracHash := hex.EncodeToString(fracSum[:])
	fqb.addBehavior = nil
	fqb.torrents = append(fqb.torrents, model.QBTorrent{
		Hash:     fracHash,
		Name:     "Frac.Pack",
		Tags:     "PT馒头",
		SavePath: "/download/MT/PT刷流",
		Size:     4096,
		Progress: 1.0, // qB reports 1.0 when non-skipped subset completes
		State:    "pausedUP",
	})
	fqb.torrentFiles[fracHash] = []model.QBTorrentFile{
		{Index: 0, Name: "Frac.Pack/E01.mkv", Size: 2048, Progress: 1.0, Priority: 1},
		{Index: 1, Name: "Frac.Pack/E02.mkv", Size: 2048, Progress: 0.0, Priority: 0},
	}
	fracTask, err := mgr.Submit(ctx, SubmitRequest{
		Filename:    "frac.torrent",
		TorrentData: fracBytes,
		Source:      "subscribe",
		MediaType:   model.MediaTypeTV,
		Title:       "FracShow",
		Season:      1,
		Episodes:    "S01 全季",
	})
	if err != nil {
		t.Fatalf("fraction claim failed: %v", err)
	}
	if len(fqb.filePrioCalls) != 1 || fqb.filePrioCalls[0] != fracHash+":1:1" {
		t.Fatalf("expected skipped file restored to priority 1, got %+v", fqb.filePrioCalls)
	}
	if len(fqb.resumed) == 0 || fqb.resumed[len(fqb.resumed)-1] != fracHash {
		t.Fatalf("expected fraction torrent resumed, got resumed=%+v", fqb.resumed)
	}
	if fracTask.Progress >= 0.9999 {
		t.Fatalf("expected incomplete recalculated progress after restoring skipped file, got %v", fracTask.Progress)
	}
}

type mockDownloadSpaceGuard struct {
	mu      sync.Mutex
	openFor map[string]bool
	checked []string
}

func (g *mockDownloadSpaceGuard) IsMountCircuitOpen(path string) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.checked = append(g.checked, path)
	return g.openFor[path]
}

func TestSubmitBlockedBySpaceGuardCircuitOpen(t *testing.T) {
	fqb := newFakeQBServer(t)
	cfgMgr, _, mgr := newTestEnv(t, fqb)
	ctx := context.Background()

	if _, err := cfgMgr.Modify(func(c *config.Config) error {
		c.QBittorrent.PathMappings = []config.PathMapping{
			{SavePath: "/downloads", ContainerPath: "/mnt/nas/downloads"},
		}
		return nil
	}); err != nil {
		t.Fatalf("modify config: %v", err)
	}

	sg := &mockDownloadSpaceGuard{
		openFor: map[string]bool{
			"/mnt/nas/downloads/brush":  true,
			"/mnt/nas/downloads/movies": true,
			"/raw/full":                 true,
		},
	}
	mgr.SetSpaceGuard(sg)

	// 1. Brush URL submission targeting circuit-open mapped mount is blocked before hitting qB.
	_, err := mgr.Submit(ctx, SubmitRequest{
		URL:     "magnet:?xt=urn:btih:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		Title:   "BrushHot",
		IsBrush: true,
	})
	if !errors.Is(err, ErrSpaceGuardCircuitOpen) {
		t.Fatalf("expected ErrSpaceGuardCircuitOpen for brush URL, got %v", err)
	}
	if !strings.Contains(err.Error(), "/mnt/nas/downloads/brush") {
		t.Fatalf("expected mapped host path in error, got %v", err)
	}

	// 2. Non-brush torrent bytes submission targeting circuit-open mapped mount is also blocked.
	_, err = mgr.Submit(ctx, SubmitRequest{
		Filename:    "movie.torrent",
		TorrentData: []byte("d8:announce10:http://pt/e"),
		MediaType:   model.MediaTypeMovie,
		Title:       "MovieHot",
	})
	if !errors.Is(err, ErrSpaceGuardCircuitOpen) {
		t.Fatalf("expected ErrSpaceGuardCircuitOpen for movie torrent bytes, got %v", err)
	}
	if !strings.Contains(err.Error(), "/mnt/nas/downloads/movies") {
		t.Fatalf("expected mapped movies path in error, got %v", err)
	}

	// 3. Unmapped OverrideSavePath falls back to raw path and blocks when circuit is open.
	_, err = mgr.Submit(ctx, SubmitRequest{
		URL:              "magnet:?xt=urn:btih:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
		Title:            "RawFull",
		OverrideSavePath: "/raw/full",
	})
	if !errors.Is(err, ErrSpaceGuardCircuitOpen) {
		t.Fatalf("expected ErrSpaceGuardCircuitOpen for unmapped override path, got %v", err)
	}

	fqb.mu.Lock()
	blockedCalls := fqb.addCalls
	fqb.mu.Unlock()
	if blockedCalls != 0 {
		t.Fatalf("expected 0 qB add calls while circuit open, got %d", blockedCalls)
	}

	// 4. Submission targeting a healthy mount (/downloads/tv -> /mnt/nas/downloads/tv) succeeds.
	task, err := mgr.Submit(ctx, SubmitRequest{
		URL:       "magnet:?xt=urn:btih:cccccccccccccccccccccccccccccccccccccccc",
		MediaType: model.MediaTypeTV,
		Title:     "HealthyShow",
	})
	if err != nil {
		t.Fatalf("expected healthy mount submission to succeed, got %v", err)
	}
	if task == nil || task.SavePath != "/downloads/tv" {
		t.Fatalf("unexpected healthy task: %+v", task)
	}
}

func TestRunAutoRemoveDisabledFlagAndMessage(t *testing.T) {
	fqb := newFakeQBServer(t)
	cfgMgr, _, mgr := newTestEnv(t, fqb)
	ctx := context.Background()

	wantMsg := "自动删种未启用或未配置规则，请前往「系统配置 → 刷流与删种」开启"

	// 1. Default config has AutoRemove.Enabled == false.
	res1, err := mgr.RunAutoRemove(ctx)
	if err != nil {
		t.Fatalf("RunAutoRemove disabled: %v", err)
	}
	if !res1.Disabled || res1.Message != wantMsg {
		t.Fatalf("expected Disabled=true with guidance message, got %+v", res1)
	}

	// 2. Enabled=true but empty Rules -> still Disabled=true with message.
	if _, err := cfgMgr.Modify(func(c *config.Config) error {
		c.AutoRemove.Enabled = true
		c.AutoRemove.Rules = nil
		return nil
	}); err != nil {
		t.Fatalf("modify config: %v", err)
	}
	res2, err := mgr.RunAutoRemove(ctx)
	if err != nil {
		t.Fatalf("RunAutoRemove empty rules: %v", err)
	}
	if !res2.Disabled || res2.Message != wantMsg {
		t.Fatalf("expected Disabled=true for empty rules, got %+v", res2)
	}

	// 3. Enabled=true with only disabled rule -> Disabled=true with message.
	if _, err := cfgMgr.Modify(func(c *config.Config) error {
		c.AutoRemove.Enabled = true
		c.AutoRemove.Rules = []config.AutoRemoveRule{
			{Name: "off-rule", Enabled: false, MinRatio: 1.0},
		}
		return nil
	}); err != nil {
		t.Fatalf("modify config: %v", err)
	}
	res3, err := mgr.RunAutoRemove(ctx)
	if err != nil {
		t.Fatalf("RunAutoRemove all-off rules: %v", err)
	}
	if !res3.Disabled || res3.Message != wantMsg {
		t.Fatalf("expected Disabled=true when all rules disabled, got %+v", res3)
	}

	// 4. Enabled=true with active rule -> Disabled=false and empty Message.
	if _, err := cfgMgr.Modify(func(c *config.Config) error {
		c.AutoRemove.Rules = []config.AutoRemoveRule{
			{Name: "active-rule", Enabled: true, MinRatio: 2.0},
		}
		return nil
	}); err != nil {
		t.Fatalf("modify config: %v", err)
	}
	res4, err := mgr.RunAutoRemove(ctx)
	if err != nil {
		t.Fatalf("RunAutoRemove active rule: %v", err)
	}
	if res4.Disabled || res4.Message != "" {
		t.Fatalf("expected Disabled=false and empty Message when active rule exists, got %+v", res4)
	}
}

func TestListTorrentsSWRAndGetStatusCachedVersionAndCategories(t *testing.T) {
	tmp := t.TempDir()
	cfgMgr, err := config.NewManager(filepath.Join(tmp, "config.yaml"))
	if err != nil {
		t.Fatalf("config manager: %v", err)
	}
	st, err := store.Open(filepath.Join(tmp, "velabox.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer func() { _ = st.Close() }()

	var listVer atomic.Int32
	bgStarted := make(chan struct{})
	bgRelease := make(chan struct{})
	var bgOnce sync.Once

	iqb := &instrumentedStatusQB{
		infoFn: func(ctx context.Context) (*qb.TransferInfo, error) {
			return &qb.TransferInfo{DlInfoSpeed: 100, UpInfoSpeed: 200}, nil
		},
		listFn: func(ctx context.Context, _ []string, _, _ string) ([]model.QBTorrent, error) {
			n := listVer.Add(1)
			if n == 2 {
				bgOnce.Do(func() { close(bgStarted) })
				<-bgRelease
			}
			return []model.QBTorrent{{Hash: fmt.Sprintf("h-%d", n), Name: "T", State: "uploading"}}, nil
		},
		catsFn: func(ctx context.Context) (map[string]qb.CategoryInfo, error) {
			return map[string]qb.CategoryInfo{"movies": {Name: "movies", SavePath: "/dl/movies"}}, nil
		},
	}

	mgr := NewManagerWithQB(cfgMgr, st, iqb)
	curTime := time.Date(2026, 12, 5, 19, 0, 0, 0, time.UTC)
	var timeMu sync.Mutex
	mgr.now = func() time.Time {
		timeMu.Lock()
		defer timeMu.Unlock()
		return curTime
	}

	ctx := context.Background()

	// 1. GetStatus primes version, categories, and torrent snapshot caches.
	s1, err := mgr.GetStatus(ctx)
	if err != nil || !s1.Connected || s1.Version != "v5.0.0" || len(s1.Categories) != 1 {
		t.Fatalf("GetStatus #1: st=%+v err=%v", s1, err)
	}
	if iqb.verCalls.Load() != 1 || iqb.catsCalls.Load() != 1 || iqb.listCalls.Load() != 1 {
		t.Fatalf("after GetStatus #1 expected ver=1 cats=1 list=1, got ver=%d cats=%d list=%d",
			iqb.verCalls.Load(), iqb.catsCalls.Load(), iqb.listCalls.Load())
	}

	// 2. Second GetStatus within 60s reuses cached version and categories (ver=1, cats=1).
	s2, err := mgr.GetStatus(ctx)
	if err != nil || !s2.Connected || s2.Version != "v5.0.0" || len(s2.Categories) != 1 {
		t.Fatalf("GetStatus #2: st=%+v err=%v", s2, err)
	}
	if iqb.verCalls.Load() != 1 || iqb.catsCalls.Load() != 1 {
		t.Fatalf("expected version and categories reused on GetStatus #2, got ver=%d cats=%d",
			iqb.verCalls.Load(), iqb.catsCalls.Load())
	}

	// 3. ListTorrentsSWR fresh hit (<3s) makes zero extra RPCs.
	swrFresh, err := mgr.ListTorrentsSWR(ctx, 3*time.Second, 30*time.Second)
	if err != nil || len(swrFresh) != 1 || swrFresh[0].Hash != "h-1" || iqb.listCalls.Load() != 1 {
		t.Fatalf("SWR fresh hit: list=%+v err=%v calls=%d", swrFresh, err, iqb.listCalls.Load())
	}

	// 4. Advance into stale window (5s): returns h-1 immediately without blocking, refreshes to h-2 in background.
	timeMu.Lock()
	curTime = curTime.Add(5 * time.Second)
	timeMu.Unlock()

	start := time.Now()
	swrStale, err := mgr.ListTorrentsSWR(ctx, 3*time.Second, 30*time.Second)
	if err != nil || len(swrStale) != 1 || swrStale[0].Hash != "h-1" {
		t.Fatalf("SWR stale hit should return h-1 immediately: list=%+v err=%v", swrStale, err)
	}
	if time.Since(start) > 100*time.Millisecond {
		t.Fatalf("SWR stale hit blocked unexpectedly for %v", time.Since(start))
	}
	<-bgStarted
	close(bgRelease)

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		got, gErr := mgr.ListTorrentsSWR(ctx, 3*time.Second, 30*time.Second)
		if gErr == nil && len(got) == 1 && got[0].Hash == "h-2" {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if got, _ := mgr.ListTorrentsSWR(ctx, 3*time.Second, 30*time.Second); len(got) != 1 || got[0].Hash != "h-2" {
		t.Fatalf("expected background refresh to populate h-2, got %+v", got)
	}

	// 5. InvalidateTorrentCache clears both torrent snapshot and categories cache.
	mgr.InvalidateTorrentCache()
	if _, err := mgr.GetStatus(ctx); err != nil {
		t.Fatalf("GetStatus after invalidate: %v", err)
	}
	if iqb.catsCalls.Load() != 2 || iqb.listCalls.Load() != 3 {
		t.Fatalf("expected categories and torrent cache refreshed after invalidate, got cats=%d list=%d",
			iqb.catsCalls.Load(), iqb.listCalls.Load())
	}
}

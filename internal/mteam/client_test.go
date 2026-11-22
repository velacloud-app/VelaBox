package mteam

import (
	"context"
	"encoding/json"
	"errors"
	"io"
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
)

func newTestConfigManager(t *testing.T, domain, apiKey string) *config.Manager {
	t.Helper()
	cfgPath := filepath.Join(t.TempDir(), "config.yaml")
	mgr, err := config.NewManager(cfgPath)
	if err != nil {
		t.Fatalf("new config manager: %v", err)
	}
	cfg := mgr.Get()
	cfg.MTeam.Domain = domain
	cfg.MTeam.APIKey = apiKey
	cfg.MTeam.UserAgent = "velabox-test/1.0"
	cfg.MTeam.MaxRetries = 3
	cfg.MTeam.TimeoutSeconds = 5
	if err := mgr.Update(cfg); err != nil {
		t.Fatalf("update config: %v", err)
	}
	return mgr
}

func TestAPIBaseURL(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{"https://kp.m-team.cc", "https://api.m-team.cc"},
		{"https://kp.m-team.cc/", "https://api.m-team.cc"},
		{"https://api.m-team.cc", "https://api.m-team.cc"},
		{"https://rss.m-team.cc/api/rss/dl?id=1", "https://api.m-team.cc"},
		{"https://xp.m-team.io/detail/12345", "https://api.m-team.io"},
		{"kp.m-team.cc", "https://api.m-team.cc"},
		{"http://127.0.0.1:54321", "http://127.0.0.1:54321"},
		{"http://127.0.0.1:54321/", "http://127.0.0.1:54321"},
		{"http://localhost:9000/mock", "http://localhost:9000/mock"},
		{"https://m-team.cc", "https://api.m-team.cc"},
		{"https://m-team-proxy.myhome.net", "https://m-team-proxy.myhome.net"},
		{"https://m-team.evil.com", "https://m-team.evil.com"},
		{"https://proxy-m-team.cc", "https://proxy-m-team.cc"},
		{"", "https://api.m-team.cc"},
	}
	for _, tc := range cases {
		if got := APIBaseURL(tc.in); got != tc.want {
			t.Errorf("APIBaseURL(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestExtractTorrentID(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{"123456", "123456"},
		{"https://kp.m-team.cc/detail/987654", "987654"},
		{"https://kp.m-team.cc/detail/987654/", "987654"},
		{"https://api.m-team.cc/api/rss/dl?id=55555&sign=xyz", "55555"},
		{"detail/777", "777"},
		{"", ""},
	}
	for _, tc := range cases {
		if got := ExtractTorrentID(tc.in); got != tc.want {
			t.Errorf("ExtractTorrentID(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestParseDiscount(t *testing.T) {
	cases := []struct {
		code       string
		up, down   float64
		free, dbl  bool
	}{
		{"FREE", 1.0, 0.0, true, false},
		{"_2X_FREE", 2.0, 0.0, true, true},
		{"PERCENT_50", 1.0, 0.5, false, false},
		{"PERCENT_70", 1.0, 0.7, false, false},
		{"_2X", 2.0, 1.0, false, false},
		{"_2X_PERCENT_50", 2.0, 0.5, false, false},
		{"NORMAL", 1.0, 1.0, false, false},
		{"UNKNOWN", 1.0, 1.0, false, false},
	}
	for _, tc := range cases {
		up, down, free, dbl := ParseDiscount(tc.code)
		if up != tc.up || down != tc.down || free != tc.free || dbl != tc.dbl {
			t.Errorf("ParseDiscount(%q) = (%.1f, %.1f, %v, %v), want (%.1f, %.1f, %v, %v)",
				tc.code, up, down, free, dbl, tc.up, tc.down, tc.free, tc.dbl)
		}
	}
}

func TestTestConnection(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/api/member/profile" {
			t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if got := r.Header.Get("x-api-key"); got != "secret-key" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if got := r.Header.Get("User-Agent"); got != "velabox-test/1.0" {
			t.Errorf("unexpected User-Agent: %q", got)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"code":"0","message":"SUCCESS","data":{"id":"1","username":"tester"}}`))
	}))
	defer srv.Close()

	mgr := newTestConfigManager(t, srv.URL, "secret-key")
	client := NewClient(mgr, WithHTTPClient(srv.Client()), WithRetryBaseDelay(time.Millisecond))

	ok, msg, err := client.TestConnection(context.Background())
	if err != nil || !ok {
		t.Fatalf("expected ok=true, err=nil; got ok=%v msg=%q err=%v", ok, msg, err)
	}
	if !strings.Contains(msg, "tester") {
		t.Errorf("expected username in msg, got %q", msg)
	}

	// Wrong key -> HTTP 401
	cfg := mgr.Get()
	cfg.MTeam.APIKey = "bad-key"
	_ = mgr.Update(cfg)
	ok, msg, err = client.TestConnection(context.Background())
	if err != nil || ok || !strings.Contains(msg, "401") {
		t.Fatalf("expected 401 failure, got ok=%v msg=%q err=%v", ok, msg, err)
	}
}

func TestRetryBackoffOn429And5xxAndNoRetryOn4xx(t *testing.T) {
	var attempts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := attempts.Add(1)
		switch r.URL.Path {
		case "/api/member/profile":
			if n == 1 {
				w.WriteHeader(http.StatusTooManyRequests)
				return
			}
			if n == 2 {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"code":"0","message":"SUCCESS","data":{"username":"recovered"}}`))
		case "/api/torrent/detail":
			w.WriteHeader(http.StatusForbidden)
		}
	}))
	defer srv.Close()

	mgr := newTestConfigManager(t, srv.URL, "key")
	client := NewClient(mgr, WithHTTPClient(srv.Client()), WithRetryBaseDelay(time.Millisecond))

	ok, msg, err := client.TestConnection(context.Background())
	if err != nil || !ok {
		t.Fatalf("expected retry success on 3rd attempt, got ok=%v msg=%q err=%v", ok, msg, err)
	}
	if attempts.Load() != 3 {
		t.Fatalf("expected 3 attempts, got %d", attempts.Load())
	}

	// 403 should NOT retry
	attempts.Store(0)
	_, err = client.GetDetail(context.Background(), "12345")
	if err == nil {
		t.Fatalf("expected error on 403")
	}
	if attempts.Load() != 1 {
		t.Fatalf("expected 1 attempt on 403 (no retry), got %d", attempts.Load())
	}
}

type flakyRoundTripper struct {
	failCount int32
	attempts  atomic.Int32
	next      http.RoundTripper
}

func (f *flakyRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	n := f.attempts.Add(1)
	if n <= f.failCount {
		return nil, errors.New("simulated network reset")
	}
	return f.next.RoundTrip(req)
}

func TestRetryOnNetworkError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"code":"0","message":"SUCCESS","data":{"username":"net-ok"}}`))
	}))
	defer srv.Close()

	rt := &flakyRoundTripper{failCount: 2, next: srv.Client().Transport}
	hc := &http.Client{Transport: rt}
	mgr := newTestConfigManager(t, srv.URL, "key")
	client := NewClient(mgr, WithHTTPClient(hc), WithRetryBaseDelay(time.Millisecond))

	ok, _, err := client.TestConnection(context.Background())
	if err != nil || !ok {
		t.Fatalf("expected recovery after 2 network errors, got ok=%v err=%v", ok, err)
	}
	if rt.attempts.Load() != 3 {
		t.Fatalf("expected 3 total attempts, got %d", rt.attempts.Load())
	}
}

func TestSearchAndGetDetail(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/torrent/search":
			bodyBytes, _ := io.ReadAll(r.Body)
			var reqPayload map[string]any
			if err := json.Unmarshal(bodyBytes, &reqPayload); err != nil {
				t.Fatalf("invalid search payload: %v", err)
			}
			if reqPayload["keyword"] != "Dune" || reqPayload["mode"] != "movie" || reqPayload["visible"] != float64(1) {
				t.Errorf("unexpected search payload: %+v", reqPayload)
			}
			_, _ = w.Write([]byte(`{
				"code": "0",
				"message": "SUCCESS",
				"data": {
					"pageNumber": "1",
					"pageSize": "50",
					"total": "2",
					"totalPages": "1",
					"data": [
						{
							"id": "1001",
							"name": "Dune.Part.Two.2024.2160p.REMUX",
							"smallDescr": "沙丘2 4K原盘",
							"category": "419",
							"size": "64424509440",
							"createdDate": "2026-05-01 12:00:00",
							"imdb": "https://www.imdb.com/title/tt15239678/",
							"status": {
								"seeders": "120",
								"leechers": "35",
								"discount": "_2X_FREE",
								"discountEndTime": "2026-05-03 12:00:00",
								"hr": false
							}
						},
						{
							"id": 1002,
							"name": "Dune.2021.1080p",
							"smallDescr": "沙丘1",
							"category": "401",
							"size": 10737418240,
							"createdDate": "2026-05-01 10:00:00",
							"episode_info": {"imdb": "tt1160419"},
							"status": {
								"seeders": 40,
								"leechers": 5,
								"discount": "PERCENT_50",
								"hr": true
							}
						}
					]
				}
			}`))
		case "/api/torrent/detail":
			if got := r.URL.Query().Get("id"); got != "1001" {
				t.Errorf("expected detail id=1001, got %q", got)
			}
			_, _ = w.Write([]byte(`{
				"code": "0",
				"message": "SUCCESS",
				"data": {
					"id": "1001",
					"name": "Dune.Part.Two.2024.2160p.REMUX",
					"smallDescr": "沙丘2 4K原盘",
					"category": "419",
					"size": "64424509440",
					"status": {
						"seeders": "120",
						"leechers": "35",
						"discount": "FREE",
						"toppingEndTime": "2026-05-04 08:00:00"
					}
				}
			}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	mgr := newTestConfigManager(t, srv.URL, "my-key")
	client := NewClient(mgr, WithHTTPClient(srv.Client()), WithRetryBaseDelay(time.Millisecond))

	items, total, err := client.Search(context.Background(), SearchOptions{
		Keyword:    "Dune",
		Mode:       "movie",
		Categories: []string{"419"},
		PageSize:   50,
	})
	if err != nil {
		t.Fatalf("Search error: %v", err)
	}
	if total != 2 || len(items) != 2 {
		t.Fatalf("expected total=2 len=2, got total=%d len=%d", total, len(items))
	}

	first := items[0]
	if first.ID != "1001" || !first.Free || !first.DoubleFree || first.UploadVolumeFactor != 2.0 || first.DownloadVolumeFactor != 0.0 {
		t.Errorf("unexpected first item discount/id: %+v", first)
	}
	if first.DiscountEndTime != "2026-05-03 12:00:00" || first.IMDbID != "tt15239678" || first.Seeders != 120 || first.Leechers != 35 {
		t.Errorf("unexpected first item metadata: %+v", first)
	}

	second := items[1]
	if second.ID != "1002" || second.Free || second.DoubleFree || second.DownloadVolumeFactor != 0.5 || !second.HR || second.IMDbID != "tt1160419" {
		t.Errorf("unexpected second item: %+v", second)
	}

	// Test GetDetail with a full M-Team detail URL routed to mock server because domain is custom mock URL
	detail, err := client.GetDetail(context.Background(), "https://kp.m-team.cc/detail/1001")
	if err != nil {
		t.Fatalf("GetDetail error: %v", err)
	}
	if detail.ID != "1001" || !detail.Free || detail.DiscountEndTime != "2026-05-04 08:00:00" || detail.Size != 64424509440 {
		t.Errorf("unexpected detail: %+v", detail)
	}
}

func TestGenDownloadURLAndDownloadBytes(t *testing.T) {
	var apiCalls atomic.Int32
	var dlAttempts atomic.Int32

	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/torrent/genDlToken":
			apiCalls.Add(1)
			id := r.URL.Query().Get("id")
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"code":"0","message":"SUCCESS","data":"` + srv.URL + `/dl/` + id + `.torrent"}`))
		case "/dl/555.torrent":
			if dlAttempts.Add(1) == 1 {
				w.WriteHeader(http.StatusBadGateway)
				return
			}
			w.Header().Set("Content-Type", "application/x-bittorrent")
			_, _ = w.Write([]byte("d8:announce15:http://tracker/e"))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	mgr := newTestConfigManager(t, srv.URL, "key")
	client := NewClient(mgr, WithHTTPClient(srv.Client()), WithRetryBaseDelay(time.Millisecond))

	// 1. URL already containing api/rss/dl returns directly with 0 API calls
	direct := "https://api.m-team.cc/api/rss/dl?id=555&sign=abc"
	got, err := client.GenDownloadURL(context.Background(), direct)
	if err != nil || got != direct {
		t.Fatalf("expected direct rss dl url, got %q err=%v", got, err)
	}
	if apiCalls.Load() != 0 {
		t.Fatalf("expected 0 API calls for api/rss/dl URL, got %d", apiCalls.Load())
	}

	// 2. Detail URL invokes /api/torrent/genDlToken
	genURL, err := client.GenDownloadURL(context.Background(), "https://kp.m-team.cc/detail/555")
	if err != nil {
		t.Fatalf("GenDownloadURL error: %v", err)
	}
	wantURL := srv.URL + "/dl/555.torrent"
	if genURL != wantURL {
		t.Fatalf("GenDownloadURL = %q, want %q", genURL, wantURL)
	}
	if apiCalls.Load() != 1 {
		t.Fatalf("expected 1 API call, got %d", apiCalls.Load())
	}

	// 3. DownloadTorrentBytes retries transient 502 and returns bytes
	raw, err := client.DownloadTorrentBytes(context.Background(), genURL)
	if err != nil {
		t.Fatalf("DownloadTorrentBytes error: %v", err)
	}
	if string(raw) != "d8:announce15:http://tracker/e" {
		t.Fatalf("unexpected torrent bytes: %q", string(raw))
	}
	if dlAttempts.Load() != 2 {
		t.Fatalf("expected 2 download attempts, got %d", dlAttempts.Load())
	}
}

func TestFetchLargePacksAndBuildRSSXML(t *testing.T) {
	const gb = 1024 * 1024 * 1024
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/torrent/search" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{
			"code": "0",
			"message": "SUCCESS",
			"data": {
				"total": "4",
				"data": [
					{
						"id": "2001",
						"name": "BigPack.FREE & <Special> 50GB",
						"smallDescr": "大包测试",
						"category": "419",
						"size": "53687091200",
						"createdDate": "2026-05-01 12:00:00",
						"status": {"seeders": "15", "leechers": "30", "discount": "FREE"}
					},
					{
						"id": "2002",
						"name": "BigPack.2XFREE 40GB",
						"category": "401",
						"size": "42949672960",
						"createdDate": "2026-05-01 13:00:00",
						"status": {"seeders": "8", "leechers": "20", "discount": "_2X_FREE"}
					},
					{
						"id": "2003",
						"name": "SmallPack.FREE 10GB",
						"category": "401",
						"size": "10737418240",
						"status": {"seeders": "50", "discount": "FREE"}
					},
					{
						"id": "2004",
						"name": "BigPack.NORMAL 80GB",
						"category": "401",
						"size": "85899345920",
						"status": {"seeders": "50", "discount": "NORMAL"}
					}
				]
			}
		}`))
	}))
	defer srv.Close()

	mgr := newTestConfigManager(t, srv.URL, "key")
	client := NewClient(mgr, WithHTTPClient(srv.Client()), WithRetryBaseDelay(time.Millisecond))

	packs, err := client.FetchLargePacks(context.Background(), 30, []string{"movie", "normal"})
	if err != nil {
		t.Fatalf("FetchLargePacks error: %v", err)
	}
	// Deduplicated across 2 modes -> only 2001 (50GB FREE) and 2002 (40GB 2XFREE)
	if len(packs) != 2 {
		t.Fatalf("expected 2 large packs, got %d: %+v", len(packs), packs)
	}
	if packs[0].ID != "2001" || packs[1].ID != "2002" {
		t.Errorf("unexpected large pack IDs: %s, %s", packs[0].ID, packs[1].ID)
	}

	xmlBytes, err := client.BuildLargePackRSSXML(packs)
	if err != nil {
		t.Fatalf("BuildLargePackRSSXML error: %v", err)
	}
	xmlStr := string(xmlBytes)
	if !strings.HasPrefix(xmlStr, "<?xml version=\"1.0\" encoding=\"UTF-8\"?>") || !strings.Contains(xmlStr, `<rss version="2.0">`) {
		t.Fatalf("invalid RSS header:\n%s", xmlStr)
	}

	// Round-trip parse via ParseRSSBytes
	parsed, err := ParseRSSBytes(xmlBytes)
	if err != nil {
		t.Fatalf("ParseRSSBytes failed on generated XML: %v", err)
	}
	if len(parsed) != 2 {
		t.Fatalf("expected 2 parsed items from generated RSS, got %d", len(parsed))
	}
	if parsed[0].Title != "BigPack.FREE & <Special> 50GB" || parsed[0].Size != 50*gb {
		t.Errorf("round-trip mismatch for item 0: %+v", parsed[0])
	}
	if parsed[1].ID != "2002" || parsed[1].Size != 40*gb {
		t.Errorf("round-trip mismatch for item 1: %+v", parsed[1])
	}
}

func TestParseRSSWithAndWithoutEnclosure(t *testing.T) {
	rssBody := `<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0">
  <channel>
    <title>M-Team RSS</title>
    <link>https://kp.m-team.cc</link>
    <item>
      <title><![CDATA[Movie.Classic.2025.2160p]]></title>
      <description>Classic RSS with enclosure</description>
      <link>https://kp.m-team.cc/detail/3001</link>
      <pubDate>Fri, 01 May 2026 10:00:00 +0800</pubDate>
      <enclosure url="https://api.m-team.cc/api/rss/dl?id=3001&amp;sign=tok1" length="21474836480" type="application/x-bittorrent"/>
      <category>419</category>
    </item>
    <item>
      <title>Movie.NewRSS.NoEnclosure.2026.1080p</title>
      <description>New M-Team RSS with only link</description>
      <link>https://kp.m-team.cc/detail/3002</link>
      <pubDate>Fri, 01 May 2026 11:00:00 +0800</pubDate>
      <category>401</category>
    </item>
  </channel>
</rss>`

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/rss.xml":
			w.Header().Set("Content-Type", "application/xml; charset=utf-8")
			_, _ = w.Write([]byte(rssBody))
		case "/expired.xml":
			_, _ = w.Write([]byte("RSS Link has expired, You need to get a new one!"))
		}
	}))
	defer srv.Close()

	mgr := newTestConfigManager(t, srv.URL, "key")
	client := NewClient(mgr, WithHTTPClient(srv.Client()), WithRetryBaseDelay(time.Millisecond))

	items, err := client.ParseRSS(context.Background(), srv.URL+"/rss.xml")
	if err != nil {
		t.Fatalf("ParseRSS error: %v", err)
	}
	if len(items) != 2 {
		t.Fatalf("expected 2 rss items, got %d", len(items))
	}

	// Item 0: standard RSS with enclosure
	if items[0].ID != "3001" || items[0].Size != 21474836480 ||
		items[0].DownloadURL != "https://api.m-team.cc/api/rss/dl?id=3001&sign=tok1" ||
		items[0].PageURL != "https://kp.m-team.cc/detail/3001" {
		t.Errorf("unexpected item 0: %+v", items[0])
	}
	if items[0].CreatedDate.IsZero() {
		t.Errorf("expected parsed pubDate for item 0")
	}

	// Item 1: M-Team new RSS without enclosure (only <link>)
	if items[1].ID != "3002" || items[1].Size != 0 ||
		items[1].DownloadURL != "" ||
		items[1].PageURL != "https://kp.m-team.cc/detail/3002" {
		t.Errorf("unexpected item 1 (no enclosure): %+v", items[1])
	}

	// Expired RSS returns error
	if _, err := client.ParseRSS(context.Background(), srv.URL+"/expired.xml"); err == nil {
		t.Fatalf("expected error for expired RSS feed")
	}

	// Ensure BuildLargePackRSSXML also works on empty slice
	emptyXML, err := client.BuildLargePackRSSXML([]model.MTeamTorrent{})
	if err != nil || !strings.Contains(string(emptyXML), "<channel>") {
		t.Fatalf("expected valid empty RSS XML, got err=%v", err)
	}
}

func TestMallSingleFreeDetailParsing(t *testing.T) {
	futureDate := time.Now().Add(48 * time.Hour).Format("2006-01-02 15:04:05")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{
			"code": "0",
			"message": "SUCCESS",
			"data": {
				"id": "4001",
				"name": "MallFree.Torrent.2026",
				"size": "42949672960",
				"status": {
					"seeders": "20",
					"leechers": "5",
					"discount": "NORMAL",
					"mallSingleFree": {
						"endDate": "` + futureDate + `"
					}
				}
			}
		}`))
	}))
	defer srv.Close()

	mgr := newTestConfigManager(t, srv.URL, "key")
	client := NewClient(mgr, WithHTTPClient(srv.Client()), WithRetryBaseDelay(time.Millisecond))

	detail, err := client.GetDetail(context.Background(), "4001")
	if err != nil {
		t.Fatalf("GetDetail error: %v", err)
	}
	if !detail.Free || detail.DownloadVolumeFactor != 0.0 || detail.DiscountEndTime != futureDate {
		t.Errorf("expected mallSingleFree to mark Free=true with deadline %q, got %+v", futureDate, detail)
	}
}

func TestAPIKeyScopingAndNoLeakToExternalHosts(t *testing.T) {
	var mteamGotKey atomic.Bool
	var externalGotKey atomic.Bool

	extSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("x-api-key") != "" {
			externalGotKey.Store(true)
		}
		switch r.URL.Path {
		case "/rss.xml":
			_, _ = w.Write([]byte(`<?xml version="1.0"?><rss version="2.0"><channel><title>Ext</title><item><title>ExtItem</title><link>https://example.com/1</link></item></channel></rss>`))
		case "/file.torrent":
			_, _ = w.Write([]byte("d8:announce15:http://tracker/e"))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer extSrv.Close()

	mtSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("x-api-key") == "secret-mt-key" {
			mteamGotKey.Store(true)
		}
		switch r.URL.Path {
		case "/api/member/profile":
			_, _ = w.Write([]byte(`{"code":"0","message":"SUCCESS","data":{"username":"ok"}}`))
		case "/redirect-dl":
			http.Redirect(w, r, extSrv.URL+"/file.torrent", http.StatusFound)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer mtSrv.Close()

	mgr := newTestConfigManager(t, mtSrv.URL, "secret-mt-key")
	// Use default managed httpClient (no WithHTTPClient) to exercise CheckRedirect & idle connection cleanup.
	client := NewClient(mgr, WithRetryBaseDelay(time.Millisecond))

	if ok, _, err := client.TestConnection(context.Background()); err != nil || !ok {
		t.Fatalf("TestConnection: ok=%v err=%v", ok, err)
	}
	if !mteamGotKey.Load() {
		t.Fatal("expected configured M-Team server to receive x-api-key")
	}

	if _, err := client.ParseRSS(context.Background(), extSrv.URL+"/rss.xml"); err != nil {
		t.Fatalf("ParseRSS external: %v", err)
	}
	if _, err := client.DownloadTorrentBytes(context.Background(), extSrv.URL+"/file.torrent"); err != nil {
		t.Fatalf("DownloadTorrentBytes external: %v", err)
	}
	if _, err := client.DownloadTorrentBytes(context.Background(), mtSrv.URL+"/redirect-dl"); err != nil {
		t.Fatalf("DownloadTorrentBytes redirect: %v", err)
	}
	if externalGotKey.Load() {
		t.Fatal("x-api-key MUST NOT be leaked to external host directly or via redirect")
	}

	// Verify updating timeout replaces cachedHTTP safely (closing old idle connections).
	cfg := mgr.Get()
	cfg.MTeam.TimeoutSeconds = 9
	if err := mgr.Update(cfg); err != nil {
		t.Fatalf("update timeout: %v", err)
	}
	if ok, _, err := client.TestConnection(context.Background()); err != nil || !ok {
		t.Fatalf("TestConnection after timeout change: ok=%v err=%v", ok, err)
	}
}

func TestParseRawTorrentMallSingleFreeAndToppingEndTime(t *testing.T) {
	pastDate := time.Now().Add(-2 * time.Hour).Format("2006-01-02 15:04:05")
	futureDate := time.Now().Add(24 * time.Hour).Format("2006-01-02 15:04:05")

	mgr := newTestConfigManager(t, "https://kp.m-team.cc", "key")
	c := NewClient(mgr)

	// 1. Expired mallSingleFree must NOT mark Free or set DiscountEndTime.
	expired := c.parseRawTorrent(rawTorrent{
		ID:   "1",
		Name: "ExpiredMall",
		Status: &rawTorrentStatus{
			Discount:       "NORMAL",
			MallSingleFree: &rawMallSingleFree{EndDate: pastDate},
		},
	})
	if expired.Free || expired.DiscountEndTime != "" || expired.DownloadVolumeFactor != 1.0 {
		t.Fatalf("expired mallSingleFree should not be free or have deadline, got %+v", expired)
	}

	// 2. Unparseable mallSingleFree must NOT mark Free or set DiscountEndTime.
	badDate := c.parseRawTorrent(rawTorrent{
		ID:   "2",
		Name: "InvalidMall",
		Status: &rawTorrentStatus{
			Discount:       "NORMAL",
			MallSingleFree: &rawMallSingleFree{EndDate: "not-a-date"},
		},
	})
	if badDate.Free || badDate.DiscountEndTime != "" {
		t.Fatalf("invalid mallSingleFree date should not be free or have deadline, got %+v", badDate)
	}

	// 3. NORMAL torrent with toppingEndTime must NOT get DiscountEndTime.
	normalTopped := c.parseRawTorrent(rawTorrent{
		ID:   "3",
		Name: "NormalTopped",
		Status: &rawTorrentStatus{
			Discount:       "NORMAL",
			ToppingEndTime: futureDate,
		},
	})
	if normalTopped.Free || normalTopped.DiscountEndTime != "" {
		t.Fatalf("NORMAL topped torrent must not inherit toppingEndTime as discountEndTime, got %+v", normalTopped)
	}

	// 4. FREE torrent with empty discountEndTime falls back to toppingEndTime.
	freeTopped := c.parseRawTorrent(rawTorrent{
		ID:   "4",
		Name: "FreeTopped",
		Status: &rawTorrentStatus{
			Discount:       "FREE",
			ToppingEndTime: futureDate,
		},
	})
	if !freeTopped.Free || freeTopped.DiscountEndTime != futureDate {
		t.Fatalf("FREE torrent should fall back to toppingEndTime %q, got %+v", futureDate, freeTopped)
	}
}

func TestDownloadTorrentBytesRejectsNonBencodePayloads(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/html":
			_, _ = w.Write([]byte("<html><body>Login Required</body></html>"))
		case "/json":
			_, _ = w.Write([]byte(`{"code":"1","message":"expired"}`))
		case "/text":
			_, _ = w.Write([]byte("denied access"))
		case "/valid":
			_, _ = w.Write([]byte("d8:announce15:http://tracker/e"))
		}
	}))
	defer srv.Close()

	mgr := newTestConfigManager(t, srv.URL, "key")
	client := NewClient(mgr, WithHTTPClient(srv.Client()), WithRetryBaseDelay(time.Millisecond))

	for _, bad := range []string{"/html", "/json", "/text"} {
		if _, err := client.DownloadTorrentBytes(context.Background(), srv.URL+bad); err == nil {
			t.Errorf("expected error for non-bencode payload at %s, got nil", bad)
		}
	}
	if data, err := client.DownloadTorrentBytes(context.Background(), srv.URL+"/valid"); err != nil || len(data) == 0 {
		t.Fatalf("expected valid bencode torrent to succeed, got len=%d err=%v", len(data), err)
	}
}

func TestFetchLargePacksMinGBZeroAndDefaultFallback(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{
			"code": "0",
			"data": {
				"total": "2",
				"data": [
					{"id": "1", "name": "Large40G", "size": "42949672960", "status": {"discount": "FREE"}},
					{"id": "2", "name": "Small10G", "size": "10737418240", "status": {"discount": "FREE"}}
				]
			}
		}`))
	}))
	defer srv.Close()

	mgr := newTestConfigManager(t, srv.URL, "key")
	cfg := mgr.Get()
	cfg.MTeam.LargePackMinGB = 30
	_ = mgr.Update(cfg)

	client := NewClient(mgr, WithHTTPClient(srv.Client()), WithRetryBaseDelay(time.Millisecond))

	// Explicit minGB=0 MUST NOT be overwritten by cfg.LargePackMinGB (30GB).
	packsZero, err := client.FetchLargePacks(context.Background(), 0, []string{"normal"})
	if err != nil {
		t.Fatalf("FetchLargePacks(0): %v", err)
	}
	if len(packsZero) != 2 {
		t.Fatalf("expected 2 packs when minGB=0, got %d", len(packsZero))
	}

	// Negative minGB (-1) falls back to cfg.LargePackMinGB (30GB).
	packsDefault, err := client.FetchLargePacks(context.Background(), -1, []string{"normal"})
	if err != nil {
		t.Fatalf("FetchLargePacks(-1): %v", err)
	}
	if len(packsDefault) != 1 || packsDefault[0].ID != "1" {
		t.Fatalf("expected 1 pack >= 30GB when minGB=-1, got %+v", packsDefault)
	}
}

func TestParseRSSTimezoneLessPubDate(t *testing.T) {
	rssXML := `<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0"><channel><title>TZ Test</title>
  <item>
    <title>NoTZ.ISO</title>
    <link>https://kp.m-team.cc/detail/9001</link>
    <pubDate>2026-05-01 12:00:00</pubDate>
  </item>
  <item>
    <title>NoTZ.RFC</title>
    <link>https://kp.m-team.cc/detail/9002</link>
    <pubDate>Fri, 01 May 2026 12:00:00</pubDate>
  </item>
</channel></rss>`

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(rssXML))
	}))
	defer srv.Close()

	mgr := newTestConfigManager(t, srv.URL, "key")
	cfg := mgr.Get()
	cfg.Server.TZ = "Asia/Shanghai"
	_ = mgr.Update(cfg)

	client := NewClient(mgr, WithHTTPClient(srv.Client()))
	items, err := client.ParseRSS(context.Background(), srv.URL+"/rss")
	if err != nil || len(items) != 2 {
		t.Fatalf("ParseRSS: len=%d err=%v", len(items), err)
	}
	shanghai, _ := time.LoadLocation("Asia/Shanghai")
	want := time.Date(2026, 5, 1, 12, 0, 0, 0, shanghai)
	for i, it := range items {
		if !it.CreatedDate.Equal(want) {
			t.Errorf("item %d CreatedDate = %v, want %v (Asia/Shanghai)", i, it.CreatedDate, want)
		}
	}
}

func TestLoadCachedLocation(t *testing.T) {
	loc1 := loadCachedLocation("Asia/Shanghai")
	loc2 := loadCachedLocation("  Asia/Shanghai  ")
	locEmpty := loadCachedLocation("")
	if loc1 == nil || loc1 != loc2 || loc1 != locEmpty {
		t.Fatalf("expected identical cached *time.Location pointer for Asia/Shanghai and empty tz, got %p %p %p", loc1, loc2, locEmpty)
	}

	utc1 := loadCachedLocation("UTC")
	utc2 := loadCachedLocation("UTC")
	if utc1 == nil || utc1 != utc2 || utc1 == loc1 {
		t.Fatalf("expected distinct cached UTC location pointer, got %p %p", utc1, utc2)
	}

	if invalid := loadCachedLocation("Invalid/Zone_Does_Not_Exist"); invalid != time.Local {
		t.Fatalf("expected time.Local fallback for invalid timezone, got %v", invalid)
	}

	// Concurrent lookups under -race must return the exact same cached pointer.
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if got := loadCachedLocation("Asia/Shanghai"); got != loc1 {
				t.Errorf("concurrent loadCachedLocation returned %p, want %p", got, loc1)
			}
		}()
	}
	wg.Wait()
}

func TestFlexInt64AndFlexBoolEdgeCases(t *testing.T) {
	intCases := []struct {
		raw     string
		want    int64
		wantErr bool
	}{
		{`0`, 0, false},
		{`42`, 42, false},
		{`-12345`, -12345, false},
		{`64424509440`, 64424509440, false},
		{`9223372036854775807`, 9223372036854775807, false},
		{`-9223372036854775808`, -9223372036854775808, false},
		{`12.9`, 12, false},
		{`1e5`, 100000, false},
		{`"64424509440"`, 64424509440, false},
		{`" -5 "`, -5, false},
		{`"9223372036854775807"`, 9223372036854775807, false},
		{`"42.7"`, 42, false},
		{`"\u0031\u0032\u0033"`, 123, false},
		{`""`, 0, false},
		{`"   "`, 0, false},
		{`null`, 0, false},
		{`"abc"`, 0, true},
		{`"NaN"`, 0, true},
		{`"Infinity"`, 0, true},
		{`true`, 0, true},
		{`{}`, 0, true},
	}
	for _, tc := range intCases {
		var v flexInt64
		err := json.Unmarshal([]byte(tc.raw), &v)
		if tc.wantErr {
			if err == nil {
				t.Errorf("flexInt64(%s): expected error, got %d", tc.raw, v)
			}
			continue
		}
		if err != nil {
			t.Errorf("flexInt64(%s): unexpected error: %v", tc.raw, err)
			continue
		}
		if int64(v) != tc.want {
			t.Errorf("flexInt64(%s) = %d, want %d", tc.raw, int64(v), tc.want)
		}
	}

	boolCases := []struct {
		raw  string
		want bool
	}{
		{`true`, true},
		{`false`, false},
		{`null`, false},
		{`"true"`, true},
		{`"TRUE"`, true},
		{`" True "`, true},
		{`"1"`, true},
		{`"yes"`, true},
		{`"YES"`, true},
		{`"y"`, true},
		{`"Y"`, true},
		{`"\u0074rue"`, true},
		{`"false"`, false},
		{`"0"`, false},
		{`"no"`, false},
		{`""`, false},
		{`1`, true},
		{`-1`, true},
		{`9223372036854775807`, true},
		{`0`, false},
		{`{}`, false},
	}
	for _, tc := range boolCases {
		var v flexBool
		if err := json.Unmarshal([]byte(tc.raw), &v); err != nil {
			t.Errorf("flexBool(%s): unexpected error: %v", tc.raw, err)
			continue
		}
		if bool(v) != tc.want {
			t.Errorf("flexBool(%s) = %v, want %v", tc.raw, bool(v), tc.want)
		}
	}
}

func TestFetchLargePacksMultiModeConcurrentAndDeterministic(t *testing.T) {
	var (
		inFlight    atomic.Int32
		maxInFlight atomic.Int32
		reqCount    atomic.Int32
		failAdult   atomic.Bool
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/torrent/search" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		cur := inFlight.Add(1)
		for {
			prev := maxInFlight.Load()
			if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
				break
			}
		}
		defer inFlight.Add(-1)
		reqCount.Add(1)

		var req struct {
			Mode       string   `json:"mode"`
			Categories []string `json:"categories"`
		}
		rawBody, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(rawBody, &req)

		// Stagger delays so later modes finish earlier than earlier modes, proving deterministic ordering.
		switch req.Mode {
		case "movie":
			time.Sleep(45 * time.Millisecond)
		case "tvshow":
			time.Sleep(30 * time.Millisecond)
		case "normal":
			time.Sleep(25 * time.Millisecond)
		case "adult":
			time.Sleep(20 * time.Millisecond)
			if failAdult.Load() {
				w.WriteHeader(http.StatusForbidden)
				return
			}
		}

		w.Header().Set("Content-Type", "application/json")
		switch req.Mode {
		case "movie":
			_, _ = w.Write([]byte(`{"code":"0","data":{"total":"2","data":[
				{"id":"m1","name":"Movie.50G","size":"53687091200","status":{"discount":"FREE"}},
				{"id":"shared","name":"Shared.60G","size":"64424509440","status":{"discount":"_2X_FREE"}}
			]}}`))
		case "tvshow":
			_, _ = w.Write([]byte(`{"code":"0","data":{"total":"2","data":[
				{"id":"shared","name":"Shared.60G.Dup","size":"64424509440","status":{"discount":"_2X_FREE"}},
				{"id":"t1","name":"TV.40G","size":"42949672960","status":{"discount":"FREE"}}
			]}}`))
		case "normal":
			_, _ = w.Write([]byte(`{"code":"0","data":{"total":"2","data":[
				{"id":"n1","name":"Normal.35G","size":"37580963840","status":{"discount":"FREE"}},
				{"id":"small","name":"Small.5G","size":"5368709120","status":{"discount":"FREE"}}
			]}}`))
		case "adult":
			_, _ = w.Write([]byte(`{"code":"0","data":{"total":"1","data":[
				{"id":"a1","name":"Adult.45G","size":"48318382080","status":{"discount":"_2X_FREE"}}
			]}}`))
		}
	}))
	defer srv.Close()

	mgr := newTestConfigManager(t, srv.URL, "key")
	client := NewClient(mgr, WithHTTPClient(srv.Client()), WithRetryBaseDelay(time.Millisecond))

	// Include duplicate mode "movie" and a numeric category ID "401".
	packs, err := client.FetchLargePacks(context.Background(), 30, []string{"movie", "tvshow", "normal", "adult", "movie", "401"})
	if err != nil {
		t.Fatalf("FetchLargePacks multi-mode error: %v", err)
	}
	if reqCount.Load() != 4 {
		t.Fatalf("expected 4 deduplicated mode requests, got %d", reqCount.Load())
	}
	peak := maxInFlight.Load()
	if peak < 2 || peak > maxLargePackWorkers {
		t.Fatalf("expected bounded concurrency in [2..%d], got peak=%d", maxLargePackWorkers, peak)
	}

	gotIDs := make([]string, len(packs))
	for i, p := range packs {
		gotIDs[i] = p.ID
	}
	wantIDs := []string{"m1", "shared", "t1", "n1", "a1"}
	if strings.Join(gotIDs, ",") != strings.Join(wantIDs, ",") {
		t.Fatalf("expected deterministic deduped IDs %v, got %v", wantIDs, gotIDs)
	}
	if packs[1].Title != "Shared.60G" {
		t.Fatalf("expected first mode's item to win dedup, got %q", packs[1].Title)
	}

	// Verify mode failure propagates cleanly.
	failAdult.Store(true)
	if _, err := client.FetchLargePacks(context.Background(), 30, []string{"movie", "adult"}); err == nil || !strings.Contains(err.Error(), "mode=adult") {
		t.Fatalf("expected mode=adult error, got %v", err)
	}
}

func TestFlexStringFastPathAndEscapedFallback(t *testing.T) {
	cases := []struct {
		name string
		raw  string
		want string
	}{
		{name: "plain ascii", raw: `"123456"`, want: "123456"},
		{name: "empty string", raw: `""`, want: ""},
		{name: "padded string", raw: `"  401  "`, want: "  401  "},
		{name: "utf8 cjk", raw: `"电影 4K HDR"`, want: "电影 4K HDR"},
		{name: "outer whitespace", raw: `   "2026-05-01 12:00:00"   `, want: "2026-05-01 12:00:00"},
		{name: "escaped quotes", raw: `"say \"hello\""`, want: `say "hello"`},
		{name: "escaped backslash", raw: `"path\\to\\file"`, want: `path\to\file`},
		{name: "escaped newline tab slash", raw: `"line1\nline2\t\/end"`, want: "line1\nline2\t/end"},
		{name: "unicode escape", raw: `"\u4e2d\u6587"`, want: "中文"},
		{name: "surrogate pair", raw: `"\uD83D\uDE00"`, want: "😀"},
		{name: "unquoted number", raw: `401`, want: "401"},
		{name: "unquoted bool", raw: `true`, want: "true"},
		{name: "null", raw: `null`, want: ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var v flexString
			if err := json.Unmarshal([]byte(tc.raw), &v); err != nil {
				t.Fatalf("json.Unmarshal(%s) error: %v", tc.raw, err)
			}
			if string(v) != tc.want {
				t.Fatalf("flexString(%s) = %q, want %q", tc.raw, string(v), tc.want)
			}
		})
	}

	// Direct UnmarshalJSON calls on malformed quoted payloads must fall back to json.Unmarshal and error.
	badInputs := []string{`"unterminated`, `"bad\xescape"`}
	for _, raw := range badInputs {
		var v flexString
		if err := v.UnmarshalJSON([]byte(raw)); err == nil {
			t.Fatalf("expected error for malformed flexString %s, got %q", raw, string(v))
		}
	}
}

func TestReadLimitedBody(t *testing.T) {
	t.Run("known content length", func(t *testing.T) {
		payload := strings.Repeat("abcdef0123456789", 256) // 4 KiB
		resp := &http.Response{
			Body:          io.NopCloser(strings.NewReader(payload)),
			ContentLength: int64(len(payload)),
		}
		got, err := readLimitedBody(resp, 1<<20)
		if err != nil {
			t.Fatalf("readLimitedBody known len: %v", err)
		}
		if string(got) != payload {
			t.Fatalf("payload mismatch: len=%d want=%d", len(got), len(payload))
		}
	})

	t.Run("unknown content length chunked", func(t *testing.T) {
		payload := "chunked-body-content"
		resp := &http.Response{
			Body:          io.NopCloser(strings.NewReader(payload)),
			ContentLength: -1,
		}
		got, err := readLimitedBody(resp, 1<<20)
		if err != nil {
			t.Fatalf("readLimitedBody chunked: %v", err)
		}
		if string(got) != payload {
			t.Fatalf("got %q want %q", string(got), payload)
		}
	})

	t.Run("enforces maxBytes limit and ignores oversized ContentLength", func(t *testing.T) {
		payload := strings.Repeat("x", 100)
		resp := &http.Response{
			Body:          io.NopCloser(strings.NewReader(payload)),
			ContentLength: 1 << 30, // larger than maxBytes; must not pre-allocate 1 GiB
		}
		got, err := readLimitedBody(resp, 32)
		if err != nil {
			t.Fatalf("readLimitedBody limited: %v", err)
		}
		if len(got) != 32 {
			t.Fatalf("expected truncated length 32, got %d", len(got))
		}
	})

	t.Run("short ContentLength grows cleanly if server sends more bytes", func(t *testing.T) {
		payload := strings.Repeat("z", 64)
		resp := &http.Response{
			Body:          io.NopCloser(strings.NewReader(payload)),
			ContentLength: 8,
		}
		got, err := readLimitedBody(resp, 128)
		if err != nil {
			t.Fatalf("readLimitedBody under-reported len: %v", err)
		}
		if string(got) != payload {
			t.Fatalf("got len=%d want=%d", len(got), len(payload))
		}
	})
}

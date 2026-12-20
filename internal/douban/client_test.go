package douban

import (
	"context"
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
)

func TestParseTitleSeason(t *testing.T) {
	tests := []struct {
		raw       string
		wantTitle string
		wantSn    int
	}{
		// Chinese season markers (第一季..第二十季, 第4季)
		{"庆余年 第一季", "庆余年", 1},
		{"庆余年第一季", "庆余年", 1},
		{"庆余年 第二季", "庆余年", 2},
		{"三体 第三季", "三体", 3},
		{"怪奇物语 第4季", "怪奇物语", 4},
		{"怪奇物语 第 04 季", "怪奇物语", 4},
		{"权力的游戏 第八季", "权力的游戏", 8},
		{"权力的游戏 (第八季)", "权力的游戏", 8},
		{"权力的游戏（第八季）", "权力的游戏", 8},
		{"权力的游戏：第八季", "权力的游戏", 8},
		{"老友记 第十季", "老友记", 10},
		{"生活大爆炸 第十二季", "生活大爆炸", 12},
		{"名侦探柯南 第二十季", "名侦探柯南", 20},
		{"海贼王 第十五季", "海贼王", 15},

		// English Season / Sxx markers
		{"The Boys Season 4", "The Boys", 4},
		{"The Boys: Season 4", "The Boys", 4},
		{"Stranger Things Season 03", "Stranger Things", 3},
		{"Dark.Season.2", "Dark", 2},
		{"Dark (Season 2)", "Dark", 2},
		{"The Boys S04", "The Boys", 4},
		{"Dark S2", "Dark", 2},
		{"Dark.S02", "Dark", 2},
		{"三体 S01", "三体", 1},
		{"Breaking Bad (S05)", "Breaking Bad", 5},

		// Trailing Roman numerals
		{"庆余年 Ⅱ", "庆余年", 2},
		{"庆余年Ⅱ", "庆余年", 2},
		{"庆余年 Ⅳ", "庆余年", 4},
		{"庆余年 II", "庆余年", 2},
		{"Stranger Things IV", "Stranger Things", 4},
		{"某剧集 VIII", "某剧集", 8},

		// Trailing digit season indicators
		{"庆余年2", "庆余年", 2},
		{"庆余年 2", "庆余年", 2},
		{"唐朝诡事录 3", "唐朝诡事录", 3},
		{"海贼王 12", "海贼王", 12},

		// Negative cases: years, codes, normal titles
		{"肖申克的救赎", "肖申克的救赎", 0},
		{"三体", "三体", 0},
		{"银翼杀手2049", "银翼杀手2049", 0},
		{"三体 2023", "三体 2023", 0},
		{"1984", "1984", 0},
		{"007", "007", 0},
		{"F1", "F1", 0},
		{"MIAMI", "MIAMI", 0},
		{"MAX", "MAX", 0},
		{"Spy x Family Part 2", "Spy x Family Part 2", 0},
		{"Attack on Titan Part 3", "Attack on Titan Part 3", 0},
		{"Dune Part II", "Dune Part II", 0},
		{"   ", "", 0},
	}

	for _, tc := range tests {
		gotTitle, gotSn := ParseTitleSeason(tc.raw)
		if gotTitle != tc.wantTitle || gotSn != tc.wantSn {
			t.Errorf("ParseTitleSeason(%q) = (%q, %d), want (%q, %d)",
				tc.raw, gotTitle, gotSn, tc.wantTitle, tc.wantSn)
		}
	}
}

func TestFetchUserRSS(t *testing.T) {
	rssXML := `<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0">
  <channel>
    <title>测试用户的收藏</title>
    <item>
      <title>想看奥本海默</title>
      <link>https://movie.douban.com/subject/35593344/</link>
      <description><![CDATA[<img src="https://img1.doubanio.com/view/photo/s_ratio_poster/public/p2895517545.jpg" />]]></description>
      <pubDate>Mon, 15 Jan 2024 12:30:00 GMT</pubDate>
    </item>
    <item>
      <title>在看庆余年 第二季</title>
      <link>https://movie.douban.com/subject/34937650/</link>
      <description><![CDATA[好看]]></description>
      <pubDate>Tue, 16 Jan 2024 08:00:00 +0800</pubDate>
    </item>
    <item>
      <title>看过肖申克的救赎</title>
      <link>https://movie.douban.com/subject/1292052/</link>
      <pubDate>Wed, 17 Jan 2024 10:00:00 GMT</pubDate>
    </item>
    <item>
      <title>想读三体全集</title>
      <link>https://book.douban.com/subject/2567698/</link>
      <pubDate>Thu, 18 Jan 2024 10:00:00 GMT</pubDate>
    </item>
  </channel>
</rss>`

	var requestedPath string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestedPath = r.URL.Path
		w.Header().Set("Content-Type", "application/xml; charset=utf-8")
		_, _ = w.Write([]byte(rssXML))
	}))
	defer srv.Close()

	client := NewClient(nil, WithHTTPClient(srv.Client()), WithBaseURLs(srv.URL, srv.URL))

	// Filtered: only wish & do
	items, err := client.FetchUserRSS(context.Background(), "123456", []string{"wish", "do"})
	if err != nil {
		t.Fatalf("FetchUserRSS failed: %v", err)
	}
	if requestedPath != "/feed/people/123456/interests" {
		t.Errorf("unexpected RSS path: %s", requestedPath)
	}
	if len(items) != 2 {
		t.Fatalf("expected 2 filtered items, got %d: %+v", len(items), items)
	}

	if items[0].DoubanID != "35593344" || items[0].Title != "奥本海默" || items[0].InterestType != "wish" || items[0].UserID != "123456" {
		t.Errorf("unexpected item[0]: %+v", items[0])
	}
	if !strings.Contains(items[0].PosterURL, "m_ratio_poster") {
		t.Errorf("expected normalized poster URL, got %q", items[0].PosterURL)
	}
	if items[0].MarkedAt.IsZero() {
		t.Errorf("expected non-zero MarkedAt for item[0]")
	}

	if items[1].DoubanID != "34937650" || items[1].Title != "庆余年 第二季" || items[1].InterestType != "do" {
		t.Errorf("unexpected item[1]: %+v", items[1])
	}

	// Unfiltered: should return all 3 video items (skipping the book entry)
	allItems, err := client.FetchUserRSS(context.Background(), "123456", nil)
	if err != nil {
		t.Fatalf("FetchUserRSS unfiltered failed: %v", err)
	}
	if len(allItems) != 3 {
		t.Fatalf("expected 3 unfiltered movie/tv items, got %d", len(allItems))
	}
	if allItems[2].InterestType != "collect" || allItems[2].DoubanID != "1292052" {
		t.Errorf("unexpected item[2]: %+v", allItems[2])
	}
}

func TestFetchUserCollection(t *testing.T) {
	now := time.Now()
	d1 := now.AddDate(0, 0, -2).Format("2006-01-02")
	d2 := now.AddDate(0, 0, -5).Format("2006-01-02")
	d3 := now.AddDate(0, 0, -10).Format("2006-01-02")
	dOld := now.AddDate(0, 0, -45).Format("2006-01-02")

	page1 := fmt.Sprintf(`<html><body><div class="grid-view">
		<div class="item comment-item">
			<div class="pic"><a href="https://movie.douban.com/subject/35593344/"><img src="https://img1.doubanio.com/s_ratio_poster/p1.jpg" alt="奥本海默"/></a></div>
			<div class="info"><ul>
				<li class="title"><a href="https://movie.douban.com/subject/35593344/"><em>奥本海默 / Oppenheimer</em></a></li>
				<li class="intro">2023-07-19(法国) / 基里安·墨菲</li>
				<li><span class="date">%s</span></li>
			</ul></div>
		</div>
		<div class="item comment-item">
			<div class="pic"><a href="https://movie.douban.com/subject/34937650/"><img src="https://img1.doubanio.com/s_ratio_poster/p2.jpg" alt="庆余年 第二季"/></a></div>
			<div class="info"><ul>
				<li class="title"><a href="https://movie.douban.com/subject/34937650/"><em>庆余年 第二季</em></a></li>
				<li class="intro">2024-05-16(中国大陆) / 张若昀</li>
				<li><span class="date">%s</span></li>
			</ul></div>
		</div>
	</div><div class="paginator"><a href="?start=15">Next</a></div></body></html>`, d1, d2)

	page2 := fmt.Sprintf(`<html><body><div class="grid-view">
		<div class="item">
			<div class="info"><ul>
				<li class="title"><a href="https://movie.douban.com/subject/26647087/"><em>三体</em></a></li>
				<li class="intro">2023-01-15(中国大陆) / 张鲁一</li>
				<li><span class="date">%s</span></li>
			</ul></div>
		</div>
		<div class="item">
			<div class="info"><ul>
				<li class="title"><a href="https://movie.douban.com/subject/1292052/"><em>肖申克的救赎 / The Shawshank Redemption</em></a></li>
				<li class="intro">1994-09-10(多伦多) / 蒂姆·罗宾斯</li>
				<li><span class="date">%s</span></li>
			</ul></div>
		</div>
	</div></body></html>`, d3, dOld)

	var gotCookie string
	var pageCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		pageCalls.Add(1)
		gotCookie = r.Header.Get("Cookie")
		start := r.URL.Query().Get("start")
		switch start {
		case "0":
			_, _ = w.Write([]byte(page1))
		case "15":
			_, _ = w.Write([]byte(page2))
		default:
			_, _ = w.Write([]byte(`<html><body><div class="grid-view"></div></body></html>`))
		}
	}))
	defer srv.Close()

	cfgPath := filepath.Join(t.TempDir(), "config.yaml")
	cfgMgr, err := config.NewManager(cfgPath)
	if err != nil {
		t.Fatalf("NewManager failed: %v", err)
	}
	cfg := cfgMgr.Get()
	cfg.Douban.Cookie = "bid=abc123; dbcl2=\"999:token\""
	if err := cfgMgr.Update(cfg); err != nil {
		t.Fatalf("Update config failed: %v", err)
	}

	// Also exercise chainable methods
	client := NewClient(cfgMgr).WithHTTPClient(srv.Client()).WithBaseURLs(srv.URL, srv.URL)

	// maxDays=30 should include d1, d2, d3 and stop at dOld (45 days old) without requesting page 3!
	items, err := client.FetchUserCollection(context.Background(), "u100", "wish", 30)
	if err != nil {
		t.Fatalf("FetchUserCollection failed: %v", err)
	}
	if gotCookie != cfg.Douban.Cookie {
		t.Errorf("expected Cookie header %q, got %q", cfg.Douban.Cookie, gotCookie)
	}
	if pageCalls.Load() != 2 {
		t.Errorf("expected exactly 2 page fetches before cutoff stop, got %d", pageCalls.Load())
	}
	if len(items) != 3 {
		t.Fatalf("expected 3 items within 30 days, got %d: %+v", len(items), items)
	}
	if items[0].DoubanID != "35593344" || items[0].Title != "奥本海默" || items[0].OriginalTitle != "Oppenheimer" || items[0].Year != "2023" {
		t.Errorf("unexpected item[0]: %+v", items[0])
	}
	if items[2].DoubanID != "26647087" || items[2].Title != "三体" || items[2].Year != "2023" {
		t.Errorf("unexpected item[2]: %+v", items[2])
	}

	// maxDays=0 should fetch all pages including dOld until empty page 3
	allItems, err := client.FetchUserCollection(context.Background(), "u100", "wish", 0)
	if err != nil {
		t.Fatalf("FetchUserCollection(maxDays=0) failed: %v", err)
	}
	if len(allItems) != 4 {
		t.Fatalf("expected 4 items with maxDays=0, got %d", len(allItems))
	}
}

const (
	testFrodoAPIKey    = "test-frodo-key"
	testFrodoAPISecret = "test-frodo-secret"
	testFrodoReferer   = "https://example.invalid/frodo"
)

func TestGetDetail_FrodoMovieTVAnime(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Referer") != testFrodoReferer {
			t.Errorf("unexpected Frodo Referer: %q", r.Header.Get("Referer"))
		}
		if r.URL.Query().Get("apiKey") != testFrodoAPIKey || r.URL.Query().Get("_sig") == "" {
			t.Errorf("missing Frodo apiKey or _sig query params: %s", r.URL.RawQuery)
		}

		switch r.URL.Path {
		case "/api/v2/movie/35593344":
			_, _ = w.Write([]byte(`{
				"id": "35593344",
				"title": "奥本海默",
				"original_title": "Oppenheimer",
				"year": "2023",
				"type": "movie",
				"genres": ["剧情", "传记", "历史"],
				"episodes_count": 0,
				"rating": {"value": 8.8},
				"cover_url": "https://qnmob3.doubanio.com/view/photo/s_ratio_poster/public/p2895517545.jpg",
				"intro": "原子弹之父传记。",
				"imdb": "tt15398776"
			}`))
		case "/api/v2/movie/1291561":
			// Anime movie should still be classified as movie (episodes == 0, type == movie)
			_, _ = w.Write([]byte(`{
				"id": "1291561",
				"title": "千与千寻",
				"original_title": "千と千尋の神隠し",
				"year": "2001",
				"type": "movie",
				"genres": ["剧情", "动画", "奇幻"],
				"episodes_count": 0,
				"rating": {"value": 9.4},
				"cover_url": "https://img1.doubanio.com/p2557573348.jpg"
			}`))
		case "/api/v2/movie/34937650":
			// Simulate movie endpoint failing for a TV subject so client falls through to /tv/
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"code": 1004, "localized_message": "movie not found"}`))
		case "/api/v2/tv/34937650":
			_, _ = w.Write([]byte(`{
				"id": "34937650",
				"title": "庆余年 第二季",
				"original_title": "庆余年2",
				"year": "2024",
				"type": "tv",
				"genres": ["剧情", "古装"],
				"episodes_count": 36,
				"rating": {"value": 7.3},
				"cover_url": "https://img1.doubanio.com/p34937650.jpg",
				"intro": "范闲归来。"
			}`))
		case "/api/v2/movie/35337517":
			w.WriteHeader(http.StatusNotFound)
		case "/api/v2/tv/35337517":
			_, _ = w.Write([]byte(`{
				"id": "35337517",
				"title": "葬送的芙莉莲 第一季",
				"original_title": "葬送のフリーレン",
				"year": "2023",
				"type": "tv",
				"genres": ["动画", "奇幻", "冒险"],
				"episodes_count": 28,
				"rating": {"value": 9.5},
				"cover_url": "https://img1.doubanio.com/frieren.jpg",
				"imdb_id": "tt22248376"
			}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	client := NewClient(nil, WithHTTPClient(srv.Client()), WithBaseURLs(srv.URL, srv.URL), WithFrodoCredentials(testFrodoAPIKey, testFrodoAPISecret, testFrodoReferer))
	ctx := context.Background()

	// 1. Movie
	mov, err := client.GetDetail(ctx, "35593344")
	if err != nil {
		t.Fatalf("GetDetail movie failed: %v", err)
	}
	if mov.Title != "奥本海默" || mov.OriginalTitle != "Oppenheimer" || mov.Year != "2023" ||
		mov.MediaType != model.MediaTypeMovie || mov.Season != 0 || mov.Rating != 8.8 || mov.IMDbID != "tt15398776" {
		t.Errorf("unexpected movie detail: %+v", mov)
	}
	if !strings.Contains(mov.PosterURL, "img1.doubanio.com") || !strings.Contains(mov.PosterURL, "m_ratio_poster") {
		t.Errorf("expected normalized poster URL, got %q", mov.PosterURL)
	}

	// 2. Anime Movie (genres include 动画, but movie with 0 episodes)
	animeMov, err := client.GetDetail(ctx, "1291561")
	if err != nil {
		t.Fatalf("GetDetail anime movie failed: %v", err)
	}
	if animeMov.MediaType != model.MediaTypeMovie {
		t.Errorf("expected anime movie to be MediaTypeMovie, got %s", animeMov.MediaType)
	}

	// 3. TV fallback from /movie/ to /tv/
	tv, err := client.GetDetail(ctx, "34937650")
	if err != nil {
		t.Fatalf("GetDetail tv failed: %v", err)
	}
	if tv.Title != "庆余年" || tv.Season != 2 || tv.EpisodesCount != 36 || tv.MediaType != model.MediaTypeTV {
		t.Errorf("unexpected tv detail: %+v", tv)
	}

	// 4. Anime Series
	anime, err := client.GetDetail(ctx, "35337517")
	if err != nil {
		t.Fatalf("GetDetail anime failed: %v", err)
	}
	if anime.Title != "葬送的芙莉莲" || anime.Season != 1 || anime.EpisodesCount != 28 || anime.MediaType != model.MediaTypeAnime || anime.IMDbID != "tt22248376" {
		t.Errorf("unexpected anime detail: %+v", anime)
	}
}

func TestGetDetail_HTMLFallback(t *testing.T) {
	movieHTML := `<!DOCTYPE html><html><body>
		<div id="content">
			<h1><span property="v:itemreviewed">奥本海默 Oppenheimer</span><span class="year">(2023)</span></h1>
			<div id="mainpic"><img src="https://img1.doubanio.com/view/photo/s_ratio_poster/public/p2895517545.jpg" /></div>
			<div id="info">
				<span class="pl">类型:</span> <span property="v:genre">剧情</span> / <span property="v:genre">传记</span><br/>
				<span class="pl">IMDb:</span> tt15398776<br/>
			</div>
			<strong class="ll rating_num" property="v:average">8.8</strong>
			<span property="v:summary">讲述理论物理学家罗伯特·奥本海默的故事。</span>
		</div>
	</body></html>`

	animeHTML := `<!DOCTYPE html><html><body>
		<div id="content">
			<h1><span property="v:itemreviewed">进击的巨人 第四季</span><span class="year">(2020)</span></h1>
			<div id="mainpic"><img src="https://img1.doubanio.com/view/photo/s_ratio_poster/public/p262.jpg" /></div>
			<div id="info">
				<span class="pl">类型:</span> <span property="v:genre">动画</span> / <span property="v:genre">动作</span><br/>
				<span class="pl">季数:</span> 4<br/>
				<span class="pl">集数:</span> 16<br/>
				<span class="pl">单集片长:</span> 24分钟<br/>
				<span class="pl">IMDb:</span> tt2560140<br/>
			</div>
			<strong class="ll rating_num" property="v:average">9.3</strong>
			<span property="v:summary">最终季。</span>
		</div>
	</body></html>`

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v2/movie/35593344", "/api/v2/tv/35593344",
			"/api/v2/movie/34440196", "/api/v2/tv/34440196":
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"code": 403, "localized_message": "blocked"}`))
		case "/subject/35593344/":
			_, _ = w.Write([]byte(movieHTML))
		case "/subject/34440196/":
			_, _ = w.Write([]byte(animeHTML))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	client := NewClient(nil, WithHTTPClient(srv.Client()), WithBaseURLs(srv.URL, srv.URL), WithFrodoCredentials(testFrodoAPIKey, testFrodoAPISecret, testFrodoReferer))
	ctx := context.Background()

	mov, err := client.GetDetail(ctx, "35593344")
	if err != nil {
		t.Fatalf("HTML fallback movie failed: %v", err)
	}
	if mov.Title != "奥本海默" || mov.OriginalTitle != "Oppenheimer" || mov.Year != "2023" ||
		mov.MediaType != model.MediaTypeMovie || mov.IMDbID != "tt15398776" || mov.Rating != 8.8 {
		t.Errorf("unexpected HTML movie detail: %+v", mov)
	}
	if mov.Summary == "" || !strings.Contains(mov.PosterURL, "m_ratio_poster") {
		t.Errorf("expected summary and normalized poster, got %+v", mov)
	}

	anime, err := client.GetDetail(ctx, "34440196")
	if err != nil {
		t.Fatalf("HTML fallback anime failed: %v", err)
	}
	if anime.Title != "进击的巨人" || anime.Season != 4 || anime.EpisodesCount != 16 ||
		anime.MediaType != model.MediaTypeAnime || anime.IMDbID != "tt2560140" || anime.Rating != 9.3 {
		t.Errorf("unexpected HTML anime detail: %+v", anime)
	}
}

func TestSearch(t *testing.T) {
	t.Run("FrodoSearchWeixin", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/api/v2/search/weixin" {
				t.Errorf("unexpected path: %s", r.URL.Path)
			}
			if r.URL.Query().Get("q") != "三体" {
				t.Errorf("unexpected q param: %s", r.URL.Query().Get("q"))
			}
			_, _ = w.Write([]byte(`{
				"items": [
					{
						"type_name": "电视剧",
						"target_type": "tv",
						"target_id": "26647087",
						"target": {
							"id": "26647087",
							"title": "三体 第一季",
							"year": "2023",
							"rating": {"value": 8.7},
							"cover_url": "https://qnmob3.doubanio.com/p2886495564.jpg?width=300",
							"card_subtitle": "2023 / 中国大陆 / 剧情 科幻"
						}
					},
					{
						"type_name": "图书",
						"target_type": "book",
						"target_id": "2567698",
						"target": {
							"id": "2567698",
							"title": "三体全集",
							"year": "2012"
						}
					},
					{
						"type_name": "电视剧",
						"target_type": "tv",
						"target_id": "34807062",
						"target": {
							"id": "34807062",
							"title": "三体",
							"year": "2022",
							"rating": {"value": 3.8},
							"cover_url": "https://img1.doubanio.com/anime.jpg",
							"card_subtitle": "2022 / 中国大陆 / 科幻 动画"
						}
					}
				]
			}`))
		}))
		defer srv.Close()

		client := NewClient(nil, WithHTTPClient(srv.Client()), WithBaseURLs(srv.URL, srv.URL), WithFrodoCredentials(testFrodoAPIKey, testFrodoAPISecret, testFrodoReferer))
		items, err := client.Search(context.Background(), "三体")
		if err != nil {
			t.Fatalf("Search failed: %v", err)
		}
		if len(items) != 2 {
			t.Fatalf("expected 2 movie/tv results (book skipped), got %d: %+v", len(items), items)
		}
		if items[0].DoubanID != "26647087" || items[0].Title != "三体" || items[0].Season != 1 || items[0].MediaType != model.MediaTypeTV {
			t.Errorf("unexpected search item[0]: %+v", items[0])
		}
		if strings.Contains(items[0].PosterURL, "?") || strings.Contains(items[0].PosterURL, "qnmob3") {
			t.Errorf("poster URL was not normalized: %s", items[0].PosterURL)
		}
		if items[1].MediaType != model.MediaTypeAnime {
			t.Errorf("expected anime media type from card_subtitle, got %s", items[1].MediaType)
		}
	})

	t.Run("FallbackWebSuggest", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/api/v2/search/weixin":
				w.WriteHeader(http.StatusInternalServerError)
			case "/j/subject_suggest":
				_, _ = w.Write([]byte(`[
					{"id":"35593344","title":"奥本海默","sub_title":"Oppenheimer","year":"2023","type":"movie","img":"https://img1.doubanio.com/p1.jpg","episode":""}
				]`))
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		defer srv.Close()

		client := NewClient(nil, WithHTTPClient(srv.Client()), WithBaseURLs(srv.URL, srv.URL), WithFrodoCredentials(testFrodoAPIKey, testFrodoAPISecret, testFrodoReferer))
		items, err := client.Search(context.Background(), "奥本海默")
		if err != nil {
			t.Fatalf("Search fallback failed: %v", err)
		}
		if len(items) != 1 || items[0].DoubanID != "35593344" || items[0].OriginalTitle != "Oppenheimer" {
			t.Fatalf("unexpected fallback search results: %+v", items)
		}
	})

	t.Run("FrodoNestedSubjectsItems", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte(`{
				"subjects": {
					"items": [
						{
							"type_name": "电影",
							"target_type": "movie",
							"target": {
								"id": "1292052",
								"title": "肖申克的救赎",
								"card_subtitle": "1994 / 美国 / 剧情 犯罪",
								"rating": {"value": 9.7},
								"cover_url": "https://img1.doubanio.com/p480747492.jpg"
							}
						}
					]
				}
			}`))
		}))
		defer srv.Close()

		client := NewClient(nil, WithHTTPClient(srv.Client()), WithBaseURLs(srv.URL, srv.URL), WithFrodoCredentials(testFrodoAPIKey, testFrodoAPISecret, testFrodoReferer))
		items, err := client.Search(context.Background(), "肖申克")
		if err != nil {
			t.Fatalf("nested Search failed: %v", err)
		}
		if len(items) != 1 || items[0].Year != "1994" || items[0].Rating != 9.7 {
			t.Fatalf("unexpected nested search results: %+v", items)
		}
	})
}

func TestGetDetail_AllSourcesFail(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()

	client := NewClient(nil, WithHTTPClient(srv.Client()), WithBaseURLs(srv.URL, srv.URL), WithFrodoCredentials(testFrodoAPIKey, testFrodoAPISecret, testFrodoReferer))
	if _, err := client.GetDetail(context.Background(), "99999999"); err == nil {
		t.Fatal("expected error when both Frodo and HTML detail fail")
	}
}

func TestProxyHTTPClientCachingAndConcurrency(t *testing.T) {
	cfgPath := filepath.Join(t.TempDir(), "config.yaml")
	cfgMgr, err := config.NewManager(cfgPath)
	if err != nil {
		t.Fatalf("NewManager failed: %v", err)
	}
	client := NewClient(cfgMgr)

	// No proxy configured -> returns base client consistently
	base1 := client.getHTTPClient()
	base2 := client.getHTTPClient()
	if base1 != base2 {
		t.Fatal("expected same base http.Client when proxy is empty")
	}

	// Set proxy A -> cached across calls
	cfg := cfgMgr.Get()
	cfg.Douban.Proxy = "http://127.0.0.1:18080"
	if err := cfgMgr.Update(cfg); err != nil {
		t.Fatalf("update proxy A: %v", err)
	}
	pA1 := client.getHTTPClient()
	pA2 := client.getHTTPClient()
	if pA1 == base1 {
		t.Fatal("expected distinct proxy http.Client")
	}
	if pA1 != pA2 {
		t.Fatal("expected proxy http.Client to be cached for identical proxy URL")
	}

	// Switch to proxy B -> replaces cached client
	cfg.Douban.Proxy = "http://127.0.0.1:18081"
	if err := cfgMgr.Update(cfg); err != nil {
		t.Fatalf("update proxy B: %v", err)
	}
	pB1 := client.getHTTPClient()
	if pB1 == pA1 {
		t.Fatal("expected new proxy http.Client when proxy URL changes")
	}

	// Concurrent access under -race
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			if idx%4 == 0 {
				c := cfgMgr.Get()
				if idx%8 == 0 {
					c.Douban.Proxy = "http://127.0.0.1:18082"
				} else {
					c.Douban.Proxy = ""
				}
				_ = cfgMgr.Update(c)
			}
			if hc := client.getHTTPClient(); hc == nil {
				t.Errorf("got nil http.Client")
			}
		}(i)
	}
	wg.Wait()
}

func TestParseWebDetailHTML_ScopedToInfoDiv(t *testing.T) {
	// Movie HTML where user reviews OUTSIDE #info mention "单集片长", "集数", and "季数"
	movieWithTVReviewsHTML := `<!DOCTYPE html><html><body>
		<div id="content">
			<h1><span property="v:itemreviewed">沙丘2 Dune: Part Two</span><span class="year">(2024)</span></h1>
			<div id="mainpic"><img src="https://img1.doubanio.com/view/photo/s_ratio_poster/public/p2905327559.jpg" /></div>
			<div id="info">
				<span class="pl">类型:</span> <span property="v:genre">剧情</span> / <span property="v:genre">科幻</span><br/>
				<span class="pl">片长:</span> 166分钟<br/>
				<span class="pl">IMDb:</span> tt15239678<br/>
			</div>
			<strong class="ll rating_num" property="v:average">8.2</strong>
			<div id="comments-section">
				<p>拍成剧集更好，单集片长60分钟，<span>集数:</span> 12 <span>季数:</span> 2 才够看！</p>
			</div>
		</div>
	</body></html>`

	item, err := parseWebDetailHTML("35633650", movieWithTVReviewsHTML)
	if err != nil {
		t.Fatalf("parseWebDetailHTML failed: %v", err)
	}
	if item.MediaType != model.MediaTypeMovie {
		t.Errorf("expected MediaTypeMovie despite TV keywords outside #info, got %s", item.MediaType)
	}
	if item.Season != 0 || item.EpisodesCount != 0 {
		t.Errorf("expected season=0 episodes=0 for movie, got season=%d episodes=%d", item.Season, item.EpisodesCount)
	}
	if item.IMDbID != "tt15239678" {
		t.Errorf("expected IMDb tt15239678, got %q", item.IMDbID)
	}
}

func TestSearch_FrodoEmptyFallsBackToWebSuggest(t *testing.T) {
	var suggestCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v2/search/weixin":
			// Frodo returns HTTP 200 with 0 items
			_, _ = w.Write([]byte(`{"items": []}`))
		case "/j/subject_suggest":
			suggestCalls.Add(1)
			_, _ = w.Write([]byte(`[
				{"id":"35633650","title":"沙丘2","sub_title":"Dune: Part Two","year":"2024","type":"movie","img":"https://img1.doubanio.com/p2.jpg","episode":""}
			]`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	client := NewClient(nil, WithHTTPClient(srv.Client()), WithBaseURLs(srv.URL, srv.URL), WithFrodoCredentials(testFrodoAPIKey, testFrodoAPISecret, testFrodoReferer))
	items, err := client.Search(context.Background(), "沙丘2")
	if err != nil {
		t.Fatalf("Search failed: %v", err)
	}
	if suggestCalls.Load() != 1 {
		t.Fatalf("expected web suggest fallback call when Frodo returned 0 items, got %d", suggestCalls.Load())
	}
	if len(items) != 1 || items[0].DoubanID != "35633650" || items[0].Title != "沙丘2" {
		t.Fatalf("unexpected fallback results: %+v", items)
	}
}

func TestGetDetailCachingIndependentCopiesAndFrodoShortCircuit(t *testing.T) {
	var (
		movieCalls atomic.Int32
		tvCalls    atomic.Int32
		webCalls   atomic.Int32
	)
	webHTML := `<!DOCTYPE html><html><body>
		<h1><span property="v:itemreviewed">沙丘2</span><span class="year">(2024)</span></h1>
		<div id="info"><span property="v:genre">科幻</span></div>
	</body></html>`

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v2/movie/35593344":
			movieCalls.Add(1)
			_, _ = w.Write([]byte(`{
				"id": "35593344",
				"title": "奥本海默",
				"year": "2023",
				"type": "movie",
				"rating": {"value": 8.8}
			}`))
		case "/api/v2/movie/403429":
			movieCalls.Add(1)
			w.WriteHeader(http.StatusTooManyRequests)
		case "/api/v2/tv/403429":
			tvCalls.Add(1)
			w.WriteHeader(http.StatusNotFound)
		case "/subject/403429/":
			webCalls.Add(1)
			_, _ = w.Write([]byte(webHTML))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	client := NewClient(nil, WithHTTPClient(srv.Client()), WithBaseURLs(srv.URL, srv.URL), WithFrodoCredentials(testFrodoAPIKey, testFrodoAPISecret, testFrodoReferer))
	ctx := context.Background()

	// 1. First call populates cache; mutating caller fields must NOT corrupt cached entry.
	item1, err := client.GetDetail(ctx, "35593344")
	if err != nil {
		t.Fatalf("first GetDetail: %v", err)
	}
	item1.UserID = "user-a"
	item1.InterestType = "wish"
	item1.MarkedAt = time.Now()

	item2, err := client.GetDetail(ctx, "35593344")
	if err != nil {
		t.Fatalf("cached GetDetail: %v", err)
	}
	if movieCalls.Load() != 1 {
		t.Fatalf("expected 1 upstream call due to cache hit, got %d", movieCalls.Load())
	}
	if item2 == item1 {
		t.Fatal("expected cached GetDetail to return an independent copy pointer")
	}
	if item2.UserID != "" || item2.InterestType != "" || !item2.MarkedAt.IsZero() {
		t.Fatalf("caller mutation leaked into cache: %+v", item2)
	}

	// Concurrent cache hits mutating returned copies under -race must be completely safe.
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			got, gErr := client.GetDetail(ctx, "35593344")
			if gErr != nil {
				t.Errorf("concurrent GetDetail error: %v", gErr)
				return
			}
			if got.UserID != "" || got.Title != "奥本海默" {
				t.Errorf("unexpected cached copy: %+v", got)
			}
			got.UserID = fmt.Sprintf("u-%d", idx)
			got.InterestType = "do"
		}(i)
	}
	wg.Wait()
	if movieCalls.Load() != 1 {
		t.Fatalf("expected still 1 upstream call after concurrent cache reads, got %d", movieCalls.Load())
	}

	// 2. Frodo 429 short-circuits /api/v2/tv/{id} and falls straight back to web HTML.
	webItem, err := client.GetDetail(ctx, "403429")
	if err != nil {
		t.Fatalf("GetDetail with 429 fallback: %v", err)
	}
	if webItem.Title != "沙丘2" || tvCalls.Load() != 0 || webCalls.Load() != 1 {
		t.Fatalf("expected tvCalls=0 webCalls=1 title=沙丘2, got tv=%d web=%d item=%+v", tvCalls.Load(), webCalls.Load(), webItem)
	}

	// Subsequent call for 403429 is served from cache (no extra web calls).
	if _, err := client.GetDetail(ctx, "403429"); err != nil {
		t.Fatalf("cached web fallback GetDetail: %v", err)
	}
	if webCalls.Load() != 1 {
		t.Fatalf("expected web fallback result to be cached, webCalls=%d", webCalls.Load())
	}

	// 3. Canceled context short-circuits immediately without hitting /tv/ or web.
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := client.GetDetail(canceledCtx, "7777777"); err == nil {
		t.Fatal("expected error for canceled context")
	}
}

func TestNormalizeFrodoJSONFastPath(t *testing.T) {
	plain := []byte(`{"id":"123","cover_url":"https://img1.doubanio.com/p1.jpg"}`)
	gotPlain := normalizeFrodoJSON(plain)
	if len(gotPlain) != len(plain) || &gotPlain[0] != &plain[0] {
		t.Fatalf("expected zero-copy fast path for JSON without qnmob")
	}

	withQnmob := []byte(`{"cover_url":"https://qnmob3.doubanio.com/a.jpg","pic":{"large":"https://qnmob12.doubanio.com/b.jpg"}}`)
	gotReplaced := normalizeFrodoJSON(withQnmob)
	want := `{"cover_url":"https://img1.doubanio.com/a.jpg","pic":{"large":"https://img1.doubanio.com/b.jpg"}}`
	if string(gotReplaced) != want {
		t.Fatalf("normalizeFrodoJSON replaced mismatch:\ngot:  %s\nwant: %s", string(gotReplaced), want)
	}
}

func TestPutCachedDetailAmortizedBatchEviction(t *testing.T) {
	t.Run("evicts 10 percent oldest entries in one pass and amortizes subsequent inserts", func(t *testing.T) {
		client := NewClient(nil)
		base := time.Now().Add(30 * time.Minute)

		client.detailCacheMu.Lock()
		client.detailCache = make(map[string]cachedDetail, detailCacheMaxEntries)
		for i := 0; i < detailCacheMaxEntries; i++ {
			id := fmt.Sprintf("id-%04d", i)
			client.detailCache[id] = cachedDetail{
				item:      model.DoubanItem{DoubanID: id, Title: "Title-" + id},
				expiresAt: base.Add(time.Duration(i) * time.Second),
			}
		}
		client.detailCacheMu.Unlock()

		// Inserting one new entry at capacity should evict the oldest detailCacheEvictBatch (10%) entries.
		client.putCachedDetail("new-0000", &model.DoubanItem{DoubanID: "new-0000", Title: "New-0"})

		wantLenAfterBatch := detailCacheMaxEntries - detailCacheEvictBatch + 1
		client.detailCacheMu.RLock()
		gotLen := len(client.detailCache)
		client.detailCacheMu.RUnlock()
		if gotLen != wantLenAfterBatch {
			t.Fatalf("expected cache len %d after batch eviction, got %d", wantLenAfterBatch, gotLen)
		}

		// Oldest 100 entries (id-0000..id-0099) must all be evicted.
		for i := 0; i < detailCacheEvictBatch; i++ {
			id := fmt.Sprintf("id-%04d", i)
			if _, ok := client.getCachedDetail(id); ok {
				t.Fatalf("expected oldest entry %s to be evicted", id)
			}
		}
		// Remaining 900 newer entries (id-0100..id-0999) and the new entry must all be retained.
		for i := detailCacheEvictBatch; i < detailCacheMaxEntries; i++ {
			id := fmt.Sprintf("id-%04d", i)
			if _, ok := client.getCachedDetail(id); !ok {
				t.Fatalf("expected newer entry %s to remain cached", id)
			}
		}
		if got, ok := client.getCachedDetail("new-0000"); !ok || got.Title != "New-0" {
			t.Fatalf("expected newly inserted entry to be cached, got ok=%v item=%+v", ok, got)
		}

		// Next (detailCacheEvictBatch - 1) inserts fill back to capacity without evicting any retained entry.
		for i := 1; i < detailCacheEvictBatch; i++ {
			id := fmt.Sprintf("new-%04d", i)
			client.putCachedDetail(id, &model.DoubanItem{DoubanID: id, Title: "New"})
		}
		client.detailCacheMu.RLock()
		gotLen = len(client.detailCache)
		client.detailCacheMu.RUnlock()
		if gotLen != detailCacheMaxEntries {
			t.Fatalf("expected cache len %d after amortized refill, got %d", detailCacheMaxEntries, gotLen)
		}
		if _, ok := client.getCachedDetail(fmt.Sprintf("id-%04d", detailCacheEvictBatch)); !ok {
			t.Fatalf("expected boundary entry id-%04d to remain cached during amortized refill", detailCacheEvictBatch)
		}

		// Updating an existing key at full capacity must NOT trigger eviction.
		client.putCachedDetail("new-0000", &model.DoubanItem{DoubanID: "new-0000", Title: "Updated"})
		client.detailCacheMu.RLock()
		gotLen = len(client.detailCache)
		client.detailCacheMu.RUnlock()
		if gotLen != detailCacheMaxEntries {
			t.Fatalf("expected cache len %d after in-place update, got %d", detailCacheMaxEntries, gotLen)
		}
		if got, ok := client.getCachedDetail("new-0000"); !ok || got.Title != "Updated" {
			t.Fatalf("expected updated value, got ok=%v item=%+v", ok, got)
		}
	})

	t.Run("sweeps expired entries before evicting live entries", func(t *testing.T) {
		client := NewClient(nil)
		now := time.Now()
		const expiredCount = 50

		client.detailCacheMu.Lock()
		client.detailCache = make(map[string]cachedDetail, detailCacheMaxEntries)
		for i := 0; i < detailCacheMaxEntries; i++ {
			id := fmt.Sprintf("mix-%04d", i)
			exp := now.Add(time.Hour + time.Duration(i)*time.Second)
			if i < expiredCount {
				exp = now.Add(-time.Minute)
			}
			client.detailCache[id] = cachedDetail{
				item:      model.DoubanItem{DoubanID: id, Title: id},
				expiresAt: exp,
			}
		}
		client.detailCacheMu.Unlock()

		client.putCachedDetail("fresh-1", &model.DoubanItem{DoubanID: "fresh-1", Title: "Fresh"})

		wantLen := detailCacheMaxEntries - expiredCount + 1
		client.detailCacheMu.RLock()
		gotLen := len(client.detailCache)
		client.detailCacheMu.RUnlock()
		if gotLen != wantLen {
			t.Fatalf("expected %d entries after sweeping %d expired + 1 insert, got %d", wantLen, expiredCount, gotLen)
		}
		for i := expiredCount; i < detailCacheMaxEntries; i++ {
			id := fmt.Sprintf("mix-%04d", i)
			if _, ok := client.getCachedDetail(id); !ok {
				t.Fatalf("expected live entry %s to survive expired sweep", id)
			}
		}
	})
}

func TestProxySOCKS5AndLoopbackBypass(t *testing.T) {
	cfgPath := filepath.Join(t.TempDir(), "config.yaml")
	cfgMgr, err := config.NewManager(cfgPath)
	if err != nil {
		t.Fatalf("NewManager failed: %v", err)
	}
	client := NewClient(cfgMgr)
	baseClient := client.getHTTPClient()

	cases := []struct {
		name       string
		proxy      string
		wantScheme string
		wantHost   string
	}{
		{name: "socks5", proxy: "socks5://192.168.1.2:1080", wantScheme: "socks5", wantHost: "192.168.1.2:1080"},
		{name: "socks alias", proxy: "socks://192.168.1.2:1080", wantScheme: "socks5", wantHost: "192.168.1.2:1080"},
		{name: "socks5h with auth", proxy: "socks5h://alice:secret@10.0.0.2:1080", wantScheme: "socks5h", wantHost: "10.0.0.2:1080"},
		{name: "https", proxy: "https://proxy.lan:8443", wantScheme: "https", wantHost: "proxy.lan:8443"},
	}

	remoteReq, _ := http.NewRequest(http.MethodGet, "https://movie.douban.com/subject/1292052/", nil)
	localReq, _ := http.NewRequest(http.MethodGet, "http://127.0.0.1:8080/healthz", nil)

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := cfgMgr.Get()
			cfg.Douban.Proxy = tc.proxy
			if err := cfgMgr.Update(cfg); err != nil {
				t.Fatalf("update proxy %q: %v", tc.proxy, err)
			}
			hc := client.getHTTPClient()
			if hc == nil || hc == baseClient {
				t.Fatalf("expected distinct proxy http.Client for %q", tc.proxy)
			}
			tr, ok := hc.Transport.(*http.Transport)
			if !ok || tr == nil || tr.Proxy == nil {
				t.Fatalf("expected *http.Transport with Proxy func for %q", tc.proxy)
			}
			gotRemote, err := tr.Proxy(remoteReq)
			if err != nil || gotRemote == nil {
				t.Fatalf("Proxy(remote) failed for %q: url=%v err=%v", tc.proxy, gotRemote, err)
			}
			if gotRemote.Scheme != tc.wantScheme || gotRemote.Host != tc.wantHost {
				t.Fatalf("Proxy(remote) = %s://%s, want %s://%s", gotRemote.Scheme, gotRemote.Host, tc.wantScheme, tc.wantHost)
			}
			gotLocal, err := tr.Proxy(localReq)
			if err != nil || gotLocal != nil {
				t.Fatalf("expected loopback bypass for %q, got url=%v err=%v", tc.proxy, gotLocal, err)
			}
		})
	}

	// Unsupported proxy scheme safely falls back to base client without error.
	cfg := cfgMgr.Get()
	cfg.Douban.Proxy = "ftp://192.168.1.2:21"
	if err := cfgMgr.Update(cfg); err != nil {
		t.Fatalf("update invalid proxy: %v", err)
	}
	if hc := client.getHTTPClient(); hc != baseClient {
		t.Fatalf("expected fallback to base client for unsupported proxy scheme")
	}
}

func TestFrodoUnconfiguredFallsBackToWebAndSuggest(t *testing.T) {
	var frodoCalls, webDetailCalls, suggestCalls atomic.Int32
	movieHTML := `<!DOCTYPE html><html><body>
		<div id="content">
			<h1><span property="v:itemreviewed">奥本海默 Oppenheimer</span><span class="year">(2023)</span></h1>
			<div id="mainpic"><img src="https://img1.doubanio.com/view/photo/s_ratio_poster/public/p2895517545.jpg" /></div>
			<div id="info">
				<span class="pl">类型:</span> <span property="v:genre">剧情</span><br/>
				<span class="pl">IMDb:</span> tt15398776<br/>
			</div>
			<strong class="ll rating_num" property="v:average">8.8</strong>
			<span property="v:summary">原子弹之父传记。</span>
		</div>
	</body></html>`

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasPrefix(r.URL.Path, "/api/v2/"):
			frodoCalls.Add(1)
			t.Errorf("unexpected Frodo network call when credentials are unconfigured: %s", r.URL.Path)
			w.WriteHeader(http.StatusInternalServerError)
		case r.URL.Path == "/subject/35593344/":
			webDetailCalls.Add(1)
			_, _ = w.Write([]byte(movieHTML))
		case r.URL.Path == "/j/subject_suggest":
			suggestCalls.Add(1)
			_, _ = w.Write([]byte(`[
				{"id":"35593344","title":"奥本海默","sub_title":"Oppenheimer","year":"2023","type":"movie","img":"https://img1.doubanio.com/p1.jpg","episode":""}
			]`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	// No WithFrodoCredentials and no config Frodo fields -> skips Frodo without network calls.
	client := NewClient(nil, WithHTTPClient(srv.Client()), WithBaseURLs(srv.URL, srv.URL))
	ctx := context.Background()

	det, err := client.GetDetail(ctx, "35593344")
	if err != nil {
		t.Fatalf("GetDetail fallback failed: %v", err)
	}
	if det == nil || det.Title != "奥本海默" || det.OriginalTitle != "Oppenheimer" || det.IMDbID != "tt15398776" {
		t.Fatalf("unexpected GetDetail fallback result: %+v", det)
	}

	items, err := client.Search(ctx, "奥本海默")
	if err != nil {
		t.Fatalf("Search fallback failed: %v", err)
	}
	if len(items) != 1 || items[0].DoubanID != "35593344" || items[0].Title != "奥本海默" {
		t.Fatalf("unexpected Search fallback result: %+v", items)
	}

	if frodoCalls.Load() != 0 {
		t.Fatalf("expected 0 Frodo calls when unconfigured, got %d", frodoCalls.Load())
	}
	if webDetailCalls.Load() != 1 || suggestCalls.Load() != 1 {
		t.Fatalf("expected 1 web detail and 1 suggest call, got web=%d suggest=%d", webDetailCalls.Load(), suggestCalls.Load())
	}
}

func TestFrodoCredentialsFromConfig(t *testing.T) {
	var gotKey, gotSig, gotReferer string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v2/movie/35593344" {
			gotKey = r.URL.Query().Get("apiKey")
			gotSig = r.URL.Query().Get("_sig")
			gotReferer = r.Header.Get("Referer")
			_, _ = w.Write([]byte(`{"id":"35593344","title":"奥本海默","year":"2023","type":"movie"}`))
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()

	cfgMgr, err := config.NewManager(filepath.Join(t.TempDir(), "config.yaml"))
	if err != nil {
		t.Fatalf("NewManager failed: %v", err)
	}
	cfg := cfgMgr.Get()
	cfg.Douban.FrodoAPIKey = "cfg-frodo-key"
	cfg.Douban.FrodoAPISecret = "cfg-frodo-secret"
	cfg.Douban.FrodoReferer = "https://example.invalid/cfg-frodo"
	if err := cfgMgr.Update(cfg); err != nil {
		t.Fatalf("Update failed: %v", err)
	}

	client := NewClient(cfgMgr, WithHTTPClient(srv.Client()), WithBaseURLs(srv.URL, srv.URL))
	det, err := client.GetDetail(context.Background(), "35593344")
	if err != nil {
		t.Fatalf("GetDetail with config Frodo credentials failed: %v", err)
	}
	if det == nil || det.Title != "奥本海默" {
		t.Fatalf("unexpected detail: %+v", det)
	}
	if gotKey != "cfg-frodo-key" || gotSig == "" || gotReferer != "https://example.invalid/cfg-frodo" {
		t.Fatalf("unexpected Frodo request credentials: key=%q sig=%q referer=%q", gotKey, gotSig, gotReferer)
	}
}

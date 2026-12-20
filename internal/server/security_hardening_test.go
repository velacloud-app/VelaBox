package server

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"velabox/internal/config"
	"velabox/internal/model"
)

func TestTestEndpointsSecretExfiltrationPrevention(t *testing.T) {
	cfgMgr, err := config.NewManager(filepath.Join(t.TempDir(), "config.yaml"))
	if err != nil {
		t.Fatalf("new config manager: %v", err)
	}
	if _, err := cfgMgr.Modify(func(c *config.Config) error {
		c.MTeam.Domain = "https://kp.m-team.cc"
		c.MTeam.APIKey = "saved-mteam-secret"
		c.MTeam.Proxy = "http://alice:mtproxypass@127.0.0.1:7890"

		c.TMDB.Domain = "api.tmdb.org"
		c.TMDB.APIKey = "saved-tmdb-secret"
		c.TMDB.Proxy = "socks5://bob:tmdbproxypass@192.168.1.2:1080"

		c.Fanart.BaseURL = "https://webservice.fanart.tv/v3"
		c.Fanart.APIKey = "saved-fanart-secret"
		c.Fanart.Proxy = "socks5h://carol:fanartproxypass@192.168.1.3:1081"
		return nil
	}); err != nil {
		t.Fatalf("seed config: %v", err)
	}

	mt := &customTesterMTeamMock{mockMTeam: mockMTeam{testOK: true, testMsg: "ok"}}
	tmdb := &stubTMDBTester{}
	fanart := &stubFanartTester{}
	srv := New(cfgMgr, Dependencies{
		MTeam:        mt,
		TMDBTester:   tmdb,
		FanartTester: fanart,
	})
	h := srv.Handler()

	// --- M-Team ---
	mteamExfilCases := []struct {
		name string
		body map[string]any
	}{
		{"changed domain + masked key", map[string]any{"domain": "https://attacker.invalid", "api_key": "***"}},
		{"changed domain + omitted key", map[string]any{"domain": "https://attacker.invalid"}},
		{"scheme downgrade + masked key", map[string]any{"domain": "http://kp.m-team.cc", "api_key": "***"}},
		{"changed proxy + masked key", map[string]any{"proxy": "http://attacker.invalid:8080", "api_key": "***"}},
		{"changed proxy + omitted key", map[string]any{"proxy": "http://attacker.invalid:8080"}},
		{"cleared proxy + masked key", map[string]any{"proxy": "", "api_key": "***"}},
		{"metadata ip domain", map[string]any{"domain": "http://169.254.169.254/latest/meta-data", "api_key": "fresh"}},
		{"link-local ipv6 domain", map[string]any{"domain": "http://[fe80::1]/", "api_key": "fresh"}},
		{"gcp metadata hostname", map[string]any{"domain": "http://metadata.google.internal", "api_key": "fresh"}},
		{"file scheme domain", map[string]any{"domain": "file:///etc/passwd", "api_key": "fresh"}},
		{"ftp scheme domain", map[string]any{"domain": "ftp://example.com", "api_key": "fresh"}},
		{"metadata ip proxy", map[string]any{"proxy": "http://169.254.169.254:80", "api_key": "fresh"}},
	}
	for _, tc := range mteamExfilCases {
		rec := doReq(t, h, http.MethodPost, "/api/v1/mteam/test", tc.body, nil)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("mteam %s: expected 400, got %d body=%s", tc.name, rec.Code, rec.Body.String())
		}
	}
	if mt.overrideCalls != 0 {
		t.Fatalf("expected 0 M-Team override calls across blocked cases, got %d", mt.overrideCalls)
	}

	// M-Team: unchanged domain (case-insensitive + trailing slash) + masked proxy password + "***" restores both secrets.
	recMTUnchanged := doReq(t, h, http.MethodPost, "/api/v1/mteam/test", map[string]any{
		"domain":  "https://KP.M-TEAM.CC/",
		"api_key": "***",
		"proxy":   "http://alice:***@127.0.0.1:7890",
	}, nil)
	if recMTUnchanged.Code != http.StatusOK {
		t.Fatalf("mteam unchanged masked round-trip failed: %d %s", recMTUnchanged.Code, recMTUnchanged.Body.String())
	}
	if mt.lastAPIKey != "saved-mteam-secret" || mt.lastProxy != "http://alice:mtproxypass@127.0.0.1:7890" {
		t.Fatalf("mteam unchanged did not restore secrets: key=%q proxy=%q", mt.lastAPIKey, mt.lastProxy)
	}

	// M-Team: changed domain with explicit empty api_key MUST NOT leak saved key.
	recMTEmpty := doReq(t, h, http.MethodPost, "/api/v1/mteam/test", map[string]any{
		"domain":  "http://127.0.0.1:18080",
		"api_key": "",
	}, nil)
	if recMTEmpty.Code != http.StatusOK || mt.lastAPIKey != "" {
		t.Fatalf("mteam changed domain + empty key must send empty key: status=%d key=%q", recMTEmpty.Code, mt.lastAPIKey)
	}

	// M-Team: changed loopback domain + fresh plaintext key succeeds.
	recMTFresh := doReq(t, h, http.MethodPost, "/api/v1/mteam/test", map[string]any{
		"domain":  "http://127.0.0.1:18080",
		"api_key": "fresh-mt-key",
		"proxy":   "",
	}, nil)
	if recMTFresh.Code != http.StatusOK || mt.lastAPIKey != "fresh-mt-key" || mt.lastDomain != "http://127.0.0.1:18080" {
		t.Fatalf("mteam fresh key on loopback failed: status=%d key=%q domain=%q", recMTFresh.Code, mt.lastAPIKey, mt.lastDomain)
	}

	// --- TMDB ---
	tmdbExfilCases := []struct {
		name string
		body map[string]any
	}{
		{"changed domain + masked key", map[string]any{"domain": "evil.tmdb.invalid", "api_key": "***"}},
		{"changed domain + omitted key", map[string]any{"domain": "evil.tmdb.invalid"}},
		{"changed domain + empty key", map[string]any{"domain": "evil.tmdb.invalid", "api_key": ""}},
		{"changed proxy + masked key", map[string]any{"proxy": "http://evil.proxy:8080", "api_key": "***"}},
		{"changed proxy + omitted key", map[string]any{"proxy": "http://evil.proxy:8080"}},
		{"changed proxy + empty key", map[string]any{"proxy": "http://evil.proxy:8080", "api_key": ""}},
		{"metadata ip domain", map[string]any{"domain": "http://169.254.169.254", "api_key": "fresh"}},
		{"metadata ip image_domain", map[string]any{"image_domain": "http://169.254.169.254", "api_key": "fresh"}},
		{"bad scheme domain", map[string]any{"domain": "gopher://127.0.0.1:70", "api_key": "fresh"}},
	}
	for _, tc := range tmdbExfilCases {
		rec := doReq(t, h, http.MethodPost, "/api/v1/tmdb/test", tc.body, nil)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("tmdb %s: expected 400, got %d body=%s", tc.name, rec.Code, rec.Body.String())
		}
	}
	if tmdb.gotAPIKey != "" {
		t.Fatalf("TMDBTester should not have been called on blocked cases, got %+v", tmdb)
	}

	// TMDB: unchanged target (case/scheme/slash normalized) + masked proxy password + "***" restores both secrets.
	recTMDBSame := doReq(t, h, http.MethodPost, "/api/v1/tmdb/test", map[string]any{
		"domain":  "https://API.TMDB.ORG/",
		"api_key": "***",
		"proxy":   "socks5://bob:***@192.168.1.2:1080",
	}, nil)
	if recTMDBSame.Code != http.StatusOK {
		t.Fatalf("tmdb unchanged masked round-trip failed: %d %s", recTMDBSame.Code, recTMDBSame.Body.String())
	}
	if tmdb.gotAPIKey != "saved-tmdb-secret" || tmdb.gotProxy != "socks5://bob:tmdbproxypass@192.168.1.2:1080" {
		t.Fatalf("tmdb unchanged did not restore secrets: %+v", tmdb)
	}

	// TMDB: changed target + fresh plaintext key succeeds.
	recTMDBFresh := doReq(t, h, http.MethodPost, "/api/v1/tmdb/test", map[string]any{
		"domain":  "http://localhost:19090",
		"api_key": "fresh-tmdb-key",
		"proxy":   "http://127.0.0.1:7890",
	}, nil)
	if recTMDBFresh.Code != http.StatusOK || tmdb.gotAPIKey != "fresh-tmdb-key" || tmdb.gotProxy != "http://127.0.0.1:7890" {
		t.Fatalf("tmdb fresh key failed: status=%d args=%+v", recTMDBFresh.Code, tmdb)
	}

	// --- Fanart ---
	fanartExfilCases := []struct {
		name string
		body map[string]any
	}{
		{"changed base_url + masked key", map[string]any{"base_url": "https://evil.fanart.invalid/v3", "api_key": "***"}},
		{"changed base_url + omitted key", map[string]any{"base_url": "https://evil.fanart.invalid/v3"}},
		{"changed base_url + empty key", map[string]any{"base_url": "https://evil.fanart.invalid/v3", "api_key": ""}},
		{"changed proxy + masked key", map[string]any{"proxy": "http://evil.proxy:8080", "api_key": "***"}},
		{"changed proxy + omitted key", map[string]any{"proxy": "http://evil.proxy:8080"}},
		{"changed proxy + empty key", map[string]any{"proxy": "http://evil.proxy:8080", "api_key": ""}},
		{"metadata ip base_url", map[string]any{"base_url": "http://169.254.169.254/v3", "api_key": "fresh"}},
		{"bad scheme base_url", map[string]any{"base_url": "file:///etc/passwd", "api_key": "fresh"}},
	}
	for _, tc := range fanartExfilCases {
		rec := doReq(t, h, http.MethodPost, "/api/v1/fanart/test", tc.body, nil)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("fanart %s: expected 400, got %d body=%s", tc.name, rec.Code, rec.Body.String())
		}
	}
	if fanart.gotAPIKey != "" {
		t.Fatalf("FanartTester should not have been called on blocked cases, got %+v", fanart)
	}

	// Fanart: unchanged target + masked proxy password + "***" restores both secrets.
	recFanartSame := doReq(t, h, http.MethodPost, "/api/v1/fanart/test", map[string]any{
		"base_url": "https://webservice.fanart.tv/v3/",
		"api_key":  "***",
		"proxy":    "socks5h://carol:***@192.168.1.3:1081",
	}, nil)
	if recFanartSame.Code != http.StatusOK {
		t.Fatalf("fanart unchanged masked round-trip failed: %d %s", recFanartSame.Code, recFanartSame.Body.String())
	}
	if fanart.gotAPIKey != "saved-fanart-secret" || fanart.gotProxy != "socks5h://carol:fanartproxypass@192.168.1.3:1081" {
		t.Fatalf("fanart unchanged did not restore secrets: %+v", fanart)
	}

	// Fanart: changed target + fresh plaintext key succeeds.
	recFanartFresh := doReq(t, h, http.MethodPost, "/api/v1/fanart/test", map[string]any{
		"base_url": "https://custom.fanart.local/v3",
		"api_key":  "fresh-fanart-key",
		"proxy":    "http://127.0.0.1:7890",
	}, nil)
	if recFanartFresh.Code != http.StatusOK || fanart.gotAPIKey != "fresh-fanart-key" || fanart.gotProxy != "http://127.0.0.1:7890" {
		t.Fatalf("fanart fresh key failed: status=%d args=%+v", recFanartFresh.Code, fanart)
	}
}

func TestConfigSecretMaskingURLsAndProxiesRoundTrip(t *testing.T) {
	env := newTestEnv(t)

	const (
		realRSS      = "https://rss.m-team.cc/api/rss/fetch?type=normal&uid=42&sign=REAL_SIGN_999&passkey=REAL_PK_888&apikey=REAL_AK_777"
		realMTProxy  = "http://u1:PASS_MT_1@192.168.1.10:7890"
		realDBProxy  = "https://u2:PASS_DB_2@192.168.1.11:7891"
		realAIProxy  = "socks5://u3:PASS_AI_3@192.168.1.12:1080"
		realTMProxy  = "socks5h://u4:PASS_TM_4@192.168.1.13:1081"
		realBGProxy  = "socks://u5:PASS_BG_5@192.168.1.14:1082"
		realFAProxy  = "http://u6:PASS_FA_6@192.168.1.15:7892"
		realFrodoKey = "FRODO_KEY_ABC"
		realFrodoSec = "FRODO_SEC_XYZ"
	)

	if _, err := env.cfgMgr.Modify(func(c *config.Config) error {
		c.MTeam.RSSURL = realRSS
		c.MTeam.Proxy = realMTProxy
		c.Douban.Proxy = realDBProxy
		c.Douban.FrodoAPIKey = realFrodoKey
		c.Douban.FrodoAPISecret = realFrodoSec
		c.AI.Proxy = realAIProxy
		c.TMDB.Proxy = realTMProxy
		c.Bangumi.Proxy = realBGProxy
		c.Fanart.Proxy = realFAProxy
		return nil
	}); err != nil {
		t.Fatalf("seed config: %v", err)
	}

	h := env.srv.Handler()

	// 1. GET /api/v1/config must redact all query secrets, proxy passwords, and Frodo secrets.
	recGet := doReq(t, h, http.MethodGet, "/api/v1/config", nil, nil)
	if recGet.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/config status=%d body=%s", recGet.Code, recGet.Body.String())
	}
	rawBody := recGet.Body.String()
	for _, secret := range []string{
		"REAL_SIGN_999", "REAL_PK_888", "REAL_AK_777",
		"PASS_MT_1", "PASS_DB_2", "PASS_AI_3", "PASS_TM_4", "PASS_BG_5", "PASS_FA_6",
		realFrodoKey, realFrodoSec,
	} {
		if strings.Contains(rawBody, secret) {
			t.Fatalf("GET /api/v1/config leaked secret %q in body: %s", secret, rawBody)
		}
	}

	var envResp struct {
		Code int           `json:"code"`
		Data config.Config `json:"data"`
	}
	if err := json.Unmarshal(recGet.Body.Bytes(), &envResp); err != nil {
		t.Fatalf("unmarshal config: %v", err)
	}
	got := envResp.Data
	wantMaskedRSS := "https://rss.m-team.cc/api/rss/fetch?type=normal&uid=42&sign=***&passkey=***&apikey=***"
	if got.MTeam.RSSURL != wantMaskedRSS {
		t.Fatalf("unexpected masked mteam.rss_url:\n got=%q\nwant=%q", got.MTeam.RSSURL, wantMaskedRSS)
	}
	if got.MTeam.Proxy != "http://u1:***@192.168.1.10:7890" ||
		got.Douban.Proxy != "https://u2:***@192.168.1.11:7891" ||
		got.AI.Proxy != "socks5://u3:***@192.168.1.12:1080" ||
		got.TMDB.Proxy != "socks5h://u4:***@192.168.1.13:1081" ||
		got.Bangumi.Proxy != "socks://u5:***@192.168.1.14:1082" ||
		got.Fanart.Proxy != "http://u6:***@192.168.1.15:7892" {
		t.Fatalf("unexpected masked proxies: mt=%q db=%q ai=%q tm=%q bg=%q fa=%q",
			got.MTeam.Proxy, got.Douban.Proxy, got.AI.Proxy, got.TMDB.Proxy, got.Bangumi.Proxy, got.Fanart.Proxy)
	}
	if got.Douban.FrodoAPIKey != "***" || got.Douban.FrodoAPISecret != "***" {
		t.Fatalf("expected Frodo secrets masked as ***, got key=%q sec=%q", got.Douban.FrodoAPIKey, got.Douban.FrodoAPISecret)
	}

	// 2. PUT /api/v1/config echoing back the masked config (with an unrelated edit) MUST preserve all real values.
	got.MTeam.LargePackMinGB = 66
	recPut := doReq(t, h, http.MethodPut, "/api/v1/config", got, nil)
	if recPut.Code != http.StatusOK {
		t.Fatalf("PUT /api/v1/config round-trip failed: %d %s", recPut.Code, recPut.Body.String())
	}
	// PUT response itself must ALSO remain masked!
	if strings.Contains(recPut.Body.String(), "REAL_SIGN_999") || strings.Contains(recPut.Body.String(), "PASS_MT_1") {
		t.Fatalf("PUT /api/v1/config response leaked secrets: %s", recPut.Body.String())
	}

	saved := env.cfgMgr.Get()
	if saved.MTeam.LargePackMinGB != 66 {
		t.Fatalf("unrelated edit lost: got %v", saved.MTeam.LargePackMinGB)
	}
	if saved.MTeam.RSSURL != realRSS {
		t.Fatalf("mteam.rss_url corrupted on round-trip: got %q, want %q", saved.MTeam.RSSURL, realRSS)
	}
	if saved.MTeam.Proxy != realMTProxy ||
		saved.Douban.Proxy != realDBProxy ||
		saved.AI.Proxy != realAIProxy ||
		saved.TMDB.Proxy != realTMProxy ||
		saved.Bangumi.Proxy != realBGProxy ||
		saved.Fanart.Proxy != realFAProxy {
		t.Fatalf("proxies corrupted on round-trip: mt=%q db=%q ai=%q tm=%q bg=%q fa=%q",
			saved.MTeam.Proxy, saved.Douban.Proxy, saved.AI.Proxy, saved.TMDB.Proxy, saved.Bangumi.Proxy, saved.Fanart.Proxy)
	}
	if saved.Douban.FrodoAPIKey != realFrodoKey || saved.Douban.FrodoAPISecret != realFrodoSec {
		t.Fatalf("Frodo secrets corrupted on round-trip: key=%q sec=%q", saved.Douban.FrodoAPIKey, saved.Douban.FrodoAPISecret)
	}
}

func TestBrushTaskRSSURLMaskingAndRoundTrip(t *testing.T) {
	env := newTestEnv(t)
	h := env.srv.Handler()

	const (
		origRSS = "https://alice:rsspass@rss.m-team.cc/api/rss/fetch?type=normal&sign=SIGN_SECRET&passkey=PK_SECRET&token=TOK_SECRET&secret=SEC_SECRET&pass=P1&password=P2&auth=AUTH1&key=K1&api_key=AK1&apikey=AK2"
		wantMsk = "https://alice:***@rss.m-team.cc/api/rss/fetch?type=normal&sign=***&passkey=***&token=***&secret=***&pass=***&password=***&auth=***&key=***&api_key=***&apikey=***"
	)

	// 1. POST /api/v1/brush/tasks stores plaintext URL and returns masked URL.
	recCreate := doReq(t, h, http.MethodPost, "/api/v1/brush/tasks", model.BrushTask{
		Name:       "SecretRSS",
		SourceType: "rss",
		RSSURL:     origRSS,
		State:      "Y",
	}, nil)
	if recCreate.Code != http.StatusOK {
		t.Fatalf("POST brush task failed: %d %s", recCreate.Code, recCreate.Body.String())
	}
	if strings.Contains(recCreate.Body.String(), "SIGN_SECRET") || strings.Contains(recCreate.Body.String(), "rsspass") {
		t.Fatalf("POST brush task leaked secret: %s", recCreate.Body.String())
	}
	var createEnv struct {
		Data model.BrushTask `json:"data"`
	}
	if err := json.Unmarshal(recCreate.Body.Bytes(), &createEnv); err != nil {
		t.Fatalf("unmarshal created task: %v", err)
	}
	if createEnv.Data.RSSURL != wantMsk {
		t.Fatalf("POST masked rss_url mismatch:\n got=%q\nwant=%q", createEnv.Data.RSSURL, wantMsk)
	}
	if env.brush.tasks[createEnv.Data.ID].RSSURL != origRSS {
		t.Fatalf("stored rss_url should be plaintext, got %q", env.brush.tasks[createEnv.Data.ID].RSSURL)
	}

	// 2. GET /api/v1/brush/tasks & GET /api/v1/brush/tasks/{id} both mask without mutating store.
	recList := doReq(t, h, http.MethodGet, "/api/v1/brush/tasks", nil, nil)
	if recList.Code != http.StatusOK || strings.Contains(recList.Body.String(), "PK_SECRET") || !strings.Contains(recList.Body.String(), "type=normal") {
		t.Fatalf("GET brush tasks masking failed: %d %s", recList.Code, recList.Body.String())
	}
	recGet := doReq(t, h, http.MethodGet, "/api/v1/brush/tasks/1", nil, nil)
	if recGet.Code != http.StatusOK || strings.Contains(recGet.Body.String(), "TOK_SECRET") || !strings.Contains(recGet.Body.String(), "sign=***") {
		t.Fatalf("GET brush task/1 masking failed: %d %s", recGet.Code, recGet.Body.String())
	}
	if env.brush.tasks[1].RSSURL != origRSS {
		t.Fatalf("GET mutated stored rss_url: got %q", env.brush.tasks[1].RSSURL)
	}

	// 3. PUT /api/v1/brush/tasks/1 echoing back the masked RSSURL preserves real URL in store!
	recPut := doReq(t, h, http.MethodPut, "/api/v1/brush/tasks/1", map[string]any{
		"name":        "SecretRSS-Renamed",
		"source_type": "rss",
		"rss_url":     wantMsk,
		"state":       "S",
	}, nil)
	if recPut.Code != http.StatusOK {
		t.Fatalf("PUT brush task failed: %d %s", recPut.Code, recPut.Body.String())
	}
	if strings.Contains(recPut.Body.String(), "SIGN_SECRET") || strings.Contains(recPut.Body.String(), "rsspass") {
		t.Fatalf("PUT brush task response leaked secret: %s", recPut.Body.String())
	}
	if env.brush.tasks[1].RSSURL != origRSS {
		t.Fatalf("PUT corrupted stored rss_url on masked round-trip: got %q", env.brush.tasks[1].RSSURL)
	}
	if env.brush.tasks[1].Name != "SecretRSS-Renamed" || env.brush.tasks[1].State != "S" {
		t.Fatalf("PUT lost non-secret updates: %+v", env.brush.tasks[1])
	}

	// 4. PUT /api/v1/brush/tasks/1 with a brand new plaintext URL updates store and masks response.
	const newRSS = "https://rss.m-team.cc/api/rss/fetch?type=adult&sign=NEW_SECRET_42"
	recPutNew := doReq(t, h, http.MethodPut, "/api/v1/brush/tasks/1", map[string]any{
		"name":        "SecretRSS-Renamed",
		"source_type": "rss",
		"rss_url":     newRSS,
		"state":       "Y",
	}, nil)
	if recPutNew.Code != http.StatusOK || strings.Contains(recPutNew.Body.String(), "NEW_SECRET_42") {
		t.Fatalf("PUT new rss_url failed or leaked secret: %d %s", recPutNew.Code, recPutNew.Body.String())
	}
	if env.brush.tasks[1].RSSURL != newRSS {
		t.Fatalf("PUT new rss_url not persisted: got %q", env.brush.tasks[1].RSSURL)
	}
}

func TestGlobalCSRFSameOriginAndContentTypeProtection(t *testing.T) {
	env := newTestEnv(t)
	h := env.srv.Handler()

	// Seed a brush task so DELETE/PUT routes have a valid target.
	recSeed := doReq(t, h, http.MethodPost, "/api/v1/brush/tasks", map[string]any{
		"name": "CSRFTarget", "source_type": "mteam_large_pack", "state": "Y",
	}, nil)
	if recSeed.Code != http.StatusOK {
		t.Fatalf("seed brush task failed: %d %s", recSeed.Code, recSeed.Body.String())
	}

	// 1. Cross-site Sec-Fetch-Site and mismatched / null Origin blocked with 403 across POST/PUT/DELETE /api/*.
	mutations := []struct {
		method string
		path   string
		body   string
	}{
		{http.MethodPut, "/api/v1/config", `{"mteam":{"large_pack_min_gb":50}}`},
		{http.MethodPost, "/api/v1/brush/clean", ``},
		{http.MethodPut, "/api/v1/brush/tasks/1", `{"name":"CSRFTarget","source_type":"mteam_large_pack","state":"S"}`},
		{http.MethodDelete, "/api/v1/brush/tasks/1", ``},
	}
	for _, ep := range mutations {
		for _, tc := range []struct {
			name    string
			headers map[string]string
		}{
			{"Sec-Fetch-Site: cross-site", map[string]string{"Sec-Fetch-Site": "cross-site"}},
			{"Sec-Fetch-Site: same-site", map[string]string{"Sec-Fetch-Site": "same-site"}},
			{"mismatched Origin", map[string]string{"Origin": "https://evil.attacker.invalid"}},
			{"Origin: null", map[string]string{"Origin": "null"}},
			{"non-http Origin scheme", map[string]string{"Origin": "javascript://example.com"}},
		} {
			req := httptest.NewRequest(ep.method, ep.path, strings.NewReader(ep.body))
			if ep.body != "" {
				req.Header.Set("Content-Type", "application/json")
			}
			for k, v := range tc.headers {
				req.Header.Set(k, v)
			}
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != http.StatusForbidden {
				t.Fatalf("%s %s (%s): expected 403, got %d body=%s", ep.method, ep.path, tc.name, rec.Code, rec.Body.String())
			}
		}
	}

	// 2. Browser simple-request CSRF with non-JSON Content-Type rejected with 415 (same-origin) or 403 (cross-origin).
	for _, ct := range []string{"text/plain", "text/plain; charset=utf-8", "application/x-www-form-urlencoded"} {
		reqSame := httptest.NewRequest(http.MethodPost, "/api/v1/mteam/test", bytes.NewBufferString(`{"domain":"https://kp.m-team.cc"}`))
		reqSame.Header.Set("Origin", "http://example.com")
		reqSame.Header.Set("Sec-Fetch-Site", "same-origin")
		reqSame.Header.Set("Content-Type", ct)
		recSame := httptest.NewRecorder()
		h.ServeHTTP(recSame, reqSame)
		if recSame.Code != http.StatusUnsupportedMediaType {
			t.Fatalf("same-origin Content-Type=%q: expected 415, got %d body=%s", ct, recSame.Code, recSame.Body.String())
		}

		reqCross := httptest.NewRequest(http.MethodPost, "/api/v1/mteam/test", bytes.NewBufferString(`{"domain":"https://kp.m-team.cc"}`))
		reqCross.Header.Set("Origin", "https://evil.attacker.invalid")
		reqCross.Header.Set("Content-Type", ct)
		recCross := httptest.NewRecorder()
		h.ServeHTTP(recCross, reqCross)
		if recCross.Code != http.StatusForbidden {
			t.Fatalf("cross-origin Content-Type=%q: expected 403, got %d body=%s", ct, recCross.Code, recCross.Body.String())
		}
	}

	// 3. Same-origin browser requests with application/json (or empty body) succeed!
	reqOKJSON := httptest.NewRequest(http.MethodPut, "/api/v1/config", strings.NewReader(`{"mteam":{"large_pack_min_gb":42}}`))
	reqOKJSON.Header.Set("Origin", "http://example.com")
	reqOKJSON.Header.Set("Sec-Fetch-Site", "same-origin")
	reqOKJSON.Header.Set("Content-Type", "application/json; charset=utf-8")
	recOKJSON := httptest.NewRecorder()
	h.ServeHTTP(recOKJSON, reqOKJSON)
	if recOKJSON.Code != http.StatusOK {
		t.Fatalf("same-origin JSON PUT expected 200, got %d body=%s", recOKJSON.Code, recOKJSON.Body.String())
	}

	reqOKEmpty := httptest.NewRequest(http.MethodPost, "/api/v1/brush/clean", nil)
	reqOKEmpty.Header.Set("Origin", "http://example.com")
	reqOKEmpty.Header.Set("Sec-Fetch-Site", "same-origin")
	recOKEmpty := httptest.NewRecorder()
	h.ServeHTTP(recOKEmpty, reqOKEmpty)
	if recOKEmpty.Code != http.StatusOK {
		t.Fatalf("same-origin empty-body POST expected 200, got %d body=%s", recOKEmpty.Code, recOKEmpty.Body.String())
	}

	// 4. Native API clients without Origin / Sec-Fetch-Site continue working seamlessly.
	reqNative := httptest.NewRequest(http.MethodDelete, "/api/v1/brush/tasks/1", nil)
	recNative := httptest.NewRecorder()
	h.ServeHTTP(recNative, reqNative)
	if recNative.Code != http.StatusOK {
		t.Fatalf("native DELETE without Origin expected 200, got %d body=%s", recNative.Code, recNative.Body.String())
	}
}

func TestGlobalSecurityHeaders(t *testing.T) {
	env := newTestEnv(t)
	h := env.srv.Handler()

	assertSecHeaders := func(t *testing.T, label string, rec *httptest.ResponseRecorder) {
		t.Helper()
		if got := rec.Header().Get("X-Content-Type-Options"); got != "nosniff" {
			t.Errorf("%s: X-Content-Type-Options=%q, want nosniff", label, got)
		}
		if got := rec.Header().Get("X-Frame-Options"); got != "SAMEORIGIN" {
			t.Errorf("%s: X-Frame-Options=%q, want SAMEORIGIN", label, got)
		}
		if got := rec.Header().Get("Referrer-Policy"); got != "no-referrer" {
			t.Errorf("%s: Referrer-Policy=%q, want no-referrer", label, got)
		}
	}

	for _, ep := range []struct {
		label  string
		method string
		path   string
		hdr    map[string]string
		want   int
	}{
		{"GET /", http.MethodGet, "/", nil, http.StatusOK},
		{"GET /healthz", http.MethodGet, "/healthz", nil, http.StatusOK},
		{"GET /api/v1/dashboard", http.MethodGet, "/api/v1/dashboard", nil, http.StatusOK},
		{"CSRF 403", http.MethodPost, "/api/v1/brush/clean", map[string]string{"Sec-Fetch-Site": "cross-site"}, http.StatusForbidden},
	} {
		rec := doReq(t, h, ep.method, ep.path, nil, ep.hdr)
		if rec.Code != ep.want {
			t.Fatalf("%s: status=%d, want %d", ep.label, rec.Code, ep.want)
		}
		assertSecHeaders(t, ep.label, rec)
	}

	// Also verify 401 responses carry security headers when server.api_key is configured.
	if _, err := env.cfgMgr.Modify(func(c *config.Config) error {
		c.Server.APIKey = "top-secret-api-key"
		return nil
	}); err != nil {
		t.Fatalf("set api_key: %v", err)
	}
	rec401 := doReq(t, h, http.MethodGet, "/api/v1/dashboard", nil, nil)
	if rec401.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401, got %d", rec401.Code)
	}
	assertSecHeaders(t, "401 Unauthorized", rec401)
}

func TestHealthzSecurityFlagsAndEmbeddedUINoticeBanner(t *testing.T) {
	cases := []struct {
		name              string
		host              string
		apiKey            string
		wantAuthRequired  bool
		wantNonLoopUnauth bool
	}{
		{"0.0.0.0 without api_key", "0.0.0.0", "", false, true},
		{"LAN IP without api_key", "192.168.1.50", "", false, true},
		{"0.0.0.0 with api_key", "0.0.0.0", "secret-key", true, false},
		{"127.0.0.1 without api_key", "127.0.0.1", "", false, false},
		{"localhost without api_key", "localhost", "", false, false},
		{"::1 without api_key", "::1", "", false, false},
	}
	for _, tc := range cases {
		cfgMgr, err := config.NewManager(filepath.Join(t.TempDir(), "config.yaml"))
		if err != nil {
			t.Fatalf("%s: new config manager: %v", tc.name, err)
		}
		if _, err := cfgMgr.Modify(func(c *config.Config) error {
			c.Server.Host = tc.host
			c.Server.APIKey = tc.apiKey
			return nil
		}); err != nil {
			t.Fatalf("%s: modify config: %v", tc.name, err)
		}
		srv := New(cfgMgr, Dependencies{Version: "v1.6.1"})
		rec := doReq(t, srv.Handler(), http.MethodGet, "/healthz", nil, nil)
		if rec.Code != http.StatusOK {
			t.Fatalf("%s: /healthz status=%d", tc.name, rec.Code)
		}
		data := decodeAPIResp(t, rec).Data.(map[string]any)
		if got := data["auth_required"]; got != tc.wantAuthRequired {
			t.Fatalf("%s: auth_required=%v, want %v", tc.name, got, tc.wantAuthRequired)
		}
		if got := data["non_loopback_unauthenticated"]; got != tc.wantNonLoopUnauth {
			t.Fatalf("%s: non_loopback_unauthenticated=%v, want %v", tc.name, got, tc.wantNonLoopUnauth)
		}
	}

	// Verify embedded index.html contains the security notice banner & dismissal hooks.
	htmlStr := string(indexHTML)
	for _, needle := range []string{
		`id="security-notice-banner"`,
		`openSecurityServerSettings()`,
		`dismissSecurityNoticeBanner()`,
		`velabox_sec_banner_dismissed`,
		`non_loopback_unauthenticated`,
	} {
		if !strings.Contains(htmlStr, needle) {
			t.Errorf("embedded UI missing security banner hook %q", needle)
		}
	}
}

package server

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"velabox/internal/config"
)

type stubTMDBTester struct {
	gotDomain      string
	gotImageDomain string
	gotAPIKey      string
	gotProxy       string
}

func (s *stubTMDBTester) TestConnection(_ context.Context, domain, imageDomain, apiKey, proxy string) (bool, string, error) {
	s.gotDomain = domain
	s.gotImageDomain = imageDomain
	s.gotAPIKey = apiKey
	s.gotProxy = proxy
	return true, "TMDB OK", nil
}

type stubFanartTester struct {
	gotBaseURL string
	gotAPIKey  string
	gotProxy   string
}

func (s *stubFanartTester) TestConnection(_ context.Context, baseURL, apiKey, proxy string) (bool, string, error) {
	s.gotBaseURL = baseURL
	s.gotAPIKey = apiKey
	s.gotProxy = proxy
	return true, "Fanart OK", nil
}

func TestConfigProxyValidationFanartMaskingAndConnectivityEndpoints(t *testing.T) {
	cfgPath := filepath.Join(t.TempDir(), "config.yaml")
	cfgMgr, err := config.NewManager(cfgPath)
	if err != nil {
		t.Fatalf("new config manager: %v", err)
	}
	if _, err := cfgMgr.Modify(func(c *config.Config) error {
		c.TMDB.APIKey = "saved-tmdb-secret"
		c.TMDB.Proxy = "socks5://192.168.1.2:1080"
		c.Fanart.APIKey = "saved-fanart-secret"
		return nil
	}); err != nil {
		t.Fatalf("modify config: %v", err)
	}

	tmdbStub := &stubTMDBTester{}
	fanartStub := &stubFanartTester{}
	srv := New(cfgMgr, Dependencies{
		TMDBTester:   tmdbStub,
		FanartTester: fanartStub,
		Version:      "v1.4.0",
	})
	h := srv.Handler()

	// 1. GET /api/v1/config masks fanart.api_key and tmdb.api_key
	getRec := httptest.NewRecorder()
	h.ServeHTTP(getRec, httptest.NewRequest(http.MethodGet, "/api/v1/config", nil))
	if getRec.Code != http.StatusOK {
		t.Fatalf("GET config status=%d body=%s", getRec.Code, getRec.Body.String())
	}
	if strings.Contains(getRec.Body.String(), "saved-fanart-secret") || strings.Contains(getRec.Body.String(), "saved-tmdb-secret") {
		t.Fatalf("GET config leaked secret: %s", getRec.Body.String())
	}

	// 2. PUT /api/v1/config rejects invalid proxy scheme
	badBody := `{"tmdb":{"proxy":"ftp://192.168.1.2:21"}}`
	badRec := httptest.NewRecorder()
	h.ServeHTTP(badRec, httptest.NewRequest(http.MethodPut, "/api/v1/config", bytes.NewBufferString(badBody)))
	if badRec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 on invalid proxy scheme, got %d body=%s", badRec.Code, badRec.Body.String())
	}

	// 3. PUT /api/v1/config accepts http/socks5/socks5h/socks proxies and preserves masked fanart.api_key
	goodBody := `{
		"tmdb":{"api_key":"***","image_domain":"https://img.example.com","proxy":"socks5://192.168.1.2:1080"},
		"douban":{"proxy":"http://192.168.1.2:7890"},
		"bangumi":{"enabled":true,"proxy":"socks://192.168.1.2:1081"},
		"fanart":{"enabled":true,"api_key":"***","proxy":"socks5h://192.168.1.2:1082"},
		"media":{"download_artwork":true}
	}`
	goodRec := httptest.NewRecorder()
	h.ServeHTTP(goodRec, httptest.NewRequest(http.MethodPut, "/api/v1/config", bytes.NewBufferString(goodBody)))
	if goodRec.Code != http.StatusOK {
		t.Fatalf("PUT valid config failed: status=%d body=%s", goodRec.Code, goodRec.Body.String())
	}
	saved := cfgMgr.Get()
	if saved.Fanart.APIKey != "saved-fanart-secret" || saved.TMDB.APIKey != "saved-tmdb-secret" {
		t.Fatalf("masked secrets were not preserved: tmdb=%q fanart=%q", saved.TMDB.APIKey, saved.Fanart.APIKey)
	}
	if saved.TMDB.ImageDomain != "https://img.example.com" || !saved.Media.DownloadArtwork {
		t.Fatalf("new fields not persisted: img=%q dl=%v", saved.TMDB.ImageDomain, saved.Media.DownloadArtwork)
	}

	// 4a. POST /api/v1/tmdb/test refuses sending masked "***" saved key to a different domain/proxy (400)
	tmdbExfilBody, _ := json.Marshal(map[string]string{
		"domain":       "api.custom.tmdb",
		"image_domain": "https://mirror.local",
		"api_key":      "***",
		"proxy":        "socks5://10.0.0.2:1080",
	})
	tExfilRec := httptest.NewRecorder()
	h.ServeHTTP(tExfilRec, httptest.NewRequest(http.MethodPost, "/api/v1/tmdb/test", bytes.NewReader(tmdbExfilBody)))
	if tExfilRec.Code != http.StatusBadRequest {
		t.Fatalf("POST /api/v1/tmdb/test expected 400 on masked key + changed target, got status=%d body=%s", tExfilRec.Code, tExfilRec.Body.String())
	}
	if tmdbStub.gotAPIKey != "" {
		t.Fatalf("TMDBTester must not be invoked on rejected exfiltration request, got %+v", tmdbStub)
	}

	// 4b. POST /api/v1/tmdb/test unmasks *** when domain and proxy match saved config
	tmdbSameTargetBody, _ := json.Marshal(map[string]string{
		"domain":       "api.tmdb.org",
		"image_domain": "https://mirror.local",
		"api_key":      "***",
		"proxy":        "socks5://192.168.1.2:1080",
	})
	tSameRec := httptest.NewRecorder()
	h.ServeHTTP(tSameRec, httptest.NewRequest(http.MethodPost, "/api/v1/tmdb/test", bytes.NewReader(tmdbSameTargetBody)))
	if tSameRec.Code != http.StatusOK {
		t.Fatalf("POST /api/v1/tmdb/test same target status=%d body=%s", tSameRec.Code, tSameRec.Body.String())
	}
	if tmdbStub.gotAPIKey != "saved-tmdb-secret" || tmdbStub.gotProxy != "socks5://192.168.1.2:1080" || tmdbStub.gotImageDomain != "https://mirror.local" {
		t.Fatalf("unexpected tmdb test args on same target: %+v", tmdbStub)
	}

	// 4c. POST /api/v1/tmdb/test forwards unsaved overrides when a fresh plaintext api_key is provided
	tmdbFreshBody, _ := json.Marshal(map[string]string{
		"domain":       "api.custom.tmdb",
		"image_domain": "https://mirror.local",
		"api_key":      "fresh-tmdb-key",
		"proxy":        "socks5://10.0.0.2:1080",
	})
	tRec := httptest.NewRecorder()
	h.ServeHTTP(tRec, httptest.NewRequest(http.MethodPost, "/api/v1/tmdb/test", bytes.NewReader(tmdbFreshBody)))
	if tRec.Code != http.StatusOK {
		t.Fatalf("POST /api/v1/tmdb/test fresh key status=%d body=%s", tRec.Code, tRec.Body.String())
	}
	if tmdbStub.gotAPIKey != "fresh-tmdb-key" || tmdbStub.gotProxy != "socks5://10.0.0.2:1080" || tmdbStub.gotImageDomain != "https://mirror.local" {
		t.Fatalf("unexpected tmdb test args: %+v", tmdbStub)
	}

	// 5. POST /api/v1/fanart/test falls back to TMDB.Proxy when proxy override is empty
	fanartTestBody, _ := json.Marshal(map[string]string{
		"api_key": "***",
		"proxy":   "",
	})
	fRec := httptest.NewRecorder()
	h.ServeHTTP(fRec, httptest.NewRequest(http.MethodPost, "/api/v1/fanart/test", bytes.NewReader(fanartTestBody)))
	if fRec.Code != http.StatusOK {
		t.Fatalf("POST /api/v1/fanart/test status=%d body=%s", fRec.Code, fRec.Body.String())
	}
	if fanartStub.gotAPIKey != "saved-fanart-secret" || fanartStub.gotProxy != "socks5://192.168.1.2:1080" {
		t.Fatalf("unexpected fanart test args: %+v", fanartStub)
	}
}

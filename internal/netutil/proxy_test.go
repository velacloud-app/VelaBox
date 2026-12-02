package netutil

import (
	"net/http"
	"net/url"
	"strings"
	"testing"
)

func TestParseProxyURL(t *testing.T) {
	cases := []struct {
		name       string
		raw        string
		wantNil    bool
		wantErr    bool
		wantScheme string
		wantHost   string
	}{
		{name: "empty", raw: "   ", wantNil: true},
		{name: "http", raw: "http://192.168.1.2:7890", wantScheme: "http", wantHost: "192.168.1.2:7890"},
		{name: "https with auth", raw: "https://user:pass@proxy.lan:8443", wantScheme: "https", wantHost: "proxy.lan:8443"},
		{name: "socks5", raw: "socks5://192.168.1.2:1080", wantScheme: "socks5", wantHost: "192.168.1.2:1080"},
		{name: "socks5h", raw: "socks5h://user:secret@10.0.0.2:1080", wantScheme: "socks5h", wantHost: "10.0.0.2:1080"},
		{name: "socks alias", raw: "socks://192.168.1.2:1080", wantScheme: "socks5", wantHost: "192.168.1.2:1080"},
		{name: "bad scheme", raw: "ftp://192.168.1.2:21", wantErr: true},
		{name: "missing host", raw: "socks5://", wantErr: true},
		{name: "no scheme", raw: "192.168.1.2:7890", wantErr: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			u, err := ParseProxyURL(tc.raw)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected error for %q, got %v", tc.raw, u)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error for %q: %v", tc.raw, err)
			}
			if tc.wantNil {
				if u != nil {
					t.Fatalf("expected nil url, got %v", u)
				}
				return
			}
			if u == nil || u.Scheme != tc.wantScheme || u.Host != tc.wantHost {
				t.Fatalf("got %v, want %s://%s", u, tc.wantScheme, tc.wantHost)
			}
		})
	}
}

func TestProxyFuncLoopbackBypass(t *testing.T) {
	fn, err := ProxyFunc("socks5://192.168.1.2:1080")
	if err != nil || fn == nil {
		t.Fatalf("ProxyFunc failed: nil=%v err=%v", fn == nil, err)
	}
	localReq, _ := http.NewRequest(http.MethodGet, "http://127.0.0.1:8080/test", nil)
	if got, err := fn(localReq); err != nil || got != nil {
		t.Fatalf("expected loopback bypass, got %v err=%v", got, err)
	}
	remoteReq, _ := http.NewRequest(http.MethodGet, "https://image.tmdb.org/t/p/w500/a.jpg", nil)
	got, err := fn(remoteReq)
	if err != nil || got == nil || got.String() != "socks5://192.168.1.2:1080" {
		t.Fatalf("expected proxy for remote host, got %v err=%v", got, err)
	}
}

func TestNormalizeTMDBImageBaseURL(t *testing.T) {
	if got := NormalizeTMDBImageBaseURL(""); got != "https://image.tmdb.org/t/p" {
		t.Fatalf("empty got %q", got)
	}
	if got := NormalizeTMDBImageBaseURL("img.mirror.local"); got != "https://img.mirror.local/t/p" {
		t.Fatalf("bare host got %q", got)
	}
	if got := NormalizeTMDBImageBaseURL("http://192.168.1.9:8080/t/p/"); got != "http://192.168.1.9:8080/t/p" {
		t.Fatalf("already /t/p got %q", got)
	}
}

func TestScrubProxySecret(t *testing.T) {
	got := ScrubProxySecret("socks5://alice:topsecret@192.168.1.2:1080")
	if strings.Contains(got, "topsecret") {
		t.Fatalf("password leaked: %q", got)
	}
	if _, err := url.Parse(got); err != nil {
		t.Fatalf("scrubbed url invalid: %q (%v)", got, err)
	}
}

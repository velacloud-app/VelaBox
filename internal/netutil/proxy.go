package netutil

import (
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// ParseProxyURL parses and validates an optional HTTP, HTTPS, SOCKS5, or SOCKS5h proxy URL.
// Empty input returns (nil, nil). Convenience scheme "socks://" is normalized to "socks5://".
func ParseProxyURL(raw string) (*url.URL, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, nil
	}
	lower := strings.ToLower(trimmed)
	if strings.HasPrefix(lower, "socks://") {
		trimmed = "socks5://" + trimmed[len("socks://"):]
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		return nil, fmt.Errorf("invalid proxy url %q: %w", ScrubProxySecret(raw), err)
	}
	scheme := strings.ToLower(strings.TrimSpace(u.Scheme))
	switch scheme {
	case "http", "https", "socks5", "socks5h":
		u.Scheme = scheme
	default:
		return nil, fmt.Errorf("unsupported proxy scheme %q (expected http, https, socks5, or socks5h)", u.Scheme)
	}
	if strings.TrimSpace(u.Hostname()) == "" || strings.TrimSpace(u.Host) == "" {
		return nil, fmt.Errorf("invalid proxy url %q: missing host", ScrubProxySecret(raw))
	}
	return u, nil
}

// ProxyFunc builds an http.Transport Proxy function for raw, bypassing loopback hosts
// so local services and tests are never accidentally routed through an upstream proxy.
// Empty raw returns (nil, nil).
func ProxyFunc(raw string) (func(*http.Request) (*url.URL, error), error) {
	parsed, err := ParseProxyURL(raw)
	if err != nil || parsed == nil {
		return nil, err
	}
	return func(req *http.Request) (*url.URL, error) {
		if req != nil && req.URL != nil {
			host := strings.ToLower(req.URL.Hostname())
			if host == "127.0.0.1" || host == "localhost" || host == "::1" {
				return nil, nil
			}
		}
		return parsed, nil
	}, nil
}

// ApplyProxyToTransport configures tr.Proxy using ProxyFunc(raw).
// Empty raw clears tr.Proxy to nil (direct connection without env proxy surprises if desired?
// No: preserves Go's ProxyFromEnvironment only when caller leaves tr.Proxy untouched;
// here when raw != "", tr.Proxy is set explicitly).
func ApplyProxyToTransport(tr *http.Transport, raw string) error {
	if tr == nil {
		return nil
	}
	fn, err := ProxyFunc(raw)
	if err != nil {
		return err
	}
	if fn != nil {
		tr.Proxy = fn
	}
	return nil
}

// NewHTTPClient creates an *http.Client configured with the given HTTP/SOCKS5 proxy and timeout.
func NewHTTPClient(proxyStr string, timeout time.Duration) (*http.Client, error) {
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.MaxIdleConns = 32
	tr.MaxIdleConnsPerHost = 8
	tr.IdleConnTimeout = 90 * time.Second
	if err := ApplyProxyToTransport(tr, proxyStr); err != nil {
		return nil, err
	}
	return &http.Client{
		Transport: tr,
		Timeout:   timeout,
	}, nil
}

// NormalizeBaseURL trims whitespace and trailing slashes, prepending https:// if no scheme is given.
func NormalizeBaseURL(raw, fallback string) string {
	s := strings.TrimRight(strings.TrimSpace(raw), "/")
	if s == "" {
		s = strings.TrimRight(strings.TrimSpace(fallback), "/")
	}
	if s == "" {
		return ""
	}
	lower := strings.ToLower(s)
	if !strings.HasPrefix(lower, "http://") && !strings.HasPrefix(lower, "https://") {
		s = "https://" + s
	}
	return s
}

// NormalizeTMDBImageBaseURL normalizes a configured TMDB image domain into a ".../t/p" base URL.
func NormalizeTMDBImageBaseURL(raw string) string {
	base := NormalizeBaseURL(raw, "https://image.tmdb.org")
	if base == "" {
		return "https://image.tmdb.org/t/p"
	}
	if strings.HasSuffix(strings.ToLower(base), "/t/p") {
		return base
	}
	return base + "/t/p"
}

// ScrubProxySecret redacts any password in proxy userinfo for safe error messages and logs.
func ScrubProxySecret(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	u, err := url.Parse(trimmed)
	if err != nil || u.User == nil {
		return trimmed
	}
	if _, hasPass := u.User.Password(); !hasPass {
		return trimmed
	}
	cp := *u
	cp.User = url.UserPassword(u.User.Username(), "***")
	return cp.String()
}

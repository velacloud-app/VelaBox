package webdav

import (
	"encoding/xml"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

type xmlMultistatus struct {
	XMLName   xml.Name      `xml:"DAV: multistatus"`
	Responses []xmlResponse `xml:"DAV: response"`
}

type xmlResponse struct {
	Href     string      `xml:"DAV: href"`
	Propstat xmlPropstat `xml:"DAV: propstat"`
}

type xmlPropstat struct {
	Prop   xmlProp `xml:"DAV: prop"`
	Status string  `xml:"DAV: status"`
}

type xmlProp struct {
	DisplayName      string          `xml:"DAV: displayname"`
	ResourceType     xmlResourceType `xml:"DAV: resourcetype"`
	IsCollection     string          `xml:"DAV: iscollection"`
	GetContentLength string          `xml:"DAV: getcontentlength"`
	GetLastModified  string          `xml:"DAV: getlastmodified"`
	GetETag          string          `xml:"DAV: getetag"`
	GetContentType   string          `xml:"DAV: getcontenttype"`
}

type xmlResourceType struct {
	Collection *struct{} `xml:"DAV: collection"`
}

func setupTestMediaDirs(t *testing.T) (moviesDir, tvDir, downloadsDir string) {
	t.Helper()
	base := t.TempDir()
	moviesDir = filepath.Join(base, "movies")
	tvDir = filepath.Join(base, "tv")
	downloadsDir = filepath.Join(base, "downloads")
	for _, d := range []string{moviesDir, tvDir, downloadsDir} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatalf("mkdir %s: %v", d, err)
		}
	}
	return moviesDir, tvDir, downloadsDir
}

func newOpenHandler(roots []Root, opts ...Option) *Handler {
	return NewHandler("/webdav", func() (bool, string, string, bool, string, []Root) {
		return true, "", "", true, "", roots
	}, opts...)
}

func TestDisabledReturns404(t *testing.T) {
	h := NewHandler("/webdav", func() (bool, string, string, bool, string, []Root) {
		return false, "", "", true, "", nil
	})

	req := httptest.NewRequest(http.MethodOptions, "/webdav/", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("expected 404 when disabled, got %d", rec.Code)
	}
}

func TestOptionsHeaders(t *testing.T) {
	moviesDir, _, _ := setupTestMediaDirs(t)
	h := newOpenHandler([]Root{{Name: "电影", Dir: moviesDir}})

	req := httptest.NewRequest(http.MethodOptions, "/webdav/", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d", rec.Code)
	}
	if got := rec.Header().Get("DAV"); got != "1" {
		t.Fatalf("expected DAV: 1, got %q", got)
	}
	if got := rec.Header().Get("Allow"); got != "OPTIONS, GET, HEAD, PROPFIND" {
		t.Fatalf("expected Allow header, got %q", got)
	}
	if got := rec.Header().Get("MS-Author-Via"); got != "DAV" {
		t.Fatalf("expected MS-Author-Via: DAV, got %q", got)
	}
}

func TestAuthenticationModes(t *testing.T) {
	moviesDir, _, _ := setupTestMediaDirs(t)
	roots := []Root{{Name: "电影", Dir: moviesDir}}

	t.Run("explicit username and password", func(t *testing.T) {
		h := NewHandler("/webdav", func() (bool, string, string, bool, string, []Root) {
			return true, "infuse", "s3cr3t!", true, "api-key-unused", roots
		})

		// No auth -> 401
		req := httptest.NewRequest("PROPFIND", "/webdav/", nil)
		req.Header.Set("Depth", "0")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("expected 401 without creds, got %d", rec.Code)
		}
		if got := rec.Header().Get("WWW-Authenticate"); got != `Basic realm="VelaBox WebDAV"` {
			t.Fatalf("unexpected WWW-Authenticate: %q", got)
		}

		// Wrong password -> 401
		req = httptest.NewRequest("PROPFIND", "/webdav/", nil)
		req.SetBasicAuth("infuse", "wrong")
		rec = httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("expected 401 with wrong password, got %d", rec.Code)
		}

		// Wrong username -> 401
		req = httptest.NewRequest("PROPFIND", "/webdav/", nil)
		req.SetBasicAuth("other", "s3cr3t!")
		rec = httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("expected 401 with wrong username, got %d", rec.Code)
		}

		// Valid creds -> 207
		req = httptest.NewRequest("PROPFIND", "/webdav/", nil)
		req.Header.Set("Depth", "0")
		req.SetBasicAuth("infuse", "s3cr3t!")
		rec = httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusMultiStatus {
			t.Fatalf("expected 207 with valid creds, got %d", rec.Code)
		}
	})

	t.Run("server API key fallback when not anonymous", func(t *testing.T) {
		h := NewHandler("/webdav", func() (bool, string, string, bool, string, []Root) {
			return true, "", "", false, "server-secret-key", roots
		})

		// Missing auth -> 401
		req := httptest.NewRequest(http.MethodOptions, "/webdav/", nil)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("expected 401 without creds, got %d", rec.Code)
		}

		// Empty username with right API key -> 401
		req = httptest.NewRequest(http.MethodOptions, "/webdav/", nil)
		req.SetBasicAuth("", "server-secret-key")
		rec = httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("expected 401 with empty username, got %d", rec.Code)
		}

		// Wrong key -> 401
		req = httptest.NewRequest(http.MethodOptions, "/webdav/", nil)
		req.SetBasicAuth("appletv", "bad-key")
		rec = httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("expected 401 with wrong key, got %d", rec.Code)
		}

		// Any non-empty username + matching serverAPIKey -> 200
		req = httptest.NewRequest(http.MethodOptions, "/webdav/", nil)
		req.SetBasicAuth("appletv", "server-secret-key")
		rec = httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200 with valid API key auth, got %d", rec.Code)
		}
	})

	t.Run("anonymous allowed despite server API key", func(t *testing.T) {
		h := NewHandler("/webdav", func() (bool, string, string, bool, string, []Root) {
			return true, "", "", true, "server-secret-key", roots
		})

		req := httptest.NewRequest(http.MethodOptions, "/webdav/", nil)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200 in anonymous mode, got %d", rec.Code)
		}
	})

	t.Run("allow_anonymous false without any credentials or API key fails closed with 401", func(t *testing.T) {
		h := NewHandler("/webdav", func() (bool, string, string, bool, string, []Root) {
			return true, "", "", false, "", roots
		})

		for _, method := range []string{http.MethodOptions, "PROPFIND", http.MethodGet, http.MethodHead} {
			req := httptest.NewRequest(method, "/webdav/", nil)
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != http.StatusUnauthorized {
				t.Fatalf("%s with allow_anonymous=false and empty creds: expected 401, got %d", method, rec.Code)
			}
			if got := rec.Header().Get("WWW-Authenticate"); got != `Basic realm="VelaBox WebDAV"` {
				t.Fatalf("%s: unexpected WWW-Authenticate header: %q", method, got)
			}
		}

		// Even with arbitrary BasicAuth credentials when none are configured -> still 401!
		req := httptest.NewRequest("PROPFIND", "/webdav/", nil)
		req.SetBasicAuth("anyone", "anything")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("expected 401 when no credentials or server API key configured, got %d", rec.Code)
		}
	})
}

func TestWithAuthConfigProviderFastPathSkipsRootsOnAuthFailureAndOptions(t *testing.T) {
	moviesDir, _, _ := setupTestMediaDirs(t)
	var rootsCalls int
	h := NewHandler(
		"/webdav",
		func() (bool, string, string, bool, string, []Root) {
			rootsCalls++
			return true, "u", "p", false, "", []Root{{Name: "movies", Dir: moviesDir}}
		},
		WithAuthConfigProvider(func() (bool, string, string, bool, string) {
			return true, "u", "p", false, ""
		}),
	)

	// 1. Unauthorized -> 401 without calling cfgFn
	req := httptest.NewRequest("PROPFIND", "/webdav/", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401, got %d", rec.Code)
	}
	if rootsCalls != 0 {
		t.Fatalf("expected 0 cfgFn calls on 401, got %d", rootsCalls)
	}

	// 2. Authorized OPTIONS -> 200 without calling cfgFn
	req = httptest.NewRequest(http.MethodOptions, "/webdav/", nil)
	req.SetBasicAuth("u", "p")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on OPTIONS, got %d", rec.Code)
	}
	if rootsCalls != 0 {
		t.Fatalf("expected 0 cfgFn calls on OPTIONS, got %d", rootsCalls)
	}

	// 3. Authorized disallowed method PUT -> 405 without calling cfgFn
	req = httptest.NewRequest(http.MethodPut, "/webdav/movies/a.mkv", nil)
	req.SetBasicAuth("u", "p")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("expected 405 on PUT, got %d", rec.Code)
	}
	if rootsCalls != 0 {
		t.Fatalf("expected 0 cfgFn calls on 405, got %d", rootsCalls)
	}

	// 4. Authorized PROPFIND -> calls cfgFn once
	req = httptest.NewRequest("PROPFIND", "/webdav/", nil)
	req.Header.Set("Depth", "0")
	req.SetBasicAuth("u", "p")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusMultiStatus {
		t.Fatalf("expected 207 on PROPFIND, got %d", rec.Code)
	}
	if rootsCalls != 1 {
		t.Fatalf("expected 1 cfgFn call on PROPFIND, got %d", rootsCalls)
	}
}

func TestReadOnlyRejectsWriteMethods(t *testing.T) {
	moviesDir, _, _ := setupTestMediaDirs(t)
	h := newOpenHandler([]Root{{Name: "电影", Dir: moviesDir}})

	writeMethods := []string{
		http.MethodPut,
		http.MethodDelete,
		http.MethodPost,
		http.MethodPatch,
		"MKCOL",
		"MOVE",
		"COPY",
		"LOCK",
		"UNLOCK",
		"PROPPATCH",
	}
	for _, method := range writeMethods {
		req := httptest.NewRequest(method, "/webdav/电影/test.mkv", strings.NewReader("payload"))
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusMethodNotAllowed {
			t.Fatalf("method %s: expected 405, got %d", method, rec.Code)
		}
		if got := rec.Header().Get("Allow"); got != "OPTIONS, GET, HEAD, PROPFIND" {
			t.Fatalf("method %s: unexpected Allow header %q", method, got)
		}
	}
}

func TestPropfindDepthsAndEncodingAndHiddenExclusion(t *testing.T) {
	moviesDir, tvDir, _ := setupTestMediaDirs(t)
	missingDir := filepath.Join(t.TempDir(), "does-not-exist")

	specialName := "流浪地球 [4K] #1 100% & (HDR).mkv"
	specialContent := "0123456789abcdefghijklmnopqrstuvwxyz"
	if err := os.WriteFile(filepath.Join(moviesDir, specialName), []byte(specialContent), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(moviesDir, "Dr..House.2024.srt"), []byte("1\n00:00:01,000 --> 00:00:02,000\nhi\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	// Hidden file & hidden quarantine folder must be excluded.
	if err := os.WriteFile(filepath.Join(moviesDir, ".DS_Store"), []byte("hidden"), 0o644); err != nil {
		t.Fatal(err)
	}
	quarantineDir := filepath.Join(moviesDir, ".ai-organize-quarantine")
	if err := os.MkdirAll(quarantineDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(quarantineDir, "old.mkv"), []byte("quarantined"), 0o644); err != nil {
		t.Fatal(err)
	}

	roots := []Root{
		{Name: "电影", Dir: moviesDir},
		{Name: "剧集", Dir: tvDir},
		{Name: "教育", Dir: missingDir}, // missing on disk -> gracefully omitted from root listing
	}
	h := newOpenHandler(roots)

	// 1. Depth: infinity -> 403 Forbidden
	req := httptest.NewRequest("PROPFIND", "/webdav/", nil)
	req.Header.Set("Depth", "infinity")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for Depth: infinity, got %d", rec.Code)
	}

	// 2. Invalid Depth -> 400 Bad Request
	req = httptest.NewRequest("PROPFIND", "/webdav/", nil)
	req.Header.Set("Depth", "2")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for invalid Depth, got %d", rec.Code)
	}

	// 3. Virtual root Depth: 0 -> only /webdav/
	req = httptest.NewRequest("PROPFIND", "/webdav/", nil)
	req.Header.Set("Depth", "0")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusMultiStatus {
		t.Fatalf("expected 207, got %d", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/xml; charset=utf-8" {
		t.Fatalf("unexpected Content-Type: %q", ct)
	}
	var ms0 xmlMultistatus
	if err := xml.Unmarshal(rec.Body.Bytes(), &ms0); err != nil {
		t.Fatalf("unmarshal Depth 0 XML: %v\nbody=%s", err, rec.Body.String())
	}
	if len(ms0.Responses) != 1 {
		t.Fatalf("expected 1 response for Depth 0, got %d", len(ms0.Responses))
	}
	if ms0.Responses[0].Href != "/webdav/" {
		t.Fatalf("expected href /webdav/, got %q", ms0.Responses[0].Href)
	}
	if ms0.Responses[0].Propstat.Prop.ResourceType.Collection == nil {
		t.Fatalf("expected collection resourcetype for root")
	}

	// 4. Virtual root Depth: 1 -> /webdav/ + 电影 + 剧集 (omitting missing 教育)
	req = httptest.NewRequest("PROPFIND", "/webdav/", nil)
	req.Header.Set("Depth", "1")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusMultiStatus {
		t.Fatalf("expected 207, got %d", rec.Code)
	}
	var ms1 xmlMultistatus
	if err := xml.Unmarshal(rec.Body.Bytes(), &ms1); err != nil {
		t.Fatalf("unmarshal Depth 1 XML: %v", err)
	}
	if len(ms1.Responses) != 3 {
		t.Fatalf("expected 3 responses (root + 电影 + 剧集), got %d: %+v", len(ms1.Responses), ms1.Responses)
	}
	wantMoviesHref := "/webdav/%E7%94%B5%E5%BD%B1/"
	if ms1.Responses[1].Href != wantMoviesHref {
		t.Fatalf("expected percent-encoded CJK href %q, got %q", wantMoviesHref, ms1.Responses[1].Href)
	}

	// 5. PROPFIND on /webdav/%E7%94%B5%E5%BD%B1/ Depth: 1
	req = httptest.NewRequest("PROPFIND", wantMoviesHref, nil)
	req.Header.Set("Depth", "1")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusMultiStatus {
		t.Fatalf("expected 207 on movies dir, got %d", rec.Code)
	}
	var msMovies xmlMultistatus
	if err := xml.Unmarshal(rec.Body.Bytes(), &msMovies); err != nil {
		t.Fatalf("unmarshal movies XML: %v\nbody=%s", err, rec.Body.String())
	}

	// Expect self + Dr..House.2024.srt + specialName (hidden .DS_Store & .ai-organize-quarantine excluded)
	if len(msMovies.Responses) != 3 {
		t.Fatalf("expected 3 responses (self + 2 visible files), got %d: %+v", len(msMovies.Responses), msMovies.Responses)
	}

	var specialResp *xmlResponse
	for i := range msMovies.Responses {
		resp := &msMovies.Responses[i]
		if strings.HasPrefix(resp.Propstat.Prop.DisplayName, ".") {
			t.Fatalf("hidden entry leaked in PROPFIND: %q", resp.Propstat.Prop.DisplayName)
		}
		if resp.Propstat.Prop.DisplayName == specialName {
			specialResp = resp
		}
	}
	if specialResp == nil {
		t.Fatalf("special file %q not found in PROPFIND responses", specialName)
	}

	wantSpecialHref := "/webdav/%E7%94%B5%E5%BD%B1/%E6%B5%81%E6%B5%AA%E5%9C%B0%E7%90%83%20%5B4K%5D%20%231%20100%25%20%26%20%28HDR%29.mkv"
	if specialResp.Href != wantSpecialHref {
		t.Fatalf("expected encoded href %q, got %q", wantSpecialHref, specialResp.Href)
	}
	if specialResp.Propstat.Prop.IsCollection != "0" {
		t.Fatalf("expected iscollection=0, got %q", specialResp.Propstat.Prop.IsCollection)
	}
	if specialResp.Propstat.Prop.ResourceType.Collection != nil {
		t.Fatalf("regular file must not have collection resourcetype")
	}
	if specialResp.Propstat.Prop.GetContentLength != "36" {
		t.Fatalf("expected content length 36, got %q", specialResp.Propstat.Prop.GetContentLength)
	}
	if specialResp.Propstat.Prop.GetContentType != "video/x-matroska" {
		t.Fatalf("expected video/x-matroska, got %q", specialResp.Propstat.Prop.GetContentType)
	}
	if _, err := time.Parse(http.TimeFormat, specialResp.Propstat.Prop.GetLastModified); err != nil {
		t.Fatalf("getlastmodified not RFC1123 GMT: %q (%v)", specialResp.Propstat.Prop.GetLastModified, err)
	}
	if specialResp.Propstat.Prop.GetETag == "" {
		t.Fatalf("expected non-empty getetag")
	}

	// 6. Round-trip GET using the exact <D:href> returned by PROPFIND!
	req = httptest.NewRequest(http.MethodGet, specialResp.Href, nil)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("round-trip GET on href %q failed: status=%d body=%s", specialResp.Href, rec.Code, rec.Body.String())
	}
	if rec.Body.String() != specialContent {
		t.Fatalf("round-trip body mismatch: got %q, want %q", rec.Body.String(), specialContent)
	}

	// 7. Direct access to hidden file or quarantine folder -> 404
	for _, hiddenPath := range []string{
		"/webdav/%E7%94%B5%E5%BD%B1/.DS_Store",
		"/webdav/%E7%94%B5%E5%BD%B1/.ai-organize-quarantine/old.mkv",
	} {
		req = httptest.NewRequest(http.MethodGet, hiddenPath, nil)
		rec = httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusNotFound {
			t.Fatalf("expected 404 for hidden path %q, got %d", hiddenPath, rec.Code)
		}
	}
}

func TestGetRange206AndStreamHooksAndMIMETypes(t *testing.T) {
	moviesDir, _, _ := setupTestMediaDirs(t)
	payload := "ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
	videoPath := filepath.Join(moviesDir, "sample.mkv")
	if err := os.WriteFile(videoPath, []byte(payload), 0o644); err != nil {
		t.Fatal(err)
	}

	extraFiles := map[string]string{
		"clip.mp4":   "video/mp4",
		"clip.webm":  "video/webm",
		"clip.mov":   "video/quicktime",
		"sub.srt":    "application/x-subrip",
		"sub.ass":    "text/x-ssa",
		"sub.vtt":    "text/vtt; charset=utf-8",
		"movie.nfo":  "application/xml; charset=utf-8",
		"poster.jpg": "image/jpeg",
		"logo.png":   "image/png",
	}
	for name := range extraFiles {
		if err := os.WriteFile(filepath.Join(moviesDir, name), []byte("data"), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	var (
		mu       sync.Mutex
		started  []string
		ended    []string
		inFlight int
	)
	var h *Handler
	h = newOpenHandler([]Root{{Name: "movies", Dir: moviesDir}}, WithStreamHook(ActiveStreamHook{
		OnStreamStart: func(path string) {
			mu.Lock()
			defer mu.Unlock()
			started = append(started, path)
			inFlight = h.ActiveStreams()
		},
		OnStreamEnd: func(path string) {
			mu.Lock()
			defer mu.Unlock()
			ended = append(ended, path)
		},
	}))

	// Range request -> 206 Partial Content
	req := httptest.NewRequest(http.MethodGet, "/webdav/movies/sample.mkv", nil)
	req.Header.Set("Range", "bytes=5-14")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusPartialContent {
		t.Fatalf("expected 206 Partial Content, got %d", rec.Code)
	}
	if rec.Body.String() != payload[5:15] {
		t.Fatalf("range body mismatch: got %q, want %q", rec.Body.String(), payload[5:15])
	}
	if got := rec.Header().Get("Content-Range"); got != "bytes 5-14/36" {
		t.Fatalf("unexpected Content-Range: %q", got)
	}
	if got := rec.Header().Get("Content-Type"); got != "video/x-matroska" {
		t.Fatalf("unexpected Content-Type: %q", got)
	}

	mu.Lock()
	if len(started) != 1 || started[0] != videoPath {
		t.Fatalf("expected OnStreamStart(%q), got %v", videoPath, started)
	}
	if len(ended) != 1 || ended[0] != videoPath {
		t.Fatalf("expected OnStreamEnd(%q), got %v", videoPath, ended)
	}
	if inFlight != 1 {
		t.Fatalf("expected ActiveStreams=1 during stream, got %d", inFlight)
	}
	mu.Unlock()
	if got := h.ActiveStreams(); got != 0 {
		t.Fatalf("expected ActiveStreams=0 after stream finished, got %d", got)
	}

	// HEAD must not fire stream hooks and must return empty body with Content-Length
	req = httptest.NewRequest(http.MethodHead, "/webdav/movies/sample.mkv", nil)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("HEAD expected 200, got %d", rec.Code)
	}
	if rec.Body.Len() != 0 {
		t.Fatalf("HEAD must have empty body, got %d bytes", rec.Body.Len())
	}
	if rec.Header().Get("Content-Length") != "36" {
		t.Fatalf("HEAD expected Content-Length 36, got %q", rec.Header().Get("Content-Length"))
	}
	mu.Lock()
	if len(started) != 1 {
		t.Fatalf("HEAD should not trigger OnStreamStart, count=%d", len(started))
	}
	mu.Unlock()

	// Verify MIME types for all required extensions
	for name, wantCT := range extraFiles {
		req = httptest.NewRequest(http.MethodHead, "/webdav/movies/"+name, nil)
		rec = httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("%s HEAD got %d", name, rec.Code)
		}
		if got := rec.Header().Get("Content-Type"); got != wantCT {
			t.Fatalf("%s: expected Content-Type %q, got %q", name, wantCT, got)
		}
	}
}

func TestDirectoryHTMLIndexEscaping(t *testing.T) {
	moviesDir, _, _ := setupTestMediaDirs(t)
	xssName := `<img src=x onerror=alert(1)>.mkv`
	if err := os.WriteFile(filepath.Join(moviesDir, xssName), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(moviesDir, ".hidden.mkv"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}

	h := newOpenHandler([]Root{{Name: "movies", Dir: moviesDir}})
	req := httptest.NewRequest(http.MethodGet, "/webdav/movies/", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 for dir GET, got %d", rec.Code)
	}
	body := rec.Body.String()
	if strings.Contains(body, "<img ") {
		t.Fatalf("unescaped HTML in directory index: %s", body)
	}
	if !strings.Contains(body, "&lt;img src=x onerror=alert(1)&gt;.mkv") {
		t.Fatalf("expected escaped filename in HTML index: %s", body)
	}
	if strings.Contains(body, ".hidden.mkv") {
		t.Fatalf("hidden file leaked in directory HTML index")
	}
}

func TestPathTraversalAndSymlinkSecurity(t *testing.T) {
	moviesDir, _, downloadsDir := setupTestMediaDirs(t)
	outsideDir := t.TempDir()
	secretFile := filepath.Join(outsideDir, "secret.txt")
	if err := os.WriteFile(secretFile, []byte("TOP_SECRET"), 0o644); err != nil {
		t.Fatal(err)
	}

	// Simulated /config DataDir (even if placed inside downloadsDir, denied roots MUST win!)
	configDir := filepath.Join(downloadsDir, "config")
	if err := os.MkdirAll(configDir, 0o755); err != nil {
		t.Fatal(err)
	}
	configSecret := filepath.Join(configDir, "velabox.yaml")
	if err := os.WriteFile(configSecret, []byte("api_key: SUPER_SECRET_CONFIG_KEY"), 0o644); err != nil {
		t.Fatal(err)
	}

	// Legitimate organizer softlink: regular file in moviesDir pointing to downloadsDir
	realMedia := filepath.Join(downloadsDir, "Softlinked.Movie.2025.mkv")
	mediaData := "REAL_SOFTLINK_VIDEO_DATA"
	if err := os.WriteFile(realMedia, []byte(mediaData), 0o644); err != nil {
		t.Fatal(err)
	}
	softlinkPath := filepath.Join(moviesDir, "Softlinked.Movie.2025.mkv")
	if err := os.Symlink(realMedia, softlinkPath); err != nil {
		t.Fatalf("symlink file: %v", err)
	}

	// Malicious regular-file symlink pointing to denied /config/velabox.yaml
	evilConfigLink := filepath.Join(moviesDir, "leak-config.yaml")
	if err := os.Symlink(configSecret, evilConfigLink); err != nil {
		t.Fatalf("symlink config: %v", err)
	}

	// Malicious regular-file symlink pointing to outsideDir/secret.txt (outside allowed roots)
	evilOutsideFileLink := filepath.Join(moviesDir, "leak-outside.txt")
	if err := os.Symlink(secretFile, evilOutsideFileLink); err != nil {
		t.Fatalf("symlink outside file: %v", err)
	}

	// Malicious directory symlink escaping rootDir
	evilDirLink := filepath.Join(moviesDir, "escape-dir")
	if err := os.Symlink(outsideDir, evilDirLink); err != nil {
		t.Fatalf("symlink dir: %v", err)
	}

	// 0. Default handler WITHOUT WithAllowedSymlinkRoots rejects symlinks outside WebDAV roots!
	defaultHandler := newOpenHandler([]Root{{Name: "movies", Dir: moviesDir}})
	for _, path := range []string{
		"/webdav/movies/Softlinked.Movie.2025.mkv",
		"/webdav/movies/leak-config.yaml",
		"/webdav/movies/leak-outside.txt",
	} {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		rec := httptest.NewRecorder()
		defaultHandler.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("default symlink policy on %s: expected 403, got %d", path, rec.Code)
		}
	}

	// Configure allowed symlink roots (moviesDir + downloadsDir) with denied root (configDir).
	h := newOpenHandler(
		[]Root{{Name: "movies", Dir: moviesDir}},
		WithAllowedSymlinkRoots(func() ([]string, []string) {
			return []string{moviesDir, downloadsDir}, []string{configDir}
		}),
	)

	// 1. Various path traversal & malicious symlink vectors MUST be rejected with 403
	traversalReqBuilders := []struct {
		name string
		req  *http.Request
	}{
		{
			name: "dotdot after prefix",
			req:  &http.Request{Method: http.MethodGet, URL: &url.URL{Path: "/webdav/../etc/passwd"}},
		},
		{
			name: "dotdot inside root",
			req:  &http.Request{Method: http.MethodGet, URL: &url.URL{Path: "/webdav/movies/../../etc/passwd"}},
		},
		{
			name: "encoded dotdot in RawPath",
			req:  &http.Request{Method: http.MethodGet, URL: &url.URL{Path: "/webdav/movies/../../etc/passwd", RawPath: "/webdav/movies/%2e%2e/%2e%2e/etc/passwd"}},
		},
		{
			name: "encoded slash traversal",
			req:  &http.Request{Method: http.MethodGet, URL: &url.URL{Path: "/webdav/movies/../../etc/passwd", RawPath: "/webdav/movies/..%2f..%2fetc/passwd"}},
		},
		{
			name: "backslash traversal",
			req:  &http.Request{Method: http.MethodGet, URL: &url.URL{Path: `/webdav/movies/..\..\etc\passwd`}},
		},
		{
			name: "encoded backslash traversal",
			req:  &http.Request{Method: http.MethodGet, URL: &url.URL{Path: `/webdav/movies/..\secret`, RawPath: "/webdav/movies/..%5csecret"}},
		},
		{
			name: "null byte injection",
			req:  &http.Request{Method: http.MethodGet, URL: &url.URL{Path: "/webdav/movies/test\x00.mkv", RawPath: "/webdav/movies/test%00.mkv"}},
		},
		{
			name: "escaping directory symlink direct GET",
			req:  httptest.NewRequest(http.MethodGet, "/webdav/movies/escape-dir/secret.txt", nil),
		},
		{
			name: "escaping directory symlink PROPFIND",
			req:  httptest.NewRequest("PROPFIND", "/webdav/movies/escape-dir/", nil),
		},
		{
			name: "regular-file symlink to denied /config/velabox.yaml GET",
			req:  httptest.NewRequest(http.MethodGet, "/webdav/movies/leak-config.yaml", nil),
		},
		{
			name: "regular-file symlink to denied /config/velabox.yaml HEAD",
			req:  httptest.NewRequest(http.MethodHead, "/webdav/movies/leak-config.yaml", nil),
		},
		{
			name: "regular-file symlink to denied /config/velabox.yaml PROPFIND",
			req:  httptest.NewRequest("PROPFIND", "/webdav/movies/leak-config.yaml", nil),
		},
		{
			name: "regular-file symlink outside allowed roots GET",
			req:  httptest.NewRequest(http.MethodGet, "/webdav/movies/leak-outside.txt", nil),
		},
		{
			name: "regular-file symlink outside allowed roots HEAD",
			req:  httptest.NewRequest(http.MethodHead, "/webdav/movies/leak-outside.txt", nil),
		},
		{
			name: "regular-file symlink outside allowed roots PROPFIND",
			req:  httptest.NewRequest("PROPFIND", "/webdav/movies/leak-outside.txt", nil),
		},
	}

	for _, tc := range traversalReqBuilders {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, tc.req)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("%s: expected 403 Forbidden, got %d (body=%q)", tc.name, rec.Code, rec.Body.String())
		}
		body := rec.Body.String()
		if strings.Contains(body, "TOP_SECRET") || strings.Contains(body, "SUPER_SECRET_CONFIG_KEY") {
			t.Fatalf("%s: leaked secret file content!", tc.name)
		}
	}

	// 2. Malicious symlinks MUST NOT appear in PROPFIND listing or HTML dir listing,
	// while allowed softlinked regular media file MUST appear with real size!
	req := httptest.NewRequest("PROPFIND", "/webdav/movies/", nil)
	req.Header.Set("Depth", "1")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusMultiStatus {
		t.Fatalf("PROPFIND expected 207, got %d", rec.Code)
	}
	var ms xmlMultistatus
	if err := xml.Unmarshal(rec.Body.Bytes(), &ms); err != nil {
		t.Fatalf("unmarshal XML: %v", err)
	}
	foundSoftlink := false
	for _, resp := range ms.Responses {
		switch resp.Propstat.Prop.DisplayName {
		case "escape-dir", "leak-config.yaml", "leak-outside.txt":
			t.Fatalf("disallowed symlink %q leaked in PROPFIND listing", resp.Propstat.Prop.DisplayName)
		case "Softlinked.Movie.2025.mkv":
			foundSoftlink = true
			if resp.Propstat.Prop.GetContentLength != "24" {
				t.Fatalf("expected softlinked file real size 24, got %q", resp.Propstat.Prop.GetContentLength)
			}
		}
	}
	if !foundSoftlink {
		t.Fatalf("expected allowed softlinked media file to appear in PROPFIND listing")
	}

	// HTML listing also omits denied/outside symlinks
	req = httptest.NewRequest(http.MethodGet, "/webdav/movies/", nil)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("HTML listing expected 200, got %d", rec.Code)
	}
	htmlBody := rec.Body.String()
	for _, forbidden := range []string{"escape-dir", "leak-config.yaml", "leak-outside.txt"} {
		if strings.Contains(htmlBody, forbidden) {
			t.Fatalf("disallowed symlink %q leaked in HTML dir listing", forbidden)
		}
	}
	if !strings.Contains(htmlBody, "Softlinked.Movie.2025.mkv") {
		t.Fatalf("expected allowed softlink in HTML dir listing")
	}

	// 3. GET softlinked regular media file succeeds and streams target content
	req = httptest.NewRequest(http.MethodGet, "/webdav/movies/Softlinked.Movie.2025.mkv", nil)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET softlinked file expected 200, got %d", rec.Code)
	}
	got, _ := io.ReadAll(rec.Body)
	if string(got) != mediaData {
		t.Fatalf("softlinked content mismatch: got %q, want %q", string(got), mediaData)
	}
}

package webdav

import (
	"bufio"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/xml"
	"fmt"
	"html"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

var davBufWriterPool = sync.Pool{
	New: func() any {
		return bufio.NewWriterSize(io.Discard, streamBufSize)
	},
}

const (
	davAllowHeader      = "OPTIONS, GET, HEAD, PROPFIND"
	davAuthRealm        = `Basic realm="VelaBox WebDAV"`
	maxPropfindBodySize = 64 << 10 // 64 KiB
	maxDirListEntries   = 50000
	dirReadBatchSize    = 256
	streamBufSize       = 32 << 10 // 32 KiB
)

// Root maps a virtual top-level WebDAV folder name (e.g. "电影", "剧集") to a local directory.
type Root struct {
	Name string
	Dir  string
}

// ConfigProvider supplies live WebDAV settings and virtual root mounts on every request.
type ConfigProvider func() (enabled bool, username, password string, allowAnonymous bool, serverAPIKey string, roots []Root)

// ActiveStreamHook receives lifecycle callbacks when a client starts or finishes
// streaming a media file over WebDAV, enabling Disk Space Guard protection.
type ActiveStreamHook struct {
	OnStreamStart func(path string)
	OnStreamEnd   func(path string)
}

// Option customizes a WebDAV Handler.
type Option func(*Handler)

// WithStreamHook registers optional active stream callbacks.
func WithStreamHook(hook ActiveStreamHook) Option {
	return func(h *Handler) {
		h.streamHook = hook
	}
}

// WithLogger configures a structured logger for the WebDAV handler.
func WithLogger(logger *slog.Logger) Option {
	return func(h *Handler) {
		if logger != nil {
			h.logger = logger
		}
	}
}

// WithAllowedSymlinkRoots restricts where regular-file symlinks may resolve.
// Any resolved symlink target inside denied roots is always rejected; resolved targets
// must reside within at least one allowed root (defaulting to current WebDAV roots).
func WithAllowedSymlinkRoots(fn func() (allowed []string, denied []string)) Option {
	return func(h *Handler) {
		h.symlinkRootsFn = fn
	}
}

// WithAuthConfigProvider registers an optional fast-path provider for WebDAV enablement
// and authentication settings so ServeHTTP can enforce authorization and handle OPTIONS
// before calling ConfigProvider to compute WebDAV roots.
func WithAuthConfigProvider(fn func() (enabled bool, username, password string, allowAnonymous bool, serverAPIKey string)) Option {
	return func(h *Handler) {
		h.authCfgFn = fn
	}
}

// Handler is a strictly read-only RFC 4918 WebDAV server tailored for Infuse, VidHub,
// Apple TV, Kodi, and VLC clients.
type Handler struct {
	prefix         string
	prefixSegments []string
	cfgFn          ConfigProvider
	authCfgFn      func() (enabled bool, username, password string, allowAnonymous bool, serverAPIKey string)
	symlinkRootsFn func() (allowed []string, denied []string)
	streamHook     ActiveStreamHook
	logger         *slog.Logger
	activeStreams  atomic.Int64
	startedAt      time.Time

	policyMu        sync.RWMutex
	policyKey       string
	policyCached    symlinkPolicy
	policyExpiresAt time.Time
}

// NewHandler creates a read-only WebDAV http.Handler mounted at prefix (default "/webdav").
func NewHandler(prefix string, cfgFn ConfigProvider, opts ...Option) *Handler {
	prefix = strings.TrimSpace(prefix)
	if prefix == "" {
		prefix = "/webdav"
	}
	if !strings.HasPrefix(prefix, "/") {
		prefix = "/" + prefix
	}
	prefix = strings.TrimRight(prefix, "/")
	if prefix == "" {
		prefix = "/"
	}

	var prefixSegs []string
	if prefix != "/" {
		for _, seg := range strings.Split(strings.Trim(prefix, "/"), "/") {
			if seg != "" {
				prefixSegs = append(prefixSegs, seg)
			}
		}
	}

	h := &Handler{
		prefix:         prefix,
		prefixSegments: prefixSegs,
		cfgFn:          cfgFn,
		logger:         slog.Default(),
		startedAt:      time.Now().UTC().Truncate(time.Second),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(h)
		}
	}
	return h
}

// ActiveStreams returns the number of currently active WebDAV file GET streams.
func (h *Handler) ActiveStreams() int {
	if h == nil {
		return 0
	}
	n := h.activeStreams.Load()
	if n < 0 {
		return 0
	}
	return int(n)
}

// ServeHTTP handles WebDAV requests strictly in read-only mode.
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if h == nil || (h.cfgFn == nil && h.authCfgFn == nil) {
		http.NotFound(w, r)
		return
	}

	var (
		enabled        bool
		username       string
		password       string
		allowAnonymous bool
		serverAPIKey   string
		rawRoots       []Root
		rootsLoaded    bool
	)
	if h.authCfgFn != nil {
		enabled, username, password, allowAnonymous, serverAPIKey = h.authCfgFn()
	} else {
		enabled, username, password, allowAnonymous, serverAPIKey, rawRoots = h.cfgFn()
		rootsLoaded = true
	}
	if !enabled {
		http.NotFound(w, r)
		return
	}

	if !h.authorize(w, r, username, password, allowAnonymous, strings.TrimSpace(serverAPIKey)) {
		return
	}

	switch r.Method {
	case http.MethodOptions:
		h.handleOptions(w, r)
		return
	case http.MethodGet, http.MethodHead, "PROPFIND":
		// Supported read-only methods; continue below.
	default:
		w.Header().Set("Allow", davAllowHeader)
		http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
		return
	}

	relSegs, status, errMsg := h.parseRequestSegments(r)
	if status != 0 {
		http.Error(w, errMsg, status)
		return
	}

	if !rootsLoaded {
		if h.cfgFn == nil {
			http.NotFound(w, r)
			return
		}
		enabled, _, _, _, _, rawRoots = h.cfgFn()
		if !enabled {
			http.NotFound(w, r)
			return
		}
	}

	roots := sanitizeRoots(rawRoots)
	policy := h.buildSymlinkPolicy(roots)

	if r.Method == "PROPFIND" {
		h.handlePropfind(w, r, roots, relSegs, policy)
		return
	}
	h.handleGetOrHead(w, r, roots, relSegs, policy)
}

func (h *Handler) authorize(w http.ResponseWriter, r *http.Request, username, password string, allowAnonymous bool, serverAPIKey string) bool {
	if username != "" || password != "" {
		u, p, ok := r.BasicAuth()
		uMatch := subtle.ConstantTimeCompare([]byte(u), []byte(username))
		pMatch := subtle.ConstantTimeCompare([]byte(p), []byte(password))
		if !ok || (uMatch&pMatch) != 1 {
			w.Header().Set("WWW-Authenticate", davAuthRealm)
			http.Error(w, "Unauthorized", http.StatusUnauthorized)
			return false
		}
		return true
	}

	if allowAnonymous {
		return true
	}

	if serverAPIKey != "" {
		u, p, ok := r.BasicAuth()
		pMatch := subtle.ConstantTimeCompare([]byte(p), []byte(serverAPIKey))
		if !ok || strings.TrimSpace(u) == "" || pMatch != 1 {
			w.Header().Set("WWW-Authenticate", davAuthRealm)
			http.Error(w, "Unauthorized", http.StatusUnauthorized)
			return false
		}
		return true
	}

	// Fail closed: allow_anonymous is false and no credentials or server API key are configured.
	w.Header().Set("WWW-Authenticate", davAuthRealm)
	http.Error(w, "Unauthorized", http.StatusUnauthorized)
	return false
}

func (h *Handler) handleOptions(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("DAV", "1")
	w.Header().Set("Allow", davAllowHeader)
	w.Header().Set("MS-Author-Via", "DAV")
	w.Header().Set("Content-Length", "0")
	w.WriteHeader(http.StatusOK)
}

// parseRequestSegments extracts decoded relative path segments after the handler prefix
// while strictly rejecting any dot-dot traversal, encoded path separators, backslashes,
// null bytes, or hidden (dot-prefixed) components.
func (h *Handler) parseRequestSegments(r *http.Request) ([]string, int, string) {
	if r == nil || r.URL == nil {
		return nil, http.StatusBadRequest, "Bad Request"
	}

	var allSegs []string
	if r.URL.RawPath != "" {
		for _, rawSeg := range strings.Split(r.URL.RawPath, "/") {
			if rawSeg == "" {
				continue
			}
			dec, err := url.PathUnescape(rawSeg)
			if err != nil {
				return nil, http.StatusBadRequest, "Malformed Path"
			}
			if isUnsafeSegment(dec) {
				return nil, http.StatusForbidden, "Forbidden"
			}
			allSegs = append(allSegs, dec)
		}
	} else {
		for _, seg := range strings.Split(r.URL.Path, "/") {
			if seg == "" {
				continue
			}
			if isUnsafeSegment(seg) {
				return nil, http.StatusForbidden, "Forbidden"
			}
			allSegs = append(allSegs, seg)
		}
	}

	if len(allSegs) < len(h.prefixSegments) {
		return nil, http.StatusNotFound, "Not Found"
	}
	for i, ps := range h.prefixSegments {
		if allSegs[i] != ps {
			return nil, http.StatusNotFound, "Not Found"
		}
	}

	relSegs := allSegs[len(h.prefixSegments):]
	for _, seg := range relSegs {
		if strings.HasPrefix(seg, ".") {
			return nil, http.StatusNotFound, "Not Found"
		}
	}
	return relSegs, 0, ""
}

func isUnsafeSegment(seg string) bool {
	return seg == "." || seg == ".." || strings.ContainsAny(seg, "/\\\x00")
}

func sanitizeRoots(raw []Root) []Root {
	if len(raw) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(raw))
	out := make([]Root, 0, len(raw))
	for _, rt := range raw {
		name := strings.TrimSpace(rt.Name)
		dir := strings.TrimSpace(rt.Dir)
		if name == "" || dir == "" {
			continue
		}
		if strings.HasPrefix(name, ".") || isUnsafeSegment(name) {
			continue
		}
		if _, dup := seen[name]; dup {
			continue
		}
		seen[name] = struct{}{}
		out = append(out, Root{
			Name: name,
			Dir:  filepath.Clean(dir),
		})
	}
	return out
}

type symlinkPolicy struct {
	allowed []string
	denied  []string
}

func normalizeSymlinkRoots(raw []string) []string {
	if len(raw) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(raw)*2)
	out := make([]string, 0, len(raw)*2)
	add := func(p string) {
		p = strings.TrimSpace(p)
		if p == "" {
			return
		}
		clean := filepath.Clean(p)
		if abs, err := filepath.Abs(clean); err == nil {
			clean = filepath.Clean(abs)
		}
		// Never treat filesystem root "/" as an unrestricted symlink root.
		if clean == "" || clean == string(filepath.Separator) {
			return
		}
		if _, ok := seen[clean]; !ok {
			seen[clean] = struct{}{}
			out = append(out, clean)
		}
		if realP, err := filepath.EvalSymlinks(clean); err == nil {
			realP = filepath.Clean(realP)
			if realP != "" && realP != string(filepath.Separator) {
				if _, ok := seen[realP]; !ok {
					seen[realP] = struct{}{}
					out = append(out, realP)
				}
			}
		}
	}
	for _, r := range raw {
		add(r)
	}
	return out
}

func (h *Handler) buildSymlinkPolicy(roots []Root) symlinkPolicy {
	var allowedRaw, deniedRaw []string
	if h.symlinkRootsFn != nil {
		allowedRaw, deniedRaw = h.symlinkRootsFn()
	}
	// Always default/include current WebDAV roots as allowed symlink targets (denied still takes precedence).
	for _, rt := range roots {
		allowedRaw = append(allowedRaw, rt.Dir)
	}

	var kb strings.Builder
	for _, s := range allowedRaw {
		kb.WriteString(s)
		kb.WriteByte('|')
	}
	kb.WriteByte('#')
	for _, s := range deniedRaw {
		kb.WriteString(s)
		kb.WriteByte('|')
	}
	key := kb.String()
	now := time.Now()

	h.policyMu.RLock()
	if h.policyKey == key && now.Before(h.policyExpiresAt) {
		p := h.policyCached
		h.policyMu.RUnlock()
		return p
	}
	h.policyMu.RUnlock()

	p := symlinkPolicy{
		allowed: normalizeSymlinkRoots(allowedRaw),
		denied:  normalizeSymlinkRoots(deniedRaw),
	}
	h.policyMu.Lock()
	h.policyKey = key
	h.policyCached = p
	h.policyExpiresAt = now.Add(5 * time.Second)
	h.policyMu.Unlock()
	return p
}

func (p symlinkPolicy) isDenied(realPath string) bool {
	if realPath == "" || len(p.denied) == 0 {
		return false
	}
	cleanReal := filepath.Clean(realPath)
	if abs, err := filepath.Abs(cleanReal); err == nil {
		cleanReal = filepath.Clean(abs)
	}
	for _, d := range p.denied {
		if isWithinDir(d, cleanReal) {
			return true
		}
	}
	return false
}

func (p symlinkPolicy) allowResolvedTarget(realPath string) bool {
	if realPath == "" {
		return false
	}
	cleanReal := filepath.Clean(realPath)
	if abs, err := filepath.Abs(cleanReal); err == nil {
		cleanReal = filepath.Clean(abs)
	}
	if p.isDenied(cleanReal) {
		return false
	}
	for _, a := range p.allowed {
		if isWithinDir(a, cleanReal) {
			return true
		}
	}
	return false
}

type resolvedTarget struct {
	virtualRoot bool
	diskPath    string
	openPath    string
	evalRoot    string
	info        os.FileInfo
}

func resolveTarget(roots []Root, relSegs []string, policy symlinkPolicy) (resolvedTarget, int) {
	if len(relSegs) == 0 {
		return resolvedTarget{virtualRoot: true}, 0
	}

	rootName := relSegs[0]
	var matched *Root
	for i := range roots {
		if roots[i].Name == rootName {
			matched = &roots[i]
			break
		}
	}
	if matched == nil {
		return resolvedTarget{}, http.StatusNotFound
	}

	cleanRoot := filepath.Clean(matched.Dir)
	rootInfo, err := os.Stat(cleanRoot)
	if err != nil || !rootInfo.IsDir() {
		return resolvedTarget{}, http.StatusNotFound
	}
	evalRoot, err := filepath.EvalSymlinks(cleanRoot)
	if err != nil {
		evalRoot = cleanRoot
	}

	subSegs := relSegs[1:]
	if len(subSegs) == 0 {
		return resolvedTarget{
			diskPath: cleanRoot,
			openPath: cleanRoot,
			evalRoot: evalRoot,
			info:     rootInfo,
		}, 0
	}

	parts := make([]string, 0, len(subSegs)+1)
	parts = append(parts, cleanRoot)
	parts = append(parts, subSegs...)
	target := filepath.Clean(filepath.Join(parts...))

	if !isWithinDir(cleanRoot, target) {
		return resolvedTarget{}, http.StatusForbidden
	}

	// Verify every path component inside cleanRoot:
	// - Hidden components were already rejected above.
	// - Directory symlinks MUST stay within evalRoot and outside denied roots.
	// - Regular-file symlinks MUST resolve via EvalSymlinks outside denied roots and inside allowed roots.
	// - Special files (FIFOs, sockets, device nodes) are rejected.
	cur := cleanRoot
	openPath := target
	var finalInfo os.FileInfo
	for i, seg := range subSegs {
		cur = filepath.Join(cur, seg)
		linfo, err := os.Lstat(cur)
		if err != nil {
			if os.IsNotExist(err) {
				return resolvedTarget{}, http.StatusNotFound
			}
			return resolvedTarget{}, http.StatusForbidden
		}
		isLast := i == len(subSegs)-1
		if linfo.Mode()&os.ModeSymlink != 0 {
			sinfo, err := os.Stat(cur)
			if err != nil {
				if os.IsNotExist(err) {
					return resolvedTarget{}, http.StatusNotFound
				}
				return resolvedTarget{}, http.StatusForbidden
			}
			realCur, err := filepath.EvalSymlinks(cur)
			if err != nil {
				return resolvedTarget{}, http.StatusForbidden
			}
			if !isLast || sinfo.IsDir() {
				if !isWithinDir(evalRoot, realCur) || policy.isDenied(realCur) {
					return resolvedTarget{}, http.StatusForbidden
				}
			} else {
				if !sinfo.Mode().IsRegular() || !policy.allowResolvedTarget(realCur) {
					return resolvedTarget{}, http.StatusForbidden
				}
				openPath = realCur
			}
			finalInfo = sinfo
		} else {
			if isLast && !linfo.IsDir() && !linfo.Mode().IsRegular() {
				return resolvedTarget{}, http.StatusForbidden
			}
			finalInfo = linfo
		}
	}

	return resolvedTarget{
		diskPath: target,
		openPath: openPath,
		evalRoot: evalRoot,
		info:     finalInfo,
	}, 0
}

func isWithinDir(base, target string) bool {
	base = filepath.Clean(base)
	target = filepath.Clean(target)
	rel, err := filepath.Rel(base, target)
	if err != nil {
		return false
	}
	return rel == "." || (rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) && !filepath.IsAbs(rel))
}

type davEntry struct {
	href         string
	displayName  string
	isCollection bool
	size         int64
	modTime      time.Time
	etag         string
	contentType  string
}

func (h *Handler) handlePropfind(w http.ResponseWriter, r *http.Request, roots []Root, relSegs []string, policy symlinkPolicy) {
	if r.Body != nil {
		_, _ = io.Copy(io.Discard, io.LimitReader(r.Body, maxPropfindBodySize))
	}

	depthHeader := strings.ToLower(strings.TrimSpace(r.Header.Get("Depth")))
	var depth int
	switch depthHeader {
	case "0":
		depth = 0
	case "", "1":
		depth = 1
	case "infinity":
		w.Header().Set("Content-Type", "application/xml; charset=utf-8")
		w.WriteHeader(http.StatusForbidden)
		_, _ = io.WriteString(w, `<?xml version="1.0" encoding="utf-8"?><D:error xmlns:D="DAV:"><D:propfind-finite-depth/></D:error>`)
		return
	default:
		http.Error(w, "Invalid Depth header", http.StatusBadRequest)
		return
	}

	res, status := resolveTarget(roots, relSegs, policy)
	if status != 0 {
		http.Error(w, http.StatusText(status), status)
		return
	}

	var dirFile *os.File
	if !res.virtualRoot && res.info.IsDir() && depth == 1 {
		var err error
		dirFile, err = os.Open(res.diskPath)
		if err != nil {
			http.Error(w, "Failed to read directory", http.StatusInternalServerError)
			return
		}
		defer func() { _ = dirFile.Close() }()
	}

	w.Header().Set("Content-Type", "application/xml; charset=utf-8")
	w.WriteHeader(http.StatusMultiStatus)

	bw := davBufWriterPool.Get().(*bufio.Writer)
	bw.Reset(w)
	defer func() {
		bw.Reset(io.Discard)
		davBufWriterPool.Put(bw)
	}()
	_, _ = bw.WriteString(`<?xml version="1.0" encoding="utf-8"?>`)
	_, _ = bw.WriteString(`<D:multistatus xmlns:D="DAV:">`)

	if res.virtualRoot {
		// Stat each root directory once and reuse FileInfo for both rootMod and child emission.
		type statedRoot struct {
			rt   Root
			info os.FileInfo
		}
		stated := make([]statedRoot, 0, len(roots))
		var rootMod time.Time
		for _, rt := range roots {
			if info, err := os.Stat(rt.Dir); err == nil && info.IsDir() {
				stated = append(stated, statedRoot{rt: rt, info: info})
				if mt := info.ModTime().UTC(); mt.After(rootMod) {
					rootMod = mt
				}
			}
		}
		if rootMod.IsZero() {
			rootMod = h.startedAt
		}
		displayName := "webdav"
		if len(h.prefixSegments) > 0 {
			displayName = h.prefixSegments[len(h.prefixSegments)-1]
		}
		_ = writePropfindResponse(bw, davEntry{
			href:         h.buildHref(nil, true),
			displayName:  displayName,
			isCollection: true,
			modTime:      rootMod,
			etag:         virtualRootETag(roots, rootMod),
		})
		if depth == 1 {
			for _, sr := range stated {
				if r.Context().Err() != nil {
					break
				}
				if err := writePropfindResponse(bw, davEntry{
					href:         h.buildHref([]string{sr.rt.Name}, true),
					displayName:  sr.rt.Name,
					isCollection: true,
					modTime:      sr.info.ModTime().UTC(),
					etag:         fileETag(sr.info),
				}); err != nil {
					break
				}
			}
		}
	} else {
		displayName := relSegs[len(relSegs)-1]
		isCol := res.info.IsDir()
		self := davEntry{
			href:         h.buildHref(relSegs, isCol),
			displayName:  displayName,
			isCollection: isCol,
			size:         res.info.Size(),
			modTime:      res.info.ModTime().UTC(),
			etag:         fileETag(res.info),
		}
		if !isCol {
			self.contentType = mediaContentType(displayName)
		}
		if err := writePropfindResponse(bw, self); err == nil && dirFile != nil {
			h.streamDirEntries(r.Context(), dirFile, res.diskPath, res.evalRoot, relSegs, policy, func(e davEntry) error {
				return writePropfindResponse(bw, e)
			})
		}
	}

	_, _ = bw.WriteString(`</D:multistatus>`)
	_ = bw.Flush()
}

func (h *Handler) streamDirEntries(
	ctx context.Context,
	dirFile *os.File,
	dirPath, evalRoot string,
	parentRelSegs []string,
	policy symlinkPolicy,
	emit func(davEntry) error,
) {
	emitted := 0
	childSegs := make([]string, len(parentRelSegs)+1)
	copy(childSegs, parentRelSegs)

	for emitted < maxDirListEntries {
		if ctx != nil && ctx.Err() != nil {
			return
		}
		batch, readErr := dirFile.ReadDir(dirReadBatchSize)
		for _, de := range batch {
			if emitted >= maxDirListEntries {
				return
			}
			if ctx != nil && ctx.Err() != nil {
				return
			}
			name := de.Name()
			if name == "" || strings.HasPrefix(name, ".") || isUnsafeSegment(name) {
				continue
			}

			fullPath := filepath.Join(dirPath, name)
			var info os.FileInfo
			if de.Type()&os.ModeSymlink != 0 {
				sinfo, statErr := os.Stat(fullPath)
				if statErr != nil {
					continue // skip dangling symlink
				}
				realPath, evalErr := filepath.EvalSymlinks(fullPath)
				if evalErr != nil {
					continue
				}
				if sinfo.IsDir() {
					if !isWithinDir(evalRoot, realPath) || policy.isDenied(realPath) {
						continue // skip symlinked dir escaping root or inside denied roots
					}
				} else {
					if !sinfo.Mode().IsRegular() || !policy.allowResolvedTarget(realPath) {
						continue
					}
				}
				info = sinfo
			} else {
				linfo, infoErr := de.Info()
				if infoErr != nil {
					continue
				}
				if !linfo.IsDir() && !linfo.Mode().IsRegular() {
					continue
				}
				info = linfo
			}

			childSegs[len(parentRelSegs)] = name
			isCol := info.IsDir()
			entry := davEntry{
				href:         h.buildHref(childSegs, isCol),
				displayName:  name,
				isCollection: isCol,
				size:         info.Size(),
				modTime:      info.ModTime().UTC(),
				etag:         fileETag(info),
			}
			if !isCol {
				entry.contentType = mediaContentType(name)
			}
			if err := emit(entry); err != nil {
				return
			}
			emitted++
		}
		if readErr != nil {
			// io.EOF or directory read error terminates iteration cleanly.
			return
		}
	}
}

func (h *Handler) handleGetOrHead(w http.ResponseWriter, r *http.Request, roots []Root, relSegs []string, policy symlinkPolicy) {
	res, status := resolveTarget(roots, relSegs, policy)
	if status != 0 {
		http.Error(w, http.StatusText(status), status)
		return
	}

	if res.virtualRoot || res.info.IsDir() {
		h.serveDirectoryHTML(w, r, roots, relSegs, res, policy)
		return
	}

	openPath := res.openPath
	if openPath == "" {
		openPath = res.diskPath
	}
	f, err := os.Open(openPath)
	if err != nil {
		if os.IsNotExist(err) {
			http.NotFound(w, r)
			return
		}
		http.Error(w, "Forbidden", http.StatusForbidden)
		return
	}
	defer func() { _ = f.Close() }()

	stat, err := f.Stat()
	if err != nil || !stat.Mode().IsRegular() {
		http.NotFound(w, r)
		return
	}

	// Clear HTTP server write deadline so multi-hour 4K remux streams never time out.
	rc := http.NewResponseController(w)
	_ = rc.SetWriteDeadline(time.Time{})

	if r.Method == http.MethodGet {
		h.activeStreams.Add(1)
		if h.streamHook.OnStreamStart != nil {
			h.streamHook.OnStreamStart(res.diskPath)
		}
		defer func() {
			h.activeStreams.Add(-1)
			if h.streamHook.OnStreamEnd != nil {
				h.streamHook.OnStreamEnd(res.diskPath)
			}
		}()
	}

	name := filepath.Base(res.diskPath)
	w.Header().Set("Content-Type", mediaContentType(name))
	w.Header().Set("ETag", fileETag(stat))
	http.ServeContent(w, r, name, stat.ModTime(), f)
}

func (h *Handler) serveDirectoryHTML(w http.ResponseWriter, r *http.Request, roots []Root, relSegs []string, res resolvedTarget, policy symlinkPolicy) {
	title := h.prefix
	if len(relSegs) > 0 {
		title = h.prefix + "/" + strings.Join(relSegs, "/")
	}

	var dirFile *os.File
	if !res.virtualRoot {
		var err error
		dirFile, err = os.Open(res.diskPath)
		if err != nil {
			http.Error(w, "Failed to read directory", http.StatusInternalServerError)
			return
		}
		defer func() { _ = dirFile.Close() }()
	}

	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	if r.Method == http.MethodHead {
		return
	}

	bw := davBufWriterPool.Get().(*bufio.Writer)
	bw.Reset(w)
	defer func() {
		bw.Reset(io.Discard)
		davBufWriterPool.Put(bw)
	}()
	_, _ = bw.WriteString("<!doctype html><html><head><meta charset=\"utf-8\"><title>Index of ")
	_, _ = bw.WriteString(html.EscapeString(title))
	_, _ = bw.WriteString("</title></head><body><h1>Index of ")
	_, _ = bw.WriteString(html.EscapeString(title))
	_, _ = bw.WriteString("</h1><ul>")
	if len(relSegs) > 0 {
		parentHref := h.buildHref(relSegs[:len(relSegs)-1], true)
		_, _ = bw.WriteString(`<li><a href="`)
		_, _ = bw.WriteString(html.EscapeString(parentHref))
		_, _ = bw.WriteString(`">../</a></li>`)
	}

	writeItem := func(href, display string) error {
		if _, err := bw.WriteString(`<li><a href="`); err != nil {
			return err
		}
		if _, err := bw.WriteString(html.EscapeString(href)); err != nil {
			return err
		}
		if _, err := bw.WriteString(`">`); err != nil {
			return err
		}
		if _, err := bw.WriteString(html.EscapeString(display)); err != nil {
			return err
		}
		_, err := bw.WriteString(`</a></li>`)
		return err
	}

	if res.virtualRoot {
		for _, rt := range roots {
			if r.Context().Err() != nil {
				break
			}
			info, err := os.Stat(rt.Dir)
			if err != nil || !info.IsDir() {
				continue
			}
			if err := writeItem(h.buildHref([]string{rt.Name}, true), rt.Name+"/"); err != nil {
				break
			}
		}
	} else if dirFile != nil {
		h.streamDirEntries(r.Context(), dirFile, res.diskPath, res.evalRoot, relSegs, policy, func(e davEntry) error {
			display := e.displayName
			if e.isCollection {
				display += "/"
			}
			return writeItem(e.href, display)
		})
	}

	_, _ = bw.WriteString("</ul></body></html>")
	_ = bw.Flush()
}

func (h *Handler) buildHref(relSegs []string, isCollection bool) string {
	total := len(h.prefixSegments) + len(relSegs)
	if total == 0 {
		return "/"
	}
	var b strings.Builder
	for _, seg := range h.prefixSegments {
		b.WriteByte('/')
		b.WriteString(encodePathSegment(seg))
	}
	for _, seg := range relSegs {
		b.WriteByte('/')
		b.WriteString(encodePathSegment(seg))
	}
	if isCollection {
		b.WriteByte('/')
	}
	return b.String()
}

// encodePathSegment percent-encodes a single URI path segment per RFC 3986 unreserved
// characters (ALPHA / DIGIT / "-" / "." / "_" / "~") with uppercase hex digits.
// Preserving "/" is handled by callers joining encoded segments with "/".
func encodePathSegment(seg string) string {
	const hexUpper = "0123456789ABCDEF"
	var b strings.Builder
	b.Grow(len(seg))
	for i := 0; i < len(seg); i++ {
		c := seg[i]
		if isRFC3986Unreserved(c) {
			b.WriteByte(c)
		} else {
			b.WriteByte('%')
			b.WriteByte(hexUpper[c>>4])
			b.WriteByte(hexUpper[c&0x0F])
		}
	}
	return b.String()
}

func isRFC3986Unreserved(c byte) bool {
	return (c >= 'A' && c <= 'Z') ||
		(c >= 'a' && c <= 'z') ||
		(c >= '0' && c <= '9') ||
		c == '-' || c == '.' || c == '_' || c == '~'
}

func writePropfindResponse(w *bufio.Writer, e davEntry) error {
	if _, err := w.WriteString(`<D:response><D:href>`); err != nil {
		return err
	}
	if err := xml.EscapeText(w, []byte(e.href)); err != nil {
		return err
	}
	if _, err := w.WriteString(`</D:href><D:propstat><D:prop><D:displayname>`); err != nil {
		return err
	}
	if err := xml.EscapeText(w, []byte(e.displayName)); err != nil {
		return err
	}
	if _, err := w.WriteString(`</D:displayname>`); err != nil {
		return err
	}

	if e.isCollection {
		if _, err := w.WriteString(`<D:resourcetype><D:collection/></D:resourcetype><D:iscollection>1</D:iscollection>`); err != nil {
			return err
		}
	} else {
		if _, err := w.WriteString(`<D:resourcetype/><D:iscollection>0</D:iscollection><D:getcontentlength>`); err != nil {
			return err
		}
		if _, err := w.WriteString(strconv.FormatInt(e.size, 10)); err != nil {
			return err
		}
		if _, err := w.WriteString(`</D:getcontentlength>`); err != nil {
			return err
		}
	}

	if _, err := w.WriteString(`<D:getlastmodified>`); err != nil {
		return err
	}
	if _, err := w.WriteString(e.modTime.UTC().Format(http.TimeFormat)); err != nil {
		return err
	}
	if _, err := w.WriteString(`</D:getlastmodified>`); err != nil {
		return err
	}

	if e.etag != "" {
		if _, err := w.WriteString(`<D:getetag>`); err != nil {
			return err
		}
		if err := xml.EscapeText(w, []byte(e.etag)); err != nil {
			return err
		}
		if _, err := w.WriteString(`</D:getetag>`); err != nil {
			return err
		}
	}

	if !e.isCollection && e.contentType != "" {
		if _, err := w.WriteString(`<D:getcontenttype>`); err != nil {
			return err
		}
		if err := xml.EscapeText(w, []byte(e.contentType)); err != nil {
			return err
		}
		if _, err := w.WriteString(`</D:getcontenttype>`); err != nil {
			return err
		}
	}

	_, err := w.WriteString(`</D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>`)
	return err
}

func (h *Handler) virtualRootModTime(roots []Root) time.Time {
	var latest time.Time
	for _, rt := range roots {
		if info, err := os.Stat(rt.Dir); err == nil && info.IsDir() {
			if mt := info.ModTime().UTC(); mt.After(latest) {
				latest = mt
			}
		}
	}
	if latest.IsZero() {
		return h.startedAt
	}
	return latest
}

func virtualRootETag(roots []Root, mod time.Time) string {
	h := sha256.New()
	_, _ = fmt.Fprintf(h, "%d:", mod.UnixNano())
	for _, rt := range roots {
		_, _ = fmt.Fprintf(h, "%s=%s;", rt.Name, rt.Dir)
	}
	return `"` + hex.EncodeToString(h.Sum(nil)[:8]) + `"`
}

func fileETag(info os.FileInfo) string {
	return fmt.Sprintf(`"%x-%x"`, info.Size(), info.ModTime().UTC().UnixNano())
}

var mediaMIMETypes = map[string]string{
	".mkv":  "video/x-matroska",
	".mp4":  "video/mp4",
	".m4v":  "video/mp4",
	".webm": "video/webm",
	".mov":  "video/quicktime",
	".avi":  "video/x-msvideo",
	".ts":   "video/mp2t",
	".m2ts": "video/mp2t",
	".mts":  "video/mp2t",
	".wmv":  "video/x-ms-wmv",
	".flv":  "video/x-flv",
	".mpg":  "video/mpeg",
	".mpeg": "video/mpeg",
	".iso":  "application/x-iso9660-image",
	".m3u8": "application/vnd.apple.mpegurl",
	".mp3":  "audio/mpeg",
	".flac": "audio/flac",
	".aac":  "audio/mp4",
	".m4a":  "audio/mp4",
	".ogg":  "audio/ogg",
	".wav":  "audio/wav",
	".srt":  "application/x-subrip",
	".ass":  "text/x-ssa",
	".ssa":  "text/x-ssa",
	".vtt":  "text/vtt; charset=utf-8",
	".sup":  "application/octet-stream",
	".sub":  "text/plain; charset=utf-8",
	".nfo":  "application/xml; charset=utf-8",
	".xml":  "application/xml; charset=utf-8",
	".jpg":  "image/jpeg",
	".jpeg": "image/jpeg",
	".png":  "image/png",
	".webp": "image/webp",
	".gif":  "image/gif",
	".svg":  "image/svg+xml",
	".txt":  "text/plain; charset=utf-8",
	".json": "application/json",
}

func mediaContentType(name string) string {
	ext := strings.ToLower(filepath.Ext(name))
	if ct, ok := mediaMIMETypes[ext]; ok {
		return ct
	}
	if ct := mime.TypeByExtension(ext); ct != "" {
		return ct
	}
	return "application/octet-stream"
}

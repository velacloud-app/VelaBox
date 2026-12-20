package server

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"database/sql"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"mime"
	"net"
	"net/http"
	"net/url"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"velabox/internal/brush"
	"velabox/internal/config"
	"velabox/internal/download"
	"velabox/internal/embyaudit"
	"velabox/internal/model"
	"velabox/internal/netutil"
	"velabox/internal/organizer"
	"velabox/internal/subscribe"
	"velabox/internal/updater"
)

//go:embed ui/index.html
var indexHTML []byte

var (
	indexHTMLGzip []byte
	indexHTMLETag string
)

func init() {
	sum := sha256.Sum256(indexHTML)
	indexHTMLETag = `"` + hex.EncodeToString(sum[:8]) + `"`
	var buf bytes.Buffer
	if gz, err := gzip.NewWriterLevel(&buf, gzip.BestCompression); err == nil {
		if _, wErr := gz.Write(indexHTML); wErr == nil {
			if cErr := gz.Close(); cErr == nil {
				indexHTMLGzip = buf.Bytes()
			}
		}
	}
}

const (
	secretMask          = "***"
	maxJSONBodyBytes    = 4 << 20 // 4 MiB
	maxQueryLimit       = 1000
	maxPageSize         = 200
	maxPaginationPage   = 1_000_000
	gzipMinLength       = 1024
	maxGzipPooledBufCap = 64 << 10  // 64 KiB
	maxJSONPooledBufCap = 256 << 10 // 256 KiB
	qbTorrentsCacheTTL  = 3 * time.Second
	qbTorrentsStaleTTL  = 30 * time.Second
)

var jsonBufPool = sync.Pool{
	New: func() any {
		return bytes.NewBuffer(make([]byte, 0, 4096))
	},
}

func getJSONBuf() *bytes.Buffer {
	buf := jsonBufPool.Get().(*bytes.Buffer)
	buf.Reset()
	return buf
}

func putJSONBuf(buf *bytes.Buffer) {
	if buf == nil || buf.Cap() > maxJSONPooledBufCap {
		return
	}
	buf.Reset()
	jsonBufPool.Put(buf)
}

func gzipBytesBestSpeed(raw []byte) []byte {
	if len(raw) < gzipMinLength {
		return nil
	}
	buf := getJSONBuf()
	defer putJSONBuf(buf)
	gz := gzipWriterPool.Get().(*gzip.Writer)
	gz.Reset(buf)
	_, wErr := gz.Write(raw)
	cErr := gz.Close()
	gz.Reset(io.Discard)
	gzipWriterPool.Put(gz)
	if wErr != nil || cErr != nil || buf.Len() == 0 || buf.Len() >= len(raw) {
		return nil
	}
	out := make([]byte, buf.Len())
	copy(out, buf.Bytes())
	return out
}

func isPrecompressedContentType(ct string) bool {
	if ct == "" {
		return false
	}
	if semi := strings.IndexByte(ct, ';'); semi >= 0 {
		ct = ct[:semi]
	}
	ct = strings.ToLower(strings.TrimSpace(ct))
	if strings.HasPrefix(ct, "image/") && ct != "image/svg+xml" && ct != "image/bmp" {
		return true
	}
	return strings.HasPrefix(ct, "video/") ||
		strings.HasPrefix(ct, "audio/") ||
		ct == "application/gzip" ||
		ct == "application/zip" ||
		ct == "application/zstd" ||
		ct == "application/octet-stream" ||
		ct == "font/woff2"
}

var gzipWriterPool = sync.Pool{
	New: func() any {
		gz, _ := gzip.NewWriterLevel(io.Discard, gzip.BestSpeed)
		return gz
	},
}

var gzipResponseWriterPool = sync.Pool{
	New: func() any {
		return &gzipResponseWriter{
			buf: make([]byte, 0, gzipMinLength),
		}
	},
}

// APIResponse is the standard JSON response envelope for all REST API endpoints.
type APIResponse struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
	Data    any    `json:"data,omitempty"`
}

// PagedResult is the standard pagination envelope returned when page/page_size/paged query params are supplied.
type PagedResult struct {
	Items      any `json:"items"`
	Total      int `json:"total"`
	Page       int `json:"page"`
	PageSize   int `json:"page_size"`
	TotalPages int `json:"total_pages"`
	Stats      any `json:"stats,omitempty"`
}

type dashboardFlight struct {
	done        chan struct{}
	gen         uint64
	payload     []byte
	payloadGzip []byte
	err         error
	waiters     int
	background  bool
	cancel      context.CancelFunc
}

type qbTorrentsFlight struct {
	done       chan struct{}
	gen        uint64
	cat        string
	list       []model.QBTorrent
	err        error
	waiters    int
	background bool
	cancel     context.CancelFunc
}

type embyStatusSnapshot struct {
	ServerName  string
	Counts      *model.EmbyCounts
	CountsError string
}

// Server exposes the REST API and embedded Chinese Web UI.
type Server struct {
	cfgMgr    *config.Manager
	deps      Dependencies
	startedAt time.Time
	handler   http.Handler

	dashCacheMu      sync.Mutex
	dashCacheGen     uint64
	dashCacheAt      time.Time
	dashCachePayload []byte
	dashCacheGzip    []byte
	dashFlight       *dashboardFlight

	qbCacheMu      sync.Mutex
	qbCacheGen     uint64
	qbCacheCat     string
	qbCacheAt      time.Time
	qbCacheList    []model.QBTorrent
	qbCacheFlights map[string]*qbTorrentsFlight

	brushStatsCache    *swrCache[*model.BrushStats]
	qbStatusCache      *swrCache[any]
	embyStatusCache    *swrCache[embyStatusSnapshot]
	storageStatusCache *swrCache[model.StorageGuardStatus]
	largePacksCache    *keyedSWRCache[[]model.MTeamTorrent]

	slowReqThreshold time.Duration

	organizingInFlight atomic.Int32
}

// New constructs a configured HTTP Server wired with cfgMgr and optional module services.
func New(cfgMgr *config.Manager, deps Dependencies) *Server {
	if deps.Version == "" {
		deps.Version = "dev"
	}
	s := &Server{
		cfgMgr:             cfgMgr,
		deps:               deps,
		startedAt:          time.Now(),
		brushStatsCache:    newSWRCache[*model.BrushStats](brushStatsFreshTTL, brushStatsStaleTTL, 6*time.Second),
		qbStatusCache:      newSWRCache[any](qbStatusFreshTTL, qbStatusStaleTTL, 6*time.Second),
		embyStatusCache:    newSWRCache[embyStatusSnapshot](embyStatusFreshTTL, embyStatusStaleTTL, 6*time.Second),
		storageStatusCache: newSWRCache[model.StorageGuardStatus](storageStatusFresh, storageStatusStale, 6*time.Second),
		largePacksCache:    newKeyedSWRCache[[]model.MTeamTorrent](largePacksFreshTTL, largePacksStaleTTL, 15*time.Second, maxLargePacksKeySize),
		slowReqThreshold:   slowRequestThreshold,
	}
	s.handler = s.buildHandler()
	return s
}

// Handler returns the root http.Handler (useful for httptest and custom listeners).
func (s *Server) Handler() http.Handler {
	return s.handler
}

// Start runs the HTTP server until ctx is canceled, then shuts down gracefully.
func (s *Server) Start(ctx context.Context) error {
	cfg := s.getConfigRO()
	host := cfg.Server.Host
	if host == "" {
		host = "0.0.0.0"
	}
	port := cfg.Server.Port
	if port <= 0 {
		port = 3000
	}
	addr := net.JoinHostPort(host, strconv.Itoa(port))

	if s.cfgMgr != nil && s.cfgMgr.APIKey() == "" && !isLoopbackListenHost(host) {
		slog.Warn("security notice: VelaBox is listening on non-loopback address without server.api_key; configure server.api_key before exposing beyond a trusted LAN", "addr", addr)
	}

	reqCtx, reqCancel := context.WithCancel(context.Background())
	defer reqCancel()

	srv := &http.Server{
		Addr:              addr,
		Handler:           s.handler,
		ReadHeaderTimeout: 15 * time.Second,
		ReadTimeout:       60 * time.Second,
		WriteTimeout:      120 * time.Second,
		IdleTimeout:       120 * time.Second,
		BaseContext: func(net.Listener) context.Context {
			return reqCtx
		},
	}

	errCh := make(chan error, 1)
	go func() {
		slog.Info("http server listening", "addr", addr, "version", s.deps.Version)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
			return
		}
		errCh <- nil
	}()

	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
		slog.Info("http server shutting down")
		graceTimer := time.AfterFunc(3*time.Second, reqCancel)
		defer graceTimer.Stop()

		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := srv.Shutdown(shutdownCtx); err != nil {
			slog.Warn("http server graceful shutdown timed out; force closing remaining connections", "err", err)
			reqCancel()
			_ = srv.Close()
			<-errCh
			return nil
		}
		reqCancel()
		return <-errCh
	}
}

func (s *Server) buildHandler() http.Handler {
	mux := http.NewServeMux()

	// Health & embedded UI
	mux.HandleFunc("GET /healthz", s.handleHealthz)
	mux.HandleFunc("GET /{$}", s.handleIndex)
	mux.HandleFunc("GET /index.html", s.handleIndex)

	// Dashboard & Config
	mux.HandleFunc("GET /api/v1/dashboard", s.handleDashboard)
	mux.HandleFunc("GET /api/v1/config", s.handleGetConfig)
	mux.HandleFunc("PUT /api/v1/config", s.handlePutConfig)

	// System Auto-Update
	mux.HandleFunc("GET /api/v1/system/update", s.handleSystemUpdateStatus)
	mux.HandleFunc("POST /api/v1/system/update/check", s.handleSystemUpdateCheck)
	mux.HandleFunc("POST /api/v1/system/update/apply", s.handleSystemUpdateApply)
	mux.HandleFunc("POST /api/v1/system/update/cancel", s.handleSystemUpdateCancel)
	mux.HandleFunc("POST /api/v1/system/update/skip", s.handleSystemUpdateSkip)

	// M-Team
	mux.HandleFunc("GET /api/v1/mteam/test", s.handleMTeamTest)
	mux.HandleFunc("POST /api/v1/mteam/test", s.handleMTeamTest)
	mux.HandleFunc("POST /api/v1/tmdb/test", s.handleTMDBTest)
	mux.HandleFunc("POST /api/v1/fanart/test", s.handleFanartTest)
	mux.HandleFunc("POST /api/v1/mteam/search", s.handleMTeamSearch)
	mux.HandleFunc("POST /api/v1/mteam/download", s.handleMTeamDownload)
	mux.HandleFunc("GET /api/v1/mteam/large-packs", s.handleMTeamLargePacks)
	mux.HandleFunc("GET /api/v1/mteam/large-packs/rss", s.handleMTeamLargePacksRSS)

	// Brush
	mux.HandleFunc("GET /api/v1/brush/tasks", s.handleBrushListTasks)
	mux.HandleFunc("POST /api/v1/brush/tasks", s.handleBrushSaveTask)
	mux.HandleFunc("GET /api/v1/brush/tasks/{id}", s.handleBrushGetTask)
	mux.HandleFunc("PUT /api/v1/brush/tasks/{id}", s.handleBrushUpdateTask)
	mux.HandleFunc("DELETE /api/v1/brush/tasks/{id}", s.handleBrushDeleteTask)
	mux.HandleFunc("POST /api/v1/brush/tasks/{id}/run", s.handleBrushRunTask)
	mux.HandleFunc("POST /api/v1/brush/clean", s.handleBrushClean)
	mux.HandleFunc("GET /api/v1/brush/torrents", s.handleBrushListTorrents)
	mux.HandleFunc("GET /api/v1/brush/stats", s.handleBrushStats)

	// qBittorrent & Downloads
	mux.HandleFunc("GET /api/v1/qb/status", s.handleQBStatus)
	mux.HandleFunc("GET /api/v1/qb/torrents", s.handleQBTorrents)
	mux.HandleFunc("GET /api/v1/qb/tasks", s.handleQBTasks)
	mux.HandleFunc("POST /api/v1/qb/download", s.handleQBDownload)
	mux.HandleFunc("POST /api/v1/qb/torrents/{hash}/{action}", s.handleQBControl)
	mux.HandleFunc("POST /api/v1/qb/sync", s.handleQBSync)
	mux.HandleFunc("POST /api/v1/qb/sync-categories", s.handleQBSyncCategories)
	mux.HandleFunc("POST /api/v1/qb/auto-remove", s.handleQBAutoRemove)

	// Douban & Subscriptions
	mux.HandleFunc("POST /api/v1/douban/sync", s.handleDoubanSync)
	mux.HandleFunc("GET /api/v1/douban/search", s.handleDoubanSearch)
	mux.HandleFunc("GET /api/v1/poster", s.handlePosterProxy)
	mux.HandleFunc("GET /api/v1/subscriptions", s.handleSubList)
	mux.HandleFunc("POST /api/v1/subscriptions", s.handleSubSave)
	mux.HandleFunc("GET /api/v1/subscriptions/{id}/detail", s.handleSubDetail)
	mux.HandleFunc("GET /api/v1/subscriptions/{id}/poster", s.handleSubPoster)
	mux.HandleFunc("PUT /api/v1/subscriptions/{id}", s.handleSubUpdate)
	mux.HandleFunc("DELETE /api/v1/subscriptions/{id}", s.handleSubDelete)
	mux.HandleFunc("POST /api/v1/subscriptions/{id}/search", s.handleSubSearchOne)
	mux.HandleFunc("POST /api/v1/subscriptions/{id}/preview-search", s.handleSubPreviewSearch)
	mux.HandleFunc("POST /api/v1/subscriptions/{id}/download-torrents", s.handleSubDownloadTorrents)
	mux.HandleFunc("POST /api/v1/subscriptions/search-all", s.handleSubSearchAll)
	mux.HandleFunc("GET /api/v1/subscriptions/unavailable", s.handleSubUnavailable)
	mux.HandleFunc("GET /api/v1/subscriptions/history", s.handleSubHistory)
	mux.HandleFunc("POST /api/v1/subscriptions/history/{id}/resubscribe", s.handleSubResubscribe)
	mux.HandleFunc("DELETE /api/v1/subscriptions/history/{id}", s.handleSubDeleteHistory)

	// Emby
	mux.HandleFunc("GET /api/v1/emby/status", s.handleEmbyStatus)
	mux.HandleFunc("GET /api/v1/emby/libraries", s.handleEmbyLibraries)
	mux.HandleFunc("GET /api/v1/emby/items", s.handleEmbyItems)
	mux.HandleFunc("POST /api/v1/emby/sync", s.handleEmbySync)
	mux.HandleFunc("POST /api/v1/emby/refresh", s.handleEmbyRefresh)

	// Emby AI Library Audit, Unrecognized Organize, M-Team Supplement & Education Organization
	mux.HandleFunc("GET /api/v1/emby/analysis", s.handleEmbyAnalysisLatest)
	mux.HandleFunc("GET /api/v1/emby/analysis/status", s.handleEmbyAnalysisStatus)
	mux.HandleFunc("POST /api/v1/emby/analysis/run", s.handleEmbyAnalysisRun)
	mux.HandleFunc("POST /api/v1/emby/analysis/mteam-check", s.handleEmbyAnalysisMTeamCheck)
	mux.HandleFunc("POST /api/v1/emby/analysis/supplement", s.handleEmbyAnalysisSupplement)
	mux.HandleFunc("POST /api/v1/emby/analysis/unrecognized/organize", s.handleEmbyUnrecognizedOrganize)
	mux.HandleFunc("POST /api/v1/emby/analysis/education/tag", s.handleEmbyEducationTag)
	mux.HandleFunc("POST /api/v1/emby/analysis/education/organize", s.handleEmbyEducationOrganize)

	// AI Douban Subscription Accuracy Audit
	mux.HandleFunc("GET /api/v1/ai/subscriptions/audit", s.handleAISubscriptionAuditLatest)
	mux.HandleFunc("POST /api/v1/ai/subscriptions/audit", s.handleAISubscriptionAuditRun)

	// Organizer & AI
	mux.HandleFunc("POST /api/v1/organizer/analyze", s.handleOrganizerAnalyze)
	mux.HandleFunc("POST /api/v1/organizer/sync-qb", s.handleOrganizerSyncQB)
	mux.HandleFunc("POST /api/v1/organizer/sync-dirs", s.handleOrganizerSyncDirs)
	mux.HandleFunc("POST /api/v1/organizer/ai-organize", s.handleOrganizerAIOrganize)
	mux.HandleFunc("POST /api/v1/organizer/retry", s.handleOrganizerRetry)
	mux.HandleFunc("POST /api/v1/organizer/ignore", s.handleOrganizerIgnore)
	mux.HandleFunc("GET /api/v1/organizer/records", s.handleOrganizerRecords)

	// Built-in VelaCinema Media Server & WebDAV
	s.registerMediaRoutes(mux)

	// VelaPlay Ecosystem Integration APIs
	s.registerVelaPlayRoutes(mux)

	// Disk Space Guard (>96% Auto-Cleanup)
	s.registerStorageRoutes(mux)

	// Unified Application Logs (10 MiB rolling retention)
	s.registerLogRoutes(mux)

	// JSON 404 for unknown API paths
	mux.HandleFunc("/api/", func(w http.ResponseWriter, r *http.Request) {
		writeError(w, http.StatusNotFound, "api endpoint not found")
	})

	return s.recoverMiddleware(s.securityHeadersMiddleware(s.slowRequestMiddleware(s.authMiddleware(s.csrfSameOriginMiddleware(s.gzipMiddleware(mux))))))
}

type statusTrackResponseWriter struct {
	http.ResponseWriter
	committed  bool
	statusCode int
}

func (tw *statusTrackResponseWriter) WriteHeader(code int) {
	if !tw.committed {
		tw.statusCode = code
	}
	if code >= 200 || code == http.StatusSwitchingProtocols {
		tw.committed = true
	}
	tw.ResponseWriter.WriteHeader(code)
}

func (tw *statusTrackResponseWriter) Write(p []byte) (int, error) {
	tw.committed = true
	return tw.ResponseWriter.Write(p)
}

// ReadFrom preserves Linux sendfile(2) zero-copy when streaming files through http.ServeContent.
func (tw *statusTrackResponseWriter) ReadFrom(r io.Reader) (int64, error) {
	if rf, ok := tw.ResponseWriter.(io.ReaderFrom); ok {
		tw.committed = true
		return rf.ReadFrom(r)
	}
	return io.Copy(struct{ io.Writer }{tw}, r)
}

func (tw *statusTrackResponseWriter) Flush() {
	if f, ok := tw.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (tw *statusTrackResponseWriter) Unwrap() http.ResponseWriter {
	return tw.ResponseWriter
}

func (s *Server) recoverMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tw := &statusTrackResponseWriter{
			ResponseWriter: w,
			statusCode:     http.StatusOK,
		}
		defer func() {
			if rec := recover(); rec != nil {
				slog.Error("http handler panic recovered", "path", r.URL.Path, "panic", rec)
				if !tw.committed {
					h := tw.ResponseWriter.Header()
					h.Del("Content-Length")
					h.Del("Content-Encoding")
					h.Del("ETag")
					h.Del("Cache-Control")
					writeError(tw.ResponseWriter, http.StatusInternalServerError, "internal server error")
				}
			}
		}()
		next.ServeHTTP(tw, r)
	})
}

func shouldBypassGzip(r *http.Request) bool {
	if r.Header.Get("Range") != "" {
		return true
	}
	p := r.URL.Path
	if p == "/webdav" || strings.HasPrefix(p, "/webdav/") {
		// Bypass gzip on file downloads (GET/HEAD) to preserve sendfile zero-copy and Range,
		// while permitting gzip on large PROPFIND XML responses when the client requests it.
		return r.Method != "PROPFIND"
	}
	return strings.HasPrefix(p, "/api/v1/media/stream/") ||
		strings.HasPrefix(p, "/api/v1/media/remux/") ||
		strings.HasPrefix(p, "/api/v1/media/hls/") ||
		strings.HasPrefix(p, "/api/v1/media/artwork/") ||
		p == "/api/v1/poster" ||
		strings.HasSuffix(p, "/poster")
}

func (s *Server) gzipMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodHead || !acceptsGzip(r) || shouldBypassGzip(r) {
			next.ServeHTTP(w, r)
			return
		}
		gw := gzipResponseWriterPool.Get().(*gzipResponseWriter)
		gw.reset(w)
		completed := false
		defer func() {
			if completed {
				gw.finish()
			} else {
				gw.abort()
			}
			gw.release()
			gzipResponseWriterPool.Put(gw)
		}()
		next.ServeHTTP(gw, r)
		completed = true
	})
}

type gzipResponseWriter struct {
	http.ResponseWriter
	statusCode  int
	wroteHeader bool
	decided     bool
	usingGzip   bool
	buf         []byte
	gz          *gzip.Writer
}

func (gw *gzipResponseWriter) reset(w http.ResponseWriter) {
	gw.ResponseWriter = w
	gw.statusCode = http.StatusOK
	gw.wroteHeader = false
	gw.decided = false
	gw.usingGzip = false
	gw.gz = nil
	gw.buf = gw.buf[:0]
}

func (gw *gzipResponseWriter) release() {
	gw.ResponseWriter = nil
	gw.gz = nil
	if cap(gw.buf) > maxGzipPooledBufCap {
		gw.buf = make([]byte, 0, gzipMinLength)
	} else {
		gw.buf = gw.buf[:0]
	}
}

func (gw *gzipResponseWriter) WriteHeader(code int) {
	if gw.wroteHeader {
		return
	}
	gw.statusCode = code
	gw.wroteHeader = true
	if code == http.StatusNoContent || code == http.StatusNotModified || (code >= 100 && code < 200) ||
		gw.Header().Get("Content-Encoding") != "" {
		gw.decided = true
		gw.ResponseWriter.WriteHeader(code)
	}
}

func (gw *gzipResponseWriter) Write(p []byte) (int, error) {
	if !gw.wroteHeader {
		gw.WriteHeader(http.StatusOK)
	}
	if gw.decided {
		if gw.usingGzip {
			return gw.gz.Write(p)
		}
		return gw.ResponseWriter.Write(p)
	}
	if len(gw.buf)+len(p) < gzipMinLength {
		gw.buf = append(gw.buf, p...)
		return len(p), nil
	}
	// If handler set Content-Encoding or an already-compressed media Content-Type before
	// crossing the threshold, bypass gzip cleanly without wasting CPU.
	if gw.Header().Get("Content-Encoding") != "" || isPrecompressedContentType(gw.Header().Get("Content-Type")) {
		gw.decided = true
		gw.ResponseWriter.WriteHeader(gw.statusCode)
		if len(gw.buf) > 0 {
			if _, err := gw.ResponseWriter.Write(gw.buf); err != nil {
				return 0, err
			}
			gw.buf = gw.buf[:0]
		}
		return gw.ResponseWriter.Write(p)
	}
	gw.startGzip(p)
	if len(gw.buf) > 0 {
		if _, err := gw.gz.Write(gw.buf); err != nil {
			return 0, err
		}
		gw.buf = gw.buf[:0]
	}
	return gw.gz.Write(p)
}

func (gw *gzipResponseWriter) startGzip(firstChunk []byte) {
	if gw.Header().Get("Content-Type") == "" {
		sample := gw.buf
		if len(sample) == 0 {
			sample = firstChunk
		}
		if len(sample) > 0 {
			gw.Header().Set("Content-Type", http.DetectContentType(sample))
		}
	}
	gw.Header().Del("Content-Length")
	gw.Header().Set("Content-Encoding", "gzip")
	addVaryHeader(gw.Header(), "Accept-Encoding")
	gw.decided = true
	gw.usingGzip = true
	gw.ResponseWriter.WriteHeader(gw.statusCode)
	gz := gzipWriterPool.Get().(*gzip.Writer)
	gz.Reset(gw.ResponseWriter)
	gw.gz = gz
}

func (gw *gzipResponseWriter) Flush() {
	if gw.usingGzip && gw.gz != nil {
		_ = gw.gz.Flush()
	} else if !gw.decided && (gw.wroteHeader || len(gw.buf) > 0) {
		gw.decided = true
		if gw.Header().Get("Content-Type") == "" && len(gw.buf) > 0 {
			gw.Header().Set("Content-Type", http.DetectContentType(gw.buf))
		}
		gw.ResponseWriter.WriteHeader(gw.statusCode)
		if len(gw.buf) > 0 {
			_, _ = gw.ResponseWriter.Write(gw.buf)
			gw.buf = gw.buf[:0]
		}
	}
	if f, ok := gw.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (gw *gzipResponseWriter) finish() {
	if gw.usingGzip && gw.gz != nil {
		_ = gw.gz.Close()
		gw.gz.Reset(io.Discard)
		gzipWriterPool.Put(gw.gz)
		gw.gz = nil
		return
	}
	if !gw.decided && (gw.wroteHeader || len(gw.buf) > 0) {
		gw.decided = true
		if gw.Header().Get("Content-Type") == "" && len(gw.buf) > 0 {
			gw.Header().Set("Content-Type", http.DetectContentType(gw.buf))
		}
		if gw.Header().Get("Content-Length") == "" {
			gw.Header().Set("Content-Length", strconv.Itoa(len(gw.buf)))
		}
		gw.ResponseWriter.WriteHeader(gw.statusCode)
		if len(gw.buf) > 0 {
			_, _ = gw.ResponseWriter.Write(gw.buf)
			gw.buf = gw.buf[:0]
		}
	}
}

func (gw *gzipResponseWriter) abort() {
	gw.buf = gw.buf[:0]
	if gw.gz != nil {
		gw.gz.Reset(io.Discard)
		gzipWriterPool.Put(gw.gz)
		gw.gz = nil
	}
}

func (gw *gzipResponseWriter) Unwrap() http.ResponseWriter {
	return gw.ResponseWriter
}

func acceptsGzip(r *http.Request) bool {
	ae := r.Header.Get("Accept-Encoding")
	if ae == "" {
		return false
	}
	for _, part := range strings.Split(ae, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		enc, params, _ := strings.Cut(part, ";")
		if !strings.EqualFold(strings.TrimSpace(enc), "gzip") {
			continue
		}
		qZero := false
		for _, param := range strings.Split(params, ";") {
			k, v, ok := strings.Cut(strings.TrimSpace(param), "=")
			if ok && strings.EqualFold(strings.TrimSpace(k), "q") {
				if q, err := strconv.ParseFloat(strings.TrimSpace(v), 64); err == nil && q <= 0 {
					qZero = true
				}
			}
		}
		if !qZero {
			return true
		}
	}
	return false
}

func normalizeETagToken(v string) string {
	v = strings.TrimSpace(v)
	if strings.HasPrefix(v, "W/") || strings.HasPrefix(v, "w/") {
		v = strings.TrimSpace(v[2:])
	}
	if len(v) >= 2 && v[0] == '"' && v[len(v)-1] == '"' {
		v = v[1 : len(v)-1]
	}
	return v
}

func formatQuotedETag(etag string) string {
	etag = strings.TrimSpace(etag)
	if etag == "" {
		return ""
	}
	if len(etag) >= 2 && etag[0] == '"' && etag[len(etag)-1] == '"' {
		return etag
	}
	return `"` + etag + `"`
}

func etagMatches(ifNoneMatch, etag string) bool {
	norm := normalizeETagToken(etag)
	if ifNoneMatch == "" || norm == "" {
		return false
	}
	for _, candidate := range strings.Split(ifNoneMatch, ",") {
		c := strings.TrimSpace(candidate)
		if c == "*" {
			return true
		}
		if normalizeETagToken(c) == norm {
			return true
		}
	}
	return false
}

func addVaryHeader(h http.Header, val string) {
	for _, existing := range h.Values("Vary") {
		for _, part := range strings.Split(existing, ",") {
			if strings.EqualFold(strings.TrimSpace(part), val) {
				return
			}
		}
	}
	h.Add("Vary", val)
}

func isMutatingMethod(method string) bool {
	switch method {
	case http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete:
		return true
	default:
		return false
	}
}

func (s *Server) securityHeadersMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("X-Frame-Options", "SAMEORIGIN")
		h.Set("Referrer-Policy", "no-referrer")
		next.ServeHTTP(w, r)
	})
}

func (s *Server) csrfSameOriginMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := r.URL.Path
		if (path == "/api" || strings.HasPrefix(path, "/api/")) && isMutatingMethod(r.Method) {
			if err := validateSameOrigin(r); err != nil {
				writeError(w, http.StatusForbidden, err.Error())
				return
			}
			isBrowser := strings.TrimSpace(r.Header.Get("Origin")) != "" ||
				strings.TrimSpace(r.Header.Get("Sec-Fetch-Site")) != ""
			hasBody := r.ContentLength > 0 || len(r.TransferEncoding) > 0 ||
				(r.ContentLength < 0 && r.Body != nil && r.Body != http.NoBody)
			if isBrowser && hasBody {
				if ct := strings.TrimSpace(r.Header.Get("Content-Type")); ct != "" {
					mediaType, _, err := mime.ParseMediaType(ct)
					if err != nil || !strings.EqualFold(mediaType, "application/json") {
						writeError(w, http.StatusUnsupportedMediaType, "unsupported media type: browser API mutations require Content-Type: application/json")
						return
					}
				}
			}
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) authMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := r.URL.Path
		if path == "/healthz" || path == "/api/health" || path == "/webdav" || strings.HasPrefix(path, "/webdav/") ||
			(path != "/api" && !strings.HasPrefix(path, "/api/")) {
			next.ServeHTTP(w, r)
			return
		}
		apiKey := s.cfgMgr.APIKey()
		if apiKey == "" {
			next.ServeHTTP(w, r)
			return
		}

		isMediaTokenRoute := isMediaBinaryOrCallbackPath(r)
		allowQuery := path == "/api/v1/mteam/large-packs/rss" ||
			(r.Method == http.MethodGet && isPosterAuthQueryPath(path)) ||
			isMediaTokenRoute
		candidates := extractAPIKeyCandidates(r, allowQuery)
		if matchesAnyAPIKey(candidates, apiKey) {
			next.ServeHTTP(w, r)
			return
		}
		if isMediaTokenRoute {
			switch s.verifyMediaRouteToken(r) {
			case mediaAuthOK:
				next.ServeHTTP(w, r)
				return
			case mediaAuthForbidden:
				writeError(w, http.StatusForbidden, "forbidden: token does not authorize requested media resource")
				return
			}
		}
		writeError(w, http.StatusUnauthorized, "unauthorized: invalid or missing API key")
	})
}

func extractAPIKeyCandidates(r *http.Request, allowQuery bool) []string {
	var candidates []string
	for _, raw := range r.Header.Values("X-API-Key") {
		if k := strings.TrimSpace(raw); k != "" {
			candidates = append(candidates, k)
		}
	}
	for _, raw := range r.Header.Values("Authorization") {
		auth := strings.TrimSpace(raw)
		if len(auth) > 7 && strings.EqualFold(auth[:7], "Bearer ") {
			if k := strings.TrimSpace(auth[7:]); k != "" {
				candidates = append(candidates, k)
			}
		}
	}
	if allowQuery {
		q := r.URL.Query()
		for _, raw := range q["apikey"] {
			if k := strings.TrimSpace(raw); k != "" {
				candidates = append(candidates, k)
			}
		}
		for _, raw := range q["api_key"] {
			if k := strings.TrimSpace(raw); k != "" {
				candidates = append(candidates, k)
			}
		}
	}
	return candidates
}

func matchesAnyAPIKey(candidates []string, expected string) bool {
	if len(candidates) == 0 || expected == "" {
		return false
	}
	expectedBytes := []byte(expected)
	matched := false
	for _, c := range candidates {
		if subtle.ConstantTimeCompare([]byte(c), expectedBytes) == 1 {
			matched = true
		}
	}
	return matched
}

func (s *Server) getConfigRO() *config.Config {
	return s.cfgMgr.ReadOnly()
}

func (s *Server) invalidateQBTorrentsCache() {
	s.qbCacheMu.Lock()
	s.qbCacheGen++
	s.qbCacheList = nil
	s.qbCacheAt = time.Time{}
	s.qbCacheCat = ""
	s.qbCacheFlights = nil
	s.qbCacheMu.Unlock()
	s.qbStatusCache.Invalidate()
	s.brushStatsCache.Invalidate()
}

func (s *Server) invalidateBrushCache() {
	s.brushStatsCache.Invalidate()
}

func (s *Server) invalidateEmbyStatusCache() {
	s.embyStatusCache.Invalidate()
}

func (s *Server) invalidateStorageStatusCache() {
	s.storageStatusCache.Invalidate()
}

func (s *Server) invalidateLargePacksCache() {
	s.largePacksCache.InvalidateAll()
}

func (s *Server) invalidateAllReadCaches() {
	s.invalidateQBTorrentsCache()
	s.invalidateDashboardCache()
	s.invalidateEmbyStatusCache()
	s.invalidateStorageStatusCache()
	s.invalidateLargePacksCache()
}

func (s *Server) invalidateDashboardCache() {
	s.dashCacheMu.Lock()
	s.dashCacheGen++
	s.dashCachePayload = nil
	s.dashCacheGzip = nil
	s.dashCacheAt = time.Time{}
	s.dashFlight = nil
	s.dashCacheMu.Unlock()
}

// InvalidateDashboardCache clears the cached dashboard and status snapshots so subsequent reads fetch fresh data.
func (s *Server) InvalidateDashboardCache() {
	s.invalidateDashboardCache()
	s.invalidateEmbyStatusCache()
	s.invalidateStorageStatusCache()
}

// --- Health & Embedded UI ---

func (s *Server) isNonLoopbackUnauthenticated() bool {
	if s == nil || s.cfgMgr == nil {
		return false
	}
	if s.cfgMgr.APIKey() != "" {
		return false
	}
	host := strings.TrimSpace(s.getConfigRO().Server.Host)
	if host == "" {
		host = "0.0.0.0"
	}
	return !isLoopbackListenHost(host)
}

func (s *Server) handleHealthz(w http.ResponseWriter, r *http.Request) {
	updateAvailable := false
	if s.deps.Updater != nil {
		updateAvailable = s.deps.Updater.HasUpdateAvailable()
	}
	authRequired := s.cfgMgr != nil && s.cfgMgr.APIKey() != ""
	writeOK(w, map[string]any{
		"status":                       "ok",
		"version":                      s.deps.Version,
		"uptime_sec":                   int64(time.Since(s.startedAt).Seconds()),
		"time":                         time.Now().Format(time.RFC3339),
		"update_available":             updateAvailable,
		"auth_required":                authRequired,
		"non_loopback_unauthenticated": s.isNonLoopbackUnauthenticated(),
	})
}

func (s *Server) handleIndex(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Vary", "Accept-Encoding")
	if indexHTMLETag != "" {
		w.Header().Set("ETag", indexHTMLETag)
		if etagMatches(r.Header.Get("If-None-Match"), indexHTMLETag) {
			w.WriteHeader(http.StatusNotModified)
			return
		}
	}
	if len(indexHTMLGzip) > 0 && acceptsGzip(r) {
		w.Header().Set("Content-Encoding", "gzip")
		w.Header().Set("Content-Length", strconv.Itoa(len(indexHTMLGzip)))
		w.WriteHeader(http.StatusOK)
		if r.Method != http.MethodHead {
			_, _ = w.Write(indexHTMLGzip)
		}
		return
	}
	w.Header().Set("Content-Length", strconv.Itoa(len(indexHTML)))
	w.WriteHeader(http.StatusOK)
	if r.Method != http.MethodHead {
		_, _ = w.Write(indexHTML)
	}
}

// --- Dashboard ---

func (s *Server) handleDashboard(w http.ResponseWriter, r *http.Request) {
	forceRefresh := parseQueryBool(r, "refresh")
	if ttl := s.deps.DashboardCacheTTL; ttl > 0 && !forceRefresh {
		payload, gzPayload, err := s.getDashboardPayloadCached(r.Context(), ttl)
		if err != nil {
			if r.Context().Err() != nil {
				return
			}
			writeError(w, http.StatusInternalServerError, fmt.Sprintf("build dashboard failed: %v", err))
			return
		}
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		addVaryHeader(w.Header(), "Accept-Encoding")
		if len(gzPayload) > 0 && acceptsGzip(r) {
			w.Header().Set("Content-Encoding", "gzip")
			w.Header().Set("Content-Length", strconv.Itoa(len(gzPayload)))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(gzPayload)
			return
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(payload)
		return
	}
	if forceRefresh {
		s.invalidateDashboardCache()
	}
	writeOK(w, s.buildDashboardData(r.Context()))
}

func (s *Server) getDashboardPayloadCached(ctx context.Context, ttl time.Duration) ([]byte, []byte, error) {
	now := time.Now()
	staleTTL := ttl * 10
	if staleTTL < 60*time.Second {
		staleTTL = 60 * time.Second
	}

	s.dashCacheMu.Lock()
	if len(s.dashCachePayload) > 0 {
		age := now.Sub(s.dashCacheAt)
		if age < ttl {
			payload, gz := s.dashCachePayload, s.dashCacheGzip
			s.dashCacheMu.Unlock()
			return payload, gz, nil
		}
		if age < staleTTL {
			payload, gz := s.dashCachePayload, s.dashCacheGzip
			if s.dashFlight == nil {
				s.startDashboardFlightLocked(true)
			}
			s.dashCacheMu.Unlock()
			return payload, gz, nil
		}
	}
	if f := s.dashFlight; f != nil {
		f.waiters++
		s.dashCacheMu.Unlock()
		return s.waitDashboardFlight(ctx, f)
	}

	f := s.startDashboardFlightLocked(false)
	s.dashCacheMu.Unlock()
	return s.waitDashboardFlight(ctx, f)
}

func (s *Server) startDashboardFlightLocked(background bool) *dashboardFlight {
	flightCtx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	waiters := 1
	if background {
		waiters = 0
	}
	f := &dashboardFlight{
		done:       make(chan struct{}),
		gen:        s.dashCacheGen,
		waiters:    waiters,
		background: background,
		cancel:     cancel,
	}
	s.dashFlight = f

	go func() {
		defer cancel()
		payload, err := s.buildDashboardJSON(flightCtx)
		var gz []byte
		if err == nil && len(payload) > 0 {
			gz = gzipBytesBestSpeed(payload)
		}

		s.dashCacheMu.Lock()
		f.payload = payload
		f.payloadGzip = gz
		f.err = err
		if err == nil && len(payload) > 0 && s.dashCacheGen == f.gen {
			s.dashCachePayload = payload
			s.dashCacheGzip = gz
			s.dashCacheAt = time.Now()
		}
		if s.dashFlight == f {
			s.dashFlight = nil
		}
		close(f.done)
		s.dashCacheMu.Unlock()
	}()
	return f
}

func (s *Server) waitDashboardFlight(ctx context.Context, f *dashboardFlight) ([]byte, []byte, error) {
	select {
	case <-f.done:
		return f.payload, f.payloadGzip, f.err
	case <-ctx.Done():
		s.dashCacheMu.Lock()
		f.waiters--
		if !f.background && f.waiters <= 0 {
			if s.dashFlight == f {
				s.dashFlight = nil
			}
			f.cancel()
		}
		s.dashCacheMu.Unlock()
		return nil, nil, ctx.Err()
	}
}

func (s *Server) buildDashboardJSON(ctx context.Context) ([]byte, error) {
	out := s.buildDashboardData(ctx)
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	var buf bytes.Buffer
	if err := json.NewEncoder(&buf).Encode(APIResponse{
		Code:    0,
		Message: "ok",
		Data:    out,
	}); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func (s *Server) buildDashboardData(ctx context.Context) map[string]any {
	cfg := s.getConfigRO()

	modules := map[string]bool{
		"mteam":         s.deps.MTeam != nil && cfg.MTeam.Enabled,
		"brush":         s.deps.Brush != nil && cfg.Brush.Enabled,
		"qb":            s.deps.Download != nil && cfg.QBittorrent.Enabled,
		"douban":        s.deps.Subscribe != nil && cfg.Douban.Enabled,
		"subscribe":     s.deps.Subscribe != nil,
		"media":         s.deps.Media != nil && cfg.Media.Enabled,
		"storage_guard": s.deps.StorageGuard != nil && cfg.StorageGuard.Enabled,
		"emby":          s.deps.Emby != nil && cfg.Emby.Enabled,
		"organizer":     s.deps.Organizer != nil,
		"ai":            cfg.AI.Enabled,
	}

	out := map[string]any{
		"version":     s.deps.Version,
		"uptime_sec":  int64(time.Since(s.startedAt).Seconds()),
		"server_time": time.Now().Format(time.RFC3339),
		"modules":     modules,
	}

	var (
		wg             sync.WaitGroup
		qbSummary      map[string]any
		embySummary    map[string]any
		brushSummary   map[string]any
		subSummary     map[string]any
		orgSummary     map[string]any
		mediaSummary   map[string]any
		mediaStats     model.MediaStats
		storageSummary *model.StorageGuardStatus
	)

	if s.deps.Download != nil {
		if !cfg.QBittorrent.Enabled {
			qbSummary = map[string]any{
				"configured": true,
				"enabled":    false,
				"connected":  false,
			}
		} else {
			wg.Add(1)
			go func() {
				defer wg.Done()
				qbCtx, qbCancel := context.WithTimeout(ctx, 4*time.Second)
				defer qbCancel()

				summary := map[string]any{"configured": true, "enabled": true}
				var (
					st  any
					err error
				)
				if ts, ok := s.deps.Download.(DownloadDashboardTransferService); ok {
					st, err = ts.GetTransferSummary(qbCtx)
				} else {
					st, err = s.deps.Download.GetStatus(qbCtx)
				}
				if err != nil {
					summary["connected"] = false
					summary["error"] = err.Error()
				} else {
					summary["connected"] = true
					summary["status"] = st
				}
				if ds, ok := s.deps.Download.(DownloadDashboardService); ok {
					if st, err := ds.GetDashboardStats(); err == nil {
						summary["synced_tasks"] = st.SyncedTasks
						summary["organized_tasks"] = st.OrganizedTasks
						summary["pending_organize"] = st.PendingOrganize
					}
				} else if tasks, err := s.deps.Download.ListSyncedTasks(500); err == nil {
					organized := 0
					pending := 0
					for _, t := range tasks {
						if t.Organized {
							organized++
						} else if t.Progress >= 0.9999 && !strings.EqualFold(strings.TrimSpace(t.Source), "brush") {
							pending++
						}
					}
					summary["synced_tasks"] = len(tasks)
					summary["organized_tasks"] = organized
					summary["pending_organize"] = pending
				}
				qbSummary = summary
			}()
		}
	}

	if s.deps.Emby != nil && cfg.Emby.Enabled {
		wg.Add(1)
		go func() {
			defer wg.Done()
			embyCtx, embyCancel := context.WithTimeout(ctx, 4*time.Second)
			defer embyCancel()

			var (
				embyWG    sync.WaitGroup
				counts    *model.EmbyCounts
				countsErr error
				libs      []model.EmbyLibrary
				libsErr   error
			)
			embyWG.Add(2)
			go func() {
				defer embyWG.Done()
				counts, countsErr = s.deps.Emby.GetCounts(embyCtx)
				if countsErr != nil {
					embyCancel()
				}
			}()
			go func() {
				defer embyWG.Done()
				libs, libsErr = s.deps.Emby.GetLibraries(embyCtx)
			}()
			embyWG.Wait()

			summary := map[string]any{"configured": true, "enabled": true}
			if countsErr != nil {
				summary["connected"] = false
				summary["error"] = neutralizeMediaLibraryError(countsErr)
			} else {
				summary["connected"] = true
				summary["counts"] = counts
				if libsErr == nil {
					summary["library_count"] = len(libs)
				}
			}
			embySummary = summary
		}()
	}

	if s.deps.Brush != nil {
		wg.Add(1)
		go func() {
			defer wg.Done()
			summary := map[string]any{"configured": true}
			if bs, ok := s.deps.Brush.(BrushDashboardService); ok {
				if st, err := bs.GetDashboardStats(); err == nil {
					summary["task_count"] = st.TaskCount
					summary["active_tasks"] = st.ActiveTasks
					summary["upload_bytes"] = st.UploadBytes
					summary["download_bytes"] = st.DownloadBytes
					summary["download_count"] = st.DownloadCount
					summary["remove_count"] = st.RemoveCount
					summary["active_torrents"] = st.ActiveTorrents
				}
			} else {
				if tasks, err := s.deps.Brush.ListTasks(); err == nil {
					active := 0
					var upBytes, dlBytes, dlCount, rmCount int64
					for _, t := range tasks {
						if t.State == "Y" {
							active++
						}
						upBytes += t.UploadBytes
						dlBytes += t.DownloadBytes
						dlCount += t.DownloadCount
						rmCount += t.RemoveCount
					}
					summary["task_count"] = len(tasks)
					summary["active_tasks"] = active
					summary["upload_bytes"] = upBytes
					summary["download_bytes"] = dlBytes
					summary["download_count"] = dlCount
					summary["remove_count"] = rmCount
				}
				if torrents, err := s.deps.Brush.ListTorrents(0); err == nil {
					summary["active_torrents"] = len(torrents)
				}
			}
			brushSummary = summary
		}()
	}

	if s.deps.Subscribe != nil {
		wg.Add(1)
		go func() {
			defer wg.Done()
			summary := map[string]any{"configured": true}
			if ss, ok := s.deps.Subscribe.(SubscribeDashboardService); ok {
				if st, err := ss.GetDashboardStats(); err == nil {
					summary["total"] = st.Total
					summary["active"] = st.Active
					summary["completed"] = st.Completed
					summary["paused"] = st.Paused
				}
			} else if subs, err := s.deps.Subscribe.List(""); err == nil {
				active, completed, paused := 0, 0, 0
				for _, sub := range subs {
					switch sub.State {
					case "active":
						active++
					case "completed":
						completed++
					case "paused":
						paused++
					}
				}
				summary["total"] = len(subs)
				summary["active"] = active
				summary["completed"] = completed
				summary["paused"] = paused
			}
			subSummary = summary
		}()
	}

	if s.deps.Organizer != nil {
		wg.Add(1)
		go func() {
			defer wg.Done()
			summary := map[string]any{
				"configured":       true,
				"qb_auto_organize": cfg.Organizer.QBCompletedSyncEnabled,
			}
			if os, ok := s.deps.Organizer.(OrganizerDashboardService); ok {
				if st, err := os.GetRecentDashboardStats(100); err == nil {
					summary["recent_total"] = st.RecentTotal
					summary["recent_success"] = st.RecentSuccess
					summary["recent_failed"] = st.RecentFailed
					summary["recent_ai_used"] = st.RecentAIUsed
				}
			} else if recs, err := s.deps.Organizer.ListRecords(100); err == nil {
				success, failed, aiUsed := 0, 0, 0
				for _, rec := range recs {
					switch rec.Status {
					case "success":
						success++
					case "failed":
						failed++
					}
					if rec.UsedAI {
						aiUsed++
					}
				}
				summary["recent_total"] = len(recs)
				summary["recent_success"] = success
				summary["recent_failed"] = failed
				summary["recent_ai_used"] = aiUsed
			}
			orgSummary = summary
		}()
	}

	if s.deps.Media != nil {
		wg.Add(1)
		go func() {
			defer wg.Done()
			caps := s.deps.Media.Capabilities()
			summary := map[string]any{
				"configured":        true,
				"enabled":           cfg.Media.Enabled,
				"webdav_enabled":    cfg.Media.WebDAVEnabled && caps.WebDAVEnabled,
				"ffmpeg_available":  caps.FFmpegAvailable,
				"active_streams":    caps.ActiveStreams,
				"active_transcodes": caps.ActiveTranscodes,
			}
			if st, err := s.deps.Media.GetStats("default"); err == nil {
				mediaStats = st
				summary["stats"] = st
				summary["movie_count"] = st.MovieCount
				summary["series_count"] = st.SeriesCount
				summary["episode_count"] = st.EpisodeCount
				summary["video_count"] = st.VideoCount
				summary["file_count"] = st.FileCount
				summary["total_bytes"] = st.TotalBytes
			}
			mediaSummary = summary
		}()
	}

	if s.deps.StorageGuard != nil {
		wg.Add(1)
		go func() {
			defer wg.Done()
			sgCtx, sgCancel := context.WithTimeout(ctx, 4*time.Second)
			defer sgCancel()
			if st, err := s.getStorageStatusCached(sgCtx, false); err == nil {
				storageSummary = &st
			}
		}()
	}

	wg.Wait()
	if embySummary == nil && !cfg.Emby.Enabled {
		if cfg.Media.Enabled && s.deps.Media != nil {
			embySummary = map[string]any{
				"configured":  true,
				"enabled":     true,
				"mode":        "builtin",
				"connected":   true,
				"server_name": "VelaCinema (内置媒体中心)",
				"counts": model.EmbyCounts{
					MovieCount:   mediaStats.MovieCount,
					SeriesCount:  mediaStats.SeriesCount,
					EpisodeCount: mediaStats.EpisodeCount,
				},
			}
		} else if s.deps.Emby != nil {
			embySummary = map[string]any{
				"configured": true,
				"enabled":    false,
				"connected":  false,
			}
		}
	}
	if qbSummary != nil {
		out["qb"] = qbSummary
	}
	if embySummary != nil {
		out["emby"] = embySummary
	}
	if brushSummary != nil {
		out["brush"] = brushSummary
	}
	if subSummary != nil {
		out["subscriptions"] = subSummary
	}
	if orgSummary != nil {
		out["organizer"] = orgSummary
	}
	if mediaSummary != nil {
		out["media"] = mediaSummary
	}
	if storageSummary != nil {
		// Trim per-item dry-run/cleanup arrays on the dashboard summary payload (which can
		// account for >95% of dashboard JSON size); full per-item details remain available
		// on /api/v1/storage/status and /api/v1/storage/logs.
		stCopy := *storageSummary
		if stCopy.LastReport != nil {
			lr := *stCopy.LastReport
			if lr.DryRun && lr.WouldDeleteCount == 0 && len(lr.Items) > 0 {
				lr.WouldDeleteCount = len(lr.Items)
			}
			lr.Items = nil
			stCopy.LastReport = &lr
		}
		out["storage_guard"] = stCopy
	}

	return out
}

// --- Config ---

func (s *Server) handleGetConfig(w http.ResponseWriter, r *http.Request) {
	if s.cfgMgr == nil {
		writeServiceUnavailable(w, "config")
		return
	}
	writeOK(w, maskConfigSecrets(*s.getConfigRO()))
}

func countKnownConfigSections(rawTop map[string]json.RawMessage) int {
	known := map[string]struct{}{
		"server":        {},
		"mteam":         {},
		"qbittorrent":   {},
		"douban":        {},
		"emby":          {},
		"ai":            {},
		"tmdb":          {},
		"bangumi":       {},
		"fanart":        {},
		"organizer":     {},
		"brush":         {},
		"subscribe":     {},
		"auto_remove":   {},
		"auto_update":   {},
		"media":         {},
		"storage_guard": {},
	}
	count := 0
	for k := range rawTop {
		if _, ok := known[k]; ok {
			count++
		}
	}
	return count
}

func (s *Server) handlePutConfig(w http.ResponseWriter, r *http.Request) {
	if s.cfgMgr == nil {
		writeServiceUnavailable(w, "config")
		return
	}
	body, err := readJSONBody(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid config payload: %v", err))
		return
	}
	var rawTop map[string]json.RawMessage
	if err := json.Unmarshal(body, &rawTop); err != nil {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid config payload: %v", err))
		return
	}
	fullReplace := countKnownConfigSections(rawTop) >= 4 || parseQueryBool(r, "replace")
	feedURLProvided := false
	if rawAU, ok := rawTop["auto_update"]; ok {
		var auFields map[string]json.RawMessage
		if json.Unmarshal(rawAU, &auFields) == nil {
			_, feedURLProvided = auFields["feed_url"]
		}
	}

	var badReqErr error
	updated, err := s.cfgMgr.Modify(func(cfg *config.Config) error {
		existing := *cfg
		var next config.Config
		if fullReplace {
			next = *config.Default()
		} else {
			next = existing
		}
		if uErr := json.Unmarshal(body, &next); uErr != nil {
			badReqErr = fmt.Errorf("invalid config payload: %w", uErr)
			return badReqErr
		}
		restoreMaskedSecrets(&next, existing)
		if feedURLProvided {
			if strings.TrimSpace(next.AutoUpdate.FeedURL) != strings.TrimSpace(existing.AutoUpdate.FeedURL) {
				badReqErr = fmt.Errorf("auto_update.feed_url cannot be modified via Web API; configure it in config.yaml or via %s", updater.EnvUpdateURL)
				return badReqErr
			}
		}
		next.AutoUpdate.FeedURL = existing.AutoUpdate.FeedURL
		ffmpegUnchanged := strings.TrimSpace(next.Media.FFmpegPath) == strings.TrimSpace(existing.Media.FFmpegPath)
		ffprobeUnchanged := strings.TrimSpace(next.Media.FFprobePath) == strings.TrimSpace(existing.Media.FFprobePath)
		if ffmpegUnchanged {
			next.Media.FFmpegPath = ""
		}
		if ffprobeUnchanged {
			next.Media.FFprobePath = ""
		}
		if vErr := validateConfigUpdate(&next); vErr != nil {
			badReqErr = vErr
			return badReqErr
		}
		if ffmpegUnchanged {
			next.Media.FFmpegPath = existing.Media.FFmpegPath
		}
		if ffprobeUnchanged {
			next.Media.FFprobePath = existing.Media.FFprobePath
		}
		*cfg = next
		return nil
	})
	if err != nil {
		if badReqErr != nil {
			writeError(w, http.StatusBadRequest, badReqErr.Error())
			return
		}
		writeError(w, http.StatusInternalServerError, fmt.Sprintf("save config failed: %v", err))
		return
	}
	s.invalidateAllReadCaches()
	if s.deps.OnConfigUpdate != nil {
		s.deps.OnConfigUpdate(updated)
	}
	writeOK(w, maskConfigSecrets(updated))
}

func validateConfigUpdate(cfg *config.Config) error {
	if cfg.Server.Port < 1 || cfg.Server.Port > 65535 {
		return fmt.Errorf("invalid server.port %d: must be between 1 and 65535", cfg.Server.Port)
	}
	mode := strings.ToLower(strings.TrimSpace(cfg.Organizer.TransferMode))
	if mode == "" {
		mode = "hardlink"
	}
	switch mode {
	case "hardlink", "copy", "softlink", "move":
		cfg.Organizer.TransferMode = mode
	default:
		return fmt.Errorf("invalid organizer.transfer_mode %q: must be one of hardlink, copy, softlink, move", cfg.Organizer.TransferMode)
	}
	qDir := strings.TrimSpace(cfg.Organizer.QuarantineDir)
	if qDir != "" {
		if qDir == "." || strings.Contains(qDir, "..") || strings.ContainsAny(qDir, `/\`) {
			return fmt.Errorf("invalid organizer.quarantine_dir %q: must be a safe single directory name", cfg.Organizer.QuarantineDir)
		}
		cfg.Organizer.QuarantineDir = qDir
	}
	for i, sd := range cfg.Organizer.SyncDirs {
		sdMode := strings.ToLower(strings.TrimSpace(sd.Mode))
		if sdMode != "" {
			switch sdMode {
			case "hardlink", "copy", "softlink", "move":
				cfg.Organizer.SyncDirs[i].Mode = sdMode
			default:
				return fmt.Errorf("invalid organizer.sync_dirs[%d].mode %q: must be one of hardlink, copy, softlink, move", i, sd.Mode)
			}
		}
	}
	if feed := strings.TrimSpace(cfg.AutoUpdate.FeedURL); feed != "" {
		if _, err := updater.ValidateFeedURL(feed); err != nil {
			return fmt.Errorf("invalid auto_update.feed_url %q: %w", cfg.AutoUpdate.FeedURL, err)
		}
		cfg.AutoUpdate.FeedURL = feed
	}
	ch := strings.ToLower(strings.TrimSpace(cfg.AutoUpdate.Channel))
	if ch == "" {
		ch = "stable"
	}
	switch ch {
	case "stable", "beta", "rc", "nightly":
		cfg.AutoUpdate.Channel = ch
	default:
		return fmt.Errorf("invalid auto_update.channel %q: must be one of stable, beta, rc, nightly", cfg.AutoUpdate.Channel)
	}
	if skip := strings.TrimSpace(cfg.AutoUpdate.SkippedVersion); skip != "" {
		v, err := updater.ParseSemVer(skip)
		if err != nil {
			return fmt.Errorf("invalid auto_update.skipped_version %q: %w", cfg.AutoUpdate.SkippedVersion, err)
		}
		cfg.AutoUpdate.SkippedVersion = v.String()
	}
	if cfg.Media.WatchedThresholdPct != 0 && (cfg.Media.WatchedThresholdPct < 50 || cfg.Media.WatchedThresholdPct > 99) {
		return fmt.Errorf("invalid media.watched_threshold_pct %d: must be between 50 and 99", cfg.Media.WatchedThresholdPct)
	}
	if cfg.Media.MaxTranscodeSessions != 0 && (cfg.Media.MaxTranscodeSessions < 1 || cfg.Media.MaxTranscodeSessions > 8) {
		return fmt.Errorf("invalid media.max_transcode_sessions %d: must be between 1 and 8", cfg.Media.MaxTranscodeSessions)
	}
	if cleanFFmpeg, err := validateExecutableBinaryPath("media.ffmpeg_path", cfg.Media.FFmpegPath, "ffmpeg"); err != nil {
		return err
	} else {
		cfg.Media.FFmpegPath = cleanFFmpeg
	}
	if cleanFFprobe, err := validateExecutableBinaryPath("media.ffprobe_path", cfg.Media.FFprobePath, "ffprobe"); err != nil {
		return err
	} else {
		cfg.Media.FFprobePath = cleanFFprobe
	}
	if cfg.StorageGuard.TriggerPercent != 0 && (cfg.StorageGuard.TriggerPercent < 50 || cfg.StorageGuard.TriggerPercent > 99.5) {
		return fmt.Errorf("invalid storage_guard.trigger_percent %.1f: must be between 50 and 99.5", cfg.StorageGuard.TriggerPercent)
	}
	if cfg.StorageGuard.TargetPercent != 0 {
		trigger := cfg.StorageGuard.TriggerPercent
		if trigger == 0 {
			trigger = 96
		}
		if cfg.StorageGuard.TargetPercent < 50 || cfg.StorageGuard.TargetPercent >= trigger {
			return fmt.Errorf("invalid storage_guard.target_percent %.1f: must be between 50 and trigger_percent (%.1f)", cfg.StorageGuard.TargetPercent, trigger)
		}
	}
	for _, pc := range []struct {
		field string
		val   string
	}{
		{"mteam.proxy", cfg.MTeam.Proxy},
		{"douban.proxy", cfg.Douban.Proxy},
		{"ai.proxy", cfg.AI.Proxy},
		{"tmdb.proxy", cfg.TMDB.Proxy},
		{"bangumi.proxy", cfg.Bangumi.Proxy},
		{"fanart.proxy", cfg.Fanart.Proxy},
	} {
		if strings.TrimSpace(pc.val) != "" {
			if _, err := netutil.ParseProxyURL(pc.val); err != nil {
				return fmt.Errorf("invalid %s: %w", pc.field, err)
			}
		}
	}
	return nil
}

func validateExecutableBinaryPath(field, raw, expectedBase string) (string, error) {
	p := strings.TrimSpace(raw)
	if p == "" {
		return "", nil
	}
	if strings.Contains(p, "..") || strings.ContainsAny(p, "\x00\r\n;|&$`<>\"'()[]{}\\*?~! \t") {
		return "", fmt.Errorf("invalid %s %q: contains forbidden path or shell characters", field, raw)
	}
	base := strings.ToLower(filepath.Base(p))
	if base != expectedBase && base != expectedBase+".exe" {
		return "", fmt.Errorf("invalid %s %q: executable basename must be %q", field, raw, expectedBase)
	}
	if !strings.Contains(p, "/") {
		if strings.ToLower(p) != expectedBase && strings.ToLower(p) != expectedBase+".exe" {
			return "", fmt.Errorf("invalid %s %q: executable basename must be %q", field, raw, expectedBase)
		}
		return p, nil
	}
	if !strings.HasPrefix(p, "/") || !filepath.IsAbs(p) {
		return "", fmt.Errorf("invalid %s %q: relative paths are not allowed", field, raw)
	}
	clean := filepath.Clean(p)
	switch filepath.Dir(clean) {
	case "/usr/bin", "/usr/local/bin", "/bin", "/opt/homebrew/bin":
		return clean, nil
	default:
		return "", fmt.Errorf("invalid %s %q: absolute path must reside under /usr/bin, /usr/local/bin, /bin, or /opt/homebrew/bin", field, raw)
	}
}

var sensitiveURLQueryParams = map[string]struct{}{
	"sign":     {},
	"passkey":  {},
	"apikey":   {},
	"api_key":  {},
	"token":    {},
	"secret":   {},
	"pass":     {},
	"password": {},
	"auth":     {},
	"key":      {},
}

func maskSecret(v string) string {
	if v == "" {
		return ""
	}
	return secretMask
}

func formatURLWithMaskedPassword(u *url.URL) string {
	if u == nil {
		return ""
	}
	if u.User == nil {
		return u.String()
	}
	if _, hasPass := u.User.Password(); !hasPass {
		return u.String()
	}
	escapedUser := url.User(u.User.Username()).String()
	cp := *u
	cp.User = nil
	withoutUser := cp.String()
	if u.Scheme != "" {
		prefix := u.Scheme + "://"
		if strings.HasPrefix(withoutUser, prefix) {
			return prefix + escapedUser + ":" + secretMask + "@" + withoutUser[len(prefix):]
		}
	}
	if strings.HasPrefix(withoutUser, "//") {
		return "//" + escapedUser + ":" + secretMask + "@" + withoutUser[2:]
	}
	cp.User = url.UserPassword(u.User.Username(), secretMask)
	return cp.String()
}

// maskProxySecret redacts any password in proxy URL userinfo (user:pass@ -> user:***@)
// while preserving scheme, host, port, and username.
func maskProxySecret(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		if strings.Contains(trimmed, "@") {
			return secretMask
		}
		return trimmed
	}
	if u.User == nil {
		return trimmed
	}
	if _, hasPass := u.User.Password(); !hasPass {
		return trimmed
	}
	return formatURLWithMaskedPassword(u)
}

// maskURLQuerySecrets redacts credentials in URL userinfo (user:pass@ -> user:***@)
// and sensitive query parameters (sign, passkey, apikey, api_key, token, secret, pass,
// password, auth, key -> ***) while preserving host, path, parameter order, and safe params.
func maskURLQuerySecrets(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		if strings.ContainsAny(trimmed, "?@") {
			return secretMask
		}
		return trimmed
	}
	cp := *u
	hasUserPass := false
	if u.User != nil {
		if _, hasPass := u.User.Password(); hasPass {
			hasUserPass = true
		}
	}
	queryChanged := false
	if u.RawQuery != "" {
		parts := strings.Split(u.RawQuery, "&")
		for i, part := range parts {
			if part == "" {
				continue
			}
			k, v, hasEq := strings.Cut(part, "=")
			if !hasEq || v == "" {
				continue
			}
			decodedKey, uErr := url.QueryUnescape(k)
			if uErr != nil {
				decodedKey = k
			}
			if _, sensitive := sensitiveURLQueryParams[strings.ToLower(strings.TrimSpace(decodedKey))]; sensitive {
				parts[i] = k + "=" + secretMask
				queryChanged = true
			}
		}
		if queryChanged {
			cp.RawQuery = strings.Join(parts, "&")
		}
	}
	if !hasUserPass && !queryChanged {
		return trimmed
	}
	if hasUserPass {
		return formatURLWithMaskedPassword(&cp)
	}
	return cp.String()
}

func maskConfigSecrets(cfg config.Config) config.Config {
	cfg.Server.APIKey = maskSecret(cfg.Server.APIKey)
	cfg.MTeam.APIKey = maskSecret(cfg.MTeam.APIKey)
	cfg.MTeam.RSSURL = maskURLQuerySecrets(cfg.MTeam.RSSURL)
	cfg.MTeam.Proxy = maskProxySecret(cfg.MTeam.Proxy)
	cfg.QBittorrent.Password = maskSecret(cfg.QBittorrent.Password)
	cfg.Douban.Cookie = maskSecret(cfg.Douban.Cookie)
	cfg.Douban.FrodoAPIKey = maskSecret(cfg.Douban.FrodoAPIKey)
	cfg.Douban.FrodoAPISecret = maskSecret(cfg.Douban.FrodoAPISecret)
	cfg.Douban.Proxy = maskProxySecret(cfg.Douban.Proxy)
	cfg.Emby.APIKey = maskSecret(cfg.Emby.APIKey)
	cfg.AI.APIKey = maskSecret(cfg.AI.APIKey)
	cfg.AI.Proxy = maskProxySecret(cfg.AI.Proxy)
	cfg.TMDB.APIKey = maskSecret(cfg.TMDB.APIKey)
	cfg.TMDB.Proxy = maskProxySecret(cfg.TMDB.Proxy)
	cfg.Bangumi.Proxy = maskProxySecret(cfg.Bangumi.Proxy)
	cfg.Fanart.APIKey = maskSecret(cfg.Fanart.APIKey)
	cfg.Fanart.Proxy = maskProxySecret(cfg.Fanart.Proxy)
	cfg.Media.WebDAVPassword = maskSecret(cfg.Media.WebDAVPassword)
	return cfg
}

func restoreSecret(next *string, existing string) {
	if *next == secretMask {
		*next = existing
	}
}

func restoreMaskedProxy(next *string, existing string) {
	if next == nil {
		return
	}
	trimmedNext := strings.TrimSpace(*next)
	if trimmedNext == secretMask {
		*next = existing
		return
	}
	trimmedExisting := strings.TrimSpace(existing)
	if trimmedExisting != "" && trimmedNext == maskProxySecret(trimmedExisting) {
		*next = existing
	}
}

func restoreMaskedURLSecrets(next *string, existing string) {
	if next == nil {
		return
	}
	trimmedNext := strings.TrimSpace(*next)
	if trimmedNext == secretMask {
		*next = existing
		return
	}
	trimmedExisting := strings.TrimSpace(existing)
	if trimmedExisting != "" && trimmedNext == maskURLQuerySecrets(trimmedExisting) {
		*next = existing
	}
}

func restoreMaskedSecrets(next *config.Config, existing config.Config) {
	restoreSecret(&next.Server.APIKey, existing.Server.APIKey)
	restoreSecret(&next.MTeam.APIKey, existing.MTeam.APIKey)
	restoreMaskedURLSecrets(&next.MTeam.RSSURL, existing.MTeam.RSSURL)
	restoreMaskedProxy(&next.MTeam.Proxy, existing.MTeam.Proxy)
	restoreSecret(&next.QBittorrent.Password, existing.QBittorrent.Password)
	restoreSecret(&next.Douban.Cookie, existing.Douban.Cookie)
	restoreSecret(&next.Douban.FrodoAPIKey, existing.Douban.FrodoAPIKey)
	restoreSecret(&next.Douban.FrodoAPISecret, existing.Douban.FrodoAPISecret)
	restoreMaskedProxy(&next.Douban.Proxy, existing.Douban.Proxy)
	restoreSecret(&next.Emby.APIKey, existing.Emby.APIKey)
	restoreSecret(&next.AI.APIKey, existing.AI.APIKey)
	restoreMaskedProxy(&next.AI.Proxy, existing.AI.Proxy)
	restoreSecret(&next.TMDB.APIKey, existing.TMDB.APIKey)
	restoreMaskedProxy(&next.TMDB.Proxy, existing.TMDB.Proxy)
	restoreMaskedProxy(&next.Bangumi.Proxy, existing.Bangumi.Proxy)
	restoreSecret(&next.Fanart.APIKey, existing.Fanart.APIKey)
	restoreMaskedProxy(&next.Fanart.Proxy, existing.Fanart.Proxy)
	restoreSecret(&next.Media.WebDAVPassword, existing.Media.WebDAVPassword)
}

func maskBrushTaskSecrets(task model.BrushTask) model.BrushTask {
	task.RSSURL = maskURLQuerySecrets(task.RSSURL)
	return task
}

const testTargetChangedErrMsg = "变更测试地址或代理时，请重新填写明文 API Key（安全策略禁止将已保存密钥发往新目标地址）"

func isForbiddenMetadataHost(host string) bool {
	h := strings.ToLower(strings.TrimSuffix(strings.TrimSpace(host), "."))
	if h == "" {
		return false
	}
	if h == "metadata.google.internal" || strings.HasSuffix(h, ".metadata.google.internal") {
		return true
	}
	if ip := net.ParseIP(h); ip != nil {
		if ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() {
			return true
		}
	}
	return false
}

func validateTestTargetURL(field, raw string) error {
	s := strings.TrimSpace(raw)
	if s == "" {
		return nil
	}
	parseTarget := s
	if strings.Contains(s, "://") {
		u, err := url.Parse(s)
		if err != nil {
			return fmt.Errorf("invalid %s %q: %w", field, raw, err)
		}
		scheme := strings.ToLower(strings.TrimSpace(u.Scheme))
		if scheme != "http" && scheme != "https" {
			return fmt.Errorf("invalid %s scheme %q: only http and https are allowed", field, u.Scheme)
		}
	} else {
		if idx := strings.IndexByte(s, ':'); idx >= 0 && !strings.HasPrefix(s, "[") {
			rest := s[idx+1:]
			if cut := strings.IndexAny(rest, "/?#"); cut >= 0 {
				rest = rest[:cut]
			}
			if rest == "" {
				return fmt.Errorf("invalid %s %q: unsupported scheme or empty port", field, raw)
			}
			for i := 0; i < len(rest); i++ {
				if rest[i] < '0' || rest[i] > '9' {
					return fmt.Errorf("invalid %s %q: only http and https schemes are allowed", field, raw)
				}
			}
		}
		parseTarget = "https://" + s
	}
	u, err := url.Parse(parseTarget)
	if err != nil || strings.TrimSpace(u.Hostname()) == "" {
		return fmt.Errorf("invalid %s %q", field, raw)
	}
	if isForbiddenMetadataHost(u.Hostname()) {
		return fmt.Errorf("invalid %s: link-local or cloud metadata address %q is not allowed", field, u.Hostname())
	}
	return nil
}

func validateTestProxyURL(field, raw string) error {
	s := strings.TrimSpace(raw)
	if s == "" {
		return nil
	}
	u, err := netutil.ParseProxyURL(s)
	if err != nil {
		return fmt.Errorf("invalid %s: %w", field, err)
	}
	if u != nil && isForbiddenMetadataHost(u.Hostname()) {
		return fmt.Errorf("invalid %s: link-local or cloud metadata address %q is not allowed", field, u.Hostname())
	}
	return nil
}

func normalizeTargetForCompare(raw string) string {
	s := strings.TrimRight(strings.TrimSpace(raw), "/")
	if s == "" {
		return ""
	}
	if !strings.Contains(s, "://") {
		s = "https://" + s
	}
	u, err := url.Parse(s)
	if err != nil {
		return strings.ToLower(s)
	}
	scheme := strings.ToLower(strings.TrimSpace(u.Scheme))
	host := canonicalHostPort(scheme, u.Host)
	path := strings.TrimRight(u.Path, "/")
	return scheme + "://" + host + strings.ToLower(path)
}

func sameNormalizedTarget(a, b string) bool {
	return normalizeTargetForCompare(a) == normalizeTargetForCompare(b)
}

func sameNormalizedProxy(a, b string) bool {
	ta := strings.TrimSpace(a)
	tb := strings.TrimSpace(b)
	if ta == tb {
		return true
	}
	if ta == "" || tb == "" {
		return false
	}
	ua, errA := netutil.ParseProxyURL(ta)
	ub, errB := netutil.ParseProxyURL(tb)
	if errA != nil || errB != nil || ua == nil || ub == nil {
		return false
	}
	return strings.EqualFold(ua.Scheme, ub.Scheme) &&
		canonicalHostPort(strings.ToLower(ua.Scheme), ua.Host) == canonicalHostPort(strings.ToLower(ub.Scheme), ub.Host) &&
		ua.User.String() == ub.User.String() &&
		strings.TrimRight(ua.Path, "/") == strings.TrimRight(ub.Path, "/")
}

// --- M-Team ---

func (s *Server) handleMTeamTest(w http.ResponseWriter, r *http.Request) {
	if s.deps.MTeam == nil {
		writeServiceUnavailable(w, "mteam")
		return
	}
	var (
		ok     bool
		detail string
		err    error
	)
	if r.Method == http.MethodPost {
		var req struct {
			Domain *string `json:"domain"`
			APIKey *string `json:"api_key"`
			Proxy  *string `json:"proxy"`
		}
		if decErr := decodeOptionalJSON(r, &req); decErr != nil {
			writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid mteam test payload: %v", decErr))
			return
		}
		if req.Domain != nil || req.APIKey != nil || req.Proxy != nil {
			saved := s.getConfigRO().MTeam
			savedDomain := strings.TrimSpace(saved.Domain)
			savedProxy := strings.TrimSpace(saved.Proxy)
			savedKey := strings.TrimSpace(saved.APIKey)

			domain := savedDomain
			if req.Domain != nil && strings.TrimSpace(*req.Domain) != "" {
				domain = strings.TrimSpace(*req.Domain)
			}
			proxy := savedProxy
			if req.Proxy != nil {
				proxy = strings.TrimSpace(*req.Proxy)
				restoreMaskedProxy(&proxy, savedProxy)
			}

			if vErr := validateTestTargetURL("mteam.domain", domain); vErr != nil {
				writeError(w, http.StatusBadRequest, vErr.Error())
				return
			}
			if vErr := validateTestProxyURL("mteam.proxy", proxy); vErr != nil {
				writeError(w, http.StatusBadRequest, vErr.Error())
				return
			}

			domainChanged := !sameNormalizedTarget(domain, savedDomain)
			proxyChanged := !sameNormalizedProxy(proxy, savedProxy)
			targetChanged := domainChanged || proxyChanged

			apiKey := savedKey
			if req.APIKey == nil {
				if targetChanged && savedKey != "" {
					writeError(w, http.StatusBadRequest, testTargetChangedErrMsg)
					return
				}
			} else {
				rawKey := strings.TrimSpace(*req.APIKey)
				switch rawKey {
				case secretMask:
					if targetChanged && savedKey != "" {
						writeError(w, http.StatusBadRequest, testTargetChangedErrMsg)
						return
					}
					apiKey = savedKey
				case "":
					if targetChanged {
						apiKey = ""
					} else {
						apiKey = savedKey
					}
				default:
					apiKey = rawKey
				}
			}

			if tester, okTester := s.deps.MTeam.(MTeamCustomTester); okTester {
				ok, detail, err = tester.TestWithOverride(r.Context(), domain, apiKey, proxy)
			} else {
				ok, detail, err = s.deps.MTeam.TestConnection(r.Context())
			}
		} else {
			ok, detail, err = s.deps.MTeam.TestConnection(r.Context())
		}
	} else {
		ok, detail, err = s.deps.MTeam.TestConnection(r.Context())
	}
	if err != nil {
		errMsg := strings.TrimSpace(err.Error())
		detail = strings.TrimSpace(detail)
		msg := errMsg
		if detail != "" {
			if errMsg == "" || strings.Contains(detail, errMsg) {
				msg = detail
			} else if strings.Contains(errMsg, detail) {
				msg = errMsg
			} else {
				msg = detail + ": " + errMsg
			}
		}
		writeError(w, http.StatusBadGateway, msg)
		return
	}
	writeOK(w, map[string]any{
		"ok":     ok,
		"detail": detail,
	})
}

func (s *Server) handleTMDBTest(w http.ResponseWriter, r *http.Request) {
	if s.deps.TMDBTester == nil {
		writeServiceUnavailable(w, "tmdb")
		return
	}
	var req struct {
		Domain      *string `json:"domain"`
		ImageDomain *string `json:"image_domain"`
		APIKey      *string `json:"api_key"`
		Proxy       *string `json:"proxy"`
	}
	if err := decodeOptionalJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid tmdb test payload: %v", err))
		return
	}
	saved := s.getConfigRO().TMDB
	savedDomain := strings.TrimSpace(saved.Domain)
	savedProxy := strings.TrimSpace(saved.Proxy)
	savedKey := strings.TrimSpace(saved.APIKey)

	domain := savedDomain
	if req.Domain != nil && strings.TrimSpace(*req.Domain) != "" {
		domain = strings.TrimSpace(*req.Domain)
	}
	imageDomain := strings.TrimSpace(saved.ImageDomain)
	if req.ImageDomain != nil {
		imageDomain = strings.TrimSpace(*req.ImageDomain)
	}
	proxy := savedProxy
	if req.Proxy != nil {
		proxy = strings.TrimSpace(*req.Proxy)
		restoreMaskedProxy(&proxy, savedProxy)
	}

	if vErr := validateTestTargetURL("tmdb.domain", domain); vErr != nil {
		writeError(w, http.StatusBadRequest, vErr.Error())
		return
	}
	if vErr := validateTestTargetURL("tmdb.image_domain", imageDomain); vErr != nil {
		writeError(w, http.StatusBadRequest, vErr.Error())
		return
	}
	if vErr := validateTestProxyURL("tmdb.proxy", proxy); vErr != nil {
		writeError(w, http.StatusBadRequest, vErr.Error())
		return
	}

	domainChanged := !sameNormalizedTarget(domain, savedDomain)
	proxyChanged := !sameNormalizedProxy(proxy, savedProxy)
	targetChanged := domainChanged || proxyChanged

	apiKey := savedKey
	if req.APIKey == nil {
		if targetChanged && savedKey != "" {
			writeError(w, http.StatusBadRequest, testTargetChangedErrMsg)
			return
		}
	} else {
		rawKey := strings.TrimSpace(*req.APIKey)
		switch rawKey {
		case secretMask, "":
			if targetChanged && savedKey != "" {
				writeError(w, http.StatusBadRequest, testTargetChangedErrMsg)
				return
			}
			if rawKey == "" {
				apiKey = ""
			} else {
				apiKey = savedKey
			}
		default:
			apiKey = rawKey
		}
	}

	ok, detail, err := s.deps.TMDBTester.TestConnection(r.Context(), domain, imageDomain, apiKey, proxy)
	if err != nil {
		msg := strings.TrimSpace(detail)
		if msg == "" {
			msg = strings.TrimSpace(err.Error())
		}
		writeError(w, http.StatusBadGateway, msg)
		return
	}
	writeOK(w, map[string]any{
		"ok":     ok,
		"detail": detail,
	})
}

func (s *Server) handleFanartTest(w http.ResponseWriter, r *http.Request) {
	if s.deps.FanartTester == nil {
		writeServiceUnavailable(w, "fanart")
		return
	}
	var req struct {
		BaseURL *string `json:"base_url"`
		APIKey  *string `json:"api_key"`
		Proxy   *string `json:"proxy"`
	}
	if err := decodeOptionalJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid fanart test payload: %v", err))
		return
	}
	cfg := s.getConfigRO()
	savedBaseURL := strings.TrimSpace(cfg.Fanart.BaseURL)
	savedFanartProxy := strings.TrimSpace(cfg.Fanart.Proxy)
	savedTMDBProxy := strings.TrimSpace(cfg.TMDB.Proxy)
	savedKey := strings.TrimSpace(cfg.Fanart.APIKey)

	effectiveSavedProxy := savedFanartProxy
	if effectiveSavedProxy == "" {
		effectiveSavedProxy = savedTMDBProxy
	}

	baseURL := savedBaseURL
	if req.BaseURL != nil && strings.TrimSpace(*req.BaseURL) != "" {
		baseURL = strings.TrimSpace(*req.BaseURL)
	}

	proxy := effectiveSavedProxy
	usedSavedTMDBFallback := false
	if req.Proxy != nil {
		rawProxy := strings.TrimSpace(*req.Proxy)
		if rawProxy == "" {
			proxy = savedTMDBProxy
			usedSavedTMDBFallback = true
		} else {
			proxy = rawProxy
			restoreMaskedProxy(&proxy, savedFanartProxy)
			if proxy == rawProxy && savedTMDBProxy != "" {
				restoreMaskedProxy(&proxy, savedTMDBProxy)
			}
		}
	}

	if vErr := validateTestTargetURL("fanart.base_url", baseURL); vErr != nil {
		writeError(w, http.StatusBadRequest, vErr.Error())
		return
	}
	if vErr := validateTestProxyURL("fanart.proxy", proxy); vErr != nil {
		writeError(w, http.StatusBadRequest, vErr.Error())
		return
	}

	baseURLChanged := !sameNormalizedTarget(baseURL, savedBaseURL)
	proxyChanged := !sameNormalizedProxy(proxy, effectiveSavedProxy)
	if proxyChanged && usedSavedTMDBFallback && savedTMDBProxy != "" && sameNormalizedProxy(proxy, savedTMDBProxy) {
		// Clearing fanart proxy falls back to the already-saved TMDB proxy (never a caller-supplied host).
		proxyChanged = false
	}
	targetChanged := baseURLChanged || proxyChanged

	apiKey := savedKey
	if req.APIKey == nil {
		if targetChanged && savedKey != "" {
			writeError(w, http.StatusBadRequest, testTargetChangedErrMsg)
			return
		}
	} else {
		rawKey := strings.TrimSpace(*req.APIKey)
		switch rawKey {
		case secretMask, "":
			if targetChanged && savedKey != "" {
				writeError(w, http.StatusBadRequest, testTargetChangedErrMsg)
				return
			}
			if rawKey == "" {
				apiKey = ""
			} else {
				apiKey = savedKey
			}
		default:
			apiKey = rawKey
		}
	}

	ok, detail, err := s.deps.FanartTester.TestConnection(r.Context(), baseURL, apiKey, proxy)
	if err != nil {
		msg := strings.TrimSpace(detail)
		if msg == "" {
			msg = strings.TrimSpace(err.Error())
		}
		writeError(w, http.StatusBadGateway, msg)
		return
	}
	writeOK(w, map[string]any{
		"ok":     ok,
		"detail": detail,
	})
}

func (s *Server) handleMTeamSearch(w http.ResponseWriter, r *http.Request) {
	if s.deps.MTeam == nil {
		writeServiceUnavailable(w, "mteam")
		return
	}
	var req struct {
		Keyword    string   `json:"keyword"`
		Categories []string `json:"categories"`
		Page       int      `json:"page"`
		PageSize   int      `json:"page_size"`
	}
	if err := decodeOptionalJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid search payload: %v", err))
		return
	}
	if req.Page <= 0 {
		req.Page = 1
	}
	pageSize := req.PageSize
	if pageSize <= 0 {
		pageSize = 100
	} else if pageSize > 100 {
		pageSize = 100
	}
	var (
		items []model.MTeamTorrent
		total int
		err   error
	)
	if req.PageSize > 0 {
		if sized, ok := s.deps.MTeam.(MTeamSearchWithSizeService); ok {
			items, total, err = sized.SearchWithSize(r.Context(), strings.TrimSpace(req.Keyword), req.Categories, req.Page, pageSize)
		} else {
			items, total, err = s.deps.MTeam.Search(r.Context(), strings.TrimSpace(req.Keyword), req.Categories, req.Page)
		}
	} else {
		items, total, err = s.deps.MTeam.Search(r.Context(), strings.TrimSpace(req.Keyword), req.Categories, req.Page)
	}
	if err != nil {
		writeError(w, http.StatusBadGateway, fmt.Sprintf("mteam search failed: %v", err))
		return
	}
	if items == nil {
		items = []model.MTeamTorrent{}
	}
	writeOK(w, map[string]any{
		"items":       items,
		"total":       total,
		"page":        req.Page,
		"page_size":   pageSize,
		"total_pages": calcTotalPages(total, pageSize),
	})
}

var (
	// M-Team numeric category IDs mapped to VelaBox MediaType.
	mteamCategoryMediaType = map[string]model.MediaType{
		// Movie
		"401": model.MediaTypeMovie, // Movie(SD)
		"419": model.MediaTypeMovie, // Movie(HD)
		"420": model.MediaTypeMovie, // Movie(DVDiSO)
		"421": model.MediaTypeMovie, // Movie(Blu-Ray)
		"439": model.MediaTypeMovie, // Movie(Remux)
		// TV / Series / Short Drama
		"402": model.MediaTypeTV, // TV Series(HD)
		"403": model.MediaTypeTV, // TV Series(SD)
		"435": model.MediaTypeTV, // TV Series(DVDiSO)
		"438": model.MediaTypeTV, // TV Series(BD)
		"449": model.MediaTypeTV, // TV Series / Variety / Short Drama
		"450": model.MediaTypeTV, // TV Series / Short Drama
		// Anime
		"405": model.MediaTypeAnime, // Animation
	}

	// Strong episodic / multi-season title signals. Boundaries exclude ASCII alnum so
	// normal movie titles (e.g. "2012", "Se7en", "Blade Runner 2049", "Star Wars Episode 1")
	// do not false-positive.
	reManualMultiSeason = regexp.MustCompile(`(?i)(?:^|[^A-Za-z0-9])S0*[1-9]\d?\s*[\-~～至]\s*S?0*[1-9]\d?(?:$|[^A-Za-z0-9])`)
	reManualSeasonEp    = regexp.MustCompile(`(?i)(?:^|[^A-Za-z0-9])S0*\d{1,2}[\s._\-]*EP?0*\d{1,4}(?:(?:\s*[\-~～至]\s*)?(?:EP?)?0*\d{1,4}|v\d)?(?:$|[^A-Za-z0-9])`)
	reManualStandaloneS = regexp.MustCompile(`(?i)(?:^|[^A-Za-z0-9])S\d{2}(?:$|[^A-Za-z0-9])`)
	reManualWordSeason  = regexp.MustCompile(`(?i)(?:^|[^A-Za-z0-9])(?:Season[\s._\-]*0*[1-9]\d?(?:\s*[\-~～至]\s*(?:Season[\s._\-]*)?0*[1-9]\d?)?|(?:Complete|Full)[\s._\-]*Seasons?)(?:$|[^A-Za-z0-9])`)
	reManualEpRange     = regexp.MustCompile(`(?i)(?:^|[^A-Za-z0-9])EP?0*\d{1,4}\s*[\-~～至]\s*(?:EP?)?0*\d{1,4}(?:$|[^A-Za-z0-9])`)
	reManualSingleEp    = regexp.MustCompile(`(?i)(?:^|[^A-Za-z0-9])(?:EP0*\d{1,4}|Episode[\s._\-]*\d{2,4}|E\d{2,4})(?:v\d)?(?:$|[^A-Za-z0-9])`)
	reManualCNSeason    = regexp.MustCompile(`第\s*[零一二两三四五六七八九十百\d]+\s*(?:[\-~～至到]\s*第?\s*[零一二两三四五六七八九十百\d]+\s*)?季|全\s*[一二两三四五六七八九十百\d]+\s*季`)
	reManualCNEpisode   = regexp.MustCompile(`(?:全|共)\s*[一二两三四五六七八九十百千\d]+\s*[集话話]|(?:更(?:新)?至\s*)?第\s*[零一二两三四五六七八九十百千\d]+\s*(?:[\-~～至到]\s*第?\s*[零一二两三四五六七八九十百千\d]+\s*)?[集话話]|更(?:新)?至\s*[零一二两三四五六七八九十百千\d]+\s*[集话話]`)
)

func hasStrongEpisodicTitleSignal(title string) bool {
	s := strings.TrimSpace(title)
	if s == "" {
		return false
	}
	return reManualMultiSeason.MatchString(s) ||
		reManualSeasonEp.MatchString(s) ||
		reManualStandaloneS.MatchString(s) ||
		reManualWordSeason.MatchString(s) ||
		reManualEpRange.MatchString(s) ||
		reManualSingleEp.MatchString(s) ||
		reManualCNSeason.MatchString(s) ||
		reManualCNEpisode.MatchString(s)
}

func resolveManualDownloadMediaType(requested model.MediaType, title, category string) model.MediaType {
	reqType := model.MediaType(strings.ToLower(strings.TrimSpace(string(requested))))
	catType := mteamCategoryMediaType[strings.TrimSpace(category)]

	switch reqType {
	case model.MediaTypeTV, model.MediaTypeAnime:
		return reqType
	case model.MediaTypeMovie:
		if catType == model.MediaTypeAnime {
			return model.MediaTypeAnime
		}
		if hasStrongEpisodicTitleSignal(title) {
			return model.MediaTypeTV
		}
		return model.MediaTypeMovie
	case "", model.MediaTypeOther:
		if catType == model.MediaTypeAnime {
			return model.MediaTypeAnime
		}
		if hasStrongEpisodicTitleSignal(title) {
			return model.MediaTypeTV
		}
		if catType != "" {
			return catType
		}
		return model.MediaTypeOther
	default:
		return reqType
	}
}

func (s *Server) handleMTeamDownload(w http.ResponseWriter, r *http.Request) {
	if s.deps.MTeam == nil {
		writeServiceUnavailable(w, "mteam")
		return
	}
	if s.deps.Download == nil {
		writeServiceUnavailable(w, "download")
		return
	}
	var req struct {
		ID          string          `json:"id"`
		TorrentID   string          `json:"torrent_id"`
		DownloadURL string          `json:"download_url"`
		Title       string          `json:"title"`
		Category    string          `json:"category"`
		MediaType   model.MediaType `json:"media_type"`
		IsBrush     bool            `json:"is_brush"`
	}
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid download payload: %v", err))
		return
	}
	target := strings.TrimSpace(req.TorrentID)
	if target == "" {
		target = strings.TrimSpace(req.ID)
	}
	if target == "" {
		target = strings.TrimSpace(req.DownloadURL)
	}
	if target == "" {
		writeError(w, http.StatusBadRequest, "torrent_id or download_url is required")
		return
	}

	dlURL, err := s.deps.MTeam.GenDownloadURL(r.Context(), target)
	if err != nil {
		writeError(w, http.StatusBadGateway, fmt.Sprintf("generate mteam download url failed: %v", err))
		return
	}
	data, err := s.deps.MTeam.DownloadTorrentBytes(r.Context(), dlURL)
	if err != nil {
		writeError(w, http.StatusBadGateway, fmt.Sprintf("download torrent bytes failed: %v", err))
		return
	}

	nameBase := strings.TrimSpace(req.TorrentID)
	if nameBase == "" {
		nameBase = strings.TrimSpace(req.ID)
	}
	if nameBase == "" {
		nameBase = "download"
	}
	filename := fmt.Sprintf("mteam-%s.torrent", sanitizeFilenameToken(nameBase))

	title := strings.TrimSpace(req.Title)
	mediaType := resolveManualDownloadMediaType(req.MediaType, title, strings.TrimSpace(req.Category))
	task, err := s.deps.Download.SubmitTorrentBytes(r.Context(), filename, data, title, mediaType, req.IsBrush)
	if err != nil {
		if isSpaceGuardCircuitOpenError(err) {
			writeError(w, http.StatusServiceUnavailable, fmt.Sprintf("磁盘空间熔断保护已触发，无法提交下载: %v", err))
			return
		}
		writeError(w, http.StatusBadGateway, fmt.Sprintf("submit torrent to qbittorrent failed: %v", err))
		return
	}
	s.invalidateQBTorrentsCache()
	s.invalidateDashboardCache()
	writeOK(w, map[string]any{
		"download_url": dlURL,
		"filename":     filename,
		"media_type":   mediaType,
		"task":         task,
	})
}

func (s *Server) parseLargePackParams(r *http.Request) (float64, []string) {
	cfg := s.getConfigRO()
	minGB := cfg.MTeam.LargePackMinGB
	if raw := strings.TrimSpace(r.URL.Query().Get("min_gb")); raw != "" {
		if v, err := strconv.ParseFloat(raw, 64); err == nil && v >= 0 {
			minGB = v
		}
	}
	cats := parseCSVQuery(r, "categories")
	if len(cats) == 0 {
		cats = cfg.MTeam.LargePackCategories
	}
	return minGB, cats
}

func (s *Server) handleMTeamLargePacks(w http.ResponseWriter, r *http.Request) {
	if s.deps.MTeam == nil {
		writeServiceUnavailable(w, "mteam")
		return
	}
	minGB, cats := s.parseLargePackParams(r)
	forceRefresh := parseQueryBool(r, "refresh")
	cacheKey := fmt.Sprintf("%.3f|%s", minGB, strings.Join(cats, ","))
	torrents, err := s.largePacksCache.Get(r.Context(), cacheKey, forceRefresh, func(fetchCtx context.Context) ([]model.MTeamTorrent, error) {
		return s.deps.MTeam.FetchLargePacks(fetchCtx, minGB, cats)
	})
	if err != nil {
		writeError(w, http.StatusBadGateway, fmt.Sprintf("fetch large packs failed: %v", err))
		return
	}
	if torrents == nil {
		torrents = []model.MTeamTorrent{}
	}
	writeOK(w, map[string]any{
		"items":      torrents,
		"count":      len(torrents),
		"min_gb":     minGB,
		"categories": cats,
	})
}

func (s *Server) handleMTeamLargePacksRSS(w http.ResponseWriter, r *http.Request) {
	if s.deps.MTeam == nil {
		writeServiceUnavailable(w, "mteam")
		return
	}
	minGB, cats := s.parseLargePackParams(r)
	torrents, err := s.deps.MTeam.FetchLargePacks(r.Context(), minGB, cats)
	if err != nil {
		writeError(w, http.StatusBadGateway, fmt.Sprintf("fetch large packs failed: %v", err))
		return
	}
	xmlBytes, err := s.deps.MTeam.BuildLargePackRSSXML(torrents)
	if err != nil {
		writeError(w, http.StatusInternalServerError, fmt.Sprintf("build rss xml failed: %v", err))
		return
	}
	w.Header().Set("Content-Type", "application/rss+xml; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(xmlBytes)
}

// --- Brush ---

func (s *Server) handleBrushListTasks(w http.ResponseWriter, r *http.Request) {
	if s.deps.Brush == nil {
		writeServiceUnavailable(w, "brush")
		return
	}
	tasks, err := s.deps.Brush.ListTasks()
	if err != nil {
		writeError(w, http.StatusInternalServerError, fmt.Sprintf("list brush tasks failed: %v", err))
		return
	}
	masked := make([]model.BrushTask, len(tasks))
	for i, t := range tasks {
		masked[i] = maskBrushTaskSecrets(t)
	}
	writeOK(w, masked)
}

func (s *Server) handleBrushGetTask(w http.ResponseWriter, r *http.Request) {
	if s.deps.Brush == nil {
		writeServiceUnavailable(w, "brush")
		return
	}
	id, err := parsePathInt64(r, "id")
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid brush task id")
		return
	}
	task, err := s.deps.Brush.GetTask(id)
	if err != nil || task == nil {
		writeError(w, http.StatusNotFound, fmt.Sprintf("brush task %d not found: %v", id, err))
		return
	}
	writeOK(w, maskBrushTaskSecrets(*task))
}

func validateRegexPair(includeRegex, excludeRegex string) error {
	if re := strings.TrimSpace(includeRegex); re != "" {
		if _, err := regexp.Compile(re); err != nil {
			return fmt.Errorf("invalid include_regex: %w", err)
		}
	}
	if re := strings.TrimSpace(excludeRegex); re != "" {
		if _, err := regexp.Compile(re); err != nil {
			return fmt.Errorf("invalid exclude_regex: %w", err)
		}
	}
	return nil
}

func validateAndNormalizeBrushTask(task *model.BrushTask) error {
	task.Name = strings.TrimSpace(task.Name)
	if task.Name == "" {
		return errors.New("brush task name is required")
	}

	task.SourceType = strings.ToLower(strings.TrimSpace(task.SourceType))
	if task.SourceType == "" {
		task.SourceType = "mteam_large_pack"
	}
	switch task.SourceType {
	case "rss", "mteam_search", "mteam_large_pack":
	default:
		return fmt.Errorf("invalid source_type %q: must be rss, mteam_search, or mteam_large_pack", task.SourceType)
	}

	task.State = strings.ToUpper(strings.TrimSpace(task.State))
	if task.State == "" {
		task.State = "Y"
	}
	switch task.State {
	case "Y", "S", "N":
	default:
		return fmt.Errorf("invalid state %q: must be Y, S, or N", task.State)
	}

	return validateRegexPair(task.Rule.IncludeRegex, task.Rule.ExcludeRegex)
}

func (s *Server) handleBrushSaveTask(w http.ResponseWriter, r *http.Request) {
	if s.deps.Brush == nil {
		writeServiceUnavailable(w, "brush")
		return
	}
	var task model.BrushTask
	if err := decodeJSON(r, &task); err != nil {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid brush task payload: %v", err))
		return
	}
	task.ID = 0
	task.DownloadCount = 0
	task.RemoveCount = 0
	task.DownloadBytes = 0
	task.UploadBytes = 0
	if err := validateAndNormalizeBrushTask(&task); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	id, err := s.deps.Brush.SaveTask(&task)
	if err != nil {
		writeError(w, http.StatusInternalServerError, fmt.Sprintf("save brush task failed: %v", err))
		return
	}
	task.ID = id
	s.invalidateBrushCache()
	s.invalidateDashboardCache()
	writeOK(w, maskBrushTaskSecrets(task))
}

func (s *Server) handleBrushUpdateTask(w http.ResponseWriter, r *http.Request) {
	if s.deps.Brush == nil {
		writeServiceUnavailable(w, "brush")
		return
	}
	id, err := parsePathInt64(r, "id")
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid brush task id")
		return
	}
	existing, err := s.deps.Brush.GetTask(id)
	if err != nil || existing == nil {
		writeError(w, http.StatusNotFound, fmt.Sprintf("brush task %d not found", id))
		return
	}
	task := *existing
	if err := decodeJSON(r, &task); err != nil {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid brush task payload: %v", err))
		return
	}
	restoreMaskedURLSecrets(&task.RSSURL, existing.RSSURL)
	task.ID = id
	// Preserve existing stats fields regardless of payload.
	task.DownloadCount = existing.DownloadCount
	task.RemoveCount = existing.RemoveCount
	task.DownloadBytes = existing.DownloadBytes
	task.UploadBytes = existing.UploadBytes
	if err := validateAndNormalizeBrushTask(&task); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if _, err := s.deps.Brush.SaveTask(&task); err != nil {
		writeError(w, http.StatusInternalServerError, fmt.Sprintf("update brush task failed: %v", err))
		return
	}
	s.invalidateBrushCache()
	s.invalidateDashboardCache()
	writeOK(w, maskBrushTaskSecrets(task))
}

func (s *Server) handleBrushStats(w http.ResponseWriter, r *http.Request) {
	if s.deps.Brush == nil {
		writeServiceUnavailable(w, "brush")
		return
	}
	forceRefresh := parseQueryBool(r, "refresh")
	stats, err := s.brushStatsCache.Get(r.Context(), forceRefresh, func(fetchCtx context.Context) (*model.BrushStats, error) {
		return s.deps.Brush.GetStats(fetchCtx)
	})
	if err != nil {
		writeError(w, http.StatusInternalServerError, fmt.Sprintf("get brush stats failed: %v", err))
		return
	}
	writeOK(w, stats)
}

func (s *Server) handleBrushDeleteTask(w http.ResponseWriter, r *http.Request) {
	if s.deps.Brush == nil {
		writeServiceUnavailable(w, "brush")
		return
	}
	id, err := parsePathInt64(r, "id")
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid brush task id")
		return
	}
	if err := s.deps.Brush.DeleteTask(id); err != nil {
		writeError(w, http.StatusInternalServerError, fmt.Sprintf("delete brush task failed: %v", err))
		return
	}
	s.invalidateBrushCache()
	s.invalidateDashboardCache()
	writeOK(w, map[string]any{"deleted": id})
}

func (s *Server) handleBrushRunTask(w http.ResponseWriter, r *http.Request) {
	if s.deps.Brush == nil {
		writeServiceUnavailable(w, "brush")
		return
	}
	id, err := parsePathInt64(r, "id")
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid brush task id")
		return
	}
	res, err := s.deps.Brush.RunTask(r.Context(), id)
	if err != nil {
		lowerMsg := strings.ToLower(err.Error())
		switch {
		case isSpaceGuardCircuitOpenError(err):
			writeError(w, http.StatusServiceUnavailable, fmt.Sprintf("磁盘空间熔断保护已触发，无法启动刷流任务: %v", err))
		case errors.Is(err, sql.ErrNoRows) || strings.Contains(lowerMsg, "not found"):
			writeError(w, http.StatusNotFound, fmt.Sprintf("brush task %d not found: %v", id, err))
		case strings.Contains(lowerMsg, "invalid include_regex") ||
			strings.Contains(lowerMsg, "invalid exclude_regex") ||
			strings.Contains(lowerMsg, "invalid regex") ||
			strings.Contains(lowerMsg, "error parsing regexp"):
			writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid brush task regex: %v", err))
		default:
			writeError(w, http.StatusBadGateway, fmt.Sprintf("run brush task failed: %v", err))
		}
		return
	}
	s.invalidateQBTorrentsCache()
	s.invalidateDashboardCache()
	writeOK(w, res)
}

func (s *Server) handleBrushClean(w http.ResponseWriter, r *http.Request) {
	if s.deps.Brush == nil {
		writeServiceUnavailable(w, "brush")
		return
	}
	res, err := s.deps.Brush.CheckAndClean(r.Context())
	if err != nil {
		writeError(w, http.StatusBadGateway, fmt.Sprintf("brush clean failed: %v", err))
		return
	}
	s.invalidateQBTorrentsCache()
	s.invalidateDashboardCache()
	writeOK(w, res)
}

func (s *Server) handleBrushListTorrents(w http.ResponseWriter, r *http.Request) {
	if s.deps.Brush == nil {
		writeServiceUnavailable(w, "brush")
		return
	}
	var taskID int64
	if raw := strings.TrimSpace(r.URL.Query().Get("task_id")); raw != "" {
		v, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || v < 0 {
			writeError(w, http.StatusBadRequest, "invalid task_id")
			return
		}
		taskID = v
	}
	status := strings.TrimSpace(r.URL.Query().Get("status"))
	if page, pageSize, paged := parsePagination(r, 20); paged {
		if ps, ok := s.deps.Brush.(BrushPagedService); ok {
			list, total, err := ps.ListTorrentsDetailedPaged(r.Context(), taskID, status, pageSize, (page-1)*pageSize)
			if err != nil {
				writeError(w, http.StatusInternalServerError, fmt.Sprintf("list brush torrents failed: %v", err))
				return
			}
			if total == 0 {
				page = 1
			} else if tp := calcTotalPages(total, pageSize); tp > 0 && page > tp {
				page = tp
				list, total, err = ps.ListTorrentsDetailedPaged(r.Context(), taskID, status, pageSize, (page-1)*pageSize)
				if err != nil {
					writeError(w, http.StatusInternalServerError, fmt.Sprintf("list brush torrents failed: %v", err))
					return
				}
				if total == 0 {
					page = 1
				}
			}
			if list == nil {
				list = []model.BrushTorrent{}
			}
			writeOK(w, newPagedResult(list, total, page, pageSize, nil))
			return
		}
		list, err := s.deps.Brush.ListTorrentsDetailed(r.Context(), taskID, status, maxQueryLimit)
		if err != nil {
			writeError(w, http.StatusInternalServerError, fmt.Sprintf("list brush torrents failed: %v", err))
			return
		}
		sliced, actualPage := slicePage(list, page, pageSize)
		writeOK(w, newPagedResult(sliced, len(list), actualPage, pageSize, nil))
		return
	}

	limit := parseQueryInt(r, "limit", 200)
	list, err := s.deps.Brush.ListTorrentsDetailed(r.Context(), taskID, status, limit)
	if err != nil {
		writeError(w, http.StatusInternalServerError, fmt.Sprintf("list brush torrents failed: %v", err))
		return
	}
	if list == nil {
		list = []model.BrushTorrent{}
	}
	writeOK(w, list)
}

// --- qBittorrent / Downloads ---

func (s *Server) handleQBStatus(w http.ResponseWriter, r *http.Request) {
	if s.deps.Download == nil {
		writeServiceUnavailable(w, "download")
		return
	}
	forceRefresh := parseQueryBool(r, "refresh")
	st, err := s.qbStatusCache.Get(r.Context(), forceRefresh, func(fetchCtx context.Context) (any, error) {
		return s.deps.Download.GetStatus(fetchCtx)
	})
	if err != nil {
		writeError(w, http.StatusBadGateway, fmt.Sprintf("qbittorrent status failed: %v", err))
		return
	}
	writeOK(w, st)
}

func (s *Server) handleQBTorrents(w http.ResponseWriter, r *http.Request) {
	if s.deps.Download == nil {
		writeServiceUnavailable(w, "download")
		return
	}
	categoryFilter := strings.TrimSpace(r.URL.Query().Get("category"))
	stateFilter := strings.TrimSpace(r.URL.Query().Get("state"))
	keyword := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("q")))
	page, pageSize, paged := parsePagination(r, 20)

	catSvc, hasCatSvc := s.deps.Download.(DownloadCategoryTorrentsService)
	cacheKey := ""
	if hasCatSvc {
		cacheKey = categoryFilter
	}

	var (
		list []model.QBTorrent
		err  error
	)
	if paged {
		list, err = s.getQBTorrentsPagedCached(r.Context(), cacheKey, hasCatSvc, catSvc)
	} else {
		if hasCatSvc {
			list, err = catSvc.ListTorrentsByCategory(r.Context(), categoryFilter)
		} else {
			list, err = s.deps.Download.ListTorrents(r.Context())
		}
	}
	if err != nil {
		writeError(w, http.StatusBadGateway, fmt.Sprintf("list qbittorrent torrents failed: %v", err))
		return
	}

	hasFilter := categoryFilter != "" || stateFilter != "" || keyword != ""
	if paged {
		if !hasFilter {
			total := len(list)
			if total == 0 {
				writeOK(w, newPagedResult([]model.QBTorrent{}, 0, 1, pageSize, nil))
				return
			}
			tp := calcTotalPages(total, pageSize)
			actualPage := page
			if actualPage < 1 {
				actualPage = 1
			}
			if tp > 0 && actualPage > tp {
				actualPage = tp
			}
			start := (actualPage - 1) * pageSize
			end := start + pageSize
			if end > total {
				end = total
			}
			writeOK(w, newPagedResult(list[start:end], total, actualPage, pageSize, nil))
			return
		}

		// O(pageSize) filtered pagination without allocating a full filtered copy.
		if page < 1 {
			page = 1
		}
		start := (page - 1) * pageSize
		end := start + pageSize
		capHint := pageSize
		if len(list) < capHint {
			capHint = len(list)
		}
		pageItems := make([]model.QBTorrent, 0, capHint)
		total := 0
		for i := range list {
			if !matchesQBTorrentFilter(&list[i], categoryFilter, stateFilter, keyword) {
				continue
			}
			if total >= start && total < end {
				pageItems = append(pageItems, list[i])
			}
			total++
		}
		if total == 0 {
			writeOK(w, newPagedResult([]model.QBTorrent{}, 0, 1, pageSize, nil))
			return
		}
		tp := calcTotalPages(total, pageSize)
		actualPage := page
		if actualPage > tp {
			actualPage = tp
			lastStart := (actualPage - 1) * pageSize
			pageItems = pageItems[:0]
			matched := 0
			for i := range list {
				if !matchesQBTorrentFilter(&list[i], categoryFilter, stateFilter, keyword) {
					continue
				}
				if matched >= lastStart {
					pageItems = append(pageItems, list[i])
					if len(pageItems) >= pageSize {
						break
					}
				}
				matched++
			}
		}
		writeOK(w, newPagedResult(pageItems, total, actualPage, pageSize, nil))
		return
	}

	if hasFilter {
		filtered := make([]model.QBTorrent, 0)
		for i := range list {
			if matchesQBTorrentFilter(&list[i], categoryFilter, stateFilter, keyword) {
				filtered = append(filtered, list[i])
			}
		}
		list = filtered
	}
	if list == nil {
		list = []model.QBTorrent{}
	}
	writeOK(w, list)
}

func canonicalQBState(st string) string {
	switch st {
	case "stoppedDL":
		return "pausedDL"
	case "stoppedUP":
		return "pausedUP"
	default:
		return st
	}
}

func matchesQBTorrentFilter(t *model.QBTorrent, categoryFilter, stateFilter, keyword string) bool {
	if categoryFilter != "" && t.Category != categoryFilter {
		return false
	}
	if stateFilter != "" && canonicalQBState(t.State) != canonicalQBState(stateFilter) {
		return false
	}
	if keyword != "" &&
		!strings.Contains(strings.ToLower(t.Name), keyword) &&
		!strings.Contains(strings.ToLower(t.Tags), keyword) &&
		!strings.Contains(strings.ToLower(t.Category), keyword) {
		return false
	}
	return true
}

func (s *Server) getQBTorrentsPagedCached(ctx context.Context, cacheKey string, hasCatSvc bool, catSvc DownloadCategoryTorrentsService) ([]model.QBTorrent, error) {
	s.qbCacheMu.Lock()
	if s.qbCacheList != nil && (s.qbCacheCat == "" || s.qbCacheCat == cacheKey) {
		age := time.Since(s.qbCacheAt)
		if age < qbTorrentsCacheTTL {
			list := s.qbCacheList
			s.qbCacheMu.Unlock()
			return list, nil
		}
		if age < qbTorrentsStaleTTL {
			list := s.qbCacheList
			var existing *qbTorrentsFlight
			if s.qbCacheFlights != nil {
				if f := s.qbCacheFlights[""]; f != nil {
					existing = f
				} else if f := s.qbCacheFlights[cacheKey]; f != nil {
					existing = f
				}
			}
			if existing == nil {
				s.startQBTorrentsFlightLocked(cacheKey, hasCatSvc, catSvc, true)
			}
			s.qbCacheMu.Unlock()
			return list, nil
		}
	}
	var existing *qbTorrentsFlight
	if s.qbCacheFlights != nil {
		if f := s.qbCacheFlights[""]; f != nil {
			existing = f
		} else if f := s.qbCacheFlights[cacheKey]; f != nil {
			existing = f
		}
	}
	if existing != nil {
		existing.waiters++
		s.qbCacheMu.Unlock()
		return s.waitQBTorrentsFlight(ctx, existing)
	}

	f := s.startQBTorrentsFlightLocked(cacheKey, hasCatSvc, catSvc, false)
	s.qbCacheMu.Unlock()
	return s.waitQBTorrentsFlight(ctx, f)
}

func (s *Server) startQBTorrentsFlightLocked(cacheKey string, hasCatSvc bool, catSvc DownloadCategoryTorrentsService, background bool) *qbTorrentsFlight {
	if s.qbCacheFlights == nil {
		s.qbCacheFlights = make(map[string]*qbTorrentsFlight)
	}
	flightCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	waiters := 1
	if background {
		waiters = 0
	}
	f := &qbTorrentsFlight{
		done:       make(chan struct{}),
		gen:        s.qbCacheGen,
		cat:        cacheKey,
		waiters:    waiters,
		background: background,
		cancel:     cancel,
	}
	s.qbCacheFlights[cacheKey] = f

	go func() {
		defer cancel()
		var (
			fetched []model.QBTorrent
			err     error
		)
		if hasCatSvc {
			fetched, err = catSvc.ListTorrentsByCategory(flightCtx, cacheKey)
		} else {
			fetched, err = s.deps.Download.ListTorrents(flightCtx)
		}
		if err == nil && fetched == nil {
			fetched = []model.QBTorrent{}
		}

		s.qbCacheMu.Lock()
		f.list = fetched
		f.err = err
		if err == nil && s.qbCacheGen == f.gen {
			if cacheKey == "" || s.qbCacheList == nil || s.qbCacheCat != "" || time.Since(s.qbCacheAt) >= qbTorrentsCacheTTL {
				s.qbCacheCat = cacheKey
				s.qbCacheAt = time.Now()
				s.qbCacheList = fetched
			}
		}
		if s.qbCacheFlights != nil && s.qbCacheFlights[cacheKey] == f {
			delete(s.qbCacheFlights, cacheKey)
		}
		close(f.done)
		s.qbCacheMu.Unlock()
	}()
	return f
}

func (s *Server) waitQBTorrentsFlight(ctx context.Context, f *qbTorrentsFlight) ([]model.QBTorrent, error) {
	select {
	case <-f.done:
		return f.list, f.err
	case <-ctx.Done():
		s.qbCacheMu.Lock()
		f.waiters--
		if !f.background && f.waiters <= 0 {
			if s.qbCacheFlights != nil && s.qbCacheFlights[f.cat] == f {
				delete(s.qbCacheFlights, f.cat)
			}
			f.cancel()
		}
		s.qbCacheMu.Unlock()
		return nil, ctx.Err()
	}
}

func (s *Server) handleQBTasks(w http.ResponseWriter, r *http.Request) {
	if s.deps.Download == nil {
		writeServiceUnavailable(w, "download")
		return
	}
	keyword := strings.TrimSpace(r.URL.Query().Get("q"))
	organizedFilter := strings.TrimSpace(r.URL.Query().Get("organized"))
	if page, pageSize, paged := parsePagination(r, 20); paged {
		if ps, ok := s.deps.Download.(DownloadPagedService); ok {
			list, total, err := ps.ListSyncedTasksPaged(pageSize, (page-1)*pageSize, keyword, organizedFilter)
			if err != nil {
				writeError(w, http.StatusInternalServerError, fmt.Sprintf("list download tasks failed: %v", err))
				return
			}
			if total == 0 {
				page = 1
			} else if tp := calcTotalPages(total, pageSize); tp > 0 && page > tp {
				page = tp
				list, total, err = ps.ListSyncedTasksPaged(pageSize, (page-1)*pageSize, keyword, organizedFilter)
				if err != nil {
					writeError(w, http.StatusInternalServerError, fmt.Sprintf("list download tasks failed: %v", err))
					return
				}
				if total == 0 {
					page = 1
				}
			}
			if list == nil {
				list = []model.DownloadTask{}
			}
			writeOK(w, newPagedResult(list, total, page, pageSize, nil))
			return
		}
		tasks, err := s.deps.Download.ListSyncedTasks(maxQueryLimit)
		if err != nil {
			writeError(w, http.StatusInternalServerError, fmt.Sprintf("list download tasks failed: %v", err))
			return
		}
		tasks = filterDownloadTasksInMem(tasks, keyword, organizedFilter)
		sliced, actualPage := slicePage(tasks, page, pageSize)
		writeOK(w, newPagedResult(sliced, len(tasks), actualPage, pageSize, nil))
		return
	}

	limit := parseQueryInt(r, "limit", 200)
	tasks, err := s.deps.Download.ListSyncedTasks(limit)
	if err != nil {
		writeError(w, http.StatusInternalServerError, fmt.Sprintf("list download tasks failed: %v", err))
		return
	}
	if keyword != "" || organizedFilter != "" {
		tasks = filterDownloadTasksInMem(tasks, keyword, organizedFilter)
	}
	if tasks == nil {
		tasks = []model.DownloadTask{}
	}
	writeOK(w, tasks)
}

func (s *Server) handleQBDownload(w http.ResponseWriter, r *http.Request) {
	if s.deps.Download == nil {
		writeServiceUnavailable(w, "download")
		return
	}
	var req struct {
		URL       string          `json:"url"`
		Title     string          `json:"title"`
		MediaType model.MediaType `json:"media_type"`
		IsBrush   bool            `json:"is_brush"`
	}
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid download payload: %v", err))
		return
	}
	req.URL = strings.TrimSpace(req.URL)
	if req.URL == "" {
		writeError(w, http.StatusBadRequest, "url is required")
		return
	}
	if req.MediaType == "" {
		req.MediaType = model.MediaTypeOther
	}
	task, err := s.deps.Download.SubmitURL(r.Context(), req.URL, strings.TrimSpace(req.Title), req.MediaType, req.IsBrush)
	if err != nil {
		if isSpaceGuardCircuitOpenError(err) {
			writeError(w, http.StatusServiceUnavailable, fmt.Sprintf("磁盘空间熔断保护已触发，无法提交下载: %v", err))
			return
		}
		writeError(w, http.StatusBadGateway, fmt.Sprintf("submit download url failed: %v", err))
		return
	}
	s.invalidateQBTorrentsCache()
	s.invalidateDashboardCache()
	writeOK(w, task)
}

func (s *Server) handleQBControl(w http.ResponseWriter, r *http.Request) {
	if s.deps.Download == nil {
		writeServiceUnavailable(w, "download")
		return
	}
	hash := strings.TrimSpace(r.PathValue("hash"))
	action := strings.TrimSpace(r.PathValue("action"))
	if hash == "" || action == "" {
		writeError(w, http.StatusBadRequest, "hash and action are required")
		return
	}
	var req struct {
		DeleteFiles bool `json:"delete_files"`
		Force       bool `json:"force"`
	}
	if err := decodeOptionalJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid control payload: %v", err))
		return
	}
	if parseQueryBool(r, "delete_files") {
		req.DeleteFiles = true
	}
	if parseQueryBool(r, "force") {
		req.Force = true
	}
	if err := s.deps.Download.Control(r.Context(), hash, action, req.DeleteFiles, req.Force); err != nil {
		lowerMsg := strings.ToLower(err.Error())
		switch {
		case errors.Is(err, download.ErrTorrentProtected) || strings.Contains(lowerMsg, "protected"):
			writeError(w, http.StatusConflict, fmt.Sprintf("qbittorrent control rejected: %v", err))
		case strings.Contains(lowerMsg, "unsupported") || strings.Contains(lowerMsg, "empty torrent hash"):
			writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid qbittorrent control request: %v", err))
		default:
			writeError(w, http.StatusBadGateway, fmt.Sprintf("qbittorrent control failed: %v", err))
		}
		return
	}
	s.invalidateQBTorrentsCache()
	s.invalidateDashboardCache()
	writeOK(w, map[string]any{
		"hash":         hash,
		"action":       action,
		"delete_files": req.DeleteFiles,
		"force":        req.Force,
	})
}

type qbSyncSummary struct {
	Total                int `json:"total"`
	Downloading          int `json:"downloading"`
	Seeding              int `json:"seeding"`
	CompletedUnorganized int `json:"completed_unorganized"`
}

func (s *Server) handleQBSync(w http.ResponseWriter, r *http.Request) {
	if s.deps.Download == nil {
		writeServiceUnavailable(w, "download")
		return
	}
	res, err := s.deps.Download.SyncTorrents(r.Context())
	if err != nil {
		writeError(w, http.StatusBadGateway, fmt.Sprintf("sync torrents failed: %v", err))
		return
	}
	s.invalidateQBTorrentsCache()
	s.invalidateDashboardCache()
	if parseQueryBool(r, "summary_only") {
		switch sr := res.(type) {
		case *download.SyncResult:
			if sr != nil {
				writeOK(w, qbSyncSummary{
					Total:                sr.Total,
					Downloading:          sr.Downloading,
					Seeding:              sr.Seeding,
					CompletedUnorganized: sr.CompletedUnorganized,
				})
				return
			}
		case download.SyncResult:
			writeOK(w, qbSyncSummary{
				Total:                sr.Total,
				Downloading:          sr.Downloading,
				Seeding:              sr.Seeding,
				CompletedUnorganized: sr.CompletedUnorganized,
			})
			return
		}
	}
	writeOK(w, res)
}

func (s *Server) handleQBSyncCategories(w http.ResponseWriter, r *http.Request) {
	if s.deps.Download == nil {
		writeServiceUnavailable(w, "download")
		return
	}
	count, err := s.deps.Download.SyncCategories(r.Context())
	if err != nil {
		writeError(w, http.StatusBadGateway, fmt.Sprintf("sync categories failed: %v", err))
		return
	}
	s.invalidateDashboardCache()
	writeOK(w, map[string]any{"synced": count})
}

func (s *Server) handleQBAutoRemove(w http.ResponseWriter, r *http.Request) {
	if s.deps.Download == nil {
		writeServiceUnavailable(w, "download")
		return
	}
	res, err := s.deps.Download.RunAutoRemove(r.Context())
	if err != nil {
		writeError(w, http.StatusBadGateway, fmt.Sprintf("auto remove failed: %v", err))
		return
	}
	s.invalidateQBTorrentsCache()
	s.invalidateDashboardCache()
	writeOK(w, res)
}

// --- Douban & Subscriptions ---

func (s *Server) handleDoubanSync(w http.ResponseWriter, r *http.Request) {
	if s.deps.Subscribe == nil {
		writeServiceUnavailable(w, "subscribe")
		return
	}
	clearWriteDeadline(w)
	res, err := s.deps.Subscribe.SyncDouban(r.Context())
	if err != nil {
		writeError(w, http.StatusBadGateway, fmt.Sprintf("douban sync failed: %v", err))
		return
	}
	s.invalidateQBTorrentsCache()
	s.invalidateDashboardCache()
	writeOK(w, res)
}

func (s *Server) handleDoubanSearch(w http.ResponseWriter, r *http.Request) {
	if s.deps.Subscribe == nil {
		writeServiceUnavailable(w, "subscribe")
		return
	}
	q := strings.TrimSpace(r.URL.Query().Get("q"))
	if q == "" {
		q = strings.TrimSpace(r.URL.Query().Get("keyword"))
	}
	if q == "" {
		writeError(w, http.StatusBadRequest, "query parameter q is required")
		return
	}
	items, err := s.deps.Subscribe.SearchDouban(r.Context(), q)
	if err != nil {
		writeError(w, http.StatusBadGateway, fmt.Sprintf("douban search failed: %v", err))
		return
	}
	if items == nil {
		items = []model.DoubanItem{}
	}
	writeOK(w, items)
}

func (s *Server) handleSubList(w http.ResponseWriter, r *http.Request) {
	if s.deps.Subscribe == nil {
		writeServiceUnavailable(w, "subscribe")
		return
	}
	state := strings.TrimSpace(r.URL.Query().Get("state"))
	searchStatus := strings.TrimSpace(r.URL.Query().Get("search_status"))
	keyword := strings.TrimSpace(r.URL.Query().Get("q"))

	if page, pageSize, paged := parsePagination(r, 20); paged {
		if ps, ok := s.deps.Subscribe.(SubscribePagedService); ok {
			list, total, stats, err := ps.ListPaged(state, searchStatus, keyword, pageSize, (page-1)*pageSize)
			if err != nil {
				writeError(w, http.StatusInternalServerError, fmt.Sprintf("list subscriptions failed: %v", err))
				return
			}
			if total == 0 {
				page = 1
			} else if tp := calcTotalPages(total, pageSize); tp > 0 && page > tp {
				page = tp
				list, total, stats, err = ps.ListPaged(state, searchStatus, keyword, pageSize, (page-1)*pageSize)
				if err != nil {
					writeError(w, http.StatusInternalServerError, fmt.Sprintf("list subscriptions failed: %v", err))
					return
				}
				if total == 0 {
					page = 1
				}
			}
			if list == nil {
				list = []model.Subscription{}
			}
			writeOK(w, newPagedResult(list, total, page, pageSize, stats))
			return
		}
		all, err := s.deps.Subscribe.List("")
		if err != nil {
			writeError(w, http.StatusInternalServerError, fmt.Sprintf("list subscriptions failed: %v", err))
			return
		}
		var stats model.SubscriptionStats
		stats.Total = len(all)
		filtered := make([]model.Subscription, 0, len(all))
		lowerKW := strings.ToLower(keyword)
		for _, sub := range all {
			switch sub.State {
			case "active":
				stats.Active++
			case "completed":
				stats.Completed++
			case "paused":
				stats.Paused++
			}
			if state != "" {
				if state == "unfinished" {
					if sub.State == "completed" {
						continue
					}
				} else if sub.State != state {
					continue
				}
			}
			if searchStatus != "" {
				if searchStatus == "unsearched" {
					if sub.LastSearchStatus != "" {
						continue
					}
				} else if sub.LastSearchStatus != searchStatus {
					continue
				}
			}
			if lowerKW != "" && !matchesSubKeyword(sub, lowerKW) {
				continue
			}
			filtered = append(filtered, sub)
		}
		sliced, actualPage := slicePage(filtered, page, pageSize)
		writeOK(w, newPagedResult(sliced, len(filtered), actualPage, pageSize, stats))
		return
	}

	listState := state
	if listState == "unfinished" {
		listState = ""
	}
	list, err := s.deps.Subscribe.List(listState)
	if err != nil {
		writeError(w, http.StatusInternalServerError, fmt.Sprintf("list subscriptions failed: %v", err))
		return
	}
	if state == "unfinished" || searchStatus != "" || keyword != "" {
		lowerKW := strings.ToLower(keyword)
		filtered := make([]model.Subscription, 0, len(list))
		for _, sub := range list {
			if state == "unfinished" && sub.State == "completed" {
				continue
			}
			if searchStatus != "" {
				if searchStatus == "unsearched" {
					if sub.LastSearchStatus != "" {
						continue
					}
				} else if sub.LastSearchStatus != searchStatus {
					continue
				}
			}
			if lowerKW != "" && !matchesSubKeyword(sub, lowerKW) {
				continue
			}
			filtered = append(filtered, sub)
		}
		list = filtered
	}
	if list == nil {
		list = []model.Subscription{}
	}
	writeOK(w, list)
}

func (s *Server) handleSubSave(w http.ResponseWriter, r *http.Request) {
	if s.deps.Subscribe == nil {
		writeServiceUnavailable(w, "subscribe")
		return
	}
	var sub model.Subscription
	if err := decodeJSON(r, &sub); err != nil {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid subscription payload: %v", err))
		return
	}
	sub.ID = 0
	sub.Title = strings.TrimSpace(sub.Title)
	if sub.Title == "" {
		writeError(w, http.StatusBadRequest, "subscription title is required")
		return
	}
	if err := validateRegexPair(sub.IncludeRegex, sub.ExcludeRegex); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if sub.MediaType == "" {
		sub.MediaType = model.MediaTypeMovie
	}
	if sub.MediaType == model.MediaTypeMovie {
		sub.Season = 0
		sub.MissingEpisodes = nil
	}
	if sub.Source == "" {
		sub.Source = "manual"
	}
	if sub.State == "completed" {
		if sub.CompletedAt.IsZero() {
			sub.CompletedAt = time.Now()
		}
		if sub.LastSearchStatus == "" {
			sub.LastSearchStatus = "completed"
		}
		if sub.LastSearchMessage == "" {
			sub.LastSearchMessage = "已手动标记为已完成"
		}
		sub.MissingEpisodes = nil
	}
	id, err := s.deps.Subscribe.Save(&sub)
	if err != nil {
		writeError(w, http.StatusInternalServerError, fmt.Sprintf("save subscription failed: %v", err))
		return
	}
	sub.ID = id
	s.invalidateDashboardCache()
	writeOK(w, sub)
}

func (s *Server) handleSubUpdate(w http.ResponseWriter, r *http.Request) {
	if s.deps.Subscribe == nil {
		writeServiceUnavailable(w, "subscribe")
		return
	}
	id, err := parsePathInt64(r, "id")
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid subscription id")
		return
	}
	existing, err := s.deps.Subscribe.Get(id)
	if err != nil || existing == nil {
		writeError(w, http.StatusNotFound, fmt.Sprintf("subscription %d not found", id))
		return
	}
	sub := *existing
	if existing.MissingEpisodes != nil {
		sub.MissingEpisodes = append([]int(nil), existing.MissingEpisodes...)
	}
	rawBody, readErr := io.ReadAll(io.LimitReader(r.Body, maxJSONBodyBytes+1))
	if readErr != nil {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("read subscription payload: %v", readErr))
		return
	}
	if int64(len(rawBody)) > maxJSONBodyBytes {
		writeError(w, http.StatusRequestEntityTooLarge, "subscription payload too large")
		return
	}
	var rawFields map[string]json.RawMessage
	if err := json.Unmarshal(rawBody, &rawFields); err != nil {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid subscription payload: %v", err))
		return
	}
	_, explicitMissingEps := rawFields["missing_episodes"]
	if err := json.Unmarshal(rawBody, &sub); err != nil {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid subscription payload: %v", err))
		return
	}
	sub.ID = id
	sub.Title = strings.TrimSpace(sub.Title)
	if sub.Title == "" {
		writeError(w, http.StatusBadRequest, "subscription title is required")
		return
	}
	if err := validateRegexPair(sub.IncludeRegex, sub.ExcludeRegex); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if sub.MediaType == "" {
		sub.MediaType = existing.MediaType
	}
	if sub.Source == "" {
		sub.Source = existing.Source
	}
	if sub.State == "" {
		sub.State = existing.State
	}

	// Protect read-only server-managed metadata fields regardless of payload.
	sub.CreatedAt = existing.CreatedAt
	sub.LastSearchedAt = existing.LastSearchedAt
	sub.LastSearchStatus = existing.LastSearchStatus
	sub.LastSearchMessage = existing.LastSearchMessage
	sub.LastCandidates = existing.LastCandidates
	sub.LastMatched = existing.LastMatched
	sub.CompletedAt = existing.CompletedAt

	criteriaChanged := sub.Title != existing.Title ||
		sub.OriginalTitle != existing.OriginalTitle ||
		sub.Year != existing.Year ||
		sub.MediaType != existing.MediaType ||
		sub.SearchKeyword != existing.SearchKeyword ||
		sub.Resolution != existing.Resolution ||
		sub.Quality != existing.Quality ||
		sub.IncludeRegex != existing.IncludeRegex ||
		sub.ExcludeRegex != existing.ExcludeRegex ||
		sub.PreferFree != existing.PreferFree ||
		sub.Season != existing.Season ||
		sub.TotalEpisodes != existing.TotalEpisodes ||
		sub.StartEpisode != existing.StartEpisode

	manuallyCompleted := existing.State != "completed" && sub.State == "completed"
	reactivated := existing.State == "completed" && sub.State != "completed"
	if manuallyCompleted {
		sub.CompletedAt = time.Now()
		sub.LastSearchStatus = "completed"
		sub.LastSearchMessage = "已手动标记为已完成"
		sub.MissingEpisodes = nil
	} else if reactivated || criteriaChanged {
		sub.CompletedAt = time.Time{}
		if reactivated || sub.LastSearchStatus == "completed" {
			sub.LastSearchStatus = ""
			sub.LastSearchMessage = ""
		}
	}

	if sub.MediaType == model.MediaTypeMovie {
		sub.Season = 0
		sub.MissingEpisodes = nil
	} else if !manuallyCompleted {
		if explicitMissingEps {
			// Respect user-selected episode list from the episode picker (positive, deduped, sorted).
			seen := make(map[int]struct{}, len(sub.MissingEpisodes))
			cleaned := make([]int, 0, len(sub.MissingEpisodes))
			for _, ep := range sub.MissingEpisodes {
				if ep > 0 && (sub.TotalEpisodes <= 0 || ep <= sub.TotalEpisodes) {
					if _, dup := seen[ep]; !dup {
						seen[ep] = struct{}{}
						cleaned = append(cleaned, ep)
					}
				}
			}
			for i := 1; i < len(cleaned); i++ {
				for j := i; j > 0 && cleaned[j] < cleaned[j-1]; j-- {
					cleaned[j], cleaned[j-1] = cleaned[j-1], cleaned[j]
				}
			}
			sub.MissingEpisodes = cleaned
		} else if sub.MediaType != existing.MediaType || sub.Season != existing.Season || sub.StartEpisode != existing.StartEpisode {
			sub.MissingEpisodes = nil
		} else if sub.TotalEpisodes > existing.TotalEpisodes {
			startAppend := existing.TotalEpisodes + 1
			if sub.StartEpisode > startAppend {
				startAppend = sub.StartEpisode
			}
			seen := make(map[int]struct{}, len(sub.MissingEpisodes))
			for _, ep := range sub.MissingEpisodes {
				seen[ep] = struct{}{}
			}
			for ep := startAppend; ep <= sub.TotalEpisodes; ep++ {
				if _, exists := seen[ep]; !exists {
					sub.MissingEpisodes = append(sub.MissingEpisodes, ep)
					seen[ep] = struct{}{}
				}
			}
		} else if sub.TotalEpisodes > 0 && sub.TotalEpisodes < existing.TotalEpisodes && len(sub.MissingEpisodes) > 0 {
			pruned := make([]int, 0, len(sub.MissingEpisodes))
			for _, ep := range sub.MissingEpisodes {
				if ep <= sub.TotalEpisodes {
					pruned = append(pruned, ep)
				}
			}
			sub.MissingEpisodes = pruned
		}
	}

	if _, err := s.deps.Subscribe.Save(&sub); err != nil {
		writeError(w, http.StatusInternalServerError, fmt.Sprintf("update subscription failed: %v", err))
		return
	}
	s.invalidateDashboardCache()
	writeOK(w, sub)
}

func (s *Server) handleSubUnavailable(w http.ResponseWriter, r *http.Request) {
	if s.deps.Subscribe == nil {
		writeServiceUnavailable(w, "subscribe")
		return
	}
	res, err := s.deps.Subscribe.ListUnavailable()
	if err != nil {
		writeError(w, http.StatusInternalServerError, fmt.Sprintf("list unavailable subscriptions failed: %v", err))
		return
	}
	writeOK(w, res)
}

func (s *Server) handleSubHistory(w http.ResponseWriter, r *http.Request) {
	if s.deps.Subscribe == nil {
		writeServiceUnavailable(w, "subscribe")
		return
	}
	status := strings.TrimSpace(r.URL.Query().Get("status"))
	mediaType := strings.TrimSpace(r.URL.Query().Get("media_type"))
	if page, pageSize, paged := parsePagination(r, 20); paged {
		if ps, ok := s.deps.Subscribe.(SubscribePagedService); ok {
			list, total, stats, err := ps.ListHistoryPaged(status, mediaType, pageSize, (page-1)*pageSize)
			if err != nil {
				writeError(w, http.StatusInternalServerError, fmt.Sprintf("list subscription history failed: %v", err))
				return
			}
			if total == 0 {
				page = 1
			} else if tp := calcTotalPages(total, pageSize); tp > 0 && page > tp {
				page = tp
				list, total, stats, err = ps.ListHistoryPaged(status, mediaType, pageSize, (page-1)*pageSize)
				if err != nil {
					writeError(w, http.StatusInternalServerError, fmt.Sprintf("list subscription history failed: %v", err))
					return
				}
				if total == 0 {
					page = 1
				}
			}
			if list == nil {
				list = []model.SubscriptionDownload{}
			}
			writeOK(w, newPagedResult(list, total, page, pageSize, stats))
			return
		}
		list, err := s.deps.Subscribe.ListHistory(status, mediaType, maxQueryLimit)
		if err != nil {
			writeError(w, http.StatusInternalServerError, fmt.Sprintf("list subscription history failed: %v", err))
			return
		}
		var stats model.SubscriptionHistoryStats
		stats.Total = len(list)
		for _, h := range list {
			switch h.Status {
			case "downloading":
				stats.Downloading++
			case "completed":
				stats.Completed++
			case "organized":
				stats.Organized++
			}
		}
		sliced, actualPage := slicePage(list, page, pageSize)
		writeOK(w, newPagedResult(sliced, len(list), actualPage, pageSize, stats))
		return
	}

	limit := parseQueryInt(r, "limit", 200)
	list, err := s.deps.Subscribe.ListHistory(status, mediaType, limit)
	if err != nil {
		writeError(w, http.StatusInternalServerError, fmt.Sprintf("list subscription history failed: %v", err))
		return
	}
	if list == nil {
		list = []model.SubscriptionDownload{}
	}
	writeOK(w, list)
}

func isNotFoundError(err error) bool {
	if err == nil {
		return false
	}
	return errors.Is(err, subscribe.ErrSubscriptionNotFound) ||
		errors.Is(err, sql.ErrNoRows) ||
		strings.Contains(strings.ToLower(err.Error()), "not found")
}

func (s *Server) handleSubResubscribe(w http.ResponseWriter, r *http.Request) {
	if s.deps.Subscribe == nil {
		writeServiceUnavailable(w, "subscribe")
		return
	}
	id, err := parsePathInt64(r, "id")
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid history id")
		return
	}
	sub, err := s.deps.Subscribe.ResubscribeFromHistory(id)
	if err != nil {
		if isNotFoundError(err) {
			writeError(w, http.StatusNotFound, fmt.Sprintf("history record %d not found: %v", id, err))
			return
		}
		writeError(w, http.StatusInternalServerError, fmt.Sprintf("resubscribe failed: %v", err))
		return
	}
	s.invalidateDashboardCache()
	writeOK(w, sub)
}

func (s *Server) handleSubDeleteHistory(w http.ResponseWriter, r *http.Request) {
	if s.deps.Subscribe == nil {
		writeServiceUnavailable(w, "subscribe")
		return
	}
	id, err := parsePathInt64(r, "id")
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid history id")
		return
	}
	if err := s.deps.Subscribe.DeleteHistory(id); err != nil {
		writeError(w, http.StatusInternalServerError, fmt.Sprintf("delete subscription history failed: %v", err))
		return
	}
	s.invalidateDashboardCache()
	writeOK(w, map[string]any{"deleted": id})
}

func (s *Server) handleSubDelete(w http.ResponseWriter, r *http.Request) {
	if s.deps.Subscribe == nil {
		writeServiceUnavailable(w, "subscribe")
		return
	}
	id, err := parsePathInt64(r, "id")
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid subscription id")
		return
	}
	if err := s.deps.Subscribe.Delete(id); err != nil {
		writeError(w, http.StatusInternalServerError, fmt.Sprintf("delete subscription failed: %v", err))
		return
	}
	s.invalidateDashboardCache()
	writeOK(w, map[string]any{"deleted": id})
}

func (s *Server) handleSubSearchOne(w http.ResponseWriter, r *http.Request) {
	if s.deps.Subscribe == nil {
		writeServiceUnavailable(w, "subscribe")
		return
	}
	id, err := parsePathInt64(r, "id")
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid subscription id")
		return
	}
	res, err := s.deps.Subscribe.SearchOne(r.Context(), id)
	if err != nil {
		if isNotFoundError(err) {
			writeError(w, http.StatusNotFound, fmt.Sprintf("subscription %d not found: %v", id, err))
			return
		}
		writeError(w, http.StatusBadGateway, fmt.Sprintf("subscription search failed: %v", err))
		return
	}
	s.invalidateQBTorrentsCache()
	s.invalidateDashboardCache()
	writeOK(w, res)
}

func (s *Server) handleSubSearchAll(w http.ResponseWriter, r *http.Request) {
	if s.deps.Subscribe == nil {
		writeServiceUnavailable(w, "subscribe")
		return
	}
	clearWriteDeadline(w)
	res, err := s.deps.Subscribe.SearchAll(r.Context())
	if err != nil {
		writeError(w, http.StatusBadGateway, fmt.Sprintf("search all subscriptions failed: %v", err))
		return
	}
	s.invalidateQBTorrentsCache()
	s.invalidateDashboardCache()
	writeOK(w, res)
}

// --- Emby / Media Library ---

func (s *Server) handleEmbyStatus(w http.ResponseWriter, r *http.Request) {
	if s.deps.Emby == nil {
		writeError(w, http.StatusServiceUnavailable, "媒体库服务未配置")
		return
	}
	forceRefresh := parseQueryBool(r, "refresh")
	snap, err := s.embyStatusCache.Get(r.Context(), forceRefresh, func(fetchCtx context.Context) (embyStatusSnapshot, error) {
		var (
			wg         sync.WaitGroup
			serverName string
			connErr    error
			counts     *model.EmbyCounts
			countErr   error
		)
		wg.Add(2)
		go func() {
			defer wg.Done()
			serverName, connErr = s.deps.Emby.TestConnection(fetchCtx)
		}()
		go func() {
			defer wg.Done()
			counts, countErr = s.deps.Emby.GetCounts(fetchCtx)
		}()
		wg.Wait()
		if connErr != nil {
			return embyStatusSnapshot{}, connErr
		}
		res := embyStatusSnapshot{
			ServerName: serverName,
			Counts:     counts,
		}
		if countErr != nil {
			res.CountsError = neutralizeMediaLibraryError(countErr)
		}
		return res, nil
	})
	if err != nil {
		writeError(w, http.StatusBadGateway, fmt.Sprintf("媒体库连接失败: %s", neutralizeMediaLibraryError(err)))
		return
	}
	resp := map[string]any{
		"connected":   true,
		"server_name": snap.ServerName,
	}
	if snap.CountsError != "" {
		resp["counts_error"] = snap.CountsError
	} else {
		resp["counts"] = snap.Counts
	}
	writeOK(w, resp)
}

func (s *Server) handleEmbyLibraries(w http.ResponseWriter, r *http.Request) {
	if s.deps.Emby == nil {
		writeError(w, http.StatusServiceUnavailable, "媒体库服务未配置")
		return
	}
	libs, err := s.deps.Emby.GetLibraries(r.Context())
	if err != nil {
		writeError(w, http.StatusBadGateway, fmt.Sprintf("获取媒体库列表失败: %s", neutralizeMediaLibraryError(err)))
		return
	}
	if libs == nil {
		libs = []model.EmbyLibrary{}
	}
	writeOK(w, libs)
}

func normalizeEmbyItemType(raw string) string {
	t := strings.TrimSpace(raw)
	switch strings.ToLower(t) {
	case "":
		return ""
	case "movie", "movies":
		return "Movie"
	case "tv", "series", "tvshow", "tvshows", "show":
		return "Series"
	default:
		return t
	}
}

func (s *Server) handleEmbyItems(w http.ResponseWriter, r *http.Request) {
	if s.deps.Emby == nil {
		writeError(w, http.StatusServiceUnavailable, "媒体库服务未配置")
		return
	}
	itemType := normalizeEmbyItemType(r.URL.Query().Get("type"))
	rawQuery := strings.TrimSpace(r.URL.Query().Get("q"))
	if rawQuery == "" {
		rawQuery = strings.TrimSpace(r.URL.Query().Get("keyword"))
	}
	query := strings.ToLower(rawQuery)

	if page, pageSize, paged := parsePagination(r, 20); paged {
		if ps, ok := s.deps.Emby.(EmbyPagedService); ok {
			list, total, err := ps.ListItemsPaged(itemType, rawQuery, pageSize, (page-1)*pageSize)
			if err != nil {
				writeError(w, http.StatusInternalServerError, fmt.Sprintf("查询媒体库条目失败: %s", neutralizeMediaLibraryError(err)))
				return
			}
			if total == 0 {
				page = 1
			} else if tp := calcTotalPages(total, pageSize); tp > 0 && page > tp {
				page = tp
				list, total, err = ps.ListItemsPaged(itemType, rawQuery, pageSize, (page-1)*pageSize)
				if err != nil {
					writeError(w, http.StatusInternalServerError, fmt.Sprintf("查询媒体库条目失败: %s", neutralizeMediaLibraryError(err)))
					return
				}
				if total == 0 {
					page = 1
				}
			}
			if list == nil {
				list = []model.EmbyItem{}
			}
			writeOK(w, newPagedResult(list, total, page, pageSize, nil))
			return
		}
		items, err := s.deps.Emby.ListItems(itemType, 10000)
		if err != nil {
			writeError(w, http.StatusInternalServerError, fmt.Sprintf("查询媒体库条目失败: %s", neutralizeMediaLibraryError(err)))
			return
		}
		if query != "" {
			items = filterEmbyItemsInMem(items, query, 0)
		}
		sliced, actualPage := slicePage(items, page, pageSize)
		writeOK(w, newPagedResult(sliced, len(items), actualPage, pageSize, nil))
		return
	}

	limit := parseQueryInt(r, "limit", 200)
	if query != "" {
		if ps, ok := s.deps.Emby.(EmbyPagedService); ok {
			items, _, err := ps.ListItemsPaged(itemType, rawQuery, limit, 0)
			if err != nil {
				writeError(w, http.StatusInternalServerError, fmt.Sprintf("查询媒体库条目失败: %s", neutralizeMediaLibraryError(err)))
				return
			}
			if items == nil {
				items = []model.EmbyItem{}
			}
			writeOK(w, items)
			return
		}
	}
	fetchLimit := limit
	if query != "" {
		fetchLimit = 10000
	}
	items, err := s.deps.Emby.ListItems(itemType, fetchLimit)
	if err != nil {
		writeError(w, http.StatusInternalServerError, fmt.Sprintf("查询媒体库条目失败: %s", neutralizeMediaLibraryError(err)))
		return
	}
	if query != "" {
		items = filterEmbyItemsInMem(items, query, limit)
	}
	if items == nil {
		items = []model.EmbyItem{}
	}
	writeOK(w, items)
}

func (s *Server) handleEmbySync(w http.ResponseWriter, r *http.Request) {
	if s.deps.Emby == nil {
		writeError(w, http.StatusServiceUnavailable, "媒体库服务未配置")
		return
	}
	clearWriteDeadline(w)
	items, err := s.deps.Emby.SyncLibrary(r.Context())
	if err != nil {
		writeError(w, http.StatusBadGateway, fmt.Sprintf("同步媒体库失败: %s", neutralizeMediaLibraryError(err)))
		return
	}
	s.invalidateEmbyStatusCache()
	s.invalidateDashboardCache()
	if parseQueryBool(r, "summary_only") {
		writeOK(w, map[string]any{
			"synced": len(items),
		})
		return
	}
	if items == nil {
		items = []model.EmbyItem{}
	}
	writeOK(w, map[string]any{
		"synced": len(items),
		"items":  items,
	})
}

func (s *Server) handleEmbyRefresh(w http.ResponseWriter, r *http.Request) {
	if s.deps.Emby == nil {
		writeError(w, http.StatusServiceUnavailable, "媒体库服务未配置")
		return
	}
	if err := s.deps.Emby.RefreshLibrary(r.Context()); err != nil {
		writeError(w, http.StatusBadGateway, fmt.Sprintf("刷新媒体库失败: %s", neutralizeMediaLibraryError(err)))
		return
	}
	s.invalidateEmbyStatusCache()
	s.invalidateDashboardCache()
	writeOK(w, map[string]any{"refreshed": true})
}

// --- Emby AI Library Audit, M-Team Supplement & Education Organization ---

func (s *Server) handleEmbyAnalysisLatest(w http.ResponseWriter, r *http.Request) {
	if s.deps.EmbyAudit == nil {
		writeError(w, http.StatusServiceUnavailable, "媒体库巡检服务未配置")
		return
	}
	ifNoneMatch := strings.TrimSpace(r.Header.Get("If-None-Match"))
	rawSvc, hasRawSvc := s.deps.EmbyAudit.(EmbyAuditRawReportService)
	if etagSvc, ok := s.deps.EmbyAudit.(EmbyAuditETagService); ok && (ifNoneMatch != "" || !hasRawSvc) {
		etag, err := etagSvc.GetLatestReportETag()
		if err != nil {
			writeError(w, http.StatusInternalServerError, fmt.Sprintf("加载最新媒体库巡检报告失败: %s", neutralizeMediaLibraryError(err)))
			return
		}
		if etag == "" {
			w.Header().Set("Content-Type", "application/json; charset=utf-8")
			w.Header().Set("Cache-Control", "private, no-cache")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("{\"code\":0,\"message\":\"ok\",\"data\":null}\n"))
			return
		}
		if etagMatches(ifNoneMatch, etag) {
			w.Header().Set("ETag", formatQuotedETag(etag))
			w.Header().Set("Cache-Control", "private, no-cache")
			w.WriteHeader(http.StatusNotModified)
			return
		}
	}
	if hasRawSvc {
		rawETag, rawBytes, err := rawSvc.GetLatestReportRaw()
		if err != nil {
			writeError(w, http.StatusInternalServerError, fmt.Sprintf("加载最新媒体库巡检报告失败: %s", neutralizeMediaLibraryError(err)))
			return
		}
		if rawETag != "" && etagMatches(ifNoneMatch, rawETag) {
			w.Header().Set("ETag", formatQuotedETag(rawETag))
			w.Header().Set("Cache-Control", "private, no-cache")
			w.WriteHeader(http.StatusNotModified)
			return
		}
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.Header().Set("Cache-Control", "private, no-cache")
		if rawETag != "" {
			w.Header().Set("ETag", formatQuotedETag(rawETag))
		}
		trimmed := bytes.TrimSpace(rawBytes)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"code":0,"message":"ok","data":`))
		if len(trimmed) == 0 {
			_, _ = w.Write([]byte("null"))
		} else {
			_, _ = w.Write(trimmed)
		}
		_, _ = w.Write([]byte("}\n"))
		return
	}
	rep, err := s.deps.EmbyAudit.GetLatestReport()
	if err != nil {
		writeError(w, http.StatusInternalServerError, fmt.Sprintf("加载最新媒体库巡检报告失败: %s", neutralizeMediaLibraryError(err)))
		return
	}
	w.Header().Set("Cache-Control", "private, no-cache")
	writeOK(w, rep)
}

func (s *Server) handleEmbyAnalysisStatus(w http.ResponseWriter, r *http.Request) {
	if s.deps.EmbyAudit == nil {
		writeError(w, http.StatusServiceUnavailable, "媒体库巡检服务未配置")
		return
	}
	writeOK(w, s.deps.EmbyAudit.GetStatus())
}

func (s *Server) handleEmbyAnalysisRun(w http.ResponseWriter, r *http.Request) {
	if s.deps.EmbyAudit == nil {
		writeError(w, http.StatusServiceUnavailable, "媒体库巡检服务未配置")
		return
	}
	cfg := s.getConfigRO()
	var req struct {
		SyncEmby       *bool `json:"sync_emby"`
		CheckMTeam     *bool `json:"check_mteam"`
		MaxMTeamChecks int   `json:"max_mteam_checks"`
		UseAI          *bool `json:"use_ai"`
		ForceRefresh   bool  `json:"force_refresh"`
		Async          bool  `json:"async"`
	}
	if err := decodeOptionalJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid analysis run payload: %v", err))
		return
	}
	if parseQueryBool(r, "async") {
		req.Async = true
	}
	opts := embyaudit.AnalyzeOptions{
		SyncEmby:       cfg.Emby.Enabled || cfg.Media.Enabled,
		CheckMTeam:     cfg.MTeam.Enabled,
		MaxMTeamChecks: req.MaxMTeamChecks,
		UseAI:          cfg.AI.Enabled,
		ForceRefresh:   req.ForceRefresh,
	}
	if req.SyncEmby != nil {
		opts.SyncEmby = *req.SyncEmby
	}
	if req.CheckMTeam != nil {
		opts.CheckMTeam = *req.CheckMTeam
	}
	if req.UseAI != nil {
		opts.UseAI = *req.UseAI
	}

	if req.Async {
		st, err := s.deps.EmbyAudit.StartAnalyzeAsync(opts)
		if err != nil {
			lower := strings.ToLower(err.Error())
			if strings.Contains(lower, "already running") || strings.Contains(lower, "already in progress") {
				writeOK(w, map[string]any{"started": false, "status": st})
				return
			}
			writeError(w, http.StatusBadGateway, fmt.Sprintf("启动异步媒体库巡检失败: %s", neutralizeMediaLibraryError(err)))
			return
		}
		s.invalidateDashboardCache()
		writeOK(w, map[string]any{"started": true, "status": st})
		return
	}

	clearWriteDeadline(w)
	rep, err := s.deps.EmbyAudit.AnalyzeLibrary(r.Context(), opts)
	if err != nil {
		lower := strings.ToLower(err.Error())
		if strings.Contains(lower, "already running") || strings.Contains(lower, "already in progress") {
			writeError(w, http.StatusConflict, err.Error())
			return
		}
		writeError(w, http.StatusBadGateway, fmt.Sprintf("媒体库巡检分析失败: %s", neutralizeMediaLibraryError(err)))
		return
	}
	s.invalidateDashboardCache()
	writeOK(w, rep)
}

func (s *Server) handleEmbyAnalysisMTeamCheck(w http.ResponseWriter, r *http.Request) {
	if s.deps.EmbyAudit == nil {
		writeError(w, http.StatusServiceUnavailable, "媒体库巡检服务未配置")
		return
	}
	var req embyaudit.MTeamCheckRequest
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid mteam check payload: %v", err))
		return
	}
	if strings.TrimSpace(req.EmbyItemID) == "" && strings.TrimSpace(req.Title) == "" && strings.TrimSpace(req.SearchKeyword) == "" {
		writeError(w, http.StatusBadRequest, "emby_item_id, title, or search_keyword is required")
		return
	}
	res, err := s.deps.EmbyAudit.SearchMTeamForMissing(r.Context(), req)
	if err != nil {
		writeError(w, http.StatusBadGateway, fmt.Sprintf("mteam check failed: %v", err))
		return
	}
	writeOK(w, res)
}

func (s *Server) handleEmbyAnalysisSupplement(w http.ResponseWriter, r *http.Request) {
	if s.deps.EmbyAudit == nil {
		writeError(w, http.StatusServiceUnavailable, "媒体库巡检服务未配置")
		return
	}
	body, err := readJSONBody(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid supplement payload: %v", err))
		return
	}

	var batch struct {
		Items []embyaudit.SupplementRequest `json:"items"`
	}
	if err := json.Unmarshal(body, &batch); err == nil && len(batch.Items) > 0 {
		results, bErr := s.deps.EmbyAudit.SupplementBatch(r.Context(), batch.Items)
		if bErr != nil {
			writeError(w, http.StatusBadGateway, fmt.Sprintf("batch supplement failed: %v", bErr))
			return
		}
		s.invalidateQBTorrentsCache()
		s.invalidateDashboardCache()
		writeOK(w, map[string]any{
			"count":   len(results),
			"results": results,
		})
		return
	}

	var single embyaudit.SupplementRequest
	if err := json.Unmarshal(body, &single); err != nil {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid supplement payload: %v", err))
		return
	}
	if strings.TrimSpace(single.EmbyItemID) == "" && strings.TrimSpace(single.Title) == "" && strings.TrimSpace(single.TorrentID) == "" {
		writeError(w, http.StatusBadRequest, "emby_item_id, title, or torrent_id is required")
		return
	}
	res, err := s.deps.EmbyAudit.SupplementSeries(r.Context(), single)
	if err != nil {
		lower := strings.ToLower(err.Error())
		if strings.Contains(lower, "unsupported") || strings.Contains(lower, "required") {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		writeError(w, http.StatusBadGateway, fmt.Sprintf("supplement series failed: %v", err))
		return
	}
	s.invalidateQBTorrentsCache()
	s.invalidateDashboardCache()
	writeOK(w, res)
}

func (s *Server) handleEmbyEducationTag(w http.ResponseWriter, r *http.Request) {
	if s.deps.EmbyAudit == nil {
		writeError(w, http.StatusServiceUnavailable, "媒体库巡检服务未配置")
		return
	}
	var req embyaudit.ApplyEducationTagsRequest
	if err := decodeOptionalJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid education tag payload: %v", err))
		return
	}
	if parseQueryBool(r, "dry_run") {
		req.DryRun = true
	}
	res, err := s.deps.EmbyAudit.ApplyEducationTags(r.Context(), req)
	if err != nil {
		lower := strings.ToLower(err.Error())
		if strings.Contains(lower, "no analysis report") {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		writeError(w, http.StatusBadGateway, fmt.Sprintf("apply education tags failed: %v", err))
		return
	}
	s.invalidateDashboardCache()
	writeOK(w, res)
}

func (s *Server) handleEmbyEducationOrganize(w http.ResponseWriter, r *http.Request) {
	if s.deps.EmbyAudit == nil {
		writeError(w, http.StatusServiceUnavailable, "媒体库巡检服务未配置")
		return
	}
	var req embyaudit.OrganizeEducationRequest
	if err := decodeOptionalJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid education organize payload: %v", err))
		return
	}
	if parseQueryBool(r, "dry_run") {
		req.DryRun = true
	}
	req.DryRun = req.DryRun || s.getConfigRO().Organizer.DryRun
	clearWriteDeadline(w)
	s.organizingInFlight.Add(1)
	defer s.organizingInFlight.Add(-1)
	res, err := s.deps.EmbyAudit.OrganizeEducationResources(r.Context(), req)
	if err != nil {
		lower := strings.ToLower(err.Error())
		switch {
		case strings.Contains(lower, "already running") || strings.Contains(lower, "already in progress"):
			writeError(w, http.StatusConflict, err.Error())
		case strings.Contains(lower, "no analysis report") || strings.Contains(lower, "not configured") || strings.Contains(lower, "must be inside"):
			writeError(w, http.StatusBadRequest, err.Error())
		default:
			writeError(w, http.StatusInternalServerError, fmt.Sprintf("organize education resources failed: %v", err))
		}
		return
	}
	s.invalidateDashboardCache()
	writeOK(w, res)
}

func (s *Server) handleEmbyUnrecognizedOrganize(w http.ResponseWriter, r *http.Request) {
	if s.deps.EmbyAudit == nil {
		writeError(w, http.StatusServiceUnavailable, "媒体库巡检服务未配置")
		return
	}
	svc, ok := s.deps.EmbyAudit.(EmbyAuditUnrecognizedService)
	if !ok {
		writeError(w, http.StatusServiceUnavailable, "媒体库未识别整理服务未配置")
		return
	}
	var req embyaudit.OrganizeUnrecognizedRequest
	if err := decodeOptionalJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid unrecognized organize payload: %v", err))
		return
	}
	if parseQueryBool(r, "dry_run") {
		req.DryRun = true
	}
	req.DryRun = req.DryRun || s.getConfigRO().Organizer.DryRun
	clearWriteDeadline(w)
	s.organizingInFlight.Add(1)
	defer s.organizingInFlight.Add(-1)
	res, err := svc.OrganizeUnrecognizedItems(r.Context(), req)
	if err != nil {
		lower := strings.ToLower(err.Error())
		switch {
		case strings.Contains(lower, "already running") || strings.Contains(lower, "already in progress"):
			writeError(w, http.StatusConflict, err.Error())
		case strings.Contains(lower, "no analysis report") || strings.Contains(lower, "not configured"):
			writeError(w, http.StatusBadRequest, err.Error())
		default:
			writeError(w, http.StatusInternalServerError, fmt.Sprintf("organize unrecognized items failed: %v", err))
		}
		return
	}
	s.invalidateDashboardCache()
	writeOK(w, res)
}

func (s *Server) handleAISubscriptionAuditLatest(w http.ResponseWriter, r *http.Request) {
	if s.deps.EmbyAudit == nil {
		writeError(w, http.StatusServiceUnavailable, "媒体库巡检服务未配置")
		return
	}
	svc, ok := s.deps.EmbyAudit.(AISubscriptionAuditService)
	if !ok {
		writeServiceUnavailable(w, "ai_subscription_audit")
		return
	}
	rep, err := svc.GetLatestSubscriptionAudit()
	if err != nil {
		writeError(w, http.StatusInternalServerError, fmt.Sprintf("get subscription audit failed: %v", err))
		return
	}
	if rep == nil {
		writeOK(w, map[string]any{"report": nil})
		return
	}
	writeOK(w, rep)
}

func (s *Server) handleAISubscriptionAuditRun(w http.ResponseWriter, r *http.Request) {
	if s.deps.EmbyAudit == nil {
		writeError(w, http.StatusServiceUnavailable, "媒体库巡检服务未配置")
		return
	}
	svc, ok := s.deps.EmbyAudit.(AISubscriptionAuditService)
	if !ok {
		writeServiceUnavailable(w, "ai_subscription_audit")
		return
	}
	req := embyaudit.SubscriptionAuditRequest{
		CheckMTeam: true,
	}
	if err := decodeOptionalJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid subscription audit payload: %v", err))
		return
	}
	clearWriteDeadline(w)
	rep, err := svc.AuditSubscriptions(r.Context(), req)
	if err != nil {
		writeError(w, http.StatusBadGateway, fmt.Sprintf("audit subscriptions failed: %v", err))
		return
	}
	writeOK(w, rep)
}

// --- Organizer & AI ---

func (s *Server) handleOrganizerAnalyze(w http.ResponseWriter, r *http.Request) {
	if s.deps.Organizer == nil {
		writeServiceUnavailable(w, "organizer")
		return
	}
	var req struct {
		Filename  string `json:"filename"`
		ParentDir string `json:"parent_dir"`
	}
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid analyze payload: %v", err))
		return
	}
	req.Filename = strings.TrimSpace(req.Filename)
	if req.Filename == "" {
		writeError(w, http.StatusBadRequest, "filename is required")
		return
	}
	analysis, targetPath, err := s.deps.Organizer.AnalyzePreview(r.Context(), req.Filename, strings.TrimSpace(req.ParentDir))
	if err != nil {
		writeError(w, http.StatusBadGateway, fmt.Sprintf("analyze preview failed: %v", err))
		return
	}
	writeOK(w, map[string]any{
		"analysis":    analysis,
		"target_path": targetPath,
	})
}

func (s *Server) handleOrganizerSyncQB(w http.ResponseWriter, r *http.Request) {
	if s.deps.Organizer == nil {
		writeServiceUnavailable(w, "organizer")
		return
	}
	var req struct {
		DryRun bool `json:"dry_run"`
	}
	if err := decodeOptionalJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid sync-qb payload: %v", err))
		return
	}
	if parseQueryBool(r, "dry_run") {
		req.DryRun = true
	}
	req.DryRun = req.DryRun || s.getConfigRO().Organizer.DryRun
	clearWriteDeadline(w)
	s.organizingInFlight.Add(1)
	defer s.organizingInFlight.Add(-1)
	summary, err := s.deps.Organizer.SyncCompletedDownloads(r.Context(), req.DryRun)
	if err != nil {
		writeError(w, http.StatusInternalServerError, fmt.Sprintf("sync completed downloads failed: %v", err))
		return
	}
	s.invalidateDashboardCache()
	writeOK(w, summary)
}

func (s *Server) handleOrganizerSyncDirs(w http.ResponseWriter, r *http.Request) {
	if s.deps.Organizer == nil {
		writeServiceUnavailable(w, "organizer")
		return
	}
	var req struct {
		SyncDirID string `json:"sync_dir_id"`
		DryRun    bool   `json:"dry_run"`
	}
	if err := decodeOptionalJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid sync-dirs payload: %v", err))
		return
	}
	if qID := strings.TrimSpace(r.URL.Query().Get("sync_dir_id")); qID != "" && req.SyncDirID == "" {
		req.SyncDirID = qID
	}
	if parseQueryBool(r, "dry_run") {
		req.DryRun = true
	}
	req.DryRun = req.DryRun || s.getConfigRO().Organizer.DryRun
	clearWriteDeadline(w)
	s.organizingInFlight.Add(1)
	defer s.organizingInFlight.Add(-1)
	summary, err := s.deps.Organizer.SyncDirectories(r.Context(), strings.TrimSpace(req.SyncDirID), req.DryRun)
	if err != nil {
		if strings.Contains(strings.ToLower(err.Error()), "not found") {
			writeError(w, http.StatusNotFound, fmt.Sprintf("sync directory not found: %v", err))
			return
		}
		writeError(w, http.StatusInternalServerError, fmt.Sprintf("sync directories failed: %v", err))
		return
	}
	s.invalidateDashboardCache()
	writeOK(w, summary)
}

func (s *Server) handleOrganizerAIOrganize(w http.ResponseWriter, r *http.Request) {
	if s.deps.Organizer == nil {
		writeServiceUnavailable(w, "organizer")
		return
	}
	var req struct {
		TargetDir string `json:"target_dir"`
		DryRun    bool   `json:"dry_run"`
	}
	if err := decodeOptionalJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid ai-organize payload: %v", err))
		return
	}
	if qDir := strings.TrimSpace(r.URL.Query().Get("target_dir")); qDir != "" && req.TargetDir == "" {
		req.TargetDir = qDir
	}
	if parseQueryBool(r, "dry_run") {
		req.DryRun = true
	}
	req.DryRun = req.DryRun || s.getConfigRO().Organizer.DryRun
	clearWriteDeadline(w)
	s.organizingInFlight.Add(1)
	defer s.organizingInFlight.Add(-1)
	summary, err := s.deps.Organizer.RunAIOrganize(r.Context(), strings.TrimSpace(req.TargetDir), req.DryRun)
	if err != nil {
		lowerMsg := strings.ToLower(err.Error())
		switch {
		case strings.Contains(lowerMsg, "already running") || strings.Contains(lowerMsg, "already in progress"):
			writeError(w, http.StatusConflict, fmt.Sprintf("ai organize conflict: %v", err))
		case (strings.Contains(lowerMsg, "targetdir") || strings.Contains(lowerMsg, "target_dir") || strings.Contains(lowerMsg, "unknown_path")) &&
			(strings.Contains(lowerMsg, "empty") || strings.Contains(lowerMsg, "required") || strings.Contains(lowerMsg, "outside configured") || strings.Contains(lowerMsg, "not allowed")):
			writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid ai organize target directory: %v", err))
		default:
			writeError(w, http.StatusInternalServerError, fmt.Sprintf("ai organize failed: %v", err))
		}
		return
	}
	s.invalidateDashboardCache()
	writeOK(w, summary)
}

func (s *Server) handleOrganizerRecords(w http.ResponseWriter, r *http.Request) {
	if s.deps.Organizer == nil {
		writeServiceUnavailable(w, "organizer")
		return
	}
	status := strings.TrimSpace(r.URL.Query().Get("status"))
	keyword := strings.TrimSpace(r.URL.Query().Get("q"))
	if page, pageSize, paged := parsePagination(r, 20); paged {
		if ps, ok := s.deps.Organizer.(OrganizerPagedService); ok {
			recs, total, err := ps.ListRecordsPaged(status, keyword, pageSize, (page-1)*pageSize)
			if err != nil {
				writeError(w, http.StatusInternalServerError, fmt.Sprintf("list organize records failed: %v", err))
				return
			}
			if total == 0 {
				page = 1
			} else if tp := calcTotalPages(total, pageSize); tp > 0 && page > tp {
				page = tp
				recs, total, err = ps.ListRecordsPaged(status, keyword, pageSize, (page-1)*pageSize)
				if err != nil {
					writeError(w, http.StatusInternalServerError, fmt.Sprintf("list organize records failed: %v", err))
					return
				}
				if total == 0 {
					page = 1
				}
			}
			if recs == nil {
				recs = []model.OrganizeRecord{}
			}
			writeOK(w, newPagedResult(recs, total, page, pageSize, nil))
			return
		}
		recs, err := s.deps.Organizer.ListRecords(maxQueryLimit)
		if err != nil {
			writeError(w, http.StatusInternalServerError, fmt.Sprintf("list organize records failed: %v", err))
			return
		}
		recs = filterOrganizeRecordsInMem(recs, status, keyword)
		sliced, actualPage := slicePage(recs, page, pageSize)
		writeOK(w, newPagedResult(sliced, len(recs), actualPage, pageSize, nil))
		return
	}

	limit := parseQueryInt(r, "limit", 200)
	recs, err := s.deps.Organizer.ListRecords(limit)
	if err != nil {
		writeError(w, http.StatusInternalServerError, fmt.Sprintf("list organize records failed: %v", err))
		return
	}
	if status != "" || keyword != "" {
		recs = filterOrganizeRecordsInMem(recs, status, keyword)
	}
	if recs == nil {
		recs = []model.OrganizeRecord{}
	}
	writeOK(w, recs)
}

func (s *Server) handleOrganizerRetry(w http.ResponseWriter, r *http.Request) {
	if s.deps.Organizer == nil {
		writeServiceUnavailable(w, "organizer")
		return
	}
	ctrl, ok := s.deps.Organizer.(OrganizerRetryControlService)
	if !ok {
		writeServiceUnavailable(w, "organizer retry control")
		return
	}
	var req organizer.RetryRequest
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid retry payload: %v", err))
		return
	}
	hasHash := strings.TrimSpace(req.TorrentHash) != ""
	if !hasHash {
		for _, h := range req.TorrentHashes {
			if strings.TrimSpace(h) != "" {
				hasHash = true
				break
			}
		}
	}
	if !req.AllFailed && !hasHash && strings.TrimSpace(req.SourcePath) == "" {
		writeError(w, http.StatusBadRequest, "torrent_hash, source_path, or all_failed=true is required")
		return
	}
	clearWriteDeadline(w)
	s.organizingInFlight.Add(1)
	defer s.organizingInFlight.Add(-1)
	res, err := ctrl.RetryFailed(r.Context(), req)
	if err != nil {
		if strings.Contains(strings.ToLower(err.Error()), "required") {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		writeError(w, http.StatusInternalServerError, fmt.Sprintf("retry failed organize items failed: %v", err))
		return
	}
	s.invalidateDashboardCache()
	writeOK(w, res)
}

func (s *Server) handleOrganizerIgnore(w http.ResponseWriter, r *http.Request) {
	if s.deps.Organizer == nil {
		writeServiceUnavailable(w, "organizer")
		return
	}
	ctrl, ok := s.deps.Organizer.(OrganizerRetryControlService)
	if !ok {
		writeServiceUnavailable(w, "organizer retry control")
		return
	}
	var req organizer.IgnoreRequest
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid ignore payload: %v", err))
		return
	}
	if strings.TrimSpace(req.TorrentHash) == "" && strings.TrimSpace(req.SourcePath) == "" {
		writeError(w, http.StatusBadRequest, "torrent_hash or source_path is required")
		return
	}
	if err := ctrl.IgnoreFailed(r.Context(), req); err != nil {
		if strings.Contains(strings.ToLower(err.Error()), "required") {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		writeError(w, http.StatusInternalServerError, fmt.Sprintf("ignore failed organize item failed: %v", err))
		return
	}
	s.invalidateDashboardCache()
	writeOK(w, map[string]any{"ignored": true})
}

// --- Helpers ---

func writeJSON(w http.ResponseWriter, status int, payload APIResponse) {
	buf := getJSONBuf()
	defer putJSONBuf(buf)
	if err := json.NewEncoder(buf).Encode(payload); err != nil {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.WriteHeader(status)
		_, _ = w.Write([]byte(`{"code":500,"message":"json encode failed"}` + "\n"))
		return
	}
	raw := buf.Bytes()
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	if w.Header().Get("Content-Encoding") == "" {
		w.Header().Set("Content-Length", strconv.Itoa(len(raw)))
	}
	w.WriteHeader(status)
	_, _ = w.Write(raw)
}

func writeOK(w http.ResponseWriter, data any) {
	writeJSON(w, http.StatusOK, APIResponse{
		Code:    0,
		Message: "ok",
		Data:    data,
	})
}

func writeOKWithETag(w http.ResponseWriter, r *http.Request, data any) {
	buf := getJSONBuf()
	defer putJSONBuf(buf)
	if err := json.NewEncoder(buf).Encode(APIResponse{
		Code:    0,
		Message: "ok",
		Data:    data,
	}); err != nil {
		writeError(w, http.StatusInternalServerError, "json encode failed")
		return
	}
	raw := buf.Bytes()
	sum := sha256.Sum256(raw)
	etag := `"` + hex.EncodeToString(sum[:8]) + `"`
	w.Header().Set("ETag", etag)
	w.Header().Set("Cache-Control", "private, no-cache")
	if r != nil && etagMatches(r.Header.Get("If-None-Match"), etag) {
		w.WriteHeader(http.StatusNotModified)
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	if w.Header().Get("Content-Encoding") == "" {
		w.Header().Set("Content-Length", strconv.Itoa(len(raw)))
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(raw)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, APIResponse{
		Code:    status,
		Message: msg,
	})
}

func writeServiceUnavailable(w http.ResponseWriter, serviceName string) {
	writeError(w, http.StatusServiceUnavailable, fmt.Sprintf("%s service is not configured", serviceName))
}

func isSpaceGuardCircuitOpenError(err error) bool {
	if err == nil {
		return false
	}
	return errors.Is(err, brush.ErrSpaceGuardCircuitOpen) ||
		errors.Is(err, download.ErrSpaceGuardCircuitOpen) ||
		strings.Contains(err.Error(), "熔断保护")
}

func neutralizeMediaLibraryError(err error) string {
	if err == nil {
		return ""
	}
	msg := strings.TrimSpace(err.Error())
	if msg == "" {
		return ""
	}
	lower := strings.ToLower(msg)
	if strings.Contains(lower, "emby and built-in media services are disabled") {
		return "媒体库未启用（请在系统配置中开启内置影院或外部兼容服务）"
	}
	if strings.HasPrefix(lower, "emby ") {
		return "外部媒体服务" + msg[4:]
	}
	return msg
}

func readJSONBody(r *http.Request) ([]byte, error) {
	if r.Body == nil {
		return nil, errors.New("empty request body")
	}
	defer r.Body.Close()
	body, err := io.ReadAll(io.LimitReader(r.Body, maxJSONBodyBytes+1))
	if err != nil {
		return nil, err
	}
	if len(body) > maxJSONBodyBytes {
		return nil, errors.New("request body too large")
	}
	if len(bytes.TrimSpace(body)) == 0 {
		return nil, errors.New("empty request body")
	}
	return body, nil
}

func decodeJSON(r *http.Request, dst any) error {
	if r.Body == nil {
		return errors.New("empty request body")
	}
	defer r.Body.Close()
	dec := json.NewDecoder(io.LimitReader(r.Body, maxJSONBodyBytes))
	if err := dec.Decode(dst); err != nil {
		return err
	}
	return nil
}

func decodeOptionalJSON(r *http.Request, dst any) error {
	if r.Body == nil {
		return nil
	}
	defer r.Body.Close()
	body, err := io.ReadAll(io.LimitReader(r.Body, maxJSONBodyBytes))
	if err != nil {
		return err
	}
	if len(bytes.TrimSpace(body)) == 0 {
		return nil
	}
	return json.Unmarshal(body, dst)
}

func parsePathInt64(r *http.Request, name string) (int64, error) {
	raw := strings.TrimSpace(r.PathValue(name))
	if raw == "" {
		return 0, errors.New("missing path parameter")
	}
	return strconv.ParseInt(raw, 10, 64)
}

func parseQueryInt(r *http.Request, name string, defaultVal int) int {
	raw := strings.TrimSpace(r.URL.Query().Get(name))
	if raw == "" {
		return defaultVal
	}
	v, err := strconv.Atoi(raw)
	if err != nil || v <= 0 {
		return defaultVal
	}
	if v > maxQueryLimit {
		return maxQueryLimit
	}
	return v
}

func parsePagination(r *http.Request, defaultSize int) (page, pageSize int, paged bool) {
	q := r.URL.Query()
	rawPage := strings.TrimSpace(q.Get("page"))
	rawSize := strings.TrimSpace(q.Get("page_size"))
	rawPaged := strings.TrimSpace(q.Get("paged"))
	if rawPage == "" && rawSize == "" && rawPaged == "" {
		return 1, defaultSize, false
	}
	if rawPaged != "" && rawPage == "" && rawSize == "" && !parseQueryBool(r, "paged") {
		return 1, defaultSize, false
	}
	page = 1
	if rawPage != "" {
		if v, err := strconv.Atoi(rawPage); err == nil && v > 0 {
			page = v
		} else if errors.Is(err, strconv.ErrRange) && !strings.HasPrefix(rawPage, "-") {
			page = maxPaginationPage
		}
	}
	if page > maxPaginationPage {
		page = maxPaginationPage
	}
	pageSize = defaultSize
	if pageSize <= 0 {
		pageSize = 20
	}
	if rawSize != "" {
		if v, err := strconv.Atoi(rawSize); err == nil && v > 0 {
			pageSize = v
		}
	}
	if pageSize > maxPageSize {
		pageSize = maxPageSize
	}
	return page, pageSize, true
}

func calcTotalPages(total, pageSize int) int {
	if total <= 0 || pageSize <= 0 {
		return 0
	}
	return (total + pageSize - 1) / pageSize
}

func newPagedResult(items any, total, page, pageSize int, stats any) PagedResult {
	return PagedResult{
		Items:      items,
		Total:      total,
		Page:       page,
		PageSize:   pageSize,
		TotalPages: calcTotalPages(total, pageSize),
		Stats:      stats,
	}
}

func slicePage[T any](items []T, page, pageSize int) ([]T, int) {
	if len(items) == 0 {
		return []T{}, 1
	}
	if pageSize <= 0 {
		pageSize = 20
	}
	tp := calcTotalPages(len(items), pageSize)
	if page < 1 {
		page = 1
	}
	if tp > 0 && page > tp {
		page = tp
	}
	start := (page - 1) * pageSize
	if start >= len(items) {
		return []T{}, page
	}
	end := start + pageSize
	if end > len(items) {
		end = len(items)
	}
	out := make([]T, end-start)
	copy(out, items[start:end])
	return out, page
}

func filterDownloadTasksInMem(tasks []model.DownloadTask, keyword, organizedFilter string) []model.DownloadTask {
	kw := strings.ToLower(strings.TrimSpace(keyword))
	orgF := strings.ToLower(strings.TrimSpace(organizedFilter))
	if kw == "" && orgF == "" {
		return tasks
	}
	out := make([]model.DownloadTask, 0, len(tasks))
	for _, t := range tasks {
		switch orgF {
		case "organized", "1", "true":
			if !t.Organized {
				continue
			}
		case "pending", "0", "false":
			if t.Organized {
				continue
			}
		case "failed", "error":
			if t.Organized || (t.OrganizeRetryCount <= 0 && t.OrganizeError == "") {
				continue
			}
		}
		if kw != "" &&
			!strings.Contains(strings.ToLower(t.Name), kw) &&
			!strings.Contains(strings.ToLower(t.Title), kw) &&
			!strings.Contains(strings.ToLower(t.Category), kw) &&
			!strings.Contains(strings.ToLower(t.Tags), kw) &&
			!strings.Contains(strings.ToLower(t.SavePath), kw) &&
			!strings.Contains(strings.ToLower(t.ContentPath), kw) {
			continue
		}
		out = append(out, t)
	}
	return out
}

func matchesSubKeyword(sub model.Subscription, lowerKW string) bool {
	return strings.Contains(strings.ToLower(sub.Title), lowerKW) ||
		strings.Contains(strings.ToLower(sub.OriginalTitle), lowerKW) ||
		strings.Contains(strings.ToLower(sub.SearchKeyword), lowerKW) ||
		strings.Contains(strings.ToLower(sub.Year), lowerKW) ||
		strings.Contains(strings.ToLower(sub.DoubanID), lowerKW) ||
		strings.Contains(strings.ToLower(sub.TMDBID), lowerKW)
}

func filterEmbyItemsInMem(items []model.EmbyItem, lowerQuery string, limit int) []model.EmbyItem {
	capHint := len(items)
	if limit > 0 && limit < capHint {
		capHint = limit
	}
	filtered := make([]model.EmbyItem, 0, capHint)
	for _, it := range items {
		if strings.Contains(strings.ToLower(it.Name), lowerQuery) ||
			strings.Contains(strings.ToLower(it.OrigTitle), lowerQuery) ||
			strings.Contains(strings.ToLower(it.LibraryName), lowerQuery) ||
			strings.Contains(strings.ToLower(it.Path), lowerQuery) ||
			strings.Contains(strings.ToLower(it.TMDBID), lowerQuery) ||
			strings.Contains(strings.ToLower(it.IMDbID), lowerQuery) ||
			strings.Contains(strings.ToLower(it.Year), lowerQuery) ||
			strings.Contains(strings.ToLower(strings.Join(it.Tags, " ")), lowerQuery) {
			filtered = append(filtered, it)
			if limit > 0 && len(filtered) >= limit {
				break
			}
		}
	}
	return filtered
}

func filterOrganizeRecordsInMem(recs []model.OrganizeRecord, status, keyword string) []model.OrganizeRecord {
	st := strings.TrimSpace(status)
	kw := strings.ToLower(strings.TrimSpace(keyword))
	if (st == "" || st == "all") && kw == "" {
		return recs
	}
	out := make([]model.OrganizeRecord, 0, len(recs))
	for _, r := range recs {
		if st != "" && st != "all" && r.Status != st {
			continue
		}
		if kw != "" &&
			!strings.Contains(strings.ToLower(r.Title), kw) &&
			!strings.Contains(strings.ToLower(r.SourcePath), kw) &&
			!strings.Contains(strings.ToLower(r.TargetPath), kw) &&
			!strings.Contains(strings.ToLower(r.Message), kw) &&
			!strings.Contains(strings.ToLower(r.SourceType), kw) &&
			!strings.Contains(strings.ToLower(r.Year), kw) {
			continue
		}
		out = append(out, r)
	}
	return out
}

func parseQueryBool(r *http.Request, name string) bool {
	raw := strings.TrimSpace(r.URL.Query().Get(name))
	if raw == "" {
		return false
	}
	b, err := strconv.ParseBool(raw)
	return err == nil && b
}

func parseCSVQuery(r *http.Request, name string) []string {
	values := r.URL.Query()[name]
	var out []string
	for _, v := range values {
		for _, part := range strings.Split(v, ",") {
			if p := strings.TrimSpace(part); p != "" {
				out = append(out, p)
			}
		}
	}
	return out
}

func sanitizeFilenameToken(s string) string {
	var b strings.Builder
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			b.WriteRune(r)
		}
	}
	if b.Len() == 0 {
		return "download"
	}
	if b.Len() > 48 {
		return b.String()[:48]
	}
	return b.String()
}

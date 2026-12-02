package server

import (
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"velabox/internal/applog"
)

func (s *Server) registerLogRoutes(mux *http.ServeMux) {
	mux.HandleFunc("GET /api/v1/logs", s.handleGetLogs)
	mux.HandleFunc("DELETE /api/v1/logs", s.handleClearLogs)
	mux.HandleFunc("GET /api/v1/logs/download", s.handleDownloadLogs)
}

func (s *Server) handleGetLogs(w http.ResponseWriter, r *http.Request) {
	if s.deps.Logs == nil {
		writeError(w, http.StatusServiceUnavailable, "log service not configured")
		return
	}
	q := r.URL.Query()
	opts := applog.QueryOptions{
		Module:  strings.TrimSpace(q.Get("module")),
		Level:   strings.TrimSpace(q.Get("level")),
		Keyword: strings.TrimSpace(q.Get("q")),
		Limit:   200,
	}
	if raw := strings.TrimSpace(q.Get("limit")); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 {
			if n > maxQueryLimit {
				n = maxQueryLimit
			}
			opts.Limit = n
		}
	}
	if raw := strings.TrimSpace(q.Get("after_id")); raw != "" {
		if id, err := strconv.ParseInt(raw, 10, 64); err == nil && id > 0 {
			opts.AfterID = id
		}
	}
	if raw := strings.TrimSpace(q.Get("before_id")); raw != "" {
		if id, err := strconv.ParseInt(raw, 10, 64); err == nil && id > 0 {
			opts.BeforeID = id
		}
	}

	res := s.deps.Logs.Query(opts)
	w.Header().Set("Cache-Control", "no-store")
	writeOK(w, res)
}

func (s *Server) handleClearLogs(w http.ResponseWriter, r *http.Request) {
	if s.deps.Logs == nil {
		writeError(w, http.StatusServiceUnavailable, "log service not configured")
		return
	}
	if err := s.deps.Logs.Clear(); err != nil {
		writeError(w, http.StatusInternalServerError, fmt.Sprintf("clear logs failed: %v", err))
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	writeOK(w, map[string]any{
		"cleared": true,
		"stats":   s.deps.Logs.Stats(),
	})
}

func (s *Server) handleDownloadLogs(w http.ResponseWriter, r *http.Request) {
	if s.deps.Logs == nil {
		writeError(w, http.StatusServiceUnavailable, "log service not configured")
		return
	}
	q := r.URL.Query()
	opts := applog.QueryOptions{
		Module:  strings.TrimSpace(q.Get("module")),
		Level:   strings.TrimSpace(q.Get("level")),
		Keyword: strings.TrimSpace(q.Get("q")),
	}
	filename := fmt.Sprintf("velabox-logs-%s.log", time.Now().Format("20060102-150405"))
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.Header().Set("Content-Disposition", fmt.Sprintf(`attachment; filename="%s"`, filename))
	w.Header().Set("Cache-Control", "no-store")
	if err := s.deps.Logs.ExportText(w, opts); err != nil {
		// Response headers may already be written; best-effort ignore after streaming starts.
		return
	}
}

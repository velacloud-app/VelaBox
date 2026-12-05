package server

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"velabox/internal/model"
	"velabox/internal/storage"
)

func (s *Server) registerStorageRoutes(mux *http.ServeMux) {
	mux.HandleFunc("GET /api/v1/storage/status", s.handleStorageStatus)
	mux.HandleFunc("POST /api/v1/storage/cleanup", s.handleStorageCleanup)
	mux.HandleFunc("GET /api/v1/storage/logs", s.handleStorageLogs)
}

func (s *Server) getStorageStatusCached(ctx context.Context, forceRefresh bool) (model.StorageGuardStatus, error) {
	return s.storageStatusCache.Get(ctx, forceRefresh, func(fetchCtx context.Context) (model.StorageGuardStatus, error) {
		return s.deps.StorageGuard.Status(fetchCtx), nil
	})
}

func (s *Server) handleStorageStatus(w http.ResponseWriter, r *http.Request) {
	if s.deps.StorageGuard == nil {
		writeServiceUnavailable(w, "storage_guard")
		return
	}
	forceRefresh := parseQueryBool(r, "refresh")
	st, err := s.getStorageStatusCached(r.Context(), forceRefresh)
	if err != nil {
		if r.Context().Err() != nil {
			return
		}
		writeError(w, http.StatusInternalServerError, fmt.Sprintf("load storage status failed: %v", err))
		return
	}
	writeOK(w, st)
}

func (s *Server) handleStorageCleanup(w http.ResponseWriter, r *http.Request) {
	if s.deps.StorageGuard == nil {
		writeServiceUnavailable(w, "storage_guard")
		return
	}
	var req struct {
		DryRun *bool `json:"dry_run"`
		Force  *bool `json:"force"`
	}
	if err := decodeOptionalJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid storage cleanup payload: %v", err))
		return
	}

	dryRun := false
	if req.DryRun != nil {
		dryRun = *req.DryRun
	}
	if raw := strings.TrimSpace(r.URL.Query().Get("dry_run")); raw != "" {
		dryRun = parseQueryBool(r, "dry_run")
	}

	force := false
	if req.Force != nil {
		force = *req.Force
	}
	if raw := strings.TrimSpace(r.URL.Query().Get("force")); raw != "" {
		force = parseQueryBool(r, "force")
	}

	trigger := "manual"
	if dryRun {
		trigger = "dry_run"
	}

	clearWriteDeadline(w)
	report, err := s.deps.StorageGuard.RunCleanup(r.Context(), trigger, dryRun, force)
	if err != nil {
		if errors.Is(err, storage.ErrAlreadyRunning) {
			writeError(w, http.StatusConflict, "磁盘空间清理已在运行中，请稍候")
			return
		}
		writeError(w, http.StatusInternalServerError, fmt.Sprintf("storage cleanup failed: %v", err))
		return
	}
	if report != nil && !report.DryRun {
		s.invalidateStorageStatusCache()
		s.invalidateDashboardCache()
		s.invalidateQBTorrentsCache()
	}
	writeOK(w, report)
}

func (s *Server) handleStorageLogs(w http.ResponseWriter, r *http.Request) {
	if s.deps.StorageGuard == nil {
		writeServiceUnavailable(w, "storage_guard")
		return
	}
	limit := parseQueryInt(r, "limit", 20)
	logs, err := s.deps.StorageGuard.ListLogs(limit)
	if err != nil {
		writeError(w, http.StatusInternalServerError, fmt.Sprintf("list storage cleanup logs failed: %v", err))
		return
	}
	if logs == nil {
		logs = []model.DiskCleanupReport{}
	}
	writeOK(w, logs)
}

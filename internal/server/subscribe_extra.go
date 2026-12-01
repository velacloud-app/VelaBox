package server

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"velabox/internal/model"
	"velabox/internal/subscribe"
)

func (s *Server) handleSubDetail(w http.ResponseWriter, r *http.Request) {
	if s.deps.Subscribe == nil {
		writeServiceUnavailable(w, "subscribe")
		return
	}
	id, err := parsePathInt64(r, "id")
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid subscription id")
		return
	}
	if detailSvc, ok := s.deps.Subscribe.(SubscribeDetailService); ok {
		detail, dErr := detailSvc.GetDetail(r.Context(), id)
		if dErr != nil {
			if isNotFoundError(dErr) {
				writeError(w, http.StatusNotFound, fmt.Sprintf("subscription %d not found", id))
				return
			}
			writeError(w, http.StatusInternalServerError, fmt.Sprintf("load subscription detail failed: %v", dErr))
			return
		}
		writeOK(w, detail)
		return
	}
	sub, err := s.deps.Subscribe.Get(id)
	if err != nil || sub == nil {
		writeError(w, http.StatusNotFound, fmt.Sprintf("subscription %d not found", id))
		return
	}
	writeOK(w, &model.SubDetailResponse{Subscription: *sub})
}

func (s *Server) handleSubPreviewSearch(w http.ResponseWriter, r *http.Request) {
	if s.deps.Subscribe == nil {
		writeServiceUnavailable(w, "subscribe")
		return
	}
	interactive, ok := s.deps.Subscribe.(SubscribeInteractiveService)
	if !ok {
		writeError(w, http.StatusNotImplemented, "interactive subscription search is not enabled")
		return
	}
	id, err := parsePathInt64(r, "id")
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid subscription id")
		return
	}
	var opts subscribe.PreviewSearchOptions
	if r.Body != nil && r.ContentLength != 0 {
		if decErr := decodeJSON(r, &opts); decErr != nil && !errors.Is(decErr, io.EOF) {
			writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid preview search payload: %v", decErr))
			return
		}
	}
	res, err := interactive.PreviewSearch(r.Context(), id, opts)
	if err != nil {
		if isNotFoundError(err) {
			writeError(w, http.StatusNotFound, fmt.Sprintf("subscription %d not found: %v", id, err))
			return
		}
		writeError(w, http.StatusBadGateway, fmt.Sprintf("subscription preview search failed: %v", err))
		return
	}
	writeOK(w, res)
}

func (s *Server) handleSubDownloadTorrents(w http.ResponseWriter, r *http.Request) {
	if s.deps.Subscribe == nil {
		writeServiceUnavailable(w, "subscribe")
		return
	}
	interactive, ok := s.deps.Subscribe.(SubscribeInteractiveService)
	if !ok {
		writeError(w, http.StatusNotImplemented, "interactive subscription download is not enabled")
		return
	}
	id, err := parsePathInt64(r, "id")
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid subscription id")
		return
	}
	var req struct {
		Torrents []model.MTeamTorrent `json:"torrents"`
		Season   int                  `json:"season,omitempty"`
	}
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid download selection payload: %v", err))
		return
	}
	if len(req.Torrents) == 0 {
		writeError(w, http.StatusBadRequest, "torrents list is required")
		return
	}
	if len(req.Torrents) > 50 {
		writeError(w, http.StatusBadRequest, "at most 50 torrents may be submitted at once")
		return
	}
	var res *model.SubDownloadSelectionResult
	if req.Season > 0 {
		if seasonSvc, ok := s.deps.Subscribe.(SubscribeInteractiveSeasonService); ok {
			res, err = seasonSvc.DownloadSelectedForSeason(r.Context(), id, req.Torrents, req.Season)
		} else {
			res, err = interactive.DownloadSelected(r.Context(), id, req.Torrents)
		}
	} else {
		res, err = interactive.DownloadSelected(r.Context(), id, req.Torrents)
	}
	if err != nil {
		if isNotFoundError(err) {
			writeError(w, http.StatusNotFound, fmt.Sprintf("subscription %d not found: %v", id, err))
			return
		}
		if isSpaceGuardCircuitOpenError(err) {
			writeError(w, http.StatusServiceUnavailable, fmt.Sprintf("磁盘空间熔断保护已触发，无法提交下载: %v", err))
			return
		}
		writeError(w, http.StatusBadGateway, fmt.Sprintf("download selected torrents failed: %v", err))
		return
	}
	s.invalidateQBTorrentsCache()
	s.invalidateDashboardCache()
	writeOK(w, res)
}

var ErrPosterNotFound = errors.New("poster not found")

func (s *Server) handleSubPoster(w http.ResponseWriter, r *http.Request) {
	if s.deps.Subscribe == nil {
		http.Error(w, "service unavailable", http.StatusServiceUnavailable)
		return
	}
	resolver, ok := s.deps.Subscribe.(PosterResolverService)
	if !ok {
		http.NotFound(w, r)
		return
	}
	id, err := parsePathInt64(r, "id")
	if err != nil {
		http.Error(w, "invalid subscription id", http.StatusBadRequest)
		return
	}
	data, ct, etag, err := resolver.ResolveSubscriptionPoster(r.Context(), id)
	if err != nil || len(data) == 0 {
		http.NotFound(w, r)
		return
	}
	writePosterBytes(w, r, data, ct, etag)
}

func (s *Server) handlePosterProxy(w http.ResponseWriter, r *http.Request) {
	if s.deps.Subscribe == nil {
		http.Error(w, "service unavailable", http.StatusServiceUnavailable)
		return
	}
	resolver, ok := s.deps.Subscribe.(PosterResolverService)
	if !ok {
		http.NotFound(w, r)
		return
	}
	rawURL := strings.TrimSpace(r.URL.Query().Get("url"))
	if rawURL == "" {
		http.Error(w, "url parameter is required", http.StatusBadRequest)
		return
	}
	data, ct, etag, err := resolver.ProxyAllowedPoster(r.Context(), rawURL)
	if err != nil || len(data) == 0 {
		if err != nil && strings.Contains(strings.ToLower(err.Error()), "not allowed") {
			http.Error(w, "poster host not allowed", http.StatusForbidden)
			return
		}
		http.NotFound(w, r)
		return
	}
	writePosterBytes(w, r, data, ct, etag)
}

func writePosterBytes(w http.ResponseWriter, r *http.Request, data []byte, contentType, etag string) {
	if contentType == "" {
		contentType = http.DetectContentType(data)
	}
	w.Header().Set("Content-Type", contentType)
	w.Header().Set("Cache-Control", "private, max-age=86400")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	if etag != "" {
		quoted := formatQuotedETag(etag)
		w.Header().Set("ETag", quoted)
		if etagMatches(r.Header.Get("If-None-Match"), quoted) {
			w.WriteHeader(http.StatusNotModified)
			return
		}
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(data)
}

func isPosterAuthQueryPath(path string) bool {
	if path == "/api/v1/poster" {
		return true
	}
	return strings.HasPrefix(path, "/api/v1/subscriptions/") && strings.HasSuffix(path, "/poster")
}

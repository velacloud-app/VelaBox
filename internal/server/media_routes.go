package server

import (
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"velabox/internal/media"
	"velabox/internal/model"
	"velabox/internal/store"
)

const (
	maxSubtitleOffsetMS    = 10 * 60 * 1000 // ±10 minutes
	maxCallbackDurationMS  = 365 * 24 * 3600 * 1000
)

type mediaAuthResult int

const (
	mediaAuthUnauthorized mediaAuthResult = iota
	mediaAuthForbidden
	mediaAuthOK
)

func clearWriteDeadline(w http.ResponseWriter) {
	if w == nil {
		return
	}
	if rc := http.NewResponseController(w); rc != nil {
		_ = rc.SetWriteDeadline(time.Time{})
	}
}

func trimRemuxFileID(raw string) string {
	s := strings.TrimSpace(raw)
	if len(s) >= 4 && strings.EqualFold(s[len(s)-4:], ".mp4") {
		s = s[:len(s)-4]
	}
	return strings.TrimSpace(s)
}

func acceptsHTML(r *http.Request) bool {
	if r == nil {
		return false
	}
	return strings.Contains(strings.ToLower(r.Header.Get("Accept")), "text/html")
}

func (s *Server) registerMediaRoutes(mux *http.ServeMux) {
	// VelaCinema Hub, Stats, Capabilities, Libraries, Browsing & Detail
	mux.HandleFunc("GET /api/v1/media/hub", s.handleMediaHub)
	mux.HandleFunc("GET /api/v1/media/stats", s.handleMediaStats)
	mux.HandleFunc("GET /api/v1/media/capabilities", s.handleMediaCapabilities)
	mux.HandleFunc("GET /api/v1/media/libraries", s.handleMediaLibraries)
	mux.HandleFunc("GET /api/v1/media/items", s.handleMediaListItems)
	mux.HandleFunc("GET /api/v1/media/items/{id}", s.handleMediaGetItem)
	mux.HandleFunc("DELETE /api/v1/media/items/{id}", s.handleMediaDeleteItem)
	mux.HandleFunc("DELETE /api/v1/media/files/{fileID}", s.handleMediaDeleteFile)
	mux.HandleFunc("GET /api/v1/media/items/{id}/playinfo", s.handleMediaPlayInfo)
	mux.HandleFunc("POST /api/v1/media/items/{id}/state", s.handleMediaSetState)
	mux.HandleFunc("POST /api/v1/media/items/{id}/markers", s.handleMediaSaveMarker)
	mux.HandleFunc("POST /api/v1/media/items/{id}/hydrate", s.handleMediaHydrateItem)
	mux.HandleFunc("POST /api/v1/media/progress", s.handleMediaProgress)

	// Library Scanner, Disk Reconcile & Emby Watch Sync
	mux.HandleFunc("POST /api/v1/media/scan", s.handleMediaScan)
	mux.HandleFunc("POST /api/v1/media/reconcile", s.handleMediaReconcile)
	mux.HandleFunc("GET /api/v1/media/scan/status", s.handleMediaScanStatus)
	mux.HandleFunc("GET /api/v1/media/emby/users", s.handleMediaListEmbyUsers)
	mux.HandleFunc("POST /api/v1/media/emby/sync-watch", s.handleMediaSyncEmbyWatch)

	// Family Profiles
	mux.HandleFunc("GET /api/v1/media/profiles", s.handleMediaListProfiles)
	mux.HandleFunc("POST /api/v1/media/profiles", s.handleMediaSaveProfile)
	mux.HandleFunc("DELETE /api/v1/media/profiles/{id}", s.handleMediaDeleteProfile)

	// Collections & Smart Collections
	mux.HandleFunc("GET /api/v1/media/collections", s.handleMediaListCollections)
	mux.HandleFunc("GET /api/v1/media/collections/{id}", s.handleMediaGetCollection)
	mux.HandleFunc("POST /api/v1/media/collections", s.handleMediaSaveCollection)
	mux.HandleFunc("POST /api/v1/media/collections/{id}/items", s.handleMediaAddCollectionItems)
	mux.HandleFunc("DELETE /api/v1/media/collections/{id}", s.handleMediaDeleteCollection)

	// Direct Play, Live fMP4 Remux, Optional FFmpeg HLS Remux, Subtitles, Artwork, M3U & External Callbacks
	mux.HandleFunc("GET /api/v1/media/stream/{fileID}", s.handleMediaStream)
	// Handles both /api/v1/media/remux/{fileID}.mp4 and /api/v1/media/remux/{fileID}.
	mux.HandleFunc("GET /api/v1/media/remux/{fileID}", s.handleMediaRemux)
	mux.HandleFunc("GET /api/v1/media/hls/{fileID}/master.m3u8", s.handleMediaHLSPlaylist)
	mux.HandleFunc("GET /api/v1/media/hls/{fileID}/index.m3u8", s.handleMediaHLSPlaylist)
	mux.HandleFunc("GET /api/v1/media/hls/session/{sessionID}/{filename}", s.handleMediaHLSSegment)
	mux.HandleFunc("GET /api/v1/media/hls/{fileID}/session/{sessionID}/{filename}", s.handleMediaHLSSegment)
	mux.HandleFunc("GET /api/v1/media/subtitles/{subID}/vtt", s.handleMediaSubtitleVTT)
	mux.HandleFunc("GET /api/v1/media/subtitles/{subID}/raw", s.handleMediaSubtitleRaw)
	mux.HandleFunc("GET /api/v1/media/subtitles/{subFile}", s.handleMediaSubtitleSuffix)
	mux.HandleFunc("GET /api/v1/media/artwork/{itemID}/{kind}", s.handleMediaArtwork)
	mux.HandleFunc("GET /api/v1/media/items/{id}/playlist.m3u8", s.handleMediaM3UPlaylist)
	mux.HandleFunc("GET /api/v1/media/items/{id}/playlist.m3u", s.handleMediaM3UPlaylist)
	mux.HandleFunc("GET /api/v1/media/callback/progress", s.handleMediaCallbackProgress)
	mux.HandleFunc("GET /api/v1/media/callback", s.handleMediaCallbackProgress)

	// Read-only WebDAV mount (all HTTP/WebDAV methods: OPTIONS, PROPFIND, GET, HEAD, etc.)
	mux.HandleFunc("/webdav", s.handleWebDAV)
	mux.HandleFunc("/webdav/", s.handleWebDAV)
}

func isMediaBinaryOrCallbackPath(r *http.Request) bool {
	if r == nil {
		return false
	}
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		return false
	}
	p := r.URL.Path
	switch {
	case p == "/api/v1/media/callback/progress" || p == "/api/v1/media/callback" || p == "/api/velaplay/queue":
		return r.Method == http.MethodGet
	case strings.HasPrefix(p, "/api/v1/media/stream/"):
		rest := strings.TrimPrefix(p, "/api/v1/media/stream/")
		return rest != "" && !strings.Contains(rest, "/")
	case strings.HasPrefix(p, "/api/v1/media/remux/"):
		rest := strings.TrimPrefix(p, "/api/v1/media/remux/")
		return rest != "" && !strings.Contains(rest, "/") && trimRemuxFileID(rest) != ""
	case strings.HasPrefix(p, "/api/v1/media/hls/"):
		segs := strings.Split(strings.TrimPrefix(p, "/api/v1/media/hls/"), "/")
		if len(segs) == 2 && segs[0] != "" && (segs[1] == "master.m3u8" || segs[1] == "index.m3u8") {
			return true
		}
		if len(segs) == 3 && segs[0] == "session" && segs[1] != "" && segs[2] != "" {
			return true
		}
		if len(segs) == 4 && segs[0] != "" && segs[1] == "session" && segs[2] != "" && segs[3] != "" {
			return true
		}
		return false
	case strings.HasPrefix(p, "/api/v1/media/subtitles/"):
		segs := strings.Split(strings.TrimPrefix(p, "/api/v1/media/subtitles/"), "/")
		if len(segs) == 2 && segs[0] != "" && (segs[1] == "vtt" || segs[1] == "raw") {
			return true
		}
		if len(segs) == 1 && (strings.HasSuffix(segs[0], ".vtt") || strings.HasSuffix(segs[0], ".raw")) {
			return len(segs[0]) > 4
		}
		return false
	case strings.HasPrefix(p, "/api/v1/media/artwork/"):
		segs := strings.Split(strings.TrimPrefix(p, "/api/v1/media/artwork/"), "/")
		return len(segs) == 2 && segs[0] != "" && segs[1] != ""
	case strings.HasPrefix(p, "/api/v1/media/items/"):
		segs := strings.Split(strings.TrimPrefix(p, "/api/v1/media/items/"), "/")
		return len(segs) == 2 && segs[0] != "" && (segs[1] == "playlist.m3u8" || segs[1] == "playlist.m3u")
	default:
		return false
	}
}

func (s *Server) verifyMediaRouteToken(r *http.Request) mediaAuthResult {
	if s == nil || s.deps.Media == nil || r == nil {
		return mediaAuthUnauthorized
	}
	token := strings.TrimSpace(r.URL.Query().Get("token"))
	if token == "" {
		return mediaAuthUnauthorized
	}
	p := r.URL.Path
	sec, hasSec := s.deps.Media.(MediaSecurityService)

	switch {
	case strings.HasPrefix(p, "/api/v1/media/stream/"):
		fileID := strings.TrimPrefix(p, "/api/v1/media/stream/")
		if fileID == "" || strings.Contains(fileID, "/") {
			return mediaAuthUnauthorized
		}
		if _, ok := s.deps.Media.VerifyStreamToken(token, fileID); ok {
			return mediaAuthOK
		}
		return mediaAuthUnauthorized

	case strings.HasPrefix(p, "/api/v1/media/remux/"):
		rest := strings.TrimPrefix(p, "/api/v1/media/remux/")
		if rest == "" || strings.Contains(rest, "/") {
			return mediaAuthUnauthorized
		}
		fileID := trimRemuxFileID(rest)
		if fileID == "" {
			return mediaAuthUnauthorized
		}
		if _, ok := s.deps.Media.VerifyStreamToken(token, fileID); ok {
			return mediaAuthOK
		}
		return mediaAuthUnauthorized

	case strings.HasPrefix(p, "/api/v1/media/hls/"):
		segs := strings.Split(strings.TrimPrefix(p, "/api/v1/media/hls/"), "/")
		switch {
		case len(segs) == 2 && segs[0] != "" && (segs[1] == "master.m3u8" || segs[1] == "index.m3u8"):
			if _, ok := s.deps.Media.VerifyStreamToken(token, segs[0]); ok {
				return mediaAuthOK
			}
			return mediaAuthUnauthorized
		case len(segs) == 4 && segs[0] != "" && segs[1] == "session" && segs[2] != "" && segs[3] != "":
			fileID := segs[0]
			sessionID := segs[2]
			if s.deps.Media.VerifyScopeToken(token, "hls", sessionID) {
				if hasSec && !sec.SessionBelongsToFile(sessionID, fileID) {
					return mediaAuthForbidden
				}
				return mediaAuthOK
			}
			if _, ok := s.deps.Media.VerifyStreamToken(token, fileID); ok {
				if !hasSec || !sec.SessionBelongsToFile(sessionID, fileID) {
					return mediaAuthForbidden
				}
				return mediaAuthOK
			}
			return mediaAuthUnauthorized
		case len(segs) == 3 && segs[0] == "session" && segs[1] != "" && segs[2] != "":
			// Strictly require a session-scoped HLS token; never accept arbitrary stream tokens.
			if s.deps.Media.VerifyScopeToken(token, "hls", segs[1]) {
				return mediaAuthOK
			}
			return mediaAuthUnauthorized
		default:
			return mediaAuthUnauthorized
		}

	case strings.HasPrefix(p, "/api/v1/media/subtitles/"):
		segs := strings.Split(strings.TrimPrefix(p, "/api/v1/media/subtitles/"), "/")
		var subID string
		if len(segs) == 2 && segs[0] != "" && (segs[1] == "vtt" || segs[1] == "raw") {
			subID = segs[0]
		} else if len(segs) == 1 && strings.HasSuffix(segs[0], ".vtt") {
			subID = strings.TrimSuffix(segs[0], ".vtt")
		} else if len(segs) == 1 && strings.HasSuffix(segs[0], ".raw") {
			subID = strings.TrimSuffix(segs[0], ".raw")
		}
		if subID == "" {
			return mediaAuthUnauthorized
		}
		if s.deps.Media.VerifyScopeToken(token, "subtitle", subID) {
			return mediaAuthOK
		}
		if verifier, ok := s.deps.Media.(MediaSubtitleStreamTokenVerifier); ok && verifier.VerifySubtitleStreamToken(token, subID) {
			return mediaAuthOK
		}
		return mediaAuthUnauthorized

	case strings.HasPrefix(p, "/api/v1/media/artwork/"):
		segs := strings.Split(strings.TrimPrefix(p, "/api/v1/media/artwork/"), "/")
		if len(segs) != 2 || segs[0] == "" || segs[1] == "" {
			return mediaAuthUnauthorized
		}
		if s.deps.Media.VerifyScopeToken(token, "artwork", segs[0]) {
			return mediaAuthOK
		}
		return mediaAuthUnauthorized

	case strings.HasPrefix(p, "/api/v1/media/items/"):
		segs := strings.Split(strings.TrimPrefix(p, "/api/v1/media/items/"), "/")
		if len(segs) != 2 || segs[0] == "" || (segs[1] != "playlist.m3u8" && segs[1] != "playlist.m3u") {
			return mediaAuthUnauthorized
		}
		if s.deps.Media.VerifyScopeToken(token, "m3u", segs[0]) {
			return mediaAuthOK
		}
		return mediaAuthUnauthorized

	case p == "/api/velaplay/queue":
		itemID := strings.TrimSpace(r.URL.Query().Get("item_id"))
		if itemID == "" {
			return mediaAuthUnauthorized
		}
		profileID := mediaProfileFromQuery(r)
		if s.deps.Media.VerifyScopeToken(token, "velaplay_queue", url.QueryEscape(itemID)+"/"+url.QueryEscape(profileID)) {
			return mediaAuthOK
		}
		return mediaAuthUnauthorized

	case p == "/api/v1/media/callback/progress" || p == "/api/v1/media/callback":
		fileID := strings.TrimSpace(r.URL.Query().Get("file_id"))
		itemID := strings.TrimSpace(r.URL.Query().Get("item_id"))
		if fileID != "" {
			if _, ok := s.deps.Media.VerifyStreamToken(token, fileID); ok {
				if itemID == "" {
					return mediaAuthForbidden
				}
				if hasSec && !sec.FileBelongsToItem(fileID, itemID) {
					return mediaAuthForbidden
				}
				return mediaAuthOK
			}
		}
		if itemID != "" && s.deps.Media.VerifyScopeToken(token, "callback", itemID) {
			if fileID != "" && hasSec && !sec.FileBelongsToItem(fileID, itemID) {
				return mediaAuthForbidden
			}
			return mediaAuthOK
		}
		return mediaAuthUnauthorized

	default:
		return mediaAuthUnauthorized
	}
}

func extractBaseURL(r *http.Request) string {
	if r == nil {
		return ""
	}
	host := strings.TrimSpace(r.Host)
	if host == "" {
		return ""
	}
	scheme := "http"
	if proto := strings.TrimSpace(r.Header.Get("X-Forwarded-Proto")); proto != "" {
		if idx := strings.IndexByte(proto, ','); idx >= 0 {
			proto = strings.TrimSpace(proto[:idx])
		}
		if strings.EqualFold(proto, "https") {
			scheme = "https"
		} else if strings.EqualFold(proto, "http") {
			scheme = "http"
		}
	} else if r.TLS != nil {
		scheme = "https"
	}
	return scheme + "://" + host
}

func mediaProfileFromQuery(r *http.Request) string {
	p := strings.TrimSpace(r.URL.Query().Get("profile_id"))
	if p == "" {
		return "default"
	}
	return p
}

// --- JSON API Handlers ---

func (s *Server) handleMediaHub(w http.ResponseWriter, r *http.Request) {
	if s.deps.Media == nil {
		writeServiceUnavailable(w, "media")
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	hub, err := s.deps.Media.GetHub(r.Context(), mediaProfileFromQuery(r))
	if err != nil {
		writeError(w, http.StatusInternalServerError, fmt.Sprintf("load media hub failed: %v", err))
		return
	}
	writeOK(w, hub)
}

func (s *Server) handleMediaStats(w http.ResponseWriter, r *http.Request) {
	if s.deps.Media == nil {
		writeServiceUnavailable(w, "media")
		return
	}
	st, err := s.deps.Media.GetStats(mediaProfileFromQuery(r))
	if err != nil {
		writeError(w, http.StatusInternalServerError, fmt.Sprintf("load media stats failed: %v", err))
		return
	}
	enabled := true
	if s.cfgMgr != nil {
		enabled = s.getConfigRO().Media.Enabled
	}
	writeOKWithETag(w, r, map[string]any{
		"enabled": enabled,
		"stats":   st,
	})
}

func (s *Server) handleMediaCapabilities(w http.ResponseWriter, r *http.Request) {
	if s.deps.Media == nil {
		writeServiceUnavailable(w, "media")
		return
	}
	if parseQueryBool(r, "refresh") {
		if refresher, ok := s.deps.Media.(MediaCapabilitiesRefresher); ok {
			writeOK(w, refresher.RefreshCapabilities())
			return
		}
	}
	writeOK(w, s.deps.Media.Capabilities())
}

func (s *Server) handleMediaLibraries(w http.ResponseWriter, r *http.Request) {
	if s.deps.Media == nil {
		writeServiceUnavailable(w, "media")
		return
	}
	libs, err := s.deps.Media.ListLibraries()
	if err != nil {
		writeError(w, http.StatusInternalServerError, fmt.Sprintf("list media libraries failed: %v", err))
		return
	}
	if libs == nil {
		libs = []model.MediaLibrary{}
	}
	writeOKWithETag(w, r, libs)
}

func (s *Server) handleMediaListItems(w http.ResponseWriter, r *http.Request) {
	if s.deps.Media == nil {
		writeServiceUnavailable(w, "media")
		return
	}
	q := r.URL.Query()
	itemType := strings.TrimSpace(q.Get("type"))
	if itemType == "" {
		itemType = strings.TrimSpace(q.Get("item_type"))
	}
	keyword := strings.TrimSpace(q.Get("q"))
	if keyword == "" {
		keyword = strings.TrimSpace(q.Get("keyword"))
	}
	watch := strings.TrimSpace(q.Get("watch"))
	if watch == "" {
		watch = strings.TrimSpace(q.Get("watch_filter"))
	}
	page, pageSize, _ := parsePagination(r, 24)

	query := store.MediaItemQuery{
		LibraryID:   strings.TrimSpace(q.Get("library_id")),
		ItemType:    itemType,
		Keyword:     keyword,
		Genre:       strings.TrimSpace(q.Get("genre")),
		Resolution:  strings.TrimSpace(q.Get("resolution")),
		WatchFilter: watch,
		Sort:        strings.TrimSpace(q.Get("sort")),
		ProfileID:   mediaProfileFromQuery(r),
		Limit:       pageSize,
		Offset:      (page - 1) * pageSize,
	}

	items, total, err := s.deps.Media.QueryItems(query)
	if err != nil {
		writeError(w, http.StatusInternalServerError, fmt.Sprintf("query media items failed: %v", err))
		return
	}
	if total == 0 {
		page = 1
	} else if tp := calcTotalPages(total, pageSize); tp > 0 && page > tp {
		page = tp
		query.Offset = (page - 1) * pageSize
		items, total, err = s.deps.Media.QueryItems(query)
		if err != nil {
			writeError(w, http.StatusInternalServerError, fmt.Sprintf("query media items failed: %v", err))
			return
		}
		if total == 0 {
			page = 1
		}
	}
	if items == nil {
		items = []model.MediaItem{}
	}
	writeOK(w, newPagedResult(items, total, page, pageSize, nil))
}

func (s *Server) handleMediaGetItem(w http.ResponseWriter, r *http.Request) {
	if s.deps.Media == nil {
		writeServiceUnavailable(w, "media")
		return
	}
	id := strings.TrimSpace(r.PathValue("id"))
	if id == "" {
		writeError(w, http.StatusBadRequest, "media item id is required")
		return
	}
	detail, err := s.deps.Media.GetDetail(r.Context(), id, mediaProfileFromQuery(r), extractBaseURL(r))
	if err != nil {
		if isNotFoundError(err) {
			writeError(w, http.StatusNotFound, fmt.Sprintf("media item %q not found", id))
			return
		}
		writeError(w, http.StatusInternalServerError, fmt.Sprintf("load media item failed: %v", err))
		return
	}
	writeOK(w, detail)
}

func parseMediaDeleteOptions(r *http.Request) (model.MediaDeleteOptions, error) {
	opts := model.MediaDeleteOptions{
		DeleteFiles: true,
		Force:       false,
	}
	var req struct {
		DeleteFiles *bool `json:"delete_files"`
		Force       *bool `json:"force"`
	}
	if err := decodeOptionalJSON(r, &req); err != nil {
		return opts, fmt.Errorf("invalid media delete payload: %w", err)
	}
	if req.DeleteFiles != nil {
		opts.DeleteFiles = *req.DeleteFiles
	}
	if req.Force != nil {
		opts.Force = *req.Force
	}
	q := r.URL.Query()
	if raw := strings.TrimSpace(q.Get("delete_files")); raw != "" {
		v, err := strconv.ParseBool(raw)
		if err != nil {
			return opts, fmt.Errorf("invalid delete_files query parameter %q", raw)
		}
		opts.DeleteFiles = v
	}
	if raw := strings.TrimSpace(q.Get("force")); raw != "" {
		v, err := strconv.ParseBool(raw)
		if err != nil {
			return opts, fmt.Errorf("invalid force query parameter %q", raw)
		}
		opts.Force = v
	}
	return opts, nil
}

func writeMediaDeleteError(w http.ResponseWriter, targetDesc string, err error) {
	switch {
	case isNotFoundError(err):
		writeError(w, http.StatusNotFound, fmt.Sprintf("%s not found", targetDesc))
	case errors.Is(err, media.ErrMediaItemLocked):
		writeError(w, http.StatusLocked, err.Error())
	case errors.Is(err, media.ErrMediaActivelyStreaming):
		writeError(w, http.StatusConflict, err.Error())
	case errors.Is(err, media.ErrMediaPathUnsafe):
		writeError(w, http.StatusForbidden, err.Error())
	case errors.Is(err, media.ErrMediaDeleteDisabled):
		writeError(w, http.StatusServiceUnavailable, err.Error())
	default:
		writeError(w, http.StatusInternalServerError, fmt.Sprintf("delete %s failed: %v", targetDesc, err))
	}
}

func (s *Server) handleMediaDeleteItem(w http.ResponseWriter, r *http.Request) {
	if s.deps.Media == nil {
		writeServiceUnavailable(w, "media")
		return
	}
	if s.cfgMgr != nil && !s.getConfigRO().Media.Enabled {
		writeError(w, http.StatusServiceUnavailable, media.ErrMediaDeleteDisabled.Error())
		return
	}
	delSvc, ok := s.deps.Media.(MediaDeleteService)
	if !ok {
		writeError(w, http.StatusServiceUnavailable, "media deletion is not supported")
		return
	}
	id := strings.TrimSpace(r.PathValue("id"))
	if id == "" {
		writeError(w, http.StatusBadRequest, "media item id is required")
		return
	}
	opts, err := parseMediaDeleteOptions(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	res, err := delSvc.DeleteItem(r.Context(), id, opts)
	if err != nil {
		writeMediaDeleteError(w, fmt.Sprintf("media item %q", id), err)
		return
	}
	s.invalidateDashboardCache()
	slog.Info("media item deleted",
		"item_id", res.ItemID,
		"item_type", res.ItemType,
		"removed_items", len(res.RemovedItemIDs),
		"deleted_files", len(res.DeletedFiles),
		"deleted_sidecars", len(res.DeletedSidecars),
		"removed_dirs", len(res.RemovedDirs),
		"deleted_bytes", res.DeletedBytes,
		"reclaimed_bytes", res.ReclaimedBytes,
		"delete_files", opts.DeleteFiles,
		"force", opts.Force,
	)
	writeOK(w, res)
}

func (s *Server) handleMediaDeleteFile(w http.ResponseWriter, r *http.Request) {
	if s.deps.Media == nil {
		writeServiceUnavailable(w, "media")
		return
	}
	if s.cfgMgr != nil && !s.getConfigRO().Media.Enabled {
		writeError(w, http.StatusServiceUnavailable, media.ErrMediaDeleteDisabled.Error())
		return
	}
	delSvc, ok := s.deps.Media.(MediaDeleteService)
	if !ok {
		writeError(w, http.StatusServiceUnavailable, "media deletion is not supported")
		return
	}
	fileID := strings.TrimSpace(r.PathValue("fileID"))
	if fileID == "" {
		writeError(w, http.StatusBadRequest, "media file id is required")
		return
	}
	opts, err := parseMediaDeleteOptions(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	res, err := delSvc.DeleteFile(r.Context(), fileID, opts)
	if err != nil {
		writeMediaDeleteError(w, fmt.Sprintf("media file %q", fileID), err)
		return
	}
	s.invalidateDashboardCache()
	slog.Info("media file deleted",
		"file_id", res.FileID,
		"item_id", res.ItemID,
		"removed_items", len(res.RemovedItemIDs),
		"deleted_files", len(res.DeletedFiles),
		"deleted_sidecars", len(res.DeletedSidecars),
		"removed_dirs", len(res.RemovedDirs),
		"deleted_bytes", res.DeletedBytes,
		"reclaimed_bytes", res.ReclaimedBytes,
		"delete_files", opts.DeleteFiles,
		"force", opts.Force,
	)
	writeOK(w, res)
}

func (s *Server) handleMediaPlayInfo(w http.ResponseWriter, r *http.Request) {
	if s.deps.Media == nil {
		writeServiceUnavailable(w, "media")
		return
	}
	id := strings.TrimSpace(r.PathValue("id"))
	if id == "" {
		writeError(w, http.StatusBadRequest, "media item id is required")
		return
	}
	fileID := strings.TrimSpace(r.URL.Query().Get("file_id"))
	info, err := s.deps.Media.BuildPlayInfo(r.Context(), id, fileID, mediaProfileFromQuery(r), extractBaseURL(r))
	if err != nil {
		if isNotFoundError(err) || errors.Is(err, media.ErrNoPlayableFiles) {
			writeError(w, http.StatusNotFound, err.Error())
			return
		}
		writeError(w, http.StatusInternalServerError, fmt.Sprintf("build playinfo failed: %v", err))
		return
	}
	writeOK(w, info)
}

func (s *Server) handleMediaSetState(w http.ResponseWriter, r *http.Request) {
	if s.deps.Media == nil {
		writeServiceUnavailable(w, "media")
		return
	}
	id := strings.TrimSpace(r.PathValue("id"))
	if id == "" {
		writeError(w, http.StatusBadRequest, "media item id is required")
		return
	}
	var req struct {
		ProfileID   string `json:"profile_id"`
		Watched     *bool  `json:"watched"`
		Favorited   *bool  `json:"favorited"`
		InWatchlist *bool  `json:"in_watchlist"`
		KeepForever *bool  `json:"keep_forever"`
	}
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid media state payload: %v", err))
		return
	}
	if req.Watched == nil && req.Favorited == nil && req.InWatchlist == nil && req.KeepForever == nil {
		writeError(w, http.StatusBadRequest, "at least one state flag (watched, favorited, in_watchlist, keep_forever) is required")
		return
	}
	profileID := strings.TrimSpace(req.ProfileID)
	if profileID == "" {
		profileID = mediaProfileFromQuery(r)
	}
	st, err := s.deps.Media.SetWatchFlags(profileID, id, req.Watched, req.Favorited, req.InWatchlist, req.KeepForever)
	if err != nil {
		if isNotFoundError(err) {
			writeError(w, http.StatusNotFound, fmt.Sprintf("media item %q not found", id))
			return
		}
		writeError(w, http.StatusInternalServerError, fmt.Sprintf("update watch state failed: %v", err))
		return
	}
	s.invalidateDashboardCache()
	writeOK(w, st)
}

func (s *Server) handleMediaSaveMarker(w http.ResponseWriter, r *http.Request) {
	if s.deps.Media == nil {
		writeServiceUnavailable(w, "media")
		return
	}
	id := strings.TrimSpace(r.PathValue("id"))
	if id == "" {
		writeError(w, http.StatusBadRequest, "media item id is required")
		return
	}
	var req struct {
		Kind          string `json:"kind"`
		StartMS       int64  `json:"start_ms"`
		EndMS         int64  `json:"end_ms"`
		ApplyToSeries bool   `json:"apply_to_series"`
	}
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid marker payload: %v", err))
		return
	}
	kind := strings.ToLower(strings.TrimSpace(req.Kind))
	if kind != "intro" && kind != "credits" {
		writeError(w, http.StatusBadRequest, "marker kind must be 'intro' or 'credits'")
		return
	}
	if req.StartMS < 0 || req.EndMS <= req.StartMS {
		writeError(w, http.StatusBadRequest, "marker end_ms must be greater than start_ms (>= 0)")
		return
	}
	markers, err := s.deps.Media.SaveMarker(id, kind, req.StartMS, req.EndMS, req.ApplyToSeries)
	if err != nil {
		if isNotFoundError(err) {
			writeError(w, http.StatusNotFound, fmt.Sprintf("media item %q not found", id))
			return
		}
		writeError(w, http.StatusInternalServerError, fmt.Sprintf("save marker failed: %v", err))
		return
	}
	if markers == nil {
		markers = []model.MediaMarker{}
	}
	writeOK(w, markers)
}

func (s *Server) handleMediaHydrateItem(w http.ResponseWriter, r *http.Request) {
	if s.deps.Media == nil {
		writeServiceUnavailable(w, "media")
		return
	}
	id := strings.TrimSpace(r.PathValue("id"))
	if id == "" {
		writeError(w, http.StatusBadRequest, "media item id is required")
		return
	}
	clearWriteDeadline(w)
	item, err := s.deps.Media.HydrateItem(r.Context(), id)
	if err != nil {
		if isNotFoundError(err) {
			writeError(w, http.StatusNotFound, fmt.Sprintf("media item %q not found", id))
			return
		}
		writeError(w, http.StatusInternalServerError, fmt.Sprintf("hydrate media item failed: %v", err))
		return
	}
	s.invalidateDashboardCache()
	writeOK(w, item)
}

func (s *Server) handleMediaProgress(w http.ResponseWriter, r *http.Request) {
	if s.deps.Media == nil {
		writeServiceUnavailable(w, "media")
		return
	}
	var req struct {
		ProfileID  string `json:"profile_id"`
		ItemID     string `json:"item_id"`
		FileID     string `json:"file_id"`
		PositionMS int64  `json:"position_ms"`
		DurationMS int64  `json:"duration_ms"`
		Event      string `json:"event"`
	}
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid progress payload: %v", err))
		return
	}
	itemID := strings.TrimSpace(req.ItemID)
	if itemID == "" {
		writeError(w, http.StatusBadRequest, "item_id is required")
		return
	}
	profileID := strings.TrimSpace(req.ProfileID)
	if profileID == "" {
		profileID = mediaProfileFromQuery(r)
	}
	event := strings.ToLower(strings.TrimSpace(req.Event))
	if event == "seeked" {
		event = "seek"
	}
	st, err := s.deps.Media.RecordProgress(profileID, itemID, strings.TrimSpace(req.FileID), req.PositionMS, req.DurationMS, event)
	if err != nil {
		if isNotFoundError(err) {
			writeError(w, http.StatusNotFound, fmt.Sprintf("media item %q not found", itemID))
			return
		}
		writeError(w, http.StatusInternalServerError, fmt.Sprintf("record watch progress failed: %v", err))
		return
	}
	if (st != nil && st.Watched) || event == "ended" || event == "stop" {
		s.invalidateDashboardCache()
	}
	writeOK(w, st)
}

func (s *Server) handleMediaScan(w http.ResponseWriter, r *http.Request) {
	if s.deps.Media == nil {
		writeServiceUnavailable(w, "media")
		return
	}
	if s.cfgMgr != nil && !s.getConfigRO().Media.Enabled {
		writeError(w, http.StatusServiceUnavailable, "media service is disabled in configuration")
		return
	}
	var req struct {
		Async   *bool `json:"async"`
		Hydrate *bool `json:"hydrate"`
		Force   *bool `json:"force"`
	}
	if err := decodeOptionalJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid media scan payload: %v", err))
		return
	}

	async := true
	if req.Async != nil {
		async = *req.Async
	}
	if rawAsync := strings.TrimSpace(r.URL.Query().Get("async")); rawAsync != "" {
		async = parseQueryBool(r, "async")
	}

	hydrate := false
	if req.Hydrate != nil {
		hydrate = *req.Hydrate
	}
	if rawHydrate := strings.TrimSpace(r.URL.Query().Get("hydrate")); rawHydrate != "" {
		hydrate = parseQueryBool(r, "hydrate")
	}

	force := false
	if req.Force != nil {
		force = *req.Force
	}
	if rawForce := strings.TrimSpace(r.URL.Query().Get("force")); rawForce != "" {
		force = parseQueryBool(r, "force")
	}

	var (
		status model.MediaScanStatus
		err    error
	)
	if async {
		if sec, ok := s.deps.Media.(MediaSecurityService); ok {
			status, err = sec.StartScanAsyncWithOptions(hydrate, force)
		} else {
			status, err = s.deps.Media.StartScanAsync(hydrate)
		}
	} else {
		clearWriteDeadline(w)
		if sec, ok := s.deps.Media.(MediaSecurityService); ok {
			status, err = sec.ScanAllWithOptions(r.Context(), hydrate, force)
		} else {
			status, err = s.deps.Media.ScanAll(r.Context(), hydrate)
		}
	}
	if err != nil {
		if errors.Is(err, media.ErrScanAlreadyRunning) {
			writeError(w, http.StatusConflict, err.Error())
			return
		}
		writeError(w, http.StatusInternalServerError, fmt.Sprintf("media scan failed: %v", err))
		return
	}
	s.invalidateDashboardCache()
	writeOK(w, status)
}

func (s *Server) handleMediaScanStatus(w http.ResponseWriter, r *http.Request) {
	if s.deps.Media == nil {
		writeServiceUnavailable(w, "media")
		return
	}
	writeOK(w, s.deps.Media.GetScanStatus())
}

func (s *Server) handleMediaReconcile(w http.ResponseWriter, r *http.Request) {
	if s.deps.Media == nil {
		writeServiceUnavailable(w, "media")
		return
	}
	recSvc, ok := s.deps.Media.(MediaReconcileService)
	if !ok {
		writeOK(w, model.MediaReconcileResult{})
		return
	}
	var req struct {
		TriggerScan *bool `json:"trigger_scan"`
	}
	if err := decodeOptionalJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid media reconcile payload: %v", err))
		return
	}
	triggerScan := true
	if req.TriggerScan != nil {
		triggerScan = *req.TriggerScan
	}
	if raw := strings.TrimSpace(r.URL.Query().Get("trigger_scan")); raw != "" {
		triggerScan = parseQueryBool(r, "trigger_scan")
	}

	res, err := recSvc.ReconcileDisk(r.Context(), triggerScan)
	if err != nil {
		writeError(w, http.StatusInternalServerError, fmt.Sprintf("media reconcile failed: %v", err))
		return
	}
	if res.MarkedMissing > 0 || res.RestoredFiles > 0 || res.PrunedFiles > 0 || res.ScanTriggered {
		s.invalidateDashboardCache()
	}
	writeOK(w, res)
}

func (s *Server) handleMediaListEmbyUsers(w http.ResponseWriter, r *http.Request) {
	if s.deps.Media == nil {
		writeServiceUnavailable(w, "media")
		return
	}
	embyCfg := s.getConfigRO().Emby
	if !embyCfg.Enabled || strings.TrimSpace(embyCfg.Host) == "" || strings.TrimSpace(embyCfg.APIKey) == "" {
		writeOK(w, map[string]any{
			"configured": false,
			"users":      []model.EmbyUserInfo{},
		})
		return
	}
	syncSvc, ok := s.deps.Media.(MediaEmbyWatchSyncService)
	if !ok {
		writeOK(w, map[string]any{
			"configured": false,
			"users":      []model.EmbyUserInfo{},
		})
		return
	}
	users, err := syncSvc.ListEmbyUsers(r.Context())
	if err != nil {
		writeError(w, http.StatusBadGateway, fmt.Sprintf("list emby users failed: %v", err))
		return
	}
	if users == nil {
		users = []model.EmbyUserInfo{}
	}
	writeOK(w, map[string]any{
		"configured": true,
		"users":      users,
	})
}

func (s *Server) handleMediaSyncEmbyWatch(w http.ResponseWriter, r *http.Request) {
	if s.deps.Media == nil {
		writeServiceUnavailable(w, "media")
		return
	}
	syncSvc, ok := s.deps.Media.(MediaEmbyWatchSyncService)
	if !ok {
		writeServiceUnavailable(w, "emby_watch_sync")
		return
	}
	embyCfg := s.getConfigRO().Emby
	if !embyCfg.Enabled || strings.TrimSpace(embyCfg.Host) == "" || strings.TrimSpace(embyCfg.APIKey) == "" {
		writeError(w, http.StatusBadRequest, "Emby 尚未启用或未配置地址与 API Key，请先在「系统配置 → 外部兼容」中填写 Emby 连接信息")
		return
	}
	var req struct {
		EmbyUserID string `json:"emby_user_id"`
		ProfileID  string `json:"profile_id"`
	}
	if err := decodeOptionalJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid emby watch sync payload: %v", err))
		return
	}
	embyUserID := strings.TrimSpace(req.EmbyUserID)
	if embyUserID == "" {
		embyUserID = strings.TrimSpace(r.URL.Query().Get("emby_user_id"))
	}
	profileID := strings.TrimSpace(req.ProfileID)
	if profileID == "" {
		profileID = mediaProfileFromQuery(r)
	}

	clearWriteDeadline(w)
	res, err := syncSvc.SyncEmbyWatchHistory(r.Context(), embyUserID, profileID)
	if err != nil {
		writeError(w, http.StatusBadGateway, fmt.Sprintf("sync emby watch history failed: %v", err))
		return
	}
	if res != nil && res.Updated > 0 {
		s.invalidateDashboardCache()
	}
	writeOK(w, res)
}

func (s *Server) handleMediaListProfiles(w http.ResponseWriter, r *http.Request) {
	if s.deps.Media == nil {
		writeServiceUnavailable(w, "media")
		return
	}
	profiles, err := s.deps.Media.ListProfiles()
	if err != nil {
		writeError(w, http.StatusInternalServerError, fmt.Sprintf("list media profiles failed: %v", err))
		return
	}
	if profiles == nil {
		profiles = []model.MediaProfile{}
	}
	writeOK(w, profiles)
}

func (s *Server) handleMediaSaveProfile(w http.ResponseWriter, r *http.Request) {
	if s.deps.Media == nil {
		writeServiceUnavailable(w, "media")
		return
	}
	var p model.MediaProfile
	if err := decodeJSON(r, &p); err != nil {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid profile payload: %v", err))
		return
	}
	p.Name = strings.TrimSpace(p.Name)
	if p.Name == "" {
		writeError(w, http.StatusBadRequest, "profile name is required")
		return
	}
	if err := s.deps.Media.SaveProfile(&p); err != nil {
		writeError(w, http.StatusInternalServerError, fmt.Sprintf("save profile failed: %v", err))
		return
	}
	writeOK(w, p)
}

func (s *Server) handleMediaDeleteProfile(w http.ResponseWriter, r *http.Request) {
	if s.deps.Media == nil {
		writeServiceUnavailable(w, "media")
		return
	}
	id := strings.TrimSpace(r.PathValue("id"))
	if id == "" || id == "default" {
		writeError(w, http.StatusBadRequest, "cannot delete default or empty profile")
		return
	}
	if err := s.deps.Media.DeleteProfile(id); err != nil {
		lower := strings.ToLower(err.Error())
		if strings.Contains(lower, "default") || strings.Contains(lower, "cannot delete") {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		if isNotFoundError(err) {
			writeError(w, http.StatusNotFound, fmt.Sprintf("profile %q not found", id))
			return
		}
		writeError(w, http.StatusInternalServerError, fmt.Sprintf("delete profile failed: %v", err))
		return
	}
	writeOK(w, map[string]any{"deleted": true, "id": id})
}

func (s *Server) handleMediaListCollections(w http.ResponseWriter, r *http.Request) {
	if s.deps.Media == nil {
		writeServiceUnavailable(w, "media")
		return
	}
	cols, err := s.deps.Media.ListCollections(mediaProfileFromQuery(r))
	if err != nil {
		writeError(w, http.StatusInternalServerError, fmt.Sprintf("list collections failed: %v", err))
		return
	}
	if cols == nil {
		cols = []model.MediaCollection{}
	}
	writeOKWithETag(w, r, cols)
}

func (s *Server) handleMediaGetCollection(w http.ResponseWriter, r *http.Request) {
	if s.deps.Media == nil {
		writeServiceUnavailable(w, "media")
		return
	}
	id := strings.TrimSpace(r.PathValue("id"))
	if id == "" {
		writeError(w, http.StatusBadRequest, "collection id is required")
		return
	}
	col, err := s.deps.Media.GetCollection(id, mediaProfileFromQuery(r))
	if err != nil {
		if isNotFoundError(err) {
			writeError(w, http.StatusNotFound, fmt.Sprintf("collection %q not found", id))
			return
		}
		writeError(w, http.StatusInternalServerError, fmt.Sprintf("load collection failed: %v", err))
		return
	}
	writeOK(w, col)
}

func (s *Server) handleMediaSaveCollection(w http.ResponseWriter, r *http.Request) {
	if s.deps.Media == nil {
		writeServiceUnavailable(w, "media")
		return
	}
	var req struct {
		ID       string   `json:"id"`
		Name     string   `json:"name"`
		Kind     string   `json:"kind"`
		Overview string   `json:"overview"`
		RuleJSON string   `json:"rule_json"`
		ItemIDs  []string `json:"item_ids"`
	}
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid collection payload: %v", err))
		return
	}
	req.ID = strings.TrimSpace(req.ID)
	req.Name = strings.TrimSpace(req.Name)
	if strings.HasPrefix(req.ID, "smart:") {
		writeError(w, http.StatusBadRequest, "cannot modify built-in smart collection")
		return
	}
	if req.Name == "" {
		writeError(w, http.StatusBadRequest, "collection name is required")
		return
	}
	saved, err := s.deps.Media.SaveCollection(&model.MediaCollection{
		ID:       req.ID,
		Name:     req.Name,
		Kind:     strings.TrimSpace(req.Kind),
		Overview: strings.TrimSpace(req.Overview),
		RuleJSON: strings.TrimSpace(req.RuleJSON),
	}, req.ItemIDs)
	if err != nil {
		writeError(w, http.StatusInternalServerError, fmt.Sprintf("save collection failed: %v", err))
		return
	}
	writeOK(w, saved)
}

func (s *Server) handleMediaAddCollectionItems(w http.ResponseWriter, r *http.Request) {
	if s.deps.Media == nil {
		writeServiceUnavailable(w, "media")
		return
	}
	id := strings.TrimSpace(r.PathValue("id"))
	if id == "" || strings.HasPrefix(id, "smart:") {
		writeError(w, http.StatusBadRequest, "invalid or built-in smart collection id")
		return
	}
	var req struct {
		ItemID  string   `json:"item_id"`
		ItemIDs []string `json:"item_ids"`
	}
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid collection items payload: %v", err))
		return
	}
	toAdd := make([]string, 0, len(req.ItemIDs)+1)
	if v := strings.TrimSpace(req.ItemID); v != "" {
		toAdd = append(toAdd, v)
	}
	for _, v := range req.ItemIDs {
		if trimmed := strings.TrimSpace(v); trimmed != "" {
			toAdd = append(toAdd, trimmed)
		}
	}
	if len(toAdd) == 0 {
		writeError(w, http.StatusBadRequest, "item_id or item_ids is required")
		return
	}
	if sec, ok := s.deps.Media.(MediaSecurityService); ok {
		seen := make(map[string]struct{}, len(toAdd))
		for _, itemID := range toAdd {
			if _, dup := seen[itemID]; dup {
				continue
			}
			seen[itemID] = struct{}{}
			if err := sec.AddItemToCollection(id, itemID); err != nil {
				if isNotFoundError(err) {
					writeError(w, http.StatusNotFound, fmt.Sprintf("collection %q not found", id))
					return
				}
				if strings.Contains(strings.ToLower(err.Error()), "smart") {
					writeError(w, http.StatusBadRequest, err.Error())
					return
				}
				writeError(w, http.StatusInternalServerError, fmt.Sprintf("update collection items failed: %v", err))
				return
			}
		}
		updated, err := s.deps.Media.GetCollection(id, mediaProfileFromQuery(r))
		if err != nil {
			if isNotFoundError(err) {
				writeError(w, http.StatusNotFound, fmt.Sprintf("collection %q not found", id))
				return
			}
			writeError(w, http.StatusInternalServerError, fmt.Sprintf("load collection failed: %v", err))
			return
		}
		writeOK(w, updated)
		return
	}
	existing, err := s.deps.Media.GetCollection(id, "default")
	if err != nil {
		if isNotFoundError(err) {
			writeError(w, http.StatusNotFound, fmt.Sprintf("collection %q not found", id))
			return
		}
		writeError(w, http.StatusInternalServerError, fmt.Sprintf("load collection failed: %v", err))
		return
	}
	if existing.Kind == "smart" {
		writeError(w, http.StatusBadRequest, "cannot modify built-in smart collection")
		return
	}

	seen := make(map[string]struct{}, len(existing.Items)+len(toAdd))
	merged := make([]string, 0, len(existing.Items)+len(toAdd))
	for _, it := range existing.Items {
		if it.ID == "" {
			continue
		}
		if _, dup := seen[it.ID]; dup {
			continue
		}
		seen[it.ID] = struct{}{}
		merged = append(merged, it.ID)
	}
	for _, itemID := range toAdd {
		if _, dup := seen[itemID]; dup {
			continue
		}
		seen[itemID] = struct{}{}
		merged = append(merged, itemID)
	}

	updated, err := s.deps.Media.SaveCollection(existing, merged)
	if err != nil {
		writeError(w, http.StatusInternalServerError, fmt.Sprintf("update collection items failed: %v", err))
		return
	}
	writeOK(w, updated)
}

func (s *Server) handleMediaDeleteCollection(w http.ResponseWriter, r *http.Request) {
	if s.deps.Media == nil {
		writeServiceUnavailable(w, "media")
		return
	}
	id := strings.TrimSpace(r.PathValue("id"))
	if id == "" || strings.HasPrefix(id, "smart:") {
		writeError(w, http.StatusBadRequest, "cannot delete built-in smart or empty collection")
		return
	}
	if err := s.deps.Media.DeleteCollection(id); err != nil {
		if isNotFoundError(err) {
			writeError(w, http.StatusNotFound, fmt.Sprintf("collection %q not found", id))
			return
		}
		writeError(w, http.StatusInternalServerError, fmt.Sprintf("delete collection failed: %v", err))
		return
	}
	writeOK(w, map[string]any{"deleted": true, "id": id})
}

// --- Binary Streaming, HLS, Subtitles, Artwork, M3U & Callback Handlers ---

func (s *Server) handleMediaStream(w http.ResponseWriter, r *http.Request) {
	if s.deps.Media == nil {
		http.Error(w, "media service is not configured", http.StatusServiceUnavailable)
		return
	}
	fileID := strings.TrimSpace(r.PathValue("fileID"))
	if fileID == "" {
		http.Error(w, "file id is required", http.StatusBadRequest)
		return
	}
	s.deps.Media.ServeDirectStream(w, r, fileID)
}

func (s *Server) handleMediaRemux(w http.ResponseWriter, r *http.Request) {
	if s.deps.Media == nil {
		http.Error(w, "media service is not configured", http.StatusServiceUnavailable)
		return
	}
	sec, ok := s.deps.Media.(MediaSecurityService)
	if !ok {
		http.Error(w, "remux streaming is not supported", http.StatusServiceUnavailable)
		return
	}
	fileID := trimRemuxFileID(r.PathValue("fileID"))
	if fileID == "" {
		http.Error(w, "file id is required", http.StatusBadRequest)
		return
	}
	audioIdx := 0
	rawAudio := strings.TrimSpace(r.URL.Query().Get("audio"))
	if rawAudio == "" {
		rawAudio = strings.TrimSpace(r.URL.Query().Get("audio_index"))
	}
	if rawAudio != "" {
		if v, err := strconv.Atoi(rawAudio); err == nil && v >= 0 {
			audioIdx = v
		}
	}
	var startSec float64
	if rawStart := strings.TrimSpace(r.URL.Query().Get("start")); rawStart != "" {
		if v, err := strconv.ParseFloat(rawStart, 64); err == nil && !math.IsNaN(v) && !math.IsInf(v, 0) && v > 0 {
			startSec = v
		}
	}
	sec.ServeRemuxStream(w, r, fileID, audioIdx, startSec)
}

func (s *Server) handleMediaHLSPlaylist(w http.ResponseWriter, r *http.Request) {
	if s.deps.Media == nil {
		http.Error(w, "media service is not configured", http.StatusServiceUnavailable)
		return
	}
	fileID := strings.TrimSpace(r.PathValue("fileID"))
	if fileID == "" {
		http.Error(w, "file id is required", http.StatusBadRequest)
		return
	}
	audioIdx := 0
	rawAudio := strings.TrimSpace(r.URL.Query().Get("audio"))
	if rawAudio == "" {
		rawAudio = strings.TrimSpace(r.URL.Query().Get("audio_index"))
	}
	if rawAudio != "" {
		if v, err := strconv.Atoi(rawAudio); err == nil && v >= 0 {
			audioIdx = v
		}
	}
	token := strings.TrimSpace(r.URL.Query().Get("token"))
	s.deps.Media.ServeHLSPlaylist(w, r, fileID, audioIdx, token)
}

func (s *Server) handleMediaHLSSegment(w http.ResponseWriter, r *http.Request) {
	if s.deps.Media == nil {
		http.Error(w, "media service is not configured", http.StatusServiceUnavailable)
		return
	}
	fileID := strings.TrimSpace(r.PathValue("fileID"))
	sessionID := strings.TrimSpace(r.PathValue("sessionID"))
	filename := strings.TrimSpace(r.PathValue("filename"))
	if fileID != "" {
		sec, ok := s.deps.Media.(MediaSecurityService)
		if !ok || !sec.SessionBelongsToFile(sessionID, fileID) {
			http.Error(w, "forbidden: HLS session does not belong to requested file", http.StatusForbidden)
			return
		}
	}
	s.deps.Media.ServeHLSSegment(w, r, sessionID, filename)
}

func (s *Server) handleMediaSubtitleVTT(w http.ResponseWriter, r *http.Request) {
	if s.deps.Media == nil {
		http.Error(w, "media service is not configured", http.StatusServiceUnavailable)
		return
	}
	subID := strings.TrimSpace(r.PathValue("subID"))
	if subID == "" {
		http.Error(w, "subtitle id is required", http.StatusBadRequest)
		return
	}
	s.deps.Media.ServeSubtitleVTT(w, r, subID, parseSubtitleEffectiveOffsetMS(r))
}

func (s *Server) handleMediaSubtitleRaw(w http.ResponseWriter, r *http.Request) {
	if s.deps.Media == nil {
		http.Error(w, "media service is not configured", http.StatusServiceUnavailable)
		return
	}
	subID := strings.TrimSpace(r.PathValue("subID"))
	if subID == "" {
		http.Error(w, "subtitle id is required", http.StatusBadRequest)
		return
	}
	s.deps.Media.ServeSubtitleRaw(w, r, subID)
}

func (s *Server) handleMediaSubtitleSuffix(w http.ResponseWriter, r *http.Request) {
	if s.deps.Media == nil {
		http.Error(w, "media service is not configured", http.StatusServiceUnavailable)
		return
	}
	subFile := strings.TrimSpace(r.PathValue("subFile"))
	switch {
	case strings.HasSuffix(subFile, ".vtt"):
		subID := strings.TrimSuffix(subFile, ".vtt")
		if subID == "" {
			http.NotFound(w, r)
			return
		}
		s.deps.Media.ServeSubtitleVTT(w, r, subID, parseSubtitleEffectiveOffsetMS(r))
	case strings.HasSuffix(subFile, ".raw"):
		subID := strings.TrimSuffix(subFile, ".raw")
		if subID == "" {
			http.NotFound(w, r)
			return
		}
		s.deps.Media.ServeSubtitleRaw(w, r, subID)
	default:
		http.NotFound(w, r)
	}
}

func parseSubtitleOffsetMS(r *http.Request) int64 {
	raw := strings.TrimSpace(r.URL.Query().Get("offset_ms"))
	if raw == "" {
		return 0
	}
	v, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return 0
	}
	if v > maxSubtitleOffsetMS {
		return maxSubtitleOffsetMS
	}
	if v < -maxSubtitleOffsetMS {
		return -maxSubtitleOffsetMS
	}
	return v
}

// parseSubtitleStartMS parses the FFmpeg remux -ss seek base offset (?start_ms= or ?start_sec=).
// Unlike the user fine-tune offset_ms, remux start offsets can span an entire movie/episode and
// are NOT clamped to maxSubtitleOffsetMS (±10 min).
func parseSubtitleStartMS(r *http.Request) int64 {
	if r == nil {
		return 0
	}
	q := r.URL.Query()
	if raw := strings.TrimSpace(q.Get("start_ms")); raw != "" {
		if v, err := strconv.ParseInt(raw, 10, 64); err == nil && v > 0 {
			if v > maxCallbackDurationMS {
				return maxCallbackDurationMS
			}
			return v
		}
	}
	if raw := strings.TrimSpace(q.Get("start_sec")); raw != "" {
		if v, err := strconv.ParseFloat(raw, 64); err == nil && !math.IsNaN(v) && !math.IsInf(v, 0) && v > 0 {
			ms := math.Round(v * 1000)
			if ms > maxCallbackDurationMS {
				return maxCallbackDurationMS
			}
			return int64(ms)
		}
	}
	return 0
}

// parseSubtitleEffectiveOffsetMS subtracts the base remux start offset before applying the
// user's fine-tune offset_ms: effective = userOffsetMS - baseStartMS.
func parseSubtitleEffectiveOffsetMS(r *http.Request) int64 {
	return parseSubtitleOffsetMS(r) - parseSubtitleStartMS(r)
}

func (s *Server) handleMediaArtwork(w http.ResponseWriter, r *http.Request) {
	if s.deps.Media == nil {
		http.Error(w, "media service is not configured", http.StatusServiceUnavailable)
		return
	}
	itemID := strings.TrimSpace(r.PathValue("itemID"))
	kind := strings.ToLower(strings.TrimSpace(r.PathValue("kind")))
	size := strings.TrimSpace(r.URL.Query().Get("size"))
	if itemID == "" {
		http.Error(w, "media item id is required", http.StatusBadRequest)
		return
	}
	switch kind {
	case "poster", "backdrop", "logo", "still":
	default:
		http.Error(w, "invalid artwork kind", http.StatusBadRequest)
		return
	}
	if size != "" {
		cleanSize, err := media.ValidateArtworkSize(size)
		if err != nil {
			http.Error(w, "invalid artwork size", http.StatusBadRequest)
			return
		}
		size = cleanSize
	}
	s.deps.Media.ServeArtwork(w, r, itemID, kind, size)
}

func (s *Server) handleMediaM3UPlaylist(w http.ResponseWriter, r *http.Request) {
	if s.deps.Media == nil {
		http.Error(w, "media service is not configured", http.StatusServiceUnavailable)
		return
	}
	itemID := strings.TrimSpace(r.PathValue("id"))
	fileID := strings.TrimSpace(r.URL.Query().Get("file_id"))
	s.deps.Media.ServeM3UPlaylist(w, r, itemID, fileID, extractBaseURL(r), mediaProfileFromQuery(r))
}

func (s *Server) handleMediaCallbackProgress(w http.ResponseWriter, r *http.Request) {
	if s.deps.Media == nil {
		writeServiceUnavailable(w, "media")
		return
	}
	q := r.URL.Query()
	itemID := strings.TrimSpace(q.Get("item_id"))
	fileID := strings.TrimSpace(q.Get("file_id"))
	profileID := strings.TrimSpace(q.Get("profile_id"))
	token := strings.TrimSpace(q.Get("token"))

	if itemID == "" {
		writeError(w, http.StatusBadRequest, "item_id is required")
		return
	}

	sec, hasSec := s.deps.Media.(MediaSecurityService)

	if token != "" {
		var tokenOK bool
		if fileID != "" {
			if tokProf, ok := s.deps.Media.VerifyStreamToken(token, fileID); ok {
				if hasSec && !sec.FileBelongsToItem(fileID, itemID) {
					writeError(w, http.StatusForbidden, "forbidden: file_id does not belong to item_id")
					return
				}
				tokenOK = true
				// Always enforce the profile bound to the signed stream token.
				if p := strings.TrimSpace(tokProf); p != "" {
					profileID = p
				} else {
					profileID = "default"
				}
			}
		}
		if !tokenOK && s.deps.Media.VerifyScopeToken(token, "callback", itemID) {
			if fileID != "" && hasSec && !sec.FileBelongsToItem(fileID, itemID) {
				writeError(w, http.StatusForbidden, "forbidden: file_id does not belong to item_id")
				return
			}
			tokenOK = true
		}
		if !tokenOK {
			writeError(w, http.StatusUnauthorized, "unauthorized: invalid or expired callback token")
			return
		}
	} else if fileID != "" && hasSec && !sec.FileBelongsToItem(fileID, itemID) {
		writeError(w, http.StatusForbidden, "forbidden: file_id does not belong to item_id")
		return
	}

	if profileID == "" {
		profileID = "default"
	}

	event := strings.ToLower(strings.TrimSpace(q.Get("event")))
	hasPosMS := strings.TrimSpace(q.Get("position_ms")) != ""
	hasPosSec := strings.TrimSpace(q.Get("position")) != ""
	if !hasPosMS && !hasPosSec && event != "ended" {
		if acceptsHTML(r) {
			http.Redirect(w, r, "/#cinema", http.StatusFound)
			return
		}
		writeOK(w, map[string]any{
			"item_id":    itemID,
			"profile_id": profileID,
			"preserved":  true,
		})
		return
	}

	posMS := parseCallbackDurationMS(q.Get("position_ms"), q.Get("position"))
	durMS := parseCallbackDurationMS(q.Get("duration_ms"), q.Get("duration"))
	if event == "" {
		event = "stop"
	}

	st, err := s.deps.Media.RecordProgress(profileID, itemID, fileID, posMS, durMS, event)
	if err != nil {
		if isNotFoundError(err) {
			writeError(w, http.StatusNotFound, fmt.Sprintf("media item %q not found", itemID))
			return
		}
		writeError(w, http.StatusInternalServerError, fmt.Sprintf("record callback progress failed: %v", err))
		return
	}
	s.invalidateDashboardCache()
	if acceptsHTML(r) {
		http.Redirect(w, r, "/#cinema", http.StatusFound)
		return
	}
	writeOK(w, st)
}

func parseCallbackDurationMS(rawMS, rawSec string) int64 {
	if s := strings.TrimSpace(rawMS); s != "" {
		if v, err := strconv.ParseInt(s, 10, 64); err == nil {
			if v < 0 {
				return 0
			}
			if v > maxCallbackDurationMS {
				return maxCallbackDurationMS
			}
			return v
		}
		if f, err := strconv.ParseFloat(s, 64); err == nil && !math.IsNaN(f) && !math.IsInf(f, 0) && f >= 0 {
			if f > maxCallbackDurationMS {
				return maxCallbackDurationMS
			}
			return int64(math.Round(f))
		}
	}
	if s := strings.TrimSpace(rawSec); s != "" {
		if v, err := strconv.ParseFloat(s, 64); err == nil && !math.IsNaN(v) && !math.IsInf(v, 0) && v >= 0 {
			ms := math.Round(v * 1000)
			if ms > maxCallbackDurationMS {
				return maxCallbackDurationMS
			}
			return int64(ms)
		}
	}
	return 0
}

func (s *Server) handleWebDAV(w http.ResponseWriter, r *http.Request) {
	if s.deps.WebDAV == nil {
		http.Error(w, "webdav service is not configured", http.StatusServiceUnavailable)
		return
	}
	s.deps.WebDAV.ServeHTTP(w, r)
}

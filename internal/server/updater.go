package server

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"velabox/internal/config"
	"velabox/internal/updater"
)

const envAllowWebSelfUpdate = "VELABOX_ALLOW_WEB_SELF_UPDATE"

// UpdateActiveTasksSummary reports live backend background tasks so Web UI confirmation
// never relies on stale unloaded client-side arrays.
type UpdateActiveTasksSummary struct {
	Organizing   int      `json:"organizing"`
	Brushing     int      `json:"brushing"`
	Downloading  int      `json:"downloading"`
	Auditing     int      `json:"auditing"`
	MediaScan    int      `json:"media_scan,omitempty"`
	Transcoding  int      `json:"transcoding,omitempty"`
	Streaming    int      `json:"streaming,omitempty"`
	StorageGuard int      `json:"storage_guard,omitempty"`
	Details      []string `json:"details,omitempty"`
	Total        int      `json:"total"`
}

type systemUpdateStatusResponse struct {
	updater.Snapshot
	ActiveTasks            UpdateActiveTasksSummary `json:"active_tasks"`
	WebSelfUpdateBlockedBy string                   `json:"web_self_update_blocked_reason,omitempty"`
}

type systemUpdateCancelResponse struct {
	systemUpdateStatusResponse
	Canceled bool `json:"canceled"`
}

func (s *Server) decorateUpdateStatus(snap updater.Snapshot) systemUpdateStatusResponse {
	resp := systemUpdateStatusResponse{
		Snapshot:    snap,
		ActiveTasks: s.collectUpdateActiveTasks(),
	}
	if err := s.checkWebSelfUpdateAllowed(); err != nil {
		resp.WebSelfUpdateBlockedBy = err.Error()
	}
	return resp
}

func isActiveDownloadState(st string) bool {
	s := strings.ToLower(strings.TrimSpace(st))
	switch s {
	case "downloading", "forceddl", "metadl", "checkingdl", "checkingup", "allocating", "queueddl":
		return true
	default:
		return strings.Contains(s, "download") || strings.Contains(s, "metadl") || strings.Contains(s, "checking")
	}
}

func (s *Server) collectUpdateActiveTasks() UpdateActiveTasksSummary {
	var summary UpdateActiveTasksSummary

	org := int(s.organizingInFlight.Load())
	if org < 0 {
		org = 0
	}
	if s.deps.Organizer != nil {
		if act, ok := s.deps.Organizer.(OrganizerActivityService); ok {
			if n := act.ActiveRuns(); n > org {
				org = n
			}
		}
	}
	summary.Organizing = org

	if s.deps.EmbyAudit != nil && s.deps.EmbyAudit.GetStatus().Running {
		summary.Auditing = 1
	}

	if s.deps.Brush != nil {
		if bs, ok := s.deps.Brush.(BrushDashboardService); ok {
			if st, err := bs.GetDashboardStats(); err == nil {
				summary.Brushing = st.ActiveTasks
			}
		} else if tasks, err := s.deps.Brush.ListTasks(); err == nil {
			for _, t := range tasks {
				if t.State == "Y" {
					summary.Brushing++
				}
			}
		}
	}

	if s.deps.Download != nil {
		// Prefer recent in-memory qB snapshot (non-blocking) and fall back to local SQLite synced tasks.
		usedCache := false
		s.qbCacheMu.Lock()
		if len(s.qbCacheList) > 0 && time.Since(s.qbCacheAt) <= 30*time.Second {
			usedCache = true
			for _, t := range s.qbCacheList {
				if isActiveDownloadState(t.State) {
					summary.Downloading++
				}
			}
		}
		s.qbCacheMu.Unlock()

		if !usedCache {
			if tasks, err := s.deps.Download.ListSyncedTasks(200); err == nil {
				for _, t := range tasks {
					if isActiveDownloadState(t.State) {
						summary.Downloading++
					}
				}
			}
		}
	}

	if s.deps.Media != nil {
		if s.deps.Media.GetScanStatus().Running {
			summary.MediaScan = 1
			summary.Details = append(summary.Details, "媒体库扫描进行中")
		}
		caps := s.deps.Media.Capabilities()
		if caps.ActiveTranscodes > 0 {
			summary.Transcoding = caps.ActiveTranscodes
			summary.Details = append(summary.Details, "内置影院转码会话进行中")
		}
		if caps.ActiveStreams > 0 {
			summary.Streaming = caps.ActiveStreams
			summary.Details = append(summary.Details, "内置影院视频播放进行中")
		}
	}

	if s.deps.StorageGuard != nil {
		sgCtx, sgCancel := context.WithTimeout(context.Background(), 2*time.Second)
		sgStatus, sgErr := s.getStorageStatusCached(sgCtx, false)
		sgCancel()
		if sgErr == nil && sgStatus.Running {
			summary.StorageGuard = 1
			summary.Details = append(summary.Details, "磁盘空间守卫清理进行中")
		}
	}

	summary.Total = summary.Organizing + summary.Brushing + summary.Downloading + summary.Auditing +
		summary.MediaScan + summary.Transcoding + summary.Streaming + summary.StorageGuard
	return summary
}

func isLoopbackListenHost(host string) bool {
	h := strings.TrimSpace(host)
	if h == "" {
		return false
	}
	if strings.HasPrefix(h, "[") && strings.HasSuffix(h, "]") {
		h = h[1 : len(h)-1]
	}
	if strings.EqualFold(h, "localhost") {
		return true
	}
	if ip := net.ParseIP(h); ip != nil {
		return ip.IsLoopback()
	}
	return false
}

func (s *Server) checkWebSelfUpdateAllowed() error {
	if s.cfgMgr == nil {
		return nil
	}
	if s.cfgMgr.APIKey() != "" {
		return nil
	}
	host := strings.TrimSpace(s.getConfigRO().Server.Host)
	if isLoopbackListenHost(host) {
		return nil
	}
	if v := strings.TrimSpace(os.Getenv(envAllowWebSelfUpdate)); strings.EqualFold(v, "true") || v == "1" {
		return nil
	}
	listenLabel := host
	if listenLabel == "" {
		listenLabel = "0.0.0.0"
	}
	return fmt.Errorf("出于安全限制，当前服务监听非本机地址（%s）且未配置 server.api_key，已禁止通过 Web 接口执行在线更新。请先在「基础服务」中设置 server.api_key，或改用命令行 / Docker 方式升级；如确认局域网受信任，可显式设置环境变量 %s=true 后重启生效。", listenLabel, envAllowWebSelfUpdate)
}

func canonicalHostPort(scheme, hostport string) string {
	hp := strings.ToLower(strings.TrimSpace(hostport))
	if hp == "" {
		return ""
	}
	h, p, err := net.SplitHostPort(hp)
	if err != nil {
		// No explicit port; strip IPv6 brackets if any.
		h = strings.TrimPrefix(strings.TrimSuffix(hp, "]"), "[")
		return h
	}
	if (scheme == "http" && p == "80") || (scheme == "https" && p == "443") {
		return h
	}
	if strings.Contains(h, ":") {
		return "[" + h + "]:" + p
	}
	return h + ":" + p
}

func validateSameOrigin(r *http.Request) error {
	if sfs := strings.ToLower(strings.TrimSpace(r.Header.Get("Sec-Fetch-Site"))); sfs != "" {
		if sfs != "same-origin" && sfs != "none" {
			return fmt.Errorf("forbidden: cross-origin request blocked (Sec-Fetch-Site: %s)", sfs)
		}
	}
	if origin := strings.TrimSpace(r.Header.Get("Origin")); origin != "" {
		if strings.EqualFold(origin, "null") {
			return errors.New("forbidden: null Origin header is not permitted for mutating requests")
		}
		u, err := url.Parse(origin)
		if err != nil || u.Host == "" {
			return errors.New("forbidden: malformed Origin header")
		}
		scheme := strings.ToLower(strings.TrimSpace(u.Scheme))
		if scheme != "http" && scheme != "https" {
			return fmt.Errorf("forbidden: unsupported Origin scheme %q", u.Scheme)
		}
		if r.TLS != nil && scheme != "https" {
			return errors.New("forbidden: non-HTTPS Origin rejected on TLS endpoint")
		}
		reqHost := strings.TrimSpace(r.Host)
		if reqHost == "" {
			return errors.New("forbidden: missing Host header for Origin validation")
		}
		if canonicalHostPort(scheme, u.Host) != canonicalHostPort(scheme, reqHost) {
			return fmt.Errorf("forbidden: cross-origin request from %q rejected (expected host %q)", origin, reqHost)
		}
	}
	return nil
}

func validateUpdateSameOrigin(r *http.Request) error {
	return validateSameOrigin(r)
}

func (s *Server) handleSystemUpdateStatus(w http.ResponseWriter, r *http.Request) {
	if s.deps.Updater == nil {
		writeServiceUnavailable(w, "updater")
		return
	}
	writeOK(w, s.decorateUpdateStatus(s.deps.Updater.Status()))
}

func (s *Server) handleSystemUpdateCheck(w http.ResponseWriter, r *http.Request) {
	if s.deps.Updater == nil {
		writeServiceUnavailable(w, "updater")
		return
	}
	if err := validateUpdateSameOrigin(r); err != nil {
		writeError(w, http.StatusForbidden, err.Error())
		return
	}
	snap, err := s.deps.Updater.Check(r.Context())
	if err != nil {
		writeError(w, mapUpdaterErrorStatus(err), fmt.Sprintf("check update failed: %v", err))
		return
	}
	writeOK(w, s.decorateUpdateStatus(snap))
}

func (s *Server) handleSystemUpdateApply(w http.ResponseWriter, r *http.Request) {
	if s.deps.Updater == nil {
		writeServiceUnavailable(w, "updater")
		return
	}
	if err := validateUpdateSameOrigin(r); err != nil {
		writeError(w, http.StatusForbidden, err.Error())
		return
	}
	if err := s.checkWebSelfUpdateAllowed(); err != nil {
		writeError(w, http.StatusForbidden, err.Error())
		return
	}
	var req struct {
		Restart *bool `json:"restart"`
		Async   bool  `json:"async"`
	}
	if err := decodeOptionalJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid update apply payload: %v", err))
		return
	}
	if parseQueryBool(r, "async") {
		req.Async = true
	}
	restart := true
	if req.Restart != nil {
		restart = *req.Restart
	}

	if req.Async {
		if asyncSvc, ok := s.deps.Updater.(UpdaterAsyncService); ok {
			snap, err := asyncSvc.StartApplyAsync(restart)
			if err != nil {
				writeError(w, mapUpdaterErrorStatus(err), fmt.Sprintf("start update failed: %v", err))
				return
			}
			writeJSON(w, http.StatusAccepted, APIResponse{
				Code:    0,
				Message: "accepted",
				Data:    s.decorateUpdateStatus(snap),
			})
			return
		}
	}

	snap, err := s.deps.Updater.ApplyUpdate(r.Context(), restart)
	if err != nil {
		writeError(w, mapUpdaterErrorStatus(err), fmt.Sprintf("apply update failed: %v", err))
		return
	}
	writeOK(w, s.decorateUpdateStatus(snap))
}

func (s *Server) handleSystemUpdateCancel(w http.ResponseWriter, r *http.Request) {
	if s.deps.Updater == nil {
		writeServiceUnavailable(w, "updater")
		return
	}
	if err := validateUpdateSameOrigin(r); err != nil {
		writeError(w, http.StatusForbidden, err.Error())
		return
	}
	cancelSvc, ok := s.deps.Updater.(UpdaterCancelService)
	if !ok {
		writeError(w, http.StatusNotImplemented, "updater does not support cancel")
		return
	}
	snap, canceled := cancelSvc.CancelApply()
	writeOK(w, systemUpdateCancelResponse{
		systemUpdateStatusResponse: s.decorateUpdateStatus(snap),
		Canceled:                   canceled,
	})
}

func (s *Server) handleSystemUpdateSkip(w http.ResponseWriter, r *http.Request) {
	if s.deps.Updater == nil {
		writeServiceUnavailable(w, "updater")
		return
	}
	if err := validateUpdateSameOrigin(r); err != nil {
		writeError(w, http.StatusForbidden, err.Error())
		return
	}
	var req struct {
		Version string `json:"version"`
		Clear   bool   `json:"clear"`
	}
	if err := decodeOptionalJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid update skip payload: %v", err))
		return
	}

	target := ""
	if !req.Clear {
		target = strings.TrimSpace(req.Version)
		if target == "" {
			cur := s.deps.Updater.Status()
			if cur.Latest != nil && strings.TrimSpace(cur.Latest.Version) != "" {
				target = strings.TrimSpace(cur.Latest.Version)
			} else {
				writeError(w, http.StatusBadRequest, "version is required when no latest release is cached")
				return
			}
		}
	}

	snap, err := s.deps.Updater.SkipVersion(target)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if s.cfgMgr != nil {
		if _, mErr := s.cfgMgr.Modify(func(cfg *config.Config) error {
			cfg.AutoUpdate.SkippedVersion = snap.SkippedVersion
			return nil
		}); mErr != nil {
			writeError(w, http.StatusInternalServerError, fmt.Sprintf("persist skipped version failed: %v", mErr))
			return
		}
	}
	writeOK(w, s.decorateUpdateStatus(snap))
}

func mapUpdaterErrorStatus(err error) int {
	switch {
	case errors.Is(err, updater.ErrUpdateInProgress),
		errors.Is(err, updater.ErrNoUpdateAvailable),
		errors.Is(err, updater.ErrPlatformComingSoon),
		errors.Is(err, updater.ErrDockerReadOnly),
		errors.Is(err, updater.ErrNotWritable),
		errors.Is(err, updater.ErrBinaryDeleted),
		errors.Is(err, updater.ErrShutdown):
		return http.StatusConflict
	case errors.Is(err, context.DeadlineExceeded):
		return http.StatusGatewayTimeout
	default:
		return http.StatusBadGateway
	}
}

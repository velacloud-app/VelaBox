package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"velabox/internal/media"
	"velabox/internal/model"
	"velabox/internal/store"
)

func (s *Server) registerVelaPlayRoutes(mux *http.ServeMux) {
	mux.HandleFunc("GET /api/health", s.handleVelaPlayHealth)
	mux.HandleFunc("GET /api/velaplay/watch-status", s.handleVelaPlayWatchStatus)
	mux.HandleFunc("POST /api/velaplay/download/search", s.handleVelaPlayDownloadSearch)
	mux.HandleFunc("GET /api/velaplay/queue", s.handleVelaPlayQueue)
}

func writeRawJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func (s *Server) handleVelaPlayHealth(w http.ResponseWriter, r *http.Request) {
	apiKey := ""
	mediaEnabled := false
	if s.cfgMgr != nil {
		apiKey = s.cfgMgr.APIKey()
		mediaEnabled = s.getConfigRO().Media.Enabled
	}
	authed := apiKey == "" || matchesAnyAPIKey(extractAPIKeyCandidates(r, false), apiKey)

	resp := map[string]any{
		"status":           "ok",
		"service":          "velabox",
		"version":          s.deps.Version,
		"uptime_sec":       int64(time.Since(s.startedAt).Seconds()),
		"time":             time.Now().Format(time.RFC3339),
		"auth_required":    apiKey != "",
		"authenticated":    authed,
		"media_enabled":    mediaEnabled,
		"can_delete_media": mediaEnabled && s.deps.Media != nil,
	}

	if s.deps.Media != nil {
		caps := s.deps.Media.Capabilities()
		resp["webdav_enabled"] = mediaEnabled && caps.WebDAVEnabled
		resp["webdav_path"] = caps.WebDAVPath
		resp["ffmpeg_available"] = caps.FFmpegAvailable
		resp["enable_transcode"] = caps.EnableTranscode
		if authed {
			resp["webdav_auth_mode"] = caps.WebDAVAuthMode
			resp["webdav_username"] = caps.WebDAVUsername
		}
	}

	writeRawJSON(w, http.StatusOK, resp)
}

func normalizeVelaPlayMediaTypeHint(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "movie", "film":
		return "movie"
	case "tv", "series", "show", "anime":
		return "series"
	default:
		return ""
	}
}

func (s *Server) handleVelaPlayWatchStatus(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	doubanID := strings.TrimSpace(q.Get("douban_id"))
	tmdbID := strings.TrimSpace(q.Get("tmdb_id"))
	title := strings.TrimSpace(q.Get("title"))
	mediaTypeHint := normalizeVelaPlayMediaTypeHint(q.Get("media_type"))
	var season int
	if rawSeason := strings.TrimSpace(q.Get("season")); rawSeason != "" {
		if v, err := strconv.Atoi(rawSeason); err == nil && v > 0 {
			season = v
		}
	}

	resp := model.VelaPlayWatchStatus{
		Tracked:         false,
		MissingEpisodes: []int{},
	}

	var matchedSub *model.Subscription
	if s.deps.Subscribe != nil {
		if subs, err := s.deps.Subscribe.List(""); err == nil {
			matchedSub = matchSubscriptionForVelaPlay(subs, doubanID, tmdbID, title, mediaTypeHint, season)
		}
	}

	if matchedSub != nil {
		resp.Tracked = true
		resp.SubscriptionID = matchedSub.ID
		st := mapSubscriptionStateToDoubanStatus(matchedSub.State)
		resp.DoubanStatus = &st
		if id := strings.TrimSpace(matchedSub.DoubanID); id != "" {
			u := "https://movie.douban.com/subject/" + id + "/"
			resp.DoubanURL = &u
		}
		if matchedSub.TotalEpisodes > 0 {
			tot := matchedSub.TotalEpisodes
			resp.TotalEpisodes = &tot
		}
		if len(matchedSub.MissingEpisodes) > 0 {
			missing := append([]int(nil), matchedSub.MissingEpisodes...)
			sort.Ints(missing)
			resp.MissingEpisodes = missing
		}
		if !matchedSub.UpdatedAt.IsZero() {
			ts := matchedSub.UpdatedAt.UTC().Format(time.RFC3339)
			resp.UpdatedAt = &ts
		}
		if resp.TotalEpisodes != nil {
			avail := *resp.TotalEpisodes - len(resp.MissingEpisodes)
			if avail < 0 {
				avail = 0
			}
			resp.AvailableEpisodes = &avail
		}
	} else if doubanID != "" {
		u := "https://movie.douban.com/subject/" + doubanID + "/"
		resp.DoubanURL = &u
	}

	// Enrich with local VelaCinema library availability when Media service is available.
	if s.deps.Media != nil && (title != "" || tmdbID != "" || doubanID != "") {
		profileID := mediaProfileFromQuery(r)
		subTitle := ""
		if matchedSub != nil {
			subTitle = matchedSub.Title
		}
		if matchedItem := s.findVelaPlayMediaItem(profileID, title, subTitle, tmdbID, doubanID, mediaTypeHint, season > 0); matchedItem != nil {
			resp.MediaItemID = matchedItem.ID
			if matchedItem.ItemType == "series" {
				if matchedItem.EpisodeCount > 0 {
					avail := matchedItem.EpisodeCount
					if season > 0 {
						if detail, dErr := s.deps.Media.GetDetail(r.Context(), matchedItem.ID, profileID, extractBaseURL(r)); dErr == nil && detail != nil && len(detail.Episodes) > 0 {
							seasonAvail := 0
							for _, ep := range detail.Episodes {
								if ep.SeasonNumber == season {
									seasonAvail++
								}
							}
							avail = seasonAvail
						}
					}
					resp.AvailableEpisodes = &avail
				}
			} else if resp.AvailableEpisodes == nil {
				one := 1
				resp.AvailableEpisodes = &one
			}
		}
	}

	writeRawJSON(w, http.StatusOK, resp)
}

func (s *Server) findVelaPlayMediaItem(profileID, title, subTitle, tmdbID, doubanID, mediaTypeHint string, preferSeries bool) *model.MediaItem {
	if s == nil || s.deps.Media == nil {
		return nil
	}
	matchTitle := title
	if matchTitle == "" {
		matchTitle = subTitle
	}
	itemTypeFilter := mediaTypeHint // "", "movie", or "series"

	tryKeyword := func(kw string) *model.MediaItem {
		kw = strings.TrimSpace(kw)
		if kw == "" {
			return nil
		}
		items, _, err := s.deps.Media.QueryItems(store.MediaItemQuery{
			ItemType:  itemTypeFilter,
			Keyword:   kw,
			ProfileID: profileID,
			Limit:     24,
		})
		if err != nil || len(items) == 0 {
			return nil
		}
		return matchMediaItemForVelaPlay(items, doubanID, tmdbID, matchTitle, mediaTypeHint, preferSeries)
	}

	if matchTitle != "" {
		if m := tryKeyword(matchTitle); m != nil {
			return m
		}
	}
	if tmdbID != "" {
		if m := tryKeyword(tmdbID); m != nil {
			return m
		}
	}
	if doubanID != "" {
		if m := tryKeyword(doubanID); m != nil {
			return m
		}
		// Fallback for in-memory CatalogSnapshot when douban_id is not indexed in searchLower.
		const pageSize = 500
		const maxScan = 5000
		var candidates []model.MediaItem
		for offset := 0; offset < maxScan; offset += pageSize {
			items, total, err := s.deps.Media.QueryItems(store.MediaItemQuery{
				ItemType:  itemTypeFilter,
				ProfileID: profileID,
				Limit:     pageSize,
				Offset:    offset,
			})
			if err != nil || len(items) == 0 {
				break
			}
			for _, it := range items {
				if strings.TrimSpace(it.DoubanID) == doubanID {
					candidates = append(candidates, it)
				}
			}
			if len(candidates) > 0 || offset+len(items) >= total {
				break
			}
		}
		if len(candidates) > 0 {
			return matchMediaItemForVelaPlay(candidates, doubanID, tmdbID, matchTitle, mediaTypeHint, preferSeries)
		}
	}
	return nil
}

func (s *Server) handleVelaPlayDownloadSearch(w http.ResponseWriter, r *http.Request) {
	if s.deps.Subscribe == nil {
		writeRawJSON(w, http.StatusServiceUnavailable, map[string]any{
			"accepted": false,
			"message":  "VelaBox 订阅服务暂不可用",
		})
		return
	}

	var req model.VelaPlayDownloadRequest
	if err := decodeJSON(r, &req); err != nil {
		writeRawJSON(w, http.StatusBadRequest, map[string]any{
			"accepted": false,
			"message":  fmt.Sprintf("请求参数无效: %v", err),
		})
		return
	}
	req.Title = strings.TrimSpace(req.Title)
	req.DoubanID = strings.TrimSpace(req.DoubanID)
	req.TMDBID = strings.TrimSpace(req.TMDBID)
	req.QualityPreference = strings.TrimSpace(req.QualityPreference)
	if req.Title == "" {
		writeRawJSON(w, http.StatusBadRequest, map[string]any{
			"accepted": false,
			"message":  "影片标题不能为空",
		})
		return
	}

	season := 0
	if req.Season != nil && *req.Season > 0 {
		season = *req.Season
	}
	mediaTypeHint := normalizeVelaPlayMediaTypeHint(req.MediaType)
	mediaType := model.MediaTypeMovie
	switch strings.ToLower(strings.TrimSpace(req.MediaType)) {
	case "tv", "series", "show":
		mediaType = model.MediaTypeTV
	case "anime":
		mediaType = model.MediaTypeAnime
	case "movie", "film":
		mediaType = model.MediaTypeMovie
	default:
		if season > 0 || len(req.Episodes) > 0 {
			mediaType = model.MediaTypeTV
		}
	}

	var matched *model.Subscription
	if subs, err := s.deps.Subscribe.List(""); err == nil {
		matched = matchSubscriptionForVelaPlay(subs, req.DoubanID, req.TMDBID, req.Title, mediaTypeHint, season)
	}

	var (
		subID int64
		msg   string
	)
	if matched != nil {
		subID = matched.ID
		updated := *matched
		needsSave := false
		if updated.State != "active" {
			updated.State = "active"
			needsSave = true
		}
		if updated.TMDBID == "" && req.TMDBID != "" {
			updated.TMDBID = req.TMDBID
			needsSave = true
		}
		if updated.DoubanID == "" && req.DoubanID != "" {
			updated.DoubanID = req.DoubanID
			needsSave = true
		}
		if len(req.Episodes) > 0 {
			updated.MissingEpisodes = mergeUniqueEpisodeNums(updated.MissingEpisodes, req.Episodes)
			needsSave = true
		}
		if req.QualityPreference != "" && updated.Quality == "" && updated.Resolution == "" {
			applyQualityPreference(&updated, req.QualityPreference)
			needsSave = true
		}
		if needsSave {
			savedID, err := s.deps.Subscribe.Save(&updated)
			if err != nil {
				writeRawJSON(w, http.StatusInternalServerError, map[string]any{
					"accepted": false,
					"message":  fmt.Sprintf("更新 VelaBox 订阅失败: %v", err),
				})
				return
			}
			if savedID > 0 {
				subID = savedID
			}
		}
		msg = fmt.Sprintf("已在 VelaBox 中触发《%s》的资源检索与补集", updated.Title)
	} else {
		sub := &model.Subscription{
			Title:         req.Title,
			MediaType:     mediaType,
			DoubanID:      req.DoubanID,
			TMDBID:        req.TMDBID,
			Season:        season,
			StartEpisode:  1,
			SearchKeyword: req.Title,
			State:         "active",
			Source:        "manual",
			Note:          "由 VelaPlay 一键推送追更",
		}
		if len(req.Episodes) > 0 {
			sub.MissingEpisodes = mergeUniqueEpisodeNums(nil, req.Episodes)
		}
		applyQualityPreference(sub, req.QualityPreference)
		savedID, err := s.deps.Subscribe.Save(sub)
		if err != nil {
			writeRawJSON(w, http.StatusInternalServerError, map[string]any{
				"accepted": false,
				"message":  fmt.Sprintf("创建 VelaBox 订阅失败: %v", err),
			})
			return
		}
		subID = savedID
		msg = fmt.Sprintf("已将《%s》加入 VelaBox 追更订阅并开始检索", req.Title)
	}

	s.invalidateDashboardCache()

	// Dispatch non-blocking search against VelaBox's subscription engine so VelaPlay gets an immediate ACK.
	if subID > 0 {
		svc := s.deps.Subscribe
		targetID := subID
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			if _, err := svc.SearchOne(ctx, targetID); err != nil {
				slog.Warn("velaplay async subscription search failed", "subscription_id", targetID, "err", err)
			}
		}()
	}

	writeRawJSON(w, http.StatusOK, model.VelaPlayDownloadResponse{
		Accepted:       true,
		TaskID:         fmt.Sprintf("sub-%d", subID),
		Message:        msg,
		SubscriptionID: subID,
	})
}

func (s *Server) handleVelaPlayQueue(w http.ResponseWriter, r *http.Request) {
	if s.deps.Media == nil {
		writeRawJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "media service is not configured"})
		return
	}
	qSvc, ok := s.deps.Media.(MediaVelaPlayQueueService)
	if !ok {
		writeRawJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "velaplay queue is not supported"})
		return
	}
	itemID := strings.TrimSpace(r.URL.Query().Get("item_id"))
	if itemID == "" {
		writeRawJSON(w, http.StatusBadRequest, map[string]any{"error": "item_id is required"})
		return
	}
	profileID := mediaProfileFromQuery(r)
	queue, err := qSvc.BuildVelaPlayQueue(r.Context(), itemID, profileID, extractBaseURL(r))
	if err != nil {
		if isNotFoundError(err) || errors.Is(err, media.ErrNoPlayableFiles) {
			writeRawJSON(w, http.StatusNotFound, map[string]any{"error": err.Error()})
			return
		}
		writeRawJSON(w, http.StatusInternalServerError, map[string]any{"error": fmt.Sprintf("build velaplay queue failed: %v", err)})
		return
	}
	writeRawJSON(w, http.StatusOK, queue)
}

func normalizeVelaPlayMatchKey(s string) string {
	s = strings.ToLower(strings.TrimSpace(s))
	replacer := strings.NewReplacer(" ", "", "-", "", "_", "", ":", "", "：", "", ".", "", "·", "")
	return replacer.Replace(s)
}

func matchSubscriptionForVelaPlay(subs []model.Subscription, doubanID, tmdbID, title, mediaTypeHint string, season int) *model.Subscription {
	if len(subs) == 0 {
		return nil
	}
	normTitle := normalizeVelaPlayMatchKey(title)
	var best *model.Subscription
	bestScore := 0

	for i := range subs {
		sub := &subs[i]
		isSubMovie := sub.MediaType == model.MediaTypeMovie
		if mediaTypeHint == "movie" && !isSubMovie {
			continue
		}
		if mediaTypeHint == "series" && isSubMovie {
			continue
		}
		score := 0
		if doubanID != "" && strings.TrimSpace(sub.DoubanID) == doubanID {
			score += 100
		}
		if tmdbID != "" && strings.TrimSpace(sub.TMDBID) == tmdbID {
			score += 90
		}
		if normTitle != "" {
			if normalizeVelaPlayMatchKey(sub.Title) == normTitle || normalizeVelaPlayMatchKey(sub.OriginalTitle) == normTitle {
				score += 60
			}
		}
		if score == 0 {
			continue
		}
		if season > 0 {
			if isSubMovie {
				score -= 30
			} else if sub.Season > 0 {
				if sub.Season == season {
					score += 20
				} else {
					score -= 30
				}
			}
		}
		if sub.State == "active" {
			score += 5
		}
		if score > bestScore {
			bestScore = score
			cp := *sub
			best = &cp
		}
	}
	return best
}

func matchMediaItemForVelaPlay(items []model.MediaItem, doubanID, tmdbID, title, mediaTypeHint string, preferSeries bool) *model.MediaItem {
	if len(items) == 0 {
		return nil
	}
	normTitle := normalizeVelaPlayMatchKey(title)
	var best *model.MediaItem
	bestScore := 0
	for i := range items {
		it := &items[i]
		if it.ItemType != "series" && it.ItemType != "movie" {
			continue
		}
		if mediaTypeHint == "movie" && it.ItemType != "movie" {
			continue
		}
		if mediaTypeHint == "series" && it.ItemType != "series" {
			continue
		}
		score := 0
		if doubanID != "" && strings.TrimSpace(it.DoubanID) == doubanID {
			score += 110
		}
		if tmdbID != "" && strings.TrimSpace(it.TMDBID) == tmdbID {
			score += 100
		}
		if normTitle != "" {
			if normalizeVelaPlayMatchKey(it.Title) == normTitle || normalizeVelaPlayMatchKey(it.OriginalTitle) == normTitle {
				score += 60
			}
		}
		if score == 0 {
			continue
		}
		if preferSeries {
			if it.ItemType == "series" {
				score += 25
			} else {
				score -= 25
			}
		}
		if score > bestScore {
			bestScore = score
			cp := *it
			best = &cp
		}
	}
	return best
}

func mapSubscriptionStateToDoubanStatus(state string) string {
	switch strings.ToLower(strings.TrimSpace(state)) {
	case "completed":
		return "completed"
	case "paused":
		return "paused"
	default:
		return "watching"
	}
}

func applyQualityPreference(sub *model.Subscription, pref string) {
	if sub == nil || pref == "" {
		return
	}
	upper := strings.ToUpper(pref)
	switch {
	case strings.Contains(upper, "2160") || strings.Contains(upper, "4K") || strings.Contains(upper, "UHD"):
		sub.Resolution = "2160p"
	case strings.Contains(upper, "1080"):
		sub.Resolution = "1080p"
	case strings.Contains(upper, "720"):
		sub.Resolution = "720p"
	}
	switch {
	case strings.Contains(upper, "REMUX"):
		sub.Quality = "REMUX"
	case strings.Contains(upper, "BLURAY") || strings.Contains(upper, "BLU-RAY"):
		sub.Quality = "BluRay"
	case strings.Contains(upper, "WEB"):
		sub.Quality = "WEB-DL"
	}
}

func mergeUniqueEpisodeNums(base, extra []int) []int {
	seen := make(map[int]struct{}, len(base)+len(extra))
	out := make([]int, 0, len(base)+len(extra))
	for _, n := range base {
		if n <= 0 {
			continue
		}
		if _, dup := seen[n]; dup {
			continue
		}
		seen[n] = struct{}{}
		out = append(out, n)
	}
	for _, n := range extra {
		if n <= 0 {
			continue
		}
		if _, dup := seen[n]; dup {
			continue
		}
		seen[n] = struct{}{}
		out = append(out, n)
	}
	sort.Ints(out)
	return out
}

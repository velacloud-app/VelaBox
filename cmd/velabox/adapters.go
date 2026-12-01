package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"time"

	"velabox/internal/ai"
	"velabox/internal/brush"
	"velabox/internal/config"
	"velabox/internal/douban"
	"velabox/internal/download"
	"velabox/internal/emby"
	"velabox/internal/embyaudit"
	"velabox/internal/model"
	"velabox/internal/mteam"
	"velabox/internal/organizer"
	"velabox/internal/qb"
	"velabox/internal/server"
	"velabox/internal/store"
	"velabox/internal/subscribe"
)

// --- Adapter: *qb.Client -> brush.QBClient (+ ResumeTorrents for fraction download) ---

type brushQBAdapter struct {
	client   *qb.Client
	cfgMgr   *config.Manager
	onMutate func()
}

func (a *brushQBAdapter) MapPath(qbPath string) (string, error) {
	if a.cfgMgr == nil {
		return qbPath, nil
	}
	return qb.MapToContainerPath(qbPath, a.cfgMgr.ReadOnly().QBittorrent.PathMappings)
}

func (a *brushQBAdapter) notifyMutate() {
	if a.onMutate != nil {
		a.onMutate()
	}
}

func (a *brushQBAdapter) ListTorrents(ctx context.Context, hashes []string, category string, tag string) ([]model.QBTorrent, error) {
	return a.client.ListTorrents(ctx, hashes, category, tag)
}

func (a *brushQBAdapter) GetTorrentFiles(ctx context.Context, hash string) ([]model.QBTorrentFile, error) {
	return a.client.GetTorrentFiles(ctx, hash)
}

func (a *brushQBAdapter) AddTorrentFile(ctx context.Context, filename string, data []byte, savePath, category, tags string, paused bool, upLimitKB, dlLimitKB int64) error {
	err := a.client.AddTorrentFile(ctx, filename, data, qb.AddOptions{
		SavePath:  savePath,
		Category:  category,
		Tags:      tags,
		Paused:    paused,
		UpLimitKB: upLimitKB,
		DLLimitKB: dlLimitKB,
	})
	if err == nil {
		a.notifyMutate()
	}
	return err
}

func (a *brushQBAdapter) AddTorrentURL(ctx context.Context, url, savePath, category, tags string, paused bool, upLimitKB, dlLimitKB int64) error {
	err := a.client.AddTorrentURL(ctx, url, qb.AddOptions{
		SavePath:  savePath,
		Category:  category,
		Tags:      tags,
		Paused:    paused,
		UpLimitKB: upLimitKB,
		DLLimitKB: dlLimitKB,
	})
	if err == nil {
		a.notifyMutate()
	}
	return err
}

func (a *brushQBAdapter) SetFilePriority(ctx context.Context, hash string, fileIDs []int, priority int) error {
	return a.client.SetFilePriority(ctx, hash, fileIDs, priority)
}

func (a *brushQBAdapter) SetDownloadLimit(ctx context.Context, hashes []string, limitBytesPerSec int64) error {
	err := a.client.SetDownloadLimit(ctx, hashes, limitBytesPerSec)
	if err == nil {
		a.notifyMutate()
	}
	return err
}

func (a *brushQBAdapter) SetUploadLimit(ctx context.Context, hashes []string, limitBytesPerSec int64) error {
	err := a.client.SetUploadLimit(ctx, hashes, limitBytesPerSec)
	if err == nil {
		a.notifyMutate()
	}
	return err
}

func (a *brushQBAdapter) DeleteTorrents(ctx context.Context, hashes []string, deleteFiles bool) error {
	err := a.client.DeleteTorrents(ctx, hashes, deleteFiles)
	if err == nil {
		a.notifyMutate()
	}
	return err
}

func (a *brushQBAdapter) ResumeTorrents(ctx context.Context, hashes []string) error {
	err := a.client.ResumeTorrents(ctx, hashes)
	if err == nil {
		a.notifyMutate()
	}
	return err
}

func (a *brushQBAdapter) GetVersion(ctx context.Context) (string, error) {
	return a.client.GetVersion(ctx)
}

var _ brush.QBClient = (*brushQBAdapter)(nil)

// --- Adapter: *mteam.Client -> subscribe.MTeamSearcher ---

type subscribeMTeamAdapter struct {
	client *mteam.Client
}

func (a *subscribeMTeamAdapter) Search(ctx context.Context, keyword string, categories []string) ([]model.MTeamTorrent, error) {
	items, _, err := a.client.Search(ctx, mteam.SearchOptions{
		Keyword:    keyword,
		Categories: categories,
		PageNumber: 1,
		PageSize:   100,
	})
	return items, err
}

func (a *subscribeMTeamAdapter) GenDownloadURL(ctx context.Context, torrentIDOrURL string) (string, error) {
	return a.client.GenDownloadURL(ctx, torrentIDOrURL)
}

func (a *subscribeMTeamAdapter) DownloadTorrentBytes(ctx context.Context, downloadURL string) ([]byte, error) {
	return a.client.DownloadTorrentBytes(ctx, downloadURL)
}

var _ subscribe.MTeamSearcher = (*subscribeMTeamAdapter)(nil)

// --- Adapter: *download.Manager -> subscribe.Downloader ---

type subscribeDownloaderAdapter struct {
	mgr *download.Manager
}

func (a *subscribeDownloaderAdapter) SubmitTorrent(ctx context.Context, sub model.Subscription, torrent model.MTeamTorrent, torrentData []byte, downloadURL string) error {
	_, err := a.SubmitTorrentWithResult(ctx, sub, torrent, torrentData, downloadURL)
	return err
}

func (a *subscribeDownloaderAdapter) SubmitTorrentWithResult(ctx context.Context, sub model.Subscription, torrent model.MTeamTorrent, torrentData []byte, downloadURL string) (*model.DownloadTask, error) {
	filename := sanitizeTorrentFilename(torrent.Title, torrent.ID)
	req := download.SubmitRequest{
		URL:         downloadURL,
		Filename:    filename,
		TorrentData: torrentData,
		Source:      "subscribe",
		MediaType:   sub.MediaType,
		Title:       sub.Title,
		Year:        sub.Year,
		TMDBID:      sub.TMDBID,
		DoubanID:    sub.DoubanID,
		Season:      sub.Season,
		Episodes:    formatDownloadEpisodes(sub, torrent),
		IsBrush:     false,
	}
	return a.mgr.Submit(ctx, req)
}

func formatDownloadEpisodes(sub model.Subscription, torrent model.MTeamTorrent) string {
	if sub.MediaType != model.MediaTypeTV && sub.MediaType != model.MediaTypeAnime {
		return ""
	}
	se := subscribe.ParseTorrentSeasonEpisodes(torrent.Title, torrent.SmallDescr)
	prefix := ""
	if sub.Season > 0 {
		prefix = fmt.Sprintf("S%02d", sub.Season)
	}
	if len(se.Episodes) > 0 {
		eps := append([]int(nil), se.Episodes...)
		sort.Ints(eps)
		if len(eps) == 1 {
			return fmt.Sprintf("%sE%02d", prefix, eps[0])
		}
		return fmt.Sprintf("%sE%02d-E%02d", prefix, eps[0], eps[len(eps)-1])
	}
	if se.IsSeasonPack {
		if prefix != "" {
			return prefix + " 全季"
		}
		return "全季"
	}
	if len(sub.MissingEpisodes) > 0 {
		eps := append([]int(nil), sub.MissingEpisodes...)
		sort.Ints(eps)
		if len(eps) == 1 {
			return fmt.Sprintf("%sE%02d", prefix, eps[0])
		}
		return fmt.Sprintf("%sE%02d-E%02d", prefix, eps[0], eps[len(eps)-1])
	}
	return prefix
}

var (
	_ subscribe.Downloader       = (*subscribeDownloaderAdapter)(nil)
	_ subscribe.ResultDownloader = (*subscribeDownloaderAdapter)(nil)
)

// --- Adapter: *qb.Client + *download.Manager -> organizer.QBProvider ---

type organizerQBAdapter struct {
	qbClient *qb.Client
	cfgMgr   *config.Manager
}

func (a *organizerQBAdapter) ListTorrents(ctx context.Context) ([]model.QBTorrent, error) {
	return a.qbClient.ListTorrents(ctx, nil, "", "")
}

func (a *organizerQBAdapter) GetTorrentFiles(ctx context.Context, hash string) ([]model.QBTorrentFile, error) {
	return a.qbClient.GetTorrentFiles(ctx, hash)
}

func (a *organizerQBAdapter) MapPath(qbPath string) (string, error) {
	return qb.MapToContainerPath(qbPath, a.cfgMgr.ReadOnly().QBittorrent.PathMappings)
}

var _ organizer.QBProvider = (*organizerQBAdapter)(nil)

// --- Server Service Adapters ---

type serverMTeamAdapter struct {
	client *mteam.Client
	cfgMgr *config.Manager
}

func (a *serverMTeamAdapter) TestConnection(ctx context.Context) (bool, string, error) {
	return a.client.TestConnection(ctx)
}

// TestWithOverride verifies M-Team connectivity using unsaved domain/api_key/proxy overrides
// from the settings form without persisting secrets or mutating the shared client.
func (a *serverMTeamAdapter) TestWithOverride(ctx context.Context, domain, apiKey, proxy string) (bool, string, error) {
	apiBase := mteam.APIBaseURL(domain)
	parsedBase, err := url.Parse(apiBase)
	if err != nil || (parsedBase.Scheme != "http" && parsedBase.Scheme != "https") || parsedBase.Host == "" {
		return false, "连接失败：M-Team 域名格式无效", fmt.Errorf("invalid mteam domain %q", domain)
	}

	timeoutSec := 15
	ua := "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
	if a.cfgMgr != nil {
		cfg := a.cfgMgr.ReadOnly().MTeam
		if cfg.TimeoutSeconds > 0 {
			timeoutSec = cfg.TimeoutSeconds
		}
		if strings.TrimSpace(cfg.UserAgent) != "" {
			ua = strings.TrimSpace(cfg.UserAgent)
		}
	}

	transport := http.DefaultTransport.(*http.Transport).Clone()
	if proxyStr := strings.TrimSpace(proxy); proxyStr != "" {
		parsedProxy, pErr := url.Parse(proxyStr)
		if pErr != nil || parsedProxy.Host == "" ||
			(parsedProxy.Scheme != "http" && parsedProxy.Scheme != "https" && parsedProxy.Scheme != "socks5" && parsedProxy.Scheme != "socks5h") {
			return false, "连接失败：代理地址格式无效", fmt.Errorf("invalid mteam proxy %q", proxyStr)
		}
		transport.Proxy = func(req *http.Request) (*url.URL, error) {
			if req != nil && req.URL != nil {
				host := strings.ToLower(req.URL.Hostname())
				if host == "127.0.0.1" || host == "localhost" || host == "::1" {
					return nil, nil
				}
			}
			return parsedProxy, nil
		}
	}

	hc := &http.Client{
		Timeout:   time.Duration(timeoutSec) * time.Second,
		Transport: transport,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= 10 {
				return errors.New("stopped after 10 redirects")
			}
			if req != nil && req.URL != nil && !strings.EqualFold(req.URL.Host, parsedBase.Host) {
				req.Header.Del("x-api-key")
			}
			return nil
		},
	}
	defer hc.CloseIdleConnections()

	targetURL := apiBase + "/api/member/profile"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, targetURL, nil)
	if err != nil {
		return false, "连接失败：" + err.Error(), err
	}
	req.Header.Set("User-Agent", ua)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded; charset=UTF-8")
	req.Header.Set("Accept", "application/json")
	if key := strings.TrimSpace(apiKey); key != "" {
		req.Header.Set("x-api-key", key)
	}

	resp, err := hc.Do(req)
	if err != nil {
		return false, "连接失败：" + err.Error(), err
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return false, "连接失败：" + err.Error(), err
	}
	if resp.StatusCode != http.StatusOK {
		return false, fmt.Sprintf("连接失败：%d", resp.StatusCode), nil
	}

	var env struct {
		Code    json.RawMessage `json:"code"`
		Message string          `json:"message"`
		Data    json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(body, &env); err != nil {
		return false, "连接失败：响应解析错误", err
	}
	codeStr := strings.Trim(strings.TrimSpace(string(env.Code)), `"`)
	if codeStr != "" && codeStr != "0" && codeStr != "null" {
		msg := strings.TrimSpace(env.Message)
		if msg == "" {
			msg = "code=" + codeStr
		}
		return false, "连接失败：" + msg, nil
	}
	dataTrim := bytes.TrimSpace(env.Data)
	if len(dataTrim) == 0 || bytes.Equal(dataTrim, []byte("null")) || bytes.Equal(dataTrim, []byte("{}")) {
		return false, "连接失败：未获取到用户信息", nil
	}
	var profile struct {
		Username string `json:"username"`
	}
	if err := json.Unmarshal(dataTrim, &profile); err == nil && strings.TrimSpace(profile.Username) != "" {
		return true, fmt.Sprintf("连接成功 (%s)", strings.TrimSpace(profile.Username)), nil
	}
	return true, "连接成功", nil
}

func (a *serverMTeamAdapter) Search(ctx context.Context, keyword string, categories []string, page int) ([]model.MTeamTorrent, int, error) {
	return a.SearchWithSize(ctx, keyword, categories, page, 100)
}

func (a *serverMTeamAdapter) SearchWithSize(ctx context.Context, keyword string, categories []string, page, pageSize int) ([]model.MTeamTorrent, int, error) {
	if pageSize <= 0 {
		pageSize = 100
	}
	return a.client.Search(ctx, mteam.SearchOptions{
		Keyword:    keyword,
		Categories: categories,
		PageNumber: page,
		PageSize:   pageSize,
	})
}

func (a *serverMTeamAdapter) FetchLargePacks(ctx context.Context, minGB float64, categories []string) ([]model.MTeamTorrent, error) {
	return a.client.FetchLargePacks(ctx, minGB, categories)
}

func (a *serverMTeamAdapter) BuildLargePackRSSXML(torrents []model.MTeamTorrent) ([]byte, error) {
	return a.client.BuildLargePackRSSXML(torrents)
}

func (a *serverMTeamAdapter) GenDownloadURL(ctx context.Context, torrentIDOrURL string) (string, error) {
	return a.client.GenDownloadURL(ctx, torrentIDOrURL)
}

func (a *serverMTeamAdapter) DownloadTorrentBytes(ctx context.Context, downloadURL string) ([]byte, error) {
	return a.client.DownloadTorrentBytes(ctx, downloadURL)
}

type serverBrushAdapter struct {
	engine *brush.Engine
	st     *store.Store
}

func (a *serverBrushAdapter) GetDashboardStats() (server.DashboardBrushStats, error) {
	if a.st == nil {
		return server.DashboardBrushStats{}, fmt.Errorf("store not configured")
	}
	st, err := a.st.GetBrushDashboardStats()
	if err != nil {
		return server.DashboardBrushStats{}, err
	}
	return server.DashboardBrushStats{
		TaskCount:      st.TaskCount,
		ActiveTasks:    st.ActiveTasks,
		ActiveTorrents: st.ActiveTorrents,
		UploadBytes:    st.UploadBytes,
		DownloadBytes:  st.DownloadBytes,
		DownloadCount:  st.DownloadCount,
		RemoveCount:    st.RemoveCount,
	}, nil
}

func (a *serverBrushAdapter) ListTasks() ([]model.BrushTask, error) {
	return a.engine.ListTasks()
}

func (a *serverBrushAdapter) GetTask(id int64) (*model.BrushTask, error) {
	return a.engine.GetTask(id)
}

func (a *serverBrushAdapter) SaveTask(task *model.BrushTask) (int64, error) {
	return a.engine.SaveTask(task)
}

func (a *serverBrushAdapter) DeleteTask(id int64) error {
	return a.engine.DeleteTask(id)
}

func (a *serverBrushAdapter) RunTask(ctx context.Context, taskID int64) (any, error) {
	return a.engine.RunTask(ctx, taskID)
}

func (a *serverBrushAdapter) CheckAndClean(ctx context.Context) (any, error) {
	return a.engine.CheckAndCleanTorrents(ctx)
}

func (a *serverBrushAdapter) ListTorrents(taskID int64) ([]model.BrushTorrent, error) {
	return a.engine.ListTorrents(taskID)
}

func (a *serverBrushAdapter) ListTorrentsDetailed(ctx context.Context, taskID int64, status string, limit int) ([]model.BrushTorrent, error) {
	return a.engine.ListTorrentsDetailed(ctx, taskID, status, limit)
}

func (a *serverBrushAdapter) ListTorrentsDetailedPaged(ctx context.Context, taskID int64, status string, limit, offset int) ([]model.BrushTorrent, int, error) {
	return a.engine.ListTorrentsDetailedPaged(ctx, taskID, status, limit, offset)
}

func (a *serverBrushAdapter) GetStats(ctx context.Context) (*model.BrushStats, error) {
	return a.engine.GetStats(ctx)
}

type serverDownloadAdapter struct {
	mgr      *download.Manager
	qbClient *qb.Client
	st       *store.Store
}

func (a *serverDownloadAdapter) GetStatus(ctx context.Context) (any, error) {
	return a.mgr.GetStatus(ctx)
}

func (a *serverDownloadAdapter) GetTransferSummary(ctx context.Context) (any, error) {
	return a.mgr.GetTransferSummary(ctx)
}

func (a *serverDownloadAdapter) GetDashboardStats() (server.DashboardDownloadStats, error) {
	if a.st == nil {
		return server.DashboardDownloadStats{}, fmt.Errorf("store not configured")
	}
	st, err := a.st.GetDownloadDashboardStats()
	if err != nil {
		return server.DashboardDownloadStats{}, err
	}
	return server.DashboardDownloadStats{
		SyncedTasks:     st.SyncedTasks,
		OrganizedTasks:  st.OrganizedTasks,
		PendingOrganize: st.PendingOrganize,
	}, nil
}

func (a *serverDownloadAdapter) ListTorrents(ctx context.Context) ([]model.QBTorrent, error) {
	if a.mgr != nil {
		return a.mgr.ListTorrentsSnapshot(ctx)
	}
	return a.qbClient.ListTorrents(ctx, nil, "", "")
}

func (a *serverDownloadAdapter) ListTorrentsByCategory(ctx context.Context, category string) ([]model.QBTorrent, error) {
	if strings.TrimSpace(category) == "" && a.mgr != nil {
		return a.mgr.ListTorrentsSnapshot(ctx)
	}
	return a.qbClient.ListTorrents(ctx, nil, category, "")
}

func (a *serverDownloadAdapter) ListSyncedTasks(limit int) ([]model.DownloadTask, error) {
	return a.mgr.ListTasks(limit)
}

func (a *serverDownloadAdapter) ListSyncedTasksPaged(limit, offset int, keyword, organizedFilter string) ([]model.DownloadTask, int, error) {
	return a.mgr.ListTasksPaged(limit, offset, keyword, organizedFilter)
}

func (a *serverDownloadAdapter) SyncTorrents(ctx context.Context) (any, error) {
	return a.mgr.SyncTorrents(ctx)
}

func (a *serverDownloadAdapter) SyncCategories(ctx context.Context) (int, error) {
	return a.mgr.SyncCategories(ctx)
}

func (a *serverDownloadAdapter) SubmitURL(ctx context.Context, url, title string, mediaType model.MediaType, isBrush bool) (*model.DownloadTask, error) {
	source := "manual"
	if isBrush {
		source = "brush"
	}
	return a.mgr.Submit(ctx, download.SubmitRequest{
		URL:       url,
		Title:     title,
		Source:    source,
		MediaType: mediaType,
		IsBrush:   isBrush,
	})
}

func (a *serverDownloadAdapter) SubmitTorrentBytes(ctx context.Context, filename string, data []byte, title string, mediaType model.MediaType, isBrush bool) (*model.DownloadTask, error) {
	source := "manual"
	if isBrush {
		source = "brush"
	}
	return a.mgr.Submit(ctx, download.SubmitRequest{
		Filename:    filename,
		TorrentData: data,
		Title:       title,
		Source:      source,
		MediaType:   mediaType,
		IsBrush:     isBrush,
	})
}

func (a *serverDownloadAdapter) Control(ctx context.Context, hash, action string, deleteFiles, force bool) error {
	return a.mgr.Control(ctx, hash, action, deleteFiles, force)
}

func (a *serverDownloadAdapter) RunAutoRemove(ctx context.Context) (any, error) {
	return a.mgr.RunAutoRemove(ctx)
}

type subscribeEmbyProvider interface {
	TestConnection(ctx context.Context) (string, error)
	ExistsMovie(ctx context.Context, title, year, tmdbID string) (bool, error)
	MissingEpisodes(ctx context.Context, title, year, tmdbID string, season, totalEpisodes int) ([]int, error)
	FetchPrimaryImage(ctx context.Context, itemID string) ([]byte, string, error)
}

type serverSubscribeAdapter struct {
	svc     *subscribe.Service
	douban  *douban.Client
	st      *store.Store
	emby    subscribeEmbyProvider
	ai      *ai.Analyzer
	cfgMgr  *config.Manager
	posters *posterCache
}

func (a *serverSubscribeAdapter) GetDashboardStats() (model.SubscriptionStats, error) {
	if a.st == nil {
		return model.SubscriptionStats{}, fmt.Errorf("store not configured")
	}
	return a.st.GetSubscriptionStats()
}

func (a *serverSubscribeAdapter) SyncDouban(ctx context.Context) (any, error) {
	return a.svc.SyncDouban(ctx)
}

func (a *serverSubscribeAdapter) SearchDouban(ctx context.Context, keyword string) ([]model.DoubanItem, error) {
	return a.douban.Search(ctx, keyword)
}

func (a *serverSubscribeAdapter) List(state string) ([]model.Subscription, error) {
	return a.svc.List(state)
}

func (a *serverSubscribeAdapter) ListPaged(state, searchStatus, keyword string, limit, offset int) ([]model.Subscription, int, model.SubscriptionStats, error) {
	return a.svc.ListPaged(state, searchStatus, keyword, limit, offset)
}

func (a *serverSubscribeAdapter) Get(id int64) (*model.Subscription, error) {
	return a.svc.Get(id)
}

func (a *serverSubscribeAdapter) Save(sub *model.Subscription) (int64, error) {
	return a.svc.AddOrUpdate(sub)
}

func (a *serverSubscribeAdapter) Delete(id int64) error {
	return a.svc.Delete(id)
}

func (a *serverSubscribeAdapter) SearchOne(ctx context.Context, subID int64) (any, error) {
	return a.svc.SearchSubscription(ctx, subID)
}

func (a *serverSubscribeAdapter) SearchAll(ctx context.Context) (any, error) {
	return a.svc.SearchAllActive(ctx)
}

func (a *serverSubscribeAdapter) ListUnavailable() (any, error) {
	return a.svc.ListUnavailable()
}

func (a *serverSubscribeAdapter) ListHistory(status, mediaType string, limit int) ([]model.SubscriptionDownload, error) {
	return a.svc.ListHistory(status, mediaType, limit)
}

func (a *serverSubscribeAdapter) ListHistoryPaged(status, mediaType string, limit, offset int) ([]model.SubscriptionDownload, int, model.SubscriptionHistoryStats, error) {
	return a.svc.ListHistoryPaged(status, mediaType, limit, offset)
}

func (a *serverSubscribeAdapter) DeleteHistory(id int64) error {
	return a.svc.DeleteHistory(id)
}

func (a *serverSubscribeAdapter) ResubscribeFromHistory(id int64) (*model.Subscription, error) {
	return a.svc.ResubscribeFromHistory(id)
}

type embyBackend interface {
	TestConnection(ctx context.Context) (string, error)
	GetCounts(ctx context.Context) (*model.EmbyCounts, error)
	GetLibraries(ctx context.Context) ([]model.EmbyLibrary, error)
	SyncLibrary(ctx context.Context, st *store.Store) ([]model.EmbyItem, error)
	RefreshLibrary(ctx context.Context) error
}

type serverEmbyAdapter struct {
	client embyBackend
	st     *store.Store
}

func (a *serverEmbyAdapter) TestConnection(ctx context.Context) (string, error) {
	return a.client.TestConnection(ctx)
}

func (a *serverEmbyAdapter) GetCounts(ctx context.Context) (*model.EmbyCounts, error) {
	return a.client.GetCounts(ctx)
}

func (a *serverEmbyAdapter) GetLibraries(ctx context.Context) ([]model.EmbyLibrary, error) {
	return a.client.GetLibraries(ctx)
}

func (a *serverEmbyAdapter) ListItems(itemType string, limit int) ([]model.EmbyItem, error) {
	return a.st.ListEmbyItems(itemType, limit)
}

func (a *serverEmbyAdapter) ListItemsPaged(itemType, keyword string, limit, offset int) ([]model.EmbyItem, int, error) {
	return a.st.ListEmbyItemsPaged(itemType, keyword, limit, offset)
}

func (a *serverEmbyAdapter) SyncLibrary(ctx context.Context) ([]model.EmbyItem, error) {
	return a.client.SyncLibrary(ctx, a.st)
}

func (a *serverEmbyAdapter) RefreshLibrary(ctx context.Context) error {
	return a.client.RefreshLibrary(ctx)
}

type serverOrganizerAdapter struct {
	svc         *organizer.Service
	st          *store.Store
	downloadMgr *download.Manager
	cfgMgr      *config.Manager
}

func (a *serverOrganizerAdapter) AnalyzePreview(ctx context.Context, filename, parentDir string) (model.AIAnalysisResult, string, error) {
	return a.svc.AnalyzePreview(ctx, filename, parentDir)
}

func (a *serverOrganizerAdapter) SyncCompletedDownloads(ctx context.Context, dryRun bool) (*model.OrganizeRunSummary, error) {
	if a.downloadMgr != nil && (a.cfgMgr == nil || a.cfgMgr.ReadOnly().QBittorrent.Enabled) {
		if err := a.downloadMgr.EnsureSyncedRecently(ctx, 5*time.Second); err != nil {
			log.Printf("[Organizer] best-effort qB sync before organize failed: %v", err)
		}
	}
	return a.svc.SyncCompletedDownloads(ctx, dryRun)
}

func (a *serverOrganizerAdapter) SyncDirectories(ctx context.Context, syncDirID string, dryRun bool) (*model.OrganizeRunSummary, error) {
	return a.svc.SyncDirectories(ctx, syncDirID, dryRun)
}

func (a *serverOrganizerAdapter) RunAIOrganize(ctx context.Context, targetDir string, dryRun bool) (*model.OrganizeRunSummary, error) {
	return a.svc.RunAIOrganize(ctx, targetDir, dryRun)
}

func (a *serverOrganizerAdapter) ActiveRuns() int {
	if a == nil || a.svc == nil {
		return 0
	}
	return a.svc.ActiveRuns()
}

func (a *serverOrganizerAdapter) ListRecords(limit int) ([]model.OrganizeRecord, error) {
	return a.st.ListOrganizeRecords(limit)
}

func (a *serverOrganizerAdapter) ListRecordsPaged(status, keyword string, limit, offset int) ([]model.OrganizeRecord, int, error) {
	return a.st.ListOrganizeRecordsPaged(status, keyword, limit, offset)
}

func (a *serverOrganizerAdapter) RetryFailed(ctx context.Context, req organizer.RetryRequest) (*organizer.RetryResult, error) {
	runNow := req.RunNow == nil || *req.RunNow
	needsQB := req.AllFailed || strings.TrimSpace(req.TorrentHash) != "" || len(req.TorrentHashes) > 0 || strings.EqualFold(strings.TrimSpace(req.SourceType), "qb")
	if runNow && needsQB && a.downloadMgr != nil && (a.cfgMgr == nil || a.cfgMgr.ReadOnly().QBittorrent.Enabled) {
		if err := a.downloadMgr.EnsureSyncedRecently(ctx, 5*time.Second); err != nil {
			log.Printf("[Organizer] best-effort qB sync before retry failed: %v", err)
		}
	}
	return a.svc.RetryFailed(ctx, req)
}

func (a *serverOrganizerAdapter) IgnoreFailed(ctx context.Context, req organizer.IgnoreRequest) error {
	return a.svc.IgnoreFailed(ctx, req)
}

func (a *serverOrganizerAdapter) GetRecentDashboardStats(limit int) (server.DashboardOrganizeStats, error) {
	if a.st == nil {
		return server.DashboardOrganizeStats{}, fmt.Errorf("store not configured")
	}
	st, err := a.st.GetRecentOrganizeStats(limit)
	if err != nil {
		return server.DashboardOrganizeStats{}, err
	}
	return server.DashboardOrganizeStats{
		RecentTotal:   st.RecentTotal,
		RecentSuccess: st.RecentSuccess,
		RecentFailed:  st.RecentFailed,
		RecentAIUsed:  st.RecentAIUsed,
	}, nil
}

// --- Adapter: *download.Manager -> embyaudit.DirectDownloader ---

type auditDownloaderAdapter struct {
	mgr *download.Manager
}

func (a *auditDownloaderAdapter) SubmitDirect(ctx context.Context, req embyaudit.DirectDownloadRequest) (*model.DownloadTask, error) {
	return a.mgr.Submit(ctx, download.SubmitRequest{
		URL:         req.DownloadURL,
		Filename:    req.Filename,
		TorrentData: req.TorrentData,
		Source:      "subscribe",
		MediaType:   req.MediaType,
		Title:       req.Title,
		Year:        req.Year,
		TMDBID:      req.TMDBID,
		Season:      req.Season,
		Episodes:    req.Episodes,
		IsBrush:     false,
	})
}

var (
	_ embyaudit.DirectDownloader            = (*auditDownloaderAdapter)(nil)
	_ embyaudit.EmbyProvider                = (*emby.Client)(nil)
	_ subscribeEmbyProvider                 = (*emby.Client)(nil)
	_ embyaudit.MTeamProvider               = (*subscribeMTeamAdapter)(nil)
	_ embyaudit.SubscribeProvider           = (*subscribe.Service)(nil)
	_ server.EmbyAuditService                = (*embyaudit.Service)(nil)
	_ server.EmbyAuditETagService            = (*embyaudit.Service)(nil)
	_ server.EmbyAuditRawReportService       = (*embyaudit.Service)(nil)
	_ server.EmbyAuditUnrecognizedService    = (*embyaudit.Service)(nil)
	_ server.AISubscriptionAuditService      = (*embyaudit.Service)(nil)
	_ server.MTeamService                    = (*serverMTeamAdapter)(nil)
	_ server.MTeamSearchWithSizeService      = (*serverMTeamAdapter)(nil)
	_ server.MTeamCustomTester               = (*serverMTeamAdapter)(nil)
	_ server.BrushService                    = (*serverBrushAdapter)(nil)
	_ server.BrushPagedService               = (*serverBrushAdapter)(nil)
	_ server.BrushDashboardService           = (*serverBrushAdapter)(nil)
	_ server.DownloadService                 = (*serverDownloadAdapter)(nil)
	_ server.DownloadPagedService            = (*serverDownloadAdapter)(nil)
	_ server.DownloadDashboardService        = (*serverDownloadAdapter)(nil)
	_ server.DownloadDashboardTransferService = (*serverDownloadAdapter)(nil)
	_ server.DownloadCategoryTorrentsService = (*serverDownloadAdapter)(nil)
	_ server.SubscribeService               = (*serverSubscribeAdapter)(nil)
	_ server.SubscribePagedService          = (*serverSubscribeAdapter)(nil)
	_ server.SubscribeDashboardService      = (*serverSubscribeAdapter)(nil)
	_ server.EmbyService                    = (*serverEmbyAdapter)(nil)
	_ server.EmbyPagedService               = (*serverEmbyAdapter)(nil)
	_ server.OrganizerService               = (*serverOrganizerAdapter)(nil)
	_ server.OrganizerPagedService          = (*serverOrganizerAdapter)(nil)
	_ server.OrganizerRetryControlService   = (*serverOrganizerAdapter)(nil)
	_ server.OrganizerDashboardService      = (*serverOrganizerAdapter)(nil)
)

func sanitizeTorrentFilename(title, id string) string {
	clean := strings.TrimSpace(title)
	for _, bad := range []string{"/", "\\", ":", "*", "?", "\"", "<", ">", "|"} {
		clean = strings.ReplaceAll(clean, bad, "_")
	}
	if runes := []rune(clean); len(runes) > 120 {
		clean = strings.TrimSpace(string(runes[:120]))
	}
	if clean == "" {
		clean = fmt.Sprintf("mteam-%s", id)
	}
	if !strings.HasSuffix(strings.ToLower(clean), ".torrent") {
		clean += ".torrent"
	}
	return clean
}

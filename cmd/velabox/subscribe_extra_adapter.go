package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"velabox/internal/ai"
	"velabox/internal/config"
	"velabox/internal/model"
	"velabox/internal/netutil"
	"velabox/internal/server"
	"velabox/internal/subscribe"
)

const (
	posterCacheTTL       = 7 * 24 * time.Hour
	posterNegCacheTTL    = 10 * time.Minute
	posterMaxBytes       = 4 * 1024 * 1024
	subDetailCacheTTL    = 6 * time.Hour
	posterUserAgent      = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
	maxAutoFilledSeasons = 15
)

var (
	rePosterSignDouban = regexp.MustCompile(`img\d+-sign\.doubanio\.com`)
	rePosterQnmob      = regexp.MustCompile(`qnmob\d+`)
	reEmbyEpCode       = regexp.MustCompile(`(?i)^S(\d{1,2})E(\d{1,4})$`)
)

type posterFlight struct {
	done chan struct{}
	data []byte
	ct   string
	etag string
	err  error
}

type posterCache struct {
	cfgMgr *config.Manager

	clientMu sync.Mutex
	clients  map[string]*http.Client

	mu      sync.Mutex
	flights map[string]*posterFlight
	negExp  map[string]time.Time
}

func newPosterCache(cfgMgr *config.Manager) *posterCache {
	return &posterCache{
		cfgMgr:  cfgMgr,
		clients: make(map[string]*http.Client),
		flights: make(map[string]*posterFlight),
		negExp:  make(map[string]time.Time),
	}
}

func configuredTMDBImageURL(cfg *config.Config) *url.URL {
	if cfg == nil {
		return nil
	}
	raw := strings.TrimSpace(cfg.TMDB.ImageDomain)
	if raw == "" {
		return nil
	}
	base := netutil.NormalizeTMDBImageBaseURL(raw)
	u, err := url.Parse(base)
	if err != nil {
		return nil
	}
	return u
}

func configuredTMDBImageHost(cfg *config.Config) string {
	u := configuredTMDBImageURL(cfg)
	if u == nil {
		return ""
	}
	return strings.ToLower(strings.TrimSuffix(strings.TrimSpace(u.Hostname()), "."))
}

func tmdbPosterBaseURL(cfg *config.Config) string {
	if cfg == nil {
		return "https://image.tmdb.org/t/p/w342"
	}
	return netutil.NormalizeTMDBImageBaseURL(cfg.TMDB.ImageDomain) + "/w342"
}

func posterProxyForHost(host string, cfg *config.Config) string {
	if cfg == nil {
		return ""
	}
	h := strings.ToLower(strings.TrimSpace(host))
	if h == "" {
		return ""
	}
	switch {
	case strings.HasSuffix(h, ".doubanio.com"):
		return strings.TrimSpace(cfg.Douban.Proxy)
	case h == "lain.bgm.tv" || strings.HasSuffix(h, ".bgm.tv"):
		return strings.TrimSpace(cfg.Bangumi.Proxy)
	case h == "assets.fanart.tv":
		if pr := strings.TrimSpace(cfg.Fanart.Proxy); pr != "" {
			return pr
		}
		return strings.TrimSpace(cfg.TMDB.Proxy)
	case h == "image.tmdb.org":
		return strings.TrimSpace(cfg.TMDB.Proxy)
	default:
		if imgHost := configuredTMDBImageHost(cfg); imgHost != "" && h == imgHost {
			return strings.TrimSpace(cfg.TMDB.Proxy)
		}
		return ""
	}
}

func (p *posterCache) proxyForHost(host string) string {
	if p == nil || p.cfgMgr == nil {
		return ""
	}
	return posterProxyForHost(host, p.cfgMgr.ReadOnly())
}

func (p *posterCache) clientForHost(host string) *http.Client {
	return p.clientForProxy(p.proxyForHost(host))
}

func (p *posterCache) clientForProxy(proxyStr string) *http.Client {
	key := strings.TrimSpace(proxyStr)
	p.clientMu.Lock()
	defer p.clientMu.Unlock()
	if p.clients == nil {
		p.clients = make(map[string]*http.Client)
	}
	if hc, ok := p.clients[key]; ok {
		return hc
	}
	if len(p.clients) >= 16 {
		for k, old := range p.clients {
			if old != nil {
				old.CloseIdleConnections()
			}
			delete(p.clients, k)
		}
	}
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.MaxIdleConns = 32
	tr.MaxIdleConnsPerHost = 8
	tr.IdleConnTimeout = 90 * time.Second
	if key != "" {
		_ = netutil.ApplyProxyToTransport(tr, key)
	}
	hc := &http.Client{
		Timeout:   6 * time.Second,
		Transport: tr,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= 4 {
				return errors.New("too many redirects")
			}
			var cfg *config.Config
			if p != nil && p.cfgMgr != nil {
				cfg = p.cfgMgr.ReadOnly()
			}
			if req == nil || req.URL == nil || !isAllowedPublicPosterURLForConfig(req.URL.String(), cfg) {
				return errors.New("poster redirect target host is not allowed")
			}
			return nil
		},
	}
	p.clients[key] = hc
	return hc
}

func (p *posterCache) dir() string {
	dataDir := "/config"
	if p != nil && p.cfgMgr != nil {
		if d := strings.TrimSpace(p.cfgMgr.ReadOnly().Server.DataDir); d != "" {
			dataDir = d
		}
	}
	return filepath.Join(dataDir, "posters")
}

func (p *posterCache) keyHash(key string) string {
	sum := sha256.Sum256([]byte(key))
	return hex.EncodeToString(sum[:16])
}

func (p *posterCache) readDisk(key string) ([]byte, string, string, bool) {
	h := p.keyHash(key)
	imgPath := filepath.Join(p.dir(), h+".img")
	fi, err := os.Stat(imgPath)
	if err != nil || fi.IsDir() || time.Since(fi.ModTime()) > posterCacheTTL {
		return nil, "", "", false
	}
	data, err := os.ReadFile(imgPath)
	if err != nil || len(data) == 0 {
		return nil, "", "", false
	}
	ctBytes, _ := os.ReadFile(filepath.Join(p.dir(), h+".ct"))
	ct := strings.TrimSpace(string(ctBytes))
	if ct == "" {
		ct = http.DetectContentType(data)
	}
	return data, ct, h, true
}

func (p *posterCache) writeDisk(key string, data []byte, ct string) string {
	h := p.keyHash(key)
	dir := p.dir()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return h
	}
	writeAtomically := func(target string, payload []byte) {
		tmp, err := os.CreateTemp(dir, ".poster-*.tmp")
		if err != nil {
			return
		}
		tmpName := tmp.Name()
		if _, err := tmp.Write(payload); err != nil {
			_ = tmp.Close()
			_ = os.Remove(tmpName)
			return
		}
		if err := tmp.Close(); err != nil {
			_ = os.Remove(tmpName)
			return
		}
		_ = os.Chmod(tmpName, 0o644)
		if err := os.Rename(tmpName, target); err != nil {
			_ = os.Remove(tmpName)
		}
	}
	writeAtomically(filepath.Join(dir, h+".img"), data)
	if ct != "" {
		writeAtomically(filepath.Join(dir, h+".ct"), []byte(ct))
	}
	return h
}

func (p *posterCache) isNegCached(key string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	exp, ok := p.negExp[key]
	if !ok {
		return false
	}
	if time.Now().After(exp) {
		delete(p.negExp, key)
		return false
	}
	return true
}

func (p *posterCache) setNegCache(key string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.negExp) > 500 {
		now := time.Now()
		for k, exp := range p.negExp {
			if now.After(exp) {
				delete(p.negExp, k)
			}
		}
	}
	p.negExp[key] = time.Now().Add(posterNegCacheTTL)
}

func (p *posterCache) doSingleflight(ctx context.Context, key string, fn func(context.Context) ([]byte, string, error)) ([]byte, string, string, error) {
	if data, ct, etag, ok := p.readDisk(key); ok {
		return data, ct, etag, nil
	}
	if p.isNegCached(key) {
		return nil, "", "", server.ErrPosterNotFound
	}

	p.mu.Lock()
	if f, ok := p.flights[key]; ok {
		p.mu.Unlock()
		select {
		case <-f.done:
			return f.data, f.ct, f.etag, f.err
		case <-ctx.Done():
			return nil, "", "", ctx.Err()
		}
	}
	f := &posterFlight{done: make(chan struct{})}
	p.flights[key] = f
	p.mu.Unlock()

	go func() {
		workCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer func() {
			cancel()
			p.mu.Lock()
			delete(p.flights, key)
			p.mu.Unlock()
			close(f.done)
		}()
		data, ct, err := fn(workCtx)
		if err != nil || len(data) == 0 {
			if err == nil {
				err = server.ErrPosterNotFound
			}
			f.err = err
			p.setNegCache(key)
			return
		}
		f.data = data
		f.ct = ct
		f.etag = p.writeDisk(key, data, ct)
	}()

	select {
	case <-f.done:
		return f.data, f.ct, f.etag, f.err
	case <-ctx.Done():
		return nil, "", "", ctx.Err()
	}
}

func normalizeExternalPosterURL(raw string) string {
	u := strings.TrimSpace(raw)
	if u == "" {
		return ""
	}
	if idx := strings.IndexByte(u, '?'); idx >= 0 && strings.Contains(strings.ToLower(u), "doubanio.com") {
		u = u[:idx]
	}
	if strings.Contains(u, "qnmob") {
		u = rePosterQnmob.ReplaceAllString(u, "img1")
	}
	if strings.Contains(u, "-sign.doubanio.com") {
		u = rePosterSignDouban.ReplaceAllString(u, "img1.doubanio.com")
	}
	if strings.Contains(strings.ToLower(u), "doubanio.com") {
		u = strings.ReplaceAll(u, "s_ratio_poster", "m_ratio_poster")
		u = strings.ReplaceAll(u, "/view/photo/large/", "/view/photo/m_ratio_poster/")
	}
	return u
}

func isLinkLocalIP(host string) bool {
	ip := net.ParseIP(host)
	if ip == nil {
		return false
	}
	return ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast()
}

func matchPosterDomainSuffix(host, suffix string) bool {
	if len(host) <= len(suffix) || !strings.HasSuffix(host, suffix) {
		return false
	}
	prefix := host[:len(host)-len(suffix)]
	return prefix != "" && !strings.HasPrefix(prefix, ".") && !strings.HasSuffix(prefix, ".")
}

func effectivePosterPort(scheme, port string) string {
	if port != "" {
		return port
	}
	switch strings.ToLower(scheme) {
	case "http":
		return "80"
	case "https":
		return "443"
	default:
		return ""
	}
}

func isStandardPosterPort(scheme, port string) bool {
	if port == "" {
		return true
	}
	return (scheme == "http" && port == "80") || (scheme == "https" && port == "443")
}

func isAllowedPublicPosterURL(raw string) bool {
	return isAllowedPublicPosterURLForConfig(raw, nil)
}

func isAllowedPublicPosterURLForConfig(raw string, cfg *config.Config) bool {
	s := strings.TrimSpace(raw)
	if s == "" || strings.ContainsAny(s, "\r\n\x00") {
		return false
	}
	u, err := url.Parse(s)
	if err != nil || u == nil || u.User != nil {
		return false
	}
	scheme := strings.ToLower(strings.TrimSpace(u.Scheme))
	if scheme != "http" && scheme != "https" {
		return false
	}
	host := strings.ToLower(strings.TrimSuffix(strings.TrimSpace(u.Hostname()), "."))
	if host == "" || isLinkLocalIP(host) {
		return false
	}
	if isStandardPosterPort(scheme, u.Port()) {
		if host == "image.tmdb.org" ||
			matchPosterDomainSuffix(host, ".doubanio.com") ||
			host == "lain.bgm.tv" ||
			matchPosterDomainSuffix(host, ".bgm.tv") ||
			host == "assets.fanart.tv" {
			return true
		}
	}
	if cfgURL := configuredTMDBImageURL(cfg); cfgURL != nil {
		cfgHost := strings.ToLower(strings.TrimSuffix(strings.TrimSpace(cfgURL.Hostname()), "."))
		if cfgHost != "" && !isLinkLocalIP(cfgHost) && host == cfgHost {
			if cfgPort := cfgURL.Port(); cfgPort != "" {
				return effectivePosterPort(scheme, u.Port()) == cfgPort
			}
			return isStandardPosterPort(scheme, u.Port())
		}
	}
	return false
}

func isAllowedStoredPosterURL(raw string) bool {
	return isAllowedStoredPosterURLForConfig(raw, nil)
}

func isAllowedStoredPosterURLForConfig(raw string, cfg *config.Config) bool {
	return isAllowedPublicPosterURLForConfig(raw, cfg)
}

func (p *posterCache) fetchHTTPImage(ctx context.Context, targetURL string) ([]byte, string, error) {
	norm := normalizeExternalPosterURL(targetURL)
	var cfg *config.Config
	if p != nil && p.cfgMgr != nil {
		cfg = p.cfgMgr.ReadOnly()
	}
	if !isAllowedPublicPosterURLForConfig(norm, cfg) {
		return nil, "", errors.New("poster url host is not allowed")
	}
	u, err := url.Parse(norm)
	if err != nil {
		return nil, "", err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, norm, nil)
	if err != nil {
		return nil, "", err
	}
	req.Header.Set("User-Agent", posterUserAgent)
	req.Header.Set("Accept", "image/avif,image/webp,image/apng,image/*,*/*;q=0.8")
	if strings.HasSuffix(strings.ToLower(u.Hostname()), ".doubanio.com") {
		req.Header.Set("Referer", "https://movie.douban.com/")
	}
	resp, err := p.clientForHost(u.Hostname()).Do(req)
	if err != nil {
		return nil, "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 32*1024))
		return nil, "", fmt.Errorf("poster upstream HTTP %d", resp.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, posterMaxBytes+1))
	if err != nil {
		return nil, "", err
	}
	if len(data) == 0 || len(data) > posterMaxBytes {
		return nil, "", errors.New("poster image empty or exceeds size limit")
	}
	ct := strings.TrimSpace(resp.Header.Get("Content-Type"))
	if ct == "" || strings.HasPrefix(strings.ToLower(ct), "application/octet-stream") {
		ct = http.DetectContentType(data)
	}
	if !strings.HasPrefix(strings.ToLower(ct), "image/") {
		return nil, "", fmt.Errorf("upstream returned non-image content-type %q", ct)
	}
	return data, ct, nil
}

// --- Extensions on serverSubscribeAdapter ---

func (a *serverSubscribeAdapter) currentConfig() *config.Config {
	if a == nil || a.cfgMgr == nil {
		return nil
	}
	return a.cfgMgr.ReadOnly()
}

func (a *serverSubscribeAdapter) tmdbPosterBaseURL() string {
	return tmdbPosterBaseURL(a.currentConfig())
}

func (a *serverSubscribeAdapter) PreviewSearch(ctx context.Context, subID int64, opts subscribe.PreviewSearchOptions) (*model.SubSearchPreviewResult, error) {
	return a.svc.PreviewSearchSubscription(ctx, subID, opts)
}

func (a *serverSubscribeAdapter) DownloadSelected(ctx context.Context, subID int64, torrents []model.MTeamTorrent) (*model.SubDownloadSelectionResult, error) {
	return a.svc.DownloadSelectedTorrents(ctx, subID, torrents)
}

func (a *serverSubscribeAdapter) DownloadSelectedForSeason(ctx context.Context, subID int64, torrents []model.MTeamTorrent, seasonOverride int) (*model.SubDownloadSelectionResult, error) {
	return a.svc.DownloadSelectedTorrentsForSeason(ctx, subID, torrents, seasonOverride)
}

func (a *serverSubscribeAdapter) ProxyAllowedPoster(ctx context.Context, rawURL string) ([]byte, string, string, error) {
	norm := normalizeExternalPosterURL(rawURL)
	if !isAllowedPublicPosterURLForConfig(norm, a.currentConfig()) {
		return nil, "", "", errors.New("poster url host is not allowed")
	}
	if a.posters == nil {
		return nil, "", "", server.ErrPosterNotFound
	}
	return a.posters.doSingleflight(ctx, "url:"+norm, func(fetchCtx context.Context) ([]byte, string, error) {
		return a.posters.fetchHTTPImage(fetchCtx, norm)
	})
}

func (a *serverSubscribeAdapter) ResolveSubscriptionPoster(ctx context.Context, subID int64) ([]byte, string, string, error) {
	if a.posters == nil {
		return nil, "", "", server.ErrPosterNotFound
	}
	sub, err := a.svc.Get(subID)
	if err != nil || sub == nil {
		return nil, "", "", server.ErrPosterNotFound
	}
	cacheKey := fmt.Sprintf("sub:%d:%s:%s:%s:%s",
		sub.ID, strings.TrimSpace(sub.PosterURL), strings.TrimSpace(sub.TMDBID),
		strings.TrimSpace(sub.DoubanID), strings.TrimSpace(sub.Title))

	return a.posters.doSingleflight(ctx, cacheKey, func(fetchCtx context.Context) ([]byte, string, error) {
		cfg := a.currentConfig()
		// 1. Try explicit subscription PosterURL if configured and safe.
		if raw := strings.TrimSpace(sub.PosterURL); raw != "" {
			norm := normalizeExternalPosterURL(raw)
			if isAllowedStoredPosterURLForConfig(norm, cfg) {
				if data, ct, err := a.posters.fetchHTTPImage(fetchCtx, norm); err == nil && len(data) > 0 {
					return data, ct, nil
				}
			}
		}

		// 2. Try local media library / Emby primary image (fast LAN/disk lookup, never blocked).
		if a.emby != nil && a.st != nil && (cfg == nil || cfg.Emby.Enabled || cfg.Media.Enabled) {
			if embyItem := a.findMatchingEmbyItem(*sub); embyItem != nil && embyItem.ID != "" {
				embyCtx, cancel := context.WithTimeout(fetchCtx, 3*time.Second)
				data, ct, eErr := a.emby.FetchPrimaryImage(embyCtx, embyItem.ID)
				cancel()
				if eErr == nil && len(data) > 0 {
					return data, ct, nil
				}
			}
		}

		// 3. Try Douban detail/search (reliable in CN, normalizes -sign URLs and persists PosterURL).
		if a.douban != nil {
			var foundPoster string
			if strings.TrimSpace(sub.DoubanID) != "" {
				dbCtx, cancel := context.WithTimeout(fetchCtx, 4*time.Second)
				det, dErr := a.douban.GetDetail(dbCtx, sub.DoubanID)
				cancel()
				if dErr == nil && det != nil && strings.TrimSpace(det.PosterURL) != "" {
					foundPoster = normalizeExternalPosterURL(det.PosterURL)
				}
			}
			if foundPoster == "" && strings.TrimSpace(sub.Title) != "" {
				dbCtx, cancel := context.WithTimeout(fetchCtx, 5*time.Second)
				items, sErr := a.douban.Search(dbCtx, sub.Title)
				cancel()
				if sErr == nil && len(items) > 0 {
					if best := pickBestDoubanMatch(*sub, items); best != nil && strings.TrimSpace(best.PosterURL) != "" {
						foundPoster = normalizeExternalPosterURL(best.PosterURL)
					}
				}
			}
			if foundPoster != "" && isAllowedPublicPosterURLForConfig(foundPoster, cfg) {
				if data, ct, err := a.posters.fetchHTTPImage(fetchCtx, foundPoster); err == nil && len(data) > 0 {
					// Best-effort backfill of poster_url so future refreshes skip Douban search.
					if strings.TrimSpace(sub.PosterURL) == "" && a.st != nil {
						if latest, gErr := a.st.GetSubscription(sub.ID); gErr == nil && latest != nil && strings.TrimSpace(latest.PosterURL) == "" {
							latest.PosterURL = foundPoster
							_, _ = a.st.UpsertSubscription(latest)
						}
					}
					return data, ct, nil
				}
			}
		}

		// 4. Optional TMDB poster fallback (tight 2.5s timeout).
		if a.ai != nil && a.ai.TMDB() != nil && cfg != nil && strings.TrimSpace(cfg.TMDB.APIKey) != "" {
			tmdbCtx, cancel := context.WithTimeout(fetchCtx, 2500*time.Millisecond)
			info, tErr := a.ai.TMDB().SearchAndVerify(tmdbCtx, sub.Title, sub.Year, sub.MediaType)
			cancel()
			if tErr == nil && info != nil && strings.TrimSpace(info.PosterPath) != "" {
				posterURL := tmdbPosterBaseURL(cfg) + strings.TrimSpace(info.PosterPath)
				if data, ct, err := a.posters.fetchHTTPImage(fetchCtx, posterURL); err == nil && len(data) > 0 {
					return data, ct, nil
				}
			}
		}

		return nil, "", server.ErrPosterNotFound
	})
}

func (a *serverSubscribeAdapter) GetDetail(ctx context.Context, subID int64) (*model.SubDetailResponse, error) {
	sub, err := a.svc.Get(subID)
	if err != nil {
		return nil, err
	}

	detail := &model.SubDetailResponse{
		Subscription: *sub,
	}

	// 1. Find related subscriptions for the same work (all seasons).
	normTitle := ai.NormalizeTitle(sub.Title)
	normOrig := ai.NormalizeTitle(sub.OriginalTitle)
	isSeries := sub.MediaType == model.MediaTypeTV || sub.MediaType == model.MediaTypeAnime

	var related []model.Subscription
	relatedIDs := map[int64]struct{}{sub.ID: {}}
	if a.st != nil {
		if allSubs, lErr := a.st.ListSubscriptions(""); lErr == nil {
			for _, other := range allSubs {
				if other.ID == sub.ID {
					related = append(related, other)
					continue
				}
				otherSeries := other.MediaType == model.MediaTypeTV || other.MediaType == model.MediaTypeAnime
				if isSeries != otherSeries {
					continue
				}
				matched := false
				if sub.TMDBID != "" && other.TMDBID != "" && sub.TMDBID == other.TMDBID {
					matched = true
				} else if normTitle != "" && ai.NormalizeTitle(other.Title) == normTitle {
					matched = true
				} else if normOrig != "" && (ai.NormalizeTitle(other.Title) == normOrig || ai.NormalizeTitle(other.OriginalTitle) == normOrig) {
					matched = true
				}
				if matched {
					related = append(related, other)
					relatedIDs[other.ID] = struct{}{}
				}
			}
		}
	}
	sort.SliceStable(related, func(i, j int) bool {
		if related[i].Season != related[j].Season {
			return related[i].Season < related[j].Season
		}
		return related[i].ID < related[j].ID
	})
	detail.RelatedSubscriptions = related

	// 2. Load download history + live download_task organize diagnostics.
	inFlightEpsBySeason := make(map[int]map[int]struct{})
	inFlightFullBySeason := make(map[int]bool)
	if a.st != nil {
		var allRecs []model.SubscriptionDownload
		for sid := range relatedIDs {
			if recs, rErr := a.st.ListSubscriptionDownloadsBySubID(sid); rErr == nil {
				allRecs = append(allRecs, recs...)
			}
		}
		sort.SliceStable(allRecs, func(i, j int) bool {
			return allRecs[i].DownloadedAt.After(allRecs[j].DownloadedAt)
		})
		hashes := make([]string, 0, len(allRecs))
		for _, rec := range allRecs {
			if strings.TrimSpace(rec.TorrentHash) != "" {
				hashes = append(hashes, rec.TorrentHash)
			}
		}
		tasksByHash, _ := a.st.GetDownloadTasksByHashes(hashes)

		views := make([]model.SubDownloadRecordView, 0, len(allRecs))
		for _, rec := range allRecs {
			v := model.SubDownloadRecordView{SubscriptionDownload: rec}
			if h := strings.ToLower(strings.TrimSpace(rec.TorrentHash)); h != "" {
				if dt, ok := tasksByHash[h]; ok {
					v.OrganizeError = dt.OrganizeError
					v.QBState = dt.State
					v.Organized = dt.Organized
					if v.Progress == 0 && dt.Progress > 0 {
						v.Progress = dt.Progress
					}
				}
			}
			views = append(views, v)

			if isSeries && (rec.Status == "downloading" || rec.Status == "completed") {
				sn := rec.Season
				if sn <= 0 {
					sn = 1
				}
				se := subscribe.ParseTorrentSeasonEpisodes(rec.TorrentTitle, rec.Episodes)
				if se.IsSeasonPack && len(se.Episodes) == 0 {
					inFlightFullBySeason[sn] = true
				}
				if len(se.Episodes) > 0 {
					if inFlightEpsBySeason[sn] == nil {
						inFlightEpsBySeason[sn] = make(map[int]struct{})
					}
					for _, ep := range se.Episodes {
						if ep > 0 {
							inFlightEpsBySeason[sn][ep] = struct{}{}
						}
					}
				}
			}
		}
		detail.Downloads = views
	}

	// 3. Match local Emby library item & parse existing episodes per season.
	embyEpsBySeason := make(map[int][]int)
	if embyItem := a.findMatchingEmbyItem(*sub); embyItem != nil {
		detail.EmbyMatched = true
		detail.EmbyItemID = embyItem.ID
		detail.EmbyLibraryName = embyItem.LibraryName
		detail.EmbyPath = embyItem.Path
		detail.EmbyTotalEpisodes = len(embyItem.Episodes)
		bySeasonSet := make(map[int]map[int]struct{})
		for _, code := range embyItem.Episodes {
			if m := reEmbyEpCode.FindStringSubmatch(strings.TrimSpace(code)); len(m) == 3 {
				sn, _ := strconv.Atoi(m[1])
				ep, _ := strconv.Atoi(m[2])
				if sn > 0 && ep > 0 {
					if bySeasonSet[sn] == nil {
						bySeasonSet[sn] = make(map[int]struct{})
					}
					bySeasonSet[sn][ep] = struct{}{}
				}
			}
		}
		for sn, set := range bySeasonSet {
			eps := make([]int, 0, len(set))
			for ep := range set {
				eps = append(eps, ep)
			}
			sort.Ints(eps)
			embyEpsBySeason[sn] = eps
		}
	}

	if !isSeries {
		// Enrich movie overview/rating from Douban if available (persistent kv_cache + negative cache).
		if a.douban != nil && strings.TrimSpace(sub.DoubanID) != "" {
			if det := a.cachedDoubanDetail(ctx, sub.DoubanID); det != nil {
				detail.Overview = det.Summary
				detail.Rating = det.Rating
			}
		}
		return detail, nil
	}

	// 4. Discover all seasons for TV/Anime by merging Douban, TMDB, Emby, and local subscriptions.
	seasonsMap := make(map[int]*model.SubSeasonOverview)
	ensureSeason := func(sn int) *model.SubSeasonOverview {
		if sn <= 0 {
			sn = 1
		}
		ov, ok := seasonsMap[sn]
		if !ok {
			ov = &model.SubSeasonOverview{
				Season: sn,
				Name:   fmt.Sprintf("第 %d 季", sn),
			}
			seasonsMap[sn] = ov
		}
		return ov
	}

	// 4a & 4b. Fetch Douban season search, Douban subject detail (when ID is already known),
	// and TMDB TV details concurrently so cold misses wait max(...) instead of sum(...).
	var (
		metaWG        sync.WaitGroup
		dbItems       []model.DoubanItem
		prefetchedDet *model.DoubanItem
		tmdbDetails   *ai.TMDBTVDetails
	)
	if a.douban != nil && strings.TrimSpace(sub.Title) != "" {
		metaWG.Add(1)
		go func() {
			defer metaWG.Done()
			dbItems = a.cachedDoubanSeasonSearch(ctx, sub.Title)
		}()
	}
	if a.douban != nil && strings.TrimSpace(sub.DoubanID) != "" {
		metaWG.Add(1)
		go func() {
			defer metaWG.Done()
			prefetchedDet = a.cachedDoubanDetail(ctx, sub.DoubanID)
		}()
	}
	metaWG.Add(1)
	go func() {
		defer metaWG.Done()
		tmdbDetails = a.cachedTMDBTVDetails(ctx, *sub)
	}()
	metaWG.Wait()

	// 4a. Merge Douban season search results (fast and reliable in China; cached 6h).
	if a.douban != nil && strings.TrimSpace(sub.Title) != "" {
		for _, it := range dbItems {
			if it.MediaType != model.MediaTypeTV && it.MediaType != model.MediaTypeAnime {
				continue
			}
			if ai.NormalizeTitle(it.Title) != normTitle {
				continue
			}
			sn := it.Season
			if sn <= 0 {
				sn = 1
			}
			ov := ensureSeason(sn)
			if ov.Year == "" && it.Year != "" {
				ov.Year = it.Year
			}
			if ov.DoubanID == "" && it.DoubanID != "" {
				ov.DoubanID = it.DoubanID
			}
			if ov.PosterURL == "" && it.PosterURL != "" {
				ov.PosterURL = normalizeExternalPosterURL(it.PosterURL)
			}
			if ov.Rating == 0 && it.Rating > 0 {
				ov.Rating = it.Rating
			}
			if ov.EpisodeCount == 0 && it.EpisodesCount > 0 {
				ov.EpisodeCount = it.EpisodesCount
			}
			if ov.Source == "" {
				ov.Source = "douban"
			}
			if detail.Overview == "" && it.Summary != "" {
				detail.Overview = it.Summary
			}
			if detail.Rating == 0 && it.Rating > 0 && (sn == sub.Season || sub.Season <= 0) {
				detail.Rating = it.Rating
			}
		}
		// Fetch detail for current season's DoubanID to get accurate episode count if missing.
		curSeason := sub.Season
		if curSeason <= 0 {
			curSeason = 1
		}
		targetDoubanID := strings.TrimSpace(sub.DoubanID)
		if targetDoubanID == "" {
			if ov, ok := seasonsMap[curSeason]; ok {
				targetDoubanID = strings.TrimSpace(ov.DoubanID)
			}
		}
		if targetDoubanID != "" {
			curOv := ensureSeason(curSeason)
			if curOv.EpisodeCount == 0 || detail.Overview == "" {
				var det *model.DoubanItem
				if prefetchedDet != nil && strings.TrimSpace(sub.DoubanID) == targetDoubanID {
					det = prefetchedDet
				} else {
					det = a.cachedDoubanDetail(ctx, targetDoubanID)
				}
				if det != nil {
					if det.EpisodesCount > 0 && curOv.EpisodeCount == 0 {
						curOv.EpisodeCount = det.EpisodesCount
					}
					if det.Summary != "" {
						detail.Overview = det.Summary
					}
					if det.Rating > 0 {
						curOv.Rating = det.Rating
						detail.Rating = det.Rating
					}
					if det.PosterURL != "" && curOv.PosterURL == "" {
						curOv.PosterURL = normalizeExternalPosterURL(det.PosterURL)
					}
				}
			}
		}
	}

	// 4b. Merge TMDB TV details fetched concurrently above.
	if tmdbDetails != nil {
		if detail.Overview == "" && tmdbDetails.Overview != "" {
			detail.Overview = tmdbDetails.Overview
		}
		for _, ts := range tmdbDetails.Seasons {
			if ts.SeasonNumber <= 0 {
				continue
			}
			ov := ensureSeason(ts.SeasonNumber)
			if ts.Name != "" {
				ov.Name = ts.Name
			}
			if ts.EpisodeCount > 0 {
				ov.EpisodeCount = ts.EpisodeCount
			}
			if len(ts.AirDate) >= 4 && ov.Year == "" {
				ov.Year = ts.AirDate[:4]
			}
			if p := strings.TrimSpace(ts.PosterPath); p != "" && ov.PosterURL == "" {
				ov.PosterURL = a.tmdbPosterBaseURL() + p
			}
			ov.Source = "tmdb"
		}
	}

	// 4c. Merge Emby seasons.
	for sn, eps := range embyEpsBySeason {
		ov := ensureSeason(sn)
		ov.EmbyEpisodes = eps
		if len(eps) > 0 && eps[len(eps)-1] > ov.EpisodeCount {
			ov.EpisodeCount = eps[len(eps)-1]
		}
		if ov.Source == "" {
			ov.Source = "emby"
		}
	}

	// 4d. Merge related local subscriptions.
	for _, rsub := range related {
		sn := rsub.Season
		if sn <= 0 {
			sn = 1
		}
		ov := ensureSeason(sn)
		// Prefer active or the requested subscription ID when multiple rows share a season.
		if ov.SubscriptionID == 0 || rsub.ID == sub.ID || (ov.SubscriptionState != "active" && rsub.State == "active") {
			ov.SubscriptionID = rsub.ID
			ov.SubscriptionState = rsub.State
			ov.MissingEpisodes = append([]int(nil), rsub.MissingEpisodes...)
		}
		if rsub.TotalEpisodes > ov.EpisodeCount {
			ov.EpisodeCount = rsub.TotalEpisodes
		}
		if rsub.Year != "" && ov.Year == "" {
			ov.Year = rsub.Year
		}
		if rsub.DoubanID != "" && ov.DoubanID == "" {
			ov.DoubanID = rsub.DoubanID
		}
		if rsub.PosterURL != "" && ov.PosterURL == "" {
			ov.PosterURL = normalizeExternalPosterURL(rsub.PosterURL)
		}
		if ov.Source == "" {
			ov.Source = "subscription"
		}
	}

	// Ensure current subscription's season always exists.
	curSeason := sub.Season
	if curSeason <= 0 {
		curSeason = 1
	}
	ensureSeason(curSeason)

	// Fill intermediate seasons (e.g. if S1, S2, S5, S6, S7 discovered on Douban, expose S3, S4 too).
	maxSeason := 0
	for sn := range seasonsMap {
		if sn > maxSeason {
			maxSeason = sn
		}
	}
	if maxSeason > 1 && maxSeason <= maxAutoFilledSeasons {
		for sn := 1; sn <= maxSeason; sn++ {
			ensureSeason(sn)
		}
	}

	// Attach in-flight download episodes per season.
	seasons := make([]model.SubSeasonOverview, 0, len(seasonsMap))
	for sn, ov := range seasonsMap {
		ov.InFlightFullPack = inFlightFullBySeason[sn]
		if epsSet := inFlightEpsBySeason[sn]; len(epsSet) > 0 {
			eps := make([]int, 0, len(epsSet))
			for ep := range epsSet {
				eps = append(eps, ep)
			}
			sort.Ints(eps)
			ov.InFlightEpisodes = eps
		}
		seasons = append(seasons, *ov)
	}
	sort.Slice(seasons, func(i, j int) bool {
		return seasons[i].Season < seasons[j].Season
	})
	detail.Seasons = seasons
	return detail, nil
}

func (a *serverSubscribeAdapter) findMatchingEmbyItem(sub model.Subscription) *model.EmbyItem {
	if a.st == nil {
		return nil
	}
	itemType := "Series"
	if sub.MediaType == model.MediaTypeMovie {
		itemType = "Movie"
	}
	yearStr := strings.TrimSpace(sub.Year)
	if len(yearStr) > 4 {
		yearStr = yearStr[:4]
	}
	year, _ := strconv.Atoi(yearStr)
	item, err := a.st.FindEmbyItemForSubscription(itemType, sub.TMDBID, sub.Title, sub.OriginalTitle, year)
	if err != nil {
		return nil
	}
	return item
}

func (a *serverSubscribeAdapter) cachedDoubanSeasonSearch(ctx context.Context, title string) []model.DoubanItem {
	if a.douban == nil {
		return nil
	}
	ck := "subdetail:douban:v1:" + ai.NormalizeTitle(title)
	if a.st != nil {
		if raw, ok := a.st.CacheGet(ck); ok {
			if raw == "__MISS__" {
				return nil
			}
			var cached []model.DoubanItem
			if json.Unmarshal([]byte(raw), &cached) == nil {
				return cached
			}
		}
	}
	dbCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	items, err := a.douban.Search(dbCtx, title)
	cancel()
	if err != nil || len(items) == 0 {
		// Negative-cache misses/timeouts for 30m so subsequent clicks return in <2ms
		// instead of repeatedly stalling 5 seconds against rate-limited Douban search.
		if a.st != nil && ctx.Err() == nil {
			_ = a.st.CacheSet(ck, "__MISS__", 30*time.Minute)
		}
		return nil
	}
	if a.st != nil {
		if b, mErr := json.Marshal(items); mErr == nil {
			_ = a.st.CacheSet(ck, string(b), subDetailCacheTTL)
		}
	}
	return items
}

func (a *serverSubscribeAdapter) cachedDoubanDetail(ctx context.Context, doubanID string) *model.DoubanItem {
	doubanID = strings.TrimSpace(doubanID)
	if a.douban == nil || doubanID == "" {
		return nil
	}
	ck := "subdetail:doubandet:v1:" + doubanID
	if a.st != nil {
		if raw, ok := a.st.CacheGet(ck); ok {
			if raw == "__MISS__" {
				return nil
			}
			var cached model.DoubanItem
			if json.Unmarshal([]byte(raw), &cached) == nil && cached.DoubanID != "" {
				return &cached
			}
		}
	}
	dbCtx, cancel := context.WithTimeout(ctx, 4*time.Second)
	det, err := a.douban.GetDetail(dbCtx, doubanID)
	cancel()
	if err != nil || det == nil {
		if a.st != nil && ctx.Err() == nil {
			_ = a.st.CacheSet(ck, "__MISS__", 30*time.Minute)
		}
		return nil
	}
	if a.st != nil {
		if b, mErr := json.Marshal(det); mErr == nil {
			_ = a.st.CacheSet(ck, string(b), 24*time.Hour)
		}
	}
	return det
}

func (a *serverSubscribeAdapter) cachedTMDBTVDetails(ctx context.Context, sub model.Subscription) *ai.TMDBTVDetails {
	if a.ai == nil || a.ai.TMDB() == nil || a.cfgMgr == nil {
		return nil
	}
	if strings.TrimSpace(a.cfgMgr.ReadOnly().TMDB.APIKey) == "" {
		return nil
	}
	tmdbID := strings.TrimSpace(sub.TMDBID)
	ck := "subdetail:tmdb:v1:" + tmdbID + ":" + ai.NormalizeTitle(sub.Title)
	if a.st != nil {
		if raw, ok := a.st.CacheGet(ck); ok {
			if raw == "__MISS__" {
				return nil
			}
			var cached ai.TMDBTVDetails
			if json.Unmarshal([]byte(raw), &cached) == nil && cached.TMDBID != "" {
				return &cached
			}
		}
	}
	tCtx, cancel := context.WithTimeout(ctx, 2500*time.Millisecond)
	defer cancel()
	if tmdbID == "" {
		info, err := a.ai.TMDB().SearchAndVerify(tCtx, sub.Title, sub.Year, sub.MediaType)
		if err != nil || info == nil || info.TMDBID == "" {
			if a.st != nil {
				_ = a.st.CacheSet(ck, "__MISS__", 30*time.Minute)
			}
			return nil
		}
		tmdbID = info.TMDBID
	}
	det, err := a.ai.TMDB().GetTVDetails(tCtx, tmdbID)
	if err != nil || det == nil {
		if a.st != nil {
			_ = a.st.CacheSet(ck, "__MISS__", 30*time.Minute)
		}
		return nil
	}
	if a.st != nil {
		if b, mErr := json.Marshal(det); mErr == nil {
			_ = a.st.CacheSet(ck, string(b), subDetailCacheTTL)
		}
	}
	return det
}

func pickBestDoubanMatch(sub model.Subscription, items []model.DoubanItem) *model.DoubanItem {
	normTitle := ai.NormalizeTitle(sub.Title)
	isSeries := sub.MediaType == model.MediaTypeTV || sub.MediaType == model.MediaTypeAnime
	var best *model.DoubanItem
	bestScore := -1
	for i := range items {
		it := &items[i]
		if strings.TrimSpace(it.PosterURL) == "" {
			continue
		}
		score := 0
		if ai.NormalizeTitle(it.Title) == normTitle {
			score += 50
		} else if normTitle != "" && strings.Contains(ai.NormalizeTitle(it.Title), normTitle) {
			score += 20
		}
		itSeries := it.MediaType == model.MediaTypeTV || it.MediaType == model.MediaTypeAnime
		if isSeries == itSeries {
			score += 20
		}
		if isSeries && sub.Season > 0 && it.Season == sub.Season {
			score += 30
		}
		if sub.Year != "" && it.Year == sub.Year {
			score += 20
		}
		if score > bestScore {
			bestScore = score
			best = it
		}
	}
	return best
}

var (
	_ server.SubscribeInteractiveService       = (*serverSubscribeAdapter)(nil)
	_ server.SubscribeInteractiveSeasonService = (*serverSubscribeAdapter)(nil)
	_ server.SubscribeDetailService            = (*serverSubscribeAdapter)(nil)
	_ server.PosterResolverService             = (*serverSubscribeAdapter)(nil)
)

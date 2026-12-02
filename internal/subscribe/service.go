package subscribe

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"velabox/internal/applog"
	"velabox/internal/config"
	"velabox/internal/model"
	"velabox/internal/store"
)

// ErrSubscriptionNotFound indicates the requested subscription ID does not exist.
var ErrSubscriptionNotFound = errors.New("subscription not found")

// DoubanFetcher abstracts Douban RSS, collection, and subject detail fetching.
type DoubanFetcher interface {
	FetchUserRSS(ctx context.Context, userID string, interestTypes []string) ([]model.DoubanItem, error)
	FetchUserCollection(ctx context.Context, userID, interestType string, maxDays int) ([]model.DoubanItem, error)
	GetDetail(ctx context.Context, doubanID string) (*model.DoubanItem, error)
}

// EmbyChecker abstracts Emby media library existence and episode completeness checks.
type EmbyChecker interface {
	ExistsMovie(ctx context.Context, title, year, tmdbID string) (bool, error)
	MissingEpisodes(ctx context.Context, title, year, tmdbID string, season, totalEpisodes int) ([]int, error)
}

// MTeamSearcher abstracts M-Team torrent search and torrent file download.
type MTeamSearcher interface {
	Search(ctx context.Context, keyword string, categories []string) ([]model.MTeamTorrent, error)
	GenDownloadURL(ctx context.Context, torrentIDOrURL string) (string, error)
	DownloadTorrentBytes(ctx context.Context, downloadURL string) ([]byte, error)
}

// Downloader abstracts submitting a matched torrent to the download client.
type Downloader interface {
	SubmitTorrent(ctx context.Context, sub model.Subscription, torrent model.MTeamTorrent, torrentData []byte, downloadURL string) error
}

// ResultDownloader is an optional interface extending Downloader to return the persisted DownloadTask (with Hash).
type ResultDownloader interface {
	SubmitTorrentWithResult(ctx context.Context, sub model.Subscription, torrent model.MTeamTorrent, torrentData []byte, downloadURL string) (*model.DownloadTask, error)
}

// TorrentVerifier optionally verifies rule-matched M-Team candidate torrents using AI
// before submitting downloads, preventing false matches on Douban/media subscriptions.
type TorrentVerifier interface {
	VerifySubscriptionTorrents(ctx context.Context, sub model.Subscription, candidates []model.MTeamTorrent) (map[string]model.AITorrentVerifyVerdict, bool, error)
}

// UnavailableSummary summarizes active subscriptions that currently lack downloadable resources.
type UnavailableSummary struct {
	TotalActive     int                  `json:"total_active"`
	NoResourceCount int                  `json:"no_resource_count"`
	UnsearchedCount int                  `json:"unsearched_count"`
	ErrorCount      int                  `json:"error_count"`
	PartialCount    int                  `json:"partial_count"`
	Items           []model.Subscription `json:"items"`
}

// DoubanSyncResult summarizes a Douban synchronization run.
type DoubanSyncResult struct {
	StartedAt     time.Time         `json:"started_at"`
	FinishedAt    time.Time         `json:"finished_at"`
	Fetched       int               `json:"fetched"`
	SkippedSynced int               `json:"skipped_synced"`
	SkippedEmby   int               `json:"skipped_emby"`
	Subscribed    int               `json:"subscribed"`
	Searched      int               `json:"searched"`
	Downloaded    int               `json:"downloaded"`
	Errors        []string          `json:"errors,omitempty"`
	SearchResults []SubSearchResult `json:"search_results,omitempty"`
}

// SubSearchResult summarizes a subscription search & download attempt.
type SubSearchResult struct {
	SubscriptionID    int64                     `json:"subscription_id"`
	Title             string                    `json:"title"`
	MediaType         model.MediaType           `json:"media_type"`
	Season            int                       `json:"season,omitempty"`
	Status            string                    `json:"status"` // completed, downloaded, no_match, skipped, error
	KeywordsUsed      []string                  `json:"keywords_used,omitempty"`
	Candidates        int                       `json:"candidates"`
	Matched           int                       `json:"matched"`
	Downloaded        int                       `json:"downloaded"`
	DownloadedItems   []string                  `json:"downloaded_items,omitempty"`
	DownloadedDetails []model.SubDownloadedItem `json:"downloaded_details,omitempty"`
	MissingAfter      []int                     `json:"missing_after,omitempty"`
	Message           string                    `json:"message,omitempty"`
}

// Service manages media subscriptions, Douban synchronization, and M-Team auto-search.
type Service struct {
	cfgMgr   *config.Manager
	store    *store.Store
	douban   DoubanFetcher
	emby     EmbyChecker
	mteam    MTeamSearcher
	dl       Downloader
	verifier TorrentVerifier

	searchMu  sync.Mutex
	searching map[int64]struct{}
}

// NewService constructs a subscription and Douban sync service with decoupled dependencies.
func NewService(cfgMgr *config.Manager, st *store.Store, db DoubanFetcher, emby EmbyChecker, mt MTeamSearcher, dl Downloader) *Service {
	return &Service{
		cfgMgr:    cfgMgr,
		store:     st,
		douban:    db,
		emby:      emby,
		mteam:     mt,
		dl:        dl,
		searching: make(map[int64]struct{}),
	}
}

// SetTorrentVerifier configures an optional AI verifier to guard against mismatched torrents before downloading.
func (s *Service) SetTorrentVerifier(v TorrentVerifier) {
	if s != nil {
		s.verifier = v
	}
}

// hasLibraryCatalog reports whether an external Emby server or the built-in VelaCinema local catalog
// is enabled and wired for media existence and episode completeness checks.
func (s *Service) hasLibraryCatalog(cfg *config.Config) bool {
	return s != nil && s.emby != nil && cfg != nil && (cfg.Emby.Enabled || cfg.Media.Enabled)
}

func (s *Service) tryBeginSearch(id int64) bool {
	if id <= 0 {
		return true
	}
	s.searchMu.Lock()
	defer s.searchMu.Unlock()
	if s.searching == nil {
		s.searching = make(map[int64]struct{})
	}
	if _, active := s.searching[id]; active {
		return false
	}
	s.searching[id] = struct{}{}
	return true
}

func (s *Service) endSearch(id int64) {
	if id <= 0 {
		return
	}
	s.searchMu.Lock()
	delete(s.searching, id)
	s.searchMu.Unlock()
}

func (s *Service) getConfig() *config.Config {
	return s.cfgMgr.ReadOnly()
}

// AddOrUpdate initializes default fields (including MissingEpisodes for TV/Anime) and persists a subscription.
func (s *Service) AddOrUpdate(sub *model.Subscription) (int64, error) {
	if s.store == nil {
		return 0, errors.New("store is nil")
	}
	if sub == nil {
		return 0, errors.New("subscription is nil")
	}
	sub.Title = strings.TrimSpace(sub.Title)
	if sub.Title == "" {
		return 0, errors.New("subscription title is required")
	}
	sub.DoubanID = strings.TrimSpace(sub.DoubanID)
	if sub.MediaType == "" {
		sub.MediaType = model.MediaTypeMovie
	}
	if sub.State == "" {
		sub.State = "active"
	}
	if sub.Source == "" {
		sub.Source = "manual"
	}
	if sub.StartEpisode <= 0 {
		sub.StartEpisode = 1
	}

	isNewReq := sub.ID == 0
	if isSeriesType(sub.MediaType) && sub.Season <= 0 {
		sub.Season = 1
	}

	if isNewReq && sub.DoubanID != "" {
		if existing, err := s.store.FindSubscriptionByDouban(sub.DoubanID, sub.Season); err == nil && existing != nil {
			sub.ID = existing.ID
			sub.CreatedAt = existing.CreatedAt
			if sub.OriginalTitle == "" {
				sub.OriginalTitle = existing.OriginalTitle
			}
			if sub.Year == "" {
				sub.Year = existing.Year
			}
			if sub.TMDBID == "" {
				sub.TMDBID = existing.TMDBID
			}
			if sub.IMDbID == "" {
				sub.IMDbID = existing.IMDbID
			}
			if sub.PosterURL == "" {
				sub.PosterURL = existing.PosterURL
			}
			if sub.TotalEpisodes == 0 {
				sub.TotalEpisodes = existing.TotalEpisodes
			}
			if existing.State == "active" && sub.MissingEpisodes == nil && len(existing.MissingEpisodes) > 0 {
				sub.MissingEpisodes = append([]int(nil), existing.MissingEpisodes...)
			}
			if sub.State == "active" {
				sub.CompletedAt = time.Time{}
				if existing.State != "active" {
					sub.LastSearchStatus = ""
					sub.LastSearchMessage = ""
				}
			}
		}
	}

	if isSeriesType(sub.MediaType) {
		if (isNewReq || sub.MissingEpisodes == nil) && len(sub.MissingEpisodes) == 0 && sub.TotalEpisodes > 0 && sub.State != "completed" {
			start := sub.StartEpisode
			if start > sub.TotalEpisodes {
				start = 1
			}
			missing := make([]int, 0, sub.TotalEpisodes-start+1)
			for ep := start; ep <= sub.TotalEpisodes; ep++ {
				missing = append(missing, ep)
			}
			sub.MissingEpisodes = missing
		}
	}

	return s.store.UpsertSubscription(sub)
}

// List returns persisted subscriptions filtered by optional state ("" returns all).
func (s *Service) List(state string) ([]model.Subscription, error) {
	if s.store == nil {
		return nil, errors.New("store is nil")
	}
	return s.store.ListSubscriptions(state)
}

// ListPaged returns a single page of subscriptions, total matching count, and overall state counts.
func (s *Service) ListPaged(state, searchStatus, keyword string, limit, offset int) ([]model.Subscription, int, model.SubscriptionStats, error) {
	if s.store == nil {
		return nil, 0, model.SubscriptionStats{}, errors.New("store is nil")
	}
	return s.store.ListSubscriptionsPaged(state, searchStatus, keyword, limit, offset)
}

// Delete removes a subscription by ID.
func (s *Service) Delete(id int64) error {
	if s.store == nil {
		return errors.New("store is nil")
	}
	return s.store.DeleteSubscription(id)
}

// Get retrieves a single subscription by ID.
func (s *Service) Get(id int64) (*model.Subscription, error) {
	if s.store == nil {
		return nil, errors.New("store is nil")
	}
	sub, err := s.store.GetSubscription(id)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrSubscriptionNotFound
	}
	if err != nil {
		return nil, err
	}
	return sub, nil
}

// ListUnavailable returns active subscriptions that currently have no downloadable resources
// (searched with no match, search error, never searched yet, or partially downloaded with missing episodes).
func (s *Service) ListUnavailable() (*UnavailableSummary, error) {
	if s.store == nil {
		return nil, errors.New("store is nil")
	}
	active, err := s.store.ListSubscriptions("active")
	if err != nil {
		return nil, err
	}
	sum := &UnavailableSummary{
		TotalActive: len(active),
		Items:       make([]model.Subscription, 0, len(active)),
	}
	for _, sub := range active {
		switch sub.LastSearchStatus {
		case "no_resource":
			sum.NoResourceCount++
			sum.Items = append(sum.Items, sub)
		case "error":
			sum.ErrorCount++
			sum.Items = append(sum.Items, sub)
		case "":
			sum.UnsearchedCount++
			sum.Items = append(sum.Items, sub)
		case "downloaded":
			if isSeriesType(sub.MediaType) && len(sub.MissingEpisodes) > 0 {
				sum.PartialCount++
				sum.Items = append(sum.Items, sub)
			}
		}
	}
	// Prioritize confirmed no_resource -> error -> partial -> unsearched
	statusOrder := map[string]int{"no_resource": 0, "error": 1, "downloaded": 2, "": 3}
	sort.SliceStable(sum.Items, func(i, j int) bool {
		oi, oj := statusOrder[sum.Items[i].LastSearchStatus], statusOrder[sum.Items[j].LastSearchStatus]
		if oi != oj {
			return oi < oj
		}
		return sum.Items[i].UpdatedAt.After(sum.Items[j].UpdatedAt)
	})
	return sum, nil
}

// ListHistory returns subscription download and completion records.
func (s *Service) ListHistory(status, mediaType string, limit int) ([]model.SubscriptionDownload, error) {
	if s.store == nil {
		return nil, errors.New("store is nil")
	}
	return s.store.ListSubscriptionDownloads(status, mediaType, limit)
}

// ListHistoryPaged returns a single page of subscription download history, total count, and status counts.
func (s *Service) ListHistoryPaged(status, mediaType string, limit, offset int) ([]model.SubscriptionDownload, int, model.SubscriptionHistoryStats, error) {
	if s.store == nil {
		return nil, 0, model.SubscriptionHistoryStats{}, errors.New("store is nil")
	}
	return s.store.ListSubscriptionDownloadsPaged(status, mediaType, limit, offset)
}

// DeleteHistory deletes a subscription download/completion history record by ID.
func (s *Service) DeleteHistory(id int64) error {
	if s.store == nil {
		return errors.New("store is nil")
	}
	return s.store.DeleteSubscriptionDownload(id)
}

// ResubscribeFromHistory re-activates or creates an active subscription from a history record.
func (s *Service) ResubscribeFromHistory(id int64) (*model.Subscription, error) {
	if s.store == nil {
		return nil, errors.New("store is nil")
	}
	rec, err := s.store.GetSubscriptionDownload(id)
	if err != nil {
		return nil, err
	}
	if rec.SubscriptionID > 0 {
		if existing, getErr := s.Get(rec.SubscriptionID); getErr == nil && existing != nil {
			existing.State = "active"
			existing.LastSearchStatus = ""
			existing.LastSearchMessage = ""
			existing.CompletedAt = time.Time{}
			if isSeriesType(existing.MediaType) && existing.TotalEpisodes > 0 && len(existing.MissingEpisodes) == 0 {
				start := existing.StartEpisode
				if start <= 0 || start > existing.TotalEpisodes {
					start = 1
				}
				missing := make([]int, 0, existing.TotalEpisodes-start+1)
				for ep := start; ep <= existing.TotalEpisodes; ep++ {
					missing = append(missing, ep)
				}
				existing.MissingEpisodes = missing
			}
			if _, err := s.AddOrUpdate(existing); err != nil {
				return nil, err
			}
			return existing, nil
		}
	}
	cfg := s.getConfig()
	sub := &model.Subscription{
		Title:         rec.Title,
		OriginalTitle: rec.OriginalTitle,
		Year:          rec.Year,
		MediaType:     rec.MediaType,
		DoubanID:      rec.DoubanID,
		TMDBID:        rec.TMDBID,
		Season:        rec.Season,
		TotalEpisodes: rec.TotalEpisodes,
		StartEpisode:  1,
		PreferFree:    cfg.Subscribe.DefaultFilter.PreferFree,
		State:         "active",
		Source:        "manual",
	}
	newID, err := s.AddOrUpdate(sub)
	if err != nil {
		return nil, err
	}
	sub.ID = newID
	return sub, nil
}

// SyncDouban fetches Douban wish/do/collect records for configured users, checks Emby completeness,
// automatically creates/updates subscriptions, and triggers immediate search if configured.
func (s *Service) SyncDouban(ctx context.Context) (*DoubanSyncResult, error) {
	if s.store == nil {
		return nil, errors.New("store is nil")
	}
	if s.douban == nil {
		return nil, errors.New("douban client is nil")
	}

	res := &DoubanSyncResult{
		StartedAt: time.Now(),
	}
	applog.Info("subscribe", "开始同步豆瓣想看/在看列表")
	defer func() {
		res.FinishedAt = time.Now()
		if len(res.Errors) > 0 {
			applog.Warnf("subscribe", "豆瓣同步结束（含 %d 条异常）：拉取 %d 条，新增订阅 %d，在库跳过 %d，已推送下载 %d（首条异常: %s）",
				len(res.Errors), res.Fetched, res.Subscribed, res.SkippedEmby, res.Downloaded, res.Errors[0])
		} else {
			applog.Infof("subscribe", "豆瓣同步完成：拉取 %d 条，新增订阅 %d，在库跳过 %d，自动搜索 %d，推送下载 %d",
				res.Fetched, res.Subscribed, res.SkippedEmby, res.Searched, res.Downloaded)
		}
	}()

	cfg := s.getConfig()
	dbCfg := cfg.Douban
	if len(dbCfg.Users) == 0 {
		return res, nil
	}

	interestTypes := dbCfg.Types
	if len(interestTypes) == 0 {
		interestTypes = []string{"wish", "do"}
	}
	syncMode := strings.ToLower(strings.TrimSpace(dbCfg.SyncMode))
	if syncMode == "" {
		syncMode = "rss"
	}

	type syncedCacheKey struct {
		userID       string
		interestType string
	}
	syncedByKey := make(map[syncedCacheKey]map[string]struct{})
	loadSyncedSet := func(uid, itype string) (map[string]struct{}, error) {
		k := syncedCacheKey{userID: uid, interestType: itype}
		if set, ok := syncedByKey[k]; ok {
			return set, nil
		}
		set, err := s.store.ListSyncedDoubanIDs(uid, itype)
		if err != nil {
			return nil, err
		}
		syncedByKey[k] = set
		return set, nil
	}

	for _, rawUser := range dbCfg.Users {
		if err := ctx.Err(); err != nil {
			return res, err
		}
		userID := strings.TrimSpace(rawUser)
		if userID == "" {
			continue
		}

		var fetched []model.DoubanItem
		if syncMode == "full" {
			for _, rawType := range interestTypes {
				itype := strings.ToLower(strings.TrimSpace(rawType))
				if itype == "" {
					continue
				}
				items, err := s.douban.FetchUserCollection(ctx, userID, itype, dbCfg.Days)
				if err != nil {
					res.Errors = append(res.Errors, fmt.Sprintf("fetch collection %s/%s: %v", userID, itype, err))
					continue
				}
				fetched = append(fetched, items...)
			}
		} else {
			items, err := s.douban.FetchUserRSS(ctx, userID, interestTypes)
			if err != nil {
				res.Errors = append(res.Errors, fmt.Sprintf("fetch rss %s: %v", userID, err))
				continue
			}
			if dbCfg.Days > 0 {
				now := time.Now()
				cutoff := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, now.Location()).AddDate(0, 0, -dbCfg.Days)
				for _, it := range items {
					if !it.MarkedAt.IsZero() && it.MarkedAt.Before(cutoff) {
						continue
					}
					fetched = append(fetched, it)
				}
			} else {
				fetched = append(fetched, items...)
			}
		}

		for _, item := range fetched {
			if err := ctx.Err(); err != nil {
				return res, err
			}
			if item.DoubanID == "" {
				continue
			}
			if item.UserID == "" {
				item.UserID = userID
			}
			res.Fetched++

			syncedSet, err := loadSyncedSet(item.UserID, item.InterestType)
			if err != nil {
				res.Errors = append(res.Errors, fmt.Sprintf("check synced %s: %v", item.DoubanID, err))
				continue
			}
			if _, synced := syncedSet[item.DoubanID]; synced {
				res.SkippedSynced++
				continue
			}

			detail, err := s.douban.GetDetail(ctx, item.DoubanID)
			if err != nil || detail == nil {
				res.Errors = append(res.Errors, fmt.Sprintf("detail %s (%s): %v", item.DoubanID, item.Title, err))
				continue
			}
			// Preserve user / interest metadata on enriched detail
			if detail.DoubanID == "" {
				detail.DoubanID = item.DoubanID
			}
			detail.UserID = item.UserID
			detail.InterestType = item.InterestType
			if !item.MarkedAt.IsZero() {
				detail.MarkedAt = item.MarkedAt
			}
			if detail.MediaType == "" {
				detail.MediaType = model.MediaTypeMovie
			}

			// Check Emby / built-in VelaCinema library completeness
			var embyMissing []int
			if s.hasLibraryCatalog(cfg) {
				if isSeriesType(detail.MediaType) {
					season := detail.Season
					if season <= 0 {
						season = 1
					}
					missing, embyErr := s.emby.MissingEpisodes(ctx, detail.Title, detail.Year, "", season, detail.EpisodesCount)
					if embyErr == nil {
						if detail.EpisodesCount > 0 && len(missing) == 0 {
							if recErr := s.store.RecordDoubanSync(*detail, "skipped_emby"); recErr == nil {
								syncedSet[detail.DoubanID] = struct{}{}
							}
							res.SkippedEmby++
							continue
						}
						embyMissing = filterEpisodesFrom(missing, 1)
					}
				} else {
					exists, embyErr := s.emby.ExistsMovie(ctx, detail.Title, detail.Year, "")
					if embyErr == nil {
						if exists {
							if recErr := s.store.RecordDoubanSync(*detail, "skipped_emby"); recErr == nil {
								syncedSet[detail.DoubanID] = struct{}{}
							}
							res.SkippedEmby++
							continue
						}
					}
				}
			}

			var createdSub *model.Subscription
			if dbCfg.AutoSubscribe {
				season := 0
				if isSeriesType(detail.MediaType) {
					season = detail.Season
					if season <= 0 {
						season = 1
					}
				}

				existing, findErr := s.store.FindSubscriptionByDouban(detail.DoubanID, season)
				if findErr == nil && existing != nil {
					// Already subscribed: update any newly discovered metadata without duplicating
					updated := false
					if existing.TotalEpisodes == 0 && detail.EpisodesCount > 0 {
						existing.TotalEpisodes = detail.EpisodesCount
						updated = true
					}
					if existing.IMDbID == "" && detail.IMDbID != "" {
						existing.IMDbID = detail.IMDbID
						updated = true
					}
					if existing.PosterURL == "" && detail.PosterURL != "" {
						existing.PosterURL = detail.PosterURL
						updated = true
					}
					if existing.OriginalTitle == "" && detail.OriginalTitle != "" {
						existing.OriginalTitle = detail.OriginalTitle
						updated = true
					}
					if updated {
						_, _ = s.AddOrUpdate(existing)
					}
					if recErr := s.store.RecordDoubanSync(*detail, "exists_subscription"); recErr != nil {
						res.Errors = append(res.Errors, fmt.Sprintf("record sync %s: %v", detail.DoubanID, recErr))
					} else {
						syncedSet[detail.DoubanID] = struct{}{}
					}
				} else if findErr != nil && !errors.Is(findErr, sql.ErrNoRows) {
					res.Errors = append(res.Errors, fmt.Sprintf("find subscription %s: %v", detail.DoubanID, findErr))
					continue
				} else {
					sub := &model.Subscription{
						Title:           detail.Title,
						OriginalTitle:   detail.OriginalTitle,
						Year:            detail.Year,
						MediaType:       detail.MediaType,
						DoubanID:        detail.DoubanID,
						IMDbID:          detail.IMDbID,
						Season:          season,
						TotalEpisodes:   detail.EpisodesCount,
						StartEpisode:    1,
						MissingEpisodes: embyMissing,
						PreferFree:      cfg.Subscribe.DefaultFilter.PreferFree,
						State:           "active",
						Source:          "douban",
						PosterURL:       detail.PosterURL,
					}
					id, addErr := s.AddOrUpdate(sub)
					if addErr != nil {
						res.Errors = append(res.Errors, fmt.Sprintf("add subscription %s: %v", detail.Title, addErr))
						continue
					}
					sub.ID = id
					createdSub = sub
					res.Subscribed++
					if recErr := s.store.RecordDoubanSync(*detail, "subscribed"); recErr != nil {
						res.Errors = append(res.Errors, fmt.Sprintf("record sync %s: %v", detail.DoubanID, recErr))
					} else {
						syncedSet[detail.DoubanID] = struct{}{}
					}
				}
			} else {
				if recErr := s.store.RecordDoubanSync(*detail, "recorded"); recErr != nil {
					res.Errors = append(res.Errors, fmt.Sprintf("record sync %s: %v", detail.DoubanID, recErr))
				} else {
					syncedSet[detail.DoubanID] = struct{}{}
				}
			}

			// Immediately search newly created subscription if AutoSearch is enabled,
			// reusing the just-saved subscription + empty history and skipping redundant Emby verification.
			if dbCfg.AutoSearch && createdSub != nil && createdSub.ID > 0 && s.mteam != nil && s.dl != nil {
				res.Searched++
				emptyHist := newEmptySubDownloadHistory()
				sr, searchErr := s.searchLoadedSubscription(ctx, *createdSub, true, emptyHist)
				if searchErr != nil {
					res.Errors = append(res.Errors, fmt.Sprintf("auto search %s (sub=%d): %v", detail.Title, createdSub.ID, searchErr))
				}
				if sr != nil {
					res.SearchResults = append(res.SearchResults, *sr)
					res.Downloaded += sr.Downloaded
				}
			}
		}
	}

	return res, nil
}

// SearchSubscription refreshes Emby completion status for a subscription, searches M-Team,
// filters & ranks candidates, submits the best matching torrent(s), and updates subscription state.
func (s *Service) SearchSubscription(ctx context.Context, subID int64) (*SubSearchResult, error) {
	return s.searchSubscription(ctx, subID, false)
}

func (s *Service) searchSubscription(ctx context.Context, subID int64, skipEmbyCheck bool) (res *SubSearchResult, err error) {
	defer func() {
		if err != nil {
			applog.Errorf("subscribe", "订阅 #%d 追踪搜索异常: %v", subID, err)
			return
		}
		if res == nil || res.Status == "skipped" {
			return
		}
		seasonTag := ""
		if res.Season > 0 {
			seasonTag = fmt.Sprintf(" S%02d", res.Season)
		}
		switch res.Status {
		case "downloaded":
			applog.Infof("subscribe", "订阅追踪命中并推送下载: 《%s》%s（候选 %d / 命中 %d / 推送 %d，资源: %s）",
				res.Title, seasonTag, res.Candidates, res.Matched, res.Downloaded, strings.Join(res.DownloadedItems, "; "))
		case "completed":
			applog.Infof("subscribe", "订阅追踪已完成入库: 《%s》%s（%s）", res.Title, seasonTag, res.Message)
		case "error":
			applog.Errorf("subscribe", "订阅追踪失败: 《%s》%s -> %s", res.Title, seasonTag, res.Message)
		default:
			missInfo := ""
			if len(res.MissingAfter) > 0 {
				missInfo = fmt.Sprintf("，仍缺 %d 集", len(res.MissingAfter))
			}
			applog.Infof("subscribe", "订阅追踪巡检: 《%s》%s -> %s（候选 %d / 命中 %d%s）",
				res.Title, seasonTag, firstNonEmptyStr(res.Message, res.Status), res.Candidates, res.Matched, missInfo)
		}
	}()
	if !s.tryBeginSearch(subID) {
		return &SubSearchResult{
			SubscriptionID: subID,
			Status:         "skipped",
			Message:        "该订阅正在搜索中，请稍候",
		}, nil
	}
	defer s.endSearch(subID)

	sub, err := s.Get(subID)
	if err != nil {
		return nil, err
	}
	return s.searchLoadedSubscriptionLocked(ctx, *sub, skipEmbyCheck, nil)
}

func (s *Service) searchLoadedSubscription(
	ctx context.Context,
	loadedSub model.Subscription,
	skipEmbyCheck bool,
	preloadedHist *subDownloadHistory,
) (*SubSearchResult, error) {
	if !s.tryBeginSearch(loadedSub.ID) {
		return &SubSearchResult{
			SubscriptionID: loadedSub.ID,
			Title:          loadedSub.Title,
			MediaType:      loadedSub.MediaType,
			Season:         loadedSub.Season,
			Status:         "skipped",
			Message:        "该订阅正在搜索中，请稍候",
		}, nil
	}
	defer s.endSearch(loadedSub.ID)
	return s.searchLoadedSubscriptionLocked(ctx, loadedSub, skipEmbyCheck, preloadedHist)
}

func (s *Service) searchLoadedSubscriptionLocked(
	ctx context.Context,
	loadedSub model.Subscription,
	skipEmbyCheck bool,
	preloadedHist *subDownloadHistory,
) (*SubSearchResult, error) {
	subCopy := loadedSub
	if loadedSub.MissingEpisodes != nil {
		subCopy.MissingEpisodes = append([]int(nil), loadedSub.MissingEpisodes...)
	}
	sub := &subCopy

	res := &SubSearchResult{
		SubscriptionID: sub.ID,
		Title:          sub.Title,
		MediaType:      sub.MediaType,
		Season:         sub.Season,
	}

	cfg := s.getConfig()
	var dlHistory subDownloadHistory
	if preloadedHist != nil {
		dlHistory = *preloadedHist
	} else {
		dlHistory = s.loadSubDownloadHistory(sub.ID, sub.MediaType)
	}
	hadMissingBeforeSync := len(sub.MissingEpisodes) > 0
	resolvedAll := false

	// 1. Check Emby / built-in VelaCinema library first to refresh completion / missing episode status
	if !skipEmbyCheck && s.hasLibraryCatalog(cfg) {
		if isSeriesType(sub.MediaType) {
			season := sub.Season
			if season <= 0 {
				season = 1
			}
			missing, embyErr := s.emby.MissingEpisodes(ctx, sub.Title, sub.Year, sub.TMDBID, season, sub.TotalEpisodes)
			if embyErr == nil {
				filtered := filterEpisodesFrom(missing, sub.StartEpisode)
				if sub.TotalEpisodes > 0 && len(filtered) == 0 {
					now := time.Now()
					sub.MissingEpisodes = nil
					sub.State = "completed"
					sub.LastSearchedAt = now
					sub.LastSearchStatus = "completed"
					sub.LastSearchMessage = "媒体库已存在全部剧集"
					sub.CompletedAt = now
					persisted, finalSub, _ := s.persistSearchOutcome(loadedSub, sub, searchPersistOpts{
						completedBySearch: true,
						resolvedAll:       true,
					})
					if persisted && finalSub != nil && finalSub.State == "completed" {
						s.recordEmbyCompletedHistory(*finalSub, "媒体库已存在全部剧集")
					}
					res.Status = "completed"
					res.Message = "all episodes already exist in media library"
					return res, nil
				}
				if len(filtered) > 0 {
					// Never restore episodes already subtracted from sub.MissingEpisodes.
					if len(sub.MissingEpisodes) > 0 {
						currentSet := make(map[int]struct{}, len(sub.MissingEpisodes))
						for _, ep := range sub.MissingEpisodes {
							if ep > 0 {
								currentSet[ep] = struct{}{}
							}
						}
						filtered = intersectEpisodes(filtered, currentSet)
					}
					// Never restore episodes already in-flight as downloading/completed.
					if dlHistory.inFlightFullPack {
						filtered = nil
						resolvedAll = true
					} else if len(filtered) > 0 && len(dlHistory.inFlightEpisodes) > 0 {
						filtered = subtractEpisodeSet(filtered, dlHistory.inFlightEpisodes)
					}
					sub.MissingEpisodes = filtered
				}
			}
		} else {
			exists, embyErr := s.emby.ExistsMovie(ctx, sub.Title, sub.Year, sub.TMDBID)
			if embyErr == nil && exists {
				now := time.Now()
				sub.State = "completed"
				sub.LastSearchedAt = now
				sub.LastSearchStatus = "completed"
				sub.LastSearchMessage = "媒体库已存在该影片"
				sub.CompletedAt = now
				persisted, finalSub, _ := s.persistSearchOutcome(loadedSub, sub, searchPersistOpts{
					completedBySearch: true,
				})
				if persisted && finalSub != nil && finalSub.State == "completed" {
					s.recordEmbyCompletedHistory(*finalSub, "媒体库已存在该影片")
				}
				res.Status = "completed"
				res.Message = "movie already exists in media library"
				return res, nil
			}
		}
	}

	// Exclude any active in-flight episodes from tracked MissingEpisodes (even if Emby is disabled/nil).
	if isSeriesType(sub.MediaType) && len(sub.MissingEpisodes) > 0 {
		if dlHistory.inFlightFullPack {
			sub.MissingEpisodes = nil
			resolvedAll = true
		} else if len(dlHistory.inFlightEpisodes) > 0 {
			sub.MissingEpisodes = subtractEpisodeSet(sub.MissingEpisodes, dlHistory.inFlightEpisodes)
		}
	}

	// If this is a finite-episode series and all missing episodes are already in-flight / subtracted,
	// skip searching to avoid duplicate downloads while waiting for completion & Emby scan.
	if isSeriesType(sub.MediaType) && sub.TotalEpisodes > 0 && len(sub.MissingEpisodes) == 0 &&
		(hadMissingBeforeSync || len(dlHistory.torrentIDs) > 0 || dlHistory.inFlightFullPack) {
		sub.LastSearchedAt = time.Now()
		sub.LastSearchStatus = "downloaded"
		sub.LastSearchMessage = "缺失剧集已推送下载，等待下载完成与入库"
		_, _, _ = s.persistSearchOutcome(loadedSub, sub, searchPersistOpts{
			resolvedAll: resolvedAll,
		})
		res.Status = "skipped"
		res.Message = sub.LastSearchMessage
		return res, nil
	}

	if s.mteam == nil {
		res.Status = "error"
		res.Message = "mteam searcher is not configured"
		return res, errors.New("mteam searcher is nil")
	}
	if s.dl == nil {
		res.Status = "error"
		res.Message = "downloader is not configured"
		return res, errors.New("downloader is nil")
	}

	// 2 & 3. Search M-Team with fallback keywords and filter/rank candidates.
	res.KeywordsUsed = buildSearchKeywords(*sub)
	candidates, matched, err := s.searchCandidates(ctx, *sub, cfg.Subscribe.DefaultFilter, cfg.Subscribe.OrderBy, dlHistory.torrentIDs)
	if err != nil {
		sub.LastSearchedAt = time.Now()
		sub.LastSearchStatus = "error"
		sub.LastSearchMessage = err.Error()
		sub.LastCandidates = 0
		sub.LastMatched = 0
		if _, finalSub, _ := s.persistSearchOutcome(loadedSub, sub, searchPersistOpts{
			updateCounts: true,
			resolvedAll:  resolvedAll,
		}); finalSub != nil {
			sub = finalSub
		}
		res.Status = "error"
		res.Message = err.Error()
		res.MissingAfter = append([]int(nil), sub.MissingEpisodes...)
		return res, err
	}
	res.Candidates = len(candidates)
	res.Matched = len(matched)

	if len(matched) == 0 {
		sub.LastSearchedAt = time.Now()
		sub.LastSearchStatus = "no_resource"
		sub.LastCandidates = len(candidates)
		sub.LastMatched = 0
		if len(candidates) == 0 {
			sub.LastSearchMessage = "M-Team 暂未检索到相关资源"
		} else {
			sub.LastSearchMessage = fmt.Sprintf("检索到 %d 条候选，均未满足过滤条件", len(candidates))
		}
		if _, finalSub, _ := s.persistSearchOutcome(loadedSub, sub, searchPersistOpts{
			updateCounts: true,
			resolvedAll:  resolvedAll,
		}); finalSub != nil {
			sub = finalSub
		}
		res.Status = "no_match"
		res.Message = sub.LastSearchMessage
		res.MissingAfter = append([]int(nil), sub.MissingEpisodes...)
		return res, nil
	}

	// Skip any candidate torrent_id already recorded in subscription_downloads for this subscription.
	alreadySubmitted := 0
	freshMatched := make([]matchedCandidate, 0, len(matched))
	for _, mc := range matched {
		if tid := strings.TrimSpace(mc.torrent.ID); tid != "" {
			if _, exists := dlHistory.torrentIDs[tid]; exists {
				alreadySubmitted++
				continue
			}
		}
		freshMatched = append(freshMatched, mc)
	}
	if len(freshMatched) == 0 && alreadySubmitted > 0 {
		sub.LastSearchedAt = time.Now()
		sub.LastCandidates = len(candidates)
		sub.LastMatched = len(matched)
		sub.LastSearchStatus = "downloaded"
		sub.LastSearchMessage = fmt.Sprintf("匹配的 %d 条资源已推送下载，暂无新资源", alreadySubmitted)
		if _, finalSub, _ := s.persistSearchOutcome(loadedSub, sub, searchPersistOpts{
			updateCounts: true,
			resolvedAll:  resolvedAll,
		}); finalSub != nil {
			sub = finalSub
		}
		res.Status = "skipped"
		res.Message = sub.LastSearchMessage
		res.MissingAfter = append([]int(nil), sub.MissingEpisodes...)
		return res, nil
	}

	// 3.5. Optional AI verification guard to prevent downloading wrong movies/shows (e.g. remakes,
	// live-action vs anime adaptations, substring title collisions, or wrong seasons).
	if s.verifier != nil && len(freshMatched) > 0 {
		verifyTorrents := make([]model.MTeamTorrent, len(freshMatched))
		for i, mc := range freshMatched {
			verifyTorrents[i] = mc.torrent
		}
		if verdicts, _, vErr := s.verifier.VerifySubscriptionTorrents(ctx, *sub, verifyTorrents); vErr == nil && len(verdicts) > 0 {
			verified := make([]matchedCandidate, 0, len(freshMatched))
			rejected := 0
			firstReason := ""
			for _, mc := range freshMatched {
				key := strings.TrimSpace(mc.torrent.ID)
				if key == "" {
					key = strings.TrimSpace(mc.torrent.Title)
				}
				if v, ok := verdicts[key]; ok && !v.Match && v.Confidence >= 0.65 {
					rejected++
					if firstReason == "" && strings.TrimSpace(v.Reason) != "" {
						firstReason = strings.TrimSpace(v.Reason)
					}
					continue
				}
				verified = append(verified, mc)
			}
			if rejected > 0 && len(verified) == 0 {
				sub.LastSearchedAt = time.Now()
				sub.LastCandidates = len(candidates)
				sub.LastMatched = 0
				sub.LastSearchStatus = "no_resource"
				if firstReason != "" {
					sub.LastSearchMessage = fmt.Sprintf("AI 核验拦截 %d 条疑似错配种子（%s）", rejected, firstReason)
				} else {
					sub.LastSearchMessage = fmt.Sprintf("AI 核验拦截 %d 条疑似错配种子，已避免误下载", rejected)
				}
				if _, finalSub, _ := s.persistSearchOutcome(loadedSub, sub, searchPersistOpts{
					updateCounts: true,
					resolvedAll:  resolvedAll,
				}); finalSub != nil {
					sub = finalSub
				}
				res.Matched = 0
				res.Status = "no_match"
				res.Message = sub.LastSearchMessage
				res.MissingAfter = append([]int(nil), sub.MissingEpisodes...)
				return res, nil
			}
			freshMatched = verified
		}
	}

	// 4. Select and submit best torrent(s)
	var (
		submitErr            error
		skippedAlreadyPushed bool
		downloadedEps        map[int]struct{}
	)
	if isSeriesType(sub.MediaType) {
		var seriesResolvedAll bool
		skippedAlreadyPushed, seriesResolvedAll, downloadedEps, submitErr = s.downloadSeriesMatches(ctx, sub, freshMatched, dlHistory, res)
		if seriesResolvedAll {
			resolvedAll = true
		}
	} else {
		submitErr = s.downloadMovieMatch(ctx, sub, freshMatched, res)
	}

	now := time.Now()
	sub.LastSearchedAt = now
	sub.LastCandidates = len(candidates)
	sub.LastMatched = len(matched)
	completedBySearch := sub.State == "completed"
	if res.Downloaded > 0 {
		if completedBySearch {
			sub.LastSearchStatus = "completed"
			sub.CompletedAt = now
			sub.LastSearchMessage = fmt.Sprintf("已推送下载 %d 个种子（订阅已完成）", res.Downloaded)
		} else if isSeriesType(sub.MediaType) && sub.TotalEpisodes == 0 {
			sub.LastSearchStatus = "downloaded"
			sub.LastSearchMessage = fmt.Sprintf("已推送下载 %d 个种子（连载追更中）", res.Downloaded)
		} else {
			sub.LastSearchStatus = "downloaded"
			sub.LastSearchMessage = fmt.Sprintf("已推送下载 %d 个种子，仍缺 %d 集", res.Downloaded, len(sub.MissingEpisodes))
		}
	} else if submitErr != nil {
		sub.LastSearchStatus = "error"
		sub.LastSearchMessage = submitErr.Error()
	} else if skippedAlreadyPushed || alreadySubmitted > 0 {
		sub.LastSearchStatus = "downloaded"
		sub.LastSearchMessage = "匹配资源均已推送下载，暂无新剧集更新"
	} else {
		sub.LastSearchStatus = "no_resource"
		sub.LastSearchMessage = fmt.Sprintf("匹配 %d 条资源，但暂未覆盖缺失集数", len(matched))
	}
	if _, finalSub, upErr := s.persistSearchOutcome(loadedSub, sub, searchPersistOpts{
		updateCounts:      true,
		completedBySearch: completedBySearch,
		resolvedAll:       resolvedAll,
		downloadedCount:   res.Downloaded,
		downloadedEps:     downloadedEps,
	}); upErr != nil && submitErr == nil {
		submitErr = upErr
	} else if finalSub != nil {
		sub = finalSub
	}
	res.MissingAfter = append([]int(nil), sub.MissingEpisodes...)

	if res.Downloaded > 0 {
		res.Status = "downloaded"
		return res, nil
	}
	if submitErr != nil {
		res.Status = "error"
		res.Message = submitErr.Error()
		return res, submitErr
	}
	if skippedAlreadyPushed || alreadySubmitted > 0 {
		res.Status = "skipped"
		res.Message = sub.LastSearchMessage
		return res, nil
	}
	res.Status = "no_match"
	res.Message = sub.LastSearchMessage
	return res, nil
}

type searchPersistOpts struct {
	updateCounts      bool
	completedBySearch bool
	resolvedAll       bool
	downloadedCount   int
	downloadedEps     map[int]struct{}
}

// persistSearchOutcome reloads the live subscription row before persisting search-owned
// fields so concurrent user edits, pauses, deletions, or organizer episode subtractions
// are never clobbered by stale search snapshots.
func (s *Service) persistSearchOutcome(
	loaded model.Subscription,
	searched *model.Subscription,
	opts searchPersistOpts,
) (bool, *model.Subscription, error) {
	if s.store == nil || searched == nil {
		return false, searched, nil
	}
	if searched.ID <= 0 {
		_, err := s.store.UpsertSubscription(searched)
		return err == nil, searched, err
	}

	latest, err := s.store.GetSubscription(searched.ID)
	if errors.Is(err, sql.ErrNoRows) || (err == nil && latest == nil) {
		return false, nil, nil
	}
	if err != nil {
		return false, nil, err
	}

	latest.LastSearchedAt = searched.LastSearchedAt
	latest.LastSearchStatus = searched.LastSearchStatus
	latest.LastSearchMessage = searched.LastSearchMessage
	if opts.updateCounts {
		latest.LastCandidates = searched.LastCandidates
		latest.LastMatched = searched.LastMatched
	}

	if isSeriesType(latest.MediaType) && latest.Season == loaded.Season {
		mergeMissingEpisodes(latest, loaded, searched, opts.resolvedAll, opts.downloadedEps)
	}

	shouldComplete := opts.completedBySearch
	if !shouldComplete && opts.downloadedCount > 0 && isSeriesType(latest.MediaType) &&
		latest.Season == loaded.Season && latest.TotalEpisodes > 0 && len(latest.MissingEpisodes) == 0 {
		shouldComplete = true
	}
	if isSeriesType(latest.MediaType) && (latest.Season != loaded.Season || len(latest.MissingEpisodes) > 0) {
		shouldComplete = false
	}

	// Preserve user-paused state; only transition active -> completed.
	if latest.State == "active" && shouldComplete {
		latest.State = "completed"
		if !searched.CompletedAt.IsZero() {
			latest.CompletedAt = searched.CompletedAt
		} else if latest.CompletedAt.IsZero() {
			latest.CompletedAt = time.Now()
		}
	}

	if opts.downloadedCount > 0 {
		if latest.State == "completed" {
			latest.LastSearchStatus = "completed"
			latest.LastSearchMessage = fmt.Sprintf("已推送下载 %d 个种子（订阅已完成）", opts.downloadedCount)
		} else if isSeriesType(latest.MediaType) && latest.TotalEpisodes == 0 {
			latest.LastSearchStatus = "downloaded"
			latest.LastSearchMessage = fmt.Sprintf("已推送下载 %d 个种子（连载追更中）", opts.downloadedCount)
		} else if isSeriesType(latest.MediaType) {
			latest.LastSearchStatus = "downloaded"
			latest.LastSearchMessage = fmt.Sprintf("已推送下载 %d 个种子，仍缺 %d 集", opts.downloadedCount, len(latest.MissingEpisodes))
		} else {
			latest.LastSearchStatus = "downloaded"
			latest.LastSearchMessage = fmt.Sprintf("已推送下载 %d 个种子", opts.downloadedCount)
		}
	}

	if _, err := s.store.UpsertSubscription(latest); err != nil {
		return false, latest, err
	}
	return true, latest, nil
}

func mergeMissingEpisodes(
	latest *model.Subscription,
	loaded model.Subscription,
	searched *model.Subscription,
	resolvedAll bool,
	downloadedEps map[int]struct{},
) {
	if resolvedAll && latest.TotalEpisodes <= loaded.TotalEpisodes {
		latest.MissingEpisodes = nil
		return
	}
	if len(loaded.MissingEpisodes) > 0 {
		afterSet := make(map[int]struct{}, len(searched.MissingEpisodes))
		for _, ep := range searched.MissingEpisodes {
			if ep > 0 {
				afterSet[ep] = struct{}{}
			}
		}
		resolved := make(map[int]struct{})
		for _, ep := range loaded.MissingEpisodes {
			if ep > 0 {
				if _, stillMissing := afterSet[ep]; !stillMissing {
					resolved[ep] = struct{}{}
				}
			}
		}
		for ep := range downloadedEps {
			resolved[ep] = struct{}{}
		}
		if len(resolved) > 0 {
			latest.MissingEpisodes = subtractEpisodeSet(latest.MissingEpisodes, resolved)
		}
		return
	}
	if len(latest.MissingEpisodes) == 0 {
		if len(searched.MissingEpisodes) > 0 {
			latest.MissingEpisodes = append([]int(nil), searched.MissingEpisodes...)
		}
		return
	}
	if len(downloadedEps) > 0 {
		latest.MissingEpisodes = subtractEpisodeSet(latest.MissingEpisodes, downloadedEps)
	}
}

const maxSearchAllWorkers = 3

func (s *Service) searchActiveSubscription(ctx context.Context, sub model.Subscription) (*SubSearchResult, error) {
	if !s.tryBeginSearch(sub.ID) {
		return &SubSearchResult{
			SubscriptionID: sub.ID,
			Title:          sub.Title,
			MediaType:      sub.MediaType,
			Season:         sub.Season,
			Status:         "skipped",
			Message:        "该订阅正在搜索中，请稍候",
		}, nil
	}
	defer s.endSearch(sub.ID)

	fresh, err := s.Get(sub.ID)
	if errors.Is(err, ErrSubscriptionNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if fresh == nil || fresh.State != "active" {
		return nil, nil
	}
	return s.searchLoadedSubscriptionLocked(ctx, *fresh, false, nil)
}

// SearchAllActive runs subscription search across all "active" subscriptions using a
// bounded concurrent worker pool, reloading each live row right before searching to skip
// subscriptions deleted, paused, or completed mid-sweep, and preserving deterministic order.
func (s *Service) SearchAllActive(ctx context.Context) (results []SubSearchResult, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	subs, err := s.List("active")
	if err != nil {
		applog.Errorf("subscribe", "拉取活跃订阅列表失败: %v", err)
		return nil, err
	}
	if len(subs) == 0 {
		applog.Debug("subscribe", "当前无活跃订阅需要巡检")
		return []SubSearchResult{}, nil
	}
	applog.Infof("subscribe", "开始定时巡检 %d 个活跃订阅", len(subs))
	defer func() {
		if err != nil {
			applog.Warnf("subscribe", "活跃订阅巡检中断: %v", err)
			return
		}
		dlCount, doneCount, errCount := 0, 0, 0
		for _, r := range results {
			dlCount += r.Downloaded
			if r.Status == "completed" {
				doneCount++
			} else if r.Status == "error" {
				errCount++
			}
		}
		if errCount > 0 {
			applog.Warnf("subscribe", "活跃订阅巡检结束：共 %d 项，新推下载 %d，完结 %d，异常 %d", len(results), dlCount, doneCount, errCount)
		} else {
			applog.Infof("subscribe", "活跃订阅巡检完成：共 %d 项，新推下载 %d，完结 %d", len(results), dlCount, doneCount)
		}
	}()

	if len(subs) == 1 {
		if err := ctx.Err(); err != nil {
			return []SubSearchResult{}, err
		}
		sub := subs[0]
		sr, sErr := s.searchActiveSubscription(ctx, sub)
		if sr != nil {
			return []SubSearchResult{*sr}, nil
		}
		if sErr != nil {
			return []SubSearchResult{{
				SubscriptionID: sub.ID,
				Title:          sub.Title,
				MediaType:      sub.MediaType,
				Season:         sub.Season,
				Status:         "error",
				Message:        sErr.Error(),
			}}, nil
		}
		return []SubSearchResult{}, nil
	}

	workers := maxSearchAllWorkers
	if len(subs) < workers {
		workers = len(subs)
	}

	slots := make([]SubSearchResult, len(subs))
	filled := make([]bool, len(subs))

	var (
		nextIdx atomic.Int64
		wg      sync.WaitGroup
	)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				if ctx.Err() != nil {
					return
				}
				idx := int(nextIdx.Add(1) - 1)
				if idx >= len(subs) {
					return
				}
				if ctx.Err() != nil {
					return
				}
				sub := subs[idx]
				sr, sErr := s.searchActiveSubscription(ctx, sub)
				if sr != nil {
					slots[idx] = *sr
					filled[idx] = true
				} else if sErr != nil {
					slots[idx] = SubSearchResult{
						SubscriptionID: sub.ID,
						Title:          sub.Title,
						MediaType:      sub.MediaType,
						Season:         sub.Season,
						Status:         "error",
						Message:        sErr.Error(),
					}
					filled[idx] = true
				}
			}
		}()
	}
	wg.Wait()

	results = make([]SubSearchResult, 0, len(subs))
	for i := range subs {
		if filled[i] {
			results = append(results, slots[i])
		}
	}
	if err := ctx.Err(); err != nil {
		return results, err
	}
	return results, nil
}

func (s *Service) searchCandidates(
	ctx context.Context,
	sub model.Subscription,
	filterRule config.FilterRule,
	orderBy string,
	skipTorrentIDs map[string]struct{},
) ([]model.MTeamTorrent, []matchedCandidate, error) {
	queries := buildSearchKeywords(sub)
	matcher := newCompiledSubMatcher(sub, filterRule, orderBy)
	var lastErr error
	var allCands []model.MTeamTorrent
	var allMatched []matchedCandidate
	seen := make(map[string]struct{})
	anySuccess := false

	for _, kw := range queries {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		cands, err := s.mteam.Search(ctx, kw, nil)
		if err != nil {
			lastErr = err
			continue
		}
		anySuccess = true
		var freshCands []model.MTeamTorrent
		for _, c := range cands {
			key := strings.TrimSpace(c.ID)
			if key == "" {
				key = strings.TrimSpace(c.DownloadURL) + "|" + strings.TrimSpace(c.Title)
			}
			if _, dup := seen[key]; dup {
				continue
			}
			seen[key] = struct{}{}
			allCands = append(allCands, c)
			freshCands = append(freshCands, c)
		}
		if len(freshCands) > 0 {
			// Only filter newly fetched candidates from this keyword (O(N) total across fallback queries).
			newMatches := matcher.filterBatch(freshCands)
			if len(newMatches) > 0 {
				allMatched = append(allMatched, newMatches...)
				if hasFreshMatchedCandidate(newMatches, skipTorrentIDs) {
					matcher.sortMatches(allMatched)
					return allCands, allMatched, nil
				}
			}
		}
	}
	if !anySuccess && lastErr != nil {
		return nil, nil, lastErr
	}
	matcher.sortMatches(allMatched)
	return allCands, allMatched, nil
}

func hasFreshMatchedCandidate(matched []matchedCandidate, skipTorrentIDs map[string]struct{}) bool {
	if len(skipTorrentIDs) == 0 {
		return len(matched) > 0
	}
	for _, mc := range matched {
		tid := strings.TrimSpace(mc.torrent.ID)
		if tid == "" {
			return true
		}
		if _, skip := skipTorrentIDs[tid]; !skip {
			return true
		}
	}
	return false
}

// BuildSearchKeywords constructs ordered fallback M-Team search queries for a subscription.
func BuildSearchKeywords(sub model.Subscription) []string {
	return buildSearchKeywords(sub)
}

func buildSearchKeywords(sub model.Subscription) []string {
	if kw := strings.TrimSpace(sub.SearchKeyword); kw != "" {
		return []string{kw}
	}
	var out []string
	addUnique := func(s string) {
		s = strings.TrimSpace(s)
		if s == "" {
			return
		}
		for _, existing := range out {
			if strings.EqualFold(existing, s) {
				return
			}
		}
		out = append(out, s)
	}

	if isSeriesType(sub.MediaType) {
		if sub.Season > 0 {
			addUnique(fmt.Sprintf("%s S%02d", sub.Title, sub.Season))
		}
		addUnique(sub.Title)
		if sub.OriginalTitle != "" {
			if sub.Season > 0 {
				addUnique(fmt.Sprintf("%s S%02d", sub.OriginalTitle, sub.Season))
			}
			addUnique(sub.OriginalTitle)
		}
	} else {
		if sub.Year != "" {
			addUnique(fmt.Sprintf("%s %s", sub.Title, sub.Year))
		}
		addUnique(sub.Title)
		if sub.OriginalTitle != "" {
			if sub.Year != "" {
				addUnique(fmt.Sprintf("%s %s", sub.OriginalTitle, sub.Year))
			}
			addUnique(sub.OriginalTitle)
		}
	}
	return out
}

func (s *Service) downloadMovieMatch(ctx context.Context, sub *model.Subscription, matched []matchedCandidate, res *SubSearchResult) error {
	var lastErr error
	for _, mc := range matched {
		cand := mc.torrent
		hash, err := s.fetchAndSubmitWithHash(ctx, *sub, cand, "")
		if err != nil {
			lastErr = err
			continue
		}
		res.Downloaded++
		res.DownloadedItems = append(res.DownloadedItems, cand.Title)
		res.DownloadedDetails = append(res.DownloadedDetails, model.SubDownloadedItem{
			TorrentID:    cand.ID,
			TorrentTitle: cand.Title,
			TorrentSize:  cand.Size,
			TorrentHash:  hash,
			Status:       "submitted",
		})
		sub.State = "completed"
		return nil
	}
	return lastErr
}

func (s *Service) downloadSeriesMatches(
	ctx context.Context,
	sub *model.Subscription,
	matched []matchedCandidate,
	dlHistory subDownloadHistory,
	res *SubSearchResult,
) (skippedAlreadyPushed bool, resolvedAll bool, downloadedEps map[int]struct{}, err error) {
	parsed := make([]matchedCandidate, 0, len(matched))
	var packs []matchedCandidate
	var epCands []matchedCandidate
	recordDownloadedEps := func(eps []int) {
		if len(eps) == 0 {
			return
		}
		if downloadedEps == nil {
			downloadedEps = make(map[int]struct{}, len(eps))
		}
		for _, ep := range eps {
			if ep > 0 {
				downloadedEps[ep] = struct{}{}
			}
		}
	}

	for _, mc := range matched {
		se := mc.se
		// Defensively ignore non-episodic torrents (no season/episode/pack markers).
		if len(se.Seasons) == 0 && len(se.Episodes) == 0 && !se.IsSeasonPack {
			continue
		}
		parsed = append(parsed, mc)
		if se.IsSeasonPack && len(se.Episodes) == 0 {
			packs = append(packs, mc)
		} else if len(se.Episodes) > 0 {
			epCands = append(epCands, mc)
		} else if se.IsSeasonPack {
			packs = append(packs, mc)
		}
	}

	// Ongoing series with unknown total / missing episodes: pick top-ranked unpushed candidate
	if len(sub.MissingEpisodes) == 0 {
		if dlHistory.submittedFullPack {
			return true, false, downloadedEps, nil
		}
		var lastErr error
		for _, pc := range parsed {
			if len(pc.se.Episodes) > 0 && allEpisodesInSet(pc.se.Episodes, dlHistory.submittedEpisodes) {
				skippedAlreadyPushed = true
				continue
			}
			epLabel := formatSeasonEpisodesLabel(sub.Season, pc.se.Episodes, pc.se.IsSeasonPack)
			hash, err := s.fetchAndSubmitWithHash(ctx, *sub, pc.torrent, epLabel)
			if err != nil {
				lastErr = err
				continue
			}
			res.Downloaded++
			res.DownloadedItems = append(res.DownloadedItems, pc.torrent.Title)
			res.DownloadedDetails = append(res.DownloadedDetails, model.SubDownloadedItem{
				TorrentID:    pc.torrent.ID,
				TorrentTitle: pc.torrent.Title,
				TorrentSize:  pc.torrent.Size,
				Episodes:     epLabel,
				TorrentHash:  hash,
				Status:       "submitted",
			})
			recordDownloadedEps(pc.se.Episodes)
			if pc.se.IsSeasonPack && sub.TotalEpisodes > 0 {
				sub.State = "completed"
				resolvedAll = true
			}
			return false, resolvedAll, downloadedEps, nil
		}
		return skippedAlreadyPushed, false, downloadedEps, lastErr
	}

	remaining := make(map[int]struct{}, len(sub.MissingEpisodes))
	for _, ep := range sub.MissingEpisodes {
		if ep > 0 {
			remaining[ep] = struct{}{}
		}
	}

	// Also consider episode-range torrents explicitly marked as full season packs covering all remaining episodes
	fullCoveragePacks := make([]matchedCandidate, 0, len(packs))
	fullCoveragePacks = append(fullCoveragePacks, packs...)
	for _, pc := range epCands {
		if pc.se.IsSeasonPack && coversAllRemaining(pc.se.Episodes, remaining) {
			fullCoveragePacks = append(fullCoveragePacks, pc)
		}
	}

	hasSingleEpForOnlyRemaining := false
	if len(remaining) == 1 {
		for _, pc := range epCands {
			if !pc.se.IsSeasonPack && len(intersectEpisodes(pc.se.Episodes, remaining)) > 0 {
				hasSingleEpForOnlyRemaining = true
				break
			}
		}
	}

	// Prefer a full-season pack when multiple episodes are missing (or when no single-episode torrent covers the sole missing episode).
	var lastErr error
	if len(fullCoveragePacks) > 0 && (len(remaining) > 1 || !hasSingleEpForOnlyRemaining) {
		for _, pack := range fullCoveragePacks {
			epLabel := formatSeasonEpisodesLabel(sub.Season, pack.se.Episodes, true)
			hash, err := s.fetchAndSubmitWithHash(ctx, *sub, pack.torrent, epLabel)
			if err != nil {
				lastErr = err
				continue
			}
			res.Downloaded++
			res.DownloadedItems = append(res.DownloadedItems, pack.torrent.Title)
			res.DownloadedDetails = append(res.DownloadedDetails, model.SubDownloadedItem{
				TorrentID:    pack.torrent.ID,
				TorrentTitle: pack.torrent.Title,
				TorrentSize:  pack.torrent.Size,
				Episodes:     epLabel,
				TorrentHash:  hash,
				Status:       "submitted",
			})
			recordDownloadedEps(pack.se.Episodes)
			sub.MissingEpisodes = nil
			sub.State = "completed"
			return false, true, downloadedEps, nil
		}
	}

	// Greedy episode coverage over single/multi-episode torrents in ranked order.
	for _, pc := range epCands {
		covered := intersectEpisodes(pc.se.Episodes, remaining)
		if len(covered) == 0 {
			continue
		}
		epLabel := formatSeasonEpisodesLabel(sub.Season, covered, pc.se.IsSeasonPack)
		hash, err := s.fetchAndSubmitWithHash(ctx, *sub, pc.torrent, epLabel)
		if err != nil {
			lastErr = err
			continue
		}
		res.Downloaded++
		res.DownloadedItems = append(res.DownloadedItems, pc.torrent.Title)
		res.DownloadedDetails = append(res.DownloadedDetails, model.SubDownloadedItem{
			TorrentID:    pc.torrent.ID,
			TorrentTitle: pc.torrent.Title,
			TorrentSize:  pc.torrent.Size,
			Episodes:     epLabel,
			TorrentHash:  hash,
			Status:       "submitted",
		})
		recordDownloadedEps(covered)
		for _, ep := range covered {
			delete(remaining, ep)
		}
		if len(remaining) == 0 {
			break
		}
	}

	// Fallback: if single-episode download failed or didn't cover everything and a full pack exists, try pack
	if len(remaining) > 0 && res.Downloaded == 0 && len(fullCoveragePacks) > 0 {
		for _, pack := range fullCoveragePacks {
			epLabel := formatSeasonEpisodesLabel(sub.Season, pack.se.Episodes, true)
			hash, err := s.fetchAndSubmitWithHash(ctx, *sub, pack.torrent, epLabel)
			if err != nil {
				lastErr = err
				continue
			}
			res.Downloaded++
			res.DownloadedItems = append(res.DownloadedItems, pack.torrent.Title)
			res.DownloadedDetails = append(res.DownloadedDetails, model.SubDownloadedItem{
				TorrentID:    pack.torrent.ID,
				TorrentTitle: pack.torrent.Title,
				TorrentSize:  pack.torrent.Size,
				Episodes:     epLabel,
				TorrentHash:  hash,
				Status:       "submitted",
			})
			recordDownloadedEps(pack.se.Episodes)
			sub.MissingEpisodes = nil
			sub.State = "completed"
			return false, true, downloadedEps, nil
		}
	}

	sub.MissingEpisodes = sortedKeys(remaining)
	if len(sub.MissingEpisodes) == 0 && sub.TotalEpisodes > 0 {
		sub.State = "completed"
	}
	if res.Downloaded == 0 {
		return false, false, downloadedEps, lastErr
	}
	return false, false, downloadedEps, nil
}

func (s *Service) fetchAndSubmit(ctx context.Context, sub model.Subscription, cand model.MTeamTorrent, episodesLabel string) error {
	_, err := s.fetchAndSubmitWithHash(ctx, sub, cand, episodesLabel)
	return err
}

func (s *Service) fetchAndSubmitWithHash(ctx context.Context, sub model.Subscription, cand model.MTeamTorrent, episodesLabel string) (string, error) {
	target := strings.TrimSpace(cand.ID)
	if target == "" {
		target = strings.TrimSpace(cand.DownloadURL)
	}
	dlURL, err := s.mteam.GenDownloadURL(ctx, target)
	if err != nil {
		return "", fmt.Errorf("gen download url for %s: %w", cand.Title, err)
	}
	if dlURL == "" {
		dlURL = cand.DownloadURL
	}
	torrentBytes, err := s.mteam.DownloadTorrentBytes(ctx, dlURL)
	if err != nil {
		return "", fmt.Errorf("download torrent bytes for %s: %w", cand.Title, err)
	}
	var (
		torrentHash string
		alreadyDone bool
	)
	if rdl, ok := s.dl.(ResultDownloader); ok {
		dt, err := rdl.SubmitTorrentWithResult(ctx, sub, cand, torrentBytes, dlURL)
		if err != nil {
			return "", fmt.Errorf("submit torrent %s: %w", cand.Title, err)
		}
		if dt != nil {
			torrentHash = dt.Hash
			alreadyDone = dt.Progress >= 0.9999 &&
				dt.State != "error" && dt.State != "missingFiles" &&
				dt.State != "checkingDL" && dt.State != "checkingUP" &&
				dt.State != "checkingResumeData" && dt.State != "moving" && dt.State != "metaDL"
		}
	} else if err := s.dl.SubmitTorrent(ctx, sub, cand, torrentBytes, dlURL); err != nil {
		return "", fmt.Errorf("submit torrent %s: %w", cand.Title, err)
	}

	if s.store != nil {
		now := time.Now()
		status := "downloading"
		var completedAt time.Time
		if alreadyDone {
			status = "completed"
			completedAt = now
		}
		_, _ = s.store.AddSubscriptionDownload(&model.SubscriptionDownload{
			SubscriptionID: sub.ID,
			Title:          sub.Title,
			OriginalTitle:  sub.OriginalTitle,
			Year:           sub.Year,
			MediaType:      sub.MediaType,
			TMDBID:         sub.TMDBID,
			DoubanID:       sub.DoubanID,
			Season:         sub.Season,
			TotalEpisodes:  sub.TotalEpisodes,
			Episodes:       episodesLabel,
			TorrentID:      cand.ID,
			TorrentTitle:   cand.Title,
			TorrentSize:    cand.Size,
			TorrentHash:    torrentHash,
			Site:           "M-Team",
			Status:         status,
			Source:         "subscribe",
			DownloadedAt:   now,
			CompletedAt:    completedAt,
		})
	}
	return torrentHash, nil
}

func (s *Service) recordEmbyCompletedHistory(sub model.Subscription, note string) {
	if s.store == nil {
		return
	}
	if sub.ID > 0 {
		if hasOrg, err := s.store.HasOrganizedSubscriptionDownload(sub.ID); err == nil && hasOrg {
			return
		}
	}
	epLabel := ""
	if isSeriesType(sub.MediaType) && sub.Season > 0 {
		epLabel = fmt.Sprintf("S%02d 全季", sub.Season)
	}
	now := time.Now()
	_, _ = s.store.AddSubscriptionDownload(&model.SubscriptionDownload{
		SubscriptionID: sub.ID,
		Title:          sub.Title,
		OriginalTitle:  sub.OriginalTitle,
		Year:           sub.Year,
		MediaType:      sub.MediaType,
		TMDBID:         sub.TMDBID,
		DoubanID:       sub.DoubanID,
		Season:         sub.Season,
		TotalEpisodes:  sub.TotalEpisodes,
		Episodes:       epLabel,
		Site:           "VelaBox",
		Status:         "organized",
		Source:         "media",
		Note:           note,
		DownloadedAt:   now,
		CompletedAt:    now,
	})
}

func formatSeasonEpisodesLabel(season int, eps []int, isPack bool) string {
	prefix := ""
	if season > 0 {
		prefix = fmt.Sprintf("S%02d", season)
	}
	if len(eps) == 0 {
		if isPack {
			if prefix != "" {
				return prefix + " 全季"
			}
			return "全季"
		}
		return prefix
	}
	sorted := append([]int(nil), eps...)
	sort.Ints(sorted)
	if len(sorted) == 1 {
		return fmt.Sprintf("%sE%02d", prefix, sorted[0])
	}
	return fmt.Sprintf("%sE%02d-E%02d", prefix, sorted[0], sorted[len(sorted)-1])
}

func isSeriesType(mt model.MediaType) bool {
	return mt == model.MediaTypeTV || mt == model.MediaTypeAnime
}

func filterEpisodesFrom(eps []int, startEp int) []int {
	if len(eps) == 0 {
		return nil
	}
	if startEp <= 1 {
		out := append([]int(nil), eps...)
		sort.Ints(out)
		return out
	}
	var out []int
	for _, ep := range eps {
		if ep >= startEp {
			out = append(out, ep)
		}
	}
	sort.Ints(out)
	return out
}

func coversAllRemaining(eps []int, remaining map[int]struct{}) bool {
	if len(remaining) == 0 {
		return true
	}
	set := make(map[int]struct{}, len(eps))
	for _, e := range eps {
		set[e] = struct{}{}
	}
	for need := range remaining {
		if _, ok := set[need]; !ok {
			return false
		}
	}
	return true
}

func intersectEpisodes(eps []int, remaining map[int]struct{}) []int {
	var out []int
	for _, ep := range eps {
		if _, ok := remaining[ep]; ok {
			out = append(out, ep)
		}
	}
	return out
}

type subDownloadHistory struct {
	torrentIDs        map[string]struct{}
	torrentStatus     map[string]string
	inFlightEpisodes  map[int]struct{}
	submittedEpisodes map[int]struct{}
	inFlightFullPack  bool
	submittedFullPack bool
}

func newEmptySubDownloadHistory() *subDownloadHistory {
	return &subDownloadHistory{
		torrentIDs:        make(map[string]struct{}),
		torrentStatus:     make(map[string]string),
		inFlightEpisodes:  make(map[int]struct{}),
		submittedEpisodes: make(map[int]struct{}),
	}
}

func (s *Service) loadSubDownloadHistory(subID int64, mediaType model.MediaType) subDownloadHistory {
	parseEpisodes := isSeriesType(mediaType)
	h := subDownloadHistory{
		torrentIDs:    make(map[string]struct{}),
		torrentStatus: make(map[string]string),
	}
	if parseEpisodes {
		h.inFlightEpisodes = make(map[int]struct{})
		h.submittedEpisodes = make(map[int]struct{})
	}
	if s.store == nil || subID <= 0 {
		return h
	}
	recs, err := s.store.ListSubscriptionDownloadsBySubID(subID)
	if err != nil {
		return h
	}
	for _, rec := range recs {
		if tid := strings.TrimSpace(rec.TorrentID); tid != "" {
			h.torrentIDs[tid] = struct{}{}
			if prev, exists := h.torrentStatus[tid]; !exists || prev == "downloading" {
				h.torrentStatus[tid] = rec.Status
			}
		}
		if !parseEpisodes {
			continue
		}
		se := ParseTorrentSeasonEpisodes(rec.TorrentTitle, rec.Episodes)
		if se.IsSeasonPack && len(se.Episodes) == 0 {
			h.submittedFullPack = true
		}
		for _, ep := range se.Episodes {
			if ep > 0 {
				h.submittedEpisodes[ep] = struct{}{}
			}
		}
		if rec.Status == "downloading" || rec.Status == "completed" {
			if se.IsSeasonPack && len(se.Episodes) == 0 {
				h.inFlightFullPack = true
			}
			for _, ep := range se.Episodes {
				if ep > 0 {
					h.inFlightEpisodes[ep] = struct{}{}
				}
			}
		}
	}
	return h
}

func subtractEpisodeSet(eps []int, exclude map[int]struct{}) []int {
	if len(eps) == 0 || len(exclude) == 0 {
		return eps
	}
	var out []int
	for _, ep := range eps {
		if _, skip := exclude[ep]; !skip {
			out = append(out, ep)
		}
	}
	return out
}

func allEpisodesInSet(eps []int, set map[int]struct{}) bool {
	if len(eps) == 0 || len(set) == 0 {
		return false
	}
	for _, ep := range eps {
		if _, ok := set[ep]; !ok {
			return false
		}
	}
	return true
}

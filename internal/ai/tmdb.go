package ai

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"

	"velabox/internal/config"
	"velabox/internal/model"
	"velabox/internal/netutil"
	"velabox/internal/store"
)

const (
	tmdbSearchPositiveTTL   = 7 * 24 * time.Hour
	tmdbSearchNegativeTTL   = 30 * time.Minute
	tmdbSearchMemMaxEntries = 2048
	tmdbMaxConcurrency      = 6
	tmdbNegativeSentinel    = "__TMDB_MISS__"
	tmdbMaxRetries          = 2
	tmdbDefaultBackoff      = 150 * time.Millisecond
	tmdbMaxRetryAfter       = 10 * time.Second
	tmdbMaxBodyBytes        = 4 * 1024 * 1024
	tmdbDrainTailBytes      = 64 * 1024
)

type cacheEvictCandidate struct {
	key string
	exp time.Time
}

func pushOldestCandidate(h []cacheEvictCandidate, limit int, key string, exp time.Time) []cacheEvictCandidate {
	if limit <= 0 {
		return h
	}
	if len(h) < limit {
		h = append(h, cacheEvictCandidate{key: key, exp: exp})
		i := len(h) - 1
		for i > 0 {
			p := (i - 1) / 2
			if !h[i].exp.After(h[p].exp) {
				break
			}
			h[i], h[p] = h[p], h[i]
			i = p
		}
		return h
	}
	if !exp.Before(h[0].exp) {
		return h
	}
	h[0] = cacheEvictCandidate{key: key, exp: exp}
	i := 0
	n := len(h)
	for {
		l := 2*i + 1
		if l >= n {
			break
		}
		largest := l
		if r := l + 1; r < n && h[r].exp.After(h[l].exp) {
			largest = r
		}
		if !h[largest].exp.After(h[i].exp) {
			break
		}
		h[i], h[largest] = h[largest], h[i]
		i = largest
	}
	return h
}

func parseRetryAfter(val string, maxWait time.Duration) (time.Duration, bool) {
	val = strings.TrimSpace(val)
	if val == "" {
		return 0, false
	}
	var d time.Duration
	if secs, err := strconv.Atoi(val); err == nil {
		if secs < 0 {
			secs = 0
		}
		d = time.Duration(secs) * time.Second
	} else if t, err := http.ParseTime(val); err == nil {
		d = time.Until(t)
		if d < 0 {
			d = 0
		}
	} else {
		return 0, false
	}
	if maxWait > 0 && d > maxWait {
		d = maxWait
	}
	return d, true
}

func sleepWithContext(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

type sfCall[T any] struct {
	done    chan struct{}
	val     T
	err     error
	waiters int
	cancel  context.CancelFunc
}

type singleflightGroup[T any] struct {
	mu    sync.Mutex
	calls map[string]*sfCall[T]
}

func (g *singleflightGroup[T]) Do(ctx context.Context, key string, fn func(context.Context) (T, error)) (T, error) {
	if err := ctx.Err(); err != nil {
		var zero T
		return zero, err
	}
	g.mu.Lock()
	if g.calls == nil {
		g.calls = make(map[string]*sfCall[T])
	}
	if c, ok := g.calls[key]; ok {
		c.waiters++
		g.mu.Unlock()
		return g.wait(ctx, key, c)
	}
	workCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	c := &sfCall[T]{
		done:    make(chan struct{}),
		waiters: 1,
		cancel:  cancel,
	}
	g.calls[key] = c
	g.mu.Unlock()

	go func() {
		defer func() {
			cancel()
			g.mu.Lock()
			if g.calls[key] == c {
				delete(g.calls, key)
			}
			g.mu.Unlock()
			close(c.done)
		}()
		c.val, c.err = fn(workCtx)
	}()

	return g.wait(ctx, key, c)
}

func (g *singleflightGroup[T]) wait(ctx context.Context, key string, c *sfCall[T]) (T, error) {
	select {
	case <-c.done:
		return c.val, c.err
	case <-ctx.Done():
		g.mu.Lock()
		c.waiters--
		shouldCancel := c.waiters == 0
		if shouldCancel && g.calls[key] == c {
			delete(g.calls, key)
		}
		g.mu.Unlock()
		if shouldCancel {
			c.cancel()
		}
		var zero T
		return zero, ctx.Err()
	}
}

// TMDBInfo holds verified canonical metadata returned by TMDB search.
type TMDBInfo struct {
	TMDBID           string          `json:"tmdb_id"`
	MediaType        model.MediaType `json:"media_type"`
	Title            string          `json:"title"`
	OriginalTitle    string          `json:"original_title"`
	Year             string          `json:"year"`
	PosterPath       string          `json:"poster_path,omitempty"`
	GenreIDs         []int           `json:"genre_ids"`
	OriginCountry    []string        `json:"origin_country"`
	OriginalLanguage string          `json:"original_language"`
	Overview         string          `json:"overview,omitempty"`
}

// TMDBSeasonInfo describes a single season returned by TMDB /3/tv/{id}.
type TMDBSeasonInfo struct {
	SeasonNumber int    `json:"season_number"`
	Name         string `json:"name"`
	EpisodeCount int    `json:"episode_count"`
	AirDate      string `json:"air_date"`
	PosterPath   string `json:"poster_path,omitempty"`
}

// TMDBTVDetails holds detailed season and airing metadata for a TV/Anime series from TMDB.
type TMDBTVDetails struct {
	TMDBID           string                  `json:"tmdb_id"`
	IMDBID           string                  `json:"imdb_id,omitempty"`
	TVDBID           string                  `json:"tvdb_id,omitempty"`
	Name             string                  `json:"name"`
	OriginalName     string                  `json:"original_name"`
	FirstAirDate     string                  `json:"first_air_date"`
	PosterPath       string                  `json:"poster_path,omitempty"`
	BackdropPath     string                  `json:"backdrop_path,omitempty"`
	LogoPath         string                  `json:"logo_path,omitempty"`
	Overview         string                  `json:"overview,omitempty"`
	Tagline          string                  `json:"tagline,omitempty"`
	VoteAverage      float64                 `json:"vote_average,omitempty"`
	Status           string                  `json:"status"`
	InProduction     bool                    `json:"in_production"`
	NumberOfSeasons  int                     `json:"number_of_seasons"`
	NumberOfEpisodes int                     `json:"number_of_episodes"`
	GenreIDs         []int                   `json:"genre_ids"`
	GenreNames       []string                `json:"genre_names,omitempty"`
	OriginCountry    []string                `json:"origin_country"`
	OriginalLanguage string                  `json:"original_language"`
	LastAirSeason    int                     `json:"last_air_season"`
	LastAirEpisode   int                     `json:"last_air_episode"`
	LastAirDate      string                  `json:"last_air_date"`
	Seasons          []TMDBSeasonInfo        `json:"seasons"`
	Cast             []model.MediaCastMember `json:"cast,omitempty"`
}

// TMDBMovieDetails holds rich movie metadata from TMDB /3/movie/{id}.
type TMDBMovieDetails struct {
	TMDBID           string                  `json:"tmdb_id"`
	IMDBID           string                  `json:"imdb_id,omitempty"`
	Title            string                  `json:"title"`
	OriginalTitle    string                  `json:"original_title"`
	ReleaseDate      string                  `json:"release_date"`
	Runtime          int                     `json:"runtime,omitempty"` // minutes
	PosterPath       string                  `json:"poster_path,omitempty"`
	BackdropPath     string                  `json:"backdrop_path,omitempty"`
	LogoPath         string                  `json:"logo_path,omitempty"`
	Overview         string                  `json:"overview,omitempty"`
	Tagline          string                  `json:"tagline,omitempty"`
	VoteAverage      float64                 `json:"vote_average,omitempty"`
	Status           string                  `json:"status,omitempty"`
	GenreIDs         []int                   `json:"genre_ids,omitempty"`
	GenreNames       []string                `json:"genre_names,omitempty"`
	OriginCountry    []string                `json:"origin_country,omitempty"`
	OriginalLanguage string                  `json:"original_language,omitempty"`
	CollectionID     string                  `json:"collection_id,omitempty"`
	CollectionName   string                  `json:"collection_name,omitempty"`
	CollectionPoster string                  `json:"collection_poster,omitempty"`
	Cast             []model.MediaCastMember `json:"cast,omitempty"`
}

// TMDBEpisodeInfo holds single-episode metadata from TMDB /3/tv/{id}/season/{n}.
type TMDBEpisodeInfo struct {
	SeasonNumber  int     `json:"season_number"`
	EpisodeNumber int     `json:"episode_number"`
	Name          string  `json:"name"`
	Overview      string  `json:"overview,omitempty"`
	AirDate       string  `json:"air_date,omitempty"`
	Runtime       int     `json:"runtime,omitempty"` // minutes
	StillPath     string  `json:"still_path,omitempty"`
	VoteAverage   float64 `json:"vote_average,omitempty"`
}

type tmdbSearchCacheEntry struct {
	info      *TMDBInfo // nil represents a cached negative miss
	expiresAt time.Time
}

// TMDBClient queries TMDB v3 search APIs to verify and enrich media identities.
type TMDBClient struct {
	cfgMgr       *config.Manager
	httpClient   *http.Client
	retryBackoff time.Duration
	retryWait    func(context.Context, time.Duration) error

	clientMu      sync.Mutex
	cachedClient  *http.Client
	cachedProxy   string
	cachedTimeout int

	cacheMu     sync.RWMutex
	store       *store.Store
	searchCache map[string]tmdbSearchCacheEntry
	searchSF      singleflightGroup[*TMDBInfo]
	tvDetailSF    singleflightGroup[*TMDBTVDetails]
	movieDetailSF singleflightGroup[*TMDBMovieDetails]
	seasonEpSF    singleflightGroup[[]TMDBEpisodeInfo]
	reqSem        chan struct{}
}

// NewTMDBClient creates an optional TMDB verification client.
func NewTMDBClient(cfgMgr *config.Manager, httpClient *http.Client) *TMDBClient {
	return &TMDBClient{
		cfgMgr:       cfgMgr,
		httpClient:   httpClient,
		retryBackoff: tmdbDefaultBackoff,
		searchCache:  make(map[string]tmdbSearchCacheEntry),
		reqSem:       make(chan struct{}, tmdbMaxConcurrency),
	}
}

func (c *TMDBClient) waitRetry(ctx context.Context, d time.Duration) error {
	if c.retryWait != nil {
		return c.retryWait(ctx, d)
	}
	return sleepWithContext(ctx, d)
}

// SetStore attaches an optional SQLite Store so SearchAndVerify persists
// positive (24h) and negative (30m) results in kv_cache across restarts.
func (c *TMDBClient) SetStore(st *store.Store) {
	if c == nil {
		return
	}
	c.cacheMu.Lock()
	c.store = st
	c.cacheMu.Unlock()
}

func (c *TMDBClient) getStore() *store.Store {
	c.cacheMu.RLock()
	st := c.store
	c.cacheMu.RUnlock()
	return st
}

func cloneTMDBInfo(in *TMDBInfo) *TMDBInfo {
	if in == nil {
		return nil
	}
	cp := *in
	if len(in.GenreIDs) > 0 {
		cp.GenreIDs = append([]int(nil), in.GenreIDs...)
	}
	if len(in.OriginCountry) > 0 {
		cp.OriginCountry = append([]string(nil), in.OriginCountry...)
	}
	return &cp
}

func cloneTMDBTVDetails(in *TMDBTVDetails) *TMDBTVDetails {
	if in == nil {
		return nil
	}
	cp := *in
	if len(in.GenreIDs) > 0 {
		cp.GenreIDs = append([]int(nil), in.GenreIDs...)
	}
	if len(in.GenreNames) > 0 {
		cp.GenreNames = append([]string(nil), in.GenreNames...)
	}
	if len(in.OriginCountry) > 0 {
		cp.OriginCountry = append([]string(nil), in.OriginCountry...)
	}
	if len(in.Seasons) > 0 {
		cp.Seasons = append([]TMDBSeasonInfo(nil), in.Seasons...)
	}
	if len(in.Cast) > 0 {
		cp.Cast = append([]model.MediaCastMember(nil), in.Cast...)
	}
	return &cp
}

func cloneTMDBMovieDetails(in *TMDBMovieDetails) *TMDBMovieDetails {
	if in == nil {
		return nil
	}
	cp := *in
	if len(in.GenreIDs) > 0 {
		cp.GenreIDs = append([]int(nil), in.GenreIDs...)
	}
	if len(in.GenreNames) > 0 {
		cp.GenreNames = append([]string(nil), in.GenreNames...)
	}
	if len(in.OriginCountry) > 0 {
		cp.OriginCountry = append([]string(nil), in.OriginCountry...)
	}
	if len(in.Cast) > 0 {
		cp.Cast = append([]model.MediaCastMember(nil), in.Cast...)
	}
	return &cp
}

func buildTMDBSearchCacheKey(baseURL, lang string, isMovie bool, title, year string) string {
	kind := "tv"
	if isMovie {
		kind = "movie"
	}
	h := sha256.New()
	h.Write([]byte(strings.ToLower(strings.TrimSpace(baseURL))))
	h.Write([]byte("|"))
	h.Write([]byte(strings.ToLower(strings.TrimSpace(lang))))
	h.Write([]byte("|"))
	h.Write([]byte(kind))
	h.Write([]byte("|"))
	h.Write([]byte(strings.ToLower(strings.TrimSpace(title))))
	h.Write([]byte("|"))
	h.Write([]byte(strings.TrimSpace(year)))
	return "tmdb:search:v1:" + hex.EncodeToString(h.Sum(nil))
}

func (c *TMDBClient) getSearchMemCache(key string) (*TMDBInfo, bool) {
	c.cacheMu.RLock()
	entry, ok := c.searchCache[key]
	c.cacheMu.RUnlock()
	if !ok || time.Now().After(entry.expiresAt) {
		return nil, false
	}
	return cloneTMDBInfo(entry.info), true
}

func (c *TMDBClient) putSearchMemCache(key string, info *TMDBInfo, ttl time.Duration) {
	now := time.Now()
	c.cacheMu.Lock()
	if c.searchCache == nil {
		c.searchCache = make(map[string]tmdbSearchCacheEntry)
	}
	if _, exists := c.searchCache[key]; !exists && len(c.searchCache) >= tmdbSearchMemMaxEntries {
		evictTarget := tmdbSearchMemMaxEntries / 10
		if evictTarget < 1 {
			evictTarget = 1
		}
		oldest := make([]cacheEvictCandidate, 0, evictTarget)
		for k, v := range c.searchCache {
			if now.After(v.expiresAt) {
				delete(c.searchCache, k)
				continue
			}
			oldest = pushOldestCandidate(oldest, evictTarget, k, v.expiresAt)
		}
		targetLen := tmdbSearchMemMaxEntries - evictTarget
		if need := len(c.searchCache) - targetLen; need > 0 && len(oldest) > 0 {
			if need < len(oldest) {
				sort.Slice(oldest, func(i, j int) bool {
					return oldest[i].exp.Before(oldest[j].exp)
				})
				oldest = oldest[:need]
			}
			for _, cand := range oldest {
				delete(c.searchCache, cand.key)
			}
		}
	}
	c.searchCache[key] = tmdbSearchCacheEntry{
		info:      cloneTMDBInfo(info),
		expiresAt: now.Add(ttl),
	}
	c.cacheMu.Unlock()
}

func (c *TMDBClient) storeSearchResult(cacheKey string, info *TMDBInfo) {
	st := c.getStore()
	if info != nil {
		c.putSearchMemCache(cacheKey, info, tmdbSearchPositiveTTL)
		if st != nil {
			if encoded, err := json.Marshal(info); err == nil {
				_ = st.CacheSet(cacheKey, string(encoded), tmdbSearchPositiveTTL)
			}
		}
		return
	}
	c.putSearchMemCache(cacheKey, nil, tmdbSearchNegativeTTL)
	if st != nil {
		_ = st.CacheSet(cacheKey, tmdbNegativeSentinel, tmdbSearchNegativeTTL)
	}
}

type tmdbSearchResponse struct {
	Results []tmdbSearchItem `json:"results"`
}

type tmdbSearchItem struct {
	ID               int      `json:"id"`
	Title            string   `json:"title"`          // movie
	OriginalTitle    string   `json:"original_title"` // movie
	Name             string   `json:"name"`           // tv
	OriginalName     string   `json:"original_name"`  // tv
	ReleaseDate      string   `json:"release_date"`   // movie
	FirstAirDate     string   `json:"first_air_date"` // tv
	PosterPath       string   `json:"poster_path"`
	GenreIDs         []int    `json:"genre_ids"`
	OriginCountry    []string `json:"origin_country"`
	OriginalLanguage string   `json:"original_language"`
	Overview         string   `json:"overview"`
	Popularity       float64  `json:"popularity"`
}

func (it tmdbSearchItem) displayTitle(isMovie bool) string {
	if isMovie {
		if it.Title != "" {
			return it.Title
		}
		return it.Name
	}
	if it.Name != "" {
		return it.Name
	}
	return it.Title
}

func (it tmdbSearchItem) origTitle(isMovie bool) string {
	if isMovie {
		if it.OriginalTitle != "" {
			return it.OriginalTitle
		}
		return it.OriginalName
	}
	if it.OriginalName != "" {
		return it.OriginalName
	}
	return it.OriginalTitle
}

func (it tmdbSearchItem) year(isMovie bool) string {
	date := it.FirstAirDate
	if isMovie {
		date = it.ReleaseDate
	}
	if len(date) >= 4 {
		return date[:4]
	}
	return ""
}

// SearchAndVerify queries TMDB search/movie or search/tv, verifies title similarity,
// and returns canonical metadata (automatically marking TV with genre 16 as anime).
// Returns (nil, nil) if TMDB API key is not configured or no verified candidate matches.
func (c *TMDBClient) SearchAndVerify(ctx context.Context, title, year string, mediaType model.MediaType) (*TMDBInfo, error) {
	info, _, err := c.searchAndVerify(ctx, title, year, mediaType, false)
	return info, err
}

func (c *TMDBClient) searchAndVerify(ctx context.Context, title, year string, mediaType model.MediaType, bypassCache bool) (*TMDBInfo, bool, error) {
	if c == nil || c.cfgMgr == nil {
		return nil, false, nil
	}
	cfg := c.cfgMgr.ReadOnly().TMDB
	apiKey := strings.TrimSpace(cfg.APIKey)
	if apiKey == "" {
		return nil, false, nil
	}
	title = strings.TrimSpace(title)
	if title == "" {
		return nil, false, nil
	}

	domain := strings.TrimSpace(cfg.Domain)
	if domain == "" {
		domain = "api.tmdb.org"
	}
	baseURL := strings.TrimRight(domain, "/")
	if !strings.HasPrefix(baseURL, "http://") && !strings.HasPrefix(baseURL, "https://") {
		baseURL = "https://" + baseURL
	}

	lang := strings.TrimSpace(cfg.Language)
	if lang == "" {
		lang = "zh-CN"
	}

	isMovie := mediaType == model.MediaTypeMovie
	searchPath := "/3/search/tv"
	if isMovie {
		searchPath = "/3/search/movie"
	}
	trimYear := strings.TrimSpace(year)
	cacheKey := buildTMDBSearchCacheKey(baseURL, lang, isMovie, title, trimYear)

	if !bypassCache {
		if info, hit := c.getSearchMemCache(cacheKey); hit {
			return info, false, nil
		}
		if st := c.getStore(); st != nil {
			if raw, ok := st.CacheGet(cacheKey); ok {
				if raw == tmdbNegativeSentinel {
					c.putSearchMemCache(cacheKey, nil, tmdbSearchNegativeTTL)
					return nil, false, nil
				}
				var cached TMDBInfo
				if err := json.Unmarshal([]byte(raw), &cached); err == nil && cached.TMDBID != "" {
					c.putSearchMemCache(cacheKey, &cached, tmdbSearchPositiveTTL)
					return cloneTMDBInfo(&cached), false, nil
				}
			}
		}
	}

	fetch := func(callCtx context.Context) (*TMDBInfo, error) {
		if !bypassCache {
			if info, hit := c.getSearchMemCache(cacheKey); hit {
				return info, nil
			}
		}
		hc := c.clientFor(cfg)
		results, err := c.doSearch(callCtx, hc, baseURL, searchPath, apiKey, lang, title)
		if err != nil {
			return nil, err
		}

		best := selectVerifiedTMDB(title, trimYear, isMovie, results)
		// When searching CJK/non-Latin shows by English alias (e.g. "Renegade Immortal" -> "仙逆"),
		// zh-CN results only carry Chinese name/original_name. Verify via en-US and map back by TMDB ID.
		if best == nil && len(results) > 0 && !containsCJK(title) && !strings.EqualFold(lang, "en-US") {
			enResults, enErr := c.doSearch(callCtx, hc, baseURL, searchPath, apiKey, "en-US", title)
			if enErr != nil {
				return nil, enErr
			}
			if len(enResults) > 0 {
				if enBest := selectVerifiedTMDB(title, trimYear, isMovie, enResults); enBest != nil {
					for i := range results {
						if results[i].ID == enBest.ID {
							best = &results[i]
							break
						}
					}
					if best == nil {
						best = enBest
					}
				}
			}
		}
		if best == nil {
			c.storeSearchResult(cacheKey, nil)
			return nil, nil
		}

		resolvedType := mediaType
		if isMovie {
			resolvedType = model.MediaTypeMovie
		} else {
			resolvedType = model.MediaTypeTV
			if hasGenre(best.GenreIDs, 16) {
				resolvedType = model.MediaTypeAnime
			}
		}

		info := &TMDBInfo{
			TMDBID:           strconv.Itoa(best.ID),
			MediaType:        resolvedType,
			Title:            best.displayTitle(isMovie),
			OriginalTitle:    best.origTitle(isMovie),
			Year:             best.year(isMovie),
			PosterPath:       strings.TrimSpace(best.PosterPath),
			GenreIDs:         append([]int(nil), best.GenreIDs...),
			OriginCountry:    append([]string(nil), best.OriginCountry...),
			OriginalLanguage: strings.ToLower(strings.TrimSpace(best.OriginalLanguage)),
			Overview:         best.Overview,
		}
		c.storeSearchResult(cacheKey, info)
		return info, nil
	}

	if bypassCache {
		info, err := fetch(ctx)
		return cloneTMDBInfo(info), true, err
	}

	info, err := c.searchSF.Do(ctx, cacheKey, fetch)
	if err != nil {
		return nil, true, err
	}
	return cloneTMDBInfo(info), true, nil
}

func (c *TMDBClient) doTMDBGetJSON(ctx context.Context, hc *http.Client, reqURL, apiKey, errLabel string, notFoundOK bool, dst any) (int, error) {
	if c.reqSem != nil {
		select {
		case c.reqSem <- struct{}{}:
			defer func() { <-c.reqSem }()
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
	backoff := c.retryBackoff
	if backoff <= 0 {
		backoff = tmdbDefaultBackoff
	}
	prefix := "tmdb: "
	if errLabel != "" {
		prefix = "tmdb: " + errLabel + " "
	}

	for attempt := 0; attempt <= tmdbMaxRetries; attempt++ {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, reqURL, nil)
		if err != nil {
			return 0, fmt.Errorf("%sbuild request: %w", prefix, scrubTMDBSecretErr(err, apiKey))
		}
		req.Header.Set("Accept", "application/json")

		resp, err := hc.Do(req)
		if err != nil {
			if ctx.Err() == nil && !errors.Is(err, context.Canceled) && attempt < tmdbMaxRetries {
				wait := backoff * time.Duration(attempt+1)
				if wait > tmdbMaxRetryAfter {
					wait = tmdbMaxRetryAfter
				}
				if wErr := c.waitRetry(ctx, wait); wErr != nil {
					return 0, wErr
				}
				continue
			}
			return 0, fmt.Errorf("%srequest failed: %w", prefix, scrubTMDBSecretErr(err, apiKey))
		}

		if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500 {
			retryAfter := resp.Header.Get("Retry-After")
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, tmdbDrainTailBytes))
			_ = resp.Body.Close()
			if attempt < tmdbMaxRetries {
				wait := backoff * time.Duration(attempt+1)
				if wait > tmdbMaxRetryAfter {
					wait = tmdbMaxRetryAfter
				}
				if ra, ok := parseRetryAfter(retryAfter, tmdbMaxRetryAfter); ok {
					wait = ra
				}
				if wErr := c.waitRetry(ctx, wait); wErr != nil {
					return resp.StatusCode, wErr
				}
				continue
			}
			return resp.StatusCode, fmt.Errorf("%sHTTP %d", prefix, resp.StatusCode)
		}

		if resp.StatusCode == http.StatusNotFound && notFoundOK {
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, tmdbDrainTailBytes))
			_ = resp.Body.Close()
			return http.StatusNotFound, nil
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, tmdbDrainTailBytes))
			_ = resp.Body.Close()
			return resp.StatusCode, fmt.Errorf("%sHTTP %d", prefix, resp.StatusCode)
		}

		dec := json.NewDecoder(io.LimitReader(resp.Body, tmdbMaxBodyBytes))
		decErr := dec.Decode(dst)
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, tmdbDrainTailBytes))
		_ = resp.Body.Close()
		if decErr != nil {
			return resp.StatusCode, fmt.Errorf("%sdecode response: %w", prefix, scrubTMDBSecretErr(decErr, apiKey))
		}
		return resp.StatusCode, nil
	}
	return 0, fmt.Errorf("%srequest failed", prefix)
}

func (c *TMDBClient) doSearch(ctx context.Context, hc *http.Client, baseURL, searchPath, apiKey, lang, title string) ([]tmdbSearchItem, error) {
	q := url.Values{}
	q.Set("api_key", apiKey)
	q.Set("language", lang)
	q.Set("query", title)
	q.Set("include_adult", "false")

	reqURL := baseURL + searchPath + "?" + q.Encode()
	var parsed tmdbSearchResponse
	if _, err := c.doTMDBGetJSON(ctx, hc, reqURL, apiKey, "", false, &parsed); err != nil {
		return nil, err
	}
	return parsed.Results, nil
}

type tmdbCastRaw struct {
	Name        string `json:"name"`
	Character   string `json:"character"`
	ProfilePath string `json:"profile_path"`
}

type tmdbImageAsset struct {
	FilePath    string  `json:"file_path"`
	ISO6391     string  `json:"iso_639_1"`
	ISO31661    string  `json:"iso_3166_1,omitempty"`
	VoteAverage float64 `json:"vote_average"`
	VoteCount   int     `json:"vote_count"`
	Width       int     `json:"width"`
	Height      int     `json:"height"`
	AspectRatio float64 `json:"aspect_ratio"`
}

type tmdbImagesResp struct {
	Posters   []tmdbImageAsset `json:"posters"`
	Backdrops []tmdbImageAsset `json:"backdrops"`
	Logos     []tmdbImageAsset `json:"logos"`
}

type tmdbExternalIDsResp struct {
	IMDBID string `json:"imdb_id"`
	TVDBID int    `json:"tvdb_id"`
}

func buildTMDBIncludeImageLanguages(lang string) string {
	candidates := make([]string, 0, 8)
	if l := strings.TrimSpace(lang); l != "" {
		candidates = append(candidates, l)
		if base, _, ok := strings.Cut(strings.ReplaceAll(l, "_", "-"), "-"); ok && strings.TrimSpace(base) != "" {
			candidates = append(candidates, strings.TrimSpace(base))
		}
	}
	candidates = append(candidates, "zh", "zh-CN", "zh-TW", "zh-HK", "null", "en")

	seen := make(map[string]struct{}, len(candidates))
	out := make([]string, 0, len(candidates))
	for _, item := range candidates {
		trimmed := strings.TrimSpace(item)
		key := strings.ToLower(trimmed)
		if key == "" {
			continue
		}
		if _, exists := seen[key]; exists {
			continue
		}
		seen[key] = struct{}{}
		out = append(out, trimmed)
	}
	return strings.Join(out, ",")
}

func normalizeTMDBImageLang(iso6391, iso31661 string) string {
	l := strings.ToLower(strings.TrimSpace(iso6391))
	l = strings.ReplaceAll(l, "_", "-")
	if l == "" || l == "null" {
		return ""
	}
	if l == "zh" {
		switch strings.ToUpper(strings.TrimSpace(iso31661)) {
		case "CN", "SG":
			return "zh-cn"
		case "TW":
			return "zh-tw"
		case "HK", "MO":
			return "zh-hk"
		default:
			return "zh"
		}
	}
	return l
}

func isBetterTMDBImageMetrics(cand, best tmdbImageAsset) bool {
	if cand.VoteAverage != best.VoteAverage {
		return cand.VoteAverage > best.VoteAverage
	}
	if cand.VoteCount != best.VoteCount {
		return cand.VoteCount > best.VoteCount
	}
	return cand.Width > best.Width
}

func tmdbPosterLangRank(imgLang, prefLang string) int {
	pref := strings.ToLower(strings.ReplaceAll(strings.TrimSpace(prefLang), "_", "-"))
	if pref != "" && pref != "zh" && pref != "zh-cn" {
		if imgLang == pref {
			return 6
		}
		if prefBase, _, hasDash := strings.Cut(pref, "-"); hasDash && prefBase != "" && prefBase != "zh" && imgLang == prefBase {
			return 5
		}
	}
	switch {
	case imgLang == "zh-cn" || imgLang == "zh":
		return 4
	case imgLang == "zh-tw" || imgLang == "zh-hk":
		return 3
	case imgLang == "":
		return 2
	case imgLang == "en" || strings.HasPrefix(imgLang, "en-"):
		return 1
	default:
		return 0
	}
}

func tmdbBackdropLangRank(imgLang, prefLang string) int {
	if imgLang == "" {
		return 6
	}
	pref := strings.ToLower(strings.ReplaceAll(strings.TrimSpace(prefLang), "_", "-"))
	if pref != "" && pref != "zh" && !strings.HasPrefix(pref, "zh-") {
		if imgLang == pref {
			return 5
		}
		if prefBase, _, hasDash := strings.Cut(pref, "-"); hasDash && prefBase != "" && imgLang == prefBase {
			return 5
		}
	}
	switch {
	case imgLang == "zh-cn" || imgLang == "zh":
		return 4
	case imgLang == "zh-tw" || imgLang == "zh-hk":
		return 3
	case imgLang == "en" || strings.HasPrefix(imgLang, "en-"):
		return 2
	default:
		return 1
	}
}

func tmdbLogoLangRank(imgLang, prefLang string) int {
	pref := strings.ToLower(strings.ReplaceAll(strings.TrimSpace(prefLang), "_", "-"))
	if pref != "" && pref != "zh" && pref != "zh-cn" {
		if imgLang == pref {
			return 6
		}
		if prefBase, _, hasDash := strings.Cut(pref, "-"); hasDash && prefBase != "" && prefBase != "zh" && imgLang == prefBase {
			return 5
		}
	}
	switch {
	case imgLang == "zh-cn" || imgLang == "zh":
		return 4
	case imgLang == "zh-tw" || imgLang == "zh-hk":
		return 3
	case imgLang == "en" || strings.HasPrefix(imgLang, "en-"):
		return 2
	case imgLang == "":
		return 1
	default:
		return 0
	}
}

func tmdbLogoFormatRank(filePath string) int {
	lower := strings.ToLower(strings.TrimSpace(filePath))
	switch {
	case strings.HasSuffix(lower, ".png"):
		return 2
	case strings.HasSuffix(lower, ".svg"):
		return 0
	default:
		return 1
	}
}

func selectBestTMDBPoster(images []tmdbImageAsset, lang, fallback string) string {
	var best tmdbImageAsset
	bestRank := -1
	found := false
	for _, img := range images {
		p := strings.TrimSpace(img.FilePath)
		if !strings.HasPrefix(p, "/") || len(p) <= 1 {
			continue
		}
		img.FilePath = p
		rank := tmdbPosterLangRank(normalizeTMDBImageLang(img.ISO6391, img.ISO31661), lang)
		if !found || rank > bestRank || (rank == bestRank && isBetterTMDBImageMetrics(img, best)) {
			best = img
			bestRank = rank
			found = true
		}
	}
	if found {
		return best.FilePath
	}
	return strings.TrimSpace(fallback)
}

func selectBestTMDBBackdrop(images []tmdbImageAsset, lang, fallback string) string {
	var best tmdbImageAsset
	bestRank := -1
	bestHD := false
	found := false
	for _, img := range images {
		p := strings.TrimSpace(img.FilePath)
		if !strings.HasPrefix(p, "/") || len(p) <= 1 {
			continue
		}
		img.FilePath = p
		rank := tmdbBackdropLangRank(normalizeTMDBImageLang(img.ISO6391, img.ISO31661), lang)
		hd := img.Width >= 1280
		better := !found
		if !better {
			if rank != bestRank {
				better = rank > bestRank
			} else if hd != bestHD {
				better = hd
			} else {
				better = isBetterTMDBImageMetrics(img, best)
			}
		}
		if better {
			best = img
			bestRank = rank
			bestHD = hd
			found = true
		}
	}
	if found {
		return best.FilePath
	}
	return strings.TrimSpace(fallback)
}

func selectBestTMDBLogo(images []tmdbImageAsset, lang string) string {
	var best tmdbImageAsset
	bestRank := -1
	bestFmt := -1
	found := false
	for _, img := range images {
		p := strings.TrimSpace(img.FilePath)
		if !strings.HasPrefix(p, "/") || len(p) <= 1 {
			continue
		}
		img.FilePath = p
		rank := tmdbLogoLangRank(normalizeTMDBImageLang(img.ISO6391, img.ISO31661), lang)
		fmtRank := tmdbLogoFormatRank(p)
		better := !found
		if !better {
			if rank != bestRank {
				better = rank > bestRank
			} else if fmtRank != bestFmt {
				better = fmtRank > bestFmt
			} else {
				better = isBetterTMDBImageMetrics(img, best)
			}
		}
		if better {
			best = img
			bestRank = rank
			bestFmt = fmtRank
			found = true
		}
	}
	if found {
		return best.FilePath
	}
	return ""
}

type tmdbTVDetailsResp struct {
	ID               int      `json:"id"`
	Name             string   `json:"name"`
	OriginalName     string   `json:"original_name"`
	FirstAirDate     string   `json:"first_air_date"`
	PosterPath       string   `json:"poster_path"`
	BackdropPath     string   `json:"backdrop_path"`
	Overview         string   `json:"overview"`
	Tagline          string   `json:"tagline"`
	VoteAverage      float64  `json:"vote_average"`
	Status           string   `json:"status"`
	InProduction     bool     `json:"in_production"`
	NumberOfSeasons  int      `json:"number_of_seasons"`
	NumberOfEpisodes int      `json:"number_of_episodes"`
	OriginCountry    []string `json:"origin_country"`
	OriginalLanguage string   `json:"original_language"`
	Genres           []struct {
		ID   int    `json:"id"`
		Name string `json:"name"`
	} `json:"genres"`
	LastEpisodeToAir *struct {
		SeasonNumber  int    `json:"season_number"`
		EpisodeNumber int    `json:"episode_number"`
		AirDate       string `json:"air_date"`
	} `json:"last_episode_to_air"`
	Seasons []TMDBSeasonInfo `json:"seasons"`
	Credits *struct {
		Cast []tmdbCastRaw `json:"cast"`
	} `json:"credits"`
	Images      *tmdbImagesResp      `json:"images"`
	ExternalIDs *tmdbExternalIDsResp `json:"external_ids"`
}

func extractTopCast(raw []tmdbCastRaw, limit int) []model.MediaCastMember {
	if len(raw) == 0 || limit <= 0 {
		return nil
	}
	if len(raw) > limit {
		raw = raw[:limit]
	}
	out := make([]model.MediaCastMember, 0, len(raw))
	for _, c := range raw {
		name := strings.TrimSpace(c.Name)
		if name == "" {
			continue
		}
		out = append(out, model.MediaCastMember{
			Name:        name,
			Character:   strings.TrimSpace(c.Character),
			ProfilePath: strings.TrimSpace(c.ProfilePath),
		})
	}
	return out
}

// GetTVDetails fetches full season/episode counts and airing status from TMDB /3/tv/{id},
// backed by a 24h SQLite kv_cache (scoped by domain, language, and tmdbID) when a Store is attached.
// Returns (nil, nil) if TMDB API key is not configured or tmdbID is invalid.
func (c *TMDBClient) GetTVDetails(ctx context.Context, tmdbID string) (*TMDBTVDetails, error) {
	return c.getTVDetails(ctx, tmdbID, false)
}

// GetTVDetailsFresh bypasses the SQLite kv_cache read to fetch live TV details from TMDB
// and updates the 24h kv_cache entry on success.
func (c *TMDBClient) GetTVDetailsFresh(ctx context.Context, tmdbID string) (*TMDBTVDetails, error) {
	return c.getTVDetails(ctx, tmdbID, true)
}

func (c *TMDBClient) getTVDetails(ctx context.Context, tmdbID string, bypassCache bool) (*TMDBTVDetails, error) {
	if c == nil || c.cfgMgr == nil {
		return nil, nil
	}
	cfg := c.cfgMgr.ReadOnly().TMDB
	apiKey := strings.TrimSpace(cfg.APIKey)
	if apiKey == "" {
		return nil, nil
	}
	tmdbID = strings.TrimSpace(tmdbID)
	if tmdbID == "" {
		return nil, nil
	}
	if _, err := strconv.Atoi(tmdbID); err != nil {
		return nil, nil
	}

	domain := strings.TrimSpace(cfg.Domain)
	if domain == "" {
		domain = "api.tmdb.org"
	}
	baseURL := strings.TrimRight(domain, "/")
	if !strings.HasPrefix(baseURL, "http://") && !strings.HasPrefix(baseURL, "https://") {
		baseURL = "https://" + baseURL
	}
	lang := strings.TrimSpace(cfg.Language)
	if lang == "" {
		lang = "zh-CN"
	}

	cacheKey := "tmdb:tv_detail:v2:" + strings.ToLower(baseURL) + ":" + strings.ToLower(lang) + ":" + tmdbID
	if !bypassCache {
		if st := c.getStore(); st != nil {
			if cached, ok := st.CacheGet(cacheKey); ok && cached != "" {
				var d TMDBTVDetails
				if json.Unmarshal([]byte(cached), &d) == nil && d.TMDBID != "" {
					return cloneTMDBTVDetails(&d), nil
				}
			}
		}
	}

	sfKey := strings.ToLower(baseURL) + "|" + strings.ToLower(lang) + "|" + tmdbID
	if bypassCache {
		sfKey = "fresh|" + sfKey
	}
	details, err := c.tvDetailSF.Do(ctx, sfKey, func(callCtx context.Context) (*TMDBTVDetails, error) {
		if !bypassCache {
			if st := c.getStore(); st != nil {
				if cached, ok := st.CacheGet(cacheKey); ok && cached != "" {
					var d TMDBTVDetails
					if json.Unmarshal([]byte(cached), &d) == nil && d.TMDBID != "" {
						return &d, nil
					}
				}
			}
		}
		q := url.Values{}
		q.Set("api_key", apiKey)
		q.Set("language", lang)
		q.Set("append_to_response", "credits,images,external_ids")
		q.Set("include_image_language", buildTMDBIncludeImageLanguages(lang))

		reqURL := fmt.Sprintf("%s/3/tv/%s?%s", baseURL, url.PathEscape(tmdbID), q.Encode())
		var parsed tmdbTVDetailsResp
		statusCode, err := c.doTMDBGetJSON(callCtx, c.clientFor(cfg), reqURL, apiKey, "tv detail", true, &parsed)
		if err != nil {
			return nil, err
		}
		if statusCode == http.StatusNotFound {
			return nil, nil
		}
		genreIDs := make([]int, 0, len(parsed.Genres))
		genreNames := make([]string, 0, len(parsed.Genres))
		for _, g := range parsed.Genres {
			if g.ID > 0 {
				genreIDs = append(genreIDs, g.ID)
			}
			if name := strings.TrimSpace(g.Name); name != "" {
				genreNames = append(genreNames, name)
			}
		}
		var cast []model.MediaCastMember
		if parsed.Credits != nil {
			cast = extractTopCast(parsed.Credits.Cast, 12)
		}
		posterPath := strings.TrimSpace(parsed.PosterPath)
		backdropPath := strings.TrimSpace(parsed.BackdropPath)
		logoPath := ""
		if parsed.Images != nil {
			posterPath = selectBestTMDBPoster(parsed.Images.Posters, lang, posterPath)
			backdropPath = selectBestTMDBBackdrop(parsed.Images.Backdrops, lang, backdropPath)
			logoPath = selectBestTMDBLogo(parsed.Images.Logos, lang)
		}
		imdbID := ""
		tvdbID := ""
		if parsed.ExternalIDs != nil {
			imdbID = strings.TrimSpace(parsed.ExternalIDs.IMDBID)
			if parsed.ExternalIDs.TVDBID > 0 {
				tvdbID = strconv.Itoa(parsed.ExternalIDs.TVDBID)
			}
		}
		d := &TMDBTVDetails{
			TMDBID:           strconv.Itoa(parsed.ID),
			IMDBID:           imdbID,
			TVDBID:           tvdbID,
			Name:             strings.TrimSpace(parsed.Name),
			OriginalName:     strings.TrimSpace(parsed.OriginalName),
			FirstAirDate:     strings.TrimSpace(parsed.FirstAirDate),
			PosterPath:       posterPath,
			BackdropPath:     backdropPath,
			LogoPath:         logoPath,
			Overview:         strings.TrimSpace(parsed.Overview),
			Tagline:          strings.TrimSpace(parsed.Tagline),
			VoteAverage:      parsed.VoteAverage,
			Status:           strings.TrimSpace(parsed.Status),
			InProduction:     parsed.InProduction,
			NumberOfSeasons:  parsed.NumberOfSeasons,
			NumberOfEpisodes: parsed.NumberOfEpisodes,
			GenreIDs:         genreIDs,
			GenreNames:       genreNames,
			OriginCountry:    append([]string(nil), parsed.OriginCountry...),
			OriginalLanguage: strings.ToLower(strings.TrimSpace(parsed.OriginalLanguage)),
			Seasons:          append([]TMDBSeasonInfo(nil), parsed.Seasons...),
			Cast:             cast,
		}
		if d.TMDBID == "0" || d.TMDBID == "" {
			d.TMDBID = tmdbID
		}
		if parsed.LastEpisodeToAir != nil {
			d.LastAirSeason = parsed.LastEpisodeToAir.SeasonNumber
			d.LastAirEpisode = parsed.LastEpisodeToAir.EpisodeNumber
			d.LastAirDate = strings.TrimSpace(parsed.LastEpisodeToAir.AirDate)
		}
		if st := c.getStore(); st != nil {
			if b, mErr := json.Marshal(d); mErr == nil {
				_ = st.CacheSet(cacheKey, string(b), 24*time.Hour)
			}
		}
		return d, nil
	})
	if err != nil {
		return nil, err
	}
	return cloneTMDBTVDetails(details), nil
}

type tmdbMovieDetailsResp struct {
	ID               int      `json:"id"`
	IMDBID           string   `json:"imdb_id"`
	Title            string   `json:"title"`
	OriginalTitle    string   `json:"original_title"`
	ReleaseDate      string   `json:"release_date"`
	Runtime          int      `json:"runtime"`
	PosterPath       string   `json:"poster_path"`
	BackdropPath     string   `json:"backdrop_path"`
	Overview         string   `json:"overview"`
	Tagline          string   `json:"tagline"`
	VoteAverage      float64  `json:"vote_average"`
	Status           string   `json:"status"`
	OriginCountry    []string `json:"origin_country"`
	OriginalLanguage string   `json:"original_language"`
	Genres           []struct {
		ID   int    `json:"id"`
		Name string `json:"name"`
	} `json:"genres"`
	BelongsToCollection *struct {
		ID         int    `json:"id"`
		Name       string `json:"name"`
		PosterPath string `json:"poster_path"`
	} `json:"belongs_to_collection"`
	Credits *struct {
		Cast []tmdbCastRaw `json:"cast"`
	} `json:"credits"`
	Images *tmdbImagesResp `json:"images"`
}

// GetMovieDetails fetches full movie metadata, cast, and collection info from TMDB /3/movie/{id}.
func (c *TMDBClient) GetMovieDetails(ctx context.Context, tmdbID string) (*TMDBMovieDetails, error) {
	if c == nil || c.cfgMgr == nil {
		return nil, nil
	}
	cfg := c.cfgMgr.ReadOnly().TMDB
	apiKey := strings.TrimSpace(cfg.APIKey)
	if apiKey == "" {
		return nil, nil
	}
	tmdbID = strings.TrimSpace(tmdbID)
	if tmdbID == "" {
		return nil, nil
	}
	if _, err := strconv.Atoi(tmdbID); err != nil {
		return nil, nil
	}
	domain := strings.TrimSpace(cfg.Domain)
	if domain == "" {
		domain = "api.tmdb.org"
	}
	baseURL := strings.TrimRight(domain, "/")
	if !strings.HasPrefix(baseURL, "http://") && !strings.HasPrefix(baseURL, "https://") {
		baseURL = "https://" + baseURL
	}
	lang := strings.TrimSpace(cfg.Language)
	if lang == "" {
		lang = "zh-CN"
	}

	cacheKey := "tmdb:movie_detail:v2:" + strings.ToLower(baseURL) + ":" + strings.ToLower(lang) + ":" + tmdbID
	if st := c.getStore(); st != nil {
		if cached, ok := st.CacheGet(cacheKey); ok && cached != "" {
			var d TMDBMovieDetails
			if json.Unmarshal([]byte(cached), &d) == nil && d.TMDBID != "" {
				return cloneTMDBMovieDetails(&d), nil
			}
		}
	}

	sfKey := strings.ToLower(baseURL) + "|" + strings.ToLower(lang) + "|" + tmdbID
	details, err := c.movieDetailSF.Do(ctx, sfKey, func(callCtx context.Context) (*TMDBMovieDetails, error) {
		if st := c.getStore(); st != nil {
			if cached, ok := st.CacheGet(cacheKey); ok && cached != "" {
				var d TMDBMovieDetails
				if json.Unmarshal([]byte(cached), &d) == nil && d.TMDBID != "" {
					return &d, nil
				}
			}
		}
		q := url.Values{}
		q.Set("api_key", apiKey)
		q.Set("language", lang)
		q.Set("append_to_response", "credits,images")
		q.Set("include_image_language", buildTMDBIncludeImageLanguages(lang))
		reqURL := fmt.Sprintf("%s/3/movie/%s?%s", baseURL, url.PathEscape(tmdbID), q.Encode())
		var parsed tmdbMovieDetailsResp
		statusCode, err := c.doTMDBGetJSON(callCtx, c.clientFor(cfg), reqURL, apiKey, "movie detail", true, &parsed)
		if err != nil {
			return nil, err
		}
		if statusCode == http.StatusNotFound {
			return nil, nil
		}
		genreIDs := make([]int, 0, len(parsed.Genres))
		genreNames := make([]string, 0, len(parsed.Genres))
		for _, g := range parsed.Genres {
			if g.ID > 0 {
				genreIDs = append(genreIDs, g.ID)
			}
			if name := strings.TrimSpace(g.Name); name != "" {
				genreNames = append(genreNames, name)
			}
		}
		var cast []model.MediaCastMember
		if parsed.Credits != nil {
			cast = extractTopCast(parsed.Credits.Cast, 12)
		}
		posterPath := strings.TrimSpace(parsed.PosterPath)
		backdropPath := strings.TrimSpace(parsed.BackdropPath)
		logoPath := ""
		if parsed.Images != nil {
			posterPath = selectBestTMDBPoster(parsed.Images.Posters, lang, posterPath)
			backdropPath = selectBestTMDBBackdrop(parsed.Images.Backdrops, lang, backdropPath)
			logoPath = selectBestTMDBLogo(parsed.Images.Logos, lang)
		}
		d := &TMDBMovieDetails{
			TMDBID:           strconv.Itoa(parsed.ID),
			IMDBID:           strings.TrimSpace(parsed.IMDBID),
			Title:            strings.TrimSpace(parsed.Title),
			OriginalTitle:    strings.TrimSpace(parsed.OriginalTitle),
			ReleaseDate:      strings.TrimSpace(parsed.ReleaseDate),
			Runtime:          parsed.Runtime,
			PosterPath:       posterPath,
			BackdropPath:     backdropPath,
			LogoPath:         logoPath,
			Overview:         strings.TrimSpace(parsed.Overview),
			Tagline:          strings.TrimSpace(parsed.Tagline),
			VoteAverage:      parsed.VoteAverage,
			Status:           strings.TrimSpace(parsed.Status),
			GenreIDs:         genreIDs,
			GenreNames:       genreNames,
			OriginCountry:    append([]string(nil), parsed.OriginCountry...),
			OriginalLanguage: strings.ToLower(strings.TrimSpace(parsed.OriginalLanguage)),
			Cast:             cast,
		}
		if d.TMDBID == "0" || d.TMDBID == "" {
			d.TMDBID = tmdbID
		}
		if parsed.BelongsToCollection != nil && parsed.BelongsToCollection.ID > 0 {
			d.CollectionID = strconv.Itoa(parsed.BelongsToCollection.ID)
			d.CollectionName = strings.TrimSpace(parsed.BelongsToCollection.Name)
			d.CollectionPoster = strings.TrimSpace(parsed.BelongsToCollection.PosterPath)
		}
		if st := c.getStore(); st != nil {
			if b, mErr := json.Marshal(d); mErr == nil {
				_ = st.CacheSet(cacheKey, string(b), 72*time.Hour)
			}
		}
		return d, nil
	})
	if err != nil {
		return nil, err
	}
	return cloneTMDBMovieDetails(details), nil
}

type tmdbSeasonEpisodesResp struct {
	Episodes []TMDBEpisodeInfo `json:"episodes"`
}

// GetTVSeasonEpisodes fetches episode metadata and stills from TMDB /3/tv/{id}/season/{n}.
func (c *TMDBClient) GetTVSeasonEpisodes(ctx context.Context, tmdbID string, seasonNumber int) ([]TMDBEpisodeInfo, error) {
	if c == nil || c.cfgMgr == nil || seasonNumber < 0 {
		return nil, nil
	}
	cfg := c.cfgMgr.ReadOnly().TMDB
	apiKey := strings.TrimSpace(cfg.APIKey)
	if apiKey == "" {
		return nil, nil
	}
	tmdbID = strings.TrimSpace(tmdbID)
	if tmdbID == "" {
		return nil, nil
	}
	if _, err := strconv.Atoi(tmdbID); err != nil {
		return nil, nil
	}
	domain := strings.TrimSpace(cfg.Domain)
	if domain == "" {
		domain = "api.tmdb.org"
	}
	baseURL := strings.TrimRight(domain, "/")
	if !strings.HasPrefix(baseURL, "http://") && !strings.HasPrefix(baseURL, "https://") {
		baseURL = "https://" + baseURL
	}
	lang := strings.TrimSpace(cfg.Language)
	if lang == "" {
		lang = "zh-CN"
	}

	cacheKey := fmt.Sprintf("tmdb:tv_season:v1:%s:%s:%d", strings.ToLower(lang), tmdbID, seasonNumber)
	if st := c.getStore(); st != nil {
		if cached, ok := st.CacheGet(cacheKey); ok && cached != "" {
			var eps []TMDBEpisodeInfo
			if json.Unmarshal([]byte(cached), &eps) == nil {
				return eps, nil
			}
		}
	}

	sfKey := fmt.Sprintf("%s|%s|%s|%d", strings.ToLower(baseURL), strings.ToLower(lang), tmdbID, seasonNumber)
	eps, err := c.seasonEpSF.Do(ctx, sfKey, func(callCtx context.Context) ([]TMDBEpisodeInfo, error) {
		q := url.Values{}
		q.Set("api_key", apiKey)
		q.Set("language", lang)
		reqURL := fmt.Sprintf("%s/3/tv/%s/season/%d?%s", baseURL, url.PathEscape(tmdbID), seasonNumber, q.Encode())
		var parsed tmdbSeasonEpisodesResp
		statusCode, err := c.doTMDBGetJSON(callCtx, c.clientFor(cfg), reqURL, apiKey, "tv season", true, &parsed)
		if err != nil {
			return nil, err
		}
		if statusCode == http.StatusNotFound {
			return nil, nil
		}
		if st := c.getStore(); st != nil {
			if b, mErr := json.Marshal(parsed.Episodes); mErr == nil {
				_ = st.CacheSet(cacheKey, string(b), 48*time.Hour)
			}
		}
		return parsed.Episodes, nil
	})
	if err != nil {
		return nil, err
	}
	return append([]TMDBEpisodeInfo(nil), eps...), nil
}

var reTMDBAPIKeyQuery = regexp.MustCompile(`(?i)([?&]api_key=)[^&\s"']+`)

func scrubTMDBSecretString(s, secret string) string {
	s = reTMDBAPIKeyQuery.ReplaceAllString(s, "${1}***")
	if secret != "" {
		s = strings.ReplaceAll(s, secret, "***")
		if escaped := url.QueryEscape(secret); escaped != "" && escaped != secret {
			s = strings.ReplaceAll(s, escaped, "***")
		}
	}
	return s
}

func scrubTMDBSecretErr(err error, secret string) error {
	if err == nil {
		return nil
	}
	var urlErr *url.Error
	if errors.As(err, &urlErr) && urlErr != nil {
		return &url.Error{
			Op:  urlErr.Op,
			URL: scrubTMDBSecretString(urlErr.URL, secret),
			Err: scrubTMDBSecretErr(urlErr.Err, secret),
		}
	}
	msg := err.Error()
	redacted := scrubTMDBSecretString(msg, secret)
	if redacted == msg {
		return err
	}
	return errors.New(redacted)
}

func scrubTMDBSecretsString(s, apiKey, proxyStr string) string {
	s = scrubTMDBSecretString(s, apiKey)
	trimmedProxy := strings.TrimSpace(proxyStr)
	if trimmedProxy == "" {
		return s
	}
	if scrubbed := netutil.ScrubProxySecret(trimmedProxy); scrubbed != "" && scrubbed != trimmedProxy {
		s = strings.ReplaceAll(s, trimmedProxy, scrubbed)
	}
	u, err := url.Parse(trimmedProxy)
	if err != nil {
		u, _ = netutil.ParseProxyURL(trimmedProxy)
	}
	if u != nil && u.User != nil {
		if pass, ok := u.User.Password(); ok && pass != "" {
			user := u.User.Username()
			s = strings.ReplaceAll(s, user+":"+pass+"@", user+":***@")
			encUserPass := url.UserPassword(user, pass).String()
			s = strings.ReplaceAll(s, encUserPass+"@", url.UserPassword(user, "***").String()+"@")
			if len(pass) >= 4 {
				s = strings.ReplaceAll(s, pass, "***")
				if escaped := url.QueryEscape(pass); escaped != "" && escaped != pass {
					s = strings.ReplaceAll(s, escaped, "***")
				}
			}
		}
	}
	return s
}

func scrubTMDBSecretsErr(err error, apiKey, proxyStr string) error {
	if err == nil {
		return nil
	}
	var urlErr *url.Error
	if errors.As(err, &urlErr) && urlErr != nil {
		return &url.Error{
			Op:  urlErr.Op,
			URL: scrubTMDBSecretsString(urlErr.URL, apiKey, proxyStr),
			Err: scrubTMDBSecretsErr(urlErr.Err, apiKey, proxyStr),
		}
	}
	msg := err.Error()
	redacted := scrubTMDBSecretsString(msg, apiKey, proxyStr)
	if redacted == msg {
		return err
	}
	return errors.New(redacted)
}

// TestConnection verifies TMDB API connectivity and credentials via /3/configuration
// using a temporary HTTP client configured with the provided proxy.
func (c *TMDBClient) TestConnection(ctx context.Context, domain, imageDomain, apiKey, proxy string) (bool, string, error) {
	apiKey = strings.TrimSpace(apiKey)
	if apiKey == "" {
		err := errors.New("tmdb: api_key is required")
		return false, "请先填写 TMDB API Key", err
	}

	trimmedDomain := strings.TrimSpace(domain)
	if strings.Contains(trimmedDomain, "://") {
		lower := strings.ToLower(trimmedDomain)
		if !strings.HasPrefix(lower, "http://") && !strings.HasPrefix(lower, "https://") {
			err := fmt.Errorf("tmdb: invalid domain %q", trimmedDomain)
			return false, "TMDB API 域名无效", err
		}
	}
	baseURL := netutil.NormalizeBaseURL(trimmedDomain, "https://api.tmdb.org")
	parsedBase, err := url.Parse(baseURL)
	if err != nil || parsedBase.Hostname() == "" || (parsedBase.Scheme != "http" && parsedBase.Scheme != "https") {
		err := fmt.Errorf("tmdb: invalid domain %q", trimmedDomain)
		return false, "TMDB API 域名无效", err
	}

	trimmedImgDomain := strings.TrimSpace(imageDomain)
	if strings.Contains(trimmedImgDomain, "://") {
		lower := strings.ToLower(trimmedImgDomain)
		if !strings.HasPrefix(lower, "http://") && !strings.HasPrefix(lower, "https://") {
			err := fmt.Errorf("tmdb: invalid image_domain %q", trimmedImgDomain)
			return false, "TMDB 图片镜像地址无效", err
		}
	}
	imgBase := netutil.NormalizeTMDBImageBaseURL(trimmedImgDomain)
	parsedImg, err := url.Parse(imgBase)
	if err != nil || parsedImg.Hostname() == "" || (parsedImg.Scheme != "http" && parsedImg.Scheme != "https") {
		err := fmt.Errorf("tmdb: invalid image_domain %q", trimmedImgDomain)
		return false, "TMDB 图片镜像地址无效", err
	}

	proxyStr := strings.TrimSpace(proxy)
	scrubbedProxy := ""
	if proxyStr != "" {
		parsedProxy, pErr := netutil.ParseProxyURL(proxyStr)
		if pErr != nil {
			cleanErr := scrubTMDBSecretsErr(pErr, apiKey, proxyStr)
			return false, "代理配置无效: " + cleanErr.Error(), cleanErr
		}
		scrubbedProxy = netutil.ScrubProxySecret(parsedProxy.String())
	}

	timeout := 15
	if c != nil && c.cfgMgr != nil {
		if t := c.cfgMgr.ReadOnly().TMDB.TimeoutSeconds; t > 0 {
			timeout = t
		}
	}

	tr := http.DefaultTransport.(*http.Transport).Clone()
	if err := netutil.ApplyProxyToTransport(tr, proxyStr); err != nil {
		cleanErr := scrubTMDBSecretsErr(err, apiKey, proxyStr)
		return false, "代理配置无效: " + cleanErr.Error(), cleanErr
	}
	hc := &http.Client{
		Timeout:   time.Duration(timeout) * time.Second,
		Transport: tr,
	}
	defer hc.CloseIdleConnections()

	q := url.Values{}
	q.Set("api_key", apiKey)
	reqURL := baseURL + "/3/configuration?" + q.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, reqURL, nil)
	if err != nil {
		cleanErr := scrubTMDBSecretsErr(err, apiKey, proxyStr)
		return false, "构造 TMDB 请求失败: " + cleanErr.Error(), fmt.Errorf("tmdb: build test request: %w", cleanErr)
	}
	req.Header.Set("Accept", "application/json")

	resp, err := hc.Do(req)
	if err != nil {
		cleanErr := scrubTMDBSecretsErr(err, apiKey, proxyStr)
		return false, "TMDB 连接失败: " + cleanErr.Error(), fmt.Errorf("tmdb: test connection failed: %w", cleanErr)
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, tmdbDrainTailBytes))
		_ = resp.Body.Close()
	}()

	if resp.StatusCode == http.StatusUnauthorized {
		err := errors.New("tmdb: HTTP 401 unauthorized")
		return false, "TMDB API Key 无效（HTTP 401）", err
	}
	if resp.StatusCode != http.StatusOK {
		err := fmt.Errorf("tmdb: HTTP %d", resp.StatusCode)
		return false, fmt.Sprintf("TMDB 连接异常（HTTP %d）", resp.StatusCode), err
	}

	var cfgResp map[string]any
	if err := json.NewDecoder(io.LimitReader(resp.Body, tmdbMaxBodyBytes)).Decode(&cfgResp); err != nil {
		cleanErr := scrubTMDBSecretsErr(err, apiKey, proxyStr)
		return false, "TMDB 响应解析失败: " + cleanErr.Error(), fmt.Errorf("tmdb: decode configuration response: %w", cleanErr)
	}

	proxyDesc := "直连"
	if scrubbedProxy != "" {
		proxyDesc = scrubbedProxy
	}
	return true, fmt.Sprintf("TMDB 连接正常（图片镜像: %s，代理: %s）", imgBase, proxyDesc), nil
}

func (c *TMDBClient) clientFor(cfg config.TMDBConfig) *http.Client {
	if c.httpClient != nil {
		return c.httpClient
	}
	timeout := cfg.TimeoutSeconds
	if timeout <= 0 {
		timeout = 15
	}
	proxyStr := strings.TrimSpace(cfg.Proxy)

	c.clientMu.Lock()
	defer c.clientMu.Unlock()
	if c.cachedClient != nil && c.cachedProxy == proxyStr && c.cachedTimeout == timeout {
		return c.cachedClient
	}
	if c.cachedClient != nil {
		c.cachedClient.CloseIdleConnections()
	}
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.MaxIdleConns = 64
	tr.MaxIdleConnsPerHost = 16
	tr.IdleConnTimeout = 90 * time.Second
	if proxyStr != "" {
		_ = netutil.ApplyProxyToTransport(tr, proxyStr)
	}
	c.cachedClient = &http.Client{
		Timeout:   time.Duration(timeout) * time.Second,
		Transport: tr,
	}
	c.cachedProxy = proxyStr
	c.cachedTimeout = timeout
	return c.cachedClient
}

func selectVerifiedTMDB(queryTitle, queryYear string, isMovie bool, items []tmdbSearchItem) *tmdbSearchItem {
	type scored struct {
		item       *tmdbSearchItem
		titleScore float64
		yearMatch  bool
	}
	var matched []scored
	for i := range items {
		it := &items[i]
		sim := maxTitleSimilarity(queryTitle, it.displayTitle(isMovie), it.origTitle(isMovie))
		if sim < 0.80 {
			continue
		}
		yMatch := queryYear != "" && it.year(isMovie) == queryYear
		matched = append(matched, scored{
			item:       it,
			titleScore: sim,
			yearMatch:  yMatch,
		})
	}
	if len(matched) == 0 {
		return nil
	}

	if queryYear != "" {
		var dated []scored
		for _, m := range matched {
			if m.yearMatch {
				dated = append(dated, m)
			}
		}
		if len(dated) > 0 {
			matched = dated
		} else if isMovie {
			// For movies with an explicit year, avoid matching a different release year.
			return nil
		}
	}

	best := matched[0]
	for _, cand := range matched[1:] {
		if cand.titleScore > best.titleScore {
			best = cand
		} else if cand.titleScore == best.titleScore && cand.item.Popularity > best.item.Popularity {
			best = cand
		}
	}
	return best.item
}

func maxTitleSimilarity(query string, candidates ...string) float64 {
	nq := NormalizeTitle(query)
	if nq == "" {
		return 0
	}
	best := 0.0
	for _, cand := range candidates {
		nc := NormalizeTitle(cand)
		if nc == "" {
			continue
		}
		if nq == nc {
			return 1.0
		}
		sim := runeSimilarity(nq, nc)
		if sim > best {
			best = sim
		}
	}
	return best
}

// runeSimilarity returns 1 - levenshtein(a,b)/max(len(a),len(b)) in [0, 1].
func runeSimilarity(a, b string) float64 {
	ra := []rune(a)
	rb := []rune(b)
	return runeSimilarityRunes(ra, rb, nil, nil)
}

// runeSimilarityRunes computes rune-level similarity using optional reusable scratch buffers.
func runeSimilarityRunes(ra, rb []rune, prevBuf, currBuf *[]int) float64 {
	la, lb := len(ra), len(rb)
	if la == 0 || lb == 0 {
		return 0
	}
	var prev, curr []int
	if prevBuf != nil && currBuf != nil {
		if cap(*prevBuf) < lb+1 {
			*prevBuf = make([]int, lb+1)
		} else {
			*prevBuf = (*prevBuf)[:lb+1]
		}
		if cap(*currBuf) < lb+1 {
			*currBuf = make([]int, lb+1)
		} else {
			*currBuf = (*currBuf)[:lb+1]
		}
		prev = *prevBuf
		curr = *currBuf
	} else {
		prev = make([]int, lb+1)
		curr = make([]int, lb+1)
	}
	for j := 0; j <= lb; j++ {
		prev[j] = j
	}
	for i := 1; i <= la; i++ {
		curr[0] = i
		for j := 1; j <= lb; j++ {
			cost := 1
			if ra[i-1] == rb[j-1] {
				cost = 0
			}
			del := prev[j] + 1
			ins := curr[j-1] + 1
			sub := prev[j-1] + cost
			m := del
			if ins < m {
				m = ins
			}
			if sub < m {
				m = sub
			}
			curr[j] = m
		}
		prev, curr = curr, prev
	}
	maxLen := la
	if lb > maxLen {
		maxLen = lb
	}
	return 1.0 - float64(prev[lb])/float64(maxLen)
}

func hasGenre(genres []int, target int) bool {
	for _, g := range genres {
		if g == target {
			return true
		}
	}
	return false
}

func hasAnyCountry(countries []string, targets ...string) bool {
	for _, c := range countries {
		cu := strings.ToUpper(strings.TrimSpace(c))
		for _, t := range targets {
			if cu == t {
				return true
			}
		}
	}
	return false
}

func isChineseLang(lang string) bool {
	switch strings.ToLower(strings.TrimSpace(lang)) {
	case "zh", "cn", "bo", "za", "zh-cn", "zh-tw", "zh-hk":
		return true
	default:
		return false
	}
}

// InferSecondaryCategory maps TMDB genres/countries/language to Emby-friendly Chinese secondary categories
// following config/default-category.yaml.
func InferSecondaryCategory(mediaType model.MediaType, genreIDs []int, originCountry []string, originalLanguage string) string {
	switch mediaType {
	case model.MediaTypeMovie:
		if hasGenre(genreIDs, 99) && hasGenre(genreIDs, 10402) {
			return "演唱会"
		}
		if hasGenre(genreIDs, 16) {
			return "动画电影"
		}
		if isChineseLang(originalLanguage) || hasAnyCountry(originCountry, "CN", "TW", "HK") {
			return "华语电影"
		}
		return "外语电影"

	case model.MediaTypeAnime:
		if hasAnyCountry(originCountry, "CN", "TW", "HK") || isChineseLang(originalLanguage) {
			return "国漫"
		}
		return "动漫"

	case model.MediaTypeTV:
		if hasGenre(genreIDs, 99) {
			return "纪录片"
		}
		if hasGenre(genreIDs, 10762) {
			return "儿童"
		}
		if hasGenre(genreIDs, 10764) || hasGenre(genreIDs, 10767) {
			return "综艺"
		}
		if hasAnyCountry(originCountry, "CN", "TW", "HK") || isChineseLang(originalLanguage) {
			return "国产剧"
		}
		if hasAnyCountry(originCountry, "US", "FR", "GB", "DE", "ES", "IT", "NL", "PT", "RU", "UK", "CA", "AU") {
			return "欧美剧"
		}
		if hasAnyCountry(originCountry, "JP", "KP", "KR", "TH", "IN", "SG") {
			return "日韩剧"
		}
		return "未分类"

	default:
		return ""
	}
}

func containsCJK(s string) bool {
	for _, r := range s {
		if unicode.Is(unicode.Han, r) || unicode.Is(unicode.Hiragana, r) || unicode.Is(unicode.Katakana, r) || unicode.Is(unicode.Hangul, r) {
			return true
		}
	}
	return false
}

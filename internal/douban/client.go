package douban

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha1"
	"encoding/base64"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"html"
	"io"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"

	"velabox/internal/config"
	"velabox/internal/model"
	"velabox/internal/netutil"
)

const (
	defaultWebBase   = "https://movie.douban.com"
	defaultRSSBase   = "https://www.douban.com"
	defaultFrodoBase = "https://frodo.douban.com"

	frodoUserAgent = "MicroMessenger/"
	webUserAgent   = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"

	collectionPageSize    = 15
	maxCollectionPages    = 100
	detailCacheTTL        = 2 * time.Hour
	detailCacheMaxEntries = 1000
	detailCacheEvictBatch = detailCacheMaxEntries / 10
)

var errFrodoUnconfigured = errors.New("douban frodo api credentials not configured")

// Option configures a Douban Client.
type Option func(*Client)

// WithHTTPClient overrides the HTTP client used by the Douban client.
func WithHTTPClient(hc *http.Client) Option {
	return func(c *Client) {
		if hc != nil {
			c.httpClient = hc
			c.customHTTP = true
		}
	}
}

// WithBaseURLs overrides the Douban web/RSS and Frodo API base URLs (useful for testing).
func WithBaseURLs(webBase, frodoBase string) Option {
	return func(c *Client) {
		if webBase != "" {
			trimmed := strings.TrimRight(webBase, "/")
			c.webBase = trimmed
			c.rssBase = trimmed
		}
		if frodoBase != "" {
			c.frodoBase = strings.TrimRight(frodoBase, "/")
		}
	}
}

// WithFrodoCredentials sets explicit Douban Frodo API credentials (useful for testing or custom injection).
func WithFrodoCredentials(apiKey, apiSecret, referer string) Option {
	return func(c *Client) {
		c.frodoAPIKey = strings.TrimSpace(apiKey)
		c.frodoAPISecret = strings.TrimSpace(apiSecret)
		c.frodoReferer = strings.TrimSpace(referer)
	}
}

type cachedDetail struct {
	item      model.DoubanItem
	expiresAt time.Time
}

type frodoHTTPError struct {
	StatusCode int
	URLPath    string
}

func (e *frodoHTTPError) Error() string {
	return fmt.Sprintf("frodo HTTP %d for %s", e.StatusCode, e.URLPath)
}

func newDefaultTransport() *http.Transport {
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.MaxIdleConns = 32
	tr.MaxIdleConnsPerHost = 8
	tr.IdleConnTimeout = 90 * time.Second
	return tr
}

// Client interacts with Douban RSS feeds, web collection pages, and Frodo API.
type Client struct {
	mu             sync.RWMutex
	cfgMgr         *config.Manager
	httpClient     *http.Client
	customHTTP     bool
	proxyKey       string
	proxyClient    *http.Client
	webBase        string
	rssBase        string
	frodoBase      string
	frodoAPIKey    string
	frodoAPISecret string
	frodoReferer   string

	detailCacheMu sync.RWMutex
	detailCache   map[string]cachedDetail
	detailNegExp  map[string]time.Time
	reqSem        chan struct{}
}

// NewClient constructs a new Douban Client with optional functional options.
func NewClient(cfgMgr *config.Manager, opts ...Option) *Client {
	c := &Client{
		cfgMgr:    cfgMgr,
		webBase:   defaultWebBase,
		rssBase:   defaultRSSBase,
		frodoBase: defaultFrodoBase,
		reqSem:    make(chan struct{}, 4),
		httpClient: &http.Client{
			Timeout:   20 * time.Second,
			Transport: newDefaultTransport(),
		},
	}
	for _, opt := range opts {
		if opt != nil {
			opt(c)
		}
	}
	return c
}

// WithHTTPClient sets a custom *http.Client and returns the Client for method chaining.
func (c *Client) WithHTTPClient(hc *http.Client) *Client {
	c.mu.Lock()
	defer c.mu.Unlock()
	if hc != nil {
		if c.proxyClient != nil {
			c.proxyClient.CloseIdleConnections()
			c.proxyClient = nil
			c.proxyKey = ""
		}
		c.httpClient = hc
		c.customHTTP = true
	}
	return c
}

// WithBaseURLs overrides web/RSS and Frodo API base URLs and returns the Client for method chaining.
func (c *Client) WithBaseURLs(webBase, frodoBase string) *Client {
	c.mu.Lock()
	if webBase != "" {
		trimmed := strings.TrimRight(webBase, "/")
		c.webBase = trimmed
		c.rssBase = trimmed
	}
	if frodoBase != "" {
		c.frodoBase = strings.TrimRight(frodoBase, "/")
	}
	c.mu.Unlock()

	c.detailCacheMu.Lock()
	c.detailCache = nil
	c.detailNegExp = nil
	c.detailCacheMu.Unlock()
	return c
}

func (c *Client) getConfig() *config.DoubanConfig {
	return &c.cfgMgr.ReadOnly().Douban
}

func (c *Client) getHTTPClient() *http.Client {
	return c.getHTTPClientForProxy(strings.TrimSpace(c.getConfig().Proxy))
}

func (c *Client) getHTTPClientForProxy(proxyStr string) *http.Client {
	c.mu.RLock()
	if c.customHTTP && c.httpClient != nil {
		hc := c.httpClient
		c.mu.RUnlock()
		return hc
	}
	if proxyStr == "" {
		hc := c.httpClient
		hasCached := c.proxyClient != nil
		c.mu.RUnlock()
		if hasCached {
			c.mu.Lock()
			if c.proxyClient != nil {
				c.proxyClient.CloseIdleConnections()
				c.proxyClient = nil
				c.proxyKey = ""
			}
			c.mu.Unlock()
		}
		return hc
	}
	if c.proxyClient != nil && c.proxyKey == proxyStr {
		pc := c.proxyClient
		c.mu.RUnlock()
		return pc
	}
	hc := c.httpClient
	c.mu.RUnlock()

	tr := newDefaultTransport()
	if err := netutil.ApplyProxyToTransport(tr, proxyStr); err != nil {
		return hc
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if c.customHTTP && c.httpClient != nil {
		return c.httpClient
	}
	if c.proxyClient != nil && c.proxyKey == proxyStr {
		return c.proxyClient
	}
	if c.proxyClient != nil {
		c.proxyClient.CloseIdleConnections()
	}
	c.proxyKey = proxyStr
	c.proxyClient = &http.Client{
		Timeout:   20 * time.Second,
		Transport: tr,
	}
	return c.proxyClient
}

func (c *Client) bases() (webBase, rssBase, frodoBase string) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.webBase, c.rssBase, c.frodoBase
}

// --- Title & Season parsing ---

var (
	reChineseSeason = regexp.MustCompile(`(?:[\s:：\-_./]*[\(（\[【])?\s*第\s*([零一二两三四五六七八九十百\d]+)\s*季\s*(?:[\)）\]】])?`)
	reEnglishSeason = regexp.MustCompile(`(?i)(?:^|[\s:：\-_./\(（\[【])Season[\s._\-]*0*(\d{1,2})\s*[\)）\]】]*$`)
	reShortSeason   = regexp.MustCompile(`(?i)(?:[\s:：\-_./\(（\[【])S0*(\d{1,2})\s*[\)）\]】]*$`)
	reUnicodeRoman  = regexp.MustCompile(`[\s:：\-_./]*([ⅠⅡⅢⅣⅤⅥⅦⅧⅨⅩⅪⅫ])\s*$`)
	reASCIIRoman    = regexp.MustCompile(`[\s:：\-_./]+(XII|XI|IX|VIII|VII|VI|IV|III|II|X|V)\s*$`)
	reTrailingDigit = regexp.MustCompile(`^(.*?)(\s+|[\p{Han}])(\d+)$`)
	reCleanupSuffix = regexp.MustCompile(`[\s:：\-_./]+$`)
	reEmptyBrackets = regexp.MustCompile(`(?:\(\s*\)|（\s*）|\[\s*\]|【\s*】)\s*$`)
)

var unicodeRomanValues = map[rune]int{
	'Ⅰ': 1, 'Ⅱ': 2, 'Ⅲ': 3, 'Ⅳ': 4, 'Ⅴ': 5, 'Ⅵ': 6,
	'Ⅶ': 7, 'Ⅷ': 8, 'Ⅸ': 9, 'Ⅹ': 10, 'Ⅺ': 11, 'Ⅻ': 12,
}

var asciiRomanValues = map[string]int{
	"II": 2, "III": 3, "IV": 4, "V": 5, "VI": 6,
	"VII": 7, "VIII": 8, "IX": 9, "X": 10, "XI": 11, "XII": 12,
}

// ParseTitleSeason parses Chinese & English season markers (第一季..第二十季, 第4季,
// Season 4, S04, trailing Roman/digit season indicators) and strips the season suffix cleanly.
func ParseTitleSeason(raw string) (cleanTitle string, season int) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return "", 0
	}

	// 1. Explicit Chinese season marker: 第一季..第二十季, 第4季, 第 04 季
	if loc := reChineseSeason.FindStringSubmatchIndex(s); loc != nil {
		numToken := s[loc[2]:loc[3]]
		if n := parseChineseOrArabicInt(numToken); n > 0 && n <= 99 {
			prefix := strings.TrimSpace(s[:loc[0]])
			suffix := strings.TrimSpace(s[loc[1]:])
			combined := strings.TrimSpace(prefix + " " + suffix)
			return cleanSeasonRemainder(combined), n
		}
	}

	// 2. Explicit English "Season N"
	if loc := reEnglishSeason.FindStringSubmatchIndex(s); loc != nil {
		if n, err := strconv.Atoi(s[loc[2]:loc[3]]); err == nil && n > 0 && n <= 99 {
			return cleanSeasonRemainder(s[:loc[0]]), n
		}
	}

	// 3. Explicit short form "S04" / "S4"
	if loc := reShortSeason.FindStringSubmatchIndex(s); loc != nil {
		if n, err := strconv.Atoi(s[loc[2]:loc[3]]); err == nil && n > 0 && n <= 99 {
			return cleanSeasonRemainder(s[:loc[0]]), n
		}
	}

	// 4. Trailing Unicode Roman numerals (Ⅰ..Ⅻ)
	if loc := reUnicodeRoman.FindStringSubmatchIndex(s); loc != nil {
		romanStr := s[loc[2]:loc[3]]
		runes := []rune(romanStr)
		if len(runes) == 1 {
			if n, ok := unicodeRomanValues[runes[0]]; ok {
				cleaned := cleanSeasonRemainder(s[:loc[0]])
				if cleaned != "" {
					return cleaned, n
				}
			}
		}
	}

	// 5. Trailing uppercase ASCII Roman numerals (II..XII) preceded by separator
	if loc := reASCIIRoman.FindStringSubmatchIndex(s); loc != nil {
		roman := s[loc[2]:loc[3]]
		if n, ok := asciiRomanValues[roman]; ok {
			cleaned := cleanSeasonRemainder(s[:loc[0]])
			if cleaned != "" && !endsWithNonSeasonPrefix(cleaned) {
				return cleaned, n
			}
		}
	}

	// 6. Trailing digit season indicator (1..20), avoiding 4-digit years, leading zeros, or ASCII-attached codes like F1
	if m := reTrailingDigit.FindStringSubmatch(s); m != nil {
		prefix := m[1]
		sep := m[2]
		digits := m[3]
		// Reject leading zeros (e.g., 007) or numbers > 20 or years (19xx/20xx)
		if len(digits) <= 2 && !strings.HasPrefix(digits, "0") {
			if n, err := strconv.Atoi(digits); err == nil && n >= 1 && n <= 20 {
				candidate := prefix
				if strings.TrimSpace(sep) != "" {
					// sep was a CJK rune that belongs to the title
					candidate = prefix + sep
				}
				candidate = cleanSeasonRemainder(candidate)
				// Ensure we didn't strip from something like "No. 1" or "Part 2" or pure number
				if candidate != "" && !endsWithNonSeasonPrefix(candidate) {
					return candidate, n
				}
			}
		}
	}

	return s, 0
}

var nonSeasonPrefixes = []string{
	"no", "no.", "vol", "vol.", "ep", "episode", "chapter", "part", "part.", "pt", "pt.",
}

var chineseDigits = map[rune]int{
	'零': 0, '一': 1, '二': 2, '两': 2, '三': 3, '四': 4,
	'五': 5, '六': 6, '七': 7, '八': 8, '九': 9,
}

func endsWithNonSeasonPrefix(s string) bool {
	lower := strings.ToLower(strings.TrimSpace(s))
	for _, kw := range nonSeasonPrefixes {
		if strings.HasSuffix(lower, " "+kw) || lower == kw {
			return true
		}
	}
	return false
}

func cleanSeasonRemainder(s string) string {
	s = strings.TrimSpace(s)
	for {
		prev := s
		s = reEmptyBrackets.ReplaceAllString(s, "")
		s = reCleanupSuffix.ReplaceAllString(s, "")
		s = strings.TrimSpace(s)
		if s == prev {
			break
		}
	}
	return s
}

func parseChineseOrArabicInt(token string) int {
	token = strings.TrimSpace(token)
	if token == "" {
		return 0
	}
	if n, err := strconv.Atoi(token); err == nil {
		return n
	}
	total := 0
	current := 0
	for _, r := range token {
		switch r {
		case '十':
			if current == 0 {
				current = 1
			}
			total += current * 10
			current = 0
		case '百':
			if current == 0 {
				current = 1
			}
			total += current * 100
			current = 0
		default:
			d, ok := chineseDigits[r]
			if !ok {
				return 0
			}
			current = current*10 + d
		}
	}
	return total + current
}

// --- RSS Fetching ---

type rssDocument struct {
	Channel struct {
		Items []rssItem `xml:"item"`
	} `xml:"channel"`
}

type rssItem struct {
	Title       string `xml:"title"`
	Link        string `xml:"link"`
	Description string `xml:"description"`
	PubDate     string `xml:"pubDate"`
}

var (
	reSubjectID = regexp.MustCompile(`/subject/(\d+)`)
	reImgSrc    = regexp.MustCompile(`<img[^>]*\bsrc=["']([^"']+)["']`)
)

// FetchUserRSS fetches `{webBase}/feed/people/{userID}/interests` RSS 2.0 XML
// and returns normalized DoubanItem entries filtered by interestTypes (if non-empty).
func (c *Client) FetchUserRSS(ctx context.Context, userID string, interestTypes []string) ([]model.DoubanItem, error) {
	userID = strings.TrimSpace(userID)
	if userID == "" {
		return nil, errors.New("douban userID is empty")
	}

	_, rssBase, _ := c.bases()
	endpoint := fmt.Sprintf("%s/feed/people/%s/interests", rssBase, url.PathEscape(userID))

	body, err := c.doWebGet(ctx, endpoint, false)
	if err != nil {
		return nil, fmt.Errorf("fetch douban rss for %s: %w", userID, err)
	}

	var doc rssDocument
	if err := xml.Unmarshal(body, &doc); err != nil {
		return nil, fmt.Errorf("parse douban rss xml for %s: %w", userID, err)
	}

	allowed := make(map[string]struct{}, len(interestTypes))
	for _, t := range interestTypes {
		t = strings.ToLower(strings.TrimSpace(t))
		if t != "" {
			allowed[t] = struct{}{}
		}
	}

	var items []model.DoubanItem
	for _, ri := range doc.Channel.Items {
		rawTitle := strings.TrimSpace(ri.Title)
		link := strings.TrimSpace(ri.Link)
		if rawTitle == "" || link == "" {
			continue
		}

		// Skip book/music subjects
		lowerLink := strings.ToLower(link)
		if strings.Contains(lowerLink, "book.douban.com") || strings.Contains(lowerLink, "music.douban.com") {
			continue
		}

		var interestType, title string
		switch {
		case strings.HasPrefix(rawTitle, "想看"):
			interestType = "wish"
			title = strings.TrimSpace(strings.TrimPrefix(rawTitle, "想看"))
		case strings.HasPrefix(rawTitle, "在看"):
			interestType = "do"
			title = strings.TrimSpace(strings.TrimPrefix(rawTitle, "在看"))
		case strings.HasPrefix(rawTitle, "看过"):
			interestType = "collect"
			title = strings.TrimSpace(strings.TrimPrefix(rawTitle, "看过"))
		default:
			// Not a movie/TV interest (e.g. 想读, 在听)
			continue
		}

		if len(allowed) > 0 {
			if _, ok := allowed[interestType]; !ok {
				continue
			}
		}

		idMatch := reSubjectID.FindStringSubmatch(link)
		if len(idMatch) < 2 {
			continue
		}
		doubanID := idMatch[1]

		markedAt := parseRSSPubDate(ri.PubDate)
		poster := ""
		if pm := reImgSrc.FindStringSubmatch(ri.Description); len(pm) >= 2 {
			poster = normalizePosterURL(pm[1])
		}

		items = append(items, model.DoubanItem{
			DoubanID:     doubanID,
			Title:        title,
			PosterURL:    poster,
			UserID:       userID,
			InterestType: interestType,
			MarkedAt:     markedAt,
		})
	}

	return items, nil
}

var rssPubDateLayouts = []string{
	time.RFC1123,
	time.RFC1123Z,
	time.RFC822,
	time.RFC822Z,
	"Mon, 2 Jan 2006 15:04:05 MST",
	"Mon, 2 Jan 2006 15:04:05 -0700",
	"2006-01-02 15:04:05",
	"2006-01-02",
}

func parseRSSPubDate(s string) time.Time {
	s = strings.TrimSpace(s)
	if s == "" {
		return time.Time{}
	}
	for _, layout := range rssPubDateLayouts {
		if t, err := time.Parse(layout, s); err == nil {
			return t
		}
	}
	return time.Time{}
}

// --- Web Collection Fetching ---

var (
	reCollectionItemStart = regexp.MustCompile(`(?i)<div[^>]*\bclass=["'](?:[^"']*\s)?item(?:\s[^"']*)?["'][^>]*>`)
	rePaginatorStart      = regexp.MustCompile(`(?i)<div[^>]*\bclass=["'][^"']*\bpaginator\b[^"']*["']`)
	reEmTag               = regexp.MustCompile(`(?is)<em[^>]*>(.*?)</em>`)
	reAnchorHrefSubject   = regexp.MustCompile(`(?is)<a[^>]*\bhref=["']([^"']*?/subject/(\d+)[^"']*)["'][^>]*>(.*?)</a>`)
	reImgAlt              = regexp.MustCompile(`(?i)<img[^>]*\balt=["']([^"']+)["']`)
	reIntroLi             = regexp.MustCompile(`(?is)<li[^>]*\bclass=["'][^"']*\bintro\b[^"']*["'][^>]*>(.*?)</li>`)
	reDateSpan            = regexp.MustCompile(`(?is)<span[^>]*\bclass=["'][^"']*\bdate\b[^"']*["'][^>]*>\s*(\d{4}-\d{2}-\d{2})\s*</span>`)
	reYear4               = regexp.MustCompile(`\b((?:19|20)\d{2})\b`)
	reHTMLTags            = regexp.MustCompile(`<[^>]+>`)
)

// FetchUserCollection fetches `{webBase}/people/{userID}/{interestType}?start=...` HTML pages,
// parsing subject items and paginating until empty or older than maxDays.
func (c *Client) FetchUserCollection(ctx context.Context, userID, interestType string, maxDays int) ([]model.DoubanItem, error) {
	userID = strings.TrimSpace(userID)
	interestType = strings.ToLower(strings.TrimSpace(interestType))
	if userID == "" {
		return nil, errors.New("douban userID is empty")
	}
	if interestType == "" {
		interestType = "wish"
	}

	webBase, _, _ := c.bases()
	var cutoff time.Time
	if maxDays > 0 {
		// Compare by date boundary (start of cutoff day in local time)
		now := time.Now()
		cutoff = time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, now.Location()).AddDate(0, 0, -maxDays)
	}

	var all []model.DoubanItem
	seen := make(map[string]struct{})
	start := 0

	for page := 0; page < maxCollectionPages; page++ {
		if err := ctx.Err(); err != nil {
			return all, err
		}

		endpoint := fmt.Sprintf("%s/people/%s/%s?start=%d&sort=time&rating=all&filter=all&mode=grid",
			webBase, url.PathEscape(userID), url.PathEscape(interestType), start)

		body, err := c.doWebGet(ctx, endpoint, true)
		if err != nil {
			if page == 0 {
				return nil, fmt.Errorf("fetch douban collection %s/%s: %w", userID, interestType, err)
			}
			break
		}

		pageItems := parseCollectionHTML(string(body), userID, interestType)
		if len(pageItems) == 0 {
			break
		}

		addedOnPage := 0
		stopPaging := false
		for _, item := range pageItems {
			if !cutoff.IsZero() && !item.MarkedAt.IsZero() && item.MarkedAt.Before(cutoff) {
				stopPaging = true
				break
			}
			if _, dup := seen[item.DoubanID]; dup {
				continue
			}
			seen[item.DoubanID] = struct{}{}
			all = append(all, item)
			addedOnPage++
		}

		if stopPaging || addedOnPage == 0 {
			break
		}
		start += collectionPageSize
	}

	return all, nil
}

func parseCollectionHTML(pageHTML, userID, interestType string) []model.DoubanItem {
	// Trim trailing paginator/footer so the last item block does not absorb unrelated links.
	if loc := rePaginatorStart.FindStringIndex(pageHTML); loc != nil {
		pageHTML = pageHTML[:loc[0]]
	}

	locs := reCollectionItemStart.FindAllStringIndex(pageHTML, -1)
	if len(locs) == 0 {
		return nil
	}

	var items []model.DoubanItem
	for i, loc := range locs {
		end := len(pageHTML)
		if i+1 < len(locs) {
			end = locs[i+1][0]
		}
		block := pageHTML[loc[0]:end]

		anchorMatch := reAnchorHrefSubject.FindStringSubmatch(block)
		if len(anchorMatch) < 3 {
			continue
		}
		doubanID := anchorMatch[2]

		var rawTitle string
		if em := reEmTag.FindStringSubmatch(block); len(em) >= 2 {
			rawTitle = cleanHTMLText(em[1])
		}
		if rawTitle == "" {
			rawTitle = cleanHTMLText(anchorMatch[3])
		}
		if rawTitle == "" {
			if alt := reImgAlt.FindStringSubmatch(block); len(alt) >= 2 {
				rawTitle = strings.TrimSpace(html.UnescapeString(alt[1]))
			}
		}

		title := rawTitle
		origTitle := ""
		if parts := strings.SplitN(rawTitle, " / ", 2); len(parts) == 2 {
			title = strings.TrimSpace(parts[0])
			origTitle = strings.TrimSpace(parts[1])
		}

		var markedAt time.Time
		dateLoc := reDateSpan.FindStringSubmatchIndex(block)
		if len(dateLoc) >= 4 {
			if parsed, err := time.ParseInLocation("2006-01-02", block[dateLoc[2]:dateLoc[3]], time.Local); err == nil {
				markedAt = parsed
			}
		}

		year := ""
		if intro := reIntroLi.FindStringSubmatch(block); len(intro) >= 2 {
			if ym := reYear4.FindStringSubmatch(cleanHTMLText(intro[1])); len(ym) >= 2 {
				year = ym[1]
			}
		}
		if year == "" {
			// Fallback: extract year from block text excluding marked date (reusing dateLoc).
			blockNoDate := block
			if len(dateLoc) >= 2 {
				blockNoDate = block[:dateLoc[0]] + block[dateLoc[1]:]
			}
			if ym := reYear4.FindStringSubmatch(cleanHTMLText(blockNoDate)); len(ym) >= 2 {
				year = ym[1]
			}
		}

		poster := ""
		if pm := reImgSrc.FindStringSubmatch(block); len(pm) >= 2 {
			poster = normalizePosterURL(pm[1])
		}

		items = append(items, model.DoubanItem{
			DoubanID:      doubanID,
			Title:         title,
			OriginalTitle: origTitle,
			Year:          year,
			PosterURL:     poster,
			UserID:        userID,
			InterestType:  interestType,
			MarkedAt:      markedAt,
		})
	}

	return items
}

// --- Detail Fetching (Frodo API + Web HTML fallback) ---

type frodoDetailResp struct {
	ID               string   `json:"id"`
	Title            string   `json:"title"`
	OriginalTitle    string   `json:"original_title"`
	Year             string   `json:"year"`
	Type             string   `json:"type"`
	Subtype          string   `json:"subtype"`
	IsTV             bool     `json:"is_tv"`
	Genres           []string `json:"genres"`
	EpisodesCount    int      `json:"episodes_count"`
	SeasonsCount     int      `json:"seasons_count"`
	SeasonNumber     int      `json:"season_number"`
	CoverURL         string   `json:"cover_url"`
	Intro            string   `json:"intro"`
	CardSubtitle     string   `json:"card_subtitle"`
	IMDb             string   `json:"imdb"`
	IMDbID           string   `json:"imdb_id"`
	LocalizedMessage string   `json:"localized_message"`
	Msg              string   `json:"msg"`
	Code             int      `json:"code"`
	Rating           struct {
		Value float64 `json:"value"`
		Count int     `json:"count"`
	} `json:"rating"`
	Pic struct {
		Large  string `json:"large"`
		Normal string `json:"normal"`
	} `json:"pic"`
	Cover struct {
		URL string `json:"url"`
	} `json:"cover"`
}

func (c *Client) getCachedDetail(doubanID string) (*model.DoubanItem, bool) {
	c.detailCacheMu.RLock()
	entry, ok := c.detailCache[doubanID]
	c.detailCacheMu.RUnlock()
	if !ok {
		return nil, false
	}
	if time.Now().After(entry.expiresAt) {
		c.detailCacheMu.Lock()
		if cur, exists := c.detailCache[doubanID]; exists && time.Now().After(cur.expiresAt) {
			delete(c.detailCache, doubanID)
		}
		c.detailCacheMu.Unlock()
		return nil, false
	}
	copied := entry.item
	return &copied, true
}

func (c *Client) putCachedDetail(doubanID string, item *model.DoubanItem) {
	if item == nil {
		return
	}
	now := time.Now()
	c.detailCacheMu.Lock()
	defer c.detailCacheMu.Unlock()
	if c.detailCache == nil {
		c.detailCache = make(map[string]cachedDetail)
	}
	if _, exists := c.detailCache[doubanID]; !exists && len(c.detailCache) >= detailCacheMaxEntries {
		for k, v := range c.detailCache {
			if now.After(v.expiresAt) {
				delete(c.detailCache, k)
			}
		}
		if len(c.detailCache) >= detailCacheMaxEntries {
			evictCount := detailCacheEvictBatch
			if evictCount < 1 {
				evictCount = 1
			}
			if overflow := len(c.detailCache) - detailCacheMaxEntries + 1; overflow > evictCount {
				evictCount = overflow
			}
			evictOldestDetails(c.detailCache, evictCount)
		}
	}
	c.detailCache[doubanID] = cachedDetail{
		item:      *item,
		expiresAt: now.Add(detailCacheTTL),
	}
}

type detailEvictEntry struct {
	key       string
	expiresAt time.Time
}

// evictOldestDetails deletes the `count` entries with the earliest expiresAt in a single map pass
// using a bounded max-heap of size `count`.
func evictOldestDetails(cache map[string]cachedDetail, count int) {
	if count <= 0 || len(cache) == 0 {
		return
	}
	if count >= len(cache) {
		clear(cache)
		return
	}
	heap := make([]detailEvictEntry, 0, count)
	siftDown := func(i int) {
		n := len(heap)
		for {
			left := 2*i + 1
			if left >= n {
				break
			}
			largest := left
			if right := left + 1; right < n && heap[right].expiresAt.After(heap[left].expiresAt) {
				largest = right
			}
			if !heap[largest].expiresAt.After(heap[i].expiresAt) {
				break
			}
			heap[i], heap[largest] = heap[largest], heap[i]
			i = largest
		}
	}

	for k, v := range cache {
		if len(heap) < count {
			heap = append(heap, detailEvictEntry{key: k, expiresAt: v.expiresAt})
			if len(heap) == count {
				for i := count/2 - 1; i >= 0; i-- {
					siftDown(i)
				}
			}
			continue
		}
		if v.expiresAt.Before(heap[0].expiresAt) {
			heap[0] = detailEvictEntry{key: k, expiresAt: v.expiresAt}
			siftDown(0)
		}
	}
	for _, e := range heap {
		delete(cache, e.key)
	}
}

func (c *Client) frodoCredentials(cfg *config.DoubanConfig) (apiKey, apiSecret, referer string) {
	c.mu.RLock()
	apiKey = c.frodoAPIKey
	apiSecret = c.frodoAPISecret
	referer = c.frodoReferer
	c.mu.RUnlock()
	if cfg != nil {
		if apiKey == "" {
			apiKey = strings.TrimSpace(cfg.FrodoAPIKey)
		}
		if apiSecret == "" {
			apiSecret = strings.TrimSpace(cfg.FrodoAPISecret)
		}
		if referer == "" {
			referer = strings.TrimSpace(cfg.FrodoReferer)
		}
	}
	return apiKey, apiSecret, referer
}

func shouldSkipFrodoTVRetry(ctx context.Context, err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, errFrodoUnconfigured) {
		return true
	}
	if (ctx != nil && ctx.Err() != nil) ||
		errors.Is(err, context.Canceled) ||
		errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var httpErr *frodoHTTPError
	if errors.As(err, &httpErr) {
		return httpErr.StatusCode == http.StatusForbidden || httpErr.StatusCode == http.StatusTooManyRequests
	}
	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		return true
	}
	var netErr net.Error
	return errors.As(err, &netErr)
}

// GetDetail fetches rich metadata for a Douban subject ID.
// It queries the Douban Frodo API (/api/v2/movie/{id}, then /api/v2/tv/{id})
// and falls back to parsing {webBase}/subject/{id}/ HTML if Frodo fails.
// Successful lookups are cached in memory (TTL 2h) and returned as independent copies.
func (c *Client) GetDetail(ctx context.Context, doubanID string) (*model.DoubanItem, error) {
	doubanID = strings.TrimSpace(doubanID)
	if doubanID == "" {
		return nil, errors.New("doubanID is empty")
	}

	if cached, ok := c.getCachedDetail(doubanID); ok {
		return cached, nil
	}
	if c.isDetailNegCached(doubanID) {
		return nil, fmt.Errorf("douban detail %s recently failed (negative cached)", doubanID)
	}
	if c.reqSem != nil {
		if ctx == nil {
			ctx = context.Background()
		}
		select {
		case c.reqSem <- struct{}{}:
			defer func() { <-c.reqSem }()
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}

	// 1. Try Frodo API movie endpoint; short-circuit tv retry on cancellation, network, 403, or 429.
	item, frodoErr := c.fetchFrodoDetail(ctx, "movie", doubanID)
	if frodoErr == nil && item != nil {
		c.putCachedDetail(doubanID, item)
		return item, nil
	}
	if (ctx != nil && ctx.Err() != nil) || errors.Is(frodoErr, context.Canceled) || errors.Is(frodoErr, context.DeadlineExceeded) {
		return nil, fmt.Errorf("douban detail %s failed: %w", doubanID, frodoErr)
	}
	if !shouldSkipFrodoTVRetry(ctx, frodoErr) {
		tvItem, tvErr := c.fetchFrodoDetail(ctx, "tv", doubanID)
		if tvErr == nil && tvItem != nil {
			c.putCachedDetail(doubanID, tvItem)
			return tvItem, nil
		}
		frodoErr = tvErr
		if (ctx != nil && ctx.Err() != nil) || errors.Is(frodoErr, context.Canceled) || errors.Is(frodoErr, context.DeadlineExceeded) {
			return nil, fmt.Errorf("douban detail %s failed: %w", doubanID, frodoErr)
		}
	}

	// 2. Fallback to Douban Web HTML detail page
	webItem, webErr := c.fetchWebDetail(ctx, doubanID)
	if webErr == nil && webItem != nil {
		c.putCachedDetail(doubanID, webItem)
		return webItem, nil
	}

	if ctx == nil || ctx.Err() == nil {
		c.setDetailNegCache(doubanID, 10*time.Minute)
	}
	return nil, fmt.Errorf("douban detail %s failed (frodo: %v; web: %v)", doubanID, frodoErr, webErr)
}

func (c *Client) isDetailNegCached(doubanID string) bool {
	c.detailCacheMu.RLock()
	exp, ok := c.detailNegExp[doubanID]
	c.detailCacheMu.RUnlock()
	if !ok {
		return false
	}
	if time.Now().After(exp) {
		c.detailCacheMu.Lock()
		delete(c.detailNegExp, doubanID)
		c.detailCacheMu.Unlock()
		return false
	}
	return true
}

func (c *Client) setDetailNegCache(doubanID string, ttl time.Duration) {
	c.detailCacheMu.Lock()
	defer c.detailCacheMu.Unlock()
	if c.detailNegExp == nil {
		c.detailNegExp = make(map[string]time.Time)
	}
	if len(c.detailNegExp) > 1024 {
		now := time.Now()
		for k, exp := range c.detailNegExp {
			if now.After(exp) {
				delete(c.detailNegExp, k)
			}
		}
	}
	c.detailNegExp[doubanID] = time.Now().Add(ttl)
}

func (c *Client) fetchFrodoDetail(ctx context.Context, kind, doubanID string) (*model.DoubanItem, error) {
	path := fmt.Sprintf("/api/v2/%s/%s", kind, url.PathEscape(doubanID))
	body, err := c.doFrodoGet(ctx, path, nil)
	if err != nil {
		return nil, err
	}

	normalized := normalizeFrodoJSON(body)
	var resp frodoDetailResp
	if err := json.Unmarshal(normalized, &resp); err != nil {
		return nil, fmt.Errorf("decode frodo %s detail: %w", kind, err)
	}

	if resp.LocalizedMessage != "" || resp.Code != 0 {
		msg := resp.LocalizedMessage
		if msg == "" {
			msg = resp.Msg
		}
		return nil, fmt.Errorf("frodo error (%d): %s", resp.Code, msg)
	}
	title := strings.TrimSpace(resp.Title)
	if title == "" || title == "未知电影" || title == "未知电视剧" {
		return nil, errors.New("frodo returned empty or unknown title")
	}

	id := strings.TrimSpace(resp.ID)
	if id == "" {
		id = doubanID
	}

	isTV := kind == "tv" ||
		strings.EqualFold(resp.Type, "tv") ||
		strings.EqualFold(resp.Subtype, "tv") ||
		resp.IsTV ||
		resp.EpisodesCount > 1 ||
		resp.SeasonsCount > 0 ||
		resp.SeasonNumber > 0

	// Override isTV if movie endpoint explicitly returned type == "movie" with no episodes
	if strings.EqualFold(resp.Type, "movie") && !resp.IsTV && resp.EpisodesCount <= 1 && resp.SeasonsCount == 0 {
		isTV = false
	}

	mediaType := classifyMediaType(isTV, resp.EpisodesCount, resp.Genres)

	cleanTitle := title
	season := 0
	if mediaType == model.MediaTypeTV || mediaType == model.MediaTypeAnime {
		parsedTitle, parsedSeason := ParseTitleSeason(title)
		if parsedTitle != "" {
			cleanTitle = parsedTitle
		}
		season = parsedSeason
		if season == 0 && resp.SeasonNumber > 0 {
			season = resp.SeasonNumber
		}
		if season == 0 {
			season = 1
		}
	}

	year := strings.TrimSpace(resp.Year)
	if len(year) > 4 {
		year = year[:4]
	}
	if year == "" && resp.CardSubtitle != "" {
		if ym := reYear4.FindStringSubmatch(resp.CardSubtitle); len(ym) >= 2 {
			year = ym[1]
		}
	}

	poster := firstNonEmpty(resp.CoverURL, resp.Cover.URL, resp.Pic.Large, resp.Pic.Normal)
	poster = normalizePosterURL(poster)

	summary := strings.TrimSpace(resp.Intro)
	if summary == "" {
		summary = strings.TrimSpace(resp.CardSubtitle)
	}

	imdbID := firstNonEmpty(strings.TrimSpace(resp.IMDbID), strings.TrimSpace(resp.IMDb))

	return &model.DoubanItem{
		DoubanID:      id,
		Title:         cleanTitle,
		OriginalTitle: strings.TrimSpace(resp.OriginalTitle),
		Year:          year,
		MediaType:     mediaType,
		Season:        season,
		EpisodesCount: resp.EpisodesCount,
		Rating:        resp.Rating.Value,
		PosterURL:     poster,
		Summary:       summary,
		IMDbID:        imdbID,
	}, nil
}

var (
	reDetailTitle    = regexp.MustCompile(`(?is)<span[^>]*\bproperty=["']v:itemreviewed["'][^>]*>(.*?)</span>`)
	reDetailYear     = regexp.MustCompile(`(?is)<span[^>]*\bclass=["'][^"']*\byear\b[^"']*["'][^>]*>\s*\(?(\d{4})\)?\s*</span>`)
	reDetailSummary  = regexp.MustCompile(`(?is)<span[^>]*\bproperty=["']v:summary["'][^>]*>(.*?)</span>`)
	reDetailMainPic  = regexp.MustCompile(`(?is)<div[^>]*\bid=["']mainpic["'][^>]*>[\s\S]*?<img[^>]*\bsrc=["']([^"']+)["']`)
	reDetailRating   = regexp.MustCompile(`(?is)<strong[^>]*\bproperty=["']v:average["'][^>]*>\s*([\d.]+)\s*</strong>`)
	reDetailGenre    = regexp.MustCompile(`(?is)<span[^>]*\bproperty=["']v:genre["'][^>]*>(.*?)</span>`)
	reDetailIMDb     = regexp.MustCompile(`(?is)IMDb\s*[:：]?\s*</span>\s*(tt\d+)`)
	reDetailIMDbAny  = regexp.MustCompile(`\b(tt\d{6,10})\b`)
	reDetailSeason   = regexp.MustCompile(`(?is)季数\s*[:：]?\s*</span>\s*(\d+)`)
	reDetailSeasonOp = regexp.MustCompile(`(?is)<select[^>]*\bid=["']season["'][^>]*>[\s\S]*?<option[^>]*\bselected[^>]*>\s*(\d+)\s*</option>`)
	reDetailEpisodes = regexp.MustCompile(`(?is)集数\s*[:：]?\s*</span>\s*(\d+)`)
	reDetailEpLen    = regexp.MustCompile(`单集片长`)
	reDetailInfoDiv  = regexp.MustCompile(`(?is)<div[^>]*\bid=["']info["'][^>]*>([\s\S]*?)</div>`)
)

func (c *Client) fetchWebDetail(ctx context.Context, doubanID string) (*model.DoubanItem, error) {
	webBase, _, _ := c.bases()
	endpoint := fmt.Sprintf("%s/subject/%s/", webBase, url.PathEscape(doubanID))

	body, err := c.doWebGet(ctx, endpoint, true)
	if err != nil {
		return nil, err
	}
	return parseWebDetailHTML(doubanID, string(body))
}

func parseWebDetailHTML(doubanID, pageHTML string) (*model.DoubanItem, error) {
	tm := reDetailTitle.FindStringSubmatch(pageHTML)
	if len(tm) < 2 {
		return nil, errors.New("web detail missing v:itemreviewed title")
	}
	rawTitle := cleanHTMLText(tm[1])
	if rawTitle == "" {
		return nil, errors.New("web detail empty title")
	}

	year := ""
	if ym := reDetailYear.FindStringSubmatch(pageHTML); len(ym) >= 2 {
		year = ym[1]
	}

	summary := ""
	if sm := reDetailSummary.FindStringSubmatch(pageHTML); len(sm) >= 2 {
		summary = cleanHTMLText(sm[1])
	}

	poster := ""
	if pm := reDetailMainPic.FindStringSubmatch(pageHTML); len(pm) >= 2 {
		poster = normalizePosterURL(pm[1])
	}

	var rating float64
	if rm := reDetailRating.FindStringSubmatch(pageHTML); len(rm) >= 2 {
		rating, _ = strconv.ParseFloat(rm[1], 64)
	}

	var genres []string
	for _, gm := range reDetailGenre.FindAllStringSubmatch(pageHTML, -1) {
		if len(gm) >= 2 {
			g := cleanHTMLText(gm[1])
			if g != "" {
				genres = append(genres, g)
			}
		}
	}

	infoSection := pageHTML
	hasInfoDiv := false
	if infoDiv := reDetailInfoDiv.FindStringSubmatch(pageHTML); len(infoDiv) >= 2 {
		infoSection = infoDiv[1]
		hasInfoDiv = true
	}

	episodes := 0
	if em := reDetailEpisodes.FindStringSubmatch(infoSection); len(em) >= 2 {
		episodes, _ = strconv.Atoi(em[1])
	}

	season := 0
	if sm := reDetailSeason.FindStringSubmatch(infoSection); len(sm) >= 2 {
		season, _ = strconv.Atoi(sm[1])
	} else if sm := reDetailSeasonOp.FindStringSubmatch(infoSection); len(sm) >= 2 {
		season, _ = strconv.Atoi(sm[1])
	}

	imdbID := ""
	if im := reDetailIMDb.FindStringSubmatch(infoSection); len(im) >= 2 {
		imdbID = im[1]
	} else if hasInfoDiv {
		if anyIMDb := reDetailIMDbAny.FindStringSubmatch(infoSection); len(anyIMDb) >= 2 {
			imdbID = anyIMDb[1]
		}
	}

	isTV := episodes > 0 || season > 0 || reDetailEpLen.MatchString(infoSection)
	mediaType := classifyMediaType(isTV, episodes, genres)

	// Split bilingual web title like "奥本海默 Oppenheimer" cleanly before season cleanup.
	title, origTitle := splitDoubanWebTitle(rawTitle)

	if mediaType == model.MediaTypeTV || mediaType == model.MediaTypeAnime {
		parsedTitle, parsedSeason := ParseTitleSeason(title)
		if parsedTitle != "" {
			title = parsedTitle
		}
		if season == 0 {
			season = parsedSeason
		}
		if season == 0 && origTitle != "" {
			if _, origSeason := ParseTitleSeason(origTitle); origSeason > 0 {
				season = origSeason
			}
		}
		if season == 0 {
			season = 1
		}
	} else {
		season = 0
	}

	return &model.DoubanItem{
		DoubanID:      doubanID,
		Title:         title,
		OriginalTitle: origTitle,
		Year:          year,
		MediaType:     mediaType,
		Season:        season,
		EpisodesCount: episodes,
		Rating:        rating,
		PosterURL:     poster,
		Summary:       summary,
		IMDbID:        imdbID,
	}, nil
}

// splitDoubanWebTitle splits "中文名 Original English Title" into Chinese title + original title
// while preserving season markers like "庆余年 第二季" or "黑袍纠察队 Season 4".
func splitDoubanWebTitle(raw string) (title, original string) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return "", ""
	}
	parts := strings.Fields(raw)
	if len(parts) < 2 || !containsHan(parts[0]) {
		return raw, ""
	}

	// Keep consecutive CJK/season tokens in primary title, treat trailing purely non-Han tokens as original title.
	splitIdx := -1
	for i := 1; i < len(parts); i++ {
		tok := parts[i]
		if containsHan(tok) {
			continue
		}
		// Keep explicit season markers with primary title
		if isSeasonToken(tok) {
			continue
		}
		// Check whether remaining tokens are all non-Han
		allNonHan := true
		for j := i; j < len(parts); j++ {
			if containsHan(parts[j]) {
				allNonHan = false
				break
			}
		}
		if allNonHan {
			splitIdx = i
			break
		}
	}

	if splitIdx > 0 {
		candidateOrig := strings.Join(parts[splitIdx:], " ")
		// Don't treat a single trailing digit or Roman numeral season marker as original title
		if !isSeasonToken(candidateOrig) && !isNumericOrRoman(candidateOrig) {
			return strings.Join(parts[:splitIdx], " "), candidateOrig
		}
	}
	return raw, ""
}

func isSeasonToken(s string) bool {
	lower := strings.ToLower(strings.TrimSpace(s))
	if lower == "season" {
		return true
	}
	if reEnglishSeason.MatchString(" " + s) {
		return true
	}
	if reShortSeason.MatchString(" " + s) {
		return true
	}
	return false
}

func isNumericOrRoman(s string) bool {
	s = strings.TrimSpace(s)
	if s == "" {
		return false
	}
	if _, err := strconv.Atoi(s); err == nil {
		return true
	}
	if _, ok := asciiRomanValues[s]; ok {
		return true
	}
	runes := []rune(s)
	if len(runes) == 1 {
		if _, ok := unicodeRomanValues[runes[0]]; ok {
			return true
		}
	}
	return false
}

func containsHan(s string) bool {
	for _, r := range s {
		if unicode.Is(unicode.Han, r) {
			return true
		}
	}
	return false
}

// --- Search (Frodo API + Web Suggest fallback) ---

type frodoSearchTarget struct {
	ID           string   `json:"id"`
	Title        string   `json:"title"`
	Year         string   `json:"year"`
	Type         string   `json:"type"`
	CoverURL     string   `json:"cover_url"`
	CardSubtitle string   `json:"card_subtitle"`
	Genres       []string `json:"genres"`
	Rating       struct {
		Value float64 `json:"value"`
	} `json:"rating"`
	Pic struct {
		Large  string `json:"large"`
		Normal string `json:"normal"`
	} `json:"pic"`
}

type frodoSearchItem struct {
	TypeName   string            `json:"type_name"`
	TargetType string            `json:"target_type"`
	TargetID   string            `json:"target_id"`
	Target     frodoSearchTarget `json:"target"`
	// Flat fallback fields
	ID           string `json:"id"`
	Title        string `json:"title"`
	Year         string `json:"year"`
	Type         string `json:"type"`
	CoverURL     string `json:"cover_url"`
	CardSubtitle string `json:"card_subtitle"`
}

type frodoSearchResp struct {
	Items    []frodoSearchItem `json:"items"`
	Subjects struct {
		Items []frodoSearchItem `json:"items"`
	} `json:"subjects"`
	LocalizedMessage string `json:"localized_message"`
	Code             int    `json:"code"`
}

type webSuggestItem struct {
	ID       string `json:"id"`
	Title    string `json:"title"`
	SubTitle string `json:"sub_title"`
	Year     string `json:"year"`
	Type     string `json:"type"`
	Img      string `json:"img"`
	Episode  string `json:"episode"`
}

// Search searches Douban via Frodo API `/api/v2/search/weixin?q=...` (with web suggest fallback)
// and returns normalized DoubanItem results.
func (c *Client) Search(ctx context.Context, keyword string) ([]model.DoubanItem, error) {
	keyword = strings.TrimSpace(keyword)
	if keyword == "" {
		return nil, nil
	}

	params := url.Values{}
	params.Set("q", keyword)
	params.Set("start", "0")
	params.Set("count", "20")

	body, frodoErr := c.doFrodoGet(ctx, "/api/v2/search/weixin", params)
	if frodoErr == nil {
		items, parseErr := parseFrodoSearch(body)
		if parseErr == nil && len(items) > 0 {
			return items, nil
		}
		if parseErr != nil {
			frodoErr = parseErr
		}
	}

	// Fallback: web subject_suggest endpoint (also used when Frodo returns HTTP 200 with 0 items)
	webBase, _, _ := c.bases()
	suggestURL := fmt.Sprintf("%s/j/subject_suggest?q=%s", webBase, url.QueryEscape(keyword))
	suggestBody, webErr := c.doWebGet(ctx, suggestURL, true)
	if webErr == nil {
		items, parseErr := parseWebSuggest(suggestBody)
		if parseErr == nil {
			return items, nil
		}
		webErr = parseErr
	}

	if frodoErr == nil {
		return nil, nil
	}

	return nil, fmt.Errorf("douban search %q failed (frodo: %v; fallback: %v)", keyword, frodoErr, webErr)
}

func parseFrodoSearch(body []byte) ([]model.DoubanItem, error) {
	normalized := normalizeFrodoJSON(body)
	var resp frodoSearchResp
	if err := json.Unmarshal(normalized, &resp); err != nil {
		return nil, fmt.Errorf("decode frodo search: %w", err)
	}
	if resp.LocalizedMessage != "" || resp.Code != 0 {
		return nil, fmt.Errorf("frodo search error (%d): %s", resp.Code, resp.LocalizedMessage)
	}

	rawItems := resp.Items
	if len(rawItems) == 0 {
		rawItems = resp.Subjects.Items
	}

	var results []model.DoubanItem
	seen := make(map[string]struct{}, len(rawItems))
	for _, it := range rawItems {
		target := it.Target
		id := firstNonEmpty(target.ID, it.TargetID, it.ID)
		title := firstNonEmpty(target.Title, it.Title)
		if id == "" || title == "" {
			continue
		}
		if _, dup := seen[id]; dup {
			continue
		}

		// Filter to movie / tv items only
		typeHint := strings.ToLower(firstNonEmpty(it.TargetType, target.Type, it.Type, it.TypeName))
		isTV := false
		switch typeHint {
		case "movie", "电影":
			isTV = false
		case "tv", "电视剧", "剧集", "综艺", "动漫", "动画":
			isTV = true
		case "":
			isTV = false
		default:
			// Skip book, music, user, group, etc.
			continue
		}

		subtitle := firstNonEmpty(target.CardSubtitle, it.CardSubtitle)
		genres := append([]string(nil), target.Genres...)
		if strings.Contains(subtitle, "动画") {
			genres = append(genres, "动画")
		}
		mediaType := classifyMediaType(isTV, 0, genres)

		cleanTitle := strings.TrimSpace(title)
		season := 0
		if mediaType == model.MediaTypeTV || mediaType == model.MediaTypeAnime {
			pt, ps := ParseTitleSeason(cleanTitle)
			if pt != "" {
				cleanTitle = pt
			}
			season = ps
			if season == 0 {
				season = 1
			}
		}

		year := strings.TrimSpace(firstNonEmpty(target.Year, it.Year))
		if year == "" && subtitle != "" {
			if ym := reYear4.FindStringSubmatch(subtitle); len(ym) >= 2 {
				year = ym[1]
			}
		}
		if len(year) > 4 {
			year = year[:4]
		}

		poster := firstNonEmpty(target.CoverURL, target.Pic.Large, target.Pic.Normal, it.CoverURL)
		poster = normalizePosterURL(poster)

		seen[id] = struct{}{}
		results = append(results, model.DoubanItem{
			DoubanID:  id,
			Title:     cleanTitle,
			Year:      year,
			MediaType: mediaType,
			Season:    season,
			Rating:    target.Rating.Value,
			PosterURL: poster,
			Summary:   strings.TrimSpace(subtitle),
		})
	}
	return results, nil
}

func parseWebSuggest(body []byte) ([]model.DoubanItem, error) {
	var raw []webSuggestItem
	if err := json.Unmarshal(body, &raw); err != nil {
		return nil, fmt.Errorf("decode web suggest: %w", err)
	}
	var results []model.DoubanItem
	for _, it := range raw {
		if it.ID == "" || it.Title == "" {
			continue
		}
		epCount, _ := strconv.Atoi(strings.TrimSpace(it.Episode))
		isTV := strings.EqualFold(it.Type, "tv") || epCount > 0
		if it.Type != "" && !strings.EqualFold(it.Type, "movie") && !strings.EqualFold(it.Type, "tv") {
			continue
		}
		mediaType := model.MediaTypeMovie
		title := strings.TrimSpace(it.Title)
		season := 0
		if isTV {
			mediaType = model.MediaTypeTV
			pt, ps := ParseTitleSeason(title)
			if pt != "" {
				title = pt
			}
			season = ps
			if season == 0 {
				season = 1
			}
		}
		results = append(results, model.DoubanItem{
			DoubanID:      strings.TrimSpace(it.ID),
			Title:         title,
			OriginalTitle: strings.TrimSpace(it.SubTitle),
			Year:          strings.TrimSpace(it.Year),
			MediaType:     mediaType,
			Season:        season,
			EpisodesCount: epCount,
			PosterURL:     normalizePosterURL(it.Img),
		})
	}
	return results, nil
}

// --- HTTP helpers ---

func (c *Client) doFrodoGet(ctx context.Context, urlPath string, extra url.Values) ([]byte, error) {
	cfg := c.getConfig()
	apiKey, apiSecret, referer := c.frodoCredentials(cfg)
	if apiKey == "" || apiSecret == "" {
		return nil, errFrodoUnconfigured
	}
	_, _, frodoBase := c.bases()
	ts := time.Now().Format("20060102")
	sig := signFrodo("GET", urlPath, ts, apiSecret)

	q := url.Values{}
	for k, vals := range extra {
		for _, v := range vals {
			q.Add(k, v)
		}
	}
	q.Set("apiKey", apiKey)
	q.Set("os_rom", "android")
	q.Set("_ts", ts)
	q.Set("_sig", sig)

	reqURL := frodoBase + urlPath + "?" + q.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, reqURL, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", frodoUserAgent)
	if referer != "" {
		req.Header.Set("Referer", referer)
	}
	req.Header.Set("Accept", "application/json")

	resp, err := c.getHTTPClientForProxy(strings.TrimSpace(cfg.Proxy)).Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, &frodoHTTPError{StatusCode: resp.StatusCode, URLPath: urlPath}
	}
	return body, nil
}

func (c *Client) doWebGet(ctx context.Context, reqURL string, withCookie bool) ([]byte, error) {
	cfg := c.getConfig()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, reqURL, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", webUserAgent)
	req.Header.Set("Referer", "https://movie.douban.com/")
	req.Header.Set("Accept-Language", "zh-CN,zh;q=0.9,en;q=0.8")
	if withCookie {
		if cookie := strings.TrimSpace(cfg.Cookie); cookie != "" {
			req.Header.Set("Cookie", cookie)
		}
	}

	resp, err := c.getHTTPClientForProxy(strings.TrimSpace(cfg.Proxy)).Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("douban web HTTP %d for %s", resp.StatusCode, reqURL)
	}
	return body, nil
}

func signFrodo(method, urlPath, ts, apiSecret string) string {
	escapedPath := strings.ReplaceAll(url.QueryEscape(urlPath), "+", "%20")
	raw := strings.Join([]string{strings.ToUpper(method), escapedPath, ts}, "&")
	mac := hmac.New(sha1.New, []byte(apiSecret))
	_, _ = mac.Write([]byte(raw))
	return base64.StdEncoding.EncodeToString(mac.Sum(nil))
}

func classifyMediaType(isTV bool, episodesCount int, genres []string) model.MediaType {
	hasAnime := false
	for _, g := range genres {
		if strings.TrimSpace(g) == "动画" {
			hasAnime = true
			break
		}
	}
	if hasAnime && (episodesCount > 1 || isTV) {
		return model.MediaTypeAnime
	}
	if isTV || episodesCount > 1 {
		return model.MediaTypeTV
	}
	return model.MediaTypeMovie
}

var (
	reQnmob         = regexp.MustCompile(`qnmob\d+`)
	reDoubanSignImg = regexp.MustCompile(`img\d+-sign\.doubanio\.com`)
	qnmobBytes      = []byte("qnmob")
	img1Bytes       = []byte("img1")
)

func normalizeFrodoJSON(body []byte) []byte {
	if !bytes.Contains(body, qnmobBytes) {
		return body
	}
	return reQnmob.ReplaceAll(body, img1Bytes)
}

func normalizePosterURL(u string) string {
	u = strings.TrimSpace(u)
	if u == "" {
		return ""
	}
	if idx := strings.IndexByte(u, '?'); idx >= 0 {
		u = u[:idx]
	}
	if strings.Contains(u, "qnmob") {
		u = reQnmob.ReplaceAllString(u, "img1")
	}
	if strings.Contains(u, "-sign.doubanio.com") {
		u = reDoubanSignImg.ReplaceAllString(u, "img1.doubanio.com")
	}
	u = strings.ReplaceAll(u, "s_ratio_poster", "m_ratio_poster")
	u = strings.ReplaceAll(u, "/view/photo/large/", "/view/photo/m_ratio_poster/")
	return u
}

func cleanHTMLText(s string) string {
	s = reHTMLTags.ReplaceAllString(s, " ")
	s = html.UnescapeString(s)
	return strings.Join(strings.Fields(s), " ")
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}

package subscribe

import (
	"fmt"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"unicode"

	"velabox/internal/config"
	"velabox/internal/model"
)

const bytesPerGB = 1024 * 1024 * 1024

// TorrentSEInfo describes parsed season/episode coverage extracted from a torrent title and subtitle.
type TorrentSEInfo struct {
	Seasons      []int
	Episodes     []int
	IsSeasonPack bool
}

var (
	// Multi-season pack: S01-S03, S1~S3, S01-03
	reMultiSeason = regexp.MustCompile(`(?i)(?:^|[\s._\-\[\(（【])S0*(\d{1,2})\s*[\-~～至]\s*S?0*(\d{1,2})(?:$|[\s._\-\]\)）】])`)
	// Season + Episode range: S02E01-E12, S02E01-12, S02.E01-E08, S02EP01-EP10
	reSeasonEpRange = regexp.MustCompile(`(?i)(?:^|[\s._\-\[\(（【])S0*(\d{1,2})[\s._\-]*EP?0*(\d{1,4})\s*[\-~～至]\s*(?:EP?)?0*(\d{1,4})(?:$|[\s._\-\]\)）】])`)
	// Season + single episode: S02E05, S2E5, S02.E05, S02EP05, S01E05v2
	reSeasonSingleEp = regexp.MustCompile(`(?i)(?:^|[\s._\-\[\(（【])S0*(\d{1,2})[\s._\-]*EP?0*(\d{1,4})(?:v\d)?(?:$|[\s._\-\]\)）】])`)
	// Standalone season: S02, Season 2, 第1-3季, 第二季, 第2季
	reStandaloneS     = regexp.MustCompile(`(?i)(?:^|[\s._\-\[\(（【])S0*(\d{1,2})(?:$|[\s._\-\]\)）】])`)
	reWordSeason      = regexp.MustCompile(`(?i)(?:^|[\s._\-\[\(（【])Season[\s._\-]*0*(\d{1,2})(?:$|[\s._\-\]\)）】])`)
	reCNMultiSeason = regexp.MustCompile(`第\s*([一二两三四五六七八九十\d]+)\s*[\-~～至]\s*第?\s*([一二两三四五六七八九十\d]+)\s*季`)
	reCNSeason      = regexp.MustCompile(`第\s*([零一二两三四五六七八九十百\d]+)\s*季`)
	reFullPackASCII = regexp.MustCompile(`(?i)\b(?:complete|full[\s._\-]*season)\b`)
	reFullPackCN    = regexp.MustCompile(`全\s*\d+\s*[集话話]|全集|全季|合集`)
	reCNTotalEp     = regexp.MustCompile(`全\s*\d+\s*[集话話]`)

	cnDigits = map[rune]int{
		'零': 0, '一': 1, '二': 2, '两': 2, '三': 3, '四': 4,
		'五': 5, '六': 6, '七': 7, '八': 8, '九': 9,
	}

	// Episode ranges & single episodes without Sxx prefix
	reEpRange        = regexp.MustCompile(`(?i)(?:^|[\s._\-\[\(（【])EP?0*(\d{1,4})\s*[\-~～至]\s*(?:EP?)?0*(\d{1,4})(?:$|[\s._\-\]\)）】])`)
	reCNEpRange      = regexp.MustCompile(`第\s*0*(\d{1,4})\s*[\-~～至]\s*第?\s*0*(\d{1,4})\s*[集话話]`)
	reBracketEpRange = regexp.MustCompile(`\[\s*0*(\d{1,3})\s*[\-~]\s*0*(\d{1,3})\s*\]`)
	reSingleEP       = regexp.MustCompile(`(?i)(?:^|[\s._\-\[\(（【])EP?0*(\d{1,4})(?:v\d)?(?:$|[\s._\-\]\)）】])`)
	reCNSingleEp     = regexp.MustCompile(`第\s*0*(\d{1,4})\s*[集话話]`)
	reBracketEp      = regexp.MustCompile(`\[\s*0*(\d{1,3})(?:v\d)?\s*\]`)

	// Resolution / quality / year helpers
	reRes4K      = regexp.MustCompile(`(?i)(?:^|[^a-z0-9])(2160p|4k|uhd)(?:$|[^a-z0-9])`)
	reRes1080    = regexp.MustCompile(`(?i)(?:^|[^a-z0-9])(1080p|1080i)(?:$|[^a-z0-9])`)
	reRes720     = regexp.MustCompile(`(?i)(?:^|[^a-z0-9])720p(?:$|[^a-z0-9])`)
	reRes480     = regexp.MustCompile(`(?i)(?:^|[^a-z0-9])480p(?:$|[^a-z0-9])`)
	reQualRemux  = regexp.MustCompile(`(?i)(?:^|[^a-z0-9])remux(?:$|[^a-z0-9])`)
	reQualBluRay = regexp.MustCompile(`(?i)(?:^|[^a-z0-9])(blu[\s.\-_]?ray|bdrip|bdmv)(?:$|[^a-z0-9])`)
	reQualWeb    = regexp.MustCompile(`(?i)(?:^|[^a-z0-9])(web[\s.\-_]?dl|webrip|web)(?:$|[^a-z0-9])`)
	reQualHDTV   = regexp.MustCompile(`(?i)(?:^|[^a-z0-9])hdtv(?:$|[^a-z0-9])`)
	reQualDVD    = regexp.MustCompile(`(?i)(?:^|[^a-z0-9])(dvdrip|dvd)(?:$|[^a-z0-9])`)
	reReleaseYr  = regexp.MustCompile(`(?:^|[^0-9])(19\d{2}|20\d{2})(?:$|[^0-9])`)

	reStripKeywordTail = regexp.MustCompile(`(?i)(?:[\s._\-]+(?:S\d{1,2}|Season[\s._\-]*\d{1,2}|第[一二两三四五六七八九十\d]+季|(?:19|20)\d{2}))+$`)
	reSpecialMarker    = regexp.MustCompile(`(?i)(?:^|[\s._\-\[\(（【])(?:SP\d*|OVA\d*|OAD\d*|Specials?)(?:$|[\s._\-\]\)）】])|特别篇|番外篇?|剧场版|电影版`)
)

// ParseTorrentSeasonEpisodes extracts season numbers, episode numbers, and full-season pack status
// from a torrent's title and small description.
func ParseTorrentSeasonEpisodes(title, smallDescr string) TorrentSEInfo {
	combined := strings.TrimSpace(title + " " + smallDescr)
	if combined == "" {
		return TorrentSEInfo{}
	}

	var seasonSet map[int]struct{}
	var epSet map[int]struct{}
	addSeason := func(s int) {
		if seasonSet == nil {
			seasonSet = make(map[int]struct{}, 2)
		}
		seasonSet[s] = struct{}{}
	}
	addEp := func(e int) {
		if epSet == nil {
			epSet = make(map[int]struct{}, 4)
		}
		epSet[e] = struct{}{}
	}

	hasHan := containsHan(combined)
	isPack := reFullPackASCII.MatchString(combined)
	if !isPack && hasHan {
		isPack = reFullPackCN.MatchString(combined)
	}

	// Strip "全36集" so "36" is never mistaken for a single episode number.
	cleaned := combined
	if hasHan && strings.ContainsRune(combined, '全') && reCNTotalEp.MatchString(combined) {
		cleaned = reCNTotalEp.ReplaceAllString(combined, " ")
	}
	hasDi := hasHan && strings.ContainsRune(cleaned, '第')

	// 2. Multi-season packs: S01-S03 / 第1-3季
	for _, m := range reMultiSeason.FindAllStringSubmatch(cleaned, -1) {
		s1, _ := strconv.Atoi(m[1])
		s2, _ := strconv.Atoi(m[2])
		if s1 > 0 && s2 >= s1 && s2-s1 <= 30 {
			for s := s1; s <= s2; s++ {
				addSeason(s)
			}
			isPack = true
		}
	}
	if hasDi {
		for _, m := range reCNMultiSeason.FindAllStringSubmatch(cleaned, -1) {
			s1 := parseCNOrInt(m[1])
			s2 := parseCNOrInt(m[2])
			if s1 > 0 && s2 >= s1 && s2-s1 <= 30 {
				for s := s1; s <= s2; s++ {
					addSeason(s)
				}
				isPack = true
			}
		}
	}

	// 3. Season + Episode range: S02E01-E12
	seRangeMatches := reSeasonEpRange.FindAllStringSubmatch(cleaned, -1)
	for _, m := range seRangeMatches {
		sn, _ := strconv.Atoi(m[1])
		e1, _ := strconv.Atoi(m[2])
		e2, _ := strconv.Atoi(m[3])
		if sn > 0 && sn <= 99 {
			addSeason(sn)
		}
		if e1 > 0 && e2 >= e1 && e2-e1 <= 500 {
			for e := e1; e <= e2; e++ {
				addEp(e)
			}
		}
	}

	// 4. Season + Single Episode: S02E05
	seSingleMatches := reSeasonSingleEp.FindAllStringSubmatch(cleaned, -1)
	for _, m := range seSingleMatches {
		sn, _ := strconv.Atoi(m[1])
		ep, _ := strconv.Atoi(m[2])
		if sn > 0 && sn <= 99 {
			addSeason(sn)
		}
		if ep > 0 && ep <= 2000 {
			addEp(ep)
		}
	}

	// 5. Standalone season markers: S02, Season 2, 第二季, 第2季
	for _, m := range reStandaloneS.FindAllStringSubmatch(cleaned, -1) {
		if sn, err := strconv.Atoi(m[1]); err == nil && sn > 0 && sn <= 99 {
			addSeason(sn)
		}
	}
	for _, m := range reWordSeason.FindAllStringSubmatch(cleaned, -1) {
		if sn, err := strconv.Atoi(m[1]); err == nil && sn > 0 && sn <= 99 {
			addSeason(sn)
		}
	}
	if hasDi {
		for _, m := range reCNSeason.FindAllStringSubmatch(cleaned, -1) {
			if sn := parseCNOrInt(m[1]); sn > 0 && sn <= 99 {
				addSeason(sn)
			}
		}
	}

	// Remove SxxExx ranges from text only when actually matched before running standalone episode patterns.
	noSE := cleaned
	if len(seRangeMatches) > 0 {
		noSE = reSeasonEpRange.ReplaceAllString(noSE, " ")
	}
	if len(seSingleMatches) > 0 {
		noSE = reSeasonSingleEp.ReplaceAllString(noSE, " ")
	}

	// 6. Episode ranges without season prefix: E01-E12, 第01-12集, [01-12]
	epRangeMatches := reEpRange.FindAllStringSubmatch(noSE, -1)
	for _, m := range epRangeMatches {
		e1, _ := strconv.Atoi(m[1])
		e2, _ := strconv.Atoi(m[2])
		if e1 > 0 && e2 >= e1 && e2-e1 <= 500 {
			for e := e1; e <= e2; e++ {
				addEp(e)
			}
		}
	}
	var cnEpRangeMatches [][]string
	if hasDi {
		cnEpRangeMatches = reCNEpRange.FindAllStringSubmatch(noSE, -1)
		for _, m := range cnEpRangeMatches {
			e1, _ := strconv.Atoi(m[1])
			e2, _ := strconv.Atoi(m[2])
			if e1 > 0 && e2 >= e1 && e2-e1 <= 500 {
				for e := e1; e <= e2; e++ {
					addEp(e)
				}
			}
		}
	}
	if strings.IndexByte(noSE, '[') >= 0 {
		for _, m := range reBracketEpRange.FindAllStringSubmatch(noSE, -1) {
			e1, _ := strconv.Atoi(m[1])
			e2, _ := strconv.Atoi(m[2])
			if e1 > 0 && e2 > e1 && e2-e1 <= 300 && e2 <= 999 {
				for e := e1; e <= e2; e++ {
					addEp(e)
				}
			}
		}
	}

	// 7. Single episode without season prefix (only strip matched episode ranges when present)
	noRange := noSE
	if len(epRangeMatches) > 0 {
		noRange = reEpRange.ReplaceAllString(noRange, " ")
	}
	if len(cnEpRangeMatches) > 0 {
		noRange = reCNEpRange.ReplaceAllString(noRange, " ")
	}
	for _, m := range reSingleEP.FindAllStringSubmatch(noRange, -1) {
		if ep, err := strconv.Atoi(m[1]); err == nil && ep > 0 && ep <= 2000 {
			addEp(ep)
		}
	}
	if hasDi {
		for _, m := range reCNSingleEp.FindAllStringSubmatch(noRange, -1) {
			if ep, err := strconv.Atoi(m[1]); err == nil && ep > 0 && ep <= 2000 {
				addEp(ep)
			}
		}
	}
	if len(epSet) == 0 && !isPack && strings.IndexByte(noRange, '[') >= 0 {
		for _, m := range reBracketEp.FindAllStringSubmatch(noRange, -1) {
			ep, _ := strconv.Atoi(m[1])
			if ep > 0 && ep <= 500 && ep != 264 && ep != 265 && ep != 480 {
				addEp(ep)
			}
		}
	}

	seasons := sortedKeys(seasonSet)
	episodes := sortedKeys(epSet)

	// A torrent specifying a season without any episode numbers is a season pack.
	if len(seasons) > 0 && len(episodes) == 0 {
		isPack = true
	}

	return TorrentSEInfo{
		Seasons:      seasons,
		Episodes:     episodes,
		IsSeasonPack: isPack,
	}
}

type compiledNeedle struct {
	norm    string
	compact string
	padded  string
	words   []string
	isCJK   bool
}

type matchedCandidate struct {
	torrent   model.MTeamTorrent
	se        TorrentSEInfo
	freeScore int
}

type compiledSubMatcher struct {
	sub        model.Subscription
	isSeries   bool
	subIMDb    string
	needles    []compiledNeedle
	hasSubYear bool
	subYear    int
	missingSet map[int]struct{}

	resolutionKind  string
	resolutionLower string
	qualityKind     string
	qualityLower    string

	minSizeGB      float64
	maxSizeGB      float64
	minSeeders     int
	hasTeamsFilter bool
	teamsLower     []string
	includeRe      *regexp.Regexp
	excludeRe      *regexp.Regexp
	wantsSpecial   bool
	preferFree     bool
	orderMode      string
}

func newCompiledSubMatcher(sub model.Subscription, defaultFilter config.FilterRule, orderBy string) *compiledSubMatcher {
	subHintText := strings.TrimSpace(sub.Title + " " + sub.OriginalTitle + " " + sub.SearchKeyword)
	m := &compiledSubMatcher{
		sub:            sub,
		isSeries:       sub.MediaType == model.MediaTypeTV || sub.MediaType == model.MediaTypeAnime,
		subIMDb:        strings.ToLower(strings.TrimSpace(sub.IMDbID)),
		needles:        buildCompiledNeedles(sub),
		minSizeGB:      defaultFilter.MinSizeGB,
		maxSizeGB:      defaultFilter.MaxSizeGB,
		minSeeders:     defaultFilter.MinSeeders,
		hasTeamsFilter: len(defaultFilter.Teams) > 0,
		wantsSpecial:   reSpecialMarker.MatchString(subHintText),
		preferFree:     sub.PreferFree || defaultFilter.PreferFree,
	}

	if sub.MediaType == model.MediaTypeMovie && strings.TrimSpace(sub.Year) != "" {
		if y, err := strconv.Atoi(strings.TrimSpace(sub.Year)); err == nil && y >= 1900 {
			m.hasSubYear = true
			m.subYear = y
		}
	}

	if len(sub.MissingEpisodes) > 0 {
		m.missingSet = make(map[int]struct{}, len(sub.MissingEpisodes))
		for _, ep := range sub.MissingEpisodes {
			if ep > 0 {
				m.missingSet[ep] = struct{}{}
			}
		}
	}

	if res := firstNonEmptyStr(sub.Resolution, defaultFilter.Resolution); res != "" {
		norm := strings.ToLower(res)
		switch norm {
		case "4k", "2160p", "uhd":
			m.resolutionKind = "4k"
		case "1080p", "1080":
			m.resolutionKind = "1080p"
		case "720p", "720":
			m.resolutionKind = "720p"
		case "480p", "480":
			m.resolutionKind = "480p"
		default:
			m.resolutionKind = "custom"
			m.resolutionLower = norm
		}
	}

	if qual := firstNonEmptyStr(sub.Quality, defaultFilter.Quality); qual != "" {
		switch strings.ToUpper(qual) {
		case "REMUX":
			m.qualityKind = "REMUX"
		case "BLURAY", "BLU-RAY", "BD", "BDRIP":
			m.qualityKind = "BLURAY"
		case "WEB", "WEB-DL", "WEBDL", "WEBRIP":
			m.qualityKind = "WEB"
		case "HDTV":
			m.qualityKind = "HDTV"
		case "DVD", "DVDRIP":
			m.qualityKind = "DVD"
		default:
			m.qualityKind = "custom"
			m.qualityLower = strings.ToLower(qual)
		}
	}

	if len(defaultFilter.Teams) > 0 {
		m.teamsLower = make([]string, 0, len(defaultFilter.Teams))
		for _, team := range defaultFilter.Teams {
			if t := strings.ToLower(strings.TrimSpace(team)); t != "" {
				m.teamsLower = append(m.teamsLower, t)
			}
		}
	}

	if includePattern := firstNonEmptyStr(sub.IncludeRegex, defaultFilter.Include); includePattern != "" {
		if re, err := regexp.Compile(includePattern); err == nil {
			m.includeRe = re
		}
	}
	if excludePattern := firstNonEmptyStr(sub.ExcludeRegex, defaultFilter.Exclude); excludePattern != "" {
		if re, err := regexp.Compile(excludePattern); err == nil {
			m.excludeRe = re
		}
	}

	mode := strings.ToLower(strings.TrimSpace(orderBy))
	if mode == "" {
		mode = "seeder"
	}
	m.orderMode = mode
	return m
}

func (m *compiledSubMatcher) filterBatch(candidates []model.MTeamTorrent) []matchedCandidate {
	if len(candidates) == 0 {
		return nil
	}
	var out []matchedCandidate
	for _, cand := range candidates {
		if mc, ok := m.matchCandidate(cand); ok {
			out = append(out, mc)
		}
	}
	return out
}

func (m *compiledSubMatcher) matchCandidate(cand model.MTeamTorrent) (matchedCandidate, bool) {
	mc, reasons := m.evaluateCandidate(cand)
	return mc, len(reasons) == 0
}

// evaluateCandidate runs all subscription filters against cand, always populating parsed
// season/episode metadata and returning human-readable Chinese reject reasons when unmatched.
func (m *compiledSubMatcher) evaluateCandidate(cand model.MTeamTorrent) (matchedCandidate, []string) {
	var reasons []string
	var se TorrentSEInfo
	if m.isSeries {
		se = ParseTorrentSeasonEpisodes(cand.Title, cand.SmallDescr)
	}
	mc := matchedCandidate{
		torrent:   cand,
		se:        se,
		freeScore: freeScore(cand),
	}

	if m.minSeeders > 0 && cand.Seeders < m.minSeeders {
		reasons = append(reasons, fmt.Sprintf("做种数不足（%d < %d）", cand.Seeders, m.minSeeders))
	}
	if m.minSizeGB > 0 || m.maxSizeGB > 0 {
		sizeGB := float64(cand.Size) / bytesPerGB
		if m.minSizeGB > 0 && sizeGB < m.minSizeGB {
			reasons = append(reasons, fmt.Sprintf("体积过小（%.2fGB < %.2fGB）", sizeGB, m.minSizeGB))
		}
		if m.maxSizeGB > 0 && sizeGB > m.maxSizeGB {
			reasons = append(reasons, fmt.Sprintf("体积过大（%.2fGB > %.2fGB）", sizeGB, m.maxSizeGB))
		}
	}

	combined := strings.TrimSpace(cand.Title + " " + cand.SmallDescr)

	// 1. Identity match (IMDb / Title / OriginalTitle / SearchKeyword + movie year check)
	if !m.matchesIdentity(cand, combined) {
		reasons = append(reasons, "片名、IMDb 或年份与订阅不匹配")
	}

	// 1.5. Reject specials / spin-offs (SP/OVA/特别篇/番外/剧场版) unless subscription explicitly asks for them.
	if m.isSeries && !m.wantsSpecial && reSpecialMarker.MatchString(combined) {
		reasons = append(reasons, "特别篇 / SP / OVA / 剧场版与正片订阅不符")
	}

	// 2. Resolution, Quality, Teams, and Include/Exclude regexes
	var combinedLower string
	getCombinedLower := func() string {
		if combinedLower == "" && combined != "" {
			combinedLower = strings.ToLower(combined)
		}
		return combinedLower
	}

	if m.resolutionKind != "" && !m.matchesResolution(combined, getCombinedLower) {
		reasons = append(reasons, fmt.Sprintf("分辨率不满足（要求 %s）", m.resolutionKind))
	}
	if m.qualityKind != "" && !m.matchesQuality(combined, getCombinedLower) {
		reasons = append(reasons, fmt.Sprintf("画质来源不满足（要求 %s）", m.qualityKind))
	}
	if m.hasTeamsFilter && !m.matchesTeams(getCombinedLower) {
		reasons = append(reasons, "制作组不在允许列表中")
	}
	if m.includeRe != nil && !m.includeRe.MatchString(combined) {
		reasons = append(reasons, "未命中包含正则")
	}
	if m.excludeRe != nil && m.excludeRe.MatchString(combined) {
		reasons = append(reasons, "被排除正则过滤")
	}

	// 3. TV / Anime season & episode match
	if m.isSeries {
		if reason := seriesSeasonEpisodeRejectReason(m.sub, se, m.missingSet); reason != "" {
			reasons = append(reasons, reason)
		}
	}

	return mc, reasons
}

func (m *compiledSubMatcher) matchesIdentity(cand model.MTeamTorrent, combined string) bool {
	imdbMatched := false
	if m.subIMDb != "" {
		if candIMDb := strings.ToLower(strings.TrimSpace(cand.IMDbID)); candIMDb != "" {
			if m.subIMDb != candIMDb {
				return false
			}
			imdbMatched = true
		}
	}

	if !imdbMatched && len(m.needles) > 0 {
		normCombined := normalizeMatchText(combined)
		var compactCombined, paddedHaystack string
		titleMatched := false
		for i := range m.needles {
			n := &m.needles[i]
			if n.isCJK {
				if compactCombined == "" && normCombined != "" {
					compactCombined = strings.ReplaceAll(normCombined, " ", "")
				}
				if strings.Contains(compactCombined, n.compact) {
					titleMatched = true
					break
				}
				continue
			}
			if paddedHaystack == "" {
				paddedHaystack = " " + normCombined + " "
			}
			if strings.Contains(paddedHaystack, n.padded) {
				titleMatched = true
				break
			}
			if len(n.words) > 1 {
				allWords := true
				for _, pw := range n.words {
					if !strings.Contains(paddedHaystack, pw) {
						allWords = false
						break
					}
				}
				if allWords {
					titleMatched = true
					break
				}
			}
		}
		if !titleMatched {
			return false
		}
	}

	// Year sanity check for movies when IMDb didn't explicitly confirm identity
	if m.hasSubYear && !imdbMatched {
		yearMatches := reReleaseYr.FindAllStringSubmatch(combined, -1)
		if len(yearMatches) > 0 {
			withinTolerance := false
			for _, ym := range yearMatches {
				if y, yErr := strconv.Atoi(ym[1]); yErr == nil {
					diff := y - m.subYear
					if diff >= -1 && diff <= 1 {
						withinTolerance = true
						break
					}
				}
			}
			if !withinTolerance {
				return false
			}
		}
	}

	return true
}

func (m *compiledSubMatcher) matchesResolution(text string, getLower func() string) bool {
	switch m.resolutionKind {
	case "4k":
		return reRes4K.MatchString(text)
	case "1080p":
		return reRes1080.MatchString(text)
	case "720p":
		return reRes720.MatchString(text)
	case "480p":
		return reRes480.MatchString(text)
	default:
		return strings.Contains(getLower(), m.resolutionLower)
	}
}

func (m *compiledSubMatcher) matchesQuality(text string, getLower func() string) bool {
	switch m.qualityKind {
	case "REMUX":
		return reQualRemux.MatchString(text)
	case "BLURAY":
		return reQualBluRay.MatchString(text)
	case "WEB":
		return reQualWeb.MatchString(text)
	case "HDTV":
		return reQualHDTV.MatchString(text)
	case "DVD":
		return reQualDVD.MatchString(text)
	default:
		return strings.Contains(getLower(), m.qualityLower)
	}
}

func (m *compiledSubMatcher) matchesTeams(getLower func() string) bool {
	if len(m.teamsLower) == 0 {
		return false
	}
	lower := getLower()
	for _, team := range m.teamsLower {
		if strings.Contains(lower, team) {
			return true
		}
	}
	return false
}

func (m *compiledSubMatcher) sortMatches(matched []matchedCandidate) {
	if len(matched) <= 1 {
		return
	}
	mode := m.orderMode
	preferFree := m.preferFree
	sort.SliceStable(matched, func(i, j int) bool {
		a, b := matched[i].torrent, matched[j].torrent
		fa, fb := matched[i].freeScore, matched[j].freeScore

		switch mode {
		case "free":
			if fa != fb {
				return fa > fb
			}
			if a.Seeders != b.Seeders {
				return a.Seeders > b.Seeders
			}
			if a.Size != b.Size {
				return a.Size > b.Size
			}
		case "size":
			if preferFree && fa != fb {
				return fa > fb
			}
			if a.Size != b.Size {
				return a.Size > b.Size
			}
			if a.Seeders != b.Seeders {
				return a.Seeders > b.Seeders
			}
		default: // "seeder"
			if preferFree && fa != fb {
				return fa > fb
			}
			if a.Seeders != b.Seeders {
				return a.Seeders > b.Seeders
			}
			if a.Size != b.Size {
				return a.Size > b.Size
			}
		}
		// Deterministic tie-breaker
		if a.ID != b.ID {
			return a.ID < b.ID
		}
		return a.Title < b.Title
	})
}

// MatchAndRankTorrents filters candidates against subscription identity, season/missing episodes,
// resolution, quality, size, seeders, teams, include/exclude regex, and ranks them deterministically
// by orderBy ("free" / "seeder" / "size") and prefer-free scoring.
func MatchAndRankTorrents(sub model.Subscription, defaultFilter config.FilterRule, orderBy string, candidates []model.MTeamTorrent) []model.MTeamTorrent {
	if len(candidates) == 0 {
		return nil
	}
	matcher := newCompiledSubMatcher(sub, defaultFilter, orderBy)
	matched := matcher.filterBatch(candidates)
	if len(matched) == 0 {
		return nil
	}
	matcher.sortMatches(matched)
	out := make([]model.MTeamTorrent, len(matched))
	for i := range matched {
		out[i] = matched[i].torrent
	}
	return out
}

func buildCompiledNeedles(sub model.Subscription) []compiledNeedle {
	var raw [4]string
	nRaw := 0
	if s := strings.TrimSpace(sub.Title); s != "" {
		raw[nRaw] = s
		nRaw++
	}
	if s := strings.TrimSpace(sub.OriginalTitle); s != "" {
		raw[nRaw] = s
		nRaw++
	}
	if s := strings.TrimSpace(sub.SearchKeyword); s != "" {
		raw[nRaw] = s
		nRaw++
		stripped := strings.TrimSpace(reStripKeywordTail.ReplaceAllString(s, ""))
		if stripped != "" && stripped != s {
			raw[nRaw] = stripped
			nRaw++
		}
	}
	if nRaw == 0 {
		return nil
	}
	seen := make(map[string]struct{}, nRaw)
	out := make([]compiledNeedle, 0, nRaw)
	for _, r := range raw[:nRaw] {
		norm := normalizeMatchText(r)
		if norm == "" {
			continue
		}
		if _, dup := seen[norm]; dup {
			continue
		}
		seen[norm] = struct{}{}
		cn := compiledNeedle{
			norm:  norm,
			isCJK: hasCJK(norm),
		}
		if cn.isCJK {
			cn.compact = strings.ReplaceAll(norm, " ", "")
		} else {
			cn.padded = " " + norm + " "
			if fields := strings.Fields(norm); len(fields) > 1 {
				cn.words = make([]string, len(fields))
				for i, w := range fields {
					cn.words[i] = " " + w + " "
				}
			}
		}
		out = append(out, cn)
	}
	return out
}

func normalizeMatchText(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	lastSpace := true
	for _, r := range strings.ToLower(s) {
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			b.WriteRune(r)
			lastSpace = false
		} else {
			if !lastSpace {
				b.WriteByte(' ')
				lastSpace = true
			}
		}
	}
	return strings.TrimSpace(b.String())
}

func hasCJK(s string) bool {
	for _, r := range s {
		if unicode.Is(unicode.Han, r) || unicode.Is(unicode.Hiragana, r) || unicode.Is(unicode.Katakana, r) || unicode.Is(unicode.Hangul, r) {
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

func matchesSeriesSeasonEpisodes(sub model.Subscription, se TorrentSEInfo, missingSet map[int]struct{}) bool {
	return seriesSeasonEpisodeRejectReason(sub, se, missingSet) == ""
}

func seriesSeasonEpisodeRejectReason(sub model.Subscription, se TorrentSEInfo, missingSet map[int]struct{}) string {
	// Reject non-episodic torrents (e.g. movies sharing a TV/anime title) that have
	// no season, episode, or season-pack indicator at all.
	if len(se.Seasons) == 0 && len(se.Episodes) == 0 && !se.IsSeasonPack {
		return "无季/集标识（疑似电影或非剧集种子）"
	}

	targetSeason := sub.Season

	// 1. Season check
	if targetSeason > 0 {
		if len(se.Seasons) > 0 {
			if !containsInt(se.Seasons, targetSeason) {
				parts := make([]string, len(se.Seasons))
				for i, sn := range se.Seasons {
					parts[i] = fmt.Sprintf("S%02d", sn)
				}
				return fmt.Sprintf("季数不符（种子为 %s，订阅为 S%02d）", strings.Join(parts, "/"), targetSeason)
			}
		} else if targetSeason > 1 {
			// For Season 2+, reject torrents that do not specify the season at all
			return fmt.Sprintf("未标注季数（当前订阅 S%02d）", targetSeason)
		}
	}

	// 2. Episode coverage check when specific missing episodes are tracked
	if len(missingSet) > 0 {
		if len(se.Episodes) > 0 {
			coversAny := false
			for _, ep := range se.Episodes {
				if _, need := missingSet[ep]; need {
					coversAny = true
					break
				}
			}
			if !coversAny {
				return "未覆盖当前缺失集数"
			}
		} else if !se.IsSeasonPack {
			return "无法确定覆盖集数"
		}
	}

	return ""
}

func freeScore(t model.MTeamTorrent) int {
	disc := strings.ToUpper(strings.TrimSpace(t.Discount))
	if t.DoubleFree || disc == "_2X_FREE" || disc == "2XFREE" {
		return 3
	}
	if t.Free || disc == "FREE" {
		return 2
	}
	if strings.Contains(disc, "50") || (t.DownloadVolumeFactor > 0 && t.DownloadVolumeFactor <= 0.5) {
		return 1
	}
	return 0
}

func parseCNOrInt(token string) int {
	token = strings.TrimSpace(token)
	if n, err := strconv.Atoi(token); err == nil {
		return n
	}
	total, cur := 0, 0
	for _, r := range token {
		switch r {
		case '十':
			if cur == 0 {
				cur = 1
			}
			total += cur * 10
			cur = 0
		case '百':
			if cur == 0 {
				cur = 1
			}
			total += cur * 100
			cur = 0
		default:
			d, ok := cnDigits[r]
			if !ok {
				return 0
			}
			cur = cur*10 + d
		}
	}
	return total + cur
}

func sortedKeys(m map[int]struct{}) []int {
	if len(m) == 0 {
		return nil
	}
	out := make([]int, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Ints(out)
	return out
}

func containsInt(slice []int, target int) bool {
	for _, v := range slice {
		if v == target {
			return true
		}
	}
	return false
}

func firstNonEmptyStr(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v)
		}
	}
	return ""
}

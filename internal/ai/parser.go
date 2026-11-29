package ai

import (
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"unicode"

	"velabox/internal/model"
)

var (
	nonVideoExts = map[string]bool{
		".txt": true, ".nfo": true, ".jpg": true, ".jpeg": true, ".png": true,
		".webp": true, ".gif": true, ".bmp": true, ".svg": true,
		".srt": true, ".ass": true, ".ssa": true, ".vtt": true, ".sub": true,
		".idx": true, ".sup": true, ".mka": true, ".flac": true, ".mp3": true,
		".aac": true, ".wav": true, ".ogg": true, ".opus": true,
		".zip": true, ".rar": true, ".7z": true, ".tar": true, ".gz": true,
		".pdf": true, ".doc": true, ".docx": true, ".xls": true, ".xlsx": true,
		".ppt": true, ".pptx": true, ".torrent": true, ".json": true, ".xml": true,
		".yaml": true, ".yml": true, ".db": true, ".partial": true, ".tmp": true,
		".url": true, ".lnk": true, ".exe": true, ".sh": true, ".py": true,
	}

	nonMediaASCIIKeywords = []string{
		"sample", "samples", "trailer", "trailers", "ncop", "nced",
		"creditless", "featurette", "featurettes", "extras", "bonus",
	}

	nonMediaCJKKeywords = []string{
		"花絮", "预告", "预告片", "特典", "宣传片", "样片",
	}

	nonMediaDirKeywords = []string{
		"教育", "教学", "课程", "课件", "习题", "音频",
		"sample", "samples", "extras", "featurettes", "trailers", "bonus", "花絮", "特典",
	}

	genericStems = map[string]bool{
		"movie": true, "video": true, "film": true, "media": true,
		"untitled": true, "test": true, "clip": true, "rec": true,
	}

	genericParentDirs = map[string]bool{
		"downloads": true, "download": true, "unknown": true, "movies": true,
		"movie": true, "tv": true, "tvshows": true, "anime": true, "media": true,
		"complete": true, "completed": true, "finished": true, "incoming": true,
		"brush": true, "pt": true, "video": true, "videos": true, "temp": true, "tmp": true,
	}

	reResolution = regexp.MustCompile(`(?i)(?:^|[\s._\-\[\(])(2160p|4k|uhd|1080p|1080i|720p|576p|480p)(?:$|[\s._\-\]\)])`)
	reEdition    = regexp.MustCompile(`(?i)(?:^|[\s._\-\[\(])(remux|blu-?ray|bdrip|bdmv|web-?dl|web-?rip|hdtv(?:rip)?|dvdrip|hdrip)(?:$|[\s._\-\]\)])`)

	reSxxExx         = regexp.MustCompile(`(?i)(?:^|[\s._\-\[\(])S(\d{1,2})[\s._-]*EP?(\d{1,4})(?:\s*[-~]\s*(?:EP?)?(\d{1,4}))?(?:[vV]\d)?(?:$|[\s._\-\]\)])`)
	reNxNN           = regexp.MustCompile(`(?i)(?:^|[\s._\-\[\(])(\d{1,2})x(\d{2,4})(?:$|[\s._\-\]\)])`)
	reSeasonWord     = regexp.MustCompile(`(?i)(?:^|[\s._\-\[\(])Season[\s._-]*(\d{1,2})(?:$|[\s._\-\]\)])`)
	reSeasonShort    = regexp.MustCompile(`(?i)(?:^|[\s._\-\[\(])S(\d{1,2})(?:$|[\s._\-\]\)])`)
	reCNSeason       = regexp.MustCompile(`第([一二三四五六七八九十百零\d]+)[季部]`)
	reCNEpisode      = regexp.MustCompile(`第([一二三四五六七八九十百零\d]+)[集话話]`)
	reEPWord         = regexp.MustCompile(`(?i)(?:^|[\s._\-\[\(])(?:EP|Episode)[\s._-]*(\d{1,4})(?:\s*[-~]\s*(?:EP)?(\d{1,4}))?(?:[vV]\d)?(?:$|[\s._\-\]\)])`)
	reEShort         = regexp.MustCompile(`(?i)(?:^|[\s._\-\[\(])E(\d{2,4})(?:\s*[-~]\s*E?(\d{2,4}))?(?:[vV]\d)?(?:$|[\s._\-\]\)])`)
	reBracketEp      = regexp.MustCompile(`[\[【](\d{1,4})(?:[vV]\d)?(?:\s*(?:END|FIN|完))?[\]】]`)
	reDashEp         = regexp.MustCompile(`\s-\s(\d{1,4})(?:[vV]\d)?(?:\s|\[|\(|【|$)`)
	rePureDigits     = regexp.MustCompile(`^\d{1,4}$`)
	reGenericUnit    = regexp.MustCompile(`(?i)^unit[\s._-]*\d+`)
	reParenYear      = regexp.MustCompile(`[\(\[（【]((?:19|20)\d{2})[\)\]）】]`)
	reFourDigitYear  = regexp.MustCompile(`(?:19|20)\d{2}`)
	reLeadingTag     = regexp.MustCompile(`^(?:\[[^\]]+\]|【[^】]+】)[\s._-]*`)
	reTechCutoff     = regexp.MustCompile(`(?i)(?:^|[\s._\-\[\(])(S\d{1,2}EP?\d{1,4}|S\d{1,2}(?:[\s._\-\]\)]|$)|Season[\s._-]*\d{1,2}|EP?\d{2,4}|Episode[\s._-]*\d+|2160p|1080[pi]|720p|576p|480p|4K|UHD|REMUX|Blu-?Ray|BDRip|BDMV|WEB-?DL|WEB-?Rip|HDTV|DVDRip|HDRip|x264|x265|H\.?264|H\.?265|HEVC|AVC|AV1|AAC|FLAC|DDP|DTS|Atmos|TrueHD|HDR\d*|DoVi|DV|10bit|8bit|60fps|CHS|CHT|BIG5|GB|Sub|Repack|PROPER)(?:$|[\s._\-\]\)])`)
	reMultiSpace     = regexp.MustCompile(`\s+`)
	reBadPathChars   = regexp.MustCompile(`[\\/*?"<>|\r\n\t\x00]+`)
	reNonMediaTokens = regexp.MustCompile(`(?i)(?:^|[\s._\-\[\(\/\\])(sample|samples|trailer|trailers|ncop\d*|nced\d*|creditless|featurette|featurettes|extras|bonus|pv\d*|cm\d*)(?:$|[\s._\-\]\)\/\\])`)
	reAnimeHint      = regexp.MustCompile(`(?i)(?:^|[\s._\-\[\(])(anime|ova|oad|sp\d*|国漫|动漫|番剧|动画)(?:$|[\s._\-\]\)])|第[一二三四五六七八九十百零\d]+[话話]`)

	chineseDigits = map[rune]int{
		'零': 0, '一': 1, '二': 2, '两': 2, '三': 3, '四': 4,
		'五': 5, '六': 6, '七': 7, '八': 8, '九': 9,
	}
)

// parseDetails holds ParseFilename output plus flags about what came explicitly from the filename.
type parseDetails struct {
	result          model.AIAnalysisResult
	explicitSeason  bool
	explicitEpisode bool
}

// NormalizeTitle strips punctuation/whitespace and lowercases letters/digits for resilient title matching.
func NormalizeTitle(s string) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return ""
	}
	allASCII := true
	alreadyNorm := true
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 0x80 {
			allASCII = false
			alreadyNorm = false
			break
		}
		if !((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9')) {
			alreadyNorm = false
		}
	}
	if alreadyNorm {
		return s
	}

	var b strings.Builder
	b.Grow(len(s))
	if allASCII {
		for i := 0; i < len(s); i++ {
			c := s[i]
			switch {
			case (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9'):
				b.WriteByte(c)
			case c >= 'A' && c <= 'Z':
				b.WriteByte(c + ('a' - 'A'))
			}
		}
		return b.String()
	}

	for _, r := range s {
		// Full-width ASCII variants -> half-width ASCII
		if r >= 0xFF01 && r <= 0xFF5E {
			r -= 0xFEE0
		}
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			b.WriteRune(unicode.ToLower(r))
		}
	}
	return b.String()
}

// SanitizeFilename cleans a media title or filename segment for safe cross-platform filesystem use.
func SanitizeFilename(s string) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return ""
	}
	// Replace colons with " - " to preserve readability (e.g. "Re：从零" -> "Re - 从零").
	s = strings.ReplaceAll(s, "：", " - ")
	s = strings.ReplaceAll(s, ":", " - ")
	s = reBadPathChars.ReplaceAllString(s, " ")
	s = reMultiSpace.ReplaceAllString(s, " ")
	// Normalize accidental repeated dashes created around colons.
	for strings.Contains(s, " - - ") {
		s = strings.ReplaceAll(s, " - - ", " - ")
	}
	// Trim leading/trailing dots, spaces, and dangling separator hyphens (e.g. from "持械入宋：").
	for {
		prev := s
		s = strings.Trim(s, " .")
		s = strings.TrimPrefix(s, "- ")
		s = strings.TrimSuffix(s, " -")
		if s == "-" {
			s = ""
		}
		if s == prev {
			break
		}
	}
	if s == "." || s == ".." {
		return ""
	}
	return s
}

// ParseFilename runs local heuristic media recognition on a filename and immediate parent directory name.
func ParseFilename(filename, parentDir string) model.AIAnalysisResult {
	return parseFilenameDetailed(filename, parentDir).result
}

func parseFilenameDetailed(filename, parentDir string) parseDetails {
	cleanFile := baseNameOnly(filename)
	cleanParent := baseNameOnly(parentDir)

	if cleanFile == "" {
		return parseDetails{
			result: model.AIAnalysisResult{
				IsMedia: false,
				Reason:  "empty filename",
			},
		}
	}

	ext := strings.ToLower(filepath.Ext(cleanFile))
	if ext != "" && nonVideoExts[ext] {
		return parseDetails{
			result: model.AIAnalysisResult{
				IsMedia: false,
				Reason:  "non-video file extension: " + ext,
			},
		}
	}

	// Reject non-media educational/course or extras directories.
	if isNonMediaDir(cleanParent) {
		return parseDetails{
			result: model.AIAnalysisResult{
				IsMedia: false,
				Reason:  "non-media directory: " + cleanParent,
			},
		}
	}

	stem := strings.TrimSuffix(cleanFile, filepath.Ext(cleanFile))
	if isSampleOrTrailer(stem) {
		return parseDetails{
			result: model.AIAnalysisResult{
				IsMedia: false,
				Reason:  "sample, trailer, or extra file",
			},
		}
	}

	if reGenericUnit.MatchString(stem) {
		return parseDetails{
			result: model.AIAnalysisResult{
				IsMedia: false,
				Reason:  "generic course/unit filename",
			},
		}
	}

	res := model.AIAnalysisResult{
		IsMedia:    true,
		Resolution: extractResolution(stem),
		Edition:    extractEdition(stem),
	}
	if res.Resolution == "" {
		res.Resolution = extractResolution(cleanParent)
	}
	if res.Edition == "" {
		res.Edition = extractEdition(cleanParent)
	}

	// Extract Season / Episode from filename first.
	season, ep, endEp := extractSeasonEpisode(stem)
	explicitSeason := season > 0
	explicitEpisode := ep > 0

	// Check parentDir for missing season (or if filename is pure episode digits like "05.mkv").
	if !explicitSeason && cleanParent != "" {
		if parentSeason, _, _ := extractSeasonEpisode(cleanParent); parentSeason > 0 {
			season = parentSeason
		}
	}
	if !explicitEpisode && rePureDigits.MatchString(strings.TrimSpace(stem)) && cleanParent != "" && !isGenericParent(cleanParent) {
		if n, err := strconv.Atoi(strings.TrimSpace(stem)); err == nil && n > 0 && n < 2000 {
			// Avoid misinterpreting a 4-digit year as an episode number.
			if n < 1900 {
				ep = n
				explicitEpisode = true
			}
		}
	}
	if ep > 0 && season == 0 {
		season = 1
	}

	res.Season = season
	res.Episode = ep
	res.EndEpisode = endEp

	// Extract release year (filename first, then parentDir).
	year := extractYear(stem)
	if year == "" {
		year = extractYear(cleanParent)
	}
	res.Year = year

	// Check anime signals before stripping fansub tags.
	hasFansubPrefix := reLeadingTag.MatchString(stem)
	isAnime := reAnimeHint.MatchString(stem) || reAnimeHint.MatchString(cleanParent) ||
		(hasFansubPrefix && (ep > 0 || season > 0))

	// Extract title from filename stem; fallback to parentDir if needed.
	title, engTitle := extractTitleFromText(stem)
	titleFromParent := false
	titleWeak := isWeakOrGenericTitle(title)
	if titleWeak && cleanParent != "" && !isGenericParent(cleanParent) && !isSeasonOnlyDir(cleanParent) {
		pTitle, pEng := extractTitleFromText(cleanParent)
		if !isWeakOrGenericTitle(pTitle) {
			title = pTitle
			engTitle = pEng
			titleFromParent = true
			titleWeak = false
		}
	}

	if titleWeak {
		return parseDetails{
			result: model.AIAnalysisResult{
				IsMedia: false,
				Reason:  "generic or unidentifiable filename",
			},
		}
	}

	res.Title = title
	res.EnglishTitle = engTitle

	switch {
	case isAnime && (season > 0 || ep > 0):
		res.MediaType = model.MediaTypeAnime
	case season > 0 || ep > 0:
		res.MediaType = model.MediaTypeTV
	case isAnime:
		res.MediaType = model.MediaTypeMovie
		res.SecondaryCategory = "动画电影"
	default:
		res.MediaType = model.MediaTypeMovie
	}

	// Confidence heuristic.
	switch {
	case !titleFromParent && res.Title != "" && (res.Year != "" || (res.Season > 0 && res.Episode > 0)):
		res.Confidence = 0.82
		res.Reason = "local heuristic parse"
	case res.Title != "" && (res.Year != "" || res.Episode > 0):
		res.Confidence = 0.68
		res.Reason = "local heuristic parse (with parent directory context)"
	default:
		res.Confidence = 0.45
		res.Reason = "local heuristic parse (missing year/episode metadata)"
	}

	return parseDetails{
		result:          res,
		explicitSeason:  explicitSeason,
		explicitEpisode: explicitEpisode,
	}
}

func baseNameOnly(p string) string {
	p = strings.TrimSpace(p)
	if p == "" {
		return ""
	}
	p = strings.ReplaceAll(p, "\\", "/")
	p = strings.TrimRight(p, "/")
	if idx := strings.LastIndex(p, "/"); idx >= 0 {
		p = p[idx+1:]
	}
	return strings.TrimSpace(p)
}

func isNonMediaDir(dir string) bool {
	if dir == "" {
		return false
	}
	lower := strings.ToLower(strings.TrimSpace(dir))
	for _, kw := range nonMediaDirKeywords {
		if lower == kw || strings.Contains(lower, kw) {
			return true
		}
	}
	return false
}

func isSampleOrTrailer(stem string) bool {
	if stem == "" {
		return false
	}
	if reNonMediaTokens.MatchString(stem) {
		return true
	}
	lower := strings.ToLower(stem)
	for _, kw := range nonMediaCJKKeywords {
		if strings.Contains(lower, kw) {
			return true
		}
	}
	for _, kw := range nonMediaASCIIKeywords {
		if lower == kw {
			return true
		}
	}
	return false
}

func isGenericParent(dir string) bool {
	return genericParentDirs[strings.ToLower(strings.TrimSpace(dir))]
}

func isSeasonOnlyDir(dir string) bool {
	d := strings.TrimSpace(dir)
	if d == "" {
		return false
	}
	stripped := reSeasonWord.ReplaceAllString(d, "")
	stripped = reSeasonShort.ReplaceAllString(stripped, "")
	stripped = reCNSeason.ReplaceAllString(stripped, "")
	return strings.TrimSpace(stripped) == ""
}

func isWeakOrGenericTitle(t string) bool {
	t = strings.TrimSpace(t)
	if t == "" {
		return true
	}
	norm := NormalizeTitle(t)
	if norm == "" {
		return true
	}
	if genericStems[norm] {
		return true
	}
	if rePureDigits.MatchString(norm) && (len(norm) <= 3 || strings.HasPrefix(norm, "0")) {
		return true
	}
	if isPureEpisodeOrSeasonToken(t) {
		return true
	}
	// Single ASCII letter without CJK is too generic (e.g., "a.mp4").
	if len([]rune(norm)) == 1 && !hasCJK(norm) {
		return true
	}
	return false
}

func isPureEpisodeOrSeasonToken(s string) bool {
	stripped := strings.TrimSpace(s)
	if stripped == "" {
		return false
	}
	for {
		prev := stripped
		stripped = reSxxExx.ReplaceAllString(stripped, " ")
		stripped = reNxNN.ReplaceAllString(stripped, " ")
		stripped = reCNSeason.ReplaceAllString(stripped, " ")
		stripped = reCNEpisode.ReplaceAllString(stripped, " ")
		stripped = reEPWord.ReplaceAllString(stripped, " ")
		stripped = reEShort.ReplaceAllString(stripped, " ")
		stripped = reSeasonWord.ReplaceAllString(stripped, " ")
		stripped = reSeasonShort.ReplaceAllString(stripped, " ")
		if stripped == prev {
			break
		}
	}
	return NormalizeTitle(stripped) == ""
}

func extractResolution(s string) string {
	m := reResolution.FindStringSubmatch(s)
	if len(m) < 2 {
		return ""
	}
	switch strings.ToLower(m[1]) {
	case "2160p", "4k", "uhd":
		return "2160p"
	case "1080p", "1080i":
		return "1080p"
	case "720p":
		return "720p"
	case "576p":
		return "576p"
	case "480p":
		return "480p"
	default:
		return strings.ToLower(m[1])
	}
}

func extractEdition(s string) string {
	bestRank := 99
	bestLabel := ""
	pos := 0
	for pos < len(s) {
		loc := reEdition.FindStringSubmatchIndex(s[pos:])
		if len(loc) < 4 || loc[2] < 0 || loc[3] < 0 {
			break
		}
		tok := s[pos+loc[2] : pos+loc[3]]
		rank, label := editionRankAndLabel(tok)
		if rank < bestRank {
			bestRank = rank
			bestLabel = label
			if bestRank == 1 {
				return bestLabel
			}
		}
		// Advance to the end of the captured token (before trailing delimiter) so
		// adjacent tokens sharing a separator (e.g. ".BluRay.REMUX.") still match.
		nextPos := pos + loc[3]
		if nextPos <= pos {
			break
		}
		pos = nextPos
	}
	return bestLabel
}

func editionRankAndLabel(tok string) (int, string) {
	switch strings.ToLower(tok) {
	case "remux":
		return 1, "REMUX"
	case "bluray", "blu-ray", "bdrip", "bdmv":
		return 2, "BluRay"
	case "webdl", "web-dl":
		return 3, "WEB-DL"
	case "webrip", "web-rip":
		return 4, "WEBRip"
	case "hdtv", "hdtvrip":
		return 5, "HDTV"
	case "dvdrip":
		return 6, "DVD"
	case "hdrip":
		return 7, "HDRip"
	default:
		return 99, ""
	}
}

func extractSeasonEpisode(s string) (season, episode, endEpisode int) {
	if s == "" {
		return 0, 0, 0
	}

	// 1. S01E02 / S01E02-E04
	if m := reSxxExx.FindStringSubmatch(s); len(m) >= 3 {
		season, _ = strconv.Atoi(m[1])
		episode, _ = strconv.Atoi(m[2])
		if len(m) >= 4 && m[3] != "" {
			endEpisode, _ = strconv.Atoi(m[3])
		}
		return season, episode, endEpisode
	}

	// 2. 1x02 / 01x12
	if m := reNxNN.FindStringSubmatch(s); len(m) >= 3 {
		season, _ = strconv.Atoi(m[1])
		episode, _ = strconv.Atoi(m[2])
		return season, episode, 0
	}

	// 3. Season extractors (Chinese / English / S04)
	if m := reCNSeason.FindStringSubmatch(s); len(m) >= 2 {
		season = parseChineseOrArabicInt(m[1])
	} else if m := reSeasonWord.FindStringSubmatch(s); len(m) >= 2 {
		season, _ = strconv.Atoi(m[1])
	} else if m := reSeasonShort.FindStringSubmatch(s); len(m) >= 2 {
		season, _ = strconv.Atoi(m[1])
	}

	// 4. Episode extractors (Chinese / EP01 / E01 / [01] / " - 01 ")
	if m := reCNEpisode.FindStringSubmatch(s); len(m) >= 2 {
		episode = parseChineseOrArabicInt(m[1])
	} else if m := reEPWord.FindStringSubmatch(s); len(m) >= 2 {
		episode, _ = strconv.Atoi(m[1])
		if len(m) >= 3 && m[2] != "" {
			endEpisode, _ = strconv.Atoi(m[2])
		}
	} else if m := reEShort.FindStringSubmatch(s); len(m) >= 2 {
		episode, _ = strconv.Atoi(m[1])
		if len(m) >= 3 && m[2] != "" {
			endEpisode, _ = strconv.Atoi(m[2])
		}
	} else if m := reDashEp.FindStringSubmatch(s); len(m) >= 2 {
		if n, err := strconv.Atoi(m[1]); err == nil && n > 0 && n < 1900 {
			episode = n
		}
	} else {
		for _, m := range reBracketEp.FindAllStringSubmatch(s, -1) {
			if len(m) < 2 {
				continue
			}
			n, err := strconv.Atoi(m[1])
			if err != nil || n <= 0 || n >= 1900 {
				continue
			}
			// Skip common codec/resolution numbers if somehow bare in brackets.
			if n == 264 || n == 265 || n == 720 || n == 1080 || n == 2160 {
				continue
			}
			episode = n
			break
		}
	}

	return season, episode, endEpisode
}

type yearToken struct {
	year  string
	start int
}

func findStandaloneYears(s string) []yearToken {
	locs := reFourDigitYear.FindAllStringIndex(s, -1)
	if len(locs) == 0 {
		return nil
	}
	var out []yearToken
	for _, loc := range locs {
		start, end := loc[0], loc[1]
		if start > 0 && isASCIILetterOrDigit(s[start-1]) {
			continue
		}
		if end < len(s) && isASCIILetterOrDigit(s[end]) {
			continue
		}
		out = append(out, yearToken{year: s[start:end], start: start})
	}
	return out
}

func isASCIILetterOrDigit(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || (b >= '0' && b <= '9')
}

func extractYear(s string) string {
	if s == "" {
		return ""
	}
	if matches := reParenYear.FindAllStringSubmatch(s, -1); len(matches) > 0 {
		return matches[len(matches)-1][1]
	}
	tokens := findStandaloneYears(s)
	if len(tokens) == 0 {
		return ""
	}
	// If multiple 4-digit years exist (e.g., "Blade Runner 2049 2017"), prefer the last one <= 2035.
	for i := len(tokens) - 1; i >= 0; i-- {
		if n, err := strconv.Atoi(tokens[i].year); err == nil && n >= 1900 && n <= 2035 {
			return tokens[i].year
		}
	}
	return tokens[len(tokens)-1].year
}

func extractTitleFromText(raw string) (title string, englishTitle string) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return "", ""
	}
	// Strip leading fansub tags like [LoliHouse] or 【字幕组】.
	for {
		loc := reLeadingTag.FindStringIndex(s)
		if loc == nil || loc[1] == 0 {
			break
		}
		s = strings.TrimSpace(s[loc[1]:])
	}

	cutIdx := len(s)
	updateCut := func(loc []int) {
		if len(loc) == 2 && loc[0] > 0 && loc[0] < cutIdx {
			cutIdx = loc[0]
		}
	}
	// Episode/season markers may appear at index 0 (e.g. "第01集", "E01.1080p",
	// "S02E05", "Season 4"), in which case the text carries no show title.
	updateCutAllowStart := func(loc []int) {
		if len(loc) == 2 && loc[0] >= 0 && loc[0] < cutIdx {
			cutIdx = loc[0]
		}
	}

	updateCut(reTechCutoff.FindStringIndex(s))
	updateCutAllowStart(reSxxExx.FindStringIndex(s))
	updateCutAllowStart(reNxNN.FindStringIndex(s))
	updateCutAllowStart(reCNSeason.FindStringIndex(s))
	updateCutAllowStart(reCNEpisode.FindStringIndex(s))
	updateCutAllowStart(reEPWord.FindStringIndex(s))
	updateCutAllowStart(reEShort.FindStringIndex(s))
	updateCutAllowStart(reSeasonWord.FindStringIndex(s))
	updateCutAllowStart(reSeasonShort.FindStringIndex(s))
	updateCut(reDashEp.FindStringIndex(s))
	updateCut(reParenYear.FindStringIndex(s))

	// Cut at the chosen standalone release year (only when not at index 0, so "2012" or "1917" survive).
	if tokens := findStandaloneYears(s); len(tokens) > 0 {
		chosenStart := tokens[len(tokens)-1].start
		for i := len(tokens) - 1; i >= 0; i-- {
			if n, err := strconv.Atoi(tokens[i].year); err == nil && n >= 1900 && n <= 2035 {
				chosenStart = tokens[i].start
				break
			}
		}
		if chosenStart > 0 && chosenStart < cutIdx {
			cutIdx = chosenStart
		}
	}

	head := s[:cutIdx]
	// Remove trailing fansub brackets if any remain in head.
	if bIdx := strings.IndexAny(head, "[【"); bIdx > 0 {
		head = head[:bIdx]
	}

	// Replace dots and underscores with spaces.
	head = strings.ReplaceAll(head, ".", " ")
	head = strings.ReplaceAll(head, "_", " ")
	head = reMultiSpace.ReplaceAllString(head, " ")
	head = strings.Trim(head, " -–—[]()【】（）:：·~～")

	if head == "" {
		return "", ""
	}

	// Split bilingual "中文标题 English Title" if cleanly structured.
	cn, en := splitBilingualTitle(head)
	if cn != "" && en != "" {
		return cn, en
	}
	return head, ""
}

func splitBilingualTitle(s string) (cn string, en string) {
	fields := strings.Fields(s)
	if len(fields) < 2 {
		return "", ""
	}
	// First token must contain CJK and NOT look like mixed "Re：从零".
	if !hasCJK(fields[0]) || hasLatin(fields[0]) {
		return "", ""
	}
	splitIdx := -1
	for i := 1; i < len(fields); i++ {
		if !hasCJK(fields[i]) && hasLatin(fields[i]) {
			splitIdx = i
			break
		}
	}
	if splitIdx <= 0 {
		return "", ""
	}
	left := strings.Join(fields[:splitIdx], " ")
	right := strings.Join(fields[splitIdx:], " ")
	// Right side must contain no CJK and be meaningful English (>= 3 letters or >= 2 words).
	if hasCJK(right) {
		return "", ""
	}
	latinCount := 0
	for _, r := range right {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') {
			latinCount++
		}
	}
	if latinCount < 3 {
		return "", ""
	}
	return strings.TrimSpace(left), strings.TrimSpace(right)
}

func hasCJK(s string) bool {
	for _, r := range s {
		if unicode.Is(unicode.Han, r) {
			return true
		}
	}
	return false
}

func hasLatin(s string) bool {
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') {
			return true
		}
	}
	return false
}

func parseChineseOrArabicInt(s string) int {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0
	}
	if n, err := strconv.Atoi(s); err == nil {
		return n
	}
	total := 0
	current := 0
	for _, r := range s {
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
			if d, ok := chineseDigits[r]; ok {
				current = current*10 + d
			}
		}
	}
	return total + current
}

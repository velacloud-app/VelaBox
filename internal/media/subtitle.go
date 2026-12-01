package media

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"golang.org/x/text/encoding/simplifiedchinese"
	"golang.org/x/text/encoding/traditionalchinese"
	xunicode "golang.org/x/text/encoding/unicode"

	"velabox/internal/model"
)

var supportedSubtitleExts = map[string]bool{
	".srt": true,
	".ass": true,
	".ssa": true,
	".vtt": true,
	".sup": true,
	".sub": true,
}

// DiscoverSidecarSubtitles scans the video's directory as well as Subs/ and Subtitles/
// subdirectories for matching sidecar subtitle files and parses language/title/default/forced hints.
func DiscoverSidecarSubtitles(videoPath string) []model.MediaSubtitle {
	videoPath = strings.TrimSpace(videoPath)
	if videoPath == "" {
		return nil
	}
	dir := filepath.Dir(videoPath)
	base := filepath.Base(videoPath)
	videoStem := strings.TrimSuffix(base, filepath.Ext(base))
	if videoStem == "" {
		return nil
	}
	stemLower := strings.ToLower(videoStem)

	type scanDir struct {
		path      string
		matchAll  bool // true for Subs/<videoStem>/ where filenames are like "2_English.srt"
	}

	var dirsToScan []scanDir
	var seenDirInfos []os.FileInfo
	addDir := func(d string, matchAll bool) {
		fi, err := os.Stat(d)
		if err != nil || !fi.IsDir() {
			return
		}
		for _, prev := range seenDirInfos {
			if os.SameFile(prev, fi) {
				return
			}
		}
		seenDirInfos = append(seenDirInfos, fi)
		dirsToScan = append(dirsToScan, scanDir{path: d, matchAll: matchAll})
	}

	addDir(dir, false)
	for _, subDirName := range []string{"Subs", "subs", "Subtitles", "subtitles", "Sub", "sub"} {
		subDir := filepath.Join(dir, subDirName)
		addDir(subDir, false)
		// Scene releases frequently place subtitles in Subs/<VideoStem>/2_English.srt.
		addDir(filepath.Join(subDir, videoStem), true)
	}

	var subs []model.MediaSubtitle
	seenFiles := make(map[string]bool)

	for _, sd := range dirsToScan {
		entries, err := os.ReadDir(sd.path)
		if err != nil {
			continue
		}
		for _, entry := range entries {
			if entry.IsDir() {
				continue
			}
			name := entry.Name()
			ext := strings.ToLower(filepath.Ext(name))
			if !supportedSubtitleExts[ext] {
				continue
			}
			fileStem := strings.TrimSuffix(name, filepath.Ext(name))
			fileStemLower := strings.ToLower(fileStem)

			var suffix string
			if sd.matchAll {
				suffix = fileStem
			} else {
				if fileStemLower == stemLower {
					suffix = ""
				} else if strings.HasPrefix(fileStemLower, stemLower) {
					rest := fileStem[len(videoStem):]
					if len(rest) == 0 || !isSubtitleSep(rest[0]) {
						continue
					}
					suffix = rest
				} else {
					continue
				}
			}

			fullPath := filepath.Join(sd.path, name)
			cleanKey := strings.ToLower(filepath.Clean(fullPath))
			if seenFiles[cleanKey] {
				continue
			}
			seenFiles[cleanKey] = true

			lang, title, isDefault, isForced := parseSubtitleTagInfo(suffix)
			subs = append(subs, model.MediaSubtitle{
				Source:      "external",
				StreamIndex: -1,
				Path:        fullPath,
				Format:      strings.TrimPrefix(ext, "."),
				Language:    lang,
				Title:       title,
				IsDefault:   isDefault,
				IsForced:    isForced,
			})
		}
	}

	sort.SliceStable(subs, func(i, j int) bool {
		if subs[i].IsDefault != subs[j].IsDefault {
			return subs[i].IsDefault
		}
		pi, pj := subtitleLangPriority(subs[i].Language), subtitleLangPriority(subs[j].Language)
		if pi != pj {
			return pi < pj
		}
		return subs[i].Path < subs[j].Path
	})
	return subs
}

func isSubtitleSep(b byte) bool {
	switch b {
	case '.', '_', '-', ' ', '[', '(', '&', '+':
		return true
	default:
		return false
	}
}

func subtitleLangPriority(lang string) int {
	switch strings.ToLower(lang) {
	case "zh-hans":
		return 0
	case "zh":
		return 1
	case "zh-hant":
		return 2
	case "en":
		return 3
	case "ja":
		return 4
	case "ko":
		return 5
	default:
		return 10
	}
}

func parseSubtitleTagInfo(suffix string) (lang, title string, isDefault, isForced bool) {
	raw := strings.TrimSpace(suffix)
	low := strings.ToLower(raw)

	// Split tokens while preserving hyphenated BCP47 tags and dual-language pairs like chs&eng.
	tokens := splitSubtitleTokens(low)
	var isSDH bool
	hasCHS := false
	hasCHT := false
	hasZH := false
	hasEN := false

	for _, tok := range tokens {
		switch tok {
		case "default", "def":
			isDefault = true
		case "forced", "force":
			isForced = true
		case "sdh", "cc", "hi":
			isSDH = true
		case "chs&eng", "sc&en", "chs+eng", "zh&en", "zh-hans&en", "简英", "简英双语", "中英", "中英双语", "双语":
			lang, title = "zh-Hans", "简英双语"
		case "cht&eng", "tc&en", "cht+eng", "zh-hant&en", "繁英", "繁英双语":
			lang, title = "zh-Hant", "繁英双语"
		case "zh-hans", "zh-cn", "zh-sg", "chs", "sc", "gb", "简", "简体", "简中", "简体中文":
			hasCHS = true
			if lang == "" {
				lang, title = "zh-Hans", "简体中文"
			}
		case "zh-hant", "zh-tw", "zh-hk", "cht", "tc", "big5", "繁", "繁体", "繁體", "繁中", "繁体中文", "繁體中文":
			hasCHT = true
			if lang == "" {
				lang, title = "zh-Hant", "繁体中文"
			}
		case "zh", "chi", "zho", "cmn", "cn", "chinese", "中文", "中字", "国语":
			hasZH = true
			if lang == "" {
				lang, title = "zh", "中文"
			}
		case "en", "eng", "en-us", "en-gb", "english", "英文", "英语":
			hasEN = true
			if lang == "" {
				lang, title = "en", "English"
			}
		case "ja", "jp", "jpn", "japanese", "日文", "日语":
			if lang == "" {
				lang, title = "ja", "日本語"
			}
		case "ko", "kr", "kor", "korean", "韩文", "韩语":
			if lang == "" {
				lang, title = "ko", "한국어"
			}
		case "fr", "fre", "fra", "french":
			if lang == "" {
				lang, title = "fr", "Français"
			}
		case "de", "ger", "deu", "german":
			if lang == "" {
				lang, title = "de", "Deutsch"
			}
		case "es", "spa", "spanish":
			if lang == "" {
				lang, title = "es", "Español"
			}
		case "ru", "rus", "russian":
			if lang == "" {
				lang, title = "ru", "Русский"
			}
		}
	}

	// Detect dual-language expressed as separate tokens (e.g. ".chs.eng." or ".cht.eng.").
	if title != "简英双语" && title != "繁英双语" {
		switch {
		case hasCHS && hasEN:
			lang, title = "zh-Hans", "简英双语"
		case hasCHT && hasEN:
			lang, title = "zh-Hant", "繁英双语"
		case hasZH && hasEN:
			lang, title = "zh-Hans", "简英双语"
		}
	}

	if title == "" {
		cleaned := strings.Trim(raw, "._- []()")
		if cleaned != "" {
			title = cleaned
		} else {
			title = "外挂字幕"
		}
	}
	if isSDH && !strings.Contains(strings.ToUpper(title), "SDH") {
		title += " (SDH)"
	}
	return lang, title, isDefault, isForced
}

func splitSubtitleTokens(s string) []string {
	// Keep '-' and '&' and '+' inside tokens initially so "zh-hans" and "chs&eng" stay intact.
	parts := strings.FieldsFunc(s, func(r rune) bool {
		switch r {
		case '.', '_', ' ', '[', ']', '(', ')':
			return true
		default:
			return false
		}
	})
	var out []string
	for _, p := range parts {
		p = strings.Trim(p, "-")
		if p == "" {
			continue
		}
		out = append(out, p)
		// Also split hyphenated combinations that aren't known BCP-47 tags (e.g. "chs-eng" or "zh-default").
		if strings.Contains(p, "-") {
			switch p {
			case "zh-hans", "zh-hant", "zh-cn", "zh-tw", "zh-hk", "zh-sg", "en-us", "en-gb":
			default:
				for _, sub := range strings.Split(p, "-") {
					if sub != "" {
						out = append(out, sub)
					}
				}
			}
		}
	}
	return out
}

// ---------- Subtitle Character Encoding Detection & Decoding ----------

// DecodeSubtitleBytes decodes subtitle bytes into UTF-8 text and returns the detected encoding name.
// Handles UTF-8 (with or without BOM), UTF-16 LE/BE (with or without BOM), GB18030/GBK, and Big5.
func DecodeSubtitleBytes(raw []byte) (string, string) {
	if len(raw) == 0 {
		return "", "utf-8"
	}

	// 1. UTF-8 BOM
	if len(raw) >= 3 && raw[0] == 0xEF && raw[1] == 0xBB && raw[2] == 0xBF {
		return string(raw[3:]), "utf-8-bom"
	}

	// 2. UTF-16 LE / BE BOM
	if len(raw) >= 2 && raw[0] == 0xFF && raw[1] == 0xFE {
		dec := xunicode.UTF16(xunicode.LittleEndian, xunicode.UseBOM).NewDecoder()
		if out, err := dec.Bytes(raw); err == nil {
			return string(out), "utf-16le"
		}
	}
	if len(raw) >= 2 && raw[0] == 0xFE && raw[1] == 0xFF {
		dec := xunicode.UTF16(xunicode.BigEndian, xunicode.UseBOM).NewDecoder()
		if out, err := dec.Bytes(raw); err == nil {
			return string(out), "utf-16be"
		}
	}

	// 3. BOM-less UTF-16 heuristic (NUL bytes concentrated on alternating indices).
	if len(raw) >= 4 && len(raw)%2 == 0 {
		if enc, ok := detectBOMLessUTF16(raw); ok {
			endian := xunicode.LittleEndian
			if enc == "utf-16be" {
				endian = xunicode.BigEndian
			}
			dec := xunicode.UTF16(endian, xunicode.IgnoreBOM).NewDecoder()
			if out, err := dec.Bytes(raw); err == nil {
				return string(out), enc
			}
		}
	}

	// 4. Valid UTF-8
	if utf8.Valid(raw) {
		return string(raw), "utf-8"
	}

	// 5. CJK fallback: score GB18030 (superset of GBK) vs Big5 via golang.org/x/text.
	gbBytes, gbErr := simplifiedchinese.GB18030.NewDecoder().Bytes(raw)
	big5Bytes, big5Err := traditionalchinese.Big5.NewDecoder().Bytes(raw)

	gbStr := string(gbBytes)
	big5Str := string(big5Bytes)

	switch {
	case gbErr == nil && big5Err != nil:
		return gbStr, "gb18030"
	case big5Err == nil && gbErr != nil:
		return big5Str, "big5"
	case gbErr == nil && big5Err == nil:
		gbScore := scoreCJKDecoded(gbStr, false)
		big5Score := scoreCJKDecoded(big5Str, true)
		if big5Score > gbScore {
			return big5Str, "big5"
		}
		return gbStr, "gb18030"
	default:
		// Best-effort UTF-8 sanitized fallback.
		return strings.ToValidUTF8(string(raw), "\uFFFD"), "unknown"
	}
}

func detectBOMLessUTF16(raw []byte) (string, bool) {
	sample := raw
	if len(sample) > 4096 {
		sample = sample[:4096]
	}
	var evenZero, oddZero int
	pairs := len(sample) / 2
	for i := 0; i < pairs; i++ {
		if sample[2*i] == 0 {
			evenZero++
		}
		if sample[2*i+1] == 0 {
			oddZero++
		}
	}
	if pairs == 0 {
		return "", false
	}
	if oddZero*4 > pairs && evenZero*10 < pairs {
		return "utf-16le", true
	}
	if evenZero*4 > pairs && oddZero*10 < pairs {
		return "utf-16be", true
	}
	return "", false
}

// Common high-frequency Chinese characters used to disambiguate valid GB18030 vs Big5 decodings.
var (
	commonChineseShared = func() map[rune]bool {
		m := make(map[rune]bool)
		for _, r := range "的一是不了在人有我他中大上到要就出可也你生能而子那得下自之年好小多去如都同面起看定天分心本前但因只从想日力它公此已工情明性知全三又正外高由很重物手向文美相利二新己身果加西月合回代信化老世位次度任常先海通原名真各入口平气活更别打女四神何安少才反受目太再做必件管市直命山金克区保至形便空治马五眼非白光即且思王完式色路南品住求北死交取拉格望共师清今切院候带争笑步改收根干言持每亲极林服快往元英士近失夫令布始呢存未叫影具字流兵深商算百花城石浪啊吧哪，。！？：；“”（）《》" {
			m[r] = true
		}
		return m
	}()
	commonSimplifiedOnly = func() map[rune]bool {
		m := make(map[rune]bool)
		for _, r := range "这个们来为国地说时会对着发后里么学现当没动还进些主样开实军者意无长把机民第使关点业将两间问最并应战头体政见被什等产制话特内表给儿东声提员解论处义几认条系题尔变总电数报结量建务接场计期资指许统决展科司基书则听却界达强像难权设记类据程边张该规万术领确传观识导运飞风造联组济车办议证转准怎单爱击备连调质团集需价党华整请错吗" {
			m[r] = true
		}
		return m
	}()
	commonTraditionalOnly = func() map[rune]bool {
		m := make(map[rune]bool)
		for _, r := range "這個們來為國地說時會對著發後裡麼學現當沒動還進些主樣開實軍者意無長把機民第使關點業將兩間問最並應戰頭體政見被什等產製話特內表給兒東聲提員解論處義幾認條系題爾變總電數報結量建務接場計期資指許統決展科司基書則聽卻界達強像難權設記類據程邊張該規萬術領確傳觀識導運飛風造聯組濟車辦議證轉準怎單愛擊備連調質團集需價黨華整請錯嗎體麼點裡" {
			m[r] = true
		}
		return m
	}()
)

func scoreCJKDecoded(s string, preferTraditional bool) int {
	score := 0
	for _, r := range s {
		switch {
		case r == unicode.ReplacementChar:
			score -= 100
		case r < 0x20 && r != '\n' && r != '\r' && r != '\t':
			score -= 20
		case commonChineseShared[r]:
			score += 6
		case preferTraditional && commonTraditionalOnly[r]:
			score += 10
		case !preferTraditional && commonSimplifiedOnly[r]:
			score += 10
		case r >= 0x4E00 && r <= 0x9FFF:
			score += 1
		case r >= 0xE000 && r <= 0xF8FF: // Private Use Area
			score -= 15
		}
	}
	return score
}

// ---------- WebVTT Conversion (VTT / SRT / ASS / SSA) ----------

type vttCue struct {
	startMS  int64
	endMS    int64
	settings string
	text     string
}

var (
	reVTTTimestamp = regexp.MustCompile(`^\s*(?:(\d{1,3}):)?(\d{1,2}):(\d{1,2})[.,](\d{1,3})\s*-->\s*(?:(\d{1,3}):)?(\d{1,2}):(\d{1,2})[.,](\d{1,3})(.*)$`)
	reSRTTimestamp = regexp.MustCompile(`^\s*(\d{1,3}):(\d{1,2}):(\d{1,2})[.,](\d{1,3})\s*-->\s*(\d{1,3}):(\d{1,2}):(\d{1,2})[.,](\d{1,3})(.*)$`)
	reASSTimestamp = regexp.MustCompile(`^\s*(\d{1,3}):(\d{1,2}):(\d{1,2})[.,](\d{1,3})\s*$`)
	reTopAlignTag  = regexp.MustCompile(`\\an[789](?:\b|[^0-9])`)
	reDrawTag      = regexp.MustCompile(`\\p(\d+)`)
)

// isBitmapSubtitleFormat reports whether format is an image/bitmap subtitle codec
// that cannot be converted into text WebVTT.
func isBitmapSubtitleFormat(format string) bool {
	switch strings.ToLower(strings.TrimPrefix(strings.TrimSpace(format), ".")) {
	case "sup", "sub", "pgs", "hdmv_pgs_subtitle", "vobsub", "dvd_subtitle", "dvdsub", "dvb_subtitle", "dvbsub", "xsub":
		return true
	default:
		return false
	}
}

// isExtractableTextSubtitleFormat reports whether an embedded subtitle stream codec/format
// is text-based and extractable to WebVTT via ffmpeg.
func isExtractableTextSubtitleFormat(format string) bool {
	switch strings.ToLower(strings.TrimPrefix(strings.TrimSpace(format), ".")) {
	case "srt", "ass", "ssa", "vtt", "webvtt", "subrip", "mov_text":
		return true
	default:
		return false
	}
}

// ConvertToWebVTT converts raw VTT, SRT, ASS, or SSA subtitle bytes into standards-compliant
// UTF-8 WebVTT, shifting timestamps by offsetMS (clamped >= 0ms).
func ConvertToWebVTT(raw []byte, format string, offsetMS int64) ([]byte, error) {
	fmtNorm := strings.ToLower(strings.TrimPrefix(strings.TrimSpace(format), "."))
	text, _ := DecodeSubtitleBytes(raw)
	text = strings.ReplaceAll(text, "\r\n", "\n")
	text = strings.ReplaceAll(text, "\r", "\n")

	switch fmtNorm {
	case "vtt", "webvtt":
		return convertVTTToWebVTT(text, offsetMS), nil
	case "srt", "subrip", "mov_text":
		return convertSRTToWebVTT(text, offsetMS), nil
	case "ass", "ssa":
		return convertASSToWebVTT(text, offsetMS), nil
	default:
		return nil, fmt.Errorf("unsupported subtitle format for WebVTT conversion: %s", format)
	}
}

func convertVTTToWebVTT(text string, offsetMS int64) []byte {
	lines := strings.Split(text, "\n")
	var out strings.Builder
	hasHeader := false
	for _, l := range lines {
		if strings.HasPrefix(strings.TrimSpace(l), "WEBVTT") {
			hasHeader = true
			break
		}
		if strings.TrimSpace(l) != "" {
			break
		}
	}
	if !hasHeader {
		out.WriteString("WEBVTT\n\n")
	}

	var cues []vttCue
	inCue := false
	var cur vttCue
	var bodyLines []string
	flush := func() {
		if !inCue {
			return
		}
		cur.text = strings.TrimRight(strings.Join(bodyLines, "\n"), "\n")
		if strings.TrimSpace(cur.text) != "" {
			cues = append(cues, cur)
		}
		inCue = false
		bodyLines = nil
	}

	if offsetMS == 0 && hasHeader {
		// Preserve valid VTT directly while ensuring trailing newline.
		var sb strings.Builder
		sb.WriteString(strings.TrimLeft(text, "\n"))
		if !strings.HasSuffix(text, "\n") {
			sb.WriteByte('\n')
		}
		return []byte(sb.String())
	}

	for _, line := range lines {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" {
			flush()
			continue
		}
		if strings.HasPrefix(trimmed, "WEBVTT") || strings.HasPrefix(trimmed, "NOTE") {
			flush()
			continue
		}
		if m := reVTTTimestamp.FindStringSubmatch(line); m != nil {
			flush()
			startMS := parseFlexTimeMS(m[1], m[2], m[3], m[4])
			endMS := parseFlexTimeMS(m[5], m[6], m[7], m[8])
			shiftedStart, shiftedEnd, keep := applyOffsetMS(startMS, endMS, offsetMS)
			if keep {
				inCue = true
				cur = vttCue{
					startMS:  shiftedStart,
					endMS:    shiftedEnd,
					settings: strings.TrimSpace(m[9]),
				}
			}
			continue
		}
		if inCue {
			bodyLines = append(bodyLines, line)
		}
	}
	flush()

	return renderWebVTT(cues)
}

func convertSRTToWebVTT(text string, offsetMS int64) []byte {
	lines := strings.Split(text, "\n")
	var cues []vttCue

	i := 0
	for i < len(lines) {
		line := strings.TrimSpace(lines[i])
		if line == "" {
			i++
			continue
		}
		// Optional numeric cue index line.
		if isDigitsOnly(line) && i+1 < len(lines) && reSRTTimestamp.MatchString(lines[i+1]) {
			i++
			line = strings.TrimSpace(lines[i])
		}
		m := reSRTTimestamp.FindStringSubmatch(line)
		if m == nil {
			i++
			continue
		}
		startMS := parseFlexTimeMS(m[1], m[2], m[3], m[4])
		endMS := parseFlexTimeMS(m[5], m[6], m[7], m[8])
		extraSettings := strings.TrimSpace(m[9])
		i++

		var body []string
		for i < len(lines) && strings.TrimSpace(lines[i]) != "" {
			// Guard against malformed SRT missing blank line before next cue.
			if isDigitsOnly(strings.TrimSpace(lines[i])) && i+1 < len(lines) && reSRTTimestamp.MatchString(lines[i+1]) {
				break
			}
			body = append(body, lines[i])
			i++
		}

		shiftedStart, shiftedEnd, keep := applyOffsetMS(startMS, endMS, offsetMS)
		if !keep {
			continue
		}
		rawBody := strings.Join(body, "\n")
		cleaned, topAligned := cleanSRTBody(rawBody)
		if strings.TrimSpace(cleaned) == "" {
			continue
		}
		settings := extraSettings
		if topAligned && !strings.Contains(settings, "line:") {
			if settings != "" {
				settings += " "
			}
			settings += "line:10%"
		}
		cues = append(cues, vttCue{
			startMS:  shiftedStart,
			endMS:    shiftedEnd,
			settings: settings,
			text:     cleaned,
		})
	}

	return renderWebVTT(cues)
}

func cleanSRTBody(s string) (string, bool) {
	if !strings.Contains(s, "{") {
		return s, false
	}
	cleaned, topAligned, _ := processOverrideBlocks(s, false)
	return cleaned, topAligned
}

func convertASSToWebVTT(text string, offsetMS int64) []byte {
	lines := strings.Split(text, "\n")
	inEvents := false
	sawSection := false
	startIdx, endIdx, textIdx := 1, 2, 9
	fieldCount := 10

	var cues []vttCue
	for _, rawLine := range lines {
		line := strings.TrimSpace(rawLine)
		if line == "" || strings.HasPrefix(line, ";") {
			continue
		}
		if strings.HasPrefix(line, "[") && strings.HasSuffix(line, "]") {
			sawSection = true
			inEvents = strings.EqualFold(line, "[Events]")
			continue
		}
		if sawSection && !inEvents {
			continue
		}

		if strings.HasPrefix(strings.ToLower(line), "format:") {
			cols := strings.Split(line[len("format:"):], ",")
			fieldCount = len(cols)
			for idx, col := range cols {
				switch strings.ToLower(strings.TrimSpace(col)) {
				case "start":
					startIdx = idx
				case "end":
					endIdx = idx
				case "text":
					textIdx = idx
				}
			}
			continue
		}

		if !strings.HasPrefix(strings.ToLower(line), "dialogue:") {
			continue
		}
		payload := strings.TrimSpace(line[len("dialogue:"):])
		nCols := fieldCount
		if nCols <= textIdx {
			nCols = textIdx + 1
		}
		parts := strings.SplitN(payload, ",", nCols)
		if len(parts) <= textIdx || len(parts) <= startIdx || len(parts) <= endIdx {
			continue
		}
		startMS, ok1 := parseASSTimeMS(parts[startIdx])
		endMS, ok2 := parseASSTimeMS(parts[endIdx])
		if !ok1 || !ok2 {
			continue
		}
		shiftedStart, shiftedEnd, keep := applyOffsetMS(startMS, endMS, offsetMS)
		if !keep {
			continue
		}

		cleaned, topAligned, skipDrawing := processASSText(parts[textIdx])
		if skipDrawing || strings.TrimSpace(cleaned) == "" {
			continue
		}
		settings := ""
		if topAligned {
			settings = "line:10%"
		}
		cues = append(cues, vttCue{
			startMS:  shiftedStart,
			endMS:    shiftedEnd,
			settings: settings,
			text:     cleaned,
		})
	}

	sort.SliceStable(cues, func(i, j int) bool {
		if cues[i].startMS != cues[j].startMS {
			return cues[i].startMS < cues[j].startMS
		}
		return cues[i].endMS < cues[j].endMS
	})
	return renderWebVTT(cues)
}

func processASSText(raw string) (text string, topAligned bool, skipped bool) {
	cleaned, top, hasText := processOverrideBlocks(raw, true)
	if !hasText {
		return "", top, true
	}
	// Replace ASS line-break and hard-space escape codes.
	cleaned = strings.ReplaceAll(cleaned, `\N`, "\n")
	cleaned = strings.ReplaceAll(cleaned, `\n`, "\n")
	cleaned = strings.ReplaceAll(cleaned, `\h`, "\u00A0")
	// Normalize multiple blank lines and trim outer whitespace.
	lines := strings.Split(cleaned, "\n")
	for i := range lines {
		lines[i] = strings.TrimSpace(lines[i])
	}
	cleaned = strings.TrimSpace(strings.Join(lines, "\n"))
	if cleaned == "" {
		return "", top, true
	}
	return cleaned, top, false
}

// processOverrideBlocks walks `{...}` override blocks, strips them cleanly, detects
// top-alignment tags (\an7, \an8, \an9), and (when assMode is true) omits vector
// drawing spans activated by \p1..\pN until \p0.
func processOverrideBlocks(s string, assMode bool) (out string, topAligned bool, hasVisibleText bool) {
	var sb strings.Builder
	sb.Grow(len(s))

	drawingLevel := 0
	i := 0
	for i < len(s) {
		if s[i] == '{' {
			closeIdx := strings.IndexByte(s[i+1:], '}')
			if closeIdx >= 0 {
				block := s[i+1 : i+1+closeIdx]
				if reTopAlignTag.MatchString(block) {
					topAligned = true
				}
				if assMode {
					for _, m := range reDrawTag.FindAllStringSubmatch(block, -1) {
						if lvl, err := strconv.Atoi(m[1]); err == nil {
							drawingLevel = lvl
						}
					}
				}
				i += closeIdx + 2
				continue
			}
		}
		if drawingLevel == 0 {
			sb.WriteByte(s[i])
		}
		i++
	}
	res := sb.String()
	return res, topAligned, strings.TrimSpace(res) != ""
}

func parseFlexTimeMS(hStr, mStr, sStr, fracStr string) int64 {
	var h int64
	if hStr != "" {
		h, _ = strconv.ParseInt(hStr, 10, 64)
	}
	m, _ := strconv.ParseInt(mStr, 10, 64)
	s, _ := strconv.ParseInt(sStr, 10, 64)
	ms := parseFracMS(fracStr)
	return ((h*60+m)*60+s)*1000 + ms
}

func parseASSTimeMS(raw string) (int64, bool) {
	m := reASSTimestamp.FindStringSubmatch(raw)
	if m == nil {
		return 0, false
	}
	return parseFlexTimeMS(m[1], m[2], m[3], m[4]), true
}

func parseFracMS(frac string) int64 {
	switch len(frac) {
	case 1:
		v, _ := strconv.ParseInt(frac, 10, 64)
		return v * 100
	case 2:
		v, _ := strconv.ParseInt(frac, 10, 64)
		return v * 10
	case 3:
		v, _ := strconv.ParseInt(frac, 10, 64)
		return v
	default:
		if len(frac) > 3 {
			v, _ := strconv.ParseInt(frac[:3], 10, 64)
			return v
		}
		return 0
	}
}

func applyOffsetMS(startMS, endMS, offsetMS int64) (int64, int64, bool) {
	startMS += offsetMS
	endMS += offsetMS
	if endMS <= 0 {
		return 0, 0, false
	}
	if startMS < 0 {
		startMS = 0
	}
	if endMS <= startMS {
		return 0, 0, false
	}
	return startMS, endMS, true
}

func formatVTTTimestamp(ms int64) string {
	if ms < 0 {
		ms = 0
	}
	h := ms / 3_600_000
	ms %= 3_600_000
	m := ms / 60_000
	ms %= 60_000
	s := ms / 1_000
	rem := ms % 1_000
	return fmt.Sprintf("%02d:%02d:%02d.%03d", h, m, s, rem)
}

func renderWebVTT(cues []vttCue) []byte {
	var buf bytes.Buffer
	buf.WriteString("WEBVTT\n\n")
	for _, c := range cues {
		buf.WriteString(formatVTTTimestamp(c.startMS))
		buf.WriteString(" --> ")
		buf.WriteString(formatVTTTimestamp(c.endMS))
		if c.settings != "" {
			buf.WriteByte(' ')
			buf.WriteString(c.settings)
		}
		buf.WriteByte('\n')
		buf.WriteString(c.text)
		buf.WriteString("\n\n")
	}
	return buf.Bytes()
}

func isDigitsOnly(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

package organizer

import (
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"unicode"

	"velabox/internal/ai"
	"velabox/internal/config"
	"velabox/internal/model"
)

type excludedPathFilter struct {
	rawUnknown    string
	rawQuarantine string
	unknownClean  string
	unknownAbs    string
	quarantineDir string
}

func newExcludedPathFilter(unknownPath, quarantineDir string) excludedPathFilter {
	rawU := strings.TrimSpace(unknownPath)
	rawQ := strings.TrimSpace(quarantineDir)
	f := excludedPathFilter{
		rawUnknown:    rawU,
		rawQuarantine: rawQ,
		quarantineDir: rawQ,
	}
	if rawU != "" {
		f.unknownClean = filepath.Clean(rawU)
		if abs, err := filepath.Abs(f.unknownClean); err == nil {
			f.unknownAbs = abs
		}
	}
	return f
}

func (f excludedPathFilter) isExcluded(path string) bool {
	trimmed := strings.TrimSpace(path)
	if trimmed == "" {
		return true
	}
	clean := filepath.Clean(trimmed)
	if clean == "" {
		return true
	}
	if f.unknownClean != "" {
		if clean == f.unknownClean {
			return true
		}
		if f.unknownAbs != "" {
			absPath := clean
			if !filepath.IsAbs(absPath) {
				if abs, err := filepath.Abs(absPath); err == nil {
					absPath = abs
				} else {
					absPath = ""
				}
			}
			if absPath != "" && (absPath == f.unknownAbs || isAbsPathInside(f.unknownAbs, absPath)) {
				return true
			}
		} else if IsPathInside(f.unknownClean, clean) {
			return true
		}
	}
	if f.quarantineDir != "" {
		slash := filepath.ToSlash(clean)
		if strings.Contains(slash, f.quarantineDir) {
			for _, part := range strings.Split(slash, "/") {
				if part == f.quarantineDir {
					return true
				}
			}
		}
	}
	return false
}

type plannerEmbyEntry struct {
	order      int
	id         string
	tmdbID     string
	year       string
	isMovie    bool
	isSeries   bool
	rawPath    string
	itemDir    string
	absItemDir string
	folderName string
	normFolder string
	normName   string
	normOrig   string
}

// PlannerIndex holds precomputed O(1) Emby folder lookup maps, pre-cleaned root paths,
// and a run-scoped directory stat cache so batch runs avoid O(F*E) scans and repeated syscalls.
type PlannerIndex struct {
	filter       excludedPathFilter
	entries      []plannerEmbyEntry
	byTMDB       map[string][]int
	byNormFolder map[string][]int
	byNormTitle  map[string][]int

	mu             sync.Mutex
	dirExistsCache map[string]bool
	absPathCache   map[string]string
}

// BuildPlannerIndex precomputes O(1) Emby folder lookup indexes and path caches for a batch run.
func BuildPlannerIndex(cfg config.OrganizerConfig, embyItems []model.EmbyItem) *PlannerIndex {
	return buildPlannerIndex(cfg, embyItems, false)
}

// BuildPlannerIndexPreFiltered builds a PlannerIndex for embyItems that have already been
// filtered against cfg.UnknownPath and cfg.QuarantineDir, skipping redundant exclusion checks.
func BuildPlannerIndexPreFiltered(cfg config.OrganizerConfig, embyItems []model.EmbyItem) *PlannerIndex {
	return buildPlannerIndex(cfg, embyItems, true)
}

func buildPlannerIndex(cfg config.OrganizerConfig, embyItems []model.EmbyItem, preFiltered bool) *PlannerIndex {
	filter := newExcludedPathFilter(cfg.UnknownPath, cfg.QuarantineDir)
	n := len(embyItems)
	idx := &PlannerIndex{
		filter:         filter,
		dirExistsCache: make(map[string]bool, 8),
		absPathCache:   make(map[string]string, 8),
	}
	for _, r := range []string{cfg.MoviePath, cfg.TVPath, cfg.AnimePath} {
		if t := strings.TrimSpace(r); t != "" {
			clean := filepath.Clean(t)
			if abs, err := filepath.Abs(clean); err == nil {
				idx.absPathCache[clean] = abs
			}
		}
	}
	if n == 0 {
		return idx
	}

	idx.entries = make([]plannerEmbyEntry, 0, n)
	idx.byTMDB = make(map[string][]int, n)
	idx.byNormFolder = make(map[string][]int, n)
	idx.byNormTitle = make(map[string][]int, n)

	for i, it := range embyItems {
		if it.Path == "" {
			continue
		}
		if !preFiltered && filter.isExcluded(it.Path) {
			continue
		}
		isMovie := strings.EqualFold(it.ItemType, "Movie")
		isSeries := strings.EqualFold(it.ItemType, "Series")
		if !isMovie && !isSeries {
			continue
		}
		itemDir := embyItemDir(it)
		if itemDir == "" {
			continue
		}
		absItemDir := itemDir
		if !filepath.IsAbs(absItemDir) {
			if abs, err := filepath.Abs(absItemDir); err == nil {
				absItemDir = abs
			}
		}
		folderName := ai.EmbyItemFolderName(it)
		normFolder := ai.NormalizeTitle(folderName)
		normName := ai.NormalizeTitle(it.Name)
		normOrig := ai.NormalizeTitle(it.OrigTitle)

		ei := len(idx.entries)
		idx.entries = append(idx.entries, plannerEmbyEntry{
			order:      i,
			id:         strings.TrimSpace(it.ID),
			tmdbID:     it.TMDBID,
			year:       it.Year,
			isMovie:    isMovie,
			isSeries:   isSeries,
			rawPath:    it.Path,
			itemDir:    itemDir,
			absItemDir: absItemDir,
			folderName: folderName,
			normFolder: normFolder,
			normName:   normName,
			normOrig:   normOrig,
		})
		if it.TMDBID != "" {
			idx.byTMDB[it.TMDBID] = append(idx.byTMDB[it.TMDBID], ei)
		}
		if normFolder != "" {
			idx.byNormFolder[normFolder] = append(idx.byNormFolder[normFolder], ei)
		}
		if normName != "" {
			idx.byNormTitle[normName] = append(idx.byNormTitle[normName], ei)
		}
		if normOrig != "" && normOrig != normName {
			idx.byNormTitle[normOrig] = append(idx.byNormTitle[normOrig], ei)
		}
	}
	return idx
}

func (idx *PlannerIndex) dirExists(p string) bool {
	if idx == nil {
		fi, err := os.Stat(p)
		return err == nil && fi.IsDir()
	}
	idx.mu.Lock()
	if idx.dirExistsCache == nil {
		idx.dirExistsCache = make(map[string]bool, 8)
	}
	if v, ok := idx.dirExistsCache[p]; ok {
		idx.mu.Unlock()
		return v
	}
	idx.mu.Unlock()

	fi, err := os.Stat(p)
	exists := err == nil && fi.IsDir()

	idx.mu.Lock()
	idx.dirExistsCache[p] = exists
	idx.mu.Unlock()
	return exists
}

func (idx *PlannerIndex) absCleanPath(clean string) (string, bool) {
	if clean == "" {
		return "", false
	}
	if filepath.IsAbs(clean) {
		return clean, true
	}
	if idx == nil {
		abs, err := filepath.Abs(clean)
		return abs, err == nil
	}
	idx.mu.Lock()
	if idx.absPathCache == nil {
		idx.absPathCache = make(map[string]string, 8)
	}
	if v, ok := idx.absPathCache[clean]; ok {
		idx.mu.Unlock()
		return v, true
	}
	idx.mu.Unlock()

	abs, err := filepath.Abs(clean)
	if err != nil {
		return "", false
	}
	idx.mu.Lock()
	idx.absPathCache[clean] = abs
	idx.mu.Unlock()
	return abs, true
}

func (idx *PlannerIndex) isPathInsideRoot(cleanRoot, cleanTarget string) bool {
	if cleanRoot == "" || cleanTarget == "" {
		return false
	}
	absRoot, ok1 := idx.absCleanPath(cleanRoot)
	absTarget, ok2 := idx.absCleanPath(cleanTarget)
	if !ok1 || !ok2 {
		return IsPathInside(cleanRoot, cleanTarget)
	}
	return isAbsPathInside(absRoot, absTarget)
}

// PlanTargetPath computes the Emby-standard target file path and secondary category for a media analysis result.
// It aligns with existing Emby library folders inside configured roots to avoid duplicate show/movie entries,
// and strictly prevents path traversal outside the target media root.
func PlanTargetPath(
	cfg config.OrganizerConfig,
	analysis model.AIAnalysisResult,
	ext string,
	embyItems []model.EmbyItem,
) (targetPath string, secondaryCat string, err error) {
	var idx *PlannerIndex
	if len(embyItems) > 0 {
		idx = BuildPlannerIndex(cfg, embyItems)
	}
	return PlanTargetPathWithIndex(cfg, analysis, ext, idx)
}

// PlanTargetPathWithIndex computes the Emby-standard target file path using a prebuilt PlannerIndex
// so batch runs avoid O(F*E) Emby library scans and repeated os.Stat/filepath.Abs syscalls.
func PlanTargetPathWithIndex(
	cfg config.OrganizerConfig,
	analysis model.AIAnalysisResult,
	ext string,
	idx *PlannerIndex,
) (targetPath string, secondaryCat string, err error) {
	targetPath, secondaryCat, _, err = planTargetPathWithIndex(cfg, analysis, ext, idx)
	return targetPath, secondaryCat, err
}

func planTargetPathWithIndex(
	cfg config.OrganizerConfig,
	analysis model.AIAnalysisResult,
	ext string,
	idx *PlannerIndex,
) (targetPath string, secondaryCat string, matchedEmbyID string, err error) {
	if !analysis.IsMedia {
		return "", "", "", errors.New("organizer: item is not recognized as media")
	}

	cleanTitle := ai.SanitizeFilename(analysis.Title)
	if cleanTitle == "" {
		return "", "", "", errors.New("organizer: empty media title")
	}

	ext = normalizeExt(ext)
	if ext == "" {
		return "", "", "", errors.New("organizer: invalid file extension")
	}

	root, allowedRoots, err := resolveMediaRoot(cfg, analysis.MediaType)
	if err != nil {
		return "", "", "", err
	}

	isMovie := analysis.MediaType == model.MediaTypeMovie
	if !isMovie && analysis.Episode <= 0 {
		return "", "", "", errors.New("organizer: missing episode number for tv/anime media")
	}

	// Emby folder alignment: reuse existing Emby directory inside configured media root when matched.
	var showOrMovieDir string
	if matchedRoot, existingDir, existingSecCat, embyID := matchExistingEmbyFolderWithIndex(cfg, analysis, idx, allowedRoots); existingDir != "" {
		root = matchedRoot
		showOrMovieDir = existingDir
		secondaryCat = existingSecCat
		matchedEmbyID = embyID
	} else {
		if cfg.EnableSecondaryCategory {
			secondaryCat = alignSecondaryCategoryWithRootCached(root, resolveSecondaryCategory(analysis), idx)
		}
		folderName := buildMediaFolderName(cleanTitle, analysis.Year, analysis.MatchedEmbyDir)
		if folderName == "" {
			return "", "", "", errors.New("organizer: failed to build media folder name")
		}
		if secondaryCat != "" {
			showOrMovieDir = filepath.Join(root, secondaryCat, folderName)
		} else {
			showOrMovieDir = filepath.Join(root, folderName)
		}
	}

	if isMovie {
		baseName := cleanTitle
		if analysis.Year != "" {
			baseName = fmt.Sprintf("%s (%s)", cleanTitle, analysis.Year)
		}
		resTag := ai.SanitizeFilename(analysis.Resolution)
		var filename string
		if resTag != "" {
			filename = fmt.Sprintf("%s - %s%s", baseName, resTag, ext)
		} else {
			filename = fmt.Sprintf("%s%s", baseName, ext)
		}
		targetPath = filepath.Join(showOrMovieDir, filename)
	} else {
		season := analysis.Season
		if season <= 0 {
			season = 1
		}
		ep := analysis.Episode
		seasonDir := fmt.Sprintf("Season %d", season)
		var filename string
		if analysis.EndEpisode > ep {
			filename = fmt.Sprintf("%s - S%02dE%02d-E%02d - 第%d-%d集%s", cleanTitle, season, ep, analysis.EndEpisode, ep, analysis.EndEpisode, ext)
		} else {
			filename = fmt.Sprintf("%s - S%02dE%02d - 第%d集%s", cleanTitle, season, ep, ep, ext)
		}
		targetPath = filepath.Join(showOrMovieDir, seasonDir, filename)
	}

	targetPath = filepath.Clean(targetPath)
	if !idx.isPathInsideRoot(root, targetPath) {
		return "", "", "", fmt.Errorf("organizer: planned path %q escapes media root %q", targetPath, root)
	}
	return targetPath, secondaryCat, matchedEmbyID, nil
}

func resolveMediaRoot(cfg config.OrganizerConfig, mediaType model.MediaType) (primary string, allowed []string, err error) {
	movieRoot := strings.TrimSpace(cfg.MoviePath)
	tvRoot := strings.TrimSpace(cfg.TVPath)
	animeRoot := strings.TrimSpace(cfg.AnimePath)

	switch mediaType {
	case model.MediaTypeMovie:
		if movieRoot == "" {
			return "", nil, errors.New("organizer: movie_path is not configured")
		}
		clean := filepath.Clean(movieRoot)
		return clean, []string{clean}, nil

	case model.MediaTypeAnime:
		primary = animeRoot
		if primary == "" {
			primary = tvRoot
		}
		if primary == "" {
			return "", nil, errors.New("organizer: anime_path and tv_path are not configured")
		}
		primary = filepath.Clean(primary)
		allowed = append(allowed, primary)
		if tvRoot != "" && filepath.Clean(tvRoot) != primary {
			allowed = append(allowed, filepath.Clean(tvRoot))
		}
		return primary, allowed, nil

	default: // TV or other episodic
		primary = tvRoot
		if primary == "" {
			primary = animeRoot
		}
		if primary == "" {
			return "", nil, errors.New("organizer: tv_path is not configured")
		}
		primary = filepath.Clean(primary)
		allowed = append(allowed, primary)
		if animeRoot != "" && filepath.Clean(animeRoot) != primary {
			allowed = append(allowed, filepath.Clean(animeRoot))
		}
		return primary, allowed, nil
	}
}

func matchExistingEmbyFolder(
	cfg config.OrganizerConfig,
	analysis model.AIAnalysisResult,
	embyItems []model.EmbyItem,
	allowedRoots []string,
) (matchedRoot string, existingDir string, existingSecCat string) {
	if len(embyItems) == 0 || len(allowedRoots) == 0 {
		return "", "", ""
	}
	matchedRoot, existingDir, existingSecCat, _ = matchExistingEmbyFolderWithIndex(cfg, analysis, BuildPlannerIndex(cfg, embyItems), allowedRoots)
	return matchedRoot, existingDir, existingSecCat
}

type rootPair struct {
	raw string
	abs string
}

func matchExistingEmbyFolderWithIndex(
	cfg config.OrganizerConfig,
	analysis model.AIAnalysisResult,
	idx *PlannerIndex,
	allowedRoots []string,
) (matchedRoot string, existingDir string, existingSecCat string, matchedEmbyID string) {
	if idx == nil || len(idx.entries) == 0 || len(allowedRoots) == 0 {
		return "", "", "", ""
	}

	allowed := make([]rootPair, 0, len(allowedRoots))
	for _, r := range allowedRoots {
		if r == "" {
			continue
		}
		if abs, ok := idx.absCleanPath(r); ok {
			allowed = append(allowed, rootPair{raw: r, abs: abs})
		}
	}
	if len(allowed) == 0 {
		return "", "", "", ""
	}

	var extraFilter *excludedPathFilter
	if strings.TrimSpace(cfg.UnknownPath) != idx.filter.rawUnknown || strings.TrimSpace(cfg.QuarantineDir) != idx.filter.rawQuarantine {
		f := newExcludedPathFilter(cfg.UnknownPath, cfg.QuarantineDir)
		extraFilter = &f
	}

	isMovie := analysis.MediaType == model.MediaTypeMovie

	findRoot := func(e *plannerEmbyEntry) (string, string) {
		if extraFilter != nil && extraFilter.isExcluded(e.rawPath) {
			return "", ""
		}
		bestRaw := ""
		bestAbs := ""
		for _, rp := range allowed {
			if isAbsPathInside(rp.abs, e.absItemDir) && len(rp.raw) > len(bestRaw) {
				bestRaw = rp.raw
				bestAbs = rp.abs
			}
		}
		return bestRaw, bestAbs
	}

	finalize := func(e *plannerEmbyEntry, root, absRoot string) (string, string, string, string) {
		var secCat string
		if rel, err := filepath.Rel(absRoot, e.absItemDir); err == nil {
			parent := filepath.Dir(rel)
			if parent != "." && parent != "" && !strings.HasPrefix(parent, "..") {
				secCat = parent
			}
		}
		return root, e.itemDir, secCat, e.id
	}

	// Tier 1 (priority 100): exact TMDB ID match — entries are in ascending original order.
	if analysis.TMDBID != "" {
		for _, ei := range idx.byTMDB[analysis.TMDBID] {
			e := &idx.entries[ei]
			if isMovie != e.isMovie {
				continue
			}
			if root, absRoot := findRoot(e); root != "" {
				return finalize(e, root, absRoot)
			}
		}
	}

	// Tier 2 (priority 85): MatchedEmbyDir match — entries are in ascending original order.
	if normMatchedDir := ai.NormalizeTitle(analysis.MatchedEmbyDir); normMatchedDir != "" {
		for _, ei := range idx.byNormFolder[normMatchedDir] {
			e := &idx.entries[ei]
			if isMovie != e.isMovie {
				continue
			}
			if analysis.TMDBID != "" && e.tmdbID != "" && analysis.TMDBID != e.tmdbID {
				continue
			}
			if e.folderName != "" && (e.folderName == analysis.MatchedEmbyDir || e.normFolder == normMatchedDir) {
				if root, absRoot := findRoot(e); root != "" {
					return finalize(e, root, absRoot)
				}
			}
		}
	}

	// Tier 3 (priority 80 / 70 / 65): normalized Title / EnglishTitle match.
	normTitle := ai.NormalizeTitle(analysis.Title)
	normEng := ai.NormalizeTitle(analysis.EnglishTitle)
	if normTitle == "" && normEng == "" {
		return "", "", "", ""
	}

	bestIdx := -1
	bestPrio := 0
	bestOrder := math.MaxInt
	bestRoot := ""
	bestAbsRoot := ""

	evalList := func(list []int) {
		for _, ei := range list {
			e := &idx.entries[ei]
			if isMovie != e.isMovie {
				continue
			}
			if analysis.TMDBID != "" && e.tmdbID != "" && analysis.TMDBID != e.tmdbID {
				continue
			}
			prio := 0
			if analysis.Year != "" && e.year != "" {
				if analysis.Year == e.year {
					prio = 80
				} else if !isMovie {
					// Series season year may differ from first air year.
					prio = 65
				}
			} else {
				prio = 70
			}
			if prio == 0 {
				continue
			}
			if prio < bestPrio || (prio == bestPrio && e.order >= bestOrder) {
				continue
			}
			if root, absRoot := findRoot(e); root != "" {
				bestIdx = ei
				bestPrio = prio
				bestOrder = e.order
				bestRoot = root
				bestAbsRoot = absRoot
			}
		}
	}

	if normTitle != "" {
		evalList(idx.byNormTitle[normTitle])
	}
	if normEng != "" && normEng != normTitle {
		evalList(idx.byNormTitle[normEng])
	}
	if bestIdx < 0 {
		return "", "", "", ""
	}
	return finalize(&idx.entries[bestIdx], bestRoot, bestAbsRoot)
}

func isExcludedEmbyPath(path, unknownPath, quarantineDir string) bool {
	return newExcludedPathFilter(unknownPath, quarantineDir).isExcluded(path)
}

func embyItemDir(item model.EmbyItem) string {
	p := strings.TrimSpace(item.Path)
	if p == "" {
		return ""
	}
	clean := filepath.Clean(p)
	if strings.EqualFold(item.ItemType, "Movie") && IsVideoFile(clean) {
		return filepath.Dir(clean)
	}
	return clean
}

func buildRootPairs(roots []string) []rootPair {
	pairs := make([]rootPair, 0, len(roots))
	for _, r := range roots {
		clean := filepath.Clean(strings.TrimSpace(r))
		if clean == "" || clean == "." {
			continue
		}
		abs := clean
		if !filepath.IsAbs(abs) {
			var err error
			abs, err = filepath.Abs(abs)
			if err != nil {
				continue
			}
		}
		pairs = append(pairs, rootPair{raw: clean, abs: abs})
	}
	return pairs
}

func findRootContainingPairs(path string, roots []rootPair) string {
	if len(roots) == 0 || path == "" {
		return ""
	}
	absPath := filepath.Clean(path)
	if !filepath.IsAbs(absPath) {
		var err error
		absPath, err = filepath.Abs(absPath)
		if err != nil {
			return ""
		}
	}
	best := ""
	for _, rp := range roots {
		if isAbsPathInside(rp.abs, absPath) && len(rp.raw) > len(best) {
			best = rp.raw
		}
	}
	return best
}

func findRootContaining(path string, roots []string) string {
	best := ""
	for _, r := range roots {
		if r == "" {
			continue
		}
		if IsPathInside(r, path) && len(r) > len(best) {
			best = r
		}
	}
	return best
}

func buildMediaFolderName(cleanTitle, year, matchedEmbyDir string) string {
	if candidate := strings.TrimSpace(matchedEmbyDir); candidate != "" {
		if isSafeSingleDirName(candidate) {
			return candidate
		}
	}
	if year != "" {
		return fmt.Sprintf("%s (%s)", cleanTitle, year)
	}
	return cleanTitle
}

func resolveSecondaryCategory(analysis model.AIAnalysisResult) string {
	if cat := strings.TrimSpace(analysis.SecondaryCategory); cat != "" && isSafeSingleDirName(cat) {
		return cat
	}
	title := analysis.Title
	switch analysis.MediaType {
	case model.MediaTypeMovie:
		if containsHan(title) {
			return "华语电影"
		}
		return "外语电影"
	case model.MediaTypeAnime:
		if containsHan(title) && !containsKana(title) {
			return "国漫"
		}
		return "动漫"
	case model.MediaTypeTV:
		if containsKana(title) || containsHangul(title) {
			return "日韩剧"
		}
		if containsHan(title) {
			return "国产剧"
		}
		return "欧美剧"
	default:
		return ""
	}
}

// alignSecondaryCategoryWithRoot prevents creating a stray "国漫" folder when the media root
// already organizes anime under a unified "动漫" directory (matching Emby library locations).
func alignSecondaryCategoryWithRoot(root, cat string) string {
	return alignSecondaryCategoryWithRootCached(root, cat, nil)
}

func alignSecondaryCategoryWithRootCached(root, cat string, idx *PlannerIndex) string {
	if cat != "国漫" || strings.TrimSpace(root) == "" {
		return cat
	}
	if idx.dirExists(filepath.Join(root, "国漫")) {
		return cat
	}
	if idx.dirExists(filepath.Join(root, "动漫")) {
		return "动漫"
	}
	return cat
}

func normalizeExt(ext string) string {
	ext = strings.TrimSpace(ext)
	if ext == "" {
		return ""
	}
	if !strings.HasPrefix(ext, ".") {
		ext = "." + ext
	}
	if strings.ContainsAny(ext, "/\\\r\n\x00") || strings.Contains(ext, "..") || len(ext) > 16 {
		return ""
	}
	return strings.ToLower(ext)
}

func isSafeSingleDirName(name string) bool {
	if name == "" || name == "." || name == ".." {
		return false
	}
	if strings.ContainsAny(name, "/\\\r\n\x00") {
		return false
	}
	if len(name) >= 2 && name[1] == ':' {
		return false
	}
	return true
}

func isAbsPathInside(absRoot, absTarget string) bool {
	if absRoot == "" || absTarget == "" {
		return false
	}
	if filepath.Separator == '/' {
		if len(absTarget) <= len(absRoot) || !strings.HasPrefix(absTarget, absRoot) {
			return false
		}
		if absRoot[len(absRoot)-1] == '/' {
			return true
		}
		return absTarget[len(absRoot)] == '/'
	}
	rel, err := filepath.Rel(absRoot, absTarget)
	if err != nil {
		return false
	}
	if rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
		return false
	}
	return true
}

// IsPathInside returns true if target is strictly inside root (neither equal to root nor escaping via ..).
func IsPathInside(root, target string) bool {
	if strings.TrimSpace(root) == "" || strings.TrimSpace(target) == "" {
		return false
	}
	cleanRoot := filepath.Clean(root)
	cleanTarget := filepath.Clean(target)
	absRoot := cleanRoot
	if !filepath.IsAbs(absRoot) {
		var err error
		absRoot, err = filepath.Abs(absRoot)
		if err != nil {
			return false
		}
	}
	absTarget := cleanTarget
	if !filepath.IsAbs(absTarget) {
		var err error
		absTarget, err = filepath.Abs(absTarget)
		if err != nil {
			return false
		}
	}
	return isAbsPathInside(absRoot, absTarget)
}

func containsHan(s string) bool {
	for _, r := range s {
		if unicode.Is(unicode.Han, r) {
			return true
		}
	}
	return false
}

func containsKana(s string) bool {
	for _, r := range s {
		if unicode.Is(unicode.Hiragana, r) || unicode.Is(unicode.Katakana, r) {
			return true
		}
	}
	return false
}

func containsHangul(s string) bool {
	for _, r := range s {
		if unicode.Is(unicode.Hangul, r) {
			return true
		}
	}
	return false
}

package organizer

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log"
	"os"
	stdpath "path"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"velabox/internal/ai"
	"velabox/internal/applog"
	"velabox/internal/config"
	"velabox/internal/model"
	"velabox/internal/qb"
	"velabox/internal/storage"
	"velabox/internal/store"
)

// MediaIndexer notifies the built-in VelaCinema media server immediately when a file is organized.
type MediaIndexer interface {
	IndexOrganizedFile(ctx context.Context, rec model.OrganizeRecord, analysis model.AIAnalysisResult) error
}

// SpaceGuardChecker optionally runs a pre-organize disk check / reports if a mount is circuit-broken (>96%).
type SpaceGuardChecker interface {
	EnsureSpaceBeforeOrganize(ctx context.Context, targetPaths ...string) error
	IsMountCircuitOpen(path string) bool
}

// QBProvider abstracts qBittorrent operations needed by the organizer.
type QBProvider interface {
	ListTorrents(ctx context.Context) ([]model.QBTorrent, error)
	GetTorrentFiles(ctx context.Context, hash string) ([]model.QBTorrentFile, error)
	MapPath(qbPath string) (string, error)
}

// EmbyProvider abstracts Emby operations needed by the organizer.
type EmbyProvider interface {
	SyncLibrary(ctx context.Context, st *store.Store) ([]model.EmbyItem, error)
	RefreshByMedia(ctx context.Context, mediaType model.MediaType, title, year string) error
	RefreshLibrary(ctx context.Context) error
}

// Service coordinates media recognition, Emby-aligned path planning, safe file transfer,
// subscription episode reconciliation, and Emby library refreshes.
type Service struct {
	cfgMgr          *config.Manager
	st              *store.Store
	ai              *ai.Analyzer
	emby            EmbyProvider
	qb              QBProvider
	hooksMu         sync.RWMutex
	mediaIndexer    MediaIndexer
	spaceGuard      SpaceGuardChecker
	nowFunc         func() time.Time
	aiOrgMu         sync.Mutex
	syncDownloadsMu sync.Mutex
	syncDirsMu      sync.Mutex
	activeRuns      atomic.Int32
}

// SetMediaIndexer registers an optional VelaCinema media indexer invoked immediately after
// a successful non-dry-run file transfer.
func (s *Service) SetMediaIndexer(idx MediaIndexer) {
	if s == nil {
		return
	}
	s.hooksMu.Lock()
	s.mediaIndexer = idx
	s.hooksMu.Unlock()
}

// SetSpaceGuard registers an optional disk space guard checked before organizing and before
// block-allocating file transfers.
func (s *Service) SetSpaceGuard(sg SpaceGuardChecker) {
	if s == nil {
		return
	}
	s.hooksMu.Lock()
	s.spaceGuard = sg
	s.hooksMu.Unlock()
}

func (s *Service) getMediaIndexer() MediaIndexer {
	if s == nil {
		return nil
	}
	s.hooksMu.RLock()
	idx := s.mediaIndexer
	s.hooksMu.RUnlock()
	return idx
}

func (s *Service) getSpaceGuard() SpaceGuardChecker {
	if s == nil {
		return nil
	}
	s.hooksMu.RLock()
	sg := s.spaceGuard
	s.hooksMu.RUnlock()
	return sg
}

func (s *Service) notifyMediaIndexed(ctx context.Context, rec model.OrganizeRecord, analysis model.AIAnalysisResult) {
	idx := s.getMediaIndexer()
	if idx == nil {
		return
	}
	if err := idx.IndexOrganizedFile(ctx, rec, analysis); err != nil {
		log.Printf("[Organizer] warn: media index hook failed for %s: %v", rec.TargetPath, err)
	}
}

func (s *Service) ensureSpaceBeforeOrganize(ctx context.Context, orgCfg config.OrganizerConfig, extraPaths ...string) {
	sg := s.getSpaceGuard()
	if sg == nil {
		return
	}
	candidates := make([]string, 0, 4+len(extraPaths))
	seen := make(map[string]struct{}, 4+len(extraPaths))
	addPath := func(p string) {
		p = strings.TrimSpace(p)
		if p == "" {
			return
		}
		if _, dup := seen[p]; dup {
			return
		}
		seen[p] = struct{}{}
		candidates = append(candidates, p)
	}
	addPath(orgCfg.MoviePath)
	addPath(orgCfg.TVPath)
	addPath(orgCfg.AnimePath)
	addPath(orgCfg.EducationPath)
	for _, p := range extraPaths {
		addPath(p)
	}
	if err := sg.EnsureSpaceBeforeOrganize(ctx, candidates...); err != nil {
		log.Printf("[Organizer] warn: pre-organize space guard check failed: %v", err)
	}
}

func (s *Service) shouldSkipForCircuitOpen(srcPath, targetPath, mode string, protectSource bool) bool {
	sg := s.getSpaceGuard()
	if sg == nil {
		return false
	}
	if !transferAllocatesNewBlocks(srcPath, targetPath, mode, protectSource) {
		return false
	}
	return sg.IsMountCircuitOpen(targetPath)
}

func transferAllocatesNewBlocks(srcPath, targetPath, mode string, protectSource bool) bool {
	m := strings.ToLower(strings.TrimSpace(mode))
	if m == "" {
		m = "hardlink"
	}
	if protectSource && m == "move" {
		m = "hardlink"
	}
	switch m {
	case "copy":
		return true
	case "softlink":
		return false
	case "move", "hardlink":
		return isCrossDeviceTransfer(srcPath, targetPath)
	default:
		return false
	}
}

// pathDeviceIDFunc resolves the backing filesystem device ID for path (walking up to the
// closest existing ancestor directory). Overridable in unit tests to simulate cross-device transfers.
var pathDeviceIDFunc = defaultPathDeviceID

func defaultPathDeviceID(path string) (uint64, bool) {
	clean := filepath.Clean(strings.TrimSpace(path))
	if clean == "" || clean == "." {
		return 0, false
	}
	if abs, err := filepath.Abs(clean); err == nil {
		clean = filepath.Clean(abs)
	}
	cur := clean
	for cur != "" && cur != "." {
		if u, err := storage.StatFS(cur); err == nil && u.DeviceID != 0 {
			return u.DeviceID, true
		}
		if _, dev, _, _, _, err := storage.FileLinkInfo(cur); err == nil && dev != 0 {
			return dev, true
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			break
		}
		cur = parent
	}
	return 0, false
}

func isCrossDeviceTransfer(srcPath, targetPath string) bool {
	srcDev, srcOK := pathDeviceIDFunc(srcPath)
	dstDev, dstOK := pathDeviceIDFunc(targetPath)
	if !srcOK || !dstOK {
		return false
	}
	return srcDev != dstDev
}

// ActiveRuns returns the number of currently executing organize operations (qB sync, dir sync, or AI organize).
func (s *Service) ActiveRuns() int {
	if s == nil {
		return 0
	}
	n := int(s.activeRuns.Load())
	if n < 0 {
		return 0
	}
	return n
}

func (s *Service) now() time.Time {
	if s != nil && s.nowFunc != nil {
		return s.nowFunc()
	}
	return time.Now()
}

// NewService constructs an Emby-aware organizer service.
func NewService(
	cfgMgr *config.Manager,
	st *store.Store,
	aiAnalyzer *ai.Analyzer,
	embyClient EmbyProvider,
	qbProv QBProvider,
) *Service {
	if aiAnalyzer == nil {
		aiAnalyzer = ai.NewAnalyzer(cfgMgr, st)
	}
	return &Service{
		cfgMgr: cfgMgr,
		st:     st,
		ai:     aiAnalyzer,
		emby:   embyClient,
		qb:     qbProv,
	}
}

const (
	organizeRecordBatchSize      = 100
	maxTargetedEmbyRefreshes     = 10
	episodicMinFileSizeCapBytes  = 20 * 1024 * 1024 // 20 MiB cap for TV/Anime episodic videos (e.g. 15-min H.265 anime)
	subscribedEpisodicMinSizeCap = 10 * 1024 * 1024 // 10 MiB cap for explicitly subscribed TV/Anime episodes
	shortEpisodePackMinSizeCap   = 256 * 1024       // 256 KiB cap for multi-episode short-drama / mini-anime packs
	multiEpisodePackThreshold    = 5                // minimum episodic video files in a dir/task to qualify as an episodic pack
	circuitOpenErrMsg            = "目标磁盘空间已超过安全阈值且熔断保护开启，请先释放空间"
)

var (
	reEpisodicFileHint = regexp.MustCompile(`(?i)(?:^|[\s._\-\[\(（【：:])(?:S\d{1,2}[\s._\-]*EP?\d{1,4}|EP[\s._\-]*\d{1,4}|E\d{2,4}|Episode[\s._\-]*\d{1,4}|\d{1,2}x\d{2,4})(?:$|[\s._\-\]\)）】vV])|第\s*[零一二两三四五六七八九十百\d]+\s*[集话話]`)
	reSeasonDirHint    = regexp.MustCompile(`(?i)(?:^|[^a-zA-Z0-9])(?:Season[\s._\-]*\d{1,2}(?:\s*[-~～]\s*\d{1,2})?|S\d{1,2}(?:\s*[-~～]\s*S?\d{1,2})?|EP?\d{1,4}\s*[-~～]\s*EP?\d{1,4})(?:$|[^a-zA-Z0-9])|第\s*[零一二两三四五六七八九十百\d]+(?:\s*[-~～到至]\s*[零一二两三四五六七八九十百\d]+)?\s*[季部集话話]|全\s*\d+\s*[集话話]`)

	genericOrNonShowParentDirs = map[string]bool{
		"": true, ".": true, "..": true, "/": true, "\\": true,
		"downloads": true, "download": true, "nastools": true, "velabox": true,
		"unknown": true, "movies": true, "movie": true, "tv": true, "tvshows": true,
		"anime": true, "media": true, "complete": true, "completed": true,
		"finished": true, "incoming": true, "brush": true, "pt": true,
		"video": true, "videos": true, "temp": true, "tmp": true,
		"bdmv": true, "stream": true, "playlist": true, "certificate": true,
		"video_ts": true, "audio_ts": true,
		"sample": true, "samples": true, "extras": true, "extra": true,
		"featurette": true, "featurettes": true, "trailer": true, "trailers": true,
		"bonus": true, "menu": true, "menus": true,
	}

	nonShowParentDirKeywords = []string{
		"教育", "教学", "课程", "课件", "习题", "音频",
		"sample", "samples", "extras", "featurettes", "trailers", "bonus",
		"花絮", "特典", "预告", "样片", "宣传片",
	}

	// readDirPackFunc wraps os.ReadDir so unit tests can assert lazy cached pack-dir inspection.
	readDirPackFunc = os.ReadDir
)

func isNumericEpisodeStem(filePath string) bool {
	base := filepath.Base(filePath)
	stem := strings.TrimSpace(strings.TrimSuffix(base, filepath.Ext(base)))
	if len(stem) == 0 || len(stem) > 4 {
		return false
	}
	n := 0
	for i := 0; i < len(stem); i++ {
		c := stem[i]
		if c < '0' || c > '9' {
			return false
		}
		n = n*10 + int(c-'0')
	}
	return n >= 1 && n <= 1899
}

func isShowOrSeasonParentDir(filePath string) bool {
	dir := filepath.Dir(filepath.Clean(filePath))
	parent := strings.TrimSpace(filepath.Base(dir))
	if parent == "" || parent == "." || parent == ".." || parent == string(filepath.Separator) {
		return false
	}
	lower := strings.ToLower(parent)
	if genericOrNonShowParentDirs[lower] {
		return false
	}
	for _, kw := range nonShowParentDirKeywords {
		if strings.Contains(lower, kw) {
			return false
		}
	}
	return true
}

func isEpisodicFilePath(filePath string) bool {
	if reEpisodicFileHint.MatchString(filepath.Base(filePath)) {
		return true
	}
	if !isNumericEpisodeStem(filePath) {
		return false
	}
	dir := filepath.Dir(filepath.Clean(filePath))
	parent := strings.TrimSpace(filepath.Base(dir))
	if parent == "" || parent == "." || parent == ".." || parent == string(filepath.Separator) {
		return false
	}
	return reSeasonDirHint.MatchString(parent)
}

func isEpisodicPackFile(filePath string) bool {
	if reEpisodicFileHint.MatchString(filepath.Base(filePath)) {
		return true
	}
	return isNumericEpisodeStem(filePath) && isShowOrSeasonParentDir(filePath)
}

func qualifiesAsEpisodicPack(episodicCount, totalCount int) bool {
	return episodicCount >= multiEpisodePackThreshold && episodicCount*2 > totalCount
}

func shortEpisodePackMinBytes(minBytes int64) int64 {
	if minBytes <= 0 {
		return 0
	}
	if minBytes > shortEpisodePackMinSizeCap {
		return shortEpisodePackMinSizeCap
	}
	return minBytes
}

func isShortEpisodePackDir(dir string, ignoreMatch *ignoreMatcher, cache map[string]bool) bool {
	cleanDir := filepath.Clean(strings.TrimSpace(dir))
	if cleanDir == "" || cleanDir == "." {
		return false
	}
	if cache != nil {
		if ok, cached := cache[cleanDir]; cached {
			return ok
		}
	}
	entries, err := readDirPackFunc(cleanDir)
	if err != nil {
		if cache != nil {
			cache[cleanDir] = false
		}
		return false
	}
	totalVideos := 0
	episodicVideos := 0
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		ft := e.Type()
		if ft&os.ModeSymlink != 0 || (ft != 0 && !ft.IsRegular()) {
			continue
		}
		fullPath := filepath.Join(cleanDir, e.Name())
		if !IsVideoFile(fullPath) {
			continue
		}
		if ignoreMatch != nil && ignoreMatch.matchFile(fullPath) {
			continue
		}
		totalVideos++
		if isEpisodicPackFile(fullPath) {
			episodicVideos++
		}
	}
	isPack := qualifiesAsEpisodicPack(episodicVideos, totalVideos)
	if cache != nil {
		cache[cleanDir] = isPack
	}
	return isPack
}

func effectiveDirWalkMinFileBytes(minBytes, fileSize int64, filePath string, ignoreMatch *ignoreMatcher, packDirCache map[string]bool) int64 {
	fileMinBytes := effectiveMinFileBytes(minBytes, filePath, "", false)
	if fileMinBytes > 0 && fileSize < fileMinBytes {
		packMinBytes := shortEpisodePackMinBytes(minBytes)
		if fileSize >= packMinBytes && isEpisodicPackFile(filePath) && isShortEpisodePackDir(filepath.Dir(filePath), ignoreMatch, packDirCache) {
			return packMinBytes
		}
	}
	return fileMinBytes
}

func formatThresholdBytes(bytes int64) string {
	const mb = int64(1024 * 1024)
	if bytes >= mb {
		if bytes%mb == 0 {
			return fmt.Sprintf("%dMB", bytes/mb)
		}
		return fmt.Sprintf("%.1fMB", float64(bytes)/float64(mb))
	}
	if bytes >= 1024 {
		return fmt.Sprintf("%dKB", bytes/1024)
	}
	return fmt.Sprintf("%dB", bytes)
}

func formatSkippedFileSize(bytes, threshold int64) string {
	const mb = int64(1024 * 1024)
	if threshold > 0 && threshold < mb && bytes < mb {
		return fmt.Sprintf("%.1fKB", float64(bytes)/1024)
	}
	return fmt.Sprintf("%.1fMB", float64(bytes)/float64(mb))
}

// effectiveMinFileBytes applies cfg.Organizer.MinFileSizeMB while preventing normal short
// TV/Anime episodes (e.g. 45-70MB 1080p H.265 Chinese anime episodes) from being silently
// dropped by a movie-oriented 150MB threshold.
func effectiveMinFileBytes(minBytes int64, filePath string, taskMediaType model.MediaType, isSubscribed bool) int64 {
	if minBytes <= 0 {
		return 0
	}
	isEpisodic := taskMediaType == model.MediaTypeAnime ||
		taskMediaType == model.MediaTypeTV ||
		(taskMediaType != model.MediaTypeMovie && isEpisodicFilePath(filePath))
	if !isEpisodic {
		return minBytes
	}
	capBytes := int64(episodicMinFileSizeCapBytes)
	if isSubscribed {
		capBytes = int64(subscribedEpisodicMinSizeCap)
	}
	if minBytes > capBytes {
		return capBytes
	}
	return minBytes
}

type tryMediaRefresher interface {
	TryRefreshByMedia(ctx context.Context, mediaType model.MediaType, title, year string) (bool, error)
}

type itemRefresher interface {
	RefreshItem(ctx context.Context, itemID string) error
}

// dirEntryInfoFunc wraps fs.DirEntry.Info so unit tests can assert zero lstat syscalls
// on already-organized files during WalkDir scans.
var dirEntryInfoFunc = func(d fs.DirEntry) (fs.FileInfo, error) {
	return d.Info()
}

type refreshTarget struct {
	itemID    string
	mediaType model.MediaType
	title     string
	year      string
}

type organizeContext struct {
	embyItems  []model.EmbyItem
	embyIdx    *ai.EmbyIndex
	plannerIdx *PlannerIndex
	activeSubs []model.Subscription
	aiSubIdx   *ai.SubIndex
	subIdx     *subReconcileIndex
}

type organizedSourceCache struct {
	st       *store.Store
	prefix   string
	loaded   bool
	fallback bool
	set      map[string]struct{}
}

func (c *organizedSourceCache) has(path string) bool {
	if c == nil || c.st == nil {
		return false
	}
	if !c.loaded {
		c.loaded = true
		set, err := c.st.ListOrganizedSources(c.prefix)
		if err != nil {
			c.fallback = true
		} else {
			c.set = set
		}
	}
	if c.fallback {
		already, _ := c.st.HasOrganizedSource(path)
		return already
	}
	_, ok := c.set[path]
	return ok
}

func (c *organizedSourceCache) add(path string) {
	if c == nil || path == "" || !c.loaded || c.fallback {
		return
	}
	if c.set == nil {
		c.set = make(map[string]struct{})
	}
	c.set[path] = struct{}{}
}

func organizedPrefixForDir(dir string) string {
	clean := filepath.Clean(strings.TrimSpace(dir))
	if clean == "" || clean == "." {
		return ""
	}
	sep := string(filepath.Separator)
	if !strings.HasSuffix(clean, sep) {
		clean += sep
	}
	return clean
}

type bufferedOrganizeRecord struct {
	summaryIdx int
	rec        *model.OrganizeRecord
}

type organizeRecordBuffer struct {
	st  *store.Store
	buf []bufferedOrganizeRecord
}

func (b *organizeRecordBuffer) add(summary *model.OrganizeRunSummary, rec model.OrganizeRecord, persist bool) {
	summary.Records = append(summary.Records, rec)
	switch rec.Status {
	case "success":
		applog.Infof("organizer", "整理成功: %s -> %s (%s)", filepath.Base(rec.SourcePath), rec.TargetPath, rec.TransferMode)
	case "failed":
		applog.Errorf("organizer", "整理失败: %s — %s", filepath.Base(rec.SourcePath), rec.Message)
	case "unknown":
		applog.Warnf("organizer", "整理未识别: %s — %s", filepath.Base(rec.SourcePath), rec.Message)
	}
	if !persist || b == nil || b.st == nil {
		return
	}
	cp := rec
	b.buf = append(b.buf, bufferedOrganizeRecord{
		summaryIdx: len(summary.Records) - 1,
		rec:        &cp,
	})
	if len(b.buf) >= organizeRecordBatchSize {
		b.flush(summary)
	}
}

func (b *organizeRecordBuffer) flush(summary *model.OrganizeRunSummary) {
	if b == nil || b.st == nil || len(b.buf) == 0 {
		return
	}
	ptrs := make([]*model.OrganizeRecord, len(b.buf))
	for i := range b.buf {
		ptrs[i] = b.buf[i].rec
	}
	if err := b.st.AddOrganizeRecordsBatch(ptrs); err == nil && summary != nil {
		for _, item := range b.buf {
			if item.summaryIdx >= 0 && item.summaryIdx < len(summary.Records) {
				summary.Records[item.summaryIdx].ID = item.rec.ID
			}
		}
	}
	b.buf = b.buf[:0]
}

// AnalyzePreview runs AI/heuristic identification and plans the Emby target path without touching disk.
func (s *Service) AnalyzePreview(ctx context.Context, filename, parentDir string) (model.AIAnalysisResult, string, error) {
	cfg := s.getConfig()
	orgCtx := s.loadContext(cfg, true)

	analysis, aiErr := s.ai.AnalyzeWithIndexes(ctx, filename, parentDir, orgCtx.embyIdx, orgCtx.aiSubIdx)
	if !analysis.IsMedia {
		return analysis, "", aiErr
	}

	ext := filepath.Ext(strings.TrimSpace(filename))
	if ext == "" {
		ext = ".mkv"
	}
	targetPath, secCat, planErr := PlanTargetPathWithIndex(cfg.Organizer, analysis, ext, orgCtx.plannerIdx)
	if planErr != nil {
		if aiErr != nil {
			return analysis, "", fmt.Errorf("%w (ai error: %v)", planErr, aiErr)
		}
		return analysis, "", planErr
	}
	if secCat != "" && analysis.SecondaryCategory == "" {
		analysis.SecondaryCategory = secCat
	}
	if aiErr != nil {
		note := fmt.Sprintf("AI降级(%v)", aiErr)
		if strings.TrimSpace(analysis.Reason) == "" {
			analysis.Reason = note
		} else {
			analysis.Reason = analysis.Reason + "; " + note
		}
	}
	return analysis, targetPath, nil
}

// SyncCompletedDownloads organizes completed unorganized qBittorrent downloads into Emby folders
// while strictly protecting seeding source files (protectSource=true).
func (s *Service) SyncCompletedDownloads(ctx context.Context, dryRun bool) (*model.OrganizeRunSummary, error) {
	if s.st == nil {
		return nil, errors.New("organizer: store is nil")
	}
	s.syncDownloadsMu.Lock()
	defer s.syncDownloadsMu.Unlock()
	s.activeRuns.Add(1)
	defer s.activeRuns.Add(-1)

	cfg := s.getConfig()
	dryRun = dryRun || cfg.Organizer.DryRun
	runNow := s.now()
	summary := &model.OrganizeRunSummary{
		RunID:     newRunID(),
		Trigger:   "qb_completed",
		DryRun:    dryRun,
		StartedAt: runNow,
	}

	tasks, err := s.st.ListUnorganizedCompletedDownloads()
	if err != nil {
		return nil, fmt.Errorf("organizer: list completed downloads: %w", err)
	}
	if len(tasks) == 0 {
		summary.FinishedAt = s.now()
		return summary, nil
	}

	if !dryRun {
		s.ensureSpaceBeforeOrganize(ctx, cfg.Organizer)
	}

	var orgCtx *organizeContext
	ensureContext := func() *organizeContext {
		if orgCtx == nil {
			orgCtx = s.loadContext(cfg, false)
		}
		return orgCtx
	}

	ignoreMatch := newIgnoreMatcher(cfg.Organizer.IgnoredPaths, cfg.Organizer.IgnoredFiles, nil)
	organizedThisRun := make(map[string]struct{})
	pendingSubReconciles := make(map[int64][]int)
	sidecarCache := NewSidecarCache()
	recBuf := &organizeRecordBuffer{st: s.st}
	failBuf := &organizeFailureBuffer{st: s.st}
	defer func() {
		recBuf.flush(summary)
		failBuf.flush()
		s.flushPendingSubReconciles(pendingSubReconciles)
	}()

	minBytes := cfg.Organizer.MinFileSizeMB * 1024 * 1024
	if minBytes < 0 {
		minBytes = 0
	}

	type eligibleDownloadFile struct {
		path string
		size int64
	}

	var refreshTargets []refreshTarget
	for _, task := range tasks {
		if ctx.Err() != nil {
			break
		}

		// Defensively skip brush torrents so brush traffic is never organized into Emby.
		if strings.EqualFold(strings.TrimSpace(task.Source), "brush") {
			if !dryRun {
				_ = s.st.MarkDownloadOrganized(task.Hash, true, "skipped: brush torrent")
			}
			summary.Skipped++
			continue
		}

		// Skip tasks whose automatic retries are exhausted (permanent failure or >= MaxOrganizeAutoRetries)
		// or still within their exponential backoff cooldown window.
		if isTaskAutoRetrySkipped(task, runNow) {
			summary.Skipped++
			continue
		}

		files, resolveErr := s.resolveDownloadFiles(ctx, task)
		if resolveErr != nil && len(files) == 0 {
			if !dryRun {
				if IsPermanentOrganizeError(resolveErr) {
					_ = s.st.RecordDownloadOrganizeFailure(task.Hash, resolveErr.Error(), MaxOrganizeAutoRetries, time.Time{})
				} else {
					nextCount := task.OrganizeRetryCount + 1
					var nextRetry time.Time
					if nextCount < MaxOrganizeAutoRetries {
						if delay := organizeRetryBackoff(nextCount); delay > 0 {
							nextRetry = runNow.Add(delay)
						}
					}
					_ = s.st.RecordDownloadOrganizeFailure(task.Hash, resolveErr.Error(), nextCount, nextRetry)
				}
			}
			summary.Failed++
			continue
		}

		isSubscribedTask := strings.EqualFold(strings.TrimSpace(task.Source), "subscribe")
		isExplicitTask := isSubscribedTask || strings.EqualFold(strings.TrimSpace(task.Source), "manual")

		type dirPackStat struct {
			total    int
			episodic int
		}
		type candidateDownloadFile struct {
			rf         resolvedDownloadFile
			dir        string
			isEpisodic bool
		}
		candidates := make([]candidateDownloadFile, 0, len(files))
		dirStats := make(map[string]dirPackStat)
		taskTotalVideos := 0
		taskEpisodicVideos := 0
		for _, rf := range files {
			if ctx.Err() != nil {
				break
			}
			srcFile := rf.path
			if !IsVideoFile(srcFile) {
				continue
			}
			// Explicit subscription/manual tasks may claim pre-downloaded brush torrents whose files
			// live under an ignored path (e.g. /downloads/brush); still enforce filename keyword filters
			// (sample/trailer/ncop/nced) while exempting directory-level ignored_paths.
			if isExplicitTask {
				if ignoreMatch.matchFilename(srcFile) {
					continue
				}
			} else if ignoreMatch.matchFile(srcFile) {
				continue
			}
			dir := filepath.Dir(srcFile)
			epFile := isEpisodicPackFile(srcFile)
			candidates = append(candidates, candidateDownloadFile{
				rf:         rf,
				dir:        dir,
				isEpisodic: epFile,
			})
			taskTotalVideos++
			ds := dirStats[dir]
			ds.total++
			if epFile {
				taskEpisodicVideos++
				ds.episodic++
			}
			dirStats[dir] = ds
		}

		taskIsEpisodicPack := qualifiesAsEpisodicPack(taskEpisodicVideos, taskTotalVideos)
		packDirs := make(map[string]bool, len(dirStats))
		for dir, ds := range dirStats {
			if qualifiesAsEpisodicPack(ds.episodic, ds.total) {
				packDirs[dir] = true
			}
		}

		eligible := make([]eligibleDownloadFile, 0, len(candidates))
		checkPaths := make([]string, 0, len(candidates))
		skippedSmallCount := 0
		var largestSmallSize int64
		var largestSmallPath string
		var largestSmallThreshold int64
		for _, cand := range candidates {
			if ctx.Err() != nil {
				break
			}
			srcFile := cand.rf.path
			fileSize := cand.rf.size
			if !cand.rf.hasSize {
				fi, statErr := os.Stat(srcFile)
				if statErr != nil || !fi.Mode().IsRegular() {
					continue
				}
				fileSize = fi.Size()
			}
			var fileMinBytes int64
			if cand.isEpisodic && (taskIsEpisodicPack || packDirs[cand.dir]) {
				fileMinBytes = shortEpisodePackMinBytes(minBytes)
			} else {
				fileMinBytes = effectiveMinFileBytes(minBytes, srcFile, task.MediaType, isSubscribedTask)
			}
			if fileMinBytes > 0 && fileSize < fileMinBytes {
				skippedSmallCount++
				if fileSize > largestSmallSize || largestSmallPath == "" {
					largestSmallSize = fileSize
					largestSmallPath = srcFile
					largestSmallThreshold = fileMinBytes
				}
				continue
			}
			eligible = append(eligible, eligibleDownloadFile{path: srcFile, size: fileSize})
			if _, ok := organizedThisRun[srcFile]; !ok {
				checkPaths = append(checkPaths, srcFile)
			}
		}

		var organizedSet map[string]struct{}
		var failedMap map[string]model.OrganizeFailure
		var batchFallback bool
		if ctx.Err() == nil && len(checkPaths) > 0 {
			var batchErr error
			organizedSet, batchErr = s.st.HasOrganizedSourcesBatch(checkPaths)
			if batchErr != nil {
				batchFallback = true
			}
			failedMap, _ = s.st.GetOrganizeFailuresBatch(checkPaths)
		}

		taskRetryableFailures := 0
		taskPermanentFailures := 0
		hasCoolingDownFailed := false
		hasExhaustedFailed := false
		var earliestCoolingRetry time.Time
		taskHandled := 0
		var firstErrMsg string
		var firstBlockedErrMsg string

		for _, ef := range eligible {
			if ctx.Err() != nil {
				break
			}
			srcFile := ef.path
			fileSize := ef.size

			summary.Scanned++

			alreadyOrganized := false
			if _, ok := organizedThisRun[srcFile]; ok {
				alreadyOrganized = true
			} else if batchFallback {
				alreadyOrganized, _ = s.st.HasOrganizedSource(srcFile)
			} else if _, ok := organizedSet[srcFile]; ok {
				alreadyOrganized = true
			}
			if alreadyOrganized {
				summary.Skipped++
				taskHandled++
				continue
			}

			prevFail, hasPrevFail := failedMap[srcFile]
			if hasPrevFail && isFailureRetryBlocked(prevFail, runNow) {
				summary.Skipped++
				if isFailureExhausted(prevFail) {
					hasExhaustedFailed = true
				} else {
					hasCoolingDownFailed = true
					if earliestCoolingRetry.IsZero() || (!prevFail.NextRetryAt.IsZero() && prevFail.NextRetryAt.Before(earliestCoolingRetry)) {
						earliestCoolingRetry = prevFail.NextRetryAt
					}
				}
				if firstBlockedErrMsg == "" && prevFail.Message != "" {
					firstBlockedErrMsg = prevFail.Message
				}
				continue
			}

			octx := ensureContext()
			filename := filepath.Base(srcFile)
			parentDir := effectiveParentDir(srcFile)
			analysis, aiErr := s.ai.AnalyzeWithIndexes(ctx, filename, parentDir, octx.embyIdx, octx.aiSubIdx)
			if analysis.UsedAI {
				summary.AICalls++
			}
			applyDownloadTaskHints(&analysis, task)

			if !analysis.IsMedia {
				summary.Skipped++
				continue
			}

			targetPath, secCat, matchedEmbyID, planErr := planTargetPathWithIndex(cfg.Organizer, analysis, filepath.Ext(srcFile), octx.plannerIdx)
			if planErr != nil {
				rec := buildOrganizeRecord(summary.RunID, "qb", task.Hash, srcFile, "", cfg.Organizer.TransferMode, analysis, secCat, "unknown", planErr.Error(), fileSize)
				if aiErr != nil {
					rec.Message = rec.Message + "; ai: " + aiErr.Error()
				}
				recBuf.add(summary, rec, !dryRun)
				perm := aiErr == nil
				failState := nextFileFailureState(prevFail, hasPrevFail, srcFile, "qb", task.Hash, "unknown", rec.Message, perm, runNow)
				failBuf.record(failState, !dryRun)
				if perm || isFailureExhausted(failState) {
					taskPermanentFailures++
				} else {
					taskRetryableFailures++
				}
				summary.Unknown++
				if firstErrMsg == "" {
					firstErrMsg = rec.Message
				}
				continue
			}

			if dryRun {
				mode := effectiveProtectedMode(cfg.Organizer.TransferMode)
				rec := buildOrganizeRecord(summary.RunID, "qb", task.Hash, srcFile, targetPath, mode, analysis, secCat, "dry_run", "dry run planned", fileSize)
				recBuf.add(summary, rec, false)
				summary.Organized++
				taskHandled++
				continue
			}

			if s.shouldSkipForCircuitOpen(srcFile, targetPath, cfg.Organizer.TransferMode, true) {
				rec := buildOrganizeRecord(summary.RunID, "qb", task.Hash, srcFile, targetPath, cfg.Organizer.TransferMode, analysis, secCat, "failed", circuitOpenErrMsg, fileSize)
				recBuf.add(summary, rec, true)
				failState := nextFileFailureState(prevFail, hasPrevFail, srcFile, "qb", task.Hash, "failed", circuitOpenErrMsg, false, runNow)
				failBuf.record(failState, true)
				taskRetryableFailures++
				summary.Failed++
				if firstErrMsg == "" {
					firstErrMsg = circuitOpenErrMsg
				}
				continue
			}

			// ALWAYS protect seeding sources for qBittorrent downloads!
			actualMode, status, tErr := TransferFile(srcFile, targetPath, cfg.Organizer.TransferMode, true)
			if tErr != nil {
				rec := buildOrganizeRecord(summary.RunID, "qb", task.Hash, srcFile, targetPath, cfg.Organizer.TransferMode, analysis, secCat, "failed", tErr.Error(), fileSize)
				recBuf.add(summary, rec, true)
				perm := IsPermanentOrganizeError(tErr)
				failState := nextFileFailureState(prevFail, hasPrevFail, srcFile, "qb", task.Hash, "failed", tErr.Error(), perm, runNow)
				failBuf.record(failState, true)
				if perm || isFailureExhausted(failState) {
					taskPermanentFailures++
				} else {
					taskRetryableFailures++
				}
				summary.Failed++
				if firstErrMsg == "" {
					firstErrMsg = tErr.Error()
				}
				continue
			}

			sidecarMode := actualMode
			if sidecarMode == "exists" || sidecarMode == "" {
				sidecarMode = effectiveProtectedMode(cfg.Organizer.TransferMode)
			}
			_, _ = TransferSidecarsCached(srcFile, targetPath, sidecarMode, true, sidecarCache)

			msg := "organized into media library"
			if status == "skipped" {
				msg = "identical target already exists"
			}
			rec := buildOrganizeRecord(summary.RunID, "qb", task.Hash, srcFile, targetPath, actualMode, analysis, secCat, status, msg, fileSize)
			recBuf.add(summary, rec, true)

			if status == "success" || (status == "skipped" && actualMode == "exists") {
				organizedThisRun[srcFile] = struct{}{}
				if hasPrevFail {
					failBuf.clear(srcFile, true)
				}
			}
			if status == "success" {
				summary.Organized++
				s.notifyMediaIndexed(ctx, rec, analysis)
				refreshTargets = append(refreshTargets, refreshTarget{
					itemID:    matchedEmbyID,
					mediaType: analysis.MediaType,
					title:     analysis.Title,
					year:      analysis.Year,
				})
			} else {
				summary.Skipped++
			}
			taskHandled++
			s.reconcileSubscriptionsDeferred(analysis, octx.subIdx, pendingSubReconciles)
		}

		if !dryRun && ctx.Err() == nil {
			if taskRetryableFailures > 0 {
				nextCount := task.OrganizeRetryCount + 1
				var nextRetry time.Time
				if nextCount < MaxOrganizeAutoRetries {
					if delay := organizeRetryBackoff(nextCount); delay > 0 {
						nextRetry = runNow.Add(delay)
					}
				}
				if hasCoolingDownFailed && !earliestCoolingRetry.IsZero() && (nextRetry.IsZero() || earliestCoolingRetry.Before(nextRetry)) {
					if nextCount >= MaxOrganizeAutoRetries {
						nextCount = MaxOrganizeAutoRetries - 1
					}
					nextRetry = earliestCoolingRetry
				}
				_ = s.st.RecordDownloadOrganizeFailure(task.Hash, firstErrMsg, nextCount, nextRetry)
			} else if taskPermanentFailures > 0 {
				if hasCoolingDownFailed && !earliestCoolingRetry.IsZero() {
					rc := task.OrganizeRetryCount
					if rc < 1 {
						rc = 1
					}
					if rc >= MaxOrganizeAutoRetries {
						rc = MaxOrganizeAutoRetries - 1
					}
					_ = s.st.RecordDownloadOrganizeFailure(task.Hash, firstErrMsg, rc, earliestCoolingRetry)
				} else {
					_ = s.st.RecordDownloadOrganizeFailure(task.Hash, firstErrMsg, MaxOrganizeAutoRetries, time.Time{})
				}
			} else if hasCoolingDownFailed {
				errMsg := firstBlockedErrMsg
				if errMsg == "" {
					errMsg = task.OrganizeError
				}
				rc := task.OrganizeRetryCount
				if rc < 1 {
					rc = 1
				}
				if rc >= MaxOrganizeAutoRetries {
					rc = MaxOrganizeAutoRetries - 1
				}
				_ = s.st.RecordDownloadOrganizeFailure(task.Hash, errMsg, rc, earliestCoolingRetry)
			} else if hasExhaustedFailed {
				errMsg := firstBlockedErrMsg
				if errMsg == "" {
					errMsg = task.OrganizeError
				}
				_ = s.st.RecordDownloadOrganizeFailure(task.Hash, errMsg, MaxOrganizeAutoRetries, time.Time{})
			} else if taskHandled > 0 {
				_ = s.st.MarkDownloadOrganized(task.Hash, true, "")
				_ = s.st.MarkSubscriptionDownloadStatusByHash(task.Hash, "organized", runNow)
			} else {
				skipMsg := "skipped: no eligible media files"
				if skippedSmallCount > 0 {
					effMinBytes := largestSmallThreshold
					if effMinBytes <= 0 {
						effMinBytes = effectiveMinFileBytes(minBytes, largestSmallPath, task.MediaType, isSubscribedTask)
					}
					skipMsg = fmt.Sprintf("已跳过：%d 个视频文件均小于最小整理阈值 (%s，最大 %s)",
						skippedSmallCount, formatThresholdBytes(effMinBytes), formatSkippedFileSize(largestSmallSize, effMinBytes))
					if largestSmallPath != "" {
						rec := model.OrganizeRecord{
							RunID:        summary.RunID,
							SourceType:   "qb",
							TorrentHash:  task.Hash,
							SourcePath:   largestSmallPath,
							TransferMode: cfg.Organizer.TransferMode,
							MediaType:    task.MediaType,
							Title:        task.Title,
							Year:         task.Year,
							TMDBID:       task.TMDBID,
							Season:       task.Season,
							Status:       "skipped",
							Message:      skipMsg,
							FileSize:     largestSmallSize,
							CreatedAt:    runNow,
						}
						recBuf.add(summary, rec, true)
					}
					summary.Skipped++
				}
				_ = s.st.MarkDownloadOrganized(task.Hash, true, skipMsg)
			}
		}
	}

	recBuf.flush(summary)
	failBuf.flush()
	s.flushPendingSubReconciles(pendingSubReconciles)

	if cfg.Emby.Enabled && cfg.Emby.AutoRefresh && !dryRun && len(refreshTargets) > 0 {
		summary.EmbyRefreshed = s.refreshEmbyTargets(ctx, refreshTargets)
	}

	summary.FinishedAt = s.now()
	logOrganizeRunSummary("qB 下载完成整理", summary, nil)
	return summary, nil
}

func logOrganizeRunSummary(label string, summary *model.OrganizeRunSummary, runErr error) {
	if runErr != nil {
		applog.Errorf("organizer", "%s 异常: %v", label, runErr)
		return
	}
	if summary == nil {
		return
	}
	dryTag := ""
	if summary.DryRun {
		dryTag = "（演练）"
	}
	if summary.Failed > 0 {
		applog.Warnf("organizer", "%s%s 完成含失败: 成功 %d / 失败 %d / 未识别 %d / 跳过 %d / 隔离 %d / AI %d",
			label, dryTag, summary.Organized, summary.Failed, summary.Unknown, summary.Skipped, summary.Quarantined, summary.AICalls)
	} else if summary.Organized > 0 || summary.Unknown > 0 || summary.Quarantined > 0 || summary.Trigger == "ai_organize" {
		applog.Infof("organizer", "%s%s 完成: 成功 %d / 未识别 %d / 跳过 %d / 隔离 %d / AI %d",
			label, dryTag, summary.Organized, summary.Unknown, summary.Skipped, summary.Quarantined, summary.AICalls)
	} else if summary.Skipped > 0 {
		applog.Debugf("organizer", "%s%s 完成: 跳过 %d 项（无新增整理）", label, dryTag, summary.Skipped)
	}
}

// SyncDirectories walks configured SyncDirs (matching syncDirID or all enabled) and organizes new video files.
func (s *Service) SyncDirectories(ctx context.Context, syncDirID string, dryRun bool) (*model.OrganizeRunSummary, error) {
	if s.st == nil {
		return nil, errors.New("organizer: store is nil")
	}
	s.syncDirsMu.Lock()
	defer s.syncDirsMu.Unlock()
	s.activeRuns.Add(1)
	defer s.activeRuns.Add(-1)

	cfg := s.getConfig()
	dryRun = dryRun || cfg.Organizer.DryRun
	runNow := s.now()
	summary := &model.OrganizeRunSummary{
		RunID:     newRunID(),
		Trigger:   "dir_sync",
		DryRun:    dryRun,
		StartedAt: runNow,
	}

	var dirs []config.SyncDirConfig
	for _, sd := range cfg.Organizer.SyncDirs {
		if syncDirID != "" {
			if sd.ID == syncDirID {
				dirs = append(dirs, sd)
				break
			}
		} else if sd.Enabled {
			dirs = append(dirs, sd)
		}
	}
	if syncDirID != "" && len(dirs) == 0 {
		return nil, fmt.Errorf("organizer: sync directory %q not found", syncDirID)
	}
	if len(dirs) == 0 {
		summary.FinishedAt = s.now()
		return summary, nil
	}

	if !dryRun {
		var extraTargets []string
		for _, sd := range dirs {
			if td := strings.TrimSpace(sd.TargetDir); td != "" {
				extraTargets = append(extraTargets, td)
			}
		}
		s.ensureSpaceBeforeOrganize(ctx, cfg.Organizer, extraTargets...)
	}

	var orgCtx *organizeContext
	ensureContext := func() *organizeContext {
		if orgCtx == nil {
			orgCtx = s.loadContext(cfg, false)
		}
		return orgCtx
	}

	pendingSubReconciles := make(map[int64][]int)
	sidecarCache := NewSidecarCache()
	recBuf := &organizeRecordBuffer{st: s.st}
	failBuf := &organizeFailureBuffer{st: s.st}
	defer func() {
		recBuf.flush(summary)
		failBuf.flush()
		s.flushPendingSubReconciles(pendingSubReconciles)
	}()

	minBytes := cfg.Organizer.MinFileSizeMB * 1024 * 1024
	if minBytes < 0 {
		minBytes = 0
	}

	var refreshTargets []refreshTarget
	for _, sd := range dirs {
		if ctx.Err() != nil {
			break
		}
		if strings.TrimSpace(sd.SourceDir) == "" {
			continue
		}
		planCfg := resolveSyncDirPlanConfig(cfg.Organizer, sd.TargetDir)
		dirPrefix := organizedPrefixForDir(sd.SourceDir)
		orgCache := &organizedSourceCache{st: s.st, prefix: dirPrefix}
		failCache := &organizeFailureCache{st: s.st, prefix: dirPrefix}
		ignoreMatch := newIgnoreMatcher(cfg.Organizer.IgnoredPaths, cfg.Organizer.IgnoredFiles, sd.IgnoredKeywords)
		packDirCache := make(map[string]bool)

		mode := strings.TrimSpace(sd.Mode)
		if mode == "" {
			mode = cfg.Organizer.TransferMode
		}
		protectSource := !strings.EqualFold(mode, "move")

		walkErr := filepath.WalkDir(sd.SourceDir, func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return nil
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if d.IsDir() {
				name := d.Name()
				if (path != sd.SourceDir && (strings.HasPrefix(name, ".") || name == cfg.Organizer.QuarantineDir)) || ignoreMatch.matchDir(path) {
					return filepath.SkipDir
				}
				return nil
			}
			ft := d.Type()
			if ft&os.ModeSymlink != 0 || (ft != 0 && !ft.IsRegular()) {
				return nil
			}
			if !IsVideoFile(path) {
				return nil
			}
			if ignoreMatch.matchFile(path) {
				return nil
			}
			if orgCache.has(path) {
				summary.Scanned++
				summary.Skipped++
				return nil
			}
			prevFail, hasPrevFail := failCache.get(path)
			if hasPrevFail && isFailureRetryBlocked(prevFail, runNow) {
				summary.Scanned++
				summary.Skipped++
				return nil
			}
			fi, statErr := dirEntryInfoFunc(d)
			if statErr != nil || !fi.Mode().IsRegular() {
				return nil
			}
			fileMinBytes := effectiveDirWalkMinFileBytes(minBytes, fi.Size(), path, ignoreMatch, packDirCache)
			if fileMinBytes > 0 && fi.Size() < fileMinBytes {
				return nil
			}

			summary.Scanned++

			octx := ensureContext()
			filename := filepath.Base(path)
			parentDir := effectiveParentDir(path)
			var (
				analysis model.AIAnalysisResult
				aiErr    error
			)
			if sd.UseAI {
				analysis, aiErr = s.ai.AnalyzeWithIndexes(ctx, filename, parentDir, octx.embyIdx, octx.aiSubIdx)
				if analysis.UsedAI {
					summary.AICalls++
				}
			} else {
				analysis, _ = s.ai.AnalyzeLocalWithIndexes(ctx, filename, parentDir, octx.embyIdx, octx.aiSubIdx)
			}

			if !analysis.IsMedia {
				summary.Skipped++
				return nil
			}

			targetPath, secCat, matchedEmbyID, planErr := planTargetPathWithIndex(planCfg, analysis, filepath.Ext(path), octx.plannerIdx)
			if planErr != nil {
				msg := planErr.Error()
				if aiErr != nil {
					msg = msg + "; ai: " + aiErr.Error()
				}
				rec := buildOrganizeRecord(summary.RunID, "dir_sync", "", path, "", mode, analysis, secCat, "unknown", msg, fi.Size())
				recBuf.add(summary, rec, !dryRun)
				if !dryRun {
					perm := !sd.UseAI || aiErr == nil
					failState := nextFileFailureState(prevFail, hasPrevFail, path, "dir_sync", "", "unknown", msg, perm, runNow)
					failBuf.record(failState, true)
					failCache.set(failState)
				}
				summary.Unknown++
				return nil
			}

			if filepath.Clean(path) == filepath.Clean(targetPath) {
				summary.Skipped++
				return nil
			}

			if dryRun {
				rec := buildOrganizeRecord(summary.RunID, "dir_sync", "", path, targetPath, mode, analysis, secCat, "dry_run", "dry run planned", fi.Size())
				recBuf.add(summary, rec, false)
				summary.Organized++
				return nil
			}

			if s.shouldSkipForCircuitOpen(path, targetPath, mode, protectSource) {
				rec := buildOrganizeRecord(summary.RunID, "dir_sync", "", path, targetPath, mode, analysis, secCat, "failed", circuitOpenErrMsg, fi.Size())
				recBuf.add(summary, rec, true)
				failState := nextFileFailureState(prevFail, hasPrevFail, path, "dir_sync", "", "failed", circuitOpenErrMsg, false, runNow)
				failBuf.record(failState, true)
				failCache.set(failState)
				summary.Failed++
				return nil
			}

			actualMode, status, tErr := TransferFile(path, targetPath, mode, protectSource)
			if tErr != nil {
				rec := buildOrganizeRecord(summary.RunID, "dir_sync", "", path, targetPath, mode, analysis, secCat, "failed", tErr.Error(), fi.Size())
				recBuf.add(summary, rec, true)
				perm := IsPermanentOrganizeError(tErr)
				failState := nextFileFailureState(prevFail, hasPrevFail, path, "dir_sync", "", "failed", tErr.Error(), perm, runNow)
				failBuf.record(failState, true)
				failCache.set(failState)
				summary.Failed++
				return nil
			}

			sidecarMode := actualMode
			if sidecarMode == "exists" || sidecarMode == "" {
				sidecarMode = mode
			}
			_, _ = TransferSidecarsCached(path, targetPath, sidecarMode, protectSource, sidecarCache)

			msg := "directory sync organized"
			if status == "skipped" {
				msg = "identical target already exists"
			}
			rec := buildOrganizeRecord(summary.RunID, "dir_sync", "", path, targetPath, actualMode, analysis, secCat, status, msg, fi.Size())
			recBuf.add(summary, rec, true)

			if status == "success" || (status == "skipped" && actualMode == "exists") {
				orgCache.add(path)
				if hasPrevFail {
					failBuf.clear(path, true)
					failCache.clear(path)
				}
			}
			if status == "success" {
				summary.Organized++
				s.notifyMediaIndexed(ctx, rec, analysis)
				refreshTargets = append(refreshTargets, refreshTarget{
					itemID:    matchedEmbyID,
					mediaType: analysis.MediaType,
					title:     analysis.Title,
					year:      analysis.Year,
				})
			} else {
				summary.Skipped++
			}
			s.reconcileSubscriptionsDeferred(analysis, octx.subIdx, pendingSubReconciles)
			return nil
		})
		if walkErr != nil && !errors.Is(walkErr, context.Canceled) {
			recBuf.flush(summary)
			failBuf.flush()
			s.flushPendingSubReconciles(pendingSubReconciles)
			logOrganizeRunSummary("目录同步整理", summary, walkErr)
			return summary, walkErr
		}
	}

	recBuf.flush(summary)
	failBuf.flush()
	s.flushPendingSubReconciles(pendingSubReconciles)

	if cfg.Emby.Enabled && cfg.Emby.AutoRefresh && !dryRun && len(refreshTargets) > 0 {
		summary.EmbyRefreshed = s.refreshEmbyTargets(ctx, refreshTargets)
	}

	summary.FinishedAt = s.now()
	logOrganizeRunSummary("目录同步整理", summary, nil)
	return summary, nil
}

// RunAIOrganize performs a consistent SQLite backup (aborting immediately on failure when !dryRun),
// scans targetDir (defaulting to UnknownPath) using AI + Emby context, organizes videos into proper Emby folders,
// quarantines misplaced old files inside Emby/unknown roots instead of deleting them, and writes a JSON audit report.
func (s *Service) RunAIOrganize(ctx context.Context, targetDir string, dryRun bool) (*model.OrganizeRunSummary, error) {
	if s.st == nil {
		return nil, errors.New("organizer: store is nil")
	}
	if !s.aiOrgMu.TryLock() {
		return nil, errors.New("organizer: AI organize run already in progress")
	}
	defer s.aiOrgMu.Unlock()
	s.activeRuns.Add(1)
	defer s.activeRuns.Add(-1)

	cfg := s.getConfig()
	dryRun = dryRun || cfg.Organizer.DryRun
	targetDir = strings.TrimSpace(targetDir)
	if targetDir == "" {
		targetDir = strings.TrimSpace(cfg.Organizer.UnknownPath)
	}
	if targetDir == "" {
		return nil, errors.New("organizer: targetDir and organizer.unknown_path are both empty")
	}
	allowedTargets := allowedAIOrganizeRoots(cfg.Organizer)
	if !isAllowedTargetDir(targetDir, allowedTargets) {
		return nil, fmt.Errorf("organizer: targetDir %q is outside configured media/sync directories", targetDir)
	}

	runID := newRunID()
	summary := &model.OrganizeRunSummary{
		RunID:     runID,
		Trigger:   "ai_organize",
		DryRun:    dryRun,
		StartedAt: time.Now(),
	}

	auditBase := filepath.Join(cfg.Server.DataDir, "backups", "ai-organize")

	if !dryRun {
		s.ensureSpaceBeforeOrganize(ctx, cfg.Organizer)
	}

	// Mandatory Step 1: Consistent SQLite backup BEFORE touching any files when !dryRun.
	if !dryRun {
		retain := cfg.Organizer.BackupRetainCount
		if retain <= 0 {
			retain = 3
		}
		backupPath, err := s.st.BackupConsistent(ctx, auditBase, runID, retain)
		if err != nil {
			return nil, fmt.Errorf("organizer: pre-run SQLite backup failed (aborted safely): %w", err)
		}
		summary.BackupPath = backupPath
	}

	var orgCtx *organizeContext
	ensureContext := func() *organizeContext {
		if orgCtx != nil {
			return orgCtx
		}
		orgCtx = s.loadContext(cfg, false)
		if len(orgCtx.embyItems) == 0 && s.canSyncCatalog(cfg) {
			var syncStore *store.Store
			if !dryRun {
				syncStore = s.st
			}
			if synced, syncErr := s.emby.SyncLibrary(ctx, syncStore); syncErr == nil && len(synced) > 0 {
				filter := newExcludedPathFilter(cfg.Organizer.UnknownPath, cfg.Organizer.QuarantineDir)
				filtered := make([]model.EmbyItem, 0, len(synced))
				for _, it := range synced {
					if it.Path != "" && filter.isExcluded(it.Path) {
						continue
					}
					filtered = append(filtered, it)
				}
				orgCtx.embyItems = filtered
				orgCtx.embyIdx = ai.BuildEmbyIndex(filtered)
				orgCtx.plannerIdx = BuildPlannerIndexPreFiltered(cfg.Organizer, filtered)
			}
		}
		return orgCtx
	}

	quarantineRoots := buildRootPairs(configuredQuarantineRoots(cfg.Organizer))
	ignoreMatch := newIgnoreMatcher(cfg.Organizer.IgnoredPaths, cfg.Organizer.IgnoredFiles, nil)
	pendingSubReconciles := make(map[int64][]int)
	orgCache := &organizedSourceCache{st: s.st, prefix: organizedPrefixForDir(targetDir)}
	sidecarCache := NewSidecarCache()
	packDirCache := make(map[string]bool)
	recBuf := &organizeRecordBuffer{st: s.st}
	failBuf := &organizeFailureBuffer{st: s.st}
	defer func() {
		recBuf.flush(summary)
		failBuf.flush()
		s.flushPendingSubReconciles(pendingSubReconciles)
	}()

	minBytes := cfg.Organizer.MinFileSizeMB * 1024 * 1024
	if minBytes < 0 {
		minBytes = 0
	}

	quarantineSubdir := strings.TrimSpace(cfg.Organizer.QuarantineDir)
	if quarantineSubdir == "" {
		quarantineSubdir = ".ai-organize-quarantine"
	}

	var refreshTargets []refreshTarget
	walkErr := filepath.WalkDir(targetDir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if d.IsDir() {
			name := d.Name()
			if (path != targetDir && (name == quarantineSubdir || strings.HasPrefix(name, "."))) || ignoreMatch.matchDir(path) {
				return filepath.SkipDir
			}
			return nil
		}
		ft := d.Type()
		if ft&os.ModeSymlink != 0 || (ft != 0 && !ft.IsRegular()) {
			return nil
		}
		if !IsVideoFile(path) {
			return nil
		}
		if ignoreMatch.matchFile(path) {
			return nil
		}
		containingRoot := findRootContainingPairs(path, quarantineRoots)
		if containingRoot == "" && orgCache.has(path) {
			summary.Scanned++
			summary.Skipped++
			return nil
		}
		fi, statErr := dirEntryInfoFunc(d)
		if statErr != nil || !fi.Mode().IsRegular() {
			return nil
		}
		fileMinBytes := effectiveDirWalkMinFileBytes(minBytes, fi.Size(), path, ignoreMatch, packDirCache)
		if fileMinBytes > 0 && fi.Size() < fileMinBytes {
			return nil
		}

		summary.Scanned++

		octx := ensureContext()
		filename := filepath.Base(path)
		parentDir := effectiveParentDir(path)
		analysis, aiErr := s.ai.AnalyzeWithIndexes(ctx, filename, parentDir, octx.embyIdx, octx.aiSubIdx)
		if analysis.UsedAI {
			summary.AICalls++
		}
		if !analysis.IsMedia {
			summary.Skipped++
			return nil
		}

		dstPath, secCat, matchedEmbyID, planErr := planTargetPathWithIndex(cfg.Organizer, analysis, filepath.Ext(path), octx.plannerIdx)
		if planErr != nil {
			msg := planErr.Error()
			if aiErr != nil {
				msg = msg + "; ai: " + aiErr.Error()
			}
			rec := buildOrganizeRecord(runID, "ai_calibrate", "", path, "", cfg.Organizer.TransferMode, analysis, secCat, "unknown", msg, fi.Size())
			recBuf.add(summary, rec, !dryRun)
			summary.Unknown++
			return nil
		}

		if filepath.Clean(path) == filepath.Clean(dstPath) {
			summary.Skipped++
			return nil
		}

		// When source will be quarantined, disallow softlink so QuarantineFile never leaves a dangling symlink.
		transferMode := cfg.Organizer.TransferMode
		if containingRoot != "" && strings.EqualFold(strings.TrimSpace(transferMode), "softlink") {
			transferMode = "hardlink"
		}

		if dryRun {
			rec := buildOrganizeRecord(runID, "ai_calibrate", "", path, dstPath, effectiveProtectedMode(transferMode), analysis, secCat, "dry_run", "dry run planned", fi.Size())
			if containingRoot != "" {
				if rel, rErr := filepath.Rel(containingRoot, path); rErr == nil {
					rec.QuarantinePath = filepath.Join(containingRoot, quarantineSubdir, runID, rel)
				}
			}
			recBuf.add(summary, rec, false)
			summary.Organized++
			return nil
		}

		if s.shouldSkipForCircuitOpen(path, dstPath, transferMode, true) {
			rec := buildOrganizeRecord(runID, "ai_calibrate", "", path, dstPath, transferMode, analysis, secCat, "failed", circuitOpenErrMsg, fi.Size())
			recBuf.add(summary, rec, true)
			summary.Failed++
			return nil
		}

		// Protect source while publishing to the new target path; old copies are quarantined only after verification.
		actualMode, status, tErr := TransferFile(path, dstPath, transferMode, true)
		if tErr != nil {
			rec := buildOrganizeRecord(runID, "ai_calibrate", "", path, dstPath, transferMode, analysis, secCat, "failed", tErr.Error(), fi.Size())
			recBuf.add(summary, rec, true)
			summary.Failed++
			return nil
		}

		sidecarMode := actualMode
		if sidecarMode == "exists" || sidecarMode == "" {
			sidecarMode = effectiveProtectedMode(transferMode)
		}
		_, _ = TransferSidecarsCached(path, dstPath, sidecarMode, true, sidecarCache)

		var qPath string
		msg := "ai organized into media library"
		if containingRoot != "" {
			qp, qErr := QuarantineFile(containingRoot, quarantineSubdir, runID, path)
			if qErr != nil {
				msg = fmt.Sprintf("organized target ok; quarantine pending: %v", qErr)
			} else {
				qPath = qp
				summary.Quarantined++
				msg = "organized and misplaced old file quarantined"
				// Best-effort quarantine of matching sidecars inside the same root.
				quarantineMatchingSidecars(containingRoot, quarantineSubdir, runID, path, sidecarCache)
			}
		} else if status == "skipped" {
			msg = "identical target already exists"
		}

		rec := buildOrganizeRecord(runID, "ai_calibrate", "", path, dstPath, actualMode, analysis, secCat, status, msg, fi.Size())
		rec.QuarantinePath = qPath
		recBuf.add(summary, rec, true)

		if status == "success" || (status == "skipped" && actualMode == "exists") {
			orgCache.add(path)
			failBuf.clear(path, true)
		}
		if status == "success" {
			s.notifyMediaIndexed(ctx, rec, analysis)
		}
		if status == "success" || qPath != "" {
			summary.Organized++
			refreshTargets = append(refreshTargets, refreshTarget{
				itemID:    matchedEmbyID,
				mediaType: analysis.MediaType,
				title:     analysis.Title,
				year:      analysis.Year,
			})
		} else {
			summary.Skipped++
		}
		s.reconcileSubscriptionsDeferred(analysis, octx.subIdx, pendingSubReconciles)
		return nil
	})

	recBuf.flush(summary)
	failBuf.flush()
	s.flushPendingSubReconciles(pendingSubReconciles)

	if walkErr != nil && !errors.Is(walkErr, context.Canceled) {
		summary.FinishedAt = time.Now()
		if !dryRun && cfg.Server.DataDir != "" {
			_ = writeAuditReport(auditBase, runID, summary)
		}
		logOrganizeRunSummary("AI 媒体库整理", summary, walkErr)
		return summary, walkErr
	}

	if cfg.Emby.Enabled && cfg.Emby.AutoRefresh && !dryRun && len(refreshTargets) > 0 {
		summary.EmbyRefreshed = s.refreshEmbyTargets(ctx, refreshTargets)
	}

	summary.FinishedAt = time.Now()
	if !dryRun && cfg.Server.DataDir != "" {
		if err := writeAuditReport(auditBase, runID, summary); err != nil {
			logOrganizeRunSummary("AI 媒体库整理", summary, err)
			return summary, fmt.Errorf("organizer: write audit report: %w", err)
		}
	}
	logOrganizeRunSummary("AI 媒体库整理", summary, nil)
	return summary, nil
}

func (s *Service) getConfig() *config.Config {
	if s.cfgMgr == nil {
		return config.Default()
	}
	return s.cfgMgr.ReadOnly()
}

// canSyncCatalog reports whether the organizer should lazily seed an empty catalog via s.emby.SyncLibrary.
// When external Emby is disabled, local catalog seeding is enabled whenever built-in VelaCinema is both configured
// (cfg.Media.Enabled) and wired (s.getMediaIndexer() != nil), avoiding unintended calls to external Emby clients
// in Emby-disabled configurations without VelaCinema.
func (s *Service) canSyncCatalog(cfg *config.Config) bool {
	if s == nil || s.emby == nil || cfg == nil {
		return false
	}
	if cfg.Emby.Enabled {
		return true
	}
	return cfg.Media.Enabled && s.getMediaIndexer() != nil
}

func (s *Service) loadContext(cfg *config.Config, forPreview bool) *organizeContext {
	if cfg == nil {
		cfg = s.getConfig()
	}
	ctx := &organizeContext{}
	if s.st == nil {
		ctx.embyIdx = ai.BuildEmbyIndex(nil)
		ctx.aiSubIdx = ai.BuildSubIndex(nil)
		ctx.plannerIdx = BuildPlannerIndexPreFiltered(cfg.Organizer, nil)
		return ctx
	}
	rawItems, _ := s.st.ListEmbyItemSummaries()
	if cfg.Media.Enabled && (!cfg.Emby.Enabled || len(rawItems) == 0) {
		if localItems, err := s.st.ListAllMediaItemsForCatalog(); err == nil && len(localItems) > 0 {
			rawItems = localItems
		}
	}
	filter := newExcludedPathFilter(cfg.Organizer.UnknownPath, cfg.Organizer.QuarantineDir)
	embyItems := make([]model.EmbyItem, 0, len(rawItems))
	for _, it := range rawItems {
		if it.Path != "" && filter.isExcluded(it.Path) {
			continue
		}
		embyItems = append(embyItems, it)
	}
	activeSubs, _ := s.st.ListSubscriptions("active")

	ctx.embyItems = embyItems
	ctx.embyIdx = ai.BuildEmbyIndex(embyItems)
	ctx.plannerIdx = BuildPlannerIndexPreFiltered(cfg.Organizer, embyItems)
	ctx.activeSubs = activeSubs
	ctx.aiSubIdx = ai.BuildSubIndex(activeSubs)
	if !forPreview {
		ctx.subIdx = buildSubReconcileIndex(activeSubs)
	}
	return ctx
}

type resolvedDownloadFile struct {
	path    string
	size    int64
	hasSize bool
}

func (s *Service) resolveDownloadFiles(ctx context.Context, task model.DownloadTask) ([]resolvedDownloadFile, error) {
	var files []resolvedDownloadFile
	var traversalErr error

	// Prefer qBittorrent file listing when QBProvider is available.
	if s.qb != nil && task.Hash != "" {
		qbFiles, err := s.qb.GetTorrentFiles(ctx, task.Hash)
		if err == nil && len(qbFiles) > 0 {
			attemptedVideo := false
			seenCompletedNonVideo := false
			for _, qf := range qbFiles {
				if qf.Priority == 0 || qf.Progress < 0.9999 {
					continue
				}
				normRel := strings.ReplaceAll(qf.Name, "\\", "/")
				if strings.HasPrefix(normRel, "/") || strings.ContainsRune(qf.Name, '\x00') || hasParentSegment(normRel) {
					traversalErr = fmt.Errorf("%w: unsafe torrent file path %q", qb.ErrPathTraversal, qf.Name)
					continue
				}
				// Filter non-video files BEFORE mapQBPath and os.Stat to avoid wasting syscalls on NFO/images/samples.
				if !IsVideoFile(qf.Name) {
					seenCompletedNonVideo = true
					continue
				}
				attemptedVideo = true
				raw := filepath.Join(task.SavePath, filepath.FromSlash(qf.Name))
				mapped, mapErr := s.mapQBPath(raw)
				if mapErr != nil {
					if errors.Is(mapErr, qb.ErrPathTraversal) {
						traversalErr = mapErr
					}
					continue
				}
				if fi, stErr := os.Stat(mapped); stErr == nil && fi.Mode().IsRegular() {
					files = append(files, resolvedDownloadFile{
						path:    mapped,
						size:    fi.Size(),
						hasSize: true,
					})
				}
			}
			if len(files) > 0 {
				return files, traversalErr
			}
			if traversalErr != nil {
				return nil, traversalErr
			}
			if !attemptedVideo && seenCompletedNonVideo {
				return nil, nil
			}
		}
	}

	// Fallback to DownloadTask.ContentPath or SavePath/Name.
	content := strings.TrimSpace(task.ContentPath)
	if content == "" && task.SavePath != "" && task.Name != "" {
		content = filepath.Join(task.SavePath, task.Name)
	}
	if content == "" {
		return nil, errors.New("empty download content path")
	}
	mappedContent, mapErr := s.mapQBPath(content)
	if mapErr != nil {
		return nil, fmt.Errorf("map download path: %w", mapErr)
	}
	content = mappedContent

	fi, err := os.Stat(content)
	if err != nil {
		return nil, fmt.Errorf("download path not accessible: %w", err)
	}
	if fi.Mode().IsRegular() {
		if !IsVideoFile(content) {
			return nil, nil
		}
		return []resolvedDownloadFile{{path: content, size: fi.Size(), hasSize: true}}, nil
	}
	if fi.IsDir() {
		_ = filepath.WalkDir(content, func(path string, d fs.DirEntry, walkErr error) error {
			if walkErr != nil || d.IsDir() || d.Type()&os.ModeSymlink != 0 {
				return nil
			}
			if !IsVideoFile(path) {
				return nil
			}
			if dfi, iErr := d.Info(); iErr == nil && dfi.Mode().IsRegular() {
				files = append(files, resolvedDownloadFile{path: path, size: dfi.Size(), hasSize: true})
			}
			return nil
		})
		return files, nil
	}
	return nil, errors.New("download content path is neither file nor directory")
}

func (s *Service) mapQBPath(raw string) (string, error) {
	if s.qb != nil {
		mapped, err := s.qb.MapPath(raw)
		if err != nil {
			if errors.Is(err, qb.ErrPathTraversal) {
				return "", err
			}
		} else if mapped != "" {
			return mapped, nil
		}
	}
	// Apply config PathMappings directly via qb.MapToContainerPath if qbProv is nil or unmapped.
	cfg := s.getConfig()
	mapped, err := qb.MapToContainerPath(raw, cfg.QBittorrent.PathMappings)
	if err != nil {
		return "", err
	}
	return filepath.FromSlash(mapped), nil
}

func hasParentSegment(slashPath string) bool {
	for _, seg := range strings.Split(slashPath, "/") {
		if seg == ".." {
			return true
		}
	}
	return false
}

type subReconcileEntry struct {
	subIdx  int
	tmdbID  string
	season  int
	total   int
	missing map[int]struct{}
	done    bool
}

type subReconcileIndex struct {
	subs        []model.Subscription
	entries     []subReconcileEntry
	byTMDB      map[string][]int
	byNormTitle map[string][]int
}

func buildSubReconcileIndex(subs []model.Subscription) *subReconcileIndex {
	if len(subs) == 0 {
		return nil
	}
	idx := &subReconcileIndex{
		subs:        subs,
		entries:     make([]subReconcileEntry, 0, len(subs)),
		byTMDB:      make(map[string][]int, len(subs)),
		byNormTitle: make(map[string][]int, len(subs)),
	}
	for i := range subs {
		sub := &subs[i]
		if sub.State != "" && sub.State != "active" {
			continue
		}
		if sub.MediaType == model.MediaTypeMovie {
			continue
		}
		var miss map[int]struct{}
		if len(sub.MissingEpisodes) > 0 {
			miss = make(map[int]struct{}, len(sub.MissingEpisodes))
			for _, ep := range sub.MissingEpisodes {
				miss[ep] = struct{}{}
			}
		}
		ei := len(idx.entries)
		idx.entries = append(idx.entries, subReconcileEntry{
			subIdx:  i,
			tmdbID:  sub.TMDBID,
			season:  sub.Season,
			total:   sub.TotalEpisodes,
			missing: miss,
		})
		if sub.TMDBID != "" {
			idx.byTMDB[sub.TMDBID] = append(idx.byTMDB[sub.TMDBID], ei)
		}
		nSub := ai.NormalizeTitle(sub.Title)
		if nSub != "" {
			idx.byNormTitle[nSub] = append(idx.byNormTitle[nSub], ei)
		}
		nOrig := ai.NormalizeTitle(sub.OriginalTitle)
		if nOrig != "" && nOrig != nSub {
			idx.byNormTitle[nOrig] = append(idx.byNormTitle[nOrig], ei)
		}
	}
	return idx
}

func (s *Service) reconcileSubscriptions(analysis model.AIAnalysisResult, subs []model.Subscription) {
	s.reconcileSubscriptionsWithIndex(analysis, buildSubReconcileIndex(subs))
}

func (s *Service) reconcileSubscriptionsWithIndex(analysis model.AIAnalysisResult, subIdx *subReconcileIndex) {
	s.reconcileSubscriptionsDeferred(analysis, subIdx, nil)
}

func (s *Service) reconcileSubscriptionsDeferred(analysis model.AIAnalysisResult, subIdx *subReconcileIndex, pending map[int64][]int) {
	if s.st == nil || analysis.MediaType == model.MediaTypeMovie || analysis.Episode <= 0 || subIdx == nil || len(subIdx.entries) == 0 {
		return
	}

	endEp := analysis.Episode
	if analysis.EndEpisode > endEp {
		endEp = analysis.EndEpisode
	}
	eps := make([]int, 0, endEp-analysis.Episode+1)
	for ep := analysis.Episode; ep <= endEp; ep++ {
		eps = append(eps, ep)
	}

	var seen map[int]struct{}
	var candidates []int
	addCand := func(ei int, fromTitle bool) {
		e := &subIdx.entries[ei]
		if e.done {
			return
		}
		if fromTitle && analysis.TMDBID != "" && e.tmdbID != "" {
			// TMDB match is handled exclusively by byTMDB; conflicting TMDB never matches by title.
			return
		}
		if e.season > 0 && analysis.Season > 0 && e.season != analysis.Season {
			return
		}
		if len(candidates) == 0 {
			candidates = append(candidates, ei)
			return
		}
		if seen == nil {
			if candidates[0] == ei {
				return
			}
			seen = make(map[int]struct{}, 4)
			seen[candidates[0]] = struct{}{}
		}
		if _, dup := seen[ei]; dup {
			return
		}
		seen[ei] = struct{}{}
		candidates = append(candidates, ei)
	}

	if analysis.TMDBID != "" {
		for _, ei := range subIdx.byTMDB[analysis.TMDBID] {
			addCand(ei, false)
		}
	}
	normTitle := ai.NormalizeTitle(analysis.Title)
	normEng := ai.NormalizeTitle(analysis.EnglishTitle)
	if normTitle != "" {
		for _, ei := range subIdx.byNormTitle[normTitle] {
			addCand(ei, true)
		}
	}
	if normEng != "" && normEng != normTitle {
		for _, ei := range subIdx.byNormTitle[normEng] {
			addCand(ei, true)
		}
	}

	for _, ei := range candidates {
		e := &subIdx.entries[ei]
		if len(e.missing) == 0 || !containsAnyInt(e.missing, eps) {
			continue
		}
		sub := &subIdx.subs[e.subIdx]
		if pending != nil {
			pending[sub.ID] = append(pending[sub.ID], eps...)
		} else if err := s.st.SubtractSubscriptionEpisodes(sub.ID, eps); err != nil {
			continue
		}
		for _, ep := range eps {
			delete(e.missing, ep)
		}
		remaining := make([]int, 0, len(e.missing))
		for _, ep := range sub.MissingEpisodes {
			if _, ok := e.missing[ep]; ok {
				remaining = append(remaining, ep)
			}
		}
		sub.MissingEpisodes = remaining
		if len(e.missing) == 0 && e.total > 0 {
			e.done = true
			sub.State = "completed"
			sub.LastSearchStatus = "completed"
		}
	}
}

func (s *Service) flushPendingSubReconciles(pending map[int64][]int) {
	if s.st == nil || len(pending) == 0 {
		return
	}
	for subID, eps := range pending {
		if len(eps) > 0 {
			_ = s.st.SubtractSubscriptionEpisodes(subID, eps)
		}
		delete(pending, subID)
	}
}

func containsAnyInt(set map[int]struct{}, vals []int) bool {
	for _, v := range vals {
		if _, ok := set[v]; ok {
			return true
		}
	}
	return false
}

func (s *Service) refreshEmbyTargets(ctx context.Context, targets []refreshTarget) bool {
	if s.emby == nil || !s.getConfig().Emby.Enabled || len(targets) == 0 {
		return false
	}
	seen := make(map[string]int, len(targets))
	unique := make([]refreshTarget, 0, len(targets))
	for _, t := range targets {
		key := string(t.mediaType) + "|" + ai.NormalizeTitle(t.title) + "|" + t.year
		if idx, ok := seen[key]; ok {
			if unique[idx].itemID == "" && t.itemID != "" {
				unique[idx].itemID = t.itemID
			}
			continue
		}
		seen[key] = len(unique)
		unique = append(unique, t)
	}
	if len(unique) == 0 {
		return false
	}

	if len(unique) > maxTargetedEmbyRefreshes {
		return s.emby.RefreshLibrary(ctx) == nil
	}

	itemRef, canRefreshByID := s.emby.(itemRefresher)
	tryRef, canTryRefresh := s.emby.(tryMediaRefresher)

	refreshed := false
	needFullFallback := false
	for _, t := range unique {
		if canRefreshByID && t.itemID != "" {
			if err := itemRef.RefreshItem(ctx, t.itemID); err == nil {
				refreshed = true
				continue
			}
			// Cached Emby item ID may be stale; fall through to search/full-refresh path.
		}
		if canTryRefresh {
			found, err := tryRef.TryRefreshByMedia(ctx, t.mediaType, t.title, t.year)
			if err != nil || !found {
				needFullFallback = true
				break
			}
			refreshed = true
		} else {
			if err := s.emby.RefreshByMedia(ctx, t.mediaType, t.title, t.year); err != nil {
				needFullFallback = true
			} else {
				refreshed = true
			}
		}
	}

	if needFullFallback {
		if err := s.emby.RefreshLibrary(ctx); err == nil {
			refreshed = true
		}
	}
	return refreshed
}

func applyDownloadTaskHints(analysis *model.AIAnalysisResult, task model.DownloadTask) {
	if analysis == nil {
		return
	}
	if !analysis.IsMedia {
		return
	}
	isSubscribed := strings.EqualFold(strings.TrimSpace(task.Source), "subscribe")
	isMislabeledMovieTask := task.MediaType == model.MediaTypeMovie &&
		(analysis.MediaType == model.MediaTypeTV || analysis.MediaType == model.MediaTypeAnime || analysis.Season > 0 || analysis.Episode > 0)
	if analysis.TMDBID == "" && task.TMDBID != "" && !isMislabeledMovieTask {
		analysis.TMDBID = task.TMDBID
	}
	if task.Year != "" && (analysis.Year == "" || (!analysis.UsedAI && isSubscribed && analysis.MediaType != model.MediaTypeMovie)) && !(isMislabeledMovieTask && task.TMDBID != "") {
		analysis.Year = task.Year
	}
	if task.Title != "" && (analysis.Title == "" || (!analysis.UsedAI && isSubscribed)) {
		analysis.Title = task.Title
	}
	if analysis.MediaType == "" || analysis.MediaType == model.MediaTypeOther {
		if task.MediaType != "" && task.MediaType != model.MediaTypeOther && !isMislabeledMovieTask {
			analysis.MediaType = task.MediaType
		} else if analysis.Season > 0 || analysis.Episode > 0 {
			analysis.MediaType = model.MediaTypeTV
		}
	} else if !analysis.UsedAI && task.MediaType == model.MediaTypeAnime && analysis.MediaType == model.MediaTypeTV {
		analysis.MediaType = model.MediaTypeAnime
		if analysis.SecondaryCategory == "国产剧" || analysis.SecondaryCategory == "欧美剧" || analysis.SecondaryCategory == "日韩剧" {
			analysis.SecondaryCategory = ""
		}
	}
	if analysis.Season == 0 && task.Season > 0 && analysis.MediaType != model.MediaTypeMovie {
		analysis.Season = task.Season
	}
}

func buildOrganizeRecord(
	runID, sourceType, torrentHash, srcPath, dstPath, transferMode string,
	analysis model.AIAnalysisResult,
	secCat, status, msg string,
	size int64,
) model.OrganizeRecord {
	if secCat == "" {
		secCat = analysis.SecondaryCategory
	}
	return model.OrganizeRecord{
		RunID:        runID,
		SourceType:   sourceType,
		TorrentHash:  torrentHash,
		SourcePath:   srcPath,
		TargetPath:   dstPath,
		TransferMode: transferMode,
		MediaType:    analysis.MediaType,
		Title:        analysis.Title,
		Year:         analysis.Year,
		TMDBID:       analysis.TMDBID,
		Season:       analysis.Season,
		Episode:      analysis.Episode,
		SecondaryCat: secCat,
		UsedAI:       analysis.UsedAI,
		AIConfidence: analysis.Confidence,
		Status:       status,
		Message:      msg,
		FileSize:     size,
		CreatedAt:    time.Now(),
	}
}

func effectiveProtectedMode(mode string) string {
	m := strings.ToLower(strings.TrimSpace(mode))
	if m == "" || m == "move" {
		return "hardlink"
	}
	return m
}

func configuredQuarantineRoots(cfg config.OrganizerConfig) []string {
	var roots []string
	for _, r := range []string{cfg.MoviePath, cfg.TVPath, cfg.AnimePath, cfg.EducationPath, cfg.UnknownPath} {
		r = strings.TrimSpace(r)
		if r == "" {
			continue
		}
		clean := filepath.Clean(r)
		dup := false
		for _, existing := range roots {
			if existing == clean {
				dup = true
				break
			}
		}
		if !dup {
			roots = append(roots, clean)
		}
	}
	return roots
}

func allowedAIOrganizeRoots(cfg config.OrganizerConfig) []string {
	candidates := []string{
		cfg.MoviePath,
		cfg.TVPath,
		cfg.AnimePath,
		cfg.EducationPath,
		cfg.UnknownPath,
	}
	for _, sd := range cfg.SyncDirs {
		if strings.TrimSpace(sd.SourceDir) != "" {
			candidates = append(candidates, sd.SourceDir)
		}
		if strings.TrimSpace(sd.TargetDir) != "" {
			candidates = append(candidates, sd.TargetDir)
		}
	}
	var roots []string
	seen := make(map[string]struct{}, len(candidates))
	for _, r := range candidates {
		r = strings.TrimSpace(r)
		if r == "" {
			continue
		}
		clean := filepath.Clean(r)
		if _, dup := seen[clean]; !dup {
			seen[clean] = struct{}{}
			roots = append(roots, clean)
		}
	}
	return roots
}

func isAllowedTargetDir(targetDir string, allowedRoots []string) bool {
	absTarget, err := filepath.Abs(filepath.Clean(targetDir))
	if err != nil {
		return false
	}
	realTarget, targetResolved := evalSymlinksClean(absTarget)
	for _, root := range allowedRoots {
		absRoot, err := filepath.Abs(filepath.Clean(root))
		if err != nil {
			continue
		}
		if absTarget != absRoot && !IsPathInside(absRoot, absTarget) {
			continue
		}
		if targetResolved {
			if realRoot, rootResolved := evalSymlinksClean(absRoot); rootResolved {
				if realTarget != realRoot && !IsPathInside(realRoot, realTarget) {
					continue
				}
			}
		}
		return true
	}
	return false
}

func evalSymlinksClean(p string) (string, bool) {
	resolved, err := filepath.EvalSymlinks(p)
	if err != nil {
		return "", false
	}
	return filepath.Clean(resolved), true
}

func resolveSyncDirPlanConfig(base config.OrganizerConfig, rawTargetDir string) config.OrganizerConfig {
	planCfg := base
	td := strings.TrimSpace(rawTargetDir)
	if td == "" {
		return planCfg
	}
	cleanTD := filepath.Clean(td)

	movieInside := IsPathInside(cleanTD, base.MoviePath)
	tvInside := IsPathInside(cleanTD, base.TVPath)
	animeInside := IsPathInside(cleanTD, base.AnimePath)
	if movieInside || tvInside || animeInside {
		if !movieInside {
			planCfg.MoviePath = filepath.Join(cleanTD, "movies")
		}
		if !tvInside {
			planCfg.TVPath = filepath.Join(cleanTD, "tv")
		}
		if !animeInside && strings.TrimSpace(base.AnimePath) != "" {
			planCfg.AnimePath = filepath.Join(cleanTD, "anime")
		}
		return planCfg
	}

	for _, r := range []string{base.MoviePath, base.TVPath, base.AnimePath} {
		r = strings.TrimSpace(r)
		if r == "" {
			continue
		}
		cleanR := filepath.Clean(r)
		if cleanTD == cleanR || IsPathInside(cleanR, cleanTD) {
			planCfg.MoviePath = cleanTD
			planCfg.TVPath = cleanTD
			planCfg.AnimePath = cleanTD
			return planCfg
		}
	}

	switch strings.ToLower(filepath.Base(cleanTD)) {
	case "movie", "movies", "film", "films", "电影",
		"tv", "tvshows", "series", "剧集", "电视剧",
		"anime", "动漫", "番剧", "国漫":
		planCfg.MoviePath = cleanTD
		planCfg.TVPath = cleanTD
		planCfg.AnimePath = cleanTD
	default:
		planCfg.MoviePath = filepath.Join(cleanTD, "movies")
		planCfg.TVPath = filepath.Join(cleanTD, "tv")
		planCfg.AnimePath = filepath.Join(cleanTD, "anime")
	}
	return planCfg
}

var (
	reSeasonOnlyWord  = regexp.MustCompile(`(?i)^Season[\s._\-]*\d{1,2}$`)
	reSeasonOnlyShort = regexp.MustCompile(`(?i)^S\d{1,2}$`)
	reSeasonOnlyCN    = regexp.MustCompile(`^第[\s]*[零一二两三四五六七八九十百\d]+[\s]*[季部]$`)
	reSeasonOnlySpec  = regexp.MustCompile(`(?i)^Specials?$`)
)

func isSeasonOnlyDirName(name string) bool {
	n := strings.TrimSpace(name)
	if n == "" {
		return false
	}
	return reSeasonOnlyWord.MatchString(n) ||
		reSeasonOnlyShort.MatchString(n) ||
		reSeasonOnlyCN.MatchString(n) ||
		reSeasonOnlySpec.MatchString(n)
}

func effectiveParentDir(srcFile string) string {
	dir := filepath.Dir(filepath.Clean(srcFile))
	parent := filepath.Base(dir)
	if parent == "" || parent == "." || parent == string(filepath.Separator) {
		return ""
	}
	if isSeasonOnlyDirName(parent) {
		grandparent := filepath.Base(filepath.Dir(dir))
		if grandparent != "" && grandparent != "." && grandparent != string(filepath.Separator) && grandparent != parent {
			return grandparent + " " + parent
		}
	}
	return parent
}

type compiledIgnoredPath struct {
	matchRoot bool
	anchored  bool
	clean     string
	prefix    string
	middle    string
	suffix    string
}

type compiledIgnoredKeyword struct {
	kw      string
	isASCII bool
}

// ignoreMatcher precompiles configured ignoredPaths and ignoredFiles/keywords once per batch walk
// so WalkDir can prune ignored directories immediately via filepath.SkipDir and match files with minimal allocations.
type ignoreMatcher struct {
	paths    []compiledIgnoredPath
	keywords []compiledIgnoredKeyword
}

func newIgnoreMatcher(ignoredPaths, ignoredFiles, extraKeywords []string) *ignoreMatcher {
	m := &ignoreMatcher{}
	if len(ignoredPaths) > 0 {
		m.paths = make([]compiledIgnoredPath, 0, len(ignoredPaths))
		for _, raw := range ignoredPaths {
			p := strings.TrimSpace(raw)
			if p == "" {
				continue
			}
			p = strings.ReplaceAll(p, "\\", "/")
			cleanP := strings.ToLower(stdpath.Clean(p))
			if cleanP == "." {
				continue
			}
			if cleanP == "/" {
				m.paths = append(m.paths, compiledIgnoredPath{matchRoot: true})
				continue
			}
			cleanP = strings.TrimRight(cleanP, "/")
			anchored := strings.HasPrefix(cleanP, "/") || (len(cleanP) >= 2 && cleanP[1] == ':')
			m.paths = append(m.paths, compiledIgnoredPath{
				anchored: anchored,
				clean:    cleanP,
				prefix:   cleanP + "/",
				middle:   "/" + cleanP + "/",
				suffix:   "/" + cleanP,
			})
		}
	}
	kwCap := len(ignoredFiles) + len(extraKeywords)
	if kwCap > 0 {
		m.keywords = make([]compiledIgnoredKeyword, 0, kwCap)
		addKW := func(raw string) {
			kw := strings.ToLower(strings.TrimSpace(raw))
			if kw == "" {
				return
			}
			m.keywords = append(m.keywords, compiledIgnoredKeyword{
				kw:      kw,
				isASCII: isASCIIString(kw),
			})
		}
		for _, raw := range ignoredFiles {
			addKW(raw)
		}
		for _, raw := range extraKeywords {
			addKW(raw)
		}
	}
	return m
}

func normalizeSlashLower(fullPath string) string {
	return strings.ToLower(stdpath.Clean(strings.ReplaceAll(filepath.ToSlash(fullPath), "\\", "/")))
}

func (m *ignoreMatcher) matchNormalizedPath(cleanFullSlash string) bool {
	for i := range m.paths {
		cp := &m.paths[i]
		if cp.matchRoot {
			if strings.HasPrefix(cleanFullSlash, "/") {
				return true
			}
			continue
		}
		if cp.anchored {
			if cleanFullSlash == cp.clean || strings.HasPrefix(cleanFullSlash, cp.prefix) {
				return true
			}
			continue
		}
		if cleanFullSlash == cp.clean ||
			strings.HasPrefix(cleanFullSlash, cp.prefix) ||
			strings.Contains(cleanFullSlash, cp.middle) ||
			strings.HasSuffix(cleanFullSlash, cp.suffix) {
			return true
		}
	}
	return false
}

// matchDir reports whether a directory matches any configured ignoredPaths rule
// (meaning WalkDir can prune the entire subtree via filepath.SkipDir).
func (m *ignoreMatcher) matchDir(dirPath string) bool {
	if m == nil || len(m.paths) == 0 {
		return false
	}
	return m.matchNormalizedPath(normalizeSlashLower(dirPath))
}

// matchFilename reports whether a file's basename matches any configured filename keyword rule
// (ignoring directory-level ignoredPaths rules).
func (m *ignoreMatcher) matchFilename(fullPath string) bool {
	if m == nil || len(m.keywords) == 0 {
		return false
	}
	lowerName := strings.ToLower(filepath.Base(fullPath))
	for i := range m.keywords {
		ck := &m.keywords[i]
		if matchCompiledKeyword(lowerName, ck.kw, ck.isASCII) {
			return true
		}
	}
	return false
}

// matchFile reports whether a file matches any configured ignoredPaths or filename keyword rule.
func (m *ignoreMatcher) matchFile(fullPath string) bool {
	if m == nil || (len(m.paths) == 0 && len(m.keywords) == 0) {
		return false
	}
	if len(m.paths) > 0 && m.matchNormalizedPath(normalizeSlashLower(fullPath)) {
		return true
	}
	return m.matchFilename(fullPath)
}

func matchCompiledKeyword(lowerName, kw string, isASCII bool) bool {
	if !isASCII {
		return strings.Contains(lowerName, kw)
	}
	offset := 0
	for offset <= len(lowerName)-len(kw) {
		idx := strings.Index(lowerName[offset:], kw)
		if idx < 0 {
			return false
		}
		pos := offset + idx
		end := pos + len(kw)
		leftOK := pos == 0 || !isASCIIAlnum(lowerName[pos-1])
		rightOK := end == len(lowerName) || !isASCIIAlnum(lowerName[end])
		if leftOK && rightOK {
			return true
		}
		offset = pos + 1
	}
	return false
}

func shouldIgnorePath(fullPath string, ignoredPaths, ignoredFiles, extraKeywords []string) bool {
	return newIgnoreMatcher(ignoredPaths, ignoredFiles, extraKeywords).matchFile(fullPath)
}

func isASCIIString(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] >= 128 {
			return false
		}
	}
	return true
}

func isASCIIAlnum(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || (b >= '0' && b <= '9')
}

func quarantineMatchingSidecars(mediaRoot, quarantineSubdir, runID, oldVideoPath string, cache *SidecarCache) {
	dir := filepath.Dir(oldVideoPath)
	base := filepath.Base(oldVideoPath)
	stem := strings.TrimSuffix(base, filepath.Ext(base))
	matched, err := cache.matchSidecars(dir, stem)
	if err != nil || len(matched) == 0 {
		return
	}
	for _, name := range matched {
		if _, qErr := QuarantineFile(mediaRoot, quarantineSubdir, runID, filepath.Join(dir, name)); qErr == nil {
			cache.removeFile(dir, name)
		}
	}
}

func writeAuditReport(auditBase, runID string, summary *model.OrganizeRunSummary) error {
	runDir := filepath.Join(auditBase, runID)
	if err := os.MkdirAll(runDir, 0o700); err != nil {
		return err
	}
	reportPath := filepath.Join(runDir, "report.json")
	tmp, err := os.CreateTemp(runDir, ".report-*.tmp")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	defer func() {
		if tmpPath != "" {
			_ = os.Remove(tmpPath)
		}
	}()
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return err
	}
	bw := bufio.NewWriterSize(tmp, 64*1024)
	enc := json.NewEncoder(bw)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(summary); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := bw.Flush(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, reportPath); err != nil {
		return err
	}
	tmpPath = ""
	return nil
}

func newRunID() string {
	var b [4]byte
	_, _ = rand.Read(b[:])
	return fmt.Sprintf("%s-%s", time.Now().UTC().Format("20060102-150405"), hex.EncodeToString(b[:]))
}

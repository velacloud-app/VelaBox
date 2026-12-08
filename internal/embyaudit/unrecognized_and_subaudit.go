package embyaudit

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"velabox/internal/ai"
	"velabox/internal/config"
	"velabox/internal/model"
	"velabox/internal/organizer"
	"velabox/internal/subscribe"
)

const (
	unrecognizedAnalyzeWorkers = 4
	unrecognizedDiskScanCap    = 100
	subAuditMaxMTeamChecks     = 20
	subAuditLatestCacheKey     = "ai:subaudit:latest:v1"
	subAuditLatestCacheTTL     = 24 * time.Hour
)

var (
	reNonFilmLibrary = regexp.MustCompile(`(?i)(?:^|[\s_\-/])(?:背景音|背景|homevideo|homevideos|音乐|music|有声读物|有声书|audiobook|audiobooks|播放列表|playlist|playlists|合集|boxset|boxsets|trailer|trailers)(?:$|[\s_\-/])`)
	reUnknownLibName = regexp.MustCompile(`(?i)(?:未识别|待整理|unknown|unmatched|unrecognized|unsorted)`)
	reSeasonFolder   = regexp.MustCompile(`(?i)^(?:season\s*\d+|s\d{1,2}|第\s*[零一二两三四五六七八九十\d]+\s*季|specials?)$`)
)

// MediaRecognizer is an optional interface implemented by *ai.Analyzer for full AI + TMDB media recognition.
type MediaRecognizer interface {
	AnalyzeWithIndexes(ctx context.Context, filename, parentDir string, embyIdx *ai.EmbyIndex, subIdx *ai.SubIndex) (model.AIAnalysisResult, error)
}

// SubscriptionAuditor is an optional interface implemented by *ai.Analyzer for auditing Douban/media subscriptions.
type SubscriptionAuditor interface {
	AuditSubscriptions(
		ctx context.Context,
		subs []model.Subscription,
		mteamRuleMatched map[int64][]model.MTeamTorrent,
		mteamTotalCounts map[int64]int,
		forceRefresh bool,
	) ([]model.AISubscriptionAuditItem, int, bool, bool, error)
}

// OrganizeUnrecognizedRequest configures organizing unrecognized Emby items into their planned target directories.
type OrganizeUnrecognizedRequest struct {
	ItemIDs []string `json:"item_ids"`
	DryRun  bool     `json:"dry_run"`
}

// UnrecognizedOrganizeOutcome records one file planned or moved during unrecognized-item organization.
type UnrecognizedOrganizeOutcome struct {
	EmbyItemID     string `json:"emby_item_id"`
	RawTitle       string `json:"raw_title"`
	Title          string `json:"title,omitempty"`
	SourcePath     string `json:"source_path"`
	TargetPath     string `json:"target_path,omitempty"`
	QuarantinePath string `json:"quarantine_path,omitempty"`
	Mode           string `json:"mode,omitempty"`
	Status         string `json:"status"` // success, dry_run, skipped, failed
	Message        string `json:"message,omitempty"`
}

// OrganizeUnrecognizedResult summarizes organizing unrecognized Emby items into target Emby library folders.
type OrganizeUnrecognizedResult struct {
	RunID         string                        `json:"run_id"`
	DryRun        bool                          `json:"dry_run"`
	BackupPath    string                        `json:"backup_path,omitempty"`
	Scanned       int                           `json:"scanned"`
	Organized     int                           `json:"organized"`
	Skipped       int                           `json:"skipped"`
	Quarantined   int                           `json:"quarantined"`
	Failed        int                           `json:"failed"`
	EmbyRefreshed bool                          `json:"emby_refreshed"`
	Items         []UnrecognizedOrganizeOutcome `json:"items"`
}

// SubscriptionAuditRequest configures an AI accuracy audit across Douban/active subscriptions.
type SubscriptionAuditRequest struct {
	SubscriptionIDs []int64 `json:"subscription_ids"`
	CheckMTeam      bool    `json:"check_mteam"`
	ForceRefresh    bool    `json:"force_refresh"`
}

func isNonFilmLibrary(libName string) bool {
	s := strings.TrimSpace(libName)
	if s == "" {
		return false
	}
	return reNonFilmLibrary.MatchString(s)
}

func isInUnknownLibraryOrPath(it model.EmbyItem, unknownPath string) bool {
	if p := strings.TrimSpace(it.Path); p != "" && strings.TrimSpace(unknownPath) != "" {
		up := filepath.Clean(strings.TrimSpace(unknownPath))
		cp := filepath.Clean(p)
		if cp == up || organizer.IsPathInside(up, cp) {
			return true
		}
	}
	if lib := strings.TrimSpace(it.LibraryName); lib != "" && reUnknownLibName.MatchString(lib) {
		return true
	}
	return false
}

func unrecognizedReasonForItem(it model.EmbyItem, unknownPath string) (bool, string) {
	if isNonFilmLibrary(it.LibraryName) {
		return false, ""
	}
	if isNonMediaExtraTitle(it.Name) {
		return false, ""
	}
	if isInUnknownLibraryOrPath(it, unknownPath) {
		if strings.TrimSpace(it.TMDBID) == "" && strings.TrimSpace(it.IMDbID) == "" {
			return true, "位于未识别媒体库/目录且缺少刮削元数据"
		}
		return true, "位于未识别媒体库/目录，待归位至对应媒体库目录"
	}
	if strings.TrimSpace(it.TMDBID) == "" && strings.TrimSpace(it.IMDbID) == "" {
		if strings.EqualFold(it.ItemType, "Video") {
			return true, "媒体库仅识别为普通视频，缺少 TMDB/IMDb 刮削"
		}
		return true, "媒体库缺少 TMDB/IMDb 刮削元数据"
	}
	return false, ""
}

func effectiveUnrecParentDir(filePath, itemRoot string) string {
	dir := filepath.Dir(filepath.Clean(filePath))
	base := filepath.Base(dir)
	if reSeasonFolder.MatchString(strings.TrimSpace(base)) {
		parent := filepath.Base(filepath.Dir(dir))
		if parent != "" && parent != "." && parent != string(filepath.Separator) {
			return parent
		}
	}
	if itemRoot != "" && filepath.Clean(itemRoot) != filepath.Clean(filePath) {
		rootBase := filepath.Base(filepath.Clean(itemRoot))
		if rootBase != "" && rootBase != "." && rootBase != string(filepath.Separator) && !reSeasonFolder.MatchString(strings.TrimSpace(rootBase)) {
			if base == "" || base == "." || reSeasonFolder.MatchString(strings.TrimSpace(base)) {
				return rootBase
			}
		}
	}
	if base == "." || base == string(filepath.Separator) {
		return ""
	}
	return base
}

type unrecognizedCandidate struct {
	item   model.EmbyItem
	reason string
}

func (s *Service) detectAndPlanUnrecognized(
	ctx context.Context,
	cfg *config.Config,
	allItems []model.EmbyItem,
	classifications map[string]ai.LibraryAuditClassification,
	activeSubs []model.Subscription,
) ([]model.EmbyUnrecognizedItem, int, bool) {
	unknownPath := strings.TrimSpace(cfg.Organizer.UnknownPath)
	quarantineSubdir := strings.TrimSpace(cfg.Organizer.QuarantineDir)
	if quarantineSubdir == "" {
		quarantineSubdir = ".ai-organize-quarantine"
	}

	// Build clean target indexes excluding unknown/unrecognized/education/quarantine items.
	cleanEmbyItems := make([]model.EmbyItem, 0, len(allItems))
	var cands []unrecognizedCandidate
	seenPaths := make(map[string]struct{})

	for _, it := range allItems {
		cls := classifications[it.ID]
		if cls.IsEducation {
			continue
		}
		isUnrec, reason := unrecognizedReasonForItem(it, unknownPath)
		if isUnrec {
			cands = append(cands, unrecognizedCandidate{item: it, reason: reason})
			if p := strings.TrimSpace(it.Path); p != "" {
				seenPaths[filepath.Clean(p)] = struct{}{}
			}
			// Never include unknown-library items in target Emby folders.
			if isInUnknownLibraryOrPath(it, unknownPath) {
				continue
			}
		}
		if !isNonFilmLibrary(it.LibraryName) {
			cleanEmbyItems = append(cleanEmbyItems, it)
		}
	}

	// Also discover unindexed video files or folders sitting directly inside organizer.unknown_path on disk.
	if unknownPath != "" {
		if entries, err := os.ReadDir(unknownPath); err == nil {
			addedDisk := 0
			for _, ent := range entries {
				if addedDisk >= unrecognizedDiskScanCap {
					break
				}
				name := ent.Name()
				if strings.HasPrefix(name, ".") || name == quarantineSubdir {
					continue
				}
				fullPath := filepath.Clean(filepath.Join(unknownPath, name))
				if _, dup := seenPaths[fullPath]; dup {
					continue
				}
				// Skip if any already-indexed Emby item lives inside this folder or wraps this file.
				covered := false
				for sp := range seenPaths {
					if organizer.IsPathInside(fullPath, sp) || organizer.IsPathInside(sp, fullPath) {
						covered = true
						break
					}
				}
				if covered {
					continue
				}
				if ent.IsDir() {
					files, _, fErr := collectEducationFilesWithInfo(fullPath, quarantineSubdir)
					if fErr != nil || len(files) == 0 {
						continue
					}
					cands = append(cands, unrecognizedCandidate{
						item: model.EmbyItem{
							ID:          "disk:" + fullPath,
							Name:        name,
							ItemType:    "File",
							LibraryName: "未识别目录",
							Path:        fullPath,
						},
						reason: "未识别目录中待归位文件夹（媒体库尚未索引）",
					})
					seenPaths[fullPath] = struct{}{}
					addedDisk++
				} else if organizer.IsVideoFile(fullPath) {
					cands = append(cands, unrecognizedCandidate{
						item: model.EmbyItem{
							ID:          "disk:" + fullPath,
							Name:        strings.TrimSuffix(name, filepath.Ext(name)),
							ItemType:    "File",
							LibraryName: "未识别目录",
							Path:        fullPath,
						},
						reason: "未识别目录中待归位视频文件（媒体库尚未索引）",
					})
					seenPaths[fullPath] = struct{}{}
					addedDisk++
				}
			}
		}
	}

	if len(cands) == 0 {
		return []model.EmbyUnrecognizedItem{}, 0, false
	}

	embyIdx := ai.BuildEmbyIndex(cleanEmbyItems)
	plannerIdx := organizer.BuildPlannerIndex(cfg.Organizer, cleanEmbyItems)
	subIdx := ai.BuildSubIndex(activeSubs)

	var recognizer MediaRecognizer
	if mr, ok := s.auditor.(MediaRecognizer); ok {
		recognizer = mr
	}

	results := make([]model.EmbyUnrecognizedItem, len(cands))
	var aiCalls atomic.Int32
	var usedAI atomic.Bool

	workers := unrecognizedAnalyzeWorkers
	if len(cands) < workers {
		workers = len(cands)
	}
	sem := make(chan struct{}, workers)
	var done atomic.Int32
	var wg sync.WaitGroup

	for i, cand := range cands {
		if ctx.Err() != nil {
			break
		}
		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
			break
		}
		wg.Add(1)
		go func(idx int, c unrecognizedCandidate) {
			defer wg.Done()
			defer func() { <-sem }()
			if ctx.Err() != nil {
				return
			}
			out := analyzeOneUnrecognized(ctx, cfg.Organizer, c, quarantineSubdir, recognizer, embyIdx, plannerIdx, subIdx)
			if out.UsedAI {
				aiCalls.Add(1)
				usedAI.Store(true)
			}
			results[idx] = out
			cur := int(done.Add(1))
			s.setStatusPhase(fmt.Sprintf("正在 AI 识别未归位项目（%d/%d）：%s…", cur, len(cands), c.item.Name), cur, len(cands))
		}(i, cand)
	}
	wg.Wait()

	final := make([]model.EmbyUnrecognizedItem, 0, len(results))
	for _, r := range results {
		if r.EmbyItemID == "" && r.RawTitle == "" {
			continue
		}
		final = append(final, r)
	}
	sort.SliceStable(final, func(i, j int) bool {
		if final[i].NeedsMove != final[j].NeedsMove {
			return final[i].NeedsMove
		}
		if final[i].Recognized != final[j].Recognized {
			return final[i].Recognized
		}
		return final[i].RawTitle < final[j].RawTitle
	})
	return final, int(aiCalls.Load()), usedAI.Load()
}

func analyzeOneUnrecognized(
	ctx context.Context,
	orgCfg config.OrganizerConfig,
	cand unrecognizedCandidate,
	quarantineSubdir string,
	recognizer MediaRecognizer,
	embyIdx *ai.EmbyIndex,
	plannerIdx *organizer.PlannerIndex,
	subIdx *ai.SubIndex,
) model.EmbyUnrecognizedItem {
	it := cand.item
	srcPath := strings.TrimSpace(it.Path)
	out := model.EmbyUnrecognizedItem{
		EmbyItemID:         it.ID,
		RawTitle:           it.Name,
		ItemType:           it.ItemType,
		LibraryName:        it.LibraryName,
		SourcePath:         srcPath,
		UnrecognizedReason: cand.reason,
	}

	filename := strings.TrimSpace(it.Name)
	parentDir := strings.TrimSpace(it.LibraryName)
	ext := ".mkv"
	isDir := strings.EqualFold(it.ItemType, "Series")
	fileCount := 0

	if srcPath != "" {
		if files, dirFlag, err := collectEducationFilesWithInfo(srcPath, quarantineSubdir); err == nil {
			isDir = dirFlag
			fileCount = len(files)
			if len(files) > 0 {
				repFile := files[0].path
				filename = filepath.Base(repFile)
				parentDir = effectiveUnrecParentDir(repFile, srcPath)
				if fe := filepath.Ext(repFile); fe != "" {
					ext = fe
				}
			} else {
				filename = filepath.Base(srcPath)
				parentDir = effectiveUnrecParentDir(srcPath, "")
			}
		} else {
			base := filepath.Base(filepath.Clean(srcPath))
			if fe := filepath.Ext(base); fe != "" && organizer.IsVideoFile(base) {
				isDir = false
				filename = base
				ext = fe
				parentDir = effectiveUnrecParentDir(srcPath, "")
			} else if base != "" && base != "." {
				filename = base
				if isDir {
					parentDir = base
				} else {
					parentDir = effectiveUnrecParentDir(srcPath, "")
				}
			}
		}
	}
	if fileCount == 0 && srcPath != "" {
		if len(it.Episodes) > 0 {
			fileCount = len(it.Episodes)
		} else {
			fileCount = 1
		}
	}
	out.FileCount = fileCount

	var analysis model.AIAnalysisResult
	if recognizer != nil {
		res, _ := recognizer.AnalyzeWithIndexes(ctx, filename, parentDir, embyIdx, subIdx)
		analysis = res
	} else {
		analysis = ai.ParseFilename(filename, parentDir)
	}

	// Preserve existing Emby hints when local parse couldn't infer year/tmdb.
	if analysis.TMDBID == "" && it.TMDBID != "" {
		analysis.TMDBID = it.TMDBID
	}
	if analysis.Year == "" && it.Year != "" {
		analysis.Year = it.Year
	}

	out.MediaType = analysis.MediaType
	out.SuggestedTitle = analysis.Title
	out.EnglishTitle = analysis.EnglishTitle
	out.Year = analysis.Year
	out.Season = analysis.Season
	out.Episode = analysis.Episode
	out.TMDBID = analysis.TMDBID
	out.SecondaryCategory = analysis.SecondaryCategory
	out.MatchedEmbyDir = analysis.MatchedEmbyDir
	out.Confidence = analysis.Confidence
	out.UsedAI = analysis.UsedAI
	out.AIReason = analysis.Reason

	if analysis.IsMedia && strings.TrimSpace(analysis.Title) != "" {
		planned, secCat, planErr := organizer.PlanTargetPathWithIndex(orgCfg, analysis, ext, plannerIdx)
		if planErr == nil && strings.TrimSpace(planned) != "" {
			if secCat != "" && out.SecondaryCategory == "" {
				out.SecondaryCategory = secCat
			}
			targetDisp := filepath.Clean(planned)
			if isDir {
				targetDisp = filepath.Clean(filepath.Dir(planned))
			}
			out.TargetPath = targetDisp
			out.Recognized = true
			if srcPath == "" {
				out.NeedsMove = true
			} else {
				cleanSrc := filepath.Clean(srcPath)
				out.NeedsMove = cleanSrc != targetDisp && !organizer.IsPathInside(targetDisp, cleanSrc)
			}
		} else if planErr != nil && out.AIReason == "" {
			out.AIReason = planErr.Error()
		}
	}

	return out
}

// OrganizeUnrecognizedItems identifies and safely moves/links selected unrecognized Emby items
// into their planned Emby target folders, supporting Dry-Run preview, mandatory SQLite backup,
// sidecar transfer, misplaced-file quarantine, OrganizeRecord logging, and Emby refresh.
func (s *Service) OrganizeUnrecognizedItems(ctx context.Context, req OrganizeUnrecognizedRequest) (*OrganizeUnrecognizedResult, error) {
	if s.store == nil {
		return nil, errors.New("embyaudit: store is nil")
	}
	if !s.orgMu.TryLock() {
		return nil, errors.New("embyaudit: an organize run is already in progress")
	}
	defer s.orgMu.Unlock()

	report, err := s.store.GetLatestEmbyAuditReport()
	if err != nil {
		return nil, err
	}
	if report == nil {
		return nil, errors.New("embyaudit: no analysis report found; please run media library AI analysis first")
	}

	cfg := s.getConfig()
	dryRun := req.DryRun || cfg.Organizer.DryRun
	runID := newAuditRunID()

	res := &OrganizeUnrecognizedResult{
		RunID:  runID,
		DryRun: dryRun,
		Items:  []UnrecognizedOrganizeOutcome{},
	}

	if !dryRun && strings.TrimSpace(cfg.Server.DataDir) != "" {
		auditBase := filepath.Join(cfg.Server.DataDir, "backups", "unrecognized-organize")
		retain := cfg.Organizer.BackupRetainCount
		if retain <= 0 {
			retain = 3
		}
		bp, bErr := s.store.BackupConsistent(ctx, auditBase, runID, retain)
		if bErr != nil {
			return nil, fmt.Errorf("embyaudit: pre-organize SQLite backup failed (aborted safely): %w", bErr)
		}
		res.BackupPath = bp
	}

	cachedEmby, _ := s.store.ListEmbyItems("", 10000)
	if cfg.Media.Enabled && (!cfg.Emby.Enabled || len(cachedEmby) == 0) {
		if localItems, lErr := s.store.ListAllMediaItemsForCatalog(); lErr == nil && len(localItems) > 0 {
			cachedEmby = localItems
		}
	}
	unknownPath := strings.TrimSpace(cfg.Organizer.UnknownPath)
	quarantineSubdir := strings.TrimSpace(cfg.Organizer.QuarantineDir)
	if quarantineSubdir == "" {
		quarantineSubdir = ".ai-organize-quarantine"
	}
	cleanEmby := make([]model.EmbyItem, 0, len(cachedEmby))
	for _, it := range cachedEmby {
		if hasPathSegment(it.Path, quarantineSubdir) || isInUnknownLibraryOrPath(it, unknownPath) || isNonFilmLibrary(it.LibraryName) {
			continue
		}
		cleanEmby = append(cleanEmby, it)
	}
	var activeSubs []model.Subscription
	if s.sub != nil {
		activeSubs, _ = s.sub.List("active")
	} else {
		activeSubs, _ = s.store.ListSubscriptions("active")
	}
	embyIdx := ai.BuildEmbyIndex(cleanEmby)
	plannerIdx := organizer.BuildPlannerIndex(cfg.Organizer, cleanEmby)
	subIdx := ai.BuildSubIndex(activeSubs)

	var recognizer MediaRecognizer
	if mr, ok := s.auditor.(MediaRecognizer); ok {
		recognizer = mr
	}

	allowedDestRoots := configuredDestinationRoots(cfg.Organizer)
	quarantineRoots := configuredAuditQuarantineRoots(cfg.Organizer)
	itemSet := toStringSet(req.ItemIDs)
	selectAll := len(itemSet) == 0

	transferMode := strings.TrimSpace(cfg.Organizer.TransferMode)
	if transferMode == "" {
		transferMode = "hardlink"
	}
	sidecarCache := organizer.NewSidecarCache()
	pendingRecords := make([]*model.OrganizeRecord, 0, eduOrganizeRecordBatchCap)
	flushRecords := func() {
		if len(pendingRecords) == 0 {
			return
		}
		_ = s.store.AddOrganizeRecordsBatch(pendingRecords)
		pendingRecords = pendingRecords[:0]
	}
	addRecord := func(rec *model.OrganizeRecord) {
		pendingRecords = append(pendingRecords, rec)
		if len(pendingRecords) >= eduOrganizeRecordBatchCap {
			flushRecords()
		}
	}
	defer flushRecords()

	organizedIDs := make(map[string]string)

	for i := range report.UnrecognizedItems {
		if ctx.Err() != nil {
			break
		}
		it := report.UnrecognizedItems[i]
		if !selectAll && !containsInSet(itemSet, it.EmbyItemID) {
			continue
		}
		if selectAll && !it.Recognized {
			continue
		}
		srcPath := strings.TrimSpace(it.SourcePath)
		if srcPath == "" {
			res.Skipped++
			res.Items = append(res.Items, UnrecognizedOrganizeOutcome{
				EmbyItemID: it.EmbyItemID,
				RawTitle:   it.RawTitle,
				Status:     "skipped",
				Message:    "缺少本地源路径信息",
			})
			continue
		}

		files, _, listErr := collectEducationFilesWithInfo(srcPath, quarantineSubdir)
		if listErr != nil {
			res.Failed++
			res.Items = append(res.Items, UnrecognizedOrganizeOutcome{
				EmbyItemID: it.EmbyItemID,
				RawTitle:   it.RawTitle,
				SourcePath: srcPath,
				Status:     "failed",
				Message:    fmt.Sprintf("无法访问源路径: %v", listErr),
			})
			continue
		}
		if len(files) == 0 {
			res.Skipped++
			res.Items = append(res.Items, UnrecognizedOrganizeOutcome{
				EmbyItemID: it.EmbyItemID,
				RawTitle:   it.RawTitle,
				SourcePath: srcPath,
				Status:     "skipped",
				Message:    "源路径下未找到视频文件",
			})
			continue
		}

		itemHadSuccess := false
		var lastTarget string
		for _, ef := range files {
			if ctx.Err() != nil {
				break
			}
			f := ef.path
			res.Scanned++

			fn := filepath.Base(f)
			parent := effectiveUnrecParentDir(f, srcPath)
			var analysis model.AIAnalysisResult
			// Reuse precomputed AI/TMDB analysis from the audit report instead of re-invoking
			// LLM + TMDB per file (eliminates O(files) redundant LLM calls on multi-episode folders).
			if it.Recognized && strings.TrimSpace(it.SuggestedTitle) != "" {
				reused := model.AIAnalysisResult{
					IsMedia:           true,
					MediaType:         it.MediaType,
					Title:             strings.TrimSpace(it.SuggestedTitle),
					EnglishTitle:      strings.TrimSpace(it.EnglishTitle),
					Year:              strings.TrimSpace(it.Year),
					Season:            it.Season,
					Episode:           it.Episode,
					TMDBID:            strings.TrimSpace(it.TMDBID),
					SecondaryCategory: strings.TrimSpace(it.SecondaryCategory),
					MatchedEmbyDir:    strings.TrimSpace(it.MatchedEmbyDir),
					Confidence:        it.Confidence,
					UsedAI:            it.UsedAI,
					Reason:            it.AIReason,
				}
				if len(files) == 1 || it.MediaType == model.MediaTypeMovie {
					analysis = reused
				} else {
					parsed := ai.ParseFilename(fn, parent)
					if parsed.Episode > 0 {
						reused.Episode = parsed.Episode
						if parsed.Season > 0 {
							reused.Season = parsed.Season
						} else if reused.Season <= 0 {
							reused.Season = 1
						}
						analysis = reused
					}
				}
			}
			if !analysis.IsMedia || strings.TrimSpace(analysis.Title) == "" {
				if recognizer != nil {
					analysis, _ = recognizer.AnalyzeWithIndexes(ctx, fn, parent, embyIdx, subIdx)
				} else {
					analysis = ai.ParseFilename(fn, parent)
				}
			}
			if !analysis.IsMedia || strings.TrimSpace(analysis.Title) == "" {
				res.Skipped++
				res.Items = append(res.Items, UnrecognizedOrganizeOutcome{
					EmbyItemID: it.EmbyItemID,
					RawTitle:   it.RawTitle,
					SourcePath: f,
					Status:     "skipped",
					Message:    "AI/规则未能准确识别该文件，已跳过",
				})
				continue
			}

			dstFile, secCat, planErr := organizer.PlanTargetPathWithIndex(cfg.Organizer, analysis, filepath.Ext(f), plannerIdx)
			if planErr != nil || strings.TrimSpace(dstFile) == "" {
				res.Failed++
				msg := "无法规划目标路径"
				if planErr != nil {
					msg = planErr.Error()
				}
				res.Items = append(res.Items, UnrecognizedOrganizeOutcome{
					EmbyItemID: it.EmbyItemID,
					RawTitle:   it.RawTitle,
					Title:      analysis.Title,
					SourcePath: f,
					Status:     "failed",
					Message:    msg,
				})
				continue
			}
			dstFile = filepath.Clean(dstFile)

			if !isInsideAnyRoot(dstFile, allowedDestRoots) {
				res.Failed++
				res.Items = append(res.Items, UnrecognizedOrganizeOutcome{
					EmbyItemID: it.EmbyItemID,
					RawTitle:   it.RawTitle,
					Title:      analysis.Title,
					SourcePath: f,
					TargetPath: dstFile,
					Status:     "failed",
					Message:    "目标路径超出配置的媒体库目录，已拒绝",
				})
				continue
			}

			if filepath.Clean(f) == dstFile {
				res.Skipped++
				res.Items = append(res.Items, UnrecognizedOrganizeOutcome{
					EmbyItemID: it.EmbyItemID,
					RawTitle:   it.RawTitle,
					Title:      analysis.Title,
					SourcePath: f,
					TargetPath: dstFile,
					Status:     "skipped",
					Message:    "文件已在目标媒体库目录中",
				})
				continue
			}

			containingRoot := findContainingRoot(f, quarantineRoots)
			effMode := transferMode
			if containingRoot != "" && strings.EqualFold(effMode, "softlink") {
				effMode = "hardlink"
			}

			if dryRun {
				res.Organized++
				res.Items = append(res.Items, UnrecognizedOrganizeOutcome{
					EmbyItemID: it.EmbyItemID,
					RawTitle:   it.RawTitle,
					Title:      analysis.Title,
					SourcePath: f,
					TargetPath: dstFile,
					Mode:       effMode,
					Status:     "dry_run",
					Message:    "演练预览：将归位至目标媒体库目录",
				})
				continue
			}

			actualMode, status, tErr := organizer.TransferFile(f, dstFile, effMode, true)
			if tErr != nil {
				res.Failed++
				res.Items = append(res.Items, UnrecognizedOrganizeOutcome{
					EmbyItemID: it.EmbyItemID,
					RawTitle:   it.RawTitle,
					Title:      analysis.Title,
					SourcePath: f,
					TargetPath: dstFile,
					Mode:       effMode,
					Status:     "failed",
					Message:    tErr.Error(),
				})
				addRecord(&model.OrganizeRecord{
					RunID:        runID,
					SourceType:   "emby_unrecognized",
					SourcePath:   f,
					TargetPath:   dstFile,
					TransferMode: effMode,
					MediaType:    analysis.MediaType,
					Title:        analysis.Title,
					Year:         analysis.Year,
					TMDBID:       analysis.TMDBID,
					Season:       analysis.Season,
					Episode:      analysis.Episode,
					SecondaryCat: secCat,
					UsedAI:       analysis.UsedAI,
					AIConfidence: analysis.Confidence,
					Status:       "failed",
					Message:      tErr.Error(),
					FileSize:     ef.size,
				})
				continue
			}

			sidecarMode := actualMode
			if sidecarMode == "exists" || sidecarMode == "" {
				sidecarMode = effMode
			}
			_, _ = organizer.TransferSidecarsCached(f, dstFile, sidecarMode, true, sidecarCache)

			var qPath string
			msg := "已归位至对应媒体库目录"
			if containingRoot != "" {
				if qp, qErr := organizer.QuarantineFile(containingRoot, quarantineSubdir, runID, f); qErr == nil {
					qPath = qp
					res.Quarantined++
					msg = "已归位至媒体库目录并隔离旧错位文件"
				}
			} else if status == "skipped" {
				msg = "目标路径已存在相同文件"
			}

			if status == "success" || qPath != "" {
				res.Organized++
				itemHadSuccess = true
				lastTarget = dstFile
			} else {
				res.Skipped++
			}
			res.Items = append(res.Items, UnrecognizedOrganizeOutcome{
				EmbyItemID:     it.EmbyItemID,
				RawTitle:       it.RawTitle,
				Title:          analysis.Title,
				SourcePath:     f,
				TargetPath:     dstFile,
				QuarantinePath: qPath,
				Mode:           actualMode,
				Status:         status,
				Message:        msg,
			})
			rec := &model.OrganizeRecord{
				RunID:          runID,
				SourceType:     "emby_unrecognized",
				SourcePath:     f,
				TargetPath:     dstFile,
				QuarantinePath: qPath,
				TransferMode:   actualMode,
				MediaType:      analysis.MediaType,
				Title:          analysis.Title,
				Year:           analysis.Year,
				TMDBID:         analysis.TMDBID,
				Season:         analysis.Season,
				Episode:        analysis.Episode,
				SecondaryCat:   secCat,
				UsedAI:         analysis.UsedAI,
				AIConfidence:   analysis.Confidence,
				Status:         status,
				Message:        msg,
				FileSize:       ef.size,
			}
			addRecord(rec)
			if status == "success" {
				s.notifyMediaIndexed(ctx, *rec, analysis)
			}
		}

		if !dryRun && itemHadSuccess {
			organizedIDs[it.EmbyItemID] = lastTarget
		}
	}

	flushRecords()

	if !dryRun && len(organizedIDs) > 0 {
		s.patchLatestReport(func(latest *model.EmbyAuditReport) bool {
			changed := false
			for i := range latest.UnrecognizedItems {
				it := &latest.UnrecognizedItems[i]
				if dst, ok := organizedIDs[it.EmbyItemID]; ok {
					it.Organized = true
					it.NeedsMove = false
					it.OrganizeStatus = "organized"
					it.OrganizeMessage = "已成功归位至媒体库目录"
					if dst != "" && it.TargetPath == "" {
						it.TargetPath = dst
					}
					changed = true
				}
			}
			return changed
		})
		if s.emby != nil && ((cfg.Emby.Enabled && cfg.Emby.AutoRefresh) || cfg.Media.Enabled) {
			if rErr := s.emby.RefreshLibrary(ctx); rErr == nil {
				res.EmbyRefreshed = true
			}
		}
	}

	return res, nil
}

func configuredDestinationRoots(cfg config.OrganizerConfig) []string {
	var roots []string
	for _, p := range []string{cfg.MoviePath, cfg.TVPath, cfg.AnimePath, cfg.EducationPath} {
		if t := strings.TrimSpace(p); t != "" {
			roots = append(roots, filepath.Clean(t))
		}
	}
	return roots
}

func configuredAuditQuarantineRoots(cfg config.OrganizerConfig) []string {
	var roots []string
	for _, p := range []string{cfg.UnknownPath, cfg.MoviePath, cfg.TVPath, cfg.AnimePath, cfg.EducationPath} {
		if t := strings.TrimSpace(p); t != "" {
			roots = append(roots, filepath.Clean(t))
		}
	}
	return roots
}

func isInsideAnyRoot(path string, roots []string) bool {
	if len(roots) == 0 {
		return true
	}
	cp := filepath.Clean(path)
	for _, r := range roots {
		if cp == r || organizer.IsPathInside(r, cp) {
			return true
		}
	}
	return false
}

func findContainingRoot(path string, roots []string) string {
	cp := filepath.Clean(path)
	best := ""
	for _, r := range roots {
		if cp == r || organizer.IsPathInside(r, cp) {
			if len(r) > len(best) {
				best = r
			}
		}
	}
	return best
}

// GetLatestSubscriptionAudit returns the most recent AI subscription accuracy audit report, if any.
func (s *Service) GetLatestSubscriptionAudit() (*model.AISubscriptionAuditReport, error) {
	s.subAuditMu.RLock()
	cached := s.latestSubAudit
	s.subAuditMu.RUnlock()
	if cached != nil {
		cp := *cached
		return &cp, nil
	}
	if s.store != nil {
		if raw, ok := s.store.CacheGet(subAuditLatestCacheKey); ok {
			var rep model.AISubscriptionAuditReport
			if err := json.Unmarshal([]byte(raw), &rep); err == nil && !rep.CheckedAt.IsZero() {
				s.subAuditMu.Lock()
				s.latestSubAudit = &rep
				s.subAuditMu.Unlock()
				return &rep, nil
			}
		}
	}
	return nil, nil
}

// AuditSubscriptions runs an AI accuracy audit on active/unfinished Douban & media subscriptions,
// optionally performing a read-only M-Team candidate trial check to surface and prevent wrong matches.
func (s *Service) AuditSubscriptions(ctx context.Context, req SubscriptionAuditRequest) (*model.AISubscriptionAuditReport, error) {
	if s.store == nil && s.sub == nil {
		return nil, errors.New("embyaudit: store and subscribe service are nil")
	}

	var subs []model.Subscription
	var err error
	if s.sub != nil {
		subs, err = s.sub.List("unfinished")
	} else {
		subs, err = s.store.ListSubscriptions("unfinished")
	}
	if err != nil {
		return nil, err
	}

	if len(req.SubscriptionIDs) > 0 {
		want := make(map[int64]struct{}, len(req.SubscriptionIDs))
		for _, id := range req.SubscriptionIDs {
			if id > 0 {
				want[id] = struct{}{}
			}
		}
		filtered := make([]model.Subscription, 0, len(subs))
		for _, sub := range subs {
			if _, ok := want[sub.ID]; ok {
				filtered = append(filtered, sub)
			}
		}
		subs = filtered
	}

	rep := &model.AISubscriptionAuditReport{
		CheckedAt: time.Now(),
		Items:     []model.AISubscriptionAuditItem{},
	}
	if len(subs) == 0 {
		s.saveLatestSubAudit(rep)
		return rep, nil
	}

	cfg := s.getConfig()
	mteamRuleMatched := make(map[int64][]model.MTeamTorrent)
	mteamTotalCounts := make(map[int64]int)

	// Optional read-only M-Team candidate trial search for up to subAuditMaxMTeamChecks subscriptions.
	if req.CheckMTeam && s.mteam != nil && cfg.MTeam.Enabled {
		checkN := len(subs)
		if checkN > subAuditMaxMTeamChecks {
			checkN = subAuditMaxMTeamChecks
		}
		type trialOutcome struct {
			subID   int64
			total   int
			matched []model.MTeamTorrent
			warn    string
		}
		outcomes := make([]trialOutcome, checkN)
		workers := mteamCheckWorkers
		if checkN < workers {
			workers = checkN
		}
		sem := make(chan struct{}, workers)
		var wg sync.WaitGroup
		for i := 0; i < checkN; i++ {
			if ctx.Err() != nil {
				break
			}
			select {
			case sem <- struct{}{}:
			case <-ctx.Done():
				break
			}
			wg.Add(1)
			go func(idx int, sub model.Subscription) {
				defer wg.Done()
				defer func() { <-sem }()
				if ctx.Err() != nil {
					return
				}
				queries := subscribe.BuildSearchKeywords(sub)
				seen := make(map[string]struct{})
				var all []model.MTeamTorrent
				var lastErr error
				anyOK := false
				for _, kw := range queries {
					if ctx.Err() != nil {
						return
					}
					cands, sErr := s.mteam.Search(ctx, kw, nil)
					if sErr != nil {
						lastErr = sErr
						continue
					}
					anyOK = true
					for _, c := range cands {
						k := strings.TrimSpace(c.ID)
						if k == "" {
							k = strings.TrimSpace(c.Title)
						}
						if _, dup := seen[k]; dup {
							continue
						}
						seen[k] = struct{}{}
						all = append(all, c)
					}
					if len(subscribe.MatchAndRankTorrents(sub, cfg.Subscribe.DefaultFilter, cfg.Subscribe.OrderBy, all)) > 0 {
						break
					}
				}
				if !anyOK && lastErr != nil {
					outcomes[idx] = trialOutcome{
						subID: sub.ID,
						warn:  fmt.Sprintf("订阅《%s》试搜馒头失败: %v", sub.Title, lastErr),
					}
					return
				}
				ranked := subscribe.MatchAndRankTorrents(sub, cfg.Subscribe.DefaultFilter, cfg.Subscribe.OrderBy, all)
				if len(ranked) > 10 {
					ranked = ranked[:10]
				}
				outcomes[idx] = trialOutcome{
					subID:   sub.ID,
					total:   len(all),
					matched: ranked,
				}
			}(i, subs[i])
		}
		wg.Wait()
		for _, oc := range outcomes {
			if oc.subID == 0 {
				continue
			}
			if oc.warn != "" {
				rep.Warnings = append(rep.Warnings, oc.warn)
				continue
			}
			mteamTotalCounts[oc.subID] = oc.total
			mteamRuleMatched[oc.subID] = oc.matched
		}
	}

	var items []model.AISubscriptionAuditItem
	if sa, ok := s.auditor.(SubscriptionAuditor); ok {
		audited, aiCalls, usedAI, usedTMDB, aErr := sa.AuditSubscriptions(ctx, subs, mteamRuleMatched, mteamTotalCounts, req.ForceRefresh)
		items = audited
		rep.AICalls = aiCalls
		rep.UsedAI = usedAI
		rep.UsedTMDB = usedTMDB
		if aErr != nil {
			rep.Warnings = append(rep.Warnings, fmt.Sprintf("AI 订阅核验部分降级为规则检查: %v", aErr))
		}
	} else {
		// Fallback when test mock auditor does not implement SubscriptionAuditor.
		fallback := ai.NewAnalyzer(s.cfgMgr, s.store)
		audited, aiCalls, usedAI, usedTMDB, aErr := fallback.AuditSubscriptions(ctx, subs, mteamRuleMatched, mteamTotalCounts, req.ForceRefresh)
		items = audited
		rep.AICalls = aiCalls
		rep.UsedAI = usedAI
		rep.UsedTMDB = usedTMDB
		if aErr != nil {
			rep.Warnings = append(rep.Warnings, fmt.Sprintf("AI 订阅核验部分降级: %v", aErr))
		}
	}

	rep.Items = items
	rep.TotalChecked = len(items)
	for _, it := range items {
		switch it.Status {
		case "mismatch":
			rep.MismatchCount++
		case "warning":
			rep.WarningCount++
		default:
			rep.AccurateCount++
		}
		rep.RejectedTorrents += it.MTeamRejected
	}

	s.saveLatestSubAudit(rep)
	return rep, nil
}

func (s *Service) saveLatestSubAudit(rep *model.AISubscriptionAuditReport) {
	if rep == nil {
		return
	}
	cp := *rep
	s.subAuditMu.Lock()
	s.latestSubAudit = &cp
	s.subAuditMu.Unlock()
	if s.store != nil {
		if encoded, err := json.Marshal(rep); err == nil {
			_ = s.store.CacheSet(subAuditLatestCacheKey, string(encoded), subAuditLatestCacheTTL)
		}
	}
}

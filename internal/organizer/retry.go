package organizer

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"time"

	"velabox/internal/model"
	"velabox/internal/qb"
	"velabox/internal/store"
)

const (
	// MaxOrganizeAutoRetries is the maximum number of automatic attempts for a failing task or file
	// before pausing automatic retries until the user manually retries or ignores it.
	MaxOrganizeAutoRetries = 3
)

// RetryRequest specifies failed organizer tasks or files to reset and optionally retry immediately.
type RetryRequest struct {
	TorrentHash   string   `json:"torrent_hash,omitempty"`
	TorrentHashes []string `json:"torrent_hashes,omitempty"`
	SourcePath    string   `json:"source_path,omitempty"`
	SourceType    string   `json:"source_type,omitempty"` // "", "qb", "dir_sync", "ai_calibrate"
	AllFailed     bool     `json:"all_failed,omitempty"`
	RunNow        *bool    `json:"run_now,omitempty"` // defaults to true when nil
	DryRun        bool     `json:"dry_run,omitempty"`
}

// RetryResult summarizes reset counts and optional immediate organize run results.
type RetryResult struct {
	ResetTasks int                       `json:"reset_tasks"`
	ResetFiles int                       `json:"reset_files"`
	QBSummary  *model.OrganizeRunSummary `json:"qb_summary,omitempty"`
	DirSummary *model.OrganizeRunSummary `json:"dir_summary,omitempty"`
}

// IgnoreRequest marks a failed download task as organized/dismissed or permanently suppresses
// automatic retries for a specific source file path.
type IgnoreRequest struct {
	TorrentHash string `json:"torrent_hash,omitempty"`
	SourcePath  string `json:"source_path,omitempty"`
	SourceType  string `json:"source_type,omitempty"`
	Reason      string `json:"reason,omitempty"`
}

// organizeRetryBackoff returns the cooldown delay after the given failed attempt count.
// Once attempts >= MaxOrganizeAutoRetries, returns 0 (automatic retries stop).
func organizeRetryBackoff(attempts int) time.Duration {
	switch {
	case attempts <= 0:
		return 0
	case attempts == 1:
		return 10 * time.Minute
	case attempts == 2:
		return 30 * time.Minute
	default:
		return 0
	}
}

// IsPermanentOrganizeError reports whether err represents a deterministic failure that cannot
// succeed by blindly retrying without user intervention (e.g., conflicting existing target file).
func IsPermanentOrganizeError(err error) bool {
	if err == nil {
		return false
	}
	return errors.Is(err, ErrTargetConflict) ||
		errors.Is(err, ErrUnsupportedMode) ||
		errors.Is(err, ErrSourceNotRegular) ||
		errors.Is(err, qb.ErrPathTraversal)
}

func isTaskAutoRetrySkipped(task model.DownloadTask, now time.Time) bool {
	if task.OrganizeRetryCount >= MaxOrganizeAutoRetries {
		return true
	}
	if !task.OrganizeNextRetryAt.IsZero() && now.Before(task.OrganizeNextRetryAt) {
		return true
	}
	return false
}

func isFailureExhausted(f model.OrganizeFailure) bool {
	return f.Permanent || f.Attempts >= MaxOrganizeAutoRetries
}

func isFailureRetryBlocked(f model.OrganizeFailure, now time.Time) bool {
	if isFailureExhausted(f) {
		return true
	}
	if !f.NextRetryAt.IsZero() && now.Before(f.NextRetryAt) {
		return true
	}
	return false
}

func nextFileFailureState(
	prev model.OrganizeFailure,
	hasPrev bool,
	sourcePath, sourceType, torrentHash, status, msg string,
	permanent bool,
	now time.Time,
) model.OrganizeFailure {
	attempts := 1
	if hasPrev && prev.Attempts > 0 {
		attempts = prev.Attempts + 1
	}
	var nextRetry time.Time
	if !permanent && attempts < MaxOrganizeAutoRetries {
		if delay := organizeRetryBackoff(attempts); delay > 0 {
			nextRetry = now.Add(delay)
		}
	}
	return model.OrganizeFailure{
		SourcePath:   sourcePath,
		SourceType:   sourceType,
		TorrentHash:  strings.ToLower(strings.TrimSpace(torrentHash)),
		Status:       status,
		Message:      msg,
		Attempts:     attempts,
		Permanent:    permanent,
		LastFailedAt: now,
		NextRetryAt:  nextRetry,
	}
}

type organizeFailureCache struct {
	st     *store.Store
	prefix string
	loaded bool
	items  map[string]model.OrganizeFailure
}

func (c *organizeFailureCache) ensureLoaded() {
	if c == nil || c.st == nil || c.loaded {
		return
	}
	c.loaded = true
	m, err := c.st.ListOrganizeFailures(c.prefix)
	if err == nil && m != nil {
		c.items = m
	} else {
		c.items = make(map[string]model.OrganizeFailure)
	}
}

func (c *organizeFailureCache) get(path string) (model.OrganizeFailure, bool) {
	if c == nil || c.st == nil || path == "" {
		return model.OrganizeFailure{}, false
	}
	c.ensureLoaded()
	f, ok := c.items[path]
	return f, ok
}

func (c *organizeFailureCache) shouldSkip(path string, now time.Time) bool {
	f, ok := c.get(path)
	if !ok {
		return false
	}
	return isFailureRetryBlocked(f, now)
}

func (c *organizeFailureCache) set(f model.OrganizeFailure) {
	if c == nil || f.SourcePath == "" {
		return
	}
	if !c.loaded {
		c.ensureLoaded()
	}
	if c.items == nil {
		c.items = make(map[string]model.OrganizeFailure)
	}
	c.items[f.SourcePath] = f
}

func (c *organizeFailureCache) clear(path string) {
	if c == nil || !c.loaded || c.items == nil {
		return
	}
	delete(c.items, path)
}

type organizeFailureBuffer struct {
	st      *store.Store
	upserts map[string]model.OrganizeFailure
	clears  map[string]struct{}
}

func (b *organizeFailureBuffer) record(f model.OrganizeFailure, persist bool) {
	if !persist || b == nil || b.st == nil || f.SourcePath == "" {
		return
	}
	if b.upserts == nil {
		b.upserts = make(map[string]model.OrganizeFailure)
	}
	b.upserts[f.SourcePath] = f
	if b.clears != nil {
		delete(b.clears, f.SourcePath)
	}
}

func (b *organizeFailureBuffer) clear(path string, persist bool) {
	if !persist || b == nil || b.st == nil || path == "" {
		return
	}
	if b.upserts != nil {
		delete(b.upserts, path)
	}
	if b.clears == nil {
		b.clears = make(map[string]struct{})
	}
	b.clears[path] = struct{}{}
}

func (b *organizeFailureBuffer) flush() {
	if b == nil || b.st == nil {
		return
	}
	if len(b.clears) > 0 {
		paths := make([]string, 0, len(b.clears))
		for p := range b.clears {
			paths = append(paths, p)
		}
		_ = b.st.DeleteOrganizeFailuresByPaths(paths)
		clear(b.clears)
	}
	if len(b.upserts) > 0 {
		items := make([]*model.OrganizeFailure, 0, len(b.upserts))
		for _, f := range b.upserts {
			cp := f
			items = append(items, &cp)
		}
		_ = b.st.UpsertOrganizeFailuresBatch(items)
		clear(b.upserts)
	}
}

// RetryFailed clears retry backoff/permanent-stop suppression for the targeted failed tasks/files
// and optionally executes the corresponding organize pass immediately.
func (s *Service) RetryFailed(ctx context.Context, req RetryRequest) (*RetryResult, error) {
	if s.st == nil {
		return nil, errors.New("organizer: store is nil")
	}

	hashSet := make(map[string]struct{})
	var hashes []string
	addHash := func(raw string) {
		h := strings.ToLower(strings.TrimSpace(raw))
		if h == "" {
			return
		}
		if _, dup := hashSet[h]; dup {
			return
		}
		hashSet[h] = struct{}{}
		hashes = append(hashes, h)
	}
	addHash(req.TorrentHash)
	for _, h := range req.TorrentHashes {
		addHash(h)
	}

	sourcePath := strings.TrimSpace(req.SourcePath)
	sourceType := strings.ToLower(strings.TrimSpace(req.SourceType))
	if !req.AllFailed && len(hashes) == 0 && sourcePath == "" {
		return nil, errors.New("organizer: torrent_hash, source_path, or all_failed=true is required")
	}

	if !req.AllFailed && sourceType == "" && (len(hashes) > 0 || sourcePath != "") {
		firstHash := ""
		if len(hashes) > 0 {
			firstHash = hashes[0]
		}
		if inferred, err := s.st.FindLatestFailedOrganizeSourceType(firstHash, sourcePath); err == nil && inferred != "" {
			sourceType = inferred
		}
	}

	if sourceType == "education_organize" || sourceType == "emby_unrecognized" {
		return nil, errors.New("该记录来源于教育整理或未识别归位，请前往对应子标签页重新执行")
	}

	res := &RetryResult{}
	runQB := false
	runDirs := false
	runAI := false

	if req.AllFailed {
		if sourceType == "" || sourceType == "qb" {
			n, err := s.st.ResetAllFailedDownloadOrganizeRetries()
			if err != nil {
				return nil, err
			}
			res.ResetTasks += int(n)
			runQB = true
		}
		if sourceType == "" || sourceType == "dir_sync" {
			n, err := s.st.DeleteAllOrganizeFailures("dir_sync")
			if err != nil {
				return nil, err
			}
			res.ResetFiles += int(n)
			runDirs = true
		}
		if sourceType == "" {
			if n, err := s.st.DeleteAllOrganizeFailures(""); err == nil {
				res.ResetFiles += int(n)
			}
		} else if sourceType == "ai_calibrate" {
			n, err := s.st.DeleteAllOrganizeFailures("ai_calibrate")
			if err != nil {
				return nil, err
			}
			res.ResetFiles += int(n)
			runAI = true
		} else if sourceType != "qb" && sourceType != "dir_sync" {
			n, err := s.st.DeleteAllOrganizeFailures(sourceType)
			if err != nil {
				return nil, err
			}
			res.ResetFiles += int(n)
		}
	} else {
		if len(hashes) > 0 {
			for _, h := range hashes {
				if err := s.st.ResetDownloadOrganizeRetry(h); err != nil {
					return nil, err
				}
				res.ResetTasks++
			}
			runQB = true
		}
		if sourcePath != "" {
			if err := s.st.DeleteOrganizeFailuresByPaths([]string{sourcePath}); err != nil {
				return nil, err
			}
			res.ResetFiles++
			if len(hashes) == 0 {
				switch sourceType {
				case "qb":
					runQB = true
				case "ai_calibrate":
					runAI = true
				default:
					runDirs = true
				}
			}
		}
	}

	runNow := true
	if req.RunNow != nil {
		runNow = *req.RunNow
	}
	if runNow {
		cfg := s.getConfig()
		dryRun := req.DryRun || cfg.Organizer.DryRun
		if runQB {
			summary, err := s.SyncCompletedDownloads(ctx, dryRun)
			if err != nil {
				return res, err
			}
			res.QBSummary = summary
		}
		if runDirs {
			summary, err := s.SyncDirectories(ctx, "", dryRun)
			if err != nil {
				return res, err
			}
			res.DirSummary = summary
		}
		if runAI {
			targetDir := ""
			if sourcePath != "" {
				parentDir := filepath.Dir(sourcePath)
				if fi, sErr := os.Stat(parentDir); sErr == nil && fi.IsDir() &&
					isAllowedTargetDir(parentDir, allowedAIOrganizeRoots(cfg.Organizer)) {
					targetDir = parentDir
				}
			}
			summary, err := s.RunAIOrganize(ctx, targetDir, dryRun)
			if err != nil {
				return res, err
			}
			res.DirSummary = summary
		}
	}
	return res, nil
}

// IgnoreFailed permanently suppresses automatic retries for a failed download task (marking it
// organized and releasing delete-protection) and/or a specific source file path.
func (s *Service) IgnoreFailed(ctx context.Context, req IgnoreRequest) error {
	if s.st == nil {
		return errors.New("organizer: store is nil")
	}
	hash := strings.ToLower(strings.TrimSpace(req.TorrentHash))
	sourcePath := strings.TrimSpace(req.SourcePath)
	sourceType := strings.ToLower(strings.TrimSpace(req.SourceType))
	if hash == "" && sourcePath == "" {
		return errors.New("organizer: torrent_hash or source_path is required")
	}
	reason := strings.TrimSpace(req.Reason)
	if reason == "" {
		reason = "已手动忽略"
	}

	if hash != "" {
		if err := s.st.MarkDownloadOrganized(hash, true, reason); err != nil {
			return err
		}
	}
	if sourcePath != "" && hash == "" {
		if sourceType == "" {
			sourceType = "dir_sync"
		}
		now := s.now()
		if err := s.st.UpsertOrganizeFailuresBatch([]*model.OrganizeFailure{{
			SourcePath:   sourcePath,
			SourceType:   sourceType,
			Status:       "ignored",
			Message:      reason,
			Attempts:     MaxOrganizeAutoRetries,
			Permanent:    true,
			LastFailedAt: now,
		}}); err != nil {
			return err
		}
	}
	if _, err := s.st.MarkOrganizeRecordsIgnored(hash, sourcePath); err != nil {
		return err
	}
	return nil
}

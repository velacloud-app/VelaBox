package media

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"time"

	"velabox/internal/applog"
	"velabox/internal/model"
)

const (
	defaultQuickReconcileInterval = 2 * time.Minute
	defaultWatchDebounceQuiet     = 3 * time.Second
	defaultWatchDebounceMax       = 15 * time.Second
	defaultWatchRefreshInterval   = 10 * time.Minute
)

type watchChangeKind int

const (
	watchChangeNone watchChangeKind = iota
	watchChangeDeleteOnly
	watchChangeNeedsScan
)

// isWatchRelevantName returns true if a filesystem event on name (or a directory) could affect
// VelaCinema's indexed videos or sidecar subtitles, while ignoring VelaBox-written NFO/artwork
// files and transient download temp files (.part, .!qB, hidden dotfiles) to avoid self-trigger loops.
func isWatchRelevantName(name string, isDir bool, quarantineNames map[string]bool) bool {
	name = strings.TrimSpace(name)
	if name == "" || strings.HasPrefix(name, ".") {
		return false
	}
	lower := strings.ToLower(name)
	if isDir {
		if quarantineNames[lower] {
			return false
		}
		return true
	}
	// Ignore download client temp/partial files and sidecar metadata/artwork written by VelaBox itself.
	if strings.HasSuffix(lower, ".!qb") || strings.HasSuffix(lower, ".part") ||
		strings.HasSuffix(lower, ".tmp") || strings.HasSuffix(lower, ".crdownload") {
		return false
	}
	ext := strings.ToLower(filepath.Ext(name))
	if supportedVideoExts[ext] {
		return !isJunkSampleFilename(name)
	}
	if supportedSubtitleExts[ext] {
		return true
	}
	return false
}

// ReconcileDisk performs a lightweight, sub-second consistency check between indexed media_files
// in SQLite and actual files on local disk:
//   - Immediately soft-marks missing=1 for indexed files that vanished under accessible library roots
//     (which immediately hides them from all VelaCinema views while preserving watch state during grace).
//   - Immediately restores missing=0 for previously missing files that reappeared on disk.
//   - Hard-prunes expired missing=1 files whose grace window has elapsed, along with empty orphan items.
//   - Detects directory mtime changes or modified video sizes/mtimes and, when triggerScanOnNew is true,
//     kicks off a non-blocking incremental ScanAll to index newly added or renamed files.
//
// If a full library scan is already running, ReconcileDisk returns immediately with SkippedBusy=true.
func (s *Service) ReconcileDisk(ctx context.Context, triggerScanOnNew bool) (model.MediaReconcileResult, error) {
	if s == nil || s.store == nil {
		return model.MediaReconcileResult{}, errors.New("media service store unavailable")
	}
	if ctx == nil {
		ctx = s.baseCtx
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return model.MediaReconcileResult{}, err
	}

	start := time.Now()
	if !s.scanRunning.CompareAndSwap(false, true) {
		return model.MediaReconcileResult{
			SkippedBusy: true,
			DurationMS:  time.Since(start).Milliseconds(),
		}, nil
	}

	s.lifecycleMu.Lock()
	if s.closed {
		s.lifecycleMu.Unlock()
		s.scanRunning.Store(false)
		return model.MediaReconcileResult{}, errors.New("media service closed")
	}
	s.bgWG.Add(1)
	s.lifecycleMu.Unlock()

	var (
		res       model.MediaReconcileResult
		needsScan bool
		firstErr  error
	)

	func() {
		defer s.bgWG.Done()
		defer s.scanRunning.Store(false)

		libs, err := s.store.ListMediaLibraryConfigs()
		if err != nil || len(libs) == 0 {
			libs, err = s.SyncConfiguredLibraries()
			if err != nil {
				firstErr = err
				return
			}
		}

		grace := s.missingGraceWindow
		nowUTC := time.Now().UTC()
		cutoff := nowUTC.Add(-grace)
		totalMutated := 0

		for _, lib := range libs {
			if !lib.Enabled {
				continue
			}
			if err := ctx.Err(); err != nil {
				firstErr = err
				return
			}

			libCheckStart := time.Now().UTC()
			accessibleRoots := make([]string, 0, len(lib.Paths))
			hasLastScan := lib.LastScannedAt != nil && !lib.LastScannedAt.IsZero()
			for _, rawRoot := range lib.Paths {
				root := filepath.Clean(strings.TrimSpace(rawRoot))
				if root == "" || root == "." {
					continue
				}
				rInfo, sErr := os.Stat(root)
				if sErr != nil || !rInfo.IsDir() {
					continue
				}
				accessibleRoots = append(accessibleRoots, root)
				if hasLastScan && rInfo.ModTime().After(*lib.LastScannedAt) {
					needsScan = true
				}
			}
			// Protect against unmounted NAS drives: skip reconciliation if no roots are accessible.
			if len(accessibleRoots) == 0 {
				continue
			}

			indexed, err := s.store.ListMediaFileScanIndex(lib.ID)
			if err != nil {
				if firstErr == nil {
					firstErr = err
				}
				continue
			}

			var newlyMissingIDs []string
			var restoreIDs []string
			var expiredPruneIDs []string
			checkedDirs := make(map[string]struct{})

			checkParentDirMtime := func(dir string) {
				if !hasLastScan || needsScan || dir == "" || dir == "." {
					return
				}
				if _, seen := checkedDirs[dir]; seen {
					return
				}
				checkedDirs[dir] = struct{}{}
				if di, dErr := os.Stat(dir); dErr == nil && di.IsDir() && di.ModTime().After(*lib.LastScannedAt) {
					needsScan = true
				}
			}

			for _, ef := range indexed {
				if err := ctx.Err(); err != nil {
					firstErr = err
					return
				}
				cleanPath := filepath.Clean(strings.TrimSpace(ef.Path))
				if cleanPath == "" || cleanPath == "." {
					continue
				}
				matchedRoot := ""
				for _, ar := range accessibleRoots {
					if isPathUnderDir(ar, cleanPath) {
						matchedRoot = ar
						break
					}
				}
				if matchedRoot == "" {
					// Resides under an inaccessible/unmounted root; preserve intact.
					continue
				}

				res.CheckedFiles++

				// Check parent and grandparent directory mtime for newly added episodes/seasons/movies.
				parentDir := filepath.Dir(cleanPath)
				checkParentDirMtime(parentDir)
				if grandParent := filepath.Dir(parentDir); grandParent != parentDir && isPathUnderDir(matchedRoot, grandParent) {
					checkParentDirMtime(grandParent)
				}

				fi, statErr := os.Stat(cleanPath)
				if statErr != nil {
					if errors.Is(statErr, os.ErrNotExist) {
						if !ef.Missing {
							newlyMissingIDs = append(newlyMissingIDs, ef.ID)
						} else if grace <= 0 || ef.UpdatedAt.IsZero() || !ef.UpdatedAt.UTC().After(cutoff) {
							expiredPruneIDs = append(expiredPruneIDs, ef.ID)
						}
					}
					continue
				}
				if !fi.Mode().IsRegular() {
					continue
				}

				if ef.Missing {
					restoreIDs = append(restoreIDs, ef.ID)
					if ef.Size != fi.Size() || ef.Mtime != fi.ModTime().Unix() {
						needsScan = true
					}
					continue
				}
				if ef.Size != fi.Size() || ef.Mtime != fi.ModTime().Unix() {
					needsScan = true
				}
			}

			if len(newlyMissingIDs) > 0 || len(restoreIDs) > 0 || len(expiredPruneIDs) > 0 {
				marked, restored, pruned, rErr := s.store.ReconcileLibraryMediaFiles(
					lib.ID,
					newlyMissingIDs,
					restoreIDs,
					expiredPruneIDs,
					libCheckStart,
					grace,
				)
				if rErr != nil {
					if firstErr == nil {
						firstErr = rErr
					}
					continue
				}
				res.MarkedMissing += marked
				res.RestoredFiles += restored
				res.PrunedFiles += pruned
				totalMutated += marked + restored + pruned
			}
		}

		if ctx.Err() == nil && totalMutated > 0 {
			if _, err := s.store.SyncMediaLatestAddedAt(); err != nil && firstErr == nil {
				firstErr = err
			}
			if err := s.store.SyncTMDBCollections(); err != nil && firstErr == nil {
				firstErr = err
			}
			s.mirrorCatalogToEmbyItems()
			s.notifyScanComplete()
			applog.Infof("media", "本地文件快速同步完成（耗时 %s）：校验 %d 文件，隐藏失效 %d，恢复 %d，过期清理 %d",
				time.Since(start).Round(time.Millisecond), res.CheckedFiles, res.MarkedMissing, res.RestoredFiles, res.PrunedFiles)
		}
	}()

	// Trigger non-blocking incremental scan if directory mtimes or file sizes/mtimes changed.
	if triggerScanOnNew && needsScan && ctx.Err() == nil {
		if _, err := s.StartScanAsync(false); err == nil {
			res.ScanTriggered = true
		}
	}

	res.DurationMS = time.Since(start).Milliseconds()
	return res, firstErr
}

// isLibraryRootAccessibleForPath returns true when path resides under at least one configured
// library root whose directory is currently mounted and accessible on disk.
func (s *Service) isLibraryRootAccessibleForPath(filePath string) bool {
	if s == nil {
		return false
	}
	cleanPath := filepath.Clean(strings.TrimSpace(filePath))
	if cleanPath == "" || cleanPath == "." {
		return false
	}
	roots := s.collectAccessibleLibraryRoots()
	for _, root := range roots {
		if isPathUnderDir(root, cleanPath) {
			return true
		}
	}
	return false
}

func (s *Service) collectAccessibleLibraryRoots() []string {
	if s == nil {
		return nil
	}
	var rawRoots []string
	if s.store != nil {
		if libs, err := s.store.ListMediaLibraryConfigs(); err == nil {
			for _, lib := range libs {
				if !lib.Enabled {
					continue
				}
				rawRoots = append(rawRoots, lib.Paths...)
			}
		}
	}
	if len(rawRoots) == 0 && s.cfgMgr != nil {
		cfg := s.cfgMgr.ReadOnly()
		rawRoots = append(rawRoots,
			cfg.Organizer.MoviePath,
			cfg.Organizer.TVPath,
			cfg.Organizer.AnimePath,
			cfg.Organizer.EducationPath,
		)
		for _, cl := range cfg.Media.CustomLibraries {
			if cl.Enabled {
				rawRoots = append(rawRoots, cl.Paths...)
			}
		}
	}
	seen := make(map[string]struct{}, len(rawRoots))
	out := make([]string, 0, len(rawRoots))
	for _, r := range rawRoots {
		clean := filepath.Clean(strings.TrimSpace(r))
		if clean == "" || clean == "." {
			continue
		}
		if _, dup := seen[clean]; dup {
			continue
		}
		seen[clean] = struct{}{}
		if fi, err := os.Stat(clean); err == nil && fi.IsDir() {
			out = append(out, clean)
		}
	}
	return out
}

// reconcileMissingFileOnAccess soft-marks a single file missing=1 when live playback or detail
// loading observes os.ErrNotExist while its library root is mounted and accessible.
func (s *Service) reconcileMissingFileOnAccess(mf model.MediaFile) bool {
	if s == nil || s.store == nil || mf.ID == "" || mf.Missing {
		return false
	}
	cleanPath := filepath.Clean(strings.TrimSpace(mf.Path))
	if cleanPath == "" || cleanPath == "." {
		return false
	}
	if _, err := os.Stat(cleanPath); !errors.Is(err, os.ErrNotExist) {
		return false
	}
	if !s.isLibraryRootAccessibleForPath(cleanPath) {
		return false
	}
	changed, err := s.store.MarkMediaFileMissingByID(mf.ID)
	if err != nil || !changed {
		return false
	}
	applog.Infof("media", "访问校验检测到文件已删除，已即时从媒体影院隐藏: %s", filepath.Base(cleanPath))
	s.mirrorCatalogToEmbyItems()
	s.notifyScanComplete()
	return true
}

// filterLiveFilesOnAccess verifies active file versions of a single item on access (typically 1-3 files)
// and immediately soft-marks any file that has disappeared under a mounted library root.
func (s *Service) filterLiveFilesOnAccess(files []model.MediaFile) []model.MediaFile {
	if len(files) == 0 || s == nil {
		return files
	}
	live := make([]model.MediaFile, 0, len(files))
	for _, f := range files {
		if s.reconcileMissingFileOnAccess(f) {
			continue
		}
		live = append(live, f)
	}
	return live
}

func (s *Service) notifyWatchRootsChanged() {
	if s == nil || s.watchRefreshCh == nil {
		return
	}
	select {
	case s.watchRefreshCh <- struct{}{}:
	default:
	}
}

const (
	defaultWatchSafetyReconcileInterval = 6 * time.Hour
)

func (s *Service) runQuickReconcileLoop(ctx context.Context, interval time.Duration) {
	defer s.bgWG.Done()
	// When Linux inotify is active and the caller did not override quickReconcileInterval
	// to a custom short test interval, back off full-disk stat walks to a 6-hour safety net
	// (re-checking watcher health every 10 minutes so fallback stays automatic if inotify exits).
	useWatchBackoff := interval >= defaultQuickReconcileInterval
	lastReconcile := time.Now()
	tickInterval := interval
	if useWatchBackoff {
		tickInterval = interval
	}
	ticker := time.NewTicker(tickInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			if s.cfgMgr != nil && !s.cfgMgr.ReadOnly().Media.Enabled {
				continue
			}
			if useWatchBackoff && s.watchActive.Load() && time.Since(lastReconcile) < defaultWatchSafetyReconcileInterval {
				continue
			}
			lastReconcile = time.Now()
			if _, err := s.ReconcileDisk(ctx, true); err != nil && !errors.Is(err, context.Canceled) && s.logger != nil {
				s.logger.Warn("media quick reconcile failed", "err", err)
			}
		case <-ctx.Done():
			return
		case <-s.stopCh:
			return
		}
	}
}

// dispatchWatchSync runs the appropriate sync action once debounced filesystem events settle.
func (s *Service) dispatchWatchSync(ctx context.Context, kind watchChangeKind) {
	if s == nil || kind == watchChangeNone || ctx.Err() != nil {
		return
	}
	if s.cfgMgr != nil && !s.cfgMgr.ReadOnly().Media.Enabled {
		return
	}
	switch kind {
	case watchChangeDeleteOnly:
		if _, err := s.ReconcileDisk(ctx, false); err != nil && !errors.Is(err, context.Canceled) && s.logger != nil {
			s.logger.Warn("watcher delete reconcile failed", "err", err)
		}
	case watchChangeNeedsScan:
		if _, err := s.ScanAll(ctx, false); err != nil && !errors.Is(err, ErrScanAlreadyRunning) && !errors.Is(err, context.Canceled) && s.logger != nil {
			s.logger.Warn("watcher incremental scan failed", "err", err)
		}
	}
}

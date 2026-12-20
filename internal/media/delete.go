package media

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"

	"velabox/internal/model"
)

var (
	// ErrMediaItemLocked is returned when the item (or an ancestor/descendant) is protected by keep_forever.
	ErrMediaItemLocked = errors.New("该媒体已开启「永不清理」保护锁定，请先解除锁定后再删除")
	// ErrMediaActivelyStreaming is returned when a target file currently has an active direct or WebDAV stream.
	ErrMediaActivelyStreaming = errors.New("该媒体正在播放中，请先停止播放后再删除")
	// ErrMediaPathUnsafe is returned when a target file escapes configured media library roots or resides inside DataDir.
	ErrMediaPathUnsafe = errors.New("媒体文件路径不在已配置的媒体库安全目录内，已拒绝删除")
	// ErrMediaDeleteDisabled is returned when built-in VelaCinema media deletion is disabled.
	ErrMediaDeleteDisabled = errors.New("内置媒体中心未启用，无法删除媒体")
)

var (
	deleteSidecarTextExts = map[string]bool{
		".srt": true,
		".ass": true,
		".ssa": true,
		".vtt": true,
		".sup": true,
		".sub": true,
		".idx": true,
		".nfo": true,
	}

	deleteArtworkImageExts = map[string]bool{
		".jpg":  true,
		".jpeg": true,
		".png":  true,
		".webp": true,
	}

	deleteStemArtworkSuffixes = []string{
		"-poster",
		"-fanart",
		"-backdrop",
		"-clearlogo",
		"-logo",
		"-thumb",
		"-landscape",
	}

	deleteManagedDirExactFiles = map[string]bool{
		"movie.nfo":  true,
		"tvshow.nfo": true,
		"season.nfo": true,
		".ds_store":  true,
		"thumbs.db":  true,
	}

	deleteManagedDirArtStems = map[string]bool{
		"poster":    true,
		"fanart":    true,
		"backdrop":  true,
		"clearlogo": true,
		"logo":      true,
		"folder":    true,
		"thumb":     true,
		"landscape": true,
	}

	deleteSubtitleSubdirNames = []string{
		"Subs", "subs",
		"Subtitles", "subtitles",
		"Sub", "sub",
	}

	deleteExtraVideoExts = map[string]bool{
		".mts":  true,
		".mpg":  true,
		".mpeg": true,
		".vob":  true,
		".iso":  true,
		".strm": true,
		".ogm":  true,
		".divx": true,
		".3gp":  true,
	}
)

// DeleteItem deletes a media item (movie, series, season, episode, or video), its descendant
// hierarchy, and optionally its on-disk video files, stem-matched sidecars, and now-empty
// managed directories while keeping organized_sources intact.
func (s *Service) DeleteItem(ctx context.Context, itemID string, opts model.MediaDeleteOptions) (*model.MediaDeleteResult, error) {
	if s == nil || s.store == nil {
		return nil, errors.New("media service store unavailable")
	}
	if s.cfgMgr != nil && !s.cfgMgr.ReadOnly().Media.Enabled {
		return nil, ErrMediaDeleteDisabled
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}

	itemID = strings.TrimSpace(itemID)
	if itemID == "" {
		return nil, sql.ErrNoRows
	}

	// 1. Serialize pending progress flush first so watch state is up-to-date before lock/delete checks.
	_ = s.FlushPendingProgress()

	item, err := s.store.GetMediaItem(itemID, "default")
	if err != nil {
		return nil, err
	}

	// 2. Enforce keep_forever protection across all profiles and full hierarchy (upward & downward).
	locked, lockedByID, err := s.store.HasKeepForeverLock(item.ID)
	if err != nil {
		return nil, err
	}
	if locked && !opts.Force {
		return nil, fmt.Errorf("%w (item=%s)", ErrMediaItemLocked, lockedByID)
	}

	// 3. Collect all media_files associated with this item and its descendants.
	files, err := s.store.ListMediaFilesCascade(item.ID)
	if err != nil {
		return nil, err
	}
	descDirs, _ := s.store.ListMediaItemDescendantDirs(item.ID)

	res := &model.MediaDeleteResult{
		ItemID:         item.ID,
		ItemType:       item.ItemType,
		Title:          item.Title,
		RemovedItemIDs: []string{},
	}

	// 4. Preflight validation before mutating anything on disk or terminating streams.
	var (
		libRoots        []string
		dataDirResolved string
		cleanFilePaths  = make([]string, len(files))
	)
	if opts.DeleteFiles {
		libRoots, dataDirResolved = s.collectDeleteLibraryRoots()
		for i, f := range files {
			cleanPath, vErr := validateMediaDeletePath(f.Path, libRoots, dataDirResolved)
			if vErr != nil {
				return nil, vErr
			}
			cleanFilePaths[i] = cleanPath
			if !opts.Force && s.isDirectOrWebDAVStreaming(cleanPath) {
				return nil, fmt.Errorf("%w: %s", ErrMediaActivelyStreaming, filepath.Base(cleanPath))
			}
		}
	}

	// 5. Terminate active HLS & live remux sessions for all target files.
	if s.transcode != nil {
		for _, f := range files {
			s.transcode.StopSessionsForFile(f.ID)
			s.transcode.StopSessionsForPath(f.Path)
		}
	}

	// 6. Unlink video files, stem-matched sidecars, and empty managed directories when requested.
	if opts.DeleteFiles {
		candidateDirs := make(map[string]struct{})
		var unlinkedPaths []string
		missingCount := 0

		for i := range files {
			if ctx != nil {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
			}
			cleanPath := cleanFilePaths[i]
			candidateDirs[filepath.Dir(cleanPath)] = struct{}{}

			existed, delBytes, recBytes, uErr := unlinkVideoFile(cleanPath)
			if uErr != nil {
				return nil, fmt.Errorf("remove media file %q: %w", filepath.Base(cleanPath), uErr)
			}
			if !existed {
				missingCount++
			} else {
				res.DeletedFiles = append(res.DeletedFiles, cleanPath)
				res.DeletedBytes += delBytes
				res.ReclaimedBytes += recBytes
			}
			// Always check sidecars for cleanPath even if video was already absent on disk.
			unlinkedPaths = append(unlinkedPaths, cleanPath)
		}

		// Clean stem-matched sidecars after all target videos are unlinked.
		seenSidecar := make(map[string]struct{})
		for _, vp := range unlinkedPaths {
			removed, delBytes, recBytes := removeStemSidecars(vp, libRoots, dataDirResolved, seenSidecar)
			res.DeletedSidecars = append(res.DeletedSidecars, removed...)
			res.DeletedBytes += delBytes
			res.ReclaimedBytes += recBytes
		}

		// Include item/descendant dirs strictly inside library roots so empty season/series containers
		// with leftover metadata are cleaned too.
		for _, d := range descDirs {
			if cleanDir := cleanAbsPath(d); cleanDir != "" {
				resolvedDir := evalSymlinksBestEffort(cleanDir)
				if isStrictlyInsideDeleteRoot(resolvedDir, libRoots, dataDirResolved) {
					candidateDirs[cleanDir] = struct{}{}
				}
			}
		}

		// Prune empty leaf and ancestor directories deepest-first.
		removedDirs, dirSidecars, dirDelBytes, dirRecBytes := s.cleanupManagedEmptyDirs(
			candidateDirs, item.LibraryID, libRoots, dataDirResolved, seenSidecar,
		)
		res.DeletedSidecars = append(res.DeletedSidecars, dirSidecars...)
		res.RemovedDirs = append(res.RemovedDirs, removedDirs...)
		res.DeletedBytes += dirDelBytes
		res.ReclaimedBytes += dirRecBytes

		res.FilesDeletedOnDisk = len(res.DeletedFiles) > 0 || len(res.DeletedSidecars) > 0 || len(res.RemovedDirs) > 0
		if missingCount > 0 && len(files) > 0 {
			if missingCount == len(files) {
				res.Warning = "磁盘文件已不存在，已清理媒体库索引记录"
			} else {
				res.Warning = fmt.Sprintf("其中 %d 个磁盘文件已不存在，其余文件与媒体库索引均已清理", missingCount)
			}
		}
	}

	// 7. Execute transactional DB cascade deletion and purge pending/in-flight progress under flushMu
	// so the 30s background flusher can NEVER resurrect deleted watch states.
	s.flushMu.Lock()
	_ = s.flushPendingProgressLocked()
	removedIDs, err := s.store.DeleteMediaItemCascade(item.ID)
	if err == nil && len(removedIDs) > 0 {
		s.purgeBufferedProgress(removedIDs...)
	}
	s.flushMu.Unlock()
	if err != nil {
		return nil, err
	}

	res.Deleted = true
	if removedIDs != nil {
		res.RemovedItemIDs = removedIDs
	}

	// 8. Refresh derived state (keep organized_sources intact!).
	if item.ItemType == "movie" || item.ItemType == "series" || len(removedIDs) > 0 {
		_ = s.store.SyncTMDBCollections()
	}
	s.mirrorCatalogToEmbyItems()
	s.notifyScanComplete()
	s.notifyMediaDeleted()

	return res, nil
}

// DeleteFile deletes a single media_files version (and optionally its on-disk file, stem-matched
// sidecars, and empty managed directory). If it was the last active file of its owning movie,
// episode, or video, the owning item (and any now-empty season/series) is pruned from SQLite too.
func (s *Service) DeleteFile(ctx context.Context, fileID string, opts model.MediaDeleteOptions) (*model.MediaDeleteResult, error) {
	if s == nil || s.store == nil {
		return nil, errors.New("media service store unavailable")
	}
	if s.cfgMgr != nil && !s.cfgMgr.ReadOnly().Media.Enabled {
		return nil, ErrMediaDeleteDisabled
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}

	fileID = strings.TrimSpace(fileID)
	if fileID == "" {
		return nil, sql.ErrNoRows
	}

	// 1. Flush pending progress first, then verify file exists.
	_ = s.FlushPendingProgress()

	mf, err := s.store.GetMediaFile(fileID)
	if err != nil {
		return nil, err
	}

	var (
		itemType  string
		title     string
		libraryID string
	)
	if item, iErr := s.store.GetMediaItem(mf.ItemID, "default"); iErr == nil && item != nil {
		itemType = item.ItemType
		title = item.Title
		libraryID = item.LibraryID
	}

	// 2. Check keep_forever lock across full hierarchy for the owning item.
	locked, lockedByID, err := s.store.HasKeepForeverLock(mf.ItemID)
	if err != nil {
		return nil, err
	}
	if locked && !opts.Force {
		return nil, fmt.Errorf("%w (item=%s)", ErrMediaItemLocked, lockedByID)
	}

	res := &model.MediaDeleteResult{
		ItemID:         mf.ItemID,
		FileID:         mf.ID,
		ItemType:       itemType,
		Title:          title,
		RemovedItemIDs: []string{},
	}

	// 3. Preflight containment & active direct/WebDAV stream checks.
	var (
		libRoots        []string
		dataDirResolved string
		cleanPath       string
	)
	if opts.DeleteFiles {
		libRoots, dataDirResolved = s.collectDeleteLibraryRoots()
		cleanPath, err = validateMediaDeletePath(mf.Path, libRoots, dataDirResolved)
		if err != nil {
			return nil, err
		}
		if !opts.Force && s.isDirectOrWebDAVStreaming(cleanPath) {
			return nil, fmt.Errorf("%w: %s", ErrMediaActivelyStreaming, filepath.Base(cleanPath))
		}
	}

	// 4. Stop active HLS and live remux sessions for this file.
	if s.transcode != nil {
		s.transcode.StopSessionsForFile(mf.ID)
		s.transcode.StopSessionsForPath(mf.Path)
	}

	// 5. Disk deletion when requested.
	if opts.DeleteFiles {
		existed, delBytes, recBytes, uErr := unlinkVideoFile(cleanPath)
		if uErr != nil {
			return nil, fmt.Errorf("remove media file %q: %w", filepath.Base(cleanPath), uErr)
		}
		if !existed {
			res.Warning = "磁盘文件已不存在，已清理媒体库索引记录"
		} else {
			res.DeletedFiles = append(res.DeletedFiles, cleanPath)
			res.DeletedBytes += delBytes
			res.ReclaimedBytes += recBytes
		}

		seenSidecar := make(map[string]struct{})
		removedSubs, subDelBytes, subRecBytes := removeStemSidecars(cleanPath, libRoots, dataDirResolved, seenSidecar)
		res.DeletedSidecars = append(res.DeletedSidecars, removedSubs...)
		res.DeletedBytes += subDelBytes
		res.ReclaimedBytes += subRecBytes

		candidateDirs := map[string]struct{}{
			filepath.Dir(cleanPath): {},
		}
		removedDirs, dirSidecars, dirDelBytes, dirRecBytes := s.cleanupManagedEmptyDirs(
			candidateDirs, libraryID, libRoots, dataDirResolved, seenSidecar,
		)
		res.DeletedSidecars = append(res.DeletedSidecars, dirSidecars...)
		res.RemovedDirs = append(res.RemovedDirs, removedDirs...)
		res.DeletedBytes += dirDelBytes
		res.ReclaimedBytes += dirRecBytes
		res.FilesDeletedOnDisk = len(res.DeletedFiles) > 0 || len(res.DeletedSidecars) > 0 || len(res.RemovedDirs) > 0
	}

	// 6. Execute DB file deletion + optional parent item/season/series pruning under flushMu.
	s.flushMu.Lock()
	_ = s.flushPendingProgressLocked()
	removedIDs, err := s.store.DeleteMediaFileByID(mf.ID)
	if err == nil && len(removedIDs) > 0 {
		s.purgeBufferedProgress(removedIDs...)
	}
	s.flushMu.Unlock()
	if err != nil {
		return nil, err
	}

	res.Deleted = true
	if removedIDs != nil {
		res.RemovedItemIDs = removedIDs
	}

	// 7. Refresh derived state (organized_sources stays untouched).
	if len(removedIDs) > 0 {
		_ = s.store.SyncTMDBCollections()
	}
	s.mirrorCatalogToEmbyItems()
	s.notifyScanComplete()
	s.notifyMediaDeleted()

	return res, nil
}

// collectDeleteLibraryRoots returns resolved paths strictly for configured media library roots ONLY
// (NEVER DataDir, NEVER download save paths, NEVER SyncDirs sources, NEVER Unknown/Quarantine).
func (s *Service) collectDeleteLibraryRoots() (roots []string, dataDirResolved string) {
	seen := make(map[string]struct{})
	addRoot := func(raw string) {
		p := strings.TrimSpace(raw)
		if p == "" {
			return
		}
		resolved := evalSymlinksBestEffort(p)
		if resolved == "" || resolved == "." || resolved == string(filepath.Separator) {
			return
		}
		if _, dup := seen[resolved]; dup {
			return
		}
		seen[resolved] = struct{}{}
		roots = append(roots, resolved)
	}

	if s != nil && s.cfgMgr != nil {
		cfg := s.cfgMgr.ReadOnly()
		addRoot(cfg.Organizer.MoviePath)
		addRoot(cfg.Organizer.TVPath)
		addRoot(cfg.Organizer.AnimePath)
		addRoot(cfg.Organizer.EducationPath)
		for _, cl := range cfg.Media.CustomLibraries {
			for _, p := range cl.Paths {
				addRoot(p)
			}
		}
		if rawDD := strings.TrimSpace(cfg.Server.DataDir); rawDD != "" {
			if dd := evalSymlinksBestEffort(rawDD); dd != "" && dd != "." && dd != string(filepath.Separator) {
				dataDirResolved = dd
			}
		}
	}

	if s != nil && s.store != nil {
		if libs, err := s.store.ListMediaLibraryConfigs(); err == nil {
			for _, lib := range libs {
				for _, p := range lib.Paths {
					addRoot(p)
				}
			}
		}
	}

	sort.Strings(roots)
	return roots, dataDirResolved
}

func isStrictlyInsideDeleteRoot(resolvedTarget string, libRoots []string, dataDirResolved string) bool {
	target := filepath.Clean(strings.TrimSpace(resolvedTarget))
	if target == "" || target == "." || target == string(filepath.Separator) || len(libRoots) == 0 {
		return false
	}

	// Never delete anything inside DataDir unless a configured library root is explicitly nested strictly deeper than DataDir.
	if dataDirResolved != "" && isPathUnderDir(dataDirResolved, target) {
		allowedNested := false
		for _, root := range libRoots {
			if root != dataDirResolved && isPathUnderDir(dataDirResolved, root) && target != root && isPathUnderDir(root, target) {
				allowedNested = true
				break
			}
		}
		if !allowedNested {
			return false
		}
	}

	for _, root := range libRoots {
		if target != root && isPathUnderDir(root, target) {
			return true
		}
	}
	return false
}

func validateMediaDeletePath(rawPath string, libRoots []string, dataDirResolved string) (string, error) {
	trimmed := strings.TrimSpace(rawPath)
	if trimmed == "" || hasPathTraversalSegment(trimmed) {
		return "", fmt.Errorf("%w: invalid path", ErrMediaPathUnsafe)
	}
	clean := cleanAbsPath(trimmed)
	if clean == "" || clean == "." || clean == string(filepath.Separator) {
		return "", fmt.Errorf("%w: invalid root path", ErrMediaPathUnsafe)
	}

	parentDir := filepath.Dir(clean)
	base := filepath.Base(clean)
	if parentDir == clean || base == "" || base == "." || base == ".." {
		return "", fmt.Errorf("%w: invalid file path", ErrMediaPathUnsafe)
	}

	var resolvedParent string
	if rp, err := filepath.EvalSymlinks(parentDir); err == nil {
		resolvedParent = filepath.Clean(rp)
	} else if os.IsNotExist(err) {
		resolvedParent = evalSymlinksBestEffort(parentDir)
	} else {
		return "", fmt.Errorf("%w: %v", ErrMediaPathUnsafe, err)
	}

	// Check containment of the file location itself (using its resolved parent directory)
	// so parent symlink escapes are blocked while unlinking a leaf symlink only removes the symlink.
	resolvedCandidate := filepath.Clean(filepath.Join(resolvedParent, base))
	if !isStrictlyInsideDeleteRoot(resolvedCandidate, libRoots, dataDirResolved) {
		return "", fmt.Errorf("%w: %s", ErrMediaPathUnsafe, clean)
	}

	if lfi, err := os.Lstat(clean); err == nil {
		if lfi.IsDir() {
			return "", fmt.Errorf("%w: refusing to unlink directory %s", ErrMediaPathUnsafe, clean)
		}
	} else if !os.IsNotExist(err) {
		return "", fmt.Errorf("%w: %v", ErrMediaPathUnsafe, err)
	}

	return clean, nil
}

func unlinkVideoFile(cleanPath string) (existed bool, deletedBytes int64, reclaimedBytes int64, err error) {
	lfi, err := os.Lstat(cleanPath)
	if err != nil {
		if os.IsNotExist(err) {
			return false, 0, 0, nil
		}
		return false, 0, 0, err
	}
	if lfi.IsDir() {
		return false, 0, 0, fmt.Errorf("%w: target is directory", ErrMediaPathUnsafe)
	}

	isSymlink := lfi.Mode()&os.ModeSymlink != 0
	var size int64
	var nlink uint64 = 1
	if !isSymlink {
		size = lfi.Size()
		if size < 0 {
			size = 0
		}
		nlink = fileNlink(lfi)
	}

	if err := os.Remove(cleanPath); err != nil {
		if os.IsNotExist(err) {
			return false, 0, 0, nil
		}
		return false, 0, 0, err
	}

	if isSymlink {
		return true, 0, 0, nil
	}
	reclaimed := int64(0)
	if nlink <= 1 {
		reclaimed = size
	}
	return true, size, reclaimed, nil
}

func unlinkManagedSidecarFile(path string, libRoots []string, dataDirResolved string) (removed bool, deletedBytes int64, reclaimedBytes int64) {
	clean, err := validateMediaDeletePath(path, libRoots, dataDirResolved)
	if err != nil {
		return false, 0, 0
	}
	lfi, err := os.Lstat(clean)
	if err != nil || lfi.IsDir() {
		return false, 0, 0
	}
	isSymlink := lfi.Mode()&os.ModeSymlink != 0
	var size int64
	var nlink uint64 = 1
	if !isSymlink {
		size = lfi.Size()
		if size < 0 {
			size = 0
		}
		nlink = fileNlink(lfi)
	}
	if err := os.Remove(clean); err != nil {
		return false, 0, 0
	}
	if isSymlink {
		return true, 0, 0
	}
	reclaimed := int64(0)
	if nlink <= 1 {
		reclaimed = size
	}
	return true, size, reclaimed
}

func fileNlink(fi os.FileInfo) uint64 {
	if fi == nil || fi.Sys() == nil {
		return 1
	}
	v := reflect.ValueOf(fi.Sys())
	if v.Kind() == reflect.Pointer {
		if v.IsNil() {
			return 1
		}
		v = v.Elem()
	}
	if v.Kind() != reflect.Struct {
		return 1
	}
	n := readStructUintField(v, "Nlink")
	if n == 0 {
		return 1
	}
	return n
}

func isAnyVideoExt(ext string) bool {
	low := strings.ToLower(strings.TrimSpace(ext))
	return supportedVideoExts[low] || deleteExtraVideoExts[low]
}

func deleteStemMatchesSidecar(lowerStem, lowerName string) bool {
	if lowerStem == "" || !strings.HasPrefix(lowerName, lowerStem) {
		return false
	}
	rest := lowerName[len(lowerStem):]
	if len(rest) == 0 {
		return false
	}
	return rest[0] == '.' || rest[0] == '-' || rest[0] == '_'
}

func isStemMatchedSidecarFilename(lowerStem, name string) bool {
	ext := strings.ToLower(filepath.Ext(name))
	lowerName := strings.ToLower(name)
	if deleteSidecarTextExts[ext] {
		return deleteStemMatchesSidecar(lowerStem, lowerName)
	}
	if deleteArtworkImageExts[ext] {
		nameNoExt := strings.TrimSuffix(lowerName, ext)
		for _, suffix := range deleteStemArtworkSuffixes {
			if nameNoExt == lowerStem+suffix {
				return true
			}
		}
	}
	return false
}

func removeStemSidecars(
	videoPath string,
	libRoots []string,
	dataDirResolved string,
	seen map[string]struct{},
) (removed []string, deletedBytes int64, reclaimedBytes int64) {
	dir := filepath.Dir(videoPath)
	base := filepath.Base(videoPath)
	stem := strings.TrimSuffix(base, filepath.Ext(base))
	if stem == "" {
		return nil, 0, 0
	}
	lowerStem := strings.ToLower(stem)

	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, 0, 0
	}

	// Collect stems of surviving video files in dir so shared or longer-stem sidecars are never touched.
	var survivingStems []string
	exactStemSurvives := false
	for _, ent := range entries {
		if ent.IsDir() {
			continue
		}
		name := ent.Name()
		if !isAnyVideoExt(filepath.Ext(name)) {
			continue
		}
		otherStem := strings.ToLower(strings.TrimSuffix(name, filepath.Ext(name)))
		if otherStem == "" {
			continue
		}
		survivingStems = append(survivingStems, otherStem)
		if otherStem == lowerStem {
			exactStemSurvives = true
		}
	}

	ownedBySurvivor := func(lowerName string) bool {
		for _, otherStem := range survivingStems {
			if len(otherStem) >= len(lowerStem) && deleteStemMatchesSidecar(otherStem, lowerName) {
				return true
			}
		}
		return false
	}

	tryRemove := func(p string) {
		cp := filepath.Clean(p)
		if _, dup := seen[cp]; dup {
			return
		}
		ok, db, rb := unlinkManagedSidecarFile(cp, libRoots, dataDirResolved)
		if ok {
			seen[cp] = struct{}{}
			removed = append(removed, cp)
			deletedBytes += db
			reclaimedBytes += rb
		}
	}

	// 1. Same directory stem-matched subtitles, NFO, and artwork.
	for _, ent := range entries {
		if ent.IsDir() {
			continue
		}
		name := ent.Name()
		if !isStemMatchedSidecarFilename(lowerStem, name) {
			continue
		}
		if ownedBySurvivor(strings.ToLower(name)) {
			continue
		}
		tryRemove(filepath.Join(dir, name))
	}

	// 2. Subs/, Subtitles/, Sub/ subdirectories (stem-matched files and Subs/<videoStem>/ folder).
	seenSubDir := make(map[string]struct{})
	for _, subName := range deleteSubtitleSubdirNames {
		subDir := filepath.Join(dir, subName)
		fi, sErr := os.Lstat(subDir)
		if sErr != nil || !fi.IsDir() || fi.Mode()&os.ModeSymlink != 0 {
			continue
		}
		resolvedSub := evalSymlinksBestEffort(subDir)
		if _, dup := seenSubDir[resolvedSub]; dup {
			continue
		}
		seenSubDir[resolvedSub] = struct{}{}
		if !isStrictlyInsideDeleteRoot(resolvedSub, libRoots, dataDirResolved) {
			continue
		}

		subEntries, rErr := os.ReadDir(subDir)
		if rErr != nil {
			continue
		}
		for _, se := range subEntries {
			name := se.Name()
			if se.IsDir() {
				// Scene releases place per-video subtitles under Subs/<videoStem>/.
				if !exactStemSurvives && strings.EqualFold(name, stem) {
					stemSubDir := filepath.Join(subDir, name)
					if sfi, lErr := os.Lstat(stemSubDir); lErr == nil && sfi.IsDir() && sfi.Mode()&os.ModeSymlink == 0 {
						if leafEntries, leErr := os.ReadDir(stemSubDir); leErr == nil {
							for _, le := range leafEntries {
								if le.IsDir() {
									continue
								}
								if deleteSidecarTextExts[strings.ToLower(filepath.Ext(le.Name()))] {
									tryRemove(filepath.Join(stemSubDir, le.Name()))
								}
							}
						}
						_ = os.Remove(stemSubDir) // succeeds only if empty
					}
				}
				continue
			}
			ext := strings.ToLower(filepath.Ext(name))
			if !deleteSidecarTextExts[ext] {
				continue
			}
			lowerName := strings.ToLower(name)
			if !deleteStemMatchesSidecar(lowerStem, lowerName) {
				continue
			}
			if ownedBySurvivor(lowerName) {
				continue
			}
			tryRemove(filepath.Join(subDir, name))
		}
	}

	sort.Strings(removed)
	return removed, deletedBytes, reclaimedBytes
}

func isManagedDirMetadataFilename(name string) bool {
	low := strings.ToLower(strings.TrimSpace(name))
	if low == "" {
		return false
	}
	if deleteManagedDirExactFiles[low] {
		return true
	}
	ext := filepath.Ext(low)
	if !deleteArtworkImageExts[ext] {
		return false
	}
	stem := strings.TrimSuffix(low, ext)
	if deleteManagedDirArtStems[stem] {
		return true
	}
	if reSeasonPoster.MatchString(low) || (strings.HasPrefix(stem, "season") && strings.HasSuffix(stem, "-poster")) {
		return true
	}
	return false
}

// dirHasSurvivingVideoRecursive reports whether dir or any subdirectory underneath it still contains
// a video file (ignoring symlinks to directories to avoid cycles or escaping).
func dirHasSurvivingVideoRecursive(dir string) bool {
	found := false
	_ = filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d == nil {
			return nil
		}
		if d.Type()&os.ModeSymlink != 0 {
			// A symlinked video file still counts as a surviving video file; symlinked dirs are not followed.
			if isAnyVideoExt(filepath.Ext(d.Name())) {
				found = true
				return fs.SkipAll
			}
			return nil
		}
		if d.IsDir() {
			return nil
		}
		if isAnyVideoExt(filepath.Ext(d.Name())) {
			found = true
			return fs.SkipAll
		}
		return nil
	})
	return found
}

func (s *Service) cleanupManagedEmptyDirs(
	candidateDirs map[string]struct{},
	libraryID string,
	libRoots []string,
	dataDirResolved string,
	seenSidecar map[string]struct{},
) (removedDirs []string, removedSidecars []string, deletedBytes int64, reclaimedBytes int64) {
	if len(candidateDirs) == 0 {
		return nil, nil, 0, 0
	}

	dirs := make([]string, 0, len(candidateDirs))
	for d := range candidateDirs {
		if clean := cleanAbsPath(d); clean != "" {
			dirs = append(dirs, clean)
		}
	}
	// Clean deepest directories first so child season dirs are removed before evaluating parent series dirs.
	sort.Slice(dirs, func(i, j int) bool {
		if len(dirs[i]) != len(dirs[j]) {
			return len(dirs[i]) > len(dirs[j])
		}
		return dirs[i] > dirs[j]
	})

	removedDirSet := make(map[string]struct{})
	for _, startDir := range dirs {
		cur := startDir
		for cur != "" && cur != "." && cur != string(filepath.Separator) {
			if _, already := removedDirSet[cur]; already {
				parent := filepath.Dir(cur)
				if parent == cur {
					break
				}
				cur = parent
				continue
			}

			fi, err := os.Lstat(cur)
			if err != nil {
				if os.IsNotExist(err) {
					parent := filepath.Dir(cur)
					if parent == cur {
						break
					}
					cur = parent
					continue
				}
				break
			}
			if !fi.IsDir() || fi.Mode()&os.ModeSymlink != 0 {
				break
			}

			resolvedCur := evalSymlinksBestEffort(cur)
			if !isStrictlyInsideDeleteRoot(resolvedCur, libRoots, dataDirResolved) {
				break
			}
			if s.isProtectedCategoryOrRootDir(libraryID, cur) || s.isProtectedCategoryOrRootDir(libraryID, resolvedCur) {
				break
			}
			if dirHasSurvivingVideoRecursive(cur) {
				break
			}

			// Zero surviving videos under cur: remove VelaBox-managed metadata/artwork & empty Subs dirs.
			entries, rErr := os.ReadDir(cur)
			if rErr != nil {
				break
			}
			for _, ent := range entries {
				name := ent.Name()
				fullPath := filepath.Join(cur, name)
				if ent.IsDir() {
					low := strings.ToLower(name)
					if low == "subs" || low == "subtitles" || low == "sub" {
						if sfi, lErr := os.Lstat(fullPath); lErr == nil && sfi.IsDir() && sfi.Mode()&os.ModeSymlink == 0 {
							_ = os.Remove(fullPath) // only removes if empty
						}
					}
					continue
				}
				if !isManagedDirMetadataFilename(name) {
					continue
				}
				cp := filepath.Clean(fullPath)
				if _, dup := seenSidecar[cp]; dup {
					continue
				}
				if ok, db, rb := unlinkManagedSidecarFile(cp, libRoots, dataDirResolved); ok {
					seenSidecar[cp] = struct{}{}
					removedSidecars = append(removedSidecars, cp)
					deletedBytes += db
					reclaimedBytes += rb
				}
			}

			// Attempt to remove directory only if completely empty (protects any unknown user files).
			remEntries, rErr2 := os.ReadDir(cur)
			if rErr2 != nil || len(remEntries) > 0 {
				break
			}
			if err := os.Remove(cur); err != nil {
				break
			}
			removedDirSet[cur] = struct{}{}
			removedDirs = append(removedDirs, cur)

			parent := filepath.Dir(cur)
			if parent == cur {
				break
			}
			cur = parent
		}
	}

	sort.Strings(removedSidecars)
	return removedDirs, removedSidecars, deletedBytes, reclaimedBytes
}

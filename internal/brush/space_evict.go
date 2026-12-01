package brush

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"velabox/internal/config"
	"velabox/internal/model"
	"velabox/internal/qb"
	"velabox/internal/storage"
	"velabox/internal/store"
)

// Compile-time assertion that *Engine satisfies storage.BrushEvictor.
var _ storage.BrushEvictor = (*Engine)(nil)

// qbPathMapper is an optional interface a QBClient implementation may provide
// to map qBittorrent host paths into local container paths.
type qbPathMapper interface {
	MapPath(qbPath string) (string, error)
}

// spaceEvictFileLinkFn and spaceEvictStatFSFn default to storage.FileLinkInfo and
// storage.StatFS and may be overridden in unit tests to simulate multi-mount devices.
var (
	spaceEvictFileLinkFn storage.FileLinkFunc = storage.FileLinkInfo
	spaceEvictStatFSFn   storage.StatFSFunc   = storage.StatFS
)

type evictCandidate struct {
	normHash    string
	qbHash      string
	rows        []model.BrushTorrent
	qt          model.QBTorrent
	title       string
	displayPath string
	totalSize   int64
	reclaimable int64
	nlink       uint64
	priority    int
	reason      string
	ratio       float64
	addedOn     int64
}

type inodeKey struct {
	dev uint64
	ino uint64
}

type inodeEntry struct {
	size  int64
	nlink uint64
	count uint64
}

type torrentDiskUsage struct {
	onMount             bool
	totalSize           int64
	reclaimable         int64
	hasExternalHardlink bool
	maxExternalNlink    uint64
	minReclaimNlink     uint64
	displayPath         string
}

const minHardlinkReclaimFloor int64 = 64 << 20 // 64 MiB

// EvictForSpace implements storage.BrushEvictor by evicting lowest-regret active brush
// torrents residing on mountDev until at least targetBytes are reclaimed (or candidates
// are exhausted). Protected/non-brush torrents are strictly immune, and hardlinked files
// (nlink > 1) are treated as reclaiming 0 bytes; torrents containing external hardlinks
// are skipped unless reclaimable bytes meet max(64 MiB, totalSize/2).
func (e *Engine) EvictForSpace(ctx context.Context, mountDev uint64, targetBytes int64, dryRun bool) ([]model.DiskCleanupItem, int64, error) {
	if e == nil || e.qb == nil || e.store == nil || targetBytes <= 0 {
		return nil, 0, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}

	// Phase 1 (read-only): inspect DB, qBittorrent, and filesystem WITHOUT holding e.cleanMu
	// so slow NAS disk walks never block regular brush clean cycles.
	activeTorrents, err := e.store.ListActiveBrushTorrents(0)
	if err != nil {
		return nil, 0, fmt.Errorf("list active brush torrents: %w", err)
	}
	if len(activeTorrents) == 0 {
		return nil, 0, nil
	}

	protectedHashes, err := e.store.ListProtectedDownloadHashes()
	if err != nil {
		return nil, 0, fmt.Errorf("list protected download hashes: %w", err)
	}
	nonBrushHashes, err := e.store.ListNonBrushTorrentHashes()
	if err != nil {
		return nil, 0, fmt.Errorf("list non-brush torrent hashes: %w", err)
	}

	// Group active brush rows by normalized hash, strictly excluding protected and non-brush torrents.
	rowsByHash := make(map[string][]model.BrushTorrent, len(activeTorrents))
	orderedHashes := make([]string, 0, len(activeTorrents))
	queryHashes := make([]string, 0, len(activeTorrents))
	for _, bt := range activeTorrents {
		rawHash := strings.TrimSpace(bt.Hash)
		normHash := strings.ToLower(rawHash)
		if normHash == "" {
			continue
		}
		if _, prot := protectedHashes[normHash]; prot {
			continue
		}
		if _, nonBrush := nonBrushHashes[normHash]; nonBrush {
			continue
		}
		if _, exists := rowsByHash[normHash]; !exists {
			orderedHashes = append(orderedHashes, normHash)
			queryHashes = append(queryHashes, normHash)
			if rawHash != normHash {
				queryHashes = append(queryHashes, rawHash)
			}
		}
		rowsByHash[normHash] = append(rowsByHash[normHash], bt)
	}
	if len(queryHashes) == 0 {
		return nil, 0, nil
	}

	liveTorrents, err := e.qb.ListTorrents(ctx, queryHashes, "", "")
	if err != nil {
		return nil, 0, fmt.Errorf("list qb torrents: %w", err)
	}
	if len(liveTorrents) == 0 {
		return nil, 0, nil
	}

	qbByHash := make(map[string]model.QBTorrent, len(liveTorrents))
	for _, qt := range liveTorrents {
		if lh := strings.ToLower(strings.TrimSpace(qt.Hash)); lh != "" {
			qbByHash[lh] = qt
		}
	}

	cfg := e.getConfig()
	mappings := cfg.QBittorrent.PathMappings
	loc := e.location()
	now := e.now()
	saveDevCache := make(map[string]uint64)

	var (
		candidates   []evictCandidate
		skippedItems []model.DiskCleanupItem
	)

	for _, normHash := range orderedHashes {
		if ctx.Err() != nil {
			break
		}
		qt, exists := qbByHash[normHash]
		if !exists {
			continue
		}
		// Double-check live qB hash against protection sets as defense in depth.
		liveNorm := strings.ToLower(strings.TrimSpace(qt.Hash))
		if _, prot := protectedHashes[liveNorm]; prot {
			continue
		}
		if _, nonBrush := nonBrushHashes[liveNorm]; nonBrush {
			continue
		}

		rows := rowsByHash[normHash]
		bt := mergePrimaryBrushRow(rows)
		qbHash := firstNonEmpty(qt.Hash, bt.Hash, normHash)

		usage := inspectBrushTorrentDisk(ctx, e.qb, qt, qbHash, mappings, mountDev, saveDevCache)
		if !usage.onMount {
			continue
		}

		title := firstNonEmpty(qt.Name, bt.Title, filepath.Base(usage.displayPath), normHash)

		minHardlinkReclaim := minHardlinkReclaimFloor
		if half := usage.totalSize / 2; half > minHardlinkReclaim {
			minHardlinkReclaim = half
		}
		if usage.hasExternalHardlink && usage.reclaimable < minHardlinkReclaim {
			reason := fmt.Sprintf("hardlinked brush torrent (nlink=%d); deleting would free 0 bytes", usage.maxExternalNlink)
			if usage.reclaimable > 0 {
				reason = fmt.Sprintf("hardlinked brush torrent (nlink=%d); reclaimable %d B is below safety threshold (%d B)",
					usage.maxExternalNlink, usage.reclaimable, minHardlinkReclaim)
			}
			skippedItems = append(skippedItems, model.DiskCleanupItem{
				Tier:             2,
				Category:         "brush",
				Path:             usage.displayPath,
				Title:            title,
				SizeBytes:        usage.totalSize,
				ReclaimableBytes: 0,
				Nlink:            usage.maxExternalNlink,
				Action:           "skipped_hardlink",
				Reason:           reason,
				Deleted:          false,
			})
			continue
		}
		if usage.reclaimable <= 0 {
			continue
		}

		priority, reason := classifyBrushCandidate(bt, qt, now, loc)
		addedOn := qt.AddedOn
		if addedOn <= 0 && !bt.CreatedAt.IsZero() {
			addedOn = bt.CreatedAt.Unix()
		}
		nlink := usage.minReclaimNlink
		if nlink == 0 {
			nlink = 1
		}

		candidates = append(candidates, evictCandidate{
			normHash:    normHash,
			qbHash:      qbHash,
			rows:        rows,
			qt:          qt,
			title:       title,
			displayPath: usage.displayPath,
			totalSize:   usage.totalSize,
			reclaimable: usage.reclaimable,
			nlink:       nlink,
			priority:    priority,
			reason:      reason,
			ratio:       effectiveTorrentRatio(qt, usage.totalSize),
			addedOn:     addedOn,
		})
	}

	sort.Slice(candidates, func(i, j int) bool {
		return compareEvictCandidates(candidates[i], candidates[j])
	})
	sort.Slice(skippedItems, func(i, j int) bool {
		if skippedItems[i].Path != skippedItems[j].Path {
			return skippedItems[i].Path < skippedItems[j].Path
		}
		return skippedItems[i].Title < skippedItems[j].Title
	})

	items := make([]model.DiskCleanupItem, 0, len(skippedItems)+len(candidates))
	items = append(items, skippedItems...)

	var freed int64
	if dryRun || len(candidates) == 0 {
		for _, cand := range candidates {
			if ctx.Err() != nil || freed >= targetBytes {
				break
			}
			items = append(items, model.DiskCleanupItem{
				Tier:             2,
				Category:         "brush",
				Path:             cand.displayPath,
				Title:            cand.title,
				SizeBytes:        cand.totalSize,
				ReclaimableBytes: cand.reclaimable,
				Nlink:            cand.nlink,
				Action:           "would_delete",
				Reason:           cand.reason,
				Deleted:          false,
			})
			freed += cand.reclaimable
		}
		return items, freed, nil
	}

	// Phase 2 (mutations only): acquire e.cleanMu to serialize qB deletions & SQLite updates.
	e.cleanMu.Lock()
	defer e.cleanMu.Unlock()

	// Re-verify active & protection sets under e.cleanMu to close any TOCTOU window
	// with concurrent clean cycles or user protection changes.
	freshActive, err := e.store.ListActiveBrushTorrents(0)
	if err != nil {
		return items, 0, fmt.Errorf("re-check active brush torrents: %w", err)
	}
	activeRowIDs := make(map[int64]struct{}, len(freshActive))
	for _, bt := range freshActive {
		activeRowIDs[bt.ID] = struct{}{}
	}
	freshProtected, err := e.store.ListProtectedDownloadHashes()
	if err != nil {
		return items, 0, fmt.Errorf("re-check protected download hashes: %w", err)
	}
	freshNonBrush, err := e.store.ListNonBrushTorrentHashes()
	if err != nil {
		return items, 0, fmt.Errorf("re-check non-brush torrent hashes: %w", err)
	}

	var (
		updates []store.BrushTorrentStateUpdate
		deltas  = make(map[int64]store.BrushTaskStatsDelta)
	)

	for _, cand := range candidates {
		if ctx.Err() != nil {
			break
		}
		if freed >= targetBytes {
			break
		}
		liveNorm := strings.ToLower(strings.TrimSpace(cand.qt.Hash))
		if _, prot := freshProtected[cand.normHash]; prot {
			continue
		}
		if _, prot := freshProtected[liveNorm]; prot {
			continue
		}
		if _, nb := freshNonBrush[cand.normHash]; nb {
			continue
		}
		if _, nb := freshNonBrush[liveNorm]; nb {
			continue
		}
		var stillActiveRows []model.BrushTorrent
		for _, bt := range cand.rows {
			if _, ok := activeRowIDs[bt.ID]; ok {
				stillActiveRows = append(stillActiveRows, bt)
			}
		}
		if len(stillActiveRows) == 0 {
			continue
		}

		if delErr := e.qb.DeleteTorrents(ctx, []string{cand.qbHash}, true); delErr != nil {
			items = append(items, model.DiskCleanupItem{
				Tier:             2,
				Category:         "brush",
				Path:             cand.displayPath,
				Title:            cand.title,
				SizeBytes:        cand.totalSize,
				ReclaimableBytes: 0,
				Nlink:            cand.nlink,
				Action:           "error",
				Reason:           cand.reason,
				Deleted:          false,
				Error:            delErr.Error(),
			})
			continue
		}

		for _, bt := range stillActiveRows {
			uploaded := bt.Uploaded
			if cand.qt.Uploaded > uploaded {
				uploaded = cand.qt.Uploaded
			}
			downloaded := bt.Downloaded
			if cand.qt.Downloaded > downloaded {
				downloaded = cand.qt.Downloaded
			}
			updates = append(updates, store.BrushTorrentStateUpdate{
				ID:           bt.ID,
				SpeedLimited: bt.SpeedLimited,
				Removed:      true,
				Uploaded:     uploaded,
				Downloaded:   downloaded,
			})
			d := deltas[bt.TaskID]
			d.RMCount++
			if upDelta := cand.qt.Uploaded - bt.Uploaded; upDelta > 0 {
				d.UPBytes += upDelta
			}
			if dlDelta := cand.qt.Downloaded - bt.Downloaded; dlDelta > 0 {
				d.DLBytes += dlDelta
			}
			deltas[bt.TaskID] = d
		}

		items = append(items, model.DiskCleanupItem{
			Tier:             2,
			Category:         "brush",
			Path:             cand.displayPath,
			Title:            cand.title,
			SizeBytes:        cand.totalSize,
			ReclaimableBytes: cand.reclaimable,
			Nlink:            cand.nlink,
			Action:           "deleted",
			Reason:           cand.reason,
			Deleted:          true,
		})
		freed += cand.reclaimable
	}

	if len(updates) > 0 || len(deltas) > 0 {
		if err := e.store.UpdateBrushTorrentStatesBatch(updates, deltas); err != nil {
			return items, freed, fmt.Errorf("update evicted brush torrents: %w", err)
		}
	}

	return items, freed, nil
}

func mergePrimaryBrushRow(rows []model.BrushTorrent) model.BrushTorrent {
	if len(rows) == 0 {
		return model.BrushTorrent{}
	}
	primary := rows[0]
	for _, r := range rows[1:] {
		if primary.Title == "" && r.Title != "" {
			primary.Title = r.Title
		}
		if primary.FreeDeadline == "" && r.FreeDeadline != "" {
			primary.FreeDeadline = r.FreeDeadline
		}
		if r.SpeedLimited {
			primary.SpeedLimited = true
		}
		if primary.CreatedAt.IsZero() || (!r.CreatedAt.IsZero() && r.CreatedAt.Before(primary.CreatedAt)) {
			primary.CreatedAt = r.CreatedAt
		}
	}
	return primary
}

func classifyBrushCandidate(bt model.BrushTorrent, qt model.QBTorrent, now time.Time, loc *time.Location) (int, string) {
	if isCompletedOrSeedingTorrent(qt) {
		return 2, "seeding brush torrent (low upload speed)"
	}
	freeExpired := bt.SpeedLimited
	if !freeExpired && strings.TrimSpace(bt.FreeDeadline) != "" {
		if deadline, err := ParseFreeDeadline(bt.FreeDeadline, loc); err == nil && !now.Before(deadline) {
			freeExpired = true
		}
	}
	if freeExpired {
		return 1, "expired free promotion incomplete brush torrent"
	}
	return 3, "downloading brush torrent (low upload speed)"
}

func isCompletedOrSeedingTorrent(qt model.QBTorrent) bool {
	if qt.Progress >= 1.0 {
		return true
	}
	switch strings.ToLower(strings.TrimSpace(qt.State)) {
	case "uploading", "stalledup", "queuedup", "forcedup", "pausedup", "stoppedup":
		return true
	default:
		return false
	}
}

func compareEvictCandidates(a, b evictCandidate) bool {
	if a.priority != b.priority {
		return a.priority < b.priority
	}
	switch a.priority {
	case 1:
		// Priority 1: Expired free-promotion incomplete torrents.
		if a.qt.UpSpeed != b.qt.UpSpeed {
			return a.qt.UpSpeed < b.qt.UpSpeed
		}
		if a.addedOn != b.addedOn {
			return a.addedOn < b.addedOn
		}
		if a.reclaimable != b.reclaimable {
			return a.reclaimable > b.reclaimable
		}
	case 2:
		// Priority 2: Completed/seeding torrents: UpSpeed ASC, Ratio DESC, AddedOn ASC.
		if a.qt.UpSpeed != b.qt.UpSpeed {
			return a.qt.UpSpeed < b.qt.UpSpeed
		}
		if a.ratio != b.ratio {
			return a.ratio > b.ratio
		}
		if a.addedOn != b.addedOn {
			return a.addedOn < b.addedOn
		}
	default:
		// Priority 3: Downloading torrents: UpSpeed ASC, AddedOn ASC.
		if a.qt.UpSpeed != b.qt.UpSpeed {
			return a.qt.UpSpeed < b.qt.UpSpeed
		}
		if a.addedOn != b.addedOn {
			return a.addedOn < b.addedOn
		}
	}
	return a.normHash < b.normHash
}

func effectiveTorrentRatio(qt model.QBTorrent, fallbackSize int64) float64 {
	if qt.Ratio > 0 {
		return qt.Ratio
	}
	if qt.Uploaded > 0 {
		denom := qt.TotalSize
		if denom <= 0 {
			denom = qt.Size
		}
		if denom <= 0 {
			denom = fallbackSize
		}
		if denom > 0 {
			return float64(qt.Uploaded) / float64(denom)
		}
	}
	return 0
}

func lookupDirDevice(dir string, cache map[string]uint64) (uint64, bool) {
	if dir == "" {
		return 0, false
	}
	if cache != nil {
		if dev, ok := cache[dir]; ok {
			return dev, dev != 0
		}
	}
	if u, err := spaceEvictStatFSFn(dir); err == nil && u.DeviceID != 0 {
		if cache != nil {
			cache[dir] = u.DeviceID
		}
		return u.DeviceID, true
	}
	parent := filepath.Dir(dir)
	if parent != "" && parent != dir {
		if u, err := spaceEvictStatFSFn(parent); err == nil && u.DeviceID != 0 {
			if cache != nil {
				cache[dir] = u.DeviceID
			}
			return u.DeviceID, true
		}
	}
	if cache != nil {
		cache[dir] = 0
	}
	return 0, false
}

func inspectBrushTorrentDisk(
	ctx context.Context,
	qbClient QBClient,
	qt model.QBTorrent,
	qbHash string,
	mappings []config.PathMapping,
	mountDev uint64,
	saveDevCache map[string]uint64,
) torrentDiskUsage {
	var usage torrentDiskUsage
	mappedContent, contentErr := mapQBLocalPath(qbClient, qt.ContentPath, mappings)
	mappedSave, saveErr := mapQBLocalPath(qbClient, qt.SavePath, mappings)

	// Fast-path mount device check BEFORE walking deep torrent file trees or querying GetTorrentFiles.
	if mountDev != 0 {
		probeDir := ""
		if saveErr == nil && mappedSave != "" {
			probeDir = mappedSave
		}
		if contentErr == nil && mappedContent != "" && mappedContent != mappedSave {
			if probeDir == "" || !strings.HasPrefix(mappedContent, probeDir+string(filepath.Separator)) {
				probeDir = mappedContent
			}
		}
		if probeDir != "" {
			if dev, ok := lookupDirDevice(probeDir, saveDevCache); ok && !devMatchesMount(dev, mountDev) {
				return usage
			}
		}
	}

	inodes := make(map[inodeKey]*inodeEntry)

	recordFile := func(path string, size int64, dev, ino, nlink uint64) {
		if !devMatchesMount(dev, mountDev) {
			return
		}
		usage.onMount = true
		if usage.displayPath == "" {
			usage.displayPath = path
		}
		if size < 0 {
			size = 0
		}
		if nlink == 0 {
			nlink = 1
		}
		if ino != 0 {
			k := inodeKey{dev: dev, ino: ino}
			if ent, ok := inodes[k]; ok {
				ent.count++
				if nlink > ent.nlink {
					ent.nlink = nlink
				}
				if size > ent.size {
					ent.size = size
				}
			} else {
				inodes[k] = &inodeEntry{size: size, nlink: nlink, count: 1}
			}
			return
		}
		usage.totalSize += size
		if nlink > 1 {
			usage.hasExternalHardlink = true
			if nlink > usage.maxExternalNlink {
				usage.maxExternalNlink = nlink
			}
			return
		}
		usage.reclaimable += size
		if usage.minReclaimNlink == 0 || nlink < usage.minReclaimNlink {
			usage.minReclaimNlink = nlink
		}
	}

	inspectPath := func(target string) (found bool, isDir bool) {
		if target == "" {
			return false, false
		}
		fi, lerr := os.Lstat(target)
		if lerr == nil {
			if fi.Mode()&os.ModeSymlink != 0 {
				return false, false
			}
			if fi.IsDir() {
				dirMatched := false
				_ = filepath.WalkDir(target, func(p string, d fs.DirEntry, wErr error) error {
					if ctx.Err() != nil {
						return ctx.Err()
					}
					if wErr != nil || d == nil || d.IsDir() || d.Type()&os.ModeSymlink != 0 {
						return nil
					}
					size, dev, ino, nlink, _, flErr := spaceEvictFileLinkFn(p)
					if flErr != nil {
						return nil
					}
					dirMatched = true
					recordFile(p, size, dev, ino, nlink)
					return nil
				})
				if dirMatched && usage.onMount {
					usage.displayPath = target
				}
				return dirMatched, true
			}
			if fi.Mode().IsRegular() {
				if size, dev, ino, nlink, _, flErr := spaceEvictFileLinkFn(target); flErr == nil {
					recordFile(target, size, dev, ino, nlink)
					return true, false
				}
			}
			return false, false
		}
		// Fallback for virtual/mocked paths or qBittorrent's ".!qB" incomplete extension.
		if size, dev, ino, nlink, _, flErr := spaceEvictFileLinkFn(target); flErr == nil {
			recordFile(target, size, dev, ino, nlink)
			return true, false
		}
		if size, dev, ino, nlink, _, flErr := spaceEvictFileLinkFn(target + ".!qB"); flErr == nil {
			recordFile(target+".!qB", size, dev, ino, nlink)
			return true, false
		}
		return false, false
	}

	inspected := false
	if contentErr == nil && mappedContent != "" && mappedContent != mappedSave {
		if found, _ := inspectPath(mappedContent); found {
			inspected = true
		}
	}

	if !inspected && saveErr == nil && strings.TrimSpace(qt.SavePath) != "" && qbClient != nil {
		if qbFiles, fErr := qbClient.GetTorrentFiles(ctx, qbHash); fErr == nil && len(qbFiles) > 0 {
			for _, qf := range qbFiles {
				if ctx.Err() != nil {
					break
				}
				localPath, mErr := mapQBTorrentFilePath(qbClient, qt.SavePath, qf.Name, mappings)
				if mErr != nil || localPath == "" {
					continue
				}
				if size, dev, ino, nlink, _, flErr := spaceEvictFileLinkFn(localPath); flErr == nil {
					recordFile(localPath, size, dev, ino, nlink)
					inspected = true
					continue
				}
				if size, dev, ino, nlink, _, flErr := spaceEvictFileLinkFn(localPath + ".!qB"); flErr == nil {
					recordFile(localPath+".!qB", size, dev, ino, nlink)
					inspected = true
				}
			}
		}
	}

	if !inspected && saveErr == nil && mappedSave != "" && isSafeSingleName(qt.Name) {
		candPath := filepath.Join(mappedSave, strings.TrimSpace(qt.Name))
		if candPath != mappedContent {
			inspectPath(candPath)
		}
	}

	for _, ent := range inodes {
		usage.totalSize += ent.size
		if ent.nlink > ent.count {
			usage.hasExternalHardlink = true
			if ent.nlink > usage.maxExternalNlink {
				usage.maxExternalNlink = ent.nlink
			}
			continue
		}
		usage.reclaimable += ent.size
		if usage.minReclaimNlink == 0 || ent.nlink < usage.minReclaimNlink {
			usage.minReclaimNlink = ent.nlink
		}
	}

	// If no files were found on disk, check whether the save directory itself lives on mountDev
	// purely to keep displayPath informative (reclaimable stays 0 so nothing is falsely deleted).
	if !usage.onMount && mappedSave != "" {
		if u, err := spaceEvictStatFSFn(mappedSave); err == nil && devMatchesMount(u.DeviceID, mountDev) {
			usage.displayPath = firstNonEmpty(mappedContent, mappedSave)
		}
	}
	if usage.displayPath == "" {
		usage.displayPath = firstNonEmpty(mappedContent, mappedSave, qt.ContentPath, qt.SavePath)
	}

	return usage
}

func devMatchesMount(dev, mountDev uint64) bool {
	if mountDev == 0 {
		return true
	}
	return dev != 0 && dev == mountDev
}

func mapQBLocalPath(qbClient QBClient, rawPath string, mappings []config.PathMapping) (string, error) {
	rawPath = strings.TrimSpace(rawPath)
	if rawPath == "" {
		return "", nil
	}
	if mapper, ok := qbClient.(qbPathMapper); ok {
		mapped, err := mapper.MapPath(rawPath)
		if err != nil {
			if errors.Is(err, qb.ErrPathTraversal) {
				return "", err
			}
		} else if strings.TrimSpace(mapped) != "" {
			return filepath.Clean(filepath.FromSlash(mapped)), nil
		}
	}
	mapped, err := qb.MapToContainerPath(rawPath, mappings)
	if err != nil {
		return "", err
	}
	return filepath.Clean(filepath.FromSlash(mapped)), nil
}

func mapQBTorrentFilePath(qbClient QBClient, savePath, relPath string, mappings []config.PathMapping) (string, error) {
	if mapper, ok := qbClient.(qbPathMapper); ok {
		if strings.TrimSpace(relPath) == "" {
			return "", errors.New("empty relative torrent file path")
		}
		if strings.IndexByte(relPath, '\x00') >= 0 {
			return "", qb.ErrPathTraversal
		}
		normRel := strings.ReplaceAll(relPath, "\\", "/")
		if strings.HasPrefix(normRel, "/") {
			return "", qb.ErrPathTraversal
		}
		for _, seg := range strings.Split(normRel, "/") {
			if seg == ".." {
				return "", qb.ErrPathTraversal
			}
		}
		combined := filepath.Join(savePath, filepath.FromSlash(normRel))
		if mapped, err := mapper.MapPath(combined); err == nil && strings.TrimSpace(mapped) != "" {
			return filepath.Clean(filepath.FromSlash(mapped)), nil
		} else if errors.Is(err, qb.ErrPathTraversal) {
			return "", err
		}
	}
	mapped, err := qb.MapTorrentFile(savePath, relPath, mappings)
	if err != nil {
		return "", err
	}
	return filepath.Clean(filepath.FromSlash(mapped)), nil
}

func isSafeSingleName(name string) bool {
	trimmed := strings.TrimSpace(name)
	if trimmed == "" || trimmed == "." || trimmed == ".." {
		return false
	}
	return !strings.ContainsAny(trimmed, `/\`+"\x00")
}

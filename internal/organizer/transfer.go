package organizer

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"syscall"
)

const (
	copyBufSize   = 1024 * 1024 // 1 MiB
	spotCheckSize = 64 * 1024   // 64 KiB
)

var (
	// ErrTargetConflict indicates the destination path already exists with different content.
	// VelaBox refuses to overwrite differing content; automatic retries cannot resolve this.
	ErrTargetConflict = errors.New("target already exists with different content")

	// ErrUnsupportedMode indicates an invalid transfer mode configuration.
	ErrUnsupportedMode = errors.New("unsupported mode")

	// ErrSourceNotRegular indicates the source path is not a regular file.
	ErrSourceNotRegular = errors.New("source is not a regular file")

	// linkFileFunc wraps os.Link so unit tests can simulate cross-device (EXDEV) hardlink errors.
	linkFileFunc = os.Link

	// renameFileFunc wraps os.Rename so unit tests can simulate cross-device (EXDEV) move errors.
	renameFileFunc = os.Rename

	// readDirFunc wraps os.ReadDir so unit tests can verify SidecarCache call counts.
	readDirFunc = os.ReadDir

	copyBufPool = sync.Pool{
		New: func() any {
			b := make([]byte, copyBufSize)
			return &b
		},
	}

	videoExtensions = map[string]bool{
		".mkv": true, ".mp4": true, ".avi": true, ".mov": true, ".wmv": true,
		".flv": true, ".ts": true, ".m2ts": true, ".m4v": true, ".webm": true,
		".rmvb": true, ".mpg": true, ".mpeg": true, ".iso": true, ".strm": true,
	}

	sidecarExtensions = map[string]bool{
		".srt": true, ".ass": true, ".ssa": true, ".vtt": true,
		".sub": true, ".sup": true, ".mka": true, ".flac": true,
	}
)

func getCopyBuf() *[]byte {
	return copyBufPool.Get().(*[]byte)
}

func putCopyBuf(bp *[]byte) {
	if bp != nil && len(*bp) == copyBufSize {
		copyBufPool.Put(bp)
	}
}

// SidecarCache caches sidecar directory listings across a batch organize run so
// os.ReadDir executes at most once per unique source directory instead of O(N^2).
type SidecarCache struct {
	mu   sync.Mutex
	dirs map[string][]string
}

// NewSidecarCache creates an empty run-scoped sidecar directory cache.
func NewSidecarCache() *SidecarCache {
	return &SidecarCache{dirs: make(map[string][]string)}
}

func (c *SidecarCache) sidecarsInDir(dir string) ([]string, error) {
	cleanDir := filepath.Clean(dir)
	if c != nil {
		c.mu.Lock()
		if cached, ok := c.dirs[cleanDir]; ok {
			// Return a snapshot slice header; removals copy-on-write so reading is safe.
			c.mu.Unlock()
			return cached, nil
		}
		c.mu.Unlock()
	}

	entries, err := readDirFunc(cleanDir)
	if err != nil {
		return nil, err
	}
	var names []string
	for _, ent := range entries {
		if ent.IsDir() || ent.Type()&os.ModeSymlink != 0 {
			continue
		}
		name := ent.Name()
		if IsSidecarFile(name) {
			names = append(names, name)
		}
	}
	if len(names) > 1 && !sort.StringsAreSorted(names) {
		sort.Strings(names)
	}

	if c != nil {
		c.mu.Lock()
		if c.dirs == nil {
			c.dirs = make(map[string][]string)
		}
		c.dirs[cleanDir] = names
		c.mu.Unlock()
	}
	return names, nil
}

func (c *SidecarCache) matchSidecars(dir, stem string) ([]string, error) {
	if stem == "" {
		return nil, nil
	}
	names, err := c.sidecarsInDir(dir)
	if err != nil {
		return nil, err
	}
	if len(names) == 0 {
		return nil, nil
	}
	prefix := stem + "."
	idx := sort.SearchStrings(names, prefix)
	var matched []string
	for i := idx; i < len(names) && strings.HasPrefix(names[i], prefix); i++ {
		matched = append(matched, names[i])
	}
	return matched, nil
}

func (c *SidecarCache) removeFile(dir, name string) {
	if c == nil || name == "" {
		return
	}
	cleanDir := filepath.Clean(dir)
	c.mu.Lock()
	defer c.mu.Unlock()
	names, ok := c.dirs[cleanDir]
	if !ok || len(names) == 0 {
		return
	}
	idx := sort.SearchStrings(names, name)
	if idx < len(names) && names[idx] == name {
		updated := make([]string, 0, len(names)-1)
		updated = append(updated, names[:idx]...)
		updated = append(updated, names[idx+1:]...)
		c.dirs[cleanDir] = updated
	}
}

// IsVideoFile returns true if path has a recognized video extension.
func IsVideoFile(path string) bool {
	return videoExtensions[strings.ToLower(filepath.Ext(path))]
}

// IsSidecarFile returns true if path has a recognized subtitle or external audio extension.
func IsSidecarFile(path string) bool {
	return sidecarExtensions[strings.ToLower(filepath.Ext(path))]
}

// TransferFile transfers source to target using mode ("hardlink", "copy", "softlink", "move").
// When protectSource is true, "move" is ALWAYS downgraded to "hardlink" so seeding files are never removed.
// If target already exists: returns ("exists", "skipped", nil) when content matches (size + SHA-256),
// or an error when content differs (never overwrites differing content).
func TransferFile(source, target, mode string, protectSource bool) (actualMode string, status string, err error) {
	srcInfo, err := os.Stat(source)
	if err != nil {
		return "", "failed", fmt.Errorf("transfer: stat source %s: %w", source, err)
	}
	if !srcInfo.Mode().IsRegular() {
		return "", "failed", fmt.Errorf("transfer: %w: %s", ErrSourceNotRegular, source)
	}

	m := strings.ToLower(strings.TrimSpace(mode))
	if m == "" {
		m = "hardlink"
	}
	switch m {
	case "hardlink", "copy", "softlink", "move":
	default:
		return "", "failed", fmt.Errorf("transfer: %w %q", ErrUnsupportedMode, mode)
	}

	// Seeding protection invariant: NEVER execute move on protected sources.
	if protectSource && m == "move" {
		m = "hardlink"
	}

	// Check if target already exists (use Lstat so broken symlinks are also detected).
	if dstLstat, lErr := os.Lstat(target); lErr == nil {
		if dstLstat.Mode()&os.ModeSymlink != 0 {
			// Check if symlink resolves to same content.
			same, sErr := sameFileContent(source, target)
			if sErr == nil && same {
				return "exists", "skipped", nil
			}
			return "", "failed", fmt.Errorf("transfer: %w: %s", ErrTargetConflict, target)
		}
		same, sErr := sameFileContent(source, target)
		if sErr != nil {
			return "", "failed", fmt.Errorf("transfer: compare existing target %s: %w", target, sErr)
		}
		if same {
			return "exists", "skipped", nil
		}
		return "", "failed", fmt.Errorf("transfer: %w: %s", ErrTargetConflict, target)
	} else if !os.IsNotExist(lErr) {
		return "", "failed", fmt.Errorf("transfer: stat target %s: %w", target, lErr)
	}

	if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
		return "", "failed", fmt.Errorf("transfer: create target dir: %w", err)
	}

	switch m {
	case "hardlink":
		if err := linkFileFunc(source, target); err == nil {
			return "hardlink", "success", nil
		} else if isCrossDeviceOrPermErr(err) {
			if _, _, cErr := atomicCopy(source, target, false); cErr != nil {
				return "", "failed", cErr
			}
			return "copy", "success", nil
		} else {
			return "", "failed", fmt.Errorf("transfer: hardlink %s -> %s: %w", source, target, err)
		}

	case "copy":
		if _, _, err := atomicCopy(source, target, false); err != nil {
			return "", "failed", err
		}
		return "copy", "success", nil

	case "softlink":
		absSrc, err := filepath.Abs(source)
		if err != nil {
			return "", "failed", fmt.Errorf("transfer: abs source: %w", err)
		}
		if err := os.Symlink(absSrc, target); err != nil {
			return "", "failed", fmt.Errorf("transfer: symlink %s -> %s: %w", absSrc, target, err)
		}
		return "softlink", "success", nil

	case "move":
		if err := renameFileFunc(source, target); err == nil {
			return "move", "success", nil
		} else if isCrossDeviceOrPermErr(err) {
			written, srcHash, cErr := atomicCopy(source, target, true)
			if cErr != nil {
				return "", "failed", cErr
			}
			same, sErr := verifyTargetHash(target, written, srcHash)
			if sErr != nil || !same {
				return "", "failed", errors.New("transfer: cross-device move copy verification failed; source preserved")
			}
			if rErr := os.Remove(source); rErr != nil {
				return "copy", "success", fmt.Errorf("transfer: copied target ok but failed to remove source: %w", rErr)
			}
			return "move", "success", nil
		} else {
			return "", "failed", fmt.Errorf("transfer: move %s -> %s: %w", source, target, err)
		}
	}

	return "", "failed", fmt.Errorf("transfer: unhandled mode %q", m)
}

// TransferSidecars co-transfers matching subtitle (.srt/.ass/.ssa/.vtt/.sub/.sup) and
// external audio (.mka/.flac) files alongside sourceVideo to targetVideo's directory.
func TransferSidecars(sourceVideo, targetVideo, mode string, protectSource bool) ([]string, error) {
	return TransferSidecarsCached(sourceVideo, targetVideo, mode, protectSource, nil)
}

// TransferSidecarsCached co-transfers matching sidecar files using an optional run-scoped SidecarCache
// so os.ReadDir executes at most once per unique source directory.
func TransferSidecarsCached(sourceVideo, targetVideo, mode string, protectSource bool, cache *SidecarCache) ([]string, error) {
	if filepath.Clean(sourceVideo) == filepath.Clean(targetVideo) {
		return nil, nil
	}
	srcDir := filepath.Dir(sourceVideo)
	srcBase := filepath.Base(sourceVideo)
	srcStem := strings.TrimSuffix(srcBase, filepath.Ext(srcBase))

	dstDir := filepath.Dir(targetVideo)
	dstBase := filepath.Base(targetVideo)
	dstStem := strings.TrimSuffix(dstBase, filepath.Ext(dstBase))

	if srcStem == "" || dstStem == "" {
		return nil, nil
	}

	matched, err := cache.matchSidecars(srcDir, srcStem)
	if err != nil {
		return nil, fmt.Errorf("sidecars: read dir %s: %w", srcDir, err)
	}
	if len(matched) == 0 {
		return nil, nil
	}

	var transferred []string
	var errs []error

	for _, name := range matched {
		suffix := name[len(srcStem):]
		sidecarSrc := filepath.Join(srcDir, name)
		sidecarDst := filepath.Join(dstDir, dstStem+suffix)

		actualMode, status, tErr := TransferFile(sidecarSrc, sidecarDst, mode, protectSource)
		if tErr != nil {
			errs = append(errs, fmt.Errorf("%s: %w", name, tErr))
			continue
		}
		if actualMode == "move" && status == "success" {
			cache.removeFile(srcDir, name)
		}
		if status == "success" || status == "skipped" {
			transferred = append(transferred, sidecarDst)
		}
	}

	return transferred, errors.Join(errs...)
}

// QuarantineFile safely relocates a misplaced old Emby file into
// <mediaRoot>/<quarantineSubdir>/<runID>/<relPath> without deleting the file until verified.
func QuarantineFile(mediaRoot, quarantineSubdir, runID, oldFile string) (string, error) {
	if strings.TrimSpace(mediaRoot) == "" || strings.TrimSpace(oldFile) == "" {
		return "", errors.New("quarantine: mediaRoot and oldFile are required")
	}
	quarantineSubdir = strings.TrimSpace(quarantineSubdir)
	if quarantineSubdir == "" {
		quarantineSubdir = ".ai-organize-quarantine"
	}
	if !isSafeSingleDirName(quarantineSubdir) {
		return "", fmt.Errorf("quarantine: unsafe quarantineSubdir %q", quarantineSubdir)
	}
	runID = strings.TrimSpace(runID)
	if !isSafeSingleDirName(runID) {
		return "", fmt.Errorf("quarantine: unsafe runID %q", runID)
	}

	absRoot, err := filepath.Abs(filepath.Clean(mediaRoot))
	if err != nil {
		return "", fmt.Errorf("quarantine: abs mediaRoot: %w", err)
	}
	absOld, err := filepath.Abs(filepath.Clean(oldFile))
	if err != nil {
		return "", fmt.Errorf("quarantine: abs oldFile: %w", err)
	}
	if !IsPathInside(absRoot, absOld) {
		return "", fmt.Errorf("quarantine: oldFile %q is outside mediaRoot %q", oldFile, mediaRoot)
	}

	relPath, err := filepath.Rel(absRoot, absOld)
	if err != nil {
		return "", fmt.Errorf("quarantine: rel path: %w", err)
	}
	quarantineBase := filepath.Join(absRoot, quarantineSubdir)
	// Avoid quarantining files that are already inside the quarantine directory.
	if IsPathInside(quarantineBase, absOld) {
		return absOld, nil
	}

	quarantinePath := filepath.Join(quarantineBase, runID, relPath)
	if !IsPathInside(quarantineBase, quarantinePath) {
		return "", fmt.Errorf("quarantine: target %q escapes quarantine directory", quarantinePath)
	}

	if err := os.MkdirAll(filepath.Dir(quarantinePath), 0o755); err != nil {
		return "", fmt.Errorf("quarantine: mkdir: %w", err)
	}

	if _, statErr := os.Lstat(quarantinePath); statErr == nil {
		same, cmpErr := sameFileContent(absOld, quarantinePath)
		if cmpErr != nil || !same {
			return "", fmt.Errorf("quarantine: destination %q already exists with different content", quarantinePath)
		}
		if err := os.Remove(absOld); err != nil {
			return "", fmt.Errorf("quarantine: remove duplicate old file: %w", err)
		}
		return quarantinePath, nil
	}

	// Link (or atomic copy) into quarantine first, verify, then remove original entry so interruption never loses data.
	copied := false
	var copiedSize int64
	var copiedHash [32]byte
	if err := linkFileFunc(absOld, quarantinePath); err != nil {
		if !isCrossDeviceOrPermErr(err) {
			return "", fmt.Errorf("quarantine: link to quarantine: %w", err)
		}
		w, h, cErr := atomicCopy(absOld, quarantinePath, true)
		if cErr != nil {
			return "", fmt.Errorf("quarantine: copy to quarantine: %w", cErr)
		}
		copied = true
		copiedSize = w
		copiedHash = h
	}

	var same bool
	if copied {
		same, err = verifyTargetHash(quarantinePath, copiedSize, copiedHash)
	} else {
		same, err = sameFileContent(absOld, quarantinePath)
	}
	if err != nil || !same {
		return "", errors.New("quarantine: verification failed; old file preserved")
	}

	if err := os.Remove(absOld); err != nil {
		return "", fmt.Errorf("quarantine: remove old file after quarantine copy: %w", err)
	}
	return quarantinePath, nil
}

// atomicCopy writes source to a temporary .nt-import-*.partial file in target's directory,
// optionally hashes the source stream in-flight (when needHash is true for destructive cross-device
// moves/quarantine), fsyncs it, verifies byte count, and atomically renames it to target.
// When needHash is false, it calls io.Copy(tmp, src) directly so os.File.ReadFrom can use Linux
// copy_file_range(2) zero-copy / Btrfs & XFS CoW reflinks.
func atomicCopy(source, target string, needHash bool) (int64, [32]byte, error) {
	var zeroHash [32]byte
	src, err := os.Open(source)
	if err != nil {
		return 0, zeroHash, fmt.Errorf("copy: open source %s: %w", source, err)
	}
	defer src.Close()

	srcInfo, err := src.Stat()
	if err != nil {
		return 0, zeroHash, fmt.Errorf("copy: stat source %s: %w", source, err)
	}
	expectedSize := srcInfo.Size()

	targetDir := filepath.Dir(target)
	if err := os.MkdirAll(targetDir, 0o755); err != nil {
		return 0, zeroHash, fmt.Errorf("copy: mkdir %s: %w", targetDir, err)
	}

	tmp, err := os.CreateTemp(targetDir, ".nt-import-*.partial")
	if err != nil {
		return 0, zeroHash, fmt.Errorf("copy: create temp partial file: %w", err)
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	var (
		written int64
		copyErr error
		srcHash [32]byte
	)
	if needHash {
		h := sha256.New()
		bp := getCopyBuf()
		written, copyErr = io.CopyBuffer(io.MultiWriter(tmp, h), src, *bp)
		putCopyBuf(bp)
		if copyErr == nil {
			h.Sum(srcHash[:0])
		}
	} else if tryReflink(tmp, src) {
		written = expectedSize
	} else {
		written, copyErr = io.Copy(tmp, src)
	}
	if copyErr != nil {
		_ = tmp.Close()
		return 0, zeroHash, fmt.Errorf("copy: write data: %w", copyErr)
	}
	if written != expectedSize {
		_ = tmp.Close()
		return 0, zeroHash, fmt.Errorf("copy: size mismatch (wrote %d, expected %d)", written, expectedSize)
	}
	perm := srcInfo.Mode().Perm() | 0o444
	if perm == 0o444 {
		perm = 0o644
	}
	_ = tmp.Chmod(perm)
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return 0, zeroHash, fmt.Errorf("copy: sync temp file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return 0, zeroHash, fmt.Errorf("copy: close temp file: %w", err)
	}

	if err := os.Rename(tmpPath, target); err != nil {
		return 0, zeroHash, fmt.Errorf("copy: atomic rename to %s: %w", target, err)
	}
	cleanup = false

	return written, srcHash, nil
}

func verifyTargetHash(target string, expectedSize int64, expectedHash [32]byte) (bool, error) {
	info, err := os.Stat(target)
	if err != nil {
		return false, err
	}
	if !info.Mode().IsRegular() || info.Size() != expectedSize {
		return false, nil
	}
	got, err := sha256FileSum(target)
	if err != nil {
		return false, err
	}
	return got == expectedHash, nil
}

func sameFileContent(a, b string) (bool, error) {
	infoA, err := os.Stat(a)
	if err != nil {
		return false, err
	}
	infoB, err := os.Stat(b)
	if err != nil {
		return false, err
	}
	if !infoA.Mode().IsRegular() || !infoB.Mode().IsRegular() {
		return false, nil
	}
	if os.SameFile(infoA, infoB) {
		return true, nil
	}
	size := infoA.Size()
	if size != infoB.Size() {
		return false, nil
	}
	if size == 0 {
		return true, nil
	}

	fa, err := os.Open(a)
	if err != nil {
		return false, err
	}
	defer fa.Close()

	fb, err := os.Open(b)
	if err != nil {
		return false, err
	}
	defer fb.Close()

	bpA := getCopyBuf()
	defer putCopyBuf(bpA)
	bpB := getCopyBuf()
	defer putCopyBuf(bpB)
	bufA := *bpA
	bufB := *bpB

	// Spot-check head 64 KiB first so mismatched files fail fast on chunk 0.
	headLen := int64(spotCheckSize)
	if size < headLen {
		headLen = size
	}
	if _, err := io.ReadFull(fa, bufA[:headLen]); err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return false, nil
		}
		return false, err
	}
	if _, err := io.ReadFull(fb, bufB[:headLen]); err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return false, nil
		}
		return false, err
	}
	if !bytes.Equal(bufA[:headLen], bufB[:headLen]) {
		return false, nil
	}
	if size <= headLen {
		return true, nil
	}

	// Spot-check tail 64 KiB before streaming the middle (ReadAt does not advance file offset).
	remainingEnd := size
	if size > spotCheckSize*2 {
		tailOff := size - spotCheckSize
		if err := readFullAt(fa, bufA[:spotCheckSize], tailOff); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return false, nil
			}
			return false, err
		}
		if err := readFullAt(fb, bufB[:spotCheckSize], tailOff); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return false, nil
			}
			return false, err
		}
		if !bytes.Equal(bufA[:spotCheckSize], bufB[:spotCheckSize]) {
			return false, nil
		}
		remainingEnd = tailOff
	}

	// Paired streaming comparison of the remaining middle bytes in 1 MiB chunks.
	remaining := remainingEnd - headLen
	for remaining > 0 {
		chunk := int64(len(bufA))
		if remaining < chunk {
			chunk = remaining
		}
		if _, err := io.ReadFull(fa, bufA[:chunk]); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return false, nil
			}
			return false, err
		}
		if _, err := io.ReadFull(fb, bufB[:chunk]); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return false, nil
			}
			return false, err
		}
		if !bytes.Equal(bufA[:chunk], bufB[:chunk]) {
			return false, nil
		}
		remaining -= chunk
	}
	return true, nil
}

func readFullAt(f *os.File, buf []byte, off int64) error {
	for len(buf) > 0 {
		n, err := f.ReadAt(buf, off)
		buf = buf[n:]
		off += int64(n)
		if err != nil {
			if errors.Is(err, io.EOF) && len(buf) == 0 {
				return nil
			}
			return err
		}
	}
	return nil
}

func sha256FileSum(path string) ([32]byte, error) {
	var sum [32]byte
	f, err := os.Open(path)
	if err != nil {
		return sum, err
	}
	defer f.Close()
	h := sha256.New()
	bp := getCopyBuf()
	defer putCopyBuf(bp)
	if _, err := io.CopyBuffer(h, f, *bp); err != nil {
		return sum, err
	}
	h.Sum(sum[:0])
	return sum, nil
}

func isCrossDeviceOrPermErr(err error) bool {
	if err == nil {
		return false
	}
	return errors.Is(err, syscall.EXDEV) ||
		errors.Is(err, syscall.EPERM) ||
		errors.Is(err, syscall.EOPNOTSUPP) ||
		errors.Is(err, syscall.ENOTSUP) ||
		errors.Is(err, os.ErrPermission)
}

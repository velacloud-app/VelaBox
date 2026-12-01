//go:build unix

package storage

import (
	"fmt"
	"math"
	"os"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

// StatFS returns filesystem capacity and device identity for path using unix.Statfs and unix.Stat.
// FreeBytes uses Bavail (space available to unprivileged users) and UsedPercent uses df semantics:
// used / (used + avail) * 100.0, clamped to [0, 100].
func StatFS(path string) (FSUsage, error) {
	if path == "" {
		return FSUsage{}, fmt.Errorf("statfs: empty path")
	}
	var fs unix.Statfs_t
	if err := unix.Statfs(path, &fs); err != nil {
		return FSUsage{}, fmt.Errorf("statfs %s: %w", path, err)
	}
	var st unix.Stat_t
	if err := unix.Stat(path, &st); err != nil {
		return FSUsage{}, fmt.Errorf("stat %s: %w", path, err)
	}

	if int64(fs.Bsize) <= 0 {
		return FSUsage{}, fmt.Errorf("statfs %s: invalid block size %d", path, fs.Bsize)
	}
	bsize := uint64(fs.Bsize)
	blocks := uint64(fs.Blocks)
	bfree := uint64(fs.Bfree)
	bavail := uint64(fs.Bavail)

	var usedBlocks uint64
	if blocks > bfree {
		usedBlocks = blocks - bfree
	}

	totalBytes := mulClampInt64(blocks, bsize)
	freeBytes := mulClampInt64(bavail, bsize)
	usedBytes := mulClampInt64(usedBlocks, bsize)

	return FSUsage{
		TotalBytes:  totalBytes,
		UsedBytes:   usedBytes,
		FreeBytes:   freeBytes,
		UsedPercent: computeUsedPercent(usedBlocks, bavail),
		DeviceID:    uint64(st.Dev),
	}, nil
}

// FileLinkInfo returns size (capped by allocated disk blocks for sparse files >= 1 MiB),
// device ID, inode number, hardlink count, and modification time for path in a single
// os.Lstat syscall without following symlinks.
func FileLinkInfo(path string) (size int64, dev uint64, ino uint64, nlink uint64, mtime time.Time, err error) {
	if path == "" {
		return 0, 0, 0, 0, time.Time{}, fmt.Errorf("lstat: empty path")
	}
	fi, err := os.Lstat(path)
	if err != nil {
		return 0, 0, 0, 0, time.Time{}, err
	}
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !ok || st == nil {
		return fi.Size(), 0, 0, 1, fi.ModTime(), nil
	}
	sz := int64(st.Size)
	// Only cap by allocated blocks for sparse large files (>= 1 MiB, such as incomplete .!qB files);
	// tiny inline files on APFS/tmpfs may legitimately report st.Blocks == 0 and should remain exact.
	if sz >= 1<<20 && st.Blocks > 0 && int64(st.Blocks) < math.MaxInt64/512 {
		if alloc := int64(st.Blocks) * 512; alloc < sz {
			sz = alloc
		}
	}
	return sz, uint64(st.Dev), uint64(st.Ino), uint64(st.Nlink), fi.ModTime(), nil
}

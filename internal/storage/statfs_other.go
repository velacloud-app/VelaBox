//go:build !unix

package storage

import (
	"fmt"
	"os"
	"time"
)

// StatFS returns ErrStatFSUnsupported on non-Unix platforms unless overridden via SpaceGuard.SetStatFSFunc.
func StatFS(path string) (FSUsage, error) {
	return FSUsage{}, ErrStatFSUnsupported
}

// FileLinkInfo returns file metadata via a single os.Lstat call on non-Unix platforms.
func FileLinkInfo(path string) (size int64, dev uint64, ino uint64, nlink uint64, mtime time.Time, err error) {
	if path == "" {
		return 0, 0, 0, 0, time.Time{}, fmt.Errorf("lstat: empty path")
	}
	fi, err := os.Lstat(path)
	if err != nil {
		return 0, 0, 0, 0, time.Time{}, err
	}
	return fi.Size(), 0, 0, 1, fi.ModTime(), nil
}

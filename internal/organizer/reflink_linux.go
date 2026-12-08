//go:build linux

package organizer

import (
	"os"

	"golang.org/x/sys/unix"
)

// tryReflink attempts an O(1) zero-copy CoW clone via Linux FICLONE ioctl
// (supported on Btrfs and XFS with reflink=1). Returns true on success.
func tryReflink(dst, src *os.File) bool {
	if dst == nil || src == nil {
		return false
	}
	return unix.IoctlFileClone(int(dst.Fd()), int(src.Fd())) == nil
}

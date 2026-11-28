//go:build unix

package updater

import (
	"os"
	"syscall"
)

const (
	accessXOK uint32 = 0x1
	accessWOK uint32 = 0x2
)

// isDirWritable checks whether dir is writable (and searchable) without creating files.
// Using syscall.Access delegates to the kernel so read-only filesystems (EROFS) are
// accurately detected even when running as root (euid == 0).
func isDirWritable(dir string) bool {
	info, err := os.Stat(dir)
	if err != nil || !info.IsDir() {
		return false
	}
	if err := syscall.Access(dir, accessWOK); err != nil {
		return false
	}
	if err := syscall.Access(dir, accessXOK); err != nil {
		return false
	}
	return true
}

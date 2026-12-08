//go:build !linux

package organizer

import "os"

func tryReflink(_, _ *os.File) bool {
	return false
}

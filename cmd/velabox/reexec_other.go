//go:build !unix

package main

import "errors"

func reexecSelf(exePath string, argv, envv []string) error {
	return errors.New("in-place syscall.Exec self-restart is not supported on this platform")
}

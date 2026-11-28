//go:build unix

package main

import "syscall"

func reexecSelf(exePath string, argv, envv []string) error {
	if len(argv) == 0 {
		argv = []string{exePath}
	}
	return syscall.Exec(exePath, argv, envv)
}

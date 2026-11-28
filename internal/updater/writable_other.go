//go:build !unix

package updater

import "os"

func isDirWritable(dir string) bool {
	info, err := os.Stat(dir)
	return err == nil && info.IsDir()
}

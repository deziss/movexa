//go:build !windows

package fsx

import "os"

// On POSIX the sharing mask is a no-op, so the standard library already
// provides exactly the semantics the connectors want. These wrappers exist so
// callers use one API on every platform, not two.

func openFile(path string, flag int, perm os.FileMode) (*os.File, error) {
	return os.OpenFile(path, flag, perm)
}

func createTemp(dir, pattern string) (*os.File, error) {
	return os.CreateTemp(dir, pattern)
}

func rename(src, dst string) error {
	return os.Rename(src, dst)
}

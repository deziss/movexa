//go:build unix

package local

import "golang.org/x/sys/unix"

// tryClone attempts a same-filesystem reflink (FICLONE) from in to out. A
// non-nil error means "reflink unavailable, do a plain copy" — it is never a
// hard failure, since cross-device and non-CoW filesystems are the normal
// case, not the exception.
func tryClone(out, in uintptr) error {
	return unix.IoctlFileClone(int(out), int(in))
}

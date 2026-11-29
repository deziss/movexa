//go:build darwin

package local

import (
	"errors"
	"os"
	"path/filepath"

	"golang.org/x/sys/unix"
)

// tryClone clones srcPath to dstPath with clonefile(2) (APFS copy-on-write).
//
// Unlike Linux's FICLONE, clonefile is path-based and creates the destination —
// which is why the signature takes paths rather than file descriptors, and why
// this file is separate from the Linux one rather than sharing a "unix" tag.
// macOS 10.12+ also exposes F_LOG2PHYS_EXT-based reflinks for regular files,
// but clonefile is what clone-from-copy semantics actually look like on APFS.
//
// As on Linux, false means "byte-copy it instead", not failure: ENOTSUP on a
// non-APFS volume, EXDEV across volumes, and EEXIST if something already sits
// at the destination are all expected in normal use.
func tryClone(dstPath, srcPath string) bool {
	// clonefile refuses to overwrite, so a stale staging file (possible if a
	// previous attempt was interrupted before its rename) has to go first.
	if err := os.Remove(dstPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return false
	}
	if err := unix.Clonefile(srcPath, dstPath, 0); err != nil {
		return false
	}
	// clonefile(2) does not guarantee the new directory entry is durable, and
	// the caller is about to rename the staging file into its final name, so
	// fsync the containing directory the same way the rest of this connector
	// does. Best-effort: an unflushed parent directory is a durability
	// weakening, not a corruption of the bytes themselves.
	if dir, err := os.Open(filepath.Dir(dstPath)); err == nil {
		_ = dir.Sync()
		_ = dir.Close()
	}
	return true
}

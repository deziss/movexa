//go:build linux

package local

import "golang.org/x/sys/unix"

// tryClone attempts a whole-file reflink with FICLONE (btrfs, xfs, reiserfs,
// NFS server-side copy, and the other CoW filesystems that expose it).
//
// Returns true only when the destination now holds the source's content. Every
// other outcome — cross-device (EXDEV), a filesystem without reflink support
// (EOPNOTSUPP), an invalid argument, even a failed open — returns false, which
// tells the caller to do a plain byte copy. That is the right shape: the
// fallback always works, so "clone unavailable" is a normal condition rather
// than a failure the caller has to distinguish, and reporting these as errors
// would make cross-device local copies fail outright.
func tryClone(dstPath, srcPath string) bool {
	in, err := unix.Open(srcPath, unix.O_RDONLY, 0)
	if err != nil {
		return false
	}
	defer unix.Close(in)

	// The destination has to exist and be open for writing — FICLONE clones
	// into an existing file, it does not create one.
	out, err := unix.Open(dstPath, unix.O_CREAT|unix.O_WRONLY|unix.O_TRUNC, 0o644)
	if err != nil {
		return false
	}
	defer unix.Close(out)

	if err := unix.IoctlFileClone(out, in); err != nil {
		unix.Unlink(dstPath)
		return false
	}
	// Same durability bar as the byte-copy fallback: the clone must be on disk
	// before the caller renames the staging file into place.
	if err := unix.Fsync(out); err != nil {
		unix.Unlink(dstPath)
		return false
	}
	return true
}

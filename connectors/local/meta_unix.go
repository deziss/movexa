//go:build unix

package local

import (
	"io/fs"
	"os"
	"syscall"
)

// ownerOf extracts the POSIX uid/gid from a FileInfo obtained via os.Lstat.
func ownerOf(info fs.FileInfo) (uid, gid int, ok bool) {
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return 0, 0, false
	}
	return int(st.Uid), int(st.Gid), true
}

// applyOwner sets ownership. -1 means "leave unchanged", the chown(2)
// convention, which every Unix honours.
func applyOwner(path string, uid, gid int) error { return os.Chown(path, uid, gid) }

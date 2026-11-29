//go:build !unix

package local

import "io/fs"

// ownerOf has no answer off-POSIX: Windows and friends have no uid/gid, so
// objects carry -1/-1 and verification treats ownership as absent rather than
// as a mismatch.
func ownerOf(fs.FileInfo) (int, int, bool) { return -1, -1, false }

// applyOwner is a no-op off-POSIX. Ownership is meaningless across a
// Linux→Windows migration, so mode (which does map) is applied and ownership
// is skipped instead of failing the whole item.
func applyOwner(string, int, int) error { return nil }

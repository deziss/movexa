//go:build !linux && !darwin

package local

// tryClone reports that this platform exposes no whole-file copy-on-write clone
// that Go can use, so every local CopyFrom is a plain byte copy.
//
// Windows is the common case here. NTFS does have block-level cloning
// (FSCTL_DUPLICATE_EXTENTS_TO_FILE, and ReFS's duplicate-data), but neither is a
// documented public API for arbitrary files, and the documented near-equivalent
// — a hard link — does not produce an *independent* file, which is precisely
// what a migration needs: the destination must survive the source being
// modified or deleted. Declining is correct; pretending otherwise would risk
// sharing extents with a file the caller still owns.
//
// The build tags are `!linux && !darwin`, not `!unix`, because the two
// supported clone mechanisms have different shapes (an ioctl on two descriptors
// versus a path-based libc call), so neither can be shared across GOOSes even
// though both are Unix.
func tryClone(_, _ string) bool { return false }

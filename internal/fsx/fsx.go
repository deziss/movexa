// Package fsx opens files the way the connector contract assumes they open.
//
// # The problem
//
// pkg/connector's Writer doc says Commit "must be atomic from the caller's point
// of view (e.g. temp-file rename, ...)". Every local-ish connector implements
// that as write-to-staging-then-rename, which is exactly right — and which
// silently FAILS on Windows whenever a handle to either file is still open.
//
// Go's os.OpenFile asks CreateFile for FILE_SHARE_READ|FILE_SHARE_WRITE and no
// more. A handle opened that way cannot be deleted OR renamed, so:
//
//   - renaming a staging file whose writer is still open — a resumed transfer
//     that left a handle behind, or a caller that forgot to Abort — fails with
//     ERROR_ACCESS_DENIED, and
//   - renaming INTO a destination a concurrent reader has open, the ordinary
//     case of one job updating a file another is reading, fails the same way.
//
// On POSIX both succeed, because there rename touches the directory entry and
// existing handles keep referring to the old inode. So every connector written
// against the interface is written for behaviour Windows does not provide, and
// the failure surfaces at Commit — after the whole payload has been copied.
//
// # The fix
//
// FILE_SHARE_DELETE. Adding it to the sharing mask is a no-op on POSIX and, on
// Windows, makes a pending delete or rename succeed by deferring the actual
// unlink until the last handle closes — the closest available equivalent of the
// POSIX semantics the connectors are written against. It costs little: it widens
// only what other handles may do to the PATH while ours is open, which is
// precisely the concurrency the connectors already assume.
//
// That is a necessary condition, not a sufficient one. A handle opened by
// something else without FILE_SHARE_DELETE — antivirus, a search indexer, a sync
// client — can still refuse the rename, and those hold a new file for tens of
// milliseconds after it appears. Hence Rename's short bounded retry.
//
// # Who may import this
//
// Connectors and internal/* only. pkg/connector must not import internal/*
// (AGENTS.md), and it need not: this is an implementation concern of the
// file-backed connectors, not part of the interface.
package fsx

import "os"

// Open opens path for reading. Prefer it over os.Open in any connector whose
// files may later be replaced by a Commit-style rename while the read is live.
func Open(path string) (*os.File, error) {
	return OpenFile(path, os.O_RDONLY, 0)
}

// OpenFile is os.OpenFile with the sharing mask described in the package doc.
//
// O_APPEND is honoured by seeking to the end at open time rather than by
// repositioning on every write the way os.OpenFile does. The difference is only
// observable to a caller appending concurrently from another handle or process,
// which nothing here does — a staging file has exactly one writer.
func OpenFile(path string, flag int, perm os.FileMode) (*os.File, error) {
	return openFile(path, flag, perm)
}

// CreateTemp creates a new staging file in dir, with pattern's "*" replaced by a
// random suffix (or appended, if the pattern has no "*"), and opens it for
// reading and writing. Unlike os.CreateTemp it never produces a handle without
// FILE_SHARE_DELETE, which is what lets Commit's rename succeed against a
// partially-transferred file.
func CreateTemp(dir, pattern string) (*os.File, error) {
	return createTemp(dir, pattern)
}

// Rename moves src onto dst, replacing dst if it exists.
//
// On POSIX this is the single atomic rename the connectors were designed around.
// On Windows it is a short bounded retry followed by a move-aside, because
// Windows has no atomic replace onto a file another handle has open; see
// fsx_windows.go's rename for what that costs and why the guarantee
// pkg/connector's Writer.Commit makes still holds.
func Rename(src, dst string) error {
	return rename(src, dst)
}

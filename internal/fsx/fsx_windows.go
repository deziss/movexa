//go:build windows

package fsx

import (
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"golang.org/x/sys/windows"
)

// shareMode is the whole point of this package: FILE_SHARE_DELETE is what makes a
// rename onto (or of) a file we still hold open succeed, matching the POSIX
// behaviour pkg/connector's Writer.Commit guarantee is written against. See
// fsx.go.
const shareMode = windows.FILE_SHARE_READ | windows.FILE_SHARE_WRITE | windows.FILE_SHARE_DELETE

// Rename waits this long between attempts, up to retryAttempt times. Three
// Windows errors are worth waiting on: ERROR_ACCESS_DENIED (5), a handle opened
// without FILE_SHARE_DELETE refusing to let go, and ERROR_SHARING_VIOLATION (32)
// / ERROR_LOCK_VIOLATION (33), a byte-range lock. All three are what antivirus
// and search indexers produce on a file that just appeared, and all three clear
// in tens of milliseconds.
const (
	retryAfter   = 20 * time.Millisecond
	retryAttempt = 8
)

func openFile(path string, flag int, perm os.FileMode) (*os.File, error) {
	if path == "" {
		return nil, &os.PathError{Op: "open", Path: path, Err: syscall.ERROR_FILE_NOT_FOUND}
	}
	p, err := windows.UTF16PtrFromString(path)
	if err != nil {
		return nil, &os.PathError{Op: "open", Path: path, Err: err}
	}

	h, err := windows.CreateFile(p, accessOf(flag), shareMode, nil, dispositionOf(flag), attrsOf(flag, perm), 0)
	if err != nil {
		return nil, &os.PathError{Op: "open", Path: path, Err: err}
	}
	f := os.NewFile(uintptr(h), path)

	// O_APPEND and O_TRUNC are both emulated after the open: CreateFile's
	// disposition truncates only files it creates, and there is no
	// positioning-at-open concept for appends. See OpenFile's doc comment for the
	// one way the append emulation differs from the stdlib.
	if flag&os.O_APPEND != 0 {
		if _, err := f.Seek(0, io.SeekEnd); err != nil {
			_ = f.Close()
			return nil, &os.PathError{Op: "open", Path: path, Err: err}
		}
	}
	if flag&os.O_TRUNC != 0 {
		if err := f.Truncate(0); err != nil {
			_ = f.Close()
			return nil, &os.PathError{Op: "open", Path: path, Err: err}
		}
	}
	return f, nil
}

func accessOf(flag int) uint32 {
	switch {
	case flag&os.O_RDWR != 0:
		return windows.GENERIC_READ | windows.GENERIC_WRITE
	case flag&(os.O_WRONLY|os.O_APPEND) != 0:
		return windows.GENERIC_WRITE
	default:
		return windows.GENERIC_READ
	}
}

func dispositionOf(flag int) uint32 {
	switch {
	case flag&os.O_CREATE != 0 && flag&os.O_EXCL != 0:
		return windows.CREATE_NEW
	case flag&os.O_CREATE != 0:
		return windows.OPEN_ALWAYS
	default:
		return windows.OPEN_EXISTING
	}
}

// attrsOf mirrors what the runtime does for a plain os.OpenFile: a file created
// without owner-write permission gets the read-only attribute, and a read-only
// open is allowed to name a directory, which CreateFile otherwise rejects unless
// backup semantics are requested.
func attrsOf(flag int, perm os.FileMode) uint32 {
	var attrs uint32
	if flag&(os.O_WRONLY|os.O_RDWR|os.O_CREATE|os.O_TRUNC) == 0 {
		attrs |= windows.FILE_FLAG_BACKUP_SEMANTICS
	}
	if flag&os.O_CREATE != 0 && perm&0o200 == 0 {
		attrs |= windows.FILE_ATTRIBUTE_READONLY
	}
	if attrs == 0 {
		return windows.FILE_ATTRIBUTE_NORMAL
	}
	return attrs
}

func createTemp(dir, pattern string) (*os.File, error) {
	if dir == "" {
		dir = os.TempDir()
	}
	prefix, suffix := "", pattern
	if star := strings.LastIndex(pattern, "*"); star >= 0 {
		prefix, suffix = pattern[:star], pattern[star+1:]
	}
	if strings.ContainsAny(prefix+suffix, `/\`) {
		return nil, &os.PathError{Op: "CreateTemp", Path: filepath.Join(dir, pattern),
			Err: errors.New("cannot create file in subdirectories")}
	}

	// os.CreateTemp's sequence, except each candidate is opened with the sharing
	// mask in the same syscall. That is the entire reason this function exists:
	// os.CreateTemp offers no way to get a unique name AND FILE_SHARE_DELETE, and
	// the missing share bit is what breaks Commit.
	for attempt := range 10_000 {
		path := filepath.Join(dir, prefix+randName()+suffix)
		f, err := openFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
		if err == nil {
			return f, nil
		}
		if !isExist(err) {
			return nil, err
		}
		if attempt == 0 {
			// Probe the directory once, so a missing or unreadable dir is
			// reported as that rather than as bizarre name exhaustion.
			if _, derr := os.Stat(dir); derr != nil {
				return nil, derr
			}
		}
	}
	return nil, &os.PathError{Op: "CreateTemp", Path: filepath.Join(dir, prefix+"*"+suffix),
		Err: errors.New("no temporary file name available")}
}

const nameAlphabet = "abcdefghijklmnopqrstuvwxyz0123456789"

// randName is a 12-character unpredictable suffix, so a staging file's name is
// not guessable by a local attacker racing to pre-create it — the property
// os.CreateTemp provides and which O_EXCL on its own does not.
func randName() string {
	var b [12]byte
	for i := range b {
		b[i] = nameAlphabet[rand.IntN(len(nameAlphabet))]
	}
	return string(b[:])
}

// isExist recognises a collided temp-file name. os.IsExist is not used because
// the errno CREATE_NEW actually returns for a pre-existing name (ERROR_FILE_EXISTS)
// is not in syscall's ErrExist mapping on every Go version, and a miss here would
// abort name generation on the first collision instead of trying the next name.
func isExist(err error) bool {
	var errno syscall.Errno
	if !errors.As(err, &errno) {
		return false
	}
	return errno == windows.ERROR_FILE_EXISTS || errno == windows.ERROR_ALREADY_EXISTS
}

// backupSuffix marks the file the previous destination is moved to for the
// duration of a replace. A crash between the two renames leaves it behind with a
// recognisable name, which is a recoverable mess (the previous good copy is
// intact and discoverable) rather than a silently missing object.
const backupSuffix = ".movexa-replaced"

// rename replaces dst with src.
//
// Windows has no atomic replace-onto-an-open-file: MoveFileEx with
// REPLACE_EXISTING fails with ERROR_ACCESS_DENIED as long as ANY handle to dst
// is open, whatever sharing mask that handle used. Confirmed empirically, and it
// is not a Go limitation.
//
// What Windows does allow, given the open handles were opened with
// FILE_SHARE_DELETE — which is the case for every handle this codebase opens,
// once connectors go through this package — is renaming dst out of the way while
// its readers keep reading. So the replace becomes two moves:
//
//	dst -> dst+".movexa-replaced"   (readers unaffected, still on the old inode)
//	src -> dst                      (the new file is now published)
//
// That is not atomic in the POSIX sense: there is a microsecond window where the
// name does not exist. pkg/connector's Commit guarantee is that a concurrent
// reader never sees a *partially written* file, which this preserves — a reader
// either sees the old content through its open handle, sees the new file, or
// finds the name briefly absent, which is the same outcome a POSIX unlink+create
// sequence gives. The previous content is never destroyed: the backup is deleted
// only after the new file is in place, and restored if publishing fails.
func rename(src, dst string) error {
	err := attempt(src, dst)
	if err == nil {
		return nil
	}
	if !retryable(err) {
		return err
	}
	// Either a transient third-party handle (retry briefly) or a live handle on
	// dst (retrying forever will not help — go around it).
	for range retryAttempt {
		time.Sleep(retryAfter)
		err = attempt(src, dst)
		if err == nil {
			return nil
		}
		if !retryable(err) {
			return err
		}
		if berr := replaceViaBackup(src, dst); berr == nil {
			return nil
		} else if !retryable(berr) {
			return berr
		}
	}
	return fmt.Errorf("replace %s with %s: destination is held open by something outside this process: %w", dst, src, err)
}

func attempt(src, dst string) error { return os.Rename(src, dst) }

// replaceViaBackup performs the move-aside dance described on rename.
func replaceViaBackup(src, dst string) error {
	// Nothing to move aside: the plain rename's failure was about src, not dst,
	// and moving aside cannot help.
	if _, err := os.Lstat(dst); err != nil {
		return fmt.Errorf("stat destination: %w", err)
	}
	backup := dst + backupSuffix
	// A leftover backup from a crash blocks the move; clear it so this replace
	// can proceed. Losing that stale copy is the right call — the transfer it
	// belonged to was already superseded.
	if err := os.Remove(backup); err != nil && !os.IsNotExist(err) {
		return err
	}
	if err := os.Rename(dst, backup); err != nil {
		return err
	}
	if err := os.Rename(src, dst); err != nil {
		// Put the old file back. A failed publish must leave the destination
		// exactly as it was, or a resume would find nothing to reconcile.
		if restore := os.Rename(backup, dst); restore != nil {
			return errors.Join(err, fmt.Errorf("restoring %s after a failed publish: %w", backup, restore))
		}
		return err
	}
	// Best effort: the transfer succeeded, and a stray backup must not turn it
	// into an error. Discover will show it, which is honest.
	_ = os.Remove(backup)
	return nil
}

// retryable reports whether a rename failure is worth another go. A missing
// source or a read-only directory is not, and pretending otherwise would turn a
// real error into a pointless stall.
func retryable(err error) bool {
	var errno syscall.Errno
	if !errors.As(err, &errno) {
		return false
	}
	switch errno {
	case windows.ERROR_ACCESS_DENIED, windows.ERROR_SHARING_VIOLATION, windows.ERROR_LOCK_VIOLATION:
		return true
	}
	return false
}

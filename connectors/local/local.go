// Package local implements the file:// connector: the local filesystem.
// See docs/CONNECTOR_GUIDE.md for the general connector-writing pattern this
// follows.
package local

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"iter"
	"os"
	"path/filepath"
	"sync"

	"github.com/deziss/movexa/internal/fsx"
	"github.com/deziss/movexa/pkg/connector"
)

// partialSuffix names the staging file NewWriter writes to before Commit's
// atomic rename. It's deterministic (not per-attempt random) specifically so
// resume can find the same staging file again after a crash without needing
// to persist a generated name anywhere — the engine's SKIP LOCKED claim
// already guarantees only one worker ever writes to a given key at a time,
// so no collision risk from reusing the same name across attempts.
const partialSuffix = ".movexa-partial"

// Connector is the file:// connector.
type Connector struct{}

// New constructs the local connector. Registered once at package init.
func New() *Connector { return &Connector{} }

func (c *Connector) Scheme() connector.Scheme { return "file" }

func (c *Connector) Open(_ context.Context, ep connector.Endpoint) (connector.Session, error) {
	root := filepath.Clean(ep.Path)
	if root == "" {
		return nil, fmt.Errorf("local: endpoint has no path: %s", ep)
	}
	st, err := os.Lstat(root)
	if err == nil && !st.IsDir() {
		return &Session{
			root:       filepath.Dir(root),
			singleFile: filepath.Base(root),
		}, nil
	}
	return &Session{root: root}, nil
}

func (c *Connector) Capabilities() connector.Caps {
	return connector.Caps{
		RandomRead:    true,
		RandomWrite:   true,
		ServerCopy:    true,
		PreservePerms: true,
		Location:      connector.LocalityLocal,
	}
}

func init() { connector.Register(New()) }

// Session is a live file:// session rooted at one local directory.
type Session struct {
	root       string
	singleFile string
}

func (s *Session) Close() error { return nil }

func (s *Session) fullPath(key string) string {
	return filepath.Join(s.root, filepath.FromSlash(key))
}

// relKey converts an absolute filesystem path back to a Movexa key
// (forward-slash-separated, relative to the session root).
func (s *Session) relKey(path string) (string, error) {
	rel, err := filepath.Rel(s.root, path)
	if err != nil {
		return "", err
	}
	return filepath.ToSlash(rel), nil
}

func (s *Session) Discover(ctx context.Context, opts connector.DiscoverOpts) iter.Seq2[connector.Object, error] {
	return func(yield func(connector.Object, error) bool) {
		if s.singleFile != "" {
			if opts.Prefix != "" && opts.Prefix != s.singleFile {
				return
			}
			info, err := os.Lstat(s.fullPath(s.singleFile))
			if err != nil {
				if !os.IsNotExist(err) {
					yield(connector.Object{}, err)
				}
				return
			}
			yield(objectFromInfo(s.singleFile, info), nil)
			return
		}
		start := s.root
		if opts.Prefix != "" {
			start = s.fullPath(opts.Prefix)
		}
		walkErr := filepath.WalkDir(start, func(path string, d fs.DirEntry, err error) error {
			select {
			case <-ctx.Done():
				return ctx.Err()
			default:
			}
			if err != nil {
				if !yield(connector.Object{}, err) {
					return filepath.SkipAll
				}
				return nil
			}
			if path == s.root {
				return nil // don't yield the root itself.
			}
			info, ierr := d.Info()
			if ierr != nil {
				if !yield(connector.Object{}, ierr) {
					return filepath.SkipAll
				}
				return nil
			}
			key, rerr := s.relKey(path)
			if rerr != nil {
				if !yield(connector.Object{}, rerr) {
					return filepath.SkipAll
				}
				return nil
			}
			// Yield the entry itself first — including a directory's own
			// entry — THEN decide whether to descend into it. Non-recursive
			// listing shows one level (files and immediate subdirectory
			// names) without descending into those subdirectories' contents.
			if !yield(objectFromInfo(key, info), nil) {
				return filepath.SkipAll
			}
			if d.IsDir() && !opts.Recursive && path != start {
				return filepath.SkipDir
			}
			return nil
		})
		if walkErr != nil && !errors.Is(walkErr, filepath.SkipAll) && !errors.Is(walkErr, context.Canceled) {
			yield(connector.Object{}, walkErr)
		}
	}
}

func (s *Session) Stat(_ context.Context, key string) (connector.Object, error) {
	info, err := os.Lstat(s.fullPath(key))
	if err != nil {
		if os.IsNotExist(err) {
			return connector.Object{}, fmt.Errorf("%w: %s", connector.ErrNotFound, key)
		}
		return connector.Object{}, err
	}
	return objectFromInfo(key, info), nil
}

func (s *Session) NewReader(_ context.Context, key string, off, length int64) (io.ReadCloser, error) {
	// fsx, not os: a read in flight must not block a later Commit from replacing
	// the file (see internal/fsx).
	f, err := fsx.Open(s.fullPath(key))
	if err != nil {
		if os.IsNotExist(err) {
			return nil, fmt.Errorf("%w: %s", connector.ErrNotFound, key)
		}
		return nil, err
	}
	if off > 0 {
		if _, err := f.Seek(off, io.SeekStart); err != nil {
			f.Close()
			return nil, fmt.Errorf("local: seek %s to %d: %w", key, off, err)
		}
	}
	if length <= 0 {
		return f, nil
	}
	return &limitedReadCloser{r: io.LimitReader(f, length), c: f}, nil
}

type limitedReadCloser struct {
	r io.Reader
	c io.Closer
}

func (l *limitedReadCloser) Read(p []byte) (int, error) { return l.r.Read(p) }
func (l *limitedReadCloser) Close() error               { return l.c.Close() }

func (s *Session) NewWriter(_ context.Context, key string, off, total int64, _ connector.Object) (connector.Writer, error) {
	dst := s.fullPath(key)
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return nil, fmt.Errorf("local: mkdir for %s: %w", key, err)
	}
	tmp := dst + partialSuffix
	// Deliberately no O_TRUNC: NewWriter is called again, against the SAME
	// staging file, when Resume reconciles a crashed run (see
	// docs/adr/0002-dest-as-source-of-truth-resume.md) — truncating here
	// would destroy exactly the already-written bytes resume is trying to
	// preserve. Sizing is handled entirely by Truncate(total) below, which
	// is idempotent: called again with the SAME total on an already-correct-
	// size file, it changes nothing (Linux truncate(2) only touches bytes
	// outside the new size). A fresh transfer just gets an empty file from
	// O_CREATE, so this has no effect on the non-resume path either.
	f, err := fsx.OpenFile(tmp, os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, fmt.Errorf("local: open staging file for %s: %w", key, err)
	}
	if total > 0 {
		// Reserve the final size up front: lets concurrent WriteAt calls
		// (Caps.RandomWrite) land anywhere in [0, total) immediately,
		// including past the current end-of-file (a sparse hole until
		// written), without each writer racing to extend the file itself.
		if err := f.Truncate(total); err != nil {
			f.Close()
			return nil, fmt.Errorf("local: preallocate %s to %d bytes: %w", key, total, err)
		}
	}
	return &Writer{f: f, tmp: tmp, dst: dst, pos: off}, nil
}

func (s *Session) Mkdir(_ context.Context, key string) error {
	return os.MkdirAll(s.fullPath(key), 0o755)
}

// Writer is the file:// Writer/RandomWriter implementation: sequential
// Write advances an internal cursor from the offset NewWriter was given;
// WriteAt (RandomWriter) lets concurrent chunk workers write disjoint byte
// ranges into the same staging file safely (pwrite doesn't move a shared
// file cursor, so no external locking is needed between concurrent WriteAt
// callers — see the os.File.WriteAt doc comment).
type Writer struct {
	f        *os.File
	tmp, dst string
	mu       sync.Mutex // guards pos; Write is meant to be called from one goroutine, but cheap to make safe anyway.
	pos      int64
}

func (w *Writer) Write(p []byte) (int, error) {
	w.mu.Lock()
	pos := w.pos
	w.mu.Unlock()
	n, err := w.f.WriteAt(p, pos)
	w.mu.Lock()
	w.pos += int64(n)
	w.mu.Unlock()
	return n, err
}

// WriteAt implements connector.RandomWriter.
func (w *Writer) WriteAt(p []byte, off int64) (int, error) {
	return w.f.WriteAt(p, off)
}

func (w *Writer) Commit(_ context.Context) (connector.Object, error) {
	if err := w.f.Sync(); err != nil {
		return connector.Object{}, fmt.Errorf("local: fsync staging file: %w", err)
	}
	if err := w.f.Close(); err != nil {
		return connector.Object{}, fmt.Errorf("local: close staging file: %w", err)
	}
	if err := fsx.Rename(w.tmp, w.dst); err != nil {
		return connector.Object{}, fmt.Errorf("local: atomic rename %s -> %s: %w", w.tmp, w.dst, err)
	}
	info, err := os.Lstat(w.dst)
	if err != nil {
		return connector.Object{}, err
	}
	key, err := filepath.Rel(filepath.Dir(w.dst), w.dst)
	if err != nil {
		key = filepath.Base(w.dst)
	}
	return objectFromInfo(filepath.ToSlash(key), info), nil
}

func (w *Writer) Abort(_ context.Context) error {
	w.f.Close()
	err := os.Remove(w.tmp)
	if err != nil && os.IsNotExist(err) {
		return nil
	}
	return err
}

// --- optional interfaces -------------------------------------------------

func (s *Session) Delete(_ context.Context, key string) error {
	err := os.Remove(s.fullPath(key))
	if err != nil && os.IsNotExist(err) {
		return fmt.Errorf("%w: %s", connector.ErrNotFound, key)
	}
	return err
}

// CanCopyFrom accepts any other local session — CopyFrom itself handles
// same-device (reflink) vs cross-device (plain copy) transparently, so there
// is no need to distinguish them here.
func (s *Session) CanCopyFrom(src connector.Session) bool {
	_, ok := src.(*Session)
	return ok
}

// CopyFrom attempts a copy-on-write clone of the whole object and falls back to
// a plain byte copy when that's unavailable — either way this stays a
// same-machine copy that never goes through the engine's chunking pipeline.
//
// The clone is platform-specific and deliberately all-or-nothing:
//
//   - Linux: FICLONE (btrfs/xfs/reiserfs/NFS server-side), whole-file reflink.
//   - macOS: clonefile(2) (APFS), which is path-based rather than fd-based.
//   - anywhere else, or on any clone failure: byte copy.
//
// A failed clone is never an error — cross-device and non-CoW filesystems are
// the normal case, not the exception — so callers cannot tell the two paths
// apart, which is the point: the result is the same bytes either way.
func (s *Session) CopyFrom(_ context.Context, src connector.Session, srcKey, dstKey string, _ connector.Object) (connector.Object, error) {
	srcSess, ok := src.(*Session)
	if !ok {
		return connector.Object{}, fmt.Errorf("%w: CopyFrom source is not a local session", connector.ErrNotSupported)
	}
	srcPath := srcSess.fullPath(srcKey)
	dstPath := s.fullPath(dstKey)
	if err := os.MkdirAll(filepath.Dir(dstPath), 0o755); err != nil {
		return connector.Object{}, err
	}

	tmp := dstPath + partialSuffix
	if !tryClone(tmp, srcPath) {
		if err := copyInto(tmp, srcPath); err != nil {
			return connector.Object{}, err
		}
	}
	if err := fsx.Rename(tmp, dstPath); err != nil {
		return connector.Object{}, err
	}

	info, err := os.Lstat(dstPath)
	if err != nil {
		return connector.Object{}, err
	}
	return objectFromInfo(dstKey, info), nil
}

// copyInto is the byte-copy fallback: write to a fresh staging file at dstPath,
// fsync, close. Split out so the platform clone helpers can share the same
// durability guarantees rather than each re-deriving them.
func copyInto(dstPath, srcPath string) (err error) {
	in, err := fsx.Open(srcPath)
	if err != nil {
		return err
	}
	defer func() {
		cerr := in.Close()
		if err == nil {
			err = cerr
		}
	}()

	out, err := fsx.OpenFile(dstPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		_ = out.Close()
		_ = os.Remove(dstPath)
		return fmt.Errorf("local: copy %s -> %s: %w", srcPath, dstPath, err)
	}
	if err := out.Sync(); err != nil {
		_ = out.Close()
		_ = os.Remove(dstPath)
		return err
	}
	return out.Close()
}

// StatPartial and NewPartialReader implement connector.PartialReader — they
// read the SAME `.movexa-partial` staging file NewWriter writes to, letting
// resume re-verify already-checkpointed chunks against what's actually on
// disk before trusting them (docs/adr/0002).
func (s *Session) StatPartial(_ context.Context, key string) (connector.Object, error) {
	path := s.fullPath(key) + partialSuffix
	info, err := os.Lstat(path)
	if err != nil {
		if os.IsNotExist(err) {
			return connector.Object{}, fmt.Errorf("%w: no partial for %s", connector.ErrNotFound, key)
		}
		return connector.Object{}, err
	}
	return objectFromInfo(key, info), nil
}

func (s *Session) NewPartialReader(_ context.Context, key string, off, length int64) (io.ReadCloser, error) {
	f, err := fsx.Open(s.fullPath(key) + partialSuffix)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, fmt.Errorf("%w: no partial for %s", connector.ErrNotFound, key)
		}
		return nil, err
	}
	if off > 0 {
		if _, err := f.Seek(off, io.SeekStart); err != nil {
			f.Close()
			return nil, fmt.Errorf("local: seek partial %s to %d: %w", key, off, err)
		}
	}
	if length <= 0 {
		return f, nil
	}
	return &limitedReadCloser{r: io.LimitReader(f, length), c: f}, nil
}

func (s *Session) Checksum(_ context.Context, key string, algo connector.HashAlgo) ([]byte, error) {
	return nil, fmt.Errorf("%w: local has no cheap native checksum (algo %s) — use content verification instead", connector.ErrNotSupported, algo)
}

// RsyncSpec implements connector.RsyncTarget: a local session's path is
// always real and local to this process, so this never needs an ssh remote
// shell.
func (s *Session) RsyncSpec(_ context.Context, key string) (connector.RsyncSpec, error) {
	return connector.RsyncSpec{Local: true, Path: s.fullPath(key)}, nil
}

// ReadMeta/WriteMeta cover POSIX permissions and ownership. Extended
// attributes and ACLs (Verify level L3) are not implemented in Phase 1 — see
// docs/DEFERRED.md.
func (s *Session) ReadMeta(_ context.Context, key string) (map[string]string, error) {
	info, err := os.Lstat(s.fullPath(key))
	if err != nil {
		return nil, err
	}
	uid, gid, ok := ownerOf(info)
	if !ok {
		return nil, fmt.Errorf("%w: no POSIX ownership metadata available for %s on this platform", connector.ErrNotSupported, key)
	}
	return map[string]string{
		"mode": fmt.Sprintf("%o", info.Mode().Perm()),
		"uid":  fmt.Sprint(uid),
		"gid":  fmt.Sprint(gid),
	}, nil
}

func (s *Session) WriteMeta(_ context.Context, key string, m map[string]string) error {
	path := s.fullPath(key)
	if modeStr, ok := m["mode"]; ok {
		var mode uint32
		if _, err := fmt.Sscanf(modeStr, "%o", &mode); err != nil {
			return fmt.Errorf("local: parse mode %q: %w", modeStr, err)
		}
		if err := os.Chmod(path, os.FileMode(mode)); err != nil {
			return err
		}
	}
	uidStr, hasUID := m["uid"]
	gidStr, hasGID := m["gid"]
	if hasUID || hasGID {
		uid, gid := -1, -1
		if hasUID {
			if _, err := fmt.Sscan(uidStr, &uid); err != nil {
				return fmt.Errorf("local: parse uid %q: %w", uidStr, err)
			}
		}
		if hasGID {
			if _, err := fmt.Sscan(gidStr, &gid); err != nil {
				return fmt.Errorf("local: parse gid %q: %w", gidStr, err)
			}
		}
		if err := applyOwner(path, uid, gid); err != nil {
			return err
		}
	}
	return nil
}

func objectFromInfo(key string, info fs.FileInfo) connector.Object {
	kind := connector.KindFile
	switch {
	case info.Mode()&os.ModeSymlink != 0:
		kind = connector.KindSymlink
	case info.IsDir():
		kind = connector.KindDir
	}
	// Ownership is POSIX-only; off-POSIX it is reported as -1/-1 rather than
	// invented, so verification treats it as absent instead of as a mismatch.
	uid, gid := -1, -1
	if u, g, ok := ownerOf(info); ok {
		uid, gid = u, g
	}
	return connector.Object{
		Key:     key,
		Kind:    kind,
		Size:    info.Size(),
		ModTime: info.ModTime(),
		Mode:    uint32(info.Mode().Perm()),
		UID:     uid,
		GID:     gid,
	}
}

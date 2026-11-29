// Package smb implements the smb:// connector: an SMB2/3 share, via
// github.com/hirochachacha/go-smb2 (BSD-licensed, pure Go — no cgo, keeps
// CGO_ENABLED=0). See docs/CONNECTOR_GUIDE.md for the general
// connector-writing pattern this follows; connectors/local is the closest
// sibling (same staging-file-then-atomic-rename Writer strategy).
//
// # Endpoint URI
//
// smb://host[:port]/ShareName/path — see pkg/connector/endpoint.go's
// ParseURI: like s3://, Host carries only the server (no embedded
// user@, since ParseURI's generic branch doesn't special-case a scheme for
// that — credentials come from Params/secret/env, matching connectors/s3's
// convention below), and Path is "ShareName/path" with no leading slash.
// Open splits the first path segment off as the SMB share name and mounts
// it; everything after that is this session's root within the share.
//
// Recognized Params (each falls back to an env var, matching the
// MOVEXA_S3_*/MOVEXA_SFTP_* convention already established):
//
//	user      - SMB/NTLM username.                Falls back to $MOVEXA_SMB_USER.
//	domain    - NTLM domain/workgroup, optional.   Falls back to $MOVEXA_SMB_DOMAIN.
//	port      - defaults to "445".                 Falls back to $MOVEXA_SMB_PORT.
//	password  - TEST/DEV-ONLY escape hatch, see Credentials below.
//
// # Credentials
//
// Same three-tier resolution connectors/s3 and connectors/sftp use:
//
//  1. Params["password"] — TEST/DEV-ONLY, so tests can point at a local
//     Samba container without wiring a SecretRef at all.
//  2. ep.Secret, resolved via resolveSecretRef ("env:VARNAME" only in Phase 1).
//  3. $MOVEXA_SMB_PASSWORD — lets tests/dev skip wiring a SecretRef entirely.
//
// # No POSIX permissions
//
// SMB has no uid/gid/POSIX-mode concept (FileStat exposes Windows
// FileAttributes instead) — Capabilities.PreservePerms is false, and this
// connector does not implement Metadataer. It also doesn't implement
// Copier (no native same-share server-side copy is exposed by this client
// library) or connector.RsyncTarget (SMB isn't ssh-based; transports/rsync
// doesn't apply here).
package smb

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"iter"
	"net"
	"os"
	"path"
	"strings"
	"sync"
	"time"

	smb2 "github.com/hirochachacha/go-smb2"

	"github.com/deziss/movexa/internal/secret"
	"github.com/deziss/movexa/pkg/connector"
)

const partialSuffix = ".movexa-partial"

const secretRefEnvPrefix = secret.SchemeEnv

const (
	envUser     = "MOVEXA_SMB_USER"
	envDomain   = "MOVEXA_SMB_DOMAIN"
	envPort     = "MOVEXA_SMB_PORT"
	envPassword = "MOVEXA_SMB_PASSWORD"
	defaultPort = "445"
	dialTimeout = 15 * time.Second
)

// Connector is the smb:// connector.
type Connector struct{}

func New() *Connector { return &Connector{} }

func (c *Connector) Scheme() connector.Scheme { return "smb" }

func (c *Connector) Capabilities() connector.Caps {
	return connector.Caps{
		RandomRead:  true,
		RandomWrite: true,
		// See the package doc comment's "No POSIX permissions" section.
		PreservePerms: false,
		Location:      connector.LocalityLAN,
	}
}

func init() { connector.Register(New()) }

func (c *Connector) Open(ctx context.Context, ep connector.Endpoint) (connector.Session, error) {
	host := firstNonEmpty(ep.Host, os.Getenv("MOVEXA_SMB_HOST"))
	if host == "" {
		return nil, fmt.Errorf("smb: no host resolved: set it in the URI (smb://host/Share/path)")
	}
	// ep.Host may already carry a port (host:port) from the URI; only fall
	// back to Params/env when it doesn't.
	if _, _, err := net.SplitHostPort(host); err != nil {
		port := firstNonEmpty(ep.Params["port"], os.Getenv(envPort), defaultPort)
		host = net.JoinHostPort(host, port)
	}

	share, root, err := splitShareAndRoot(ep.Path)
	if err != nil {
		return nil, err
	}

	user := firstNonEmpty(ep.Params["user"], os.Getenv(envUser))
	if user == "" {
		return nil, fmt.Errorf("smb: no user resolved: set params[user] or $%s", envUser)
	}
	password, err := resolvePassword(ep)
	if err != nil {
		return nil, err
	}
	domain := firstNonEmpty(ep.Params["domain"], os.Getenv(envDomain))

	dialer := net.Dialer{Timeout: dialTimeout}
	conn, err := dialer.DialContext(ctx, "tcp", host)
	if err != nil {
		return nil, fmt.Errorf("smb: dial %s: %w", host, err)
	}

	d := &smb2.Dialer{Initiator: &smb2.NTLMInitiator{User: user, Password: password, Domain: domain}}
	sess, err := d.DialContext(ctx, conn)
	if err != nil {
		conn.Close()
		return nil, fmt.Errorf("smb: session setup with %s: %w", host, err)
	}

	fsShare, err := sess.Mount(share)
	if err != nil {
		sess.Logoff()
		conn.Close()
		return nil, fmt.Errorf("smb: mount share %q on %s: %w", share, host, err)
	}

	return &Session{share: fsShare, sess: sess, conn: conn, root: root}, nil
}

// splitShareAndRoot pulls the first path segment off ep.Path (already
// leading-slash-stripped by ParseURI's generic branch) as the SMB share
// name; everything after that is the session's root within that share.
func splitShareAndRoot(epPath string) (share, root string, err error) {
	trimmed := strings.TrimPrefix(epPath, "/")
	if trimmed == "" {
		return "", "", fmt.Errorf("smb: URI has no share name (expected smb://host/ShareName[/path])")
	}
	parts := strings.SplitN(trimmed, "/", 2)
	share = parts[0]
	if len(parts) == 2 {
		root = parts[1]
	}
	return share, root, nil
}

func resolvePassword(ep connector.Endpoint) (string, error) {
	if pw := ep.Params["password"]; pw != "" {
		return pw, nil
	}
	if ep.Secret != "" {
		if v, err := resolveSecretRef(ep.Secret); err == nil {
			return v, nil
		}
	}
	if pw := os.Getenv(envPassword); pw != "" {
		return pw, nil
	}
	return "", fmt.Errorf("smb: no password resolved: set params[password] (test/dev), ep.Secret to an %q reference, or $%s", secretRefEnvPrefix+"VARNAME", envPassword)
}

// resolveSecretRef resolves one Endpoint.Secret reference by delegating to
// internal/secret, the single owner of the reference grammar (env: / file: /
// vault:). A per-call Resolver rather than a package-wide singleton is
// deliberate: it caches nothing, so each Open sees the environment exactly as
// it is now, which is the behaviour the pre-delegation version had and what the
// env-var-driven tests here depend on.
func resolveSecretRef(ref connector.SecretRef) (string, error) {
	return secret.NewResolver().ResolveRef(context.Background(), ref)
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if v != "" {
			return v
		}
	}
	return ""
}

// Session is a live smb:// session mounted on one share, rooted at one
// directory within it.
type Session struct {
	share *smb2.Share
	sess  *smb2.Session
	conn  net.Conn
	root  string
}

func (s *Session) Close() error {
	uerr := s.share.Umount()
	lerr := s.sess.Logoff()
	cerr := s.conn.Close()
	if uerr != nil {
		return uerr
	}
	if lerr != nil {
		return lerr
	}
	return cerr
}

func (s *Session) fullPath(key string) string {
	if key == "" {
		return s.root
	}
	return path.Join(s.root, key)
}

func (s *Session) relKey(p string) string {
	return strings.TrimPrefix(strings.TrimPrefix(p, s.root), "/")
}

func isNotExist(err error) bool {
	return errors.Is(err, fs.ErrNotExist) || errors.Is(err, os.ErrNotExist)
}

func (s *Session) Discover(ctx context.Context, opts connector.DiscoverOpts) iter.Seq2[connector.Object, error] {
	return func(yield func(connector.Object, error) bool) {
		start := s.root
		if opts.Prefix != "" {
			start = s.fullPath(opts.Prefix)
		}
		// A destination root that doesn't exist yet (nothing has ever been
		// written there) is an EMPTY destination, not an error — same
		// semantics connectors/s3 and connectors/sftp already established
		// for a brand-new target. Plan relies on this to treat it as
		// "create everything" rather than failing outright.
		if _, err := s.share.Lstat(start); isNotExist(err) {
			return
		}
		s.walk(ctx, start, start, opts.Recursive, yield)
	}
}

// walk lists one directory at a time (go-smb2's Share has no lazy/paginated
// ReadDir the way local's WalkDir or sftp's Walker do — it always returns a
// full slice per directory), recursing only when opts requests it. Laziness
// is still preserved across the OVERALL tree: yield is called between
// directories, so a caller that stops ranging early (the iter.Seq2
// contract) skips any directory not yet visited.
func (s *Session) walk(ctx context.Context, dir, start string, recursive bool, yield func(connector.Object, error) bool) bool {
	if err := ctx.Err(); err != nil {
		return yield(connector.Object{}, err)
	}
	entries, err := s.share.ReadDir(dir)
	if err != nil {
		return yield(connector.Object{}, err)
	}
	for _, info := range entries {
		p := path.Join(dir, info.Name())
		key := s.relKey(p)
		if !yield(objectFromInfo(key, info), nil) {
			return false
		}
		if info.IsDir() && recursive {
			if !s.walk(ctx, p, start, recursive, yield) {
				return false
			}
		}
	}
	return true
}

func (s *Session) Stat(_ context.Context, key string) (connector.Object, error) {
	info, err := s.share.Lstat(s.fullPath(key))
	if err != nil {
		if isNotExist(err) {
			return connector.Object{}, fmt.Errorf("%w: %s", connector.ErrNotFound, key)
		}
		return connector.Object{}, err
	}
	return objectFromInfo(key, info), nil
}

func (s *Session) NewReader(_ context.Context, key string, off, length int64) (io.ReadCloser, error) {
	f, err := s.share.Open(s.fullPath(key))
	if err != nil {
		if isNotExist(err) {
			return nil, fmt.Errorf("%w: %s", connector.ErrNotFound, key)
		}
		return nil, err
	}
	if off > 0 {
		if _, err := f.Seek(off, io.SeekStart); err != nil {
			f.Close()
			return nil, fmt.Errorf("smb: seek %s to %d: %w", key, off, err)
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
	if dir := path.Dir(dst); dir != "." {
		if err := s.share.MkdirAll(dir, 0o755); err != nil {
			return nil, fmt.Errorf("smb: mkdir for %s: %w", key, err)
		}
	}
	tmp := dst + partialSuffix
	// No O_TRUNC — same resume rationale as connectors/local: NewWriter is
	// called again against the SAME staging file when Resume reconciles a
	// crashed run.
	f, err := s.share.OpenFile(tmp, os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, fmt.Errorf("smb: open staging file for %s: %w", key, err)
	}
	if total > 0 {
		if err := f.Truncate(total); err != nil {
			f.Close()
			return nil, fmt.Errorf("smb: preallocate %s to %d bytes: %w", key, total, err)
		}
	}
	return &Writer{share: s.share, f: f, tmp: tmp, dst: dst, pos: off}, nil
}

func (s *Session) Mkdir(_ context.Context, key string) error {
	return s.share.MkdirAll(s.fullPath(key), 0o755)
}

// Writer is the smb Writer/RandomWriter implementation — same staging-file-
// then-atomic-rename strategy as connectors/local and connectors/sftp.
type Writer struct {
	share    *smb2.Share
	f        *smb2.File
	tmp, dst string
	mu       sync.Mutex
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
		return connector.Object{}, fmt.Errorf("smb: sync staging file: %w", err)
	}
	if err := w.f.Close(); err != nil {
		return connector.Object{}, fmt.Errorf("smb: close staging file: %w", err)
	}
	// This client's Rename maps to SMB2 FileRenameInformation; if the
	// destination already exists (an UPDATE-mode transfer overwriting a
	// prior version) some servers reject that without an explicit replace
	// flag this library doesn't expose, so fall back to remove-then-rename
	// — a brief non-atomic window, documented rather than hidden, matching
	// connectors/sftp's identical fallback for the same reason.
	if err := w.share.Rename(w.tmp, w.dst); err != nil {
		if _, statErr := w.share.Lstat(w.dst); statErr == nil {
			if rmErr := w.share.Remove(w.dst); rmErr != nil {
				return connector.Object{}, fmt.Errorf("smb: remove existing %s before rename fallback: %w", w.dst, rmErr)
			}
		}
		if err := w.share.Rename(w.tmp, w.dst); err != nil {
			return connector.Object{}, fmt.Errorf("smb: rename %s -> %s: %w", w.tmp, w.dst, err)
		}
	}
	info, err := w.share.Lstat(w.dst)
	if err != nil {
		return connector.Object{}, err
	}
	return objectFromInfo(path.Base(w.dst), info), nil
}

func (w *Writer) Abort(_ context.Context) error {
	w.f.Close()
	err := w.share.Remove(w.tmp)
	if err != nil && isNotExist(err) {
		return nil
	}
	return err
}

// --- optional interfaces -------------------------------------------------

func (s *Session) Delete(_ context.Context, key string) error {
	err := s.share.Remove(s.fullPath(key))
	if err != nil && isNotExist(err) {
		return fmt.Errorf("%w: %s", connector.ErrNotFound, key)
	}
	return err
}

// StatPartial and NewPartialReader implement connector.PartialReader,
// reading the same staging file NewWriter writes to — see connectors/local
// and connectors/sftp's identical mechanism.
func (s *Session) StatPartial(_ context.Context, key string) (connector.Object, error) {
	p := s.fullPath(key) + partialSuffix
	info, err := s.share.Lstat(p)
	if err != nil {
		if isNotExist(err) {
			return connector.Object{}, fmt.Errorf("%w: no partial for %s", connector.ErrNotFound, key)
		}
		return connector.Object{}, err
	}
	return objectFromInfo(key, info), nil
}

func (s *Session) NewPartialReader(_ context.Context, key string, off, length int64) (io.ReadCloser, error) {
	f, err := s.share.Open(s.fullPath(key) + partialSuffix)
	if err != nil {
		if isNotExist(err) {
			return nil, fmt.Errorf("%w: no partial for %s", connector.ErrNotFound, key)
		}
		return nil, err
	}
	if off > 0 {
		if _, err := f.Seek(off, io.SeekStart); err != nil {
			f.Close()
			return nil, fmt.Errorf("smb: seek partial %s to %d: %w", key, off, err)
		}
	}
	if length <= 0 {
		return f, nil
	}
	return &limitedReadCloser{r: io.LimitReader(f, length), c: f}, nil
}

func objectFromInfo(key string, info os.FileInfo) connector.Object {
	kind := connector.KindFile
	if info.IsDir() {
		kind = connector.KindDir
	}
	return connector.Object{
		Key:     key,
		Kind:    kind,
		Size:    info.Size(),
		ModTime: info.ModTime(),
		// No POSIX mode/uid/gid — see the package doc comment.
		Mode: 0,
		UID:  -1,
		GID:  -1,
	}
}

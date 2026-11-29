// Package ftp implements the ftp:// and ftps:// connectors, via
// github.com/jlaffaye/ftp (ISC-licensed, pure Go). See
// docs/CONNECTOR_GUIDE.md for the general connector-writing pattern this
// follows; connectors/local is the closest sibling for the staging-file-
// then-atomic-rename Writer strategy.
//
// # Endpoint URI
//
// ftp://host[:port]/path or ftps://host[:port]/path (the "s" variant
// selects explicit TLS — see Connector.tls) — Host/Path come straight from
// pkg/connector/endpoint.go's generic ParseURI branch (same shape as
// s3:///webdav://; no embedded user@, credentials come from Params/secret/
// env). Recognized Params (each falls back to an env var):
//
//	user      - FTP username.                      Falls back to $MOVEXA_FTP_USER.
//	port      - defaults to "21".                   Falls back to $MOVEXA_FTP_PORT.
//	password  - TEST/DEV-ONLY escape hatch, see Credentials below.
//
// # Credentials
//
// Same three-tier resolution every other Phase 2 connector uses:
// Params["password"] (test/dev) -> ep.Secret via "env:VARNAME" ->
// $MOVEXA_FTP_PASSWORD.
//
// # One connection, no concurrency, no positional writes
//
// The FTP protocol itself allows exactly one data connection at a time per
// control connection — github.com/jlaffaye/ftp's ServerConn docs say
// plainly "it is not safe to be called concurrently." This is a real
// protocol-level constraint, not a library shortcoming, and it shapes this
// whole connector:
//
//   - Capabilities.RandomRead/RandomWrite are both false, so
//     internal/engine never dispatches parallel chunk workers against a
//     Session — see transports/stream.Transport.Transfer, which branches
//     on the DESTINATION Writer's RandomWriter type assertion alone; a
//     false RandomWrite here forces the sequential chunked path
//     (transferChunkedSequential), which touches one Writer/Reader at a
//     time by construction — exactly what one FTP connection can do.
//   - Session additionally guards every ServerConn call with its own
//     mutex, held for the full lifetime of an open reader/writer (not just
//     the call that created it), because a SOURCE-side Session can still
//     be read from concurrently if the DESTINATION side supports
//     RandomWrite (the parallel-vs-sequential decision is destination-
//     driven, not source-driven) — this connector must defend itself
//     either way, not rely on the caller's transport choice.
//   - jlaffaye/ftp's Stor/StorFrom each consume a whole io.Reader in ONE
//     blocking call, not the "open a handle, Write() many times" shape
//     connector.Writer needs. NewWriter bridges this with an io.Pipe: a
//     background goroutine runs the blocking Stor(From) call against the
//     pipe's read side for the Writer's entire lifetime, while Write()
//     feeds the pipe's write side — this works for both a single whole-
//     item write and a sequence of sequential chunk writes, since
//     RandomWrite=false guarantees nothing but sequential Write calls ever
//     reach one Writer instance.
//
// RetrFrom/StorFrom's native offset support (the FTP REST command) is what
// makes connector.PartialReader implementable at all here — see StatPartial/
// NewPartialReader.
package ftp

import (
	"context"
	"errors"
	"fmt"
	"io"
	"iter"
	"net/textproto"
	"os"
	"path"
	"strings"
	"sync"
	"time"

	goftp "github.com/jlaffaye/ftp"

	"github.com/deziss/movexa/internal/secret"
	"github.com/deziss/movexa/pkg/connector"
)

const partialSuffix = ".movexa-partial"

const secretRefEnvPrefix = secret.SchemeEnv

const (
	envUser     = "MOVEXA_FTP_USER"
	envPort     = "MOVEXA_FTP_PORT"
	envPassword = "MOVEXA_FTP_PASSWORD"
	defaultPort = "21"
	dialTimeout = 15 * time.Second
)

// Connector is the ftp:// (tls=false) / ftps:// (tls=true, explicit FTPS)
// connector.
type Connector struct{ tls bool }

func NewFTP() *Connector  { return &Connector{tls: false} }
func NewFTPS() *Connector { return &Connector{tls: true} }

func (c *Connector) Scheme() connector.Scheme {
	if c.tls {
		return "ftps"
	}
	return "ftp"
}

func (c *Connector) Capabilities() connector.Caps {
	return connector.Caps{
		// See the package doc comment's "One connection, no concurrency,
		// no positional writes" section for why both are false.
		RandomRead:    false,
		RandomWrite:   false,
		PreservePerms: false,
		Location:      connector.LocalityLAN,
	}
}

func init() {
	connector.Register(NewFTP())
	connector.Register(NewFTPS())
}

func (c *Connector) Open(ctx context.Context, ep connector.Endpoint) (connector.Session, error) {
	if ep.Host == "" {
		return nil, fmt.Errorf("ftp: endpoint has no host: %s", ep)
	}
	host := ep.Host
	if _, _, err := splitHostPort(host); err != nil {
		port := firstNonEmpty(ep.Params["port"], os.Getenv(envPort), defaultPort)
		host = host + ":" + port
	}

	user := firstNonEmpty(ep.Params["user"], os.Getenv(envUser))
	if user == "" {
		return nil, fmt.Errorf("ftp: no user resolved: set params[user] or $%s", envUser)
	}
	password, err := resolvePassword(ep)
	if err != nil {
		return nil, err
	}

	opts := []goftp.DialOption{goftp.DialWithContext(ctx), goftp.DialWithTimeout(dialTimeout)}
	conn, err := goftp.Dial(host, opts...)
	if err != nil {
		return nil, fmt.Errorf("ftp: dial %s: %w", host, err)
	}
	if err := conn.Login(user, password); err != nil {
		conn.Quit()
		return nil, fmt.Errorf("ftp: login to %s: %w", host, err)
	}

	root := "/" + strings.TrimPrefix(ep.Path, "/")
	return &Session{conn: conn, root: path.Clean(root)}, nil
}

func splitHostPort(host string) (string, string, error) {
	idx := strings.LastIndex(host, ":")
	if idx < 0 {
		return "", "", fmt.Errorf("no port")
	}
	return host[:idx], host[idx+1:], nil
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
	return "", fmt.Errorf("ftp: no password resolved: set params[password] (test/dev), ep.Secret to an %q reference, or $%s", secretRefEnvPrefix+"VARNAME", envPassword)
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

func isNotExist(err error) bool {
	var tpErr *textproto.Error
	if errors.As(err, &tpErr) {
		return tpErr.Code == goftp.StatusFileUnavailable || tpErr.Code == goftp.StatusFileActionIgnored
	}
	return false
}

// Session is a live ftp(s):// session rooted at one remote directory.
// mu serializes every operation against conn — see the package doc
// comment's concurrency section.
type Session struct {
	conn *goftp.ServerConn
	root string
	mu   sync.Mutex
}

func (s *Session) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.conn.Quit()
}

func (s *Session) fullPath(key string) string {
	if key == "" {
		return s.root
	}
	return path.Join(s.root, key)
}

// findEntry looks up one entry by LISTing its parent directory and matching
// by name — NOT via MLST/GetEntry, which many real FTP servers (including
// vsftpd's common default config) simply don't implement, returning "502
// Command not implemented" for every call. LIST is universally supported
// (Discover already depends on it), so this is the portable way to answer
// "does this one path exist, and what's its size/kind" — the same
// technique a real FTP client falls back to. Callers must already hold
// s.mu; this never locks itself, so it composes into to a call already
// holding it (findEntry does an entire List() itself, which would deadlock
// against a self-locking version).
func (s *Session) findEntry(fullPath string) (*goftp.Entry, error) {
	dir, base := path.Dir(fullPath), path.Base(fullPath)
	entries, err := s.conn.List(dir)
	if err != nil {
		if isNotExist(err) {
			return nil, connector.ErrNotFound
		}
		return nil, err
	}
	for _, e := range entries {
		if e.Name == base {
			return e, nil
		}
	}
	return nil, connector.ErrNotFound
}

func (s *Session) relKey(p string) string {
	return strings.TrimPrefix(strings.TrimPrefix(p, s.root), "/")
}

func (s *Session) Discover(ctx context.Context, opts connector.DiscoverOpts) iter.Seq2[connector.Object, error] {
	return func(yield func(connector.Object, error) bool) {
		start := s.root
		if opts.Prefix != "" {
			start = s.fullPath(opts.Prefix)
		}
		s.mu.Lock()
		_, statErr := s.conn.List(start)
		s.mu.Unlock()
		// A destination root that doesn't exist yet is an EMPTY
		// destination, not an error — same convention every other Phase 2
		// connector established for a brand-new target. Checked via LIST on
		// the path itself (not findEntry, which needs a PARENT to search)
		// — see findEntry's doc comment on why MLST/GetEntry is avoided.
		if isNotExist(statErr) {
			return
		}
		s.walk(ctx, start, opts.Recursive, yield)
	}
}

// walk lists one directory at a time via LIST (github.com/jlaffaye/ftp has
// no lazy/paginated directory listing either), recursing only when opts
// requests it — same structure/rationale as connectors/smb and
// connectors/webdav.
func (s *Session) walk(ctx context.Context, dir string, recursive bool, yield func(connector.Object, error) bool) bool {
	if err := ctx.Err(); err != nil {
		return yield(connector.Object{}, err)
	}
	s.mu.Lock()
	entries, err := s.conn.List(dir)
	s.mu.Unlock()
	if err != nil {
		return yield(connector.Object{}, err)
	}
	for _, e := range entries {
		if e.Name == "." || e.Name == ".." {
			continue
		}
		p := path.Join(dir, e.Name)
		key := s.relKey(p)
		if !yield(objectFromEntry(key, e), nil) {
			return false
		}
		if e.Type == goftp.EntryTypeFolder && recursive {
			if !s.walk(ctx, p, recursive, yield) {
				return false
			}
		}
	}
	return true
}

func (s *Session) Stat(_ context.Context, key string) (connector.Object, error) {
	s.mu.Lock()
	entry, err := s.findEntry(s.fullPath(key))
	s.mu.Unlock()
	if err != nil {
		if errors.Is(err, connector.ErrNotFound) {
			return connector.Object{}, fmt.Errorf("%w: %s", connector.ErrNotFound, key)
		}
		return connector.Object{}, err
	}
	return objectFromEntry(key, entry), nil
}

// lockedReader releases Session.mu on Close — see the package doc
// comment: a reader's lock must span its whole lifetime, not just the call
// that created it.
type lockedReader struct {
	r    io.ReadCloser
	mu   *sync.Mutex
	once sync.Once
}

func (l *lockedReader) Read(p []byte) (int, error) { return l.r.Read(p) }

func (l *lockedReader) Close() error {
	err := l.r.Close()
	l.once.Do(l.mu.Unlock)
	return err
}

func (s *Session) NewReader(_ context.Context, key string, off, length int64) (io.ReadCloser, error) {
	s.mu.Lock()
	var resp *goftp.Response
	var err error
	if off > 0 {
		resp, err = s.conn.RetrFrom(s.fullPath(key), uint64(off))
	} else {
		resp, err = s.conn.Retr(s.fullPath(key))
	}
	if err != nil {
		s.mu.Unlock()
		if isNotExist(err) {
			return nil, fmt.Errorf("%w: %s", connector.ErrNotFound, key)
		}
		return nil, err
	}
	lr := &lockedReader{r: resp, mu: &s.mu}
	if length <= 0 {
		return lr, nil
	}
	return &limitedReadCloser{r: io.LimitReader(resp, length), c: lr}, nil
}

type limitedReadCloser struct {
	r io.Reader
	c io.Closer
}

func (l *limitedReadCloser) Read(p []byte) (int, error) { return l.r.Read(p) }
func (l *limitedReadCloser) Close() error               { return l.c.Close() }

// NewWriter bridges connector.Writer's incremental Write() calls onto
// jlaffaye/ftp's whole-io.Reader-consuming Stor/StorFrom via an io.Pipe —
// see the package doc comment. Session.mu is acquired here and released in
// Commit/Abort, spanning the Writer's whole lifetime.
func (s *Session) NewWriter(_ context.Context, key string, off, total int64, _ connector.Object) (connector.Writer, error) {
	dst := s.fullPath(key)
	s.mu.Lock()
	// MkdirAll semantics, and the error must not be dropped. The engine never
	// plans a PlanItem for a directory entry — parent directories exist only
	// because the destination connector creates them when the first file
	// under them is written (see internal/engine/plan.go's diff doc comment,
	// and connectors/local's NewWriter). FTP's MKD creates exactly one
	// directory per call (RFC 959 has no MkdirAll), so an item like
	// a/b/c.txt with nothing directly under a/ used to fail its MKD, get
	// that error discarded, fail its STOR, and only surface much later out
	// of Commit as an unexplained `ftp: STOR ...`.
	if err := s.mkdirAll(path.Dir(dst)); err != nil {
		s.mu.Unlock()
		return nil, fmt.Errorf("ftp: mkdir for %s: %w", key, err)
	}
	tmp := dst + partialSuffix

	pr, pw := io.Pipe()
	done := make(chan error, 1)
	go func() {
		var err error
		if off > 0 {
			err = s.conn.StorFrom(tmp, pr, uint64(off))
		} else {
			err = s.conn.Stor(tmp, pr)
		}
		pr.CloseWithError(err) // unblocks any further Write into pw with a sensible error if Stor failed early.
		done <- err
	}()

	return &Writer{session: s, pw: pw, done: done, tmp: tmp, dst: dst}, nil
}

func (s *Session) Mkdir(_ context.Context, key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.mkdirAll(s.fullPath(key))
}

// mkdirAll creates dir and every missing ancestor of it, shallowest first.
// FTP's MKD creates exactly ONE directory per call (RFC 959), so this is the
// only way to get the MkdirAll semantics connectors/local (os.MkdirAll),
// connectors/sftp, connectors/smb and connectors/webdav all have natively.
// Callers must already hold s.mu — like findEntry, this never locks itself
// (it calls findEntry, which would deadlock against a self-locking version).
func (s *Session) mkdirAll(dir string) error {
	for _, d := range ancestorDirs(dir) {
		if err := s.mkdirOne(d); err != nil {
			return err
		}
	}
	return nil
}

// mkdirOne issues one MKD and then decides what its failure meant — by
// asking the server whether dir is a directory NOW, never by reading the
// response code. FTP response codes cannot distinguish the benign case:
// vsftpd (docker-compose.yml's ftp service) answers MKD with an identical
// `550 Create directory operation failed.` BOTH for a directory that
// already exists and for one whose parent is missing — verified against the
// dev container, not assumed — and ProFTPD's `550 <dir>: File exists` is the
// same code. The old code went wrong in both directions at once: 550 is
// StatusFileUnavailable, so the already-exists case (the one its own comment
// said it tolerated) propagated as an error, while a broken control
// connection — an EOF or i/o timeout, which is not a *textproto.Error at all
// — returned nil having created nothing.
func (s *Session) mkdirOne(dir string) error {
	err := s.conn.MakeDir(dir)
	if err == nil {
		return nil
	}
	if s.isDir(dir) {
		// Already there: either pre-existing, or another worker won the race.
		return nil
	}
	return err
}

// isDir reports whether dir exists as a directory. Callers must already hold
// s.mu (see findEntry).
func (s *Session) isDir(dir string) bool {
	e, err := s.findEntry(dir)
	return err == nil && e.Type == goftp.EntryTypeFolder
}

// ancestorDirs returns dir plus each of its ancestors below the session's
// login root, shallowest first: "/a/b/c" -> ["/a", "/a/b", "/a/b/c"]. The
// root itself ("/", "." or "") yields nothing — it always exists.
func ancestorDirs(dir string) []string {
	dir = path.Clean(dir)
	if dir == "" || dir == "." || dir == "/" {
		return nil
	}
	parts := strings.Split(strings.TrimPrefix(dir, "/"), "/")
	out := make([]string, 0, len(parts))
	cur := ""
	for _, p := range parts {
		if p == "" {
			continue
		}
		cur += "/" + p
		out = append(out, cur)
	}
	return out
}

// Writer is the ftp Writer implementation — see NewWriter's doc comment for
// the io.Pipe bridge this relies on. No WriteAt: FTP has no positional
// concurrent-write concept (see the package doc comment).
type Writer struct {
	session  *Session
	pw       *io.PipeWriter
	done     chan error
	tmp, dst string
}

func (w *Writer) Write(p []byte) (int, error) { return w.pw.Write(p) }

func (w *Writer) Commit(_ context.Context) (connector.Object, error) {
	defer w.session.mu.Unlock()
	if err := w.pw.Close(); err != nil {
		return connector.Object{}, fmt.Errorf("ftp: close pipe to Stor: %w", err)
	}
	if err := <-w.done; err != nil {
		return connector.Object{}, fmt.Errorf("ftp: STOR %s: %w", w.tmp, err)
	}
	if err := w.session.conn.Rename(w.tmp, w.dst); err != nil {
		return connector.Object{}, fmt.Errorf("ftp: rename %s -> %s: %w", w.tmp, w.dst, err)
	}
	entry, err := w.session.findEntry(w.dst)
	if err != nil {
		return connector.Object{}, err
	}
	return objectFromEntry(path.Base(w.dst), entry), nil
}

func (w *Writer) Abort(_ context.Context) error {
	defer w.session.mu.Unlock()
	w.pw.CloseWithError(fmt.Errorf("ftp: transfer aborted"))
	<-w.done // drain: the Stor goroutine always sends before returning.
	err := w.session.conn.Delete(w.tmp)
	if err != nil && isNotExist(err) {
		return nil
	}
	return err
}

// --- optional interfaces -------------------------------------------------

func (s *Session) Delete(_ context.Context, key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	err := s.conn.Delete(s.fullPath(key))
	if err != nil && isNotExist(err) {
		return fmt.Errorf("%w: %s", connector.ErrNotFound, key)
	}
	return err
}

// StatPartial and NewPartialReader implement connector.PartialReader,
// reading the same `.movexa-partial` staging file NewWriter writes to —
// made possible by RetrFrom's native offset support (the FTP REST command).
// See connectors/local's identical mechanism and
// docs/adr/0002-dest-as-source-of-truth-resume.md.
func (s *Session) StatPartial(_ context.Context, key string) (connector.Object, error) {
	s.mu.Lock()
	entry, err := s.findEntry(s.fullPath(key) + partialSuffix)
	s.mu.Unlock()
	if err != nil {
		if errors.Is(err, connector.ErrNotFound) {
			return connector.Object{}, fmt.Errorf("%w: no partial for %s", connector.ErrNotFound, key)
		}
		return connector.Object{}, err
	}
	return objectFromEntry(key, entry), nil
}

func (s *Session) NewPartialReader(_ context.Context, key string, off, length int64) (io.ReadCloser, error) {
	s.mu.Lock()
	var resp *goftp.Response
	var err error
	p := s.fullPath(key) + partialSuffix
	if off > 0 {
		resp, err = s.conn.RetrFrom(p, uint64(off))
	} else {
		resp, err = s.conn.Retr(p)
	}
	if err != nil {
		s.mu.Unlock()
		if isNotExist(err) {
			return nil, fmt.Errorf("%w: no partial for %s", connector.ErrNotFound, key)
		}
		return nil, err
	}
	lr := &lockedReader{r: resp, mu: &s.mu}
	if length <= 0 {
		return lr, nil
	}
	return &limitedReadCloser{r: io.LimitReader(resp, length), c: lr}, nil
}

func objectFromEntry(key string, e *goftp.Entry) connector.Object {
	kind := connector.KindFile
	switch e.Type {
	case goftp.EntryTypeFolder:
		kind = connector.KindDir
	case goftp.EntryTypeLink:
		kind = connector.KindSymlink
	}
	return connector.Object{
		Key:     key,
		Kind:    kind,
		Size:    int64(e.Size),
		ModTime: e.Time,
		UID:     -1,
		GID:     -1,
	}
}

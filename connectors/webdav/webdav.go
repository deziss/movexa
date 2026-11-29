// Package webdav implements the webdav:// and webdavs:// connectors, via
// github.com/studio-b12/gowebdav (BSD-licensed, pure Go — no cgo). See
// docs/CONNECTOR_GUIDE.md for the general connector-writing pattern this
// follows.
//
// # Endpoint URI
//
// webdav://host[:port]/path or webdavs://host[:port]/path (the "s" variant
// selects https instead of http — see Connector.secure) — Host/Path come
// straight from pkg/connector/endpoint.go's generic ParseURI branch (same
// shape as s3://). Recognized Params (each falls back to an env var,
// matching the MOVEXA_S3_*/MOVEXA_SMB_* convention already established):
//
//	user      - Basic auth username.              Falls back to $MOVEXA_WEBDAV_USER.
//	password  - TEST/DEV-ONLY escape hatch, see Credentials below.
//
// # Credentials
//
// Same three-tier resolution connectors/s3 and connectors/smb use:
// Params["password"] (test/dev) -> ep.Secret via "env:VARNAME" ->
// $MOVEXA_WEBDAV_PASSWORD.
//
// # Whole-item only: no positional writes, no partial-reader resume
//
// Standard WebDAV's PUT method has no partial-content/append concept the
// way SFTP's WriteAt or a POSIX file's positional write does — a PUT
// replaces the whole resource in one request. Capabilities.RandomWrite is
// therefore false: the engine falls back to sequential Write calls for a
// chunked item, and this connector buffers them into a local scratch temp
// file (via NewWriter) that gets uploaded as one PUT on Commit. There is
// consequently no connector.PartialReader either — like
// transports/croc and transports/rsync, a crash mid-transfer means
// internal/engine/resume.go restarts the whole item from scratch rather
// than reconciling a partial upload, since WebDAV gives nothing server-side
// to reconcile against (the in-progress bytes only ever existed in this
// process's local scratch file, never on the WebDAV server itself, since
// PUT is all-or-nothing).
package webdav

import (
	"context"
	"fmt"
	"io"
	"iter"
	"os"
	"path"
	"strings"
	"time"

	"github.com/studio-b12/gowebdav"

	"github.com/deziss/movexa/internal/secret"
	"github.com/deziss/movexa/pkg/connector"
)

const secretRefEnvPrefix = secret.SchemeEnv

const (
	envUser     = "MOVEXA_WEBDAV_USER"
	envPassword = "MOVEXA_WEBDAV_PASSWORD"
	dialTimeout = 15 * time.Second
)

// Connector is the webdav:// (secure=false) / webdavs:// (secure=true)
// connector.
type Connector struct{ secure bool }

func NewHTTP() *Connector  { return &Connector{secure: false} }
func NewHTTPS() *Connector { return &Connector{secure: true} }

func (c *Connector) Scheme() connector.Scheme {
	if c.secure {
		return "webdavs"
	}
	return "webdav"
}

func (c *Connector) Capabilities() connector.Caps {
	return connector.Caps{
		RandomRead: true, // gowebdav.ReadStreamRange -> HTTP Range GET.
		// RandomWrite/PreservePerms/ServerCopy: see the package doc comment
		// on why WebDAV's PUT has no positional-write concept; ServerCopy
		// is still true because gowebdav.Copy uses the WebDAV COPY method
		// (a real server-side copy, implemented via connector.Copier below)
		// — a different capability from random positional writes.
		ServerCopy: true,
		Location:   connector.LocalityLAN,
	}
}

func init() {
	connector.Register(NewHTTP())
	connector.Register(NewHTTPS())
}

func (c *Connector) Open(ctx context.Context, ep connector.Endpoint) (connector.Session, error) {
	if ep.Host == "" {
		return nil, fmt.Errorf("webdav: endpoint has no host: %s", ep)
	}
	scheme := "http"
	if c.secure {
		scheme = "https"
	}
	baseURL := fmt.Sprintf("%s://%s", scheme, ep.Host)

	user := firstNonEmpty(ep.Params["user"], os.Getenv(envUser))
	password, err := resolvePassword(ep)
	if err != nil {
		return nil, err
	}

	client := gowebdav.NewClient(baseURL, user, password)
	client.SetTimeout(dialTimeout)
	if err := client.Connect(); err != nil {
		return nil, fmt.Errorf("webdav: connect to %s: %w", baseURL, err)
	}

	root := "/" + strings.TrimPrefix(ep.Path, "/")
	return &Session{client: client, root: path.Clean(root)}, nil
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
	return "", nil // Basic auth against an anonymous-write WebDAV share is legitimate; don't force a password.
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

// Session is a live webdav(s):// session rooted at one remote path.
type Session struct {
	client *gowebdav.Client
	root   string
}

func (s *Session) Close() error { return nil }

func (s *Session) fullPath(key string) string {
	if key == "" {
		return s.root
	}
	return path.Join(s.root, key)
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
		// A destination root that doesn't exist yet is an EMPTY destination,
		// not an error — same convention connectors/s3, connectors/sftp,
		// and connectors/smb all established for a brand-new target.
		if _, err := s.client.Stat(start); gowebdav.IsErrNotFound(err) {
			return
		}
		s.walk(ctx, start, opts.Recursive, yield)
	}
}

// walk lists one directory at a time — gowebdav's ReadDir, like go-smb2's,
// returns a full slice per PROPFIND rather than a lazy/paginated stream, so
// laziness is preserved across the OVERALL tree (yield between directories)
// rather than within one directory's listing. See connectors/smb's
// identical structure/rationale.
func (s *Session) walk(ctx context.Context, dir string, recursive bool, yield func(connector.Object, error) bool) bool {
	if err := ctx.Err(); err != nil {
		return yield(connector.Object{}, err)
	}
	entries, err := s.client.ReadDir(dir)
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
			if !s.walk(ctx, p, recursive, yield) {
				return false
			}
		}
	}
	return true
}

func (s *Session) Stat(_ context.Context, key string) (connector.Object, error) {
	info, err := s.client.Stat(s.fullPath(key))
	if err != nil {
		if gowebdav.IsErrNotFound(err) {
			return connector.Object{}, fmt.Errorf("%w: %s", connector.ErrNotFound, key)
		}
		return connector.Object{}, err
	}
	return objectFromInfo(key, info), nil
}

func (s *Session) NewReader(_ context.Context, key string, off, length int64) (io.ReadCloser, error) {
	if off <= 0 && length <= 0 {
		r, err := s.client.ReadStream(s.fullPath(key))
		if err != nil {
			if gowebdav.IsErrNotFound(err) {
				return nil, fmt.Errorf("%w: %s", connector.ErrNotFound, key)
			}
			return nil, err
		}
		return r, nil
	}
	r, err := s.client.ReadStreamRange(s.fullPath(key), off, length)
	if err != nil {
		if gowebdav.IsErrNotFound(err) {
			return nil, fmt.Errorf("%w: %s", connector.ErrNotFound, key)
		}
		return nil, err
	}
	return r, nil
}

// NewWriter buffers into a local scratch temp file — see the package doc
// comment's "Whole-item only" section for why: WebDAV PUT has no positional
// write, so chunk workers writing sequentially still need somewhere to
// accumulate bytes before the single PUT Commit issues.
// The caller's `total` is deliberately ignored: it is the size the PLANNER
// expected, and Commit must declare the size the PUT body actually has (see
// Commit). Nothing else here needs a size up front — unlike connectors/local
// and its siblings, this connector's staging file is a local scratch file
// that grows as it is written, never a pre-sized destination file.
func (s *Session) NewWriter(_ context.Context, key string, _, _ int64, _ connector.Object) (connector.Writer, error) {
	tmp, err := os.CreateTemp("", "movexa-webdav-*")
	if err != nil {
		return nil, fmt.Errorf("webdav: create local scratch file for %s: %w", key, err)
	}
	return &Writer{client: s.client, tmp: tmp, dst: s.fullPath(key)}, nil
}

func (s *Session) Mkdir(_ context.Context, key string) error {
	return s.client.MkdirAll(s.fullPath(key), 0o755)
}

// Writer stages into a local temp file, then issues one PUT (via
// WriteStreamWithLength) on Commit. pos counts the bytes actually staged and
// is the only size Commit may declare — see Commit.
type Writer struct {
	client *gowebdav.Client
	tmp    *os.File
	dst    string
	pos    int64
}

func (w *Writer) Write(p []byte) (int, error) {
	n, err := w.tmp.Write(p)
	w.pos += int64(n)
	return n, err
}

func (w *Writer) Commit(ctx context.Context) (connector.Object, error) {
	if _, err := w.tmp.Seek(0, io.SeekStart); err != nil {
		return connector.Object{}, fmt.Errorf("webdav: rewind scratch file: %w", err)
	}
	if dir := path.Dir(w.dst); dir != "." && dir != "/" {
		if err := w.client.MkdirAll(dir, 0o755); err != nil {
			return connector.Object{}, fmt.Errorf("webdav: mkdir for %s: %w", w.dst, err)
		}
	}
	// Declare the bytes actually staged, never the caller's expected total.
	// gowebdav passes this straight through as http.Request.ContentLength,
	// and net/http refuses to send a request whose declared length disagrees
	// with the body it reads ("http: ContentLength=%d with Body length %d"),
	// so declaring a stale planner-side total fails the item outright even
	// though the correct bytes are sitting right here in the scratch file.
	// The two ways they disagree in practice: a source connector whose
	// reported Size isn't a byte count, and a source file that grew or shrank
	// between plan-time Stat and the transfer.
	if err := w.client.WriteStreamWithLength(w.dst, w.tmp, w.pos, 0o644); err != nil {
		w.cleanup()
		return connector.Object{}, fmt.Errorf("webdav: PUT %s: %w", w.dst, err)
	}
	w.cleanup()

	info, err := w.client.Stat(w.dst)
	if err != nil {
		return connector.Object{}, err
	}
	return objectFromInfo(path.Base(w.dst), info), nil
}

func (w *Writer) Abort(_ context.Context) error {
	w.cleanup()
	return nil
}

func (w *Writer) cleanup() {
	w.tmp.Close()
	os.Remove(w.tmp.Name())
}

// --- optional interfaces -------------------------------------------------

func (s *Session) Delete(_ context.Context, key string) error {
	err := s.client.Remove(s.fullPath(key))
	if err != nil && gowebdav.IsErrNotFound(err) {
		return fmt.Errorf("%w: %s", connector.ErrNotFound, key)
	}
	return err
}

// CanCopyFrom/CopyFrom implement connector.Copier via WebDAV's native COPY
// method — a real server-side copy, bytes never traverse Movexa — for a
// same-connector-instance-type session (mirrors connectors/local's
// same-filesystem check: this doesn't attempt to verify src and dst are the
// SAME webdav server, only that both are webdav sessions this client type
// knows how to ask; a genuinely cross-server COPY request just fails at the
// server and surfaces as a normal transfer error).
func (s *Session) CanCopyFrom(src connector.Session) bool {
	_, ok := src.(*Session)
	return ok
}

func (s *Session) CopyFrom(_ context.Context, src connector.Session, srcKey, dstKey string, _ connector.Object) (connector.Object, error) {
	srcSess, ok := src.(*Session)
	if !ok {
		return connector.Object{}, fmt.Errorf("%w: CopyFrom source is not a webdav session", connector.ErrNotSupported)
	}
	if dir := path.Dir(s.fullPath(dstKey)); dir != "." && dir != "/" {
		if err := s.client.MkdirAll(dir, 0o755); err != nil {
			return connector.Object{}, err
		}
	}
	if err := srcSess.client.Copy(srcSess.fullPath(srcKey), s.fullPath(dstKey), true); err != nil {
		return connector.Object{}, fmt.Errorf("webdav: COPY %s -> %s: %w", srcKey, dstKey, err)
	}
	return s.Stat(context.Background(), dstKey)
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
		UID:     -1,
		GID:     -1,
	}
}

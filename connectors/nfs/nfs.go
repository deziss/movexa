// Package nfs implements the nfs:// connector: an NFSv3 export, via
// github.com/willscott/go-nfs-client (BSD-2-licensed, pure Go — no cgo).
//
// # Library choice: a real viability check, not the obvious first pick
//
// The obvious candidate, github.com/vmware/go-nfs-client, has had no tagged
// release since a single 2019 commit and — critically — its Target type
// exposes no Rename method at all, meaning no atomic commit is possible
// through it: Writer.Commit's contract (staging file, then one atomic
// publish) is a hard requirement everywhere else in this codebase, and
// writing directly to a destination's final path with no atomic rename
// would leave a torn/partial file visible there on any crash — exactly the
// "silently-corrupt" outcome AGENTS.md rules out. github.com/willscott/
// go-nfs-client is an actively maintained fork of the same original code
// (commits as recent as 2025) that adds exactly what was missing —
// Target.Rename, Target.Setattr/SetAttr, Target.Symlink — making a
// correct, atomic-commit connector possible at all. This connector would
// not exist without that fork; see docs/DEFERRED.md if it's ever archived
// and a replacement is needed.
//
// # Endpoint URI
//
// nfs://host[:port]/path — Host/Path come from pkg/connector/endpoint.go's
// generic ParseURI branch. Path is relative to whatever export this session
// mounts (see Params["export"] below) — NFS exports are arbitrary
// server-side paths, not a fixed single path segment the way an SMB share
// name is, so the export to mount is named explicitly rather than inferred
// from the URI's first path segment.
//
// Recognized Params (each falls back to an env var):
//
//	export   - the server-side export path to mount, e.g. "/data".        Falls back to $MOVEXA_NFS_EXPORT. Defaults to "/".
//	uid, gid - numeric AUTH_UNIX (AUTH_SYS) identity NFSv3 authenticates with — NFSv3's
//	           access control is server-enforced via this identity, not a username/password.
//	           Fall back to $MOVEXA_NFS_UID / $MOVEXA_NFS_GID. Default to 0 (root),
//	           matching a permissive dev/test export (no_root_squash); a real deployment
//	           should set these to a real, intentional uid/gid.
//
// # RandomRead yes, RandomWrite no
//
// *nfs.File exposes ReadAt (NFS reads are inherently offset-addressed, no
// shared cursor state at the protocol level — safe for concurrent chunk
// workers), but only a plain sequential Write, no WriteAt. Capabilities
// reflects this asymmetrically: RandomRead true, RandomWrite false — a
// chunked transfer FROM this connector (as source) can still be read in
// parallel by a RandomWrite-capable destination; a chunked transfer TO this
// connector always goes through internal/engine's sequential chunked path
// (transports/stream's transferChunkedSequential), which is exactly what
// one Writer instance receiving ordered Write calls needs.
//
// # Bypassing go-nfs-client's Mount() for the data connection
//
// go-nfs-client's own Mount() convenience method, after the MOUNT-protocol
// handshake, opens the NFS (program 100003) data connection via ANOTHER
// portmapper lookup. That fails outright against a real, not-uncommon
// server configuration: many nfsd deployments don't register program
// 100003 with rpcbind at all (some hardening guides disable rpcbind
// registration entirely), relying on every client already knowing NFSv3's
// conventional fixed port 2049. Open here reimplements the MOUNT call
// directly (mountExport) to get the export's file handle on its own, then
// dials port 2049 directly first (dialTarget), falling back to
// go-nfs-client's portmapper-based path only for a server on a genuinely
// non-standard port.
//
// # Testing status — read before assuming this is proven against a live server
//
// This connector was verified up through a real MOUNT-protocol round trip
// against a real Linux nfsd (DialMount, the hand-rolled mountExport call,
// and a direct dial to port 2049 all succeeded, returning a real file
// handle and a live data connection) before hitting a dead end specific to
// that one test host: its nfsd was configured for NFSv4 only
// (no `vers3=y` in /etc/nfs.conf's [nfsd] section, a common modern-distro
// default), so the actual NFSv3 FSInfo/Read/Write calls this package
// depends on returned PROG_MISMATCH — a server-configuration fact, not a
// bug surfaced in this code, and not something fixable from the client
// side. Getting a real NFSv3-enabled test server running hit three
// additional layers of that same specific host's unrelated pre-existing
// configuration (a broken systemd override with a stale mount dependency,
// a since-removed QNAP NFS mount in /etc/fstab, and finally the NFSv3-
// disabled nfsd itself) — enough real system changes for one connector's
// test setup that the decision was made to stop there rather than keep
// escalating. connectors/nfs/nfs_test.go uses the same real-server,
// skip-if-unreachable convention every other Phase 2 connector's tests use.
//
// That dead end has since been cleared: the whole suite has now run green
// against a real Linux nfsd with NFSv3 enabled (rpcinfo reporting
// `100003 3 tcp 2049`) over an `rw,no_root_squash` export, and it found
// three real bugs that only a live server could show — an unsized staging
// file (stale-tail corruption on a shorter retry), a single Mkdir where the
// engine requires MkdirAll, and ownership/ReadMeta silently lost because
// this library's Lookup returns the *Fattr itself as the os.FileInfo while
// *Fattr.Sys() returns nil (see fattrOf). The tests still skip cleanly
// where no NFSv3 server is reachable, which is the case in CI — see
// docs/DEFERRED.md.
package nfs

import (
	"context"
	"errors"
	"fmt"
	"io"
	"iter"
	"net"
	"os"
	"path"
	"strconv"
	"strings"
	"time"

	nfsclient "github.com/willscott/go-nfs-client/nfs"
	"github.com/willscott/go-nfs-client/nfs/rpc"
	"github.com/willscott/go-nfs-client/nfs/xdr"

	"github.com/deziss/movexa/pkg/connector"
)

const partialSuffix = ".movexa-partial"

const (
	envExport = "MOVEXA_NFS_EXPORT"
	envUID    = "MOVEXA_NFS_UID"
	envGID    = "MOVEXA_NFS_GID"
	// entryCacheTimeout configures go-nfs-client's client-side directory-
	// entry cache TTL — 0 disables it, always asking the server fresh
	// (matches every other Phase 2 connector: no client-side listing cache).
	entryCacheTimeout = 0 * time.Second
)

// Connector is the nfs:// connector.
type Connector struct{}

func New() *Connector { return &Connector{} }

func (c *Connector) Scheme() connector.Scheme { return "nfs" }

func (c *Connector) Capabilities() connector.Caps {
	return connector.Caps{
		RandomRead:    true, // see the package doc comment's "RandomRead yes, RandomWrite no" section.
		RandomWrite:   false,
		PreservePerms: true, // Target.Setattr / Fattr.FileMode/UID/GID are real POSIX-shaped attributes.
		Location:      connector.LocalityLAN,
	}
}

func init() { connector.Register(New()) }

func (c *Connector) Open(ctx context.Context, ep connector.Endpoint) (connector.Session, error) {
	if ep.Host == "" {
		return nil, fmt.Errorf("nfs: endpoint has no host: %s", ep)
	}
	export := firstNonEmpty(ep.Params["export"], os.Getenv(envExport), "/")

	uid, err := parseUintParam(ep.Params["uid"], os.Getenv(envUID), "0")
	if err != nil {
		return nil, fmt.Errorf("nfs: parse uid: %w", err)
	}
	gid, err := parseUintParam(ep.Params["gid"], os.Getenv(envGID), "0")
	if err != nil {
		return nil, fmt.Errorf("nfs: parse gid: %w", err)
	}

	hostname, _ := os.Hostname()
	if hostname == "" {
		hostname = "movexa"
	}
	auth := rpc.NewAuthUnix(hostname, uid, gid).Auth()

	// entryTimeout (DialMount's second arg) configures this library's
	// client-side directory-entry cache TTL, not a network dial timeout —
	// 0 disables that cache, always asking the server fresh (matches every
	// other Phase 2 connector here: no client-side listing cache).
	// go-nfs-client's DialMount/Mount are blocking calls with no context
	// support, so ctx cancellation isn't honored during the mount handshake
	// itself — a real (if narrow) limitation of this dependency, not
	// something this connector can currently fix without vendoring changes.
	mnt, err := nfsclient.DialMount(ep.Host, entryCacheTimeout)
	if err != nil {
		return nil, fmt.Errorf("nfs: dial mount service on %s: %w", ep.Host, err)
	}

	fh, err := mountExport(mnt, export, auth)
	if err != nil {
		mnt.Unmount()
		return nil, fmt.Errorf("nfs: mount export %q on %s: %w", export, ep.Host, err)
	}

	// go-nfs-client's own Mount() would now open the NFS (program 100003)
	// data connection via ANOTHER portmapper lookup — which fails outright
	// against a real, common server configuration: many nfsd deployments
	// don't bother registering program 100003 with rpcbind at all, relying
	// on every client already knowing NFSv3's conventional fixed port 2049
	// instead (some hardening guides disable rpcbind registration for this
	// exact reason). Dial that fixed port directly first; only fall back to
	// go-nfs-client's own portmapper-based NewTarget for a server that
	// genuinely needs it (an unusual, non-2049 NFS port).
	target, err := dialTarget(ep.Host, auth, fh, export, entryCacheTimeout)
	if err != nil {
		mnt.Unmount()
		return nil, fmt.Errorf("nfs: open data connection to %s for export %q: %w", ep.Host, export, err)
	}

	root := "/" + strings.TrimPrefix(ep.Path, "/")
	return &Session{mount: mnt, target: target, root: path.Clean(root)}, nil
}

// mountExport issues the MNT protocol call (MOUNTPROC3_MNT) directly against
// mnt's already-open connection, returning the export root's file handle —
// the exact wire exchange nfsclient.Mount performs internally, reimplemented
// here because Mount() couples this call to its own (broken, for many real
// servers — see dialTarget) NFS-data-connection setup with no way to get
// just the file handle on its own.
func mountExport(mnt *nfsclient.Mount, export string, auth rpc.Auth) ([]byte, error) {
	type mountCall struct {
		rpc.Header
		Dirpath string
	}
	res, err := mnt.Call(&mountCall{
		rpc.Header{
			Rpcvers: 2,
			Prog:    nfsclient.MountProg,
			Vers:    nfsclient.MountVers,
			Proc:    nfsclient.MountProc3MNT,
			Cred:    auth,
			Verf:    rpc.AuthNull,
		},
		export,
	})
	if err != nil {
		return nil, err
	}
	status, err := xdr.ReadUint32(res)
	if err != nil {
		return nil, err
	}
	if status != nfsclient.MNT3Ok {
		return nil, fmt.Errorf("MOUNTPROC3_MNT failed with status %d", status)
	}
	fh, err := xdr.ReadOpaque(res)
	if err != nil {
		return nil, err
	}
	_, _ = xdr.ReadUint32List(res) // auth flavors list — unused, same as nfsclient.Mount.Mount.
	return fh, nil
}

// nfsDataPort is NFSv3's conventional fixed TCP port — see dialTarget.
const nfsDataPort = 2049

// dialTarget opens the NFS (program 100003) data connection and wraps it as
// a *nfsclient.Target, preferring a direct dial to the fixed port 2049 over
// go-nfs-client's own portmapper-based lookup (nfsclient.NewTarget), which
// this connector has confirmed fails against real servers that don't
// register program 100003 with rpcbind — see this function's callers' doc
// comments. Falls back to the portmapper path for a server using a
// genuinely non-standard NFS port.
func dialTarget(host string, auth rpc.Auth, fh []byte, dirpath string, entryTimeout time.Duration) (*nfsclient.Target, error) {
	addr := host
	if _, _, err := net.SplitHostPort(host); err != nil {
		addr = net.JoinHostPort(host, strconv.Itoa(nfsDataPort))
	}
	if client, err := rpc.DialTCP("tcp", addr, false); err == nil {
		if target, terr := nfsclient.NewTargetWithClient(client, auth, fh, dirpath, entryTimeout); terr == nil {
			return target, nil
		}
		client.Close()
	}
	return nfsclient.NewTarget(host, auth, fh, dirpath, entryTimeout)
}

func parseUintParam(vals ...string) (uint32, error) {
	for _, v := range vals[:len(vals)-1] {
		if v != "" {
			n, err := strconv.ParseUint(v, 10, 32)
			if err != nil {
				return 0, err
			}
			return uint32(n), nil
		}
	}
	def, _ := strconv.ParseUint(vals[len(vals)-1], 10, 32)
	return uint32(def), nil
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if v != "" {
			return v
		}
	}
	return ""
}

// Session is a live nfs:// session mounted on one export, rooted at one
// directory within it.
type Session struct {
	mount  *nfsclient.Mount
	target *nfsclient.Target
	root   string
}

func (s *Session) Close() error {
	return s.mount.Unmount()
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

// isNotExist recognizes both shapes go-nfs-client actually returns for a
// missing path: os.ErrNotExist directly (nfsclient.NFS3Error's translation
// for NFS3ERR_NOENT — confirmed by reading target.go rather than assumed;
// this is the standard library sentinel, not a string to pattern-match) and
// IsNotDirError for a path that tries to descend through a non-directory
// component.
func isNotExist(err error) bool {
	return errors.Is(err, os.ErrNotExist) || nfsclient.IsNotDirError(err)
}

func (s *Session) Discover(ctx context.Context, opts connector.DiscoverOpts) iter.Seq2[connector.Object, error] {
	return func(yield func(connector.Object, error) bool) {
		start := s.root
		if opts.Prefix != "" {
			start = s.fullPath(opts.Prefix)
		}
		s.walk(ctx, start, opts.Recursive, yield)
	}
}

// walk lists one directory at a time via READDIRPLUS (this library, like
// every other Phase 2 client here, returns a full slice per call rather
// than a lazy/paginated stream), recursing only when opts requests it.
func (s *Session) walk(ctx context.Context, dir string, recursive bool, yield func(connector.Object, error) bool) bool {
	if err := ctx.Err(); err != nil {
		return yield(connector.Object{}, err)
	}
	entries, err := s.target.ReadDirPlus(dir)
	if err != nil {
		if isNotExist(err) {
			// A destination root that doesn't exist yet is an EMPTY
			// destination, not an error — same convention every other
			// Phase 2 connector established for a brand-new target.
			return true
		}
		return yield(connector.Object{}, err)
	}
	for _, e := range entries {
		if e.FileName == "." || e.FileName == ".." {
			continue
		}
		p := path.Join(dir, e.FileName)
		key := s.relKey(p)
		if !yield(objectFromEntry(key, e), nil) {
			return false
		}
		if e.IsDir() && recursive {
			if !s.walk(ctx, p, recursive, yield) {
				return false
			}
		}
	}
	return true
}

func (s *Session) Stat(_ context.Context, key string) (connector.Object, error) {
	fi, _, err := s.target.Lookup(s.fullPath(key))
	if err != nil {
		if isNotExist(err) {
			return connector.Object{}, fmt.Errorf("%w: %s", connector.ErrNotFound, key)
		}
		return connector.Object{}, err
	}
	return objectFromInfo(key, fi), nil
}

func (s *Session) NewReader(_ context.Context, key string, off, length int64) (io.ReadCloser, error) {
	f, err := s.target.Open(s.fullPath(key))
	if err != nil {
		if isNotExist(err) {
			return nil, fmt.Errorf("%w: %s", connector.ErrNotFound, key)
		}
		return nil, err
	}
	if off > 0 {
		if _, err := f.Seek(off, io.SeekStart); err != nil {
			f.Close()
			return nil, fmt.Errorf("nfs: seek %s to %d: %w", key, off, err)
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

// NewWriter opens (or creates) the staging file directly — *nfs.File
// implements io.Writer natively, so unlike connectors/ftp there's no
// pipe/goroutine bridge needed here. No O_TRUNC-equivalent: OpenFile writes
// to an existing file in place rather than recreating it, which is exactly
// the "don't destroy bytes a resumed attempt is trying to preserve"
// property every other connector's staging file relies on — paired, as it
// must be, with the explicit resize below.
func (s *Session) NewWriter(_ context.Context, key string, off, total int64, _ connector.Object) (connector.Writer, error) {
	dst := s.fullPath(key)
	// MkdirAll semantics, not one Mkdir: the engine never plans a PlanItem
	// for a directory entry — parent directories exist only because the
	// destination connector creates them when the first file under them is
	// written (see internal/engine/plan.go's diff doc comment, and
	// connectors/local's NewWriter). A single MKDIR3 cannot create
	// <root>/a/b when <root>/a is missing (the server answers NFS3ERR_NOENT
	// for the parent lookup, which is not "already exists"), so an item like
	// a/b/c.txt with nothing directly under a/ would fail outright.
	if err := s.mkdirAll(path.Dir(dst)); err != nil {
		return nil, fmt.Errorf("nfs: mkdir for %s: %w", key, err)
	}
	tmp := dst + partialSuffix
	f, err := s.target.OpenFile(tmp, 0o644)
	if err != nil {
		return nil, fmt.Errorf("nfs: open staging file for %s: %w", key, err)
	}
	if total > 0 {
		// The other half of the "no O_TRUNC" staging pattern, which every
		// sibling pairs with an explicit resize (connectors/local's
		// f.Truncate(total), connectors/sftp's, connectors/smb's). Without
		// it a staging file left behind by a killed worker keeps its OLD,
		// LONGER length: a retry that writes fewer bytes at offset 0 then
		// commits a file whose tail is still the previous version's bytes,
		// and Commit's own Lookup happily reports that stale length as the
		// object size. Idempotent on resume, exactly like local's Truncate:
		// re-resizing to the same total changes nothing.
		if err := s.resize(tmp, total); err != nil {
			f.Close()
			return nil, fmt.Errorf("nfs: preallocate %s to %d bytes: %w", key, total, err)
		}
	}
	if off > 0 {
		if _, err := f.Seek(off, io.SeekStart); err != nil {
			f.Close()
			return nil, fmt.Errorf("nfs: seek staging file for %s to %d: %w", key, off, err)
		}
	}
	return &Writer{target: s.target, f: f, tmp: tmp, dst: dst}, nil
}

// isAlreadyExists recognizes os.ErrExist — nfsclient.NFS3Error's translation
// for NFS3ERR_EXIST (confirmed by reading error.go), the standard library
// sentinel, not a string to pattern-match.
func isAlreadyExists(err error) bool {
	return errors.Is(err, os.ErrExist)
}

func (s *Session) Mkdir(_ context.Context, key string) error {
	return s.mkdirAll(s.fullPath(key))
}

// mkdirAll creates dir and every missing ancestor of it, shallowest first —
// go-nfs-client's Target has no MkdirAll, and NFSv3's MKDIR3 (like mkdir(2))
// creates exactly ONE directory per call: it looks up dir's parent and fails
// with NFS3ERR_NOENT if that parent doesn't exist yet. connectors/smb
// (share.MkdirAll), connectors/sftp (client.MkdirAll), connectors/webdav
// (client.MkdirAll) and connectors/local (os.MkdirAll) all provide these
// semantics natively; this reimplements them over the one primitive this
// library exposes. An existing component answers NFS3ERR_EXIST, which is not
// an error here (concurrent chunk workers for different keys under one new
// directory race to create it, and both must succeed).
func (s *Session) mkdirAll(dir string) error {
	for _, d := range ancestorDirs(dir) {
		if _, err := s.target.Mkdir(d, 0o755); err != nil && !isAlreadyExists(err) {
			return err
		}
	}
	return nil
}

// ancestorDirs returns dir plus each of its ancestors below the export root,
// shallowest first: "/a/b/c" -> ["/a", "/a/b", "/a/b/c"]. The export root
// itself ("/", "." or "") yields nothing — it is the mount point, which
// always exists.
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

// resize sets p's length via NFSv3 SETATTR's size attribute — the wire
// equivalent of truncate(2), and the only resize primitive this library
// offers (*nfs.File has no Truncate, unlike *os.File, *sftp.File and
// *smb2.File).
func (s *Session) resize(p string, size int64) error {
	return s.target.Setattr(p, nfsclient.Sattr3{
		Size: nfsclient.SetSize{SetIt: true, Size: uint64(size)},
	})
}

// Writer is the nfs Writer implementation. No RandomWriter/WriteAt — see
// the package doc comment.
type Writer struct {
	target   *nfsclient.Target
	f        *nfsclient.File
	tmp, dst string
}

func (w *Writer) Write(p []byte) (int, error) { return w.f.Write(p) }

func (w *Writer) Commit(_ context.Context) (connector.Object, error) {
	if err := w.f.Close(); err != nil {
		return connector.Object{}, fmt.Errorf("nfs: close staging file: %w", err)
	}
	// NFSv3's RENAME3 atomically replaces an existing destination per
	// RFC 1813 — no remove-then-rename fallback needed here, unlike
	// connectors/smb and connectors/sftp's servers.
	if err := w.target.Rename(w.tmp, w.dst); err != nil {
		return connector.Object{}, fmt.Errorf("nfs: rename %s -> %s: %w", w.tmp, w.dst, err)
	}
	fi, _, err := w.target.Lookup(w.dst)
	if err != nil {
		return connector.Object{}, err
	}
	return objectFromInfo(path.Base(w.dst), fi), nil
}

func (w *Writer) Abort(_ context.Context) error {
	w.f.Close()
	err := w.target.Remove(w.tmp)
	if err != nil && isNotExist(err) {
		return nil
	}
	return err
}

// --- optional interfaces -------------------------------------------------

func (s *Session) Delete(_ context.Context, key string) error {
	err := s.target.Remove(s.fullPath(key))
	if err != nil && isNotExist(err) {
		return fmt.Errorf("%w: %s", connector.ErrNotFound, key)
	}
	return err
}

// ReadMeta/WriteMeta cover POSIX permissions and ownership via NFSv3's real
// Fattr/Sattr3 — a genuine capability this connector has that
// connectors/smb, connectors/webdav, and connectors/ftp all lack (see each
// package's own doc comment on why they don't implement Metadataer).
func (s *Session) ReadMeta(_ context.Context, key string) (map[string]string, error) {
	fi, _, err := s.target.Lookup(s.fullPath(key))
	if err != nil {
		return nil, err
	}
	fattr, ok := fattrOf(fi)
	if !ok {
		return nil, fmt.Errorf("%w: no nfs.Fattr for %s", connector.ErrNotSupported, key)
	}
	return map[string]string{
		"mode": fmt.Sprintf("%o", fattr.FileMode&0o7777),
		"uid":  strconv.FormatUint(uint64(fattr.UID), 10),
		"gid":  strconv.FormatUint(uint64(fattr.GID), 10),
	}, nil
}

func (s *Session) WriteMeta(_ context.Context, key string, m map[string]string) error {
	sattr := nfsclient.Sattr3{}
	if modeStr, ok := m["mode"]; ok {
		var mode uint32
		if _, err := fmt.Sscanf(modeStr, "%o", &mode); err != nil {
			return fmt.Errorf("nfs: parse mode %q: %w", modeStr, err)
		}
		sattr.Mode = nfsclient.SetMode{SetIt: true, Mode: mode}
	}
	if uidStr, ok := m["uid"]; ok {
		uid, err := strconv.ParseUint(uidStr, 10, 32)
		if err != nil {
			return fmt.Errorf("nfs: parse uid %q: %w", uidStr, err)
		}
		sattr.UID = nfsclient.SetUID{SetIt: true, UID: uint32(uid)}
	}
	if gidStr, ok := m["gid"]; ok {
		gid, err := strconv.ParseUint(gidStr, 10, 32)
		if err != nil {
			return fmt.Errorf("nfs: parse gid %q: %w", gidStr, err)
		}
		sattr.GID = nfsclient.SetUID{SetIt: true, UID: uint32(gid)}
	}
	return s.target.Setattr(s.fullPath(key), sattr)
}

// fattrOf recovers the NFSv3 attribute struct behind an os.FileInfo this
// library produced. Two different shapes have to be handled, and BOTH are
// load-bearing: Target.Lookup returns the *nfsclient.Fattr ITSELF as the
// os.FileInfo (and *Fattr.Sys() is hardcoded to return nil — see the
// library's nfs.go), while *EntryPlus, what ReadDirPlus returns, keeps its
// attributes in Sys(). Asserting only on Sys() therefore silently loses
// ownership for every Lookup-based path — Stat, Commit and ReadMeta — which
// is exactly what Caps.PreservePerms promises round-trips.
func fattrOf(fi os.FileInfo) (*nfsclient.Fattr, bool) {
	if fattr, ok := fi.(*nfsclient.Fattr); ok {
		return fattr, true
	}
	fattr, ok := fi.Sys().(*nfsclient.Fattr)
	return fattr, ok
}

func objectFromInfo(key string, fi os.FileInfo) connector.Object {
	kind := connector.KindFile
	if fi.IsDir() {
		kind = connector.KindDir
	}
	obj := connector.Object{
		Key:     key,
		Kind:    kind,
		Size:    fi.Size(),
		ModTime: fi.ModTime(),
		Mode:    uint32(fi.Mode().Perm()),
		UID:     -1,
		GID:     -1,
	}
	if fattr, ok := fattrOf(fi); ok {
		obj.UID = int(fattr.UID)
		obj.GID = int(fattr.GID)
	}
	return obj
}

func objectFromEntry(key string, e *nfsclient.EntryPlus) connector.Object {
	kind := connector.KindFile
	if e.IsDir() {
		kind = connector.KindDir
	}
	obj := connector.Object{
		Key:     key,
		Kind:    kind,
		Size:    e.Size(),
		ModTime: e.ModTime(),
		Mode:    uint32(e.Mode().Perm()),
		UID:     -1,
		GID:     -1,
	}
	if fattr, ok := fattrOf(e); ok {
		obj.UID = int(fattr.UID)
		obj.GID = int(fattr.GID)
	}
	return obj
}

// Package sftp implements the sftp:// connector: a remote POSIX filesystem
// reached over SSH. See docs/CONNECTOR_GUIDE.md for the general
// connector-writing pattern this follows; connectors/local is the closest
// sibling (same staging-file-then-atomic-rename Writer strategy), adapted
// here for a remote, higher-latency, higher-failure-rate transport.
//
// # Endpoint URI
//
// sftp://user@host:port/path — see pkg/connector/endpoint.go's ParseURI:
// Host carries "user@host:port" verbatim (a literal password in the URI is
// rejected by ParseURI itself), Path is the remote root. Recognized Params
// (each falls back to an env var, matching the MOVEXA_S3_* convention
// connectors/s3 already established):
//
//	user               - overrides/supplies the username if not in the URI. Falls back to $MOVEXA_SFTP_USER.
//	host               - overrides/supplies the host if not in the URI.      Falls back to $MOVEXA_SFTP_HOST.
//	port               - defaults to "22".                                   Falls back to $MOVEXA_SFTP_PORT.
//	password           - TEST/DEV-ONLY escape hatch, see Credentials below.
//	private_key        - TEST/DEV-ONLY: literal PEM key content, see Credentials below.
//	auth               - "key" to prefer a secret-ref-resolved private key over a secret-ref-resolved password.
//	known_hosts        - path to a known_hosts file. Falls back to $MOVEXA_SFTP_KNOWN_HOSTS, then ~/.ssh/known_hosts.
//	known_hosts_tofu   - "true" to auto-trust and record an UNKNOWN host's key on first connect (never
//	                     overrides a MISMATCH against an already-recorded key — that always fails). Falls
//	                     back to $MOVEXA_SFTP_KNOWN_HOSTS_TOFU. Default false: an unknown host is rejected.
//	insecure_host_key_check - "true" disables host key verification entirely. Falls back to
//	                     $MOVEXA_SFTP_INSECURE_HOST_KEY_CHECK. Dev-only; never use against a real network path.
//
// # Credentials
//
// Same three-tier resolution connectors/s3 uses for its secret access key
// (internal/secret does not exist yet as a shared package — see that
// package's doc comment):
//
//  1. Params["password"] / Params["private_key"] — TEST/DEV-ONLY escape
//     hatches so tests can point at a local sshd container without wiring a
//     SecretRef at all.
//  2. ep.Secret, resolved via resolveSecretRef (only the "env:VARNAME" scheme
//     is supported) — the production path. Params["auth"]="key" selects
//     private-key auth from this secret; anything else selects password auth.
//  3. $MOVEXA_SFTP_PASSWORD / $MOVEXA_SFTP_PRIVATE_KEY — lets tests/dev skip
//     wiring a SecretRef entirely, matching docker-compose.yml's convention.
//
// A resolved credential value is never logged or wrapped into an error.
//
// # Host key verification
//
// AGENTS.md's expectation is that a remote endpoint is never trusted blind:
// by default an unrecognized host is REJECTED, not silently accepted (the
// SFTP equivalent of `StrictHostKeyChecking=yes`). known_hosts_tofu exists
// only because a docker-compose-managed dev sshd container's host key is
// regenerated every time the container's volume is recreated, which would
// otherwise make a checked-in known_hosts fixture go stale on every
// `stack-down && stack-up` — see docs/DEFERRED.md. A key MISMATCH (the host
// is known but offered a different key than last time) is always rejected
// regardless of known_hosts_tofu: that is the actual MITM protection this
// mechanism exists for, and TOFU only ever covers the "never seen this host
// before" case.
package sftp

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
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/pkg/sftp"
	"golang.org/x/crypto/ssh"
	"golang.org/x/crypto/ssh/knownhosts"

	"github.com/deziss/movexa/internal/secret"
	"github.com/deziss/movexa/pkg/connector"
)

// partialSuffix mirrors connectors/local's staging-file convention exactly —
// see local.go's comment on why it's deterministic rather than per-attempt
// random.
const partialSuffix = ".movexa-partial"

// secretRefEnvPrefix is the only connector.SecretRef scheme resolved in
// Phase 1 — see connectors/s3's identical constant and doc comment.
const secretRefEnvPrefix = secret.SchemeEnv

const (
	envUser            = "MOVEXA_SFTP_USER"
	envHost            = "MOVEXA_SFTP_HOST"
	envPort            = "MOVEXA_SFTP_PORT"
	envPassword        = "MOVEXA_SFTP_PASSWORD"
	envPrivateKey      = "MOVEXA_SFTP_PRIVATE_KEY"
	envKnownHosts      = "MOVEXA_SFTP_KNOWN_HOSTS"
	envKnownHostsTOFU  = "MOVEXA_SFTP_KNOWN_HOSTS_TOFU"
	envInsecureHostKey = "MOVEXA_SFTP_INSECURE_HOST_KEY_CHECK"
	defaultPort        = "22"
	dialTimeout        = 15 * time.Second
)

// Connector is the sftp:// connector.
type Connector struct{}

// New constructs the SFTP connector. Registered once at package init.
func New() *Connector { return &Connector{} }

func (c *Connector) Scheme() connector.Scheme { return "sftp" }

func (c *Connector) Capabilities() connector.Caps {
	return connector.Caps{
		RandomRead:    true,
		RandomWrite:   true,
		PreservePerms: true,
		// LocalityLAN is a static Phase 1 approximation, not measured RTT —
		// real network-distance detection is deferred (docs/DEFERRED.md).
		// It only matters once transports/rsync is registered (see
		// internal/selector.go's LAN rule); with only "stream" available
		// today it has no effect on which transport gets picked.
		Location: connector.LocalityLAN,
	}
}

func init() { connector.Register(New()) }

func (c *Connector) Open(ctx context.Context, ep connector.Endpoint) (connector.Session, error) {
	cfg, err := resolveConfig(ep)
	if err != nil {
		return nil, err
	}

	hostKeyCallback, knownHosts, insecure, err := buildHostKeyCallback(cfg)
	if err != nil {
		return nil, fmt.Errorf("sftp: host key verification setup: %w", err)
	}

	auth, keyPEM, err := resolveAuth(ep)
	if err != nil {
		return nil, err
	}

	addr := net.JoinHostPort(cfg.host, cfg.port)
	sshCfg := &ssh.ClientConfig{
		User:            cfg.user,
		Auth:            []ssh.AuthMethod{auth},
		HostKeyCallback: hostKeyCallback,
		Timeout:         dialTimeout,
	}

	dialer := net.Dialer{Timeout: dialTimeout}
	conn, err := dialer.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("sftp: dial %s: %w", addr, err)
	}
	sshConn, chans, reqs, err := ssh.NewClientConn(conn, addr, sshCfg)
	if err != nil {
		conn.Close()
		return nil, fmt.Errorf("sftp: ssh handshake with %s: %w", addr, err)
	}
	client := ssh.NewClient(sshConn, chans, reqs)

	sc, err := sftp.NewClient(client)
	if err != nil {
		client.Close()
		return nil, fmt.Errorf("sftp: open sftp subsystem on %s: %w", addr, err)
	}

	root := ep.Path
	if root == "" {
		root = "."
	}
	sess := &Session{client: sc, sshClient: client, root: path.Clean(root)}

	// connector.RsyncTarget only applies with genuine key-based auth and
	// real (non-insecure) host-key verification info — see RsyncSpec's doc
	// comment. Failing to stage the accelerator is never fatal to opening
	// the session itself; it just means this Session won't implement
	// RsyncSpec successfully, and transports/rsync falls back accordingly.
	if keyPEM != nil && !insecure && knownHosts != "" {
		if keyFile, ferr := writeTempKeyFile(keyPEM); ferr == nil {
			sess.rsyncUser, sess.rsyncHost, sess.rsyncPort = cfg.user, cfg.host, cfg.port
			sess.rsyncKeyFile = keyFile
			sess.rsyncKnownHosts = knownHosts
		}
	}
	return sess, nil
}

// writeTempKeyFile stages keyPEM as a private (0600) temp file so the
// external `ssh`/`rsync` binaries can be pointed at it via `-i` — the
// in-process ssh.Signer resolveAuth already built can't be shared with a
// subprocess. The caller (Session.Close) removes it.
func writeTempKeyFile(keyPEM []byte) (string, error) {
	f, err := os.CreateTemp("", "movexa-sftp-rsync-key-*")
	if err != nil {
		return "", err
	}
	defer f.Close()
	if err := f.Chmod(0o600); err != nil {
		os.Remove(f.Name())
		return "", err
	}
	if _, err := f.Write(keyPEM); err != nil {
		os.Remove(f.Name())
		return "", err
	}
	return f.Name(), nil
}

// sftpConfig is everything Open needs after resolving Host/Params/env.
type sftpConfig struct {
	user, host, port string
}

func resolveConfig(ep connector.Endpoint) (sftpConfig, error) {
	user, host := "", ep.Host
	if at := strings.LastIndex(host, "@"); at >= 0 {
		user, host = host[:at], host[at+1:]
	}
	port := ""
	if h, p, err := net.SplitHostPort(host); err == nil {
		host, port = h, p
	}

	cfg := sftpConfig{
		user: firstNonEmpty(user, ep.Params["user"], os.Getenv(envUser)),
		host: firstNonEmpty(host, ep.Params["host"], os.Getenv(envHost)),
		port: firstNonEmpty(port, ep.Params["port"], os.Getenv(envPort), defaultPort),
	}
	if cfg.host == "" {
		return sftpConfig{}, fmt.Errorf("sftp: no host resolved: set it in the URI (sftp://user@host/path), params[host], or $%s", envHost)
	}
	if cfg.user == "" {
		return sftpConfig{}, fmt.Errorf("sftp: no user resolved: set it in the URI (sftp://user@host/path), params[user], or $%s", envUser)
	}
	return cfg, nil
}

// resolveAuth also returns the raw private key PEM bytes when key-based auth
// was resolved (nil for password auth) — connector.RsyncTarget needs a real
// key FILE to hand `ssh -i` via the external rsync subprocess, since that
// subprocess can't share this process's in-memory ssh.Signer.
func resolveAuth(ep connector.Endpoint) (ssh.AuthMethod, []byte, error) {
	if key := firstNonEmpty(ep.Params["private_key"], secretIfConfigured(ep, "key", envPrivateKey)); key != "" {
		signer, err := ssh.ParsePrivateKey([]byte(key))
		if err != nil {
			return nil, nil, fmt.Errorf("sftp: parse private key: %w", err)
		}
		return ssh.PublicKeys(signer), []byte(key), nil
	}
	if pw := firstNonEmpty(ep.Params["password"], secretIfConfigured(ep, "password", envPassword)); pw != "" {
		return ssh.Password(pw), nil, nil
	}
	return nil, nil, fmt.Errorf("sftp: no auth method resolved: set params[password]/params[private_key] (test/dev), ep.Secret (with params[auth]=%q for a key), or $%s/$%s", "key", envPassword, envPrivateKey)
}

// secretIfConfigured resolves ep.Secret only when Params["auth"] matches
// wantAuth ("key" selects private-key auth; anything else — including
// unset — selects password auth), falling back to envVar either way so
// tests/dev can skip wiring a SecretRef entirely. Returns "" (never an
// error) when ep.Secret isn't set or doesn't apply to this auth mode —
// resolveAuth's caller decides what an empty result means.
func secretIfConfigured(ep connector.Endpoint, wantAuth, envVar string) string {
	isKeyAuth := ep.Params["auth"] == "key"
	if (wantAuth == "key") == isKeyAuth && ep.Secret != "" {
		if v, err := resolveSecretRef(ep.Secret); err == nil {
			return v
		}
	}
	return firstNonEmpty(os.Getenv(envVar))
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

// buildHostKeyCallback also returns the known_hosts path actually used (or
// "" when insecure) — connector.RsyncTarget needs it verbatim to pass
// `-o UserKnownHostsFile=` to the real `ssh`/`rsync` binaries, so the CLI
// subprocess enforces the exact same host-key policy this in-process client
// just resolved, rather than silently falling back to ssh's own default
// (which might trust a different or nonexistent known_hosts file).
func buildHostKeyCallback(cfg sftpConfig) (callback ssh.HostKeyCallback, knownHostsPath string, insecure bool, err error) {
	insecure = firstNonEmpty(os.Getenv(envInsecureHostKey)) == "true"
	if insecure {
		return ssh.InsecureIgnoreHostKey(), "", true, nil
	}

	known := firstNonEmpty(os.Getenv(envKnownHosts))
	if known == "" {
		home, herr := os.UserHomeDir()
		if herr != nil {
			return nil, "", false, fmt.Errorf("resolve default known_hosts location: %w", herr)
		}
		known = path.Join(home, ".ssh", "known_hosts")
	}
	if err := os.MkdirAll(path.Dir(known), 0o700); err != nil {
		return nil, "", false, fmt.Errorf("create known_hosts directory: %w", err)
	}
	// Created (and closed) here rather than left to knownhosts.New to cope with,
	// so the error can name the path. The handle must be closed: on Windows an
	// open handle keeps the file undeletable, which turned a leak here into
	// "TempDir RemoveAll cleanup: unlinkat ... known_hosts: used by another
	// process" for every test in the package.
	f, err := os.OpenFile(known, os.O_CREATE|os.O_APPEND, 0o600)
	if err != nil {
		return nil, "", false, fmt.Errorf("ensure known_hosts file %s exists: %w", known, err)
	}
	if err := f.Close(); err != nil {
		return nil, "", false, fmt.Errorf("close known_hosts file %s: %w", known, err)
	}

	base, err := knownhosts.New(known)
	if err != nil {
		return nil, "", false, fmt.Errorf("load known_hosts %s: %w", known, err)
	}

	tofu := firstNonEmpty(os.Getenv(envKnownHostsTOFU)) == "true"
	callback = func(hostname string, remote net.Addr, key ssh.PublicKey) error {
		err := base(hostname, remote, key)
		if err == nil {
			return nil
		}
		var keyErr *knownhosts.KeyError
		if !errors.As(err, &keyErr) {
			return err // some other failure (unreadable file, etc.) — always fatal.
		}
		if len(keyErr.Want) > 0 {
			// The host IS known but offered a DIFFERENT key — a real
			// mismatch, never bypassed by TOFU regardless of config.
			return fmt.Errorf("sftp: host key MISMATCH for %s — refusing to connect (possible MITM, or the server's key was legitimately rotated and known_hosts needs manual updating): %w", hostname, err)
		}
		if !tofu {
			return fmt.Errorf("sftp: unknown host %s and known_hosts_tofu is not enabled — add its key to %s manually or opt into TOFU for this endpoint: %w", hostname, known, err)
		}
		line := knownhosts.Line([]string{knownhosts.Normalize(hostname)}, key) + "\n"
		f, ferr := os.OpenFile(known, os.O_APPEND|os.O_WRONLY, 0o600)
		if ferr != nil {
			return fmt.Errorf("sftp: TOFU: open known_hosts %s to record %s: %w", known, hostname, ferr)
		}
		defer f.Close()
		if _, werr := f.WriteString(line); werr != nil {
			return fmt.Errorf("sftp: TOFU: record host key for %s: %w", hostname, werr)
		}
		return nil
	}
	return callback, known, false, nil
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if v != "" {
			return v
		}
	}
	return ""
}

// Session is a live sftp:// session rooted at one remote directory.
type Session struct {
	client    *sftp.Client
	sshClient *ssh.Client
	root      string

	// rsync* fields back RsyncSpec (connector.RsyncTarget) — populated only
	// when Open resolved genuine key-based auth and real host-key
	// verification info (see Open's doc comment). rsyncKeyFile is a private
	// temp file this Session owns and removes in Close.
	rsyncUser, rsyncHost, rsyncPort string
	rsyncKeyFile, rsyncKnownHosts   string
}

func (s *Session) Close() error {
	if s.rsyncKeyFile != "" {
		os.Remove(s.rsyncKeyFile)
	}
	cerr := s.client.Close()
	serr := s.sshClient.Close()
	if cerr != nil {
		return cerr
	}
	return serr
}

// RsyncSpec implements connector.RsyncTarget — see its doc comment and
// Open's rsync* field population for the exact conditions this requires.
func (s *Session) RsyncSpec(_ context.Context, key string) (connector.RsyncSpec, error) {
	if s.rsyncKeyFile == "" {
		return connector.RsyncSpec{}, fmt.Errorf("%w: this sftp session was not opened with key-based auth and verified host-key info — rsync needs a real, non-interactive ssh auth path (see connector.RsyncTarget's doc comment)", connector.ErrNotSupported)
	}
	port, err := strconv.Atoi(s.rsyncPort)
	if err != nil {
		return connector.RsyncSpec{}, fmt.Errorf("sftp: parse port %q: %w", s.rsyncPort, err)
	}
	return connector.RsyncSpec{
		Local: false,
		Path:  s.fullPath(key),
		User:  s.rsyncUser,
		Host:  s.rsyncHost,
		Port:  port,
		SSHArgs: []string{
			"-i", s.rsyncKeyFile,
			"-o", "UserKnownHostsFile=" + s.rsyncKnownHosts,
			"-o", "StrictHostKeyChecking=yes",
			"-p", s.rsyncPort,
		},
	}, nil
}

func (s *Session) fullPath(key string) string {
	if key == "" {
		return s.root
	}
	return path.Join(s.root, key)
}

func (s *Session) relKey(p string) string {
	rel := strings.TrimPrefix(strings.TrimPrefix(p, s.root), "/")
	return rel
}

func isNotExist(err error) bool {
	return errors.Is(err, fs.ErrNotExist)
}

func (s *Session) Discover(ctx context.Context, opts connector.DiscoverOpts) iter.Seq2[connector.Object, error] {
	return func(yield func(connector.Object, error) bool) {
		start := s.root
		if opts.Prefix != "" {
			start = s.fullPath(opts.Prefix)
		}
		// A destination root that doesn't exist yet (nothing has ever been
		// written there) is an EMPTY destination, not an error — the same
		// semantics connectors/s3's ListObjectsV2 has for a prefix with no
		// objects yet. Plan relies on this to treat a brand-new sftp target
		// as "create everything" rather than failing outright.
		if _, err := s.client.Lstat(start); isNotExist(err) {
			return
		}
		w := s.client.Walk(start)
		for w.Step() {
			select {
			case <-ctx.Done():
				return
			default:
			}
			if err := w.Err(); err != nil {
				if !yield(connector.Object{}, err) {
					return
				}
				continue
			}
			p := w.Path()
			if p == start {
				continue // don't yield the root itself — matches connectors/local.
			}
			info := w.Stat()
			key := s.relKey(p)
			if !yield(objectFromInfo(key, info), nil) {
				return
			}
			if info.IsDir() && !opts.Recursive && p != start {
				w.SkipDir()
			}
		}
	}
}

func (s *Session) Stat(_ context.Context, key string) (connector.Object, error) {
	info, err := s.client.Lstat(s.fullPath(key))
	if err != nil {
		if isNotExist(err) {
			return connector.Object{}, fmt.Errorf("%w: %s", connector.ErrNotFound, key)
		}
		return connector.Object{}, err
	}
	return objectFromInfo(key, info), nil
}

func (s *Session) NewReader(_ context.Context, key string, off, length int64) (io.ReadCloser, error) {
	f, err := s.client.Open(s.fullPath(key))
	if err != nil {
		if isNotExist(err) {
			return nil, fmt.Errorf("%w: %s", connector.ErrNotFound, key)
		}
		return nil, err
	}
	if off > 0 {
		if _, err := f.Seek(off, io.SeekStart); err != nil {
			f.Close()
			return nil, fmt.Errorf("sftp: seek %s to %d: %w", key, off, err)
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
	if err := s.client.MkdirAll(path.Dir(dst)); err != nil {
		return nil, fmt.Errorf("sftp: mkdir for %s: %w", key, err)
	}
	tmp := dst + partialSuffix
	// No O_TRUNC — same resume rationale as connectors/local: NewWriter is
	// called again against the SAME staging file when Resume reconciles a
	// crashed run, and truncating here would destroy the bytes resume is
	// trying to preserve.
	f, err := s.client.OpenFile(tmp, os.O_CREATE|os.O_WRONLY)
	if err != nil {
		return nil, fmt.Errorf("sftp: open staging file for %s: %w", key, err)
	}
	if total > 0 {
		if err := f.Truncate(total); err != nil {
			f.Close()
			return nil, fmt.Errorf("sftp: preallocate %s to %d bytes: %w", key, total, err)
		}
	}
	return &Writer{client: s.client, f: f, tmp: tmp, dst: dst, pos: off}, nil
}

func (s *Session) Mkdir(_ context.Context, key string) error {
	return s.client.MkdirAll(s.fullPath(key))
}

// Writer is the sftp Writer/RandomWriter implementation — same staging-file-
// then-atomic-rename strategy as connectors/local's Writer, adapted for
// *sftp.File (which already implements WriteAt directly over the wire, so no
// extra bookkeeping is needed there).
type Writer struct {
	client   *sftp.Client
	f        *sftp.File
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
		return connector.Object{}, fmt.Errorf("sftp: sync staging file: %w", err)
	}
	if err := w.f.Close(); err != nil {
		return connector.Object{}, fmt.Errorf("sftp: close staging file: %w", err)
	}
	// PosixRename is atomic and overwrites dst if present (the
	// posix-rename@openssh.com extension OpenSSH's sftp-server advertises);
	// fall back to remove-then-rename for servers lacking it — a brief
	// non-atomic window, documented here rather than hidden, same as
	// docs/DEFERRED.md's other Phase 1 atomicity trade-offs.
	if err := w.client.PosixRename(w.tmp, w.dst); err != nil {
		if _, statErr := w.client.Lstat(w.dst); statErr == nil {
			if rmErr := w.client.Remove(w.dst); rmErr != nil {
				return connector.Object{}, fmt.Errorf("sftp: remove existing %s before rename fallback: %w", w.dst, rmErr)
			}
		}
		if err := w.client.Rename(w.tmp, w.dst); err != nil {
			return connector.Object{}, fmt.Errorf("sftp: rename %s -> %s: %w", w.tmp, w.dst, err)
		}
	}
	info, err := w.client.Lstat(w.dst)
	if err != nil {
		return connector.Object{}, err
	}
	return objectFromInfo(path.Base(w.dst), info), nil
}

func (w *Writer) Abort(_ context.Context) error {
	w.f.Close()
	err := w.client.Remove(w.tmp)
	if err != nil && isNotExist(err) {
		return nil
	}
	return err
}

// --- optional interfaces -------------------------------------------------

func (s *Session) Delete(_ context.Context, key string) error {
	err := s.client.Remove(s.fullPath(key))
	if err != nil && isNotExist(err) {
		return fmt.Errorf("%w: %s", connector.ErrNotFound, key)
	}
	return err
}

// StatPartial and NewPartialReader implement connector.PartialReader,
// reading the same staging file NewWriter writes to — see connectors/local's
// identical mechanism and docs/adr/0002-dest-as-source-of-truth-resume.md.
func (s *Session) StatPartial(_ context.Context, key string) (connector.Object, error) {
	p := s.fullPath(key) + partialSuffix
	info, err := s.client.Lstat(p)
	if err != nil {
		if isNotExist(err) {
			return connector.Object{}, fmt.Errorf("%w: no partial for %s", connector.ErrNotFound, key)
		}
		return connector.Object{}, err
	}
	return objectFromInfo(key, info), nil
}

func (s *Session) NewPartialReader(_ context.Context, key string, off, length int64) (io.ReadCloser, error) {
	f, err := s.client.Open(s.fullPath(key) + partialSuffix)
	if err != nil {
		if isNotExist(err) {
			return nil, fmt.Errorf("%w: no partial for %s", connector.ErrNotFound, key)
		}
		return nil, err
	}
	if off > 0 {
		if _, err := f.Seek(off, io.SeekStart); err != nil {
			f.Close()
			return nil, fmt.Errorf("sftp: seek partial %s to %d: %w", key, off, err)
		}
	}
	if length <= 0 {
		return f, nil
	}
	return &limitedReadCloser{r: io.LimitReader(f, length), c: f}, nil
}

// ReadMeta/WriteMeta cover POSIX permissions and ownership, mirroring
// connectors/local's Metadataer. Extended attributes/ACLs (Verify level L3)
// are not implemented in Phase 1 — see docs/DEFERRED.md.
func (s *Session) ReadMeta(_ context.Context, key string) (map[string]string, error) {
	info, err := s.client.Lstat(s.fullPath(key))
	if err != nil {
		return nil, err
	}
	st, ok := info.Sys().(*sftp.FileStat)
	if !ok {
		return nil, fmt.Errorf("%w: no sftp.FileStat for %s", connector.ErrNotSupported, key)
	}
	return map[string]string{
		"mode": fmt.Sprintf("%o", info.Mode().Perm()),
		"uid":  strconv.FormatUint(uint64(st.UID), 10),
		"gid":  strconv.FormatUint(uint64(st.GID), 10),
	}, nil
}

func (s *Session) WriteMeta(_ context.Context, key string, m map[string]string) error {
	p := s.fullPath(key)
	if modeStr, ok := m["mode"]; ok {
		var mode uint32
		if _, err := fmt.Sscanf(modeStr, "%o", &mode); err != nil {
			return fmt.Errorf("sftp: parse mode %q: %w", modeStr, err)
		}
		if err := s.client.Chmod(p, os.FileMode(mode)); err != nil {
			return err
		}
	}
	uidStr, hasUID := m["uid"]
	gidStr, hasGID := m["gid"]
	if hasUID || hasGID {
		uid, gid := -1, -1
		if hasUID {
			if _, err := fmt.Sscan(uidStr, &uid); err != nil {
				return fmt.Errorf("sftp: parse uid %q: %w", uidStr, err)
			}
		}
		if hasGID {
			if _, err := fmt.Sscan(gidStr, &gid); err != nil {
				return fmt.Errorf("sftp: parse gid %q: %w", gidStr, err)
			}
		}
		if err := s.client.Chown(p, uid, gid); err != nil {
			return err
		}
	}
	return nil
}

func objectFromInfo(key string, info os.FileInfo) connector.Object {
	kind := connector.KindFile
	switch {
	case info.Mode()&os.ModeSymlink != 0:
		kind = connector.KindSymlink
	case info.IsDir():
		kind = connector.KindDir
	}
	obj := connector.Object{
		Key:     key,
		Kind:    kind,
		Size:    info.Size(),
		ModTime: info.ModTime(),
		Mode:    uint32(info.Mode().Perm()),
		UID:     -1,
		GID:     -1,
	}
	if st, ok := info.Sys().(*sftp.FileStat); ok {
		obj.UID = int(st.UID)
		obj.GID = int(st.GID)
	}
	return obj
}

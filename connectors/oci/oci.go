// Package oci implements the oci:// connector for registry-to-registry
// container image migration, on top of github.com/google/go-containerregistry
// (Apache-2.0, no cgo — the library `crane`/`ko` are built on). See
// docs/CONNECTOR_GUIDE.md for the general connector-writing pattern.
//
// # Endpoint URI
//
// oci://registry-host/repository — e.g. oci://ghcr.io/someorg/myimage.
// Host/Path come from pkg/connector/endpoint.go's generic ParseURI branch
// (Path already has no leading slash). Path must name a bare repository,
// never a tag or digest (no ":tag" or "@sha256:..." suffix) — Open rejects
// one with a clear error pointing at the right mechanism instead: a
// "key" in this connector is one image WITHIN the repository (a tag name,
// or a "sha256:..." digest string), exactly analogous to how a key in
// connectors/s3 is one object within a bucket+prefix root already baked
// into the Session. Selecting a single tag out of a multi-tag repository
// uses the job spec's existing `filters.include` glob mechanism, the same
// way any other connector's job selects a subset of what Discover finds —
// not new URI syntax.
//
// Recognized Params:
//
//	user      - Registry username.
//	insecure  - "true" to allow http:// / self-signed https (a local dev registry).
//	password  - TEST/DEV-ONLY escape hatch, see Credentials below.
//
// # Credentials
//
// Same three-tier resolution every other connector uses:
// Params["password"] (test/dev) -> ep.Secret via "env:VARNAME" ->
// $MOVEXA_OCI_PASSWORD. internal/secret doesn't exist yet (see
// docs/DEFERRED.md) so this, like every other connector, only supports the
// env: scheme today.
//
// # Whole-image only: the tarball bridge
//
// An OCI image isn't "a file" — it's a manifest plus a set of
// content-addressed layer blobs, and go-containerregistry's v1.Layer
// exposes no offset/length anywhere (only Compressed()/Uncompressed()
// io.ReadCloser). There is no honest ranged-read primitive at any level
// (manifest, config, or layer blob), so Capabilities().RandomRead/
// RandomWrite are both false — matching connectors/webdav's identical
// "whole-item only" scoping, not a regression.
//
// The bridge that makes a whole image fit Movexa's generic byte-stream
// Session at all is pkg/v1/tarball: NewReader streams tarball.Write's
// output (the same single-file format `docker save`/`docker load` use —
// manifest + all blobs in one tar) over an io.Pipe; NewWriter buffers that
// same tarball format to a local temp file (exactly connectors/webdav's
// Writer shape) and on Commit decodes it back via tarball.Image and pushes
// with remote.Write. This means the generic (non-Copier) path gets
// Movexa's full BLAKE3 verify and resume-via-whole-item-restart for free,
// treating a serialized image tarball as "just bytes" like anything else.
//
// # Server-side copy: registry-local blob mount, not a free manifest copy
//
// The OCI Distribution Spec's cross-repository blob mount
// (POST .../blobs/uploads/?mount=<digest>&from=<repo>) only ever works
// within ONE registry host — CanCopyFrom below gates on that. Even then,
// only blob PUTs are skippable; the manifest PUT is never free. CopyFrom
// uses crane.Copy, which already attempts the mount automatically and
// falls back to a real upload transparently on any registry that doesn't
// honor it (confirmed against remote/write.go's uploadOne, which even
// special-cases skipping the attempt for a Docker Hub destination since it
// "keeps breaking" there). Cross-registry copies are a genuine pull+push,
// same as any other transfer — no special casing, no false promise of a
// free operation.
package oci

import (
	"context"
	"errors"
	"fmt"
	"io"
	"iter"
	"net/http"
	"os"
	"strings"

	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/google/go-containerregistry/pkg/crane"
	"github.com/google/go-containerregistry/pkg/name"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"github.com/google/go-containerregistry/pkg/v1/remote/transport"
	"github.com/google/go-containerregistry/pkg/v1/tarball"

	"github.com/deziss/movexa/internal/secret"
	"github.com/deziss/movexa/pkg/connector"
)

const secretRefEnvPrefix = secret.SchemeEnv

// wrapNotFoundOrErr distinguishes a real "no such tag/digest" (registry
// reachable, just doesn't have this reference — an HTTP 404) from any
// other failure (connection refused, DNS failure, 5xx, auth failure) —
// only the former should ever be reported as connector.ErrNotFound.
// Conflating the two would make a genuinely unreachable registry look
// identical to an empty one, breaking every caller (including every real-
// backend test's own reachability probe) that checks errors.Is(err,
// connector.ErrNotFound) to distinguish "not there" from "can't tell."
func wrapNotFoundOrErr(key string, err error) error {
	var terr *transport.Error
	if errors.As(err, &terr) && terr.StatusCode == http.StatusNotFound {
		return fmt.Errorf("%w: %s: %v", connector.ErrNotFound, key, err)
	}
	return fmt.Errorf("oci: %s: %w", key, err)
}

const envPassword = "MOVEXA_OCI_PASSWORD"

// Connector is the oci:// connector.
type Connector struct{}

func New() *Connector { return &Connector{} }

func (c *Connector) Scheme() connector.Scheme { return "oci" }

func (c *Connector) Capabilities() connector.Caps {
	return connector.Caps{
		RandomRead:  false, // see this package's doc comment: no ranged primitive exists at any OCI layer.
		RandomWrite: false,
		ServerCopy:  true, // registry-local cross-repo blob mount, gated to same-registry in CanCopyFrom.
		Multipart:   false,
		// A real content digest exists (the manifest's sha256), but it's a
		// hash of a different byte representation than the serialized
		// tarball Movexa treats as this object's canonical bytes — same
		// "real hash, wrong representation, report None rather than lie"
		// reasoning as connectors/dropbox and connectors/onedrive.
		NativeHash: connector.HashNone,
		Location:   connector.LocalityCloud,
	}
}

func init() { connector.Register(New()) }

func (c *Connector) Open(ctx context.Context, ep connector.Endpoint) (connector.Session, error) {
	if ep.Host == "" {
		return nil, fmt.Errorf("oci: endpoint has no registry host: %s", ep)
	}
	repoPath := strings.TrimPrefix(ep.Path, "/")
	if strings.ContainsAny(repoPath, ":@") {
		return nil, fmt.Errorf("oci: endpoint path %q must be a bare repository, not a tag/digest reference — select a specific image via the job spec's filters.include instead (see this package's doc comment)", repoPath)
	}

	var nameOpts []name.Option
	if ep.Params["insecure"] == "true" {
		nameOpts = append(nameOpts, name.Insecure)
	}
	// name.Insecure bakes the http/https choice into repo itself (see
	// name.Registry.Scheme()) — nothing downstream needs to know about it
	// again, so it isn't carried on Session.
	repo, err := name.NewRepository(ep.Host+"/"+repoPath, nameOpts...)
	if err != nil {
		return nil, fmt.Errorf("oci: invalid repository %s/%s: %w", ep.Host, repoPath, err)
	}

	auth, err := resolveAuth(ep)
	if err != nil {
		return nil, err
	}

	return &Session{repo: repo, auth: auth}, nil
}

func resolveAuth(ep connector.Endpoint) (authn.Authenticator, error) {
	user := ep.Params["user"]
	password, err := resolvePassword(ep)
	if err != nil {
		return nil, err
	}
	if user == "" && password == "" {
		return authn.Anonymous, nil
	}
	return authn.FromConfig(authn.AuthConfig{Username: user, Password: password}), nil
}

func resolvePassword(ep connector.Endpoint) (string, error) {
	if pw := ep.Params["password"]; pw != "" {
		return pw, nil
	}
	if ep.Secret != "" {
		return resolveSecretRef(ep.Secret)
	}
	if pw := os.Getenv(envPassword); pw != "" {
		return pw, nil
	}
	return "", nil // an anonymous-pull-capable public repository is legitimate; don't force a password.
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

// Session is a live oci:// session rooted at one repository.
type Session struct {
	repo name.Repository
	auth authn.Authenticator
}

func (s *Session) Close() error { return nil }

func (s *Session) remoteOpts(ctx context.Context) []remote.Option {
	return []remote.Option{remote.WithContext(ctx), remote.WithAuth(s.auth)}
}

func (s *Session) craneOpts(ctx context.Context) []crane.Option {
	return []crane.Option{crane.WithContext(ctx), crane.WithAuth(s.auth)}
}

// ref resolves key (a tag name, or a "sha256:..." digest string) to a full
// name.Reference within this session's repository.
func (s *Session) ref(key string) (name.Reference, error) {
	if strings.HasPrefix(key, "sha256:") {
		return s.repo.Digest(key), nil
	}
	return s.repo.Tag(key), nil
}

// Discover lists every tag in the repository — container registries have
// at most a few hundred tags per repo in virtually every real case, nothing
// like a filesystem's potential 100M+ objects, so a Stat call per tag (for
// a real Size the engine's Plan diff can compare against) is a reasonable,
// bounded cost rather than the eager-listing anti-pattern Discover's
// contract otherwise forbids.
func (s *Session) Discover(ctx context.Context, opts connector.DiscoverOpts) iter.Seq2[connector.Object, error] {
	return func(yield func(connector.Object, error) bool) {
		tags, err := remote.List(s.repo, s.remoteOpts(ctx)...)
		if err != nil {
			yield(connector.Object{}, fmt.Errorf("oci: list tags: %w", err))
			return
		}
		for _, tag := range tags {
			obj, err := s.Stat(ctx, tag)
			if !yield(obj, err) {
				return
			}
			if err != nil {
				return
			}
		}
	}
}

func (s *Session) Stat(ctx context.Context, key string) (connector.Object, error) {
	ref, err := s.ref(key)
	if err != nil {
		return connector.Object{}, err
	}
	desc, err := remote.Get(ref, s.remoteOpts(ctx)...)
	if err != nil {
		return connector.Object{}, wrapNotFoundOrErr(key, err)
	}
	return connector.Object{
		Key:  key,
		Kind: connector.KindFile,
		Size: desc.Size,
		UID:  -1,
		GID:  -1,
		ETag: desc.Digest.String(),
	}, nil
}

// NewReader streams the whole image as a single-file tarball (the same
// format `docker save` produces) via an io.Pipe — see this package's doc
// comment on the tarball bridge. off/length are ignored: Capabilities
// reports RandomRead=false, so the engine only ever calls this with
// off<=0, length<=0 (whole-object read).
func (s *Session) NewReader(ctx context.Context, key string, _, _ int64) (io.ReadCloser, error) {
	ref, err := s.ref(key)
	if err != nil {
		return nil, err
	}
	img, err := remote.Image(ref, s.remoteOpts(ctx)...)
	if err != nil {
		return nil, wrapNotFoundOrErr(key, err)
	}

	pr, pw := io.Pipe()
	go func() {
		pw.CloseWithError(tarball.Write(ref, img, pw))
	}()
	return pr, nil
}

// NewWriter buffers the incoming tarball stream to a local temp file — see
// connectors/webdav's identical Writer shape — since tarball.Image needs a
// re-openable Opener, not a single-pass Reader, to decode the manifest and
// then read each blob back out.
func (s *Session) NewWriter(_ context.Context, key string, _, total int64, _ connector.Object) (connector.Writer, error) {
	tmp, err := os.CreateTemp("", "movexa-oci-*")
	if err != nil {
		return nil, fmt.Errorf("oci: create local scratch file for %s: %w", key, err)
	}
	return &Writer{session: s, key: key, tmp: tmp, total: total}, nil
}

func (s *Session) Mkdir(context.Context, string) error { return nil } // registries have no directory concept.

// Writer stages the incoming tarball into a local temp file, then decodes
// and pushes it on Commit.
type Writer struct {
	session *Session
	key     string
	tmp     *os.File
	total   int64
	pos     int64
}

func (w *Writer) Write(p []byte) (int, error) {
	n, err := w.tmp.Write(p)
	w.pos += int64(n)
	return n, err
}

func (w *Writer) Commit(ctx context.Context) (connector.Object, error) {
	defer w.cleanup()
	path := w.tmp.Name()
	if err := w.tmp.Close(); err != nil {
		return connector.Object{}, fmt.Errorf("oci: close scratch file: %w", err)
	}

	img, err := tarball.Image(func() (io.ReadCloser, error) { return os.Open(path) }, nil)
	if err != nil {
		return connector.Object{}, fmt.Errorf("oci: decode staged tarball for %s: %w", w.key, err)
	}
	ref, err := w.session.ref(w.key)
	if err != nil {
		return connector.Object{}, err
	}
	if err := remote.Write(ref, img, w.session.remoteOpts(ctx)...); err != nil {
		return connector.Object{}, fmt.Errorf("oci: push %s: %w", w.key, err)
	}
	return w.session.Stat(ctx, w.key)
}

func (w *Writer) Abort(context.Context) error {
	w.cleanup()
	return nil
}

func (w *Writer) cleanup() {
	w.tmp.Close()
	os.Remove(w.tmp.Name())
}

// --- optional interfaces -------------------------------------------------

// CanCopyFrom reports true only when src is another oci session rooted at
// the SAME registry host — the only scope the Distribution Spec's
// cross-repo blob mount ever applies to. A different registry host still
// works as a normal transfer through the generic Session path above, it
// just doesn't get the mount optimization.
func (s *Session) CanCopyFrom(src connector.Session) bool {
	srcSess, ok := src.(*Session)
	if !ok {
		return false
	}
	return srcSess.repo.RegistryStr() == s.repo.RegistryStr()
}

func (s *Session) CopyFrom(ctx context.Context, src connector.Session, srcKey, dstKey string, _ connector.Object) (connector.Object, error) {
	srcSess, ok := src.(*Session)
	if !ok {
		return connector.Object{}, fmt.Errorf("%w: CopyFrom source is not an oci session", connector.ErrNotSupported)
	}
	srcRef, err := srcSess.ref(srcKey)
	if err != nil {
		return connector.Object{}, err
	}
	dstRef, err := s.ref(dstKey)
	if err != nil {
		return connector.Object{}, err
	}
	if err := crane.Copy(srcRef.String(), dstRef.String(), s.craneOpts(ctx)...); err != nil {
		return connector.Object{}, fmt.Errorf("oci: copy %s -> %s: %w", srcKey, dstKey, err)
	}
	return s.Stat(ctx, dstKey)
}

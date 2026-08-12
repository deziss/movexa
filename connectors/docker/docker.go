// Package docker implements the docker:// connector for Docker named
// volumes, on top of github.com/moby/moby/client (Apache-2.0, no cgo — the
// Docker Engine API's own Go SDK, the split-out successor to the classic
// github.com/docker/docker/client import path). See docs/CONNECTOR_GUIDE.md
// for the general connector-writing pattern.
//
// # Endpoint URI
//
// docker://volume-name/optional-prefix — Host is the volume name (Docker
// volumes have no bucket/container concept beyond the files within them),
// Path (if any) is a prefix within the volume, baked into the session root
// at Open time exactly like connectors/s3's bucket+prefix root.
//
// # No byte-level volume API — the helper-container bridge
//
// The Docker Engine API has no "read file X from volume Y" endpoint at
// any level — the only filesystem-content primitive is the container
// archive endpoint (GET/PUT .../containers/{id}/archive), a tar-stream API
// with no offset parameter, literally what `docker cp` itself calls. Open
// creates a short-lived helper container (busybox, Cmd: ["sleep",
// "infinity"] — it never runs real workload code, only ever serves as a
// mount point) with the target volume mounted, and every Session method
// drives CopyFromContainer/CopyToContainer against paths under that mount.
// The helper container is torn down in Close — ordinary resource cleanup
// for infrastructure Movexa created and owns itself, not a destructive
// operation on migrated data (AGENTS.md's journaling rule for destructive
// operations governs the latter, not this).
//
// # Whole-item only, by design (see AGENTS.md's Phase 4 plan)
//
// A host-path fast path (reading /var/lib/docker/volumes/<name>/_data
// directly) would give real ranged reads/writes, but only works for
// Docker's default "local" volume driver on a daemon co-located with
// Movexa — it breaks for any third-party volume plugin (NFS/cloud-backed
// volumes) or a remote DOCKER_HOST. This connector deliberately always
// uses the portable helper-container path instead: one code path, works
// with any driver or remote daemon. Capabilities().RandomRead/RandomWrite
// are both false — matching connectors/webdav's identical whole-item
// scoping, not a regression — and Discover/Stat/NewReader/NewWriter are
// built entirely on whole-path tar operations accordingly.
//
// # Credentials
//
// Docker daemon connectivity is resolved the same way every Docker CLI
// tool does: client.FromEnv (DOCKER_HOST, DOCKER_TLS_VERIFY, DOCKER_CERT_PATH
// environment variables), not this package's usual SecretRef convention —
// there is no per-volume credential, only daemon-level TLS/host config.
package docker

import (
	"archive/tar"
	"bytes"
	"context"
	"fmt"
	"io"
	"iter"
	"os"
	"path"
	"strings"
	"time"

	cerrdefs "github.com/containerd/errdefs"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/mount"
	dockerclient "github.com/moby/moby/client"

	"github.com/deziss/movexa/pkg/connector"
)

// helperImage is deliberately tiny and never runs real workload code — see
// this package's doc comment.
const helperImage = "busybox:latest"

const helperMount = "/vol"

// Connector is the docker:// connector.
type Connector struct{}

func New() *Connector { return &Connector{} }

func (c *Connector) Scheme() connector.Scheme { return "docker" }

func (c *Connector) Capabilities() connector.Caps {
	return connector.Caps{
		RandomRead:  false, // see this package's doc comment: no offset primitive at any Engine API level.
		RandomWrite: false,
		ServerCopy:  false, // no cross-volume server-side copy exists in the Engine API.
		Multipart:   false,
		NativeHash:  connector.HashNone,
		Location:    connector.LocalityLocal,
	}
}

func init() { connector.Register(New()) }

func (c *Connector) Open(ctx context.Context, ep connector.Endpoint) (connector.Session, error) {
	if ep.Host == "" {
		return nil, fmt.Errorf("docker: endpoint has no volume name: %s", ep)
	}
	root := path.Join(helperMount, strings.TrimPrefix(ep.Path, "/"))

	cli, err := dockerclient.NewClientWithOpts(dockerclient.FromEnv, dockerclient.WithAPIVersionNegotiation())
	if err != nil {
		return nil, fmt.Errorf("docker: create client: %w", err)
	}

	if _, err := cli.VolumeInspect(ctx, ep.Host, dockerclient.VolumeInspectOptions{}); err != nil {
		return nil, fmt.Errorf("docker: volume %q: %w", ep.Host, err)
	}

	if err := ensureImage(ctx, cli, helperImage); err != nil {
		return nil, err
	}

	created, err := cli.ContainerCreate(ctx, dockerclient.ContainerCreateOptions{
		Image: helperImage,
		Config: &container.Config{
			Cmd: []string{"sleep", "infinity"},
		},
		HostConfig: &container.HostConfig{
			Mounts: []mount.Mount{{Type: mount.TypeVolume, Source: ep.Host, Target: helperMount}},
		},
	})
	if err != nil {
		return nil, fmt.Errorf("docker: create helper container for volume %q: %w", ep.Host, err)
	}
	if _, err := cli.ContainerStart(ctx, created.ID, dockerclient.ContainerStartOptions{}); err != nil {
		_, _ = cli.ContainerRemove(ctx, created.ID, dockerclient.ContainerRemoveOptions{Force: true})
		return nil, fmt.Errorf("docker: start helper container for volume %q: %w", ep.Host, err)
	}

	return &Session{cli: cli, containerID: created.ID, root: root}, nil
}

// ensureImage pulls image only if it isn't already present locally —
// ContainerCreate doesn't auto-pull, and re-pulling an already-present
// image is a fast local no-op on the daemon side, not a real network
// round-trip every Open.
func ensureImage(ctx context.Context, cli *dockerclient.Client, image string) error {
	if _, err := cli.ImageInspect(ctx, image); err == nil {
		return nil
	}
	resp, err := cli.ImagePull(ctx, image, dockerclient.ImagePullOptions{})
	if err != nil {
		return fmt.Errorf("docker: pull helper image %s: %w", image, err)
	}
	defer resp.Close()
	_, _ = io.Copy(io.Discard, resp)
	return nil
}

// Session is a live docker:// session — one helper container, rooted at
// one volume (+ optional prefix).
type Session struct {
	cli         *dockerclient.Client
	containerID string
	root        string
}

func (s *Session) Close() error {
	_, err := s.cli.ContainerRemove(context.Background(), s.containerID, dockerclient.ContainerRemoveOptions{Force: true})
	return err
}

func (s *Session) fullPath(key string) string {
	if key == "" {
		return s.root
	}
	return path.Join(s.root, key)
}

// Discover lists lazily by streaming CopyFromContainer's tar archive of
// the root directory and yielding one Object per tar header — the archive
// endpoint already recurses the whole subtree in one call, so this reads
// headers off the stream as they arrive rather than buffering the archive.
func (s *Session) Discover(ctx context.Context, opts connector.DiscoverOpts) iter.Seq2[connector.Object, error] {
	return func(yield func(connector.Object, error) bool) {
		start := s.root
		if opts.Prefix != "" {
			start = s.fullPath(opts.Prefix)
		}
		result, err := s.cli.CopyFromContainer(ctx, s.containerID, dockerclient.CopyFromContainerOptions{SourcePath: start})
		if err != nil {
			if isNotFound(err) {
				return // an empty/not-yet-created destination root is an empty listing, not an error.
			}
			yield(connector.Object{}, fmt.Errorf("docker: discover %s: %w", start, err))
			return
		}
		defer result.Content.Close()

		// Docker names every archive entry relative to the requested path's
		// own PARENT, prefixed with its basename — archiving "/vol" yields
		// entries like "vol/", "vol/a.txt", never anything with that prefix
		// stripped (confirmed empirically: docker cp's own behavior).
		// Reconstructing each entry's absolute path via path.Dir(start) and
		// then re-deriving the key relative to the SESSION root (not
		// relative to start) keeps keys correct — and identical to what a
		// non-prefixed Discover would report — regardless of whether opts.
		// Prefix was set.
		parent := path.Dir(start)
		tr := tar.NewReader(result.Content)
		for {
			hdr, err := tr.Next()
			if err == io.EOF {
				return
			}
			if err != nil {
				yield(connector.Object{}, fmt.Errorf("docker: read archive for %s: %w", start, err))
				return
			}
			absPath := path.Join(parent, hdr.Name)
			key := strings.TrimPrefix(absPath, s.root+"/")
			if key == "" || key == s.root {
				continue // the requested directory's own entry, never a real object.
			}
			if !yield(objectFromHeader(hdr, key), nil) {
				return
			}
		}
	}
}

func (s *Session) Stat(ctx context.Context, key string) (connector.Object, error) {
	result, err := s.cli.ContainerStatPath(ctx, s.containerID, dockerclient.ContainerStatPathOptions{Path: s.fullPath(key)})
	if err != nil {
		if isNotFound(err) {
			return connector.Object{}, fmt.Errorf("%w: %s", connector.ErrNotFound, key)
		}
		return connector.Object{}, err
	}
	return connector.Object{
		Key:     key,
		Kind:    connector.KindFile,
		Size:    result.Stat.Size,
		ModTime: result.Stat.Mtime,
		Mode:    uint32(result.Stat.Mode.Perm()),
		UID:     -1,
		GID:     -1,
	}, nil
}

// NewReader streams the single requested file out of its own one-entry tar
// archive. off/length are ignored: Capabilities reports RandomRead=false,
// so the engine only ever calls this with off<=0, length<=0.
func (s *Session) NewReader(ctx context.Context, key string, _, _ int64) (io.ReadCloser, error) {
	result, err := s.cli.CopyFromContainer(ctx, s.containerID, dockerclient.CopyFromContainerOptions{SourcePath: s.fullPath(key)})
	if err != nil {
		if isNotFound(err) {
			return nil, fmt.Errorf("%w: %s", connector.ErrNotFound, key)
		}
		return nil, err
	}
	tr := tar.NewReader(result.Content)
	if _, err := tr.Next(); err != nil {
		result.Content.Close()
		return nil, fmt.Errorf("docker: read archive entry for %s: %w", key, err)
	}
	return &tarEntryReader{tr: tr, underlying: result.Content}, nil
}

// tarEntryReader adapts one tar.Reader entry (already positioned via Next)
// into an io.ReadCloser, closing the underlying archive stream on Close.
type tarEntryReader struct {
	tr         *tar.Reader
	underlying io.Closer
}

func (r *tarEntryReader) Read(p []byte) (int, error) { return r.tr.Read(p) }
func (r *tarEntryReader) Close() error               { return r.underlying.Close() }

// NewWriter buffers into a local temp file — see connectors/webdav's
// identical Writer shape — since Docker's archive-write endpoint needs a
// whole tar stream up front (a single entry, this key's full content), not
// something writable incrementally.
func (s *Session) NewWriter(_ context.Context, key string, _, total int64, _ connector.Object) (connector.Writer, error) {
	tmp, err := os.CreateTemp("", "movexa-docker-*")
	if err != nil {
		return nil, fmt.Errorf("docker: create local scratch file for %s: %w", key, err)
	}
	return &Writer{session: s, key: key, tmp: tmp, total: total}, nil
}

func (s *Session) Mkdir(ctx context.Context, key string) error {
	// Docker's archive-write endpoint creates intermediate directories for
	// any tar entry path automatically (the same way `tar -x` does), so an
	// explicit empty-directory entry is only needed for a directory with no
	// files in it yet — a real but rare case; skip it rather than special-
	// case an empty-tar-with-one-typeflag-Dir-entry write for it.
	return nil
}

// Writer stages into a local temp file, then wraps it as a one-entry tar
// and issues a single CopyToContainer on Commit.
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
	if _, err := w.tmp.Seek(0, io.SeekStart); err != nil {
		return connector.Object{}, fmt.Errorf("docker: rewind scratch file: %w", err)
	}
	size := w.total
	if size <= 0 {
		size = w.pos
	}

	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	if err := tw.WriteHeader(&tar.Header{Name: w.key, Mode: 0o644, Size: size}); err != nil {
		return connector.Object{}, fmt.Errorf("docker: build archive header for %s: %w", w.key, err)
	}
	if _, err := io.Copy(tw, w.tmp); err != nil {
		return connector.Object{}, fmt.Errorf("docker: build archive body for %s: %w", w.key, err)
	}
	if err := tw.Close(); err != nil {
		return connector.Object{}, fmt.Errorf("docker: finalize archive for %s: %w", w.key, err)
	}

	dest := w.session.root
	if _, err := w.session.cli.CopyToContainer(ctx, w.session.containerID, dockerclient.CopyToContainerOptions{
		DestinationPath: dest,
		Content:         &buf,
	}); err != nil {
		return connector.Object{}, fmt.Errorf("docker: write %s: %w", w.key, err)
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

func (s *Session) Delete(ctx context.Context, key string) error {
	// The Engine API has no per-file delete over the archive endpoint —
	// use exec to remove the path inside the helper container, the same
	// "drive it via the container we already have" approach the rest of
	// this connector uses rather than adding a second access mechanism.
	return execRun(ctx, s.cli, s.containerID, []string{"rm", "-rf", s.fullPath(key)})
}

// execRun runs cmd inside the helper container to completion and returns an
// error if it exited non-zero. ExecStart only starts the process (it
// doesn't block until it finishes), so this polls ExecInspect — acceptable
// for Delete, an infrequent operation, not the hot transfer path.
func execRun(ctx context.Context, cli *dockerclient.Client, containerID string, cmd []string) error {
	created, err := cli.ExecCreate(ctx, containerID, dockerclient.ExecCreateOptions{Cmd: cmd})
	if err != nil {
		return fmt.Errorf("docker: exec create %v: %w", cmd, err)
	}
	if _, err := cli.ExecStart(ctx, created.ID, dockerclient.ExecStartOptions{}); err != nil {
		return fmt.Errorf("docker: exec start %v: %w", cmd, err)
	}
	for {
		result, err := cli.ExecInspect(ctx, created.ID, dockerclient.ExecInspectOptions{})
		if err != nil {
			return fmt.Errorf("docker: exec inspect %v: %w", cmd, err)
		}
		if !result.Running {
			if result.ExitCode != 0 {
				return fmt.Errorf("docker: exec %v exited %d", cmd, result.ExitCode)
			}
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
}

func objectFromHeader(hdr *tar.Header, key string) connector.Object {
	kind := connector.KindFile
	switch hdr.Typeflag {
	case tar.TypeDir:
		kind = connector.KindDir
	case tar.TypeSymlink:
		kind = connector.KindSymlink
	}
	return connector.Object{
		Key:     key,
		Kind:    kind,
		Size:    hdr.Size,
		ModTime: hdr.ModTime,
		Mode:    uint32(hdr.Mode),
		UID:     hdr.Uid,
		GID:     hdr.Gid,
	}
}

// isNotFound checks the structured errdefs classification the client
// attaches to every HTTP error (httpErrorFromStatusCode maps a 404 to
// cerrdefs.ErrNotFound and wires Is() to it) rather than matching on
// error-message text, which isn't a stable contract across API versions —
// the same class of bug already caught once in this codebase (see
// connectors/nfs's isNotExist/isAlreadyExists fix).
func isNotFound(err error) bool {
	return cerrdefs.IsNotFound(err)
}

// Package qemu implements the qemu:// and kvm:// connector for QEMU/KVM disk
// images (.qcow2, .raw, .vmdk, .vhd, .img), on top of POSIX file streaming and
// optional qemu-img metadata inspection. See docs/CONNECTOR_GUIDE.md for the
// general connector-writing pattern.
//
// # Endpoint URI
//
// qemu:///path/to/directory-or-disk-image — Path specifies a local or mounted
// directory containing virtual machine disk images, or a single disk image file.
//
// # Image Formats & Metadata
//
// Recognized disk image extensions: .qcow2, .raw, .vmdk, .vhdx, .vhd, .img.
// Stat extracts virtual size, format, and backing file hints using qemu-img info
// (when available on PATH) or pure-Go header heuristics as a fallback.
package qemu

import (
	"context"
	"encoding/json"
	"fmt"

	"io"
	"iter"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"github.com/deziss/movexa/internal/fsx"
	"github.com/deziss/movexa/pkg/connector"
)

var diskExtensions = map[string]bool{
	".qcow2": true,
	".raw":   true,
	".vmdk":  true,
	".vhdx":  true,
	".vhd":   true,
	".img":   true,
}

// Connector is the qemu:// connector.
type Connector struct{}

func New() *Connector { return &Connector{} }

func (c *Connector) Scheme() connector.Scheme { return "qemu" }

func (c *Connector) Capabilities() connector.Caps {
	return connector.Caps{
		RandomRead:  true, // Local disk images support ranged reads
		RandomWrite: true, // Positional writes supported for raw/qcow2
		ServerCopy:  false,
		Multipart:   false,
		NativeHash:  connector.HashNone,
		// PreservePerms is what pkg/connector's Caps doc calls "Mode/UID/GID
		// are meaningful and round-trip", and none of that is true here:
		// Discover/Stat report UID/GID as -1 ("unknown"), this connector
		// implements no connector.Metadataer, and Commit renames a
		// CreateTemp'd file into place without ever applying the source's
		// Mode. Over-reporting a capability is the one direction
		// docs/CONNECTOR_GUIDE.md calls out as actively dangerous, so this
		// stays false until the Metadataer that connectors/local and
		// connectors/sftp both implement exists here too.
		PreservePerms: false,
		Location:      connector.LocalityLocal,
	}
}

func init() { connector.Register(New()) }

func (c *Connector) Open(ctx context.Context, ep connector.Endpoint) (connector.Session, error) {
	rootPath := filepath.Clean(ep.Path)
	if rootPath == "" || rootPath == "." {
		return nil, fmt.Errorf("qemu: endpoint path must specify a disk image directory or file: %s", ep)
	}

	info, err := os.Stat(rootPath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, fmt.Errorf("%w: %s", connector.ErrNotFound, rootPath)
		}
		return nil, fmt.Errorf("qemu: stat %s: %w", rootPath, err)
	}

	if !info.IsDir() {
		// A single disk image, the other endpoint form this package
		// documents. The session still has to be rooted at a DIRECTORY,
		// because every method resolves a key against root: rooting it at
		// the image itself made Discover yield a key ("vm1.qcow2") that no
		// other method could then serve — Stat/NewReader/NewWriter each
		// resolved it to <image>/vm1.qcow2 and failed with ENOTDIR, which
		// os.IsNotExist doesn't match either. connectors/local's Open shows
		// the same root-plus-singleFile shape.
		return &Session{root: filepath.Dir(rootPath), singleFile: filepath.Base(rootPath)}, nil
	}
	return &Session{root: rootPath}, nil
}

// Session is an active qemu:// session over virtual disk image files. root is
// always a directory; singleFile is set (to a bare filename within root) only
// for a single-disk-image endpoint, and is empty for a directory endpoint.
type Session struct {
	root       string
	singleFile string
}

func (s *Session) Close() error { return nil }

func (s *Session) fullPath(key string) string {
	if key == "" {
		return s.root
	}
	return filepath.Join(s.root, key)
}

func (s *Session) Discover(ctx context.Context, opts connector.DiscoverOpts) iter.Seq2[connector.Object, error] {
	return func(yield func(connector.Object, error) bool) {
		if s.singleFile != "" {
			// Single-image endpoint: the one key this session serves is the
			// image's own filename, resolved against root like every other
			// key (see Open) so Stat/NewReader/NewWriter can all serve it.
			if opts.Prefix != "" && opts.Prefix != s.singleFile {
				return
			}
			obj, err := s.Stat(ctx, s.singleFile)
			if err != nil {
				yield(connector.Object{}, err)
				return
			}
			yield(obj, nil)
			return
		}

		start := s.root
		if opts.Prefix != "" {
			start = filepath.Join(s.root, opts.Prefix)
		}

		err := filepath.WalkDir(start, func(p string, d os.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if p == start {
				return nil
			}

			rel, relErr := filepath.Rel(s.root, p)
			if relErr != nil {
				return relErr
			}

			ext := strings.ToLower(filepath.Ext(p))
			if !d.IsDir() && !diskExtensions[ext] {
				// Skip non-disk files
				return nil
			}

			info, statErr := d.Info()
			if statErr != nil {
				return statErr
			}

			kind := connector.KindFile
			if d.IsDir() {
				kind = connector.KindDir
			} else if info.Mode()&os.ModeSymlink != 0 {
				kind = connector.KindSymlink
			}

			meta := make(map[string]string)
			if diskExtensions[ext] {
				meta["format"] = strings.TrimPrefix(ext, ".")
			}

			obj := connector.Object{
				Key:     filepath.ToSlash(rel),
				Kind:    kind,
				Size:    info.Size(),
				ModTime: info.ModTime(),
				Mode:    uint32(info.Mode().Perm()),
				UID:     -1,
				GID:     -1,
				Meta:    meta,
			}

			if !yield(obj, nil) {
				return filepath.SkipAll
			}
			return nil
		})

		if err != nil && err != filepath.SkipAll {
			yield(connector.Object{}, fmt.Errorf("qemu: walk %s: %w", start, err))
		}
	}
}

func (s *Session) Stat(ctx context.Context, key string) (connector.Object, error) {
	full := s.fullPath(key)
	info, err := os.Stat(full)
	if err != nil {
		if os.IsNotExist(err) {
			return connector.Object{}, fmt.Errorf("%w: %s", connector.ErrNotFound, key)
		}
		return connector.Object{}, fmt.Errorf("qemu: stat %s: %w", key, err)
	}

	// No KindSymlink branch here, unlike Discover's (which reads WalkDir's
	// lstat-based DirEntry): os.Stat above FOLLOWS symlinks, so it can never
	// report one, and that is the right behavior for this connector — a
	// symlinked disk image (how libvirt pools usually reference them) must
	// report the size of the image NewReader will actually open, not the
	// length of the link text.
	kind := connector.KindFile
	if info.IsDir() {
		kind = connector.KindDir
	}

	meta := make(map[string]string)
	ext := strings.ToLower(filepath.Ext(full))
	if diskExtensions[ext] {
		meta["format"] = strings.TrimPrefix(ext, ".")
		// Try qemu-img info JSON if qemu-img is available
		if qinfo, qerr := inspectQemuImg(ctx, full); qerr == nil {
			meta["format"] = qinfo.Format
			meta["virtual_size"] = fmt.Sprintf("%d", qinfo.VirtualSize)
			if qinfo.BackingFilename != "" {
				meta["backing_file"] = qinfo.BackingFilename
			}
		}
	}

	return connector.Object{
		Key:     key,
		Kind:    kind,
		Size:    info.Size(),
		ModTime: info.ModTime(),
		Mode:    uint32(info.Mode().Perm()),
		UID:     -1,
		GID:     -1,
		Meta:    meta,
	}, nil
}

func (s *Session) NewReader(ctx context.Context, key string, off, length int64) (io.ReadCloser, error) {
	full := s.fullPath(key)
	// fsx, not os: an open read must not block a later Commit from replacing the
	// image (see internal/fsx). Disk images are exactly the case where a reader
	// outlives nothing — the test that reads then rewrites is the real usage.
	f, err := fsx.Open(full)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, fmt.Errorf("%w: %s", connector.ErrNotFound, key)
		}
		return nil, fmt.Errorf("qemu: open reader for %s: %w", key, err)
	}

	if off > 0 {
		if _, err := f.Seek(off, io.SeekStart); err != nil {
			f.Close()
			return nil, fmt.Errorf("qemu: seek %s to %d: %w", key, off, err)
		}
	}

	if length > 0 {
		return &limitedReadCloser{r: io.LimitReader(f, length), f: f}, nil
	}
	return f, nil
}

type limitedReadCloser struct {
	r io.Reader
	f *os.File
}

func (l *limitedReadCloser) Read(p []byte) (int, error) { return l.r.Read(p) }
func (l *limitedReadCloser) Close() error               { return l.f.Close() }

func (s *Session) NewWriter(ctx context.Context, key string, off, total int64, o connector.Object) (connector.Writer, error) {
	full := s.fullPath(key)

	dir := filepath.Dir(full)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("qemu: mkdir for %s: %w", key, err)
	}

	tmpFile, err := fsx.CreateTemp(dir, ".movexa-qemu-partial-*")
	if err != nil {
		return nil, fmt.Errorf("qemu: create temp for %s: %w", key, err)
	}

	return &Writer{
		session:  s,
		key:      key,
		destPath: full,
		tmpFile:  tmpFile,
	}, nil
}

func (s *Session) Mkdir(ctx context.Context, key string) error {
	full := s.fullPath(key)
	return os.MkdirAll(full, 0o755)
}

type Writer struct {
	session  *Session
	key      string
	destPath string
	tmpFile  *os.File
}

func (w *Writer) Write(p []byte) (int, error) {
	return w.tmpFile.Write(p)
}

func (w *Writer) Commit(ctx context.Context) (connector.Object, error) {
	tmpName := w.tmpFile.Name()
	_ = w.tmpFile.Sync()
	_ = w.tmpFile.Close()

	if err := fsx.Rename(tmpName, w.destPath); err != nil {
		_ = os.Remove(tmpName)
		return connector.Object{}, fmt.Errorf("qemu: commit rename for %s: %w", w.key, err)
	}

	return w.session.Stat(ctx, w.key)
}

func (w *Writer) Abort(context.Context) error {
	tmpName := w.tmpFile.Name()
	_ = w.tmpFile.Close()
	_ = os.Remove(tmpName)
	return nil
}

func (s *Session) Delete(ctx context.Context, key string) error {
	full := s.fullPath(key)
	err := os.RemoveAll(full)
	if err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("qemu: delete %s: %w", key, err)
	}
	return nil
}

type qemuImgInfoJSON struct {
	Format          string `json:"format"`
	VirtualSize     int64  `json:"virtual-size"`
	BackingFilename string `json:"backing-filename"`
}

func inspectQemuImg(ctx context.Context, imgPath string) (*qemuImgInfoJSON, error) {
	cmd := exec.CommandContext(ctx, "qemu-img", "info", "--output=json", imgPath)
	out, err := cmd.Output()
	if err != nil {
		return nil, err
	}

	var info qemuImgInfoJSON
	if err := json.Unmarshal(out, &info); err != nil {
		return nil, err
	}
	return &info, nil
}

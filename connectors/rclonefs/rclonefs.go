// Package rclonefs is the shared adapter Phase 3's cloud connectors
// (connectors/azureblob, connectors/gcs, and later connectors/drive,
// connectors/dropbox, connectors/onedrive) build on: it wraps any rclone
// (github.com/rclone/rclone) fs.Fs behind Movexa's frozen
// pkg/connector.Session/Writer/Copier contract, so each cloud connector only
// has to know how to construct the right rclone backend, not how to bridge
// rclone's own shape to Movexa's.
//
// # Why one adapter instead of five connectors each hand-rolling this
//
// rclone's backends all share the same fs.Fs/fs.Object interfaces
// (fs/types.go) and the same optional-capability pattern
// (fs.Features().Copy, PutStreamer, ...) Movexa's own connector.Session
// already uses for its optional interfaces — the bridging code (Discover,
// ranged reads, the Writer/Commit shape, server-side copy) is identical
// regardless of which cloud is on the other end. Only constructing the
// concrete fs.Fs (which backend package, which config keys) is
// connector-specific, and that stays in each thin connectors/<scheme>
// package.
//
// # Integration point: each backend's own NewFs, not rclone's global config
//
// Every rclone backend exports an identical constructor:
//
//	func NewFs(ctx context.Context, name, root string, m configmap.Mapper) (fs.Fs, error)
//
// Calling this directly — instead of fs.NewFs("remote:path"), which routes
// through rclone's on-disk rclone.conf/global registry — means Movexa never
// touches rclone's own config file. configmap.Mapper (fs/config/configmap)
// is a two-method interface (Get/Set); each connectors/<scheme> package
// supplies its own Mapper backed by Movexa's own Endpoint.Params /
// connector_config, not rclone's.
//
// # Writer/Commit vs. Put: the one real impedance mismatch
//
// Movexa's connector.Writer is io.Writer plus an explicit Commit — the
// engine calls Write (or WriteAt) some number of times, then Commit exactly
// once. rclone's write path is Fs.Put(ctx, io.Reader, ObjectInfo, ...),
// which wants the entire content as one io.Reader up front and returns
// (object, error) as a single call — there's no "start writing, finish
// later" shape on rclone's side. NewWriter bridges this with io.Pipe: it
// starts a goroutine immediately blocked in Put(ctx, pipeReader, ...);
// each Write feeds the pipe's writer half; Commit closes the pipe writer
// (signaling EOF to Put) and waits for that goroutine's Put result; Abort
// closes the pipe with an error so Put fails and returns quickly, best
// effort (whatever partial object a half-finished Put leaves behind is
// this backend's problem to garbage-collect, same as any other connector's
// Abort).
//
// # Capabilities this adapter can honestly claim
//
// RandomRead is true (fs.RangeOption maps directly to Movexa's
// NewReader(off, length)). RandomWrite is always false — rclone has no
// positional-write equivalent, so a chunked item transfers via sequential
// Write calls into the Put pipe, same as connectors/webdav and
// connectors/ftp. Multipart is always false too — rclone doesn't expose a
// resumable-multipart API uniformly across backends, so there is no
// connector.MultipartResumer here; resume for these connectors means
// whole-item re-transfer, an honest scoping choice matching webdav/ftp's
// precedent, not a regression from S3's finer-grained resume.
package rclonefs

import (
	"context"
	"errors"
	"fmt"
	"io"
	"iter"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/config/configmap"
	"github.com/rclone/rclone/fs/hash"
	"github.com/rclone/rclone/fs/object"
	"github.com/rclone/rclone/fs/walk"

	"github.com/deziss/movexa/pkg/connector"
)

// NewMapper builds a configmap.Mapper for backendName (e.g. "azureblob")
// out of explicit values only — no rclone.conf, no environment-derived
// rclone flags, no config-file Setter. This exists because calling a
// backend's NewFs directly (rclonefs's whole point — see the package doc
// comment) skips the layering rclone's own fs.NewFs/fs.ConfigMap normally
// does, and that layering isn't purely cosmetic: several backends have
// required-looking numeric options (chunk_size, upload_cutoff, ...) that
// are only valid because a Default gets filled in — without it, the
// backend's own Config validation rejects an explicitly-empty/zero value
// (discovered the hard way: azureblob's NewFs failed "chunk size: 0 is
// less than 1" against a bare configmap.Simple with no chunk_size key at
// all). fs.ConfigMap itself would work but unconditionally registers a
// disk-config-file Setter even when configName is "" — this reimplements
// just the safe, in-memory half of it: explicit values first, each
// Option's own registered Default as the fallback, via fs.Find(backendName)
// and each *fs.Option's own String() (which stringifies whatever rclone's
// own Option.Default is, already formatted the way that Option's own
// parser expects — fs.SizeSuffix, bool, int, etc. all round-trip through
// this correctly, exactly like rclone's own regInfoValues Getter does).
//
// The returned Mapper's Set writes back into explicit itself (a plain map,
// mutated in place) — so a value written by, say, an OAuth token refresh
// (connectors/drive et al., a later Phase 3 step) is visible to subsequent
// Get calls within the same process, and callers that need that write to
// outlive the process (persisting a refreshed token) pass their own
// additional configmap.Setter via extraSetters, chained after the in-memory
// one.
func NewMapper(backendName string, explicit configmap.Simple, extraSetters ...configmap.Setter) (configmap.Mapper, error) {
	ri, err := fs.Find(backendName)
	if err != nil {
		return nil, fmt.Errorf("rclonefs: unknown backend %q: %w", backendName, err)
	}
	m := configmap.New()
	m.AddGetter(explicit, configmap.PriorityNormal)
	m.AddGetter(defaultsGetter{ri.Options}, configmap.PriorityDefault)
	m.AddSetter(explicit)
	for _, s := range extraSetters {
		m.AddSetter(s)
	}
	return m, nil
}

// defaultsGetter reports each Option's own registered Default, exactly the
// way rclone's own (unexported) regInfoValues Getter does for the
// useDefault=true case.
type defaultsGetter struct{ options fs.Options }

func (d defaultsGetter) Get(key string) (string, bool) {
	opt := d.options.Get(key)
	if opt == nil {
		return "", false
	}
	return opt.String(), true
}

// Session wraps one rclone fs.Fs, rooted wherever that Fs was constructed
// (root is baked into the Fs itself at NewFs time — see each
// connectors/<scheme> package's Open).
type Session struct {
	fs fs.Fs
}

// New wraps f as a connector.Session. f is expected to already be rooted at
// the endpoint's path (the root argument passed to the backend's own NewFs).
func New(f fs.Fs) *Session { return &Session{fs: f} }

// Fs exposes the wrapped rclone filesystem — used by Capabilities helpers
// and by CanCopyFrom's same-backend-type check below.
func (s *Session) Fs() fs.Fs { return s.fs }

func (s *Session) Close() error { return nil } // rclone fs.Fs has no explicit close.

// Discover lists lazily via rclone's fs/walk.ListR, which itself paginates
// underneath whatever native listing API the backend has — a goroutine
// feeds entries onto a channel so the iterator can stop the underlying walk
// (via ctx cancellation) as soon as the consumer stops ranging, same
// contract every other connector's Discover already honors.
func (s *Session) Discover(ctx context.Context, opts connector.DiscoverOpts) iter.Seq2[connector.Object, error] {
	return func(yield func(connector.Object, error) bool) {
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()

		type result struct {
			obj connector.Object
			err error
		}
		results := make(chan result)
		done := make(chan struct{})

		go func() {
			defer close(results)
			err := walk.ListR(ctx, s.fs, opts.Prefix, false, -1, walk.ListObjects, func(entries fs.DirEntries) error {
				for _, entry := range entries {
					obj, ok := entry.(fs.Object)
					if !ok {
						continue // directories surface implicitly via object key prefixes in a flat cloud namespace.
					}
					select {
					case results <- result{obj: objectFromFsObject(obj)}:
					case <-done:
						return context.Canceled
					}
				}
				return nil
			})
			if err != nil && !errors.Is(err, context.Canceled) {
				select {
				case results <- result{err: err}:
				case <-done:
				}
			}
		}()

		defer close(done)
		for r := range results {
			if !yield(r.obj, r.err) {
				return
			}
			if r.err != nil {
				return
			}
		}

		if !opts.Recursive {
			// walk.ListR always recurses; a non-recursive Discover only ever
			// asked this connector for one level deep in practice (the engine's
			// own callers pass Recursive:true for real transfers) — this
			// adapter still only ever gets used with Recursive:true today, so
			// filtering isn't implemented; revisit if a non-recursive caller
			// appears.
			_ = opts.Recursive
		}
	}
}

// Stat returns metadata for a single key. rclone reports a directory-shaped
// remote as fs.ErrorIsDir from NewObject; Movexa's Object model has no
// separate "stat a directory" call, so that case is reported as a
// zero-size KindDir descriptor rather than an error.
func (s *Session) Stat(ctx context.Context, key string) (connector.Object, error) {
	obj, err := s.fs.NewObject(ctx, key)
	if err != nil {
		if errors.Is(err, fs.ErrorIsDir) {
			return connector.Object{Key: key, Kind: connector.KindDir, UID: -1, GID: -1}, nil
		}
		if errors.Is(err, fs.ErrorObjectNotFound) {
			return connector.Object{}, fmt.Errorf("%w: %s", connector.ErrNotFound, key)
		}
		return connector.Object{}, err
	}
	return objectFromFsObject(obj), nil
}

// NewReader opens a ranged read via fs.RangeOption, which every target
// backend implements as a real HTTP Range request — no whole-object
// download-then-slice. off<=0 && length<=0 means "whole object", matching
// every other connector's NewReader convention.
func (s *Session) NewReader(ctx context.Context, key string, off, length int64) (io.ReadCloser, error) {
	obj, err := s.fs.NewObject(ctx, key)
	if err != nil {
		if errors.Is(err, fs.ErrorObjectNotFound) {
			return nil, fmt.Errorf("%w: %s", connector.ErrNotFound, key)
		}
		return nil, err
	}
	if off <= 0 && length <= 0 {
		return obj.Open(ctx)
	}
	return obj.Open(ctx, &fs.RangeOption{Start: off, End: off + length - 1})
}

// NewWriter starts the Put-via-io.Pipe bridge described in the package doc
// comment. total<=0 (unknown size) is passed through to Put as Size()==-1;
// backends implementing fs.PutStreamer handle that natively, others may
// reject an unknown size — same tradeoff rclone itself has.
func (s *Session) NewWriter(ctx context.Context, key string, _, total int64, o connector.Object) (connector.Writer, error) {
	pr, pw := io.Pipe()
	w := &Writer{pw: pw, done: make(chan struct{})}

	modTime := o.ModTime
	if modTime.IsZero() {
		modTime = time.Now()
	}
	src := object.NewStaticObjectInfo(key, modTime, total, true, nil, nil)

	go func() {
		defer close(w.done)
		w.result, w.err = s.fs.Put(ctx, pr, src)
	}()

	return w, nil
}

func (s *Session) Mkdir(ctx context.Context, key string) error {
	return s.fs.Mkdir(ctx, key)
}

// Writer bridges Movexa's Write-then-Commit shape onto rclone's
// Put(ctx, io.Reader, ObjectInfo) — see the package doc comment.
type Writer struct {
	pw     *io.PipeWriter
	done   chan struct{}
	result fs.Object
	err    error
}

func (w *Writer) Write(p []byte) (int, error) { return w.pw.Write(p) }

func (w *Writer) Commit(context.Context) (connector.Object, error) {
	if err := w.pw.Close(); err != nil {
		return connector.Object{}, fmt.Errorf("rclonefs: close write pipe: %w", err)
	}
	<-w.done
	if w.err != nil {
		return connector.Object{}, fmt.Errorf("rclonefs: put: %w", w.err)
	}
	return objectFromFsObject(w.result), nil
}

func (w *Writer) Abort(context.Context) error {
	_ = w.pw.CloseWithError(errors.New("rclonefs: write aborted"))
	<-w.done
	return nil
}

// --- optional interfaces -------------------------------------------------

func (s *Session) Delete(ctx context.Context, key string) error {
	obj, err := s.fs.NewObject(ctx, key)
	if err != nil {
		if errors.Is(err, fs.ErrorObjectNotFound) {
			return fmt.Errorf("%w: %s", connector.ErrNotFound, key)
		}
		return err
	}
	return obj.Remove(ctx)
}

// CanCopyFrom reports true only when src wraps the same concrete rclone
// backend type as this session AND that backend actually implements
// fs.Copier — matching each backend's own internal same-type assertion
// (every target backend's Copy type-asserts its fs.Object argument back to
// its own package's concrete Object type and returns fs.ErrorCantCopy on
// mismatch), so reporting anything looser here would just surface as that
// error at CopyFrom instead of a clean "fall back to a normal transfer"
// decision by the engine.
func (s *Session) CanCopyFrom(src connector.Session) bool {
	srcSess, ok := src.(*Session)
	if !ok {
		return false
	}
	if s.fs.Features().Copy == nil {
		return false
	}
	return sameBackendType(srcSess.fs, s.fs)
}

func (s *Session) CopyFrom(ctx context.Context, src connector.Session, srcKey, dstKey string, _ connector.Object) (connector.Object, error) {
	srcSess, ok := src.(*Session)
	if !ok {
		return connector.Object{}, fmt.Errorf("%w: CopyFrom source is not an rclonefs session", connector.ErrNotSupported)
	}
	copy := s.fs.Features().Copy
	if copy == nil {
		return connector.Object{}, fmt.Errorf("%w: destination backend has no server-side copy", connector.ErrNotSupported)
	}
	srcObj, err := srcSess.fs.NewObject(ctx, srcKey)
	if err != nil {
		return connector.Object{}, err
	}
	dstObj, err := copy(ctx, srcObj, dstKey)
	if err != nil {
		return connector.Object{}, fmt.Errorf("rclonefs: server-side copy %s -> %s: %w", srcKey, dstKey, err)
	}
	return objectFromFsObject(dstObj), nil
}

// CapsFor computes connector.Caps for a freshly-constructed f — shared by
// every connectors/<scheme> package's Capabilities() so the
// RandomWrite/Multipart=false reasoning above lives in exactly one place.
func CapsFor(f fs.Fs) connector.Caps {
	return connector.Caps{
		RandomRead:  true,
		RandomWrite: false,
		ServerCopy:  f.Features().Copy != nil,
		Multipart:   false,
		NativeHash:  nativeHash(f.Hashes()),
		Location:    connector.LocalityCloud,
	}
}

func nativeHash(set hash.Set) connector.HashAlgo {
	switch {
	case set.Contains(hash.MD5):
		return connector.HashMD5
	case set.Contains(hash.CRC32):
		return connector.HashCRC32C
	default:
		return connector.HashNone
	}
}

// sameBackendType compares concrete rclone Fs types via a cheap interface
// assertion round-trip: both backend-specific fs.Fs implementations are
// distinct named struct types per package, so a type switch on one
// concrete instance against the other's dynamic type is exactly the "same
// backend" check we want without importing every backend package by name
// here (rclonefs must stay backend-agnostic — see the package doc comment).
func sameBackendType(a, b fs.Fs) bool {
	return fmt.Sprintf("%T", a) == fmt.Sprintf("%T", b)
}

func objectFromFsObject(o fs.Object) connector.Object {
	return connector.Object{
		Key:     o.Remote(),
		Kind:    connector.KindFile,
		Size:    o.Size(),
		ModTime: o.ModTime(context.Background()),
		UID:     -1,
		GID:     -1,
	}
}

// rclonefs_test.go covers the adapter every Phase 3 cloud connector
// (azureblob, gcs, drive, dropbox, onedrive) is a thin wrapper over, so a bug
// here is a bug in five connectors at once. It needs no network, no emulator
// and no rclone.conf: rclone ships an in-memory backend
// (github.com/rclone/rclone/backend/memory) reached through exactly the
// NewMapper-then-backend-NewFs path connectors/azureblob and connectors/gcs
// use, and the one case a real backend can't produce on demand — a Put that
// fails before reading a single byte — is covered by the minimal fs.Fs stub
// at the bottom of this file.
package rclonefs

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"iter"
	"runtime"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rclone/rclone/backend/memory"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/config/configmap"
	"github.com/rclone/rclone/fs/hash"

	"github.com/deziss/movexa/pkg/connector"
)

// --- happy path ----------------------------------------------------------

func TestWriterCommitReaderRoundTrip(t *testing.T) {
	t.Parallel()

	modTime := time.Date(2026, 8, 19, 12, 30, 0, 0, time.UTC)
	big := bytes.Repeat([]byte("movexa-rclonefs-"), 4096) // 64 KiB, several pipe writes deep.

	tests := []struct {
		name    string
		key     string
		payload []byte
		chunks  int // number of Write calls the payload is split across (0 = none at all).
	}{
		{name: "single write", key: "hello.txt", payload: []byte("hello movexa"), chunks: 1},
		{name: "many writes", key: "nested/dir/data.bin", payload: big, chunks: 7},
		{name: "empty object, no writes", key: "empty.bin", payload: nil, chunks: 0},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			sess := newMemorySession(t)

			w, err := sess.NewWriter(ctx, tc.key, 0, int64(len(tc.payload)), connector.Object{ModTime: modTime})
			if err != nil {
				t.Fatalf("NewWriter(%q): %v", tc.key, err)
			}
			for chunk := range slicesOfN(tc.payload, tc.chunks) {
				n, werr := w.Write(chunk)
				if werr != nil {
					t.Fatalf("Write: %v", werr)
				}
				if n != len(chunk) {
					t.Fatalf("Write wrote %d bytes, want %d", n, len(chunk))
				}
			}

			got, err := w.Commit(ctx)
			if err != nil {
				t.Fatalf("Commit: %v", err)
			}
			if got.Key != tc.key {
				t.Errorf("Commit key = %q, want %q", got.Key, tc.key)
			}
			if got.Size != int64(len(tc.payload)) {
				t.Errorf("Commit size = %d, want %d", got.Size, len(tc.payload))
			}
			if !got.ModTime.Equal(modTime) {
				t.Errorf("Commit modtime = %s, want %s", got.ModTime, modTime)
			}
			if got.Kind != connector.KindFile {
				t.Errorf("Commit kind = %s, want file", got.Kind)
			}

			st, err := sess.Stat(ctx, tc.key)
			if err != nil {
				t.Fatalf("Stat(%q): %v", tc.key, err)
			}
			if st.Size != int64(len(tc.payload)) {
				t.Errorf("Stat size = %d, want %d", st.Size, len(tc.payload))
			}

			rc, err := sess.NewReader(ctx, tc.key, 0, 0)
			if err != nil {
				t.Fatalf("NewReader(%q): %v", tc.key, err)
			}
			defer rc.Close()
			readBack, err := io.ReadAll(rc)
			if err != nil {
				t.Fatalf("ReadAll: %v", err)
			}
			if !bytes.Equal(readBack, tc.payload) {
				t.Errorf("round-tripped %d bytes, want %d (equal=%v)", len(readBack), len(tc.payload), bytes.Equal(readBack, tc.payload))
			}
		})
	}
}

func TestSessionNotFoundClassification(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	sess := newMemorySession(t)
	writeObject(t, sess, "present.txt", []byte("x")) // also creates the bucket.

	if _, err := sess.Stat(ctx, "absent.txt"); !errors.Is(err, connector.ErrNotFound) {
		t.Errorf("Stat of missing key: err = %v, want connector.ErrNotFound", err)
	}
	if _, err := sess.NewReader(ctx, "absent.txt", 0, 0); !errors.Is(err, connector.ErrNotFound) {
		t.Errorf("NewReader of missing key: err = %v, want connector.ErrNotFound", err)
	}
}

// --- bug 1 regression: a failed Put must never wedge the caller -----------

// TestWriterSurfacesPutFailureWithoutBlocking pins the deadlock that shipped:
// NewWriter handed the io.Pipe's READ half to Fs.Put and nothing ever closed
// it. rclone leaves that reader to its caller, and real backends return from
// Put before reading anything (azureblob's Object.Update refusing an
// archive-tier blob, a "failed to prepare upload" out of mkdirParent, drive's
// Put failing its NewObject pre-check) — so the next Writer.Write blocked
// inside io.Pipe.Write forever, with no reader left to drain the pipe and no
// context cancellation able to interrupt it. The transfer worker hung, Commit
// was never reached, and the provider's real error was never surfaced.
//
// Every step below runs under its own deadline: a regression must fail this
// test, not hang the whole `go test` run.
func TestWriterSurfacesPutFailureWithoutBlocking(t *testing.T) {
	t.Parallel()

	putErr := errors.New("simulated 403: this request is not authorized to perform this operation")

	tests := []struct {
		name           string
		readBeforeFail int64 // bytes Put consumes before returning the error.
		writes         int   // Write calls the caller attempts before committing.
	}{
		{name: "put fails without reading a byte", readBeforeFail: 0, writes: 3},
		{name: "put fails midway through the stream", readBeforeFail: 32, writes: 3},
		{name: "caller commits without writing anything", readBeforeFail: 0, writes: 0},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			f := newFailingPutFs(putErr, tc.readBeforeFail)
			sess := New(f)

			w, err := sess.NewWriter(ctx, "doomed.bin", 0, 4096, connector.Object{})
			if err != nil {
				t.Fatalf("NewWriter: %v", err)
			}

			payload := bytes.Repeat([]byte("a"), 4096)
			var writeErr error
			sawWriteErr := false
			for i := range tc.writes {
				werr := underDeadline(t, 15*time.Second, fmt.Sprintf("Write #%d", i+1), func() error {
					_, e := w.Write(payload)
					return e
				})
				if werr != nil {
					writeErr, sawWriteErr = werr, true
					break
				}
			}

			if tc.writes > 0 {
				if !sawWriteErr {
					t.Fatalf("after %d Write calls into a failing Put, no Write returned an error", tc.writes)
				}
				if !errors.Is(writeErr, putErr) {
					t.Errorf("Write error = %v, want it to wrap the Put error %v", writeErr, putErr)
				}
			}

			// Commit must report the same failure rather than a bare
			// closed-pipe error, and must not block either.
			commitErr := underDeadline(t, 15*time.Second, "Commit", func() error {
				_, e := w.Commit(ctx)
				return e
			})
			if commitErr == nil {
				t.Fatal("Commit succeeded even though Put failed")
			}
			if !errors.Is(commitErr, putErr) {
				t.Errorf("Commit error = %v, want it to wrap the Put error %v", commitErr, putErr)
			}

			// Abort is the engine's cleanup path on this failure; it must
			// return promptly too.
			if abortErr := underDeadline(t, 15*time.Second, "Abort", func() error { return w.Abort(ctx) }); abortErr != nil {
				t.Errorf("Abort after a failed Put: %v", abortErr)
			}
		})
	}
}

// TestWriterAbortLeavesNothingVisible covers the other half of the pipe
// bridge, against a real backend: the caller gives up part-way (engine-side
// error, cancelled run) and calls Abort. Abort must end the in-flight Put
// promptly (it waits for that goroutine), publish nothing under the key, and
// leave a dead Writer whose later Write reports an error instead of blocking.
func TestWriterAbortLeavesNothingVisible(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	sess := newMemorySession(t)
	writeObject(t, sess, "keeper.txt", []byte("keep me")) // also creates the bucket.

	w, err := sess.NewWriter(ctx, "aborted.bin", 0, 4096, connector.Object{})
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	if _, err := w.Write(bytes.Repeat([]byte("b"), 1024)); err != nil {
		t.Fatalf("Write: %v", err)
	}
	if abortErr := underDeadline(t, 15*time.Second, "Abort", func() error { return w.Abort(ctx) }); abortErr != nil {
		t.Errorf("Abort: %v", abortErr)
	}

	if _, err := sess.Stat(ctx, "aborted.bin"); !errors.Is(err, connector.ErrNotFound) {
		t.Errorf("after Abort, Stat err = %v, want connector.ErrNotFound (a partial object became visible)", err)
	}
	if _, err := sess.Stat(ctx, "keeper.txt"); err != nil {
		t.Errorf("Abort disturbed an unrelated object: %v", err)
	}

	lateErr := underDeadline(t, 15*time.Second, "Write after Abort", func() error {
		_, e := w.Write([]byte("late"))
		return e
	})
	if lateErr == nil {
		t.Error("Write after Abort returned nil, want an error")
	}
}

// --- bug 2 regression: Discover must honor opts.Recursive ----------------

// TestDiscoverRecursive pins the Recursive:false behavior this adapter used to
// ignore outright (it always called walk.ListR fully recursively, so
// `movexa ls azureblob://container` printed every key at every depth).
// Non-recursive listing here matches connectors/s3 (delimiter -> common
// prefixes as KindDir) and connectors/local (one level, no descent).
func TestDiscoverRecursive(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	sess := newMemorySession(t)
	for _, key := range []string{"a.txt", "dir/b.txt", "dir/sub/c.txt", "dir/sub/deep/d.txt"} {
		writeObject(t, sess, key, []byte(key))
	}

	tests := []struct {
		name string
		opts connector.DiscoverOpts
		want []discovered
	}{
		{
			name: "recursive from root walks every depth, objects only",
			opts: connector.DiscoverOpts{Recursive: true},
			want: []discovered{
				{"a.txt", connector.KindFile},
				{"dir/b.txt", connector.KindFile},
				{"dir/sub/c.txt", connector.KindFile},
				{"dir/sub/deep/d.txt", connector.KindFile},
			},
		},
		{
			name: "non-recursive from root stops at one level",
			opts: connector.DiscoverOpts{Recursive: false},
			want: []discovered{
				{"a.txt", connector.KindFile},
				{"dir", connector.KindDir},
			},
		},
		{
			name: "non-recursive under a prefix stops at one level",
			opts: connector.DiscoverOpts{Prefix: "dir", Recursive: false},
			want: []discovered{
				{"dir/b.txt", connector.KindFile},
				{"dir/sub", connector.KindDir},
			},
		},
		{
			name: "recursive under a prefix walks the whole subtree",
			opts: connector.DiscoverOpts{Prefix: "dir", Recursive: true},
			want: []discovered{
				{"dir/b.txt", connector.KindFile},
				{"dir/sub/c.txt", connector.KindFile},
				{"dir/sub/deep/d.txt", connector.KindFile},
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := collectDiscover(t, sess.Discover(ctx, tc.opts))
			if !slices.Equal(got, tc.want) {
				t.Errorf("Discover(%+v):\n got %v\nwant %v", tc.opts, got, tc.want)
			}
		})
	}
}

// TestDiscoverStopsEarly locks in the iterator bridge's early-break behavior:
// breaking out of the range must stop the underlying walk and leave no
// goroutine behind, for both the recursive and the (new) bounded listing path.
func TestDiscoverStopsEarly(t *testing.T) {
	ctx := context.Background()
	sess := newMemorySession(t)
	const dirs = 64
	for i := range dirs {
		writeObject(t, sess, fmt.Sprintf("dir%02d/obj.bin", i), []byte("x"))
	}

	// Warm-up: rclone's walk/accounting machinery allocates some long-lived
	// state on first use. Drain one full listing first so the goroutine
	// baseline below reflects only the listing under test.
	for range sess.Discover(ctx, connector.DiscoverOpts{Recursive: true}) { //nolint:revive // draining on purpose
	}

	for _, recursive := range []bool{true, false} {
		t.Run(fmt.Sprintf("recursive=%v", recursive), func(t *testing.T) {
			baseline := runtime.NumGoroutine()

			seen := 0
			var iterErr error
			for obj, err := range sess.Discover(ctx, connector.DiscoverOpts{Recursive: recursive}) {
				if err != nil {
					iterErr = err
					break
				}
				if obj.Key == "" {
					iterErr = errors.New("discovered an entry with an empty key")
				}
				seen++
				break // the whole point: abandon the listing after one entry.
			}
			if iterErr != nil {
				t.Fatalf("Discover: %v", iterErr)
			}
			if seen != 1 {
				t.Fatalf("consumed %d entries before breaking, want 1", seen)
			}

			// The Discover goroutine may still be unwinding when the iterator
			// returns, so give it a bounded moment to finish before deciding
			// it leaked.
			deadline := time.Now().Add(10 * time.Second)
			for runtime.NumGoroutine() > baseline && time.Now().Before(deadline) {
				time.Sleep(10 * time.Millisecond)
			}
			if got := runtime.NumGoroutine(); got > baseline {
				t.Errorf("goroutines after an early break: %d, baseline %d — the listing goroutine leaked", got, baseline)
			}
		})
	}
}

// --- bug 3 regression: off>0 with length<=0 means "to EOF" ---------------

// TestNewReaderRanges pins all three off/length forms
// connectors/local and connectors/s3 implement. The middle one used to build
// fs.RangeOption{Start: off, End: off-1} — an inverted "bytes=100-99" range,
// which is a 416 on the gcs/drive/dropbox/onedrive paths and (as here) a
// zero-length read on any backend that decodes the range locally.
func TestNewReaderRanges(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	sess := newMemorySession(t)

	payload := make([]byte, 512)
	for i := range payload {
		payload[i] = byte(i % 251)
	}
	writeObject(t, sess, "ranged.bin", payload)

	tests := []struct {
		name   string
		off    int64
		length int64
		want   []byte
	}{
		{name: "whole object", off: 0, length: 0, want: payload},
		{name: "explicit range", off: 100, length: 50, want: payload[100:150]},
		{name: "range from zero", off: 0, length: 16, want: payload[:16]},
		{name: "off to EOF", off: 100, length: 0, want: payload[100:]},
		{name: "off to EOF, last byte", off: 511, length: 0, want: payload[511:]},
		{name: "off to EOF with negative length", off: 256, length: -1, want: payload[256:]},
		{name: "negative off is the start of the object", off: -1, length: 0, want: payload},
		{name: "length past EOF is clamped", off: 500, length: 4096, want: payload[500:]},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			rc, err := sess.NewReader(ctx, "ranged.bin", tc.off, tc.length)
			if err != nil {
				t.Fatalf("NewReader(off=%d, length=%d): %v", tc.off, tc.length, err)
			}
			defer rc.Close()
			got, err := io.ReadAll(rc)
			if err != nil {
				t.Fatalf("ReadAll: %v", err)
			}
			if !bytes.Equal(got, tc.want) {
				t.Errorf("NewReader(off=%d, length=%d) read %d bytes, want %d", tc.off, tc.length, len(got), len(tc.want))
			}
		})
	}
}

// --- helpers -------------------------------------------------------------

var memBucketSeq atomic.Uint64

// newMemorySession builds a Session over rclone's in-memory backend through
// exactly the path connectors/azureblob and connectors/gcs use for a real
// cloud: NewMapper for the config (explicit values over each Option's own
// registered Default), then the backend package's own NewFs. No rclone.conf,
// no network, no emulator.
//
// The memory backend's object store is a package-level global that outlives
// any single Fs ("the object storage is persistent" — backend/memory), so each
// session gets its own generated bucket to stay isolated from every other test
// in this file, parallel or not.
func newMemorySession(t *testing.T) *Session {
	t.Helper()
	m, err := NewMapper("memory", configmap.Simple{})
	if err != nil {
		t.Fatalf("NewMapper(memory): %v", err)
	}
	bucket := fmt.Sprintf("movexa-test-%d", memBucketSeq.Add(1))
	f, err := memory.NewFs(context.Background(), "movexa-memory", bucket, m)
	if err != nil {
		t.Fatalf("memory.NewFs(%q): %v", bucket, err)
	}
	return New(f)
}

// writeObject seeds one object through the Session's own Writer path (which
// also creates the memory bucket on first use).
func writeObject(t *testing.T, s *Session, key string, data []byte) {
	t.Helper()
	ctx := context.Background()
	w, err := s.NewWriter(ctx, key, 0, int64(len(data)), connector.Object{})
	if err != nil {
		t.Fatalf("NewWriter(%q): %v", key, err)
	}
	if len(data) > 0 {
		if _, err := w.Write(data); err != nil {
			t.Fatalf("Write(%q): %v", key, err)
		}
	}
	if _, err := w.Commit(ctx); err != nil {
		t.Fatalf("Commit(%q): %v", key, err)
	}
}

// discovered is the comparable shape Discover assertions are made against.
type discovered struct {
	Key  string
	Kind connector.ObjectKind
}

func (d discovered) String() string { return fmt.Sprintf("%s(%s)", d.Key, d.Kind) }

// collectDiscover drains an entire Discover iterator into a sorted slice —
// rclone makes no ordering promise across listing tranches.
func collectDiscover(t *testing.T, seq iter.Seq2[connector.Object, error]) []discovered {
	t.Helper()
	var out []discovered
	var iterErr error
	for obj, err := range seq {
		if err != nil {
			iterErr = err
			break
		}
		out = append(out, discovered{Key: obj.Key, Kind: obj.Kind})
	}
	if iterErr != nil {
		t.Fatalf("Discover: %v", iterErr)
	}
	slices.SortFunc(out, func(a, b discovered) int {
		if a.Key != b.Key {
			if a.Key < b.Key {
				return -1
			}
			return 1
		}
		return int(a.Kind) - int(b.Kind)
	})
	return out
}

// underDeadline runs fn on its own goroutine and fails the test if it has not
// returned within d. This is what turns "Write blocks forever" from a hung
// test binary into a named failure (the package's `go test -timeout` is the
// backstop, not the signal).
func underDeadline(t *testing.T, d time.Duration, what string, fn func() error) error {
	t.Helper()
	errc := make(chan error, 1)
	go func() { errc <- fn() }()
	select {
	case err := <-errc:
		return err
	case <-time.After(d):
		t.Fatalf("%s blocked for more than %s: the io.Pipe read half handed to Fs.Put is never closed, so nothing can ever drain the pipe", what, d)
		return nil
	}
}

// slicesOfN splits b into n roughly-equal pieces (n<=0 yields nothing), so a
// single table case can exercise both the one-Write and the many-Writes shape
// of the Put pipe.
func slicesOfN(b []byte, n int) iter.Seq[[]byte] {
	return func(yield func([]byte) bool) {
		if n <= 0 || len(b) == 0 {
			return
		}
		size := (len(b) + n - 1) / n
		for start := 0; start < len(b); start += size {
			end := min(start+size, len(b))
			if !yield(b[start:end]) {
				return
			}
		}
	}
}

// --- minimal fs.Fs stubs -------------------------------------------------

// stubFs is the do-nothing half of an rclone backend: everything except Put,
// which failingPutFs below defines. It exists because no real backend can be
// asked to fail a Put on demand, and a Put that returns before reading
// anything at all is precisely the shape that used to deadlock the Writer.
type stubFs struct {
	features *fs.Features
}

func (f *stubFs) Name() string                            { return "stub" }
func (f *stubFs) Root() string                            { return "" }
func (f *stubFs) String() string                          { return "stub backend" }
func (f *stubFs) Precision() time.Duration                { return time.Second }
func (f *stubFs) Hashes() hash.Set                        { return hash.Set(hash.None) }
func (f *stubFs) Features() *fs.Features                  { return f.features }
func (f *stubFs) Mkdir(_ context.Context, _ string) error { return nil }
func (f *stubFs) Rmdir(_ context.Context, _ string) error { return nil }

func (f *stubFs) List(_ context.Context, _ string) (fs.DirEntries, error) {
	return nil, nil
}

func (f *stubFs) NewObject(_ context.Context, _ string) (fs.Object, error) {
	return nil, fs.ErrorObjectNotFound
}

// failingPutFs is an fs.Fs whose Put consumes readBeforeFail bytes (0 = none)
// and then returns putErr — the shape of azureblob's Update refusing an
// archive-tier blob, or drive's Put failing its NewObject pre-check.
type failingPutFs struct {
	stubFs
	putErr         error
	readBeforeFail int64
}

func newFailingPutFs(putErr error, readBeforeFail int64) *failingPutFs {
	f := &failingPutFs{putErr: putErr, readBeforeFail: readBeforeFail}
	f.features = (&fs.Features{}).Fill(context.Background(), f)
	return f
}

func (f *failingPutFs) Put(_ context.Context, in io.Reader, _ fs.ObjectInfo, _ ...fs.OpenOption) (fs.Object, error) {
	if f.readBeforeFail > 0 {
		if _, err := io.CopyN(io.Discard, in, f.readBeforeFail); err != nil {
			return nil, err
		}
	}
	// Deliberately does NOT close or drain `in`: per fs/types.go's Put
	// contract the reader belongs to the caller, which is exactly why
	// rclonefs has to close its own pipe.
	return nil, f.putErr
}

// Compile-time proof the stub really is a usable rclone backend — if fs.Fs
// ever grows a method, this breaks here rather than at some call site.
var _ fs.Fs = (*failingPutFs)(nil)

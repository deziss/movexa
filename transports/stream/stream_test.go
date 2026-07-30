// Black-box test of the local connector + stream transport working
// together — this is Phase 1 step 4's "first green": a real local->local
// transfer with BLAKE3 content verification. See docs/ENGINE.md.
package stream_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"io"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/zeebo/blake3"

	"github.com/deziss/movexa/connectors/local"
	"github.com/deziss/movexa/pkg/connector"
	"github.com/deziss/movexa/pkg/transport"
	_ "github.com/deziss/movexa/transports/stream"
)

// recordingSink captures every checkpoint a Transfer call reports, so tests
// can assert on chunk count/order/content without a real store.
type recordingSink struct {
	mu     sync.Mutex
	chunks []transport.Chunk
}

func (r *recordingSink) CommitChunk(_ context.Context, c transport.Chunk) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.chunks = append(r.chunks, c)
	return nil
}

func (r *recordingSink) SetUploadID(context.Context, string) error { return nil }

func (r *recordingSink) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.chunks)
}

func openLocalSession(t *testing.T, root string) connector.Session {
	t.Helper()
	c := local.New()
	sess, err := c.Open(context.Background(), connector.Endpoint{Scheme: "file", Path: root})
	if err != nil {
		t.Fatalf("Open(%s): %v", root, err)
	}
	t.Cleanup(func() { sess.Close() })
	return sess
}

func blake3File(t *testing.T, path string) []byte {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatalf("open %s: %v", path, err)
	}
	defer f.Close()
	h := blake3.New()
	if _, err := io.Copy(h, f); err != nil {
		t.Fatalf("hash %s: %v", path, err)
	}
	return h.Sum(nil)
}

func TestWholeItemTransferSmallFile(t *testing.T) {
	srcRoot, dstRoot := t.TempDir(), t.TempDir()
	content := []byte("the quick brown fox jumps over the lazy dog")
	if err := os.WriteFile(filepath.Join(srcRoot, "hello.txt"), content, 0o644); err != nil {
		t.Fatal(err)
	}

	src := openLocalSession(t, srcRoot)
	dst := openLocalSession(t, dstRoot)

	obj, err := src.Stat(context.Background(), "hello.txt")
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}

	tr := transporter(t)
	sink := &recordingSink{}
	res, err := tr.Transfer(context.Background(), transport.Task{
		Src: src, Dst: dst, SrcObj: obj, DstKey: "hello.txt", Hash: connector.HashBLAKE3,
	}, sink, nil)
	if err != nil {
		t.Fatalf("Transfer: %v", err)
	}

	got, err := os.ReadFile(filepath.Join(dstRoot, "hello.txt"))
	if err != nil {
		t.Fatalf("read dest: %v", err)
	}
	if !bytes.Equal(got, content) {
		t.Fatalf("dest content = %q, want %q", got, content)
	}

	wantDigest := blake3.Sum256(content)
	if !bytes.Equal(res.Digest, wantDigest[:]) {
		t.Fatalf("Result.Digest = %x, want %x (plain blake3 of content for a whole-item transfer)", res.Digest, wantDigest)
	}
	if fileDigest := blake3File(t, filepath.Join(dstRoot, "hello.txt")); !bytes.Equal(fileDigest, wantDigest[:]) {
		t.Fatalf("destination file's own blake3 = %x, want %x", fileDigest, wantDigest)
	}
	if sink.count() != 1 {
		t.Fatalf("sink recorded %d chunks for a whole-item transfer, want 1", sink.count())
	}
	if res.Bytes != int64(len(content)) {
		t.Fatalf("res.Bytes = %d, want %d", res.Bytes, len(content))
	}

	// No leftover staging file after a successful commit.
	if _, err := os.Stat(filepath.Join(dstRoot, "hello.txt.movexa-partial")); !os.IsNotExist(err) {
		t.Fatalf("staging file still present after commit: err=%v", err)
	}
}

func TestChunkedParallelTransferLargeFile(t *testing.T) {
	srcRoot, dstRoot := t.TempDir(), t.TempDir()

	const size = 10 << 20 // 10MiB — several chunks at 1MiB each.
	content := make([]byte, size)
	if _, err := rand.Read(content); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(srcRoot, "big.bin"), content, 0o644); err != nil {
		t.Fatal(err)
	}

	src := openLocalSession(t, srcRoot)
	dst := openLocalSession(t, dstRoot)
	obj, err := src.Stat(context.Background(), "big.bin")
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}

	tr := transporter(t)
	sink := &recordingSink{}
	prog := make(chan transport.Progress, 1024)
	res, err := tr.Transfer(context.Background(), transport.Task{
		Src: src, Dst: dst, SrcObj: obj, DstKey: "big.bin",
		Hash: connector.HashBLAKE3, ChunkSize: 1 << 20, Parallelism: 4,
	}, sink, prog)
	if err != nil {
		t.Fatalf("Transfer: %v", err)
	}

	got, err := os.ReadFile(filepath.Join(dstRoot, "big.bin"))
	if err != nil {
		t.Fatalf("read dest: %v", err)
	}
	if !bytes.Equal(got, content) {
		t.Fatal("dest content does not match source byte-for-byte after parallel chunked transfer")
	}
	if res.Bytes != size {
		t.Fatalf("res.Bytes = %d, want %d", res.Bytes, size)
	}

	wantChunks := 10 // 10MiB / 1MiB
	if sink.count() != wantChunks {
		t.Fatalf("sink recorded %d chunks, want %d", sink.count(), wantChunks)
	}

	// Progress channel got at least one update and never exceeds the total.
	sawProgress := false
	for {
		select {
		case p := <-prog:
			sawProgress = true
			if p.BytesDone > p.BytesTotal {
				t.Fatalf("progress BytesDone %d > BytesTotal %d", p.BytesDone, p.BytesTotal)
			}
		default:
			goto done
		}
	}
done:
	if !sawProgress {
		t.Fatal("no progress updates received for a 10MiB chunked transfer")
	}

	if len(res.Digest) == 0 {
		t.Fatal("chunked transfer returned an empty digest")
	}
}

func TestCopierReflinkOrFallback(t *testing.T) {
	srcRoot, dstRoot := t.TempDir(), t.TempDir()
	content := []byte("server-side copy content")
	if err := os.WriteFile(filepath.Join(srcRoot, "a.txt"), content, 0o644); err != nil {
		t.Fatal(err)
	}

	src := openLocalSession(t, srcRoot)
	dst := openLocalSession(t, dstRoot)

	copier, ok := dst.(connector.Copier)
	if !ok {
		t.Fatal("local.Session does not implement connector.Copier")
	}
	if !copier.CanCopyFrom(src) {
		t.Fatal("CanCopyFrom(local session) = false, want true")
	}

	obj, err := src.Stat(context.Background(), "a.txt")
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}
	if _, err := copier.CopyFrom(context.Background(), src, "a.txt", "b.txt", obj); err != nil {
		t.Fatalf("CopyFrom: %v", err)
	}

	got, err := os.ReadFile(filepath.Join(dstRoot, "b.txt"))
	if err != nil {
		t.Fatalf("read copied file: %v", err)
	}
	if !bytes.Equal(got, content) {
		t.Fatalf("copied content = %q, want %q", got, content)
	}
}

func TestAbortRemovesStagingFile(t *testing.T) {
	dstRoot := t.TempDir()
	dst := openLocalSession(t, dstRoot)

	w, err := dst.NewWriter(context.Background(), "partial.bin", 0, 100, connector.Object{})
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	if _, err := w.Write([]byte("some but not all of the data")); err != nil {
		t.Fatalf("Write: %v", err)
	}
	if err := w.Abort(context.Background()); err != nil {
		t.Fatalf("Abort: %v", err)
	}

	if _, err := os.Stat(filepath.Join(dstRoot, "partial.bin")); !os.IsNotExist(err) {
		t.Fatalf("final file exists after Abort: err=%v", err)
	}
	if _, err := os.Stat(filepath.Join(dstRoot, "partial.bin.movexa-partial")); !os.IsNotExist(err) {
		t.Fatalf("staging file still exists after Abort: err=%v", err)
	}
}

func transporter(t *testing.T) transport.Transport {
	t.Helper()
	tr := transport.Get("stream")
	if tr == nil {
		t.Fatal(`transport "stream" is not registered — blank import missing?`)
	}
	return tr
}

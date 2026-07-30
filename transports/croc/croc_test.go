// Black-box test of the local connector + croc transport working
// together, in the spirit of transports/stream/stream_test.go's "first
// green" test: a real local->local transfer with BLAKE3 content
// verification, except here the bytes travel through an ephemeral
// self-hosted croc relay and a `croc send`/`croc` (receive) subprocess pair
// rather than a direct io.Copy. See the package doc comment in croc.go for
// the Phase 1 scope this exercises.
//
// # Test relay
//
// Every test that actually calls Transfer needs the `croc` CLI binary on
// PATH (see croc.go's "Library vs. CLI subprocess" section for why this
// transport shells out rather than importing github.com/schollz/croc/v10
// as a library — that import isn't available in this build). Rather than
// assuming it's installed, requireCrocBinary skips cleanly via t.Skip when
// exec.LookPath can't find it, so this test suite has no HARD external-
// binary dependency — it degrades to "skipped" instead of "failed" in an
// environment without croc, exactly as asked. Where it IS available,
// Transfer's own ensureRelay starts and tears down a real, private
// `croc relay` subprocess per call (see croc.go) — there is no
// separate relay-management code in this test file; it exercises the
// same relay startup/teardown path production Transfer calls use.
package croc_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/zeebo/blake3"

	"github.com/deziss/movexa/connectors/local"
	"github.com/deziss/movexa/pkg/connector"
	"github.com/deziss/movexa/pkg/transport"
	_ "github.com/deziss/movexa/transports/croc"
)

// requireCrocBinary skips the test when the croc CLI binary isn't on PATH
// — see the package doc comment above.
func requireCrocBinary(t *testing.T) {
	t.Helper()
	if _, err := exec.LookPath("croc"); err != nil {
		t.Skip(`croc CLI binary not found on PATH — skipping (transports/croc shells out to it rather than importing github.com/schollz/croc/v10 as a library; see croc.go's package doc comment)`)
	}
}

// recordingSink captures every checkpoint a Transfer call reports, so
// tests can assert on chunk count/content without a real store — copied
// from transports/stream/stream_test.go's helper of the same name/shape.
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

func transporter(t *testing.T) transport.Transport {
	t.Helper()
	tr := transport.Get("croc")
	if tr == nil {
		t.Fatal(`transport "croc" is not registered — blank import missing?`)
	}
	return tr
}

// TestNameAndFit needs no croc binary at all — Name/Fit are pure,
// profile-only judgments (see croc.go's Fit doc comment), so this runs
// unconditionally, unlike the Transfer-driving tests below.
func TestNameAndFit(t *testing.T) {
	tr := transporter(t)
	if got := tr.Name(); got != "croc" {
		t.Fatalf("Name() = %q, want %q", got, "croc")
	}

	wanBothNAT := transport.Profile{Net: transport.NetworkProfile{Class: transport.NetWAN, NATBoth: true}}
	if got := tr.Fit(wanBothNAT); got != 75 {
		t.Fatalf("Fit(WAN, NATBoth) = %d, want 75", got)
	}

	wanOneNAT := transport.Profile{Net: transport.NetworkProfile{Class: transport.NetWAN, NATBoth: false}}
	if got := tr.Fit(wanOneNAT); got != 0 {
		t.Fatalf("Fit(WAN, not NATBoth) = %d, want 0", got)
	}

	lanBothNAT := transport.Profile{Net: transport.NetworkProfile{Class: transport.NetLAN, NATBoth: true}}
	if got := tr.Fit(lanBothNAT); got != 0 {
		t.Fatalf("Fit(LAN, NATBoth) = %d, want 0", got)
	}
}

func TestWholeItemTransferSmallFile(t *testing.T) {
	requireCrocBinary(t)

	srcRoot, dstRoot := t.TempDir(), t.TempDir()
	content := []byte("the quick brown fox jumps over the lazy dog, relayed via croc")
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
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	res, err := tr.Transfer(ctx, transport.Task{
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
	if res.Bytes != int64(len(content)) {
		t.Fatalf("res.Bytes = %d, want %d", res.Bytes, len(content))
	}
	if sink.count() != 1 {
		t.Fatalf("sink recorded %d chunks for a whole-item transfer, want 1", sink.count())
	}
}

func TestWholeItemTransferLargerFile(t *testing.T) {
	requireCrocBinary(t)

	srcRoot, dstRoot := t.TempDir(), t.TempDir()
	const size = 8 << 20 // 8MiB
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
	prog := make(chan transport.Progress, 8)
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	res, err := tr.Transfer(ctx, transport.Task{
		Src: src, Dst: dst, SrcObj: obj, DstKey: "big.bin", Hash: connector.HashBLAKE3,
	}, sink, prog)
	if err != nil {
		t.Fatalf("Transfer: %v", err)
	}

	got, err := os.ReadFile(filepath.Join(dstRoot, "big.bin"))
	if err != nil {
		t.Fatalf("read dest: %v", err)
	}
	if !bytes.Equal(got, content) {
		t.Fatal("dest content does not match source byte-for-byte after croc-mediated transfer")
	}
	if res.Bytes != size {
		t.Fatalf("res.Bytes = %d, want %d", res.Bytes, size)
	}

	wantDigest := blake3.Sum256(content)
	if !bytes.Equal(res.Digest, wantDigest[:]) {
		t.Fatalf("Result.Digest = %x, want %x", res.Digest, wantDigest)
	}
	if sink.count() != 1 {
		t.Fatalf("sink recorded %d chunks for a whole-item transfer, want 1", sink.count())
	}

	sawProgress := false
	for {
		select {
		case p := <-prog:
			sawProgress = true
			if p.BytesDone > p.BytesTotal {
				t.Fatalf("progress BytesDone %d > BytesTotal %d", p.BytesDone, p.BytesTotal)
			}
			if p.BytesTotal != size {
				t.Fatalf("progress BytesTotal = %d, want %d", p.BytesTotal, size)
			}
		default:
			goto done
		}
	}
done:
	if !sawProgress {
		t.Fatal("no progress update received for an 8MiB croc transfer")
	}
}

// TestMissingBinaryProducesClearError doesn't need croc installed — quite
// the opposite, it documents Transfer's behavior when croc is ABSENT, by
// pointing PATH somewhere that provably has no croc binary in it. This
// runs unconditionally (no requireCrocBinary skip) since it's exercising
// the not-found path specifically, regardless of whether the real
// environment happens to have croc installed.
func TestMissingBinaryProducesClearError(t *testing.T) {
	emptyPathDir := t.TempDir()
	t.Setenv("PATH", emptyPathDir)

	srcRoot, dstRoot := t.TempDir(), t.TempDir()
	if err := os.WriteFile(filepath.Join(srcRoot, "a.txt"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	src := openLocalSession(t, srcRoot)
	dst := openLocalSession(t, dstRoot)
	obj, err := src.Stat(context.Background(), "a.txt")
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}

	tr := transporter(t)
	_, err = tr.Transfer(context.Background(), transport.Task{
		Src: src, Dst: dst, SrcObj: obj, DstKey: "a.txt", Hash: connector.HashBLAKE3,
	}, nil, nil)
	if err == nil {
		t.Fatal("Transfer succeeded with no croc binary on PATH, want an error")
	}
}

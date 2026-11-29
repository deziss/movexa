package crypto

import (
	"bytes"
	"context"
	"errors"
	"io"
	"iter"
	"os"
	"path/filepath"
	"testing"

	"github.com/google/uuid"

	"github.com/deziss/movexa/connectors/local"
	"github.com/deziss/movexa/pkg/connector"
	"github.com/deziss/movexa/pkg/transport"
)

// memSource is an in-memory read-only connector.Session so the encrypting view can
// be exercised without a filesystem.
type memSource struct {
	files   map[string][]byte
	seqOnly bool // simulate a connector that cannot seek
}

func (m *memSource) Close() error { return nil }

func (m *memSource) Mkdir(context.Context, string) error { return nil }

func (m *memSource) Stat(_ context.Context, key string) (connector.Object, error) {
	b, ok := m.files[key]
	if !ok {
		return connector.Object{}, connector.ErrNotFound
	}
	return connector.Object{Key: key, Kind: connector.KindFile, Size: int64(len(b)), Mode: 0o644}, nil
}

func (m *memSource) Discover(_ context.Context, opts connector.DiscoverOpts) iter.Seq2[connector.Object, error] {
	return func(yield func(connector.Object, error) bool) {
		for k, b := range m.files {
			if opts.Prefix != "" && !hasPrefix(k, opts.Prefix) {
				continue
			}
			o := connector.Object{Key: k, Kind: connector.KindFile, Size: int64(len(b)), Mode: 0o644}
			if !yield(o, nil) {
				return
			}
		}
	}
}

func hasPrefix(s, p string) bool { return len(s) >= len(p) && s[:len(p)] == p }

func (m *memSource) NewReader(_ context.Context, key string, off, length int64) (io.ReadCloser, error) {
	b, ok := m.files[key]
	if !ok {
		return nil, connector.ErrNotFound
	}
	if m.seqOnly && off != 0 {
		return nil, errors.New("memSource: sequential-only source cannot seek")
	}
	if off > int64(len(b)) {
		off = int64(len(b))
	}
	b = b[off:]
	if length > 0 && int64(len(b)) > length {
		b = b[:length]
	}
	return io.NopCloser(bytes.NewReader(b)), nil
}

func (m *memSource) NewWriter(context.Context, string, int64, int64, connector.Object) (connector.Writer, error) {
	return nil, errors.New("memSource: read-only")
}

// memDest is a writable in-memory session with random-access writes, matching what
// a chunked transport needs.
type memDest struct {
	files map[string][]byte
}

type memWriter struct {
	dest *memDest
	key  string
	buf  []byte
}

func (w *memWriter) Write(p []byte) (int, error) {
	w.buf = append(w.buf, p...)
	return len(p), nil
}

func (w *memWriter) WriteAt(p []byte, off int64) (int, error) {
	need := int(off) + len(p)
	if need > len(w.buf) {
		grow := make([]byte, need)
		copy(grow, w.buf)
		w.buf = grow
	}
	copy(w.buf[off:], p)
	return len(p), nil
}

func (w *memWriter) Commit(context.Context) (connector.Object, error) {
	w.dest.files[w.key] = append([]byte(nil), w.buf...)
	return connector.Object{Key: w.key, Kind: connector.KindFile, Size: int64(len(w.buf))}, nil
}

func (w *memWriter) Abort(context.Context) error { return nil }

func (d *memDest) Close() error                        { return nil }
func (d *memDest) Mkdir(context.Context, string) error { return nil }

func (d *memDest) Stat(_ context.Context, key string) (connector.Object, error) {
	b, ok := d.files[key]
	if !ok {
		return connector.Object{}, connector.ErrNotFound
	}
	return connector.Object{Key: key, Kind: connector.KindFile, Size: int64(len(b))}, nil
}

func (d *memDest) Discover(context.Context, connector.DiscoverOpts) iter.Seq2[connector.Object, error] {
	return func(func(connector.Object, error) bool) {}
}

func (d *memDest) NewReader(_ context.Context, key string, off, length int64) (io.ReadCloser, error) {
	b, ok := d.files[key]
	if !ok {
		return nil, connector.ErrNotFound
	}
	if off > int64(len(b)) {
		off = int64(len(b))
	}
	b = b[off:]
	if length > 0 && int64(len(b)) > length {
		b = b[:length]
	}
	return io.NopCloser(bytes.NewReader(b)), nil
}

func (d *memDest) NewWriter(_ context.Context, key string, _, total int64, _ connector.Object) (connector.Writer, error) {
	size := total
	if size < 1024 {
		size = 1024
	}
	return &memWriter{dest: d, key: key, buf: make([]byte, 0, size)}, nil
}

// testRun builds run key material under a fresh random KEK.
func testRun(t *testing.T, c Cipher) *Run {
	t.Helper()
	run, _, err := NewRun(c, kek(t), "test-kek", uuid.New())
	if err != nil {
		t.Fatal(err)
	}
	return run
}

func readAll(t *testing.T, rc io.ReadCloser) []byte {
	t.Helper()
	defer rc.Close()
	b, err := io.ReadAll(rc)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	return b
}

func TestSourceSessionProducesValidFrames(t *testing.T) {
	for _, c := range allCiphers {
		t.Run(string(c), func(t *testing.T) {
			plain := randBytes(t, int(3*CryptoFrameSize+12345))
			run := testRun(t, c)
			sess, err := NewSourceSession(&memSource{files: map[string][]byte{"big.bin": plain}}, run)
			if err != nil {
				t.Fatal(err)
			}
			defer sess.Close()

			obj, err := sess.Stat(context.Background(), "big.bin")
			if err != nil {
				t.Fatal(err)
			}
			if obj.Size != FramedSize(int64(len(plain))) {
				t.Fatalf("Stat size = %d, want ciphertext size %d", obj.Size, FramedSize(int64(len(plain))))
			}

			rc, err := sess.NewReader(context.Background(), "big.bin", 0, 0)
			if err != nil {
				t.Fatal(err)
			}
			ct := readAll(t, rc)
			if int64(len(ct)) != FramedSize(int64(len(plain))) {
				t.Fatalf("ciphertext is %d bytes, want %d", len(ct), FramedSize(int64(len(plain))))
			}
			// A copy that leaves plaintext anywhere in the "ciphertext" would be a
			// silent no-op encryption -- exactly the bug this guards.
			if marker := plain[:min(len(plain), 4096)]; bytes.Contains(ct, marker) {
				t.Fatal("ciphertext view contains plaintext")
			}

			// Walk the frames the way a reader must, and confirm they rebuild the
			// original exactly, in order, with correct sequence numbers.
			var rebuilt []byte
			for i, off := 0, int64(0); off < int64(len(ct)); i, off = i+1, off+ChunkStride() {
				end := off + ChunkStride()
				if end > int64(len(ct)) {
					end = int64(len(ct))
				}
				p, err := OpenFrame(c, run.DEK, run.RunPrefix, run.RunID, run.Item("big.bin").ItemID, uint32(i), ct[off:end])
				if err != nil {
					t.Fatalf("frame %d: %v", i, err)
				}
				rebuilt = append(rebuilt, p...)
			}
			if !bytes.Equal(rebuilt, plain) {
				t.Fatal("frames did not rebuild the original plaintext")
			}
		})
	}
}

// TestSourceSessionSimulatedChunkedTransfer is the property that matters most: the
// way the engine actually reads, in independent chunk-sized ranges that may arrive
// out of order, must reassemble to the same ciphertext as a single whole-object
// read. If it doesn't, a parallel transport writes garbage that still passes its own
// per-chunk digests.
func TestSourceSessionSimulatedChunkedTransfer(t *testing.T) {
	for _, c := range allCiphers {
		for _, plainChunk := range []int64{8 << 20, 16 << 20} {
			plain := randBytes(t, int(20<<20+4093))
			run := testRun(t, c)
			sess, err := NewSourceSession(&memSource{files: map[string][]byte{"f.bin": plain}}, run)
			if err != nil {
				t.Fatal(err)
			}
			defer sess.Close()

			ctSize, ctChunk := EncryptedLayout(int64(len(plain)), plainChunk)
			if obj, err := sess.Stat(context.Background(), "f.bin"); err != nil || obj.Size != ctSize {
				t.Fatalf("Stat = (%d,%v), want size %d", obj.Size, err, ctSize)
			}

			rc, err := sess.NewReader(context.Background(), "f.bin", 0, 0)
			if err != nil {
				t.Fatal(err)
			}
			whole := readAll(t, rc)

			// Random-writer destination, chunks deliberately in reverse order.
			dest := &memDest{files: map[string][]byte{}}
			dw, err := dest.NewWriter(context.Background(), "f.bin", 0, ctSize, connector.Object{})
			if err != nil {
				t.Fatal(err)
			}
			rw := dw.(connector.RandomWriter)
			parts := transport.PlanChunks(ctSize, ctChunk)
			if len(parts) < 2 {
				t.Fatalf("expected a multi-part plan, got %d parts", len(parts))
			}
			for i := len(parts) - 1; i >= 0; i-- {
				p := parts[i]
				rc, err := sess.NewReader(context.Background(), "f.bin", p.Offset, p.Length)
				if err != nil {
					t.Fatalf("part %d: %v", p.PartNum, err)
				}
				got := readAll(t, rc)
				if int64(len(got)) != p.Length {
					t.Fatalf("part %d returned %d bytes, want %d", p.PartNum, len(got), p.Length)
				}
				if _, err := rw.WriteAt(got, p.Offset); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := dw.Commit(context.Background()); err != nil {
				t.Fatal(err)
			}

			if !bytes.Equal(dest.files["f.bin"], whole) {
				t.Fatal("out-of-order chunked writes did not reproduce the whole-object ciphertext")
			}
		}
	}
}

func TestSourceSessionRangedReads(t *testing.T) {
	plain := randBytes(t, int(5*CryptoFrameSize+77))
	sess, err := NewSourceSession(&memSource{files: map[string][]byte{"f.bin": plain}}, testRun(t, CipherAESGCM))
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()

	rc, err := sess.NewReader(context.Background(), "f.bin", 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	ctWhole := readAll(t, rc)

	// A frame-aligned range must equal the same slice of the whole ciphertext.
	for _, part := range []int64{0, 1, 2, FrameCount(int64(len(plain))) - 1} {
		off := part * ChunkStride()
		want := ctWhole[off:min(int64(len(ctWhole)), off+ChunkStride())]
		rc, err := sess.NewReader(context.Background(), "f.bin", off, ChunkStride())
		if err != nil {
			t.Fatalf("ranged read at %d: %v", off, err)
		}
		got := readAll(t, rc)
		if !bytes.Equal(got, want) {
			t.Errorf("range at %d: got %d bytes, want %d", off, len(got), len(want))
		}
	}

	// A range spanning several frames, and a short length, both stay correct.
	rc, err = sess.NewReader(context.Background(), "f.bin", ChunkStride(), 2*ChunkStride()+5)
	if err != nil {
		t.Fatal(err)
	}
	got := readAll(t, rc)
	if !bytes.Equal(got, ctWhole[ChunkStride():ChunkStride()+2*ChunkStride()+5]) {
		t.Error("a multi-frame range did not match the whole-object ciphertext")
	}

	// Offsets inside a frame are refused rather than silently misaligned.
	if _, err := sess.NewReader(context.Background(), "f.bin", 100, 1000); err == nil {
		t.Error("a read starting inside a frame was accepted")
	}
	// Past the end is refused too.
	if _, err := sess.NewReader(context.Background(), "f.bin", int64(len(ctWhole))+ChunkStride(), 10); err == nil {
		t.Error("a read past the end of the object was accepted")
	}
	// Reading exactly at EOF yields an empty reader, not an error -- an empty
	// trailing part must not fail a transfer.
	rc, err = sess.NewReader(context.Background(), "f.bin", int64(len(ctWhole)), 0)
	if err != nil {
		t.Fatalf("read at EOF: %v", err)
	}
	if b := readAll(t, rc); len(b) != 0 {
		t.Errorf("read at EOF returned %d bytes", len(b))
	}
	// A key the source does not have still reports not-found.
	if _, err := sess.NewReader(context.Background(), "missing.bin", 0, 0); !errors.Is(err, connector.ErrNotFound) {
		t.Errorf("missing key: err = %v, want ErrNotFound", err)
	}
}

// TestSourceSessionOnSequentialSource covers the skip path: a connector that cannot
// seek must still produce correct frames, because cipherReader counts frames from
// the start of the object rather than from the requested offset.
func TestSourceSessionOnSequentialSource(t *testing.T) {
	plain := randBytes(t, int(4*CryptoFrameSize+9))
	run := testRun(t, CipherAESGCM)
	sess, err := NewSourceSession(&memSource{files: map[string][]byte{"f": plain}, seqOnly: true}, run)
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()

	rc, err := sess.NewReader(context.Background(), "f", 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	ctWhole := readAll(t, rc)

	// The third frame, requested by offset on a source that cannot seek.
	rc, err = sess.NewReader(context.Background(), "f", 2*ChunkStride(), ChunkStride())
	if err != nil {
		t.Fatal(err)
	}
	got := readAll(t, rc)
	want := ctWhole[2*ChunkStride() : 3*ChunkStride()]
	if !bytes.Equal(got, want) {
		t.Fatal("a skipped prefix produced frames with the wrong sequence numbers")
	}
	// The frame the transport will read back at that offset must open at index 2.
	m := run.Item("f")
	p, err := OpenFrame(CipherAESGCM, run.DEK, run.RunPrefix, run.RunID, m.ItemID, 2, got)
	if err != nil {
		t.Fatalf("frame at offset 2*stride did not open at index 2: %v", err)
	}
	if !bytes.Equal(p, plain[2*CryptoFrameSize:3*CryptoFrameSize]) {
		t.Fatal("frame 2 decrypted to the wrong slice of the plaintext")
	}
}

func TestSourceSessionZeroLengthObject(t *testing.T) {
	sess, err := NewSourceSession(&memSource{files: map[string][]byte{"empty": {}}}, testRun(t, CipherAESGCM))
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()
	obj, err := sess.Stat(context.Background(), "empty")
	if err != nil {
		t.Fatal(err)
	}
	if obj.Size != 0 {
		t.Errorf("empty object reported ciphertext size %d", obj.Size)
	}
	rc, err := sess.NewReader(context.Background(), "empty", 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if b := readAll(t, rc); len(b) != 0 {
		t.Errorf("empty object produced %d ciphertext bytes", len(b))
	}
}

func TestSourceSessionKeysArePerFile(t *testing.T) {
	// One session covers a whole tree, so two files must not share a subkey: if the
	// session cached one item identity, file B's frames would be encrypted under
	// file A's key and would decrypt to the wrong item.
	body := randBytes(t, 4096)
	run := testRun(t, CipherAESGCM)
	sess, err := NewSourceSession(&memSource{files: map[string][]byte{
		"a.bin": body,
		"b.bin": body,
	}}, run)
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()

	read := func(key string) []byte {
		rc, err := sess.NewReader(context.Background(), key, 0, 0)
		if err != nil {
			t.Fatal(err)
		}
		return readAll(t, rc)
	}
	a, b := read("a.bin"), read("b.bin")
	if bytes.Equal(a, b) {
		t.Fatal("two files with identical content produced identical ciphertext")
	}
	// And each opens only under its own key material.
	if _, err := OpenFrame(CipherAESGCM, run.DEK, run.RunPrefix, run.RunID, run.Item("b.bin").ItemID, 0, a); !errors.Is(err, ErrDecrypt) {
		t.Errorf("a's frame opened under b's identity: %v", err)
	}
	if _, err := OpenFrame(CipherAESGCM, run.DEK, run.RunPrefix, run.RunID, run.Item("a.bin").ItemID, 0, a); err != nil {
		t.Errorf("a's frame did not open under a's identity: %v", err)
	}
}

func TestSourceSessionRejectsBadInput(t *testing.T) {
	src := &memSource{files: map[string][]byte{"a": {1}}}
	if _, err := NewSourceSession(nil, testRun(t, CipherAESGCM)); err == nil {
		t.Error("nil session accepted")
	}
	if _, err := NewSourceSession(src, nil); err == nil {
		t.Error("nil run accepted")
	}
	badDEK := testRun(t, CipherAESGCM)
	badDEK.DEK = randBytes(t, 16)
	if _, err := NewSourceSession(src, badDEK); !errors.Is(err, ErrKeySize) {
		t.Errorf("short DEK: %v", err)
	}
	badPrefix := testRun(t, CipherAESGCM)
	badPrefix.RunPrefix = nil
	if _, err := NewSourceSession(src, badPrefix); err == nil {
		t.Error("missing run prefix accepted")
	}
	badCipher := testRun(t, CipherAESGCM)
	badCipher.Cipher = Cipher("rot13")
	if _, err := NewSourceSession(src, badCipher); err == nil {
		t.Error("unknown cipher accepted")
	}

	s, err := NewSourceSession(src, testRun(t, CipherAESGCM))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.NewWriter(context.Background(), "a", 0, 0, connector.Object{}); err == nil {
		t.Error("an encrypting source view offered a writer")
	}
	if err := s.Mkdir(context.Background(), "d"); err != nil {
		t.Errorf("Mkdir should delegate: %v", err)
	}
}

func TestSourceSessionDiscoverReportsCiphertextSizes(t *testing.T) {
	src := &memSource{files: map[string][]byte{"a.bin": randBytes(t, 5000), "dir/b.bin": randBytes(t, 33)}}
	sess, err := NewSourceSession(src, testRun(t, CipherAESGCM))
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()

	want := map[string]int64{"a.bin": FramedSize(5000), "dir/b.bin": FramedSize(33)}
	n := 0
	for obj, err := range sess.Discover(context.Background(), connector.DiscoverOpts{Recursive: true}) {
		if err != nil {
			t.Fatal(err)
		}
		n++
		if obj.Size != want[obj.Key] {
			t.Errorf("%s: size = %d, want %d", obj.Key, obj.Size, want[obj.Key])
		}
	}
	if n != 2 {
		t.Errorf("Discover yielded %d entries, want 2", n)
	}
	// Early exit must stop iteration rather than panic.
	for range sess.Discover(context.Background(), connector.DiscoverOpts{Recursive: true}) {
		break
	}
}

// errSource fails every operation, so error plumbing through the wrapper is covered
// without a real backend.
type errSource struct{}

var errSourceFail = errors.New("errSource: boom")

func (errSource) Close() error                        { return nil }
func (errSource) Mkdir(context.Context, string) error { return errSourceFail }
func (errSource) Stat(context.Context, string) (connector.Object, error) {
	return connector.Object{}, errSourceFail
}
func (errSource) Discover(context.Context, connector.DiscoverOpts) iter.Seq2[connector.Object, error] {
	return func(yield func(connector.Object, error) bool) {
		yield(connector.Object{}, errSourceFail)
	}
}
func (errSource) NewReader(context.Context, string, int64, int64) (io.ReadCloser, error) {
	return nil, errSourceFail
}
func (errSource) NewWriter(context.Context, string, int64, int64, connector.Object) (connector.Writer, error) {
	return nil, errSourceFail
}

func TestSourceSessionPropagatesErrors(t *testing.T) {
	sess, err := NewSourceSession(errSource{}, testRun(t, CipherAESGCM))
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()
	sawErr := false
	for _, err := range sess.Discover(context.Background(), connector.DiscoverOpts{}) {
		if err != nil {
			sawErr = true
		}
	}
	if !sawErr {
		t.Error("a failing Discover was swallowed by the encrypting view")
	}
	if _, err := sess.Stat(context.Background(), "x"); !errors.Is(err, errSourceFail) {
		t.Errorf("Stat: %v", err)
	}
	if _, err := sess.NewReader(context.Background(), "x", 0, 0); !errors.Is(err, errSourceFail) {
		t.Errorf("NewReader: %v", err)
	}
}

func TestDecryptRangeAcrossBoundaries(t *testing.T) {
	run := testRun(t, CipherAESGCM)
	sizes := []int64{1, 100, CryptoFrameSize, CryptoFrameSize + 1, 3*CryptoFrameSize + 4242}
	for _, size := range sizes {
		plain := randBytes(t, int(size))
		// Encrypt through the view, store as the destination would hold it.
		sess, err := NewSourceSession(&memSource{files: map[string][]byte{"f": plain}}, run)
		if err != nil {
			t.Fatal(err)
		}
		rc, err := sess.NewReader(context.Background(), "f", 0, 0)
		if err != nil {
			t.Fatal(err)
		}
		ct := readAll(t, rc)
		sess.Close()
		dst := &memDest{files: map[string][]byte{"f": ct}}
		m := run.Item("f")

		ranges := [][2]int64{
			{0, size}, {0, 1}, {size - 1, 1}, {CryptoFrameSize - 10, 20},
			{CryptoFrameSize, 10}, {CryptoFrameSize + 5, 2 * CryptoFrameSize},
		}
		for _, r := range ranges {
			off, length := r[0], r[1]
			if off >= size {
				continue
			}
			if off+length > size {
				length = size - off
			}
			got, err := DecryptRange(context.Background(), dst, m, "f", off, length)
			if err != nil {
				t.Fatalf("size=%d range=[%d,%d): %v", size, off, length, err)
			}
			if !bytes.Equal(got, plain[off:off+length]) {
				t.Fatalf("size=%d range=[%d,%d): wrong bytes", size, off, length)
			}
		}

		// Length 0 means "the rest".
		got, err := DecryptRange(context.Background(), dst, m, "f", 0, 0)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, plain) {
			t.Fatalf("size=%d: whole-range decrypt returned %d bytes", size, len(got))
		}
	}
}

func TestDecryptRangeRejectsNonCiphertext(t *testing.T) {
	run := testRun(t, CipherAESGCM)
	m := run.Item("f")
	// A destination still holding an old plaintext run must say so rather than
	// return garbage.
	dst := &memDest{files: map[string][]byte{"f": []byte("an old plaintext file of a length that looks fine")}}
	if _, err := DecryptRange(context.Background(), dst, m, "f", 0, 0); !errors.Is(err, ErrFrame) {
		t.Errorf("err = %v, want ErrFrame", err)
	}

	// Bytes framed under a different run must fail closed.
	plain := randBytes(t, 5000)
	sess, err := NewSourceSession(&memSource{files: map[string][]byte{"f": plain}}, run)
	if err != nil {
		t.Fatal(err)
	}
	rc, err := sess.NewReader(context.Background(), "f", 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	ct := readAll(t, rc)
	sess.Close()

	other := testRun(t, CipherAESGCM)
	if _, err := DecryptRange(context.Background(), &memDest{files: map[string][]byte{"f": ct}}, other.Item("f"), "f", 0, 0); !errors.Is(err, ErrDecrypt) {
		t.Errorf("wrong key: err = %v, want ErrDecrypt", err)
	}
	// Even under the right run, the wrong *item* identity must fail: the same bytes
	// re-encrypted as a different file are not the same ciphertext.
	if _, err := DecryptRange(context.Background(), &memDest{files: map[string][]byte{"f": ct}}, run.Item("renamed.bin"), "f", 0, 0); !errors.Is(err, ErrDecrypt) {
		t.Errorf("wrong item identity: err = %v, want ErrDecrypt", err)
	}
	// Out-of-range offsets are refused.
	right := &memDest{files: map[string][]byte{"f": ct}}
	if _, err := DecryptRange(context.Background(), right, m, "f", int64(len(plain)), 10); err == nil {
		t.Error("an offset past EOF was accepted")
	}
}

// TestEndToEndThroughLocalConnector runs the whole path against the real file://
// connector, including its temp-file-then-rename commit, so framing is known to
// survive a real destination.
func TestEndToEndThroughLocalConnector(t *testing.T) {
	// Two roots and one key, "data/blob.bin", which is how the engine actually runs:
	// a plan item's SrcKey and DstKey are the same string and the endpoints differ
	// only by URI. That is what makes identity-by-key work on both sides.
	const key = "data/blob.bin"
	srcDir, dstDir := t.TempDir(), t.TempDir()
	plain := randBytes(t, int(2*CryptoFrameSize+999))
	const marker = "PLAINTEXT-MARKER-MUST-NOT-REACH-DISK"
	plain = append([]byte(marker), plain...)
	if err := os.MkdirAll(filepath.Join(srcDir, "data"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(srcDir, "data", "blob.bin"), plain, 0o644); err != nil {
		t.Fatal(err)
	}

	run := testRun(t, CipherAESGCM)
	srcSess, err := local.New().Open(context.Background(), connector.Endpoint{Scheme: "file", Path: srcDir})
	if err != nil {
		t.Fatal(err)
	}
	defer srcSess.Close()

	sess, err := NewSourceSession(srcSess, run)
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()

	obj, err := sess.Stat(context.Background(), key)
	if err != nil {
		t.Fatal(err)
	}
	if obj.Size != FramedSize(int64(len(plain))) {
		t.Fatalf("Stat size = %d, want %d", obj.Size, FramedSize(int64(len(plain))))
	}

	// Transfer the way a stream transport would: read all, write once, commit. The
	// destination session is plain -- the whole point is that nothing on the writing
	// side knows or needs to know about crypto.
	dstSess, err := local.New().Open(context.Background(), connector.Endpoint{Scheme: "file", Path: dstDir})
	if err != nil {
		t.Fatal(err)
	}
	defer dstSess.Close()
	dw, err := dstSess.NewWriter(context.Background(), key, 0, obj.Size, connector.Object{Mode: 0o644})
	if err != nil {
		t.Fatal(err)
	}
	rc, err := sess.NewReader(context.Background(), key, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.Copy(dw, rc); err != nil {
		t.Fatalf("copy: %v", err)
	}
	rc.Close()
	if _, err := dw.Commit(context.Background()); err != nil {
		t.Fatalf("commit: %v", err)
	}

	// The destination must not contain the plaintext marker.
	raw, err := os.ReadFile(filepath.Join(dstDir, "data", "blob.bin"))
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(raw, []byte(marker)) {
		t.Fatal("plaintext marker reached the destination")
	}
	if int64(len(raw)) != obj.Size {
		t.Fatalf("destination is %d bytes, plan said %d", len(raw), obj.Size)
	}

	// And it must decrypt back to exactly the original, using the plan key.
	got, err := DecryptRange(context.Background(), dstSess, run.Item(key), key, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, plain) {
		t.Fatal("round trip through the local connector changed the bytes")
	}
	// A different key is a different item, so it cannot read this file -- which is
	// what stops one item's subkey being usable against another's data.
	if _, err := DecryptRange(context.Background(), dstSess, run.Item("data/other.bin"), key, 0, 0); !errors.Is(err, ErrDecrypt) {
		t.Errorf("recovery under an unrelated key: err = %v, want ErrDecrypt", err)
	}
}

// TestResumeReadsChunksWrittenBeforeTheCrash is the encryption-specific resume
// guarantee: a second attempt, holding only the persisted envelope plus the
// operator's KEK, must re-produce byte-identical ciphertext for already-copied
// chunks.
func TestResumeReadsChunksWrittenBeforeTheCrash(t *testing.T) {
	plain := randBytes(t, int(6*CryptoFrameSize+3))

	// The run begins the way the engine will: generate an envelope under a KEK,
	// unwrap it for use, and persist only the blob.
	const kekSecret = "kek-material-for-this-test-run"
	runID := uuid.New()
	first, env, err := NewRun(CipherChaCha20Poly1305, []byte(kekSecret), "kek", runID)
	if err != nil {
		t.Fatal(err)
	}
	blob := env.Encode()

	sess, err := NewSourceSession(&memSource{files: map[string][]byte{"f": plain}}, first)
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()
	rc, err := sess.NewReader(context.Background(), "f", 0, 3*ChunkStride())
	if err != nil {
		t.Fatal(err)
	}
	written := readAll(t, rc)

	// The resume recovers key material from the blob and the KEK alone.
	stored, err := DecodeEnvelope(blob)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(stored.RunPrefix, first.RunPrefix) {
		t.Fatal("a resumed run would derive nonces from a different prefix")
	}
	dek, err := stored.Unwrap([]byte(kekSecret))
	if err != nil {
		t.Fatalf("Unwrap after resume: %v", err)
	}
	resumed, err := RunFromEnvelope(stored, dek, runID)
	if err != nil {
		t.Fatal(err)
	}

	second, err := NewSourceSession(&memSource{files: map[string][]byte{"f": plain}}, resumed)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	rc, err = second.NewReader(context.Background(), "f", 0, 3*ChunkStride())
	if err != nil {
		t.Fatal(err)
	}
	if again := readAll(t, rc); !bytes.Equal(written, again) {
		t.Fatal("the resumed run would rewrite already-copied chunks with different ciphertext")
	}

	// The tail it still has to send must also match what an uninterrupted run would
	// have produced, so a destination assembled from both attempts is consistent.
	full, err := second.NewReader(context.Background(), "f", 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	whole := readAll(t, full)
	if !bytes.Equal(whole[:len(written)], written) {
		t.Fatal("a resumed run's tail would not line up with what was already written")
	}
	// A different run id -- which is what a re-run rather than a resume gets --
	// must produce different ciphertext rather than replaying the first run's.
	other, err := RunFromEnvelope(stored, dek, uuid.New())
	if err != nil {
		t.Fatal(err)
	}
	third, err := NewSourceSession(&memSource{files: map[string][]byte{"f": plain}}, other)
	if err != nil {
		t.Fatal(err)
	}
	defer third.Close()
	rc, err = third.NewReader(context.Background(), "f", 0, ChunkStride())
	if err != nil {
		t.Fatal(err)
	}
	if otherCT := readAll(t, rc); bytes.Equal(otherCT, whole[:ChunkStride()]) {
		t.Fatal("a different run produced identical ciphertext -- the run id is not in the nonce")
	}
}

func TestItemIdentityIsStableAndKeyScoped(t *testing.T) {
	runID := uuid.New()
	var id [16]byte
	id = runID
	a := ItemIdentity(id, "dir/file.bin")
	b := ItemIdentity(id, "dir/file.bin")
	if a != b {
		t.Fatal("identity is not deterministic, so a resumed run could not decrypt its own items")
	}
	if c := ItemIdentity(id, "dir/fileXbin"); a == c {
		t.Fatal("two distinct keys share an identity")
	}
	if d := ItemIdentity(id, "dir/file\x00bin"); a == d {
		t.Fatal("a NUL in a key aliases another key's identity")
	}
	if e := ItemIdentity(uuid.New(), "dir/file.bin"); a == e {
		t.Fatal("identity ignores the run")
	}
	// And a Run hands out exactly these identities.
	r := testRun(t, CipherAESGCM)
	if got := r.Item("k").ItemID; got != ItemIdentity(r.RunID, "k") {
		t.Fatal("Run.Item disagrees with ItemIdentity")
	}
	if r.Item("k").DEK == nil || len(r.Item("k").RunPrefix) != runPrefixSize {
		t.Fatal("Run.Item did not carry the run's key material")
	}
}

func TestNewRunAndRunFromEnvelope(t *testing.T) {
	k := kek(t)
	runID := uuid.New()
	run, env, err := NewRun(CipherAESGCM, k, "kek", runID)
	if err != nil {
		t.Fatal(err)
	}
	if run.Cipher != CipherAESGCM {
		t.Errorf("cipher = %q", run.Cipher)
	}
	if run.RunID != runID {
		t.Errorf("run id = %x, want %x", run.RunID, runID)
	}
	if s := run.String(); bytes.Contains([]byte(s), k) {
		t.Errorf("String leaked the KEK: %s", s)
	}

	// Round-trip through the persisted form.
	stored, err := DecodeEnvelope(env.Encode())
	if err != nil {
		t.Fatal(err)
	}
	dek, err := stored.Unwrap(k)
	if err != nil {
		t.Fatal(err)
	}
	again, err := RunFromEnvelope(stored, dek, runID)
	if err != nil {
		t.Fatal(err)
	}
	if again.Item("x").ItemID != run.Item("x").ItemID {
		t.Fatal("a reconstructed Run derives different item identities")
	}
	if !bytes.Equal(again.DEK, run.DEK) {
		t.Fatal("a reconstructed Run has a different DEK")
	}

	if _, _, err := NewRun(CipherAESGCM, nil, "kek", runID); err == nil {
		t.Error("empty KEK accepted")
	}
	if _, err := RunFromEnvelope(nil, dek, runID); err == nil {
		t.Error("nil envelope accepted")
	}
	if _, err := RunFromEnvelope(stored, randBytes(t, 16), runID); !errors.Is(err, ErrKeySize) {
		t.Errorf("short DEK: %v", err)
	}
	// A Run must own its key bytes: mutating the caller's slice afterwards cannot
	// change what the Run derives.
	dek2, err := stored.Unwrap(k)
	if err != nil {
		t.Fatal(err)
	}
	owned, err := RunFromEnvelope(stored, dek2, runID)
	if err != nil {
		t.Fatal(err)
	}
	dek2[0] ^= 0xFF
	if bytes.Equal(owned.DEK, dek2) {
		t.Fatal("Run aliased the caller's DEK slice")
	}
}

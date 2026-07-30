package dedup_test

import (
	"bytes"
	"iter"
	"math/rand"
	"testing"

	"github.com/deziss/movexa/internal/dedup"
)

// deterministicBytes returns n pseudo-random bytes from a FIXED seed —
// math/rand (not crypto/rand, and not a time-based seed), so every test run
// generates byte-for-byte identical fixtures. Reproducibility matters here:
// these tests assert exact hash equality/inequality, which must not depend
// on which run happened to generate which random bytes.
func deterministicBytes(n int, seed int64) []byte {
	rnd := rand.New(rand.NewSource(seed))
	b := make([]byte, n)
	if _, err := rnd.Read(b); err != nil {
		panic(err) // math/rand's Read never errors.
	}
	return b
}

func collectBlocks(t *testing.T, seq iter.Seq2[dedup.Block, error]) []dedup.Block {
	t.Helper()
	var out []dedup.Block
	for b, err := range seq {
		if err != nil {
			t.Fatalf("Split: %v", err)
		}
		out = append(out, b)
	}
	return out
}

// TestSplitContentDefinedBoundariesMatchAcrossDifferentContext is the core
// proof that this is content-defined chunking, not fixed-size chunking.
//
// Construction: two streams share the exact same 50000-byte prefix
// ("pattern") but have different, different-length suffixes after it.
// Split's boundary decision at any position is a purely left-to-right,
// causal function of the bytes at or before that position (see findCut's
// doc comment) — it never looks ahead. So for as long as both streams are
// still reading identical bytes (i.e. still within pattern), the two Split
// calls MUST make identical cut decisions: same fp evolution, same gear
// table lookups, same mask tests, same result. This holds regardless of
// what the (different) suffixes contain, because the algorithm hasn't
// looked at them yet.
//
// A small Chunker (MaxSize well under len(pattern)) makes this a
// mathematical certainty rather than a statistical one: pattern (50000
// bytes) cannot possibly fit in fewer than ceil(50000/4096) = 13 blocks of
// at most MaxSize=4096 bytes each, so there are guaranteed to be several
// interior cut points strictly inside pattern, regardless of its content.
//
// This is the property that makes dedup possible: the same content, however
// it happens to be surrounded, produces the same block hashes.
func TestSplitContentDefinedBoundariesMatchAcrossDifferentContext(t *testing.T) {
	pattern := deterministicBytes(50000, 1)
	suffixA := deterministicBytes(20000, 2) // different content...
	suffixB := deterministicBytes(33333, 3) // ...and a different length, than suffixA.

	c := &dedup.Chunker{MinSize: 256, AvgSize: 1024, MaxSize: 4096}

	streamA := append(append([]byte{}, pattern...), suffixA...)
	streamB := append(append([]byte{}, pattern...), suffixB...)

	blocksA := collectBlocks(t, c.Split(bytes.NewReader(streamA)))
	blocksB := collectBlocks(t, c.Split(bytes.NewReader(streamB)))

	offA, offB := 0, 0
	matched := 0
	for i := 0; i < len(blocksA) && i < len(blocksB); i++ {
		endA := offA + len(blocksA[i].Data)
		endB := offB + len(blocksB[i].Data)
		if endA > len(pattern) || endB > len(pattern) {
			break // this block straddles into the (differing) suffix -- stop comparing.
		}
		if !bytes.Equal(blocksA[i].Hash, blocksB[i].Hash) {
			t.Fatalf("block %d hash differs despite an identical shared prefix: A=%x B=%x", i, blocksA[i].Hash, blocksB[i].Hash)
		}
		if !bytes.Equal(blocksA[i].Data, blocksB[i].Data) {
			t.Fatalf("block %d data differs despite an identical shared prefix (A=%d bytes, B=%d bytes)", i, len(blocksA[i].Data), len(blocksB[i].Data))
		}
		matched++
		offA, offB = endA, endB
	}

	if matched == 0 {
		t.Fatal("no fully-interior blocks found within the shared 50000-byte pattern -- expected at least a dozen given MaxSize=4096")
	}
	if matched < 10 {
		t.Errorf("only %d interior blocks matched, want at least ~12 (50000/4096) -- suspiciously few for a hard MaxSize bound", matched)
	}
	t.Logf("%d leading blocks (%d bytes) matched byte-for-byte across two streams sharing a prefix but differing entirely afterward", matched, offA)
}

// TestSplitDifferentContentProducesDifferentHashes is the complementary
// sanity check: unrelated content must not collide.
func TestSplitDifferentContentProducesDifferentHashes(t *testing.T) {
	c := dedup.NewChunker()
	a := collectBlocks(t, c.Split(bytes.NewReader(deterministicBytes(500, 10))))
	b := collectBlocks(t, c.Split(bytes.NewReader(deterministicBytes(500, 20))))

	if len(a) != 1 || len(b) != 1 {
		t.Fatalf("expected exactly one block each for 500-byte inputs under MinSize=2KiB, got %d and %d", len(a), len(b))
	}
	if bytes.Equal(a[0].Hash, b[0].Hash) {
		t.Fatal("two different 500-byte inputs produced the same hash")
	}
}

// TestSplitIsDeterministic confirms the same content hashes the same way on
// two independent Split calls -- a prerequisite for the blocks table to
// ever produce a dedup hit against a prior run.
func TestSplitIsDeterministic(t *testing.T) {
	content := deterministicBytes(200000, 42)
	c := dedup.NewChunker()

	first := collectBlocks(t, c.Split(bytes.NewReader(content)))
	second := collectBlocks(t, c.Split(bytes.NewReader(content)))

	if len(first) == 0 {
		t.Fatal("Split produced no blocks for a 200000-byte input")
	}
	if len(first) != len(second) {
		t.Fatalf("Split(content) produced %d blocks the first time, %d the second", len(first), len(second))
	}
	for i := range first {
		if !bytes.Equal(first[i].Hash, second[i].Hash) || !bytes.Equal(first[i].Data, second[i].Data) {
			t.Fatalf("block %d differs between two Split calls over the SAME content", i)
		}
	}
}

// TestSplitRoundTripsAllBytes confirms Split loses/duplicates nothing:
// concatenating every yielded block's Data reconstructs the original stream
// exactly, and Length always agrees with len(Data).
func TestSplitRoundTripsAllBytes(t *testing.T) {
	content := deterministicBytes(333333, 7)
	c := &dedup.Chunker{MinSize: 512, AvgSize: 2048, MaxSize: 8192}

	blocks := collectBlocks(t, c.Split(bytes.NewReader(content)))
	if len(blocks) < 2 {
		t.Fatalf("expected multiple blocks for a 333333-byte input with MaxSize=8192, got %d", len(blocks))
	}

	var rebuilt []byte
	for i, b := range blocks {
		if b.Length != int64(len(b.Data)) {
			t.Fatalf("block %d: Length=%d != len(Data)=%d", i, b.Length, len(b.Data))
		}
		if i < len(blocks)-1 && (len(b.Data) < c.MinSize || len(b.Data) > c.MaxSize) {
			t.Errorf("interior block %d size %d out of bounds [%d, %d]", i, len(b.Data), c.MinSize, c.MaxSize)
		}
		rebuilt = append(rebuilt, b.Data...)
	}
	if !bytes.Equal(rebuilt, content) {
		t.Fatal("concatenated blocks do not reconstruct the original content byte-for-byte")
	}
}

// TestSplitEmptyInputYieldsNoBlocks is a basic edge case: nothing in,
// nothing out, no error.
func TestSplitEmptyInputYieldsNoBlocks(t *testing.T) {
	blocks := collectBlocks(t, dedup.NewChunker().Split(bytes.NewReader(nil)))
	if len(blocks) != 0 {
		t.Fatalf("Split(empty) yielded %d blocks, want 0", len(blocks))
	}
}

// TestSplitEarlyStopViaYieldFalse confirms the iter.Seq2 early-stop
// convention works: the consumer can bail out after the first block
// without Split reading (or erroring on) the rest of the stream.
func TestSplitEarlyStopViaYieldFalse(t *testing.T) {
	content := deterministicBytes(333333, 99)
	c := &dedup.Chunker{MinSize: 256, AvgSize: 1024, MaxSize: 4096}

	seen := 0
	for _, err := range c.Split(bytes.NewReader(content)) {
		if err != nil {
			t.Fatalf("Split: %v", err)
		}
		seen++
		break
	}
	if seen != 1 {
		t.Fatalf("expected to see exactly 1 block before stopping, saw %d", seen)
	}
}

func TestNewChunkerDefaults(t *testing.T) {
	c := dedup.NewChunker()
	if c.MinSize != 2<<10 || c.AvgSize != 8<<10 || c.MaxSize != 64<<10 {
		t.Fatalf("NewChunker() = %+v, want Min=2KiB Avg=8KiB Max=64KiB", c)
	}
}

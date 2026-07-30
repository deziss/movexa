// Package dedup implements Movexa's Phase 1 content-addressed block dedup:
// FastCDC-style content-defined chunking (CDC) of a byte stream, BLAKE3
// hashing of each resulting block, and (via internal/store's blocks table)
// a dedup index a caller can consult before re-writing bytes a destination
// already has.
//
// # Scope: local-destination-only (Phase 1)
//
// See docs/DEFERRED.md's "Cross-host content-addressed dedup" row. The
// blocks table is reasoned about as per-destination-Postgres-local: a block
// hash recorded here means only "this destination already holds these bytes
// from some prior run to the SAME destination." There is no cross-host or
// cross-tenant matching, and this package makes no attempt to build one — a
// shared, security-reviewed index reachable from every worker is real,
// deferred design work (does knowing a hash exists leak information about
// another tenant's content?), not a Phase 1 concern. Nothing below assumes
// or requires a single destination; it just doesn't try to solve the harder
// problem yet.
//
// # Dedup blocks vs. transfer chunks — two unrelated concepts
//
// Movexa already has a completely different notion of "chunk" in
// internal/engine / pkg/transport: transport.PlanChunks divides one
// TRANSFER ITEM into fixed-size ranges purely so the engine can move it in
// parallel and checkpoint progress per range (e.g. several goroutines each
// uploading an 8MiB..512MiB range concurrently, sized by
// internal/engine/plan.go's own chunk-sizing heuristic). Those transfer
// chunks are mechanical and fixed-size, chosen for parallelism, and have no
// relationship whatsoever to file content.
//
// This package's Block is a dedup block: a content-defined, variable-size
// span (bounded by Chunker.MinSize/MaxSize, KiB-scale by default — much
// finer-grained than a transfer chunk) whose boundary is determined by the
// bytes themselves via a rolling hash, so identical byte runs anywhere in a
// stream produce identical blocks regardless of their surrounding context
// or absolute offset. A transfer chunk and a dedup block operate at
// different layers and different granularities — do not conflate them, and
// do not assume any alignment between the two.
//
// # Why content-defined chunking beats fixed-size chunking for dedup
//
// Fixed-size chunking (slicing a stream into, say, 8KiB pieces at fixed
// offsets 0, 8192, 16384, ...) means a single byte inserted near the start
// of a file shifts every later boundary, so identical content that has
// merely moved — within a file, or between two otherwise-unrelated files —
// hashes completely differently and never dedups. Content-defined chunking
// instead places a boundary wherever a rolling hash of the local byte
// window satisfies a cheap statistical condition, so the decision depends
// only on nearby content, never on how many bytes came before it in the
// stream — identical content dedups regardless of what surrounds it. See
// cdc_test.go for a direct, deterministic demonstration.
//
// # Implementation choice: hand-rolled FastCDC, not a library
//
// Movexa is CGO_ENABLED=0 always (see AGENTS.md), and go.mod is a shared,
// actively-contended file while multiple agents work in this repository
// concurrently — adding a new dependency for a small, well-understood
// algorithm isn't worth a go.mod race (see docs/DEFERRED.md-adjacent Phase 1
// notes). This package instead hand-rolls FastCDC's core technique in pure
// Go, with zero new runtime dependencies: a Gear-hash rolling checksum
// (Xia et al., "FastCDC: a Fast and Efficient Content-Defined Chunking
// Approach for Data Deduplication", USENIX ATC'16) with normalized chunking
// (a stricter, lower-probability mask below AvgSize to discourage cutting
// too early, and a looser, higher-probability mask from AvgSize up to
// MaxSize to discourage drifting toward the max — concentrating the chunk
// size distribution more tightly around AvgSize than a single fixed mask
// would) and hard Min/Max bounds. BLAKE3 hashing reuses
// github.com/zeebo/blake3, already a Movexa dependency used throughout
// internal/engine and the stream transport — no new hash library either.
package dedup

import (
	"errors"
	"fmt"
	"io"
	"iter"
	"math/bits"

	"github.com/zeebo/blake3"
)

// Chunker holds FastCDC's tunable size bounds for one Split call. The zero
// value works (bounds() fills in NewChunker's defaults for any field left
// zero) but prefer NewChunker for clarity at call sites.
type Chunker struct {
	MinSize int
	AvgSize int
	MaxSize int
}

// NewChunker returns a Chunker with Phase 1's default bounds: 2KiB minimum,
// 8KiB average (target), 64KiB maximum. These are independent of, and much
// finer-grained than, the ENGINE's own transfer-chunk sizing
// (internal/engine/plan.go's 8MiB..512MiB chunk_size) — see the package doc
// comment's "dedup blocks vs. transfer chunks" section; don't conflate the
// two when tuning either.
func NewChunker() *Chunker {
	return &Chunker{MinSize: 2 << 10, AvgSize: 8 << 10, MaxSize: 64 << 10}
}

// Block is one content-defined block yielded by Split, with its BLAKE3
// hash. Data holds the block's own bytes; the caller decides whether to
// keep them (e.g. to actually write) or discard them once it knows whether
// Hash is already present in the dedup index (internal/store's blocks
// table via Store.GetBlock/UpsertBlock).
type Block struct {
	Hash   []byte
	Data   []byte
	Length int64
}

// bounds normalizes the Chunker's fields: NewChunker's defaults fill in any
// field left at its zero value, and an inconsistent ordering (e.g. Max <
// Avg) is repaired rather than left to produce pathological behavior.
func (c *Chunker) bounds() (minSize, avgSize, maxSize int) {
	minSize, avgSize, maxSize = c.MinSize, c.AvgSize, c.MaxSize
	if minSize <= 0 {
		minSize = 2 << 10
	}
	if avgSize <= 0 {
		avgSize = 8 << 10
	}
	if maxSize <= 0 {
		maxSize = 64 << 10
	}
	if avgSize < minSize {
		avgSize = minSize
	}
	if maxSize < avgSize {
		maxSize = avgSize
	}
	return minSize, avgSize, maxSize
}

// Split reads r to EOF and yields content-defined blocks in stream order,
// each already hashed with BLAKE3. It buffers at most MaxSize bytes at a
// time, so it's safe to use on arbitrarily large streams without reading
// the whole thing into memory.
//
// Iteration stops early, without a final error, if the consumer's yield
// returns false (the normal iter.Seq2 early-stop convention — see
// connector.Session.Discover for the same pattern elsewhere in this
// codebase). A read error other than io.EOF is reported as a final
// (Block{}, err) pair.
func (c *Chunker) Split(r io.Reader) iter.Seq2[Block, error] {
	minSize, avgSize, maxSize := c.bounds()
	base := avgBits(avgSize)
	maskS := lowMask(base + 2) // stricter: discourages cutting before AvgSize.
	maskL := lowMask(base - 2) // looser: discourages drifting past AvgSize toward MaxSize.

	return func(yield func(Block, error) bool) {
		buf := make([]byte, 0, maxSize)
		var readErr error

		for {
			// Top up the buffer to MaxSize; a no-op once readErr is set —
			// nothing more will ever arrive once we've seen EOF or a real
			// error.
			for len(buf) < maxSize && readErr == nil {
				free := buf[len(buf):cap(buf)]
				n, err := r.Read(free)
				buf = buf[:len(buf)+n]
				if err != nil {
					readErr = err
				}
			}

			if len(buf) == 0 {
				if readErr != nil && !errors.Is(readErr, io.EOF) {
					yield(Block{}, fmt.Errorf("dedup: read: %w", readErr))
				}
				return
			}

			atEnd := readErr != nil // EOF or a real error: no more bytes will ever follow what's buffered now.
			cut := findCut(buf, minSize, avgSize, maxSize, maskS, maskL, atEnd)

			data := make([]byte, cut)
			copy(data, buf[:cut])
			sum := blake3.Sum256(data)
			if !yield(Block{Hash: sum[:], Data: data, Length: int64(cut)}, nil) {
				return
			}

			remaining := copy(buf, buf[cut:]) // shift the unconsumed tail to the front; copy handles the overlap safely.
			buf = buf[:remaining]

			if remaining == 0 && readErr != nil {
				if !errors.Is(readErr, io.EOF) {
					yield(Block{}, fmt.Errorf("dedup: read: %w", readErr))
				}
				return
			}
		}
	}
}

// findCut returns how many leading bytes of buf make up the next block.
// buf holds between 1 and MaxSize bytes; atEnd is true once the caller
// knows no further bytes will ever be appended (EOF, or a terminal read
// error already observed) — only then is a short final block (below
// minSize) acceptable. findCut always returns a value in [1, len(buf)].
//
// The scan is a left-to-right, causal function of buf alone: the decision
// at position i never depends on anything beyond i, which is exactly what
// makes two streams sharing an identical prefix produce identical blocks
// for as long as that shared prefix lasts, regardless of what follows it
// in either stream (see cdc_test.go).
func findCut(buf []byte, minSize, avgSize, maxSize int, maskS, maskL uint64, atEnd bool) int {
	n := len(buf)
	if atEnd && n <= minSize {
		return n
	}
	limit := min(n, maxSize)
	if minSize >= limit {
		return limit
	}
	mid := min(avgSize, limit)

	var fp uint64
	i := minSize
	for ; i < mid; i++ {
		fp = (fp << 1) + gearTable[buf[i]]
		if fp&maskS == 0 {
			return i + 1
		}
	}
	for ; i < limit; i++ {
		fp = (fp << 1) + gearTable[buf[i]]
		if fp&maskL == 0 {
			return i + 1
		}
	}
	return limit
}

// avgBits returns round(log2(avg)) clamped to a sane range, so
// maskS/maskL's bit-count offsets (±2) always stay within lowMask's valid
// range regardless of how a caller configured AvgSize.
func avgBits(avg int) uint {
	if avg < 4 {
		avg = 4
	}
	n := bits.Len(uint(avg)) - 1
	if n < 4 {
		n = 4
	}
	if n > 60 {
		n = 60
	}
	return uint(n)
}

// lowMask returns a mask with the low numBits bits set. Matching it against
// a well-mixed 64-bit fingerprint (see gearTable) with `fp&mask == 0`
// accepts roughly 1-in-2^numBits positions, independent of where in the
// stream that position falls — the statistical condition normalized
// chunking relies on.
func lowMask(numBits uint) uint64 {
	if numBits < 1 {
		numBits = 1
	}
	if numBits > 63 {
		numBits = 63
	}
	return uint64(1)<<numBits - 1
}

// gearTableSize is the number of distinct byte values a Gear hash table
// needs — one 64-bit weight per possible input byte.
const gearTableSize = 256

// gearTable holds FastCDC's per-byte pseudo-random 64-bit weights (the
// "Gear hash": fp = (fp << 1) + gearTable[b] for each byte b examined).
// Built once, deterministically, from a fixed seed via splitmix64 (a small,
// well-known bit-mixing function) — NOT from crypto/rand or a time-based
// seed. This determinism is load-bearing: the same content must hash to
// the same block boundaries on every run, on every machine, or the dedup
// index (keyed by block hash in internal/store's blocks table) would never
// produce a hit against a prior run's recorded blocks.
var gearTable = buildGearTable()

func buildGearTable() [gearTableSize]uint64 {
	var t [gearTableSize]uint64
	var x uint64
	for i := range t {
		x += 0x9E3779B97F4A7C15 // splitmix64's golden-ratio increment.
		z := x
		z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9
		z = (z ^ (z >> 27)) * 0x94D049BB133111EB
		z = z ^ (z >> 31)
		t[i] = z
	}
	return t
}

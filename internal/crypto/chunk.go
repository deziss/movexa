package crypto

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash"

	"github.com/zeebo/blake3"
)

// Chunk framing: the fixed, self-describing prefix written in front of every
// encrypted chunk.
//
//	[0]     frameVersion
//	[1]     cipherID
//	[2:6]   plaintext length, big-endian uint32
//	[6:14]  item sequence, big-endian uint64 (the transfer item's UUID low half)
//	[14:18] frame sequence within the item, big-endian uint32
//
// then the AEAD ciphertext with its tag appended. The header is authenticated as
// associated data, so a frame cannot be moved to another position, another
// item, or another plaintext length without failing to open. That is what stops
// an attacker with write access to the destination from replaying frame 3 in
// place of frame 7 -- a rearrangement that plain CTR-mode encryption would not
// detect.
const (
	frameVersion byte = 1
	frameHeader  int  = 18
	// TagSize is the authentication tag both AEADs append.
	TagSize = 16
)

// ErrFrame means a buffer is not a recognisable frame. Distinct from
// ErrDecrypt on purpose: "that is not Movexa ciphertext" is worth telling an
// operator who pointed an encrypted job at a destination still holding a
// previous, unencrypted run's plaintext.
var ErrFrame = errors.New("crypto: not a movexa encrypted chunk frame")

// BLAKE3 DeriveKey domain-separation strings. Both are versioned because
// changing either orphans data already written.
const (
	// KeyContext separates per-item chunk subkeys from every other hash Movexa
	// computes.
	KeyContext = "movexa/chunkkey/v1"
	// MerkleContext separates Merkle internal nodes from chunk subkeys and from
	// the plain blake3 digests the transports compute over chunk bytes.
	MerkleContext = "movexa/merkle/v1"
)

// itemSeqNo folds an item's 16-byte UUID into the 8 bytes the frame and nonce
// carry. Truncation is not a collision risk: the value only has to distinguish
// items within one run, and the run prefix and part number vary independently.
// It is unexported so every caller reaches it through the same function and no
// site picks a different eight bytes.
func itemSeqNo(itemID [16]byte) uint64 {
	return binary.BigEndian.Uint64(itemID[8:])
}

// ItemContext derives one item's chunk subkey from the run's DEK.
//
// Two-level keying -- one DEK per run, one derived subkey per item -- buys two
// things. Chunk nonces need only be unique within an item, so the part number
// alone suffices instead of a counter that must stay unique across everything a
// run touches. And a leaked subkey compromises one object rather than the run,
// because it cannot be applied to a different item.
//
// DeriveKey rather than a plain hash is the point: it domain-separates, so these
// bytes can never coincide with a Merkle digest no matter what a bug or an
// attacker feeds either function.
func ItemContext(dek []byte, runID, itemID [16]byte) ([]byte, error) {
	if err := validateKey(dek); err != nil {
		return nil, err
	}
	h := blake3.NewDeriveKey(KeyContext)
	_, _ = h.Write(runID[:])
	_, _ = h.Write(itemID[:])
	_, _ = h.Write(dek)
	return h.Sum(nil), nil
}

// InternalDigest is a Merkle internal node: BLAKE3-DeriveKey over the ordered
// child digests, under a context string distinct from KeyContext.
//
// This replaces hashing the concatenation of leaf digests, which would be a
// second-preimage hazard: whoever controls leaf bytes could make one item's
// leaf stream imitate another item's internal node. Distinct contexts put the
// two node types in different hash domains.
func InternalDigest(childDigests ...[]byte) []byte {
	h := blake3.NewDeriveKey(MerkleContext)
	for _, d := range childDigests {
		_, _ = h.Write(d)
	}
	return h.Sum(nil)
}

// NewHash returns the streaming hash used for chunk-level and whole-item leaf
// digests. Encryption changes which bytes go in (ciphertext, not plaintext), not
// which hash, so this is exposed to keep the engine's digest computation and
// internal/engine/verify.go's re-hash byte-identical by construction.
func NewHash() hash.Hash { return blake3.New() }

// nonceFor builds the 12-byte nonce for one frame: runPrefix || itemSeq ||
// frameSeq. See the package doc for the reuse-safety argument.
//
// frameSeq counts from 0, and no lower bound is imposed because 0 is a
// legitimate first frame -- the guarantee comes from frameSeq being distinct per
// frame within an item, and itemSeq/runPrefix being distinct per item/run.
func nonceFor(runPrefix []byte, seq uint64, frameSeq uint32) ([]byte, error) {
	if len(runPrefix) != runPrefixSize {
		return nil, fmt.Errorf("crypto: run prefix must be %d bytes, got %d", runPrefixSize, len(runPrefix))
	}
	n := make([]byte, 12)
	copy(n, runPrefix)
	binary.BigEndian.PutUint64(n[4:], seq)
	binary.BigEndian.PutUint32(n[8:], frameSeq)
	return n, nil
}

// maxFramePlaintext bounds one frame at 4 GiB, the header's uint32 length field.
// The real frame size is CryptoFrameSize (1 MiB), so this is a sanity bound that
// exists so a corrupt header is rejected instead of sizing an enormous buffer.
const maxFramePlaintext = 1<<32 - 1

// SealFrame encrypts one crypto frame of one item and returns the framed bytes
// to write at that frame's destination offset.
//
// frameSeq is this frame's index within the item, counting from 0 across the
// whole item. It is not the engine's chunk/part number: a chunk spans
// ChunkSize/CryptoFrameSize frames, and numbering frames within the item keeps
// the nonce unique per frame no matter how the engine happens to slice the item
// into chunks. That decoupling is the point -- changing the chunk size on a
// resumed run cannot make two frames collide.
//
// The plaintext length is taken from len(plaintext) and simultaneously written
// into the authenticated header, so a reader that is handed a truncated frame
// fails closed instead of returning short data.
func SealFrame(c Cipher, dek, runPrefix []byte, runID, itemID [16]byte, frameSeq uint32, plaintext []byte) ([]byte, error) {
	sub, err := ItemContext(dek, runID, itemID)
	if err != nil {
		return nil, err
	}
	return SealFrameWithSubkey(c, sub, runPrefix, itemID, frameSeq, plaintext)
}

// SealFrameWithSubkey is SealChunk after the per-item subkey has been derived
// once. Sealing a large object means thousands of frames, and deriving the
// subkey per frame would put a BLAKE3-DeriveKey on the hot path for no added
// security -- it depends only on (DEK, runID, itemID), none of which change
// within an item. Callers must obtain sub from ItemContext with the same
// itemID passed here.
func SealFrameWithSubkey(c Cipher, sub, runPrefix []byte, itemID [16]byte, frameSeq uint32, plaintext []byte) ([]byte, error) {
	plainLen := int64(len(plaintext))
	if plainLen > maxFramePlaintext {
		return nil, fmt.Errorf("crypto: frame plaintext length %d out of range [0,%d]", plainLen, maxFramePlaintext)
	}
	seq := itemSeqNo(itemID)
	nonce, err := nonceFor(runPrefix, seq, frameSeq)
	if err != nil {
		return nil, err
	}
	hdr := makeHeader(c, seq, frameSeq, plainLen)
	a, err := aeadFor(c, sub)
	if err != nil {
		return nil, err
	}
	out := make([]byte, 0, frameHeader+len(plaintext)+a.Overhead())
	out = append(out, hdr...)
	return a.Seal(out, nonce, plaintext, hdr), nil
}

// OpenFrame decrypts one framed frame, given the frame sequence it is expected
// to be. Passing the expected value rather than trusting the header is what
// makes mispositioning detectable: a frame copied to another offset fails to
// authenticate because its own header, authenticated as associated data,
// disagrees with where the reader found it.
func OpenFrame(c Cipher, dek, runPrefix []byte, runID, itemID [16]byte, frameSeq uint32, framed []byte) ([]byte, error) {
	if len(framed) < frameHeader+TagSize {
		return nil, ErrFrame
	}
	if framed[0] != frameVersion {
		return nil, fmt.Errorf("%w: version %d", ErrFrame, framed[0])
	}
	if framed[1] != cipherID(c) {
		return nil, fmt.Errorf("%w: frame is cipher id %d, run chose %q", ErrFrame, framed[1], c)
	}
	hdrSeq := binary.BigEndian.Uint64(framed[6:14])
	hdrFrameSeq := binary.BigEndian.Uint32(framed[14:18])
	plainLen := int64(binary.BigEndian.Uint32(framed[2:6]))
	if hdrSeq != itemSeqNo(itemID) || hdrFrameSeq != frameSeq {
		return nil, fmt.Errorf("%w: header says item %d frame %d, found at item %d frame %d",
			ErrDecrypt, hdrSeq, hdrFrameSeq, itemSeqNo(itemID), frameSeq)
	}

	sub, err := ItemContext(dek, runID, itemID)
	if err != nil {
		return nil, err
	}
	nonce, err := nonceFor(runPrefix, hdrSeq, hdrFrameSeq)
	if err != nil {
		return nil, err
	}
	a, err := aeadFor(c, sub)
	if err != nil {
		return nil, err
	}
	body := framed[frameHeader:]
	if len(body) < a.Overhead() {
		return nil, ErrFrame
	}
	plain, err := a.Open(nil, nonce, body, framed[:frameHeader])
	if err != nil {
		return nil, ErrDecrypt
	}
	if int64(len(plain)) != plainLen {
		// Unreachable while the AEAD holds. Asserted because a disagreement
		// would shift every later frame off its expected offset, turning one
		// bad frame into silent corruption of everything after it.
		return nil, ErrDecrypt
	}
	return plain, nil
}

func makeHeader(c Cipher, seq uint64, frameSeq uint32, plainLen int64) []byte {
	h := make([]byte, frameHeader)
	h[0] = frameVersion
	h[1] = cipherID(c)
	binary.BigEndian.PutUint32(h[2:6], uint32(plainLen))
	binary.BigEndian.PutUint64(h[6:14], seq)
	binary.BigEndian.PutUint32(h[14:18], frameSeq)
	return h
}

// FrameSize is how many bytes one frame of plainLen plaintext occupies.
func FrameSize(plainLen int64) int64 { return int64(frameHeader) + plainLen + TagSize }

// CryptoFrameSize is the plaintext span one AEAD call protects.
//
// It is deliberately *not* the engine's chunk size. The engine's chunks run from
// 8 MiB to 512 MiB, and sealing a frame requires holding the whole frame in
// memory before the tag can be produced; buffering 512 MiB per concurrent chunk
// would make an encrypted run's memory proportional to a number the engine picks
// for transfer efficiency, which is the wrong coupling. At 1 MiB the buffer is
// bounded and fixed regardless of chunk size, and it stays small enough that
// detecting one corrupt frame costs at most 1 MiB of re-transfer.
//
// ChunkCryptoFrameSize is what the engine uses to keep its chunk boundaries a
// whole number of crypto frames apart, which is what makes a chunk's ciphertext
// start offset computable from its plaintext offset without a table.
const CryptoFrameSize int64 = 1 << 20

// ChunkStride is the ciphertext size of one full crypto frame.
func ChunkStride() int64 { return FrameSize(CryptoFrameSize) }

// AlignChunkSize rounds an engine chunk size up to a whole multiple of
// CryptoFrameSize so that every chunk boundary is also a crypto-frame boundary.
// The last chunk of an item is still short, and that is fine: only the *start*
// of each chunk has to be predictable.
func AlignChunkSize(chunkSize int64) int64 {
	if chunkSize <= 0 {
		return 0
	}
	if chunkSize <= CryptoFrameSize {
		return CryptoFrameSize
	}
	if r := chunkSize % CryptoFrameSize; r != 0 {
		chunkSize += CryptoFrameSize - r
	}
	return chunkSize
}

// FramedSize is the destination size of an item whose plaintext size is size.
// Anything that fills in connector.Object.Size or compares a destination Stat
// must use this rather than the plaintext size: on an encrypted run the two
// differ, and reporting the plaintext size would fail the engine's own size
// check on every item.
func FramedSize(size int64) int64 {
	if size <= 0 {
		return 0
	}
	full := size / CryptoFrameSize
	rem := size % CryptoFrameSize
	n := full * ChunkStride()
	if rem != 0 {
		n += FrameSize(rem)
	}
	return n
}

// FrameCount is how many crypto frames cover size plaintext bytes.
func FrameCount(size int64) int64 {
	if size <= 0 {
		return 0
	}
	n := size / CryptoFrameSize
	if size%CryptoFrameSize != 0 {
		n++
	}
	return n
}

// DstOffsetForPlaintext maps a plaintext offset within an item to the offset of
// the frame carrying it. It is exact only for plaintext offsets that begin a
// frame or lie inside one; an offset is always inside some frame, so this cannot
// fail for a valid input.
func DstOffsetForPlaintext(plainOffset int64) int64 {
	if plainOffset <= 0 {
		return 0
	}
	return (plainOffset / CryptoFrameSize) * ChunkStride()
}

// PlaintextOffsetForDst maps a destination offset to the plaintext offset it
// carries, and reports false when the offset does not begin plaintext.
//
// Two kinds of offset do begin plaintext: a frame boundary, which is where every
// engine chunk starts, and an offset inside a frame's encrypted payload. A
// position inside a frame's header or tag bytes corresponds to no plaintext at
// all, so a ranged read starting there cannot be answered by decrypting a single
// frame and the caller must reject it rather than guess.
//
// The check is structural only: it cannot say whether the bytes at dstOffset are
// really ciphertext, which is what opening the frame is for.
func PlaintextOffsetForDst(dstOffset int64) (plainOffset int64, ok bool) {
	if dstOffset < 0 {
		return 0, false
	}
	frame := dstOffset / ChunkStride()
	inside := dstOffset % ChunkStride()
	data := inside - int64(frameHeader)
	switch {
	case inside == 0:
		// Start of a frame, and so of its payload: the case every chunk-aligned
		// chunk_state offset falls in.
		return frame * CryptoFrameSize, true
	case data >= 0 && data < CryptoFrameSize:
		return frame*CryptoFrameSize + data, true
	default:
		return 0, false
	}
}

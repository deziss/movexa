// Package crypto implements Movexa's client-side envelope encryption: the
// bytes a job copies are confidential on the destination, and the destination
// never holds a key that could read them.
//
// # Envelope
//
// Each run gets a fresh 256-bit data encryption key (DEK). The DEK encrypts
// the payload; a key encryption key (KEK), supplied by the operator as a
// secret reference (see internal/secret) and never stored, encrypts the DEK.
// What gets persisted -- on the runs row, and therefore in API responses and
// backups -- is only the wrapped DEK, a small self-describing blob (see
// envelope.go). Rotating the KEK means re-wrapping one 32-byte key per run,
// not re-encrypting a petabyte.
//
// # Nonce discipline, and why it is not negotiable
//
// AES-GCM and ChaCha20-Poly1305 both fail catastrophically if a key is ever
// used twice with the same nonce: the XOR of two ciphertexts leaks the XOR of
// two plaintexts, and the authentication key can be recovered, letting an
// attacker produce tags that verify. A 96-bit random nonce makes that merely
// improbable past roughly 2^32 chunks per key (the birthday bound), which is
// not a bound a migration tool gets to assume: the same DEK is reused across
// resumes, retries and re-runs, and a counter that is re-randomised after a
// crash is exactly how nonce reuse happens in practice.
//
// So nonces are derived, never sampled per chunk. Only the run's DEK is
// random; every nonce is a deterministic function of values that are already
// durable in the database:
//
//	nonce = runPrefix(4B) || itemSeq(8B) || frameSeq(4B)
//
// runPrefix comes from the DEK envelope, which is generated once per run and
// written before any chunk. itemSeq is derived from the transfer item's
// identifier, assigned at Plan time and stable for the life of the run.
// frameSeq is the frame's index within the item, counting from 0 across the
// whole item.
//
// frameSeq is deliberately the *frame* index and not the engine's chunk or part
// number. A chunk spans several 1 MiB crypto frames, and the engine's chunk size
// is a tuning decision that a resumed run is free to make differently --
// internal/engine picks it from the object size. Deriving a nonce from
// something the engine may recompute would let a resume that resized chunks
// reuse a nonce on two frames. Numbering frames within the item makes the nonce
// depend only on (run, item, byte offset), which a resume cannot change.
//
// Two different frames of one run therefore differ in at least one of itemSeq or
// frameSeq, and a resumed run reconstructs byte-identical nonces -- which it
// must, since it has to decrypt chunks the pre-crash attempt wrote. The
// construction cannot repeat a nonce within a run, and two runs differ in
// runPrefix with the same probability a random nonce would. It is reuse-proof
// rather than reuse-unlikely.
//
// # What the digests hash: ciphertext
//
// internal/engine's Verify and Resume stages re-read the destination and
// compare BLAKE3 digests against chunk_state.digest (see
// verifyChunkedContent in internal/engine/verify.go). Those digests are
// deliberately over ciphertext, so verification needs no key: a Movexa node
// auditing a destination it holds no key for can still prove the bytes it sees
// are the bytes it wrote. Hashing plaintext would either require shipping the
// DEK to the verifying node or silently degrade Verify to a size check.
//
// The consequence -- that a digest no longer proves the *plaintext* is intact --
// does not need a second digest column, because the AEAD already closes it. A
// ciphertext authenticates only under the key that produced it, so a destination
// that holds ciphertext which verifies under this run's DEK cannot have been
// altered by anyone who does not hold that key: authenticity of the ciphertext
// binds it to the plaintext at Plan time without a plaintext digest being
// stored, and without shipping a key to the verifying node. Storing a plaintext
// Merkle root as well would add a column, a migration, and a second digest to
// keep consistent, and would buy something only in the case where the run's DEK
// has since been destroyed -- at which point nothing else about the run can be
// read either.
//
// Resume still forces checksum verification per AGENTS.md, and that check stays
// meaningful: it detects bit-rot and truncation in the ciphertext.
//
// # Chunk framing
//
// Each frame is independently encrypted and self-describing (see chunk.go), so a
// random-writer transport can place chunk N at its ciphertext offset without
// reading chunks 1..N-1, and a resumed run can decrypt any single frame from
// (its bytes, the DEK) alone. The header is authenticated as associated data, so
// a frame replayed at another offset, in another item, or with another length
// fails to open -- a rearrangement that unauthenticated mode encryption would
// not detect.
//
// The cost is an 18-byte header plus the 16-byte authentication tag per 1 MiB
// frame, about 0.003% overhead, and it is charged per frame rather than per
// engine chunk precisely so the cost does not scale with the chunk size the
// engine picks for transfer efficiency.
package crypto

import (
	"errors"
	"fmt"
)

// Cipher names a symmetric AEAD an operator can select in a job spec.
type Cipher string

const (
	// CipherAESGCM is AES-256-GCM, the default: hardware AES-NI makes it
	// roughly 2-4 GB/s on x86, far ahead of everything else where available.
	CipherAESGCM Cipher = "aes-256-gcm"
	// CipherChaCha20Poly1305 wins where AES-NI is absent (older or
	// virtualised x86, most ARM) and has no cache-dependent table lookups, so
	// it is the safer choice on shared hardware. Same 256-bit key.
	CipherChaCha20Poly1305 Cipher = "chacha20-poly1305"
)

// DefaultCipher is what a spec gets when it asks for encryption without
// naming a cipher.
const DefaultCipher = CipherAESGCM

// ParseCipher validates a cipher name from a job spec. Empty means "use the
// default" and is accepted; anything unrecognised is refused at spec admission
// rather than at the first chunk, so a typo fails the job before it has
// written anything.
func ParseCipher(s string) (Cipher, error) {
	switch c := Cipher(s); c {
	case "":
		return DefaultCipher, nil
	case CipherAESGCM, CipherChaCha20Poly1305:
		return c, nil
	default:
		return "", fmt.Errorf("crypto: unknown cipher %q (want %q or %q)", s, CipherAESGCM, CipherChaCha20Poly1305)
	}
}

// KeySize is the DEK and KEK width in bytes. Both ciphers take a 32-byte key.
const KeySize = 32

// Errors callers branch on.
var (
	// ErrDecrypt is returned for every failure to authenticate a chunk: wrong
	// key, wrong nonce, or a modified header or ciphertext. AEAD makes those
	// indistinguishable by design, and distinguishing them here would hand an
	// attacker an oracle.
	ErrDecrypt = errors.New("crypto: decryption failed")
	// ErrKeySize is a configuration error: a key of the wrong width, e.g. a
	// KEK whose secret reference resolved to a human-chosen passphrase.
	ErrKeySize = errors.New("crypto: key must be 32 bytes")
	// ErrCorruptEnvelope is a wrapped-DEK blob that is truncated or carries an
	// unsupported version or scheme.
	ErrCorruptEnvelope = errors.New("crypto: corrupt key envelope")
)

// validateKey guards the one invariant the AEAD constructors assume.
func validateKey(k []byte) error {
	if len(k) != KeySize {
		return fmt.Errorf("%w: got %d", ErrKeySize, len(k))
	}
	return nil
}

package crypto

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"

	"golang.org/x/crypto/chacha20poly1305"
	"golang.org/x/crypto/hkdf"
)

// Serialisation format for a wrapped-DEK envelope. Bumping envelopeVersion is
// a breaking change to persisted data; adding a KEK scheme is not, and gets its
// own kekScheme value.
const envelopeVersion byte = 1

// KEK schemes. The scheme is recorded in the envelope so that loading a run
// reports "this needs a raw-32 KEK" instead of silently deriving a different
// key from the same secret and failing with an authentication error.
const (
	kekHKDFSHA256 byte = 1 // a raw secret, stretched with HKDF-SHA256
	kekRaw32      byte = 2 // a secret that already IS 32 bytes of key material
)

// runPrefixSize is the per-run random component of every nonce. See the
// package doc: it is the only random part of the nonce, and it lives in the
// envelope so a resumed run recovers it.
const runPrefixSize = 4

// Envelope is a run's key material in the form that is safe to persist: the
// DEK wrapped under a KEK, plus everything needed to rebuild that run's nonces.
// Cipher is stored here rather than read from the spec so that a run resumed
// after its job definition is edited still decrypts what it already wrote.
type Envelope struct {
	Cipher    Cipher
	KEKScheme byte
	KeyID     string // the KEK's identifier, for ops and re-wrap tooling
	RunPrefix []byte // runPrefixSize random bytes, first field of every nonce
	Wrapped   []byte // the DEK, encrypted under the KEK

	dek []byte // plaintext DEK, held only on the object NewEnvelope returned
}

// NewEnvelope generates a fresh DEK for a run and wraps it under kek.
//
// kek is whatever the run's encryption.kek secret reference resolved to. It is
// stretched with HKDF-SHA256 unless it is already 32 bytes (see deriveKEK), so
// pointing the reference at a passphrase yields a working, if weak, setup
// rather than a hard error at the first chunk.
func NewEnvelope(c Cipher, kek []byte, keyID string) (*Envelope, error) {
	pc, err := ParseCipher(string(c))
	if err != nil {
		return nil, err
	}
	dek := make([]byte, KeySize)
	if _, err := rand.Read(dek); err != nil {
		return nil, fmt.Errorf("crypto: generate DEK: %w", err)
	}
	prefix := make([]byte, runPrefixSize)
	if _, err := rand.Read(prefix); err != nil {
		return nil, fmt.Errorf("crypto: generate run prefix: %w", err)
	}

	scheme, key, err := deriveKEK(kek)
	if err != nil {
		return nil, err
	}
	wrapped, err := sealWith(pc, key, nil, dek)
	if err != nil {
		return nil, err
	}
	return &Envelope{
		Cipher:    pc,
		KEKScheme: scheme,
		KeyID:     keyID,
		RunPrefix: prefix,
		Wrapped:   wrapped,
		dek:       dek,
	}, nil
}

// DEK returns the run's plaintext data key. An envelope decoded from storage
// does not have one until Unwrap supplies the KEK, so this reports false and
// callers must fall back to Unwrap.
func (e *Envelope) DEK() ([]byte, bool) {
	if len(e.dek) != KeySize {
		return nil, false
	}
	return append([]byte(nil), e.dek...), true
}

// Encode serialises e for a BYTEA column:
//
//	[version][kekScheme][cipherID][keyIDLen][keyID][runPrefix][wrapped]
//
// Self-describing so a future reader can migrate old rows deliberately rather
// than by guessing.
func (e *Envelope) Encode() []byte {
	keyID := []byte(e.KeyID)
	if len(keyID) > 255 {
		// A KEK id longer than this is a misconfiguration, not data worth
		// truncating: it is what an operator uses to find the key.
		panic(fmt.Sprintf("crypto: KEK key id of %d bytes exceeds 255", len(keyID)))
	}
	out := make([]byte, 0, 5+len(keyID)+runPrefixSize+len(e.Wrapped))
	out = append(out, envelopeVersion, e.KEKScheme, cipherID(e.Cipher), byte(len(keyID)))
	out = append(out, keyID...)
	out = append(out, e.RunPrefix...)
	return append(out, e.Wrapped...)
}

// DecodeEnvelope parses what Encode produced. It does not need the KEK, so it
// works when loading a run whose key is unavailable to this node -- the normal
// state for a node that only reports status.
func DecodeEnvelope(b []byte) (*Envelope, error) {
	const header = 4
	if len(b) < header {
		return nil, fmt.Errorf("%w: %d bytes", ErrCorruptEnvelope, len(b))
	}
	if b[0] != envelopeVersion {
		return nil, fmt.Errorf("%w: unsupported format version %d", ErrCorruptEnvelope, b[0])
	}
	idLen := int(b[3])
	if len(b) < header+idLen+runPrefixSize+1 {
		return nil, fmt.Errorf("%w: truncated key id, run prefix, or wrapped key", ErrCorruptEnvelope)
	}
	c, err := cipherFromID(b[2])
	if err != nil {
		return nil, err
	}
	// The scheme is checked here rather than left for Unwrap because it is
	// knowable without the KEK: a row written by a newer Movexa that invented a
	// third scheme should say "unsupported format" on load, not fail later as an
	// authentication error once an operator has supplied the right key.
	switch b[1] {
	case kekHKDFSHA256, kekRaw32:
	default:
		return nil, fmt.Errorf("%w: unsupported KEK scheme %d", ErrCorruptEnvelope, b[1])
	}
	rest := b[header+idLen:]
	return &Envelope{
		Cipher:    c,
		KEKScheme: b[1],
		KeyID:     string(b[header : header+idLen]),
		RunPrefix: rest[:runPrefixSize],
		Wrapped:   rest[runPrefixSize:],
	}, nil
}

// Unwrap recovers the run's DEK from the wrapped blob and the operator's KEK.
// The result is live heap holding a plaintext key: never format, log, or
// persist it, and let it go out of scope promptly.
func (e *Envelope) Unwrap(kek []byte) ([]byte, error) {
	if d, ok := e.DEK(); ok {
		return d, nil
	}
	scheme, key, err := deriveKEK(kek)
	if err != nil {
		return nil, err
	}
	if scheme != e.KEKScheme {
		return nil, fmt.Errorf("%w: envelope was wrapped with KEK scheme %d, this secret implies %d",
			ErrCorruptEnvelope, e.KEKScheme, scheme)
	}
	dek, err := openWith(e.Cipher, key, nil, e.Wrapped)
	if err != nil {
		// A wrong KEK is indistinguishable from corruption, and must stay so.
		return nil, ErrDecrypt
	}
	if len(dek) != KeySize {
		return nil, ErrCorruptEnvelope
	}
	return dek, nil
}

// deriveKEK turns an operator-supplied secret into (scheme, 32-byte key).
//
// A secret of exactly 32 bytes is taken as key material, which is what an
// operator who generated it with "openssl rand 32" intends. Anything else is
// stretched with HKDF-SHA256 under a fixed context string, which keeps Movexa's
// KEKs independent of any other use of the same secret and gives a short
// passphrase the full 256-bit key width. HKDF is not a password hash -- it does
// not slow brute force -- so encryption.kek must reference a high-entropy
// secret.
func deriveKEK(secret []byte) (byte, []byte, error) {
	if len(secret) == 0 {
		return 0, nil, errors.New("crypto: empty KEK")
	}
	if len(secret) == KeySize {
		return kekRaw32, append([]byte(nil), secret...), nil
	}
	hk := hkdf.New(sha256.New, secret, []byte("movexa/kek/v1"), nil)
	key := make([]byte, KeySize)
	if _, err := io.ReadFull(hk, key); err != nil {
		return 0, nil, fmt.Errorf("crypto: derive KEK: %w", err)
	}
	return kekHKDFSHA256, key, nil
}

// sealWith encrypts plaintext under key with an all-zero nonce. That is sound
// here and only here: every key passed to it is freshly generated random
// material used to protect exactly one message. A previously persisted key
// would break that, which is why chunk traffic goes through nonceFor instead and
// this function deliberately exposes no nonce parameter to get wrong.
func sealWith(c Cipher, key, aad, plaintext []byte) ([]byte, error) {
	a, err := aeadFor(c, key)
	if err != nil {
		return nil, err
	}
	return a.Seal(nil, make([]byte, a.NonceSize()), plaintext, aad), nil
}

func openWith(c Cipher, key, aad, ciphertext []byte) ([]byte, error) {
	a, err := aeadFor(c, key)
	if err != nil {
		return nil, err
	}
	if len(ciphertext) < a.Overhead() {
		return nil, ErrDecrypt
	}
	return a.Open(nil, make([]byte, a.NonceSize()), ciphertext, aad)
}

// aeadFor builds one cipher instance. Both AEADs take a 96-bit nonce and
// produce a 128-bit tag, which is what lets nonce use one fixed layout
// regardless of which cipher a run chose.
func aeadFor(c Cipher, key []byte) (cipher.AEAD, error) {
	if err := validateKey(key); err != nil {
		return nil, err
	}
	switch Cipher(c) {
	case CipherAESGCM:
		b, err := aes.NewCipher(key)
		if err != nil {
			return nil, err
		}
		return cipher.NewGCM(b)
	case CipherChaCha20Poly1305:
		return chacha20poly1305.New(key)
	default:
		if _, err := ParseCipher(string(c)); err != nil {
			return nil, err
		}
		return nil, fmt.Errorf("crypto: cipher %q is not implemented", c)
	}
}

func cipherID(c Cipher) byte {
	switch Cipher(c) {
	case CipherAESGCM:
		return 1
	case CipherChaCha20Poly1305:
		return 2
	default:
		return 0
	}
}

func cipherFromID(id byte) (Cipher, error) {
	switch id {
	case 1:
		return CipherAESGCM, nil
	case 2:
		return CipherChaCha20Poly1305, nil
	default:
		return "", fmt.Errorf("%w: unknown cipher id %d", ErrCorruptEnvelope, id)
	}
}

// String renders the envelope for logs and "movexa plan" output. It cannot
// reveal key material: only the cipher, the KEK label and a length appear.
func (e *Envelope) String() string {
	return fmt.Sprintf("cipher=%s kek=%q wrapped=%dB", e.Cipher, e.KeyID, len(e.Wrapped))
}

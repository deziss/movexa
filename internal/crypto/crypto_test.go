package crypto

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"testing"

	"github.com/deziss/movexa/pkg/transport"
)

func randBytes(t *testing.T, n int) []byte {
	t.Helper()
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		t.Fatal(err)
	}
	return b
}

func randID(t *testing.T) [16]byte {
	t.Helper()
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		t.Fatal(err)
	}
	return id
}

func kek(t *testing.T) []byte {
	t.Helper()
	return randBytes(t, KeySize)
}

// allCiphers is the set every security property must hold for, so a test cannot
// accidentally cover only the default.
var allCiphers = []Cipher{CipherAESGCM, CipherChaCha20Poly1305}

func TestParseCipher(t *testing.T) {
	for _, tc := range []struct {
		in      string
		want    Cipher
		wantErr bool
	}{
		{in: "", want: DefaultCipher},
		{in: "aes-256-gcm", want: CipherAESGCM},
		{in: "chacha20-poly1305", want: CipherChaCha20Poly1305},
		{in: "aes-128-gcm", wantErr: true},
		{in: "AES-256-GCM", wantErr: true}, // names are exact, not case-folded
		{in: "none", wantErr: true},
	} {
		got, err := ParseCipher(tc.in)
		if tc.wantErr {
			if err == nil {
				t.Errorf("ParseCipher(%q) = %q, want error", tc.in, got)
			}
			continue
		}
		if err != nil {
			t.Errorf("ParseCipher(%q): %v", tc.in, err)
			continue
		}
		if got != tc.want {
			t.Errorf("ParseCipher(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestEnvelopeRoundTrip(t *testing.T) {
	for _, c := range allCiphers {
		t.Run(string(c), func(t *testing.T) {
			k := kek(t)
			env, err := NewEnvelope(c, k, "prod-kms-2026")
			if err != nil {
				t.Fatalf("NewEnvelope: %v", err)
			}
			blob := env.Encode()

			got, err := DecodeEnvelope(blob)
			if err != nil {
				t.Fatalf("DecodeEnvelope: %v", err)
			}
			if got.Cipher != c {
				t.Errorf("Cipher = %q, want %q", got.Cipher, c)
			}
			if got.KeyID != "prod-kms-2026" {
				t.Errorf("KeyID = %q", got.KeyID)
			}
			if !bytes.Equal(got.RunPrefix, env.RunPrefix) {
				t.Errorf("RunPrefix = %x, want %x", got.RunPrefix, env.RunPrefix)
			}
			// A decoded envelope holds no key until Unwrap, which is what makes
			// it safe to load a run on a node that cannot read the KEK.
			if _, ok := got.DEK(); ok {
				t.Error("decoded envelope reports a plaintext DEK before Unwrap")
			}

			dek, err := got.Unwrap(k)
			if err != nil {
				t.Fatalf("Unwrap: %v", err)
			}
			if len(dek) != KeySize {
				t.Fatalf("unwrapped DEK is %d bytes", len(dek))
			}
			want, _ := env.DEK()
			if !bytes.Equal(dek, want) {
				t.Fatal("a resumed run would recover a different DEK")
			}
		})
	}
}

func TestEnvelopeNeverSerialisesPlaintextKey(t *testing.T) {
	k := kek(t)
	env, err := NewEnvelope(CipherAESGCM, k, "k")
	if err != nil {
		t.Fatal(err)
	}
	dek, ok := env.DEK()
	if !ok {
		t.Fatal("fresh envelope should carry its DEK")
	}
	blob := env.Encode()
	if bytes.Contains(blob, dek) {
		t.Fatal("encoded envelope contains the plaintext DEK")
	}
	if bytes.Contains(blob, k) {
		t.Fatal("encoded envelope contains the KEK")
	}
	if s := env.String(); bytes.Contains([]byte(s), dek) || bytes.Contains([]byte(s), k) {
		t.Fatalf("String() leaked key material: %s", s)
	}
}

func TestEnvelopeWrongKEKFails(t *testing.T) {
	for _, c := range allCiphers {
		t.Run(string(c), func(t *testing.T) {
			env, err := NewEnvelope(c, kek(t), "k")
			if err != nil {
				t.Fatal(err)
			}
			// Only the persisted form sees a wrong KEK: a live envelope returns
			// its cached DEK without consulting the KEK.
			stored, err := DecodeEnvelope(env.Encode())
			if err != nil {
				t.Fatal(err)
			}
			if _, err := stored.Unwrap(kek(t)); !errors.Is(err, ErrDecrypt) {
				t.Fatalf("Unwrap with a wrong KEK = %v, want ErrDecrypt", err)
			}
		})
	}
}

func TestEnvelopeKekSchemeMismatch(t *testing.T) {
	// A 32-byte secret is raw key material; a longer secret that shares its
	// prefix is not, and must not silently derive a different key from bytes the
	// operator believes are "the same key".
	raw := randBytes(t, KeySize)
	env, err := NewEnvelope(CipherAESGCM, raw, "k")
	if err != nil {
		t.Fatal(err)
	}
	if env.KEKScheme != kekRaw32 {
		t.Fatalf("KEKScheme = %d, want raw", env.KEKScheme)
	}
	stored, err := DecodeEnvelope(env.Encode())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := stored.Unwrap(append(append([]byte(nil), raw...), 0)); !errors.Is(err, ErrCorruptEnvelope) {
		t.Fatalf("Unwrap across KEK schemes = %v, want ErrCorruptEnvelope", err)
	}

	// And the converse: an HKDF-wrapped envelope refuses raw-32 key material.
	hkdfEnv, err := NewEnvelope(CipherAESGCM, []byte("a-passphrase-of-forty-characters-aaaaaaaa"), "k")
	if err != nil {
		t.Fatal(err)
	}
	if hkdfEnv.KEKScheme != kekHKDFSHA256 {
		t.Fatalf("KEKScheme = %d, want HKDF", hkdfEnv.KEKScheme)
	}
	hkdfStored, err := DecodeEnvelope(hkdfEnv.Encode())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := hkdfStored.Unwrap(randBytes(t, KeySize)); !errors.Is(err, ErrCorruptEnvelope) {
		t.Fatalf("Unwrap of an HKDF envelope with raw key material = %v, want ErrCorruptEnvelope", err)
	}
}

func TestEnvelopePassphraseDerivesStableKey(t *testing.T) {
	const pass = "correct horse battery staple"
	a, err := NewEnvelope(CipherAESGCM, []byte(pass), "k")
	if err != nil {
		t.Fatal(err)
	}
	// Unwrap through the persisted form; a live envelope answers from its cached
	// DEK without consulting the KEK at all.
	stored, err := DecodeEnvelope(a.Encode())
	if err != nil {
		t.Fatal(err)
	}
	dekA, err := stored.Unwrap([]byte(pass))
	if err != nil {
		t.Fatal(err)
	}
	dekB, err := stored.Unwrap([]byte(pass))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(dekA, dekB) {
		t.Fatal("HKDF-derived KEK is not deterministic; a resumed run could not decrypt")
	}
	if _, err := stored.Unwrap([]byte(pass + "!")); !errors.Is(err, ErrDecrypt) {
		t.Fatalf("near-miss passphrase = %v, want ErrDecrypt", err)
	}
	if _, err := NewEnvelope(CipherAESGCM, nil, "k"); err == nil {
		t.Fatal("an empty KEK was accepted")
	}
}

func TestEnvelopeDecodeRejectsGarbage(t *testing.T) {
	valid := func() []byte {
		env, err := NewEnvelope(CipherAESGCM, kek(t), "k")
		if err != nil {
			t.Fatal(err)
		}
		return env.Encode()
	}
	base := valid()

	cases := map[string][]byte{
		"empty":          nil,
		"header only":    base[:3],
		"no wrapped key": base[:4+len("k")+runPrefixSize],
		"bad version":    func() []byte { b := append([]byte{99}, base[1:]...); return b[:len(base)] }(),
		"bad scheme":     func() []byte { b := append([]byte(nil), base...); b[1] = 7; return b }(),
		"bad cipher id":  func() []byte { b := append([]byte(nil), base...); b[2] = 77; return b }(),
		"id len overrun": func() []byte { b := append([]byte(nil), base...); b[3] = 250; return b }(),
	}
	for name, b := range cases {
		if _, err := DecodeEnvelope(b); !errors.Is(err, ErrCorruptEnvelope) {
			t.Errorf("%s: DecodeEnvelope = %v, want ErrCorruptEnvelope", name, err)
		}
	}

	// Truncation of the wrapped key is not detectable by parsing alone -- there
	// is no length field to check -- so it must fail closed at Unwrap instead.
	stored, err := DecodeEnvelope(base[:len(base)-1])
	if err != nil {
		t.Fatalf("DecodeEnvelope(truncated): %v", err)
	}
	if _, err := stored.Unwrap(kek(t)); err == nil {
		t.Fatal("a truncated wrapped key unwrapped successfully")
	}
}

func TestEnvelopeCipherIsPinnedToTheBlob(t *testing.T) {
	// The cipher lives in the envelope, not the spec, so a run resumed after
	// someone edits the job definition still reads what it already wrote.
	env, err := NewEnvelope(CipherChaCha20Poly1305, kek(t), "k")
	if err != nil {
		t.Fatal(err)
	}
	stored, err := DecodeEnvelope(env.Encode())
	if err != nil {
		t.Fatal(err)
	}
	if stored.Cipher != CipherChaCha20Poly1305 {
		t.Fatalf("decoded Cipher = %q", stored.Cipher)
	}
}

func TestSealOpenRoundTrip(t *testing.T) {
	runID, itemID := randID(t), randID(t)
	dek := randBytes(t, KeySize)
	for _, c := range allCiphers {
		for _, size := range []int{0, 1, 17, 4096, int(CryptoFrameSize), int(CryptoFrameSize) + 1} {
			t.Run(string(c), func(t *testing.T) {
				env, err := NewEnvelope(c, dek, "k")
				if err != nil {
					t.Fatal(err)
				}
				plain := randBytes(t, size)
				framed, err := SealFrame(c, dek, env.RunPrefix, runID, itemID, 0, plain)
				if err != nil {
					t.Fatalf("SealFrame: %v", err)
				}
				if int64(len(framed)) != FrameSize(int64(size)) {
					t.Fatalf("frame is %d bytes, want %d", len(framed), FrameSize(int64(size)))
				}
				got, err := OpenFrame(c, dek, env.RunPrefix, runID, itemID, 0, framed)
				if err != nil {
					t.Fatalf("OpenFrame: %v", err)
				}
				if !bytes.Equal(got, plain) {
					t.Fatal("round trip changed the plaintext")
				}
			})
		}
	}
}

func TestSealFrameWithSubkeyMatchesSealFrame(t *testing.T) {
	dek := randBytes(t, KeySize)
	env, _ := NewEnvelope(CipherAESGCM, dek, "k")
	runID, itemID := randID(t), randID(t)
	plain := randBytes(t, 4096)

	want, err := SealFrame(CipherAESGCM, dek, env.RunPrefix, runID, itemID, 11, plain)
	if err != nil {
		t.Fatal(err)
	}
	sub, err := ItemContext(dek, runID, itemID)
	if err != nil {
		t.Fatal(err)
	}
	got, err := SealFrameWithSubkey(CipherAESGCM, sub, env.RunPrefix, itemID, 11, plain)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(want, got) {
		t.Fatal("the subkey fast path disagrees with SealFrame")
	}
	// A subkey derived for a different item must not open it.
	other, err := ItemContext(dek, runID, randID(t))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := OpenFrame(CipherAESGCM, other, env.RunPrefix, runID, itemID, 11, want); !errors.Is(err, ErrDecrypt) {
		t.Fatalf("wrong-item subkey: err = %v, want ErrDecrypt", err)
	}
}

func TestOpenDetectsTampering(t *testing.T) {
	runID, itemID := randID(t), randID(t)
	dek := randBytes(t, KeySize)
	for _, c := range allCiphers {
		t.Run(string(c), func(t *testing.T) {
			env, err := NewEnvelope(c, dek, "k")
			if err != nil {
				t.Fatal(err)
			}
			plain := randBytes(t, 2048)
			framed, err := SealFrame(c, dek, env.RunPrefix, runID, itemID, 3, plain)
			if err != nil {
				t.Fatal(err)
			}

			// Every single-byte flip must be refused, including bits inside the
			// header (authenticated as associated data) and the tag.
			for i := range framed {
				bad := append([]byte(nil), framed...)
				bad[i] ^= 0x01
				_, err := OpenFrame(c, dek, env.RunPrefix, runID, itemID, 3, bad)
				if !errors.Is(err, ErrDecrypt) && !errors.Is(err, ErrFrame) {
					t.Fatalf("flip at byte %d: err = %v, want a refusal", i, err)
				}
			}

			// The version and cipher-id bytes are recognised structurally, so they
			// are refused as "not our framing" rather than as a failed decrypt --
			// that distinction is what makes the operator-facing error useful.
			badVer := append([]byte(nil), framed...)
			badVer[0] = 9
			if _, err := OpenFrame(c, dek, env.RunPrefix, runID, itemID, 3, badVer); !errors.Is(err, ErrFrame) {
				t.Errorf("bad version: err = %v, want ErrFrame", err)
			}
			badCipher := append([]byte(nil), framed...)
			badCipher[1] = cipherID(c) ^ 0x03
			if _, err := OpenFrame(c, dek, env.RunPrefix, runID, itemID, 3, badCipher); !errors.Is(err, ErrFrame) {
				t.Errorf("bad cipher id: err = %v, want ErrFrame", err)
			}

			if _, err := OpenFrame(c, dek, env.RunPrefix, runID, itemID, 3, framed[:len(framed)-1]); !errors.Is(err, ErrDecrypt) {
				t.Errorf("truncated frame: err = %v", err)
			}
			if _, err := OpenFrame(c, dek, env.RunPrefix, runID, itemID, 3, append(append([]byte(nil), framed...), 0)); !errors.Is(err, ErrDecrypt) {
				t.Errorf("over-long frame: err = %v", err)
			}
		})
	}
}

// TestNonceIsReuseProofAcrossResume checks the property the whole design rests
// on: a resumed run must derive the same nonce the pre-crash attempt used, and no
// two frames may ever share one.
func TestNonceIsReuseProofAcrossResume(t *testing.T) {
	dek := randBytes(t, KeySize)
	env, err := NewEnvelope(CipherAESGCM, dek, "k")
	if err != nil {
		t.Fatal(err)
	}

	seen := map[string][]byte{}
	// First pass: encrypt everything and remember the nonce each frame used.
	items := make([][16]byte, 3)
	for i := range items {
		items[i] = randID(t)
	}
	for _, item := range items {
		for f := uint32(0); f < 5000; f++ {
			n, err := nonceFor(env.RunPrefix, itemSeqNo(item), f)
			if err != nil {
				t.Fatal(err)
			}
			key := string(n)
			if prev, dup := seen[key]; dup {
				t.Fatalf("nonce reused: %x and item %x frame %d share a nonce", prev, item[8:], f)
			}
			seen[key] = item[8:]
		}
	}
	// Second pass is the resume: the exact same (item, frame) pairs must
	// reproduce byte-identical nonces, which is what lets a resumed run decrypt
	// and re-seal chunks the pre-crash attempt wrote.
	for _, item := range items {
		for f := uint32(0); f < 5000; f++ {
			n, err := nonceFor(env.RunPrefix, itemSeqNo(item), f)
			if err != nil {
				t.Fatal(err)
			}
			if _, ok := seen[string(n)]; !ok {
				t.Fatalf("resume produced a nonce the first pass never used (item %x frame %d)", item[8:], f)
			}
		}
	}
	if len(seen) != 3*5000 {
		t.Fatalf("saw %d distinct nonces for %d frames", len(seen), 3*5000)
	}

	// Two runs must not alias even for identical items.
	other, err := NewEnvelope(CipherAESGCM, dek, "k")
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Equal(env.RunPrefix, other.RunPrefix) {
		t.Fatal("two runs generated the same nonce prefix")
	}
	n1, err := nonceFor(env.RunPrefix, itemSeqNo(items[0]), 0)
	if err != nil {
		t.Fatal(err)
	}
	n2, err := nonceFor(other.RunPrefix, itemSeqNo(items[0]), 0)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Equal(n1, n2) {
		t.Fatal("distinct run prefixes produced identical nonces")
	}

	// And a resumed run recovers the original prefix from the persisted blob --
	// otherwise it would encrypt new chunks with nonces that collide with the
	// ones the pre-crash attempt used.
	stored, err := DecodeEnvelope(env.Encode())
	if err != nil {
		t.Fatal(err)
	}
	n3, err := nonceFor(stored.RunPrefix, itemSeqNo(items[0]), 0)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(n1, n3) {
		t.Fatal("a resumed run would derive different nonces and fail to decrypt its own chunks")
	}
}

func TestFramingIsDeterministic(t *testing.T) {
	// A resumed run re-seals an already-written chunk to compare it, and the
	// framing layer must be a pure function of (key, position, plaintext) for
	// that to work. Nothing about the engine's chunk size may enter.
	dek := randBytes(t, KeySize)
	env, _ := NewEnvelope(CipherAESGCM, dek, "k")
	runID, itemID := randID(t), randID(t)
	plain := randBytes(t, 1024)

	a, err := SealFrame(CipherAESGCM, dek, env.RunPrefix, runID, itemID, 4, plain)
	if err != nil {
		t.Fatal(err)
	}
	b, err := SealFrame(CipherAESGCM, dek, env.RunPrefix, runID, itemID, 4, plain)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(a, b) {
		t.Fatal("framing is not deterministic, so a resumed chunk would not decrypt")
	}
	c, err := SealFrame(CipherAESGCM, dek, env.RunPrefix, runID, itemID, 5, plain)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Equal(a[frameHeader:], c[frameHeader:]) {
		t.Fatal("adjacent frames of identical plaintext are identical -- nonce is not varying")
	}
}

func TestItemSubkeyIsIsolated(t *testing.T) {
	dek := randBytes(t, KeySize)
	runID := randID(t)
	a, err := ItemContext(dek, runID, randID(t))
	if err != nil {
		t.Fatal(err)
	}
	b, err := ItemContext(dek, runID, randID(t))
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Equal(a, b) {
		t.Fatal("two items share a subkey")
	}
	c, err := ItemContext(dek, randID(t), randID(t))
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Equal(a, c) {
		t.Fatal("subkey ignores the run id")
	}
	if _, err := ItemContext(randBytes(t, 16), runID, randID(t)); !errors.Is(err, ErrKeySize) {
		t.Errorf("short DEK: err = %v, want ErrKeySize", err)
	}
	if len(a) != KeySize {
		t.Errorf("subkey is %d bytes", len(a))
	}
}

func TestSubkeyIsDomainSeparatedFromDigests(t *testing.T) {
	material := bytes.Repeat([]byte{0xAB}, 32)
	sub, err := ItemContext(material, [16]byte{}, [16]byte{})
	if err != nil {
		t.Fatal(err)
	}
	// A leaf digest and an internal node over the same bytes must not be able to
	// imitate a chunk subkey, or whoever can write digest-shaped data could forge
	// ciphertext under a key they computed.
	leaf := Hash(material)
	if bytes.Equal(sub, leaf) {
		t.Fatal("chunk subkey collides with a leaf digest")
	}
	internal := InternalDigest(material)
	if bytes.Equal(sub, internal) || bytes.Equal(leaf, internal) {
		t.Fatal("hash domains collide")
	}
	// Merkle nodes must commit to child boundaries and order, or two different
	// trees with the same concatenated digests would share a root.
	if bytes.Equal(InternalDigest(material), InternalDigest(append(append([]byte(nil), material...), material...))) {
		t.Fatal("InternalDigest does not commit to child boundaries")
	}
	if bytes.Equal(InternalDigest(material, leaf), InternalDigest(leaf, material)) {
		t.Fatal("InternalDigest ignores child order")
	}
}

func TestOpenFrameRejectsWrongPosition(t *testing.T) {
	dek := randBytes(t, KeySize)
	env, err := NewEnvelope(CipherAESGCM, dek, "k")
	if err != nil {
		t.Fatal(err)
	}
	runID, itemID := randID(t), randID(t)
	framed, err := SealFrame(CipherAESGCM, dek, env.RunPrefix, runID, itemID, 7, []byte("frame seven"))
	if err != nil {
		t.Fatal(err)
	}
	// Moving an intact frame is exactly the attack the header-as-AAD stops.
	if _, err := OpenFrame(CipherAESGCM, dek, env.RunPrefix, runID, itemID, 8, framed); !errors.Is(err, ErrDecrypt) {
		t.Fatalf("relocated frame: err = %v, want ErrDecrypt", err)
	}
	// The same frame read under a different item id must fail too.
	if _, err := OpenFrame(CipherAESGCM, dek, env.RunPrefix, runID, randID(t), 7, framed); !errors.Is(err, ErrDecrypt) {
		t.Fatalf("frame under another item: err = %v, want ErrDecrypt", err)
	}
	// And under another run id.
	if _, err := OpenFrame(CipherAESGCM, dek, env.RunPrefix, randID(t), itemID, 7, framed); !errors.Is(err, ErrDecrypt) {
		t.Fatalf("frame under another run: err = %v, want ErrDecrypt", err)
	}
}

func TestOpenFrameRejectsNonFrames(t *testing.T) {
	dek := randBytes(t, KeySize)
	env, _ := NewEnvelope(CipherAESGCM, dek, "k")
	runID, itemID := randID(t), randID(t)
	// The classic case worth a clear error: an encrypted job pointed at a
	// destination still holding the previous run's plaintext.
	for _, b := range [][]byte{
		nil,
		[]byte("this is plainly not ciphertext at all, it is an old plaintext file"),
		make([]byte, frameHeader+TagSize-1),
	} {
		if _, err := OpenFrame(CipherAESGCM, dek, env.RunPrefix, runID, itemID, 0, b); !errors.Is(err, ErrFrame) {
			t.Errorf("OpenFrame(%.20q) = %v, want ErrFrame", b, err)
		}
	}
	// A frame from the other cipher must be refused outright rather than being
	// reported as a failed decrypt.
	other, _ := NewEnvelope(CipherChaCha20Poly1305, dek, "k")
	framed, err := SealFrame(CipherChaCha20Poly1305, dek, other.RunPrefix, runID, itemID, 0, []byte("x"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := OpenFrame(CipherAESGCM, dek, env.RunPrefix, runID, itemID, 0, framed); !errors.Is(err, ErrFrame) {
		t.Errorf("cross-cipher frame = %v, want ErrFrame", err)
	}
}

func TestFramedSizeMatchesPerFrameSum(t *testing.T) {
	sizes := []int64{1, 1024, 1 << 20, (1 << 20) + 1, 8 << 20, 8<<20 + 5, 33<<20 + 7}
	for _, size := range sizes {
		var want int64
		for _, f := range transport.PlanChunks(size, CryptoFrameSize) {
			want += FrameSize(f.Length)
		}
		if got := FramedSize(size); got != want {
			t.Errorf("FramedSize(%d) = %d, per-frame sum = %d", size, got, want)
		}
		if got, want := FrameCount(size), int64(len(transport.PlanChunks(size, CryptoFrameSize))); got != want {
			t.Errorf("FrameCount(%d) = %d, PlanChunks produced %d", size, got, want)
		}
	}
	// An empty object stays empty: there is no frame to spend a header on.
	// transport.PlanChunks always returns one range even for size 0, so this case
	// cannot go through the loop above.
	if got := FramedSize(0); got != 0 {
		t.Errorf("FramedSize(0) = %d, want 0", got)
	}
	if got := FrameCount(0); got != 0 {
		t.Errorf("FrameCount(0) = %d, want 0", got)
	}
}

func TestEncryptedLayoutChunkCountsAgreeWithPlanChunks(t *testing.T) {
	// The invariant the engine depends on: the chunk count it writes into
	// chunk_state must equal the number of parts transport.PlanChunks produces
	// over the ciphertext layout. If they drift, resume reconciliation never
	// completes.
	sizes := []int64{1, 1024, 1 << 20, (1 << 20) + 1, 8 << 20, 8<<20 + 5, 33<<20 + 7, 100 << 20}
	for _, plainChunk := range []int64{0, 1 << 20, 8 << 20, 16 << 20, 512 << 20} {
		for _, size := range sizes {
			ctSize, ctChunk := EncryptedLayout(size, plainChunk)
			want := int64(len(transport.PlanChunks(size, AlignChunkSize(plainChunk))))
			if got := int64(len(transport.PlanChunks(ctSize, ctChunk))); got != want {
				t.Errorf("size=%d plainChunk=%d: ciphertext layout gives %d parts, plaintext layout gives %d",
					size, plainChunk, got, want)
			}
			if got := ChunkCountPlaintext(size, plainChunk); got != int(want) {
				t.Errorf("size=%d plainChunk=%d: ChunkCountPlaintext = %d, want %d", size, plainChunk, got, want)
			}
		}
	}
}

func TestEncryptedChunkBoundariesLandOnFrameStarts(t *testing.T) {
	// The load-bearing invariant: every ciphertext chunk offset must begin a
	// frame, or a ranged read would start inside an authenticated frame and
	// nothing could answer it.
	for _, plainChunk := range []int64{1 << 20, 8 << 20, 16 << 20, 100 << 20} {
		for _, size := range []int64{1, 1 << 20, 7<<20 + 3, 33<<20 + 11, 100 << 20, 101 << 20} {
			ctSize, ctChunk := EncryptedLayout(size, plainChunk)
			for _, r := range transport.PlanChunks(ctSize, ctChunk) {
				if r.Offset%ChunkStride() != 0 {
					t.Fatalf("size=%d chunk=%d: part %d starts at ciphertext offset %d, not a %d-byte boundary",
						size, plainChunk, r.PartNum, r.Offset, ChunkStride())
				}
			}
			for _, r := range transport.PlanChunks(size, AlignChunkSize(plainChunk)) {
				if got := DstOffsetForPlaintext(r.Offset); got%ChunkStride() != 0 {
					t.Fatalf("plaintext offset %d mapped to %d, not frame-aligned", r.Offset, got)
				}
			}
		}
	}
}

func TestOffsetMappingRoundTrip(t *testing.T) {
	for _, plainOff := range []int64{0, 1, 100, CryptoFrameSize - 1, CryptoFrameSize, CryptoFrameSize + 5, 5*CryptoFrameSize + 999} {
		// The destination offset a plaintext byte lives at, and back again.
		ctOff := DstOffsetForPlaintext(plainOff) + int64(frameHeader) + (plainOff % CryptoFrameSize)
		back, ok := PlaintextOffsetForDst(ctOff)
		if !ok || back != plainOff {
			t.Fatalf("plaintext offset %d did not survive the round trip (got %d, ok=%v)", plainOff, back, ok)
		}
	}
	// Header and tag bytes are not data.
	if _, ok := PlaintextOffsetForDst(5); ok {
		t.Error("an offset inside a frame header mapped to plaintext")
	}
	if _, ok := PlaintextOffsetForDst(ChunkStride() - 1); ok {
		t.Error("an offset inside a frame tag mapped to plaintext")
	}
	if _, ok := PlaintextOffsetForDst(ChunkStride() + 3); ok {
		t.Error("an offset inside the second frame's header mapped to plaintext")
	}
	// A whole-frame boundary maps to a whole-frame boundary.
	if got, ok := PlaintextOffsetForDst(3 * ChunkStride()); !ok || got != 3*CryptoFrameSize {
		t.Errorf("frame boundary mapped to %d (ok=%v)", got, ok)
	}
}

func TestPlaintextSizeInvertsFramedSize(t *testing.T) {
	for _, size := range []int64{0, 1, 4096, 1 << 20, (1 << 20) + 1, 33<<20 + 17} {
		got, err := PlaintextSize(FramedSize(size))
		if err != nil {
			t.Fatalf("PlaintextSize(FramedSize(%d)): %v", size, err)
		}
		if got != size {
			t.Fatalf("round trip: %d -> %d", size, got)
		}
	}
	// Sizes no encrypted object can have: fewer bytes than one frame's framing,
	// and a trailing fragment too short to be header + at least one byte + tag.
	// A bare plaintext file whose length happens to land on a legal size is not
	// detectable here -- opening the frame is what rejects it.
	for _, bad := range []int64{1, 20, int64(frameHeader) + TagSize,
		ChunkStride() + 1, ChunkStride() + int64(frameHeader) + TagSize - 1} {
		if _, err := PlaintextSize(bad); !errors.Is(err, ErrFrame) {
			t.Errorf("PlaintextSize(%d) = %v, want ErrFrame", bad, err)
		}
	}
	if n, err := PlaintextSize(0); n != 0 || err != nil {
		t.Errorf("PlaintextSize(0) = %d, %v", n, err)
	}
}

func TestAlignChunkSize(t *testing.T) {
	for _, tc := range []struct{ in, want int64 }{
		{0, 0},
		{-5, 0},
		{1, CryptoFrameSize},
		{CryptoFrameSize - 1, CryptoFrameSize},
		{CryptoFrameSize, CryptoFrameSize},
		{CryptoFrameSize + 1, 2 * CryptoFrameSize},
		{8 << 20, 8 << 20},
		{(8 << 20) + 1, 9 << 20},
	} {
		if got := AlignChunkSize(tc.in); got != tc.want {
			t.Errorf("AlignChunkSize(%d) = %d, want %d", tc.in, got, tc.want)
		}
	}
}

func TestEncryptedLayoutNeverExceedsObject(t *testing.T) {
	// A chunk longer than the object makes transport.PlanChunks emit a single
	// whole-item range, which is what we want; a chunk capped at the object size
	// must never leave a zero-length trailing part.
	for _, size := range []int64{1, 1024, CryptoFrameSize, 2*CryptoFrameSize + 5, 50 << 20} {
		ctSize, ctChunk := EncryptedLayout(size, 8<<20)
		if ctChunk > ctSize {
			t.Errorf("size=%d: ciphertext chunk %d exceeds object %d", size, ctChunk, ctSize)
		}
		if ctChunk < 0 {
			t.Errorf("size=%d: negative chunk %d", size, ctChunk)
		}
	}
	if ctSize, ctChunk := EncryptedLayout(0, 8<<20); ctSize != 0 || ctChunk != 0 {
		t.Errorf("empty object: got (%d,%d), want (0,0)", ctSize, ctChunk)
	}
	if n := ChunkCountPlaintext(0, 8<<20); n != 0 {
		t.Errorf("ChunkCountPlaintext of an empty item = %d, want 0", n)
	}
}

func TestItemSeqNoIsStableAndUsesTailBytes(t *testing.T) {
	var id [16]byte
	binary.BigEndian.PutUint64(id[8:], 0xDEADBEEFCAFEF00D)
	if got := itemSeqNo(id); got != 0xDEADBEEFCAFEF00D {
		t.Fatalf("itemSeqNo = %x", got)
	}
	// The high half must not affect the sequence, which is the documented
	// contract (and why only the tail is written into the frame).
	id[0] ^= 0xFF
	if got := itemSeqNo(id); got != 0xDEADBEEFCAFEF00D {
		t.Fatalf("itemSeqNo changed with the UUID's high half: %x", got)
	}
}

func TestNonceForValidatesPrefix(t *testing.T) {
	if _, err := nonceFor(nil, 1, 1); err == nil {
		t.Error("missing run prefix accepted")
	}
	if _, err := nonceFor(make([]byte, runPrefixSize+1), 1, 1); err == nil {
		t.Error("oversized run prefix accepted")
	}
}

func TestAeadForRejectsUnknownCipher(t *testing.T) {
	if _, err := aeadFor(Cipher("rot13"), randBytes(t, KeySize)); err == nil {
		t.Error("unknown cipher accepted")
	}
	if _, err := aeadFor(CipherAESGCM, randBytes(t, 24)); !errors.Is(err, ErrKeySize) {
		t.Errorf("short key: %v", err)
	}
}

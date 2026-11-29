package crypto

import (
	"context"
	"errors"
	"fmt"
	"hash"
	"io"
	"iter"
	"sync"

	"github.com/deziss/movexa/pkg/connector"
)

// SourceSession presents a plaintext source as the ciphertext a job with
// encryption enabled must actually move.
//
// # Why the wrapping sits here
//
// pkg/transport is forbidden from importing internal/*, so no transport can know
// anything about crypto, and there are five of them (stream, multipart, rsync,
// croc, servercopy) -- teaching each one to encrypt would be five chances to get
// it subtly wrong, and two of them (rsync, croc) move bytes through a separate
// binary or peer protocol where a per-frame AEAD has no meaning at all.
//
// Presenting the source as its own ciphertext needs none of that. A transport is a
// faithful byte-mover: hand it an object whose Stat reports the ciphertext size and
// whose NewReader yields framed ciphertext, and it will write exactly those bytes
// at exactly the offsets it read them from, and hash exactly what it moved.
// Destination-side wrapping is therefore unnecessary -- the destination is already
// holding ciphertext by the time anything looks at it.
//
// # Consequences the engine has to account for
//
// Every size and offset downstream of here is in *ciphertext* units: the plan's
// chunk layout, chunk_state.offset_b/length_b, and the digests, which is precisely
// why verification hashes ciphertext (see the package doc). Use EncryptedLayout to
// convert a plaintext (size, chunk size) pair into the pair the transport and the
// chunk_state rows must both use; getting one of them wrong makes the transport's
// part numbering silently disagree with the engine's.
type SourceSession struct {
	keys  *Run
	sess  connector.Session
	mu    sync.Mutex
	sizes map[string]int64 // plaintext sizes, cached so a chunked read is not one Stat per chunk
}

// ItemMaterial is everything needed to derive one item's key material: the run
// DEK, the run's nonce prefix, and the two ids that feed the per-item subkey and
// the frame nonces. A Run produces it per key (see Run.Item); it is exposed
// because DecryptRange and the frame-level API take it directly.
type ItemMaterial struct {
	Cipher    Cipher
	DEK       []byte
	RunPrefix []byte
	RunID     [16]byte
	ItemID    [16]byte
}

// NewSourceSession wraps src, presenting every file in it as run's ciphertext of
// that file. Nothing is read or encrypted by this call.
//
// run is per-run and each item's identity is derived from its key as it is read
// (see ItemIdentity), so one session covers a whole tree and a resumed run reaches
// the same identity for the same key without anything having to store it. That is
// what makes the wrapper usable for Discover and Plan over a 100M-object tree:
// there is no per-item state to look up and no per-item key to persist.
func NewSourceSession(src connector.Session, run *Run) (*SourceSession, error) {
	if src == nil {
		return nil, errors.New("crypto: nil source session")
	}
	if run == nil {
		return nil, errors.New("crypto: nil run key material")
	}
	if err := validateKey(run.DEK); err != nil {
		return nil, err
	}
	if len(run.RunPrefix) != runPrefixSize {
		return nil, fmt.Errorf("crypto: run prefix must be %d bytes, got %d", runPrefixSize, len(run.RunPrefix))
	}
	if _, err := aeadFor(run.Cipher, run.DEK); err != nil {
		return nil, err
	}
	return &SourceSession{sess: src, keys: run, sizes: make(map[string]int64)}, nil
}

// Close closes the wrapped session.
func (s *SourceSession) Close() error { return s.sess.Close() }

// Material is this session's key material for one key, exposed so a caller can
// decrypt something it read through the plain destination session.
func (s *SourceSession) Material(key string) ItemMaterial { return s.keys.Item(key) }

// Discover delegates, rewriting each entry's size to its ciphertext size so a
// consumer listing through the encrypted view sees what it would actually move.
func (s *SourceSession) Discover(ctx context.Context, opts connector.DiscoverOpts) iter.Seq2[connector.Object, error] {
	return func(yield func(connector.Object, error) bool) {
		for obj, err := range s.sess.Discover(ctx, opts) {
			if err != nil {
				if !yield(obj, err) {
					return
				}
				continue
			}
			if obj.Kind == connector.KindFile {
				s.remember(obj.Key, obj.Size)
				obj.Size = FramedSize(obj.Size)
			}
			if !yield(obj, nil) {
				return
			}
		}
	}
}

// Stat returns the object as the transport must see it: same key and metadata,
// ciphertext size.
func (s *SourceSession) Stat(ctx context.Context, key string) (connector.Object, error) {
	obj, err := s.sess.Stat(ctx, key)
	if err != nil {
		return connector.Object{}, err
	}
	if obj.Kind == connector.KindFile {
		s.remember(key, obj.Size)
		obj.Size = FramedSize(obj.Size)
	}
	return obj, nil
}

func (s *SourceSession) remember(key string, plainSize int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sizes[key] = plainSize
}

func (s *SourceSession) plaintextSize(key string) (int64, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	n, ok := s.sizes[key]
	return n, ok
}

// Mkdir delegates: directories carry no payload and so no ciphertext.
func (s *SourceSession) Mkdir(ctx context.Context, key string) error {
	return s.sess.Mkdir(ctx, key)
}

// NewWriter refuses. Encryption is applied to bytes leaving the source; a writer on
// this view would imply writing plaintext that should then be encrypted backwards
// in time, and returning a confusing half-implementation would let the mistake
// surface as corrupt data far from its cause.
func (s *SourceSession) NewWriter(context.Context, string, int64, int64, connector.Object) (connector.Writer, error) {
	return nil, errors.New("crypto: an encrypting source view is read-only")
}

// NewReader returns the ciphertext covering destination range [off, off+length).
//
// length <= 0 means "to the end of the ciphertext", which is how the transports ask
// for a whole object. off must land on a frame boundary: frames are independently
// authenticated, so a range starting inside one cannot be produced without also
// reading the framing around it, and guessing here would shift every subsequent
// byte. EncryptedLayout's AlignChunkSize is what guarantees the engine's chunks do
// land on boundaries.
func (s *SourceSession) NewReader(ctx context.Context, key string, off, length int64) (io.ReadCloser, error) {
	plainSize, ok := s.plaintextSize(key)
	if !ok {
		obj, err := s.sess.Stat(ctx, key)
		if err != nil {
			return nil, err
		}
		plainSize = obj.Size
		s.remember(key, plainSize)
	}
	ctSize := FramedSize(plainSize)
	if off < 0 || off > ctSize {
		return nil, fmt.Errorf("crypto: ciphertext read at %d is past the end of %s (%d bytes)", off, key, ctSize)
	}
	if length < 0 {
		length = 0
	}
	if length == 0 {
		length = ctSize - off
	}
	if off+length > ctSize {
		length = ctSize - off
	}
	if off%ChunkStride() != 0 && off != ctSize {
		return nil, fmt.Errorf("crypto: ciphertext read offset %d is not on a %d-byte frame boundary", off, ChunkStride())
	}

	m := s.keys.Item(key)
	sub, err := ItemContext(m.DEK, m.RunID, m.ItemID)
	if err != nil {
		return nil, err
	}
	// Always from plaintext offset 0: frames before the requested range are read
	// and discarded rather than seeked past, because sealing a frame requires its
	// plaintext and a source not reporting Caps.RandomRead may not be seekable at
	// all. A seekable source pays this only up to the frame it needs, because the
	// reader stops as soon as the range is satisfied.
	plain, err := s.sess.NewReader(ctx, key, 0, 0)
	if err != nil {
		return nil, err
	}
	return &cipherReader{
		rc:    plain,
		ctx:   m,
		sub:   sub,
		key:   key,
		skip:  off,
		limit: length,
	}, nil
}

// cipherReader emits the ciphertext of a plaintext stream, starting at a
// destination offset and stopping after a byte count, both in ciphertext units.
type cipherReader struct {
	rc     io.ReadCloser
	ctx    ItemMaterial
	sub    []byte
	key    string
	skip   int64  // ciphertext bytes to discard from the front
	limit  int64  // ciphertext bytes still to return
	frames uint32 // absolute frame index, so a skipped prefix still yields correct nonces
	buf    []byte
	err    error
}

func (r *cipherReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	for len(r.buf) == 0 {
		if r.err != nil {
			return 0, r.err
		}
		if r.limit <= 0 {
			r.err = io.EOF
			return 0, io.EOF
		}
		frame, err := r.nextFrame()
		if err != nil {
			r.err = err
			return 0, err
		}
		// Discard whole frames that precede the requested range.
		if r.skip >= int64(len(frame)) {
			r.skip -= int64(len(frame))
			continue
		}
		if r.skip > 0 {
			frame = frame[r.skip:]
			r.skip = 0
		}
		if int64(len(frame)) > r.limit {
			frame = frame[:r.limit]
		}
		r.limit -= int64(len(frame))
		r.buf = frame
	}
	n := copy(p, r.buf)
	r.buf = r.buf[n:]
	return n, nil
}

// nextFrame reads one frame's worth of plaintext and seals it.
func (r *cipherReader) nextFrame() ([]byte, error) {
	plain := make([]byte, CryptoFrameSize)
	n, err := io.ReadFull(r.rc, plain)
	if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
		return nil, fmt.Errorf("crypto: read source %s: %w", r.key, err)
	}
	// io.ReadFull leaves n bytes of real data in the buffer on both EOF and
	// ErrUnexpectedEOF, and that short read is the last frame. Only a genuinely
	// empty read means the object is exhausted.
	if n == 0 {
		return nil, io.EOF
	}
	ct, serr := SealFrameWithSubkey(r.ctx.Cipher, r.sub, r.ctx.RunPrefix, r.ctx.ItemID, r.frames, plain[:n])
	if serr != nil {
		return nil, serr
	}
	r.frames++
	return ct, nil
}

func (r *cipherReader) Close() error { return r.rc.Close() }

// EncryptedLayout converts a plaintext (size, chunk size) pair into the ciphertext
// (size, chunk size) pair that the transport's PlanChunks call and the engine's
// chunk_state rows must both use.
//
// The plaintext chunk size is rounded up to a whole number of crypto frames first.
// Without that, chunk boundaries would fall inside frames, and a destination offset
// would no longer determine which frame to decrypt -- the transport would ask for a
// range beginning in the middle of an authenticated frame and nothing could answer
// it. The rounding only ever grows a chunk, and never past the engine's own 512 MiB
// ceiling by more than one 1 MiB frame.
func EncryptedLayout(plainSize, plainChunkSize int64) (ctSize, ctChunkSize int64) {
	ctSize = FramedSize(plainSize)
	aligned := AlignChunkSize(plainChunkSize)
	if aligned == 0 {
		return ctSize, 0
	}
	frames := aligned / CryptoFrameSize
	ctChunkSize = frames * ChunkStride()
	// A chunk can never be longer than the object; keeping that true is what lets
	// transport.PlanChunks degrade to a single whole-item range rather than
	// emitting an empty trailing part.
	if ctChunkSize > ctSize {
		ctChunkSize = ctSize
	}
	return ctSize, ctChunkSize
}

// ChunkCountPlaintext is how many engine chunks an encrypted item splits into,
// which must equal len(transport.PlanChunks(ctSize, ctChunkSize)) for the same
// input. Pinned by TestEncryptedLayoutChunkCountsAgreeWithPlanChunks.
func ChunkCountPlaintext(plainSize, plainChunkSize int64) int {
	if plainSize <= 0 {
		return 0
	}
	aligned := AlignChunkSize(plainChunkSize)
	if aligned <= 0 || plainSize <= aligned {
		return 1
	}
	n := plainSize / aligned
	if plainSize%aligned != 0 {
		n++
	}
	return int(n)
}

// DecryptRange reads plaintext [off, off+length) out of an object that holds framed
// ciphertext.
//
// This is not on the transfer path -- Movexa copies ciphertext without ever needing
// the key on the writing side -- and exists for the two places that do need
// plaintext back: tests proving a round trip, and an operator recovering a file from
// a destination whose source is gone.
func DecryptRange(ctx context.Context, dst connector.Session, m ItemMaterial, key string, off, length int64) ([]byte, error) {
	plainSize, err := plaintextSizeOf(ctx, dst, key)
	if err != nil {
		return nil, err
	}
	if off < 0 || off >= plainSize {
		return nil, io.EOF
	}
	if length <= 0 || off+length > plainSize {
		length = plainSize - off
	}
	out := make([]byte, 0, length)
	first := off / CryptoFrameSize
	last := (off + length - 1) / CryptoFrameSize
	for i := first; i <= last; i++ {
		start := i * CryptoFrameSize
		want := CryptoFrameSize
		if start+want > plainSize {
			want = plainSize - start
		}
		rc, err := dst.NewReader(ctx, key, i*ChunkStride(), FrameSize(want))
		if err != nil {
			return nil, err
		}
		framed, err := io.ReadAll(rc)
		rc.Close()
		if err != nil {
			return nil, fmt.Errorf("crypto: read frame %d of %s: %w", i, key, err)
		}
		plain, err := OpenFrame(m.Cipher, m.DEK, m.RunPrefix, m.RunID, m.ItemID, uint32(i), framed)
		if err != nil {
			return nil, fmt.Errorf("crypto: decrypt frame %d of %s: %w", i, key, err)
		}
		from, to := int64(0), int64(len(plain))
		if i == first {
			from = off - start
		}
		if i == last {
			to = off + length - start
		}
		out = append(out, plain[from:to]...)
	}
	return out, nil
}

// plaintextSizeOf inverts FramedSize to recover an object's plaintext size from its
// ciphertext size.
func plaintextSizeOf(ctx context.Context, dst connector.Session, key string) (int64, error) {
	obj, err := dst.Stat(ctx, key)
	if err != nil {
		return 0, err
	}
	return PlaintextSize(obj.Size)
}

// PlaintextSize inverts FramedSize. It reports an error rather than a best guess for
// a size no encrypted object could have, which is how an encrypted job pointed at a
// destination holding a previous plaintext run says so.
func PlaintextSize(ctSize int64) (int64, error) {
	if ctSize <= 0 {
		return 0, nil
	}
	stride := ChunkStride()
	full := ctSize / stride
	rem := ctSize % stride
	if rem == 0 {
		return full * CryptoFrameSize, nil
	}
	// A trailing partial frame must itself be header + data + tag.
	if rem <= int64(frameHeader)+TagSize {
		return 0, fmt.Errorf("%w: ciphertext size %d leaves %d trailing bytes", ErrFrame, ctSize, rem)
	}
	return full*CryptoFrameSize + rem - int64(frameHeader) - TagSize, nil
}

// Hash is the leaf hash used over chunk bytes; kept here so the engine's digest of
// ciphertext and internal/engine/verify.go's re-hash are the same function.
func Hash(chunks ...[]byte) []byte {
	h := NewHash()
	for _, c := range chunks {
		h.Write(c)
	}
	return h.Sum(nil)
}

// Hasher is the streaming form of Hash.
func Hasher() hash.Hash { return NewHash() }

package engine

// Client-side encryption, engine side. The construction itself lives in
// internal/crypto; this file is only the glue that decides WHEN a run is
// encrypted and threads the resulting view through the pipeline.
//
// # The shape of the integration
//
// Plan mints a data key, persists its envelope, and plans the run in
// *ciphertext* units. Every later stage sees the source as a
// crypto.SourceSession -- a connector.Session whose Stat reports ciphertext
// sizes and whose NewReader yields framed ciphertext -- and because a transport
// is a faithful byte-mover, everything downstream (chunk layout, digests,
// verification, resume reconciliation) operates on ciphertext unchanged.
// Nothing in pkg/transport or pkg/connector knows crypto exists.
//
// # Why the wrapper is applied inside the engine
//
// Callers (internal/cli, internal/api, internal/worker) open endpoints with
// OpenEndpoints and hand the sessions to Transfer/Verify/Resume/Repair. If
// encryption were their responsibility, four call sites -- one of them the HTTP
// API -- would each have to remember to do it, and forgetting is not a compile
// error: it silently copies plaintext. Doing it here means one place gets it
// right and a caller cannot bypass it.

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"

	"github.com/deziss/movexa/internal/crypto"
	"github.com/deziss/movexa/internal/secret"
	"github.com/deziss/movexa/internal/spec"
	"github.com/deziss/movexa/internal/store"
	"github.com/deziss/movexa/internal/store/db"
	"github.com/deziss/movexa/pkg/connector"
	"github.com/deziss/movexa/pkg/movexatypes"
)

// ErrTransportCannotEncrypt means a job asked for encryption but the transport
// it would use moves bytes without reading them through Movexa, so it cannot
// encrypt them. This is an error rather than a silent fallback because copying
// plaintext under a spec that said "encrypt" is the one outcome a user of this
// feature cannot accept.
var ErrTransportCannotEncrypt = errors.New("engine: transport cannot satisfy the job's encryption requirement")

// maxKeyIDLen bounds the KEK identifier stored inside the envelope.
// crypto.Envelope.Encode stores the length in one byte and panics past 255; a
// reference is normally far shorter, so this cap turns a would-be panic (an
// absurdly long vault path) into a slightly truncated label instead.
const maxKeyIDLen = 240

// resolveKEK turns encryption.kek (a reference) into key material.
//
// The reference is resolved fresh on every call -- nothing here caches a key --
// so a revoked secret stops working at the next stage boundary rather than at
// the next process restart. Errors never include the resolved value;
// internal/secret guarantees that for every scheme.
func resolveKEK(ctx context.Context, jobSpec movexatypes.JobSpec) ([]byte, error) {
	ref := jobSpec.Encryption.KEK
	if ref == "" {
		return nil, errors.New("engine: encryption enabled but encryption.kek is empty")
	}
	if !secret.IsRef(ref) {
		// Admission normally catches this (internal/spec). Re-checked because a
		// job row can predate that check, and the cost of not noticing is a key
		// sitting in the jobs table as JSONB.
		return nil, errors.New("engine: encryption.kek must be a secret reference (env:, file:, vault:)")
	}
	v, err := secret.NewResolver().Resolve(ctx, ref)
	if err != nil {
		return nil, fmt.Errorf("engine: resolve encryption.kek: %w", err)
	}
	if v == "" {
		return nil, fmt.Errorf("engine: encryption.kek %q resolved to an empty value", ref)
	}
	return []byte(v), nil
}

// keyIDFor labels which KEK wrapped a run's data key. It stores the reference,
// never the secret: the reference is the thing an operator needs in order to
// find the key afterwards.
func keyIDFor(jobSpec movexatypes.JobSpec) string {
	ref := jobSpec.Encryption.KEK
	if len(ref) <= maxKeyIDLen {
		return ref
	}
	return ref[:maxKeyIDLen] + "~"
}

// planKeys mints the key material for a run Plan is about to write, plus the
// envelope to persist with it. Called once, by Plan.
func planKeys(ctx context.Context, jobSpec movexatypes.JobSpec, runID uuid.UUID) (*crypto.Run, []byte, error) {
	cipher, err := spec.EncryptionCipher(jobSpec)
	if err != nil {
		return nil, nil, fmt.Errorf("engine: encryption cipher: %w", err)
	}
	kek, err := resolveKEK(ctx, jobSpec)
	if err != nil {
		return nil, nil, err
	}
	run, env, err := crypto.NewRun(cipher, kek, keyIDFor(jobSpec), runID)
	if err != nil {
		return nil, nil, fmt.Errorf("engine: mint run key: %w", err)
	}
	return run, env.Encode(), nil
}

// jobSpecForRun re-reads the job a run belongs to and decodes its spec.
//
// Every stage that runs after Plan needs the spec's encryption.kek reference to
// rebuild the run's key material, and the run row is the only handle those
// stages have. Decoding from the jobs row rather than trusting a spec the caller
// happens to hold also means a resumed run uses the same spec `movexa run` used,
// which is the documented behavior of the CLI and API resume paths.
func (e *Engine) jobSpecForRun(ctx context.Context, run db.Run) (movexatypes.JobSpec, error) {
	job, err := e.Store.GetJob(ctx, e.Scope, run.JobID)
	if err != nil {
		return movexatypes.JobSpec{}, fmt.Errorf("engine: load job %s for run %s: %w", run.JobID, run.ID, err)
	}
	return store.DecodeJobSpec(job)
}

// runKeys rebuilds a run's live key material from its persisted envelope.
//
// Returns (nil, nil) for a run that is not encrypted, which is how an
// unencrypted run flows through this code untouched -- no stage needs its own
// "is this run encrypted" branch.
//
// The envelope carries the cipher and the nonce prefix, so a run resumed after
// its job spec was edited still decrypts what it already wrote; only the KEK
// comes from the spec. A run whose envelope exists but whose KEK no longer
// unlocks it is reported as unrecoverable rather than being re-keyed, because
// re-keying would strand the ciphertext the run already wrote.
func (e *Engine) runKeys(ctx context.Context, run db.Run, jobSpec movexatypes.JobSpec) (*crypto.Run, error) {
	if len(run.KeyEnvelope) == 0 {
		return nil, nil
	}
	env, err := crypto.DecodeEnvelope(run.KeyEnvelope)
	if err != nil {
		return nil, fmt.Errorf("engine: run %s key envelope: %w", run.ID, err)
	}
	kek, err := resolveKEK(ctx, jobSpec)
	if err != nil {
		return nil, err
	}
	dek, err := env.Unwrap(kek)
	if err != nil {
		return nil, fmt.Errorf("engine: run %s: encryption.kek does not unlock this run's data key (%v); "+
			"what the run already wrote is unreadable with this secret", run.ID, err)
	}
	keys, err := crypto.RunFromEnvelope(env, dek, run.ID)
	if err != nil {
		return nil, fmt.Errorf("engine: run %s key material: %w", run.ID, err)
	}
	return keys, nil
}

// encryptedSource returns the session a stage should read source objects
// through: src itself when keys is nil (the run is unencrypted), or a ciphertext
// view of it otherwise.
//
// The returned session BORROWS src. It must not be closed by the caller: the
// code that opened src still owns its lifetime (see OpenEndpoints' contract),
// and every stage closes through Endpoints.Close. Wrapping is cheap -- a pointer
// plus a plaintext-size cache -- so calling this once per stage costs nothing.
func encryptedSource(src connector.Session, keys *crypto.Run) (connector.Session, error) {
	if keys == nil {
		return src, nil
	}
	// Idempotent on purpose. RunClaimed wraps the source and then hands it to
	// Transfer for the still-pending items, which wraps again; without this check
	// the second pass would encrypt ciphertext, and the result would be a
	// correctly-authenticated blob of nonsense. Detecting an existing view is
	// also the only way to keep that composition legal rather than forbidden,
	// which matters because the two stages legitimately want the same view.
	if _, ok := src.(*crypto.SourceSession); ok {
		return src, nil
	}
	view, err := crypto.NewSourceSession(src, keys)
	if err != nil {
		return nil, fmt.Errorf("engine: encrypting source view: %w", err)
	}
	return view, nil
}

// encryptSourceFor is the one-step entry point for a stage holding a run row and
// a plaintext source session: load the spec if the run has a key, rebuild the
// key material, and hand back the session to move bytes from.
//
// Stages call this instead of doing the three steps themselves so that "resume
// forgot to re-derive the key" cannot be a bug in one stage and not another.
func (e *Engine) encryptSourceFor(ctx context.Context, run db.Run, src connector.Session) (connector.Session, error) {
	if len(run.KeyEnvelope) == 0 {
		return src, nil
	}
	jobSpec, err := e.jobSpecForRun(ctx, run)
	if err != nil {
		return nil, err
	}
	keys, err := e.runKeys(ctx, run, jobSpec)
	if err != nil {
		return nil, err
	}
	return encryptedSource(src, keys)
}

// encryptedChunking converts a planned item's plaintext size and engine chunk
// size into the (size, chunk size) pair the transport and the chunk_state rows
// must use.
//
// Both numbers come from crypto.EncryptedLayout rather than ad-hoc arithmetic:
// that is the function whose tests pin the fact that engine chunk boundaries
// land on crypto-frame boundaries, which is what lets a destination offset
// determine which frame to decrypt. The plaintext chunking *policy* stays where
// it was (chunkSizeFor, 8 MiB..512 MiB); EncryptedLayout only translates it into
// ciphertext coordinates, growing a chunk by at most one frame of overhead.
func encryptedChunking(plainSize, plainChunkSize int64) (ctSize, ctChunkSize int64) {
	return crypto.EncryptedLayout(plainSize, plainChunkSize)
}

// checkTransportEncryptable rejects a transport that cannot honor encryption.
//
// Two transports bypass Movexa's byte path -- one the selector may choose, one
// that only an explicit pin can reach:
//
//   - "servercopy" is chosen automatically whenever both sides report ServerCopy
//     on the same backend. It asks the backend to duplicate the object; Movexa
//     never reads the bytes, so there is nothing to encrypt, and the result would
//     be readable plaintext at the destination. internal/selector already
//     declines to offer it for an encrypting profile (transport.Profile.
//     Encrypt); this catches a job-spec pin.
//   - "rsync" shells out to a real rsync between endpoints. It is reachable only
//     through a pin, so there is no automatic path to guard -- but pinning it
//     *and* asking for encryption is a contradiction, and the honest answer is to
//     refuse rather than quietly copy plaintext.
//
// Every other transport (stream, multipart, croc) pumps task.Src.NewReader
// through Movexa, which is exactly where the ciphertext view attaches, so they
// encrypt for free and need no case here.
func checkTransportEncryptable(transportName string) error {
	switch transportName {
	case "servercopy":
		return fmt.Errorf("%w: servercopy has the backend copy the object without Movexa reading it, "+
			"so it cannot encrypt. Pin a transport that moves bytes through Movexa, e.g. transport: stream",
			ErrTransportCannotEncrypt)
	case "rsync":
		return fmt.Errorf("%w: rsync runs outside Movexa and would replicate plaintext. "+
			"Use transport: stream (or multipart) with encryption", ErrTransportCannotEncrypt)
	default:
		return nil
	}
}

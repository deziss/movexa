// Package transport defines Movexa's byte-movement contract. A Transport
// moves bytes between two already-open connector.Session values for one
// Task; it knows nothing about jobs, runs, or scheduling — that's
// internal/engine's job. See docs/CONNECTOR_GUIDE.md.
package transport

import (
	"context"
	"sort"
	"sync"

	"github.com/deziss/movexa/pkg/connector"
)

// Transport moves bytes for one Task and reports progress + durable
// per-chunk checkpoints as it goes.
type Transport interface {
	// Name is the transport's registry key, e.g. "stream", "multipart",
	// "rsync", "croc", "servercopy".
	Name() string

	// Fit scores how well this transport suits p: 0 means unusable given
	// p (e.g. rsync when either side lacks a POSIX filesystem), higher is
	// better. internal/selector.Select calls Fit across every registered
	// transport and additionally applies overlay adjustments (see
	// selector.go) — Fit itself should be a simple, fast, deterministic
	// judgment based only on p.
	Fit(p Profile) int

	// Transfer moves t.SrcObj from t.Src to t.Dst under key t.DstKey. If
	// t.Resume is non-nil, Transfer continues a previously interrupted
	// transfer rather than starting over — see docs/ENGINE.md's Resume
	// section; the reconciliation that produces a valid t.Resume happens in
	// internal/engine, not here. Transfer sends CheckpointSink writes after
	// each durably-committed part/chunk and Progress updates on prog;
	// callers should treat prog as best-effort (it may not be read).
	Transfer(ctx context.Context, t Task, ck CheckpointSink, prog chan<- Progress) (Result, error)
}

// ResumeToken carries whatever a Transport needs to continue a prior
// attempt. Its fields are transport-specific; internal/engine constructs one
// from reconciled destination state (e.g. an S3 UploadId + already-uploaded
// PartETags, or a verified byte offset into a partial local file) — see
// docs/adr/0002-dest-as-source-of-truth-resume.md.
type ResumeToken struct {
	UploadID      string               // set when resuming a connector.MultipartResumer upload.
	UploadedParts []connector.PartETag // authoritative parts already on the destination (from ListParts) — S3/multipart path.

	// DoneChunks is the connector-agnostic equivalent for chunked (non-
	// multipart) transports: chunks the engine has RE-VERIFIED against the
	// real destination (not just trusted from a stale checkpoint row — see
	// docs/adr/0002) before this attempt started. A Transport must skip
	// re-transferring these and fold Digest into the overall Merkle root at
	// PartNum's position, exactly as if it had just transferred them.
	DoneChunks []DoneChunk
}

// DoneChunk is one chunk the engine has already verified durable and
// correct on the destination.
type DoneChunk struct {
	PartNum int
	Digest  []byte
}

// Task describes one object's transfer.
type Task struct {
	Src, Dst    connector.Session
	SrcObj      connector.Object
	DstKey      string
	Resume      *ResumeToken // nil on a first attempt.
	Hash        connector.HashAlgo
	ChunkSize   int64
	Parallelism int // max concurrent chunk workers for this one item; 0 = transport picks a default.
	Encrypt     bool
}

// Progress is a best-effort, frequent update. It is not the durable
// checkpoint record — see CheckpointSink for that.
type Progress struct {
	Key        string
	BytesDone  int64
	BytesTotal int64
	SpeedBps   float64
	Retries    int
}

// Result is what Transfer returns on success.
type Result struct {
	Object connector.Object
	Digest []byte // BLAKE3 (or Hash-algo) digest of the transferred content.
	Bytes  int64
}

// Chunk describes one durably-committed part of a chunked/multipart
// transfer, as reported to a CheckpointSink.
type Chunk struct {
	PartNum int
	Offset  int64
	Length  int64
	Digest  []byte // Merkle leaf for this chunk.
	ETag    string // provider part ETag, if any (e.g. S3 UploadPart).
}

// CheckpointSink receives durable per-chunk progress from a Transport. The
// engine's implementation batches these into Postgres (see
// docs/ENGINE.md — checkpoint writes are batched, not per-byte); Transport
// implementations should call it once per durably-committed chunk/part, not
// more often than that.
type CheckpointSink interface {
	CommitChunk(ctx context.Context, c Chunk) error

	// SetUploadID durably records a freshly-obtained connector.MultipartResumer
	// upload ID BEFORE any part upload begins — the multipart equivalent of a
	// staging file's path being implicit in its key (see
	// connector.PartialReader's doc comment): unlike that path, an upload ID
	// is opaque and provider-assigned, so it cannot be recomputed on resume
	// and MUST be persisted the instant it's known. A Transport implementing
	// a multipart-style resume calls this exactly once per fresh (non-
	// resumed) upload, right after obtaining the ID — see
	// transports/multipart and docs/adr/0002-dest-as-source-of-truth-resume.md.
	SetUploadID(ctx context.Context, uploadID string) error
}

// --- registry -----------------------------------------------------------
//
// Populated at init() time by each transport package, imported for side
// effects by internal/connreg/all.go — same compile-time-registry rationale
// as pkg/connector (see docs/adr/0001-registry-not-so.md).

var (
	registryMu sync.RWMutex
	registry   = map[string]Transport{}
)

// Register adds t to the global registry under t.Name(). Panics on a
// duplicate name (a programming error, not a runtime condition).
func Register(t Transport) {
	registryMu.Lock()
	defer registryMu.Unlock()
	name := t.Name()
	if _, exists := registry[name]; exists {
		panic("transport: name " + name + " registered twice")
	}
	registry[name] = t
}

// Get returns the transport registered under name, or nil if none.
func Get(name string) Transport {
	registryMu.RLock()
	defer registryMu.RUnlock()
	return registry[name]
}

// All returns every registered transport, sorted by name.
func All() []Transport {
	registryMu.RLock()
	defer registryMu.RUnlock()
	names := make([]string, 0, len(registry))
	for n := range registry {
		names = append(names, n)
	}
	sort.Strings(names)
	out := make([]Transport, 0, len(names))
	for _, n := range names {
		out = append(out, registry[n])
	}
	return out
}

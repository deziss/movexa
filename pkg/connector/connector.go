// Package connector defines Movexa's frozen source/destination contract.
//
// This package MUST NOT import anything from internal/* and must not pull in
// infrastructure dependencies (database drivers, cloud SDKs, message
// buses) — see docs/ARCHITECTURE.md's ownership rules and
// docs/CONNECTOR_GUIDE.md. Every method here is context-first and returns
// descriptors rather than live handles (never a *os.File, never a raw
// provider SDK client) specifically so these signatures can serialize onto
// gRPC unchanged when the out-of-process plugin model lands — see
// docs/adr/0001-registry-not-so.md.
package connector

import (
	"context"
	"io"
	"iter"
	"time"
)

// Scheme identifies a connector, e.g. "file", "sftp", "s3". It is the URI
// scheme an Endpoint is parsed from (see ParseURI in endpoint.go) and the key
// connectors are registered and looked up under (see registry.go).
type Scheme = string

// SecretRef is a reference to a secret, never the secret's value — e.g.
// "env:MOVEXA_S3_SECRET_KEY" or "vault:kv/movexa#s3_secret". Connectors
// resolve a SecretRef to an actual value at Open time via internal/secret;
// pkg/connector itself never sees or logs a literal secret.
type SecretRef string

// Connector is a cheap, stateless factory for one storage system. It
// performs no data-plane I/O itself — Open just establishes a Session
// (dial SSH, build a cloud SDK client, resolve a local root); all bytes move
// through the Session and the transports in pkg/transport.
type Connector interface {
	// Scheme reports the URI scheme this connector handles, e.g. "s3".
	Scheme() Scheme

	// Open establishes a live Session bound to ep. It should be cheap: no
	// bulk listing, no data transfer. Secrets in ep.Secret are resolved here.
	Open(ctx context.Context, ep Endpoint) (Session, error)

	// Capabilities reports what this connector supports. The engine uses
	// this to size chunks and to drive the transport selector — under-
	// reporting a real capability only costs performance; over-reporting
	// one that isn't actually supported can corrupt data, so implementers
	// must be conservative here.
	Capabilities() Caps
}

// Session is a live, bound connection to one endpoint — the data plane.
// Implementations must be safe for concurrent use by multiple goroutines:
// the engine calls NewReader/NewWriter concurrently from its chunk worker
// pool against the same Session.
type Session interface {
	io.Closer

	// Discover streams entries lazily. Implementations MUST NOT eagerly
	// materialize the full listing — a prefix or export can have 100M+
	// objects. Iteration stops (and any underlying pagination should stop)
	// as soon as the consumer stops ranging.
	Discover(ctx context.Context, opts DiscoverOpts) iter.Seq2[Object, error]

	// Stat returns metadata for a single key.
	Stat(ctx context.Context, key string) (Object, error)

	// NewReader opens a ranged reader over [off, off+length). Connectors
	// that report Caps.RandomRead must support arbitrary off/length so the
	// engine can read one object in parallel chunks; others may ignore
	// length semantics beyond a single whole-object read starting at off=0.
	NewReader(ctx context.Context, key string, off, length int64) (io.ReadCloser, error)

	// NewWriter opens a writer for key. Called exactly ONCE per item by the
	// engine — never once per chunk, even for a chunked parallel transfer;
	// see RandomWriter for how chunked writes reuse this single Writer. off
	// is the sequential starting position for plain Write calls (nonzero
	// only when resuming an append-style write on a connector that lacks
	// Caps.RandomWrite). total is the final object size, if known — some
	// connectors need it up front (e.g. to pre-size a file or pick a
	// multipart part size). Nothing written is visible to readers of key
	// until Writer.Commit succeeds.
	NewWriter(ctx context.Context, key string, off, total int64, o Object) (Writer, error)

	// Mkdir ensures key exists as a directory/prefix marker. A no-op for
	// connectors with no directory concept (e.g. flat object stores).
	Mkdir(ctx context.Context, key string) error
}

// Writer stages bytes for key. Nothing becomes visible to a concurrent
// reader of the same key until Commit succeeds — Commit must be atomic from
// the caller's point of view (e.g. temp-file rename, CompleteMultipartUpload,
// fsync-then-publish), and is called exactly ONCE by the engine regardless
// of how many Write/WriteAt calls preceded it (see RandomWriter).
type Writer interface {
	io.Writer

	// Commit finalizes the write atomically and returns the resulting
	// Object as the destination now sees it (size/etag/modtime may differ
	// slightly from what the caller supplied, e.g. a provider-assigned
	// ETag). The engine calls this only after confirming every chunk has
	// landed (whole-item transfers: after the single Write returns).
	Commit(ctx context.Context) (Object, error)

	// Abort discards whatever Commit would have finalized (delete a partial
	// file, AbortMultipartUpload). Safe to call after a failed or partial
	// set of Write calls; must not be called after a successful Commit.
	Abort(ctx context.Context) error
}

// ObjectKind distinguishes what an Object represents.
type ObjectKind int

const (
	KindFile ObjectKind = iota
	KindDir
	KindSymlink
)

func (k ObjectKind) String() string {
	switch k {
	case KindFile:
		return "file"
	case KindDir:
		return "dir"
	case KindSymlink:
		return "symlink"
	default:
		return "unknown"
	}
}

// HashAlgo names a checksum algorithm. The zero value ("") means "no cheap
// native hash available" (see Caps.NativeHash).
type HashAlgo string

const (
	HashNone   HashAlgo = ""
	HashMD5    HashAlgo = "md5"
	HashCRC32C HashAlgo = "crc32c"
	HashBLAKE3 HashAlgo = "blake3"
	HashSHA256 HashAlgo = "sha256"
)

// Object describes one entry a connector knows about — a descriptor, never a
// live handle. This is deliberate: descriptors serialize across process
// boundaries (and eventually gRPC) unchanged; file handles and SDK clients
// don't.
type Object struct {
	Key     string
	Kind    ObjectKind
	Size    int64
	ModTime time.Time
	Mode    uint32 // POSIX-style permission bits; connectors without a permission
	// model (most object stores) leave this zero and report
	// Caps.PreservePerms=false.
	UID, GID int // -1 if not applicable/unknown.
	ETag     string
	// Meta carries connector-specific metadata: content-type, xattr,
	// ACL summary, symlink target, etc. Keys are connector-defined;
	// consumers that need a specific key should document which connector
	// they expect it from.
	Meta map[string]string
}

// DiscoverOpts narrows what Discover streams.
type DiscoverOpts struct {
	Prefix    string
	Recursive bool
}

// Locality is a coarse network-distance hint used by the transport selector.
type Locality int

const (
	LocalityLocal Locality = iota
	LocalityLAN
	LocalityWAN
	LocalityCloud
)

// Caps declares what a connector supports. The engine and
// internal/selector both read this — see the package doc comment on being
// conservative here.
type Caps struct {
	RandomRead    bool     // ranged reads supported -> the engine may parallelize reads of one object.
	RandomWrite   bool     // positional writes supported -> parallel writes + append-based resume.
	ServerCopy    bool     // implements Copier (same-backend server-side copy).
	Multipart     bool     // implements MultipartResumer.
	NativeHash    HashAlgo // cheap provider-native checksum, if any (pre-filter only — never sole verification).
	PreservePerms bool     // Mode/UID/GID are meaningful and round-trip.
	Snapshot      bool     // implements Snapshotter.
	Location      Locality
	MaxParallel   int // connector-recommended cap on concurrent operations against one session (0 = no opinion).
}

package connector

import (
	"context"
	"io"
)

// The interfaces in this file are discovered by type assertion against a
// Session (the same pattern rclone uses for its optional backend features).
// Implement whichever apply to your connector — see docs/CONNECTOR_GUIDE.md.

// Deleter removes an object.
type Deleter interface {
	Delete(ctx context.Context, key string) error
}

// Copier performs a server-side, same-backend copy: bytes never traverse
// Movexa. CanCopyFrom lets a connector accept only sessions it can actually
// server-copy from (e.g. same bucket/region/account); the engine falls back
// to a normal read/write transport whenever CanCopyFrom returns false.
type Copier interface {
	CanCopyFrom(src Session) bool
	CopyFrom(ctx context.Context, src Session, srcKey, dstKey string, o Object) (Object, error)
}

// Verifier returns a cheap, provider-native checksum for key. This is a
// PRE-FILTER only — a fast way to skip identical objects during planning —
// never the sole basis for post-transfer verification (see docs/ENGINE.md's
// Verify stage, which uses BLAKE3 Merkle roots computed during transfer).
type Verifier interface {
	Checksum(ctx context.Context, key string, algo HashAlgo) ([]byte, error)
}

// PartETag identifies one uploaded part of a multipart object.
type PartETag struct {
	PartNumber int
	ETag       string
	Size       int64
}

// MultipartResumer is the resumable-upload surface a connector implements
// when its backend has a real multipart API (S3 and equivalents). ListParts
// is the resume-correctness anchor: on resume the engine treats whatever
// ListParts reports as authoritative over any local checkpoint state — see
// docs/adr/0002-dest-as-source-of-truth-resume.md. AbortUpload is also the
// rollback surface for this connector.
type MultipartResumer interface {
	InitUpload(ctx context.Context, key string, size int64) (uploadID string, partSize int64, err error)
	UploadPart(ctx context.Context, key, uploadID string, partNum int, r io.Reader, size int64) (PartETag, error)
	ListParts(ctx context.Context, key, uploadID string) ([]PartETag, error)
	CompleteUpload(ctx context.Context, key, uploadID string, parts []PartETag) (Object, error)
	AbortUpload(ctx context.Context, key, uploadID string) error
}

// Metadataer reads/writes connector-specific metadata (xattr, ACL summaries,
// content-type) independently of object content — used to apply
// permissions/metadata *after* content is committed, since Writer.Commit's
// atomicity guarantee only covers content.
type Metadataer interface {
	ReadMeta(ctx context.Context, key string) (map[string]string, error)
	WriteMeta(ctx context.Context, key string, m map[string]string) error
}

// RandomWriter is implemented by a Writer returned from a connector whose
// Caps.RandomWrite is true. NewWriter is still called exactly ONCE per item
// (never once per chunk) — a connector reporting RandomWrite lets the
// engine's chunk workers call WriteAt concurrently against that SAME Writer
// instance, each into its own disjoint byte range, instead of falling back
// to one goroutine calling sequential Write in order. Writer.Commit is still
// called exactly once, by the engine, only after every chunk has landed
// (see docs/ENGINE.md's Transfer section) — it is the atomic
// rename/publish step, not something each chunk triggers independently.
// Connectors without random-access writes (most non-local backends) simply
// don't implement this; the engine detects its absence via type assertion
// and falls back to sequential Write calls in chunk order.
type RandomWriter interface {
	io.WriterAt
}

// PartialReader is implemented by a connector that stages writes somewhere
// engine-visible before Commit publishes them (e.g. local/sftp's
// `.movexa-partial` temp file) and can expose that staging content for
// resume reconciliation — see docs/adr/0002-dest-as-source-of-truth-resume.md.
// The engine uses this to RE-VERIFY each chunk a stale checkpoint claims is
// done by re-reading and re-hashing it from the real staged bytes, never by
// trusting the checkpoint row alone. Connectors with no meaningful "partial"
// concept (most whole-object-PUT backends, and anything using
// MultipartResumer instead — S3's resume goes through ListParts, not this)
// simply don't implement it; resume for their chunked items just restarts
// from scratch, which is correct, just not granular.
type PartialReader interface {
	// StatPartial reports the staged (not-yet-committed) object's current
	// size, or ErrNotFound if no write is in progress for key.
	StatPartial(ctx context.Context, key string) (Object, error)
	// NewPartialReader reads a byte range from the staged content, with the
	// same off/length semantics as Session.NewReader.
	NewPartialReader(ctx context.Context, key string, off, length int64) (io.ReadCloser, error)
}

// RsyncSpec is what a connector session reports about one key so
// transports/rsync can construct a real `rsync` CLI invocation for it — the
// one place Movexa's transport layer is allowed to reach past the Session
// abstraction into real filesystem paths / SSH connection details, because
// the whole point of this transport is handing bytes to the actual `rsync`
// binary, which has no notion of connector.Session at all.
type RsyncSpec struct {
	// Local is true when Path is a real, absolute path on THIS process's own
	// filesystem (e.g. connectors/local) — rsync needs no `-e ssh` remote
	// shell for this side.
	Local bool
	// Path is the absolute local path (Local=true), or the remote path
	// component of a `user@host:path` rsync target (Local=false).
	Path string
	// User/Host/Port identify the remote side when Local is false.
	User string
	Host string
	Port int
	// SSHArgs are the extra arguments this side's `ssh` remote-shell needs
	// (identity file, known_hosts file, port) — passed via `rsync -e "ssh
	// ...SSHArgs"`. Empty when Local is true.
	SSHArgs []string
}

// RsyncTarget is implemented by a connector session that can be reached by
// the real `rsync` binary — either a real local path, or an ssh-reachable
// remote path backed by genuine key-based auth (rsync-over-ssh has no clean
// non-interactive path for password auth without adding a new dependency
// like sshpass, so a connector configured with password auth simply doesn't
// implement this for a given session). transports/rsync's Fit returns 0
// whenever the type assertion fails on either side of a task; the stream
// transport covers that case instead — this is purely an accelerator, never
// the only way to move bytes.
type RsyncTarget interface {
	RsyncSpec(ctx context.Context, key string) (RsyncSpec, error)
}

// SnapshotID identifies a point-in-time snapshot a Snapshotter created.
type SnapshotID string

// Snapshotter enables rollback beyond "delete what this run created" — a
// connector that can snapshot a root before a mirror/incremental run can
// restore exactly that prior state on rollback. No Phase 1 connector
// implements this; see docs/DEFERRED.md.
type Snapshotter interface {
	Snapshot(ctx context.Context, root string) (SnapshotID, error)
	Rollback(ctx context.Context, id SnapshotID) error
}

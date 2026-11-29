// Package movexatypes holds the shared data shapes that flow between
// internal/spec (YAML decode), internal/engine (the pipeline), internal/store
// (persistence), internal/api (REST DTOs), and internal/cli — one set of
// types instead of each layer inventing its own and translating at every
// boundary. It depends only on pkg/connector (for Object descriptors); it
// does not depend on pkg/transport, so pkg/transport's Profile stays
// self-contained (see pkg/transport/selector.go's doc comment).
package movexatypes

import (
	"time"

	"github.com/google/uuid"

	"github.com/deziss/movexa/pkg/connector"
)

// SyncMode is how a job compares source and destination over its lifetime.
type SyncMode string

const (
	ModeOneshot     SyncMode = "oneshot"     // transfer once; existing identical dest items are skipped.
	ModeMirror      SyncMode = "mirror"      // like oneshot, plus delete dest items absent from source.
	ModeIncremental SyncMode = "incremental" // like oneshot, but diff by checksum, not just size/mtime.
	ModeContinuous  SyncMode = "continuous"  // ongoing live sync (Phase 2+ — no Phase 1 transport implements this; see docs/DEFERRED.md).
)

// VerifyMode selects how thorough post-transfer verification is.
type VerifyMode string

const (
	VerifyNone     VerifyMode = "none"
	VerifySize     VerifyMode = "size"     // L0 only.
	VerifyQuick    VerifyMode = "quick"    // size + mtime, no content hash.
	VerifyChecksum VerifyMode = "checksum" // L1: full content hash (Merkle root from per-chunk digests).
	VerifyDeep     VerifyMode = "deep"     // L1 + L2 + L3 (perms/mtime/uid/gid + xattr/ACL).
)

// EndpointSpec is a job spec's source/dest block: a URI plus an out-of-band
// secret reference (see connector.SecretRef — never a literal secret).
type EndpointSpec struct {
	URI    string              `yaml:"uri" json:"uri"`
	Secret connector.SecretRef `yaml:"secret,omitempty" json:"secret,omitempty"`
}

// VerifySpec configures the Verify stage.
type VerifySpec struct {
	Mode  VerifyMode         `yaml:"mode" json:"mode"`
	Hash  connector.HashAlgo `yaml:"hash,omitempty" json:"hash,omitempty"`
	Perms bool               `yaml:"perms,omitempty" json:"perms,omitempty"`
}

// Options configures the Transfer stage.
type Options struct {
	Concurrency int    `yaml:"concurrency,omitempty" json:"concurrency,omitempty"`
	PartSize    string `yaml:"part_size,omitempty" json:"part_size,omitempty"`     // e.g. "16MiB"; parsed by internal/spec.
	Compression string `yaml:"compression,omitempty" json:"compression,omitempty"` // "auto"|"none"|"gzip"|"zstd".
	Dedup       bool   `yaml:"dedup,omitempty" json:"dedup,omitempty"`
	Retries     int    `yaml:"retries,omitempty" json:"retries,omitempty"`
	BWLimit     string `yaml:"bw_limit,omitempty" json:"bw_limit,omitempty"` // e.g. "100MiB/s".

	// Encrypt is the shorthand for `encryption: {enabled: true}`. Use the
	// Encryption block to also name a cipher or the KEK reference. Read
	// JobSpec.EncryptionEnabled rather than this field.
	Encrypt bool `yaml:"encrypt,omitempty" json:"encrypt,omitempty"`

	Atomic bool `yaml:"atomic,omitempty" json:"atomic,omitempty"` // roll back fully on fatal failure.
}

// Filters narrows what Discover/Plan considers.
type Filters struct {
	Include []string `yaml:"include,omitempty" json:"include,omitempty"`
	Exclude []string `yaml:"exclude,omitempty" json:"exclude,omitempty"`
	MinSize string   `yaml:"min_size,omitempty" json:"min_size,omitempty"`
	MaxSize string   `yaml:"max_size,omitempty" json:"max_size,omitempty"`
}

// JobSpec is the single source of truth for a job's definition — decoded
// from YAML today (internal/spec), with an HCL adapter into this same struct
// planned for Phase 2 (see docs/DEFERRED.md). Job specs are stored verbatim
// (as JSONB) on the jobs table alongside their structured form.
type JobSpec struct {
	Version   string       `yaml:"version" json:"version"`
	Name      string       `yaml:"name" json:"name"`
	Source    EndpointSpec `yaml:"source" json:"source"`
	Dest      EndpointSpec `yaml:"dest" json:"dest"`
	Mode      SyncMode     `yaml:"mode" json:"mode"`
	Transport string       `yaml:"transport,omitempty" json:"transport,omitempty"` // "auto" | a registered transport name.
	Verify    VerifySpec   `yaml:"verify,omitempty" json:"verify,omitempty"`
	Options   Options      `yaml:"options,omitempty" json:"options,omitempty"`
	Filters   Filters      `yaml:"filters,omitempty" json:"filters,omitempty"`
	Schedule  string       `yaml:"schedule,omitempty" json:"schedule,omitempty"` // cron expression, "@continuous", or "" for one-shot.

	// Encryption configures client-side envelope encryption. The shorthand
	// Options.Encrypt turns it on with defaults; when both are set,
	// Encryption's fields win and Options.Encrypt need not be repeated.
	Encryption EncryptionSpec `yaml:"encryption,omitempty" json:"encryption,omitempty"`
}

// EncryptionEnabled reports whether this job must encrypt what it copies,
// either via the Options.Encrypt shorthand or the full Encryption block.
// Everything that branches on encryption calls this instead of reading either
// field, so the two spellings cannot drift apart.
func (s JobSpec) EncryptionEnabled() bool {
	return s.Options.Encrypt || s.Encryption.Enabled
}

// Op is what Plan decided to do with one item.
type Op string

const (
	OpCreate Op = "create"
	OpUpdate Op = "update"
	OpSkip   Op = "skip"
	OpDelete Op = "delete" // mirror mode only: present at dest, absent at source.
)

// RunStatus tracks one runs row's lifecycle. A Run moves strictly forward
// through these except for the crash-recovery cycle running -> (lease
// expires) -> reclaimed by a new worker -> running again, which is not a
// distinct status — the reclaiming worker just resumes from the same
// "running" status after reconciling against the destination (see
// docs/adr/0002-dest-as-source-of-truth-resume.md).
type RunStatus string

const (
	RunPlanning   RunStatus = "planning"
	RunPlanned    RunStatus = "planned"
	RunRunning    RunStatus = "running"
	RunVerifying  RunStatus = "verifying"
	RunDone       RunStatus = "done"
	RunFailed     RunStatus = "failed"
	RunCancelled  RunStatus = "cancelled"
	RunRolledBack RunStatus = "rolledback"
)

// PlanItem is one row of a materialized plan.
type PlanItem struct {
	Key    string
	Op     Op
	Reason string // "new" | "size-diff" | "mtime-newer" | "checksum-diff" | "identical" | "dest-only".
	Src    connector.Object
	Dst    *connector.Object // nil when Op == OpCreate.
	Bytes  int64
}

// PlanCounts summarizes a Plan for a quick human-readable header.
type PlanCounts struct {
	Create, Update, Delete, Skip int64
}

// Plan is the output of the Plan stage: what will move, how, and why. Items
// may be streamed from internal/store rather than held wholesale in memory
// for huge trees — see docs/ENGINE.md's Plan section.
type Plan struct {
	RunID      uuid.UUID
	Transport  string
	Reason     string // the selector's Decision.Reason — what `movexa plan --explain` prints.
	Items      []PlanItem
	TotalBytes int64
	Counts     PlanCounts

	// WireBytes is TotalBytes as it will exist at the destination. Equal to it
	// unless Encrypted, in which case it is larger by the framing overhead
	// (~0.003%). Anything that reports progress against the destination — the
	// run's total_bytes, byte-based ETA — must use this, not TotalBytes, or an
	// encrypted run appears to finish at more than 100%.
	WireBytes int64
	// Encrypted says this run is client-side encrypted, so every size at the
	// destination is ciphertext and the plaintext is only recoverable with the
	// job's KEK. Cipher names the algorithm; it is informational — the
	// authoritative cipher for a run is the one inside its persisted key envelope.
	Encrypted bool
	Cipher    string
}

// ItemMode is how one item is being moved.
type ItemMode string

const (
	ItemWhole      ItemMode = "whole"      // single read/write, no chunking (small files).
	ItemChunked    ItemMode = "chunked"    // parallel chunked stream transfer.
	ItemMultipart  ItemMode = "multipart"  // destination's native multipart upload.
	ItemServerSide ItemMode = "serverside" // connector.Copier — bytes never traverse Movexa.
)

// ItemStatus tracks one transfer_items row's lifecycle.
type ItemStatus string

const (
	ItemPending   ItemStatus = "pending"
	ItemActive    ItemStatus = "active"
	ItemVerifying ItemStatus = "verifying"
	ItemDone      ItemStatus = "done"
	ItemFailed    ItemStatus = "failed"
	ItemSkipped   ItemStatus = "skipped"
)

// TransferItem is the durable, resumable unit of work for one object.
// DstTemp is the resume handle: a `.movexa-partial-<uuid>` path for
// local/sftp, or an S3 UploadId for multipart — see
// docs/adr/0002-dest-as-source-of-truth-resume.md.
type TransferItem struct {
	ID     uuid.UUID
	RunID  uuid.UUID
	SrcKey string
	DstKey string
	Size   int64

	Mode      ItemMode
	Status    ItemStatus
	BytesDone int64
	ChunkSize int64

	Algo     connector.HashAlgo
	Expected []byte // expected digest (source-side), if known ahead of transfer.
	Actual   []byte // Merkle root computed during/after transfer.

	DstTemp string

	Attempts  int
	UpdatedAt time.Time
}

// ChunkStatus tracks one chunk_state row.
type ChunkStatus string

const (
	ChunkPending  ChunkStatus = "pending"
	ChunkInflight ChunkStatus = "inflight"
	ChunkDone     ChunkStatus = "done"
)

// Checkpoint is one durably-recorded chunk/part — the resume-correctness
// unit for chunked and multipart items (whole-item transfers have no
// Checkpoint rows; resuming them just re-transfers the whole item).
type Checkpoint struct {
	ItemID  uuid.UUID
	PartNum int
	Offset  int64
	Length  int64
	Status  ChunkStatus
	Digest  []byte // BLAKE3 Merkle leaf for this chunk.
	ETag    string // provider part ETag, if any.
	Flushed time.Time
}

// VerifyLevel is how deep a verification pass went.
type VerifyLevel string

const (
	LevelL0 VerifyLevel = "L0" // size only.
	LevelL1 VerifyLevel = "L1" // + content (Merkle root).
	LevelL2 VerifyLevel = "L2" // + permissions/mtime/uid/gid.
	LevelL3 VerifyLevel = "L3" // + xattr/ACL.
)

// VerifyResult is one verification pass's outcome for one item, matching the
// verifications table.
type VerifyResult struct {
	ItemID    uuid.UUID
	Level     VerifyLevel
	OK        bool
	Method    string // "blake3"|"sha256"|"size"|"metadata".
	BadChunks []int  // part numbers that failed, if Level >= L1 and OK == false.
	Expected  string
	Actual    string
	Detail    string
	CheckedAt time.Time
}

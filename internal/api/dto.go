package api

// DTOs — thin, JSON-friendly translations of db.Job/db.Run/db.PlanItem/
// db.TransferItem/db.Verification (which carry pgtype.Timestamptz/*string
// fields awkward for JSON, and are sqlc-generated internal types that
// shouldn't leak across the HTTP boundary) plus the small request/response
// envelopes each handler needs. Conversions use store.FromTimestamptz /
// store.StrOrEmpty (see store.go's doc comments) rather than reaching into
// pgtype directly.

import (
	"encoding/hex"
	"encoding/json"
	"time"

	"github.com/google/uuid"

	"github.com/deziss/movexa/internal/store"
	"github.com/deziss/movexa/internal/store/db"
	"github.com/deziss/movexa/pkg/connector"
	"github.com/deziss/movexa/pkg/movexatypes"
)

// --- Jobs ------------------------------------------------------------------

// JobDTO is the JSON-facing shape of a db.Job, with Spec decoded back into a
// structured movexatypes.JobSpec (nicer for API consumers than raw stored
// bytes) rather than exposing the sqlc row directly.
type JobDTO struct {
	ID        uuid.UUID           `json:"id"`
	Name      string              `json:"name"`
	Spec      movexatypes.JobSpec `json:"spec"`
	Schedule  *string             `json:"schedule,omitempty"`
	CreatedAt time.Time           `json:"created_at"`
	CreatedBy *string             `json:"created_by,omitempty"`
}

func jobDTOFrom(j db.Job) (JobDTO, error) {
	spec, err := store.DecodeJobSpec(j)
	if err != nil {
		return JobDTO{}, err
	}
	return JobDTO{
		ID:        j.ID,
		Name:      j.Name,
		Spec:      spec,
		Schedule:  j.Schedule,
		CreatedAt: j.CreatedAt,
		CreatedBy: j.CreatedBy,
	}, nil
}

// CreateJobRequest is unused directly — POST /jobs accepts a raw YAML/JSON
// body decoded via internal/spec.Decode (see handlers_jobs.go), which
// already applies defaults and validation identically to the CLI's `movexa
// run`/`plan`. Kept here only as documentation of the wire shape: it's
// exactly movexatypes.JobSpec's own YAML/JSON tags.

// CreateJobResponse is POST /jobs's response body: {"id": "..."}, per the
// blueprint — full job detail is available via a follow-up GET /jobs/{id}.
type CreateJobResponse struct {
	ID uuid.UUID `json:"id"`
}

// --- Runs --------------------------------------------------------------

// RunDTO is the JSON-facing shape of a db.Run. Decision is passed through as
// raw JSON (it's already transport.Decision marshaled to JSON by
// Store.SetRunPlanned's caller) rather than decoded into a typed struct, so
// this package doesn't need to import pkg/transport for one field — the
// same rationale store.go documents for why Store itself stores it
// pre-marshaled.
type RunDTO struct {
	ID           uuid.UUID       `json:"id"`
	JobID        uuid.UUID       `json:"job_id"`
	Status       string          `json:"status"`
	Transport    *string         `json:"transport,omitempty"`
	Decision     json.RawMessage `json:"decision,omitempty"`
	TotalBytes   int64           `json:"total_bytes"`
	BytesDone    int64           `json:"bytes_done"`
	ItemsTotal   int32           `json:"items_total"`
	ItemsDone    int32           `json:"items_done"`
	Error        *string         `json:"error,omitempty"`
	WorkerID     *string         `json:"worker_id,omitempty"`
	LeaseExpires time.Time       `json:"lease_expires,omitempty"`
	StartedAt    time.Time       `json:"started_at,omitempty"`
	FinishedAt   time.Time       `json:"finished_at,omitempty"`

	// Encrypted reports that this run has a persisted key envelope, i.e. that
	// total_bytes/bytes_done are ciphertext units and the destination is not
	// readable without the job's KEK. It is deliberately a bare bool: the
	// envelope itself is key material and must never be serialized, and knowing
	// which unit a run's byte counts are in is the only thing a client needs.
	Encrypted bool `json:"encrypted,omitempty"`
}

// runDTOFrom converts a db.Run. A zero time.Time on LeaseExpires/StartedAt/
// FinishedAt means "not set yet" (encoding/json's omitempty does not
// suppress a zero time.Time — it's a struct, not one of the basic-type
// zero values omitempty recognizes — so callers should check IsZero()
// rather than relying on the field being absent from the JSON).
func runDTOFrom(r db.Run) RunDTO {
	var decision json.RawMessage
	if len(r.Decision) > 0 {
		decision = json.RawMessage(r.Decision)
	}
	return RunDTO{
		ID:           r.ID,
		JobID:        r.JobID,
		Status:       r.Status,
		Transport:    r.Transport,
		Decision:     decision,
		TotalBytes:   r.TotalBytes,
		BytesDone:    r.BytesDone,
		ItemsTotal:   r.ItemsTotal,
		ItemsDone:    r.ItemsDone,
		Error:        r.Error,
		WorkerID:     r.WorkerID,
		LeaseExpires: store.FromTimestamptz(r.LeaseExpires),
		StartedAt:    store.FromTimestamptz(r.StartedAt),
		FinishedAt:   store.FromTimestamptz(r.FinishedAt),
		// The envelope's presence, not its contents: see RunDTO.Encrypted.
		Encrypted: len(r.KeyEnvelope) > 0,
	}
}

// CreateRunRequest is POST /jobs/{id}/runs's body. Both fields are optional.
// Detach is accepted for naming parity with `movexa run --detach` but has no
// effect: the API can never block an HTTP response on a full transfer, so
// runs launched through this endpoint are always asynchronous regardless of
// this field's value (see handlers_runs.go's handleCreateRun).
type CreateRunRequest struct {
	Detach      bool `json:"detach,omitempty"`
	Parallelism int  `json:"parallelism,omitempty"`
}

// CreateRunResponse is POST /jobs/{id}/runs's response body: {"run_id": "..."}.
type CreateRunResponse struct {
	RunID uuid.UUID `json:"run_id"`
}

// AsyncRunResponse is the 202 Accepted body for POST /runs/{id}/resume and
// POST /runs/{id}/repair — both dispatch background work and return
// immediately, so Status here describes what was DISPATCHED ("resuming" /
// "repairing"), not the run's eventual outcome (poll GET /runs/{id} for
// that).
type AsyncRunResponse struct {
	RunID  uuid.UUID `json:"run_id"`
	Status string    `json:"status"`
}

// RepairRequest is POST /runs/{id}/repair's body. Empty/omitted fields fall
// back to the same defaults `movexa verify --repair` uses (L1, blake3).
type RepairRequest struct {
	Level string `json:"level,omitempty"`
	Algo  string `json:"algo,omitempty"`
}

// PlanCountsView is movexatypes.PlanCounts with explicit snake_case JSON
// tags — movexatypes.PlanCounts has none (it's shared with the CLI's own
// `--output json`, which is fine PascalCase-keyed for that use), so this
// package adds its own thin, tagged view rather than changing a pkg/ type
// other callers already depend on.
type PlanCountsView struct {
	Create int64 `json:"create"`
	Update int64 `json:"update"`
	Delete int64 `json:"delete"`
	Skip   int64 `json:"skip"`
}

func planCountsViewFrom(c movexatypes.PlanCounts) PlanCountsView {
	return PlanCountsView{Create: c.Create, Update: c.Update, Delete: c.Delete, Skip: c.Skip}
}

// PlanItemView is movexatypes.PlanItem with explicit snake_case JSON tags —
// same rationale as PlanCountsView. Used only for the synchronous plan
// preview response (POST /jobs/{id}/plan); the paginated, store-backed
// listing (GET /runs/{id}/plan) uses PlanItemRowDTO below instead, since
// that one comes from db.PlanItem, a different (persisted) shape.
type PlanItemView struct {
	Key    string            `json:"key"`
	Op     string            `json:"op"`
	Reason string            `json:"reason"`
	Bytes  int64             `json:"bytes"`
	Src    connector.Object  `json:"src"`
	Dst    *connector.Object `json:"dst,omitempty"`
}

func planItemViewFrom(it movexatypes.PlanItem) PlanItemView {
	return PlanItemView{Key: it.Key, Op: string(it.Op), Reason: it.Reason, Bytes: it.Bytes, Src: it.Src, Dst: it.Dst}
}

func planItemViewsFrom(items []movexatypes.PlanItem) []PlanItemView {
	out := make([]PlanItemView, len(items))
	for i, it := range items {
		out[i] = planItemViewFrom(it)
	}
	return out
}

// PlanResponse is POST /jobs/{id}/plan's response body: the materialized,
// persisted (dry-run — no bytes moved yet) plan for a freshly created run.
//
// Encrypted/Cipher/WireBytes are repeated here rather than left implicit,
// because this response is what a client renders before authorizing a transfer:
// "total_bytes" alone would hide that the destination will hold ciphertext.
// total_bytes stays the plaintext sum (the caller's own file sizes); wire_bytes
// is what the destination grows by. The two differ only when encrypted.
type PlanResponse struct {
	RunID      uuid.UUID      `json:"run_id"`
	Transport  string         `json:"transport"`
	Reason     string         `json:"reason"`
	Counts     PlanCountsView `json:"counts"`
	TotalBytes int64          `json:"total_bytes"`
	Items      []PlanItemView `json:"items"`

	Encrypted bool   `json:"encrypted,omitempty"`
	Cipher    string `json:"cipher,omitempty"`
	// Always populated (never omitempty) so a client can compute progress from
	// wire_bytes unconditionally: unencrypted, it equals total_bytes.
	WireBytes int64 `json:"wire_bytes"`
}

// PlanItemRowDTO is the JSON-facing shape of a db.PlanItem (GET
// /runs/{id}/plan's paginated listing) — SrcMeta/DstMeta are decoded back
// into connector.Object when present; a row whose stored meta fails to
// decode (should never happen — it's always written by
// json.Marshal(connector.Object)) just leaves that field nil rather than
// failing the whole page.
type PlanItemRowDTO struct {
	ID        uuid.UUID         `json:"id"`
	RunID     uuid.UUID         `json:"run_id"`
	SrcKey    string            `json:"src_key"`
	DstKey    string            `json:"dst_key"`
	Op        string            `json:"op"`
	Reason    string            `json:"reason"`
	Size      int64             `json:"size"`
	SrcObject *connector.Object `json:"src_object,omitempty"`
	DstObject *connector.Object `json:"dst_object,omitempty"`
}

func planItemRowDTOFrom(it db.PlanItem) PlanItemRowDTO {
	dto := PlanItemRowDTO{
		ID: it.ID, RunID: it.RunID, SrcKey: it.SrcKey, DstKey: it.DstKey,
		Op: it.Op, Reason: it.Reason, Size: it.Size,
	}
	if len(it.SrcMeta) > 0 {
		var obj connector.Object
		if err := json.Unmarshal(it.SrcMeta, &obj); err == nil {
			dto.SrcObject = &obj
		}
	}
	if len(it.DstMeta) > 0 {
		var obj connector.Object
		if err := json.Unmarshal(it.DstMeta, &obj); err == nil {
			dto.DstObject = &obj
		}
	}
	return dto
}

// TransferItemDTO is the JSON-facing shape of a db.TransferItem.
// Expected/ActualDigest are hex-encoded (matching the convention
// internal/engine/verify.go already uses for the same bytes:
// fmt.Sprintf("%x", ...)) rather than the base64 encoding/json would
// otherwise produce for a raw []byte field.
type TransferItemDTO struct {
	ID             uuid.UUID `json:"id"`
	RunID          uuid.UUID `json:"run_id"`
	SrcKey         string    `json:"src_key"`
	DstKey         string    `json:"dst_key"`
	Size           int64     `json:"size"`
	Mode           string    `json:"mode"`
	Status         string    `json:"status"`
	BytesDone      int64     `json:"bytes_done"`
	ChunkSize      int64     `json:"chunk_size,omitempty"`
	Algo           string    `json:"algo"`
	ExpectedDigest string    `json:"expected_digest,omitempty"`
	ActualDigest   string    `json:"actual_digest,omitempty"`
	DstTemp        *string   `json:"dst_temp,omitempty"`
	Attempts       int32     `json:"attempts"`
	UpdatedAt      time.Time `json:"updated_at"`
}

func transferItemDTOFrom(it db.TransferItem) TransferItemDTO {
	dto := TransferItemDTO{
		ID: it.ID, RunID: it.RunID, SrcKey: it.SrcKey, DstKey: it.DstKey,
		Size: it.Size, Mode: it.Mode, Status: it.Status, BytesDone: it.BytesDone,
		ChunkSize: it.ChunkSize, Algo: it.Algo, DstTemp: it.DstTemp,
		Attempts: it.Attempts, UpdatedAt: it.UpdatedAt,
	}
	if len(it.ExpectedDigest) > 0 {
		dto.ExpectedDigest = hex.EncodeToString(it.ExpectedDigest)
	}
	if len(it.ActualDigest) > 0 {
		dto.ActualDigest = hex.EncodeToString(it.ActualDigest)
	}
	return dto
}

// VerificationDTO is the JSON-facing shape of a db.Verification — already
// close to JSON-friendly (Expected/Actual/Detail are *string, BadChunks is
// []int32, CheckedAt is time.Time), so this is mostly a rename (Ok -> OK)
// plus never exposing the db.* type directly, per this package's ownership
// boundary.
type VerificationDTO struct {
	ID        uuid.UUID `json:"id"`
	ItemID    uuid.UUID `json:"item_id"`
	Level     string    `json:"level"`
	OK        bool      `json:"ok"`
	Method    string    `json:"method"`
	BadChunks []int32   `json:"bad_chunks,omitempty"`
	Expected  *string   `json:"expected,omitempty"`
	Actual    *string   `json:"actual,omitempty"`
	Detail    *string   `json:"detail,omitempty"`
	CheckedAt time.Time `json:"checked_at"`
}

func verificationDTOFrom(v db.Verification) VerificationDTO {
	return VerificationDTO{
		ID: v.ID, ItemID: v.ItemID, Level: v.Level, OK: v.Ok, Method: v.Method,
		BadChunks: v.BadChunks, Expected: v.Expected, Actual: v.Actual, Detail: v.Detail,
		CheckedAt: v.CheckedAt,
	}
}

// --- Catalog: connectors / transports ------------------------------------

// ConnectorCapsDTO mirrors connector.Caps but renders Location as a string
// ("local"|"lan"|"wan"|"cloud") instead of a bare Locality int — this is a
// REST contract meant for external/UI consumers (unlike `movexa connectors
// --json`, an internal CLI convenience that already JSON-encodes
// connector.Caps as-is), so the small extra translation is worth it here.
type ConnectorCapsDTO struct {
	RandomRead    bool               `json:"random_read"`
	RandomWrite   bool               `json:"random_write"`
	ServerCopy    bool               `json:"server_copy"`
	Multipart     bool               `json:"multipart"`
	NativeHash    connector.HashAlgo `json:"native_hash,omitempty"`
	PreservePerms bool               `json:"preserve_perms"`
	Snapshot      bool               `json:"snapshot"`
	Location      string             `json:"location"`
	MaxParallel   int                `json:"max_parallel,omitempty"`
}

func localityString(l connector.Locality) string {
	switch l {
	case connector.LocalityLocal:
		return "local"
	case connector.LocalityLAN:
		return "lan"
	case connector.LocalityWAN:
		return "wan"
	case connector.LocalityCloud:
		return "cloud"
	default:
		return "unknown"
	}
}

func connectorCapsDTOFrom(c connector.Caps) ConnectorCapsDTO {
	return ConnectorCapsDTO{
		RandomRead: c.RandomRead, RandomWrite: c.RandomWrite, ServerCopy: c.ServerCopy,
		Multipart: c.Multipart, NativeHash: c.NativeHash, PreservePerms: c.PreservePerms,
		Snapshot: c.Snapshot, Location: localityString(c.Location), MaxParallel: c.MaxParallel,
	}
}

// ConnectorDTO is one row of GET /connectors / GET /connectors/{scheme}.
type ConnectorDTO struct {
	Scheme       string           `json:"scheme"`
	Capabilities ConnectorCapsDTO `json:"capabilities"`
}

// TransportDTO is one row of GET /transports. A struct (not a bare string)
// so future transport-level metadata is additive, not a breaking change.
type TransportDTO struct {
	Name string `json:"name"`
}

// --- Endpoints listing ----------------------------------------------------

// EndpointObjectDTO mirrors connector.Object for GET /endpoints/ls, with
// Kind rendered as a string via connector.ObjectKind's own String() method
// instead of a bare int — this endpoint's stated purpose (docs: "a future
// web UI's file picker") makes a human/UI-readable Kind clearly worth the
// small translation.
type EndpointObjectDTO struct {
	Key     string            `json:"key"`
	Kind    string            `json:"kind"`
	Size    int64             `json:"size"`
	ModTime time.Time         `json:"mod_time"`
	Mode    uint32            `json:"mode,omitempty"`
	UID     int               `json:"uid,omitempty"`
	GID     int               `json:"gid,omitempty"`
	ETag    string            `json:"etag,omitempty"`
	Meta    map[string]string `json:"meta,omitempty"`
}

func endpointObjectDTOFrom(o connector.Object) EndpointObjectDTO {
	return EndpointObjectDTO{
		Key: o.Key, Kind: o.Kind.String(), Size: o.Size, ModTime: o.ModTime,
		Mode: o.Mode, UID: o.UID, GID: o.GID, ETag: o.ETag, Meta: o.Meta,
	}
}

// EndpointsLsResponse is GET /endpoints/ls's response body. Truncated is set
// when Limit was hit before Discover finished iterating — see
// handlers_endpoints.go's maxEndpointsLsEntries cap.
type EndpointsLsResponse struct {
	URI       string              `json:"uri"`
	Objects   []EndpointObjectDTO `json:"objects"`
	Count     int                 `json:"count"`
	Truncated bool                `json:"truncated"`
	Limit     int                 `json:"limit"`
}

// --- Pagination --------------------------------------------------------

// PagedResponse wraps a page of T for the two paginated listings the
// blueprint calls out (GET /runs/{id}/plan, GET /runs/{id}/items). Store's
// List* methods don't take LIMIT/OFFSET themselves (see store.go) — Phase 1
// fetches the full (already reasonably bounded — see docs/DEFERRED.md on
// Phase 1's in-memory-scale assumptions) row set per run and paginates it
// in Go; a real SQL-level OFFSET/LIMIT would be the natural next step if a
// run's item count ever outgrows this.
type PagedResponse[T any] struct {
	Items  []T `json:"items"`
	Total  int `json:"total"`
	Limit  int `json:"limit"`
	Offset int `json:"offset"`
}

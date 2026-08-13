// Package store is the Postgres-backed job queue AND resume state — the
// same rows back both (see docs/ENGINE.md). Store wraps a pgx connection
// pool and the sqlc-generated internal/store/db.Queries with an ergonomic,
// domain-typed API; internal/engine is the only package that should import
// this — see docs/ARCHITECTURE.md's ownership rules.
package store

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/deziss/movexa/internal/store/db"
	"github.com/deziss/movexa/pkg/movexatypes"
)

// DefaultLeaseSeconds is how long a claimed run's lease is valid before it's
// considered orphaned and reclaimable by another worker. The owning worker
// is expected to renew well before this elapses (every ~10s — a 3x safety
// margin) — see internal/worker. Overridable per-Store via
// MOVEXA_LEASE_SECONDS (e.g. the e2e kill-9 test sets it to 1 so it doesn't
// have to wait out a production-sized lease before resuming) — this only
// changes the DURATION of the fencing window, never the fencing check
// itself; see docs/adr/0002-dest-as-source-of-truth-resume.md.
const DefaultLeaseSeconds = 30

// Store is the single entrypoint internal/engine, internal/worker, and
// internal/api use to read/write job/run/transfer state.
type Store struct {
	pool         *pgxpool.Pool
	q            *db.Queries
	leaseSeconds float64
}

// Open connects to Postgres and verifies the connection with a ping. It does
// not run migrations — see Taskfile.yml's migrate:up / the CI pipeline,
// which run golang-migrate against internal/store/migrations before the app
// starts.
func Open(ctx context.Context, dbURL string) (*Store, error) {
	pool, err := pgxpool.New(ctx, dbURL)
	if err != nil {
		return nil, fmt.Errorf("store: connect: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("store: ping: %w", err)
	}
	leaseSeconds := float64(DefaultLeaseSeconds)
	if v := os.Getenv("MOVEXA_LEASE_SECONDS"); v != "" {
		if f, err := strconv.ParseFloat(v, 64); err == nil && f > 0 {
			leaseSeconds = f
		}
	}
	return &Store{pool: pool, q: db.New(), leaseSeconds: leaseSeconds}, nil
}

// Close releases the connection pool. Safe to call once, on shutdown.
func (s *Store) Close() {
	s.pool.Close()
}

// Pool exposes the underlying pool for callers that need a raw transaction
// (e.g. a caller composing multiple Store calls atomically). Prefer the
// typed methods below when a single call suffices.
func (s *Store) Pool() *pgxpool.Pool { return s.pool }

func nullString(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

// StrOrEmpty reads a nullable text column (Transport, Error, DstTemp, ...)
// as a plain string, treating NULL as "". Exported for internal/engine,
// internal/api, and internal/cli — they read these back out of db.Run /
// db.TransferItem constantly (status output, API DTOs) and shouldn't each
// reimplement this.
func StrOrEmpty(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

// ToTimestamptz converts a time.Time for a nullable timestamptz column,
// treating the zero time as NULL.
func ToTimestamptz(t time.Time) pgtype.Timestamptz {
	if t.IsZero() {
		return pgtype.Timestamptz{Valid: false}
	}
	return pgtype.Timestamptz{Time: t, Valid: true}
}

// FromTimestamptz reads a nullable timestamptz column (LeaseExpires,
// StartedAt, FinishedAt, FlushedAt, ...) as a plain time.Time, treating NULL
// as the zero time.
func FromTimestamptz(t pgtype.Timestamptz) time.Time {
	if !t.Valid {
		return time.Time{}
	}
	return t.Time
}

// --- Jobs ----------------------------------------------------------------

// CreateJob stores a job definition. spec is marshaled to JSONB and also
// kept structured elsewhere in the pipeline (internal/spec) — this is the
// durable copy the API/CLI read back with `movexa jobs get`.
func (s *Store) CreateJob(ctx context.Context, name string, spec movexatypes.JobSpec, schedule string, createdBy string) (db.Job, error) {
	raw, err := json.Marshal(spec)
	if err != nil {
		return db.Job{}, fmt.Errorf("store: marshal job spec: %w", err)
	}
	return s.q.CreateJob(ctx, s.pool, db.CreateJobParams{
		Name:      name,
		Spec:      raw,
		Schedule:  nullString(schedule),
		CreatedBy: nullString(createdBy),
	})
}

func (s *Store) GetJob(ctx context.Context, id uuid.UUID) (db.Job, error) {
	return s.q.GetJob(ctx, s.pool, id)
}

func (s *Store) ListJobs(ctx context.Context) ([]db.Job, error) {
	return s.q.ListJobs(ctx, s.pool)
}

func (s *Store) DeleteJob(ctx context.Context, id uuid.UUID) (bool, error) {
	n, err := s.q.DeleteJob(ctx, s.pool, id)
	return n > 0, err
}

func (s *Store) UpdateJob(ctx context.Context, id uuid.UUID, name string, spec movexatypes.JobSpec, schedule string) (db.Job, error) {
	raw, err := json.Marshal(spec)
	if err != nil {
		return db.Job{}, fmt.Errorf("store: marshal job spec: %w", err)
	}
	return s.q.UpdateJob(ctx, s.pool, db.UpdateJobParams{
		ID:       id,
		Name:     name,
		Spec:     raw,
		Schedule: nullString(schedule),
	})
}

// DecodeJobSpec unmarshals a stored Job's spec back into a movexatypes.JobSpec.
func DecodeJobSpec(j db.Job) (movexatypes.JobSpec, error) {
	var spec movexatypes.JobSpec
	if err := json.Unmarshal(j.Spec, &spec); err != nil {
		return movexatypes.JobSpec{}, fmt.Errorf("store: unmarshal job spec: %w", err)
	}
	if spec.Source.URI != "" && !strings.Contains(spec.Source.URI, "://") && (strings.HasPrefix(spec.Source.URI, "/") || strings.HasPrefix(spec.Source.URI, "./") || strings.HasPrefix(spec.Source.URI, "~")) {
		spec.Source.URI = "file://" + spec.Source.URI
	}
	if strings.HasPrefix(spec.Source.URI, "file://") && !strings.HasPrefix(spec.Source.URI, "file:///") {
		spec.Source.URI = strings.Replace(spec.Source.URI, "file://", "file:///", 1)
	}
	if spec.Dest.URI != "" && !strings.Contains(spec.Dest.URI, "://") && (strings.HasPrefix(spec.Dest.URI, "/") || strings.HasPrefix(spec.Dest.URI, "./") || strings.HasPrefix(spec.Dest.URI, "~")) {
		spec.Dest.URI = "file://" + spec.Dest.URI
	}
	if strings.HasPrefix(spec.Dest.URI, "file://") && !strings.HasPrefix(spec.Dest.URI, "file:///") {
		spec.Dest.URI = strings.Replace(spec.Dest.URI, "file://", "file:///", 1)
	}
	return spec, nil
}

// --- Runs ------------------------------------------------------------------

func (s *Store) CreateRun(ctx context.Context, jobID uuid.UUID) (db.Run, error) {
	return s.q.CreateRun(ctx, s.pool, jobID)
}

func (s *Store) GetRun(ctx context.Context, id uuid.UUID) (db.Run, error) {
	return s.q.GetRun(ctx, s.pool, id)
}

// GetLastRun returns the most recent run across all jobs (backs `--last`).
func (s *Store) GetLastRun(ctx context.Context) (db.Run, error) {
	return s.q.GetLastRun(ctx, s.pool)
}

func (s *Store) GetLastRunForJob(ctx context.Context, jobID uuid.UUID) (db.Run, error) {
	return s.q.GetLastRunForJob(ctx, s.pool, jobID)
}

// ListRuns lists runs, optionally filtered by job and/or status. Pass a nil
// jobID or empty status to leave that filter open.
func (s *Store) ListRuns(ctx context.Context, jobID *uuid.UUID, status string, limit int32) ([]db.Run, error) {
	var pgJobID pgtype.UUID
	if jobID != nil {
		pgJobID = pgtype.UUID{Bytes: *jobID, Valid: true}
	}
	if limit <= 0 {
		limit = 50
	}
	return s.q.ListRuns(ctx, s.pool, db.ListRunsParams{
		JobID:    pgJobID,
		Status:   nullString(status),
		RowLimit: limit,
	})
}

// SetRunPlanned records the outcome of Plan: the chosen transport, why (the
// transport.Decision, pre-marshaled to JSON by the caller so this package
// doesn't need to depend on pkg/transport for one field), and the totals
// `movexa plan` reports.
func (s *Store) SetRunPlanned(ctx context.Context, runID uuid.UUID, transport string, decisionJSON []byte, totalBytes int64, itemsTotal int32) (db.Run, error) {
	return s.q.SetRunPlanned(ctx, s.pool, db.SetRunPlannedParams{
		ID:         runID,
		Transport:  nullString(transport),
		Decision:   decisionJSON,
		TotalBytes: totalBytes,
		ItemsTotal: itemsTotal,
	})
}

// ClaimRun claims the next available run (planned, or running with an
// expired lease) for workerID. Returns (db.Run{}, pgx.ErrNoRows) when
// nothing is claimable — callers should treat that as "nothing to do right
// now", not an error worth logging loudly.
func (s *Store) ClaimRun(ctx context.Context, workerID string) (db.Run, error) {
	return s.q.ClaimRun(ctx, s.pool, db.ClaimRunParams{
		WorkerID:     nullString(workerID),
		LeaseSeconds: s.leaseSeconds,
	})
}

// ClaimRunByID claims a specific run (explicit `movexa resume <run-id>`).
// Returns pgx.ErrNoRows if it's not claimable (already running under a live
// lease held by someone else, or not in a claimable status).
func (s *Store) ClaimRunByID(ctx context.Context, runID uuid.UUID, workerID string) (db.Run, error) {
	return s.q.ClaimRunByID(ctx, s.pool, db.ClaimRunByIDParams{
		ID:           runID,
		WorkerID:     nullString(workerID),
		LeaseSeconds: s.leaseSeconds,
	})
}

// RenewLease extends a held lease. Returns false if this worker no longer
// owns it (already reclaimed by someone else, or the run finished) — the
// fencing check that keeps a zombie worker from corrupting state; the
// caller MUST stop touching this run's transfer state when it gets false.
func (s *Store) RenewLease(ctx context.Context, runID uuid.UUID, workerID string) (bool, error) {
	n, err := s.q.RenewLease(ctx, s.pool, db.RenewLeaseParams{
		ID:           runID,
		WorkerID:     nullString(workerID),
		LeaseSeconds: s.leaseSeconds,
	})
	return n > 0, err
}

func (s *Store) UpdateRunProgress(ctx context.Context, runID uuid.UUID, bytesDone int64, itemsDone int32) error {
	return s.q.UpdateRunProgress(ctx, s.pool, db.UpdateRunProgressParams{
		ID: runID, BytesDone: bytesDone, ItemsDone: itemsDone,
	})
}

func (s *Store) SetRunVerifying(ctx context.Context, runID uuid.UUID) error {
	return s.q.SetRunVerifying(ctx, s.pool, runID)
}

// SetRunStatus transitions a run to a terminal or intermediate status.
// finished_at is stamped automatically by the query when status is one of
// the terminal states (done/failed/cancelled/rolledback).
func (s *Store) SetRunStatus(ctx context.Context, runID uuid.UUID, status movexatypes.RunStatus, errMsg string) error {
	return s.q.SetRunStatus(ctx, s.pool, db.SetRunStatusParams{
		ID: runID, Status: string(status), Error: nullString(errMsg),
	})
}

// --- Plan items --------------------------------------------------------

// InsertPlanItem is the single-row path for small trees.
func (s *Store) InsertPlanItem(ctx context.Context, runID uuid.UUID, item movexatypes.PlanItem) (db.PlanItem, error) {
	srcMeta, err := json.Marshal(item.Src)
	if err != nil {
		return db.PlanItem{}, fmt.Errorf("store: marshal src meta: %w", err)
	}
	var dstMeta []byte
	if item.Dst != nil {
		if dstMeta, err = json.Marshal(item.Dst); err != nil {
			return db.PlanItem{}, fmt.Errorf("store: marshal dst meta: %w", err)
		}
	}
	// Phase 1 connectors preserve the same relative key on both sides;
	// src_key/dst_key exist as separate columns for the rename/mapping
	// support a future phase may add. See pkg/movexatypes.PlanItem's single
	// Key field.
	return s.q.InsertPlanItem(ctx, s.pool, db.InsertPlanItemParams{
		RunID:   runID,
		SrcKey:  item.Key,
		DstKey:  item.Key,
		Op:      string(item.Op),
		Reason:  item.Reason,
		Size:    item.Bytes,
		SrcMeta: srcMeta,
		DstMeta: dstMeta,
	})
}

// BulkInsertPlanItems loads a batch via the Postgres COPY protocol — the
// huge-tree path from docs/ENGINE.md's Discover section (~5k rows/batch is
// the caller's concern; this just loads whatever slice it's given in one
// round trip). Columns not listed (id) take their DEFAULT, per COPY's
// documented behavior for omitted columns.
func (s *Store) BulkInsertPlanItems(ctx context.Context, runID uuid.UUID, items []movexatypes.PlanItem) (int64, error) {
	rows := make([][]any, len(items))
	for i, item := range items {
		srcMeta, err := json.Marshal(item.Src)
		if err != nil {
			return 0, fmt.Errorf("store: marshal src meta [%d]: %w", i, err)
		}
		var dstMeta []byte
		if item.Dst != nil {
			if dstMeta, err = json.Marshal(item.Dst); err != nil {
				return 0, fmt.Errorf("store: marshal dst meta [%d]: %w", i, err)
			}
		}
		rows[i] = []any{runID, item.Key, item.Key, string(item.Op), item.Reason, item.Bytes, srcMeta, dstMeta}
	}
	return s.pool.CopyFrom(ctx,
		pgx.Identifier{"plan_items"},
		[]string{"run_id", "src_key", "dst_key", "op", "reason", "size", "src_meta", "dst_meta"},
		pgx.CopyFromRows(rows),
	)
}

func (s *Store) ListPlanItems(ctx context.Context, runID uuid.UUID) ([]db.PlanItem, error) {
	return s.q.ListPlanItems(ctx, s.pool, runID)
}

func (s *Store) ListPlanItemsByOp(ctx context.Context, runID uuid.UUID, op movexatypes.Op) ([]db.PlanItem, error) {
	return s.q.ListPlanItemsByOp(ctx, s.pool, db.ListPlanItemsByOpParams{RunID: runID, Op: string(op)})
}

// PlanCounts summarizes a run's plan_items by op, matching movexatypes.PlanCounts.
func (s *Store) PlanCounts(ctx context.Context, runID uuid.UUID) (movexatypes.PlanCounts, int64, error) {
	rows, err := s.q.CountPlanItemsByOp(ctx, s.pool, runID)
	if err != nil {
		return movexatypes.PlanCounts{}, 0, err
	}
	var counts movexatypes.PlanCounts
	var totalBytes int64
	for _, r := range rows {
		totalBytes += r.TotalBytes
		switch movexatypes.Op(r.Op) {
		case movexatypes.OpCreate:
			counts.Create = r.N
		case movexatypes.OpUpdate:
			counts.Update = r.N
		case movexatypes.OpDelete:
			counts.Delete = r.N
		case movexatypes.OpSkip:
			counts.Skip = r.N
		}
	}
	return counts, totalBytes, nil
}

func (s *Store) DeletePlanItems(ctx context.Context, runID uuid.UUID) (int64, error) {
	return s.q.DeletePlanItems(ctx, s.pool, runID)
}

// --- Transfer items ------------------------------------------------------

// TransferItemSeed is what's needed to create a transfer_items row — derived
// from a PlanItem plus the engine's chunk-sizing decision, not a 1:1 mapping
// of any single existing type.
type TransferItemSeed struct {
	SrcKey    string
	DstKey    string
	Size      int64
	Mode      movexatypes.ItemMode
	ChunkSize int64
	Algo      string // defaults to "blake3" if empty.
}

func (s *Store) InsertTransferItem(ctx context.Context, runID uuid.UUID, seed TransferItemSeed) (db.TransferItem, error) {
	algo := seed.Algo
	if algo == "" {
		algo = "blake3"
	}
	return s.q.InsertTransferItem(ctx, s.pool, db.InsertTransferItemParams{
		RunID:     runID,
		SrcKey:    seed.SrcKey,
		DstKey:    seed.DstKey,
		Size:      seed.Size,
		Mode:      string(seed.Mode),
		ChunkSize: seed.ChunkSize,
		Algo:      algo,
	})
}

// BulkInsertTransferItems is the COPY-based counterpart for huge trees, same
// rationale as BulkInsertPlanItems.
func (s *Store) BulkInsertTransferItems(ctx context.Context, runID uuid.UUID, seeds []TransferItemSeed) (int64, error) {
	rows := make([][]any, len(seeds))
	for i, sd := range seeds {
		algo := sd.Algo
		if algo == "" {
			algo = "blake3"
		}
		rows[i] = []any{runID, sd.SrcKey, sd.DstKey, sd.Size, string(sd.Mode), "pending", sd.ChunkSize, algo}
	}
	return s.pool.CopyFrom(ctx,
		pgx.Identifier{"transfer_items"},
		[]string{"run_id", "src_key", "dst_key", "size", "mode", "status", "chunk_size", "algo"},
		pgx.CopyFromRows(rows),
	)
}

func (s *Store) GetTransferItem(ctx context.Context, id uuid.UUID) (db.TransferItem, error) {
	return s.q.GetTransferItem(ctx, s.pool, id)
}

func (s *Store) ListTransferItems(ctx context.Context, runID uuid.UUID) ([]db.TransferItem, error) {
	return s.q.ListTransferItems(ctx, s.pool, runID)
}

// ClaimTransferItem is the item dispatcher's SKIP LOCKED claim. Returns
// (db.TransferItem{}, pgx.ErrNoRows) when nothing pending remains.
func (s *Store) ClaimTransferItem(ctx context.Context, runID uuid.UUID) (db.TransferItem, error) {
	return s.q.ClaimTransferItem(ctx, s.pool, runID)
}

// ListItemsForResume returns every item this run left active/verifying —
// the STARTING POINT for resume reconciliation, not the final word; the
// caller must still check the real destination for each one before trusting
// anything here. See docs/adr/0002-dest-as-source-of-truth-resume.md.
func (s *Store) ListItemsForResume(ctx context.Context, runID uuid.UUID) ([]db.TransferItem, error) {
	return s.q.ListItemsForResume(ctx, s.pool, runID)
}

func (s *Store) SetTransferItemDstTemp(ctx context.Context, itemID uuid.UUID, dstTemp string) error {
	return s.q.SetTransferItemDstTemp(ctx, s.pool, db.SetTransferItemDstTempParams{ID: itemID, DstTemp: nullString(dstTemp)})
}

func (s *Store) UpdateTransferItemProgress(ctx context.Context, itemID uuid.UUID, bytesDone int64) error {
	return s.q.UpdateTransferItemProgress(ctx, s.pool, db.UpdateTransferItemProgressParams{ID: itemID, BytesDone: bytesDone})
}

func (s *Store) SetTransferItemVerifying(ctx context.Context, itemID uuid.UUID) error {
	return s.q.SetTransferItemVerifying(ctx, s.pool, itemID)
}

func (s *Store) CompleteTransferItem(ctx context.Context, itemID uuid.UUID, actualDigest []byte) error {
	return s.q.CompleteTransferItem(ctx, s.pool, db.CompleteTransferItemParams{ID: itemID, ActualDigest: actualDigest})
}

func (s *Store) FailTransferItem(ctx context.Context, itemID uuid.UUID) error {
	return s.q.FailTransferItem(ctx, s.pool, itemID)
}

func (s *Store) ResetTransferItemToPending(ctx context.Context, itemID uuid.UUID) error {
	return s.q.ResetTransferItemToPending(ctx, s.pool, itemID)
}

// TransferItemCounts summarizes a run's transfer_items by status.
func (s *Store) TransferItemCounts(ctx context.Context, runID uuid.UUID) (map[movexatypes.ItemStatus]int64, error) {
	rows, err := s.q.CountTransferItemsByStatus(ctx, s.pool, runID)
	if err != nil {
		return nil, err
	}
	out := make(map[movexatypes.ItemStatus]int64, len(rows))
	for _, r := range rows {
		out[movexatypes.ItemStatus(r.Status)] = r.N
	}
	return out, nil
}

// --- Chunk state -----------------------------------------------------------

// ChunkSeed is one planned chunk, used by InitChunkStates.
type ChunkSeed struct {
	PartNum int32
	Offset  int64
	Length  int64
}

// InitChunkStates pre-registers every planned chunk as 'pending' right after
// chunk sizing decides the part layout, so GetChunkStatesForItem always has
// a complete picture even for parts no worker has touched yet.
func (s *Store) InitChunkStates(ctx context.Context, itemID uuid.UUID, chunks []ChunkSeed) error {
	partNums := make([]int32, len(chunks))
	offsets := make([]int64, len(chunks))
	lengths := make([]int64, len(chunks))
	for i, c := range chunks {
		partNums[i], offsets[i], lengths[i] = c.PartNum, c.Offset, c.Length
	}
	return s.q.InitChunkStates(ctx, s.pool, db.InitChunkStatesParams{
		ItemID: itemID, PartNums: partNums, Offsets: offsets, Lengths: lengths,
	})
}

// ChunkUpdate is one durably-committed (or in-flight) chunk, as reported by
// a transport through the engine's CheckpointSink implementation.
type ChunkUpdate struct {
	ItemID  uuid.UUID
	PartNum int32
	Offset  int64
	Length  int64
	Status  movexatypes.ChunkStatus
	Digest  []byte
	ETag    string
}

// UpsertChunkStates flushes a batch of checkpoint updates in one round trip
// — see docs/ENGINE.md: at most every ~200ms or 64 parts, spanning however
// many transfer_items are concurrently in flight. Passing an empty slice is
// a safe no-op (callers on a timer don't need to special-case "nothing to
// flush this tick").
func (s *Store) UpsertChunkStates(ctx context.Context, updates []ChunkUpdate) error {
	if len(updates) == 0 {
		return nil
	}
	itemIDs := make([]uuid.UUID, len(updates))
	partNums := make([]int32, len(updates))
	offsets := make([]int64, len(updates))
	lengths := make([]int64, len(updates))
	statuses := make([]string, len(updates))
	digests := make([][]byte, len(updates))
	etags := make([]string, len(updates))
	for i, u := range updates {
		itemIDs[i] = u.ItemID
		partNums[i] = u.PartNum
		offsets[i] = u.Offset
		lengths[i] = u.Length
		statuses[i] = string(u.Status)
		digests[i] = u.Digest
		etags[i] = u.ETag
	}
	return s.q.UpsertChunkStates(ctx, s.pool, db.UpsertChunkStatesParams{
		ItemIds: itemIDs, PartNums: partNums, Offsets: offsets, Lengths: lengths,
		Statuses: statuses, Digests: digests, Etags: etags,
	})
}

func (s *Store) GetChunkStatesForItem(ctx context.Context, itemID uuid.UUID) ([]db.ChunkState, error) {
	return s.q.GetChunkStatesForItem(ctx, s.pool, itemID)
}

// CountDoneChunks reports (done, total) — the Transfer stage's signal that
// it's safe to issue the atomic commit for an item.
func (s *Store) CountDoneChunks(ctx context.Context, itemID uuid.UUID) (done, total int64, err error) {
	row, err := s.q.CountDoneChunks(ctx, s.pool, itemID)
	if err != nil {
		return 0, 0, err
	}
	return row.Done, row.Total, nil
}

// ResetChunkStatesToPending re-enqueues specific parts — used by both resume
// (whatever the destination doesn't actually have) and verify --repair
// (whatever a bad Merkle leaf identified).
func (s *Store) ResetChunkStatesToPending(ctx context.Context, itemID uuid.UUID, partNums []int32) error {
	return s.q.ResetChunkStatesToPending(ctx, s.pool, db.ResetChunkStatesToPendingParams{ItemID: itemID, PartNums: partNums})
}

func (s *Store) DeleteChunkStatesForItem(ctx context.Context, itemID uuid.UUID) (int64, error) {
	return s.q.DeleteChunkStatesForItem(ctx, s.pool, itemID)
}

// --- Verifications -----------------------------------------------------

func (s *Store) InsertVerification(ctx context.Context, v movexatypes.VerifyResult) (db.Verification, error) {
	badChunks := make([]int32, len(v.BadChunks))
	for i, n := range v.BadChunks {
		badChunks[i] = int32(n)
	}
	return s.q.InsertVerification(ctx, s.pool, db.InsertVerificationParams{
		ItemID:    v.ItemID,
		Level:     string(v.Level),
		Ok:        v.OK,
		Method:    v.Method,
		BadChunks: badChunks,
		Expected:  nullString(v.Expected),
		Actual:    nullString(v.Actual),
		Detail:    nullString(v.Detail),
	})
}

func (s *Store) ListVerificationsForRun(ctx context.Context, runID uuid.UUID) ([]db.Verification, error) {
	return s.q.ListVerificationsForRun(ctx, s.pool, runID)
}

func (s *Store) ListVerificationsForItem(ctx context.Context, itemID uuid.UUID) ([]db.Verification, error) {
	return s.q.ListVerificationsForItem(ctx, s.pool, itemID)
}

// --- Connector config --------------------------------------------------

func (s *Store) CreateConnectorConfig(ctx context.Context, name, scheme string, config []byte, secretRef string) (db.ConnectorConfig, error) {
	return s.q.CreateConnectorConfig(ctx, s.pool, db.CreateConnectorConfigParams{
		Name: name, Scheme: scheme, Config: config, SecretRef: nullString(secretRef),
	})
}

func (s *Store) GetConnectorConfigByName(ctx context.Context, name string) (db.ConnectorConfig, error) {
	return s.q.GetConnectorConfigByName(ctx, s.pool, name)
}

func (s *Store) ListConnectorConfigs(ctx context.Context) ([]db.ConnectorConfig, error) {
	return s.q.ListConnectorConfigs(ctx, s.pool)
}

func (s *Store) DeleteConnectorConfig(ctx context.Context, name string) (bool, error) {
	n, err := s.q.DeleteConnectorConfig(ctx, s.pool, name)
	return n > 0, err
}

// SetConnectorConfigOAuthToken replaces the named config's whole oauth_token
// blob — see the query's own doc comment for why this is a full replace,
// never a merge. This is the persistence half of connectors/rclonefs's
// configmap.Mapper.Set bridge: an OAuth backend's token refresh calls
// Set("token", newTokenJSON), and the connector-specific Mapper built for
// an oauth-backed connector_config wraps this method as its extra
// configmap.Setter.
func (s *Store) SetConnectorConfigOAuthToken(ctx context.Context, name string, oauthToken []byte) (db.ConnectorConfig, error) {
	return s.q.SetConnectorConfigOAuthToken(ctx, s.pool, db.SetConnectorConfigOAuthTokenParams{
		Name: name, OauthToken: oauthToken,
	})
}

// --- Audit log -----------------------------------------------------------

// InsertAuditLog journals one mutating operation. See AGENTS.md: every
// destructive/mutating API or CLI operation writes one of these.
func (s *Store) InsertAuditLog(ctx context.Context, actor, action, target string, meta []byte) error {
	return s.q.InsertAuditLog(ctx, s.pool, db.InsertAuditLogParams{
		Actor: actor, Action: action, Target: nullString(target), Meta: meta,
	})
}

func (s *Store) ListAuditLog(ctx context.Context, target string, limit int32) ([]db.AuditLog, error) {
	if limit <= 0 {
		limit = 100
	}
	return s.q.ListAuditLog(ctx, s.pool, db.ListAuditLogParams{Target: nullString(target), RowLimit: limit})
}

// --- Blocks (dedup index) -------------------------------------------------
//
// Phase 1 local-destination-only content-addressed dedup index — see
// docs/DEFERRED.md's "Cross-host content-addressed dedup" row and
// internal/dedup's package doc comment. A blocks row means "this
// destination already holds these bytes," nothing more; there is no
// cross-host or cross-tenant matching in Phase 1.

// GetBlock looks up a previously-seen block by its content hash. Returns
// (db.Block{}, pgx.ErrNoRows) if this destination has never recorded this
// exact block before — the caller's cue to actually write the bytes rather
// than skip them.
func (s *Store) GetBlock(ctx context.Context, hash []byte) (db.Block, error) {
	return s.q.GetBlock(ctx, s.pool, hash)
}

// UpsertBlock registers one reference to hash: a first sighting creates the
// row with refcount=1 and dst_ref as given; every later sighting of the
// same hash increments refcount and leaves the ORIGINAL dst_ref in place
// (the bytes it already points to on this destination are still what this
// hash means — a later caller with the same hash has nothing new to write).
func (s *Store) UpsertBlock(ctx context.Context, hash []byte, length int64, dstRef string) (db.Block, error) {
	return s.q.UpsertBlock(ctx, s.pool, db.UpsertBlockParams{
		Hash: hash, LengthB: length, DstRef: dstRef,
	})
}

// DeleteBlock removes a block's index entry outright (e.g. a future
// `movexa gc`). Phase 1 has no path that decrements refcount, so there's no
// "refcount reached zero" trigger yet — this is a direct, full removal, not
// a decrement. As with DeleteJob/DeleteConnectorConfig above, journaling
// this as an audit_log entry is the CALLER's responsibility (Store's CRUD
// wrappers don't know the acting user) — see AGENTS.md's destructive-
// operation rule.
func (s *Store) DeleteBlock(ctx context.Context, hash []byte) (bool, error) {
	n, err := s.q.DeleteBlock(ctx, s.pool, hash)
	return n > 0, err
}

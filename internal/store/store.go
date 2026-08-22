// Package store is the Postgres-backed job queue AND resume state — the
// same rows back both (see docs/ENGINE.md). Store wraps a pgx connection
// pool and the sqlc-generated internal/store/db.Queries with an ergonomic,
// domain-typed API; internal/engine is the only package that should import
// this — see docs/ARCHITECTURE.md's ownership rules.
//
// # Tenant isolation
//
// Every method below that touches jobs, runs, plan_items, transfer_items,
// chunk_state, verifications, connector_config or audit_log takes a Scope
// (see scope.go) as its first argument after ctx, and passes it into the
// matching query's tenant guard. There are exactly three exceptions, each
// documented at its own definition and in the SQL:
//
//   - ClaimRun — the shared work-queue claim. Takes no caller-supplied
//     identifier at all; one pool of workers drains every tenant's runs.
//   - GetBlock / UpsertBlock / DeleteBlock — the dedup index, which
//     docs/DEFERRED.md records as not wired into the transfer path at all.
//   - The Tenants section — the tenant registry itself is what a Scope is
//     resolved *from*, so it cannot be scoped by one.
//
// Only three tables carry tenant_id (jobs, connector_config, audit_log); for
// everything below a job the tenant is derived by joining through
// jobs.tenant_id at query time. See migrations/000003_tenants.up.sql for why
// that is a join and not a denormalized column.
//
// A scoped lookup for a row that exists in ANOTHER tenant returns exactly the
// same pgx.ErrNoRows a nonexistent id returns. That is deliberate: a
// distinguishable "wrong tenant" answer would itself be a leak, telling the
// caller that some id they guessed belongs to somebody else.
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

// DefaultTenantName is the name of the tenant created and backfilled to by
// migration 000003. It is what MOVEXA_DEFAULT_TENANT_NAME defaults to
// (internal/api) and what `movexa --tenant` falls back to (internal/cli), so
// an existing single-tenant deployment keeps working across the migration
// with no configuration change.
const DefaultTenantName = "default"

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
//
// A caller that writes its own SQL through this pool is OUTSIDE every tenant
// guard in internal/store/queries and is responsible for its own scoping —
// there is no query here to inherit one from. Nothing in this repo does that
// today; internal/api uses it only for Pool().Ping() in /readyz.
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

// --- Tenants ---------------------------------------------------------------
//
// The tenant registry. These methods are NOT Scope-taking, and cannot be: a
// Scope is resolved *from* this table (an OIDC claim / LDAP attribute / CLI
// --tenant flag names a tenant, and GetTenantByName turns that name into the
// id every other method's Scope carries).
//
// Creating and listing tenants is therefore an installation-level operation,
// exposed only through `movexa tenants create/list` — a trusted local
// operator tool run against the database directly (see internal/cli). It is
// deliberately NOT on the REST API: a tenant-scoped caller must never be able
// to create a tenant (that is how you mint yourself a second identity), and
// the one API credential that could be trusted with it (the static
// MOVEXA_API_TOKEN) already has shell-level access to the deployment.

// CreateTenant registers a new tenant. Returns a unique-violation error if
// the name is taken — deliberately not swallowed, since a silent "already
// exists, here it is" would let two operators believe they each provisioned
// a fresh, empty tenant.
func (s *Store) CreateTenant(ctx context.Context, name string) (db.Tenant, error) {
	name = strings.TrimSpace(name)
	if name == "" {
		return db.Tenant{}, fmt.Errorf("store: tenant name must not be empty")
	}
	return s.q.CreateTenant(ctx, s.pool, name)
}

// GetTenantByName resolves a tenant name to its row. Returns pgx.ErrNoRows
// for an unknown name; every caller MUST treat that as "reject this request",
// never as "no tenant / cross-tenant" — see internal/auth's tenant resolution
// and internal/api's Auth.
func (s *Store) GetTenantByName(ctx context.Context, name string) (db.Tenant, error) {
	return s.q.GetTenantByName(ctx, s.pool, strings.TrimSpace(name))
}

// GetTenantByID resolves a tenant id to its row.
func (s *Store) GetTenantByID(ctx context.Context, id uuid.UUID) (db.Tenant, error) {
	return s.q.GetTenantByID(ctx, s.pool, id)
}

// ListTenants returns every tenant, name-ordered.
func (s *Store) ListTenants(ctx context.Context) ([]db.Tenant, error) {
	return s.q.ListTenants(ctx, s.pool)
}

// ResolveTenantID resolves a tenant name to its id — the narrow shape
// internal/auth's TenantResolver needs, so that package can turn an OIDC
// claim or LDAP attribute into a tenant id without importing
// internal/store/db.
func (s *Store) ResolveTenantID(ctx context.Context, name string) (uuid.UUID, error) {
	t, err := s.GetTenantByName(ctx, name)
	if err != nil {
		return uuid.Nil, err
	}
	return t.ID, nil
}

// --- Jobs ----------------------------------------------------------------

// CreateJob stores a job definition in tenantID. spec is marshaled to JSONB
// and also kept structured elsewhere in the pipeline (internal/spec) — this
// is the durable copy the API/CLI read back with `movexa jobs get`.
//
// Takes a Scope rather than a bare tenant id for call-site consistency with
// every other method, but requires a CONCRETE tenant: there is no such thing
// as a cross-tenant job, so a super-admin must say which tenant the job
// belongs to.
func (s *Store) CreateJob(ctx context.Context, sc Scope, name string, spec movexatypes.JobSpec, schedule string, createdBy string) (db.Job, error) {
	tenantID, err := sc.requireTenant("CreateJob")
	if err != nil {
		return db.Job{}, err
	}
	raw, err := json.Marshal(spec)
	if err != nil {
		return db.Job{}, fmt.Errorf("store: marshal job spec: %w", err)
	}
	return s.q.CreateJob(ctx, s.pool, db.CreateJobParams{
		TenantID:  tenantID,
		Name:      name,
		Spec:      raw,
		Schedule:  nullString(schedule),
		CreatedBy: nullString(createdBy),
	})
}

// GetJob reads one job. Tenant scoping: direct jobs.tenant_id column. A job
// in another tenant returns pgx.ErrNoRows, identical to a nonexistent id.
func (s *Store) GetJob(ctx context.Context, sc Scope, id uuid.UUID) (db.Job, error) {
	if err := sc.check(); err != nil {
		return db.Job{}, err
	}
	return s.q.GetJob(ctx, s.pool, db.GetJobParams{ID: id, TenantID: sc.arg()})
}

// ListJobs lists the scope's jobs, newest first. Tenant scoping: direct
// jobs.tenant_id column.
func (s *Store) ListJobs(ctx context.Context, sc Scope) ([]db.Job, error) {
	if err := sc.check(); err != nil {
		return nil, err
	}
	return s.q.ListJobs(ctx, s.pool, sc.arg())
}

// DeleteJob deletes one job (cascading to its runs and everything below).
// Tenant scoping: direct jobs.tenant_id column; returns false — not an error
// — for a job in another tenant, exactly as for a nonexistent one.
func (s *Store) DeleteJob(ctx context.Context, sc Scope, id uuid.UUID) (bool, error) {
	if err := sc.check(); err != nil {
		return false, err
	}
	n, err := s.q.DeleteJob(ctx, s.pool, db.DeleteJobParams{ID: id, TenantID: sc.arg()})
	return n > 0, err
}

// UpdateJob rewrites a job's name/spec/schedule. Tenant scoping: direct
// jobs.tenant_id column. tenant_id itself is not settable — a job never moves
// between tenants (see jobs.sql).
func (s *Store) UpdateJob(ctx context.Context, sc Scope, id uuid.UUID, name string, spec movexatypes.JobSpec, schedule string) (db.Job, error) {
	if err := sc.check(); err != nil {
		return db.Job{}, err
	}
	raw, err := json.Marshal(spec)
	if err != nil {
		return db.Job{}, fmt.Errorf("store: marshal job spec: %w", err)
	}
	return s.q.UpdateJob(ctx, s.pool, db.UpdateJobParams{
		ID:       id,
		TenantID: sc.arg(),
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
//
// runs has no tenant_id column: every method here scopes by joining
// runs.job_id -> jobs.tenant_id. See migrations/000003_tenants.up.sql.

// CreateRun opens a new run for jobID. Tenant scoping: join through
// jobs.tenant_id — the INSERT is an INSERT ... SELECT ... WHERE, so a run for
// another tenant's job is never created (pgx.ErrNoRows), not created and then
// regretted.
func (s *Store) CreateRun(ctx context.Context, sc Scope, jobID uuid.UUID) (db.Run, error) {
	if err := sc.check(); err != nil {
		return db.Run{}, err
	}
	return s.q.CreateRun(ctx, s.pool, db.CreateRunParams{JobID: jobID, TenantID: sc.arg()})
}

// GetRun reads one run. Tenant scoping: join through jobs.tenant_id.
func (s *Store) GetRun(ctx context.Context, sc Scope, id uuid.UUID) (db.Run, error) {
	if err := sc.check(); err != nil {
		return db.Run{}, err
	}
	return s.q.GetRun(ctx, s.pool, db.GetRunParams{ID: id, TenantID: sc.arg()})
}

// GetLastRun returns the most recent run in the scope, across all of that
// scope's jobs (backs `--last`). Tenant scoping: join through jobs.tenant_id
// — without it, `movexa resume --last` would pick up whichever tenant's run
// happened to be newest.
func (s *Store) GetLastRun(ctx context.Context, sc Scope) (db.Run, error) {
	if err := sc.check(); err != nil {
		return db.Run{}, err
	}
	return s.q.GetLastRun(ctx, s.pool, sc.arg())
}

// GetLastRunForJob returns a job's most recent run. Tenant scoping: join
// through jobs.tenant_id.
func (s *Store) GetLastRunForJob(ctx context.Context, sc Scope, jobID uuid.UUID) (db.Run, error) {
	if err := sc.check(); err != nil {
		return db.Run{}, err
	}
	return s.q.GetLastRunForJob(ctx, s.pool, db.GetLastRunForJobParams{JobID: jobID, TenantID: sc.arg()})
}

// ListRuns lists runs, optionally filtered by job and/or status. Pass a nil
// jobID or empty status to leave that filter open. Tenant scoping: join
// through jobs.tenant_id — jobID is caller-supplied over HTTP, so this guard
// is what stops it being used to enumerate another tenant's runs.
func (s *Store) ListRuns(ctx context.Context, sc Scope, jobID *uuid.UUID, status string, limit int32) ([]db.Run, error) {
	if err := sc.check(); err != nil {
		return nil, err
	}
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
		TenantID: sc.arg(),
		RowLimit: limit,
	})
}

// SetRunPlanned records the outcome of Plan: the chosen transport, why (the
// transport.Decision, pre-marshaled to JSON by the caller so this package
// doesn't need to depend on pkg/transport for one field), and the totals
// `movexa plan` reports. Tenant scoping: join through jobs.tenant_id.
func (s *Store) SetRunPlanned(ctx context.Context, sc Scope, runID uuid.UUID, transport string, decisionJSON []byte, totalBytes int64, itemsTotal int32) (db.Run, error) {
	if err := sc.check(); err != nil {
		return db.Run{}, err
	}
	return s.q.SetRunPlanned(ctx, s.pool, db.SetRunPlannedParams{
		ID:         runID,
		TenantID:   sc.arg(),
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
//
// DELIBERATELY NOT TENANT-SCOPED — one of exactly three unscoped surfaces in
// this package (see the package doc comment). This is the shared work queue:
// one pool of workers drains every tenant's runs, exactly as one pool drained
// every job before tenants existed. It accepts no caller-supplied identifier,
// so there is nothing here for a caller to point at another tenant; a worker
// that wants a SPECIFIC run uses ClaimRunByID, which is scoped. Per-tenant
// worker pools / fair-share scheduling is a real feature and a separate one.
func (s *Store) ClaimRun(ctx context.Context, workerID string) (db.Run, error) {
	return s.q.ClaimRun(ctx, s.pool, db.ClaimRunParams{
		WorkerID:     nullString(workerID),
		LeaseSeconds: s.leaseSeconds,
	})
}

// ClaimRunByID claims a specific run (explicit `movexa resume <run-id>`).
// Returns pgx.ErrNoRows if it's not claimable (already running under a live
// lease held by someone else, not in a claimable status, or in another
// tenant). Tenant scoping: join through jobs.tenant_id. All three failures
// look identical to the caller on purpose — a distinguishable "wrong tenant"
// would confirm that a guessed run id exists somewhere.
func (s *Store) ClaimRunByID(ctx context.Context, sc Scope, runID uuid.UUID, workerID string) (db.Run, error) {
	if err := sc.check(); err != nil {
		return db.Run{}, err
	}
	return s.q.ClaimRunByID(ctx, s.pool, db.ClaimRunByIDParams{
		ID:           runID,
		TenantID:     sc.arg(),
		WorkerID:     nullString(workerID),
		LeaseSeconds: s.leaseSeconds,
	})
}

// RenewLease extends a held lease. Returns false if this worker no longer
// owns it (already reclaimed by someone else, or the run finished) — the
// fencing check that keeps a zombie worker from corrupting state; the
// caller MUST stop touching this run's transfer state when it gets false.
// Tenant scoping: join through jobs.tenant_id, additive to the fencing check
// rather than a replacement for it.
func (s *Store) RenewLease(ctx context.Context, sc Scope, runID uuid.UUID, workerID string) (bool, error) {
	if err := sc.check(); err != nil {
		return false, err
	}
	n, err := s.q.RenewLease(ctx, s.pool, db.RenewLeaseParams{
		ID:           runID,
		TenantID:     sc.arg(),
		WorkerID:     nullString(workerID),
		LeaseSeconds: s.leaseSeconds,
	})
	return n > 0, err
}

// UpdateRunProgress writes a run's byte/item counters. Tenant scoping: join
// through jobs.tenant_id.
func (s *Store) UpdateRunProgress(ctx context.Context, sc Scope, runID uuid.UUID, bytesDone int64, itemsDone int32) error {
	if err := sc.check(); err != nil {
		return err
	}
	return s.q.UpdateRunProgress(ctx, s.pool, db.UpdateRunProgressParams{
		ID: runID, TenantID: sc.arg(), BytesDone: bytesDone, ItemsDone: itemsDone,
	})
}

// SetRunVerifying transitions a run into the verifying status. Tenant
// scoping: join through jobs.tenant_id.
func (s *Store) SetRunVerifying(ctx context.Context, sc Scope, runID uuid.UUID) error {
	if err := sc.check(); err != nil {
		return err
	}
	return s.q.SetRunVerifying(ctx, s.pool, db.SetRunVerifyingParams{ID: runID, TenantID: sc.arg()})
}

// SetRunStatus transitions a run to a terminal or intermediate status.
// finished_at is stamped automatically by the query when status is one of
// the terminal states (done/failed/cancelled/rolledback). Tenant scoping:
// join through jobs.tenant_id.
func (s *Store) SetRunStatus(ctx context.Context, sc Scope, runID uuid.UUID, status movexatypes.RunStatus, errMsg string) error {
	if err := sc.check(); err != nil {
		return err
	}
	return s.q.SetRunStatus(ctx, s.pool, db.SetRunStatusParams{
		ID: runID, TenantID: sc.arg(), Status: string(status), Error: nullString(errMsg),
	})
}

// --- Plan items --------------------------------------------------------
//
// plan_items has no tenant_id column: every method here scopes by joining
// plan_items.run_id -> runs.job_id -> jobs.tenant_id.

// InsertPlanItem is the single-row path for small trees. Tenant scoping: join
// through jobs.tenant_id (INSERT ... SELECT ... WHERE, so a wrong-tenant
// run_id inserts nothing and returns pgx.ErrNoRows).
func (s *Store) InsertPlanItem(ctx context.Context, sc Scope, runID uuid.UUID, item movexatypes.PlanItem) (db.PlanItem, error) {
	if err := sc.check(); err != nil {
		return db.PlanItem{}, err
	}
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
		RunID:    runID,
		TenantID: sc.arg(),
		SrcKey:   item.Key,
		DstKey:   item.Key,
		Op:       string(item.Op),
		Reason:   item.Reason,
		Size:     item.Bytes,
		SrcMeta:  srcMeta,
		DstMeta:  dstMeta,
	})
}

// BulkInsertPlanItems loads a batch via the Postgres COPY protocol — the
// huge-tree path from docs/ENGINE.md's Discover section (~5k rows/batch is
// the caller's concern; this just loads whatever slice it's given in one
// round trip). Columns not listed (id) take their DEFAULT, per COPY's
// documented behavior for omitted columns.
//
// Tenant scoping: join through jobs.tenant_id, enforced by a preflight
// GetRun(sc, runID) rather than a WHERE clause — the COPY protocol has no
// WHERE to attach one to. The preflight is not a TOCTOU race: jobs.tenant_id
// is immutable (UpdateJob cannot rewrite it and there is no move-tenant
// path), so a run that belongs to this scope now belonged to it before and
// will after.
func (s *Store) BulkInsertPlanItems(ctx context.Context, sc Scope, runID uuid.UUID, items []movexatypes.PlanItem) (int64, error) {
	if err := s.assertRunInScope(ctx, sc, runID); err != nil {
		return 0, err
	}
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

// assertRunInScope is the preflight the two COPY-based bulk loaders use in
// place of a WHERE clause. It returns pgx.ErrNoRows — the same not-found the
// scoped queries return — for a run that does not exist OR belongs to another
// tenant, so the two are indistinguishable here too.
func (s *Store) assertRunInScope(ctx context.Context, sc Scope, runID uuid.UUID) error {
	if err := sc.check(); err != nil {
		return err
	}
	if _, err := s.q.GetRun(ctx, s.pool, db.GetRunParams{ID: runID, TenantID: sc.arg()}); err != nil {
		return err
	}
	return nil
}

// ListPlanItems lists a run's plan items. Tenant scoping: join through
// jobs.tenant_id.
func (s *Store) ListPlanItems(ctx context.Context, sc Scope, runID uuid.UUID) ([]db.PlanItem, error) {
	if err := sc.check(); err != nil {
		return nil, err
	}
	return s.q.ListPlanItems(ctx, s.pool, db.ListPlanItemsParams{RunID: runID, TenantID: sc.arg()})
}

// ListPlanItemsByOp lists a run's plan items with one op. Tenant scoping:
// join through jobs.tenant_id.
func (s *Store) ListPlanItemsByOp(ctx context.Context, sc Scope, runID uuid.UUID, op movexatypes.Op) ([]db.PlanItem, error) {
	if err := sc.check(); err != nil {
		return nil, err
	}
	return s.q.ListPlanItemsByOp(ctx, s.pool, db.ListPlanItemsByOpParams{RunID: runID, TenantID: sc.arg(), Op: string(op)})
}

// PlanCounts summarizes a run's plan_items by op, matching
// movexatypes.PlanCounts. Tenant scoping: join through jobs.tenant_id.
func (s *Store) PlanCounts(ctx context.Context, sc Scope, runID uuid.UUID) (movexatypes.PlanCounts, int64, error) {
	if err := sc.check(); err != nil {
		return movexatypes.PlanCounts{}, 0, err
	}
	rows, err := s.q.CountPlanItemsByOp(ctx, s.pool, db.CountPlanItemsByOpParams{RunID: runID, TenantID: sc.arg()})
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

// DeletePlanItems removes a run's plan items. Tenant scoping: join through
// jobs.tenant_id.
func (s *Store) DeletePlanItems(ctx context.Context, sc Scope, runID uuid.UUID) (int64, error) {
	if err := sc.check(); err != nil {
		return 0, err
	}
	return s.q.DeletePlanItems(ctx, s.pool, db.DeletePlanItemsParams{RunID: runID, TenantID: sc.arg()})
}

// --- Transfer items ------------------------------------------------------
//
// transfer_items has no tenant_id column. Run-keyed methods scope by joining
// run_id -> runs.job_id -> jobs.tenant_id; item-keyed methods walk
// transfer_items.id -> run_id -> runs.job_id -> jobs.tenant_id.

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

// InsertTransferItem creates one transfer item. Tenant scoping: join through
// jobs.tenant_id (INSERT ... SELECT ... WHERE).
func (s *Store) InsertTransferItem(ctx context.Context, sc Scope, runID uuid.UUID, seed TransferItemSeed) (db.TransferItem, error) {
	if err := sc.check(); err != nil {
		return db.TransferItem{}, err
	}
	algo := seed.Algo
	if algo == "" {
		algo = "blake3"
	}
	return s.q.InsertTransferItem(ctx, s.pool, db.InsertTransferItemParams{
		RunID:     runID,
		TenantID:  sc.arg(),
		SrcKey:    seed.SrcKey,
		DstKey:    seed.DstKey,
		Size:      seed.Size,
		Mode:      string(seed.Mode),
		ChunkSize: seed.ChunkSize,
		Algo:      algo,
	})
}

// BulkInsertTransferItems is the COPY-based counterpart for huge trees, same
// rationale as BulkInsertPlanItems — including the same preflight-instead-of-
// WHERE tenant check, for the same reason (COPY takes no WHERE clause).
func (s *Store) BulkInsertTransferItems(ctx context.Context, sc Scope, runID uuid.UUID, seeds []TransferItemSeed) (int64, error) {
	if err := s.assertRunInScope(ctx, sc, runID); err != nil {
		return 0, err
	}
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

// GetTransferItem reads one item. Tenant scoping: join through
// jobs.tenant_id, item -> run -> job.
func (s *Store) GetTransferItem(ctx context.Context, sc Scope, id uuid.UUID) (db.TransferItem, error) {
	if err := sc.check(); err != nil {
		return db.TransferItem{}, err
	}
	return s.q.GetTransferItem(ctx, s.pool, db.GetTransferItemParams{ID: id, TenantID: sc.arg()})
}

// ListTransferItems lists a run's items. Tenant scoping: join through
// jobs.tenant_id.
func (s *Store) ListTransferItems(ctx context.Context, sc Scope, runID uuid.UUID) ([]db.TransferItem, error) {
	if err := sc.check(); err != nil {
		return nil, err
	}
	return s.q.ListTransferItems(ctx, s.pool, db.ListTransferItemsParams{RunID: runID, TenantID: sc.arg()})
}

// ClaimTransferItem is the item dispatcher's SKIP LOCKED claim. Returns
// (db.TransferItem{}, pgx.ErrNoRows) when nothing pending remains. Tenant
// scoping: join through jobs.tenant_id, applied inside the row selector so a
// wrong-tenant run_id claims (and locks) nothing.
func (s *Store) ClaimTransferItem(ctx context.Context, sc Scope, runID uuid.UUID) (db.TransferItem, error) {
	if err := sc.check(); err != nil {
		return db.TransferItem{}, err
	}
	return s.q.ClaimTransferItem(ctx, s.pool, db.ClaimTransferItemParams{RunID: runID, TenantID: sc.arg()})
}

// ListItemsForResume returns every item this run left active/verifying —
// the STARTING POINT for resume reconciliation, not the final word; the
// caller must still check the real destination for each one before trusting
// anything here. See docs/adr/0002-dest-as-source-of-truth-resume.md.
// Tenant scoping: join through jobs.tenant_id.
func (s *Store) ListItemsForResume(ctx context.Context, sc Scope, runID uuid.UUID) ([]db.TransferItem, error) {
	if err := sc.check(); err != nil {
		return nil, err
	}
	return s.q.ListItemsForResume(ctx, s.pool, db.ListItemsForResumeParams{RunID: runID, TenantID: sc.arg()})
}

// SetTransferItemDstTemp records an item's resume handle. Tenant scoping:
// join through jobs.tenant_id, item -> run -> job.
func (s *Store) SetTransferItemDstTemp(ctx context.Context, sc Scope, itemID uuid.UUID, dstTemp string) error {
	if err := sc.check(); err != nil {
		return err
	}
	return s.q.SetTransferItemDstTemp(ctx, s.pool, db.SetTransferItemDstTempParams{
		ID: itemID, TenantID: sc.arg(), DstTemp: nullString(dstTemp),
	})
}

// UpdateTransferItemProgress writes an item's byte counter. Tenant scoping:
// join through jobs.tenant_id, item -> run -> job.
func (s *Store) UpdateTransferItemProgress(ctx context.Context, sc Scope, itemID uuid.UUID, bytesDone int64) error {
	if err := sc.check(); err != nil {
		return err
	}
	return s.q.UpdateTransferItemProgress(ctx, s.pool, db.UpdateTransferItemProgressParams{
		ID: itemID, TenantID: sc.arg(), BytesDone: bytesDone,
	})
}

// SetTransferItemVerifying moves an item into verifying. Tenant scoping:
// join through jobs.tenant_id, item -> run -> job.
func (s *Store) SetTransferItemVerifying(ctx context.Context, sc Scope, itemID uuid.UUID) error {
	if err := sc.check(); err != nil {
		return err
	}
	return s.q.SetTransferItemVerifying(ctx, s.pool, db.SetTransferItemVerifyingParams{ID: itemID, TenantID: sc.arg()})
}

// CompleteTransferItem marks an item done with its computed digest. Tenant
// scoping: join through jobs.tenant_id, item -> run -> job.
func (s *Store) CompleteTransferItem(ctx context.Context, sc Scope, itemID uuid.UUID, actualDigest []byte) error {
	if err := sc.check(); err != nil {
		return err
	}
	return s.q.CompleteTransferItem(ctx, s.pool, db.CompleteTransferItemParams{
		ID: itemID, TenantID: sc.arg(), ActualDigest: actualDigest,
	})
}

// FailTransferItem marks an item failed and bumps its attempt count. Tenant
// scoping: join through jobs.tenant_id, item -> run -> job.
func (s *Store) FailTransferItem(ctx context.Context, sc Scope, itemID uuid.UUID) error {
	if err := sc.check(); err != nil {
		return err
	}
	return s.q.FailTransferItem(ctx, s.pool, db.FailTransferItemParams{ID: itemID, TenantID: sc.arg()})
}

// ResetTransferItemToPending re-enqueues an item. Tenant scoping: join
// through jobs.tenant_id, item -> run -> job.
func (s *Store) ResetTransferItemToPending(ctx context.Context, sc Scope, itemID uuid.UUID) error {
	if err := sc.check(); err != nil {
		return err
	}
	return s.q.ResetTransferItemToPending(ctx, s.pool, db.ResetTransferItemToPendingParams{ID: itemID, TenantID: sc.arg()})
}

// TransferItemCounts summarizes a run's transfer_items by status. Tenant
// scoping: join through jobs.tenant_id.
func (s *Store) TransferItemCounts(ctx context.Context, sc Scope, runID uuid.UUID) (map[movexatypes.ItemStatus]int64, error) {
	if err := sc.check(); err != nil {
		return nil, err
	}
	rows, err := s.q.CountTransferItemsByStatus(ctx, s.pool, db.CountTransferItemsByStatusParams{RunID: runID, TenantID: sc.arg()})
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
//
// chunk_state has no tenant_id column: every method here scopes by walking
// chunk_state.item_id -> transfer_items.run_id -> runs.job_id ->
// jobs.tenant_id. These are per-item and per-checkpoint-batch statements, not
// per-byte ones (docs/ENGINE.md: at most every ~200ms or 64 parts), so three
// nested-loop primary-key lookups per statement is not a cost worth trading
// isolation for.

// ChunkSeed is one planned chunk, used by InitChunkStates.
type ChunkSeed struct {
	PartNum int32
	Offset  int64
	Length  int64
}

// InitChunkStates pre-registers every planned chunk as 'pending' right after
// chunk sizing decides the part layout, so GetChunkStatesForItem always has
// a complete picture even for parts no worker has touched yet. Tenant
// scoping: join through jobs.tenant_id, item -> run -> job.
func (s *Store) InitChunkStates(ctx context.Context, sc Scope, itemID uuid.UUID, chunks []ChunkSeed) error {
	if err := sc.check(); err != nil {
		return err
	}
	partNums := make([]int32, len(chunks))
	offsets := make([]int64, len(chunks))
	lengths := make([]int64, len(chunks))
	for i, c := range chunks {
		partNums[i], offsets[i], lengths[i] = c.PartNum, c.Offset, c.Length
	}
	return s.q.InitChunkStates(ctx, s.pool, db.InitChunkStatesParams{
		ItemID: itemID, TenantID: sc.arg(), PartNums: partNums, Offsets: offsets, Lengths: lengths,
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
//
// Tenant scoping: join through jobs.tenant_id, applied PER ROW (the batch may
// span several items), so a batch mixing in a wrong-tenant item id writes the
// legitimate rows and silently drops the alien one rather than failing the
// whole flush.
func (s *Store) UpsertChunkStates(ctx context.Context, sc Scope, updates []ChunkUpdate) error {
	if err := sc.check(); err != nil {
		return err
	}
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
		Statuses: statuses, Digests: digests, Etags: etags, TenantID: sc.arg(),
	})
}

// GetChunkStatesForItem reads an item's chunk rows. Tenant scoping: join
// through jobs.tenant_id, item -> run -> job.
func (s *Store) GetChunkStatesForItem(ctx context.Context, sc Scope, itemID uuid.UUID) ([]db.ChunkState, error) {
	if err := sc.check(); err != nil {
		return nil, err
	}
	return s.q.GetChunkStatesForItem(ctx, s.pool, db.GetChunkStatesForItemParams{ItemID: itemID, TenantID: sc.arg()})
}

// CountDoneChunks reports (done, total) — the Transfer stage's signal that
// it's safe to issue the atomic commit for an item. Tenant scoping: join
// through jobs.tenant_id, item -> run -> job.
func (s *Store) CountDoneChunks(ctx context.Context, sc Scope, itemID uuid.UUID) (done, total int64, err error) {
	if err := sc.check(); err != nil {
		return 0, 0, err
	}
	row, err := s.q.CountDoneChunks(ctx, s.pool, db.CountDoneChunksParams{ItemID: itemID, TenantID: sc.arg()})
	if err != nil {
		return 0, 0, err
	}
	return row.Done, row.Total, nil
}

// ResetChunkStatesToPending re-enqueues specific parts — used by both resume
// (whatever the destination doesn't actually have) and verify --repair
// (whatever a bad Merkle leaf identified). Tenant scoping: join through
// jobs.tenant_id, item -> run -> job.
func (s *Store) ResetChunkStatesToPending(ctx context.Context, sc Scope, itemID uuid.UUID, partNums []int32) error {
	if err := sc.check(); err != nil {
		return err
	}
	return s.q.ResetChunkStatesToPending(ctx, s.pool, db.ResetChunkStatesToPendingParams{
		ItemID: itemID, TenantID: sc.arg(), PartNums: partNums,
	})
}

// DeleteChunkStatesForItem removes an item's chunk rows. Tenant scoping:
// join through jobs.tenant_id, item -> run -> job.
func (s *Store) DeleteChunkStatesForItem(ctx context.Context, sc Scope, itemID uuid.UUID) (int64, error) {
	if err := sc.check(); err != nil {
		return 0, err
	}
	return s.q.DeleteChunkStatesForItem(ctx, s.pool, db.DeleteChunkStatesForItemParams{ItemID: itemID, TenantID: sc.arg()})
}

// --- Verifications -----------------------------------------------------
//
// verifications has no tenant_id column: scoped by walking
// verifications.item_id -> transfer_items.run_id -> runs.job_id ->
// jobs.tenant_id.

// InsertVerification journals one verification result. Tenant scoping: join
// through jobs.tenant_id, item -> run -> job (INSERT ... SELECT ... WHERE).
func (s *Store) InsertVerification(ctx context.Context, sc Scope, v movexatypes.VerifyResult) (db.Verification, error) {
	if err := sc.check(); err != nil {
		return db.Verification{}, err
	}
	badChunks := make([]int32, len(v.BadChunks))
	for i, n := range v.BadChunks {
		badChunks[i] = int32(n)
	}
	return s.q.InsertVerification(ctx, s.pool, db.InsertVerificationParams{
		ItemID:    v.ItemID,
		TenantID:  sc.arg(),
		Level:     string(v.Level),
		Ok:        v.OK,
		Method:    v.Method,
		BadChunks: badChunks,
		Expected:  nullString(v.Expected),
		Actual:    nullString(v.Actual),
		Detail:    nullString(v.Detail),
	})
}

// ListVerificationsForRun lists a run's verification results. Tenant
// scoping: join through jobs.tenant_id.
func (s *Store) ListVerificationsForRun(ctx context.Context, sc Scope, runID uuid.UUID) ([]db.Verification, error) {
	if err := sc.check(); err != nil {
		return nil, err
	}
	return s.q.ListVerificationsForRun(ctx, s.pool, db.ListVerificationsForRunParams{RunID: runID, TenantID: sc.arg()})
}

// ListVerificationsForItem lists one item's verification results. Tenant
// scoping: join through jobs.tenant_id, item -> run -> job.
func (s *Store) ListVerificationsForItem(ctx context.Context, sc Scope, itemID uuid.UUID) ([]db.Verification, error) {
	if err := sc.check(); err != nil {
		return nil, err
	}
	return s.q.ListVerificationsForItem(ctx, s.pool, db.ListVerificationsForItemParams{ItemID: itemID, TenantID: sc.arg()})
}

// --- Connector config --------------------------------------------------
//
// connector_config carries tenant_id directly. Names are unique per
// (tenant_id, name), NOT globally — see migrations/000003_tenants.up.sql —
// which is why the by-name methods below can be ambiguous under a
// cross-tenant scope and refuse rather than guess.

// CreateConnectorConfig creates a named config in the scope's tenant.
// Requires a concrete tenant: there is no cross-tenant connector config.
func (s *Store) CreateConnectorConfig(ctx context.Context, sc Scope, name, scheme string, config []byte, secretRef string) (db.ConnectorConfig, error) {
	tenantID, err := sc.requireTenant("CreateConnectorConfig")
	if err != nil {
		return db.ConnectorConfig{}, err
	}
	return s.q.CreateConnectorConfig(ctx, s.pool, db.CreateConnectorConfigParams{
		TenantID: tenantID, Name: name, Scheme: scheme, Config: config, SecretRef: nullString(secretRef),
	})
}

// GetConnectorConfigByName reads one named config. Tenant scoping: direct
// connector_config.tenant_id column.
//
// Returns pgx.ErrNoRows for a name this scope does not own — identical to a
// name nobody owns — and ErrAmbiguousAcrossTenants when a CROSS-TENANT scope
// matches the same name in more than one tenant. Under a concrete tenant
// scope the UNIQUE (tenant_id, name) constraint makes the ambiguity case
// unreachable.
func (s *Store) GetConnectorConfigByName(ctx context.Context, sc Scope, name string) (db.ConnectorConfig, error) {
	if err := sc.check(); err != nil {
		return db.ConnectorConfig{}, err
	}
	rows, err := s.q.GetConnectorConfigByName(ctx, s.pool, db.GetConnectorConfigByNameParams{
		Name: name, TenantID: sc.arg(),
	})
	if err != nil {
		return db.ConnectorConfig{}, err
	}
	switch len(rows) {
	case 0:
		return db.ConnectorConfig{}, pgx.ErrNoRows
	case 1:
		return rows[0], nil
	default:
		return db.ConnectorConfig{}, fmt.Errorf("store: connector config %q: %w", name, ErrAmbiguousAcrossTenants)
	}
}

// ListConnectorConfigs lists the scope's configs, name-ordered. Tenant
// scoping: direct connector_config.tenant_id column.
func (s *Store) ListConnectorConfigs(ctx context.Context, sc Scope) ([]db.ConnectorConfig, error) {
	if err := sc.check(); err != nil {
		return nil, err
	}
	return s.q.ListConnectorConfigs(ctx, s.pool, sc.arg())
}

// DeleteConnectorConfig deletes one named config. Tenant scoping: direct
// connector_config.tenant_id column.
//
// A cross-tenant scope deleting a name two tenants share would delete BOTH,
// so that case is refused with ErrAmbiguousAcrossTenants (checked first, and
// the delete is not attempted) rather than silently over-deleting.
func (s *Store) DeleteConnectorConfig(ctx context.Context, sc Scope, name string) (bool, error) {
	if err := sc.check(); err != nil {
		return false, err
	}
	if sc.IsCrossTenant() {
		rows, err := s.q.GetConnectorConfigByName(ctx, s.pool, db.GetConnectorConfigByNameParams{
			Name: name, TenantID: sc.arg(),
		})
		if err != nil {
			return false, err
		}
		if len(rows) > 1 {
			return false, fmt.Errorf("store: connector config %q: %w", name, ErrAmbiguousAcrossTenants)
		}
	}
	n, err := s.q.DeleteConnectorConfig(ctx, s.pool, db.DeleteConnectorConfigParams{Name: name, TenantID: sc.arg()})
	return n > 0, err
}

// SetConnectorConfigOAuthToken replaces the named config's whole oauth_token
// blob — see the query's own doc comment for why this is a full replace,
// never a merge. This is the persistence half of connectors/rclonefs's
// configmap.Mapper.Set bridge: an OAuth backend's token refresh calls
// Set("token", newTokenJSON), and the connector-specific Mapper built for
// an oauth-backed connector_config wraps this method as its extra
// configmap.Setter.
//
// Tenant scoping: direct connector_config.tenant_id column. Runs inside an
// explicit transaction so that an ambiguous cross-tenant name — which would
// otherwise overwrite two tenants' OAuth tokens from one call — is rolled
// back rather than merely reported.
func (s *Store) SetConnectorConfigOAuthToken(ctx context.Context, sc Scope, name string, oauthToken []byte) (db.ConnectorConfig, error) {
	if err := sc.check(); err != nil {
		return db.ConnectorConfig{}, err
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return db.ConnectorConfig{}, fmt.Errorf("store: begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	rows, err := s.q.SetConnectorConfigOAuthToken(ctx, tx, db.SetConnectorConfigOAuthTokenParams{
		Name: name, TenantID: sc.arg(), OauthToken: oauthToken,
	})
	if err != nil {
		return db.ConnectorConfig{}, err
	}
	switch len(rows) {
	case 0:
		return db.ConnectorConfig{}, pgx.ErrNoRows
	case 1:
		if err := tx.Commit(ctx); err != nil {
			return db.ConnectorConfig{}, fmt.Errorf("store: commit: %w", err)
		}
		return rows[0], nil
	default:
		// Deferred rollback above discards both writes.
		return db.ConnectorConfig{}, fmt.Errorf("store: connector config %q: %w", name, ErrAmbiguousAcrossTenants)
	}
}

// --- Audit log -----------------------------------------------------------

// InsertAuditLog journals one mutating operation. See AGENTS.md: every
// destructive/mutating API or CLI operation writes one of these.
//
// Requires a concrete tenant: an audit row records one tenant's operation, so
// there is nothing for a cross-tenant row to mean. internal/api's audit
// helper resolves the acting principal's tenant (falling back to the server's
// default tenant for pre-authentication events such as a failed login — see
// its doc comment).
func (s *Store) InsertAuditLog(ctx context.Context, sc Scope, actor, action, target string, meta []byte) error {
	tenantID, err := sc.requireTenant("InsertAuditLog")
	if err != nil {
		return err
	}
	return s.q.InsertAuditLog(ctx, s.pool, db.InsertAuditLogParams{
		TenantID: tenantID, Actor: actor, Action: action, Target: nullString(target), Meta: meta,
	})
}

// ListAuditLog reads the scope's audit rows, newest first. Tenant scoping:
// direct audit_log.tenant_id column — without it, every operator of every
// tenant could read every other tenant's actor names, actions and target ids.
func (s *Store) ListAuditLog(ctx context.Context, sc Scope, target string, limit int32) ([]db.AuditLog, error) {
	if err := sc.check(); err != nil {
		return nil, err
	}
	if limit <= 0 {
		limit = 100
	}
	return s.q.ListAuditLog(ctx, s.pool, db.ListAuditLogParams{
		Target: nullString(target), TenantID: sc.arg(), RowLimit: limit,
	})
}

// --- Blocks (dedup index) -------------------------------------------------
//
// Phase 1 local-destination-only content-addressed dedup index — see
// docs/DEFERRED.md's dedup row and internal/dedup's package doc comment. A
// blocks row means "this destination already holds these bytes," nothing more.
//
// DELIBERATELY NOT TENANT-SCOPED, and one of exactly three unscoped surfaces
// in this package (see the package doc comment). docs/DEFERRED.md records
// that NOTHING in internal/engine's transfer path calls internal/dedup or
// this table at all yet, so any scoping added here would be unverifiable
// end-to-end — the precise "partial implementation that looks like working
// software" this change exists to avoid. And whether a shared
// content-addressed index can be multi-tenant AT ALL is a design question
// rather than a WHERE clause: a hash hit tells the caller that somebody else
// already holds those exact bytes. That has to be settled when dedup is
// actually wired into the transfer path, not guessed at here.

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

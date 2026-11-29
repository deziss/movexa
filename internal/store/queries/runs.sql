-- runs carries NO tenant_id column. Its tenant is jobs.tenant_id, reached via
-- runs.job_id -- see 000003_tenants.up.sql for why this is a join rather than
-- a denormalized copy (a copy can drift; a join cannot).
--
-- The guard shape below is always
--
--   AND (sqlc.narg('tenant_id')::uuid IS NULL
--        OR EXISTS (SELECT 1 FROM jobs j WHERE j.id = runs.job_id
--                                          AND j.tenant_id = sqlc.narg('tenant_id')))
--
-- so a wrong-tenant run id matches zero rows -- the same pgx.ErrNoRows a
-- nonexistent run id produces. Callers must never be able to tell those apart.

-- name: CreateRun :one
-- Scoped even though the caller has just read the job: INSERT ... SELECT ...
-- WHERE means a run for another tenant's job is not created at all (zero rows
-- -> pgx.ErrNoRows) rather than created and then noticed.
INSERT INTO runs (job_id, status)
SELECT sqlc.arg('job_id')::uuid, 'planning'
WHERE (sqlc.narg('tenant_id')::uuid IS NULL
       OR EXISTS (SELECT 1 FROM jobs j
                  WHERE j.id = sqlc.arg('job_id')::uuid AND j.tenant_id = sqlc.narg('tenant_id')))
RETURNING *;

-- name: GetRun :one
SELECT runs.* FROM runs
WHERE runs.id = sqlc.arg('id')
  AND (sqlc.narg('tenant_id')::uuid IS NULL
       OR EXISTS (SELECT 1 FROM jobs j WHERE j.id = runs.job_id AND j.tenant_id = sqlc.narg('tenant_id')));

-- name: GetLastRun :one
-- The most recent run in the SCOPE, across all of that scope's jobs -- backs
-- `--last` on resume/verify/status. Scoping this is not optional: an unscoped
-- `movexa resume --last` would happily pick up (and start moving bytes for)
-- whichever tenant's run happened to be newest.
SELECT runs.* FROM runs
WHERE (sqlc.narg('tenant_id')::uuid IS NULL
       OR EXISTS (SELECT 1 FROM jobs j WHERE j.id = runs.job_id AND j.tenant_id = sqlc.narg('tenant_id')))
ORDER BY runs.started_at DESC NULLS LAST, runs.id DESC
LIMIT 1;

-- name: GetLastRunForJob :one
SELECT runs.* FROM runs
WHERE runs.job_id = sqlc.arg('job_id')
  AND (sqlc.narg('tenant_id')::uuid IS NULL
       OR EXISTS (SELECT 1 FROM jobs j WHERE j.id = runs.job_id AND j.tenant_id = sqlc.narg('tenant_id')))
ORDER BY runs.started_at DESC NULLS LAST, runs.id DESC
LIMIT 1;

-- name: ListRuns :many
-- job_id is caller-supplied (GET /api/v1/runs?job_id=...), so the tenant guard
-- here is what stops that parameter from being used to enumerate another
-- tenant's runs.
SELECT runs.* FROM runs
WHERE (sqlc.narg('job_id')::uuid IS NULL OR runs.job_id = sqlc.narg('job_id'))
  AND (sqlc.narg('status')::text IS NULL OR runs.status = sqlc.narg('status'))
  AND (sqlc.narg('tenant_id')::uuid IS NULL
       OR EXISTS (SELECT 1 FROM jobs j WHERE j.id = runs.job_id AND j.tenant_id = sqlc.narg('tenant_id')))
ORDER BY runs.started_at DESC NULLS LAST, runs.id DESC
LIMIT sqlc.arg('row_limit');

-- name: SetRunPlanned :one
-- Transition planning -> planned once Discover+Plan have materialized
-- plan_items and the transport selector has decided. decision is the
-- persisted Decision JSON (transport.Decision) — what `movexa plan --explain`
-- prints and what the API surfaces on GET /runs/{id}.
--
-- key_envelope is the run's wrapped data key for client-side encryption
-- (internal/crypto, migration 000004), NULL for an unencrypted run. It is set
-- HERE rather than by a separate statement on purpose: a run must never be
-- claimable by a worker before its envelope is durable, because a run whose key
-- is lost mid-flight has already written ciphertext nobody can read. Writing it
-- in the same UPDATE that leaves 'planning' makes "claimable" and
-- "key recoverable" the same instant, with no window and no second transaction.
UPDATE runs
SET status = 'planned', transport = sqlc.narg('transport'), decision = sqlc.arg('decision'),
    total_bytes = sqlc.arg('total_bytes'), items_total = sqlc.arg('items_total'),
    key_envelope = sqlc.narg('key_envelope')
WHERE runs.id = sqlc.arg('id')
  AND (sqlc.narg('tenant_id')::uuid IS NULL
       OR EXISTS (SELECT 1 FROM jobs j WHERE j.id = runs.job_id AND j.tenant_id = sqlc.narg('tenant_id')))
RETURNING *;

-- name: ClaimRun :one
-- The queue-claim query: SKIP LOCKED means concurrent workers never block on
-- each other and never double-claim the same run. A run is claimable when
-- it's planned (fresh work), verifying (Verify/Repair don't take or renew a
-- lease themselves — see SetRunVerifying — so a run sitting in this status
-- is never actively lease-protected), or running with an expired lease (an
-- orphan from a crashed/killed worker — see docs/adr/0002 for why the NEW
-- claimant must still reconcile against the real destination before
-- trusting any of this run's existing transfer_items/chunk_state).
--
-- DELIBERATELY NOT TENANT-SCOPED, and the only such query in this directory
-- besides blocks.sql. This is the shared work queue: one pool of workers
-- drains every tenant's runs, exactly as one pool of workers drained every
-- job before tenants existed. It takes no caller-supplied identifier at all
-- (a worker cannot ask for a particular run here — that is ClaimRunByID,
-- which IS scoped), so there is nothing for a caller to point at another
-- tenant. Per-tenant worker pools / fair-share scheduling would be a real
-- feature; it is not this change, and pretending to scope this query without
-- one would just mean a worker that silently starves.
UPDATE runs
SET status = 'running', worker_id = $1, lease_expires = now() + make_interval(secs => sqlc.arg('lease_seconds')::float8),
    started_at = COALESCE(started_at, now())
WHERE id = (
    SELECT r.id FROM runs r
    WHERE r.status IN ('planned', 'running', 'verifying')
      AND (r.lease_expires IS NULL OR r.lease_expires < now())
    ORDER BY r.started_at NULLS FIRST
    FOR UPDATE SKIP LOCKED
    LIMIT 1
)
RETURNING *;

-- name: ClaimRunByID :one
-- Claim a SPECIFIC run (explicit `movexa resume`/`verify --repair`, or the
-- API's POST /runs/{id}/{resume,cancel}), with the same fencing semantics and
-- claimable-status set as ClaimRun — fails to match (0 rows) if another worker
-- already holds a live lease on it, OR if it belongs to another tenant. Both
-- failures look identical to the caller, on purpose: a distinguishable
-- "wrong tenant" answer here would confirm the existence of a run id.
UPDATE runs
SET status = 'running', worker_id = sqlc.narg('worker_id'), lease_expires = now() + make_interval(secs => sqlc.arg('lease_seconds')::float8),
    started_at = COALESCE(started_at, now())
WHERE runs.id = sqlc.arg('id')
  AND runs.status IN ('planned', 'running', 'verifying')
  AND (runs.lease_expires IS NULL OR runs.lease_expires < now())
  AND (sqlc.narg('tenant_id')::uuid IS NULL
       OR EXISTS (SELECT 1 FROM jobs j WHERE j.id = runs.job_id AND j.tenant_id = sqlc.narg('tenant_id')))
RETURNING *;

-- name: RenewLease :execrows
-- Fencing check baked into the WHERE clause: a worker that lost its lease
-- (another worker already reclaimed) affects 0 rows here and must stop. The
-- tenant guard is additive to that, not a replacement for it.
UPDATE runs
SET lease_expires = now() + make_interval(secs => sqlc.arg('lease_seconds')::float8)
WHERE runs.id = sqlc.arg('id') AND runs.worker_id = sqlc.narg('worker_id') AND runs.status = 'running'
  AND (sqlc.narg('tenant_id')::uuid IS NULL
       OR EXISTS (SELECT 1 FROM jobs j WHERE j.id = runs.job_id AND j.tenant_id = sqlc.narg('tenant_id')));

-- name: UpdateRunProgress :exec
UPDATE runs SET bytes_done = sqlc.arg('bytes_done'), items_done = sqlc.arg('items_done')
WHERE runs.id = sqlc.arg('id')
  AND (sqlc.narg('tenant_id')::uuid IS NULL
       OR EXISTS (SELECT 1 FROM jobs j WHERE j.id = runs.job_id AND j.tenant_id = sqlc.narg('tenant_id')));

-- name: SetRunStatus :exec
UPDATE runs
SET status = sqlc.arg('status'),
    error = sqlc.narg('error'),
    finished_at = CASE WHEN sqlc.arg('status') IN ('done','failed','cancelled','rolledback') THEN now() ELSE finished_at END
WHERE runs.id = sqlc.arg('id')
  AND (sqlc.narg('tenant_id')::uuid IS NULL
       OR EXISTS (SELECT 1 FROM jobs j WHERE j.id = runs.job_id AND j.tenant_id = sqlc.narg('tenant_id')));

-- name: SetRunVerifying :exec
UPDATE runs SET status = 'verifying'
WHERE runs.id = sqlc.arg('id')
  AND (sqlc.narg('tenant_id')::uuid IS NULL
       OR EXISTS (SELECT 1 FROM jobs j WHERE j.id = runs.job_id AND j.tenant_id = sqlc.narg('tenant_id')));

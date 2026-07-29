-- name: CreateRun :one
INSERT INTO runs (job_id, status)
VALUES ($1, 'planning')
RETURNING *;

-- name: GetRun :one
SELECT * FROM runs WHERE id = $1;

-- name: GetLastRun :one
-- The most recent run overall, across all jobs — backs `--last` on
-- resume/verify/status when the caller doesn't specify a run id.
SELECT * FROM runs ORDER BY started_at DESC NULLS LAST, id DESC LIMIT 1;

-- name: GetLastRunForJob :one
SELECT * FROM runs WHERE job_id = $1 ORDER BY started_at DESC NULLS LAST, id DESC LIMIT 1;

-- name: ListRuns :many
SELECT * FROM runs
WHERE (sqlc.narg('job_id')::uuid IS NULL OR job_id = sqlc.narg('job_id'))
  AND (sqlc.narg('status')::text IS NULL OR status = sqlc.narg('status'))
ORDER BY started_at DESC NULLS LAST, id DESC
LIMIT sqlc.arg('row_limit');

-- name: SetRunPlanned :one
-- Transition planning -> planned once Discover+Plan have materialized
-- plan_items and the transport selector has decided. decision is the
-- persisted Decision JSON (transport.Decision) — what `movexa plan --explain`
-- prints and what the API surfaces on GET /runs/{id}.
UPDATE runs
SET status = 'planned', transport = $2, decision = $3, total_bytes = $4, items_total = $5
WHERE id = $1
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
-- Claim a SPECIFIC run (explicit `movexa resume`/`verify --repair`), with
-- the same fencing semantics and claimable-status set as ClaimRun — fails to
-- match (0 rows) if another worker already holds a live lease on it.
UPDATE runs
SET status = 'running', worker_id = $2, lease_expires = now() + make_interval(secs => sqlc.arg('lease_seconds')::float8),
    started_at = COALESCE(started_at, now())
WHERE id = $1
  AND status IN ('planned', 'running', 'verifying')
  AND (lease_expires IS NULL OR lease_expires < now())
RETURNING *;

-- name: RenewLease :execrows
-- Fencing check baked into the WHERE clause: a worker that lost its lease
-- (another worker already reclaimed) affects 0 rows here and must stop.
UPDATE runs
SET lease_expires = now() + make_interval(secs => sqlc.arg('lease_seconds')::float8)
WHERE id = $1 AND worker_id = $2 AND status = 'running';

-- name: UpdateRunProgress :exec
UPDATE runs SET bytes_done = $2, items_done = $3 WHERE id = $1;

-- name: SetRunStatus :exec
UPDATE runs
SET status = $2,
    error = sqlc.narg('error'),
    finished_at = CASE WHEN $2 IN ('done','failed','cancelled','rolledback') THEN now() ELSE finished_at END
WHERE id = $1;

-- name: SetRunVerifying :exec
UPDATE runs SET status = 'verifying' WHERE id = $1;

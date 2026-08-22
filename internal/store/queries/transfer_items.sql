-- transfer_items carries no tenant_id: its tenant is jobs.tenant_id, reached
-- via transfer_items.run_id -> runs.job_id -> jobs.id. See runs.sql's header
-- and 000003_tenants.up.sql for why this is a join, not a denormalized copy.
--
-- Two guard shapes appear below, differing only in what they start from:
--   * run-keyed queries walk run_id -> jobs
--   * item-keyed queries walk transfer_items.id -> run_id -> jobs
-- No item id is caller-addressable in Phase 1 (there is no /items/{id} route
-- and no CLI command that accepts one — they are always read out of a run the
-- caller already resolved), but they are scoped anyway: "unreachable today" is
-- exactly the kind of invariant a future route quietly breaks.

-- name: InsertTransferItem :one
INSERT INTO transfer_items (run_id, src_key, dst_key, size, mode, status, chunk_size, algo)
SELECT sqlc.arg('run_id')::uuid, sqlc.arg('src_key')::text, sqlc.arg('dst_key')::text,
       sqlc.arg('size')::bigint, sqlc.arg('mode')::text, 'pending',
       sqlc.arg('chunk_size')::bigint, sqlc.arg('algo')::text
WHERE (sqlc.narg('tenant_id')::uuid IS NULL
       OR EXISTS (SELECT 1 FROM runs r JOIN jobs j ON j.id = r.job_id
                  WHERE r.id = sqlc.arg('run_id')::uuid AND j.tenant_id = sqlc.narg('tenant_id')))
RETURNING *;

-- name: GetTransferItem :one
SELECT transfer_items.* FROM transfer_items
WHERE transfer_items.id = sqlc.arg('id')
  AND (sqlc.narg('tenant_id')::uuid IS NULL
       OR EXISTS (SELECT 1 FROM runs r JOIN jobs j ON j.id = r.job_id
                  WHERE r.id = transfer_items.run_id AND j.tenant_id = sqlc.narg('tenant_id')));

-- name: ListTransferItems :many
SELECT transfer_items.* FROM transfer_items
WHERE transfer_items.run_id = sqlc.arg('run_id')
  AND (sqlc.narg('tenant_id')::uuid IS NULL
       OR EXISTS (SELECT 1 FROM runs r JOIN jobs j ON j.id = r.job_id
                  WHERE r.id = transfer_items.run_id AND j.tenant_id = sqlc.narg('tenant_id')))
ORDER BY transfer_items.src_key;

-- name: ClaimTransferItem :one
-- Item dispatcher's SKIP LOCKED claim — see docs/ENGINE.md's Transfer
-- section. Multiple workers/goroutines can call this concurrently against
-- the same run without double-claiming an item. The tenant guard sits on the
-- inner selector so a wrong-tenant run_id claims nothing at all (rather than
-- locking rows it then refuses).
UPDATE transfer_items
SET status = 'active', updated_at = now()
WHERE transfer_items.id = (
    SELECT ti.id FROM transfer_items ti
    WHERE ti.run_id = sqlc.arg('run_id') AND ti.status = 'pending'
      AND (sqlc.narg('tenant_id')::uuid IS NULL
           OR EXISTS (SELECT 1 FROM runs r JOIN jobs j ON j.id = r.job_id
                      WHERE r.id = ti.run_id AND j.tenant_id = sqlc.narg('tenant_id')))
    ORDER BY ti.id
    FOR UPDATE SKIP LOCKED
    LIMIT 1
)
RETURNING *;

-- name: ListItemsForResume :many
-- The resume reconciliation scan: every item this run left active or
-- verifying when it last stopped. The caller reconciles EACH of these
-- against the real destination (S3 ListParts / local Stat+rehash) before
-- trusting anything here — see docs/adr/0002-dest-as-source-of-truth-resume.md.
-- This query is a starting point, never the final word.
SELECT transfer_items.* FROM transfer_items
WHERE transfer_items.run_id = sqlc.arg('run_id') AND transfer_items.status IN ('active', 'verifying')
  AND (sqlc.narg('tenant_id')::uuid IS NULL
       OR EXISTS (SELECT 1 FROM runs r JOIN jobs j ON j.id = r.job_id
                  WHERE r.id = transfer_items.run_id AND j.tenant_id = sqlc.narg('tenant_id')));

-- name: SetTransferItemDstTemp :exec
-- Records the resume handle before any bytes move: a `.movexa-partial-<uuid>`
-- path (local/sftp) or an S3 UploadId (multipart).
UPDATE transfer_items SET dst_temp = sqlc.narg('dst_temp'), updated_at = now()
WHERE transfer_items.id = sqlc.arg('id')
  AND (sqlc.narg('tenant_id')::uuid IS NULL
       OR EXISTS (SELECT 1 FROM runs r JOIN jobs j ON j.id = r.job_id
                  WHERE r.id = transfer_items.run_id AND j.tenant_id = sqlc.narg('tenant_id')));

-- name: UpdateTransferItemProgress :exec
UPDATE transfer_items SET bytes_done = sqlc.arg('bytes_done'), updated_at = now()
WHERE transfer_items.id = sqlc.arg('id')
  AND (sqlc.narg('tenant_id')::uuid IS NULL
       OR EXISTS (SELECT 1 FROM runs r JOIN jobs j ON j.id = r.job_id
                  WHERE r.id = transfer_items.run_id AND j.tenant_id = sqlc.narg('tenant_id')));

-- name: SetTransferItemVerifying :exec
UPDATE transfer_items SET status = 'verifying', updated_at = now()
WHERE transfer_items.id = sqlc.arg('id')
  AND (sqlc.narg('tenant_id')::uuid IS NULL
       OR EXISTS (SELECT 1 FROM runs r JOIN jobs j ON j.id = r.job_id
                  WHERE r.id = transfer_items.run_id AND j.tenant_id = sqlc.narg('tenant_id')));

-- name: CompleteTransferItem :exec
UPDATE transfer_items
SET status = 'done', bytes_done = transfer_items.size, actual_digest = sqlc.arg('actual_digest'), updated_at = now()
WHERE transfer_items.id = sqlc.arg('id')
  AND (sqlc.narg('tenant_id')::uuid IS NULL
       OR EXISTS (SELECT 1 FROM runs r JOIN jobs j ON j.id = r.job_id
                  WHERE r.id = transfer_items.run_id AND j.tenant_id = sqlc.narg('tenant_id')));

-- name: FailTransferItem :exec
UPDATE transfer_items
SET status = 'failed', attempts = transfer_items.attempts + 1, updated_at = now()
WHERE transfer_items.id = sqlc.arg('id')
  AND (sqlc.narg('tenant_id')::uuid IS NULL
       OR EXISTS (SELECT 1 FROM runs r JOIN jobs j ON j.id = r.job_id
                  WHERE r.id = transfer_items.run_id AND j.tenant_id = sqlc.narg('tenant_id')));

-- name: ResetTransferItemToPending :exec
-- Used by resume/repair to re-enqueue an item (or by verify --repair to
-- retry only the chunks a bad Merkle leaf identified — see chunk_state.sql
-- for the chunk-level equivalent).
UPDATE transfer_items SET status = 'pending', updated_at = now()
WHERE transfer_items.id = sqlc.arg('id')
  AND (sqlc.narg('tenant_id')::uuid IS NULL
       OR EXISTS (SELECT 1 FROM runs r JOIN jobs j ON j.id = r.job_id
                  WHERE r.id = transfer_items.run_id AND j.tenant_id = sqlc.narg('tenant_id')));

-- name: CountTransferItemsByStatus :many
SELECT transfer_items.status, count(*) AS n FROM transfer_items
WHERE transfer_items.run_id = sqlc.arg('run_id')
  AND (sqlc.narg('tenant_id')::uuid IS NULL
       OR EXISTS (SELECT 1 FROM runs r JOIN jobs j ON j.id = r.job_id
                  WHERE r.id = transfer_items.run_id AND j.tenant_id = sqlc.narg('tenant_id')))
GROUP BY transfer_items.status;

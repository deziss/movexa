-- plan_items carries no tenant_id: its tenant is jobs.tenant_id, reached via
-- plan_items.run_id -> runs.job_id -> jobs.id. See runs.sql's header and
-- 000003_tenants.up.sql for why this is a join, not a denormalized copy.
--
-- run_id here is frequently caller-supplied (GET /api/v1/runs/{id}/plan), so
-- these guards are load-bearing, not decoration.

-- name: InsertPlanItem :one
-- Single-row path for small trees. Huge trees use the hand-written
-- pgx CopyFrom bulk loader in internal/store/store.go instead (COPY is
-- materially faster than N individual INSERTs at the ~5k-row batch sizes
-- Discover produces for large prefixes) — see docs/ENGINE.md's Discover
-- section. That COPY path cannot express a WHERE clause, so internal/store
-- verifies the run's tenant with one GetRun before starting the copy; see
-- BulkInsertPlanItems' doc comment.
INSERT INTO plan_items (run_id, src_key, dst_key, op, reason, size, src_meta, dst_meta)
SELECT sqlc.arg('run_id')::uuid, sqlc.arg('src_key')::text, sqlc.arg('dst_key')::text,
       sqlc.arg('op')::text, sqlc.arg('reason')::text, sqlc.arg('size')::bigint,
       sqlc.arg('src_meta')::jsonb, sqlc.narg('dst_meta')::jsonb
WHERE (sqlc.narg('tenant_id')::uuid IS NULL
       OR EXISTS (SELECT 1 FROM runs r JOIN jobs j ON j.id = r.job_id
                  WHERE r.id = sqlc.arg('run_id')::uuid AND j.tenant_id = sqlc.narg('tenant_id')))
RETURNING *;

-- name: ListPlanItems :many
SELECT plan_items.* FROM plan_items
WHERE plan_items.run_id = sqlc.arg('run_id')
  AND (sqlc.narg('tenant_id')::uuid IS NULL
       OR EXISTS (SELECT 1 FROM runs r JOIN jobs j ON j.id = r.job_id
                  WHERE r.id = plan_items.run_id AND j.tenant_id = sqlc.narg('tenant_id')))
ORDER BY plan_items.src_key;

-- name: ListPlanItemsByOp :many
SELECT plan_items.* FROM plan_items
WHERE plan_items.run_id = sqlc.arg('run_id') AND plan_items.op = sqlc.arg('op')
  AND (sqlc.narg('tenant_id')::uuid IS NULL
       OR EXISTS (SELECT 1 FROM runs r JOIN jobs j ON j.id = r.job_id
                  WHERE r.id = plan_items.run_id AND j.tenant_id = sqlc.narg('tenant_id')))
ORDER BY plan_items.src_key;

-- name: CountPlanItemsByOp :many
SELECT plan_items.op, count(*) AS n, coalesce(sum(plan_items.size), 0)::bigint AS total_bytes
FROM plan_items
WHERE plan_items.run_id = sqlc.arg('run_id')
  AND (sqlc.narg('tenant_id')::uuid IS NULL
       OR EXISTS (SELECT 1 FROM runs r JOIN jobs j ON j.id = r.job_id
                  WHERE r.id = plan_items.run_id AND j.tenant_id = sqlc.narg('tenant_id')))
GROUP BY plan_items.op;

-- name: DeletePlanItems :execrows
DELETE FROM plan_items
WHERE plan_items.run_id = sqlc.arg('run_id')
  AND (sqlc.narg('tenant_id')::uuid IS NULL
       OR EXISTS (SELECT 1 FROM runs r JOIN jobs j ON j.id = r.job_id
                  WHERE r.id = plan_items.run_id AND j.tenant_id = sqlc.narg('tenant_id')));

-- verifications carries no tenant_id: its tenant is jobs.tenant_id, reached
-- via verifications.item_id -> transfer_items.run_id -> runs.job_id ->
-- jobs.id. See 000003_tenants.up.sql for why this is a join, not a
-- denormalized copy.

-- name: InsertVerification :one
INSERT INTO verifications (item_id, level, ok, method, bad_chunks, expected, actual, detail)
SELECT sqlc.arg('item_id')::uuid, sqlc.arg('level')::text, sqlc.arg('ok')::boolean,
       sqlc.arg('method')::text, sqlc.arg('bad_chunks')::int[],
       sqlc.narg('expected')::text, sqlc.narg('actual')::text, sqlc.narg('detail')::text
WHERE (sqlc.narg('tenant_id')::uuid IS NULL
       OR EXISTS (SELECT 1 FROM transfer_items ti
                  JOIN runs r ON r.id = ti.run_id
                  JOIN jobs j ON j.id = r.job_id
                  WHERE ti.id = sqlc.arg('item_id')::uuid AND j.tenant_id = sqlc.narg('tenant_id')))
RETURNING *;

-- name: ListVerificationsForRun :many
-- run_id is caller-supplied (GET /api/v1/runs/{id}/verify). The transfer_items
-- join was already here to reach run_id; the jobs join extends the same walk
-- one hop further to reach the authoritative tenant_id.
SELECT v.* FROM verifications v
JOIN transfer_items ti ON ti.id = v.item_id
WHERE ti.run_id = sqlc.arg('run_id')
  AND (sqlc.narg('tenant_id')::uuid IS NULL
       OR EXISTS (SELECT 1 FROM runs r JOIN jobs j ON j.id = r.job_id
                  WHERE r.id = ti.run_id AND j.tenant_id = sqlc.narg('tenant_id')))
ORDER BY v.checked_at DESC;

-- name: ListVerificationsForItem :many
SELECT verifications.* FROM verifications
WHERE verifications.item_id = sqlc.arg('item_id')
  AND (sqlc.narg('tenant_id')::uuid IS NULL
       OR EXISTS (SELECT 1 FROM transfer_items ti
                  JOIN runs r ON r.id = ti.run_id
                  JOIN jobs j ON j.id = r.job_id
                  WHERE ti.id = verifications.item_id AND j.tenant_id = sqlc.narg('tenant_id')))
ORDER BY verifications.checked_at DESC;

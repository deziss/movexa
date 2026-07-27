-- name: InsertPlanItem :one
-- Single-row path for small trees. Huge trees use the hand-written
-- pgx CopyFrom bulk loader in internal/store/store.go instead (COPY is
-- materially faster than N individual INSERTs at the ~5k-row batch sizes
-- Discover produces for large prefixes) — see docs/ENGINE.md's Discover
-- section.
INSERT INTO plan_items (run_id, src_key, dst_key, op, reason, size, src_meta, dst_meta)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
RETURNING *;

-- name: ListPlanItems :many
SELECT * FROM plan_items WHERE run_id = $1 ORDER BY src_key;

-- name: ListPlanItemsByOp :many
SELECT * FROM plan_items WHERE run_id = $1 AND op = $2 ORDER BY src_key;

-- name: CountPlanItemsByOp :many
SELECT op, count(*) AS n, coalesce(sum(size), 0)::bigint AS total_bytes
FROM plan_items WHERE run_id = $1 GROUP BY op;

-- name: DeletePlanItems :execrows
DELETE FROM plan_items WHERE run_id = $1;

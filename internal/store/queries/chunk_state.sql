-- chunk_state carries no tenant_id: its tenant is jobs.tenant_id, three hops
-- away (chunk_state.item_id -> transfer_items.run_id -> runs.job_id ->
-- jobs.id). See 000003_tenants.up.sql for why every one of these is a join
-- rather than a denormalized copy.
--
-- These are per-item and per-checkpoint-batch statements, not per-byte ones
-- (docs/ENGINE.md: at most every ~200ms or 64 parts), so three nested-loop
-- primary-key lookups per statement is not a hot-path cost worth trading
-- isolation for.

-- name: UpsertChunkStates :exec
-- Batched checkpoint flush (see docs/ENGINE.md: at most every ~200ms or 64
-- parts) — one round trip for the whole batch via unnest-arrays rather than
-- N individual statements, and rather than pgx.CopyFrom (which can't express
-- ON CONFLICT, and these rows do get re-flushed as chunks progress from
-- inflight to done). item_ids may span multiple transfer_items in one call
-- when several items are transferring concurrently, so the tenant guard is
-- correlated per row (u.item_id) rather than checked once for the batch.
INSERT INTO chunk_state (item_id, part_num, offset_b, length_b, status, digest, etag, flushed_at)
SELECT u.item_id, u.part_num, u.offset_b, u.length_b, u.status, u.digest, u.etag, now()
FROM (
    SELECT unnest(sqlc.arg('item_ids')::uuid[])  AS item_id,
           unnest(sqlc.arg('part_nums')::int[])  AS part_num,
           unnest(sqlc.arg('offsets')::bigint[]) AS offset_b,
           unnest(sqlc.arg('lengths')::bigint[]) AS length_b,
           unnest(sqlc.arg('statuses')::text[])  AS status,
           unnest(sqlc.arg('digests')::bytea[])  AS digest,
           unnest(sqlc.arg('etags')::text[])     AS etag
) u
WHERE (sqlc.narg('tenant_id')::uuid IS NULL
       OR EXISTS (SELECT 1 FROM transfer_items ti
                  JOIN runs r ON r.id = ti.run_id
                  JOIN jobs j ON j.id = r.job_id
                  WHERE ti.id = u.item_id AND j.tenant_id = sqlc.narg('tenant_id')))
ON CONFLICT (item_id, part_num) DO UPDATE SET
    status     = EXCLUDED.status,
    digest     = EXCLUDED.digest,
    etag       = EXCLUDED.etag,
    flushed_at = EXCLUDED.flushed_at;

-- name: InitChunkStates :exec
-- Pre-registers every planned chunk for an item as 'pending' right after
-- chunk sizing decides how many parts it'll have, so the resume scan
-- (GetChunkStatesForItem) always has a complete picture even for
-- not-yet-attempted parts.
INSERT INTO chunk_state (item_id, part_num, offset_b, length_b, status)
SELECT u.item_id, u.part_num, u.offset_b, u.length_b, 'pending'
FROM (
    SELECT sqlc.arg('item_id')::uuid                AS item_id,
           unnest(sqlc.arg('part_nums')::int[])     AS part_num,
           unnest(sqlc.arg('offsets')::bigint[])    AS offset_b,
           unnest(sqlc.arg('lengths')::bigint[])    AS length_b
) u
WHERE (sqlc.narg('tenant_id')::uuid IS NULL
       OR EXISTS (SELECT 1 FROM transfer_items ti
                  JOIN runs r ON r.id = ti.run_id
                  JOIN jobs j ON j.id = r.job_id
                  WHERE ti.id = sqlc.arg('item_id')::uuid AND j.tenant_id = sqlc.narg('tenant_id')))
ON CONFLICT (item_id, part_num) DO NOTHING;

-- name: GetChunkStatesForItem :many
SELECT chunk_state.* FROM chunk_state
WHERE chunk_state.item_id = sqlc.arg('item_id')
  AND (sqlc.narg('tenant_id')::uuid IS NULL
       OR EXISTS (SELECT 1 FROM transfer_items ti
                  JOIN runs r ON r.id = ti.run_id
                  JOIN jobs j ON j.id = r.job_id
                  WHERE ti.id = chunk_state.item_id AND j.tenant_id = sqlc.narg('tenant_id')))
ORDER BY chunk_state.part_num;

-- name: CountDoneChunks :one
-- The Transfer stage polls this (or tracks it in-memory and confirms here
-- before committing) to know when every chunk for an item is genuinely done
-- and it's safe to issue the atomic commit (CompleteMultipartUpload / rename).
SELECT count(*) FILTER (WHERE chunk_state.status = 'done') AS done, count(*) AS total
FROM chunk_state
WHERE chunk_state.item_id = sqlc.arg('item_id')
  AND (sqlc.narg('tenant_id')::uuid IS NULL
       OR EXISTS (SELECT 1 FROM transfer_items ti
                  JOIN runs r ON r.id = ti.run_id
                  JOIN jobs j ON j.id = r.job_id
                  WHERE ti.id = chunk_state.item_id AND j.tenant_id = sqlc.narg('tenant_id')));

-- name: ResetChunkStatesToPending :exec
-- Used by resume (re-enqueue whatever the destination doesn't actually have)
-- and by verify --repair (re-enqueue only the chunks a bad Merkle leaf
-- identified) — same operation, different callers.
UPDATE chunk_state SET status = 'pending', flushed_at = now()
WHERE chunk_state.item_id = sqlc.arg('item_id')::uuid
  AND chunk_state.part_num = ANY(sqlc.arg('part_nums')::int[])
  AND (sqlc.narg('tenant_id')::uuid IS NULL
       OR EXISTS (SELECT 1 FROM transfer_items ti
                  JOIN runs r ON r.id = ti.run_id
                  JOIN jobs j ON j.id = r.job_id
                  WHERE ti.id = chunk_state.item_id AND j.tenant_id = sqlc.narg('tenant_id')));

-- name: DeleteChunkStatesForItem :execrows
DELETE FROM chunk_state
WHERE chunk_state.item_id = sqlc.arg('item_id')
  AND (sqlc.narg('tenant_id')::uuid IS NULL
       OR EXISTS (SELECT 1 FROM transfer_items ti
                  JOIN runs r ON r.id = ti.run_id
                  JOIN jobs j ON j.id = r.job_id
                  WHERE ti.id = chunk_state.item_id AND j.tenant_id = sqlc.narg('tenant_id')));

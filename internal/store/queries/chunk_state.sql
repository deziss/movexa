-- name: UpsertChunkStates :exec
-- Batched checkpoint flush (see docs/ENGINE.md: at most every ~200ms or 64
-- parts) — one round trip for the whole batch via unnest-arrays rather than
-- N individual statements, and rather than pgx.CopyFrom (which can't express
-- ON CONFLICT, and these rows do get re-flushed as chunks progress from
-- inflight to done). item_ids may span multiple transfer_items in one call
-- when several items are transferring concurrently.
INSERT INTO chunk_state (item_id, part_num, offset_b, length_b, status, digest, etag, flushed_at)
SELECT unnest(sqlc.arg('item_ids')::uuid[]),
       unnest(sqlc.arg('part_nums')::int[]),
       unnest(sqlc.arg('offsets')::bigint[]),
       unnest(sqlc.arg('lengths')::bigint[]),
       unnest(sqlc.arg('statuses')::text[]),
       unnest(sqlc.arg('digests')::bytea[]),
       unnest(sqlc.arg('etags')::text[]),
       now()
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
SELECT sqlc.arg('item_id')::uuid,
       unnest(sqlc.arg('part_nums')::int[]),
       unnest(sqlc.arg('offsets')::bigint[]),
       unnest(sqlc.arg('lengths')::bigint[]),
       'pending'
ON CONFLICT (item_id, part_num) DO NOTHING;

-- name: GetChunkStatesForItem :many
SELECT * FROM chunk_state WHERE item_id = $1 ORDER BY part_num;

-- name: CountDoneChunks :one
-- The Transfer stage polls this (or tracks it in-memory and confirms here
-- before committing) to know when every chunk for an item is genuinely done
-- and it's safe to issue the atomic commit (CompleteMultipartUpload / rename).
SELECT count(*) FILTER (WHERE status = 'done') AS done, count(*) AS total
FROM chunk_state WHERE item_id = $1;

-- name: ResetChunkStatesToPending :exec
-- Used by resume (re-enqueue whatever the destination doesn't actually have)
-- and by verify --repair (re-enqueue only the chunks a bad Merkle leaf
-- identified) — same operation, different callers.
UPDATE chunk_state SET status = 'pending', flushed_at = now()
WHERE item_id = sqlc.arg('item_id')::uuid AND part_num = ANY(sqlc.arg('part_nums')::int[]);

-- name: DeleteChunkStatesForItem :execrows
DELETE FROM chunk_state WHERE item_id = $1;

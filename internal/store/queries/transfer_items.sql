-- name: InsertTransferItem :one
INSERT INTO transfer_items (run_id, src_key, dst_key, size, mode, status, chunk_size, algo)
VALUES ($1, $2, $3, $4, $5, 'pending', $6, $7)
RETURNING *;

-- name: GetTransferItem :one
SELECT * FROM transfer_items WHERE id = $1;

-- name: ListTransferItems :many
SELECT * FROM transfer_items WHERE run_id = $1 ORDER BY src_key;

-- name: ClaimTransferItem :one
-- Item dispatcher's SKIP LOCKED claim — see docs/ENGINE.md's Transfer
-- section. Multiple workers/goroutines can call this concurrently against
-- the same run without double-claiming an item.
UPDATE transfer_items
SET status = 'active', updated_at = now()
WHERE id = (
    SELECT ti.id FROM transfer_items ti
    WHERE ti.run_id = $1 AND ti.status = 'pending'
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
SELECT * FROM transfer_items WHERE run_id = $1 AND status IN ('active', 'verifying');

-- name: SetTransferItemDstTemp :exec
-- Records the resume handle before any bytes move: a `.movexa-partial-<uuid>`
-- path (local/sftp) or an S3 UploadId (multipart).
UPDATE transfer_items SET dst_temp = $2, updated_at = now() WHERE id = $1;

-- name: UpdateTransferItemProgress :exec
UPDATE transfer_items SET bytes_done = $2, updated_at = now() WHERE id = $1;

-- name: SetTransferItemVerifying :exec
UPDATE transfer_items SET status = 'verifying', updated_at = now() WHERE id = $1;

-- name: CompleteTransferItem :exec
UPDATE transfer_items
SET status = 'done', bytes_done = size, actual_digest = $2, updated_at = now()
WHERE id = $1;

-- name: FailTransferItem :exec
UPDATE transfer_items
SET status = 'failed', attempts = attempts + 1, updated_at = now()
WHERE id = $1;

-- name: ResetTransferItemToPending :exec
-- Used by resume/repair to re-enqueue an item (or by verify --repair to
-- retry only the chunks a bad Merkle leaf identified — see chunk_state.sql
-- for the chunk-level equivalent).
UPDATE transfer_items SET status = 'pending', updated_at = now() WHERE id = $1;

-- name: CountTransferItemsByStatus :many
SELECT status, count(*) AS n FROM transfer_items WHERE run_id = $1 GROUP BY status;

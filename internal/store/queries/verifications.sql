-- name: InsertVerification :one
INSERT INTO verifications (item_id, level, ok, method, bad_chunks, expected, actual, detail)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
RETURNING *;

-- name: ListVerificationsForRun :many
SELECT v.* FROM verifications v
JOIN transfer_items ti ON ti.id = v.item_id
WHERE ti.run_id = $1
ORDER BY v.checked_at DESC;

-- name: ListVerificationsForItem :many
SELECT * FROM verifications WHERE item_id = $1 ORDER BY checked_at DESC;

-- name: CreateJob :one
INSERT INTO jobs (name, spec, schedule, created_by)
VALUES ($1, $2, $3, $4)
RETURNING *;

-- name: GetJob :one
SELECT * FROM jobs WHERE id = $1;

-- name: ListJobs :many
SELECT * FROM jobs ORDER BY created_at DESC;

-- name: DeleteJob :execrows
DELETE FROM jobs WHERE id = $1;

-- name: UpdateJob :one
UPDATE jobs
SET name = $2, spec = $3, schedule = $4
WHERE id = $1
RETURNING *;

-- jobs is one of the three tables carrying tenant_id directly (the others are
-- connector_config and audit_log) -- it has no natural parent to derive one
-- from. Everything below a job (runs, plan_items, transfer_items, chunk_state,
-- verifications) reaches its tenant by joining back to jobs.tenant_id; see
-- runs.sql and 000003_tenants.up.sql for why that is a join and not a
-- denormalized copy.
--
-- The `sqlc.narg('tenant_id') IS NULL OR ...` shape below is the one tenant
-- guard used throughout this directory. NULL means "cross-tenant", which
-- internal/store.Store only ever passes for an explicitly-constructed
-- store.CrossTenant() scope -- the zero store.Scope is rejected before any SQL
-- runs, so a forgotten scope can never arrive here as NULL. See
-- internal/store/store.go's Scope type.

-- name: CreateJob :one
-- tenant_id is a required argument, not a nullable guard: a job must be
-- created IN some tenant. There is no such thing as a cross-tenant job.
INSERT INTO jobs (tenant_id, name, spec, schedule, created_by)
VALUES ($1, $2, $3, $4, $5)
RETURNING *;

-- name: GetJob :one
-- A job that exists in another tenant returns zero rows here, i.e. exactly
-- the same pgx.ErrNoRows a nonexistent id returns. That identical outcome is
-- the point: distinguishing "wrong tenant" from "no such job" would tell a
-- caller that a given UUID belongs to somebody else's tenant.
SELECT * FROM jobs
WHERE id = sqlc.arg('id')
  AND (sqlc.narg('tenant_id')::uuid IS NULL OR tenant_id = sqlc.narg('tenant_id'));

-- name: ListJobs :many
SELECT * FROM jobs
WHERE (sqlc.narg('tenant_id')::uuid IS NULL OR tenant_id = sqlc.narg('tenant_id'))
ORDER BY created_at DESC;

-- name: DeleteJob :execrows
DELETE FROM jobs
WHERE id = sqlc.arg('id')
  AND (sqlc.narg('tenant_id')::uuid IS NULL OR tenant_id = sqlc.narg('tenant_id'));

-- name: UpdateJob :one
-- tenant_id is deliberately NOT settable here: a job never moves between
-- tenants, and an UPDATE that could rewrite it would turn "edit my job" into
-- "hand my job to another tenant" (or, worse, "claim theirs").
UPDATE jobs
SET name = sqlc.arg('name'), spec = sqlc.arg('spec'), schedule = sqlc.narg('schedule')
WHERE id = sqlc.arg('id')
  AND (sqlc.narg('tenant_id')::uuid IS NULL OR tenant_id = sqlc.narg('tenant_id'))
RETURNING *;

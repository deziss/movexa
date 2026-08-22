-- Tenant registry. See internal/store/migrations/000003_tenants.up.sql for
-- which tables carry a tenant_id and which derive theirs by joining through
-- jobs.tenant_id.
--
-- There is deliberately no UpdateTenant and no DeleteTenant. Renaming a tenant
-- would silently re-point every MOVEXA_OIDC_TENANT_CLAIM / MOVEXA_LDAP_TENANT_ATTR
-- value that names it, and deleting one would either orphan or cascade-delete
-- every job/run/audit row it owns -- both are real operations that deserve
-- their own design pass (and their own audit-log semantics), not a CRUD verb
-- added for symmetry.

-- name: CreateTenant :one
INSERT INTO tenants (name) VALUES ($1) RETURNING *;

-- name: GetTenantByName :one
-- The startup/login-time resolution step: every external identity provider
-- (OIDC claim, LDAP attribute) and the CLI's --tenant flag name a tenant by
-- name, and must resolve it to a real id here or refuse the request. Returns
-- pgx.ErrNoRows for a name no tenant has, which callers MUST treat as
-- "reject", never as "no tenant / cross-tenant".
SELECT * FROM tenants WHERE name = $1;

-- name: GetTenantByID :one
SELECT * FROM tenants WHERE id = $1;

-- name: ListTenants :many
SELECT * FROM tenants ORDER BY name;

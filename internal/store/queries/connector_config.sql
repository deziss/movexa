-- connector_config carries tenant_id directly (one of the three tables that
-- do; see 000003_tenants.up.sql). `name` is UNIQUE per (tenant_id, name), not
-- globally: two tenants must be able to each own a config called "prod-s3",
-- and a global unique constraint also leaks — an INSERT failing on conflict
-- tells the caller somebody else already holds that name.
--
-- Consequence of per-tenant names: a by-name lookup under a CROSS-TENANT
-- scope can legitimately match more than one row, so the three by-name
-- queries below are :many and internal/store rejects an ambiguous match
-- rather than silently picking one. See Store.GetConnectorConfigByName.

-- name: CreateConnectorConfig :one
-- tenant_id is a required argument, not a nullable guard: a connector config
-- must be created IN some tenant.
INSERT INTO connector_config (tenant_id, name, scheme, config, secret_ref)
VALUES ($1, $2, $3, $4, $5)
RETURNING *;

-- name: GetConnectorConfigByName :many
-- :many, not :one — see this file's header. Under a concrete tenant scope the
-- UNIQUE (tenant_id, name) constraint guarantees at most one row, so the
-- store wrapper's "exactly one" check is a no-op there; it only bites for a
-- cross-tenant (super-admin) lookup of a name two tenants both use.
SELECT * FROM connector_config
WHERE name = sqlc.arg('name')
  AND (sqlc.narg('tenant_id')::uuid IS NULL OR tenant_id = sqlc.narg('tenant_id'))
ORDER BY tenant_id;

-- name: ListConnectorConfigs :many
SELECT * FROM connector_config
WHERE (sqlc.narg('tenant_id')::uuid IS NULL OR tenant_id = sqlc.narg('tenant_id'))
ORDER BY name;

-- name: DeleteConnectorConfig :execrows
DELETE FROM connector_config
WHERE name = sqlc.arg('name')
  AND (sqlc.narg('tenant_id')::uuid IS NULL OR tenant_id = sqlc.narg('tenant_id'));

-- name: SetConnectorConfigOAuthToken :many
-- Sets/replaces the whole oauth_token blob — the write path
-- connectors/rclonefs's configmap.Mapper.Set uses on every OAuth token
-- refresh, and movexa auth's initial-authorization path uses to store the
-- first token. Always a full replace, never a merge: rclone's own token
-- JSON is the single source of truth for these fields.
--
-- :many for the same reason as GetConnectorConfigByName, and here it matters
-- more: under a cross-tenant scope a name two tenants share would otherwise
-- overwrite BOTH tenants' tokens from one call. The store wrapper refuses an
-- ambiguous match, and Postgres has already rolled the statement back by the
-- time it does (the wrapper runs it inside no explicit transaction, so the
-- refusal is reported after the fact — see Store.SetConnectorConfigOAuthToken,
-- which runs it in an explicit transaction precisely so an ambiguous match
-- writes nothing).
UPDATE connector_config SET oauth_token = sqlc.arg('oauth_token')
WHERE name = sqlc.arg('name')
  AND (sqlc.narg('tenant_id')::uuid IS NULL OR tenant_id = sqlc.narg('tenant_id'))
RETURNING *;

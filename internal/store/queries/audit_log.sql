-- audit_log carries tenant_id directly (one of the three tables that do; see
-- 000003_tenants.up.sql). An audit row is a record about one tenant's
-- operation, and GET /api/v1/audit-logs is readable by any authenticated
-- caller of that tenant — so an unscoped read here would hand every operator
-- the actor names, action names and target ids of every other tenant.

-- name: InsertAuditLog :exec
-- Every mutating API/CLI operation writes one of these — see AGENTS.md's
-- "every destructive operation must be journaled" rule and the Phase 7 audit
-- surface this feeds (docs/ROADMAP.md).
--
-- tenant_id is a required argument, not a nullable guard: there is no such
-- thing as a cross-tenant audit row. The one awkward case is an event that
-- happens BEFORE any tenant is known — a failed login (POST
-- /api/v1/auth/login with bad credentials, which never resolves a directory
-- entry and therefore never resolves a tenant attribute). internal/api
-- attributes those to the server's default tenant; see its auditAs doc
-- comment for why, and docs/DEFERRED.md for the residual tradeoff.
INSERT INTO audit_log (tenant_id, actor, action, target, meta)
VALUES ($1, $2, $3, $4, $5);

-- name: ListAuditLog :many
SELECT * FROM audit_log
WHERE (sqlc.narg('target')::text IS NULL OR target = sqlc.narg('target'))
  AND (sqlc.narg('tenant_id')::uuid IS NULL OR tenant_id = sqlc.narg('tenant_id'))
ORDER BY at DESC
LIMIT sqlc.arg('row_limit');

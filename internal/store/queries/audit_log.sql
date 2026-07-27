-- name: InsertAuditLog :exec
-- Every mutating API/CLI operation writes one of these — see AGENTS.md's
-- "every destructive operation must be journaled" rule and the Phase 7 audit
-- surface this feeds (docs/ROADMAP.md).
INSERT INTO audit_log (actor, action, target, meta)
VALUES ($1, $2, $3, $4);

-- name: ListAuditLog :many
SELECT * FROM audit_log
WHERE (sqlc.narg('target')::text IS NULL OR target = sqlc.narg('target'))
ORDER BY at DESC
LIMIT sqlc.arg('row_limit');

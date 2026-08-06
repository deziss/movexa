-- name: CreateConnectorConfig :one
INSERT INTO connector_config (name, scheme, config, secret_ref)
VALUES ($1, $2, $3, $4)
RETURNING *;

-- name: GetConnectorConfigByName :one
SELECT * FROM connector_config WHERE name = $1;

-- name: ListConnectorConfigs :many
SELECT * FROM connector_config ORDER BY name;

-- name: DeleteConnectorConfig :execrows
DELETE FROM connector_config WHERE name = $1;

-- name: SetConnectorConfigOAuthToken :one
-- Sets/replaces the whole oauth_token blob — the write path
-- connectors/rclonefs's configmap.Mapper.Set uses on every OAuth token
-- refresh, and movexa auth's initial-authorization path uses to store the
-- first token. Always a full replace, never a merge: rclone's own token
-- JSON is the single source of truth for these fields.
UPDATE connector_config SET oauth_token = $2 WHERE name = $1
RETURNING *;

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

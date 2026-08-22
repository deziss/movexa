-- Reverse of 000003_tenants.up.sql.
--
-- NOTE on the connector_config constraint swap below: restoring the global
-- UNIQUE (name) will FAIL, loudly, if two tenants each created a config with
-- the same name while this migration was applied. That is deliberate. The
-- alternatives are to silently drop rows (destroying data in a down
-- migration) or to leave the schema in a shape 000002 never produced; a hard
-- error that names the real problem is better than either. Resolve the
-- duplicate names by hand, then re-run.
DROP INDEX IF EXISTS audit_log_tenant_target_idx;
DROP INDEX IF EXISTS audit_log_tenant_at_idx;
DROP INDEX IF EXISTS jobs_tenant_created_idx;

ALTER TABLE connector_config DROP CONSTRAINT IF EXISTS connector_config_tenant_name_key;
ALTER TABLE connector_config ADD CONSTRAINT connector_config_name_key UNIQUE (name);

ALTER TABLE audit_log        DROP COLUMN IF EXISTS tenant_id;
ALTER TABLE connector_config DROP COLUMN IF EXISTS tenant_id;
ALTER TABLE jobs             DROP COLUMN IF EXISTS tenant_id;

DROP TABLE IF EXISTS tenants;

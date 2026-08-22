-- Multi-tenant isolation. See docs/DEFERRED.md's "Multi-tenant isolation" row
-- for why this landed as its own focused pass rather than bundled into a
-- correctness sweep.
--
-- # Which tables get a tenant_id, and which deliberately do not
--
-- Only the three tables with NO natural parent get the column: jobs,
-- connector_config, audit_log. runs / plan_items / transfer_items /
-- chunk_state / verifications are reachable ONLY through a job (runs.job_id ->
-- jobs.id, and everything below runs hangs off runs.id / transfer_items.id),
-- so their tenant is derived by joining through jobs.tenant_id at query time
-- (see internal/store/queries/*.sql).
--
-- That is a deliberate choice, not laziness: a denormalized tenant_id copy on
-- runs/plan_items/transfer_items can DRIFT out of sync with its parent the
-- moment any write path forgets to set it (and every bulk COPY loader in
-- internal/store is exactly such a path), and a drifted copy is a silent
-- cross-tenant leak that looks like working software. A join through the one
-- authoritative column cannot drift, by construction. The cost is a nested-
-- loop lookup on jobs' primary key per scoped query, which is the cheapest
-- join Postgres has.
--
-- `blocks` (the dedup index) is deliberately NOT scoped: docs/DEFERRED.md
-- records that nothing in internal/engine's transfer path calls internal/dedup
-- or blocks at all yet, so scoping it now would be unverifiable end-to-end.
-- Cross-tenant dedup (including whether a shared content-addressed index
-- leaks the existence of another tenant's data) is its own deferred design
-- question -- see the dedup row in docs/DEFERRED.md.

CREATE TABLE tenants (
    id         UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name       TEXT UNIQUE NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- The backfill tenant. Named 'default' because that is the name
-- MOVEXA_DEFAULT_TENANT_NAME defaults to (internal/api) and the name
-- `movexa --tenant` falls back to (internal/cli), so an existing
-- single-tenant deployment -- and this repo's own test fixtures, which know
-- nothing about tenants -- keep working across this migration with no
-- configuration change at all.
INSERT INTO tenants (name) VALUES ('default');

-- Added nullable first, backfilled, then constrained: adding a NOT NULL
-- column with no default to a table that already has rows (585 jobs / 225
-- audit_log rows in this repo's own dev database at the time of writing)
-- would fail outright.
ALTER TABLE jobs             ADD COLUMN tenant_id UUID REFERENCES tenants(id);
ALTER TABLE connector_config ADD COLUMN tenant_id UUID REFERENCES tenants(id);
ALTER TABLE audit_log        ADD COLUMN tenant_id UUID REFERENCES tenants(id);

UPDATE jobs             SET tenant_id = (SELECT id FROM tenants WHERE name = 'default') WHERE tenant_id IS NULL;
UPDATE connector_config SET tenant_id = (SELECT id FROM tenants WHERE name = 'default') WHERE tenant_id IS NULL;
UPDATE audit_log        SET tenant_id = (SELECT id FROM tenants WHERE name = 'default') WHERE tenant_id IS NULL;

ALTER TABLE jobs             ALTER COLUMN tenant_id SET NOT NULL;
ALTER TABLE connector_config ALTER COLUMN tenant_id SET NOT NULL;
ALTER TABLE audit_log        ALTER COLUMN tenant_id SET NOT NULL;

-- connector_config.name was globally UNIQUE. Under multi-tenancy that is both
-- a functional blocker (two tenants cannot each have a config named
-- "prod-s3") and an information leak in its own right: a unique-violation on
-- INSERT tells the caller that SOMEBODY ELSE already owns that name. Scoping
-- the constraint to the tenant fixes both. The new index also serves every
-- by-(tenant,name) lookup below.
ALTER TABLE connector_config DROP CONSTRAINT connector_config_name_key;
ALTER TABLE connector_config ADD CONSTRAINT connector_config_tenant_name_key UNIQUE (tenant_id, name);

-- Indexes matching the WHERE/ORDER BY shapes the scoped queries actually use
-- -- nothing speculative. Each composite leads with tenant_id, so it also
-- serves the bare `tenant_id = $1` lookups (including the EXISTS
-- semi-joins runs/plan_items/transfer_items/chunk_state/verifications use to
-- reach jobs.tenant_id); a separate single-column index on tenant_id would be
-- redundant with these and would only cost write throughput.
CREATE INDEX jobs_tenant_created_idx      ON jobs      (tenant_id, created_at DESC);       -- ListJobs
CREATE INDEX audit_log_tenant_at_idx      ON audit_log (tenant_id, at DESC);               -- ListAuditLog (no target filter)
CREATE INDEX audit_log_tenant_target_idx  ON audit_log (tenant_id, target, at DESC);       -- ListAuditLog (?target=)

-- Core schema: jobs, runs, plan_items, transfer_items, chunk_state, blocks,
-- verifications, connector_config, audit_log. See docs/ENGINE.md for how
-- these rows are the SAME state read for both queue-claiming and crash
-- resume — there is no separate resume subsystem.
--
-- gen_random_uuid() is built into Postgres core since v13; no extension
-- needed on Postgres 18.

CREATE TABLE jobs (
    id         UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name       TEXT NOT NULL,
    spec       JSONB NOT NULL,
    schedule   TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    created_by TEXT
);

CREATE TABLE runs (
    id            UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    job_id        UUID NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    status        TEXT NOT NULL DEFAULT 'planning'
                  CHECK (status IN ('planning','planned','running','verifying',
                                     'done','failed','cancelled','rolledback')),
    transport     TEXT,
    decision      JSONB,          -- the scored selector Decision — what `movexa plan --explain` prints.
    total_bytes   BIGINT NOT NULL DEFAULT 0,
    bytes_done    BIGINT NOT NULL DEFAULT 0,
    items_total   INT NOT NULL DEFAULT 0,
    items_done    INT NOT NULL DEFAULT 0,
    error         TEXT,
    worker_id     TEXT,           -- owning worker, for the SKIP LOCKED claim + fencing check.
    lease_expires TIMESTAMPTZ,    -- NULL until claimed; renewed every ~10s by the owning worker.
    started_at    TIMESTAMPTZ,
    finished_at   TIMESTAMPTZ
);
CREATE INDEX runs_job_id_idx ON runs (job_id);
-- The queue-claim query filters exactly this set: partial index keeps the
-- SKIP LOCKED scan cheap regardless of how many finished runs accumulate.
CREATE INDEX runs_claimable_idx ON runs (started_at NULLS FIRST)
    WHERE status IN ('planned', 'running');

CREATE TABLE plan_items (
    id       UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    run_id   UUID NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
    src_key  TEXT NOT NULL,
    dst_key  TEXT NOT NULL,
    op       TEXT NOT NULL CHECK (op IN ('create','update','skip','delete')),
    reason   TEXT NOT NULL,
    size     BIGINT NOT NULL DEFAULT 0,
    src_meta JSONB,
    dst_meta JSONB
);
CREATE INDEX plan_items_run_op_idx ON plan_items (run_id, op);

CREATE TABLE transfer_items (
    id       UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    run_id   UUID NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
    src_key  TEXT NOT NULL,
    dst_key  TEXT NOT NULL,
    size     BIGINT NOT NULL DEFAULT 0,

    mode       TEXT NOT NULL CHECK (mode IN ('whole','chunked','multipart','serverside')),
    status     TEXT NOT NULL DEFAULT 'pending'
               CHECK (status IN ('pending','active','verifying','done','failed','skipped')),
    bytes_done BIGINT NOT NULL DEFAULT 0,
    chunk_size BIGINT NOT NULL DEFAULT 0,

    algo            TEXT NOT NULL DEFAULT 'blake3',
    expected_digest BYTEA,
    actual_digest   BYTEA,

    -- The resume handle: a `.movexa-partial-<uuid>` path for local/sftp, or
    -- an S3 UploadId for multipart. See docs/adr/0002.
    dst_temp TEXT,

    attempts   INT NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX transfer_items_run_status_idx ON transfer_items (run_id, status);
-- Dedicated partial index for the SKIP LOCKED item-claim scan.
CREATE INDEX transfer_items_pending_idx ON transfer_items (run_id)
    WHERE status = 'pending';
-- Dedicated partial index for the resume reconciliation scan.
CREATE INDEX transfer_items_resume_idx ON transfer_items (run_id)
    WHERE status IN ('active', 'verifying');

-- Per-part durable state for chunked/multipart items only (whole-item
-- transfers have no chunk_state rows — resuming them just re-transfers the
-- whole item). Batched writes (see docs/ENGINE.md's Transfer section) keep
-- this off the byte-for-byte hot path.
CREATE TABLE chunk_state (
    item_id    UUID NOT NULL REFERENCES transfer_items(id) ON DELETE CASCADE,
    part_num   INT NOT NULL,
    offset_b   BIGINT NOT NULL,
    length_b   BIGINT NOT NULL,
    status     TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending','inflight','done')),
    digest     BYTEA,      -- BLAKE3 Merkle leaf for this chunk.
    etag       TEXT,       -- provider part ETag, if any (e.g. S3 UploadPart).
    flushed_at TIMESTAMPTZ,
    PRIMARY KEY (item_id, part_num)
);

-- Block-level dedup index. Phase 1: local-destination-only (see
-- docs/DEFERRED.md — cross-host dedup needs a shared, security-reviewed
-- index design).
CREATE TABLE blocks (
    hash     BYTEA PRIMARY KEY,
    length_b BIGINT NOT NULL,
    dst_ref  TEXT NOT NULL,
    refcount INT NOT NULL DEFAULT 1
);

CREATE TABLE verifications (
    id         UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    item_id    UUID NOT NULL REFERENCES transfer_items(id) ON DELETE CASCADE,
    level      TEXT NOT NULL CHECK (level IN ('L0','L1','L2','L3')),
    ok         BOOLEAN NOT NULL,
    method     TEXT NOT NULL,
    bad_chunks INT[],
    expected   TEXT,
    actual     TEXT,
    detail     TEXT,
    checked_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX verifications_item_idx ON verifications (item_id);

-- Named, reusable connector configurations. config carries non-secret
-- parameters (endpoint, region, path_style, ...); secret_ref is a REFERENCE
-- (see pkg/connector.SecretRef) — this table never stores a literal secret.
CREATE TABLE connector_config (
    id         UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name       TEXT NOT NULL UNIQUE,
    scheme     TEXT NOT NULL,
    config     JSONB NOT NULL DEFAULT '{}'::jsonb,
    secret_ref TEXT
);

CREATE TABLE audit_log (
    id     BIGSERIAL PRIMARY KEY,
    actor  TEXT NOT NULL,
    action TEXT NOT NULL,
    target TEXT,
    meta   JSONB,
    at     TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX audit_log_at_idx ON audit_log (at DESC);

# Roadmap

Phases are additive — later phases never require reworking the `pkg/connector` / `pkg/transport` contracts frozen in Phase 1. See [docs/adr/](docs/adr/) for the reasoning behind that guarantee and [docs/DEFERRED.md](docs/DEFERRED.md) for specific deferred sub-features and why.

## Phase 1 — Core engine + 3 connectors (this build)

- [x] Engine: Discover → Plan → Transfer → Verify → Resume → Rollback
- [x] Postgres-backed job/run/checkpoint state (`FOR UPDATE SKIP LOCKED` queue)
- [x] Chunked parallel transfer with adaptive chunk sizing + BLAKE3 Merkle verify
- [x] Crash-safe resume (destination-authoritative reconciliation)
- [x] Connectors: `file://`, `sftp://`, `s3://`
- [x] Transports: stream, multipart, server-side copy, croc (WAN seam)
- [ ] rsync (LAN accelerator) — deferred to Phase 2; `sftp://` is fully functional today via `stream`, just without the LAN delta-transfer speedup
- [x] CLI (cobra): plan/run/resume/verify/status/ls/cp/cancel/connectors/serve/worker/gc
- [x] REST API (chi) + SSE live progress
- [x] Web UI stub (jobs list, run detail, live progress)
- [x] `local_stack` integration (Postgres/Redis/MinIO/NATS)

## Phase 2 — Network

- [ ] SMB, NFS, WebDAV, FTP connectors
- [ ] croc promoted from WAN-seam to fully tuned primary WAN transport
- [ ] rsync transport (LAN accelerator for `sftp://`, shelled out per AGENTS.md's licensing note) — implement, then tune delta-xfer and bandwidth-aware chunk sizing
- [ ] HCL job-spec adapter (alongside YAML) into the existing `JobSpec` struct

## Phase 3 — Cloud

- [ ] Azure Blob, GCS, Google Drive, Dropbox, OneDrive connectors (rclone backends behind `pkg/connector`)
- [ ] Cross-cloud server-side copy where the provider supports it

## Phase 4 — Containers

- [ ] Docker volume connector
- [ ] Kubernetes PVC connector (via CSI snapshot where available)
- [ ] OCI image / registry-to-registry migration

## Phase 5 — Virtualization

- [ ] VMware, Proxmox, Hyper-V, KVM, VirtualBox connectors (disk image + metadata)

## Phase 6 — Databases

- [ ] MySQL, PostgreSQL, MongoDB, Redis, Elasticsearch connectors (logical dump/restore first; CDC-based live migration later)

## Phase 7 — Enterprise

- [ ] RBAC (roles wired through the existing `RequireRole` middleware seam)
- [ ] LDAP / SAML / OIDC (behind the existing auth-stub seam)
- [ ] High availability, multi-node distributed workers (queue already SKIP-LOCKED multi-worker safe)
- [ ] Multi-tenant isolation
- [ ] API gateway, webhooks, notifications
- [ ] Temporal swap-in behind the existing `Queue` interface
- [ ] Full audit log surface (schema already in place from Phase 1)

## Longer-term / exploratory

- AI migration advisor (transport/chunk-size/parallelism recommendation) — the scored transport selector already persists its decision + reason, giving this a data source from day one.
- Cross-host content-addressed dedup, once local dedup itself is wired into the transfer path (`internal/dedup`'s FastCDC chunker exists and is tested; nothing calls it yet — see docs/DEFERRED.md).
- E2E client-side encryption envelope (AES-256-GCM / ChaCha20) — crypto package stub exists, not wired into the transfer path yet.

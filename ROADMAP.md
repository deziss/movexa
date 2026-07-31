# Roadmap

Phases are additive — later phases never require reworking the `pkg/connector` / `pkg/transport` contracts frozen in Phase 1. See [docs/adr/](docs/adr/) for the reasoning behind that guarantee and [docs/DEFERRED.md](docs/DEFERRED.md) for specific deferred sub-features and why.

## Phase 1 — Core engine + 3 connectors (this build)

- [x] Engine: Discover → Plan → Transfer → Verify → Resume → Rollback
- [x] Postgres-backed job/run/checkpoint state (`FOR UPDATE SKIP LOCKED` queue)
- [x] Chunked parallel transfer with adaptive chunk sizing + BLAKE3 Merkle verify
- [x] Crash-safe resume (destination-authoritative reconciliation)
- [x] Connectors: `file://`, `sftp://`, `s3://`
- [x] Transports: stream, multipart, server-side copy, croc (WAN seam)
- [x] rsync (LAN accelerator) — landed in Phase 2 (see below); `sftp://` was, and remains, fully functional via `stream` without it
- [x] CLI (cobra): plan/run/resume/verify/status/ls/cp/cancel/connectors/serve/worker/gc
- [x] REST API (chi) + SSE live progress
- [x] Web UI stub (jobs list, run detail, live progress)
- [x] `local_stack` integration (Postgres/Redis/MinIO/NATS)

## Phase 2 — Network

- [x] SMB, WebDAV, FTP connectors
- [x] NFS connector — code complete, real (skip-if-unreachable) test suite; live end-to-end verification against a genuinely NFSv3-speaking server is an open gap (no viable v3 test host during this pass) — see docs/DEFERRED.md
- [x] croc hardened: retry/backoff with exponential delay, relay-subprocess death detection, disk-polled progress reporting (SpeedBps/Retries now populated); still one-process-holds-both-ends only — see `transports/croc`'s package doc comment and docs/DEFERRED.md for the genuinely-cross-network shape that needs a CLI/job-spec change
- [x] rsync transport (LAN accelerator for `sftp://`, shelled out per AGENTS.md's licensing note) — reachable only via an explicit `transport: rsync` pin, never auto-selected (the selector can't see per-session facts like SFTP key-vs-password auth that determine rsync's viability)
- [x] HCL job-spec adapter (alongside YAML) into the existing `JobSpec` struct — `internal/spec.LoadHCL`/`DecodeHCL`, with `Load` dispatching by `.hcl` extension; REST API `POST /jobs` still YAML/JSON-only (see docs/DEFERRED.md)
- [x] Dashboard UI overhaul: persistent sidebar shell, global + per-form advanced-mode toggle, drag-and-drop (source-folder drop, filter-list reorder, visual job composer, endpoint-browser drag-to-prefill), `/runs` index page, run pipeline stepper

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

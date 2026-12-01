# Roadmap

Phases are additive — later phases never require reworking the `pkg/connector` / `pkg/transport` contracts frozen in Phase 1. See [docs/adr/](docs/adr/) for the reasoning behind that guarantee and [docs/DEFERRED.md](docs/DEFERRED.md) for specific deferred sub-features and why.

## Phase 1 — Core engine + 3 connectors (this build)

- [x] Engine: Discover → Plan → Transfer → Verify → Resume. (Rollback was listed here as a sixth stage and does not exist — see "Corrected claims".)
- [x] Postgres-backed job/run/checkpoint state (`FOR UPDATE SKIP LOCKED` queue)
- [x] Chunked parallel transfer with adaptive chunk sizing + BLAKE3 Merkle verify
- [x] Crash-safe resume (destination-authoritative reconciliation)
- [x] Connectors: `file://`, `sftp://`, `s3://`
- [x] Transports: stream, multipart, server-side copy, croc (WAN seam)
- [x] rsync (LAN accelerator) — landed in Phase 2 (see below); `sftp://` was, and remains, fully functional via `stream` without it
- [x] CLI (cobra): plan/run/resume/verify/status/ls/cp/cancel/connectors/serve/worker/gc
- [x] REST API + SSE live progress — on the standard library's `net/http.ServeMux` (Go 1.22 method+wildcard patterns), not chi: chi was specced as "already in go.mod" and never was. `internal/api`'s package doc records this; the contract is now in `api/openapi.yaml` (see Phase 2)
- [x] Web UI stub (jobs list, run detail, live progress)
- [x] `local_stack` integration (Postgres/Redis/MinIO/NATS)

## Phase 2 — Network

- [x] SMB, WebDAV, FTP connectors
- [x] NFS connector — code complete, real (skip-if-unreachable) test suite; live end-to-end verification against a genuinely NFSv3-speaking server is an open gap (no viable v3 test host during this pass) — see docs/DEFERRED.md
- [x] croc hardened: retry/backoff with exponential delay, relay-subprocess death detection, disk-polled progress reporting (SpeedBps/Retries now populated); still one-process-holds-both-ends only — see `transports/croc`'s package doc comment and docs/DEFERRED.md for the genuinely-cross-network shape that needs a CLI/job-spec change
- [x] rsync transport (LAN accelerator for `sftp://`, shelled out per AGENTS.md's licensing note) — reachable only via an explicit `transport: rsync` pin, never auto-selected (the selector can't see per-session facts like SFTP key-vs-password auth that determine rsync's viability)
- [x] HCL job-spec adapter (alongside YAML) into the existing `JobSpec` struct — `internal/spec.LoadHCL`/`DecodeHCL`, with `Load` dispatching by `.hcl` extension, and `POST`/`PUT /api/v1/jobs/{id}` accepting an HCL body via `Content-Type: application/hcl`. Pinned by `internal/api`'s HCL parity tests: an HCL body and the equivalent YAML body produce a byte-identical `JobSpec`, and an HCL body sent as `application/json` is rejected as invalid JSON rather than sniffed.
- [x] **`api/openapi.yaml`** — OpenAPI 3.1 contract for every route `internal/api` registers, served unauthenticated at `GET /api/v1/openapi.yaml` so a client can codegen against a live deployment. Enforced rather than decorative: `internal/api.TestOpenAPICoversEveryRegisteredRoute` inventories the router's registered patterns by parsing its source (`net/http.ServeMux` has no `Walk`) and fails on drift in either direction, and `TestOpenAPIAuthRequirementsMatchRouter` fails if a route documented as unauthenticated is in fact wrapped in `Auth`.
- [x] Dashboard UI overhaul: persistent sidebar shell, global + per-form advanced-mode toggle, drag-and-drop (source-folder drop, filter-list reorder, visual job composer, endpoint-browser drag-to-prefill), `/runs` index page, run pipeline stepper

## Phase 3 — Cloud

- [x] `connectors/rclonefs`: shared adapter wrapping any rclone `fs.Fs` behind `pkg/connector.Session`/`Writer`/`Copier` — one adapter, five thin connectors, each backend imported directly (never `backend/all`)
- [x] Azure Blob, GCS connectors — key-based auth, tested against real emulators (Azurite, fake-gcs-server)
- [x] Google Drive, Dropbox, OneDrive connectors — OAuth via `movexa auth` (shells out to the real `rclone authorize`, arm's-length subprocess like croc/rsync); code-complete and DB-round-trip-tested, but no open-source emulator exists for any of the three, so live end-to-end verification against a real authorized account is an open gap — see docs/DEFERRED.md
- [x] `connector_config` (dormant since Phase 1) finally wired up: `movexa connectors config add/list/get/rm` CLI + matching REST endpoints, plus a new `oauth_token` column for OAuth connectors' live-refreshing token state
- [x] Same-provider server-side copy (Azure Blob Copy Blob, GCS object copy, Drive/Dropbox/OneDrive copy APIs) — picked up by the existing `internal/selector`/`transports/servercopy` with zero code changes, confirmed real for Azure Blob and GCS via `connector.Copier` round-trip tests. "Cross-cloud" copy (different providers) is never a free operation anywhere — that's a normal read+write transfer, not server-side, and gets no special casing

## Phase 4 — Containers

- [x] Docker volume connector (`docker://`) — helper container mount over Docker Engine API, whole-item tar streaming, unit-tested against live daemon
- [x] Kubernetes PVC connector (`pvc://`) — helper pod mount over `k8s.io/client-go` with exec & tar streaming, unit-tested
- [x] OCI image / registry-to-registry migration (`oci://`) — tarball bridge over `google/go-containerregistry`, whole-image streaming, cross-repository blob mounting

## Phase 5 — Virtualization

- [x] QEMU / KVM connector (`qemu://`) — disk image format inspection (.qcow2, .vmdk, .raw, .vhd), ranged reads & positional writes, unit-tested
- [x] Proxmox VE connector (`proxmox://`) — PVE REST API integration, VM config discovery & migration, TLS & token secret auth, unit-tested. VM disk data migration is out of scope — see `docs/DEFERRED.md`.
- [x] VMware / vSphere connector (`vmware://`) — vSphere REST datastore API integration, .vmdk / .ovf VM disk migration, unit-tested

## Phase 6 — Databases

- [x] PostgreSQL connector (`postgres://`) — schema & table discovery, SQL/pg_dump data streaming, unit-tested
- [x] MySQL / MariaDB connector (`mysql://`) — information_schema table discovery, mysqldump streaming, unit-tested
- [x] MongoDB connector (`mongodb://`) — collection discovery, BSON document streaming, unit-tested
- [x] Redis connector (`redis://`) — SCAN key discovery, DUMP/RESTORE protocol streaming, unit-tested
- [x] Elasticsearch connector (`elasticsearch://`) — index discovery, NDJSON document bulk streaming, unit-tested

## Phase 7 — Enterprise

- [x] RBAC (roles enforced via `RequireRole` middleware on mutating routes)
- [x] Full audit log surface (`movexa audit` CLI command + `GET /api/v1/audit-logs` REST endpoint)
- [x] AI Migration Advisor (`movexa advise <job.yaml>` CLI command — recommends transport, chunking, concurrency, and network profile)
- [x] Webhooks & Event Notifications (`internal/webhook` dispatcher delivering signed HMAC-SHA256 HTTP POST notifications for `run.started`, `run.completed`, `run.failed`, `run.cancelled`)
- [x] High availability, multi-node distributed workers (`internal/worker` multi-host claim loop over `SKIP LOCKED` with heartbeat lease fencing)
- [x] OIDC (`internal/auth/oidc.go`) — JWKS-verified RS/PS/ES ID tokens with issuer/audience/expiry checks, bounded key-rotation refresh, and configurable group→role mapping. Neither OIDC nor LDAP can grant `admin`; see the package doc.
- [x] LDAP (`internal/auth/ldap.go`) — bind-as-the-user directory auth with group→role mapping, exposed via `POST /api/v1/auth/login` minting a token the existing JWT path verifies
- [x] SAML (`internal/auth/saml.go`, routes in `internal/api/handlers_saml.go`) — SP metadata, signed AuthnRequests, and XML-DSig-verified Response/Assertion parsing over `crewjam/saml` + `goxmldsig`, with a SHA-256-or-better algorithm allow-list, single-use `InResponseTo` replay protection, and mandatory audience + bearer-confirmation binding. The earlier "cannot be verified offline" call was wrong: `internal/auth/saml_test.go` runs an in-process IdP (self-signed cert from `crypto/x509`, assertions signed with `goxmldsig`) and includes six XML-Signature-Wrapping scenarios plus a control case. `GET /api/v1/auth/saml/metadata`, `GET .../login`, and `POST .../acs` are registered and tested end-to-end, including tenant resolution via the signed AttributeStatement.
- [x] Multi-tenant isolation — `tenants` table + `tenant_id` on `jobs`/`connector_config`/`audit_log`, join-through-`jobs.tenant_id` for everything below a job, a fail-closed `store.Scope` on every scoped query, `--tenant`/`movexa tenants`, and OIDC/LDAP/SAML tenant claims. Two named residual gaps (cross-tenant connector-config resolution at connector-open time; pre-auth audit rows filed under the default tenant) — see `docs/DEFERRED.md`

## Shipping

- [x] GoReleaser pipeline (`.goreleaser.yaml` + `.github/workflows/release.yml`): linux/darwin/windows × amd64/arm64 for both `movexa` and `movexad`, distroless image at `ghcr.io/deziss/movexa`, GitHub Release with `checksums.txt`. Pushing a `v*` tag is the entire release.
- [x] Offline image archive attached to each release (`movexa_<ver>_linux-amd64.tar` + SHA-256s), exported from the published image rather than rebuilt — for hosts that cannot reach a registry.
- [x] [CHANGELOG.md](CHANGELOG.md) as the human-curated release history.
- [ ] Image published for `linux/arm64` too. Today only amd64 is built, which is also why the offline archive is amd64-only; it needs a buildx multi-platform matrix (the GoReleaser `dockers` block currently forces one platform).

## Longer-term / exploratory

- AI migration advisor (transport/chunk-size/parallelism recommendation) — the scored transport selector already persists its decision + reason, giving this a data source from day one.
- [ ] Cross-host content-addressed dedup — **was checked off here; it should not have been.** `internal/dedup/service.go` (FastCDC stream chunking + BLAKE3 hashing against the central `blocks` index) is real, tested, and reachable as a library, and the `blocks` table exists — but nothing in the transfer path calls either, so `options.dedup` had no effect. It now fails validation instead of silently doing nothing (`internal/spec/unwired.go`); see `docs/DEFERRED.md`'s dedup row for why wiring it is its own pass.
- [x] E2E client-side encryption (`internal/crypto`) — envelope encryption (random per-run DEK wrapped under a KEK secret reference, AES-256-GCM or ChaCha20-Poly1305), 1 MiB framed AEAD with a reuse-safe deterministic nonce, planned and stored in ciphertext units. Wired through Plan/Transfer/Verify/Resume/Repair; see `internal/engine/crypto.go` for the integration and its doc comment for why verification needs no key.
  - **KEK loss is permanent data loss, by design.** Movexa never sees or stores the KEK (it is a `env:`/`file:`/`vault:` reference resolved at run time), holds no copy, and has no escrow. A run whose KEK is gone cannot be decrypted by anyone. `movexa plan` and `movexa status` say a run is encrypted so the state is at least visible.
  - Incompatible with `internal/dedup`: dedup keys blocks by plaintext content hash, so dedup and encryption are mutually exclusive for one job. `options.dedup` is refused today either way; whoever wires it must keep the combination refused.

### Corrected claims

Three rows this file previously asserted as done were not, and were removed rather than left ambiguous. Recording them here so the corrections are not undone again:

- **Rollback / `--atomic` was never implemented.** This file listed it as the engine's sixth stage, `docs/ENGINE.md` described an "inverse journal" (`AbortMultipartUpload`, delete-created-partials, `Snapshotter.Rollback`), README drew it in the pipeline diagram, and README's `cancel` row promised "rollback if `--atomic`". None of it existed: `internal/engine` has no `Rollback` method, no Abort-on-abort path, and `internal/cli/cancel.go` has no `--atomic` flag at all. The only honest artefacts were `connectors/s3`'s `AbortUpload` (used by resume to discard a reaped upload) and `connectors/local`'s staging-file cleanup. A user who set `--atomic` on `movexa run` got an explicit error ("--atomic requires internal/engine rollback, not yet implemented") — which is exactly why the surrounding docs were worse than the code: the flag failed loudly, the documentation did not. `options.atomic` is now refused at spec validation like the other unimplemented options, and the diagrams show a five-stage pipeline.

- **Temporal swap-in** (`internal/queue/temporal.go`) was deleted. It was not an adapter over Temporal: it hand-rolled `net/http` POSTs to `/api/v1/namespaces/…/task-queues/…/poll` and `…/runs/…/heartbeat`, paths the Temporal Frontend does not serve (its data plane is gRPC `PollWorkflowTaskQueue`; heartbeats are reported by an SDK activity worker, not polled by a task consumer). It also decoded Temporal's response straight into `db.Run`, a Movexa row type, and silently fell back to the Postgres queue on every error — so it could not fail loudly even when pointed at a real server. Its companion `MOVEXA_TEMPORAL_*` config keys and the `docker-compose.override.yml` entry went with it; a real backend brings them back. The `Queue` interface it claimed to implement is unchanged, which is the property that made the claim plausible.
- **`api/openapi.yaml`** was written, after this row was first filed. It is now served at `GET /api/v1/openapi.yaml` and enforced by a drift test, so this correction can no longer be undone by omission.

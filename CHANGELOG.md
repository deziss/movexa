# Changelog

Notable changes to Movexa, per released version. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses
[semantic versioning](https://semver.org/spec/v2.0.0.html).

Release process: push a signed `v*` tag. `.github/workflows/release.yml` runs
GoReleaser, which builds the binaries, publishes `ghcr.io/deziss/movexa`, and
creates the GitHub Release; a second job attaches the offline image archive.
The release body is generated from the commit log by GoReleaser — this file is
the human-curated version of the same history, so it says what changed *for a
user*, not which commits happened.

## [Unreleased]

## [1.1.0] - 2026-12-30

### Added

- **MCP endpoint at `POST /mcp`** for agent hosts (Streamable HTTP, stateless,
  JSON answers, built on the official Go SDK). Off unless `MOVEXA_API_TOKEN`
  is set; the key goes in `Authorization: Bearer`, and a key in the query
  string is refused on this route. Tools go through the REST routes with the
  same credential, so roles and tenant rules are the REST ones. Read tools:
  `list_jobs`, `list_runs`, `list_run_items`, `get_run_verify`,
  `list_connectors`, `list_connector_configs` (secrets masked), and
  `list_audit_logs`. Write tools (`plan_job`, `start_run`, `cancel_run`,
  `resume_run`) appear only when `MOVEXA_MCP_ALLOW_WRITES=true`.

  Plans come back with at most 50 of their items, and with complete counts.

### Fixed

- `docker-compose.yml` starts again: `minio/minio` is gone from Docker Hub, so
  it now uses the maintained build `cgr.dev/chainguard/minio`.

## [1.0.0] - 2026-12-01

First tagged release. Everything below is what the first release contains;
`Unreleased` collects changes since it.

### Added

- **Five-stage engine** — Discover → Plan → Transfer → Verify → Resume, with
  every stage transition persisted as Postgres rows. Resume reconciles against
  the *destination* (S3 `ListParts`, or a re-hashed local partial), so a
  `kill -9` mid-transfer resumes correctly rather than re-copying or corrupting.
  The kill-9 case is an end-to-end test, not a claim.
- **Chunked parallel transfer** with adaptive chunk sizing and BLAKE3 Merkle-tree
  verification; `movexa verify --level L0..L3 --repair`.
- **22 connectors** behind one frozen `pkg/connector` contract: `file://`,
  `sftp://`, `s3://`, `smb://`, `webdav(s)://`, `ftp(s)://`, `nfs://`,
  `azureblob://`, `gcs://`, `drive://`, `dropbox://`, `onedrive://`, `oci://`,
  `docker://`, `pvc://`, `qemu://`/`kvm://`, `proxmox://`, `vmware://`,
  `postgres://`, `mysql://`/`mariadb://`, `mongodb://`, `redis(s)://`,
  `elasticsearch://`/`es://`.
- **Five transports** selected automatically (`internal/selector`): stream,
  multipart, server-side copy, rsync (explicit pin only), croc (WAN seam).
- **End-to-end encryption** — envelope encryption with a random per-run DEK
  wrapped under a KEK *reference* (`env:`/`file:`/`vault:`), AES-256-GCM or
  ChaCha20-Poly1305. Verification needs no key, so a worker can audit runs it
  cannot read. Losing the KEK is unrecoverable by design.
- **Three surfaces over one engine** — cobra CLI, REST API + SSE progress, and a
  web dashboard; plus `movexa audit`, Prometheus metrics on the worker's own
  `--metrics-addr`, and an OpenAPI 3.1 contract served at
  `GET /api/v1/openapi.yaml` and drift-tested against the real router.
- **Job specs in YAML or HCL**, decoded into one `JobSpec`; the API accepts HCL
  bodies by `Content-Type`.
- **Auth**: RBAC + audit log, OIDC, LDAP and SAML (XML-DSig verified, with
  wrapping-attack and replay tests), and tenant-scoped isolation.
- **Horizontal scale-out** via `movexa worker` and a Postgres `SKIP LOCKED`
  claim loop with heartbeat lease fencing — multiple hosts, no extra queue
  infrastructure.
- **Releases**: linux/darwin/windows × amd64/arm64 binaries, multi-stage
  distroless image at `ghcr.io/deziss/movexa` (linux/amd64), and an offline
  `docker load` archive + SHA-256 checksums attached to each GitHub Release.
  `movexa version` reports the tag it was built from — the stamp targets
  `internal/cli.version`, which is where the variables actually live; an earlier
  `-X main.version` spelling silently no-oped and every released binary reported
  `dev`.

### Fixed

- `cmd/movexa/main.go` and `cmd/movexad/main.go` were never in the repository:
  the un-anchored `movexa`/`movexad` patterns in `.gitignore` matched those two
  *directories* at any depth, so the entrypoints existed on every dev machine
  and nowhere else. `go build ./...` in CI and every GoReleaser build failed as
  a result. The patterns are now anchored to the repo root.

### Known gaps

Documented rather than hidden; see [docs/DEFERRED.md](docs/DEFERRED.md) for the
full list and [ROADMAP.md](ROADMAP.md#corrected-claims) for how each was found.

- **No whole-job rollback.** A failed or cancelled run leaves its committed
  items at the destination. `--atomic`/`options.atomic` is refused at
  validation; `movexa gc` is a stub. Per-item commits are atomic, so no file is
  ever half-written at its final path.
- **No dedup, no compression.** `internal/dedup` (FastCDC + BLAKE3) exists and
  is tested but is not in the transfer path, and the `blocks` table has no data
  plane to read bytes back from. `options.dedup`/`options.compression` are
  refused rather than silently ignored.
- **Unverified against real services**: NFSv3 live servers, and
  Drive/Dropbox/OneDrive against genuinely authorized accounts (no open-source
  emulator exists). Code-complete and unit-tested; the live round-trip is open.
- `mongodb+srv://` is not registered, so Atlas-style URIs do not resolve.
- `proxmox://` migrates VM *config* only, not disk data.
- `croc` transfer is one-process-holds-both-ends; genuinely cross-network
  two-sided WAN transfer needs a `send`/`receive` CLI shape that does not exist.

[1.1.0]: https://github.com/deziss/movexa/releases/tag/v1.1.0
[1.0.0]: https://github.com/deziss/movexa/releases/tag/v1.0.0

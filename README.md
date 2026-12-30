# Movexa

![CI](https://github.com/deziss/movexa/actions/workflows/ci.yml/badge.svg)
![Release](https://img.shields.io/github/v/release/deziss/movexa)
![Images](https://img.shields.io/badge/ghcr.io-deziss%2Fmovexa-2496ED?logo=docker&logoColor=white)
![Go](https://img.shields.io/badge/Go-1.26-00ADD8?logo=go&logoColor=white)
![License](https://img.shields.io/badge/License-AGPL--3.0-blue)

**Migrate anything → anywhere → securely.**

Movexa is a universal migration orchestrator — a planning + transfer engine that sits *above* mature point tools (rclone, croc, rsync) instead of replacing them. Give it a source, a destination, and a policy; it discovers what needs to move, picks the right transport, transfers with resumable checkpoints, and verifies with Merkle-tree checksums. Think **Terraform for data migrations**: `movexa plan` is a dry-run diff, `movexa run` applies it.

Local disks, remote hosts over SSH, S3-compatible object stores, SMB/CIFS shares, WebDAV, FTP, NFS exports, Azure Blob/GCS/Google Drive/Dropbox/OneDrive, OCI registries, Docker volumes and Kubernetes PVCs, QEMU/KVM/Proxmox/vSphere disks, and PostgreSQL/MySQL/MongoDB/Redis/Elasticsearch are all supported today — see the [connector matrix](#connector-matrix) for what each one does and [ROADMAP.md](ROADMAP.md) for what is deliberately not built.

A run that fails or is cancelled leaves its already-committed items at the destination: there is no whole-job rollback (`--atomic` is refused, and `movexa cancel` only stops the run). Per *item* commits are atomic, so no file is ever half-written. See [docs/ENGINE.md](docs/ENGINE.md#stages).

## Get Movexa

| Want | Use |
|---|---|
| A binary | Assets on the [latest release](https://github.com/deziss/movexa/releases/latest): `movexa` (CLI) and `movexad` (API server + worker) for linux/darwin/windows × amd64/arm64, each with `checksums.txt`. |
| The container image | `docker run ghcr.io/deziss/movexa:v1.0.0` — public, no `docker login` needed. `:latest` also exists; pin the version tag in production. |
| An air-gapped host | The same release attaches `movexa_<version>_linux-amd64.tar` + checksums — `sha256sum -c`, then `docker load -i`. |

Pin the version rather than `:latest`: `latest` moves under a running node, which makes it impossible to tell from the node which build it is.

## Why

Point tools are excellent at one job each: rclone moves bytes to cloud backends, croc does secure ad-hoc P2P transfer, rsync does efficient POSIX sync. None of them *plan*, verify content end-to-end with a repairable Merkle tree, resume a killed multipart upload by reconciling against the real destination state, or expose the same job as a CLI command, a REST API call, and a live dashboard. Movexa is the orchestration layer that was missing — it calls into the same transports under the hood rather than reinventing them.

## How it works

```mermaid
flowchart LR
    subgraph Engine["Engine — one Run per execution"]
        direction LR
        D[Discover] --> P[Plan] --> T[Transfer] --> V[Verify]
        T -.crash.-> RS[Resume]
        RS --> T
    end
    Src[(Source\nfile / sftp / s3 / smb\nwebdav / ftp / nfs / cloud)] --> D
    T --> Dst[(Destination\nfile / sftp / s3 / smb\nwebdav / ftp / nfs / cloud)]
    Sel{{Transport\nselector}} -.chooses.-> T
    Store[(Postgres\nruns · items · chunks)] <-.state.-> Engine
```

Every stage transition is a row write in the same Postgres store as the job queue — so **resume is "re-read the rows,"** not a separate subsystem. The destination is always treated as the source of truth on resume (S3 `ListParts`, or a re-hashed local partial file); Postgres is a reconciled hint, never trusted blindly. See [docs/ENGINE.md](docs/ENGINE.md) for the full resume/verify design.

Source and destination connectors are a small, frozen interface (`pkg/connector`) that a compile-time registry wires up — no dynamic `.so` loading, one static binary. See [docs/CONNECTOR_GUIDE.md](docs/CONNECTOR_GUIDE.md) to add a new one.

## Quickstart

### Option A — join the shared `local_stack` (recommended if you already run it)

```bash
# in your local_stack checkout:
docker compose --profile messaging up -d      # postgres, redis, minio, nats

# in this repo:
task stack-up                                  # builds + starts movexad, joined to local_stack_backend
docker compose exec movexad movexa config init
docker compose exec movexad movexa connectors  # → file, sftp, s3, smb, webdav, ftp, nfs with capability matrix
```

### Option B — standalone (bundled Postgres + MinIO, no local_stack required)

```bash
docker compose -f docker-compose.yml up -d --build
docker compose exec movexad movexa connectors
```

### Run your first migration

```yaml
# job.yaml
version: "1"
name: demo
source: { uri: "file:///tmp/seed" }
dest:   { uri: "file:///tmp/dst" }
mode: oneshot
verify: { mode: checksum, hash: blake3 }
```

```bash
movexa plan job.yaml         # dry-run: what would move, and why this transport
movexa run  job.yaml --watch # do it
movexa verify --last         # re-check content + metadata
```

Job specs can also be written in HCL — `movexa plan job.hcl` / `movexa run job.hcl` dispatch automatically on a `.hcl` extension, decoding into the exact same job spec as YAML (see `internal/spec/hcl.go`). The REST API's `POST /jobs` still accepts YAML/JSON bodies only.

### Encrypting what lands at the destination

Add an `encryption` block and Movexa encrypts every byte before it leaves — the destination holds ciphertext, and the plaintext is recoverable only with your key:

```yaml
version: "1"
name: secret-move
source: { uri: "file:///srv/private" }
dest:   { uri: "s3://backup/private" }
mode: oneshot
encryption:
  enabled: true
  kek: env:MOVEXA_KEK     # required; a secret *reference*, never the key itself
  # cipher: chacha20-poly1305  # optional; default aes-256-gcm
```

`kek` is a reference in the same grammar connectors use for credentials (`env:`, `file:`, `vault:`), so the key never enters the jobs table, the plan output, or a log. `aes-256-gcm` is the default because AES-NI makes it faster than the alternative; choose `chacha20-poly1305` on hardware without AES-NI.

What that means operationally:

- **Lose the KEK and the data is gone.** Movexa never sees it, stores no copy, and offers no escrow or re-key path — re-keying would strand ciphertext already written. `movexa plan` and `movexa status` print that a job is encrypted so the state is visible.
- Workers can **verify** an encrypted run without being able to read it: stored digests are over ciphertext, so integrity checks need no key. Put the KEK on the machine that plans and transfers, not on every box that audits.
- `transports/servercopy` and `transports/rsync` move bytes without reading them, so they cannot encrypt. The selector never picks servercopy for an encrypting job, and pinning either one is a hard error rather than a silent plaintext copy.
- Sizes are reported in the unit you'd expect where you'd expect them: the plan lists your file sizes, progress counts the bytes actually written (~0.003% larger, which `movexa plan` states separately).

## CLI reference

| Command | Purpose |
|---|---|
| `movexa plan <spec.yaml>` | Discover + diff + select transport; print the plan. No data moves. |
| `movexa run <spec.yaml>` | Execute a plan. `--detach --parallelism --bwlimit --transport --watch` |
| `movexa resume <run-id\|--last>` | Reconcile against the real destination and continue a killed run. |
| `movexa verify <run-id>` | `--level L0..L3 --algo blake3\|sha256 --repair` |
| `movexa status [run-id]` | Live SSE progress table. |
| `movexa ls <uri>` / `cp <src> <dst>` | Ad-hoc listing / one-off copy. |
| `movexa cancel <run-id>` | Cooperative cancel (marks the run cancelled; already-committed items stay — there is no rollback). |
| `movexa connectors` / `transports` | Capability matrices. |
| `movexa connectors config add/list/get/rm` | Manage named, reusable connector configs (the `connector_config` table) — required for `drive://`/`dropbox://`/`onedrive://`, optional elsewhere. |
| `movexa auth <provider> <config-name>` | Authorize an OAuth-based cloud connector by shelling out to the real `rclone authorize`; saves the resulting token into that connector config. |
| `movexa serve` | REST API + embedded worker. |
| `movexa worker` | Standalone pull-only worker (horizontal scale-out). `--metrics-addr :9102` exposes Prometheus counters on its own port — a worker has no API server to attach `GET /metrics` to. |
| `movexa audit` | Query audit log entries for mutating operations (`--target`, `--limit`, `--json`). |
| `movexa advise <job.yaml>` | AI Migration Advisor: analyze job spec & recommend optimal transport, chunking, and concurrency (`--json`). |
| `movexa gc` | Sweep abandoned partials / multipart uploads. |

Full flag reference: `movexa <command> --help`.

## Connector matrix

| Scheme | Status | Transports used |
|---|---|---|
| `file://` | ✅ | stream, same-machine copy-on-write clone (Linux `FICLONE`, macOS `clonefile`; byte copy elsewhere or on any failure) |
| `sftp://` | ✅ | stream; `rsync` shells out to the real `rsync` binary as a LAN accelerator, reachable only via an explicit `transport: rsync` pin (never auto-selected — see `internal/selector`) |
| `s3://` | ✅ | multipart, server-side copy |
| `smb://` | ✅ | stream |
| `webdav://` / `webdavs://` | ✅ | stream, server-side copy (native WebDAV `COPY`) |
| `ftp://` / `ftps://` | ✅ | stream (one data connection at a time, per the FTP protocol — see `connectors/ftp`) |
| `nfs://` | ✅ code-complete | stream — live end-to-end verification against a real NFSv3 server is an open gap, see docs/DEFERRED.md |
| `azureblob://` | ✅ | stream, server-side copy (Copy Blob) — tested against Azurite |
| `gcs://` | ✅ | stream, server-side copy — tested against fake-gcs-server |
| `drive://` / `dropbox://` / `onedrive://` | ✅ code-complete | stream, server-side copy — OAuth via `movexa auth <provider> <config-name>` (shells out to the real `rclone authorize`, see `internal/cli/auth.go`); no open-source emulator exists for any of the three, so live end-to-end verification against a real authorized account is an open gap, see docs/DEFERRED.md |
| `docker://` | ✅ | stream — helper container mount over Docker Engine API (`github.com/moby/moby/client`) |
| `pvc://` | ✅ | stream — helper pod mount over Kubernetes API (`k8s.io/client-go`) |
| `qemu://` / `kvm://` | ✅ | stream, ranged read/write — QEMU/KVM disk image migration (.qcow2, .vmdk, .raw) |
| `proxmox://` | ✅ | stream — Proxmox VE REST API **VM config** migration. VM disk data is out of scope (needs `vzdump`); no `Deleter`. See docs/DEFERRED.md |
| `vmware://` | ✅ code-complete | stream, ranged read — ESXi/vSphere datastore file migration over the datastore-browser HTTP endpoint. No `Deleter`; live verification against a real host (folder-index format, Range support) is an open gap — see docs/DEFERRED.md |
| `oci://` | ✅ | stream — OCI image / registry-to-registry migration over `google/go-containerregistry`, with cross-repository blob mounting |
| `postgres://` / `postgresql://` | ✅ | stream — PostgreSQL schema & table data migration via native `COPY` (`pgx/v5`) |
| `mysql://` / `mariadb://` | ✅ | stream — MySQL table & schema data migration via CSV (`go-sql-driver/mysql`) |
| `mongodb://` | ✅ | stream — MongoDB BSON document & collection migration (`mongo-driver/v2`). `mongodb+srv://` is not registered yet, so Atlas-style URIs do not resolve |
| `redis://` / `rediss://` | ✅ | stream — Redis key-space & DUMP/RESTORE migration (`go-redis/v9`) |
| `elasticsearch://` / `es://` | ✅ | stream — Elasticsearch & OpenSearch index document bulk migration |

`croc` (WAN/NAT-traversal transport, PAKE-secured relay) is also implemented with retry/backoff, relay-death detection, and disk-polled progress reporting — see `transports/croc`'s package doc comment for its current one-process-holds-both-ends scope.

## MCP endpoint

Movexa serves a Model Context Protocol endpoint at `POST /mcp` for agent hosts. It is off unless `MOVEXA_API_TOKEN` is set, and it uses that key as its bearer token.

Switch it on:

```bash
export MOVEXA_API_TOKEN=$(openssl rand -hex 32)   # the key; keep it secret
export MOVEXA_MCP_ALLOW_WRITES=true               # optional: enables plan/start/cancel/resume tools
movexa serve
```

Connect with any MCP client that supports Streamable HTTP, using `http://<host>:<port>/mcp` and the header `Authorization: Bearer <key>`. Or check it by hand:

```bash
curl -s http://localhost:8080/mcp \
  -H "Authorization: Bearer $MOVEXA_API_TOKEN" \
  -H "Accept: application/json, text/event-stream" \
  -H "Content-Type: application/json" \
  -d '{"jsonrpc":"2.0","id":1,"method":"tools/list"}'
```

Read tools are always listed. Write tools are not listed, and cannot be called, unless `MOVEXA_MCP_ALLOW_WRITES=true`. Requests with a foreign `Origin` header get 403. Bodies are limited to 1 MiB. Connector configs come back with secret-looking values masked.

Serve over TLS (a reverse proxy) before exposing this beyond localhost: the bearer key travels in every request.

## Repository layout

See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for the full module map and ownership rules. Short version: `pkg/` is the frozen, dependency-free contract third parties import; `internal/engine` owns the five-stage pipeline (Discover → Plan → Transfer → Verify → Resume); `connectors/*` and `transports/*` are independent, registry-wired packages.

## Releases

Tagging a `v*` commit is the whole release process — `.github/workflows/release.yml` runs GoReleaser, which cross-compiles both binaries, publishes `ghcr.io/deziss/movexa:<version>` and `:latest`, and attaches the offline image archive to the GitHub Release. Semver is decided by whoever pushes the tag; `movexa version` reports the stamp (`-ldflags` at build time, `dev` for an untagged build).

Versioned history lives in [CHANGELOG.md](CHANGELOG.md).

## Contributing / development

See [AGENTS.md](AGENTS.md) for house rules (build/lint/test commands, migration conventions, commit conventions). CI runs `go build`, `go vet`, `golangci-lint`, `go test -race` against real Postgres/MinIO, and an end-to-end suite including a kill-9-mid-transfer resume test — plus a Windows and macOS job (`build`, `vet`, and every package with no container-backed test dependency, since GitHub's macOS runners have no Docker) because Movexa ships binaries to operators on those platforms and touches filesystem semantics hard enough that "it compiles" is not the interesting claim.

## License

[GNU AGPL-3.0-or-later](LICENSE). Movexa is a network service by design (the API server, `movexad`); AGPL keeps hosted forks obligated to share source, same as the running code. See [NOTICE](NOTICE) for third-party license attributions.

# Movexa

**Migrate anything → anywhere → securely.**

Movexa is a universal migration orchestrator — a planning + transfer engine that sits *above* mature point tools (rclone, croc, rsync) instead of replacing them. Give it a source, a destination, and a policy; it discovers what needs to move, picks the right transport, transfers with resumable checkpoints, verifies with Merkle-tree checksums, and rolls back cleanly on failure. Think **Terraform for data migrations**: `movexa plan` is a dry-run diff, `movexa run` applies it.

Local disks, remote hosts over SSH, and S3-compatible object stores are supported today (Phase 1). The architecture is built to grow into containers, VMs, and databases without a rewrite — see [ROADMAP.md](ROADMAP.md).

## Why

Point tools are excellent at one job each: rclone moves bytes to cloud backends, croc does secure ad-hoc P2P transfer, rsync does efficient POSIX sync. None of them *plan*, verify content end-to-end with a repairable Merkle tree, resume a killed multipart upload by reconciling against the real destination state, or expose the same job as a CLI command, a REST API call, and a live dashboard. Movexa is the orchestration layer that was missing — it calls into the same transports under the hood rather than reinventing them.

## How it works

```mermaid
flowchart LR
    subgraph Engine["Engine — one Run per execution"]
        direction LR
        D[Discover] --> P[Plan] --> T[Transfer] --> V[Verify]
        V -.fatal / --atomic.-> R[Rollback]
        T -.crash.-> RS[Resume]
        RS --> T
    end
    Src[(Source\nfile / sftp / s3)] --> D
    T --> Dst[(Destination\nfile / sftp / s3)]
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
docker compose exec movexad movexa connectors  # → file, sftp, s3 with capability matrix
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

## CLI reference

| Command | Purpose |
|---|---|
| `movexa plan <spec.yaml>` | Discover + diff + select transport; print the plan. No data moves. |
| `movexa run <spec.yaml>` | Execute a plan. `--detach --parallelism --bwlimit --transport --watch` |
| `movexa resume <run-id\|--last>` | Reconcile against the real destination and continue a killed run. |
| `movexa verify <run-id>` | `--level L0..L3 --algo blake3\|sha256 --repair` |
| `movexa status [run-id]` | Live SSE progress table. |
| `movexa ls <uri>` / `cp <src> <dst>` | Ad-hoc listing / one-off copy. |
| `movexa cancel <run-id>` | Cooperative cancel, rollback if `--atomic`. |
| `movexa connectors` / `transports` | Capability matrices. |
| `movexa serve` | REST API + embedded worker. |
| `movexa worker` | Standalone pull-only worker (horizontal scale-out). |
| `movexa gc` | Sweep abandoned partials / multipart uploads. |

Full flag reference: `movexa <command> --help`.

## Connector matrix

| Scheme | Status | Transports used |
|---|---|---|
| `file://` | ✅ Phase 1 | stream, same-fs reflink copy |
| `sftp://` | ✅ Phase 1 | stream (rsync LAN accelerator deferred to Phase 2 — see docs/DEFERRED.md) |
| `s3://` | ✅ Phase 1 | multipart, server-side copy |
| SMB / NFS / WebDAV / FTP | 🔜 Phase 2 | — |
| Azure Blob / GCS / Drive / Dropbox / OneDrive | 🔜 Phase 3 | — |
| Docker volumes / K8s PVCs / OCI / registries | 🔜 Phase 4 | — |
| VMware / Proxmox / Hyper-V / KVM / VirtualBox | 🔜 Phase 5 | — |
| MySQL / Postgres / Mongo / Redis / Elasticsearch | 🔜 Phase 6 | — |

## Repository layout

See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for the full module map and ownership rules. Short version: `pkg/` is the frozen, dependency-free contract third parties import; `internal/engine` owns the six-stage pipeline; `connectors/*` and `transports/*` are independent, registry-wired packages.

## Contributing / development

See [AGENTS.md](AGENTS.md) for house rules (build/lint/test commands, migration conventions, commit conventions). CI runs `go build`, `go vet`, `golangci-lint`, `go test -race`, and an end-to-end suite including a kill-9-mid-transfer resume test.

## License

[GNU AGPL-3.0-or-later](LICENSE). Movexa is a network service by design (the API server, `movexad`); AGPL keeps hosted forks obligated to share source, same as the running code. See [NOTICE](NOTICE) for third-party license attributions.

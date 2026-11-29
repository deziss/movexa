# Architecture

## Module layout and ownership rules

```
movexa/
├── cmd/movexa/            CLI entrypoint  → internal/cli
├── cmd/movexad/           daemon entrypoint (pinned to `serve`) → internal/api + internal/worker
├── pkg/                   PUBLIC, dependency-light — the frozen contract
│   ├── connector/         Connector, Session, Writer, Object, Endpoint, Caps + optional interfaces
│   ├── transport/         Transport, Task, Progress, Result, CheckpointSink
│   └── movexatypes/       JobSpec, Plan, PlanItem, TransferItem, Checkpoint, VerifyResult
├── internal/
│   ├── cli/               cobra command tree
│   ├── engine/             ★ the five-stage pipeline (discover/plan/transfer/verify/resume) — rollback is not implemented
│   ├── selector/          Select(Profile) -> (Transport, Reason) — scored, deterministic
│   ├── connreg/           blank-imports every connector + transport (populates the registries)
│   ├── store/             Postgres/sqlc — job queue AND resume state, one transactional store
│   ├── queue/ worker/ bus/  claim loop, lease heartbeat, NATS progress (no-op if unset)
│   ├── api/               REST + SSE
│   ├── config/ spec/ secret/ crypto/ dedup/ observ/
├── connectors/{local,sftp,s3}/    each Register()s in init()
├── transports/{stream,multipart,servercopy,rsync,croc}/
├── web/                   Next.js dashboard
└── deploy/ docs/ test/
```

**The rule that keeps this extensible without a rewrite:** `pkg/*` imports nothing from `internal/*` and pulls in no infrastructure dependencies (no database driver, no cloud SDK at the top level). It is the only thing a third-party connector or transport is allowed to import. `internal/engine` is the *only* package that touches `internal/store` and `internal/bus` for transfer state — connectors and transports never see a database handle or a message bus. `connectors/*` own bytes + metadata for exactly one storage system and know nothing about scheduling, retries, or job lifecycle. `transports/*` own how bytes move between two already-open connector sessions and know nothing about job lifecycle either. Cross a boundary only through the interfaces in `pkg/`.

This is what makes the eventual out-of-process plugin model (Phase 2+, `hashicorp/go-plugin` over gRPC) a shim instead of a rewrite: every `pkg/connector` and `pkg/transport` method is already `context`-first and passes `io.Reader`/`io.Writer` at its boundaries, returning descriptors (`connector.Object`) rather than live handles — so the same method signatures serialize onto gRPC unchanged. See [docs/adr/0001-registry-not-so.md](adr/0001-registry-not-so.md).

## Data flow

```mermaid
flowchart LR
    D[Discover] --> P[Plan] --> T[Transfer] --> V[Verify]
    T -.crash.-> RS[Resume] --> T
    Store[(Postgres)] <-.every stage transition is a row write.-> D & P & T & V & RS
```

No `Verify → Rollback` edge: whole-job rollback is not implemented (`--atomic` errors, `options.atomic` is refused), so a failed run's already-committed items stay at the destination. See [docs/ENGINE.md](ENGINE.md#stages).

One execution of the pipeline is a **Run**. See [docs/ENGINE.md](ENGINE.md) for the stage-by-stage design and the resume/verify correctness argument — that document is the one to read before touching `internal/engine`.

## Why Postgres is both the queue and the resume state

A `runs` row transitions `planning → planned → running → verifying → done|failed`; a `transfer_items` row transitions `pending → active → verifying → done|failed|skipped`; a `chunk_state` row transitions `pending → inflight → done`. Because these are the *same* rows a crashed worker reads to resume, "resume" reduces to "re-claim the run, re-read its rows, reconcile against the real destination" — there is no separate resume subsystem to keep in sync with the transfer path. The tradeoff (Postgres write volume on the byte path) is deliberately mitigated by batching checkpoint flushes and treating the DB as a reconciled hint rather than ground truth — see ENGINE.md's resume section and [docs/adr/0002](adr/0002-dest-as-source-of-truth-resume.md).

## Surfaces

CLI (`internal/cli`, cobra) and REST API (`internal/api`, chi) are two views over the same `internal/engine` + `internal/store`; neither owns state the other can't see. `movexad` is literally `movexa serve` under a distinct binary name for container entrypoints — see `cmd/movexad/main.go`.

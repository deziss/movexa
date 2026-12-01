# AGENTS.md

House rules for anyone (human or AI) working in this repository. This file is the single source of truth; `CLAUDE.md` just points here.

## Toolchain

- **Go 1.26** (see `go.mod` — CI and the release workflow both read the version
  from there, so don't add a duplicate pin in `.github/workflows/`).
  `CGO_ENABLED=0` always — this is a hard constraint (single static binary), enforced in CI.
- **Postgres 18+**, **Node LTS (24.x "Krypton")** + **pnpm** for `web/`. Use the latest stable major of every dependency; do not pin to older majors for convenience. Pre-release/canary versions are not used except where explicitly named.

## Build / test / lint

```bash
task build          # go build ./...
task test           # go test -race -cover ./...
task test:e2e       # go test -tags e2e ./test/e2e/...   (needs postgres+minio+sshd — see docker-compose.yml)
task lint           # golangci-lint run
task sqlc           # regenerate internal/store/db from internal/store/queries/*.sql — commit the diff
task migrate:up / migrate:down
task stack-up       # docker compose up --build, joined to local_stack_backend
```

A change is not done until `task lint && go vet ./... && task test` pass locally, matching CI.

## Hard rules (CI-enforced, don't work around them)

- `CGO_ENABLED=0` must build clean. No transport/connector may require cgo.
- rclone **is** a dependency now (Phase 3's cloud connectors use it as a library) — see [docs/adr/0003](docs/adr/0003-transport-libs.md) for how that decision evolved. What stays banned is `github.com/rclone/rclone/backend/all` (every backend, ~70 of them) and `aws-sdk-go` **v1** in any form. CI enforces both, plus an allow-list of the five approved cloud backends, so importing a sixth is a build failure rather than a review finding.
- `pkg/connector` and `pkg/transport` import nothing from `internal/*` and pull in no infra dependencies. If you're tempted to import `internal/store` from `pkg/`, the abstraction is leaking — stop and re-read [docs/CONNECTOR_GUIDE.md](docs/CONNECTOR_GUIDE.md).
- Every schema change is a `golang-migrate` **pair** (`.up.sql` + `.down.sql`) under `internal/store/migrations/`, followed by `task sqlc` with the generated diff committed.
- Connector methods never leak a live `*os.File` or provider SDK handle across the `pkg/connector` boundary — return descriptors (`connector.Object`) so the interface can serialize across gRPC unchanged when the out-of-process plugin model arrives (Phase 2+).
- On the **resume** path, verification is always forced to `checksum` level regardless of the job spec — a silently-corrupt resume is worse than a slow one. Don't add a flag to skip this.
- Secrets in `JobSpec` / `connector_config` are **references** (`env:VAR`, `vault:path#key`), resolved at run time by `internal/secret`. Never write a literal secret value into a spec file, migration, test fixture, or log line.
- Every destructive operation (delete, overwrite, abort) must be journaled so `movexa gc` / rollback can reason about it. Don't add a silent delete path.

## Conventions

- Table-driven tests; `_test.go` alongside the code it tests. E2E tests live under `test/e2e/` behind the `e2e` build tag.
- One package = one responsibility, per the ownership rules in [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md): `pkg/*` contracts, `internal/engine` orchestration, `connectors/*` storage-system I/O, `transports/*` byte-movement mechanics. Don't reach across these boundaries as a shortcut.
- Batch related changes before running the full build/test/rebuild cycle rather than re-verifying after every small edit.
- Commit messages: plain, descriptive, no AI co-author trailers.

## Licensing

AGPL-3.0-or-later (`LICENSE`). New direct dependencies must be permissively licensed (MIT/BSD/Apache-2.0) or themselves AGPL/GPL-compatible; update `NOTICE` when you add one. Shelling out to a GPL binary (like `rsync`) as an arm's-length OS process is fine and already the pattern for the rsync transport; do not statically or dynamically **link** a GPL-only library into the binary.

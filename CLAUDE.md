@AGENTS.md

Quick map (see AGENTS.md for the actual rules):
- `pkg/` — frozen public contracts (connector, transport, movexatypes). No infra deps.
- `internal/engine` — the five-stage pipeline (discover/plan/transfer/verify/resume; there is no rollback stage). The load-bearing correctness code.
- `connectors/{local,sftp,s3}`, `transports/{stream,multipart,servercopy,rsync,croc}` — independent, registry-wired packages (`init()` → `connector.Register`/`transport.Register`, imported for side effects by `internal/connreg/all.go`).
- `internal/store` — Postgres/sqlc; the job queue *and* the resume state, in one transactional store.
- `internal/api`, `internal/cli` — the two surfaces over the same engine.
- `web/` — Next.js dashboard stub. `pnpm` only, not npm/yarn.

Task runner: `task <target>` (see `Taskfile.yml`; `Makefile` just forwards to it). Full command list and hard rules: `AGENTS.md`.

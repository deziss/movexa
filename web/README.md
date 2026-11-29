# Movexa Web (Phase 1 dashboard stub)

A Next.js dashboard for [Movexa](../README.md), the Go universal-migration-orchestrator.
Per `docs/ROADMAP.md` Phase 1 scope, this is deliberately narrow: three views,
not a full admin console.

## Stack

- Next.js 16 (App Router, Turbopack — the v16 default)
- React 19
- TypeScript 7
- Tailwind CSS v4
- shadcn/ui (Base UI-backed in this CLI version, not Radix)
- TanStack Query (data fetching/mutations) + TanStack Table (jobs/items grids)
- Plain `EventSource` for live run progress (SSE) — no library needed for that

TanStack Router was deliberately **not** added: Next's own App Router already
owns routing here, and layering a second router in alongside it would fight
Next rather than complement it.

## Running it

```bash
cp .env.example .env.local   # then edit if your API isn't on localhost:8080
pnpm install
pnpm dev
```

Open http://localhost:3000. `pnpm build && pnpm start` for a production build.

## Environment variables

| Variable | Default | Purpose |
| --- | --- | --- |
| `NEXT_PUBLIC_MOVEXA_API_URL` | `http://localhost:8080/api/v1` | Base URL of the Movexa REST API (`internal/api`). |
| `NEXT_PUBLIC_MOVEXA_API_TOKEN` | *(empty)* | Bearer token sent on every request. See "Stubbed vs real" below. |

Both are `NEXT_PUBLIC_*`, so they're inlined into the client bundle at build
time — fine for this local/trusted Phase 1 stub, not a pattern to carry into
a real deployment with untrusted clients.

## Pages

- **`/`** — Jobs list (TanStack Table, `GET /jobs`, polled every 15s) with a
  "New Job" dialog (`POST /jobs`) and per-row Plan / Run / Delete actions
  (`POST /jobs/{id}/plan`, `POST /jobs/{id}/runs`, `DELETE /jobs/{id}`).
- **`/runs/[id]`** — Run detail: run status/progress card, an items table
  (`GET /runs/{id}/items`), live byte/speed updates via SSE
  (`GET /runs/{id}/progress`), verification results once terminal
  (`GET /runs/{id}/verify`), and Cancel/Resume actions.
- **`/endpoints`** — A URI input + "Browse" button rendering a flat object
  listing from `GET /endpoints/ls?uri=...`.

## Typed API client

`lib/api.ts` is a hand-written fetch client typed against the REST contract in
the repo root's `api/openapi.yaml`, served live by the server at
`GET /api/v1/openapi.yaml`. It is still hand-written rather than generated: the
`typescript-eslint`/TypeScript 7 breakage documented below already blocks the
lint step a generated client would have to pass, and swapping in codegen means
choosing a generator with that fixed. The types mirror the JSON shapes in the
contract, with a couple of documented, clearly-commented inferences where the
contract didn't fully spell out a shape (e.g. `PlanItem`, and the extra
`id`/`created_at` fields a stored `Job` needs beyond the `JobSpec` POST body) —
both now modelled explicitly in the document, so those comments are historical.

## Known toolchain friction: `pnpm lint` currently fails

`typescript-eslint@8.65.0` (latest stable, pulled in transitively via
`eslint-config-next`) hard-refuses to run under TypeScript 7 — it throws
`"typescript-eslint does not support TS 7.0"` at load time, linking to its
own open tracking issue for TS >=7.1 support. This is an upstream ecosystem
gap between two "latest stable" packages, not a bug in this app's code:
`next build`'s own type-checking works fine under TS7 (via
`experimental.useTypeScriptCli`, see `next.config.ts`), only `eslint`'s
type-aware linting is affected. The only current fix is an unreleased
alpha/canary of `typescript-eslint`, which isn't used here per the "latest
stable only" toolchain rule. Re-run `pnpm lint` once `typescript-eslint`
ships TS7 support.

## Stubbed vs. real (Phase 1 simplifications)

- **Auth**: a single static bearer token from an env var, no login flow, no
  refresh, no RBAC (that's Phase 7 per `ROADMAP.md`). See the comment block
  at the top of `lib/api.ts`.
- **SSE auth**: the browser `EventSource` API cannot set an `Authorization`
  header, so the token is passed as a `?token=` query param on the progress
  stream specifically (`runProgressStreamUrl` in `lib/api.ts`). A hardened
  version would front that endpoint with a same-origin proxy route or a
  short-lived signed URL instead.
- **New Job form**: exposes the fields called out in the brief (name,
  source/dest URI, mode, verify mode, transport) with sensible defaults for
  the rest of `JobSpec` (concurrency, retries, filters, bandwidth limit).
  It's a plain controlled `useState` form, not a schema-validated form
  builder — appropriate for this stub's scope.
- **Endpoint browser**: flat listing only, no breadcrumb/tree navigation.
  Drilling into a directory row was considered but skipped — safely
  rewriting the path segment of an arbitrary `file://` / `s3://` / `sftp://`
  URI while preserving query params (S3 endpoint config, etc.) is more
  surface area than a Phase 1 flat browser needs; re-editing the URI input
  is the sanctioned simple UX per the brief.
- **TypeScript 7**: Next's built-in type-checker needed
  `experimental.useTypeScriptCli: true` in `next.config.ts` to work with
  TS7's native (Go-ported) compiler, which no longer exposes the classic
  Program API Next used to call directly. See the comment there.

## What's real

Every page talks to the documented REST contract exactly as specified — no
mock data, no fixtures. If `internal/api` isn't running yet, requests will
fail with a clear "Could not reach Movexa API..." error surfaced via toast,
not silently substituted with fake data.

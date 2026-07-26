# Engine: pipeline, chunking, and resume

This is the load-bearing correctness document. If you're touching `internal/engine`, read this first — especially the Resume section, which is the whole thesis of the project (see [ROADMAP.md](../ROADMAP.md) risk #1 in the original design blueprint: a migration tool's worst possible failure mode is silent corruption on resume, not slowness).

## Stages

```
Discover ─▶ Plan ─▶ Transfer ─▶ Verify ─▶ (Rollback on abort / fatal --atomic failure)
              ▲                    │
              └──────── Resume ────┘   (crash re-entry reconciles dest ↔ checkpoints)
```

- **Discover** opens both endpoints and ranges `Session.Discover`, which is a lazy iterator (`iter.Seq2[Object, error]`) — an S3 prefix or NFS export can be 100M+ objects, so nothing here materializes the whole tree in memory. Small trees are diffed in a keyed map; huge trees are `COPY`-batched into `plan_items` (~5k rows per batch) and diffed in SQL.
- **Plan** left-joins source and destination by key and assigns each item an `Op` (`create`/`update`/`skip`/`delete`) and a human-readable `Reason` (`"new"`, `"size-diff"`, `"mtime-newer"`, `"checksum-diff"`). It computes a `FileProfile`/`NetworkProfile`, calls the transport `Select`or (see below), and picks an adaptive chunk size: `clamp(total/targetChunks, 8MiB, 512MiB)`, floored at 5MiB for S3 (the provider's own multipart minimum). `movexa plan` prints this as a `+`/`~`/`-` table plus the chosen transport and *why* — this is the project's Terraform-style dry-run.
- **Transfer** is the hot path. An item dispatcher claims `pending` transfer_items via `SELECT ... FOR UPDATE SKIP LOCKED` (multi-worker safe by construction). Per claimed item, a pool of chunk workers each `NewReader(off, len)` from the source, optionally dedup/compress, then `UploadPart`/`NewWriter(off)` to the destination, tee-ing the read through a BLAKE3 hasher to produce a Merkle leaf per chunk. Checkpoint writes are **batched** (flushed at most every ~200ms or 64 parts) so Postgres never sees a write per byte-range on the critical path. When every chunk for an item is done, the item is committed **atomically** — `CompleteMultipartUpload` for S3, `os.Rename` for local/sftp temp files. A bounded channel plus a token-bucket bandwidth limiter and AIMD-adaptive parallelism provide backpressure.
- **Verify** is Merkle-aware and layered: L0 (size, always) → L1 (content — the Merkle root is rolled up from the per-chunk leaves already computed *during* transfer, so this is nearly free and pinpoints exactly which chunk is bad) → L2 (permissions/mtime/uid/gid) → L3 (xattr/ACL). A bad leaf re-enqueues *only that chunk*, not the whole item; `--repair` does this on demand against an already-completed run.
- **Rollback** runs an inverse journal on abort or a fatal verify failure when `--atomic` was requested: `AbortMultipartUpload` for S3, delete-created-partials for local/sftp, `Snapshotter.Rollback` where the connector implements it (no Phase 1 connector does, so Phase 1 rollback is "delete what this run created, report anything it can't undo" — a documented limitation, not a silent one). `movexa gc --older-than 168h` separately sweeps abandoned partials/multipart uploads that were never cleaned up (e.g. the process was killed before rollback could run).

## The transport selector

`internal/selector.Select(Profile) (Transport, Reason)` is a deterministic, scored rule table — not a black box. Roughly: same-backend server-side copy scores highest (zero bytes traverse Movexa); a destination that supports multipart with a large file scores next; continuous-mode jobs prefer a live-sync transport (not registered in Phase 1, so this rule is a no-op today); WAN + NAT-both prefers croc; POSIX-both-ends-on-LAN prefers rsync; the generic `stream` transport is the always-available floor. Every decision is persisted on `runs.decision` as JSON and is exactly what `movexa plan --explain` prints — this determinism is also what will let a future AI advisor tune the score weights from real run outcomes without changing the decision *shape*.

## Resume: destination is authoritative, Postgres is a reconciled hint

This is the rule that makes crash-resume safe instead of merely convenient: **never trust a Postgres offset as ground truth about what's actually on the destination.** Always reconcile against reality first.

On worker start, or an explicit `movexa resume`:

1. **Reclaim orphaned runs.** Any `runs` row with `status='running' AND lease_expires < now()` is claimed by the new worker under a fresh `worker_id`. A background goroutine renews `lease_expires` every ~10s for runs it owns; a fencing check (`worker_id` + `lease_expires` matched on every write) means a zombie worker that wakes up after losing its lease cannot corrupt state with a late write.
2. **Reconcile each `active`/`verifying` item against the real destination**, not the last-written `transfer_items`/`chunk_state` rows:
   - **S3 / multipart:** call `ListParts(dstKey, UploadId)` — this is authoritative. Overwrite local `chunk_state` to match, recompute `bytes_done`, and re-enqueue any part `ListParts` doesn't show as uploaded.
   - **local / sftp:** `Stat` the partial file for its real length `L`. Trust checkpoints only up to the last chunk boundary that is *both* fully checkpointed *and* whose digest re-verifies — then **re-read and re-hash that last boundary chunk** before trusting it (a crash mid-write can leave a torn write within a chunk that a stale checkpoint would otherwise vouch for), truncate the file past that point, and resume from there.
3. Continue the transfer pool; commit atomically only once every chunk is genuinely done.

**Worst-case cost of a crash is re-transferring at most the unflushed checkpoint batch (a few hundred MiB) — never silent corruption, never a full restart.** This holds uniformly across kill-9, reboot, power loss, and network partition, because all four are reconciled the same way: ask the destination what's really there. **The resume path always forces `checksum`-level verification regardless of what the job spec asked for** — a resume that appears to succeed but shipped corrupted data is strictly worse than one that's merely slow, so this is not a configurable flag. See [docs/adr/0002](adr/0002-dest-as-source-of-truth-resume.md) for the reasoning and the fault-injection test suite (`test/e2e`, `TestKill9Resume`, run with `-count=20` in CI) that guards it.

## Postgres schema (summary)

`jobs` → `runs` (status, transport, decision, worker_id, lease_expires) → `plan_items` (op, reason) and `transfer_items` (status, dst_temp = the resume handle — a partial file path or an S3 UploadId) → `chunk_state` (per-part status/digest/etag, chunked and multipart items only). Plus `blocks` (dedup index), `verifications` (per-level results), `connector_config` (secret *references* only), and `audit_log`. Full DDL: `internal/store/migrations/0001_core.up.sql`.

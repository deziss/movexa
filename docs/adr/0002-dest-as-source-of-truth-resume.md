# ADR 0002: The destination is authoritative on resume; Postgres is a reconciled hint

## Status
Accepted (Phase 1). This is the single most important correctness decision in the codebase.

## Context
Movexa batches checkpoint writes (at most every ~200ms or 64 parts) to keep Postgres off the byte-transfer hot path. That means there is always a window where a chunk has genuinely landed on the destination but the corresponding `chunk_state` row hasn't been written yet — and conversely, a window where a checkpoint row exists but the write it describes was torn by a kill-9 or power loss before it reached durable storage on the destination. If resume trusted Postgres as ground truth, either window can silently produce a corrupted final object: the worst possible failure mode for a migration tool, strictly worse than resume simply being slow.

## Decision
On every resume (worker restart, orphaned-lease reclaim, or explicit `movexa resume`), the engine **reconciles against the real destination** before continuing, and treats the last checkpoint state as a hint to guide that reconciliation, never as fact to act on directly:

- **S3 / any `MultipartResumer`:** call `ListParts(uploadID)`. Whatever the provider says is actually uploaded is truth; local `chunk_state` is overwritten to match, and any part `ListParts` doesn't show is re-enqueued — even if a stale checkpoint claimed it was done.
- **local / sftp (positional writes to a temp file):** `Stat` the partial file for its real length. Checkpoints are trusted only up to the last chunk boundary that is both fully checkpointed *and* re-verified by re-reading and re-hashing that boundary chunk (guarding specifically against a torn write inside what a stale checkpoint would otherwise vouch for). The file is truncated to that verified boundary before resuming.

Commit is atomic in both cases (`CompleteMultipartUpload`, `os.Rename`), so a reader never observes a half-written object regardless of when a crash happens. The resume path additionally **forces `checksum`-level verification** regardless of what the job spec requested — a resume that looks successful but shipped corrupted bytes must never pass silently.

## Consequences
- Worst-case cost of any crash (kill-9, reboot, power loss, network partition — all handled identically, since all four are reconciled the same way) is re-transferring at most the most recent unflushed checkpoint batch. Never corruption, never a full restart.
- This is more expensive per-resume than "trust the last checkpoint and continue" would be (an extra `ListParts`/`Stat` + one re-hashed chunk), which is the correct trade: resume is not the hot path, correctness on the hot path's failure recovery is what the whole project is for.
- The fault-injection test (`test/e2e`, `TestKill9Resume`, SIGKILL at randomized offsets, `-count=20` in CI) exists specifically to guard this decision — do not weaken it to make CI faster.
- A fencing token (`worker_id` + `lease_expires`, checked on every checkpoint write) prevents a zombie worker that loses its lease mid-transfer from corrupting state with a late write after another worker has already reclaimed and begun reconciling the same run.

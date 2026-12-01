# Engine: pipeline, chunking, and resume

This is the load-bearing correctness document. If you're touching `internal/engine`, read this first — especially the Resume section, which is the whole thesis of the project (see [ROADMAP.md](../ROADMAP.md) risk #1 in the original design blueprint: a migration tool's worst possible failure mode is silent corruption on resume, not slowness).

## Stages

```
Discover ─▶ Plan ─▶ Transfer ─▶ Verify
              ▲                    │
              └──────── Resume ────┘   (crash re-entry reconciles dest ↔ checkpoints)
```

There is **no sixth Rollback stage.** The inverse-journal design (abort in-flight multipart uploads, delete what a run created, `Snapshotter.Rollback`) came from the original Phase 1 design blueprint and was documented here as if built; it is not. `movexa run --atomic` errors out, `options.atomic` is refused by spec validation, and `movexa cancel` only marks the run cancelled — a cancelled or failed run leaves its destination exactly as the last committed item left it. The pieces a future implementation needs partly exist: `MultipartResumer.AbortUpload` (used by Resume to discard a reaped S3 upload) and local staging-file cleanup on item failure. `movexa gc --older-than 168h` is likewise **not implemented** (the command exists and says so) — abandoned partials are cleaned up per-item on failure, but there is no sweeper for orphans left by a killed process.

- **Discover** opens both endpoints and ranges `Session.Discover`, which is a lazy iterator (`iter.Seq2[Object, error]`) — an S3 prefix or NFS export can be 100M+ objects, so nothing here materializes the whole tree in memory. Small trees are diffed in a keyed map; huge trees are `COPY`-batched into `plan_items` (~5k rows per batch) and diffed in SQL.
- **Plan** left-joins source and destination by key and assigns each item an `Op` (`create`/`update`/`skip`/`delete`) and a human-readable `Reason` (`"new"`, `"size-diff"`, `"mtime-newer"`, `"checksum-diff"`). It computes a `FileProfile`/`NetworkProfile`, calls the transport `Select`or (see below), and picks an adaptive chunk size: `clamp(total/targetChunks, 8MiB, 512MiB)`, floored at 5MiB for S3 (the provider's own multipart minimum). `movexa plan` prints this as a `+`/`~`/`-` table plus the chosen transport and *why* — this is the project's Terraform-style dry-run.
- **Transfer** is the hot path. An item dispatcher claims `pending` transfer_items via `SELECT ... FOR UPDATE SKIP LOCKED` (multi-worker safe by construction). Per claimed item, a pool of chunk workers each `NewReader(off, len)` from the source, then `UploadPart`/`NewWriter(off)` to the destination, tee-ing the read through a BLAKE3 hasher to produce a Merkle leaf per chunk. (Dedup and compression are *not* applied — the `options.dedup` / `options.compression` fields are refused at validation until they are real.) Checkpoint writes are **batched** (flushed at most every ~200ms or 64 parts) so Postgres never sees a write per byte-range on the critical path. When every chunk for an item is done, the item is committed **atomically** — `CompleteMultipartUpload` for S3, `os.Rename` for local/sftp temp files. A bounded channel plus a token-bucket bandwidth limiter and AIMD-adaptive parallelism provide backpressure.
- **Verify** is Merkle-aware and layered: L0 (size, always) → L1 (content — the Merkle root is rolled up from the per-chunk leaves already computed *during* transfer, so this is nearly free and pinpoints exactly which chunk is bad) → L2 (permissions/mtime/uid/gid) → L3 (xattr/ACL). A bad leaf re-enqueues *only that chunk*, not the whole item; `--repair` does this on demand against an already-completed run.
- **Rollback — not implemented.** See the note under the stage diagram: `--atomic` errors, `options.atomic` is refused, `cancel` only marks the run cancelled. What *is* implemented is narrower and worth knowing, because it is what limits the damage a failed run does: each item is committed under a staging name (`<dst>.movexa-partial-<uuid>` locally, an uncompleted multipart `UploadId` on S3) and only renamed/completed once every chunk is durable, so a failed item leaves nothing half-written at its final path; local `CopyFrom` and item writes delete their staging file on failure, and Resume calls `AbortUpload` when the destination has reaped an upload it was resuming. What is missing is the whole-run inverse: deleting objects a completed-then-failed run already committed, and reporting what it cannot undo.

## Client-side encryption: which unit every number is in

`internal/crypto` is the construction (envelope-encrypted per-run DEK, 1 MiB framed AES-256-GCM/ChaCha20-Poly1305, reuse-safe nonce). `internal/engine/crypto.go` is the only place that decides a run is encrypted, and it decides it once, inside the engine: every stage reads the source through a `crypto.SourceSession`, a `connector.Session` whose `Stat` reports ciphertext sizes and whose `NewReader` yields framed ciphertext. `pkg/connector` and `pkg/transport` do not know encryption exists — a transport is a faithful byte-mover, so wrapping the source is the whole integration.

The correctness risk is not the crypto, it is **units**. Framing overhead is ~0.003% but not uniform (one header + tag per 1 MiB frame), so a byte count is only meaningful with its unit attached. The repo's rule:

| Quantity | Unit |
|---|---|
| `Plan.Items[].Bytes`, `Plan.TotalBytes`, `min_size`/`max_size` filters, `plan_items.size` | **plaintext** — the operator's own file sizes |
| `Plan.WireBytes`, `runs.total_bytes`, `runs.bytes_done`, `transfer_items.size`/`chunk_size`, `chunk_state.offset_b`/`length_b`, every digest | **ciphertext** — what the destination actually holds |

Two consequences that are easy to get wrong and are pinned by tests in `internal/engine/crypto_test.go`:

- **`diff` compares raw sizes and reports converted ones.** On an encrypted run the destination holds ciphertext, so the create/update/skip decision must compare the ciphertext view's size against the destination's size directly. Converting the source size to plaintext *for the comparison* makes a correctly-copied file look wrong forever, so the job re-copies everything on every subsequent run and never converges. Conversion belongs on the reported number only.
- **`runs.total_bytes` is the ciphertext total** because `Transfer` accumulates `bytes_done` from `transfer_items.size`. Mixing a plaintext total with a ciphertext done-count makes `movexa status` report a finished transfer at over 100%.

Two more deliberate choices:

- **Chunk boundaries land on frame boundaries.** `crypto.EncryptedLayout` rounds the engine's chunk size *up* to whole 1 MiB frames, because otherwise the transport would request a destination range starting in the middle of an authenticated frame and nothing could answer it. For the same reason an encrypted `multipart` job cannot leave the part size for `transports/multipart` to choose — its clamp to S3's 5 MiB minimum produces non-frame-aligned parts — so the engine supplies one (its 8 MiB floor already clears 5 MiB).
- **`VerifyRun` deliberately does not wrap the source** and needs no KEK. Transfer digests were computed over ciphertext, `item.Size` is a ciphertext size, so verification re-hashes the destination raw and matches. A worker can verify — and an operator audit — runs whose keys live on another machine.

Item identity is *derived*, not stored: `ItemIdentity(runID, key)` via BLAKE3 DeriveKey. `transfer_items.id` is DB-generated and the bulk insert uses `COPY` (which returns no ids), so Plan and a resuming process could not otherwise agree on an identity without a round trip; deriving it from the key string means the same key at the same run recovers the same identity, which is what makes encrypted resume land on the frames the crashed attempt wrote.

A run's wrapped key is persisted in `runs.key_envelope`, written by `SetRunPlanned` itself rather than a separate statement — a run must never be claimable before its key is durable, or a crash converts into unrecoverable ciphertext. The KEK is never persisted anywhere: it is a `env:`/`file:`/`vault:` reference resolved at run time, so **losing the KEK is permanent data loss** by design (see README and `docs/DEFERRED.md`).

## The transport selector

`internal/selector.Select(Profile) (Transport, Reason)` is a deterministic, scored rule table — not a black box. Roughly: same-backend server-side copy scores highest (zero bytes traverse Movexa); a destination that supports multipart with a large file scores next; continuous-mode jobs prefer a live-sync transport (not registered in Phase 1, so this rule is a no-op today); WAN + NAT-both prefers croc; POSIX-both-ends-on-LAN prefers rsync; the generic `stream` transport is the always-available floor. Every decision is persisted on `runs.decision` as JSON and is exactly what `movexa plan --explain` prints — this determinism is also what will let a future AI advisor tune the score weights from real run outcomes without changing the decision *shape*.

One rule is a correctness gate rather than a preference: `transport.Profile.Encrypt` disqualifies server-side copy, because a transport that never reads the bytes cannot encrypt them. `checkTransportEncryptable` in `internal/engine/crypto.go` additionally refuses an explicit `transport: servercopy` or `transport: rsync` pin on an encrypting job — `ErrTransportCannotEncrypt` — rather than quietly shipping plaintext under a spec that said encrypt.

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

`jobs` → `runs` (status, transport, decision, worker_id, lease_expires, key_envelope) → `plan_items` (op, reason) and `transfer_items` (status, dst_temp = the resume handle — a partial file path or an S3 UploadId) → `chunk_state` (per-part status/digest/etag, chunked and multipart items only). Plus `blocks` (dedup index), `verifications` (per-level results), `connector_config` (secret *references* only), and `audit_log`. Full DDL: `internal/store/migrations/0001_core.up.sql`.

`runs.key_envelope` (migration `000004_key_envelope`) holds the wrapped data key for an encrypted run and NULL otherwise — the only key material Movexa stores. It is a dedicated column rather than another field inside `runs.decision`'s JSONB because it is written and read on a different axis from the selector decision (every resume reads it, nothing selects on it), and because a nullable bytea is auditable with one predicate. It has no index: nothing queries by it.

package engine

// This file is the correctness core described in docs/ENGINE.md and
// docs/adr/0002-dest-as-source-of-truth-resume.md: the destination is always
// authoritative; Postgres's chunk_state/transfer_items rows are a reconciled
// HINT, never trusted on their own. Read that ADR before changing it.

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/zeebo/blake3"

	"github.com/deziss/movexa/internal/store"
	"github.com/deziss/movexa/internal/store/db"
	"github.com/deziss/movexa/pkg/connector"
	"github.com/deziss/movexa/pkg/movexatypes"
	"github.com/deziss/movexa/pkg/transport"
)

// ErrNotClaimable means Resume never even acquired the run's lease — either
// another worker genuinely holds a live one, or the run isn't in a
// claimable status. Callers MUST NOT treat this the same as a real resume
// failure: nothing about the run's state was touched, so it is not this
// attempt's place to mark it failed (see internal/cli/resume.go — doing so
// would permanently strand an orphaned run behind a merely-not-yet-expired
// lease, since a 'failed' run is no longer claimable by anyone). The right
// response is simply to retry later.
var ErrNotClaimable = errors.New("engine: run is not claimable for resume")

// RunClaimed drives an already-claimed run to completion: if it has any
// active/verifying items (a prior attempt was interrupted), it reconciles
// them against the real destination exactly like Resume does, then
// continues via Transfer for whatever's still pending. If it has NO
// active/verifying items (a genuinely fresh run, never previously
// attempted), this is equivalent to a plain Transfer. Callers that have
// ALREADY claimed run (e.g. internal/worker's claim loop) call this instead
// of Resume, which claims for itself and would fail against a lease this
// same worker just set — leases aren't reentrant. See
// docs/adr/0002-dest-as-source-of-truth-resume.md.
func (e *Engine) RunClaimed(ctx context.Context, run db.Run, src, dst connector.Session, opts TransferOptions) error {
	tr := transport.Get(store.StrOrEmpty(run.Transport))
	if tr == nil {
		return fmt.Errorf("engine: transport %q is not registered in this build", store.StrOrEmpty(run.Transport))
	}

	// Same ciphertext view Transfer installs (see there). RunClaimed needs it in
	// its own right because it calls transferOneItem directly for the items it
	// reconciles, bypassing Transfer's claim loop for those — an encrypted run
	// resumed here without the wrapper would write plaintext chunks and then
	// faithfully re-hash them at verify time, i.e. it would "verify" clean while
	// corrupting the object.
	src, err := e.encryptSourceFor(ctx, run, src)
	if err != nil {
		return fmt.Errorf("engine: prepare source: %w", err)
	}

	items, err := e.Store.ListItemsForResume(ctx, e.Scope, run.ID)
	if err != nil {
		return fmt.Errorf("engine: list items for resume: %w", err)
	}
	// Counted here rather than in Resume, and counted off `items` rather than
	// off the call: an item left active/verifying IS what a crash looks like
	// from the destination's point of view, and this is the one place both
	// entry points (Engine.Resume from the CLI, and internal/worker's claim
	// loop calling RunClaimed directly) pass through exactly once. Counting in
	// Resume instead would leave the common case — a worker reclaiming an
	// orphaned lease with nobody typing `movexa resume` — invisible, and
	// resumes_total is the metric an operator uses to notice that workers are
	// dying. A fresh run that merely happens to go through RunClaimed is not a
	// resume and is not counted.
	if len(items) > 0 {
		e.Metrics.RecordResume()
	}

	bytesDone := run.BytesDone
	itemsDone := run.ItemsDone
	var failures []ItemFailure

	for _, item := range items {
		mode := movexatypes.ItemMode(item.Mode)
		if mode != movexatypes.ItemChunked && mode != movexatypes.ItemMultipart {
			// Whole-item transfers are small by construction (chunking only
			// kicks in above the chunk-size threshold — see
			// docs/ENGINE.md's Plan section) — granular resume isn't worth
			// the complexity here. Reset to pending and let the Transfer
			// call below pick it up fresh via its normal claim loop.
			if err := e.Store.ResetTransferItemToPending(ctx, e.Scope, item.ID); err != nil {
				return fmt.Errorf("engine: reset whole-item %s to pending for resume: %w", item.SrcKey, err)
			}
			continue
		}

		resumeToken, err := e.reconcileChunkedItem(ctx, dst, item)
		if err != nil {
			failures = append(failures, ItemFailure{SrcKey: item.SrcKey, Err: fmt.Errorf("reconcile: %w", err)})
			e.Metrics.RecordItemResult(false)
			if failErr := e.Store.FailTransferItem(ctx, e.Scope, item.ID); failErr != nil {
				return fmt.Errorf("engine: mark item %s failed (after reconcile error %v): %w", item.SrcKey, err, failErr)
			}
			continue
		}

		if err := e.transferOneItem(ctx, tr, src, dst, item, resumeToken, opts); err != nil {
			failures = append(failures, ItemFailure{SrcKey: item.SrcKey, Err: err})
			e.Metrics.RecordItemResult(false)
			if failErr := e.Store.FailTransferItem(ctx, e.Scope, item.ID); failErr != nil {
				return fmt.Errorf("engine: mark item %s failed during resume (after transfer error %v): %w", item.SrcKey, err, failErr)
			}
			continue
		}
		// Counted here, and NOT counted again by the Transfer call below: this
		// loop's items are already claimed (active/verifying) and never re-enter
		// Transfer's claim loop, while items reset to pending above are counted
		// there instead. Whole-item resets are deliberately not counted at the
		// reset — an item returned to pending has no outcome yet.
		e.Metrics.RecordItemResult(true)

		bytesDone += item.Size
		itemsDone++
		if err := e.Store.UpdateRunProgress(ctx, e.Scope, run.ID, bytesDone, itemsDone); err != nil {
			return fmt.Errorf("engine: update run progress: %w", err)
		}
	}

	// Whatever this run never even started (still 'pending') continues
	// through the normal claim loop — Transfer's own progress seeding (from
	// the run row, just updated above) makes this safe to call again.
	if err := e.Transfer(ctx, run.ID, src, dst, opts); err != nil {
		failures = append(failures, ItemFailure{SrcKey: "(remaining pending items)", Err: err})
	}

	if len(failures) > 0 {
		return fmt.Errorf("engine: resume of run %s had %d failure(s): %w", run.ID, len(failures), errors.Join(failureErrors(failures)...))
	}
	return nil
}

// Resume reclaims runID for workerID (ClaimRunByID — the fencing check: this
// fails with pgx.ErrNoRows if another worker already holds a live lease on
// it) and drives it to completion via RunClaimed: reconciling every item
// this run left active/verifying against the REAL destination, then
// continuing via Transfer for whatever's still pending. src and dst must be
// freshly opened Sessions for this run's endpoints (the caller —
// internal/cli/resume.go — opens them the same way `run` does).
//
// Resume is for callers that have NOT already claimed the run themselves
// (the synchronous CLI path, invoked fresh each time). A caller that already
// holds the lease from its own claim — internal/worker's claim loop, which
// claims via the generic Store.ClaimRun — must call RunClaimed directly
// instead: claiming a second time here would see the lease that same caller
// just set as still live and fail, since leases aren't reentrant.
func (e *Engine) Resume(ctx context.Context, runID uuid.UUID, workerID string, src, dst connector.Session, opts TransferOptions) error {
	run, err := e.Store.ClaimRunByID(ctx, e.Scope, runID, workerID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("%w: %s (another worker holds a live lease on it, or it isn't in a resumable state)", ErrNotClaimable, runID)
		}
		return fmt.Errorf("engine: claim run for resume: %w", err)
	}
	return e.RunClaimed(ctx, run, src, dst, opts)
}

// reconcileChunkedItem rebuilds a transport.ResumeToken for one chunked or
// multipart item by consulting the REAL destination — never by trusting
// chunk_state/dst_temp rows alone. Dispatches to reconcileMultipartItem for
// an ItemMultipart item (S3 and equivalents, anchored on ListParts) and
// handles the connector.PartialReader-staged case (local/sftp, anchored on
// re-reading and re-hashing the staging file) itself. Returns a nil token
// (meaning "restart fully, nothing trusted") whenever nothing usable was
// found — never an error for that case, since a from-scratch restart is
// always a safe, if unoptimized, outcome.
func (e *Engine) reconcileChunkedItem(ctx context.Context, dst connector.Session, item db.TransferItem) (*transport.ResumeToken, error) {
	if movexatypes.ItemMode(item.Mode) == movexatypes.ItemMultipart {
		return e.reconcileMultipartItem(ctx, dst, item)
	}

	pr, ok := dst.(connector.PartialReader)
	if !ok {
		// No partial-staging concept on this connector and not a multipart
		// item either — nothing this engine knows how to reconcile from.
		// Restart fully.
		return nil, nil
	}

	partialObj, err := pr.StatPartial(ctx, item.DstKey)
	if err != nil {
		if errors.Is(err, connector.ErrNotFound) {
			// Nothing staged at all (crashed before NewWriter was ever
			// called, or it was already cleaned up) — restart fully.
			return nil, nil
		}
		return nil, fmt.Errorf("stat partial for %s: %w", item.DstKey, err)
	}

	chunkStates, err := e.Store.GetChunkStatesForItem(ctx, e.Scope, item.ID)
	if err != nil {
		return nil, fmt.Errorf("get chunk states for %s: %w", item.SrcKey, err)
	}

	var done []transport.DoneChunk
	var toReset []int32
	for _, cs := range chunkStates {
		if movexatypes.ChunkStatus(cs.Status) != movexatypes.ChunkDone {
			continue // never touched, or left inflight by the crash — stays pending, nothing to verify.
		}

		if cs.OffsetB+cs.LengthB > partialObj.Size {
			// The staged file doesn't even reach this chunk's end — the
			// checkpoint row is simply wrong. Don't trust it.
			toReset = append(toReset, cs.PartNum)
			continue
		}

		actual, err := rehashPartialChunk(ctx, pr, item.DstKey, cs.OffsetB, cs.LengthB)
		if err != nil {
			return nil, fmt.Errorf("re-hash chunk %d of %s: %w", cs.PartNum, item.SrcKey, err)
		}
		if !bytes.Equal(actual, cs.Digest) {
			// A torn write, or corruption — exactly what re-verifying
			// (rather than trusting the checkpoint) exists to catch.
			toReset = append(toReset, cs.PartNum)
			continue
		}
		done = append(done, transport.DoneChunk{PartNum: int(cs.PartNum), Digest: actual})
	}

	if len(toReset) > 0 {
		if err := e.Store.ResetChunkStatesToPending(ctx, e.Scope, item.ID, toReset); err != nil {
			return nil, fmt.Errorf("reset unverified chunks for %s: %w", item.SrcKey, err)
		}
	}
	if len(done) == 0 {
		return nil, nil
	}
	return &transport.ResumeToken{DoneChunks: done}, nil
}

// reconcileMultipartItem rebuilds a transport.ResumeToken for one
// ItemMultipart item by calling connector.MultipartResumer.ListParts —
// whatever it reports is authoritative over chunk_state/dst_temp on its own
// (see docs/adr/0002-dest-as-source-of-truth-resume.md): there is nothing to
// re-hash locally the way local's staging-file path does, since the
// destination itself is the only place these bytes ever exist prior to
// CompleteUpload. Returns a nil token (restart fully — safe, just not
// granular) when dst isn't actually a MultipartResumer, no upload ID was
// ever durably recorded (crashed before transports/multipart's SetUploadID
// call landed), or the upload has no parts yet.
func (e *Engine) reconcileMultipartItem(ctx context.Context, dst connector.Session, item db.TransferItem) (*transport.ResumeToken, error) {
	mr, ok := dst.(connector.MultipartResumer)
	if !ok {
		return nil, nil
	}
	uploadID := store.StrOrEmpty(item.DstTemp)
	if uploadID == "" {
		return nil, nil
	}
	parts, err := mr.ListParts(ctx, item.DstKey, uploadID)
	if err != nil {
		// Connector-agnostic: engine cannot check for a provider-specific "no
		// such upload" code without importing connector internals (see
		// docs/ARCHITECTURE.md's ownership rules), so ErrNotFound is the whole
		// contract — a connector that reports a vanished upload any other way
		// gets its run failed loudly instead of restarted, which is the right
		// direction to fail (AGENTS.md: a silently-corrupt resume is worse than
		// a slow one). connectors/s3 wraps its NoSuchUpload/404 into
		// ErrNotFound for exactly this reason, pinned by
		// TestAbortUploadDiscardsUpload.
		if errors.Is(err, connector.ErrNotFound) {
			return nil, nil
		}
		return nil, fmt.Errorf("list parts for upload %s of %s: %w", uploadID, item.SrcKey, err)
	}
	if len(parts) == 0 {
		return nil, nil
	}
	return &transport.ResumeToken{UploadID: uploadID, UploadedParts: parts}, nil
}

// rehashPartialChunk re-reads exactly [off, off+length) from the
// destination's staged (not-yet-committed) content and returns its BLAKE3
// digest — the same hash a fresh transfer of this chunk would have
// produced, so it's directly comparable to the checkpointed digest.
func rehashPartialChunk(ctx context.Context, pr connector.PartialReader, key string, off, length int64) ([]byte, error) {
	r, err := pr.NewPartialReader(ctx, key, off, length)
	if err != nil {
		return nil, fmt.Errorf("open partial reader: %w", err)
	}
	defer r.Close()
	hasher := blake3.New()
	if _, err := io.Copy(hasher, r); err != nil {
		return nil, fmt.Errorf("copy: %w", err)
	}
	return hasher.Sum(nil), nil
}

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

// Resume reclaims runID for workerID (ClaimRunByID — the fencing check: this
// fails with pgx.ErrNoRows if another worker already holds a live lease on
// it), reconciles every item this run left active/verifying against the
// REAL destination, and then continues via Transfer for whatever's still
// pending. src and dst must be freshly opened Sessions for this run's
// endpoints (the caller — internal/cli/resume.go — opens them the same way
// `run` does).
func (e *Engine) Resume(ctx context.Context, runID uuid.UUID, workerID string, src, dst connector.Session, opts TransferOptions) error {
	if _, err := e.Store.ClaimRunByID(ctx, runID, workerID); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("%w: %s (another worker holds a live lease on it, or it isn't in a resumable state)", ErrNotClaimable, runID)
		}
		return fmt.Errorf("engine: claim run for resume: %w", err)
	}

	run, err := e.Store.GetRun(ctx, runID)
	if err != nil {
		return fmt.Errorf("engine: get run: %w", err)
	}
	tr := transport.Get(store.StrOrEmpty(run.Transport))
	if tr == nil {
		return fmt.Errorf("engine: transport %q is not registered in this build", store.StrOrEmpty(run.Transport))
	}

	items, err := e.Store.ListItemsForResume(ctx, runID)
	if err != nil {
		return fmt.Errorf("engine: list items for resume: %w", err)
	}

	bytesDone := run.BytesDone
	itemsDone := run.ItemsDone
	var failures []ItemFailure

	for _, item := range items {
		if movexatypes.ItemMode(item.Mode) != movexatypes.ItemChunked {
			// Whole-item transfers are small by construction (chunking only
			// kicks in above the chunk-size threshold — see
			// docs/ENGINE.md's Plan section) — granular resume isn't worth
			// the complexity here. Reset to pending and let the Transfer
			// call below pick it up fresh via its normal claim loop.
			if err := e.Store.ResetTransferItemToPending(ctx, item.ID); err != nil {
				return fmt.Errorf("engine: reset whole-item %s to pending for resume: %w", item.SrcKey, err)
			}
			continue
		}

		resumeToken, err := e.reconcileChunkedItem(ctx, dst, item)
		if err != nil {
			failures = append(failures, ItemFailure{SrcKey: item.SrcKey, Err: fmt.Errorf("reconcile: %w", err)})
			if failErr := e.Store.FailTransferItem(ctx, item.ID); failErr != nil {
				return fmt.Errorf("engine: mark item %s failed (after reconcile error %v): %w", item.SrcKey, err, failErr)
			}
			continue
		}

		if err := e.transferOneItem(ctx, tr, src, dst, item, resumeToken, opts); err != nil {
			failures = append(failures, ItemFailure{SrcKey: item.SrcKey, Err: err})
			if failErr := e.Store.FailTransferItem(ctx, item.ID); failErr != nil {
				return fmt.Errorf("engine: mark item %s failed during resume (after transfer error %v): %w", item.SrcKey, err, failErr)
			}
			continue
		}

		bytesDone += item.Size
		itemsDone++
		if err := e.Store.UpdateRunProgress(ctx, runID, bytesDone, itemsDone); err != nil {
			return fmt.Errorf("engine: update run progress: %w", err)
		}
	}

	// Whatever this run never even started (still 'pending') continues
	// through the normal claim loop — Transfer's own progress seeding (from
	// the run row, just updated above) makes this safe to call again.
	if err := e.Transfer(ctx, runID, src, dst, opts); err != nil {
		failures = append(failures, ItemFailure{SrcKey: "(remaining pending items)", Err: err})
	}

	if len(failures) > 0 {
		return fmt.Errorf("engine: resume of run %s had %d failure(s): %w", runID, len(failures), errors.Join(failureErrors(failures)...))
	}
	return nil
}

// reconcileChunkedItem rebuilds a transport.ResumeToken for one chunked item
// by RE-VERIFYING each checkpointed-done chunk against the real destination
// content — never by trusting chunk_state rows alone. Returns a nil token
// (meaning "restart fully, nothing trusted") when the destination doesn't
// implement connector.PartialReader, when nothing was ever staged, or when
// no chunk survives re-verification.
func (e *Engine) reconcileChunkedItem(ctx context.Context, dst connector.Session, item db.TransferItem) (*transport.ResumeToken, error) {
	pr, ok := dst.(connector.PartialReader)
	if !ok {
		// No partial-staging concept on this connector (e.g. a future S3
		// connector resumes through MultipartResumer.ListParts instead, a
		// separate path not yet wired here — see docs/adr/0003 and
		// docs/ROADMAP.md). Restart fully.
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

	chunkStates, err := e.Store.GetChunkStatesForItem(ctx, item.ID)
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
		if err := e.Store.ResetChunkStatesToPending(ctx, item.ID, toReset); err != nil {
			return nil, fmt.Errorf("reset unverified chunks for %s: %w", item.SrcKey, err)
		}
	}
	if len(done) == 0 {
		return nil, nil
	}
	return &transport.ResumeToken{DoneChunks: done}, nil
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

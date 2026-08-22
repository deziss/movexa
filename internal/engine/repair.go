package engine

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/deziss/movexa/pkg/connector"
	"github.com/deziss/movexa/pkg/movexatypes"
)

// Repair re-verifies runID and re-transfers whichever items fail
// verification. Phase 1 scope note: this re-transfers the WHOLE flagged
// item from the source again, not just the specific chunk(s)
// VerifyResult.BadChunks identifies — true single-chunk repair-in-place
// would need to read the item's current (already-committed, no longer
// staged) content back out, re-seed a fresh staging file with everything
// EXCEPT the bad range, and only then patch and re-commit, which is real
// additional complexity for a rare path (post-hoc corruption on an already-
// completed item, not the crash-recovery hot path Resume covers). Reusing
// the ordinary Transfer pipeline for a full re-transfer is simpler and
// exercises exactly the same, already-proven correctness machinery — see
// docs/DEFERRED.md. Chunked-item CONTENT verification still correctly
// identifies exactly which chunk is bad (that precision isn't lost); Phase 1
// just doesn't act on it more surgically than "redo the item."
func (e *Engine) Repair(ctx context.Context, runID uuid.UUID, workerID string, src, dst connector.Session, level movexatypes.VerifyLevel, algo connector.HashAlgo, opts TransferOptions) ([]movexatypes.VerifyResult, error) {
	results, err := e.VerifyRun(ctx, runID, src, dst, level, algo)
	if err != nil {
		return results, fmt.Errorf("engine: verify before repair: %w", err)
	}

	var toRepair []uuid.UUID
	for _, r := range results {
		if !r.OK {
			toRepair = append(toRepair, r.ItemID)
		}
	}
	if len(toRepair) == 0 {
		return results, nil
	}

	if _, err := e.Store.ClaimRunByID(ctx, e.Scope, runID, workerID); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return results, fmt.Errorf("%w: %s (repair claims the run the same way resume does)", ErrNotClaimable, runID)
		}
		return results, fmt.Errorf("engine: claim run for repair: %w", err)
	}

	var failures []ItemFailure
	for _, itemID := range toRepair {
		item, err := e.Store.GetTransferItem(ctx, e.Scope, itemID)
		if err != nil {
			failures = append(failures, ItemFailure{SrcKey: itemID.String(), Err: err})
			continue
		}
		if _, err := e.Store.DeleteChunkStatesForItem(ctx, e.Scope, itemID); err != nil {
			failures = append(failures, ItemFailure{SrcKey: item.SrcKey, Err: fmt.Errorf("clear stale chunk state: %w", err)})
			continue
		}
		if err := e.Store.ResetTransferItemToPending(ctx, e.Scope, itemID); err != nil {
			failures = append(failures, ItemFailure{SrcKey: item.SrcKey, Err: fmt.Errorf("reset to pending: %w", err)})
			continue
		}
	}

	if err := e.Transfer(ctx, runID, src, dst, opts); err != nil {
		failures = append(failures, ItemFailure{SrcKey: "(repaired items)", Err: err})
	}

	if len(failures) > 0 {
		return results, fmt.Errorf("engine: repair of run %s had %d failure(s): %w", runID, len(failures), errors.Join(failureErrors(failures)...))
	}

	// Re-verify so the caller (and the API/CLI surface) sees the POST-repair
	// state, not the stale pre-repair failures that triggered this call.
	finalResults, err := e.VerifyRun(ctx, runID, src, dst, level, algo)
	if err != nil {
		return results, fmt.Errorf("engine: verify after repair: %w", err)
	}
	return finalResults, nil
}

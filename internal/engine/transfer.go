package engine

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/deziss/movexa/internal/store"
	"github.com/deziss/movexa/internal/store/db"
	"github.com/deziss/movexa/pkg/connector"
	"github.com/deziss/movexa/pkg/movexatypes"
	"github.com/deziss/movexa/pkg/transport"
)

// TransferOptions configures one Transfer call. Parallelism <= 0 lets the
// chosen transport pick its own default (see pkg/transport.Task). OnProgress
// is called from a background goroutine as transports report progress —
// it must not block; `movexa run --watch` and the future SSE endpoint both
// consume this the same way.
type TransferOptions struct {
	Parallelism int
	OnProgress  func(transport.Progress)
}

// ItemFailure records one item's failure without aborting the whole run —
// see Transfer's doc comment on why a single bad object shouldn't sink an
// otherwise-successful migration of everything else.
type ItemFailure struct {
	SrcKey string
	Err    error
}

func (f ItemFailure) Error() string { return fmt.Sprintf("%s: %v", f.SrcKey, f.Err) }

// Transfer claims and transfers every pending transfer_item for runID, in a
// loop, until none remain. src and dst are the already-open Sessions from
// Plan (or re-opened by the caller — see internal/cli/run.go). One item
// failing does not abort the run: it's marked failed and Transfer continues
// with the rest, returning an aggregate error (a slice of ItemFailure
// wrapped in a single error) at the end if anything failed, so the caller
// can decide whether that's acceptable (--atomic callers roll back on any
// failure; the default is "best effort, report what didn't make it").
func (e *Engine) Transfer(ctx context.Context, runID uuid.UUID, src, dst connector.Session, opts TransferOptions) error {
	run, err := e.Store.GetRun(ctx, e.Scope, runID)
	if err != nil {
		return fmt.Errorf("engine: get run: %w", err)
	}
	tr := transport.Get(store.StrOrEmpty(run.Transport))
	if tr == nil {
		return fmt.Errorf("engine: transport %q is not registered in this build", store.StrOrEmpty(run.Transport))
	}

	// Encryption, transfer side: for a run that has a key envelope, read the
	// source through its ciphertext view. Everything below — the Stat that sizes
	// the task, the chunk layout derived from item.Size, and the digests the
	// transport reports — then happens in ciphertext units automatically, because
	// item.Size and item.ChunkSize were planned in those units (see
	// planWithSessions) and a transport moves exactly what it reads.
	src, err = e.encryptSourceFor(ctx, run, src)
	if err != nil {
		return fmt.Errorf("engine: prepare source: %w", err)
	}

	// Seed from the run's already-recorded progress, not zero — Resume calls
	// Transfer again for whatever's left pending after reconciling the
	// active/verifying set, and must not clobber the progress already
	// earned (including by this same run before a crash).
	bytesDone := run.BytesDone
	itemsDone := run.ItemsDone
	var failures []ItemFailure

	for {
		item, err := e.Store.ClaimTransferItem(ctx, e.Scope, runID)
		if errors.Is(err, pgx.ErrNoRows) {
			break
		}
		if err != nil {
			return fmt.Errorf("engine: claim transfer item: %w", err)
		}

		if err := e.transferOneItem(ctx, tr, src, dst, item, nil, opts); err != nil {
			failures = append(failures, ItemFailure{SrcKey: item.SrcKey, Err: err})
			e.Metrics.RecordItemResult(false)
			if failErr := e.Store.FailTransferItem(ctx, e.Scope, item.ID); failErr != nil {
				return fmt.Errorf("engine: mark item %s failed (after transfer error %v): %w", item.SrcKey, err, failErr)
			}
			continue
		}
		e.Metrics.RecordItemResult(true)

		bytesDone += item.Size
		itemsDone++
		if err := e.Store.UpdateRunProgress(ctx, e.Scope, runID, bytesDone, itemsDone); err != nil {
			return fmt.Errorf("engine: update run progress: %w", err)
		}
	}

	if len(failures) > 0 {
		return fmt.Errorf("engine: %d item(s) failed: %w", len(failures), errors.Join(failureErrors(failures)...))
	}
	return nil
}

func failureErrors(fs []ItemFailure) []error {
	errs := make([]error, len(fs))
	for i, f := range fs {
		errs[i] = f
	}
	return errs
}

// transferOneItem runs one already-claimed item's transfer end to end:
// (re)stat the source object, pre-register its chunk layout if it's
// chunked (so CountDoneChunks' total is right from the start — see
// pkg/transport.PlanChunks' doc comment), run the transport, flush the
// checkpoint sink, and commit. resumeToken is nil on a first attempt; the
// Resume stage (see resume.go) passes a reconciled one when continuing a
// crashed run.
func (e *Engine) transferOneItem(ctx context.Context, tr transport.Transport, src, dst connector.Session, item db.TransferItem, resumeToken *transport.ResumeToken, opts TransferOptions) error {
	srcObj, err := src.Stat(ctx, item.SrcKey)
	if err != nil {
		return fmt.Errorf("stat source %s: %w", item.SrcKey, err)
	}

	if movexatypes.ItemMode(item.Mode) == movexatypes.ItemChunked && resumeToken == nil {
		ranges := transport.PlanChunks(item.Size, item.ChunkSize)
		seeds := make([]store.ChunkSeed, len(ranges))
		for i, r := range ranges {
			seeds[i] = store.ChunkSeed{PartNum: int32(r.PartNum), Offset: r.Offset, Length: r.Length}
		}
		if err := e.Store.InitChunkStates(ctx, e.Scope, item.ID, seeds); err != nil {
			return fmt.Errorf("pre-register chunk layout: %w", err)
		}
	}

	sink := newBatchingSink(e.Store, e.Scope, item.ID, e.Metrics)
	prog := make(chan transport.Progress, 16)
	done := make(chan struct{})
	// Retries reported so far for THIS item, tracked locally because
	// transport.Progress.Retries is a running total for one item's transfer,
	// not a per-call delta — the same reason internal/worker diffs
	// Progress.BytesDone. Counted per item rather than globally so two items
	// in the same run cannot suppress each other's retries; and this goroutine
	// is the only writer, so no lock is needed.
	go func() {
		defer close(done)
		var countedRetries int
		for p := range prog {
			e.Metrics.RecordRetries(p.Retries, countedRetries)
			countedRetries = max(countedRetries, p.Retries)
			if opts.OnProgress != nil {
				opts.OnProgress(p)
			}
		}
	}()

	task := transport.Task{
		Src: src, Dst: dst, SrcObj: srcObj, DstKey: item.DstKey,
		Resume: resumeToken, Hash: connector.HashBLAKE3,
		ChunkSize: item.ChunkSize, Parallelism: opts.Parallelism,
	}
	result, transferErr := tr.Transfer(ctx, task, sink, prog)
	close(prog)
	<-done

	if flushErr := sink.Flush(ctx); flushErr != nil && transferErr == nil {
		transferErr = fmt.Errorf("flush final checkpoint: %w", flushErr)
	}
	if transferErr != nil {
		return transferErr
	}

	if err := e.Store.CompleteTransferItem(ctx, e.Scope, item.ID, result.Digest); err != nil {
		return fmt.Errorf("mark item complete: %w", err)
	}
	return nil
}

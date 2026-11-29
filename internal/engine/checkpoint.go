package engine

import (
	"context"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/deziss/movexa/internal/observ"
	"github.com/deziss/movexa/internal/store"
	"github.com/deziss/movexa/pkg/movexatypes"
	"github.com/deziss/movexa/pkg/transport"
)

// checkpointFlushInterval and checkpointFlushCount bound how long an
// in-flight chunk update can sit unflushed — see docs/ENGINE.md's Transfer
// section: "at most every ~200ms or 64 parts", never per-byte.
const (
	checkpointFlushInterval = 200 * time.Millisecond
	checkpointFlushCount    = 64
)

// batchingSink implements transport.CheckpointSink for a single
// transfer_item, batching CommitChunk calls into Store.UpsertChunkStates
// instead of writing one row per chunk. Phase 1 simplification: one sink per
// item rather than sharing one sink across concurrently-transferring items
// (the schema/store support cross-item batches — see UpsertChunkStates'
// doc comment — this just doesn't take advantage of it yet).
//
// Safe for concurrent CommitChunk calls (the parallel chunked transfer path
// calls it from multiple goroutines at once).
type batchingSink struct {
	store *store.Store
	// scope is the owning Engine's tenant scope, captured at construction:
	// this sink's writes happen on a timer goroutine that outlives the call
	// that created it, so it cannot read the scope off the Engine later.
	scope  store.Scope
	itemID uuid.UUID
	// metrics is likewise captured rather than read off the Engine, for the
	// same reason, and is nil for a caller that does not want counters.
	metrics *observ.Metrics

	mu      sync.Mutex
	pending []store.ChunkUpdate
	timer   *time.Timer
	flushMu sync.Mutex // serializes actual flush calls so the timer goroutine and an explicit Flush never race each other's DB write.
}

func newBatchingSink(s *store.Store, sc store.Scope, itemID uuid.UUID, m *observ.Metrics) *batchingSink {
	return &batchingSink{store: s, scope: sc, itemID: itemID, metrics: m}
}

func (b *batchingSink) CommitChunk(ctx context.Context, c transport.Chunk) error {
	b.mu.Lock()
	b.pending = append(b.pending, store.ChunkUpdate{
		ItemID: b.itemID, PartNum: int32(c.PartNum), Offset: c.Offset, Length: c.Length,
		Status: movexatypes.ChunkDone, Digest: c.Digest, ETag: c.ETag,
	})
	shouldFlush := len(b.pending) >= checkpointFlushCount
	if !shouldFlush && b.timer == nil {
		b.timer = time.AfterFunc(checkpointFlushInterval, func() { _ = b.Flush(context.Background()) })
	}
	b.mu.Unlock()

	if shouldFlush {
		return b.Flush(ctx)
	}
	return nil
}

// SetUploadID implements transport.CheckpointSink by persisting uploadID to
// this item's dst_temp column — reused for exactly the same "where a
// crash-recovered resume finds its anchor" purpose local's staging file path
// serves, except an upload ID can't be recomputed from the key so it must be
// written durably before any part upload starts (see CheckpointSink's doc
// comment). Called at most once per item (a fresh multipart upload only
// happens once); safe to call outside the batching path since it's a single
// direct write, not something worth coalescing.
func (b *batchingSink) SetUploadID(ctx context.Context, uploadID string) error {
	return b.store.SetTransferItemDstTemp(ctx, b.scope, b.itemID, uploadID)
}

// Flush writes whatever's pending right now. Safe to call even with nothing
// pending (a no-op) — the engine calls this once explicitly after an item's
// transfer completes, to guarantee every chunk is durable before checking
// CountDoneChunks and issuing the atomic commit.
func (b *batchingSink) Flush(ctx context.Context) error {
	b.flushMu.Lock()
	defer b.flushMu.Unlock()

	b.mu.Lock()
	batch := b.pending
	b.pending = nil
	if b.timer != nil {
		b.timer.Stop()
		b.timer = nil
	}
	b.mu.Unlock()

	if len(batch) == 0 {
		return nil
	}
	if err := b.store.UpsertChunkStates(ctx, b.scope, batch); err != nil {
		// The whole batch failed, so none of its chunks are durable — counted
		// as failed rather than not counted at all, because a chunk that never
		// lands is exactly what chunks_failed is for. The transfer itself fails
		// too (the transport aborts on a CommitChunk error), so this cannot
		// double-count against a chunk that later commits successfully.
		b.metrics.RecordChunkResults(len(batch), false)
		return err
	}
	b.metrics.RecordChunkResults(len(batch), true)
	return nil
}

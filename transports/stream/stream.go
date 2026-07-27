// Package stream implements the generic ranged Reader→Writer transport: the
// always-available floor transport (Fit never returns 0) that every other
// transport is judged against by the selector. See docs/ENGINE.md's
// Transfer section.
package stream

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"

	"github.com/zeebo/blake3"

	"github.com/deziss/movexa/pkg/connector"
	"github.com/deziss/movexa/pkg/transport"
)

// defaultParallelism is used when Task.Parallelism is 0.
const defaultParallelism = 4

// Transport is the generic stream transport.
type Transport struct{}

func New() *Transport { return &Transport{} }

func (t *Transport) Name() string { return "stream" }

// Fit is always at least 1 — stream is the transport of last resort, always
// correct even if not always fastest. internal/selector's overlay scoring
// (see pkg/transport/selector.go) is what actually prefers a more specific
// transport when one applies; Fit here just needs to never be the reason
// stream loses to nothing.
func (t *Transport) Fit(_ transport.Profile) int { return 10 }

func init() { transport.Register(New()) }

// Transfer reads t.SrcObj from t.Src and writes it to t.Dst under t.DstKey.
// For items at or under t.ChunkSize (or when t.ChunkSize <= 0), this is a
// single sequential pass. Larger items are split into t.ChunkSize pieces;
// when the destination Writer implements connector.RandomWriter, chunks
// transfer concurrently (bounded by t.Parallelism, default
// defaultParallelism); otherwise they transfer sequentially in order. Either
// way, NewWriter is called exactly once and Commit exactly once, per
// docs/CONNECTOR_GUIDE.md's contract.
func (t *Transport) Transfer(ctx context.Context, task transport.Task, ck transport.CheckpointSink, prog chan<- transport.Progress) (transport.Result, error) {
	size := task.SrcObj.Size
	writer, err := task.Dst.NewWriter(ctx, task.DstKey, 0, size, task.SrcObj)
	if err != nil {
		return transport.Result{}, fmt.Errorf("stream: open destination writer for %s: %w", task.DstKey, err)
	}

	chunkSize := task.ChunkSize
	if chunkSize <= 0 || size <= chunkSize {
		return t.transferWhole(ctx, task, writer, ck, prog)
	}

	rw, canParallel := writer.(connector.RandomWriter)
	if !canParallel {
		return t.transferChunkedSequential(ctx, task, writer, chunkSize, ck, prog)
	}
	return t.transferChunkedParallel(ctx, task, writer, rw, chunkSize, ck, prog)
}

// transferWhole handles items with no chunking: one read, one write, one
// hash, one commit.
func (t *Transport) transferWhole(ctx context.Context, task transport.Task, writer connector.Writer, ck transport.CheckpointSink, prog chan<- transport.Progress) (transport.Result, error) {
	r, err := task.Src.NewReader(ctx, task.SrcObj.Key, 0, 0)
	if err != nil {
		return transport.Result{}, fmt.Errorf("stream: open source reader for %s: %w", task.SrcObj.Key, err)
	}
	defer r.Close()

	hasher := blake3.New()
	written, err := io.Copy(io.MultiWriter(writer, hasher), r)
	if err != nil {
		_ = writer.Abort(ctx)
		return transport.Result{}, fmt.Errorf("stream: copy %s: %w", task.SrcObj.Key, err)
	}
	reportProgress(prog, task.DstKey, written, task.SrcObj.Size)

	digest := hasher.Sum(nil)
	if ck != nil {
		if err := ck.CommitChunk(ctx, transport.Chunk{PartNum: 1, Offset: 0, Length: written, Digest: digest}); err != nil {
			_ = writer.Abort(ctx)
			return transport.Result{}, fmt.Errorf("stream: checkpoint whole-item transfer: %w", err)
		}
	}

	obj, err := writer.Commit(ctx)
	if err != nil {
		return transport.Result{}, fmt.Errorf("stream: commit %s: %w", task.DstKey, err)
	}
	return transport.Result{Object: obj, Digest: digest, Bytes: written}, nil
}

type chunkPlan struct {
	partNum int
	offset  int64
	length  int64
}

func planChunks(size, chunkSize int64) []chunkPlan {
	n := int(size / chunkSize)
	if size%chunkSize != 0 {
		n++
	}
	plans := make([]chunkPlan, n)
	for i := 0; i < n; i++ {
		off := int64(i) * chunkSize
		length := chunkSize
		if off+length > size {
			length = size - off
		}
		plans[i] = chunkPlan{partNum: i + 1, offset: off, length: length}
	}
	return plans
}

// transferChunkedSequential is used when the destination doesn't support
// RandomWrite — chunking still happens (so checkpointing and progress
// reporting behave the same way), but one goroutine writes in strict part
// order via the plain io.Writer path.
func (t *Transport) transferChunkedSequential(ctx context.Context, task transport.Task, writer connector.Writer, chunkSize int64, ck transport.CheckpointSink, prog chan<- transport.Progress) (transport.Result, error) {
	plans := planChunks(task.SrcObj.Size, chunkSize)
	overall := blake3.New()
	var written int64

	for _, p := range plans {
		if err := ctx.Err(); err != nil {
			_ = writer.Abort(ctx)
			return transport.Result{}, err
		}
		leafDigest, n, err := copyOneChunk(ctx, task, writer, p)
		if err != nil {
			_ = writer.Abort(ctx)
			return transport.Result{}, err
		}
		written += n
		overall.Write(leafDigest)
		reportProgress(prog, task.DstKey, written, task.SrcObj.Size)
		if ck != nil {
			if err := ck.CommitChunk(ctx, transport.Chunk{PartNum: p.partNum, Offset: p.offset, Length: n, Digest: leafDigest}); err != nil {
				_ = writer.Abort(ctx)
				return transport.Result{}, fmt.Errorf("stream: checkpoint chunk %d: %w", p.partNum, err)
			}
		}
	}

	digest := overall.Sum(nil)
	obj, err := writer.Commit(ctx)
	if err != nil {
		return transport.Result{}, fmt.Errorf("stream: commit %s: %w", task.DstKey, err)
	}
	return transport.Result{Object: obj, Digest: digest, Bytes: written}, nil
}

// transferChunkedParallel fans chunk work out across a bounded worker pool,
// each worker reading its own chunk range from the source and WriteAt-ing
// into the shared destination Writer — safe because chunks are disjoint
// byte ranges (see connector.RandomWriter's doc comment).
func (t *Transport) transferChunkedParallel(ctx context.Context, task transport.Task, writer connector.Writer, rw connector.RandomWriter, chunkSize int64, ck transport.CheckpointSink, prog chan<- transport.Progress) (transport.Result, error) {
	plans := planChunks(task.SrcObj.Size, chunkSize)

	parallelism := task.Parallelism
	if parallelism <= 0 {
		parallelism = defaultParallelism
	}
	if parallelism > len(plans) {
		parallelism = len(plans)
	}

	type chunkResult struct {
		partNum int
		digest  []byte
		n       int64
		err     error
	}

	work := make(chan chunkPlan)
	results := make(chan chunkResult, len(plans))
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	var wg sync.WaitGroup
	for i := 0; i < parallelism; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for p := range work {
				digest, n, err := copyOneChunkRandom(ctx, task, rw, p)
				results <- chunkResult{partNum: p.partNum, digest: digest, n: n, err: err}
				if err != nil {
					cancel()
					return
				}
			}
		}()
	}
	go func() {
		defer close(work)
		for _, p := range plans {
			select {
			case work <- p:
			case <-ctx.Done():
				return
			}
		}
	}()
	go func() {
		wg.Wait()
		close(results)
	}()

	leaves := make([][]byte, len(plans))
	var written int64
	var firstErr error
	var doneCount int64
	for res := range results {
		if res.err != nil {
			if firstErr == nil {
				firstErr = res.err
			}
			continue
		}
		leaves[res.partNum-1] = res.digest
		written += res.n
		doneCount++
		reportProgress(prog, task.DstKey, written, task.SrcObj.Size)
		if ck != nil {
			p := plans[res.partNum-1]
			if err := ck.CommitChunk(ctx, transport.Chunk{PartNum: res.partNum, Offset: p.offset, Length: res.n, Digest: res.digest}); err != nil && firstErr == nil {
				firstErr = fmt.Errorf("stream: checkpoint chunk %d: %w", res.partNum, err)
			}
		}
	}

	if firstErr != nil {
		_ = writer.Abort(context.WithoutCancel(ctx))
		return transport.Result{}, firstErr
	}
	if doneCount != int64(len(plans)) {
		_ = writer.Abort(context.WithoutCancel(ctx))
		return transport.Result{}, errors.New("stream: not all chunks completed")
	}

	overall := blake3.New()
	for _, leaf := range leaves {
		overall.Write(leaf)
	}
	digest := overall.Sum(nil)

	obj, err := writer.Commit(context.WithoutCancel(ctx))
	if err != nil {
		return transport.Result{}, fmt.Errorf("stream: commit %s: %w", task.DstKey, err)
	}
	return transport.Result{Object: obj, Digest: digest, Bytes: written}, nil
}

func copyOneChunk(ctx context.Context, task transport.Task, w io.Writer, p chunkPlan) (digest []byte, n int64, err error) {
	r, err := task.Src.NewReader(ctx, task.SrcObj.Key, p.offset, p.length)
	if err != nil {
		return nil, 0, fmt.Errorf("stream: open source reader for chunk %d: %w", p.partNum, err)
	}
	defer r.Close()
	hasher := blake3.New()
	n, err = io.Copy(io.MultiWriter(w, hasher), r)
	if err != nil {
		return nil, 0, fmt.Errorf("stream: copy chunk %d: %w", p.partNum, err)
	}
	return hasher.Sum(nil), n, nil
}

func copyOneChunkRandom(ctx context.Context, task transport.Task, rw connector.RandomWriter, p chunkPlan) (digest []byte, n int64, err error) {
	r, err := task.Src.NewReader(ctx, task.SrcObj.Key, p.offset, p.length)
	if err != nil {
		return nil, 0, fmt.Errorf("stream: open source reader for chunk %d: %w", p.partNum, err)
	}
	defer r.Close()
	hasher := blake3.New()
	dest := io.NewOffsetWriter(rw, p.offset)
	n, err = io.Copy(io.MultiWriter(dest, hasher), r)
	if err != nil {
		return nil, 0, fmt.Errorf("stream: copy chunk %d: %w", p.partNum, err)
	}
	return hasher.Sum(nil), n, nil
}

func reportProgress(prog chan<- transport.Progress, key string, done, total int64) {
	if prog == nil {
		return
	}
	select {
	case prog <- transport.Progress{Key: key, BytesDone: done, BytesTotal: total}:
	default:
		// Best-effort per the CheckpointSink/Progress contract in
		// pkg/transport: a slow or absent consumer must never block the
		// transfer itself.
	}
}

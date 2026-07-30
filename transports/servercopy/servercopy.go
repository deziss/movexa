// Package servercopy implements the "servercopy" transport: a thin wrapper
// around a destination's connector.Copier that lets two same-backend
// sessions exchange an object without the bytes ever traversing Movexa. See
// pkg/connector/optional.go's Copier doc comment and docs/ENGINE.md's
// transport selector section.
package servercopy

import (
	"context"
	"fmt"
	"io"

	"github.com/zeebo/blake3"

	"github.com/deziss/movexa/pkg/connector"
	"github.com/deziss/movexa/pkg/transport"
)

// Transport is the servercopy transport.
type Transport struct{}

// New constructs the servercopy transport. Registered once at package init.
func New() *Transport { return &Transport{} }

func (t *Transport) Name() string { return "servercopy" }

// Fit scores highest of any transport (100) when both sides are the same
// backend and both report Caps.ServerCopy — zero bytes traverse Movexa, so
// nothing else can beat it on cost. Falls to 0 otherwise; internal/selector
// falls back to "multipart" or "stream" in that case.
func (t *Transport) Fit(p transport.Profile) int {
	if p.SameBackend && p.Src.ServerCopy && p.Dst.ServerCopy {
		return 100
	}
	return 0
}

func init() { transport.Register(New()) }

// Transfer delegates the entire copy to task.Dst's connector.Copier in one
// call — this is NOT a chunked transfer (there is exactly one "chunk": the
// whole item), matching how transports/stream's transferWhole reports a
// single checkpoint for a non-chunked transfer.
func (t *Transport) Transfer(ctx context.Context, task transport.Task, ck transport.CheckpointSink, prog chan<- transport.Progress) (transport.Result, error) {
	cp, ok := task.Dst.(connector.Copier)
	if !ok {
		return transport.Result{}, fmt.Errorf("servercopy: destination %T does not implement connector.Copier", task.Dst)
	}

	obj, err := cp.CopyFrom(ctx, task.Src, task.SrcObj.Key, task.DstKey, task.SrcObj)
	if err != nil {
		return transport.Result{}, fmt.Errorf("servercopy: copy %s -> %s: %w", task.SrcObj.Key, task.DstKey, err)
	}

	// The copy itself never routed bytes through Movexa, but
	// transfer_items.actual_digest must never be left empty: verify.go's
	// whole-item path compares a freshly re-read-and-hashed destination
	// against it, and an empty stored digest would make every subsequent
	// verify (and repair) call fail as a false "corruption" — not because
	// anything is wrong, but because there was never anything to compare
	// against. Pay one extra destination read now (cheap for a same-machine
	// reflink copy; a real but acceptable network cost for a same-region
	// S3-to-S3 CopyObject) to get a real BLAKE3 digest, the same way every
	// other transport in this codebase records one.
	digest, err := hashObject(ctx, task.Dst, task.DstKey)
	if err != nil {
		return transport.Result{}, fmt.Errorf("servercopy: hash copied object %s: %w", task.DstKey, err)
	}

	size := task.SrcObj.Size
	reportProgress(prog, task.DstKey, size, size)
	if ck != nil {
		// One checkpoint covering the whole item — mirrors
		// transports/stream's transferWhole (a non-chunked transfer still
		// gets exactly one PartNum:1 checkpoint, not zero, so
		// CountDoneChunks-style bookkeeping has something to see).
		if err := ck.CommitChunk(ctx, transport.Chunk{PartNum: 1, Offset: 0, Length: size, Digest: digest}); err != nil {
			return transport.Result{}, fmt.Errorf("servercopy: checkpoint %s: %w", task.DstKey, err)
		}
	}

	return transport.Result{Object: obj, Digest: digest, Bytes: size}, nil
}

func hashObject(ctx context.Context, sess connector.Session, key string) ([]byte, error) {
	r, err := sess.NewReader(ctx, key, 0, 0)
	if err != nil {
		return nil, err
	}
	defer r.Close()
	h := blake3.New()
	if _, err := io.Copy(h, r); err != nil {
		return nil, err
	}
	return h.Sum(nil), nil
}

// reportProgress is a best-effort, non-blocking send — identical convention
// to transports/stream's helper of the same name/shape.
func reportProgress(prog chan<- transport.Progress, key string, done, total int64) {
	if prog == nil {
		return
	}
	select {
	case prog <- transport.Progress{Key: key, BytesDone: done, BytesTotal: total}:
	default:
	}
}

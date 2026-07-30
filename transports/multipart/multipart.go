// Package multipart implements the "multipart" transport: it drives a
// destination's connector.MultipartResumer surface (S3 and equivalents)
// directly, instead of going through a destination connector.Writer the way
// transports/stream does. See docs/adr/0003-transport-libs.md for why S3
// needs this per-part control, and pkg/connector/optional.go's
// MultipartResumer doc comment for the resume-correctness contract this
// transport must honor.
package multipart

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

// defaultParallelism is used when Task.Parallelism is 0 — matches
// transports/stream's default.
const defaultParallelism = 4

// minPartSize is S3's own multipart minimum (5MiB), enforced on every part
// except the last (PlanChunks always makes the last range the remainder, so
// clamping chunkSize up to this floor before calling PlanChunks is enough to
// guarantee no EARLY part ever comes in under it).
const minPartSize int64 = 5 << 20

// fitThreshold mirrors internal/engine/plan.go's multipartThreshold (5MiB) —
// the point below which even a multipart-capable destination just gets a
// whole-object write, since S3's own multipart minimum part size means
// anything under this can't even split into two valid parts. These two
// values living in separate packages is a known, minor coupling (transports
// must not depend on internal/engine — see docs/ARCHITECTURE.md's ownership
// rules); keep them in sync if S3's minimum part size assumption ever
// changes, which in practice it won't.
const fitThreshold int64 = 5 << 20

// Transport is the multipart transport.
type Transport struct{}

// New constructs the multipart transport. Registered once at package init.
func New() *Transport { return &Transport{} }

func (t *Transport) Name() string { return "multipart" }

// Fit scores high only when the destination actually supports multipart and
// the largest file in the run is big enough for it to matter — see
// fitThreshold's doc comment. internal/selector.Select applies this
// alongside servercopy/stream's own scores; this transport never claims Fit
// for a destination that doesn't implement connector.MultipartResumer (Fit
// can't type-assert task.Dst since Profile only carries Caps, but
// Caps.Multipart is exactly the connector's own promise that the assertion
// in Transfer will succeed).
func (t *Transport) Fit(p transport.Profile) int {
	if p.Dst.Multipart && p.Files.LargestBytes > fitThreshold {
		return 85
	}
	return 0
}

func init() { transport.Register(New()) }

// Transfer drives task.Dst's MultipartResumer surface directly: InitUpload
// (or resume an existing upload via task.Resume), a bounded worker pool
// UploadPart-ing PlanChunks' part boundaries, then CompleteUpload. Mirrors
// transports/stream's transferChunkedParallel structure closely — see that
// function's comments for the worker-pool/checkpoint/progress conventions
// this follows.
func (t *Transport) Transfer(ctx context.Context, task transport.Task, ck transport.CheckpointSink, prog chan<- transport.Progress) (transport.Result, error) {
	mr, ok := task.Dst.(connector.MultipartResumer)
	if !ok {
		return transport.Result{}, fmt.Errorf("multipart: destination %T does not implement connector.MultipartResumer", task.Dst)
	}

	var uploadID string
	var seedParts []connector.PartETag
	if task.Resume != nil && task.Resume.UploadID != "" {
		// Resuming: task.Resume.UploadedParts is what the engine's
		// reconciliation already confirmed present on the destination via
		// ListParts (see docs/adr/0002-dest-as-source-of-truth-resume.md) —
		// authoritative, not re-verified here. Skip re-uploading those part
		// numbers; fold their ETags straight into the final CompleteUpload
		// call.
		uploadID = task.Resume.UploadID
		seedParts = task.Resume.UploadedParts
	} else {
		id, _, err := mr.InitUpload(ctx, task.DstKey, task.SrcObj.Size)
		if err != nil {
			return transport.Result{}, fmt.Errorf("multipart: init upload for %s: %w", task.DstKey, err)
		}
		uploadID = id
		// Persist BEFORE any part upload starts — see
		// transport.CheckpointSink.SetUploadID's doc comment on why an
		// upload ID (unlike a staging file's key-derived path) cannot be
		// recomputed on resume and must be durable the instant it's known.
		if ck != nil {
			if err := ck.SetUploadID(ctx, uploadID); err != nil {
				_ = mr.AbortUpload(context.WithoutCancel(ctx), task.DstKey, uploadID)
				return transport.Result{}, fmt.Errorf("multipart: persist upload id for %s: %w", task.DstKey, err)
			}
		}
	}

	chunkSize := task.ChunkSize
	if chunkSize <= 0 {
		chunkSize = defaultPartSizeFor(task.SrcObj.Size)
	}
	if chunkSize < minPartSize {
		chunkSize = minPartSize
	}
	plans := transport.PlanChunks(task.SrcObj.Size, chunkSize)

	seedByPart := make(map[int]connector.PartETag, len(seedParts))
	for _, p := range seedParts {
		seedByPart[p.PartNumber] = p
	}

	results := make([]connector.PartETag, len(plans))
	// leaves holds a BLAKE3 leaf per part, in part order, for the parts THIS
	// process actually uploaded. Seeded (resumed) parts have no entry here —
	// S3 exposes only an ETag for an already-uploaded part, never a
	// BLAKE3-comparable digest, so a resumed transfer's overall Result.Digest
	// necessarily covers only the bytes this attempt itself transferred, not
	// the full object. This is the multipart-resume analogue of
	// transports/servercopy's "no content digest" limitation: documented on
	// purpose rather than papered over, and worth revisiting alongside
	// internal/engine/verify.go if a resumed multipart upload's post-
	// transfer L1 verify needs a complete root. A fresh (non-resumed)
	// transfer always has every leaf present and produces a complete Merkle
	// root exactly like transports/stream's.
	leaves := make([][]byte, len(plans))
	var written int64
	var doneCount int64

	pending := make([]transport.ChunkRange, 0, len(plans))
	for _, p := range plans {
		if seed, ok := seedByPart[p.PartNum]; ok {
			results[p.PartNum-1] = seed
			written += seed.Size
			doneCount++
			reportProgress(prog, task.DstKey, written, task.SrcObj.Size)
			continue
		}
		pending = append(pending, p)
	}

	if len(pending) > 0 {
		if err := t.uploadPending(ctx, task, mr, uploadID, plans, pending, ck, prog, results, leaves, &written, &doneCount); err != nil {
			_ = mr.AbortUpload(context.WithoutCancel(ctx), task.DstKey, uploadID)
			return transport.Result{}, err
		}
	}

	if doneCount != int64(len(plans)) {
		_ = mr.AbortUpload(context.WithoutCancel(ctx), task.DstKey, uploadID)
		return transport.Result{}, errors.New("multipart: not all parts completed")
	}

	overall := blake3.New()
	for _, leaf := range leaves {
		if leaf != nil {
			overall.Write(leaf)
		}
	}
	digest := overall.Sum(nil)

	obj, err := mr.CompleteUpload(ctx, task.DstKey, uploadID, results)
	if err != nil {
		return transport.Result{}, fmt.Errorf("multipart: complete upload for %s: %w", task.DstKey, err)
	}
	return transport.Result{Object: obj, Digest: digest, Bytes: written}, nil
}

// uploadPending fans the not-yet-uploaded parts out across a bounded worker
// pool, mirroring transports/stream's transferChunkedParallel: each worker
// reads its own chunk range from the source and uploads it, checkpointing
// after each durably-uploaded part. results/leaves/written/doneCount are
// mutated in place (by index, one writer per index, so no lock is needed
// beyond what the results channel already serializes).
func (t *Transport) uploadPending(
	ctx context.Context, task transport.Task, mr connector.MultipartResumer, uploadID string,
	plans []transport.ChunkRange, pending []transport.ChunkRange, ck transport.CheckpointSink, prog chan<- transport.Progress,
	results []connector.PartETag, leaves [][]byte, written *int64, doneCount *int64,
) error {
	parallelism := task.Parallelism
	if parallelism <= 0 {
		parallelism = defaultParallelism
	}
	if parallelism > len(pending) {
		parallelism = len(pending)
	}

	type partResult struct {
		partNum int
		etag    connector.PartETag
		digest  []byte
		err     error
	}

	work := make(chan transport.ChunkRange)
	out := make(chan partResult, len(pending))
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	var wg sync.WaitGroup
	for i := 0; i < parallelism; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for p := range work {
				etag, digest, err := uploadOneChunk(ctx, task, mr, uploadID, p)
				out <- partResult{partNum: p.PartNum, etag: etag, digest: digest, err: err}
				if err != nil {
					cancel()
					return
				}
			}
		}()
	}
	go func() {
		defer close(work)
		for _, p := range pending {
			select {
			case work <- p:
			case <-ctx.Done():
				return
			}
		}
	}()
	go func() {
		wg.Wait()
		close(out)
	}()

	var firstErr error
	for res := range out {
		if res.err != nil {
			if firstErr == nil {
				firstErr = res.err
			}
			continue
		}
		results[res.partNum-1] = res.etag
		leaves[res.partNum-1] = res.digest
		*written += res.etag.Size
		*doneCount++
		reportProgress(prog, task.DstKey, *written, task.SrcObj.Size)
		if ck != nil {
			p := plans[res.partNum-1]
			if err := ck.CommitChunk(ctx, transport.Chunk{
				PartNum: res.partNum, Offset: p.Offset, Length: res.etag.Size, Digest: res.digest, ETag: res.etag.ETag,
			}); err != nil && firstErr == nil {
				firstErr = fmt.Errorf("multipart: checkpoint part %d: %w", res.partNum, err)
			}
		}
	}
	return firstErr
}

// uploadOneChunk reads one planned byte range from the source, tee-ing it
// through a BLAKE3 hasher (the Merkle leaf for this part) while
// UploadPart-ing it to the destination — the same digest convention
// transports/stream's copyOneChunk uses, so verification behaves identically
// regardless of which transport moved the bytes.
func uploadOneChunk(ctx context.Context, task transport.Task, mr connector.MultipartResumer, uploadID string, p transport.ChunkRange) (connector.PartETag, []byte, error) {
	r, err := task.Src.NewReader(ctx, task.SrcObj.Key, p.Offset, p.Length)
	if err != nil {
		return connector.PartETag{}, nil, fmt.Errorf("multipart: open source reader for part %d: %w", p.PartNum, err)
	}
	defer r.Close()

	// io.TeeReader: every byte UploadPart reads from Body is also written to
	// the BLAKE3 hasher, in the same order, before UploadPart's HTTP request
	// returns — the read-driven equivalent of transports/stream's
	// io.MultiWriter(w, hasher) (there, io.Copy drives the read loop; here,
	// the SDK's own HTTP body reader does).
	hasher := blake3.New()
	tee := io.TeeReader(r, hasher)
	etag, err := mr.UploadPart(ctx, task.DstKey, uploadID, p.PartNum, tee, p.Length)
	if err != nil {
		return connector.PartETag{}, nil, fmt.Errorf("multipart: upload part %d: %w", p.PartNum, err)
	}
	return etag, hasher.Sum(nil), nil
}

func defaultPartSizeFor(size int64) int64 {
	const targetParts = 16
	if size <= 0 {
		return minPartSize
	}
	return max(size/targetParts, minPartSize)
}

// reportProgress is a best-effort, non-blocking send — identical convention
// to transports/stream's helper of the same name/shape (see its comment):
// prog may not be read, and must never be allowed to block a transfer.
func reportProgress(prog chan<- transport.Progress, key string, done, total int64) {
	if prog == nil {
		return
	}
	select {
	case prog <- transport.Progress{Key: key, BytesDone: done, BytesTotal: total}:
	default:
	}
}

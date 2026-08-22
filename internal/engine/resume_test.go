package engine_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"os"
	"path/filepath"
	"testing"

	"github.com/zeebo/blake3"

	"github.com/deziss/movexa/internal/engine"
	"github.com/deziss/movexa/internal/store"
	"github.com/deziss/movexa/pkg/movexatypes"
	"github.com/deziss/movexa/pkg/transport"
)

// TestResumeReVerifiesRatherThanTrustingCheckpoints hand-constructs exactly
// the state a crashed chunked transfer would leave behind — some chunks
// genuinely done, one FALSELY marked done in Postgres while its on-disk
// bytes are actually wrong (simulating a torn write or bit-rot slipping
// past a stale checkpoint) — and asserts Resume catches it by re-reading and
// re-hashing from the real destination file rather than trusting the
// checkpoint row. See docs/adr/0002-dest-as-source-of-truth-resume.md; this
// is the property that ADR exists to guarantee. TestKill9Resume in
// test/e2e is the heavier, real-process complement to this fast, in-process
// version of the same guarantee.
func TestResumeReVerifiesRatherThanTrustingCheckpoints(t *testing.T) {
	srcRoot, dstRoot := t.TempDir(), t.TempDir()
	const chunkSize = 8 << 20 // matches engine.minChunkSize's default floor.
	content := make([]byte, chunkSize*3+1<<20)
	if _, err := rand.Read(content); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(srcRoot, "big.bin"), content, 0o644); err != nil {
		t.Fatal(err)
	}

	jobSpec := movexatypes.JobSpec{
		// Pinned to "stream": this test's whole point is per-chunk resume
		// reconciliation, which requires an actually-chunked item — "auto"
		// would now pick servercopy for same-backend file://->file://
		// (transports/servercopy is registered), which never chunks at all.
		Version: "1", Name: "resume-test", Mode: movexatypes.ModeOneshot, Transport: "stream",
		Source: movexatypes.EndpointSpec{URI: "file://" + srcRoot},
		Dest:   movexatypes.EndpointSpec{URI: "file://" + dstRoot},
	}
	s := testStore(t)
	sc := testScope(t, s)
	ctx := context.Background()
	_, runID := newRun(t, s, sc, jobSpec)
	e := engine.NewScoped(s, sc)

	result, err := e.Plan(ctx, runID, jobSpec)
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	defer result.Src.Close()
	defer result.Dst.Close()

	items, err := s.ListTransferItems(ctx, sc, runID)
	if err != nil || len(items) != 1 {
		t.Fatalf("ListTransferItems: err=%v len=%d, want 1 chunked item", err, len(items))
	}
	item := items[0]
	if item.Mode != "chunked" {
		t.Fatalf("item.Mode = %q, want chunked (test fixture must exceed the chunk threshold)", item.Mode)
	}

	plans := transport.PlanChunks(item.Size, item.ChunkSize)
	if len(plans) < 3 {
		t.Fatalf("only %d chunk(s) planned, want >= 3 to exercise done/corrupted/never-touched cases", len(plans))
	}

	// Hand-construct the crash: NewWriter's staging file, pre-sized, with
	// chunk 1's real bytes actually written, chunk 2's real bytes ALSO
	// written but checkpointed with a WRONG digest (the torn-write /
	// bit-rot case), and chunk 3+ left untouched.
	partialPath := filepath.Join(dstRoot, "big.bin.movexa-partial")
	partial, err := os.OpenFile(partialPath, os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatalf("create partial: %v", err)
	}
	if err := partial.Truncate(item.Size); err != nil {
		t.Fatalf("truncate partial: %v", err)
	}
	writeChunk := func(p transport.ChunkRange) []byte {
		if _, err := partial.WriteAt(content[p.Offset:p.Offset+p.Length], p.Offset); err != nil {
			t.Fatalf("write chunk %d to partial: %v", p.PartNum, err)
		}
		h := blake3.New()
		h.Write(content[p.Offset : p.Offset+p.Length])
		return h.Sum(nil)
	}
	realDigest1 := writeChunk(plans[0])
	realDigest2 := writeChunk(plans[1]) // bytes ARE correct on disk...
	if err := partial.Close(); err != nil {
		t.Fatalf("close partial: %v", err)
	}

	if err := s.InitChunkStates(ctx, sc, item.ID, allSeeds(plans)); err != nil {
		t.Fatalf("InitChunkStates: %v", err)
	}
	bogusDigest2 := append([]byte(nil), realDigest2...)
	bogusDigest2[0] ^= 0xFF // ...but the CHECKPOINTED digest for chunk 2 is wrong.
	if err := s.UpsertChunkStates(ctx, sc, []store.ChunkUpdate{
		{ItemID: item.ID, PartNum: int32(plans[0].PartNum), Offset: plans[0].Offset, Length: plans[0].Length, Status: movexatypes.ChunkDone, Digest: realDigest1, ETag: ""},
		{ItemID: item.ID, PartNum: int32(plans[1].PartNum), Offset: plans[1].Offset, Length: plans[1].Length, Status: movexatypes.ChunkDone, Digest: bogusDigest2, ETag: ""},
	}); err != nil {
		t.Fatalf("UpsertChunkStates: %v", err)
	}

	// Force the item into exactly the state a crash mid-transfer leaves it
	// in: active status, dst_temp recorded, but the run never got as far as
	// CompleteTransferItem.
	if err := s.SetTransferItemDstTemp(ctx, sc, item.ID, partialPath); err != nil {
		t.Fatalf("SetTransferItemDstTemp: %v", err)
	}
	if _, err := s.Pool().Exec(ctx, `UPDATE transfer_items SET status = 'active' WHERE id = $1`, item.ID); err != nil {
		t.Fatalf("force item active: %v", err)
	}
	if _, err := s.Pool().Exec(ctx, `UPDATE runs SET status = 'running', worker_id = 'crashed-worker', lease_expires = now() - interval '1 second' WHERE id = $1`, runID); err != nil {
		t.Fatalf("force run into an orphaned-lease state: %v", err)
	}

	if err := e.Resume(ctx, runID, "resuming-worker", result.Src, result.Dst, engine.TransferOptions{}); err != nil {
		t.Fatalf("Resume: %v", err)
	}

	got, err := os.ReadFile(filepath.Join(dstRoot, "big.bin"))
	if err != nil {
		t.Fatalf("read final dest: %v", err)
	}
	if !bytes.Equal(got, content) {
		t.Fatal("resumed transfer's final content does not match source byte-for-byte — a corrupted/falsely-checkpointed chunk was NOT caught")
	}

	final, err := s.GetTransferItem(ctx, sc, item.ID)
	if err != nil {
		t.Fatalf("GetTransferItem: %v", err)
	}
	if final.Status != "done" {
		t.Fatalf("final item status = %q, want done", final.Status)
	}

	// Engine.Resume, like Engine.Transfer, doesn't set a terminal run status
	// itself — that's the caller's decision (see internal/cli/resume.go,
	// which combines Resume's and VerifyRun's outcomes before calling
	// SetRunStatus). What Resume DOES own is progress accounting.
	run, err := s.GetRun(ctx, sc, runID)
	if err != nil {
		t.Fatalf("GetRun: %v", err)
	}
	if run.BytesDone != item.Size || run.ItemsDone != 1 {
		t.Fatalf("run progress = bytes=%d items=%d, want bytes=%d items=1", run.BytesDone, run.ItemsDone, item.Size)
	}
}

// TestResumeRestartsWholeItemFully covers the (deliberately unoptimized —
// see docs/ENGINE.md) whole-item resume path: a small, non-chunked item left
// active on crash just restarts from scratch rather than attempting
// byte-level resume.
func TestResumeRestartsWholeItemFully(t *testing.T) {
	srcRoot, dstRoot := t.TempDir(), t.TempDir()
	mustWrite(t, filepath.Join(srcRoot, "small.txt"), "hello resume")

	jobSpec := movexatypes.JobSpec{
		Version: "1", Name: "resume-whole-test", Mode: movexatypes.ModeOneshot,
		Source: movexatypes.EndpointSpec{URI: "file://" + srcRoot},
		Dest:   movexatypes.EndpointSpec{URI: "file://" + dstRoot},
	}
	s := testStore(t)
	sc := testScope(t, s)
	ctx := context.Background()
	_, runID := newRun(t, s, sc, jobSpec)
	e := engine.NewScoped(s, sc)

	result, err := e.Plan(ctx, runID, jobSpec)
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	defer result.Src.Close()
	defer result.Dst.Close()

	items, err := s.ListTransferItems(ctx, sc, runID)
	if err != nil || len(items) != 1 {
		t.Fatalf("ListTransferItems: err=%v len=%d", err, len(items))
	}
	if _, err := s.Pool().Exec(ctx, `UPDATE transfer_items SET status = 'active' WHERE id = $1`, items[0].ID); err != nil {
		t.Fatalf("force item active: %v", err)
	}
	if _, err := s.Pool().Exec(ctx, `UPDATE runs SET status = 'running', worker_id = 'crashed-worker', lease_expires = now() - interval '1 second' WHERE id = $1`, runID); err != nil {
		t.Fatalf("force orphaned lease: %v", err)
	}

	if err := e.Resume(ctx, runID, "resuming-worker", result.Src, result.Dst, engine.TransferOptions{}); err != nil {
		t.Fatalf("Resume: %v", err)
	}

	got, err := os.ReadFile(filepath.Join(dstRoot, "small.txt"))
	if err != nil || string(got) != "hello resume" {
		t.Fatalf("small.txt = %q, %v; want %q, nil", got, err, "hello resume")
	}
}

func allSeeds(plans []transport.ChunkRange) []store.ChunkSeed {
	seeds := make([]store.ChunkSeed, len(plans))
	for i, p := range plans {
		seeds[i] = store.ChunkSeed{PartNum: int32(p.PartNum), Offset: p.Offset, Length: p.Length}
	}
	return seeds
}

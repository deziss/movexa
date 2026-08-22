package engine_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"os"
	"path/filepath"
	"testing"

	"github.com/deziss/movexa/internal/engine"
	"github.com/deziss/movexa/pkg/movexatypes"
	"github.com/deziss/movexa/pkg/transport"
)

func planAndTransfer(t *testing.T, jobSpec movexatypes.JobSpec) (*engine.Engine, engine.PlanResult) {
	t.Helper()
	s := testStore(t)
	sc := testScope(t, s)
	_, runID := newRun(t, s, sc, jobSpec)

	e := engine.NewScoped(s, sc)
	result, err := e.Plan(context.Background(), runID, jobSpec)
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	t.Cleanup(func() { result.Src.Close(); result.Dst.Close() })

	if err := e.Transfer(context.Background(), runID, result.Src, result.Dst, engine.TransferOptions{}); err != nil {
		t.Fatalf("Transfer: %v", err)
	}
	return e, result
}

func TestTransferSmallFilesEndToEnd(t *testing.T) {
	srcRoot, dstRoot := t.TempDir(), t.TempDir()
	mustWrite(t, filepath.Join(srcRoot, "a.txt"), "aaa")
	mustWrite(t, filepath.Join(srcRoot, "sub", "b.txt"), "bbbbb")

	jobSpec := movexatypes.JobSpec{
		Version: "1", Name: "xfer1", Mode: movexatypes.ModeOneshot,
		Source: movexatypes.EndpointSpec{URI: "file://" + srcRoot},
		Dest:   movexatypes.EndpointSpec{URI: "file://" + dstRoot},
	}
	planAndTransfer(t, jobSpec)

	gotA, err := os.ReadFile(filepath.Join(dstRoot, "a.txt"))
	if err != nil || string(gotA) != "aaa" {
		t.Fatalf("a.txt = %q, %v; want aaa, nil", gotA, err)
	}
	gotB, err := os.ReadFile(filepath.Join(dstRoot, "sub", "b.txt"))
	if err != nil || string(gotB) != "bbbbb" {
		t.Fatalf("sub/b.txt = %q, %v; want bbbbb, nil", gotB, err)
	}
}

func TestTransferMarksItemsDoneWithDigest(t *testing.T) {
	srcRoot, dstRoot := t.TempDir(), t.TempDir()
	mustWrite(t, filepath.Join(srcRoot, "a.txt"), "aaa")

	jobSpec := movexatypes.JobSpec{
		Version: "1", Name: "xfer2", Mode: movexatypes.ModeOneshot,
		Source: movexatypes.EndpointSpec{URI: "file://" + srcRoot},
		Dest:   movexatypes.EndpointSpec{URI: "file://" + dstRoot},
	}
	s := testStore(t)
	sc := testScope(t, s)
	_, runID := newRun(t, s, sc, jobSpec)
	e := engine.NewScoped(s, sc)

	result, err := e.Plan(context.Background(), runID, jobSpec)
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	defer result.Src.Close()
	defer result.Dst.Close()

	if err := e.Transfer(context.Background(), runID, result.Src, result.Dst, engine.TransferOptions{}); err != nil {
		t.Fatalf("Transfer: %v", err)
	}

	items, err := s.ListTransferItems(context.Background(), sc, runID)
	if err != nil {
		t.Fatalf("ListTransferItems: %v", err)
	}
	if len(items) != 1 {
		t.Fatalf("len(items) = %d, want 1", len(items))
	}
	if items[0].Status != "done" {
		t.Fatalf("status = %q, want done", items[0].Status)
	}
	if len(items[0].ActualDigest) == 0 {
		t.Fatal("ActualDigest is empty after a successful transfer")
	}
	if items[0].BytesDone != items[0].Size {
		t.Fatalf("BytesDone = %d, want %d (== Size)", items[0].BytesDone, items[0].Size)
	}

	run, err := s.GetRun(context.Background(), sc, runID)
	if err != nil {
		t.Fatalf("GetRun: %v", err)
	}
	if run.BytesDone != 3 || run.ItemsDone != 1 {
		t.Fatalf("run progress = bytes=%d items=%d, want bytes=3 items=1", run.BytesDone, run.ItemsDone)
	}
}

func TestTransferChunkedLargeFileEndToEnd(t *testing.T) {
	srcRoot, dstRoot := t.TempDir(), t.TempDir()
	content := make([]byte, 20<<20) // 20MiB -> chunked, several parts at the default chunk size.
	if _, err := rand.Read(content); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(srcRoot, "big.bin"), content, 0o644); err != nil {
		t.Fatal(err)
	}

	jobSpec := movexatypes.JobSpec{
		Version: "1", Name: "xfer3", Mode: movexatypes.ModeOneshot,
		Source: movexatypes.EndpointSpec{URI: "file://" + srcRoot},
		Dest:   movexatypes.EndpointSpec{URI: "file://" + dstRoot},
	}
	s := testStore(t)
	sc := testScope(t, s)
	_, runID := newRun(t, s, sc, jobSpec)
	e := engine.NewScoped(s, sc)

	result, err := e.Plan(context.Background(), runID, jobSpec)
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	defer result.Src.Close()
	defer result.Dst.Close()

	var progressUpdates int
	opts := engine.TransferOptions{Parallelism: 4, OnProgress: func(transport.Progress) { progressUpdates++ }}
	if err := e.Transfer(context.Background(), runID, result.Src, result.Dst, opts); err != nil {
		t.Fatalf("Transfer: %v", err)
	}
	if progressUpdates == 0 {
		t.Error("OnProgress was never called for a 20MiB chunked transfer")
	}

	got, err := os.ReadFile(filepath.Join(dstRoot, "big.bin"))
	if err != nil {
		t.Fatalf("read dest: %v", err)
	}
	if !bytes.Equal(got, content) {
		t.Fatal("dest content does not match source byte-for-byte")
	}

	items, err := s.ListTransferItems(context.Background(), sc, runID)
	if err != nil || len(items) != 1 {
		t.Fatalf("ListTransferItems: %v, len=%d", err, len(items))
	}
	if items[0].Status != "done" {
		t.Fatalf("status = %q, want done", items[0].Status)
	}

	chunks, err := s.GetChunkStatesForItem(context.Background(), sc, items[0].ID)
	if err != nil {
		t.Fatalf("GetChunkStatesForItem: %v", err)
	}
	if len(chunks) == 0 {
		t.Fatal("no chunk_state rows for a chunked transfer")
	}
	for _, c := range chunks {
		if c.Status != "done" {
			t.Errorf("chunk part_num=%d status = %q, want done", c.PartNum, c.Status)
		}
		if len(c.Digest) == 0 {
			t.Errorf("chunk part_num=%d has no digest", c.PartNum)
		}
	}

	done, total, err := s.CountDoneChunks(context.Background(), sc, items[0].ID)
	if err != nil {
		t.Fatalf("CountDoneChunks: %v", err)
	}
	if done != total || total != int64(len(chunks)) {
		t.Fatalf("CountDoneChunks = (%d, %d), want (%d, %d)", done, total, len(chunks), len(chunks))
	}
}

func TestTransferOneFailureDoesNotAbortOtherItems(t *testing.T) {
	srcRoot, dstRoot := t.TempDir(), t.TempDir()
	mustWrite(t, filepath.Join(srcRoot, "good.txt"), "fine")
	mustWrite(t, filepath.Join(srcRoot, "also-good.txt"), "also fine")

	jobSpec := movexatypes.JobSpec{
		Version: "1", Name: "xfer4", Mode: movexatypes.ModeOneshot,
		Source: movexatypes.EndpointSpec{URI: "file://" + srcRoot},
		Dest:   movexatypes.EndpointSpec{URI: "file://" + dstRoot},
	}
	s := testStore(t)
	sc := testScope(t, s)
	_, runID := newRun(t, s, sc, jobSpec)
	e := engine.NewScoped(s, sc)

	result, err := e.Plan(context.Background(), runID, jobSpec)
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	defer result.Src.Close()
	defer result.Dst.Close()

	// Delete the source file out from under the plan after planning but
	// before transfer, to force exactly one item to fail (source vanished)
	// while proving the other still transfers successfully.
	if err := os.Remove(filepath.Join(srcRoot, "good.txt")); err != nil {
		t.Fatal(err)
	}

	err = e.Transfer(context.Background(), runID, result.Src, result.Dst, engine.TransferOptions{})
	if err == nil {
		t.Fatal("Transfer: expected an aggregate error reporting the missing-source failure, got nil")
	}

	if _, statErr := os.Stat(filepath.Join(dstRoot, "also-good.txt")); statErr != nil {
		t.Fatalf("also-good.txt should have transferred despite good.txt's failure: %v", statErr)
	}

	items, listErr := s.ListTransferItems(context.Background(), sc, runID)
	if listErr != nil {
		t.Fatalf("ListTransferItems: %v", listErr)
	}
	var sawFailed, sawDone bool
	for _, it := range items {
		switch it.SrcKey {
		case "good.txt":
			if it.Status != "failed" {
				t.Errorf("good.txt status = %q, want failed", it.Status)
			}
			sawFailed = it.Status == "failed"
		case "also-good.txt":
			if it.Status != "done" {
				t.Errorf("also-good.txt status = %q, want done", it.Status)
			}
			sawDone = it.Status == "done"
		}
	}
	if !sawFailed || !sawDone {
		t.Fatalf("expected one failed and one done item, items=%+v", items)
	}
}

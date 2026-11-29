package engine_test

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/deziss/movexa/internal/engine"
	"github.com/deziss/movexa/pkg/connector"
	"github.com/deziss/movexa/pkg/movexatypes"
)

func TestVerifyItemPassesForUncorruptedWholeItem(t *testing.T) {
	srcRoot, dstRoot := t.TempDir(), t.TempDir()
	mustWrite(t, filepath.Join(srcRoot, "a.txt"), "aaa")

	jobSpec := movexatypes.JobSpec{
		Version: "1", Name: "verify1", Mode: movexatypes.ModeOneshot,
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
	if err != nil || len(items) != 1 {
		t.Fatalf("ListTransferItems: %v, len=%d", err, len(items))
	}

	vr, err := e.VerifyItem(context.Background(), result.Src, result.Dst, items[0], movexatypes.LevelL1, connector.HashBLAKE3)
	if err != nil {
		t.Fatalf("VerifyItem: %v", err)
	}
	if !vr.OK {
		t.Fatalf("VerifyItem.OK = false, want true (detail: %s)", vr.Detail)
	}
}

func TestVerifyItemDetectsWholeItemCorruption(t *testing.T) {
	srcRoot, dstRoot := t.TempDir(), t.TempDir()
	mustWrite(t, filepath.Join(srcRoot, "a.txt"), "original-content")

	jobSpec := movexatypes.JobSpec{
		Version: "1", Name: "verify2", Mode: movexatypes.ModeOneshot,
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

	// Corrupt the destination directly on disk, simulating bitrot/a bad
	// disk/an out-of-band modification — same length so L0 (size) can't
	// catch it, only L1 (content) should.
	if err := os.WriteFile(filepath.Join(dstRoot, "a.txt"), []byte("CORRUPTED-content"), 0o644); err != nil {
		t.Fatal(err)
	}

	items, _ := s.ListTransferItems(context.Background(), sc, runID)
	vr, err := e.VerifyItem(context.Background(), result.Src, result.Dst, items[0], movexatypes.LevelL1, connector.HashBLAKE3)
	if err != nil {
		t.Fatalf("VerifyItem: %v", err)
	}
	if vr.OK {
		t.Fatal("VerifyItem.OK = true, want false — destination was corrupted")
	}
}

func TestVerifyItemPinpointsBadChunk(t *testing.T) {
	srcRoot, dstRoot := t.TempDir(), t.TempDir()
	content := make([]byte, 20<<20) // 20MiB -> chunked (several parts).
	for i := range content {
		content[i] = byte(i % 251)
	}
	if err := os.WriteFile(filepath.Join(srcRoot, "big.bin"), content, 0o644); err != nil {
		t.Fatal(err)
	}

	jobSpec := movexatypes.JobSpec{
		// Pinned to "stream": this test's whole point is pinpointing a bad
		// CHUNK, which requires an actually-chunked item — "auto" would now
		// pick servercopy for same-backend file://->file:// (transports/
		// servercopy is registered), which never chunks at all.
		Version: "1", Name: "verify3", Mode: movexatypes.ModeOneshot, Transport: "stream",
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

	items, _ := s.ListTransferItems(context.Background(), sc, runID)
	chunksBefore, err := s.GetChunkStatesForItem(context.Background(), sc, items[0].ID)
	if err != nil || len(chunksBefore) < 2 {
		t.Fatalf("expected at least 2 chunks for a 20MiB file, got %d (err=%v)", len(chunksBefore), err)
	}

	// Corrupt exactly the byte range covered by the SECOND chunk, in place,
	// preserving overall file size — only that chunk's re-hash should fail.
	target := chunksBefore[1]
	f, err := os.OpenFile(filepath.Join(dstRoot, "big.bin"), os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	corrupt := bytes.Repeat([]byte{0xFF}, int(target.LengthB))
	if _, err := f.WriteAt(corrupt, target.OffsetB); err != nil {
		t.Fatal(err)
	}
	f.Close()

	vr, err := e.VerifyItem(context.Background(), result.Src, result.Dst, items[0], movexatypes.LevelL1, connector.HashBLAKE3)
	if err != nil {
		t.Fatalf("VerifyItem: %v", err)
	}
	if vr.OK {
		t.Fatal("VerifyItem.OK = true, want false")
	}
	if len(vr.BadChunks) != 1 || vr.BadChunks[0] != int(target.PartNum) {
		t.Fatalf("BadChunks = %v, want exactly [%d]", vr.BadChunks, target.PartNum)
	}
}

func TestVerifyItemL2DetectsPermissionMismatch(t *testing.T) {
	srcRoot, dstRoot := t.TempDir(), t.TempDir()
	mustWrite(t, filepath.Join(srcRoot, "a.txt"), "content")

	jobSpec := movexatypes.JobSpec{
		Version: "1", Name: "verify4", Mode: movexatypes.ModeOneshot,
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

	// 0400 vs 0644, not 0600 vs 0644: Windows' read-only attribute can only
	// express "writable" or "not", and Go reports those as 0666 and 0444
	// respectively, so the owner-only-vs-owner-and-group distinction this test
	// used to make is invisible there. A read-only-vs-writable split is
	// representable on every platform and still exercises the same L2 rule.
	src := filepath.Join(srcRoot, "a.txt")
	dst := filepath.Join(dstRoot, "a.txt")
	// The read-only file would make t.TempDir's RemoveAll fail on Windows, and
	// cleanups run LIFO, so these run before the directories are removed.
	t.Cleanup(func() { os.Chmod(src, 0o666); os.Chmod(dst, 0o666) })
	if err := os.Chmod(dst, 0o400); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(src, 0o644); err != nil {
		t.Fatal(err)
	}

	items, _ := s.ListTransferItems(context.Background(), sc, runID)
	vr, err := e.VerifyItem(context.Background(), result.Src, result.Dst, items[0], movexatypes.LevelL2, connector.HashBLAKE3)
	if err != nil {
		t.Fatalf("VerifyItem: %v", err)
	}
	if vr.OK {
		t.Fatal("VerifyItem.OK = true, want false — permissions differ (0400 vs 0644)")
	}
}

func TestVerifyRunSkipsNonDoneItems(t *testing.T) {
	srcRoot, dstRoot := t.TempDir(), t.TempDir()
	mustWrite(t, filepath.Join(srcRoot, "good.txt"), "fine")
	mustWrite(t, filepath.Join(srcRoot, "vanish.txt"), "will fail transfer")

	jobSpec := movexatypes.JobSpec{
		Version: "1", Name: "verify5", Mode: movexatypes.ModeOneshot,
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

	if err := os.Remove(filepath.Join(srcRoot, "vanish.txt")); err != nil {
		t.Fatal(err)
	}
	_ = e.Transfer(context.Background(), runID, result.Src, result.Dst, engine.TransferOptions{}) // expect a partial failure; ignore the aggregate error here.

	results, err := e.VerifyRun(context.Background(), runID, result.Src, result.Dst, movexatypes.LevelL1, connector.HashBLAKE3)
	if err != nil {
		t.Fatalf("VerifyRun: %v", err)
	}
	if len(results) != 1 {
		t.Fatalf("VerifyRun returned %d results, want 1 (only the successfully-transferred item)", len(results))
	}
	if !results[0].OK {
		t.Fatalf("VerifyRun result = %+v, want OK", results[0])
	}

	run, err := s.GetRun(context.Background(), sc, runID)
	if err != nil {
		t.Fatalf("GetRun: %v", err)
	}
	if run.Status != "verifying" {
		t.Fatalf("run.Status = %q, want verifying", run.Status)
	}
}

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
)

// TestRepairDetectsAndFixesPostHocCorruption simulates bit-rot: a
// successfully-completed item whose destination bytes are corrupted some
// time AFTER the transfer finished (not a crash mid-transfer — that's
// Resume's job, covered by resume_test.go). VerifyRun must catch it and
// Repair must fix it by re-transferring from the source.
func TestRepairDetectsAndFixesPostHocCorruption(t *testing.T) {
	srcRoot, dstRoot := t.TempDir(), t.TempDir()
	content := make([]byte, 1<<20) // 1MiB, whole-item (below the chunk threshold).
	if _, err := rand.Read(content); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(srcRoot, "data.bin"), content, 0o644); err != nil {
		t.Fatal(err)
	}

	jobSpec := movexatypes.JobSpec{
		Version: "1", Name: "repair-test", Mode: movexatypes.ModeOneshot,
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

	if err := e.Transfer(ctx, runID, result.Src, result.Dst, engine.TransferOptions{}); err != nil {
		t.Fatalf("Transfer: %v", err)
	}

	// Corrupt the ALREADY-COMMITTED destination file directly — bit-rot,
	// not a crash mid-transfer.
	dstPath := filepath.Join(dstRoot, "data.bin")
	corrupted := append([]byte(nil), content...)
	corrupted[0] ^= 0xFF
	corrupted[len(corrupted)/2] ^= 0xFF
	if err := os.WriteFile(dstPath, corrupted, 0o644); err != nil {
		t.Fatalf("corrupt dest: %v", err)
	}

	preResults, err := e.VerifyRun(ctx, runID, result.Src, result.Dst, movexatypes.LevelL1, "blake3")
	if err != nil {
		t.Fatalf("VerifyRun (pre-repair): %v", err)
	}
	if len(preResults) != 1 || preResults[0].OK {
		t.Fatalf("VerifyRun (pre-repair) = %+v, want exactly one FAILED result", preResults)
	}

	postResults, err := e.Repair(ctx, runID, "repair-test-worker", result.Src, result.Dst, movexatypes.LevelL1, "blake3", engine.TransferOptions{})
	if err != nil {
		t.Fatalf("Repair: %v", err)
	}
	if len(postResults) != 1 || !postResults[0].OK {
		t.Fatalf("Repair's post-repair verification = %+v, want exactly one OK result", postResults)
	}

	got, err := os.ReadFile(dstPath)
	if err != nil {
		t.Fatalf("read repaired dest: %v", err)
	}
	if !bytes.Equal(got, content) {
		t.Fatal("repaired content does not match source byte-for-byte")
	}
}

// TestRepairIsNoOpWhenNothingIsBad confirms Repair doesn't touch anything
// (and doesn't even need to claim the run) when verification already passes.
func TestRepairIsNoOpWhenNothingIsBad(t *testing.T) {
	srcRoot, dstRoot := t.TempDir(), t.TempDir()
	mustWrite(t, filepath.Join(srcRoot, "fine.txt"), "all good")

	jobSpec := movexatypes.JobSpec{
		Version: "1", Name: "repair-noop-test", Mode: movexatypes.ModeOneshot,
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

	if err := e.Transfer(ctx, runID, result.Src, result.Dst, engine.TransferOptions{}); err != nil {
		t.Fatalf("Transfer: %v", err)
	}

	results, err := e.Repair(ctx, runID, "repair-noop-worker", result.Src, result.Dst, movexatypes.LevelL1, "blake3", engine.TransferOptions{})
	if err != nil {
		t.Fatalf("Repair: %v", err)
	}
	if len(results) != 1 || !results[0].OK {
		t.Fatalf("Repair (nothing bad) = %+v, want exactly one OK result", results)
	}
}

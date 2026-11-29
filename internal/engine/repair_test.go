package engine_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/deziss/movexa/internal/engine"
	"github.com/deziss/movexa/pkg/connector"
	"github.com/deziss/movexa/pkg/movexatypes"
)

// repairWithRetry calls Engine.Repair at L1/blake3, retrying only while the
// failure is that another lease holder still owns the run.
//
// Repair claims the run the way resume does, and ClaimRun/ClaimRunByID are
// deliberately tenant-agnostic because production has one shared work queue (see
// Store.RenewLease's comment for why that is correct there). When packages run in
// parallel against one Postgres -- what `go test ./...` does on a dev box, and
// what Taskfile.yml's `test` target deliberately avoids with -p 1 -- another
// package's claim loop can claim a run this package just planned and take a live
// lease on it, so the claim inside Repair fails for a reason that has nothing to
// do with what the calling test asserts. TestRepairDetectsAndFixesPostHocCorruption
// failed for exactly that reason, intermittently and unreproducibly, for as long
// as the suite has existed.
//
// Retrying is not a test-only workaround: internal/cli/verify.go treats
// ErrNotClaimable as "nothing was touched, the caller may retry", so this mirrors
// the supported response to the same condition.
func repairWithRetry(ctx context.Context, t *testing.T, e *engine.Engine, runID uuid.UUID, workerID string, src, dst connector.Session) []movexatypes.VerifyResult {
	t.Helper()
	// One full store.DefaultLeaseSeconds (30s) plus margin. RenewLease only
	// extends a lease while the run is 'running', and Repair's own VerifyRun has
	// already moved it to 'verifying' by the first retry, so a foreign holder
	// cannot renew and the lease expires on its own.
	deadline := time.Now().Add(45 * time.Second)
	for {
		results, err := e.Repair(ctx, runID, workerID, src, dst, movexatypes.LevelL1, connector.HashBLAKE3, engine.TransferOptions{})
		switch {
		case err == nil:
			return results
		case !errors.Is(err, engine.ErrNotClaimable):
			t.Fatalf("Repair: %v", err)
		case time.Now().After(deadline):
			t.Fatalf("Repair: still not claimable after 30s of retries: %v", err)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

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

	// repairWithRetry, not a direct Repair call: this test's run is `planned`
	// when Repair claims it, and ClaimRun is tenant-agnostic by design, so
	// another package's claim loop running against the same shared Postgres can
	// hold a live lease. That is what made this test fail intermittently under
	// `go test ./...` (CI's -p 1 hides it) — see repairWithRetry's comment in
	// crypto_test.go.
	postResults := repairWithRetry(ctx, t, e, runID, "repair-test-worker", result.Src, result.Dst)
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

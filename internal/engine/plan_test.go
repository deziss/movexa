package engine_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/deziss/movexa/internal/engine"
	"github.com/deziss/movexa/internal/store"
	"github.com/deziss/movexa/pkg/movexatypes"

	_ "github.com/deziss/movexa/internal/connreg"
)

func testStore(t *testing.T) *store.Store {
	t.Helper()
	url := os.Getenv("MOVEXA_TEST_DB_URL")
	if url == "" {
		url = "postgres://movexa:movexa@localhost:55432/movexa_db?sslmode=disable"
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	s, err := store.Open(ctx, url)
	if err != nil {
		t.Skipf("no reachable test Postgres at %s: %v", url, err)
	}
	t.Cleanup(s.Close)
	return s
}

// testScope resolves the 'default' tenant migration 000003 creates and
// returns a store.Scope for it. Every Store method takes one (the zero Scope
// is rejected — see internal/store/scope.go), and these tests deliberately
// use a CONCRETE tenant rather than store.CrossTenant() so that every query's
// tenant guard — including the joins through jobs.tenant_id on the
// runs/plan_items/transfer_items/chunk_state hot path — is actually exercised
// here, not just in the isolation test. Cross-tenant behaviour is covered by
// internal/store's TestTenantIsolation.
func testScope(t *testing.T, s *store.Store) store.Scope {
	t.Helper()
	id, err := s.ResolveTenantID(context.Background(), store.DefaultTenantName)
	if err != nil {
		t.Fatalf("resolve default tenant %q (has migration 000003 run?): %v", store.DefaultTenantName, err)
	}
	return store.ForTenant(id)
}

func mustWrite(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

func newRun(t *testing.T, s *store.Store, sc store.Scope, jobSpec movexatypes.JobSpec) (jobID, runID [16]byte) {
	t.Helper()
	ctx := context.Background()
	job, err := s.CreateJob(ctx, sc, jobSpec.Name, jobSpec, "", "test")
	if err != nil {
		t.Fatalf("CreateJob: %v", err)
	}
	run, err := s.CreateRun(ctx, sc, job.ID)
	if err != nil {
		t.Fatalf("CreateRun: %v", err)
	}
	return job.ID, run.ID
}

func TestPlanAllCreatesOnEmptyDestination(t *testing.T) {
	s := testStore(t)
	sc := testScope(t, s)
	srcRoot, dstRoot := t.TempDir(), t.TempDir()
	mustWrite(t, filepath.Join(srcRoot, "a.txt"), "aaa")
	mustWrite(t, filepath.Join(srcRoot, "sub", "b.txt"), "bbbbb")

	jobSpec := movexatypes.JobSpec{
		Version: "1", Name: "t", Mode: movexatypes.ModeOneshot,
		Source: movexatypes.EndpointSpec{URI: "file://" + srcRoot},
		Dest:   movexatypes.EndpointSpec{URI: "file://" + dstRoot},
	}
	_, runID := newRun(t, s, sc, jobSpec)

	e := engine.NewScoped(s, sc)
	result, err := e.Plan(context.Background(), runID, jobSpec)
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	defer result.Src.Close()
	defer result.Dst.Close()

	if result.Plan.Counts.Create != 2 {
		t.Fatalf("Counts.Create = %d, want 2 (got %+v)", result.Plan.Counts.Create, result.Plan.Counts)
	}
	// Both sides are file:// (same backend, both report ServerCopy) and
	// transports/servercopy is registered — it correctly wins over "stream"
	// for a same-filesystem copy (see internal/selector's SameBackend rule);
	// this assertion isn't this test's real point (Counts.Create is), so it
	// just needs to be a real registered transport, not stream specifically.
	if result.Plan.Transport != "servercopy" {
		t.Fatalf("Transport = %q, want servercopy (same-backend file://->file://, both sides support server-side copy)", result.Plan.Transport)
	}
	if result.Plan.TotalBytes != 8 {
		t.Fatalf("TotalBytes = %d, want 8 (3+5)", result.Plan.TotalBytes)
	}

	run, err := s.GetRun(context.Background(), sc, runID)
	if err != nil {
		t.Fatalf("GetRun: %v", err)
	}
	if run.Status != "planned" {
		t.Fatalf("run.Status = %q, want planned", run.Status)
	}

	items, err := s.ListTransferItems(context.Background(), sc, runID)
	if err != nil {
		t.Fatalf("ListTransferItems: %v", err)
	}
	if len(items) != 2 {
		t.Fatalf("len(transfer_items) = %d, want 2", len(items))
	}
	for _, it := range items {
		// Servercopy items are always "serverside" regardless of size — a
		// server-side copy is one atomic operation either way, unlike
		// stream's size-based whole/chunked split.
		if it.Mode != "serverside" {
			t.Errorf("item %s mode = %q, want serverside (transport is servercopy)", it.SrcKey, it.Mode)
		}
		if it.Status != "pending" {
			t.Errorf("item %s status = %q, want pending", it.SrcKey, it.Status)
		}
	}
}

func TestPlanSkipsIdenticalCreatesUpdatesOnRerun(t *testing.T) {
	s := testStore(t)
	sc := testScope(t, s)
	srcRoot, dstRoot := t.TempDir(), t.TempDir()
	mustWrite(t, filepath.Join(srcRoot, "same.txt"), "unchanged")
	mustWrite(t, filepath.Join(srcRoot, "changed.txt"), "new-content-longer")
	mustWrite(t, filepath.Join(dstRoot, "same.txt"), "unchanged")
	mustWrite(t, filepath.Join(dstRoot, "changed.txt"), "old")

	jobSpec := movexatypes.JobSpec{
		Version: "1", Name: "t2", Mode: movexatypes.ModeOneshot,
		Source: movexatypes.EndpointSpec{URI: "file://" + srcRoot},
		Dest:   movexatypes.EndpointSpec{URI: "file://" + dstRoot},
	}
	_, runID := newRun(t, s, sc, jobSpec)

	e := engine.NewScoped(s, sc)
	result, err := e.Plan(context.Background(), runID, jobSpec)
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	defer result.Src.Close()
	defer result.Dst.Close()

	if result.Plan.Counts.Skip != 1 {
		t.Fatalf("Counts.Skip = %d, want 1 (same.txt)", result.Plan.Counts.Skip)
	}
	if result.Plan.Counts.Update != 1 {
		t.Fatalf("Counts.Update = %d, want 1 (changed.txt, size-diff)", result.Plan.Counts.Update)
	}
	if result.Plan.Counts.Create != 0 {
		t.Fatalf("Counts.Create = %d, want 0", result.Plan.Counts.Create)
	}

	items, err := s.ListPlanItemsByOp(context.Background(), sc, runID, movexatypes.OpUpdate)
	if err != nil {
		t.Fatalf("ListPlanItemsByOp: %v", err)
	}
	if len(items) != 1 || items[0].SrcKey != "changed.txt" || items[0].Reason != "size-diff" {
		t.Fatalf("update items = %+v, want exactly changed.txt with reason size-diff", items)
	}
}

func TestPlanMirrorModeDeletesDestOnlyFiles(t *testing.T) {
	s := testStore(t)
	sc := testScope(t, s)
	srcRoot, dstRoot := t.TempDir(), t.TempDir()
	mustWrite(t, filepath.Join(srcRoot, "keep.txt"), "keep")
	mustWrite(t, filepath.Join(dstRoot, "keep.txt"), "keep")
	mustWrite(t, filepath.Join(dstRoot, "orphan.txt"), "should be deleted in mirror mode")

	jobSpec := movexatypes.JobSpec{
		Version: "1", Name: "t3", Mode: movexatypes.ModeMirror,
		Source: movexatypes.EndpointSpec{URI: "file://" + srcRoot},
		Dest:   movexatypes.EndpointSpec{URI: "file://" + dstRoot},
	}
	_, runID := newRun(t, s, sc, jobSpec)

	e := engine.NewScoped(s, sc)
	result, err := e.Plan(context.Background(), runID, jobSpec)
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	defer result.Src.Close()
	defer result.Dst.Close()

	if result.Plan.Counts.Delete != 1 {
		t.Fatalf("Counts.Delete = %d, want 1 (orphan.txt)", result.Plan.Counts.Delete)
	}
	deleteItems, err := s.ListPlanItemsByOp(context.Background(), sc, runID, movexatypes.OpDelete)
	if err != nil {
		t.Fatalf("ListPlanItemsByOp: %v", err)
	}
	if len(deleteItems) != 1 || deleteItems[0].DstKey != "orphan.txt" {
		t.Fatalf("delete items = %+v, want exactly orphan.txt", deleteItems)
	}
}

func TestPlanOneshotModeIgnoresDestOnlyFiles(t *testing.T) {
	s := testStore(t)
	sc := testScope(t, s)
	srcRoot, dstRoot := t.TempDir(), t.TempDir()
	mustWrite(t, filepath.Join(srcRoot, "keep.txt"), "keep")
	mustWrite(t, filepath.Join(dstRoot, "keep.txt"), "keep")
	mustWrite(t, filepath.Join(dstRoot, "leftover.txt"), "oneshot must not touch this")

	jobSpec := movexatypes.JobSpec{
		Version: "1", Name: "t4", Mode: movexatypes.ModeOneshot,
		Source: movexatypes.EndpointSpec{URI: "file://" + srcRoot},
		Dest:   movexatypes.EndpointSpec{URI: "file://" + dstRoot},
	}
	_, runID := newRun(t, s, sc, jobSpec)

	e := engine.NewScoped(s, sc)
	result, err := e.Plan(context.Background(), runID, jobSpec)
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	defer result.Src.Close()
	defer result.Dst.Close()

	if result.Plan.Counts.Delete != 0 {
		t.Fatalf("Counts.Delete = %d, want 0 in oneshot mode", result.Plan.Counts.Delete)
	}
	if _, err := os.Stat(filepath.Join(dstRoot, "leftover.txt")); err != nil {
		t.Fatalf("leftover.txt should still exist on disk (Plan never deletes): %v", err)
	}
}

func TestPlanFiltersExclude(t *testing.T) {
	s := testStore(t)
	sc := testScope(t, s)
	srcRoot, dstRoot := t.TempDir(), t.TempDir()
	mustWrite(t, filepath.Join(srcRoot, "keep.txt"), "keep")
	mustWrite(t, filepath.Join(srcRoot, "ignore.tmp"), "should be excluded")

	jobSpec := movexatypes.JobSpec{
		Version: "1", Name: "t5", Mode: movexatypes.ModeOneshot,
		Source:  movexatypes.EndpointSpec{URI: "file://" + srcRoot},
		Dest:    movexatypes.EndpointSpec{URI: "file://" + dstRoot},
		Filters: movexatypes.Filters{Exclude: []string{"*.tmp"}},
	}
	_, runID := newRun(t, s, sc, jobSpec)

	e := engine.NewScoped(s, sc)
	result, err := e.Plan(context.Background(), runID, jobSpec)
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	defer result.Src.Close()
	defer result.Dst.Close()

	if result.Plan.Counts.Create != 1 {
		t.Fatalf("Counts.Create = %d, want 1 (ignore.tmp excluded)", result.Plan.Counts.Create)
	}
	items, _ := s.ListPlanItemsByOp(context.Background(), sc, runID, movexatypes.OpCreate)
	if len(items) != 1 || items[0].SrcKey != "keep.txt" {
		t.Fatalf("create items = %+v, want exactly keep.txt", items)
	}
}

func TestPlanChunksLargeFiles(t *testing.T) {
	s := testStore(t)
	sc := testScope(t, s)
	srcRoot, dstRoot := t.TempDir(), t.TempDir()
	big := make([]byte, 20<<20) // 20MiB, above the 8MiB chunk threshold.
	if err := os.WriteFile(filepath.Join(srcRoot, "big.bin"), big, 0o644); err != nil {
		t.Fatal(err)
	}

	jobSpec := movexatypes.JobSpec{
		// Pinned to "stream" rather than "auto": this test's whole point is
		// the chunk-sizing decision for a large file, which servercopy
		// (correctly preferred by "auto" for same-backend file://->file://
		// since transports/servercopy was registered) never makes — it does
		// one atomic same-filesystem copy regardless of size.
		Version: "1", Name: "t6", Mode: movexatypes.ModeOneshot, Transport: "stream",
		Source: movexatypes.EndpointSpec{URI: "file://" + srcRoot},
		Dest:   movexatypes.EndpointSpec{URI: "file://" + dstRoot},
	}
	_, runID := newRun(t, s, sc, jobSpec)

	e := engine.NewScoped(s, sc)
	result, err := e.Plan(context.Background(), runID, jobSpec)
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	defer result.Src.Close()
	defer result.Dst.Close()

	items, err := s.ListTransferItems(context.Background(), sc, runID)
	if err != nil {
		t.Fatalf("ListTransferItems: %v", err)
	}
	if len(items) != 1 {
		t.Fatalf("len(items) = %d, want 1", len(items))
	}
	if items[0].Mode != "chunked" {
		t.Fatalf("mode = %q, want chunked for a 20MiB file", items[0].Mode)
	}
	if items[0].ChunkSize < 8<<20 || items[0].ChunkSize > 512<<20 {
		t.Fatalf("chunk size = %d, want within [8MiB, 512MiB]", items[0].ChunkSize)
	}
}

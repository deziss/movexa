package queue_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/deziss/movexa/internal/queue"
	"github.com/deziss/movexa/internal/store"
	"github.com/deziss/movexa/pkg/movexatypes"
)

// testStore opens a Store against MOVEXA_TEST_DB_URL (falling back to the
// dev container's port), skipping the test entirely if no Postgres is
// reachable — same convention as internal/store/store_test.go and
// internal/engine/plan_test.go's testStore helpers.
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
// is rejected — see internal/store/scope.go).
func testScope(t *testing.T, s *store.Store) store.Scope {
	t.Helper()
	id, err := s.ResolveTenantID(context.Background(), store.DefaultTenantName)
	if err != nil {
		t.Fatalf("resolve default tenant %q (has migration 000003 run?): %v", store.DefaultTenantName, err)
	}
	return store.ForTenant(id)
}

// seedJobAndRun creates a minimal job+run so tests exercising claim/lease
// behavior have a valid foreign key to hang off — same pattern
// internal/store/store_test.go's seedJobAndRun uses.
func seedJobAndRun(t *testing.T, s *store.Store) (jobID, runID [16]byte) {
	t.Helper()
	ctx := context.Background()
	sc := testScope(t, s)
	job, err := s.CreateJob(ctx, sc, "queue-test-job-"+t.Name(), movexatypes.JobSpec{
		Version: "1", Name: "test", Mode: movexatypes.ModeOneshot,
		Source: movexatypes.EndpointSpec{URI: "file:///tmp/src"},
		Dest:   movexatypes.EndpointSpec{URI: "file:///tmp/dst"},
	}, "", "queue-test-suite")
	if err != nil {
		t.Fatalf("CreateJob: %v", err)
	}
	run, err := s.CreateRun(ctx, sc, job.ID)
	if err != nil {
		t.Fatalf("CreateRun: %v", err)
	}
	return job.ID, run.ID
}

// drainClaimable repeatedly claims via q until it observes
// queue.ErrNothingClaimable, leaving the claimable set genuinely empty at
// that instant. This dev Postgres accumulates 'planned'-but-never-claimed
// runs across test packages over time (e.g. internal/engine's plan tests
// call Plan and then return without ever claiming — see
// internal/store/store_test.go's own comment on the analogous issue for
// ClaimRunByID's "oldest overall" ordering), so a test asserting "nothing is
// claimable" cannot simply assume that's already true; it has to make it
// true first. Bounded so a genuine translation bug (Claim never producing
// ErrNothingClaimable) fails fast instead of hanging.
func drainClaimable(t *testing.T, ctx context.Context, q *queue.PostgresQueue) {
	t.Helper()
	const maxDrain = 10000
	for i := 0; i < maxDrain; i++ {
		_, err := q.Claim(ctx, fmt.Sprintf("drain-worker-%d", i))
		if errors.Is(err, queue.ErrNothingClaimable) {
			return
		}
		if err != nil {
			t.Fatalf("Claim during drain: %v", err)
		}
	}
	t.Fatalf("queue did not drain to ErrNothingClaimable after %d claims", maxDrain)
}

// TestClaimTranslatesNoRowsAndClaimsASeededRun proves the two things asked
// of the thin Queue wrapper: (1) Store.ClaimRun's pgx.ErrNoRows becomes
// queue.ErrNothingClaimable — never a raw pgx error a caller would need to
// import pgx just to recognize — and (2) once something genuinely claimable
// exists, Claim actually claims it. Both are asserted in one test because
// proving (1) requires first driving the claimable set to empty (see
// drainClaimable), and that same empty-then-seed-one sequence is exactly
// what makes (2) deterministic (ClaimRun claims the OLDEST claimable run
// overall — asserting it returns a SPECIFIC run is only safe once nothing
// else is competing for it).
func TestClaimTranslatesNoRowsAndClaimsASeededRun(t *testing.T) {
	s := testStore(t)
	sc := testScope(t, s)
	ctx := context.Background()
	q := queue.New(s)

	drainClaimable(t, ctx, q)

	if _, err := q.Claim(ctx, "worker-on-empty-queue"); !errors.Is(err, queue.ErrNothingClaimable) {
		t.Fatalf("Claim on empty queue = %v, want ErrNothingClaimable", err)
	}

	_, runID := seedJobAndRun(t, s)
	if _, err := s.SetRunPlanned(ctx, sc, runID, "stream", []byte(`{"transport":"stream","reason":"test"}`), 1024, 1, nil); err != nil {
		t.Fatalf("SetRunPlanned: %v", err)
	}

	claimed, err := q.Claim(ctx, "worker-1")
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if claimed.ID != runID {
		t.Fatalf("Claim returned run %s, want %s (queue was drained empty before seeding exactly one)", claimed.ID, runID)
	}
	if store.StrOrEmpty(claimed.WorkerID) != "worker-1" {
		t.Fatalf("claimed.WorkerID = %q, want worker-1", store.StrOrEmpty(claimed.WorkerID))
	}

	// The queue is empty again now that the one seeded run was claimed
	// (claimed runs are 'running' with a live lease, not claimable).
	if _, err := q.Claim(ctx, "worker-2"); !errors.Is(err, queue.ErrNothingClaimable) {
		t.Fatalf("Claim immediately after draining the single seeded run = %v, want ErrNothingClaimable", err)
	}
}

// TestRenewLeaseFencing mirrors internal/store/store_test.go's
// TestLeaseRenewalFencing through the Queue wrapper: the owning worker's
// renewal succeeds, and a non-owner's renewal is rejected (false, nil) —
// the fencing check internal/worker's heartbeat depends on to detect lease
// loss (see docs/adr/0002-dest-as-source-of-truth-resume.md).
func TestRenewLeaseFencing(t *testing.T) {
	s := testStore(t)
	sc := testScope(t, s)
	ctx := context.Background()
	q := queue.New(s)
	_, runID := seedJobAndRun(t, s)

	if _, err := s.SetRunPlanned(ctx, sc, runID, "stream", []byte(`{}`), 100, 1, nil); err != nil {
		t.Fatalf("SetRunPlanned: %v", err)
	}
	if _, err := s.ClaimRunByID(ctx, sc, runID, "worker-a"); err != nil {
		t.Fatalf("ClaimRunByID: %v", err)
	}

	ok, err := q.RenewLease(ctx, runID, "worker-a")
	if err != nil || !ok {
		t.Fatalf("RenewLease(owner) = %v, %v; want true, nil", ok, err)
	}

	// worker-b never claimed this run, so its renewal must be rejected —
	// exactly the signal internal/worker's heartbeat goroutine watches for
	// to know it must stop touching the run (cancel its RunClaimed context)
	// rather than continuing to write after another worker has reclaimed.
	ok, err = q.RenewLease(ctx, runID, "worker-b")
	if err != nil {
		t.Fatalf("RenewLease(non-owner): unexpected error: %v", err)
	}
	if ok {
		t.Fatal("RenewLease(non-owner) = true, want false (fencing should reject it)")
	}

	// The true owner can still renew afterward — a rejected non-owner
	// attempt must not itself disturb the real owner's lease.
	ok, err = q.RenewLease(ctx, runID, "worker-a")
	if err != nil || !ok {
		t.Fatalf("RenewLease(owner, after a rejected non-owner attempt) = %v, %v; want true, nil", ok, err)
	}
}

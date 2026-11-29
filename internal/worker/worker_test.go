// White-box (package worker, not worker_test): TestHeartbeatDetectsLeaseLossAndCancelsInFlightWork
// and TestProcessSuppressesFinalStatusWriteOnLeaseLoss need direct access to
// the unexported heartbeatInterval var and Worker struct fields — see
// worker.go's own comment on heartbeatInterval for why that var exists in
// the first place.
package worker

import (
	"bytes"
	"context"
	"crypto/rand"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/zeebo/blake3"

	"github.com/deziss/movexa/internal/bus"
	"github.com/deziss/movexa/internal/engine"
	"github.com/deziss/movexa/internal/observ"
	"github.com/deziss/movexa/internal/queue"
	"github.com/deziss/movexa/internal/store"
	"github.com/deziss/movexa/pkg/movexatypes"
	"github.com/deziss/movexa/pkg/transport"

	_ "github.com/deziss/movexa/internal/connreg"
)

// testStore, mustWrite and newRun mirror the exact conventions already
// established in internal/engine/plan_test.go and internal/queue/queue_test.go
// — each package that needs them keeps its own small copy rather than
// sharing a test-only helper package.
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

func mustWrite(t *testing.T, path string, content []byte) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, content, 0o644); err != nil {
		t.Fatal(err)
	}
}

func newRun(t *testing.T, s *store.Store, jobSpec movexatypes.JobSpec) (jobID, runID [16]byte) {
	t.Helper()
	ctx := context.Background()
	sc := testScope(t, s)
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

// waitForRunStatus polls until run reaches one of wantStatuses or timeout,
// returning the final run row.
func waitForRunStatus(t *testing.T, s *store.Store, runID [16]byte, timeout time.Duration, wantStatuses ...string) {
	t.Helper()
	sc := testScope(t, s)
	deadline := time.After(timeout)
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-deadline:
			t.Fatalf("run %s did not reach status %v within %s", runID, wantStatuses, timeout)
		case <-ticker.C:
			run, err := s.GetRun(context.Background(), sc, runID)
			if err != nil {
				t.Fatalf("GetRun while polling: %v", err)
			}
			for _, want := range wantStatuses {
				if run.Status == want {
					return
				}
			}
		}
	}
}

// TestWorkerClaimsPlannedRunAndCompletesIt proves the plain-happy-path
// guarantee: a freshly planned run, never touched by anyone, sitting in the
// queue — Worker.Run must claim it via the normal SKIP LOCKED path and drive
// it to 'done' with byte-identical output, entirely on its own, with no
// caller-side claiming (unlike internal/cli/run.go's synchronous path).
func TestWorkerClaimsPlannedRunAndCompletesIt(t *testing.T) {
	s := testStore(t)
	sc := testScope(t, s)
	ctx := context.Background()
	srcRoot, dstRoot := t.TempDir(), t.TempDir()
	mustWrite(t, filepath.Join(srcRoot, "hello.txt"), []byte("hello from the worker test"))

	jobSpec := movexatypes.JobSpec{
		Version: "1", Name: "worker-happy-path", Mode: movexatypes.ModeOneshot,
		Source: movexatypes.EndpointSpec{URI: "file://" + srcRoot},
		Dest:   movexatypes.EndpointSpec{URI: "file://" + dstRoot},
	}
	_, runID := newRun(t, s, jobSpec)

	e := engine.New(s)
	result, err := e.Plan(ctx, runID, jobSpec)
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	// Worker.process opens its own fresh Sessions per run (see process's doc
	// comment) — these Plan-opened ones aren't reused by the worker and must
	// not be left dangling while it runs.
	result.Src.Close()
	result.Dst.Close()

	w := New(e, queue.New(s), bus.NoOpBus{}, Config{Concurrency: 2, PollInterval: 10 * time.Millisecond})
	runCtx, cancel := context.WithCancel(ctx)
	runDone := make(chan error, 1)
	go func() { runDone <- w.Run(runCtx) }()

	waitForRunStatus(t, s, runID, 5*time.Second, string(movexatypes.RunDone), string(movexatypes.RunFailed))

	cancel()
	if err := <-runDone; err != nil {
		t.Fatalf("Worker.Run returned an error: %v", err)
	}

	run, err := s.GetRun(ctx, sc, runID)
	if err != nil {
		t.Fatalf("GetRun: %v", err)
	}
	if run.Status != string(movexatypes.RunDone) {
		t.Fatalf("run.Status = %q, want %q (error: %s)", run.Status, movexatypes.RunDone, store.StrOrEmpty(run.Error))
	}

	got, err := os.ReadFile(filepath.Join(dstRoot, "hello.txt"))
	if err != nil {
		t.Fatalf("read dest: %v", err)
	}
	if string(got) != "hello from the worker test" {
		t.Fatalf("dest content = %q, want %q", got, "hello from the worker test")
	}
}

// TestWorkerRecordsBytesTransferredMetric proves the observ.Metrics wiring
// added to process's OnProgress closure actually accumulates real bytes from
// a real transfer, not just that the plumbing compiles — see worker.go's
// lastBytes delta-tracking comment (transport.Progress.BytesDone is a
// cumulative per-item snapshot, not a delta).
func TestWorkerRecordsBytesTransferredMetric(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	srcRoot, dstRoot := t.TempDir(), t.TempDir()
	const content = "some bytes for the metrics test to count"
	mustWrite(t, filepath.Join(srcRoot, "metered.txt"), []byte(content))

	jobSpec := movexatypes.JobSpec{
		Version: "1", Name: "worker-metrics-test", Mode: movexatypes.ModeOneshot,
		Source: movexatypes.EndpointSpec{URI: "file://" + srcRoot},
		Dest:   movexatypes.EndpointSpec{URI: "file://" + dstRoot},
	}
	_, runID := newRun(t, s, jobSpec)

	e := engine.New(s)
	result, err := e.Plan(ctx, runID, jobSpec)
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	result.Src.Close()
	result.Dst.Close()

	metrics := observ.New()
	w := New(e, queue.New(s), bus.NoOpBus{}, Config{Concurrency: 1, PollInterval: 10 * time.Millisecond, Metrics: metrics})
	runCtx, cancel := context.WithCancel(ctx)
	runDone := make(chan error, 1)
	go func() { runDone <- w.Run(runCtx) }()

	waitForRunStatus(t, s, runID, 5*time.Second, string(movexatypes.RunDone), string(movexatypes.RunFailed))
	cancel()
	if err := <-runDone; err != nil {
		t.Fatalf("Worker.Run returned an error: %v", err)
	}

	rec := httptest.NewRecorder()
	metrics.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body := rec.Body.String()
	if !strings.Contains(body, fmt.Sprintf("movexa_bytes_transferred_total %d", len(content))) {
		t.Fatalf("expected movexa_bytes_transferred_total %d in metrics output, got:\n%s", len(content), body)
	}
	if !strings.Contains(body, "movexa_items_total{result=\"done\"} 1") {
		t.Fatalf("expected movexa_items_total{result=\"done\"} 1 — the Engine reports item outcomes through the registry worker.New handed it, got:\n%s", body)
	}
	// Separate check, not a conjunct with the one above: these are two
	// independent facts, and an `||` between them (which is what `!A && !B`
	// negates back into) would let either one regress silently.
	if !strings.Contains(body, "movexa_active_runs 0") {
		// activeRuns is expected to be back at 0 once process() returns
		// (RecordRunFinished is deferred) — a non-zero value here would mean
		// RecordRunStarted/RecordRunFinished aren't properly paired.
		t.Fatalf("expected movexa_active_runs 0 after the run finished, got:\n%s", body)
	}
}

// TestWorkerRunClaimedPathReconciliesOrphanedChunkedItem hand-constructs the
// same crashed-mid-transfer state internal/engine/resume_test.go's
// TestResumeReVerifiesRatherThanTrustingCheckpoints does (a chunk whose bytes
// are correct on disk but whose checkpointed digest is wrong — simulating a
// torn write slipping past a stale checkpoint), but drives it through
// Worker.Run's real SKIP LOCKED claim loop instead of calling engine.Resume
// directly. This is the actual payoff of the Resume/RunClaimed split
// (engine/resume.go): a worker's claim loop must dispatch an orphaned run
// into RunClaimed (which reconciles first), never into a plain Transfer that
// would blindly trust the bogus checkpoint.
func TestWorkerRunClaimedPathReconciliesOrphanedChunkedItem(t *testing.T) {
	s := testStore(t)
	sc := testScope(t, s)
	ctx := context.Background()
	srcRoot, dstRoot := t.TempDir(), t.TempDir()

	const chunkSize = 8 << 20 // matches engine.minChunkSize's default floor.
	content := make([]byte, chunkSize*3+1<<20)
	if _, err := rand.Read(content); err != nil {
		t.Fatal(err)
	}
	mustWrite(t, filepath.Join(srcRoot, "big.bin"), content)

	jobSpec := movexatypes.JobSpec{
		// Pinned to "stream" for the same reason resume_test.go pins it:
		// this test needs a genuinely chunked item, and "auto" now picks
		// servercopy (which never chunks) for same-backend file://->file://.
		Version: "1", Name: "worker-reconcile-test", Mode: movexatypes.ModeOneshot, Transport: "stream",
		Source: movexatypes.EndpointSpec{URI: "file://" + srcRoot},
		Dest:   movexatypes.EndpointSpec{URI: "file://" + dstRoot},
	}
	_, runID := newRun(t, s, jobSpec)

	e := engine.New(s)
	result, err := e.Plan(ctx, runID, jobSpec)
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	result.Src.Close()
	result.Dst.Close()

	items, err := s.ListTransferItems(ctx, sc, runID)
	if err != nil || len(items) != 1 {
		t.Fatalf("ListTransferItems: err=%v len=%d, want 1 chunked item", err, len(items))
	}
	item := items[0]
	if item.Mode != "chunked" {
		t.Fatalf("item.Mode = %q, want chunked (fixture must exceed the chunk threshold)", item.Mode)
	}

	plans := transport.PlanChunks(item.Size, item.ChunkSize)
	if len(plans) < 3 {
		t.Fatalf("only %d chunk(s) planned, want >= 3", len(plans))
	}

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

	seeds := make([]store.ChunkSeed, len(plans))
	for i, p := range plans {
		seeds[i] = store.ChunkSeed{PartNum: int32(p.PartNum), Offset: p.Offset, Length: p.Length}
	}
	if err := s.InitChunkStates(ctx, sc, item.ID, seeds); err != nil {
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

	if err := s.SetTransferItemDstTemp(ctx, sc, item.ID, partialPath); err != nil {
		t.Fatalf("SetTransferItemDstTemp: %v", err)
	}
	if _, err := s.Pool().Exec(ctx, `UPDATE transfer_items SET status = 'active' WHERE id = $1`, item.ID); err != nil {
		t.Fatalf("force item active: %v", err)
	}
	// Orphaned lease: a prior worker crashed, so the lease is long expired —
	// exactly what makes this run claimable again via the normal SKIP LOCKED
	// path (Store.ClaimRun picks up 'running' rows with lease_expires<now()).
	if _, err := s.Pool().Exec(ctx, `UPDATE runs SET status = 'running', worker_id = 'crashed-worker', lease_expires = now() - interval '1 second' WHERE id = $1`, runID); err != nil {
		t.Fatalf("force run into an orphaned-lease state: %v", err)
	}

	w := New(e, queue.New(s), bus.NoOpBus{}, Config{Concurrency: 2, PollInterval: 10 * time.Millisecond})
	runCtx, cancel := context.WithCancel(ctx)
	runDone := make(chan error, 1)
	go func() { runDone <- w.Run(runCtx) }()

	waitForRunStatus(t, s, runID, 10*time.Second, string(movexatypes.RunDone), string(movexatypes.RunFailed))

	cancel()
	if err := <-runDone; err != nil {
		t.Fatalf("Worker.Run returned an error: %v", err)
	}

	run, err := s.GetRun(ctx, sc, runID)
	if err != nil {
		t.Fatalf("GetRun: %v", err)
	}
	if run.Status != string(movexatypes.RunDone) {
		t.Fatalf("run.Status = %q, want %q (error: %s)", run.Status, movexatypes.RunDone, store.StrOrEmpty(run.Error))
	}

	got, err := os.ReadFile(filepath.Join(dstRoot, "big.bin"))
	if err != nil {
		t.Fatalf("read final dest: %v", err)
	}
	if !bytes.Equal(got, content) {
		t.Fatal("final content does not match source byte-for-byte — the falsely-checkpointed chunk was not caught by the worker's RunClaimed reconciliation")
	}

	final, err := s.GetTransferItem(ctx, sc, item.ID)
	if err != nil {
		t.Fatalf("GetTransferItem: %v", err)
	}
	if final.Status != "done" {
		t.Fatalf("final item status = %q, want done", final.Status)
	}
}

// TestHeartbeatDetectsLeaseLossAndCancelsInFlightWork exercises the
// heartbeat goroutine directly — the "load-bearing part of this package" per
// worker.go's own package doc comment — without going through a live
// transfer, which is the only way to make this deterministic: a real
// Transfer racing a real-time lease expiry has no reliable timing window on
// shared CI hardware. This proves the exact contract
// docs/adr/0002-dest-as-source-of-truth-resume.md depends on: once
// RenewLease reports the lease is no longer ours, the heartbeat must flip
// leaseLost and cancel the run's context.
func TestHeartbeatDetectsLeaseLossAndCancelsInFlightWork(t *testing.T) {
	s := testStore(t)
	sc := testScope(t, s)
	ctx := context.Background()
	jobSpec := movexatypes.JobSpec{
		Version: "1", Name: "heartbeat-test", Mode: movexatypes.ModeOneshot,
		Source: movexatypes.EndpointSpec{URI: "file:///tmp/heartbeat-src"},
		Dest:   movexatypes.EndpointSpec{URI: "file:///tmp/heartbeat-dst"},
	}
	_, runID := newRun(t, s, jobSpec)
	if _, err := s.SetRunPlanned(ctx, sc, runID, "stream", []byte(`{}`), 100, 1, nil); err != nil {
		t.Fatalf("SetRunPlanned: %v", err)
	}
	if _, err := s.ClaimRunByID(ctx, sc, runID, "worker-a"); err != nil {
		t.Fatalf("ClaimRunByID(worker-a): %v", err)
	}

	q := queue.New(s)
	runCtx, cancel := context.WithCancel(ctx)
	var leaseLost atomic.Bool
	heartbeatDone := make(chan struct{})
	w := &Worker{queue: q, workerID: "worker-a"}
	go w.heartbeat(runCtx, runID, cancel, &leaseLost, 10*time.Millisecond, heartbeatDone)

	// Let at least one successful renewal pass first — proving the
	// mechanism only fires on genuine loss, not spuriously on the very
	// first tick.
	time.Sleep(30 * time.Millisecond)
	if leaseLost.Load() {
		t.Fatal("leaseLost was set before the lease was ever reclaimed")
	}

	// Simulate a second worker reclaiming the run. This stamps the new
	// ownership in one atomic statement rather than expiring the lease and
	// then claiming it in two separate round trips — the heartbeat under
	// test is concurrently ticking every 10ms and would otherwise be able to
	// race a RenewLease(worker-a) in between the two steps, restoring the
	// lease before the reclaim lands and making this test flaky.
	if _, err := s.Pool().Exec(ctx, `UPDATE runs SET worker_id = 'worker-b', lease_expires = now() + interval '30 seconds' WHERE id = $1`, runID); err != nil {
		t.Fatalf("simulate reclaim by worker-b: %v", err)
	}

	select {
	case <-runCtx.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("heartbeat did not cancel the run context after the lease was reclaimed by another worker")
	}
	if !leaseLost.Load() {
		t.Fatal("runCtx was cancelled but leaseLost was never set")
	}
	<-heartbeatDone
}

// TestProcessSuppressesFinalStatusWriteOnLeaseLoss drives process() itself
// (not just heartbeat in isolation) through a real RunClaimed-backed
// transfer, using a custom Bus whose Publish call — invoked from process's
// own OnProgress callback for every progress event — steals the run's lease
// out from under the first worker on the very first event, then holds the
// draining goroutine long enough for the heartbeat (interval shrunk to 10ms
// for this test) to notice and cancel. This is a deterministic
// synchronization point requiring no assumption about disk speed: unlike
// gating on wall-clock transfer time, the transfer's own progress-reporting
// path is what we block on. The property under test is
// docs/adr/0002-dest-as-source-of-truth-resume.md's fencing guarantee: once
// a worker knows it lost the lease, it must never perform the run's final
// status write, even if its in-flight work happened to finish anyway (a
// zombie write would be exactly the split-brain scenario fencing exists to
// prevent).
func TestProcessSuppressesFinalStatusWriteOnLeaseLoss(t *testing.T) {
	old := heartbeatInterval
	heartbeatInterval = 10 * time.Millisecond
	defer func() { heartbeatInterval = old }()

	s := testStore(t)
	sc := testScope(t, s)
	ctx := context.Background()
	srcRoot, dstRoot := t.TempDir(), t.TempDir()

	const chunkSize = 8 << 20
	content := make([]byte, chunkSize*3)
	if _, err := rand.Read(content); err != nil {
		t.Fatal(err)
	}
	mustWrite(t, filepath.Join(srcRoot, "big.bin"), content)

	jobSpec := movexatypes.JobSpec{
		Version: "1", Name: "process-lease-loss-test", Mode: movexatypes.ModeOneshot, Transport: "stream",
		Source: movexatypes.EndpointSpec{URI: "file://" + srcRoot},
		Dest:   movexatypes.EndpointSpec{URI: "file://" + dstRoot},
	}
	_, runID := newRun(t, s, jobSpec)

	e := engine.New(s)
	result, err := e.Plan(ctx, runID, jobSpec)
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	result.Src.Close()
	result.Dst.Close()

	run, err := s.ClaimRunByID(ctx, sc, runID, "worker-first")
	if err != nil {
		t.Fatalf("ClaimRunByID(worker-first): %v", err)
	}

	stealAndHold := &stealOnFirstPublish{
		hold: 150 * time.Millisecond,
		steal: func() {
			// One atomic UPDATE, not expire-then-ClaimRunByID: worker-first's
			// own heartbeat is concurrently ticking every 10ms (heartbeatInterval
			// was shrunk above) and would otherwise be able to race a
			// RenewLease(worker-first) in between two separate statements,
			// restoring the lease before the second one lands.
			if _, err := s.Pool().Exec(ctx, `UPDATE runs SET worker_id = 'worker-second', lease_expires = now() + interval '30 seconds' WHERE id = $1`, runID); err != nil {
				t.Errorf("simulate reclaim by worker-second: %v", err)
			}
		},
	}
	w := &Worker{engine: e, queue: queue.New(s), bus: stealAndHold, cfg: Config{}.withDefaults(), workerID: "worker-first"}

	processErr := w.process(ctx, run)
	if processErr == nil {
		t.Fatal("process() = nil error, want a lease-loss error (the lease was reclaimed by worker-second mid-processing)")
	}

	finalRun, err := s.GetRun(ctx, sc, runID)
	if err != nil {
		t.Fatalf("GetRun: %v", err)
	}
	if finalRun.Status == string(movexatypes.RunDone) || finalRun.Status == string(movexatypes.RunFailed) {
		t.Fatalf("run.Status = %q — worker-first wrote a final status after losing the lease, exactly the zombie write fencing must prevent", finalRun.Status)
	}
	if store.StrOrEmpty(finalRun.WorkerID) != "worker-second" {
		t.Fatalf("run.WorkerID = %q, want worker-second (worker-first must not have touched ownership after losing the lease)", store.StrOrEmpty(finalRun.WorkerID))
	}
}

// stealOnFirstPublish is a bus.Bus whose first Publish call runs steal()
// then sleeps for hold — see TestProcessSuppressesFinalStatusWriteOnLeaseLoss.
type stealOnFirstPublish struct {
	once  sync.Once
	steal func()
	hold  time.Duration
}

func (b *stealOnFirstPublish) Publish(context.Context, string, []byte) error {
	b.once.Do(func() {
		b.steal()
		time.Sleep(b.hold)
	})
	return nil
}

func (b *stealOnFirstPublish) Close() {}

var _ bus.Bus = (*stealOnFirstPublish)(nil)

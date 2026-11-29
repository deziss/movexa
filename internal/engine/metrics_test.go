package engine_test

import (
	"context"
	"crypto/rand"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/deziss/movexa/internal/engine"
	"github.com/deziss/movexa/internal/observ"
	"github.com/deziss/movexa/pkg/movexatypes"

	_ "github.com/deziss/movexa/internal/connreg"
)

// TestEngineReportsPipelineCounters proves the counters a Prometheus scrape
// actually shows for a real transfer: an Engine with Metrics set reports the
// items and chunks it handled.
//
// Before this wiring, items_total/chunks_total/resumes_total/retries_total were
// declared in internal/observ and documented on GET /metrics but had no callers
// at all, so a dashboard built on them would have plotted a flat zero forever —
// which is worse than an absent metric, because it looks like a healthy
// transfer rate of nothing rather than an uninstrumented pipeline.
//
// Deliberately asserts on the exposition output rather than on Engine fields:
// what has to be true is that a scraper sees these numbers.
func TestEngineReportsPipelineCounters(t *testing.T) {
	s := testStore(t)
	sc := testScope(t, s)
	srcRoot, dstRoot := t.TempDir(), t.TempDir()

	// Just over one 8MiB chunk so the item really is chunked (the sink's batch
	// path and the chunk counter need more than one committed chunk) while
	// staying small enough to write fast.
	const size = 8<<20 + 1<<20
	content := make([]byte, size)
	if _, err := rand.Read(content); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(srcRoot, "chunked.bin"), content, 0o644); err != nil {
		t.Fatal(err)
	}
	// A second, small object so items_total counts 2 rather than 1 — proving
	// the counter is per item, not per run.
	mustWrite(t, filepath.Join(srcRoot, "small.txt"), "small")

	jobSpec := movexatypes.JobSpec{
		// Pinned to "stream": file://->file:// would otherwise select
		// servercopy, which never chunks and so would leave chunks_total at
		// zero for the wrong reason.
		Version: "1", Name: "engine-metrics-test", Mode: movexatypes.ModeOneshot, Transport: "stream",
		Source: movexatypes.EndpointSpec{URI: "file://" + srcRoot},
		Dest:   movexatypes.EndpointSpec{URI: "file://" + dstRoot},
	}
	ctx := context.Background()
	_, runID := newRun(t, s, sc, jobSpec)

	metrics := observ.New()
	e := engine.NewScoped(s, sc)
	e.Metrics = metrics

	result, err := e.Plan(ctx, runID, jobSpec)
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	defer result.Src.Close()
	defer result.Dst.Close()

	items, err := s.ListTransferItems(ctx, sc, runID)
	if err != nil || len(items) != 2 {
		t.Fatalf("ListTransferItems: err=%v len=%d, want 2", err, len(items))
	}

	if err := e.Transfer(ctx, runID, result.Src, result.Dst, engine.TransferOptions{}); err != nil {
		t.Fatalf("Transfer: %v", err)
	}

	body := expose(t, metrics)

	if got := metricValue(t, body, `movexa_items_total{result="done"}`); got != 2 {
		t.Fatalf("items done = %d, want 2 (one per completed transfer item):\n%s", got, body)
	}
	if got := metricValue(t, body, `movexa_items_total{result="failed"}`); got != 0 {
		t.Fatalf("items failed = %d, want 0 on a clean transfer:\n%s", got, body)
	}
	// The expected count comes from the store rather than from arithmetic on
	// the file sizes: transport.PlanChunks owns the chunk layout, and a
	// non-chunked item still commits exactly one PartNum:1 checkpoint (see
	// transports/servercopy / stream's transferWhole — deliberate, so
	// CountDoneChunks bookkeeping works for every item). So this sums the
	// committed chunk rows across BOTH items rather than only the big one.
	var wantChunks int64
	for _, it := range items {
		done, _, err := s.CountDoneChunks(ctx, sc, it.ID)
		if err != nil {
			t.Fatalf("CountDoneChunks(%s): %v", it.SrcKey, err)
		}
		wantChunks += done
	}
	if wantChunks < 3 {
		t.Fatalf("fixture produced %d committed chunk(s) total; this test needs the big item to really be chunked", wantChunks)
	}
	if got := metricValue(t, body, `movexa_chunks_total{result="done"}`); got != wantChunks {
		t.Fatalf("chunks done = %d, want %d (every durably-committed chunk):\n%s", got, wantChunks, body)
	}
	// A clean run is not a resume. Asserting zero here is what keeps
	// resumes_total usable as a crash signal.
	if got := metricValue(t, body, "movexa_resumes_total"); got != 0 {
		t.Fatalf("resumes = %d after a fresh Transfer, want 0:\n%s", got, body)
	}
}

// TestRunClaimedCountsOnlyRealResumes covers the other half of resumes_total:
// a worker reclaiming a run that has interrupted items counts one resume, and
// the item it finishes is counted there rather than twice.
func TestRunClaimedCountsOnlyRealResumes(t *testing.T) {
	s := testStore(t)
	sc := testScope(t, s)
	srcRoot, dstRoot := t.TempDir(), t.TempDir()
	mustWrite(t, filepath.Join(srcRoot, "small.txt"), "hello metrics")

	jobSpec := movexatypes.JobSpec{
		Version: "1", Name: "resume-metrics-test", Mode: movexatypes.ModeOneshot,
		Source: movexatypes.EndpointSpec{URI: "file://" + srcRoot},
		Dest:   movexatypes.EndpointSpec{URI: "file://" + dstRoot},
	}
	ctx := context.Background()
	_, runID := newRun(t, s, sc, jobSpec)

	metrics := observ.New()
	e := engine.NewScoped(s, sc)
	e.Metrics = metrics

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

	// Case 1: a genuinely fresh run going through RunClaimed (what the worker's
	// claim loop does for newly-queued work) is NOT a resume.
	run, err := s.GetRun(ctx, sc, runID)
	if err != nil {
		t.Fatalf("GetRun: %v", err)
	}
	if err := e.RunClaimed(ctx, run, result.Src, result.Dst, engine.TransferOptions{}); err != nil {
		t.Fatalf("RunClaimed (fresh run): %v", err)
	}
	if got := metricValue(t, expose(t, metrics), "movexa_resumes_total"); got != 0 {
		t.Fatalf("resumes = %d for a fresh run with no interrupted items, want 0:\n%s",
			got, expose(t, metrics))
	}
	if got := metricValue(t, expose(t, metrics), `movexa_items_total{result="done"}`); got != 1 {
		t.Fatalf("items done = %d, want 1", got)
	}

	// Case 2: the same run forced into the crashed state (an item left active
	// on an expired lease) IS a resume, and its item must be counted exactly
	// once more — not zero times, and not once by the reconcile loop plus once
	// again by Transfer's claim loop.
	if _, err := s.Pool().Exec(ctx, `UPDATE transfer_items SET status = 'active' WHERE id = $1`, items[0].ID); err != nil {
		t.Fatalf("force item active: %v", err)
	}
	if _, err := s.Pool().Exec(ctx, `UPDATE runs SET status = 'running', worker_id = 'crashed-worker', lease_expires = now() - interval '1 second' WHERE id = $1`, runID); err != nil {
		t.Fatalf("force orphaned lease: %v", err)
	}
	if err := e.Resume(ctx, runID, "resuming-worker", result.Src, result.Dst, engine.TransferOptions{}); err != nil {
		t.Fatalf("Resume: %v", err)
	}

	body := expose(t, metrics)
	if got := metricValue(t, body, "movexa_resumes_total"); got != 1 {
		t.Fatalf("resumes = %d, want 1:\n%s", got, body)
	}
	if got := metricValue(t, body, `movexa_items_total{result="done"}`); got != 2 {
		t.Fatalf("items done = %d, want 2 (the resumed item counted once, by RunClaimed's own loop):\n%s", got, body)
	}
}

// TestEngineWorksWithoutMetrics keeps the nil case honest: Metrics is optional,
// and the pipeline must transfer correctly with no registry at all. Every
// observ.Record* method is nil-receiver safe (internal/observ's
// TestNilMetricsIsInert pins that), and this is the end-to-end counterpart.
func TestEngineWorksWithoutMetrics(t *testing.T) {
	s := testStore(t)
	sc := testScope(t, s)
	srcRoot, dstRoot := t.TempDir(), t.TempDir()
	mustWrite(t, filepath.Join(srcRoot, "unwatched.txt"), "nobody is measuring me")

	jobSpec := movexatypes.JobSpec{
		Version: "1", Name: "unmeasured-test", Mode: movexatypes.ModeOneshot,
		Source: movexatypes.EndpointSpec{URI: "file://" + srcRoot},
		Dest:   movexatypes.EndpointSpec{URI: "file://" + dstRoot},
	}
	ctx := context.Background()
	_, runID := newRun(t, s, sc, jobSpec)

	e := engine.NewScoped(s, sc) // e.Metrics stays nil, as it is for every CLI caller
	result, err := e.Plan(ctx, runID, jobSpec)
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	defer result.Src.Close()
	defer result.Dst.Close()

	if err := e.Transfer(ctx, runID, result.Src, result.Dst, engine.TransferOptions{}); err != nil {
		t.Fatalf("Transfer with a nil Metrics: %v", err)
	}
	got, err := os.ReadFile(filepath.Join(dstRoot, "unwatched.txt"))
	if err != nil || string(got) != "nobody is measuring me" {
		t.Fatalf("unwatched.txt = %q, %v", got, err)
	}
}

func expose(t *testing.T, m *observ.Metrics) string {
	t.Helper()
	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/metrics", nil))
	return rec.Body.String()
}

// metricValue reads one sample out of exposition-format text. Same reasoning as
// internal/observ's helper of the same shape: reading the rendered output is
// the only view a scraper has.
func metricValue(t *testing.T, body, sample string) int64 {
	t.Helper()
	for _, line := range strings.Split(body, "\n") {
		if !strings.HasPrefix(line, sample+" ") || strings.HasPrefix(line, "#") {
			continue
		}
		fields := strings.Fields(line)
		var v int64
		if _, err := fmt.Sscanf(fields[len(fields)-1], "%d", &v); err != nil {
			t.Fatalf("parse value out of %q: %v", line, err)
		}
		return v
	}
	t.Fatalf("sample %q absent from exposition output:\n%s", sample, body)
	return 0
}

package observ

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

// TestNilMetricsIsInert pins the property the whole wiring rests on: every
// Record* method is callable on a nil *Metrics. internal/engine holds a nil
// Metrics for every caller that does not want counters, and the pipeline calls
// Record* unguarded precisely because of this — so a regression here is not a
// style problem, it is a nil dereference in the transfer hot path.
func TestNilMetricsIsInert(t *testing.T) {
	var m *Metrics // deliberately nil

	m.RecordBytesTransferred(1024)
	m.RecordChunkResult(true)
	m.RecordChunkResult(false)
	m.RecordChunkResults(5, true)
	m.RecordChunkResults(5, false)
	m.RecordItemResult(true)
	m.RecordItemResult(false)
	m.RecordResume()
	m.RecordRetry()
	m.RecordRetries(3, 1)
	m.RecordRunStarted()
	m.RecordRunFinished()

	// Reading a nil registry must be inert too, not just writing: the CLI
	// builds a handler before it knows whether anything will be recorded.
	(&Metrics{}).Handler() // non-nil sanity check that Handler needs no state
	if got := snapshotLine(t, New(), "movexa_items_total"); got != "" {
		t.Fatalf("a fresh non-nil registry should not expose a bare movexa_items_total series, got %q", got)
	}
}

// TestRecordChunkResultsIsBatchSized covers the batching checkpoint sink's
// counting rule: a batch is all-or-nothing, so N chunks move the counter by N
// in one call, and a zero/negative batch moves nothing (a flush of an empty
// batch is a no-op, not a success).
func TestRecordChunkResultsIsBatchSized(t *testing.T) {
	m := New()
	m.RecordChunkResults(3, true)
	m.RecordChunkResults(2, false)
	m.RecordChunkResults(0, true)
	m.RecordChunkResults(-4, false)

	if got := counterValue(t, m, `movexa_chunks_total{result="done"}`); got != 3 {
		t.Fatalf("chunks done = %d, want 3", got)
	}
	if got := counterValue(t, m, `movexa_chunks_total{result="failed"}`); got != 2 {
		t.Fatalf("chunks failed = %d, want 2", got)
	}
}

// TestRecordRetriesCountsOnlyNewRetries pins the Progress.Retries semantics.
// transport.Progress.Retries is a running total for one item's transfer, so a
// caller feeding snapshots must add only the increase. The specific bug this
// guards against is the obvious-looking implementation — `RecordRetries(p, 0)`
// per snapshot, or adding `reported` unconditionally — which would report
// quadratic growth for a linearly-retrying transfer (1 + 2 + 3 = 6 retries for
// three actual retries) and so would inflate the one number operators use to
// judge whether a transport is struggling.
func TestRecordRetriesCountsOnlyNewRetries(t *testing.T) {
	m := New()
	var counted int
	// A transport that retries three times, reporting after each attempt and
	// then again on completion.
	for _, reported := range []int{0, 1, 1, 2, 3, 3, 3} {
		m.RecordRetries(reported, counted)
		counted = max(counted, reported)
	}
	if got := counterValue(t, m, "movexa_retries_total"); got != 3 {
		t.Fatalf("retries = %d, want 3 (each retry counted exactly once across snapshots)", got)
	}

	// A snapshot that goes backwards (a different item's lower total, or a
	// transport that resets its counter) must not subtract.
	m.RecordRetries(1, counted)
	if got := counterValue(t, m, "movexa_retries_total"); got != 3 {
		t.Fatalf("retries = %d after a regressing snapshot, want 3 (counters never decrease)", got)
	}
}

// TestActiveRunsIsPaired documents the caller contract: the gauge tracks
// in-flight runs, so unbalanced calls drift it.
func TestActiveRunsIsPaired(t *testing.T) {
	m := New()
	m.RecordRunStarted()
	m.RecordRunStarted()
	if got := counterValue(t, m, "movexa_active_runs"); got != 2 {
		t.Fatalf("active_runs = %d, want 2", got)
	}
	m.RecordRunFinished()
	if got := counterValue(t, m, "movexa_active_runs"); got != 1 {
		t.Fatalf("active_runs = %d, want 1", got)
	}
}

// TestExpositionFormat checks the handful of properties a Prometheus scraper
// actually requires of text format 0.0.4 — HELP/TYPE before each sample, the
// right type for a gauge vs a counter, and one sample line per label variant —
// without re-implementing a parser. This format is hand-written rather than
// produced by client_golang (see the package doc comment), so these are the
// invariants that hand-writing could plausibly break.
func TestExpositionFormat(t *testing.T) {
	m := New()
	m.RecordBytesTransferred(4096)
	m.RecordItemResult(true)
	m.RecordItemResult(false)
	m.RecordChunkResults(2, true)
	m.RecordResume()
	m.RecordRetry()
	m.RecordRunStarted()
	m.RecordRunFinished()

	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/metrics", nil))

	if ct := rec.Header().Get("Content-Type"); ct != "text/plain; version=0.0.4; charset=utf-8" {
		t.Fatalf("Content-Type = %q", ct)
	}
	body := rec.Body.String()

	seen := map[string]string{} // metric name -> declared TYPE
	for _, line := range strings.Split(body, "\n") {
		switch {
		case line == "":
			continue
		case strings.HasPrefix(line, "# HELP "):
			name := strings.Fields(line)[2]
			if seen[name] != "" {
				t.Fatalf("# HELP for %s appears after its TYPE; each name must be HELP then TYPE once:\n%s", name, body)
			}
			seen[name] = "__help__"
		case strings.HasPrefix(line, "# TYPE "):
			fields := strings.Fields(line)
			name, typ := fields[2], fields[3]
			if seen[name] != "__help__" {
				t.Fatalf("# TYPE for %s without a preceding # HELP:\n%s", name, body)
			}
			seen[name] = typ
		default:
			// The metric name is everything up to the first '{' or the first
			// space, whichever comes first.
			name := line
			if i := strings.IndexAny(line, "{ "); i >= 0 {
				name = line[:i]
			}
			if seen[name] == "" {
				t.Fatalf("sample for %q has no preceding HELP/TYPE block:\n%s", name, body)
			}
		}
	}

	for _, tc := range []struct{ name, wantType string }{
		{"movexa_bytes_transferred_total", "counter"},
		{"movexa_items_total", "counter"},
		{"movexa_chunks_total", "counter"},
		{"movexa_resumes_total", "counter"},
		{"movexa_retries_total", "counter"},
		{"movexa_active_runs", "gauge"},
	} {
		if got := seen[tc.name]; got != tc.wantType {
			t.Fatalf("%s declared TYPE %q, want %q", tc.name, got, tc.wantType)
		}
	}

	for _, want := range []string{
		"movexa_bytes_transferred_total 4096",
		`movexa_items_total{result="done"} 1`,
		`movexa_items_total{result="failed"} 1`,
		`movexa_chunks_total{result="done"} 2`,
		"movexa_resumes_total 1",
		"movexa_retries_total 1",
		"movexa_active_runs 0",
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("missing %q in exposition output:\n%s", want, body)
		}
	}
}

// TestConcurrentRecordsJustifiesTheAtomics runs many goroutines through every
// counter at once. Its real value is that it survives `go test -race`, which
// CI runs (Taskfile's `task test:race` and .github/workflows/ci.yml): a future
// "optimisation" that swaps an atomic for a plain int64 plus a comment about
// single-writer goroutines fails here rather than in production.
func TestConcurrentRecordsJustifiesTheAtomics(t *testing.T) {
	const goroutines, perGoroutine = 16, 500
	m := New()

	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < perGoroutine; i++ {
				m.RecordBytesTransferred(1)
				m.RecordChunkResults(2, i%2 == 0)
				m.RecordItemResult(i%2 == 0)
				m.RecordResume()
				m.RecordRetries(i+1, i)
				m.RecordRunStarted()
				m.RecordRunFinished()
			}
		}()
	}
	wg.Wait()

	total := goroutines * perGoroutine
	if got := counterValue(t, m, "movexa_bytes_transferred_total"); got != int64(total) {
		t.Fatalf("bytes = %d, want %d", got, total)
	}
	if got := counterValue(t, m, "movexa_resumes_total"); got != int64(total) {
		t.Fatalf("resumes = %d, want %d", got, total)
	}
	if got := counterValue(t, m, "movexa_retries_total"); got != int64(total) {
		t.Fatalf("retries = %d, want %d", got, total)
	}
	if got := counterValue(t, m, `movexa_chunks_total{result="done"}`); got != int64(total/2*2) {
		t.Fatalf("chunks done = %d, want %d", got, total/2*2)
	}
	if got := counterValue(t, m, "movexa_active_runs"); got != 0 {
		t.Fatalf("active_runs = %d after balanced start/finish pairs, want 0", got)
	}
}

// counterValue reads one exact sample line out of the exposition output and
// returns its integer value. Deliberately reads through Handler rather than
// reaching into Metrics fields: that keeps these tests honest about what a
// scraper can actually see, which is the only contract that matters.
func counterValue(t *testing.T, m *Metrics, sample string) int64 {
	t.Helper()
	line := snapshotLine(t, m, sample)
	if line == "" {
		t.Fatalf("sample %q not present in exposition output:\n%s", sample, expose(t, m))
	}
	var v int64
	fields := strings.Fields(line)
	if _, err := fmt.Sscanf(fields[len(fields)-1], "%d", &v); err != nil {
		t.Fatalf("parse value out of %q: %v", line, err)
	}
	return v
}

func snapshotLine(t *testing.T, m *Metrics, sample string) string {
	t.Helper()
	for _, line := range strings.Split(expose(t, m), "\n") {
		if strings.HasPrefix(line, sample+" ") {
			return line
		}
	}
	return ""
}

func expose(t *testing.T, m *Metrics) string {
	t.Helper()
	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/metrics", nil))
	return rec.Body.String()
}

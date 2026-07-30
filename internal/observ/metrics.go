// Package observ provides Movexa's observability primitives: process
// metrics exposed in Prometheus text exposition format (see Metrics), and a
// slog.Logger constructor driven by the CLI's --log-level flag (see
// log.go's Logger).
//
// # Metrics: hand-rolled exposition format, not client_golang
//
// github.com/prometheus/client_golang is not currently a Movexa dependency
// (go.mod carries none of its transitive requirements either), and go.mod
// is a shared, actively-contended file while other agents work elsewhere
// in this repository concurrently. Adding a new dependency safely would
// mean confirming no concurrent edit is touching go.mod at that exact
// moment — not reliably verifiable here without running git commands,
// which this change deliberately avoids (see the Phase 1 task notes this
// package was built under). Rather than risk a go.mod race for what the
// Prometheus exposition format itself documents as a deliberately simple,
// line-oriented text format (see
// https://github.com/prometheus/docs/blob/main/content/docs/instrumenting/exposition_formats.md),
// this package hand-writes it directly against the standard library:
//
//	# HELP <name> <help text>
//	# TYPE <name> counter|gauge
//	<name>{label="value",...} <value>
//
// Counters/gauges are plain sync/atomic values — no registry, no vector
// types, no client_golang-compatible Collector interface. Phase 1's metric
// set is small and fixed; if a future phase needs histograms, per-run
// labels, or anything else that outgrows comfortable hand-writing,
// revisit this decision then — for now, hand-writing is simpler than
// wiring up a Collector-based dependency, not just dependency-safer.
//
// Engine wiring: this package is intentionally standalone. Nothing in
// internal/engine calls into it yet — wiring RecordBytesTransferred /
// RecordChunkResult / RecordItemResult / RecordResume /
// RecordRunStarted+RecordRunFinished into transfer.go, checkpoint.go, and
// resume.go's real call sites is a natural, low-risk follow-up (each call
// is a side-effect-free counter bump, not a behavior change) left
// undone here to keep this change's footprint to observ's own package —
// see the task report for exactly where each would go.
package observ

import (
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
)

// Metrics holds Movexa's process-local counters/gauges: transfer
// throughput (bytes_transferred_total — feed it to Prometheus's rate() for
// an actual bytes/sec figure), item/chunk results, resume count, retry
// count, and how many runs this process currently has active. Every field
// is a sync/atomic value, so all methods are safe for concurrent use from
// many goroutines at once — internal/engine's chunk worker pool and
// multiple concurrently-transferring items would call these concurrently
// if wired in (see the package doc comment).
type Metrics struct {
	bytesTransferred atomic.Int64

	itemsDone   atomic.Int64
	itemsFailed atomic.Int64

	chunksDone   atomic.Int64
	chunksFailed atomic.Int64

	resumes atomic.Int64
	retries atomic.Int64

	activeRuns atomic.Int64
}

// New returns a freshly-zeroed Metrics.
func New() *Metrics {
	return &Metrics{}
}

// RecordBytesTransferred adds n to the running bytes_transferred_total
// counter. Call it as bytes actually land on the destination (e.g. once
// per completed transfer item, or per chunk for a chunked transfer).
func (m *Metrics) RecordBytesTransferred(n int64) {
	m.bytesTransferred.Add(n)
}

// RecordChunkResult records one chunk/part's outcome — a durably-committed
// chunk (see pkg/transport.CheckpointSink) or a chunk verification result
// (see internal/engine/verify.go's per-part comparison) resolving to ok or
// not.
func (m *Metrics) RecordChunkResult(ok bool) {
	if ok {
		m.chunksDone.Add(1)
	} else {
		m.chunksFailed.Add(1)
	}
}

// RecordItemResult records one transfer_item's outcome (see
// internal/engine/transfer.go's ItemFailure bookkeeping — one bad item
// doesn't abort a run, but it's worth counting).
func (m *Metrics) RecordItemResult(ok bool) {
	if ok {
		m.itemsDone.Add(1)
	} else {
		m.itemsFailed.Add(1)
	}
}

// RecordResume increments the count of run resumes — crash-recovery
// restarts where a worker re-claimed an orphaned lease and continued a run
// from its reconciled state (see docs/adr/0002).
func (m *Metrics) RecordResume() {
	m.resumes.Add(1)
}

// RecordRetry increments the count of transport-level retry attempts. Call
// it once per actual retry (e.g. from a transport's own retry loop), not by
// diffing pkg/transport.Progress.Retries snapshots — that field is a
// point-in-time total for one item's transfer, not a per-call delta.
func (m *Metrics) RecordRetry() {
	m.retries.Add(1)
}

// RecordRunStarted/RecordRunFinished track how many runs this process
// currently has active (a run claimed and being transferred, between
// Engine.Transfer starting and returning). Callers must pair every
// RecordRunStarted with exactly one RecordRunFinished — including on the
// error path — or active_runs drifts.
func (m *Metrics) RecordRunStarted() {
	m.activeRuns.Add(1)
}

func (m *Metrics) RecordRunFinished() {
	m.activeRuns.Add(-1)
}

// promLine is one metric name's worth of exposition-format output: a HELP
// and TYPE line, followed by one sample line per label variant.
type promLine struct {
	labels string // "" for an unlabeled series, or e.g. `{result="done"}`.
	value  int64
}

type promMetric struct {
	name string
	help string
	kind string // "counter" | "gauge"
	rows []promLine
}

// snapshot reads every counter/gauge once (each atomic.Load is independent,
// so this is a best-effort, not perfectly transactional, snapshot across
// metrics — the same tradeoff promhttp.Handler makes) and shapes them into
// Prometheus exposition format's grouping: HELP/TYPE once per metric name,
// then every label variant's sample line together.
func (m *Metrics) snapshot() []promMetric {
	return []promMetric{
		{
			name: "movexa_bytes_transferred_total",
			help: "Total bytes transferred across all runs in this process.",
			kind: "counter",
			rows: []promLine{{"", m.bytesTransferred.Load()}},
		},
		{
			name: "movexa_items_total",
			help: "Total transfer items completed, by result.",
			kind: "counter",
			rows: []promLine{
				{`{result="done"}`, m.itemsDone.Load()},
				{`{result="failed"}`, m.itemsFailed.Load()},
			},
		},
		{
			name: "movexa_chunks_total",
			help: "Total chunks/parts transferred or verified, by result.",
			kind: "counter",
			rows: []promLine{
				{`{result="done"}`, m.chunksDone.Load()},
				{`{result="failed"}`, m.chunksFailed.Load()},
			},
		},
		{
			name: "movexa_resumes_total",
			help: "Total number of run resumes (crash-recovery restarts).",
			kind: "counter",
			rows: []promLine{{"", m.resumes.Load()}},
		},
		{
			name: "movexa_retries_total",
			help: "Total number of transport-level retry attempts.",
			kind: "counter",
			rows: []promLine{{"", m.retries.Load()}},
		},
		{
			name: "movexa_active_runs",
			help: "Number of runs currently being transferred by this process.",
			kind: "gauge",
			rows: []promLine{{"", m.activeRuns.Load()}},
		},
	}
}

// writeTo renders the current snapshot in Prometheus text exposition
// format.
func (m *Metrics) writeTo(w io.Writer) error {
	var b strings.Builder
	for _, mt := range m.snapshot() {
		fmt.Fprintf(&b, "# HELP %s %s\n", mt.name, mt.help)
		fmt.Fprintf(&b, "# TYPE %s %s\n", mt.name, mt.kind)
		for _, row := range mt.rows {
			fmt.Fprintf(&b, "%s%s %d\n", mt.name, row.labels, row.value)
		}
	}
	_, err := io.WriteString(w, b.String())
	return err
}

// Handler returns an http.Handler serving the current metric snapshot in
// Prometheus text exposition format — the same content-type and line shape
// github.com/prometheus/client_golang's promhttp.Handler produces (see the
// package doc comment for why this one is hand-written). Safe to call
// repeatedly and to serve concurrently; each request re-reads the live
// atomic counters independently.
func (m *Metrics) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		if err := m.writeTo(w); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
		}
	})
}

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
// Engine wiring: every method is safe to call on a nil *Metrics, because the
// counters are strictly optional. internal/engine holds a *Metrics that is nil
// for every caller that does not want them (the CLI, every test that is not
// about metrics), and a nil check at this boundary is what lets the pipeline
// stay free of `if e.Metrics != nil` at each of a dozen call sites — a guard
// one person forgets is a nil dereference in the transfer hot path, whereas a
// guard in eleven one-line setters is either right everywhere or visibly wrong
// in one file.
//
// What each counter is fed from:
//
//   - bytes_transferred_total — internal/worker's OnProgress delta tracking
//     (transport.Progress.BytesDone is a cumulative per-item snapshot, so the
//     worker diffs successive snapshots for the same key rather than adding
//     each one).
//   - items_total — internal/engine's Transfer/RunClaimed, once per item at
//     the point the item's terminal status is durably written, so the counter
//     and transfer_items.status cannot disagree for long.
//   - chunks_total — the batching checkpoint sink, per durably-committed chunk
//     batch. Not per CommitChunk call: a batch that fails to write failed all
//     of its chunks, and counting the attempts would overstate progress.
//   - resumes_total — Engine.RunClaimed, and only when the run actually has
//     items left interrupted from a previous attempt. Both entry points
//     (Engine.Resume from the CLI, internal/worker's claim loop) go through
//     RunClaimed, so counting here catches the case nobody is watching for:
//     workers silently dying. A genuinely fresh run through RunClaimed is not
//     a resume and is not counted, which is what keeps this metric usable as a
//     crash signal rather than a throughput one.
//   - retries_total — internal/engine, from the Retries field transports report
//     on transport.Progress, counted as a per-item-transfer high-water so one
//     retry is counted once even though it is also reflected in every later
//     snapshot.
//   - active_runs — internal/worker, paired start/finish around processing one
//     claimed run.
//
// Who holds the registry: one *Metrics per process. internal/api builds it at
// New and serves it at GET /metrics, hands the same one to every Engine it
// constructs (tenants.go's engineFor) and to the embedded worker
// (internal/cli/serve.go); a standalone `movexa worker` builds its own and
// serves it on --metrics-addr, because it has no API server to attach to.
// internal/worker.New points the Engine's field at its own Config.Metrics, so
// a worker's pipeline and worker counters cannot land on different registries.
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
//
// Every Record* method accepts a nil receiver and does nothing. See the
// package doc comment for why the nil check lives here rather than at the
// call sites.
func (m *Metrics) RecordBytesTransferred(n int64) {
	if m == nil {
		return
	}
	m.bytesTransferred.Add(n)
}

// RecordChunkResult records one chunk/part's outcome — a durably-committed
// chunk (see pkg/transport.CheckpointSink) or a chunk verification result
// (see internal/engine/verify.go's per-part comparison) resolving to ok or
// not.
func (m *Metrics) RecordChunkResult(ok bool) {
	if m == nil {
		return
	}
	if ok {
		m.chunksDone.Add(1)
	} else {
		m.chunksFailed.Add(1)
	}
}

// RecordChunkResults records n chunk outcomes at once, for a checkpoint sink
// that commits chunks in batches: a batch that fails to write failed every
// chunk in it, and one that succeeded committed all of them, so one call
// with the batch size says exactly that. Equivalent to n calls to
// RecordChunkResult, cheaper and harder to get wrong.
func (m *Metrics) RecordChunkResults(n int, ok bool) {
	if m == nil || n <= 0 {
		return
	}
	if ok {
		m.chunksDone.Add(int64(n))
	} else {
		m.chunksFailed.Add(int64(n))
	}
}

// RecordItemResult records one transfer_item's outcome (see
// internal/engine/transfer.go's ItemFailure bookkeeping — one bad item
// doesn't abort a run, but it's worth counting).
func (m *Metrics) RecordItemResult(ok bool) {
	if m == nil {
		return
	}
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
	if m == nil {
		return
	}
	m.resumes.Add(1)
}

// RecordRetry increments the count of transport-level retry attempts. Call
// it once per actual retry (e.g. from a transport's own retry loop), not by
// diffing pkg/transport.Progress.Retries snapshots — that field is a
// point-in-time total for one item's transfer, not a per-call delta.
func (m *Metrics) RecordRetry() {
	if m == nil {
		return
	}
	m.retries.Add(1)
}

// RecordRetries is the Progress.Retries-aware form of RecordRetry: given the
// retry count a transport reported and how many of that item's retries have
// already been counted, it records only the ones not yet seen. Use it when
// the signal arrives as progress snapshots rather than from inside the retry
// loop itself.
func (m *Metrics) RecordRetries(reported, alreadyCounted int) {
	if m == nil || reported <= alreadyCounted {
		return
	}
	m.retries.Add(int64(reported - alreadyCounted))
}

// RecordRunStarted/RecordRunFinished track how many runs this process
// currently has active (a run claimed and being transferred, between
// Engine.Transfer starting and returning). Callers must pair every
// RecordRunStarted with exactly one RecordRunFinished — including on the
// error path — or active_runs drifts.
func (m *Metrics) RecordRunStarted() {
	if m == nil {
		return
	}
	m.activeRuns.Add(1)
}

func (m *Metrics) RecordRunFinished() {
	if m == nil {
		return
	}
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

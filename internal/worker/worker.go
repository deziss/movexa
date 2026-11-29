// Package worker implements the standalone claim loop: repeatedly claim
// whatever's next off the queue (internal/queue), drive it to completion via
// engine.RunClaimed, and heartbeat the lease while doing so. The fencing
// contract in docs/adr/0002-dest-as-source-of-truth-resume.md demands that a
// worker which loses its lease stop touching the run's state immediately —
// see the heartbeat/process interplay below, which is the load-bearing part
// of this package. See internal/cli/worker.go for the CLI entrypoint that
// constructs one of these against a real Store/Queue/Bus.
package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"

	"github.com/deziss/movexa/internal/bus"
	"github.com/deziss/movexa/internal/engine"
	"github.com/deziss/movexa/internal/observ"
	"github.com/deziss/movexa/internal/queue"
	"github.com/deziss/movexa/internal/store"
	"github.com/deziss/movexa/internal/store/db"
	"github.com/deziss/movexa/pkg/movexatypes"
	"github.com/deziss/movexa/pkg/transport"
)

// defaultConcurrency and defaultPollInterval back Config's zero-value
// defaults — Config{} is a legitimate, useful configuration (see New).
const (
	defaultConcurrency  = 4
	defaultPollInterval = 2 * time.Second
)

// heartbeatInterval is how often a claimed run's lease is renewed while it's
// being processed: store.DefaultLeaseSeconds/3, the 3x safety margin
// documented on that const. Package-level (rather than part of Config) so a
// white-box test can shrink it for the duration of a single test instead of
// waiting out a real ~10s tick to prove lease-loss cancellation works;
// production callers (internal/cli/worker.go, via New) never touch this.
var heartbeatInterval = time.Duration(store.DefaultLeaseSeconds) * time.Second / 3

// Config configures a Worker's behavior.
type Config struct {
	// Concurrency is how many runs this worker processes at once. <= 0
	// uses defaultConcurrency (4).
	Concurrency int
	// PollInterval is how often to check for claimable work when idle.
	// <= 0 uses defaultPollInterval (2s).
	PollInterval time.Duration
	// Metrics receives this Worker's RecordRunStarted/RecordRunFinished/
	// RecordBytesTransferred calls (see process). nil uses a fresh
	// observ.New() that nothing else observes — internal/cli/serve.go
	// passes api.Server.Metrics() instead so the embedded worker's activity
	// shows up on that same process's GET /metrics.
	Metrics *observ.Metrics
}

func (c Config) withDefaults() Config {
	if c.Concurrency <= 0 {
		c.Concurrency = defaultConcurrency
	}
	if c.PollInterval <= 0 {
		c.PollInterval = defaultPollInterval
	}
	if c.Metrics == nil {
		c.Metrics = observ.New()
	}
	return c
}

// Worker drives claimed runs to completion against a shared Queue. Safe to
// run many instances (many goroutines, many processes, many hosts)
// concurrently against the same queue — Store's SKIP LOCKED claim already
// guarantees no two workers ever get the same run.
type Worker struct {
	engine   *engine.Engine
	queue    queue.Queue
	bus      bus.Bus
	cfg      Config
	workerID string
}

// New constructs a Worker. workerID is generated once per instance —
// "worker-<hostname>-<pid>" — and stays stable for the process's lifetime;
// every Claim/RenewLease call this Worker makes uses it.
//
// e is expected to be a CROSS-TENANT Engine (engine.New's default), and every
// store call below runs in e.Scope. That is correct rather than an oversight:
// a worker drains the shared queue, which is tenant-blind by design (see
// store.Store.ClaimRun and queue.PostgresQueue.RenewLease), and it only ever
// touches rows reachable from a run the queue just handed it — never from an
// identifier any caller supplied. Handing this a tenant-scoped Engine would
// produce a worker that claims runs it then cannot read.
//
// New also points e.Metrics at cfg.Metrics, so the pipeline-level counters the
// Engine reports (items, chunks, resumes, retries) land on the same registry
// as the worker's own (bytes, active runs). Doing it here rather than at every
// construction site means there is no way to build a worker whose Engine
// reports into a different — or nonexistent — registry.
func New(e *engine.Engine, q queue.Queue, b bus.Bus, cfg Config) *Worker {
	hostname, err := os.Hostname()
	if err != nil || hostname == "" {
		hostname = "unknown-host"
	}
	cfg = cfg.withDefaults()
	if e != nil {
		e.Metrics = cfg.Metrics
	}
	return &Worker{
		engine:   e,
		queue:    q,
		bus:      b,
		cfg:      cfg,
		workerID: fmt.Sprintf("worker-%s-%d", hostname, os.Getpid()),
	}
}

// Run blocks, claiming and processing runs until ctx is cancelled (e.g.
// ctrl-C via cmd/movexa/main.go's signal.NotifyContext), then returns nil
// once every in-flight run this worker was processing has finished being
// processed. Up to cfg.Concurrency runs are processed concurrently via a
// simple semaphore; claiming a new run blocks (rather than erroring) once
// that many are already in flight.
func (w *Worker) Run(ctx context.Context) error {
	sem := make(chan struct{}, w.cfg.Concurrency)
	var wg sync.WaitGroup
	defer wg.Wait()

	ticker := time.NewTicker(w.cfg.PollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil
		case sem <- struct{}{}:
		}

		run, err := w.queue.Claim(ctx, w.workerID)
		if err != nil {
			<-sem // didn't start anything; give the slot back.
			if !errors.Is(err, queue.ErrNothingClaimable) {
				// A genuinely unexpected claim error (e.g. a transient DB
				// problem) — worth logging, but not fatal to the loop; the
				// normal idle case (nothing claimable right now) is NOT
				// logged at all, mirroring internal/cli/resume.go's
				// philosophy that a claim miss is not a failure.
				log.Printf("worker %s: claim: %v", w.workerID, err)
			}
			select {
			case <-ctx.Done():
				return nil
			case <-ticker.C:
			}
			continue
		}

		wg.Add(1)
		go func(run db.Run) {
			defer wg.Done()
			defer func() { <-sem }()
			if perr := w.process(ctx, run); perr != nil {
				log.Printf("worker %s: run %s: %v", w.workerID, run.ID, perr)
			}
		}(run)
	}
}

// process drives one already-claimed run to completion: resolves its
// JobSpec, opens fresh endpoint Sessions, wires progress to the bus, starts
// the lease-renewal heartbeat, and calls engine.RunClaimed — cancelling
// RunClaimed's context the instant the heartbeat detects this worker has
// lost the lease (see heartbeat below and
// docs/adr/0002-dest-as-source-of-truth-resume.md). Returns a non-nil error
// on any failure; the caller (Run) only logs it — the run's OWN persisted
// status is the durable record of outcome, not this return value.
func (w *Worker) process(ctx context.Context, run db.Run) error {
	job, err := w.engine.Store.GetJob(ctx, w.engine.Scope, run.JobID)
	if err != nil {
		return w.fail(ctx, run.ID, fmt.Errorf("worker: get job: %w", err))
	}
	jobSpec, err := store.DecodeJobSpec(job)
	if err != nil {
		return w.fail(ctx, run.ID, fmt.Errorf("worker: decode job spec: %w", err))
	}

	ep, err := w.engine.OpenEndpoints(ctx, jobSpec)
	if err != nil {
		return w.fail(ctx, run.ID, fmt.Errorf("worker: open endpoints: %w", err))
	}
	defer ep.Close()

	// runCtx is what actually drives RunClaimed/Transfer: cancelling it is
	// the mechanism (task-required, not a nice-to-have) that stops an
	// in-flight transfer the instant this worker learns it no longer owns
	// the run's lease. leaseLost distinguishes "we lost the lease" from
	// "our own cleanup cancelled runCtx once processing finished normally"
	// (see the defer order below) — the two must be told apart because only
	// the FIRST case must suppress the final SetRunStatus write: writing a
	// terminal status for a run another worker has already reclaimed and is
	// actively reconciling would be exactly the stale zombie-write
	// split-brain scenario fencing exists to prevent.
	runCtx, cancel := context.WithCancel(ctx)
	var leaseLost atomic.Bool
	heartbeatDone := make(chan struct{})
	go w.heartbeat(runCtx, run.ID, cancel, &leaseLost, heartbeatInterval, heartbeatDone)
	// Declared in this order so cancel() (last declared, so it runs FIRST
	// on return) proactively wakes the heartbeat immediately when
	// processing finishes — rather than the heartbeat goroutine sitting on
	// its ticker for up to heartbeatInterval before process() can return —
	// and only THEN do we wait for it to actually exit.
	defer func() { <-heartbeatDone }()
	defer cancel()

	w.cfg.Metrics.RecordRunStarted()
	defer w.cfg.Metrics.RecordRunFinished()

	// p.BytesDone is a cumulative per-item total (see pkg/transport.Progress's
	// doc comment), not a delta — lastBytes turns successive snapshots for
	// the same key into the delta RecordBytesTransferred expects. Guarded by
	// a mutex because a chunked item transferring to a RandomWriter
	// destination reports progress from multiple concurrent chunk goroutines
	// (see transports/stream's transferChunkedParallel).
	var progressMu sync.Mutex
	lastBytes := make(map[string]int64)
	opts := engine.TransferOptions{
		Parallelism: jobSpec.Options.Concurrency,
		OnProgress: func(p transport.Progress) {
			progressMu.Lock()
			delta := p.BytesDone - lastBytes[p.Key]
			if delta > 0 {
				lastBytes[p.Key] = p.BytesDone
			}
			progressMu.Unlock()
			if delta > 0 {
				w.cfg.Metrics.RecordBytesTransferred(delta)
			}

			data, merr := json.Marshal(p)
			if merr != nil {
				log.Printf("worker %s: marshal progress for run %s: %v", w.workerID, run.ID, merr)
				return
			}
			// Deliberately published on ctx (the outer, non-run-cancelled
			// context), not runCtx: progress is a best-effort observability
			// side-channel (see pkg/transport.Progress's doc comment — "not
			// the durable checkpoint record"), not a write to run/transfer
			// state, so it isn't subject to the fencing concern runCtx's
			// cancellation exists to enforce. This just avoids spuriously
			// failing to publish the last couple of in-flight progress
			// updates at the exact moment a lease is lost.
			if perr := w.bus.Publish(ctx, bus.Subject(run.ID.String()), data); perr != nil {
				log.Printf("worker %s: publish progress for run %s: %v", w.workerID, run.ID, perr)
			}
		},
	}

	runErr := w.engine.RunClaimed(runCtx, run, ep.Src, ep.Dst, opts)

	if leaseLost.Load() {
		return fmt.Errorf("worker %s: lost lease on run %s mid-processing (another worker reclaimed it): %w", w.workerID, run.ID, runErr)
	}

	// Mirrors internal/cli/run.go's exact final success/failure logic: done
	// on success, failed with the error message otherwise.
	finalStatus := movexatypes.RunDone
	errMsg := ""
	if runErr != nil {
		finalStatus = movexatypes.RunFailed
		errMsg = runErr.Error()
	}
	if err := w.engine.Store.SetRunStatus(ctx, w.engine.Scope, run.ID, finalStatus, errMsg); err != nil {
		return fmt.Errorf("worker %s: set final run status for run %s: %w", w.workerID, run.ID, err)
	}
	return runErr
}

// fail records cause as the run's terminal failure (mirroring
// internal/cli/run.go's RunFailed-with-error-message convention) and returns
// cause unchanged, for early failures (resolving the job spec, opening
// endpoints) that happen before the lease-heartbeat machinery even starts —
// at that point this worker definitely still holds the lease uncontested,
// so writing the final status directly is safe.
func (w *Worker) fail(ctx context.Context, runID uuid.UUID, cause error) error {
	if err := w.engine.Store.SetRunStatus(ctx, w.engine.Scope, runID, movexatypes.RunFailed, cause.Error()); err != nil {
		log.Printf("worker %s: set failed status for run %s (after error %v): %v", w.workerID, runID, cause, err)
	}
	return cause
}

// heartbeat renews runID's lease every interval until ctx is done. If
// RenewLease ever reports the lease is no longer ours (false, nil — fencing
// rejected the renewal because another worker already reclaimed the run),
// it records that in leaseLost and cancels cancel(), which is runCtx's own
// cancel function in process — the mechanism that stops the in-flight
// RunClaimed/Transfer call from continuing to write after losing ownership.
// A transient error from RenewLease itself (e.g. a DB blip) is logged and
// retried next tick; it is NOT treated as lease loss.
func (w *Worker) heartbeat(ctx context.Context, runID uuid.UUID, cancel context.CancelFunc, leaseLost *atomic.Bool, interval time.Duration, done chan<- struct{}) {
	defer close(done)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			ok, err := w.queue.RenewLease(ctx, runID, w.workerID)
			if err != nil {
				log.Printf("worker %s: renew lease for run %s: %v", w.workerID, runID, err)
				continue
			}
			if !ok {
				leaseLost.Store(true)
				log.Printf("worker %s: lost lease for run %s (reclaimed by another worker) — cancelling in-flight work", w.workerID, runID)
				cancel()
				return
			}
		}
	}
}

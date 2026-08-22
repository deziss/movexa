// Package queue wraps internal/store's claim/lease queries behind a small
// interface, so a future Temporal-backed implementation (see docs/DEFERRED.md's
// "Temporal-backed job queue" row: "Queue interface exists; only
// implementation is Postgres SKIP LOCKED") is a drop-in swap for
// internal/worker, not a rewrite. PostgresQueue is Phase 1's only
// implementation.
package queue

import (
	"context"
	"errors"

	"os"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/deziss/movexa/internal/store"
	"github.com/deziss/movexa/internal/store/db"
)

// ErrNothingClaimable means no run was available to claim right now — the
// normal idle state of a poll loop (see internal/worker.Worker.Run), not an
// error worth logging loudly. Queue implementations translate whatever their
// backend reports for "nothing to claim" into this sentinel so callers never
// need to import a backend-specific error type (e.g. pgx.ErrNoRows) just to
// check for it.
var ErrNothingClaimable = errors.New("queue: nothing claimable right now")

// Queue is the claim/lease surface internal/worker drives. Deliberately kept
// this small and store-agnostic-looking: a Temporal-backed (or other) queue
// implementation only needs to satisfy this to be a drop-in replacement for
// PostgresQueue, with no changes to internal/worker.
type Queue interface {
	// Claim claims the next available run for workerID — planned, or
	// running with an expired lease (an orphan from a crashed/killed
	// worker) — or returns (db.Run{}, ErrNothingClaimable) if nothing is
	// claimable right now.
	Claim(ctx context.Context, workerID string) (db.Run, error)

	// RenewLease extends a held lease. Returns false if workerID no longer
	// owns it — the fencing check; callers MUST stop touching the run's
	// transfer state once this returns false (see
	// docs/adr/0002-dest-as-source-of-truth-resume.md).
	RenewLease(ctx context.Context, runID uuid.UUID, workerID string) (bool, error)
}

// PostgresQueue implements Queue over an already-open *store.Store — Phase
// 1's only Queue implementation; Store's own ClaimRun/RenewLease already do
// the real work (SKIP LOCKED claim, fencing-checked lease renewal), so this
// is purely a translation layer for internal/worker's convenience.
type PostgresQueue struct {
	Store *store.Store
}

// New constructs a PostgresQueue over an already-open Store.
func New(s *store.Store) *PostgresQueue {
	return &PostgresQueue{Store: s}
}

// NewFromEnv constructs a Queue instance, automatically wrapping PostgresQueue
// with a TemporalQueue if MOVEXA_TEMPORAL_ENDPOINT or TEMPORAL_ENDPOINT is set.
func NewFromEnv(s *store.Store) Queue {
	pgQ := New(s)
	endpoint := os.Getenv("MOVEXA_TEMPORAL_ENDPOINT")
	if endpoint == "" {
		endpoint = os.Getenv("TEMPORAL_ENDPOINT")
	}
	if endpoint == "" {
		return pgQ
	}
	namespace := os.Getenv("MOVEXA_TEMPORAL_NAMESPACE")
	if namespace == "" {
		namespace = "default"
	}
	taskQueue := os.Getenv("MOVEXA_TEMPORAL_TASK_QUEUE")
	if taskQueue == "" {
		taskQueue = "movexa-task-queue"
	}

	return NewTemporalQueue(TemporalConfig{
		Endpoint:    endpoint,
		Namespace:   namespace,
		TaskQueue:   taskQueue,
		PollTimeout: 5 * time.Second,
	}, pgQ)
}

// Claim implements Queue by delegating to Store.ClaimRun and translating its
// pgx.ErrNoRows into ErrNothingClaimable.
func (q *PostgresQueue) Claim(ctx context.Context, workerID string) (db.Run, error) {
	run, err := q.Store.ClaimRun(ctx, workerID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return db.Run{}, ErrNothingClaimable
		}
		return db.Run{}, err
	}
	return run, nil
}

// RenewLease implements Queue by delegating directly to Store.RenewLease —
// its return semantics (false = fencing rejected the renewal, no error) are
// already exactly what Queue documents.
//
// store.CrossTenant() is correct and deliberate here, for the same reason
// Claim above is unscoped: this is the SHARED work queue, and a lease renewal
// is the continuation of a claim this queue already made without regard to
// tenant. A tenant-scoped renewal would be strictly worse than useless — the
// worker holding the lease has no tenant identity to scope with, so it would
// simply fail the fencing check and abandon a run mid-transfer. Per-tenant
// worker pools are a separate feature (see docs/DEFERRED.md).
func (q *PostgresQueue) RenewLease(ctx context.Context, runID uuid.UUID, workerID string) (bool, error) {
	return q.Store.RenewLease(ctx, store.CrossTenant(), runID, workerID)
}

// compile-time assertion that PostgresQueue satisfies Queue.
var _ Queue = (*PostgresQueue)(nil)

// Package engine implements the five-stage pipeline — Discover, Plan,
// Transfer, Verify, Resume — that is one Run. See docs/ENGINE.md
// before changing anything here; the Resume section in particular is the
// correctness core the whole project rests on. (The design blueprint's
// sixth stage, Rollback, is not implemented: --atomic errors and
// options.atomic is refused at spec validation.)
//
// engine is the only package that touches internal/store and internal/bus
// for transfer state — connectors and transports never see a database
// handle or a message bus (see docs/ARCHITECTURE.md's ownership rules).
package engine

import (
	"github.com/deziss/movexa/internal/observ"
	"github.com/deziss/movexa/internal/store"
)

// Engine ties the store to the connector/transport registries and exposes
// the pipeline stages as methods. It holds no per-run state itself — every
// method takes the run/item identifiers it needs and reads/writes through
// Store, so a single Engine safely serves many concurrent runs (see
// internal/worker, which is what actually drives many Engine calls
// concurrently across claimed runs).
//
// # Scope
//
// Scope is the tenant boundary EVERY store call this package makes is
// evaluated in. It lives on the Engine rather than on each method's parameter
// list because an Engine is already the per-caller handle: internal/worker
// holds one cross-tenant Engine for the shared queue, and internal/api builds
// one per request from the requesting Principal's tenant (see
// api.Server.engineFor — the API deliberately keeps NO cross-tenant Engine
// field for a handler to reach for by accident).
//
// Store rejects the zero Scope outright (store.ErrNoScope), so an Engine
// constructed by hand as `&Engine{Store: s}` fails closed on its first query
// instead of quietly reading every tenant's rows.
type Engine struct {
	Store *store.Store

	// Scope is exported so a caller can see what it built; prefer
	// New(...).WithScope(...) over mutating it in place.
	Scope store.Scope

	// Metrics, when non-nil, receives the counters the pipeline can report
	// from inside itself: item outcomes, chunk commits, resumes, and transport
	// retries. Exported for the same reason Scope is — a caller that already
	// holds a *Metrics (internal/api hands the same one to its embedded
	// worker, so /metrics reflects that process's real activity) sets it once
	// at construction.
	//
	// Nil is the common case and is not a bug: the CLI and every test that is
	// not about metrics leave it nil, and every observ.Record* method accepts
	// a nil receiver, so the pipeline never guards a counter bump. That is
	// deliberate — see internal/observ's package doc comment.
	Metrics *observ.Metrics
}

// New constructs a CROSS-TENANT Engine over an already-open Store — the shape
// internal/worker and internal/queue want, since the shared work queue drains
// every tenant's runs from one pool of workers (see store.Store.ClaimRun).
//
// Any caller acting on behalf of an authenticated identity must narrow it:
// New(s).WithScope(store.ForTenant(id)). internal/api never keeps the result
// of a bare New around; see api.Server.engineFor.
func New(s *store.Store) *Engine {
	return &Engine{Store: s, Scope: store.CrossTenant()}
}

// NewScoped constructs an Engine bound to sc. Equivalent to
// New(s).WithScope(sc), spelled as one call for the common case.
func NewScoped(s *store.Store, sc store.Scope) *Engine {
	return &Engine{Store: s, Scope: sc}
}

// WithScope returns a copy of e evaluated in sc. The receiver is unchanged,
// so one Engine can safely be narrowed per request/per command without any
// locking.
func (e *Engine) WithScope(sc store.Scope) *Engine {
	clone := *e
	clone.Scope = sc
	return &clone
}

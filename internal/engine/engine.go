// Package engine implements the six-stage pipeline — Discover, Plan,
// Transfer, Verify, Resume, Rollback — that is one Run. See docs/ENGINE.md
// before changing anything here; the Resume section in particular is the
// correctness core the whole project rests on.
//
// engine is the only package that touches internal/store and internal/bus
// for transfer state — connectors and transports never see a database
// handle or a message bus (see docs/ARCHITECTURE.md's ownership rules).
package engine

import (
	"github.com/deziss/movexa/internal/store"
)

// Engine ties the store to the connector/transport registries and exposes
// the pipeline stages as methods. It holds no per-run state itself — every
// method takes the run/item identifiers it needs and reads/writes through
// Store, so a single Engine safely serves many concurrent runs (see
// internal/worker, which is what actually drives many Engine calls
// concurrently across claimed runs).
type Engine struct {
	Store *store.Store
}

// New constructs an Engine over an already-open Store.
func New(s *store.Store) *Engine {
	return &Engine{Store: s}
}

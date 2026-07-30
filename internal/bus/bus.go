// Package bus is a thin progress-publishing abstraction with a REQUIRED
// no-op fallback: internal/worker publishes one message per
// transport.Progress event during a Transfer/RunClaimed call, and must run
// identically whether or not anyone is listening for that live progress. See
// internal/cli/root.go's --nats-url flag help text ("engine no-ops if
// unset") and its MOVEXA_NATS_URL env binding — Open honors that exact
// convention.
//
// Implementation note (Phase 1): the intended backend is NATS core publish
// (see Open's doc comment for why plain pub/sub, not JetStream). As of this
// package's introduction, github.com/nats-io/nats.go is NOT present in this
// module's go.mod/go.sum, and this package's instructions are to neither run
// `go get`/`go mod tidy` nor touch go.mod/go.sum directly — so Open cannot
// actually dial NATS yet. What IS fully implemented and real: the Bus
// interface, the required NoOpBus fallback (the empty-natsURL path, which is
// everything internal/worker needs to run correctly with no message bus
// configured), and Open's contract for when NATS support does land — a
// non-empty natsURL is a real error, never a silent no-op. Once nats.go is
// added to go.mod (a separate, explicit dependency decision outside this
// package's scope), swapping Open's non-empty branch for a real
// nats.Connect + *nats.Conn-backed Bus is a small, isolated change confined
// to this one function.
package bus

import (
	"context"
	"fmt"
)

// Bus is the publish surface internal/worker drives. Kept deliberately small
// so a JetStream-backed (durable, replayable) implementation is a drop-in
// swap later without touching internal/worker at all.
type Bus interface {
	// Publish sends data (JSON-marshaled transport.Progress, in every
	// current caller) on subject. Implementations should treat this as
	// best-effort, fire-and-forget signaling — see pkg/transport.Progress's
	// own doc comment: "not the durable checkpoint record" — never the
	// system of record for transfer state (that's internal/store).
	Publish(ctx context.Context, subject string, data []byte) error

	// Close releases any underlying connection. Safe to call once, on
	// shutdown.
	Close()
}

// Subject returns the subject a run's progress is published on:
// movexa.run.<runID>.progress.
func Subject(runID string) string {
	return fmt.Sprintf("movexa.run.%s.progress", runID)
}

// NoOpBus is the REQUIRED fallback used whenever no NATS URL is configured
// (see Open) — every method is a genuine no-op that never errors, so
// internal/worker runs identically whether or not live progress publishing
// is configured. The zero value is ready to use.
type NoOpBus struct{}

// Publish implements Bus and is always a no-op.
func (NoOpBus) Publish(context.Context, string, []byte) error { return nil }

// Close implements Bus and is always a no-op.
func (NoOpBus) Close() {}

// compile-time assertion that NoOpBus satisfies Bus.
var _ Bus = NoOpBus{}

// Open returns a Bus for natsURL.
//
// An empty natsURL silently returns a *NoOpBus — the default, expected path
// for anyone not running NATS (see internal/cli/root.go's --nats-url flag
// help: "engine no-ops if unset"). A NON-empty natsURL means the operator
// explicitly asked for live progress publishing, so failing to actually
// provide that must be a real, returned error — never a silent downgrade to
// the no-op path.
//
// Backend choice: plain NATS core publish (nats.Conn.Publish), not
// JetStream, is the intended Phase 1 implementation once nats.go is a
// dependency. Progress is explicitly documented as best-effort and NOT the
// durable checkpoint record (pkg/transport.Progress: "a best-effort,
// frequent update... not the durable checkpoint record"), so JetStream's
// durability/replay/ack guarantees would be solving a problem this data
// doesn't have, at the cost of provisioning a stream/consumer the operator
// would otherwise never need. See this package's doc comment for why Open
// cannot yet dial NATS at all in this build.
func Open(natsURL string) (Bus, error) {
	if natsURL == "" {
		return NoOpBus{}, nil
	}
	return nil, fmt.Errorf("bus: NATS support (%q requested) requires github.com/nats-io/nats.go, which is not currently a dependency of this module (go.mod/go.sum are unchanged — see this package's doc comment); leave --nats-url/MOVEXA_NATS_URL unset to run with the no-op bus, or add the dependency and wire a real *nats.Conn-backed Bus into Open", natsURL)
}

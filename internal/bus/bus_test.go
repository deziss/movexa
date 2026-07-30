package bus_test

import (
	"context"
	"testing"

	"github.com/deziss/movexa/internal/bus"
)

// TestOpenEmptyURLReturnsNoOpBus exercises the REQUIRED no-op path for
// certain: an empty natsURL (the default — no --nats-url/MOVEXA_NATS_URL
// configured) must silently succeed with a working, harmless Bus.
func TestOpenEmptyURLReturnsNoOpBus(t *testing.T) {
	b, err := bus.Open("")
	if err != nil {
		t.Fatalf(`Open("") = %v, want nil error (empty URL must silently no-op)`, err)
	}
	defer b.Close()

	if _, ok := b.(bus.NoOpBus); !ok {
		t.Fatalf(`Open("") returned %T, want bus.NoOpBus`, b)
	}
}

// TestNoOpBusPublishNeverErrors confirms NoOpBus itself (not just Open's
// wiring of it) is a genuine, always-succeeding no-op — internal/worker must
// run identically whether or not a bus is configured.
func TestNoOpBusPublishNeverErrors(t *testing.T) {
	var b bus.Bus = bus.NoOpBus{}
	if err := b.Publish(context.Background(), bus.Subject("some-run-id"), []byte(`{"key":"x"}`)); err != nil {
		t.Fatalf("NoOpBus.Publish = %v, want nil", err)
	}
	b.Close() // must not panic.
	b.Close() // and must be safe to call more than once.
}

// TestSubjectConvention pins the subject naming convention this package's
// doc comment (and internal/worker) both rely on.
func TestSubjectConvention(t *testing.T) {
	got := bus.Subject("abc-123")
	want := "movexa.run.abc-123.progress"
	if got != want {
		t.Fatalf("Subject(%q) = %q, want %q", "abc-123", got, want)
	}
}

// TestOpenNonEmptyURLIsARealErrorNotSilent confirms Open never silently
// degrades to a no-op when the caller explicitly asked for NATS — see Open's
// doc comment: "never a silent downgrade to the no-op path."
//
// NOTE on scope: this build's Open cannot dial NATS at all yet —
// github.com/nats-io/nats.go is not currently a dependency of this module
// (see bus.go's package doc comment for why, and the constraints that keep
// this package from adding it). So this test deliberately does NOT exercise
// real broker connectivity — there is no code path here that requires a
// live NATS server to test, which is also why there is nothing in this file
// to skip under the "no NATS reachable" convention other integration tests
// in this repo use: a live server wouldn't change this assertion's outcome
// either way in the current build. Once a real nats.go-backed Open lands,
// this same assertion should still hold for an unreachable address, and a
// SEPARATE test exercising an actually-reachable NATS server (skipped
// gracefully when one isn't configured/reachable) should be added alongside
// it.
func TestOpenNonEmptyURLIsARealErrorNotSilent(t *testing.T) {
	b, err := bus.Open("nats://127.0.0.1:4222")
	if err == nil {
		b.Close()
		t.Fatal("Open(non-empty) = nil error, want a real error (never silently no-op for an explicit request)")
	}
}

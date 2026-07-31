// White-box tests for retry, the outer retry/backoff loop Transfer wraps
// transferOnce in — see croc.go's package doc comment, "Reliability"
// section. Unlike croc_test.go (package croc_test, black-box, gated behind
// requireCrocBinary for anything that actually shells out), this file is
// package croc specifically so it can call the unexported retry directly:
// retry's looping/backoff/cancellation policy is pure and deterministic,
// worth testing in isolation without needing the real croc binary or a
// live relay at all.
package croc

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/deziss/movexa/pkg/transport"
)

func TestRetrySucceedsOnFirstAttemptWithoutRetrying(t *testing.T) {
	calls := 0
	prog := make(chan transport.Progress, 8)
	want := transport.Result{Bytes: 42}

	got, err := retry(context.Background(), "k", prog, func(context.Context) (transport.Result, error) {
		calls++
		return want, nil
	})
	if err != nil {
		t.Fatalf("retry: %v", err)
	}
	if got.Bytes != want.Bytes {
		t.Fatalf("retry result.Bytes = %d, want %d", got.Bytes, want.Bytes)
	}
	if calls != 1 {
		t.Fatalf("attempt called %d times, want 1 (should not retry a success)", calls)
	}
	select {
	case p := <-prog:
		t.Fatalf("unexpected progress sent on an unretried success: %+v", p)
	default:
	}
}

func TestRetryRetriesUntilSuccess(t *testing.T) {
	calls := 0
	prog := make(chan transport.Progress, 8)
	want := transport.Result{Bytes: 7}
	failsFirst := errors.New("transient")

	start := time.Now()
	got, err := retry(context.Background(), "k", prog, func(context.Context) (transport.Result, error) {
		calls++
		if calls < 3 {
			return transport.Result{}, failsFirst
		}
		return want, nil
	})
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("retry: %v", err)
	}
	if got.Bytes != want.Bytes {
		t.Fatalf("retry result.Bytes = %d, want %d", got.Bytes, want.Bytes)
	}
	if calls != 3 {
		t.Fatalf("attempt called %d times, want 3 (2 failures + 1 success, within maxAttempts=%d)", calls, maxAttempts)
	}
	// Two backoff waits happened (before attempt 2 and before attempt 3);
	// a Timer never fires earlier than requested, so at least one full
	// baseBackoff must have elapsed — a loose floor chosen to avoid
	// flakiness while still proving retry actually waited rather than
	// busy-looping.
	if elapsed < baseBackoff {
		t.Fatalf("elapsed %s is suspiciously short for 2 backoff waits — did retry stop actually waiting?", elapsed)
	}

	var retriesSeen []int
	for {
		select {
		case p := <-prog:
			retriesSeen = append(retriesSeen, p.Retries)
			continue
		default:
		}
		break
	}
	if len(retriesSeen) != 2 || retriesSeen[0] != 1 || retriesSeen[1] != 2 {
		t.Fatalf("Progress.Retries sequence = %v, want [1 2]", retriesSeen)
	}
}

func TestRetryGivesUpAfterMaxAttempts(t *testing.T) {
	calls := 0
	lastErr := errors.New("persistent failure")

	_, err := retry(context.Background(), "k", nil, func(context.Context) (transport.Result, error) {
		calls++
		return transport.Result{}, lastErr
	})
	if err == nil {
		t.Fatal("retry succeeded, want an error after exhausting all attempts")
	}
	if !errors.Is(err, lastErr) {
		t.Fatalf("retry error = %v, want it to wrap %v", err, lastErr)
	}
	if calls != maxAttempts {
		t.Fatalf("attempt called %d times, want exactly maxAttempts=%d", calls, maxAttempts)
	}
}

func TestRetryStopsPromptlyWhenContextCancelledDuringBackoff(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	// Cancel shortly after the first (fast, synchronous) failed attempt
	// returns, timed to land while retry is sitting in the backoff wait
	// before attempt 2 (baseBackoff=500ms) rather than during the attempt
	// call itself.
	time.AfterFunc(10*time.Millisecond, cancel)
	calls := 0

	start := time.Now()
	_, err := retry(ctx, "k", nil, func(context.Context) (transport.Result, error) {
		calls++
		return transport.Result{}, errors.New("transient")
	})
	elapsed := time.Since(start)

	if !errors.Is(err, context.Canceled) {
		t.Fatalf("retry error = %v, want context.Canceled", err)
	}
	if calls != 1 {
		t.Fatalf("attempt called %d times, want exactly 1 (should stop waiting during backoff rather than trying attempt 2)", calls)
	}
	if elapsed >= baseBackoff {
		t.Fatalf("retry took %s, want well under baseBackoff=%s — it should stop waiting the instant ctx is cancelled, not ride out the timer", elapsed, baseBackoff)
	}
}

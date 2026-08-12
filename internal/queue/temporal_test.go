package queue

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/deziss/movexa/internal/store/db"
	"github.com/google/uuid"
)

func TestTemporalQueueClaimAndRenewLease(t *testing.T) {
	testRunID := uuid.New()

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if stringsContains(r.URL.Path, "poll") {
			run := db.Run{
				ID:     testRunID,
				JobID:  uuid.New(),
				Status: "claimed",
			}
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(run)
			return
		}
		if stringsContains(r.URL.Path, "heartbeat") {
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer ts.Close()

	q := NewTemporalQueue(TemporalConfig{
		Endpoint:    ts.URL,
		Namespace:   "test-namespace",
		TaskQueue:   "test-queue",
		PollTimeout: 2 * time.Second,
	}, nil)

	ctx := context.Background()
	run, err := q.Claim(ctx, "worker-1")
	if err != nil {
		t.Fatalf("expected successful claim, got %v", err)
	}
	if run.ID != testRunID {
		t.Fatalf("expected run ID %s, got %s", testRunID, run.ID)
	}

	ok, err := q.RenewLease(ctx, run.ID, "worker-1")
	if err != nil || !ok {
		t.Fatalf("expected successful lease renewal, got ok=%v err=%v", ok, err)
	}
}

func TestTemporalQueueFallbackToPostgresWhenOffline(t *testing.T) {
	q := NewTemporalQueue(TemporalConfig{
		Endpoint: "http://127.0.0.1:55440", // Non-listening server
	}, nil)

	ctx := context.Background()
	_, err := q.Claim(ctx, "worker-1")
	if err != ErrNothingClaimable {
		t.Fatalf("expected ErrNothingClaimable on unreachable temporal server, got %v", err)
	}
}

func stringsContains(s, substr string) bool {
	return len(s) >= len(substr) && (s == substr || findSubstr(s, substr))
}

func findSubstr(s, substr string) bool {
	for i := 0; i+len(substr) <= len(s); i++ {
		if s[i:i+len(substr)] == substr {
			return true
		}
	}
	return false
}

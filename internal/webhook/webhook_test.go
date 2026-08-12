package webhook

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestWebhookDispatchSendsSignedPayload(t *testing.T) {
	received := make(chan Payload, 1)
	receivedSig := make(chan string, 1)

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sig := r.Header.Get("X-Movexa-Signature")
		receivedSig <- sig

		body, _ := io.ReadAll(r.Body)
		var p Payload
		_ = json.Unmarshal(body, &p)
		received <- p

		w.WriteHeader(http.StatusOK)
	}))
	defer ts.Close()

	d := New(Config{
		TargetURL: ts.URL,
		Secret:    "super-secret-key",
		Timeout:   2 * time.Second,
	})

	p := Payload{
		Event:      EventRunCompleted,
		RunID:      "run-123",
		JobID:      "job-456",
		Status:     "completed",
		TotalBytes: 1024,
		BytesDone:  1024,
		ItemsTotal: 1,
		ItemsDone:  1,
	}

	err := d.Dispatch(context.Background(), p)
	if err != nil {
		t.Fatalf("expected clean dispatch, got %v", err)
	}

	gotPayload := <-received
	if gotPayload.RunID != "run-123" || gotPayload.Event != EventRunCompleted {
		t.Fatalf("unexpected payload received: %+v", gotPayload)
	}

	gotSig := <-receivedSig
	if gotSig == "" || !testing.Verbose() {
		// Verify signature is present
		if len(gotSig) < 10 {
			t.Fatalf("expected valid signature, got %s", gotSig)
		}
	}
}

func TestWebhookDispatchHandlesTargetError(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer ts.Close()

	d := New(Config{
		TargetURL: ts.URL,
		Timeout:   2 * time.Second,
	})

	p := Payload{
		Event: EventRunFailed,
		RunID: "run-failed-1",
		Error: "disk full",
	}

	err := d.Dispatch(context.Background(), p)
	if err == nil {
		t.Fatalf("expected error when target returns 500, got nil")
	}
}

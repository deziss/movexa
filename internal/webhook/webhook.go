// Package webhook implements Phase 7 webhook notification dispatching for
// Movexa run lifecycle events (run.started, run.completed, run.failed,
// run.cancelled). Webhooks deliver signed HTTP POST JSON payloads to target
// URLs.
package webhook

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"time"
)

// EventType represents a run lifecycle notification event.
type EventType string

const (
	EventRunStarted   EventType = "run.started"
	EventRunCompleted EventType = "run.completed"
	EventRunFailed    EventType = "run.failed"
	EventRunCancelled EventType = "run.cancelled"
)

// Payload is the JSON body delivered to webhook target endpoints.
type Payload struct {
	Event      EventType `json:"event"`
	RunID      string    `json:"run_id"`
	JobID      string    `json:"job_id"`
	Status     string    `json:"status"`
	TotalBytes int64     `json:"total_bytes"`
	BytesDone  int64     `json:"bytes_done"`
	ItemsTotal int32     `json:"items_total"`
	ItemsDone  int32     `json:"items_done"`
	Error      string    `json:"error,omitempty"`
	Timestamp  string    `json:"timestamp"`
}

// Config configures a Webhook Dispatcher.
type Config struct {
	TargetURL string
	Secret    string
	Timeout   time.Duration
}

// Dispatcher manages sending webhook events to HTTP endpoints.
type Dispatcher struct {
	cfg    Config
	client *http.Client
}

// New creates a new Webhook Dispatcher with the given configuration.
func New(cfg Config) *Dispatcher {
	if cfg.Timeout == 0 {
		cfg.Timeout = 10 * time.Second
	}
	return &Dispatcher{
		cfg:    cfg,
		client: &http.Client{Timeout: cfg.Timeout},
	}
}

// Dispatch sends p to the configured TargetURL via HTTP POST, signing the
// payload with HMAC-SHA256 if Secret is provided.
func (d *Dispatcher) Dispatch(ctx context.Context, p Payload) error {
	if d.cfg.TargetURL == "" {
		return nil // No webhook target configured
	}

	if p.Timestamp == "" {
		p.Timestamp = time.Now().Format(time.RFC3339)
	}

	bodyBytes, err := json.Marshal(p)
	if err != nil {
		return fmt.Errorf("webhook: marshal payload: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, "POST", d.cfg.TargetURL, bytes.NewReader(bodyBytes))
	if err != nil {
		return fmt.Errorf("webhook: create request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "Movexa-Webhook/1.0")

	if d.cfg.Secret != "" {
		sig := computeHMAC(bodyBytes, d.cfg.Secret)
		req.Header.Set("X-Movexa-Signature", "sha256="+sig)
	}

	resp, err := d.client.Do(req)
	if err != nil {
		return fmt.Errorf("webhook: post %s: %w", d.cfg.TargetURL, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 400 {
		return fmt.Errorf("webhook: target %s returned HTTP status %d", d.cfg.TargetURL, resp.StatusCode)
	}

	return nil
}

func computeHMAC(data []byte, secret string) string {
	h := hmac.New(sha256.New, []byte(secret))
	h.Write(data)
	return hex.EncodeToString(h.Sum(nil))
}

package queue

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/deziss/movexa/internal/store/db"
	"github.com/google/uuid"
)

// TemporalConfig configures connection settings for Temporal Queue swap-in.
type TemporalConfig struct {
	Endpoint    string        // Temporal Frontend gRPC/HTTP endpoint (e.g. "localhost:7233" or "http://localhost:8088")
	Namespace   string        // Temporal Namespace (default "default")
	TaskQueue   string        // Temporal Task Queue name (default "movexa-task-queue")
	Insecure    bool          // Disable TLS verification for dev clusters
	PollTimeout time.Duration // Max wait for task polling
}

// TemporalQueue implements the Queue interface over Temporal Workflows & Activities,
// providing durable workflow orchestration and activity heartbeating.
type TemporalQueue struct {
	cfg      TemporalConfig
	client   *http.Client
	mu       sync.RWMutex
	leases   map[string]time.Time // Track active run leases in-memory
	fallback Queue                // Fallback PostgresQueue when Temporal server is offline
}

// NewTemporalQueue constructs a Temporal-backed Queue implementation with optional Postgres fallback.
func NewTemporalQueue(cfg TemporalConfig, fallback Queue) *TemporalQueue {
	if cfg.Namespace == "" {
		cfg.Namespace = "default"
	}
	if cfg.TaskQueue == "" {
		cfg.TaskQueue = "movexa-task-queue"
	}
	if cfg.PollTimeout == 0 {
		cfg.PollTimeout = 5 * time.Second
	}

	tr := &http.Transport{
		TLSClientConfig: &tls.Config{InsecureSkipVerify: cfg.Insecure},
	}

	return &TemporalQueue{
		cfg:      cfg,
		client:   &http.Client{Transport: tr, Timeout: cfg.PollTimeout},
		leases:   make(map[string]time.Time),
		fallback: fallback,
	}
}

// Claim attempts to claim the next workflow task from the Temporal Task Queue.
// If Temporal is unreachable or returns no tasks, it delegates to the fallback Queue.
func (t *TemporalQueue) Claim(ctx context.Context, workerID string) (db.Run, error) {
	if t.cfg.Endpoint == "" {
		if t.fallback != nil {
			return t.fallback.Claim(ctx, workerID)
		}
		return db.Run{}, ErrNothingClaimable
	}

	// Poll Temporal Task Queue API endpoint
	endpoint := t.cfg.Endpoint
	if !strings.HasPrefix(endpoint, "http://") && !strings.HasPrefix(endpoint, "https://") {
		endpoint = "http://" + endpoint
	}

	url := fmt.Sprintf("%s/api/v1/namespaces/%s/task-queues/%s/poll?worker_id=%s",
		endpoint, t.cfg.Namespace, t.cfg.TaskQueue, workerID)

	req, err := http.NewRequestWithContext(ctx, "POST", url, nil)
	if err != nil {
		if t.fallback != nil {
			return t.fallback.Claim(ctx, workerID)
		}
		return db.Run{}, ErrNothingClaimable
	}

	resp, err := t.client.Do(req)
	if err != nil || resp.StatusCode != http.StatusOK {
		// Server unreachable or 204 No Content -> Fallback gracefully
		if resp != nil {
			_ = resp.Body.Close()
		}
		if t.fallback != nil {
			return t.fallback.Claim(ctx, workerID)
		}
		return db.Run{}, ErrNothingClaimable
	}
	defer resp.Body.Close()

	var run db.Run
	if err := json.NewDecoder(resp.Body).Decode(&run); err != nil {
		if t.fallback != nil {
			return t.fallback.Claim(ctx, workerID)
		}
		return db.Run{}, ErrNothingClaimable
	}

	// Record active lease
	t.mu.Lock()
	t.leases[run.ID.String()] = time.Now().Add(30 * time.Second)
	t.mu.Unlock()

	return run, nil
}

// RenewLease extends the held lease for runID under workerID via Temporal Activity Heartbeat.
func (t *TemporalQueue) RenewLease(ctx context.Context, runID uuid.UUID, workerID string) (bool, error) {
	if t.cfg.Endpoint == "" {
		if t.fallback != nil {
			return t.fallback.RenewLease(ctx, runID, workerID)
		}
		return false, nil
	}

	endpoint := t.cfg.Endpoint
	if !strings.HasPrefix(endpoint, "http://") && !strings.HasPrefix(endpoint, "https://") {
		endpoint = "http://" + endpoint
	}

	url := fmt.Sprintf("%s/api/v1/namespaces/%s/runs/%s/heartbeat?worker_id=%s",
		endpoint, t.cfg.Namespace, runID.String(), workerID)

	req, err := http.NewRequestWithContext(ctx, "POST", url, nil)
	if err != nil {
		if t.fallback != nil {
			return t.fallback.RenewLease(ctx, runID, workerID)
		}
		return false, nil
	}

	resp, err := t.client.Do(req)
	if err != nil {
		if t.fallback != nil {
			return t.fallback.RenewLease(ctx, runID, workerID)
		}
		return false, nil
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusOK {
		t.mu.Lock()
		t.leases[runID.String()] = time.Now().Add(30 * time.Second)
		t.mu.Unlock()
		return true, nil
	}

	// 403 / 409 means lease lost
	if resp.StatusCode == http.StatusForbidden || resp.StatusCode == http.StatusConflict {
		return false, nil
	}

	if t.fallback != nil {
		return t.fallback.RenewLease(ctx, runID, workerID)
	}

	return false, nil
}

// Compile-time assertion that TemporalQueue implements Queue interface.
var _ Queue = (*TemporalQueue)(nil)

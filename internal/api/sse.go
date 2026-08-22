package api

import (
	"encoding/json"
	"fmt"
	"net/http"
	"time"
)

// pollInterval is how often handleRunProgress re-checks run state. Phase 1
// implementation note: internal/bus currently exposes Publish/Close only
// (no Subscribe — see its package doc comment on why a real NATS backend
// isn't wired in yet), so this streams by polling the store rather than
// subscribing to live progress events. Once bus gains a Subscribe surface,
// this is the only function that needs to change — the SSE wire format and
// client-facing contract stay the same either way.
const pollInterval = time.Second

// handleRunProgress streams a run's state as Server-Sent Events until it
// reaches a terminal status, then closes the stream. Each event's data is a
// JSON RunDTO snapshot — a client that only wants byte/item counters reads
// bytes_done/items_done off the same shape GET /runs/{id} returns, so there
// is exactly one run-progress JSON contract in this API, not two.
func (s *Server) handleRunProgress(w http.ResponseWriter, r *http.Request) {
	// Resolved before the stream is opened: once the SSE headers are written
	// there is no honest way to report a 403/404, and an out-of-scope run id
	// must not get an open stream that merely never yields data.
	sc, ok := s.scopeFor(w, r)
	if !ok {
		return
	}
	id, err := parseUUIDParam(r, "id")
	if err != nil {
		writeError(w, http.StatusBadRequest, "%v", err)
		return
	}

	flusher, ok := w.(http.Flusher)
	if !ok {
		writeError(w, http.StatusInternalServerError, "streaming unsupported")
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.WriteHeader(http.StatusOK)
	flusher.Flush()

	ctx := r.Context()
	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()

	for {
		run, err := s.store.GetRun(ctx, sc, id)
		if err != nil {
			fmt.Fprintf(w, "event: error\ndata: %s\n\n", jsonOrFallback(errorResponse{Error: err.Error()}))
			flusher.Flush()
			return
		}

		dto := runDTOFrom(run)
		fmt.Fprintf(w, "data: %s\n\n", jsonOrFallback(dto))
		flusher.Flush()

		if isTerminalRunStatusAPI(dto.Status) {
			return
		}

		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func jsonOrFallback(v any) []byte {
	b, err := json.Marshal(v)
	if err != nil {
		return []byte(`{"error":"encode failure"}`)
	}
	return b
}

// isTerminalRunStatusAPI mirrors internal/cli/status.go's isTerminalRunStatus
// — kept as its own unexported copy rather than an import since that
// function lives in package cli and isn't exported, and the check is a
// one-line switch, not worth restructuring cli's package boundary for.
func isTerminalRunStatusAPI(status string) bool {
	switch status {
	case "done", "failed", "cancelled", "rolledback":
		return true
	default:
		return false
	}
}

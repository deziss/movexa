package api

import (
	"context"
	"errors"
	"net/http"

	"github.com/google/uuid"

	"github.com/deziss/movexa/internal/engine"
	"github.com/deziss/movexa/internal/store/db"
	"github.com/deziss/movexa/pkg/connector"
	"github.com/deziss/movexa/pkg/movexatypes"
)

func (s *Server) handleListRuns(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	var jobID *uuid.UUID
	if raw := q.Get("job_id"); raw != "" {
		id, err := uuid.Parse(raw)
		if err != nil {
			writeError(w, http.StatusBadRequest, "invalid job_id %q: %v", raw, err)
			return
		}
		jobID = &id
	}
	limit, _ := paginationParams(r, 50)
	runs, err := s.store.ListRuns(r.Context(), jobID, q.Get("status"), int32(limit))
	if err != nil {
		writeError(w, http.StatusInternalServerError, "list runs: %v", err)
		return
	}
	dtos := make([]RunDTO, len(runs))
	for i, run := range runs {
		dtos[i] = runDTOFrom(run)
	}
	writeJSON(w, http.StatusOK, dtos)
}

func (s *Server) handleGetRun(w http.ResponseWriter, r *http.Request) {
	id, err := parseUUIDParam(r, "id")
	if err != nil {
		writeError(w, http.StatusBadRequest, "%v", err)
		return
	}
	run, err := s.store.GetRun(r.Context(), id)
	if err != nil {
		writeError(w, http.StatusNotFound, "run %s: %v", id, err)
		return
	}
	writeJSON(w, http.StatusOK, runDTOFrom(run))
}

func (s *Server) handleGetRunPlan(w http.ResponseWriter, r *http.Request) {
	id, err := parseUUIDParam(r, "id")
	if err != nil {
		writeError(w, http.StatusBadRequest, "%v", err)
		return
	}
	items, err := s.store.ListPlanItems(r.Context(), id)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "list plan items: %v", err)
		return
	}
	dtos := make([]PlanItemRowDTO, len(items))
	for i, it := range items {
		dtos[i] = planItemRowDTOFrom(it)
	}
	limit, offset := paginationParams(r, 200)
	page, total := paginate(dtos, limit, offset)
	writeJSON(w, http.StatusOK, PagedResponse[PlanItemRowDTO]{Items: page, Total: total, Limit: limit, Offset: offset})
}

func (s *Server) handleGetRunItems(w http.ResponseWriter, r *http.Request) {
	id, err := parseUUIDParam(r, "id")
	if err != nil {
		writeError(w, http.StatusBadRequest, "%v", err)
		return
	}
	items, err := s.store.ListTransferItems(r.Context(), id)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "list transfer items: %v", err)
		return
	}
	dtos := make([]TransferItemDTO, len(items))
	for i, it := range items {
		dtos[i] = transferItemDTOFrom(it)
	}
	limit, offset := paginationParams(r, 200)
	page, total := paginate(dtos, limit, offset)
	writeJSON(w, http.StatusOK, PagedResponse[TransferItemDTO]{Items: page, Total: total, Limit: limit, Offset: offset})
}

func (s *Server) handleGetRunVerify(w http.ResponseWriter, r *http.Request) {
	id, err := parseUUIDParam(r, "id")
	if err != nil {
		writeError(w, http.StatusBadRequest, "%v", err)
		return
	}
	results, err := s.store.ListVerificationsForRun(r.Context(), id)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "list verifications: %v", err)
		return
	}
	dtos := make([]VerificationDTO, len(results))
	for i, v := range results {
		dtos[i] = verificationDTOFrom(v)
	}
	writeJSON(w, http.StatusOK, dtos)
}

// handleCancelRun claims the run first (same fencing rule as
// internal/cli/cancel.go): a run under a genuinely live lease is being
// worked by someone else right now, and this handler has no way to
// interrupt that in-flight work, so it must not silently stomp on it.
func (s *Server) handleCancelRun(w http.ResponseWriter, r *http.Request) {
	id, err := parseUUIDParam(r, "id")
	if err != nil {
		writeError(w, http.StatusBadRequest, "%v", err)
		return
	}
	if _, err := s.store.ClaimRunByID(r.Context(), id, s.backgroundWorkerID("cancel")); err != nil {
		writeError(w, http.StatusConflict, "run %s is not cancelable right now: %v", id, err)
		return
	}
	if err := s.store.SetRunStatus(r.Context(), id, movexatypes.RunCancelled, ""); err != nil {
		writeError(w, http.StatusInternalServerError, "set run cancelled: %v", err)
		return
	}
	s.audit(r.Context(), "run.cancel", id.String(), nil)
	writeJSON(w, http.StatusOK, AsyncRunResponse{RunID: id, Status: "cancelled"})
}

// handleResumeRun claims the run synchronously (a caller deserves an
// immediate, honest answer if that fails — see engine.ErrNotClaimable's
// doc comment on why a claim failure must never be treated as though the
// run itself failed) and hands the actual reconciliation + transfer to a
// background goroutine via engine.RunClaimed — NOT engine.Resume, which
// would try to claim a second time and fail against the lease this handler
// just set (leases aren't reentrant).
func (s *Server) handleResumeRun(w http.ResponseWriter, r *http.Request) {
	id, err := parseUUIDParam(r, "id")
	if err != nil {
		writeError(w, http.StatusBadRequest, "%v", err)
		return
	}
	_, jobSpec, ok := s.loadRunAndSpecForBackground(w, r, id)
	if !ok {
		return
	}
	ep, err := s.engine.OpenEndpoints(r.Context(), jobSpec)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "open endpoints: %v", err)
		return
	}

	claimed, err := s.store.ClaimRunByID(r.Context(), id, s.backgroundWorkerID("resume"))
	if err != nil {
		ep.Close()
		writeError(w, http.StatusConflict, "run %s is not resumable right now: %v", id, err)
		return
	}

	s.audit(r.Context(), "run.resume", id.String(), nil)
	s.goBackground("resume", func(ctx context.Context) {
		defer ep.Close()
		resumeErr := s.engine.RunClaimed(ctx, claimed, ep.Src, ep.Dst, engine.TransferOptions{})

		var verifyErr error
		if resumeErr == nil && jobSpec.Verify.Mode != movexatypes.VerifyNone {
			level := verifyLevelFor(jobSpec.Verify.Mode)
			algo := connector.HashAlgo(jobSpec.Verify.Hash)
			if algo == "" {
				algo = connector.HashBLAKE3
			}
			if _, err := s.engine.VerifyRun(ctx, id, ep.Src, ep.Dst, level, algo); err != nil {
				verifyErr = err
			}
		}
		s.finishRun(ctx, id, resumeErr, verifyErr)
	})
	writeJSON(w, http.StatusAccepted, AsyncRunResponse{RunID: id, Status: "resuming"})
}

// handleRepairRun launches engine.Repair in the background — Repair claims
// the run itself (see its doc comment: same reasoning as Resume), so unlike
// handleResumeRun there's no separate synchronous claim step here; a claim
// failure surfaces as engine.ErrNotClaimable from inside the goroutine and
// is deliberately NOT reported as a run failure (see the same reasoning
// internal/cli/verify.go's --repair path follows).
func (s *Server) handleRepairRun(w http.ResponseWriter, r *http.Request) {
	id, err := parseUUIDParam(r, "id")
	if err != nil {
		writeError(w, http.StatusBadRequest, "%v", err)
		return
	}
	var req RepairRequest
	if err := decodeJSONBody(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "decode body: %v", err)
		return
	}
	level := movexatypes.VerifyLevel(req.Level)
	if level == "" {
		level = movexatypes.LevelL1
	}
	algo := connector.HashAlgo(req.Algo)
	if algo == "" {
		algo = connector.HashBLAKE3
	}

	_, jobSpec, ok := s.loadRunAndSpecForBackground(w, r, id)
	if !ok {
		return
	}
	ep, err := s.engine.OpenEndpoints(r.Context(), jobSpec)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "open endpoints: %v", err)
		return
	}

	s.audit(r.Context(), "run.repair", id.String(), map[string]any{"level": string(level), "algo": string(algo)})
	s.goBackground("repair", func(ctx context.Context) {
		defer ep.Close()
		workerID := s.backgroundWorkerID("repair")
		if _, err := s.engine.Repair(ctx, id, workerID, ep.Src, ep.Dst, level, algo, engine.TransferOptions{}); err != nil {
			if !errors.Is(err, engine.ErrNotClaimable) {
				s.finishRun(ctx, id, err, nil)
			}
		}
	})
	writeJSON(w, http.StatusAccepted, AsyncRunResponse{RunID: id, Status: "repairing"})
}

// loadRunAndSpecForBackground fetches the run and its job's decoded spec —
// shared prep for the handlers that need both before opening Sessions. On
// failure it writes the HTTP error itself and returns ok=false; callers
// should return immediately without writing anything further.
func (s *Server) loadRunAndSpecForBackground(w http.ResponseWriter, r *http.Request, runID uuid.UUID) (db.Run, movexatypes.JobSpec, bool) {
	run, err := s.store.GetRun(r.Context(), runID)
	if err != nil {
		writeError(w, http.StatusNotFound, "run %s: %v", runID, err)
		return db.Run{}, movexatypes.JobSpec{}, false
	}
	job, err := s.store.GetJob(r.Context(), run.JobID)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "get job: %v", err)
		return db.Run{}, movexatypes.JobSpec{}, false
	}
	jobSpec, err := jobSpecFromJob(job)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "%v", err)
		return db.Run{}, movexatypes.JobSpec{}, false
	}
	return run, jobSpec, true
}

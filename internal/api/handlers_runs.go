package api

import (
	"context"
	"errors"
	"net/http"

	"github.com/google/uuid"

	"github.com/deziss/movexa/internal/engine"
	"github.com/deziss/movexa/internal/store"
	"github.com/deziss/movexa/internal/store/db"
	"github.com/deziss/movexa/pkg/connector"
	"github.com/deziss/movexa/pkg/movexatypes"
)

// runs, plan_items, transfer_items and verifications carry no tenant_id
// column: every store call below scopes them by joining through
// jobs.tenant_id (see internal/store/queries/runs.sql). A caller naming
// another tenant's run id therefore gets the same empty result / 404 a
// nonexistent run id gets — including on the list routes, which return an
// empty page rather than that run's items.

func (s *Server) handleListRuns(w http.ResponseWriter, r *http.Request) {
	sc, ok := s.scopeFor(w, r)
	if !ok {
		return
	}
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
	// job_id is caller-supplied; the scope is what stops it enumerating
	// another tenant's runs (the query's tenant guard makes it match nothing).
	runs, err := s.store.ListRuns(r.Context(), sc, jobID, q.Get("status"), int32(limit))
	if err != nil {
		writeStoreError(w, http.StatusInternalServerError, err, "list runs: %v", err)
		return
	}
	dtos := make([]RunDTO, len(runs))
	for i, run := range runs {
		dtos[i] = runDTOFrom(run)
	}
	writeJSON(w, http.StatusOK, dtos)
}

func (s *Server) handleGetRun(w http.ResponseWriter, r *http.Request) {
	sc, ok := s.scopeFor(w, r)
	if !ok {
		return
	}
	id, err := parseUUIDParam(r, "id")
	if err != nil {
		writeError(w, http.StatusBadRequest, "%v", err)
		return
	}
	run, err := s.store.GetRun(r.Context(), sc, id)
	if err != nil {
		writeError(w, http.StatusNotFound, "run %s: %v", id, err)
		return
	}
	writeJSON(w, http.StatusOK, runDTOFrom(run))
}

func (s *Server) handleGetRunPlan(w http.ResponseWriter, r *http.Request) {
	sc, ok := s.scopeFor(w, r)
	if !ok {
		return
	}
	id, err := parseUUIDParam(r, "id")
	if err != nil {
		writeError(w, http.StatusBadRequest, "%v", err)
		return
	}
	items, err := s.store.ListPlanItems(r.Context(), sc, id)
	if err != nil {
		writeStoreError(w, http.StatusInternalServerError, err, "list plan items: %v", err)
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
	sc, ok := s.scopeFor(w, r)
	if !ok {
		return
	}
	id, err := parseUUIDParam(r, "id")
	if err != nil {
		writeError(w, http.StatusBadRequest, "%v", err)
		return
	}
	items, err := s.store.ListTransferItems(r.Context(), sc, id)
	if err != nil {
		writeStoreError(w, http.StatusInternalServerError, err, "list transfer items: %v", err)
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
	sc, ok := s.scopeFor(w, r)
	if !ok {
		return
	}
	id, err := parseUUIDParam(r, "id")
	if err != nil {
		writeError(w, http.StatusBadRequest, "%v", err)
		return
	}
	results, err := s.store.ListVerificationsForRun(r.Context(), sc, id)
	if err != nil {
		writeStoreError(w, http.StatusInternalServerError, err, "list verifications: %v", err)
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
//
// The claim is also what enforces tenant isolation here — ClaimRunByID's
// tenant guard means another tenant's run id fails to claim, and the 409 that
// produces is deliberately the SAME answer a live-lease conflict produces. A
// caller cannot tell "somebody is working on it" from "it is not yours".
func (s *Server) handleCancelRun(w http.ResponseWriter, r *http.Request) {
	sc, ok := s.scopeFor(w, r)
	if !ok {
		return
	}
	id, err := parseUUIDParam(r, "id")
	if err != nil {
		writeError(w, http.StatusBadRequest, "%v", err)
		return
	}
	if _, err := s.store.ClaimRunByID(r.Context(), sc, id, s.backgroundWorkerID("cancel")); err != nil {
		writeError(w, http.StatusConflict, "run %s is not cancelable right now: %v", id, err)
		return
	}
	if err := s.store.SetRunStatus(r.Context(), sc, id, movexatypes.RunCancelled, ""); err != nil {
		writeStoreError(w, http.StatusInternalServerError, err, "set run cancelled: %v", err)
		return
	}
	s.audit(r.Context(), sc, "run.cancel", id.String(), nil)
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
	sc, ok := s.scopeFor(w, r)
	if !ok {
		return
	}
	id, err := parseUUIDParam(r, "id")
	if err != nil {
		writeError(w, http.StatusBadRequest, "%v", err)
		return
	}
	_, jobSpec, ok := s.loadRunAndSpecForBackground(w, r, sc, id)
	if !ok {
		return
	}
	eng := s.engineFor(sc)
	ep, err := eng.OpenEndpoints(r.Context(), jobSpec)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "open endpoints: %v", err)
		return
	}

	claimed, err := s.store.ClaimRunByID(r.Context(), sc, id, s.backgroundWorkerID("resume"))
	if err != nil {
		ep.Close()
		writeError(w, http.StatusConflict, "run %s is not resumable right now: %v", id, err)
		return
	}

	s.audit(r.Context(), sc, "run.resume", id.String(), nil)
	s.goBackground("resume", func(ctx context.Context) {
		defer ep.Close()
		resumeErr := eng.RunClaimed(ctx, claimed, ep.Src, ep.Dst, engine.TransferOptions{})

		var verifyErr error
		if resumeErr == nil && jobSpec.Verify.Mode != movexatypes.VerifyNone {
			level := verifyLevelFor(jobSpec.Verify.Mode)
			algo := connector.HashAlgo(jobSpec.Verify.Hash)
			if algo == "" {
				algo = connector.HashBLAKE3
			}
			if _, err := eng.VerifyRun(ctx, id, ep.Src, ep.Dst, level, algo); err != nil {
				verifyErr = err
			}
		}
		s.finishRun(ctx, sc, id, resumeErr, verifyErr)
	})
	writeJSON(w, http.StatusAccepted, AsyncRunResponse{RunID: id, Status: "resuming"})
}

// handleRepairRun launches engine.Repair in the background — Repair claims
// the run itself (see its doc comment: same reasoning as Resume), so unlike
// handleResumeRun there's no separate synchronous claim step here; a claim
// failure surfaces as engine.ErrNotClaimable from inside the goroutine and
// is deliberately NOT reported as a run failure (see the same reasoning
// internal/cli/verify.go's --repair path follows).
//
// Tenant isolation does not rely on that in-goroutine claim, though:
// loadRunAndSpecForBackground below has already resolved the run and its job
// under sc, so a foreign run id has produced a 404 before any work starts —
// and Repair's own ClaimRunByID runs in sc too.
func (s *Server) handleRepairRun(w http.ResponseWriter, r *http.Request) {
	sc, ok := s.scopeFor(w, r)
	if !ok {
		return
	}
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

	_, jobSpec, ok := s.loadRunAndSpecForBackground(w, r, sc, id)
	if !ok {
		return
	}
	eng := s.engineFor(sc)
	ep, err := eng.OpenEndpoints(r.Context(), jobSpec)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "open endpoints: %v", err)
		return
	}

	s.audit(r.Context(), sc, "run.repair", id.String(), map[string]any{"level": string(level), "algo": string(algo)})
	s.goBackground("repair", func(ctx context.Context) {
		defer ep.Close()
		workerID := s.backgroundWorkerID("repair")
		if _, err := eng.Repair(ctx, id, workerID, ep.Src, ep.Dst, level, algo, engine.TransferOptions{}); err != nil {
			if !errors.Is(err, engine.ErrNotClaimable) {
				s.finishRun(ctx, sc, id, err, nil)
			}
		}
	})
	writeJSON(w, http.StatusAccepted, AsyncRunResponse{RunID: id, Status: "repairing"})
}

// loadRunAndSpecForBackground fetches the run and its job's decoded spec —
// shared prep for the handlers that need both before opening Sessions. On
// failure it writes the HTTP error itself and returns ok=false; callers
// should return immediately without writing anything further.
//
// Both lookups run in sc. The second one is not redundant: GetRun already
// proved the run is in scope, and GetJob(run.JobID) in the same scope proves
// the join has not been circumvented — cheap, and it means a future change
// that loosens one of the two cannot silently loosen this handler.
func (s *Server) loadRunAndSpecForBackground(w http.ResponseWriter, r *http.Request, sc store.Scope, runID uuid.UUID) (db.Run, movexatypes.JobSpec, bool) {
	run, err := s.store.GetRun(r.Context(), sc, runID)
	if err != nil {
		writeError(w, http.StatusNotFound, "run %s: %v", runID, err)
		return db.Run{}, movexatypes.JobSpec{}, false
	}
	job, err := s.store.GetJob(r.Context(), sc, run.JobID)
	if err != nil {
		if isNotFound(err) {
			writeError(w, http.StatusNotFound, "run %s: %v", runID, err)
			return db.Run{}, movexatypes.JobSpec{}, false
		}
		writeStoreError(w, http.StatusInternalServerError, err, "get job: %v", err)
		return db.Run{}, movexatypes.JobSpec{}, false
	}
	jobSpec, err := jobSpecFromJob(job)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "%v", err)
		return db.Run{}, movexatypes.JobSpec{}, false
	}
	return run, jobSpec, true
}

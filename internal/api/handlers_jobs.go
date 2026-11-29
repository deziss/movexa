package api

import (
	"io"
	"net/http"
	"strings"

	"github.com/deziss/movexa/internal/spec"
	"github.com/deziss/movexa/internal/store"
	"github.com/deziss/movexa/internal/store/db"
	"github.com/deziss/movexa/pkg/movexatypes"
)

// Every handler in this file resolves its tenant Scope FIRST (scopeFor /
// writeScopeFor, see tenants.go) and passes it into every store call. A
// caller can name any job id it likes; a job in another tenant comes back as
// pgx.ErrNoRows, which these handlers turn into the same 404 a nonexistent id
// gets — never a 403, never a 500, and never a different message. See
// internal/store's package doc comment on why that indistinguishability is
// itself part of the isolation guarantee.

// handleCreateJob accepts a raw YAML or JSON JobSpec body — internal/spec.
// Decode already handles both (it's the same decoder `movexa run`/`plan`
// use for a spec file), applying the same defaults/validation the CLI gets.
func (s *Server) handleCreateJob(w http.ResponseWriter, r *http.Request) {
	// writeScopeFor, not scopeFor: jobs.tenant_id is NOT NULL, so this needs a
	// concrete tenant. A super-admin that did not name one lands in the
	// server's default tenant.
	sc, ok := s.writeScopeFor(w, r)
	if !ok {
		return
	}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		writeError(w, http.StatusBadRequest, "read body: %v", err)
		return
	}
	contentType := r.Header.Get("Content-Type")
	var jobSpec movexatypes.JobSpec
	if strings.Contains(contentType, "hcl") {
		jobSpec, err = spec.DecodeHCL(body)
	} else {
		jobSpec, err = spec.Decode(body)
	}

	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid job spec: %v", err)
		return
	}

	principal := PrincipalFromContext(r.Context())
	job, err := s.store.CreateJob(r.Context(), sc, jobSpec.Name, jobSpec, jobSpec.Schedule, principal.Sub)
	if err != nil {
		writeStoreError(w, http.StatusInternalServerError, err, "create job: %v", err)
		return
	}
	s.audit(r.Context(), sc, "job.create", job.ID.String(), map[string]any{"name": job.Name})
	writeJSON(w, http.StatusCreated, CreateJobResponse{ID: job.ID})
}

func (s *Server) handleListJobs(w http.ResponseWriter, r *http.Request) {
	sc, ok := s.scopeFor(w, r)
	if !ok {
		return
	}
	jobs, err := s.store.ListJobs(r.Context(), sc)
	if err != nil {
		writeStoreError(w, http.StatusInternalServerError, err, "list jobs: %v", err)
		return
	}
	dtos := make([]JobDTO, 0, len(jobs))
	for _, j := range jobs {
		dto, err := jobDTOFrom(j)
		if err != nil {
			continue
		}
		dtos = append(dtos, dto)
	}
	writeJSON(w, http.StatusOK, dtos)
}

func (s *Server) handleGetJob(w http.ResponseWriter, r *http.Request) {
	sc, ok := s.scopeFor(w, r)
	if !ok {
		return
	}
	id, err := parseUUIDParam(r, "id")
	if err != nil {
		writeError(w, http.StatusBadRequest, "%v", err)
		return
	}
	job, err := s.store.GetJob(r.Context(), sc, id)
	if err != nil {
		// Same 404 whether the job does not exist or belongs to another
		// tenant: the store returns pgx.ErrNoRows for both.
		writeError(w, http.StatusNotFound, "job %s: %v", id, err)
		return
	}
	dto, err := jobDTOFrom(job)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "decode job %s: %v", id, err)
		return
	}
	writeJSON(w, http.StatusOK, dto)
}

func (s *Server) handleDeleteJob(w http.ResponseWriter, r *http.Request) {
	sc, ok := s.scopeFor(w, r)
	if !ok {
		return
	}
	id, err := parseUUIDParam(r, "id")
	if err != nil {
		writeError(w, http.StatusBadRequest, "%v", err)
		return
	}
	deleted, err := s.store.DeleteJob(r.Context(), sc, id)
	if err != nil {
		writeStoreError(w, http.StatusInternalServerError, err, "delete job: %v", err)
		return
	}
	if !deleted {
		writeError(w, http.StatusNotFound, "no job %s", id)
		return
	}
	s.audit(r.Context(), sc, "job.delete", id.String(), nil)
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleUpdateJob(w http.ResponseWriter, r *http.Request) {
	sc, ok := s.scopeFor(w, r)
	if !ok {
		return
	}
	id, err := parseUUIDParam(r, "id")
	if err != nil {
		writeError(w, http.StatusBadRequest, "%v", err)
		return
	}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		writeError(w, http.StatusBadRequest, "read body: %v", err)
		return
	}
	contentType := r.Header.Get("Content-Type")
	var jobSpec movexatypes.JobSpec
	if strings.Contains(contentType, "hcl") {
		jobSpec, err = spec.DecodeHCL(body)
	} else {
		jobSpec, err = spec.Decode(body)
	}
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid job spec: %v", err)
		return
	}

	job, err := s.store.UpdateJob(r.Context(), sc, id, jobSpec.Name, jobSpec, jobSpec.Schedule)
	if err != nil {
		// UpdateJob is `RETURNING *` on a tenant-guarded WHERE, so another
		// tenant's job id matches zero rows and arrives here as
		// pgx.ErrNoRows — a 404, not a 500 and not a 403.
		if isNotFound(err) {
			writeError(w, http.StatusNotFound, "no job %s", id)
			return
		}
		writeStoreError(w, http.StatusInternalServerError, err, "update job: %v", err)
		return
	}
	s.audit(r.Context(), sc, "job.update", id.String(), map[string]any{"name": job.Name})
	dto, err := jobDTOFrom(job)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "decode job: %v", err)
		return
	}
	writeJSON(w, http.StatusOK, dto)
}

// handlePlanJob runs Discover+Plan synchronously (it's a dry-run — no bytes
// move, so unlike a real transfer there's no reason to make the caller poll
// for it) and returns the materialized plan. A fresh run+job-linked Endpoints
// pair is opened and closed within this one request; the run stays in
// 'planned' status afterward for a follow-up POST .../runs to pick up.
func (s *Server) handlePlanJob(w http.ResponseWriter, r *http.Request) {
	sc, ok := s.scopeFor(w, r)
	if !ok {
		return
	}
	jobID, err := parseUUIDParam(r, "id")
	if err != nil {
		writeError(w, http.StatusBadRequest, "%v", err)
		return
	}
	job, err := s.store.GetJob(r.Context(), sc, jobID)
	if err != nil {
		writeError(w, http.StatusNotFound, "job %s: %v", jobID, err)
		return
	}
	jobSpec, err := jobSpecFromJob(job)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "%v", err)
		return
	}

	run, err := s.store.CreateRun(r.Context(), sc, jobID)
	if err != nil {
		writeStoreError(w, http.StatusInternalServerError, err, "create run: %v", err)
		return
	}
	result, err := s.engineFor(sc).Plan(r.Context(), run.ID, jobSpec)
	if err != nil {
		writeError(w, http.StatusUnprocessableEntity, "plan: %v", err)
		return
	}
	defer result.Src.Close()
	defer result.Dst.Close()

	s.audit(r.Context(), sc, "job.plan", jobID.String(), map[string]any{"run_id": result.Plan.RunID})
	writeJSON(w, http.StatusOK, PlanResponse{
		RunID:      result.Plan.RunID,
		Transport:  result.Plan.Transport,
		Reason:     result.Plan.Reason,
		Counts:     planCountsViewFrom(result.Plan.Counts),
		TotalBytes: result.Plan.TotalBytes,
		Items:      planItemViewsFrom(result.Plan.Items),

		Encrypted: result.Plan.Encrypted,
		Cipher:    result.Plan.Cipher,
		WireBytes: result.Plan.WireBytes,
	})
}

// handleCreateRun plans (if not already done via a prior POST .../plan for
// this exact job — Phase 1 always plans fresh here for simplicity, matching
// `movexa run`'s own always-plan-then-transfer sequence) and launches the
// transfer in the background, returning the run id immediately. Detach in
// the request body is accepted for naming parity with `movexa run --detach`
// but has no effect: an HTTP handler can never block on a full transfer
// either way — see CreateRunRequest's doc comment.
func (s *Server) handleCreateRun(w http.ResponseWriter, r *http.Request) {
	sc, ok := s.scopeFor(w, r)
	if !ok {
		return
	}
	jobID, err := parseUUIDParam(r, "id")
	if err != nil {
		writeError(w, http.StatusBadRequest, "%v", err)
		return
	}
	var req CreateRunRequest
	if err := decodeJSONBody(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "decode body: %v", err)
		return
	}

	job, err := s.store.GetJob(r.Context(), sc, jobID)
	if err != nil {
		writeError(w, http.StatusNotFound, "job %s: %v", jobID, err)
		return
	}
	jobSpec, err := jobSpecFromJob(job)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "%v", err)
		return
	}

	run, err := s.store.CreateRun(r.Context(), sc, jobID)
	if err != nil {
		writeStoreError(w, http.StatusInternalServerError, err, "create run: %v", err)
		return
	}
	result, err := s.engineFor(sc).Plan(r.Context(), run.ID, jobSpec)
	if err != nil {
		writeError(w, http.StatusUnprocessableEntity, "plan: %v", err)
		return
	}

	if _, err := s.store.ClaimRunByID(r.Context(), sc, run.ID, s.backgroundWorkerID("run")); err != nil {
		result.Src.Close()
		result.Dst.Close()
		writeError(w, http.StatusConflict, "claim run: %v", err)
		return
	}

	s.audit(r.Context(), sc, "job.run", jobID.String(), map[string]any{"run_id": run.ID, "parallelism": req.Parallelism})
	s.runInBackground(sc, run.ID, jobSpec, result, req.Parallelism)

	writeJSON(w, http.StatusAccepted, CreateRunResponse{RunID: run.ID})
}

// jobSpecFromJob decodes a stored db.Job's spec back into a movexatypes.JobSpec.
func jobSpecFromJob(job db.Job) (movexatypes.JobSpec, error) {
	return store.DecodeJobSpec(job)
}

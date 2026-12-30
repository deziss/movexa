package api

import (
	"context"
	"net/http"
	"time"
)

// routes builds the full mux — see server.go's package doc comment on why
// this is a plain net/http.ServeMux (Go 1.22+ method+wildcard patterns)
// rather than chi: chi was specced but never actually present in go.mod
// when this package was built, and ServeMux covers every route here without
// a new dependency. /healthz, /readyz, /metrics are the only routes NOT
// wrapped in Auth (see middleware.go's doc comment), alongside
// POST /api/v1/auth/login — everything else, reads included, requires a
// bearer token: this is a private orchestration API, not a public one.
//
// The unauthenticated set is eight routes as of Phase 7: /healthz, /readyz,
// /metrics, GET /api/v1/openapi.yaml, POST /api/v1/auth/login, and the three
// /api/v1/auth/saml/* routes (see the comment on them below for why each one
// has to be).
func (s *Server) routes() http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("GET /healthz", s.handleHealthz)
	mux.HandleFunc("GET /readyz", s.handleReadyz)
	mux.HandleFunc("GET /metrics", s.handleMetrics)
	// The API's own contract, served by the server that implements it, so a
	// client can codegen against a live deployment instead of a copy that has
	// since drifted. Unauthenticated on the same reasoning as /metrics.
	mux.HandleFunc("GET /api/v1/openapi.yaml", s.handleOpenAPISpec)

	// Global robustness middlewares
	withRobustness := func(h http.Handler) http.Handler {
		return Recoverer(RequestID(Logger(RateLimit(h))))
	}

	protected := func(h http.HandlerFunc) http.Handler { return withRobustness(s.Auth(h)) }
	mutating := func(h http.HandlerFunc) http.Handler {
		return withRobustness(s.Auth(RequireRole(RoleOperator)(h).ServeHTTP))
	}

	// POST /api/v1/auth/login is the fourth and last unauthenticated route,
	// and necessarily so: it is where directory credentials are first
	// presented, before any bearer token exists. It does not bypass the
	// Principal/RequireRole seam — it feeds it, by minting one of the HMAC
	// JWTs Auth already verifies (see handlers_auth.go's handleLogin). It
	// carries its own tighter per-IP limit on top of the global one because
	// it is the only unauthenticated route that does real work (an LDAP bind
	// plus an audit-log write) per request.
	mux.Handle(loginPath, withRobustness(s.RateLimitLogin(http.HandlerFunc(s.handleLogin))))

	// The SAML routes, and the last unauthenticated ones. All three are
	// unauthenticated by the nature of the protocol rather than by omission:
	//
	//   - metadata is public by design — it is what an operator hands their
	//     IdP, and it contains only this SP's entity ID, ACS URL and public
	//     certificate.
	//   - login is the SP-initiated entry point, reached before any credential
	//     exists. It mints an AuthnRequest ID, which is the state the ACS's
	//     replay protection is built on.
	//   - acs is where identity is first established, so there is nothing to
	//     authenticate with yet. What stands in for it is internal/auth's
	//     XML-DSig verification against the operator's configured IdP
	//     certificate; see handlers_saml.go's handleSAMLACS.
	//
	// Like the login route they carry their own tighter per-IP limit on top of
	// the global one, out of a separate bucket so a SAML flood cannot lock
	// LDAP logins out (see RateLimitSAML), and all three audit their outcomes.
	mux.Handle(samlMetadataPath, withRobustness(s.RateLimitSAML(http.HandlerFunc(s.handleSAMLMetadata))))
	mux.Handle(samlLoginPath, withRobustness(s.RateLimitSAML(http.HandlerFunc(s.handleSAMLLogin))))
	mux.Handle(samlACSPath, withRobustness(s.RateLimitSAML(http.HandlerFunc(s.handleSAMLACS))))

	mux.Handle("POST /api/v1/jobs", mutating(s.handleCreateJob))
	mux.Handle("GET /api/v1/jobs", protected(s.handleListJobs))
	mux.Handle("GET /api/v1/jobs/{id}", protected(s.handleGetJob))
	mux.Handle("PUT /api/v1/jobs/{id}", mutating(s.handleUpdateJob))
	mux.Handle("DELETE /api/v1/jobs/{id}", mutating(s.handleDeleteJob))
	mux.Handle("POST /api/v1/jobs/{id}/plan", mutating(s.handlePlanJob))
	mux.Handle("POST /api/v1/jobs/{id}/runs", mutating(s.handleCreateRun))

	mux.Handle("GET /api/v1/runs", protected(s.handleListRuns))
	mux.Handle("GET /api/v1/runs/{id}", protected(s.handleGetRun))
	mux.Handle("GET /api/v1/runs/{id}/plan", protected(s.handleGetRunPlan))
	mux.Handle("GET /api/v1/runs/{id}/items", protected(s.handleGetRunItems))
	mux.Handle("GET /api/v1/runs/{id}/verify", protected(s.handleGetRunVerify))
	mux.Handle("POST /api/v1/runs/{id}/cancel", mutating(s.handleCancelRun))
	mux.Handle("POST /api/v1/runs/{id}/resume", mutating(s.handleResumeRun))
	mux.Handle("POST /api/v1/runs/{id}/repair", mutating(s.handleRepairRun))
	mux.Handle("GET /api/v1/runs/{id}/progress", protected(s.handleRunProgress))

	mux.Handle("GET /api/v1/connectors", protected(s.handleListConnectors))
	mux.Handle("GET /api/v1/connectors/{scheme}", protected(s.handleGetConnector))
	mux.Handle("GET /api/v1/transports", protected(s.handleListTransports))

	// connector-configs: named, reusable connector configurations
	// (connector_config table) — a distinct resource from /connectors
	// above (which lists in-process registered SCHEMES, not persisted
	// named configs). See internal/cli/connector_config.go's doc comment
	// for why these two are kept namespace-separate rather than nested.
	mux.Handle("POST /api/v1/connector-configs", mutating(s.handleCreateConnectorConfig))
	mux.Handle("GET /api/v1/connector-configs", protected(s.handleListConnectorConfigs))
	mux.Handle("GET /api/v1/connector-configs/{name}", protected(s.handleGetConnectorConfig))
	mux.Handle("DELETE /api/v1/connector-configs/{name}", mutating(s.handleDeleteConnectorConfig))

	// MCP (see mcp.go). Mounted only when MOVEXA_API_TOKEN is set, so there is
	// never an MCP endpoint without a key to present to it. Auth and the
	// role checks are the REST ones; mcpBearerOnly refuses query-string keys.
	if s.apiToken != "" {
		s.mcpHTTP = s.newMCPHandler()
		mux.Handle("POST /mcp", mcpBearerOnly(protected(s.mcpEntry)))
	}

	mux.Handle("GET /api/v1/endpoints/ls", protected(s.handleEndpointsLs))
	mux.Handle("GET /api/v1/audit-logs", protected(s.handleListAuditLogs))

	return mux
}

func (s *Server) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

// handleReadyz additionally checks the database is actually reachable —
// distinct from healthz (process is up) per the conventional liveness/
// readiness split.
func (s *Server) handleReadyz(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	if err := s.store.Pool().Ping(ctx); err != nil {
		writeError(w, http.StatusServiceUnavailable, "database unreachable: %v", err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

// handleMetrics serves internal/observ's Prometheus exposition-format
// snapshot — see Server.metrics's doc comment for why this is the same
// instance an embedded worker (internal/cli/serve.go) records into.
func (s *Server) handleMetrics(w http.ResponseWriter, r *http.Request) {
	s.metrics.Handler().ServeHTTP(w, r)
}

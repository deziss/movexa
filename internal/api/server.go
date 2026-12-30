// Package api is Movexa's REST + SSE surface — the second of the two views
// over internal/engine + internal/store that docs/ARCHITECTURE.md's
// "Surfaces" section describes (internal/cli, cobra, is the first). It holds
// no migration-domain state of its own: every handler reads/writes through
// Store and Engine exactly like internal/cli's commands do, just over HTTP
// instead of a terminal — see AGENTS.md's ownership rules.
//
// # A note on a missing dependency
//
// This package was specced against github.com/go-chi/chi/v5, described as
// "already in go.mod". As of writing it is NOT: `grep chi go.mod` finds
// nothing, `grep chi go.sum` finds nothing, and no go-chi directory exists
// anywhere under `go env GOMODCACHE`. Per this package's own build
// instructions ("do NOT run go get/go mod tidy ... if you need something
// not already present, stop and report instead of touching go.mod/go.sum —
// other agents are concurrently working in this repo"), routing here uses
// only the standard library's net/http.ServeMux with Go 1.22+ method+
// wildcard patterns (e.g. "POST /api/v1/jobs/{id}/plan", read back via
// r.PathValue("id")) — this covers every route this package needs with zero
// new dependencies. See router.go. If chi is added to go.mod later,
// router.go is the only file that would need to change; everything else in
// this package only depends on net/http's Handler/HandlerFunc/Request/
// ResponseWriter, not on ServeMux specifically.
package api

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"runtime/debug"
	"strconv"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/deziss/movexa/internal/auth"
	"github.com/deziss/movexa/internal/engine"
	"github.com/deziss/movexa/internal/observ"
	"github.com/deziss/movexa/internal/store"
	"github.com/deziss/movexa/pkg/connector"
	"github.com/deziss/movexa/pkg/movexatypes"
)

// Server is Movexa's REST API: a thin HTTP surface over an already-open
// Store (and the Engine it constructs from that Store). Construct with New;
// serve with ListenAndServe, or pull Handler() out to embed under another
// mux or drive directly from httptest in tests.
type Server struct {
	store  *store.Store
	router http.Handler

	// There is deliberately NO *engine.Engine field here. See engineFor in
	// tenants.go: a long-lived cross-tenant Engine on the Server would be one
	// forgotten .WithScope() away from tenant-blind work on a caller-supplied
	// run id, so handlers are made to build a scoped one instead.

	// defaultTenantName / defaultTenantID are MOVEXA_DEFAULT_TENANT_NAME
	// resolved once at construction; nil ID means it did not resolve, and
	// every path needing a default tenant then refuses rather than guessing.
	// See resolveDefaultTenant.
	defaultTenantName string
	defaultTenantID   *uuid.UUID

	// jwtAllowDefaultTenant mirrors MOVEXA_JWT_ALLOW_DEFAULT_TENANT — off
	// unless explicitly enabled. See its doc comment in tenants.go for why a
	// production deployment must not be able to acquire this by omission.
	jwtAllowDefaultTenant bool

	// apiToken is read once from MOVEXA_API_TOKEN at construction time — see
	// middleware.go's Auth and .env.example, which reserves this exact env
	// var name for this purpose.
	apiToken string

	// jwtSecret verifies the HMAC JWTs Movexa mints itself — the dev stack's
	// hand-rolled tokens (docker-compose sets MOVEXA_JWT_SECRET) and the ones
	// handleLogin issues after an LDAP bind. Never shared with an external
	// IdP: no IdP will accept a symmetric secret, which is precisely why the
	// oidc field below exists.
	jwtSecret string

	// oidc verifies asymmetrically-signed (RS256/ES256) ID tokens from a real
	// identity provider against its published JWKS. nil when OIDC is not
	// configured, or configured unusably — see configureIdentityProviders in
	// handlers_auth.go, which fails closed rather than degrading.
	oidc *auth.OIDCVerifier

	// ldap authenticates username/password pairs for POST /api/v1/auth/login
	// and resolves directory groups into roles. nil when not configured.
	// Only handleLogin uses it: no other route ever sees a password, because
	// login exchanges the password for one of the jwtSecret-signed tokens the
	// Auth path already accepts.
	ldap *auth.LDAPAuthenticator

	// saml is the SAML 2.0 Service Provider behind the three
	// /api/v1/auth/saml/* routes: it renders this deployment's SP metadata,
	// issues AuthnRequests, and verifies the assertions an IdP POSTs back.
	// nil when not configured, or configured unusably — see
	// configureIdentityProviders in handlers_auth.go, which fails closed.
	//
	// Distinct from the oidc field rather than folded into it because the two
	// are different protocols with different trust anchors: OIDC verifies a
	// JWS against a JWKS fetched from the issuer, SAML verifies XML-DSig
	// against a certificate the operator supplied out of band. Sharing a
	// field would mean a runtime type switch on every request for no gain.
	saml *auth.SAMLProvider

	// ldapTokenTTL is how long a token minted by handleLogin stays valid.
	// Shared with the SAML ACS, which mints the same kind of token.
	ldapTokenTTL time.Duration

	// loginLimiter is the per-IP rate limit for POST /api/v1/auth/login,
	// owned per Server rather than package-global so two Servers in one
	// process do not share a login budget. See RateLimitLogin.
	loginLimiter *limiterSet

	// samlLimiter is the per-IP rate limit for the /api/v1/auth/saml/* routes.
	// A separate budget from loginLimiter on purpose: the two are different
	// unauthenticated entry points, and a flood against one must not lock
	// legitimate users out of the other. See RateLimitSAML.
	samlLimiter *limiterSet

	// bgCtx/bgCancel bound every background transfer/resume/repair
	// goroutine's lifetime. Deliberately NOT the triggering HTTP request's
	// own context: r.Context() is canceled the instant its handler returns,
	// which is BEFORE a background transfer that same request just kicked
	// off has any chance to finish — using it here would abort every async
	// run almost immediately after accepting it. Defaults to
	// context.Background() (see New) so tests that drive Handler()
	// directly via httptest, without ever calling ListenAndServe, still get
	// a valid (if never-canceled-by-us) ctx; ListenAndServe replaces it with
	// a cancelable one tied to its own ctx argument so ctrl-C/shutdown stops
	// in-flight background work too.
	bgCtx    context.Context
	bgCancel context.CancelFunc
	bgWG     sync.WaitGroup

	// metrics backs the GET /metrics route (see router.go's handleMetrics).
	// Always non-nil — New() constructs it fresh, and Metrics() hands the
	// SAME instance to internal/cli/serve.go's embedded worker.Config, so a
	// `movexa serve`'s /metrics output reflects that same process's real
	// embedded-worker activity, not a second, disconnected counter set.
	metrics *observ.Metrics

	// mcpHTTP serves POST /mcp (see mcp.go). It is built only when apiToken is
	// set, which is what switches the endpoint on.
	mcpHTTP http.Handler
	// mcpAllowWrites is MOVEXA_MCP_ALLOW_WRITES; off by default.
	mcpAllowWrites bool
}

// New constructs a Server over an already-open Store. The store's lifetime
// remains the caller's responsibility (internal/cli/serve.go opens it and
// closes it on shutdown) — Server never closes it.
func New(s *store.Store) *Server {
	srv := &Server{
		store:     s,
		apiToken:  os.Getenv("MOVEXA_API_TOKEN"),
		jwtSecret: os.Getenv("MOVEXA_JWT_SECRET"),
		bgCtx:     context.Background(),
		metrics:   observ.New(),

		loginLimiter:   newLimiterSet(loginRateLimit, loginRateBurst),
		samlLimiter:    newLimiterSet(loginRateLimit, loginRateBurst),
		mcpAllowWrites: mcpWritesFromEnv(),
	}
	// Optional enterprise identity providers (OIDC verifier, LDAP directory,
	// SAML SP). Reads MOVEXA_OIDC_* / MOVEXA_LDAP_* / MOVEXA_SAML_* and leaves
	// the corresponding field nil when unset — see
	// configureIdentityProviders in handlers_auth.go.
	srv.configureIdentityProviders()
	// Resolve MOVEXA_DEFAULT_TENANT_NAME once. Must run before the router is
	// built only in the sense that it must run before the first request; done
	// here so every request sees a settled value. See resolveDefaultTenant.
	srv.resolveDefaultTenant()
	srv.router = srv.routes()
	return srv
}

// Metrics returns the Server's Metrics instance — see the metrics field's
// doc comment on why callers (internal/cli/serve.go) should feed this same
// instance to an embedded worker rather than constructing their own.
func (s *Server) Metrics() *observ.Metrics { return s.metrics }

// Handler returns the server's http.Handler — for httptest-based tests and
// for embedding under another mux or reverse proxy. ListenAndServe uses this
// same handler internally, so behavior is identical either way.
func (s *Server) Handler() http.Handler { return s.router }

// ListenAndServe serves the API on addr until ctx is cancelled (wired to
// SIGINT/SIGTERM via signal.NotifyContext in cmd/movexa/main.go — see
// internal/cli/serve.go), then shuts down gracefully: stop accepting new
// connections, let in-flight HTTP requests finish, cancel the background
// context so in-flight transfer/resume/repair goroutines observe
// cancellation, and wait briefly for them to exit before returning.
func (s *Server) ListenAndServe(ctx context.Context, addr string) error {
	bgCtx, bgCancel := context.WithCancel(context.Background())
	s.bgCtx, s.bgCancel = bgCtx, bgCancel

	httpServer := &http.Server{Addr: addr, Handler: s.router}

	serveErr := make(chan error, 1)
	go func() { serveErr <- httpServer.ListenAndServe() }()

	select {
	case err := <-serveErr:
		bgCancel()
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		err := httpServer.Shutdown(shutdownCtx)
		bgCancel()
		s.bgWG.Wait()
		if err != nil {
			return err
		}
		return nil
	}
}

// goBackground launches fn in its own goroutine against s.bgCtx (see the
// Server.bgCtx doc comment — never the triggering request's own context),
// tracked in bgWG so ListenAndServe's graceful shutdown can wait briefly for
// in-flight work to notice cancellation, and wrapped in panic recovery so a
// bug that only surfaces on a real transfer/resume/repair attempt can't take
// the whole process down with it. Used by the three handlers in
// handlers_runs.go that dispatch background work (create run, resume,
// repair).
func (s *Server) goBackground(name string, fn func(ctx context.Context)) {
	s.bgWG.Add(1)
	go func() {
		defer s.bgWG.Done()
		defer func() {
			if r := recover(); r != nil {
				log.Printf("api: panic in background %s: %v\n%s", name, r, debug.Stack())
			}
		}()
		fn(s.bgCtx)
	}()
}

// backgroundWorkerID identifies this server process as the claimant for a
// background operation of the given kind. Stable per-process (not per-call)
// is fine: ClaimRunByID's fencing keys on run ID, not worker ID uniqueness —
// two concurrent background runs never collide because they're different
// run IDs. NOTE: unlike a real internal/worker, background work launched
// here does not renew its lease — the same Phase 1 limitation the
// synchronous CLI path has (see docs/ROADMAP.md); a long-running transfer
// triggered via the API can have its lease expire and be reclaimed by
// another claimant exactly like a synchronous `movexa run` can.
func (s *Server) backgroundWorkerID(kind string) string {
	return fmt.Sprintf("api-%s-%d", kind, os.Getpid())
}

// runInBackground drives a freshly claimed run to completion (Transfer, then
// the spec's requested Verify) exactly the way internal/cli/run.go's
// synchronous path does, just off the request goroutine. Takes ownership of
// closing result's Sessions.
//
// sc is the triggering request's tenant scope, captured by value: the
// goroutine outlives the request, so it cannot read the scope back off a
// context that has already been cancelled.
func (s *Server) runInBackground(sc store.Scope, runID uuid.UUID, jobSpec movexatypes.JobSpec, result engine.PlanResult, parallelism int) {
	eng := s.engineFor(sc)
	s.goBackground("run", func(ctx context.Context) {
		defer result.Src.Close()
		defer result.Dst.Close()

		opts := engine.TransferOptions{Parallelism: parallelism}
		if parallelism == 0 {
			opts.Parallelism = jobSpec.Options.Concurrency
		}
		transferErr := eng.Transfer(ctx, runID, result.Src, result.Dst, opts)

		var verifyErr error
		if transferErr == nil && jobSpec.Verify.Mode != movexatypes.VerifyNone {
			level := verifyLevelFor(jobSpec.Verify.Mode)
			algo := connector.HashAlgo(jobSpec.Verify.Hash)
			if algo == "" {
				algo = connector.HashBLAKE3
			}
			if _, err := eng.VerifyRun(ctx, runID, result.Src, result.Dst, level, algo); err != nil {
				verifyErr = err
			}
		}

		s.finishRun(ctx, sc, runID, transferErr, verifyErr)
	})
}

// finishRun sets a run's terminal status from up to two independent error
// sources (a transfer failure takes precedence in the reported message over
// a verify failure, matching internal/cli/run.go's own ordering).
func (s *Server) finishRun(ctx context.Context, sc store.Scope, runID uuid.UUID, transferErr, verifyErr error) {
	finalStatus := movexatypes.RunDone
	errMsg := ""
	switch {
	case transferErr != nil:
		finalStatus = movexatypes.RunFailed
		errMsg = transferErr.Error()
	case verifyErr != nil:
		finalStatus = movexatypes.RunFailed
		errMsg = verifyErr.Error()
	}
	if err := s.store.SetRunStatus(ctx, sc, runID, finalStatus, errMsg); err != nil {
		log.Printf("api: set final run status for %s: %v", runID, err)
	}
}

// verifyLevelFor maps a job spec's VerifyMode to the movexatypes.VerifyLevel
// VerifyRun actually checks — the same mapping internal/cli/run.go uses
// (kept as an unexported duplicate here rather than an import: run.go's
// version lives in package cli and isn't exported, and the mapping is a
// three-line switch, not worth restructuring cli's package boundary for).
func verifyLevelFor(mode movexatypes.VerifyMode) movexatypes.VerifyLevel {
	switch mode {
	case movexatypes.VerifySize, movexatypes.VerifyQuick:
		return movexatypes.LevelL0
	case movexatypes.VerifyDeep:
		return movexatypes.LevelL3
	default: // VerifyChecksum and any unrecognized value.
		return movexatypes.LevelL1
	}
}

// --- small shared HTTP helpers -------------------------------------------

type errorResponse struct {
	Error string `json:"error"`
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if v == nil {
		return
	}
	if err := json.NewEncoder(w).Encode(v); err != nil {
		log.Printf("api: encode response: %v", err)
	}
}

func writeError(w http.ResponseWriter, status int, format string, args ...any) {
	writeJSON(w, status, errorResponse{Error: fmt.Sprintf(format, args...)})
}

// writeStoreError is writeError with one extra step: if err is one of the two
// tenant-Scope errors internal/store defines, its own honest status wins over
// the fallback the handler suggested. Keeps every handler from repeating the
// same two errors.Is checks, and keeps a store.ErrNoScope (a bug in this
// package) from being reported as, say, a 404.
func writeStoreError(w http.ResponseWriter, fallback int, err error, format string, args ...any) {
	if status, ok := httpStatusForStoreErr(err); ok {
		writeJSON(w, status, errorResponse{Error: fmt.Sprintf(format, args...)})
		return
	}
	writeJSON(w, fallback, errorResponse{Error: fmt.Sprintf(format, args...)})
}

// isNotFound reports whether err is the store's "no such row in this scope"
// answer. pgx.ErrNoRows is returned identically for "does not exist" and
// "exists in another tenant" — see internal/store's package doc comment —
// so a handler mapping this to 404 is what makes those two indistinguishable
// from outside.
func isNotFound(err error) bool {
	return errors.Is(err, pgx.ErrNoRows) || errors.Is(err, sql.ErrNoRows)
}

// decodeJSONBody decodes r's body into v, tolerating an absent/empty body
// (leaves v at its zero value) since several POST routes here (create run,
// resume, repair) have every field optional and a bare `curl -X POST` with
// no body at all is a common, reasonable client pattern for them.
func decodeJSONBody(r *http.Request, v any) error {
	if r.Body == nil {
		return nil
	}
	dec := json.NewDecoder(r.Body)
	if err := dec.Decode(v); err != nil {
		if errors.Is(err, io.EOF) {
			return nil
		}
		return err
	}
	return nil
}

func parseUUIDParam(r *http.Request, name string) (uuid.UUID, error) {
	raw := r.PathValue(name)
	id, err := uuid.Parse(raw)
	if err != nil {
		return uuid.UUID{}, fmt.Errorf("invalid %s %q: %w", name, raw, err)
	}
	return id, nil
}

func parseIntDefault(raw string, def int) int {
	if raw == "" {
		return def
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < 0 {
		return def
	}
	return n
}

// paginationParams reads ?limit=&offset= from r, defaulting limit to
// defaultLimit when absent, zero, or invalid.
func paginationParams(r *http.Request, defaultLimit int) (limit, offset int) {
	q := r.URL.Query()
	limit = parseIntDefault(q.Get("limit"), defaultLimit)
	if limit <= 0 {
		limit = defaultLimit
	}
	offset = parseIntDefault(q.Get("offset"), 0)
	return limit, offset
}

// paginate slices all[offset:offset+limit], clamped to all's bounds, and
// reports the pre-slice total — see PagedResponse's doc comment on why this
// happens in Go rather than at the SQL level in Phase 1.
func paginate[T any](all []T, limit, offset int) (page []T, total int) {
	total = len(all)
	if offset < 0 {
		offset = 0
	}
	if offset >= total {
		return nil, total
	}
	end := offset + limit
	if end > total {
		end = total
	}
	return all[offset:end], total
}

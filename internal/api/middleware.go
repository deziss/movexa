package api

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"log"
	"net/http"
	"strings"
)

// Principal is the authenticated identity Auth attaches to a request's
// context. PHASE 1 SEAM: Sub/Roles are real fields today even though every
// request gets the exact same Principal back — there is no per-user login
// system yet, just one shared MOVEXA_API_TOKEN that authenticates as "the
// API caller". This is deliberate: when real auth (OIDC/LDAP/RBAC — see
// docs/DEFERRED.md's RBAC row) lands in Phase 7, only Auth's internals
// change (how a Principal gets CONSTRUCTED — e.g. from validated JWT
// claims instead of a shared token); nothing downstream that reads a
// Principal off the context has to change, because the shape was already
// right.
type Principal struct {
	Sub   string
	Roles []string
}

// RoleOperator is the one role name Phase 1's mutating routes are wrapped
// with. It has no enforcement effect today — see RequireRole — but gives
// Phase 7 a concrete role string to start checking against instead of
// having to invent one retroactively.
const RoleOperator = "operator"

type principalContextKeyType struct{}

var principalContextKey principalContextKeyType

// PrincipalFromContext returns the request's authenticated Principal, or the
// zero Principal if none was set (only possible for a route not wrapped in
// Auth — every handler this package registers is; see router.go).
func PrincipalFromContext(ctx context.Context) Principal {
	p, _ := ctx.Value(principalContextKey).(Principal)
	return p
}

// Auth checks `Authorization: Bearer <token>` against the server's
// configured MOVEXA_API_TOKEN (read once from that env var in New — see
// server.go and .env.example, which reserves this exact name) and, on a
// match, injects a Principal into the request context. Every request under
// /api/v1 goes through this (see router.go's protected/mutating helpers) —
// this is a private orchestration API, not a public one, so reads need a
// token exactly like writes do; only /healthz, /readyz, and /metrics are
// exempt (infrastructure probes that run without credentials).
//
// If the server has no token configured at all (MOVEXA_API_TOKEN unset or
// empty), every protected request is rejected — Movexa fails closed rather
// than silently serving an unauthenticated migration API to whoever can
// reach the port.
func (s *Server) Auth(next http.HandlerFunc) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s.apiToken == "" {
			writeError(w, http.StatusUnauthorized, "server has no MOVEXA_API_TOKEN configured; refusing all protected requests")
			return
		}
		const prefix = "Bearer "
		got := r.Header.Get("Authorization")
		if !strings.HasPrefix(got, prefix) {
			writeError(w, http.StatusUnauthorized, "missing bearer token")
			return
		}
		token := strings.TrimPrefix(got, prefix)
		if subtle.ConstantTimeCompare([]byte(token), []byte(s.apiToken)) != 1 {
			writeError(w, http.StatusUnauthorized, "invalid bearer token")
			return
		}
		principal := Principal{Sub: "api-token", Roles: []string{"admin"}}
		ctx := context.WithValue(r.Context(), principalContextKey, principal)
		next(w, r.WithContext(ctx))
	})
}

// RequireRole returns middleware asserting the request's Principal holds
// role. PHASE 1 SEAM, deliberately a no-op: every authenticated principal
// implicitly has every role today (there is no real RBAC yet — see
// docs/DEFERRED.md's RBAC row), so this unconditionally calls next without
// even inspecting role or the request's Principal. Every mutating
// (POST/DELETE) route in router.go is wrapped in this NOW, on purpose, so
// that Phase 7's real RBAC only has to change the BODY of this one function
// — to actually compare role against PrincipalFromContext(r.Context()).Roles
// and write 403 on a mismatch — and never has to touch a single handler.
func RequireRole(role string) func(http.HandlerFunc) http.Handler {
	return func(next http.HandlerFunc) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			next(w, r)
		})
	}
}

// audit journals one mutating operation via store.InsertAuditLog (see
// AGENTS.md: every destructive/mutating operation must be journaled).
// Called explicitly at the end of each mutating handler rather than through
// generic middleware — Phase 1 has a handful of mutating routes, so one
// honest call per handler is simpler and just as correct as machinery that
// tries to infer "this request mutated something" and "what's the target"
// generically.
func (s *Server) audit(ctx context.Context, action, target string, meta map[string]any) {
	metaJSON, err := json.Marshal(meta)
	if err != nil {
		metaJSON = []byte("{}")
	}
	actor := PrincipalFromContext(ctx).Sub
	if actor == "" {
		actor = "unknown"
	}
	if err := s.store.InsertAuditLog(ctx, actor, action, target, metaJSON); err != nil {
		log.Printf("api: audit log insert failed (actor=%s action=%s target=%s): %v", actor, action, target, err)
	}
}

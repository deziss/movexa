package api

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"

	"github.com/deziss/movexa/internal/auth"
	"github.com/deziss/movexa/internal/engine"
	"github.com/deziss/movexa/internal/store"
)

// tenants.go holds everything that decides WHICH TENANT a request acts in.
// It is deliberately one file: the whole point of this design is that there
// is a single, readable place to audit for "can an external caller end up
// cross-tenant?".
//
// The answer, enumerated:
//
//   - static MOVEXA_API_TOKEN  -> TenantID nil (super-admin). One branch, in
//     middleware.go, gated on a constant-time compare against a local secret.
//   - HMAC JWT                 -> tenantForJWT below. Concrete tenant or 401.
//   - OIDC / LDAP login        -> principalFromIdentity below. Concrete
//     tenant or 401. auth.Identity reports a NAME, so there is no nil to
//     fall through to.
//
// Nothing else attaches a Principal to a request context.

// Environment variables this file reads.
const (
	// EnvDefaultTenantName names the tenant the server treats as its default:
	// the one unauthenticated/pre-authentication audit rows are attributed
	// to, the one a super-admin creates in when it does not say otherwise,
	// and — only when EnvJWTAllowDefaultTenant is on — the one a tenant-less
	// HMAC JWT falls back to. Defaults to store.DefaultTenantName
	// ("default"), which is the tenant migration 000003 creates and
	// backfills every pre-existing row to.
	EnvDefaultTenantName = "MOVEXA_DEFAULT_TENANT_NAME"

	// EnvJWTAllowDefaultTenant, when "true", lets an HMAC JWT with no
	// tenant_id claim be treated as belonging to the default tenant.
	//
	// # Why this exists, and why it is off by default
	//
	// Movexa's own HMAC tokens predate tenants: docker-compose's dev stack
	// mints hand-rolled ones, CI mints them in tests, and none of them carry
	// a tenant claim. Hard-failing all of those on day one would mean every
	// test and every dev-stack client learning about tenants at once for no
	// security benefit in a single-tenant deployment.
	//
	// But the same fallback in production is a silent, total collapse of
	// isolation: every tenant-less token — including one an internal service
	// mints for its own purposes — would quietly become a default-tenant
	// token. So it is OFF unless explicitly switched on. A deployment cannot
	// degrade into single-tenant-for-everyone by omission; it can only be
	// configured that way on purpose.
	//
	// Note what this is NOT: it is not a path to super-admin. The fallback
	// resolves to the DEFAULT TENANT's concrete id, never to a nil TenantID.
	EnvJWTAllowDefaultTenant = "MOVEXA_JWT_ALLOW_DEFAULT_TENANT"

	// tenantQueryParam lets a SUPER-ADMIN narrow one request to one tenant
	// ("act as tenant X"), by name or by id. It is rejected outright for a
	// tenant-scoped principal — see Server.scopeFor.
	tenantQueryParam = "tenant"

	// jwtTenantClaim is the claim Movexa's own HMAC tokens carry.
	jwtTenantClaim = "tenant_id"
)

// resolveDefaultTenant looks up EnvDefaultTenantName once, at construction.
//
// Called from New, which has no error return (adding one would ripple through
// internal/cli/serve.go and cmd/movexad), so a failure here leaves
// defaultTenantID nil and is logged loudly — the same fail-closed-and-shout
// pattern configureIdentityProviders uses. With it nil, every path that needs
// a default tenant refuses rather than guessing: a super-admin must name a
// tenant explicitly, tenant-less JWTs are rejected regardless of
// EnvJWTAllowDefaultTenant, and pre-authentication audit rows are dropped
// with a log line rather than filed under an arbitrary tenant.
func (s *Server) resolveDefaultTenant() {
	name := strings.TrimSpace(os.Getenv(EnvDefaultTenantName))
	if name == "" {
		name = store.DefaultTenantName
	}
	s.defaultTenantName = name
	s.jwtAllowDefaultTenant = strings.EqualFold(strings.TrimSpace(os.Getenv(EnvJWTAllowDefaultTenant)), "true")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	id, err := s.store.ResolveTenantID(ctx, name)
	if err != nil {
		log.Printf("api: default tenant %q (%s) could not be resolved, so requests that need one will be REFUSED: %v",
			name, EnvDefaultTenantName, err)
		return
	}
	s.defaultTenantID = &id
	if s.jwtAllowDefaultTenant {
		log.Printf("api: %s=true — HMAC JWTs with no %q claim will be treated as tenant %q. "+
			"This is a single-tenant/dev convenience; do not enable it on a multi-tenant deployment.",
			EnvJWTAllowDefaultTenant, jwtTenantClaim, name)
	}
}

// tenantForJWT resolves the tenant for one of Movexa's own HMAC JWTs.
//
// A missing or unparseable tenant_id claim is an ERROR, not "no tenant". That
// asymmetry with the static token is the whole point: an internal or dev token
// that simply forgot the claim must not be promoted to a credential that can
// read every tenant. The one escape hatch is the default-tenant fallback,
// which is off unless the operator turned it on, and which still yields a
// CONCRETE tenant id.
func (s *Server) tenantForJWT(claims jwt.MapClaims) (uuid.UUID, error) {
	raw, _ := claims[jwtTenantClaim].(string)
	raw = strings.TrimSpace(raw)
	if raw == "" {
		if !s.jwtAllowDefaultTenant {
			return uuid.Nil, fmt.Errorf("token carries no %q claim and %s is not enabled",
				jwtTenantClaim, EnvJWTAllowDefaultTenant)
		}
		if s.defaultTenantID == nil {
			return uuid.Nil, fmt.Errorf("token carries no %q claim and the default tenant %q does not resolve",
				jwtTenantClaim, s.defaultTenantName)
		}
		return *s.defaultTenantID, nil
	}
	id, err := uuid.Parse(raw)
	if err != nil {
		return uuid.Nil, fmt.Errorf("claim %q = %q is not a UUID: %w", jwtTenantClaim, raw, err)
	}
	// A well-formed UUID naming no tenant is still a rejection: a token must
	// not be able to invent a tenant id. Cheap (primary-key lookup) and it
	// runs once per request, on the same connection pool every handler uses.
	if _, err := s.store.GetTenantByID(context.Background(), id); err != nil {
		return uuid.Nil, fmt.Errorf("claim %q = %q names no tenant: %w", jwtTenantClaim, raw, err)
	}
	return id, nil
}

// principalFromIdentity is the ONLY conversion from an external identity
// (OIDC token, LDAP login) to a Principal.
//
// It returns an error unless it resolved a concrete tenant, and it never
// constructs a Principal with a nil TenantID. That is the structural half of
// "nothing external can become super-admin": there is no branch here that can
// produce one, so the guarantee does not depend on every future caller
// remembering the rule — only on external identities continuing to come
// through this function, which is the only thing that knows how to read an
// auth.Identity.
func (s *Server) principalFromIdentity(ctx context.Context, identity auth.Identity) (Principal, error) {
	name := strings.TrimSpace(identity.TenantName)
	if name == "" {
		return Principal{}, fmt.Errorf("identity %q names no tenant (set %s for OIDC, or %s/%s for LDAP)",
			identity.Subject, auth.EnvOIDCTenantClaim, auth.EnvLDAPTenantAttr, auth.EnvLDAPDefaultTenant)
	}
	id, err := s.store.ResolveTenantID(ctx, name)
	if err != nil {
		return Principal{}, fmt.Errorf("identity %q names tenant %q, which does not exist: %w",
			identity.Subject, name, err)
	}
	return Principal{Sub: identity.Subject, Roles: identity.Roles, TenantID: &id}, nil
}

// scopeFor resolves the tenant Scope one request runs in, honouring the
// optional `?tenant=<name|uuid>` narrowing for a super-admin.
//
// On failure it writes the HTTP error itself and returns ok=false; the caller
// must return immediately without writing anything further.
//
// The rules, in the order they matter:
//
//  1. A TENANT-SCOPED principal that supplies ?tenant= is REFUSED (403) —
//     even if it names their own tenant. Accepting it would make the
//     parameter look like a general-purpose switch, and the next reader would
//     have to prove the comparison is airtight. Refusing outright means there
//     is no comparison to get wrong.
//  2. A SUPER-ADMIN that supplies ?tenant= is narrowed to that tenant, which
//     must exist (404 if not — a super-admin naming a nonexistent tenant is
//     an ops mistake worth surfacing, not an oracle to protect against).
//  3. A super-admin that supplies nothing stays cross-tenant. This is what
//     makes genuine ops work possible, and it is deliberately NOT the default
//     for anybody else: no other credential can reach it at all.
func (s *Server) scopeFor(w http.ResponseWriter, r *http.Request) (store.Scope, bool) {
	p := PrincipalFromContext(r.Context())
	requested := strings.TrimSpace(r.URL.Query().Get(tenantQueryParam))

	if p.TenantID != nil {
		if requested != "" {
			writeError(w, http.StatusForbidden,
				"?%s is only accepted from a cross-tenant credential; your token is already scoped to one tenant",
				tenantQueryParam)
			return store.Scope{}, false
		}
		return store.ForTenant(*p.TenantID), true
	}

	// Super-admin (or, defensively, an unauthenticated context — Scope()
	// returns the invalid zero Scope for that, and every store call rejects
	// it; see Principal.Scope).
	if p.Sub == "" {
		writeError(w, http.StatusUnauthorized, "missing bearer token")
		return store.Scope{}, false
	}
	if requested == "" {
		return store.CrossTenant(), true
	}
	id, err := s.lookupTenant(r.Context(), requested)
	if err != nil {
		writeError(w, http.StatusNotFound, "no tenant %q", requested)
		return store.Scope{}, false
	}
	return store.ForTenant(id), true
}

// writeScopeFor is scopeFor for the operations that WRITE a tenant_id column
// and therefore cannot run cross-tenant: creating a job, creating a connector
// config. A super-admin that did not name a tenant is placed in the server's
// default tenant, which is what keeps a single-tenant deployment (and every
// existing static-token client, including this repo's own API tests) working
// unchanged.
func (s *Server) writeScopeFor(w http.ResponseWriter, r *http.Request) (store.Scope, bool) {
	sc, ok := s.scopeFor(w, r)
	if !ok {
		return store.Scope{}, false
	}
	if !sc.IsCrossTenant() {
		return sc, true
	}
	if s.defaultTenantID == nil {
		writeError(w, http.StatusConflict,
			"this operation must happen in one tenant: name it with ?%s=<tenant>, "+
				"or configure a resolvable %s (currently %q)",
			tenantQueryParam, EnvDefaultTenantName, s.defaultTenantName)
		return store.Scope{}, false
	}
	return store.ForTenant(*s.defaultTenantID), true
}

// lookupTenant resolves a tenant by id or by name — `?tenant=` accepts either
// so an operator can paste whichever one they have in front of them.
func (s *Server) lookupTenant(ctx context.Context, raw string) (uuid.UUID, error) {
	if id, err := uuid.Parse(raw); err == nil {
		t, err := s.store.GetTenantByID(ctx, id)
		if err != nil {
			return uuid.Nil, err
		}
		return t.ID, nil
	}
	return s.store.ResolveTenantID(ctx, raw)
}

// engineFor builds an Engine bound to sc.
//
// Server holds NO Engine field on purpose. A long-lived cross-tenant Engine
// sitting on the Server would be exactly one forgotten `.WithScope(...)` away
// from a handler doing tenant-blind work on a caller-supplied run id; not
// having one to reach for means the scope has to be threaded through, and the
// compiler says so. Constructing an Engine is a struct literal — there is
// nothing to pool.
func (s *Server) engineFor(sc store.Scope) *engine.Engine {
	eng := engine.NewScoped(s.store, sc)
	// Same registry GET /metrics serves. Assigning it here rather than at each
	// call site keeps the API-triggered path (run/resume/repair via HTTP)
	// counted in the same totals as the embedded worker's; without it those
	// transfers would move bytes and active_runs but no item/chunk counters.
	// Safe when metrics is nil — every observ Record* method is nil-receiver
	// safe, which is exactly why Engine.Metrics is allowed to be nil.
	eng.Metrics = s.metrics
	return eng
}

// auditTenantScope picks the tenant an audit row is filed under when the
// request's own scope cannot be used, i.e. for a pre-authentication event
// (a failed login, which never resolves a directory entry and therefore never
// resolves a tenant attribute) or for a super-admin acting cross-tenant.
//
// It falls back to the server's default tenant. This is a real, accepted
// tradeoff rather than a clean answer: audit_log.tenant_id is NOT NULL (an
// audit row is a record about one tenant's operation), so a tenant-less event
// has to be filed somewhere, and filing it under the default tenant means
// operators of that tenant can see failed-login attempts that were not
// necessarily aimed at them. The alternative — dropping the row — would
// silently lose the password-spray trail AGENTS.md requires be journaled,
// which is worse. Recorded in docs/DEFERRED.md.
func (s *Server) auditTenantScope(sc store.Scope) (store.Scope, bool) {
	if _, ok := sc.TenantID(); ok {
		return sc, true
	}
	if s.defaultTenantID == nil {
		return store.Scope{}, false
	}
	return store.ForTenant(*s.defaultTenantID), true
}

// httpStatusForStoreErr maps the two Scope-related store errors onto honest
// HTTP statuses. Everything else is the caller's business.
func httpStatusForStoreErr(err error) (int, bool) {
	switch {
	case errors.Is(err, store.ErrNoScope):
		// A request reached a query with no tenant resolved. That is a bug in
		// this package, not a caller error, and 500 is the honest answer.
		return http.StatusInternalServerError, true
	case errors.Is(err, store.ErrAmbiguousAcrossTenants):
		// A super-admin named a connector config that exists in more than one
		// tenant. 409: the request is well-formed, the target is not unique.
		return http.StatusConflict, true
	default:
		return 0, false
	}
}

package store

import (
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"
)

// Scope is the tenant boundary a Store call is evaluated in. Every Store
// method that reads or writes jobs, runs, plan_items, transfer_items,
// chunk_state, verifications, connector_config or audit_log takes one.
//
// # Why a type instead of a *uuid.UUID
//
// The obvious spelling for "tenant, or nil for cross-tenant" is a
// *uuid.UUID. It is also the spelling that turns every forgotten argument,
// every zero-valued struct field and every `var t *uuid.UUID` into SILENT
// SUPER-ADMIN ACCESS — the single most expensive bug this whole change
// exists to prevent. So the zero Scope is neither "a tenant" nor
// "cross-tenant": it is INVALID, and every Store method rejects it with
// ErrNoScope before any SQL runs. Cross-tenant access has to be asked for by
// name, in code a reviewer can grep for:
//
//	store.CrossTenant()   // must be justified at the call site
//	store.ForTenant(id)   // everything else
//
// `grep -rn 'CrossTenant()' --include='*.go' | grep -v _test` is the complete
// super-admin audit surface. Deliberately not restated as a count here: a
// hardcoded number goes stale the first time somebody adds a provider (SAML
// did exactly that), and a stale count in a security comment is worse than no
// count, because a reviewer may believe it. Every legitimate holder is listed
// on CrossTenant itself, and each call site carries its own justification.
//
// Scope is a value type and safe to copy; the *uuid.UUID it holds is never
// mutated after construction.
type Scope struct {
	tenant *uuid.UUID
	cross  bool
}

// ErrNoScope is returned when a Store method is called with the zero Scope.
// It is a programming error, not a runtime condition — an internal/api or
// internal/cli path that failed to resolve a tenant. Deliberately not folded
// into a not-found: a caller that reaches a query with no scope must be made
// to notice, not quietly handed an empty result set that looks like "your
// tenant has no jobs".
var ErrNoScope = errors.New("store: call made with the zero (invalid) tenant Scope; " +
	"use store.ForTenant(id) or store.CrossTenant() explicitly")

// ErrAmbiguousAcrossTenants is returned when a by-NAME lookup made under a
// cross-tenant Scope matches rows in more than one tenant. connector_config
// names are unique per tenant, not globally (see
// migrations/000003_tenants.up.sql), so "the config called prod-s3" is only a
// well-defined thing inside one tenant. Refusing is the only safe answer:
// silently picking one would let a super-admin read — or, for the OAuth-token
// write path, overwrite — an arbitrary tenant's credentials.
var ErrAmbiguousAcrossTenants = errors.New("store: name matches rows in more than one tenant; " +
	"name a specific tenant for this operation")

// ForTenant returns a Scope restricted to exactly one tenant.
func ForTenant(id uuid.UUID) Scope {
	t := id
	return Scope{tenant: &t}
}

// CrossTenant returns the explicit super-admin / system scope: every query
// runs with its tenant guard disabled.
//
// The legitimate holders, exhaustively, as of this change:
//
//  1. internal/engine's default Engine + internal/queue's RenewLease — the
//     shared work queue drains every tenant's runs from one pool of workers
//     (see runs.sql's ClaimRun). A worker holds no tenant identity and only
//     ever touches rows reachable from a run the queue just handed it, never
//     from a caller-supplied identifier.
//  2. internal/api's static MOVEXA_API_TOKEN principal — the local
//     break-glass operator credential, which already grants the "admin"
//     wildcard role, so this adds no privilege it did not have. No external
//     identity provider can produce it; see internal/api/middleware.go's
//     Principal and api.Server.principalFromIdentity.
//  3. internal/api's PRE-AUTHENTICATION audit rows (a failed login, which
//     never resolves a directory entry and so never resolves a tenant). This
//     one does not stay cross-tenant: Server.audit funnels it through
//     auditTenantScope, which files it under the server's default tenant,
//     because audit_log.tenant_id is NOT NULL. See docs/DEFERRED.md.
//  4. connectors/rclonefs's connector_config lookup — a KNOWN GAP, not a
//     clean case. Documented in full at fetchConnectorConfig and in
//     docs/DEFERRED.md's multi-tenant row.
//
// Notably NOT here: internal/cli. There is no cross-tenant CLI scope at all —
// `movexa` always resolves a concrete tenant (defaulting to 'default'), and
// there is deliberately no `--all-tenants`, because a tenant-blind
// `movexa resume --last` would happily start moving somebody else's bytes.
//
// Anything reachable from an OIDC token, a SAML assertion, an LDAP login or an
// HMAC JWT must end up at ForTenant, never here.
func CrossTenant() Scope { return Scope{cross: true} }

// ScopeFromTenantID adapts the *uuid.UUID shape internal/api's Principal
// carries (nil = super-admin) into a Scope. Kept here, next to the type it
// builds, so there is exactly one place in the codebase where a nil pointer
// becomes cross-tenant access — and so that place is greppable.
func ScopeFromTenantID(tenantID *uuid.UUID) Scope {
	if tenantID == nil {
		return CrossTenant()
	}
	return ForTenant(*tenantID)
}

// Valid reports whether sc was constructed by ForTenant or CrossTenant.
func (sc Scope) Valid() bool { return sc.cross || sc.tenant != nil }

// IsCrossTenant reports whether sc disables the tenant guard.
func (sc Scope) IsCrossTenant() bool { return sc.cross }

// TenantID returns the concrete tenant id and true, or (uuid.Nil, false) for
// a cross-tenant or invalid scope. Callers that must write a tenant_id column
// (CreateJob, CreateConnectorConfig, InsertAuditLog) need a concrete id and
// cannot accept a cross-tenant scope — there is no such thing as a
// cross-tenant job.
func (sc Scope) TenantID() (uuid.UUID, bool) {
	if sc.tenant == nil {
		return uuid.Nil, false
	}
	return *sc.tenant, true
}

// String renders a scope for log lines and error messages.
func (sc Scope) String() string {
	switch {
	case sc.cross:
		return "tenant=*"
	case sc.tenant != nil:
		return "tenant=" + sc.tenant.String()
	default:
		return "tenant=<unset>"
	}
}

// check is the guard every Store method runs first.
func (sc Scope) check() error {
	if !sc.Valid() {
		return ErrNoScope
	}
	return nil
}

// arg renders sc as the nullable tenant_id parameter every scoped query in
// internal/store/queries takes: NULL (invalid pgtype.UUID) for cross-tenant,
// the concrete id otherwise. Only ever called after check() has passed, so an
// invalid Scope can never reach SQL as NULL.
func (sc Scope) arg() pgtype.UUID {
	if sc.tenant == nil {
		return pgtype.UUID{Valid: false}
	}
	return pgtype.UUID{Bytes: *sc.tenant, Valid: true}
}

// requireTenant returns the concrete tenant id for an operation that writes a
// tenant_id column, or an error naming why a cross-tenant scope will not do.
func (sc Scope) requireTenant(op string) (uuid.UUID, error) {
	if err := sc.check(); err != nil {
		return uuid.Nil, err
	}
	id, ok := sc.TenantID()
	if !ok {
		return uuid.Nil, fmt.Errorf("store: %s needs a concrete tenant, not %s: "+
			"a super-admin must name the tenant to act in", op, sc)
	}
	return id, nil
}

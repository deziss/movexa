// Package auth holds Movexa's enterprise identity providers: an OIDC
// ID-token verifier (oidc.go) and an LDAP directory authenticator (ldap.go).
//
// # Why this is a separate package from internal/api
//
// internal/api owns the HTTP surface and the Principal/RequireRole seam;
// this package owns "given a credential from an external identity provider,
// who is this and what roles did the operator grant them?". Keeping the
// providers here means they are unit-testable without an HTTP server or a
// Postgres, and internal/api only gains thin wiring (see middleware.go's
// Auth and handlers_auth.go). This package imports nothing from internal/api
// — the dependency runs one way only, so there is no import cycle. The
// neutral currency between them is Identity, which internal/api converts to
// its own api.Principal.
//
// # The role-mapping invariant both providers share
//
// Neither provider ever passes an external group/claim value through as a
// Movexa role. An operator-supplied mapping (MOVEXA_OIDC_ROLE_MAP /
// MOVEXA_LDAP_ROLE_MAP, parsed by ParseRoleMap) is the only way an external
// group becomes a role, so "somebody created a group in the directory" can
// never by itself become "somebody got a Movexa permission". Unmapped groups
// are dropped silently: the caller still authenticates, they just hold no
// roles, which leaves them able to read but not to mutate.
//
// # And why neither provider can ever grant "admin"
//
// internal/api's RequireRole treats the literal role "admin" as an
// escalation that satisfies *every* role check, not as one role among many.
// That makes "admin" a wildcard, and a wildcard reachable from a directory
// group name is a hole: anyone who can create a group called "admin" in the
// corporate IdP, or get themselves added to one, would silently hold full
// control of every mutating Movexa route. So RoleAdmin is reserved for the
// local break-glass credential (MOVEXA_API_TOKEN, which the operator holds
// directly), and ParseRoleMap *rejects* a mapping whose target is "admin"
// rather than quietly ignoring it — an operator who tried to grant it should
// find out at startup, not discover months later that it never worked.
// applyRoleMap additionally filters "admin" out of its own output so even a
// bug in config parsing cannot produce it.
//
// # And the exactly-parallel rule for tenants
//
// internal/api's Principal carries a TenantID whose nil value means
// super-admin / cross-tenant, reachable only from the local break-glass
// MOVEXA_API_TOKEN. Neither provider here can produce that value, by
// construction rather than by convention: an Identity reports its tenant as a
// NAME (Identity.TenantName), never as a resolved id and never as a nil
// pointer, and internal/api rejects a login whose name does not resolve to a
// real tenant. So the worst an IdP or directory can do by naming a
// nonexistent tenant is fail; it can never fall through to "all tenants".
package auth

import (
	"errors"
	"fmt"
	"os"
	"sort"
	"strings"
	"time"
)

// Identity is a successfully authenticated external identity: the provider's
// stable subject plus the Movexa roles the operator's mapping granted it.
// internal/api converts this to api.Principal.
type Identity struct {
	// Subject is the stable, provider-scoped identifier — the OIDC `sub`
	// claim, or the user's full LDAP DN. It is what lands in the audit log's
	// actor column, so it must be unambiguous rather than pretty.
	Subject string

	// Roles are Movexa role names, already mapped through the operator's
	// role map and de-duplicated. Never contains RoleAdmin.
	Roles []string

	// TenantName is the Movexa tenant this identity claims, by NAME — an
	// OIDC claim value (MOVEXA_OIDC_TENANT_CLAIM) or an LDAP attribute value
	// (MOVEXA_LDAP_TENANT_ATTR), falling back to MOVEXA_LDAP_DEFAULT_TENANT
	// where configured.
	//
	// # Why a name and not a resolved tenant id
	//
	// Resolving a name to a tenant id needs the database, and this package
	// deliberately holds no store handle (see the package doc comment: these
	// providers must be unit-testable without a Postgres). So the provider
	// reports what the directory or IdP SAID, and internal/api — which does
	// hold the store — resolves it and REJECTS the login if it does not name
	// a real tenant. That keeps "an external claim can never become
	// cross-tenant access" enforceable in exactly one place
	// (api.Server.principalFromIdentity) rather than in two providers.
	//
	// An empty TenantName is therefore not "no tenant" and not "any tenant":
	// it is a rejected login. There is no value this field can hold that
	// makes a principal a super-admin — see api.Principal.TenantID.
	TenantName string
}

// RoleAdmin is the role name internal/api's RequireRole treats as an
// escalation over every other role. Reserved for MOVEXA_API_TOKEN; see this
// package's doc comment for why no external identity provider may grant it.
const RoleAdmin = "admin"

// Errors returned by both providers. Callers (internal/api) deliberately
// collapse all of these into a single opaque 401 so a probe cannot tell
// "no such user" from "wrong password" from "user exists but is not in a
// mapped group".
var (
	// ErrInvalidCredentials means the credential was well-formed but did not
	// authenticate — bad password, unknown user, bad signature, expired.
	ErrInvalidCredentials = errors.New("auth: invalid credentials")

	// ErrNotConfigured means this provider is not enabled on this server.
	ErrNotConfigured = errors.New("auth: provider not configured")

	// ErrUnavailable means the provider itself could not be reached or
	// answered unusably (directory down, JWKS fetch failed). Distinct from
	// ErrInvalidCredentials because it is an operator problem, not a caller
	// problem, and deserves a 503 rather than a 401.
	ErrUnavailable = errors.New("auth: identity provider unavailable")
)

// ParseRoleMap parses an operator-supplied external-group-to-Movexa-role
// mapping. Format is comma-separated `external:role` pairs, e.g.
//
//	movexa-operators:operator,platform-sre:operator,auditors:viewer
//
// `:` separates the pair rather than `=` because both LDAP group DNs and
// OIDC claim values routinely contain `=` (`cn=x,ou=y`) but essentially
// never contain `:`. Matching on the external side is case-insensitive
// (directories and IdPs are inconsistent about group-name case); the Movexa
// role on the right is taken verbatim, since that side is Movexa's own
// namespace.
//
// Returns an error for a malformed pair, an empty side, or a mapping whose
// target is RoleAdmin — see this package's doc comment on why the last one
// is a hard error and not a silent drop.
func ParseRoleMap(raw string) (map[string][]string, error) {
	out := map[string][]string{}
	for _, pair := range strings.Split(raw, ",") {
		pair = strings.TrimSpace(pair)
		if pair == "" {
			continue
		}
		external, role, ok := strings.Cut(pair, ":")
		external, role = strings.TrimSpace(external), strings.TrimSpace(role)
		if !ok || external == "" || role == "" {
			return nil, fmt.Errorf("auth: malformed role map entry %q: want external:role", pair)
		}
		if strings.EqualFold(role, RoleAdmin) {
			return nil, fmt.Errorf("auth: role map entry %q maps to the reserved role %q: "+
				"%q satisfies every RequireRole check, so it is not grantable from an external "+
				"identity provider — map to a concrete role such as %q instead",
				pair, RoleAdmin, RoleAdmin, "operator")
		}
		key := strings.ToLower(external)
		out[key] = append(out[key], role)
	}
	return out, nil
}

// applyRoleMap turns external group/claim values into Movexa roles. Values
// with no mapping entry are dropped (not passed through), the result is
// de-duplicated and sorted for stable comparison, and RoleAdmin is filtered
// out unconditionally as a second line of defence behind ParseRoleMap.
func applyRoleMap(external []string, roleMap map[string][]string) []string {
	seen := map[string]struct{}{}
	var roles []string
	for _, ext := range external {
		for _, role := range roleMap[strings.ToLower(strings.TrimSpace(ext))] {
			if strings.EqualFold(role, RoleAdmin) {
				continue
			}
			if _, dup := seen[role]; dup {
				continue
			}
			seen[role] = struct{}{}
			roles = append(roles, role)
		}
	}
	sort.Strings(roles)
	return roles
}

// envOr reads name from the environment, falling back to def when unset or
// empty. Whitespace is trimmed: these values come from .env files and
// docker-compose, where a stray trailing space is easy to introduce and
// impossible to spot in an error message.
func envOr(name, def string) string {
	if v := strings.TrimSpace(os.Getenv(name)); v != "" {
		return v
	}
	return def
}

// envDurationOr reads a Go duration (e.g. "90s", "1h") from name, falling
// back to def when unset, empty, unparseable, or non-positive.
func envDurationOr(name string, def time.Duration) time.Duration {
	raw := envOr(name, "")
	if raw == "" {
		return def
	}
	d, err := time.ParseDuration(raw)
	if err != nil || d <= 0 {
		return def
	}
	return d
}

// resolveSecretRef resolves the `env:VAR` secret-reference form AGENTS.md
// mandates for anything sensitive, so an operator never has to put an LDAP
// service-account password literally into a config file that gets committed.
// A value with no recognized scheme prefix is returned unchanged — the
// existing MOVEXA_API_TOKEN / MOVEXA_JWT_SECRET wiring in internal/api reads
// a literal out of the environment, and requiring `env:` indirection for a
// value that already came from the environment would be ceremony, not
// safety. The `vault:path#key` form AGENTS.md also names is not implemented
// anywhere in the repo yet (there is no internal/secret package); it is
// rejected explicitly rather than silently treated as a literal password.
func resolveSecretRef(v string) (string, error) {
	switch {
	case strings.HasPrefix(v, "env:"):
		name := strings.TrimPrefix(v, "env:")
		got := os.Getenv(name)
		if got == "" {
			return "", fmt.Errorf("auth: secret reference %q resolves to an empty value: $%s is unset", v, name)
		}
		return got, nil
	case strings.HasPrefix(v, "vault:"):
		return "", fmt.Errorf("auth: secret reference %q uses the vault: scheme, which is not implemented yet "+
			"(no internal/secret package exists) — use env:VAR", v)
	default:
		return v, nil
	}
}

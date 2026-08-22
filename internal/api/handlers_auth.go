package api

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"os"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"

	"github.com/deziss/movexa/internal/auth"
	"github.com/deziss/movexa/internal/store"
)

// LoginRequest is the body of POST /api/v1/auth/login.
type LoginRequest struct {
	Username string `json:"username"`
	Password string `json:"password"`
}

// LoginResponse is what a successful LDAP login returns: a bearer token the
// rest of this API already knows how to verify, plus the identity and roles
// it encodes so a client can render the right UI without decoding the JWT.
type LoginResponse struct {
	Token     string    `json:"token"`
	TokenType string    `json:"token_type"`
	ExpiresAt time.Time `json:"expires_at"`
	Sub       string    `json:"sub"`
	Roles     []string  `json:"roles"`
}

// Caps on the login body. A username is what lands in the audit log on a
// failed attempt, so an uncapped one is an audit-log-stuffing primitive on
// an unauthenticated route; a password longer than this is not a password.
const (
	maxLoginBodyBytes = 4 << 10 // 4 KiB
	maxUsernameLen    = 256
	maxPasswordLen    = 1024
)

// localJWTIssuer is the `iss` claim on tokens this server mints itself,
// distinguishing them in a log or a debugger from an external IdP's tokens.
// The HMAC verification path does not check `iss` (it predates this file and
// changing it would break the dev stack's hand-rolled tokens), so this is
// informational, not a security control.
const localJWTIssuer = "movexa"

// handleLogin exchanges directory credentials for a Movexa bearer token.
//
// # Why an explicit login endpoint, and why it mints an HMAC JWT
//
// The pre-existing auth seam is bearer-token only: Auth reads exactly one
// Authorization header and there is nowhere in it for a username/password
// pair to live. Three designs were available and two are worse:
//
//   - HTTP Basic straight into Auth, doing an LDAP bind per request. Simple
//     to write, bad in practice: every single API call becomes a directory
//     round-trip (so the directory's availability becomes the API's, and its
//     bind rate becomes the API's throughput ceiling), and it puts a
//     reusable password on every request instead of a scoped, expiring
//     credential.
//   - A second token format Auth learns to verify. That means a new
//     session store, or a new signing key, and a third code path in the hot
//     verification loop for no benefit.
//   - This one: authenticate against LDAP exactly once, here, and mint one
//     of the HMAC JWTs the existing path *already accepts and already
//     verifies*. Nothing else in the API changes, there is no session state
//     to store or revoke-check, and roles arrive at RequireRole through the
//     same Principal every other caller uses.
//
// The token's roles come from LDAP group membership through the operator's
// MOVEXA_LDAP_ROLE_MAP, so this route cannot mint a role the operator did
// not grant, and by construction cannot mint "admin" (see internal/auth's
// package doc comment).
//
// This route is necessarily unauthenticated — it is where credentials are
// first presented — so it carries its own tighter rate limit
// (RateLimitLogin) than the rest of the API, and it audits both outcomes.
//
// A known and accepted limitation: a token stays valid until it expires
// (MOVEXA_LDAP_TOKEN_TTL, default 1h). Disabling an account in the
// directory does not revoke tokens already issued to it. Fixing that needs
// a revocation list or short-lived tokens plus refresh, neither of which
// exists here yet; keep the TTL short if that matters to you.
func (s *Server) handleLogin(w http.ResponseWriter, r *http.Request) {
	if s.ldap == nil {
		writeError(w, http.StatusNotImplemented,
			"LDAP login is not configured on this server (set %s)", auth.EnvLDAPURL)
		return
	}
	// Refuse before touching the directory if we could not issue a token
	// anyway: the minted token is verified by the existing HMAC path, which
	// needs MOVEXA_JWT_SECRET. Authenticating and then failing to mint would
	// burn a directory bind for nothing and leak whether the credential was
	// valid via the response timing.
	if s.jwtSecret == "" {
		writeError(w, http.StatusServiceUnavailable,
			"LDAP login is configured but MOVEXA_JWT_SECRET is not set, so no verifiable token can be issued")
		return
	}

	var req LoginRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxLoginBodyBytes)).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid login body: %v", err)
		return
	}
	if req.Username == "" || req.Password == "" {
		// Spelled out rather than folded into the 401 below: this is a
		// malformed request, not a rejected credential, and in particular an
		// absent password must never be tried against the directory — an
		// LDAP bind with an empty password succeeds on a default OpenLDAP
		// (RFC 4513 §5.1.2 unauthenticated bind). internal/auth's
		// Authenticate refuses it too; this is the outer of the two guards.
		writeError(w, http.StatusBadRequest, "username and password are both required")
		return
	}
	if len(req.Username) > maxUsernameLen || len(req.Password) > maxPasswordLen {
		writeError(w, http.StatusBadRequest, "username or password exceeds the maximum accepted length")
		return
	}

	identity, err := s.ldap.Authenticate(r.Context(), req.Username, req.Password)
	if err != nil {
		// The attempted username (never the password) is journaled so a
		// password-spray shows up in the audit trail. Actor is prefixed
		// "ldap:" rather than written bare so an unauthenticated attempt can
		// never be mistaken for a real, resolved DN in the audit log.
		//
		// A failed login has no tenant: the directory entry was never
		// resolved, so no tenant attribute was ever read. store.CrossTenant()
		// here means "no single tenant", and Server.audit files it under the
		// default tenant — see auditTenantScope for that tradeoff.
		s.auditAs(r.Context(), store.CrossTenant(), "ldap:"+req.Username, "auth.login_failed", req.Username,
			map[string]any{"provider": "ldap", "reason": reasonFor(err)})
		if auth.IsInvalidCredentials(err) {
			writeError(w, http.StatusUnauthorized, "invalid credentials")
			return
		}
		log.Printf("api: LDAP login for %q could not be completed: %v", req.Username, err)
		writeError(w, http.StatusServiceUnavailable, "directory unavailable")
		return
	}

	// The password was correct, but a token can only be minted for a REAL
	// tenant. principalFromIdentity resolves identity.TenantName (the
	// MOVEXA_LDAP_TENANT_ATTR value on the user's entry, or
	// MOVEXA_LDAP_DEFAULT_TENANT) and errors if it names nothing — which is
	// the whole point: a directory that has not been told about tenants must
	// not be able to mint a tenant-less (and therefore, if anything ever
	// mishandled it, cross-tenant) credential.
	//
	// 403, not 401: the credential WAS valid. Telling the operator that is
	// not an oracle — the caller already proved they own the password — and
	// "invalid credentials" would send them hunting the wrong bug. The
	// tenant name itself stays in the server log, not the response.
	principal, err := s.principalFromIdentity(r.Context(), identity)
	if err != nil {
		log.Printf("api: LDAP login for %q authenticated but resolved no tenant: %v", identity.Subject, err)
		s.auditAs(r.Context(), store.CrossTenant(), identity.Subject, "auth.login_failed", identity.Subject,
			map[string]any{"provider": "ldap", "reason": "tenant_unresolved"})
		writeError(w, http.StatusForbidden,
			"your directory entry does not name a known Movexa tenant; ask an operator to check %s / %s",
			auth.EnvLDAPTenantAttr, auth.EnvLDAPDefaultTenant)
		return
	}
	tenantID := *principal.TenantID
	loginScope := store.ForTenant(tenantID)

	now := time.Now()
	expiresAt := now.Add(s.ldapTokenTTL)
	roles := identity.Roles
	if roles == nil {
		roles = []string{}
	}
	// tenant_id is a mandatory claim on every token this server mints. Auth's
	// HMAC branch reads it back, and refuses a token that lacks it unless the
	// operator explicitly enabled MOVEXA_JWT_ALLOW_DEFAULT_TENANT — so a
	// token minted here is never the reason a tenant-less credential exists.
	token, err := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{
		"iss":       localJWTIssuer,
		"sub":       identity.Subject,
		"roles":     roles,
		"tenant_id": tenantID.String(),
		"iat":       now.Unix(),
		"nbf":       now.Unix(),
		"exp":       expiresAt.Unix(),
		"jti":       uuid.NewString(),
	}).SignedString([]byte(s.jwtSecret))
	if err != nil {
		log.Printf("api: sign login token for %q: %v", identity.Subject, err)
		writeError(w, http.StatusInternalServerError, "could not issue a token")
		return
	}

	s.auditAs(r.Context(), loginScope, identity.Subject, "auth.login", identity.Subject, map[string]any{
		"provider":   "ldap",
		"roles":      roles,
		"tenant_id":  tenantID.String(),
		"expires_at": expiresAt.UTC().Format(time.RFC3339),
	})
	writeJSON(w, http.StatusOK, LoginResponse{
		Token:     token,
		TokenType: "Bearer",
		ExpiresAt: expiresAt,
		Sub:       identity.Subject,
		Roles:     roles,
	})
}

// auditAs journals an operation attributed to actor, for the one case where
// the actor is not (yet) the request context's Principal: a login, where the
// identity is the *result* of the handler rather than an input to it. Plain
// audit() reads the actor out of the context, which on this unauthenticated
// route would always be "unknown".
//
// sc is passed explicitly for the same reason: the synthetic Principal below
// carries no TenantID, and inferring one from it would mean inventing a
// tenant for an event that may not have one (a failed login). Callers pass
// store.CrossTenant() for that case and let Server.audit's default-tenant
// fallback decide where it lands.
func (s *Server) auditAs(ctx context.Context, sc store.Scope, actor, action, target string, meta map[string]any) {
	s.audit(context.WithValue(ctx, principalContextKey, Principal{Sub: actor}), sc, action, target, meta)
}

// reasonFor reduces an internal/auth error to a coarse, non-oracle label for
// the audit log. Deliberately does not include err.Error(): that text can
// name the exact filter that failed to match, which is fine in the server's
// own log but not in a table a lower-privileged operator can read back over
// GET /api/v1/audit-logs.
func reasonFor(err error) string {
	switch {
	case errors.Is(err, auth.ErrInvalidCredentials):
		return "invalid_credentials"
	case errors.Is(err, auth.ErrUnavailable):
		return "provider_unavailable"
	case errors.Is(err, auth.ErrNotConfigured):
		return "not_configured"
	default:
		return "error"
	}
}

// configureIdentityProviders builds the optional OIDC/LDAP providers from the
// environment. Called once from New.
//
// Failing closed is the whole point of the error handling here: if the
// operator asked for a provider (set MOVEXA_OIDC_ISSUER / MOVEXA_LDAP_URL)
// but the configuration is unusable, the provider stays nil — every token or
// login it would have handled is refused — and the reason is logged loudly.
// New() has no error return and adding one would ripple through
// internal/cli/serve.go and cmd/movexad, so a hard startup failure is not
// available; refusing to authenticate anyone through a half-configured
// provider is the safe half of that trade.
func (s *Server) configureIdentityProviders() {
	if cfg, enabled, err := auth.OIDCConfigFromEnv(); enabled {
		verifier, buildErr := (*auth.OIDCVerifier)(nil), err
		if buildErr == nil {
			verifier, buildErr = auth.NewOIDCVerifier(cfg)
		}
		if buildErr != nil {
			log.Printf("api: OIDC is configured but unusable, OIDC tokens will be REFUSED: %v", buildErr)
		} else {
			s.oidc = verifier
			log.Printf("api: OIDC enabled for issuer %s (audience %s)", cfg.Issuer, cfg.ClientID)
		}
	}

	if cfg, enabled, err := auth.LDAPConfigFromEnv(); enabled {
		authenticator, buildErr := (*auth.LDAPAuthenticator)(nil), err
		if buildErr == nil {
			authenticator, buildErr = auth.NewLDAPAuthenticator(cfg)
		}
		if buildErr != nil {
			log.Printf("api: LDAP is configured but unusable, %s will be REFUSED: %v", loginPath, buildErr)
		} else {
			s.ldap = authenticator
			log.Printf("api: LDAP login enabled at %s against %s", loginPath, cfg.URL)
		}
	}

	if cfg, enabled, err := auth.SAMLConfigFromEnv(); enabled {
		provider, buildErr := (*auth.SAMLProvider)(nil), err
		if buildErr == nil {
			provider, buildErr = auth.NewSAMLProvider(cfg)
		}
		if buildErr != nil {
			log.Printf("api: SAML is configured but unusable, %s will be REFUSED: %v", samlACSPath, buildErr)
		} else {
			s.saml = provider
			log.Printf("api: SAML enabled for SP %s against IdP %s (ACS %s)",
				provider.EntityID(), provider.IDPEntityID(), provider.ACSURL())
		}
	}

	s.ldapTokenTTL = defaultLoginTokenTTL
	if raw := os.Getenv(EnvLoginTokenTTL); raw != "" {
		if d, err := time.ParseDuration(raw); err != nil || d <= 0 {
			log.Printf("api: ignoring %s=%q: %v", EnvLoginTokenTTL, raw, err)
		} else if d > maxLoginTokenTTL {
			log.Printf("api: clamping %s=%q to %s: tokens minted here cannot be revoked before they expire",
				EnvLoginTokenTTL, raw, maxLoginTokenTTL)
			s.ldapTokenTTL = maxLoginTokenTTL
		} else {
			s.ldapTokenTTL = d
		}
	}
}

// Login-token lifetime. Bounded on purpose: see handleLogin's note on
// revocation — a long-lived token is a long-lived hole once an account is
// disabled in the directory.
const (
	EnvLoginTokenTTL     = "MOVEXA_LOGIN_TOKEN_TTL"
	defaultLoginTokenTTL = time.Hour
	maxLoginTokenTTL     = 12 * time.Hour
	loginPath            = "POST /api/v1/auth/login"
)

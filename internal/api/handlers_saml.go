package api

import (
	"errors"
	"log"
	"net/http"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"

	"github.com/deziss/movexa/internal/auth"
	"github.com/deziss/movexa/internal/store"
)

// SAML routes and their limits.
//
// Three routes, not two, and the third is not optional. metadata and acs are
// the two halves of the SAML contract with an IdP, but an ACS that only ever
// receives responses to requests it never made can accept nothing: with
// MOVEXA_SAML_ALLOW_IDP_INITIATED off (the default, and the only setting with
// replay protection) an assertion's InResponseTo has to name an AuthnRequest
// this SP issued. samlLoginPath is where that request gets issued. Leaving it
// out would mean shipping an ACS whose only reachable outcome is 401.
const (
	samlMetadataPath = "GET /api/v1/auth/saml/metadata"
	samlLoginPath    = "GET /api/v1/auth/saml/login"
	samlACSPath      = "POST /api/v1/auth/saml/acs"

	// maxSAMLFormBytes caps the ACS request body. A SAMLResponse is
	// base64-inside-form-encoding, so this is roughly 700 KiB of assertion —
	// comfortably past any real one (internal/auth caps the decoded document
	// at 512 KiB) and small enough that an unauthenticated route cannot be
	// used to buffer megabytes per request.
	maxSAMLFormBytes = 1 << 20
)

// handleSAMLMetadata serves this SP's own SAML metadata document.
//
// Public by design, and necessarily unauthenticated: this is the document an
// operator hands their IdP (or an IdP fetches directly) to learn this
// deployment's entity ID, ACS URL and — when a key pair is configured — the
// public certificate it signs AuthnRequests with. Every value in it is
// something the IdP must know and none of it is a secret; see internal/auth's
// SAMLProvider.Metadata.
//
// It is audited, which is a slightly odd thing to say about a public GET. The
// reason it is safe to do is the same one that applies to the LDAP login
// route: an unauthenticated route that writes an audit row is an
// audit-log-stuffing primitive, so it carries the tighter per-IP limit
// (RateLimitSAML) rather than the general 100 rps one. In practice metadata is
// fetched when an operator wires up their IdP and approximately never
// afterwards, so the row count is a handful.
func (s *Server) handleSAMLMetadata(w http.ResponseWriter, r *http.Request) {
	if s.saml == nil {
		writeError(w, http.StatusNotImplemented,
			"SAML is not configured on this server (set %s)", auth.EnvSAMLEntityID)
		return
	}
	metadata, err := s.saml.Metadata()
	if err != nil {
		log.Printf("api: render SAML SP metadata: %v", err)
		s.auditSAML(r, "auth.saml_metadata_failed", map[string]any{"reason": "render_error"})
		writeError(w, http.StatusInternalServerError, "could not render SP metadata")
		return
	}
	s.auditSAML(r, "auth.saml_metadata", map[string]any{"entity_id": s.saml.EntityID()})
	// application/xml rather than the registered application/samlmetadata+xml:
	// several IdP metadata importers reject the registered type and none
	// rejects this one.
	w.Header().Set("Content-Type", "application/xml; charset=utf-8")
	w.Header().Set("Cache-Control", "public, max-age=3600")
	w.WriteHeader(http.StatusOK)
	if _, err := w.Write(metadata); err != nil {
		log.Printf("api: write SAML SP metadata: %v", err)
	}
}

// handleSAMLLogin starts an SP-initiated login by redirecting the browser to
// the IdP with a freshly minted AuthnRequest, remembering that request's ID so
// the ACS can check the eventual response against it.
//
// 303 rather than 302: the answer to a GET here is "go somewhere else", and
// 303 says exactly that without inviting a client to re-issue the method.
func (s *Server) handleSAMLLogin(w http.ResponseWriter, r *http.Request) {
	if s.saml == nil {
		writeError(w, http.StatusNotImplemented,
			"SAML is not configured on this server (set %s)", auth.EnvSAMLEntityID)
		return
	}
	// Refuse before involving the IdP if we could not issue a token at the end
	// of the flow anyway — the same reasoning as handleLogin's pre-check, so a
	// user is not bounced through a whole SSO round trip only to be told the
	// server cannot mint anything.
	if s.jwtSecret == "" {
		writeError(w, http.StatusServiceUnavailable,
			"SAML is configured but MOVEXA_JWT_SECRET is not set, so no verifiable token could be issued")
		return
	}

	// RelayState is caller-supplied data the IdP echoes back untouched. Two
	// things keep it harmless here: nothing is ever redirected to it (so this
	// is not an open redirect), and internal/auth restricts it to unreserved
	// URL characters before interpolating it — see validateRelayState for why
	// that one is load-bearing rather than cosmetic.
	relayState := r.URL.Query().Get("relay_state")

	redirectURL, requestID, err := s.saml.AuthnRequestURL(relayState)
	if err != nil {
		// A rejected relay state is the caller's mistake, not an outage, and
		// it must not be reported as one. auth.ErrNotConfigured (no
		// HTTP-Redirect SSO endpoint in the IdP metadata) is the operator's.
		if !errors.Is(err, auth.ErrNotConfigured) {
			writeError(w, http.StatusBadRequest, "invalid relay_state")
			return
		}
		log.Printf("api: build SAML AuthnRequest: %v", err)
		s.auditSAML(r, "auth.saml_login_failed", map[string]any{"reason": reasonFor(err)})
		writeError(w, http.StatusServiceUnavailable, "could not build a SAML authentication request")
		return
	}
	s.auditSAML(r, "auth.saml_authn_request", map[string]any{
		"request_id": requestID,
		"idp":        s.saml.IDPEntityID(),
	})
	http.Redirect(w, r, redirectURL, http.StatusSeeOther)
}

// handleSAMLACS is the Assertion Consumer Service: the IdP POSTs a signed
// SAMLResponse here, and a verified one is exchanged for a Movexa bearer
// token.
//
// # Why it mints an HMAC JWT, exactly like the LDAP login route
//
// Same reasoning as handlers_auth.go's handleLogin, and deliberately the same
// mechanism: the token this route issues is one of the HS256 JWTs
// middleware.go's Auth already accepts and already verifies against
// MOVEXA_JWT_SECRET, carrying the same mandatory tenant_id claim. Nothing else
// in the API changes, there is no session store, and roles reach RequireRole
// through the same Principal every other caller uses. A SAML assertion is a
// one-shot login event rather than a bearer credential the API could re-verify
// per request, so exchanging it once here is the only shape that works.
//
// The token's roles come from the assertion's AttributeStatement through
// MOVEXA_SAML_ROLE_MAP, so this route cannot mint a role the operator did not
// grant and — by construction, see internal/auth's package doc comment —
// cannot mint "admin". Its tenant comes through principalFromIdentity, which
// resolves a tenant NAME against the tenants table and refuses the login if it
// resolves to nothing, so this route cannot mint a cross-tenant (nil-tenant)
// principal either.
//
// # Necessarily unauthenticated, and what stands in for authentication
//
// This is where identity is first established, so there is no bearer token to
// check. What guards it instead: a tight per-IP rate limit (RateLimitSAML), a
// body size cap, and internal/auth's verification — an XML-DSig signature
// against the operator-configured IdP certificate, restricted to SHA-256 or
// better, a mandatory audience and bearer-confirmation binding to this SP, and
// single-use InResponseTo matching so a captured SAMLResponse cannot be
// replayed.
//
// # What is never written down
//
// The raw SAMLResponse is a credential for its validity window: whoever holds
// those bytes can present them here. It therefore never reaches a log line or
// an audit row — not the base64, not the decoded XML, not an excerpt. The
// audit row carries the verified subject (on success) or a coarse reason label
// (on failure), and nothing read out of the document before verification.
func (s *Server) handleSAMLACS(w http.ResponseWriter, r *http.Request) {
	if s.saml == nil {
		writeError(w, http.StatusNotImplemented,
			"SAML is not configured on this server (set %s)", auth.EnvSAMLEntityID)
		return
	}
	if s.jwtSecret == "" {
		writeError(w, http.StatusServiceUnavailable,
			"SAML is configured but MOVEXA_JWT_SECRET is not set, so no verifiable token can be issued")
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, maxSAMLFormBytes)
	if err := r.ParseForm(); err != nil {
		// The parse error text can quote the body, so it is not echoed back.
		s.auditSAML(r, "auth.login_failed", map[string]any{"provider": "saml", "reason": "malformed_form"})
		writeError(w, http.StatusBadRequest, "malformed SAML POST body")
		return
	}
	encoded := r.PostFormValue("SAMLResponse")
	if encoded == "" {
		s.auditSAML(r, "auth.login_failed", map[string]any{"provider": "saml", "reason": "missing_response"})
		writeError(w, http.StatusBadRequest, "SAMLResponse form field is required")
		return
	}

	identity, err := s.saml.Verify(encoded)
	if err != nil {
		// Logged for the operator, collapsed for the caller. internal/auth
		// guarantees this error does not embed the response document — see
		// SAMLProvider.Verify and samlDetail.
		log.Printf("api: SAML assertion rejected: %v", err)
		s.auditSAML(r, "auth.login_failed", map[string]any{"provider": "saml", "reason": reasonFor(err)})
		writeError(w, http.StatusUnauthorized, "invalid SAML assertion")
		return
	}

	principal, err := s.principalFromIdentity(r.Context(), identity)
	if err != nil {
		log.Printf("api: SAML login for %q verified but resolved no tenant: %v", identity.Subject, err)
		s.auditAs(r.Context(), store.CrossTenant(), identity.Subject, "auth.login_failed", identity.Subject,
			map[string]any{"provider": "saml", "reason": "tenant_unresolved"})
		writeError(w, http.StatusForbidden,
			"the assertion does not name a known Movexa tenant; ask an operator to check %s / %s",
			auth.EnvSAMLTenantAttr, auth.EnvSAMLDefaultTenant)
		return
	}
	tenantID := *principal.TenantID
	loginScope := store.ForTenant(tenantID)

	now := time.Now()
	expiresAt := now.Add(s.ldapTokenTTL)
	roles := principal.Roles
	if roles == nil {
		roles = []string{}
	}
	// Same claim set handleLogin mints, tenant_id included: Auth's HMAC branch
	// reads that claim back and refuses a token without it unless the operator
	// explicitly enabled MOVEXA_JWT_ALLOW_DEFAULT_TENANT, so a token minted
	// here is never the reason a tenant-less credential exists.
	token, err := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{
		"iss":          localJWTIssuer,
		"sub":          identity.Subject,
		"roles":        roles,
		jwtTenantClaim: tenantID.String(),
		"iat":          now.Unix(),
		"nbf":          now.Unix(),
		"exp":          expiresAt.Unix(),
		"jti":          uuid.NewString(),
	}).SignedString([]byte(s.jwtSecret))
	if err != nil {
		log.Printf("api: sign SAML session token for %q: %v", identity.Subject, err)
		writeError(w, http.StatusInternalServerError, "could not issue a token")
		return
	}

	s.auditAs(r.Context(), loginScope, identity.Subject, "auth.login", identity.Subject, map[string]any{
		"provider":   "saml",
		"idp":        s.saml.IDPEntityID(),
		"roles":      roles,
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

// auditSAML journals a SAML-route event that happened before any identity was
// established.
//
// The actor is a fixed "saml:unauthenticated" rather than anything read out of
// the request: on these routes there is no authenticated principal, and every
// candidate identifier (the assertion's NameID, the RelayState, a header) is
// attacker-supplied and unverified at the point of failure. Writing one of
// those into the actor column would produce an audit row that looks like an
// identity claim and is not one. The target is the configured IdP entity ID,
// which is operator-supplied and stable, so one deployment's IdP can be
// filtered in the log without trusting anything from the wire.
//
// The scope is CrossTenant because there is no tenant yet either — which
// auditTenantScope resolves to the server's default tenant, with the tradeoff
// its own doc comment describes.
func (s *Server) auditSAML(r *http.Request, action string, meta map[string]any) {
	target := "saml"
	if s.saml != nil {
		target = s.saml.IDPEntityID()
	}
	s.auditAs(r.Context(), store.CrossTenant(), "saml:unauthenticated", action, target, meta)
}

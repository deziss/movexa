package auth

import (
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

// OIDCVerifier verifies OpenID Connect ID tokens signed asymmetrically by a
// real identity provider (Keycloak, Auth0, Okta, Entra, Google) and maps
// their claims onto an Identity.
//
// # Why this exists at all
//
// internal/api's pre-existing JWT path hard-rejects anything that is not
// HMAC and verifies it against MOVEXA_JWT_SECRET. That path is fine for
// Movexa's own locally-minted tokens (the dev stack and the LDAP login
// endpoint use it) but it cannot accept a token from any actual IdP: IdPs
// sign ID tokens with RS256/ES256 using a private key whose public half is
// published at a JWKS endpoint and rotated on the provider's schedule, and
// no IdP will share a symmetric secret with a relying party. So before this
// type existed, "OIDC support" was structurally impossible, not merely
// unconfigured.
//
// # Algorithm confusion
//
// The reason the two paths stay strictly separate rather than merging into
// one keyfunc: if a verifier will accept either an HMAC or an asymmetric
// algorithm and picks the key by looking at the token's own `alg` header,
// an attacker takes the *public* key from the JWKS (which is public by
// definition), signs a token of their choosing with HS256 using those bytes
// as the HMAC secret, and the verifier — asked for "the key for kid X" —
// hands back the same public key and validates it. That is the classic
// alg-confusion attack. This verifier therefore (a) allow-lists only
// asymmetric algorithms via jwt.WithValidMethods, and (b) re-checks the
// concrete signing method inside the keyfunc before returning a key, so the
// guarantee survives someone later editing the allow-list without reading
// this comment.
type OIDCVerifier struct {
	cfg OIDCConfig
	hc  *http.Client
	now func() time.Time

	// mu guards every field below and is held across the JWKS HTTP fetch on
	// purpose: it makes concurrent verifications of tokens with the same
	// unknown kid collapse into a single in-flight request (poor-man's
	// single-flight) instead of a thundering herd against the IdP.
	mu sync.Mutex
	// jwksURI is the discovered (or explicitly configured) JWKS endpoint.
	jwksURI string
	// keys is the parsed JWKS, keyed by `kid`.
	keys map[string]crypto.PublicKey
	// refreshAllowedAt is the earliest time another JWKS fetch may happen.
	// See keyFor: this is the bound that stops an unknown-kid token from
	// being a DoS amplifier pointed at the IdP.
	refreshAllowedAt time.Time
}

// OIDCConfig is the operator-supplied OIDC configuration. Build it from the
// environment with OIDCConfigFromEnv.
type OIDCConfig struct {
	// Issuer is the provider's issuer URL, e.g.
	// "https://keycloak.example.com/realms/movexa". Compared for exact
	// equality against the token's `iss` claim and against the `issuer`
	// field of the discovery document.
	Issuer string

	// ClientID is the audience this deployment accepts. A token whose `aud`
	// does not contain it is rejected — without this check any token the IdP
	// ever issued, for any application in the same realm, would be accepted
	// here.
	ClientID string

	// JWKSURI, when set, skips discovery entirely. Useful for providers whose
	// discovery document is behind a different host/path than the issuer, or
	// is unreachable from inside a private network while the JWKS mirror is.
	JWKSURI string

	// TenantClaim is a dot-separated path (same syntax as RolesClaim) to the
	// claim naming the caller's Movexa TENANT. Defaults to "tenant_id".
	//
	// A token whose TenantClaim is absent, empty, or not a string is
	// REJECTED by internal/api rather than treated as "no tenant": an IdP
	// that has not been configured to emit this claim must not be able to
	// hand out cross-tenant access by omission. See Identity.TenantName.
	TenantClaim string

	// RolesClaim is a dot-separated path to the claim holding the caller's
	// groups/roles. Providers disagree: Auth0/Okta commonly use a top-level
	// "roles" or "groups", Keycloak nests them under
	// "realm_access.roles" (and client roles deeper still). Both a
	// top-level array and one level (or more) of nesting are supported.
	// Defaults to "roles".
	RolesClaim string

	// RoleMap is the external-group-to-Movexa-role mapping from
	// ParseRoleMap. An empty map means the token authenticates but grants no
	// roles, i.e. read-only access.
	RoleMap map[string][]string

	// ClockSkew is the leeway applied to exp/nbf/iat. Small on purpose: it
	// extends the usable lifetime of a token past its stated expiry by
	// exactly this much.
	ClockSkew time.Duration

	// JWKSMinRefresh is the minimum interval between JWKS fetches after the
	// first successful one. See keyFor.
	JWKSMinRefresh time.Duration

	// HTTPTimeout bounds each discovery/JWKS request.
	HTTPTimeout time.Duration
}

// Environment variables this provider reads. Named to match the existing
// MOVEXA_* convention (see .env.example's MOVEXA_API_TOKEN / MOVEXA_JWT_SECRET).
const (
	EnvOIDCIssuer         = "MOVEXA_OIDC_ISSUER"
	EnvOIDCClientID       = "MOVEXA_OIDC_CLIENT_ID"
	EnvOIDCJWKSURI        = "MOVEXA_OIDC_JWKS_URI"
	EnvOIDCRolesClaim     = "MOVEXA_OIDC_ROLES_CLAIM"
	EnvOIDCTenantClaim    = "MOVEXA_OIDC_TENANT_CLAIM"
	EnvOIDCRoleMap        = "MOVEXA_OIDC_ROLE_MAP"
	EnvOIDCClockSkew      = "MOVEXA_OIDC_CLOCK_SKEW"
	EnvOIDCJWKSMinRefresh = "MOVEXA_OIDC_JWKS_MIN_REFRESH"
)

// Defaults. defaultClockSkew is deliberately smaller than the 5 minutes some
// libraries use: this is a private orchestration API whose clients are
// servers with NTP, not phones.
const (
	defaultClockSkew      = 60 * time.Second
	defaultJWKSMinRefresh = 60 * time.Second
	defaultOIDCTimeout    = 10 * time.Second
	defaultRolesClaim     = "roles"
	defaultTenantClaim    = "tenant_id"

	// maxJWKSBytes caps the JWKS/discovery response we will read. A
	// compromised or merely broken IdP endpoint streaming gigabytes must not
	// be able to OOM the API server.
	maxJWKSBytes = 1 << 20 // 1 MiB
	// maxJWKSKeys caps how many keys we will keep from one document.
	maxJWKSKeys = 32
	// minRSABits rejects an RSA key too small to be worth verifying against.
	minRSABits = 2048
)

// oidcSigningMethods is the allow-list of acceptable `alg` values: the
// asymmetric families only. Notably absent, and absent on purpose:
//   - "none" (RFC 7519's unsecured JWS — an attacker-controlled token with
//     no signature at all)
//   - HS256/384/512 (see the OIDCVerifier doc comment on alg confusion)
//
// EdDSA is omitted because parseJWK does not build Ed25519 keys from a JWK
// (kty "OKP"); adding it would mean adding both halves together, and no
// mainstream IdP defaults to it today.
var oidcSigningMethods = []string{
	"RS256", "RS384", "RS512",
	"PS256", "PS384", "PS512",
	"ES256", "ES384", "ES512",
}

// OIDCConfigFromEnv builds an OIDCConfig from the environment. enabled
// reports whether the operator asked for OIDC at all (MOVEXA_OIDC_ISSUER
// set); err is non-nil when they asked for it but the configuration is
// unusable — callers must fail closed on err (refuse OIDC tokens) rather
// than fall back to a permissive default.
func OIDCConfigFromEnv() (cfg OIDCConfig, enabled bool, err error) {
	issuer := envOr(EnvOIDCIssuer, "")
	if issuer == "" {
		return OIDCConfig{}, false, nil
	}
	cfg = OIDCConfig{
		Issuer:         strings.TrimRight(issuer, "/"),
		ClientID:       envOr(EnvOIDCClientID, ""),
		JWKSURI:        envOr(EnvOIDCJWKSURI, ""),
		RolesClaim:     envOr(EnvOIDCRolesClaim, defaultRolesClaim),
		TenantClaim:    envOr(EnvOIDCTenantClaim, defaultTenantClaim),
		ClockSkew:      envDurationOr(EnvOIDCClockSkew, defaultClockSkew),
		JWKSMinRefresh: envDurationOr(EnvOIDCJWKSMinRefresh, defaultJWKSMinRefresh),
		HTTPTimeout:    defaultOIDCTimeout,
	}
	if cfg.ClientID == "" {
		return OIDCConfig{}, true, fmt.Errorf("auth: %s is set but %s is not: without a configured audience "+
			"every token the issuer ever minted, for every application in its realm, would be accepted here",
			EnvOIDCIssuer, EnvOIDCClientID)
	}
	if cfg.RoleMap, err = ParseRoleMap(envOr(EnvOIDCRoleMap, "")); err != nil {
		return OIDCConfig{}, true, err
	}
	return cfg, true, nil
}

// NewOIDCVerifier validates cfg and returns a verifier. The JWKS is fetched
// lazily on first use rather than here, so a temporarily unreachable IdP
// delays the first federated login instead of preventing the API server from
// starting at all.
func NewOIDCVerifier(cfg OIDCConfig) (*OIDCVerifier, error) {
	if cfg.Issuer == "" {
		return nil, fmt.Errorf("auth: OIDC issuer is required")
	}
	if cfg.ClientID == "" {
		return nil, fmt.Errorf("auth: OIDC client ID (audience) is required")
	}
	if u, err := url.Parse(cfg.Issuer); err != nil || u.Scheme == "" || u.Host == "" {
		return nil, fmt.Errorf("auth: OIDC issuer %q is not an absolute URL", cfg.Issuer)
	}
	if cfg.RolesClaim == "" {
		cfg.RolesClaim = defaultRolesClaim
	}
	if cfg.TenantClaim == "" {
		cfg.TenantClaim = defaultTenantClaim
	}
	if cfg.ClockSkew <= 0 {
		cfg.ClockSkew = defaultClockSkew
	}
	if cfg.JWKSMinRefresh <= 0 {
		cfg.JWKSMinRefresh = defaultJWKSMinRefresh
	}
	if cfg.HTTPTimeout <= 0 {
		cfg.HTTPTimeout = defaultOIDCTimeout
	}
	return &OIDCVerifier{
		cfg:     cfg,
		hc:      &http.Client{Timeout: cfg.HTTPTimeout},
		now:     time.Now,
		jwksURI: cfg.JWKSURI,
		keys:    map[string]crypto.PublicKey{},
	}, nil
}

// Issuer reports the configured issuer — for log lines and /healthz-style
// introspection, not for verification decisions.
func (v *OIDCVerifier) Issuer() string { return v.cfg.Issuer }

// Verify parses and validates rawToken as an ID token from the configured
// issuer, returning the mapped Identity.
//
// Checks performed, all of them mandatory:
//   - `alg` is in oidcSigningMethods (asymmetric only; not "none", not HMAC)
//   - signature verifies against the JWKS key named by the token's `kid`
//   - `iss` equals the configured issuer exactly
//   - `aud` contains the configured client ID
//   - `exp` is present and in the future, `nbf`/`iat` are not in the future
//     (all within ClockSkew)
//   - `sub` is non-empty
//
// The configured TenantClaim is read into Identity.TenantName but is NOT
// checked here (this package has no database to check it against);
// internal/api resolves it and rejects the token if it names no real tenant.
//
// Every failure collapses to ErrInvalidCredentials (wrapped with detail for
// the server's own log) except a JWKS fetch failure, which is
// ErrUnavailable: the caller's token may well be fine and a 503 is the
// honest answer.
func (v *OIDCVerifier) Verify(ctx context.Context, rawToken string) (Identity, error) {
	parser := jwt.NewParser(
		jwt.WithValidMethods(oidcSigningMethods),
		jwt.WithIssuer(v.cfg.Issuer),
		jwt.WithAudience(v.cfg.ClientID),
		jwt.WithLeeway(v.cfg.ClockSkew),
		jwt.WithExpirationRequired(),
		jwt.WithIssuedAt(),
		jwt.WithTimeFunc(v.now),
	)

	var fetchErr error
	claims := jwt.MapClaims{}
	_, err := parser.ParseWithClaims(rawToken, claims, func(t *jwt.Token) (any, error) {
		// Belt and braces behind jwt.WithValidMethods above: refuse outright
		// to hand a key to an HMAC or unsecured token, so a JWKS public key
		// can never be used as an HMAC secret even if the allow-list above
		// is widened by mistake later.
		if _, isHMAC := t.Method.(*jwt.SigningMethodHMAC); isHMAC {
			return nil, fmt.Errorf("HMAC signing method %q is not accepted on the OIDC path", t.Method.Alg())
		}
		// jwt.SigningMethodNone's type is unexported, so this compares the
		// singleton and the alg string rather than type-switching.
		if t.Method == jwt.SigningMethodNone || strings.EqualFold(t.Method.Alg(), "none") {
			return nil, errors.New(`unsecured token (alg "none") is never accepted`)
		}
		kid, _ := t.Header["kid"].(string)
		if kid == "" {
			return nil, errors.New("token header has no kid")
		}
		key, err := v.keyFor(ctx, kid)
		if err != nil {
			if errors.Is(err, ErrUnavailable) {
				fetchErr = err
			}
			return nil, err
		}
		return key, nil
	})
	if err != nil {
		if fetchErr != nil {
			return Identity{}, fmt.Errorf("%w: %v", ErrUnavailable, err)
		}
		return Identity{}, fmt.Errorf("%w: %v", ErrInvalidCredentials, err)
	}

	sub, _ := claims["sub"].(string)
	if sub == "" {
		return Identity{}, fmt.Errorf("%w: token has no sub claim", ErrInvalidCredentials)
	}
	// The tenant claim is read but NOT validated here: this package cannot
	// tell a real tenant name from a made-up one without a database. It is
	// reported as-is, and internal/api rejects the token if it does not
	// resolve to a real tenant. Taking the first value keeps the
	// multi-valued/single-valued claim shapes claimStrings already handles
	// working; a token carrying several tenants is ambiguous and internal/api
	// would have to pick anyway, so picking the first here is the same
	// decision made once.
	var tenantName string
	if vals := claimStrings(claims, v.cfg.TenantClaim); len(vals) > 0 {
		tenantName = strings.TrimSpace(vals[0])
	}
	return Identity{
		Subject:    sub,
		Roles:      applyRoleMap(claimStrings(claims, v.cfg.RolesClaim), v.cfg.RoleMap),
		TenantName: tenantName,
	}, nil
}

// keyFor returns the public key for kid, fetching the JWKS if needed.
//
// # The refresh bound
//
// Key rotation means a kid we have never seen is a normal, expected event,
// so an unknown kid has to be able to trigger a refetch. But "unknown kid
// triggers a fetch" is also a free amplifier: a token header is
// attacker-controlled and unauthenticated, so anyone who can reach this API
// could turn one cheap HTTP request into one JWKS request against the
// operator's IdP, at whatever rate they like — and take the IdP (or the
// operator's rate limit budget with it) down for everyone.
//
// The bound is a single timestamp: after any fetch attempt, no further fetch
// happens until refreshAllowedAt, and an unknown kid inside that window is
// rejected without touching the network. So the worst case is one JWKS
// request per JWKSMinRefresh per API process regardless of traffic, and the
// cost of the bound is that a token signed by a brand-new key can be
// rejected for up to JWKSMinRefresh after a rotation. That is the right
// trade: clients retry, and IdPs publish new keys well before they start
// signing with them precisely so relying parties can catch up.
func (v *OIDCVerifier) keyFor(ctx context.Context, kid string) (crypto.PublicKey, error) {
	v.mu.Lock()
	defer v.mu.Unlock()

	if key, ok := v.keys[kid]; ok {
		return key, nil
	}
	if v.now().Before(v.refreshAllowedAt) {
		if len(v.keys) == 0 {
			// The window is closed and we have never successfully loaded a key
			// set, so the last attempt failed. That is an availability
			// problem, not a bad token: report it as one so the caller answers
			// 503 and the operator looks at their IdP rather than at the
			// client's credential.
			return nil, fmt.Errorf("%w: no JWKS has been loaded yet and the retry window is closed until %s",
				ErrUnavailable, v.refreshAllowedAt.UTC().Format(time.RFC3339))
		}
		return nil, fmt.Errorf("unknown key id %q and the JWKS refresh window is closed until %s",
			kid, v.refreshAllowedAt.UTC().Format(time.RFC3339))
	}
	// The window advances *before* the attempt, not after a success: a
	// persistently broken IdP endpoint must not be retried on every request.
	// The cost is that a failure at cold start blocks OIDC for one window;
	// failing closed and quietly is the right side of that trade.
	v.refreshAllowedAt = v.now().Add(v.cfg.JWKSMinRefresh)
	if err := v.refreshLocked(ctx); err != nil {
		return nil, err
	}
	if key, ok := v.keys[kid]; ok {
		return key, nil
	}
	return nil, fmt.Errorf("unknown key id %q: not present in the issuer's JWKS", kid)
}

// refreshLocked re-reads the JWKS (discovering its URI first if necessary).
// Caller must hold v.mu. On success it replaces the key set wholesale rather
// than merging, so a key the IdP has retired stops being accepted here too.
func (v *OIDCVerifier) refreshLocked(ctx context.Context) error {
	if v.jwksURI == "" {
		uri, err := v.discoverJWKSURI(ctx)
		if err != nil {
			return err
		}
		v.jwksURI = uri
	}

	var doc struct {
		Keys []json.RawMessage `json:"keys"`
	}
	if err := v.getJSON(ctx, v.jwksURI, &doc); err != nil {
		return fmt.Errorf("%w: fetch JWKS %s: %v", ErrUnavailable, v.jwksURI, err)
	}
	if len(doc.Keys) == 0 {
		return fmt.Errorf("%w: JWKS at %s contains no keys", ErrUnavailable, v.jwksURI)
	}
	if len(doc.Keys) > maxJWKSKeys {
		doc.Keys = doc.Keys[:maxJWKSKeys]
	}

	keys := map[string]crypto.PublicKey{}
	for _, raw := range doc.Keys {
		kid, key, err := parseJWK(raw)
		if err != nil || kid == "" {
			// One unsupported or malformed key (an `enc` key, an Ed25519 key,
			// a future kty) must not invalidate the whole document — the
			// usable keys alongside it still work.
			continue
		}
		keys[kid] = key
	}
	if len(keys) == 0 {
		return fmt.Errorf("%w: JWKS at %s has no usable RSA/EC signing keys", ErrUnavailable, v.jwksURI)
	}
	v.keys = keys
	return nil
}

// discoverJWKSURI reads <issuer>/.well-known/openid-configuration and
// returns its jwks_uri. The document's own `issuer` field is checked against
// the configured issuer: a discovery document that names a different issuer
// is either a misconfiguration or a redirect somewhere hostile, and in
// either case its jwks_uri must not be trusted.
func (v *OIDCVerifier) discoverJWKSURI(ctx context.Context) (string, error) {
	discoveryURL := v.cfg.Issuer + "/.well-known/openid-configuration"
	var doc struct {
		Issuer  string `json:"issuer"`
		JWKSURI string `json:"jwks_uri"`
	}
	if err := v.getJSON(ctx, discoveryURL, &doc); err != nil {
		return "", fmt.Errorf("%w: OIDC discovery %s: %v", ErrUnavailable, discoveryURL, err)
	}
	if strings.TrimRight(doc.Issuer, "/") != v.cfg.Issuer {
		return "", fmt.Errorf("%w: discovery document at %s declares issuer %q, want %q",
			ErrUnavailable, discoveryURL, doc.Issuer, v.cfg.Issuer)
	}
	if doc.JWKSURI == "" {
		return "", fmt.Errorf("%w: discovery document at %s has no jwks_uri", ErrUnavailable, discoveryURL)
	}
	if u, err := url.Parse(doc.JWKSURI); err != nil || u.Scheme == "" || u.Host == "" {
		return "", fmt.Errorf("%w: discovery document at %s has a non-absolute jwks_uri %q",
			ErrUnavailable, discoveryURL, doc.JWKSURI)
	}
	return doc.JWKSURI, nil
}

// getJSON GETs rawURL and decodes at most maxJWKSBytes of it into out.
func (v *OIDCVerifier) getJSON(ctx context.Context, rawURL string, out any) error {
	ctx, cancel := context.WithTimeout(ctx, v.cfg.HTTPTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "application/json")
	resp, err := v.hc.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("status %d", resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxJWKSBytes))
	if err != nil {
		return err
	}
	return json.Unmarshal(body, out)
}

// parseJWK converts one JWK object into a crypto.PublicKey.
//
// Only RSA and EC signing keys are built; `use: "enc"` keys and any other
// kty are reported as unsupported so refreshLocked can skip them. Written
// against encoding/json + math/big + crypto/{rsa,ecdsa} rather than pulling
// in a JOSE/JWKS library: this is the entire surface Movexa needs, a JWK is
// two base64url integers for RSA and two for EC, and golang-jwt/jwt/v5 is
// already a direct dependency for the parsing/validation half.
func parseJWK(raw json.RawMessage) (kid string, key crypto.PublicKey, err error) {
	var jwk struct {
		Kty string `json:"kty"`
		Kid string `json:"kid"`
		Use string `json:"use"`
		Alg string `json:"alg"`
		N   string `json:"n"`
		E   string `json:"e"`
		Crv string `json:"crv"`
		X   string `json:"x"`
		Y   string `json:"y"`
	}
	if err := json.Unmarshal(raw, &jwk); err != nil {
		return "", nil, err
	}
	if jwk.Use != "" && jwk.Use != "sig" {
		return "", nil, fmt.Errorf("jwk %q has use=%q, not a signing key", jwk.Kid, jwk.Use)
	}
	switch jwk.Kty {
	case "RSA":
		n, err := b64uInt(jwk.N)
		if err != nil {
			return "", nil, fmt.Errorf("jwk %q: n: %w", jwk.Kid, err)
		}
		e, err := b64uInt(jwk.E)
		if err != nil {
			return "", nil, fmt.Errorf("jwk %q: e: %w", jwk.Kid, err)
		}
		if n.BitLen() < minRSABits {
			return "", nil, fmt.Errorf("jwk %q: %d-bit RSA modulus is below the %d-bit minimum",
				jwk.Kid, n.BitLen(), minRSABits)
		}
		if !e.IsInt64() || e.Int64() < 3 {
			return "", nil, fmt.Errorf("jwk %q: implausible RSA exponent", jwk.Kid)
		}
		return jwk.Kid, &rsa.PublicKey{N: n, E: int(e.Int64())}, nil
	case "EC":
		var curve elliptic.Curve
		switch jwk.Crv {
		case "P-256":
			curve = elliptic.P256()
		case "P-384":
			curve = elliptic.P384()
		case "P-521":
			curve = elliptic.P521()
		default:
			return "", nil, fmt.Errorf("jwk %q: unsupported curve %q", jwk.Kid, jwk.Crv)
		}
		x, err := b64uInt(jwk.X)
		if err != nil {
			return "", nil, fmt.Errorf("jwk %q: x: %w", jwk.Kid, err)
		}
		y, err := b64uInt(jwk.Y)
		if err != nil {
			return "", nil, fmt.Errorf("jwk %q: y: %w", jwk.Kid, err)
		}
		if !curve.IsOnCurve(x, y) {
			return "", nil, fmt.Errorf("jwk %q: point is not on curve %s", jwk.Kid, jwk.Crv)
		}
		return jwk.Kid, &ecdsa.PublicKey{Curve: curve, X: x, Y: y}, nil
	default:
		return "", nil, fmt.Errorf("jwk %q: unsupported kty %q", jwk.Kid, jwk.Kty)
	}
}

// b64uInt decodes a JWK's unpadded base64url big-endian integer.
func b64uInt(s string) (*big.Int, error) {
	if s == "" {
		return nil, errors.New("empty value")
	}
	b, err := base64.RawURLEncoding.DecodeString(strings.TrimRight(s, "="))
	if err != nil {
		return nil, err
	}
	return new(big.Int).SetBytes(b), nil
}

// claimStrings reads a dot-separated claim path out of claims and returns it
// as a string slice, tolerating the three shapes IdPs actually emit:
//
//	"roles": ["a","b"]                 (Auth0, Okta, generic)
//	"realm_access": {"roles": [...]}    (Keycloak realm roles — nested)
//	"groups": "a"                       (a lone value, not an array)
//
// A path component that is missing, or a leaf of any other type, yields no
// roles rather than an error: a token from a user who happens to be in no
// groups is a perfectly valid token, it just maps to no roles.
func claimStrings(claims jwt.MapClaims, path string) []string {
	var cursor any = map[string]any(claims)
	for _, part := range strings.Split(path, ".") {
		m, ok := cursor.(map[string]any)
		if !ok {
			return nil
		}
		cursor, ok = m[part]
		if !ok {
			return nil
		}
	}
	switch leaf := cursor.(type) {
	case []any:
		out := make([]string, 0, len(leaf))
		for _, item := range leaf {
			if s, ok := item.(string); ok && s != "" {
				out = append(out, s)
			}
		}
		return out
	case []string:
		return leaf
	case string:
		if leaf == "" {
			return nil
		}
		return []string{leaf}
	default:
		return nil
	}
}

package auth

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

// ---------------------------------------------------------------------------
// A fake IdP.
//
// Everything here exists so these tests need no Keycloak, no network and no
// credentials: an httptest.Server serves a real OIDC discovery document and a
// real JWKS built from keys generated in-process, and tokens are minted with
// golang-jwt — the same library the verifier uses, so a passing test proves
// interop with the wire format rather than with a mock.
// ---------------------------------------------------------------------------

const (
	testKidRSA = "rsa-1"
	testKidEC  = "ec-1"
	testAud    = "movexa-api"
)

// Key generation is the slow part of these tests (RSA-2048 under -race), so
// the pair is generated once for the whole package rather than per test.
var testKeys = sync.OnceValues(func() (*rsa.PrivateKey, *ecdsa.PrivateKey) {
	rsaKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		panic(err)
	}
	ecKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		panic(err)
	}
	return rsaKey, ecKey
})

type fakeIdP struct {
	server *httptest.Server
	issuer string
	rsaKey *rsa.PrivateKey
	ecKey  *ecdsa.PrivateKey

	discoveryHits atomic.Int64
	jwksHits      atomic.Int64

	// jwksBody, when non-nil, replaces the generated JWKS — used to test what
	// happens when the document is unusable.
	jwksBody []byte
	// issuerOverride, when non-empty, is what the discovery document claims
	// its issuer is — used to test the mismatch guard.
	issuerOverride string
}

func newFakeIdP(t *testing.T) *fakeIdP {
	t.Helper()
	rsaKey, ecKey := testKeys()
	idp := &fakeIdP{rsaKey: rsaKey, ecKey: ecKey}

	mux := http.NewServeMux()
	mux.HandleFunc("/.well-known/openid-configuration", func(w http.ResponseWriter, _ *http.Request) {
		idp.discoveryHits.Add(1)
		issuer := idp.issuer
		if idp.issuerOverride != "" {
			issuer = idp.issuerOverride
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"issuer":   issuer,
			"jwks_uri": idp.issuer + "/jwks",
		})
	})
	mux.HandleFunc("/jwks", func(w http.ResponseWriter, _ *http.Request) {
		idp.jwksHits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		if idp.jwksBody != nil {
			_, _ = w.Write(idp.jwksBody)
			return
		}
		_, _ = w.Write(idp.jwks())
	})

	idp.server = httptest.NewServer(mux)
	idp.issuer = idp.server.URL
	t.Cleanup(idp.server.Close)
	return idp
}

// jwks renders the fake IdP's key set in the wire format a real provider uses:
// unpadded base64url integers, one `kid` per key.
func (i *fakeIdP) jwks() []byte {
	b64 := base64.RawURLEncoding.EncodeToString
	doc := map[string]any{"keys": []any{
		map[string]any{
			"kty": "RSA", "kid": testKidRSA, "use": "sig", "alg": "RS256",
			"n": b64(i.rsaKey.N.Bytes()),
			"e": b64(bigEndian(i.rsaKey.E)),
		},
		map[string]any{
			"kty": "EC", "kid": testKidEC, "use": "sig", "alg": "ES256", "crv": "P-256",
			"x": b64(i.ecKey.X.Bytes()),
			"y": b64(i.ecKey.Y.Bytes()),
		},
	}}
	out, err := json.Marshal(doc)
	if err != nil {
		panic(err)
	}
	return out
}

func bigEndian(n int) []byte {
	var b []byte
	for n > 0 {
		b = append([]byte{byte(n & 0xff)}, b...)
		n >>= 8
	}
	return b
}

// baseClaims is a well-formed ID token payload for this IdP.
func (i *fakeIdP) baseClaims(now time.Time) jwt.MapClaims {
	return jwt.MapClaims{
		"iss": i.issuer,
		"aud": []string{testAud},
		"sub": "user-42",
		"iat": now.Unix(),
		"nbf": now.Unix(),
		"exp": now.Add(time.Hour).Unix(),
	}
}

func (i *fakeIdP) signRS256(t *testing.T, claims jwt.MapClaims, kid string) string {
	t.Helper()
	tok := jwt.NewWithClaims(jwt.SigningMethodRS256, claims)
	tok.Header["kid"] = kid
	s, err := tok.SignedString(i.rsaKey)
	if err != nil {
		t.Fatalf("sign RS256: %v", err)
	}
	return s
}

func (i *fakeIdP) signES256(t *testing.T, claims jwt.MapClaims, kid string) string {
	t.Helper()
	tok := jwt.NewWithClaims(jwt.SigningMethodES256, claims)
	tok.Header["kid"] = kid
	s, err := tok.SignedString(i.ecKey)
	if err != nil {
		t.Fatalf("sign ES256: %v", err)
	}
	return s
}

// signHS256 forges a token with HMAC-SHA256 using secret as the key. This is
// the algorithm-confusion attack: secret is always something an attacker can
// read out of the *public* JWKS.
func signHS256(t *testing.T, claims jwt.MapClaims, kid string, secret []byte) string {
	t.Helper()
	tok := jwt.NewWithClaims(jwt.SigningMethodHS256, claims)
	tok.Header["kid"] = kid
	s, err := tok.SignedString(secret)
	if err != nil {
		t.Fatalf("sign HS256: %v", err)
	}
	return s
}

func signNone(t *testing.T, claims jwt.MapClaims, kid string) string {
	t.Helper()
	tok := jwt.NewWithClaims(jwt.SigningMethodNone, claims)
	tok.Header["kid"] = kid
	s, err := tok.SignedString(jwt.UnsafeAllowNoneSignatureType)
	if err != nil {
		t.Fatalf("sign none: %v", err)
	}
	return s
}

// newVerifier builds a verifier against idp with a frozen clock, so exp/nbf
// cases are deterministic and the JWKS refresh window can be stepped through
// without sleeping.
func newVerifier(t *testing.T, idp *fakeIdP, now *time.Time, mutate func(*OIDCConfig)) *OIDCVerifier {
	t.Helper()
	roleMap, err := ParseRoleMap("movexa-operators:operator,auditors:viewer")
	if err != nil {
		t.Fatalf("ParseRoleMap: %v", err)
	}
	cfg := OIDCConfig{
		Issuer:         idp.issuer,
		ClientID:       testAud,
		RolesClaim:     "roles",
		RoleMap:        roleMap,
		ClockSkew:      30 * time.Second,
		JWKSMinRefresh: 60 * time.Second,
		HTTPTimeout:    5 * time.Second,
	}
	if mutate != nil {
		mutate(&cfg)
	}
	v, err := NewOIDCVerifier(cfg)
	if err != nil {
		t.Fatalf("NewOIDCVerifier: %v", err)
	}
	v.now = func() time.Time { return *now }
	return v
}

// ---------------------------------------------------------------------------
// Accept / reject
// ---------------------------------------------------------------------------

func TestOIDCVerify(t *testing.T) {
	idp := newFakeIdP(t)
	rsaKey, _ := testKeys()

	// The two shapes of "public key bytes" an attacker could scrape and try
	// as an HMAC secret: the raw modulus straight out of the JWKS `n`, and a
	// PEM-encoded SPKI (what you get from a provider's certs endpoint).
	rsaPubDER, err := x509.MarshalPKIXPublicKey(&rsaKey.PublicKey)
	if err != nil {
		t.Fatal(err)
	}
	rsaPubPEM := pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: rsaPubDER})

	tests := []struct {
		name string
		// token is built at run time so it can see the frozen clock.
		token   func(t *testing.T, now time.Time) string
		wantSub string
		wantErr error
		// wantErrContains, when set, asserts the rejection reason so a test
		// cannot pass for the wrong reason (e.g. an aud test that actually
		// failed on a bad signature).
		wantErrContains string
	}{
		{
			name: "valid RS256 accepted",
			token: func(t *testing.T, now time.Time) string {
				return idp.signRS256(t, idp.baseClaims(now), testKidRSA)
			},
			wantSub: "user-42",
		},
		{
			name: "valid ES256 accepted",
			token: func(t *testing.T, now time.Time) string {
				return idp.signES256(t, idp.baseClaims(now), testKidEC)
			},
			wantSub: "user-42",
		},
		{
			name: "expiry inside the clock skew allowance accepted",
			token: func(t *testing.T, now time.Time) string {
				c := idp.baseClaims(now)
				c["exp"] = now.Add(-10 * time.Second).Unix() // 10s ago, skew is 30s
				return idp.signRS256(t, c, testKidRSA)
			},
			wantSub: "user-42",
		},
		{
			name: "wrong issuer rejected",
			token: func(t *testing.T, now time.Time) string {
				c := idp.baseClaims(now)
				c["iss"] = "https://evil.example.com"
				return idp.signRS256(t, c, testKidRSA)
			},
			wantErr:         ErrInvalidCredentials,
			wantErrContains: "iss",
		},
		{
			name: "wrong audience rejected",
			token: func(t *testing.T, now time.Time) string {
				c := idp.baseClaims(now)
				c["aud"] = []string{"some-other-app"}
				return idp.signRS256(t, c, testKidRSA)
			},
			wantErr:         ErrInvalidCredentials,
			wantErrContains: "aud",
		},
		{
			name: "missing audience rejected",
			token: func(t *testing.T, now time.Time) string {
				c := idp.baseClaims(now)
				delete(c, "aud")
				return idp.signRS256(t, c, testKidRSA)
			},
			wantErr: ErrInvalidCredentials,
		},
		{
			name: "expired rejected",
			token: func(t *testing.T, now time.Time) string {
				c := idp.baseClaims(now)
				c["iat"] = now.Add(-2 * time.Hour).Unix()
				c["nbf"] = now.Add(-2 * time.Hour).Unix()
				c["exp"] = now.Add(-1 * time.Hour).Unix()
				return idp.signRS256(t, c, testKidRSA)
			},
			wantErr:         ErrInvalidCredentials,
			wantErrContains: "expired",
		},
		{
			name: "missing exp rejected",
			token: func(t *testing.T, now time.Time) string {
				c := idp.baseClaims(now)
				delete(c, "exp")
				return idp.signRS256(t, c, testKidRSA)
			},
			wantErr: ErrInvalidCredentials,
		},
		{
			name: "not-yet-valid nbf rejected",
			token: func(t *testing.T, now time.Time) string {
				c := idp.baseClaims(now)
				c["nbf"] = now.Add(10 * time.Minute).Unix()
				return idp.signRS256(t, c, testKidRSA)
			},
			wantErr: ErrInvalidCredentials,
		},
		{
			name: `alg "none" rejected`,
			token: func(t *testing.T, now time.Time) string {
				return signNone(t, idp.baseClaims(now), testKidRSA)
			},
			wantErr:         ErrInvalidCredentials,
			wantErrContains: "signing method",
		},
		{
			// The headline confusion attack: the JWKS publishes the RSA
			// modulus, so anyone can read it; if the verifier resolved
			// kid -> key and then let the token's own alg decide how to use
			// it, these bytes become a valid HMAC secret and the attacker
			// signs whatever claims they like.
			name: "HS256 forged with the JWKS RSA modulus as the HMAC secret rejected",
			token: func(t *testing.T, now time.Time) string {
				c := idp.baseClaims(now)
				c["sub"] = "attacker"
				c["roles"] = []string{"movexa-operators"}
				return signHS256(t, c, testKidRSA, rsaKey.N.Bytes())
			},
			wantErr:         ErrInvalidCredentials,
			wantErrContains: "signing method",
		},
		{
			name: "HS256 forged with the PEM public key as the HMAC secret rejected",
			token: func(t *testing.T, now time.Time) string {
				c := idp.baseClaims(now)
				c["sub"] = "attacker"
				return signHS256(t, c, testKidRSA, rsaPubPEM)
			},
			wantErr:         ErrInvalidCredentials,
			wantErrContains: "signing method",
		},
		{
			name: "unknown kid rejected",
			token: func(t *testing.T, now time.Time) string {
				return idp.signRS256(t, idp.baseClaims(now), "rotated-away")
			},
			wantErr: ErrInvalidCredentials,
		},
		{
			name: "missing kid rejected",
			token: func(t *testing.T, now time.Time) string {
				tok := jwt.NewWithClaims(jwt.SigningMethodRS256, idp.baseClaims(now))
				s, err := tok.SignedString(idp.rsaKey)
				if err != nil {
					t.Fatal(err)
				}
				return s
			},
			wantErr: ErrInvalidCredentials,
		},
		{
			name: "empty sub rejected",
			token: func(t *testing.T, now time.Time) string {
				c := idp.baseClaims(now)
				delete(c, "sub")
				return idp.signRS256(t, c, testKidRSA)
			},
			wantErr:         ErrInvalidCredentials,
			wantErrContains: "sub",
		},
		{
			name: "signature from a key the issuer never published rejected",
			token: func(t *testing.T, now time.Time) string {
				other, err := rsa.GenerateKey(rand.Reader, 2048)
				if err != nil {
					t.Fatal(err)
				}
				tok := jwt.NewWithClaims(jwt.SigningMethodRS256, idp.baseClaims(now))
				tok.Header["kid"] = testKidRSA // claims to be the real key
				s, err := tok.SignedString(other)
				if err != nil {
					t.Fatal(err)
				}
				return s
			},
			wantErr: ErrInvalidCredentials,
		},
		{
			name:    "garbage rejected",
			token:   func(t *testing.T, _ time.Time) string { return "not.a.jwt" },
			wantErr: ErrInvalidCredentials,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			now := time.Now()
			// A fresh verifier per case: a cold key cache means every case
			// exercises discovery + JWKS fetch, and the unknown-kid cases
			// cannot leak refresh-window state into their neighbours.
			v := newVerifier(t, idp, &now, nil)
			id, err := v.Verify(context.Background(), tc.token(t, now))

			if tc.wantErr == nil {
				if err != nil {
					t.Fatalf("Verify() error = %v, want nil", err)
				}
				if id.Subject != tc.wantSub {
					t.Errorf("Subject = %q, want %q", id.Subject, tc.wantSub)
				}
				return
			}
			if err == nil {
				t.Fatalf("Verify() succeeded (identity %+v), want error %v", id, tc.wantErr)
			}
			if !errors.Is(err, tc.wantErr) {
				t.Errorf("Verify() error = %v, want errors.Is(..., %v)", err, tc.wantErr)
			}
			if tc.wantErrContains != "" && !strings.Contains(err.Error(), tc.wantErrContains) {
				t.Errorf("Verify() error = %q, want it to mention %q", err, tc.wantErrContains)
			}
		})
	}
}

// TestOIDCUnknownKidRefetchesOnceThenThrottles pins the DoS bound described
// in keyFor's doc comment. A token header is attacker-controlled and
// unauthenticated, so "unknown kid triggers a JWKS fetch" would otherwise let
// one cheap HTTP request become one request against the operator's IdP, at any
// rate the attacker chooses.
func TestOIDCUnknownKidRefetchesOnceThenThrottles(t *testing.T) {
	idp := newFakeIdP(t)
	now := time.Now()
	v := newVerifier(t, idp, &now, nil)

	// Warm the cache with a genuine token: discovery + JWKS, once each.
	if _, err := v.Verify(context.Background(), idp.signRS256(t, idp.baseClaims(now), testKidRSA)); err != nil {
		t.Fatalf("priming Verify() error = %v, want nil", err)
	}
	if got := idp.jwksHits.Load(); got != 1 {
		t.Fatalf("JWKS fetches after priming = %d, want 1", got)
	}

	// Step past the refresh window so a rotation *can* be picked up.
	now = now.Add(61 * time.Second)

	// First unknown kid: exactly one refetch, and it still fails because the
	// IdP does not in fact have that key.
	bogus := idp.signRS256(t, idp.baseClaims(now), "attacker-chosen-kid")
	if _, err := v.Verify(context.Background(), bogus); !errors.Is(err, ErrInvalidCredentials) {
		t.Fatalf("unknown-kid Verify() error = %v, want ErrInvalidCredentials", err)
	}
	if got := idp.jwksHits.Load(); got != 2 {
		t.Fatalf("JWKS fetches after first unknown kid = %d, want 2 (exactly one refetch)", got)
	}

	// A flood of further unknown kids inside the window must not reach the IdP
	// at all. Each one uses a *different* kid so this cannot pass merely by
	// caching the negative answer for one string.
	for n := range 50 {
		tok := idp.signRS256(t, idp.baseClaims(now), string(rune('a'+n%26))+"-flood")
		if _, err := v.Verify(context.Background(), tok); !errors.Is(err, ErrInvalidCredentials) {
			t.Fatalf("flood Verify() error = %v, want ErrInvalidCredentials", err)
		}
	}
	if got := idp.jwksHits.Load(); got != 2 {
		t.Errorf("JWKS fetches after 50 more unknown kids = %d, want 2 (the window is closed)", got)
	}

	// Discovery is cached for the process lifetime, so it never repeats.
	if got := idp.discoveryHits.Load(); got != 1 {
		t.Errorf("discovery fetches = %d, want 1", got)
	}

	// And a genuine rotation is still picked up once the window reopens: the
	// key is in the JWKS this time, so it verifies.
	now = now.Add(61 * time.Second)
	if _, err := v.Verify(context.Background(), idp.signRS256(t, idp.baseClaims(now), testKidEC)); err == nil {
		t.Fatal("expected the EC kid signed with the RSA key to fail on signature, not to be accepted")
	}
	if got := idp.jwksHits.Load(); got != 2 {
		t.Errorf("JWKS fetches after the window reopened but the kid was already cached = %d, want 2", got)
	}
	if _, err := v.Verify(context.Background(), idp.signES256(t, idp.baseClaims(now), testKidEC)); err != nil {
		t.Errorf("post-window ES256 Verify() error = %v, want nil", err)
	}
}

// ---------------------------------------------------------------------------
// Claim -> role mapping
// ---------------------------------------------------------------------------

func TestOIDCRoleClaimMapping(t *testing.T) {
	idp := newFakeIdP(t)

	tests := []struct {
		name       string
		rolesClaim string
		roleMap    string
		claims     map[string]any
		wantRoles  []string
	}{
		{
			name:       "top-level string array",
			rolesClaim: "roles",
			roleMap:    "movexa-operators:operator",
			claims:     map[string]any{"roles": []string{"movexa-operators", "unrelated"}},
			wantRoles:  []string{"operator"},
		},
		{
			name:       "nested Keycloak realm_access.roles",
			rolesClaim: "realm_access.roles",
			roleMap:    "movexa-operators:operator,auditors:viewer",
			claims: map[string]any{
				"realm_access": map[string]any{"roles": []string{"auditors", "movexa-operators"}},
				// A decoy at the top level: the configured path is the nested
				// one, so this must be ignored entirely.
				"roles": []string{"movexa-operators"},
			},
			wantRoles: []string{"operator", "viewer"},
		},
		{
			name:       "nested path ignores a top-level decoy",
			rolesClaim: "realm_access.roles",
			roleMap:    "movexa-operators:operator",
			claims:     map[string]any{"roles": []string{"movexa-operators"}},
			wantRoles:  nil,
		},
		{
			name:       "single string claim rather than an array",
			rolesClaim: "groups",
			roleMap:    "movexa-operators:operator",
			claims:     map[string]any{"groups": "movexa-operators"},
			wantRoles:  []string{"operator"},
		},
		{
			name:       "group name case is ignored on the external side",
			rolesClaim: "groups",
			roleMap:    "movexa-operators:operator",
			claims:     map[string]any{"groups": []string{"MOVEXA-Operators"}},
			wantRoles:  []string{"operator"},
		},
		{
			name:       "unmapped groups grant nothing",
			rolesClaim: "roles",
			roleMap:    "movexa-operators:operator",
			claims:     map[string]any{"roles": []string{"random-corp-group", "another"}},
			wantRoles:  nil,
		},
		{
			// The invariant: a token cannot name a Movexa role directly. Only
			// the operator's mapping produces roles, so "operator" as a raw
			// claim value is just an unmapped external string.
			name:       "a claim naming a Movexa role directly grants nothing",
			rolesClaim: "roles",
			roleMap:    "movexa-operators:operator",
			claims:     map[string]any{"roles": []string{"operator", "admin"}},
			wantRoles:  nil,
		},
		{
			name:       "absent claim grants nothing",
			rolesClaim: "roles",
			roleMap:    "movexa-operators:operator",
			claims:     map[string]any{},
			wantRoles:  nil,
		},
		{
			name:       "claim of the wrong type grants nothing",
			rolesClaim: "roles",
			roleMap:    "movexa-operators:operator",
			claims:     map[string]any{"roles": 17},
			wantRoles:  nil,
		},
		{
			name:       "empty role map means authenticated but unprivileged",
			rolesClaim: "roles",
			roleMap:    "",
			claims:     map[string]any{"roles": []string{"movexa-operators"}},
			wantRoles:  nil,
		},
		{
			name:       "two groups mapping to the same role de-duplicate",
			rolesClaim: "roles",
			roleMap:    "movexa-operators:operator,platform-sre:operator",
			claims:     map[string]any{"roles": []string{"movexa-operators", "platform-sre"}},
			wantRoles:  []string{"operator"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			roleMap, err := ParseRoleMap(tc.roleMap)
			if err != nil {
				t.Fatalf("ParseRoleMap(%q): %v", tc.roleMap, err)
			}
			now := time.Now()
			v := newVerifier(t, idp, &now, func(c *OIDCConfig) {
				c.RolesClaim = tc.rolesClaim
				c.RoleMap = roleMap
			})

			claims := idp.baseClaims(now)
			for k, val := range tc.claims {
				claims[k] = val
			}
			id, err := v.Verify(context.Background(), idp.signRS256(t, claims, testKidRSA))
			if err != nil {
				t.Fatalf("Verify() error = %v, want nil", err)
			}
			if !equalStrings(id.Roles, tc.wantRoles) {
				t.Errorf("Roles = %v, want %v", id.Roles, tc.wantRoles)
			}
		})
	}
}

func equalStrings(got, want []string) bool {
	if len(got) != len(want) {
		return false
	}
	for i := range got {
		if got[i] != want[i] {
			return false
		}
	}
	return true
}

// ---------------------------------------------------------------------------
// Discovery, config and JWKS hardening
// ---------------------------------------------------------------------------

func TestOIDCExplicitJWKSURISkipsDiscovery(t *testing.T) {
	idp := newFakeIdP(t)
	now := time.Now()
	v := newVerifier(t, idp, &now, func(c *OIDCConfig) { c.JWKSURI = idp.issuer + "/jwks" })

	if _, err := v.Verify(context.Background(), idp.signRS256(t, idp.baseClaims(now), testKidRSA)); err != nil {
		t.Fatalf("Verify() error = %v, want nil", err)
	}
	if got := idp.discoveryHits.Load(); got != 0 {
		t.Errorf("discovery fetches = %d, want 0 when %s is set", got, EnvOIDCJWKSURI)
	}
	if got := idp.jwksHits.Load(); got != 1 {
		t.Errorf("JWKS fetches = %d, want 1", got)
	}
}

// TestOIDCDiscoveryIssuerMismatchIsRejected: a discovery document is fetched
// over the network before any signature has been checked, and its jwks_uri
// decides which keys we will trust. If the document names an issuer other
// than the one the operator configured, following its jwks_uri would mean
// trusting keys chosen by whoever answered that request.
func TestOIDCDiscoveryIssuerMismatchIsRejected(t *testing.T) {
	idp := newFakeIdP(t)
	idp.issuerOverride = "https://not-the-issuer.example.com"
	now := time.Now()
	v := newVerifier(t, idp, &now, nil)

	_, err := v.Verify(context.Background(), idp.signRS256(t, idp.baseClaims(now), testKidRSA))
	if !errors.Is(err, ErrUnavailable) {
		t.Fatalf("Verify() error = %v, want errors.Is(..., ErrUnavailable)", err)
	}
	if !strings.Contains(err.Error(), "declares issuer") {
		t.Errorf("Verify() error = %q, want it to explain the issuer mismatch", err)
	}
}

func TestOIDCUnreachableIssuerIsUnavailableNotUnauthorized(t *testing.T) {
	idp := newFakeIdP(t)
	now := time.Now()
	token := idp.signRS256(t, idp.baseClaims(now), testKidRSA)
	v := newVerifier(t, idp, &now, nil)
	idp.server.Close() // the IdP goes away before the first verification

	_, err := v.Verify(context.Background(), token)
	if !errors.Is(err, ErrUnavailable) {
		t.Fatalf("Verify() error = %v, want errors.Is(..., ErrUnavailable) so the caller can answer 503", err)
	}

	// The refresh window is now closed (it advances before the attempt, so a
	// broken IdP is not retried on every request). A second attempt inside the
	// window must still report unavailability rather than degrading into a
	// misleading "invalid credentials" — the token was never the problem.
	_, err = v.Verify(context.Background(), token)
	if !errors.Is(err, ErrUnavailable) {
		t.Fatalf("second Verify() inside the closed window error = %v, want ErrUnavailable", err)
	}
}

func TestOIDCJWKSHardening(t *testing.T) {
	tests := []struct {
		name string
		jwks string
		// wantUsable is whether a token signed by the real RSA key should
		// still verify — i.e. whether the good key survived alongside the bad
		// entry.
		wantUsable bool
	}{
		{
			name:       "empty key set is unusable",
			jwks:       `{"keys":[]}`,
			wantUsable: false,
		},
		{
			name:       "only encryption keys is unusable",
			jwks:       `{"keys":[{"kty":"RSA","kid":"` + testKidRSA + `","use":"enc","n":"AQAB","e":"AQAB"}]}`,
			wantUsable: false,
		},
		{
			name:       "unsupported kty is skipped",
			jwks:       `{"keys":[{"kty":"OKP","kid":"ed","crv":"Ed25519","x":"AAAA"},%RSA%]}`,
			wantUsable: true,
		},
		{
			name:       "undersized RSA key is skipped",
			jwks:       `{"keys":[{"kty":"RSA","kid":"weak","use":"sig","n":"AQAB","e":"AQAB"},%RSA%]}`,
			wantUsable: true,
		},
		{
			name:       "malformed entry is skipped",
			jwks:       `{"keys":[{"kty":"EC","kid":"bad","crv":"P-256","x":"!!!","y":"!!!"},%RSA%]}`,
			wantUsable: true,
		},
		{
			name:       "EC point not on the curve is skipped",
			jwks:       `{"keys":[{"kty":"EC","kid":"offcurve","crv":"P-256","x":"AQAB","y":"AQAB"},%RSA%]}`,
			wantUsable: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			idp := newFakeIdP(t)
			// %RSA% splices in the real, good RSA JWK so each case tests
			// "one bad entry does not poison the document".
			realKeys := struct {
				Keys []json.RawMessage `json:"keys"`
			}{}
			if err := json.Unmarshal(idp.jwks(), &realKeys); err != nil {
				t.Fatal(err)
			}
			idp.jwksBody = []byte(strings.ReplaceAll(tc.jwks, "%RSA%", string(realKeys.Keys[0])))

			now := time.Now()
			v := newVerifier(t, idp, &now, nil)
			_, err := v.Verify(context.Background(), idp.signRS256(t, idp.baseClaims(now), testKidRSA))
			if tc.wantUsable && err != nil {
				t.Errorf("Verify() error = %v, want nil (the good key should have survived)", err)
			}
			if !tc.wantUsable && err == nil {
				t.Error("Verify() succeeded, want an error (no usable signing key was published)")
			}
		})
	}
}

func TestOIDCConfigFromEnv(t *testing.T) {
	tests := []struct {
		name        string
		env         map[string]string
		wantEnabled bool
		wantErr     bool
		check       func(*testing.T, OIDCConfig)
	}{
		{
			name:        "unset means disabled",
			env:         map[string]string{},
			wantEnabled: false,
		},
		{
			// Without an audience, every token the issuer ever minted for any
			// application in its realm would be accepted here. That is a real
			// hole, so it is an error rather than a permissive default.
			name:        "issuer without client id is an error",
			env:         map[string]string{EnvOIDCIssuer: "https://idp.example.com"},
			wantEnabled: true,
			wantErr:     true,
		},
		{
			name: "defaults filled in",
			env: map[string]string{
				EnvOIDCIssuer:   "https://idp.example.com/",
				EnvOIDCClientID: "movexa",
			},
			wantEnabled: true,
			check: func(t *testing.T, c OIDCConfig) {
				if c.Issuer != "https://idp.example.com" {
					t.Errorf("Issuer = %q, want the trailing slash trimmed", c.Issuer)
				}
				if c.RolesClaim != defaultRolesClaim {
					t.Errorf("RolesClaim = %q, want %q", c.RolesClaim, defaultRolesClaim)
				}
				if c.ClockSkew != defaultClockSkew {
					t.Errorf("ClockSkew = %v, want %v", c.ClockSkew, defaultClockSkew)
				}
			},
		},
		{
			name: "a role map targeting admin is an error",
			env: map[string]string{
				EnvOIDCIssuer:   "https://idp.example.com",
				EnvOIDCClientID: "movexa",
				EnvOIDCRoleMap:  "corp-sre:operator,corp-admins:admin",
			},
			wantEnabled: true,
			wantErr:     true,
		},
		{
			name: "overrides honoured",
			env: map[string]string{
				EnvOIDCIssuer:         "https://idp.example.com",
				EnvOIDCClientID:       "movexa",
				EnvOIDCJWKSURI:        "https://mirror.example.com/keys",
				EnvOIDCRolesClaim:     "realm_access.roles",
				EnvOIDCClockSkew:      "5s",
				EnvOIDCJWKSMinRefresh: "2m",
			},
			wantEnabled: true,
			check: func(t *testing.T, c OIDCConfig) {
				if c.JWKSURI != "https://mirror.example.com/keys" {
					t.Errorf("JWKSURI = %q", c.JWKSURI)
				}
				if c.RolesClaim != "realm_access.roles" {
					t.Errorf("RolesClaim = %q", c.RolesClaim)
				}
				if c.ClockSkew != 5*time.Second {
					t.Errorf("ClockSkew = %v", c.ClockSkew)
				}
				if c.JWKSMinRefresh != 2*time.Minute {
					t.Errorf("JWKSMinRefresh = %v", c.JWKSMinRefresh)
				}
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			for _, name := range []string{
				EnvOIDCIssuer, EnvOIDCClientID, EnvOIDCJWKSURI, EnvOIDCRolesClaim,
				EnvOIDCRoleMap, EnvOIDCClockSkew, EnvOIDCJWKSMinRefresh,
			} {
				t.Setenv(name, "")
			}
			for name, val := range tc.env {
				t.Setenv(name, val)
			}

			cfg, enabled, err := OIDCConfigFromEnv()
			if enabled != tc.wantEnabled {
				t.Errorf("enabled = %v, want %v", enabled, tc.wantEnabled)
			}
			if (err != nil) != tc.wantErr {
				t.Fatalf("err = %v, wantErr = %v", err, tc.wantErr)
			}
			if tc.check != nil {
				tc.check(t, cfg)
			}
		})
	}
}

func TestNewOIDCVerifierRejectsBadConfig(t *testing.T) {
	tests := []struct {
		name string
		cfg  OIDCConfig
	}{
		{name: "no issuer", cfg: OIDCConfig{ClientID: "x"}},
		{name: "no client id", cfg: OIDCConfig{Issuer: "https://i.example.com"}},
		{name: "relative issuer", cfg: OIDCConfig{Issuer: "idp.example.com", ClientID: "x"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := NewOIDCVerifier(tc.cfg); err == nil {
				t.Fatal("NewOIDCVerifier() = nil error, want an error")
			}
		})
	}
}

func TestParseRoleMap(t *testing.T) {
	tests := []struct {
		name    string
		raw     string
		want    map[string][]string
		wantErr bool
	}{
		{name: "empty", raw: "", want: map[string][]string{}},
		{
			name: "single pair",
			raw:  "corp-sre:operator",
			want: map[string][]string{"corp-sre": {"operator"}},
		},
		{
			name: "whitespace and case tolerated on the external side",
			raw:  " Corp-SRE : operator , auditors:viewer ",
			want: map[string][]string{"corp-sre": {"operator"}, "auditors": {"viewer"}},
		},
		{
			name: "one group may grant several roles",
			raw:  "corp-sre:operator,corp-sre:viewer",
			want: map[string][]string{"corp-sre": {"operator", "viewer"}},
		},
		{
			// The whole point of this function's error return: an operator who
			// tries to grant the RequireRole wildcard from a directory group
			// finds out at startup rather than never.
			name:    "admin target rejected",
			raw:     "corp-admins:admin",
			wantErr: true,
		},
		{name: "admin target rejected regardless of case", raw: "corp-admins:ADMIN", wantErr: true},
		{name: "missing separator", raw: "corp-sre", wantErr: true},
		{name: "empty external side", raw: ":operator", wantErr: true},
		{name: "empty role side", raw: "corp-sre:", wantErr: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ParseRoleMap(tc.raw)
			if (err != nil) != tc.wantErr {
				t.Fatalf("ParseRoleMap(%q) err = %v, wantErr = %v", tc.raw, err, tc.wantErr)
			}
			if tc.wantErr {
				return
			}
			if len(got) != len(tc.want) {
				t.Fatalf("ParseRoleMap(%q) = %v, want %v", tc.raw, got, tc.want)
			}
			for k, wantRoles := range tc.want {
				if !equalStrings(got[k], wantRoles) {
					t.Errorf("ParseRoleMap(%q)[%q] = %v, want %v", tc.raw, k, got[k], wantRoles)
				}
			}
		})
	}
}

// TestApplyRoleMapNeverEmitsAdmin is the belt-and-braces half of the
// admin-is-not-grantable rule: even if a mapping to "admin" got past
// ParseRoleMap (a future bug, a hand-built config struct, a test helper), the
// mapper still refuses to emit it.
func TestApplyRoleMapNeverEmitsAdmin(t *testing.T) {
	handBuilt := map[string][]string{
		"corp-admins": {"admin", "operator"},
		"weird-case":  {"AdMiN"},
	}
	got := applyRoleMap([]string{"corp-admins", "weird-case"}, handBuilt)
	if !equalStrings(got, []string{"operator"}) {
		t.Fatalf("applyRoleMap() = %v, want [operator] with every spelling of admin dropped", got)
	}
}

func TestResolveSecretRef(t *testing.T) {
	t.Setenv("MOVEXA_TEST_SECRET_REF", "s3cret")
	tests := []struct {
		name    string
		in      string
		want    string
		wantErr bool
	}{
		{name: "literal passes through", in: "s3cret", want: "s3cret"},
		{name: "empty passes through", in: "", want: ""},
		{name: "env reference resolved", in: "env:MOVEXA_TEST_SECRET_REF", want: "s3cret"},
		{name: "env reference to an unset var errors", in: "env:MOVEXA_TEST_SECRET_MISSING", wantErr: true},
		{name: "vault reference errors rather than being read as a literal", in: "vault:kv/movexa#pw", wantErr: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := resolveSecretRef(tc.in)
			if (err != nil) != tc.wantErr {
				t.Fatalf("resolveSecretRef(%q) err = %v, wantErr = %v", tc.in, err, tc.wantErr)
			}
			if !tc.wantErr && got != tc.want {
				t.Errorf("resolveSecretRef(%q) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}
}

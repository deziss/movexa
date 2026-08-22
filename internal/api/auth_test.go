package api_test

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/go-ldap/ldap/v3"
	"github.com/golang-jwt/jwt/v5"

	"github.com/deziss/movexa/internal/api"
	"github.com/deziss/movexa/internal/auth"
	"github.com/deziss/movexa/internal/store"
)

// ---------------------------------------------------------------------------
// Shared helpers for the Phase 7 enterprise-auth wiring tests.
//
// These tests cover the seam only — that internal/auth's providers are wired
// into Auth/RequireRole and POST /api/v1/auth/login correctly. The providers'
// own behaviour (JWKS handling, filter escaping, claim mapping) is tested in
// internal/auth.
// ---------------------------------------------------------------------------

// authTestServer opens the dev Postgres, applies env before constructing the
// Server (api.New reads MOVEXA_* once, at construction time), and returns a
// live httptest server. Skips when Postgres is unreachable, matching
// server_test.go's testServer.
func authTestServer(t *testing.T, env map[string]string) (*httptest.Server, *store.Store) {
	t.Helper()
	url := os.Getenv("MOVEXA_TEST_DB_URL")
	if url == "" {
		url = "postgres://movexa:movexa@localhost:55432/movexa_db?sslmode=disable"
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	s, err := store.Open(ctx, url)
	if err != nil {
		t.Skipf("no reachable test Postgres at %s: %v", url, err)
	}
	t.Cleanup(s.Close)

	// Clear every knob first so a test's expectations never depend on what the
	// developer happens to have exported in their shell.
	for _, name := range []string{
		"MOVEXA_API_TOKEN", "MOVEXA_JWT_SECRET",
		auth.EnvOIDCIssuer, auth.EnvOIDCClientID, auth.EnvOIDCJWKSURI,
		auth.EnvOIDCRolesClaim, auth.EnvOIDCRoleMap,
		auth.EnvLDAPURL, auth.EnvLDAPBindDN, auth.EnvLDAPBindPassword, auth.EnvLDAPBaseDN,
		auth.EnvLDAPUserFilter, auth.EnvLDAPRoleMap,
		auth.EnvOIDCTenantClaim, auth.EnvLDAPTenantAttr, auth.EnvLDAPDefaultTenant,
		api.EnvLoginTokenTTL, api.EnvDefaultTenantName, api.EnvJWTAllowDefaultTenant,
	} {
		t.Setenv(name, "")
	}
	for name, val := range env {
		t.Setenv(name, val)
	}

	srv := api.New(s)
	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)
	return ts, s
}

func postJSON(t *testing.T, url string, body any) *http.Response {
	t.Helper()
	raw, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.Post(url, "application/json", strings.NewReader(string(raw)))
	if err != nil {
		t.Fatalf("POST %s: %v", url, err)
	}
	return resp
}

func getWithToken(t *testing.T, url, token string) *http.Response {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	return resp
}

// ---------------------------------------------------------------------------
// OIDC through the Auth middleware
// ---------------------------------------------------------------------------

// oidcTestIdP is a minimal but wire-accurate OIDC provider: a real discovery
// document, a real JWKS, and tokens signed with a real RSA key. No Keycloak
// required, and none may ever be required for these tests to run.
type oidcTestIdP struct {
	server *httptest.Server
	issuer string
	key    *rsa.PrivateKey
}

const (
	oidcTestKid = "api-test-kid"
	oidcTestAud = "movexa-api"
)

func newOIDCTestIdP(t *testing.T) *oidcTestIdP {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	idp := &oidcTestIdP{key: key}

	mux := http.NewServeMux()
	mux.HandleFunc("/.well-known/openid-configuration", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"issuer":   idp.issuer,
			"jwks_uri": idp.issuer + "/jwks",
		})
	})
	mux.HandleFunc("/jwks", func(w http.ResponseWriter, _ *http.Request) {
		b64 := base64.RawURLEncoding.EncodeToString
		_ = json.NewEncoder(w).Encode(map[string]any{"keys": []any{map[string]any{
			"kty": "RSA", "kid": oidcTestKid, "use": "sig", "alg": "RS256",
			"n": b64(key.N.Bytes()),
			"e": b64([]byte{0x01, 0x00, 0x01}),
		}}})
	})
	idp.server = httptest.NewServer(mux)
	idp.issuer = idp.server.URL
	t.Cleanup(idp.server.Close)
	return idp
}

// token mints a valid ID token naming the 'default' tenant. tenant_id is a
// NAME here, not an id: internal/auth reports what the IdP said and
// internal/api resolves it (api.Server.principalFromIdentity), rejecting the
// login if it names no real tenant — see tokenForTenant for that case.
func (i *oidcTestIdP) token(t *testing.T, sub string, roles []string) string {
	return i.tokenForTenant(t, sub, roles, store.DefaultTenantName)
}

func (i *oidcTestIdP) tokenForTenant(t *testing.T, sub string, roles []string, tenant string) string {
	t.Helper()
	now := time.Now()
	claims := jwt.MapClaims{
		"iss":   i.issuer,
		"aud":   []string{oidcTestAud},
		"sub":   sub,
		"iat":   now.Unix(),
		"nbf":   now.Unix(),
		"exp":   now.Add(time.Hour).Unix(),
		"roles": roles,
	}
	if tenant != "" {
		claims["tenant_id"] = tenant
	}
	tok := jwt.NewWithClaims(jwt.SigningMethodRS256, claims)
	tok.Header["kid"] = oidcTestKid
	signed, err := tok.SignedString(i.key)
	if err != nil {
		t.Fatal(err)
	}
	return signed
}

// forgedHMACToken is the algorithm-confusion attack aimed at the API rather
// than at the verifier in isolation: the RSA modulus is published in the JWKS,
// so an attacker can read it and use those exact bytes as an HS256 secret. If
// any layer resolved kid -> key and then let the token's own alg decide, this
// request would arrive as an operator.
func (i *oidcTestIdP) forgedHMACToken(t *testing.T, sub string, roles []string) string {
	t.Helper()
	now := time.Now()
	tok := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{
		"iss":   i.issuer,
		"aud":   []string{oidcTestAud},
		"sub":   sub,
		"iat":   now.Unix(),
		"exp":   now.Add(time.Hour).Unix(),
		"roles": roles,
	})
	tok.Header["kid"] = oidcTestKid
	signed, err := tok.SignedString(i.key.N.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	return signed
}

func TestOIDCTokenThroughAuthMiddleware(t *testing.T) {
	idp := newOIDCTestIdP(t)
	ts, _ := authTestServer(t, map[string]string{
		auth.EnvOIDCIssuer:   idp.issuer,
		auth.EnvOIDCClientID: oidcTestAud,
		auth.EnvOIDCRoleMap:  "corp-migrations:" + api.RoleOperator,
	})

	tests := []struct {
		name       string
		token      func(t *testing.T) string
		wantRead   int
		wantMutate int
	}{
		{
			name:       "mapped group grants operator on read and write",
			token:      func(t *testing.T) string { return idp.token(t, "svc-1", []string{"corp-migrations"}) },
			wantRead:   http.StatusOK,
			wantMutate: http.StatusCreated,
		},
		{
			// Authenticated but unprivileged: the whole point of requiring an
			// operator-supplied role map. Reads work, mutations do not.
			name:       "unmapped group authenticates read-only",
			token:      func(t *testing.T) string { return idp.token(t, "svc-2", []string{"some-other-group"}) },
			wantRead:   http.StatusOK,
			wantMutate: http.StatusForbidden,
		},
		{
			// A token cannot name a Movexa role directly, and in particular
			// cannot name the RequireRole wildcard.
			name: "a token claiming admin and operator outright gets neither",
			token: func(t *testing.T) string {
				return idp.token(t, "svc-3", []string{"admin", api.RoleOperator})
			},
			wantRead:   http.StatusOK,
			wantMutate: http.StatusForbidden,
		},
		{
			name:       "HS256 forged with the JWKS modulus is rejected outright",
			token:      func(t *testing.T) string { return idp.forgedHMACToken(t, "attacker", []string{"corp-migrations"}) },
			wantRead:   http.StatusUnauthorized,
			wantMutate: http.StatusUnauthorized,
		},
	}

	srcRoot, dstRoot := t.TempDir(), t.TempDir()
	specYAML := fmt.Sprintf("version: \"1\"\nname: oidc-wiring-job\nsource: { uri: %q }\ndest: { uri: %q }\nmode: oneshot\n",
		"file://"+srcRoot, "file://"+dstRoot)

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			token := tc.token(t)

			readResp := getWithToken(t, ts.URL+"/api/v1/jobs", token)
			readResp.Body.Close()
			if readResp.StatusCode != tc.wantRead {
				t.Errorf("GET /api/v1/jobs status = %d, want %d", readResp.StatusCode, tc.wantRead)
			}

			req, err := http.NewRequest(http.MethodPost, ts.URL+"/api/v1/jobs", strings.NewReader(specYAML))
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("Authorization", "Bearer "+token)
			req.Header.Set("Content-Type", "application/yaml")
			mutateResp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			mutateResp.Body.Close()
			if mutateResp.StatusCode != tc.wantMutate {
				t.Errorf("POST /api/v1/jobs status = %d, want %d", mutateResp.StatusCode, tc.wantMutate)
			}
		})
	}
}

// TestOIDCTokenRejectedWhenOIDCNotConfigured guards the fail-closed half: a
// perfectly valid IdP token must not be accepted by a server that was never
// told to trust that issuer, and must not accidentally satisfy the HMAC path.
func TestOIDCTokenRejectedWhenOIDCNotConfigured(t *testing.T) {
	idp := newOIDCTestIdP(t)
	ts, _ := authTestServer(t, map[string]string{"MOVEXA_JWT_SECRET": "dev-secret"})

	resp := getWithToken(t, ts.URL+"/api/v1/jobs", idp.token(t, "svc-1", []string{"corp-migrations"}))
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401 for an OIDC token on a server with no OIDC configured", resp.StatusCode)
	}
}

// TestExistingHMACJWTPathStillWorks is a regression guard for the dev stack
// and every existing client: docker-compose sets MOVEXA_JWT_SECRET and hand-
// rolled HS256 tokens must keep working now that a third credential kind
// exists alongside them.
func TestExistingHMACJWTPathStillWorks(t *testing.T) {
	const secret = "dev-jwt-secret-change-in-production"
	// MOVEXA_JWT_ALLOW_DEFAULT_TENANT is what keeps these pre-tenant tokens
	// working. It is OFF by default — see
	// TestHMACJWTWithoutTenantClaimIsRejectedByDefault for the other half of
	// that contract, which is the one that matters in production.
	ts, _ := authTestServer(t, map[string]string{
		"MOVEXA_JWT_SECRET":          secret,
		api.EnvJWTAllowDefaultTenant: "true",
	})

	mint := func(t *testing.T, roles []string) string {
		t.Helper()
		s, err := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{
			"sub":   "ci-runner",
			"roles": roles,
			"exp":   time.Now().Add(time.Hour).Unix(),
		}).SignedString([]byte(secret))
		if err != nil {
			t.Fatal(err)
		}
		return s
	}

	tests := []struct {
		name  string
		token func(*testing.T) string
		want  int
	}{
		{name: "operator role accepted", token: func(t *testing.T) string { return mint(t, []string{api.RoleOperator}) }, want: http.StatusOK},
		{name: "no roles still reads", token: func(t *testing.T) string { return mint(t, nil) }, want: http.StatusOK},
		{
			name: "wrong secret rejected",
			token: func(t *testing.T) string {
				s, err := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{
					"sub": "forged", "exp": time.Now().Add(time.Hour).Unix(),
				}).SignedString([]byte("not-the-secret"))
				if err != nil {
					t.Fatal(err)
				}
				return s
			},
			want: http.StatusUnauthorized,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			resp := getWithToken(t, ts.URL+"/api/v1/jobs", tc.token(t))
			resp.Body.Close()
			if resp.StatusCode != tc.want {
				t.Errorf("GET /api/v1/jobs status = %d, want %d", resp.StatusCode, tc.want)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// POST /api/v1/auth/login
// ---------------------------------------------------------------------------

func TestLoginEndpointGuards(t *testing.T) {
	tests := []struct {
		name string
		env  map[string]string
		body any
		want int
	}{
		{
			name: "not configured",
			env:  map[string]string{"MOVEXA_JWT_SECRET": "s"},
			body: map[string]string{"username": "alice", "password": "pw"},
			want: http.StatusNotImplemented,
		},
		{
			// Configured but unable to issue a token anybody could verify.
			// Checked before the directory is contacted so a valid credential
			// is not burned (or timing-leaked) on a request that cannot
			// succeed.
			name: "configured without a JWT secret cannot mint",
			env:  map[string]string{auth.EnvLDAPURL: "ldap://127.0.0.1:1", auth.EnvLDAPBaseDN: "dc=movexa,dc=dev"},
			body: map[string]string{"username": "alice", "password": "pw"},
			want: http.StatusServiceUnavailable,
		},
		{
			// An empty password must never reach a bind: LDAP treats DN +
			// empty password as an unauthenticated bind, which many servers
			// grant. Rejected as a malformed request, not as a credential.
			name: "empty password is a 400, not a bind attempt",
			env: map[string]string{
				"MOVEXA_JWT_SECRET": "s",
				auth.EnvLDAPURL:     "ldap://127.0.0.1:1", auth.EnvLDAPBaseDN: "dc=movexa,dc=dev",
			},
			body: map[string]string{"username": "alice", "password": ""},
			want: http.StatusBadRequest,
		},
		{
			name: "missing username is a 400",
			env: map[string]string{
				"MOVEXA_JWT_SECRET": "s",
				auth.EnvLDAPURL:     "ldap://127.0.0.1:1", auth.EnvLDAPBaseDN: "dc=movexa,dc=dev",
			},
			body: map[string]string{"password": "pw"},
			want: http.StatusBadRequest,
		},
		{
			name: "oversized username is a 400",
			env: map[string]string{
				"MOVEXA_JWT_SECRET": "s",
				auth.EnvLDAPURL:     "ldap://127.0.0.1:1", auth.EnvLDAPBaseDN: "dc=movexa,dc=dev",
			},
			body: map[string]string{"username": strings.Repeat("a", 500), "password": "pw"},
			want: http.StatusBadRequest,
		},
		{
			// A directory that cannot be reached is the operator's problem,
			// not the caller's: 503, not 401.
			name: "unreachable directory is a 503",
			env: map[string]string{
				"MOVEXA_JWT_SECRET": "s",
				auth.EnvLDAPURL:     "ldap://127.0.0.1:1", auth.EnvLDAPBaseDN: "dc=movexa,dc=dev",
				auth.EnvLDAPTimeout: "2s",
			},
			body: map[string]string{"username": "alice", "password": "pw"},
			want: http.StatusServiceUnavailable,
		},
		{
			name: "a role map targeting admin disables the provider entirely",
			env: map[string]string{
				"MOVEXA_JWT_SECRET": "s",
				auth.EnvLDAPURL:     "ldap://127.0.0.1:1", auth.EnvLDAPBaseDN: "dc=movexa,dc=dev",
				auth.EnvLDAPRoleMap: "corp-admins:admin",
			},
			body: map[string]string{"username": "alice", "password": "pw"},
			want: http.StatusNotImplemented,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ts, _ := authTestServer(t, tc.env)
			resp := postJSON(t, ts.URL+"/api/v1/auth/login", tc.body)
			defer resp.Body.Close()
			if resp.StatusCode != tc.want {
				t.Fatalf("POST /auth/login status = %d, want %d", resp.StatusCode, tc.want)
			}
		})
	}
}

// TestLoginFailureIsAudited: the login route mutates state (it issues a
// credential) and is unauthenticated, so both outcomes are journaled per
// AGENTS.md. A password-spray has to be visible in the audit trail.
func TestLoginFailureIsAudited(t *testing.T) {
	ts, s := authTestServer(t, map[string]string{
		"MOVEXA_JWT_SECRET":    "s",
		auth.EnvLDAPURL:        "ldap://127.0.0.1:1",
		auth.EnvLDAPBaseDN:     "dc=movexa,dc=dev",
		auth.EnvLDAPTimeout:    "2s",
		auth.EnvLDAPRoleMap:    "g:" + api.RoleOperator,
		auth.EnvLDAPBindDN:     "",
		auth.EnvLDAPUserFilter: "(uid=%s)",
	})

	username := fmt.Sprintf("audit-probe-%d", time.Now().UnixNano())
	resp := postJSON(t, ts.URL+"/api/v1/auth/login", map[string]string{
		"username": username,
		"password": "definitely-not-logged",
	})
	resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", resp.StatusCode)
	}

	logs, err := s.ListAuditLog(context.Background(), store.CrossTenant(), username, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(logs) == 0 {
		t.Fatalf("no audit-log row for target %q; a failed login must be journaled", username)
	}
	entry := logs[0]
	if entry.Action != "auth.login_failed" {
		t.Errorf("audit action = %q, want auth.login_failed", entry.Action)
	}
	if entry.Actor != "ldap:"+username {
		t.Errorf("audit actor = %q, want %q", entry.Actor, "ldap:"+username)
	}
	if strings.Contains(string(entry.Meta), "definitely-not-logged") {
		t.Errorf("the attempted password reached the audit log: %s", entry.Meta)
	}
}

func TestLoginRateLimitIsTighterThanTheGeneralOne(t *testing.T) {
	ts, _ := authTestServer(t, map[string]string{"MOVEXA_JWT_SECRET": "s"})

	body := map[string]string{"username": "alice", "password": "pw"}
	sawLimit := false
	// The general limiter allows 100 rps; the login one allows 2 with a burst
	// of 5, so a short spray must trip well inside 20 attempts.
	for range 20 {
		resp := postJSON(t, ts.URL+"/api/v1/auth/login", body)
		resp.Body.Close()
		if resp.StatusCode == http.StatusTooManyRequests {
			sawLimit = true
			break
		}
	}
	if !sawLimit {
		t.Fatal("20 rapid login attempts never produced a 429; the login rate limit is not wired")
	}
}

// ---------------------------------------------------------------------------
// End to end: directory password -> bearer token -> RequireRole
// ---------------------------------------------------------------------------

// TestLDAPLoginMintsUsableToken is the whole design in one test: a password
// goes in at /auth/login, a token comes back, and that token drives the rest
// of the API through the pre-existing Principal/RequireRole seam with the role
// the operator mapped from a directory group.
//
// Runs against the live dev OpenLDAP and skips when it is unreachable, the
// same convention connectors/*/*_test.go use.
func TestLDAPLoginMintsUsableToken(t *testing.T) {
	const (
		ldapURL  = "ldap://127.0.0.1:3890"
		adminDN  = "cn=admin,dc=movexa,dc=dev"
		adminPW  = "adminpassword"
		baseDN   = "dc=movexa,dc=dev"
		password = "api-e2e-passphrase"
	)

	conn, err := ldap.DialURL(ldapURL)
	if err != nil {
		t.Skipf("no reachable test LDAP at %s: %v", ldapURL, err)
	}
	defer conn.Close()
	if err := conn.Bind(adminDN, adminPW); err != nil {
		t.Skipf("test LDAP at %s did not accept the admin bind: %v", ldapURL, err)
	}

	suffix := fmt.Sprintf("%d", time.Now().UnixNano())
	containerDN := "ou=movexa-api-test-" + suffix + "," + baseDN
	uid := "e2e-" + suffix
	userDN := "uid=" + uid + "," + containerDN
	groupCN := "movexa-migrators-" + suffix

	var created []string
	add := func(dn string, attrs map[string][]string) {
		t.Helper()
		req := ldap.NewAddRequest(dn, nil)
		for name, vals := range attrs {
			req.Attribute(name, vals)
		}
		if err := conn.Add(req); err != nil {
			t.Fatalf("seed %s: %v", dn, err)
		}
		created = append(created, dn)
	}
	t.Cleanup(func() {
		for i := len(created) - 1; i >= 0; i-- {
			if err := conn.Del(ldap.NewDelRequest(created[i], nil)); err != nil {
				t.Logf("cleanup %s: %v", created[i], err)
			}
		}
	})

	add(containerDN, map[string][]string{
		"objectClass": {"top", "organizationalUnit"}, "ou": {"movexa-api-test-" + suffix},
	})
	add(userDN, map[string][]string{
		"objectClass":  {"top", "person", "organizationalPerson", "inetOrgPerson"},
		"uid":          {uid},
		"cn":           {uid},
		"sn":           {uid},
		"userPassword": {password},
	})
	add("cn="+groupCN+","+containerDN, map[string][]string{
		"objectClass": {"top", "groupOfNames"}, "cn": {groupCN}, "member": {userDN},
	})

	ts, s := authTestServer(t, map[string]string{
		"MOVEXA_JWT_SECRET":      "e2e-jwt-secret",
		auth.EnvLDAPURL:          ldapURL,
		auth.EnvLDAPBindDN:       adminDN,
		auth.EnvLDAPBindPassword: adminPW,
		auth.EnvLDAPBaseDN:       baseDN,
		auth.EnvLDAPRoleMap:      groupCN + ":" + api.RoleOperator,
		api.EnvLoginTokenTTL:     "10m",
	})

	// Wrong password first: must not mint anything.
	badResp := postJSON(t, ts.URL+"/api/v1/auth/login", map[string]string{
		"username": uid, "password": password + "-wrong",
	})
	badResp.Body.Close()
	if badResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("wrong-password login status = %d, want 401", badResp.StatusCode)
	}

	resp := postJSON(t, ts.URL+"/api/v1/auth/login", map[string]string{
		"username": uid, "password": password,
	})
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("login status = %d, want 200", resp.StatusCode)
	}
	var login struct {
		Token     string    `json:"token"`
		TokenType string    `json:"token_type"`
		ExpiresAt time.Time `json:"expires_at"`
		Sub       string    `json:"sub"`
		Roles     []string  `json:"roles"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&login); err != nil {
		t.Fatal(err)
	}
	if login.Token == "" || login.TokenType != "Bearer" {
		t.Fatalf("login response = %+v, want a Bearer token", login)
	}
	if login.Sub != userDN {
		t.Errorf("sub = %q, want the resolved DN %q", login.Sub, userDN)
	}
	if len(login.Roles) != 1 || login.Roles[0] != api.RoleOperator {
		t.Errorf("roles = %v, want [%s] from the mapped directory group", login.Roles, api.RoleOperator)
	}
	if ttl := time.Until(login.ExpiresAt); ttl <= 0 || ttl > 11*time.Minute {
		t.Errorf("expires_at is %v away, want ~10m from %s", ttl, api.EnvLoginTokenTTL)
	}

	// The minted token must drive the rest of the API — a read and a mutation
	// gated by RequireRole(operator) — with no further directory contact.
	readResp := getWithToken(t, ts.URL+"/api/v1/jobs", login.Token)
	readResp.Body.Close()
	if readResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /api/v1/jobs with the minted token = %d, want 200", readResp.StatusCode)
	}

	srcRoot, dstRoot := t.TempDir(), t.TempDir()
	specYAML := fmt.Sprintf("version: \"1\"\nname: ldap-login-job-%s\nsource: { uri: %q }\ndest: { uri: %q }\nmode: oneshot\n",
		suffix, "file://"+srcRoot, "file://"+dstRoot)
	req, err := http.NewRequest(http.MethodPost, ts.URL+"/api/v1/jobs", strings.NewReader(specYAML))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+login.Token)
	req.Header.Set("Content-Type", "application/yaml")
	createResp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer createResp.Body.Close()
	if createResp.StatusCode != http.StatusCreated {
		t.Fatalf("POST /api/v1/jobs with the minted token = %d, want 201 (RequireRole(%s) should pass)",
			createResp.StatusCode, api.RoleOperator)
	}

	// The successful login is journaled, attributed to the resolved DN — which
	// is also what every subsequent audit row for this session will carry,
	// since the token's sub is the DN.
	logs, err := s.ListAuditLog(context.Background(), store.CrossTenant(), userDN, 10)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, l := range logs {
		if l.Action == "auth.login" && l.Actor == userDN {
			found = true
		}
	}
	if !found {
		t.Errorf("no auth.login audit row for %q; got %d rows", userDN, len(logs))
	}
}

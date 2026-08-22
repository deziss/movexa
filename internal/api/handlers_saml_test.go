package api_test

import (
	"bytes"
	"compress/flate"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/json"
	"encoding/xml"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/beevik/etree"
	dsig "github.com/russellhaering/goxmldsig"

	"github.com/deziss/movexa/internal/api"
	"github.com/deziss/movexa/internal/auth"
	"github.com/deziss/movexa/internal/store"
)

// ---------------------------------------------------------------------------
// SAML through the real HTTP surface.
//
// internal/auth/saml_test.go proves the verification logic — signatures, XML
// Signature Wrapping, replay, algorithm allow-listing. This file proves the
// wiring: that the three routes exist, that the ACS mints a token the
// pre-existing Auth middleware accepts, that the audit trail records both
// outcomes without ever writing the assertion down, and that the tighter
// per-IP limit is actually attached.
//
// The IdP is in-process here too: no network, no live IdP, nothing skipped.
// ---------------------------------------------------------------------------

const (
	samlAPISPEntityID = "https://movexa.test/api/v1/auth/saml/metadata"
	samlAPIACSURL     = "https://movexa.test/api/v1/auth/saml/acs"
	samlAPIIDPEntity  = "https://idp.test/api-test/idp"
	samlAPIIDPSSOURL  = "https://idp.test/api-test/sso"
	samlAPIGroup      = "movexa-migrators"
	samlAPINameID     = "saml-alice@example.com"

	// samlAPITenant is the tenant seeded by migration 000003 — the one an
	// existing single-tenant deployment (and every fixture in this repo that
	// knows nothing about tenants) lands in.
	samlAPITenant = "default"
)

// samlAPIKey is generated once for the package: RSA-2048 keygen dominates the
// runtime of these tests otherwise.
var samlAPIKeys = sync.OnceValues(func() (*rsa.PrivateKey, *rsa.PrivateKey) {
	trusted, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		panic(err)
	}
	untrusted, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		panic(err)
	}
	return trusted, untrusted
})

type samlAPIIdP struct {
	key           *rsa.PrivateKey
	certDER       []byte
	untrusted     *rsa.PrivateKey
	untrustedCert []byte
}

func newSAMLAPIIdP(t *testing.T) *samlAPIIdP {
	t.Helper()
	trusted, untrusted := samlAPIKeys()
	return &samlAPIIdP{
		key:           trusted,
		certDER:       samlAPISelfSigned(t, trusted, "idp.test"),
		untrusted:     untrusted,
		untrustedCert: samlAPISelfSigned(t, untrusted, "evil.test"),
	}
}

func samlAPISelfSigned(t *testing.T, key *rsa.PrivateKey, cn string) []byte {
	t.Helper()
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(time.Now().UnixNano()),
		Subject:               pkix.Name{CommonName: cn},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("self-sign %s: %v", cn, err)
	}
	return der
}

func (i *samlAPIIdP) metadataXML() string {
	return fmt.Sprintf(`<EntityDescriptor xmlns="urn:oasis:names:tc:SAML:2.0:metadata" entityID=%q>`+
		`<IDPSSODescriptor protocolSupportEnumeration="urn:oasis:names:tc:SAML:2.0:protocol">`+
		`<KeyDescriptor use="signing"><KeyInfo xmlns="http://www.w3.org/2000/09/xmldsig#">`+
		`<X509Data><X509Certificate>%s</X509Certificate></X509Data></KeyInfo></KeyDescriptor>`+
		`<SingleSignOnService Binding="urn:oasis:names:tc:SAML:2.0:bindings:HTTP-Redirect" Location=%q/>`+
		`</IDPSSODescriptor></EntityDescriptor>`,
		samlAPIIDPEntity, base64.StdEncoding.EncodeToString(i.certDER), samlAPIIDPSSOURL)
}

// response builds a signed SAMLResponse answering requestID.
func (i *samlAPIIdP) response(t *testing.T, requestID string, untrusted bool) string {
	t.Helper()
	now := time.Now().UTC()
	assertion := fmt.Sprintf(`<saml:Assertion xmlns:saml="urn:oasis:names:tc:SAML:2.0:assertion"`+
		` ID="_api-assertion-%d" Version="2.0" IssueInstant=%q>`+
		`<saml:Issuer>%s</saml:Issuer>`+
		`<saml:Subject>`+
		`<saml:NameID Format="urn:oasis:names:tc:SAML:1.1:nameid-format:emailAddress">%s</saml:NameID>`+
		`<saml:SubjectConfirmation Method="urn:oasis:names:tc:SAML:2.0:cm:bearer">`+
		`<saml:SubjectConfirmationData NotOnOrAfter=%q Recipient=%q InResponseTo=%q/>`+
		`</saml:SubjectConfirmation></saml:Subject>`+
		`<saml:Conditions NotBefore=%q NotOnOrAfter=%q>`+
		`<saml:AudienceRestriction><saml:Audience>%s</saml:Audience></saml:AudienceRestriction>`+
		`</saml:Conditions>`+
		`<saml:AttributeStatement>`+
		`<saml:Attribute Name="groups"><saml:AttributeValue>%s</saml:AttributeValue></saml:Attribute>`+
		`</saml:AttributeStatement></saml:Assertion>`,
		now.UnixNano(), now.Format(time.RFC3339),
		samlAPIIDPEntity, samlAPINameID,
		now.Add(5*time.Minute).Format(time.RFC3339), samlAPIACSURL, requestID,
		now.Add(-time.Minute).Format(time.RFC3339), now.Add(5*time.Minute).Format(time.RFC3339),
		samlAPISPEntityID, samlAPIGroup)

	doc := etree.NewDocument()
	if err := doc.ReadFromString(assertion); err != nil {
		t.Fatalf("parse assertion: %v", err)
	}
	key, cert := i.key, i.certDER
	if untrusted {
		key, cert = i.untrusted, i.untrustedCert
	}
	ctx, err := dsig.NewSigningContext(key, [][]byte{cert})
	if err != nil {
		t.Fatal(err)
	}
	ctx.Canonicalizer = dsig.MakeC14N10ExclusiveCanonicalizerWithPrefixList("")
	if err := ctx.SetSignatureMethod(dsig.RSASHA256SignatureMethod); err != nil {
		t.Fatal(err)
	}
	signed, err := ctx.SignEnveloped(doc.Root().Copy())
	if err != nil {
		t.Fatalf("sign assertion: %v", err)
	}

	responseXML := fmt.Sprintf(`<samlp:Response xmlns:samlp="urn:oasis:names:tc:SAML:2.0:protocol"`+
		` xmlns:saml="urn:oasis:names:tc:SAML:2.0:assertion"`+
		` ID="_api-response-%d" Version="2.0" IssueInstant=%q Destination=%q InResponseTo=%q>`+
		`<saml:Issuer>%s</saml:Issuer>`+
		`<samlp:Status><samlp:StatusCode Value="urn:oasis:names:tc:SAML:2.0:status:Success"/></samlp:Status>`+
		`</samlp:Response>`,
		now.UnixNano(), now.Format(time.RFC3339), samlAPIACSURL, requestID, samlAPIIDPEntity)
	respDoc := etree.NewDocument()
	if err := respDoc.ReadFromString(responseXML); err != nil {
		t.Fatalf("parse response: %v", err)
	}
	respDoc.Root().AddChild(signed)
	raw, err := respDoc.WriteToBytes()
	if err != nil {
		t.Fatal(err)
	}
	return base64.StdEncoding.EncodeToString(raw)
}

// samlAPIEnv is the full SAML knob set, with every value spelled out so a
// developer's exported shell variable cannot change what a test means.
// authTestServer clears the OIDC/LDAP knobs but predates these.
func samlAPIEnv(idp *samlAPIIdP, extra map[string]string) map[string]string {
	env := map[string]string{
		"MOVEXA_JWT_SECRET":           "saml-api-test-secret",
		auth.EnvSAMLEntityID:          samlAPISPEntityID,
		auth.EnvSAMLACSURL:            samlAPIACSURL,
		auth.EnvSAMLMetadataURL:       "",
		auth.EnvSAMLIDPMetadataFile:   "",
		auth.EnvSAMLIDPMetadata:       idp.metadataXML(),
		auth.EnvSAMLSPCertFile:        "",
		auth.EnvSAMLSPKeyFile:         "",
		auth.EnvSAMLSignatureMethod:   "",
		auth.EnvSAMLRolesAttribute:    "groups",
		auth.EnvSAMLSubjectAttribute:  "",
		auth.EnvSAMLRoleMap:           samlAPIGroup + ":" + api.RoleOperator,
		auth.EnvSAMLTenantAttr:        "",
		auth.EnvSAMLDefaultTenant:     samlAPITenant,
		auth.EnvSAMLClockSkew:         "",
		auth.EnvSAMLAllowIDPInitiated: "",
		auth.EnvSAMLRequestTTL:        "",
		api.EnvLoginTokenTTL:          "10m",
	}
	for k, v := range extra {
		env[k] = v
	}
	return env
}

// noRedirectClient does not follow the ACS/login redirects, so a test can
// inspect the 303 itself.
func noRedirectClient() *http.Client {
	return &http.Client{
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}

// authnRequestIDFrom pulls the AuthnRequest ID back out of the redirect the
// login route issued: base64-decode and inflate the SAMLRequest parameter, the
// way the IdP on the other end would.
//
// Doing it the hard way rather than reaching into the provider is the point —
// it proves the ID the ACS will accept is the ID that actually went out on the
// wire, which is the whole basis of the InResponseTo check.
func authnRequestIDFrom(t *testing.T, location string) string {
	t.Helper()
	u, err := url.Parse(location)
	if err != nil {
		t.Fatalf("parse redirect %q: %v", location, err)
	}
	encoded := u.Query().Get("SAMLRequest")
	if encoded == "" {
		t.Fatalf("redirect %q carries no SAMLRequest", location)
	}
	deflated, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		t.Fatalf("SAMLRequest is not base64: %v", err)
	}
	inflated, err := io.ReadAll(flate.NewReader(strings.NewReader(string(deflated))))
	if err != nil {
		t.Fatalf("SAMLRequest is not DEFLATE-compressed: %v", err)
	}
	var req struct {
		ID string `xml:"ID,attr"`
	}
	if err := xml.Unmarshal(inflated, &req); err != nil {
		t.Fatalf("SAMLRequest is not XML: %v", err)
	}
	if req.ID == "" {
		t.Fatal("AuthnRequest carries no ID")
	}
	return req.ID
}

// compactJSON removes the insignificant whitespace jsonb reintroduces, so an
// assertion can match on `"key":"value"` regardless of how Postgres rendered
// the document.
func compactJSON(s string) string {
	var buf bytes.Buffer
	if err := json.Compact(&buf, []byte(s)); err != nil {
		return s
	}
	return buf.String()
}

func postForm(t *testing.T, target string, form url.Values) *http.Response {
	t.Helper()
	resp, err := http.Post(target, "application/x-www-form-urlencoded", strings.NewReader(form.Encode()))
	if err != nil {
		t.Fatalf("POST %s: %v", target, err)
	}
	return resp
}

// ---------------------------------------------------------------------------
// The whole flow, end to end
// ---------------------------------------------------------------------------

// TestSAMLLoginFlowMintsUsableToken is the design in one test: this SP issues
// an AuthnRequest, an IdP signs an assertion answering it, the ACS verifies it
// and returns a token, and that token drives the rest of the API through the
// pre-existing Principal/RequireRole seam with the role the operator mapped
// from an IdP group.
func TestSAMLLoginFlowMintsUsableToken(t *testing.T) {
	idp := newSAMLAPIIdP(t)
	ts, s := authTestServer(t, samlAPIEnv(idp, nil))

	// 1. SP-initiated login: a 303 to the IdP carrying a signed-or-not
	//    AuthnRequest whose ID this server is now waiting on.
	loginResp, err := noRedirectClient().Get(ts.URL + "/api/v1/auth/saml/login?relay_state=back-to-jobs")
	if err != nil {
		t.Fatal(err)
	}
	loginResp.Body.Close()
	if loginResp.StatusCode != http.StatusSeeOther {
		t.Fatalf("login status = %d, want 303", loginResp.StatusCode)
	}
	location := loginResp.Header.Get("Location")
	if !strings.HasPrefix(location, samlAPIIDPSSOURL) {
		t.Fatalf("login redirected to %q, want the IdP SSO URL %q", location, samlAPIIDPSSOURL)
	}
	if !strings.Contains(location, "RelayState=back-to-jobs") {
		t.Errorf("login redirect dropped the RelayState: %q", location)
	}
	requestID := authnRequestIDFrom(t, location)

	// 2. A response quoting a DIFFERENT request must not be accepted, even
	//    though it is correctly signed.
	wrongResp := postForm(t, ts.URL+"/api/v1/auth/saml/acs", url.Values{
		"SAMLResponse": {idp.response(t, requestID+"-nope", false)},
	})
	wrongResp.Body.Close()
	if wrongResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("ACS status for a mismatched InResponseTo = %d, want 401", wrongResp.StatusCode)
	}

	// 3. The real thing.
	assertion := idp.response(t, requestID, false)
	resp := postForm(t, ts.URL+"/api/v1/auth/saml/acs", url.Values{"SAMLResponse": {assertion}})
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("ACS status = %d, want 200", resp.StatusCode)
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
		t.Fatalf("ACS response = %+v, want a Bearer token", login)
	}
	if login.Sub != samlAPINameID {
		t.Errorf("sub = %q, want %q", login.Sub, samlAPINameID)
	}
	if len(login.Roles) != 1 || login.Roles[0] != api.RoleOperator {
		t.Errorf("roles = %v, want [%s] from the operator's role map", login.Roles, api.RoleOperator)
	}

	// 4. The token drives the API through the existing seam — including a
	//    route that requires the operator role, which is the role the IdP
	//    group mapped to.
	jobsResp := getWithToken(t, ts.URL+"/api/v1/jobs", login.Token)
	jobsResp.Body.Close()
	if jobsResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /api/v1/jobs with the SAML-minted token = %d, want 200", jobsResp.StatusCode)
	}

	// 5. Replay: the identical SAMLResponse must not work twice.
	replay := postForm(t, ts.URL+"/api/v1/auth/saml/acs", url.Values{"SAMLResponse": {assertion}})
	replay.Body.Close()
	if replay.StatusCode != http.StatusUnauthorized {
		t.Fatalf("replayed SAMLResponse status = %d, want 401", replay.StatusCode)
	}

	// 6. The audit trail: a success row naming the verified subject, and
	//    nothing anywhere containing the assertion.
	tenantID, err := s.ResolveTenantID(context.Background(), samlAPITenant)
	if err != nil {
		t.Fatal(err)
	}
	logs, err := s.ListAuditLog(context.Background(), store.ForTenant(tenantID), samlAPINameID, 20)
	if err != nil {
		t.Fatal(err)
	}
	var sawLogin bool
	for _, entry := range logs {
		if entry.Action == "auth.login" && entry.Actor == samlAPINameID {
			sawLogin = true
			// Whitespace-insensitive: the meta comes back through jsonb, which
			// re-renders the document with a space after each colon.
			if !strings.Contains(compactJSON(string(entry.Meta)), `"provider":"saml"`) {
				t.Errorf("auth.login meta does not name the saml provider: %s", entry.Meta)
			}
		}
		assertNoAssertionInAudit(t, entry.Meta, assertion)
	}
	if !sawLogin {
		t.Errorf("no auth.login audit row for %q; a successful SAML login must be journaled", samlAPINameID)
	}
}

// assertNoAssertionInAudit is the check the LDAP work applied to passwords,
// pointed at the SAMLResponse: those bytes are a credential for their validity
// window, so no fragment of them may reach a row an operator can read back
// over GET /api/v1/audit-logs.
func assertNoAssertionInAudit(t *testing.T, meta []byte, encodedAssertion string) {
	t.Helper()
	text := string(meta)
	if strings.Contains(text, encodedAssertion) {
		t.Errorf("the base64 SAMLResponse reached the audit log: %s", text)
	}
	// A prefix check catches a truncated/excerpted copy too.
	if len(encodedAssertion) > 64 && strings.Contains(text, encodedAssertion[:64]) {
		t.Errorf("an excerpt of the SAMLResponse reached the audit log: %s", text)
	}
	for _, marker := range []string{"saml:Assertion", "SignatureValue", "SAMLResponse"} {
		if strings.Contains(text, marker) {
			t.Errorf("audit meta contains assertion material (%q): %s", marker, text)
		}
	}
}

// TestSAMLACSRejectsUntrustedSigner: a cryptographically valid signature made
// with a key the operator never configured is a 401, and the failure is
// journaled without the document.
func TestSAMLACSRejectsUntrustedSigner(t *testing.T) {
	idp := newSAMLAPIIdP(t)
	ts, s := authTestServer(t, samlAPIEnv(idp, nil))

	loginResp, err := noRedirectClient().Get(ts.URL + "/api/v1/auth/saml/login")
	if err != nil {
		t.Fatal(err)
	}
	loginResp.Body.Close()
	requestID := authnRequestIDFrom(t, loginResp.Header.Get("Location"))

	forged := idp.response(t, requestID, true)
	resp := postForm(t, ts.URL+"/api/v1/auth/saml/acs", url.Values{"SAMLResponse": {forged}})
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("ACS status for an assertion signed by an untrusted key = %d, want 401", resp.StatusCode)
	}

	tenantID, err := s.ResolveTenantID(context.Background(), samlAPITenant)
	if err != nil {
		t.Fatal(err)
	}
	logs, err := s.ListAuditLog(context.Background(), store.ForTenant(tenantID), samlAPIIDPEntity, 20)
	if err != nil {
		t.Fatal(err)
	}
	var sawFailure bool
	for _, entry := range logs {
		if entry.Action == "auth.login_failed" {
			sawFailure = true
			if entry.Actor != "saml:unauthenticated" {
				t.Errorf("failed-login actor = %q, want saml:unauthenticated — an unverified assertion "+
					"must not put a claimed identity in the actor column", entry.Actor)
			}
		}
		assertNoAssertionInAudit(t, entry.Meta, forged)
	}
	if !sawFailure {
		t.Error("a rejected SAML assertion was not journaled")
	}
}

// TestSAMLACSGuards covers the malformed-request paths that never reach
// verification.
func TestSAMLACSGuards(t *testing.T) {
	idp := newSAMLAPIIdP(t)

	t.Run("no SAMLResponse field", func(t *testing.T) {
		ts, _ := authTestServer(t, samlAPIEnv(idp, nil))
		resp := postForm(t, ts.URL+"/api/v1/auth/saml/acs", url.Values{"nope": {"x"}})
		resp.Body.Close()
		if resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("status = %d, want 400", resp.StatusCode)
		}
	})

	t.Run("SAMLResponse that is not base64", func(t *testing.T) {
		ts, _ := authTestServer(t, samlAPIEnv(idp, nil))
		resp := postForm(t, ts.URL+"/api/v1/auth/saml/acs", url.Values{"SAMLResponse": {"!!!not base64!!!"}})
		resp.Body.Close()
		if resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("status = %d, want 401", resp.StatusCode)
		}
	})

	t.Run("no MOVEXA_JWT_SECRET means nothing can be minted", func(t *testing.T) {
		ts, _ := authTestServer(t, samlAPIEnv(idp, map[string]string{"MOVEXA_JWT_SECRET": ""}))
		resp := postForm(t, ts.URL+"/api/v1/auth/saml/acs", url.Values{"SAMLResponse": {"anything"}})
		resp.Body.Close()
		if resp.StatusCode != http.StatusServiceUnavailable {
			t.Fatalf("status = %d, want 503", resp.StatusCode)
		}
	})

	t.Run("an assertion naming no known tenant is refused", func(t *testing.T) {
		ts, _ := authTestServer(t, samlAPIEnv(idp, map[string]string{
			auth.EnvSAMLDefaultTenant: "a-tenant-that-does-not-exist",
		}))
		loginResp, err := noRedirectClient().Get(ts.URL + "/api/v1/auth/saml/login")
		if err != nil {
			t.Fatal(err)
		}
		loginResp.Body.Close()
		requestID := authnRequestIDFrom(t, loginResp.Header.Get("Location"))
		resp := postForm(t, ts.URL+"/api/v1/auth/saml/acs", url.Values{
			"SAMLResponse": {idp.response(t, requestID, false)},
		})
		resp.Body.Close()
		// 403, not 401: the assertion verified, the tenant did not resolve.
		if resp.StatusCode != http.StatusForbidden {
			t.Fatalf("status = %d, want 403 for a verified assertion with an unresolvable tenant",
				resp.StatusCode)
		}
	})
}

// TestSAMLLoginRejectsHostileRelayState: the route-level half of
// internal/auth's validateRelayState. A relay_state that would inject query
// parameters into the signed AuthnRequest is a 400 — the caller's mistake —
// and never a 303 carrying the injection.
func TestSAMLLoginRejectsHostileRelayState(t *testing.T) {
	idp := newSAMLAPIIdP(t)
	ts, _ := authTestServer(t, samlAPIEnv(idp, nil))

	for _, hostile := range []string{
		"x&SAMLRequest=YXR0YWNrZXI=",
		"x&SigAlg=weak",
		"a=b",
		"a#b",
		strings.Repeat("a", 600),
	} {
		resp, err := noRedirectClient().Get(ts.URL + "/api/v1/auth/saml/login?relay_state=" +
			url.QueryEscape(hostile))
		if err != nil {
			t.Fatal(err)
		}
		location := resp.Header.Get("Location")
		resp.Body.Close()
		if resp.StatusCode != http.StatusBadRequest {
			t.Errorf("relay_state %q gave status %d (Location %q), want 400",
				hostile, resp.StatusCode, location)
		}
		if location != "" {
			t.Errorf("a refused relay_state still produced a redirect: %q", location)
		}
	}

	// The benign case still redirects — on its own Server, because the five
	// refusals above have already eaten this route's per-IP burst (5) and a
	// 429 here would say nothing about relay-state handling. Each Server owns
	// its own limiterSet, so a second one starts with a full bucket.
	benignTS, _ := authTestServer(t, samlAPIEnv(idp, nil))
	resp, err := noRedirectClient().Get(benignTS.URL + "/api/v1/auth/saml/login?relay_state=back-to-jobs")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusSeeOther {
		t.Fatalf("a benign relay_state gave status %d, want 303", resp.StatusCode)
	}
}

// TestSAMLMetadataRoute: the document an operator hands their IdP.
func TestSAMLMetadataRoute(t *testing.T) {
	idp := newSAMLAPIIdP(t)
	ts, _ := authTestServer(t, samlAPIEnv(idp, nil))

	resp, err := http.Get(ts.URL + "/api/v1/auth/saml/metadata")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "application/xml") {
		t.Errorf("Content-Type = %q, want application/xml", ct)
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{samlAPISPEntityID, samlAPIACSURL, "AssertionConsumerService", "SPSSODescriptor"} {
		if !strings.Contains(string(body), want) {
			t.Errorf("metadata does not contain %q:\n%s", want, body)
		}
	}
	// No key pair is configured in this test, so the metadata must say so
	// rather than advertise a signing key it does not have.
	if !strings.Contains(string(body), `AuthnRequestsSigned="false"`) {
		t.Errorf("metadata should advertise AuthnRequestsSigned=false:\n%s", body)
	}
}

// TestSAMLRoutesWhenNotConfigured: all three routes answer 501 rather than
// panicking on a nil provider, and the ACS in particular does not 500.
func TestSAMLRoutesWhenNotConfigured(t *testing.T) {
	ts, _ := authTestServer(t, map[string]string{
		"MOVEXA_JWT_SECRET":  "s",
		auth.EnvSAMLEntityID: "",
	})

	get := func(path string) int {
		resp, err := noRedirectClient().Get(ts.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		return resp.StatusCode
	}
	if got := get("/api/v1/auth/saml/metadata"); got != http.StatusNotImplemented {
		t.Errorf("metadata status = %d, want 501", got)
	}
	if got := get("/api/v1/auth/saml/login"); got != http.StatusNotImplemented {
		t.Errorf("login status = %d, want 501", got)
	}
	resp := postForm(t, ts.URL+"/api/v1/auth/saml/acs", url.Values{"SAMLResponse": {"x"}})
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotImplemented {
		t.Errorf("acs status = %d, want 501", resp.StatusCode)
	}
}

// TestSAMLRateLimitIsAttached: the SAML routes carry the tighter per-IP limit,
// not just the general 100 rps one. Without it the ACS is a free XML-parsing
// and signature-verification workload for anyone who can reach the API.
func TestSAMLRateLimitIsAttached(t *testing.T) {
	idp := newSAMLAPIIdP(t)
	ts, _ := authTestServer(t, samlAPIEnv(idp, nil))

	form := url.Values{"SAMLResponse": {"not-a-real-assertion"}}
	sawLimit := false
	for range 20 {
		resp := postForm(t, ts.URL+"/api/v1/auth/saml/acs", form)
		resp.Body.Close()
		if resp.StatusCode == http.StatusTooManyRequests {
			sawLimit = true
			break
		}
	}
	if !sawLimit {
		t.Fatal("20 rapid ACS posts never produced a 429; the SAML rate limit is not wired")
	}
}

// TestSAMLLimiterIsSeparateFromLogin: a SAML flood must not lock legitimate
// LDAP logins out, and vice versa. They are different unauthenticated doors.
func TestSAMLLimiterIsSeparateFromLogin(t *testing.T) {
	idp := newSAMLAPIIdP(t)
	ts, _ := authTestServer(t, samlAPIEnv(idp, nil))

	// Exhaust the SAML bucket.
	form := url.Values{"SAMLResponse": {"junk"}}
	for range 20 {
		resp := postForm(t, ts.URL+"/api/v1/auth/saml/acs", form)
		resp.Body.Close()
	}
	// The login route must still answer on its own budget. LDAP is not
	// configured here, so the honest answer is 501 — what matters is that it
	// is not 429.
	resp := postJSON(t, ts.URL+"/api/v1/auth/login", map[string]string{"username": "a", "password": "b"})
	resp.Body.Close()
	if resp.StatusCode == http.StatusTooManyRequests {
		t.Fatal("exhausting the SAML rate limit also exhausted the login one; they share a bucket")
	}
}

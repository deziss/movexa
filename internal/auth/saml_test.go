package auth

import (
	"bytes"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/pem"
	"errors"
	"fmt"
	"log"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/beevik/etree"
	dsig "github.com/russellhaering/goxmldsig"
)

// ---------------------------------------------------------------------------
// An in-process SAML IdP.
//
// This is the whole point of this file. An earlier pass on SAML concluded it
// had to be deferred because "the signature-validation path cannot be verified
// offline". That is not true, and everything below is the counter-argument:
// XML-DSig is verifiable offline for exactly the same reason a self-signed
// JWKS makes the OIDC path verifiable offline. A signature scheme does not
// care whether the key it verifies against belongs to Okta or to a
// crypto/rsa.GenerateKey call three lines up; it only cares that the key the
// verifier was configured with is the key the signer used. So:
//
//   - an RSA key pair and a self-signed X.509 certificate are generated here,
//     in the test process, by crypto/x509;
//   - an IdP metadata document publishing that certificate is rendered as
//     real metadata XML and handed to the provider as its trust anchor;
//   - SAML Responses are built as real XML and signed with goxmldsig — the
//     same library, and the same canonicalization settings, that a real IdP
//     (and crewjam/saml's own IdP implementation) uses;
//   - the provider then verifies them through exactly the production code
//     path, with nothing stubbed out.
//
// No live IdP, no network, no checked-in fixture, and nothing skipped. The
// signature path this provider's security rests on runs on every `go test`.
// ---------------------------------------------------------------------------

// samlTestKeys are generated once for the package: RSA-2048 keygen is the
// slowest thing in these tests under -race, and every test needs the same two
// identities — the IdP the provider trusts, and an attacker who has their own
// perfectly valid key that the provider has never heard of.
var samlTestKeys = sync.OnceValues(func() (*rsa.PrivateKey, *rsa.PrivateKey) {
	trusted, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		panic(err)
	}
	attacker, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		panic(err)
	}
	return trusted, attacker
})

const (
	testSPEntityID = "https://movexa.test/saml/metadata"
	testACSURL     = "https://movexa.test/api/v1/auth/saml/acs"
	testIDPEntity  = "https://idp.test/saml/idp"
	testIDPSSOURL  = "https://idp.test/saml/sso"

	testGroupViewer   = "movexa-viewers"
	testGroupOperator = "movexa-operators"
	testRoleViewer    = "viewer"
	testRoleOperator  = "operator"

	testNameID = "alice@example.com"
)

type samlTestIdP struct {
	key      *rsa.PrivateKey
	certDER  []byte
	attacker *rsa.PrivateKey
	// attackerCertDER is a perfectly well-formed, self-signed certificate for
	// a key the provider was never configured with. Signatures made with it
	// must be refused — not because the crypto is wrong, but because the key
	// is not the operator's.
	attackerCertDER []byte
}

func newSAMLTestIdP(t *testing.T) *samlTestIdP {
	t.Helper()
	trusted, attacker := samlTestKeys()
	return &samlTestIdP{
		key:             trusted,
		certDER:         selfSignedCertDER(t, trusted, "idp.test"),
		attacker:        attacker,
		attackerCertDER: selfSignedCertDER(t, attacker, "evil.test"),
	}
}

func selfSignedCertDER(t *testing.T, key *rsa.PrivateKey, cn string) []byte {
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

// metadataXML renders the IdP's SAML metadata: the document an operator
// downloads from their IdP and points MOVEXA_SAML_IDP_METADATA_FILE at. The
// signing certificate inside it is the provider's entire trust anchor.
func (idp *samlTestIdP) metadataXML() []byte {
	return []byte(fmt.Sprintf(`<?xml version="1.0" encoding="UTF-8"?>
<EntityDescriptor xmlns="urn:oasis:names:tc:SAML:2.0:metadata" entityID=%q>
  <IDPSSODescriptor protocolSupportEnumeration="urn:oasis:names:tc:SAML:2.0:protocol" WantAuthnRequestsSigned="false">
    <KeyDescriptor use="signing">
      <KeyInfo xmlns="http://www.w3.org/2000/09/xmldsig#">
        <X509Data>
          <X509Certificate>%s</X509Certificate>
        </X509Data>
      </KeyInfo>
    </KeyDescriptor>
    <NameIDFormat>urn:oasis:names:tc:SAML:1.1:nameid-format:emailAddress</NameIDFormat>
    <SingleSignOnService Binding="urn:oasis:names:tc:SAML:2.0:bindings:HTTP-Redirect" Location=%q/>
    <SingleSignOnService Binding="urn:oasis:names:tc:SAML:2.0:bindings:HTTP-POST" Location=%q/>
  </IDPSSODescriptor>
</EntityDescriptor>`,
		testIDPEntity,
		base64.StdEncoding.EncodeToString(idp.certDER),
		testIDPSSOURL, testIDPSSOURL))
}

// newSAMLTestProvider builds a provider against idp with the standard test
// role map, applying mutate to the config first.
func newSAMLTestProvider(t *testing.T, idp *samlTestIdP, mutate func(*SAMLConfig)) *SAMLProvider {
	t.Helper()
	roleMap, err := ParseRoleMap(testGroupViewer + ":" + testRoleViewer + "," + testGroupOperator + ":" + testRoleOperator)
	if err != nil {
		t.Fatal(err)
	}
	cfg := SAMLConfig{
		EntityID:       testSPEntityID,
		ACSURL:         testACSURL,
		IDPMetadataXML: idp.metadataXML(),
		RolesAttribute: defaultRolesAttribute,
		RoleMap:        roleMap,
		ClockSkew:      defaultClockSkew,
		RequestTTL:     defaultSAMLRequestTTL,
	}
	if mutate != nil {
		mutate(&cfg)
	}
	p, err := NewSAMLProvider(cfg)
	if err != nil {
		t.Fatalf("NewSAMLProvider: %v", err)
	}
	return p
}

// ---------------------------------------------------------------------------
// Building SAML Responses
// ---------------------------------------------------------------------------

// samlResponseSpec describes a SAMLResponse to build. Every field a security
// check reads is settable so that each check can be tested by tampering with
// exactly one thing.
type samlResponseSpec struct {
	requestID string

	// Assertion contents.
	nameID       string
	audience     string
	recipient    string
	destination  string
	issuer       string
	statusCode   string
	groupsAttr   string
	groups       []string
	assertionID  string
	issueInstant time.Time
	notBefore    time.Time
	notOnOrAfter time.Time
	scNotOnAfter time.Time

	// Signing.
	signAssertion    bool
	signResponse     bool
	signWithAttacker bool
	signatureMethod  string

	// mutate runs on the finished document, after signing — the hook every
	// tamper and XML-Signature-Wrapping case uses.
	mutate func(t *testing.T, response *etree.Element)
}

// defaults fills a spec with a response that must be accepted, so each test
// changes only what it is about.
func (idp *samlTestIdP) defaults(requestID string) samlResponseSpec {
	now := time.Now().UTC()
	return samlResponseSpec{
		requestID:       requestID,
		nameID:          testNameID,
		audience:        testSPEntityID,
		recipient:       testACSURL,
		destination:     testACSURL,
		issuer:          testIDPEntity,
		statusCode:      "urn:oasis:names:tc:SAML:2.0:status:Success",
		groupsAttr:      defaultRolesAttribute,
		groups:          []string{testGroupViewer},
		assertionID:     "_assertion-" + fmt.Sprint(now.UnixNano()),
		issueInstant:    now,
		notBefore:       now.Add(-time.Minute),
		notOnOrAfter:    now.Add(5 * time.Minute),
		scNotOnAfter:    now.Add(5 * time.Minute),
		signAssertion:   true,
		signatureMethod: dsig.RSASHA256SignatureMethod,
	}
}

// build renders and signs the response and returns it base64-encoded, exactly
// as an IdP would put it in the SAMLResponse form field.
func (idp *samlTestIdP) build(t *testing.T, spec samlResponseSpec) string {
	t.Helper()
	return base64.StdEncoding.EncodeToString(idp.buildXML(t, spec))
}

func (idp *samlTestIdP) buildXML(t *testing.T, spec samlResponseSpec) []byte {
	t.Helper()

	// The Assertion is built and signed standalone, with its own namespace
	// declaration, before being placed in the Response. That is exactly what
	// crewjam/saml's own IdP implementation does, and it keeps exclusive
	// canonicalization from having to reason about inherited prefixes.
	assertionEl := parseElement(t, idp.assertionXML(spec))
	if spec.signAssertion {
		assertionEl = idp.sign(t, assertionEl, spec)
	}

	responseEl := parseElement(t, idp.responseXML(spec))
	responseEl.AddChild(assertionEl)
	if spec.signResponse {
		responseEl = idp.sign(t, responseEl, spec)
	}

	if spec.mutate != nil {
		spec.mutate(t, responseEl)
	}

	doc := etree.NewDocument()
	doc.SetRoot(responseEl)
	raw, err := doc.WriteToBytes()
	if err != nil {
		t.Fatalf("serialize response: %v", err)
	}
	return raw
}

func (idp *samlTestIdP) responseXML(spec samlResponseSpec) string {
	destination := ""
	if spec.destination != "" {
		destination = fmt.Sprintf(" Destination=%q", spec.destination)
	}
	inResponseTo := ""
	if spec.requestID != "" {
		inResponseTo = fmt.Sprintf(" InResponseTo=%q", spec.requestID)
	}
	return fmt.Sprintf(`<samlp:Response xmlns:samlp="urn:oasis:names:tc:SAML:2.0:protocol"`+
		` xmlns:saml="urn:oasis:names:tc:SAML:2.0:assertion"`+
		` ID="_response-%d" Version="2.0" IssueInstant=%q%s%s>`+
		`<saml:Issuer>%s</saml:Issuer>`+
		`<samlp:Status><samlp:StatusCode Value=%q/></samlp:Status>`+
		`</samlp:Response>`,
		time.Now().UnixNano(),
		spec.issueInstant.Format(time.RFC3339),
		destination, inResponseTo,
		spec.issuer, spec.statusCode)
}

func (idp *samlTestIdP) assertionXML(spec samlResponseSpec) string {
	var attrs strings.Builder
	if spec.groupsAttr != "" {
		attrs.WriteString(fmt.Sprintf(`<saml:AttributeStatement><saml:Attribute Name=%q `+
			`NameFormat="urn:oasis:names:tc:SAML:2.0:attrname-format:basic">`, spec.groupsAttr))
		for _, g := range spec.groups {
			attrs.WriteString("<saml:AttributeValue>" + g + "</saml:AttributeValue>")
		}
		attrs.WriteString(`</saml:Attribute></saml:AttributeStatement>`)
	}
	inResponseTo := ""
	if spec.requestID != "" {
		inResponseTo = fmt.Sprintf(" InResponseTo=%q", spec.requestID)
	}
	audience := ""
	if spec.audience != "" {
		audience = fmt.Sprintf(`<saml:AudienceRestriction><saml:Audience>%s</saml:Audience>`+
			`</saml:AudienceRestriction>`, spec.audience)
	}
	return fmt.Sprintf(`<saml:Assertion xmlns:saml="urn:oasis:names:tc:SAML:2.0:assertion"`+
		` ID=%q Version="2.0" IssueInstant=%q>`+
		`<saml:Issuer>%s</saml:Issuer>`+
		`<saml:Subject>`+
		`<saml:NameID Format="urn:oasis:names:tc:SAML:1.1:nameid-format:emailAddress">%s</saml:NameID>`+
		`<saml:SubjectConfirmation Method="urn:oasis:names:tc:SAML:2.0:cm:bearer">`+
		`<saml:SubjectConfirmationData NotOnOrAfter=%q Recipient=%q%s/>`+
		`</saml:SubjectConfirmation>`+
		`</saml:Subject>`+
		`<saml:Conditions NotBefore=%q NotOnOrAfter=%q>%s</saml:Conditions>`+
		`<saml:AuthnStatement AuthnInstant=%q>`+
		`<saml:AuthnContext><saml:AuthnContextClassRef>`+
		`urn:oasis:names:tc:SAML:2.0:ac:classes:PasswordProtectedTransport`+
		`</saml:AuthnContextClassRef></saml:AuthnContext></saml:AuthnStatement>`+
		`%s</saml:Assertion>`,
		spec.assertionID, spec.issueInstant.Format(time.RFC3339),
		spec.issuer,
		spec.nameID,
		spec.scNotOnAfter.Format(time.RFC3339), spec.recipient, inResponseTo,
		spec.notBefore.Format(time.RFC3339), spec.notOnOrAfter.Format(time.RFC3339), audience,
		spec.issueInstant.Format(time.RFC3339),
		attrs.String())
}

// sign envelopes an XML-DSig signature into el, using the trusted IdP key or
// (for the negative case) the attacker's.
func (idp *samlTestIdP) sign(t *testing.T, el *etree.Element, spec samlResponseSpec) *etree.Element {
	t.Helper()
	key, certDER := idp.key, idp.certDER
	if spec.signWithAttacker {
		key, certDER = idp.attacker, idp.attackerCertDER
	}
	method := spec.signatureMethod
	if method == "" {
		method = dsig.RSASHA256SignatureMethod
	}
	ctx, err := dsig.NewSigningContext(key, [][]byte{certDER})
	if err != nil {
		t.Fatalf("signing context: %v", err)
	}
	// Exclusive canonicalization with an empty prefix list: the setting
	// crewjam/saml uses on both the SP and IdP side, so a signature produced
	// here is byte-for-byte the shape production code expects.
	ctx.Canonicalizer = dsig.MakeC14N10ExclusiveCanonicalizerWithPrefixList("")
	if err := ctx.SetSignatureMethod(method); err != nil {
		t.Fatalf("set signature method %s: %v", method, err)
	}
	signed, err := ctx.SignEnveloped(el)
	if err != nil {
		t.Fatalf("sign: %v", err)
	}
	return signed
}

func parseElement(t *testing.T, x string) *etree.Element {
	t.Helper()
	doc := etree.NewDocument()
	if err := doc.ReadFromString(x); err != nil {
		t.Fatalf("parse XML: %v\n%s", err, x)
	}
	return doc.Root().Copy()
}

// issueRequest registers an AuthnRequest ID with the provider the way
// AuthnRequestURL does, without needing a redirect. Same-package test, so it
// reaches the tracker directly.
func issueRequest(p *SAMLProvider, id string) string {
	p.requests.issue(id)
	return id
}

// findAssertion returns the Response's direct Assertion child.
func findAssertion(t *testing.T, response *etree.Element) *etree.Element {
	t.Helper()
	for _, child := range response.ChildElements() {
		if child.Tag == "Assertion" {
			return child
		}
	}
	t.Fatal("response has no Assertion child")
	return nil
}

// removeChildElement detaches child from parent by identity.
//
// Not etree's own Element.RemoveChild, which is a trap here: it resolves the
// child's position from the cached index field on the token, and goxmldsig's
// SignEnveloped attaches the Signature with a raw `ret.Child = append(...)`
// that never sets that field. Element.Copy() then propagates the stale zero,
// so RemoveChild(signature) cheerfully removes child 0 — the Issuer — and
// leaves the signature in place. A test built on that silently stops testing
// what it says it tests.
func removeChildElement(t *testing.T, parent, child *etree.Element) {
	t.Helper()
	for i, c := range parent.Child {
		if c == child {
			parent.RemoveChildAt(i)
			return
		}
	}
	t.Fatalf("%s:%s is not a child of %s:%s", child.Space, child.Tag, parent.Space, parent.Tag)
}

// indexOf returns child's position in parent.Child, for the same reason
// removeChildElement exists: Element.Index() reads a cached field that
// SignEnveloped leaves stale.
func indexOf(t *testing.T, parent, child *etree.Element) int {
	t.Helper()
	for i, c := range parent.Child {
		if c == child {
			return i
		}
	}
	t.Fatalf("%s:%s is not a child of %s:%s", child.Space, child.Tag, parent.Space, parent.Tag)
	return -1
}

// findFirst returns the first descendant of el (or el itself) whose local name
// is tag.
func findFirst(el *etree.Element, tag string) *etree.Element {
	if el.Tag == tag {
		return el
	}
	for _, child := range el.ChildElements() {
		if got := findFirst(child, tag); got != nil {
			return got
		}
	}
	return nil
}

// ---------------------------------------------------------------------------
// The happy path, and every way it can be spoiled
// ---------------------------------------------------------------------------

func TestSAMLVerify(t *testing.T) {
	idp := newSAMLTestIdP(t)

	cases := []struct {
		name string
		// mutateCfg adjusts the provider's configuration.
		mutateCfg func(*SAMLConfig)
		// spec adjusts the response the IdP builds.
		spec func(*samlResponseSpec)
		// wantErr is true when Verify must reject.
		wantErr bool
		// wantErrContains, when set, must appear in the error text.
		wantErrContains string
		wantSubject     string
		wantRoles       []string
	}{
		{
			name:        "valid signed assertion",
			wantSubject: testNameID,
			wantRoles:   []string{testRoleViewer},
		},
		{
			name: "valid response-level signature, unsigned assertion",
			// The other legal shape: the IdP signs the Response, which covers
			// the assertion inside it, and the assertion carries no signature
			// of its own. ADFS does this.
			spec: func(s *samlResponseSpec) {
				s.signAssertion = false
				s.signResponse = true
			},
			wantSubject: testNameID,
			wantRoles:   []string{testRoleViewer},
		},

		// --- signature verification is mandatory ---------------------------
		{
			name:            "unsigned assertion in unsigned response",
			spec:            func(s *samlResponseSpec) { s.signAssertion = false },
			wantErr:         true,
			wantErrContains: "signature element not present",
		},
		{
			name: "assertion signed by an attacker-controlled key",
			// The key is real and the signature is cryptographically valid;
			// the certificate is simply not the one the operator configured.
			spec:            func(s *samlResponseSpec) { s.signWithAttacker = true },
			wantErr:         true,
			wantErrContains: "Could not verify certificate against trusted certs",
		},
		{
			name: "signed assertion whose attributes were edited afterwards",
			spec: func(s *samlResponseSpec) {
				s.mutate = func(t *testing.T, response *etree.Element) {
					value := findFirst(findAssertion(t, response), "AttributeValue")
					if value == nil {
						t.Fatal("no AttributeValue to tamper with")
					}
					value.SetText(testGroupOperator)
				}
			},
			wantErr:         true,
			wantErrContains: "Signature could not be verified",
		},
		{
			name: "signed assertion whose NameID was edited afterwards",
			spec: func(s *samlResponseSpec) {
				s.mutate = func(t *testing.T, response *etree.Element) {
					findFirst(findAssertion(t, response), "NameID").SetText("root@example.com")
				}
			},
			wantErr:         true,
			wantErrContains: "Signature could not be verified",
		},

		// --- binding correctness ------------------------------------------
		{
			name:            "InResponseTo names a request this SP never issued",
			spec:            func(s *samlResponseSpec) { s.requestID = "_id-nobody-issued" },
			wantErr:         true,
			wantErrContains: "InResponseTo",
		},
		{
			name: "assertion with no InResponseTo at all",
			spec: func(s *samlResponseSpec) { s.requestID = "" },
			// Rejected by the library's own Response-level check first.
			wantErr:         true,
			wantErrContains: "InResponseTo",
		},
		{
			name:            "Audience names a different service provider",
			spec:            func(s *samlResponseSpec) { s.audience = "https://someone-else.test/saml" },
			wantErr:         true,
			wantErrContains: "AudienceRestriction",
		},
		{
			name:            "no AudienceRestriction at all",
			spec:            func(s *samlResponseSpec) { s.audience = "" },
			wantErr:         true,
			wantErrContains: "AudienceRestriction",
		},
		{
			name:            "SubjectConfirmationData Recipient is not this SP's ACS URL",
			spec:            func(s *samlResponseSpec) { s.recipient = "https://evil.test/acs" },
			wantErr:         true,
			wantErrContains: "Recipient",
		},
		{
			name:            "Response Destination is not this SP's ACS URL",
			spec:            func(s *samlResponseSpec) { s.destination = "https://evil.test/acs" },
			wantErr:         true,
			wantErrContains: "Destination",
		},
		{
			name:            "Issuer is not the configured IdP",
			spec:            func(s *samlResponseSpec) { s.issuer = "https://other-idp.test/saml/idp" },
			wantErr:         true,
			wantErrContains: "Issuer",
		},
		{
			name: "Status is not Success",
			spec: func(s *samlResponseSpec) {
				s.statusCode = "urn:oasis:names:tc:SAML:2.0:status:Responder"
			},
			wantErr:         true,
			wantErrContains: "status:Responder",
		},
		{
			name: "no bearer SubjectConfirmation",
			// The Web Browser SSO profile mandates one. crewjam/saml only
			// loops over what it finds, so an assertion with none silently
			// skips the Recipient and InResponseTo checks — this provider
			// requires one explicitly.
			spec: func(s *samlResponseSpec) {
				s.mutate = func(t *testing.T, response *etree.Element) {
					assertion := findAssertion(t, response)
					subject := findFirst(assertion, "Subject")
					sc := findFirst(subject, "SubjectConfirmation")
					sc.CreateAttr("Method", "urn:oasis:names:tc:SAML:2.0:cm:holder-of-key")
				}
			},
			wantErr: true,
			// Reaching this check means the signature verified, so the
			// tamper has to be inside a re-signed document; instead the
			// mutation invalidates the signature, which is itself the point:
			// you cannot change the confirmation method of a signed
			// assertion. See TestSAMLBearerConfirmationIsMandatory for the
			// signed-but-confirmation-less case.
			wantErrContains: "Signature could not be verified",
		},

		// --- validity window ----------------------------------------------
		{
			name: "assertion Conditions expired long ago",
			spec: func(s *samlResponseSpec) {
				now := time.Now().UTC()
				s.notBefore = now.Add(-2 * time.Hour)
				s.notOnOrAfter = now.Add(-time.Hour)
				s.scNotOnAfter = now.Add(-time.Hour)
			},
			wantErr:         true,
			wantErrContains: "expired",
		},
		{
			name: "assertion is not valid until the future",
			spec: func(s *samlResponseSpec) {
				now := time.Now().UTC()
				s.notBefore = now.Add(time.Hour)
				s.notOnOrAfter = now.Add(2 * time.Hour)
				s.scNotOnAfter = now.Add(2 * time.Hour)
			},
			wantErr:         true,
			wantErrContains: "not yet valid",
		},
		{
			name: "expiry inside this provider's clock skew is accepted",
			spec: func(s *samlResponseSpec) {
				now := time.Now().UTC()
				s.notOnOrAfter = now.Add(-30 * time.Second)
				s.scNotOnAfter = now.Add(-30 * time.Second)
			},
			wantSubject: testNameID,
			wantRoles:   []string{testRoleViewer},
		},
		{
			name: "expiry outside this provider's clock skew but inside the library's is refused",
			// The load-bearing case for enforceValidityWindow: crewjam/saml's
			// package-global saml.MaxClockSkew is 180s, so an assertion that
			// expired 120s ago sails past the library. This provider's own
			// 60s bound is what refuses it.
			spec: func(s *samlResponseSpec) {
				now := time.Now().UTC()
				s.notOnOrAfter = now.Add(-120 * time.Second)
				s.scNotOnAfter = now.Add(-120 * time.Second)
			},
			wantErr:         true,
			wantErrContains: "expired",
		},

		// --- subject ------------------------------------------------------
		{
			name: "empty NameID with no subject attribute configured",
			spec: func(s *samlResponseSpec) { s.nameID = "" },
			// An empty NameID makes the assertion unusable as an identity even
			// though it is correctly signed.
			wantErr:         true,
			wantErrContains: "no usable subject",
		},
		{
			name:      "subject taken from a configured attribute instead of the NameID",
			mutateCfg: func(c *SAMLConfig) { c.SubjectAttribute = "upn" },
			spec: func(s *samlResponseSpec) {
				s.groupsAttr = "upn"
				s.groups = []string{"alice@corp.example"}
			},
			wantSubject: "alice@corp.example",
			wantRoles:   nil,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := newSAMLTestProvider(t, idp, tc.mutateCfg)
			requestID := issueRequest(p, "_req-"+fmt.Sprint(time.Now().UnixNano()))

			spec := idp.defaults(requestID)
			if tc.spec != nil {
				tc.spec(&spec)
			}

			identity, err := p.Verify(idp.build(t, spec))
			if tc.wantErr {
				if err == nil {
					t.Fatalf("Verify() accepted a response it must reject; identity = %+v", identity)
				}
				if !errors.Is(err, ErrInvalidCredentials) {
					t.Errorf("Verify() error = %v, want it to wrap ErrInvalidCredentials", err)
				}
				if tc.wantErrContains != "" && !strings.Contains(err.Error(), tc.wantErrContains) {
					t.Errorf("Verify() error = %q, want it to mention %q", err, tc.wantErrContains)
				}
				return
			}
			if err != nil {
				t.Fatalf("Verify() = %v, want success", err)
			}
			if identity.Subject != tc.wantSubject {
				t.Errorf("Subject = %q, want %q", identity.Subject, tc.wantSubject)
			}
			if !equalStrings(identity.Roles, tc.wantRoles) {
				t.Errorf("Roles = %v, want %v", identity.Roles, tc.wantRoles)
			}
		})
	}
}

// TestSAMLBearerConfirmationIsMandatory covers the case the table above cannot:
// an assertion that is *correctly signed* but carries no bearer
// SubjectConfirmation. Building it means removing the confirmation before
// signing, not after, so the signature stays valid and the check under test is
// the one that fires.
//
// crewjam/saml accepts this shape: its validation loops over the
// SubjectConfirmations present, so zero of them means zero checks — no
// Recipient check, no InResponseTo check, no NotOnOrAfter check. The assertion
// is still signed by the IdP, but it is no longer bound to *this* SP or to
// *this* login, which is exactly what a bearer confirmation is for. An
// assertion minted for a different relying party in the same IdP could be
// replayed here.
func TestSAMLBearerConfirmationIsMandatory(t *testing.T) {
	idp := newSAMLTestIdP(t)
	p := newSAMLTestProvider(t, idp, nil)
	requestID := issueRequest(p, "_req-bearer")

	spec := idp.defaults(requestID)
	// Build the assertion, strip the SubjectConfirmation, then sign what is
	// left — so the document that reaches Verify is properly signed.
	assertionEl := parseElement(t, idp.assertionXML(spec))
	subject := findFirst(assertionEl, "Subject")
	sc := findFirst(subject, "SubjectConfirmation")
	removeChildElement(t, subject, sc)
	signed := idp.sign(t, assertionEl, spec)

	responseEl := parseElement(t, idp.responseXML(spec))
	responseEl.AddChild(signed)
	doc := etree.NewDocument()
	doc.SetRoot(responseEl)
	raw, err := doc.WriteToBytes()
	if err != nil {
		t.Fatal(err)
	}

	_, err = p.Verify(base64.StdEncoding.EncodeToString(raw))
	if err == nil {
		t.Fatal("Verify() accepted a signed assertion with no bearer SubjectConfirmation")
	}
	if !strings.Contains(err.Error(), "SubjectConfirmation") {
		t.Errorf("Verify() error = %q, want it to name the missing SubjectConfirmation", err)
	}
}

// ---------------------------------------------------------------------------
// XML Signature Wrapping
// ---------------------------------------------------------------------------

// TestSAMLSignatureWrapping is the test the deferral decision said could not
// exist. Each case takes a *genuinely signed* assertion — signed by the key the
// provider trusts, verifying correctly on its own — and rearranges the document
// around it so that the signature still validates against one node while a
// naive parser would read a different, attacker-modified one. That is XML
// Signature Wrapping, and it is the vulnerability class SAML is famous for.
//
// The bar each case has to clear is one of two things, and the test records
// which: either the document is refused outright, or processing resolves
// unambiguously to the node that was actually signed and never to the
// smuggled one.
func TestSAMLSignatureWrapping(t *testing.T) {
	idp := newSAMLTestIdP(t)

	// evilAssertion returns a copy of the legitimately signed assertion with
	// attacker-chosen identity and group, for smuggling.
	evilAssertion := func(t *testing.T, signed *etree.Element, id string) *etree.Element {
		t.Helper()
		evil := signed.Copy()
		if id != "" {
			evil.CreateAttr("ID", id)
		}
		findFirst(evil, "NameID").SetText("attacker@evil.test")
		findFirst(evil, "AttributeValue").SetText(testGroupOperator)
		return evil
	}

	cases := []struct {
		name string
		// wrap rearranges the response. It receives the Response element with
		// exactly one signed Assertion child.
		wrap func(t *testing.T, response *etree.Element)
		// wantErr: the document must be refused.
		wantErr bool
		// wantErrContains, when set, must appear in the rejection.
		wantErrContains string
		// wantSmuggledIdentity flips the accepted-case expectation to "the
		// smuggled assertion won" — used only by the control case, where the
		// smuggled assertion is legitimately signed and winning is correct.
		wantSmuggledIdentity bool
	}{
		{
			// XSW-1: smuggle an unsigned, attacker-authored assertion in as a
			// *sibling* of the signed one, placed first so a "take the first
			// Assertion" parser would read it.
			//
			// Expected outcome: accepted, but resolved to the signed
			// assertion. crewjam/saml validates each candidate Assertion's
			// signature before unmarshalling it and discards the ones that
			// fail, so the smuggled one is never a source of attributes.
			name: "XSW-1: unsigned sibling assertion inserted before the signed one",
			wrap: func(t *testing.T, response *etree.Element) {
				signed := findAssertion(t, response)
				evil := evilAssertion(t, signed, "_evil-sibling")
				// Strip the copied signature: this variant is the "just add
				// another assertion" attack.
				if sig := findFirst(evil, "Signature"); sig != nil {
					removeChildElement(t, evil, sig)
				}
				response.InsertChildAt(indexOf(t, response, signed), evil)
			},
		},
		{
			// Control for XSW-1, and the reason XSW-1 cannot pass vacuously:
			// the *same* smuggled assertion, placed in the *same* position,
			// is accepted the moment the IdP genuinely signs it. So the
			// smuggled node in XSW-1 is a structurally complete, otherwise
			// acceptable assertion, and the only thing keeping it out is the
			// missing signature.
			//
			// It also records a real property of crewjam/saml worth knowing:
			// with two validly-signed assertions it returns the first in
			// document order. That is not a vulnerability — both were signed
			// by the operator's IdP — but it does mean document order decides,
			// so an IdP that can be induced to sign attacker-chosen content
			// is not contained by ordering.
			name: "control: the same smuggled assertion IS accepted once the IdP signs it",
			wrap: func(t *testing.T, response *etree.Element) {
				signed := findAssertion(t, response)
				evil := evilAssertion(t, signed, "_evil-signed")
				if sig := findFirst(evil, "Signature"); sig != nil {
					removeChildElement(t, evil, sig)
				}
				// Re-sign the attacker's assertion with the IdP's own key.
				resigned := idp.sign(t, evil, samlResponseSpec{signatureMethod: dsig.RSASHA256SignatureMethod})
				response.InsertChildAt(indexOf(t, response, signed), resigned)
			},
			// Accepted, and resolving to the smuggled-but-signed assertion —
			// asserted specially below rather than through the shared
			// signed-node expectation.
			wantSmuggledIdentity: true,
		},
		{
			// XSW-2: classic wrapping. The attacker's assertion *keeps the
			// signed assertion's ID* and carries a copy of its Signature, and
			// the original signed assertion is smuggled inside it (under
			// Advice, a legal SAML child element). The reference URI therefore
			// still names the ID of the element being validated, so the
			// "does the signature reference this element?" check passes — and
			// only the digest stands between this and a full bypass.
			name: "XSW-2: attacker assertion reuses the signed assertion's ID and wraps the original",
			wrap: func(t *testing.T, response *etree.Element) {
				signed := findAssertion(t, response)
				original := signed.Copy()
				evil := evilAssertion(t, signed, "") // keeps the signed ID
				advice := etree.NewElement("saml:Advice")
				advice.AddChild(original)
				evil.InsertChildAt(0, advice)
				response.InsertChildAt(indexOf(t, response, signed), evil)
				removeChildElement(t, response, signed)
			},
			wantErr:         true,
			wantErrContains: "Signature could not be verified",
		},
		{
			// XSW-3: same wrapping, but the attacker's assertion keeps its own
			// distinct ID. Now the copied Signature's reference URI names a
			// node that is *not* the element being validated, which is the
			// case goxmldsig's findSignature exists to catch.
			name: "XSW-3: wrapped original with the attacker assertion keeping its own ID",
			wrap: func(t *testing.T, response *etree.Element) {
				signed := findAssertion(t, response)
				original := signed.Copy()
				evil := evilAssertion(t, signed, "_evil-own-id")
				advice := etree.NewElement("saml:Advice")
				advice.AddChild(original)
				evil.InsertChildAt(0, advice)
				response.InsertChildAt(indexOf(t, response, signed), evil)
				removeChildElement(t, response, signed)
			},
			wantErr:         true,
			wantErrContains: "Missing signature referencing the top-level element",
		},
		{
			// XSW-4: two Signature elements on one assertion. etree sees both;
			// encoding/xml, unmarshalling into a single field, sees the last.
			// A verifier that disagrees with itself about which signature it
			// checked is exploitable, so the ambiguity itself must be refused.
			name: "XSW-4: a second Signature element appended to the signed assertion",
			wrap: func(t *testing.T, response *etree.Element) {
				signed := findAssertion(t, response)
				sig := findFirst(signed, "Signature")
				if sig == nil {
					t.Fatal("no Signature to duplicate")
				}
				signed.AddChild(sig.Copy())
			},
			wantErr:         true,
			wantErrContains: "expected at most one",
		},
		{
			// XSW-5: the same traversal-vs-unmarshal ambiguity one level down —
			// a duplicated SignatureValue inside a single Signature. etree
			// enumerates two, encoding/xml keeps the last. goxmldsig's shape
			// validation is what refuses it.
			name: "XSW-5: duplicated SignatureValue inside the Signature",
			wrap: func(t *testing.T, response *etree.Element) {
				signed := findAssertion(t, response)
				sig := findFirst(signed, "Signature")
				value := findFirst(sig, "SignatureValue")
				if value == nil {
					t.Fatal("no SignatureValue to duplicate")
				}
				forged := value.Copy()
				forged.SetText(base64.StdEncoding.EncodeToString([]byte("forged")))
				sig.AddChild(forged)
			},
			wantErr:         true,
			wantErrContains: "Invalid Signature",
		},
		{
			// XSW-6: the Response-level variant. The whole legitimately signed
			// Response is smuggled inside a new, attacker-built Response whose
			// own Assertion is unsigned. Nothing at the top level is signed, so
			// there is no valid assertion among the Response's direct children.
			name: "XSW-6: the signed Response nested inside an attacker-built Response",
			wrap: func(t *testing.T, response *etree.Element) {
				signed := findAssertion(t, response)
				evil := evilAssertion(t, signed, "_evil-nested")
				if sig := findFirst(evil, "Signature"); sig != nil {
					removeChildElement(t, evil, sig)
				}
				// Bury the real, signed assertion where findChildren cannot
				// see it, and leave only the attacker's at the top level.
				extensions := etree.NewElement("samlp:Extensions")
				extensions.AddChild(signed.Copy())
				removeChildElement(t, response, signed)
				response.AddChild(extensions)
				response.AddChild(evil)
			},
			wantErr:         true,
			wantErrContains: "signature element not present",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := newSAMLTestProvider(t, idp, nil)
			requestID := issueRequest(p, "_req-xsw-"+fmt.Sprint(time.Now().UnixNano()))

			spec := idp.defaults(requestID)
			spec.mutate = func(t *testing.T, response *etree.Element) { tc.wrap(t, response) }

			// Sanity check first: the same response *without* the wrapping must
			// verify, so a passing test cannot be an accident of a response
			// that was broken to begin with.
			clean := idp.defaults(issueRequest(p, "_req-xsw-clean-"+fmt.Sprint(time.Now().UnixNano())))
			if _, err := p.Verify(idp.build(t, clean)); err != nil {
				t.Fatalf("the unwrapped control response did not verify: %v", err)
			}

			identity, err := p.Verify(idp.build(t, spec))
			if tc.wantErr {
				if err == nil {
					t.Fatalf("Verify() accepted a signature-wrapped document; identity = %+v", identity)
				}
				if !errors.Is(err, ErrInvalidCredentials) {
					t.Errorf("Verify() error = %v, want it to wrap ErrInvalidCredentials", err)
				}
				if tc.wantErrContains != "" && !strings.Contains(err.Error(), tc.wantErrContains) {
					t.Errorf("Verify() error = %q, want it to mention %q", err, tc.wantErrContains)
				}
				return
			}
			// Accepted: it must have resolved to the *signed* node.
			if err != nil {
				t.Fatalf("Verify() = %v; this case is expected to resolve to the signed assertion", err)
			}
			if tc.wantSmuggledIdentity {
				if identity.Subject != "attacker@evil.test" {
					t.Errorf("Subject = %q, want the smuggled-but-signed assertion's subject; "+
						"if this fails the XSW-1 case may be passing because the smuggled assertion is "+
						"structurally unusable rather than because it is unsigned", identity.Subject)
				}
				if !equalStrings(identity.Roles, []string{testRoleOperator}) {
					t.Errorf("Roles = %v, want %v", identity.Roles, []string{testRoleOperator})
				}
				return
			}
			if identity.Subject != testNameID {
				t.Errorf("Subject = %q, want %q: processing resolved to the smuggled assertion",
					identity.Subject, testNameID)
			}
			if !equalStrings(identity.Roles, []string{testRoleViewer}) {
				t.Errorf("Roles = %v, want %v: the smuggled assertion's group was mapped",
					identity.Roles, []string{testRoleViewer})
			}
		})
	}
}

// ---------------------------------------------------------------------------
// Algorithm allow-list — the XML-DSig equivalent of alg confusion
// ---------------------------------------------------------------------------

// TestSAMLAlgorithmAllowList: goxmldsig will happily verify an rsa-sha1
// signature and a SHA-1 digest, and exposes no setting to stop it —
// dsig.ValidationContext has three fields and none of them is an algorithm
// list. samlSignatureVerifier is what stops it, and this is the test that says
// so.
func TestSAMLAlgorithmAllowList(t *testing.T) {
	idp := newSAMLTestIdP(t)

	cases := []struct {
		name            string
		spec            func(*samlResponseSpec)
		wantErr         bool
		wantErrContains string
	}{
		{
			name: "RSA-SHA256 is accepted",
			spec: func(s *samlResponseSpec) { s.signatureMethod = dsig.RSASHA256SignatureMethod },
		},
		{
			name: "RSA-SHA512 is accepted",
			spec: func(s *samlResponseSpec) { s.signatureMethod = dsig.RSASHA512SignatureMethod },
		},
		{
			name:            "RSA-SHA1 is refused",
			spec:            func(s *samlResponseSpec) { s.signatureMethod = dsig.RSASHA1SignatureMethod },
			wantErr:         true,
			wantErrContains: "SignatureMethod",
		},
		{
			name: "a second, weaker SignatureMethod smuggled into SignedInfo is refused",
			// The one that matters most. encoding/xml populates a non-slice
			// field from the LAST matching element, so a checker that stopped
			// at the first SignatureMethod would read "SHA-256" while
			// goxmldsig used "SHA-1". Requiring every occurrence to be
			// allow-listed closes the gap.
			spec: func(s *samlResponseSpec) {
				s.mutate = func(t *testing.T, response *etree.Element) {
					signedInfo := findFirst(findAssertion(t, response), "SignedInfo")
					weak := etree.NewElement("ds:SignatureMethod")
					weak.CreateAttr("Algorithm", dsig.RSASHA1SignatureMethod)
					signedInfo.AddChild(weak)
				}
			},
			wantErr:         true,
			wantErrContains: "SignatureMethod",
		},
		{
			name: "a SHA-1 DigestMethod is refused",
			// The digest is the only thing binding SignedInfo to the
			// assertion's actual bytes, so a weak digest under a strong
			// signature is still a forgeable assertion.
			spec: func(s *samlResponseSpec) {
				s.mutate = func(t *testing.T, response *etree.Element) {
					digest := findFirst(findAssertion(t, response), "DigestMethod")
					digest.CreateAttr("Algorithm", "http://www.w3.org/2000/09/xmldsig#sha1")
				}
			},
			wantErr:         true,
			wantErrContains: "DigestMethod",
		},
		{
			name: "an unknown SignatureMethod URI is refused",
			spec: func(s *samlResponseSpec) {
				s.mutate = func(t *testing.T, response *etree.Element) {
					method := findFirst(findAssertion(t, response), "SignatureMethod")
					method.CreateAttr("Algorithm", "http://example.invalid/trust-me")
				}
			},
			wantErr:         true,
			wantErrContains: "SignatureMethod",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := newSAMLTestProvider(t, idp, nil)
			spec := idp.defaults(issueRequest(p, "_req-alg-"+fmt.Sprint(time.Now().UnixNano())))
			tc.spec(&spec)

			_, err := p.Verify(idp.build(t, spec))
			if tc.wantErr {
				if err == nil {
					t.Fatal("Verify() accepted a document with a disallowed algorithm")
				}
				if !strings.Contains(err.Error(), tc.wantErrContains) {
					t.Errorf("Verify() error = %q, want it to mention %q", err, tc.wantErrContains)
				}
				return
			}
			if err != nil {
				t.Fatalf("Verify() = %v, want success", err)
			}
		})
	}
}

// TestSAMLNoSignatureMethodIsRefused guards the "an empty allow-list check is
// not a check" case: a Signature with no SignatureMethod element at all must
// not slip past checkSAMLSignatureAlgorithms by having nothing to reject.
func TestSAMLNoSignatureMethodIsRefused(t *testing.T) {
	el := parseElement(t, `<saml:Assertion xmlns:saml="urn:oasis:names:tc:SAML:2.0:assertion" ID="_a">`+
		`<ds:Signature xmlns:ds="http://www.w3.org/2000/09/xmldsig#"><ds:SignedInfo/></ds:Signature>`+
		`</saml:Assertion>`)
	err := checkSAMLSignatureAlgorithms(el)
	if err == nil {
		t.Fatal("checkSAMLSignatureAlgorithms accepted an element with no SignatureMethod")
	}
	if !strings.Contains(err.Error(), "no XML-DSig SignatureMethod") {
		t.Errorf("error = %q, want it to say no SignatureMethod was found", err)
	}
}

// ---------------------------------------------------------------------------
// Replay
// ---------------------------------------------------------------------------

// TestSAMLReplayIsRejected: a captured SAMLResponse, replayed byte for byte,
// must fail the second time. Nothing in crewjam/saml provides this — it checks
// InResponseTo against a list the caller supplies and has no opinion about
// when an entry leaves that list. authnRequestTracker is where the property
// actually comes from.
func TestSAMLReplayIsRejected(t *testing.T) {
	idp := newSAMLTestIdP(t)
	p := newSAMLTestProvider(t, idp, nil)
	requestID := issueRequest(p, "_req-replay")

	encoded := idp.build(t, idp.defaults(requestID))

	identity, err := p.Verify(encoded)
	if err != nil {
		t.Fatalf("first Verify() = %v, want success", err)
	}
	if identity.Subject != testNameID {
		t.Fatalf("Subject = %q, want %q", identity.Subject, testNameID)
	}
	if got := p.PendingRequestIDs(); got != 0 {
		t.Errorf("pending request IDs after a successful login = %d, want 0", got)
	}

	if _, err := p.Verify(encoded); err == nil {
		t.Fatal("second Verify() of the same SAMLResponse succeeded; the response is replayable")
	} else if !errors.Is(err, ErrInvalidCredentials) {
		t.Errorf("replay error = %v, want it to wrap ErrInvalidCredentials", err)
	}
}

// TestSAMLRequestIDExpires: an AuthnRequest the user never came back from must
// stop being acceptable, so a response captured from an abandoned login cannot
// be presented an hour later.
func TestSAMLRequestIDExpires(t *testing.T) {
	idp := newSAMLTestIdP(t)
	p := newSAMLTestProvider(t, idp, func(c *SAMLConfig) { c.RequestTTL = 50 * time.Millisecond })
	requestID := issueRequest(p, "_req-expiring")
	encoded := idp.build(t, idp.defaults(requestID))

	time.Sleep(120 * time.Millisecond)

	if _, err := p.Verify(encoded); err == nil {
		t.Fatal("Verify() accepted a response answering an expired AuthnRequest")
	}
	if got := p.PendingRequestIDs(); got != 0 {
		t.Errorf("pending request IDs after expiry = %d, want 0", got)
	}
}

func TestAuthnRequestTracker(t *testing.T) {
	now := time.Now()
	clock := func() time.Time { return now }
	tr := newAuthnRequestTracker(time.Minute, 3, clock)

	tr.issue("a")
	tr.issue("b")
	if got := tr.len(); got != 2 {
		t.Fatalf("len = %d, want 2", got)
	}
	if !tr.consume("a") {
		t.Error("consume(a) = false, want true")
	}
	if tr.consume("a") {
		t.Error("consume(a) twice = true; an ID must be single-use")
	}
	if tr.consume("") {
		t.Error(`consume("") = true; the empty ID must never match`)
	}

	// Capacity: the oldest entry is evicted rather than the new one refused.
	tr = newAuthnRequestTracker(time.Minute, 2, clock)
	tr.issue("one")
	now = now.Add(time.Second)
	tr.issue("two")
	now = now.Add(time.Second)
	tr.issue("three")
	if got := tr.len(); got != 2 {
		t.Fatalf("len after overflow = %d, want 2", got)
	}
	if tr.consume("one") {
		t.Error("the oldest ID survived eviction")
	}
	if !tr.consume("three") {
		t.Error("the newest ID was evicted instead of the oldest")
	}

	// TTL.
	tr = newAuthnRequestTracker(time.Minute, 8, clock)
	tr.issue("stale")
	now = now.Add(2 * time.Minute)
	if tr.consume("stale") {
		t.Error("an expired ID was still consumable")
	}
	if got := len(tr.ids()); got != 0 {
		t.Errorf("ids() after expiry = %d entries, want 0", got)
	}
}

// ---------------------------------------------------------------------------
// Role mapping — the same invariants OIDC and LDAP are held to
// ---------------------------------------------------------------------------

func TestSAMLRoleMapping(t *testing.T) {
	idp := newSAMLTestIdP(t)

	cases := []struct {
		name      string
		mutateCfg func(*SAMLConfig)
		groups    []string
		attrName  string
		wantRoles []string
	}{
		{
			name:      "a mapped group produces its role",
			groups:    []string{testGroupOperator},
			wantRoles: []string{testRoleOperator},
		},
		{
			name:      "an unmapped group produces nothing",
			groups:    []string{"some-unrelated-team"},
			wantRoles: nil,
		},
		{
			name:      "mapped and unmapped groups together produce only the mapped one",
			groups:    []string{"some-unrelated-team", testGroupViewer},
			wantRoles: []string{testRoleViewer},
		},
		{
			name:      "two groups mapping to two roles produce both, sorted",
			groups:    []string{testGroupOperator, testGroupViewer},
			wantRoles: []string{testRoleOperator, testRoleViewer},
		},
		{
			name:      "group matching is case-insensitive on the IdP's side",
			groups:    []string{strings.ToUpper(testGroupViewer)},
			wantRoles: []string{testRoleViewer},
		},
		{
			name: "an IdP group literally called admin grants nothing",
			// The invariant the whole package is built around: "admin"
			// satisfies every RequireRole check, so it must be unreachable
			// from anything an IdP says. ParseRoleMap refuses to map to it and
			// applyRoleMap filters it out, so a group named "admin" is simply
			// an unmapped group.
			groups:    []string{RoleAdmin},
			wantRoles: nil,
		},
		{
			name: "an assertion asserting the role name directly still grants nothing",
			// Same idea from the other direction: the attribute carries the
			// literal Movexa role name rather than an IdP group name. Without
			// a mapping entry it is still just an unmapped value.
			groups:    []string{testRoleOperator},
			wantRoles: nil,
		},
		{
			name:      "the attribute is matched by FriendlyName too",
			mutateCfg: func(c *SAMLConfig) { c.RolesAttribute = "MemberOf" },
			attrName:  "MemberOf",
			groups:    []string{testGroupViewer},
			wantRoles: []string{testRoleViewer},
		},
		{
			name:      "no roles attribute at all authenticates with no roles",
			groups:    nil,
			attrName:  "",
			wantRoles: nil,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := newSAMLTestProvider(t, idp, tc.mutateCfg)
			spec := idp.defaults(issueRequest(p, "_req-roles-"+fmt.Sprint(time.Now().UnixNano())))
			spec.groups = tc.groups
			if tc.attrName != "" || tc.groups == nil {
				spec.groupsAttr = tc.attrName
			}

			identity, err := p.Verify(idp.build(t, spec))
			if err != nil {
				t.Fatalf("Verify() = %v, want success", err)
			}
			if !equalStrings(identity.Roles, tc.wantRoles) {
				t.Errorf("Roles = %v, want %v", identity.Roles, tc.wantRoles)
			}
			for _, role := range identity.Roles {
				if strings.EqualFold(role, RoleAdmin) {
					t.Fatalf("a SAML assertion produced the reserved role %q", RoleAdmin)
				}
			}
		})
	}
}

// TestSAMLTenantName mirrors the OIDC/LDAP tenant contract: the provider
// reports the tenant it was TOLD, by name, and never resolves or validates it —
// internal/api does that and rejects a login naming no real tenant. So the two
// things worth testing here are that the name comes out of the *signed*
// attribute statement, and that an absent one produces an empty string (a
// rejected login downstream) rather than anything that could read as
// "all tenants".
func TestSAMLTenantName(t *testing.T) {
	idp := newSAMLTestIdP(t)

	const tenantAttr = "tenant_id"

	cases := []struct {
		name       string
		mutateCfg  func(*SAMLConfig)
		spec       func(*samlResponseSpec)
		wantTenant string
	}{
		{
			name:       "no tenant attribute configured and no default: empty, i.e. rejected downstream",
			wantTenant: "",
		},
		{
			name:       "a default with no attribute configured",
			mutateCfg:  func(c *SAMLConfig) { c.DefaultTenant = "acme" },
			wantTenant: "acme",
		},
		{
			name:      "read from the configured attribute",
			mutateCfg: func(c *SAMLConfig) { c.TenantAttribute = tenantAttr },
			spec: func(s *samlResponseSpec) {
				s.groupsAttr = tenantAttr
				s.groups = []string{"tenant-from-the-idp"}
			},
			wantTenant: "tenant-from-the-idp",
		},
		{
			name: "the attribute wins over the default",
			mutateCfg: func(c *SAMLConfig) {
				c.TenantAttribute = tenantAttr
				c.DefaultTenant = "fallback"
			},
			spec: func(s *samlResponseSpec) {
				s.groupsAttr = tenantAttr
				s.groups = []string{"explicit"}
			},
			wantTenant: "explicit",
		},
		{
			name: "the default applies when the assertion omits the attribute",
			mutateCfg: func(c *SAMLConfig) {
				c.TenantAttribute = tenantAttr
				c.DefaultTenant = "fallback"
			},
			spec:       func(s *samlResponseSpec) { s.groupsAttr = "something-else" },
			wantTenant: "fallback",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := newSAMLTestProvider(t, idp, tc.mutateCfg)
			spec := idp.defaults(issueRequest(p, "_req-tenant-"+fmt.Sprint(time.Now().UnixNano())))
			if tc.spec != nil {
				tc.spec(&spec)
			}
			identity, err := p.Verify(idp.build(t, spec))
			if err != nil {
				t.Fatalf("Verify() = %v, want success", err)
			}
			if identity.TenantName != tc.wantTenant {
				t.Errorf("TenantName = %q, want %q", identity.TenantName, tc.wantTenant)
			}
		})
	}
}

// TestSAMLTenantComesFromTheSignedAssertion: the tenant must be read from the
// assertion (which is signed) and never from the Response envelope (which need
// not be). Editing the attribute after signing must break verification rather
// than move the caller into another tenant.
func TestSAMLTenantComesFromTheSignedAssertion(t *testing.T) {
	idp := newSAMLTestIdP(t)
	const tenantAttr = "tenant_id"
	p := newSAMLTestProvider(t, idp, func(c *SAMLConfig) { c.TenantAttribute = tenantAttr })

	spec := idp.defaults(issueRequest(p, "_req-tenant-tamper"))
	spec.groupsAttr = tenantAttr
	spec.groups = []string{"tenant-a"}
	spec.mutate = func(t *testing.T, response *etree.Element) {
		findFirst(findAssertion(t, response), "AttributeValue").SetText("tenant-b")
	}

	identity, err := p.Verify(idp.build(t, spec))
	if err == nil {
		t.Fatalf("Verify() accepted an assertion whose tenant attribute was edited after signing; "+
			"resolved tenant = %q", identity.TenantName)
	}
	if !strings.Contains(err.Error(), "Signature could not be verified") {
		t.Errorf("Verify() error = %q, want a signature failure", err)
	}
}

// TestSAMLRoleMapCannotTargetAdmin: the operator-side half of the invariant.
// Configuring a SAML role map that grants "admin" is a startup error, not a
// silently-ignored line.
func TestSAMLRoleMapCannotTargetAdmin(t *testing.T) {
	idp := newSAMLTestIdP(t)
	for _, name := range samlEnvNames() {
		t.Setenv(name, "")
	}
	t.Setenv(EnvSAMLEntityID, testSPEntityID)
	t.Setenv(EnvSAMLACSURL, testACSURL)
	t.Setenv(EnvSAMLIDPMetadata, string(idp.metadataXML()))
	t.Setenv(EnvSAMLRoleMap, testGroupOperator+":"+RoleAdmin)

	_, enabled, err := SAMLConfigFromEnv()
	if !enabled {
		t.Fatal("SAMLConfigFromEnv() reported SAML disabled although the entity ID is set")
	}
	if err == nil {
		t.Fatal("SAMLConfigFromEnv() accepted a role map targeting the reserved admin role")
	}
	if !strings.Contains(err.Error(), RoleAdmin) {
		t.Errorf("error = %q, want it to name %q", err, RoleAdmin)
	}
}

// ---------------------------------------------------------------------------
// Nothing sensitive reaches a log line or an error string
// ---------------------------------------------------------------------------

// TestSAMLNeverLogsTheRawResponse: crewjam/saml's InvalidResponseError carries
// the *entire* raw SAMLResponse in a field alongside the real cause. Its
// Error() returns a fixed string precisely so that cannot leak, but anything
// that formats the struct with %+v — or that stores the error and later prints
// its fields — would ship a full assertion, complete with the subject's
// identity and group membership, into a log aggregator.
//
// The assertion body is also, functionally, a session credential for its
// validity window: anyone holding those bytes can present them to the ACS. So
// this is the same check the LDAP work applied to passwords, pointed at the
// SAMLResponse.
func TestSAMLNeverLogsTheRawResponse(t *testing.T) {
	idp := newSAMLTestIdP(t)
	p := newSAMLTestProvider(t, idp, nil)

	var logged bytes.Buffer
	prevOut, prevFlags := log.Writer(), log.Flags()
	log.SetOutput(&logged)
	t.Cleanup(func() {
		log.SetOutput(prevOut)
		log.SetFlags(prevFlags)
	})

	// A marker that appears only inside the assertion, nowhere in the config.
	const marker = "s3cret-marker-do-not-log@example.invalid"

	build := func(mutate func(*samlResponseSpec)) (encoded, raw string) {
		spec := idp.defaults(issueRequest(p, "_req-log-"+fmt.Sprint(time.Now().UnixNano())))
		spec.nameID = marker
		if mutate != nil {
			mutate(&spec)
		}
		xmlBytes := idp.buildXML(t, spec)
		return base64.StdEncoding.EncodeToString(xmlBytes), string(xmlBytes)
	}

	cases := []struct {
		name   string
		mutate func(*samlResponseSpec)
	}{
		{name: "successful verification", mutate: nil},
		{name: "unsigned assertion", mutate: func(s *samlResponseSpec) { s.signAssertion = false }},
		{name: "attacker key", mutate: func(s *samlResponseSpec) { s.signWithAttacker = true }},
		{name: "wrong audience", mutate: func(s *samlResponseSpec) { s.audience = "https://elsewhere.test" }},
		{name: "expired", mutate: func(s *samlResponseSpec) {
			s.notOnOrAfter = time.Now().UTC().Add(-time.Hour)
			s.scNotOnAfter = s.notOnOrAfter
		}},
		{name: "unknown request id", mutate: func(s *samlResponseSpec) { s.requestID = "_never-issued" }},
		{name: "tampered digest", mutate: func(s *samlResponseSpec) {
			s.mutate = func(t *testing.T, response *etree.Element) {
				findFirst(findAssertion(t, response), "DigestValue").SetText("AAAA")
			}
		}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			encoded, raw := build(tc.mutate)
			_, err := p.Verify(encoded)
			if err == nil {
				return
			}
			text := err.Error()
			if strings.Contains(text, encoded) {
				t.Errorf("Verify() error embeds the base64 SAMLResponse:\n%s", text)
			}
			if strings.Contains(text, raw) {
				t.Errorf("Verify() error embeds the raw SAMLResponse XML:\n%s", text)
			}
			if strings.Contains(text, marker) {
				t.Errorf("Verify() error leaks the assertion's subject:\n%s", text)
			}
			// A signed assertion's own XML fragment must not appear either.
			if strings.Contains(text, "<saml:Assertion") || strings.Contains(text, "SignatureValue") {
				t.Errorf("Verify() error embeds assertion XML:\n%s", text)
			}
		})
	}

	if got := logged.String(); strings.Contains(got, marker) {
		t.Errorf("the assertion's subject reached the log:\n%s", got)
	}
	if got := logged.String(); strings.Contains(got, "<saml:Assertion") {
		t.Errorf("raw assertion XML reached the log:\n%s", got)
	}
}

// ---------------------------------------------------------------------------
// Configuration, metadata, AuthnRequests
// ---------------------------------------------------------------------------

func TestSAMLMetadataAndAuthnRequest(t *testing.T) {
	idp := newSAMLTestIdP(t)
	spKey, spCertPEM, spKeyPEM := spKeyPairPEM(t)

	p := newSAMLTestProvider(t, idp, func(c *SAMLConfig) {
		c.SPCertPEM = spCertPEM
		c.SPKeyPEM = spKeyPEM
		c.SignatureMethod = dsig.RSASHA256SignatureMethod
	})

	metadata, err := p.Metadata()
	if err != nil {
		t.Fatalf("Metadata() = %v", err)
	}
	for _, want := range []string{
		testSPEntityID,
		testACSURL,
		base64.StdEncoding.EncodeToString(spKey.cert.Raw),
		"AssertionConsumerService",
	} {
		if !strings.Contains(string(metadata), want) {
			t.Errorf("SP metadata does not contain %q:\n%s", want, metadata)
		}
	}
	// The SP's *private* key must never appear in a document meant to be
	// handed to a third party.
	if strings.Contains(string(metadata), "PRIVATE KEY") ||
		strings.Contains(string(metadata), base64.StdEncoding.EncodeToString(x509MarshalPKCS1(t, spKey.key))) {
		t.Fatal("SP metadata contains private key material")
	}

	redirect, requestID, err := p.AuthnRequestURL("some-relay-state")
	if err != nil {
		t.Fatalf("AuthnRequestURL() = %v", err)
	}
	if !strings.HasPrefix(redirect, testIDPSSOURL) {
		t.Errorf("redirect = %q, want it to point at the IdP's SSO URL %q", redirect, testIDPSSOURL)
	}
	for _, want := range []string{"SAMLRequest=", "RelayState=some-relay-state", "SigAlg=", "Signature="} {
		if !strings.Contains(redirect, want) {
			t.Errorf("redirect %q is missing %q", redirect, want)
		}
	}
	if requestID == "" {
		t.Error("AuthnRequestURL() returned an empty request ID")
	}
	if got := p.PendingRequestIDs(); got != 1 {
		t.Errorf("pending request IDs after AuthnRequestURL = %d, want 1", got)
	}

	// The full loop: the ID this SP actually issued is the one the IdP quotes.
	identity, err := p.Verify(idp.build(t, idp.defaults(requestID)))
	if err != nil {
		t.Fatalf("Verify() of a response to a real AuthnRequest = %v", err)
	}
	if identity.Subject != testNameID {
		t.Errorf("Subject = %q, want %q", identity.Subject, testNameID)
	}
}

// TestSAMLRelayStateCannotInjectQueryParameters is a real bug in
// crewjam/saml's redirect binding, guarded here rather than worked around.
//
// AuthnRequest.Redirect builds the URL by concatenation and does not escape
// RelayState:
//
//	query += "&RelayState=" + relayState
//
// SigAlg and Signature are appended afterwards and the signature is computed
// over the whole query. So a RelayState containing "&" injects attacker-chosen
// parameters into an AuthnRequest that this SP signs with its own key — a
// signing oracle reachable from an unauthenticated GET, not merely a malformed
// URL. validateRelayState refuses the characters that make it possible.
func TestSAMLRelayStateCannotInjectQueryParameters(t *testing.T) {
	idp := newSAMLTestIdP(t)
	_, certPEM, keyPEM := spKeyPairPEM(t)
	p := newSAMLTestProvider(t, idp, func(c *SAMLConfig) {
		// A key pair, so the redirect really is signed and the injection would
		// really land under that signature.
		c.SPCertPEM, c.SPKeyPEM = certPEM, keyPEM
		c.SignatureMethod = dsig.RSASHA256SignatureMethod
	})

	hostile := []struct {
		name  string
		value string
	}{
		{name: "ampersand injects a parameter", value: "x&SigAlg=http://www.w3.org/2000/09/xmldsig%23rsa-sha1"},
		{name: "ampersand overrides the request", value: "x&SAMLRequest=YXR0YWNrZXI="},
		{name: "equals sign", value: "a=b"},
		{name: "question mark", value: "a?b"},
		{name: "hash truncates the query", value: "a#b"},
		{name: "percent starts an escape", value: "a%26b"},
		{name: "space", value: "a b"},
		{name: "newline", value: "a\nb"},
		{name: "over the length cap", value: strings.Repeat("a", maxRelayStateLen+1)},
	}
	for _, tc := range hostile {
		t.Run(tc.name, func(t *testing.T) {
			redirect, requestID, err := p.AuthnRequestURL(tc.value)
			if err == nil {
				t.Fatalf("AuthnRequestURL(%q) was accepted; redirect = %q", tc.value, redirect)
			}
			if redirect != "" || requestID != "" {
				t.Errorf("a rejected relay state still produced redirect=%q requestID=%q", redirect, requestID)
			}
			// A refused request must not have consumed tracker capacity — it
			// was never sent, so nothing is pending on it.
			if got := p.PendingRequestIDs(); got != 0 {
				t.Errorf("pending request IDs after a refused relay state = %d, want 0", got)
			}
		})
	}

	// The benign shapes a caller actually needs must still work, including the
	// encodings the doc comment tells them to use.
	for _, ok := range []string{"", "back-to-jobs", "aGVsbG8-d29ybGQ_", "deadbeef", "a.b_c~d-e"} {
		redirect, requestID, err := p.AuthnRequestURL(ok)
		if err != nil {
			t.Fatalf("AuthnRequestURL(%q) = %v, want success", ok, err)
		}
		if requestID == "" {
			t.Errorf("AuthnRequestURL(%q) returned no request ID", ok)
		}
		// Exactly one of each signed-redirect parameter: proof nothing was
		// injected alongside them.
		for _, param := range []string{"SAMLRequest=", "SigAlg=", "Signature="} {
			if n := strings.Count(redirect, param); n != 1 {
				t.Errorf("redirect for relay state %q contains %d copies of %q, want 1: %s",
					ok, n, param, redirect)
			}
		}
		if ok != "" && !strings.Contains(redirect, "RelayState="+ok) {
			t.Errorf("redirect for relay state %q did not carry it: %s", ok, redirect)
		}
	}
}

// TestSAMLMetadataWithoutAKeyPair: an SP with no key pair advertises that it
// does not sign requests, rather than advertising a key it does not have.
func TestSAMLMetadataWithoutAKeyPair(t *testing.T) {
	idp := newSAMLTestIdP(t)
	p := newSAMLTestProvider(t, idp, nil)

	metadata, err := p.Metadata()
	if err != nil {
		t.Fatalf("Metadata() = %v", err)
	}
	if !strings.Contains(string(metadata), `AuthnRequestsSigned="false"`) {
		t.Errorf("metadata should advertise AuthnRequestsSigned=false with no key pair:\n%s", metadata)
	}
	redirect, requestID, err := p.AuthnRequestURL("")
	if err != nil {
		t.Fatalf("AuthnRequestURL() = %v", err)
	}
	if strings.Contains(redirect, "Signature=") {
		t.Errorf("an SP with no key pair produced a signed AuthnRequest: %q", redirect)
	}
	if requestID == "" {
		t.Error("AuthnRequestURL() returned an empty request ID")
	}
}

type spKeyPair struct {
	key  *rsa.PrivateKey
	cert *x509.Certificate
}

// spKeyPairPEM generates this SP's own signing key pair as the PEM files an
// operator would put on disk.
func spKeyPairPEM(t *testing.T) (*spKeyPair, []byte, []byte) {
	t.Helper()
	// Reuse the attacker key as the SP's own: it is just "a second RSA key
	// this provider does not verify anything against", and generating a third
	// 2048-bit key would double this test's runtime for no coverage.
	_, key := samlTestKeys()
	der := selfSignedCertDER(t, key, "movexa.test")
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})
	return &spKeyPair{key: key, cert: cert}, certPEM, keyPEM
}

func x509MarshalPKCS1(t *testing.T, key *rsa.PrivateKey) []byte {
	t.Helper()
	return x509.MarshalPKCS1PrivateKey(key)
}

func TestParseSPKeyPair(t *testing.T) {
	_, certPEM, keyPEM := spKeyPairPEM(t)

	t.Run("PKCS#8 round trip", func(t *testing.T) {
		signer, cert, err := parseSPKeyPair(certPEM, keyPEM)
		if err != nil {
			t.Fatalf("parseSPKeyPair() = %v", err)
		}
		if signer == nil || cert == nil {
			t.Fatal("parseSPKeyPair() returned nils")
		}
	})

	t.Run("PKCS#1 is accepted too", func(t *testing.T) {
		_, key := samlTestKeys()
		pkcs1 := pem.EncodeToMemory(&pem.Block{
			Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key),
		})
		if _, _, err := parseSPKeyPair(certPEM, pkcs1); err != nil {
			t.Fatalf("parseSPKeyPair() with a PKCS#1 key = %v", err)
		}
	})

	t.Run("a key that does not match the certificate is refused", func(t *testing.T) {
		mismatched, _ := samlTestKeys() // the IdP key, not the SP's
		der, err := x509.MarshalPKCS8PrivateKey(mismatched)
		if err != nil {
			t.Fatal(err)
		}
		wrong := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})
		_, _, err = parseSPKeyPair(certPEM, wrong)
		if err == nil {
			t.Fatal("parseSPKeyPair() accepted a key that does not match the certificate")
		}
		if !strings.Contains(err.Error(), "does not match") {
			t.Errorf("error = %q, want it to say the key does not match", err)
		}
	})

	t.Run("garbage is refused", func(t *testing.T) {
		if _, _, err := parseSPKeyPair([]byte("not pem"), keyPEM); err == nil {
			t.Error("parseSPKeyPair() accepted a non-PEM certificate")
		}
		if _, _, err := parseSPKeyPair(certPEM, []byte("not pem")); err == nil {
			t.Error("parseSPKeyPair() accepted a non-PEM key")
		}
	})
}

func TestParseIDPMetadata(t *testing.T) {
	idp := newSAMLTestIdP(t)
	good := idp.metadataXML()

	t.Run("a real EntityDescriptor parses", func(t *testing.T) {
		entity, err := ParseIDPMetadata(good)
		if err != nil {
			t.Fatalf("ParseIDPMetadata() = %v", err)
		}
		if entity.EntityID != testIDPEntity {
			t.Errorf("EntityID = %q, want %q", entity.EntityID, testIDPEntity)
		}
	})

	t.Run("an EntitiesDescriptor wrapper is unwrapped", func(t *testing.T) {
		inner := strings.SplitN(string(good), "\n", 2)[1]
		federation := `<?xml version="1.0" encoding="UTF-8"?>` +
			`<EntitiesDescriptor xmlns="urn:oasis:names:tc:SAML:2.0:metadata" Name="urn:test:federation">` +
			`<EntityDescriptor entityID="https://not-an-idp.test/sp">` +
			`<SPSSODescriptor protocolSupportEnumeration="urn:oasis:names:tc:SAML:2.0:protocol"/>` +
			`</EntityDescriptor>` +
			strings.TrimPrefix(inner, `<?xml version="1.0" encoding="UTF-8"?>`) +
			`</EntitiesDescriptor>`
		entity, err := ParseIDPMetadata([]byte(federation))
		if err != nil {
			t.Fatalf("ParseIDPMetadata() on federation metadata = %v", err)
		}
		if entity.EntityID != testIDPEntity {
			t.Errorf("EntityID = %q, want the IdP entity %q", entity.EntityID, testIDPEntity)
		}
	})

	badCases := []struct {
		name string
		raw  string
		want string
	}{
		{name: "empty", raw: "", want: "empty"},
		{name: "not XML", raw: "hello", want: ""},
		{
			name: "no signing certificate",
			raw: `<EntityDescriptor xmlns="urn:oasis:names:tc:SAML:2.0:metadata" entityID="https://idp.test/x">` +
				`<IDPSSODescriptor protocolSupportEnumeration="urn:oasis:names:tc:SAML:2.0:protocol">` +
				`<SingleSignOnService Binding="urn:oasis:names:tc:SAML:2.0:bindings:HTTP-Redirect" ` +
				`Location="https://idp.test/sso"/></IDPSSODescriptor></EntityDescriptor>`,
			want: "no signing certificate",
		},
		{
			name: "an SP's metadata, not an IdP's",
			raw: `<EntityDescriptor xmlns="urn:oasis:names:tc:SAML:2.0:metadata" entityID="https://sp.test/x">` +
				`<SPSSODescriptor protocolSupportEnumeration="urn:oasis:names:tc:SAML:2.0:protocol"/>` +
				`</EntityDescriptor>`,
			want: "IDPSSODescriptor",
		},
		{name: "no entityID", raw: `<EntityDescriptor xmlns="urn:oasis:names:tc:SAML:2.0:metadata"/>`, want: "entityID"},
	}
	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ParseIDPMetadata([]byte(tc.raw))
			if err == nil {
				t.Fatal("ParseIDPMetadata() accepted unusable metadata")
			}
			if tc.want != "" && !strings.Contains(err.Error(), tc.want) {
				t.Errorf("error = %q, want it to mention %q", err, tc.want)
			}
		})
	}
}

func samlEnvNames() []string {
	return []string{
		EnvSAMLEntityID, EnvSAMLACSURL, EnvSAMLMetadataURL,
		EnvSAMLIDPMetadataFile, EnvSAMLIDPMetadata,
		EnvSAMLSPCertFile, EnvSAMLSPKeyFile, EnvSAMLSignatureMethod,
		EnvSAMLRolesAttribute, EnvSAMLSubjectAttribute, EnvSAMLRoleMap,
		EnvSAMLTenantAttr, EnvSAMLDefaultTenant,
		EnvSAMLClockSkew, EnvSAMLAllowIDPInitiated, EnvSAMLRequestTTL,
	}
}

func TestSAMLConfigFromEnv(t *testing.T) {
	idp := newSAMLTestIdP(t)
	metadataPath := filepath.Join(t.TempDir(), "idp-metadata.xml")
	if err := os.WriteFile(metadataPath, idp.metadataXML(), 0o600); err != nil {
		t.Fatal(err)
	}
	_, certPEM, keyPEM := spKeyPairPEM(t)
	certPath := filepath.Join(t.TempDir(), "sp.crt")
	keyPath := filepath.Join(t.TempDir(), "sp.key")
	if err := os.WriteFile(certPath, certPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyPath, keyPEM, 0o600); err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name        string
		env         map[string]string
		wantEnabled bool
		wantErr     bool
		errContains string
		check       func(*testing.T, SAMLConfig)
	}{
		{
			name:        "unset is simply disabled",
			env:         nil,
			wantEnabled: false,
		},
		{
			name: "metadata from a file",
			env: map[string]string{
				EnvSAMLEntityID:        testSPEntityID,
				EnvSAMLACSURL:          testACSURL,
				EnvSAMLIDPMetadataFile: metadataPath,
				EnvSAMLRoleMap:         testGroupOperator + ":" + testRoleOperator,
			},
			wantEnabled: true,
			check: func(t *testing.T, cfg SAMLConfig) {
				if len(cfg.IDPMetadataXML) == 0 {
					t.Error("IDPMetadataXML is empty")
				}
				if cfg.RolesAttribute != defaultRolesAttribute {
					t.Errorf("RolesAttribute = %q, want the default %q", cfg.RolesAttribute, defaultRolesAttribute)
				}
				if cfg.ClockSkew != defaultClockSkew {
					t.Errorf("ClockSkew = %s, want %s", cfg.ClockSkew, defaultClockSkew)
				}
				if cfg.AllowIDPInitiated {
					t.Error("AllowIDPInitiated defaulted to true; it must default to false")
				}
				if got := cfg.RoleMap[testGroupOperator]; len(got) != 1 || got[0] != testRoleOperator {
					t.Errorf("RoleMap[%s] = %v", testGroupOperator, got)
				}
			},
		},
		{
			name: "metadata inline as XML",
			env: map[string]string{
				EnvSAMLEntityID:    testSPEntityID,
				EnvSAMLACSURL:      testACSURL,
				EnvSAMLIDPMetadata: string(idp.metadataXML()),
			},
			wantEnabled: true,
			check: func(t *testing.T, cfg SAMLConfig) {
				if !strings.Contains(string(cfg.IDPMetadataXML), testIDPEntity) {
					t.Error("inline metadata was not carried through")
				}
			},
		},
		{
			name: "metadata inline as base64",
			env: map[string]string{
				EnvSAMLEntityID:    testSPEntityID,
				EnvSAMLACSURL:      testACSURL,
				EnvSAMLIDPMetadata: base64.StdEncoding.EncodeToString(idp.metadataXML()),
			},
			wantEnabled: true,
			check: func(t *testing.T, cfg SAMLConfig) {
				if !strings.Contains(string(cfg.IDPMetadataXML), testIDPEntity) {
					t.Error("base64 metadata was not decoded")
				}
			},
		},
		{
			name: "an SP key pair from files",
			env: map[string]string{
				EnvSAMLEntityID:        testSPEntityID,
				EnvSAMLACSURL:          testACSURL,
				EnvSAMLIDPMetadataFile: metadataPath,
				EnvSAMLSPCertFile:      certPath,
				EnvSAMLSPKeyFile:       keyPath,
			},
			wantEnabled: true,
			check: func(t *testing.T, cfg SAMLConfig) {
				if len(cfg.SPCertPEM) == 0 || len(cfg.SPKeyPEM) == 0 {
					t.Error("the SP key pair was not read")
				}
			},
		},
		{
			name: "no ACS URL is an error, not a guess",
			env: map[string]string{
				EnvSAMLEntityID:        testSPEntityID,
				EnvSAMLIDPMetadataFile: metadataPath,
			},
			wantEnabled: true,
			wantErr:     true,
			errContains: EnvSAMLACSURL,
		},
		{
			name: "no IdP metadata at all is an error",
			env: map[string]string{
				EnvSAMLEntityID: testSPEntityID,
				EnvSAMLACSURL:   testACSURL,
			},
			wantEnabled: true,
			wantErr:     true,
			errContains: EnvSAMLIDPMetadataFile,
		},
		{
			name: "half an SP key pair is an error",
			env: map[string]string{
				EnvSAMLEntityID:        testSPEntityID,
				EnvSAMLACSURL:          testACSURL,
				EnvSAMLIDPMetadataFile: metadataPath,
				EnvSAMLSPCertFile:      certPath,
			},
			wantEnabled: true,
			wantErr:     true,
			errContains: "must be set together",
		},
		{
			name: "a missing metadata file is an error",
			env: map[string]string{
				EnvSAMLEntityID:        testSPEntityID,
				EnvSAMLACSURL:          testACSURL,
				EnvSAMLIDPMetadataFile: filepath.Join(t.TempDir(), "nope.xml"),
			},
			wantEnabled: true,
			wantErr:     true,
			errContains: EnvSAMLIDPMetadataFile,
		},
		{
			name: "IdP-initiated can be opted into explicitly",
			env: map[string]string{
				EnvSAMLEntityID:          testSPEntityID,
				EnvSAMLACSURL:            testACSURL,
				EnvSAMLIDPMetadataFile:   metadataPath,
				EnvSAMLAllowIDPInitiated: "true",
				EnvSAMLClockSkew:         "15s",
				EnvSAMLRequestTTL:        "2m",
				EnvSAMLRolesAttribute:    "memberOf",
				EnvSAMLSubjectAttribute:  "upn",
				EnvSAMLTenantAttr:        "tenant_id",
				EnvSAMLDefaultTenant:     "acme",
			},
			wantEnabled: true,
			check: func(t *testing.T, cfg SAMLConfig) {
				if !cfg.AllowIDPInitiated {
					t.Error("AllowIDPInitiated = false, want true")
				}
				if cfg.ClockSkew != 15*time.Second {
					t.Errorf("ClockSkew = %s, want 15s", cfg.ClockSkew)
				}
				if cfg.RequestTTL != 2*time.Minute {
					t.Errorf("RequestTTL = %s, want 2m", cfg.RequestTTL)
				}
				if cfg.RolesAttribute != "memberOf" || cfg.SubjectAttribute != "upn" {
					t.Errorf("attribute names = %q / %q", cfg.RolesAttribute, cfg.SubjectAttribute)
				}
				if cfg.TenantAttribute != "tenant_id" || cfg.DefaultTenant != "acme" {
					t.Errorf("tenant config = %q / %q", cfg.TenantAttribute, cfg.DefaultTenant)
				}
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for _, name := range samlEnvNames() {
				t.Setenv(name, "")
			}
			for name, val := range tc.env {
				t.Setenv(name, val)
			}
			cfg, enabled, err := SAMLConfigFromEnv()
			if enabled != tc.wantEnabled {
				t.Fatalf("enabled = %v, want %v", enabled, tc.wantEnabled)
			}
			if tc.wantErr {
				if err == nil {
					t.Fatal("SAMLConfigFromEnv() accepted an unusable configuration")
				}
				if tc.errContains != "" && !strings.Contains(err.Error(), tc.errContains) {
					t.Errorf("error = %q, want it to mention %q", err, tc.errContains)
				}
				return
			}
			if err != nil {
				t.Fatalf("SAMLConfigFromEnv() = %v", err)
			}
			if tc.check != nil {
				tc.check(t, cfg)
			}
		})
	}
}

func TestNewSAMLProviderRejectsBadConfig(t *testing.T) {
	idp := newSAMLTestIdP(t)
	base := func() SAMLConfig {
		return SAMLConfig{
			EntityID:       testSPEntityID,
			ACSURL:         testACSURL,
			IDPMetadataXML: idp.metadataXML(),
		}
	}

	cases := []struct {
		name    string
		mutate  func(*SAMLConfig)
		wantErr string
	}{
		{name: "no entity ID", mutate: func(c *SAMLConfig) { c.EntityID = "" }, wantErr: EnvSAMLEntityID},
		{name: "relative ACS URL", mutate: func(c *SAMLConfig) { c.ACSURL = "/acs" }, wantErr: EnvSAMLACSURL},
		{name: "no metadata", mutate: func(c *SAMLConfig) { c.IDPMetadataXML = nil }, wantErr: "IdP metadata is required"},
		{
			name: "SHA-1 signature method",
			mutate: func(c *SAMLConfig) {
				_, certPEM, keyPEM := spKeyPairPEM(t)
				c.SPCertPEM, c.SPKeyPEM = certPEM, keyPEM
				c.SignatureMethod = dsig.RSASHA1SignatureMethod
			},
			wantErr: "allow-list",
		},
		{
			name: "SP key that does not match its certificate",
			mutate: func(c *SAMLConfig) {
				_, certPEM, _ := spKeyPairPEM(t)
				idpKey, _ := samlTestKeys()
				der, err := x509.MarshalPKCS8PrivateKey(idpKey)
				if err != nil {
					t.Fatal(err)
				}
				c.SPCertPEM = certPEM
				c.SPKeyPEM = pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})
			},
			wantErr: "does not match",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := base()
			tc.mutate(&cfg)
			_, err := NewSAMLProvider(cfg)
			if err == nil {
				t.Fatal("NewSAMLProvider() accepted an unusable configuration")
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("error = %q, want it to mention %q", err, tc.wantErr)
			}
		})
	}
}

func TestDecodeSAMLResponse(t *testing.T) {
	cases := []struct {
		name    string
		in      string
		wantErr string
	}{
		{name: "empty", in: "", wantErr: "empty"},
		{name: "not base64", in: "!!!!", wantErr: "base64"},
		{
			name:    "over the size cap",
			in:      base64.StdEncoding.EncodeToString(bytes.Repeat([]byte("x"), maxSAMLResponseBytes+1)),
			wantErr: "maximum",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := decodeSAMLResponse(tc.in); err == nil {
				t.Fatal("decodeSAMLResponse() accepted a bad payload")
			} else if !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("error = %q, want it to mention %q", err, tc.wantErr)
			}
		})
	}
	got, err := decodeSAMLResponse(base64.StdEncoding.EncodeToString([]byte("<Response/>")))
	if err != nil {
		t.Fatalf("decodeSAMLResponse() on a valid payload = %v", err)
	}
	if string(got) != "<Response/>" {
		t.Errorf("decoded = %q", got)
	}
}

func TestDecodeMaybeBase64(t *testing.T) {
	if got, err := decodeMaybeBase64("  <EntityDescriptor/>  "); err != nil || string(got) != "<EntityDescriptor/>" {
		t.Errorf("decodeMaybeBase64(xml) = %q, %v", got, err)
	}
	enc := base64.StdEncoding.EncodeToString([]byte("<EntityDescriptor/>"))
	// Split across lines the way a YAML block scalar would.
	if got, err := decodeMaybeBase64(enc[:4] + "\n  " + enc[4:]); err != nil || string(got) != "<EntityDescriptor/>" {
		t.Errorf("decodeMaybeBase64(wrapped base64) = %q, %v", got, err)
	}
	if _, err := decodeMaybeBase64("!!! not either !!!"); err == nil {
		t.Error("decodeMaybeBase64() accepted a value that is neither XML nor base64")
	}
}

// TestSAMLIDPInitiatedIsOffByDefault: the opt-in exists, but turning it on is
// the operator's explicit decision, and it visibly costs the replay
// protection.
func TestSAMLIDPInitiatedIsOffByDefault(t *testing.T) {
	idp := newSAMLTestIdP(t)

	t.Run("off: an assertion with no InResponseTo is refused", func(t *testing.T) {
		p := newSAMLTestProvider(t, idp, nil)
		spec := idp.defaults("")
		if _, err := p.Verify(idp.build(t, spec)); err == nil {
			t.Fatal("Verify() accepted an IdP-initiated assertion with AllowIDPInitiated off")
		}
	})

	t.Run("on: the same assertion is accepted", func(t *testing.T) {
		p := newSAMLTestProvider(t, idp, func(c *SAMLConfig) { c.AllowIDPInitiated = true })
		spec := idp.defaults("")
		identity, err := p.Verify(idp.build(t, spec))
		if err != nil {
			t.Fatalf("Verify() with AllowIDPInitiated on = %v", err)
		}
		if identity.Subject != testNameID {
			t.Errorf("Subject = %q, want %q", identity.Subject, testNameID)
		}
		// And the documented cost: the same bytes work twice.
		if _, err := p.Verify(idp.build(t, spec)); err != nil {
			t.Logf("note: a second identical IdP-initiated response was refused (%v) — "+
				"the replay window is narrower than documented, which is fine", err)
		}
	})
}

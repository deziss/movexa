package api

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"sigs.k8s.io/yaml"

	openapi "github.com/deziss/movexa/api"
)

// The OpenAPI document is a contract, so it is checked like one: the routes
// registered in router.go and the paths+methods in api/openapi.yaml must agree
// exactly, in both directions, and must agree about which of them are
// unauthenticated.
//
// These tests read api/openapi.yaml from disk (the file a human edits) and the
// router from its source; TestEmbeddedOpenAPIMatchesFile then pins the served
// bytes to that same file, so the whole chain — file, embed, handler — is
// covered. None of them needs a database.

// openapiDoc is the subset of the document these tests inspect. The outer shape
// is parsed leniently because the document legitimately uses keywords
// (const, examples, $ref) these structs do not model; each operation is then
// re-parsed strictly on its own, which is where a typo'd operation key would
// hide.
type openapiDoc struct {
	OpenAPI string                    `json:"openapi"`
	Paths   map[string]map[string]any `json:"paths"`
}

// operation is one operation object, re-marshaled out of the untyped document.
// Every OpenAPI operation key the document uses is listed so UnmarshalStrict
// still catches a misspelled one (a `securty:` block would otherwise be a
// silently-ignored typo, which is exactly the failure this package is testing
// for) while ignoring the *contents* of keys this test does not assert on.
type operation struct {
	OperationID string              `json:"operationId"`
	Summary     string              `json:"summary"`
	Description string              `json:"description"`
	Tags        []string            `json:"tags"`
	Deprecated  bool                `json:"deprecated"`
	Security    *[]map[string][]any `json:"security"`
	Parameters  []any               `json:"parameters"`
	RequestBody map[string]any      `json:"requestBody"`
	Responses   map[string]any      `json:"responses"`
}

func testOpenAPIDoc(t *testing.T) openapiDoc {
	t.Helper()
	var doc openapiDoc
	if err := yaml.Unmarshal(testOpenAPIBytes(t), &doc); err != nil {
		t.Fatalf("parse %s: %v", testOpenAPIPath(t), err)
	}
	if doc.Paths == nil {
		t.Fatalf("%s declares no paths", testOpenAPIPath(t))
	}
	return doc
}

// op returns the operation for one path+method, or ok=false when the document
// does not have it (which the coverage test reports; the auth tests skip).
func (d openapiDoc) op(t *testing.T, path, method string) (operation, bool) {
	t.Helper()
	ops, ok := d.Paths[path]
	if !ok {
		return operation{}, false
	}
	raw, ok := ops[strings.ToLower(method)]
	if !ok {
		return operation{}, false
	}
	b, err := yaml.Marshal(raw)
	if err != nil {
		t.Fatalf("re-marshal %s %s: %v", method, path, err)
	}
	var op operation
	if err := yaml.UnmarshalStrict(b, &op); err != nil {
		t.Fatalf("%s %s: %v", strings.ToUpper(method), path, err)
	}
	return op, true
}

// testOpenAPIPath finds api/openapi.yaml from the package directory (how
// `go test ./internal/api` runs) or the repository root.
func testOpenAPIPath(t *testing.T) string {
	t.Helper()
	for _, cand := range []string{
		filepath.Join("..", "..", "api", "openapi.yaml"),
		filepath.Join("api", "openapi.yaml"),
	} {
		if _, err := os.Stat(cand); err == nil {
			return cand
		}
	}
	t.Fatal("cannot find api/openapi.yaml relative to the test's working directory")
	return ""
}

func testOpenAPIBytes(t *testing.T) []byte {
	t.Helper()
	path := testOpenAPIPath(t)
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return raw
}

// TestOpenAPICoversEveryRegisteredRoute is the drift gate: a route added to
// router.go without a matching path in api/openapi.yaml fails the build, and so
// does a documented path for a route the server no longer registers.
func TestOpenAPICoversEveryRegisteredRoute(t *testing.T) {
	regs := routerRegistrations(t)
	doc := testOpenAPIDoc(t)

	if !strings.HasPrefix(doc.OpenAPI, "3.1.") {
		t.Errorf("openapi: %q, want a 3.1.x document", doc.OpenAPI)
	}

	documented := map[string]bool{}
	for path, ops := range doc.Paths {
		for method := range ops {
			if isHTTPMethod(method) {
				documented[strings.ToUpper(method)+" "+path] = true
			}
		}
	}

	var missing, extra []string
	for _, reg := range regs {
		method, path, ok := splitPattern(reg.Pattern)
		if !ok {
			t.Errorf("registered pattern %q carries no method, which one OpenAPI operation cannot express", reg.Pattern)
			continue
		}
		key := method + " " + patternToTemplate(t, path)
		if !documented[key] {
			missing = append(missing, key)
		}
		delete(documented, key)
	}
	for key := range documented {
		extra = append(extra, key)
	}
	sort.Strings(missing)
	sort.Strings(extra)

	if len(missing) > 0 {
		t.Errorf("%d registered route(s) missing from api/openapi.yaml:\n  %s",
			len(missing), strings.Join(missing, "\n  "))
	}
	if len(extra) > 0 {
		t.Errorf("api/openapi.yaml documents %d route(s) the server does not register:\n  %s",
			len(extra), strings.Join(extra, "\n  "))
	}
}

// TestOpenAPIAuthRequirementsMatchRouter checks the claim most likely to rot
// quietly: that a route documented as unauthenticated really is outside Auth.
// Every route router.go wraps in protected()/mutating() must state a security
// requirement, and every route it registers bare must say so explicitly with
// `security: []` — an omitted `security` inherits the document default, so a
// reader otherwise cannot tell "no auth" from "author forgot".
func TestOpenAPIAuthRequirementsMatchRouter(t *testing.T) {
	regs := routerRegistrations(t)
	doc := testOpenAPIDoc(t)

	for _, reg := range regs {
		method, path, ok := splitPattern(reg.Pattern)
		if !ok {
			continue
		}
		op, found := doc.op(t, patternToTemplate(t, path), method)
		if !found {
			continue // reported by TestOpenAPICoversEveryRegisteredRoute
		}
		switch {
		case reg.Authed && op.Security == nil:
			t.Errorf("%s: router wraps this route in Auth, but the document states no security requirement", reg.Pattern)
		case reg.Authed && len(*op.Security) == 0:
			t.Errorf("%s: router wraps this route in Auth, but the document declares it unauthenticated", reg.Pattern)
		case !reg.Authed && op.Security == nil:
			t.Errorf("%s: router registers this route unauthenticated; spell it out with `security: []` so the omission is visible in review", reg.Pattern)
		case !reg.Authed && len(*op.Security) > 0:
			t.Errorf("%s: router registers this route unauthenticated, but the document requires a credential", reg.Pattern)
		}
	}
}

// TestOpenAPIMutatingRoutesRequireOperatorRole guards the other half of the
// auth story: a route the router wraps in `mutating` must document BOTH the
// bearer token and the operator role, or a generated client is written against
// a contract that answers it with 403 for a reason the contract never stated.
func TestOpenAPIMutatingRoutesRequireOperatorRole(t *testing.T) {
	regs := routerRegistrations(t)
	doc := testOpenAPIDoc(t)

	for _, reg := range regs {
		if !reg.Mutating {
			continue
		}
		method, path, ok := splitPattern(reg.Pattern)
		if !ok {
			continue
		}
		op, found := doc.op(t, patternToTemplate(t, path), method)
		if !found || op.Security == nil {
			continue // reported by the tests above
		}
		schemes := map[string]bool{}
		for _, entry := range *op.Security {
			for name := range entry {
				schemes[name] = true
			}
		}
		if !schemes["BearerAuth"] || !schemes["OperatorRole"] {
			t.Errorf("%s: mutating route must document BearerAuth and OperatorRole, got %v", reg.Pattern, sortedKeys(schemes))
		}
	}
}

// TestOpenAPIOperationsAreGenerable is a cheap structural check: an operation
// without an operationId or a summary is unusable by most code generators and
// unreadable in every generated doc.
func TestOpenAPIOperationsAreGenerable(t *testing.T) {
	doc := testOpenAPIDoc(t)
	for path, ops := range doc.Paths {
		for method := range ops {
			if !isHTTPMethod(method) {
				continue
			}
			op, _ := doc.op(t, path, method)
			if op.OperationID == "" {
				t.Errorf("%s %s: missing operationId", strings.ToUpper(method), path)
			}
			if op.Summary == "" {
				t.Errorf("%s %s: missing summary", strings.ToUpper(method), path)
			}
		}
	}
}

// TestEmbeddedOpenAPIMatchesFile pins the served bytes to the file on disk, so
// the assertions above — which read the file — also describe what a client
// downloads from GET /api/v1/openapi.yaml.
func TestEmbeddedOpenAPIMatchesFile(t *testing.T) {
	onDisk := string(testOpenAPIBytes(t))
	if string(openapi.YAML()) != onDisk {
		t.Errorf("embedded openapi document (%d bytes) differs from api/openapi.yaml (%d bytes) — is the go:embed pointing somewhere else?",
			len(openapi.YAML()), len(onDisk))
	}
}

// TestOpenAPISpecIsServedUnauthenticated exercises the real route, including
// the property that makes serving it worth the trouble: a client that has not
// authenticated yet can still fetch the contract it needs in order to
// authenticate.
func TestOpenAPISpecIsServedUnauthenticated(t *testing.T) {
	// routes() directly rather than New(nil): New resolves the default tenant
	// against the store, so a nil Store would panic in setup for a route that
	// touches nothing. routes() is exactly what New installs as the handler, so
	// this still exercises the real registration.
	srv := &Server{}
	rec := httptest.NewRecorder()
	srv.routes().ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/v1/openapi.yaml", nil))

	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/openapi.yaml with no token = %d, want 200", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "application/yaml") {
		t.Errorf("Content-Type = %q, want application/yaml", ct)
	}
	if body := rec.Body.String(); !strings.Contains(body, "openapi: 3.1.0") {
		t.Errorf("served body does not look like the OpenAPI document; first line:\n%s", firstLine(body))
	}
}

func sortedKeys(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func firstLine(s string) string {
	if i := strings.IndexByte(s, '\n'); i >= 0 {
		return s[:i]
	}
	return s
}

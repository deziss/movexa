package api_test

import (
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/deziss/movexa/internal/spec"
	"github.com/deziss/movexa/pkg/movexatypes"
)

// HCL job bodies over the REST API.
//
// The handlers already accepted them — POST and PUT both branch on the
// Content-Type — but nothing pinned that behaviour, which is the same as it not
// existing: the next person to touch body parsing had no test to break. These
// tests fix three things:
//
//  1. An HCL body and the equivalent YAML body produce the IDENTICAL JobSpec.
//     If they drift, `movexa run -f job.hcl` and a POST would create different
//     jobs from the same file, which is precisely the bug the shared decoder
//     exists to prevent.
//  2. A malformed HCL body fails with the same 400 envelope as malformed YAML,
//     so a client has one error shape regardless of the format it chose.
//  3. The signal is required. An HCL body sent as application/json must fail as
//     invalid JSON. There is no sniffing, on purpose: a server that guesses
//     formats accepts whatever an attacker or a buggy client sends and reports
//     success for it.

func testHCLBody() string {
	return `
version = "1"
name    = "hcl-parity-job"

source {
  uri = "file:///tmp/movexa-hcl-src"
}

dest {
  uri = "file:///tmp/movexa-hcl-dst"
}

mode = "oneshot"

verify {
  mode = "checksum"
  hash = "blake3"
}

options {
  concurrency = 4
  part_size   = "16MiB"
}

filters {
  include = ["**.txt"]
  exclude = ["**.tmp"]
}
`
}

func testEquivalentYAMLBody() string {
	return `version: "1"
name: hcl-parity-job
source:
  uri: file:///tmp/movexa-hcl-src
dest:
  uri: file:///tmp/movexa-hcl-dst
mode: oneshot
verify:
  mode: checksum
  hash: blake3
options:
  concurrency: 4
  part_size: 16MiB
filters:
  include:
    - "**.txt"
  exclude:
    - "**.tmp"
`
}

// TestHCLAndYAMLDecodeToIdenticalSpecs is the decoder-parity claim, asserted on
// the structs directly so a handler-level regression and a spec-package
// regression cannot both hide behind a lenient HTTP assertion. This mirrors how
// internal/spec's own HCL tests compare specs.
func TestHCLAndYAMLDecodeToIdenticalSpecs(t *testing.T) {
	fromHCL, err := spec.DecodeHCL([]byte(testHCLBody()))
	if err != nil {
		t.Fatalf("DecodeHCL: %v", err)
	}
	fromYAML, err := spec.Decode([]byte(testEquivalentYAMLBody()))
	if err != nil {
		t.Fatalf("Decode(YAML): %v", err)
	}
	if !reflect.DeepEqual(fromHCL, fromYAML) {
		t.Errorf("HCL and YAML bodies decoded differently:\n HCL  %+v\n YAML %+v", fromHCL, fromYAML)
	}
}

// TestCreateJobAcceptsHCLBody posts both formats and compares the specs the
// server stored, which is the claim that actually matters to a client: the same
// job, whichever syntax it wrote it in.
func TestCreateJobAcceptsHCLBody(t *testing.T) {
	ts, _ := testServer(t)
	client := ts.Client()

	post := func(contentType, body string) string {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, ts.URL+"/api/v1/jobs", strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+testToken)
		req.Header.Set("Content-Type", contentType)
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusCreated {
			t.Fatalf("POST /jobs (%s) status = %d, want 201", contentType, resp.StatusCode)
		}
		var created struct {
			ID string `json:"id"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&created); err != nil {
			t.Fatalf("decode create response: %v", err)
		}
		return created.ID
	}

	fetchSpec := func(id string) movexatypes.JobSpec {
		t.Helper()
		resp, err := client.Do(authedRequest(t, http.MethodGet, ts.URL+"/api/v1/jobs/"+id, nil))
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET /jobs/%s status = %d, want 200", id, resp.StatusCode)
		}
		var job struct {
			Spec movexatypes.JobSpec `json:"spec"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&job); err != nil {
			t.Fatalf("decode job: %v", err)
		}
		return job.Spec
	}

	hclID := post("application/hcl", testHCLBody())
	yamlID := post("application/yaml", testEquivalentYAMLBody())

	hclSpec, yamlSpec := fetchSpec(hclID), fetchSpec(yamlID)
	if !reflect.DeepEqual(hclSpec, yamlSpec) {
		t.Errorf("jobs created from equivalent HCL and YAML bodies differ:\n HCL  %+v\n YAML %+v", hclSpec, yamlSpec)
	}
	if hclSpec.Name != "hcl-parity-job" {
		t.Errorf("stored name = %q, want hcl-parity-job", hclSpec.Name)
	}
}

// TestPUTJobAcceptsHCLBody closes update parity. PUT shares the same
// Content-Type branch as POST, and that sharing is the whole reason this is
// cheap to support — so it is also the thing that silently regresses when
// someone "simplifies" one handler and not the other.
func TestPUTJobAcceptsHCLBody(t *testing.T) {
	ts, _ := testServer(t)
	client := ts.Client()

	// Create with YAML, then replace with HCL — the round trip a real client
	// migrating formats would take.
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, ts.URL+"/api/v1/jobs", strings.NewReader(testEquivalentYAMLBody()))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+testToken)
	req.Header.Set("Content-Type", "application/yaml")
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusCreated {
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		t.Fatalf("seed POST status = %d, want 201: %s", resp.StatusCode, body)
	}
	var created struct {
		ID string `json:"id"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&created); err != nil {
		t.Fatalf("decode create response: %v", err)
	}
	resp.Body.Close()

	updated := strings.Replace(testHCLBody(), "hcl-parity-job", "hcl-updated-job", 1)
	put, err := http.NewRequestWithContext(t.Context(), http.MethodPut, ts.URL+"/api/v1/jobs/"+created.ID, strings.NewReader(updated))
	if err != nil {
		t.Fatal(err)
	}
	put.Header.Set("Authorization", "Bearer "+testToken)
	put.Header.Set("Content-Type", "application/hcl")
	putResp, err := client.Do(put)
	if err != nil {
		t.Fatal(err)
	}
	defer putResp.Body.Close()
	if putResp.StatusCode != http.StatusOK {
		t.Fatalf("PUT /jobs/%s with an HCL body = %d, want 200", created.ID, putResp.StatusCode)
	}
	var job struct {
		Name string `json:"name"`
	}
	if err := json.NewDecoder(putResp.Body).Decode(&job); err != nil {
		t.Fatalf("decode update response: %v", err)
	}
	if job.Name != "hcl-updated-job" {
		t.Errorf("name after HCL update = %q, want hcl-updated-job", job.Name)
	}
}

// TestMalformedHCLBodyGetsSameErrorEnvelopeAsYAML: same status, same envelope
// shape. The message necessarily differs (it names a different parser's error)
// and asserting otherwise would just pin a dependency's wording.
func TestMalformedHCLBodyGetsSameErrorEnvelopeAsYAML(t *testing.T) {
	ts, _ := testServer(t)
	client := ts.Client()

	postBad := func(contentType, body string) (int, string) {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, ts.URL+"/api/v1/jobs", strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+testToken)
		req.Header.Set("Content-Type", contentType)
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var env struct {
			Error string `json:"error"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&env); err != nil {
			t.Fatalf("decode error envelope for %s: %v", contentType, err)
		}
		return resp.StatusCode, env.Error
	}

	// `source {` left unclosed, and a missing required attribute besides.
	hclStatus, hclErr := postBad("application/hcl", "version = \"1\"\nname = \"broken\"\nsource {\n  uri = \"file:///x\"\n")
	yamlStatus, yamlErr := postBad("application/yaml", "version: \"1\"\nname: broken\nsource:\n  uri: file:///x\n  secret: [\n")

	if hclStatus != http.StatusBadRequest {
		t.Errorf("malformed HCL status = %d, want 400", hclStatus)
	}
	if yamlStatus != http.StatusBadRequest {
		t.Errorf("malformed YAML status = %d, want 400", yamlStatus)
	}
	if hclStatus != yamlStatus {
		t.Errorf("a malformed body is answered differently by format: HCL %d, YAML %d", hclStatus, yamlStatus)
	}
	if hclErr == "" || yamlErr == "" {
		t.Errorf("error envelope must carry a message; got HCL %q, YAML %q", hclErr, yamlErr)
	}
	if !strings.HasPrefix(hclErr, "invalid job spec:") {
		t.Errorf("HCL error = %q, want the same %q prefix the YAML path uses", hclErr, "invalid job spec:")
	}
	if !strings.HasPrefix(yamlErr, "invalid job spec:") {
		t.Errorf("YAML error = %q, want the same %q prefix", yamlErr, "invalid job spec:")
	}
}

// TestHCLBodyAsJSONIsRejected is the no-sniffing guarantee. Accepting HCL only
// when the client says so is what makes a wrong-format mistake loud.
func TestHCLBodyAsJSONIsRejected(t *testing.T) {
	ts, _ := testServer(t)
	client := ts.Client()

	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, ts.URL+"/api/v1/jobs", strings.NewReader(testHCLBody()))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+testToken)
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusBadRequest {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("HCL body sent as application/json = %d, want 400 (the server must not guess a body's format): %s",
			resp.StatusCode, string(b))
	}
}

// TestJobSpecFileAndAPIAgree is the end-to-end form of the same claim, using the
// exact bytes `movexa run -f` would read: the CLI's own loader and the API must
// not be two implementations of one idea.
func TestJobSpecFileAndAPIAgree(t *testing.T) {
	dir := t.TempDir()
	hclPath := filepath.Join(dir, "job.hcl")
	yamlPath := filepath.Join(dir, "job.yaml")
	if err := os.WriteFile(hclPath, []byte(testHCLBody()), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(yamlPath, []byte(testEquivalentYAMLBody()), 0o600); err != nil {
		t.Fatal(err)
	}

	fromFile, err := spec.Load(hclPath)
	if err != nil {
		t.Fatalf("spec.Load(%s): %v", hclPath, err)
	}
	fromYAMLFile, err := spec.Load(yamlPath)
	if err != nil {
		t.Fatalf("spec.Load(%s): %v", yamlPath, err)
	}
	if !reflect.DeepEqual(fromFile, fromYAMLFile) {
		t.Errorf("spec.Load dispatched HCL and YAML to different specs:\n HCL  %+v\n YAML %+v", fromFile, fromYAMLFile)
	}

	fromAPI, err := spec.DecodeHCL([]byte(testHCLBody()))
	if err != nil {
		t.Fatalf("DecodeHCL: %v", err)
	}
	if !reflect.DeepEqual(fromFile, fromAPI) {
		t.Errorf("the CLI's loader and the API's decoder disagree on the same HCL text:\n file %+v\n api  %+v", fromFile, fromAPI)
	}
}

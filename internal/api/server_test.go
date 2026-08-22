package api_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/deziss/movexa/internal/api"
	"github.com/deziss/movexa/internal/store"
	"github.com/deziss/movexa/pkg/movexatypes"

	_ "github.com/deziss/movexa/internal/connreg"
)

const testToken = "test-token"

// testScope resolves the 'default' tenant migration 000003 creates. Every
// Store method takes a scope (the zero one is rejected — see
// internal/store/scope.go); the API tests authenticate with the static
// MOVEXA_API_TOKEN, whose Principal is cross-tenant, and whose writes
// therefore land in the server's default tenant — the same tenant this
// returns, so a test can read back what a request created.
func testScope(t *testing.T, s *store.Store) store.Scope {
	t.Helper()
	id, err := s.ResolveTenantID(context.Background(), store.DefaultTenantName)
	if err != nil {
		t.Fatalf("resolve default tenant %q (has migration 000003 run?): %v", store.DefaultTenantName, err)
	}
	return store.ForTenant(id)
}

func testServer(t *testing.T) (*httptest.Server, *store.Store) {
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

	t.Setenv("MOVEXA_API_TOKEN", testToken)
	srv := api.New(s)
	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)
	return ts, s
}

func authedRequest(t *testing.T, method, url string, body []byte) *http.Request {
	t.Helper()
	var r *http.Request
	var err error
	if body != nil {
		r, err = http.NewRequest(method, url, bytes.NewReader(body))
	} else {
		r, err = http.NewRequest(method, url, nil)
	}
	if err != nil {
		t.Fatal(err)
	}
	r.Header.Set("Authorization", "Bearer "+testToken)
	r.Header.Set("Content-Type", "application/json")
	return r
}

func mustWrite(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestCreateJobAndGetIt(t *testing.T) {
	ts, _ := testServer(t)
	srcRoot, dstRoot := t.TempDir(), t.TempDir()

	specYAML := fmt.Sprintf("version: \"1\"\nname: api-test-job\nsource: { uri: %q }\ndest: { uri: %q }\nmode: oneshot\n",
		"file://"+srcRoot, "file://"+dstRoot)

	resp, err := http.DefaultClient.Do(authedRequest(t, http.MethodPost, ts.URL+"/api/v1/jobs", []byte(specYAML)))
	if err != nil {
		t.Fatalf("POST /jobs: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("POST /jobs status = %d, want 201", resp.StatusCode)
	}
	var created struct {
		ID string `json:"id"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&created); err != nil {
		t.Fatalf("decode create response: %v", err)
	}
	if created.ID == "" {
		t.Fatal("created.ID is empty")
	}

	getResp, err := http.DefaultClient.Do(authedRequest(t, http.MethodGet, ts.URL+"/api/v1/jobs/"+created.ID, nil))
	if err != nil {
		t.Fatalf("GET /jobs/{id}: %v", err)
	}
	defer getResp.Body.Close()
	if getResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /jobs/{id} status = %d, want 200", getResp.StatusCode)
	}
	var job struct {
		Name string              `json:"name"`
		Spec movexatypes.JobSpec `json:"spec"`
	}
	if err := json.NewDecoder(getResp.Body).Decode(&job); err != nil {
		t.Fatalf("decode job: %v", err)
	}
	if job.Name != "api-test-job" {
		t.Fatalf("job.Name = %q, want api-test-job", job.Name)
	}
}

func TestPlanRunAndPollToDone(t *testing.T) {
	ts, _ := testServer(t)
	srcRoot, dstRoot := t.TempDir(), t.TempDir()
	mustWrite(t, filepath.Join(srcRoot, "hello.txt"), "hello api")

	specYAML := fmt.Sprintf("version: \"1\"\nname: api-run-test\nsource: { uri: %q }\ndest: { uri: %q }\nmode: oneshot\n",
		"file://"+srcRoot, "file://"+dstRoot)

	createResp, err := http.DefaultClient.Do(authedRequest(t, http.MethodPost, ts.URL+"/api/v1/jobs", []byte(specYAML)))
	if err != nil {
		t.Fatal(err)
	}
	defer createResp.Body.Close()
	var created struct {
		ID string `json:"id"`
	}
	json.NewDecoder(createResp.Body).Decode(&created)

	runResp, err := http.DefaultClient.Do(authedRequest(t, http.MethodPost, ts.URL+"/api/v1/jobs/"+created.ID+"/runs", nil))
	if err != nil {
		t.Fatalf("POST /jobs/{id}/runs: %v", err)
	}
	defer runResp.Body.Close()
	if runResp.StatusCode != http.StatusAccepted {
		body, _ := json.Marshal(runResp)
		t.Fatalf("POST /jobs/{id}/runs status = %d, want 202 (%v)", runResp.StatusCode, string(body))
	}
	var runCreated struct {
		RunID string `json:"run_id"`
	}
	if err := json.NewDecoder(runResp.Body).Decode(&runCreated); err != nil {
		t.Fatalf("decode run response: %v", err)
	}

	deadline := time.Now().Add(15 * time.Second)
	var status string
	for time.Now().Before(deadline) {
		getResp, err := http.DefaultClient.Do(authedRequest(t, http.MethodGet, ts.URL+"/api/v1/runs/"+runCreated.RunID, nil))
		if err != nil {
			t.Fatal(err)
		}
		var run struct {
			Status string `json:"status"`
		}
		json.NewDecoder(getResp.Body).Decode(&run)
		getResp.Body.Close()
		status = run.Status
		if status == "done" || status == "failed" {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if status != "done" {
		t.Fatalf("final run status = %q, want done", status)
	}

	got, err := os.ReadFile(filepath.Join(dstRoot, "hello.txt"))
	if err != nil || string(got) != "hello api" {
		t.Fatalf("dest content = %q, %v; want %q, nil", got, err, "hello api")
	}
}

func TestRunProgressSSEEmitsAtLeastOneEvent(t *testing.T) {
	ts, _ := testServer(t)
	srcRoot, dstRoot := t.TempDir(), t.TempDir()
	mustWrite(t, filepath.Join(srcRoot, "a.txt"), "aaa")

	specYAML := fmt.Sprintf("version: \"1\"\nname: api-sse-test\nsource: { uri: %q }\ndest: { uri: %q }\nmode: oneshot\n",
		"file://"+srcRoot, "file://"+dstRoot)
	createResp, _ := http.DefaultClient.Do(authedRequest(t, http.MethodPost, ts.URL+"/api/v1/jobs", []byte(specYAML)))
	var created struct {
		ID string `json:"id"`
	}
	json.NewDecoder(createResp.Body).Decode(&created)
	createResp.Body.Close()

	runResp, err := http.DefaultClient.Do(authedRequest(t, http.MethodPost, ts.URL+"/api/v1/jobs/"+created.ID+"/runs", nil))
	if err != nil {
		t.Fatal(err)
	}
	var runCreated struct {
		RunID string `json:"run_id"`
	}
	json.NewDecoder(runResp.Body).Decode(&runCreated)
	runResp.Body.Close()

	req := authedRequest(t, http.MethodGet, ts.URL+"/api/v1/runs/"+runCreated.RunID+"/progress", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req = req.WithContext(ctx)

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET .../progress: %v", err)
	}
	defer resp.Body.Close()
	if ct := resp.Header.Get("Content-Type"); ct != "text/event-stream" {
		t.Fatalf("Content-Type = %q, want text/event-stream", ct)
	}

	scanner := bufio.NewScanner(resp.Body)
	sawData := false
	for scanner.Scan() {
		if strings.HasPrefix(scanner.Text(), "data: ") {
			sawData = true
			break
		}
	}
	if !sawData {
		t.Fatal("never received a data: event from the progress stream")
	}

	// The background transfer this run's POST launched keeps running after
	// this test function returns (a tiny local file finishes almost
	// instantly, but the goroutine is still in flight when this line runs).
	// Give it a moment before t.Cleanup closes this test's store pool out
	// from under it — otherwise its final SetRunStatus call logs a spurious
	// "closed pool" error. Cosmetic only (nothing here asserts on it), but
	// worth keeping the test output clean.
	time.Sleep(200 * time.Millisecond)
}

func TestCancelClaimableRun(t *testing.T) {
	ts, s := testServer(t)
	sc := testScope(t, s)
	srcRoot, dstRoot := t.TempDir(), t.TempDir()

	job, err := s.CreateJob(context.Background(), sc, "api-cancel-test", movexatypes.JobSpec{
		Version: "1", Name: "api-cancel-test", Mode: movexatypes.ModeOneshot,
		Source: movexatypes.EndpointSpec{URI: "file://" + srcRoot},
		Dest:   movexatypes.EndpointSpec{URI: "file://" + dstRoot},
	}, "", "test")
	if err != nil {
		t.Fatal(err)
	}
	run, err := s.CreateRun(context.Background(), sc, job.ID)
	if err != nil {
		t.Fatal(err)
	}
	// CreateRun leaves status='planning', which ClaimRunByID's claimable set
	// deliberately excludes (see internal/store/queries/runs.sql) — a real
	// cancel only ever targets a run that already went through Plan
	// ('planned') or beyond. Force that state directly rather than running a
	// full Plan for this narrow test's purpose, matching the same pattern
	// internal/engine/resume_test.go and internal/store/store_test.go use.
	if _, err := s.Pool().Exec(context.Background(), `UPDATE runs SET status = 'planned' WHERE id = $1`, run.ID); err != nil {
		t.Fatal(err)
	}

	resp, err := http.DefaultClient.Do(authedRequest(t, http.MethodPost, ts.URL+"/api/v1/runs/"+run.ID.String()+"/cancel", nil))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST cancel status = %d, want 200", resp.StatusCode)
	}

	final, err := s.GetRun(context.Background(), sc, run.ID)
	if err != nil {
		t.Fatal(err)
	}
	if final.Status != "cancelled" {
		t.Fatalf("final status = %q, want cancelled", final.Status)
	}
}

func TestConnectorsAndTransportsCatalog(t *testing.T) {
	ts, _ := testServer(t)

	resp, err := http.DefaultClient.Do(authedRequest(t, http.MethodGet, ts.URL+"/api/v1/connectors", nil))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var conns []struct {
		Scheme string `json:"scheme"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&conns); err != nil {
		t.Fatal(err)
	}
	if len(conns) == 0 {
		t.Fatal("GET /connectors returned an empty list")
	}

	tResp, err := http.DefaultClient.Do(authedRequest(t, http.MethodGet, ts.URL+"/api/v1/transports", nil))
	if err != nil {
		t.Fatal(err)
	}
	defer tResp.Body.Close()
	var transports []struct {
		Name string `json:"name"`
	}
	if err := json.NewDecoder(tResp.Body).Decode(&transports); err != nil {
		t.Fatal(err)
	}
	if len(transports) == 0 {
		t.Fatal("GET /transports returned an empty list")
	}
}

func TestProtectedRouteRejectsMissingToken(t *testing.T) {
	ts, _ := testServer(t)

	req, err := http.NewRequest(http.MethodGet, ts.URL+"/api/v1/jobs", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("no-token GET /jobs status = %d, want 401", resp.StatusCode)
	}
}

func TestHealthzAndReadyzAreUnauthenticated(t *testing.T) {
	ts, _ := testServer(t)

	for _, path := range []string{"/healthz", "/readyz"} {
		resp, err := http.Get(ts.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Errorf("GET %s (no token) status = %d, want 200", path, resp.StatusCode)
		}
	}
}

// TestMetricsEndpointServesPrometheusFormat guards against a regression back
// to the 501 placeholder handleMetrics used to be — see internal/observ's
// package doc comment on this route being a "natural, low-risk follow-up"
// that was left unwired until now.
func TestMetricsEndpointServesPrometheusFormat(t *testing.T) {
	ts, _ := testServer(t)

	resp, err := http.Get(ts.URL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /metrics status = %d, want 200", resp.StatusCode)
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"movexa_bytes_transferred_total", "movexa_active_runs"} {
		if !strings.Contains(string(body), want) {
			t.Errorf("GET /metrics body missing %q; got:\n%s", want, body)
		}
	}
}

func TestConnectorConfigCRUD(t *testing.T) {
	ts, _ := testServer(t)
	name := fmt.Sprintf("test-azureblob-%d", time.Now().UnixNano())

	createBody, err := json.Marshal(map[string]any{
		"name":       name,
		"scheme":     "azureblob",
		"config":     map[string]string{"account": "devstoreaccount1"},
		"secret_ref": "env:MOVEXA_AZUREBLOB_KEY",
	})
	if err != nil {
		t.Fatal(err)
	}
	createResp, err := http.DefaultClient.Do(authedRequest(t, http.MethodPost, ts.URL+"/api/v1/connector-configs", createBody))
	if err != nil {
		t.Fatal(err)
	}
	defer createResp.Body.Close()
	if createResp.StatusCode != http.StatusCreated {
		body, _ := io.ReadAll(createResp.Body)
		t.Fatalf("POST /connector-configs status = %d, body: %s", createResp.StatusCode, body)
	}

	listResp, err := http.DefaultClient.Do(authedRequest(t, http.MethodGet, ts.URL+"/api/v1/connector-configs", nil))
	if err != nil {
		t.Fatal(err)
	}
	defer listResp.Body.Close()
	var configs []struct {
		Name          string `json:"name"`
		Scheme        string `json:"scheme"`
		HasOAuthToken bool   `json:"has_oauth_token"`
	}
	if err := json.NewDecoder(listResp.Body).Decode(&configs); err != nil {
		t.Fatal(err)
	}
	found := false
	for _, c := range configs {
		if c.Name == name {
			found = true
			if c.Scheme != "azureblob" {
				t.Fatalf("listed config scheme = %q, want azureblob", c.Scheme)
			}
			if c.HasOAuthToken {
				t.Fatal("freshly created config reports has_oauth_token = true, want false")
			}
		}
	}
	if !found {
		t.Fatalf("GET /connector-configs did not list %q; got %+v", name, configs)
	}

	getResp, err := http.DefaultClient.Do(authedRequest(t, http.MethodGet, ts.URL+"/api/v1/connector-configs/"+name, nil))
	if err != nil {
		t.Fatal(err)
	}
	defer getResp.Body.Close()
	var got struct {
		Name      string `json:"name"`
		SecretRef string `json:"secret_ref"`
	}
	if err := json.NewDecoder(getResp.Body).Decode(&got); err != nil {
		t.Fatal(err)
	}
	if got.SecretRef != "env:MOVEXA_AZUREBLOB_KEY" {
		t.Fatalf("GET connector config secret_ref = %q, want env:MOVEXA_AZUREBLOB_KEY", got.SecretRef)
	}

	delResp, err := http.DefaultClient.Do(authedRequest(t, http.MethodDelete, ts.URL+"/api/v1/connector-configs/"+name, nil))
	if err != nil {
		t.Fatal(err)
	}
	defer delResp.Body.Close()
	if delResp.StatusCode != http.StatusNoContent {
		t.Fatalf("DELETE /connector-configs/%s status = %d, want 204", name, delResp.StatusCode)
	}

	getAfterDelete, err := http.DefaultClient.Do(authedRequest(t, http.MethodGet, ts.URL+"/api/v1/connector-configs/"+name, nil))
	if err != nil {
		t.Fatal(err)
	}
	defer getAfterDelete.Body.Close()
	if getAfterDelete.StatusCode != http.StatusNotFound {
		t.Fatalf("GET after delete status = %d, want 404", getAfterDelete.StatusCode)
	}
}

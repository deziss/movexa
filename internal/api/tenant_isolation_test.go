package api_test

// tenant_isolation_test.go is the proof for docs/DEFERRED.md's multi-tenant
// row. Everything else in that change is process; this is the evidence.
//
// It drives the REAL stack end to end — a bearer token, through Auth, into a
// Principal, into a store.Scope, into the SQL tenant guards, against the real
// Postgres — because that is the only arrangement in which "a query missed
// during scoping" actually shows up. A unit test against internal/store alone
// would pass just as happily with an API handler that forgot to pass its
// scope.
//
// Two properties are asserted, and the second matters as much as the first:
//
//  1. Tenant A cannot READ, WRITE or DETECT anything of tenant B's.
//  2. The answer A gets for B's real, existing resource id is
//     INDISTINGUISHABLE from the answer for an id that does not exist
//     anywhere. A 403 here would be a leak: it would confirm that the id
//     belongs to somebody.

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"

	"github.com/deziss/movexa/internal/api"
	"github.com/deziss/movexa/internal/auth"
	"github.com/deziss/movexa/internal/store"
	"github.com/deziss/movexa/internal/store/db"
	"github.com/deziss/movexa/pkg/movexatypes"
)

const isolationJWTSecret = "tenant-isolation-test-secret"

// isolationEnv is deliberately minimal, and deliberately does NOT set
// MOVEXA_JWT_ALLOW_DEFAULT_TENANT: every token here carries a real tenant_id
// claim, which is the shape a multi-tenant deployment actually runs in.
func isolationServer(t *testing.T) (baseURL string, s *store.Store) {
	t.Helper()
	url := os.Getenv("MOVEXA_TEST_DB_URL")
	if url == "" {
		url = "postgres://movexa:movexa@localhost:55432/movexa_db?sslmode=disable"
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	st, err := store.Open(ctx, url)
	if err != nil {
		t.Skipf("no reachable test Postgres at %s: %v", url, err)
	}
	t.Cleanup(st.Close)

	ts, _ := authTestServer(t, map[string]string{
		"MOVEXA_API_TOKEN":  testToken, // the super-admin / cross-tenant credential
		"MOVEXA_JWT_SECRET": isolationJWTSecret,
	})
	return ts.URL, st
}

// newTenant creates a uniquely-named tenant. Nothing is torn down: tenants
// have no delete path (see internal/store/queries/tenants.sql on why), and
// these tests share the dev database with every other integration test here,
// which likewise leaves its rows behind.
func newTenant(t *testing.T, s *store.Store, label string) db.Tenant {
	t.Helper()
	name := fmt.Sprintf("iso-%s-%d", label, time.Now().UnixNano())
	tenant, err := s.CreateTenant(context.Background(), name)
	if err != nil {
		t.Fatalf("CreateTenant(%q): %v", name, err)
	}
	return tenant
}

// tenantToken mints an HMAC JWT for one tenant with the operator role — the
// same shape POST /api/v1/auth/login mints after an LDAP bind.
func tenantToken(t *testing.T, tenantID uuid.UUID, sub string) string {
	t.Helper()
	signed, err := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{
		"sub":       sub,
		"roles":     []string{api.RoleOperator},
		"tenant_id": tenantID.String(),
		"exp":       time.Now().Add(time.Hour).Unix(),
	}).SignedString([]byte(isolationJWTSecret))
	if err != nil {
		t.Fatal(err)
	}
	return signed
}

// do issues one request with the given bearer token and returns its status
// and body. Body is read fully so the connection is reusable.
func do(t *testing.T, method, url, token string, body string) (int, string) {
	t.Helper()
	var rdr *strings.Reader
	if body != "" {
		rdr = strings.NewReader(body)
	}
	var req *http.Request
	var err error
	if rdr != nil {
		req, err = http.NewRequest(method, url, rdr)
	} else {
		req, err = http.NewRequest(method, url, nil)
	}
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	if body != "" {
		req.Header.Set("Content-Type", "application/yaml")
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, url, err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, string(raw)
}

func specFor(t *testing.T, name string) string {
	t.Helper()
	src, dst := t.TempDir(), t.TempDir()
	mustWrite(t, src+"/a.txt", "hello")
	return fmt.Sprintf("version: \"1\"\nname: %s\nsource: { uri: %q }\ndest: { uri: %q }\nmode: oneshot\nverify: { mode: none }\n",
		name, "file://"+src, "file://"+dst)
}

// createJob POSTs a spec and returns the created job id.
func createJob(t *testing.T, baseURL, token, name string) string {
	t.Helper()
	status, body := do(t, http.MethodPost, baseURL+"/api/v1/jobs", token, specFor(t, name))
	if status != http.StatusCreated {
		t.Fatalf("POST /jobs for %s = %d: %s", name, status, body)
	}
	var created struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal([]byte(body), &created); err != nil {
		t.Fatal(err)
	}
	if created.ID == "" {
		t.Fatalf("POST /jobs returned no id: %s", body)
	}
	return created.ID
}

// planJob POSTs .../plan (which materializes a run, plan_items and
// transfer_items) and returns the run id.
//
// The run is left CLAIMABLE by Plan (status 'planned'), and this suite shares
// one Postgres with internal/worker's and internal/queue's tests — which run
// real workers against the shared, tenant-blind queue (see Taskfile.yml's
// note on `-p 1` and store.Store.ClaimRun). A 'planned' run left behind here
// is one a later worker test can claim instead of its own, whose source
// directory is a t.TempDir() that no longer exists. So it is retired to a
// terminal status on cleanup: these runs exist to be *read* by the isolation
// assertions, never to be executed.
func planJob(t *testing.T, s *store.Store, baseURL, token, jobID string) string {
	t.Helper()
	status, body := do(t, http.MethodPost, baseURL+"/api/v1/jobs/"+jobID+"/plan", token, "")
	if status != http.StatusOK {
		t.Fatalf("POST /jobs/%s/plan = %d: %s", jobID, status, body)
	}
	var plan struct {
		RunID string `json:"run_id"`
	}
	if err := json.Unmarshal([]byte(body), &plan); err != nil {
		t.Fatal(err)
	}
	if plan.RunID == "" {
		t.Fatalf("plan returned no run_id: %s", body)
	}
	runID := uuid.MustParse(plan.RunID)
	t.Cleanup(func() {
		// store.CrossTenant() rather than the owning tenant's scope: this is
		// test teardown reaching across whichever tenant owns the run, and it
		// must run even if the test failed before establishing a scope.
		if err := s.SetRunStatus(context.Background(), store.CrossTenant(), runID,
			movexatypes.RunCancelled, "isolation test teardown"); err != nil {
			t.Logf("could not retire run %s (a worker test may later claim it): %v", runID, err)
		}
	})
	return plan.RunID
}

func TestTenantIsolation(t *testing.T) {
	baseURL, s := isolationServer(t)

	tenantA := newTenant(t, s, "a")
	tenantB := newTenant(t, s, "b")
	tokenA := tenantToken(t, tenantA.ID, "alice@a")
	tokenB := tenantToken(t, tenantB.ID, "bob@b")

	jobA := createJob(t, baseURL, tokenA, "iso-job-a")
	jobB := createJob(t, baseURL, tokenB, "iso-job-b")
	runA := planJob(t, s, baseURL, tokenA, jobA)
	runB := planJob(t, s, baseURL, tokenB, jobB)

	// A run and a job id that exist NOWHERE — the control. Every answer A gets
	// for one of B's real ids must match the answer for one of these.
	ghostJob := uuid.NewString()
	ghostRun := uuid.NewString()

	t.Run("A lists only A's jobs", func(t *testing.T) {
		status, body := do(t, http.MethodGet, baseURL+"/api/v1/jobs", tokenA, "")
		if status != http.StatusOK {
			t.Fatalf("GET /jobs = %d: %s", status, body)
		}
		var jobs []struct {
			ID   string `json:"id"`
			Name string `json:"name"`
		}
		if err := json.Unmarshal([]byte(body), &jobs); err != nil {
			t.Fatal(err)
		}
		if len(jobs) != 1 {
			t.Fatalf("tenant A sees %d jobs, want exactly its own 1: %s", len(jobs), body)
		}
		if jobs[0].ID != jobA {
			t.Fatalf("tenant A sees job %s, want %s", jobs[0].ID, jobA)
		}
		if strings.Contains(body, jobB) {
			t.Fatalf("tenant B's job id leaked into tenant A's listing: %s", body)
		}
	})

	// The core of the whole change: B's real id and a nonexistent id must be
	// answered IDENTICALLY. Not 403 (that confirms ownership), not 500.
	t.Run("A gets the same not-found for B's job as for a job that does not exist", func(t *testing.T) {
		cases := []struct {
			name   string
			method string
			path   func(id string) string
			body   string
			want   int
		}{
			{"fetch", http.MethodGet, func(id string) string { return "/api/v1/jobs/" + id }, "", http.StatusNotFound},
			{"update", http.MethodPut, func(id string) string { return "/api/v1/jobs/" + id }, specFor(t, "stolen"), http.StatusNotFound},
			{"delete", http.MethodDelete, func(id string) string { return "/api/v1/jobs/" + id }, "", http.StatusNotFound},
			{"plan", http.MethodPost, func(id string) string { return "/api/v1/jobs/" + id + "/plan" }, "", http.StatusNotFound},
			{"run", http.MethodPost, func(id string) string { return "/api/v1/jobs/" + id + "/runs" }, "", http.StatusNotFound},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				foreignStatus, foreignBody := do(t, tc.method, baseURL+tc.path(jobB), tokenA, tc.body)
				ghostStatus, _ := do(t, tc.method, baseURL+tc.path(ghostJob), tokenA, tc.body)
				if foreignStatus != tc.want {
					t.Errorf("%s another tenant's job = %d, want %d: %s", tc.name, foreignStatus, tc.want, foreignBody)
				}
				if foreignStatus != ghostStatus {
					t.Errorf("%s: another tenant's job answered %d but a nonexistent job answered %d — "+
						"the difference tells a caller that id belongs to somebody",
						tc.name, foreignStatus, ghostStatus)
				}
			})
		}
		// And the job really is still there afterwards: the DELETE above must
		// not have deleted it.
		if status, _ := do(t, http.MethodGet, baseURL+"/api/v1/jobs/"+jobB, tokenB, ""); status != http.StatusOK {
			t.Fatalf("tenant B's job is gone after tenant A's DELETE attempt (status %d)", status)
		}
	})

	t.Run("A cannot see B's runs", func(t *testing.T) {
		// Listing by B's job id: the tenant guard makes the caller-supplied
		// job_id filter match nothing at all.
		status, body := do(t, http.MethodGet, baseURL+"/api/v1/runs?job_id="+jobB, tokenA, "")
		if status != http.StatusOK {
			t.Fatalf("GET /runs?job_id= = %d: %s", status, body)
		}
		if strings.TrimSpace(body) != "[]" && strings.Contains(body, runB) {
			t.Fatalf("tenant B's run leaked into tenant A's run listing: %s", body)
		}

		// Unfiltered: A sees its own run and nothing else.
		status, body = do(t, http.MethodGet, baseURL+"/api/v1/runs", tokenA, "")
		if status != http.StatusOK {
			t.Fatalf("GET /runs = %d: %s", status, body)
		}
		if !strings.Contains(body, runA) {
			t.Fatalf("tenant A cannot see its OWN run %s: %s", runA, body)
		}
		if strings.Contains(body, runB) {
			t.Fatalf("tenant B's run %s leaked into tenant A's unfiltered run listing: %s", runB, body)
		}

	})

	t.Run("A cannot read B's run or anything hanging off it", func(t *testing.T) {
		// GET /runs/{id} is a single-row read: 404, same as a ghost run.
		foreign, fBody := do(t, http.MethodGet, baseURL+"/api/v1/runs/"+runB, tokenA, "")
		ghost, _ := do(t, http.MethodGet, baseURL+"/api/v1/runs/"+ghostRun, tokenA, "")
		if foreign != http.StatusNotFound {
			t.Errorf("GET another tenant's run = %d, want 404: %s", foreign, fBody)
		}
		if foreign != ghost {
			t.Errorf("GET run: foreign = %d, ghost = %d — distinguishable", foreign, ghost)
		}

		// The child collections are list routes, so the honest answer is an
		// EMPTY page rather than a 404 — but it must be byte-for-byte the same
		// empty page a ghost run id produces, and it must never contain a row.
		for _, sub := range []string{"/plan", "/items", "/verify"} {
			fStatus, fBody := do(t, http.MethodGet, baseURL+"/api/v1/runs/"+runB+sub, tokenA, "")
			gStatus, gBody := do(t, http.MethodGet, baseURL+"/api/v1/runs/"+ghostRun+sub, tokenA, "")
			if fStatus != gStatus || fBody != gBody {
				t.Errorf("GET /runs/{id}%s: another tenant's run answered %d/%s but a nonexistent run answered %d/%s",
					sub, fStatus, fBody, gStatus, gBody)
			}
			if strings.Contains(fBody, "a.txt") {
				t.Errorf("GET /runs/{id}%s leaked tenant B's item keys to tenant A: %s", sub, fBody)
			}
		}

		// B's own view proves the rows really exist — otherwise the assertions
		// above would pass against an empty database.
		status, body := do(t, http.MethodGet, baseURL+"/api/v1/runs/"+runB+"/plan", tokenB, "")
		if status != http.StatusOK || !strings.Contains(body, "a.txt") {
			t.Fatalf("tenant B cannot see its own plan items (%d): %s — the isolation assertions above are vacuous", status, body)
		}
	})

	t.Run("A cannot mutate B's run", func(t *testing.T) {
		// cancel/resume both go through ClaimRunByID's tenant guard. Cancel's
		// failure mode is a 409 (identical to "somebody holds the lease"),
		// resume's is a 404 from the GetRun that precedes it — in both cases
		// the same answer a ghost run id gets.
		for _, tc := range []struct{ path string }{{"/cancel"}, {"/resume"}, {"/repair"}} {
			fStatus, _ := do(t, http.MethodPost, baseURL+"/api/v1/runs/"+runB+tc.path, tokenA, "")
			gStatus, _ := do(t, http.MethodPost, baseURL+"/api/v1/runs/"+ghostRun+tc.path, tokenA, "")
			if fStatus == http.StatusOK || fStatus == http.StatusAccepted {
				t.Errorf("POST /runs/{B}%s from tenant A succeeded (%d)", tc.path, fStatus)
			}
			if fStatus != gStatus {
				t.Errorf("POST /runs{...}%s: foreign = %d, ghost = %d — distinguishable", tc.path, fStatus, gStatus)
			}
		}
		// B's run must be untouched.
		status, body := do(t, http.MethodGet, baseURL+"/api/v1/runs/"+runB, tokenB, "")
		if status != http.StatusOK {
			t.Fatalf("tenant B's run is unreadable after tenant A's attempts: %d %s", status, body)
		}
		if strings.Contains(body, `"status":"cancelled"`) {
			t.Fatalf("tenant A cancelled tenant B's run: %s", body)
		}
	})

	t.Run("connector configs are per-tenant, including the name", func(t *testing.T) {
		// The SAME name in both tenants: proof the unique constraint moved from
		// (name) to (tenant_id, name). Under the old global constraint the
		// second create would 500 — and that failure would itself have told
		// tenant B that somebody else owns the name.
		const shared = "iso-shared-config"
		bodyA := fmt.Sprintf(`{"name":%q,"scheme":"s3","config":{"marker":"tenant-a"}}`, shared)
		bodyB := fmt.Sprintf(`{"name":%q,"scheme":"sftp","config":{"marker":"tenant-b"}}`, shared)
		if status, body := doJSON(t, http.MethodPost, baseURL+"/api/v1/connector-configs", tokenA, bodyA); status != http.StatusCreated {
			t.Fatalf("tenant A create config = %d: %s", status, body)
		}
		if status, body := doJSON(t, http.MethodPost, baseURL+"/api/v1/connector-configs", tokenB, bodyB); status != http.StatusCreated {
			t.Fatalf("tenant B create config with the SAME name = %d: %s — per-tenant name uniqueness is not in place", status, body)
		}

		// Each tenant reads back its OWN row, not the other's.
		status, body := do(t, http.MethodGet, baseURL+"/api/v1/connector-configs/"+shared, tokenA, "")
		if status != http.StatusOK || !strings.Contains(body, "tenant-a") {
			t.Fatalf("tenant A GET config = %d: %s, want its own row", status, body)
		}
		if strings.Contains(body, "tenant-b") {
			t.Fatalf("tenant A read tenant B's connector config: %s", body)
		}
		status, body = do(t, http.MethodGet, baseURL+"/api/v1/connector-configs", tokenA, "")
		if status != http.StatusOK {
			t.Fatalf("GET /connector-configs = %d: %s", status, body)
		}
		if strings.Contains(body, "tenant-b") {
			t.Fatalf("tenant B's connector config leaked into tenant A's listing: %s", body)
		}

		// A's delete removes A's row and leaves B's alone.
		if status, body := do(t, http.MethodDelete, baseURL+"/api/v1/connector-configs/"+shared, tokenA, ""); status != http.StatusNoContent {
			t.Fatalf("tenant A delete config = %d: %s", status, body)
		}
		status, body = do(t, http.MethodGet, baseURL+"/api/v1/connector-configs/"+shared, tokenB, "")
		if status != http.StatusOK || !strings.Contains(body, "tenant-b") {
			t.Fatalf("tenant A's delete removed tenant B's config too (B GET = %d: %s)", status, body)
		}
		// Cleanup B's row so re-runs stay clean.
		t.Cleanup(func() { do(t, http.MethodDelete, baseURL+"/api/v1/connector-configs/"+shared, tokenB, "") })
	})

	t.Run("A cannot read B's audit rows", func(t *testing.T) {
		// Creating jobA/jobB above wrote one job.create row per tenant,
		// targeted at the job id.
		status, body := do(t, http.MethodGet, baseURL+"/api/v1/audit-logs?target="+jobB, tokenA, "")
		if status != http.StatusOK {
			t.Fatalf("GET /audit-logs = %d: %s", status, body)
		}
		if strings.Contains(body, "bob@b") || strings.Contains(body, jobB) {
			t.Fatalf("tenant B's audit rows leaked to tenant A: %s", body)
		}
		// Non-vacuous: B can see them.
		status, body = do(t, http.MethodGet, baseURL+"/api/v1/audit-logs?target="+jobB, tokenB, "")
		if status != http.StatusOK || !strings.Contains(body, "bob@b") {
			t.Fatalf("tenant B cannot see its own audit rows (%d): %s — the assertion above is vacuous", status, body)
		}
	})

	t.Run("a tenant-scoped token cannot use ?tenant= to cross over", func(t *testing.T) {
		// Refused even when it names the caller's OWN tenant: there is then no
		// comparison for a future edit to get subtly wrong. See scopeFor.
		for _, target := range []string{tenantB.Name, tenantB.ID.String(), tenantA.Name} {
			status, body := do(t, http.MethodGet, baseURL+"/api/v1/jobs?tenant="+target, tokenA, "")
			if status != http.StatusForbidden {
				t.Errorf("GET /jobs?tenant=%s with a tenant-scoped token = %d, want 403: %s", target, status, body)
			}
		}
	})

	t.Run("super-admin sees and acts on both", func(t *testing.T) {
		// testToken is MOVEXA_API_TOKEN — the only credential with a nil
		// Principal.TenantID.
		status, body := do(t, http.MethodGet, baseURL+"/api/v1/jobs", testToken, "")
		if status != http.StatusOK {
			t.Fatalf("super-admin GET /jobs = %d: %s", status, body)
		}
		if !strings.Contains(body, jobA) || !strings.Contains(body, jobB) {
			t.Fatalf("super-admin listing is missing one of the two tenants' jobs (A=%s B=%s)", jobA, jobB)
		}
		for _, id := range []string{jobA, jobB} {
			if st, b := do(t, http.MethodGet, baseURL+"/api/v1/jobs/"+id, testToken, ""); st != http.StatusOK {
				t.Errorf("super-admin GET /jobs/%s = %d: %s", id, st, b)
			}
		}
		for _, id := range []string{runA, runB} {
			if st, b := do(t, http.MethodGet, baseURL+"/api/v1/runs/"+id, testToken, ""); st != http.StatusOK {
				t.Errorf("super-admin GET /runs/%s = %d: %s", id, st, b)
			}
		}

		// ...and can narrow itself to one tenant on purpose.
		status, body = do(t, http.MethodGet, baseURL+"/api/v1/jobs?tenant="+tenantA.Name, testToken, "")
		if status != http.StatusOK {
			t.Fatalf("super-admin GET /jobs?tenant=A = %d: %s", status, body)
		}
		if !strings.Contains(body, jobA) {
			t.Fatalf("super-admin ?tenant=A listing is missing A's job: %s", body)
		}
		if strings.Contains(body, jobB) {
			t.Fatalf("super-admin ?tenant=A still returned tenant B's job: %s", body)
		}

		// A tenant that does not exist is a 404, not a silent cross-tenant
		// fallback.
		if st, b := do(t, http.MethodGet, baseURL+"/api/v1/jobs?tenant=no-such-tenant", testToken, ""); st != http.StatusNotFound {
			t.Errorf("super-admin GET /jobs?tenant=no-such-tenant = %d, want 404: %s", st, b)
		}

		// A super-admin write with no ?tenant lands in the DEFAULT tenant
		// (jobs.tenant_id is NOT NULL, so it must land somewhere) — this is
		// what keeps every existing static-token client working unchanged.
		created := createJob(t, baseURL, testToken, "iso-job-superadmin")
		defaultID, err := s.ResolveTenantID(context.Background(), store.DefaultTenantName)
		if err != nil {
			t.Fatal(err)
		}
		job, err := s.GetJob(context.Background(), store.ForTenant(defaultID), uuid.MustParse(created))
		if err != nil {
			t.Fatalf("a super-admin's job did not land in the default tenant: %v", err)
		}
		if job.TenantID != defaultID {
			t.Fatalf("job.TenantID = %s, want the default tenant %s", job.TenantID, defaultID)
		}
	})
}

// doJSON is do() with a JSON content type, for the connector-config routes.
func doJSON(t *testing.T, method, url, token, body string) (int, string) {
	t.Helper()
	req, err := http.NewRequest(method, url, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, url, err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, string(raw)
}

// TestHMACJWTWithoutTenantClaimIsRejectedByDefault is the other half of
// MOVEXA_JWT_ALLOW_DEFAULT_TENANT's contract (TestExistingHMACJWTPathStillWorks
// covers the opt-in half): with the escape hatch OFF — the default — a
// signature-valid token that simply forgot its tenant claim is a rejected
// credential, not a default-tenant one and emphatically not a super-admin one.
//
// This is the assertion that stops a production deployment from silently
// degrading into single-tenant-for-everyone by omission.
func TestHMACJWTWithoutTenantClaimIsRejectedByDefault(t *testing.T) {
	ts, _ := authTestServer(t, map[string]string{"MOVEXA_JWT_SECRET": isolationJWTSecret})

	mint := func(claims jwt.MapClaims) string {
		claims["exp"] = time.Now().Add(time.Hour).Unix()
		signed, err := jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString([]byte(isolationJWTSecret))
		if err != nil {
			t.Fatal(err)
		}
		return signed
	}

	tests := []struct {
		name   string
		claims jwt.MapClaims
		want   int
	}{
		{
			name:   "no tenant_id claim at all",
			claims: jwt.MapClaims{"sub": "ci-runner"},
			want:   http.StatusUnauthorized,
		},
		{
			name:   "empty tenant_id claim",
			claims: jwt.MapClaims{"sub": "ci-runner", "tenant_id": ""},
			want:   http.StatusUnauthorized,
		},
		{
			name:   "tenant_id that is not a UUID",
			claims: jwt.MapClaims{"sub": "ci-runner", "tenant_id": "default"},
			want:   http.StatusUnauthorized,
		},
		{
			// A well-formed UUID naming no tenant: a token must not be able to
			// invent a tenant id.
			name:   "tenant_id naming no tenant",
			claims: jwt.MapClaims{"sub": "ci-runner", "tenant_id": uuid.NewString()},
			want:   http.StatusUnauthorized,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			resp := getWithToken(t, ts.URL+"/api/v1/jobs", mint(tc.claims))
			resp.Body.Close()
			if resp.StatusCode != tc.want {
				t.Fatalf("GET /api/v1/jobs = %d, want %d", resp.StatusCode, tc.want)
			}
		})
	}
}

// TestOIDCTokenNamingUnknownTenantIsRejected: a cryptographically perfect ID
// token from the trusted issuer, whose tenant claim names a tenant that does
// not exist, must be refused — never admitted cross-tenant, and never
// silently placed in the default tenant.
func TestOIDCTokenNamingUnknownTenantIsRejected(t *testing.T) {
	idp := newOIDCTestIdP(t)
	ts, _ := authTestServer(t, map[string]string{
		"MOVEXA_API_TOKEN":   "", // no static token: nothing here may reach super-admin
		auth.EnvOIDCIssuer:   idp.issuer,
		auth.EnvOIDCClientID: oidcTestAud,
	})

	tests := []struct {
		name   string
		tenant string
	}{
		{"a tenant name nobody registered", "no-such-tenant-" + uuid.NewString()},
		{"no tenant claim at all", ""},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			resp := getWithToken(t, ts.URL+"/api/v1/jobs", idp.tokenForTenant(t, "svc-x", nil, tc.tenant))
			resp.Body.Close()
			if resp.StatusCode != http.StatusUnauthorized {
				t.Fatalf("GET /api/v1/jobs = %d, want 401", resp.StatusCode)
			}
		})
	}
}

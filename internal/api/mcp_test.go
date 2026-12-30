package api_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"

	"github.com/deziss/movexa/internal/api"
	"github.com/deziss/movexa/internal/store"
)

const mcpTestKey = "mcp-test-key-0123456789abcdef"

// mcpPost sends one JSON-RPC message to /mcp and returns the HTTP status, the
// headers and the decoded body (nil for 202 and for non-JSON errors).
func mcpPost(t *testing.T, url, auth string, msg any) (int, http.Header, map[string]any) {
	t.Helper()
	raw, err := json.Marshal(msg)
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, url, bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	req.Header.Set("MCP-Protocol-Version", "2025-06-18")
	if auth != "" {
		req.Header.Set("Authorization", auth)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST /mcp: %v", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	var out map[string]any
	if strings.HasPrefix(resp.Header.Get("Content-Type"), "application/json") && len(body) > 0 {
		if err := json.Unmarshal(body, &out); err != nil {
			t.Fatalf("decode /mcp answer %q: %v", body, err)
		}
	}
	return resp.StatusCode, resp.Header, out
}

func mcpToolCall(t *testing.T, url, key string, id int, name string, args any) map[string]any {
	t.Helper()
	status, _, out := mcpPost(t, url, "Bearer "+key, map[string]any{
		"jsonrpc": "2.0", "id": id, "method": "tools/call",
		"params": map[string]any{"name": name, "arguments": args},
	})
	if status != http.StatusOK {
		t.Fatalf("tools/call %s: HTTP %d", name, status)
	}
	if e, ok := out["error"]; ok {
		return map[string]any{"rpc_error": e}
	}
	res, _ := out["result"].(map[string]any)
	return res
}

// restWithKey sends one REST request with the given bearer key.
func restWithKey(t *testing.T, method, url, key string, body []byte) *http.Response {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, url, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+key)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

func TestMCPIsOffWithoutAPIKey(t *testing.T) {
	ts, _ := authTestServer(t, map[string]string{})
	status, _, _ := mcpPost(t, ts.URL+"/mcp", "Bearer anything", map[string]any{"jsonrpc": "2.0", "id": 1, "method": "ping"})
	if status != http.StatusNotFound {
		t.Fatalf("POST /mcp with no MOVEXA_API_TOKEN: HTTP %d, want 404", status)
	}
}

func TestMCPKeyChecks(t *testing.T) {
	ts, _ := authTestServer(t, map[string]string{"MOVEXA_API_TOKEN": mcpTestKey})
	ping := map[string]any{"jsonrpc": "2.0", "id": 1, "method": "ping"}
	cases := []struct {
		name string
		url  string
		auth string
		want int
	}{
		{"no key", ts.URL + "/mcp", "", http.StatusUnauthorized},
		{"wrong key", ts.URL + "/mcp", "Bearer wrong", http.StatusUnauthorized},
		{"key in query string only", ts.URL + "/mcp?token=" + mcpTestKey, "", http.StatusUnauthorized},
		{"basic auth scheme", ts.URL + "/mcp", "Basic " + mcpTestKey, http.StatusUnauthorized},
		{"right key", ts.URL + "/mcp", "Bearer " + mcpTestKey, http.StatusOK},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			status, hdr, _ := mcpPost(t, tc.url, tc.auth, ping)
			if status != tc.want {
				t.Fatalf("HTTP %d, want %d", status, tc.want)
			}
			if status == http.StatusUnauthorized && hdr.Get("WWW-Authenticate") != "Bearer" {
				t.Fatalf("401 without WWW-Authenticate: Bearer (got %q)", hdr.Get("WWW-Authenticate"))
			}
		})
	}
}

func TestMCPMethodOriginAndSize(t *testing.T) {
	ts, _ := authTestServer(t, map[string]string{"MOVEXA_API_TOKEN": mcpTestKey})

	req, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, ts.URL+"/mcp", nil)
	req.Header.Set("Authorization", "Bearer "+mcpTestKey)
	req.Header.Set("Accept", "text/event-stream")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("GET /mcp: HTTP %d, want 405", resp.StatusCode)
	}

	ping := map[string]any{"jsonrpc": "2.0", "id": 1, "method": "ping"}
	host := strings.TrimPrefix(ts.URL, "http://")
	for _, c := range []struct {
		origin string
		want   int
	}{
		{"https://evil.example", http.StatusForbidden},
		{"http://" + host, http.StatusOK},
	} {
		raw, _ := json.Marshal(ping)
		r, _ := http.NewRequestWithContext(t.Context(), http.MethodPost, ts.URL+"/mcp", bytes.NewReader(raw))
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("Accept", "application/json, text/event-stream")
		r.Header.Set("Authorization", "Bearer "+mcpTestKey)
		r.Header.Set("Origin", c.origin)
		resp, err := http.DefaultClient.Do(r)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != c.want {
			t.Fatalf("Origin %s: HTTP %d, want %d", c.origin, resp.StatusCode, c.want)
		}
	}

	big := bytes.Repeat([]byte("a"), 2<<20)
	r, _ := http.NewRequestWithContext(t.Context(), http.MethodPost, ts.URL+"/mcp", bytes.NewReader(big))
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Accept", "application/json, text/event-stream")
	r.Header.Set("Authorization", "Bearer "+mcpTestKey)
	resp, err = http.DefaultClient.Do(r)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode == http.StatusOK {
		t.Fatalf("2 MiB body accepted with HTTP 200")
	}
}

func toolNames(t *testing.T, out map[string]any) []string {
	t.Helper()
	res, _ := out["result"].(map[string]any)
	list, _ := res["tools"].([]any)
	var names []string
	for _, x := range list {
		m, _ := x.(map[string]any)
		n, _ := m["name"].(string)
		names = append(names, n)
	}
	return names
}

func contains(xs []string, s string) bool {
	for _, x := range xs {
		if x == s {
			return true
		}
	}
	return false
}

func TestMCPHandshakeAndToolList(t *testing.T) {
	read := []string{"list_jobs", "list_runs", "list_run_items", "get_run_verify", "list_connectors", "list_connector_configs", "list_audit_logs"}
	write := []string{"plan_job", "start_run", "cancel_run", "resume_run"}

	t.Run("writes off by default", func(t *testing.T) {
		ts, _ := authTestServer(t, map[string]string{"MOVEXA_API_TOKEN": mcpTestKey})
		auth := "Bearer " + mcpTestKey
		status, _, init := mcpPost(t, ts.URL+"/mcp", auth, map[string]any{
			"jsonrpc": "2.0", "id": 1, "method": "initialize",
			"params": map[string]any{"protocolVersion": "2025-06-18", "capabilities": map[string]any{}, "clientInfo": map[string]any{"name": "test", "version": "0"}},
		})
		if status != http.StatusOK {
			t.Fatalf("initialize: HTTP %d", status)
		}
		res, _ := init["result"].(map[string]any)
		if info, _ := res["serverInfo"].(map[string]any); info["name"] != "movexa" {
			t.Fatalf("serverInfo = %v", res["serverInfo"])
		}
		_, _, list := mcpPost(t, ts.URL+"/mcp", auth, map[string]any{"jsonrpc": "2.0", "id": 2, "method": "tools/list"})
		names := toolNames(t, list)
		for _, n := range read {
			if !contains(names, n) {
				t.Errorf("tools/list missing read tool %s (got %v)", n, names)
			}
		}
		for _, n := range write {
			if contains(names, n) {
				t.Errorf("tools/list lists write tool %s with writes off", n)
			}
		}
	})

	t.Run("writes on", func(t *testing.T) {
		ts, _ := authTestServer(t, map[string]string{"MOVEXA_API_TOKEN": mcpTestKey, api.EnvMCPAllowWrites: "true"})
		_, _, list := mcpPost(t, ts.URL+"/mcp", "Bearer "+mcpTestKey, map[string]any{"jsonrpc": "2.0", "id": 2, "method": "tools/list"})
		names := toolNames(t, list)
		for _, n := range append(read, write...) {
			if !contains(names, n) {
				t.Errorf("tools/list missing %s with writes on (got %v)", n, names)
			}
		}
		if len(names) < 5 || len(names) > 12 {
			t.Errorf("%d tools; the contract asks for 5-12", len(names))
		}
	})
}

func TestMCPToolCallsAndMasking(t *testing.T) {
	ts, _ := authTestServer(t, map[string]string{"MOVEXA_API_TOKEN": mcpTestKey})
	url := ts.URL + "/mcp"

	// A job and a connector config, created through REST by the same key.
	jobYAML := "version: \"1\"\nname: mcp-test-job\nsource: { uri: \"file:///tmp/src\" }\ndest: { uri: \"file:///tmp/dst\" }\nmode: oneshot\n"
	resp := restWithKey(t, http.MethodPost, ts.URL+"/api/v1/jobs", mcpTestKey, []byte(jobYAML))
	var created struct {
		ID string `json:"id"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&created)
	resp.Body.Close()
	if created.ID == "" {
		t.Fatalf("could not create the test job: HTTP %d", resp.StatusCode)
	}

	name := fmt.Sprintf("mcp-test-%d", time.Now().UnixNano())
	cfg, _ := json.Marshal(map[string]any{
		"name": name, "scheme": "local",
		"config": map[string]any{"root": "/srv/data", "password": "hunter2-literal", "dsn": "postgres://dbuser:dbpass-literal@db/x"},
	})
	resp = restWithKey(t, http.MethodPost, ts.URL+"/api/v1/connector-configs", mcpTestKey, cfg)
	resp.Body.Close()

	t.Run("list_jobs one and all", func(t *testing.T) {
		one := mcpToolCall(t, url, mcpTestKey, 3, "list_jobs", map[string]any{"job_id": created.ID})
		if one["isError"] == true {
			t.Fatalf("list_jobs by id failed: %v", one)
		}
		job, _ := one["structuredContent"].(map[string]any)["job"].(map[string]any)
		if job["id"] != created.ID {
			t.Fatalf("list_jobs by id returned %v", job["id"])
		}
		all := mcpToolCall(t, url, mcpTestKey, 4, "list_jobs", map[string]any{"limit": 5})
		if _, ok := all["structuredContent"].(map[string]any)["items"]; !ok {
			t.Fatalf("list_jobs has no items: %v", all)
		}
	})

	t.Run("connector configs are masked", func(t *testing.T) {
		res := mcpToolCall(t, url, mcpTestKey, 5, "list_connector_configs", map[string]any{})
		if res["isError"] == true {
			t.Fatalf("list_connector_configs failed: %v", res)
		}
		raw, _ := json.Marshal(res)
		for _, leak := range []string{"hunter2-literal", "dbpass-literal"} {
			if strings.Contains(string(raw), leak) {
				t.Fatalf("secret %q leaked through list_connector_configs", leak)
			}
		}
		if !strings.Contains(string(raw), "***") {
			t.Fatalf("no masking marker in %s", raw)
		}
	})

	t.Run("bad arguments say how to mend", func(t *testing.T) {
		cases := []struct {
			name string
			args map[string]any
		}{
			{"unknown field", map[string]any{"bogus": 1}},
			{"not a uuid", map[string]any{"job_id": "../../etc"}},
			{"limit negative", map[string]any{"limit": -1}},
			{"limit too big", map[string]any{"limit": 999}},
		}
		for _, c := range cases {
			res := mcpToolCall(t, url, mcpTestKey, 6, "list_jobs", c.args)
			if res["isError"] != true {
				t.Errorf("%s: want isError, got %v", c.name, res)
			}
		}
		res := mcpToolCall(t, url, mcpTestKey, 7, "get_run_verify", map[string]any{"run_id": "nope"})
		if res["isError"] != true {
			t.Errorf("get_run_verify with a non-UUID: want isError, got %v", res)
		}
	})

	t.Run("audit logs readable with the key", func(t *testing.T) {
		res := mcpToolCall(t, url, mcpTestKey, 8, "list_audit_logs", map[string]any{"limit": 10})
		if res["isError"] == true {
			t.Fatalf("list_audit_logs: %v", res)
		}
	})
}

func TestMCPWritesAndRoles(t *testing.T) {
	const secret = "mcp-test-jwt-secret-0123456789"
	ts, s := authTestServer(t, map[string]string{
		"MOVEXA_API_TOKEN": mcpTestKey, api.EnvMCPAllowWrites: "true", "MOVEXA_JWT_SECRET": secret,
	})
	url := ts.URL + "/mcp"

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	tenant, err := s.ResolveTenantID(ctx, store.DefaultTenantName)
	if err != nil {
		t.Fatalf("default tenant: %v", err)
	}
	mint := func(roles []string) string {
		tok := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{
			"sub": "viewer-user", "roles": roles, "tenant_id": tenant.String(),
			"exp": time.Now().Add(time.Hour).Unix(),
		})
		signed, err := tok.SignedString([]byte(secret))
		if err != nil {
			t.Fatal(err)
		}
		return signed
	}

	t.Run("viewer can read", func(t *testing.T) {
		res := mcpToolCall(t, url, mint([]string{"viewer"}), 1, "list_jobs", map[string]any{})
		if res["isError"] == true {
			t.Fatalf("viewer list_jobs: %v", res)
		}
	})

	t.Run("viewer cannot write", func(t *testing.T) {
		res := mcpToolCall(t, url, mint([]string{"viewer"}), 2, "cancel_run",
			map[string]any{"run_id": "00000000-0000-0000-0000-000000000001"})
		if res["isError"] != true || !strings.Contains(fmt.Sprint(res), "forbidden") {
			t.Fatalf("viewer cancel_run: want forbidden, got %v", res)
		}
	})

	t.Run("operator write reaches the router", func(t *testing.T) {
		res := mcpToolCall(t, url, mint([]string{"operator"}), 3, "cancel_run",
			map[string]any{"run_id": "00000000-0000-0000-0000-000000000001"})
		if res["isError"] != true || !strings.Contains(fmt.Sprint(res), "conflict") || strings.Contains(fmt.Sprint(res), "forbidden") {
			t.Fatalf("operator cancel_run of a missing run: want the router's conflict answer, got %v", res)
		}
	})

	t.Run("a wrong key is refused before any tool", func(t *testing.T) {
		status, _, _ := mcpPost(t, url, "Bearer nope", map[string]any{"jsonrpc": "2.0", "id": 4, "method": "tools/list"})
		if status != http.StatusUnauthorized {
			t.Fatalf("HTTP %d, want 401", status)
		}
	})
}

func TestMCPWriteToolAbsentWhenOff(t *testing.T) {
	ts, _ := authTestServer(t, map[string]string{"MOVEXA_API_TOKEN": mcpTestKey})
	res := mcpToolCall(t, ts.URL+"/mcp", mcpTestKey, 1, "start_run", map[string]any{"job_id": "00000000-0000-0000-0000-000000000002"})
	if _, ok := res["rpc_error"]; !ok && res["isError"] != true {
		t.Fatalf("start_run with writes off must not run: got %v", res)
	}
	if _, ok := res["structuredContent"]; ok {
		t.Fatalf("start_run produced a result with writes off: %v", res)
	}
}

// TestMCPEveryToolAnswers calls each tool once. A missing id must come back as
// a tool error the caller can read, never as a protocol error or a 5xx.
func TestMCPEveryToolAnswers(t *testing.T) {
	ts, _ := authTestServer(t, map[string]string{"MOVEXA_API_TOKEN": mcpTestKey, api.EnvMCPAllowWrites: "true"})
	url := ts.URL + "/mcp"
	missing := "00000000-0000-0000-0000-0000000000aa"
	calls := []struct {
		name string
		args map[string]any
	}{
		{"list_jobs", map[string]any{}},
		{"list_runs", map[string]any{"run_id": missing}},
		{"list_runs", map[string]any{"job_id": missing, "status": "running"}},
		{"list_run_items", map[string]any{"run_id": missing, "limit": 5}},
		{"get_run_verify", map[string]any{"run_id": missing}},
		{"list_connectors", map[string]any{}},
		{"list_connector_configs", map[string]any{}},
		{"list_audit_logs", map[string]any{"target": "job"}},
		{"plan_job", map[string]any{"job_id": missing}},
		{"start_run", map[string]any{"job_id": missing, "parallelism": 2}},
		{"cancel_run", map[string]any{"run_id": missing}},
		{"resume_run", map[string]any{"run_id": missing}},
	}
	for i, c := range calls {
		res := mcpToolCall(t, url, mcpTestKey, 100+i, c.name, c.args)
		if _, rpc := res["rpc_error"]; rpc {
			t.Errorf("%s: protocol error %v", c.name, res["rpc_error"])
		}
		if strings.Contains(fmt.Sprint(res), "no rows in result set") {
			t.Errorf("%s: a raw store error reached the caller: %v", c.name, res)
		}
	}
	res := mcpToolCall(t, url, mcpTestKey, 200, "list_runs", map[string]any{"run_id": missing})
	if res["isError"] != true {
		t.Errorf("list_runs of a missing run: want isError, got %v", res)
	}
}

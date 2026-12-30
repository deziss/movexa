package api

// mcp.go is Movexa's MCP endpoint: POST /mcp speaks Streamable HTTP (stateless,
// JSON answers) from the official Go SDK, for agent hosts that connect with an
// API key as a bearer token.
//
// Design: every tool is a thin front over an existing REST route. A tool call
// is answered by sending an in-process request through this Server's own
// router with the caller's Authorization header, so the REST path's checks run
// unchanged: Auth (static key, login JWTs, OIDC), RequireRole for writes,
// scopeFor for tenants, the connector-config DTO and the audit rules. There is
// no second permission model here to drift from REST. The price is one extra
// in-process hop per tool call; the router's rate limiter keys on the original
// client address, which is passed through.
//
// Tools take only UUIDs and bounded scalars, and build a path from a validated
// UUID, so a caller can never name an address, a path or a command. Writes are
// listed and callable only when MOVEXA_MCP_ALLOW_WRITES=true.

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"

	"github.com/google/uuid"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// EnvMCPAllowWrites enables the MCP tools that change state (plan, start run,
// cancel, resume). Off by default; read-only tools are always listed when /mcp
// is mounted.
const EnvMCPAllowWrites = "MOVEXA_MCP_ALLOW_WRITES"

const (
	// mcpMaxBodyBytes caps one MCP request body (CONTRACT: 1 MiB).
	mcpMaxBodyBytes = 1 << 20
	mcpDefaultLimit = 50
	mcpMaxLimit     = 200
	mcpMaxParallel  = 32
)

// mcpWritesFromEnv reads EnvMCPAllowWrites once, at construction, like the
// other MOVEXA_* switches.
func mcpWritesFromEnv() bool {
	return strings.EqualFold(strings.TrimSpace(os.Getenv(EnvMCPAllowWrites)), "true")
}

// mcpCallerKey carries the original request's credentials and address into
// tool handlers.
type mcpCallerKey struct{}

type mcpCaller struct {
	authorization string
	remoteAddr    string
}

// mcpEntry is the handler behind POST /mcp (already wrapped in Auth).
func (s *Server) mcpEntry(w http.ResponseWriter, r *http.Request) {
	caller := mcpCaller{authorization: r.Header.Get("Authorization"), remoteAddr: r.RemoteAddr}
	s.mcpHTTP.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), mcpCallerKey{}, caller)))
}

// mcpBearerOnly refuses anything but an Authorization: Bearer header before
// Auth runs, so a key in the query string (which Auth accepts for the REST
// routes) is never accepted here. It also puts WWW-Authenticate on every /mcp
// answer, so a 401 always says how to authenticate.
func mcpBearerOnly(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("WWW-Authenticate", "Bearer")
		if !strings.HasPrefix(r.Header.Get("Authorization"), "Bearer ") {
			writeError(w, http.StatusUnauthorized, "send the API key as Authorization: Bearer <key>")
			return
		}
		next.ServeHTTP(w, r)
	})
}

// newMCPHandler builds the SDK's stateless Streamable HTTP handler around one
// tool set. Tools are registered once; write tools only when enabled.
func (s *Server) newMCPHandler() http.Handler {
	srv := mcp.NewServer(&mcp.Implementation{Name: "movexa", Version: "1"}, &mcp.ServerOptions{
		Instructions: "Movexa data-migration orchestrator. Read tools list jobs, runs, items, verification, connectors and audit logs. " +
			"Write tools exist only when the operator enabled them.",
	})
	for _, t := range s.mcpTools() {
		if t.write && !s.mcpAllowWrites {
			continue
		}
		srv.AddTool(t.tool, t.handler)
	}
	sdk := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return srv }, &mcp.StreamableHTTPOptions{
		Stateless:    true,
		JSONResponse: true,
		// The SDK's own localhost Host check would refuse a reverse proxy that
		// reaches a loopback bind under a public name. Origin is checked by the
		// wrapper below instead, which is what the browser-borne DNS-rebinding
		// attack needs.
		DisableLocalhostProtection: true,
		MaxRequestBodyBytes:        mcpMaxBodyBytes,
	})
	// A request whose Origin is not this server's gets 403 before the SDK sees it.
	return http.NewCrossOriginProtection().Handler(sdk)
}

type mcpTool struct {
	tool    *mcp.Tool
	write   bool
	handler mcp.ToolHandler
}

// mcpAPI runs one request through this Server's router as the calling key.
func (s *Server) mcpAPI(ctx context.Context, method, path string, body any) (int, []byte) {
	caller, _ := ctx.Value(mcpCallerKey{}).(mcpCaller)
	var rd io.Reader = http.NoBody
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return http.StatusInternalServerError, nil
		}
		rd = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, path, rd)
	if err != nil {
		return http.StatusInternalServerError, nil
	}
	req.Header.Set("Authorization", caller.authorization)
	req.Header.Set("Content-Type", "application/json")
	req.RemoteAddr = caller.remoteAddr
	rec := httptest.NewRecorder()
	s.router.ServeHTTP(rec, req)
	return rec.Code, rec.Body.Bytes()
}

// mcpTypedHandler decodes a tool's arguments strictly (unknown fields refused)
// and then runs it. An empty argument object is valid.
func mcpTypedHandler[A any](run func(ctx context.Context, a A) *mcp.CallToolResult) mcp.ToolHandler {
	return func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		var a A
		var raw []byte
		if req != nil && req.Params != nil {
			raw = bytes.TrimSpace(req.Params.Arguments)
		}
		if len(raw) > 0 && string(raw) != "null" {
			dec := json.NewDecoder(bytes.NewReader(raw))
			dec.DisallowUnknownFields()
			if err := dec.Decode(&a); err != nil {
				return mcpFail("invalid arguments: " + err.Error() + ". Check the tool's input schema."), nil
			}
		}
		return run(ctx, a), nil
	}
}

func mcpFail(msg string) *mcp.CallToolResult {
	return &mcp.CallToolResult{IsError: true, Content: []mcp.Content{&mcp.TextContent{Text: msg}}}
}

// mcpResult wraps a JSON object as structuredContent and the same text.
func mcpResult(v any) *mcp.CallToolResult {
	v = maskSecrets(v)
	b, err := json.Marshal(v)
	if err != nil {
		return mcpFail("the result could not be encoded; see the server log")
	}
	return &mcp.CallToolResult{StructuredContent: v, Content: []mcp.Content{&mcp.TextContent{Text: string(b)}}}
}

// mcpFromREST turns a REST answer into a tool answer; ok shapes a 2xx body.
func mcpFromREST(status int, body []byte, ok func([]byte) (any, *mcp.CallToolResult)) *mcp.CallToolResult {
	if status >= 400 {
		return mcpRESTFailure(status, body)
	}
	v, fail := ok(body)
	if fail != nil {
		return fail
	}
	return mcpResult(v)
}

// mcpRESTFailure says what the caller can do about a refused REST answer. The
// REST error text is written for clients already, so it is shown; a 5xx is
// not, because its text is internal.
func mcpRESTFailure(status int, body []byte) *mcp.CallToolResult {
	var e struct {
		Error string `json:"error"`
	}
	_ = json.Unmarshal(body, &e)
	switch {
	case status == http.StatusUnauthorized:
		return mcpFail("the API key was not accepted. Send the key that the server was configured with as Authorization: Bearer <key>.")
	case status == http.StatusForbidden:
		return mcpFail("forbidden: " + e.Error + ". This key does not have the role or tenant access this action needs.")
	case status == http.StatusNotFound:
		// Not found and not yours look the same on purpose (REST does the same);
		// the REST text may carry a raw store error, so it is not shown.
		return mcpFail("not found: no item this key can see has that id. Check the id with the matching list tool.")
	case status == http.StatusTooManyRequests:
		return mcpFail("rate limited; wait a moment and retry.")
	case status == http.StatusConflict:
		// REST's conflict text can carry a raw store error; say the state, not the error.
		return mcpFail("conflict: this action does not apply to the run in its current state. Read its status with list_runs first.")
	case status >= 400 && status < 500:
		return mcpFail("rejected: " + e.Error)
	default:
		return mcpFail("the server could not complete the request (HTTP " + strconv.Itoa(status) + "); see the server log.")
	}
}

// mcpList turns a REST array into {items, returned, truncated}. The caller
// passes limit+1 to REST where REST takes a limit, so one row past limit shows
// that there is more; where REST takes none, the slice does the same job.
func mcpList(body []byte, limit int) (any, *mcp.CallToolResult) {
	var rows []any
	if err := json.Unmarshal(body, &rows); err != nil {
		return nil, mcpFail("the server returned an unexpected answer; see the server log.")
	}
	truncated := len(rows) > limit
	if truncated {
		rows = rows[:limit]
	}
	if rows == nil {
		rows = []any{}
	}
	out := map[string]any{"items": rows, "returned": len(rows), "truncated": truncated}
	if truncated {
		out["note"] = "more results exist; raise limit (max " + strconv.Itoa(mcpMaxLimit) + ") or narrow the filter"
	}
	return out, nil
}

// mcpPaged passes a REST PagedResponse through with has_more.
func mcpPaged(body []byte) (any, *mcp.CallToolResult) {
	var p struct {
		Items  []any `json:"items"`
		Total  int   `json:"total"`
		Limit  int   `json:"limit"`
		Offset int   `json:"offset"`
	}
	if err := json.Unmarshal(body, &p); err != nil {
		return nil, mcpFail("the server returned an unexpected answer; see the server log.")
	}
	if p.Items == nil {
		p.Items = []any{}
	}
	return map[string]any{
		"items": p.Items, "total": p.Total, "limit": p.Limit, "offset": p.Offset,
		"truncated": p.Offset+len(p.Items) < p.Total,
	}, nil
}

// mcpObject passes a REST object through unchanged.
func mcpObject(key string) func([]byte) (any, *mcp.CallToolResult) {
	return func(body []byte) (any, *mcp.CallToolResult) {
		var v any
		if err := json.Unmarshal(body, &v); err != nil {
			return nil, mcpFail("the server returned an unexpected answer; see the server log.")
		}
		if key == "" {
			return v, nil
		}
		return map[string]any{key: v}, nil
	}
}

// mcpPlan passes a plan through with at most mcpDefaultLimit of its items: a
// plan lists every file, which can be millions. The counts stay complete.
func mcpPlan(body []byte) (any, *mcp.CallToolResult) {
	var plan map[string]any
	if err := json.Unmarshal(body, &plan); err != nil {
		return nil, mcpFail("the server returned an unexpected answer; see the server log.")
	}
	items, _ := plan["items"].([]any)
	plan["items_total"] = len(items)
	plan["truncated"] = len(items) > mcpDefaultLimit
	if len(items) > mcpDefaultLimit {
		plan["items"] = items[:mcpDefaultLimit]
	}
	return plan, nil
}

// mcpUUID parses a UUID argument; the path is built only from its canonical form.
func mcpUUID(name, raw string) (string, *mcp.CallToolResult) {
	id, err := uuid.Parse(strings.TrimSpace(raw))
	if err != nil {
		return "", mcpFail(name + " must be a UUID, as returned by the list tools.")
	}
	return id.String(), nil
}

func mcpLimit(raw, def, max int) (int, *mcp.CallToolResult) {
	if raw == 0 {
		return def, nil
	}
	if raw < 1 || raw > max {
		return 0, mcpFail("limit must be between 1 and " + strconv.Itoa(max) + ".")
	}
	return raw, nil
}

var (
	// mcpSecretKey matches object keys whose values are masked in every MCP
	// answer. Over-masking a harmless key is the accepted cost.
	mcpSecretKey = regexp.MustCompile(`(?i)pass|secret|token|key|credential|auth|private|cookie|session`)
	// mcpURLCreds matches user:password@ inside a string such as a DSN.
	mcpURLCreds = regexp.MustCompile(`(://[^/:@\s]+:)[^@\s]+@`)
)

// mcpObjectPathKeys hold the path of a file or object, not a credential. They
// stay readable inside a transfer item or an object description only: a
// connector config may well keep a real key under the name "key".
var mcpObjectPathKeys = map[string]bool{"key": true, "Key": true, "src_key": true, "dst_key": true}

// isTransferItem reports whether m is a plan item, a transfer item, a
// verification row or a connector.Object, by fields that only those have.
func isTransferItem(m map[string]any) bool {
	for _, k := range []string{"src_key", "dst_key"} {
		if _, ok := m[k]; ok {
			return true
		}
	}
	_, op := m["op"]
	_, src := m["src"]
	_, modTime := m["ModTime"]
	_, etag := m["ETag"]
	return (op && src) || (modTime && etag)
}

// maskSecrets masks every value under a secret-looking key, and the password
// part of any URL with embedded credentials. It runs over every MCP answer, not
// just connector configs, so a secret that reaches an unexpected field is still
// masked.
func maskSecrets(v any) any {
	switch x := v.(type) {
	case map[string]any:
		item := isTransferItem(x)
		for k, val := range x {
			_, isBool := val.(bool)
			if val != nil && !isBool && mcpSecretKey.MatchString(k) && (!item || !mcpObjectPathKeys[k]) {
				x[k] = "***"
				continue
			}
			x[k] = maskSecrets(val)
		}
		return x
	case []any:
		for i := range x {
			x[i] = maskSecrets(x[i])
		}
		return x
	case string:
		return mcpURLCreds.ReplaceAllString(x, "${1}***@")
	}
	return v
}

// mcpSchema builds a strict object schema (additionalProperties false).
func mcpSchema(props map[string]any, required ...string) map[string]any {
	s := map[string]any{"type": "object", "properties": props, "additionalProperties": false}
	if len(required) > 0 {
		s["required"] = required
	}
	return s
}

func mcpUUIDProp(desc string) map[string]any {
	return map[string]any{"type": "string", "format": "uuid", "description": desc}
}

func mcpLimitProp(max int) map[string]any {
	return map[string]any{"type": "integer", "minimum": 1, "maximum": max, "default": mcpDefaultLimit,
		"description": "Maximum rows to return."}
}

func boolPtr(b bool) *bool { return &b }

var mcpStatusRE = regexp.MustCompile(`^[A-Za-z_]{1,32}$`)

// mcpTools lists every tool. The read tools come first.
func (s *Server) mcpTools() []mcpTool {
	ro := func(title string) *mcp.ToolAnnotations {
		return &mcp.ToolAnnotations{Title: title, ReadOnlyHint: true, IdempotentHint: true, OpenWorldHint: boolPtr(false)}
	}
	wr := func(title string, destructive, idempotent, openWorld bool) *mcp.ToolAnnotations {
		return &mcp.ToolAnnotations{Title: title, DestructiveHint: boolPtr(destructive), IdempotentHint: idempotent, OpenWorldHint: boolPtr(openWorld)}
	}
	return []mcpTool{
		{
			tool: &mcp.Tool{Name: "list_jobs", Annotations: ro("List or get jobs"),
				Description: "List migration jobs, or get one job with its spec when job_id is given. Use it to find a job id before planning or starting a run.",
				InputSchema: mcpSchema(map[string]any{
					"job_id": mcpUUIDProp("Get this one job instead of listing."),
					"limit":  mcpLimitProp(mcpMaxLimit),
				})},
			handler: mcpTypedHandler(s.mcpListJobs),
		},
		{
			tool: &mcp.Tool{Name: "list_runs", Annotations: ro("List or get runs"),
				Description: "List runs, optionally for one job or status, or get one run with its progress (bytes_done, items_done, status) when run_id is given. Use it to follow a transfer or find a failed one.",
				InputSchema: mcpSchema(map[string]any{
					"run_id": mcpUUIDProp("Get this one run with its progress instead of listing."),
					"job_id": mcpUUIDProp("Only runs of this job."),
					"status": map[string]any{"type": "string", "maxLength": 32, "description": "Only runs with this status."},
					"limit":  mcpLimitProp(mcpMaxLimit),
				})},
			handler: mcpTypedHandler(s.mcpListRuns),
		},
		{
			tool: &mcp.Tool{Name: "list_run_items", Annotations: ro("List run items"),
				Description: "List the per-item transfer results of one run, paged. Use it to see which objects moved, failed or were skipped.",
				InputSchema: mcpSchema(map[string]any{
					"run_id": mcpUUIDProp("The run."),
					"limit":  mcpLimitProp(mcpMaxLimit),
					"offset": map[string]any{"type": "integer", "minimum": 0, "default": 0},
				}, "run_id")},
			handler: mcpTypedHandler(s.mcpListRunItems),
		},
		{
			tool: &mcp.Tool{Name: "get_run_verify", Annotations: ro("Get run verification"),
				Description: "Get the verification results of one run (checksums or sizes compared at source and destination). Use it after a run finishes to confirm the copy is correct.",
				InputSchema: mcpSchema(map[string]any{
					"run_id": mcpUUIDProp("The run."),
					"limit":  mcpLimitProp(mcpMaxLimit),
				}, "run_id")},
			handler: mcpTypedHandler(s.mcpGetRunVerify),
		},
		{
			tool: &mcp.Tool{Name: "list_connectors", Annotations: ro("List connectors"),
				Description: "List the storage connector schemes this server can read and write, with their capabilities. Use it to check a scheme before writing a job spec.",
				InputSchema: mcpSchema(map[string]any{"limit": mcpLimitProp(mcpMaxLimit)})},
			handler: mcpTypedHandler(s.mcpListConnectors),
		},
		{
			tool: &mcp.Tool{Name: "list_connector_configs", Annotations: ro("List connector configs"),
				Description: "List the named connector configurations, with every secret-looking value masked. Use it to see which endpoints a job can refer to by name.",
				InputSchema: mcpSchema(map[string]any{"limit": mcpLimitProp(mcpMaxLimit)})},
			handler: mcpTypedHandler(s.mcpListConnectorConfigs),
		},
		{
			tool: &mcp.Tool{Name: "list_audit_logs", Annotations: ro("List audit logs"),
				Description: "List recent audit log entries, newest first, optionally for one target. Use it to see who changed or started what; visible rows are the ones the REST audit route shows this key.",
				InputSchema: mcpSchema(map[string]any{
					"target": map[string]any{"type": "string", "maxLength": 256, "description": "Only entries for this target."},
					"limit":  mcpLimitProp(mcpMaxLimit),
				})},
			handler: mcpTypedHandler(s.mcpListAuditLogs),
		},
		{
			write: true,
			tool: &mcp.Tool{Name: "plan_job", Annotations: wr("Plan a job", false, true, false),
				Description: "Compute the plan for an existing job (what would be copied, and how) without moving data. Use it before starting a run to review the plan.",
				InputSchema: mcpSchema(map[string]any{"job_id": mcpUUIDProp("The job to plan.")}, "job_id")},
			handler: mcpTypedHandler(s.mcpPlanJob),
		},
		{
			write: true,
			tool: &mcp.Tool{Name: "start_run", Annotations: wr("Start a run of a job", false, false, true),
				Description: "Start a new run of an existing job; it copies data in the background. Use it only for a job already planned and reviewed; it cannot create or edit jobs.",
				InputSchema: mcpSchema(map[string]any{
					"job_id":      mcpUUIDProp("The existing job to run."),
					"parallelism": map[string]any{"type": "integer", "minimum": 0, "maximum": mcpMaxParallel, "default": 0, "description": "Parallel transfers; 0 uses the job's setting."},
					"detach":      map[string]any{"type": "boolean", "default": false},
				}, "job_id")},
			handler: mcpTypedHandler(s.mcpStartRun),
		},
		{
			write: true,
			tool: &mcp.Tool{Name: "cancel_run", Annotations: wr("Cancel a run", true, true, false),
				Description: "Cancel a run that is in progress. Use it to stop a transfer that is wrong or too slow; the cancel is journaled.",
				InputSchema: mcpSchema(map[string]any{"run_id": mcpUUIDProp("The run to cancel.")}, "run_id")},
			handler: mcpTypedHandler(s.mcpCancelRun),
		},
		{
			write: true,
			tool: &mcp.Tool{Name: "resume_run", Annotations: wr("Resume a run", false, false, true),
				Description: "Resume an interrupted or failed run from its saved state; verification is forced to checksum level. Use it after a crash or cancel instead of starting over.",
				InputSchema: mcpSchema(map[string]any{"run_id": mcpUUIDProp("The run to resume.")}, "run_id")},
			handler: mcpTypedHandler(s.mcpResumeRun),
		},
	}
}

type mcpListJobsArgs struct {
	JobID string `json:"job_id"`
	Limit int    `json:"limit"`
}

func (s *Server) mcpListJobs(ctx context.Context, a mcpListJobsArgs) *mcp.CallToolResult {
	if a.JobID != "" {
		id, fail := mcpUUID("job_id", a.JobID)
		if fail != nil {
			return fail
		}
		st, body := s.mcpAPI(ctx, http.MethodGet, "/api/v1/jobs/"+id, nil)
		return mcpFromREST(st, body, mcpObject("job"))
	}
	limit, fail := mcpLimit(a.Limit, mcpDefaultLimit, mcpMaxLimit)
	if fail != nil {
		return fail
	}
	st, body := s.mcpAPI(ctx, http.MethodGet, "/api/v1/jobs", nil)
	return mcpFromREST(st, body, func(b []byte) (any, *mcp.CallToolResult) { return mcpList(b, limit) })
}

type mcpListRunsArgs struct {
	RunID  string `json:"run_id"`
	JobID  string `json:"job_id"`
	Status string `json:"status"`
	Limit  int    `json:"limit"`
}

func (s *Server) mcpListRuns(ctx context.Context, a mcpListRunsArgs) *mcp.CallToolResult {
	if a.RunID != "" {
		id, fail := mcpUUID("run_id", a.RunID)
		if fail != nil {
			return fail
		}
		st, body := s.mcpAPI(ctx, http.MethodGet, "/api/v1/runs/"+id, nil)
		return mcpFromREST(st, body, mcpObject("run"))
	}
	limit, fail := mcpLimit(a.Limit, mcpDefaultLimit, mcpMaxLimit)
	if fail != nil {
		return fail
	}
	q := url.Values{"limit": {strconv.Itoa(limit + 1)}}
	if a.JobID != "" {
		id, fail := mcpUUID("job_id", a.JobID)
		if fail != nil {
			return fail
		}
		q.Set("job_id", id)
	}
	if a.Status != "" {
		if !mcpStatusRE.MatchString(a.Status) {
			return mcpFail("status must be a plain word such as running, done or failed.")
		}
		q.Set("status", a.Status)
	}
	st, body := s.mcpAPI(ctx, http.MethodGet, "/api/v1/runs?"+q.Encode(), nil)
	return mcpFromREST(st, body, func(b []byte) (any, *mcp.CallToolResult) { return mcpList(b, limit) })
}

type mcpRunPagedArgs struct {
	RunID  string `json:"run_id"`
	Limit  int    `json:"limit"`
	Offset int    `json:"offset"`
}

func (s *Server) mcpListRunItems(ctx context.Context, a mcpRunPagedArgs) *mcp.CallToolResult {
	id, fail := mcpUUID("run_id", a.RunID)
	if fail != nil {
		return fail
	}
	limit, fail := mcpLimit(a.Limit, mcpDefaultLimit, mcpMaxLimit)
	if fail != nil {
		return fail
	}
	if a.Offset < 0 {
		return mcpFail("offset must be 0 or more.")
	}
	q := url.Values{"limit": {strconv.Itoa(limit)}, "offset": {strconv.Itoa(a.Offset)}}
	st, body := s.mcpAPI(ctx, http.MethodGet, "/api/v1/runs/"+id+"/items?"+q.Encode(), nil)
	return mcpFromREST(st, body, mcpPaged)
}

type mcpRunVerifyArgs struct {
	RunID string `json:"run_id"`
	Limit int    `json:"limit"`
}

func (s *Server) mcpGetRunVerify(ctx context.Context, a mcpRunVerifyArgs) *mcp.CallToolResult {
	id, fail := mcpUUID("run_id", a.RunID)
	if fail != nil {
		return fail
	}
	limit, fail := mcpLimit(a.Limit, mcpDefaultLimit, mcpMaxLimit)
	if fail != nil {
		return fail
	}
	st, body := s.mcpAPI(ctx, http.MethodGet, "/api/v1/runs/"+id+"/verify", nil)
	return mcpFromREST(st, body, func(b []byte) (any, *mcp.CallToolResult) { return mcpList(b, limit) })
}

type mcpLimitArgs struct {
	Limit int `json:"limit"`
}

func (s *Server) mcpListConnectors(ctx context.Context, a mcpLimitArgs) *mcp.CallToolResult {
	limit, fail := mcpLimit(a.Limit, mcpDefaultLimit, mcpMaxLimit)
	if fail != nil {
		return fail
	}
	st, body := s.mcpAPI(ctx, http.MethodGet, "/api/v1/connectors", nil)
	return mcpFromREST(st, body, func(b []byte) (any, *mcp.CallToolResult) { return mcpList(b, limit) })
}

func (s *Server) mcpListConnectorConfigs(ctx context.Context, a mcpLimitArgs) *mcp.CallToolResult {
	limit, fail := mcpLimit(a.Limit, mcpDefaultLimit, mcpMaxLimit)
	if fail != nil {
		return fail
	}
	st, body := s.mcpAPI(ctx, http.MethodGet, "/api/v1/connector-configs", nil)
	return mcpFromREST(st, body, func(b []byte) (any, *mcp.CallToolResult) { return mcpList(b, limit) })
}

type mcpAuditArgs struct {
	Target string `json:"target"`
	Limit  int    `json:"limit"`
}

func (s *Server) mcpListAuditLogs(ctx context.Context, a mcpAuditArgs) *mcp.CallToolResult {
	limit, fail := mcpLimit(a.Limit, mcpDefaultLimit, mcpMaxLimit)
	if fail != nil {
		return fail
	}
	if len(a.Target) > 256 {
		return mcpFail("target must be at most 256 characters.")
	}
	q := url.Values{"limit": {strconv.Itoa(limit + 1)}}
	if a.Target != "" {
		q.Set("target", a.Target)
	}
	st, body := s.mcpAPI(ctx, http.MethodGet, "/api/v1/audit-logs?"+q.Encode(), nil)
	return mcpFromREST(st, body, func(b []byte) (any, *mcp.CallToolResult) { return mcpList(b, limit) })
}

type mcpJobIDArgs struct {
	JobID string `json:"job_id"`
}

func (s *Server) mcpPlanJob(ctx context.Context, a mcpJobIDArgs) *mcp.CallToolResult {
	id, fail := mcpUUID("job_id", a.JobID)
	if fail != nil {
		return fail
	}
	st, body := s.mcpAPI(ctx, http.MethodPost, "/api/v1/jobs/"+id+"/plan", map[string]any{})
	return mcpFromREST(st, body, mcpPlan)
}

type mcpStartRunArgs struct {
	JobID       string `json:"job_id"`
	Parallelism int    `json:"parallelism"`
	Detach      bool   `json:"detach"`
}

func (s *Server) mcpStartRun(ctx context.Context, a mcpStartRunArgs) *mcp.CallToolResult {
	id, fail := mcpUUID("job_id", a.JobID)
	if fail != nil {
		return fail
	}
	if a.Parallelism < 0 || a.Parallelism > mcpMaxParallel {
		return mcpFail("parallelism must be between 0 and " + strconv.Itoa(mcpMaxParallel) + ".")
	}
	body := map[string]any{"parallelism": a.Parallelism, "detach": a.Detach}
	st, rb := s.mcpAPI(ctx, http.MethodPost, "/api/v1/jobs/"+id+"/runs", body)
	return mcpFromREST(st, rb, mcpObject(""))
}

type mcpRunIDArgs struct {
	RunID string `json:"run_id"`
}

func (s *Server) mcpCancelRun(ctx context.Context, a mcpRunIDArgs) *mcp.CallToolResult {
	id, fail := mcpUUID("run_id", a.RunID)
	if fail != nil {
		return fail
	}
	st, body := s.mcpAPI(ctx, http.MethodPost, "/api/v1/runs/"+id+"/cancel", map[string]any{})
	return mcpFromREST(st, body, mcpObject(""))
}

func (s *Server) mcpResumeRun(ctx context.Context, a mcpRunIDArgs) *mcp.CallToolResult {
	id, fail := mcpUUID("run_id", a.RunID)
	if fail != nil {
		return fail
	}
	st, body := s.mcpAPI(ctx, http.MethodPost, "/api/v1/runs/"+id+"/resume", map[string]any{})
	return mcpFromREST(st, body, mcpObject(""))
}

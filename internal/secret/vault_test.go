package secret

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/deziss/movexa/pkg/connector"
)

// secretRef keeps the tests readable: they exercise the connector.SecretRef
// entry point without each spelling out the type name.
func secretRef(s string) connector.SecretRef { return connector.SecretRef(s) }

// vaultHandlers configures a stand-in Vault KV v2 endpoint. Every branch of
// resolveVault is reachable this way, which is the point of keeping the base
// URL injectable rather than importing the Vault SDK: the real dependency would
// make these paths untestable without a live server.
type vaultHandlers struct {
	// okBody is returned verbatim for a 200 on a known path.
	okBody string
	// notFoundKey serves a well-formed KV v2 body that lacks the requested key.
	notFoundKey bool
	// status, when non-zero, is returned for every request.
	status int
	// rawBody accompanies status for the non-200 branches.
	rawBody string
	// capture, when set, receives the last request seen — used to assert the
	// headers and path Vault actually requires.
	capture *capturedRequest
}

type capturedRequest struct {
	path      string
	token     string
	namespace string
}

func vaultServer(t *testing.T, h vaultHandlers) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if h.capture != nil {
			h.capture.path = r.URL.Path
			h.capture.token = r.Header.Get("X-Vault-Token")
			h.capture.namespace = r.Header.Get("X-Vault-Namespace")
		}
		switch {
		case h.status != 0:
			w.WriteHeader(h.status)
			// Deliberately echoes a plausible secret: an error path that included
			// the response body would fail TestErrorsNeverCarryTheValue.
			_, _ = w.Write([]byte(h.rawBody))
		case h.notFoundKey:
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"data":{"data":{"other":"` + canary + `"},"metadata":{"version":1}}}`))
		default:
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(h.okBody))
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

func TestResolveVaultSuccess(t *testing.T) {
	cap := &capturedRequest{}
	srv := vaultServer(t, vaultHandlers{
		okBody:  `{"data":{"data":{"password":"` + canary + `"},"metadata":{"version":3}}}`,
		capture: cap,
	})

	got, err := NewResolver(
		WithVaultAddr(srv.URL),
		WithVaultToken("hvs.test-token"),
		WithVaultNamespace("team-a"),
	).Resolve(context.Background(), "vault:kv/movexa#password")
	if err != nil {
		t.Fatalf("Resolve = %v", err)
	}
	if got != canary {
		t.Fatalf("Resolve = %q, want the KV value", got)
	}

	// The KV v2 request contract: /v1/<path>, token header, namespace header.
	if cap.path != "/v1/kv/movexa" {
		t.Errorf("request path = %q, want /v1/kv/movexa", cap.path)
	}
	if cap.token != "hvs.test-token" {
		t.Errorf("X-Vault-Token = %q", cap.token)
	}
	if cap.namespace != "team-a" {
		t.Errorf("X-Vault-Namespace = %q, want team-a", cap.namespace)
	}
}

// TestResolveVaultReadsDoubledDataEnvelope pins the one thing every hand-rolled
// KV v2 client gets wrong: v2 nests the value at data.data.KEY, so reading
// data.KEY (the v1 shape) silently yields nothing.
func TestResolveVaultReadsDoubledDataEnvelope(t *testing.T) {
	v1Shaped := vaultServer(t, vaultHandlers{okBody: `{"data":{"password":"` + canary + `"}}`})
	_, err := NewResolver(WithVaultAddr(v1Shaped.URL), WithVaultToken("t")).
		Resolve(context.Background(), "vault:kv/movexa#password")
	if !errors.Is(err, ErrUnresolved) {
		t.Fatalf("a KV v1-shaped body must not resolve; got err = %v", err)
	}
	if strings.Contains(err.Error(), canary) {
		t.Fatalf("error leaked the value: %v", err)
	}
}

func TestResolveVaultFailures(t *testing.T) {
	okSrv := vaultServer(t, vaultHandlers{okBody: `{"data":{"data":{"k":"v"}}}`})
	tests := []struct {
		name    string
		ref     string
		opts    []Option
		wantErr error
	}{
		{
			name:    "no hash in reference",
			ref:     "vault:kv/movexa",
			opts:    []Option{WithVaultAddr(okSrv.URL), WithVaultToken("t")},
			wantErr: ErrMalformed,
		},
		{
			name:    "empty key",
			ref:     "vault:kv/movexa#",
			opts:    []Option{WithVaultAddr(okSrv.URL), WithVaultToken("t")},
			wantErr: ErrMalformed,
		},
		{
			name:    "empty path",
			ref:     "vault:#key",
			opts:    []Option{WithVaultAddr(okSrv.URL), WithVaultToken("t")},
			wantErr: ErrMalformed,
		},
		{
			name:    "no addr configured",
			ref:     "vault:kv/movexa#k",
			opts:    []Option{WithVaultAddr(""), WithVaultToken("t")},
			wantErr: ErrUnresolved,
		},
		{
			name:    "no token configured",
			ref:     "vault:kv/movexa#k",
			opts:    []Option{WithVaultAddr(okSrv.URL), WithVaultToken("")},
			wantErr: ErrUnresolved,
		},
		{
			name:    "permission denied",
			ref:     "vault:kv/movexa#k",
			opts:    []Option{WithVaultAddr(vaultServer(t, vaultHandlers{status: http.StatusForbidden, rawBody: `{"errors":["permission denied"]}`}).URL), WithVaultToken("t")},
			wantErr: ErrUnresolved,
		},
		{
			name:    "secret not found",
			ref:     "vault:kv/movexa#k",
			opts:    []Option{WithVaultAddr(vaultServer(t, vaultHandlers{status: http.StatusNotFound, rawBody: `{"errors":["1 error during read"]}`}).URL), WithVaultToken("t")},
			wantErr: ErrUnresolved,
		},
		{
			name:    "malformed JSON",
			ref:     "vault:kv/movexa#k",
			opts:    []Option{WithVaultAddr(vaultServer(t, vaultHandlers{okBody: `not json`}).URL), WithVaultToken("t")},
			wantErr: ErrUnresolved,
		},
		{
			name:    "requested key absent",
			ref:     "vault:kv/movexa#password",
			opts:    []Option{WithVaultAddr(vaultServer(t, vaultHandlers{notFoundKey: true}).URL), WithVaultToken("t")},
			wantErr: ErrUnresolved,
		},
		{
			name:    "non-string value",
			ref:     "vault:kv/movexa#k",
			opts:    []Option{WithVaultAddr(vaultServer(t, vaultHandlers{okBody: `{"data":{"data":{"k":{"nested":true}}}}`}).URL), WithVaultToken("t")},
			wantErr: ErrUnresolved,
		},
		{
			name:    "empty value",
			ref:     "vault:kv/movexa#k",
			opts:    []Option{WithVaultAddr(vaultServer(t, vaultHandlers{okBody: `{"data":{"data":{"k":""}}}`}).URL), WithVaultToken("t")},
			wantErr: ErrUnresolved,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := NewResolver(tt.opts...).Resolve(context.Background(), tt.ref)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("err = %v, want %v", err, tt.wantErr)
			}
		})
	}
}

// TestResolveVaultFallsBackToEnv proves the VAULT_ADDR/VAULT_TOKEN defaults are
// actually read, so an operator with a working `vault` login needs no
// Movexa-specific configuration.
func TestResolveVaultFallsBackToEnv(t *testing.T) {
	srv := vaultServer(t, vaultHandlers{okBody: `{"data":{"data":{"k":"` + canary + `"}}}`, capture: &capturedRequest{}})
	t.Setenv(envVaultAddr, srv.URL)
	t.Setenv(envVaultToken, "from-env")
	t.Setenv(envVaultNamespace, "env-ns")

	got, err := NewResolver().Resolve(context.Background(), "vault:kv/movexa#k")
	if err != nil {
		t.Fatalf("Resolve = %v", err)
	}
	if got != canary {
		t.Fatalf("got %q", got)
	}
}

// TestResolveVaultIgnoresUnrelatedEnv guards the env-prefix mistake: a
// MOVEXA_-prefixed Vault variable is not what Vault (or any of its SDKs) reads.
func TestResolveVaultIgnoresUnrelatedEnv(t *testing.T) {
	t.Setenv(envVaultAddr, "")
	t.Setenv(envVaultToken, "")
	t.Setenv("MOVEXA_VAULT_ADDR", "http://should-not-be-used")
	_, err := NewResolver().Resolve(context.Background(), "vault:kv/movexa#k")
	if !errors.Is(err, ErrUnresolved) {
		t.Fatalf("err = %v, want ErrUnresolved", err)
	}
	if !strings.Contains(err.Error(), envVaultAddr) {
		t.Errorf("error should name the variable to set, got: %v", err)
	}
}

// TestDecodeValueNeverGuessesAtEncoding pins the deliberate decision documented
// on decodeValue: a JSON string is returned verbatim, and only a genuinely
// non-string JSON value is refused. Base64-decoding a credential that merely
// happens to decode would corrupt the common case (most Vault credentials are
// base64-shaped) with no way to tell the operator.
func TestDecodeValueNeverGuessesAtEncoding(t *testing.T) {
	got, err := decodeValue([]byte(`"aHVudGVy"`))
	if err != nil || got != "aHVudGVy" {
		t.Fatalf("decodeValue = (%q, %v), want the string verbatim", got, err)
	}
	if _, err := decodeValue([]byte(`{"nested":true}`)); err == nil {
		t.Fatal("a non-string JSON value must be refused")
	}
}

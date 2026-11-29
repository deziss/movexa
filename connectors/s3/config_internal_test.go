// Credential-resolution tests for resolveConfig. In-package (rather than the
// black-box s3_test package) because resolution is unexported, and in-process
// (rather than against MinIO) because what is being proved is *which string the
// reference produced*, which is observable without a network.
package s3

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/deziss/movexa/internal/secret"
	"github.com/deziss/movexa/pkg/connector"
)

// The point of the internal/secret consolidation, stated as a test: an
// Endpoint.Secret using a scheme other than env: used to be a hard error in
// every connector, so a deployment keeping keys on disk or in Vault could not
// express it. Each case below resolves through ep.Secret and asserts the value
// that reaches the client config.
func TestResolveConfigSecretSchemes(t *testing.T) {
	dir := t.TempDir()
	keyFile := filepath.Join(dir, "secret_key")
	const fileValue = "wJalr-file-key"
	if err := os.WriteFile(keyFile, []byte(fileValue+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	t.Setenv("MOVEXA_TEST_S3_KEY", "wJalr-env-key")

	tests := []struct {
		name string
		ref  string
		want string
	}{
		{"env scheme", "env:MOVEXA_TEST_S3_KEY", "wJalr-env-key"},
		{"file scheme", "file:" + filepath.ToSlash(keyFile), fileValue},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ep := connector.Endpoint{
				Scheme: "s3",
				Host:   "bucket",
				Secret: connector.SecretRef(tt.ref),
			}
			cfg, err := resolveConfig(ep)
			if err != nil {
				t.Fatalf("resolveConfig: %v", err)
			}
			if cfg.secretKey != tt.want {
				t.Errorf("secretKey = %q, want %q", cfg.secretKey, tt.want)
			}
		})
	}
}

// A literal in ep.Secret is refused, not used, and the refusal never repeats it.
func TestResolveConfigRefusesLiteralSecret(t *testing.T) {
	const canary = "hunter2-not-in-any-error"
	ep := connector.Endpoint{Scheme: "s3", Host: "bucket", Secret: connector.SecretRef(canary)}
	_, err := resolveConfig(ep)
	if err == nil {
		t.Fatal("a literal secret must be refused")
	}
	if !errors.Is(err, secret.ErrLiteral) && !errors.Is(err, secret.ErrUnsupportedScheme) {
		t.Errorf("err = %v, want a non-reference refusal", err)
	}
	if strings.Contains(err.Error(), canary) {
		t.Errorf("error leaked the credential: %v", err)
	}
}

// The escape hatch and the env fallback still win in the documented order, so
// the MinIO-driven tests and docker-compose wiring keep working unchanged.
func TestResolveConfigOrderingUnchanged(t *testing.T) {
	t.Setenv("MOVEXA_TEST_S3_KEY", "from-ref")
	t.Setenv(envSecretKey, "from-env-var")

	t.Run("params escape hatch wins", func(t *testing.T) {
		cfg, err := resolveConfig(connector.Endpoint{
			Host:   "bucket",
			Secret: connector.SecretRef("env:MOVEXA_TEST_S3_KEY"),
			Params: map[string]string{"secret_key": "from-params"},
		})
		if err != nil {
			t.Fatal(err)
		}
		if cfg.secretKey != "from-params" {
			t.Errorf("secretKey = %q, want the params value", cfg.secretKey)
		}
	})

	t.Run("env fallback when no reference", func(t *testing.T) {
		cfg, err := resolveConfig(connector.Endpoint{Host: "bucket"})
		if err != nil {
			t.Fatal(err)
		}
		if cfg.secretKey != "from-env-var" {
			t.Errorf("secretKey = %q, want $%s", cfg.secretKey, envSecretKey)
		}
	})

	t.Run("nothing configured is an error naming the schemes", func(t *testing.T) {
		t.Setenv(envSecretKey, "")
		_, err := resolveConfig(connector.Endpoint{Host: "bucket"})
		if err == nil {
			t.Fatal("want an error")
		}
		if !strings.Contains(err.Error(), "env:") {
			t.Errorf("error should tell the operator what to set: %v", err)
		}
	})
}

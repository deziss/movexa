package secret

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"
)

// Environment variables the vault: scheme reads, matching the names the
// official Vault CLI and every Vault SDK use, so an operator who already has a
// working `vault` login in an environment needs no Movexa-specific
// configuration.
const (
	envVaultAddr      = "VAULT_ADDR"
	envVaultToken     = "VAULT_TOKEN"
	envVaultNamespace = "VAULT_NAMESPACE"

	// vaultDefaultTimeout bounds a Vault read when the caller supplied no
	// client of its own. Vault is expected to answer in single-digit
	// milliseconds on a LAN; several seconds here means something is wrong,
	// and a connector Open should fail with a message rather than hang a job.
	vaultDefaultTimeout = 10 * time.Second

	// maxVaultResponseBytes caps how much of a Vault response is decoded. A
	// KV v2 secret is a small JSON object; a response this large means the
	// configured VAULT_ADDR is not a Vault API endpoint.
	maxVaultResponseBytes = 4 << 20
)

// vaultConfig is the resolved vault: transport settings. The *Set flags exist
// because "" is a meaningful override in tests (it selects "no token was
// configured" separately from "VAULT_TOKEN said nothing"), so a plain string
// cannot carry both states.
type vaultConfig struct {
	addr, token, namespace   string
	addrSet, tokenSet, nsSet bool
	client                   *http.Client
}

// Resolve a "PATH#KEY" body against Vault's KV v2 HTTP API.
//
// # The request, in full
//
//	GET {addr}/v1/{path}
//	X-Vault-Token: {token}
//	X-Vault-Namespace: {namespace}   (only when a namespace is configured)
//
//	200 -> {"data":{"data":{"key":"value",...},"metadata":{...}}}
//
// The doubled `data` is not a mistake and is the one thing every hand-rolled
// KV v2 client gets wrong: v2 wraps the secret in a second envelope for
// version metadata, so the value lives at data.data.key. Reading data.key —
// what KV **v1** does — silently yields nothing here, which is why this
// function reports a missing key as its own error rather than an empty success.
//
// # Why no Vault SDK
//
// The hashicorp/vault-api dependency would add auth-method, transit, PKI and
// retry machinery Movexa does not use, plus its transitive tree, to a binary
// whose build constraint is a single static CGO-free executable (AGENTS.md).
// What this package needs is one documented read. Keeping the base URL
// injectable instead buys something the SDK would not: vault_test.go covers
// every branch below, including 403/404/malformed-JSON, against
// net/http/httptest.
func (r *Resolver) resolveVault(ctx context.Context, body string) (string, error) {
	path, key, ok := strings.Cut(body, "#")
	if !ok || path == "" || key == "" {
		return "", fmt.Errorf("%w: %s reference %q must be vault:PATH#KEY", ErrMalformed, SchemeVault, SchemeVault+body)
	}

	cfg := r.vaultSettings()
	if cfg.addr == "" {
		return "", fmt.Errorf("%w: vault: reference needs %s to be set (or WithVaultAddr)", ErrUnresolved, envVaultAddr)
	}
	if cfg.token == "" {
		return "", fmt.Errorf("%w: vault: reference needs %s to be set (or WithVaultToken)", ErrUnresolved, envVaultToken)
	}

	base, err := url.Parse(strings.TrimRight(cfg.addr, "/"))
	if err != nil || base.Scheme == "" || base.Host == "" {
		return "", fmt.Errorf("%w: %s is not a valid Vault base URL", ErrUnresolved, envVaultAddr)
	}
	// Path escape: join per segment so a KV path containing slashes still
	// reaches /v1/<path> rather than being percent-encoded into one blob
	// (`/v1/kv/movexa` is the request Vault documents, not
	// `/v1/kv%2Fmovexa`).
	u := *base
	u.Path = strings.TrimSuffix(u.Path, "/") + "/v1/" + strings.TrimPrefix(path, "/")

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return "", fmt.Errorf("%w: build Vault request: %v", ErrUnresolved, err)
	}
	req.Header.Set("X-Vault-Token", cfg.token)
	if cfg.namespace != "" {
		req.Header.Set("X-Vault-Namespace", cfg.namespace)
	}
	req.Header.Set("Accept", "application/json")

	resp, err := cfg.client.Do(req)
	if err != nil {
		// url.Error carries the URL, which can embed a namespace-qualified
		// path; that is configuration, never a secret, but it is also noise —
		// report the operation instead.
		return "", fmt.Errorf("%w: Vault read of %q failed: %v", ErrUnresolved, path, sanitizeURLErr(err))
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		// Vault's error bodies are human-readable and, in principle, could
		// quote a request value; the status code plus errors[] is enough to
		// act on, so the body is deliberately not included.
		return "", fmt.Errorf("%w: Vault returned HTTP %d for %q", ErrUnresolved, resp.StatusCode, path)
	}

	b, err := io.ReadAll(io.LimitReader(resp.Body, maxVaultResponseBytes))
	if err != nil {
		return "", fmt.Errorf("%w: read Vault response for %q: %v", ErrUnresolved, path, err)
	}

	var payload struct {
		Data struct {
			Data map[string]json.RawMessage `json:"data"`
		} `json:"data"`
	}
	if err := json.Unmarshal(b, &payload); err != nil {
		return "", fmt.Errorf("%w: Vault response for %q is not KV v2 JSON", ErrUnresolved, path)
	}
	raw, ok := payload.Data.Data[key]
	if !ok {
		return "", fmt.Errorf("%w: Vault secret %q has no key %q", ErrUnresolved, path, key)
	}

	v, err := decodeValue(raw)
	if err != nil {
		return "", fmt.Errorf("%w: Vault key %q in %q is not a string or bytes", ErrUnresolved, key, path)
	}
	if v == "" {
		return "", fmt.Errorf("%w: Vault key %q in %q is empty", ErrUnresolved, key, path)
	}
	return v, nil
}

// decodeValue accepts a KV v2 value that is a JSON string.
//
// # Why there is no base64 fallback
//
// A KV consumer that wrote raw bytes through encoding/json gets a JSON *string*
// containing base64, so a "detect and decode base64" fallback would be reachable
// — and would be wrong. The overwhelming majority of credentials stored in Vault
// are themselves base64 or base64-ish (service-account keys, opaque API tokens),
// so silently base64-decoding a value that merely happens to decode turns a
// working secret into a corrupt one, on a path with no way to tell the operator.
// A string is therefore returned verbatim; a genuinely non-string JSON value is
// refused rather than guessed at.
func decodeValue(raw json.RawMessage) (string, error) {
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		return s, nil
	}
	return "", errors.New("not a JSON string")
}

// vaultSettings resolves the vault: transport settings, preferring explicit
// Option values and falling back to the environment. Env lookups here are NOT
// cached: VAULT_ADDR is read once per resolution at most, so caching would buy
// nothing a connector needs and would make the env-injection tests in
// vault_test.go order-dependent.
func (r *Resolver) vaultSettings() vaultConfig {
	cfg := r.vault
	if !cfg.addrSet {
		cfg.addr = os.Getenv(envVaultAddr)
	}
	if !cfg.tokenSet {
		cfg.token = os.Getenv(envVaultToken)
	}
	if !cfg.nsSet {
		cfg.namespace = os.Getenv(envVaultNamespace)
	}
	if cfg.client == nil {
		cfg.client = &http.Client{Timeout: vaultDefaultTimeout}
	}
	return cfg
}

// sanitizeURLErr keeps a transport error from restating the full request URL.
// A Vault address is configuration rather than a secret, but the redaction
// guarantee in the package doc comment is easier to hold — and the message
// easier to read — when request metadata never reaches an error at all. The
// useful half of a *url.Error ("dial tcp: connection refused") is kept.
func sanitizeURLErr(err error) error {
	var ue *url.Error
	if errors.As(err, &ue) {
		return fmt.Errorf("%s: %v", ue.Op, ue.Err)
	}
	return err
}

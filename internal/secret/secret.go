// Package secret resolves the secret *references* AGENTS.md requires every
// JobSpec, connector_config row and Endpoint.Secret field to carry.
//
// # Why references, resolved at run time
//
// A migration spec is a document: it is written by one person, stored in git,
// POSTed to the API, echoed by `movexa plan`, journalled in the audit log and
// sometimes printed in a failure message. Anything literal that appears in it
// leaks through every one of those paths at once. So a spec never names a
// password — it names *where the password lives*, and this package turns that
// location back into a value at the moment a connector opens a Session. The
// indirection is also what lets one spec file work unchanged in dev, staging
// and production, which is the whole point of a migration orchestrator.
//
// # Reference grammar
//
//	env:VARNAME      the process environment variable VARNAME
//	file:PATH        the contents of PATH, one trailing newline trimmed
//	vault:PATH#KEY   HashiCorp Vault KV v2 read of KEY at PATH
//
// file: exists for the mounted-secret pattern every container runtime
// implements (Docker `--secret`, Kubernetes projected secret volumes): the
// platform writes the value into a file, and the only correct thing a process
// can do is read that file. Exactly one trailing newline (LF or CRLF) is
// trimmed, because that is the one byte runtimes add and the one byte nobody
// means.
//
// vault: reads KV v2 over plain net/http — `GET {VAULT_ADDR}/v1/{PATH}` with
// `X-Vault-Token` (plus `X-Vault-Namespace` when VAULT_NAMESPACE is set),
// decoding `data.data.KEY`. Deliberately no hashicorp/vault-api dependency:
// one documented GET request does not justify importing that library's
// transitive surface into a single-static-binary build, and making the base URL
// injectable (WithVaultAddr) is what lets vault_test.go exercise every branch
// against net/http/httptest instead of a live Vault server.
//
// # What is refused, and why the refusal is loud
//
// `literal:` is rejected outright, and so is a bare value with no recognized
// scheme. Accepting either would make the reference grammar optional, and an
// optional rule here is not a rule: the failure mode is not an error message,
// it is a production password quietly committed to a repository because
// `secret: "hunter2"` happened to work in dev. Better to fail one job at Open
// time than to leak one credential forever. Both refusals name *schemes* in
// their errors, never the offending text — see the redaction guarantee below.
//
// # Redaction guarantee
//
// No error this package returns contains a resolved secret value, the rejected
// literal it was asked to resolve, or any response body. Errors name a
// reference's scheme, the variable name, the path, the Vault key, or an HTTP
// status code — the metadata an operator needs to fix the config, none of
// which is the secret. That is a property of the code rather than a convention:
// a resolved value is only ever assigned to a local and returned, never
// formatted into an error, and secret_test.go / vault_test.go assert it by
// failing resolution in front of values that are present and distinctive.
//
// # Who may import this
//
// connectors/* and internal/*. pkg/connector must not (AGENTS.md): the frozen
// plugin contract only describes a SecretRef; resolving one is an
// infrastructure concern that lives behind that boundary.
package secret

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/deziss/movexa/pkg/connector"
)

// The reference schemes. Exported so connectors, docs and tests can name a
// scheme in a message instead of each re-declaring its own copy of the literal
// — the pre-history of this package was sixteen of those copies.
const (
	SchemeEnv   = "env:"
	SchemeFile  = "file:"
	SchemeVault = "vault:"

	// SchemeLiteral names the form this package refuses: a spec that says
	// "the value IS the value". Exported so a connector's doc comment can
	// point at the rejection instead of paraphrasing it.
	SchemeLiteral = "literal:"
)

// maxSecretBytes caps a resolved value. Not a security boundary — it exists so
// a mistyped file: path that names a 40GB export produces an error instead of
// an out-of-memory kill inside a worker. Real credentials are tens to hundreds
// of bytes; a service-account JSON key is the largest thing expected here.
const maxSecretBytes = 1 << 20

var (
	// ErrLiteral reports a reference that carries a value instead of a
	// location: either the explicit "literal:" scheme or a bare string with
	// no scheme at all. Both mean the same thing and get the same advice.
	ErrLiteral = errors.New("secret: value carries no reference scheme: expected env:VARNAME, file:PATH or vault:PATH#KEY")

	// ErrUnsupportedScheme reports a reference that does look like a reference
	// (it carries a scheme) but names one this build does not implement, e.g.
	// "kms:alias/movexa".
	ErrUnsupportedScheme = errors.New("secret: unsupported secret reference scheme")

	// ErrMalformed reports a reference whose scheme is known but whose body is
	// unusable: "env:" with no variable name, "file:" with no path, or
	// "vault:path" with no "#key".
	ErrMalformed = errors.New("secret: malformed secret reference")

	// ErrUnresolved reports a well-formed reference whose location produced
	// nothing: the env var is unset, the file is missing/unreadable/empty, or
	// the Vault read failed or has no such key.
	ErrUnresolved = errors.New("secret: secret reference did not resolve")
)

// Resolver turns references into values. It is safe for concurrent use by
// multiple goroutines: a Session is required to be concurrency-safe, and one
// Session may resolve credentials from several chunk-transfer goroutines.
//
// A Resolver caches env: lookups for its own lifetime, which is why connectors
// construct one per Open instead of sharing a process-wide singleton: a
// long-lived process holding a singleton stops observing environment changes
// (which tests, and `systemctl set-environment`, rely on), while a per-Open
// Resolver still amortizes repeat lookups within one Open and re-reads the
// environment for every new Session.
type Resolver struct {
	vault vaultConfig

	mu     sync.Mutex
	envMem map[string]envEntry
}

type envEntry struct {
	value string
	found bool
}

// Option configures a Resolver. Every option exists so behavior that would
// otherwise need a live secrets backend is testable in-process.
type Option func(*Resolver)

// WithVaultAddr overrides the Vault base URL VAULT_ADDR would otherwise
// provide. This is the injection point vault_test.go uses to point resolution
// at an httptest server.
func WithVaultAddr(addr string) Option {
	return func(r *Resolver) { r.vault.addr, r.vault.addrSet = addr, true }
}

// WithVaultToken overrides the token VAULT_TOKEN would otherwise provide.
func WithVaultToken(token string) Option {
	return func(r *Resolver) { r.vault.token, r.vault.tokenSet = token, true }
}

// WithVaultNamespace overrides the VAULT_NAMESPACE header (a Vault Enterprise
// tenancy scope; empty means the header is not sent at all).
func WithVaultNamespace(ns string) Option {
	return func(r *Resolver) { r.vault.namespace, r.vault.nsSet = ns, true }
}

// WithHTTPClient overrides the http.Client used for vault: reads — for a caller
// that needs a proxy, a custom TLS config, or a tighter timeout than the
// package default.
func WithHTTPClient(c *http.Client) Option {
	return func(r *Resolver) {
		if c != nil {
			r.vault.client = c
		}
	}
}

// NewResolver builds a Resolver with no cached lookups and with vault: settings
// taken from VAULT_ADDR / VAULT_TOKEN / VAULT_NAMESPACE at first use rather
// than at construction, so a process that sets those variables after init is
// still honored.
func NewResolver(opts ...Option) *Resolver {
	r := &Resolver{}
	for _, o := range opts {
		o(r)
	}
	return r
}

// Resolve turns one reference into its value. See the package doc comment for
// the grammar and the redaction guarantee. ctx matters only to vault: reads,
// the only network calls here.
func (r *Resolver) Resolve(ctx context.Context, ref string) (string, error) {
	switch {
	case ref == "":
		return "", fmt.Errorf("%w: reference is empty", ErrMalformed)

	case strings.HasPrefix(ref, SchemeLiteral):
		// The remainder IS the secret, which is precisely why it is not echoed.
		return "", fmt.Errorf("%w: the %q scheme is refused by design", ErrLiteral, SchemeLiteral)

	case strings.HasPrefix(ref, SchemeEnv):
		return r.resolveEnv(strings.TrimPrefix(ref, SchemeEnv))

	case strings.HasPrefix(ref, SchemeFile):
		return resolveFile(strings.TrimPrefix(ref, SchemeFile))

	case strings.HasPrefix(ref, SchemeVault):
		return r.resolveVault(ctx, strings.TrimPrefix(ref, SchemeVault))

	default:
		if scheme, isScheme := schemeOf(ref); isScheme {
			return "", fmt.Errorf("%w: %q", ErrUnsupportedScheme, scheme)
		}
		return "", ErrLiteral
	}
}

// ResolveRef is Resolve for a pkg/connector.SecretRef, so a connector's call
// site reads as one step rather than a cast plus a call. Behavior is identical.
func (r *Resolver) ResolveRef(ctx context.Context, ref connector.SecretRef) (string, error) {
	return r.Resolve(ctx, string(ref))
}

// IsRef reports whether s names a location this Resolver can resolve — one of
// the three supported schemes with a well-formed body. It deliberately agrees
// with Resolve rather than with "contains a colon", including vault:'s
// requirement of a "#KEY": callers use IsRef to decide whether a spec field
// still needs resolution, so a false positive here means silently skipping a
// resolution the caller owed, and a false negative means trying to resolve
// something that was always a plain value.
func IsRef(s string) bool {
	if rest, ok := strings.CutPrefix(s, SchemeEnv); ok {
		return rest != ""
	}
	if rest, ok := strings.CutPrefix(s, SchemeFile); ok {
		return rest != ""
	}
	if rest, ok := strings.CutPrefix(s, SchemeVault); ok {
		path, key, found := strings.Cut(rest, "#")
		return found && path != "" && key != ""
	}
	return false
}

// resolveEnv reads VARNAME from the process environment, caching either answer
// — positive and negative alike, because an env var that was absent when an
// Open started has not become present halfway through it.
func (r *Resolver) resolveEnv(varName string) (string, error) {
	if varName == "" {
		return "", fmt.Errorf("%w: %s names no variable", ErrMalformed, SchemeEnv)
	}

	r.mu.Lock()
	e, cached := r.envMem[varName]
	r.mu.Unlock()
	if cached {
		if !e.found || e.value == "" {
			return "", fmt.Errorf("%w: env var %s (from secret reference) is not set", ErrUnresolved, varName)
		}
		return e.value, nil
	}

	v, ok := os.LookupEnv(varName)

	r.mu.Lock()
	if r.envMem == nil {
		r.envMem = make(map[string]envEntry, 4)
	}
	r.envMem[varName] = envEntry{value: v, found: ok}
	r.mu.Unlock()

	if !ok || v == "" {
		return "", fmt.Errorf("%w: env var %s (from secret reference) is not set", ErrUnresolved, varName)
	}
	return v, nil
}

// resolveFile reads a mounted-secret file. Only the path appears in any error:
// file contents never reach an error string, and os.Open/ReadAll's own errors
// are path-and-errno only (os.PathError), so nothing downstream can smuggle the
// value out through one.
func resolveFile(path string) (string, error) {
	if path == "" {
		return "", fmt.Errorf("%w: %s names no path", ErrMalformed, SchemeFile)
	}
	// file: carries a filesystem path, not a URL, so a reference written on a
	// Linux deployment ("file:/var/run/secrets/token") still means the right
	// thing when the same spec is replayed on Windows, and vice versa.
	path = filepath.FromSlash(path)

	f, err := os.Open(path)
	if err != nil {
		return "", fmt.Errorf("%w: open %s: %w", ErrUnresolved, path, err)
	}
	defer func() { _ = f.Close() }()

	b, err := io.ReadAll(io.LimitReader(f, maxSecretBytes+1))
	if err != nil {
		return "", fmt.Errorf("%w: read %s: %w", ErrUnresolved, path, err)
	}
	if len(b) > maxSecretBytes {
		return "", fmt.Errorf("%w: %s is larger than the %d byte secret limit", ErrUnresolved, path, maxSecretBytes)
	}
	v := trimTrailingNewline(string(b))
	if v == "" {
		return "", fmt.Errorf("%w: %s is empty", ErrUnresolved, path)
	}
	return v, nil
}

// trimTrailingNewline removes exactly one trailing line terminator (CRLF or LF)
// and nothing else. Other leading/trailing whitespace is preserved: some
// providers do ship padded credentials, and trimming it would turn a working
// secret into an authentication failure that is miserable to diagnose.
func trimTrailingNewline(s string) string {
	s = strings.TrimSuffix(s, "\n")
	return strings.TrimSuffix(s, "\r")
}

// schemeOf reports whether ref is prefixed by something shaped like a URI
// scheme (a non-empty run of scheme characters before the first colon) and
// returns that scheme including its colon. It exists only to pick which of two
// rejections to report — "unimplemented scheme" versus "looks like a literal" —
// and to name the scheme in an error without naming the rest of the reference,
// which is the part that might be a secret. Both branches fail the call, so a
// literal password that happens to contain a colon ("pass:word") is rejected
// under the less-precise of the two messages; neither message can leak it.
func schemeOf(ref string) (scheme string, ok bool) {
	i := strings.IndexByte(ref, ':')
	if i <= 0 {
		return "", false
	}
	name := ref[:i]
	for _, r := range name {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9':
		case r == '+' || r == '-' || r == '.':
		default:
			return "", false
		}
	}
	return name + ":", true
}

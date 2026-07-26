package connector

import (
	"fmt"
	"net/url"
	"strings"
)

// Endpoint is a fully-resolved location: a scheme, a host part (meaning
// varies by scheme — empty for file://, "user@host:port" for sftp://, the
// bucket name for s3://), a path/key prefix, free-form params, and a secret
// REFERENCE (never a literal value — see SecretRef).
type Endpoint struct {
	Scheme Scheme
	Host   string
	Path   string
	Params map[string]string
	Secret SecretRef
}

// String reconstructs a URI-ish form for logging/display. It never includes
// Secret, since Secret is a reference and callers should not assume it's
// safe to print regardless (a reference can still name something sensitive,
// e.g. a vault path).
func (e Endpoint) String() string {
	host := e.Host
	path := e.Path
	if !strings.HasPrefix(path, "/") && host != "" {
		path = "/" + path
	}
	return fmt.Sprintf("%s://%s%s", e.Scheme, host, path)
}

// ParseURI parses a connector URI into an Endpoint. The secret, if any, is
// supplied out of band by the caller (job specs carry it as a separate
// "secret:" field — see pkg/movexatypes.EndpointSpec) and attached via
// WithSecret; ParseURI itself never extracts a secret from the URI (a
// password embedded in a URI is exactly what SecretRef exists to avoid).
//
// Scheme-specific host/path interpretation:
//   - file:///abs/path        -> Host="", Path="/abs/path"
//   - sftp://user@host:22/p   -> Host="user@host:22", Path="/p"
//   - s3://bucket/prefix?..   -> Host="bucket", Path="prefix" (no leading slash), query -> Params
func ParseURI(raw string) (Endpoint, error) {
	u, err := url.Parse(raw)
	if err != nil {
		return Endpoint{}, fmt.Errorf("connector: parse URI %q: %w", raw, err)
	}
	if u.Scheme == "" {
		return Endpoint{}, fmt.Errorf("%w: %q has no scheme", ErrInvalidURI, raw)
	}

	params := map[string]string{}
	for k, vals := range u.Query() {
		if len(vals) > 0 {
			params[k] = vals[0]
		}
	}

	ep := Endpoint{Scheme: u.Scheme, Params: params}

	switch u.Scheme {
	case "file":
		// url.Parse puts everything after "file://" into Path when there's
		// no explicit host (the common "file:///abs/path" triple-slash
		// form); Host stays empty either way for a local connector.
		ep.Path = u.Path
		if u.Host != "" && u.Host != "localhost" {
			// "file://host/path" isn't meaningful for a local connector.
			return Endpoint{}, fmt.Errorf("%w: file:// does not support a host (%q)", ErrInvalidURI, u.Host)
		}
	case "sftp":
		ep.Host = u.Host
		if u.User != nil {
			if pw, ok := u.User.Password(); ok && pw != "" {
				return Endpoint{}, fmt.Errorf("%w: sftp URI must not embed a password — use a secret reference", ErrInvalidURI)
			}
			ep.Host = u.User.Username() + "@" + u.Host
		}
		ep.Path = u.Path
	default:
		// s3:// and future schemes: Host = bucket/container, Path = key
		// prefix without a leading slash.
		ep.Host = u.Host
		ep.Path = strings.TrimPrefix(u.Path, "/")
	}
	return ep, nil
}

// WithSecret returns a copy of ep with Secret set — used after ParseURI to
// attach the out-of-band secret reference from a job spec.
func (e Endpoint) WithSecret(ref SecretRef) Endpoint {
	e.Secret = ref
	return e
}

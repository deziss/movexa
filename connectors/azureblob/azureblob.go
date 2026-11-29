// Package azureblob implements the azureblob:// connector on top of
// rclone's backend/azureblob (imported directly, not via backend/all — see
// docs/adr/0003-transport-libs.md) and connectors/rclonefs, the shared
// adapter bridging any rclone fs.Fs to pkg/connector.Session. See
// docs/CONNECTOR_GUIDE.md for the general connector-writing pattern.
//
// # Endpoint URI
//
// azureblob://container/prefix — Host/Path come from
// pkg/connector/endpoint.go's generic ParseURI branch (same shape as
// s3://); root passed to rclone is "container/prefix" (rclone's own
// "container/path" root convention for this backend). Recognized Params
// (each falls back to an env var, matching every other connector's
// MOVEXA_<SCHEME>_* convention):
//
//	account      - Storage account name.     Falls back to $MOVEXA_AZUREBLOB_ACCOUNT.
//	key          - TEST/DEV-ONLY escape hatch, see Credentials below.
//	endpoint     - Override blob endpoint (Azurite: http://127.0.0.1:10000/devstoreaccount1).
//	use_emulator - "true" to use Azurite's well-known devstoreaccount1 credentials.
//
// # Credentials
//
// Same resolution connectors/s3/connectors/smb/connectors/webdav all use:
// Params["key"] (test/dev) -> ep.Secret via "env:VARNAME" ->
// $MOVEXA_AZUREBLOB_KEY. internal/secret doesn't exist yet (see
// docs/DEFERRED.md) so this, like every other connector, only supports the
// env: scheme today.
//
// # Capabilities are static, not session-derived
//
// Unlike connectors/rclonefs.CapsFor (which recomputes Caps from a live
// fs.Fs — useful for a generic adapter that could wrap any backend),
// Azure Blob Storage's capabilities are backend-level constants: it always
// supports server-side Copy and always reports an MD5 content hash,
// regardless of account/container. Capabilities() is called before Open()
// (no live session yet), so those constants are returned directly rather
// than requiring a throwaway connection just to ask.
package azureblob

import (
	"context"
	"fmt"
	"os"
	"path"
	"strings"

	rcloneazureblob "github.com/rclone/rclone/backend/azureblob"
	"github.com/rclone/rclone/fs/config/configmap"

	"github.com/deziss/movexa/connectors/rclonefs"
	"github.com/deziss/movexa/internal/secret"
	"github.com/deziss/movexa/pkg/connector"
)

const secretRefEnvPrefix = secret.SchemeEnv

const (
	envAccount = "MOVEXA_AZUREBLOB_ACCOUNT"
	envKey     = "MOVEXA_AZUREBLOB_KEY"
)

// Connector is the azureblob:// connector.
type Connector struct{}

func New() *Connector { return &Connector{} }

func (c *Connector) Scheme() connector.Scheme { return "azureblob" }

func (c *Connector) Capabilities() connector.Caps {
	return connector.Caps{
		RandomRead:  true,
		RandomWrite: false, // see connectors/rclonefs's package doc comment.
		ServerCopy:  true,  // Azure Blob Storage always supports server-side Copy Blob.
		Multipart:   false,
		NativeHash:  connector.HashMD5,
		Location:    connector.LocalityCloud,
	}
}

func init() { connector.Register(New()) }

func (c *Connector) Open(ctx context.Context, ep connector.Endpoint) (connector.Session, error) {
	if ep.Host == "" {
		return nil, fmt.Errorf("azureblob: endpoint has no container: %s", ep)
	}
	root := ep.Host
	if p := strings.TrimPrefix(ep.Path, "/"); p != "" {
		root = path.Join(ep.Host, p)
	}

	account := firstNonEmpty(ep.Params["account"], os.Getenv(envAccount))
	key, err := resolveKey(ep)
	if err != nil {
		return nil, err
	}

	explicit := configmap.Simple{
		"account": account,
	}
	if key != "" {
		explicit["key"] = key
	}
	if v := ep.Params["endpoint"]; v != "" {
		explicit["endpoint"] = v
	}
	if v := ep.Params["use_emulator"]; v != "" {
		explicit["use_emulator"] = v
	}

	m, err := rclonefs.NewMapper("azureblob", explicit)
	if err != nil {
		return nil, err
	}

	f, err := rcloneazureblob.NewFs(ctx, "movexa-azureblob", root, m)
	if err != nil {
		return nil, fmt.Errorf("azureblob: open %s: %w", root, err)
	}
	// Returned directly as *rclonefs.Session (not wrapped in a per-connector
	// type) — azureblob adds no scheme-specific Session behavior, and
	// rclonefs.Session.CanCopyFrom's same-backend-type check type-asserts
	// against *rclonefs.Session specifically; a wrapper struct here would
	// make that assertion fail for every azureblob<->azureblob copy attempt.
	return rclonefs.New(f), nil
}

func resolveKey(ep connector.Endpoint) (string, error) {
	if k := ep.Params["key"]; k != "" {
		return k, nil
	}
	if ep.Secret != "" {
		return resolveSecretRef(ep.Secret)
	}
	if k := os.Getenv(envKey); k != "" {
		return k, nil
	}
	return "", nil // env_auth/use_emulator/managed-identity paths need no explicit key.
}

// resolveSecretRef resolves one Endpoint.Secret reference by delegating to
// internal/secret, the single owner of the reference grammar (env: / file: /
// vault:). A per-call Resolver rather than a package-wide singleton is
// deliberate: it caches nothing, so each Open sees the environment exactly as
// it is now, which is the behaviour the pre-delegation version had and what the
// env-var-driven tests here depend on.
func resolveSecretRef(ref connector.SecretRef) (string, error) {
	return secret.NewResolver().ResolveRef(context.Background(), ref)
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if v != "" {
			return v
		}
	}
	return ""
}

// Session wraps rclonefs.Session — azureblob needs no scheme-specific
// behavior beyond construction, so every method is inherited unchanged.
type Session struct {
	*rclonefs.Session
}

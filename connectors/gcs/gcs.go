// Package gcs implements the gcs:// connector on top of rclone's
// backend/googlecloudstorage (imported directly, not via backend/all — see
// docs/adr/0003-transport-libs.md) and connectors/rclonefs, the shared
// adapter bridging any rclone fs.Fs to pkg/connector.Session. This is the
// second connector built on rclonefs (after connectors/azureblob) — the
// adapter itself needed no changes, confirming it's genuinely
// backend-agnostic. See docs/CONNECTOR_GUIDE.md for the general
// connector-writing pattern.
//
// # Endpoint URI
//
// gcs://bucket/prefix — Host/Path come from pkg/connector/endpoint.go's
// generic ParseURI branch (same shape as s3:///azureblob://); root passed
// to rclone is "bucket/prefix" (rclone's own bucket-based root convention).
// Recognized Params (each falls back to an env var, matching every other
// connector's MOVEXA_<SCHEME>_* convention):
//
//	service_account_file        - Path to a GCP service account JSON key file.
//	service_account_credentials  - TEST/DEV-ONLY escape hatch: inline JSON key,
//	                                see Credentials below.
//	project_number               - GCP project number (optional).
//	endpoint                     - Override API endpoint (fake-gcs-server).
//	anonymous                    - "true" to skip auth entirely (fake-gcs-server).
//
// # Credentials
//
// Same resolution connectors/s3/azureblob/webdav all use:
// Params["service_account_credentials"] (test/dev) -> ep.Secret via
// "env:VARNAME" (expected to hold a full service-account JSON key) ->
// $MOVEXA_GCS_SERVICE_ACCOUNT_CREDENTIALS. internal/secret doesn't exist
// yet (see docs/DEFERRED.md) so this, like every other connector, only
// supports the env: scheme today.
//
// # Capabilities are static, not session-derived
//
// Same reasoning as connectors/azureblob's package doc comment: GCS always
// supports server-side Copy and always reports an MD5 hash, so
// Capabilities() (called before Open(), no live session yet) returns those
// constants directly rather than requiring a throwaway connection.
package gcs

import (
	"context"
	"fmt"
	"os"
	"path"
	"strings"

	rclonegcs "github.com/rclone/rclone/backend/googlecloudstorage"
	"github.com/rclone/rclone/fs/config/configmap"

	"github.com/deziss/movexa/connectors/rclonefs"
	"github.com/deziss/movexa/internal/secret"
	"github.com/deziss/movexa/pkg/connector"
)

const secretRefEnvPrefix = secret.SchemeEnv

const envServiceAccountCredentials = "MOVEXA_GCS_SERVICE_ACCOUNT_CREDENTIALS"

// Connector is the gcs:// connector.
type Connector struct{}

func New() *Connector { return &Connector{} }

func (c *Connector) Scheme() connector.Scheme { return "gcs" }

func (c *Connector) Capabilities() connector.Caps {
	return connector.Caps{
		RandomRead:  true,
		RandomWrite: false, // see connectors/rclonefs's package doc comment.
		ServerCopy:  true,  // GCS always supports server-side object copy.
		Multipart:   false,
		NativeHash:  connector.HashMD5,
		Location:    connector.LocalityCloud,
	}
}

func init() { connector.Register(New()) }

func (c *Connector) Open(ctx context.Context, ep connector.Endpoint) (connector.Session, error) {
	if ep.Host == "" {
		return nil, fmt.Errorf("gcs: endpoint has no bucket: %s", ep)
	}
	root := ep.Host
	if p := strings.TrimPrefix(ep.Path, "/"); p != "" {
		root = path.Join(ep.Host, p)
	}

	explicit := configmap.Simple{}
	if v := ep.Params["project_number"]; v != "" {
		explicit["project_number"] = v
	}
	if v := ep.Params["service_account_file"]; v != "" {
		explicit["service_account_file"] = v
	}
	if v := ep.Params["endpoint"]; v != "" {
		explicit["endpoint"] = v
	}
	if v := ep.Params["anonymous"]; v != "" {
		explicit["anonymous"] = v
	}
	creds, err := resolveCredentials(ep)
	if err != nil {
		return nil, err
	}
	if creds != "" {
		explicit["service_account_credentials"] = creds
	}

	m, err := rclonefs.NewMapper("google cloud storage", explicit)
	if err != nil {
		return nil, err
	}

	f, err := rclonegcs.NewFs(ctx, "movexa-gcs", root, m)
	if err != nil {
		return nil, fmt.Errorf("gcs: open %s: %w", root, err)
	}
	// Returned directly as *rclonefs.Session, not wrapped — see
	// connectors/azureblob's identical comment on why: rclonefs.Session's
	// same-backend-type Copier check type-asserts against *rclonefs.Session
	// specifically.
	return rclonefs.New(f), nil
}

func resolveCredentials(ep connector.Endpoint) (string, error) {
	if v := ep.Params["service_account_credentials"]; v != "" {
		return v, nil
	}
	if ep.Secret != "" {
		return resolveSecretRef(ep.Secret)
	}
	if v := os.Getenv(envServiceAccountCredentials); v != "" {
		return v, nil
	}
	return "", nil // env_auth/anonymous/service_account_file paths need no inline credentials.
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

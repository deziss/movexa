// Package drive implements the drive:// connector on top of rclone's
// backend/drive (Google Drive, imported directly, not via backend/all —
// see docs/adr/0003-transport-libs.md) and connectors/rclonefs, the shared
// adapter/OAuth plumbing every rclone-backed connector in this phase builds
// on. See docs/CONNECTOR_GUIDE.md for the general connector-writing
// pattern, and connectors/rclonefs/oauth.go's package doc comment for why
// this is the one connector family that reaches into internal/store.
//
// # Endpoint URI
//
// drive:///path?config=<name> — unlike azureblob://container/... or
// s3://bucket/..., Google Drive has no bucket/container concept (a single
// flat "My Drive" per authorized account), so the URI's host component is
// always empty and Path is the whole in-Drive path. The required `config`
// query param names a connector_config row (see `movexa connectors config
// add` and `movexa auth drive <name>` — internal/cli/{connector_config,
// auth}.go) that must already carry a valid oauth_token; there is
// deliberately no env-var/Params fallback the way azureblob/gcs have, since
// OAuth's client_id+client_secret+live-refreshing-token trio has nowhere
// sane to live except that row (see connectors/rclonefs/oauth.go).
//
// # Capabilities are static, not session-derived
//
// Same reasoning as connectors/azureblob's package doc comment: Google
// Drive always supports server-side Copy (a real Drive API operation, not
// bytes moving through Movexa) and always reports an MD5 checksum, so
// Capabilities() (called before Open(), no live session yet) returns those
// constants directly.
package drive

import (
	"context"
	"fmt"

	rclonedrive "github.com/rclone/rclone/backend/drive"

	"github.com/deziss/movexa/connectors/rclonefs"
	"github.com/deziss/movexa/pkg/connector"
)

// Connector is the drive:// connector.
type Connector struct{}

func New() *Connector { return &Connector{} }

func (c *Connector) Scheme() connector.Scheme { return "drive" }

func (c *Connector) Capabilities() connector.Caps {
	return connector.Caps{
		RandomRead:  true,
		RandomWrite: false, // see connectors/rclonefs's package doc comment.
		ServerCopy:  true,  // Google Drive's Files.copy is a real server-side operation.
		Multipart:   false,
		NativeHash:  connector.HashMD5,
		Location:    connector.LocalityCloud,
	}
}

func init() { connector.Register(New()) }

func (c *Connector) Open(ctx context.Context, ep connector.Endpoint) (connector.Session, error) {
	configName := ep.Params["config"]
	if configName == "" {
		return nil, fmt.Errorf("drive: endpoint requires a \"config\" param naming a connector_config row (see this package's doc comment; create one via `movexa connectors config add` + `movexa auth drive <name>`)")
	}
	m, err := rclonefs.LoadOAuthConfig(ctx, "drive", configName)
	if err != nil {
		return nil, err
	}

	f, err := rclonedrive.NewFs(ctx, "movexa-drive", ep.Path, m)
	if err != nil {
		return nil, fmt.Errorf("drive: open %s: %w", ep.Path, err)
	}
	// Returned directly as *rclonefs.Session, not wrapped — see
	// connectors/azureblob's identical comment on why: rclonefs.Session's
	// same-backend-type Copier check type-asserts against *rclonefs.Session
	// specifically.
	return rclonefs.New(f), nil
}

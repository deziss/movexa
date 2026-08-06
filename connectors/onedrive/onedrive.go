// Package onedrive implements the onedrive:// connector on top of rclone's
// backend/onedrive (imported directly, not via backend/all — see
// docs/adr/0003-transport-libs.md) and connectors/rclonefs, the shared
// adapter/OAuth plumbing every rclone-backed connector in this phase builds
// on. See connectors/drive's package doc comment for the URI convention
// and OAuth wiring this connector shares byte-for-byte; see
// connectors/rclonefs/oauth.go's package doc comment for why this reaches
// into internal/store.
//
// # NativeHash is deliberately None, not a lie
//
// OneDrive's native content hash is SHA-1 (or, for OneDrive for Business/
// SharePoint document libraries, Microsoft's own QuickXorHash) — neither
// is MD5, and Movexa's connector.HashAlgo enum has no SHA-1 or QuickXorHash
// constant at all. Caps.NativeHash is only ever a cheap pre-filter (the
// real verification is always Movexa's own BLAKE3 Merkle check during
// transfer, per docs/ENGINE.md), so HashNone here costs nothing but a
// little planning-stage optimization; claiming HashMD5 when it isn't would
// be the dangerous over-reporting direction Caps's own doc comment warns
// against — see connectors/dropbox's identical reasoning.
package onedrive

import (
	"context"
	"fmt"

	rcloneonedrive "github.com/rclone/rclone/backend/onedrive"

	"github.com/deziss/movexa/connectors/rclonefs"
	"github.com/deziss/movexa/pkg/connector"
)

// Connector is the onedrive:// connector.
type Connector struct{}

func New() *Connector { return &Connector{} }

func (c *Connector) Scheme() connector.Scheme { return "onedrive" }

func (c *Connector) Capabilities() connector.Caps {
	return connector.Caps{
		RandomRead:  true,
		RandomWrite: false, // see connectors/rclonefs's package doc comment.
		ServerCopy:  true,  // OneDrive's copy API is a real server-side (async) operation.
		Multipart:   false,
		NativeHash:  connector.HashNone, // see this package's doc comment.
		Location:    connector.LocalityCloud,
	}
}

func init() { connector.Register(New()) }

func (c *Connector) Open(ctx context.Context, ep connector.Endpoint) (connector.Session, error) {
	configName := ep.Params["config"]
	if configName == "" {
		return nil, fmt.Errorf("onedrive: endpoint requires a \"config\" param naming a connector_config row (see connectors/drive's package doc comment for the shared convention; create one via `movexa connectors config add` + `movexa auth onedrive <name>`)")
	}
	m, err := rclonefs.LoadOAuthConfig(ctx, "onedrive", configName)
	if err != nil {
		return nil, err
	}

	f, err := rcloneonedrive.NewFs(ctx, "movexa-onedrive", ep.Path, m)
	if err != nil {
		return nil, fmt.Errorf("onedrive: open %s: %w", ep.Path, err)
	}
	// Returned directly as *rclonefs.Session, not wrapped — see
	// connectors/azureblob's identical comment on why.
	return rclonefs.New(f), nil
}

// Package dropbox implements the dropbox:// connector on top of rclone's
// backend/dropbox (imported directly, not via backend/all — see
// docs/adr/0003-transport-libs.md) and connectors/rclonefs, the shared
// adapter/OAuth plumbing every rclone-backed connector in this phase builds
// on. See connectors/drive's package doc comment for the URI convention
// and OAuth wiring this connector shares byte-for-byte (drive:// vs
// dropbox:// differ only in which rclone backend gets constructed); see
// connectors/rclonefs/oauth.go's package doc comment for why this reaches
// into internal/store.
//
// # NativeHash is deliberately None, not a lie
//
// Dropbox has its own custom content-hash algorithm (registered in rclone
// as hash.Type "dropbox" — a 4MiB-block-then-SHA256-of-block-hashes
// scheme, nothing like MD5/SHA1/SHA256/BLAKE3) that Movexa's
// connector.HashAlgo enum has no constant for. Caps.NativeHash is only ever
// a cheap pre-filter (see pkg/connector's doc comment — the real
// verification is always Movexa's own BLAKE3 Merkle check during transfer,
// per docs/ENGINE.md), so reporting HashNone here costs nothing but a
// little planning-stage optimization; claiming HashMD5 when Dropbox's
// actual native hash isn't MD5 would be the dangerous over-reporting
// direction Caps's own doc comment warns against.
package dropbox

import (
	"context"
	"fmt"

	rclonedropbox "github.com/rclone/rclone/backend/dropbox"

	"github.com/deziss/movexa/connectors/rclonefs"
	"github.com/deziss/movexa/pkg/connector"
)

// Connector is the dropbox:// connector.
type Connector struct{}

func New() *Connector { return &Connector{} }

func (c *Connector) Scheme() connector.Scheme { return "dropbox" }

func (c *Connector) Capabilities() connector.Caps {
	return connector.Caps{
		RandomRead:  true,
		RandomWrite: false, // see connectors/rclonefs's package doc comment.
		ServerCopy:  true,  // Dropbox's /files/copy is a real server-side operation.
		Multipart:   false,
		NativeHash:  connector.HashNone, // see this package's doc comment.
		Location:    connector.LocalityCloud,
	}
}

func init() { connector.Register(New()) }

func (c *Connector) Open(ctx context.Context, ep connector.Endpoint) (connector.Session, error) {
	configName := ep.Params["config"]
	if configName == "" {
		return nil, fmt.Errorf("dropbox: endpoint requires a \"config\" param naming a connector_config row (see connectors/drive's package doc comment for the shared convention; create one via `movexa connectors config add` + `movexa auth dropbox <name>`)")
	}
	m, err := rclonefs.LoadOAuthConfig(ctx, "dropbox", configName)
	if err != nil {
		return nil, err
	}

	f, err := rclonedropbox.NewFs(ctx, "movexa-dropbox", ep.Path, m)
	if err != nil {
		return nil, fmt.Errorf("dropbox: open %s: %w", ep.Path, err)
	}
	// Returned directly as *rclonefs.Session, not wrapped — see
	// connectors/azureblob's identical comment on why.
	return rclonefs.New(f), nil
}

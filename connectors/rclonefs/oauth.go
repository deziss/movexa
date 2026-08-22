// oauth.go is the shared plumbing every OAuth-based cloud connector
// (connectors/drive, connectors/dropbox, connectors/onedrive) needs on top
// of rclonefs.go's generic Session adapter. Those three differ from
// connectors/azureblob/connectors/gcs in one structural way: a single
// static secret (an account key, a service-account JSON file) isn't
// enough — OAuth needs several related values together (client_id,
// client_secret, a live-refreshing access/refresh token pair) and a
// durable place to write a refreshed token back to, or every restart re-
// authorizes from scratch. internal/store's connector_config table (see
// its own migration/query doc comments) is exactly that durable place —
// LoadOAuthConfig below is the one seam connecting it to rclone's
// configmap.Mapper.
//
// This is the one place under connectors/ that imports internal/store.
// That's a deliberate, narrow exception to the usual connector
// self-containment (every other connector resolves its own env vars/
// Endpoint.Params and touches nothing in internal/*): AGENTS.md's
// "pkg/connector and pkg/transport import nothing from internal/*" rule
// governs the FROZEN CONTRACT packages, not implementation packages under
// connectors/ — and OAuth's genuine need for durable, refreshable state
// has no honest alternative that avoids a database read/write somewhere.
package rclonefs

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/rclone/rclone/fs/config/configmap"

	"github.com/deziss/movexa/internal/store"
	"github.com/deziss/movexa/pkg/connector"
)

const envDBURL = "MOVEXA_DB_URL"

// LoadOAuthConfig fetches the named connector_config row and returns a
// ready-to-use configmap.Mapper for backendName: config's JSON keys plus a
// resolved client_secret (via secret_ref) and the current oauth_token (as
// rclone's "token" config key) as explicit values, defaults layered under
// them via rclonefs.NewMapper exactly like connectors/azureblob/gcs, and a
// Setter that persists any token refresh straight back to the same row —
// see oauthTokenPersister below.
//
// configName is expected to have been created via `movexa connectors
// config add --scheme <backendName> ...` and, before this is ever called
// against it for real, authorized via `movexa auth <backendName>
// <configName>` (internal/cli/auth.go) — a connector_config row with no
// oauth_token yet will construct a Mapper with no "token" key, which every
// target backend's own NewFs rejects as "not authorized" (the same error a
// bare `rclone <backend>:` remote with no token gives).
func LoadOAuthConfig(ctx context.Context, backendName, configName string) (configmap.Mapper, error) {
	dbURL := os.Getenv(envDBURL)
	if dbURL == "" {
		return nil, fmt.Errorf("rclonefs: %s must be set to resolve connector config %q for the %q backend", envDBURL, configName, backendName)
	}

	row, err := fetchConnectorConfig(ctx, dbURL, configName)
	if err != nil {
		return nil, fmt.Errorf("rclonefs: connector config %q: %w", configName, err)
	}

	explicit := configmap.Simple{}
	var configValues map[string]string
	if err := json.Unmarshal(row.Config, &configValues); err != nil {
		return nil, fmt.Errorf("rclonefs: connector config %q: invalid config JSON: %w", configName, err)
	}
	for k, v := range configValues {
		explicit[k] = v
	}

	if row.SecretRef != nil && *row.SecretRef != "" {
		secret, err := resolveEnvSecretRef(connector.SecretRef(*row.SecretRef))
		if err != nil {
			return nil, fmt.Errorf("rclonefs: connector config %q: %w", configName, err)
		}
		explicit["client_secret"] = secret
	}
	if len(row.OauthToken) > 0 {
		explicit["token"] = string(row.OauthToken)
	}

	return NewMapper(backendName, explicit, &oauthTokenPersister{dbURL: dbURL, configName: configName})
}

// oauthTokenPersister is the configmap.Setter half of the round-trip:
// rclone's OAuth TokenSource calls Set("token", refreshedJSON) whenever it
// refreshes an expired access token (see lib/oauthutil.PutToken), and this
// writes that straight back to connector_config.oauth_token so the next
// process start picks up the refreshed token instead of the stale one that
// triggered the refresh in the first place.
//
// A short-lived store connection is opened per Set call rather than one
// held for the session's lifetime: token refreshes happen roughly once per
// access-token lifetime (typically ~1 hour), so paying a connection-open
// cost there is negligible, and it means Session (rclonefs.go) never needs
// its own Close-time cleanup for this — the same *rclonefs.Session
// returned unwrapped for azureblob/gcs works unchanged for drive/dropbox/
// onedrive too.
//
// configmap.Setter.Set has no error return, so a persist failure here is
// logged, not propagated — matching rclone's own Setter contract, which
// has the identical limitation for its disk-config-file Setter.
type oauthTokenPersister struct {
	dbURL, configName string
}

func (p *oauthTokenPersister) Set(key, value string) {
	if key != "token" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	s, err := store.Open(ctx, p.dbURL)
	if err != nil {
		fmt.Printf("rclonefs: refreshed OAuth token for connector config %q could not be persisted (open store: %v) — it will re-refresh next run\n", p.configName, err)
		return
	}
	defer s.Close()
	// store.CrossTenant(): see fetchConnectorConfig's comment. Note that the
	// store refuses an ambiguous cross-tenant name rather than overwriting
	// both tenants' tokens, so the worst case here is a refresh that is not
	// persisted (and re-refreshes next run) — never one tenant's token
	// written over another's.
	if _, err := s.SetConnectorConfigOAuthToken(ctx, store.CrossTenant(), p.configName, []byte(value)); err != nil {
		fmt.Printf("rclonefs: refreshed OAuth token for connector config %q could not be persisted: %v — it will re-refresh next run\n", p.configName, err)
	}
}

// connectorConfigRow is the subset of db.ConnectorConfig this file needs —
// kept local rather than importing internal/store/db directly so this
// package's public surface doesn't leak that type.
type connectorConfigRow struct {
	Config     []byte
	SecretRef  *string
	OauthToken []byte
}

// fetchConnectorConfig reads the named connector_config row.
//
// # Why this lookup is store.CrossTenant(), and what that costs
//
// This is the one connector-config read in the repo that is NOT tenant-
// scoped, and it is a known, bounded gap rather than an oversight — recorded
// in docs/DEFERRED.md's multi-tenant row.
//
// The reason is structural: `name` here comes out of the job spec's URI (a
// `drive://<config-name>/path` host component), and by the time a connector
// is opening a Session it holds a pkg/connector.Endpoint and a database URL
// and nothing else. pkg/connector is a FROZEN, infra-free contract
// (AGENTS.md); threading a tenant id through it would put an internal
// authorization concept into the public plugin interface, which is the one
// thing that interface is not allowed to grow.
//
// What that leaves, and what it does not:
//
//   - It does NOT let a job read another tenant's config by accident in a
//     single-tenant deployment (one tenant, no ambiguity), nor once two
//     tenants use DIFFERENT config names.
//   - It DOES mean a job spec in tenant B naming a config that only tenant A
//     defines will resolve it. That is the residual hole.
//   - It can no longer do so SILENTLY once both tenants define the same name:
//     connector_config.name is unique per tenant now, so a cross-tenant
//     by-name lookup that matches two rows is refused with
//     store.ErrAmbiguousAcrossTenants instead of picking one. Fail-closed,
//     loudly, at exactly the point where the answer becomes ambiguous.
//
// Closing the residual hole properly means validating, at job create/update
// time, that every connector-config name a spec references belongs to the
// requesting tenant. That needs a per-connector spec->config-name mapping
// (only the rclone-family connectors use host-as-config-name) which does not
// exist yet and would be guesswork to invent here. See docs/DEFERRED.md.
func fetchConnectorConfig(ctx context.Context, dbURL, name string) (connectorConfigRow, error) {
	s, err := store.Open(ctx, dbURL)
	if err != nil {
		return connectorConfigRow{}, fmt.Errorf("open store: %w", err)
	}
	defer s.Close()
	row, err := s.GetConnectorConfigByName(ctx, store.CrossTenant(), name)
	if err != nil {
		return connectorConfigRow{}, fmt.Errorf("no such connector config (create one via `movexa connectors config add`): %w", err)
	}
	return connectorConfigRow{Config: row.Config, SecretRef: row.SecretRef, OauthToken: row.OauthToken}, nil
}

const secretRefEnvPrefix = "env:"

// resolveEnvSecretRef mirrors every other connector's own env:-only
// resolveSecretRef (connectors/azureblob, /gcs, /smb, /sftp, /ftp, /webdav
// each carry their own identical copy) — internal/secret doesn't exist yet
// (see docs/DEFERRED.md), so this, like all of them, only supports the
// env: scheme today. Centralized here (rather than a fourth-plus copy)
// since all three OAuth connectors share this one call site via
// LoadOAuthConfig, unlike the single-secret connectors which each only
// need it once.
func resolveEnvSecretRef(ref connector.SecretRef) (string, error) {
	s := string(ref)
	if !strings.HasPrefix(s, secretRefEnvPrefix) {
		return "", fmt.Errorf("unsupported secret reference %q (only %q is supported today)", s, secretRefEnvPrefix+"VARNAME")
	}
	varName := strings.TrimPrefix(s, secretRefEnvPrefix)
	if varName == "" {
		return "", fmt.Errorf("secret reference %q names no env var", s)
	}
	v, ok := os.LookupEnv(varName)
	if !ok || v == "" {
		return "", fmt.Errorf("env var %s (from secret reference) is not set", varName)
	}
	return v, nil
}

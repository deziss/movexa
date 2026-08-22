// connector_config.go implements `movexa connectors config <add|list|get|rm>`
// — CRUD over the connector_config Postgres table (internal/store.go's
// CreateConnectorConfig/GetConnectorConfigByName/ListConnectorConfigs/
// DeleteConnectorConfig), which existed since Phase 1 but was never wired
// into a CLI or API surface until now. This is deliberately nested under
// the existing `connectors` command's own "config" subcommand rather than
// `connectors add`/`connectors list` directly: the bare `movexa connectors`
// (no args) already lists registered connector SCHEMES from the in-process
// registry (newConnectorsCmd in connectors.go) — a completely different
// thing from a named, reusable, persisted connector_config row — and
// reusing "list"/"add" at the same level would make it genuinely ambiguous
// which one a given invocation means.
package cli

import (
	"encoding/json"
	"fmt"
	"strings"
	"text/tabwriter"

	"github.com/spf13/cobra"
)

func newConnectorConfigCmd(g *Globals) *cobra.Command {
	cmd := &cobra.Command{Use: "config", Short: "Manage named, reusable connector configurations (connector_config)"}

	var scheme, configFlag, secretFlag string
	add := &cobra.Command{
		Use:   "add <name>",
		Short: "Create a named connector configuration",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			return runConnectorConfigAdd(cmd, g, args[0], scheme, configFlag, secretFlag)
		},
	}
	add.Flags().StringVar(&scheme, "scheme", "", "connector scheme, e.g. azureblob, gcs, drive (required)")
	add.Flags().StringVar(&configFlag, "config", "", "comma-separated key=value pairs, e.g. account=foo,endpoint=http://...")
	add.Flags().StringVar(&secretFlag, "secret", "", `secret reference for the sensitive value, e.g. "env:MOVEXA_AZUREBLOB_KEY"`)
	_ = add.MarkFlagRequired("scheme")

	cmd.AddCommand(
		add,
		&cobra.Command{Use: "list", Args: cobra.NoArgs, RunE: func(cmd *cobra.Command, _ []string) error { return runConnectorConfigList(cmd, g) }},
		&cobra.Command{Use: "get <name>", Args: cobra.ExactArgs(1), RunE: func(cmd *cobra.Command, args []string) error { return runConnectorConfigGet(cmd, g, args[0]) }},
		&cobra.Command{Use: "rm <name>", Args: cobra.ExactArgs(1), RunE: func(cmd *cobra.Command, args []string) error { return runConnectorConfigRm(cmd, g, args[0]) }},
	)
	return cmd
}

func runConnectorConfigAdd(cmd *cobra.Command, g *Globals, name, scheme, configFlag, secretFlag string) error {
	ctx := ctxFor(cmd)
	configJSON, err := parseKVPairsToJSON(configFlag)
	if err != nil {
		return fmt.Errorf("--config: %w", err)
	}

	s, sc, err := openStore(ctx, g)
	if err != nil {
		return err
	}
	defer s.Close()

	created, err := s.CreateConnectorConfig(ctx, sc, name, scheme, configJSON, secretFlag)
	if err != nil {
		return fmt.Errorf("create connector config %q: %w", name, err)
	}
	fmt.Fprintf(cmd.OutOrStdout(), "created connector config %q (scheme=%s)\n", created.Name, created.Scheme)
	return nil
}

func runConnectorConfigList(cmd *cobra.Command, g *Globals) error {
	ctx := ctxFor(cmd)
	s, sc, err := openStore(ctx, g)
	if err != nil {
		return err
	}
	defer s.Close()

	configs, err := s.ListConnectorConfigs(ctx, sc)
	if err != nil {
		return fmt.Errorf("list connector configs: %w", err)
	}
	if g.Output == "json" {
		enc := json.NewEncoder(cmd.OutOrStdout())
		enc.SetIndent("", "  ")
		return enc.Encode(configs)
	}
	w := tabwriter.NewWriter(cmd.OutOrStdout(), 0, 4, 2, ' ', 0)
	defer w.Flush()
	fmt.Fprintln(w, "NAME\tSCHEME\tSECRET REF\tHAS OAUTH TOKEN")
	for _, c := range configs {
		secretRef := "-"
		if c.SecretRef != nil && *c.SecretRef != "" {
			secretRef = *c.SecretRef
		}
		fmt.Fprintf(w, "%s\t%s\t%s\t%s\n", c.Name, c.Scheme, secretRef, yn(len(c.OauthToken) > 0))
	}
	return nil
}

func runConnectorConfigGet(cmd *cobra.Command, g *Globals, name string) error {
	ctx := ctxFor(cmd)
	s, sc, err := openStore(ctx, g)
	if err != nil {
		return err
	}
	defer s.Close()

	c, err := s.GetConnectorConfigByName(ctx, sc, name)
	if err != nil {
		return fmt.Errorf("get connector config %q: %w", name, err)
	}
	// config is JSONB in Postgres but comes back as db.ConnectorConfig's
	// plain []byte field — encoding/json base64-encodes a bare []byte, so
	// it's recast as json.RawMessage here to print as actual readable JSON
	// instead. oauth_token is deliberately omitted entirely: it's live
	// OAuth credential state (access/refresh token), not something to echo
	// back to a terminal or JSON blob a user might paste elsewhere.
	out := struct {
		Name      string          `json:"name"`
		Scheme    string          `json:"scheme"`
		Config    json.RawMessage `json:"config"`
		SecretRef string          `json:"secret_ref,omitempty"`
	}{Name: c.Name, Scheme: c.Scheme, Config: json.RawMessage(c.Config)}
	if c.SecretRef != nil {
		out.SecretRef = *c.SecretRef
	}
	enc := json.NewEncoder(cmd.OutOrStdout())
	enc.SetIndent("", "  ")
	return enc.Encode(out)
}

func runConnectorConfigRm(cmd *cobra.Command, g *Globals, name string) error {
	ctx := ctxFor(cmd)
	s, sc, err := openStore(ctx, g)
	if err != nil {
		return err
	}
	defer s.Close()

	ok, err := s.DeleteConnectorConfig(ctx, sc, name)
	if err != nil {
		return fmt.Errorf("delete connector config %q: %w", name, err)
	}
	if !ok {
		return fmt.Errorf("no connector config named %q", name)
	}
	fmt.Fprintf(cmd.OutOrStdout(), "deleted connector config %q\n", name)
	return nil
}

// parseKVPairsToJSON turns "k=v,k2=v2" into {"k":"v","k2":"v2"} — the same
// flat string-map shape connector_config.config (JSONB) and
// connectors/rclonefs's configmap.Simple both expect. An empty input
// returns "{}", never nil, since CreateConnectorConfig's config column is
// NOT NULL DEFAULT '{}'::jsonb.
func parseKVPairsToJSON(s string) ([]byte, error) {
	m := map[string]string{}
	s = strings.TrimSpace(s)
	if s != "" {
		for _, pair := range strings.Split(s, ",") {
			k, v, ok := strings.Cut(pair, "=")
			if !ok {
				return nil, fmt.Errorf("%q is not in key=value form", pair)
			}
			m[strings.TrimSpace(k)] = strings.TrimSpace(v)
		}
	}
	return json.Marshal(m)
}

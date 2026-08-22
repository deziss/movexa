// tenants.go implements `movexa tenants <create|list>` — the only way to
// provision a tenant.
//
// # Why this is CLI-only and not on the REST API
//
// Creating a tenant is an installation-level operation, not a tenant-level
// one. A tenant-scoped API caller must never be able to create a tenant (that
// is how you mint yourself a second identity to move data into), and the one
// API credential that could be trusted with it — the static
// MOVEXA_API_TOKEN — belongs to an operator who already has database and
// shell access to the deployment, so routing it over HTTP would add a
// privileged endpoint without adding a capability.
//
// So it lives here, on the trusted local-operator surface, alongside
// `movexa config`. See internal/cli/root.go's resolveTenantScope for why this
// surface defaults where internal/api refuses.
package cli

import (
	"encoding/json"
	"fmt"
	"text/tabwriter"

	"github.com/spf13/cobra"
)

func newTenantsCmd(g *Globals) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "tenants",
		Short: "Manage tenants (installation-level; see --tenant to act inside one)",
	}
	cmd.AddCommand(
		&cobra.Command{
			Use:   "create <name>",
			Short: "Create a tenant",
			Args:  cobra.ExactArgs(1),
			RunE:  func(cmd *cobra.Command, args []string) error { return runTenantsCreate(cmd, g, args[0]) },
		},
		&cobra.Command{
			Use:   "list",
			Short: "List every tenant",
			Args:  cobra.NoArgs,
			RunE:  func(cmd *cobra.Command, _ []string) error { return runTenantsList(cmd, g) },
		},
	)
	return cmd
}

func runTenantsCreate(cmd *cobra.Command, g *Globals, name string) error {
	ctx := ctxFor(cmd)
	// openStore resolves --tenant, which for these two commands is irrelevant
	// (they operate on the registry, not inside a tenant) but must still
	// resolve — so `movexa --tenant nope tenants list` fails on the bad flag
	// rather than silently ignoring it.
	s, _, err := openStore(ctx, g)
	if err != nil {
		return err
	}
	defer s.Close()

	t, err := s.CreateTenant(ctx, name)
	if err != nil {
		return fmt.Errorf("create tenant %q: %w", name, err)
	}
	fmt.Fprintf(cmd.OutOrStdout(), "created tenant %q (%s)\n", t.Name, t.ID)
	return nil
}

func runTenantsList(cmd *cobra.Command, g *Globals) error {
	ctx := ctxFor(cmd)
	s, _, err := openStore(ctx, g)
	if err != nil {
		return err
	}
	defer s.Close()

	tenants, err := s.ListTenants(ctx)
	if err != nil {
		return fmt.Errorf("list tenants: %w", err)
	}
	if g.Output == "json" {
		enc := json.NewEncoder(cmd.OutOrStdout())
		enc.SetIndent("", "  ")
		return enc.Encode(tenants)
	}
	w := tabwriter.NewWriter(cmd.OutOrStdout(), 0, 4, 2, ' ', 0)
	defer w.Flush()
	fmt.Fprintln(w, "ID\tNAME\tCREATED")
	for _, t := range tenants {
		fmt.Fprintf(w, "%s\t%s\t%s\n", t.ID, t.Name, t.CreatedAt.Format("2006-01-02 15:04:05"))
	}
	return nil
}

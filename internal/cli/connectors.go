package cli

import (
	"encoding/json"
	"fmt"
	"text/tabwriter"

	"github.com/spf13/cobra"

	"github.com/deziss/movexa/pkg/connector"
)

func newConnectorsCmd(g *Globals) *cobra.Command {
	var jsonOut bool
	cmd := &cobra.Command{
		Use:   "connectors",
		Short: "List registered connectors and their capability matrix",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return runConnectors(cmd, g, jsonOut)
		},
	}
	cmd.Flags().BoolVar(&jsonOut, "json", false, "machine-readable output")
	cmd.AddCommand(&cobra.Command{
		Use:   "describe <scheme>",
		Args:  cobra.ExactArgs(1),
		Short: "Show one connector's full capability matrix",
		RunE: func(cmd *cobra.Command, args []string) error {
			return runConnectorDescribe(cmd, g, args[0])
		},
	})
	cmd.AddCommand(newConnectorConfigCmd(g))
	return cmd
}

func runConnectors(cmd *cobra.Command, g *Globals, jsonOut bool) error {
	conns := connector.All()
	if jsonOut || g.Output == "json" {
		type row struct {
			Scheme string         `json:"scheme"`
			Caps   connector.Caps `json:"capabilities"`
		}
		rows := make([]row, len(conns))
		for i, c := range conns {
			rows[i] = row{Scheme: c.Scheme(), Caps: c.Capabilities()}
		}
		enc := json.NewEncoder(cmd.OutOrStdout())
		enc.SetIndent("", "  ")
		return enc.Encode(rows)
	}

	w := tabwriter.NewWriter(cmd.OutOrStdout(), 0, 4, 2, ' ', 0)
	defer w.Flush()
	fmt.Fprintln(w, "SCHEME\tRANDOM READ\tRANDOM WRITE\tSERVER COPY\tMULTIPART\tNATIVE HASH\tPERMS\tLOCALITY")
	for _, c := range conns {
		caps := c.Capabilities()
		fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n",
			c.Scheme(), yn(caps.RandomRead), yn(caps.RandomWrite), yn(caps.ServerCopy),
			yn(caps.Multipart), nativeHashStr(caps.NativeHash), yn(caps.PreservePerms), localityStr(caps.Location))
	}
	return nil
}

func runConnectorDescribe(cmd *cobra.Command, g *Globals, scheme string) error {
	c, ok := connector.Lookup(scheme)
	if !ok {
		return fmt.Errorf("no connector registered for scheme %q (see `movexa connectors`)", scheme)
	}
	if g.Output == "json" {
		enc := json.NewEncoder(cmd.OutOrStdout())
		enc.SetIndent("", "  ")
		return enc.Encode(struct {
			Scheme string         `json:"scheme"`
			Caps   connector.Caps `json:"capabilities"`
		}{c.Scheme(), c.Capabilities()})
	}
	caps := c.Capabilities()
	out := cmd.OutOrStdout()
	fmt.Fprintf(out, "scheme:          %s\n", c.Scheme())
	fmt.Fprintf(out, "random read:     %s\n", yn(caps.RandomRead))
	fmt.Fprintf(out, "random write:    %s\n", yn(caps.RandomWrite))
	fmt.Fprintf(out, "server copy:     %s\n", yn(caps.ServerCopy))
	fmt.Fprintf(out, "multipart:       %s\n", yn(caps.Multipart))
	fmt.Fprintf(out, "native hash:     %s\n", nativeHashStr(caps.NativeHash))
	fmt.Fprintf(out, "preserve perms:  %s\n", yn(caps.PreservePerms))
	fmt.Fprintf(out, "snapshot:        %s\n", yn(caps.Snapshot))
	fmt.Fprintf(out, "locality:        %s\n", localityStr(caps.Location))
	if caps.MaxParallel > 0 {
		fmt.Fprintf(out, "max parallel:    %d\n", caps.MaxParallel)
	}
	return nil
}

func yn(b bool) string {
	if b {
		return "yes"
	}
	return "no"
}

func nativeHashStr(h connector.HashAlgo) string {
	if h == connector.HashNone {
		return "-"
	}
	return string(h)
}

func localityStr(l connector.Locality) string {
	switch l {
	case connector.LocalityLocal:
		return "local"
	case connector.LocalityLAN:
		return "lan"
	case connector.LocalityWAN:
		return "wan"
	case connector.LocalityCloud:
		return "cloud"
	default:
		return "unknown"
	}
}

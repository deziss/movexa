package cli

import (
	"encoding/json"
	"fmt"
	"text/tabwriter"

	"github.com/spf13/cobra"

	"github.com/deziss/movexa/pkg/transport"
)

func newTransportsCmd(g *Globals) *cobra.Command {
	var jsonOut bool
	cmd := &cobra.Command{
		Use:   "transports",
		Short: "List registered transports",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return runTransports(cmd, g, jsonOut)
		},
	}
	cmd.Flags().BoolVar(&jsonOut, "json", false, "machine-readable output")
	return cmd
}

func runTransports(cmd *cobra.Command, g *Globals, jsonOut bool) error {
	transports := transport.All()
	if jsonOut || g.Output == "json" {
		names := make([]string, len(transports))
		for i, t := range transports {
			names[i] = t.Name()
		}
		enc := json.NewEncoder(cmd.OutOrStdout())
		enc.SetIndent("", "  ")
		return enc.Encode(names)
	}

	w := tabwriter.NewWriter(cmd.OutOrStdout(), 0, 4, 2, ' ', 0)
	defer w.Flush()
	fmt.Fprintln(w, "NAME")
	for _, t := range transports {
		fmt.Fprintln(w, t.Name())
	}
	return nil
}

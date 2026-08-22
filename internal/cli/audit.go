package cli

import (
	"encoding/json"
	"fmt"
	"text/tabwriter"

	"github.com/spf13/cobra"
)

func newAuditCmd(g *Globals) *cobra.Command {
	var target string
	var limit int32
	var jsonOut bool

	cmd := &cobra.Command{
		Use:   "audit",
		Short: "Query audit log entries for mutating operations",
		RunE: func(cmd *cobra.Command, _ []string) error {
			ctx := ctxFor(cmd)
			st, sc, err := openStore(ctx, g)
			if err != nil {
				return err
			}
			defer st.Close()

			// Scoped: audit_log.tenant_id is a direct column, and an unscoped
			// read here would print every other tenant's actors and targets.
			logs, err := st.ListAuditLog(ctx, sc, target, limit)
			if err != nil {
				return fmt.Errorf("audit: query log: %w", err)
			}

			if jsonOut || g.Output == "json" {
				enc := json.NewEncoder(cmd.OutOrStdout())
				enc.SetIndent("", "  ")
				return enc.Encode(logs)
			}

			w := tabwriter.NewWriter(cmd.OutOrStdout(), 0, 4, 2, ' ', 0)
			defer w.Flush()
			fmt.Fprintln(w, "ID\tTIME\tACTOR\tACTION\tTARGET")
			for _, l := range logs {
				tgt := "-"
				if l.Target != nil {
					tgt = *l.Target
				}
				fmt.Fprintf(w, "%d\t%s\t%s\t%s\t%s\n",
					l.ID,
					l.At.Format("2006-01-02 15:04:05"),
					l.Actor,
					l.Action,
					tgt,
				)
			}
			return nil
		},
	}

	cmd.Flags().StringVar(&target, "target", "", "filter audit logs by target ID / name")
	cmd.Flags().Int32Var(&limit, "limit", 100, "maximum number of log entries to retrieve")
	cmd.Flags().BoolVar(&jsonOut, "json", false, "format output as JSON")

	return cmd
}

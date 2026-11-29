package cli

import (
	"encoding/json"
	"fmt"
	"os"
	"text/tabwriter"

	"github.com/spf13/cobra"

	"github.com/deziss/movexa/internal/engine"
	"github.com/deziss/movexa/internal/spec"
	"github.com/deziss/movexa/pkg/movexatypes"
)

func newPlanCmd(g *Globals) *cobra.Command {
	var out string
	var explain, checksum bool

	cmd := &cobra.Command{
		Use:   "plan <spec.yaml>",
		Short: "Discover + diff + select transport; print the plan. No data moves.",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			return runPlan(cmd, g, args[0], out, explain, checksum)
		},
	}
	cmd.Flags().StringVar(&out, "out", "", "write the plan to this file (json)")
	cmd.Flags().BoolVar(&explain, "explain", false, "print the transport selector's scoring detail")
	cmd.Flags().BoolVar(&checksum, "checksum", false, "force checksum-level diffing during planning (reserved — see docs/DEFERRED.md)")
	return cmd
}

func runPlan(cmd *cobra.Command, g *Globals, specPath, out string, explain, _ bool) error {
	ctx := ctxFor(cmd)

	jobSpec, err := spec.Load(specPath)
	if err != nil {
		return err
	}

	s, sc, err := openStore(ctx, g)
	if err != nil {
		return err
	}
	defer s.Close()

	job, err := s.CreateJob(ctx, sc, jobSpec.Name, jobSpec, jobSpec.Schedule, "cli")
	if err != nil {
		return fmt.Errorf("create job: %w", err)
	}
	run, err := s.CreateRun(ctx, sc, job.ID)
	if err != nil {
		return fmt.Errorf("create run: %w", err)
	}

	e := engine.NewScoped(s, sc)
	result, err := e.Plan(ctx, run.ID, jobSpec)
	if err != nil {
		return fmt.Errorf("plan: %w", err)
	}
	defer result.Src.Close()
	defer result.Dst.Close()

	if out != "" {
		data, err := json.MarshalIndent(result.Plan, "", "  ")
		if err != nil {
			return fmt.Errorf("marshal plan: %w", err)
		}
		if err := os.WriteFile(out, data, 0o644); err != nil {
			return fmt.Errorf("write %s: %w", out, err)
		}
	}

	if g.Output == "json" {
		enc := json.NewEncoder(cmd.OutOrStdout())
		enc.SetIndent("", "  ")
		return enc.Encode(result.Plan)
	}

	return printPlanTable(cmd, result.Plan, explain)
}

func printPlanTable(cmd *cobra.Command, plan movexatypes.Plan, explain bool) error {
	w := cmd.OutOrStdout()
	fmt.Fprintf(w, "run:       %s\n", plan.RunID)
	fmt.Fprintf(w, "transport: %s\n", plan.Transport)
	fmt.Fprintf(w, "reason:    %s\n", plan.Reason)
	if explain {
		fmt.Fprintf(w, "  (transport chosen by internal/selector's scored rule table; see docs/ENGINE.md)\n")
	}
	// Encryption gets its own line because it changes what the destination will
	// hold: an operator who plans an encrypted job and sees byte counts with no
	// mention of encryption would reasonably expect readable files at the far end.
	if plan.Encrypted {
		fmt.Fprintf(w, "content:   encrypted (%s); the destination is unreadable without the job's KEK\n", plan.Cipher)
	}
	fmt.Fprintln(w)

	tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
	for _, it := range plan.Items {
		if it.Op == movexatypes.OpSkip {
			continue // unchanged items are counted in the summary line, not listed — same convention as `terraform plan`.
		}
		fmt.Fprintf(tw, "%s\t%s\t%d bytes\t%s\n", opSymbol(it.Op), it.Key, it.Bytes, it.Reason)
	}
	tw.Flush()

	fmt.Fprintln(w)
	fmt.Fprintf(w, "%d to create, %d to update, %d to delete, %d unchanged — %d bytes total\n",
		plan.Counts.Create, plan.Counts.Update, plan.Counts.Delete, plan.Counts.Skip, plan.TotalBytes)
	// WireBytes differs from the byte total above only when encrypted, where it is
	// what the destination actually grows by. Quoting both keeps the operator's
	// own file sizes as the headline number instead of Movexa's framing overhead.
	if plan.Encrypted && plan.WireBytes != plan.TotalBytes {
		fmt.Fprintf(w, "%d bytes written to the destination (ciphertext, incl. framing overhead)\n", plan.WireBytes)
	}
	return nil
}

func opSymbol(op movexatypes.Op) string {
	switch op {
	case movexatypes.OpCreate:
		return "+"
	case movexatypes.OpUpdate:
		return "~"
	case movexatypes.OpDelete:
		return "-"
	default:
		return " "
	}
}

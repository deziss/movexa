package cli

import (
	"encoding/json"
	"fmt"
	"text/tabwriter"
	"time"

	"github.com/spf13/cobra"

	"github.com/deziss/movexa/internal/store"
	"github.com/deziss/movexa/internal/store/db"
)

func newStatusCmd(g *Globals) *cobra.Command {
	var last, watch bool

	cmd := &cobra.Command{
		Use:   "status [run-id]",
		Short: "Show run status: state, bytes, items, ETA",
		Args:  cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			var runIDArg string
			if len(args) > 0 {
				runIDArg = args[0]
			}
			return runStatus(cmd, g, runIDArg, last, watch)
		},
	}
	cmd.Flags().BoolVar(&last, "last", false, "show the most recent run")
	cmd.Flags().BoolVar(&watch, "watch", false, "keep printing snapshots until the run reaches a terminal state (reserved — SSE-backed live updates land with internal/api)")
	return cmd
}

func runStatus(cmd *cobra.Command, g *Globals, runIDArg string, last, watch bool) error {
	if runIDArg == "" && !last {
		return fmt.Errorf("specify a run-id or pass --last")
	}
	ctx := ctxFor(cmd)
	s, sc, err := openStore(ctx, g)
	if err != nil {
		return err
	}
	defer s.Close()

	for {
		run, err := resolveRun(ctx, s, sc, runIDArg, last)
		if err != nil {
			return err
		}

		if g.Output == "json" {
			enc := json.NewEncoder(cmd.OutOrStdout())
			enc.SetIndent("", "  ")
			if err := enc.Encode(run); err != nil {
				return err
			}
		} else {
			printStatus(cmd, run)
		}

		if !watch || isTerminalRunStatus(run.Status) {
			return nil
		}
		time.Sleep(time.Second)
	}
}

func isTerminalRunStatus(status string) bool {
	switch status {
	case "done", "failed", "cancelled", "rolledback":
		return true
	default:
		return false
	}
}

func printStatus(cmd *cobra.Command, run db.Run) {
	w := tabwriter.NewWriter(cmd.OutOrStdout(), 0, 4, 2, ' ', 0)
	defer w.Flush()
	fmt.Fprintf(w, "run\t%s\n", run.ID)
	fmt.Fprintf(w, "status\t%s\n", run.Status)
	fmt.Fprintf(w, "transport\t%s\n", store.StrOrEmpty(run.Transport))
	fmt.Fprintf(w, "bytes\t%d / %d\n", run.BytesDone, run.TotalBytes)
	fmt.Fprintf(w, "items\t%d / %d\n", run.ItemsDone, run.ItemsTotal)
	// The byte counts above are ciphertext for an encrypted run, so saying so is
	// what stops an operator reading a stalled-looking size as a bug.
	if len(run.KeyEnvelope) > 0 {
		fmt.Fprintf(w, "content\tencrypted (bytes shown are ciphertext; needs the job's KEK to read)\n")
	}
	if run.Error != nil {
		fmt.Fprintf(w, "error\t%s\n", *run.Error)
	}
	if started := store.FromTimestamptz(run.StartedAt); !started.IsZero() {
		fmt.Fprintf(w, "started\t%s\n", started.Format(time.RFC3339))
	}
	if finished := store.FromTimestamptz(run.FinishedAt); !finished.IsZero() {
		fmt.Fprintf(w, "finished\t%s\n", finished.Format(time.RFC3339))
	}
}

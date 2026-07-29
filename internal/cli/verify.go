package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"text/tabwriter"

	"github.com/google/uuid"
	"github.com/spf13/cobra"

	"github.com/deziss/movexa/internal/engine"
	"github.com/deziss/movexa/internal/store"
	"github.com/deziss/movexa/internal/store/db"
	"github.com/deziss/movexa/pkg/connector"
	"github.com/deziss/movexa/pkg/movexatypes"
)

func newVerifyCmd(g *Globals) *cobra.Command {
	var last, repair, jsonOut bool
	var level, algo string

	cmd := &cobra.Command{
		Use:   "verify [run-id]",
		Short: "Re-check content + metadata for a completed or in-progress run",
		Args:  cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			var runIDArg string
			if len(args) > 0 {
				runIDArg = args[0]
			}
			return runVerify(cmd, g, runIDArg, last, level, algo, repair, jsonOut)
		},
	}
	cmd.Flags().BoolVar(&last, "last", false, "verify the most recent run")
	cmd.Flags().StringVar(&level, "level", "L1", "L0 (size) | L1 (content) | L2 (+perms/mtime) | L3 (+xattr/ACL)")
	cmd.Flags().StringVar(&algo, "algo", "blake3", "blake3|sha256")
	cmd.Flags().BoolVar(&repair, "repair", false, "re-transfer only the chunks that fail verification (reserved — needs Resume, not yet implemented)")
	cmd.Flags().BoolVar(&jsonOut, "json", false, "machine-readable output")
	return cmd
}

func runVerify(cmd *cobra.Command, g *Globals, runIDArg string, last bool, levelFlag, algoFlag string, repair, jsonOut bool) error {
	if repair {
		return fmt.Errorf("--repair requires the Resume stage, not yet implemented")
	}
	if runIDArg == "" && !last {
		return fmt.Errorf("specify a run-id or pass --last")
	}

	ctx := ctxFor(cmd)
	s, err := openStore(ctx, g)
	if err != nil {
		return err
	}
	defer s.Close()

	run, err := resolveRun(ctx, s, runIDArg, last)
	if err != nil {
		return err
	}

	job, err := s.GetJob(ctx, run.JobID)
	if err != nil {
		return fmt.Errorf("get job: %w", err)
	}
	jobSpec, err := store.DecodeJobSpec(job)
	if err != nil {
		return err
	}

	e := engine.New(s)
	ep, err := e.OpenEndpoints(ctx, jobSpec)
	if err != nil {
		return err
	}
	defer ep.Close()

	level := movexatypes.VerifyLevel(levelFlag)
	algo := connector.HashAlgo(algoFlag)
	results, err := e.VerifyRun(ctx, run.ID, ep.Src, ep.Dst, level, algo)
	if err != nil {
		return fmt.Errorf("verify: %w", err)
	}

	if jsonOut || g.Output == "json" {
		enc := json.NewEncoder(cmd.OutOrStdout())
		enc.SetIndent("", "  ")
		return enc.Encode(results)
	}
	return printVerifyResults(cmd, results)
}

func printVerifyResults(cmd *cobra.Command, results []movexatypes.VerifyResult) error {
	out := cmd.OutOrStdout()
	w := tabwriter.NewWriter(out, 0, 4, 2, ' ', 0)
	var ok, failed int
	level := "?"
	for _, r := range results {
		level = string(r.Level)
		status := "OK"
		detail := ""
		if r.OK {
			ok++
		} else {
			failed++
			status = "FAILED"
			detail = r.Detail
		}
		fmt.Fprintf(w, "%s\t%s\t%s\n", status, r.ItemID, detail)
	}
	w.Flush()
	fmt.Fprintf(out, "\n%d ok, %d failed (level %s)\n", ok, failed, level)
	if failed > 0 {
		return fmt.Errorf("verify: %d item(s) failed", failed)
	}
	return nil
}

// resolveRun looks up a run by explicit ID or, when last is true, the most
// recently started run — shared by verify.go and (once built) resume.go/
// status.go, all of which accept the same run-id-or-last pattern.
func resolveRun(ctx context.Context, s *store.Store, runIDArg string, last bool) (db.Run, error) {
	if last {
		return s.GetLastRun(ctx)
	}
	id, err := uuid.Parse(runIDArg)
	if err != nil {
		return db.Run{}, fmt.Errorf("invalid run id %q: %w", runIDArg, err)
	}
	return s.GetRun(ctx, id)
}

package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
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
	cmd.Flags().BoolVar(&repair, "repair", false, "re-transfer whichever items fail verification (Phase 1: whole item, not a surgical single-chunk patch — see docs/DEFERRED.md)")
	cmd.Flags().BoolVar(&jsonOut, "json", false, "machine-readable output")
	return cmd
}

func runVerify(cmd *cobra.Command, g *Globals, runIDArg string, last bool, levelFlag, algoFlag string, repair, jsonOut bool) error {
	if runIDArg == "" && !last {
		return fmt.Errorf("specify a run-id or pass --last")
	}

	ctx := ctxFor(cmd)
	s, sc, err := openStore(ctx, g)
	if err != nil {
		return err
	}
	defer s.Close()

	run, err := resolveRun(ctx, s, sc, runIDArg, last)
	if err != nil {
		return err
	}

	job, err := s.GetJob(ctx, sc, run.JobID)
	if err != nil {
		return fmt.Errorf("get job: %w", err)
	}
	jobSpec, err := store.DecodeJobSpec(job)
	if err != nil {
		return err
	}

	e := engine.NewScoped(s, sc)
	ep, err := e.OpenEndpoints(ctx, jobSpec)
	if err != nil {
		return err
	}
	defer ep.Close()

	level := movexatypes.VerifyLevel(levelFlag)
	algo := connector.HashAlgo(algoFlag)

	var results []movexatypes.VerifyResult
	if repair {
		workerID := fmt.Sprintf("cli-repair-%d", os.Getpid())
		results, err = e.Repair(ctx, run.ID, workerID, ep.Src, ep.Dst, level, algo, engine.TransferOptions{Parallelism: jobSpec.Options.Concurrency})
		if errors.Is(err, engine.ErrNotClaimable) {
			// Same reasoning as internal/cli/resume.go: repair claims the
			// run just like resume does, and a claim failure means nothing
			// was touched — safe to just report and let the caller retry,
			// not a reason to treat the run as newly broken.
			return err
		}
	} else {
		results, err = e.VerifyRun(ctx, run.ID, ep.Src, ep.Dst, level, algo)
	}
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
func resolveRun(ctx context.Context, s *store.Store, sc store.Scope, runIDArg string, last bool) (db.Run, error) {
	if last {
		// Scoped: an unscoped "most recent run overall" would hand
		// `movexa resume --last` whichever tenant's run happened to be newest
		// and start moving its bytes.
		return s.GetLastRun(ctx, sc)
	}
	id, err := uuid.Parse(runIDArg)
	if err != nil {
		return db.Run{}, fmt.Errorf("invalid run id %q: %w", runIDArg, err)
	}
	// A run in another tenant comes back as pgx.ErrNoRows here, identical to
	// a run id that does not exist at all.
	return s.GetRun(ctx, sc, id)
}

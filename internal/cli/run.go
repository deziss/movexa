package cli

import (
	"fmt"
	"os"

	"github.com/spf13/cobra"

	"github.com/deziss/movexa/internal/engine"
	"github.com/deziss/movexa/internal/spec"
	"github.com/deziss/movexa/pkg/connector"
	"github.com/deziss/movexa/pkg/movexatypes"
	"github.com/deziss/movexa/pkg/transport"
)

func newRunCmd(g *Globals) *cobra.Command {
	var detach, watch, atomic bool
	var parallelism int
	var bwlimit, transportName string

	cmd := &cobra.Command{
		Use:   "run <spec.yaml>",
		Short: "Execute a plan (discover, transfer, verify)",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			return runRun(cmd, g, args[0], runFlags{detach, parallelism, bwlimit, transportName, watch, atomic})
		},
	}
	cmd.Flags().BoolVar(&detach, "detach", false, "enqueue and return immediately (reserved — needs internal/worker, not yet implemented)")
	cmd.Flags().IntVar(&parallelism, "parallelism", 0, "override options.concurrency from the spec")
	cmd.Flags().StringVar(&bwlimit, "bwlimit", "", "e.g. 100MiB/s; overrides options.bw_limit (reserved — no rate limiter yet, not yet implemented)")
	cmd.Flags().StringVar(&transportName, "transport", "auto", "auto|stream|rsync|croc|multipart|servercopy")
	cmd.Flags().BoolVar(&watch, "watch", false, "print live progress until the run finishes")
	cmd.Flags().BoolVar(&atomic, "atomic", false, "roll back fully on fatal failure (reserved — needs internal/engine rollback, not yet implemented)")
	return cmd
}

type runFlags struct {
	detach             bool
	parallelism        int
	bwlimit, transport string
	watch, atomic      bool
}

func runRun(cmd *cobra.Command, g *Globals, specPath string, f runFlags) error {
	ctx := ctxFor(cmd)
	out := cmd.OutOrStdout()

	// Fail loudly rather than silently accepting a flag whose safety/
	// resource-limit implication we can't actually honor yet — see
	// docs/DEFERRED.md.
	if f.bwlimit != "" {
		return fmt.Errorf("--bwlimit requires a rate limiter, not yet implemented")
	}
	if f.atomic {
		return fmt.Errorf("--atomic requires internal/engine rollback, not yet implemented")
	}

	jobSpec, err := spec.Load(specPath)
	if err != nil {
		return err
	}
	if f.transport != "" && f.transport != "auto" {
		jobSpec.Transport = f.transport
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

	fmt.Fprintf(out, "run %s: %d to create, %d to update, %d to delete, %d unchanged — %d bytes total (transport: %s)\n",
		run.ID, result.Plan.Counts.Create, result.Plan.Counts.Update, result.Plan.Counts.Delete, result.Plan.Counts.Skip,
		result.Plan.TotalBytes, result.Plan.Transport)

	if f.detach {
		// Leave the run in 'planned' status (never claim/transfer here) for
		// a separately-running `movexa worker` (or an API server's embedded
		// one) to pick up via the normal SKIP LOCKED claim loop. The
		// deferred Src/Dst.Close() above still fires on return — this
		// process isn't the one that will move any bytes.
		fmt.Fprintf(out, "enqueued run %s (job %q) — a `movexa worker` process will pick it up\n", run.ID, jobSpec.Name)
		return nil
	}

	// Claim the run under a synthetic worker id even though this is a
	// synchronous, unqueued execution — this is what stamps started_at/
	// worker_id/lease_expires, which GetLastRun's ordering and (once built)
	// Resume's fencing both depend on. Without this, a run driven straight
	// through the CLI would never look "started" to anything querying the
	// runs table.
	if _, err := s.ClaimRunByID(ctx, sc, run.ID, fmt.Sprintf("cli-%d", os.Getpid())); err != nil {
		return fmt.Errorf("claim run: %w", err)
	}

	opts := engine.TransferOptions{Parallelism: f.parallelism}
	if f.parallelism == 0 {
		opts.Parallelism = jobSpec.Options.Concurrency
	}
	if f.watch {
		opts.OnProgress = func(p transport.Progress) {
			fmt.Fprintf(out, "  %s: %d/%d bytes\n", p.Key, p.BytesDone, p.BytesTotal)
		}
	}

	transferErr := e.Transfer(ctx, run.ID, result.Src, result.Dst, opts)
	if transferErr != nil {
		fmt.Fprintf(out, "transfer completed with errors: %v\n", transferErr)
	} else {
		fmt.Fprintln(out, "transfer complete")
	}

	if jobSpec.Verify.Mode != movexatypes.VerifyNone {
		level := verifyLevelFor(jobSpec.Verify.Mode)
		algo := connector.HashAlgo(jobSpec.Verify.Hash)
		if algo == "" {
			algo = connector.HashBLAKE3
		}
		results, verr := e.VerifyRun(ctx, run.ID, result.Src, result.Dst, level, algo)
		if verr != nil {
			return fmt.Errorf("verify: %w", verr)
		}
		var ok, failed int
		for _, r := range results {
			if r.OK {
				ok++
			} else {
				failed++
				fmt.Fprintf(out, "  verify FAILED: item %s: %s\n", r.ItemID, r.Detail)
			}
		}
		fmt.Fprintf(out, "verify (%s): %d ok, %d failed\n", level, ok, failed)
		if failed > 0 {
			return fmt.Errorf("verify: %d item(s) failed post-transfer verification", failed)
		}
	}

	finalStatus := movexatypes.RunDone
	if transferErr != nil {
		finalStatus = movexatypes.RunFailed
	}
	errMsg := ""
	if transferErr != nil {
		errMsg = transferErr.Error()
	}
	if err := s.SetRunStatus(ctx, sc, run.ID, finalStatus, errMsg); err != nil {
		return fmt.Errorf("set final run status: %w", err)
	}

	return transferErr
}

// verifyLevelFor maps a job spec's VerifyMode to the corresponding
// movexatypes.VerifyLevel — the two enums exist separately because
// VerifyMode is what a user writes in a spec ("checksum", "deep", ...) and
// VerifyLevel is what VerifyItem actually checks (L0..L3); "none"/"size"
// short-circuit before Transfer even calls VerifyRun (see runRun above,
// which only calls VerifyRun when Mode != VerifyNone — VerifySize maps to
// L0 for the rare case a spec wants only a cheap size check after transfer).
func verifyLevelFor(mode movexatypes.VerifyMode) movexatypes.VerifyLevel {
	switch mode {
	case movexatypes.VerifySize:
		return movexatypes.LevelL0
	case movexatypes.VerifyQuick:
		return movexatypes.LevelL0
	case movexatypes.VerifyDeep:
		return movexatypes.LevelL3
	default: // VerifyChecksum and any unrecognized value.
		return movexatypes.LevelL1
	}
}

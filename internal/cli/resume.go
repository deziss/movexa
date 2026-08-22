package cli

import (
	"errors"
	"fmt"
	"os"

	"github.com/spf13/cobra"

	"github.com/deziss/movexa/internal/engine"
	"github.com/deziss/movexa/internal/store"
	"github.com/deziss/movexa/pkg/connector"
	"github.com/deziss/movexa/pkg/movexatypes"
	"github.com/deziss/movexa/pkg/transport"
)

func newResumeCmd(g *Globals) *cobra.Command {
	var last, watch bool

	cmd := &cobra.Command{
		Use:   "resume [run-id]",
		Short: "Reconcile against the real destination and continue a killed or interrupted run",
		Args:  cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			var runIDArg string
			if len(args) > 0 {
				runIDArg = args[0]
			}
			return runResume(cmd, g, runIDArg, last, watch)
		},
	}
	cmd.Flags().BoolVar(&last, "last", false, "resume the most recent non-finished run")
	cmd.Flags().BoolVar(&watch, "watch", false, "print live progress until the run finishes")
	return cmd
}

func runResume(cmd *cobra.Command, g *Globals, runIDArg string, last, watch bool) error {
	if runIDArg == "" && !last {
		return fmt.Errorf("specify a run-id or pass --last")
	}

	ctx := ctxFor(cmd)
	out := cmd.OutOrStdout()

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

	fmt.Fprintf(out, "resuming run %s (job %q)...\n", run.ID, job.Name)

	opts := engine.TransferOptions{Parallelism: jobSpec.Options.Concurrency}
	if watch {
		opts.OnProgress = func(p transport.Progress) {
			fmt.Fprintf(out, "  %s: %d/%d bytes\n", p.Key, p.BytesDone, p.BytesTotal)
		}
	}

	// Fresh per-invocation identity — the same convention `run` uses (see
	// internal/cli/run.go). ClaimRunByID's fencing means only one such
	// identity can hold the run's lease at a time regardless of how many
	// times an operator retries `movexa resume`.
	workerID := fmt.Sprintf("cli-resume-%d", os.Getpid())
	resumeErr := e.Resume(ctx, run.ID, workerID, ep.Src, ep.Dst, opts)
	if errors.Is(resumeErr, engine.ErrNotClaimable) {
		// Never touched the run's state — it must not be marked failed on
		// this basis, or an orphaned run whose lease simply hasn't expired
		// yet would be stranded permanently (a 'failed' run is no longer
		// claimable by anyone — see engine.ErrNotClaimable's doc comment).
		// The right move is just to try again shortly.
		return resumeErr
	}
	if resumeErr != nil {
		fmt.Fprintf(out, "resume completed with errors: %v\n", resumeErr)
	} else {
		fmt.Fprintln(out, "resume complete")
	}

	// Same post-transfer verify step `run` performs — a resumed run is
	// finishing the same job, so it gets the same verification the spec
	// asked for. The resume path additionally forces checksum-level
	// verification internally (see docs/adr/0002); this is the ordinary
	// spec-driven verify on top of that.
	var verifyErr error
	if resumeErr == nil && jobSpec.Verify.Mode != movexatypes.VerifyNone {
		level := verifyLevelFor(jobSpec.Verify.Mode)
		algo := connector.HashAlgo(jobSpec.Verify.Hash)
		if algo == "" {
			algo = connector.HashBLAKE3
		}
		results, verr := e.VerifyRun(ctx, run.ID, ep.Src, ep.Dst, level, algo)
		if verr != nil {
			verifyErr = fmt.Errorf("verify: %w", verr)
		} else {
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
				verifyErr = fmt.Errorf("verify: %d item(s) failed post-resume verification", failed)
			}
		}
	}

	finalStatus := movexatypes.RunDone
	errMsg := ""
	switch {
	case resumeErr != nil:
		finalStatus = movexatypes.RunFailed
		errMsg = resumeErr.Error()
	case verifyErr != nil:
		finalStatus = movexatypes.RunFailed
		errMsg = verifyErr.Error()
	}
	if err := s.SetRunStatus(ctx, sc, run.ID, finalStatus, errMsg); err != nil {
		return fmt.Errorf("set final run status: %w", err)
	}

	if resumeErr != nil {
		return resumeErr
	}
	return verifyErr
}

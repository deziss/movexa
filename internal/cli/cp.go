package cli

import (
	"fmt"
	"os"

	"github.com/spf13/cobra"

	"github.com/deziss/movexa/internal/engine"
	"github.com/deziss/movexa/pkg/movexatypes"
)

func newCpCmd(g *Globals) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "cp <src-uri> <dst-uri>",
		Short: "Ad-hoc copy — wraps an ephemeral one-shot job (no saved job definition)",
		Args:  cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			return runCp(cmd, g, args[0], args[1])
		},
	}
	return cmd
}

func runCp(cmd *cobra.Command, g *Globals, srcURI, dstURI string) error {
	ctx := ctxFor(cmd)
	out := cmd.OutOrStdout()

	jobSpec := movexatypes.JobSpec{
		Version: "1", Name: fmt.Sprintf("cp-%d", os.Getpid()), Mode: movexatypes.ModeOneshot,
		Source: movexatypes.EndpointSpec{URI: srcURI},
		Dest:   movexatypes.EndpointSpec{URI: dstURI},
		Verify: movexatypes.VerifySpec{Mode: movexatypes.VerifyChecksum, Hash: "blake3"},
	}

	s, sc, err := openStore(ctx, g)
	if err != nil {
		return err
	}
	defer s.Close()

	job, err := s.CreateJob(ctx, sc, jobSpec.Name, jobSpec, "", "cli-cp")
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

	fmt.Fprintf(out, "%s -> %s: %d bytes (transport: %s)\n", srcURI, dstURI, result.Plan.TotalBytes, result.Plan.Transport)

	if _, err := s.ClaimRunByID(ctx, sc, run.ID, fmt.Sprintf("cli-%d", os.Getpid())); err != nil {
		return fmt.Errorf("claim run: %w", err)
	}

	transferErr := e.Transfer(ctx, run.ID, result.Src, result.Dst, engine.TransferOptions{})

	finalStatus := movexatypes.RunDone
	errMsg := ""
	if transferErr != nil {
		finalStatus = movexatypes.RunFailed
		errMsg = transferErr.Error()
	}
	if err := s.SetRunStatus(ctx, sc, run.ID, finalStatus, errMsg); err != nil {
		return fmt.Errorf("set final run status: %w", err)
	}
	if transferErr != nil {
		return transferErr
	}
	fmt.Fprintln(out, "done")
	return nil
}

package cli

import (
	"errors"
	"fmt"
	"os"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/spf13/cobra"

	"github.com/deziss/movexa/pkg/movexatypes"
)

func newCancelCmd(g *Globals) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "cancel <run-id>",
		Short: "Mark a run cancelled so resume/repair stop picking it up",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			return runCancel(cmd, g, args[0])
		},
	}
	return cmd
}

func runCancel(cmd *cobra.Command, g *Globals, runIDArg string) error {
	ctx := ctxFor(cmd)
	id, err := uuid.Parse(runIDArg)
	if err != nil {
		return fmt.Errorf("invalid run id %q: %w", runIDArg, err)
	}

	s, sc, err := openStore(ctx, g)
	if err != nil {
		return err
	}
	defer s.Close()

	// Claim first — same fencing rule Resume/Repair follow (see
	// engine.ErrNotClaimable's doc comment): a run under a genuinely live
	// lease is actively being worked by another process right now, and this
	// synchronous CLI has no way to interrupt it mid-flight. Cancelling it
	// out from under that process would leave its in-memory state
	// inconsistent with what Postgres says happened.
	workerID := fmt.Sprintf("cli-cancel-%d", os.Getpid())
	if _, err := s.ClaimRunByID(ctx, sc, id, workerID); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("run %s is not cancelable right now (another worker holds a live lease on it, or it's already in a terminal state)", id)
		}
		return fmt.Errorf("claim run: %w", err)
	}

	if err := s.SetRunStatus(ctx, sc, id, movexatypes.RunCancelled, ""); err != nil {
		return fmt.Errorf("set run cancelled: %w", err)
	}
	fmt.Fprintf(cmd.OutOrStdout(), "run %s cancelled\n", id)
	return nil
}

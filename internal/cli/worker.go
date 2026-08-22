package cli

import (
	"fmt"

	"github.com/spf13/cobra"

	"github.com/deziss/movexa/internal/bus"
	"github.com/deziss/movexa/internal/engine"
	"github.com/deziss/movexa/internal/queue"
	"github.com/deziss/movexa/internal/worker"
)

func newWorkerCmd(g *Globals) *cobra.Command {
	var concurrency int

	cmd := &cobra.Command{
		Use:   "worker",
		Short: "Run a standalone pull-only worker against the shared queue",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return runWorker(cmd, g, concurrency)
		},
	}
	cmd.Flags().IntVar(&concurrency, "concurrency", 4, "max concurrent item transfers")
	return cmd
}

func runWorker(cmd *cobra.Command, g *Globals, concurrency int) error {
	ctx := cmd.Context()
	out := cmd.OutOrStdout()

	// Discarded on purpose: a worker drains the shared, tenant-blind queue.
	// See internal/worker.New and store.Store.ClaimRun.
	s, _, err := openStore(ctx, g)
	if err != nil {
		return err
	}
	defer s.Close()

	b, err := bus.Open(g.NATSURL)
	if err != nil {
		return fmt.Errorf("open bus: %w", err)
	}
	defer b.Close()

	w := worker.New(engine.New(s), queue.NewFromEnv(s), b, worker.Config{Concurrency: concurrency})
	fmt.Fprintf(out, "worker started (concurrency: %d) — waiting for claimable runs, ctrl-C to stop\n", concurrency)
	return w.Run(ctx)
}

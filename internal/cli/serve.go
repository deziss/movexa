package cli

import (
	"fmt"

	"github.com/spf13/cobra"

	"github.com/deziss/movexa/internal/api"
	"github.com/deziss/movexa/internal/bus"
	"github.com/deziss/movexa/internal/engine"
	"github.com/deziss/movexa/internal/queue"
	"github.com/deziss/movexa/internal/worker"
)

func newServeCmd(g *Globals) *cobra.Command {
	var addr string
	var workers int

	cmd := &cobra.Command{
		Use:   "serve",
		Short: "Run the REST API server with an embedded worker",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return runServe(cmd, g, addr, workers)
		},
	}
	cmd.Flags().StringVar(&addr, "addr", ":8080", "listen address")
	cmd.Flags().IntVar(&workers, "workers", 4, "embedded worker concurrency; 0 disables the embedded worker (API-only mode)")
	return cmd
}

func runServe(cmd *cobra.Command, g *Globals, addr string, workers int) error {
	ctx := cmd.Context()
	out := cmd.OutOrStdout()

	// The scope openStore resolved is discarded on purpose: an API server has
	// no single tenant. Every request derives its own from the caller's
	// Principal (see internal/api's scopeFor), and the embedded worker is
	// deliberately cross-tenant (see internal/worker.New).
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

	srv := api.New(s)

	if workers > 0 {
		// srv.Metrics(), not a fresh observ.New(): the embedded worker's
		// activity should show up on this same process's GET /metrics — see
		// api.Server.Metrics's doc comment. worker.New passes it on to the
		// Engine, so the pipeline counters land on the same registry too.
		w := worker.New(engine.New(s), queue.New(s), b, worker.Config{Concurrency: workers, Metrics: srv.Metrics()})
		go func() {
			if err := w.Run(ctx); err != nil {
				fmt.Fprintf(out, "embedded worker stopped: %v\n", err)
			}
		}()
		fmt.Fprintf(out, "listening on %s (embedded worker: %d concurrent)\n", addr, workers)
	} else {
		fmt.Fprintf(out, "listening on %s (no embedded worker — API-only mode)\n", addr)
	}

	return srv.ListenAndServe(ctx, addr)
}

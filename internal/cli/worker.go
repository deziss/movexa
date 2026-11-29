package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/spf13/cobra"

	"github.com/deziss/movexa/internal/bus"
	"github.com/deziss/movexa/internal/engine"
	"github.com/deziss/movexa/internal/observ"
	"github.com/deziss/movexa/internal/queue"
	"github.com/deziss/movexa/internal/worker"
)

func newWorkerCmd(g *Globals) *cobra.Command {
	var (
		concurrency int
		metricsAddr string
	)

	cmd := &cobra.Command{
		Use:   "worker",
		Short: "Run a standalone pull-only worker against the shared queue",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return runWorker(cmd, g, concurrency, metricsAddr)
		},
	}
	cmd.Flags().IntVar(&concurrency, "concurrency", 4, "max concurrent item transfers")
	cmd.Flags().StringVar(&metricsAddr, "metrics-addr", "",
		"serve Prometheus metrics at <addr>/metrics (e.g. :9102); empty disables it")
	return cmd
}

func runWorker(cmd *cobra.Command, g *Globals, concurrency int, metricsAddr string) error {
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

	// One Metrics for both the worker and the Engine, so this process's
	// /metrics reflects the transfers it is actually doing. worker.New points
	// the Engine's field at Config.Metrics; without that, a standalone worker
	// would report bytes and active runs but never item, chunk, resume or
	// retry counts, since those are only visible from inside the pipeline.
	metrics := observ.New()

	if metricsAddr != "" {
		shutdown, err := serveMetrics(cmd, metricsAddr, metrics, out)
		if err != nil {
			return err
		}
		defer shutdown()
	}

	w := worker.New(engine.New(s), queue.New(s), b, worker.Config{Concurrency: concurrency, Metrics: metrics})
	fmt.Fprintf(out, "worker started (concurrency: %d) — waiting for claimable runs, ctrl-C to stop\n", concurrency)
	return w.Run(ctx)
}

// serveMetrics exposes a Metrics registry on its own port and returns a
// function that stops it.
//
// A separate listener rather than a flag on `serve` because a worker has no API
// server to attach to, and binding it here rather than in internal/observ so
// observ stays what it has always been: a set of counters and an exposition
// handler, with no opinion about who serves it or on what port.
//
// The listener is opened synchronously and its port resolved from the socket,
// so `--metrics-addr :0` works and a bind failure is reported as a startup
// error rather than as a goroutine that logged once and died — the difference
// between a worker whose metrics are missing and a worker that never started.
func serveMetrics(cmd *cobra.Command, addr string, m *observ.Metrics, out io.Writer) (func(), error) {
	// ListenConfig rather than net.Listen so address resolution honours the
	// command's context (a Ctrl-C during startup aborts instead of blocking on
	// a resolver). The context covers only the listen call — the socket's
	// lifetime is still owned explicitly by the returned shutdown function, so
	// the normal "context done → Close" path below is unchanged.
	lc := net.ListenConfig{}
	ln, err := lc.Listen(cmd.Context(), "tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("listen on %s for metrics: %w", addr, err)
	}

	mux := http.NewServeMux()
	mux.Handle("/metrics", m.Handler())
	httpServer := &http.Server{
		Handler: mux,
		// ReadHeaderTimeout only: this endpoint serves one tiny static
		// response, and the timeouts a public-facing API needs are
		// internal/api's business, not a metrics scraper's.
		ReadHeaderTimeout: 5 * time.Second,
	}

	// Buffered by 1 so the serve goroutine can always hand its result over and
	// exit even if nobody is reading any more — an unbuffered channel here
	// would strand that goroutine on shutdown. Reporting it from its own
	// goroutine (rather than surfacing it through the returned function) is
	// what makes an unexpected listener failure visible at the moment it
	// happens instead of when the process is already going away.
	serveErr := make(chan error, 1)
	go func() { serveErr <- httpServer.Serve(ln) }()

	fmt.Fprintf(out, "metrics on http://%s/metrics\n", ln.Addr())

	// stopped closes once Serve has returned AND its result has been reported,
	// which is what lets the shutdown function guarantee no log line is
	// written after it returns.
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		if err := <-serveErr; err != nil && !errors.Is(err, http.ErrServerClosed) {
			fmt.Fprintf(out, "metrics server stopped: %v\n", err)
		}
	}()

	quit := make(chan struct{})
	go func() {
		select {
		case <-cmd.Context().Done():
			// Graceful, and bounded, so a hung scrape cannot hold worker
			// shutdown open.
			shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = httpServer.Shutdown(shutCtx)
		case <-quit:
			// The caller is closing the server itself, hard.
		}
	}()

	var once sync.Once
	return func() {
		once.Do(func() {
			close(quit)
			_ = httpServer.Close()
			<-stopped
		})
	}, nil
}

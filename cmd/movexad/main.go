// Command movexad is the long-running daemon: REST API + embedded worker.
// It's the same command tree as movexa, permanently pinned to `serve` — this
// keeps one implementation (internal/cli's serve.go) instead of two binaries
// that could drift, while still shipping a distinct, minimal-flag daemon
// entrypoint for containers (see deploy/Dockerfile's ENTRYPOINT).
package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/deziss/movexa/internal/cli"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	root := cli.NewRootCmd()
	root.SetArgs(append([]string{"serve"}, os.Args[1:]...))
	if err := root.ExecuteContext(ctx); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

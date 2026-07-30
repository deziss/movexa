package cli

import (
	"fmt"

	"github.com/spf13/cobra"
)

// notImplemented is a placeholder RunE for commands whose real implementation
// lands in a later Phase 1 build step (see ROADMAP.md / the build's execution
// plan). Each of these is replaced with a dedicated file (e.g. plan.go,
// run.go) as its step completes — grep this repo for "notImplemented" to see
// what's still a stub.
func notImplemented(cmdName string) func(cmd *cobra.Command, args []string) error {
	return func(cmd *cobra.Command, _ []string) error {
		return fmt.Errorf("%q is scaffolded but not yet implemented (see ROADMAP.md)", cmdName)
	}
}

// --- Commands below are stubbed here only until their build step lands, at
// which point they move to a dedicated file (plan.go, run.go, ...) and this
// declaration is deleted. Keeping the CLI tree fully wired from step 1 means
// `movexa --help` always shows the full intended surface, and every step
// after the first is "replace a stub", never "add a new leaf to the tree".

func newGCCmd(g *Globals) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "gc",
		Short: "Sweep abandoned multipart uploads and .movexa-partial files",
	}
	cmd.Flags().Duration("older-than", 0, "e.g. 168h; only sweep items older than this")
	cmd.RunE = notImplemented("gc")
	return cmd
}

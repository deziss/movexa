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

func newCancelCmd(g *Globals) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "cancel <run-id>",
		Short: "Cooperatively cancel a run (rolls back if --atomic was used on run)",
		Args:  cobra.ExactArgs(1),
	}
	cmd.RunE = notImplemented("cancel")
	return cmd
}

func newTransportsCmd(g *Globals) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "transports",
		Short: "List registered transports and their fit rules",
	}
	cmd.RunE = notImplemented("transports")
	return cmd
}

func newJobsCmd(g *Globals) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "jobs",
		Short: "Manage saved job definitions",
	}
	cmd.AddCommand(
		&cobra.Command{Use: "list", RunE: notImplemented("jobs list")},
		&cobra.Command{Use: "get <id>", Args: cobra.ExactArgs(1), RunE: notImplemented("jobs get")},
		&cobra.Command{Use: "rm <id>", Args: cobra.ExactArgs(1), RunE: notImplemented("jobs rm")},
	)
	return cmd
}

func newWorkerCmd(g *Globals) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "worker",
		Short: "Run a standalone pull-only worker against the shared queue",
	}
	cmd.Flags().Int("concurrency", 4, "max concurrent item transfers")
	cmd.RunE = notImplemented("worker")
	return cmd
}

func newGCCmd(g *Globals) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "gc",
		Short: "Sweep abandoned multipart uploads and .movexa-partial files",
	}
	cmd.Flags().Duration("older-than", 0, "e.g. 168h; only sweep items older than this")
	cmd.RunE = notImplemented("gc")
	return cmd
}

func newConfigCmd(g *Globals) *cobra.Command {
	cmd := &cobra.Command{Use: "config", Short: "Manage movexa's local config file"}
	cmd.AddCommand(
		&cobra.Command{Use: "init", RunE: notImplemented("config init")},
		&cobra.Command{Use: "show", RunE: notImplemented("config show")},
		&cobra.Command{Use: "set <key> <value>", Args: cobra.ExactArgs(2), RunE: notImplemented("config set")},
	)
	return cmd
}

// --- Commands below are stubbed here only until their build step lands, at
// which point they move to a dedicated file (plan.go, run.go, ...) and this
// declaration is deleted. Keeping the CLI tree fully wired from step 1 means
// `movexa --help` always shows the full intended surface, and every step
// after the first is "replace a stub", never "add a new leaf to the tree".

func newPlanCmd(g *Globals) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "plan <spec.yaml>",
		Short: "Discover + diff + select transport; print the plan. No data moves.",
		Args:  cobra.ExactArgs(1),
	}
	cmd.Flags().String("out", "", "write the plan to this file (json)")
	cmd.Flags().Bool("explain", false, "print the transport selector's scoring detail")
	cmd.Flags().Bool("checksum", false, "force checksum-level diffing during planning")
	cmd.RunE = notImplemented("plan")
	return cmd
}

func newRunCmd(g *Globals) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "run <spec.yaml>",
		Short: "Execute a plan (discover, transfer, verify)",
		Args:  cobra.ExactArgs(1),
	}
	cmd.Flags().Bool("detach", false, "enqueue and return immediately")
	cmd.Flags().Int("parallelism", 0, "override options.concurrency from the spec")
	cmd.Flags().String("bwlimit", "", "e.g. 100MiB/s; overrides options.bw_limit")
	cmd.Flags().String("transport", "auto", "auto|stream|rsync|croc|multipart|servercopy")
	cmd.Flags().Bool("watch", false, "stream live progress (SSE) until the run finishes")
	cmd.Flags().Bool("atomic", false, "roll back fully on fatal failure instead of leaving a partial result")
	cmd.RunE = notImplemented("run")
	return cmd
}

func newResumeCmd(g *Globals) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "resume [run-id]",
		Short: "Reconcile against the real destination and continue a killed run",
	}
	cmd.Flags().Bool("last", false, "resume the most recent non-finished run")
	cmd.Flags().Bool("watch", false, "stream live progress until the run finishes")
	cmd.RunE = notImplemented("resume")
	return cmd
}

func newVerifyCmd(g *Globals) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "verify <run-id>",
		Short: "Re-check content + metadata for a completed or in-progress run",
	}
	cmd.Flags().Bool("last", false, "verify the most recent run")
	cmd.Flags().String("level", "L1", "L0 (size) | L1 (content) | L2 (+perms/mtime) | L3 (+xattr/ACL)")
	cmd.Flags().String("algo", "blake3", "blake3|sha256")
	cmd.Flags().Bool("repair", false, "re-transfer only the chunks that fail verification")
	cmd.Flags().Bool("json", false, "machine-readable output")
	cmd.RunE = notImplemented("verify")
	return cmd
}

func newStatusCmd(g *Globals) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "status [run-id]",
		Short: "Show run status: state, bytes, speed, ETA, retries",
	}
	cmd.Flags().Bool("last", false, "show the most recent run")
	cmd.Flags().Bool("watch", false, "live-update via SSE instead of a single snapshot")
	cmd.RunE = notImplemented("status")
	return cmd
}

func newLsCmd(g *Globals) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "ls <uri>",
		Short: "List objects at a connector URI, e.g. s3://bucket/prefix",
		Args:  cobra.ExactArgs(1),
	}
	cmd.Flags().Bool("long", false, "show size/mtime/perms")
	cmd.Flags().Bool("recursive", false, "recurse into subdirectories/prefixes")
	cmd.Flags().String("filter", "", "glob filter")
	cmd.RunE = notImplemented("ls")
	return cmd
}

func newCpCmd(g *Globals) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "cp <src-uri> <dst-uri>",
		Short: "Ad-hoc copy — wraps an ephemeral one-shot job",
		Args:  cobra.ExactArgs(2),
	}
	cmd.RunE = notImplemented("cp")
	return cmd
}

func newConnectorsCmd(g *Globals) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "connectors",
		Short: "List registered connectors and their capability matrix",
	}
	cmd.Flags().Bool("json", false, "machine-readable output")
	cmd.AddCommand(&cobra.Command{
		Use:   "describe <scheme>",
		Args:  cobra.ExactArgs(1),
		RunE:  notImplemented("connectors describe"),
	})
	cmd.RunE = notImplemented("connectors")
	return cmd
}

func newServeCmd(g *Globals) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "serve",
		Short: "Run the REST API server with an embedded worker",
	}
	cmd.Flags().String("addr", ":8080", "listen address")
	cmd.Flags().Int("workers", 4, "embedded worker concurrency")
	cmd.RunE = notImplemented("serve")
	return cmd
}

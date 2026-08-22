package cli

import (
	"encoding/json"
	"fmt"
	"text/tabwriter"

	"github.com/google/uuid"
	"github.com/spf13/cobra"

	"github.com/deziss/movexa/internal/store"
)

func newJobsCmd(g *Globals) *cobra.Command {
	cmd := &cobra.Command{Use: "jobs", Short: "Manage saved job definitions"}
	cmd.AddCommand(
		&cobra.Command{Use: "list", Args: cobra.NoArgs, RunE: func(cmd *cobra.Command, _ []string) error { return runJobsList(cmd, g) }},
		&cobra.Command{Use: "get <id>", Args: cobra.ExactArgs(1), RunE: func(cmd *cobra.Command, args []string) error { return runJobsGet(cmd, g, args[0]) }},
		&cobra.Command{Use: "rm <id>", Args: cobra.ExactArgs(1), RunE: func(cmd *cobra.Command, args []string) error { return runJobsRm(cmd, g, args[0]) }},
	)
	return cmd
}

func runJobsList(cmd *cobra.Command, g *Globals) error {
	ctx := ctxFor(cmd)
	s, sc, err := openStore(ctx, g)
	if err != nil {
		return err
	}
	defer s.Close()

	jobs, err := s.ListJobs(ctx, sc)
	if err != nil {
		return fmt.Errorf("list jobs: %w", err)
	}
	if g.Output == "json" {
		enc := json.NewEncoder(cmd.OutOrStdout())
		enc.SetIndent("", "  ")
		return enc.Encode(jobs)
	}
	w := tabwriter.NewWriter(cmd.OutOrStdout(), 0, 4, 2, ' ', 0)
	defer w.Flush()
	fmt.Fprintln(w, "ID\tNAME\tSCHEDULE\tCREATED")
	for _, j := range jobs {
		fmt.Fprintf(w, "%s\t%s\t%s\t%s\n", j.ID, j.Name, store.StrOrEmpty(j.Schedule), j.CreatedAt.Format("2006-01-02 15:04:05"))
	}
	return nil
}

func runJobsGet(cmd *cobra.Command, g *Globals, idArg string) error {
	ctx := ctxFor(cmd)
	id, err := uuid.Parse(idArg)
	if err != nil {
		return fmt.Errorf("invalid job id %q: %w", idArg, err)
	}
	s, sc, err := openStore(ctx, g)
	if err != nil {
		return err
	}
	defer s.Close()

	job, err := s.GetJob(ctx, sc, id)
	if err != nil {
		return fmt.Errorf("get job: %w", err)
	}
	spec, err := store.DecodeJobSpec(job)
	if err != nil {
		return err
	}
	enc := json.NewEncoder(cmd.OutOrStdout())
	enc.SetIndent("", "  ")
	return enc.Encode(spec)
}

func runJobsRm(cmd *cobra.Command, g *Globals, idArg string) error {
	ctx := ctxFor(cmd)
	id, err := uuid.Parse(idArg)
	if err != nil {
		return fmt.Errorf("invalid job id %q: %w", idArg, err)
	}
	s, sc, err := openStore(ctx, g)
	if err != nil {
		return err
	}
	defer s.Close()

	ok, err := s.DeleteJob(ctx, sc, id)
	if err != nil {
		return fmt.Errorf("delete job: %w", err)
	}
	if !ok {
		return fmt.Errorf("no job %s", id)
	}
	fmt.Fprintf(cmd.OutOrStdout(), "deleted job %s\n", id)
	return nil
}

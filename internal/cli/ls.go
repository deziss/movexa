package cli

import (
	"encoding/json"
	"fmt"
	"path"
	"text/tabwriter"

	"github.com/spf13/cobra"

	"github.com/deziss/movexa/pkg/connector"
)

func newLsCmd(g *Globals) *cobra.Command {
	var long, recursive bool
	var filter string

	cmd := &cobra.Command{
		Use:   "ls <uri>",
		Short: "List objects at a connector URI, e.g. s3://bucket/prefix",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			return runLs(cmd, g, args[0], long, recursive, filter)
		},
	}
	cmd.Flags().BoolVar(&long, "long", false, "show size/mtime/perms")
	cmd.Flags().BoolVar(&recursive, "recursive", false, "recurse into subdirectories/prefixes")
	cmd.Flags().StringVar(&filter, "filter", "", "glob filter, matched against the key's base name")
	return cmd
}

func runLs(cmd *cobra.Command, g *Globals, uri string, long, recursive bool, filter string) error {
	ctx := ctxFor(cmd)

	ep, conn, err := connector.OpenURI(uri, "")
	if err != nil {
		return err
	}
	sess, err := conn.Open(ctx, ep)
	if err != nil {
		return fmt.Errorf("open %s: %w", ep, err)
	}
	defer sess.Close()

	// Session's root is already scoped to ep.Path (see Connector.Open) — an
	// empty Prefix here lists from that root, not from ep.Path a second time.
	var objs []connector.Object
	for obj, err := range sess.Discover(ctx, connector.DiscoverOpts{Recursive: recursive}) {
		if err != nil {
			return fmt.Errorf("discover %s: %w", ep, err)
		}
		if filter != "" {
			if ok, err := path.Match(filter, path.Base(obj.Key)); err != nil {
				return fmt.Errorf("bad --filter pattern %q: %w", filter, err)
			} else if !ok {
				continue
			}
		}
		objs = append(objs, obj)
	}

	if g.Output == "json" {
		enc := json.NewEncoder(cmd.OutOrStdout())
		enc.SetIndent("", "  ")
		return enc.Encode(objs)
	}

	w := tabwriter.NewWriter(cmd.OutOrStdout(), 0, 4, 2, ' ', 0)
	defer w.Flush()
	for _, obj := range objs {
		if !long {
			fmt.Fprintln(w, obj.Key)
			continue
		}
		kind := "-"
		switch obj.Kind {
		case connector.KindDir:
			kind = "d"
		case connector.KindSymlink:
			kind = "l"
		}
		fmt.Fprintf(w, "%s\t%o\t%d\t%s\t%s\n", kind, obj.Mode, obj.Size, obj.ModTime.Format("2006-01-02 15:04:05"), obj.Key)
	}
	return nil
}

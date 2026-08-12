package cli

import (
	"context"
	"encoding/json"
	"fmt"

	"text/tabwriter"

	"github.com/spf13/cobra"

	"github.com/deziss/movexa/internal/selector"
	"github.com/deziss/movexa/internal/spec"
	"github.com/deziss/movexa/pkg/connector"
	"github.com/deziss/movexa/pkg/movexatypes"
	"github.com/deziss/movexa/pkg/transport"
)

type AdviceReport struct {
	JobName           string   `json:"job_name"`
	SourceScheme      string   `json:"source_scheme"`
	DestScheme        string   `json:"dest_scheme"`
	SelectedTransport string   `json:"selected_transport"`
	SelectionReason   string   `json:"selection_reason"`
	RecommendedChunks int      `json:"recommended_concurrency"`
	RecommendedSize   string   `json:"recommended_chunk_size"`
	AdviceNotes       []string `json:"advice_notes"`
}

func newAdviseCmd(g *Globals) *cobra.Command {
	var jsonOut bool

	cmd := &cobra.Command{
		Use:   "advise <job-spec.yaml|hcl>",
		Short: "Analyze job spec and recommend optimal transport, chunking, and parallelism",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			specPath := args[0]
			jobSpec, err := spec.Load(specPath)
			if err != nil {
				return fmt.Errorf("advise: load spec %s: %w", specPath, err)
			}

			report, err := generateAdvice(context.Background(), jobSpec)
			if err != nil {
				return err
			}

			if jsonOut || g.Output == "json" {
				enc := json.NewEncoder(cmd.OutOrStdout())
				enc.SetIndent("", "  ")
				return enc.Encode(report)
			}

			w := tabwriter.NewWriter(cmd.OutOrStdout(), 0, 4, 2, ' ', 0)
			defer w.Flush()

			fmt.Fprintf(w, "JOB NAME:\t%s\n", report.JobName)
			fmt.Fprintf(w, "SOURCE SCHEME:\t%s\n", report.SourceScheme)
			fmt.Fprintf(w, "DEST SCHEME:\t%s\n", report.DestScheme)
			fmt.Fprintf(w, "RECOMMENDED TRANSPORT:\t%s\n", report.SelectedTransport)
			fmt.Fprintf(w, "SELECTION REASON:\t%s\n", report.SelectionReason)
			fmt.Fprintf(w, "RECOMMENDED CONCURRENCY:\t%d workers\n", report.RecommendedChunks)
			fmt.Fprintf(w, "RECOMMENDED CHUNK SIZE:\t%s\n", report.RecommendedSize)

			fmt.Fprintln(w, "\nADVISORY RECOMMENDATIONS:")
			for i, note := range report.AdviceNotes {
				fmt.Fprintf(w, "  %d. %s\n", i+1, note)
			}

			return nil
		},
	}

	cmd.Flags().BoolVar(&jsonOut, "json", false, "format output as JSON")
	return cmd
}

func generateAdvice(_ context.Context, s movexatypes.JobSpec) (AdviceReport, error) {
	srcEP, err := connector.ParseURI(s.Source.URI)
	if err != nil {
		return AdviceReport{}, fmt.Errorf("parse source URI: %w", err)
	}

	dstEP, err := connector.ParseURI(s.Dest.URI)
	if err != nil {
		return AdviceReport{}, fmt.Errorf("parse dest URI: %w", err)
	}

	srcCaps := getCapsOrFallback(srcEP.Scheme)
	dstCaps := getCapsOrFallback(dstEP.Scheme)

	profile := transport.Profile{
		Src:         srcCaps,
		Dst:         dstCaps,
		SameBackend: srcEP.Scheme == dstEP.Scheme && srcEP.Host == dstEP.Host,
		Net:         transport.NetworkProfile{Class: transport.NetLAN},
		Files:       transport.FileProfile{Count: 1, TotalBytes: 100 * 1024 * 1024},
	}

	selTransport, selDecision := selector.Select(profile)
	transportName := selDecision.Transport
	if selTransport != nil {
		transportName = selTransport.Name()
	}
	reasonStr := selDecision.Reason

	notes := []string{}
	concurrency := 4
	chunkSize := "64MB"

	if srcCaps.Location == connector.LocalityWAN || dstCaps.Location == connector.LocalityWAN {
		notes = append(notes, "WAN endpoints detected: using token-bucket bandwidth limit and TCP buffer tuning is strongly recommended.")
	}

	if !srcCaps.RandomRead || !dstCaps.RandomWrite {
		notes = append(notes, "Whole-item transfer path active (ranged reads/writes unavailable on one or both connectors). Parallel chunking disabled for single items.")
		concurrency = 1
		chunkSize = "whole-file"
	} else {
		concurrency = 8
		if s.Options.Concurrency > 0 {
			concurrency = s.Options.Concurrency
		}
		notes = append(notes, "Chunked parallel transfer active: Merkle-tree leaf digests will be computed during streaming for instant verification.")
	}

	if s.Verify.Mode == "none" || s.Verify.Mode == "" {
		notes = append(notes, "Verification mode is set to 'none'. Switching to 'checksum' with BLAKE3 is advised for end-to-end data integrity.")
	}

	return AdviceReport{
		JobName:           s.Name,
		SourceScheme:      srcEP.Scheme,
		DestScheme:        dstEP.Scheme,
		SelectedTransport: transportName,
		SelectionReason:   reasonStr,
		RecommendedChunks: concurrency,
		RecommendedSize:   chunkSize,
		AdviceNotes:       notes,
	}, nil
}

func getCapsOrFallback(scheme string) connector.Caps {
	if c, ok := connector.Lookup(scheme); ok {
		return c.Capabilities()
	}
	return connector.Caps{
		RandomRead:  false,
		RandomWrite: false,
		Location:    connector.LocalityLAN,
	}
}

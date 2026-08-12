// Package cli implements Movexa's command-line surface (cobra). Each command
// lives in its own file; NewRootCmd wires them all together so cmd/movexa and
// tests can both build the tree without a package-level init() side effect.
package cli

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"

	"github.com/spf13/cobra"
	"github.com/spf13/viper"

	"github.com/deziss/movexa/internal/store"

	// Blank-imported so every registered connector and transport is
	// available to both cmd/movexa and cmd/movexad without either main
	// package needing its own copy of this import — see
	// docs/adr/0001-registry-not-so.md.
	_ "github.com/deziss/movexa/internal/connreg"
)

// Version fields are stamped by -ldflags at release build time (see
// .goreleaser.yaml); they stay "dev"/"none"/"unknown" for `go run`/`go build`
// without ldflags, which is expected during local development.
var (
	version = "dev"
	commit  = "none"
	date    = "unknown"
)

// Globals holds flags/config shared across every subcommand.
type Globals struct {
	ConfigPath    string
	DBURL         string
	NATSURL       string
	WebhookURL    string
	WebhookSecret string
	LogLevel      string
	Output        string // "table" | "json"
}

// NewRootCmd builds the full command tree. Exported so tests (and cmd/movexad,
// which embeds the CLI for `serve`) can construct it without going through
// Execute()'s os.Exit behavior.
func NewRootCmd() *cobra.Command {
	g := &Globals{}
	v := viper.New()

	root := &cobra.Command{
		Use:           "movexa",
		Short:         "Migrate anything, anywhere, securely.",
		Long:          "Movexa is a universal migration orchestrator: plan, transfer, verify, and resume data migrations across local disks, SSH/SFTP hosts, and S3-compatible object stores.",
		SilenceUsage:  true,
		SilenceErrors: false,
		PersistentPreRunE: func(cmd *cobra.Command, _ []string) error {
			return bindConfig(cmd, v, g)
		},
	}

	pf := root.PersistentFlags()
	pf.StringVar(&g.ConfigPath, "config", "", "config file (default $HOME/.config/movexa/config.yaml)")
	pf.StringVar(&g.DBURL, "db-url", "", "Postgres connection string (env MOVEXA_DB_URL)")
	pf.StringVar(&g.NATSURL, "nats-url", "", "NATS URL for live progress (env MOVEXA_NATS_URL); engine no-ops if unset")
	pf.StringVar(&g.WebhookURL, "webhook-url", "", "Webhook Target URL for run lifecycle notifications (env MOVEXA_WEBHOOK_URL)")
	pf.StringVar(&g.WebhookSecret, "webhook-secret", "", "Webhook HMAC-SHA256 signing secret (env MOVEXA_WEBHOOK_SECRET)")
	pf.StringVar(&g.LogLevel, "log-level", "info", "debug|info|warn|error")
	pf.StringVarP(&g.Output, "output", "o", "table", "table|json")

	root.AddCommand(
		newVersionCmd(),
		newPlanCmd(g),
		newRunCmd(g),
		newResumeCmd(g),
		newVerifyCmd(g),
		newStatusCmd(g),
		newLsCmd(g),
		newCpCmd(g),
		newCancelCmd(g),
		newConnectorsCmd(g),
		newTransportsCmd(g),
		newAuthCmd(g),
		newJobsCmd(g),
		newServeCmd(g),
		newWorkerCmd(g),
		newGCCmd(g),
		newConfigCmd(g),
		newAuditCmd(g),
		newAdviseCmd(g),
	)
	return root
}

// bindConfig wires viper's precedence: flags > MOVEXA_* env > config file > defaults.
// Flags win because cobra/pflag values are read directly by each command; viper
// is consulted only for values a flag didn't set (see Globals.resolve in each
// subcommand file), so binding order here just needs env+file+defaults right.
func bindConfig(cmd *cobra.Command, v *viper.Viper, g *Globals) error {
	v.SetEnvPrefix("MOVEXA")
	v.AutomaticEnv()

	if g.ConfigPath == "" {
		if home, err := os.UserHomeDir(); err == nil {
			v.AddConfigPath(home + "/.config/movexa")
		}
		v.SetConfigName("config")
		v.SetConfigType("yaml")
	} else {
		v.SetConfigFile(g.ConfigPath)
	}
	if err := v.ReadInConfig(); err != nil {
		var notFound viper.ConfigFileNotFoundError
		if !errors.As(err, &notFound) {
			return fmt.Errorf("reading config: %w", err)
		}
	}

	if !cmd.Flags().Changed("db-url") {
		if u := v.GetString("db_url"); u != "" {
			g.DBURL = u
		}
	}
	if !cmd.Flags().Changed("nats-url") {
		if u := v.GetString("nats_url"); u != "" {
			g.NATSURL = u
		}
	}
	if !cmd.Flags().Changed("webhook-url") {
		if u := v.GetString("webhook_url"); u != "" {
			g.WebhookURL = u
		}
	}
	if !cmd.Flags().Changed("webhook-secret") {
		if s := v.GetString("webhook_secret"); s != "" {
			g.WebhookSecret = s
		}
	}
	return nil
}

func newVersionCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "version",
		Short: "Print the movexa version",
		RunE: func(cmd *cobra.Command, _ []string) error {
			_, err := fmt.Fprintf(cmd.OutOrStdout(), "movexa %s (commit %s, built %s)\n", version, commit, date)
			return err
		},
	}
}

// ctxFor is a small helper every subcommand uses so cancellation (ctrl-C)
// is consistent; wired to signal handling in cmd/movexa/main.go via
// cobra's cmd.Context() which main sets with signal.NotifyContext.
func ctxFor(cmd *cobra.Command) context.Context {
	if cmd.Context() != nil {
		return cmd.Context()
	}
	return context.Background()
}

// defaultDBURL matches .env.example's standalone/local_stack default — used
// only when neither --db-url nor MOVEXA_DB_URL nor the config file set one,
// so `movexa plan` works out of the box against a default-configured local
// Postgres without forcing every invocation to repeat the connection string.
const defaultDBURL = "postgres://movexa:movexa@localhost:5432/movexa_db?sslmode=disable"

// openStore is the one place every subcommand needing Postgres goes through.
func openStore(ctx context.Context, g *Globals) (*store.Store, error) {
	url := g.DBURL
	if url == "" {
		url = defaultDBURL
	}
	s, err := store.Open(ctx, url)
	if err != nil {
		return nil, fmt.Errorf("connect to Postgres (%s): %w", redactDBURL(url), err)
	}
	return s, nil
}

// redactDBURL strips a possible password before the URL appears in an error
// message — connection strings often carry one inline.
func redactDBURL(raw string) string {
	u, err := url.Parse(raw)
	if err != nil || u.User == nil {
		return raw
	}
	if _, hasPassword := u.User.Password(); hasPassword {
		u.User = url.UserPassword(u.User.Username(), "REDACTED")
	}
	return u.String()
}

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
	"strings"

	"github.com/google/uuid"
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

	// Tenant is the tenant every store call this invocation makes is scoped
	// to, by name or by id — see resolveTenantScope. Empty means the
	// 'default' tenant migration 000003 creates.
	Tenant string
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
	pf.StringVar(&g.Tenant, "tenant", "", "tenant name or id to act in (env MOVEXA_TENANT); defaults to \"default\"")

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
		newTenantsCmd(g),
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
	// MOVEXA_TENANT (viper's AutomaticEnv with the MOVEXA prefix) and the
	// config file's `tenant:` key, both losing to an explicit --tenant.
	if !cmd.Flags().Changed("tenant") {
		if t := v.GetString("tenant"); t != "" {
			g.Tenant = t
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
// It returns the resolved tenant Scope alongside the Store so that no
// subcommand can obtain one without the other — every store method needs a
// Scope, and having openStore hand both back means a new command cannot
// accidentally reach for a tenant-blind one.
//
// The two callers that legitimately want no scope of their own (`movexa
// serve`, `movexa worker`) discard it with `_`: the API server derives a
// scope per request from the caller's Principal, and a worker is deliberately
// cross-tenant (see internal/worker.New).
func openStore(ctx context.Context, g *Globals) (*store.Store, store.Scope, error) {
	url := g.DBURL
	if url == "" {
		url = defaultDBURL
	}
	s, err := store.Open(ctx, url)
	if err != nil {
		return nil, store.Scope{}, fmt.Errorf("connect to Postgres (%s): %w", redactDBURL(url), err)
	}
	sc, err := resolveTenantScope(ctx, s, g)
	if err != nil {
		s.Close()
		return nil, store.Scope{}, err
	}
	return s, sc, nil
}

// resolveTenantScope turns --tenant / MOVEXA_TENANT (a tenant NAME or id)
// into a store.Scope, defaulting to the 'default' tenant that migration
// 000003 creates and backfills every pre-existing row to.
//
// # Why the CLI defaults where the API refuses
//
// internal/api fails closed: an HMAC JWT with no tenant claim is a 401, not
// a default-tenant token, because the API is a REMOTE, multi-tenant surface
// where a missing claim can arrive from anywhere and "guess a tenant" is how
// isolation collapses silently.
//
// This is not that. `movexa` is a trusted local-operator tool: whoever can
// run it already holds MOVEXA_DB_URL and could open the database with psql,
// so a default here concedes nothing that was being protected. What it buys
// is that every existing single-tenant script, Makefile and runbook keeps
// working across this migration untouched. The difference is deliberate and
// explicitly scoped to this surface.
//
// There is no cross-tenant CLI scope. An operator who wants to look at
// another tenant names it (`--tenant other`); there is no `--all-tenants`,
// because a tenant-blind `movexa resume --last` would happily start moving
// somebody else's bytes.
func resolveTenantScope(ctx context.Context, s *store.Store, g *Globals) (store.Scope, error) {
	name := strings.TrimSpace(g.Tenant)
	if name == "" {
		name = store.DefaultTenantName
	}
	// Accept an id as readily as a name — an operator copying a tenant id out
	// of `movexa tenants list` should not have to translate it back.
	if id, err := uuid.Parse(name); err == nil {
		t, err := s.GetTenantByID(ctx, id)
		if err != nil {
			return store.Scope{}, fmt.Errorf("no tenant with id %s (see `movexa tenants list`): %w", id, err)
		}
		return store.ForTenant(t.ID), nil
	}
	t, err := s.GetTenantByName(ctx, name)
	if err != nil {
		return store.Scope{}, fmt.Errorf("no tenant named %q (see `movexa tenants list`, or create it with "+
			"`movexa tenants create %s`): %w", name, name, err)
	}
	return store.ForTenant(t.ID), nil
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

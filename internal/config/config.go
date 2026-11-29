// Package config is Movexa's configuration layer: one place that decides where
// a setting came from, and one answer every consumer reads.
//
// # Precedence
//
//	flags > MOVEXA_* environment > config file > defaults
//
// That order is what docs/plan.md's CLI decision commits to (the cobra+viper
// lineage: kubectl, gh, terraform), and it is the order users guess: a flag is
// an explicit act, an env var is a deployment-wide decision, a file is a
// workstation's standing preference, and a default is the last resort.
//
// # Why a package rather than more viper calls in internal/cli
//
// internal/cli/root.go used to own a private viper instance and hand-copy five
// keys out of it into cli.Globals. Two things followed from that. Every other
// consumer — internal/api's server, connectors/rclonefs's OAuth config loader,
// internal/queue — read its env vars directly with os.Getenv, so the same
// setting could be configured one way in the CLI and another way everywhere
// else, and no one could answer "what is this actually set to, and why" without
// reading five packages. Having a named layer means there is one precedence
// implementation to reason about, one list of settings, and a type that
// internal/cli can populate cli.Globals from without being the definition of
// the config surface.
//
// # Keys and names are additive
//
// Config-file keys are the snake_case form of the setting (`db_url`,
// `api_addr`), and each key's env var is `MOVEXA_` plus the upper-cased key.
// Env var names already in use elsewhere in the project (MOVEXA_DB_URL,
// MOVEXA_NATS_URL, MOVEXA_DEFAULT_TENANT_NAME, …) are adopted verbatim rather
// than renamed: an operator's docker-compose.yml, CI job and .env.local are
// configuration written by somebody else on a schedule, and renaming a working
// env var is a silent breakage — the variable simply stops being read. Where
// this package introduces a name it had to invent one, and it says so in Key's
// documentation.
//
// There is deliberately no `temporal_*` key. The work queue is Postgres
// `SKIP LOCKED` and internal/queue has exactly one implementation
// (docs/DEFERRED.md). A key that was parsed, defaulted and reported by
// `movexa config` but changed nothing made an operator believe they had
// switched queue backends, so the keys are absent rather than accepted-and-
// ignored; adding them is part of what a real Temporal backend ships with.
package config

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/spf13/viper"
)

// DefaultDBURL is the connection string used when nothing else configures one,
// matching .env.example's standalone/local_stack Postgres. It exists so
// `movexa plan` works out of the box against the dev stack instead of making
// every invocation repeat the string.
const DefaultDBURL = "postgres://movexa:movexa@localhost:5432/movexa_db?sslmode=disable"

// Default values for every setting this package owns. Named so tests and
// internal/cli can state the default without restating a literal.
const (
	DefaultAPIAddr            = ":8080"
	DefaultLogLevel           = "info"
	DefaultLogFormat          = "text"
	DefaultWorkerConcurrency  = 4
	DefaultTenant             = "default"
	DefaultOutput             = "table"
	defaultConfigName         = "config"
	defaultConfigType         = "yaml"
	defaultConfigDirName      = "movexa"
	defaultConfigParentDirnam = ".config"
)

// Keys are the config-file / viper key names. The env var for a key is
// "MOVEXA_" + strings.ToUpper(key), with "_" preserved — so db_url is
// MOVEXA_DB_URL and api_addr is MOVEXA_API_ADDR.
const (
	KeyDBURL            = "db_url"
	KeyNATSURL          = "nats_url"
	KeyWebhookURL       = "webhook_url"
	KeyWebhookSecret    = "webhook_secret"
	KeyTenant           = "tenant"
	KeyDefaultTenant    = "default_tenant_name"
	KeyAPIAddr          = "api_addr"
	KeyWorkerConcurrency = "worker_concurrency"
	KeyLogLevel         = "log_level"
	KeyLogFormat        = "log_format"
	KeyOutput           = "output"
)

// Config is the resolved configuration: after Load, every field holds the value
// in force, already with the file/env/default precedence applied. Load never
// leaves a field empty where a default exists.
type Config struct {
	// DBURL is the Postgres connection string every store call uses.
	DBURL string

	// NATSURL is the JetStream endpoint for live progress. Empty means the
	// engine no-ops the bus, which is a supported configuration, not an error.
	NATSURL string

	// WebhookURL / WebhookSecret configure run-lifecycle notifications. Both
	// optional; the secret is an HMAC key and is never logged by this package.
	WebhookURL    string
	WebhookSecret string

	// Tenant is the tenant the CLI scopes its store calls to. CLI semantics are
	// "default if unset" (see internal/cli/root.go's resolveTenantScope); the
	// API's are fail-closed, which is why this and DefaultTenant are separate.
	Tenant string

	// DefaultTenant is MOVEXA_DEFAULT_TENANT_NAME: the tenant the API writes a
	// super-admin into when a request does not say, and the tenant pre-auth
	// audit rows are filed under.
	DefaultTenant string

	// APIAddr is `movexa serve`'s listen address.
	APIAddr string

	// WorkerConcurrency is the default `movexa worker` / `movexa serve
	// --workers` parallelism. A flag still overrides it per invocation.
	WorkerConcurrency int

	// LogLevel is debug|info|warn|error; LogFormat is text|json.
	LogLevel  string
	LogFormat string

	// Output is the CLI rendering mode, table|json.
	Output string

	// File is the config file actually loaded, or "" when none was — reported
	// by `movexa config show`-style surfaces so "why is this set" is answerable.
	File string

	v *viper.Viper
}

// Options controls a Load. The zero value is what NewRootCmd wants: discover
// the file at the default locations.
type Options struct {
	// Path is an explicit config file (the CLI's --config). When set, no
	// directory search happens and a missing/unreadable file is an error
	// rather than a silent fallthrough to defaults — asking for a file by name
	// and having it silently not exist is exactly the misconfiguration worth
	// failing on.
	Path string

	// EnvPrefix overrides "MOVEXA". Tests use it to isolate their own variables
	// from a developer's real MOVEXA_* environment.
	EnvPrefix string

	// Dir adds a config directory to the search path (before the default
	// user-location one). Tests use it to point the loader at a temp dir.
	Dir string

	// Defaults overrides this package's defaults. Only fields set are replaced;
	// it exists so a test can pin a default without writing a file.
	Defaults Config
}

// DefaultPaths returns the directories searched for a config file, in order:
// the XDG-style $HOME/.config/movexa (the path `movexa config init` has always
// written, so the file that command creates is found by default), then
// $HOME/.movexa (the dot-directory convention the brief names, for operators
// who prefer it). A home directory that cannot be resolved yields no search
// paths — the loader then runs on env vars and defaults, which is the right
// behavior for a service account with no home.
func DefaultPaths() []string {
	home, err := os.UserHomeDir()
	if err != nil || home == "" {
		return nil
	}
	return []string{
		filepath.Join(home, defaultConfigParentDirnam, defaultConfigDirName),
		filepath.Join(home, "."+defaultConfigDirName),
	}
}

// FileForDir is the file name Load looks for inside a config directory.
func FileForDir(dir string) string {
	return filepath.Join(dir, defaultConfigName+"."+defaultConfigType)
}

// Load resolves the configuration. A nil *Config is returned only for a real
// configuration error (an unparseable file, an explicitly named file that does
// not exist, a non-positive worker_concurrency); a missing config file in the
// default search path is not an error.
func Load(opts Options) (*Config, error) {
	v := viper.New()
	v.SetEnvPrefix(envPrefix(opts))
	v.AutomaticEnv()
	v.SetEnvKeyReplacer(strings.NewReplacer("-", "_"))

	setDefaults(v, opts.Defaults)

	c := &Config{v: v}

	switch {
	case opts.Path != "":
		v.SetConfigFile(opts.Path)
	case opts.Dir != "":
		v.AddConfigPath(opts.Dir)
		fallthrough
	default:
		for _, d := range DefaultPaths() {
			v.AddConfigPath(d)
		}
		v.SetConfigName(defaultConfigName)
		v.SetConfigType(defaultConfigType)
	}

	if opts.Path != "" || opts.Dir != "" || len(DefaultPaths()) > 0 {
		if err := v.ReadInConfig(); err != nil {
			var notFound viper.ConfigFileNotFoundError
			if !errors.As(err, &notFound) {
				return nil, fmt.Errorf("reading config: %w", err)
			}
			// No file anywhere on the search path: fine, env+defaults carry it.
		} else {
			c.File = v.ConfigFileUsed()
		}
	}

	if err := c.read(); err != nil {
		return nil, err
	}
	return c, nil
}

func envPrefix(o Options) string {
	if o.EnvPrefix != "" {
		return o.EnvPrefix
	}
	return "MOVEXA"
}

// setDefaults installs this package's defaults, with any Options.Defaults
// overrides already applied so viper reports the override as a default (which
// keeps env/file/flag values winning over it).
func setDefaults(v *viper.Viper, over Config) {
	v.SetDefault(KeyDBURL, pickStr(over.DBURL, DefaultDBURL))
	v.SetDefault(KeyAPIAddr, pickStr(over.APIAddr, DefaultAPIAddr))
	v.SetDefault(KeyLogLevel, pickStr(over.LogLevel, DefaultLogLevel))
	v.SetDefault(KeyLogFormat, pickStr(over.LogFormat, DefaultLogFormat))
	v.SetDefault(KeyWorkerConcurrency, pickInt(over.WorkerConcurrency, DefaultWorkerConcurrency))
	v.SetDefault(KeyTenant, pickStr(over.Tenant, DefaultTenant))
	v.SetDefault(KeyDefaultTenant, pickStr(over.DefaultTenant, DefaultTenant))
	v.SetDefault(KeyOutput, pickStr(over.Output, DefaultOutput))
	// Deliberately no default for nats_url, webhook_url or webhook_secret: an
	// empty NATS URL means "no bus" and an empty webhook URL means "no
	// notifications", both of which are meaningful states the engine checks for
	// rather than values to paper over.
	v.SetDefault(KeyNATSURL, over.NATSURL)
	v.SetDefault(KeyWebhookURL, over.WebhookURL)
	v.SetDefault(KeyWebhookSecret, over.WebhookSecret)
}

func (c *Config) read() error {
	c.DBURL = c.v.GetString(KeyDBURL)
	c.NATSURL = c.v.GetString(KeyNATSURL)
	c.WebhookURL = c.v.GetString(KeyWebhookURL)
	c.WebhookSecret = c.v.GetString(KeyWebhookSecret)
	c.Tenant = c.v.GetString(KeyTenant)
	c.DefaultTenant = c.v.GetString(KeyDefaultTenant)
	c.APIAddr = c.v.GetString(KeyAPIAddr)
	c.LogLevel = c.v.GetString(KeyLogLevel)
	c.LogFormat = c.v.GetString(KeyLogFormat)
	c.Output = c.v.GetString(KeyOutput)

	// GetString would silently turn "four" into 0, and a zero-concurrency
	// worker is a worker that never claims anything — worse and stranger than
	// a typo that fails at startup.
	if n := c.v.Get(KeyWorkerConcurrency); n != nil {
		switch typed := n.(type) {
		case int:
			c.WorkerConcurrency = typed
		default:
			c.WorkerConcurrency = c.v.GetInt(KeyWorkerConcurrency)
		}
	}
	if c.WorkerConcurrency <= 0 {
		return fmt.Errorf("config: %s must be a positive integer, got %d", KeyWorkerConcurrency, c.WorkerConcurrency)
	}
	return nil
}

// Raw returns a watcher-free, lock-free view of the underlying viper instance
// for callers that need a key this package has not adopted yet. Prefer adding a
// typed field above; this exists so internal/cli can read a key the day it
// needs one without waiting on this package.
func (c *Config) Raw(key string) any { return c.v.Get(key) }

// String reads an arbitrary key as a string, following the same precedence as
// the typed fields.
func (c *Config) String(key string) string { return c.v.GetString(key) }

// Int reads an arbitrary key as an int, following the same precedence as the
// typed fields.
func (c *Config) Int(key string) int { return c.v.GetInt(key) }

func pickStr(v, def string) string {
	if v == "" {
		return def
	}
	return v
}

func pickInt(v, def int) int {
	if v == 0 {
		return def
	}
	return v
}

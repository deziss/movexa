package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func writeConfig(t *testing.T, dir, body string) string {
	t.Helper()
	p := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestPrecedence(t *testing.T) {
	// The whole point of the package: one answer to "what is this set to, and
	// why". Each case states which layer is expected to win.
	const fileBody = `
db_url: postgres://from/file
api_addr: ":9999"
log_level: warn
worker_concurrency: 16
tenant: from-file
`

	t.Run("defaults when nothing else", func(t *testing.T) {
		c, err := Load(Options{EnvPrefix: "MOVEXA_CFGTEST_NONE", Dir: t.TempDir()})
		if err != nil {
			t.Fatal(err)
		}
		if c.DBURL != DefaultDBURL {
			t.Errorf("DBURL = %q, want the default", c.DBURL)
		}
		if c.APIAddr != DefaultAPIAddr || c.LogLevel != DefaultLogLevel || c.LogFormat != DefaultLogFormat {
			t.Errorf("defaults not applied: %+v", c)
		}
		if c.WorkerConcurrency != DefaultWorkerConcurrency {
			t.Errorf("WorkerConcurrency = %d, want %d", c.WorkerConcurrency, DefaultWorkerConcurrency)
		}
		if c.File != "" {
			t.Errorf("File = %q, want empty when no config file was found", c.File)
		}
	})

	t.Run("a searched-for file that is absent is not an error", func(t *testing.T) {
		c, err := Load(Options{EnvPrefix: "MOVEXA_CFGTEST_NONE", Dir: t.TempDir()})
		if err != nil {
			t.Fatalf("a missing file on the default search path must fall through to env+defaults, got %v", err)
		}
		if c.DBURL != DefaultDBURL {
			t.Errorf("DBURL = %q, want the default", c.DBURL)
		}
	})

	t.Run("env beats file", func(t *testing.T) {
		dir := t.TempDir()
		p := writeConfig(t, dir, fileBody)
		t.Setenv("MOVEXA_CFGTEST_API_ADDR", ":1234")
		c, err := Load(Options{EnvPrefix: "MOVEXA_CFGTEST", Path: p, Dir: dir})
		if err != nil {
			t.Fatal(err)
		}
		if c.APIAddr != ":1234" {
			t.Errorf("APIAddr = %q, want the env value", c.APIAddr)
		}
		if c.DBURL != "postgres://from/file" {
			t.Errorf("DBURL = %q, want the file value", c.DBURL)
		}
	})

	t.Run("file beats defaults for every adopted key", func(t *testing.T) {
		p := writeConfig(t, t.TempDir(), fileBody)
		c, err := Load(Options{EnvPrefix: "MOVEXA_CFGTEST_NONE", Path: p})
		if err != nil {
			t.Fatal(err)
		}
		if c.File != p {
			t.Errorf("File = %q, want %q so 'why is this set' is answerable", c.File, p)
		}
		for _, tc := range []struct{ name, got, want string }{
			{"DBURL", c.DBURL, "postgres://from/file"},
			{"APIAddr", c.APIAddr, ":9999"},
			{"LogLevel", c.LogLevel, "warn"},
			{"Tenant", c.Tenant, "from-file"},
			{"LogFormat", c.LogFormat, DefaultLogFormat}, // not in the file, so defaulted
		} {
			if tc.got != tc.want {
				t.Errorf("%s = %q, want %q", tc.name, tc.got, tc.want)
			}
		}
		if c.WorkerConcurrency != 16 {
			t.Errorf("WorkerConcurrency = %d, want 16", c.WorkerConcurrency)
		}
	})
}

// TestExplicitPathMustExist pins the documented asymmetry: a config file in the
// default search location may be absent, but asking for one by name and having it
// silently not load is exactly the misconfiguration worth failing on.
func TestExplicitPathMustExist(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "nope.yaml")
	if _, err := Load(Options{EnvPrefix: "MOVEXA_CFGTEST_NONE", Path: missing}); err == nil {
		t.Fatal("an explicitly named missing config file must be an error")
	}
}

func TestUnparseableFileIsAnError(t *testing.T) {
	p := writeConfig(t, t.TempDir(), "db_url: [this, is, not, a, scalar\n\tbroken: [")
	if _, err := Load(Options{EnvPrefix: "MOVEXA_CFGTEST_NONE", Path: p}); err == nil {
		t.Fatal("a malformed config file must be an error, not silently ignored")
	}
}

// TestWorkerConcurrencyMustBePositive pins why this one key is not read with
// GetString/GetInt blindly: "four" would become 0, and a zero-concurrency worker
// silently claims nothing forever.
func TestWorkerConcurrencyMustBePositive(t *testing.T) {
	for _, body := range []string{"worker_concurrency: 0\n", "worker_concurrency: -3\n", "worker_concurrency: four\n"} {
		p := writeConfig(t, t.TempDir(), body)
		_, err := Load(Options{EnvPrefix: "MOVEXA_CFGTEST_NONE", Path: p})
		if err == nil {
			t.Fatalf("config %q must be rejected", strings.TrimSpace(body))
		}
		if !strings.Contains(err.Error(), KeyWorkerConcurrency) {
			t.Errorf("error should name the offending key: %v", err)
		}
	}
}

// TestNoDefaultForOptionalURLs pins that empty stays empty for the settings
// where emptiness is a meaningful state the engine checks for, not something to
// paper over with a plausible-looking value.
func TestNoDefaultForOptionalURLs(t *testing.T) {
	c, err := Load(Options{EnvPrefix: "MOVEXA_CFGTEST_NONE", Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	if c.NATSURL != "" {
		t.Errorf("NATSURL = %q, want empty (empty means 'no bus')", c.NATSURL)
	}
	if c.WebhookURL != "" || c.WebhookSecret != "" {
		t.Error("webhook settings must default to empty (empty means 'no notifications')")
	}
}

// TestExistingEnvVarNamesAreAdoptedVerbatim guards the migration hazard AGENTS.md
// cares about: docker-compose.yml, CI jobs and .env.local were written by other
// people on other schedules, and renaming a working env var means it silently
// stops being read.
func TestExistingEnvVarNamesAreAdoptedVerbatim(t *testing.T) {
	tests := []struct {
		envName string
		field   func(*Config) string
	}{
		{"MOVEXA_DB_URL", func(c *Config) string { return c.DBURL }},
		{"MOVEXA_NATS_URL", func(c *Config) string { return c.NATSURL }},
		{"MOVEXA_WEBHOOK_URL", func(c *Config) string { return c.WebhookURL }},
		{"MOVEXA_DEFAULT_TENANT_NAME", func(c *Config) string { return c.DefaultTenant }},
	}
	for _, tt := range tests {
		t.Run(tt.envName, func(t *testing.T) {
			t.Setenv(tt.envName, "sentinel-value")
			c, err := Load(Options{Dir: t.TempDir()}) // default MOVEXA prefix
			if err != nil {
				t.Fatal(err)
			}
			if got := tt.field(c); got != "sentinel-value" {
				t.Errorf("%s not honoured: field = %q", tt.envName, got)
			}
		})
	}
}

// TestOptionsDefaultsOverrideOnlyWhatIsSet keeps Options.Defaults usable as a
// partial override.
func TestOptionsDefaultsOverrideOnlyWhatIsSet(t *testing.T) {
	c, err := Load(Options{
		EnvPrefix: "MOVEXA_CFGTEST_NONE",
		Dir:       t.TempDir(),
		Defaults:  Config{APIAddr: ":1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if c.APIAddr != ":1" {
		t.Errorf("APIAddr = %q, want the override", c.APIAddr)
	}
	if c.LogLevel != DefaultLogLevel {
		t.Errorf("LogLevel = %q, want the package default to survive the partial override", c.LogLevel)
	}
}

func TestDefaultPathsAndFileForDir(t *testing.T) {
	if got := FileForDir("/x"); got != filepath.Join("/x", "config.yaml") {
		t.Errorf("FileForDir = %q", got)
	}
	// A resolvable home yields the two documented locations, XDG-style first, so
	// the file `movexa config init` writes is found by default.
	if paths := DefaultPaths(); len(paths) == 2 {
		if !strings.Contains(paths[0], filepath.Join(".config", "movexa")) {
			t.Errorf("first search path = %q, want the $HOME/.config/movexa location", paths[0])
		}
		if !strings.HasSuffix(paths[1], ".movexa") {
			t.Errorf("second search path = %q, want the $HOME/.movexa dot-directory", paths[1])
		}
	}
}

// TestRawAndStringCoverUnadoptedKeys documents the escape hatch: a command that
// needs a setting this package hasn't typed yet reads it with the same
// precedence rather than re-implementing env/file lookups.
func TestRawAndStringCoverUnadoptedKeys(t *testing.T) {
	p := writeConfig(t, t.TempDir(), "some_future_key: hello\n")
	c, err := Load(Options{EnvPrefix: "MOVEXA_CFGTEST_NONE", Path: p})
	if err != nil {
		t.Fatal(err)
	}
	if got := c.String("some_future_key"); got != "hello" {
		t.Errorf("String = %q", got)
	}
	if got := c.Raw("some_future_key"); got != "hello" {
		t.Errorf("Raw = %v", got)
	}
}

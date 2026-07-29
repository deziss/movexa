package cli

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/spf13/cobra"
)

// configuredKeys are the only keys root.go's bindConfig actually reads back
// out of the config file today (db_url, nats_url — see root.go). `config
// set` is intentionally scoped to these rather than accepting arbitrary
// keys into a file nothing reads yet.
var configuredKeys = map[string]bool{"db_url": true, "nats_url": true}

func newConfigCmd(g *Globals) *cobra.Command {
	cmd := &cobra.Command{Use: "config", Short: "Manage movexa's local config file (~/.config/movexa/config.yaml)"}
	cmd.AddCommand(
		&cobra.Command{Use: "init", Args: cobra.NoArgs, RunE: func(cmd *cobra.Command, _ []string) error { return runConfigInit(cmd) }},
		&cobra.Command{Use: "show", Args: cobra.NoArgs, RunE: func(cmd *cobra.Command, _ []string) error { return runConfigShow(cmd) }},
		&cobra.Command{Use: "set <key> <value>", Args: cobra.ExactArgs(2), RunE: func(cmd *cobra.Command, args []string) error {
			return runConfigSet(cmd, args[0], args[1])
		}},
	)
	return cmd
}

func configPath() (string, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return "", fmt.Errorf("resolve home directory: %w", err)
	}
	return filepath.Join(home, ".config", "movexa", "config.yaml"), nil
}

func runConfigInit(cmd *cobra.Command) error {
	path, err := configPath()
	if err != nil {
		return err
	}
	if _, err := os.Stat(path); err == nil {
		fmt.Fprintf(cmd.OutOrStdout(), "%s already exists — leaving it as is\n", path)
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return fmt.Errorf("create config directory: %w", err)
	}
	const template = `# movexa config — flags and MOVEXA_* env vars override these; see AGENTS.md.
# db_url: postgres://movexa:movexa@localhost:5432/movexa_db?sslmode=disable
# nats_url: nats://localhost:4222
`
	if err := os.WriteFile(path, []byte(template), 0o644); err != nil {
		return fmt.Errorf("write %s: %w", path, err)
	}
	fmt.Fprintf(cmd.OutOrStdout(), "wrote %s\n", path)
	return nil
}

func runConfigShow(cmd *cobra.Command) error {
	path, err := configPath()
	if err != nil {
		return err
	}
	content, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			fmt.Fprintf(cmd.OutOrStdout(), "no config file at %s (run `movexa config init`)\n", path)
			return nil
		}
		return err
	}
	fmt.Fprint(cmd.OutOrStdout(), string(content))
	return nil
}

var configLineRe = regexp.MustCompile(`(?m)^([A-Za-z_][A-Za-z0-9_]*):.*$`)

func runConfigSet(cmd *cobra.Command, key, value string) error {
	if !configuredKeys[key] {
		return fmt.Errorf("unrecognized key %q — supported keys: db_url, nats_url", key)
	}
	path, err := configPath()
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return fmt.Errorf("create config directory: %w", err)
	}
	content, err := os.ReadFile(path)
	if err != nil && !os.IsNotExist(err) {
		return err
	}

	newLine := fmt.Sprintf("%s: %s", key, value)
	lines := strings.Split(string(content), "\n")
	replaced := false
	for i, line := range lines {
		if m := configLineRe.FindStringSubmatch(line); m != nil && m[1] == key {
			lines[i] = newLine
			replaced = true
			break
		}
	}
	if !replaced {
		lines = append(lines, newLine)
	}
	if err := os.WriteFile(path, []byte(strings.TrimLeft(strings.Join(lines, "\n"), "\n")), 0o644); err != nil {
		return fmt.Errorf("write %s: %w", path, err)
	}
	fmt.Fprintf(cmd.OutOrStdout(), "set %s in %s\n", key, path)
	return nil
}

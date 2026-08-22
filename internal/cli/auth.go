// auth.go implements `movexa auth <provider> <config-name>` — the OAuth
// authorization path for Drive/Dropbox/OneDrive connectors (connectors/drive,
// connectors/dropbox, connectors/onedrive).
//
// # Why this shells out to the real rclone binary
//
// rclone's own OAuth machinery (lib/oauthutil.ConfigOAuth) is a resumable
// state machine tightly coupled to rclone's own interactive config wizard
// (fs.RegInfo/fs.ConfigIn/ConfigOut, backend-registry dispatch) — none of
// the actual listener/browser-open/code-exchange logic is exported
// standalone, so calling it as a library function isn't realistic without
// reimplementing a comparable amount of OAuth machinery from scratch. This
// shells out to `rclone authorize <provider>` as an arm's-length
// subprocess instead — the same pattern already established for
// transports/croc and transports/rsync — which gets a real, hardened OAuth
// flow (local listener, CSRF state, browser open, headless-paste-code
// fallback) for free, at the cost of requiring the rclone CLI binary on
// PATH (an optional dependency, same framing as rsync's).
//
// # Output format, confirmed against rclone's actual source
//
// rclone's fs/config/authorize.go (Authorize) prints the NOTICE-level
// "please go to this link"/"waiting for code" lines to STDERR (relayed
// live below so the user can see and follow them, headless or not — see
// the --auth-no-open-browser flag, always passed since movexa has no
// business trying to open a browser on whatever host it's running on),
// then on success prints to STDOUT exactly:
//
//	Paste the following into your remote machine --->
//	{"access_token":"...","token_type":"Bearer","refresh_token":"...","expiry":"..."}
//	<---End paste
//
// extractRcloneAuthorizeToken below parses exactly that structure.
package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os/exec"
	"strings"

	"github.com/spf13/cobra"
)

const (
	rcloneAuthorizeStartMarker = "Paste the following into your remote machine --->"
	rcloneAuthorizeEndMarker   = "<---End paste"
)

func newAuthCmd(g *Globals) *cobra.Command {
	return &cobra.Command{
		Use:   "auth <provider> <config-name>",
		Short: "Authorize an OAuth-based cloud connector (drive, dropbox, onedrive) via the real rclone CLI",
		Long: "Authorize an OAuth-based cloud connector by shelling out to `rclone authorize <provider>` " +
			"(an arm's-length subprocess, same pattern as transports/croc and transports/rsync) and saving " +
			"the resulting token into the named connector config's oauth_token column — see " +
			"`movexa connectors config add` to create that config first.",
		Args: cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			return runAuth(cmd, g, args[0], args[1])
		},
	}
}

func runAuth(cmd *cobra.Command, g *Globals, provider, configName string) error {
	ctx := ctxFor(cmd)

	rclonePath, err := exec.LookPath("rclone")
	if err != nil {
		return fmt.Errorf("movexa auth requires the rclone CLI binary on PATH (used as an arm's-length subprocess, same as transports/croc and transports/rsync — see this command's own doc comment): %w", err)
	}

	stdout, err := runRcloneAuthorize(ctx, rclonePath, provider, cmd.OutOrStdout(), cmd.ErrOrStderr())
	if err != nil {
		return err
	}
	token, err := extractRcloneAuthorizeToken(stdout)
	if err != nil {
		return err
	}

	s, sc, err := openStore(ctx, g)
	if err != nil {
		return err
	}
	defer s.Close()

	if _, err := s.SetConnectorConfigOAuthToken(ctx, sc, configName, []byte(token)); err != nil {
		return fmt.Errorf("save token to connector config %q (does it exist? see `movexa connectors config add %s --scheme %s ...`): %w", configName, configName, provider, err)
	}
	fmt.Fprintf(cmd.OutOrStdout(), "authorized %s; token saved to connector config %q\n", provider, configName)
	return nil
}

// runRcloneAuthorize runs `rclone authorize <provider> --auth-no-open-browser`,
// relaying its live stderr (the "please open this link"/"waiting for code"
// NOTICE lines) and stdout (the final paste-marker block) straight through
// to the caller's own streams — the same way a user running rclone directly
// would see them — while also capturing stdout for extractRcloneAuthorizeToken.
func runRcloneAuthorize(ctx context.Context, rclonePath, provider string, stdoutRelay, stderrRelay io.Writer) (string, error) {
	var captured bytes.Buffer
	c := exec.CommandContext(ctx, rclonePath, "authorize", provider, "--auth-no-open-browser")
	c.Stdout = io.MultiWriter(&captured, stdoutRelay)
	c.Stderr = stderrRelay
	if err := c.Run(); err != nil {
		return "", fmt.Errorf("rclone authorize %s: %w", provider, err)
	}
	return captured.String(), nil
}

// extractRcloneAuthorizeToken parses the token JSON out of rclone
// authorize's paste-marker block — see this file's package doc comment for
// the exact confirmed format.
func extractRcloneAuthorizeToken(output string) (string, error) {
	start := strings.Index(output, rcloneAuthorizeStartMarker)
	if start == -1 {
		return "", fmt.Errorf("rclone authorize: output did not contain the expected %q marker — did the flow complete?", rcloneAuthorizeStartMarker)
	}
	rest := output[start+len(rcloneAuthorizeStartMarker):]
	end := strings.Index(rest, rcloneAuthorizeEndMarker)
	if end == -1 {
		return "", fmt.Errorf("rclone authorize: output did not contain the expected %q marker", rcloneAuthorizeEndMarker)
	}
	token := strings.TrimSpace(rest[:end])
	var probe map[string]any
	if err := json.Unmarshal([]byte(token), &probe); err != nil {
		return "", fmt.Errorf("rclone authorize: text between paste markers is not valid JSON: %w", err)
	}
	return token, nil
}

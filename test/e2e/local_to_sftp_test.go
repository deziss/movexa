//go:build e2e

package e2e

import (
	"bytes"
	"context"
	"crypto/rand"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

// sftpDialAddr matches the MOVEXA_SFTP_* env convention connectors/sftp
// documents, defaulting to the movexa-dev-sshd dev container (see
// docker-compose.yml's sshd service).
func sftpDialAddr() string {
	host := envOrDefault("MOVEXA_SFTP_HOST", "localhost")
	port := envOrDefault("MOVEXA_SFTP_PORT", "55922")
	return net.JoinHostPort(host, port)
}

func envOrDefault(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}

func requireSFTP(t *testing.T, addr string) {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, 3*time.Second)
	if err != nil {
		t.Skipf("no reachable sshd at %s: %v", addr, err)
	}
	conn.Close()
}

// TestLocalToSFTPTransferAndVerify is the Phase 1 milestone proof for the
// sftp:// connector: local -> sftp -> re-download -> compare, plus a
// checksum-level VerifyRun via `movexa verify`, all through the real CLI
// (not calling internal/engine directly) — the same "3 connectors move data
// with resume+verify = Phase 1 done" gate the local and S3 connectors
// already passed. It deliberately does not repeat TestKill9Resume's
// fault-injection here: that guarantee is connector-agnostic (proven once,
// against local, in kill9_test.go) and re-running it per connector would
// only prove disk speed, not anything sftp-specific. What IS sftp-specific
// — real password auth over a real SSH connection, remote positional
// writes, remote rename-based commit — is exactly what this test exercises.
func TestLocalToSFTPTransferAndVerify(t *testing.T) {
	ctx := context.Background()
	dbURL := testDBURL()
	requireDB(t, ctx, dbURL)
	addr := sftpDialAddr()
	requireSFTP(t, addr)

	srcRoot := t.TempDir()
	const size = 12 << 20 // 12MiB: crosses the chunk threshold, several round trips over SSH.
	content := make([]byte, size)
	if _, err := rand.Read(content); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(srcRoot, "payload.bin"), content, 0o644); err != nil {
		t.Fatal(err)
	}

	user := envOrDefault("MOVEXA_SFTP_USER", "backup")
	// This test's own remote root, namespaced by pid+time so repeated runs
	// never collide with a prior run's leftover remote state — the remote
	// side has no t.TempDir()-style automatic cleanup.
	remoteRoot := fmt.Sprintf("/config/e2e-local-to-sftp-%d-%d", os.Getpid(), time.Now().UnixNano())
	destURI := fmt.Sprintf("sftp://%s@%s%s", user, addr, remoteRoot)

	specPath := filepath.Join(t.TempDir(), "job.yaml")
	specYAML := fmt.Sprintf(
		"version: \"1\"\nname: local-to-sftp-e2e\nsource: { uri: %q }\ndest: { uri: %q }\nmode: oneshot\nverify: { mode: checksum }\n",
		"file://"+srcRoot, destURI)
	if err := os.WriteFile(specPath, []byte(specYAML), 0o644); err != nil {
		t.Fatal(err)
	}

	env := append(os.Environ(),
		"MOVEXA_DB_URL="+dbURL,
		"MOVEXA_SFTP_PASSWORD="+envOrDefault("MOVEXA_SFTP_PASSWORD", "pw"),
		"MOVEXA_SFTP_KNOWN_HOSTS_TOFU=true",
		"MOVEXA_SFTP_KNOWN_HOSTS="+filepath.Join(t.TempDir(), "known_hosts"),
	)

	runCmd := exec.Command(movexaBin, "run", specPath)
	runCmd.Env = env
	out, err := runCmd.CombinedOutput()
	if err != nil {
		t.Fatalf("movexa run (local -> sftp) failed: %v\n%s", err, out)
	}
	if !bytes.Contains(out, []byte("transfer complete")) {
		t.Fatalf("expected \"transfer complete\" in output, got:\n%s", out)
	}
	if !bytes.Contains(out, []byte("0 failed")) {
		t.Fatalf("expected verify to report 0 failed, got:\n%s", out)
	}

	// Independently re-download via a second job (sftp -> local) rather than
	// trusting the first run's own verify — proves the bytes are genuinely
	// retrievable from the remote side, not just that Transfer believed they
	// were written.
	dstRoot := t.TempDir()
	backSpecPath := filepath.Join(t.TempDir(), "job-back.yaml")
	backSpecYAML := fmt.Sprintf(
		"version: \"1\"\nname: sftp-to-local-e2e\nsource: { uri: %q }\ndest: { uri: %q }\nmode: oneshot\nverify: { mode: none }\n",
		destURI, "file://"+dstRoot)
	if err := os.WriteFile(backSpecPath, []byte(backSpecYAML), 0o644); err != nil {
		t.Fatal(err)
	}
	backCmd := exec.Command(movexaBin, "run", backSpecPath)
	backCmd.Env = env
	if out, err := backCmd.CombinedOutput(); err != nil {
		t.Fatalf("movexa run (sftp -> local, re-download) failed: %v\n%s", err, out)
	}

	got, err := os.ReadFile(filepath.Join(dstRoot, "payload.bin"))
	if err != nil {
		t.Fatalf("read re-downloaded payload: %v", err)
	}
	if !bytes.Equal(got, content) {
		t.Fatal("re-downloaded content from sftp does not match the original source byte-for-byte")
	}
}

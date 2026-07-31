// Black-box test of the local connector + sftp connector + rsync transport
// working together against a real dev sshd container — see rsync.go's
// package doc comment for why this transport requires exactly one real
// local path and one genuinely key-authenticated sftp session, and why it's
// never auto-selected (only reachable via an explicit job-spec pin, which
// this test exercises directly at the transport level rather than through
// the full engine/selector).
package rsync_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/deziss/movexa/connectors/local"
	sftpconn "github.com/deziss/movexa/connectors/sftp"
	"github.com/deziss/movexa/pkg/connector"
	"github.com/deziss/movexa/pkg/transport"
	_ "github.com/deziss/movexa/transports/rsync"
)

func requireRsyncBinary(t *testing.T) {
	t.Helper()
	if _, err := exec.LookPath("rsync"); err != nil {
		t.Skip("rsync binary not found on PATH — skipping")
	}
}

func transporter(t *testing.T) transport.Transport {
	t.Helper()
	tr := transport.Get("rsync")
	if tr == nil {
		t.Fatal(`transport "rsync" is not registered — blank import missing?`)
	}
	return tr
}

func openLocalSession(t *testing.T, root string) connector.Session {
	t.Helper()
	c := local.New()
	sess, err := c.Open(context.Background(), connector.Endpoint{Scheme: "file", Path: root})
	if err != nil {
		t.Fatalf("Open(%s): %v", root, err)
	}
	t.Cleanup(func() { sess.Close() })
	return sess
}

// openKeyAuthSFTPSession dials the dev sshd container using a PRIVATE KEY
// (not the password auth connectors/sftp's own tests use) — real key-based
// auth is exactly what connector.RsyncTarget requires (see its doc comment)
// and what a password-authenticated session deliberately does NOT provide.
// Skips gracefully if the container, key, or authorized_keys entry isn't
// set up for this — see docs/CONNECTOR_GUIDE.md's dev-container conventions.
//
// Real rsync-over-ssh needs the `rsync` BINARY on both ends, not just this
// process's PATH: the movexa-dev-sshd container (a bare linuxserver/
// openssh-server Alpine image) doesn't ship one by default — install it
// once per container instance with `docker exec movexa-dev-sshd apk add
// --no-cache rsync` before running TestLocalToSFTPAndBackViaRealRsync, or
// it fails with rsync's own "protocol data stream" error (code 12), not a
// clean skip, since there's no cheap way to probe the REMOTE side's binary
// ahead of time from here.
func openKeyAuthSFTPSession(t *testing.T, root string) connector.Session {
	t.Helper()
	host := envOr("MOVEXA_SFTP_HOST", "localhost")
	port := envOr("MOVEXA_SFTP_PORT", "55922")
	user := envOr("MOVEXA_SFTP_USER", "backup")
	keyPath := os.Getenv("MOVEXA_TEST_SFTP_PRIVATE_KEY_FILE")
	if keyPath == "" {
		t.Skip("MOVEXA_TEST_SFTP_PRIVATE_KEY_FILE not set — skipping (see transports/rsync's test setup notes: needs a key already added to the dev sshd container's authorized_keys)")
	}
	keyPEM, err := os.ReadFile(keyPath)
	if err != nil {
		t.Skipf("read %s: %v", keyPath, err)
	}

	os.Setenv("MOVEXA_SFTP_KNOWN_HOSTS_TOFU", "true")
	os.Setenv("MOVEXA_SFTP_KNOWN_HOSTS", filepath.Join(t.TempDir(), "known_hosts"))

	ep := connector.Endpoint{
		Scheme: "sftp",
		Host:   user + "@" + host + ":" + port,
		Path:   root,
		Params: map[string]string{"private_key": string(keyPEM)},
	}
	c := sftpconn.New()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	sess, err := c.Open(ctx, ep)
	if err != nil {
		t.Skipf("no reachable dev sshd (key auth) at %s@%s:%s: %v", user, host, port, err)
	}
	t.Cleanup(func() { sess.Close() })
	return sess
}

func envOr(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}

type recordingSink struct {
	mu     sync.Mutex
	chunks []transport.Chunk
}

func (r *recordingSink) CommitChunk(_ context.Context, c transport.Chunk) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.chunks = append(r.chunks, c)
	return nil
}

func (r *recordingSink) SetUploadID(context.Context, string) error { return nil }

func TestNameAndFit(t *testing.T) {
	tr := transporter(t)
	if got := tr.Name(); got != "rsync" {
		t.Fatalf("Name() = %q, want %q", got, "rsync")
	}
	// Fit is always 0 — rsync is reachable only via an explicit job-spec
	// pin, never automatic selection. See rsync.go's package doc comment.
	if got := tr.Fit(transport.Profile{
		Src: connector.Caps{PreservePerms: true}, Dst: connector.Caps{PreservePerms: true},
		Net: transport.NetworkProfile{Class: transport.NetLAN},
	}); got != 0 {
		t.Fatalf("Fit(POSIX-both-ends-LAN) = %d, want 0 (rsync must never be auto-selected)", got)
	}
}

func TestTransferRejectsTwoLocalEndpoints(t *testing.T) {
	requireRsyncBinary(t)
	srcRoot, dstRoot := t.TempDir(), t.TempDir()
	mustWrite(t, filepath.Join(srcRoot, "a.txt"), []byte("x"))
	src := openLocalSession(t, srcRoot)
	dst := openLocalSession(t, dstRoot)

	obj, err := src.Stat(context.Background(), "a.txt")
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}
	tr := transporter(t)
	_, err = tr.Transfer(context.Background(), transport.Task{Src: src, Dst: dst, SrcObj: obj, DstKey: "a.txt"}, nil, nil)
	if err == nil {
		t.Fatal("Transfer(local, local) = nil error, want an error (rsync requires exactly one local + one remote endpoint)")
	}
}

// TestLocalToSFTPAndBackViaRealRsync is the real end-to-end proof: a local
// file transferred to the dev sshd container and back via the actual
// `rsync` binary over real key-authenticated ssh, with BLAKE3 content
// verification on both hops. Requires MOVEXA_TEST_SFTP_PRIVATE_KEY_FILE to
// point at a private key already present in the container's
// authorized_keys — see openKeyAuthSFTPSession's doc comment.
func TestLocalToSFTPAndBackViaRealRsync(t *testing.T) {
	requireRsyncBinary(t)

	localRoot := t.TempDir()
	content := make([]byte, 256<<10) // 256KiB — enough to cross a few progress repaints.
	if _, err := rand.Read(content); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(localRoot, "payload.bin"), content, 0o644); err != nil {
		t.Fatal(err)
	}

	remoteRoot := fmt.Sprintf("/config/movexa-rsync-test-%d", time.Now().UnixNano())
	localSess := openLocalSession(t, localRoot)
	sftpSess := openKeyAuthSFTPSession(t, remoteRoot)

	tr := transporter(t)

	// Hop 1: local -> sftp.
	obj, err := localSess.Stat(context.Background(), "payload.bin")
	if err != nil {
		t.Fatalf("Stat local: %v", err)
	}
	sink1 := &recordingSink{}
	prog1 := make(chan transport.Progress, 64)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	result1, err := tr.Transfer(ctx, transport.Task{Src: localSess, Dst: sftpSess, SrcObj: obj, DstKey: "payload.bin"}, sink1, prog1)
	close(prog1)
	if err != nil {
		t.Fatalf("Transfer(local -> sftp): %v", err)
	}
	if result1.Bytes != int64(len(content)) {
		t.Fatalf("hop1 Bytes = %d, want %d", result1.Bytes, len(content))
	}

	// Hop 2: sftp -> local (a fresh local destination), proving the bytes
	// really landed on the remote side, not just that Transfer believed so.
	backRoot := t.TempDir()
	backSess := openLocalSession(t, backRoot)
	remoteObj, err := sftpSess.Stat(context.Background(), "payload.bin")
	if err != nil {
		t.Fatalf("Stat remote: %v", err)
	}
	sink2 := &recordingSink{}
	result2, err := tr.Transfer(ctx, transport.Task{Src: sftpSess, Dst: backSess, SrcObj: remoteObj, DstKey: "payload.bin"}, sink2, nil)
	if err != nil {
		t.Fatalf("Transfer(sftp -> local): %v", err)
	}
	if result2.Bytes != int64(len(content)) {
		t.Fatalf("hop2 Bytes = %d, want %d", result2.Bytes, len(content))
	}

	got, err := os.ReadFile(filepath.Join(backRoot, "payload.bin"))
	if err != nil {
		t.Fatalf("read final local file: %v", err)
	}
	if !bytes.Equal(got, content) {
		t.Fatal("round-tripped content (local -> sftp -> local, via real rsync) does not match source byte-for-byte")
	}
	if len(sink1.chunks) == 0 || len(sink2.chunks) == 0 {
		t.Fatal("expected at least one checkpointed chunk per hop")
	}
}

func mustWrite(t *testing.T, path string, content []byte) {
	t.Helper()
	if err := os.WriteFile(path, content, 0o644); err != nil {
		t.Fatal(err)
	}
}

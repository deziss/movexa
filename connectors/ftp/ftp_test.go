package ftp_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"os"
	"testing"
	"time"

	ftpconn "github.com/deziss/movexa/connectors/ftp"
	"github.com/deziss/movexa/pkg/connector"
)

// testSession dials the dev FTP container (see docker-compose.yml's ftp
// service / movexa-dev-ftp) using the same MOVEXA_FTP_* convention
// documented on the package, skipping entirely if it isn't reachable — same
// pattern every other connector's tests use.
func testSession(t *testing.T) connector.Session {
	t.Helper()
	root := fmt.Sprintf("%s-%d-%d", t.Name(), os.Getpid(), time.Now().UnixNano())
	return dialSession(t, root)
}

// dialSession opens a session rooted at a caller-chosen path — used
// directly (not via testSession) when a test needs a SECOND, independent
// connection into the SAME root: one ftp.ServerConn can only do one thing
// at a time (see ftp.go's package doc comment), so a session with an open
// Writer holds its own mutex for the Writer's whole lifetime — checking
// "what does this look like from the outside" while a Writer is open needs
// a genuinely separate connection, exactly like a real resume worker
// reconnecting fresh rather than reusing a crashed process's session.
func dialSession(t *testing.T, root string) connector.Session {
	t.Helper()
	host := envOr("MOVEXA_FTP_HOST", "localhost")
	port := envOr("MOVEXA_FTP_PORT", "52121")

	c := ftpconn.NewFTP()
	ep := connector.Endpoint{
		Scheme: "ftp",
		Host:   host + ":" + port,
		Path:   root,
		Params: map[string]string{
			"user":     envOr("MOVEXA_FTP_USER", "backup"),
			"password": envOr("MOVEXA_FTP_PASSWORD", "pw"),
		},
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	sess, err := c.Open(ctx, ep)
	if err != nil {
		t.Skipf("no reachable dev FTP at %s: %v", host+":"+port, err)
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

func TestWriteReadStatRoundTrip(t *testing.T) {
	sess := testSession(t)
	ctx := context.Background()

	content := make([]byte, 256<<10)
	if _, err := rand.Read(content); err != nil {
		t.Fatal(err)
	}

	w, err := sess.NewWriter(ctx, "roundtrip.bin", 0, int64(len(content)), connector.Object{})
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	if _, err := w.Write(content); err != nil {
		t.Fatalf("Write: %v", err)
	}
	obj, err := w.Commit(ctx)
	if err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if obj.Size != int64(len(content)) {
		t.Fatalf("committed object size = %d, want %d", obj.Size, len(content))
	}

	stat, err := sess.Stat(ctx, "roundtrip.bin")
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}
	if stat.Size != int64(len(content)) {
		t.Fatalf("Stat size = %d, want %d", stat.Size, len(content))
	}

	r, err := sess.NewReader(ctx, "roundtrip.bin", 0, 0)
	if err != nil {
		t.Fatalf("NewReader: %v", err)
	}
	defer r.Close()
	got, err := io.ReadAll(r)
	if err != nil {
		t.Fatalf("read all: %v", err)
	}
	if !bytes.Equal(got, content) {
		t.Fatal("round-tripped content does not match what was written")
	}
}

func TestRangedReadReturnsRequestedWindow(t *testing.T) {
	sess := testSession(t)
	ctx := context.Background()
	content := []byte("0123456789abcdefghij")

	w, err := sess.NewWriter(ctx, "ranged.bin", 0, int64(len(content)), connector.Object{})
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	if _, err := w.Write(content); err != nil {
		t.Fatalf("Write: %v", err)
	}
	if _, err := w.Commit(ctx); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	r, err := sess.NewReader(ctx, "ranged.bin", 5, 3)
	if err != nil {
		t.Fatalf("NewReader: %v", err)
	}
	defer r.Close()
	got, err := io.ReadAll(r)
	if err != nil {
		t.Fatalf("read range: %v", err)
	}
	if string(got) != "567" {
		t.Fatalf("ranged read = %q, want %q", got, "567")
	}
}

// TestPartialReaderSeesStagedNotYetCommittedBytes proves the resume
// reconciliation mechanism this connector exists to support — see
// docs/adr/0002-dest-as-source-of-truth-resume.md and connectors/local's
// identical mechanism, made possible here by RetrFrom's native FTP REST
// offset support.
func TestPartialReaderSeesStagedNotYetCommittedBytes(t *testing.T) {
	root := fmt.Sprintf("%s-%d-%d", t.Name(), os.Getpid(), time.Now().UnixNano())
	sess := dialSession(t, root)
	ctx := context.Background()

	content := []byte("staged but not yet committed")
	w, err := sess.NewWriter(ctx, "staged.bin", 0, int64(len(content)), connector.Object{})
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	if _, err := w.Write(content); err != nil {
		t.Fatalf("Write: %v", err)
	}

	// A second, independent connection into the SAME root — see
	// dialSession's doc comment on why this can't reuse sess while its
	// Writer is still open.
	checker := dialSession(t, root)
	pr, ok := checker.(connector.PartialReader)
	if !ok {
		t.Fatal("ftp session does not implement connector.PartialReader")
	}

	if _, err := checker.Stat(ctx, "staged.bin"); !errors.Is(err, connector.ErrNotFound) {
		t.Fatalf("Stat before Commit = %v, want ErrNotFound", err)
	}

	partialObj, err := pr.StatPartial(ctx, "staged.bin")
	if err != nil {
		t.Fatalf("StatPartial: %v", err)
	}
	if partialObj.Size != int64(len(content)) {
		t.Fatalf("StatPartial size = %d, want %d", partialObj.Size, len(content))
	}

	if _, err := w.Commit(ctx); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	final, err := sess.Stat(ctx, "staged.bin")
	if err != nil {
		t.Fatalf("Stat after Commit: %v", err)
	}
	if final.Size != int64(len(content)) {
		t.Fatalf("final Stat size = %d, want %d", final.Size, len(content))
	}
}

// TestNestedWriteCreatesMissingParents pins the plan.go contract that
// directory entries never get their own PlanItem: for a source whose only
// entry is a/b/c.txt, the destination connector itself has to create BOTH
// a/ and a/b/. FTP's MKD creates one directory per call (RFC 959), so
// NewWriter needs MkdirAll semantics — and must report a failure to create
// them instead of discarding it and letting STOR fail later.
func TestNestedWriteCreatesMissingParents(t *testing.T) {
	sess := testSession(t)
	ctx := context.Background()

	content := []byte("nested")
	w, err := sess.NewWriter(ctx, "a/b/c.txt", 0, int64(len(content)), connector.Object{})
	if err != nil {
		t.Fatalf("NewWriter(a/b/c.txt): %v", err)
	}
	if _, err := w.Write(content); err != nil {
		t.Fatalf("Write: %v", err)
	}
	if _, err := w.Commit(ctx); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	stat, err := sess.Stat(ctx, "a/b/c.txt")
	if err != nil {
		t.Fatalf("Stat(a/b/c.txt): %v", err)
	}
	if stat.Size != int64(len(content)) {
		t.Fatalf("Stat size = %d, want %d", stat.Size, len(content))
	}
}

// TestMkdirOnExistingDirectorySucceeds covers the direction the old code got
// backwards. vsftpd — docker-compose.yml's ftp service — answers MKD on an
// EXISTING directory with `550 Create directory operation failed.`, and 550
// is StatusFileUnavailable, i.e. exactly what the old isNotExist() matched,
// so the benign case was the one that propagated an error. Mkdir must be
// idempotent, and must be MkdirAll-shaped for a nested key.
func TestMkdirOnExistingDirectorySucceeds(t *testing.T) {
	sess := testSession(t)
	ctx := context.Background()

	for _, key := range []string{"dir", "dir", "x/y/z", "x/y/z"} {
		if err := sess.Mkdir(ctx, key); err != nil {
			t.Fatalf("Mkdir(%s) = %v, want nil (creating it and re-creating it must both succeed)", key, err)
		}
	}
	obj, err := sess.Stat(ctx, "x/y/z")
	if err != nil {
		t.Fatalf("Stat(x/y/z): %v", err)
	}
	if obj.Kind != connector.KindDir {
		t.Fatalf("Stat(x/y/z).Kind = %v, want dir", obj.Kind)
	}
}

// TestMkdirOnBrokenConnectionDoesNotClaimSuccess covers the other direction:
// a failure that is NOT a *textproto.Error at all (a closed/reset control
// connection, an EOF, an i/o timeout) used to make the old
// `if err != nil && !isNotExist(err) { return nil }` report success for a
// directory it never created — the worst possible outcome, since the caller
// then writes into a directory that does not exist.
func TestMkdirOnBrokenConnectionDoesNotClaimSuccess(t *testing.T) {
	root := fmt.Sprintf("%s-%d-%d", t.Name(), os.Getpid(), time.Now().UnixNano())
	sess := dialSession(t, root)
	ctx := context.Background()

	// Tear the control connection down under it — the same shape as a server
	// closing the connection or a network drop mid-run.
	if err := sess.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := sess.Mkdir(ctx, "unreachable"); err == nil {
		t.Fatal("Mkdir over a closed control connection returned nil, claiming to have created a directory that cannot exist")
	}
}

func TestDeleteRemovesObject(t *testing.T) {
	sess := testSession(t)
	ctx := context.Background()
	del, ok := sess.(connector.Deleter)
	if !ok {
		t.Fatal("ftp session does not implement connector.Deleter")
	}

	w, err := sess.NewWriter(ctx, "todelete.bin", 0, 3, connector.Object{})
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	if _, err := w.Write([]byte("bye")); err != nil {
		t.Fatalf("Write: %v", err)
	}
	if _, err := w.Commit(ctx); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if err := del.Delete(ctx, "todelete.bin"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if _, err := sess.Stat(ctx, "todelete.bin"); !errors.Is(err, connector.ErrNotFound) {
		t.Fatalf("Stat after Delete = %v, want ErrNotFound", err)
	}
}

func TestDiscoverListsWrittenObjects(t *testing.T) {
	sess := testSession(t)
	ctx := context.Background()

	for _, key := range []string{"a.txt", "sub/b.txt"} {
		w, err := sess.NewWriter(ctx, key, 0, 1, connector.Object{})
		if err != nil {
			t.Fatalf("NewWriter(%s): %v", key, err)
		}
		if _, err := w.Write([]byte("x")); err != nil {
			t.Fatalf("Write(%s): %v", key, err)
		}
		if _, err := w.Commit(ctx); err != nil {
			t.Fatalf("Commit(%s): %v", key, err)
		}
	}

	found := map[string]bool{}
	for obj, err := range sess.Discover(ctx, connector.DiscoverOpts{Recursive: true}) {
		if err != nil {
			t.Fatalf("Discover: %v", err)
		}
		found[obj.Key] = true
	}
	for _, want := range []string{"a.txt", "sub", "sub/b.txt"} {
		if !found[want] {
			t.Fatalf("Discover did not report %q; got %v", want, found)
		}
	}
}

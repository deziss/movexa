package smb_test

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

	smbconn "github.com/deziss/movexa/connectors/smb"
	"github.com/deziss/movexa/pkg/connector"
)

// testSession dials the dev Samba container (see docker-compose.yml's smb
// service / movexa-dev-smb) using the same MOVEXA_SMB_* env convention
// documented on the package, skipping entirely if it isn't reachable — same
// pattern connectors/sftp's tests use for their dev sshd container.
func testSession(t *testing.T) connector.Session {
	t.Helper()
	host := envOr("MOVEXA_SMB_HOST", "localhost")
	port := envOr("MOVEXA_SMB_PORT", "55445")
	user := envOr("MOVEXA_SMB_USER", "backup")

	// Namespaced by pid+time so repeated test runs never collide with a
	// prior run's leftover remote state — there's no t.TempDir()-style
	// automatic cleanup on a real remote share.
	root := fmt.Sprintf("share/%s-%d-%d", t.Name(), os.Getpid(), time.Now().UnixNano())
	ep := connector.Endpoint{
		Scheme: "smb",
		Host:   host + ":" + port,
		Path:   root,
		Params: map[string]string{"user": user, "password": envOr("MOVEXA_SMB_PASSWORD", "pw")},
	}

	c := smbconn.New()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	sess, err := c.Open(ctx, ep)
	if err != nil {
		t.Skipf("no reachable dev Samba at %s (share %q): %v", host+":"+port, root, err)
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

	content := make([]byte, 512<<10)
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

func TestRandomWriterAllowsDisjointWrites(t *testing.T) {
	sess := testSession(t)
	ctx := context.Background()
	const size = 12
	w, err := sess.NewWriter(ctx, "random.bin", 0, size, connector.Object{})
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	rw, ok := w.(connector.RandomWriter)
	if !ok {
		t.Fatal("smb Writer does not implement connector.RandomWriter")
	}
	if _, err := rw.WriteAt([]byte("bbbb"), 4); err != nil {
		t.Fatalf("WriteAt(4): %v", err)
	}
	if _, err := rw.WriteAt([]byte("aaaa"), 0); err != nil {
		t.Fatalf("WriteAt(0): %v", err)
	}
	if _, err := rw.WriteAt([]byte("cccc"), 8); err != nil {
		t.Fatalf("WriteAt(8): %v", err)
	}
	if _, err := w.Commit(ctx); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	r, err := sess.NewReader(ctx, "random.bin", 0, 0)
	if err != nil {
		t.Fatalf("NewReader: %v", err)
	}
	defer r.Close()
	got, err := io.ReadAll(r)
	if err != nil {
		t.Fatalf("read all: %v", err)
	}
	if string(got) != "aaaabbbbcccc" {
		t.Fatalf("content = %q, want %q", got, "aaaabbbbcccc")
	}
}

// TestPartialReaderSeesStagedNotYetCommittedBytes proves the resume
// reconciliation mechanism this connector exists to support (see
// docs/adr/0002-dest-as-source-of-truth-resume.md and connectors/local's
// identical mechanism): a Writer's bytes are visible via StatPartial/
// NewPartialReader before Commit, and Stat (the committed view) does NOT
// yet see them.
func TestPartialReaderSeesStagedNotYetCommittedBytes(t *testing.T) {
	sess := testSession(t)
	ctx := context.Background()
	pr, ok := sess.(connector.PartialReader)
	if !ok {
		t.Fatal("smb session does not implement connector.PartialReader")
	}

	content := []byte("staged but not yet committed")
	w, err := sess.NewWriter(ctx, "staged.bin", 0, int64(len(content)), connector.Object{})
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	if _, err := w.Write(content); err != nil {
		t.Fatalf("Write: %v", err)
	}

	if _, err := sess.Stat(ctx, "staged.bin"); !errors.Is(err, connector.ErrNotFound) {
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

func TestDeleteRemovesObject(t *testing.T) {
	sess := testSession(t)
	ctx := context.Background()
	del, ok := sess.(connector.Deleter)
	if !ok {
		t.Fatal("smb session does not implement connector.Deleter")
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

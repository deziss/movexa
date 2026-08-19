package nfs_test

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

	nfsconn "github.com/deziss/movexa/connectors/nfs"
	"github.com/deziss/movexa/pkg/connector"
)

// testSession dials the dev NFS server (see docker-compose.yml's nfs
// service / a real nfs-server, per connectors/nfs's package doc comment on
// why a live server rather than a mock) using the same MOVEXA_NFS_*
// convention documented on the package, skipping entirely if it isn't
// reachable — same pattern every other connector's tests use.
func testSession(t *testing.T) connector.Session {
	t.Helper()
	host := envOr("MOVEXA_NFS_HOST", "localhost")
	export := envOr("MOVEXA_NFS_EXPORT", "/tmp/movexa-nfs-test")
	root := fmt.Sprintf("%s-%d-%d", t.Name(), os.Getpid(), time.Now().UnixNano())

	c := nfsconn.New()
	ep := connector.Endpoint{
		Scheme: "nfs",
		Host:   host,
		Path:   root,
		Params: map[string]string{"export": export},
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	sess, err := c.Open(ctx, ep)
	if err != nil {
		t.Skipf("no reachable dev NFS at %s (export %s): %v", host, export, err)
	}
	t.Cleanup(func() { sess.Close() })

	if err := sess.Mkdir(ctx, ""); err != nil {
		t.Skipf("could not create test root %s on export %s: %v", root, export, err)
	}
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
// identical mechanism.
func TestStagedBytesInvisibleBeforeCommit(t *testing.T) {
	sess := testSession(t)
	ctx := context.Background()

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

// TestShorterRetryOverStaleLongerPartialLeavesNoStaleTail is the regression
// test for the staging file never being sized: NewWriter deliberately does
// not truncate (a resumed attempt's already-written bytes must survive), so
// it MUST resize to the caller's total instead, exactly like
// connectors/local's f.Truncate(total). Without that, a killed worker's
// longer partial keeps its old length and a shorter retry commits a file
// whose tail is still the PREVIOUS version's bytes — with Commit returning
// nil and Stat reporting the stale, longer size.
func TestShorterRetryOverStaleLongerPartialLeavesNoStaleTail(t *testing.T) {
	sess := testSession(t)
	ctx := context.Background()

	// Run 1: stage a long object, then vanish without Commit or Abort —
	// the `.movexa-partial` staging file is left behind on the server,
	// exactly as a kill -9'd worker leaves it.
	stale := bytes.Repeat([]byte("A"), 64<<10)
	w1, err := sess.NewWriter(ctx, "resized.bin", 0, int64(len(stale)), connector.Object{})
	if err != nil {
		t.Fatalf("NewWriter (run 1): %v", err)
	}
	if _, err := w1.Write(stale); err != nil {
		t.Fatalf("Write (run 1): %v", err)
	}

	// Run 2: the same key is now a much shorter object upstream. The retry
	// re-opens the same staging file, writes the new (shorter) content at
	// offset 0, and commits.
	fresh := bytes.Repeat([]byte("B"), 1<<10)
	w2, err := sess.NewWriter(ctx, "resized.bin", 0, int64(len(fresh)), connector.Object{})
	if err != nil {
		t.Fatalf("NewWriter (run 2): %v", err)
	}
	if _, err := w2.Write(fresh); err != nil {
		t.Fatalf("Write (run 2): %v", err)
	}
	obj, err := w2.Commit(ctx)
	if err != nil {
		t.Fatalf("Commit (run 2): %v", err)
	}
	if obj.Size != int64(len(fresh)) {
		t.Fatalf("committed object size = %d, want %d (stale tail from the longer run 1 survived)", obj.Size, len(fresh))
	}

	stat, err := sess.Stat(ctx, "resized.bin")
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}
	if stat.Size != int64(len(fresh)) {
		t.Fatalf("Stat size = %d, want %d", stat.Size, len(fresh))
	}

	r, err := sess.NewReader(ctx, "resized.bin", 0, 0)
	if err != nil {
		t.Fatalf("NewReader: %v", err)
	}
	defer r.Close()
	got, err := io.ReadAll(r)
	if err != nil {
		t.Fatalf("read all: %v", err)
	}
	if !bytes.Equal(got, fresh) {
		t.Fatalf("committed content = %d bytes (first stale byte at %d), want exactly the %d fresh bytes",
			len(got), bytes.IndexByte(got, 'A'), len(fresh))
	}
}

// TestNestedWriteCreatesMissingParents pins the plan.go contract that
// directory entries never get their own PlanItem: for a source whose only
// entry is a/b/c.txt, the destination connector itself has to create BOTH
// a/ and a/b/. One MKDIR3 can't (NFS3ERR_NOENT on the missing parent), so
// NewWriter needs MkdirAll semantics.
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

	// Mkdir must be MkdirAll-shaped too, and idempotent over an existing tree.
	if err := sess.Mkdir(ctx, "x/y/z"); err != nil {
		t.Fatalf("Mkdir(x/y/z): %v", err)
	}
	if err := sess.Mkdir(ctx, "x/y/z"); err != nil {
		t.Fatalf("Mkdir(x/y/z) again = %v, want nil (already-exists is not an error)", err)
	}
	if obj, err := sess.Stat(ctx, "x/y/z"); err != nil {
		t.Fatalf("Stat(x/y/z): %v", err)
	} else if obj.Kind != connector.KindDir {
		t.Fatalf("Stat(x/y/z).Kind = %v, want dir", obj.Kind)
	}
}

func TestDeleteRemovesObject(t *testing.T) {
	sess := testSession(t)
	ctx := context.Background()
	del, ok := sess.(connector.Deleter)
	if !ok {
		t.Fatal("nfs session does not implement connector.Deleter")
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

func TestReadWriteMetaRoundTrip(t *testing.T) {
	sess := testSession(t)
	ctx := context.Background()
	meta, ok := sess.(connector.Metadataer)
	if !ok {
		t.Fatal("nfs session does not implement connector.Metadataer")
	}

	w, err := sess.NewWriter(ctx, "perms.bin", 0, 1, connector.Object{})
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	if _, err := w.Write([]byte("x")); err != nil {
		t.Fatalf("Write: %v", err)
	}
	if _, err := w.Commit(ctx); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	if err := meta.WriteMeta(ctx, "perms.bin", map[string]string{"mode": "600"}); err != nil {
		t.Fatalf("WriteMeta: %v", err)
	}
	got, err := meta.ReadMeta(ctx, "perms.bin")
	if err != nil {
		t.Fatalf("ReadMeta: %v", err)
	}
	if got["mode"] != "600" {
		t.Fatalf("ReadMeta mode = %q, want %q", got["mode"], "600")
	}
	if got["uid"] == "" || got["gid"] == "" {
		t.Fatalf("ReadMeta = %v, want uid and gid too (Caps.PreservePerms claims they round-trip)", got)
	}

	// The same NFSv3 attributes must reach Object.UID/GID, not the -1
	// "unknown" placeholder — Stat goes through Lookup, which returns the
	// *nfs.Fattr as the os.FileInfo rather than exposing it via Sys().
	stat, err := sess.Stat(ctx, "perms.bin")
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}
	if stat.UID < 0 || stat.GID < 0 {
		t.Fatalf("Stat reported UID=%d GID=%d, want real ids from the server's Fattr", stat.UID, stat.GID)
	}
	if stat.Mode != 0o600 {
		t.Fatalf("Stat Mode = %o, want 600", stat.Mode)
	}
}

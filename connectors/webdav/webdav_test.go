package webdav_test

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

	webdavconn "github.com/deziss/movexa/connectors/webdav"
	"github.com/deziss/movexa/pkg/connector"
)

// testSession dials the dev WebDAV container (see docker-compose.yml's
// webdav service / movexa-dev-webdav) using the same MOVEXA_WEBDAV_*
// convention documented on the package, skipping entirely if it isn't
// reachable — same pattern every other connector's tests use.
func testSession(t *testing.T) connector.Session {
	t.Helper()
	host := envOr("MOVEXA_WEBDAV_HOST", "localhost:56065")
	root := fmt.Sprintf("%s-%d-%d", t.Name(), os.Getpid(), time.Now().UnixNano())

	c := webdavconn.NewHTTP()
	ep := connector.Endpoint{
		Scheme: "webdav",
		Host:   host,
		Path:   root,
		Params: map[string]string{
			"user":     envOr("MOVEXA_WEBDAV_USER", "backup"),
			"password": envOr("MOVEXA_WEBDAV_PASSWORD", "pw"),
		},
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	sess, err := c.Open(ctx, ep)
	if err != nil {
		t.Skipf("no reachable dev WebDAV at %s: %v", host, err)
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

// TestCommitIgnoresDeclaredTotalThatDisagreesWithStagedBytes is the
// regression test for Commit declaring the caller's expected `total` as the
// PUT's Content-Length instead of the bytes actually staged. gowebdav passes
// that number through as http.Request.ContentLength, and net/http refuses to
// send a request whose declared length disagrees with the body it reads, so
// the item used to fail outright — with the correct bytes already sitting in
// the local scratch file. Both directions of disagreement are real: a source
// connector reporting a non-byte Size, and a source file that grew or shrank
// between plan-time Stat and the transfer.
func TestCommitIgnoresDeclaredTotalThatDisagreesWithStagedBytes(t *testing.T) {
	sess := testSession(t)
	ctx := context.Background()

	tests := []struct {
		name     string
		key      string
		declared int64 // what the planner claimed, i.e. NewWriter's `total`.
		content  []byte
	}{
		{name: "declared larger than written", key: "over.bin", declared: 1 << 20, content: []byte("only twenty-eight bytes here")},
		{name: "declared smaller than written", key: "under.bin", declared: 3, content: bytes.Repeat([]byte("z"), 4096)},
		{name: "declared zero, real bytes written", key: "zero.bin", declared: 0, content: []byte("unknown size up front")},
		{name: "declared nonzero, nothing written", key: "empty.bin", declared: 512, content: nil},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			w, err := sess.NewWriter(ctx, tc.key, 0, tc.declared, connector.Object{})
			if err != nil {
				t.Fatalf("NewWriter: %v", err)
			}
			if len(tc.content) > 0 {
				if _, err := w.Write(tc.content); err != nil {
					t.Fatalf("Write: %v", err)
				}
			}
			obj, err := w.Commit(ctx)
			if err != nil {
				t.Fatalf("Commit with declared total %d over %d staged bytes: %v", tc.declared, len(tc.content), err)
			}
			if obj.Size != int64(len(tc.content)) {
				t.Fatalf("committed object size = %d, want %d (the bytes actually staged)", obj.Size, len(tc.content))
			}

			r, err := sess.NewReader(ctx, tc.key, 0, 0)
			if err != nil {
				t.Fatalf("NewReader: %v", err)
			}
			defer r.Close()
			got, err := io.ReadAll(r)
			if err != nil {
				t.Fatalf("read all: %v", err)
			}
			if !bytes.Equal(got, tc.content) {
				t.Fatalf("round-tripped %d bytes, want the %d staged bytes", len(got), len(tc.content))
			}
		})
	}
}

func TestDeleteRemovesObject(t *testing.T) {
	sess := testSession(t)
	ctx := context.Background()
	del, ok := sess.(connector.Deleter)
	if !ok {
		t.Fatal("webdav session does not implement connector.Deleter")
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

func TestCopyFromServerSideCopy(t *testing.T) {
	sess := testSession(t)
	ctx := context.Background()
	cp, ok := sess.(connector.Copier)
	if !ok {
		t.Fatal("webdav session does not implement connector.Copier")
	}
	if !cp.CanCopyFrom(sess) {
		t.Fatal("CanCopyFrom(self) = false, want true for two webdav sessions")
	}

	w, err := sess.NewWriter(ctx, "copysrc.bin", 0, 5, connector.Object{})
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	if _, err := w.Write([]byte("hello")); err != nil {
		t.Fatalf("Write: %v", err)
	}
	if _, err := w.Commit(ctx); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	obj, err := cp.CopyFrom(ctx, sess, "copysrc.bin", "copydst.bin", connector.Object{})
	if err != nil {
		t.Fatalf("CopyFrom: %v", err)
	}
	if obj.Size != 5 {
		t.Fatalf("copied object size = %d, want 5", obj.Size)
	}

	r, err := sess.NewReader(ctx, "copydst.bin", 0, 0)
	if err != nil {
		t.Fatalf("NewReader(copydst.bin): %v", err)
	}
	defer r.Close()
	got, err := io.ReadAll(r)
	if err != nil {
		t.Fatalf("read copydst.bin: %v", err)
	}
	if string(got) != "hello" {
		t.Fatalf("copydst.bin content = %q, want %q", got, "hello")
	}
}

package gcs_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"testing"
	"time"

	gcsconn "github.com/deziss/movexa/connectors/gcs"
	"github.com/deziss/movexa/pkg/connector"
)

// testSession dials the dev fake-gcs-server container (see
// docker-compose.yml's fake-gcs-server service) with anonymous:true —
// fake-gcs-server needs no real GCP credentials — skipping entirely if it
// isn't reachable, same convention every other connector's tests use.
func testSession(t *testing.T) connector.Session {
	t.Helper()
	endpoint := envOr("MOVEXA_FAKE_GCS_ENDPOINT", "http://127.0.0.1:4443/storage/v1/")
	bucket := fmt.Sprintf("test-%d-%d", os.Getpid(), time.Now().UnixNano())

	c := gcsconn.New()
	ep := connector.Endpoint{
		Scheme: "gcs",
		Host:   bucket,
		Params: map[string]string{
			"anonymous":      "true",
			"endpoint":       endpoint,
			"project_number": "test-project",
		},
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	sess, err := c.Open(ctx, ep)
	if err != nil {
		t.Skipf("no reachable fake-gcs-server at %s: %v", endpoint, err)
	}
	if err := sess.Mkdir(ctx, ""); err != nil {
		t.Skipf("could not create test bucket on fake-gcs-server at %s: %v", endpoint, err)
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

func writeObject(t *testing.T, sess connector.Session, key string, content []byte) connector.Object {
	t.Helper()
	ctx := context.Background()
	w, err := sess.NewWriter(ctx, key, 0, int64(len(content)), connector.Object{})
	if err != nil {
		t.Fatalf("NewWriter(%s): %v", key, err)
	}
	if _, err := w.Write(content); err != nil {
		t.Fatalf("Write(%s): %v", key, err)
	}
	obj, err := w.Commit(ctx)
	if err != nil {
		t.Fatalf("Commit(%s): %v", key, err)
	}
	return obj
}

func TestWriteReadStatRoundTrip(t *testing.T) {
	sess := testSession(t)
	ctx := context.Background()
	content := []byte("the quick brown fox jumps over the lazy dog, over and over")

	committed := writeObject(t, sess, "roundtrip.bin", content)
	if committed.Size != int64(len(content)) {
		t.Fatalf("Commit returned size = %d, want %d", committed.Size, len(content))
	}

	stat, err := sess.Stat(ctx, "roundtrip.bin")
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}
	if stat.Size != int64(len(content)) {
		t.Fatalf("Stat size = %d, want %d", stat.Size, len(content))
	}
	if stat.Kind != connector.KindFile {
		t.Fatalf("Stat kind = %v, want KindFile", stat.Kind)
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
	writeObject(t, sess, "ranged.bin", content)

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

func TestDeleteRemovesObject(t *testing.T) {
	sess := testSession(t)
	ctx := context.Background()
	del, ok := sess.(connector.Deleter)
	if !ok {
		t.Fatal("gcs session does not implement connector.Deleter")
	}

	writeObject(t, sess, "todelete.bin", []byte("bye"))
	if err := del.Delete(ctx, "todelete.bin"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if _, err := sess.Stat(ctx, "todelete.bin"); !errors.Is(err, connector.ErrNotFound) {
		t.Fatalf("Stat after Delete = %v, want ErrNotFound", err)
	}
}

// TestDiscoverListsWrittenObjects covers GCS's flat namespace: same as
// connectors/azureblob/s3, "sub/b.txt" has no separate directory entry.
func TestDiscoverListsWrittenObjects(t *testing.T) {
	sess := testSession(t)
	ctx := context.Background()

	writeObject(t, sess, "a.txt", []byte("x"))
	writeObject(t, sess, "sub/b.txt", []byte("x"))

	found := map[string]bool{}
	for obj, err := range sess.Discover(ctx, connector.DiscoverOpts{Recursive: true}) {
		if err != nil {
			t.Fatalf("Discover: %v", err)
		}
		found[obj.Key] = true
	}
	for _, want := range []string{"a.txt", "sub/b.txt"} {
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
		t.Fatal("gcs session does not implement connector.Copier")
	}
	if !cp.CanCopyFrom(sess) {
		t.Fatal("CanCopyFrom(self) = false, want true for two gcs sessions")
	}

	writeObject(t, sess, "copysrc.bin", []byte("hello"))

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

package docker_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"testing"
	"time"

	dockerclient "github.com/moby/moby/client"

	dockerconn "github.com/deziss/movexa/connectors/docker"
	"github.com/deziss/movexa/pkg/connector"
)

// testVolume creates a real, throwaway Docker volume and returns its name,
// registering cleanup — skipping entirely if no Docker daemon is reachable,
// same convention every other connector's tests use.
func testVolume(t *testing.T) string {
	t.Helper()
	cli, err := dockerclient.NewClientWithOpts(dockerclient.FromEnv, dockerclient.WithAPIVersionNegotiation())
	if err != nil {
		t.Skipf("no Docker client: %v", err)
	}
	name := fmt.Sprintf("movexa-test-%d", time.Now().UnixNano())
	if _, err := cli.VolumeCreate(context.Background(), dockerclient.VolumeCreateOptions{Name: name}); err != nil {
		t.Skipf("no reachable Docker daemon: %v", err)
	}
	t.Cleanup(func() {
		cli.VolumeRemove(context.Background(), name, dockerclient.VolumeRemoveOptions{Force: true})
	})
	return name
}

func testSession(t *testing.T, volumeName string) connector.Session {
	t.Helper()
	c := dockerconn.New()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	sess, err := c.Open(ctx, connector.Endpoint{Scheme: "docker", Host: volumeName})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { sess.Close() })
	return sess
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
	sess := testSession(t, testVolume(t))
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

func TestWriteToNestedPathCreatesIntermediateDirs(t *testing.T) {
	sess := testSession(t, testVolume(t))
	ctx := context.Background()

	writeObject(t, sess, "a/b/c/nested.bin", []byte("nested"))

	r, err := sess.NewReader(ctx, "a/b/c/nested.bin", 0, 0)
	if err != nil {
		t.Fatalf("NewReader: %v", err)
	}
	defer r.Close()
	got, err := io.ReadAll(r)
	if err != nil {
		t.Fatalf("read all: %v", err)
	}
	if string(got) != "nested" {
		t.Fatalf("content = %q, want %q", got, "nested")
	}
}

func TestDiscoverListsWrittenObjects(t *testing.T) {
	sess := testSession(t, testVolume(t))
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
	for _, want := range []string{"a.txt", "sub", "sub/b.txt"} {
		if !found[want] {
			t.Fatalf("Discover did not report %q; got %v", want, found)
		}
	}
}

func TestDeleteRemovesObject(t *testing.T) {
	sess := testSession(t, testVolume(t))
	ctx := context.Background()
	del, ok := sess.(connector.Deleter)
	if !ok {
		t.Fatal("docker session does not implement connector.Deleter")
	}

	writeObject(t, sess, "todelete.bin", []byte("bye"))
	if err := del.Delete(ctx, "todelete.bin"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if _, err := sess.Stat(ctx, "todelete.bin"); !errors.Is(err, connector.ErrNotFound) {
		t.Fatalf("Stat after Delete = %v, want ErrNotFound", err)
	}
}

func TestOpenFailsClearlyForMissingVolume(t *testing.T) {
	cli, err := dockerclient.NewClientWithOpts(dockerclient.FromEnv, dockerclient.WithAPIVersionNegotiation())
	if err != nil {
		t.Skipf("no Docker client: %v", err)
	}
	if _, err := cli.Ping(context.Background(), dockerclient.PingOptions{}); err != nil {
		t.Skipf("no reachable Docker daemon: %v", err)
	}

	c := dockerconn.New()
	_, err = c.Open(context.Background(), connector.Endpoint{
		Scheme: "docker", Host: "movexa-does-not-exist-" + fmt.Sprint(time.Now().UnixNano()),
	})
	if err == nil {
		t.Fatal("Open against a nonexistent volume: expected an error, got none")
	}
}

func TestOpenRequiresVolumeName(t *testing.T) {
	_, err := dockerconn.New().Open(context.Background(), connector.Endpoint{Scheme: "docker"})
	if err == nil {
		t.Fatal("Open with no volume name: expected an error, got none")
	}
}

package oci_test

import (
	"archive/tar"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/google/go-containerregistry/pkg/name"
	"github.com/google/go-containerregistry/pkg/v1/empty"
	"github.com/google/go-containerregistry/pkg/v1/mutate"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"github.com/google/go-containerregistry/pkg/v1/tarball"

	ociconn "github.com/deziss/movexa/connectors/oci"
	"github.com/deziss/movexa/pkg/connector"
)

// testSession dials the dev registry:2 container (see docker-compose.yml's
// registry service), skipping entirely if it isn't reachable — same
// convention every other connector's tests use.
func testSession(t *testing.T, repoName string) connector.Session {
	t.Helper()
	host := envOr("MOVEXA_TEST_REGISTRY", "localhost:5000")

	c := ociconn.New()
	ep := connector.Endpoint{Scheme: "oci", Host: host, Path: repoName}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	sess, err := c.Open(ctx, ep)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if _, err := sess.Stat(ctx, "movexa-reachability-probe"); err != nil && !errors.Is(err, connector.ErrNotFound) {
		t.Skipf("no reachable dev registry at %s: %v", host, err)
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

// seedImage pushes a small synthetic image (one layer containing one file
// with known content) directly via go-containerregistry — bypassing
// connectors/oci entirely — so tests have a real image to pull that wasn't
// built through the code under test.
func seedImage(t *testing.T, host, repoName, tag, fileContent string) (digest string) {
	t.Helper()
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	body := []byte(fileContent)
	if err := tw.WriteHeader(&tar.Header{Name: "hello.txt", Mode: 0o644, Size: int64(len(body))}); err != nil {
		t.Fatalf("tar header: %v", err)
	}
	if _, err := tw.Write(body); err != nil {
		t.Fatalf("tar write: %v", err)
	}
	if err := tw.Close(); err != nil {
		t.Fatalf("tar close: %v", err)
	}

	layer, err := tarball.LayerFromReader(bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatalf("LayerFromReader: %v", err)
	}
	img, err := mutate.AppendLayers(empty.Image, layer)
	if err != nil {
		t.Fatalf("AppendLayers: %v", err)
	}

	repo, err := name.NewRepository(host + "/" + repoName)
	if err != nil {
		t.Fatalf("NewRepository: %v", err)
	}
	ref := repo.Tag(tag)
	if err := remote.Write(ref, img, remote.WithAuth(authn.Anonymous)); err != nil {
		t.Skipf("no reachable dev registry at %s: %v", host, err)
	}
	d, err := img.Digest()
	if err != nil {
		t.Fatalf("Digest: %v", err)
	}
	return d.String()
}

func uniqueRepo(t *testing.T) string {
	// OCI repository names are lowercase-only ([a-z0-9_-./]) — t.Name()
	// carries the Go test function's mixed-case name, so it must be
	// lowercased, not used as-is.
	return fmt.Sprintf("movexa-test/%s-%d", strings.ToLower(t.Name()), time.Now().UnixNano())
}

func TestDiscoverListsSeededTags(t *testing.T) {
	host := envOr("MOVEXA_TEST_REGISTRY", "localhost:5000")
	repoName := uniqueRepo(t)
	seedImage(t, host, repoName, "v1", "hello from v1")
	seedImage(t, host, repoName, "v2", "hello from v2")

	sess := testSession(t, repoName)
	ctx := context.Background()

	found := map[string]bool{}
	for obj, err := range sess.Discover(ctx, connector.DiscoverOpts{Recursive: true}) {
		if err != nil {
			t.Fatalf("Discover: %v", err)
		}
		found[obj.Key] = true
		if obj.Size <= 0 {
			t.Errorf("Discover(%s).Size = %d, want > 0", obj.Key, obj.Size)
		}
	}
	for _, want := range []string{"v1", "v2"} {
		if !found[want] {
			t.Fatalf("Discover did not report tag %q; got %v", want, found)
		}
	}
}

func TestStatReportsSizeAndDigest(t *testing.T) {
	host := envOr("MOVEXA_TEST_REGISTRY", "localhost:5000")
	repoName := uniqueRepo(t)
	wantDigest := seedImage(t, host, repoName, "v1", "hello")

	sess := testSession(t, repoName)
	obj, err := sess.Stat(context.Background(), "v1")
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}
	if obj.ETag != wantDigest {
		t.Fatalf("Stat.ETag = %q, want %q", obj.ETag, wantDigest)
	}
	if obj.Size <= 0 {
		t.Fatalf("Stat.Size = %d, want > 0", obj.Size)
	}
}

// TestReadWriteRoundTrip pulls a seeded image via NewReader (the tarball
// bridge), writes it back under a different tag on the same session via
// NewWriter, and confirms the pushed image round-trips to the same digest —
// proving the tarball.Write -> temp file -> tarball.Image -> remote.Write
// pipeline is byte-faithful, not just structurally present.
func TestReadWriteRoundTrip(t *testing.T) {
	host := envOr("MOVEXA_TEST_REGISTRY", "localhost:5000")
	repoName := uniqueRepo(t)
	wantDigest := seedImage(t, host, repoName, "src", "round trip me")

	sess := testSession(t, repoName)
	ctx := context.Background()

	r, err := sess.NewReader(ctx, "src", 0, 0)
	if err != nil {
		t.Fatalf("NewReader: %v", err)
	}
	tarballBytes, err := io.ReadAll(r)
	r.Close()
	if err != nil {
		t.Fatalf("read tarball stream: %v", err)
	}
	if len(tarballBytes) == 0 {
		t.Fatal("NewReader produced an empty tarball stream")
	}

	w, err := sess.NewWriter(ctx, "dst", 0, int64(len(tarballBytes)), connector.Object{})
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	if _, err := w.Write(tarballBytes); err != nil {
		t.Fatalf("Write: %v", err)
	}
	committed, err := w.Commit(ctx)
	if err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if committed.ETag != wantDigest {
		t.Fatalf("round-tripped image digest = %q, want %q (original)", committed.ETag, wantDigest)
	}
}

func TestCopyFromSameRegistryServerSideCopy(t *testing.T) {
	host := envOr("MOVEXA_TEST_REGISTRY", "localhost:5000")
	repoName := uniqueRepo(t)
	wantDigest := seedImage(t, host, repoName, "src", "copy me")

	sess := testSession(t, repoName)
	ctx := context.Background()
	cp, ok := sess.(connector.Copier)
	if !ok {
		t.Fatal("oci session does not implement connector.Copier")
	}
	if !cp.CanCopyFrom(sess) {
		t.Fatal("CanCopyFrom(self) = false, want true for two sessions on the same registry")
	}

	obj, err := cp.CopyFrom(ctx, sess, "src", "dst", connector.Object{})
	if err != nil {
		t.Fatalf("CopyFrom: %v", err)
	}
	if obj.ETag != wantDigest {
		t.Fatalf("copied image digest = %q, want %q (original)", obj.ETag, wantDigest)
	}
}

func TestCanCopyFromRejectsDifferentRegistry(t *testing.T) {
	sess := testSession(t, uniqueRepo(t))
	cp, ok := sess.(connector.Copier)
	if !ok {
		t.Fatal("oci session does not implement connector.Copier")
	}

	other, err := ociconn.New().Open(context.Background(), connector.Endpoint{
		Scheme: "oci", Host: "example.invalid:5000", Path: uniqueRepo(t),
	})
	if err != nil {
		t.Fatalf("Open (different registry, no network needed to construct): %v", err)
	}
	if cp.CanCopyFrom(other) {
		t.Fatal("CanCopyFrom(different registry) = true, want false")
	}
}

func TestOpenRejectsPathWithTagOrDigest(t *testing.T) {
	_, err := ociconn.New().Open(context.Background(), connector.Endpoint{
		Scheme: "oci", Host: "localhost:5000", Path: "myrepo:v1",
	})
	if err == nil {
		t.Fatal("Open with a tag embedded in the path: expected an error, got none")
	}
}

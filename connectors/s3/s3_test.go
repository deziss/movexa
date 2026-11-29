// Black-box tests of the s3 connector against a real S3-compatible endpoint
// (MinIO in dev/CI — see docs/CONNECTOR_GUIDE.md's "Testing a new connector
// against MinIO" section: prefer a real, if minimal, backend over mocking
// the provider SDK). Every test skips gracefully if that endpoint isn't
// reachable, the same convention internal/engine's tests use for Postgres.
package s3_test

import (
	"bytes"
	"context"
	"crypto/md5"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"os"
	"testing"
	"time"

	awss3 "github.com/deziss/movexa/connectors/s3"
	"github.com/deziss/movexa/pkg/connector"
)

// testConfig resolves the MinIO instance to test against. Defaults match
// this repo's documented local dev instance; every value is overridable via
// env var for CI, mirroring internal/engine's MOVEXA_TEST_DB_URL convention.
func testConfig() (endpoint, bucket, accessKey, secretKey string) {
	return envOr("MOVEXA_TEST_S3_ENDPOINT", "http://localhost:9000"),
		envOr("MOVEXA_TEST_S3_BUCKET", "movexa-test"),
		envOr("MOVEXA_TEST_S3_ACCESS_KEY", "admin"),
		envOr("MOVEXA_TEST_S3_SECRET_KEY", "password123")
}

func envOr(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}

// openTestSession opens an s3 Session scoped to a fresh, unique prefix (the
// bucket persists across test runs, unlike a local t.TempDir(), so tests must
// not collide on keys) using the ep.Params["access_key"]/["secret_key"]
// test/dev escape hatch documented in connectors/s3/s3.go — never a literal
// secret in a job spec, only in this test helper.
func openTestSession(t *testing.T, prefix string) connector.Session {
	t.Helper()
	endpoint, bucket, accessKey, secretKey := testConfig()

	ep := connector.Endpoint{
		Scheme: "s3",
		Host:   bucket,
		Path:   prefix,
		Params: map[string]string{
			"endpoint":   endpoint,
			"path_style": "true",
			"region":     "us-east-1",
			"access_key": accessKey,
			"secret_key": secretKey,
		},
	}
	sess, err := awss3.New().Open(context.Background(), ep)
	if err != nil {
		t.Fatalf("Open(%s): %v", ep, err)
	}
	t.Cleanup(func() { sess.Close() })

	// Stat alone is not enough: a server that answers but lacks the bucket
	// (or an unrelated S3-compatible service on the port) would pass and then
	// fail every test with NoSuchBucket. Probe with a real write+delete.
	probeKey := "__movexa_reachability_probe__"
	if w, err := sess.NewWriter(context.Background(), probeKey, 0, 4, connector.Object{}); err != nil {
		t.Skipf("no usable test MinIO at %s (bucket %s): %v", endpoint, bucket, err)
	} else if _, err := w.Write([]byte("ping")); err != nil {
		t.Skipf("no usable test MinIO at %s (bucket %s): %v", endpoint, bucket, err)
	} else if _, err := w.Commit(context.Background()); err != nil {
		t.Skipf("no usable test MinIO at %s (bucket %s): %v", endpoint, bucket, err)
	} else if d, ok := sess.(connector.Deleter); ok {
		_ = d.Delete(context.Background(), probeKey)
	}
	return sess
}

func uniquePrefix(t *testing.T) string {
	t.Helper()
	return fmt.Sprintf("s3-test/%s/%d", t.Name(), time.Now().UnixNano())
}

func writeObject(t *testing.T, sess connector.Session, key string, content []byte) connector.Object {
	t.Helper()
	w, err := sess.NewWriter(context.Background(), key, 0, int64(len(content)), connector.Object{})
	if err != nil {
		t.Fatalf("NewWriter(%s): %v", key, err)
	}
	if _, err := w.Write(content); err != nil {
		t.Fatalf("Write(%s): %v", key, err)
	}
	obj, err := w.Commit(context.Background())
	if err != nil {
		t.Fatalf("Commit(%s): %v", key, err)
	}
	return obj
}

func randomBytes(t *testing.T, n int) []byte {
	t.Helper()
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		t.Fatalf("rand.Read: %v", err)
	}
	return b
}

// TestDiscoverStatReaderWriterRoundTrip covers the base round trip: write a
// small object via NewWriter/Commit, then read it back through Stat,
// NewReader (both a full and a ranged read), and Discover.
func TestDiscoverStatReaderWriterRoundTrip(t *testing.T) {
	sess := openTestSession(t, uniquePrefix(t))
	ctx := context.Background()

	content := []byte("the quick brown fox jumps over the lazy dog")
	committed := writeObject(t, sess, "hello.txt", content)
	if committed.Size != int64(len(content)) {
		t.Fatalf("Commit returned size = %d, want %d", committed.Size, len(content))
	}

	statObj, err := sess.Stat(ctx, "hello.txt")
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}
	if statObj.Size != int64(len(content)) {
		t.Fatalf("Stat size = %d, want %d", statObj.Size, len(content))
	}
	if statObj.Kind != connector.KindFile {
		t.Fatalf("Stat kind = %v, want KindFile", statObj.Kind)
	}
	if statObj.ModTime.IsZero() {
		t.Error("Stat ModTime is zero, want a real timestamp")
	}

	r, err := sess.NewReader(ctx, "hello.txt", 0, 0)
	if err != nil {
		t.Fatalf("NewReader (full): %v", err)
	}
	got, err := io.ReadAll(r)
	r.Close()
	if err != nil {
		t.Fatalf("read all: %v", err)
	}
	if !bytes.Equal(got, content) {
		t.Fatalf("full read = %q, want %q", got, content)
	}

	r2, err := sess.NewReader(ctx, "hello.txt", 4, 5) // "quick"
	if err != nil {
		t.Fatalf("NewReader (ranged): %v", err)
	}
	gotRange, err := io.ReadAll(r2)
	r2.Close()
	if err != nil {
		t.Fatalf("read range: %v", err)
	}
	if string(gotRange) != "quick" {
		t.Fatalf("ranged read = %q, want %q", gotRange, "quick")
	}

	r3, err := sess.NewReader(ctx, "hello.txt", 10, 0) // off>0, length<=0: to EOF.
	if err != nil {
		t.Fatalf("NewReader (open-ended): %v", err)
	}
	gotOpenEnded, err := io.ReadAll(r3)
	r3.Close()
	if err != nil {
		t.Fatalf("read open-ended: %v", err)
	}
	if string(gotOpenEnded) != string(content[10:]) {
		t.Fatalf("open-ended read = %q, want %q", gotOpenEnded, content[10:])
	}

	var found bool
	for o, err := range sess.Discover(ctx, connector.DiscoverOpts{Recursive: true}) {
		if err != nil {
			t.Fatalf("Discover: %v", err)
		}
		if o.Key == "hello.txt" {
			found = true
			if o.Size != int64(len(content)) {
				t.Errorf("Discover entry size = %d, want %d", o.Size, len(content))
			}
		}
	}
	if !found {
		t.Fatal("Discover did not find hello.txt")
	}
}

func TestStatMissingKeyReturnsErrNotFound(t *testing.T) {
	sess := openTestSession(t, uniquePrefix(t))
	_, err := sess.Stat(context.Background(), "nope.txt")
	if err == nil {
		t.Fatal("Stat on missing key returned no error")
	}
	if !errors.Is(err, connector.ErrNotFound) {
		t.Fatalf("Stat on missing key = %v, want wrapping connector.ErrNotFound", err)
	}
}

func TestNewReaderMissingKeyReturnsErrNotFound(t *testing.T) {
	sess := openTestSession(t, uniquePrefix(t))
	_, err := sess.NewReader(context.Background(), "nope.txt", 0, 0)
	if !errors.Is(err, connector.ErrNotFound) {
		t.Fatalf("NewReader on missing key = %v, want wrapping connector.ErrNotFound", err)
	}
}

func TestMkdirIsNoOp(t *testing.T) {
	sess := openTestSession(t, uniquePrefix(t))
	if err := sess.Mkdir(context.Background(), "some/dir"); err != nil {
		t.Fatalf("Mkdir = %v, want nil (s3 has no directory concept)", err)
	}
}

// --- optional interfaces ---------------------------------------------------

func TestDeleterRemovesObject(t *testing.T) {
	sess := openTestSession(t, uniquePrefix(t))
	ctx := context.Background()
	writeObject(t, sess, "todelete.txt", []byte("bye"))

	del, ok := sess.(connector.Deleter)
	if !ok {
		t.Fatal("s3 Session does not implement connector.Deleter")
	}
	if err := del.Delete(ctx, "todelete.txt"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if _, err := sess.Stat(ctx, "todelete.txt"); !errors.Is(err, connector.ErrNotFound) {
		t.Fatalf("Stat after Delete = %v, want ErrNotFound", err)
	}
}

// TestCopyFromServerSideCopy covers testing item 3: CopyFrom between two
// keys in the same bucket, verified byte-identical.
func TestCopyFromServerSideCopy(t *testing.T) {
	sess := openTestSession(t, uniquePrefix(t))
	ctx := context.Background()
	content := []byte("server-side copy content — never traverses movexa")
	writeObject(t, sess, "src.txt", content)

	srcObj, err := sess.Stat(ctx, "src.txt")
	if err != nil {
		t.Fatalf("Stat src: %v", err)
	}

	copier, ok := sess.(connector.Copier)
	if !ok {
		t.Fatal("s3 Session does not implement connector.Copier")
	}
	if !copier.CanCopyFrom(sess) {
		t.Fatal("CanCopyFrom(s3 session) = false, want true")
	}
	dstObj, err := copier.CopyFrom(ctx, sess, "src.txt", "dst.txt", srcObj)
	if err != nil {
		t.Fatalf("CopyFrom: %v", err)
	}
	if dstObj.Size != int64(len(content)) {
		t.Fatalf("copied size = %d, want %d", dstObj.Size, len(content))
	}

	r, err := sess.NewReader(ctx, "dst.txt", 0, 0)
	if err != nil {
		t.Fatalf("NewReader dst: %v", err)
	}
	got, err := io.ReadAll(r)
	r.Close()
	if err != nil {
		t.Fatalf("read dst: %v", err)
	}
	if !bytes.Equal(got, content) {
		t.Fatalf("copied content = %q, want %q", got, content)
	}
}

func TestCanCopyFromRejectsNonS3Session(t *testing.T) {
	sess := openTestSession(t, uniquePrefix(t))
	copier := sess.(connector.Copier)
	if copier.CanCopyFrom(fakeSession{}) {
		t.Fatal("CanCopyFrom(non-s3 session) = true, want false")
	}
}

type fakeSession struct{ connector.Session }

func TestChecksumReturnsMD5ForSinglePartUpload(t *testing.T) {
	sess := openTestSession(t, uniquePrefix(t))
	ctx := context.Background()
	content := []byte("checksum me")
	writeObject(t, sess, "sum.txt", content)

	verifier, ok := sess.(connector.Verifier)
	if !ok {
		t.Fatal("s3 Session does not implement connector.Verifier")
	}
	sum, err := verifier.Checksum(ctx, "sum.txt", connector.HashMD5)
	if err != nil {
		t.Fatalf("Checksum: %v", err)
	}
	want := md5.Sum(content)
	if !bytes.Equal(sum, want[:]) {
		t.Fatalf("Checksum = %x, want %x", sum, want)
	}
}

func TestChecksumRejectsNonMD5Algo(t *testing.T) {
	sess := openTestSession(t, uniquePrefix(t))
	ctx := context.Background()
	writeObject(t, sess, "sum2.txt", []byte("x"))

	verifier := sess.(connector.Verifier)
	_, err := verifier.Checksum(ctx, "sum2.txt", connector.HashCRC32C)
	if !errors.Is(err, connector.ErrNotSupported) {
		t.Fatalf("Checksum(HashCRC32C) = %v, want wrapping connector.ErrNotSupported", err)
	}
}

// TestMultipartResumerRoundTrip exercises InitUpload/UploadPart/ListParts/
// CompleteUpload directly against the connector (independent of
// transports/multipart), confirming ListParts reports parts mid-transfer —
// the resume-correctness anchor documented on connector.MultipartResumer —
// and that CompleteUpload sorts out-of-order parts correctly.
func TestMultipartResumerRoundTrip(t *testing.T) {
	sess := openTestSession(t, uniquePrefix(t))
	ctx := context.Background()

	mr, ok := sess.(connector.MultipartResumer)
	if !ok {
		t.Fatal("s3 Session does not implement connector.MultipartResumer")
	}

	part1 := randomBytes(t, 5<<20) // S3's multipart minimum.
	part2 := randomBytes(t, 5<<20)
	part3 := randomBytes(t, 1<<20) // last part, under the minimum — allowed.
	total := int64(len(part1) + len(part2) + len(part3))

	uploadID, partSize, err := mr.InitUpload(ctx, "multi.bin", total)
	if err != nil {
		t.Fatalf("InitUpload: %v", err)
	}
	if partSize <= 0 {
		t.Errorf("InitUpload partSize = %d, want > 0 (informational only, but should be sane)", partSize)
	}

	et1, err := mr.UploadPart(ctx, "multi.bin", uploadID, 1, bytes.NewReader(part1), int64(len(part1)))
	if err != nil {
		t.Fatalf("UploadPart 1: %v", err)
	}
	if et1.ETag == "" {
		t.Error("UploadPart 1 returned an empty ETag")
	}

	mid, err := mr.ListParts(ctx, "multi.bin", uploadID)
	if err != nil {
		t.Fatalf("ListParts (mid-transfer): %v", err)
	}
	if len(mid) != 1 || mid[0].PartNumber != 1 {
		t.Fatalf("ListParts mid-transfer = %+v, want exactly part 1", mid)
	}

	et2, err := mr.UploadPart(ctx, "multi.bin", uploadID, 2, bytes.NewReader(part2), int64(len(part2)))
	if err != nil {
		t.Fatalf("UploadPart 2: %v", err)
	}
	et3, err := mr.UploadPart(ctx, "multi.bin", uploadID, 3, bytes.NewReader(part3), int64(len(part3)))
	if err != nil {
		t.Fatalf("UploadPart 3: %v", err)
	}

	final, err := mr.ListParts(ctx, "multi.bin", uploadID)
	if err != nil {
		t.Fatalf("ListParts (final): %v", err)
	}
	if len(final) != 3 {
		t.Fatalf("ListParts (final) = %d parts, want 3", len(final))
	}

	// Deliberately out of order — CompleteUpload must sort by PartNumber.
	obj, err := mr.CompleteUpload(ctx, "multi.bin", uploadID, []connector.PartETag{et3, et1, et2})
	if err != nil {
		t.Fatalf("CompleteUpload: %v", err)
	}
	if obj.Size != total {
		t.Fatalf("completed object size = %d, want %d", obj.Size, total)
	}

	r, err := sess.NewReader(ctx, "multi.bin", 0, 0)
	if err != nil {
		t.Fatalf("NewReader: %v", err)
	}
	got, err := io.ReadAll(r)
	r.Close()
	if err != nil {
		t.Fatalf("read back: %v", err)
	}
	want := append(append(append([]byte{}, part1...), part2...), part3...)
	if !bytes.Equal(got, want) {
		t.Fatal("read-back content does not match the 3 uploaded parts byte-for-byte")
	}
}

func TestAbortUploadDiscardsUpload(t *testing.T) {
	sess := openTestSession(t, uniquePrefix(t))
	ctx := context.Background()
	mr := sess.(connector.MultipartResumer)

	part := randomBytes(t, 5<<20)
	uploadID, _, err := mr.InitUpload(ctx, "aborted.bin", int64(len(part)))
	if err != nil {
		t.Fatalf("InitUpload: %v", err)
	}
	if _, err := mr.UploadPart(ctx, "aborted.bin", uploadID, 1, bytes.NewReader(part), int64(len(part))); err != nil {
		t.Fatalf("UploadPart: %v", err)
	}
	if err := mr.AbortUpload(ctx, "aborted.bin", uploadID); err != nil {
		t.Fatalf("AbortUpload: %v", err)
	}

	if _, err := sess.Stat(ctx, "aborted.bin"); !errors.Is(err, connector.ErrNotFound) {
		t.Fatalf("Stat after abort = %v, want ErrNotFound (object must never have been completed)", err)
	}
	// The engine's resume path distinguishes "upload is gone" from "storage is
	// unhappy" purely via connector.ErrNotFound (reconcileMultipartItem turns
	// that into a clean restart and fails loudly on anything else). So this
	// must be ErrNotFound specifically, not merely an error — the exact
	// contract connectors/s3 used to violate.
	if _, err := mr.ListParts(ctx, "aborted.bin", uploadID); !errors.Is(err, connector.ErrNotFound) {
		t.Fatalf("ListParts after AbortUpload = %v, want connector.ErrNotFound", err)
	}
}

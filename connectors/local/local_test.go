package local_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sort"
	"testing"

	"github.com/deziss/movexa/connectors/local"
	"github.com/deziss/movexa/pkg/connector"
)

func openSession(t *testing.T, root string) connector.Session {
	t.Helper()
	sess, err := local.New().Open(context.Background(), connector.Endpoint{Scheme: "file", Path: root})
	if err != nil {
		t.Fatalf("Open(%s): %v", root, err)
	}
	t.Cleanup(func() { sess.Close() })
	return sess
}

func keysOf(t *testing.T, sess connector.Session, opts connector.DiscoverOpts) []string {
	t.Helper()
	var keys []string
	for obj, err := range sess.Discover(context.Background(), opts) {
		if err != nil {
			t.Fatalf("Discover: %v", err)
		}
		keys = append(keys, obj.Key)
	}
	sort.Strings(keys)
	return keys
}

func mustWriteFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

// TestDiscoverNonRecursiveShowsOneLevel guards a real bug found via manual
// CLI testing: non-recursive discovery must show immediate subdirectories
// (without descending into their contents), not hide them entirely.
func TestDiscoverNonRecursiveShowsOneLevel(t *testing.T) {
	root := t.TempDir()
	mustWriteFile(t, filepath.Join(root, "a.txt"), "a")
	mustWriteFile(t, filepath.Join(root, "subdir", "b.txt"), "b")
	mustWriteFile(t, filepath.Join(root, "subdir", "nested", "c.txt"), "c")

	sess := openSession(t, root)

	got := keysOf(t, sess, connector.DiscoverOpts{Recursive: false})
	want := []string{"a.txt", "subdir"}
	if !equal(got, want) {
		t.Fatalf("non-recursive Discover = %v, want %v", got, want)
	}
}

func TestDiscoverRecursiveShowsEverything(t *testing.T) {
	root := t.TempDir()
	mustWriteFile(t, filepath.Join(root, "a.txt"), "a")
	mustWriteFile(t, filepath.Join(root, "subdir", "b.txt"), "b")
	mustWriteFile(t, filepath.Join(root, "subdir", "nested", "c.txt"), "c")

	sess := openSession(t, root)

	got := keysOf(t, sess, connector.DiscoverOpts{Recursive: true})
	want := []string{"a.txt", "subdir", "subdir/b.txt", "subdir/nested", "subdir/nested/c.txt"}
	if !equal(got, want) {
		t.Fatalf("recursive Discover = %v, want %v", got, want)
	}
}

// TestOpenScopesToPath guards the double-path-join bug found via manual CLI
// testing: a session opened at root must list keys RELATIVE to that root
// (via an empty Prefix), not require the caller to pass the root again as
// Prefix (which would double-join it in fullPath).
func TestOpenScopesToPath(t *testing.T) {
	root := t.TempDir()
	mustWriteFile(t, filepath.Join(root, "a.txt"), "a")

	sess := openSession(t, root)
	got := keysOf(t, sess, connector.DiscoverOpts{})
	if !equal(got, []string{"a.txt"}) {
		t.Fatalf("Discover with empty Prefix = %v, want [a.txt] (root must already be scoped by Open)", got)
	}
}

func TestDiscoverSingleFile(t *testing.T) {
	dir := t.TempDir()
	filePath := filepath.Join(dir, "single.txt")
	mustWriteFile(t, filePath, "hello single file")

	sess := openSession(t, filePath)
	got := keysOf(t, sess, connector.DiscoverOpts{})
	want := []string{"single.txt"}
	if !equal(got, want) {
		t.Fatalf("Discover on single file = %v, want %v", got, want)
	}
}

func TestStatAndStringKeysUseForwardSlashes(t *testing.T) {
	root := t.TempDir()
	mustWriteFile(t, filepath.Join(root, "sub", "file.txt"), "content")

	sess := openSession(t, root)
	obj, err := sess.Stat(context.Background(), "sub/file.txt")
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}
	if obj.Key != "sub/file.txt" {
		t.Fatalf("obj.Key = %q, want sub/file.txt", obj.Key)
	}
	if obj.Size != int64(len("content")) {
		t.Fatalf("obj.Size = %d, want %d", obj.Size, len("content"))
	}
}

func TestStatMissingKeyReturnsErrNotFound(t *testing.T) {
	sess := openSession(t, t.TempDir())
	_, err := sess.Stat(context.Background(), "nope.txt")
	if err == nil {
		t.Fatal("Stat on missing key returned no error")
	}
	if !isNotFound(err) {
		t.Fatalf("Stat on missing key = %v, want wrapping connector.ErrNotFound", err)
	}
}

func isNotFound(err error) bool {
	return errors.Is(err, connector.ErrNotFound)
}

func equal(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// TestNewWriterDoesNotTruncateOnReopen guards a bug found while designing
// Resume: a second NewWriter call against the SAME key+total (exactly what
// resume reconciliation does against a crashed run's staging file) must NOT
// destroy bytes a prior attempt already wrote — only Commit's rename should
// ever make old content disappear. Regresses connectors/local/local.go's
// removal of O_TRUNC.
func TestNewWriterDoesNotTruncateOnReopen(t *testing.T) {
	root := t.TempDir()
	sess := openSession(t, root)
	ctx := context.Background()
	const total = 20

	w1, err := sess.NewWriter(ctx, "resume.bin", 0, total, connector.Object{})
	if err != nil {
		t.Fatalf("first NewWriter: %v", err)
	}
	rw1, ok := w1.(connector.RandomWriter)
	if !ok {
		t.Fatal("local Writer does not implement RandomWriter")
	}
	firstChunk := []byte("AAAAAAAAAA") // bytes [0,10)
	if _, err := rw1.WriteAt(firstChunk, 0); err != nil {
		t.Fatalf("WriteAt (first attempt): %v", err)
	}
	// Simulate a crash: no Commit, no Abort — the staging file is just left
	// on disk, exactly like a killed process would leave it.

	w2, err := sess.NewWriter(ctx, "resume.bin", 0, total, connector.Object{})
	if err != nil {
		t.Fatalf("second NewWriter (resume): %v", err)
	}
	rw2 := w2.(connector.RandomWriter)
	secondChunk := []byte("BBBBBBBBBB") // bytes [10,20) — the chunk the first attempt never got to.
	if _, err := rw2.WriteAt(secondChunk, 10); err != nil {
		t.Fatalf("WriteAt (resumed attempt): %v", err)
	}

	if _, err := w2.Commit(ctx); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	got, err := os.ReadFile(filepath.Join(root, "resume.bin"))
	if err != nil {
		t.Fatalf("read committed file: %v", err)
	}
	want := "AAAAAAAAAABBBBBBBBBB"
	if string(got) != want {
		t.Fatalf("committed content = %q, want %q (first attempt's bytes must survive the second NewWriter call)", got, want)
	}
}

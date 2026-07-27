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

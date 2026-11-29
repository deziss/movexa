package local_test

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/deziss/movexa/pkg/connector"
)

// TestCopyFromProducesIndependentContent is the contract every copier connector
// has to satisfy, written against the one connector where the "fast path" is a
// real filesystem operation rather than a cloud API call: after CopyFrom, the
// destination reads back as the source's bytes AND survives the source changing.
//
// The second half is the part a clone can silently get wrong. A hard link would
// satisfy "content matches" and fail catastrophically here, and on a copy-on-write
// filesystem a clone that reported success without doing the work would look
// exactly like a correct one on the first read.

func TestCopyFromProducesIndependentContent(t *testing.T) {
	srcRoot, dstRoot := t.TempDir(), t.TempDir()
	const content = "the quick brown fox jumps over the lazy dog"
	srcPath := filepath.Join(srcRoot, "nested", "source.txt")
	mustWriteFile(t, srcPath, content)

	srcSess := openSession(t, srcRoot)
	dstSess := openSession(t, dstRoot)

	srcObj, err := srcSess.Stat(t.Context(), "nested/source.txt")
	if err != nil {
		t.Fatalf("Stat source: %v", err)
	}

	copier, ok := dstSess.(connector.Copier)
	if !ok {
		t.Fatal("local Session does not implement connector.Copier")
	}
	if !copier.CanCopyFrom(srcSess) {
		t.Fatal("CanCopyFrom(local) = false, want true")
	}

	obj, err := copier.CopyFrom(t.Context(), srcSess, "nested/source.txt", "copy.txt", srcObj)
	if err != nil {
		t.Fatalf("CopyFrom: %v", err)
	}
	if obj.Size != int64(len(content)) {
		t.Fatalf("returned Size = %d, want %d", obj.Size, len(content))
	}

	got, err := os.ReadFile(filepath.Join(dstRoot, "copy.txt"))
	if err != nil {
		t.Fatalf("read destination: %v", err)
	}
	if string(got) != content {
		t.Fatalf("destination content = %q, want %q", got, content)
	}

	// Mutate the source and re-read the destination. Equal content after this
	// is what proves the copy owns its own blocks.
	const mutated = "XXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXX"
	if err := os.WriteFile(srcPath, []byte(mutated), 0o644); err != nil {
		t.Fatal(err)
	}
	got2, err := os.ReadFile(filepath.Join(dstRoot, "copy.txt"))
	if err != nil {
		t.Fatalf("re-read destination: %v", err)
	}
	if string(got2) != content {
		t.Fatalf("destination changed when the source did (%q) — CopyFrom produced a link, not a copy", got2)
	}

	// No staging file may outlive the call, on any platform and whichever path
	// (clone or byte copy) was taken.
	entries, err := os.ReadDir(dstRoot)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if strings.Contains(e.Name(), ".movexa-partial") {
			t.Fatalf("staging file %q left behind after CopyFrom", e.Name())
		}
	}
}

// TestCopyFromOverwritesExistingDestination pins the rename semantics: a
// previous attempt's finished object at the same key must be replaced, not
// merged into or refused. This is the path a retry or a re-run hits.
func TestCopyFromOverwritesExistingDestination(t *testing.T) {
	srcRoot, dstRoot := t.TempDir(), t.TempDir()
	mustWriteFile(t, filepath.Join(srcRoot, "a.txt"), "second")
	mustWriteFile(t, filepath.Join(dstRoot, "a.txt"), "first-but-longer")

	srcSess := openSession(t, srcRoot)
	dstSess := openSession(t, dstRoot)
	srcObj, err := srcSess.Stat(t.Context(), "a.txt")
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}

	if _, err := dstSess.(connector.Copier).CopyFrom(t.Context(), srcSess, "a.txt", "a.txt", srcObj); err != nil {
		t.Fatalf("CopyFrom over an existing object: %v", err)
	}
	got, err := os.ReadFile(filepath.Join(dstRoot, "a.txt"))
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "second" {
		t.Fatalf("destination = %q, want %q", got, "second")
	}
}

// TestCopyFromRoundTripsBinaryContent keeps the clone path honest about sizes: a
// clone that reported success without transferring would leave a zero-length or
// sparse file, and a byte-copy fallback with an off-by-one would only show up
// away from text-shaped inputs.
func TestCopyFromRoundTripsBinaryContent(t *testing.T) {
	srcRoot, dstRoot := t.TempDir(), t.TempDir()
	content := make([]byte, 1<<20)
	for i := range content {
		content[i] = byte(i * 31)
	}
	srcPath := filepath.Join(srcRoot, "blob.bin")
	if err := os.WriteFile(srcPath, content, 0o644); err != nil {
		t.Fatal(err)
	}

	srcSess := openSession(t, srcRoot)
	dstSess := openSession(t, dstRoot)
	srcObj, err := srcSess.Stat(t.Context(), "blob.bin")
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}

	if _, err := dstSess.(connector.Copier).CopyFrom(t.Context(), srcSess, "blob.bin", "blob.bin", srcObj); err != nil {
		t.Fatalf("CopyFrom: %v", err)
	}
	got, err := os.ReadFile(filepath.Join(dstRoot, "blob.bin"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, content) {
		t.Fatalf("content differs: got %d bytes, want %d", len(got), len(content))
	}

	// And the connector itself agrees about what it wrote.
	dstObj, err := dstSess.Stat(t.Context(), "blob.bin")
	if err != nil {
		t.Fatalf("Stat destination: %v", err)
	}
	if dstObj.Size != int64(len(content)) {
		t.Fatalf("destination Size = %d, want %d", dstObj.Size, len(content))
	}
}

// TestCopyFromRejectsForeignSession is the guard the engine relies on before it
// ever routes a same-backend copy here.
func TestCopyFromRejectsForeignSession(t *testing.T) {
	dstRoot := t.TempDir()
	dstSess := openSession(t, dstRoot)
	if _, err := dstSess.(connector.Copier).CopyFrom(t.Context(), notLocalSession{}, "k", "k", connector.Object{}); err == nil {
		t.Fatal("CopyFrom with a non-local session succeeded, want error")
	}
}

// notLocalSession is a Session from "somewhere else". Only its type matters —
// CopyFrom must refuse it before calling any method on it.
type notLocalSession struct{ connector.Session }

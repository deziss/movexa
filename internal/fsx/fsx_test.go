package fsx

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestRenameOverFileOpenForReading is the case every Commit implementation hits
// and every one of them failed on Windows before this package: replacing a file
// that a reader — a concurrent job, or the same job verifying what it just
// wrote — still has open. With os.OpenFile's sharing mask this is
// ERROR_ACCESS_DENIED; with FILE_SHARE_DELETE the rename succeeds and the
// existing reader keeps its original bytes.
func TestRenameOverFileOpenForReading(t *testing.T) {
	dir := t.TempDir()
	dst := filepath.Join(dir, "dst")
	src := filepath.Join(dir, "src")

	if err := os.WriteFile(dst, []byte("original"), 0o600); err != nil {
		t.Fatal(err)
	}
	held, err := Open(dst)
	if err != nil {
		t.Fatal(err)
	}
	defer held.Close()

	if err := os.WriteFile(src, []byte("replacement"), 0o600); err != nil {
		t.Fatal(err)
	}

	if err := Rename(src, dst); err != nil {
		t.Fatalf("Rename over an open destination: %v", err)
	}

	got, err := os.ReadFile(dst)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "replacement" {
		t.Errorf("destination = %q, want the renamed-in content", got)
	}

	// The point of POSIX semantics: an in-flight reader is not torn, it keeps
	// reading the bytes it opened.
	buf := make([]byte, len("original"))
	if n, err := held.Read(buf); err != nil && n == 0 {
		t.Fatalf("pre-existing reader lost its bytes: n=%d err=%v", n, err)
	}
	if string(buf[:]) != "original" {
		t.Errorf("pre-existing reader saw %q, want the content it opened", buf[:])
	}
}

// TestRenameOfOpenSource covers the resume path: NewWriter deliberately does not
// truncate a leftover staging file, so a resumed transfer can legitimately have
// two handles on it, and Commit must still be able to move it.
func TestRenameOfOpenSource(t *testing.T) {
	dir := t.TempDir()
	src := filepath.Join(dir, "staging")
	dst := filepath.Join(dir, "final")

	f, err := OpenFile(src, os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	if _, err := f.Write([]byte("payload")); err != nil {
		t.Fatal(err)
	}
	if err := f.Sync(); err != nil {
		t.Fatal(err)
	}

	if err := Rename(src, dst); err != nil {
		t.Fatalf("Rename of a still-open staging file: %v", err)
	}
	got, err := os.ReadFile(dst)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "payload" {
		t.Errorf("content = %q", got)
	}
}

func TestCreateTempIsUniqueAndShareDelete(t *testing.T) {
	dir := t.TempDir()

	names := map[string]bool{}
	for range 25 {
		f, err := CreateTemp(dir, ".movexa-partial-*")
		if err != nil {
			t.Fatal(err)
		}
		name := filepath.Base(f.Name())
		if names[name] {
			t.Fatalf("duplicate temp name %q", name)
		}
		names[name] = true
		if !strings.HasPrefix(name, ".movexa-partial-") {
			t.Errorf("name %q does not match the pattern", name)
		}
		// Opened read/write, unlike os.CreateTemp: Resume reopens staging files.
		if _, err := f.Write([]byte("x")); err != nil {
			t.Fatal(err)
		}
		if _, err := f.Seek(0, 0); err != nil {
			t.Fatal(err)
		}
		if _, err := f.Read(make([]byte, 1)); err != nil {
			t.Errorf("temp file is not readable: %v", err)
		}
		// And renamable while still open — the property that matters here.
		if err := Rename(f.Name(), filepath.Join(dir, "moved-"+name)); err != nil {
			t.Errorf("Rename of a live temp file: %v", err)
		}
		f.Close()
	}
}

func TestCreateTempRejectsSubdirectory(t *testing.T) {
	if _, err := CreateTemp(t.TempDir(), filepath.Join("sub", "*")); err == nil {
		t.Fatal("want an error for a pattern containing a separator")
	}
}

func TestOpenFileFlagSemantics(t *testing.T) {
	dir := t.TempDir()

	t.Run("missing file", func(t *testing.T) {
		if _, err := Open(filepath.Join(dir, "nope")); !os.IsNotExist(err) {
			t.Errorf("err = %v, want os.IsNotExist", err)
		}
	})

	t.Run("O_CREATE|O_EXCL refuses an existing file", func(t *testing.T) {
		p := filepath.Join(dir, "excl")
		if err := os.WriteFile(p, []byte("keep"), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := OpenFile(p, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600); !os.IsExist(err) {
			t.Errorf("err = %v, want os.IsExist", err)
		}
	})

	t.Run("no O_TRUNC means existing bytes survive", func(t *testing.T) {
		// The staging-file invariant connectors/local's NewWriter documents:
		// reopening must not destroy bytes a previous attempt wrote.
		p := filepath.Join(dir, "staging")
		if err := os.WriteFile(p, []byte("AAAA"), 0o600); err != nil {
			t.Fatal(err)
		}
		f, err := OpenFile(p, os.O_CREATE|os.O_WRONLY, 0o644)
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		if _, err := f.WriteAt([]byte("BB"), 4); err != nil {
			t.Fatal(err)
		}
		got, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		if string(got) != "AAAABB" {
			t.Errorf("content = %q, want AAAABB", got)
		}
	})

	t.Run("O_TRUNC truncates", func(t *testing.T) {
		p := filepath.Join(dir, "trunc")
		if err := os.WriteFile(p, []byte("some bytes"), 0o600); err != nil {
			t.Fatal(err)
		}
		f, err := OpenFile(p, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
		if err != nil {
			t.Fatal(err)
		}
		f.Close()
		if fi, err := os.Stat(p); err != nil || fi.Size() != 0 {
			t.Errorf("after O_TRUNC: %+v, %v", fi, err)
		}
	})

	t.Run("O_APPEND writes at the end", func(t *testing.T) {
		p := filepath.Join(dir, "append")
		if err := os.WriteFile(p, []byte("first\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		f, err := OpenFile(p, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.WriteString("second\n"); err != nil {
			t.Fatal(err)
		}
		f.Close()
		got, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		if string(got) != "first\nsecond\n" {
			t.Errorf("content = %q", got)
		}
	})

	t.Run("a directory opens for reading", func(t *testing.T) {
		// os.Open allows this; the raw CreateFile path must keep allowing it, or
		// every Stat-on-a-directory in the connectors breaks.
		f, err := Open(dir)
		if err != nil {
			t.Fatalf("Open(dir): %v", err)
		}
		f.Close()
	})

	t.Run("empty path", func(t *testing.T) {
		if _, err := Open(""); err == nil {
			t.Fatal("want an error")
		}
	})
}

func TestRenameErrorsAreNotRetried(t *testing.T) {
	// A missing source must fail promptly rather than after the retry budget.
	err := Rename(filepath.Join(t.TempDir(), "absent"), filepath.Join(t.TempDir(), "x"))
	if !os.IsNotExist(err) {
		t.Fatalf("err = %v, want os.IsNotExist", err)
	}
}

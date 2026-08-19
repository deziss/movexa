package qemu

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/deziss/movexa/pkg/connector"
)

func TestQEMUConnectorSchemeAndCapabilities(t *testing.T) {
	c := New()
	if c.Scheme() != "qemu" {
		t.Fatalf("expected scheme qemu, got %s", c.Scheme())
	}
	caps := c.Capabilities()
	if !caps.RandomRead || !caps.RandomWrite {
		t.Fatalf("expected RandomRead and RandomWrite to be true")
	}
	// PreservePerms means "Mode/UID/GID are meaningful and round-trip"
	// (pkg/connector's Caps doc). This connector reports UID/GID as -1,
	// implements no connector.Metadataer, and never applies Mode on write,
	// so claiming it would be over-reporting — the one direction
	// docs/CONNECTOR_GUIDE.md warns is dangerous rather than merely slow.
	if caps.PreservePerms {
		t.Fatal("PreservePerms is claimed but no Metadataer is implemented and UID/GID are always -1")
	}
}

// TestQEMUSingleFileEndpoint covers the single-disk-image endpoint form the
// package doc advertises ("or a single disk image file"), end to end. It used
// to be entirely broken: the session was rooted at the image FILE, so
// Discover yielded a key that every other method then resolved against that
// file — "qemu: stat vm1.qcow2: not a directory".
func TestQEMUSingleFileEndpoint(t *testing.T) {
	tmpDir := t.TempDir()
	img := filepath.Join(tmpDir, "vm1.qcow2")
	data := []byte("QCOW2_SINGLE_FILE_ENDPOINT_BYTES")
	if err := os.WriteFile(img, data, 0o644); err != nil {
		t.Fatal(err)
	}

	c := New()
	ctx := context.Background()
	sess, err := c.Open(ctx, connector.Endpoint{Scheme: "qemu", Path: img})
	if err != nil {
		t.Fatalf("Open(single image) failed: %v", err)
	}
	defer sess.Close()

	// The session must be rooted at the containing DIRECTORY, with the image
	// remembered as a single-file key — the same shape connectors/local uses.
	qs, ok := sess.(*Session)
	if !ok {
		t.Fatalf("Open returned %T, want *qemu.Session", sess)
	}
	if qs.root != tmpDir || qs.singleFile != "vm1.qcow2" {
		t.Fatalf("session root=%q singleFile=%q, want root=%q singleFile=%q", qs.root, qs.singleFile, tmpDir, "vm1.qcow2")
	}

	// Discover yields exactly one key...
	var keys []string
	for obj, err := range sess.Discover(ctx, connector.DiscoverOpts{}) {
		if err != nil {
			t.Fatalf("Discover yielded error: %v", err)
		}
		keys = append(keys, obj.Key)
	}
	if len(keys) != 1 || keys[0] != "vm1.qcow2" {
		t.Fatalf("Discover keys = %v, want [vm1.qcow2]", keys)
	}

	// ...and every other method must be able to serve that same key.
	stat, err := sess.Stat(ctx, keys[0])
	if err != nil {
		t.Fatalf("Stat(%q) (the key Discover just yielded): %v", keys[0], err)
	}
	if stat.Size != int64(len(data)) {
		t.Fatalf("Stat size = %d, want %d", stat.Size, len(data))
	}
	// Some format must be reported: the extension-derived one, or whatever
	// qemu-img says when it's on PATH (it inspects real headers, so for a
	// dummy payload named .qcow2 it correctly answers "raw" — the assertion
	// here is that metadata reached the caller at all, not which of the two
	// sources won).
	if stat.Meta["format"] == "" {
		t.Fatalf("Stat meta = %v, want a format entry", stat.Meta)
	}

	r, err := sess.NewReader(ctx, keys[0], 0, 0)
	if err != nil {
		t.Fatalf("NewReader(%q): %v", keys[0], err)
	}
	defer r.Close()
	got, err := io.ReadAll(r)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if string(got) != string(data) {
		t.Fatalf("read %q, want %q", got, data)
	}

	// A single-image endpoint used as a DESTINATION has to work too — same
	// NewWriter path, same key.
	replacement := []byte("REPLACEMENT_IMAGE_BYTES_0123456789")
	w, err := sess.NewWriter(ctx, keys[0], 0, int64(len(replacement)), connector.Object{})
	if err != nil {
		t.Fatalf("NewWriter(%q): %v", keys[0], err)
	}
	if _, err := w.Write(replacement); err != nil {
		t.Fatalf("Write: %v", err)
	}
	obj, err := w.Commit(ctx)
	if err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if obj.Size != int64(len(replacement)) {
		t.Fatalf("committed size = %d, want %d", obj.Size, len(replacement))
	}
	onDisk, err := os.ReadFile(img)
	if err != nil {
		t.Fatal(err)
	}
	if string(onDisk) != string(replacement) {
		t.Fatalf("on-disk image = %q, want %q", onDisk, replacement)
	}
}

func TestQEMUOpenAndDiscover(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "movexa-qemu-test-*")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(tmpDir)

	// Create dummy disk images
	img1 := filepath.Join(tmpDir, "vm1.qcow2")
	img2 := filepath.Join(tmpDir, "vm2.vmdk")
	txt := filepath.Join(tmpDir, "notes.txt") // should be ignored

	if err := os.WriteFile(img1, []byte("QCOW2_HEADER_DUMMY_DATA_12345"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(img2, []byte("VMDK_HEADER_DUMMY_DATA_67890"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(txt, []byte("ignored text file"), 0o644); err != nil {
		t.Fatal(err)
	}

	c := New()
	ctx := context.Background()

	sess, err := c.Open(ctx, connector.Endpoint{Scheme: "qemu", Path: tmpDir})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer sess.Close()

	found := make(map[string]bool)
	for obj, err := range sess.Discover(ctx, connector.DiscoverOpts{}) {
		if err != nil {
			t.Fatalf("Discover yielded error: %v", err)
		}
		found[obj.Key] = true
	}

	if !found["vm1.qcow2"] {
		t.Errorf("Discover missing vm1.qcow2")
	}
	if !found["vm2.vmdk"] {
		t.Errorf("Discover missing vm2.vmdk")
	}
	if found["notes.txt"] {
		t.Errorf("Discover should have ignored non-disk file notes.txt")
	}
}

func TestQEMUReadWriteStat(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "movexa-qemu-rw-*")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(tmpDir)

	c := New()
	ctx := context.Background()

	sess, err := c.Open(ctx, connector.Endpoint{Scheme: "qemu", Path: tmpDir})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer sess.Close()

	key := "test-vm.raw"
	data := []byte("HEADER_RAW_DISK_BYTES_99999")

	// Write
	w, err := sess.NewWriter(ctx, key, 0, int64(len(data)), connector.Object{})
	if err != nil {
		t.Fatalf("NewWriter failed: %v", err)
	}
	if _, err := w.Write(data); err != nil {
		t.Fatalf("Write failed: %v", err)
	}
	obj, err := w.Commit(ctx)
	if err != nil {
		t.Fatalf("Commit failed: %v", err)
	}
	if obj.Size != int64(len(data)) {
		t.Fatalf("expected size %d, got %d", len(data), obj.Size)
	}

	// Stat
	statObj, err := sess.Stat(ctx, key)
	if err != nil {
		t.Fatalf("Stat failed: %v", err)
	}
	if statObj.Meta["format"] != "raw" {
		t.Fatalf("expected meta format raw, got %s", statObj.Meta["format"])
	}

	// Read
	r, err := sess.NewReader(ctx, key, 0, int64(len(data)))
	if err != nil {
		t.Fatalf("NewReader failed: %v", err)
	}
	defer r.Close()

	readBytes, err := io.ReadAll(r)
	if err != nil {
		t.Fatalf("ReadAll failed: %v", err)
	}
	if string(readBytes) != string(data) {
		t.Fatalf("expected data %q, got %q", string(data), string(readBytes))
	}
}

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

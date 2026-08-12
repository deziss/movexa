package vmware

import (
	"context"
	"os"
	"testing"

	"github.com/deziss/movexa/pkg/connector"
)

func TestVMwareConnectorSchemeAndCapabilities(t *testing.T) {
	c := New()
	if c.Scheme() != "vmware" {
		t.Fatalf("expected scheme vmware, got %s", c.Scheme())
	}
	caps := c.Capabilities()
	if !caps.RandomRead {
		t.Fatalf("expected RandomRead to be true")
	}
}

func TestVMwareOpenFailsGracefullyWithoutServer(t *testing.T) {
	c := New()
	ctx := context.Background()

	ep := connector.Endpoint{
		Scheme: "vmware",
		Host:   "127.0.0.1:55439", // Non-listening port
		Path:   "/ha-datacenter/my-vm",
		Params: map[string]string{"insecure": "true"},
	}
	_, err := c.Open(ctx, ep)
	if err == nil {
		t.Fatalf("expected error when connecting to unreachable vmware port")
	}
}

func TestVMwareOpenWithEnvSecret(t *testing.T) {
	os.Setenv("TEST_VMWARE_PASS", "secret123")
	defer os.Unsetenv("TEST_VMWARE_PASS")

	c := New()
	ctx := context.Background()

	ep := connector.Endpoint{
		Scheme: "vmware",
		Host:   "root@127.0.0.1:55439",
		Path:   "/ha-datacenter/my-vm",
		Secret: "env:TEST_VMWARE_PASS",
		Params: map[string]string{"insecure": "true"},
	}
	_, err := c.Open(ctx, ep)
	if err == nil {
		t.Fatalf("expected ping error on unreachable port")
	}
}

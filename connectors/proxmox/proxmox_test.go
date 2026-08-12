package proxmox

import (
	"context"
	"os"
	"testing"

	"github.com/deziss/movexa/pkg/connector"
)

func TestProxmoxConnectorSchemeAndCapabilities(t *testing.T) {
	c := New()
	if c.Scheme() != "proxmox" {
		t.Fatalf("expected scheme proxmox, got %s", c.Scheme())
	}
	caps := c.Capabilities()
	if caps.RandomRead || caps.RandomWrite {
		t.Fatalf("expected RandomRead and RandomWrite to be false")
	}
}

func TestProxmoxOpenFailsGracefullyWithoutServer(t *testing.T) {
	c := New()
	ctx := context.Background()

	ep := connector.Endpoint{
		Scheme: "proxmox",
		Host:   "127.0.0.1:55437", // Non-listening port
		Path:   "/pve/100",
		Params: map[string]string{"insecure": "true"},
	}
	_, err := c.Open(ctx, ep)
	if err == nil {
		t.Fatalf("expected error when connecting to unreachable proxmox port")
	}
}

func TestProxmoxOpenWithEnvSecret(t *testing.T) {
	os.Setenv("TEST_PVE_TOKEN", "USER@pve!token=secret123")
	defer os.Unsetenv("TEST_PVE_TOKEN")

	c := New()
	ctx := context.Background()

	ep := connector.Endpoint{
		Scheme: "proxmox",
		Host:   "127.0.0.1:55437",
		Path:   "/pve/100",
		Secret: "env:TEST_PVE_TOKEN",
		Params: map[string]string{"insecure": "true"},
	}
	_, err := c.Open(ctx, ep)
	if err == nil {
		t.Fatalf("expected ping error on unreachable port")
	}
}

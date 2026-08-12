package pvc

import (
	"context"
	"testing"

	"github.com/deziss/movexa/pkg/connector"
)

func TestConnectorSchemeAndCapabilities(t *testing.T) {
	c := New()
	if c.Scheme() != "pvc" {
		t.Fatalf("expected scheme pvc, got %s", c.Scheme())
	}
	caps := c.Capabilities()
	if caps.RandomRead || caps.RandomWrite {
		t.Fatalf("expected RandomRead/RandomWrite to be false")
	}
}

func TestOpenRequiresPVCName(t *testing.T) {
	c := New()
	ctx := context.Background()

	// Missing PVC name
	ep := connector.Endpoint{Scheme: "pvc", Host: "default", Path: "/"}
	_, err := c.Open(ctx, ep)
	if err == nil {
		t.Fatalf("expected error for empty PVC name")
	}
}

func TestOpenFailsGracefullyWithoutCluster(t *testing.T) {
	c := New()
	ctx := context.Background()

	ep := connector.Endpoint{
		Scheme: "pvc",
		Host:   "default",
		Path:   "/test-pvc",
		Params: map[string]string{"kubeconfig": "/nonexistent/path/kubeconfig"},
	}
	_, err := c.Open(ctx, ep)
	if err == nil {
		t.Fatalf("expected error when opening against nonexistent kubeconfig")
	}
}

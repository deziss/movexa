package mongodb

import (
	"context"
	"os"
	"testing"

	"github.com/deziss/movexa/pkg/connector"
)

func TestMongoDBConnectorSchemeAndCapabilities(t *testing.T) {
	c := New()
	if c.Scheme() != "mongodb" {
		t.Fatalf("expected scheme mongodb, got %s", c.Scheme())
	}
	caps := c.Capabilities()
	if caps.RandomRead || caps.RandomWrite {
		t.Fatalf("expected RandomRead and RandomWrite to be false")
	}
}

func TestMongoDBOpenFailsGracefullyWithoutServer(t *testing.T) {
	c := New()
	ctx := context.Background()

	ep := connector.Endpoint{
		Scheme: "mongodb",
		Host:   "127.0.0.1:55436", // Non-listening port
		Path:   "test_db",
	}
	_, err := c.Open(ctx, ep)
	if err == nil {
		t.Fatalf("expected error when connecting to unreachable mongodb port")
	}
}

func TestMongoDBOpenWithEnvSecret(t *testing.T) {
	os.Setenv("TEST_MONGO_PASS", "secret123")
	defer os.Unsetenv("TEST_MONGO_PASS")

	c := New()
	ctx := context.Background()

	ep := connector.Endpoint{
		Scheme: "mongodb",
		Host:   "user@127.0.0.1:55436",
		Path:   "test_db",
		Secret: "env:TEST_MONGO_PASS",
	}
	_, err := c.Open(ctx, ep)
	if err == nil {
		t.Fatalf("expected ping error on unreachable port")
	}
}

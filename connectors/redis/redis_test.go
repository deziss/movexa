package redis

import (
	"context"
	"os"
	"testing"

	"github.com/deziss/movexa/pkg/connector"
)

func TestRedisConnectorSchemeAndCapabilities(t *testing.T) {
	c := New()
	if c.Scheme() != "redis" {
		t.Fatalf("expected scheme redis, got %s", c.Scheme())
	}
	caps := c.Capabilities()
	if caps.RandomRead || caps.RandomWrite {
		t.Fatalf("expected RandomRead and RandomWrite to be false")
	}
}

func TestRedisOpenFailsGracefullyWithoutServer(t *testing.T) {
	c := New()
	ctx := context.Background()

	ep := connector.Endpoint{
		Scheme: "redis",
		Host:   "127.0.0.1:55434", // Non-listening port
		Path:   "0",
	}
	_, err := c.Open(ctx, ep)
	if err == nil {
		t.Fatalf("expected error when connecting to unreachable redis port")
	}
}

func TestRedisOpenWithEnvSecret(t *testing.T) {
	os.Setenv("TEST_REDIS_PASS", "secret123")
	defer os.Unsetenv("TEST_REDIS_PASS")

	c := New()
	ctx := context.Background()

	ep := connector.Endpoint{
		Scheme: "redis",
		Host:   "127.0.0.1:55434",
		Path:   "0",
		Secret: "env:TEST_REDIS_PASS",
	}
	_, err := c.Open(ctx, ep)
	if err == nil {
		t.Fatalf("expected ping error on unreachable port")
	}
}

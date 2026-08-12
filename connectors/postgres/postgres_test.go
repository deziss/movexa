package postgres

import (
	"context"
	"os"
	"testing"

	"github.com/deziss/movexa/pkg/connector"
)

func TestPostgresConnectorSchemeAndCapabilities(t *testing.T) {
	c := New()
	if c.Scheme() != "postgres" {
		t.Fatalf("expected scheme postgres, got %s", c.Scheme())
	}
	caps := c.Capabilities()
	if caps.RandomRead || caps.RandomWrite {
		t.Fatalf("expected RandomRead and RandomWrite to be false")
	}
}

func TestPostgresOpenFailsGracefullyWithoutDatabase(t *testing.T) {
	c := New()
	ctx := context.Background()

	ep := connector.Endpoint{
		Scheme: "postgres",
		Host:   "127.0.0.1:55433",
		Path:   "movexa_db_nonexistent",
		Params: map[string]string{"sslmode": "disable"},
	}
	_, err := c.Open(ctx, ep)
	if err == nil {
		t.Fatalf("expected error when connecting to unreachable postgres port")
	}
}

func TestPostgresOpenWithEnvSecret(t *testing.T) {
	os.Setenv("TEST_PG_PASS", "secret123")
	defer os.Unsetenv("TEST_PG_PASS")

	c := New()
	ctx := context.Background()

	ep := connector.Endpoint{
		Scheme: "postgres",
		Host:   "127.0.0.1:55433",
		Path:   "movexa_db",
		Secret: "env:TEST_PG_PASS",
		Params: map[string]string{"sslmode": "disable"},
	}
	_, err := c.Open(ctx, ep)
	if err == nil {
		t.Fatalf("expected ping error on unreachable port")
	}
}

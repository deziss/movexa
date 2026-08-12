package mysql

import (
	"context"
	"os"
	"testing"

	"github.com/deziss/movexa/pkg/connector"
)

func TestMySQLConnectorSchemeAndCapabilities(t *testing.T) {
	c := New()
	if c.Scheme() != "mysql" {
		t.Fatalf("expected scheme mysql, got %s", c.Scheme())
	}
	caps := c.Capabilities()
	if caps.RandomRead || caps.RandomWrite {
		t.Fatalf("expected RandomRead and RandomWrite to be false")
	}
}

func TestMySQLOpenFailsGracefullyWithoutDatabase(t *testing.T) {
	c := New()
	ctx := context.Background()

	ep := connector.Endpoint{
		Scheme: "mysql",
		Host:   "127.0.0.1:55435", // Non-listening port
		Path:   "test_db",
	}
	_, err := c.Open(ctx, ep)
	if err == nil {
		t.Fatalf("expected error when connecting to unreachable mysql port")
	}
}

func TestMySQLOpenWithEnvSecret(t *testing.T) {
	os.Setenv("TEST_MYSQL_PASS", "secret123")
	defer os.Unsetenv("TEST_MYSQL_PASS")

	c := New()
	ctx := context.Background()

	ep := connector.Endpoint{
		Scheme: "mysql",
		Host:   "127.0.0.1:55435",
		Path:   "test_db",
		Secret: "env:TEST_MYSQL_PASS",
	}
	_, err := c.Open(ctx, ep)
	if err == nil {
		t.Fatalf("expected ping error on unreachable port")
	}
}

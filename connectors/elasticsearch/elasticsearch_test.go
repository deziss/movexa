package elasticsearch

import (
	"context"
	"os"
	"testing"

	"github.com/deziss/movexa/pkg/connector"
)

func TestElasticsearchConnectorSchemeAndCapabilities(t *testing.T) {
	c := New()
	if c.Scheme() != "elasticsearch" {
		t.Fatalf("expected scheme elasticsearch, got %s", c.Scheme())
	}
	caps := c.Capabilities()
	if caps.RandomRead || caps.RandomWrite {
		t.Fatalf("expected RandomRead and RandomWrite to be false")
	}
}

func TestElasticsearchOpenFailsGracefullyWithoutServer(t *testing.T) {
	c := New()
	ctx := context.Background()

	ep := connector.Endpoint{
		Scheme: "elasticsearch",
		Host:   "127.0.0.1:55438", // Non-listening port
		Path:   "my_index",
		Params: map[string]string{"insecure": "true"},
	}
	_, err := c.Open(ctx, ep)
	if err == nil {
		t.Fatalf("expected error when connecting to unreachable elasticsearch port")
	}
}

func TestElasticsearchOpenWithEnvSecret(t *testing.T) {
	os.Setenv("TEST_ES_PASS", "secret123")
	defer os.Unsetenv("TEST_ES_PASS")

	c := New()
	ctx := context.Background()

	ep := connector.Endpoint{
		Scheme: "elasticsearch",
		Host:   "elastic@127.0.0.1:55438",
		Path:   "my_index",
		Secret: "env:TEST_ES_PASS",
		Params: map[string]string{"insecure": "true"},
	}
	_, err := c.Open(ctx, ep)
	if err == nil {
		t.Fatalf("expected ping error on unreachable port")
	}
}

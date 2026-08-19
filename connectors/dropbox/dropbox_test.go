package dropbox_test

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	dropboxconn "github.com/deziss/movexa/connectors/dropbox"
	"github.com/deziss/movexa/pkg/connector"
)

// See connectors/drive/drive_test.go's doc comment: no open-source Dropbox
// emulator exists, so this tests the config-param contract and the real
// connector_config lookup path, not a live OAuth round-trip.
func testDBURL(t *testing.T) string {
	t.Helper()
	url := os.Getenv("MOVEXA_TEST_DB_URL")
	if url == "" {
		url = "postgres://movexa:movexa@localhost:55432/movexa_db?sslmode=disable"
	}
	return url
}

func TestOpenRequiresConfigParam(t *testing.T) {
	c := dropboxconn.New()
	_, err := c.Open(context.Background(), connector.Endpoint{Scheme: "dropbox", Path: "/x"})
	if err == nil {
		t.Fatal("Open with no config param: expected an error, got none")
	}
	if !strings.Contains(err.Error(), "config") {
		t.Fatalf("Open with no config param: error %q does not mention the missing config param", err)
	}
}

func TestOpenFailsClearlyForMissingConnectorConfig(t *testing.T) {
	dbURL := testDBURL(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	t.Setenv("MOVEXA_DB_URL", dbURL)
	c := dropboxconn.New()
	_, err := c.Open(ctx, connector.Endpoint{
		Scheme: "dropbox",
		Path:   "/x",
		Params: map[string]string{"config": "does-not-exist-" + t.Name()},
	})
	if err == nil {
		t.Fatal("Open against a nonexistent connector config: expected an error, got none")
	}
	if strings.Contains(err.Error(), "connect") && strings.Contains(err.Error(), "refused") {
		t.Skipf("no reachable test Postgres at %s: %v", dbURL, err)
	}
	if !strings.Contains(err.Error(), "no such connector config") {
		t.Fatalf("Open against a nonexistent connector config: error = %q, want it to mention \"no such connector config\"", err)
	}
}

func TestScheme(t *testing.T) {
	if got := dropboxconn.New().Scheme(); got != "dropbox" {
		t.Fatalf("Scheme() = %q, want dropbox", got)
	}
}

func TestCapabilities(t *testing.T) {
	caps := dropboxconn.New().Capabilities()
	if !caps.ServerCopy {
		t.Error("Capabilities().ServerCopy = false, want true (Dropbox supports server-side copy)")
	}
	if caps.NativeHash != connector.HashNone {
		t.Errorf("Capabilities().NativeHash = %v, want HashNone — Dropbox's real native hash has no HashAlgo constant, see this package's doc comment", caps.NativeHash)
	}
	if caps.Multipart {
		t.Error("Capabilities().Multipart = true, want false (see connectors/rclonefs's package doc comment)")
	}
}

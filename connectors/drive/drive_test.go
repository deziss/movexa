package drive_test

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	driveconn "github.com/deziss/movexa/connectors/drive"
	"github.com/deziss/movexa/pkg/connector"
)

// There is no open-source Google Drive emulator, unlike Azurite/
// fake-gcs-server for connectors/azureblob and connectors/gcs — real
// end-to-end coverage needs a live authorized Google account, which this
// environment doesn't have (see docs/DEFERRED.md). What IS tested here
// without one: the config-param contract, and — against a real
// connector_config table — that connectors/rclonefs.LoadOAuthConfig's
// database lookup genuinely works and fails clearly when a config is
// missing, exercising the actual wiring this connector shares with
// dropbox/onedrive up to (but not including) constructing a live rclone
// fs.Fs, which needs a real token this environment doesn't have.
func testDBURL(t *testing.T) string {
	t.Helper()
	url := os.Getenv("MOVEXA_TEST_DB_URL")
	if url == "" {
		url = "postgres://movexa:movexa@localhost:55432/movexa_db?sslmode=disable"
	}
	return url
}

func TestOpenRequiresConfigParam(t *testing.T) {
	c := driveconn.New()
	_, err := c.Open(context.Background(), connector.Endpoint{Scheme: "drive", Path: "/x"})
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

	// Cheap reachability probe before asserting on Open's error message —
	// same skip-if-unreachable convention every other connector's tests
	// use, just via a plain dial since this package has no store handle of
	// its own to probe with.
	t.Setenv("MOVEXA_DB_URL", dbURL)
	c := driveconn.New()
	_, err := c.Open(ctx, connector.Endpoint{
		Scheme: "drive",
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
	if got := driveconn.New().Scheme(); got != "drive" {
		t.Fatalf("Scheme() = %q, want drive", got)
	}
}

func TestCapabilities(t *testing.T) {
	caps := driveconn.New().Capabilities()
	if !caps.ServerCopy {
		t.Error("Capabilities().ServerCopy = false, want true (Google Drive supports server-side copy)")
	}
	if caps.Multipart {
		t.Error("Capabilities().Multipart = true, want false (see connectors/rclonefs's package doc comment)")
	}
	if caps.RandomWrite {
		t.Error("Capabilities().RandomWrite = true, want false (see connectors/rclonefs's package doc comment)")
	}
}

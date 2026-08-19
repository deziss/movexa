package mysql

import (
	"context"
	"fmt"
	"io"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/deziss/movexa/pkg/connector"
)

// testSession dials a real dev MySQL (export MOVEXA_TEST_MYSQL_HOST to
// override), skipping entirely if unreachable — same convention every
// other connector's tests use.
func testSession(t *testing.T) connector.Session {
	t.Helper()
	host := envOr("MOVEXA_TEST_MYSQL_HOST", "root:test@127.0.0.1:33061")
	c := New()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	sess, err := c.Open(ctx, connector.Endpoint{Scheme: "mysql", Host: host, Path: "testdb"})
	if err != nil {
		t.Skipf("no reachable test MySQL at %s: %v", host, err)
	}
	t.Cleanup(func() { sess.Close() })
	return sess
}

func envOr(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}

// TestReadWriteRoundTrip proves NewReader's CSV output is byte-consumable
// by Commit's INSERT logic — the actual bug (the old mysqldump-absent
// fallback fetched rows but never iterated them, silently transferring
// zero data) can only be caught by really moving rows through both sides
// against a real server.
func TestReadWriteRoundTrip(t *testing.T) {
	sess := testSession(t)
	ctx := context.Background()
	mysqlSess := sess.(*Session)

	suffix := fmt.Sprintf("%d", time.Now().UnixNano())
	srcTable := "src_" + suffix
	dstTable := "dst_" + suffix
	ddl := fmt.Sprintf(
		"CREATE TABLE `%s` (id INT, name VARCHAR(50), note VARCHAR(50)); "+
			"INSERT INTO `%s` VALUES (1, 'Alice', 'hello, \"world\"'), (2, 'Bob', NULL); "+
			"CREATE TABLE `%s` (id INT, name VARCHAR(50), note VARCHAR(50))",
		srcTable, srcTable, dstTable,
	)
	for _, stmt := range splitStatements(ddl) {
		if _, err := mysqlSess.db.ExecContext(ctx, stmt); err != nil {
			t.Fatalf("test DDL setup (%q): %v", stmt, err)
		}
	}

	r, err := sess.NewReader(ctx, srcTable+".sql", 0, 0)
	if err != nil {
		t.Fatalf("NewReader: %v", err)
	}
	csvBytes, err := io.ReadAll(r)
	r.Close()
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if len(csvBytes) == 0 {
		t.Fatal("NewReader produced no bytes")
	}

	w, err := sess.NewWriter(ctx, dstTable+".sql", 0, int64(len(csvBytes)), connector.Object{})
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	if _, err := w.Write(csvBytes); err != nil {
		t.Fatalf("Write: %v", err)
	}
	if _, err := w.Commit(ctx); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	var count int
	if err := mysqlSess.db.QueryRowContext(ctx, "SELECT count(*) FROM `"+dstTable+"`").Scan(&count); err != nil {
		t.Fatalf("verify count: %v", err)
	}
	if count != 2 {
		t.Fatalf("destination table has %d rows, want 2", count)
	}
	var name string
	if err := mysqlSess.db.QueryRowContext(ctx, "SELECT name FROM `"+dstTable+"` WHERE id = 1").Scan(&name); err != nil {
		t.Fatalf("verify row: %v", err)
	}
	if name != "Alice" {
		t.Fatalf("row id=1 name = %q, want Alice", name)
	}

	_, _ = mysqlSess.db.ExecContext(ctx, "DROP TABLE IF EXISTS `"+srcTable+"`, `"+dstTable+"`")
}

// splitStatements is a tiny helper since database/sql's mysql driver
// doesn't support multi-statement Exec by default — good enough for this
// test's own fixed DDL, not a general SQL splitter.
func splitStatements(sql string) []string {
	return strings.Split(sql, ";")
}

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

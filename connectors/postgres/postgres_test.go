package postgres

import (
	"context"
	"fmt"
	"io"
	"os"
	"testing"
	"time"

	"github.com/deziss/movexa/pkg/connector"
)

// testSession dials a real dev Postgres (see docker-compose.yml or export
// MOVEXA_TEST_PG_HOST), skipping entirely if unreachable — same convention
// every other connector's tests use.
func testSession(t *testing.T) connector.Session {
	t.Helper()
	// Open() reconstructs the DSN via Endpoint.String() (scheme+host+path
	// only — no userinfo, no query string) and applies ep.Secret as a
	// password on top, so credentials have to be embedded directly in
	// Host ("user:pass@host:port") the same way connectors/mysql's own
	// buildDSN expects — Params["user"]/["password"] are not read at all.
	host := envOr("MOVEXA_TEST_PG_HOST", "movexa:movexa@127.0.0.1:55432")
	db := envOr("MOVEXA_TEST_PG_DB", "movexa_db")
	c := New()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	sess, err := c.Open(ctx, connector.Endpoint{Scheme: "postgres", Host: host, Path: db})
	if err != nil {
		t.Skipf("no reachable test Postgres at %s: %v", host, err)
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

// TestReadWriteRoundTrip proves NewReader's COPY ... TO STDOUT output is
// byte-consumable by Commit's COPY ... FROM STDIN — the actual bug this
// connector had (the old pg_dump-absent fallback produced CSV that
// Commit then tried to execute as SQL) can only be caught by really moving
// bytes through both sides against a real server, not by asserting on
// error strings against an unreachable port like this file's other tests.
func TestReadWriteRoundTrip(t *testing.T) {
	sess := testSession(t)
	ctx := context.Background()
	pgSess := sess.(*Session)

	suffix := fmt.Sprintf("%d", time.Now().UnixNano())
	srcTable := "src_" + suffix
	dstTable := "dst_" + suffix
	ddl := fmt.Sprintf(`
		CREATE TABLE public.%s (id int, name text, note text);
		INSERT INTO public.%s VALUES (1, 'Alice', 'hello, "world"'), (2, 'Bob', NULL);
		CREATE TABLE public.%s (id int, name text, note text);
	`, srcTable, srcTable, dstTable)
	if _, err := pgSess.pool.Exec(ctx, ddl); err != nil {
		t.Fatalf("test DDL setup: %v", err)
	}

	r, err := sess.NewReader(ctx, "public/"+srcTable+".sql", 0, 0)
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

	w, err := sess.NewWriter(ctx, "public/"+dstTable+".sql", 0, int64(len(csvBytes)), connector.Object{})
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
	if err := pgSess.pool.QueryRow(ctx, "SELECT count(*) FROM public."+dstTable).Scan(&count); err != nil {
		t.Fatalf("verify count: %v", err)
	}
	if count != 2 {
		t.Fatalf("destination table has %d rows, want 2", count)
	}
	var name string
	if err := pgSess.pool.QueryRow(ctx, "SELECT name FROM public."+dstTable+" WHERE id = 1").Scan(&name); err != nil {
		t.Fatalf("verify row: %v", err)
	}
	if name != "Alice" {
		t.Fatalf("row id=1 name = %q, want Alice", name)
	}

	_, _ = pgSess.pool.Exec(ctx, fmt.Sprintf("DROP TABLE IF EXISTS public.%s, public.%s", srcTable, dstTable))
}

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

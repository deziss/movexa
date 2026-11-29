// Package postgres implements the postgres:// and postgresql:// connector
// for PostgreSQL database schema and data migration, using pgx/v5 and native
// SQL/pg_dump streaming. See docs/CONNECTOR_GUIDE.md for the general
// connector-writing pattern.
//
// # Endpoint URI
//
// postgres://[user:pass@]host[:port]/dbname[?sslmode=disable&...]
//
// # Credentials
//
// Credentials resolved via SecretRef ("env:MOVEXA_PG_PASSWORD" or secret in URI).
package postgres

import (
	"context"
	"fmt"
	"io"
	"iter"
	"os"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/deziss/movexa/internal/secret"
	"github.com/deziss/movexa/pkg/connector"
)

// Connector is the postgres:// connector.
type Connector struct{}

func New() *Connector { return &Connector{} }

func (c *Connector) Scheme() connector.Scheme { return "postgres" }

func (c *Connector) Capabilities() connector.Caps {
	return connector.Caps{
		RandomRead:  false, // logical SQL/pg_dump streaming
		RandomWrite: false,
		ServerCopy:  false,
		Multipart:   false,
		NativeHash:  connector.HashNone,
		Location:    connector.LocalityLAN,
	}
}

func init() { connector.Register(New()) }

func (c *Connector) Open(ctx context.Context, ep connector.Endpoint) (connector.Session, error) {
	connStr := ep.String()
	if ep.Scheme != "postgres" && ep.Scheme != "postgresql" {
		connStr = "postgres://" + strings.TrimPrefix(connStr, ep.Scheme+"://")
	}

	cfg, err := pgxpool.ParseConfig(connStr)
	if err != nil {
		return nil, fmt.Errorf("postgres: parse endpoint %s: %w", ep, err)
	}

	// Best-effort by existing contract: an unresolvable reference leaves the
	// password already in the connection string in place rather than failing
	// Open. Delegating to internal/secret is what adds file: and vault:.
	if ep.Secret != "" {
		if resolved, rerr := secret.NewResolver().ResolveRef(ctx, ep.Secret); rerr == nil && resolved != "" {
			cfg.ConnConfig.Password = resolved
		}
	}

	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("postgres: connect pool: %w", err)
	}

	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("postgres: ping %s: %w", cfg.ConnConfig.Host, err)
	}

	return &Session{
		pool:    pool,
		dbName:  cfg.ConnConfig.Database,
		connStr: connStr,
	}, nil
}

// Session is a live postgres:// session.
type Session struct {
	pool    *pgxpool.Pool
	dbName  string
	connStr string
}

func (s *Session) Close() error {
	s.pool.Close()
	return nil
}

func (s *Session) Discover(ctx context.Context, opts connector.DiscoverOpts) iter.Seq2[connector.Object, error] {
	return func(yield func(connector.Object, error) bool) {
		query := `
			SELECT table_schema, table_name, pg_total_relation_size(quote_ident(table_schema) || '.' || quote_ident(table_name))
			FROM information_schema.tables
			WHERE table_schema NOT IN ('pg_catalog', 'information_schema')
			  AND table_type = 'BASE TABLE'
		`
		rows, err := s.pool.Query(ctx, query)
		if err != nil {
			yield(connector.Object{}, fmt.Errorf("postgres: discover tables: %w", err))
			return
		}
		defer rows.Close()

		for rows.Next() {
			var schema, table string
			var totalBytes int64
			if err := rows.Scan(&schema, &table, &totalBytes); err != nil {
				yield(connector.Object{}, fmt.Errorf("postgres: scan table row: %w", err))
				return
			}

			key := fmt.Sprintf("%s/%s.sql", schema, table)
			if opts.Prefix != "" && !strings.HasPrefix(key, opts.Prefix) {
				continue
			}

			obj := connector.Object{
				Key:     key,
				Kind:    connector.KindFile,
				Size:    totalBytes,
				ModTime: time.Now(),
				Meta: map[string]string{
					"schema": schema,
					"table":  table,
					"type":   "table",
				},
			}

			if !yield(obj, nil) {
				return
			}
		}
	}
}

func (s *Session) Stat(ctx context.Context, key string) (connector.Object, error) {
	schema, table, err := splitKey(key)
	if err != nil {
		return connector.Object{}, err
	}

	var totalBytes int64
	query := `SELECT pg_total_relation_size(quote_ident($1) || '.' || quote_ident($2))`
	if err := s.pool.QueryRow(ctx, query, schema, table).Scan(&totalBytes); err != nil {
		if err == pgx.ErrNoRows {
			return connector.Object{}, fmt.Errorf("%w: %s", connector.ErrNotFound, key)
		}
		return connector.Object{}, fmt.Errorf("postgres: stat %s: %w", key, err)
	}

	return connector.Object{
		Key:     key,
		Kind:    connector.KindFile,
		Size:    totalBytes,
		ModTime: time.Now(),
		Meta: map[string]string{
			"schema": schema,
			"table":  table,
		},
	}, nil
}

// NewReader streams table data via Postgres's native COPY protocol
// (COPY ... TO STDOUT), not by shelling out to pg_dump. The two used to
// diverge — the pg_dump branch produced this table's data as its own
// dump format (or, when pg_dump wasn't on PATH, a fallback that produced
// CSV) while Writer.Commit always executed whatever bytes it received as
// raw SQL. CSV piped into a SQL executor is a syntax error, not data —
// and pg_dump is absent from deploy/Dockerfile's distroless runtime image,
// so the CSV-into-SQL-exec path was the one every real deployment actually
// hit. COPY is now the ONLY path, on both read and write (see
// NewWriter/Commit below), so the two sides speak one self-consistent
// format instead of two incompatible ones.
func (s *Session) NewReader(ctx context.Context, key string, _, _ int64) (io.ReadCloser, error) {
	schema, table, err := splitKey(key)
	if err != nil {
		return nil, err
	}

	copyQuery := fmt.Sprintf("COPY %s.%s TO STDOUT WITH (FORMAT CSV, HEADER)", pgx.Identifier{schema}.Sanitize(), pgx.Identifier{table}.Sanitize())
	conn, err := s.pool.Acquire(ctx)
	if err != nil {
		return nil, fmt.Errorf("postgres: acquire conn for COPY: %w", err)
	}

	pr, pw := io.Pipe()
	go func() {
		defer conn.Release()
		_, err := conn.Conn().PgConn().CopyTo(ctx, pw, copyQuery)
		if err != nil {
			_ = pw.CloseWithError(err)
		} else {
			_ = pw.Close()
		}
	}()

	return pr, nil
}

func splitKey(key string) (schema, table string, err error) {
	parts := strings.Split(strings.TrimSuffix(key, ".sql"), "/")
	if len(parts) != 2 {
		return "", "", fmt.Errorf("postgres: invalid key format %q (expected schema/table.sql)", key)
	}
	return parts[0], parts[1], nil
}

func (s *Session) NewWriter(ctx context.Context, key string, _, total int64, _ connector.Object) (connector.Writer, error) {
	tmp, err := os.CreateTemp("", "movexa-postgres-*")
	if err != nil {
		return nil, fmt.Errorf("postgres: create local scratch file for %s: %w", key, err)
	}
	return &Writer{session: s, key: key, tmp: tmp, total: total}, nil
}

func (s *Session) Mkdir(ctx context.Context, key string) error { return nil }

type Writer struct {
	session *Session
	key     string
	tmp     *os.File
	total   int64
	pos     int64
}

func (w *Writer) Write(p []byte) (int, error) {
	n, err := w.tmp.Write(p)
	w.pos += int64(n)
	return n, err
}

// Commit loads the staged CSV via COPY ... FROM STDIN — the write side of
// NewReader's COPY ... TO STDOUT, so both directions speak the same
// format. The destination table must already exist (this has always been
// a data-only transfer, matching the original pg_dump --data-only intent —
// schema replication was never in scope, only the wire format was broken).
func (w *Writer) Commit(ctx context.Context) (connector.Object, error) {
	defer w.cleanup()
	if _, err := w.tmp.Seek(0, io.SeekStart); err != nil {
		return connector.Object{}, fmt.Errorf("postgres: rewind scratch file: %w", err)
	}
	schema, table, err := splitKey(w.key)
	if err != nil {
		return connector.Object{}, err
	}

	conn, err := w.session.pool.Acquire(ctx)
	if err != nil {
		return connector.Object{}, fmt.Errorf("postgres: acquire conn for COPY: %w", err)
	}
	defer conn.Release()

	copyQuery := fmt.Sprintf("COPY %s.%s FROM STDIN WITH (FORMAT CSV, HEADER)", pgx.Identifier{schema}.Sanitize(), pgx.Identifier{table}.Sanitize())
	if _, err := conn.Conn().PgConn().CopyFrom(ctx, w.tmp, copyQuery); err != nil {
		return connector.Object{}, fmt.Errorf("postgres: copy into %s: %w", w.key, err)
	}

	return w.session.Stat(ctx, w.key)
}

func (w *Writer) Abort(context.Context) error {
	w.cleanup()
	return nil
}

func (w *Writer) cleanup() {
	_ = w.tmp.Close()
	_ = os.Remove(w.tmp.Name())
}

func (s *Session) Delete(ctx context.Context, key string) error {
	schema, table, err := splitKey(key)
	if err != nil {
		return err
	}
	query := fmt.Sprintf("DROP TABLE IF EXISTS %s.%s CASCADE", pgx.Identifier{schema}.Sanitize(), pgx.Identifier{table}.Sanitize())
	_, err = s.pool.Exec(ctx, query)
	return err
}

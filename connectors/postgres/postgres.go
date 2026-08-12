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
	"os/exec"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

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

	if ep.Secret != "" {
		resolvedSecret := os.Getenv(strings.TrimPrefix(string(ep.Secret), "env:"))
		if resolvedSecret != "" {
			cfg.ConnConfig.Password = resolvedSecret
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
	parts := strings.Split(strings.TrimSuffix(key, ".sql"), "/")
	if len(parts) != 2 {
		return connector.Object{}, fmt.Errorf("postgres: invalid key format %q (expected schema/table.sql)", key)
	}
	schema, table := parts[0], parts[1]

	var totalBytes int64
	query := `SELECT pg_total_relation_size(quote_ident($1) || '.' || quote_ident($2))`
	err := s.pool.QueryRow(ctx, query, schema, table).Scan(&totalBytes)
	if err != nil {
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

func (s *Session) NewReader(ctx context.Context, key string, _, _ int64) (io.ReadCloser, error) {
	parts := strings.Split(strings.TrimSuffix(key, ".sql"), "/")
	if len(parts) != 2 {
		return nil, fmt.Errorf("postgres: invalid key format %q", key)
	}
	schema, table := parts[0], parts[1]

	// If pg_dump binary is available on PATH, shell out for full schema+data dump
	if _, err := exec.LookPath("pg_dump"); err == nil {
		cmd := exec.CommandContext(ctx, "pg_dump", "--dbname="+s.connStr, "--schema="+schema, "--table="+schema+"."+table, "--data-only", "--inserts")
		stdout, err := cmd.StdoutPipe()
		if err != nil {
			return nil, fmt.Errorf("postgres: pg_dump stdout pipe: %w", err)
		}
		if err := cmd.Start(); err != nil {
			return nil, fmt.Errorf("postgres: start pg_dump: %w", err)
		}
		return &cmdReadCloser{r: stdout, cmd: cmd}, nil
	}

	// Fallback to COPY (schema.table) TO STDOUT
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

type cmdReadCloser struct {
	r   io.Reader
	cmd *exec.Cmd
}

func (c *cmdReadCloser) Read(p []byte) (int, error) { return c.r.Read(p) }
func (c *cmdReadCloser) Close() error               { return c.cmd.Wait() }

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

func (w *Writer) Commit(ctx context.Context) (connector.Object, error) {
	defer w.cleanup()
	if _, err := w.tmp.Seek(0, io.SeekStart); err != nil {
		return connector.Object{}, fmt.Errorf("postgres: rewind scratch file: %w", err)
	}

	// Exec psql or SQL statements against database
	sqlContent, err := io.ReadAll(w.tmp)
	if err != nil {
		return connector.Object{}, fmt.Errorf("postgres: read scratch sql: %w", err)
	}

	if _, err := w.session.pool.Exec(ctx, string(sqlContent)); err != nil {
		return connector.Object{}, fmt.Errorf("postgres: execute SQL restore for %s: %w", w.key, err)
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
	parts := strings.Split(strings.TrimSuffix(key, ".sql"), "/")
	if len(parts) != 2 {
		return fmt.Errorf("postgres: invalid key format %q", key)
	}
	schema, table := parts[0], parts[1]
	query := fmt.Sprintf("DROP TABLE IF EXISTS %s.%s CASCADE", pgx.Identifier{schema}.Sanitize(), pgx.Identifier{table}.Sanitize())
	_, err := s.pool.Exec(ctx, query)
	return err
}

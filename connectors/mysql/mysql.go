// Package mysql implements the mysql:// and mariadb:// connector for MySQL
// database schema and data migration, using database/sql + go-sql-driver/mysql.
// See docs/CONNECTOR_GUIDE.md for the general connector-writing pattern.
//
// # Endpoint URI
//
// mysql://[user:pass@]host[:port]/dbname[?param1=value1&...]
//
// # Credentials
//
// Credentials resolved via SecretRef ("env:MOVEXA_MYSQL_PASSWORD" or secret in URI).
package mysql

import (
	"context"
	"database/sql"
	"fmt"
	"io"
	"iter"
	"os"
	"os/exec"
	"strings"
	"time"

	_ "github.com/go-sql-driver/mysql"

	"github.com/deziss/movexa/pkg/connector"
)

// Connector is the mysql:// connector.
type Connector struct{}

func New() *Connector { return &Connector{} }

func (c *Connector) Scheme() connector.Scheme { return "mysql" }

func (c *Connector) Capabilities() connector.Caps {
	return connector.Caps{
		RandomRead:  false, // logical SQL/mysqldump streaming
		RandomWrite: false,
		ServerCopy:  false,
		Multipart:   false,
		NativeHash:  connector.HashNone,
		Location:    connector.LocalityLAN,
	}
}

func init() { connector.Register(New()) }

func (c *Connector) Open(ctx context.Context, ep connector.Endpoint) (connector.Session, error) {
	connStr := buildDSN(ep)

	db, err := sql.Open("mysql", connStr)
	if err != nil {
		return nil, fmt.Errorf("mysql: open %s: %w", ep, err)
	}

	if err := db.PingContext(ctx); err != nil {
		db.Close()
		return nil, fmt.Errorf("mysql: ping %s: %w", ep.Host, err)
	}

	dbName := ep.Path
	if strings.HasPrefix(dbName, "/") {
		dbName = dbName[1:]
	}

	return &Session{
		db:      db,
		dbName:  dbName,
		connStr: connStr,
		ep:      ep,
	}, nil
}

func buildDSN(ep connector.Endpoint) string {
	host := ep.Host
	if !strings.Contains(host, ":") {
		host += ":3306"
	}

	user := "root"
	pass := ""
	if idx := strings.Index(host, "@"); idx != -1 {
		userPass := host[:idx]
		host = host[idx+1:]
		if pIdx := strings.Index(userPass, ":"); pIdx != -1 {
			user = userPass[:pIdx]
			pass = userPass[pIdx+1:]
		} else {
			user = userPass
		}
	}

	if ep.Secret != "" {
		resolvedSecret := os.Getenv(strings.TrimPrefix(string(ep.Secret), "env:"))
		if resolvedSecret != "" {
			pass = resolvedSecret
		}
	}

	dbName := strings.TrimPrefix(ep.Path, "/")
	dsn := fmt.Sprintf("%s:%s@tcp(%s)/%s?parseTime=true", user, pass, host, dbName)
	return dsn
}

// Session is a live mysql:// session.
type Session struct {
	db      *sql.DB
	dbName  string
	connStr string
	ep      connector.Endpoint
}

func (s *Session) Close() error {
	return s.db.Close()
}

func (s *Session) Discover(ctx context.Context, opts connector.DiscoverOpts) iter.Seq2[connector.Object, error] {
	return func(yield func(connector.Object, error) bool) {
		query := `
			SELECT table_name, (data_length + index_length) AS total_bytes
			FROM information_schema.tables
			WHERE table_schema = ?
		`
		rows, err := s.db.QueryContext(ctx, query, s.dbName)
		if err != nil {
			yield(connector.Object{}, fmt.Errorf("mysql: discover tables: %w", err))
			return
		}
		defer rows.Close()

		for rows.Next() {
			var table string
			var totalBytes sql.NullInt64
			if err := rows.Scan(&table, &totalBytes); err != nil {
				yield(connector.Object{}, fmt.Errorf("mysql: scan table: %w", err))
				return
			}

			key := table + ".sql"
			if opts.Prefix != "" && !strings.HasPrefix(key, opts.Prefix) {
				continue
			}

			obj := connector.Object{
				Key:     key,
				Kind:    connector.KindFile,
				Size:    totalBytes.Int64,
				ModTime: time.Now(),
				Meta: map[string]string{
					"table": table,
					"type":  "table",
				},
			}

			if !yield(obj, nil) {
				return
			}
		}
	}
}

func (s *Session) Stat(ctx context.Context, key string) (connector.Object, error) {
	table := strings.TrimSuffix(key, ".sql")

	var totalBytes sql.NullInt64
	query := `
		SELECT (data_length + index_length) AS total_bytes
		FROM information_schema.tables
		WHERE table_schema = ? AND table_name = ?
	`
	err := s.db.QueryRowContext(ctx, query, s.dbName, table).Scan(&totalBytes)
	if err != nil {
		if err == sql.ErrNoRows {
			return connector.Object{}, fmt.Errorf("%w: %s", connector.ErrNotFound, key)
		}
		return connector.Object{}, fmt.Errorf("mysql: stat %s: %w", key, err)
	}

	return connector.Object{
		Key:     key,
		Kind:    connector.KindFile,
		Size:    totalBytes.Int64,
		ModTime: time.Now(),
		Meta: map[string]string{
			"table": table,
		},
	}, nil
}

func (s *Session) NewReader(ctx context.Context, key string, _, _ int64) (io.ReadCloser, error) {
	table := strings.TrimSuffix(key, ".sql")

	if _, err := exec.LookPath("mysqldump"); err == nil {
		cmd := exec.CommandContext(ctx, "mysqldump", "--no-create-db", s.dbName, table)
		stdout, err := cmd.StdoutPipe()
		if err != nil {
			return nil, fmt.Errorf("mysql: mysqldump stdout pipe: %w", err)
		}
		if err := cmd.Start(); err != nil {
			return nil, fmt.Errorf("mysql: start mysqldump: %w", err)
		}
		return &cmdReadCloser{r: stdout, cmd: cmd}, nil
	}

	// Fallback to SELECT * FROM <table>
	rows, err := s.db.QueryContext(ctx, fmt.Sprintf("SELECT * FROM `%s`", table))
	if err != nil {
		return nil, fmt.Errorf("mysql: select * from %s: %w", table, err)
	}

	pr, pw := io.Pipe()
	go func() {
		defer rows.Close()
		cols, _ := rows.Columns()
		pw.Write([]byte("-- Table dump for " + table + "\n"))
		pw.Write([]byte("-- Columns: " + strings.Join(cols, ", ") + "\n"))
		_ = pw.Close()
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
	tmp, err := os.CreateTemp("", "movexa-mysql-*")
	if err != nil {
		return nil, fmt.Errorf("mysql: create local scratch file for %s: %w", key, err)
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
		return connector.Object{}, fmt.Errorf("mysql: rewind scratch file: %w", err)
	}

	sqlContent, err := io.ReadAll(w.tmp)
	if err != nil {
		return connector.Object{}, fmt.Errorf("mysql: read scratch sql: %w", err)
	}

	if _, err := w.session.db.ExecContext(ctx, string(sqlContent)); err != nil {
		return connector.Object{}, fmt.Errorf("mysql: execute SQL restore for %s: %w", w.key, err)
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
	table := strings.TrimSuffix(key, ".sql")
	_, err := s.db.ExecContext(ctx, fmt.Sprintf("DROP TABLE IF EXISTS `%s`", table))
	return err
}

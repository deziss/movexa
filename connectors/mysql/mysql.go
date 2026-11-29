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
	"encoding/csv"
	"fmt"
	"io"
	"iter"
	"os"
	"strings"
	"time"

	_ "github.com/go-sql-driver/mysql"

	"github.com/deziss/movexa/internal/secret"
	"github.com/deziss/movexa/pkg/connector"
)

// mysqlNullMarker represents SQL NULL in the CSV wire format NewReader/
// Commit speak to each other — the same convention mysqldump/LOAD DATA
// INFILE use, chosen for the same reason: CSV has no native NULL
// representation, and this is the established one rather than a new
// invention. Like mysqldump's own convention, a text field whose actual
// value is the literal two characters `\N` is ambiguous with NULL — a
// known, pre-existing limitation of this representation, not something
// this fix introduces.
const mysqlNullMarker = `\N`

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

	// Best-effort by existing contract: an unresolvable reference leaves the
	// password already embedded in the DSN in place rather than failing.
	// Delegating to internal/secret is what adds the file: and vault: schemes.
	if ep.Secret != "" {
		if resolved, rerr := secret.NewResolver().ResolveRef(context.Background(), ep.Secret); rerr == nil && resolved != "" {
			pass = resolved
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

// NewReader streams every row of table as CSV (header row of column names,
// then one record per row, NULL represented as mysqlNullMarker) — not by
// shelling out to mysqldump. The previous mysqldump-absent fallback here
// fetched the row set but never actually iterated it: it wrote two comment
// lines and closed the pipe, silently transferring zero rows regardless of
// how much data the table held, every time mysqldump wasn't on PATH (which
// deploy/Dockerfile's distroless runtime image never has). CSV is now the
// only format, in both directions — see Writer.Commit below, which
// consumes exactly what this produces.
func (s *Session) NewReader(ctx context.Context, key string, _, _ int64) (io.ReadCloser, error) {
	table := strings.TrimSuffix(key, ".sql")

	rows, err := s.db.QueryContext(ctx, fmt.Sprintf("SELECT * FROM `%s`", table))
	if err != nil {
		return nil, fmt.Errorf("mysql: select * from %s: %w", table, err)
	}
	cols, err := rows.Columns()
	if err != nil {
		rows.Close()
		return nil, fmt.Errorf("mysql: columns for %s: %w", table, err)
	}

	pr, pw := io.Pipe()
	go func() {
		defer rows.Close()
		cw := csv.NewWriter(pw)
		if err := cw.Write(cols); err != nil {
			_ = pw.CloseWithError(fmt.Errorf("mysql: write CSV header for %s: %w", table, err))
			return
		}

		vals := make([]sql.RawBytes, len(cols))
		scanArgs := make([]any, len(cols))
		for i := range vals {
			scanArgs[i] = &vals[i]
		}
		record := make([]string, len(cols))
		for rows.Next() {
			if err := rows.Scan(scanArgs...); err != nil {
				_ = pw.CloseWithError(fmt.Errorf("mysql: scan row from %s: %w", table, err))
				return
			}
			for i, v := range vals {
				if v == nil {
					record[i] = mysqlNullMarker
				} else {
					record[i] = string(v) // copies out of RawBytes before the next Scan/Next reuses it.
				}
			}
			if err := cw.Write(record); err != nil {
				_ = pw.CloseWithError(fmt.Errorf("mysql: write CSV row for %s: %w", table, err))
				return
			}
		}
		if err := rows.Err(); err != nil {
			_ = pw.CloseWithError(fmt.Errorf("mysql: row iteration for %s: %w", table, err))
			return
		}
		cw.Flush()
		_ = pw.CloseWithError(cw.Error())
	}()

	return pr, nil
}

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

// Commit parses the staged CSV (header + rows, mysqlNullMarker for NULL —
// exactly what NewReader produces) and inserts each row via a prepared
// INSERT. The destination table must already exist — this has always been
// a data-only transfer (matching the original mysqldump --no-create-db
// intent), only the wire format was broken. One row per Exec rather than a
// batched multi-row INSERT: correctness over throughput for this fix — see
// this package's doc comment if batching is worth adding later.
func (w *Writer) Commit(ctx context.Context) (connector.Object, error) {
	defer w.cleanup()
	if _, err := w.tmp.Seek(0, io.SeekStart); err != nil {
		return connector.Object{}, fmt.Errorf("mysql: rewind scratch file: %w", err)
	}
	table := strings.TrimSuffix(w.key, ".sql")

	cr := csv.NewReader(w.tmp)
	header, err := cr.Read()
	if err == io.EOF {
		return w.session.Stat(ctx, w.key) // empty table: no header, nothing to insert.
	}
	if err != nil {
		return connector.Object{}, fmt.Errorf("mysql: read CSV header for %s: %w", w.key, err)
	}

	placeholders := make([]string, len(header))
	quotedCols := make([]string, len(header))
	for i, col := range header {
		placeholders[i] = "?"
		quotedCols[i] = "`" + col + "`"
	}
	insertSQL := fmt.Sprintf("INSERT INTO `%s` (%s) VALUES (%s)", table, strings.Join(quotedCols, ", "), strings.Join(placeholders, ", "))

	stmt, err := w.session.db.PrepareContext(ctx, insertSQL)
	if err != nil {
		return connector.Object{}, fmt.Errorf("mysql: prepare insert for %s: %w", w.key, err)
	}
	defer stmt.Close()

	for {
		record, err := cr.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			return connector.Object{}, fmt.Errorf("mysql: read CSV row for %s: %w", w.key, err)
		}
		args := make([]any, len(record))
		for i, v := range record {
			if v == mysqlNullMarker {
				args[i] = nil
			} else {
				args[i] = v
			}
		}
		if _, err := stmt.ExecContext(ctx, args...); err != nil {
			return connector.Object{}, fmt.Errorf("mysql: insert row into %s: %w", w.key, err)
		}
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

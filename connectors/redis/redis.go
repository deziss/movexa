// Package redis implements the redis:// and rediss:// connector for Redis
// key-space data migration using github.com/redis/go-redis/v9 and native
// DUMP/RESTORE protocol primitives. See docs/CONNECTOR_GUIDE.md for the general
// connector-writing pattern.
//
// # Endpoint URI
//
// redis://[:password@]host[:port]/db — Host/Port/DB from ParseURI.
//
// # Credentials
//
// Resolved via SecretRef ("env:MOVEXA_REDIS_PASSWORD") or embedded URI secret.
package redis

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"iter"
	"os"
	"strconv"
	"strings"
	"time"

	redisclient "github.com/redis/go-redis/v9"

	"github.com/deziss/movexa/pkg/connector"
)

// Connector is the redis:// connector.
type Connector struct{}

func New() *Connector { return &Connector{} }

func (c *Connector) Scheme() connector.Scheme { return "redis" }

func (c *Connector) Capabilities() connector.Caps {
	return connector.Caps{
		RandomRead:  false, // DUMP/RESTORE payload streaming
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
	opt, err := redisclient.ParseURL(connStr)
	if err != nil {
		// Fallback to default Options
		addr := ep.Host
		if addr == "" {
			addr = "localhost:6379"
		}
		db := 0
		if ep.Path != "" {
			db, _ = strconv.Atoi(strings.TrimPrefix(ep.Path, "/"))
		}
		opt = &redisclient.Options{
			Addr: addr,
			DB:   db,
		}
	}

	if ep.Secret != "" {
		resolvedSecret := os.Getenv(strings.TrimPrefix(string(ep.Secret), "env:"))
		if resolvedSecret != "" {
			opt.Password = resolvedSecret
		}
	}

	rdb := redisclient.NewClient(opt)
	if err := rdb.Ping(ctx).Err(); err != nil {
		rdb.Close()
		return nil, fmt.Errorf("redis: ping %s: %w", opt.Addr, err)
	}

	return &Session{rdb: rdb}, nil
}

// Session represents an active redis:// session.
type Session struct {
	rdb *redisclient.Client
}

func (s *Session) Close() error {
	return s.rdb.Close()
}

func (s *Session) Discover(ctx context.Context, opts connector.DiscoverOpts) iter.Seq2[connector.Object, error] {
	return func(yield func(connector.Object, error) bool) {
		matchPattern := "*"
		if opts.Prefix != "" {
			matchPattern = opts.Prefix + "*"
		}

		var cursor uint64
		for {
			keys, nextCursor, err := s.rdb.Scan(ctx, cursor, matchPattern, 250).Result()
			if err != nil {
				yield(connector.Object{}, fmt.Errorf("redis: scan keys: %w", err))
				return
			}

			for _, key := range keys {
				obj, statErr := s.Stat(ctx, key)
				if statErr != nil {
					continue
				}
				if !yield(obj, nil) {
					return
				}
			}

			cursor = nextCursor
			if cursor == 0 {
				break
			}
		}
	}
}

func (s *Session) Stat(ctx context.Context, key string) (connector.Object, error) {
	keyType, err := s.rdb.Type(ctx, key).Result()
	if err != nil {
		return connector.Object{}, fmt.Errorf("redis: type %s: %w", key, err)
	}
	if keyType == "none" {
		return connector.Object{}, fmt.Errorf("%w: %s", connector.ErrNotFound, key)
	}

	dumpData, err := s.rdb.Dump(ctx, key).Result()
	size := int64(len(dumpData))
	if err != nil {
		size = 0
	}

	ttl, _ := s.rdb.TTL(ctx, key).Result()

	return connector.Object{
		Key:     key,
		Kind:    connector.KindFile,
		Size:    size,
		ModTime: time.Now(),
		Meta: map[string]string{
			"type": keyType,
			"ttl":  ttl.String(),
		},
	}, nil
}

func (s *Session) NewReader(ctx context.Context, key string, _, _ int64) (io.ReadCloser, error) {
	dumpData, err := s.rdb.Dump(ctx, key).Result()
	if err != nil {
		if err == redisclient.Nil {
			return nil, fmt.Errorf("%w: %s", connector.ErrNotFound, key)
		}
		return nil, fmt.Errorf("redis: dump %s: %w", key, err)
	}

	return io.NopCloser(strings.NewReader(dumpData)), nil
}

func (s *Session) NewWriter(ctx context.Context, key string, _, total int64, _ connector.Object) (connector.Writer, error) {
	return &Writer{session: s, key: key}, nil
}

func (s *Session) Mkdir(ctx context.Context, key string) error { return nil }

type Writer struct {
	session *Session
	key     string
	buf     bytes.Buffer
}

func (w *Writer) Write(p []byte) (int, error) {
	return w.buf.Write(p)
}

func (w *Writer) Commit(ctx context.Context) (connector.Object, error) {
	payload := w.buf.String()
	// RESTORE key 0 payload REPLACE
	if err := w.session.rdb.Restore(ctx, w.key, 0, payload).Err(); err != nil {
		// If REPLACE flag is needed on existing key:
		if errReplace := w.session.rdb.RestoreReplace(ctx, w.key, 0, payload).Err(); errReplace != nil {
			return connector.Object{}, fmt.Errorf("redis: restore %s: %w", w.key, errReplace)
		}
	}

	return w.session.Stat(ctx, w.key)
}

func (w *Writer) Abort(context.Context) error {
	w.buf.Reset()
	return nil
}

func (s *Session) Delete(ctx context.Context, key string) error {
	return s.rdb.Del(ctx, key).Err()
}

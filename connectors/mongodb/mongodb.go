// Package mongodb implements the mongodb:// and mongodb+srv:// connector for
// MongoDB database document and collection migration, using
// go.mongodb.org/mongo-driver/v2. See docs/CONNECTOR_GUIDE.md for the general
// connector-writing pattern.
//
// # Endpoint URI
//
// mongodb://[user:pass@]host[:port]/dbname[?param1=value1&...]
//
// # Credentials
//
// Credentials resolved via SecretRef ("env:MOVEXA_MONGO_PASSWORD" or secret in URI).
package mongodb

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"iter"
	"os"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/deziss/movexa/pkg/connector"
)

// Connector is the mongodb:// connector.
type Connector struct{}

func New() *Connector { return &Connector{} }

func (c *Connector) Scheme() connector.Scheme { return "mongodb" }

func (c *Connector) Capabilities() connector.Caps {
	return connector.Caps{
		RandomRead:  false, // BSON collection streaming
		RandomWrite: false,
		ServerCopy:  false,
		Multipart:   false,
		NativeHash:  connector.HashNone,
		Location:    connector.LocalityLAN,
	}
}

func init() { connector.Register(New()) }

func (c *Connector) Open(ctx context.Context, ep connector.Endpoint) (connector.Session, error) {
	uri := ep.String()
	if ep.Secret != "" {
		resolvedSecret := os.Getenv(strings.TrimPrefix(string(ep.Secret), "env:"))
		if resolvedSecret != "" {
			// Inject password into URI if secret reference is provided
			if idx := strings.Index(uri, "@"); idx != -1 {
				parts := strings.SplitN(uri[:idx], ":", 3)
				if len(parts) >= 2 {
					uri = parts[0] + ":" + parts[1] + ":" + resolvedSecret + "@" + uri[idx+1:]
				}
			}
		}
	}

	opts := options.Client().ApplyURI(uri)
	client, err := mongo.Connect(opts)
	if err != nil {
		return nil, fmt.Errorf("mongodb: connect %s: %w", ep, err)
	}

	pingCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	if err := client.Ping(pingCtx, nil); err != nil {
		_ = client.Disconnect(context.Background())
		return nil, fmt.Errorf("mongodb: ping %s: %w", ep.Host, err)
	}

	dbName := strings.TrimPrefix(ep.Path, "/")
	if dbName == "" {
		dbName = "admin"
	}

	return &Session{
		client: client,
		dbName: dbName,
	}, nil
}

// Session is a live mongodb:// session.
type Session struct {
	client *mongo.Client
	dbName string
}

func (s *Session) Close() error {
	return s.client.Disconnect(context.Background())
}

func (s *Session) Discover(ctx context.Context, opts connector.DiscoverOpts) iter.Seq2[connector.Object, error] {
	return func(yield func(connector.Object, error) bool) {
		db := s.client.Database(s.dbName)
		collections, err := db.ListCollectionNames(ctx, bson.M{})
		if err != nil {
			yield(connector.Object{}, fmt.Errorf("mongodb: discover collections: %w", err))
			return
		}

		for _, coll := range collections {
			if strings.HasPrefix(coll, "system.") {
				continue
			}

			key := coll + ".bson"
			if opts.Prefix != "" && !strings.HasPrefix(key, opts.Prefix) {
				continue
			}

			count, _ := db.Collection(coll).EstimatedDocumentCount(ctx)

			obj := connector.Object{
				Key:     key,
				Kind:    connector.KindFile,
				Size:    count,
				ModTime: time.Now(),
				Meta: map[string]string{
					"collection": coll,
					"doc_count":  fmt.Sprintf("%d", count),
				},
			}

			if !yield(obj, nil) {
				return
			}
		}
	}
}

func (s *Session) Stat(ctx context.Context, key string) (connector.Object, error) {
	collName := strings.TrimSuffix(key, ".bson")
	db := s.client.Database(s.dbName)

	count, err := db.Collection(collName).EstimatedDocumentCount(ctx)
	if err != nil {
		return connector.Object{}, fmt.Errorf("%w: %s", connector.ErrNotFound, key)
	}

	return connector.Object{
		Key:     key,
		Kind:    connector.KindFile,
		Size:    count,
		ModTime: time.Now(),
		Meta: map[string]string{
			"collection": collName,
			"doc_count":  fmt.Sprintf("%d", count),
		},
	}, nil
}

func (s *Session) NewReader(ctx context.Context, key string, _, _ int64) (io.ReadCloser, error) {
	collName := strings.TrimSuffix(key, ".bson")
	coll := s.client.Database(s.dbName).Collection(collName)

	cursor, err := coll.Find(ctx, bson.M{})
	if err != nil {
		return nil, fmt.Errorf("mongodb: find in collection %s: %w", collName, err)
	}

	pr, pw := io.Pipe()
	go func() {
		defer cursor.Close(ctx)
		for cursor.Next(ctx) {
			rawBSON := cursor.Current
			if _, err := pw.Write(rawBSON); err != nil {
				_ = pw.CloseWithError(err)
				return
			}
		}
		_ = pw.Close()
	}()

	return pr, nil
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
	collName := strings.TrimSuffix(w.key, ".bson")
	coll := w.session.client.Database(w.session.dbName).Collection(collName)

	data := w.buf.Bytes()
	var docs []any

	for len(data) > 0 {
		var raw bson.Raw
		if err := bson.Unmarshal(data, &raw); err != nil {
			break
		}
		docs = append(docs, raw)
		// Advance by raw BSON document byte length (first 4 bytes int32)
		docLen := int(data[0]) | int(data[1])<<8 | int(data[2])<<16 | int(data[3])<<24
		if docLen <= 0 || docLen > len(data) {
			break
		}
		data = data[docLen:]
	}

	if len(docs) > 0 {
		if _, err := coll.InsertMany(ctx, docs); err != nil {
			return connector.Object{}, fmt.Errorf("mongodb: insert documents into %s: %w", collName, err)
		}
	}

	return w.session.Stat(ctx, w.key)
}

func (w *Writer) Abort(context.Context) error {
	w.buf.Reset()
	return nil
}

func (s *Session) Delete(ctx context.Context, key string) error {
	collName := strings.TrimSuffix(key, ".bson")
	return s.client.Database(s.dbName).Collection(collName).Drop(ctx)
}

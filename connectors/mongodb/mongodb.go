// Package mongodb implements the mongodb:// connector for MongoDB collection
// migration, using go.mongodb.org/mongo-driver/v2. See
// docs/CONNECTOR_GUIDE.md for the general connector-writing pattern.
//
// # Endpoint URI
//
//	mongodb://[user[:pass]@]host[:port]/dbname[?authSource=admin&tls=true&...]
//
// Only the "mongodb" scheme is registered (see init below). This package doc
// used to advertise "mongodb+srv://" too, but nothing ever registered that
// scheme, so such a URI could only ever fail at lookup with "no connector
// registered for scheme". The doc is now the honest half of that pair:
// wiring up mongodb+srv means a second connector.Register plus a row in
// README.md's connector matrix, and README.md is outside this file's
// ownership.
//
// # Keys and wire format
//
// One key is one collection, named "<collection>.bson". The byte stream is
// the concatenation of each document's raw BSON in _id order — the same
// framing mongodump writes into a .bson file, and exactly what Writer.Commit
// parses back out.
//
// Each document's own 4-byte little-endian length prefix is the ONLY framing
// in that stream, so a consumer must walk it document by document.
// bson.Unmarshal cannot do this: it rejects any buffer whose first document's
// declared length is not the entire buffer (mongo-driver/v2 bson/unmarshal.go
// returns "invalid document length"). That is what made the previous Commit
// silently insert *nothing* for every collection with more than one document
// while still returning success — see readRawDocument and Writer.Commit.
//
// # Credentials
//
// Credentials are a SecretRef ("env:MOVEXA_MONGO_PASSWORD"), resolved at Open
// time and applied as the password for the username carried in Endpoint.Host
// ("user@host:port") — the same Host-carries-credentials convention
// connectors/postgres and connectors/mysql use. Endpoint.Params are rendered
// into the URI query string, so authSource, replicaSet and tls actually reach
// the driver (Endpoint.String() alone drops them — see pkg/connector/endpoint.go).
package mongodb

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"iter"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/deziss/movexa/internal/secret"
	"github.com/deziss/movexa/pkg/connector"
)

const (
	// dumpExt is the suffix a collection key carries.
	dumpExt = ".bson"

	// namespaceNotFound is MongoDB's error code 26 — the server's way of
	// saying "that collection/database does not exist". It is what lets
	// Stat tell genuinely-absent from empty-but-present.
	namespaceNotFound = 26

	// maxBSONDocSize bounds the length prefix readRawDocument will trust.
	// MongoDB's own document limit is 16MiB; the extra 16KiB is the slack
	// the server itself allows for internal command overhead. Anything
	// larger means the stream is not BSON (or is corrupt), which must be a
	// loud error rather than a silently truncated load.
	maxBSONDocSize = 16<<20 + 16<<10

	// insertBatchDocs / insertBatchBytes bound one InsertMany call so a
	// multi-gigabyte collection loads incrementally instead of being held
	// in memory all at once.
	insertBatchDocs  = 1000
	insertBatchBytes = 16 << 20

	// stagingPrefix names the scratch collections Commit publishes through.
	// Discover skips them so a crashed run's leftovers are never mistaken
	// for real source data.
	stagingPrefix = "movexa_tmp_"
)

// Connector is the mongodb:// connector.
type Connector struct{}

func New() *Connector { return &Connector{} }

func (c *Connector) Scheme() connector.Scheme { return "mongodb" }

// Capabilities deliberately leaves RandomRead false even though NewReader now
// honors off/length exactly. A ranged read is *emulated*: the collection is
// materialized once into a local snapshot and sliced from there, because
// there is no server-side mapping from a byte offset back to a document.
// Per pkg/connector's "be conservative" rule, that is not the true random
// access RandomRead advertises, and under-claiming it only costs performance.
//
// Note that reporting RandomRead=false does NOT stop the engine from chunking
// this connector: internal/engine/plan.go's itemModeFor selects ItemChunked
// purely on `size > chunkThreshold` and never consults Caps.RandomRead, so
// honoring off/length is mandatory, not optional. See NewReader.
func (c *Connector) Capabilities() connector.Caps {
	return connector.Caps{
		RandomRead:  false,
		RandomWrite: false,
		ServerCopy:  false,
		Multipart:   false,
		NativeHash:  connector.HashNone,
		Location:    connector.LocalityLAN,
	}
}

func init() { connector.Register(New()) }

func (c *Connector) Open(ctx context.Context, ep connector.Endpoint) (connector.Session, error) {
	uri, err := buildURI(ep)
	if err != nil {
		return nil, err
	}

	opts := options.Client().ApplyURI(uri)
	if ep.Secret != "" {
		if pw := resolveSecret(ep.Secret); pw != "" {
			if opts.Auth == nil {
				return nil, fmt.Errorf("mongodb: endpoint %s carries a secret reference but no username — put it in Host as \"user@host:port\"", ep)
			}
			opts.Auth.Password = pw
			opts.Auth.PasswordSet = true
		}
	}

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
		dumps:  map[string]stagedDump{},
	}, nil
}

// buildURI renders ep as a driver-parsable connection string. Endpoint.String()
// emits only scheme://host/path, so every query parameter (authSource,
// replicaSet, tls, ...) would otherwise be dropped on the floor: a user whose
// account lives in "admin" could never authenticate, and a "?tls=true"
// endpoint got dialed in the clear. Params are appended here instead, sorted
// and percent-encoded by url.Values.Encode.
func buildURI(ep connector.Endpoint) (string, error) {
	if ep.Host == "" {
		return "", fmt.Errorf("%w: mongodb endpoint needs a host", connector.ErrInvalidURI)
	}
	scheme := ep.Scheme
	if scheme == "" {
		scheme = "mongodb"
	}
	// Always keep the "/" between host and query: "mongodb://h?tls=true" is
	// not a legal connection string, "mongodb://h/?tls=true" is.
	uri := scheme + "://" + ep.Host + "/" + strings.TrimPrefix(ep.Path, "/")
	if len(ep.Params) > 0 {
		q := url.Values{}
		for k, v := range ep.Params {
			q.Set(k, v)
		}
		uri += "?" + q.Encode()
	}
	return uri, nil
}

// resolveSecret dereferences an "env:VAR" SecretRef. Only the value is ever
// used, never logged — see AGENTS.md on secrets being references.
// resolveSecret dereferences one SecretRef through internal/secret (env: /
// file: / vault:), returning "" when it does not resolve - the caller treats an
// empty result as "no password supplied via the reference" and keeps whatever
// credential the URI carried. Only the value is ever used, never logged: see
// AGENTS.md on secrets being references.
func resolveSecret(ref connector.SecretRef) string {
	//nolint:contextcheck // a connector's credential lookup is not request-scoped work.
	v, _ := secret.NewResolver().ResolveRef(context.Background(), ref)
	return v
}

// stagedDump is a point-in-time local copy of one collection's BSON stream,
// used to serve ranged reads (see NewReader).
type stagedDump struct {
	path string
	size int64
}

// Session is a live mongodb:// session. Safe for concurrent use: the driver
// client is, and the staged-dump map is mutex guarded.
type Session struct {
	client *mongo.Client
	dbName string

	mu    sync.Mutex
	dumps map[string]stagedDump
}

func (s *Session) db() *mongo.Database { return s.client.Database(s.dbName) }

func (s *Session) Close() error {
	s.mu.Lock()
	for _, d := range s.dumps {
		_ = os.Remove(d.path)
	}
	s.dumps = map[string]stagedDump{}
	s.mu.Unlock()
	return s.client.Disconnect(context.Background())
}

func (s *Session) Discover(ctx context.Context, opts connector.DiscoverOpts) iter.Seq2[connector.Object, error] {
	return func(yield func(connector.Object, error) bool) {
		// ListCollections streams a cursor rather than materializing every
		// name up front (CONNECTOR_GUIDE: "don't assume a full walk is
		// affordable"), and unlike ListCollectionNames it also tells us
		// which entries are views.
		cur, err := s.db().ListCollections(ctx, bson.D{})
		if err != nil {
			yield(connector.Object{}, fmt.Errorf("mongodb: discover collections: %w", err))
			return
		}
		defer func() { _ = cur.Close(ctx) }()

		for cur.Next(ctx) {
			var info struct {
				Name string `bson:"name"`
				Type string `bson:"type"`
			}
			if err := cur.Decode(&info); err != nil {
				yield(connector.Object{}, fmt.Errorf("mongodb: decode collection listing: %w", err))
				return
			}
			if info.Type == "view" ||
				strings.HasPrefix(info.Name, "system.") ||
				strings.HasPrefix(info.Name, stagingPrefix) {
				continue
			}

			key := info.Name + dumpExt
			if opts.Prefix != "" && !strings.HasPrefix(key, opts.Prefix) {
				continue
			}

			sizeBytes, docs, err := s.collStats(ctx, info.Name)
			if err != nil {
				// Dropped between the listing and the stats call: a race,
				// not a failure of this discovery.
				if errors.Is(err, connector.ErrNotFound) {
					continue
				}
				yield(connector.Object{}, err)
				return
			}

			if !yield(objectFor(key, info.Name, sizeBytes, docs), nil) {
				return
			}
		}
		// cur.Next returns false both at exhaustion and on error; without
		// this check a mid-listing failure would look like a short but
		// complete database.
		if err := cur.Err(); err != nil {
			yield(connector.Object{}, fmt.Errorf("mongodb: discover collections: %w", err))
		}
	}
}

// objectFor builds the descriptor for one collection. ModTime is time.Now()
// because MongoDB keeps no per-collection mtime; the practical effect is that
// the engine's mtime comparison always treats a mongodb source as newer, i.e.
// collections are re-transferred rather than skipped.
func objectFor(key, coll string, sizeBytes, docs int64) connector.Object {
	return connector.Object{
		Key:     key,
		Kind:    connector.KindFile,
		Size:    sizeBytes,
		ModTime: time.Now(),
		Meta: map[string]string{
			"collection": coll,
			"doc_count":  fmt.Sprintf("%d", docs),
		},
	}
}

func (s *Session) Stat(ctx context.Context, key string) (connector.Object, error) {
	coll, err := collectionName(key)
	if err != nil {
		return connector.Object{}, err
	}
	sizeBytes, docs, err := s.collStats(ctx, coll)
	if err != nil {
		if errors.Is(err, connector.ErrNotFound) {
			return connector.Object{}, fmt.Errorf("%w: %s", connector.ErrNotFound, key)
		}
		return connector.Object{}, err
	}
	return objectFor(key, coll, sizeBytes, docs), nil
}

// collStatsResult mirrors the single field group we need out of $collStats.
type collStatsResult struct {
	StorageStats struct {
		Size  int64 `bson:"size"`
		Count int64 `bson:"count"`
	} `bson:"storageStats"`
}

// collStats reports a collection's size in BYTES and its document count.
//
// storageStats.size is the storage engine's running sum of the uncompressed
// BSON size of every document in the collection — real bytes, and (verified
// against mongod 8) byte-for-byte the length of the stream NewReader
// produces. That matters because Object.Size is interpreted as bytes
// everywhere downstream: internal/engine/plan.go compares it against an 8MiB
// chunk threshold, and transports/stream passes it to the destination's
// NewWriter as `total`. The previous implementation put
// EstimatedDocumentCount here, so any collection with more than 8,388,608
// documents was planned as chunked purely because of its document count, and
// every destination was handed a bogus `total`.
//
// Tradeoff, stated plainly: the exact alternative
// ({$group:{$sum:{$bsonSize:"$$ROOT"}}}) is exact by construction but costs a
// full collection scan on every Stat and on every Discover entry, which
// Discover cannot afford on a database of large collections.
// storageStats.size is O(1) metadata instead. Its one weakness is that it is
// a maintained counter, so it can drift after an unclean shutdown until a
// validate recomputes it — NewReader compensates (see readToEnd there) so
// drift can never truncate a transfer.
//
// A collection that does not exist is reported as connector.ErrNotFound, and
// this is also the existence probe Stat and NewReader use: $collStats fails
// with NamespaceNotFound for an absent collection and returns size 0 for one
// that exists and is empty. EstimatedDocumentCount could not tell those two
// apart (it returned n:0, ok:1 for a nonexistent collection), which is why
// Stat used to report a nonexistent destination as an empty one — and why a
// real auth failure or dropped connection used to be laundered into
// ErrNotFound. Genuine errors now stay genuine errors.
func (s *Session) collStats(ctx context.Context, coll string) (sizeBytes, docs int64, err error) {
	pipeline := mongo.Pipeline{
		bson.D{{Key: "$collStats", Value: bson.D{{Key: "storageStats", Value: bson.D{}}}}},
	}
	cur, err := s.db().Collection(coll).Aggregate(ctx, pipeline)
	if err != nil {
		return 0, 0, classifyStatsErr(err, coll)
	}
	var results []collStatsResult
	if err := cur.All(ctx, &results); err != nil {
		return 0, 0, classifyStatsErr(err, coll)
	}
	// $collStats yields one document per shard on a sharded cluster.
	for _, r := range results {
		sizeBytes += r.StorageStats.Size
		docs += r.StorageStats.Count
	}
	return sizeBytes, docs, nil
}

func classifyStatsErr(err error, coll string) error {
	var se mongo.ServerError
	if errors.As(err, &se) && se.HasErrorCode(namespaceNotFound) {
		return fmt.Errorf("%w: collection %s", connector.ErrNotFound, coll)
	}
	return fmt.Errorf("mongodb: collection stats for %s: %w", coll, err)
}

// collectionName maps a key ("users.bson") to a collection name ("users").
func collectionName(key string) (string, error) {
	name := strings.TrimSuffix(key, dumpExt)
	if name == "" {
		return "", fmt.Errorf("mongodb: key %q names no collection", key)
	}
	if strings.ContainsAny(name, "$\x00") {
		return "", fmt.Errorf("mongodb: %q is not a legal collection name", name)
	}
	return name, nil
}

// NewReader streams the collection as concatenated raw BSON documents in _id
// order (see the package doc on framing), honoring off/length exactly.
//
// Ordering by _id is what makes the stream byte-addressable at all: it is
// stable across calls (and is an index scan, so it costs no in-memory sort),
// whereas natural order is not guaranteed to repeat.
//
// A whole-object read (off 0, length 0 or >= size) streams straight off the
// cursor. A *ranged* read is served from a local snapshot of the collection,
// materialized once per Session on first use, for two reasons:
//
//   - Correctness. Chunk N and chunk N+1 are separate NewReader calls. Serving
//     each by rescanning the live collection would let any concurrent insert
//     or update shift the byte offsets between chunks, so the destination
//     would assemble a stream that never existed. One snapshot makes the
//     ranges mutually consistent.
//   - Cost. There is no server-side mapping from a byte offset to a document,
//     so rescanning would re-read every preceding document for every chunk —
//     quadratic in the chunk count (a 100GiB collection chunks into ~200
//     pieces, i.e. ~100x read amplification). The snapshot is one scan total.
//
// The price is local scratch space equal to the collection's BSON size, in
// os.TempDir() (the same staging pattern connectors/postgres' Writer uses),
// released on Session.Close. This path is only taken when the engine actually
// chunks the item, i.e. for collections over the 8MiB chunk threshold.
//
// Ranged reads assume the collection is quiescent for the duration of the
// item; a collection mutating under an in-flight migration is not something
// any byte-range protocol can express.
func (s *Session) NewReader(ctx context.Context, key string, off, length int64) (io.ReadCloser, error) {
	coll, err := collectionName(key)
	if err != nil {
		return nil, err
	}
	if off < 0 || length < 0 {
		return nil, fmt.Errorf("mongodb: invalid range off=%d length=%d for %s", off, length, key)
	}

	// Doubles as the existence probe: reading a collection that isn't there
	// must be ErrNotFound, not a silently empty (and silently successful)
	// transfer.
	size, _, err := s.collStats(ctx, coll)
	if err != nil {
		if errors.Is(err, connector.ErrNotFound) {
			return nil, fmt.Errorf("%w: %s", connector.ErrNotFound, key)
		}
		return nil, err
	}

	// readToEnd: a range whose end reaches or passes the size Stat reports is
	// the final chunk, so it must run to the true end of the stream. That is
	// what keeps a drifted storageStats.size counter (see collStats) from
	// silently dropping the tail of a collection.
	readToEnd := length == 0 || off+length >= size

	if off == 0 && readToEnd {
		return s.wholeReader(ctx, coll)
	}

	path, _, err := s.stagedDump(ctx, coll)
	if err != nil {
		return nil, err
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("mongodb: open staged dump of %s: %w", coll, err)
	}
	if _, err := f.Seek(off, io.SeekStart); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("mongodb: seek staged dump of %s to %d: %w", coll, off, err)
	}
	if readToEnd {
		return f, nil
	}
	return &limitedReadCloser{r: io.LimitReader(f, length), c: f}, nil
}

type limitedReadCloser struct {
	r io.Reader
	c io.Closer
}

func (l *limitedReadCloser) Read(p []byte) (int, error) { return l.r.Read(p) }
func (l *limitedReadCloser) Close() error               { return l.c.Close() }

// wholeReader streams the entire collection with no local staging.
func (s *Session) wholeReader(ctx context.Context, coll string) (io.ReadCloser, error) {
	cur, err := s.openDumpCursor(ctx, coll)
	if err != nil {
		return nil, err
	}
	pr, pw := io.Pipe()
	go func() {
		_, err := drainDump(ctx, coll, cur, pw)
		// CloseWithError(nil) is a plain Close, so a clean scan still ends
		// in EOF. A failed scan ends in the real error instead of the EOF
		// the previous code produced — a cursor timeout, replica-set
		// failover or context deadline mid-stream used to look to the
		// consumer like a complete collection, and the destination
		// committed the truncated result as a success.
		_ = pw.CloseWithError(err)
	}()
	return pr, nil
}

func (s *Session) openDumpCursor(ctx context.Context, coll string) (*mongo.Cursor, error) {
	cur, err := s.db().Collection(coll).Find(ctx, bson.D{},
		options.Find().SetSort(bson.D{{Key: "_id", Value: 1}}))
	if err != nil {
		return nil, fmt.Errorf("mongodb: scan collection %s: %w", coll, err)
	}
	return cur, nil
}

// drainDump writes every document's raw BSON to w and reports the first real
// error, including one that only surfaces via Cursor.Err after Next returned
// false.
func drainDump(ctx context.Context, coll string, cur *mongo.Cursor, w io.Writer) (int64, error) {
	defer func() { _ = cur.Close(ctx) }()
	var n int64
	for cur.Next(ctx) {
		m, err := w.Write(cur.Current)
		n += int64(m)
		if err != nil {
			return n, err
		}
	}
	if err := cur.Err(); err != nil {
		return n, fmt.Errorf("mongodb: read collection %s: %w", coll, err)
	}
	return n, nil
}

// stagedDump materializes coll's BSON stream into a local temp file once per
// Session and returns its path and size. Held under s.mu for the duration so
// concurrent chunk readers wait for one snapshot instead of racing to build
// several.
func (s *Session) stagedDump(ctx context.Context, coll string) (string, int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if d, ok := s.dumps[coll]; ok {
		return d.path, d.size, nil
	}

	f, err := os.CreateTemp("", "movexa-mongodb-dump-*"+dumpExt)
	if err != nil {
		return "", 0, fmt.Errorf("mongodb: create local snapshot of %s: %w", coll, err)
	}
	cur, err := s.openDumpCursor(ctx, coll)
	if err != nil {
		cleanupFile(f)
		return "", 0, err
	}
	bw := bufio.NewWriterSize(f, 1<<20)
	n, err := drainDump(ctx, coll, cur, bw)
	if err == nil {
		err = bw.Flush()
	}
	if err == nil {
		err = f.Close()
	}
	if err != nil {
		cleanupFile(f)
		return "", 0, fmt.Errorf("mongodb: snapshot collection %s: %w", coll, err)
	}

	s.dumps[coll] = stagedDump{path: f.Name(), size: n}
	return f.Name(), n, nil
}

func cleanupFile(f *os.File) {
	_ = f.Close()
	_ = os.Remove(f.Name())
}

// NewWriter stages the incoming BSON stream on local disk; nothing reaches
// the database until Commit. off must be 0: this connector replaces a whole
// collection at Commit, so there is no partial-append position to resume
// from. (Every in-tree caller passes 0 — see transports/stream and
// transports/croc.)
func (s *Session) NewWriter(ctx context.Context, key string, off, total int64, _ connector.Object) (connector.Writer, error) {
	coll, err := collectionName(key)
	if err != nil {
		return nil, err
	}
	if off != 0 {
		return nil, fmt.Errorf("%w: mongodb cannot resume a collection load at byte offset %d — Commit replaces the whole collection", connector.ErrNotSupported, off)
	}
	tmp, err := os.CreateTemp("", "movexa-mongodb-load-*"+dumpExt)
	if err != nil {
		return nil, fmt.Errorf("mongodb: create local scratch file for %s: %w", key, err)
	}
	return &Writer{session: s, key: key, coll: coll, tmp: tmp, total: total}, nil
}

// Mkdir is a no-op: MongoDB has no directory concept, and a collection comes
// into existence when Commit publishes it.
func (s *Session) Mkdir(ctx context.Context, key string) error { return nil }

type Writer struct {
	session *Session
	key     string
	coll    string
	tmp     *os.File
	total   int64

	staging string // scratch collection created by Commit, if any
}

func (w *Writer) Write(p []byte) (int, error) { return w.tmp.Write(p) }

// Commit parses the staged concatenated-BSON stream and publishes it as coll,
// replacing whatever was there.
//
// Mechanism: load every document into a fresh scratch collection
// ("movexa_tmp_<nonce>"), then renameCollection it over the target with
// dropTarget. What that does and does not guarantee, stated honestly:
//
//   - Nothing is visible under the target name until this final rename, as
//     pkg/connector.Writer requires. Readers never observe a half-loaded
//     collection, and a failure part-way through the load leaves the target
//     exactly as it was — the previous implementation inserted straight into
//     the target, so an ordered InsertMany that failed on document 4,000 left
//     the first 3,999 permanently visible and Abort could not undo them.
//   - It is a *replace*, so re-running the same job overwrites instead of
//     failing with duplicate _id (E11000).
//   - It is NOT a transaction. renameCollection with dropTarget is a metadata
//     operation, effectively atomic on a standalone or replica set, but the
//     server drops the target before renaming, so a concurrent reader can
//     briefly see the collection as absent. It never sees partial data.
//   - Indexes, collection options and validators on the target are NOT
//     preserved: they belong to the dropped collection, and the published one
//     carries only the scratch collection's (i.e. just _id). This connector
//     has always moved documents, not schema.
//   - On a sharded cluster renameCollection is more restricted; a failure
//     there surfaces as a real error rather than a partial write.
func (w *Writer) Commit(ctx context.Context) (connector.Object, error) {
	defer w.cleanup()

	if _, err := w.tmp.Seek(0, io.SeekStart); err != nil {
		return connector.Object{}, fmt.Errorf("mongodb: rewind scratch file for %s: %w", w.key, err)
	}

	staging, err := stagingCollectionName()
	if err != nil {
		return connector.Object{}, err
	}
	w.staging = staging
	db := w.session.db()

	// Create it explicitly so an empty source stream still publishes an empty
	// collection: with no documents InsertMany would never create the
	// namespace and the rename would fail with NamespaceNotFound.
	if err := db.CreateCollection(ctx, staging); err != nil {
		return connector.Object{}, fmt.Errorf("mongodb: create scratch collection for %s: %w", w.key, err)
	}
	stagingColl := db.Collection(staging)

	if err := loadStream(ctx, stagingColl, w.tmp); err != nil {
		w.dropStaging(ctx)
		return connector.Object{}, fmt.Errorf("mongodb: load %s: %w", w.key, err)
	}

	if err := w.session.renameOver(ctx, staging, w.coll); err != nil {
		w.dropStaging(ctx)
		return connector.Object{}, fmt.Errorf("mongodb: publish %s: %w", w.key, err)
	}
	w.staging = "" // consumed by the rename

	return w.session.Stat(ctx, w.key)
}

// loadStream walks the concatenated-BSON framing document by document and
// inserts in bounded batches. Note the contrast with the previous code, which
// handed the whole buffer to bson.Unmarshal and broke out of its loop on the
// "invalid document length" that call always returns for a multi-document
// buffer: the batch stayed empty, InsertMany was never reached, and Commit
// returned success. Here a malformed or truncated stream — including a
// non-BSON source such as a file:// text file — is a hard error.
func loadStream(ctx context.Context, coll *mongo.Collection, r io.Reader) error {
	br := bufio.NewReaderSize(r, 1<<20)
	batch := make([]any, 0, insertBatchDocs)
	var batchBytes int

	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		if _, err := coll.InsertMany(ctx, batch, options.InsertMany().SetOrdered(false)); err != nil {
			return err
		}
		batch = batch[:0]
		batchBytes = 0
		return nil
	}

	for {
		doc, err := readRawDocument(br)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
		batch = append(batch, doc)
		batchBytes += len(doc)
		if len(batch) >= insertBatchDocs || batchBytes >= insertBatchBytes {
			if err := flush(); err != nil {
				return err
			}
		}
	}
	return flush()
}

// readRawDocument reads exactly one BSON document off r using its own 4-byte
// little-endian length prefix — the only framing the stream has. It returns
// io.EOF, and only io.EOF, at a clean document boundary; a prefix that is
// implausible, or a document that ends early, is an error.
func readRawDocument(r io.Reader) (bson.Raw, error) {
	var hdr [4]byte
	switch _, err := io.ReadFull(r, hdr[:]); {
	case errors.Is(err, io.EOF):
		return nil, io.EOF
	case err != nil:
		return nil, fmt.Errorf("mongodb: truncated BSON length prefix: %w", err)
	}

	n := int64(binary.LittleEndian.Uint32(hdr[:]))
	if n < 5 || n > maxBSONDocSize {
		return nil, fmt.Errorf("mongodb: implausible BSON document length %d — stream is not concatenated BSON", n)
	}

	buf := make([]byte, n)
	copy(buf, hdr[:])
	if _, err := io.ReadFull(r, buf[4:]); err != nil {
		return nil, fmt.Errorf("mongodb: truncated BSON document of %d bytes: %w", n, err)
	}
	doc := bson.Raw(buf)
	if err := doc.Validate(); err != nil {
		return nil, fmt.Errorf("mongodb: invalid BSON document: %w", err)
	}
	return doc, nil
}

// renameOver publishes from as to, replacing to if it exists.
func (s *Session) renameOver(ctx context.Context, from, to string) error {
	cmd := bson.D{
		{Key: "renameCollection", Value: s.dbName + "." + from},
		{Key: "to", Value: s.dbName + "." + to},
		{Key: "dropTarget", Value: true},
	}
	return s.client.Database("admin").RunCommand(ctx, cmd).Err()
}

func stagingCollectionName() (string, error) {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("mongodb: name scratch collection: %w", err)
	}
	return stagingPrefix + hex.EncodeToString(b[:]), nil
}

// Abort discards everything Commit would have published: the local scratch
// file and, if Commit failed between creating the scratch collection and
// renaming it, that collection too. It must not be called after a successful
// Commit (see pkg/connector.Writer).
func (w *Writer) Abort(ctx context.Context) error {
	w.cleanup()
	w.dropStaging(ctx)
	return nil
}

func (w *Writer) dropStaging(ctx context.Context) {
	if w.staging == "" {
		return
	}
	// context.WithoutCancel: cleanup must still run when the transfer was
	// cancelled, which is precisely when Abort tends to be called.
	_ = w.session.db().Collection(w.staging).Drop(context.WithoutCancel(ctx))
	w.staging = ""
}

func (w *Writer) cleanup() {
	if w.tmp == nil {
		return
	}
	cleanupFile(w.tmp)
	w.tmp = nil
}

func (s *Session) Delete(ctx context.Context, key string) error {
	coll, err := collectionName(key)
	if err != nil {
		return err
	}
	if err := s.db().Collection(coll).Drop(ctx); err != nil {
		return fmt.Errorf("mongodb: drop collection %s: %w", coll, err)
	}
	s.mu.Lock()
	if d, ok := s.dumps[coll]; ok {
		_ = os.Remove(d.path)
		delete(s.dumps, coll)
	}
	s.mu.Unlock()
	return nil
}

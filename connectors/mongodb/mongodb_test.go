package mongodb

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/deziss/movexa/pkg/connector"
)

// testDB is the database every integration test in this file works inside.
const testDB = "movexa_connector_test"

// testSession dials a real dev MongoDB (the `mongodb` service in
// docker-compose.yml, or export MOVEXA_TEST_MONGO_HOST), skipping entirely if
// unreachable — the same convention every other connector's tests use (see
// connectors/postgres/postgres_test.go's testSession).
//
// Open() builds the connection string from Scheme+Host+Path plus Params, so
// credentials belong in Host ("user:pass@host:port") the same way
// connectors/postgres expects them.
func testSession(t *testing.T) *Session {
	t.Helper()
	host := envOr("MOVEXA_TEST_MONGO_HOST", "127.0.0.1:27018")
	c := New()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	sess, err := c.Open(ctx, connector.Endpoint{Scheme: "mongodb", Host: host, Path: testDB})
	if err != nil {
		t.Skipf("no reachable test MongoDB at %s: %v", host, err)
	}
	t.Cleanup(func() { _ = sess.Close() })
	return sess.(*Session)
}

func envOr(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}

func uniq(prefix string) string {
	return fmt.Sprintf("%s_%d", prefix, time.Now().UnixNano())
}

// sampleDoc is deliberately not flat: a nested subdocument, an array, an
// explicit null and a non-ASCII string all have to survive the raw-BSON
// round trip byte for byte.
func sampleDoc(i int) bson.D {
	return bson.D{
		{Key: "_id", Value: i},
		{Key: "name", Value: fmt.Sprintf("naïve-Ω-%d", i)},
		{Key: "nested", Value: bson.D{
			{Key: "a", Value: i},
			{Key: "b", Value: bson.A{1, 2, 3}},
			{Key: "deep", Value: bson.D{{Key: "ok", Value: true}}},
		}},
		{Key: "tags", Value: bson.A{"α", "β", i}},
		{Key: "maybe", Value: nil},
	}
}

// seed creates coll with n sampleDocs and registers its removal.
func seed(t *testing.T, s *Session, coll string, n int) {
	t.Helper()
	ctx := context.Background()
	docs := make([]any, 0, n)
	for i := 0; i < n; i++ {
		docs = append(docs, sampleDoc(i))
	}
	if _, err := s.db().Collection(coll).InsertMany(ctx, docs); err != nil {
		t.Fatalf("seed %s: %v", coll, err)
	}
	dropLater(t, s, coll)
}

func dropLater(t *testing.T, s *Session, coll string) {
	t.Helper()
	t.Cleanup(func() {
		_ = s.db().Collection(coll).Drop(context.Background())
	})
}

func countDocs(t *testing.T, s *Session, coll string) int64 {
	t.Helper()
	n, err := s.db().Collection(coll).CountDocuments(context.Background(), bson.D{})
	if err != nil {
		t.Fatalf("count %s: %v", coll, err)
	}
	return n
}

func rawDoc(t *testing.T, s *Session, coll string, id int) bson.Raw {
	t.Helper()
	raw, err := s.db().Collection(coll).FindOne(context.Background(), bson.D{{Key: "_id", Value: id}}).Raw()
	if err != nil {
		t.Fatalf("fetch %s _id=%d: %v", coll, id, err)
	}
	return raw
}

func readAllOf(t *testing.T, s *Session, key string, off, length int64) []byte {
	t.Helper()
	r, err := s.NewReader(context.Background(), key, off, length)
	if err != nil {
		t.Fatalf("NewReader(%s, %d, %d): %v", key, off, length, err)
	}
	defer r.Close()
	b, err := io.ReadAll(r)
	if err != nil {
		t.Fatalf("read %s [%d,+%d): %v", key, off, length, err)
	}
	return b
}

// writeAndCommit runs the destination half of a transfer: one NewWriter, the
// bytes, one Commit — exactly the sequence transports/stream performs.
func writeAndCommit(t *testing.T, s *Session, key string, data []byte) connector.Object {
	t.Helper()
	ctx := context.Background()
	w, err := s.NewWriter(ctx, key, 0, int64(len(data)), connector.Object{})
	if err != nil {
		t.Fatalf("NewWriter(%s): %v", key, err)
	}
	if _, err := w.Write(data); err != nil {
		t.Fatalf("Write(%s): %v", key, err)
	}
	obj, err := w.Commit(ctx)
	if err != nil {
		t.Fatalf("Commit(%s): %v", key, err)
	}
	return obj
}

// TestMultiDocumentRoundTrip is the M1 regression test: 500 documents read
// out through NewReader and loaded back in through NewWriter/Commit must
// arrive as 500 documents, byte-identical.
//
// The old Commit fed the whole concatenated-BSON buffer to bson.Unmarshal,
// which rejects any buffer whose first document's declared length is not the
// whole buffer, then `break`ed out of its loop on that error. Result: every
// collection with two or more documents produced an EMPTY destination and a
// reported success. Only a single-document collection ever transferred, which
// is why no scheme/capability assertion could ever have caught this — it takes
// really moving bytes through both halves against a real server.
func TestMultiDocumentRoundTrip(t *testing.T) {
	s := testSession(t)
	ctx := context.Background()

	const nDocs = 500
	src, dst := uniq("src"), uniq("dst")
	seed(t, s, src, nDocs)
	dropLater(t, s, dst)

	srcObj, err := s.Stat(ctx, src+dumpExt)
	if err != nil {
		t.Fatalf("Stat source: %v", err)
	}

	data := readAllOf(t, s, src+dumpExt, 0, 0)
	if len(data) == 0 {
		t.Fatal("NewReader produced no bytes")
	}
	// M2: Size is a byte count, and it agrees with the stream it describes.
	if srcObj.Size != int64(len(data)) {
		t.Fatalf("Stat().Size = %d but NewReader produced %d bytes", srcObj.Size, len(data))
	}
	if srcObj.Size == nDocs {
		t.Fatalf("Stat().Size = %d, which is the document count, not a byte count", srcObj.Size)
	}
	if got := srcObj.Meta["doc_count"]; got != fmt.Sprint(nDocs) {
		t.Fatalf("Meta[doc_count] = %q, want %d", got, nDocs)
	}

	dstObj := writeAndCommit(t, s, dst+dumpExt, data)

	if got := countDocs(t, s, dst); got != nDocs {
		t.Fatalf("destination holds %d documents, want %d", got, nDocs)
	}
	if dstObj.Size != srcObj.Size {
		t.Fatalf("committed Object.Size = %d, want %d (source byte size)", dstObj.Size, srcObj.Size)
	}

	// Spot-check content, not just cardinality: first, middle and last
	// documents must be byte-identical, which covers the nested
	// subdocument, the array, the null and the non-ASCII string.
	for _, id := range []int{0, nDocs / 2, nDocs - 1} {
		want, got := rawDoc(t, s, src, id), rawDoc(t, s, dst, id)
		if !bytes.Equal(want, got) {
			t.Fatalf("_id=%d differs:\n src %v\n dst %v", id, want, got)
		}
	}
	// And the destination's whole stream must equal the source's.
	if out := readAllOf(t, s, dst+dumpExt, 0, 0); !bytes.Equal(out, data) {
		t.Fatalf("destination stream is %d bytes, source stream is %d bytes", len(out), len(data))
	}
}

// TestRangedReadHonorsOffsetAndLength pins M3. internal/engine/plan.go's
// itemModeFor chunks purely on `size > chunkThreshold` and never consults
// Caps.RandomRead, so a mongodb source over 8MiB WILL be handed byte ranges
// by transports/stream. NewReader used to name both range arguments `_` and
// return the entire collection for every one of them, so the sequential
// chunked path concatenated N full copies into the destination and
// checkpointed per-chunk digests over the wrong bytes.
func TestRangedReadHonorsOffsetAndLength(t *testing.T) {
	s := testSession(t)

	src := uniq("ranged")
	seed(t, s, src, 300)
	key := src + dumpExt
	whole := readAllOf(t, s, key, 0, 0)
	if len(whole) < 4000 {
		t.Fatalf("seeded stream is only %d bytes, too small to range-test", len(whole))
	}

	total := int64(len(whole))
	const chunk = 1000

	t.Run("sequential ranges reassemble the stream", func(t *testing.T) {
		var got []byte
		for off := int64(0); off < total; off += chunk {
			length := int64(chunk)
			if off+length > total {
				length = total - off
			}
			part := readAllOf(t, s, key, off, length)
			if int64(len(part)) != length {
				t.Fatalf("range [%d,+%d) returned %d bytes", off, length, len(part))
			}
			got = append(got, part...)
		}
		if !bytes.Equal(got, whole) {
			t.Fatalf("reassembled %d bytes, want %d", len(got), len(whole))
		}
	})

	t.Run("individual ranges match the right slice", func(t *testing.T) {
		cases := []struct{ off, length int64 }{
			{0, 10},
			{1, 1},
			{7, 3333},
			{total / 2, 100},
			{total - 5, 5},
			{total / 3, 0},    // length 0 => to the end
			{total - 3, 9999}, // past the end => clamped to the end
			{total, 10},       // entirely past the end => empty
		}
		for _, c := range cases {
			want := whole[c.off:]
			if c.length > 0 && c.off+c.length < total {
				want = whole[c.off : c.off+c.length]
			}
			got := readAllOf(t, s, key, c.off, c.length)
			if !bytes.Equal(got, want) {
				t.Fatalf("range [%d,+%d): got %d bytes, want %d", c.off, c.length, len(got), len(want))
			}
		}
	})

	t.Run("chunked transfer lands every document", func(t *testing.T) {
		dst := uniq("ranged_dst")
		dropLater(t, s, dst)
		var assembled []byte
		for off := int64(0); off < total; off += chunk {
			length := int64(chunk)
			if off+length > total {
				length = total - off
			}
			assembled = append(assembled, readAllOf(t, s, key, off, length)...)
		}
		writeAndCommit(t, s, dst+dumpExt, assembled)
		if got := countDocs(t, s, dst); got != 300 {
			t.Fatalf("chunk-assembled destination holds %d documents, want 300", got)
		}
	})
}

// TestStatDistinguishesAbsentFromEmpty pins M5. EstimatedDocumentCount
// returns (0, nil) for a collection that does not exist, so Stat used to hand
// back Object{Size: 0}, nil for a nonexistent destination — a
// destination-exists probe could never fail — while reporting a real auth
// failure or dropped connection as ErrNotFound.
func TestStatDistinguishesAbsentFromEmpty(t *testing.T) {
	s := testSession(t)
	ctx := context.Background()

	absent := uniq("definitely_absent")
	if obj, err := s.Stat(ctx, absent+dumpExt); !errors.Is(err, connector.ErrNotFound) {
		t.Fatalf("Stat of a nonexistent collection = (%+v, %v), want ErrNotFound", obj, err)
	}

	empty := uniq("empty")
	if err := s.db().CreateCollection(ctx, empty); err != nil {
		t.Fatalf("create empty collection: %v", err)
	}
	dropLater(t, s, empty)

	obj, err := s.Stat(ctx, empty+dumpExt)
	if err != nil {
		t.Fatalf("Stat of an existing empty collection: %v", err)
	}
	if obj.Size != 0 || obj.Meta["doc_count"] != "0" {
		t.Fatalf("empty collection reported Size=%d doc_count=%q, want 0/\"0\"", obj.Size, obj.Meta["doc_count"])
	}

	// And a read of something absent is ErrNotFound too, not a silently
	// empty (silently successful) transfer.
	if _, err := s.NewReader(ctx, absent+dumpExt, 0, 0); !errors.Is(err, connector.ErrNotFound) {
		t.Fatalf("NewReader of a nonexistent collection = %v, want ErrNotFound", err)
	}
}

// TestCommitReplacesCollection pins M6. The old Commit called InsertMany
// straight into the destination, so a second run of the same job died on
// duplicate _id (E11000) and a partial ordered insert left documents
// permanently visible that Abort could not remove.
func TestCommitReplacesCollection(t *testing.T) {
	s := testSession(t)

	src := uniq("replace_src")
	seed(t, s, src, 500)
	data := readAllOf(t, s, src+dumpExt, 0, 0)

	dst := uniq("replace_dst")
	dropLater(t, s, dst)

	// First run.
	writeAndCommit(t, s, dst+dumpExt, data)
	if got := countDocs(t, s, dst); got != 500 {
		t.Fatalf("after first commit: %d documents, want 500", got)
	}

	// Re-run of the same job: must overwrite, not fail with E11000 and not
	// append to 1000.
	writeAndCommit(t, s, dst+dumpExt, data)
	if got := countDocs(t, s, dst); got != 500 {
		t.Fatalf("after re-run: %d documents, want 500 (append or duplicate-key)", got)
	}

	// A shorter source must shrink the destination — replace, not merge.
	short := uniq("replace_short")
	seed(t, s, short, 3)
	writeAndCommit(t, s, dst+dumpExt, readAllOf(t, s, short+dumpExt, 0, 0))
	if got := countDocs(t, s, dst); got != 3 {
		t.Fatalf("after committing a 3-document stream: %d documents, want 3", got)
	}

	// An empty stream is a legal replace too: the destination exists and is
	// empty, rather than the commit failing on a missing scratch namespace.
	writeAndCommit(t, s, dst+dumpExt, nil)
	if got := countDocs(t, s, dst); got != 0 {
		t.Fatalf("after committing an empty stream: %d documents, want 0", got)
	}
}

// TestCommitRejectsMalformedStream is the other half of M1: a source whose
// bytes are not concatenated BSON (file:// pointed at a text file, say, or a
// truncated transfer) must fail loudly. The old loop `break`ed on the parse
// error and returned Stat()'s success, so such a run wrote zero documents and
// reported OK.
func TestCommitRejectsMalformedStream(t *testing.T) {
	s := testSession(t)
	ctx := context.Background()

	src := uniq("malformed_src")
	seed(t, s, src, 20)
	good := readAllOf(t, s, src+dumpExt, 0, 0)

	cases := []struct {
		name string
		data []byte
	}{
		{"csv text", []byte("id,name\n1,Alice\n2,Bob\n")},
		{"truncated document", good[:len(good)-7]},
		{"trailing garbage", append(append([]byte{}, good...), 0xff, 0xff, 0xff, 0xff, 0x01)},
		{"short prefix", []byte{0x10, 0x00}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			dst := uniq("malformed_dst")
			dropLater(t, s, dst)

			w, err := s.NewWriter(ctx, dst+dumpExt, 0, int64(len(c.data)), connector.Object{})
			if err != nil {
				t.Fatalf("NewWriter: %v", err)
			}
			if _, err := w.Write(c.data); err != nil {
				t.Fatalf("Write: %v", err)
			}
			if _, err := w.Commit(ctx); err == nil {
				t.Fatalf("Commit accepted a malformed stream and reported success")
			}
			// A failed commit must publish nothing at all.
			if _, err := s.Stat(ctx, dst+dumpExt); !errors.Is(err, connector.ErrNotFound) {
				t.Fatalf("failed Commit left %s behind (Stat err = %v)", dst, err)
			}
		})
	}
}

// TestReaderSurfacesCursorErrors pins M4. cursor.Next returns false both at
// exhaustion and on failure, so the old reader closed the pipe with a nil
// error on a mid-stream cursor failure and the consumer saw a clean EOF — the
// destination committed a truncated collection and the run reported success.
// Cancelling the context part-way through forces exactly that shape of
// failure (the seeded collection needs more than one cursor batch, hence 500
// documents against a default first batch of 101).
func TestReaderSurfacesCursorErrors(t *testing.T) {
	s := testSession(t)

	src := uniq("cursor_err")
	seed(t, s, src, 500)

	ctx, cancel := context.WithCancel(context.Background())
	r, err := s.NewReader(ctx, src+dumpExt, 0, 0)
	if err != nil {
		cancel()
		t.Fatalf("NewReader: %v", err)
	}
	defer r.Close()

	buf := make([]byte, 64)
	if _, err := io.ReadFull(r, buf); err != nil {
		cancel()
		t.Fatalf("initial read: %v", err)
	}
	cancel()

	if _, err := io.ReadAll(r); err == nil {
		t.Fatal("reader reported a clean EOF after its cursor was cancelled mid-stream")
	}
}

// TestDiscoverReportsByteSizes covers the Discover half of M2 and M4, and the
// staging-collection filter.
func TestDiscoverReportsByteSizes(t *testing.T) {
	s := testSession(t)
	ctx := context.Background()

	src := uniq("discover")
	seed(t, s, src, 120)
	whole := readAllOf(t, s, src+dumpExt, 0, 0)

	staging := stagingPrefix + "deadbeef"
	if err := s.db().CreateCollection(ctx, staging); err != nil {
		t.Fatalf("create staging collection: %v", err)
	}
	dropLater(t, s, staging)

	var found bool
	for obj, err := range s.Discover(ctx, connector.DiscoverOpts{}) {
		if err != nil {
			t.Fatalf("Discover: %v", err)
		}
		if obj.Key == staging+dumpExt {
			t.Fatalf("Discover surfaced a %s* scratch collection", stagingPrefix)
		}
		if obj.Key != src+dumpExt {
			continue
		}
		found = true
		if obj.Size != int64(len(whole)) {
			t.Fatalf("Discover reported Size=%d, want %d bytes", obj.Size, len(whole))
		}
		if obj.Meta["doc_count"] != "120" {
			t.Fatalf("Discover reported doc_count=%q, want 120", obj.Meta["doc_count"])
		}
	}
	if !found {
		t.Fatalf("Discover never yielded %s", src+dumpExt)
	}

	// Prefix narrowing still works.
	for obj, err := range s.Discover(ctx, connector.DiscoverOpts{Prefix: src}) {
		if err != nil {
			t.Fatalf("Discover(prefix): %v", err)
		}
		if obj.Key != src+dumpExt {
			t.Fatalf("Discover(prefix=%s) yielded %s", src, obj.Key)
		}
	}
}

// TestParamsReachTheDriver pins the live half of M7: Endpoint.String() emits
// only scheme://host/path, so before the fix every query parameter was
// dropped — "?tls=true" was dialed in the clear and "?authSource=admin" could
// never authenticate. A replicaSet the server is not a member of has to make
// Open fail; the same endpoint without it has to succeed.
func TestParamsReachTheDriver(t *testing.T) {
	_ = testSession(t) // skip unless a real server is reachable

	host := envOr("MOVEXA_TEST_MONGO_HOST", "127.0.0.1:27018")
	c := New()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	ep := connector.Endpoint{
		Scheme: "mongodb",
		Host:   host,
		Path:   testDB,
		Params: map[string]string{"replicaSet": "movexa-no-such-replica-set"},
	}
	sess, err := c.Open(ctx, ep)
	if err == nil {
		_ = sess.Close()
		t.Fatal("Open succeeded with replicaSet pointing at a set the server is not in — Params are being dropped")
	}
}

func TestBuildURI(t *testing.T) {
	tests := []struct {
		name    string
		ep      connector.Endpoint
		want    string
		wantErr bool
	}{
		{
			name: "params are emitted, sorted and encoded",
			ep: connector.Endpoint{
				Scheme: "mongodb",
				Host:   "user@db.example.com:27017",
				Path:   "appdb",
				Params: map[string]string{"tls": "true", "authSource": "admin", "replicaSet": "rs0"},
			},
			want: "mongodb://user@db.example.com:27017/appdb?authSource=admin&replicaSet=rs0&tls=true",
		},
		{
			name: "no params",
			ep:   connector.Endpoint{Scheme: "mongodb", Host: "h:27017", Path: "appdb"},
			want: "mongodb://h:27017/appdb",
		},
		{
			name: "empty path still keeps the slash before the query",
			ep: connector.Endpoint{
				Scheme: "mongodb", Host: "h:27017",
				Params: map[string]string{"tls": "true"},
			},
			want: "mongodb://h:27017/?tls=true",
		},
		{
			name: "leading slash in path is not doubled",
			ep:   connector.Endpoint{Scheme: "mongodb", Host: "h:27017", Path: "/appdb"},
			want: "mongodb://h:27017/appdb",
		},
		{
			name:    "no host",
			ep:      connector.Endpoint{Scheme: "mongodb", Path: "appdb"},
			wantErr: true,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := buildURI(tc.ep)
			if tc.wantErr {
				if !errors.Is(err, connector.ErrInvalidURI) {
					t.Fatalf("buildURI err = %v, want ErrInvalidURI", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("buildURI: %v", err)
			}
			if got != tc.want {
				t.Fatalf("buildURI = %q, want %q", got, tc.want)
			}
		})
	}
}

// TestReadRawDocument is the server-free unit pin on M1's root cause: the
// concatenated-BSON framing must be walked one length prefix at a time, and
// anything else must be an error rather than a silent stop.
func TestReadRawDocument(t *testing.T) {
	one := mustMarshal(t, bson.D{{Key: "_id", Value: 1}, {Key: "s", Value: "héllo"}})
	two := mustMarshal(t, bson.D{{Key: "_id", Value: 2}})
	stream := append(append([]byte{}, one...), two...)

	r := bytes.NewReader(stream)
	for i, want := range [][]byte{one, two} {
		got, err := readRawDocument(r)
		if err != nil {
			t.Fatalf("document %d: %v", i, err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("document %d = %v, want %v", i, got, want)
		}
	}
	if _, err := readRawDocument(r); !errors.Is(err, io.EOF) {
		t.Fatalf("end of stream err = %v, want io.EOF", err)
	}

	bad := []struct {
		name string
		data []byte
	}{
		{"empty length prefix", []byte{0x01, 0x02}},
		{"length below minimum", []byte{0x02, 0x00, 0x00, 0x00, 0x00}},
		{"absurd length", []byte{0xff, 0xff, 0xff, 0x7f, 0x00}},
		{"truncated body", one[:len(one)-2]},
		{"text", []byte("id,name\n1,Alice\n")},
	}
	for _, c := range bad {
		t.Run(c.name, func(t *testing.T) {
			if _, err := readRawDocument(bytes.NewReader(c.data)); err == nil || errors.Is(err, io.EOF) {
				t.Fatalf("readRawDocument accepted %q (err = %v)", c.name, err)
			}
		})
	}
}

// TestBSONUnmarshalCannotWalkConcatenatedFraming records the driver behaviour
// this file's framing logic is built on, so a future driver bump that changes
// it is caught here rather than in production: bson.Unmarshal rejects any
// buffer that is not exactly one document (mongo-driver/v2 bson/unmarshal.go,
// "invalid document length"). Building Commit on it was M1.
func TestBSONUnmarshalCannotWalkConcatenatedFraming(t *testing.T) {
	one := mustMarshal(t, bson.D{{Key: "_id", Value: 1}})
	two := append(append([]byte{}, one...), mustMarshal(t, bson.D{{Key: "_id", Value: 2}})...)

	var raw bson.Raw
	if err := bson.Unmarshal(one, &raw); err != nil {
		t.Fatalf("single-document buffer should unmarshal: %v", err)
	}
	if err := bson.Unmarshal(two, &raw); err == nil {
		t.Fatal("bson.Unmarshal accepted a two-document buffer; revisit readRawDocument's framing assumption")
	}
}

func mustMarshal(t *testing.T, v any) []byte {
	t.Helper()
	b, err := bson.Marshal(v)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	return b
}

func TestNewWriterRejectsNonZeroOffset(t *testing.T) {
	s := testSession(t)
	_, err := s.NewWriter(context.Background(), uniq("off")+dumpExt, 128, 512, connector.Object{})
	if !errors.Is(err, connector.ErrNotSupported) {
		t.Fatalf("NewWriter(off=128) err = %v, want ErrNotSupported", err)
	}
}

func TestCollectionName(t *testing.T) {
	tests := []struct {
		key     string
		want    string
		wantErr bool
	}{
		{key: "users.bson", want: "users"},
		{key: "users", want: "users"},
		{key: "a.b.bson", want: "a.b"},
		{key: ".bson", wantErr: true},
		{key: "", wantErr: true},
		{key: "bad$name.bson", wantErr: true},
	}
	for _, tc := range tests {
		got, err := collectionName(tc.key)
		if tc.wantErr {
			if err == nil {
				t.Fatalf("collectionName(%q) = %q, want error", tc.key, got)
			}
			continue
		}
		if err != nil || got != tc.want {
			t.Fatalf("collectionName(%q) = (%q, %v), want %q", tc.key, got, err, tc.want)
		}
	}
}

func TestAbortDiscardsStagedBytes(t *testing.T) {
	s := testSession(t)
	ctx := context.Background()

	dst := uniq("aborted")
	dropLater(t, s, dst)

	w, err := s.NewWriter(ctx, dst+dumpExt, 0, 0, connector.Object{})
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	if _, err := w.Write(mustMarshal(t, bson.D{{Key: "_id", Value: 1}})); err != nil {
		t.Fatalf("Write: %v", err)
	}
	if err := w.Abort(ctx); err != nil {
		t.Fatalf("Abort: %v", err)
	}
	if _, err := s.Stat(ctx, dst+dumpExt); !errors.Is(err, connector.ErrNotFound) {
		t.Fatalf("after Abort, Stat = %v, want ErrNotFound", err)
	}
}

func TestDeleteDropsCollection(t *testing.T) {
	s := testSession(t)
	ctx := context.Background()

	coll := uniq("deleted")
	seed(t, s, coll, 5)
	if _, err := s.Stat(ctx, coll+dumpExt); err != nil {
		t.Fatalf("Stat before Delete: %v", err)
	}
	if err := s.Delete(ctx, coll+dumpExt); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if _, err := s.Stat(ctx, coll+dumpExt); !errors.Is(err, connector.ErrNotFound) {
		t.Fatalf("Stat after Delete = %v, want ErrNotFound", err)
	}
}

func TestMongoDBConnectorSchemeAndCapabilities(t *testing.T) {
	c := New()
	if c.Scheme() != "mongodb" {
		t.Fatalf("expected scheme mongodb, got %s", c.Scheme())
	}
	caps := c.Capabilities()
	if caps.RandomRead || caps.RandomWrite {
		t.Fatalf("expected RandomRead and RandomWrite to be false")
	}
}

func TestMongoDBOpenFailsGracefullyWithoutServer(t *testing.T) {
	c := New()
	ctx := context.Background()

	ep := connector.Endpoint{
		Scheme: "mongodb",
		Host:   "127.0.0.1:55436", // Non-listening port
		Path:   "test_db",
	}
	_, err := c.Open(ctx, ep)
	if err == nil {
		t.Fatalf("expected error when connecting to unreachable mongodb port")
	}
}

func TestMongoDBOpenWithEnvSecret(t *testing.T) {
	os.Setenv("TEST_MONGO_PASS", "secret123")
	defer os.Unsetenv("TEST_MONGO_PASS")

	c := New()
	ctx := context.Background()

	ep := connector.Endpoint{
		Scheme: "mongodb",
		Host:   "user@127.0.0.1:55436",
		Path:   "test_db",
		Secret: "env:TEST_MONGO_PASS",
	}
	_, err := c.Open(ctx, ep)
	if err == nil {
		t.Fatalf("expected ping error on unreachable port")
	}
}

// TestOpenRejectsSecretWithoutUsername: a SecretRef is only a password, so
// without a username in Host there is nothing to attach it to. Failing here
// beats dialing anonymously and reporting a confusing auth error later.
func TestOpenRejectsSecretWithoutUsername(t *testing.T) {
	os.Setenv("TEST_MONGO_PASS", "secret123")
	defer os.Unsetenv("TEST_MONGO_PASS")

	_, err := New().Open(context.Background(), connector.Endpoint{
		Scheme: "mongodb",
		Host:   "127.0.0.1:55436",
		Path:   "test_db",
		Secret: "env:TEST_MONGO_PASS",
	})
	if err == nil {
		t.Fatal("expected an error for a secret with no username to attach it to")
	}
}

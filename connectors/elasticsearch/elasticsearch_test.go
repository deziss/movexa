package elasticsearch

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"testing"
	"time"

	"github.com/deziss/movexa/pkg/connector"
)

// testSession dials a real dev Elasticsearch (export
// MOVEXA_TEST_ES_HOST to override), skipping entirely if unreachable —
// same convention every other connector's tests use. A session addresses
// the whole cluster (Discover/Stat/NewReader/NewWriter all take the index
// name as their own key, not something fixed at Open time), so Path here
// is arbitrary.
func testSession(t *testing.T) connector.Session {
	t.Helper()
	host := envOr("MOVEXA_TEST_ES_HOST", "127.0.0.1:9201")
	c := New()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	sess, err := c.Open(ctx, connector.Endpoint{Scheme: "elasticsearch", Host: host})
	if err != nil {
		t.Skipf("no reachable test Elasticsearch at %s: %v", host, err)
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

// TestReadWriteRoundTrip proves NewReader's output is valid NDJSON bulk
// actions Commit's _bulk POST can consume directly — the actual bug (the
// old NewReader returned a raw /_search JSON response, which is a
// completely different shape from what /_bulk expects) can only be caught
// by really moving documents through both sides against a real cluster.
// It also proves scrolling actually walks the whole index: 1500 documents,
// well past the old hardcoded size=1000 that silently truncated anything
// larger.
func TestReadWriteRoundTrip(t *testing.T) {
	sess := testSession(t)
	ctx := context.Background()
	esSess := sess.(*Session)

	suffix := fmt.Sprintf("%d", time.Now().UnixNano())
	srcIndex := "src-" + suffix
	dstIndex := "dst-" + suffix
	const docCount = 1500

	var bulkBody bytes.Buffer
	for i := 0; i < docCount; i++ {
		fmt.Fprintf(&bulkBody, `{"index":{"_index":%q,"_id":"%d"}}`+"\n", srcIndex, i)
		fmt.Fprintf(&bulkBody, `{"n":%d,"note":"doc %d"}`+"\n", i, i)
	}
	seedReq, err := http.NewRequestWithContext(ctx, "POST", esSess.baseURL+"/_bulk?refresh=true", &bulkBody)
	if err != nil {
		t.Fatal(err)
	}
	seedReq.Header.Set("Content-Type", "application/x-ndjson")
	seedResp, err := esSess.client.Do(seedReq)
	if err != nil {
		t.Fatalf("seed bulk index: %v", err)
	}
	defer seedResp.Body.Close()
	var seedResult struct {
		Errors bool `json:"errors"`
	}
	if err := json.NewDecoder(seedResp.Body).Decode(&seedResult); err != nil {
		t.Fatalf("decode seed bulk response: %v", err)
	}
	if seedResult.Errors {
		t.Fatal("seed bulk index reported errors")
	}

	r, err := sess.NewReader(ctx, srcIndex+".ndjson", 0, 0)
	if err != nil {
		t.Fatalf("NewReader: %v", err)
	}
	ndjson, err := io.ReadAll(r)
	r.Close()
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if len(ndjson) == 0 {
		t.Fatal("NewReader produced no bytes")
	}

	w, err := sess.NewWriter(ctx, dstIndex+".ndjson", 0, int64(len(ndjson)), connector.Object{})
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	if _, err := w.Write(ndjson); err != nil {
		t.Fatalf("Write: %v", err)
	}
	if _, err := w.Commit(ctx); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	// Bulk-write refreshes aren't immediate; force one before counting.
	refreshReq, _ := http.NewRequestWithContext(ctx, "POST", esSess.baseURL+"/"+dstIndex+"/_refresh", nil)
	if resp, err := esSess.client.Do(refreshReq); err == nil {
		resp.Body.Close()
	}

	countReq, _ := http.NewRequestWithContext(ctx, "GET", esSess.baseURL+"/"+dstIndex+"/_count", nil)
	countResp, err := esSess.client.Do(countReq)
	if err != nil {
		t.Fatalf("count destination index: %v", err)
	}
	defer countResp.Body.Close()
	var countResult struct {
		Count int `json:"count"`
	}
	if err := json.NewDecoder(countResp.Body).Decode(&countResult); err != nil {
		t.Fatalf("decode count response: %v", err)
	}
	if countResult.Count != docCount {
		t.Fatalf("destination index has %d documents, want %d (scroll pagination past the old 1000-doc cap)", countResult.Count, docCount)
	}

	delReq, _ := http.NewRequestWithContext(ctx, "DELETE", esSess.baseURL+"/"+srcIndex+","+dstIndex, nil)
	if resp, err := esSess.client.Do(delReq); err == nil {
		resp.Body.Close()
	}
}

func TestElasticsearchConnectorSchemeAndCapabilities(t *testing.T) {
	c := New()
	if c.Scheme() != "elasticsearch" {
		t.Fatalf("expected scheme elasticsearch, got %s", c.Scheme())
	}
	caps := c.Capabilities()
	if caps.RandomRead || caps.RandomWrite {
		t.Fatalf("expected RandomRead and RandomWrite to be false")
	}
}

func TestElasticsearchOpenFailsGracefullyWithoutServer(t *testing.T) {
	c := New()
	ctx := context.Background()

	ep := connector.Endpoint{
		Scheme: "elasticsearch",
		Host:   "127.0.0.1:55438", // Non-listening port
		Path:   "my_index",
		Params: map[string]string{"insecure": "true"},
	}
	_, err := c.Open(ctx, ep)
	if err == nil {
		t.Fatalf("expected error when connecting to unreachable elasticsearch port")
	}
}

func TestElasticsearchOpenWithEnvSecret(t *testing.T) {
	os.Setenv("TEST_ES_PASS", "secret123")
	defer os.Unsetenv("TEST_ES_PASS")

	c := New()
	ctx := context.Background()

	ep := connector.Endpoint{
		Scheme: "elasticsearch",
		Host:   "elastic@127.0.0.1:55438",
		Path:   "my_index",
		Secret: "env:TEST_ES_PASS",
		Params: map[string]string{"insecure": "true"},
	}
	_, err := c.Open(ctx, ep)
	if err == nil {
		t.Fatalf("expected ping error on unreachable port")
	}
}

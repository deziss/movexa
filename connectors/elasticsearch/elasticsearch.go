// Package elasticsearch implements the elasticsearch:// and es:// connector for
// Elasticsearch and OpenSearch index document migration via native REST & Bulk APIs.
// See docs/CONNECTOR_GUIDE.md for the general connector-writing pattern.
//
// # Endpoint URI
//
// elasticsearch://[user:pass@]host[:port]/index_name[?insecure=true]
//
// # Credentials
//
// Resolved via SecretRef ("env:MOVEXA_ES_PASSWORD" or secret in URI).
package elasticsearch

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"iter"
	"net/http"

	"os"
	"strconv"
	"strings"
	"time"

	"github.com/deziss/movexa/pkg/connector"
)

// Connector is the elasticsearch:// connector.
type Connector struct{}

func New() *Connector { return &Connector{} }

func (c *Connector) Scheme() connector.Scheme { return "elasticsearch" }

func (c *Connector) Capabilities() connector.Caps {
	return connector.Caps{
		RandomRead:  false, // NDJSON document bulk streaming
		RandomWrite: false,
		ServerCopy:  false,
		Multipart:   false,
		NativeHash:  connector.HashNone,
		Location:    connector.LocalityLAN,
	}
}

func init() { connector.Register(New()) }

func (c *Connector) Open(ctx context.Context, ep connector.Endpoint) (connector.Session, error) {
	host := ep.Host
	if host == "" {
		host = "localhost:9200"
	} else if !strings.Contains(host, ":") {
		host += ":9200"
	}

	scheme := "http"
	if ep.Params["tls"] == "true" || ep.Params["https"] == "true" {
		scheme = "https"
	}

	baseURL := fmt.Sprintf("%s://%s", scheme, host)

	insecure := ep.Params["insecure"] == "true" || ep.Params["insecure"] == "1"
	tr := &http.Transport{
		TLSClientConfig: &tls.Config{InsecureSkipVerify: insecure},
	}
	client := &http.Client{Transport: tr, Timeout: 10 * time.Second}

	user := ""
	pass := ""
	if idx := strings.Index(host, "@"); idx != -1 {
		userPass := host[:idx]
		if pIdx := strings.Index(userPass, ":"); pIdx != -1 {
			user = userPass[:pIdx]
			pass = userPass[pIdx+1:]
		}
	}

	if ep.Secret != "" {
		if resolved := os.Getenv(strings.TrimPrefix(string(ep.Secret), "env:")); resolved != "" {
			pass = resolved
		}
	}

	indexName := strings.TrimPrefix(ep.Path, "/")

	sess := &Session{
		client:    client,
		baseURL:   baseURL,
		user:      user,
		pass:      pass,
		indexName: indexName,
	}

	// Ping cluster
	if err := sess.ping(ctx); err != nil {
		return nil, fmt.Errorf("elasticsearch: ping %s: %w", baseURL, err)
	}

	return sess, nil
}

// Session represents an active elasticsearch:// session.
type Session struct {
	client    *http.Client
	baseURL   string
	user      string
	pass      string
	indexName string
}

func (s *Session) Close() error { return nil }

func (s *Session) ping(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, "GET", s.baseURL+"/", nil)
	if err != nil {
		return err
	}
	if s.user != "" || s.pass != "" {
		req.SetBasicAuth(s.user, s.pass)
	}

	resp, err := s.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		return fmt.Errorf("HTTP status %d", resp.StatusCode)
	}
	return nil
}

func (s *Session) Discover(ctx context.Context, opts connector.DiscoverOpts) iter.Seq2[connector.Object, error] {
	return func(yield func(connector.Object, error) bool) {
		url := s.baseURL + "/_cat/indices?format=json"
		req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
		if err != nil {
			yield(connector.Object{}, fmt.Errorf("elasticsearch: discover indices: %w", err))
			return
		}
		if s.user != "" || s.pass != "" {
			req.SetBasicAuth(s.user, s.pass)
		}

		resp, err := s.client.Do(req)
		if err != nil {
			yield(connector.Object{}, err)
			return
		}
		defer resp.Body.Close()

		var indices []map[string]any
		if err := json.NewDecoder(resp.Body).Decode(&indices); err != nil {
			yield(connector.Object{}, err)
			return
		}

		for _, idxMap := range indices {
			index, _ := idxMap["index"].(string)
			if strings.HasPrefix(index, ".") {
				continue // skip system indices
			}

			key := index + ".ndjson"
			if opts.Prefix != "" && !strings.HasPrefix(key, opts.Prefix) {
				continue
			}

			docsCountStr, _ := idxMap["docs.count"].(string)
			docsCount, _ := strconv.ParseInt(docsCountStr, 10, 64)

			storeSize, _ := idxMap["store.size"].(string)

			obj := connector.Object{
				Key:     key,
				Kind:    connector.KindFile,
				Size:    docsCount,
				ModTime: time.Now(),
				Meta: map[string]string{
					"index":      index,
					"docs_count": fmt.Sprintf("%d", docsCount),
					"store_size": storeSize,
				},
			}

			if !yield(obj, nil) {
				return
			}
		}
	}
}

func (s *Session) Stat(ctx context.Context, key string) (connector.Object, error) {
	index := strings.TrimSuffix(key, ".ndjson")
	url := fmt.Sprintf("%s/%s/_stats", s.baseURL, index)

	req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
	if err != nil {
		return connector.Object{}, err
	}
	if s.user != "" || s.pass != "" {
		req.SetBasicAuth(s.user, s.pass)
	}

	resp, err := s.client.Do(req)
	if err != nil {
		return connector.Object{}, err
	}
	defer resp.Body.Close()

	if resp.StatusCode == 404 {
		return connector.Object{}, fmt.Errorf("%w: %s", connector.ErrNotFound, key)
	}

	var stats struct {
		All struct {
			Primaries struct {
				Docs struct {
					Count int64 `json:"count"`
				} `json:"docs"`
				Store struct {
					SizeInBytes int64 `json:"size_in_bytes"`
				} `json:"store"`
			} `json:"primaries"`
		} `json:"_all"`
	}

	_ = json.NewDecoder(resp.Body).Decode(&stats)

	return connector.Object{
		Key:     key,
		Kind:    connector.KindFile,
		Size:    stats.All.Primaries.Docs.Count,
		ModTime: time.Now(),
		Meta: map[string]string{
			"index":         index,
			"docs_count":    fmt.Sprintf("%d", stats.All.Primaries.Docs.Count),
			"size_in_bytes": fmt.Sprintf("%d", stats.All.Primaries.Store.SizeInBytes),
		},
	}, nil
}

func (s *Session) NewReader(ctx context.Context, key string, _, _ int64) (io.ReadCloser, error) {
	index := strings.TrimSuffix(key, ".ndjson")
	url := fmt.Sprintf("%s/%s/_search?scroll=1m&size=1000", s.baseURL, index)

	req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
	if err != nil {
		return nil, err
	}
	if s.user != "" || s.pass != "" {
		req.SetBasicAuth(s.user, s.pass)
	}

	resp, err := s.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("elasticsearch: search %s: %w", index, err)
	}

	pr, pw := io.Pipe()
	go func() {
		defer resp.Body.Close()
		bodyBytes, _ := io.ReadAll(resp.Body)
		_, _ = pw.Write(bodyBytes)
		_ = pw.Close()
	}()

	return pr, nil
}

func (s *Session) NewWriter(ctx context.Context, key string, _, total int64, _ connector.Object) (connector.Writer, error) {
	tmp, err := os.CreateTemp("", "movexa-es-*")
	if err != nil {
		return nil, fmt.Errorf("elasticsearch: create temp for %s: %w", key, err)
	}
	return &Writer{session: s, key: key, tmp: tmp}, nil
}

func (s *Session) Mkdir(ctx context.Context, key string) error { return nil }

type Writer struct {
	session *Session
	key     string
	tmp     *os.File
}

func (w *Writer) Write(p []byte) (int, error) {
	return w.tmp.Write(p)
}

func (w *Writer) Commit(ctx context.Context) (connector.Object, error) {
	defer w.cleanup()
	index := strings.TrimSuffix(w.key, ".ndjson")
	url := fmt.Sprintf("%s/%s/_bulk", w.session.baseURL, index)

	if _, err := w.tmp.Seek(0, io.SeekStart); err != nil {
		return connector.Object{}, fmt.Errorf("elasticsearch: rewind scratch: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, "POST", url, w.tmp)
	if err != nil {
		return connector.Object{}, err
	}
	req.Header.Set("Content-Type", "application/x-ndjson")
	if w.session.user != "" || w.session.pass != "" {
		req.SetBasicAuth(w.session.user, w.session.pass)
	}

	resp, err := w.session.client.Do(req)
	if err != nil {
		return connector.Object{}, fmt.Errorf("elasticsearch: bulk index into %s: %w", index, err)
	}
	defer resp.Body.Close()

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
	index := strings.TrimSuffix(key, ".ndjson")
	url := fmt.Sprintf("%s/%s", s.baseURL, index)
	req, err := http.NewRequestWithContext(ctx, "DELETE", url, nil)
	if err != nil {
		return err
	}
	if s.user != "" || s.pass != "" {
		req.SetBasicAuth(s.user, s.pass)
	}
	resp, err := s.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	return nil
}

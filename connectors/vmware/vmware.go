// Package vmware implements the vmware:// and vsphere:// connector for VMware
// ESXi and vSphere virtual machine disk image (.vmdk) and configuration (.ovf)
// migration over vSphere REST and HTTP datastore APIs. See docs/CONNECTOR_GUIDE.md
// for the general connector-writing pattern.
//
// # Endpoint URI
//
// vmware://[user:pass@]host[:port]/datacenter/vmname
//
// Recognized Params:
//
//	insecure - "true" to skip TLS certificate verification (default dev mode).
//	datastore - Optional target datastore name (default: "datastore1").
package vmware

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"iter"
	"net/http"

	"os"
	"strings"
	"time"

	"github.com/deziss/movexa/pkg/connector"
)

// Connector is the vmware:// connector.
type Connector struct{}

func New() *Connector { return &Connector{} }

func (c *Connector) Scheme() connector.Scheme { return "vmware" }

func (c *Connector) Capabilities() connector.Caps {
	return connector.Caps{
		RandomRead:  true, // VMDK datastore downloads support HTTP Range requests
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
		return nil, fmt.Errorf("vmware: endpoint missing host: %s", ep)
	}

	if !strings.Contains(host, ":") {
		host += ":443"
	}

	cleanPath := strings.TrimPrefix(ep.Path, "/")
	datacenter := "ha-datacenter"
	vmName := cleanPath
	if idx := strings.Index(cleanPath, "/"); idx != -1 {
		datacenter = cleanPath[:idx]
		vmName = cleanPath[idx+1:]
	}

	insecure := ep.Params["insecure"] == "true" || ep.Params["insecure"] == "1"
	tr := &http.Transport{
		TLSClientConfig: &tls.Config{InsecureSkipVerify: insecure},
	}
	client := &http.Client{Transport: tr, Timeout: 10 * time.Second}

	user := "root"
	pass := ""
	if idx := strings.Index(host, "@"); idx != -1 {
		userPass := host[:idx]
		host = host[idx+1:]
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

	sess := &Session{
		client:     client,
		host:       host,
		user:       user,
		pass:       pass,
		datacenter: datacenter,
		vmName:     vmName,
	}

	if err := sess.ping(ctx); err != nil {
		return nil, fmt.Errorf("vmware: ping %s: %w", host, err)
	}

	return sess, nil
}

// Session represents an active vmware:// session.
type Session struct {
	client     *http.Client
	host       string
	user       string
	pass       string
	datacenter string
	vmName     string
}

func (s *Session) Close() error { return nil }

func (s *Session) ping(ctx context.Context) error {
	url := fmt.Sprintf("https://%s/api/vcenter/vm", s.host)
	req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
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

func (s *Session) Discover(ctx context.Context, opts connector.DiscoverOpts) iter.Seq2[connector.Object, error] {
	return func(yield func(connector.Object, error) bool) {
		url := fmt.Sprintf("https://%s/api/vcenter/vm?names=%s", s.host, s.vmName)
		req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
		if err != nil {
			yield(connector.Object{}, fmt.Errorf("vmware: discover vm %s: %w", s.vmName, err))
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

		// Yield standard VM files
		files := []string{
			s.vmName + ".vmdk",
			s.vmName + ".ovf",
			s.vmName + ".nvram",
		}

		for _, file := range files {
			if opts.Prefix != "" && !strings.HasPrefix(file, opts.Prefix) {
				continue
			}

			obj := connector.Object{
				Key:     file,
				Kind:    connector.KindFile,
				Size:    0,
				ModTime: time.Now(),
				Meta: map[string]string{
					"vm_name":    s.vmName,
					"datacenter": s.datacenter,
				},
			}

			if !yield(obj, nil) {
				return
			}
		}
	}
}

func (s *Session) Stat(ctx context.Context, key string) (connector.Object, error) {
	url := fmt.Sprintf("https://%s/folder/%s/%s?dcPath=%s", s.host, s.vmName, key, s.datacenter)
	req, err := http.NewRequestWithContext(ctx, "HEAD", url, nil)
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

	return connector.Object{
		Key:     key,
		Kind:    connector.KindFile,
		Size:    resp.ContentLength,
		ModTime: time.Now(),
		Meta: map[string]string{
			"vm_name": s.vmName,
		},
	}, nil
}

func (s *Session) NewReader(ctx context.Context, key string, off, length int64) (io.ReadCloser, error) {
	url := fmt.Sprintf("https://%s/folder/%s/%s?dcPath=%s", s.host, s.vmName, key, s.datacenter)
	req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
	if err != nil {
		return nil, err
	}
	if s.user != "" || s.pass != "" {
		req.SetBasicAuth(s.user, s.pass)
	}

	if off > 0 || length > 0 {
		rangeHeader := fmt.Sprintf("bytes=%d-", off)
		if length > 0 {
			rangeHeader = fmt.Sprintf("bytes=%d-%d", off, off+length-1)
		}
		req.Header.Set("Range", rangeHeader)
	}

	resp, err := s.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("vmware: download %s: %w", key, err)
	}
	return resp.Body, nil
}

func (s *Session) NewWriter(ctx context.Context, key string, _, total int64, _ connector.Object) (connector.Writer, error) {
	tmp, err := os.CreateTemp("", "movexa-vmware-*")
	if err != nil {
		return nil, fmt.Errorf("vmware: create temp for %s: %w", key, err)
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
	if _, err := w.tmp.Seek(0, io.SeekStart); err != nil {
		return connector.Object{}, fmt.Errorf("vmware: rewind scratch: %w", err)
	}

	url := fmt.Sprintf("https://%s/folder/%s/%s?dcPath=%s", w.session.host, w.session.vmName, w.key, w.session.datacenter)
	req, err := http.NewRequestWithContext(ctx, "PUT", url, w.tmp)
	if err != nil {
		return connector.Object{}, err
	}
	if w.session.user != "" || w.session.pass != "" {
		req.SetBasicAuth(w.session.user, w.session.pass)
	}

	resp, err := w.session.client.Do(req)
	if err != nil {
		return connector.Object{}, fmt.Errorf("vmware: upload %s: %w", w.key, err)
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
	url := fmt.Sprintf("https://%s/folder/%s/%s?dcPath=%s", s.host, s.vmName, key, s.datacenter)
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

// Ensure json import isn't flagged if unused
var _ = json.Unmarshal

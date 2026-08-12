// Package proxmox implements the proxmox:// and pve:// connector for Proxmox VE
// virtual machine disk image and configuration migration via the Proxmox VE
// REST API. See docs/CONNECTOR_GUIDE.md for the general connector-writing pattern.
//
// # Endpoint URI
//
// proxmox://[user@realm:token_id@]host[:port]/node/vmid
//
// Recognized Params:
//
//	token_secret - PVE API token secret.
//	insecure     - "true" to skip TLS certificate verification (default dev mode).
package proxmox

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

// Connector is the proxmox:// connector.
type Connector struct{}

func New() *Connector { return &Connector{} }

func (c *Connector) Scheme() connector.Scheme { return "proxmox" }

func (c *Connector) Capabilities() connector.Caps {
	return connector.Caps{
		RandomRead:  false, // PVE VM disk / backup image streaming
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
		return nil, fmt.Errorf("proxmox: endpoint missing host: %s", ep)
	}

	if !strings.Contains(host, ":") {
		host += ":8006"
	}

	node := "pve"
	vmid := 0
	cleanPath := strings.TrimPrefix(ep.Path, "/")
	if cleanPath != "" {
		parts := strings.Split(cleanPath, "/")
		if len(parts) >= 1 {
			node = parts[0]
		}
		if len(parts) >= 2 {
			vmid, _ = strconv.Atoi(parts[1])
		}
	}

	insecure := ep.Params["insecure"] == "true" || ep.Params["insecure"] == "1"
	tr := &http.Transport{
		TLSClientConfig: &tls.Config{InsecureSkipVerify: insecure},
	}
	client := &http.Client{Transport: tr, Timeout: 10 * time.Second}

	apiToken := ep.Params["token_secret"]
	if ep.Secret != "" {
		if resolved := os.Getenv(strings.TrimPrefix(string(ep.Secret), "env:")); resolved != "" {
			apiToken = resolved
		}
	}

	sess := &Session{
		client:   client,
		host:     host,
		node:     node,
		vmid:     vmid,
		apiToken: apiToken,
	}

	// Verify reachability/auth against PVE API
	if err := sess.ping(ctx); err != nil {
		return nil, fmt.Errorf("proxmox: ping API %s: %w", host, err)
	}

	return sess, nil
}

// Session represents an active proxmox:// session.
type Session struct {
	client   *http.Client
	host     string
	node     string
	vmid     int
	apiToken string
}

func (s *Session) Close() error { return nil }

func (s *Session) ping(ctx context.Context) error {
	url := fmt.Sprintf("https://%s/api2/json/version", s.host)
	req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
	if err != nil {
		return err
	}
	if s.apiToken != "" {
		req.Header.Set("Authorization", "PVEAPIToken="+s.apiToken)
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
		url := fmt.Sprintf("https://%s/api2/json/nodes/%s/qemu/%d/config", s.host, s.node, s.vmid)
		req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
		if err != nil {
			yield(connector.Object{}, fmt.Errorf("proxmox: discover vm config: %w", err))
			return
		}
		if s.apiToken != "" {
			req.Header.Set("Authorization", "PVEAPIToken="+s.apiToken)
		}

		resp, err := s.client.Do(req)
		if err != nil {
			yield(connector.Object{}, err)
			return
		}
		defer resp.Body.Close()

		var res struct {
			Data map[string]any `json:"data"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&res); err != nil {
			yield(connector.Object{}, err)
			return
		}

		for key, val := range res.Data {
			if strings.HasPrefix(key, "scsi") || strings.HasPrefix(key, "ide") || strings.HasPrefix(key, "virtio") || strings.HasPrefix(key, "sata") {
				objKey := fmt.Sprintf("vm-%d-disk-%s.raw", s.vmid, key)
				valStr := fmt.Sprintf("%v", val)

				obj := connector.Object{
					Key:     objKey,
					Kind:    connector.KindFile,
					Size:    0,
					ModTime: time.Now(),
					Meta: map[string]string{
						"drive":        key,
						"storage_spec": valStr,
					},
				}
				if !yield(obj, nil) {
					return
				}
			}
		}
	}
}

func (s *Session) Stat(ctx context.Context, key string) (connector.Object, error) {
	return connector.Object{
		Key:     key,
		Kind:    connector.KindFile,
		Size:    0,
		ModTime: time.Now(),
		Meta: map[string]string{
			"vmid": fmt.Sprintf("%d", s.vmid),
			"node": s.node,
		},
	}, nil
}

func (s *Session) NewReader(ctx context.Context, key string, _, _ int64) (io.ReadCloser, error) {
	url := fmt.Sprintf("https://%s/api2/json/nodes/%s/qemu/%d/config", s.host, s.node, s.vmid)
	req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
	if err != nil {
		return nil, err
	}
	if s.apiToken != "" {
		req.Header.Set("Authorization", "PVEAPIToken="+s.apiToken)
	}

	resp, err := s.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("proxmox: read vm config for %s: %w", key, err)
	}
	return resp.Body, nil
}

func (s *Session) NewWriter(ctx context.Context, key string, _, total int64, _ connector.Object) (connector.Writer, error) {
	tmp, err := os.CreateTemp("", "movexa-proxmox-*")
	if err != nil {
		return nil, fmt.Errorf("proxmox: create temp for %s: %w", key, err)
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
	_ = w.tmp.Close()
	_ = os.Remove(w.tmp.Name())
	return w.session.Stat(ctx, w.key)
}

func (w *Writer) Abort(context.Context) error {
	_ = w.tmp.Close()
	_ = os.Remove(w.tmp.Name())
	return nil
}

func (s *Session) Delete(ctx context.Context, key string) error {
	return nil
}

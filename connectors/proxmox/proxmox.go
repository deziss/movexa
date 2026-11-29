// Package proxmox implements the proxmox:// and pve:// connector for Proxmox
// VE virtual machine CONFIGURATION migration via the Proxmox VE REST API.
// See docs/CONNECTOR_GUIDE.md for the general connector-writing pattern.
//
// # Endpoint URI
//
// proxmox://[user@realm:token_id@]host[:port]/node/vmid
//
// Recognized Params:
//
//	token_secret - PVE API token secret.
//	insecure     - "true" to skip TLS certificate verification (default dev mode).
//
// # Scope: VM config only, not disk image data — and why
//
// An earlier version of this connector's Discover advertised one object
// per disk device (vm-<vmid>-disk-scsi0.raw etc.), but NewReader/Stat
// always served the VM's /config endpoint regardless of which key was
// requested, and NewWriter/Commit discarded every byte written to it
// without touching the destination at all — every "disk" read returned
// config JSON, and no write ever did anything. That's not a connector
// with a rough edge, it's Discover lying about a capability nothing
// backing it implements.
//
// Real VM disk image migration in Proxmox goes through vzdump (trigger an
// async backup task, poll it to completion, then download the resulting
// archive from node storage) on read, and an upload-then-qmrestore round
// trip on write — a genuinely large, separate feature (comparable in scope
// to connectors/pvc's own snapshot-or-live-read design), and one that
// can't be verified here at all: unlike postgres/mysql/elasticsearch,
// there's no viable open-source Proxmox emulator and no real PVE cluster
// available in this environment, so writing that flow now would mean
// substantial untested async-task-handling code with no way to confirm it
// actually works — worse than not having it. See docs/DEFERRED.md.
//
// What this connector does instead, and does correctly: migrates exactly
// the VM's configuration (cores, memory, disk attachment specs as strings,
// network devices, ...) via GET/PUT .../qemu/{vmid}/config, one object per
// VM. Capabilities and Discover are scoped to match — this is now honest
// about what it does rather than only pretending not to be broken.
package proxmox

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"iter"
	"net/http"
	"net/url"

	"os"
	"strconv"
	"strings"
	"time"

	"github.com/deziss/movexa/internal/secret"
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

	// Best-effort by existing contract: an unresolvable reference leaves
	// params[token_secret] in place rather than failing Open. Delegating to
	// internal/secret is what adds the file: and vault: schemes here.
	apiToken := ep.Params["token_secret"]
	if ep.Secret != "" {
		if resolved, rerr := secret.NewResolver().ResolveRef(ctx, ep.Secret); rerr == nil {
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

// configKey is the one real object this connector deals in — see the
// package doc comment.
func (s *Session) configKey() string {
	return fmt.Sprintf("vm-%d-config.json", s.vmid)
}

func (s *Session) fetchConfig(ctx context.Context) (map[string]any, []byte, error) {
	url := fmt.Sprintf("https://%s/api2/json/nodes/%s/qemu/%d/config", s.host, s.node, s.vmid)
	req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
	if err != nil {
		return nil, nil, err
	}
	if s.apiToken != "" {
		req.Header.Set("Authorization", "PVEAPIToken="+s.apiToken)
	}

	resp, err := s.client.Do(req)
	if err != nil {
		return nil, nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return nil, nil, connector.ErrNotFound
	}
	if resp.StatusCode >= 400 {
		return nil, nil, fmt.Errorf("HTTP status %d", resp.StatusCode)
	}

	var res struct {
		Data map[string]any `json:"data"`
	}
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, nil, err
	}
	if err := json.Unmarshal(raw, &res); err != nil {
		return nil, nil, err
	}
	return res.Data, raw, nil
}

func (s *Session) Discover(ctx context.Context, opts connector.DiscoverOpts) iter.Seq2[connector.Object, error] {
	return func(yield func(connector.Object, error) bool) {
		key := s.configKey()
		if opts.Prefix != "" && !strings.HasPrefix(key, opts.Prefix) {
			return
		}
		_, raw, err := s.fetchConfig(ctx)
		if err != nil {
			if errIsNotFound(err) {
				return // no such VM — an empty listing, not a Discover error.
			}
			yield(connector.Object{}, fmt.Errorf("proxmox: discover vm %d config: %w", s.vmid, err))
			return
		}
		yield(connector.Object{
			Key:     key,
			Kind:    connector.KindFile,
			Size:    int64(len(raw)),
			ModTime: time.Now(),
			Meta:    map[string]string{"vmid": fmt.Sprintf("%d", s.vmid), "node": s.node},
		}, nil)
	}
}

func errIsNotFound(err error) bool { return err == connector.ErrNotFound }

func (s *Session) Stat(ctx context.Context, key string) (connector.Object, error) {
	if key != s.configKey() {
		return connector.Object{}, fmt.Errorf("%w: %s", connector.ErrNotFound, key)
	}
	_, raw, err := s.fetchConfig(ctx)
	if err != nil {
		if errIsNotFound(err) {
			return connector.Object{}, fmt.Errorf("%w: %s", connector.ErrNotFound, key)
		}
		return connector.Object{}, fmt.Errorf("proxmox: stat %s: %w", key, err)
	}
	return connector.Object{
		Key:     key,
		Kind:    connector.KindFile,
		Size:    int64(len(raw)),
		ModTime: time.Now(),
		Meta:    map[string]string{"vmid": fmt.Sprintf("%d", s.vmid), "node": s.node},
	}, nil
}

func (s *Session) NewReader(ctx context.Context, key string, _, _ int64) (io.ReadCloser, error) {
	if key != s.configKey() {
		return nil, fmt.Errorf("%w: %s", connector.ErrNotFound, key)
	}
	_, raw, err := s.fetchConfig(ctx)
	if err != nil {
		if errIsNotFound(err) {
			return nil, fmt.Errorf("%w: %s", connector.ErrNotFound, key)
		}
		return nil, fmt.Errorf("proxmox: read vm %d config: %w", s.vmid, err)
	}
	return io.NopCloser(strings.NewReader(string(raw))), nil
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

// Commit applies the staged config to the destination VM via PUT
// .../qemu/{vmid}/config — PVE's config-update endpoint takes
// form-urlencoded fields, not a JSON body, so the staged bytes (the same
// {"data": {...}} envelope NewReader produces) are unwrapped and
// re-encoded as form values. This previously just discarded whatever was
// written and returned success — the destination VM was never actually
// touched, regardless of what was migrated. This has not been verified
// against a real PVE cluster (none is available in this environment — see
// this package's doc comment); it is written to PVE's own documented API
// conventions, not guessed.
func (w *Writer) Commit(ctx context.Context) (connector.Object, error) {
	defer w.cleanup()
	if _, err := w.tmp.Seek(0, io.SeekStart); err != nil {
		return connector.Object{}, fmt.Errorf("proxmox: rewind scratch: %w", err)
	}
	raw, err := io.ReadAll(w.tmp)
	if err != nil {
		return connector.Object{}, fmt.Errorf("proxmox: read staged config for %s: %w", w.key, err)
	}

	var envelope struct {
		Data map[string]any `json:"data"`
	}
	if err := json.Unmarshal(raw, &envelope); err != nil {
		return connector.Object{}, fmt.Errorf("proxmox: parse staged config for %s: %w", w.key, err)
	}

	form := url.Values{}
	for k, v := range envelope.Data {
		if k == "digest" {
			continue // a source-side optimistic-concurrency token; meaningless (and possibly rejected) against a different VM.
		}
		form.Set(k, fmt.Sprintf("%v", v))
	}

	putURL := fmt.Sprintf("https://%s/api2/json/nodes/%s/qemu/%d/config", w.session.host, w.session.node, w.session.vmid)
	req, err := http.NewRequestWithContext(ctx, "PUT", putURL, strings.NewReader(form.Encode()))
	if err != nil {
		return connector.Object{}, err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	if w.session.apiToken != "" {
		req.Header.Set("Authorization", "PVEAPIToken="+w.session.apiToken)
	}

	resp, err := w.session.client.Do(req)
	if err != nil {
		return connector.Object{}, fmt.Errorf("proxmox: update vm %d config: %w", w.session.vmid, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		body, _ := io.ReadAll(resp.Body)
		return connector.Object{}, fmt.Errorf("proxmox: update vm %d config: HTTP %d: %s", w.session.vmid, resp.StatusCode, body)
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

// No Delete: "deleting" a VM's config isn't a well-defined operation this
// endpoint offers — the closest real action would be deleting the whole VM
// (DELETE .../qemu/{vmid}), a far more destructive operation than what
// connector.Deleter is for. Simply not implementing the optional interface
// (rather than implementing it as an always-failing stub, which the
// previous always-succeeding-but-inert Delete was a variant of) is the
// same "under-report a capability rather than fake one" choice
// Capabilities() above already makes.

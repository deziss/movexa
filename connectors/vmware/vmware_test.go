package vmware

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/deziss/movexa/pkg/connector"
)

// These tests stand up a TLS net/http/httptest server in place of a vSphere
// or ESXi host. That covers everything this connector's correctness actually
// depends on at the HTTP level — status handling, Range semantics, auth
// propagation, URL/query shape, request framing — which is precisely the
// layer where every bug fixed in this pass lived (nothing checked a status
// code, so error pages became object content). What it deliberately does NOT
// cover is whether a real ESXi host answers these endpoints the way this
// code expects; see the package doc comment and docs/DEFERRED.md.

// --- fake datastore-browser harness -------------------------------------

type recordedReq struct {
	Method           string
	Path             string // unescaped
	Query            map[string]string
	RawQuery         string
	Range            string
	User             string
	Pass             string
	HasAuth          bool
	ContentLength    int64
	TransferEncoding []string
	Body             []byte
}

type fakeESXi struct {
	srv  *httptest.Server
	mu   sync.Mutex
	reqs []recordedReq
}

func newFakeESXi(t *testing.T, h http.HandlerFunc) *fakeESXi {
	t.Helper()
	f := &fakeESXi{}
	f.srv = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		user, pass, hasAuth := r.BasicAuth()
		q := map[string]string{}
		for k, v := range r.URL.Query() {
			if len(v) > 0 {
				q[k] = v[0]
			}
		}
		f.mu.Lock()
		f.reqs = append(f.reqs, recordedReq{
			Method: r.Method, Path: r.URL.Path, Query: q, RawQuery: r.URL.RawQuery,
			Range: r.Header.Get("Range"), User: user, Pass: pass, HasAuth: hasAuth,
			ContentLength: r.ContentLength, TransferEncoding: r.TransferEncoding, Body: body,
		})
		f.mu.Unlock()
		r.Body = io.NopCloser(strings.NewReader(string(body)))
		h(w, r)
	}))
	t.Cleanup(f.srv.Close)
	return f
}

func (f *fakeESXi) hostPort() string { return strings.TrimPrefix(f.srv.URL, "https://") }

func (f *fakeESXi) requests() []recordedReq {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]recordedReq, len(f.reqs))
	copy(out, f.reqs)
	return out
}

// last returns the most recent request matching method (and path suffix, if
// non-empty).
func (f *fakeESXi) last(t *testing.T, method, pathSuffix string) recordedReq {
	t.Helper()
	reqs := f.requests()
	for i := len(reqs) - 1; i >= 0; i-- {
		if reqs[i].Method == method && (pathSuffix == "" || strings.HasSuffix(reqs[i].Path, pathSuffix)) {
			return reqs[i]
		}
	}
	t.Fatalf("no %s request with path suffix %q was made; got %+v", method, pathSuffix, reqs)
	return recordedReq{}
}

const (
	testDatacenter = "dc1"
	testDatastore  = "ds-A"
	testVMFolder   = "my vm" // a space: VM folder names routinely have them.
	testFolderPath = "/folder/" + testVMFolder
)

// respondPing answers Open's reachability probe — a GET of the datastore
// root (/folder), which is a different URL from this session's VM folder
// (/folder/my vm) so a test's own handler can tell them apart.
func respondPing(w http.ResponseWriter, r *http.Request) bool {
	if r.Method == http.MethodGet && r.URL.Path == "/folder" {
		w.Header().Set("Content-Type", "text/html")
		_, _ = io.WriteString(w, `<html><body><a href="/folder/my%20vm/">my vm/</a></body></html>`)
		return true
	}
	return false
}

// clearAmbientCreds keeps a developer's real environment from leaking into
// the credential-resolution tests.
func clearAmbientCreds(t *testing.T) {
	t.Helper()
	t.Setenv(envUser, "")
	t.Setenv(envPassword, "")
}

func testEndpoint(f *fakeESXi) connector.Endpoint {
	return connector.Endpoint{
		Scheme: "vmware",
		Host:   f.hostPort(),
		Path:   "/" + testDatacenter + "/" + testVMFolder,
		Params: map[string]string{
			"insecure":  "true",
			"datastore": testDatastore,
			"user":      "alice",
			"password":  "hunter2",
		},
	}
}

func openSession(t *testing.T, f *fakeESXi) *Session {
	t.Helper()
	clearAmbientCreds(t)
	s, err := New().Open(context.Background(), testEndpoint(f))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	sess, ok := s.(*Session)
	if !ok {
		t.Fatalf("Open returned %T, want *Session", s)
	}
	return sess
}

// esxiErrorPage is the shape of thing that used to be handed back from
// NewReader as an object's content.
const esxiErrorPage = `<html><head><title>401 Unauthorized</title></head><body><h1>Unauthorized</h1></body></html>`

// --- connector-level basics ---------------------------------------------

func TestVMwareConnectorSchemeAndCapabilities(t *testing.T) {
	c := New()
	if c.Scheme() != "vmware" {
		t.Fatalf("expected scheme vmware, got %s", c.Scheme())
	}
	caps := c.Capabilities()
	if !caps.RandomRead {
		t.Fatalf("expected RandomRead to be true")
	}
	if caps.RandomWrite {
		t.Fatalf("expected RandomWrite to be false: the datastore write verb is a whole-object PUT")
	}
	if caps.ServerCopy || caps.Multipart || caps.Snapshot || caps.PreservePerms {
		t.Fatalf("unexpected capability advertised: %+v", caps)
	}
	if caps.NativeHash != connector.HashNone {
		t.Fatalf("expected no native hash, got %q", caps.NativeHash)
	}
}

func TestVMwareOpenFailsGracefullyWithoutServer(t *testing.T) {
	ep := connector.Endpoint{
		Scheme: "vmware",
		Host:   "127.0.0.1:55439", // Non-listening port
		Path:   "/ha-datacenter/my-vm",
		Params: map[string]string{"insecure": "true"},
	}
	if _, err := New().Open(context.Background(), ep); err == nil {
		t.Fatalf("expected error when connecting to unreachable vmware port")
	}
}

// TestVMwareOpenRejectsUnauthorizedPing pins the ping status check: the old
// ping issued a request and ignored its status entirely, so wrong or
// expired credentials still produced a "healthy" session.
func TestVMwareOpenRejectsUnauthorizedPing(t *testing.T) {
	f := newFakeESXi(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = io.WriteString(w, esxiErrorPage)
	})
	clearAmbientCreds(t)
	_, err := New().Open(context.Background(), testEndpoint(f))
	if err == nil {
		t.Fatal("Open succeeded against a host that answered the reachability probe with 401")
	}
	if !strings.Contains(err.Error(), "credentials") {
		t.Errorf("error should point at credentials, got: %v", err)
	}
}

// TestVMwareOpenResolvesCredentials pins V7: the documented user:pass@host
// form must actually authenticate, and a BARE username must not be silently
// discarded in favour of "root".
func TestVMwareOpenResolvesCredentials(t *testing.T) {
	cases := []struct {
		name       string
		host       func(hostPort string) string
		params     map[string]string
		secret     connector.SecretRef
		env        map[string]string
		wantUser   string
		wantPass   string
		wantOpenEr bool
	}{
		{
			name:     "user and password embedded in host",
			host:     func(hp string) string { return "alice:hunter2@" + hp },
			params:   map[string]string{"insecure": "true"},
			wantUser: "alice",
			wantPass: "hunter2",
		},
		{
			name:     "bare username in host is used, not replaced by root",
			host:     func(hp string) string { return "alice@" + hp },
			params:   map[string]string{"insecure": "true"},
			secret:   "env:TEST_VMWARE_PASS",
			env:      map[string]string{"TEST_VMWARE_PASS": "s3cr3t"},
			wantUser: "alice",
			wantPass: "s3cr3t",
		},
		{
			name:     "params user plus secret reference",
			host:     func(hp string) string { return hp },
			params:   map[string]string{"insecure": "true", "user": "svc-migrate"},
			secret:   "env:TEST_VMWARE_PASS",
			env:      map[string]string{"TEST_VMWARE_PASS": "s3cr3t"},
			wantUser: "svc-migrate",
			wantPass: "s3cr3t",
		},
		{
			name:     "env vars",
			host:     func(hp string) string { return hp },
			params:   map[string]string{"insecure": "true"},
			env:      map[string]string{envUser: "env-user", envPassword: "env-pass"},
			wantUser: "env-user",
			wantPass: "env-pass",
		},
		{
			name:     "no credentials configured falls back to root",
			host:     func(hp string) string { return hp },
			params:   map[string]string{"insecure": "true"},
			wantUser: defaultUser,
			wantPass: "",
		},
		{
			name:       "secret reference naming an unset env var is an error",
			host:       func(hp string) string { return hp },
			params:     map[string]string{"insecure": "true"},
			secret:     "env:TEST_VMWARE_DEFINITELY_UNSET",
			wantOpenEr: true,
		},
		{
			name:       "non-env secret reference is an error",
			host:       func(hp string) string { return hp },
			params:     map[string]string{"insecure": "true"},
			secret:     "vault:kv/movexa#esxi",
			wantOpenEr: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clearAmbientCreds(t)
			for k, v := range tc.env {
				t.Setenv(k, v)
			}
			f := newFakeESXi(t, func(w http.ResponseWriter, r *http.Request) {
				if respondPing(w, r) {
					return
				}
				w.WriteHeader(http.StatusNotFound)
			})
			ep := connector.Endpoint{
				Scheme: "vmware",
				Host:   tc.host(f.hostPort()),
				Path:   "/" + testDatacenter + "/" + testVMFolder,
				Params: tc.params,
				Secret: tc.secret,
			}
			sess, err := New().Open(context.Background(), ep)
			if tc.wantOpenEr {
				if err == nil {
					t.Fatal("expected Open to fail")
				}
				return
			}
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			t.Cleanup(func() { _ = sess.Close() })

			got := f.last(t, http.MethodGet, "/folder")
			if got.User != tc.wantUser || got.Pass != tc.wantPass {
				t.Errorf("basic auth sent = %q:%q, want %q:%q", got.User, got.Pass, tc.wantUser, tc.wantPass)
			}
		})
	}
}

// TestVMwareRequestsCarryDatacenterAndDatastore pins V8: the `datastore`
// Param was documented but never read, so no dsName ever reached the
// datastore-browser URLs. It also pins percent-escaping of a VM folder /
// key containing a space.
func TestVMwareRequestsCarryDatacenterAndDatastore(t *testing.T) {
	f := newFakeESXi(t, func(w http.ResponseWriter, r *http.Request) {
		if respondPing(w, r) {
			return
		}
		w.Header().Set("Content-Length", "3")
		if r.Method == http.MethodGet {
			_, _ = io.WriteString(w, "abc")
		}
	})
	sess := openSession(t, f)

	if _, err := sess.Stat(context.Background(), "disk 0.vmdk"); err != nil {
		t.Fatalf("Stat: %v", err)
	}
	got := f.last(t, http.MethodHead, "")
	if got.Path != testFolderPath+"/disk 0.vmdk" {
		t.Errorf("HEAD path = %q, want %q", got.Path, testFolderPath+"/disk 0.vmdk")
	}
	if got.Query["dcPath"] != testDatacenter {
		t.Errorf("dcPath = %q, want %q", got.Query["dcPath"], testDatacenter)
	}
	if got.Query["dsName"] != testDatastore {
		t.Errorf("dsName = %q, want %q (the datastore Param was previously never emitted)", got.Query["dsName"], testDatastore)
	}
	// The space must have gone out escaped, not raw.
	for _, r := range f.requests() {
		if strings.Contains(r.RawQuery, " ") {
			t.Errorf("raw query contains an unescaped space: %q", r.RawQuery)
		}
	}
}

func TestVMwareURLBuildingAndKeyValidation(t *testing.T) {
	s := &Session{host: "esxi.lan:443", datacenter: "ha-datacenter", datastore: "datastore 1", vmFolder: "my vm"}

	wantRoot := "https://esxi.lan:443/folder?dcPath=ha-datacenter&dsName=datastore+1"
	if got := s.urlFor(""); got != wantRoot {
		t.Errorf("urlFor(\"\") = %q, want %q", got, wantRoot)
	}
	wantKey := "https://esxi.lan:443/folder/my%20vm/disk%200.vmdk?dcPath=ha-datacenter&dsName=datastore+1"
	got, err := s.keyURL("disk 0.vmdk")
	if err != nil {
		t.Fatalf("keyURL: %v", err)
	}
	if got != wantKey {
		t.Errorf("keyURL = %q, want %q", got, wantKey)
	}
	if s.folderPath() != "/folder/my vm" {
		t.Errorf("folderPath = %q", s.folderPath())
	}

	for _, bad := range []string{"", "/", "../other/secrets.vmx", "..", "."} {
		if _, err := s.keyURL(bad); err == nil {
			t.Errorf("keyURL(%q) should be rejected", bad)
		}
	}
}

// --- NewReader: V1, the silent-corruption bug ---------------------------

// TestVMwareNewReaderRejectsErrorResponses is the core V1 pin: an error page
// must come back as an error, never as the object's bytes. The old code
// returned resp.Body without ever looking at the status, so those bytes were
// hashed into actual_digest, written to the destination, then re-read and
// compared against that same digest — verification PASSED on a migration
// whose every file was an ESXi error page.
func TestVMwareNewReaderRejectsErrorResponses(t *testing.T) {
	cases := []struct {
		name        string
		status      int
		wantNotFnd  bool
		wantMessage string
	}{
		{name: "unauthorized", status: http.StatusUnauthorized, wantMessage: "credentials"},
		{name: "forbidden", status: http.StatusForbidden, wantMessage: "credentials"},
		{name: "not found", status: http.StatusNotFound, wantNotFnd: true},
		{name: "server error", status: http.StatusInternalServerError, wantMessage: "500"},
		{name: "redirect loop landing on 502", status: http.StatusBadGateway, wantMessage: "502"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newFakeESXi(t, func(w http.ResponseWriter, r *http.Request) {
				if respondPing(w, r) {
					return
				}
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, esxiErrorPage)
			})
			sess := openSession(t, f)

			rc, err := sess.NewReader(context.Background(), "disk.vmdk", 0, 0)
			if err == nil {
				body, _ := io.ReadAll(rc)
				_ = rc.Close()
				t.Fatalf("NewReader returned a reader for HTTP %d; it yielded %q as the object's content", tc.status, body)
			}
			if rc != nil {
				t.Errorf("NewReader returned both an error and a non-nil reader")
			}
			if tc.wantNotFnd && !errors.Is(err, connector.ErrNotFound) {
				t.Errorf("HTTP 404 should map to connector.ErrNotFound, got: %v", err)
			}
			if !tc.wantNotFnd && errors.Is(err, connector.ErrNotFound) {
				t.Errorf("HTTP %d must not be reported as ErrNotFound: %v", tc.status, err)
			}
			if tc.wantMessage != "" && !strings.Contains(err.Error(), tc.wantMessage) {
				t.Errorf("error %q should mention %q", err, tc.wantMessage)
			}
		})
	}
}

func TestVMwareNewReaderWholeObjectSendsNoRange(t *testing.T) {
	const content = "vmdk-payload-bytes"
	f := newFakeESXi(t, func(w http.ResponseWriter, r *http.Request) {
		if respondPing(w, r) {
			return
		}
		_, _ = io.WriteString(w, content)
	})
	sess := openSession(t, f)

	rc, err := sess.NewReader(context.Background(), "disk.vmdk", 0, 0)
	if err != nil {
		t.Fatalf("NewReader: %v", err)
	}
	defer rc.Close()
	got, err := io.ReadAll(rc)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if string(got) != content {
		t.Errorf("content = %q, want %q", got, content)
	}
	if r := f.last(t, http.MethodGet, "disk.vmdk"); r.Range != "" {
		t.Errorf("whole-object read sent Range %q; connectors/s3's convention is no Range header for off==0 && length<=0", r.Range)
	}
}

func TestVMwareNewReaderRangedRead(t *testing.T) {
	const content = "0123456789abcdef"
	f := newFakeESXi(t, func(w http.ResponseWriter, r *http.Request) {
		if respondPing(w, r) {
			return
		}
		// Honour exactly one window: bytes=4-7.
		if r.Header.Get("Range") != "bytes=4-7" {
			t.Errorf("unexpected Range header %q", r.Header.Get("Range"))
		}
		w.Header().Set("Content-Range", fmt.Sprintf("bytes 4-7/%d", len(content)))
		w.Header().Set("Content-Length", "4")
		w.WriteHeader(http.StatusPartialContent)
		_, _ = io.WriteString(w, content[4:8])
	})
	sess := openSession(t, f)

	rc, err := sess.NewReader(context.Background(), "disk.vmdk", 4, 4)
	if err != nil {
		t.Fatalf("NewReader: %v", err)
	}
	defer rc.Close()
	got, err := io.ReadAll(rc)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if string(got) != "4567" {
		t.Errorf("chunk = %q, want %q", got, "4567")
	}
}

// TestVMwareNewReaderRangedRejectsFullBody pins the second half of V1:
// Caps.RandomRead is true, so the engine issues chunked ranged reads. A host
// that ignores the Range header and answers 200 with the whole object must
// not have that whole body written into one chunk's byte range.
func TestVMwareNewReaderRangedRejectsFullBody(t *testing.T) {
	const content = "0123456789abcdef"
	f := newFakeESXi(t, func(w http.ResponseWriter, r *http.Request) {
		if respondPing(w, r) {
			return
		}
		_, _ = io.WriteString(w, content) // HTTP 200, whole object, Range ignored.
	})
	sess := openSession(t, f)

	rc, err := sess.NewReader(context.Background(), "disk.vmdk", 4, 4)
	if err == nil {
		body, _ := io.ReadAll(rc)
		_ = rc.Close()
		t.Fatalf("ranged NewReader accepted a HTTP 200 whole-object answer and yielded %q for chunk [4,8)", body)
	}
	if !strings.Contains(err.Error(), "Range") {
		t.Errorf("error should name the ignored Range header, got: %v", err)
	}
}

func TestVMwareNewReaderRangedRejectsWrongLength(t *testing.T) {
	f := newFakeESXi(t, func(w http.ResponseWriter, r *http.Request) {
		if respondPing(w, r) {
			return
		}
		w.Header().Set("Content-Range", "bytes 4-5/16")
		w.Header().Set("Content-Length", "2")
		w.WriteHeader(http.StatusPartialContent)
		_, _ = io.WriteString(w, "45") // short: 2 bytes for a 4-byte request.
	})
	sess := openSession(t, f)

	rc, err := sess.NewReader(context.Background(), "disk.vmdk", 4, 4)
	if err == nil {
		_ = rc.Close()
		t.Fatal("ranged NewReader accepted a 206 answering 2 bytes for a 4-byte request")
	}
	if !strings.Contains(err.Error(), "4 bytes") {
		t.Errorf("error should report the requested length, got: %v", err)
	}
}

func TestVMwareNewReaderWholeObjectRejects206(t *testing.T) {
	f := newFakeESXi(t, func(w http.ResponseWriter, r *http.Request) {
		if respondPing(w, r) {
			return
		}
		w.Header().Set("Content-Range", "bytes 0-3/16")
		w.WriteHeader(http.StatusPartialContent)
		_, _ = io.WriteString(w, "0123")
	})
	sess := openSession(t, f)

	rc, err := sess.NewReader(context.Background(), "disk.vmdk", 0, 0)
	if err == nil {
		_ = rc.Close()
		t.Fatal("whole-object NewReader accepted a partial (206) body")
	}
}

// --- Stat: V4 ------------------------------------------------------------

// TestVMwareStatDistinguishesStatuses pins V4: only 404 used to mean "not
// found"; every other status returned a fabricated Object whose Size was the
// error body's Content-Length, so an expired session looked healthy to
// internal/engine/verify.go and to the tail of every Commit.
func TestVMwareStatDistinguishesStatuses(t *testing.T) {
	cases := []struct {
		name       string
		status     int
		wantNotFnd bool
	}{
		{name: "not found", status: http.StatusNotFound, wantNotFnd: true},
		{name: "unauthorized", status: http.StatusUnauthorized},
		{name: "forbidden", status: http.StatusForbidden},
		{name: "server error", status: http.StatusInternalServerError},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newFakeESXi(t, func(w http.ResponseWriter, r *http.Request) {
				if respondPing(w, r) {
					return
				}
				w.Header().Set("Content-Length", fmt.Sprint(len(esxiErrorPage)))
				w.WriteHeader(tc.status)
			})
			sess := openSession(t, f)

			obj, err := sess.Stat(context.Background(), "disk.vmdk")
			if err == nil {
				t.Fatalf("Stat succeeded on HTTP %d and reported %+v", tc.status, obj)
			}
			if got := errors.Is(err, connector.ErrNotFound); got != tc.wantNotFnd {
				t.Errorf("errors.Is(err, ErrNotFound) = %v, want %v (err: %v)", got, tc.wantNotFnd, err)
			}
		})
	}
}

func TestVMwareStatReportsRealSizeAndModTime(t *testing.T) {
	modTime := time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC)
	f := newFakeESXi(t, func(w http.ResponseWriter, r *http.Request) {
		if respondPing(w, r) {
			return
		}
		w.Header().Set("Content-Length", "42949672960")
		w.Header().Set("Last-Modified", modTime.Format(http.TimeFormat))
	})
	sess := openSession(t, f)

	obj, err := sess.Stat(context.Background(), "disk.vmdk")
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}
	if obj.Size != 42949672960 {
		t.Errorf("Size = %d, want 42949672960", obj.Size)
	}
	if !obj.ModTime.Equal(modTime) {
		t.Errorf("ModTime = %s, want %s (a fabricated time.Now() forces mtime-newer on every incremental run)", obj.ModTime, modTime)
	}
	if obj.Kind != connector.KindFile || obj.UID != -1 || obj.GID != -1 {
		t.Errorf("unexpected descriptor: %+v", obj)
	}
	if obj.Meta["datastore"] != testDatastore || obj.Meta["datacenter"] != testDatacenter {
		t.Errorf("Meta = %v", obj.Meta)
	}
}

func TestVMwareStatUnknownModTimeIsZero(t *testing.T) {
	f := newFakeESXi(t, func(w http.ResponseWriter, r *http.Request) {
		if respondPing(w, r) {
			return
		}
		w.Header().Set("Content-Length", "10")
	})
	sess := openSession(t, f)

	obj, err := sess.Stat(context.Background(), "disk.vmdk")
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}
	if !obj.ModTime.IsZero() {
		t.Errorf("ModTime = %s, want the zero time when the server sends no Last-Modified", obj.ModTime)
	}
}

// TestVMwareStatRejectsUnknownSize pins the guard against a -1/absent
// Content-Length becoming an Object.Size: internal/engine/plan.go copies
// that straight into transfer_items.Size, which drives the chunk layout and
// the L0 size check.
func TestVMwareStatRejectsUnknownSize(t *testing.T) {
	f := newFakeESXi(t, func(w http.ResponseWriter, r *http.Request) {
		if respondPing(w, r) {
			return
		}
		// A raw HTTP/1.1 response with no Content-Length at all; net/http's
		// ResponseWriter always frames a length, so hijack to produce it.
		if err := hijackRaw(w, "HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n"); err != nil {
			t.Errorf("hijack: %v", err)
		}
	})
	sess := openSession(t, f)

	obj, err := sess.Stat(context.Background(), "disk.vmdk")
	if err == nil {
		t.Fatalf("Stat accepted a response with no Content-Length and reported Size=%d", obj.Size)
	}
	if !strings.Contains(err.Error(), "Content-Length") {
		t.Errorf("error should name the missing Content-Length, got: %v", err)
	}
}

func hijackRaw(w http.ResponseWriter, raw string) error {
	hj, ok := w.(http.Hijacker)
	if !ok {
		return errors.New("ResponseWriter is not a Hijacker")
	}
	conn, buf, err := hj.Hijack()
	if err != nil {
		return err
	}
	defer conn.Close()
	if _, err := buf.WriteString(raw); err != nil {
		return err
	}
	return buf.Flush()
}

// --- Discover: V3 --------------------------------------------------------

const folderIndexHTML = `<html><head><title>Directory listing</title></head><body>
<h1>` + testFolderPath + `</h1>
<table>
<tr><td><a href="?C=N;O=D">Name</a></td></tr>
<tr><td><a href="/folder?dcPath=dc1&amp;dsName=ds-A">Parent Directory</a></td></tr>
<tr><td><a href="/folder/my%20vm/my%20vm.vmdk?dcPath=dc1&amp;dsName=ds-A">my vm.vmdk</a></td></tr>
<tr><td><a href="/folder/my%20vm/my%20vm_1.vmdk?dcPath=dc1&amp;dsName=ds-A">my vm_1.vmdk</a></td></tr>
<tr><td><a href="/folder/my%20vm/my%20vm.vmx?dcPath=dc1&amp;dsName=ds-A">my vm.vmx</a></td></tr>
</table></body></html>`

// TestVMwareDiscoverListsWhatTheServerReports pins V3. The old Discover
// issued a request it never read and then yielded a hardcoded
// "<vm>.vmdk/<vm>.ovf/<vm>.nvram" with Size:0 and ModTime:time.Now() — so a
// two-disk VM silently never migrated its second disk, and a VM with no
// .nvram yielded a key that does not exist (which, with V1, wrote an error
// page to the destination under that name).
func TestVMwareDiscoverListsWhatTheServerReports(t *testing.T) {
	sizes := map[string]string{
		"my vm.vmdk":   "1024",
		"my vm_1.vmdk": "2048",
		"my vm.vmx":    "512",
	}
	modTime := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	f := newFakeESXi(t, func(w http.ResponseWriter, r *http.Request) {
		if respondPing(w, r) {
			return
		}
		switch r.Method {
		case http.MethodGet:
			w.Header().Set("Content-Type", "text/html")
			_, _ = io.WriteString(w, folderIndexHTML)
		case http.MethodHead:
			name := strings.TrimPrefix(r.URL.Path, testFolderPath+"/")
			size, ok := sizes[name]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("Content-Length", size)
			w.Header().Set("Last-Modified", modTime.Format(http.TimeFormat))
		}
	})
	sess := openSession(t, f)

	got := map[string]connector.Object{}
	for obj, err := range sess.Discover(context.Background(), connector.DiscoverOpts{}) {
		if err != nil {
			t.Fatalf("Discover: %v", err)
		}
		got[obj.Key] = obj
	}

	if len(got) != 3 {
		t.Fatalf("discovered %d objects, want 3: %v", len(got), got)
	}
	for name, want := range sizes {
		obj, ok := got[name]
		if !ok {
			t.Errorf("%q was in the folder index but not discovered", name)
			continue
		}
		if fmt.Sprint(obj.Size) != want {
			t.Errorf("%q Size = %d, want %s (a hardcoded Size:0 makes the engine plan a zero-byte chunk layout)", name, obj.Size, want)
		}
		if !obj.ModTime.Equal(modTime) {
			t.Errorf("%q ModTime = %s, want %s", name, obj.ModTime, modTime)
		}
	}
	// The specific fabrications that used to be emitted regardless of what
	// the datastore actually held.
	for _, fabricated := range []string{testVMFolder + ".ovf", testVMFolder + ".nvram"} {
		if _, ok := got[fabricated]; ok {
			t.Errorf("%q was fabricated: it is not in the folder index", fabricated)
		}
	}
}

func TestVMwareDiscoverHonoursPrefix(t *testing.T) {
	f := newFakeESXi(t, func(w http.ResponseWriter, r *http.Request) {
		if respondPing(w, r) {
			return
		}
		if r.Method == http.MethodHead {
			w.Header().Set("Content-Length", "1")
			return
		}
		w.Header().Set("Content-Type", "text/html")
		_, _ = io.WriteString(w, folderIndexHTML)
	})
	sess := openSession(t, f)

	var keys []string
	for obj, err := range sess.Discover(context.Background(), connector.DiscoverOpts{Prefix: "my vm_"}) {
		if err != nil {
			t.Fatalf("Discover: %v", err)
		}
		keys = append(keys, obj.Key)
	}
	if len(keys) != 1 || keys[0] != "my vm_1.vmdk" {
		t.Errorf("prefix-filtered discovery = %v, want [my vm_1.vmdk]", keys)
	}
}

// TestVMwareDiscoverFailsOnUnrecognizedIndex is the anti-silent-skip
// decision: an unparseable index must not look like "the folder is empty",
// which would silently migrate nothing (or in mirror mode propose deleting
// the whole destination).
func TestVMwareDiscoverFailsOnUnrecognizedIndex(t *testing.T) {
	f := newFakeESXi(t, func(w http.ResponseWriter, r *http.Request) {
		if respondPing(w, r) {
			return
		}
		_, _ = io.WriteString(w, "this is not a directory index at all")
	})
	sess := openSession(t, f)

	var sawErr bool
	var n int
	for _, err := range sess.Discover(context.Background(), connector.DiscoverOpts{}) {
		if err != nil {
			sawErr = true
			break
		}
		n++
	}
	if !sawErr {
		t.Fatalf("Discover reported %d objects and no error for an unparseable HTTP 200 index", n)
	}
}

func TestVMwareDiscoverAbsentFolderIsEmpty(t *testing.T) {
	f := newFakeESXi(t, func(w http.ResponseWriter, r *http.Request) {
		if respondPing(w, r) {
			return
		}
		w.WriteHeader(http.StatusNotFound)
	})
	sess := openSession(t, f)

	for obj, err := range sess.Discover(context.Background(), connector.DiscoverOpts{}) {
		t.Fatalf("expected an empty listing for an absent folder, got (%+v, %v)", obj, err)
	}
}

func TestVMwareDiscoverPropagatesAuthFailure(t *testing.T) {
	f := newFakeESXi(t, func(w http.ResponseWriter, r *http.Request) {
		if respondPing(w, r) {
			return
		}
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = io.WriteString(w, esxiErrorPage)
	})
	sess := openSession(t, f)

	var sawErr bool
	for _, err := range sess.Discover(context.Background(), connector.DiscoverOpts{}) {
		if err != nil {
			sawErr = true
			if errors.Is(err, connector.ErrNotFound) {
				t.Errorf("401 must not be reported as ErrNotFound (which Discover treats as an empty listing): %v", err)
			}
		}
		break
	}
	if !sawErr {
		t.Fatal("Discover swallowed a 401 on the folder index")
	}
}

func TestVMwareDiscoverRecursiveWithSubdirsFailsLoudly(t *testing.T) {
	f := newFakeESXi(t, func(w http.ResponseWriter, r *http.Request) {
		if respondPing(w, r) {
			return
		}
		if r.Method == http.MethodHead {
			w.Header().Set("Content-Length", "1")
			return
		}
		w.Header().Set("Content-Type", "text/html")
		_, _ = io.WriteString(w, `<a href="/folder/my%20vm/disk.vmdk">disk.vmdk</a><a href="/folder/my%20vm/snapshots/">snapshots/</a>`)
	})
	sess := openSession(t, f)

	var sawErr bool
	for _, err := range sess.Discover(context.Background(), connector.DiscoverOpts{Recursive: true}) {
		if err != nil {
			sawErr = true
			break
		}
	}
	if !sawErr {
		t.Fatal("recursive Discover silently omitted a subdirectory instead of failing")
	}

	// Non-recursive discovery of the same folder is fine: skipping
	// subdirectories is what non-recursive means.
	var keys []string
	for obj, err := range sess.Discover(context.Background(), connector.DiscoverOpts{}) {
		if err != nil {
			t.Fatalf("non-recursive Discover: %v", err)
		}
		keys = append(keys, obj.Key)
	}
	if len(keys) != 1 || keys[0] != "disk.vmdk" {
		t.Errorf("non-recursive discovery = %v, want [disk.vmdk]", keys)
	}
}

func TestParseFolderIndex(t *testing.T) {
	const dir = "/folder/my vm"
	cases := []struct {
		name      string
		body      string
		wantFiles []string
		wantDirs  []string
	}{
		{
			name:      "absolute hrefs with escapes and entities",
			body:      folderIndexHTML,
			wantFiles: []string{"my vm.vmdk", "my vm.vmx", "my vm_1.vmdk"},
		},
		{
			name:      "relative hrefs",
			body:      `<a href="disk.vmdk">disk.vmdk</a> <a href='disk_1.vmdk'>x</a> <a href=disk_2.vmdk>y</a>`,
			wantFiles: []string{"disk.vmdk", "disk_1.vmdk", "disk_2.vmdk"},
		},
		{
			name:     "directories are separated from files",
			body:     `<a href="/folder/my%20vm/snap/">snap/</a><a href="sub/">sub/</a>`,
			wantDirs: []string{"snap", "sub"},
		},
		{
			name: "parent, self, sort links and unrelated paths are dropped",
			body: `<a href="/folder?dcPath=dc1">Parent</a><a href="/folder/my%20vm">self</a>` +
				`<a href="?C=N;O=D">sort</a><a href="#top">anchor</a><a href="../">up</a>` +
				`<a href="/folder/other%20vm/x.vmdk">elsewhere</a><a href="/folder/my%20vm/deep/x.vmdk">not direct</a>`,
		},
		{
			name:      "duplicate hrefs collapse and HREF is case-insensitive",
			body:      `<A HREF="a.vmdk">a</A><a href="a.vmdk">a</a><a  HrEf = "b.vmdk">b</a>`,
			wantFiles: []string{"a.vmdk", "b.vmdk"},
		},
		{
			name:      "ampersand in a file name",
			body:      `<a href="/folder/my%20vm/a&amp;b.vmdk?dcPath=dc1&amp;dsName=ds">a&amp;b.vmdk</a>`,
			wantFiles: []string{"a&b.vmdk"},
		},
		{
			name: "nothing parseable",
			body: "plain text, no links",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			files, dirs := parseFolderIndex(tc.body, dir)
			if strings.Join(files, ",") != strings.Join(tc.wantFiles, ",") {
				t.Errorf("files = %v, want %v", files, tc.wantFiles)
			}
			if strings.Join(dirs, ",") != strings.Join(tc.wantDirs, ",") {
				t.Errorf("dirs = %v, want %v", dirs, tc.wantDirs)
			}
		})
	}
}

// --- Writer / Commit: V2 -------------------------------------------------

func writeStaged(t *testing.T, sess *Session, key string, total int64, data string) connector.Writer {
	t.Helper()
	w, err := sess.NewWriter(context.Background(), key, 0, total, connector.Object{})
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	if _, err := io.WriteString(w, data); err != nil {
		t.Fatalf("Write: %v", err)
	}
	return w
}

// TestVMwareCommitFailsOnRejectedPut pins V2: the PUT's status was never
// inspected, so a rejected upload was reported as a successful commit — and
// on an overwrite the stale destination content was returned as the
// committed object.
func TestVMwareCommitFailsOnRejectedPut(t *testing.T) {
	for _, status := range []int{http.StatusUnauthorized, http.StatusForbidden, http.StatusLengthRequired, http.StatusInternalServerError} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			f := newFakeESXi(t, func(w http.ResponseWriter, r *http.Request) {
				if respondPing(w, r) {
					return
				}
				if r.Method == http.MethodPut {
					w.WriteHeader(status)
					_, _ = io.WriteString(w, esxiErrorPage)
					return
				}
				// A stale, already-present destination object: exactly what
				// the old code returned as "the committed object".
				w.Header().Set("Content-Length", "999")
			})
			sess := openSession(t, f)

			w := writeStaged(t, sess, "disk.vmdk", 4, "abcd")
			obj, err := w.Commit(context.Background())
			if err == nil {
				t.Fatalf("Commit succeeded on a PUT rejected with HTTP %d and reported %+v", status, obj)
			}
		})
	}
}

// TestVMwareCommitSetsContentLength pins the other half of V2: net/http does
// not infer ContentLength from an *os.File body, so every upload previously
// went out with an unknown length / chunked transfer-encoding.
func TestVMwareCommitSetsContentLength(t *testing.T) {
	const payload = "vmdk-bytes-to-upload"
	f := newFakeESXi(t, func(w http.ResponseWriter, r *http.Request) {
		if respondPing(w, r) {
			return
		}
		if r.Method == http.MethodPut {
			w.WriteHeader(http.StatusCreated)
			return
		}
		w.Header().Set("Content-Length", fmt.Sprint(len(payload)))
	})
	sess := openSession(t, f)

	w := writeStaged(t, sess, "disk.vmdk", int64(len(payload)), payload)
	obj, err := w.Commit(context.Background())
	if err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if obj.Size != int64(len(payload)) {
		t.Errorf("committed Object.Size = %d, want %d", obj.Size, len(payload))
	}

	put := f.last(t, http.MethodPut, "disk.vmdk")
	if put.ContentLength != int64(len(payload)) {
		t.Errorf("PUT ContentLength = %d, want %d", put.ContentLength, len(payload))
	}
	if len(put.TransferEncoding) != 0 {
		t.Errorf("PUT used Transfer-Encoding %v; an unknown-length upload is what an ESXi 411 answers", put.TransferEncoding)
	}
	if string(put.Body) != payload {
		t.Errorf("PUT body = %q, want %q", put.Body, payload)
	}
	if !put.HasAuth || put.User != "alice" || put.Pass != "hunter2" {
		t.Errorf("PUT auth = %q:%q (present=%v), want alice:hunter2", put.User, put.Pass, put.HasAuth)
	}
	if put.Query["dsName"] != testDatastore {
		t.Errorf("PUT dsName = %q, want %q", put.Query["dsName"], testDatastore)
	}
}

// TestVMwareCommitRejectsSizeDisagreement covers the case the old code could
// not see at all: a PUT that answers 2xx but leaves the destination holding
// something else.
func TestVMwareCommitRejectsSizeDisagreement(t *testing.T) {
	f := newFakeESXi(t, func(w http.ResponseWriter, r *http.Request) {
		if respondPing(w, r) {
			return
		}
		if r.Method == http.MethodPut {
			w.WriteHeader(http.StatusOK)
			return
		}
		w.Header().Set("Content-Length", "999") // stale/other content.
	})
	sess := openSession(t, f)

	w := writeStaged(t, sess, "disk.vmdk", 4, "abcd")
	if obj, err := w.Commit(context.Background()); err == nil {
		t.Fatalf("Commit accepted a destination reporting %d bytes for a 4-byte upload", obj.Size)
	}
}

func TestVMwareCommitFailsWhenConfirmationFails(t *testing.T) {
	f := newFakeESXi(t, func(w http.ResponseWriter, r *http.Request) {
		if respondPing(w, r) {
			return
		}
		if r.Method == http.MethodPut {
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusUnauthorized) // the confirming HEAD is refused.
	})
	sess := openSession(t, f)

	w := writeStaged(t, sess, "disk.vmdk", 4, "abcd")
	_, err := w.Commit(context.Background())
	if err == nil {
		t.Fatal("Commit succeeded although the committed object could not be confirmed")
	}
	if !strings.Contains(err.Error(), "retry is safe") {
		t.Errorf("error should say the idempotent PUT can be retried, got: %v", err)
	}
}

// TestVMwareCommitReplaysBodyAcrossRedirect covers vCenter answering a
// datastore PUT with a redirect to the ESXi host that owns the datastore:
// net/http can only replay a request body if GetBody is set.
func TestVMwareCommitReplaysBodyAcrossRedirect(t *testing.T) {
	const payload = "redirected-payload"
	var f *fakeESXi
	f = newFakeESXi(t, func(w http.ResponseWriter, r *http.Request) {
		if respondPing(w, r) {
			return
		}
		switch {
		case r.Method == http.MethodPut && !strings.Contains(r.URL.RawQuery, "moved=1"):
			http.Redirect(w, r, f.srv.URL+r.URL.Path+"?"+r.URL.RawQuery+"&moved=1", http.StatusTemporaryRedirect)
		case r.Method == http.MethodPut:
			w.WriteHeader(http.StatusOK)
		default:
			w.Header().Set("Content-Length", fmt.Sprint(len(payload)))
		}
	})
	sess := openSession(t, f)

	w := writeStaged(t, sess, "disk.vmdk", int64(len(payload)), payload)
	if _, err := w.Commit(context.Background()); err != nil {
		t.Fatalf("Commit across a 307 redirect: %v", err)
	}

	var puts int
	for _, r := range f.requests() {
		if r.Method != http.MethodPut {
			continue
		}
		puts++
		if string(r.Body) != payload {
			t.Errorf("PUT #%d body = %q, want the full payload %q", puts, r.Body, payload)
		}
	}
	if puts != 2 {
		t.Errorf("saw %d PUTs, want 2 (original + replayed)", puts)
	}
}

func TestVMwareCommitRefusesTruncatedObject(t *testing.T) {
	f := newFakeESXi(t, func(w http.ResponseWriter, r *http.Request) {
		if respondPing(w, r) {
			return
		}
		t.Errorf("no request should reach the datastore: %s %s", r.Method, r.URL.Path)
	})
	sess := openSession(t, f)

	w := writeStaged(t, sess, "disk.vmdk", 100, "only-4-bytes-of-100")
	if _, err := w.Commit(context.Background()); err == nil {
		t.Fatal("Commit published an object shorter than the size it was opened with")
	}
}

func TestVMwareAbortRemovesScratchFile(t *testing.T) {
	f := newFakeESXi(t, func(w http.ResponseWriter, r *http.Request) {
		if respondPing(w, r) {
			return
		}
		t.Errorf("Abort must not touch the destination: %s %s", r.Method, r.URL.Path)
	})
	sess := openSession(t, f)

	w := writeStaged(t, sess, "disk.vmdk", 4, "abcd")
	name := w.(*Writer).tmp.Name()
	if err := w.Abort(context.Background()); err != nil {
		t.Fatalf("Abort: %v", err)
	}
	if _, err := os.Stat(name); err == nil {
		t.Errorf("scratch file %s survived Abort", name)
	}
}

func TestVMwareNewWriterRejectsNonZeroOffset(t *testing.T) {
	f := newFakeESXi(t, func(w http.ResponseWriter, r *http.Request) {
		if respondPing(w, r) {
			return
		}
		w.WriteHeader(http.StatusNotFound)
	})
	sess := openSession(t, f)

	_, err := sess.NewWriter(context.Background(), "disk.vmdk", 4096, 8192, connector.Object{})
	if err == nil {
		t.Fatal("NewWriter accepted a nonzero offset although Caps.RandomWrite is false")
	}
	if !errors.Is(err, connector.ErrNotSupported) {
		t.Errorf("want connector.ErrNotSupported, got: %v", err)
	}
	if _, err := sess.NewWriter(context.Background(), "../escape.vmx", 0, 0, connector.Object{}); err == nil {
		t.Error("NewWriter accepted a key that escapes the VM folder")
	}
}

// --- V5: Delete is gone, not repaired -----------------------------------

// TestVMwareSessionIsNotADeleter pins the V5 resolution. The old Delete
// never checked the DELETE's status, so 401/403/404/500 all returned nil:
// in mode: mirror every dest-only file was reported as deleted while the
// datastore still held every byte, which AGENTS.md forbids outright.
// Deletion is not part of the datastore-browser HTTP surface (it is a SOAP
// FileManager.DeleteDatastoreFile_Task), so the honest fix is to not
// implement the optional interface — the same call connectors/proxmox made.
func TestVMwareSessionIsNotADeleter(t *testing.T) {
	f := newFakeESXi(t, func(w http.ResponseWriter, r *http.Request) {
		if respondPing(w, r) {
			return
		}
		w.WriteHeader(http.StatusNotFound)
	})
	sess := openSession(t, f)

	if d, ok := connector.Session(sess).(connector.Deleter); ok {
		t.Fatalf("session implements connector.Deleter (%T); an unverifiable delete against a live VM's datastore must not be advertised", d)
	}
	// The interfaces this connector genuinely does not implement either.
	if _, ok := connector.Session(sess).(connector.Copier); ok {
		t.Error("session implements connector.Copier but Caps.ServerCopy is false")
	}
	if _, ok := connector.Session(sess).(connector.MultipartResumer); ok {
		t.Error("session implements connector.MultipartResumer but Caps.Multipart is false")
	}
}

// --- V6: no whole-request timeout ---------------------------------------

// TestVMwareClientHasNoWholeRequestTimeout pins V6. http.Client.Timeout
// covers reading the response body, so the old 10-second client-wide
// timeout aborted every real VMDK read and upload mid-stream. This is
// pinned structurally (Timeout must be zero, with the deadlines moved onto
// the transport) plus behaviourally, by streaming a body across several
// flushes spread over more wall time than a single round trip; a literal
// >10s transfer would just make the suite slow.
func TestVMwareClientHasNoWholeRequestTimeout(t *testing.T) {
	const chunks = 6
	f := newFakeESXi(t, func(w http.ResponseWriter, r *http.Request) {
		if respondPing(w, r) {
			return
		}
		flusher, ok := w.(http.Flusher)
		if !ok {
			t.Fatal("ResponseWriter is not a Flusher")
		}
		for i := 0; i < chunks; i++ {
			_, _ = io.WriteString(w, "x")
			flusher.Flush()
			time.Sleep(40 * time.Millisecond)
		}
	})
	sess := openSession(t, f)

	if sess.client.Timeout != 0 {
		t.Errorf("http.Client.Timeout = %s, want 0: it covers reading the response body, so it bounds the whole disk transfer", sess.client.Timeout)
	}
	tr, ok := sess.client.Transport.(*http.Transport)
	if !ok {
		t.Fatalf("Transport is %T, want *http.Transport", sess.client.Transport)
	}
	if tr.TLSHandshakeTimeout == 0 || tr.ResponseHeaderTimeout == 0 || tr.DialContext == nil {
		t.Errorf("expected connect/handshake/first-byte scoped deadlines on the transport, got %+v", tr)
	}

	rc, err := sess.NewReader(context.Background(), "disk.vmdk", 0, 0)
	if err != nil {
		t.Fatalf("NewReader: %v", err)
	}
	defer rc.Close()
	got, err := io.ReadAll(rc)
	if err != nil {
		t.Fatalf("streaming a trickled body: %v", err)
	}
	if len(got) != chunks {
		t.Errorf("read %d bytes, want %d", len(got), chunks)
	}
}

func TestSplitUserInfoAndNormalizeHost(t *testing.T) {
	cases := []struct {
		name                       string
		host                       string
		wantRest                   string
		wantUser, wantPass         string
		wantNormalized             string
		skipNormalizedWhenRestNone bool
	}{
		{
			name: "no userinfo", host: "esxi.lan",
			wantRest: "esxi.lan", wantNormalized: "esxi.lan:443",
		},
		{
			name: "user and password", host: "alice:hunter2@esxi.lan",
			wantRest: "esxi.lan", wantUser: "alice", wantPass: "hunter2", wantNormalized: "esxi.lan:443",
		},
		{
			name: "bare username is kept", host: "alice@esxi.lan",
			wantRest: "esxi.lan", wantUser: "alice", wantNormalized: "esxi.lan:443",
		},
		{
			name: "password containing a colon, port already present", host: "alice:a:b@esxi.lan:9443",
			wantRest: "esxi.lan:9443", wantUser: "alice", wantPass: "a:b", wantNormalized: "esxi.lan:9443",
		},
		{
			name: "password containing an at sign", host: "alice:p@ss@esxi.lan",
			wantRest: "esxi.lan", wantUser: "alice", wantPass: "p@ss", wantNormalized: "esxi.lan:443",
		},
		{
			name: "bare IPv6 literal gets bracketed", host: "::1",
			wantRest: "::1", wantNormalized: "[::1]:443",
		},
		{
			name: "bracketed IPv6 with a port is left alone", host: "[fe80::1]:9443",
			wantRest: "[fe80::1]:9443", wantNormalized: "[fe80::1]:9443",
		},
		{
			name: "credentials with no host at all", host: "alice:pw@",
			wantRest: "", wantUser: "alice", wantPass: "pw", skipNormalizedWhenRestNone: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rest, user, pass := splitUserInfo(tc.host)
			if rest != tc.wantRest || user != tc.wantUser || pass != tc.wantPass {
				t.Fatalf("splitUserInfo(%q) = (%q, %q, %q), want (%q, %q, %q)",
					tc.host, rest, user, pass, tc.wantRest, tc.wantUser, tc.wantPass)
			}
			if tc.skipNormalizedWhenRestNone {
				return
			}
			if got := normalizeHost(rest); got != tc.wantNormalized {
				t.Errorf("normalizeHost(%q) = %q, want %q", rest, got, tc.wantNormalized)
			}
		})
	}
}

func TestSplitEndpointPath(t *testing.T) {
	cases := []struct {
		path       string
		wantDC     string
		wantFolder string
	}{
		{path: "/dc-east/prod vm", wantDC: "dc-east", wantFolder: "prod vm"},
		{path: "dc-east/prod vm/", wantDC: "dc-east", wantFolder: "prod vm"},
		{path: "/my-vm", wantDC: defaultDatacenter, wantFolder: "my-vm"},
		{path: "", wantDC: defaultDatacenter, wantFolder: ""},
		{path: "/", wantDC: defaultDatacenter, wantFolder: ""},
		{path: "/dc/nested/folder", wantDC: "dc", wantFolder: "nested/folder"},
	}
	for _, tc := range cases {
		t.Run(tc.path, func(t *testing.T) {
			dc, folder := splitEndpointPath(tc.path)
			if dc != tc.wantDC || folder != tc.wantFolder {
				t.Errorf("splitEndpointPath(%q) = (%q, %q), want (%q, %q)", tc.path, dc, folder, tc.wantDC, tc.wantFolder)
			}
		})
	}
}

// TestVMwareOpenAppliesDatastoreDefault checks the default datastore reaches
// the wire when no Param overrides it.
func TestVMwareOpenAppliesDatastoreDefault(t *testing.T) {
	clearAmbientCreds(t)
	f := newFakeESXi(t, func(w http.ResponseWriter, r *http.Request) {
		if respondPing(w, r) {
			return
		}
		w.WriteHeader(http.StatusNotFound)
	})
	s, err := New().Open(context.Background(), connector.Endpoint{
		Scheme: "vmware", Host: f.hostPort(), Path: "/my-vm",
		Params: map[string]string{"insecure": "true"},
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })

	got := f.last(t, http.MethodGet, "/folder")
	if got.Query["dsName"] != defaultDatastore {
		t.Errorf("dsName = %q, want the default %q", got.Query["dsName"], defaultDatastore)
	}
	if got.Query["dcPath"] != defaultDatacenter {
		t.Errorf("dcPath = %q, want the default %q", got.Query["dcPath"], defaultDatacenter)
	}
}

func TestVMwareMkdirIsANoOp(t *testing.T) {
	f := newFakeESXi(t, func(w http.ResponseWriter, r *http.Request) {
		if respondPing(w, r) {
			return
		}
		t.Errorf("Mkdir must not issue a request: %s %s", r.Method, r.URL.Path)
	})
	sess := openSession(t, f)
	if err := sess.Mkdir(context.Background(), "anything"); err != nil {
		t.Errorf("Mkdir: %v", err)
	}
}

func TestVMwareOpenRejectsEmptyHost(t *testing.T) {
	for _, host := range []string{"", "alice:pw@"} {
		if _, err := New().Open(context.Background(), connector.Endpoint{Scheme: "vmware", Host: host}); err == nil {
			t.Errorf("Open(host=%q) should fail", host)
		}
	}
}

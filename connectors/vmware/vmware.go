// Package vmware implements the vmware:// connector for VMware ESXi /
// vSphere virtual-machine files (.vmdk, .vmx, .nvram, ...) that live in a
// datastore, over the datastore-browser HTTP file-access endpoint:
//
//	GET|HEAD|PUT https://host/folder/<path>?dcPath=<datacenter>&dsName=<datastore>
//
// See docs/CONNECTOR_GUIDE.md for the general connector-writing pattern.
//
// # Endpoint URI
//
// vmware://host[:port]/datacenter/vmfolder
//
// The path's first segment is the datacenter (dcPath; "ha-datacenter" on a
// standalone ESXi host, which is the default when the path has only one
// segment) and the remainder is the VM's folder inside the datastore. An
// empty path addresses the datastore root.
//
// Recognized Params:
//
//	datastore - datastore name, emitted as dsName on every request. Default "datastore1".
//	insecure  - "true"/"1" to skip TLS certificate verification (dev/test).
//	user      - datastore-browser username. Falls back to $MOVEXA_VMWARE_USER, then "root".
//	password  - TEST/DEV-ONLY escape hatch; see Credentials below.
//
// # Credentials
//
// Resolution order, matching the three-tier convention connectors/webdav,
// connectors/smb and connectors/s3 established:
//
//	username: Params["user"] -> $MOVEXA_VMWARE_USER -> a "user@" prefix on
//	          Endpoint.Host -> "root".
//	password: Params["password"] (dev/test) -> Endpoint.Secret ("env:VARNAME",
//	          and an unresolvable reference is an error, not a silent
//	          fallthrough) -> a "user:pass@" prefix on Endpoint.Host ->
//	          $MOVEXA_VMWARE_PASSWORD.
//
// A "user[:pass]@host" Endpoint.Host is accepted for a directly constructed
// Endpoint, the same way connectors/mysql and connectors/postgres accept it,
// but note that it is NOT reachable from a URI: pkg/connector's ParseURI
// default branch sets Host = u.Host, and net/url puts userinfo in u.User,
// which ParseURI deliberately drops (a password in a URI is exactly what
// SecretRef exists to avoid). This package's doc comment previously
// advertised a "vmware://user:pass@host/..." URI form that therefore could
// never authenticate, and a bare "user@" was discarded outright — every
// request went out as "root" regardless of the configured username. Use
// Params["user"] plus a Secret reference.
//
// # Scope, and what is / is not verified
//
// There is no vSphere or ESXi server, and no viable emulator, available in
// the environment this connector was written and fixed in — the same
// constraint connectors/proxmox documents. Nothing here has been exercised
// against a real datastore. What that means concretely:
//
//   - Verified (against a net/http/httptest TLS server, in vmware_test.go):
//     every HTTP status path. Auth failures, 404s, a Range request answered
//     with a non-206, a short/oversized ranged answer, a rejected PUT, a
//     PUT whose bytes the destination then disagrees about, a 307 redirect
//     replay, credential propagation, and the exact URL/query shape
//     (dcPath + dsName, percent-escaped) of every request. The folder-index
//     parser is unit-tested against absolute, relative, escaped and
//     entity-encoded hrefs.
//   - NOT verified: that a real ESXi host answers these endpoints the way
//     this code expects — specifically (a) that its /folder directory index
//     is HTML whose entries are reachable via href attributes, and (b) that
//     it honours a byte-Range GET with a 206. Both are asserted from
//     VMware's documented datastore HTTP file-access behaviour, not from an
//     observed response. See docs/DEFERRED.md.
//
// Because of (a) and (b), every ambiguous answer is treated as a hard
// failure rather than as a plausible-looking result. That is the whole
// point of this pass: the previous version of this connector never checked
// a single HTTP status code, so an ESXi 401 or 404 error page was handed
// back from NewReader as the object's content, hashed into the transfer's
// actual_digest, written to the destination, and then re-read from the
// destination and compared against that same digest — a "successful,
// verified" migration in which every file was an error page. In the same
// spirit:
//
//   - Discover no longer fabricates its listing. It used to issue a
//     /api/vcenter/vm request whose response it never read (the leftover
//     `var _ = json.Unmarshal` at the bottom of the file was the evidence
//     that the decode was never written) and then yield a hardcoded
//     "<vm>.vmdk, <vm>.ovf, <vm>.nvram" with Size:0 and ModTime:time.Now()
//     — so a two-disk VM silently never migrated its second disk, a
//     BIOS-firmware VM yielded a .nvram key that does not exist, and every
//     item was planned with a zero-byte chunk layout that could not pass
//     the engine's size check. It now reads the real folder index and takes
//     each entry's real size and mtime from a real HEAD.
//   - A folder index that returns HTTP 200 but yields no parseable entries
//     is an error, not an empty listing: from an unverified parser those
//     two cases are indistinguishable, and reporting "empty" would silently
//     migrate nothing (or, in mirror mode, propose deleting everything). An
//     absent folder (404) IS an empty listing, matching the
//     new-destination-is-empty convention in connectors/{s3,sftp,smb,webdav}.
//   - Delete is gone rather than fixed; see the comment at the bottom of
//     this file.
//   - Timeouts are connect/handshake/first-byte scoped, never
//     whole-request. http.Client.Timeout covers reading the response body,
//     so the previous 10-second client-wide timeout aborted every VMDK read
//     and every upload mid-stream: a connector for multi-hundred-gigabyte
//     disk images could not move a single real disk.
//
// # Capabilities
//
// RandomRead is true: ranged reads are what make a large VMDK migratable in
// parallel chunks at all, and they are the documented behaviour of this
// endpoint. Since that is not verified here, NewReader refuses anything
// other than a 206 whose length matches the request — a host that ignores
// Range fails loudly instead of writing a whole-object body into one
// chunk's byte range. RandomWrite is false: the endpoint's write verb is a
// whole-object PUT with no positional/append concept, so a chunked transfer
// TO this connector goes through internal/engine's sequential path and is
// staged in a local scratch file, exactly like connectors/webdav.
package vmware

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"iter"
	"net"
	"net/http"
	"net/url"
	"os"
	"path"
	"sort"
	"strings"
	"time"

	"github.com/deziss/movexa/internal/secret"
	"github.com/deziss/movexa/pkg/connector"
)

const (
	defaultPort       = "443"
	defaultDatacenter = "ha-datacenter"
	defaultDatastore  = "datastore1"
	defaultUser       = "root"

	secretRefEnvPrefix = "env:"
	envUser            = "MOVEXA_VMWARE_USER"
	envPassword        = "MOVEXA_VMWARE_PASSWORD"

	// Timeouts are deliberately scoped to connect / TLS handshake / first
	// response header, never to a whole request: http.Client.Timeout covers
	// reading the response body too, so any whole-request deadline aborts a
	// real VMDK stream mid-transfer. See the package doc comment.
	dialTimeout           = 15 * time.Second
	tlsHandshakeTimeout   = 15 * time.Second
	responseHeaderTimeout = 60 * time.Second
	idleConnTimeout       = 90 * time.Second

	// controlOpTimeout bounds the small metadata round trips (reachability
	// ping, HEAD, folder index) which — unlike a data-plane read or upload —
	// genuinely should complete quickly.
	controlOpTimeout = 30 * time.Second

	// maxIndexBytes caps how much of a datastore folder index is read into
	// memory. One VM's folder holds a handful of files; this is a guard
	// against a pathological/hostile response, not a pagination window.
	maxIndexBytes = 4 << 20

	// maxErrBodySnippet caps how much of a failing response's body is
	// quoted back in an error message.
	maxErrBodySnippet = 512
)

// Connector is the vmware:// connector.
type Connector struct{}

func New() *Connector { return &Connector{} }

func (c *Connector) Scheme() connector.Scheme { return "vmware" }

func (c *Connector) Capabilities() connector.Caps {
	return connector.Caps{
		// Ranged GETs against the datastore browser — see the package doc
		// comment on why this stays true and what NewReader does to make an
		// unverified Range implementation fail loudly instead of corrupting.
		RandomRead: true,
		// Whole-object PUT only: no positional write, no append.
		RandomWrite:   false,
		ServerCopy:    false,
		Multipart:     false,
		NativeHash:    connector.HashNone,
		PreservePerms: false,
		Location:      connector.LocalityLAN,
	}
}

func init() { connector.Register(New()) }

func (c *Connector) Open(ctx context.Context, ep connector.Endpoint) (connector.Session, error) {
	host := ep.Host
	if host == "" {
		return nil, fmt.Errorf("vmware: endpoint missing host: %s", ep)
	}

	// Credentials embedded in Host ("user@h", "user:pass@h"), the form
	// connectors/mysql and connectors/postgres accept for a directly
	// constructed Endpoint. Split this off BEFORE defaulting the port,
	// otherwise a password containing ':' makes the port detection below
	// believe a port is already present.
	host, uriUser, uriPass := splitUserInfo(host)
	if host == "" {
		return nil, fmt.Errorf("vmware: endpoint host is only credentials, no host: %s", ep)
	}
	host = normalizeHost(host)
	datacenter, vmFolder := splitEndpointPath(ep.Path)

	user := firstNonEmpty(ep.Params["user"], os.Getenv(envUser), uriUser, defaultUser)
	pass, err := resolvePassword(ep, uriPass)
	if err != nil {
		return nil, err
	}

	// InsecureSkipVerify is opt-in via the documented `insecure` Param and
	// off by default.
	insecure := ep.Params["insecure"] == "true" || ep.Params["insecure"] == "1"
	tr := &http.Transport{
		TLSClientConfig:       &tls.Config{InsecureSkipVerify: insecure},
		DialContext:           (&net.Dialer{Timeout: dialTimeout, KeepAlive: 30 * time.Second}).DialContext,
		TLSHandshakeTimeout:   tlsHandshakeTimeout,
		ResponseHeaderTimeout: responseHeaderTimeout,
		ExpectContinueTimeout: 1 * time.Second,
		IdleConnTimeout:       idleConnTimeout,
	}

	sess := &Session{
		// No client-wide Timeout: see the doc comment on the timeout
		// constants above.
		client:     &http.Client{Transport: tr},
		host:       host,
		user:       user,
		pass:       pass,
		datacenter: datacenter,
		datastore:  firstNonEmpty(ep.Params["datastore"], defaultDatastore),
		vmFolder:   vmFolder,
	}

	if err := sess.ping(ctx); err != nil {
		return nil, fmt.Errorf("vmware: reach datastore browser on %s: %w", host, err)
	}
	return sess, nil
}

// splitUserInfo peels a "user@" / "user:pass@" prefix off an Endpoint.Host.
// It must run BEFORE the port is defaulted, otherwise a password containing
// ':' makes normalizeHost believe a port is already present. A bare username
// used to be dropped on the floor here, which silently authenticated
// everything as "root" — see the package doc comment.
func splitUserInfo(host string) (rest, user, pass string) {
	at := strings.LastIndex(host, "@")
	if at == -1 {
		return host, "", ""
	}
	userInfo, rest := host[:at], host[at+1:]
	if colon := strings.Index(userInfo, ":"); colon != -1 {
		return rest, userInfo[:colon], userInfo[colon+1:]
	}
	return rest, userInfo, ""
}

// normalizeHost appends the default port when host carries none.
// net.SplitHostPort rather than a ':' scan so a bare IPv6 literal is
// bracketed instead of mistaken for host:port.
func normalizeHost(host string) string {
	if _, _, err := net.SplitHostPort(host); err != nil {
		return net.JoinHostPort(host, defaultPort)
	}
	return host
}

// splitEndpointPath reads "/datacenter/vm/folder" as a dcPath plus the VM's
// folder inside the datastore. A single-segment path is the VM folder on the
// default (standalone-ESXi) datacenter; an empty path is the datastore root.
func splitEndpointPath(p string) (datacenter, vmFolder string) {
	clean := strings.Trim(p, "/")
	if idx := strings.Index(clean, "/"); idx != -1 {
		return clean[:idx], strings.Trim(clean[idx+1:], "/")
	}
	return defaultDatacenter, clean
}

func resolvePassword(ep connector.Endpoint, uriPass string) (string, error) {
	if pw := ep.Params["password"]; pw != "" {
		return pw, nil
	}
	if ep.Secret != "" {
		v, err := resolveSecretRef(ep.Secret)
		if err != nil {
			return "", fmt.Errorf("vmware: resolve secret for %s: %w", ep, err)
		}
		return v, nil
	}
	if uriPass != "" {
		return uriPass, nil
	}
	return os.Getenv(envPassword), nil
}

// resolveSecretRef resolves one Endpoint.Secret reference by delegating to
// internal/secret, the single owner of the reference grammar (env: / file: /
// vault:). A per-call Resolver rather than a package-wide singleton is
// deliberate: it caches nothing, so each Open sees the environment exactly as
// it is now, which is the behaviour the pre-delegation version had and what the
// env-var-driven tests here depend on.
func resolveSecretRef(ref connector.SecretRef) (string, error) {
	return secret.NewResolver().ResolveRef(context.Background(), ref)
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if v != "" {
			return v
		}
	}
	return ""
}

// Session is a live vmware:// session bound to one datastore folder.
type Session struct {
	client     *http.Client
	host       string
	user       string
	pass       string
	datacenter string
	datastore  string
	vmFolder   string
}

func (s *Session) Close() error { return nil }

// urlFor builds a datastore-browser URL for rel, a path relative to the
// datastore root. dsName is emitted on every request: it was documented as
// a Param but never actually read or sent before, so every request relied
// on the host guessing which datastore was meant. Path components are
// percent-escaped by net/url, which matters immediately — VM folder and
// file names routinely contain spaces.
func (s *Session) urlFor(rel string) string {
	p := "/folder"
	if rel != "" {
		p += "/" + rel
	}
	u := url.URL{
		Scheme:   "https",
		Host:     s.host,
		Path:     p,
		RawQuery: url.Values{"dcPath": {s.datacenter}, "dsName": {s.datastore}}.Encode(),
	}
	return u.String()
}

// folderPath is the unescaped URL path of this session's VM folder — the
// prefix the folder index's own hrefs are expected to sit under.
func (s *Session) folderPath() string {
	if s.vmFolder == "" {
		return "/folder"
	}
	return "/folder/" + s.vmFolder
}

// relPath maps a connector key onto a datastore-root-relative path,
// refusing anything that would climb out of this session's VM folder.
func (s *Session) relPath(key string) (string, error) {
	k := strings.Trim(key, "/")
	if k == "" {
		return "", fmt.Errorf("vmware: empty key")
	}
	cleaned := path.Clean(k)
	if cleaned == "." || cleaned == ".." || strings.HasPrefix(cleaned, "../") {
		return "", fmt.Errorf("vmware: key %q escapes the VM folder", key)
	}
	if s.vmFolder == "" {
		return cleaned, nil
	}
	return s.vmFolder + "/" + cleaned, nil
}

func (s *Session) keyURL(key string) (string, error) {
	rel, err := s.relPath(key)
	if err != nil {
		return "", err
	}
	return s.urlFor(rel), nil
}

func (s *Session) newRequest(ctx context.Context, method, rawURL string, body io.Reader) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, method, rawURL, body)
	if err != nil {
		return nil, fmt.Errorf("vmware: build %s request: %w", method, err)
	}
	if s.user != "" || s.pass != "" {
		req.SetBasicAuth(s.user, s.pass)
	}
	return req, nil
}

func (s *Session) meta() map[string]string {
	return map[string]string{
		"vm_folder":  s.vmFolder,
		"datacenter": s.datacenter,
		"datastore":  s.datastore,
	}
}

// ping confirms the host is reachable AND that the configured credentials,
// datacenter and datastore are actually accepted, by listing the datastore
// root through the same endpoint and the same auth the data plane uses. The
// previous version issued a /api/vcenter/vm request and ignored both its
// body and its status, so it only ever failed on a transport error: expired
// or wrong credentials opened a "healthy" session.
func (s *Session) ping(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, controlOpTimeout)
	defer cancel()

	req, err := s.newRequest(ctx, http.MethodGet, s.urlFor(""), nil)
	if err != nil {
		return err
	}
	resp, err := s.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return httpError("list datastore root", "", resp)
	}
	// Drain a bounded amount so the connection can be reused; the root
	// listing's contents are of no interest here.
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4<<10))
	return nil
}

// httpError converts a non-success datastore-browser response into an
// error, mapping 404 onto connector.ErrNotFound and quoting a bounded
// snippet of the response body. It must be called BEFORE resp.Body is
// closed.
func httpError(op, key string, resp *http.Response) error {
	where := op
	if key != "" {
		where = op + " " + key
	}
	snippet := bodySnippet(resp.Body)
	switch resp.StatusCode {
	case http.StatusNotFound:
		return fmt.Errorf("%w: %s (HTTP 404)", connector.ErrNotFound, where)
	case http.StatusUnauthorized, http.StatusForbidden:
		return fmt.Errorf("vmware: %s: HTTP %d %s — check the datastore credentials and permissions: %s",
			where, resp.StatusCode, http.StatusText(resp.StatusCode), snippet)
	default:
		return fmt.Errorf("vmware: %s: HTTP %d %s: %s",
			where, resp.StatusCode, http.StatusText(resp.StatusCode), snippet)
	}
}

func bodySnippet(r io.Reader) string {
	b, _ := io.ReadAll(io.LimitReader(r, maxErrBodySnippet))
	s := strings.Join(strings.Fields(string(b)), " ")
	if s == "" {
		return "(empty body)"
	}
	return s
}

// Discover lists this session's VM folder: one real GET of the folder
// index, then one real HEAD per entry for its size and mtime. That is N+1
// round trips for N files, which is the right trade here — a VM folder
// holds single-digit numbers of files, and the alternative (parsing sizes
// and timestamps out of the index's rendered HTML columns) means guessing
// at a display format instead of reading authoritative headers. See the
// package doc comment on what is and is not verified.
//
// opts.Recursive is not supported: descending needs the index to reliably
// distinguish a subdirectory from a file, which the unverified format
// cannot promise. Rather than silently skip subdirectories, a recursive
// Discover that finds any directory-looking entry fails loudly.
func (s *Session) Discover(ctx context.Context, opts connector.DiscoverOpts) iter.Seq2[connector.Object, error] {
	return func(yield func(connector.Object, error) bool) {
		files, dirs, err := s.listFolder(ctx)
		if err != nil {
			if errors.Is(err, connector.ErrNotFound) {
				// An absent folder is an EMPTY listing, not an error — same
				// new-destination convention as connectors/{s3,sftp,smb,webdav}.
				return
			}
			yield(connector.Object{}, fmt.Errorf("vmware: discover %s: %w", s.folderPath(), err))
			return
		}
		if opts.Recursive && len(dirs) > 0 {
			yield(connector.Object{}, fmt.Errorf(
				"vmware: discover %s: recursive discovery is not supported and the folder contains subdirectories %v — refusing to silently omit them (see connectors/vmware's package doc comment)",
				s.folderPath(), dirs))
			return
		}

		for _, name := range files {
			if opts.Prefix != "" && !strings.HasPrefix(name, opts.Prefix) {
				continue
			}
			obj, err := s.Stat(ctx, name)
			if err != nil {
				if errors.Is(err, connector.ErrNotFound) {
					// Listed by the index but gone by the time we asked
					// about it: a real race on a live datastore, not a
					// listing failure.
					continue
				}
				if !yield(connector.Object{}, fmt.Errorf("vmware: discover %s: %w", s.folderPath(), err)) {
					return
				}
				continue
			}
			if !yield(obj, nil) {
				return
			}
		}
	}
}

// listFolder GETs the folder index and returns its direct file children and
// its direct subdirectory children.
func (s *Session) listFolder(ctx context.Context) (files, dirs []string, err error) {
	ctx, cancel := context.WithTimeout(ctx, controlOpTimeout)
	defer cancel()

	rel := ""
	if s.vmFolder != "" {
		rel = s.vmFolder
	}
	req, err := s.newRequest(ctx, http.MethodGet, s.urlFor(rel), nil)
	if err != nil {
		return nil, nil, err
	}
	resp, err := s.client.Do(req)
	if err != nil {
		return nil, nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, nil, httpError("list folder", "", resp)
	}

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxIndexBytes))
	if err != nil {
		return nil, nil, fmt.Errorf("read folder index: %w", err)
	}
	files, dirs = parseFolderIndex(string(body), s.folderPath())
	if len(files) == 0 && len(dirs) == 0 {
		// Deliberate: from an index parser that has never been checked
		// against a real ESXi response, "the folder is empty" and "this
		// isn't the format I know how to read" look identical, and
		// reporting the former would silently migrate nothing (or, in
		// mirror mode, propose deleting the whole destination). An
		// actually-absent folder answers 404 and is handled as empty by
		// Discover.
		return nil, nil, fmt.Errorf(
			"HTTP 200 but no entries could be parsed out of the %d-byte datastore folder index — refusing to report an empty listing (see connectors/vmware's package doc comment)",
			len(body))
	}
	return files, dirs, nil
}

// parseFolderIndex pulls the direct children out of a datastore folder
// index page. It deliberately keys off the one structural property any
// directory index has — children are reachable through href attributes —
// rather than off column layout or markup specifics, since the exact page
// ESXi serves has not been observed here. Entries whose href is only a
// query or fragment (sort links), the parent link, and anything that is not
// a direct child are dropped; a trailing slash marks a subdirectory.
func parseFolderIndex(body, dirPath string) (files, dirs []string) {
	seenFile := map[string]bool{}
	seenDir := map[string]bool{}
	rest := body
	for {
		i := indexFold(rest, "href")
		if i < 0 {
			break
		}
		rest = rest[i+len("href"):]
		rest = strings.TrimLeft(rest, " \t\r\n")
		if !strings.HasPrefix(rest, "=") {
			continue
		}
		rest = strings.TrimLeft(rest[1:], " \t\r\n")
		if rest == "" {
			break
		}

		var raw string
		switch rest[0] {
		case '"', '\'':
			quote := rest[0]
			end := strings.IndexByte(rest[1:], quote)
			if end < 0 {
				return files, dirs // unterminated attribute; stop rather than guess.
			}
			raw, rest = rest[1:1+end], rest[1+end+1:]
		default:
			end := strings.IndexAny(rest, " \t\r\n>")
			if end < 0 {
				raw, rest = rest, ""
			} else {
				raw, rest = rest[:end], rest[end:]
			}
		}

		name, isDir, ok := childFromHref(raw, dirPath)
		if !ok {
			continue
		}
		if isDir {
			if !seenDir[name] {
				seenDir[name] = true
				dirs = append(dirs, name)
			}
			continue
		}
		if !seenFile[name] {
			seenFile[name] = true
			files = append(files, name)
		}
	}
	sort.Strings(files)
	sort.Strings(dirs)
	return files, dirs
}

// childFromHref decides whether one href names a direct child of dirPath,
// and whether that child is a directory. Both absolute ("/folder/vm/x.vmdk")
// and relative ("x.vmdk") hrefs are accepted, since which one a directory
// index emits is exactly the kind of detail that cannot be confirmed here.
func childFromHref(raw, dirPath string) (name string, isDir, ok bool) {
	u, err := url.Parse(unescapeHTML(raw))
	if err != nil {
		return "", false, false
	}
	p := u.Path
	if p == "" {
		return "", false, false // "?C=N;O=D"-style sort link or a bare fragment.
	}

	isDir = strings.HasSuffix(p, "/")
	p = strings.TrimSuffix(p, "/")

	var rel string
	switch {
	case strings.HasPrefix(p, "/"):
		if p == dirPath || !strings.HasPrefix(p, dirPath+"/") {
			return "", false, false // the folder itself, its parent, or an unrelated path.
		}
		rel = strings.TrimPrefix(p, dirPath+"/")
	default:
		rel = p
	}
	if rel == "" || rel == "." || rel == ".." || strings.Contains(rel, "/") {
		return "", false, false // not a direct child.
	}
	return rel, isDir, true
}

// indexFold is a case-insensitive strings.Index for ASCII needles (HTML
// attribute names are case-insensitive).
func indexFold(haystack, needle string) int {
	n := len(needle)
	for i := 0; i+n <= len(haystack); i++ {
		if strings.EqualFold(haystack[i:i+n], needle) {
			return i
		}
	}
	return -1
}

// unescapeHTML resolves the handful of entities that legitimately appear
// inside an href attribute. Only u.Path is ultimately used, so a mangled
// query is harmless; a file name containing '&' is not.
func unescapeHTML(s string) string {
	if !strings.Contains(s, "&") {
		return s
	}
	r := strings.NewReplacer(
		"&amp;", "&",
		"&#38;", "&",
		"&lt;", "<",
		"&gt;", ">",
		"&quot;", `"`,
		"&#39;", "'",
	)
	return r.Replace(s)
}

// Stat reports a key's real size and mtime from a HEAD. Only 404 used to
// mean "not found" here: every other status — including the 401 an expired
// session produces — returned a fabricated Object whose Size was the error
// page's Content-Length, which made an unauthenticated session look healthy
// to internal/engine/verify.go's Stat call and to the tail of every Commit.
func (s *Session) Stat(ctx context.Context, key string) (connector.Object, error) {
	u, err := s.keyURL(key)
	if err != nil {
		return connector.Object{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, controlOpTimeout)
	defer cancel()

	req, err := s.newRequest(ctx, http.MethodHead, u, nil)
	if err != nil {
		return connector.Object{}, err
	}
	resp, err := s.client.Do(req)
	if err != nil {
		return connector.Object{}, fmt.Errorf("vmware: stat %s: %w", key, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return connector.Object{}, httpError("stat", key, resp)
	}
	if resp.ContentLength < 0 {
		// internal/engine/plan.go copies this straight into
		// transfer_items.Size, which drives both the chunk layout and the
		// L0 size check — a made-up value here corrupts the whole plan.
		return connector.Object{}, fmt.Errorf(
			"vmware: stat %s: HTTP 200 with no usable Content-Length — refusing to report a fabricated size", key)
	}
	return connector.Object{
		Key:     key,
		Kind:    connector.KindFile,
		Size:    resp.ContentLength,
		ModTime: lastModified(resp.Header),
		UID:     -1,
		GID:     -1,
		Meta:    s.meta(),
	}, nil
}

// lastModified returns the response's Last-Modified time, or the zero time
// if the server didn't send a parseable one. The zero time is deliberate:
// internal/engine/plan.go's "mtime-newer" comparison is
// src.ModTime.After(dst.ModTime), so an unknown source mtime declines to
// claim the source is newer instead of asserting it. The previous code used
// time.Now(), which made every incremental run re-transfer every file.
func lastModified(h http.Header) time.Time {
	if v := h.Get("Last-Modified"); v != "" {
		if t, err := http.ParseTime(v); err == nil {
			return t
		}
	}
	return time.Time{}
}

// NewReader opens a ranged read. off==0 && length<=0 means "whole object,
// no Range header", the same convention connectors/s3 uses.
//
// Every status is checked here, which is the single most important fix in
// this file: this method previously returned resp.Body unconditionally, so
// an ESXi 401/404 error page became the object's content, was hashed into
// the transfer's actual_digest, written to the destination, and then
// re-read from the destination and compared against that same digest —
// verification PASSED on a migration whose every file was an error page.
func (s *Session) NewReader(ctx context.Context, key string, off, length int64) (io.ReadCloser, error) {
	u, err := s.keyURL(key)
	if err != nil {
		return nil, err
	}
	req, err := s.newRequest(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}

	ranged := off > 0 || length > 0
	if ranged {
		if length > 0 {
			req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", off, off+length-1))
		} else {
			req.Header.Set("Range", fmt.Sprintf("bytes=%d-", off))
		}
	}

	resp, err := s.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("vmware: download %s: %w", key, err)
	}

	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusPartialContent {
		rerr := httpError("download", key, resp)
		_ = resp.Body.Close()
		return nil, rerr
	}
	if ranged && resp.StatusCode != http.StatusPartialContent {
		_ = resp.Body.Close()
		return nil, fmt.Errorf(
			"vmware: download %s: requested Range %q but the server ignored it and answered HTTP %d with a whole-object body — refusing to write that into one chunk's byte range",
			key, req.Header.Get("Range"), resp.StatusCode)
	}
	if !ranged && resp.StatusCode == http.StatusPartialContent {
		_ = resp.Body.Close()
		return nil, fmt.Errorf(
			"vmware: download %s: no Range was requested but the server answered HTTP 206 (Content-Range %q) — refusing a partial body for a whole-object read",
			key, resp.Header.Get("Content-Range"))
	}
	if length > 0 && resp.ContentLength >= 0 && resp.ContentLength != length {
		_ = resp.Body.Close()
		return nil, fmt.Errorf(
			"vmware: download %s: requested Range %q (%d bytes) but the server answered with %d bytes — refusing a mismatched chunk",
			key, req.Header.Get("Range"), length, resp.ContentLength)
	}
	return resp.Body, nil
}

// NewWriter stages into a local scratch file that Commit uploads as one
// whole-object PUT. off must be 0: Caps.RandomWrite is false and the
// staging file only ever exists in this process, so there is nothing for a
// nonzero (append-resume) offset to append to — honouring it would silently
// publish a truncated object.
func (s *Session) NewWriter(_ context.Context, key string, off, total int64, _ connector.Object) (connector.Writer, error) {
	if _, err := s.relPath(key); err != nil {
		return nil, err
	}
	if off != 0 {
		return nil, fmt.Errorf("%w: vmware: NewWriter at offset %d — the datastore write verb is a whole-object PUT (Caps.RandomWrite is false)",
			connector.ErrNotSupported, off)
	}
	tmp, err := os.CreateTemp("", "movexa-vmware-*")
	if err != nil {
		return nil, fmt.Errorf("vmware: create local scratch file for %s: %w", key, err)
	}
	return &Writer{session: s, key: key, tmp: tmp, total: total}, nil
}

// Mkdir is a no-op. Creating a datastore directory is a vSphere SOAP
// FileManager.MakeDirectory call, not something the datastore-browser HTTP
// endpoint this connector speaks offers; nothing in internal/engine calls
// Mkdir today, and a PUT into a nonexistent folder now fails loudly in
// Commit rather than being reported as a success.
func (s *Session) Mkdir(_ context.Context, _ string) error { return nil }

// Writer stages bytes locally and publishes them with a single PUT.
type Writer struct {
	session *Session
	key     string
	tmp     *os.File
	total   int64
}

func (w *Writer) Write(p []byte) (int, error) {
	return w.tmp.Write(p)
}

// Commit uploads the staged bytes and confirms them. Three separate things
// were wrong here before, all of which reported success:
//
//   - the PUT's status code was never inspected, so a 401/403/411 upload
//     was "committed" — and on an overwrite the stale destination content
//     was left in place and returned as the freshly committed object;
//   - ContentLength was never set, and net/http does not infer it from an
//     *os.File body, so every upload went out with an unknown length /
//     chunked transfer-encoding (the exact thing a 411 Length Required
//     answers);
//   - the trailing Stat only treated 404 as a failure, so it could not
//     contradict any of the above.
func (w *Writer) Commit(ctx context.Context) (connector.Object, error) {
	defer w.cleanup()

	info, err := w.tmp.Stat()
	if err != nil {
		return connector.Object{}, fmt.Errorf("vmware: stat scratch file for %s: %w", w.key, err)
	}
	staged := info.Size()
	if w.total > 0 && staged != w.total {
		// Fail before publishing rather than after: NewWriter was told how
		// many bytes this object has, and it does not have them.
		return connector.Object{}, fmt.Errorf(
			"vmware: upload %s: staged %d bytes but the object was declared as %d — refusing to publish a truncated object",
			w.key, staged, w.total)
	}
	if _, err := w.tmp.Seek(0, io.SeekStart); err != nil {
		return connector.Object{}, fmt.Errorf("vmware: rewind scratch file for %s: %w", w.key, err)
	}

	u, err := w.session.keyURL(w.key)
	if err != nil {
		return connector.Object{}, err
	}
	// io.NopCloser, not the *os.File itself: net/http closes a request's
	// Body once it has been sent, which would leave the scratch file closed
	// and make the GetBody replay below fail with "file already closed".
	req, err := w.session.newRequest(ctx, http.MethodPut, u, io.NopCloser(w.tmp))
	if err != nil {
		return connector.Object{}, err
	}
	req.ContentLength = staged
	req.Header.Set("Content-Type", "application/octet-stream")
	// vCenter answers a datastore PUT with a redirect to the ESXi host that
	// actually owns the datastore; net/http can only replay a request body
	// across a redirect if GetBody is set.
	req.GetBody = func() (io.ReadCloser, error) {
		if _, err := w.tmp.Seek(0, io.SeekStart); err != nil {
			return nil, err
		}
		return io.NopCloser(w.tmp), nil
	}

	resp, err := w.session.client.Do(req)
	if err != nil {
		return connector.Object{}, fmt.Errorf("vmware: upload %s: %w", w.key, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return connector.Object{}, httpError("upload", w.key, resp)
	}

	obj, err := w.session.Stat(ctx, w.key)
	if err != nil {
		return connector.Object{}, fmt.Errorf(
			"vmware: upload %s: PUT returned HTTP %d but the committed object could not be confirmed (the PUT is idempotent, so a retry is safe): %w",
			w.key, resp.StatusCode, err)
	}
	if obj.Size != staged {
		return connector.Object{}, fmt.Errorf(
			"vmware: upload %s: PUT returned HTTP %d but the destination reports %d bytes, not the %d that were uploaded",
			w.key, resp.StatusCode, obj.Size, staged)
	}
	return obj, nil
}

func (w *Writer) Abort(context.Context) error {
	w.cleanup()
	return nil
}

func (w *Writer) cleanup() {
	_ = w.tmp.Close()
	_ = os.Remove(w.tmp.Name())
}

// No Delete, deliberately — this session does not implement
// connector.Deleter.
//
// What was here before issued a DELETE against the datastore-browser URL
// and returned nil without ever looking at the status, so 401, 403, 404 and
// 500 all reported success: in mode: mirror every dest-only file was
// journaled and reported as deleted while the datastore still held every
// byte. AGENTS.md forbids exactly that silent delete path.
//
// It is removed rather than repaired for two reasons. First, deletion is
// not part of the API surface this connector speaks: the datastore-browser
// HTTP endpoint's documented verbs are GET/HEAD/PUT, and deleting a
// datastore file in vSphere is a SOAP FileManager.DeleteDatastoreFile_Task
// — so a status-checked HTTP DELETE would still be a guess at an endpoint
// that likely does not exist, and it cannot be checked here. Second, the
// thing being guessed at destroys a live VM's disk images. Not implementing
// the optional interface is the same "under-report a capability rather than
// fake one" choice Capabilities() makes, and it is the resolution
// connectors/proxmox reached for the identical problem. (Nothing in
// internal/engine executes an OpDelete plan item yet, so no behaviour
// regresses; mirror-mode deletes are planned and journaled, never applied.)

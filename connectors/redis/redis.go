// Package redis implements the redis:// and rediss:// connectors for Redis
// key-space data migration using github.com/redis/go-redis/v9 and the native
// DUMP/RESTORE protocol primitives. See docs/CONNECTOR_GUIDE.md for the
// general connector-writing pattern.
//
// # Endpoint URI
//
// redis://host[:port]/db and rediss://host[:port]/db — Host/Port/DB from
// ParseURI. The two schemes are the same connector; rediss:// always dials
// over TLS (ServerName taken from the host, TLS 1.2 minimum, verified against
// the host's root store). There is deliberately no skip-verify or custom-CA
// parameter yet, so a self-signed server certificate has to be trusted by the
// host — adding an "insecure_skip_verify" knob is a security decision, not a
// connector detail, and no other connector here has one.
//
// # Credentials
//
// Resolved via SecretRef ("env:MOVEXA_REDIS_PASSWORD"), or an embedded URI
// secret. Only the "env:" form resolves in Phase 1 — internal/secret does not
// exist yet as a shared package (same situation as connectors/s3, see its
// package doc).
//
// # Object model
//
// One Redis key is one connector.Object. Object.Size is the byte length of
// that key's DUMP payload — the exact thing NewReader streams and Commit's
// RESTORE consumes — and Object.Meta carries:
//
//	"type"   — the Redis type: "string", "hash", "list", "set", "zset", ...
//	"ttl_ms" — remaining TTL in whole milliseconds, or "-1" for "no expiry".
//	           This is the machine-readable field Writer.Commit reads back to
//	           reproduce the source key's expiry at the destination; it is
//	           never "0", because 0 is what RESTORE reads as "no expiry".
//	"ttl"    — the same value rendered as a duration for humans, or "none".
//
// Redis has no per-key modification time, so ModTime is the Stat time.
//
// # Ranged reads and chunking
//
// The engine decides whether to chunk an item on its size alone
// (internal/engine/plan.go's itemModeFor: `size > chunkThreshold`, 8 MiB) —
// Caps.RandomRead is NOT consulted there. A connector therefore cannot opt
// out of being chunked, and since a Redis value runs to 512 MB, ranged reads
// are not optional here: NewReader honors off/length exactly. Both
// transports/stream and internal/engine/verify.go io.Copy straight off the
// reader NewReader returns with no LimitReader of their own, so a reader that
// ignored off/length would hand every chunk the whole payload — RESTORE would
// reject the N-times-concatenated result on its embedded checksum for a
// redis→redis run, and a redis→file:// or redis→s3:// run would silently
// commit N copies of the value.
//
// Caps.RandomRead stays false even so, because it is a performance hint (it
// is what lets the engine read one object's chunks concurrently) and every
// ranged read here costs a fresh whole-value DUMP on the server;
// under-reporting a capability only costs speed. One consequence worth
// knowing: because each chunk re-DUMPs, a key mutated mid-transfer yields a
// torn payload, which RESTORE rejects on its checksum rather than silently
// accepting.
package redis

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"iter"
	"net"
	"strconv"
	"strings"
	"time"

	redisclient "github.com/redis/go-redis/v9"

	"github.com/deziss/movexa/internal/secret"
	"github.com/deziss/movexa/pkg/connector"
)

// Meta keys Stat populates; metaTTLMs is the one Writer.Commit reads back.
const (
	metaType  = "type"
	metaTTL   = "ttl"
	metaTTLMs = "ttl_ms"
)

// noTTLMillis is what metaTTLMs holds for a key with no expiry — the same -1
// Redis's own PTTL reports. It is deliberately not 0: RESTORE reads a ttl
// argument of 0 as "no expiry", so 0 can never be used to encode a real
// remaining TTL (see ttlMillis and ttlForRestore).
const noTTLMillis = -1

// ttlNoKey is how go-redis surfaces PTTL's "key does not exist" reply: PTTL's
// two sentinel replies (-1 "exists but has no expiry", -2 "does not exist")
// come back as raw nanosecond Durations rather than real remaining times — see
// DurationCmd.readReply in go-redis — so any negative Duration means "no
// expiry to carry", and -2 specifically means the key is gone.
const ttlNoKey = time.Duration(-2)

// secretRefEnvPrefix names the historically supported SecretRef form. The
// grammar itself now lives in internal/secret (env: / file: / vault:); this is
// retained only for the error messages that name the scheme.
const secretRefEnvPrefix = secret.SchemeEnv

// Connector is the redis:// / rediss:// connector. Both schemes share this
// implementation; useTLS is what distinguishes them at dial time.
type Connector struct {
	scheme connector.Scheme
	useTLS bool
}

// New returns the plaintext redis:// connector.
func New() *Connector { return &Connector{scheme: "redis"} }

// NewTLS returns the rediss:// connector: identical to New's except that it
// always dials over TLS.
func NewTLS() *Connector { return &Connector{scheme: "rediss", useTLS: true} }

func (c *Connector) Scheme() connector.Scheme { return c.scheme }

func (c *Connector) Capabilities() connector.Caps {
	return connector.Caps{
		// RandomRead=false is a performance hint — "don't fan one key's
		// chunks out in parallel, each ranged read costs a whole DUMP" — and
		// NOT a claim that ranged reads are unsupported. NewReader honors
		// off/length regardless, because plan.go's itemModeFor chunks on size
		// alone and never consults this field. See the package doc.
		RandomRead:  false,
		RandomWrite: false,
		ServerCopy:  false,
		Multipart:   false,
		NativeHash:  connector.HashNone,
		Location:    connector.LocalityLAN,
	}
}

func init() {
	connector.Register(New())
	connector.Register(NewTLS())
}

func (c *Connector) Open(ctx context.Context, ep connector.Endpoint) (connector.Session, error) {
	opt := c.dialOptions(ep)
	rdb := redisclient.NewClient(opt)
	if err := rdb.Ping(ctx).Err(); err != nil {
		rdb.Close()
		return nil, fmt.Errorf("redis: ping %s: %w", opt.Addr, err)
	}
	return &Session{rdb: rdb}, nil
}

// dialOptions turns an Endpoint into go-redis Options: address/DB from the
// URI, TLS from this connector's own scheme, password from the SecretRef. Kept
// separate from Open so the TLS decision is assertable without needing a
// TLS-terminating server to dial.
func (c *Connector) dialOptions(ep connector.Endpoint) *redisclient.Options {
	connStr := ep.String()
	opt, err := redisclient.ParseURL(connStr)
	if err != nil {
		// Fallback to default Options
		addr := ep.Host
		if addr == "" {
			addr = "localhost:6379"
		}
		db := 0
		if ep.Path != "" {
			db, _ = strconv.Atoi(strings.TrimPrefix(ep.Path, "/"))
		}
		opt = &redisclient.Options{
			Addr: addr,
			DB:   db,
		}
	}

	// ParseURL only derives a TLS config from a literal "rediss://" URL. Key
	// off this connector's own scheme instead, so Scheme() and actual dial
	// behavior cannot diverge — the fallback above builds Options by hand, and
	// an Endpoint's Scheme field may have been filled in programmatically.
	if c.useTLS && opt.TLSConfig == nil {
		opt.TLSConfig = &tls.Config{
			ServerName: hostOnly(opt.Addr),
			MinVersion: tls.VersionTLS12,
		}
	}

	// Best-effort by existing contract: an unresolvable reference leaves the
	// password already parsed out of the URI in place rather than failing the
	// dial. Delegating to internal/secret is what adds file: and vault: here.
	if ep.Secret != "" {
		if resolved, rerr := secret.NewResolver().ResolveRef(context.Background(), ep.Secret); rerr == nil && resolved != "" {
			opt.Password = resolved
		}
	}

	return opt
}

// hostOnly strips a ":port" suffix from a dial address for use as a TLS
// ServerName, leaving a bare host (or an address it can't split) untouched.
func hostOnly(addr string) string {
	if h, _, err := net.SplitHostPort(addr); err == nil {
		return h
	}
	return addr
}

// Session represents an active redis:// session. The embedded client is
// goroutine-safe, which is what satisfies pkg/connector's requirement that a
// Session tolerate concurrent NewReader/NewWriter calls.
type Session struct {
	rdb *redisclient.Client
}

func (s *Session) Close() error {
	return s.rdb.Close()
}

func (s *Session) Discover(ctx context.Context, opts connector.DiscoverOpts) iter.Seq2[connector.Object, error] {
	return func(yield func(connector.Object, error) bool) {
		matchPattern := "*"
		if opts.Prefix != "" {
			matchPattern = opts.Prefix + "*"
		}

		var cursor uint64
		for {
			keys, nextCursor, err := s.rdb.Scan(ctx, cursor, matchPattern, 250).Result()
			if err != nil {
				yield(connector.Object{}, fmt.Errorf("redis: scan keys: %w", err))
				return
			}

			for _, key := range keys {
				obj, statErr := s.Stat(ctx, key)
				if statErr != nil {
					// There is exactly one benign reason Stat can fail here:
					// the key expired (or was deleted) in the window between
					// SCAN reporting it and Stat looking at it. Stat maps
					// precisely that race — and nothing else — to
					// ErrNotFound. Any other failure is a real TYPE / DUMP /
					// PTTL error (a timeout, a dropped connection), and
					// skipping it would drop the key from the plan entirely
					// and let the run report success having never transferred
					// it. Propagate it and stop; internal/engine's
					// discoverAll turns the first error into a failed run.
					if errors.Is(statErr, connector.ErrNotFound) {
						continue
					}
					yield(connector.Object{}, fmt.Errorf("redis: stat %s during discover: %w", key, statErr))
					return
				}
				if !yield(obj, nil) {
					return
				}
			}

			cursor = nextCursor
			if cursor == 0 {
				break
			}
		}
	}
}

func (s *Session) Stat(ctx context.Context, key string) (connector.Object, error) {
	keyType, err := s.rdb.Type(ctx, key).Result()
	if err != nil {
		return connector.Object{}, fmt.Errorf("redis: type %s: %w", key, err)
	}
	if keyType == "none" {
		return connector.Object{}, fmt.Errorf("%w: %s", connector.ErrNotFound, key)
	}

	dumpData, err := s.rdb.Dump(ctx, key).Result()
	if err != nil {
		// Nil here means the key vanished between TYPE and DUMP: the same
		// benign expiry race Discover tolerates, so report it as such.
		// Anything else is a real failure and has to surface — reporting
		// Size 0 for it would make the engine plan and "verify" a transfer
		// against a size the key does not have.
		if errors.Is(err, redisclient.Nil) {
			return connector.Object{}, fmt.Errorf("%w: %s", connector.ErrNotFound, key)
		}
		return connector.Object{}, fmt.Errorf("redis: dump %s: %w", key, err)
	}

	ttl, err := s.rdb.PTTL(ctx, key).Result()
	if err != nil {
		return connector.Object{}, fmt.Errorf("redis: pttl %s: %w", key, err)
	}
	if ttl == ttlNoKey {
		// Same benign race one command later.
		return connector.Object{}, fmt.Errorf("%w: %s", connector.ErrNotFound, key)
	}

	return connector.Object{
		Key:     key,
		Kind:    connector.KindFile,
		Size:    int64(len(dumpData)),
		ModTime: time.Now(),
		Meta: map[string]string{
			metaType:  keyType,
			metaTTLMs: strconv.FormatInt(ttlMillis(ttl), 10),
			metaTTL:   ttlDisplay(ttl),
		},
	}, nil
}

// ttlMillis converts a PTTL reply into the whole-millisecond form stored in
// Meta["ttl_ms"]: noTTLMillis when the key has no expiry, otherwise the
// remaining milliseconds floored at 1 — a key with under a millisecond left
// still has an expiry, and 0 would be indistinguishable from "no expiry" to
// RESTORE.
func ttlMillis(ttl time.Duration) int64 {
	if ttl < 0 {
		// PTTL -1 ("no expiry"), or defensively -2 (ttlNoKey), which Stat
		// already rejects before getting here.
		return noTTLMillis
	}
	if ms := ttl.Milliseconds(); ms > 0 {
		return ms
	}
	return 1
}

// ttlDisplay renders a PTTL reply for humans (Meta["ttl"]).
func ttlDisplay(ttl time.Duration) string {
	if ttl < 0 {
		return "none"
	}
	return ttl.String()
}

// ttlForRestore reads the source Object's remaining TTL back out of the meta
// Stat wrote and converts it to what RESTORE wants: a RELATIVE expiry that
// go-redis formats into milliseconds, where 0 means "no expiry". A source
// object carrying no ttl_ms at all (a non-Redis source, or a hand-built
// Object) yields 0 — no expiry, the old behavior, but now only for keys that
// genuinely have none.
func ttlForRestore(o connector.Object) time.Duration {
	raw, ok := o.Meta[metaTTLMs]
	if !ok {
		return 0
	}
	ms, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || ms < 0 {
		// Unparseable, or the -1 that means the source key has no expiry.
		return 0
	}
	if ms == 0 {
		// Under a millisecond left: keep the key mortal rather than promoting
		// it to a permanent one.
		return time.Millisecond
	}
	return time.Duration(ms) * time.Millisecond
}

// NewReader streams key's DUMP payload, honoring off/length with the same
// convention as connectors/local and connectors/s3: off==0 && length<=0 is a
// whole-object read, length<=0 with off>0 reads from off to the end, and
// otherwise exactly [off, off+length) is returned. Honoring the range is
// mandatory, not an optimization — see the package doc's "Ranged reads and
// chunking".
func (s *Session) NewReader(ctx context.Context, key string, off, length int64) (io.ReadCloser, error) {
	if off < 0 {
		return nil, fmt.Errorf("redis: negative read offset %d for %s", off, key)
	}

	dumpData, err := s.rdb.Dump(ctx, key).Result()
	if err != nil {
		if errors.Is(err, redisclient.Nil) {
			return nil, fmt.Errorf("%w: %s", connector.ErrNotFound, key)
		}
		return nil, fmt.Errorf("redis: dump %s: %w", key, err)
	}

	size := int64(len(dumpData))
	if off > size {
		return nil, fmt.Errorf("redis: read offset %d is past the end of %s (%d bytes)", off, key, size)
	}
	payload := dumpData[off:]
	if length > 0 && length < int64(len(payload)) {
		payload = payload[:length]
	}

	return io.NopCloser(strings.NewReader(payload)), nil
}

// NewWriter stages the incoming DUMP payload in memory; Commit is the only
// place it becomes visible, via a single RESTORE. o is the SOURCE object the
// engine is copying (transports/stream passes it straight through from Plan's
// Discover/Stat), and it is how the key's expiry rides across: discarding it
// would silently make every TTL'd key permanent at the destination while the
// run still reported success.
func (s *Session) NewWriter(ctx context.Context, key string, _, _ int64, o connector.Object) (connector.Writer, error) {
	return &Writer{session: s, key: key, ttl: ttlForRestore(o)}, nil
}

func (s *Session) Mkdir(ctx context.Context, key string) error { return nil }

type Writer struct {
	session *Session
	key     string
	// ttl is the source key's remaining expiry as RESTORE wants it: a
	// relative duration, with 0 meaning "no expiry".
	ttl time.Duration
	buf bytes.Buffer
}

func (w *Writer) Write(p []byte) (int, error) {
	return w.buf.Write(p)
}

func (w *Writer) Commit(ctx context.Context) (connector.Object, error) {
	payload := w.buf.String()
	// RESTORE key <ttl-in-ms> <payload>. go-redis formats w.ttl into
	// RESTORE's millisecond argument; 0 means "no expiry".
	err := w.session.rdb.Restore(ctx, w.key, w.ttl, payload).Err()
	if err != nil {
		// Plain RESTORE refuses an existing key with BUSYKEY; retry with
		// REPLACE, which is the overwrite the engine planned.
		if errReplace := w.session.rdb.RestoreReplace(ctx, w.key, w.ttl, payload).Err(); errReplace != nil {
			return connector.Object{}, fmt.Errorf("redis: restore %s: %w (first attempt, without REPLACE: %v)", w.key, errReplace, err)
		}
	}

	obj, statErr := w.session.Stat(ctx, w.key)
	if errors.Is(statErr, connector.ErrNotFound) {
		// The RESTORE succeeded but the expiry we faithfully carried over
		// from the source was short enough that the key was already gone
		// again by the time we read it back. That is the source's own intent
		// reproduced, not a write failure, so report what was written rather
		// than an error.
		return connector.Object{
			Key:     w.key,
			Kind:    connector.KindFile,
			Size:    int64(len(payload)),
			ModTime: time.Now(),
			Meta: map[string]string{
				metaTTLMs: strconv.FormatInt(w.ttl.Milliseconds(), 10),
				metaTTL:   w.ttl.String(),
			},
		}, nil
	}
	return obj, statErr
}

func (w *Writer) Abort(context.Context) error {
	// Nothing is visible before Commit's RESTORE, so discarding the staged
	// buffer is the whole of the cleanup Commit would have needed undone.
	w.buf.Reset()
	return nil
}

func (s *Session) Delete(ctx context.Context, key string) error {
	return s.rdb.Del(ctx, key).Err()
}

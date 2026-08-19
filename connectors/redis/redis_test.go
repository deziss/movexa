package redis

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	mrand "math/rand/v2"
	"os"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	redisclient "github.com/redis/go-redis/v9"

	"github.com/deziss/movexa/pkg/connector"
	"github.com/deziss/movexa/pkg/transport"
)

// engineChunkThreshold / engineChunkSize mirror internal/engine/plan.go's
// chunkThreshold (8 MiB) and chunkSizeFor. They are duplicated here rather
// than imported because connectors must not import internal/* (AGENTS.md), and
// the point of the chunked test below is to exercise the same byte ranges the
// engine would actually ask for.
const (
	engineChunkThreshold = 8 << 20
	engineTargetChunks   = 16
)

func engineChunkSize(size int64) int64 {
	cs := size / engineTargetChunks
	if cs < engineChunkThreshold {
		cs = engineChunkThreshold
	}
	return cs
}

// testSession dials the real dev Redis (docker-compose.yml's `redis` service on
// 63790, or MOVEXA_TEST_REDIS_HOST), skipping entirely if unreachable — the
// same convention every other connector's tests use. It returns the concrete
// *Session so tests can read values back with real Redis commands instead of
// trusting the connector to describe its own work.
func testSession(t *testing.T) *Session {
	t.Helper()
	host := envOr("MOVEXA_TEST_REDIS_HOST", "127.0.0.1:63790")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	sess, err := New().Open(ctx, connector.Endpoint{Scheme: "redis", Host: host, Path: "0"})
	if err != nil {
		t.Skipf("no reachable test Redis at %s: %v", host, err)
	}
	t.Cleanup(func() { sess.Close() })
	return sess.(*Session)
}

func envOr(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}

// testPrefix returns a key prefix unique to this test run and registers a
// cleanup that deletes everything under it, so tests never collide with each
// other or with leftovers from an earlier run.
func testPrefix(t *testing.T, s *Session) string {
	t.Helper()
	prefix := fmt.Sprintf("movexa-test:%s:%d:", strings.NewReplacer("/", "-", " ", "-").Replace(t.Name()), time.Now().UnixNano())
	t.Cleanup(func() {
		ctx := context.Background()
		var cursor uint64
		for {
			keys, next, err := s.rdb.Scan(ctx, cursor, prefix+"*", 500).Result()
			if err != nil {
				return
			}
			if len(keys) > 0 {
				_ = s.rdb.Del(ctx, keys...).Err()
			}
			cursor = next
			if cursor == 0 {
				return
			}
		}
	})
	return prefix
}

// roundTrip moves srcKey to dstKey the way transports/stream does for a whole
// (unchunked) item: Stat the source, one NewReader, one NewWriter fed the
// SOURCE object, one Commit.
func roundTrip(t *testing.T, s *Session, srcKey, dstKey string) connector.Object {
	t.Helper()
	ctx := context.Background()

	srcObj, err := s.Stat(ctx, srcKey)
	if err != nil {
		t.Fatalf("Stat(%s): %v", srcKey, err)
	}
	if srcObj.Size <= 0 {
		t.Fatalf("Stat(%s) reported Size %d, want a real DUMP payload length", srcKey, srcObj.Size)
	}

	r, err := s.NewReader(ctx, srcKey, 0, 0)
	if err != nil {
		t.Fatalf("NewReader(%s): %v", srcKey, err)
	}
	payload, err := io.ReadAll(r)
	r.Close()
	if err != nil {
		t.Fatalf("read %s: %v", srcKey, err)
	}
	if int64(len(payload)) != srcObj.Size {
		t.Fatalf("whole read of %s returned %d bytes, but Stat said %d", srcKey, len(payload), srcObj.Size)
	}

	w, err := s.NewWriter(ctx, dstKey, 0, int64(len(payload)), srcObj)
	if err != nil {
		t.Fatalf("NewWriter(%s): %v", dstKey, err)
	}
	if _, err := w.Write(payload); err != nil {
		t.Fatalf("Write(%s): %v", dstKey, err)
	}
	dstObj, err := w.Commit(ctx)
	if err != nil {
		t.Fatalf("Commit(%s): %v", dstKey, err)
	}
	return dstObj
}

// fingerprint reads key back with the command appropriate to its Redis type
// and renders it canonically, so round-trip assertions compare real Redis
// content rather than DUMP payload lengths.
func fingerprint(ctx context.Context, s *Session, key string) (string, error) {
	typ, err := s.rdb.Type(ctx, key).Result()
	if err != nil {
		return "", fmt.Errorf("type %s: %w", key, err)
	}
	switch typ {
	case "string":
		v, err := s.rdb.Get(ctx, key).Result()
		if err != nil {
			return "", err
		}
		return "string:" + v, nil
	case "hash":
		m, err := s.rdb.HGetAll(ctx, key).Result()
		if err != nil {
			return "", err
		}
		fields := make([]string, 0, len(m))
		for k, v := range m {
			fields = append(fields, k+"="+v)
		}
		sort.Strings(fields)
		return "hash:" + strings.Join(fields, ","), nil
	case "list":
		// Order-sensitive on purpose: a list's element order is part of its value.
		v, err := s.rdb.LRange(ctx, key, 0, -1).Result()
		if err != nil {
			return "", err
		}
		return "list:" + strings.Join(v, ","), nil
	case "set":
		v, err := s.rdb.SMembers(ctx, key).Result()
		if err != nil {
			return "", err
		}
		sort.Strings(v)
		return "set:" + strings.Join(v, ","), nil
	case "zset":
		zs, err := s.rdb.ZRangeWithScores(ctx, key, 0, -1).Result()
		if err != nil {
			return "", err
		}
		parts := make([]string, 0, len(zs))
		for _, z := range zs {
			parts = append(parts, fmt.Sprintf("%v@%g", z.Member, z.Score))
		}
		return "zset:" + strings.Join(parts, ","), nil
	default:
		return "", fmt.Errorf("fingerprint: unhandled Redis type %q for %s", typ, key)
	}
}

// TestRoundTripAcrossTypes moves one key of every common Redis type through
// NewReader -> NewWriter -> Commit into a differently-named key and compares
// the destination's real Redis value against the source's. DUMP/RESTORE is
// type-agnostic and this is what proves it: before this file existed no byte
// had ever moved through this connector in a test.
func TestRoundTripAcrossTypes(t *testing.T) {
	s := testSession(t)
	ctx := context.Background()
	prefix := testPrefix(t, s)

	cases := []struct {
		name     string
		wantType string
		seed     func(key string) error
		want     string
	}{
		{
			name:     "string",
			wantType: "string",
			seed:     func(key string) error { return s.rdb.Set(ctx, key, `hello, "world"`, 0).Err() },
			want:     `string:hello, "world"`,
		},
		{
			name:     "hash",
			wantType: "hash",
			seed:     func(key string) error { return s.rdb.HSet(ctx, key, "a", "1", "b", "2").Err() },
			want:     "hash:a=1,b=2",
		},
		{
			name:     "list",
			wantType: "list",
			seed:     func(key string) error { return s.rdb.RPush(ctx, key, "x", "y", "z").Err() },
			want:     "list:x,y,z",
		},
		{
			name:     "set",
			wantType: "set",
			seed:     func(key string) error { return s.rdb.SAdd(ctx, key, "p", "q").Err() },
			want:     "set:p,q",
		},
		{
			name:     "zset",
			wantType: "zset",
			seed: func(key string) error {
				return s.rdb.ZAdd(ctx, key,
					redisclient.Z{Score: 9, Member: "hi"},
					redisclient.Z{Score: 1.5, Member: "lo"},
				).Err()
			},
			want: "zset:lo@1.5,hi@9",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srcKey := prefix + tc.name + ":src"
			dstKey := prefix + tc.name + ":dst"
			if err := tc.seed(srcKey); err != nil {
				t.Fatalf("seed %s: %v", srcKey, err)
			}

			srcObj, err := s.Stat(ctx, srcKey)
			if err != nil {
				t.Fatalf("Stat(%s): %v", srcKey, err)
			}
			if got := srcObj.Meta[metaType]; got != tc.wantType {
				t.Fatalf("Stat(%s) Meta[type] = %q, want %q", srcKey, got, tc.wantType)
			}

			dstObj := roundTrip(t, s, srcKey, dstKey)
			if dstObj.Key != dstKey {
				t.Fatalf("Commit returned Object.Key %q, want %q", dstObj.Key, dstKey)
			}

			srcPrint, err := fingerprint(ctx, s, srcKey)
			if err != nil {
				t.Fatalf("fingerprint source: %v", err)
			}
			dstPrint, err := fingerprint(ctx, s, dstKey)
			if err != nil {
				t.Fatalf("fingerprint destination: %v", err)
			}
			if srcPrint != tc.want {
				t.Fatalf("source value = %q, want %q (test seed is wrong)", srcPrint, tc.want)
			}
			if dstPrint != srcPrint {
				t.Fatalf("destination value = %q, want %q", dstPrint, srcPrint)
			}
		})
	}
}

// TestRoundTripPreservesTTL pins R2: Stat collected each key's TTL into
// Meta but NewWriter threw the whole source Object away (`_ connector.Object`)
// and Commit hardcoded RESTORE's ttl argument to 0, so migrating a session
// store with 3600s expiries made every destination key permanent and the run
// still reported success.
func TestRoundTripPreservesTTL(t *testing.T) {
	s := testSession(t)
	ctx := context.Background()
	prefix := testPrefix(t, s)

	t.Run("expiry survives the round trip", func(t *testing.T) {
		srcKey := prefix + "session:src"
		dstKey := prefix + "session:dst"
		const wantTTL = time.Hour // a typical 3600s session expiry
		if err := s.rdb.Set(ctx, srcKey, "session-payload", wantTTL).Err(); err != nil {
			t.Fatalf("seed %s: %v", srcKey, err)
		}

		srcObj, err := s.Stat(ctx, srcKey)
		if err != nil {
			t.Fatalf("Stat(%s): %v", srcKey, err)
		}
		srcMs, err := strconv.ParseInt(srcObj.Meta[metaTTLMs], 10, 64)
		if err != nil {
			t.Fatalf("Stat(%s) Meta[ttl_ms] = %q, not parseable: %v", srcKey, srcObj.Meta[metaTTLMs], err)
		}
		if srcMs <= 0 || srcMs > wantTTL.Milliseconds() {
			t.Fatalf("Stat(%s) Meta[ttl_ms] = %d, want 0 < ttl <= %d", srcKey, srcMs, wantTTL.Milliseconds())
		}

		roundTrip(t, s, srcKey, dstKey)

		dstTTL, err := s.rdb.PTTL(ctx, dstKey).Result()
		if err != nil {
			t.Fatalf("PTTL(%s): %v", dstKey, err)
		}
		if dstTTL <= 0 {
			t.Fatalf("PTTL(%s) = %v: the destination key is permanent, the source's %v expiry was dropped", dstKey, dstTTL, wantTTL)
		}
		// Ballpark: the same hour, minus however long the round trip took.
		if dstTTL > wantTTL || dstTTL < wantTTL-time.Minute {
			t.Fatalf("PTTL(%s) = %v, want within a minute of %v", dstKey, dstTTL, wantTTL)
		}
	})

	t.Run("a key with no expiry stays permanent", func(t *testing.T) {
		// The other half of the R2 contract: RESTORE reads ttl 0 as "no
		// expiry", so wiring the TTL through must not invent one for keys
		// that never had one.
		srcKey := prefix + "permanent:src"
		dstKey := prefix + "permanent:dst"
		if err := s.rdb.Set(ctx, srcKey, "forever", 0).Err(); err != nil {
			t.Fatalf("seed %s: %v", srcKey, err)
		}

		srcObj, err := s.Stat(ctx, srcKey)
		if err != nil {
			t.Fatalf("Stat(%s): %v", srcKey, err)
		}
		if got := srcObj.Meta[metaTTLMs]; got != strconv.Itoa(noTTLMillis) {
			t.Fatalf("Stat(%s) Meta[ttl_ms] = %q, want %q for a key with no expiry", srcKey, got, strconv.Itoa(noTTLMillis))
		}

		roundTrip(t, s, srcKey, dstKey)

		dstTTL, err := s.rdb.PTTL(ctx, dstKey).Result()
		if err != nil {
			t.Fatalf("PTTL(%s): %v", dstKey, err)
		}
		if dstTTL != -1*time.Nanosecond {
			t.Fatalf("PTTL(%s) = %v, want -1 (no expiry) for a source key that had none", dstKey, dstTTL)
		}
	})

	t.Run("Discover carries the TTL the writer needs", func(t *testing.T) {
		// The engine's real path is Discover -> plan -> stream ->
		// NewWriter(o), so the TTL has to be present on the object Discover
		// yields, not just on a direct Stat.
		key := prefix + "discovered"
		if err := s.rdb.Set(ctx, key, "v", 30*time.Minute).Err(); err != nil {
			t.Fatalf("seed %s: %v", key, err)
		}
		var found bool
		for obj, err := range s.Discover(ctx, connector.DiscoverOpts{Prefix: prefix + "discovered"}) {
			if err != nil {
				t.Fatalf("Discover: %v", err)
			}
			if obj.Key != key {
				continue
			}
			found = true
			if got := ttlForRestore(obj); got <= 0 {
				t.Fatalf("Discover yielded %s with ttlForRestore %v, want a positive expiry", key, got)
			}
		}
		if !found {
			t.Fatalf("Discover never yielded %s", key)
		}
	})
}

// TestRangedReadsReassembleExactlyOnce pins R1, the silent-corruption bug:
// NewReader's signature was `(ctx, key, _, _ int64)` — it discarded off and
// length and returned the WHOLE DUMP payload for every call. Any Redis value
// whose payload exceeds internal/engine/plan.go's 8 MiB chunkThreshold gets
// planned ItemChunked (itemModeFor keys off `size > chunkThreshold` alone and
// never looks at Caps.RandomRead, so declaring RandomRead:false does not
// prevent it), and transports/stream then io.Copies each chunk straight off
// this reader with no LimitReader — so every chunk contributed a full copy of
// the value and the destination got N concatenated copies.
func TestRangedReadsReassembleExactlyOnce(t *testing.T) {
	s := testSession(t)
	ctx := context.Background()
	prefix := testPrefix(t, s)

	srcKey := prefix + "big:src"
	dstKey := prefix + "big:dst"
	// Incompressible bytes: Redis LZF-compresses string values inside DUMP, so
	// a repetitive 9 MiB value would produce a payload well under the 8 MiB
	// chunk threshold and quietly defeat the whole point of this test.
	value := incompressibleBytes(9 << 20)
	if err := s.rdb.Set(ctx, srcKey, value, 0).Err(); err != nil {
		t.Fatalf("seed %s: %v", srcKey, err)
	}

	srcObj, err := s.Stat(ctx, srcKey)
	if err != nil {
		t.Fatalf("Stat(%s): %v", srcKey, err)
	}
	if srcObj.Size <= engineChunkThreshold {
		t.Fatalf("DUMP payload is %d bytes, not above the %d-byte chunk threshold — this test would not exercise chunking",
			srcObj.Size, engineChunkThreshold)
	}

	whole := readRange(t, s, srcKey, 0, 0)
	if int64(len(whole)) != srcObj.Size {
		t.Fatalf("whole read returned %d bytes, Stat said %d", len(whole), srcObj.Size)
	}

	// Exactly the ranges the engine/stream would request, both at the real
	// engine chunk size and at a finer one that yields many chunks.
	for _, chunkSize := range []int64{engineChunkSize(srcObj.Size), 1 << 20, 700 << 10} {
		plans := transport.PlanChunks(srcObj.Size, chunkSize)
		if len(plans) < 2 {
			t.Fatalf("chunk size %d produced %d chunks, expected several", chunkSize, len(plans))
		}
		var got bytes.Buffer
		for _, p := range plans {
			r, err := s.NewReader(ctx, srcKey, p.Offset, p.Length)
			if err != nil {
				t.Fatalf("NewReader(%s, off=%d, len=%d): %v", srcKey, p.Offset, p.Length, err)
			}
			// Bare io.Copy with no LimitReader, exactly like
			// transports/stream.copyOneChunk and engine/verify.hashRange.
			n, err := io.Copy(&got, r)
			r.Close()
			if err != nil {
				t.Fatalf("copy chunk %d: %v", p.PartNum, err)
			}
			if n != p.Length {
				t.Fatalf("chunk %d (off=%d len=%d) yielded %d bytes: the reader is ignoring off/length",
					p.PartNum, p.Offset, p.Length, n)
			}
		}
		if got.Len() != len(whole) {
			t.Fatalf("chunk size %d: reassembled %d bytes from %d chunks, want %d (%.1f copies of the payload)",
				chunkSize, got.Len(), len(plans), len(whole), float64(got.Len())/float64(len(whole)))
		}
		if !bytes.Equal(got.Bytes(), whole) {
			t.Fatalf("chunk size %d: reassembled payload differs from the whole-object read", chunkSize)
		}
	}

	// And the full chunked redis->redis transfer: one Writer, the chunks
	// written in order, one Commit — the shape transferChunkedSequential uses
	// for a destination without RandomWrite. Before the fix this failed at
	// RESTORE with a checksum error (and against file://, silently wrote N
	// copies).
	w, err := s.NewWriter(ctx, dstKey, 0, srcObj.Size, srcObj)
	if err != nil {
		t.Fatalf("NewWriter(%s): %v", dstKey, err)
	}
	for _, p := range transport.PlanChunks(srcObj.Size, 1<<20) {
		r, err := s.NewReader(ctx, srcKey, p.Offset, p.Length)
		if err != nil {
			t.Fatalf("NewReader chunk %d: %v", p.PartNum, err)
		}
		if _, err := io.Copy(w, r); err != nil {
			r.Close()
			t.Fatalf("copy chunk %d into writer: %v", p.PartNum, err)
		}
		r.Close()
	}
	if _, err := w.Commit(ctx); err != nil {
		t.Fatalf("Commit(%s) after chunked write: %v", dstKey, err)
	}

	restored, err := s.rdb.Get(ctx, dstKey).Bytes()
	if err != nil {
		t.Fatalf("GET(%s): %v", dstKey, err)
	}
	if !bytes.Equal(restored, value) {
		t.Fatalf("destination value is %d bytes, want %d identical bytes", len(restored), len(value))
	}
}

// TestNewReaderRangeSemantics table-tests the off/length convention against
// connectors/local's and connectors/s3's: off==0 && length<=0 is the whole
// object, length<=0 with off>0 reads to the end, otherwise exactly
// [off, off+length).
func TestNewReaderRangeSemantics(t *testing.T) {
	s := testSession(t)
	ctx := context.Background()
	prefix := testPrefix(t, s)

	key := prefix + "ranges"
	if err := s.rdb.Set(ctx, key, "0123456789", 0).Err(); err != nil {
		t.Fatalf("seed %s: %v", key, err)
	}
	whole := readRange(t, s, key, 0, 0)
	size := int64(len(whole))

	cases := []struct {
		name        string
		off, length int64
		want        []byte
	}{
		{"whole object", 0, 0, whole},
		{"whole object, negative length", 0, -1, whole},
		{"prefix", 0, 4, whole[:4]},
		{"interior", 3, 5, whole[3:8]},
		{"offset to end via zero length", 4, 0, whole[4:]},
		{"length past the end is clamped", size - 2, 100, whole[size-2:]},
		{"single byte", size - 1, 1, whole[size-1:]},
		{"empty range at the end", size, 0, []byte{}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := readRange(t, s, key, tc.off, tc.length)
			if !bytes.Equal(got, tc.want) {
				t.Fatalf("NewReader(off=%d, len=%d) returned %d bytes (%x), want %d (%x)",
					tc.off, tc.length, len(got), got, len(tc.want), tc.want)
			}
		})
	}

	if _, err := s.NewReader(ctx, key, size+1, 1); err == nil {
		t.Fatalf("NewReader with off past the end should fail, got nil error")
	}
	if _, err := s.NewReader(ctx, key, -1, 1); err == nil {
		t.Fatalf("NewReader with a negative offset should fail, got nil error")
	}
}

// TestDiscoverPropagatesRealStatErrors pins R3: Discover used to `continue` on
// ANY Stat error, so a TYPE/DUMP/PTTL timeout or a dropped connection on one
// key dropped that key from the plan and the run completed "successfully"
// having never transferred it.
func TestDiscoverPropagatesRealStatErrors(t *testing.T) {
	seedSess := testSession(t)
	ctx := context.Background()
	prefix := testPrefix(t, seedSess)

	// Enough keys that iteration keeps calling Stat after the connection dies.
	for i := range 40 {
		if err := seedSess.rdb.Set(ctx, fmt.Sprintf("%sk%02d", prefix, i), "v", 0).Err(); err != nil {
			t.Fatalf("seed: %v", err)
		}
	}

	// A dedicated session, because this test destroys its connection.
	host := envOr("MOVEXA_TEST_REDIS_HOST", "127.0.0.1:63790")
	raw, err := New().Open(ctx, connector.Endpoint{Scheme: "redis", Host: host, Path: "0"})
	if err != nil {
		t.Skipf("no reachable test Redis at %s: %v", host, err)
	}
	doomed := raw.(*Session)

	var yielded int
	var gotErr error
	for obj, err := range doomed.Discover(ctx, connector.DiscoverOpts{Prefix: prefix}) {
		if err != nil {
			gotErr = err
			break
		}
		yielded++
		if yielded == 1 {
			// Simulate the transient connection failure mid-listing. SCAN has
			// already returned this batch, so the next key's Stat is what
			// fails.
			if err := doomed.Close(); err != nil {
				t.Fatalf("close session: %v", err)
			}
		}
		_ = obj
	}

	if gotErr == nil {
		t.Fatalf("Discover swallowed a real Stat failure: it yielded %d of 40 keys and reported no error", yielded)
	}
	if errors.Is(gotErr, connector.ErrNotFound) {
		t.Fatalf("Discover reported %v as ErrNotFound; a connection failure is not the benign expired-key race", gotErr)
	}
	if !strings.Contains(gotErr.Error(), "during discover") {
		t.Fatalf("Discover error %v does not identify the failing key", gotErr)
	}
}

// TestDiscoverSkipsKeysThatExpireMidListing is the other half of R3: a key
// that really is gone between SCAN and Stat must stay benign — Discover skips
// it and finishes cleanly rather than failing the run. DEL reproduces that
// race deterministically.
func TestDiscoverSkipsKeysThatExpireMidListing(t *testing.T) {
	s := testSession(t)
	ctx := context.Background()
	prefix := testPrefix(t, s)

	a, b := prefix+"a", prefix+"b"
	if err := s.rdb.MSet(ctx, a, "1", b, "2").Err(); err != nil {
		t.Fatalf("seed: %v", err)
	}

	var keys []string
	for obj, err := range s.Discover(ctx, connector.DiscoverOpts{Prefix: prefix}) {
		if err != nil {
			t.Fatalf("Discover returned an error for a genuinely-vanished key: %v", err)
		}
		keys = append(keys, obj.Key)
		if len(keys) == 1 {
			// Delete whichever key SCAN did not hand us first: its Stat is
			// now the expired-between-SCAN-and-Stat case.
			other := b
			if obj.Key == b {
				other = a
			}
			if err := s.rdb.Del(ctx, other).Err(); err != nil {
				t.Fatalf("del %s: %v", other, err)
			}
		}
	}
	if len(keys) != 1 {
		t.Fatalf("Discover yielded %d keys (%v), want just the one that still existed", len(keys), keys)
	}

	// And the classification Discover keys off is the documented sentinel.
	if _, err := s.Stat(ctx, prefix+"definitely-absent"); !errors.Is(err, connector.ErrNotFound) {
		t.Fatalf("Stat of a missing key = %v, want connector.ErrNotFound", err)
	}
}

// failCommandHook injects an error into one Redis command for one key, so a
// test can reproduce exactly the transient per-key failure R3 is about (a DUMP
// or PTTL timeout on a single key while everything else is healthy) without
// having to race a real server into it.
type failCommandHook struct {
	cmdName string
	key     string
	err     error
}

func (h failCommandHook) DialHook(next redisclient.DialHook) redisclient.DialHook { return next }

func (h failCommandHook) ProcessPipelineHook(next redisclient.ProcessPipelineHook) redisclient.ProcessPipelineHook {
	return next
}

func (h failCommandHook) ProcessHook(next redisclient.ProcessHook) redisclient.ProcessHook {
	return func(ctx context.Context, cmd redisclient.Cmder) error {
		args := cmd.Args()
		if cmd.Name() == h.cmdName && len(args) > 1 && args[1] == h.key {
			return h.err
		}
		return next(ctx, cmd)
	}
}

// hookedSession returns a second live session with hook installed, leaving the
// shared test session untouched.
func hookedSession(t *testing.T, hook redisclient.Hook) *Session {
	t.Helper()
	host := envOr("MOVEXA_TEST_REDIS_HOST", "127.0.0.1:63790")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	raw, err := New().Open(ctx, connector.Endpoint{Scheme: "redis", Host: host, Path: "0"})
	if err != nil {
		t.Skipf("no reachable test Redis at %s: %v", host, err)
	}
	t.Cleanup(func() { raw.Close() })
	s := raw.(*Session)
	s.rdb.AddHook(hook)
	return s
}

// TestStatSurfacesPerCommandFailures covers the Stat half of R3, the mechanism
// that made it possible: Stat used to swallow DUMP's error and report Size 0
// (`if err != nil { size = 0 }`) and to discard PTTL's error entirely
// (`ttl, _ :=`). Both turned a transient failure into a plausible-looking
// Object — which is precisely what Discover then dropped on the floor.
func TestStatSurfacesPerCommandFailures(t *testing.T) {
	s := testSession(t)
	ctx := context.Background()
	prefix := testPrefix(t, s)

	key := prefix + "flaky"
	if err := s.rdb.Set(ctx, key, "a real value", time.Hour).Err(); err != nil {
		t.Fatalf("seed: %v", err)
	}

	for _, cmdName := range []string{"dump", "pttl"} {
		t.Run(cmdName+" fails", func(t *testing.T) {
			injected := fmt.Errorf("injected %s failure: i/o timeout", cmdName)
			flaky := hookedSession(t, failCommandHook{cmdName: cmdName, key: key, err: injected})

			obj, err := flaky.Stat(ctx, key)
			if err == nil {
				t.Fatalf("Stat returned Object{Size:%d, Meta:%v} and no error even though %s failed",
					obj.Size, obj.Meta, cmdName)
			}
			if !errors.Is(err, injected) {
				t.Fatalf("Stat error = %v, want it to wrap the injected %s failure", err, cmdName)
			}
			if errors.Is(err, connector.ErrNotFound) {
				t.Fatalf("Stat reported a %s failure as ErrNotFound: %v — that is the benign expired-key case, not this", cmdName, err)
			}

			// And Discover must not quietly drop the key over it.
			var sawErr error
			var yielded int
			for _, iterErr := range flaky.Discover(ctx, connector.DiscoverOpts{Prefix: prefix}) {
				if iterErr != nil {
					sawErr = iterErr
					break
				}
				yielded++
			}
			if sawErr == nil {
				t.Fatalf("Discover completed with no error and %d keys despite %s failing on %s", yielded, cmdName, key)
			}
			if !errors.Is(sawErr, injected) {
				t.Fatalf("Discover error = %v, want it to wrap the injected %s failure", sawErr, cmdName)
			}
		})
	}
}

// TestTTLEncodingUnits pins the unit/semantics boundary R2 hinges on: PTTL
// reports milliseconds (with -1/-2 sentinels smuggled through as raw
// nanosecond Durations), RESTORE wants a relative millisecond expiry where 0
// means "no expiry", so "no TTL" and "a sub-millisecond TTL" must never both
// collapse onto 0.
func TestTTLEncodingUnits(t *testing.T) {
	cases := []struct {
		name       string
		pttl       time.Duration
		wantMillis int64
		wantRestor time.Duration
	}{
		{"no expiry", -1 * time.Nanosecond, noTTLMillis, 0},
		{"key gone", ttlNoKey, noTTLMillis, 0},
		{"one hour", time.Hour, 3_600_000, time.Hour},
		{"one second", time.Second, 1000, time.Second},
		{"one millisecond", time.Millisecond, 1, time.Millisecond},
		{"sub-millisecond stays mortal", 500 * time.Microsecond, 1, time.Millisecond},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gotMs := ttlMillis(tc.pttl)
			if gotMs != tc.wantMillis {
				t.Fatalf("ttlMillis(%v) = %d, want %d", tc.pttl, gotMs, tc.wantMillis)
			}
			o := connector.Object{Meta: map[string]string{metaTTLMs: strconv.FormatInt(gotMs, 10)}}
			if got := ttlForRestore(o); got != tc.wantRestor {
				t.Fatalf("ttlForRestore(ttl_ms=%d) = %v, want %v", gotMs, got, tc.wantRestor)
			}
		})
	}

	t.Run("source without ttl meta means no expiry", func(t *testing.T) {
		if got := ttlForRestore(connector.Object{}); got != 0 {
			t.Fatalf("ttlForRestore(zero Object) = %v, want 0", got)
		}
	})
	t.Run("unparseable ttl meta means no expiry", func(t *testing.T) {
		o := connector.Object{Meta: map[string]string{metaTTLMs: "not-a-number"}}
		if got := ttlForRestore(o); got != 0 {
			t.Fatalf("ttlForRestore(garbage) = %v, want 0", got)
		}
	})
}

func TestRedisConnectorSchemeAndCapabilities(t *testing.T) {
	c := New()
	if c.Scheme() != "redis" {
		t.Fatalf("expected scheme redis, got %s", c.Scheme())
	}
	caps := c.Capabilities()
	if caps.RandomRead || caps.RandomWrite {
		t.Fatalf("expected RandomRead and RandomWrite to be false")
	}
}

// TestRedissSchemeIsRegisteredAndDialsTLS covers the package doc's rediss://
// claim, which used to be advertised (here and in README.md's connector
// matrix) while init() registered only "redis" and the file contained no TLS
// path at all.
func TestRedissSchemeIsRegisteredAndDialsTLS(t *testing.T) {
	if got := NewTLS().Scheme(); got != "rediss" {
		t.Fatalf("NewTLS().Scheme() = %q, want rediss", got)
	}
	for _, scheme := range []string{"redis", "rediss"} {
		c, ok := connector.Lookup(scheme)
		if !ok {
			t.Fatalf("connector.Lookup(%q) found nothing; init() did not register it", scheme)
		}
		if c.Scheme() != scheme {
			t.Fatalf("connector.Lookup(%q) returned a connector whose Scheme() is %q", scheme, c.Scheme())
		}
	}

	ep := connector.Endpoint{Scheme: "rediss", Host: "redis.example.com:6380", Path: "3"}
	opt := NewTLS().dialOptions(ep)
	if opt.TLSConfig == nil {
		t.Fatalf("rediss:// built Options with no TLSConfig: the dial would silently be plaintext")
	}
	if opt.TLSConfig.ServerName != "redis.example.com" {
		t.Fatalf("TLSConfig.ServerName = %q, want the host without its port", opt.TLSConfig.ServerName)
	}
	if opt.TLSConfig.MinVersion != tls.VersionTLS12 {
		t.Fatalf("TLSConfig.MinVersion = %x, want TLS 1.2 (%x)", opt.TLSConfig.MinVersion, tls.VersionTLS12)
	}
	if opt.TLSConfig.InsecureSkipVerify {
		t.Fatalf("rediss:// must verify the server certificate")
	}
	if opt.DB != 3 {
		t.Fatalf("rediss:// Options.DB = %d, want 3 from the URI path", opt.DB)
	}

	// Even when the Endpoint's own Scheme field says plaintext, the TLS
	// connector must still dial TLS — Scheme() and dial behavior cannot be
	// allowed to diverge.
	mixed := NewTLS().dialOptions(connector.Endpoint{Scheme: "redis", Host: "redis.example.com:6380", Path: "0"})
	if mixed.TLSConfig == nil {
		t.Fatalf("NewTLS() dialed without TLS for an Endpoint whose Scheme field said \"redis\"")
	}

	// And the plaintext connector must not quietly acquire TLS.
	if plain := New().dialOptions(connector.Endpoint{Scheme: "redis", Host: "redis.example.com:6379", Path: "0"}); plain.TLSConfig != nil {
		t.Fatalf("redis:// built a TLSConfig")
	}

	// Against the real plaintext dev server, rediss:// must fail rather than
	// connect. (The failure mode is a hung handshake — Redis waits for a
	// newline to terminate what it reads as an inline command — so this
	// asserts only that it does not succeed.)
	testSession(t)
	host := envOr("MOVEXA_TEST_REDIS_HOST", "127.0.0.1:63790")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	sess, err := NewTLS().Open(ctx, connector.Endpoint{Scheme: "rediss", Host: host, Path: "0"})
	if err == nil {
		sess.Close()
		t.Fatalf("rediss:// connected to the plaintext server at %s: TLS was not actually used", host)
	}
}

func TestRedisOpenFailsGracefullyWithoutServer(t *testing.T) {
	c := New()
	ctx := context.Background()

	ep := connector.Endpoint{
		Scheme: "redis",
		Host:   "127.0.0.1:55434", // Non-listening port
		Path:   "0",
	}
	_, err := c.Open(ctx, ep)
	if err == nil {
		t.Fatalf("expected error when connecting to unreachable redis port")
	}
}

func TestRedisOpenWithEnvSecret(t *testing.T) {
	os.Setenv("TEST_REDIS_PASS", "secret123")
	defer os.Unsetenv("TEST_REDIS_PASS")

	c := New()
	ctx := context.Background()

	ep := connector.Endpoint{
		Scheme: "redis",
		Host:   "127.0.0.1:55434",
		Path:   "0",
		Secret: "env:TEST_REDIS_PASS",
	}
	_, err := c.Open(ctx, ep)
	if err == nil {
		t.Fatalf("expected ping error on unreachable port")
	}
}

// readRange is NewReader + ReadAll + Close, since every test does that.
func readRange(t *testing.T, s *Session, key string, off, length int64) []byte {
	t.Helper()
	r, err := s.NewReader(context.Background(), key, off, length)
	if err != nil {
		t.Fatalf("NewReader(%s, off=%d, len=%d): %v", key, off, length, err)
	}
	defer r.Close()
	b, err := io.ReadAll(r)
	if err != nil {
		t.Fatalf("read %s: %v", key, err)
	}
	if b == nil {
		b = []byte{}
	}
	return b
}

// incompressibleBytes returns n deterministic pseudo-random bytes — random
// enough that Redis's LZF pass inside DUMP cannot shrink the value below the
// engine's chunk threshold, deterministic so a failure reproduces.
func incompressibleBytes(n int) []byte {
	var seed [32]byte
	copy(seed[:], "movexa-redis-connector-test-seed")
	buf := make([]byte, n)
	if _, err := mrand.NewChaCha8(seed).Read(buf); err != nil {
		panic(err)
	}
	return buf
}

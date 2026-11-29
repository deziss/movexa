// Package s3 implements the s3:// connector for S3-compatible object stores
// (AWS S3, MinIO, and similar) — see docs/CONNECTOR_GUIDE.md for the general
// connector-writing pattern this follows, and docs/adr/0003-transport-libs.md
// for why this uses aws-sdk-go-v2's low-level service/s3 client directly
// rather than a higher-level manager/uploader abstraction: the
// MultipartResumer surface (pkg/connector/optional.go) needs per-part
// UploadId/PartETag control that a manager-style uploader hides from the
// caller entirely.
//
// # Endpoint URI
//
// s3://bucket/prefix?endpoint=..&region=..&path_style=true — see
// pkg/connector/endpoint.go's ParseURI: Host is the bucket, Path is the key
// prefix (no leading slash), and query parameters land in Params. Recognized
// Params:
//
//	endpoint    - custom S3-compatible endpoint (e.g. MinIO). Empty = real AWS.
//	region      - AWS region for SigV4 signing. Defaults to "us-east-1" (MinIO
//	              ignores the value but the SDK requires a non-empty string).
//	path_style  - "true" to force path-style addressing (required by most
//	              self-hosted S3-compatible stores, including MinIO, which
//	              does not do virtual-hosted-style by default).
//	access_key  - S3 access key ID override (see Credentials below).
//	secret_key  - S3 secret access key override, TEST/DEV ONLY (see below).
//
// Every Param above falls back to an environment variable of the same
// convention already used elsewhere in this project (docker-compose.yml,
// .env.example): MOVEXA_S3_ENDPOINT, MOVEXA_S3_REGION, MOVEXA_S3_PATH_STYLE.
//
// # Credentials
//
// The access key ID is not treated as a secret (the same convention as a
// username) and is resolved, in order:
//
//  1. ep.Params["access_key"]
//  2. $MOVEXA_S3_ACCESS_KEY
//
// The secret access key IS a secret and is resolved, in order:
//
//  1. ep.Params["secret_key"]   — TEST/DEV-ONLY escape hatch. Never put a
//     literal secret in a job spec file; this exists so tests can point at a
//     local MinIO without wiring a SecretRef at all. Documented here, not
//     hidden, precisely so nobody mistakes it for the production path.
//  2. ep.Secret, resolved via resolveSecretRef — the production path. The
//     reference grammar (env:VARNAME, file:PATH, vault:PATH#KEY) belongs to
//     internal/secret; a literal there is refused rather than passed through.
//  3. $MOVEXA_S3_SECRET_KEY — lets tests/dev skip wiring a SecretRef entirely
//     by just setting the env var, matching docker-compose.yml's convention.
//
// A resolved credential value is never logged, wrapped into an error, or
// otherwise wrapped into anything: errors reference env var NAMES or which
// resolution step fired, never the value the step produced.
package s3

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"iter"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strconv"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	smithyhttp "github.com/aws/smithy-go/transport/http"

	"github.com/deziss/movexa/internal/secret"
	"github.com/deziss/movexa/pkg/connector"
)

// Environment variable names, matching the convention already established by
// docker-compose.yml / .env.example for this project's S3/MinIO wiring.
const (
	envAccessKey = "MOVEXA_S3_ACCESS_KEY"
	envSecretKey = "MOVEXA_S3_SECRET_KEY"
	envEndpoint  = "MOVEXA_S3_ENDPOINT"
	envPathStyle = "MOVEXA_S3_PATH_STYLE"
	envRegion    = "MOVEXA_S3_REGION"
)

// secretRefEnvPrefix names the reference scheme operators reach for most. It is
// the internal/secret scheme constant, kept as a local alias because the
// "nothing resolved" error below spells the scheme out in its advice.
const secretRefEnvPrefix = secret.SchemeEnv

// defaultRegion is used when no region is configured anywhere. MinIO ignores
// the value; the SDK still requires a non-empty string to sign requests.
const defaultRegion = "us-east-1"

// Connector is the s3:// connector.
type Connector struct{}

// New constructs the S3 connector. Registered once at package init.
func New() *Connector { return &Connector{} }

func (c *Connector) Scheme() connector.Scheme { return "s3" }

func (c *Connector) Open(ctx context.Context, ep connector.Endpoint) (connector.Session, error) {
	if ep.Host == "" {
		return nil, fmt.Errorf("s3: endpoint has no bucket: %s", ep)
	}
	cfg, err := resolveConfig(ep)
	if err != nil {
		return nil, fmt.Errorf("s3: %w", err)
	}

	awsCfg, err := config.LoadDefaultConfig(ctx,
		config.WithRegion(cfg.region),
		config.WithCredentialsProvider(credentials.NewStaticCredentialsProvider(cfg.accessKey, cfg.secretKey, "")),
	)
	if err != nil {
		return nil, fmt.Errorf("s3: load AWS config: %w", err)
	}

	client := s3.NewFromConfig(awsCfg, func(o *s3.Options) {
		if cfg.endpoint != "" {
			o.BaseEndpoint = aws.String(cfg.endpoint)
		}
		o.UsePathStyle = cfg.pathStyle
		// The SDK's default (WhenSupported) proactively computes a trailing
		// request checksum for streaming uploads, which requires either TLS
		// or a seekable body — neither holds for a plain io.Reader over
		// plain http:// (e.g. local MinIO in dev/test), and UploadPart fails
		// outright with "unseekable stream is not supported without TLS and
		// trailing checksum". WhenRequired only computes a checksum when an
		// operation actually mandates one, which PutObject/UploadPart don't.
		o.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired
	})

	return &Session{client: client, bucket: ep.Host, prefix: strings.Trim(ep.Path, "/")}, nil
}

// Capabilities reports what the s3 connector supports. See
// pkg/connector.Caps's doc comment on being conservative here: NativeHash is
// HashMD5, but ONLY single-part-uploaded objects actually have an MD5-shaped
// ETag — a multipart upload's ETag is "<md5-of-part-md5s>-<Nparts>", which is
// not a valid MD5 of the object's content at all. Session.Checksum refuses to
// return anything for the latter shape (see its doc comment) rather than
// silently returning a wrong hash, but Capabilities can't express that
// nuance at the connector level, hence NativeHash still advertises HashMD5:
// callers must treat it as a pre-filter only, exactly as
// pkg/connector.Caps.NativeHash's own doc comment already requires ("never
// sole verification").
//
// Metadataer is deliberately not implemented: S3 has no POSIX permission
// model to read or write independently of object content (PreservePerms:
// false below already communicates this to the engine), so ReadMeta/WriteMeta
// would only ever be no-ops — better to leave the interface unimplemented
// than to pretend there's something meaningful behind it.
func (c *Connector) Capabilities() connector.Caps {
	return connector.Caps{
		RandomRead:    true,
		RandomWrite:   false,
		ServerCopy:    true,
		Multipart:     true,
		NativeHash:    connector.HashMD5,
		PreservePerms: false,
		Location:      connector.LocalityCloud,
		MaxParallel:   0,
	}
}

func init() { connector.Register(New()) }

// s3Config is everything Open needs after resolving Params/env/secret.
type s3Config struct {
	accessKey, secretKey string
	region, endpoint     string
	pathStyle            bool
}

// resolveConfig applies the precedence documented in the package doc
// comment: ep.Params first, then the matching MOVEXA_S3_* env var, then a
// hardcoded default where one exists (region only).
func resolveConfig(ep connector.Endpoint) (s3Config, error) {
	var cfg s3Config

	cfg.accessKey = firstNonEmpty(ep.Params["access_key"], os.Getenv(envAccessKey))

	switch {
	case ep.Params["secret_key"] != "":
		cfg.secretKey = ep.Params["secret_key"]
	case ep.Secret != "":
		v, err := resolveSecretRef(ep.Secret)
		if err != nil {
			return s3Config{}, err
		}
		cfg.secretKey = v
	default:
		cfg.secretKey = os.Getenv(envSecretKey)
	}
	if cfg.secretKey == "" {
		return s3Config{}, fmt.Errorf("no secret access key resolved: set params[secret_key] (test/dev), ep.Secret to an %q reference, or $%s", secretRefEnvPrefix+"VARNAME", envSecretKey)
	}

	cfg.region = firstNonEmpty(ep.Params["region"], os.Getenv(envRegion), defaultRegion)
	cfg.endpoint = firstNonEmpty(ep.Params["endpoint"], os.Getenv(envEndpoint))

	if pathStyleStr := firstNonEmpty(ep.Params["path_style"], os.Getenv(envPathStyle)); pathStyleStr != "" {
		b, err := strconv.ParseBool(pathStyleStr)
		if err != nil {
			return s3Config{}, fmt.Errorf("invalid path_style value %q: %w", pathStyleStr, err)
		}
		cfg.pathStyle = b
	}

	return cfg, nil
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if v != "" {
			return v
		}
	}
	return ""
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

// Session is a live s3:// session bound to one bucket + key prefix.
type Session struct {
	client *s3.Client
	bucket string
	prefix string // key prefix, no leading or trailing slash; "" means bucket root.
}

func (s *Session) Close() error { return nil }

// fullKey joins the session's prefix with a session-relative key, producing
// the actual S3 key to send in a request. Mirrors connectors/local's
// fullPath.
func (s *Session) fullKey(key string) string {
	key = strings.TrimPrefix(key, "/")
	if s.prefix == "" {
		return key
	}
	if key == "" {
		return s.prefix
	}
	return s.prefix + "/" + key
}

// relKey converts a full S3 key (as returned by ListObjectsV2) back into a
// session-relative Movexa key. Mirrors connectors/local's relKey.
func (s *Session) relKey(fullKey string) string {
	if s.prefix == "" {
		return fullKey
	}
	return strings.TrimPrefix(fullKey, s.prefix+"/")
}

// Discover lists objects lazily via the ListObjectsV2 paginator — it never
// materializes the full listing (an S3 prefix can have 100M+ objects; see
// connector.Session.Discover's doc comment). Non-recursive listing uses "/"
// as a delimiter: CommonPrefixes become synthetic KindDir entries (S3 has no
// real directories, only key prefixes that look like them), and Contents
// become KindFile entries — mirroring connectors/local's one-level-deep,
// non-descending behavior for a non-recursive Discover.
func (s *Session) Discover(ctx context.Context, opts connector.DiscoverOpts) iter.Seq2[connector.Object, error] {
	return func(yield func(connector.Object, error) bool) {
		prefix := s.fullKey(opts.Prefix)
		input := &s3.ListObjectsV2Input{Bucket: aws.String(s.bucket)}
		if prefix != "" {
			input.Prefix = aws.String(prefix)
		}
		if !opts.Recursive {
			input.Delimiter = aws.String("/")
		}

		paginator := s3.NewListObjectsV2Paginator(s.client, input)
		for paginator.HasMorePages() {
			if err := ctx.Err(); err != nil {
				yield(connector.Object{}, err)
				return
			}
			page, err := paginator.NextPage(ctx)
			if err != nil {
				yield(connector.Object{}, fmt.Errorf("s3: list objects under %q: %w", prefix, err))
				return
			}
			for _, cp := range page.CommonPrefixes {
				key := s.relKey(strings.TrimSuffix(aws.ToString(cp.Prefix), "/"))
				if key == "" {
					continue
				}
				dir := connector.Object{Key: key, Kind: connector.KindDir, UID: -1, GID: -1}
				if !yield(dir, nil) {
					return
				}
			}
			for _, obj := range page.Contents {
				key := s.relKey(aws.ToString(obj.Key))
				if key == "" {
					// The prefix "directory marker" object itself (a
					// zero-byte key exactly equal to the prefix, as some
					// tools create) — not a real Movexa entry.
					continue
				}
				if !yield(objectFromS3(key, obj), nil) {
					return
				}
			}
		}
	}
}

func objectFromS3(key string, o types.Object) connector.Object {
	return connector.Object{
		Key:     key,
		Kind:    connector.KindFile,
		Size:    aws.ToInt64(o.Size),
		ModTime: aws.ToTime(o.LastModified),
		UID:     -1,
		GID:     -1,
		ETag:    trimETag(aws.ToString(o.ETag)),
	}
}

func trimETag(etag string) string { return strings.Trim(etag, `"`) }

func (s *Session) Stat(ctx context.Context, key string) (connector.Object, error) {
	out, err := s.client.HeadObject(ctx, &s3.HeadObjectInput{
		Bucket: aws.String(s.bucket),
		Key:    aws.String(s.fullKey(key)),
	})
	if err != nil {
		if isNotFoundErr(err) {
			return connector.Object{}, fmt.Errorf("%w: %s", connector.ErrNotFound, key)
		}
		return connector.Object{}, fmt.Errorf("s3: head object %s: %w", key, err)
	}
	return connector.Object{
		Key:     key,
		Kind:    connector.KindFile,
		Size:    aws.ToInt64(out.ContentLength),
		ModTime: aws.ToTime(out.LastModified),
		UID:     -1,
		GID:     -1,
		ETag:    trimETag(aws.ToString(out.ETag)),
	}, nil
}

// NewReader opens a ranged GetObject. off==0 && length<=0 omits the Range
// header entirely (a full read); length<=0 with off>0 reads from off to EOF;
// otherwise Range is the exact [off, off+length) window. Mirrors
// connectors/local's NewReader, which has the same off/length convention.
func (s *Session) NewReader(ctx context.Context, key string, off, length int64) (io.ReadCloser, error) {
	input := &s3.GetObjectInput{
		Bucket: aws.String(s.bucket),
		Key:    aws.String(s.fullKey(key)),
	}
	switch {
	case off == 0 && length <= 0:
		// Full read — no Range header.
	case length <= 0:
		input.Range = aws.String(fmt.Sprintf("bytes=%d-", off))
	default:
		input.Range = aws.String(fmt.Sprintf("bytes=%d-%d", off, off+length-1))
	}

	out, err := s.client.GetObject(ctx, input)
	if err != nil {
		if isNotFoundErr(err) {
			return nil, fmt.Errorf("%w: %s", connector.ErrNotFound, key)
		}
		return nil, fmt.Errorf("s3: get object %s: %w", key, err)
	}
	return out.Body, nil
}

// NewWriter opens the SIMPLE (whole-object) write path used by the generic
// "stream" transport for objects below plan.go's multipartThreshold: writes
// are staged to a local temp file and published via a single PutObject on
// Commit. Larger objects never reach this path in practice (see
// internal/engine/plan.go's itemModeFor) — they go through
// transports/multipart against Session's MultipartResumer methods instead,
// which never call NewWriter at all.
func (s *Session) NewWriter(_ context.Context, key string, off, _ int64, _ connector.Object) (connector.Writer, error) {
	if off != 0 {
		// S3's Caps.RandomWrite is false: nothing in this codebase should
		// ever ask this Writer to start at a nonzero offset (that's the
		// MultipartResumer path's job). Reject defensively rather than
		// silently start mid-object.
		return nil, fmt.Errorf("%w: s3 whole-object writer does not support a nonzero start offset (%d)", connector.ErrNotSupported, off)
	}
	f, err := os.CreateTemp("", "movexa-s3-*.tmp")
	if err != nil {
		return nil, fmt.Errorf("s3: create staging temp file for %s: %w", key, err)
	}
	return &Writer{session: s, key: key, f: f}, nil
}

// Mkdir is a no-op: S3 has no real directory concept. Keys containing "/"
// simply look hierarchical; nothing needs to be created up front the way
// connectors/local's Mkdir MkdirAlls a real filesystem path.
func (s *Session) Mkdir(_ context.Context, _ string) error { return nil }

// Writer is the s3:// Writer for the whole-object (non-multipart) path: it
// buffers to a local temp file and issues one PutObject on Commit. It does
// NOT implement connector.RandomWriter — S3's Caps.RandomWrite is false, so
// the stream transport always uses this sequentially (or transports/multipart
// bypasses it altogether for large objects).
type Writer struct {
	session *Session
	key     string
	f       *os.File
	written int64
}

func (w *Writer) Write(p []byte) (int, error) {
	n, err := w.f.Write(p)
	w.written += int64(n)
	return n, err
}

func (w *Writer) Commit(ctx context.Context) (connector.Object, error) {
	if _, err := w.f.Seek(0, io.SeekStart); err != nil {
		_ = w.cleanup()
		return connector.Object{}, fmt.Errorf("s3: seek staging file for %s: %w", w.key, err)
	}

	_, putErr := w.session.client.PutObject(ctx, &s3.PutObjectInput{
		Bucket:        aws.String(w.session.bucket),
		Key:           aws.String(w.session.fullKey(w.key)),
		Body:          w.f,
		ContentLength: aws.Int64(w.written),
	})
	_ = w.cleanup() // best-effort: the object is committed (or not) on S3 regardless of local temp-file cleanup.
	if putErr != nil {
		return connector.Object{}, fmt.Errorf("s3: put object %s: %w", w.key, putErr)
	}
	return w.session.Stat(ctx, w.key)
}

func (w *Writer) Abort(_ context.Context) error {
	return w.cleanup()
}

func (w *Writer) cleanup() error {
	name := w.f.Name()
	closeErr := w.f.Close()
	removeErr := os.Remove(name)
	if closeErr != nil {
		return fmt.Errorf("s3: close staging file: %w", closeErr)
	}
	if removeErr != nil && !os.IsNotExist(removeErr) {
		return fmt.Errorf("s3: remove staging file: %w", removeErr)
	}
	return nil
}

// isNotFoundErr detects a missing-key condition across S3's several ways of
// reporting one: GetObject returns a modeled *types.NoSuchKey; HeadObject
// (a bodyless HTTP HEAD) cannot carry a modeled error body at all, so the SDK
// surfaces it as a bare *smithyhttp.ResponseError with a 404 status —
// *types.NotFound is included too since some S3-compatible providers do
// model it.
func isNotFoundErr(err error) bool {
	var nsk *types.NoSuchKey
	if errors.As(err, &nsk) {
		return true
	}
	var nf *types.NotFound
	if errors.As(err, &nf) {
		return true
	}
	var re *smithyhttp.ResponseError
	if errors.As(err, &re) && re.HTTPStatusCode() == http.StatusNotFound {
		return true
	}
	return false
}

// isNoSuchUploadErr is ListParts'/CompleteMultipartUpload's missing-upload
// analogue of isNotFoundErr. ListParts is a bodyless-but-modeled query, so a
// gone upload comes back as the modeled *types.NoSuchUpload; the bare-404
// ResponseError arm is here too because some S3-compatible providers (and the
// smithy HTTP layer on certain error shapes) surface the same condition as an
// unmodeled 404 rather than the modeled type — matching how isNotFoundErr
// already refuses to rely on modeled errors alone.
func isNoSuchUploadErr(err error) bool {
	var nu *types.NoSuchUpload
	if errors.As(err, &nu) {
		return true
	}
	var re *smithyhttp.ResponseError
	if errors.As(err, &re) && re.HTTPStatusCode() == http.StatusNotFound {
		return true
	}
	return false
}

// --- optional interfaces -------------------------------------------------

// Delete removes an object. Unlike connectors/local's Delete, S3's
// DeleteObject is idempotent by design and does not error when the key is
// already absent (it returns 204 either way) — so there is no ErrNotFound
// case to wrap here.
func (s *Session) Delete(ctx context.Context, key string) error {
	if _, err := s.client.DeleteObject(ctx, &s3.DeleteObjectInput{
		Bucket: aws.String(s.bucket),
		Key:    aws.String(s.fullKey(key)),
	}); err != nil {
		return fmt.Errorf("s3: delete object %s: %w", key, err)
	}
	return nil
}

// CanCopyFrom accepts only another s3 session. Phase 1 does not attempt to
// predict cross-account/cross-region incompatibility up front — CopyObject
// itself fails with a normal error in that case, surfaced through CopyFrom.
func (s *Session) CanCopyFrom(src connector.Session) bool {
	_, ok := src.(*Session)
	return ok
}

// s3MaxSinglePartCopySize is CopyObject's hard limit (5GiB) — above this, S3
// requires a multipart copy via UploadPartCopy instead of a single
// CopyObject call.
const s3MaxSinglePartCopySize int64 = 5 << 30

// copyPartSize is the per-part size used by the >5GiB UploadPartCopy
// fallback: comfortably between S3's 5MiB part minimum and 5GiB part
// maximum. This is an internal implementation detail of the fallback only —
// it intentionally does NOT use transport.PlanChunks (connectors must not
// depend on pkg/transport; see docs/ARCHITECTURE.md's ownership rules), and
// it never needs to agree with anything the engine pre-registers because a
// server-side copy is one atomic Transport.Transfer call from the engine's
// point of view (see transports/servercopy), not a chunked/checkpointed one.
const copyPartSize int64 = 1 << 30

// CopyFrom performs a same-backend server-side copy: bytes never traverse
// Movexa. Objects at or under 5GiB use a single CopyObject; larger objects
// fall back to a multipart copy (CreateMultipartUpload + UploadPartCopy per
// part + CompleteMultipartUpload) since CopyObject itself refuses anything
// larger. The >5GiB path is implemented to spec but is not exercised by this
// package's test suite — a real 5GiB+ object is impractical to fixture in a
// test run.
func (s *Session) CopyFrom(ctx context.Context, src connector.Session, srcKey, dstKey string, o connector.Object) (connector.Object, error) {
	srcSess, ok := src.(*Session)
	if !ok {
		return connector.Object{}, fmt.Errorf("%w: CopyFrom source is not an s3 session", connector.ErrNotSupported)
	}

	if o.Size > s3MaxSinglePartCopySize {
		return s.copyMultipart(ctx, srcSess, srcKey, dstKey, o)
	}

	copySource := copySourceFor(srcSess.bucket, srcSess.fullKey(srcKey))
	if _, err := s.client.CopyObject(ctx, &s3.CopyObjectInput{
		Bucket:     aws.String(s.bucket),
		Key:        aws.String(s.fullKey(dstKey)),
		CopySource: aws.String(copySource),
	}); err != nil {
		return connector.Object{}, fmt.Errorf("s3: copy object %s -> %s: %w", srcKey, dstKey, err)
	}
	return s.Stat(ctx, dstKey)
}

// copySourceFor builds a CopyObject/UploadPartCopy CopySource value
// ("bucket/key"), percent-encoding the key's special characters while
// preserving "/" as a literal path separator (url.URL.EscapedPath handles
// this correctly; a plain url.QueryEscape would incorrectly turn spaces into
// "+" and escape "/" itself).
func copySourceFor(bucket, fullKey string) string {
	u := url.URL{Path: "/" + bucket + "/" + fullKey}
	return strings.TrimPrefix(u.EscapedPath(), "/")
}

// copyMultipart implements the >5GiB CopyFrom fallback via UploadPartCopy.
// See CopyFrom's doc comment.
func (s *Session) copyMultipart(ctx context.Context, srcSess *Session, srcKey, dstKey string, o connector.Object) (connector.Object, error) {
	dstFullKey := s.fullKey(dstKey)
	create, err := s.client.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{
		Bucket: aws.String(s.bucket),
		Key:    aws.String(dstFullKey),
	})
	if err != nil {
		return connector.Object{}, fmt.Errorf("s3: create multipart upload for copy %s -> %s: %w", srcKey, dstKey, err)
	}
	uploadID := aws.ToString(create.UploadId)
	copySource := copySourceFor(srcSess.bucket, srcSess.fullKey(srcKey))

	var parts []types.CompletedPart
	partNum := int32(1)
	for off := int64(0); off < o.Size; off += copyPartSize {
		length := copyPartSize
		if off+length > o.Size {
			length = o.Size - off
		}
		out, err := s.client.UploadPartCopy(ctx, &s3.UploadPartCopyInput{
			Bucket:          aws.String(s.bucket),
			Key:             aws.String(dstFullKey),
			UploadId:        aws.String(uploadID),
			PartNumber:      aws.Int32(partNum),
			CopySource:      aws.String(copySource),
			CopySourceRange: aws.String(fmt.Sprintf("bytes=%d-%d", off, off+length-1)),
		})
		if err != nil {
			_, _ = s.client.AbortMultipartUpload(context.WithoutCancel(ctx), &s3.AbortMultipartUploadInput{
				Bucket: aws.String(s.bucket), Key: aws.String(dstFullKey), UploadId: aws.String(uploadID),
			})
			return connector.Object{}, fmt.Errorf("s3: upload part copy %d for %s -> %s: %w", partNum, srcKey, dstKey, err)
		}
		parts = append(parts, types.CompletedPart{PartNumber: aws.Int32(partNum), ETag: out.CopyPartResult.ETag})
		partNum++
	}

	if _, err := s.client.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{
		Bucket:          aws.String(s.bucket),
		Key:             aws.String(dstFullKey),
		UploadId:        aws.String(uploadID),
		MultipartUpload: &types.CompletedMultipartUpload{Parts: parts},
	}); err != nil {
		return connector.Object{}, fmt.Errorf("s3: complete multipart copy %s -> %s: %w", srcKey, dstKey, err)
	}
	return s.Stat(ctx, dstKey)
}

// Checksum returns the object's ETag as an MD5 digest — but ONLY when it is
// shaped like one: a 32-character hex string with no "-N" suffix. A
// multipart upload's ETag is "<md5-of-part-md5s>-<Nparts>", which is not a
// valid MD5 of the object's actual content; returning that would silently
// corrupt any pre-filter comparison built on top of it. This is a PRE-FILTER
// only either way — see pkg/connector.Verifier's doc comment — never the
// sole basis for post-transfer verification.
func (s *Session) Checksum(ctx context.Context, key string, algo connector.HashAlgo) ([]byte, error) {
	if algo != connector.HashMD5 {
		return nil, fmt.Errorf("%w: s3's only native checksum is an MD5-shaped ETag (single-part uploads only), not %s", connector.ErrNotSupported, algo)
	}
	out, err := s.client.HeadObject(ctx, &s3.HeadObjectInput{
		Bucket: aws.String(s.bucket),
		Key:    aws.String(s.fullKey(key)),
	})
	if err != nil {
		if isNotFoundErr(err) {
			return nil, fmt.Errorf("%w: %s", connector.ErrNotFound, key)
		}
		return nil, fmt.Errorf("s3: head object %s for checksum: %w", key, err)
	}
	etag := trimETag(aws.ToString(out.ETag))
	if !looksLikeMD5(etag) {
		return nil, fmt.Errorf("%w: ETag %q for %s is not a plain MD5 (likely a multipart upload's md5-of-md5s)", connector.ErrNotSupported, etag, key)
	}
	raw, err := hex.DecodeString(etag)
	if err != nil {
		return nil, fmt.Errorf("%w: ETag %q for %s failed hex-decode: %v", connector.ErrNotSupported, etag, key, err)
	}
	return raw, nil
}

func looksLikeMD5(etag string) bool {
	if len(etag) != 32 {
		return false
	}
	for _, r := range etag {
		isHex := (r >= '0' && r <= '9') || (r >= 'a' && r <= 'f') || (r >= 'A' && r <= 'F')
		if !isHex {
			return false
		}
	}
	return true
}

// s3MinPartSize is S3's own multipart minimum (5MiB), enforced on every part
// except the last.
const s3MinPartSize int64 = 5 << 20

// InitUpload starts a new multipart upload. The returned partSize is
// informational only (e.g. for logging) — transports/multipart is the actual
// authority on part boundaries via transport.PlanChunks(task.SrcObj.Size,
// task.ChunkSize); see pkg/connector/optional.go's MultipartResumer doc
// comment.
func (s *Session) InitUpload(ctx context.Context, key string, size int64) (string, int64, error) {
	out, err := s.client.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{
		Bucket: aws.String(s.bucket),
		Key:    aws.String(s.fullKey(key)),
	})
	if err != nil {
		return "", 0, fmt.Errorf("s3: create multipart upload for %s: %w", key, err)
	}
	return aws.ToString(out.UploadId), estimatePartSize(size), nil
}

func estimatePartSize(size int64) int64 {
	const targetParts = 16
	if size <= 0 {
		return s3MinPartSize
	}
	return max(size/targetParts, s3MinPartSize)
}

func (s *Session) UploadPart(ctx context.Context, key, uploadID string, partNum int, r io.Reader, size int64) (connector.PartETag, error) {
	// SigV4 signing computes a payload hash by seeking the body back to
	// start after an initial read; a plain streaming io.Reader (what the
	// caller passes — see transports/multipart, which tees the source
	// through a BLAKE3 hasher) can't do that, and fails with "request stream
	// is not seekable". Buffer this one part (already bounded by the
	// engine's chunk size, typically single-digit-to-low-hundreds of MiB —
	// see internal/engine/plan.go's minChunkSize/maxChunkSize) into a
	// bytes.Reader, which implements io.ReadSeeker, so the SDK can hash then
	// re-read it. This is the standard, documented workaround for using
	// aws-sdk-go-v2 against non-TLS S3-compatible endpoints (MinIO in dev)
	// where the SDK's other options (skip hashing, TLS + trailing checksum)
	// don't apply.
	buf, err := io.ReadAll(io.LimitReader(r, size))
	if err != nil {
		return connector.PartETag{}, fmt.Errorf("s3: buffer part %d for %s: %w", partNum, key, err)
	}
	out, err := s.client.UploadPart(ctx, &s3.UploadPartInput{
		Bucket:        aws.String(s.bucket),
		Key:           aws.String(s.fullKey(key)),
		UploadId:      aws.String(uploadID),
		PartNumber:    aws.Int32(int32(partNum)),
		Body:          bytes.NewReader(buf),
		ContentLength: aws.Int64(size),
	})
	if err != nil {
		return connector.PartETag{}, fmt.Errorf("s3: upload part %d for %s (upload %s): %w", partNum, key, uploadID, err)
	}
	return connector.PartETag{PartNumber: partNum, ETag: aws.ToString(out.ETag), Size: size}, nil
}

// ListParts is the resume-correctness anchor (see
// docs/adr/0002-dest-as-source-of-truth-resume.md): whatever it returns is
// treated as ground truth over any Postgres checkpoint row. Paginated via
// ListPartsPaginator; a single multipart upload is capped at 10,000 parts by
// S3 itself, so accumulating into a slice here (unlike Discover) is safe and
// is what the connector.MultipartResumer interface signature requires.
func (s *Session) ListParts(ctx context.Context, key, uploadID string) ([]connector.PartETag, error) {
	var out []connector.PartETag
	paginator := s3.NewListPartsPaginator(s.client, &s3.ListPartsInput{
		Bucket:   aws.String(s.bucket),
		Key:      aws.String(s.fullKey(key)),
		UploadId: aws.String(uploadID),
	})
	for paginator.HasMorePages() {
		page, err := paginator.NextPage(ctx)
		if err != nil {
			// A multipart upload that no longer exists — completed, aborted,
			// or aged out by a bucket lifecycle rule — is S3's NoSuchUpload
			// (404), which ListParts surfaces rather than an empty page.
			// Wrap it as connector.ErrNotFound so the engine's
			// reconcileMultipartItem reads "nothing to resume, restart fully"
			// instead of failing the item on a genuinely benign condition.
			// Without this, resuming a run whose upload the destination had
			// already completed or reaped was a hard error (see the note in
			// internal/engine/resume.go's reconcileMultipartItem, which
			// special-cased ErrNotFound on exactly this contract).
			if isNoSuchUploadErr(err) {
				return nil, fmt.Errorf("%w: upload %s for %s", connector.ErrNotFound, uploadID, key)
			}
			return nil, fmt.Errorf("s3: list parts for %s (upload %s): %w", key, uploadID, err)
		}
		for _, p := range page.Parts {
			out = append(out, connector.PartETag{
				PartNumber: int(aws.ToInt32(p.PartNumber)),
				ETag:       aws.ToString(p.ETag),
				Size:       aws.ToInt64(p.Size),
			})
		}
	}
	return out, nil
}

// CompleteUpload finalizes a multipart upload. Parts are sorted by
// PartNumber ascending before the call — S3 requires this order (a request
// with parts out of order fails with an InvalidPartOrder error).
func (s *Session) CompleteUpload(ctx context.Context, key, uploadID string, parts []connector.PartETag) (connector.Object, error) {
	sorted := append([]connector.PartETag(nil), parts...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].PartNumber < sorted[j].PartNumber })

	completed := make([]types.CompletedPart, len(sorted))
	for i, p := range sorted {
		completed[i] = types.CompletedPart{PartNumber: aws.Int32(int32(p.PartNumber)), ETag: aws.String(p.ETag)}
	}

	if _, err := s.client.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{
		Bucket:          aws.String(s.bucket),
		Key:             aws.String(s.fullKey(key)),
		UploadId:        aws.String(uploadID),
		MultipartUpload: &types.CompletedMultipartUpload{Parts: completed},
	}); err != nil {
		return connector.Object{}, fmt.Errorf("s3: complete multipart upload for %s (upload %s): %w", key, uploadID, err)
	}
	return s.Stat(ctx, key)
}

// AbortUpload is also the rollback surface for this connector (see
// pkg/connector/optional.go's MultipartResumer doc comment and
// docs/ENGINE.md's Rollback section).
func (s *Session) AbortUpload(ctx context.Context, key, uploadID string) error {
	if _, err := s.client.AbortMultipartUpload(ctx, &s3.AbortMultipartUploadInput{
		Bucket:   aws.String(s.bucket),
		Key:      aws.String(s.fullKey(key)),
		UploadId: aws.String(uploadID),
	}); err != nil {
		return fmt.Errorf("s3: abort multipart upload for %s (upload %s): %w", key, uploadID, err)
	}
	return nil
}

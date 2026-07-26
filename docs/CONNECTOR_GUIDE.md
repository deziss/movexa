# Adding a connector

A connector implements `pkg/connector.Connector` for one storage system (`file://`, `s3://`, ...). It is registered at import time and knows nothing about scheduling, retries, or the job queue — that's `internal/engine`'s job.

## The seam

1. Create `connectors/<scheme>/<scheme>.go`.
2. Implement the required interface:
   ```go
   type Connector interface {
       Scheme() Scheme
       Open(ctx context.Context, ep Endpoint) (Session, error)
       Capabilities() Caps
   }
   ```
   `Open` should be cheap — it establishes a session (e.g. dials SSH, builds an S3 client) but does no bulk I/O itself. `Capabilities()` tells the engine what this connector can do (`RandomRead`, `RandomWrite`, `ServerCopy`, `Multipart`, `NativeHash`, `PreservePerms`, `Snapshot`, `Locality`, `MaxParallel`) — this drives chunk sizing and the transport selector, so under-reporting a real capability (e.g. claiming no `RandomWrite` when the destination does support positional writes) only costs performance; over-reporting one you don't actually support will corrupt data. Get this right.
3. Implement `Session`: `Discover` (return a lazy `iter.Seq2[Object, error]` — never eagerly list a huge tree into a slice), `Stat`, `NewReader(ctx, key, off, length)`, `NewWriter(ctx, key, off, total, Object) (Writer, error)`, `Mkdir`.
4. Implement whichever **optional** interfaces make sense via type assertion (the same pattern rclone uses for its backends): `Deleter`, `Copier` (server-side same-backend copy — implement this whenever the provider supports it; bytes that never traverse Movexa are strictly better), `Verifier` (a cheap provider-native checksum used only as a pre-filter, never as the sole verification), `MultipartResumer` (if the backend has a real multipart/resumable-upload API — this is also your rollback surface via `AbortUpload`), `Metadataer`, `Snapshotter`.
5. Register it:
   ```go
   func init() { connector.Register(New()) }
   ```
6. Blank-import it from `internal/connreg/all.go`:
   ```go
   _ "github.com/deziss/movexa/connectors/<scheme>"
   ```
7. Add an entry to the connector matrix in `README.md` and, if it needs a specific transport, register that transport too (see below) and teach `internal/selector` a rule for when to prefer it.

## Hard rules (see AGENTS.md for the enforced version)

- **Never leak a live handle across the interface.** `NewReader`/`NewWriter` return `io.ReadCloser`/`Writer`, not `*os.File` or a raw SDK client — return **descriptors** (`connector.Object`). This is what keeps the interface serializable across gRPC when the out-of-process plugin model lands (Phase 2+); a connector that returns `*os.File` today would need a breaking rewrite later.
- **Everything is `context`-first.** Every method takes `ctx context.Context` as its first argument, even ones that don't use it yet — this is a contract commitment, not a style preference.
- **Secrets are references, never values.** An `Endpoint.Secret` is a `SecretRef` string (`"env:VAR"`, `"vault:kv/path#key"`); resolve it via `internal/secret` inside `Open`, never accept or log a literal secret.
- **`Commit` is the only place content becomes visible.** `Writer.Commit` must be atomic from the caller's point of view (rename, `CompleteMultipartUpload`, fsync-then-visible) — a reader must never observe a half-written object. `Writer.Abort` must clean up whatever `Commit` would have finalized.
- **Don't assume a full walk is affordable.** Discover must work correctly and reasonably efficiently for both a 12-file tree and a 100-million-object bucket; if your backend's native listing API paginates, `Discover`'s iterator should paginate underneath it, not buffer.

## Adding a transport instead

A transport (`transports/<name>/`) implements `pkg/transport.Transport` and moves bytes between two *already-open* connector sessions — it doesn't know what a job or a run is, only how to get bytes from A to B given a `Task`, and how to report `Progress` and durable per-chunk checkpoints via `CheckpointSink` so the engine's resume logic works regardless of which transport did the moving. Register the same way (`transport.Register` in `init()`, blank-import from `connreg/all.go`), then add a scoring rule to `internal/selector.Select` describing when this transport should win.

## Testing a new connector against MinIO (the S3 pattern to copy)

The `s3` connector's tests run unmodified against either real AWS or a local MinIO — only `Endpoint.Params["endpoint"]` and `["path_style"]` differ. If your connector can support a similarly cheap self-hosted stand-in for CI, prefer that over mocking the provider SDK; an e2e test against a real (if minimal) implementation catches far more than a hand-rolled mock ever will. See `test/e2e/local_to_s3_test.go`.

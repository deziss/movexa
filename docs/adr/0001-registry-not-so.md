# ADR 0001: Compile-time connector registry, not dynamic `.so` plugins

## Status
Accepted (Phase 1).

## Context
Movexa's positioning ("Terraform for migrations") invites comparison to Terraform's out-of-process provider model. We need a plugin architecture for source/destination connectors and transports, but Phase 1 has exactly three first-party connectors (file, sftp, s3) and a hard requirement: a single static binary (`CGO_ENABLED=0`).

## Decision
Connectors and transports register themselves at compile time via `init()` into a package-level registry (`pkg/connector.Register`, `pkg/transport.Register`), imported for side effects by `internal/connreg/all.go` — the same pattern rclone uses for its 70+ backends (`fs.Register`). We explicitly rejected Go's native `.so` plugin build mode (`buildmode=plugin`) — it's Linux-only, version-locks the plugin to the exact toolchain and dependency versions of the host binary, and is widely considered a dead end in the Go ecosystem for this reason.

We did **not** build the `hashicorp/go-plugin` (gRPC, out-of-process) model now, even though it's the eventual right answer for a real third-party plugin ecosystem, because there is no third party to build it for yet — all three Phase 1 connectors are first-party and benefit from being compiled directly into one binary (simpler ops, smaller attack surface, no IPC overhead).

## Consequences
- Every `pkg/connector` and `pkg/transport` method is deliberately `context`-first and returns descriptors (`connector.Object`) rather than live handles (`*os.File`, a raw SDK client) specifically so the same method signatures will serialize unchanged onto gRPC later — see `docs/CONNECTOR_GUIDE.md`. An architecture test asserts no connector leaks a live handle across the `pkg/connector` boundary.
- A future `connector.proto` for the go-plugin boundary must carry **control-plane messages only** (open a session, list objects, get/put ranges as streamed chunks) — never treat the whole file body as a single RPC payload. This is asserted by an architecture test today (grep for `contractsTest` in `pkg/connector`) so the constraint can't silently erode as new connectors are added.
- Adding a fourth first-party connector (Phase 2+: SMB, NFS, WebDAV, FTP, cloud backends) is "write a package implementing the frozen interface and blank-import it" — no core engine change required, which is the whole point of freezing `pkg/connector` in Phase 1 against three deliberately-different-shaped backends (POSIX-local, remote-host-stream, object-store-multipart).

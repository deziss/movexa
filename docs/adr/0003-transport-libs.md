# ADR 0003: aws-sdk-go-v2 + Postgres queue over rclone-as-library + Temporal

## Status
Accepted (Phase 1).

## Context
Movexa's positioning explicitly builds *on top of* mature transports rather than reimplementing them, and both rclone and croc are conveniently written in Go — importable as libraries rather than shelled out to. But Movexa also has a hard constraint: a single static binary (`CGO_ENABLED=0`), and rclone's full backend set is heavy (importing `rclone/backend/all` pulls in ~70+ cloud backends and, transitively, `aws-sdk-go` **v1** through its own S3 backend). Separately, the job queue needs to support multi-worker horizontal scale-out and durable resume state from day one, which invites reaching for a workflow engine like Temporal.

## Decision
**S3:** use `aws-sdk-go-v2` + `feature/s3/manager` directly, not rclone-as-library and not aws-sdk-go v1. This gives native per-part control over multipart upload/download (`InitUpload`/`UploadPart`/`ListParts`/`CompleteUpload`/`AbortUpload`) — exactly the surface `MultipartResumer` needs for resume — plus first-class MinIO support via `BaseEndpoint` + `UsePathStyle`, without importing rclone's other 69 backends we don't use in Phase 1. `minio-go/v7` is the pre-vetted fallback (a one-file swap behind `pkg/connector`) if aws-sdk-go-v2's dependency weight ever becomes a problem.

**SSH:** use `pkg/sftp` + `x/crypto/ssh` directly rather than rclone's `backend/sftp` — lighter, and gives finer control over resume/checksum behavior. The `rsync` transport shells out to the system `rsync` binary as a separate OS process (see NOTICE for the licensing reasoning) rather than linking any rsync-derived code.

**Job queue:** Postgres `FOR UPDATE SKIP LOCKED` plus a lease-heartbeat, behind a `Queue` interface, rather than Temporal. This needs zero additional infrastructure beyond the Postgres the engine already requires for resume state, and SKIP LOCKED already gives correct multi-worker claiming. Temporal is a real upgrade once the job graph gets genuinely complex (sagas, long-running human-in-the-loop approval steps — Phase 7 territory) but would be premature infrastructure for Phase 1's job shape.

`croc` (github.com/schollz/croc) is used as a library for the WAN/NAT transport (relay + PAKE), wired to a self-hosted relay container for testing.

## Consequences
- CI enforces this with two gates: `go mod why github.com/rclone/rclone` must return empty, and `go list -deps` must not show `github.com/aws/aws-sdk-go` (v1) anywhere in the dependency graph. A binary-size budget gate catches any other unexpectedly heavy addition.
- rclone remains a legitimate choice for Phase 3 cloud backends (Azure Blob, GCS, Drive, Dropbox, OneDrive) *specifically because* by then it's additive — one more connector behind the frozen `pkg/connector` interface, opted into per-backend rather than pulling in the whole `backend/all` set. That decision is deferred, not foreclosed.
- `rsync` is GPL-3.0-or-later; invoking it as an arm's-length subprocess (not linking) means it imposes no copyleft obligation on Movexa and Movexa's AGPL-3.0-or-later license imposes none back on rsync. See NOTICE.

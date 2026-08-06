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
- CI originally enforced this (Phase 1) with `go mod why github.com/rclone/rclone` returning empty and `go list -deps` never showing `github.com/aws/aws-sdk-go` (v1). Phase 3 exercised the deferral below, so the gate evolved rather than staying a flat ban — see the update.
- rclone remains a legitimate choice for Phase 3 cloud backends (Azure Blob, GCS, Drive, Dropbox, OneDrive) *specifically because* by then it's additive — one more connector behind the frozen `pkg/connector` interface, opted into per-backend rather than pulling in the whole `backend/all` set. That decision is deferred, not foreclosed.
- `rsync` is GPL-3.0-or-later; invoking it as an arm's-length subprocess (not linking) means it imposes no copyleft obligation on Movexa and Movexa's AGPL-3.0-or-later license imposes none back on rsync. See NOTICE.

## Update (Phase 3)
The Phase 3 deferral above landed: `connectors/{azureblob,gcs,drive,dropbox,onedrive}` link rclone's own backend packages directly (via connectors/rclonefs, a shared adapter — see its package doc comment), each imported by name, never through `backend/all`. The CI gate changed accordingly — from "rclone must be absent" to "`backend/all` and any rclone backend package outside the five approved ones must be absent" (`.github/workflows/ci.yml`'s banned-dependency gate) — aws-sdk-go v1 stays banned outright, unchanged. Confirmed empirically at the time of landing: `go list -deps ./...` showed none of `backend/all`'s ~75 *other* backends, no `aws-sdk-go` v1 anywhere, and the resulting binary (~48MiB) stayed well inside the 150MiB budget gate.

# Movexa Test Architecture & Organization

Movexa follows a structured, standard Go test organization pattern to ensure clear separation between fast package-level unit tests and heavy multi-service end-to-end integration tests.

## Test Directory Structure

```
movexa/
├── internal/                 # Package-level Unit Tests
│   ├── api/*_test.go         # API handler, router, and middleware unit tests
│   ├── queue/*_test.go       # Postgres and Temporal queue unit tests
│   ├── engine/*_test.go      # Pipeline, planning, resume, and repair unit tests
│   └── dedup/*_test.go       # FastCDC and BLAKE3 chunking tests
├── connectors/*/*_test.go    # Storage connector unit & emulator tests (S3, SFTP, etc.)
├── transports/*/*_test.go    # Transport mechanism unit tests (croc, rsync, stream)
└── test/                      # Centralized Integration & E2E Tests
    └── e2e/                  # End-to-End System Tests
        ├── kill9_test.go            # Crash resilience & lease fencing fault-injection tests
        └── local_to_sftp_test.go   # Multi-connector live integration tests
```

## Running Tests

### 1. Run All Package Unit Tests
```bash
go test ./internal/... ./connectors/... ./transports/... ./pkg/...
```

### 2. Run Centralized End-to-End (E2E) Tests
```bash
go test -v ./test/e2e/...
```

### 3. Run Entire Test Suite (with Race Detection)
```bash
go test -race ./...
```

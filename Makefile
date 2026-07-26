# Thin passthrough — Taskfile.yml is the source of truth. `make` is kept only
# because some CI/tooling defaults to looking for one.
.DEFAULT_GOAL := build
.PHONY: build run test test-e2e vet lint fmt tools sqlc migrate-up migrate-down stack-up stack-down ci

build:       ; task build
run:         ; task run -- $(ARGS)
test:        ; task test
test-e2e:    ; task test:e2e
vet:         ; task vet
lint:        ; task lint
fmt:         ; task fmt
tools:       ; task tools
sqlc:        ; task sqlc
migrate-up:  ; task migrate:up
migrate-down:; task migrate:down
stack-up:    ; task stack-up
stack-down:  ; task stack-down
ci:          ; task ci

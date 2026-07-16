#!/usr/bin/env bash
set -euo pipefail

gofmt -w ./cmd ./internal
go test ./internal/... ./cmd/api-lambda ./cmd/dispatcher-lambda ./cmd/worker-lambda -race
go vet ./internal/... ./cmd/api-lambda ./cmd/dispatcher-lambda ./cmd/worker-lambda

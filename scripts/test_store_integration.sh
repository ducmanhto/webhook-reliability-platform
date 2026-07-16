#!/usr/bin/env bash
set -euo pipefail

: "${DYNAMODB_ENDPOINT:=http://localhost:8000}"
export DYNAMODB_ENDPOINT
export AWS_REGION="${AWS_REGION:-us-west-2}"
export AWS_ACCESS_KEY_ID="${AWS_ACCESS_KEY_ID:-test}"
export AWS_SECRET_ACCESS_KEY="${AWS_SECRET_ACCESS_KEY:-test}"

go test -tags=integration ./internal/store -run TestDynamoStoreIntegrationFullLifecycle -count=1 -v

#!/usr/bin/env bash
set -euo pipefail

mkdir -p coverage

echo "[1/3] Unit/package coverage"
go test ./... -race -coverpkg=./... -coverprofile=coverage/unit.out
go tool cover -func=coverage/unit.out | tee coverage/unit.txt
go tool cover -html=coverage/unit.out -o coverage/unit.html

echo "[2/3] Optional DynamoDB Local integration coverage"
if docker compose ps --status running 2>/dev/null | grep -q dynamodb-local; then
  export DYNAMODB_ENDPOINT="${DYNAMODB_ENDPOINT:-http://localhost:8000}"
  export AWS_REGION="${AWS_REGION:-us-west-2}"
  export AWS_ACCESS_KEY_ID="${AWS_ACCESS_KEY_ID:-test}"
  export AWS_SECRET_ACCESS_KEY="${AWS_SECRET_ACCESS_KEY:-test}"
  go test -tags=integration ./internal/store -count=1 -coverpkg=./... -coverprofile=coverage/integration.out
  go tool cover -func=coverage/integration.out | tee coverage/integration.txt
else
  echo "DynamoDB Local is not running; integration coverage skipped."
  echo "Start it with: docker compose up -d dynamodb-local"
fi

echo "[3/3] Coverage files written under ./coverage"

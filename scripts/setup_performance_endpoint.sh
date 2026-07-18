#!/usr/bin/env bash
set -euo pipefail

require() {
  command -v "$1" >/dev/null 2>&1 || { echo "Missing required command: $1" >&2; exit 1; }
}
require curl
require jq

: "${API_BASE:?Set API_BASE to your local API or deployed API Gateway base URL}"
: "${PUBLIC_RECEIVER_BASE_URL:?Set PUBLIC_RECEIVER_BASE_URL to the receiver base URL, without /success}"

API_KEY="${PERF_API_KEY:-${SEED_API_KEY:-${API_KEY:-}}}"
: "${API_KEY:?Set PERF_API_KEY, SEED_API_KEY, or API_KEY}"
EVENT_TYPE="${PERF_EVENT_TYPE:-perf.success}"

response=$(curl -fsS -X POST "${API_BASE%/}/webhooks" \
  -H "X-API-Key: $API_KEY" \
  -H "Content-Type: application/json" \
  -d "{\"url\":\"${PUBLIC_RECEIVER_BASE_URL%/}/success\",\"eventTypes\":[\"$EVENT_TYPE\"]}")

echo "$response" | jq .
secret=$(echo "$response" | jq -er '.secret')
endpoint_id=$(echo "$response" | jq -er '.endpointId')

echo
echo "Endpoint created: $endpoint_id"
echo "Start the receiver in another terminal with:"
echo "WEBHOOK_SECRET='$secret' PORT=9999 go run ./cmd/receiver"
echo
echo "Keep exactly one enabled endpoint subscribed to '$EVENT_TYPE' for clean one-event/one-delivery measurements."

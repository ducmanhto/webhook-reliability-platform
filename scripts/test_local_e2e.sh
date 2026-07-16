#!/usr/bin/env bash
set -euo pipefail

require() {
  command -v "$1" >/dev/null 2>&1 || { echo "Missing required command: $1" >&2; exit 1; }
}
require curl
require jq
require docker
require aws

export APP_ENV=local
export AWS_REGION="${AWS_REGION:-us-west-2}"
export TABLE_NAME="${TABLE_NAME:-WebhookPlatform}"
export DYNAMODB_ENDPOINT="${DYNAMODB_ENDPOINT:-http://localhost:8000}"
export ALLOW_PRIVATE_ENDPOINTS=true
export HTTP_TIMEOUT_SECONDS=2
export MAX_ATTEMPTS=3
export API_RATE_LIMIT=100
export AWS_ACCESS_KEY_ID="${AWS_ACCESS_KEY_ID:-test}"
export AWS_SECRET_ACCESS_KEY="${AWS_SECRET_ACCESS_KEY:-test}"
export SEED_API_KEY="${SEED_API_KEY:-test_api_key}"
export SEED_CUSTOMER_ID="${SEED_CUSTOMER_ID:-cust_test}"
export API_BASE="${API_BASE:-http://127.0.0.1:8080}"

cleanup() {
  [[ -n "${API_PID:-}" ]] && kill -INT "$API_PID" 2>/dev/null || true
  [[ -n "${RECEIVER_PID:-}" ]] && kill "$RECEIVER_PID" 2>/dev/null || true
}
trap cleanup EXIT

echo "[0/8] Starting DynamoDB Local from docker-compose.yml"
docker compose up -d dynamodb-local
echo "Waiting for DynamoDB Local at $DYNAMODB_ENDPOINT ..."
for i in {1..60}; do
  if aws dynamodb list-tables \
    --endpoint-url "$DYNAMODB_ENDPOINT" \
    --region "$AWS_REGION" >/dev/null 2>&1; then
    echo "DynamoDB Local is reachable"
    break
  fi

  if [[ "$i" -eq 60 ]]; then
    echo "DynamoDB Local did not become reachable after 30 seconds" >&2
    echo "Docker container status:" >&2
    docker compose ps dynamodb-local >&2 || true
    echo "DynamoDB Local logs:" >&2
    docker compose logs --tail=100 dynamodb-local >&2 || true
    exit 1
  fi

  sleep 0.5
done

echo "[1/8] Creating local DynamoDB table if needed"
go run ./cmd/migrate || true

echo "[2/8] Seeding deterministic test customer"
go run ./cmd/seed-customer | tee /tmp/webhook-test-seed.txt

echo "[3/8] Starting local API"
go run ./cmd/local-api > /tmp/webhook-local-api.log 2>&1 &
API_PID=$!
until curl -fsS "$API_BASE/health" >/dev/null; do sleep 0.25; done

echo "[4/8] Registering success endpoint"
CREATE_WEBHOOK_RESPONSE=$(curl -fsS -X POST "$API_BASE/webhooks" \
  -H "X-API-Key: $SEED_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"url":"http://127.0.0.1:9999/success","eventTypes":["e2e.success"]}')
echo "$CREATE_WEBHOOK_RESPONSE" | jq .
SECRET=$(echo "$CREATE_WEBHOOK_RESPONSE" | jq -r .secret)

echo "[5/8] Starting receiver with generated endpoint secret"
WEBHOOK_SECRET="$SECRET" PORT=9999 go run ./cmd/receiver > /tmp/webhook-receiver.log 2>&1 &
RECEIVER_PID=$!
sleep 1

echo "[6/8] Creating event and waiting for successful delivery"
EVENT_RESPONSE=$(curl -fsS -X POST "$API_BASE/events" \
  -H "X-API-Key: $SEED_API_KEY" \
  -H "Idempotency-Key: local-success-$(date +%s)" \
  -H "Content-Type: application/json" \
  -d '{"type":"e2e.success","payload":{"orderId":"ord_local_success"}}')
echo "$EVENT_RESPONSE" | jq .
EVENT_ID=$(echo "$EVENT_RESPONSE" | jq -r .eventId)

echo "[7/8] Polling delivery list"
for _ in {1..40}; do
  DELIVERIES=$(curl -fsS -H "X-API-Key: $SEED_API_KEY" "$API_BASE/events/$EVENT_ID/deliveries")
  STATUS=$(echo "$DELIVERIES" | jq -r '.deliveries[0].status // empty')
  if [[ "$STATUS" == "SUCCEEDED" ]]; then
    echo "$DELIVERIES" | jq .
    DELIVERY_ID=$(echo "$DELIVERIES" | jq -r '.deliveries[0].deliveryId')
    echo "[8/8] Fetching delivery detail"
    curl -fsS -H "X-API-Key: $SEED_API_KEY" "$API_BASE/deliveries/$DELIVERY_ID" | jq .
    echo "Local success path passed."
    exit 0
  fi
  sleep 0.5
done

echo "Timed out waiting for delivery success" >&2
echo "Local API log:" >&2; tail -100 /tmp/webhook-local-api.log >&2 || true
echo "Receiver log:" >&2; tail -100 /tmp/webhook-receiver.log >&2 || true
exit 1

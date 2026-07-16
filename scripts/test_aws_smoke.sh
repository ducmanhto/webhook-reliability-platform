#!/usr/bin/env bash
set -euo pipefail

require() {
  command -v "$1" >/dev/null 2>&1 || { echo "Missing required command: $1" >&2; exit 1; }
}
require curl
require jq
require aws

: "${API_BASE:?Set API_BASE to the deployed API Gateway base URL, for example https://abc.execute-api.us-west-2.amazonaws.com/prod}"
: "${PUBLIC_RECEIVER_BASE_URL:?Set PUBLIC_RECEIVER_BASE_URL to a public HTTPS URL that forwards to cmd/receiver, for example https://your-tunnel.example}"
: "${TABLE_NAME:?Set TABLE_NAME to the deployed table name}"

export APP_ENV=aws
export AWS_REGION="${AWS_REGION:-us-west-2}"
export SEED_API_KEY="${SEED_API_KEY:-test_api_key}"
export SEED_CUSTOMER_ID="${SEED_CUSTOMER_ID:-cust_smoke}"

echo "[1/6] Seed a test customer in the deployed DynamoDB table"
go run ./cmd/seed-customer | tee /tmp/webhook-aws-seed.txt

echo "[2/6] Register a webhook endpoint that points to your public receiver"
CREATE_WEBHOOK_RESPONSE=$(curl -fsS -X POST "$API_BASE/webhooks" \
  -H "X-API-Key: $SEED_API_KEY" \
  -H "Content-Type: application/json" \
  -d "{\"url\":\"$PUBLIC_RECEIVER_BASE_URL/success\",\"eventTypes\":[\"aws.success\"]}")
echo "$CREATE_WEBHOOK_RESPONSE" | jq .
SECRET=$(echo "$CREATE_WEBHOOK_RESPONSE" | jq -r .secret)

echo "[3/6] Start or restart cmd/receiver locally behind your public tunnel with this secret:"
echo "WEBHOOK_SECRET=$SECRET PORT=9999 go run ./cmd/receiver"
echo "Press Enter after the receiver is reachable at $PUBLIC_RECEIVER_BASE_URL/success"
read -r _

echo "[4/6] Create an event"
EVENT_RESPONSE=$(curl -fsS -X POST "$API_BASE/events" \
  -H "X-API-Key: $SEED_API_KEY" \
  -H "Idempotency-Key: aws-success-$(date +%s)" \
  -H "Content-Type: application/json" \
  -d '{"type":"aws.success","payload":{"orderId":"ord_aws_success"}}')
echo "$EVENT_RESPONSE" | jq .
EVENT_ID=$(echo "$EVENT_RESPONSE" | jq -r .eventId)

echo "[5/6] Poll delivery status until the worker Lambda records success"
for _ in {1..80}; do
  DELIVERIES=$(curl -fsS -H "X-API-Key: $SEED_API_KEY" "$API_BASE/events/$EVENT_ID/deliveries")
  STATUS=$(echo "$DELIVERIES" | jq -r '.deliveries[0].status // .deliveries[0].Status // empty')
  if [[ "$STATUS" == "SUCCEEDED" ]]; then
    echo "$DELIVERIES" | jq .
    DELIVERY_ID=$(echo "$DELIVERIES" | jq -r '.deliveries[0].deliveryId // .deliveries[0].DeliveryID')
    echo "[6/6] Fetching delivery detail"
    curl -fsS -H "X-API-Key: $SEED_API_KEY" "$API_BASE/deliveries/$DELIVERY_ID" | jq .
    echo "AWS smoke test passed."
    exit 0
  fi
  echo "status=$STATUS; waiting..."
  sleep 3
done

echo "Timed out waiting for AWS delivery success. Check CloudWatch logs for the API, dispatcher, and worker Lambdas." >&2
exit 1

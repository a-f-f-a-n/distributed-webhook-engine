#!/bin/bash
set -euo pipefail

BASE_URL="${BASE_URL:-http://localhost:8080}"
MANAGEMENT_URL="${MANAGEMENT_URL:-http://localhost:8081}"
API_KEY="${API_KEY:-dev-api-key}"
TARGET_URL="${TARGET_URL:-https://httpbin.org/post}"

echo "1. Checking health..."
curl -sf "$MANAGEMENT_URL/actuator/health" | jq .

echo "2. Registering webhook endpoint..."
EP_JSON=$(curl -sf -X POST "$BASE_URL/api/v1/endpoints" \
  -H "Content-Type: application/json" \
  -H "X-Api-Key: $API_KEY" \
  -d "{\"targetUrl\":\"$TARGET_URL\",\"signingSecret\":\"whsec_demo_secret_123\",\"maxRequestsPerSecond\":10,\"burstCapacity\":20}")
echo "$EP_JSON" | jq .
EP_ID=$(echo "$EP_JSON" | jq -r '.id')

IDEM_KEY="${IDEM_KEY:-demo-key-$(date +%s)-$$}"
echo "3. Dispatching signed webhook with Idempotency-Key ($IDEM_KEY)..."
EV_JSON=$(curl -sf -X POST "$BASE_URL/api/v1/webhooks/dispatch" \
  -H "Content-Type: application/json" \
  -H "X-Api-Key: $API_KEY" \
  -H "Idempotency-Key: $IDEM_KEY" \
  -d "{\"endpointId\":\"$EP_ID\",\"eventType\":\"invoice.paid\",\"payload\":\"{\\\"amount\\\":4200}\"}")
echo "$EV_JSON" | jq .
EV_ID=$(echo "$EV_JSON" | jq -r '.eventId')

sleep 2
echo "4. Checking delivery status and attempts..."
curl -sf "$BASE_URL/api/v1/webhooks/$EV_ID" -H "X-Api-Key: $API_KEY" | jq .
curl -sf "$BASE_URL/api/v1/webhooks/$EV_ID/attempts" -H "X-Api-Key: $API_KEY" | jq .

echo "5. Checking Prometheus / Micrometer metrics..."
curl -sf "$MANAGEMENT_URL/actuator/metrics/webhook.delivery.success" | jq .

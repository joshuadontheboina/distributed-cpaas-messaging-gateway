#!/usr/bin/env bash
set -euo pipefail
BASE_URL="${BASE_URL:-http://localhost:8080}"
KEY="smoke-$(date +%s)"
RESPONSE=$(curl -fsS -X POST "$BASE_URL/v1/messages" -H 'Content-Type: application/json' -H "Idempotency-Key: $KEY" -d '{"channel":"sms","recipient":"+919876543210","body":"smoke test"}')
ID=$(python3 -c 'import json,sys; print(json.load(sys.stdin)["id"])' <<< "$RESPONSE")
echo "Submitted message: $ID"
for i in $(seq 1 30); do
  STATUS=$(curl -fsS "$BASE_URL/v1/messages/$ID" | python3 -c 'import json,sys; print(json.load(sys.stdin)["status"])')
  echo "status=$STATUS"
  [[ "$STATUS" == "sent" ]] && exit 0
  sleep 1
done
echo "Message did not reach sent state" >&2
exit 1

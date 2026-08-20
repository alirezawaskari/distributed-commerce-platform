#!/usr/bin/env bash
# Shared helpers for the failure-simulation scripts in this directory.
# Every script assumes the stack is already up: `docker compose up -d`.
set -euo pipefail

GATEWAY_URL="${GATEWAY_URL:-http://localhost:8080}"
ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"

log() { printf '\n\033[1;36m>> %s\033[0m\n' "$1"; }
ok()  { printf '\033[1;32m   ✓ %s\033[0m\n' "$1"; }
info(){ printf '   %s\n' "$1"; }

compose() { (cd "$ROOT_DIR" && docker compose "$@"); }

create_user() {
  curl -s -X POST "$GATEWAY_URL/api/v1/users" \
    -H 'Content-Type: application/json' \
    -d "{\"email\":\"chaos-$(date +%s%N)@example.com\",\"full_name\":\"Chaos Test\"}" \
    | python3 -c 'import json,sys;print(json.load(sys.stdin)["id"])'
}

create_order() {
  local user_id="$1"
  curl -s -o /tmp/chaos_order_response.json -w '%{http_code}' -X POST "$GATEWAY_URL/api/v1/orders" \
    -H 'Content-Type: application/json' \
    -H "Idempotency-Key: chaos-$(date +%s%N)" \
    -d "{\"user_id\":\"$user_id\",\"items\":[{\"sku\":\"CHAOS\",\"quantity\":1,\"price\":9.99}]}"
}

order_status() {
  curl -s "$GATEWAY_URL/api/v1/orders/$1" | python3 -c 'import json,sys;print(json.load(sys.stdin).get("status","?"))'
}

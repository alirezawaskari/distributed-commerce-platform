#!/usr/bin/env bash
# Simulates: RabbitMQ redelivers a message that was already fully processed
# -- the single most common real failure mode in an at-least-once system
# (consumer crashes after committing work but before acking, broker
# redelivers to another consumer or the same one after reconnect).
#
# Expected behavior (see docs/failure-scenarios.md):
#   - payment-service must charge the "customer" exactly once even though
#     the message arrives twice with an identical message_id.
#   - The second delivery is detected by the idempotency store (the
#     INSERT ... ON CONFLICT DO NOTHING claim on processed_messages fails to
#     claim a new row) and short-circuited before Simulator.Charge runs
#     again -- visible as idempotent_duplicate_total incrementing.
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

MESSAGE_ID="chaos-dup-$(date +%s%N)"
ORDER_ID="00000000-0000-4000-8000-$(date +%s%N | tail -c 13)"
USER_ID=$(create_user)

log "Publishing the same order.created message twice with identical message_id=$MESSAGE_ID"

PAYLOAD=$(python3 -c "import json;print(json.dumps({'order_id':'$ORDER_ID','user_id':'$USER_ID','total_amount':42.0}))")

BEFORE=$(curl -s http://localhost:8083/metrics | { grep '^idempotent_duplicate_total' || true; } | awk '{s+=$2} END {print s+0}')
info "idempotent_duplicate_total before: $BEFORE"

for i in 1 2; do
  compose exec -T rabbitmq rabbitmqadmin \
    -u platform -p platform \
    publish exchange=events routing_key=order.created \
    payload="$PAYLOAD" \
    properties="{\"message_id\":\"$MESSAGE_ID\",\"headers\":{\"message_id\":\"$MESSAGE_ID\",\"correlation_id\":\"chaos-dup-test\"}}" \
    > /dev/null
  info "published delivery $i"
done

sleep 3
AFTER=$(curl -s http://localhost:8083/metrics | { grep '^idempotent_duplicate_total' || true; } | awk '{s+=$2} END {print s+0}')
info "idempotent_duplicate_total after: $AFTER (expect > before -- the redelivery was detected and skipped)"

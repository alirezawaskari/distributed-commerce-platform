#!/usr/bin/env bash
# Simulates: RabbitMQ becomes unreachable while orders are still being created.
#
# Expected behavior (see docs/failure-scenarios.md):
#   - Order creation KEEPS WORKING: the order + outbox row commit in one
#     Postgres transaction that has nothing to do with RabbitMQ being up.
#     This is the entire point of the transactional outbox pattern.
#   - The outbox poller's publish attempts fail and are logged, but rows
#     stay unpublished (published_at IS NULL) -- nothing is lost.
#   - Once RabbitMQ comes back, the connection manager's watch() goroutine
#     reconnects and the outbox poller resumes publishing within one tick.
#   - Consumers (payment-service, event-processor, ...) are resubscribing
#     with their own exponential backoff (0.5s, 1s, 2s, ... capped at 10s)
#     in parallel, since a dropped AMQP channel silently ends a naive
#     consume loop -- ours retries instead. Depending on where in that
#     backoff window the reconnect lands, this can take up to ~30-60s to
#     fully settle, which is the visible eventual-consistency window this
#     failure created. A burst of "old" events all arriving at once is the
#     expected symptom once every consumer is back.
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

USER_ID=$(create_user)
info "created test user $USER_ID"

log "Stopping rabbitmq"
compose stop rabbitmq
sleep 3

log "Creating orders while rabbitmq is down (should still succeed)"
ORDER_IDS=()
for i in 1 2 3; do
  CODE=$(create_order "$USER_ID")
  ORDER_ID=$(python3 -c 'import json;print(json.load(open("/tmp/chaos_order_response.json"))["id"])' 2>/dev/null || echo "")
  info "order $i: HTTP $CODE, id=$ORDER_ID"
  [ -n "$ORDER_ID" ] && ORDER_IDS+=("$ORDER_ID")
done

log "Order status while broker is down (expect: pending_payment, stuck)"
for id in "${ORDER_IDS[@]}"; do
  info "$id -> $(order_status "$id")"
done

log "Restarting rabbitmq"
compose start rabbitmq

log "Waiting for consumers to resubscribe and drain the backlog (up to ~60s)"
for i in $(seq 1 12); do
  sleep 5
  ALL_SETTLED=true
  for id in "${ORDER_IDS[@]}"; do
    [ "$(order_status "$id")" = "pending_payment" ] && ALL_SETTLED=false
  done
  info "after ${i}0s worth of checks..."
  for id in "${ORDER_IDS[@]}"; do
    info "  $id -> $(order_status "$id")"
  done
  [ "$ALL_SETTLED" = true ] && { ok "all orders settled"; break; }
done

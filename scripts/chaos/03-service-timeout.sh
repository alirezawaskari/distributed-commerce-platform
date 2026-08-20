#!/usr/bin/env bash
# Simulates: user-service stops responding (frozen process, not crashed --
# `docker compose pause` sends SIGSTOP so the container doesn't even get to
# close its sockets, the worst case for a caller: connections look alive but
# nothing ever answers).
#
# Expected behavior (see docs/failure-scenarios.md):
#   - order-service's gRPC calls to user-service hit their 2s per-attempt
#     timeout, retry a couple of times (visible in order-service logs and
#     the retry_attempts_total metric), then fail.
#   - After enough consecutive failures the circuit breaker
#     "user-service.GetUser" trips to open (circuit_breaker_state metric
#     goes to 2) and subsequent requests fail immediately without waiting
#     out the timeout again -- this is the whole point of the breaker.
#   - POST /orders never hangs indefinitely, but notice which timeout wins:
#     the gateway's own BACKEND_TIMEOUT (5s, deploy/docker-compose.yml) is
#     shorter than order-service's internal GetUser budget (up to ~6s across
#     retries), so under this failure the *gateway* cuts the request first
#     and returns 502, before order-service's own 503 logic ever fires. Two
#     independent timeout layers exist on purpose (ADR-0004); this is the
#     visible consequence of them being set to different budgets.
#   - The breaker's open-state Timeout is 15s (pkg/resilience/breaker.go)
#     before it allows a half-open probe, so recovery isn't instant even
#     after user-service is unpaused.
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

USER_ID=$(create_user)
info "created test user $USER_ID"

log "Pausing user-service (SIGSTOP -- simulates a hung, unresponsive process)"
compose pause user-service

log "Issuing order requests against a frozen dependency"
for i in 1 2 3 4 5; do
  START=$(date +%s%N)
  CODE=$(create_order "$USER_ID")
  END=$(date +%s%N)
  MS=$(( (END - START) / 1000000 ))
  info "attempt $i: HTTP $CODE in ${MS}ms"
done

log "Circuit breaker state for user-service.GetUser (2 = open)"
curl -s http://localhost:8082/metrics | grep '^circuit_breaker_state' || true

log "Unpausing user-service"
compose unpause user-service

log "Waiting out the breaker's 15s open-state timeout before it allows a probe"
sleep 20

log "Circuit breaker state after recovery (probing half-open -> closed)"
curl -s http://localhost:8082/metrics | grep '^circuit_breaker_state' || true

log "Confirming order creation works again"
CODE=$(create_order "$USER_ID")
info "POST /orders: $CODE (expect 201)"

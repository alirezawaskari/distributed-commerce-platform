#!/usr/bin/env bash
# Simulates: PostgreSQL becomes unreachable mid-traffic.
#
# Expected behavior (see docs/failure-scenarios.md):
#   - order-service's readiness probe flips to 503 within one health-check
#     interval, so the gateway/load balancer stops routing to it.
#   - In-flight POST /orders requests fail fast, but via a path worth
#     noticing: this compose stack shares one Postgres instance across all
#     five databases, so user-service can't serve the GetUser gRPC lookup
#     either. order-service's own CreateWithOutbox transaction never even
#     gets attempted -- the request already failed 422/503 at user
#     validation. A single shared Postgres instance is a deliberate
#     simplification for local dev (see ADR-0005); in a real deployment
#     each service's database fails independently.
#   - No partial writes: CreateWithOutbox is one transaction, so on days
#     when only order-service's own DB is down, an outage mid-write can
#     never leave an order without its outbox event.
#   - Once postgres comes back, the pool reconnects on its own (pgxpool
#     handles this) and traffic resumes with no restart needed.
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

log "Baseline: confirm order-service is healthy"
curl -s -o /dev/null -w '   readiness: %{http_code}\n' http://localhost:8082/healthz/ready

USER_ID=$(create_user)
info "created test user $USER_ID"

log "Stopping postgres"
compose stop postgres
sleep 3

log "order-service readiness while postgres is down"
CODE=$(curl -s -o /dev/null -w '%{http_code}' http://localhost:8082/healthz/ready)
info "readiness: $CODE (expect 503)"

log "Attempting to create an order while postgres is down"
CODE=$(create_order "$USER_ID")
info "POST /orders: $CODE (expect 503 -- fails fast via user validation, not stuck)"
cat /tmp/chaos_order_response.json; echo

log "Restarting postgres"
compose start postgres
sleep 8

log "order-service readiness after recovery"
for i in $(seq 1 10); do
  CODE=$(curl -s -o /dev/null -w '%{http_code}' http://localhost:8082/healthz/ready)
  if [ "$CODE" = "200" ]; then ok "readiness: 200 (recovered after ${i}s)"; break; fi
  sleep 1
done

log "Confirming order creation works again"
CODE=$(create_order "$USER_ID")
info "POST /orders: $CODE (expect 201)"

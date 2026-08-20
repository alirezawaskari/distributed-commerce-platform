# Failure scenarios: what actually happens

This documents behavior *observed by actually running* the scripts in
`scripts/chaos/` against this stack, not just intended behavior. Run any
of them yourself against a `docker compose up -d` stack:

```bash
bash scripts/chaos/01-database-unavailable.sh
bash scripts/chaos/02-rabbitmq-unavailable.sh
bash scripts/chaos/03-service-timeout.sh
bash scripts/chaos/04-duplicate-message.sh
```

---

## 1. Database unavailable (`01-database-unavailable.sh`)

**What it does:** stops the shared `postgres` container mid-traffic, then
restarts it.

**Observed:**
- order-service's `/healthz/ready` flips `200 -> 503` immediately (the
  readiness handler actively pings Postgres, see `pkg/health`).
- `POST /orders` returns **503**, not a hang and not a 500. The reason is
  worth noting explicitly: because this stack shares one Postgres instance
  across all five databases (ADR-0005), user-service's gRPC `GetUser` call
  fails too -- and that call happens *before* order-service ever attempts
  its own `CreateWithOutbox` transaction. The request fails at user
  validation, wrapped as `ErrUserUnavailable` -> 503, without ever reaching
  order-service's own database code. In a topology with independent
  Postgres instances per service, a pure order-service DB outage would
  surface differently (order-service's own write fails, likely a 500).
- Once Postgres restarts, order-service's readiness recovers within ~1
  second (pgxpool's own reconnect logic, no application code involved,
  no service restart needed) and order creation immediately succeeds
  again.
- **No partial writes at any point**: `CreateWithOutbox` is one
  transaction, so there is no code path where an order exists without its
  outbox row, regardless of when in the outage a request happened to land.

## 2. RabbitMQ unavailable (`02-rabbitmq-unavailable.sh`)

**What it does:** stops `rabbitmq` while creating three orders, then
restarts it and watches the orders settle.

**Observed:**
- Order creation **keeps working** (`201`) the entire time RabbitMQ is
  down -- this is the transactional outbox (ADR-0002) doing exactly its
  job. `GET /orders/{id}` shows `pending_payment` for all three,
  indefinitely, while the broker is down: the outbox rows are committed but
  their `published_at` stays `NULL`.
- Initially, this surfaced a real bug worth documenting because it's a
  common one: RabbitMQ's own Go client (`amqp091-go`) closes a consumer's
  delivery channel when the underlying connection drops. A naive consume
  loop (`for d := range deliveries`) simply *exits* at that point and never
  resumes, even after the connection reconnects -- messages pile up in the
  queue with **zero attached consumers**, invisible until someone thinks to
  check `rabbitmqctl list_queues ... consumers`. This was caught by running
  this exact script during development, not by code review. The fix (in
  `pkg/rabbitmq/consumer.go`) wraps consumption in an outer loop that
  resubscribes with its own exponential backoff (0.5s, 1s, 2s, 4s, 8s,
  capped ~10s) whenever the channel dies, distinct from ctx cancellation
  which is the only thing that actually stops it.
- With that fix, full recovery is observed empirically at **~60 seconds**
  after `rabbitmq` restarts: the connection-level reconnect
  (`pkg/rabbitmq/connection.go`) happens in a few seconds, but each
  consumer's *own* backoff timer (started independently, at the moment its
  channel died) has to elapse before it retries `ch.Consume` again. Once
  resubscribed, the backlog drains in well under a second. All three test
  orders reliably end up `confirmed` or `cancelled` (never stuck) by that
  point.
- **Takeaway**: "the connection reconnects" and "consumption resumes" are
  not the same guarantee, and treating them as the same thing is exactly
  the kind of bug this kind of failure drill exists to catch.

## 3. Service timeout / frozen dependency (`03-service-timeout.sh`)

**What it does:** sends `SIGSTOP` to `user-service` via `docker compose
pause` (worse than a crash -- the process doesn't even get to close its
sockets) and issues five order-creation requests against it, then unpauses.

**Observed, in one representative run:**
```
attempt 1: HTTP 502 in 5014ms
attempt 2: HTTP 503 in    19ms
attempt 3: HTTP 503 in     7ms
attempt 4: HTTP 503 in     8ms
attempt 5: HTTP 503 in     8ms
```
- **Attempt 1** pays the full cost: the gateway's own `BACKEND_TIMEOUT`
  (5s) is *shorter* than order-service's internal GetUser retry budget
  (2s x 3 attempts = up to 6s), so the gateway's proxy times out and
  returns 502 first, before order-service's own 503 logic would have
  fired. Two independently-configured timeout layers exist on purpose
  (ADR-0004); this is the direct, visible consequence of them not being
  tuned to match, documented rather than treated as a bug.
- **Attempts 2-5** return in single-digit milliseconds: the
  `user-service.GetUser` circuit breaker (exposed as the
  `circuit_breaker_state` Prometheus metric on order-service, value `2` =
  open) is now open and fails fast without attempting the call at all --
  the entire point of the breaker.
- After `docker compose unpause user-service`, the breaker's open-state
  `Timeout` (15s, `pkg/resilience/breaker.go`) has to elapse before it
  allows a half-open probe. Waiting that out, the next request succeeds
  (`201`) and the breaker closes again automatically -- no restart, no
  manual intervention.

## 4. Duplicate message delivery (`04-duplicate-message.sh`)

**What it does:** publishes the *same* `order.created` message (identical
`message_id`) directly to the `events` exchange twice in a row, bypassing
order-service entirely, to isolate consumer-side dedup from anything
upstream.

**Observed:**
```
idempotent_duplicate_total before: 0
published delivery 1
published delivery 2
idempotent_duplicate_total after: 1
```
- payment-service processes the first delivery normally. The second is
  caught by the `processed_messages` claim (ADR-0006) before
  `Simulator.Charge` is even invoked a second time, incrementing
  `idempotent_duplicate_total` and acking without reprocessing.
- **A caution from actually running this repeatedly during development**:
  a test payload with a deliberately-invalid `order_id` (`"x"`, not a UUID)
  fails Postgres's UUID column check on *every* delivery attempt -- and
  because that's an infrastructure-shaped error (not `resilience.Permanent`),
  it retries through the full DLQ pipeline (5 attempts x 5s TTL) exactly as
  designed. Publishing a few such messages by hand while poking at the
  system produced a queue backlog in the thousands within a couple of
  minutes, because *every* redelivery cycle of *every* poison message
  looks identical and none of them succeed. The dead-letter mechanism
  bounded it correctly (every message terminates in `.dlq` after 5
  attempts, nothing loops forever) and it did fully drain on its own -- but
  it's a concrete illustration of why malformed-input validation at the
  producer side, or at minimum realistic test payloads, matters even when
  the consumer-side safety net is working exactly as intended.

---

## Summary table

| Failure | Order creation during outage | Recovery | Key mechanism |
|---|---|---|---|
| Postgres down | Fails (503) -- fails fast via shared-instance user validation | ~1s after restart, automatic | pgxpool auto-reconnect |
| RabbitMQ down | **Keeps working** (201) | ~60s after restart (consumer resubscribe backoff) | Transactional outbox + resubscribing consumer |
| Downstream service frozen | Fails (502 then 503), bounded, never hangs | ~15s after unpause (breaker Timeout) | Timeout + retry + circuit breaker |
| Duplicate message | N/A (consumer-side) | Immediate -- no reprocessing | Postgres dedup claim in the write transaction |

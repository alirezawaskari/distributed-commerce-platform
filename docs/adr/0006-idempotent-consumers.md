# ADR-0006: Postgres-backed idempotency claim, not broker-level dedup

## Status
Accepted

## Context
RabbitMQ guarantees at-least-once delivery, not exactly-once. A consumer
that acks late, crashes after committing its side effect but before acking,
or reconnects after a broker restart will see the same message again.
Every consumer that has a side effect (charging a "payment," recording a
notification, advancing a saga) must therefore tolerate processing the same
message twice without duplicating the effect.

RabbitMQ has no built-in exactly-once or dedup primitive strong enough to
rely on alone (`publisher confirms` guarantee the message reached the
broker, not that a consumer processes it once).

## Decision
Every side-effecting consumer claims the message's `message_id` in a
`processed_messages` table (`message_id PRIMARY KEY`) inside the *same
database transaction* as its business-logic write, via
`pkg/idempotency.Store.WithinTx`. The claim is an
`INSERT ... ON CONFLICT (message_id) DO NOTHING`; if it affects zero rows,
the message was already processed and the handler's business logic is
skipped entirely (`idempotency.ErrAlreadyProcessed`), then the message is
still acked so it doesn't loop forever.

Because the claim and the effect commit atomically, there is no window
where a crash can leave "claimed but effect not applied" or "effect applied
but not claimed" -- both would break the guarantee in different ways (the
first loses the message forever, the second permits a duplicate).

`scripts/chaos/04-duplicate-message.sh` publishes the literal same message
(identical `message_id`) twice directly against the running broker and
verifies via the `idempotent_duplicate_total` metric that the second
delivery is detected and short-circuited.

## Consequences
- Every consumer's table set grows by one small table
  (`processed_messages`), and every handler is structured as "claim, then
  do the work, in one transaction" rather than "do the work, then maybe
  remember it happened."
- Handlers whose side effect isn't a database write (payment-service's
  simulated gateway `Charge` call) still get protection: the claim gates
  whether `Charge` is even *attempted* a second time, not just whether its
  result is recorded twice.
- `processed_messages` grows unboundedly over the system's lifetime; a real
  deployment would need a retention job (e.g. delete rows older than the
  broker's maximum plausible redelivery window). Not implemented here --
  called out explicitly as a known gap rather than left silent.
- This only protects against duplicates *within* the scope of one
  `(consumer, message_id)` pair. It does not protect against a producer
  emitting two *different* `message_id`s for what is logically the same
  business event (e.g. a client double-clicking "place order" without an
  Idempotency-Key) -- that's a separate concern, handled at the API layer
  by order-service's `Idempotency-Key` header support, not by this
  mechanism.

## Alternatives considered
- **RabbitMQ consumer-side dedup plugins / message TTL tricks.** Rejected:
  adds broker-side complexity and doesn't provide the atomicity-with-the-
  business-write guarantee that makes this actually safe under a crash.
- **Idempotent-by-construction handlers** (e.g. `UPSERT` everywhere,
  no dedup table). Works for payment-service's own `payments` table
  (`ON CONFLICT (order_id) DO NOTHING`, present as defense in depth) but
  doesn't generalize to handlers whose effect is calling an external system
  (the simulated gateway) that has no natural idempotency key of its own.

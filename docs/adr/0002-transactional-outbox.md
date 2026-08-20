# ADR-0002: Transactional outbox for order-service, direct publish elsewhere

## Status
Accepted

## Context
When a service both writes to its own database and publishes an event
about that write, there is no atomic way to do both against two different
systems (Postgres and RabbitMQ). Publish-then-commit risks a downstream
consumer acting on an order that then fails to commit. Commit-then-publish
(the more common choice, and what user-service does) risks committing the
write and then failing to publish -- the "dual write" problem -- if the
process crashes or RabbitMQ is unreachable in the gap between the two
calls.

For a welcome-email trigger (`user.created`), a dropped event is a minor,
recoverable inconvenience. For `order.created` -- the event that triggers
payment processing -- a dropped event means a customer's order silently
never gets charged or fulfilled, with no record that anything went wrong.
That asymmetry is the reason this decision is per-service, not
platform-wide.

## Decision
order-service uses the transactional outbox pattern: `CreateWithOutbox`
(`services/order-service/internal/repository/postgres.go`) inserts the
order row and an `outbox_events` row in one Postgres transaction. A
background poller (`internal/outbox/poller.go`) ticks every 500ms, reads
unpublished rows, publishes them to RabbitMQ, and marks them published --
retrying indefinitely on individual publish failures rather than losing the
row.

user-service, payment-service, event-processor, and order-service's own
saga-command handlers all publish directly after their write commits,
accepting the small dual-write window as a deliberate simplification for
events whose loss is tolerable or where the source event they're reacting
to will itself be redelivered by the broker if the reaction is lost.

## Consequences
- `order.created` cannot be silently lost: it is durable the instant the
  order transaction commits, independent of RabbitMQ's availability at that
  moment. `scripts/chaos/02-rabbitmq-unavailable.sh` demonstrates this
  directly -- orders keep getting created (HTTP 201) while RabbitMQ is
  down, and drain into the broker once it's back.
- This introduces a small, bounded eventual-consistency window (up to the
  poller's 500ms tick, plus publish latency) between "order committed" and
  "order.created visible to consumers" -- even when RabbitMQ is healthy.
  `GET /orders/{id}` immediately after `POST /orders` will reliably show
  `pending_payment`.
- The outbox table needs its own hygiene (an index on unpublished rows is
  present; a real deployment would also want a retention/archival job for
  published rows, which this project does not implement).
- Every other publish-after-commit in the system inherits a real, if small,
  risk of losing an event on a crash between commit and publish. This is an
  accepted trade-off, not an oversight -- extending the outbox pattern
  everywhere was judged not worth the added complexity for events with a
  low cost of loss.

## Alternatives considered
- **Change Data Capture (Debezium reading Postgres WAL) instead of a
  poller.** More robust (no polling delay, no missed-row edge cases) but a
  significant operational addition (Kafka Connect or a CDC pipeline) that
  would dominate the footprint of a project meant to demonstrate
  application-level patterns, not a full CDC platform.
- **Outbox everywhere.** Considered and rejected per-service as described
  above; the cost (extra table, extra poller, extra failure mode) isn't
  justified for a welcome email.

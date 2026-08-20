# ADR-0001: Asynchronous messaging as the default, synchronous calls as the exception

## Status
Accepted

## Context
Six services need to coordinate an order-fulfillment workflow that spans
user validation, order creation, payment processing, saga orchestration,
and notification. The obvious naive design -- order-service calls
payment-service calls notification-service, all synchronously over
HTTP/gRPC -- couples every service's availability to every other service's
availability, and couples their latencies additively. If payment-service is
slow, order creation is slow. If notification-service is down, order
creation fails, which makes no sense: a failed welcome email has nothing to
do with whether an order should be accepted.

## Decision
Default to asynchronous communication over RabbitMQ for anything that is a
*fact about something that already happened* (an order was created, a
payment succeeded). Reserve synchronous calls (here, exactly one: order
-> user-service over gRPC) for cases where the caller needs an
authoritative answer *before* it can safely proceed, and where that answer
can be produced quickly.

Concretely:
- order-service publishes `order.created` via a transactional outbox after
  committing the order -- it does not wait for payment-service.
- payment-service, event-processor, notification-service, and order-service
  (for saga commands) all communicate exclusively by publishing and
  consuming events/commands on a topic exchange.
- order-service calls user-service synchronously, but only for the one
  question ("does this user exist and are they active") that must be
  answered before an order transaction is worth opening at all, and that
  call is wrapped in timeout + retry + circuit breaker (ADR-0004) so a
  struggling user-service degrades order-service gracefully rather than
  taking it down.

## Consequences
- Order creation's availability depends only on Postgres and RabbitMQ being
  reachable (plus the one gRPC call), not on payment/notification/saga
  services being up. A payment-service outage means orders pile up
  `pending_payment` instead of failing outright -- see ADR-0002.
- The system is eventually, not immediately, consistent: `GET /orders/{id}`
  right after creation will show `pending_payment` for anywhere from
  milliseconds to (under a RabbitMQ outage) minutes. Every client-facing
  surface that reads order state must be written with this in mind; there
  is no synchronous "and now it's done" signal to poll instead of.
- We accept the operational cost of running RabbitMQ (dead-letter topology,
  monitoring queue depth, chaos-testing broker outages -- see
  `scripts/chaos/`) in exchange for that decoupling.

## Alternatives considered
- **All-synchronous (HTTP/gRPC chain).** Rejected: cascading failure risk,
  and makes "accept the order" latency equal to the sum of every downstream
  service's latency, including ones (notifications) that have no business
  being on that critical path.
- **Synchronous request/reply over RabbitMQ (RPC pattern).** Rejected for
  the same reason as all-synchronous: it reintroduces tight coupling, just
  over a different transport.

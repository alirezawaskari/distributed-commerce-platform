# ADR-0003: Orchestrated saga (event-processor) over pure choreography

## Status
Accepted

## Context
An order needs to be confirmed if payment succeeds and cancelled
(compensated) if it doesn't. There are two standard ways to implement this
kind of saga:

- **Choreography**: payment-service publishes `payment.succeeded` /
  `payment.failed`, and order-service subscribes to both directly and
  decides for itself what to do.
- **Orchestration**: a dedicated coordinator subscribes to the outcome
  events and issues explicit commands back to the participants.

## Decision
Use orchestration, with event-processor as the coordinator. payment-service
knows nothing about order-service's state machine -- it reacts to
`order.created` and emits an outcome, full stop. event-processor consumes
`order.created` and `payment.succeeded`/`payment.failed`, maintains a
`order_journey` projection (`saga_state`: awaiting_payment / completed /
compensated), and is the only service that issues the `order.confirm` /
`order.cancel` commands order-service acts on.

## Consequences
- **One place to see and change fulfillment policy.** Today the rule is
  "payment succeeded -> confirm, payment failed -> cancel." A more
  complex rule (e.g. "cancel automatically only on certain decline reasons,
  otherwise flag for manual review") changes in exactly one service.
  Choreography would have spread that logic across every participant that
  needs to react to it.
- **order-service's own consumer stays simple**: it only ever handles two
  command types (`order.confirm`, `order.cancel`) with a single idempotent
  status-transition function, rather than needing its own copy of saga
  decision logic layered on top of payment event handling.
- **order_journey is a genuine CQRS read model**, not just an
  implementation detail: it's rebuilt purely from the event stream and
  exposed read-only via `GET /api/v1/journeys/{orderId}` on
  event-processor, independent of order-service's own `orders` table. This
  demonstrates that the event log is a legitimate source of truth to
  project from, not merely a side channel for triggering effects.
- **Cost**: an extra hop. Compare the sequence diagrams in
  `docs/sequence-diagrams.md` -- confirming an order takes
  `payment.succeeded -> event-processor -> order.confirm -> order-service`
  instead of payment-service messaging order-service directly. That hop is
  the price of centralizing the decision.
- **Coupling shifts, doesn't disappear**: event-processor now has implicit
  knowledge of order-service's command contract (`order.confirm`/
  `order.cancel` payload shape). This is considered acceptable because it's
  explicit, versioned wire contract knowledge (the normal cost of any
  service boundary), not knowledge of order-service's internals.

## Alternatives considered
- **Pure choreography** (order-service subscribes to `payment.*` directly).
  Simpler for this exact two-step saga, and was seriously considered. Ruled
  out because it doesn't scale to a third saga step without every
  participant accumulating more cross-cutting knowledge of the whole
  workflow, and it leaves no single place to observe saga progress -- you'd
  have to reconstruct it from scattered logs across services instead of one
  `order_journey` table.
- **Synchronous orchestration** (order-service calls payment-service
  directly and waits). Rejected per ADR-0001: reintroduces availability
  coupling that async messaging exists to remove.

# ADR-0004: Layered timeout, retry, and circuit breaker on every external call

## Status
Accepted

## Context
Every call across a process boundary in this system -- HTTP through the
gateway, the order -> user gRPC call, RabbitMQ publish, RabbitMQ consume,
the simulated payment gateway -- can fail in three qualitatively different
ways that each need a different defense:

1. **It hangs** (the dependency is slow or frozen, not down). Without a
   timeout, the caller's own resources (goroutines, connections) pile up
   waiting, and the caller becomes unavailable too -- the classic cascading
   failure.
2. **It fails transiently** (one bad request, a momentary blip). Without a
   retry, a perfectly healthy system rejects work it could have completed.
3. **It fails persistently** (the dependency is actually down or
   overloaded). Without a circuit breaker, every caller keeps paying the
   full timeout+retry cost on every request, multiplying load on an
   already-struggling dependency and guaranteeing slow failure instead of
   fast failure.

## Decision
Layer all three, in this order, on every external call:
**timeout (bounds one attempt) -> retry with backoff (bounds total attempts,
absorbs transient failures) -> circuit breaker (bounds total *time spent
trying* across many calls, absorbs persistent failures)**.

Implemented once in `pkg/resilience` (`Do` for retry, `Breaker[T]` wrapping
`sony/gobreaker`, `WithTimeout`) and reused identically by:
- `services/order-service/internal/grpcclient` (order -> user-service)
- `services/gateway/internal/proxy` (gateway -> every backend)
- `pkg/rabbitmq/publisher.go` (publish, wrapped in retry; the broker
  connection itself has its own reconnect-with-backoff in
  `pkg/rabbitmq/connection.go`)
- `services/payment-service/internal/processor` (simulated gateway charge)

A business-logic error (e.g. user genuinely not found, card genuinely
declined) is explicitly distinguished from an infrastructure failure via
`resilience.Permanent(err)`, which short-circuits retry immediately and --
critically -- is excluded from the circuit breaker's failure count via a
custom `IsSuccessful` classifier. A circuit breaker that trips because
10% of users legitimately don't exist is a bug, not resilience.

## Consequences
- A single frozen dependency (`scripts/chaos/03-service-timeout.sh` pauses
  user-service with SIGSTOP to simulate exactly this) degrades its callers
  predictably and boundedly instead of hanging them: order creation fails
  fast with 503/502 instead of hanging indefinitely, and once the breaker
  opens, failing calls return in milliseconds instead of paying the full
  retry budget again.
- Two independent timeout budgets exist in the request path (gateway's
  `BACKEND_TIMEOUT`, order-service's internal GetUser budget) and they are
  *not* kept in lockstep on purpose -- whichever is shorter wins, and which
  one wins changes the client-visible status code (502 from the gateway's
  own proxy timeout vs. 503 from order-service's own logic). This is
  visible directly in the chaos script's output and documented there rather
  than hidden.
- More moving parts per call than a naive `client.Do(req)`. Justified here
  because the alternative -- an incident where one slow dependency takes
  down the whole platform -- is exactly the failure mode a "production-
  oriented" system is supposed to have already reasoned about.

## Alternatives considered
- **Timeout only, no retry/breaker.** Simpler, but throws away recoverable
  transient failures and doesn't protect a struggling dependency from
  continued load.
- **Service mesh (Envoy/Linkerd) handling this transparently.** Would
  centralize the policy outside application code, which has real merits,
  but was explicitly out of scope: this project targets Docker Compose,
  not Kubernetes, and a mesh's value is largest exactly in the
  Kubernetes-sidecar deployment model this project deliberately avoids.

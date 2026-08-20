# Architecture

## System overview

Six services, one shared event bus, one synchronous cross-service call. The
gateway is the only entry point; every other service is reachable only
inside the docker network.

```mermaid
flowchart TB
    client([Client])

    subgraph edge [" "]
        gw[API Gateway<br/>REST, rate limit, circuit breakers]
    end

    subgraph sync [Synchronous]
        user[User Service<br/>REST + gRPC]
        order[Order Service<br/>REST + outbox]
    end

    subgraph async [Asynchronous consumers]
        payment[Payment Service]
        notif[Notification Service]
        evtproc[Event Processor<br/>saga orchestrator]
    end

    subgraph infra [Infrastructure]
        pg[(PostgreSQL<br/>one DB per service)]
        redis[(Redis<br/>cache-aside)]
        mq{{RabbitMQ<br/>topic exchange + DLX}}
    end

    subgraph obs [Observability]
        otel[OTel Collector]
        jaeger[Jaeger]
        prom[Prometheus]
        graf[Grafana]
    end

    client --> gw
    gw -->|REST| user
    gw -->|REST| order
    gw -->|REST| evtproc

    order -->|gRPC GetUser<br/>timeout+retry+breaker| user

    user -.->|user.created| mq
    order -.->|order.created<br/>via outbox poller| mq
    mq -.->|order.created| payment
    payment -.->|payment.succeeded / .failed| mq
    mq -.->|payment.*| evtproc
    evtproc -.->|order.confirm / order.cancel| mq
    mq -.->|order.confirm / .cancel| order
    order -.->|order.confirmed / .cancelled| mq
    mq -.->|user.created, order.confirmed, order.cancelled| notif

    user --- pg
    order --- pg
    payment --- pg
    notif --- pg
    evtproc --- pg
    user -.cache-aside.- redis
    gw -.rate limit state.- redis

    user -. traces .-> otel
    order -. traces .-> otel
    payment -. traces .-> otel
    notif -. traces .-> otel
    evtproc -. traces .-> otel
    gw -. traces .-> otel
    otel --> jaeger
    prom -->|scrape /metrics| user
    prom -->|scrape /metrics| order
    prom -->|scrape /metrics| payment
    prom -->|scrape /metrics| notif
    prom -->|scrape /metrics| evtproc
    prom -->|scrape /metrics| gw
    graf --> prom
    graf --> jaeger
```

## Why this shape

**One synchronous call, everything else async.** order-service needs an
authoritative, low-latency answer to "does this user exist" before it will
even open a database transaction -- an eventually-consistent read model
can't give that guarantee. Every other cross-service interaction is a fact
about something that already happened (`order.created`, `payment.failed`),
which is exactly what a message queue is for. See
[ADR-0001](adr/0001-async-messaging-as-default.md).

**Orchestrated saga, not choreography.** payment-service doesn't know
order-service exists. It reacts to `order.created` and emits
`payment.succeeded`/`payment.failed` and nothing else. event-processor is
the one place that decides what those outcomes *mean* for the order and
issues the command (`order.confirm` / `order.cancel`) back. This trades a
bit of indirection for a single, auditable place to see and change the
fulfillment policy. See [ADR-0003](adr/0003-orchestrated-saga.md).

**Transactional outbox in order-service only.** user-service publishes
`user.created` directly after commit and can drop it if RabbitMQ is down at
that exact instant -- an acceptable trade-off for a welcome email.
order-service cannot make that trade-off (a lost `order.created` means
payment never happens for a real order), so it writes the event to an
outbox table in the same transaction as the order row and a poller drains
it. See [ADR-0002](adr/0002-transactional-outbox.md).

**Every consumer is idempotent.** RabbitMQ guarantees at-least-once
delivery. A `processed_messages` dedup table, claimed inside the same
transaction as the side effect, makes redelivery a safe no-op everywhere
messages are consumed.

## Data ownership

Each service owns its schema; nothing reaches across a service boundary to
query another service's tables. In this docker-compose stack all five
databases happen to live on one Postgres *instance* for resource reasons
(see [ADR-0005](adr/0005-shared-postgres-instance.md)) -- but they are
five separate *databases*, and the design assumes they could be five
separate instances with zero code changes.

| Service | Database | Owns |
|---|---|---|
| user-service | `users` | users |
| order-service | `orders` | orders, outbox_events, processed_messages |
| payment-service | `payments` | payments, processed_messages |
| notification-service | `notifications` | notifications, processed_messages |
| event-processor | `event_processor` | order_journey (CQRS read model), processed_messages |

`order_journey` in event-processor is worth calling out: it's rebuilt
entirely from the event stream, independent of order-service's own
`orders` table. It exists to demonstrate that the event log is itself a
source of truth good enough to derive a read model from -- not just a
side channel for triggering side effects.

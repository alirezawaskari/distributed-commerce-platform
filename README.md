# Distributed Commerce Platform

A production-oriented, event-driven order-fulfillment platform built as six
independent Go services around an orchestrated saga. It exists to
demonstrate the engineering trade-offs of distributed application design --
transactional outboxes, idempotent consumers, circuit breakers, saga
orchestration, eventual consistency -- rather than to be six copies of a
CRUD service in different folders.

Runs entirely on Docker Compose. No Kubernetes.

## Why these decisions

Every non-obvious design choice here is written down as an ADR, with the
reasoning and trade-offs, not just the outcome:

- [ADR-0001](docs/adr/0001-async-messaging-as-default.md) -- async by
  default; the one synchronous call is deliberate and narrow
- [ADR-0002](docs/adr/0002-transactional-outbox.md) -- transactional
  outbox in order-service, plain publish-after-commit elsewhere, and why
  that split is per-service, not platform-wide
- [ADR-0003](docs/adr/0003-orchestrated-saga.md) -- orchestrated saga via
  event-processor over choreography
- [ADR-0004](docs/adr/0004-resilience-layering.md) -- timeout + retry +
  circuit breaker, layered, on every external call
- [ADR-0005](docs/adr/0005-shared-postgres-instance.md) -- one shared
  Postgres instance for this compose stack, and the real single-point-of-
  failure trade-off that creates
- [ADR-0006](docs/adr/0006-idempotent-consumers.md) -- Postgres-backed
  idempotency claim for at-least-once consumers

See [docs/architecture.md](docs/architecture.md) for the full component
diagram and [docs/sequence-diagrams.md](docs/sequence-diagrams.md) for the
happy path, the compensating saga, duplicate-delivery handling, and the
retry/DLQ lifecycle. [docs/failure-scenarios.md](docs/failure-scenarios.md)
documents what actually happens under each of four induced failures, based
on running them, including one real bug (consumers not resubscribing after
a broker reconnect) that this project's own chaos testing caught during
development.

## Services

| Service | Role | Ports (host) |
|---|---|---|
| `gateway` | Public entry point: REST reverse proxy, rate limiting, per-backend circuit breakers, correlation-id injection | `8080` |
| `user-service` | User CRUD (REST), user lookup (gRPC), Redis-cached reads | `8081` (REST), `9091` (gRPC) |
| `order-service` | Order creation with transactional outbox, saga-command consumer | `8082` |
| `payment-service` | Idempotent payment processing (simulated gateway with configurable transient-error/decline rates) | `8083` |
| `notification-service` | Idempotent notification dispatch (simulated send, logged + persisted) | `8084` |
| `event-processor` | Saga orchestrator; CQRS read model (`order_journey`) rebuilt from the event stream | `8085` |

Infrastructure: PostgreSQL 16 (one instance, five databases), Redis 7,
RabbitMQ 3.13 (management + Prometheus plugins), OpenTelemetry Collector,
Jaeger, Prometheus, Grafana.

## Quickstart

```bash
docker compose up -d --build
```

First build pulls several images and compiles six Go binaries; expect a
few minutes. Once everything reports healthy:

```bash
docker compose ps
```

Create a user and an order through the gateway:

```bash
USER_ID=$(curl -s -X POST http://localhost:8080/api/v1/users \
  -H 'Content-Type: application/json' \
  -d '{"email":"jane@example.com","full_name":"Jane Doe"}' | jq -r .id)

curl -s -X POST http://localhost:8080/api/v1/orders \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: order-1' \
  -d "{\"user_id\":\"$USER_ID\",\"items\":[{\"sku\":\"WIDGET-1\",\"quantity\":2,\"price\":19.99}]}"
```

The order returns `status: pending_payment` immediately (see
[ADR-0002](docs/adr/0002-transactional-outbox.md) for why). Poll it to
watch the saga settle:

```bash
curl -s http://localhost:8080/api/v1/orders/<order-id> | jq .status
curl -s http://localhost:8080/api/v1/journeys/<order-id> | jq .
```

### Observability

| Tool | URL | Notes |
|---|---|---|
| Grafana | http://localhost:3002 | admin/admin, or anonymous viewer access; "Platform Overview" dashboard pre-provisioned |
| Prometheus | http://localhost:9090 | raw metrics + target health |
| Jaeger | http://localhost:16686 | distributed traces across HTTP, gRPC, and RabbitMQ hops |
| RabbitMQ management | http://localhost:15672 | platform/platform; queue depths, DLQs |

Every service exposes `/healthz/live`, `/healthz/ready`, and `/metrics`.

## Testing

**Integration tests** (build-tagged `integration`, run against a live
compose stack):

```bash
docker compose up -d
go test -tags=integration -v ./test/integration/...
```

Covers: readiness of all six services, the full happy-path saga, a
deterministic compensating-saga path (a magic order amount forces a
decline), `Idempotency-Key` semantics, gRPC-validated rejection of unknown
users, and a duplicate-delivery test that publishes an identical message
twice directly against RabbitMQ and asserts it's processed once.

**Load test** (k6):

```bash
k6 run test/load/order_creation.js
k6 run --env SCENARIO=stress test/load/order_creation.js   # ramps to 100 VUs
```

**Failure simulation** (see
[docs/failure-scenarios.md](docs/failure-scenarios.md) for documented,
observed results):

```bash
bash scripts/chaos/01-database-unavailable.sh
bash scripts/chaos/02-rabbitmq-unavailable.sh
bash scripts/chaos/03-service-timeout.sh
bash scripts/chaos/04-duplicate-message.sh
```

## Tech stack

Go 1.25 (workspace mode across seven modules) &middot; PostgreSQL 16
(`pgx/v5`) &middot; Redis 7 (`go-redis/v9`) &middot; RabbitMQ 3.13
(`amqp091-go`, hand-rolled retry/DLQ topology, no delayed-message plugin)
&middot; gRPC + Protocol Buffers (the one synchronous inter-service call)
&middot; chi (REST routing) &middot; OpenTelemetry (traces, OTLP/gRPC to a
collector, HTTP/gRPC/RabbitMQ instrumentation) &middot; Prometheus
(`client_golang`) &middot; Grafana &middot; `sony/gobreaker` (circuit
breakers) &middot; k6 (load testing) &middot; Docker Compose.

## Repository layout

```
pkg/                      shared library: config, logging, tracing, metrics,
                           resilience (retry/breaker/timeout), rabbitmq
                           (connection mgmt, topology, publisher, consumer),
                           postgres, rediscache, idempotency, health, shutdown
services/
  gateway/                REST reverse proxy + rate limit + circuit breakers
  user-service/           REST + gRPC + Postgres + Redis
  order-service/          REST + transactional outbox + gRPC client + saga consumer
  payment-service/        RabbitMQ consumer + idempotency + simulated gateway
  notification-service/   RabbitMQ consumer + idempotency
  event-processor/        saga orchestrator + CQRS projection + read API
proto/                    gRPC service definitions
deploy/
  docker/                 shared multi-stage Dockerfile for all Go services
  postgres/ prometheus/ grafana/ rabbitmq/ otel-collector/
test/
  integration/            build-tagged Go integration tests
  load/                   k6 scripts
scripts/chaos/            failure-simulation scripts
docs/
  architecture.md sequence-diagrams.md failure-scenarios.md
  adr/                    architecture decision records
docker-compose.yml
```

## Known limitations

Documented rather than hidden, since a "production-oriented" project should
be honest about where it stops short of production:

- One shared Postgres instance backs all five databases in this compose
  stack (ADR-0005) -- a deliberate local-dev trade-off, not a design
  recommendation, and it creates a real single point of failure documented
  in [docs/failure-scenarios.md](docs/failure-scenarios.md).
- `processed_messages` (idempotency dedup) and `outbox_events` (published
  rows) grow unboundedly; a real deployment needs a retention job for both.
  Not implemented here.
- The payment gateway is a simulator (`services/payment-service/internal/processor`)
  with configurable transient-error and decline rates -- there is no real
  payment provider integration.
- No authentication/authorization layer -- out of scope for a project
  focused on distributed application architecture rather than
  identity/access.

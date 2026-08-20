# ADR-0005: One shared Postgres instance for local/demo, five logical databases

## Status
Accepted (local development and this repository's docker-compose stack
only -- see "Consequences" for why this would change in a real deployment)

## Context
Five services (user, order, payment, notification, event-processor) each
own their data and, per this project's service-boundary rules, never query
another service's tables directly. The "correct" production shape is five
independently-deployable Postgres instances. Running five separate Postgres
*containers* in this docker-compose stack (on top of RabbitMQ, Redis,
Jaeger, Prometheus, Grafana, and six application services) adds real memory
and startup-time cost for a project whose point is demonstrating
application-level distributed-systems patterns, not infrastructure
provisioning.

## Decision
Run one Postgres 16 container, with `deploy/postgres/init/00-create-databases.sh`
creating five separate *databases* (not five schemas in one database) at
startup, and each service connecting only to its own database via its own
`DATABASE_URL`. Nothing in application code assumes a shared instance --
every data-access path goes through one service's own `pgxpool.Pool`
connected to one database.

## Consequences
- **This is a real, deliberate single point of failure in the demo
  topology**, and `scripts/chaos/01-database-unavailable.sh` surfaces it
  directly: stopping the one `postgres` container doesn't just fail
  order-service's own writes, it fails user-service's gRPC lookup too,
  which order-service depends on synchronously. The chaos script's
  documented expectation reflects this actual, observed behavior rather
  than the idealized "each service's DB fails independently" story --
  worth reading if you're using this repo to reason about failure modes.
- Because each service still only ever connects to its own logical
  database, splitting them onto separate Postgres instances later is a
  one-line change per service (`DATABASE_URL`) plus updating
  `docker-compose.yml` -- no application code changes.
- Local `docker compose up` starts one Postgres container instead of five,
  which matters for anyone running this on a laptop.

## Alternatives considered
- **Five Postgres containers from the start.** More faithful to the
  target production shape and was seriously considered; rejected for local
  resource cost given the number of other infrastructure containers already
  in this stack (RabbitMQ, Redis, Jaeger, Prometheus, Grafana, OTel
  Collector).
- **One database with five schemas, cross-schema queries allowed "just for
  convenience."** Rejected outright -- this would violate the service-
  boundary rule for real, not just as a deployment-topology simplification,
  and would make the eventual split to separate instances a genuine
  application-code change instead of a config change.

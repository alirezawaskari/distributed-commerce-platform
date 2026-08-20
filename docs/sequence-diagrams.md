# Sequence diagrams

## 1. Happy path: order created, payment succeeds

```mermaid
sequenceDiagram
    participant C as Client
    participant GW as Gateway
    participant OS as Order Service
    participant US as User Service
    participant PG as Postgres (orders)
    participant MQ as RabbitMQ
    participant PS as Payment Service
    participant EP as Event Processor
    participant NS as Notification Service

    C->>GW: POST /orders (Idempotency-Key)
    GW->>OS: proxy (correlation id header)
    OS->>US: gRPC GetUser (timeout 2s, retry x3, breaker)
    US-->>OS: user active
    OS->>PG: BEGIN; INSERT order; INSERT outbox_events; COMMIT
    OS-->>GW: 201 order{status: pending_payment}
    GW-->>C: 201

    Note over OS,MQ: outbox poller (500ms tick)
    OS->>MQ: publish order.created (confirm mode)
    MQ->>PS: deliver order.created
    PS->>PS: idempotency claim (processed_messages)
    PS->>PS: Simulator.Charge (transient-error / decline / success)
    PS->>PG: (payments db) INSERT payment row
    PS->>MQ: publish payment.succeeded

    MQ->>EP: deliver payment.succeeded
    EP->>EP: idempotency claim + update order_journey
    EP->>MQ: publish order.confirm (command)

    MQ->>OS: deliver order.confirm
    OS->>OS: idempotency claim
    OS->>PG: UPDATE orders SET status='confirmed'
    OS->>MQ: publish order.confirmed

    MQ->>NS: deliver order.confirmed
    NS->>NS: idempotency claim + "send" notification

    C->>GW: GET /orders/{id}
    GW->>OS: proxy
    OS-->>C: 200 order{status: confirmed}
```

## 2. Compensating saga: payment declines

```mermaid
sequenceDiagram
    participant OS as Order Service
    participant MQ as RabbitMQ
    participant PS as Payment Service
    participant EP as Event Processor
    participant NS as Notification Service

    Note over OS,MQ: order.created already published (see diagram 1)
    MQ->>PS: deliver order.created
    PS->>PS: Simulator.Charge -> decline (resilience.Permanent, no retry)
    PS->>MQ: publish payment.failed{reason}

    MQ->>EP: deliver payment.failed
    EP->>EP: order_journey.saga_state = compensated
    EP->>MQ: publish order.cancel (compensating command)

    MQ->>OS: deliver order.cancel
    OS->>OS: idempotency claim
    OS->>OS: UPDATE orders SET status='cancelled'<br/>(WHERE status='pending_payment' -- no-op if already settled)
    OS->>MQ: publish order.cancelled

    MQ->>NS: deliver order.cancelled
    NS->>NS: "send" cancellation notice
```

## 3. Duplicate delivery (idempotent consumer)

```mermaid
sequenceDiagram
    participant MQ as RabbitMQ
    participant PS as Payment Service
    participant PG as Postgres (payments)

    MQ->>PS: deliver order.created (message_id=M1)
    PS->>PG: BEGIN; INSERT processed_messages(M1) -- claimed
    PS->>PS: charge, record payment
    PS->>PG: COMMIT
    PS->>MQ: ack

    Note over MQ,PS: redelivery: consumer crash before ack,<br/>or broker requeue, or manual replay
    MQ->>PS: deliver order.created (message_id=M1) again
    PS->>PG: BEGIN; INSERT processed_messages(M1)<br/>ON CONFLICT DO NOTHING -- 0 rows affected
    PS-->>PS: idempotency.ErrAlreadyProcessed
    PS->>PS: metrics.IdempotentHits++ ; skip charge entirely
    PS->>MQ: ack (still, so it doesn't loop forever)
```

## 4. Retry exhaustion and dead-lettering

```mermaid
sequenceDiagram
    participant MQ as RabbitMQ
    participant Q as queue
    participant RQ as queue.retry (TTL 5s)
    participant DLQ as queue.dlq
    participant C as Consumer

    MQ->>C: deliver (x-death count = 0)
    C->>C: handler returns error
    C->>MQ: nack(requeue=false)
    MQ->>RQ: dead-lettered by queue's DLX
    Note over RQ: waits out 5s TTL
    RQ->>Q: dead-lettered back (x-death count = 1)
    MQ->>C: redeliver
    C->>C: handler fails again
    Note over Q,RQ: repeats until x-death count >= MaxAttempts (5)
    MQ->>C: deliver (x-death count = 4)
    C->>C: handler fails
    C->>DLQ: consumer publishes directly to DLX
    C->>MQ: ack original (stops the loop)
    Note over DLQ: poison message parked for manual inspection
```

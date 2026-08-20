-- order_journey is a CQRS-style read model: a denormalized projection built
-- purely from events flowing through RabbitMQ, independent of order-service's
-- own database. It exists to demonstrate that a service can rebuild useful
-- state from the event stream alone, and to give operators/analytics a
-- single place to see saga progress across services.
CREATE TABLE IF NOT EXISTS order_journey (
    order_id      UUID PRIMARY KEY,
    user_id       UUID NOT NULL,
    total_amount  NUMERIC(12,2),
    saga_state    TEXT NOT NULL,
    last_event    TEXT NOT NULL,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS processed_messages (
    message_id TEXT PRIMARY KEY,
    consumer   TEXT NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

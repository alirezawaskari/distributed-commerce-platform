// Package saga implements the order-fulfillment saga's decision logic:
// react to order.created / payment.succeeded / payment.failed by updating
// the order_journey projection and issuing the appropriate command back to
// order-service. See ADR-0003 for why this lives in its own service instead
// of inside order-service or payment-service.
package saga

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"

	"github.com/jackc/pgx/v5"
	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/alirezawaskari/distributed-commerce-platform/pkg/idempotency"
	"github.com/alirezawaskari/distributed-commerce-platform/pkg/metrics"
	"github.com/alirezawaskari/distributed-commerce-platform/services/event-processor/internal/domain"
	"github.com/alirezawaskari/distributed-commerce-platform/services/event-processor/internal/events"
	"github.com/alirezawaskari/distributed-commerce-platform/services/event-processor/internal/repository"
)

const (
	Queue = "event-processor.saga"

	RoutingKeyOrderCreated     = "order.created"
	RoutingKeyPaymentSucceeded = "payment.succeeded"
	RoutingKeyPaymentFailed    = "payment.failed"
)

type Orchestrator struct {
	repo      *repository.JourneyRepository
	store     *idempotency.Store
	publisher *events.Publisher
	metrics   *metrics.Metrics
	logger    *slog.Logger
}

func New(repo *repository.JourneyRepository, store *idempotency.Store, publisher *events.Publisher, m *metrics.Metrics, logger *slog.Logger) *Orchestrator {
	return &Orchestrator{repo: repo, store: store, publisher: publisher, metrics: m, logger: logger}
}

func (o *Orchestrator) Dispatch(ctx context.Context, d amqp.Delivery) error {
	switch d.RoutingKey {
	case RoutingKeyOrderCreated:
		return o.handleOrderCreated(ctx, d)
	case RoutingKeyPaymentSucceeded:
		return o.handlePaymentSucceeded(ctx, d)
	case RoutingKeyPaymentFailed:
		return o.handlePaymentFailed(ctx, d)
	default:
		o.logger.Warn("unhandled routing key", "routing_key", d.RoutingKey)
		return nil
	}
}

func (o *Orchestrator) handleOrderCreated(ctx context.Context, d amqp.Delivery) error {
	var evt domain.OrderCreatedEvent
	if err := json.Unmarshal(d.Body, &evt); err != nil {
		return fmt.Errorf("unmarshal order.created: %w", err)
	}

	err := o.store.WithinTx(ctx, "event-processor.order.created", d.MessageId, func(ctx context.Context, tx pgx.Tx) error {
		return o.repo.UpsertOnOrderCreated(ctx, tx, evt.OrderID, evt.UserID, evt.Total)
	})
	if errors.Is(err, idempotency.ErrAlreadyProcessed) {
		o.metrics.IdempotentHits.WithLabelValues("event-processor.order.created").Inc()
		o.logger.Info("duplicate event ignored", "kind", "order.created")
		return nil
	}
	if err != nil {
		return fmt.Errorf("process order.created: %w", err)
	}
	return nil
}

func (o *Orchestrator) handlePaymentSucceeded(ctx context.Context, d amqp.Delivery) error {
	var evt domain.PaymentSucceededEvent
	if err := json.Unmarshal(d.Body, &evt); err != nil {
		return fmt.Errorf("unmarshal payment.succeeded: %w", err)
	}

	err := o.store.WithinTx(ctx, "event-processor.payment.succeeded", d.MessageId, func(ctx context.Context, tx pgx.Tx) error {
		return o.repo.AdvanceSaga(ctx, tx, evt.OrderID, domain.SagaCompleted, "payment.succeeded")
	})
	if errors.Is(err, idempotency.ErrAlreadyProcessed) {
		o.metrics.IdempotentHits.WithLabelValues("event-processor.payment.succeeded").Inc()
		o.logger.Info("duplicate event ignored", "kind", "payment.succeeded")
		return nil
	}
	if err != nil {
		return fmt.Errorf("process payment.succeeded: %w", err)
	}

	if err := o.publisher.ConfirmOrder(ctx, evt.OrderID, evt.UserID); err != nil {
		o.logger.Error("failed to publish order.confirm command", "order_id", evt.OrderID, "error", err)
		return fmt.Errorf("publish order.confirm: %w", err)
	}
	return nil
}

func (o *Orchestrator) handlePaymentFailed(ctx context.Context, d amqp.Delivery) error {
	var evt domain.PaymentFailedEvent
	if err := json.Unmarshal(d.Body, &evt); err != nil {
		return fmt.Errorf("unmarshal payment.failed: %w", err)
	}

	err := o.store.WithinTx(ctx, "event-processor.payment.failed", d.MessageId, func(ctx context.Context, tx pgx.Tx) error {
		return o.repo.AdvanceSaga(ctx, tx, evt.OrderID, domain.SagaCompensated, "payment.failed")
	})
	if errors.Is(err, idempotency.ErrAlreadyProcessed) {
		o.metrics.IdempotentHits.WithLabelValues("event-processor.payment.failed").Inc()
		o.logger.Info("duplicate event ignored", "kind", "payment.failed")
		return nil
	}
	if err != nil {
		return fmt.Errorf("process payment.failed: %w", err)
	}

	// Compensating action: the order was tentatively accepted, payment
	// didn't go through, so we tell order-service to roll it back.
	if err := o.publisher.CancelOrder(ctx, evt.OrderID, evt.UserID, evt.Reason); err != nil {
		o.logger.Error("failed to publish order.cancel command", "order_id", evt.OrderID, "error", err)
		return fmt.Errorf("publish order.cancel: %w", err)
	}
	return nil
}

package consumers

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/alirezawaskari/distributed-commerce-platform/pkg/idempotency"
	"github.com/alirezawaskari/distributed-commerce-platform/pkg/metrics"
	"github.com/alirezawaskari/distributed-commerce-platform/pkg/resilience"
	"github.com/alirezawaskari/distributed-commerce-platform/services/payment-service/internal/domain"
	"github.com/alirezawaskari/distributed-commerce-platform/services/payment-service/internal/events"
	"github.com/alirezawaskari/distributed-commerce-platform/services/payment-service/internal/processor"
	"github.com/alirezawaskari/distributed-commerce-platform/services/payment-service/internal/repository"
)

const QueueOrderCreated = "payment-service.orders"
const RoutingKeyOrderCreated = "order.created"

type OrderCreatedHandler struct {
	repo      *repository.PaymentRepository
	store     *idempotency.Store
	sim       *processor.Simulator
	publisher *events.Publisher
	metrics   *metrics.Metrics
	logger    *slog.Logger
}

func NewOrderCreatedHandler(repo *repository.PaymentRepository, store *idempotency.Store, sim *processor.Simulator, publisher *events.Publisher, m *metrics.Metrics, logger *slog.Logger) *OrderCreatedHandler {
	return &OrderCreatedHandler{repo: repo, store: store, sim: sim, publisher: publisher, metrics: m, logger: logger}
}

// Handle processes one order.created delivery. The dedup claim, the gateway
// charge, and the payments row all happen before any event is published, and
// the claim+row-write are one DB transaction -- so a crash right after
// charging but before committing simply replays the whole charge attempt on
// redelivery (safe, because Simulator.Charge itself is not the thing being
// deduplicated; the *recorded outcome* is).
func (h *OrderCreatedHandler) Handle(ctx context.Context, d amqp.Delivery) error {
	var evt domain.OrderCreatedEvent
	if err := json.Unmarshal(d.Body, &evt); err != nil {
		return fmt.Errorf("unmarshal order.created: %w", err)
	}

	var outcome struct {
		status domain.Status
		reason string
	}

	err := h.store.WithinTx(ctx, "payment-service.order.created", d.MessageId, func(ctx context.Context, tx pgx.Tx) error {
		chargeErr := resilience.Do(ctx, resilience.RetryConfig{MaxAttempts: 3, BaseDelay: 100 * time.Millisecond, MaxDelay: 1 * time.Second}, func(attempt int, err error, delay time.Duration) {
			h.metrics.RetryAttempts.WithLabelValues("payment.charge").Inc()
			h.logger.Warn("retrying gateway charge", "order_id", evt.OrderID, "attempt", attempt, "error", err)
		}, func(ctx context.Context) error {
			return h.sim.Charge(ctx, evt.OrderID, evt.Total)
		})

		if chargeErr == nil {
			outcome.status = domain.StatusSucceeded
		} else {
			outcome.status = domain.StatusFailed
			outcome.reason = chargeErr.Error()
		}

		return h.repo.Record(ctx, tx, evt.OrderID, evt.UserID, evt.Total, outcome.status, outcome.reason)
	})

	if errors.Is(err, idempotency.ErrAlreadyProcessed) {
		h.metrics.IdempotentHits.WithLabelValues("payment.order_created").Inc()
		h.logger.Info("duplicate order.created ignored", "order_id", evt.OrderID, "message_id", d.MessageId)
		return nil
	}
	if err != nil {
		return fmt.Errorf("process payment for order %s: %w", evt.OrderID, err)
	}

	if outcome.status == domain.StatusSucceeded {
		if err := h.publisher.PaymentSucceeded(ctx, domain.PaymentSucceededEvent{OrderID: evt.OrderID, UserID: evt.UserID}); err != nil {
			h.logger.Error("failed to publish payment.succeeded", "order_id", evt.OrderID, "error", err)
		}
	} else {
		if err := h.publisher.PaymentFailed(ctx, domain.PaymentFailedEvent{OrderID: evt.OrderID, UserID: evt.UserID, Reason: outcome.reason}); err != nil {
			h.logger.Error("failed to publish payment.failed", "order_id", evt.OrderID, "error", err)
		}
	}
	return nil
}

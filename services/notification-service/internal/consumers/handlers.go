package consumers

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
	"github.com/alirezawaskari/distributed-commerce-platform/services/notification-service/internal/repository"
	"github.com/alirezawaskari/distributed-commerce-platform/services/notification-service/internal/sender"
)

const (
	Queue = "notification-service.events"

	RoutingKeyUserCreated    = "user.created"
	RoutingKeyOrderConfirmed = "order.confirmed"
	RoutingKeyOrderCancelled = "order.cancelled"
)

type Handler struct {
	repo    *repository.NotificationRepository
	store   *idempotency.Store
	sender  *sender.Sender
	metrics *metrics.Metrics
	logger  *slog.Logger
}

func NewHandler(repo *repository.NotificationRepository, store *idempotency.Store, sender *sender.Sender, m *metrics.Metrics, logger *slog.Logger) *Handler {
	return &Handler{repo: repo, store: store, sender: sender, metrics: m, logger: logger}
}

// Dispatch routes by the AMQP routing key. Every branch follows the same
// shape: claim the message id, write the notification row, then perform the
// (simulated) send -- all so that a redelivery after a mid-handler crash is
// a safe no-op instead of a duplicate email.
func (h *Handler) Dispatch(ctx context.Context, d amqp.Delivery) error {
	var userID, kind string
	var payload map[string]any

	switch d.RoutingKey {
	case RoutingKeyUserCreated:
		var evt struct {
			UserID   string `json:"user_id"`
			Email    string `json:"email"`
			FullName string `json:"full_name"`
		}
		if err := json.Unmarshal(d.Body, &evt); err != nil {
			return fmt.Errorf("unmarshal user.created: %w", err)
		}
		userID, kind = evt.UserID, "welcome"
		payload = map[string]any{"email": evt.Email, "full_name": evt.FullName}

	case RoutingKeyOrderConfirmed:
		var evt struct {
			OrderID string `json:"order_id"`
			UserID  string `json:"user_id"`
		}
		if err := json.Unmarshal(d.Body, &evt); err != nil {
			return fmt.Errorf("unmarshal order.confirmed: %w", err)
		}
		userID, kind = evt.UserID, "order_confirmed"
		payload = map[string]any{"order_id": evt.OrderID}

	case RoutingKeyOrderCancelled:
		var evt struct {
			OrderID string `json:"order_id"`
			UserID  string `json:"user_id"`
			Reason  string `json:"reason"`
		}
		if err := json.Unmarshal(d.Body, &evt); err != nil {
			return fmt.Errorf("unmarshal order.cancelled: %w", err)
		}
		userID, kind = evt.UserID, "order_cancelled"
		payload = map[string]any{"order_id": evt.OrderID, "reason": evt.Reason}

	default:
		h.logger.Warn("unhandled routing key", "routing_key", d.RoutingKey)
		return nil
	}

	err := h.store.WithinTx(ctx, "notification-service."+d.RoutingKey, d.MessageId, func(ctx context.Context, tx pgx.Tx) error {
		return h.repo.Insert(ctx, tx, userID, kind, payload)
	})
	if errors.Is(err, idempotency.ErrAlreadyProcessed) {
		h.metrics.IdempotentHits.WithLabelValues("notification." + kind).Inc()
		h.logger.Info("duplicate notification event ignored", "kind", kind, "message_id", d.MessageId)
		return nil
	}
	if err != nil {
		return fmt.Errorf("record notification: %w", err)
	}

	return h.sender.Send(ctx, userID, kind, payload)
}

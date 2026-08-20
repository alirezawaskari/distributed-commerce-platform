// Package consumers handles the saga commands event-processor issues back to
// order-service: order.confirm after payment succeeds, order.cancel (a
// compensating action) after payment fails. This is the other half of the
// orchestrated saga described in ADR-0003.
package consumers

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"

	"github.com/jackc/pgx/v5"
	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/alirezawaskari/distributed-commerce-platform/pkg/idempotency"
	"github.com/alirezawaskari/distributed-commerce-platform/services/order-service/internal/domain"
	"github.com/alirezawaskari/distributed-commerce-platform/services/order-service/internal/events"
	"github.com/alirezawaskari/distributed-commerce-platform/services/order-service/internal/repository"
)

const (
	QueueCommands = "order-service.commands"

	RoutingKeyOrderConfirm = "order.confirm"
	RoutingKeyOrderCancel  = "order.cancel"
)

type command struct {
	OrderID string `json:"order_id"`
	UserID  string `json:"user_id"`
	Reason  string `json:"reason"`
}

type CommandHandler struct {
	repo      *repository.OrderRepository
	store     *idempotency.Store
	publisher *events.Publisher
	logger    *slog.Logger
}

func NewCommandHandler(repo *repository.OrderRepository, store *idempotency.Store, publisher *events.Publisher, logger *slog.Logger) *CommandHandler {
	return &CommandHandler{repo: repo, store: store, publisher: publisher, logger: logger}
}

func (h *CommandHandler) HandleConfirm(ctx context.Context, d amqp.Delivery) error {
	var cmd command
	if err := json.Unmarshal(d.Body, &cmd); err != nil {
		return fmt.Errorf("unmarshal order.confirm: %w", err)
	}

	err := h.store.WithinTx(ctx, "order-service.order.confirm", d.MessageId, func(ctx context.Context, tx pgx.Tx) error {
		return h.repo.UpdateStatus(ctx, tx, cmd.OrderID, domain.StatusConfirmed)
	})
	if err == idempotency.ErrAlreadyProcessed {
		h.logger.Info("duplicate order.confirm ignored", "order_id", cmd.OrderID, "message_id", d.MessageId)
		return nil
	}
	if err != nil {
		return fmt.Errorf("confirm order %s: %w", cmd.OrderID, err)
	}

	if err := h.publisher.OrderConfirmed(ctx, domain.OrderConfirmedEvent{OrderID: cmd.OrderID, UserID: cmd.UserID}); err != nil {
		h.logger.Error("failed to publish order.confirmed", "order_id", cmd.OrderID, "error", err)
	}
	return nil
}

func (h *CommandHandler) HandleCancel(ctx context.Context, d amqp.Delivery) error {
	var cmd command
	if err := json.Unmarshal(d.Body, &cmd); err != nil {
		return fmt.Errorf("unmarshal order.cancel: %w", err)
	}

	err := h.store.WithinTx(ctx, "order-service.order.cancel", d.MessageId, func(ctx context.Context, tx pgx.Tx) error {
		return h.repo.UpdateStatus(ctx, tx, cmd.OrderID, domain.StatusCancelled)
	})
	if err == idempotency.ErrAlreadyProcessed {
		h.logger.Info("duplicate order.cancel ignored", "order_id", cmd.OrderID, "message_id", d.MessageId)
		return nil
	}
	if err != nil {
		return fmt.Errorf("cancel order %s: %w", cmd.OrderID, err)
	}

	if err := h.publisher.OrderCancelled(ctx, domain.OrderCancelledEvent{OrderID: cmd.OrderID, UserID: cmd.UserID, Reason: cmd.Reason}); err != nil {
		h.logger.Error("failed to publish order.cancelled", "order_id", cmd.OrderID, "error", err)
	}
	return nil
}

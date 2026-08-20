package repository

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"

	"github.com/alirezawaskari/distributed-commerce-platform/services/payment-service/internal/domain"
)

type PaymentRepository struct{}

func NewPaymentRepository() *PaymentRepository { return &PaymentRepository{} }

// Record persists the payment outcome inside the caller's idempotency
// transaction, so "message claimed" and "payment recorded" commit atomically.
func (r *PaymentRepository) Record(ctx context.Context, tx pgx.Tx, orderID, userID string, amount float64, status domain.Status, failureReason string) error {
	_, err := tx.Exec(ctx, `INSERT INTO payments (order_id, user_id, amount, status, failure_reason)
		VALUES ($1, $2, $3, $4, NULLIF($5, ''))
		ON CONFLICT (order_id) DO NOTHING`, orderID, userID, amount, status, failureReason)
	if err != nil {
		return fmt.Errorf("record payment: %w", err)
	}
	return nil
}

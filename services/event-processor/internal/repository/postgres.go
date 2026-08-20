package repository

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
)

type JourneyRepository struct{}

func New() *JourneyRepository { return &JourneyRepository{} }

func (r *JourneyRepository) UpsertOnOrderCreated(ctx context.Context, tx pgx.Tx, orderID, userID string, total float64) error {
	_, err := tx.Exec(ctx, `INSERT INTO order_journey (order_id, user_id, total_amount, saga_state, last_event)
		VALUES ($1, $2, $3, 'awaiting_payment', 'order.created')
		ON CONFLICT (order_id) DO NOTHING`, orderID, userID, total)
	if err != nil {
		return fmt.Errorf("upsert journey on order.created: %w", err)
	}
	return nil
}

func (r *JourneyRepository) AdvanceSaga(ctx context.Context, tx pgx.Tx, orderID, sagaState, lastEvent string) error {
	_, err := tx.Exec(ctx, `UPDATE order_journey SET saga_state = $1, last_event = $2, updated_at = now()
		WHERE order_id = $3`, sagaState, lastEvent, orderID)
	if err != nil {
		return fmt.Errorf("advance saga: %w", err)
	}
	return nil
}

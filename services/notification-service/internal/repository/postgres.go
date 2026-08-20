package repository

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/jackc/pgx/v5"
)

type NotificationRepository struct{}

func New() *NotificationRepository { return &NotificationRepository{} }

func (r *NotificationRepository) Insert(ctx context.Context, tx pgx.Tx, userID, kind string, payload any) error {
	raw, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("marshal notification payload: %w", err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO notifications (user_id, kind, payload) VALUES ($1, $2, $3)`,
		userID, kind, raw); err != nil {
		return fmt.Errorf("insert notification: %w", err)
	}
	return nil
}

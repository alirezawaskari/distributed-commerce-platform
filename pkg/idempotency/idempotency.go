// Package idempotency implements consumer-side deduplication backed by
// Postgres. RabbitMQ only guarantees at-least-once delivery -- a redelivery
// after an unacked message, a duplicate publish during a producer retry, or a
// manually replayed message are all expected -- so every side-effecting
// consumer must be safe to run twice for the same message.
package idempotency

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

var ErrAlreadyProcessed = errors.New("message already processed")

type Store struct {
	pool *pgxpool.Pool
}

func NewStore(pool *pgxpool.Pool) *Store {
	return &Store{pool: pool}
}

// EnsureTable creates the dedup table if the owning service hasn't already
// done so via its own migrations. Safe to call redundantly.
const Schema = `CREATE TABLE IF NOT EXISTS processed_messages (
	message_id TEXT PRIMARY KEY,
	consumer   TEXT NOT NULL,
	processed_at TIMESTAMPTZ NOT NULL DEFAULT now()
)`

// WithinTx runs fn inside a DB transaction that first claims the message_id
// for this consumer. If the id was already claimed (duplicate delivery), fn
// is skipped entirely and ErrAlreadyProcessed is returned -- the caller
// should treat that as success (ack) rather than failure. Claiming and the
// business-logic write happen in the same transaction, so a crash between
// the two can never leave the dedup record without the corresponding effect.
func (s *Store) WithinTx(ctx context.Context, consumer, messageID string, fn func(ctx context.Context, tx pgx.Tx) error) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	tag, err := tx.Exec(ctx, `INSERT INTO processed_messages (message_id, consumer) VALUES ($1, $2)
		ON CONFLICT (message_id) DO NOTHING`, messageID, consumer)
	if err != nil {
		return fmt.Errorf("claim message: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrAlreadyProcessed
	}

	if err := fn(ctx, tx); err != nil {
		return err
	}

	return tx.Commit(ctx)
}

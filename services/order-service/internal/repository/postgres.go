package repository

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/alirezawaskari/distributed-commerce-platform/services/order-service/internal/domain"
)

var ErrNotFound = errors.New("order not found")

type OrderRepository struct {
	pool *pgxpool.Pool
}

func NewOrderRepository(pool *pgxpool.Pool) *OrderRepository {
	return &OrderRepository{pool: pool}
}

// CreateWithOutbox is the heart of the transactional-outbox pattern: the
// order row and its OrderCreatedEvent outbox row are written in one DB
// transaction. Either both are durable or neither is -- there is no window
// where an order exists but the fact that it was created can be lost, which
// is what would happen if we published to RabbitMQ directly from the
// handler after a separate commit (see ADR-0002).
func (r *OrderRepository) CreateWithOutbox(ctx context.Context, in domain.CreateOrderInput, evt domain.OrderCreatedEvent) (domain.Order, error) {
	itemsJSON, err := json.Marshal(in.Items)
	if err != nil {
		return domain.Order{}, fmt.Errorf("marshal items: %w", err)
	}
	var total float64
	for _, it := range in.Items {
		total += it.Price * float64(it.Quantity)
	}
	evt.Total = total

	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return domain.Order{}, fmt.Errorf("begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var o domain.Order
	var itemsRaw []byte
	err = tx.QueryRow(ctx, `INSERT INTO orders (user_id, items, total_amount, idempotency_key)
		VALUES ($1, $2, $3, NULLIF($4, ''))
		RETURNING id, user_id, items, total_amount, status, created_at, updated_at`,
		in.UserID, itemsJSON, total, in.IdempotencyKey,
	).Scan(&o.ID, &o.UserID, &itemsRaw, &o.Total, &o.Status, &o.CreatedAt, &o.UpdatedAt)
	if err != nil {
		return domain.Order{}, fmt.Errorf("insert order: %w", err)
	}
	_ = json.Unmarshal(itemsRaw, &o.Items)

	evt.OrderID = o.ID
	payloadJSON, err := json.Marshal(evt)
	if err != nil {
		return domain.Order{}, fmt.Errorf("marshal event: %w", err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO outbox_events (aggregate_id, event_type, payload)
		VALUES ($1, 'order.created', $2)`, o.ID, payloadJSON); err != nil {
		return domain.Order{}, fmt.Errorf("insert outbox event: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return domain.Order{}, fmt.Errorf("commit: %w", err)
	}
	return o, nil
}

// FindByIdempotencyKey supports idempotent order creation: a client that
// retries a POST /orders after a network timeout (having never seen the
// first response) gets the original order back instead of a duplicate.
func (r *OrderRepository) FindByIdempotencyKey(ctx context.Context, key string) (domain.Order, bool, error) {
	if key == "" {
		return domain.Order{}, false, nil
	}
	o, err := r.scanOne(ctx, `SELECT id, user_id, items, total_amount, status, created_at, updated_at
		FROM orders WHERE idempotency_key = $1`, key)
	if errors.Is(err, ErrNotFound) {
		return domain.Order{}, false, nil
	}
	if err != nil {
		return domain.Order{}, false, err
	}
	return o, true, nil
}

func (r *OrderRepository) Get(ctx context.Context, id string) (domain.Order, error) {
	return r.scanOne(ctx, `SELECT id, user_id, items, total_amount, status, created_at, updated_at
		FROM orders WHERE id = $1`, id)
}

func (r *OrderRepository) scanOne(ctx context.Context, query string, args ...any) (domain.Order, error) {
	var o domain.Order
	var itemsRaw []byte
	err := r.pool.QueryRow(ctx, query, args...).Scan(&o.ID, &o.UserID, &itemsRaw, &o.Total, &o.Status, &o.CreatedAt, &o.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.Order{}, ErrNotFound
	}
	if err != nil {
		return domain.Order{}, fmt.Errorf("query order: %w", err)
	}
	_ = json.Unmarshal(itemsRaw, &o.Items)
	return o, nil
}

// UpdateStatus is called by the saga-command consumer (order.confirm /
// order.cancel). It's guarded by the caller's idempotency-store transaction,
// but also only transitions status forward from pending_payment so a
// re-delivered command can never un-confirm or un-cancel an order.
func (r *OrderRepository) UpdateStatus(ctx context.Context, tx pgx.Tx, orderID string, status domain.Status) error {
	tag, err := tx.Exec(ctx, `UPDATE orders SET status = $1, updated_at = now()
		WHERE id = $2 AND status = 'pending_payment'`, status, orderID)
	if err != nil {
		return fmt.Errorf("update order status: %w", err)
	}
	if tag.RowsAffected() == 0 {
		// Already settled (or unknown id) -- not an error, just a no-op.
		return nil
	}
	return nil
}

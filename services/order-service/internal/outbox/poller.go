// Package outbox implements the publishing half of the transactional outbox
// pattern: a poller that drains rows written by repository.CreateWithOutbox
// into RabbitMQ. This is the seam where the system becomes eventually
// consistent -- the order is durably committed the instant the HTTP handler
// returns, but downstream services only learn about it after the next poll
// tick (bounded by pollInterval) plus however long the publish takes.
package outbox

import (
	"context"
	"encoding/json"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/alirezawaskari/distributed-commerce-platform/pkg/rabbitmq"
)

type row struct {
	ID        int64
	EventType string
	Payload   json.RawMessage
}

type Poller struct {
	pool     *pgxpool.Pool
	pub      *rabbitmq.Publisher
	logger   *slog.Logger
	interval time.Duration
	batch    int
}

func NewPoller(pool *pgxpool.Pool, pub *rabbitmq.Publisher, logger *slog.Logger) *Poller {
	return &Poller{pool: pool, pub: pub, logger: logger, interval: 500 * time.Millisecond, batch: 50}
}

// Run polls until ctx is cancelled. Each row is published and marked
// published_at in isolation, so a crash mid-batch just leaves the remaining
// rows for the next tick -- publishing is at-least-once, which is why every
// consumer downstream must be idempotent.
func (p *Poller) Run(ctx context.Context) {
	ticker := time.NewTicker(p.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			p.drain(ctx)
		}
	}
}

func (p *Poller) drain(ctx context.Context) {
	rows, err := p.pool.Query(ctx, `SELECT id, event_type, payload FROM outbox_events
		WHERE published_at IS NULL ORDER BY id ASC LIMIT $1`, p.batch)
	if err != nil {
		p.logger.Error("outbox poll query failed", "error", err)
		return
	}

	var pending []row
	for rows.Next() {
		var r row
		if err := rows.Scan(&r.ID, &r.EventType, &r.Payload); err != nil {
			p.logger.Error("outbox scan failed", "error", err)
			continue
		}
		pending = append(pending, r)
	}
	rows.Close()

	for _, r := range pending {
		var payload any
		if err := json.Unmarshal(r.Payload, &payload); err != nil {
			p.logger.Error("outbox payload unmarshal failed", "id", r.ID, "error", err)
			continue
		}
		if err := p.pub.Publish(ctx, r.EventType, payload); err != nil {
			p.logger.Warn("outbox publish failed, will retry next tick", "id", r.ID, "event_type", r.EventType, "error", err)
			continue
		}
		if _, err := p.pool.Exec(ctx, `UPDATE outbox_events SET published_at = now() WHERE id = $1`, r.ID); err != nil {
			p.logger.Error("failed to mark outbox row published", "id", r.ID, "error", err)
		}
	}
}

// Package rabbitmq is the platform's messaging layer: a reconnecting
// connection manager, a confirm-mode publisher, and a consumer that
// implements retry-with-backoff plus dead-lettering on top of plain AMQP
// (no delayed-message plugin required).
//
// Topology, once Declare is called:
//
//	events        (topic exchange)  -- primary fan-out for domain events
//	events.retry  (topic exchange)  -- holds messages during backoff
//	events.dlx    (topic exchange)  -- final graveyard for poison messages
//
//	<queue>        bound to events,       dead-letters to events.retry
//	<queue>.retry  bound to events.retry, TTL-based delay, dead-letters back to events
//	<queue>.dlq    bound to events.dlx,   terminal
package rabbitmq

import (
	"context"
	"log/slog"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

const (
	ExchangeEvents = "events"
	ExchangeRetry  = "events.retry"
	ExchangeDLX    = "events.dlx"
)

// Conn manages a single AMQP connection with automatic reconnection. It is
// intentionally minimal: on connection loss it retries with backoff until
// the broker is reachable again, and exposes a fresh *amqp.Channel per call
// via Channel() so callers don't hold onto stale channels across a reconnect.
type Conn struct {
	url    string
	logger *slog.Logger

	mu      sync.RWMutex
	conn    *amqp.Connection
	closed  bool
	closeCh chan *amqp.Error
}

func Dial(ctx context.Context, url string, logger *slog.Logger) (*Conn, error) {
	c := &Conn{url: url, logger: logger}
	if err := c.connect(ctx); err != nil {
		return nil, err
	}
	go c.watch()
	return c, nil
}

func (c *Conn) connect(ctx context.Context) error {
	conn, err := amqp.DialConfig(c.url, amqp.Config{
		Heartbeat: 10 * time.Second,
	})
	if err != nil {
		return err
	}
	c.mu.Lock()
	c.conn = conn
	c.closeCh = make(chan *amqp.Error, 1)
	conn.NotifyClose(c.closeCh)
	c.mu.Unlock()
	return nil
}

// watch reconnects with exponential backoff whenever the underlying
// connection drops, e.g. when RabbitMQ is stopped for a failure drill.
func (c *Conn) watch() {
	for {
		c.mu.RLock()
		ch := c.closeCh
		closed := c.closed
		c.mu.RUnlock()
		if closed {
			return
		}

		err, ok := <-ch
		if !ok {
			return
		}
		c.mu.RLock()
		stopped := c.closed
		c.mu.RUnlock()
		if stopped {
			return
		}
		c.logger.Warn("rabbitmq connection lost, reconnecting", "error", err)

		backoff := 500 * time.Millisecond
		for {
			if connErr := c.connect(context.Background()); connErr == nil {
				c.logger.Info("rabbitmq reconnected")
				break
			}
			time.Sleep(backoff)
			if backoff < 10*time.Second {
				backoff *= 2
			}
		}
	}
}

func (c *Conn) Channel() (*amqp.Channel, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.conn.Channel()
}

func (c *Conn) Close() error {
	c.mu.Lock()
	c.closed = true
	conn := c.conn
	c.mu.Unlock()
	if conn != nil {
		return conn.Close()
	}
	return nil
}

func (c *Conn) Ping(_ context.Context) error {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.conn == nil || c.conn.IsClosed() {
		return amqp.ErrClosed
	}
	return nil
}

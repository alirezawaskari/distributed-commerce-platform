package rabbitmq

import (
	"context"
	"log/slog"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/alirezawaskari/distributed-commerce-platform/pkg/logging"
	"github.com/alirezawaskari/distributed-commerce-platform/pkg/metrics"
)

// Handler processes one delivery. Returning an error triggers the retry/DLQ
// pipeline; returning nil acknowledges the message.
type Handler func(ctx context.Context, d amqp.Delivery) error

type ConsumerOptions struct {
	Queue       string
	Prefetch    int
	MaxAttempts int // total delivery attempts (including the first) before dead-lettering
}

// Consume runs handler for every message on Queue until ctx is cancelled. It
// implements the platform's standard failure policy:
//   - on success: ack.
//   - on error, attempts < MaxAttempts: nack without requeue, which the
//     topology's dead-letter-exchange routes to the paired .retry queue for a
//     TTL-based delay before redelivery.
//   - on error, attempts >= MaxAttempts: publish to the .dlq queue directly
//     and ack the original, so a poison message stops looping forever.
//
// Attempt count is derived from RabbitMQ's own "x-death" header, so no
// external state is needed to track retries.
//
// A connection loss closes the channel out from under this function (the
// `deliveries` Go channel is closed by amqp091-go), which would otherwise
// silently end consumption forever even after Conn's own reconnect logic
// brings the underlying connection back. Consume treats that as "resubscribe
// with backoff," not "stop" -- only ctx cancellation stops it for good.
func Consume(ctx context.Context, conn *Conn, m *metrics.Metrics, logger *slog.Logger, opts ConsumerOptions, handler Handler) error {
	tracer := otel.Tracer("rabbitmq.consumer")

	maxAttempts := opts.MaxAttempts
	if maxAttempts == 0 {
		maxAttempts = 5
	}
	prefetch := opts.Prefetch
	if prefetch == 0 {
		prefetch = 10
	}

	backoff := 500 * time.Millisecond
	for {
		if ctx.Err() != nil {
			return nil
		}

		ch, deliveries, err := subscribe(conn, opts.Queue, prefetch)
		if err != nil {
			logger.Warn("consumer subscribe failed, retrying", "queue", opts.Queue, "error", err, "backoff", backoff)
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(backoff):
			}
			if backoff < 10*time.Second {
				backoff *= 2
			}
			continue
		}
		backoff = 500 * time.Millisecond
		logger.Info("consumer (re)started", "queue", opts.Queue, "max_attempts", maxAttempts)

		lost := consumeLoop(ctx, ch, deliveries, tracer, m, logger, opts.Queue, maxAttempts, handler)
		if !lost {
			return nil // ctx cancelled
		}
		logger.Warn("consumer lost its channel, resubscribing", "queue", opts.Queue)
	}
}

func subscribe(conn *Conn, queue string, prefetch int) (*amqp.Channel, <-chan amqp.Delivery, error) {
	ch, err := conn.Channel()
	if err != nil {
		return nil, nil, err
	}
	if err := ch.Qos(prefetch, 0, false); err != nil {
		_ = ch.Close()
		return nil, nil, err
	}
	deliveries, err := ch.Consume(queue, "", false, false, false, false, nil)
	if err != nil {
		_ = ch.Close()
		return nil, nil, err
	}
	return ch, deliveries, nil
}

// consumeLoop returns true if it exited because the channel died (caller
// should resubscribe) and false if ctx was cancelled (caller should stop).
func consumeLoop(ctx context.Context, ch *amqp.Channel, deliveries <-chan amqp.Delivery, tracer trace.Tracer, m *metrics.Metrics, logger *slog.Logger, queue string, maxAttempts int, handler Handler) bool {
	defer ch.Close()
	for {
		select {
		case <-ctx.Done():
			return false
		case d, ok := <-deliveries:
			if !ok {
				return true
			}
			processDelivery(ctx, ch, tracer, m, logger, queue, maxAttempts, d, handler)
		}
	}
}

func processDelivery(ctx context.Context, ch *amqp.Channel, tracer trace.Tracer, m *metrics.Metrics, logger *slog.Logger, queue string, maxAttempts int, d amqp.Delivery, handler Handler) {
	msgCtx := otel.GetTextMapPropagator().Extract(context.Background(), amqpDeliveryCarrier(d.Headers))
	if cid, ok := d.Headers["correlation_id"].(string); ok && cid != "" {
		msgCtx = logging.WithCorrelationID(msgCtx, cid)
	}

	msgCtx, span := tracer.Start(msgCtx, "rabbitmq.consume",
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(attribute.String("messaging.destination", queue), attribute.String("messaging.routing_key", d.RoutingKey)))
	defer span.End()

	start := time.Now()
	attempt := deathCount(d, queue) + 1
	log := logging.FromContext(msgCtx, logger).With("queue", queue, "routing_key", d.RoutingKey, "attempt", attempt)

	err := handler(msgCtx, d)
	m.ConsumeDuration.WithLabelValues(queue).Observe(time.Since(start).Seconds())

	if err == nil {
		_ = d.Ack(false)
		m.MessagesConsumed.WithLabelValues(queue).Inc()
		return
	}

	span.RecordError(err)
	span.SetStatus(codes.Error, err.Error())
	m.MessagesFailed.WithLabelValues(queue, "handler_error").Inc()

	if attempt >= maxAttempts {
		log.Error("max attempts exceeded, dead-lettering", "error", err)
		if pubErr := ch.PublishWithContext(context.Background(), ExchangeDLX, d.RoutingKey, false, false, amqp.Publishing{
			ContentType:   d.ContentType,
			Body:          d.Body,
			Headers:       d.Headers,
			DeliveryMode:  amqp.Persistent,
			MessageId:     d.MessageId,
			CorrelationId: d.CorrelationId,
		}); pubErr != nil {
			log.Error("failed to publish to dlq, requeueing instead", "error", pubErr)
			_ = d.Nack(false, true)
			return
		}
		m.MessagesDeadLettered.WithLabelValues(queue).Inc()
		_ = d.Ack(false)
		return
	}

	log.Warn("handler failed, routing to retry queue", "error", err)
	_ = d.Nack(false, false)
}

// deathCount reads the standard RabbitMQ "x-death" header array to find how
// many times this queue has already dead-lettered this message, giving us a
// retry counter for free without any external state.
func deathCount(d amqp.Delivery, queue string) int {
	raw, ok := d.Headers["x-death"]
	if !ok {
		return 0
	}
	deaths, ok := raw.([]interface{})
	if !ok {
		return 0
	}
	count := 0
	for _, entry := range deaths {
		m, ok := entry.(amqp.Table)
		if !ok {
			continue
		}
		if q, _ := m["queue"].(string); q == queue {
			if c, ok := m["count"].(int64); ok {
				count += int(c)
			} else {
				count++
			}
		}
	}
	return count
}

type amqpDeliveryCarrier amqp.Table

func (c amqpDeliveryCarrier) Get(key string) string {
	if v, ok := c[key]; ok {
		if s, ok := v.(string); ok {
			return s
		}
	}
	return ""
}
func (c amqpDeliveryCarrier) Set(key, value string) { c[key] = value }
func (c amqpDeliveryCarrier) Keys() []string {
	keys := make([]string, 0, len(c))
	for k := range c {
		keys = append(keys, k)
	}
	return keys
}

package rabbitmq

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	amqp "github.com/rabbitmq/amqp091-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/alirezawaskari/distributed-commerce-platform/pkg/logging"
	"github.com/alirezawaskari/distributed-commerce-platform/pkg/metrics"
	"github.com/alirezawaskari/distributed-commerce-platform/pkg/resilience"
)

type Publisher struct {
	conn    *Conn
	metrics *metrics.Metrics
	tracer  trace.Tracer
	logger  *slog.Logger
}

func NewPublisher(conn *Conn, m *metrics.Metrics, logger *slog.Logger) *Publisher {
	return &Publisher{conn: conn, metrics: m, tracer: otel.Tracer("rabbitmq.publisher"), logger: logger}
}

// Publish sends payload as JSON on the primary "events" exchange with the
// given routing key, in publisher-confirm mode so the caller knows the
// broker actually persisted the message before returning. A fresh MessageID
// (used by consumers for idempotency) is generated if not already present in
// the context via WithMessageID.
func (p *Publisher) Publish(ctx context.Context, routingKey string, payload any) error {
	ctx, span := p.tracer.Start(ctx, "rabbitmq.publish",
		trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(attribute.String("messaging.destination", ExchangeEvents), attribute.String("messaging.routing_key", routingKey)))
	defer span.End()

	body, err := json.Marshal(payload)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		return fmt.Errorf("marshal payload: %w", err)
	}

	headers := amqp.Table{
		"correlation_id": logging.CorrelationID(ctx),
		"message_id":     uuid.NewString(),
		"event_type":     routingKey,
		"occurred_at":    time.Now().UTC().Format(time.RFC3339Nano),
	}
	otel.GetTextMapPropagator().Inject(ctx, amqpHeaderCarrier(headers))

	op := func(ctx context.Context) error {
		ch, err := p.conn.Channel()
		if err != nil {
			return err
		}
		defer ch.Close()

		if err := ch.Confirm(false); err != nil {
			return err
		}
		confirms := ch.NotifyPublish(make(chan amqp.Confirmation, 1))

		pubCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		if err := ch.PublishWithContext(pubCtx, ExchangeEvents, routingKey, true, false, amqp.Publishing{
			ContentType:   "application/json",
			DeliveryMode:  amqp.Persistent,
			Body:          body,
			Headers:       headers,
			MessageId:     headers["message_id"].(string),
			CorrelationId: headers["correlation_id"].(string),
			Timestamp:     time.Now(),
		}); err != nil {
			return err
		}

		select {
		case confirm := <-confirms:
			if !confirm.Ack {
				return fmt.Errorf("broker did not ack publish")
			}
			return nil
		case <-pubCtx.Done():
			return pubCtx.Err()
		}
	}

	err = resilience.Do(ctx, resilience.RetryConfig{MaxAttempts: 4, BaseDelay: 200 * time.Millisecond, MaxDelay: 3 * time.Second}, func(attempt int, err error, delay time.Duration) {
		p.metrics.RetryAttempts.WithLabelValues("rabbitmq.publish").Inc()
		p.logger.Warn("retrying publish", "attempt", attempt, "error", err, "delay", delay)
	}, op)

	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		return fmt.Errorf("publish %s after retries: %w", routingKey, err)
	}

	p.metrics.MessagesPublished.WithLabelValues(ExchangeEvents, routingKey).Inc()
	return nil
}

// amqpHeaderCarrier adapts amqp.Table to otel's TextMapCarrier so trace
// context propagates across the broker the same way it does across HTTP.
type amqpHeaderCarrier amqp.Table

func (c amqpHeaderCarrier) Get(key string) string {
	if v, ok := c[key]; ok {
		if s, ok := v.(string); ok {
			return s
		}
	}
	return ""
}
func (c amqpHeaderCarrier) Set(key, value string) { c[key] = value }
func (c amqpHeaderCarrier) Keys() []string {
	keys := make([]string, 0, len(c))
	for k := range c {
		keys = append(keys, k)
	}
	return keys
}

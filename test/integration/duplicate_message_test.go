//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"io"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	amqp "github.com/rabbitmq/amqp091-go"
)

func paymentMetricsURL() string {
	if v := os.Getenv("PAYMENT_SERVICE_URL"); v != "" {
		return v + "/metrics"
	}
	return "http://localhost:8083/metrics"
}

// TestDuplicateMessageIsIdempotent simulates the exact failure scenario a
// broker redelivery produces: the same message (same message_id, same body)
// arriving on payment-service's queue twice. A correct consumer must charge
// the "customer" once and treat the second delivery as a no-op, which we
// verify two ways: the idempotent_duplicate_total metric increments, and
// there's no visible error.
func TestDuplicateMessageIsIdempotent(t *testing.T) {
	conn, err := amqp.Dial(rabbitURL())
	if err != nil {
		t.Fatalf("dial rabbitmq: %v", err)
	}
	defer conn.Close()

	ch, err := conn.Channel()
	if err != nil {
		t.Fatalf("open channel: %v", err)
	}
	defer ch.Close()

	before := idempotentHitCount(t)

	messageID := uuid.NewString()
	orderID := uuid.NewString()
	body, _ := json.Marshal(map[string]any{
		"order_id":     orderID,
		"user_id":      uuid.NewString(),
		"total_amount": 12.34,
	})

	publish := func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		err := ch.PublishWithContext(ctx, "events", "order.created", false, false, amqp.Publishing{
			ContentType:  "application/json",
			DeliveryMode: amqp.Persistent,
			Body:         body,
			MessageId:    messageID,
			Headers: amqp.Table{
				"message_id":     messageID,
				"correlation_id": "duplicate-message-test",
			},
		})
		if err != nil {
			t.Fatalf("publish: %v", err)
		}
	}

	publish()
	publish() // exact redelivery: same message_id, same body

	if err := eventually(15*time.Second, 500*time.Millisecond, func() bool {
		return idempotentHitCount(t) > before
	}); err != nil {
		t.Fatalf("expected idempotent_duplicate_total to increase after redelivering the same message: %v", err)
	}
}

func idempotentHitCount(t *testing.T) float64 {
	t.Helper()
	resp, err := httpClient.Get(paymentMetricsURL())
	if err != nil {
		t.Fatalf("scrape payment-service metrics: %v", err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)

	var total float64
	for _, line := range strings.Split(string(raw), "\n") {
		if strings.HasPrefix(line, "idempotent_duplicate_total{") {
			parts := strings.Fields(line)
			if len(parts) != 2 {
				continue
			}
			if v, err := strconv.ParseFloat(parts[1], 64); err == nil {
				total += v
			}
		}
	}
	return total
}

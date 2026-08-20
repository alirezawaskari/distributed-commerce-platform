package events

import (
	"context"

	"github.com/alirezawaskari/distributed-commerce-platform/pkg/rabbitmq"
	"github.com/alirezawaskari/distributed-commerce-platform/services/payment-service/internal/domain"
)

const (
	RoutingKeyPaymentSucceeded = "payment.succeeded"
	RoutingKeyPaymentFailed    = "payment.failed"
)

type Publisher struct {
	pub *rabbitmq.Publisher
}

func NewPublisher(pub *rabbitmq.Publisher) *Publisher {
	return &Publisher{pub: pub}
}

func (p *Publisher) PaymentSucceeded(ctx context.Context, evt domain.PaymentSucceededEvent) error {
	return p.pub.Publish(ctx, RoutingKeyPaymentSucceeded, evt)
}

func (p *Publisher) PaymentFailed(ctx context.Context, evt domain.PaymentFailedEvent) error {
	return p.pub.Publish(ctx, RoutingKeyPaymentFailed, evt)
}

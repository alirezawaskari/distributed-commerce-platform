package events

import (
	"context"

	"github.com/alirezawaskari/distributed-commerce-platform/pkg/rabbitmq"
	"github.com/alirezawaskari/distributed-commerce-platform/services/order-service/internal/domain"
)

const (
	RoutingKeyOrderConfirmed = "order.confirmed"
	RoutingKeyOrderCancelled = "order.cancelled"
)

type Publisher struct {
	pub *rabbitmq.Publisher
}

func NewPublisher(pub *rabbitmq.Publisher) *Publisher {
	return &Publisher{pub: pub}
}

func (p *Publisher) OrderConfirmed(ctx context.Context, evt domain.OrderConfirmedEvent) error {
	return p.pub.Publish(ctx, RoutingKeyOrderConfirmed, evt)
}

func (p *Publisher) OrderCancelled(ctx context.Context, evt domain.OrderCancelledEvent) error {
	return p.pub.Publish(ctx, RoutingKeyOrderCancelled, evt)
}

// Package events publishes the saga commands that close the loop back to
// order-service: order.confirm on the happy path, order.cancel -- a
// compensating transaction -- when payment fails. This is what makes the
// saga "orchestrated" rather than pure choreography: event-processor is the
// one place that decides what the order's fate is.
package events

import (
	"context"

	"github.com/alirezawaskari/distributed-commerce-platform/pkg/rabbitmq"
)

const (
	RoutingKeyOrderConfirm = "order.confirm"
	RoutingKeyOrderCancel  = "order.cancel"
)

type command struct {
	OrderID string `json:"order_id"`
	UserID  string `json:"user_id"`
	Reason  string `json:"reason,omitempty"`
}

type Publisher struct {
	pub *rabbitmq.Publisher
}

func NewPublisher(pub *rabbitmq.Publisher) *Publisher {
	return &Publisher{pub: pub}
}

func (p *Publisher) ConfirmOrder(ctx context.Context, orderID, userID string) error {
	return p.pub.Publish(ctx, RoutingKeyOrderConfirm, command{OrderID: orderID, UserID: userID})
}

func (p *Publisher) CancelOrder(ctx context.Context, orderID, userID, reason string) error {
	return p.pub.Publish(ctx, RoutingKeyOrderCancel, command{OrderID: orderID, UserID: userID, Reason: reason})
}

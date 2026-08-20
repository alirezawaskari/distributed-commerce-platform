package events

import (
	"context"

	"github.com/alirezawaskari/distributed-commerce-platform/pkg/rabbitmq"
	"github.com/alirezawaskari/distributed-commerce-platform/services/user-service/internal/domain"
)

const RoutingKeyUserCreated = "user.created"

type Publisher struct {
	pub *rabbitmq.Publisher
}

func NewPublisher(pub *rabbitmq.Publisher) *Publisher {
	return &Publisher{pub: pub}
}

func (p *Publisher) UserCreated(ctx context.Context, evt domain.UserCreatedEvent) error {
	return p.pub.Publish(ctx, RoutingKeyUserCreated, evt)
}

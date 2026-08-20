package rabbitmq

import (
	amqp "github.com/rabbitmq/amqp091-go"
)

// QueueSpec describes one consumer queue and the routing keys it's interested in.
type QueueSpec struct {
	Name        string
	RoutingKeys []string
	RetryTTLMs  int32 // delay before a failed message is retried
}

// DeclareTopology idempotently creates the exchanges, and for each QueueSpec
// the main queue plus its paired .retry and .dlq queues. Safe to call from
// every service on startup regardless of which queues it owns.
func DeclareTopology(ch *amqp.Channel, specs []QueueSpec) error {
	if err := ch.ExchangeDeclare(ExchangeEvents, "topic", true, false, false, false, nil); err != nil {
		return err
	}
	if err := ch.ExchangeDeclare(ExchangeRetry, "topic", true, false, false, false, nil); err != nil {
		return err
	}
	if err := ch.ExchangeDeclare(ExchangeDLX, "topic", true, false, false, false, nil); err != nil {
		return err
	}

	for _, spec := range specs {
		ttl := spec.RetryTTLMs
		if ttl == 0 {
			ttl = 5000
		}

		if _, err := ch.QueueDeclare(spec.Name, true, false, false, false, amqp.Table{
			"x-dead-letter-exchange": ExchangeRetry,
		}); err != nil {
			return err
		}

		retryQueue := spec.Name + ".retry"
		if _, err := ch.QueueDeclare(retryQueue, true, false, false, false, amqp.Table{
			"x-dead-letter-exchange": ExchangeEvents,
			"x-message-ttl":          ttl,
		}); err != nil {
			return err
		}

		dlq := spec.Name + ".dlq"
		if _, err := ch.QueueDeclare(dlq, true, false, false, false, nil); err != nil {
			return err
		}

		for _, rk := range spec.RoutingKeys {
			if err := ch.QueueBind(spec.Name, rk, ExchangeEvents, false, nil); err != nil {
				return err
			}
			if err := ch.QueueBind(retryQueue, rk, ExchangeRetry, false, nil); err != nil {
				return err
			}
			if err := ch.QueueBind(dlq, rk, ExchangeDLX, false, nil); err != nil {
				return err
			}
		}
	}
	return nil
}

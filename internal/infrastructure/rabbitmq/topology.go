package rabbitmq

import (
	"fmt"

	amqp "github.com/rabbitmq/amqp091-go"
)

func declareRetryTopology(channel *amqp.Channel, spec ConsumerSpec) error {
	if err := channel.ExchangeDeclare("messages.retry", "direct", true, false, false, false, nil); err != nil {
		return fmt.Errorf("declare retry exchange: %w", err)
	}
	for _, queue := range spec.RetryQueues {
		if queue.Name == "" {
			return fmt.Errorf("invalid retry queue name")
		}
		args, err := retryQueueArgs(spec.MainRoutingKey, queue)
		if err != nil {
			return err
		}
		if _, err := channel.QueueDeclare(queue.Name, true, false, false, false, args); err != nil {
			return fmt.Errorf("declare retry queue %s: %w", queue.Name, err)
		}
		if err := channel.QueueBind(queue.Name, queue.Name, "messages.retry", false, nil); err != nil {
			return fmt.Errorf("bind retry queue %s: %w", queue.Name, err)
		}
	}
	return nil
}

func retryQueueArgs(routingKey string, queue RetryQueue) (amqp.Table, error) {
	milliseconds := queue.TTL.Milliseconds()
	if milliseconds < 1 || milliseconds > 1<<31-1 {
		return nil, fmt.Errorf("invalid retry queue TTL")
	}
	return amqp.Table{
		"x-queue-type": "quorum", "x-message-ttl": int32(milliseconds),
		"x-dead-letter-exchange": "messages", "x-dead-letter-routing-key": routingKey,
		"x-dead-letter-strategy": "at-least-once", "x-overflow": "reject-publish",
	}, nil
}

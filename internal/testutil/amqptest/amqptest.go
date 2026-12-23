package amqptest

import (
	"os"
	"testing"

	amqp "github.com/rabbitmq/amqp091-go"
)

const deadLetterExchange = "messages.dlx"

func URL(t *testing.T) string {
	t.Helper()
	value := os.Getenv("WORKER_SENDER_TEST_RABBITMQ_URL")
	if value == "" {
		t.Skip("WORKER_SENDER_TEST_RABBITMQ_URL is not set")
	}
	return value
}

func Declare(t *testing.T, queue, routingKey string) {
	t.Helper()
	conn, channel := open(t)
	defer closeChannel(channel, conn)
	for _, exchange := range []string{"messages", deadLetterExchange} {
		if err := channel.ExchangeDeclare(exchange, "direct", true, false, false, false, nil); err != nil {
			t.Fatal(err)
		}
	}
	args := amqp.Table{
		"x-queue-type": "quorum", "x-dead-letter-exchange": deadLetterExchange,
		"x-dead-letter-strategy": "at-least-once", "x-overflow": "reject-publish",
	}
	if _, err := channel.QueueDeclare(queue, true, false, false, false, args); err != nil {
		t.Fatal(err)
	}
	if err := channel.QueueBind(queue, routingKey, "messages", false, nil); err != nil {
		t.Fatal(err)
	}
	dlq := queue + ".dlq"
	if _, err := channel.QueueDeclare(dlq, true, false, false, false, amqp.Table{"x-queue-type": "quorum"}); err != nil {
		t.Fatal(err)
	}
	if err := channel.QueueBind(dlq, routingKey, deadLetterExchange, false, nil); err != nil {
		t.Fatal(err)
	}
}

func Purge(t *testing.T, queues ...string) {
	t.Helper()
	conn, channel := open(t)
	defer closeChannel(channel, conn)
	for _, queue := range queues {
		if _, err := channel.QueuePurge(queue, false); err != nil {
			t.Fatalf("purge %s: %v", queue, err)
		}
	}
}

func open(t *testing.T) (*amqp.Connection, *amqp.Channel) {
	t.Helper()
	conn, err := amqp.Dial(URL(t))
	if err != nil {
		t.Fatal(err)
	}
	channel, err := conn.Channel()
	if err != nil {
		_ = conn.Close()
		t.Fatal(err)
	}
	return conn, channel
}

func closeChannel(channel *amqp.Channel, conn *amqp.Connection) {
	_ = channel.Close()
	_ = conn.Close()
}

package rabbitmq

import (
	"reflect"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

func TestRetryQueueArgs(t *testing.T) {
	got, err := retryQueueArgs("message.email.v1", RetryQueue{Name: "message.email.retry.10s", TTL: 10 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	want := amqp.Table{
		"x-queue-type": "quorum", "x-message-ttl": int32(10000),
		"x-dead-letter-exchange": "messages", "x-dead-letter-routing-key": "message.email.v1",
		"x-dead-letter-strategy": "at-least-once", "x-overflow": "reject-publish",
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("retry queue args = %#v, want %#v", got, want)
	}
}

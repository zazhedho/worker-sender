package rabbitmq

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"worker-sender/internal/testutil/amqptest"
)

func TestRetryReturnsToMainQueueAfterTTL(t *testing.T) {
	raw := amqptest.URL(t)
	queue, routingKey := integrationQueue()
	amqptest.Declare(t, queue, routingKey)
	retryQueue := RetryQueue{Name: queue + ".retry.1s", TTL: time.Second}
	declareRetryQueues(t, raw, ConsumerSpec{MainRoutingKey: routingKey, RetryQueues: []RetryQueue{retryQueue}})
	publishMainWithHeaders(t, raw, routingKey, []byte("body"), amqp.Table{"x-custom-source": "source"})
	conn, channel := integrationChannel(t, raw)
	source, ok, err := channel.Get(queue, true)
	closeIntegrationChannel(channel, conn)
	if err != nil || !ok {
		t.Fatalf("get source delivery = %t, %v", ok, err)
	}
	publisher := NewRetryPublisher(raw)
	t.Cleanup(func() { closeRetryPublisher(t, publisher) })
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	if err := publishRetryUntilReady(ctx, publisher, retryQueue.Name, source.MessageId, source.Body, 3); err != nil {
		t.Fatal(err)
	}
	conn, channel = integrationChannel(t, raw)
	defer closeIntegrationChannel(channel, conn)
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		delivery, ok, err := channel.Get(queue, true)
		if err != nil {
			t.Fatal(err)
		}
		if ok {
			assertRetriedDelivery(t, delivery)
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatal("retry message did not return to the main queue")
}

func assertRetriedDelivery(t *testing.T, delivery amqp.Delivery) {
	t.Helper()
	if got := delivery.Headers["x-sender-attempt"]; !attemptEquals(got, 3) {
		t.Fatalf("x-sender-attempt = %#v, want 3", got)
	}
	for key := range delivery.Headers {
		if strings.HasPrefix(key, "x-custom-") {
			t.Fatalf("custom header %q was copied", key)
		}
	}
}

func TestRetryPublishUnroutableFails(t *testing.T) {
	raw := amqptest.URL(t)
	conn, channel := integrationChannel(t, raw)
	if err := channel.ExchangeDeclare("messages.retry", "direct", true, false, false, false, nil); err != nil {
		t.Fatal(err)
	}
	closeIntegrationChannel(channel, conn)
	publisher := NewRetryPublisher(raw)
	t.Cleanup(func() { closeRetryPublisher(t, publisher) })
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	err := publishRetryUntilError(ctx, publisher, "missing.retry.queue", "unroutable", []byte("body"), 1)
	if !errors.Is(err, ErrUnroutable) {
		t.Fatalf("Publish error = %v, want unroutable error", err)
	}
}

func TestConsumerRedeclareIsIdempotent(t *testing.T) {
	raw := amqptest.URL(t)
	queue, routingKey := integrationQueue()
	amqptest.Declare(t, queue, routingKey)
	consumer, cancelRun, runDone := startConsumer(t, raw, ConsumerSpec{
		Queue: queue, MainRoutingKey: routingKey, Prefetch: 1, Concurrency: 1,
		RetryQueues: []RetryQueue{{Name: queue + ".retry.1s", TTL: time.Second}},
	}, func(context.Context, Delivery) {})
	old := waitActiveConnection(t, consumer)
	if err := old.Close(); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool {
		current := activeConnection(consumer)
		return current != nil && current != old && consumer.Ready() == nil
	})
	cancelRun()
	stopConsumer(t, consumer, runDone)
}

func TestConsumerReconnectsAfterConnectionDrop(t *testing.T) {
	raw := amqptest.URL(t)
	queue, routingKey := integrationQueue()
	amqptest.Declare(t, queue, routingKey)
	var handled atomic.Int32
	consumer, cancelRun, runDone := startConsumer(t, raw, ConsumerSpec{
		Queue: queue, MainRoutingKey: routingKey, Prefetch: 1, Concurrency: 1,
		RetryQueues: []RetryQueue{{Name: queue + ".retry.1s", TTL: time.Second}},
	}, func(_ context.Context, d Delivery) {
		if err := d.Ack(); err == nil {
			handled.Add(1)
		}
	})
	old := waitActiveConnection(t, consumer)
	if err := old.Close(); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool {
		current := activeConnection(consumer)
		return current != nil && current != old && consumer.Ready() == nil
	})
	publishMain(t, raw, routingKey, []byte("after reconnect"))
	waitFor(t, func() bool { return handled.Load() == 1 })
	cancelRun()
	stopConsumer(t, consumer, runDone)
}

func TestConsumerDrainWaitsForInFlight(t *testing.T) {
	raw := amqptest.URL(t)
	queue, routingKey := integrationQueue()
	amqptest.Declare(t, queue, routingKey)
	started := make(chan struct{})
	var acked atomic.Int32
	consumer, cancelRun, runDone := startConsumer(t, raw, ConsumerSpec{
		Queue: queue, MainRoutingKey: routingKey, Prefetch: 1, Concurrency: 1,
	}, func(_ context.Context, d Delivery) {
		close(started)
		time.Sleep(500 * time.Millisecond)
		if err := d.Ack(); err == nil {
			acked.Add(1)
		}
	})
	waitFor(t, func() bool { return consumer.Ready() == nil })
	publishMain(t, raw, routingKey, []byte("in flight"))
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("handler did not start")
	}
	start := time.Now()
	cancelRun()
	stopConsumer(t, consumer, runDone)
	if time.Since(start) < 450*time.Millisecond || acked.Load() != 1 {
		t.Fatalf("drain returned after %s with %d acknowledgements", time.Since(start), acked.Load())
	}
}

func integrationQueue() (string, string) {
	name := fmt.Sprintf("worker.sender.test.%d", time.Now().UnixNano())
	return name, name + ".v1"
}

func declareRetryQueues(t *testing.T, raw string, spec ConsumerSpec) {
	t.Helper()
	conn, channel := integrationChannel(t, raw)
	defer closeIntegrationChannel(channel, conn)
	if err := declareRetryTopology(channel, spec); err != nil {
		t.Fatal(err)
	}
}

func startConsumer(t *testing.T, raw string, spec ConsumerSpec, handler func(context.Context, Delivery)) (*Consumer, context.CancelFunc, chan struct{}) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	consumer := NewConsumer(raw, spec)
	done := make(chan struct{})
	go func() {
		consumer.Run(ctx, handler)
		close(done)
	}()
	t.Cleanup(func() {
		cancel()
		stopConsumer(t, consumer, done)
	})
	return consumer, cancel, done
}

func stopConsumer(t *testing.T, consumer *Consumer, done <-chan struct{}) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := consumer.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal("consumer Run did not return")
	}
}

func waitActiveConnection(t *testing.T, consumer *Consumer) *amqp.Connection {
	t.Helper()
	var conn *amqp.Connection
	waitFor(t, func() bool {
		conn = activeConnection(consumer)
		return conn != nil && consumer.Ready() == nil
	})
	return conn
}

func activeConnection(consumer *Consumer) *amqp.Connection {
	consumer.mu.RLock()
	defer consumer.mu.RUnlock()
	return consumer.conn
}

func waitFor(t *testing.T, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("condition did not become true")
}

func publishMain(t *testing.T, raw, routingKey string, body []byte) {
	publishMainWithHeaders(t, raw, routingKey, body, nil)
}

func publishMainWithHeaders(t *testing.T, raw, routingKey string, body []byte, headers amqp.Table) {
	t.Helper()
	conn, channel := integrationChannel(t, raw)
	defer closeIntegrationChannel(channel, conn)
	if err := channel.Publish("messages", routingKey, false, false, amqp.Publishing{Headers: headers, MessageId: "test-message", Body: body, DeliveryMode: amqp.Persistent}); err != nil {
		t.Fatal(err)
	}
}

func publishRetryUntilReady(ctx context.Context, publisher *RetryPublisher, queue, messageID string, body []byte, attempt int) error {
	for {
		err := publisher.Publish(ctx, queue, messageID, body, attempt)
		if err == nil || !errors.Is(err, ErrUnavailable) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(25 * time.Millisecond):
		}
	}
}

func publishRetryUntilError(ctx context.Context, publisher *RetryPublisher, queue, messageID string, body []byte, attempt int) error {
	for {
		err := publisher.Publish(ctx, queue, messageID, body, attempt)
		if err != nil && !errors.Is(err, ErrUnavailable) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(25 * time.Millisecond):
		}
	}
}

func integrationChannel(t *testing.T, raw string) (*amqp.Connection, *amqp.Channel) {
	t.Helper()
	conn, err := amqp.Dial(raw)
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

func closeIntegrationChannel(channel *amqp.Channel, conn *amqp.Connection) {
	_ = channel.Close()
	_ = conn.Close()
}

func closeRetryPublisher(t *testing.T, publisher *RetryPublisher) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := publisher.Close(ctx); err != nil {
		t.Errorf("close retry publisher: %v", err)
	}
}

func attemptEquals(value any, want int) bool {
	switch got := value.(type) {
	case int:
		return got == want
	case int32:
		return int(got) == want
	case int64:
		return int(got) == want
	default:
		return false
	}
}

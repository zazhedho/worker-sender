package rabbitmq

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/zazhedho/logus"
)

type RetryQueue struct {
	Name string
	TTL  time.Duration
}

type ConsumerSpec struct {
	Queue, MainRoutingKey string
	Prefetch, Concurrency int
	RetryQueues           []RetryQueue
}

type consumerSession struct {
	conn          *amqp.Connection
	channel       *amqp.Channel
	deliveries    <-chan amqp.Delivery
	tag           string
	connClosed    <-chan *amqp.Error
	channelClosed <-chan *amqp.Error
}

type Delivery interface {
	Body() []byte
	Header(name string) (any, bool)
	Ack() error
	NackRequeue() error
	RejectDiscard() error
}

type amqpDelivery struct{ delivery amqp.Delivery }

func (d amqpDelivery) Body() []byte { return d.delivery.Body }

func (d amqpDelivery) Header(name string) (any, bool) {
	value, ok := d.delivery.Headers[name]
	return value, ok
}

func (d amqpDelivery) Ack() error { return d.delivery.Ack(false) }

func (d amqpDelivery) NackRequeue() error { return d.delivery.Nack(false, true) }

func (d amqpDelivery) RejectDiscard() error { return d.delivery.Reject(false) }

type Consumer struct {
	url  string
	spec ConsumerSpec

	mu            sync.RWMutex
	conn          *amqp.Connection
	channel       *amqp.Channel
	ready         bool
	handlerCancel context.CancelFunc

	startOnce sync.Once
	started   chan struct{}
	runDone   chan struct{}
}

func NewConsumer(url string, spec ConsumerSpec) *Consumer {
	return &Consumer{url: url, spec: spec, started: make(chan struct{}), runDone: make(chan struct{})}
}

func (c *Consumer) Run(ctx context.Context, handle func(context.Context, Delivery)) {
	c.startOnce.Do(func() {
		handlerCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
		c.mu.Lock()
		c.handlerCancel = cancel
		c.mu.Unlock()
		close(c.started)
		defer close(c.runDone)
		c.run(ctx, handlerCtx, handle)
	})
}

func (c *Consumer) run(ctx, handlerCtx context.Context, handle func(context.Context, Delivery)) {
	if handle == nil {
		return
	}
	defer c.handlerCancel()
	backoff := time.Second
	for ctx.Err() == nil {
		conn, channel, deliveries, tag, connClosed, channelClosed, err := c.connect()
		if err == nil {
			c.setState(conn, channel, true)
			logus.Logf(logus.LevelInfo, "consumer started; queue=%s concurrency=%d", c.spec.Queue, c.spec.Concurrency)
			session := consumerSession{conn, channel, deliveries, tag, connClosed, channelClosed}
			stopping := c.consume(ctx, handlerCtx, session, handle)
			c.setState(conn, nil, false)
			_ = channel.Close()
			_ = conn.Close()
			if stopping || ctx.Err() != nil {
				return
			}
			backoff = time.Second
		} else if ctx.Err() != nil {
			return
		}
		if !wait(ctx, backoff) {
			return
		}
		backoff = nextBackoff(backoff)
	}
}

func (c *Consumer) connect() (*amqp.Connection, *amqp.Channel, <-chan amqp.Delivery, string, <-chan *amqp.Error, <-chan *amqp.Error, error) {
	if c.spec.Queue == "" || c.spec.MainRoutingKey == "" || c.spec.Prefetch < 1 || c.spec.Concurrency < 1 {
		logus.Logf(logus.LevelError, "consumer connect failed; queue=%s class=configuration", c.spec.Queue)
		return nil, nil, nil, "", nil, nil, errors.New("invalid consumer spec")
	}
	conn, err := amqp.Dial(c.url)
	if err != nil {
		logus.Logf(logus.LevelError, "consumer connect failed; queue=%s class=connection reconnecting=true", c.spec.Queue)
		return nil, nil, nil, "", nil, nil, err
	}
	connClosed := conn.NotifyClose(make(chan *amqp.Error, 1))
	channel, err := conn.Channel()
	if err != nil {
		logus.Logf(logus.LevelError, "consumer channel open failed; queue=%s class=channel reconnecting=true", c.spec.Queue)
		_ = conn.Close()
		return nil, nil, nil, "", nil, nil, err
	}
	channelClosed := channel.NotifyClose(make(chan *amqp.Error, 1))
	if _, err := channel.QueueDeclarePassive(c.spec.Queue, true, false, false, false, nil); err != nil {
		logus.Logf(logus.LevelError, "main queue missing or unavailable; queue=%s owner=service-sender class=topology reconnecting=true", c.spec.Queue)
		_ = channel.Close()
		_ = conn.Close()
		return nil, nil, nil, "", nil, nil, fmt.Errorf("declare main queue passively: %w", err)
	}
	if err := declareRetryTopology(channel, c.spec); err != nil {
		logus.Logf(logus.LevelError, "retry topology declare failed; queue=%s class=topology reconnecting=true", c.spec.Queue)
		_ = channel.Close()
		_ = conn.Close()
		return nil, nil, nil, "", nil, nil, err
	}
	if err := channel.Qos(c.spec.Prefetch, 0, false); err != nil {
		logus.Logf(logus.LevelError, "consumer prefetch setup failed; queue=%s class=channel reconnecting=true", c.spec.Queue)
		_ = channel.Close()
		_ = conn.Close()
		return nil, nil, nil, "", nil, nil, fmt.Errorf("set consumer prefetch: %w", err)
	}
	tag := fmt.Sprintf("worker-sender-%d", time.Now().UnixNano())
	deliveries, err := channel.Consume(c.spec.Queue, tag, false, false, false, false, nil)
	if err != nil {
		logus.Logf(logus.LevelError, "consumer setup failed; queue=%s class=consume reconnecting=true", c.spec.Queue)
		_ = channel.Close()
		_ = conn.Close()
		return nil, nil, nil, "", nil, nil, fmt.Errorf("consume queue: %w", err)
	}
	return conn, channel, deliveries, tag, connClosed, channelClosed, nil
}

func (c *Consumer) consume(ctx, handlerCtx context.Context, session consumerSession, handle func(context.Context, Delivery)) bool {
	jobs := make(chan amqp.Delivery)
	workers := startDeliveryWorkers(handlerCtx, c.spec.Concurrency, jobs, handle)
	stop := func(draining bool) bool {
		c.setState(session.conn, nil, false)
		if draining {
			c.drain(session, jobs, workers)
			return true
		}
		close(jobs)
		workers.Wait()
		return false
	}
	for {
		select {
		case <-ctx.Done():
			return stop(true)
		case _, ok := <-session.connClosed:
			c.logClosedStream(ctx, "consumer connection closed; queue=%s class=connection reconnecting=true")
			if !ok || ctx.Err() == nil {
				return stop(false)
			}
		case _, ok := <-session.channelClosed:
			c.logClosedStream(ctx, "consumer channel closed; queue=%s class=channel reconnecting=true")
			if !ok || ctx.Err() == nil {
				return stop(false)
			}
		case delivery, ok := <-session.deliveries:
			if !ok {
				c.logClosedStream(ctx, "consumer delivery stream closed; queue=%s class=channel reconnecting=true")
				return stop(false)
			}
			if !dispatchDelivery(ctx, jobs, delivery) {
				return stop(true)
			}
		}
	}
}

func startDeliveryWorkers(handlerCtx context.Context, concurrency int, jobs <-chan amqp.Delivery, handle func(context.Context, Delivery)) *sync.WaitGroup {
	workers := &sync.WaitGroup{}
	for range concurrency {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for delivery := range jobs {
				if handlerCtx.Err() != nil {
					_ = delivery.Nack(false, true)
					continue
				}
				handle(handlerCtx, amqpDelivery{delivery: delivery})
			}
		}()
	}
	return workers
}

func (c *Consumer) logClosedStream(ctx context.Context, message string) {
	if ctx.Err() == nil {
		logus.Logf(logus.LevelWarn, message, c.spec.Queue)
	}
}

func dispatchDelivery(ctx context.Context, jobs chan<- amqp.Delivery, delivery amqp.Delivery) bool {
	select {
	case jobs <- delivery:
		return true
	case <-ctx.Done():
		_ = delivery.Nack(false, true)
		return false
	}
}

func (c *Consumer) drain(session consumerSession, jobs chan amqp.Delivery, workers *sync.WaitGroup) {
	_ = session.channel.Cancel(session.tag, false)
	for {
		select {
		case delivery, ok := <-session.deliveries:
			if !ok {
				close(jobs)
				workers.Wait()
				return
			}
			_ = delivery.Nack(false, true)
		default:
			close(jobs)
			workers.Wait()
			return
		}
	}
}

func (c *Consumer) setState(conn *amqp.Connection, channel *amqp.Channel, ready bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !ready && c.conn != conn {
		return
	}
	c.conn, c.channel, c.ready = conn, channel, ready
}

func (c *Consumer) Ready() error {
	c.mu.RLock()
	ready := c.ready
	c.mu.RUnlock()
	if !ready {
		return errors.New("RabbitMQ consumer is not ready")
	}
	return nil
}

func (c *Consumer) Stop(ctx context.Context) error {
	c.mu.RLock()
	cancel := c.handlerCancel
	c.mu.RUnlock()
	select {
	case <-c.runDone:
		return nil
	case <-c.started:
	case <-ctx.Done():
		if cancel != nil {
			cancel()
		}
		return ctx.Err()
	}
	select {
	case <-c.runDone:
		return nil
	case <-ctx.Done():
		if cancel != nil {
			cancel()
		}
		return ctx.Err()
	}
}

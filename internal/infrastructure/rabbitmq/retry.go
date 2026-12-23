package rabbitmq

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/zazhedho/logus"
)

var (
	ErrUnavailable = errors.New("RabbitMQ retry publisher unavailable")
	ErrNack        = errors.New("RabbitMQ rejected retry message")
	ErrUnroutable  = errors.New("RabbitMQ returned an unroutable retry message")
)

type RetryPublisher struct {
	url  string
	stop chan struct{}
	done chan struct{}
	once sync.Once

	publishMu sync.Mutex
	stateMu   sync.RWMutex
	conn      *amqp.Connection
	channel   *amqp.Channel
	returns   chan amqp.Return
	socket    net.Conn
}

func NewRetryPublisher(url string) *RetryPublisher {
	publisher := &RetryPublisher{url: url, stop: make(chan struct{}), done: make(chan struct{})}
	go publisher.run()
	return publisher
}

func (p *RetryPublisher) Publish(ctx context.Context, retryQueue, messageID string, body []byte, attempt int) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if retryQueue == "" || messageID == "" || attempt < 0 || int64(attempt) > 1<<31-1 {
		return errors.New("invalid retry publish request")
	}
	p.publishMu.Lock()
	defer p.publishMu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	p.stateMu.RLock()
	conn, channel, returns, socket := p.conn, p.channel, p.returns, p.socket
	p.stateMu.RUnlock()
	if conn == nil || channel == nil || socket == nil || conn.IsClosed() || channel.IsClosed() {
		return ErrUnavailable
	}
	drainReturns(returns)
	interrupt := make(chan struct{})
	interruptDone := make(chan struct{})
	go func() {
		defer close(interruptDone)
		select {
		case <-ctx.Done():
			_ = socket.SetDeadline(time.Now())
		case <-interrupt:
		}
	}()
	defer func() {
		close(interrupt)
		<-interruptDone
	}()
	confirmation, err := channel.PublishWithDeferredConfirmWithContext(ctx, "messages.retry", retryQueue, true, false, amqp.Publishing{
		DeliveryMode: amqp.Persistent,
		ContentType:  "application/json",
		MessageId:    messageID,
		Headers:      amqp.Table{"x-sender-attempt": int32(attempt)},
		Timestamp:    time.Now().UTC(),
		Body:         body,
	})
	if err != nil {
		if channel.IsClosed() || conn.IsClosed() || errors.Is(err, amqp.ErrClosed) {
			return fmt.Errorf("%w: %w", ErrUnavailable, err)
		}
		return err
	}
	if confirmation == nil {
		return errors.New("RabbitMQ retry publisher confirms are disabled")
	}
	acked, err := confirmation.WaitContext(ctx)
	if err != nil {
		return err
	}
	if !acked {
		return ErrNack
	}
	return returnedMessageError(returns, messageID)
}

func returnedMessageError(returns <-chan amqp.Return, messageID string) error {
	for {
		select {
		case returned, ok := <-returns:
			if !ok {
				return ErrUnavailable
			}
			if returned.MessageId == messageID {
				return fmt.Errorf("%w: %s", ErrUnroutable, returned.ReplyText)
			}
		default:
			return nil
		}
	}
}

func (p *RetryPublisher) Close(ctx context.Context) error {
	p.once.Do(func() { close(p.stop) })
	select {
	case <-p.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (p *RetryPublisher) run() {
	defer close(p.done)
	backoff := time.Second
	for {
		conn, channel, returns, socket, connClosed, channelClosed, err := p.connect()
		if err == nil {
			p.setConnection(conn, channel, returns, socket)
			backoff = time.Second
			select {
			case <-p.stop:
			case closeErr := <-connClosed:
				logCloseError(closeErr, "connection")
			case closeErr := <-channelClosed:
				logCloseError(closeErr, "channel")
			}
			p.clearConnection(conn)
			_ = channel.Close()
			_ = conn.Close()
			if isStopped(p.stop) {
				return
			}
		} else {
			logus.Logf(logus.LevelWarn, "retry publisher connect failed; class=connection reconnecting=true")
		}
		if !waitStop(p.stop, backoff) {
			return
		}
		backoff = nextBackoff(backoff)
	}
}

func logCloseError(err *amqp.Error, component string) {
	if err != nil {
		logus.Logf(logus.LevelWarn, "retry publisher %s closed; class=broker reconnecting=true", component)
	}
}

func (p *RetryPublisher) connect() (*amqp.Connection, *amqp.Channel, chan amqp.Return, net.Conn, chan *amqp.Error, chan *amqp.Error, error) {
	dial := amqp.DefaultDial(5 * time.Second)
	var socket net.Conn
	conn, err := amqp.DialConfig(p.url, amqp.Config{Dial: func(network, address string) (net.Conn, error) {
		connected, err := dial(network, address)
		if err == nil {
			socket = connected
		}
		return connected, err
	}})
	if err != nil {
		return nil, nil, nil, nil, nil, nil, err
	}
	connClosed := conn.NotifyClose(make(chan *amqp.Error, 1))
	channel, err := conn.Channel()
	if err != nil {
		_ = conn.Close()
		return nil, nil, nil, nil, nil, nil, err
	}
	channelClosed := channel.NotifyClose(make(chan *amqp.Error, 1))
	if err := channel.Confirm(false); err != nil {
		_ = channel.Close()
		_ = conn.Close()
		return nil, nil, nil, nil, nil, nil, err
	}
	returns := channel.NotifyReturn(make(chan amqp.Return, 1))
	return conn, channel, returns, socket, connClosed, channelClosed, nil
}

func (p *RetryPublisher) setConnection(conn *amqp.Connection, channel *amqp.Channel, returns chan amqp.Return, socket net.Conn) {
	p.stateMu.Lock()
	defer p.stateMu.Unlock()
	p.conn, p.channel, p.returns, p.socket = conn, channel, returns, socket
}

func (p *RetryPublisher) clearConnection(conn *amqp.Connection) {
	p.stateMu.Lock()
	defer p.stateMu.Unlock()
	if p.conn == conn {
		p.conn, p.channel, p.returns, p.socket = nil, nil, nil, nil
	}
}

func waitStop(stop <-chan struct{}, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-stop:
		return false
	case <-timer.C:
		return true
	}
}

func isStopped(stop <-chan struct{}) bool {
	select {
	case <-stop:
		return true
	default:
		return false
	}
}

func drainReturns(returns <-chan amqp.Return) {
	for {
		select {
		case _, ok := <-returns:
			if !ok {
				return
			}
		default:
			return
		}
	}
}

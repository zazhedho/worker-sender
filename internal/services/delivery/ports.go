package delivery

import (
	"context"

	domainmessage "worker-sender/internal/domain/message"
)

type Message interface {
	Body() []byte
	Attempt() (attempt int, isRetry, valid bool)
	Ack() error
	NackRequeue() error
	RejectDiscard() error
}

type Store interface {
	Claim(ctx context.Context, channel, jobID string, retryAttempt int, isRetry bool) (domainmessage.Job, bool, error)
	Status(ctx context.Context, channel, jobID string) (string, bool, error)
	MarkSent(ctx context.Context, channel, jobID, providerMessageID string) error
	MarkRetrying(ctx context.Context, channel, jobID, lastError string) error
	MarkFailed(ctx context.Context, channel, jobID, lastError string) error
}

type Retrier interface {
	Publish(ctx context.Context, retryQueue, messageID string, body []byte, attempt int) error
}

type Handler interface {
	Handle(ctx context.Context, raw []byte) domainmessage.Outcome
}

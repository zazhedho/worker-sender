package delivery

import (
	"context"
	"errors"
	"time"

	domainmessage "worker-sender/internal/domain/message"

	"github.com/zazhedho/logus"
)

type Config struct {
	Channel          string
	Policy           domainmessage.Policy
	RetryQueuePrefix string
	Now              func() time.Time
	Sleep            func(context.Context, time.Duration) error
	StoreRetryBudget time.Duration
	BusyBackoff      time.Duration
}

type Pipeline struct {
	cfg     Config
	store   Store
	retrier Retrier
	handler Handler
}

func New(cfg Config, store Store, retrier Retrier, handler Handler) *Pipeline {
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.Sleep == nil {
		cfg.Sleep = sleep
	}
	if cfg.StoreRetryBudget <= 0 {
		cfg.StoreRetryBudget = 30 * time.Second
	}
	if cfg.BusyBackoff <= 0 {
		cfg.BusyBackoff = 5 * time.Second
	}
	return &Pipeline{cfg: cfg, store: store, retrier: retrier, handler: handler}
}

func (p *Pipeline) Process(ctx context.Context, m Message) {
	envelope, err := domainmessage.ParseEnvelope(m.Body())
	if err != nil || envelope.Channel != p.cfg.Channel {
		_ = m.RejectDiscard()
		return
	}

	retryAttempt, isRetry := m.Attempt()
	job, claimed, err := p.store.Claim(ctx, p.cfg.Channel, envelope.JobID, retryAttempt, isRetry)
	if err != nil {
		_ = p.cfg.Sleep(ctx, p.cfg.BusyBackoff)
		_ = m.NackRequeue()
		return
	}
	if !claimed {
		status, found, err := p.store.Status(ctx, p.cfg.Channel, envelope.JobID)
		if err != nil {
			_ = p.cfg.Sleep(ctx, p.cfg.BusyBackoff)
			_ = m.NackRequeue()
			return
		}
		if found && (status == string(domainmessage.Sent) || status == string(domainmessage.Failed)) {
			_ = m.Ack()
			return
		}
		_ = m.RejectDiscard()
		return
	}

	window, ok := p.cfg.Policy.Window(job.Type)
	if !ok {
		p.fail(ctx, m, job.ID, "unknown message type")
		return
	}
	deadline := envelope.CreatedAt.Add(window)
	if p.cfg.Now().After(deadline) {
		p.fail(ctx, m, job.ID, "delivery window exceeded")
		return
	}

	outcome := p.handler.Handle(ctx, m.Body())
	switch outcome.Kind {
	case domainmessage.OutcomeSent:
		logus.Logf(logus.LevelInfo, "delivery sent; job_id=%s provider_message_id=%s", job.ID, outcome.ProviderMessageID)
		err := p.write(ctx, func(writeCtx context.Context) error {
			return p.store.MarkSent(writeCtx, p.cfg.Channel, job.ID, outcome.ProviderMessageID)
		})
		p.finishWrite(m, job.ID, err, true)
	case domainmessage.OutcomePermanent:
		p.fail(ctx, m, job.ID, outcome.Detail)
	case domainmessage.OutcomeTemporary:
		delay := p.cfg.Policy.Delay(job.Attempts)
		if p.cfg.Now().Add(delay).After(deadline) {
			p.fail(ctx, m, job.ID, "delivery window exceeded: "+outcome.Detail)
			return
		}
		err := p.write(ctx, func(writeCtx context.Context) error {
			return p.store.MarkRetrying(writeCtx, p.cfg.Channel, job.ID, outcome.Detail)
		})
		if !p.finishWrite(m, job.ID, err, false) {
			return
		}
		if !p.publish(ctx, p.cfg.RetryQueuePrefix+domainmessage.DelayLabel(delay), envelope.JobID, m.Body(), job.Attempts) {
			// The job is already retrying, so the header-less main delivery must go to the DLQ.
			_ = m.RejectDiscard()
			return
		}
		_ = m.Ack()
	default:
		_ = m.NackRequeue()
	}
}

func (p *Pipeline) fail(ctx context.Context, m Message, jobID, detail string) {
	err := p.write(ctx, func(writeCtx context.Context) error {
		return p.store.MarkFailed(writeCtx, p.cfg.Channel, jobID, detail)
	})
	p.finishWrite(m, jobID, err, true)
}

func (p *Pipeline) finishWrite(m Message, jobID string, err error, ackOnSuccess bool) bool {
	if errors.Is(err, domainmessage.ErrLostRace) {
		logus.Logf(logus.LevelWarn, "delivery state race; job_id=%s", jobID)
		_ = m.Ack()
		return false
	}
	if err != nil {
		_ = m.NackRequeue()
		return false
	}
	if ackOnSuccess {
		_ = m.Ack()
	}
	return true
}

func (p *Pipeline) write(ctx context.Context, update func(context.Context) error) error {
	writeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), p.cfg.StoreRetryBudget)
	defer cancel()
	deadline := p.cfg.Now().Add(p.cfg.StoreRetryBudget)
	for {
		err := update(writeCtx)
		if err == nil || errors.Is(err, domainmessage.ErrLostRace) {
			return err
		}
		remaining := deadline.Sub(p.cfg.Now())
		if remaining <= 0 {
			return err
		}
		delay := p.cfg.BusyBackoff
		if delay > remaining {
			delay = remaining
		}
		if sleepErr := p.cfg.Sleep(writeCtx, delay); sleepErr != nil {
			return err
		}
	}
}

func (p *Pipeline) publish(ctx context.Context, queue, messageID string, body []byte, attempt int) bool {
	for ctx.Err() == nil {
		if err := p.retrier.Publish(ctx, queue, messageID, body, attempt); err == nil {
			return true
		}
		if err := p.cfg.Sleep(ctx, p.cfg.BusyBackoff); err != nil {
			return false
		}
	}
	return false
}

func sleep(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

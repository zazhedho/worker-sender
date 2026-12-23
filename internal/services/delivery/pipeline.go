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
	envelope, valid := p.parseEnvelope(m)
	if !valid {
		return
	}
	job, claimed := p.claim(ctx, m, envelope)
	if !claimed {
		return
	}
	deadline, withinWindow := p.deliveryDeadline(ctx, m, envelope, job)
	if !withinWindow {
		return
	}
	p.processOutcome(ctx, m, envelope, job, deadline, p.handler.Handle(ctx, m.Body()))
}

func (p *Pipeline) parseEnvelope(m Message) (domainmessage.Envelope, bool) {
	envelope, err := domainmessage.ParseEnvelope(m.Body())
	if err != nil {
		logus.Logf(logus.LevelWarn, "delivery rejected to DLQ; reason=invalid envelope")
		_ = m.RejectDiscard()
		return domainmessage.Envelope{}, false
	}
	if envelope.Channel != p.cfg.Channel {
		logus.Logf(logus.LevelWarn, "delivery rejected to DLQ; job_id=%s reason=wrong channel", envelope.JobID)
		_ = m.RejectDiscard()
		return domainmessage.Envelope{}, false
	}
	return envelope, true
}

func (p *Pipeline) claim(ctx context.Context, m Message, envelope domainmessage.Envelope) (domainmessage.Job, bool) {
	retryAttempt, isRetry, validAttempt := m.Attempt()
	if !validAttempt {
		logus.Logf(logus.LevelWarn, "delivery rejected to DLQ; job_id=%s reason=invalid attempt header", envelope.JobID)
		_ = m.RejectDiscard()
		return domainmessage.Job{}, false
	}
	job, claimed, err := p.store.Claim(ctx, p.cfg.Channel, envelope.JobID, retryAttempt, isRetry)
	if err != nil {
		p.backoffAndRequeue(ctx, m, "claim failed", envelope.JobID)
		return domainmessage.Job{}, false
	}
	if !claimed {
		p.handleUnclaimed(ctx, m, envelope.JobID)
		return domainmessage.Job{}, false
	}
	return job, true
}

func (p *Pipeline) handleUnclaimed(ctx context.Context, m Message, jobID string) {
	status, found, err := p.store.Status(ctx, p.cfg.Channel, jobID)
	if err != nil {
		p.backoffAndRequeue(ctx, m, "status lookup failed", jobID)
		return
	}
	if found && (status == string(domainmessage.Sent) || status == string(domainmessage.Failed)) {
		logus.Logf(logus.LevelInfo, "duplicate terminal delivery acked; job_id=%s status=%s", jobID, status)
		_ = m.Ack()
		return
	}
	if found {
		logus.Logf(logus.LevelWarn, "delivery rejected to DLQ; job_id=%s reason=non-terminal status=%s", jobID, status)
	} else {
		logus.Logf(logus.LevelWarn, "delivery rejected to DLQ; job_id=%s reason=not found", jobID)
	}
	_ = m.RejectDiscard()
}

func (p *Pipeline) backoffAndRequeue(ctx context.Context, m Message, operation, jobID string) {
	logus.Logf(logus.LevelWarn, "%s; job_id=%s class=database backoff=%s", operation, jobID, p.cfg.BusyBackoff)
	_ = p.cfg.Sleep(ctx, p.cfg.BusyBackoff)
	_ = m.NackRequeue()
}

func (p *Pipeline) deliveryDeadline(ctx context.Context, m Message, envelope domainmessage.Envelope, job domainmessage.Job) (time.Time, bool) {
	window, ok := p.cfg.Policy.Window(job.Type)
	if !ok {
		logus.Logf(logus.LevelWarn, "permanent failure; job_id=%s class=unknown message type", job.ID)
		p.fail(ctx, m, job.ID, "unknown message type")
		return time.Time{}, false
	}
	deadline := envelope.CreatedAt.Add(window)
	if p.cfg.Now().After(deadline) {
		logus.Logf(logus.LevelWarn, "delivery failed; job_id=%s reason=delivery window exceeded", job.ID)
		p.fail(ctx, m, job.ID, "delivery window exceeded")
		return time.Time{}, false
	}
	return deadline, true
}

func (p *Pipeline) processOutcome(ctx context.Context, m Message, envelope domainmessage.Envelope, job domainmessage.Job, deadline time.Time, outcome domainmessage.Outcome) {
	switch outcome.Kind {
	case domainmessage.OutcomeSent:
		p.handleSent(ctx, m, job, outcome)
	case domainmessage.OutcomePermanent:
		p.handlePermanent(ctx, m, job, outcome)
	case domainmessage.OutcomeTemporary:
		p.handleTemporary(ctx, m, envelope, job, deadline, outcome)
	default:
		logus.Logf(logus.LevelWarn, "delivery requeued; job_id=%s class=unknown outcome", job.ID)
		_ = m.NackRequeue()
	}
}

func (p *Pipeline) handleSent(ctx context.Context, m Message, job domainmessage.Job, outcome domainmessage.Outcome) {
	if outcome.ProviderMessageID == "" {
		logus.Logf(logus.LevelWarn, "delivery sent without provider message ID; job_id=%s class=missing_provider_message_id", job.ID)
	} else {
		logus.Logf(logus.LevelInfo, "delivery sent; job_id=%s provider_message_id=%s", job.ID, outcome.ProviderMessageID)
	}
	err := p.write(ctx, func(writeCtx context.Context) error {
		return p.store.MarkSent(writeCtx, p.cfg.Channel, job.ID, outcome.ProviderMessageID)
	})
	p.finishWrite(m, job.ID, "mark_sent", err, true)
}

func (p *Pipeline) handlePermanent(ctx context.Context, m Message, job domainmessage.Job, outcome domainmessage.Outcome) {
	if outcome.HTTPStatus > 0 {
		logus.Logf(logus.LevelWarn, "permanent failure; job_id=%s class=provider status=%d", job.ID, outcome.HTTPStatus)
	} else {
		logus.Logf(logus.LevelWarn, "permanent failure; job_id=%s class=permanent", job.ID)
	}
	p.fail(ctx, m, job.ID, outcome.Detail)
}

func (p *Pipeline) handleTemporary(ctx context.Context, m Message, envelope domainmessage.Envelope, job domainmessage.Job, deadline time.Time, outcome domainmessage.Outcome) {
	if outcome.HTTPStatus == 401 || outcome.HTTPStatus == 403 {
		logus.Logf(logus.LevelError, "provider auth error; job_id=%s status=%d", job.ID, outcome.HTTPStatus)
	}
	delay := p.cfg.Policy.Delay(job.Attempts)
	if p.cfg.Now().Add(delay).After(deadline) {
		logus.Logf(logus.LevelWarn, "delivery failed; job_id=%s reason=delivery window exceeded class=temporary", job.ID)
		p.fail(ctx, m, job.ID, "delivery window exceeded: "+outcome.Detail)
		return
	}
	err := p.write(ctx, func(writeCtx context.Context) error {
		return p.store.MarkRetrying(writeCtx, p.cfg.Channel, job.ID, outcome.Detail)
	})
	if !p.finishWrite(m, job.ID, "mark_retrying", err, false) {
		return
	}
	delayLabel := domainmessage.DelayLabel(delay)
	if !p.publish(ctx, p.cfg.RetryQueuePrefix+delayLabel, envelope.JobID, m.Body(), job.Attempts) {
		// The job is already retrying, so the header-less main delivery must go to the DLQ.
		_ = m.RejectDiscard()
		return
	}
	logus.Logf(logus.LevelInfo, "retry scheduled; job_id=%s attempt=%d delay=%s", job.ID, job.Attempts, delayLabel)
	_ = m.Ack()
}

func (p *Pipeline) fail(ctx context.Context, m Message, jobID, detail string) {
	err := p.write(ctx, func(writeCtx context.Context) error {
		return p.store.MarkFailed(writeCtx, p.cfg.Channel, jobID, detail)
	})
	p.finishWrite(m, jobID, "mark_failed", err, true)
}

func (p *Pipeline) finishWrite(m Message, jobID, operation string, err error, ackOnSuccess bool) bool {
	if errors.Is(err, domainmessage.ErrLostRace) {
		logus.Logf(logus.LevelWarn, "delivery state race; job_id=%s class=lost_race", jobID)
		_ = m.Ack()
		return false
	}
	if err != nil {
		logus.Logf(logus.LevelError, "message state update exhausted; job_id=%s operation=%s class=database", jobID, operation)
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
	// Broker failures have no retry budget; only shutdown stops this loop.
	for ctx.Err() == nil {
		if err := p.retrier.Publish(ctx, queue, messageID, body, attempt); err == nil {
			return true
		} else {
			logus.Logf(logus.LevelWarn, "retry publish failed; job_id=%s attempt=%d class=broker backoff=%s", messageID, attempt, p.cfg.BusyBackoff)
		}
		if err := p.cfg.Sleep(ctx, p.cfg.BusyBackoff); err != nil {
			logus.Logf(logus.LevelWarn, "retry publish stopped; job_id=%s attempt=%d class=shutdown", messageID, attempt)
			return false
		}
	}
	logus.Logf(logus.LevelWarn, "retry publish stopped; job_id=%s attempt=%d class=shutdown", messageID, attempt)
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

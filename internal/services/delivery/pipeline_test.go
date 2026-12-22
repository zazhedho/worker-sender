package delivery

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	domainemail "worker-sender/internal/domain/email"
	domainmessage "worker-sender/internal/domain/message"
)

func TestInvalidEnvelopeIsRejected(t *testing.T) {
	store, retrier, handler, msg := testParts([]byte("bad envelope"), 0, false)
	newTestPipeline(store, retrier, handler, newTestClock()).Process(context.Background(), msg)
	if msg.rejected != 1 || handler.calls != 0 || store.claimCalls != 0 {
		t.Fatalf("rejected=%d handler=%d claims=%d", msg.rejected, handler.calls, store.claimCalls)
	}
}

func TestWrongChannelIsRejected(t *testing.T) {
	store, retrier, handler, msg := testParts(testEnvelope(t, "whatsapp", "otp", time.Now()), 0, false)
	newTestPipeline(store, retrier, handler, newTestClock()).Process(context.Background(), msg)
	if msg.rejected != 1 || store.claimCalls != 0 {
		t.Fatalf("rejected=%d claims=%d", msg.rejected, store.claimCalls)
	}
}

func TestInvalidAttemptHeaderIsRejected(t *testing.T) {
	store, retrier, handler, msg := testParts(testEnvelope(t, "email", "otp", time.Now()), 0, true)
	msg.invalidAttempt = true
	newTestPipeline(store, retrier, handler, newTestClock()).Process(context.Background(), msg)
	if msg.rejected != 1 || msg.acked != 0 || store.claimCalls != 0 || handler.calls != 0 {
		t.Fatalf("rejected=%d acked=%d claims=%d handler=%d", msg.rejected, msg.acked, store.claimCalls, handler.calls)
	}
}

func TestDuplicateOfSentIsAcked(t *testing.T) {
	for _, status := range []string{"sent", "failed"} {
		t.Run(status, func(t *testing.T) {
			store, retrier, handler, msg := testParts(testEnvelope(t, "email", "otp", time.Now()), 0, false)
			store.status = status
			newTestPipeline(store, retrier, handler, newTestClock()).Process(context.Background(), msg)
			if msg.acked != 1 || handler.calls != 0 || msg.rejected != 0 {
				t.Fatalf("acked=%d rejected=%d handler=%d", msg.acked, msg.rejected, handler.calls)
			}
		})
	}
}

func TestProcessingDuplicateGoesToDLQ(t *testing.T) {
	store, retrier, handler, msg := testParts(testEnvelope(t, "email", "otp", time.Now()), 0, false)
	store.status = "processing"
	newTestPipeline(store, retrier, handler, newTestClock()).Process(context.Background(), msg)
	if msg.rejected != 1 || msg.acked != 0 || handler.calls != 0 {
		t.Fatalf("rejected=%d acked=%d handler=%d", msg.rejected, msg.acked, handler.calls)
	}
}

func TestUnknownMessageTypeIsFailedAndAcked(t *testing.T) {
	store, retrier, handler, msg := testParts(testEnvelope(t, "email", "unknown", time.Now()), 0, false)
	store.claimed = true
	store.job = domainmessage.Job{ID: testJobID, Type: "unknown", Attempts: 1}
	newTestPipeline(store, retrier, handler, newTestClock()).Process(context.Background(), msg)
	if store.failed != 1 || store.lastError != "unknown message type" || msg.acked != 1 || handler.calls != 0 {
		t.Fatalf("failed=%d detail=%q acked=%d handler=%d", store.failed, store.lastError, msg.acked, handler.calls)
	}
}

func TestExpiredOTPIsFailedWithoutSending(t *testing.T) {
	clock := newTestClock()
	created := clock.now.Add(-11 * time.Minute)
	store, retrier, handler, msg := testParts(testEnvelope(t, "email", "otp", created), 0, false)
	store.claimed = true
	store.job = domainmessage.Job{ID: testJobID, Type: "otp", Attempts: 1}
	newTestPipeline(store, retrier, handler, clock).Process(context.Background(), msg)
	if store.lastError != "delivery window exceeded" || handler.calls != 0 || msg.acked != 1 {
		t.Fatalf("detail=%q handler=%d acked=%d", store.lastError, handler.calls, msg.acked)
	}
}

func TestSentMarksAndAcks(t *testing.T) {
	store, retrier, handler, msg := claimedParts(testEnvelope(t, "email", "otp", time.Now()), 1, domainmessage.Outcome{Kind: domainmessage.OutcomeSent, ProviderMessageID: "provider-1"})
	newTestPipeline(store, retrier, handler, newTestClock()).Process(context.Background(), msg)
	if store.markSent != 1 || store.providerID != "provider-1" || msg.acked != 1 || msg.rejected != 0 {
		t.Fatalf("markSent=%d provider=%q acked=%d rejected=%d", store.markSent, store.providerID, msg.acked, msg.rejected)
	}
}

func TestMarkSentRetriedThenNackRequeue(t *testing.T) {
	store, retrier, handler, msg := claimedParts(testEnvelope(t, "email", "otp", time.Now()), 1, domainmessage.Outcome{Kind: domainmessage.OutcomeSent})
	store.markSentErrors = []error{errors.New("database unavailable"), errors.New("database unavailable"), errors.New("database unavailable")}
	clock := newTestClock()
	newTestPipeline(store, retrier, handler, clock).Process(context.Background(), msg)
	if store.markSent < 2 || msg.requeued != 1 || msg.acked != 0 || len(clock.sleeps) < 1 {
		t.Fatalf("markSent=%d requeued=%d acked=%d sleeps=%d", store.markSent, msg.requeued, msg.acked, len(clock.sleeps))
	}
}

func TestPermanentOutcomeMarksFailedAndAcks(t *testing.T) {
	store, retrier, handler, msg := claimedParts(testEnvelope(t, "email", "otp", time.Now()), 1, domainmessage.Outcome{Kind: domainmessage.OutcomePermanent, Detail: "bad request"})
	newTestPipeline(store, retrier, handler, newTestClock()).Process(context.Background(), msg)
	if store.lastError != "bad request" || store.failed != 1 || msg.acked != 1 {
		t.Fatalf("detail=%q failed=%d acked=%d", store.lastError, store.failed, msg.acked)
	}
}

func TestTemporaryBeyondWindowFails(t *testing.T) {
	clock := newTestClock()
	created := clock.now.Add(-9*time.Minute - 30*time.Second)
	store, retrier, handler, msg := claimedParts(testEnvelope(t, "email", "otp", created), 3, domainmessage.Outcome{Kind: domainmessage.OutcomeTemporary, Detail: "busy"})
	newTestPipeline(store, retrier, handler, clock).Process(context.Background(), msg)
	if store.lastError != "delivery window exceeded: busy" || store.failed != 1 || msg.acked != 1 || retrier.calls != 0 {
		t.Fatalf("detail=%q failed=%d acked=%d publishes=%d", store.lastError, store.failed, msg.acked, retrier.calls)
	}
}

func TestRetryPublishesFreshAttemptAndAcks(t *testing.T) {
	store, retrier, handler, msg := claimedParts(testEnvelope(t, "email", "otp", time.Now()), 3, domainmessage.Outcome{Kind: domainmessage.OutcomeTemporary, Detail: "busy"})
	newTestPipeline(store, retrier, handler, newTestClock()).Process(context.Background(), msg)
	if store.retrying != 1 || retrier.calls != 1 || retrier.queue != "message.email.retry.1m" || retrier.attempt != 3 || msg.acked != 1 {
		t.Fatalf("retrying=%d publishes=%d queue=%q attempt=%d acked=%d", store.retrying, retrier.calls, retrier.queue, retrier.attempt, msg.acked)
	}
}

func TestRetryPublishWaitsUntilSuccess(t *testing.T) {
	store, retrier, handler, msg := claimedParts(testEnvelope(t, "email", "otp", time.Now()), 1, domainmessage.Outcome{Kind: domainmessage.OutcomeTemporary, Detail: "busy"})
	retrier.errors = []error{errors.New("not ready"), errors.New("not ready")}
	clock := newTestClock()
	newTestPipeline(store, retrier, handler, clock).Process(context.Background(), msg)
	if retrier.calls != 3 || msg.acked != 1 || msg.requeued != 0 || len(clock.sleeps) != 2 {
		t.Fatalf("publishes=%d acked=%d requeued=%d sleeps=%d", retrier.calls, msg.acked, msg.requeued, len(clock.sleeps))
	}
}

func TestClaimErrorBacksOffAndRequeues(t *testing.T) {
	store, retrier, handler, msg := testParts(testEnvelope(t, "email", "otp", time.Now()), 0, false)
	store.claimErr = errors.New("database unavailable")
	clock := newTestClock()
	newTestPipeline(store, retrier, handler, clock).Process(context.Background(), msg)
	if msg.requeued != 1 || msg.acked != 0 || len(clock.sleeps) != 1 || clock.sleeps[0] != time.Second {
		t.Fatalf("requeued=%d acked=%d sleeps=%v", msg.requeued, msg.acked, clock.sleeps)
	}
}

func TestRetryMessageUsesAttemptHeader(t *testing.T) {
	store, retrier, handler, msg := claimedParts(testEnvelope(t, "email", "otp", time.Now()), 3, domainmessage.Outcome{Kind: domainmessage.OutcomeSent})
	msg.attempt, msg.hasAttempt = 2, true
	newTestPipeline(store, retrier, handler, newTestClock()).Process(context.Background(), msg)
	if store.retryAttempt != 2 || !store.isRetry || msg.acked != 1 {
		t.Fatalf("retryAttempt=%d isRetry=%t acked=%d", store.retryAttempt, store.isRetry, msg.acked)
	}
}

func TestStatusErrorBacksOffAndRequeues(t *testing.T) {
	store, retrier, handler, msg := testParts(testEnvelope(t, "email", "otp", time.Now()), 0, false)
	store.statusErr = errors.New("database unavailable")
	clock := newTestClock()
	newTestPipeline(store, retrier, handler, clock).Process(context.Background(), msg)
	if msg.requeued != 1 || len(clock.sleeps) != 1 || store.statusCalls != 1 {
		t.Fatalf("requeued=%d statusCalls=%d sleeps=%d", msg.requeued, store.statusCalls, len(clock.sleeps))
	}
}

func TestMarkFailedLostRaceIsAcked(t *testing.T) {
	store, retrier, handler, msg := claimedParts(testEnvelope(t, "email", "otp", time.Now()), 1, domainmessage.Outcome{Kind: domainmessage.OutcomePermanent, Detail: "bad request"})
	store.markFailedErrors = []error{domainmessage.ErrLostRace}
	newTestPipeline(store, retrier, handler, newTestClock()).Process(context.Background(), msg)
	if msg.acked != 1 || msg.requeued != 0 || store.failed != 1 {
		t.Fatalf("acked=%d requeued=%d failed=%d", msg.acked, msg.requeued, store.failed)
	}
}

func TestMarkFailedRetriesThenNackRequeue(t *testing.T) {
	store, retrier, handler, msg := claimedParts(testEnvelope(t, "email", "otp", time.Now()), 1, domainmessage.Outcome{Kind: domainmessage.OutcomePermanent, Detail: "bad request"})
	store.markFailedErrors = []error{errors.New("database unavailable"), errors.New("database unavailable"), errors.New("database unavailable")}
	newTestPipeline(store, retrier, handler, newTestClock()).Process(context.Background(), msg)
	if store.failed < 2 || msg.requeued != 1 || msg.acked != 0 {
		t.Fatalf("failed=%d requeued=%d acked=%d", store.failed, msg.requeued, msg.acked)
	}
}

func TestRetryPublishCancelledRejectsToDLQ(t *testing.T) {
	store, retrier, handler, msg := claimedParts(testEnvelope(t, "email", "otp", time.Now()), 1, domainmessage.Outcome{Kind: domainmessage.OutcomeTemporary, Detail: "busy"})
	retrier.errors = []error{errors.New("publisher unavailable")}
	ctx, cancel := context.WithCancel(context.Background())
	pipeline := New(Config{
		Channel: "email", Policy: domainemail.Policy(), RetryQueuePrefix: "message.email.retry.",
		Now: time.Now, StoreRetryBudget: time.Second, BusyBackoff: time.Millisecond,
		Sleep: func(context.Context, time.Duration) error { cancel(); return ctx.Err() },
	}, store, retrier, handler)
	pipeline.Process(ctx, msg)
	if store.retrying != 1 || msg.rejected != 1 || msg.requeued != 0 || msg.acked != 0 {
		t.Fatalf("retrying=%d rejected=%d requeued=%d acked=%d", store.retrying, msg.rejected, msg.requeued, msg.acked)
	}
}

const testJobID = "0193f6c2-0000-7000-8000-000000000001"

func testEnvelope(t *testing.T, channel, typ string, created time.Time) []byte {
	t.Helper()
	raw, err := json.Marshal(domainmessage.Envelope{SchemaVersion: 1, JobID: testJobID, Channel: channel, Type: typ, CreatedAt: created})
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func testParts(body []byte, attempt int, hasAttempt bool) (*testStore, *testRetrier, *testHandler, *testMessage) {
	return &testStore{}, &testRetrier{}, &testHandler{outcome: domainmessage.Outcome{Kind: domainmessage.OutcomeSent}},
		&testMessage{body: body, attempt: attempt, hasAttempt: hasAttempt}
}

func claimedParts(body []byte, attempts int, outcome domainmessage.Outcome) (*testStore, *testRetrier, *testHandler, *testMessage) {
	store, retrier, handler, msg := testParts(body, 0, false)
	store.claimed = true
	store.job = domainmessage.Job{ID: testJobID, Type: "otp", Attempts: attempts}
	handler.outcome = outcome
	return store, retrier, handler, msg
}

func newTestPipeline(store *testStore, retrier *testRetrier, handler *testHandler, clock *testClock) *Pipeline {
	return New(Config{
		Channel: "email", Policy: domainemail.Policy(), RetryQueuePrefix: "message.email.retry.",
		Now: func() time.Time { return clock.now }, Sleep: clock.sleep,
		StoreRetryBudget: 2 * time.Second, BusyBackoff: time.Second,
	}, store, retrier, handler)
}

type testClock struct {
	now    time.Time
	sleeps []time.Duration
}

func newTestClock() *testClock {
	return &testClock{now: time.Now().UTC()}
}

func (c *testClock) sleep(ctx context.Context, delay time.Duration) error {
	c.sleeps = append(c.sleeps, delay)
	if err := ctx.Err(); err != nil {
		return err
	}
	c.now = c.now.Add(delay)
	return nil
}

type testMessage struct {
	body                      []byte
	attempt                   int
	hasAttempt                bool
	invalidAttempt            bool
	acked, requeued, rejected int
}

func (m *testMessage) Body() []byte { return m.body }
func (m *testMessage) Attempt() (int, bool, bool) {
	return m.attempt, m.hasAttempt, !m.invalidAttempt
}
func (m *testMessage) Ack() error           { m.acked++; return nil }
func (m *testMessage) NackRequeue() error   { m.requeued++; return nil }
func (m *testMessage) RejectDiscard() error { m.rejected++; return nil }

type testStore struct {
	claimed                          bool
	job                              domainmessage.Job
	claimErr, statusErr              error
	status                           string
	claimCalls, statusCalls          int
	retryAttempt                     int
	isRetry                          bool
	markSent, retrying, failed       int
	providerID, lastError            string
	markSentErrors, markFailedErrors []error
}

func (s *testStore) Claim(_ context.Context, _, _ string, retryAttempt int, isRetry bool) (domainmessage.Job, bool, error) {
	s.claimCalls++
	s.retryAttempt, s.isRetry = retryAttempt, isRetry
	return s.job, s.claimed, s.claimErr
}
func (s *testStore) Status(context.Context, string, string) (string, bool, error) {
	s.statusCalls++
	return s.status, s.status != "", s.statusErr
}
func (s *testStore) MarkSent(_ context.Context, _, _ string, providerID string) error {
	s.markSent++
	s.providerID = providerID
	return nextTestError(&s.markSentErrors)
}
func (s *testStore) MarkRetrying(_ context.Context, _, _, detail string) error {
	s.retrying++
	s.lastError = detail
	return nil
}
func (s *testStore) MarkFailed(_ context.Context, _, _, detail string) error {
	s.failed++
	s.lastError = detail
	return nextTestError(&s.markFailedErrors)
}

type testRetrier struct {
	calls     int
	queue     string
	messageID string
	body      []byte
	attempt   int
	errors    []error
}

func (r *testRetrier) Publish(_ context.Context, queue, messageID string, body []byte, attempt int) error {
	r.calls++
	r.queue, r.messageID, r.body, r.attempt = queue, messageID, body, attempt
	return nextTestError(&r.errors)
}

type testHandler struct {
	calls   int
	outcome domainmessage.Outcome
}

func (h *testHandler) Handle(context.Context, []byte) domainmessage.Outcome {
	h.calls++
	return h.outcome
}

func nextTestError(errors *[]error) error {
	if len(*errors) == 0 {
		return nil
	}
	err := (*errors)[0]
	*errors = (*errors)[1:]
	return err
}

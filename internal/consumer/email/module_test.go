package email

import (
	"testing"

	domainemail "worker-sender/internal/domain/email"
)

func TestEmailModuleRetryQueues(t *testing.T) {
	queues := retryQueues(domainemail.Policy())
	wantNames := []string{
		"message.email.retry.10s", "message.email.retry.30s", "message.email.retry.1m", "message.email.retry.2m",
		"message.email.retry.5m", "message.email.retry.15m", "message.email.retry.30m", "message.email.retry.1h",
	}
	if len(queues) != len(wantNames) {
		t.Fatalf("retry queue count = %d, want %d", len(queues), len(wantNames))
	}
	for i, queue := range queues {
		if queue.Name != wantNames[i] || queue.TTL != domainemail.Policy().Delays[i] {
			t.Fatalf("retry queue %d = %+v, want %q with policy TTL", i, queue, wantNames[i])
		}
	}
}

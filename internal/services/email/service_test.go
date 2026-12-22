package email

import (
	"context"
	"errors"
	"strings"
	"testing"
	"unicode/utf8"

	domainemail "worker-sender/internal/domain/email"
	domainmessage "worker-sender/internal/domain/message"
)

func TestClassifyTable(t *testing.T) {
	tests := []struct {
		name    string
		status  int
		timeout bool
		err     error
		want    domainmessage.OutcomeKind
	}{
		{name: "200", status: 200, want: domainmessage.OutcomeSent},
		{name: "201", status: 201, want: domainmessage.OutcomeSent},
		{name: "400", status: 400, want: domainmessage.OutcomePermanent},
		{name: "401", status: 401, want: domainmessage.OutcomeTemporary},
		{name: "402", status: 402, want: domainmessage.OutcomePermanent},
		{name: "403", status: 403, want: domainmessage.OutcomeTemporary},
		{name: "404", status: 404, want: domainmessage.OutcomePermanent},
		{name: "413", status: 413, want: domainmessage.OutcomePermanent},
		{name: "422", status: 422, want: domainmessage.OutcomePermanent},
		{name: "429", status: 429, want: domainmessage.OutcomeTemporary},
		{name: "500", status: 500, want: domainmessage.OutcomeTemporary},
		{name: "503", status: 503, want: domainmessage.OutcomeTemporary},
		{name: "timeout", timeout: true, want: domainmessage.OutcomeTemporary},
		{name: "network", err: errors.New("connection reset"), want: domainmessage.OutcomeTemporary},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := Classify(test.status, test.timeout, test.err); got != test.want {
				t.Fatalf("Classify = %v, want %v", got, test.want)
			}
		})
	}
}

func TestHandleInvalidPayloadIsPermanent(t *testing.T) {
	provider := &providerStub{}
	outcome := NewService(provider).Handle(context.Background(), []byte("not json"))
	if outcome.Kind != domainmessage.OutcomePermanent || outcome.Detail != "invalid payload" || provider.calls != 0 {
		t.Fatalf("Handle = %+v, provider calls = %d", outcome, provider.calls)
	}
}

func TestSanitizeRemovesRecipient(t *testing.T) {
	got := Sanitize("invalid email Person@Example.com\n\x00", "person@example.com")
	if strings.Contains(strings.ToLower(got), "person@example.com") || !strings.Contains(got, "[recipient]") || strings.ContainsAny(got, "\n\x00") {
		t.Fatalf("Sanitize = %q", got)
	}
}

func TestSanitizeTruncates300(t *testing.T) {
	got := Sanitize(strings.Repeat("é", 400), "person@example.com")
	if count := utf8.RuneCountInString(got); count != 300 {
		t.Fatalf("Sanitize returned %d runes, want 300", count)
	}
}

type providerStub struct{ calls int }

func (p *providerStub) Send(context.Context, domainemail.PayloadV1) domainmessage.Outcome {
	p.calls++
	return domainmessage.Outcome{Kind: domainmessage.OutcomeSent, Detail: "ok"}
}

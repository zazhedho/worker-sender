package email

import (
	"context"

	domainemail "worker-sender/internal/domain/email"
	domainmessage "worker-sender/internal/domain/message"
)

type Service struct{ provider Provider }

func NewService(provider Provider) *Service { return &Service{provider: provider} }

func (s *Service) Handle(ctx context.Context, raw []byte) domainmessage.Outcome {
	payload, err := domainemail.DecodePayloadV1(raw)
	if err != nil {
		return domainmessage.Outcome{Kind: domainmessage.OutcomePermanent, Detail: "invalid payload"}
	}
	outcome := s.provider.Send(ctx, payload)
	outcome.Detail = Sanitize(outcome.Detail, payload.To)
	return outcome
}

func Classify(status int, timeout bool, err error) domainmessage.OutcomeKind {
	if status >= 200 && status < 300 {
		return domainmessage.OutcomeSent
	}
	if timeout || status == 401 || status == 403 || status == 429 || (status >= 500 && status < 600) {
		return domainmessage.OutcomeTemporary
	}
	if status >= 400 && status < 500 {
		return domainmessage.OutcomePermanent
	}
	if err != nil {
		return domainmessage.OutcomeTemporary
	}
	return domainmessage.OutcomePermanent
}

package email

import (
	"context"

	domainemail "worker-sender/internal/domain/email"
	domainmessage "worker-sender/internal/domain/message"
)

type Provider interface {
	Send(ctx context.Context, payload domainemail.PayloadV1) domainmessage.Outcome
}

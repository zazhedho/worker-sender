package email

import (
	"context"
	"errors"
	"fmt"
	"time"

	domainemail "worker-sender/internal/domain/email"
	domainmessage "worker-sender/internal/domain/message"
	"worker-sender/internal/infrastructure/brevo"
	"worker-sender/internal/infrastructure/rabbitmq"
	"worker-sender/internal/services/delivery"
	emailservice "worker-sender/internal/services/email"
)

func retryQueues(policy domainmessage.Policy) []rabbitmq.RetryQueue {
	queues := make([]rabbitmq.RetryQueue, 0, len(policy.Delays))
	for _, delay := range policy.Delays {
		label := domainmessage.DelayLabel(delay)
		queues = append(queues, rabbitmq.RetryQueue{Name: "message.email.retry." + label, TTL: delay})
	}
	return queues
}

func QueueNames(policy domainmessage.Policy) []string {
	queues := retryQueues(policy)
	names := make([]string, 1, len(queues)+1)
	names[0] = "message.email"
	for _, queue := range queues {
		names = append(names, queue.Name)
	}
	return names
}

type providerAdapter struct{ client *brevo.Client }

func (p providerAdapter) Send(ctx context.Context, payload domainemail.PayloadV1) domainmessage.Outcome {
	replyTo := ""
	if payload.ReplyTo != nil {
		replyTo = *payload.ReplyTo
	}
	attachments := make([]brevo.Attachment, 0, len(payload.Attachments))
	for _, attachment := range payload.Attachments {
		attachments = append(attachments, brevo.Attachment{Name: attachment.Name, ContentBase64: attachment.ContentBase64})
	}
	messageID, err := p.client.Send(ctx, brevo.Email{
		FromEmail: payload.From.Email, FromName: payload.From.Name, To: payload.To, ReplyTo: replyTo,
		Subject: payload.Subject, Text: payload.TextBody, HTML: payload.HTMLBody, Attachments: attachments,
	})
	if err == nil {
		return domainmessage.Outcome{Kind: domainmessage.OutcomeSent, ProviderMessageID: messageID}
	}
	status, timeout, detail := 0, false, err.Error()
	var providerErr *brevo.Error
	if errors.As(err, &providerErr) {
		status, timeout, detail = providerErr.Status, providerErr.Timeout, providerErr.Message
		if status == 401 || status == 403 {
			detail = fmt.Sprintf("provider auth error (HTTP %d)", status)
		}
	}
	return domainmessage.Outcome{Kind: emailservice.Classify(status, timeout, err), Detail: detail, HTTPStatus: status}
}

func newPipeline(policy domainmessage.Policy, timeout time.Duration, apiKey, baseURL, rabbitURL string, concurrency int, store delivery.Store) (*delivery.Pipeline, *rabbitmq.RetryPublisher, *rabbitmq.Consumer) {
	client := brevo.NewClientWithBaseURL(baseURL, apiKey, timeout)
	service := emailservice.NewService(providerAdapter{client: client})
	retrier := rabbitmq.NewRetryPublisher(rabbitURL)
	pipeline := delivery.New(delivery.Config{
		Channel: "email", Policy: policy, RetryQueuePrefix: "message.email.retry.",
		StoreRetryBudget: 30 * time.Second, BusyBackoff: 5 * time.Second,
	}, store, retrier, service)
	return pipeline, retrier, rabbitmq.NewConsumer(rabbitURL, rabbitmq.ConsumerSpec{
		Queue: "message.email", MainRoutingKey: "message.email.v1",
		Prefetch: concurrency, Concurrency: concurrency, RetryQueues: retryQueues(policy),
	})
}

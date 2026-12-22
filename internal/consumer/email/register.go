package email

import (
	"context"
	"time"

	"worker-sender/internal/consumer/module"
	domainemail "worker-sender/internal/domain/email"
	domainmessage "worker-sender/internal/domain/message"
	queuehandler "worker-sender/internal/handlers/queue"
	"worker-sender/internal/infrastructure/rabbitmq"
	"worker-sender/internal/repositories/message"
)

func Register(deps module.Deps) error {
	return RegisterWithPolicy(domainemail.Policy())(deps)
}

func RegisterWithPolicy(policy domainmessage.Policy) func(module.Deps) error {
	return func(deps module.Deps) error {
		pipeline, retrier, consumer := newPipeline(
			policy, deps.Config.Brevo.Timeout, deps.Config.Brevo.APIKey, deps.Config.Brevo.BaseURL,
			deps.Config.RabbitMQ.URL, deps.Config.Worker.Concurrency, message.NewRepository(deps.DB),
		)
		ctx, cancel := context.WithCancel(context.Background())
		deps.Lifecycle.OnDrain(cancel)
		deps.Lifecycle.OnClose("retry-publisher", retrier.Close)
		deps.Lifecycle.OnClose("email-consumer", consumer.Stop)
		deps.Readiness.Add("email-consumer", func(context.Context) error { return consumer.Ready() })
		go consumer.Run(ctx, func(ctx context.Context, delivery rabbitmq.Delivery) {
			pipeline.Process(ctx, queuehandler.NewMessage(delivery))
		})
		return nil
	}
}

func RegisterWithRetryDelays(delays ...time.Duration) func(module.Deps) error {
	policy := domainemail.Policy()
	policy.Delays = append([]time.Duration(nil), delays...)
	return RegisterWithPolicy(policy)
}

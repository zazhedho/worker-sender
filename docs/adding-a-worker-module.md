# Adding a worker module

Use the email module as the channel example. Keep queue and provider details inside `internal/consumer/<channel>`; the delivery pipeline and database repository stay channel-neutral.

1. Add the channel payload type, strict decoder, and delivery windows and retry delays under `internal/domain/<channel>`.
2. Add a service with `Handle(ctx, raw)`, a provider port, and provider classification and error sanitization under `internal/services/<channel>`.
3. Add the provider HTTP client under `internal/infrastructure/<provider>`. Test requests and errors with `httptest`.
4. Add `internal/consumer/<channel>/wire.go`, `register.go`, and `module_test.go`. Adapt provider payloads to the service, build the delivery pipeline, and derive retry queues from the channel policy using `message.<channel>.retry.<label>` names. Pass policy through the module registration constructor; do not expose a mutable package-level policy.
5. Add a queue handler under `internal/handlers/queue` if the channel needs a distinct message adapter. Keep it independent of RabbitMQ and the delivery service.
6. Add the module and its queue names to `internal/consumer/modules.go` so startup logs show its queues. Register drain and close hooks so consumers stop before publishers close, and add a readiness check.
7. Copy or update the message contract and database contract documentation. Add unit, broker, repository, and end-to-end tests for claim races, duplicate delivery, delivery windows, retry headers, and shutdown.

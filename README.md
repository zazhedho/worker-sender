# worker-sender

`worker-sender` consumes persistent `message.email.v1` messages from RabbitMQ, sends them through Brevo, and updates the shared `messages` table in PostgreSQL. `service-sender` owns that schema and its migrations; workers do not run migrations.

## Configuration

Copy `.env.example` to `.env` for a local Compose deployment, then set the database, RabbitMQ, and Brevo credentials. `APP_ENV` is required and has no default. The production database host is `10.20.1.146`; use `DB_SSLMODE=require`. RabbitMQ is reached through `host.docker.internal:5672` from the container.

`DATABASE_URL` can replace the `DB_HOST`, `DB_PORT`, `DB_USERNAME`, `DB_PASS`, `DB_NAME`, and `DB_SSLMODE` fields. The remaining settings are `APP_NAME`, `APP_ENV`, `APP_TIMEZONE`, `DB_MAX_OPEN_CONNS`, `DB_MAX_IDLE_CONNS`, `RABBITMQ_URL`, `BREVO_API_KEY`, `BREVO_BASE_URL`, `BREVO_TIMEOUT`, `WORKER_CONCURRENCY`, `SHUTDOWN_TIMEOUT`, and `HEALTH_ADDR`.

## Run

With configuration exported in the environment:

```sh
go run ./cmd/worker
```

The health server serves `/healthz` and `/readyz` on `HEALTH_ADDR`. The worker uses the durable `message.email` queue and its matching retry queues.

## Tests

Unit tests use `httptest` for Brevo. Integration tests require disposable PostgreSQL and RabbitMQ containers. Set `WORKER_SENDER_TEST_DATABASE_URL` and `WORKER_SENDER_TEST_RABBITMQ_URL`, then run:

```sh
go test -race -count=1 -p 1 ./...
```

`make lint` runs the configured Go linter. Install the repository's commit and push checks with `make hook-install`; commits run lint, and pushes run lint and tests.

## Deploy

The build workflow publishes `ghcr.io/<owner>/worker-sender` for AMD64 and ARM64 when `main` changes. The deploy workflow targets the ARM64 `vps-worker` host and needs these GitHub environment secrets:

- `VPS_WORKER_HOST`
- `VPS_WORKER_USER`
- `VPS_WORKER_SSH_KEY`

Install `compose.yml` and a configured `.env` in `/opt/apps/worker-sender` on the VPS, then run `docker compose up -d` there. The Compose service does not publish the health port.

## Operations

An entry in `message.email.dlq` can be a duplicate or a stale delivery. A RabbitMQ blip can leave a stale DLQ copy while a retry succeeds. Check `messages.status` first: `sent` and `failed` are terminal; other statuses need operator review.

If a job remains `processing` after a worker crash, search worker logs by `job_id`. After Brevo accepts a send, the log includes `provider_message_id`; use it to confirm whether the provider accepted the email before deciding how to handle the row.

If shutdown interrupts a retry publish, the row remains `retrying` and the message is dead-lettered. An operator must republish it with its matching `x-sender-attempt` value after checking the row and provider state.

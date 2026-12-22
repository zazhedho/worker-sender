# worker-sender Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking. The owner has already approved this plan: do not stop to ask for confirmation before starting or between tasks.

**Goal:** Build `worker-sender`, the RabbitMQ consumer that sends `message.email.v1` jobs through Brevo and updates `messages` status in the shared Postgres database, structured as the template for future workers.

**Architecture:** A starter-kit-shaped Go service. A channel-neutral delivery pipeline (`internal/services/delivery`) does envelope parsing, claim, delivery window, retry scheduling, status updates and ack/nack. Channel modules (`internal/consumer/<channel>`) only decode their payload and call their provider. RabbitMQ consumer, retry publisher and retry topology live in `internal/infrastructure/rabbitmq`.

**Tech Stack:** Go 1.27, `github.com/rabbitmq/amqp091-go` v1.17.0, GORM + `gorm.io/driver/postgres`, `github.com/gin-gonic/gin` (health only), `github.com/zazhedho/gokit` v0.5.0, `github.com/zazhedho/logus` v0.3.0, Docker.

**Spec:** `docs/superpowers/specs/2026-12-22-worker-sender-design.md` (Indonesian). Contracts it implements: `../service-sender/docs/contracts/worker-db.md`, `../service-sender/docs/contracts/message.email.v1.md`, `../service-sender/docs/contracts/message.email.v1.schema.json`.

**Reference code:** `../service-sender` on branch `refactor/sender-publisher` is the pattern to copy (layout, config style, `internal/router/module`, `internal/app`, `internal/architecture`, `internal/infrastructure/rabbitmq/publisher.go`, `internal/testutil/pgtest`, Makefile, `.golangci.yml`, Dockerfile, workflows). Old Brevo client for reference: `git -C ../service-sender show 4b4b856:pkg/mailer/brevo_api.go`.

## Global Constraints

- Never read any `.env` file. `.env.example` is fine.
- Stage files by explicit path only; never `git add -A`, `--all` or `.`. Never `git stash`.
- Conventional Commits, no attribution or co-author lines.
- `worker-sender` is a new local repo at `/Users/zaqiakhana/Code/Project/worker-sender` (`git init -b main`). Do **not** create a GitHub repo, add a remote or push it; the owner does that. In `service-sender` (Task 0) push only to `refactor/sender-publisher`; never touch `main`, never merge, never deploy, never edit `.github/workflows` there.
- Module path `worker-sender`. Same dependency versions as `../service-sender/go.mod`; no new dependencies beyond those listed in Tech Stack plus `github.com/google/uuid`, `github.com/joho/godotenv` and `github.com/jackc/pgx/v5` (all already used by service-sender). No golang-migrate: `pgtest` reads the copied `*.up.sql` files and `Exec`s each one (no args, so pgx uses the simple protocol for multi-statement files).
- Domain packages may import only the standard library (validate UUIDs with the standard library, not `google/uuid`).
- Run integration tests with `-p 1` (packages share a broker and database).
- Queue `message.email`, routing key `message.email.v1`, exchange `messages`, DLX `messages.dlx`, DLQ `message.email.dlq` (declared by service-sender; the worker only declares the main queue passively).
- Retry exchange `messages.retry` (direct, durable). Retry queues `message.<channel>.retry.<label>` with args `x-queue-type=quorum`, `x-message-ttl=<ms>`, `x-dead-letter-exchange=messages`, `x-dead-letter-routing-key=message.<channel>.v1`, `x-dead-letter-strategy=at-least-once`, `x-overflow=reject-publish`; bound to `messages.retry` with routing key = queue name.
- Email retry delays: `10s, 30s, 1m, 2m, 5m, 15m, 30m, 1h` (labels exactly these strings); attempts beyond the list reuse `1h`.
- Delivery window from payload `created_at`: `otp` and `password_reset` 10 minutes; `campaign`, `info`, `notification` 6 hours.
- Retry header `x-sender-attempt` (integer) = the `attempts` value of the job when the retry was scheduled. Retries are published with fresh headers (never copy `x-death` or other delivery headers), `mandatory=true`, publisher confirms, returned messages count as failure.
- `last_error` ≤ 1000 chars; provider detail inside it ≤ 300 chars; never contains email body, attachments, OTP codes, reset URLs, API keys or the recipient address.
- Env: `APP_ENV` (required, no default), `DATABASE_URL` or `DB_HOST/DB_PORT/DB_USERNAME/DB_PASS/DB_NAME/DB_SSLMODE`, `RABBITMQ_URL`, `BREVO_API_KEY`, `BREVO_BASE_URL` (default `https://api.brevo.com`; tests point it at httptest), `BREVO_TIMEOUT` (default `15s`), `WORKER_CONCURRENCY` (default `4`), `SHUTDOWN_TIMEOUT` (default `60s`, must be ≥ `BREVO_TIMEOUT` + `30s` + `5s`), `HEALTH_ADDR` (default `0.0.0.0:8080`).
- Docker `stop_grace_period: 75s`. Image `ghcr.io/<owner>/worker-sender`, platforms `linux/amd64,linux/arm64`; deploy target is `vps-worker` (arm64) only.
- Integration tests skip unless `WORKER_SENDER_TEST_DATABASE_URL` / `WORKER_SENDER_TEST_RABBITMQ_URL` are set. Run them against throwaway Docker containers before finishing.

## Review Focus

1. An OTP claimed after its 10-minute window must end `failed` with `last_error = "delivery window exceeded"` and Brevo must not be called — test in Task 6.
2. A duplicate delivery of a job already `sent` must be acked without a second Brevo call — test in Task 6 and Task 8 (integration).
3. SIGTERM while a send is in flight must let it finish and record `sent` before exit — test in Task 8.
4. A Brevo error body that echoes the recipient address must not leak it into `last_error` — test in Task 5.
5. A broker connection drop mid-run must reconnect and continue consuming without double sends — test in Task 3 (integration, close connection via management-free `conn.Close` from a test hook) and Task 8.

---

### Task 0: service-sender — at-least-once dead-lettering and claim note

**Files (repo `../service-sender`, branch `refactor/sender-publisher`):**
- Modify: `internal/infrastructure/rabbitmq/topology.go:16`
- Modify: `internal/infrastructure/rabbitmq/publisher_integration_test.go` (or the topology test that exists)
- Modify: `docs/contracts/worker-db.md`

- [ ] **Step 1: Write the failing test** — extend the RabbitMQ integration test to assert the declared main queue has arguments `x-dead-letter-strategy=at-least-once` and `x-overflow=reject-publish` (e.g. redeclare with the full expected args and assert no `PRECONDITION_FAILED`).
- [ ] **Step 2: Run it against a throwaway RabbitMQ container (`SERVICE_SENDER_TEST_RABBITMQ_URL`); expect FAIL.** The redeclare must pass every arg, including `x-queue-type=quorum` and `x-dead-letter-exchange=messages.dlx`.
- [ ] **Step 3: Add both args to the main queue declaration in `declareTopology`.**
- [ ] **Step 4: Re-run; expect PASS. Run `go test -race -count=1 ./...` and `make lint`.**
- [ ] **Step 5: In `worker-db.md`, add a paragraph after the claim SQL: workers may narrow the claim with the `x-sender-attempt` header — a message without it claims only `queued`/`published` with `attempts = 0`; a retry message claims only `retrying` with `attempts = x-sender-attempt`; a failed claim on a non-terminal status goes to the DLQ as already described.**
- [ ] **Step 6: Commit and push.**

```bash
git add internal/infrastructure/rabbitmq/topology.go internal/infrastructure/rabbitmq/publisher_integration_test.go docs/contracts/worker-db.md
git commit -m "fix(rabbitmq): dead-letter message queues at least once"
git push origin refactor/sender-publisher
```

### Task 1: Scaffold, config, app shell, architecture guards

**Files (all new in `worker-sender`):**
- `go.mod`, `go.sum`, `Makefile` (copy service-sender; `run`/`debug` → `./cmd/worker`; drop `hook-install`, `.githooks` does not exist), `.golangci.yml`, `.gitignore`, `.dockerignore`
- `cmd/worker/main.go`
- `internal/config/{config.go,load.go,validate.go,dotenv.go,config_test.go}`
- `internal/infrastructure/database/postgresql.go` (copy from service-sender)
- `internal/consumer/module/{module.go,lifecycle.go,lifecycle_test.go}`
- `internal/consumer/modules.go`
- `internal/app/{app.go,health.go,app_test.go}`
- `internal/architecture/architecture_test.go` (+ helpers copied from service-sender)

**Interfaces:**
- Produces: `config.Config{App{Name, Env, Timezone}, Database{URL, Host, Port, User, Pass, Name, SSLMode, ...}, RabbitMQ{URL}, Brevo{APIKey, BaseURL string; Timeout time.Duration}, Worker{Concurrency int; ShutdownTimeout time.Duration}, Health{Addr string}}`; `config.FromEnv() Config`; `(Config) Validate() error`.
- Produces: `module.Deps{Config config.Config; DB *gorm.DB; SQLDB *sql.DB; Lifecycle *module.Lifecycle; Readiness *module.Readiness}`; `module.Entry{Name string; Register func(module.Deps) error}`; `module.Lifecycle` copied verbatim (OnDrain/OnClose/Drain/Close); `module.Readiness` with `Add(name string, check func(context.Context) error)` and `Check(ctx) error`.
- Produces: `app.Run(ctx context.Context, args []string) error`.

- [ ] **Step 1: Write failing tests** — `TestValidateRejectsShortShutdownTimeout` (`BREVO_TIMEOUT=15s`, `SHUTDOWN_TIMEOUT=40s` → error naming `SHUTDOWN_TIMEOUT`); `TestDefaults` (`BREVO_BASE_URL`=`https://api.brevo.com`, `BREVO_TIMEOUT`=15s, `WORKER_CONCURRENCY`=4, `SHUTDOWN_TIMEOUT`=60s, `HEALTH_ADDR`=`0.0.0.0:8080`); `TestValidateRequiresBrevoKeyAndRabbitURL`; `TestConfigStringRedactsSecrets` (API key, DB password, AMQP password absent from `String()`); `TestHealthz` (200) and `TestReadyzFailsWhenACheckFails` (503 with check name in body, no secrets).
- [ ] **Step 2: Run `go test ./...`; expect FAIL.**
- [ ] **Step 3: Implement** config in service-sender style (gokit `GetEnv`, placeholder rejection outside development), app shell: load config, open DB, start Gin health server on `HEALTH_ADDR` with `/healthz` and `/readyz` (runs `Readiness.Check`, readiness includes DB ping), register `consumer.Modules()` (empty list for now), on SIGINT/SIGTERM call `Lifecycle.Drain()`, then `Lifecycle.Close(ctx)` bounded by `SHUTDOWN_TIMEOUT`, then close health server and DB.
- [ ] **Step 4: Architecture guards** — copy service-sender's `internal/architecture` and adapt:
  - `knownLayers = app, architecture, config, consumer, domain, handlers, infrastructure, repositories, services, testutil`; replace every `internal/router` with `internal/consumer`; drop the `dto` rule and gin/redis/minio/authkit-specific entries that no longer apply.
  - `routerLeaf = "internal/consumer/module"` (the shared Deps/Lifecycle package), same forbids as service-sender. `internal/consumer/<module>` folders fall under the `internal/consumer` rule, which forbids only `internal/app` (that is how service-sender's `router/<module>/wire.go` may import services, repositories, handlers and infrastructure).
  - Domain rule: no external imports at all (no gorm exception).
  - Adapt `modules_test.go`: the consumer root requires only `modules.go`; `modules.go` declares `var modules = []module.Entry{}` and `func Modules() []module.Entry { return modules }`; entries are `consumer<m>.Register` (`moduleAliasPrefix` for `internal/consumer` = `consumer`); a module folder holds `wire.go`, `register.go`, `module_test.go` and exports `func Register(module.Deps) error`. Drop `TestDomainModulesHaveEntityAndErrors`, `TestModulesWithARepositoryHaveAMigration` and `migrations_test.go`; delete or retarget `router_test.go` to `internal/consumer`.
  - Replace literal `service-sender/` import strings in guard test cases with `worker-sender/`.
  - Keep: cmd imports only app, no panic/fatal outside cmd, no package-level connections, infrastructure must not import domain, comment-length guard. Guards must pass with missing folders and an empty module list, and keep passing after every later task with the imports this plan prescribes.
- [ ] **Step 5: Run `make test` and `make lint`; expect PASS.**
- [ ] **Step 6: `git init -b main` and commit** (`chore: scaffold worker-sender skeleton`).

### Task 2: Domain — envelope, status, outcome, policy, email payload

**Files:**
- Create: `internal/domain/message/{status.go,envelope.go,outcome.go,policy.go}` + tests
- Create: `internal/domain/email/{payload.go,policy.go}` + tests
- Create: `docs/contracts/` copies of `worker-db.md`, `message.email.v1.md`, `message.email.v1.schema.json` from `../service-sender/docs/contracts` (after Task 0), each `.md` starting with `> Source: service-sender/docs/contracts. Keep in sync when it changes.`; the JSON copied byte-for-byte.

**Interfaces (Produces):**
- `message.Status` constants `Queued, Published, Processing, Retrying, Sent, Failed` with string values `queued…failed`; `(Status) Terminal() bool`.
- `message.Envelope{SchemaVersion int; JobID, Channel, Type string; CreatedAt time.Time}`; `message.ParseEnvelope(raw []byte) (Envelope, error)` — requires `schema_version`, non-empty `job_id` (UUID), `channel`, `type`, `created_at`.
- `message.Job{ID, Channel, Type, SenderID, Recipient, Subject, Status string; Attempts int}` and sentinel `message.ErrLostRace` (shared by repository and delivery ports).
- `message.OutcomeKind` = `OutcomeSent | OutcomeTemporary | OutcomePermanent`; `message.Outcome{Kind OutcomeKind; ProviderMessageID string; Detail string}`.
- `message.Policy{Windows map[string]time.Duration; Delays []time.Duration}`; `(Policy) Window(typ string) (time.Duration, bool)`; `(Policy) Delay(attempts int) time.Duration` (attempts is the post-claim value, so `attempts=1` → `Delays[0]`; beyond the list → last); `message.DelayLabel(d time.Duration) string` (`10s`, `30s`, `1m`, `2m`, `5m`, `15m`, `30m`, `1h`; generic: whole hours `Nh`, whole minutes `Nm`, else `Ns`).
- `email.PayloadV1` with the JSON fields of `message.email.v1.md`; `email.DecodePayloadV1(raw []byte) (PayloadV1, error)` enforcing every rule in that contract (required fields, types list, lengths in runes, `reply_to` null or address, attachment base64 strict, `schema_version == 1`, `channel == "email"`).
- `email.Policy() message.Policy` returning the windows and delays from Global Constraints.

- [ ] **Step 1: Write failing tests** — `TestDelaySchedule` (attempts 1..8 → 10s,30s,1m,2m,5m,15m,30m,1h; attempts 9 and 20 → 1h; attempts 0 → 10s); `TestWindows` (otp 10m, password_reset 10m, campaign/info/notification 6h, unknown → false); `TestDelayLabel`; `TestParseEnvelopeRejectsMissingJobID`; `TestDecodePayloadV1ContractExample` (decodes the JSON example from `docs/contracts/message.email.v1.md` after replacing `content_base64` `"JVBERi0xLjQK..."` with `"JVBERi0xLjQK"`; the unmodified example is rejected only for the attachment); `TestDecodePayloadV1Rejects` table (wrong schema_version, wrong channel, subject 201 runes, bad base64, unknown type); `TestSchemaRequiredMatchesStruct` (every `required` key in the schema JSON is a JSON tag in `PayloadV1`, standard library only).
- [ ] **Step 2: Run; expect FAIL.** **Step 3: Implement.** **Step 4: Run; expect PASS.**
- [ ] **Step 5: Commit** (`feat(domain): add message envelope, delivery policy and email payload`).

### Task 3: RabbitMQ — consumer, retry publisher, retry topology

**Files:**
- Create: `internal/infrastructure/rabbitmq/{conn.go,consumer.go,retry.go,topology.go}` + `consumer_test.go`, `integration_test.go`
- Create: `internal/testutil/amqptest/amqptest.go` — `amqptest.URL(t) string` (from `WORKER_SENDER_TEST_RABBITMQ_URL` or `t.Skip`); `amqptest.Declare(t, queue, routingKey string)` declares a main queue with the Task 0 args bound to `messages`, its `<queue>.dlq` bound on `messages.dlx`; `amqptest.Purge(t, queues ...string)`. Task 3 tests use unique per-test queue names/routing keys (`ConsumerSpec` already takes both).

**Interfaces (Produces; infrastructure must not import domain):**
- `rabbitmq.RetryQueue{Name string; TTL time.Duration}`.
- `rabbitmq.ConsumerSpec{Queue, MainRoutingKey string; Prefetch, Concurrency int; RetryQueues []RetryQueue}`.
- `rabbitmq.Delivery` interface: `Body() []byte; Header(name string) (any, bool); Ack() error; NackRequeue() error; RejectDiscard() error` (`RejectDiscard` = `Reject(requeue=false)` → DLQ).
- `rabbitmq.NewConsumer(url string, spec ConsumerSpec) *Consumer`; `(*Consumer) Run(ctx context.Context, handle func(context.Context, Delivery))` — blocks until ctx done, reconnects with backoff (1s doubling to 30s), on each connect: passive-declares `spec.Queue`, declares `messages.retry` + every retry queue with the args in Global Constraints, sets `Qos(prefetch)`, consumes with manual ack, runs `Concurrency` goroutines. When ctx is cancelled it cancels the consumer tag (stop new deliveries) and waits for in-flight handlers to return, then closes the channel. Handlers receive `context.WithoutCancel(ctx)` combined with a separate hard-stop context: `(*Consumer) Stop(ctx context.Context)` waits for Run to return and, if `ctx` expires first, cancels the handlers' context. Draining therefore never cancels an in-flight Brevo call; only the SHUTDOWN_TIMEOUT deadline does. `(*Consumer) Ready() error` (nil when consuming).
- `rabbitmq.NewRetryPublisher(url string) *RetryPublisher`; `(*RetryPublisher) Publish(ctx context.Context, retryQueue, messageID string, body []byte, attempt int) error` — exchange `messages.retry`, routing key `retryQueue`, persistent, headers only `{"x-sender-attempt": attempt}`, `mandatory=true`, confirm; a returned message or nack is an error. Copy the confirm/return/reconnect approach from service-sender `publisher.go`. `Close(ctx) error`.

- [ ] **Step 1: Write failing tests** — unit: `TestRetryQueueArgs` (exact table for a 10s queue on channel `email`); integration (skip without env): `TestRetryReturnsToMainQueueAfterTTL` (1s retry queue; publish via RetryPublisher; message appears on main queue with header `x-sender-attempt`; a custom header set on the source delivery is absent; broker-added `x-death`/`x-first-death-*`/`x-last-death-*` are allowed), `TestRetryPublishUnroutableFails` (unknown retry queue → error), `TestConsumerRedeclareIsIdempotent` (two connects, no PRECONDITION_FAILED), `TestConsumerReconnectsAfterConnectionDrop` (close the underlying connection through a test hook; a message published afterwards is still handled), `TestConsumerDrainWaitsForInFlight` (handler sleeps 500ms; cancel ctx; Run returns only after handler acked).
- [ ] **Step 2: Run unit + integration against a throwaway `rabbitmq:4` container; expect FAIL.**
- [ ] **Step 3: Implement.** **Step 4: Run; expect PASS.**
- [ ] **Step 5: Commit** (`feat(rabbitmq): add consumer, retry publisher and retry topology`).

### Task 4: Repository — worker DB contract

**Files:**
- Create: `internal/repositories/message/repository.go` + `repository_test.go`
- Create: `internal/testutil/pgtest/pgtest.go` and `internal/testutil/pgtest/schema/20261218083026_message_create_tables.up.sql` (byte-for-byte copy of `../service-sender/migrations/20261218083026_message_create_tables.up.sql`, plus a `README` line: "copied from service-sender migrations; update when they change"). `pgtest.Open(t) *gorm.DB` and `pgtest.OpenURL(t) (*gorm.DB, string)` create a fresh schema per test (returned URL carries `search_path`) and `Exec` every `*.up.sql` in that folder.

**Interfaces (Produces):**
- `NewRepository(db *gorm.DB) *Repository`.
- `(*Repository) Claim(ctx, channel, jobID string, retryAttempt int, isRetry bool) (domainmessage.Job, bool, error)` (scan nullable columns such as `subject`/`sender_id` safely) — single `UPDATE … RETURNING` per the contract with the Task 0 narrowing: `isRetry=false` → `status IN ('queued','published') AND attempts = 0`; `isRetry=true` → `status = 'retrying' AND attempts = retryAttempt`. Sets `status='processing'`, `processing_at=now()`, `attempts=attempts+1`, `updated_at=now()`. `bool` = claimed.
- `(*Repository) Status(ctx, channel, jobID string) (status string, found bool, err error)`.
- `(*Repository) MarkSent(ctx, channel, jobID, providerMessageID string) error` (`WHERE status='processing'`; zero rows → `ErrLostRace`).
- `(*Repository) MarkRetrying(ctx, channel, jobID, lastError string) error` (`processing → retrying`).
- `(*Repository) MarkFailed(ctx, channel, jobID, lastError string) error` (`processing → failed`, sets `failed_at`).
- Zero affected rows on Mark* returns `domainmessage.ErrLostRace`. `lastError` is truncated to 1000 runes inside the repository.
- `(*Repository) Ping(ctx) error`.

- [ ] **Step 1: Write failing integration tests** — `TestClaimQueuedAndPublished` (attempts 0 → claimed, attempts becomes 1, status processing); `TestClaimRejectsQueuedWithAttempts`; `TestClaimRetryNeedsMatchingAttempt` (retrying attempts=2: header 1 → not claimed, header 2 → claimed); `TestClaimOtherChannelNotClaimed` (email row, Claim with channel `whatsapp`); `TestClaimTerminalNotClaimedAndStatusReportsIt`; `TestMarkSentOnlyFromProcessing` (from retrying → `ErrLostRace`); `TestMarkFailedSetsFailedAtAndTruncates` (1500-rune error stored as 1000).
- [ ] **Step 2: Run against throwaway Postgres; expect FAIL.** **Step 3: Implement with `Raw(...).Scan` / `Exec` + `RETURNING`.** **Step 4: Run; expect PASS.**
- [ ] **Step 5: Commit** (`feat(message): add worker job repository`).

### Task 5: Brevo client and email service

**Files:**
- Create: `internal/infrastructure/brevo/client.go` + `client_test.go`
- Create: `internal/services/email/{service.go,ports.go,sanitize.go}` + tests

**Interfaces (Produces):**
- `brevo.Email{FromEmail, FromName, To, ReplyTo, Subject, Text, HTML string; Attachments []brevo.Attachment{Name, ContentBase64 string}}`.
- `brevo.NewClient(apiKey string, timeout time.Duration) *Client` (base URL overridable for tests: `NewClientWithBaseURL`).
- `(*Client) Send(ctx, Email) (messageID string, err error)`; errors are `*brevo.Error{Status int; Message string; Timeout bool}` (Message = Brevo JSON `message` field, unparsed body never returned); network errors wrapped with `Timeout` set when applicable. POST `/v3/smtp/email`, header `api-key`, body fields `sender{email,name}`, `to[{email}]`, `replyTo{email}` only when set, `subject`, `textContent`/`htmlContent` only when non-empty, `attachment[{name,content}]` with the base64 string as-is.
- `email.Provider` port: `Send(ctx, domainemail.PayloadV1) message.Outcome` (adapter lives in the consumer module wire, Task 7).
- `email.NewService(p Provider) *Service`; `(*Service) Handle(ctx, raw []byte) message.Outcome` — `DecodePayloadV1` failure → `OutcomePermanent` with Detail `invalid payload`; otherwise provider outcome with Detail passed through `Sanitize(detail, recipient string) string`.
- `email.Sanitize`: replace every case-insensitive occurrence of the recipient address with `[recipient]`, strip control characters, truncate to 300 runes.
- `email.Classify(status int, timeout bool, err error) message.OutcomeKind` used by the adapter: 2xx → Sent; timeout, network error, 429, 5xx, 401, 403 → Temporary; other 4xx → Permanent. For 401/403 Detail is `provider auth error (HTTP <code>)`.

- [ ] **Step 1: Write failing tests** — brevo (`httptest`): `TestSendRequestShape` (exact JSON, `api-key` header, no `replyTo` when empty), `TestSendReturnsMessageID` (201 `{"messageId":"<abc@smtp-relay>"}`), `TestSendErrorKeepsOnlyMessage` (400 body with recipient → `Error.Message` from JSON only), `TestSendTimeout` (handler sleeps > timeout → `Error.Timeout`); service: `TestClassifyTable` (200, 201, 400, 401, 402, 403, 404, 413, 422, 429, 500, 503, timeout), `TestHandleInvalidPayloadIsPermanent`, `TestSanitizeRemovesRecipient` (Review Focus 4: detail `"invalid email Person@Example.com"` with recipient `person@example.com` → contains `[recipient]`, not the address), `TestSanitizeTruncates300`.
- [ ] **Step 2: Run; FAIL.** **Step 3: Implement.** **Step 4: Run; PASS.**
- [ ] **Step 5: Commit** (`feat(email): add Brevo client and email send service`).

### Task 6: Delivery pipeline (channel-neutral)

**Files:**
- Create: `internal/services/delivery/{pipeline.go,ports.go}` + `pipeline_test.go`

**Interfaces:**
- Consumes: `message.ParseEnvelope`, `message.Policy`, `message.Outcome`, `message.DelayLabel` (Task 2).
- Ports (Produces): `delivery.Message` = `Body() []byte; Attempt() (attempt int, isRetry, valid bool); Ack() error; NackRequeue() error; RejectDiscard() error`. Absent attempt header is valid and means initial delivery; a present invalid header goes to DLQ. `delivery.Store` = `Claim`, `Status`, `MarkSent`, `MarkRetrying`, `MarkFailed` with the Task 4 signatures; `delivery.Retrier` = `Publish(ctx, retryQueue, messageID string, body []byte, attempt int) error`; `delivery.Handler` = `Handle(ctx, raw []byte) message.Outcome`.
- `delivery.Config{Channel string; Policy message.Policy; RetryQueuePrefix string /* "message.email.retry." */; Now func() time.Time; Sleep func(ctx, time.Duration) error; StoreRetryBudget time.Duration /* 30s */; BusyBackoff time.Duration /* 5s */}`.
- `delivery.New(cfg Config, store Store, retrier Retrier, handler Handler) *Pipeline`; `(*Pipeline) Process(ctx context.Context, m Message)`.

Decision table `Process` must implement exactly (attempt = `m.Attempt()`; isRetry = header present):

| Condition | Action |
|---|---|
| envelope parse fails or channel ≠ cfg.Channel | `RejectDiscard` |
| Claim returns error | sleep `BusyBackoff`, `NackRequeue` |
| not claimed; Status = sent/failed | `Ack` |
| not claimed; other status or not found | `RejectDiscard` |
| claimed; type has no window | `MarkFailed("unknown message type")`, `Ack` |
| claimed; now > created_at + window | `MarkFailed("delivery window exceeded")`, `Ack`, handler **not** called |
| outcome Sent | log info `job_id` + `provider_message_id`; `MarkSent` retried with backoff up to `StoreRetryBudget`; success → `Ack`; still failing → `NackRequeue` |
| outcome Permanent | `MarkFailed(detail)`, `Ack` |
| outcome Temporary; now + Delay(job.Attempts) > created_at + window | `MarkFailed("delivery window exceeded: " + detail)`, `Ack` |
| outcome Temporary; within window | `MarkRetrying(detail)` (retry up to budget, else `NackRequeue`); then `Publish(prefix+DelayLabel(Delay(job.Attempts)), jobID, body, job.Attempts)` retried with backoff until success or ctx done (ctx done = the hard shutdown deadline → `NackRequeue`; the job stays `retrying` and the message lands in the DLQ — documented in README operations); then `Ack` |
| `MarkFailed` fails | retry up to budget, else `NackRequeue` |
| `Status` returns an error | sleep `BusyBackoff`, `NackRequeue` |
| any `Mark*` returns `ErrLostRace` | not retried; log warn with `job_id`; `Ack` |

All DB writes after the provider call use `context.WithoutCancel(ctx)` with the budget, so shutdown never abandons a sent email's status write.

- [ ] **Step 1: Write failing tests** with fakes and a fixed clock — one test per table row, including: `TestExpiredOTPIsFailedWithoutSending` (Review Focus 1: created_at 11m ago, type otp → MarkFailed("delivery window exceeded"), handler call count 0, acked); `TestDuplicateOfSentIsAcked` (Review Focus 2: not claimed + status sent → Ack, handler 0 calls); `TestProcessingDuplicateGoesToDLQ`; `TestRetryPublishesFreshAttemptAndAcks` (attempts 3 → retry queue `message.email.retry.1m`, attempt 3); `TestTemporaryBeyondWindowFails`; `TestMarkSentRetriedThenNackRequeue` (store fails for whole budget); `TestRetryPublishWaitsUntilSuccess` (2 failures then success → Ack once); `TestClaimErrorBacksOffAndRequeues`; `TestRetryMessageUsesAttemptHeader` (Attempt() = (2,true) → Claim called with retryAttempt 2, isRetry true).
- [ ] **Step 2: Run; FAIL.** **Step 3: Implement.** **Step 4: Run; PASS.**
- [ ] **Step 5: Commit** (`feat(delivery): add channel-neutral delivery pipeline`).

### Task 7: Email consumer module and queue handler

**Files:**
- Create: `internal/handlers/queue/message.go` (+ test) — declares its own `Delivery` interface (`Body() []byte; Header(string) (any, bool); Ack() error; NackRequeue() error; RejectDiscard() error`) and `NewMessage(d Delivery) *Message`, which satisfies `delivery.Message` structurally (`Attempt()` accepts non-negative int, int32, int64 up to int32 max; absent → valid initial delivery; present invalid → invalid). It imports neither `rabbitmq` nor `services/delivery`; `wire.go` joins them.
- Create: `internal/consumer/email/{wire.go,register.go,module_test.go}`
- Modify: `internal/consumer/modules.go` (add the email `module.Entry` with queue names for startup logs; the module starts and stops its own consumer through `Lifecycle`, so `module.Deps` needs no new field)

**Interfaces:**
- Consumes: Tasks 3–6.
- `wire.go`: builds `brevo.NewClientWithBaseURL(cfg.Brevo.BaseURL, …)`, a provider adapter (`brevo.Email` from `PayloadV1`, outcome via `email.Classify`, Detail from `*brevo.Error`), `email.Service`, `repositories/message.Repository`, `rabbitmq.RetryPublisher`, `delivery.Pipeline` with the supplied policy, `Channel "email"`, and prefix `message.email.retry.`. `RegisterWithPolicy(policy)` returns a module register function for explicit policy injection; default `Register` uses `domainemail.Policy()`. `rabbitmq.ConsumerSpec{Queue "message.email", MainRoutingKey "message.email.v1", Prefetch = Concurrency = cfg.Worker.Concurrency, RetryQueues from policy.Delays via DelayLabel}`.
- `register.go`: `Register(d module.Deps) error` — starts the consumer goroutine on a ctx cancelled by `Lifecycle.OnDrain`; registers `OnClose("retry-publisher", …)` **first** and `OnClose("email-consumer", Consumer.Stop)` **second** (Close runs hooks in reverse order, so the consumer finishes before the publisher closes); adds readiness `"email-consumer"` → `Consumer.Ready()`.

- [ ] **Step 1: Write failing tests** — `TestAttemptHeaderTypes`, `TestEmailModuleRetryQueues` (names exactly `message.email.retry.10s` … `.1h`, TTLs match), `TestModulesListedOnce`.
- [ ] **Step 2: Run; FAIL.** **Step 3: Implement.** **Step 4: Run; PASS; `make lint`.**
- [ ] **Step 5: Commit** (`feat(email): wire email consumer module`).

### Task 8: End-to-end integration and shutdown

**Files:**
- Create: `internal/app/e2e_test.go` (skips without both env vars). Uses `pgtest.OpenURL` for `DATABASE_URL`, `BREVO_BASE_URL` = httptest server, `HEALTH_ADDR=127.0.0.1:0`, passes 1s retry delays through `RegisterWithRetryDelays`, purges `message.email` and `message.email.dlq` in setup of every test.

- [ ] **Step 1: Write failing tests** — start Postgres + RabbitMQ (env), apply the copied schema, declare service-sender topology via `amqptest`, run the app with a `httptest` Brevo and test-only policy delays of `1s` : `TestE2ESent` (insert queued job, publish payload → row `sent`, `provider_message_id` set, Brevo called once); `TestE2ERetryThenSent` (Brevo 503 then 201 → row passes through `retrying`, ends `sent`, attempts 2); `TestE2EPermanentFailed` (400 → `failed`); `TestE2EDuplicateAfterSent` (publish same payload again → still one Brevo call, message acked, DLQ empty); `TestE2EProcessingGoesToDLQ` (row pre-set `processing` → message in `message.email.dlq`); `TestE2EShutdownFinishesInFlight` (Review Focus 3: Brevo handler sleeps 2s; send SIGTERM-equivalent ctx cancel after the request starts → row `sent` before `Run` returns).
- [ ] **Step 2: Run; fix until PASS.**
- [ ] **Step 3: Commit** (`test: add end-to-end worker tests`).

### Task 9: Docker, compose, workflows, docs

**Files:**
- Create: `Dockerfile` (copy service-sender's multi-stage, binary `./cmd/worker`, non-root, **drop `COPY migrations`**, `HEALTHCHECK CMD wget -q -O /dev/null http://127.0.0.1:8080/readyz || exit 1` (busybox wget ships in the alpine runtime image))
- Create: `compose.yml` — service `worker_sender`, image `ghcr.io/zazhedho/worker-sender:latest`, `container_name: worker-sender`, `restart: unless-stopped`, `env_file: .env`, `environment: APP_ENV=production`, **no published ports**, `extra_hosts: ["host.docker.internal:host-gateway"]`, `stop_grace_period: 75s`, `cpus: "0.50"`, `mem_limit: 256m`, `cap_drop: [ALL]`, `security_opt: [no-new-privileges:true]`
- Create: `.env.example` (every env from Global Constraints; production notes: `DB_HOST=10.20.1.146`, `DB_SSLMODE=require`, `RABBITMQ_URL=amqp://app:<password>@host.docker.internal:5672/`)
- Create: `.github/workflows/build.yml`, `.github/workflows/deploy.yml` — adapted from service-sender: image name `worker-sender`, single target `vps-worker` (arm64), secrets named `VPS_WORKER_HOST`, `VPS_WORKER_USER`, `VPS_WORKER_SSH_KEY` (document them), GHCR login in `build.yml` as service-sender does, the same SHA-pinned image validation in `deploy.yml`, server folder `/opt/apps/worker-sender`, no dispatch `target` input (single target), `environment: Production`, triggers identical (push to `main`; deploy on successful build of `main` or dispatch from `main`)
- Create: `README.md` (what it does, env, run, test, deploy, operations: DLQ entries may be false positives — check `messages.status` first; how to find `provider_message_id` in logs when a row stays `processing`; a job left `retrying` with its message in the DLQ after a hard shutdown must be re-published by the operator)
- Create: `docs/adding-a-worker-module.md` (steps to add a channel: domain payload + policy, service with `Handle`, provider adapter, consumer module wire/register, retry queues come from policy, contract copy, tests to copy)

- [ ] **Step 1: Commit the Task 9 files** (`chore: add docker, workflows and docs`), then `docker build` from a `git archive HEAD` copy; expect success.
- [ ] **Step 2: `docker compose -f compose.yml config -q` (with a dummy `.env` created in a temp copy, never in the repo); expect success.**
- [ ] **Step 3: Final verification:** `gofmt -l .` empty, `go build ./...`, `go vet ./...`, `make lint` 0 issues, `go test -race -count=1 -p 1 ./...` with both integration env vars set against throwaway containers (all pass, containers removed afterwards).
- [ ] **Step 4: Commit any fixes from Steps 1–3** (`fix: …`).

## Final report (for the executor)

Per task: commit SHA, tests added, verification commands and results (pass/fail counts incl. integration and docker build), any deviation from this plan and why.

> Source: service-sender/docs/contracts. Keep in sync when it changes.

# Worker database contract

`service-sender` owns the `messages` schema and all migrations. The VPS deployment runs service-sender and worker-sender with the same PostgreSQL user, `service_sender`; workers never run migrations and must follow the conditional updates below. The service creates jobs and owns `sender_id`, `recipient`, `subject`, `template_key`, `idempotency_key`, `request_hash`, and the timestamps written at enqueue time.

## Grants

Run these grants as the schema owner after the `messages` table exists:

```sql
GRANT SELECT ON messages TO service_sender;
GRANT UPDATE (
  status,
  attempts,
  provider_message_id,
  last_error,
  processing_at,
  sent_at,
  failed_at,
  updated_at
) ON messages TO service_sender;
```

The grants allow workers to read metadata and update delivery state. Workers must not change message content, recipient, channel, sender, idempotency data, or enqueue timestamps. Email body, attachments, OTP codes, and reset URLs are not stored in `messages`.

## Conditional updates

Every update must scope the row to the worker's channel and an allowed previous status. For email, a worker may claim a job as follows:

```sql
UPDATE messages
SET status = 'processing',
    processing_at = now(),
    attempts = attempts + 1,
    updated_at = now()
WHERE id = $1
  AND channel = 'email'
  AND status IN ('queued', 'published', 'retrying')
RETURNING id, type, sender_id, recipient, subject, status, attempts;
```

Workers may narrow this claim with the `x-sender-attempt` RabbitMQ header. A message without this
header may claim only `queued` or `published` jobs with `attempts = 0`. A retry message may claim
only a `retrying` job whose `attempts` equals the header value. If a claim fails for a non-terminal
job, reject it without requeue so RabbitMQ routes it to the DLQ as described below.

`queued` is allowed because RabbitMQ can deliver a message before the relay commits `published`. The transition matrix is `queued -> published|processing`, `published -> processing`, `processing -> retrying|sent|failed`, and `retrying -> processing|failed`. A worker sets `sent` only after provider acceptance:

```sql
UPDATE messages
SET status = 'sent',
    provider_message_id = $2,
    sent_at = now(),
    last_error = NULL,
    updated_at = now()
WHERE id = $1
  AND channel = 'email'
  AND status = 'processing'
RETURNING id;
```

For a temporary provider failure, transition `processing` to `retrying`; for a permanent failure, transition it to `failed` and set `failed_at`. `last_error` must be at most 1000 characters and must not contain email content, attachments, OTP codes, reset URLs, or credentials.

Use `RETURNING` or the affected-row count to detect a lost race. If a claim updates zero rows, read the current status. A job already in `sent` or `failed` is terminal: acknowledge the duplicate RabbitMQ delivery and do not send it again. If the job is non-terminal, reject it without requeue so RabbitMQ routes it to the DLQ; leave the job row unchanged and visible for operator handling. This includes `processing`, which can remain after a worker crash. Workers must use `job_id` as their idempotency key because publishing is at least once.

## Compatibility

The worker consumes `message.email.v1` and validates its payload against [message.email.v1.schema.json](message.email.v1.schema.json). Schema changes must be backward compatible: add fields first, deploy compatible workers, and remove old fields only in a later coordinated change. Incompatible payload changes require a new `schema_version` and routing key. Database contract changes must be recorded here and deployed with an expand-and-contract migration.

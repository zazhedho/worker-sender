> Source: service-sender/docs/contracts. Keep in sync when it changes.

# `message.email.v1`

RabbitMQ routing key: `message.email.v1`
Queue: `message.email`
Schema: [message.email.v1.schema.json](message.email.v1.schema.json)

The payload is rendered by `service-sender` before publication. Workers send the given content and do not need to load templates or look up sender configuration. The queue payload is persistent JSON and uses `job_id` as its message ID. Delivery is at least once; workers must make processing idempotent by `job_id`.

```json
{
  "schema_version": 1,
  "job_id": "0193f6c2-0000-7000-8000-000000000001",
  "channel": "email",
  "type": "otp",
  "from": {
    "email": "no-reply@example.com",
    "name": "Example"
  },
  "to": "person@example.com",
  "reply_to": null,
  "subject": "Kode verifikasi Example",
  "text_body": "Kode verifikasi: 482913",
  "html_body": "<p>Kode verifikasi: <strong>482913</strong></p>",
  "attachments": [
    { "name": "receipt.pdf", "content_base64": "JVBERi0xLjQK..." }
  ],
  "app_name": "Example",
  "created_at": "2026-12-18T10:00:00Z"
}
```

All fields shown are required. `reply_to` is either a bare email address or `null`; `attachments` may be empty. `type` is `campaign`, `info`, `notification`, `otp`, or `password_reset`. The subject is at most 200 characters, the text body at most 10,000, the HTML body at most 50,000, and the app name at most 100. Each request is limited to 10 MiB of decoded attachments, and attachment bytes multiplied by recipient count may not exceed 25 MiB.

Bodies, attachment content, OTP codes, and reset URLs exist in `message_outbox.payload` only until RabbitMQ confirms publication. The relay then deletes the outbox row. The `messages` row contains status and metadata, not the body.

The service never puts an OTP code or reset URL in the subject. A worker must not copy body content or credentials into `last_error`.

An incompatible payload change requires a new schema version and routing key, such as `message.email.v2`. See the [worker database contract](worker-db.md) for state updates and duplicate handling.

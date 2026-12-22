CREATE TABLE messages (
  id                  uuid PRIMARY KEY,
  channel             text NOT NULL,
  type                text NOT NULL,
  sender_id           text NOT NULL,
  recipient           text NOT NULL,
  subject             text,
  template_key        text,
  idempotency_key     text,
  request_hash        bytea NOT NULL,
  status              text NOT NULL,
  attempts            int NOT NULL DEFAULT 0,
  provider_message_id text,
  last_error          text,
  created_at          timestamptz NOT NULL,
  published_at        timestamptz,
  processing_at       timestamptz,
  sent_at             timestamptz,
  failed_at           timestamptz,
  updated_at          timestamptz NOT NULL,
  CONSTRAINT messages_channel_chk CHECK (channel IN ('email')),
  CONSTRAINT messages_status_chk CHECK (status IN ('queued','published','processing','retrying','sent','failed'))
);

CREATE UNIQUE INDEX messages_idem_uq ON messages (channel, idempotency_key, recipient) WHERE idempotency_key IS NOT NULL;
CREATE INDEX messages_status_created_at_idx ON messages (status, created_at);

CREATE TABLE message_outbox (
  job_id        uuid PRIMARY KEY REFERENCES messages(id) ON DELETE CASCADE,
  routing_key   text NOT NULL,
  payload       bytea NOT NULL,
  attempts      int NOT NULL DEFAULT 0,
  next_try_at   timestamptz NOT NULL,
  created_at    timestamptz NOT NULL
);
CREATE INDEX message_outbox_next_try_idx ON message_outbox (next_try_at);

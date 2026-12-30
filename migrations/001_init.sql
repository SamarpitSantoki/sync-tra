-- Latest agreed value of every synced field.
-- fields: { "<field>": { "value": ..., "changedAt": ISO time of the edit, "source": side } }
CREATE TABLE sync_record (
  record_id   text PRIMARY KEY,
  record_type text NOT NULL CHECK (record_type IN ('customer', 'contact')),
  fields      jsonb NOT NULL DEFAULT '{}',
  created_at  timestamptz NOT NULL DEFAULT now(),
  updated_at  timestamptz NOT NULL DEFAULT now()
);

-- Every event we accepted. The primary key is the duplicate check.
CREATE TABLE inbound_event (
  source      text NOT NULL,
  event_id    text NOT NULL,
  record_id   text NOT NULL,
  payload     jsonb NOT NULL,
  received_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (source, event_id, record_id)
);
CREATE INDEX inbound_event_received_at ON inbound_event (received_at);

CREATE TABLE change_log (
  id          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  record_id   text NOT NULL,
  field       text NOT NULL,
  source      text NOT NULL,
  event_id    text NOT NULL,
  actor       text NOT NULL,
  old_value   jsonb,
  new_value   jsonb,
  outcome     text NOT NULL,
  occurred_at timestamptz NOT NULL,
  created_at  timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX change_log_record_field ON change_log (record_id, field, occurred_at);

-- One row per record and side with unsent changes. Holds field names only:
-- the writer reads the current winning values when it sends.
CREATE TABLE outbox (
  record_id    text NOT NULL REFERENCES sync_record (record_id),
  side         text NOT NULL,
  record_type  text NOT NULL,
  fields       text[] NOT NULL DEFAULT '{}',  -- waiting to be sent
  sending      text[] NOT NULL DEFAULT '{}',  -- in the current request
  failed       jsonb NOT NULL DEFAULT '{}',   -- field -> error, needs a person
  due_at       timestamptz NOT NULL,
  attempts     int NOT NULL DEFAULT 0,
  last_error   text,
  claim_id     uuid,
  locked_until timestamptz,
  PRIMARY KEY (record_id, side)
);
CREATE INDEX outbox_due ON outbox (side, due_at);
CREATE INDEX outbox_claim ON outbox (claim_id) WHERE claim_id IS NOT NULL;

-- The exact values we sent, saved before sending, so we can recognise them
-- when the other side reports them back.
CREATE TABLE sent_write (
  id        bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  record_id text NOT NULL,
  side      text NOT NULL,
  claim_id  uuid NOT NULL,
  values    jsonb NOT NULL,
  echoed    text[] NOT NULL DEFAULT '{}',  -- fields already reported back
  result    text NOT NULL DEFAULT 'unconfirmed',
  sent_at   timestamptz NOT NULL
);
CREATE INDEX sent_write_record ON sent_write (record_id, side, sent_at);
CREATE INDEX sent_write_claim ON sent_write (claim_id);

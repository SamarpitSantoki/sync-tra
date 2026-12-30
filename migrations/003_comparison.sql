-- One row per nightly comparison or catch-up. A row without finished_at is waiting or
-- running, so a run that was cut off starts again.
CREATE TABLE comparison_run (
  id           bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  kind         text NOT NULL CHECK (kind IN ('nightly', 'catch_up')),
  run_key      text UNIQUE,             -- one nightly run per date
  since        timestamptz,             -- catch-up only: compare records changed after this
  repair       boolean NOT NULL,
  reason       text NOT NULL,
  requested_at timestamptz NOT NULL,
  next_try_at  timestamptz NOT NULL,
  started_at   timestamptz,
  finished_at  timestamptz,
  checked      int NOT NULL DEFAULT 0,  -- records read, both sides together
  error        text
);
CREATE INDEX comparison_run_open ON comparison_run (next_try_at) WHERE finished_at IS NULL;

CREATE TABLE comparison_difference (
  id          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  run_id      bigint NOT NULL REFERENCES comparison_run (id) ON DELETE CASCADE,
  side        text NOT NULL,
  record_type text NOT NULL,
  record_id   text NOT NULL,
  field       text NOT NULL,            -- '*' for a whole record
  stored      jsonb,
  actual      jsonb,
  modified_at timestamptz,
  cause       text NOT NULL,
  action      text
);
CREATE INDEX comparison_difference_record ON comparison_difference (run_id, record_id, field);
CREATE INDEX comparison_difference_todo ON comparison_difference (run_id, id) WHERE action IS NULL;

-- Lets the nightly job walk stored records in the same order as the exports.
CREATE INDEX sync_record_in_order ON sync_record (record_type, record_id COLLATE "C");

-- When webhooks could last be received and queued.
CREATE TABLE receiver_health (
  id              boolean PRIMARY KEY DEFAULT true CHECK (id),
  last_healthy_at timestamptz NOT NULL
);

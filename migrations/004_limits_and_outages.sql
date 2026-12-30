-- One request budget shared by every worker. The last slot may be in the future.
CREATE TABLE rate_limit (
  name        text PRIMARY KEY,
  last_slot   timestamptz NOT NULL,
  slowed_rate double precision,   -- requests per second right after slowing down
  slowed_at   timestamptz
);

-- Present while a side is down, and until its catch-up has finished.
CREATE TABLE side_outage (
  side          text PRIMARY KEY,
  down_since    timestamptz NOT NULL,
  next_check_at timestamptz NOT NULL,
  catch_up_id   bigint REFERENCES comparison_run (id) ON DELETE SET NULL,
  back_at       timestamptz
);

ALTER TABLE outbox ADD COLUMN waiting_since timestamptz NOT NULL DEFAULT now();

-- So an alert that keeps being true is repeated once an hour, not every minute.
CREATE TABLE repeated_alert (
  name    text PRIMARY KEY,
  sent_at timestamptz NOT NULL
);

CREATE INDEX sent_write_sent_at ON sent_write (sent_at);

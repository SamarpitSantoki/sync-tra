-- Everything a system admin has to look at: values we refused to guess, and
-- events that kept failing. Rows stay until someone retries or dismisses them.
CREATE TABLE review_item (
  id          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  kind        text NOT NULL CHECK (kind IN ('unknown_status', 'event_failed')),
  dedupe_key  text NOT NULL UNIQUE,
  source      text NOT NULL,
  record_id   text,
  reason      text NOT NULL,
  event       jsonb NOT NULL,
  status      text NOT NULL DEFAULT 'open' CHECK (status IN ('open', 'retried', 'dismissed')),
  created_at  timestamptz NOT NULL DEFAULT now(),
  resolved_at timestamptz
);
CREATE INDEX review_item_open ON review_item (created_at) WHERE status = 'open';

-- When we last heard from each side, for the silence alert.
CREATE TABLE side_health (
  side          text PRIMARY KEY,
  last_seen_at  timestamptz NOT NULL,
  last_alert_at timestamptz
);

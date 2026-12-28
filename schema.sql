-- sendline message ledger (used when DATABASE_URL is set)
CREATE TABLE IF NOT EXISTS message_events (
  id BIGSERIAL PRIMARY KEY,
  message_id TEXT NOT NULL,
  sender_id TEXT NOT NULL,
  lane TEXT NOT NULL,
  event_type TEXT NOT NULL,
  carrier TEXT,
  at TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS message_events_message_id_idx
  ON message_events (message_id);
CREATE INDEX IF NOT EXISTS message_events_sender_at_idx
  ON message_events (sender_id, at);

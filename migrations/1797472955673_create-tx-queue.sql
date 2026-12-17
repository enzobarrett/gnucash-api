-- Up Migration
CREATE TABLE tx_queue (
  external_id TEXT PRIMARY KEY,
  db_name TEXT NOT NULL,
  account_path TEXT NOT NULL,
  tx_date TEXT NOT NULL,
  description TEXT NOT NULL,
  amount_cents BIGINT NOT NULL,
  synced BOOLEAN NOT NULL DEFAULT FALSE,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  synced_at TIMESTAMPTZ
);

CREATE INDEX idx_tx_queue_pending ON tx_queue (synced) WHERE synced = FALSE;

-- Down Migration
DROP TABLE tx_queue;

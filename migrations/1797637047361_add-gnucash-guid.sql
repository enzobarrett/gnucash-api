-- Up Migration
ALTER TABLE tx_queue
ADD COLUMN IF NOT EXISTS gnucash_tx_guid TEXT;

-- Down Migration
ALTER TABLE tx_queue
DROP COLUMN IF EXISTS gnucash_tx_guid;

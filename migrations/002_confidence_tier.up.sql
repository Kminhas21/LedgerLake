CREATE TABLE blocks (
  block_number BIGINT PRIMARY KEY,
  block_hash   TEXT NOT NULL,
  parent_hash  TEXT NOT NULL,
  timestamp    TIMESTAMPTZ NOT NULL,
  confidence   TEXT NOT NULL DEFAULT 'unsafe'
                 CHECK (confidence IN ('unsafe','safe','finalized'))
);
CREATE INDEX idx_blocks_confidence ON blocks(confidence);

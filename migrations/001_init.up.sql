-- swap_events: append-only raw event log
CREATE TABLE swap_events (
  id              BIGSERIAL PRIMARY KEY,
  block_number    BIGINT       NOT NULL,
  block_hash      TEXT         NOT NULL,
  parent_hash     TEXT         NOT NULL,
  log_index       INT          NOT NULL,
  tx_hash         TEXT         NOT NULL,
  pool_address    TEXT         NOT NULL,
  sender          TEXT         NOT NULL,
  amount0         NUMERIC      NOT NULL,
  amount1         NUMERIC      NOT NULL,
  sqrt_price_x96  NUMERIC      NOT NULL,
  tick            INT          NOT NULL,
  liquidity       NUMERIC      NOT NULL,
  block_timestamp TIMESTAMPTZ  NOT NULL,
  ingested_at     TIMESTAMPTZ  NOT NULL DEFAULT now(),
  confidence      TEXT         NOT NULL DEFAULT 'unsafe'
                    CHECK (confidence IN ('unsafe','safe','finalized')),
  status          TEXT         NOT NULL DEFAULT 'canonical'
                    CHECK (status IN ('canonical','orphaned')),
  UNIQUE (block_hash, log_index)
);
CREATE INDEX idx_swap_events_block ON swap_events(block_number);
CREATE INDEX idx_swap_events_pool_block ON swap_events(pool_address, block_number);
CREATE INDEX idx_swap_events_status ON swap_events(status) WHERE status = 'canonical';

-- commit_log: ordered transaction log (LedgerLake's source of truth for versions)
CREATE TABLE commit_log (
  version_id          BIGSERIAL PRIMARY KEY,
  table_name          TEXT        NOT NULL,
  operation           TEXT        NOT NULL
                        CHECK (operation IN ('append','rollback','schema_change')),
  block_range_start   BIGINT,
  block_range_end     BIGINT,
  affected_row_count  INT         NOT NULL DEFAULT 0,
  parent_version_id   BIGINT REFERENCES commit_log(version_id),
  created_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_commit_log_table_version ON commit_log(table_name, version_id);

-- Whale Tracker schema v11 (PostgreSQL / Supabase): smart-money metrics + noise flags.
--   trades.block_number                 block-distance rules (ping-pong within 1-5 blocks, early entry after LP add)
--   wallet_metrics.closed_trades/...    win rate = winning_trades / closed_trades, holding time, early entries
--   wallet_flags                        why an address is treated as noise (ping_pong, cluster_funding, ...)
-- The app applies the same changes automatically at startup (Database.init); run this by hand only if you prefer.
-- Safe to re-run. Existing rows are untouched (new columns are NULL / 0).

BEGIN;

-- "transactions" in the design = the existing trades table (one row per (chain, tx_hash, wallet_addr))
ALTER TABLE trades ADD COLUMN IF NOT EXISTS block_number BIGINT;
CREATE INDEX IF NOT EXISTS idx_trades_token_block ON trades (chain, token_out, block_number);

ALTER TABLE wallet_metrics ADD COLUMN IF NOT EXISTS closed_trades       INTEGER NOT NULL DEFAULT 0;
ALTER TABLE wallet_metrics ADD COLUMN IF NOT EXISTS winning_trades      INTEGER NOT NULL DEFAULT 0;
ALTER TABLE wallet_metrics ADD COLUMN IF NOT EXISTS win_rate            DOUBLE PRECISION;  -- NULL while closed_trades = 0
ALTER TABLE wallet_metrics ADD COLUMN IF NOT EXISTS avg_holding_seconds DOUBLE PRECISION;
ALTER TABLE wallet_metrics ADD COLUMN IF NOT EXISTS early_entries       INTEGER NOT NULL DEFAULT 0;

CREATE TABLE IF NOT EXISTS wallet_flags (
    id          SERIAL PRIMARY KEY,
    chain       VARCHAR NOT NULL,
    address     VARCHAR NOT NULL,                 -- lowercased
    flag        VARCHAR NOT NULL,
    hits        INTEGER NOT NULL DEFAULT 1,
    evidence    TEXT,                             -- JSON
    first_seen  TIMESTAMPTZ DEFAULT now(),
    last_seen   TIMESTAMPTZ DEFAULT now(),
    expires_at  TIMESTAMPTZ,                      -- NULL = permanent
    CONSTRAINT uq_wallet_flags_chain_addr_flag UNIQUE (chain, address, flag),
    CONSTRAINT ck_wallet_flags_flag CHECK (flag IN ('ping_pong','cluster_funding','periodic_pattern','mev_bot'))
);
CREATE INDEX IF NOT EXISTS idx_wallet_flags_active ON wallet_flags (chain, expires_at);

-- Supabase exposes the public schema through its REST API. The backend connects as the table owner and is not
-- affected by RLS; enabling it with no policies keeps anon/authenticated API keys from reading the table.
ALTER TABLE wallet_flags ENABLE ROW LEVEL SECURITY;

UPDATE _schema SET version = 11 WHERE version < 11;

COMMIT;

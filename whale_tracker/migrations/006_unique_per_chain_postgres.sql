-- Whale Tracker schema v6 (PostgreSQL / Supabase): wallets and tokens are unique PER CHAIN.
--   wallets: UNIQUE(address)       -> UNIQUE(address, chain)
--   tokens:  UNIQUE(contract_addr) -> UNIQUE(chain, contract_addr)
-- The app applies this automatically at startup (Database.init); run it by hand only if you prefer to.
-- Safe to re-run. No rows are changed; ids are preserved, so signals.wallet_id etc. stay valid.
-- Take a backup first (Supabase: Database > Backups, or pg_dump).

BEGIN;

ALTER TABLE wallets DROP CONSTRAINT IF EXISTS wallets_address_key;
ALTER TABLE wallets DROP CONSTRAINT IF EXISTS uq_wallets_address_chain;
ALTER TABLE wallets ADD CONSTRAINT uq_wallets_address_chain UNIQUE (address, chain);

ALTER TABLE tokens DROP CONSTRAINT IF EXISTS tokens_contract_addr_key;
ALTER TABLE tokens DROP CONSTRAINT IF EXISTS uq_tokens_chain_contract;
ALTER TABLE tokens ADD CONSTRAINT uq_tokens_chain_contract UNIQUE (chain, contract_addr);

UPDATE _schema SET version = 6 WHERE version < 6;

COMMIT;

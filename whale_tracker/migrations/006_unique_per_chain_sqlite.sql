-- Whale Tracker schema v6 (SQLite): wallets and tokens are unique PER CHAIN.
--   wallets: UNIQUE(address)       -> UNIQUE(address, chain)
--   tokens:  UNIQUE(contract_addr) -> UNIQUE(chain, contract_addr)
-- SQLite cannot alter a constraint, so each table is rebuilt (SQLite's documented procedure).
-- The app applies this automatically at startup (Database.init); run it by hand only if you prefer to:
--     cp whale_tracker.db whale_tracker.db.bak && sqlite3 whale_tracker.db < migrations/006_unique_per_chain_sqlite.sql
-- Run it ONCE on a database that still has the old rules (re-running on a migrated DB is harmless but pointless).
-- ids are copied as they are, so signals.wallet_id and wallet_stats.wallet_id keep pointing at the right rows.

PRAGMA foreign_keys = OFF;
BEGIN;

CREATE TABLE wallets_new (
	id INTEGER NOT NULL,
	address VARCHAR NOT NULL,
	chain VARCHAR NOT NULL,
	label VARCHAR,
	cluster VARCHAR,
	score FLOAT,
	status VARCHAR DEFAULT 'active',
	added_at DATETIME DEFAULT CURRENT_TIMESTAMP,
	updated_at DATETIME DEFAULT CURRENT_TIMESTAMP,
	PRIMARY KEY (id),
	CONSTRAINT uq_wallets_address_chain UNIQUE (address, chain)
);
INSERT INTO wallets_new (id, address, chain, label, cluster, score, status, added_at, updated_at)
     SELECT id, address, chain, label, cluster, score, status, added_at, updated_at FROM wallets;
DROP TABLE wallets;
ALTER TABLE wallets_new RENAME TO wallets;

CREATE TABLE tokens_new (
	id INTEGER NOT NULL,
	contract_addr VARCHAR NOT NULL,
	chain VARCHAR,
	symbol VARCHAR,
	decimals INTEGER,
	is_spam BOOLEAN DEFAULT 0,
	price_source VARCHAR,
	last_price FLOAT,
	last_price_update DATETIME,
	PRIMARY KEY (id),
	CONSTRAINT uq_tokens_chain_contract UNIQUE (chain, contract_addr)
);
INSERT INTO tokens_new (id, contract_addr, chain, symbol, decimals, is_spam, price_source, last_price, last_price_update)
     SELECT id, contract_addr, chain, symbol, decimals, is_spam, price_source, last_price, last_price_update FROM tokens;
DROP TABLE tokens;
ALTER TABLE tokens_new RENAME TO tokens;

UPDATE _schema SET version = 6 WHERE version < 6;

COMMIT;
PRAGMA foreign_keys = ON;

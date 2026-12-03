import asyncio
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest
from sqlalchemy.engine import Connection

from whale_tracker.core import config
from whale_tracker.bot import telegram_bot
from whale_tracker.tests.botutil import call
from whale_tracker.core.chains import chain_tag
from whale_tracker.db import Database
from whale_tracker.ingest.worker import WebhookWorker
from whale_tracker.models import NormalizedTransfer, PricedTrade
from whale_tracker.notify.notifier import Notifier
from whale_tracker.pipeline.orchestrator import remember_decimals
from whale_tracker.pipeline.token_meta import cache_token, get_token_info
from whale_tracker.signals.aggregation_engine import ConsensusAlert, Stake
from whale_tracker.signals.engine import evaluate_trade
from whale_tracker.tests.dbutil import make_db, q, q1, x

ROOT = Path(__file__).resolve().parent.parent
ADDR = "0x" + "a" * 40
TOKEN = "0x" + "e" * 40


def run(coro):
    return asyncio.run(coro)


# ======================= the same address on two chains = two wallets =======================

def test_same_address_on_two_chains_creates_two_independent_records(tmp_path):
    db = make_db(tmp_path / "t.db")
    eth = run(db.add_wallet(ADDR, "ethereum"))
    arb = run(db.add_wallet(ADDR, "arbitrum"))

    assert eth != arb
    assert q(db, "SELECT address, chain FROM wallets ORDER BY id") == [(ADDR, "ethereum"), (ADDR, "arbitrum")]

    # independent state
    run(db.update_wallet_score(arb, 90.0))
    assert run(db.set_wallet_status(ADDR, "ethereum", "muted")) is True
    assert run(db.get_wallet(ADDR, "ethereum"))["status"] == "muted" and run(db.get_wallet(ADDR, "ethereum"))["score"] is None
    assert run(db.get_wallet(ADDR, "arbitrum"))["status"] == "active" and run(db.get_wallet(ADDR, "arbitrum"))["score"] == 90.0


def test_adding_twice_on_the_same_chain_is_idempotent_and_keeps_existing_data(tmp_path):
    db = make_db(tmp_path / "t.db")
    first = run(db.add_wallet(ADDR, "arbitrum"))
    run(db.update_wallet_score(first, 77.0))
    assert run(db.add_wallet(ADDR.upper().replace("0X", "0x"), "arbitrum")) == first
    assert q1(db, "SELECT COUNT(*) FROM wallets")[0] == 1 and run(db.get_wallet(ADDR, "arbitrum"))["score"] == 77.0


def test_lookups_require_the_chain_and_never_cross_chains(tmp_path):
    db = make_db(tmp_path / "t.db")
    run(db.add_wallet(ADDR, "arbitrum"))
    assert run(db.get_wallet(ADDR, "ethereum")) is None                      # not tracked there
    assert run(db.set_wallet_status(ADDR, "ethereum", "inactive")) is False   # and can't be changed there
    assert run(db.get_wallet(ADDR, "arbitrum"))["status"] == "active"
    with pytest.raises(TypeError):
        run(db.get_wallet(ADDR))
    with pytest.raises(TypeError):
        run(db.set_wallet_status(ADDR, "inactive"))
    run(db.add_wallet(ADDR, "ethereum"))
    assert [w["chain"] for w in run(db.get_wallets_by_address(ADDR))] == ["arbitrum", "ethereum"]


def test_watchlist_can_be_filtered_by_chain(tmp_path):
    db = make_db(tmp_path / "t.db")
    run(db.add_wallet(ADDR, "ethereum"))
    run(db.add_wallet(ADDR, "arbitrum"))
    run(db.add_wallet("0x" + "b" * 40, "arbitrum"))
    assert len(run(db.get_watchlist())) == 3
    assert {w["address"] for w in run(db.get_watchlist(chain="arbitrum"))} == {ADDR, "0x" + "b" * 40}
    assert [w["chain"] for w in run(db.get_watchlist(chain="ethereum"))] == ["ethereum"]


# ======================= signal engine and worker pick the right chain =======================

def priced_trade(chain):
    return PricedTrade(chain=chain, tx_hash="0x" + "1" * 64, wallet_addr=ADDR, trade_type="swap", side="buy",
                       token_in_addr="0xusdc", token_out_addr=TOKEN, amount_in="1", amount_out="1",
                       price_usd=1.0, value_usd=100_000.0, price_source="stablecoin", confidence="high",
                       timestamp=datetime(2026, 1, 1, tzinfo=timezone.utc))


def test_engine_uses_the_wallet_of_the_trades_chain(tmp_path):
    db = make_db(tmp_path / "t.db")
    eth = run(db.add_wallet(ADDR, "ethereum"))
    arb = run(db.add_wallet(ADDR, "arbitrum"))
    run(db.update_wallet_score(eth, 10.0))
    run(db.update_wallet_score(arb, 90.0))

    sig = run(evaluate_trade(priced_trade("arbitrum"), db, {"usd_threshold": 50_000}))
    assert sig["wallet_id"] == arb and sig["wallet_score"] == 90.0
    sig = run(evaluate_trade(priced_trade("ethereum"), db, {"usd_threshold": 50_000}))
    assert sig["wallet_id"] == eth and sig["wallet_score"] == 10.0
    assert run(evaluate_trade(priced_trade("bsc"), db, {"usd_threshold": 50_000})) is None   # not tracked on bsc


ARB_USDC = "0xaf88d065e77c8cc2239327c5edb3a432268e5831"
ARB_WETH = "0x82af49447d8a07e3bd95bd0d56f35241523fbab1"
POOL = "0x" + "9" * 40


def _act(frm, to, token, decimals, raw, idx, tx):
    return {"fromAddress": frm, "toAddress": to, "hash": tx, "blockNum": "0x10", "category": "token",
            "blockTimestamp": "2026-10-04T12:00:00",
            "rawContract": {"address": token, "decimals": decimals, "rawValue": hex(raw)}, "log": {"logIndex": hex(idx)}}


class Capture:
    def __init__(self):
        self.signals = []

    async def send_signal(self, s):
        self.signals.append(s)


def test_worker_only_acts_on_wallets_tracked_on_the_events_own_chain(tmp_path):
    """A wallet watched on arbitrum must not produce trades from an ethereum webhook, and vice versa."""
    db = make_db(tmp_path / "t.db")
    run(db.add_wallet(ADDR, "arbitrum"))                       # tracked on arbitrum ONLY
    payload = {"event": {"activity": [_act(ADDR, POOL, ARB_USDC, 6, 100_000 * 10**6, 1, "0x" + "c" * 64),
                                      _act(POOL, ADDR, ARB_WETH, 18, 50 * 10**18, 2, "0x" + "c" * 64)]}}

    async def deliver(chain):
        await db.save_raw_event(chain, payload)
        cap = Capture()
        worker = WebhookWorker(db, {}, cap)
        await worker.start()
        for _ in range(100):
            if not await db.count_unfinished_raw_events():
                break
            await asyncio.sleep(0.1)
        await worker.stop()
        return cap

    assert run(deliver("ethereum")).signals == []                      # same address, other chain: ignored
    assert q1(db, "SELECT COUNT(*) FROM trades")[0] == 0
    cap = run(deliver("arbitrum"))
    assert len(cap.signals) == 1 and cap.signals[0]["chain"] == "arbitrum"


# ======================= Telegram commands =======================

EVAL = {"score": 60.0, "excluded": None, "metrics": {"num_trades": 12, "win_rate": 0.5, "profit_factor": 2.0, "drawdown": 0.1}}


def upd(text_args=None):
    return SimpleNamespace(effective_user=SimpleNamespace(id=1), message=SimpleNamespace(reply_text=AsyncMock())), \
        SimpleNamespace(args=text_args or [])


def last(u):
    return u.message.reply_text.await_args.args[0]


@pytest.fixture
def bot(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "ALLOWED_CHAT_IDS", [1])
    monkeypatch.setattr(config, "WEBHOOKS", {"ethereum": {"id": "w1", "signing_key": "k"},
                                             "arbitrum": {"id": "w2", "signing_key": "k"}})
    monkeypatch.setattr(telegram_bot, "db", make_db(tmp_path / "t.db"))
    sync = AsyncMock(return_value=True)
    with patch.object(telegram_bot, "sync_webhook_addresses", sync), \
            patch.object(telegram_bot, "score_wallet_address", AsyncMock(return_value=EVAL)):
        yield SimpleNamespace(db=telegram_bot.db, sync=sync)


def cmd(handler, *args):
    u, ctx = upd(list(args))
    run(call(handler, u, ctx))      # waits for the background job when the handler is /add
    return u


def test_add_to_two_chains_makes_two_wallets_and_two_webhook_subscriptions(bot):
    u1 = cmd(telegram_bot.add_handle, ADDR, "ethereum")
    u2 = cmd(telegram_bot.add_handle, ADDR, "arbitrum")

    assert q(bot.db, "SELECT address, chain, status FROM wallets ORDER BY id") == [(ADDR, "ethereum", "active"), (ADDR, "arbitrum", "active")]
    assert [(c.args[0], c.kwargs["add"]) for c in bot.sync.await_args_list] == [("ethereum", [ADDR]), ("arbitrum", [ADDR])]
    assert "[ETH]" in last(u1) and "[ARB]" in last(u2)
    again = cmd(telegram_bot.add_handle, ADDR, "arbitrum")
    assert "already being watched" in last(again) and bot.sync.await_count == 2


def test_add_without_a_chain_is_refused_when_several_are_configured(bot):
    u = cmd(telegram_bot.add_handle, ADDR)
    assert "Which chain" in last(u) and q1(bot.db, "SELECT COUNT(*) FROM wallets")[0] == 0


def test_add_without_a_chain_uses_the_only_configured_one(bot, monkeypatch):
    monkeypatch.setattr(config, "WEBHOOKS", {"arbitrum": {"id": "w2", "signing_key": "k"}})
    u = cmd(telegram_bot.add_handle, ADDR)
    assert q(bot.db, "SELECT chain FROM wallets") == [("arbitrum",)] and "[ARB]" in last(u)


def test_remove_needs_the_chain_when_the_address_is_on_several(bot):
    cmd(telegram_bot.add_handle, ADDR, "ethereum")
    cmd(telegram_bot.add_handle, ADDR, "arbitrum")
    bot.sync.reset_mock()

    ambiguous = cmd(telegram_bot.remove_handle, ADDR)
    assert "several chains" in last(ambiguous) and "ethereum" in last(ambiguous) and "arbitrum" in last(ambiguous)
    assert bot.sync.await_count == 0 and q(bot.db, "SELECT status FROM wallets") == [("active",), ("active",)]

    done = cmd(telegram_bot.remove_handle, ADDR, "arbitrum")
    assert "[ARB]" in last(done)
    bot.sync.assert_awaited_once_with("arbitrum", add=[], remove=[ADDR])
    assert q(bot.db, "SELECT chain, status FROM wallets ORDER BY id") == [("ethereum", "active"), ("arbitrum", "inactive")]

    only_left = cmd(telegram_bot.remove_handle, ADDR)           # now unambiguous: only ethereum is still active
    assert "[ETH]" in last(only_left)
    assert q(bot.db, "SELECT status FROM wallets") == [("inactive",), ("inactive",)]


def test_mute_targets_only_the_named_chain(bot):
    cmd(telegram_bot.add_handle, ADDR, "ethereum")
    cmd(telegram_bot.add_handle, ADDR, "arbitrum")
    assert "several chains" in last(cmd(telegram_bot.mute_handle, ADDR))
    done = cmd(telegram_bot.mute_handle, ADDR, "ethereum")
    assert "[ETH]" in last(done)
    assert q(bot.db, "SELECT chain, status FROM wallets ORDER BY id") == [("ethereum", "muted"), ("arbitrum", "active")]
    assert "not found on that chain" in last(cmd(telegram_bot.mute_handle, ADDR, "bsc"))


def test_watchlist_and_status_show_the_network_tag_and_only_real_chains(bot):
    cmd(telegram_bot.add_handle, ADDR, "ethereum")
    cmd(telegram_bot.add_handle, ADDR, "arbitrum")
    wl = last(cmd(telegram_bot.watchlist_handle))
    assert "[ETH]" in wl and "[ARB]" in wl and wl.count(ADDR[:10]) == 2
    status = last(cmd(telegram_bot.status_handle))
    assert "Connected chains: [ETH], [ARB]" in status and "BSC" not in status


# ======================= network tag on every notification =======================

def sig(chain):
    return {"signal_id": 1, "wallet_addr": ADDR, "chain": chain, "token_addr": "NATIVE", "side": "buy", "level": "medium",
            "value_usd_total": 5000.0, "price_at_signal": 100.0, "signal_type": "whale_buy", "tags": []}


def alert(chain):
    return ConsensusAlert(chain=chain, token_addr="NATIVE", side="buy", strength="HIGH", strength_score=8.0,
                          wallet_count=3, total_usd=1e6, stakes=[Stake(1, ADDR, 80, 1e6)], window_minutes=15,
                          group_key="g", first_seen=datetime(2026, 1, 1), last_seen=datetime(2026, 1, 1))


@pytest.mark.parametrize("chain,tag", [("ethereum", "[ETH]"), ("arbitrum", "[ARB]"), ("bsc", "[BSC]"), ("zksync", "[ZKSYNC]")])
def test_every_message_starts_with_the_network_tag(chain, tag):
    n = Notifier(None, [1])
    assert n._format_message(sig(chain)).startswith(tag)
    assert n._format_consensus(alert(chain)).startswith(tag)
    assert n._format_consensus(alert(chain)).split("\n")[0].count("PHÁT HIỆN ĐỒNG THUẬN") == 1


def test_chain_tag_helper():
    assert chain_tag("arbitrum") == "[ARB]" and chain_tag("bsc") == "[BSC]" and chain_tag("") == "[?]"


def test_held_signals_released_later_keep_their_tag(tmp_path):
    from whale_tracker.signals.aggregation_engine import AggregationEngine
    from whale_tracker.tests.test_aggregation import Sink, add, minutes

    db = make_db(tmp_path / "t.db")

    async def go():
        sink = Sink()
        eng = AggregationEngine(db, sink.signal, sink.alert, window_minutes=15, min_wallets=3, hold_singles=True, enabled=True)
        s = await add(db, 1, minutes(0), chain="arbitrum")
        await eng.submit(s, now=minutes(0))
        await eng.flush_expired(minutes(20))
        return sink.signals[0]

    released = run(go())
    assert released["chain"] == "arbitrum" and Notifier(None, [1])._format_message(released).startswith("[ARB]")


# ======================= token cache keyed by (chain, address) =======================

def test_same_contract_address_keeps_separate_decimals_per_chain():
    """USDT is 6 decimals on Ethereum but 18 on BSC: one shared cache would make one of them wrong."""
    cache_token(TOKEN, "USDT", 6, chain="ethereum")
    cache_token(TOKEN, "USDT", 18, chain="bsc")
    assert get_token_info(TOKEN, "ethereum") == ("USDT", 6)
    assert get_token_info(TOKEN, "bsc") == ("USDT", 18)
    assert get_token_info(TOKEN, "arbitrum") == (None, None)           # never cached there: unknown, not borrowed
    assert get_token_info(TOKEN.upper().replace("0X", "0x"), "bsc") == ("USDT", 18)


def test_cache_token_cannot_be_called_without_a_chain():
    with pytest.raises(TypeError):
        cache_token(TOKEN, "X", 6)


def test_known_tokens_do_not_leak_across_chains():
    eth_usdc = "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48"
    assert get_token_info(eth_usdc, "ethereum") == ("USDC", 6)
    assert get_token_info(eth_usdc, "arbitrum") == (None, None)


def _transfer(chain, decimals):
    return NormalizedTransfer(chain=chain, tx_hash="0x1", log_index=1, from_addr="0xa", to_addr="0xb", token_addr=TOKEN,
                              amount="1", decimals=decimals, block=1, timestamp=datetime(2026, 1, 1), category="token")


def test_decimals_learned_from_payloads_are_remembered_per_chain():
    remember_decimals([_transfer("ethereum", 6), _transfer("bsc", 18)])
    assert get_token_info(TOKEN, "ethereum")[1] == 6 and get_token_info(TOKEN, "bsc")[1] == 18


def test_pricing_the_same_raw_amount_gives_chain_specific_values():
    """The visible effect of the old shared cache: the second chain was valued with the first chain's decimals."""
    import whale_tracker.pricing.dexscreener as dex
    from whale_tracker.models import TradeCandidate
    from whale_tracker.pricing.service import price_trade_async

    def candidate(chain):
        return TradeCandidate(chain=chain, tx_hash="0x1", wallet_addr=ADDR, trade_type="swap", side="buy",
                              token_in_addr="0x" + "7" * 40, token_out_addr=TOKEN, amount_in="1",
                              amount_out=str(10**18), counterparty_addr=None)

    remember_decimals([_transfer("ethereum", 6), _transfer("arbitrum", 18)])
    def pairs(chain):
        return {"pairs": [{"chainId": chain, "pairAddress": "0xp", "baseToken": {"address": TOKEN}, "priceUsd": "2",
                           "volume": {"h24": 1}, "liquidity": {"usd": 500_000}}]}

    with patch.object(dex, "_http_get_json", AsyncMock(side_effect=lambda url: pairs(dex_chain.pop()))) as _:
        dex_chain = ["ethereum"]
        eth = run(price_trade_async(candidate("ethereum")))
        dex._CACHE.clear()
        dex_chain = ["arbitrum"]
        arb = run(price_trade_async(candidate("arbitrum")))
    assert eth.value_usd == pytest.approx(10**18 / 10**6 * 2) and arb.value_usd == pytest.approx(2.0)


def test_tokens_table_is_unique_per_chain_and_contract(tmp_path):
    db = make_db(tmp_path / "t.db")
    run(db.save_token(TOKEN, "ethereum", "USDT", 6))
    run(db.save_token(TOKEN, "bsc", "USDT", 18))
    run(db.save_token(TOKEN, "bsc", "DUP", 1))              # same (chain, contract): ignored
    assert q1(db, "SELECT COUNT(*) FROM tokens")[0] == 2
    assert run(db.get_token(TOKEN, "ethereum"))["decimals"] == 6 and run(db.get_token(TOKEN, "bsc"))["decimals"] == 18
    assert run(db.get_token(TOKEN, "arbitrum")) is None


# ======================= migration of existing databases =======================

LEGACY_SQL = """
PRAGMA foreign_keys = OFF; BEGIN;
CREATE TABLE wallets_old (id INTEGER NOT NULL, address VARCHAR NOT NULL, chain VARCHAR NOT NULL, label VARCHAR,
  cluster VARCHAR, score FLOAT, status VARCHAR DEFAULT 'active', added_at DATETIME DEFAULT CURRENT_TIMESTAMP,
  updated_at DATETIME DEFAULT CURRENT_TIMESTAMP, PRIMARY KEY (id), UNIQUE (address));
INSERT INTO wallets_old SELECT id, address, chain, label, cluster, score, status, added_at, updated_at FROM wallets;
DROP TABLE wallets; ALTER TABLE wallets_old RENAME TO wallets;
CREATE TABLE tokens_old (id INTEGER NOT NULL, contract_addr VARCHAR NOT NULL, chain VARCHAR, symbol VARCHAR,
  decimals INTEGER, is_spam BOOLEAN DEFAULT 0, price_source VARCHAR, last_price FLOAT, last_price_update DATETIME,
  PRIMARY KEY (id), UNIQUE (contract_addr));
INSERT INTO tokens_old SELECT id, contract_addr, chain, symbol, decimals, is_spam, price_source, last_price, last_price_update FROM tokens;
DROP TABLE tokens; ALTER TABLE tokens_old RENAME TO tokens;
UPDATE _schema SET version = 5;
COMMIT; PRAGMA foreign_keys = ON;
"""


def legacy_db(path):
    """A database exactly as the previous release left it: UNIQUE(address), data, and rows that point at wallets."""
    db = make_db(path)
    run(db.add_wallet("0x" + "1" * 40, "ethereum", label="whale-one"))
    run(db.add_wallet("0x" + "2" * 40, "arbitrum"))
    run(db.update_wallet_score(2, 88.5))
    run(db.set_wallet_status("0x" + "1" * 40, "ethereum", "muted"))
    run(db.save_token(TOKEN, "ethereum", "TKN", 6))
    run(db.save_signal(2, "arbitrum", "0xT", "buy", "whale_buy", 5.0, "low", "m", 1.0, 2.0))
    conn = sqlite3.connect(path)
    conn.executescript(LEGACY_SQL)
    conn.close()
    return db


def unique_rules(path, table):
    conn = sqlite3.connect(path)
    rules = []
    for _, name, unique, *_ in conn.execute(f"PRAGMA index_list({table})"):
        if unique:
            rules.append(tuple(r[2] for r in conn.execute(f"PRAGMA index_info({name})")))
    return rules


def test_legacy_database_really_forbids_the_same_address_on_two_chains(tmp_path):
    path = tmp_path / "old.db"
    legacy_db(path)
    assert unique_rules(path, "wallets") == [("address",)]
    with pytest.raises(sqlite3.IntegrityError):
        sqlite3.connect(path).execute("INSERT INTO wallets (address, chain) VALUES (?, 'arbitrum')", ("0x" + "1" * 40,))


def test_migration_keeps_every_row_and_id_and_unlocks_multi_chain(tmp_path):
    path = tmp_path / "old.db"
    legacy_db(path)
    before = sqlite3.connect(path).execute("SELECT id, address, chain, label, cluster, score, status, added_at, updated_at FROM wallets ORDER BY id").fetchall()
    tokens_before = sqlite3.connect(path).execute("SELECT * FROM tokens ORDER BY id").fetchall()

    db = make_db(path)                                   # startup runs the migration

    assert sqlite3.connect(path).execute("SELECT id, address, chain, label, cluster, score, status, added_at, updated_at FROM wallets ORDER BY id").fetchall() == before
    assert sqlite3.connect(path).execute("SELECT * FROM tokens ORDER BY id").fetchall() == tokens_before
    assert unique_rules(path, "wallets") == [("address", "chain")] and unique_rules(path, "tokens") == [("chain", "contract_addr")]
    assert q1(db, "SELECT MAX(version) FROM _schema")[0] == Database.SCHEMA_VERSION
    # existing foreign keys still resolve to the same wallet
    assert q(db, "SELECT w.address, w.chain FROM signals s JOIN wallets w ON w.id = s.wallet_id") == [("0x" + "2" * 40, "arbitrum")]
    # and the new capability works: the SAME address on another chain is now a separate record
    new_id = run(db.add_wallet("0x" + "1" * 40, "arbitrum"))
    assert new_id not in (1, 2) and q1(db, "SELECT COUNT(*) FROM wallets")[0] == 3
    run(db.save_token(TOKEN, "bsc", "TKN", 18))
    assert q1(db, "SELECT COUNT(*) FROM tokens")[0] == 2


def test_migration_is_idempotent(tmp_path):
    path = tmp_path / "old.db"
    legacy_db(path)
    make_db(path)
    snapshot = sqlite3.connect(path).execute("SELECT id, address, chain, label, cluster, score, status, added_at, updated_at FROM wallets ORDER BY id").fetchall()
    make_db(path)
    make_db(path)
    assert sqlite3.connect(path).execute("SELECT id, address, chain, label, cluster, score, status, added_at, updated_at FROM wallets ORDER BY id").fetchall() == snapshot
    assert not [r for r in sqlite3.connect(path).execute("SELECT name FROM sqlite_master") if r[0].endswith("_new")]


def test_a_crash_in_the_middle_of_the_rebuild_loses_nothing(tmp_path):
    """Fail at the worst moment (old table already dropped, rename not yet done): everything must roll back."""
    path = tmp_path / "old.db"
    legacy_db(path)
    before = sqlite3.connect(path).execute("SELECT id, address, chain, label, cluster, score, status, added_at, updated_at FROM wallets ORDER BY id").fetchall()
    real = Connection.exec_driver_sql

    def sabotage(self, statement, *args, **kwargs):
        if statement.startswith("ALTER TABLE wallets_new RENAME"):
            raise RuntimeError("simulated crash")
        return real(self, statement, *args, **kwargs)

    with patch.object(Connection, "exec_driver_sql", sabotage), pytest.raises(RuntimeError):
        make_db(path)

    conn = sqlite3.connect(path)
    assert conn.execute("SELECT id, address, chain, label, cluster, score, status, added_at, updated_at FROM wallets ORDER BY id").fetchall() == before        # table and rows intact
    assert unique_rules(path, "wallets") == [("address",)]                               # still the legacy rule
    assert not [r for r in conn.execute("SELECT name FROM sqlite_master") if r[0].endswith("_new")]
    make_db(path)                                                                        # and a normal restart then succeeds
    assert unique_rules(path, "wallets") == [("address", "chain")]


def test_the_shipped_sqlite_script_does_the_same_migration(tmp_path):
    path = tmp_path / "old.db"
    legacy_db(path)
    before = sqlite3.connect(path).execute("SELECT id, address, chain, label, cluster, score, status, added_at, updated_at FROM wallets ORDER BY id").fetchall()
    conn = sqlite3.connect(path)
    conn.executescript((ROOT / "migrations" / "006_unique_per_chain_sqlite.sql").read_text())
    conn.close()

    assert sqlite3.connect(path).execute("SELECT id, address, chain, label, cluster, score, status, added_at, updated_at FROM wallets ORDER BY id").fetchall() == before
    assert unique_rules(path, "wallets") == [("address", "chain")] and unique_rules(path, "tokens") == [("chain", "contract_addr")]
    make_db(path)                                                                        # the app agrees nothing is left to do
    assert unique_rules(path, "wallets") == [("address", "chain")]


def sql_statements(path):
    lines = [l for l in path.read_text().splitlines() if not l.strip().startswith("--")]
    return [s.strip() for s in "\n".join(lines).split(";") if s.strip() and s.strip().upper() not in ("BEGIN", "COMMIT")]


def test_pg_migration_in_code_and_the_shipped_script(pg_url):
    async def legacy(db):
        """Rewind a v6 Postgres database to the previous release's constraints and put data in it."""
        await db.execute("DELETE FROM signals")
        await db.execute("DELETE FROM wallets")
        await db.execute("DELETE FROM tokens")
        for stmt in ("ALTER TABLE wallets DROP CONSTRAINT IF EXISTS uq_wallets_address_chain",
                     "ALTER TABLE wallets DROP CONSTRAINT IF EXISTS wallets_address_key",
                     "ALTER TABLE wallets ADD CONSTRAINT wallets_address_key UNIQUE (address)",
                     "ALTER TABLE tokens DROP CONSTRAINT IF EXISTS uq_tokens_chain_contract",
                     "ALTER TABLE tokens DROP CONSTRAINT IF EXISTS tokens_contract_addr_key",
                     "ALTER TABLE tokens ADD CONSTRAINT tokens_contract_addr_key UNIQUE (contract_addr)",
                     "UPDATE _schema SET version = 5"):
            await db.execute(stmt)
        await db.execute("INSERT INTO wallets (address, chain, score) VALUES ('0xaa', 'ethereum', 42.0)")

    async def constraints(db):
        rows = await db.fetch_all("SELECT conname FROM pg_constraint WHERE conrelid IN ('wallets'::regclass, 'tokens'::regclass) AND contype='u'")
        return {r["conname"] for r in rows}

    async def go():
        db = Database(pg_url)
        await db.init()

        # 1) the app's own migration at startup
        await legacy(db)
        assert "wallets_address_key" in await constraints(db)
        with pytest.raises(Exception):
            await db.execute("INSERT INTO wallets (address, chain) VALUES ('0xaa', 'arbitrum')")  # legacy rule blocks it
        await db.init()
        after_code = await constraints(db)
        first = await db.add_wallet("0xaa", "arbitrum")
        row = (await db.fetch_all("SELECT score FROM wallets WHERE chain = 'ethereum'"))[0]

        # 2) the shipped SQL script, from the same legacy state
        await legacy(db)
        for stmt in sql_statements(ROOT / "migrations" / "006_unique_per_chain_postgres.sql"):
            await db.execute(stmt)
        after_sql = await constraints(db)
        version = (await db.fetch_all("SELECT MAX(version) AS v FROM _schema"))[0]["v"]
        await db.dispose()
        return after_code, first, row, after_sql, version

    after_code, first, row, after_sql, version = run(go())
    expected = {"uq_wallets_address_chain", "uq_tokens_chain_contract"}
    assert expected <= after_code and "wallets_address_key" not in after_code and "tokens_contract_addr_key" not in after_code
    assert first and row["score"] == 42.0
    assert expected <= after_sql and "wallets_address_key" not in after_sql
    assert version == 6


def test_identical_payloads_on_different_chains_are_different_events(tmp_path):
    db = make_db(tmp_path / "t.db")
    payload = {"event": {"activity": [{"hash": "0xabc"}]}}
    on_eth = run(db.save_raw_event("ethereum", payload))
    on_arb = run(db.save_raw_event("arbitrum", payload))
    assert on_eth != on_arb and q1(db, "SELECT COUNT(*) FROM raw_events")[0] == 2
    assert run(db.save_raw_event("arbitrum", payload)) == on_arb          # a true redelivery is still deduplicated

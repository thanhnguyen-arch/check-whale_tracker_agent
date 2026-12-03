import asyncio
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
from sqlalchemy import select
from sqlalchemy.dialects import postgresql
from sqlalchemy.pool import NullPool, QueuePool
from sqlalchemy.schema import CreateIndex, CreateTable

from whale_tracker.core import config
import whale_tracker.db as dbmod
from whale_tracker.db import (
    Base, Database, Trade, Wallet, as_utc, build_engine_config, to_async_url, utcnow,
)
from whale_tracker.tests.dbutil import make_db, q, q1, x, project_py

ROOT = Path(__file__).resolve().parent.parent
PG = "postgresql://postgres:s3cret@db.tekoyuzxebwtmwufheeb.supabase.co:5432/postgres"
POOLER = "postgresql://postgres.abc:s3cret@aws-0-ap-southeast-1.pooler.supabase.com:6543/postgres"


def run(coro):
    return asyncio.run(coro)


def pg(stmt) -> str:
    return str(stmt.compile(dialect=postgresql.dialect()))


# ---------- URL and engine configuration ----------

@pytest.mark.parametrize("given,expected", [
    ("postgresql://u:p@h:5432/db", "postgresql+asyncpg://u:p@h:5432/db"),
    ("postgres://u:p@h:5432/db", "postgresql+asyncpg://u:p@h:5432/db"),
    ("postgresql+asyncpg://u:p@h/db", "postgresql+asyncpg://u:p@h/db"),
    ("sqlite:///x.db", "sqlite+aiosqlite:///x.db"),
    ("sqlite+aiosqlite:///x.db", "sqlite+aiosqlite:///x.db"),
    ("whale_tracker.db", "sqlite+aiosqlite:///whale_tracker.db"),
    ("/tmp/x.db", "sqlite+aiosqlite:////tmp/x.db"),
])
def test_url_is_switched_to_an_async_driver(given, expected):
    assert to_async_url(given) == expected


def test_postgres_pool_settings():
    url, kwargs = build_engine_config(PG)
    assert url.drivername == "postgresql+asyncpg"
    assert (kwargs["pool_size"], kwargs["max_overflow"]) == (10, 20)
    assert kwargs["pool_pre_ping"] is True and kwargs["pool_recycle"] == 1800
    assert "connect_args" not in kwargs  # direct connection supports prepared statements


def test_database_object_uses_async_engine_with_a_real_pool_for_postgres():
    db = Database(PG)  # creating the engine does not connect
    assert db.dialect == "postgresql" and db.engine.dialect.driver == "asyncpg"
    assert isinstance(db.engine.pool, QueuePool) and db.engine.pool.size() == 10


def test_sqlite_uses_no_pool(tmp_path):
    db = Database(str(tmp_path / "t.db"))
    assert db.dialect == "sqlite" and isinstance(db.engine.pool, NullPool)


def test_supabase_pooler_disables_prepared_statements():
    url, kwargs = build_engine_config(POOLER)
    assert url.query["prepared_statement_cache_size"] == "0"
    assert kwargs["connect_args"]["statement_cache_size"] == 0
    names = {kwargs["connect_args"]["prepared_statement_name_func"]() for _ in range(5)}
    assert len(names) == 5  # unique per statement, as pgbouncer requires
    assert kwargs["pool_size"] == 10


def test_describe_never_leaks_the_password():
    assert "s3cret" not in Database(PG).describe()
    assert "db.tekoyuzxebwtmwufheeb.supabase.co" in Database(PG).describe()


# ---------- PostgreSQL SQL, compiled against the real Postgres dialect (no server needed) ----------

def test_every_table_compiles_for_postgres():
    ddl = {t.name: pg(CreateTable(t)) for t in Base.metadata.sorted_tables}
    assert set(ddl) == {"wallets", "wallet_stats", "raw_events", "transfers", "trades", "tokens",
                        "address_labels", "signals", "signal_outcomes", "consensus_alerts", "wallet_metrics", "wallet_flags", "_schema"}
    assert "log_index BIGINT" in ddl["transfers"]          # 32-bit INTEGER would overflow the synthetic indexes
    assert "TIMESTAMP WITH TIME ZONE" in ddl["raw_events"]
    assert "SERIAL" in ddl["wallets"] and "AUTOINCREMENT" not in ddl["wallets"]
    assert "UNIQUE (signal_id)" in ddl["signal_outcomes"]


def test_indexes_compile_for_postgres():
    sql = {i.name: pg(CreateIndex(i)) for t in Base.metadata.sorted_tables for i in t.indexes}
    assert set(sql) == {"idx_raw_events_tx", "idx_raw_events_status_received",
                        "idx_signals_wallet_time", "idx_signals_token_window",
                        "idx_trades_wallet_token", "idx_consensus_token_time",
                        "idx_trades_token_block", "idx_wallet_flags_active"}
    assert "sent_at DESC" in sql["idx_signals_wallet_time"]


def test_conflict_handling_statements_compile_for_postgres():
    db = Database(PG)
    trade = pg(db._insert(Trade).values(chain="c", tx_hash="t", wallet_addr="w")
               .on_conflict_do_nothing(index_elements=["chain", "tx_hash", "wallet_addr"]).returning(Trade.id))
    assert "ON CONFLICT (chain, tx_hash, wallet_addr) DO NOTHING RETURNING trades.id" in trade
    label = pg(db._insert(dbmod.AddressLabel).values(address="a", label_type="x", label="y", chain="c")
               .on_conflict_do_update(index_elements=["address"], set_={"label": "y"}))
    assert "ON CONFLICT (address) DO UPDATE" in label
    order = pg(select(Wallet).order_by(Wallet.score.desc().nulls_last()))
    assert "score DESC NULLS LAST" in order


# ---------- timezone-aware time ----------

def test_utcnow_is_aware_and_as_utc_normalizes():
    assert utcnow().tzinfo is not None and utcnow().utcoffset() == timedelta(0)
    assert as_utc(datetime(2026, 1, 1, 12)) == datetime(2026, 1, 1, 12, tzinfo=timezone.utc)
    plus7 = timezone(timedelta(hours=7))
    assert as_utc(datetime(2026, 1, 1, 19, tzinfo=plus7)) == datetime(2026, 1, 1, 12, tzinfo=timezone.utc)
    assert as_utc(None) is None


def test_deprecated_naive_utcnow_is_gone_from_the_code():
    offenders = [str(p.relative_to(ROOT)) for p in project_py(ROOT)
                 if "venv" not in p.parts and "datetime.utcnow" in p.read_text()
                 and p.name != "test_database_async.py"]
    assert offenders == []


def test_timestamp_columns_are_timezone_aware_with_python_and_db_defaults():
    for table in Base.metadata.sorted_tables:
        for col in table.columns:
            # signals.received_at is the webhook's own timestamp, set by the app, so it has no automatic default
            if col.name in {"added_at", "updated_at", "received_at", "sent_at", "created_at"} \
                    and (table.name, col.name) != ("signals", "received_at"):
                assert col.type.timezone is True, f"{table.name}.{col.name}"
                assert col.default is not None and col.server_default is not None, f"{table.name}.{col.name}"


def test_rows_inserted_without_timestamps_still_get_one(tmp_path):
    db = make_db(tmp_path / "t.db")
    x(db, "INSERT INTO raw_events (event_hash, chain, payload) VALUES ('h', 'ethereum', '{}')")
    assert q1(db, "SELECT received_at FROM raw_events")[0] is not None


def test_naive_and_aware_timestamps_are_stored_as_the_same_utc_instant(tmp_path):
    db = make_db(tmp_path / "t.db")
    run(db.save_trade("ethereum", "0x1", "0xA", "swap", "a", "b", "1", "1", 1.0, 1.0,
                      timestamp=datetime(2026, 1, 1, 12)))
    run(db.save_trade("ethereum", "0x2", "0xA", "swap", "a", "b", "1", "1", 1.0, 1.0,
                      timestamp=datetime(2026, 1, 1, 19, tzinfo=timezone(timedelta(hours=7)))))
    stamps = {r[0][:19] for r in q(db, "SELECT timestamp FROM trades")}
    assert stamps == {"2026-01-01 12:00:00"}


# ---------- behaviour of the async CRUD layer ----------

def test_watchlist_orders_by_score_with_unscored_wallets_last(tmp_path):
    db = make_db(tmp_path / "t.db")
    for addr, score in (("0xa", None), ("0xb", 5.0), ("0xc", 9.0)):
        wid = run(db.add_wallet(addr, "ethereum"))
        if score is not None:
            run(db.update_wallet_score(wid, score))
    assert [w["address"] for w in run(db.get_watchlist())] == ["0xc", "0xb", "0xa"]


def test_signal_outcome_upsert_keeps_one_row_and_fills_prices(tmp_path):
    db = make_db(tmp_path / "t.db")
    wid = run(db.add_wallet("0xa", "ethereum"))
    sid = run(db.save_signal(wid, "ethereum", "0xT", "buy", "whale_buy", 5.0, "low", "m", 1.0, 2.0))
    run(db.upsert_signal_outcome(sid))
    run(db.upsert_signal_outcome(sid, price_1h=3.0))
    run(db.upsert_signal_outcome(sid, price_24h=4.0))
    assert q(db, "SELECT signal_id, price_1h, price_24h, price_7d FROM signal_outcomes") == [(sid, 3.0, 4.0, None)]


def test_upsert_label_replaces_and_tokens_dedupe(tmp_path):
    db = make_db(tmp_path / "t.db")
    run(db.upsert_label("0xA", "router", "first"))
    run(db.upsert_label("0xa", "bridge", "second", "arbitrum"))
    assert q(db, "SELECT label_type, label, chain FROM address_labels") == [("bridge", "second", "arbitrum")]
    run(db.save_token("0xT", "ethereum", "TKN", 6))
    run(db.save_token("0xt", "ethereum", "OTHER", 18))
    assert run(db.get_token("0xT", "ethereum"))["symbol"] == "TKN"


def test_concurrent_writes_on_one_event_loop_do_not_block_or_lose_rows(tmp_path):
    db = make_db(tmp_path / "t.db")

    async def burst():
        payloads = [{"event": {"activity": [{"hash": f"0x{i:064x}"}]}} for i in range(40)]
        return await asyncio.gather(*(db.save_raw_event("ethereum", p) for p in payloads))

    ids = run(burst())
    assert len(set(ids)) == 40 and q1(db, "SELECT COUNT(*) FROM raw_events")[0] == 40


def test_large_synthetic_log_index_round_trips(tmp_path):
    db = make_db(tmp_path / "t.db")
    big = -(2**56) + 1
    run(db.save_transfers([("ethereum", "0x1", big, "0xa", "0xb", "NATIVE", "1", 18, datetime(2026, 1, 1))]))
    assert q1(db, "SELECT log_index FROM transfers")[0] == big


# ---------- AsyncMock: the layer awaits execute() and commit() on the session ----------

def _db_with_fake_session():
    db = Database("whale_tracker.db")
    session = AsyncMock()
    session.execute.return_value = SimpleNamespace(rowcount=1)
    ctx = MagicMock()
    ctx.__aenter__.return_value = session
    ctx.__aexit__.return_value = False
    db._sessions = MagicMock(return_value=ctx)
    return db, session


def test_mark_raw_event_awaits_execute_and_commit():
    db, session = _db_with_fake_session()
    run(db.mark_raw_event(7, "processing"))
    session.execute.assert_awaited_once()
    session.commit.assert_awaited_once()
    assert "attempts + " in str(session.execute.await_args.args[0])

    db, session = _db_with_fake_session()
    run(db.mark_raw_event(7, "error", "boom"))
    sql = str(session.execute.await_args.args[0])
    assert "processed_at" in sql and "attempts" not in sql


def test_set_wallet_status_reports_whether_a_row_matched():
    db, session = _db_with_fake_session()
    assert run(db.set_wallet_status("0xA", "ethereum", "muted")) is True
    session.commit.assert_awaited_once()
    session.execute.return_value = SimpleNamespace(rowcount=0)
    assert run(db.set_wallet_status("0xA", "ethereum", "muted")) is False


def test_no_thread_offloading_remains():
    assert "to_thread" not in (ROOT / "db" / "connection.py").read_text()
    assert "to_thread" not in (ROOT / "db" / "repositories.py").read_text()
    offenders = [p.name for p in project_py(ROOT)
                 if "venv" not in p.parts and "tests" not in p.parts and "to_thread" in p.read_text()]
    assert offenders == []


# ---------- DATABASE_URL validation ----------

GOOD = dict(TELEGRAM_TOKEN="123:abc", ALLOWED_CHAT_IDS=[1], ALCHEMY_API_KEY="k", ALCHEMY_AUTH_TOKEN="t",
            WEBHOOKS={"arbitrum": {"id": "wh_1", "signing_key": "whsk_1"}}, RPC_URL="", _WEBHOOKS_ERROR=None)


@pytest.mark.parametrize("url,fragment", [
    ("postgresql://postgres:[YOUR-PASSWORD]@db.x.supabase.co:5432/postgres", "placeholder"),
    ("mysql://u:p@h/db", "must start with postgresql://"),
])
def test_bad_database_url_is_rejected_at_startup(monkeypatch, url, fragment):
    for k, v in {**GOOD, "DATABASE_URL": url}.items():
        monkeypatch.setattr(config, k, v)
    assert any(fragment in e for e in config.collect_config_errors())


@pytest.mark.parametrize("url", ["", PG, POOLER, "sqlite:///x.db"])
def test_valid_or_empty_database_url_is_accepted(monkeypatch, url):
    for k, v in {**GOOD, "DATABASE_URL": url}.items():
        monkeypatch.setattr(config, k, v)
    assert config.collect_config_errors() == []

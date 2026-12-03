import asyncio
import hashlib
import hmac
import json
import sqlite3
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from prometheus_client import REGISTRY
from sqlalchemy import update
from sqlalchemy.dialects import postgresql
from sqlalchemy.schema import CreateTable

from whale_tracker.core import config
from whale_tracker.bot import telegram_bot
from whale_tracker.core.chains import CHAINS, explorer_link, validate_registry
from whale_tracker.db import Base, Database, Signal
from whale_tracker.ingest import webhook
from whale_tracker.ingest.webhook import chain_for_signature
from whale_tracker.models import PricedTrade
from whale_tracker.notify.notifier import Notifier
from whale_tracker.signals.aggregation_engine import AggregationEngine, ConsensusAlert, Stake
from whale_tracker.signals.engine import evaluate_trade
from whale_tracker.tests.botutil import call
from whale_tracker.tests.dbutil import make_db, q, q1
from whale_tracker.tests.test_aggregation import Sink, add, minutes

ETH_KEY, ARB_KEY, AUTH_TOKEN = "whsk_eth_secret", "whsk_arb_secret", "alchemy-auth-token-not-a-signing-key"
ADDR = "0x" + "a" * 40
TX = "0x" + "d" * 64
TOKEN = "0x" + "e" * 40
YOU = 7_237_618_619                  # a real-sized Telegram id: larger than 2**31


def run(coro):
    return asyncio.run(coro)


def val(name, **labels):
    return REGISTRY.get_sample_value(name, labels) or 0.0


def sign(body: bytes, key: str) -> str:
    return hmac.new(key.encode(), body, hashlib.sha256).hexdigest()


# ============================ POST /webhook/alchemy ============================

@pytest.fixture
def hooks(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "WEBHOOKS", {"ethereum": {"id": "wh_e", "signing_key": ETH_KEY},
                                             "arbitrum": {"id": "wh_a", "signing_key": ARB_KEY}})
    monkeypatch.setattr(config, "ALCHEMY_AUTH_TOKEN", AUTH_TOKEN)
    app = FastAPI()
    app.include_router(webhook.router)
    app.state.db = make_db(tmp_path / "t.db")
    return SimpleNamespace(client=TestClient(app), db=app.state.db)


BODY = json.dumps({"event": {"activity": [{"hash": TX}]}}).encode()


def post(h, body=BODY, signature=None, path="/webhook/alchemy"):
    return h.client.post(path, content=body, headers={"X-Alchemy-Signature": signature} if signature else {})


def test_one_endpoint_serves_every_chain_the_signing_key_identifies_which(hooks):
    assert post(hooks, signature=sign(BODY, ETH_KEY)).status_code == 200
    other = json.dumps({"event": {"activity": [{"hash": "0x" + "9" * 64}]}}).encode()
    assert post(hooks, other, sign(other, ARB_KEY)).status_code == 200
    assert q(hooks.db, "SELECT chain, tx_hash FROM raw_events ORDER BY id") == [("ethereum", TX), ("arbitrum", "0x" + "9" * 64)]


def test_a_delivery_signed_with_the_auth_token_is_rejected(hooks):
    """The Auth Token authorises the Notify API; deliveries are signed with each webhook's own signing key."""
    before = val("whale_webhooks_received_total", chain="unknown", result="bad_signature")
    assert post(hooks, signature=sign(BODY, AUTH_TOKEN)).status_code == 401
    assert q1(hooks.db, "SELECT COUNT(*) FROM raw_events")[0] == 0
    assert val("whale_webhooks_received_total", chain="unknown", result="bad_signature") - before == 1


@pytest.mark.parametrize("signature", [None, "", "deadbeef", "0x" + "00" * 32])
def test_missing_or_forged_signatures_store_nothing(hooks, signature):
    assert post(hooks, signature=signature).status_code == 401
    assert q1(hooks.db, "SELECT COUNT(*) FROM raw_events")[0] == 0


def test_a_tampered_body_fails_even_with_a_genuine_signature(hooks):
    signature = sign(BODY, ETH_KEY)
    assert post(hooks, BODY + b" ", signature).status_code == 401


def test_the_per_chain_url_still_works_and_rejects_the_other_chains_key(hooks):
    assert post(hooks, signature=sign(BODY, ETH_KEY), path="/webhook/ethereum").status_code == 200
    assert post(hooks, signature=sign(BODY, ARB_KEY), path="/webhook/ethereum").status_code == 401   # arbitrum's key is not ethereum's


def test_valid_signature_but_invalid_json_is_a_400_not_a_crash(hooks):
    garbage = b"{not json"
    assert post(hooks, garbage, sign(garbage, ETH_KEY)).status_code == 400


def test_the_same_payload_from_two_chains_is_two_events(hooks):
    post(hooks, signature=sign(BODY, ETH_KEY))
    post(hooks, signature=sign(BODY, ARB_KEY))
    assert q1(hooks.db, "SELECT COUNT(*) FROM raw_events")[0] == 2


def test_chain_for_signature_with_nothing_configured(monkeypatch):
    monkeypatch.setattr(config, "WEBHOOKS", {})
    assert chain_for_signature(BODY, sign(BODY, ETH_KEY)) is None


# ============================ /track /untrack /list ============================

EVAL = {"score": 60.0, "excluded": None, "metrics": {"num_trades": 12, "win_rate": 0.5, "profit_factor": 2.0, "drawdown": 0.1}}


def upd():
    return SimpleNamespace(effective_user=SimpleNamespace(id=YOU), message=SimpleNamespace(reply_text=AsyncMock()))


def say(update):
    return [c.args[0] for c in update.message.reply_text.await_args_list]


@pytest.fixture
def bot(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "ALLOWED_CHAT_IDS", [YOU])
    monkeypatch.setattr(config, "WEBHOOKS", {c: {"id": "w", "signing_key": "k"} for c in ("ethereum", "arbitrum")})
    monkeypatch.setattr(telegram_bot, "db", make_db(tmp_path / "t.db"))
    with patch.object(telegram_bot, "sync_webhook_addresses", AsyncMock(return_value=True)), \
            patch.object(telegram_bot, "score_wallet_address", AsyncMock(return_value=EVAL)):
        yield telegram_bot.db


def cmd(handler, *args):
    u = upd()
    run(call(handler, u, SimpleNamespace(args=list(args))))
    return u


def test_track_stores_the_label_the_chain_and_who_added_it(bot):
    cmd(telegram_bot.track_handle, ADDR, "arbitrum", "whale", "number", "one")
    wallet = run(bot.get_wallet(ADDR, "arbitrum"))
    assert (wallet["label"], wallet["added_by"], wallet["status"]) == ("whale number one", YOU, "active")


def test_a_telegram_id_above_32_bits_round_trips(bot):
    run(bot.add_wallet(ADDR, "ethereum", added_by=YOU))
    assert q1(bot, "SELECT added_by FROM wallets")[0] == YOU > 2**31


def test_track_with_a_label_only_uses_the_single_configured_chain(bot, monkeypatch):
    monkeypatch.setattr(config, "WEBHOOKS", {"arbitrum": {"id": "w", "signing_key": "k"}})
    cmd(telegram_bot.track_handle, ADDR, "smart", "money")
    assert q(bot, "SELECT chain, label FROM wallets") == [("arbitrum", "smart money")]


def test_track_does_not_guess_the_chain_when_several_are_enabled(bot):
    u = cmd(telegram_bot.track_handle, ADDR, "whale")                 # "whale" is a label, so no chain was given
    assert "Which chain" in say(u)[0] and q1(bot, "SELECT COUNT(*) FROM wallets")[0] == 0


def test_a_known_chain_name_is_a_chain_not_a_label_even_if_it_is_not_enabled(bot):
    u = cmd(telegram_bot.track_handle, ADDR, "bsc", "my", "label")
    assert "Unsupported chain" in say(u)[0] and q1(bot, "SELECT COUNT(*) FROM wallets")[0] == 0


def test_track_on_a_known_wallet_renames_it_without_starting_a_job(bot):
    cmd(telegram_bot.track_handle, ADDR, "ethereum", "old")
    u = cmd(telegram_bot.track_handle, ADDR, "ethereum", "new", "name")
    assert q1(bot, "SELECT label FROM wallets")[0] == "new name" and "already being watched" in say(u)[0]
    assert len(say(u)) == 1


def test_untrack_and_list_are_registered_as_commands(monkeypatch):
    monkeypatch.setattr(config, "TELEGRAM_TOKEN", "123456:ABCdefGHIjklMNOpqrSTUvwxYZ0123456789")
    app = run(telegram_bot.setup_bot())
    commands = {c for group in app.handlers.values() for h in group for c in getattr(h, "commands", ())}
    assert {"track", "untrack", "list", "add", "remove", "watchlist", "start"} <= commands


def test_untrack_removes_the_wallet_and_list_shows_labels_safely(bot):
    cmd(telegram_bot.track_handle, ADDR, "ethereum", "<b>evil</b> & co")
    shown = say(cmd(telegram_bot.watchlist_handle))[0]
    assert "&lt;b&gt;evil&lt;/b&gt; &amp; co" in shown and "<b>evil</b>" not in shown
    cmd(telegram_bot.remove_handle, ADDR)
    assert run(bot.get_wallet(ADDR, "ethereum"))["status"] == "inactive"


@pytest.mark.parametrize("raw,expected", [
    ("  spaced   out  ", "spaced out"), ("tab\tand\nnewline\x00nul", "tab and newline nul"), ("", None), ("   ", None),
    ("x" * 100, "x" * 40), (None, None),
])
def test_label_cleaning(raw, expected):
    assert telegram_bot.clean_label(raw) == expected


# ============================ explorer links ============================

def sig(chain="ethereum", **kw):
    return {"signal_id": 1, "wallet_addr": ADDR, "chain": chain, "token_addr": TOKEN, "side": "buy", "level": "medium",
            "value_usd_total": 5000.0, "price_at_signal": 2.0, "signal_type": "whale_buy", "tags": [], "tx_hash": TX, **kw}


@pytest.mark.parametrize("chain,host", [("ethereum", "etherscan.io"), ("arbitrum", "arbiscan.io"), ("bsc", "bscscan.com")])
def test_alerts_link_to_the_right_explorer_for_the_chain(chain, host):
    msg = Notifier(None, [1])._format_message(sig(chain))
    assert f'<a href="https://{host}/tx/{TX}">Tx</a>' in msg
    assert f'<a href="https://{host}/address/{ADDR}">Wallet</a>' in msg and f'<a href="https://{host}/token/{TOKEN}">Token</a>' in msg


def test_native_coin_has_no_token_link_and_missing_tx_has_no_tx_link():
    msg = Notifier(None, [1])._format_message(sig(token_addr="NATIVE", tx_hash=None))
    assert "Token</a>" not in msg and "Tx</a>" not in msg and "Wallet</a>" in msg


def test_only_plain_hex_is_ever_linked():
    assert explorer_link("ethereum", "tx", 'abc"><script>') is None and explorer_link("ethereum", "tx", "NATIVE") is None
    assert explorer_link("nowhere", "tx", TX) is None and explorer_link("ethereum", "page", TX) is None
    assert explorer_link("ethereum", "tx", TX) == f"https://etherscan.io/tx/{TX}"
    assert "href" not in Notifier(None, [1])._format_message(sig(wallet_addr='"><b>', tx_hash="x", token_addr="NATIVE"))


def test_consensus_alerts_link_the_token_and_the_biggest_wallets():
    stakes = [Stake(i, "0x" + str(i) * 40, 70, 1000.0 * i) for i in range(1, 5)]
    alert = ConsensusAlert(chain="arbitrum", token_addr=TOKEN, side="buy", strength="HIGH", strength_score=8.0, wallet_count=4,
                           total_usd=10_000.0, stakes=stakes, window_minutes=15, group_key="g",
                           first_seen=datetime(2026, 1, 1), last_seen=datetime(2026, 1, 1))
    msg = Notifier(None, [1])._format_consensus(alert)
    assert f"https://arbiscan.io/token/{TOKEN}" in msg and "Wallet 1</a>" in msg and "Wallet 3</a>" in msg and "Wallet 4</a>" not in msg
    assert f"https://arbiscan.io/address/{'0x' + '4' * 40}" in msg                   # the largest stake is Wallet 1


def test_every_registered_chain_has_an_https_explorer():
    assert validate_registry() == {} and all(c.explorer.startswith("https://") for c in CHAINS.values())


def trade():
    return PricedTrade(chain="arbitrum", tx_hash=TX, wallet_addr=ADDR, trade_type="swap", side="buy", token_in_addr="0xusdc",
                       token_out_addr=TOKEN, amount_in="1", amount_out="1", price_usd=1.0, value_usd=100_000.0,
                       price_source="stablecoin", confidence="high", timestamp=datetime(2026, 1, 1, tzinfo=timezone.utc))


def test_the_transaction_survives_storage_and_the_aggregation_hold(tmp_path):
    db = make_db(tmp_path / "t.db")
    run(db.add_wallet(ADDR, "arbitrum"))
    signal = run(evaluate_trade(trade(), db, {"usd_threshold": 50_000}))
    assert signal["tx_hash"] == TX and q1(db, "SELECT tx_hash FROM signals")[0] == TX
    assert f"/tx/{TX}" in Notifier(None, [1])._format_message(signal)

    async def hold_then_release():                    # a held signal is rebuilt from the database: the link must still be there
        sink = Sink()
        engine = AggregationEngine(db, sink.signal, sink.alert, window_minutes=15, min_wallets=3, hold_singles=True, enabled=True)
        async with db._sessions() as s:               # the engine's clock is simulated, so date the signal on it
            await s.execute(update(Signal).where(Signal.id == signal["signal_id"]).values(sent_at=minutes(0)))
            await s.commit()
        await engine.submit(signal, now=minutes(0))
        await engine.flush_expired(minutes(40))
        return sink.signals[0]

    released = run(hold_then_release())
    assert released["tx_hash"] == TX and f"https://arbiscan.io/tx/{TX}" in Notifier(None, [1])._format_message(released)


# ============================ schema v10 ============================

def test_databases_from_before_v10_gain_both_columns(tmp_path):
    path = tmp_path / "old.db"
    make_db(path)
    sqlite3.connect(path).executescript("DROP INDEX idx_signals_token_window; ALTER TABLE signals DROP COLUMN tx_hash; ALTER TABLE wallets DROP COLUMN added_by;")
    make_db(path)
    cols = lambda t: {r[1] for r in sqlite3.connect(path).execute(f"PRAGMA table_info({t})")}
    assert "tx_hash" in cols("signals") and "added_by" in cols("wallets")


def test_added_by_is_a_bigint_on_postgres():
    ddl = str(CreateTable(Base.metadata.tables["wallets"]).compile(dialect=postgresql.dialect()))
    assert "added_by BIGINT" in ddl


def test_pg_round_trip_of_the_new_columns(pg_url):
    async def go():
        db = Database(pg_url)
        await db.init()
        for table in ("wallet_metrics", "signal_outcomes", "signals", "wallets"):
            await db.execute(f"DELETE FROM {table}")
        wid = await db.add_wallet(ADDR, "arbitrum", label="whale", added_by=YOU)
        await db.save_signal(wid, "arbitrum", TOKEN, "buy", "whale_buy", 5.0, "low", "m", 1.0, 2.0, tx_hash=TX)
        rows = (await db.fetch_all("SELECT w.added_by, w.label, s.tx_hash FROM wallets w JOIN signals s ON s.wallet_id = w.id"))
        await db.dispose()
        return rows

    assert run(go()) == [{"added_by": YOU, "label": "whale", "tx_hash": TX}]


# ============================ wrong webhook type ============================

def test_a_non_address_activity_payload_is_stored_but_flagged(hooks):
    """A GraphQL/custom webhook verifies fine but the pipeline cannot read it: say so instead of failing silently."""
    graphql = json.dumps({"event": {"data": {"block": {"number": 1}}}}).encode()
    flagged = lambda: val("whale_webhooks_received_total", chain="ethereum", result="unexpected_shape")
    before = flagged()
    assert post(hooks, graphql, sign(graphql, ETH_KEY)).status_code == 200
    assert flagged() - before == 1 and q1(hooks.db, "SELECT COUNT(*) FROM raw_events")[0] == 1
    assert post(hooks, signature=sign(BODY, ETH_KEY)).status_code == 200              # a real ADDRESS_ACTIVITY body is not flagged
    assert flagged() - before == 1


# ============================ config / alchemy sync / telegram errors ============================

@pytest.mark.parametrize("raw,expect", [('[{"name": "x", "url": "https://example.com"}]', "wrong shape"), ("{not json", "not valid JSON"), ('"text"', "wrong shape")])
def test_webhooks_json_of_the_wrong_shape_is_a_config_error_not_a_crash(raw, expect):
    import os
    import subprocess
    import sys
    from pathlib import Path
    code = "from whale_tracker.core import config; print('\\n'.join(config.collect_config_errors()))"
    env = {**os.environ, "WEBHOOKS_JSON": raw, "PYTHONPATH": ""}
    out = subprocess.run([sys.executable, "-c", code], cwd=Path(__file__).resolve().parent.parent.parent, env=env, capture_output=True, text=True)
    assert out.returncode == 0, out.stderr[-300:]
    assert any("WEBHOOKS_JSON" in line and expect in line for line in out.stdout.splitlines()), out.stdout


def test_alchemy_sync_reports_a_network_failure_instead_of_raising(monkeypatch):
    import httpx
    from whale_tracker.wallets import watchlist_sync

    class Broken:
        def __init__(self, *a, **k): ...
        async def __aenter__(self): return self
        async def __aexit__(self, *a): return False
        async def patch(self, *a, **k): raise httpx.ConnectTimeout("slow")

    monkeypatch.setattr(config, "WEBHOOKS", {"ethereum": {"id": "wh_1", "signing_key": "k"}})
    monkeypatch.setattr(watchlist_sync.httpx, "AsyncClient", Broken)
    assert run(watchlist_sync.sync_webhook_addresses("ethereum", add=[ADDR], remove=[])) is False


def test_a_second_polling_instance_is_called_out_in_the_log(caplog):
    from telegram.error import Conflict
    caplog.set_level("CRITICAL")
    run(telegram_bot.on_error(None, SimpleNamespace(error=Conflict("terminated by other getUpdates request"))))
    assert "ONE instance" in caplog.text


def test_the_error_handler_is_registered(monkeypatch):
    monkeypatch.setattr(config, "TELEGRAM_TOKEN", "123456:ABCdefGHIjklMNOpqrSTUvwxYZ0123456789")
    app = run(telegram_bot.setup_bot())
    assert telegram_bot.on_error in app.error_handlers

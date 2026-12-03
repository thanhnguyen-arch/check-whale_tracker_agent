import asyncio
import hashlib
import hmac
import json
import logging
import os
import sqlite3
import subprocess
import sys
from pathlib import Path
from unittest.mock import AsyncMock, patch

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from whale_tracker.core import config
import whale_tracker.pricing.dexscreener as dex
from whale_tracker.db import Database, extract_tx_hash
from whale_tracker.tests.dbutil import make_db, q, q1, x
from whale_tracker.ingest import webhook
from whale_tracker.ingest.worker import WebhookWorker
from whale_tracker.core.log_utils import install_context_prefix, log_context

install_context_prefix()

ROOT = Path(__file__).resolve().parent.parent
TX = "0x" + "c" * 64
WALLET = "0x" + "a" * 40
POOL = "0x" + "b" * 40
UNKNOWN = "0x" + "e" * 40
OTHER = "0x" + "5" * 40


def run(coro):
    return asyncio.run(coro)


def activity(frm, to, token, decimals, raw, idx, tx=TX):
    return {"fromAddress": frm, "toAddress": to, "hash": tx, "blockNum": "0x10", "category": "token",
            "blockTimestamp": "2026-10-04T12:00:00",
            "rawContract": {"address": token, "decimals": decimals, "rawValue": hex(raw)},
            "log": {"logIndex": hex(idx)}}


def swap_payload(tx=TX):
    return {"event": {"activity": [activity(WALLET, POOL, OTHER, 18, 10**18, 1, tx),
                                   activity(POOL, WALLET, UNKNOWN, 6, 4_000_000 * 10**6, 2, tx)]}}


# ---------- 1. tx_hash column ----------

def test_extract_tx_hash():
    assert extract_tx_hash({"event": {"activity": [{"hash": "0xABC"}]}}) == "0xabc"
    assert extract_tx_hash({"event": {"activity": [{}, {"hash": "0xdef"}]}}) == "0xdef"
    assert extract_tx_hash({}) is None and extract_tx_hash({"event": {"activity": []}}) is None


def test_save_raw_event_stores_tx_hash_and_index_is_used(tmp_path):
    db = make_db(tmp_path / "t.db")
    run(db.save_raw_event("ethereum", swap_payload()))
    assert q1(db, "SELECT tx_hash FROM raw_events")[0] == TX
    plan = q(db, "EXPLAIN QUERY PLAN SELECT * FROM raw_events WHERE tx_hash = :tx", tx=TX)
    assert any("idx_raw_events_tx" in str(r) for r in plan)


def test_migration_adds_column_backfills_and_is_idempotent(tmp_path):
    path = str(tmp_path / "old.db")
    make_db(path)
    c = sqlite3.connect(path)
    c.executescript("""DROP INDEX idx_raw_events_tx; DROP INDEX idx_raw_events_status_received;
                       ALTER TABLE raw_events DROP COLUMN tx_hash; UPDATE _schema SET version = 1;""")
    c.execute("INSERT INTO raw_events (event_hash, chain, payload) VALUES ('h1','ethereum',?)",
              (json.dumps(swap_payload()),))
    c.execute("INSERT INTO raw_events (event_hash, chain, payload) VALUES ('h2','ethereum','not json')")
    c.commit()
    c.close()

    make_db(path)
    make_db(path)  # second run changes nothing
    c = sqlite3.connect(path)
    assert [r[0] for r in c.execute("SELECT tx_hash FROM raw_events ORDER BY id")] == [TX, None]
    assert c.execute("SELECT MAX(version) FROM _schema").fetchone()[0] == Database.SCHEMA_VERSION
    names = {r[0] for r in c.execute("SELECT name FROM sqlite_master WHERE type='index'")}
    assert "idx_raw_events_tx" in names


def test_worker_backfills_missing_tx_hash(tmp_path):
    db = make_db(tmp_path / "t.db")
    run(db.save_raw_event("ethereum", swap_payload()))
    x(db, "UPDATE raw_events SET tx_hash = NULL")

    async def go():
        worker = WebhookWorker(db, {}, None)
        await worker.start()
        for _ in range(50):
            if not await db.count_unfinished_raw_events():
                break
            await asyncio.sleep(0.1)
        await worker.stop()
    run(go())
    assert q1(db, "SELECT tx_hash, status FROM raw_events") == (TX, "done")


# ---------- 2. fail-fast config ----------

GOOD = dict(TELEGRAM_TOKEN="123:abc", ALLOWED_CHAT_IDS=[1], ALCHEMY_API_KEY="k", ALCHEMY_AUTH_TOKEN="t",
            WEBHOOKS={"arbitrum": {"id": "wh_1", "signing_key": "whsk_1"}}, RPC_URL="", _WEBHOOKS_ERROR=None)


def _config(monkeypatch, **over):
    for k, v in {**GOOD, **over}.items():
        monkeypatch.setattr(config, k, v)


def test_valid_config_passes(monkeypatch):
    _config(monkeypatch)
    assert config.collect_config_errors() == []
    config.validate_config()


@pytest.mark.parametrize("over,fragment", [
    ({"TELEGRAM_TOKEN": ""}, "TELEGRAM_TOKEN"),
    ({"TELEGRAM_TOKEN": "your_bot_token_here"}, "TELEGRAM_TOKEN"),
    ({"ALLOWED_CHAT_IDS": []}, "ALLOWED_CHAT_IDS"),
    ({"WEBHOOKS": {}}, "WEBHOOKS_JSON is not set"),
    ({"WEBHOOKS": {"arbitrum": {"id": "wh_1", "signing_key": ""}}}, "signing_key"),
    ({"WEBHOOKS": {"arbitrum": {"id": "", "signing_key": "k"}}}, ".id"),
    ({"WEBHOOKS": {"solana": {"id": "w", "signing_key": "k"}}}, "not in the chain registry"),
    ({"_WEBHOOKS_ERROR": "Expecting value"}, "not valid JSON"),
    ({"ALCHEMY_API_KEY": "", "RPC_URL": ""}, "No RPC access"),
    ({"ALCHEMY_API_KEY": "your_alchemy_api_key"}, "No RPC access"),
    ({"ALCHEMY_AUTH_TOKEN": ""}, "ALCHEMY_AUTH_TOKEN"),
])
def test_bad_config_exits_with_clear_log(monkeypatch, caplog, over, fragment):
    _config(monkeypatch, **over)
    with caplog.at_level(logging.CRITICAL), pytest.raises(SystemExit) as exc:
        config.validate_config()
    assert exc.value.code == 1
    assert fragment in caplog.text and "Refusing to start" in caplog.text


def test_rpc_url_alone_satisfies_rpc_requirement(monkeypatch):
    _config(monkeypatch, ALCHEMY_API_KEY="", RPC_URL="https://rpc.example")
    assert config.collect_config_errors() == []


def test_importing_main_without_config_crashes_the_process():
    env = {"PATH": os.environ["PATH"], "TELEGRAM_TOKEN": "", "TELEGRAM_BOT_TOKEN": "", "ALLOWED_CHAT_IDS": "",
           "WEBHOOKS_JSON": "{}", "ALCHEMY_API_KEY": "", "ALCHEMY_AUTH_TOKEN": "", "RPC_URL": ""}
    r = subprocess.run(
        [sys.executable, "-c", "import whale_tracker.api.main"],
        cwd=ROOT.parent, env=env, capture_output=True, text=True, timeout=60,
    )
    assert r.returncode == 1
    assert "Refusing to start" in r.stderr and "Traceback" not in r.stderr


# ---------- webhook route (never exercised before; the app could not even be imported) ----------

def _client(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "WEBHOOKS", {"ethereum": {"id": "wh", "signing_key": "secret"}})
    app = FastAPI()
    app.include_router(webhook.router)
    app.state.db = make_db(tmp_path / "t.db")
    return TestClient(app), app.state.db


def test_webhook_accepts_plain_hex_signature_as_alchemy_sends_it(tmp_path, monkeypatch):
    client, db = _client(tmp_path, monkeypatch)
    body = json.dumps(swap_payload()).encode()
    sig = hmac.new(b"secret", body, hashlib.sha256).hexdigest()  # exactly what Alchemy documents: no 0x
    r = client.post("/webhook/ethereum", content=body, headers={"X-Alchemy-Signature": sig})
    assert r.status_code == 200
    assert q1(db, "SELECT tx_hash FROM raw_events")[0] == TX


def test_webhook_rejects_bad_signature(tmp_path, monkeypatch):
    client, db = _client(tmp_path, monkeypatch)
    r = client.post("/webhook/ethereum", content=b"{}", headers={"X-Alchemy-Signature": "deadbeef"})
    assert r.status_code == 401
    assert q1(db, "SELECT COUNT(*) FROM raw_events")[0] == 0


# ---------- 3. logging context ----------

def test_log_context_prefixes_messages_and_nests(caplog):
    log = logging.getLogger("t.ctx")
    caplog.set_level(logging.INFO)
    log.info("outside")
    with log_context(tx_hash="0xabc"):
        with log_context(wallet="0xw"):
            log.info("hello %s 100%%", "x")
        log.info("only tx")
    assert caplog.messages == ["outside", "[tx=0xabc wallet=0xw] hello x 100%", "[tx=0xabc] only tx"]


def test_worker_engine_and_dexscreener_logs_all_start_with_tx_and_wallet(tmp_path, caplog):
    caplog.set_level(logging.INFO)
    db = make_db(tmp_path / "t.db")
    run(db.add_wallet(WALLET, "ethereum"))
    run(db.save_raw_event("ethereum", swap_payload()))
    dex_data = {"pairs": [{"chainId": "ethereum", "pairAddress": "0xp", "baseToken": {"address": UNKNOWN},
                           "priceUsd": "0.05", "volume": {"h24": 10}, "liquidity": {"usd": 400_000}}]}

    async def go():
        worker = WebhookWorker(db, {}, None)
        await worker.start()
        for _ in range(50):
            if not await db.count_unfinished_raw_events():
                break
            await asyncio.sleep(0.1)
        await worker.stop()

    with patch.object(dex, "_http_get_json", AsyncMock(return_value=dex_data)):
        run(go())

    lifecycle = ("Webhook worker started", "Webhook worker stopped", "Worker loop cancelled cleanly")
    by_logger = {}
    for rec in caplog.records:
        if rec.getMessage() not in lifecycle:  # logged outside any event, so no tx/wallet to show
            by_logger.setdefault(rec.name, []).append(rec.getMessage())
    for name in ("whale_tracker.ingest.worker", "whale_tracker.signals.engine", "whale_tracker.pricing.dexscreener"):
        assert by_logger.get(name), f"no log lines from {name}"
        for msg in by_logger[name]:
            assert msg.startswith("[") and f"tx={TX}" in msg.split("]")[0], f"{name}: {msg}"
    for msg in by_logger["whale_tracker.signals.engine"] + by_logger["whale_tracker.pricing.dexscreener"]:
        assert f"wallet={WALLET}" in msg.split("]")[0]

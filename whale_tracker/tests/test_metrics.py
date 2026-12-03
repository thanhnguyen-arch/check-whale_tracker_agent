import asyncio
import logging
import hashlib
import hmac
import json
import sqlite3
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from prometheus_client import REGISTRY
from sqlalchemy import update
from telegram.error import TelegramError

from whale_tracker.core import config
from whale_tracker.db import Database, RawEvent, Signal, as_utc
from whale_tracker.ingest import webhook
from whale_tracker.ingest.worker import WebhookWorker
from whale_tracker.notify.notifier import Notifier
from whale_tracker.observability.metrics import router as metrics_router
from whale_tracker.tests.dbutil import make_db, q1, x
from whale_tracker.tests.test_aggregation import Sink, add, engine, minutes, submit

WALLET = "0x" + "1" * 40
POOL = "0x" + "9" * 40
USDC = "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48"
WETH = "0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2"


def run(coro):
    return asyncio.run(coro)


def val(name, **labels):
    return REGISTRY.get_sample_value(name, labels) or 0.0


def client(db, monkeypatch=None):
    app = FastAPI()
    app.include_router(metrics_router)
    app.include_router(webhook.router)
    app.state.db = db
    return TestClient(app)


async def seed(db, n):
    return [await db.save_raw_event("ethereum", {"event": {"activity": [{"hash": f"0x{i:064x}"}]}}) for i in range(n)]


# ---------- queue gauges (read from the database at scrape time) ----------

def test_metrics_endpoint_reports_queue_depth_by_status(tmp_path):
    db = make_db(tmp_path / "t.db")
    run(seed(db, 5))
    run(db.claim_pending_raw_events(limit=2, worker_id="w"))        # 2 -> processing
    run(db.mark_raw_event(1, "error", "boom"))                       # 1 of them -> error
    r = client(db).get("/metrics")

    assert r.status_code == 200 and r.headers["content-type"].startswith("text/plain")
    assert 'whale_raw_events_status{status="pending"} 3.0' in r.text
    assert 'whale_raw_events_status{status="processing"} 1.0' in r.text
    assert 'whale_raw_events_status{status="error"} 1.0' in r.text
    assert "whale_db_up 1.0" in r.text


def test_empty_queue_still_exports_zeroes_so_alerts_never_see_a_gap(tmp_path):
    db = make_db(tmp_path / "t.db")
    text = client(db).get("/metrics").text
    for status in ("pending", "processing", "error"):
        assert f'whale_raw_events_status{{status="{status}"}} 0.0' in text
    assert "whale_raw_events_oldest_pending_age_seconds 0.0" in text


def test_oldest_pending_age_and_held_signals(tmp_path):
    db = make_db(tmp_path / "t.db")
    ids = run(seed(db, 2))

    async def age():
        async with db._sessions() as s:
            await s.execute(update(RawEvent).where(RawEvent.id == ids[0]).values(
                received_at=datetime.now(timezone.utc) - timedelta(seconds=120)))
            await s.commit()
    run(age())
    w = run(db.add_wallet(WALLET, "ethereum"))
    for _ in range(2):
        sid = run(db.save_signal(w, "ethereum", "0xT", "buy", "whale_buy", 5.0, "low", "m", 1.0, 1.0))
        run(db.set_signal_state([sid], "held"))

    client(db).get("/metrics")
    assert 115 <= val("whale_raw_events_oldest_pending_age_seconds") <= 135
    assert val("whale_signals_held") == 2


def test_a_dead_database_does_not_break_the_endpoint():
    broken = SimpleNamespace(get_queue_stats=AsyncMock(side_effect=RuntimeError("db down")))
    r = client(broken).get("/metrics")
    assert r.status_code == 200 and "whale_db_up 0.0" in r.text


def test_metrics_token_protects_the_endpoint(tmp_path, monkeypatch):
    db = make_db(tmp_path / "t.db")
    monkeypatch.setattr(config, "METRICS_TOKEN", "s3cret")
    c = client(db)
    assert c.get("/metrics").status_code == 401
    assert c.get("/metrics", headers={"Authorization": "Bearer wrong"}).status_code == 401
    assert c.get("/metrics", headers={"Authorization": "Bearer s3cret"}).status_code == 200


# ---------- ingestion ----------

def test_webhook_outcomes_are_counted_and_unknown_chains_never_create_labels(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "WEBHOOKS", {"ethereum": {"id": "wh", "signing_key": "secret"}})
    c = client(make_db(tmp_path / "t.db"))
    body = json.dumps({"event": {"activity": [{"hash": "0xabc"}]}}).encode()
    good = hmac.new(b"secret", body, hashlib.sha256).hexdigest()

    before = (val("whale_webhooks_received_total", chain="ethereum", result="accepted"),
              val("whale_webhooks_received_total", chain="ethereum", result="bad_signature"),
              val("whale_webhooks_received_total", chain="unknown", result="unknown_chain"))
    assert c.post("/webhook/ethereum", content=body, headers={"X-Alchemy-Signature": good}).status_code == 200
    assert c.post("/webhook/ethereum", content=body, headers={"X-Alchemy-Signature": "bad"}).status_code == 401
    assert c.post("/webhook/some-attacker-chain-123", content=body).status_code == 404

    after = (val("whale_webhooks_received_total", chain="ethereum", result="accepted"),
             val("whale_webhooks_received_total", chain="ethereum", result="bad_signature"),
             val("whale_webhooks_received_total", chain="unknown", result="unknown_chain"))
    assert [a - b for a, b in zip(after, before)] == [1, 1, 1]
    assert "some-attacker-chain-123" not in c.get("/metrics").text   # request input never becomes a label


# ---------- worker, engine, aggregation, notifier: the real flow ----------

def _act(frm, to, token, decimals, raw, idx, tx):
    return {"fromAddress": frm, "toAddress": to, "hash": tx, "blockNum": "0x10", "category": "token",
            "blockTimestamp": "2026-10-04T12:00:00",
            "rawContract": {"address": token, "decimals": decimals, "rawValue": hex(raw)}, "log": {"logIndex": hex(idx)}}


class FakeNotifier:
    def __init__(self):
        self.signals = []

    async def send_signal(self, s):
        self.signals.append(s)


def created_total(chain="ethereum", side="buy"):
    return sum(val("whale_signals_created_total", chain=chain, level=lv, side=side) for lv in ("low", "medium", "high"))


async def _drain(db, notifier):
    worker = WebhookWorker(db, {}, notifier)
    await worker.start()
    for _ in range(100):
        if not await db.count_unfinished_raw_events():
            break
        await asyncio.sleep(0.1)
    await worker.stop()


def test_worker_counts_processed_events_signals_and_processing_time(tmp_path):
    db = make_db(tmp_path / "t.db")
    run(db.add_wallet(WALLET, "ethereum"))
    tx = "0x" + "c" * 64
    run(db.save_raw_event("ethereum", {"event": {"activity": [
        _act(WALLET, POOL, USDC, 6, 100_000 * 10**6, 1, tx), _act(POOL, WALLET, WETH, 18, 50 * 10**18, 2, tx)]}}))
    run(db.execute("INSERT INTO raw_events (event_hash, chain, payload, status) VALUES ('bad', 'ethereum', 'not json', 'pending')"))

    done = val("whale_raw_events_processed_total", chain="ethereum", outcome="done")
    err = val("whale_raw_events_processed_total", chain="ethereum", outcome="error")
    hist = val("whale_pipeline_duration_seconds_count", chain="ethereum")
    sigs = created_total()
    notifier = FakeNotifier()

    run(_drain(db, notifier))
    assert val("whale_raw_events_processed_total", chain="ethereum", outcome="done") - done == 1
    assert val("whale_raw_events_processed_total", chain="ethereum", outcome="error") - err == 1
    assert val("whale_pipeline_duration_seconds_count", chain="ethereum") - hist == 1     # only successes are timed
    assert created_total() - sigs == 1 and len(notifier.signals) == 1


def test_the_trades_block_time_is_stored_on_the_signal(tmp_path):
    db = make_db(tmp_path / "t.db")
    run(db.add_wallet(WALLET, "ethereum"))
    tx = "0x" + "c" * 64
    run(db.save_raw_event("ethereum", {"event": {"activity": [
        _act(WALLET, POOL, USDC, 6, 100_000 * 10**6, 1, tx), _act(POOL, WALLET, WETH, 18, 50 * 10**18, 2, tx)]}}))
    run(_drain(db, FakeNotifier()))
    assert str(q1(db, "SELECT event_at FROM signals")[0]).startswith("2026-10-04 12:00:00")


class Bot:
    def __init__(self, fail=False):
        self.send_message = AsyncMock(side_effect=TelegramError("nope") if fail else None)


def signal_dict(event_at, chain="ethereum"):
    return {"signal_id": 1, "wallet_addr": WALLET, "chain": chain, "token_addr": WETH, "side": "buy", "level": "medium",
            "value_usd_total": 100_000.0, "price_at_signal": 2000.0, "signal_type": "whale_buy", "tags": [],
            "event_at": event_at}


def test_event_to_notify_latency_is_observed_once_per_message_not_per_chat():
    notifier = Notifier(Bot(), [1, 2])      # two chats, one message
    before_n = val("whale_notifications_total", kind="signal", outcome="sent")
    before_c = val("whale_event_to_notify_seconds_count", kind="signal", chain="ethereum")
    before_s = val("whale_event_to_notify_seconds_sum", kind="signal", chain="ethereum")

    run(notifier._send_to_telegram(signal_dict(datetime.now(timezone.utc) - timedelta(seconds=30))))

    assert val("whale_notifications_total", kind="signal", outcome="sent") - before_n == 1
    assert val("whale_event_to_notify_seconds_count", kind="signal", chain="ethereum") - before_c == 1
    assert 30 <= val("whale_event_to_notify_seconds_sum", kind="signal", chain="ethereum") - before_s <= 40
    assert notifier.bot.send_message.await_count == 2


def test_failed_delivery_is_counted_and_not_timed():
    notifier = Notifier(Bot(fail=True), [1])
    failed = val("whale_notifications_total", kind="signal", outcome="failed")
    count = val("whale_event_to_notify_seconds_count", kind="signal", chain="ethereum")
    run(notifier._send_to_telegram(signal_dict(datetime.now(timezone.utc))))
    assert val("whale_notifications_total", kind="signal", outcome="failed") - failed == 1
    assert val("whale_event_to_notify_seconds_count", kind="signal", chain="ethereum") == count


def test_unknown_event_time_still_counts_the_notification_without_a_latency_sample():
    notifier = Notifier(Bot(), [1])
    sent = val("whale_notifications_total", kind="signal", outcome="sent")
    count = val("whale_event_to_notify_seconds_count", kind="signal", chain="ethereum")
    run(notifier._send_to_telegram(signal_dict(None)))
    assert val("whale_notifications_total", kind="signal", outcome="sent") - sent == 1
    assert val("whale_event_to_notify_seconds_count", kind="signal", chain="ethereum") == count


def test_consensus_alerts_are_counted_new_and_upgrade_and_their_latency_is_timed(tmp_path):
    db = make_db(tmp_path / "t.db")
    labels = lambda strength, kind: dict(chain="ethereum", side="buy", strength=strength, kind=kind)
    medium = val("whale_consensus_alerts_total", **labels("MEDIUM", "new"))
    high = val("whale_consensus_alerts_total", **labels("HIGH", "upgrade"))

    async def go():
        eng, sink = engine(db)
        for n, m in ((1, 0), (2, 3), (3, 6)):
            await submit(eng, db, n, m, score=80, usd=50_000)
        await submit(eng, db, 4, 10, score=80, usd=100_000)
        return sink

    sink = run(go())
    assert val("whale_consensus_alerts_total", **labels("MEDIUM", "new")) - medium == 1
    assert val("whale_consensus_alerts_total", **labels("HIGH", "upgrade")) - high == 1
    assert len(sink.consensus) == 2

    notifier = Notifier(Bot(), [1])
    alert = sink.consensus[0]
    alert.event_at = datetime.now(timezone.utc) - timedelta(seconds=45)
    before = val("whale_event_to_notify_seconds_count", kind="consensus", chain="ethereum")
    run(notifier._send_to_telegram({"kind": "consensus", "alert": alert}))
    assert val("whale_event_to_notify_seconds_count", kind="consensus", chain="ethereum") - before == 1


def test_a_held_signal_keeps_its_event_time_when_released_so_the_hold_shows_up_in_latency(tmp_path):
    db = make_db(tmp_path / "t.db")
    event_time = minutes(0) - timedelta(seconds=7)

    async def go():
        eng, sink = engine(db)
        wid = await db.add_wallet(WALLET, "ethereum")
        sid = await db.save_signal(wid, "ethereum", WETH, "buy", "whale_buy", 6.0, "medium", "m", 1.0, 5.0, event_at=event_time)
        async with db._sessions() as s:
            await s.execute(update(Signal).where(Signal.id == sid).values(sent_at=minutes(0)))
            await s.commit()
        await eng.submit({"signal_id": sid, "wallet_id": wid, "wallet_addr": WALLET, "chain": "ethereum",
                          "token_addr": WETH, "side": "buy", "event_at": event_time}, now=minutes(0))
        await eng.flush_expired(minutes(16))
        return sink

    released = run(go()).signals[0]
    assert as_utc(released["event_at"]) == event_time


def test_exposition_never_contains_addresses_or_hashes(tmp_path):
    db = make_db(tmp_path / "t.db")
    run(seed(db, 2))
    assert "0x" not in client(db).get("/metrics").text    # labels are chain/status/kind only: bounded cardinality


# ---------- schema ----------

def test_databases_from_before_event_at_gain_the_column(tmp_path):
    path = tmp_path / "old.db"
    make_db(path)
    sqlite3.connect(path).executescript("DROP INDEX idx_signals_token_window; ALTER TABLE signals DROP COLUMN event_at;")
    db = make_db(path)
    cols = {r[1] for r in sqlite3.connect(path).execute("PRAGMA table_info(signals)")}
    assert "event_at" in cols
    assert q1(db, "SELECT MAX(version) FROM _schema")[0] == Database.SCHEMA_VERSION


def test_pg_queue_stats(pg_url):
    async def go():
        db = Database(pg_url)
        await db.init()
        await db.execute("DELETE FROM raw_events")
        await seed(db, 4)
        await db.claim_pending_raw_events(limit=1, worker_id="w")
        stats = await db.get_queue_stats()
        await db.dispose()
        return stats

    stats = run(go())
    assert stats["raw_events"] == {"pending": 3, "processing": 1} and stats["oldest_pending_age"] >= 0


# ---------- the exact metric names and labels requested ----------

def test_requested_metric_names_are_exposed(tmp_path):
    db = make_db(tmp_path / "t.db")
    run(seed(db, 1))
    text = client(db).get("/metrics").text
    assert 'whale_raw_events_status{status="pending"} 1.0' in text
    assert "whale_signals_held 0.0" in text
    assert "# TYPE whale_event_processing_latency_seconds histogram" in text
    assert "# TYPE whale_consensus_alerts_total counter" in text


def test_no_metric_label_can_carry_an_address_or_a_hash():
    """Cardinality guard over EVERY whale_* metric: label names are limited to small, bounded sets."""
    allowed = {"status", "chain", "kind", "side", "strength", "level", "result", "outcome", "le"}
    seen = set()
    for metric in REGISTRY.collect():
        if metric.name.startswith("whale_"):
            for sample in metric.samples:
                seen |= set(sample.labels)
    assert seen <= allowed, f"unexpected labels: {seen - allowed}"
    assert not {"address", "wallet", "tx", "tx_hash", "token"} & seen


def test_webhook_to_telegram_latency_is_timed_per_chain():
    notifier = Notifier(Bot(), [1])
    before_c = val("whale_event_processing_latency_seconds_count", chain="ethereum")
    before_s = val("whale_event_processing_latency_seconds_sum", chain="ethereum")
    s = signal_dict(None)
    s["received_at"] = datetime.now(timezone.utc) - timedelta(seconds=20)
    run(notifier._send_to_telegram(s))
    assert val("whale_event_processing_latency_seconds_count", chain="ethereum") - before_c == 1
    assert 20 <= val("whale_event_processing_latency_seconds_sum", chain="ethereum") - before_s <= 30

    unknown = signal_dict(None)              # no receipt time known: no sample, but still delivered
    run(notifier._send_to_telegram(unknown))
    assert val("whale_event_processing_latency_seconds_count", chain="ethereum") - before_c == 1


def test_receipt_time_is_stored_on_the_signal_and_survives_the_aggregation_hold(tmp_path):
    db = make_db(tmp_path / "t.db")
    run(db.add_wallet(WALLET, "ethereum"))
    tx = "0x" + "c" * 64
    run(db.save_raw_event("ethereum", {"event": {"activity": [
        _act(WALLET, POOL, USDC, 6, 100_000 * 10**6, 1, tx), _act(POOL, WALLET, WETH, 18, 50 * 10**18, 2, tx)]}}))
    run(_drain(db, FakeNotifier()))
    assert q1(db, "SELECT received_at FROM signals")[0] is not None
    assert q1(db, "SELECT s.received_at = r.received_at FROM signals s, raw_events r")[0] == 1


def test_consensus_latency_runs_from_the_triggering_webhook(tmp_path):
    db = make_db(tmp_path / "t.db")
    trigger_receipt = datetime.now(timezone.utc) - timedelta(seconds=12)

    async def go():
        eng, sink = engine(db)
        for n, m in ((1, 0), (2, 3)):
            await submit(eng, db, n, m)
        last = await add(db, 3, minutes(6))
        last["received_at"] = trigger_receipt
        await eng.submit(last, now=minutes(6))
        return sink

    alert = run(go()).consensus[0]
    assert as_utc(alert.received_at) == trigger_receipt
    before = val("whale_event_processing_latency_seconds_count", chain="ethereum")
    run(Notifier(Bot(), [1])._send_to_telegram({"kind": "consensus", "alert": alert}))
    assert val("whale_event_processing_latency_seconds_count", chain="ethereum") - before == 1


def test_databases_from_before_received_at_gain_the_column(tmp_path):
    path = tmp_path / "old.db"
    make_db(path)
    sqlite3.connect(path).executescript("DROP INDEX idx_signals_token_window; ALTER TABLE signals DROP COLUMN received_at;")
    make_db(path)
    assert "received_at" in {r[1] for r in sqlite3.connect(path).execute("PRAGMA table_info(signals)")}


def test_startup_warns_when_metrics_are_enabled_without_a_token(monkeypatch, caplog):
    for k, v in dict(TELEGRAM_TOKEN="1:a", ALLOWED_CHAT_IDS=[1], ALCHEMY_API_KEY="k", ALCHEMY_AUTH_TOKEN="t", RPC_URL="",
                     WEBHOOKS={"ethereum": {"id": "w", "signing_key": "k"}}, _WEBHOOKS_ERROR=None, DATABASE_URL="").items():
        monkeypatch.setattr(config, k, v)
    monkeypatch.setattr(config, "METRICS_ENABLED", True)
    monkeypatch.setattr(config, "METRICS_TOKEN", "")
    with caplog.at_level(logging.WARNING):
        config.validate_config()
    assert "METRICS_TOKEN is empty" in caplog.text

    caplog.clear()
    monkeypatch.setattr(config, "METRICS_TOKEN", "s3cret")
    with caplog.at_level(logging.WARNING):
        config.validate_config()
    assert "METRICS_TOKEN" not in caplog.text

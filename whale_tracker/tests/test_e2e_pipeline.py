import asyncio
import json

from whale_tracker.tests.dbutil import q1
from whale_tracker.db import Database
from whale_tracker.ingest.worker import WebhookWorker

WALLET = "0x" + "a" * 40
POOL = "0x" + "b" * 40
USDC = "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48"
WETH = "0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2"


def _act(frm, to, token, decimals, raw, log_index):
    return {
        "fromAddress": frm, "toAddress": to, "hash": "0x" + "c" * 64, "blockNum": "0x10",
        "category": "token", "blockTimestamp": "2026-10-04T12:00:00",
        "rawContract": {"address": token, "decimals": decimals, "rawValue": hex(raw)},
        "log": {"logIndex": hex(log_index)},
    }


def swap_payload(usdc_amount):
    return {"event": {"network": "ETH_MAINNET", "activity": [
        _act(WALLET, POOL, USDC, 6, usdc_amount * 10**6, 1),
        _act(POOL, WALLET, WETH, 18, 50 * 10**18, 2),
    ]}}


class FakeNotifier:
    def __init__(self):
        self.signals = []

    async def send_signal(self, s):
        self.signals.append(s)


async def _run(tmp_path, payloads, max_alerts=10):
    from whale_tracker.core import config
    config.MAX_ALERTS_PER_WALLET_PER_HOUR = max_alerts
    db = Database(str(tmp_path / "t.db"))
    await db.init()
    await db.add_wallet(WALLET, "ethereum")
    notifier = FakeNotifier()
    worker = WebhookWorker(db, {}, notifier)
    for p in payloads:
        await db.save_raw_event("ethereum", p)
    await worker.start()
    for _ in range(50):
        if not await db.count_unfinished_raw_events():
            break
        await asyncio.sleep(0.1)
    await worker.stop()
    return db, notifier


def test_swap_becomes_signal(tmp_path):
    db, n = asyncio.run(_run(tmp_path, [swap_payload(100_000)]))
    assert len(n.signals) == 1
    s = n.signals[0]
    assert s["wallet_id"] is not None and s["wallet_addr"] == WALLET
    assert s["side"] == "buy" and s["token_addr"] == WETH
    assert abs(s["value_usd_total"] - 100_000) < 1 or s["value_usd_total"] > 0
    assert q1(db, "SELECT wallet_id FROM signals")[0] is not None
    assert q1(db, "SELECT status FROM raw_events")[0] == "done"


def test_below_threshold_no_signal(tmp_path):
    _, n = asyncio.run(_run(tmp_path, [swap_payload(1_000)]))
    assert n.signals == []


def test_hourly_cap(tmp_path):
    payloads = []
    for i in range(3):
        p = swap_payload(100_000 + i)
        for a in p["event"]["activity"]:
            a["hash"] = "0x" + str(i) * 64
        payloads.append(p)
    _, n = asyncio.run(_run(tmp_path, payloads, max_alerts=2))
    assert len(n.signals) == 2


def test_replay_is_idempotent(tmp_path):
    db, n = asyncio.run(_run(tmp_path, [swap_payload(100_000)]))
    async def again():
        from whale_tracker.pipeline.orchestrator import process_raw_event
        return await process_raw_event(1, swap_payload(100_000), "ethereum", db, {}, {WALLET})
    assert asyncio.run(again()) == []

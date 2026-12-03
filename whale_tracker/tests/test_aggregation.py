import asyncio
import os
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
from sqlalchemy import update

from whale_tracker.core import config
from whale_tracker.db import Database, Signal
from whale_tracker.ingest.worker import WebhookWorker
from whale_tracker.notify.notifier import Notifier
from whale_tracker.signals.aggregation_engine import AggregationEngine, Stake, compute_strength
from whale_tracker.tests.dbutil import make_db, q, q1

ROOT = Path(__file__).resolve().parent.parent
T0 = datetime(2026, 10, 20, 12, 0, tzinfo=timezone.utc)
TOKEN = "0x" + "a" * 40
OTHER_TOKEN = "0x" + "b" * 40


def minutes(m):
    return T0 + timedelta(minutes=m)


def run(coro):
    return asyncio.run(coro)


class Sink:
    """Collects what would have gone to Telegram."""
    def __init__(self):
        self.signals, self.consensus = [], []

    async def signal(self, s):
        self.signals.append(s)

    async def alert(self, a):
        self.consensus.append(a)

    @property
    def total(self):
        return len(self.signals) + len(self.consensus)


def engine(db, sink=None, **kw):
    sink = sink or Sink()
    opts = dict(window_minutes=15, min_wallets=3, hold_singles=True, enabled=True)
    opts.update(kw)
    return AggregationEngine(db, sink.signal, sink.alert, **opts), sink


async def add(db, n, at, token=TOKEN, side="buy", usd=50_000.0, score=None, chain="ethereum"):
    """A wallet (named by n) produces a signal at time `at`; returns the dict evaluate_trade would give."""
    addr = "0x" + format(n, "x").rjust(40, "0")
    wid = await db.add_wallet(addr, chain)
    if score is not None:
        await db.update_wallet_score(wid, score)
    sid = await db.save_signal(wid, chain, token, side, f"whale_{side}", 6.0, "medium", f"MEDIUM: swap ${usd:,.0f}", 1.0, usd)
    async with db._sessions() as s:
        await s.execute(update(Signal).where(Signal.id == sid).values(sent_at=at, notify_state="sent"))
        await s.commit()
    return {"signal_id": sid, "wallet_id": wid, "wallet_addr": addr, "chain": chain, "token_addr": token,
            "side": side, "value_usd_total": usd, "level": "medium", "score": 6.0, "message": "m", "tags": []}


async def submit(eng, db, n, minute, **kw):
    sig = await add(db, n, minutes(minute), **kw)
    await eng.submit(sig, now=minutes(minute))
    return sig


def states(db):
    return {r[0]: r[1] for r in q(db, "SELECT id, notify_state FROM signals")}


# ---------- the required scenario ----------

async def three_wallets_in_ten_minutes(db):
    eng, sink = engine(db)
    await submit(eng, db, 1, 0)
    await submit(eng, db, 2, 4)
    assert sink.total == 0, "nothing may be sent while the consensus is still undecided"
    await submit(eng, db, 3, 9)
    await eng.flush_expired(minutes(40))   # long after the window: nothing left to release
    return sink


def test_three_different_wallets_buying_one_token_in_10_minutes_make_exactly_one_notification(tmp_path):
    db = make_db(tmp_path / "t.db")
    sink = run(three_wallets_in_ten_minutes(db))

    assert len(sink.consensus) == 1 and sink.signals == []      # ONE consensus, and no separate alerts
    alert = sink.consensus[0]
    assert (alert.wallet_count, alert.side, alert.token_addr) == (3, "buy", TOKEN)
    assert alert.total_usd == pytest.approx(150_000) and alert.upgraded is False
    assert set(states(db).values()) == {"consensus"}
    assert q1(db, "SELECT COUNT(*) FROM consensus_alerts")[0] == 1


def test_consensus_message_matches_the_requested_wording(tmp_path):
    db = make_db(tmp_path / "t.db")
    alert = run(three_wallets_in_ten_minutes(db)).consensus[0]
    text = Notifier(None, [1])._format_consensus(alert)
    assert "PHÁT HIỆN ĐỒNG THUẬN" in text
    assert "3 cá mập</b> vừa mua gom" in text and "trong 15 phút qua" in text
    assert "tổng volume <b>$150,000</b>" in text
    assert alert.strength in text


# ---------- what must NOT make a consensus ----------

def test_one_wallet_trading_repeatedly_is_not_a_consensus_and_is_flushed_as_one_notice(tmp_path):
    db = make_db(tmp_path / "t.db")

    async def go():
        eng, sink = engine(db)
        for m in (0, 3, 6):
            await submit(eng, db, 1, m)               # same wallet three times
        assert sink.total == 0
        assert await eng.flush_expired(minutes(14)) == 0      # window not over yet
        assert await eng.flush_expired(minutes(22)) == 1      # window over: ONE notice, not three
        return sink

    sink = run(go())
    assert sink.consensus == [] and len(sink.signals) == 1
    assert sink.signals[0]["merged_count"] == 3 and sink.signals[0]["value_usd_total"] == pytest.approx(150_000)


def test_fewer_wallets_than_required_wait_out_the_window_then_are_released(tmp_path):
    db = make_db(tmp_path / "t.db")

    async def go():
        eng, sink = engine(db)
        await submit(eng, db, 1, 0)
        await submit(eng, db, 2, 5)
        assert await eng.flush_expired(minutes(14.9)) == 0
        assert await eng.flush_expired(minutes(16)) == 1       # wallet 1's window closed; wallet 2 still inside
        assert await eng.flush_expired(minutes(21)) == 1
        return sink

    sink = run(go())
    assert sink.consensus == [] and len(sink.signals) == 2
    assert set(states(db).values()) == {"sent"}


def test_wallets_outside_the_sliding_window_do_not_count(tmp_path):
    db = make_db(tmp_path / "t.db")

    async def go():
        eng, sink = engine(db)
        await submit(eng, db, 1, 0)
        await submit(eng, db, 2, 10)
        await submit(eng, db, 3, 20)          # window [5, 20] holds only wallets 2 and 3
        return sink

    assert run(go()).consensus == []


def test_tokens_and_directions_are_never_mixed(tmp_path):
    db = make_db(tmp_path / "t.db")

    async def go():
        eng, sink = engine(db)
        await submit(eng, db, 1, 0)
        await submit(eng, db, 2, 1)
        await submit(eng, db, 3, 2, token=OTHER_TOKEN)      # different token
        await submit(eng, db, 4, 3, side="sell")             # opposite direction
        return sink

    assert run(go()).total == 0


def test_sells_form_their_own_consensus(tmp_path):
    db = make_db(tmp_path / "t.db")

    async def go():
        eng, sink = engine(db)
        for n, m in ((1, 0), (2, 3), (3, 6)):
            await submit(eng, db, n, m, side="sell")
        return sink

    alert = run(go()).consensus[0]
    assert alert.side == "sell" and "bán ra" in Notifier(None, [1])._format_consensus(alert)


# ---------- joining an announced consensus ----------

def test_later_wallets_join_silently_unless_the_strength_rises(tmp_path):
    db = make_db(tmp_path / "t.db")

    async def go():
        eng, sink = engine(db)
        for n, m in ((1, 0), (2, 3), (3, 6)):
            await submit(eng, db, n, m, score=80, usd=50_000)        # 3 strong wallets, $150k -> MEDIUM
        assert [a.strength for a in sink.consensus] == ["MEDIUM"]
        await submit(eng, db, 4, 10, score=80, usd=100_000)           # 4 wallets, $250k -> HIGH: upgrade
        await submit(eng, db, 5, 12, score=80, usd=1_000)             # still HIGH: nothing new
        await submit(eng, db, 6, 13, score=80, usd=1_000)
        return sink

    sink = run(go())
    assert [(a.strength, a.upgraded) for a in sink.consensus] == [("MEDIUM", False), ("HIGH", True)]
    assert sink.signals == []
    assert len({a.group_key for a in sink.consensus}) == 1                # one group, announced twice
    assert [r[0] for r in q(db, "SELECT strength FROM consensus_alerts ORDER BY id")] == ["MEDIUM", "HIGH"]
    assert "cập nhật" in Notifier(None, [1])._format_consensus(sink.consensus[1])


def test_submitting_the_same_signal_again_cannot_duplicate_an_alert(tmp_path):
    db = make_db(tmp_path / "t.db")

    async def go():
        eng, sink = engine(db)
        sigs = [await add(db, n, minutes(m)) for n, m in ((1, 0), (2, 3), (3, 6))]
        for s in sigs:
            await eng.submit(s, now=minutes(6))
        for s in sigs:                                  # a retry/redelivery of all three
            await eng.submit(s, now=minutes(7))
        return sink

    assert len(run(go()).consensus) == 1


def test_three_signals_arriving_at_once_still_make_one_alert(tmp_path):
    db = make_db(tmp_path / "t.db")

    async def go():
        eng, sink = engine(db)
        sigs = [await add(db, n, minutes(n)) for n in (1, 2, 3)]
        await asyncio.gather(*(eng.submit(s, now=minutes(5)) for s in sigs))
        return sink

    assert len(run(go()).consensus) == 1


# ---------- state lives in the database ----------

def test_held_signals_survive_a_restart(tmp_path):
    db_path = tmp_path / "t.db"

    db = make_db(db_path)

    async def phase1():
        eng, sink = engine(db)
        await submit(eng, db, 1, 0)
        await submit(eng, db, 2, 4)
        return sink

    async def phase2():                        # "new process": a fresh engine on a fresh connection
        db2 = Database(str(db_path))
        eng, sink = engine(db2)
        await submit(eng, db2, 3, 8)
        await db2.dispose()
        return sink

    assert run(phase1()).total == 0
    after = run(phase2())
    assert len(after.consensus) == 1 and after.consensus[0].wallet_count == 3


# ---------- configuration switches ----------

def test_hold_singles_off_sends_each_signal_at_once_then_the_consensus(tmp_path):
    db = make_db(tmp_path / "t.db")

    async def go():
        eng, sink = engine(db, hold_singles=False)
        for n, m in ((1, 0), (2, 3), (3, 6)):
            await submit(eng, db, n, m)
        return sink

    sink = run(go())
    assert len(sink.signals) == 2 and len(sink.consensus) == 1


def test_disabled_aggregation_and_directionless_signals_pass_straight_through(tmp_path):
    db = make_db(tmp_path / "t.db")

    async def go():
        off, sink_off = engine(db, enabled=False)
        for n in (1, 2, 3):
            await submit(off, db, n, n)
        on, sink_on = engine(db)
        await submit(on, db, 4, 5, side="none")      # deposit/withdraw: nothing to agree on
        return sink_off, sink_on

    off, on = run(go())
    assert len(off.signals) == 3 and off.consensus == []
    assert len(on.signals) == 1


def test_min_wallets_is_configurable(tmp_path):
    db = make_db(tmp_path / "t.db")

    async def go():
        eng, sink = engine(db, min_wallets=2)
        await submit(eng, db, 1, 0)
        await submit(eng, db, 2, 5)
        return sink

    assert len(run(go()).consensus) == 1


def test_window_is_configurable(tmp_path):
    db = make_db(tmp_path / "t.db")

    async def go():
        eng, sink = engine(db, window_minutes=30)
        await submit(eng, db, 1, 0)
        await submit(eng, db, 2, 14)
        await submit(eng, db, 3, 28)         # outside 15 min, inside 30
        return sink

    assert len(run(go()).consensus) == 1


def test_config_names_and_validation(monkeypatch):
    base = {"PATH": os.environ["PATH"], "TELEGRAM_TOKEN": "", "ALLOWED_CHAT_IDS": "", "WEBHOOKS_JSON": "{}",
            "ALCHEMY_API_KEY": "", "ALCHEMY_AUTH_TOKEN": "", "DATABASE_URL": ""}
    code = "from whale_tracker.core import config; print(config.WINDOW_SIZE_MINUTES, config.CONSENSUS_MIN_WALLETS)"
    run_cfg = lambda extra: subprocess.run([sys.executable, "-c", code], cwd=ROOT.parent, env={**base, **extra},
                                           capture_output=True, text=True).stdout.split()
    assert run_cfg({}) == ["15", "3"]
    assert run_cfg({"WINDOW_SIZE_MINUTES": "7", "CONSENSUS_MIN_WALLETS": "4"}) == ["7", "4"]
    assert run_cfg({"AGGREGATION_WINDOW_MINUTES": "9", "CONSENSUS_WALLET_COUNT": "2"}) == ["9", "2"]  # old names

    monkeypatch.setattr(config, "CONSENSUS_MIN_WALLETS", 1)
    assert any("CONSENSUS_MIN_WALLETS" in e for e in config.collect_config_errors())


# ---------- strength weighting ----------

def stake(score, usd):
    return Stake(1, "0xw", score, usd)


def test_strength_examples_and_levels():
    assert compute_strength([stake(50, 50_000)] * 3) == (pytest.approx(4.76, abs=0.01), "LOW")
    assert compute_strength([stake(80, 50_000)] * 3)[1] == "MEDIUM"
    assert compute_strength([stake(70, 200_000)] * 5) == (10.0, "HIGH")


def test_strength_rises_with_wallets_reputation_and_volume_and_is_capped():
    base = compute_strength([stake(50, 50_000)] * 3)[0]
    assert compute_strength([stake(50, 50_000)] * 4)[0] > base                  # more wallets
    assert compute_strength([stake(90, 50_000)] * 3)[0] > base                  # better wallets
    assert compute_strength([stake(50, 500_000)] * 3)[0] > base                 # more money
    assert compute_strength([stake(5, 50_000)] * 3)[0] == compute_strength([stake(20, 50_000)] * 3)[0]  # trust floor
    assert compute_strength([stake(100, 10_000_000)] * 20)[0] == 10.0           # capped
    assert compute_strength([stake(50, 0)] * 3)[0] == pytest.approx(3.0)        # unpriced adds no volume bonus


# ---------- sweeper task ----------

def test_background_sweeper_releases_expired_signals_and_stops_cleanly(tmp_path):
    db = make_db(tmp_path / "t.db")

    async def go():
        eng, sink = engine(db, flush_interval=0.02)
        old = datetime.now(timezone.utc) - timedelta(minutes=30)
        sig = await add(db, 1, old)
        await eng.submit(sig, now=old)                 # held at the time...
        assert sink.total == 0
        await eng.start()
        await asyncio.sleep(0.3)                       # ...and released by the sweeper, no manual flush
        await eng.stop()
        return sink, eng.running

    sink, running = run(go())
    assert len(sink.signals) == 1 and running is False


# ---------- end to end through the real worker pipeline ----------

USDC = "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48"
WETH = "0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2"
POOL = "0x" + "9" * 40


def _act(frm, to, token, decimals, raw, idx, tx):
    return {"fromAddress": frm, "toAddress": to, "hash": tx, "blockNum": "0x10", "category": "token",
            "blockTimestamp": "2026-10-04T12:00:00",
            "rawContract": {"address": token, "decimals": decimals, "rawValue": hex(raw)}, "log": {"logIndex": hex(idx)}}


def test_three_whales_buying_weth_through_the_real_worker_give_one_consensus(tmp_path):
    db = make_db(tmp_path / "t.db")
    sink = Sink()

    class Notif:
        send_signal, send_consensus = staticmethod(sink.signal), staticmethod(sink.alert)

    async def go():
        for i in (1, 2, 3):
            wallet = "0x" + str(i) * 40
            await db.add_wallet(wallet, "ethereum")
            tx = "0x" + str(i) * 64
            await db.save_raw_event("ethereum", {"event": {"activity": [
                _act(wallet, POOL, USDC, 6, 100_000 * 10**6, 1, tx), _act(POOL, wallet, WETH, 18, 50 * 10**18, 2, tx)]}})
        eng = AggregationEngine(db, Notif.send_signal, Notif.send_consensus, window_minutes=15, min_wallets=3,
                                hold_singles=True, enabled=True)
        worker = WebhookWorker(db, {}, Notif, eng)
        await worker.start()
        for _ in range(100):
            if not await db.count_unfinished_raw_events():
                break
            await asyncio.sleep(0.1)
        await worker.stop()

    run(go())
    assert sink.signals == [] and len(sink.consensus) == 1
    alert = sink.consensus[0]
    assert alert.wallet_count == 3 and alert.token_addr == WETH and alert.total_usd == pytest.approx(300_000)


# ---------- the same flow on real PostgreSQL (skipped when no server is available) ----------

def test_pg_three_wallets_one_consensus(pg_url):
    async def go():
        db = Database(pg_url)
        await db.init()
        for table in ("signal_outcomes", "consensus_alerts", "signals"):
            await db.execute(f"DELETE FROM {table}")
        sink = await three_wallets_in_ten_minutes(db)
        n = (await db.fetch_all("SELECT COUNT(*) AS n FROM consensus_alerts"))[0]["n"]
        await db.dispose()
        return sink, n

    sink, n = run(go())
    assert len(sink.consensus) == 1 and sink.signals == [] and n == 1

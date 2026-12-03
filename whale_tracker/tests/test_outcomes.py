import asyncio
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import httpx
import pytest
from sqlalchemy import update

from whale_tracker.core import config
import whale_tracker.pricing.dexscreener as dex
from whale_tracker.bot import telegram_bot
from whale_tracker.db import OUTCOME_HORIZONS, Database, Signal
from whale_tracker.core.chains import wrapped_native
from whale_tracker.tests.dbutil import make_db, q, q1
from whale_tracker.tracking.price_fetcher import PriceFetcher
from whale_tracker.tracking.report import build_report, directional_pnl, format_report
from whale_tracker.tracking.scheduler import OutcomeScheduler, pct_change

NOW = datetime(2026, 10, 20, 12, 0, tzinfo=timezone.utc)
TOKEN = "0x" + "a" * 40
TOKEN_B = "0x" + "b" * 40
WALLET = "0x" + "1" * 40


def run(coro):
    return asyncio.run(coro)


def pair(token, price, vol=100, liq=500_000):
    return {"chainId": "ethereum", "pairAddress": "0xp", "baseToken": {"address": token},
            "priceUsd": str(price), "volume": {"h24": vol}, "liquidity": {"usd": liq}}


def http_error(code, headers=None):
    return httpx.HTTPStatusError("err", request=httpx.Request("GET", "https://x"),
                                 response=httpx.Response(code, headers=headers or {}))


class Sleeps:
    def __init__(self):
        self.delays = []

    async def __call__(self, d):
        self.delays.append(d)


class FakePrices:
    def __init__(self, prices):
        self.prices, self.calls = dict(prices), []

    async def get_price(self, chain, token):
        self.calls.append((chain, token))
        return self.prices.get(token)


# ---------- price fetcher ----------

def test_fetcher_picks_best_pair_dedupes_concurrent_calls_and_caches():
    http = AsyncMock(return_value={"pairs": [pair(TOKEN, 1.0, vol=10), pair(TOKEN, 2.5, vol=900)]})
    f = PriceFetcher(cache_ttl=60)

    async def go():
        first = await asyncio.gather(*(f.get_price("ethereum", TOKEN) for _ in range(5)))
        return first, await f.get_price("ethereum", TOKEN.upper().replace("0X", "0x"))

    with patch.object(dex, "_http_get_json", http):
        first, again = run(go())
    assert first == [2.5] * 5 and again == 2.5
    assert http.await_count == 1  # 5 simultaneous requests shared one fetch, the 6th hit the cache


def test_fetcher_cache_expires():
    clock = {"t": 0.0}
    http = AsyncMock(return_value={"pairs": [pair(TOKEN, 2.0)]})
    f = PriceFetcher(cache_ttl=60, clock=lambda: clock["t"])
    with patch.object(dex, "_http_get_json", http):
        run(f.get_price("ethereum", TOKEN))
        clock["t"] = 59
        run(f.get_price("ethereum", TOKEN))
        assert http.await_count == 1
        clock["t"] = 61
        run(f.get_price("ethereum", TOKEN))
    assert http.await_count == 2


def test_native_coin_is_priced_through_wrapped_native():
    http = AsyncMock(return_value={"pairs": [pair(wrapped_native("ethereum"), 2400)]})
    with patch.object(dex, "_http_get_json", http):
        assert run(PriceFetcher().get_price("ethereum", "NATIVE")) == 2400
    assert wrapped_native("ethereum") in http.await_args.args[0]


def test_rate_limit_is_retried_with_exponential_backoff_then_succeeds():
    http = AsyncMock(side_effect=[http_error(429), http_error(429), http_error(503), {"pairs": [pair(TOKEN, 3.0)]}])
    sleeps = Sleeps()
    with patch.object(dex, "_http_get_json", http):
        assert run(PriceFetcher(sleep=sleeps, base_delay=1.0).get_price("ethereum", TOKEN)) == 3.0
    assert http.await_count == 4
    for got, nominal in zip(sleeps.delays, (1, 2, 4)):      # 1s, 2s, 4s, each with +-10% jitter
        assert nominal * 0.9 <= got <= nominal * 1.1


def test_retry_after_header_is_honoured():
    http = AsyncMock(side_effect=[http_error(429, {"Retry-After": "7"}), {"pairs": [pair(TOKEN, 3.0)]}])
    sleeps = Sleeps()
    with patch.object(dex, "_http_get_json", http):
        run(PriceFetcher(sleep=sleeps, base_delay=1.0).get_price("ethereum", TOKEN))
    assert 7 * 0.9 <= sleeps.delays[0] <= 7 * 1.1


def test_gives_up_after_max_retries_returns_none_and_backs_off_further_requests():
    http = AsyncMock(side_effect=http_error(429))
    f = PriceFetcher(sleep=Sleeps(), max_retries=3, negative_ttl=30)
    with patch.object(dex, "_http_get_json", http):
        assert run(f.get_price("ethereum", TOKEN)) is None
        assert http.await_count == 4                          # 1 try + 3 retries
        assert run(f.get_price("ethereum", TOKEN)) is None
        assert http.await_count == 4                          # failure cooldown: no hammering a limited API


def test_timeouts_are_retried_but_client_errors_are_not():
    http = AsyncMock(side_effect=[httpx.ReadTimeout("slow"), {"pairs": [pair(TOKEN, 1.5)]}])
    with patch.object(dex, "_http_get_json", http):
        assert run(PriceFetcher(sleep=Sleeps()).get_price("ethereum", TOKEN)) == 1.5
    http = AsyncMock(side_effect=http_error(404))
    with patch.object(dex, "_http_get_json", http):
        assert run(PriceFetcher(sleep=Sleeps()).get_price("ethereum", TOKEN)) is None
    assert http.await_count == 1


def test_no_pair_unsupported_chain_and_non_address_make_no_useless_requests():
    http = AsyncMock(return_value={"pairs": None})
    f = PriceFetcher()
    with patch.object(dex, "_http_get_json", http):
        assert run(f.get_price("ethereum", TOKEN)) is None
        assert run(f.get_price("solana", TOKEN)) is None
        assert run(f.get_price("ethereum", "not-an-address")) is None
    assert http.await_count == 1


# ---------- due-window logic in the database ----------

async def mk_signal(db, wallet_id, token, side, price, age, now=NOW, chain="ethereum"):
    sid = await db.save_signal(wallet_id, chain, token, side, f"whale_{side}", 6.0, "medium", "m", price, 75_000.0)
    await db.upsert_signal_outcome(sid)
    async with db._sessions() as s:
        await s.execute(update(Signal).where(Signal.id == sid).values(sent_at=now - age))
        await s.commit()
    return sid


def test_due_window_per_horizon(tmp_path):
    db = make_db(tmp_path / "t.db")
    w = run(db.add_wallet(WALLET, "ethereum"))
    ids = {name: run(mk_signal(db, w, TOKEN, "buy", 1.0, age)) for name, age in {
        "fresh": timedelta(minutes=30),            # nothing due
        "h1": timedelta(hours=1, minutes=5),       # 1h due
        "h1_late": timedelta(hours=1, minutes=20), # 1h window (15 min) already closed
        "h24": timedelta(hours=25),                # 24h due, 1h long gone
        "d7": timedelta(days=7, hours=1),          # 7d due
        "d7_late": timedelta(days=8),              # 7d window (12h) closed
    }.items()}
    due = lambda h: sorted(r["signal_id"] for r in run(db.get_due_outcomes(h, NOW)))
    assert due("1h") == [ids["h1"]]
    assert due("24h") == [ids["h24"]]
    assert due("7d") == [ids["d7"]]


def test_record_outcome_never_overwrites_and_rejects_unknown_horizon(tmp_path):
    db = make_db(tmp_path / "t.db")
    w = run(db.add_wallet(WALLET, "ethereum"))
    sid = run(mk_signal(db, w, TOKEN, "buy", 1.0, timedelta(hours=1, minutes=5)))
    assert run(db.record_outcome(sid, "1h", 1.2, 20.0)) is True
    assert run(db.record_outcome(sid, "1h", 9.9, 890.0)) is False
    assert q1(db, "SELECT price_1h, pct_1h FROM signal_outcomes") == (1.2, pytest.approx(20.0))
    assert run(db.get_due_outcomes("1h", NOW)) == []
    with pytest.raises(ValueError):
        run(db.record_outcome(sid, "30m", 1.0, 0.0))


def test_pct_change():
    assert pct_change(110, 100) == pytest.approx(10.0)
    assert pct_change(50, 100) == pytest.approx(-50.0)
    assert pct_change(5, None) is None and pct_change(5, 0) is None


# ---------- scheduler ----------

def test_scheduler_timeline_samples_each_horizon_once_and_never_backfills_late(tmp_path):
    db = make_db(tmp_path / "t.db")
    w = run(db.add_wallet(WALLET, "ethereum"))
    t0 = NOW
    sid = run(mk_signal(db, w, TOKEN, "buy", 100.0, timedelta(0), now=t0))
    prices = FakePrices({TOKEN: 110.0})
    sch = OutcomeScheduler(db, fetcher=prices)

    assert run(sch.run_once(t0 + timedelta(minutes=30)))["recorded"] == 0          # too early
    assert run(sch.run_once(t0 + timedelta(minutes=61)))["recorded"] == 1          # 1h sampled
    row = q1(db, "SELECT price_1h, pct_1h, price_24h FROM signal_outcomes")
    assert row == (110.0, pytest.approx(10.0), None)

    calls = len(prices.calls)
    assert run(sch.run_once(t0 + timedelta(minutes=62)))["recorded"] == 0          # nothing re-sampled
    assert len(prices.calls) == calls

    prices.prices[TOKEN] = 90.0
    assert run(sch.run_once(t0 + timedelta(hours=24, minutes=10)))["recorded"] == 1
    assert q1(db, "SELECT price_24h, pct_24h FROM signal_outcomes") == (90.0, pytest.approx(-10.0))

    # scheduler was "down" past the 7d window: the 7d price must stay empty, not be filled with a late one
    assert run(sch.run_once(t0 + timedelta(days=9)))["recorded"] == 0
    assert q1(db, "SELECT price_7d FROM signal_outcomes")[0] is None


def test_scheduler_does_not_backfill_a_horizon_whose_window_closed(tmp_path):
    db = make_db(tmp_path / "t.db")
    w = run(db.add_wallet(WALLET, "ethereum"))
    run(mk_signal(db, w, TOKEN, "buy", 100.0, timedelta(hours=25)))
    run(OutcomeScheduler(db, fetcher=FakePrices({TOKEN: 120.0})).run_once(NOW))
    assert q1(db, "SELECT price_1h, price_24h FROM signal_outcomes") == (None, 120.0)


def test_signals_sharing_a_token_share_one_price_request(tmp_path):
    db = make_db(tmp_path / "t.db")
    w = run(db.add_wallet(WALLET, "ethereum"))
    for _ in range(3):
        run(mk_signal(db, w, TOKEN, "buy", 100.0, timedelta(hours=1, minutes=5)))
    run(mk_signal(db, w, TOKEN_B, "sell", 5.0, timedelta(hours=1, minutes=5)))
    prices = FakePrices({TOKEN: 101.0, TOKEN_B: 4.0})
    stats = run(OutcomeScheduler(db, fetcher=prices).run_once(NOW))
    assert stats["recorded"] == 4 and sorted(t for _, t in prices.calls) == sorted([TOKEN, TOKEN_B])


def test_unpriced_token_is_retried_on_a_later_scan(tmp_path):
    db = make_db(tmp_path / "t.db")
    w = run(db.add_wallet(WALLET, "ethereum"))
    run(mk_signal(db, w, TOKEN, "buy", 100.0, timedelta(hours=1, minutes=2)))
    prices = FakePrices({})
    sch = OutcomeScheduler(db, fetcher=prices)
    assert run(sch.run_once(NOW)) == {"due": 1, "recorded": 0, "unpriced": 1}
    prices.prices[TOKEN] = 130.0
    assert run(sch.run_once(NOW + timedelta(minutes=5)))["recorded"] == 1
    assert q1(db, "SELECT pct_1h FROM signal_outcomes")[0] == pytest.approx(30.0)


def test_signal_without_a_baseline_price_records_price_but_no_pct(tmp_path):
    db = make_db(tmp_path / "t.db")
    w = run(db.add_wallet(WALLET, "ethereum"))
    run(mk_signal(db, w, TOKEN, "buy", None, timedelta(hours=1, minutes=2)))
    run(OutcomeScheduler(db, fetcher=FakePrices({TOKEN: 5.0})).run_once(NOW))
    assert q1(db, "SELECT price_1h, pct_1h FROM signal_outcomes") == (5.0, None)


def test_native_signals_are_passed_through_for_the_fetcher_to_resolve(tmp_path):
    db = make_db(tmp_path / "t.db")
    w = run(db.add_wallet(WALLET, "arbitrum"))
    run(mk_signal(db, w, "NATIVE", "sell", 2400.0, timedelta(hours=1, minutes=2), chain="arbitrum"))
    prices = FakePrices({"NATIVE": 2300.0})
    run(OutcomeScheduler(db, fetcher=prices).run_once(NOW))
    assert prices.calls == [("arbitrum", "NATIVE")]


def test_loop_runs_repeatedly_survives_errors_and_stops_cleanly(tmp_path):
    db = make_db(tmp_path / "t.db")
    scans = []

    class Flaky(OutcomeScheduler):
        async def run_once(self, now=None):
            scans.append(1)
            if len(scans) == 1:
                raise RuntimeError("boom")
            return {"due": 0, "recorded": 0, "unpriced": 0}

    async def go():
        sch = Flaky(db, fetcher=FakePrices({}), interval=0.01)
        await sch.start()
        await asyncio.sleep(0.2)
        await sch.stop()
        return sch.running

    assert run(go()) is False and len(scans) >= 3  # kept going after the failed first scan


# ---------- report ----------

def row(sid, side, age_h, p1=None, p24=None, p7=None, wallet="0x" + "2" * 40, label=None, token=TOKEN, level="medium"):
    return {"id": sid, "sent_at": NOW - timedelta(hours=age_h), "chain": "ethereum", "token_addr": token,
            "side": side, "level": level, "value_usd_total": 1.0, "price_at_signal": 1.0, "wallet_addr": wallet,
            "wallet_label": label, "pct_1h": p1, "pct_24h": p24, "pct_7d": p7}


def test_directional_pnl():
    assert directional_pnl("buy", 5.0) == 5.0 and directional_pnl("sell", 5.0) == -5.0
    assert directional_pnl("none", 5.0) is None and directional_pnl("buy", None) is None


def test_report_counts_and_win_rate_use_direction_and_strict_threshold():
    rows = [
        row(1, "buy", 2, p1=5.0, p24=-3.0),     # 1h win, 24h loss
        row(2, "sell", 3, p1=-4.0, p24=-2.0),   # short after a sell: both wins
        row(3, "buy", 30, p1=1.0, p24=1.0),     # exactly at threshold 1.0: NOT a win
        row(4, "buy", 40),                       # nothing measured yet
        row(5, "none", 5, p1=50.0),              # deposit: no direction, excluded from win rate
    ]
    rep = build_report(rows, NOW, win_threshold_pct=1.0)
    assert (rep["signals_24h"], rep["signals_7d"]) == (3, 5)
    assert rep["win_rate"]["1h"] == {"wins": 2, "measured": 3, "pending": 1, "rate": pytest.approx(200 / 3)}
    assert rep["win_rate"]["24h"]["wins"] == 1 and rep["win_rate"]["24h"]["measured"] == 3


def test_top3_ranks_by_best_directional_pnl_and_names_the_wallets():
    w = lambda c: "0x" + c * 40
    rows = [
        row(1, "buy", 5, p1=2.0, p24=12.0, wallet=w("a")),            # best 12 @24h
        row(2, "sell", 5, p1=-30.0, wallet=w("b")),                   # short wins +30 @1h
        row(3, "buy", 5, p7=7.0, wallet=w("c")),                      # 7 @7d
        row(4, "buy", 5, p1=-50.0, wallet=w("d")),                    # loss: ranks last
        row(5, "none", 5, p1=900.0, wallet=w("e")),                   # no direction: never ranked
    ]
    top = build_report(rows, NOW, 1.0)["top"]
    assert [(t["id"], t["pnl"], t["horizon"]) for t in top] == [(2, 30.0, "1h"), (1, 12.0, "24h"), (3, 7.0, "7d")]
    text = format_report(build_report(rows, NOW, 1.0))
    for c in "abc":
        assert w(c)[:6] in text
    assert w("e")[:6] not in text and w("d")[:6] not in text


def test_format_report_handles_empty_escapes_html_and_labels_native_as_eth():
    empty = format_report(build_report([], NOW, 1.0))
    assert "No measured outcomes yet" in empty and "no measured signals yet" in empty

    evil = row(1, "buy", 2, p1=5.0, label="<script>x</script>", token="NATIVE")
    text = format_report(build_report([evil], NOW, 1.0))
    assert "<script>" not in text and "&lt;script&gt;" in text
    assert "ETH buy" in text and "+5.0%" in text


# ---------- /report command ----------

def _update():
    return SimpleNamespace(effective_user=SimpleNamespace(id=1), message=SimpleNamespace(reply_text=AsyncMock()))


def test_report_command_reads_real_outcomes_from_the_database(tmp_path, monkeypatch):
    db = make_db(tmp_path / "t.db")
    monkeypatch.setattr(config, "ALLOWED_CHAT_IDS", [1])
    monkeypatch.setattr(telegram_bot, "db", db)
    w = run(db.add_wallet(WALLET, "ethereum"))
    now = datetime.now(timezone.utc)
    run(mk_signal(db, w, TOKEN, "buy", 100.0, timedelta(hours=1, minutes=3), now=now))
    run(mk_signal(db, w, TOKEN_B, "sell", 10.0, timedelta(hours=2), now=now))
    run(OutcomeScheduler(db, fetcher=FakePrices({TOKEN: 110.0})).run_once(now))

    u = _update()
    run(telegram_bot.report_handle(u, SimpleNamespace(args=[])))
    text = u.message.reply_text.await_args.args[0]
    assert "Signals emitted: <b>2</b> in 24h" in text
    assert "+10.0%" in text and WALLET[:6] in text


def test_report_command_rejects_strangers_and_survives_db_errors(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "ALLOWED_CHAT_IDS", [999])
    u = _update()
    run(telegram_bot.report_handle(u, SimpleNamespace(args=[])))
    assert "not authorized" in u.message.reply_text.await_args.args[0]

    monkeypatch.setattr(config, "ALLOWED_CHAT_IDS", [1])
    broken = SimpleNamespace(get_report_rows=AsyncMock(side_effect=RuntimeError("db down")))
    monkeypatch.setattr(telegram_bot, "db", broken)
    u = _update()
    run(telegram_bot.report_handle(u, SimpleNamespace(args=[])))
    assert "Could not build the report" in u.message.reply_text.await_args.args[0]


# ---------- the same queries on real PostgreSQL (skipped when no server is available) ----------

def test_pg_outcome_scan_and_report_rows(pg_url):
    async def go():
        db = Database(pg_url)
        await db.init()
        await db.execute("DELETE FROM signal_outcomes")
        await db.execute("DELETE FROM signals")
        w = await db.add_wallet(WALLET, "ethereum")
        now = datetime.now(timezone.utc)
        await mk_signal(db, w, TOKEN, "buy", 100.0, timedelta(hours=1, minutes=5), now=now)
        await mk_signal(db, w, TOKEN_B, "sell", 10.0, timedelta(hours=25), now=now)
        stats = await OutcomeScheduler(db, fetcher=FakePrices({TOKEN: 120.0, TOKEN_B: 8.0})).run_once(now)
        rows = await db.get_report_rows(now - timedelta(days=7))
        await db.dispose()
        return stats, rows

    stats, rows = run(go())
    assert stats["recorded"] == 2
    by_side = {r["side"]: r for r in rows}
    assert by_side["buy"]["pct_1h"] == pytest.approx(20.0) and by_side["sell"]["pct_24h"] == pytest.approx(-20.0)
    assert directional_pnl("sell", by_side["sell"]["pct_24h"]) == pytest.approx(20.0)

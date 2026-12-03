import asyncio
import sqlite3
from datetime import datetime, timezone
from unittest.mock import MagicMock, patch

import httpx
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from whale_tracker.dashboard import queries as data
from whale_tracker.dashboard import metrics_view as mv
from whale_tracker.observability.metrics import EVENT_PROCESSING_LATENCY, router as metrics_router
from whale_tracker.tests.dbutil import make_db
from whale_tracker.wallets.pnl_service import update_wallet_pnl
from whale_tracker.core.chains import wrapped_native

A = "0x" + "a" * 40
B = "0x" + "b" * 40
TOKEN = "0x" + "e" * 40
WETH = wrapped_native("ethereum")
USDC = "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48"


def run(coro):
    return asyncio.run(coro)


@pytest.fixture
def db(tmp_path, monkeypatch):
    database = make_db(tmp_path / "dash.db")
    monkeypatch.setenv("DASHBOARD_DATABASE_URL", str(tmp_path / "dash.db"))
    return database


# ============================ live feed ============================

def test_signals_feed_is_newest_first_capped_at_50_and_tagged(db):
    eth, arb = run(db.add_wallet(A, "ethereum")), run(db.add_wallet(B, "arbitrum"))
    for i in range(60):
        run(db.save_signal(eth if i % 2 else arb, "ethereum" if i % 2 else "arbitrum", "NATIVE" if i % 2 else TOKEN,
                           "buy", "whale_buy", float(i % 10), "medium", f"m{i}", 1.0, 1000.0 + i))
    rows = data.load_signals()
    assert len(rows) == 50
    assert [r["Value ($)"] for r in rows][:3] == [1059.0, 1058.0, 1057.0]            # newest first
    newest, second = rows[0], rows[1]
    assert (newest["Network"], newest["Token"], newest["Level"]) == ("[ETH]", "ETH", "MEDIUM")   # NATIVE shows as ETH
    assert (second["Network"], second["Token"]) == ("[ARB]", "0xeeee…eeee") and newest["Wallet"] == "0xaaaa…aaaa"
    assert set(rows[0]) == {"Time (UTC)", "Network", "Level", "Side", "Token", "Wallet", "Value ($)", "Price ($)", "Score", "State"}
    assert len(data.load_signals(limit=5)) == 5


def test_a_signal_whose_wallet_is_gone_still_shows(db):
    run(db.save_signal(None, "bsc", USDC, "sell", "whale_sell", 5.0, "low", "m", 1.0, 2.0))
    (row,) = data.load_signals()
    assert row["Wallet"] == "—" and row["Network"] == "[BSC]"


def test_consensus_feed_is_newest_first_with_tags(db):
    when = datetime(2026, 1, 1, tzinfo=timezone.utc)
    for i, (chain, strength) in enumerate((("ethereum", "LOW"), ("arbitrum", "HIGH"))):
        run(db.save_consensus_alert(f"g{i}", chain, "NATIVE", "buy", strength, 4.0 + i * 4, 3 + i, 100_000.0 * (i + 1),
                                    [A, B], datetime(2026, 1, 1, i + 1, tzinfo=timezone.utc)))
    rows = data.load_consensus()
    assert [(r["Network"], r["Strength"], r["Wallets"], r["Token"]) for r in rows] == [
        ("[ARB]", "HIGH", 4, "ETH"), ("[ETH]", "LOW", 3, "ETH")]
    assert rows[0]["Time (UTC)"] == "2026-01-01 02:00:00" and rows[0]["Volume ($)"] == 200_000.0


def test_empty_feeds_are_empty_lists(db):
    assert data.load_signals() == [] and data.load_consensus() == [] and data.load_wallets() == []


# ============================ wallets ============================

def test_wallet_overview_joins_metrics_and_flags_data_quality(db):
    ok = run(db.add_wallet(A, "ethereum"))
    est = run(db.add_wallet(B, "arbitrum"))
    run(db.add_wallet("0x" + "c" * 40, "ethereum"))                                   # no metrics computed yet
    run(db.set_wallet_status(B, "arbitrum", "muted"))
    run(db.update_wallet_score(ok, 82.5))
    run(db.upsert_wallet_metrics(ok, "ethereum", total_realized_pnl=1234.5, current_cost_basis=6000.0, tokens_held=3,
                                 tokens_tracked=4, trades_used=9))
    run(db.upsert_wallet_metrics(est, "arbitrum", total_realized_pnl=-50.0, current_cost_basis=10.0, tokens_held=1,
                                 is_estimated_cost=True, oversold_tokens=2))
    rows = {r["Wallet"]: r for r in data.load_wallets()}

    assert len(rows) == 3
    good = rows[A]
    assert (good["Network"], good["Status"], good["Score"], good["Realized PnL ($)"], good["Open cost basis ($)"],
            good["Tokens held"], good["Data quality"]) == ("[ETH]", "active", 82.5, 1234.5, 6000.0, 3, "ok")
    assert good["chain"] == "ethereum"                                               # raw slug kept for filtering
    assert rows[B]["Status"] == "muted" and rows[B]["Data quality"] == "estimated, oversold x2"
    pending = rows["0x" + "c" * 40]
    assert pending["Data quality"] == "no metrics yet" and pending["Realized PnL ($)"] is None


def test_tokens_held_is_stored_by_the_fifo_service(db):
    wid = run(db.add_wallet(A, "ethereum"))
    when = datetime(2026, 1, 1, tzinfo=timezone.utc)
    run(db.save_trade("ethereum", "0x1", A, "swap", USDC, WETH, str(10_000 * 10**6), str(5 * 10**18), 1.0, 10_000.0, "stablecoin", None, "high", when))
    run(db.save_trade("ethereum", "0x2", A, "swap", WETH, USDC, str(2 * 10**18), str(5_000 * 10**6), 1.0, 5_000.0, "stablecoin", None, "high", when))
    run(update_wallet_pnl(db, wid, "ethereum"))
    assert [(r["Tokens held"], r["Realized PnL ($)"]) for r in data.load_wallets()] == [(1, 1000.0)]

    run(db.save_trade("ethereum", "0x3", A, "swap", WETH, USDC, str(3 * 10**18), str(9_000 * 10**6), 1.0, 9_000.0, "stablecoin", None, "high",
                      datetime(2026, 1, 2, tzinfo=timezone.utc)))
    run(update_wallet_pnl(db, wid, "ethereum"))
    assert data.load_wallets()[0]["Tokens held"] == 0                               # sold everything


def test_queue_is_readable_straight_from_the_database(db):
    run(db.save_raw_event("ethereum", {"event": {"activity": [{"hash": "0x1"}]}}))
    stats = data.load_queue()
    assert stats["raw_events"] == {"pending": 1} and stats["signals_held"] == 0


def test_the_dashboard_never_creates_or_alters_anything(tmp_path, monkeypatch):
    empty = tmp_path / "never_initialised.db"
    monkeypatch.setenv("DASHBOARD_DATABASE_URL", str(empty))
    with pytest.raises(Exception):
        data.load_signals()                                                         # no tables: it fails, it does not create them
    tables = sqlite3.connect(empty).execute("SELECT name FROM sqlite_master").fetchall()
    assert tables == []


def test_the_target_is_described_without_a_password(monkeypatch):
    monkeypatch.setenv("DASHBOARD_DATABASE_URL", "postgresql://postgres:hunter2@db.example.com:5432/postgres")
    assert "hunter2" not in data.describe_target() and "db.example.com" in data.describe_target()


# ============================ /metrics -> health numbers ============================

def scrape(db):
    app = FastAPI()
    app.include_router(metrics_router)
    app.state.db = db
    return TestClient(app).get("/metrics").text


def test_queue_summary_matches_the_real_metrics_endpoint(db):
    for i in range(5):
        run(db.save_raw_event("ethereum", {"event": {"activity": [{"hash": f"0x{i:064x}"}]}}))
    run(db.claim_pending_raw_events(limit=2, worker_id="w"))
    run(db.mark_raw_event(1, "error", "boom"))
    queue = mv.queue_summary(mv.parse_metrics(scrape(db)))
    assert (queue["pending"], queue["processing"], queue["error"], queue["db_up"]) == (3, 1, 1, 1)
    assert mv.health_verdict(queue)[0] == "warn" and "error state" in mv.health_verdict(queue)[1]


@pytest.mark.parametrize("queue,status", [
    ({"db_up": 1, "error": 0, "oldest_pending_age": 3}, "ok"),
    ({"db_up": 1, "error": 0, "oldest_pending_age": 500}, "warn"),
    ({"db_up": 1, "error": 2, "oldest_pending_age": 0}, "warn"),
    ({"db_up": 0, "error": 0, "oldest_pending_age": 0}, "down"),
])
def test_health_verdict(queue, status):
    assert mv.health_verdict(queue)[0] == status


def test_latency_stats_come_from_the_histogram_buckets(db):
    for seconds in (1, 2, 3, 4, 100):
        EVENT_PROCESSING_LATENCY.labels(chain="dashtest").observe(seconds)
    stats = mv.histograms_by(mv.parse_metrics(scrape(db)), "whale_event_processing_latency_seconds", "chain")["dashtest"]
    assert stats["count"] == 5 and stats["mean"] == pytest.approx(22.0)
    assert stats["p50"] == pytest.approx(2.75)           # rank 2.5 sits in the (2, 5] bucket: 2 + 3 * 0.5/2
    assert stats["p95"] == pytest.approx(105.0)          # rank 4.75 sits in the (60, 120] bucket: 60 + 60 * 0.75/1


def test_quantile_math_matches_prometheus():
    inf = float("inf")
    assert mv.histogram_quantile(0.5, [(1, 0), (2, 0), (inf, 0)]) is None                    # no observations
    assert mv.histogram_quantile(0.5, [(1, 10), (2, 10), (inf, 10)]) == pytest.approx(0.5)  # interpolates from 0
    assert mv.histogram_quantile(0.9, [(1, 5), (2, 5), (inf, 10)]) == 2                       # beyond the last finite bucket
    assert mv.histogram_quantile(0.5, [(1, 4), (2, 4), (5, 8), (inf, 8)]) == pytest.approx(1.0)   # rank 4 ends exactly at the first bucket
    assert mv.histogram_quantile(0.75, [(1, 4), (2, 4), (5, 8), (inf, 8)]) == pytest.approx(2 + 3 * (6 - 4) / (8 - 4))  # rank 6 is halfway through (2, 5]
    assert mv.histogram_quantile(1.0, [(1, 2), (inf, 2)]) == 1


def test_counters_are_summed_across_labels(db):
    samples = [mv.Sample("c_total", (("chain", "a"), ("k", "x")), 2.0), mv.Sample("c_total", (("chain", "b"), ("k", "x")), 3.0),
               mv.Sample("c_total", (("chain", "b"), ("k", "y")), 7.0)]
    assert mv.total(samples, "c_total") == 12 and mv.total(samples, "c_total", k="x") == 5
    assert mv.total(samples, "c_total", chain="b", k="y") == 7 and mv.total(samples, "nothing") == 0


def fake_response(status, text=""):
    return MagicMock(status_code=status, text=text)


def test_fetching_metrics_sends_the_bearer_token_and_explains_failures():
    with patch.object(httpx, "get", return_value=fake_response(200, "whale_db_up 1.0\n")) as get:
        assert mv.fetch_text("http://x/metrics", token="s3cret") == "whale_db_up 1.0\n"
    assert get.call_args.kwargs["headers"] == {"Authorization": "Bearer s3cret"}
    with patch.object(httpx, "get", return_value=fake_response(401)), pytest.raises(mv.MetricsUnavailable, match="METRICS_TOKEN"):
        mv.fetch_text("http://x/metrics")
    with patch.object(httpx, "get", return_value=fake_response(500)), pytest.raises(mv.MetricsUnavailable, match="HTTP 500"):
        mv.fetch_text("http://x/metrics")
    with patch.object(httpx, "get", side_effect=httpx.ConnectError("refused")), pytest.raises(mv.MetricsUnavailable, match="cannot reach"):
        mv.fetch_text("http://x/metrics")

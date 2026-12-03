"""Runs the real app.py headless with Streamlit's AppTest against a scratch SQLite database.
Run it in the dashboard environment:  dashboard/.venv/bin/python -m pytest dashboard/tests -q"""
import asyncio
import sys
from datetime import datetime, timezone
from pathlib import Path

import pytest

pytest.importorskip("streamlit")
from streamlit.testing.v1 import AppTest  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent.parent
sys.path.insert(0, str(ROOT.parent))

from whale_tracker.db import Database  # noqa: E402

APP = str(ROOT / "dashboard" / "app.py")
A, B = "0x" + "a" * 40, "0x" + "b" * 40


def seeded_db(path):
    async def go():
        db = Database(str(path))
        await db.init()
        eth, arb = await db.add_wallet(A, "ethereum"), await db.add_wallet(B, "arbitrum")
        await db.update_wallet_score(eth, 80.0)
        await db.upsert_wallet_metrics(eth, "ethereum", total_realized_pnl=1500.0, current_cost_basis=6000.0, tokens_held=2,
                                       tokens_tracked=3, trades_used=8)
        await db.upsert_wallet_metrics(arb, "arbitrum", total_realized_pnl=-200.0, current_cost_basis=50.0, tokens_held=1,
                                       is_estimated_cost=True)
        for i in range(3):
            await db.save_signal(eth, "ethereum", "NATIVE", "buy", "whale_buy", 6.0, "medium", "m", 2400.0, 5000.0 + i)
        await db.save_consensus_alert("g1", "arbitrum", "NATIVE", "buy", "HIGH", 8.2, 4, 750_000.0, [A, B],
                                      datetime(2026, 1, 1, tzinfo=timezone.utc))
        await db.dispose()
    asyncio.run(go())


@pytest.fixture
def app(tmp_path, monkeypatch):
    db_file = tmp_path / "dash.db"
    seeded_db(db_file)
    monkeypatch.setenv("DASHBOARD_DATABASE_URL", str(db_file))
    monkeypatch.setenv("DASHBOARD_METRICS_URL", "http://127.0.0.1:9/metrics")   # nothing listens there: the "app is down" case
    return AppTest.from_file(APP, default_timeout=60)


def frames(at):
    return [df.value for df in at.dataframe]


def test_the_app_renders_all_three_tabs_without_errors(app):
    at = app.run()
    assert not at.exception
    assert [t.label for t in at.tabs] == ["Live Feed", "Wallets", "System Health"]
    assert at.title[0].value == "🐋 Whale Tracker"


def test_live_feed_shows_network_tags_and_the_newest_rows(app):
    at = app.run()
    consensus, signals = frames(at)[0], frames(at)[1]
    assert list(consensus["Network"]) == ["[ARB]"] and list(consensus["Strength"]) == ["HIGH"]
    assert list(signals["Network"]) == ["[ETH]"] * 3 and list(signals["Token"]) == ["ETH"] * 3
    assert list(signals["Value ($)"]) == [5002.0, 5001.0, 5000.0]            # newest first


def test_wallets_tab_lists_metrics_and_filters_by_network(app):
    at = app.run()
    wallets = frames(at)[2]
    assert set(wallets["Network"]) == {"[ETH]", "[ARB]"}
    eth = wallets[wallets["Network"] == "[ETH]"].iloc[0]
    assert (eth["Realized PnL ($)"], eth["Open cost basis ($)"], eth["Tokens held"], eth["Data quality"]) == (1500.0, 6000.0, 2, "ok")
    assert wallets[wallets["Network"] == "[ARB]"].iloc[0]["Data quality"] == "estimated"

    chain_filter = next(m for m in at.multiselect if m.label == "Network")
    chain_filter.set_value(["ethereum"]).run()
    assert not at.exception and set(frames(at)[2]["Network"]) == {"[ETH]"}


def test_system_health_falls_back_to_the_database_when_the_app_is_not_running(app):
    at = app.run()
    assert any("Live metrics unavailable" in w.value for w in at.warning)
    labels = {m.label: m.value for m in at.metric}
    assert labels["Pending"] == "0" and labels["Signals held"] == "0"          # read from the DB, not an empty page


def test_an_uninitialised_database_gives_a_readable_error_not_a_traceback(tmp_path, monkeypatch):
    monkeypatch.setenv("DASHBOARD_DATABASE_URL", str(tmp_path / "empty.db"))
    monkeypatch.setenv("DASHBOARD_METRICS_URL", "http://127.0.0.1:9/metrics")
    at = AppTest.from_file(APP, default_timeout=60).run()
    assert not at.exception
    assert any("Has the app been started once" in e.value for e in at.error)
    assert not (tmp_path / "empty.db").exists() or not __import__("sqlite3").connect(tmp_path / "empty.db").execute(
        "SELECT name FROM sqlite_master").fetchall()                            # and it created nothing

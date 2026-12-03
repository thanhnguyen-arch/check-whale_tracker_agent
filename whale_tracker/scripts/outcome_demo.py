#!/usr/bin/env python3
"""Quick, offline test of the outcome scheduler and /report with mock data. Uses a temporary SQLite DB.

Seeds signals of different ages, runs ONE scheduler scan with a fake price source, then prints the
outcomes it recorded and the exact text /report would send. No network, no Telegram, nothing persisted.

Usage: python scripts/outcome_demo.py
"""
import asyncio
import re
import sys
import tempfile
from datetime import timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent.parent))

from sqlalchemy import update  # noqa: E402

from whale_tracker.db import Database, Signal, utcnow  # noqa: E402
from whale_tracker.tracking.report import build_report, format_report  # noqa: E402
from whale_tracker.tracking.scheduler import OutcomeScheduler  # noqa: E402

TOKEN_A = "0x" + "a" * 40   # bought at $10
TOKEN_B = "0x" + "b" * 40   # sold at $2.00
TOKEN_C = "0x" + "c" * 40   # bought at $1.00, no price available yet


class FakePrices:
    """Stands in for PriceFetcher: the current price of each token, and a call log."""
    def __init__(self, prices):
        self.prices, self.calls = prices, []

    async def get_price(self, chain, token):
        self.calls.append(token)
        return self.prices.get(token)


async def main() -> None:
    db = Database(str(Path(tempfile.mkdtemp()) / "demo.db"))
    await db.init()
    whale1 = await db.add_wallet("0x" + "1" * 40, "ethereum", label="whale-one")
    whale2 = await db.add_wallet("0x" + "2" * 40, "ethereum")

    now = utcnow()
    # (wallet, token, side, price at signal, age) -- ages sit just past each horizon, inside its grace window
    demo = [
        (whale1, TOKEN_A, "buy", 10.0, timedelta(hours=1, minutes=3)),    # 1h due
        (whale2, TOKEN_B, "sell", 2.0, timedelta(hours=1, minutes=5)),    # 1h due
        (whale1, TOKEN_A, "buy", 10.0, timedelta(hours=24, minutes=20)),  # 24h due (and its 1h was missed)
        (whale2, TOKEN_C, "buy", 1.0, timedelta(hours=1, minutes=2)),     # due, but no price -> stays NULL
        (whale1, TOKEN_B, "buy", 2.0, timedelta(hours=3)),                # 1h window already closed -> "missed"
        (whale2, TOKEN_A, "buy", 10.0, timedelta(minutes=20)),            # not due yet
    ]
    for wallet_id, token, side, price, age in demo:
        sid = await db.save_signal(wallet_id, "ethereum", token, side, f"whale_{side}", 6.0, "medium", "demo", price, 75_000.0)
        await db.upsert_signal_outcome(sid)
        async with db._sessions() as s:
            await s.execute(update(Signal).where(Signal.id == sid).values(sent_at=now - age))
            await s.commit()

    prices = FakePrices({TOKEN_A: 10.8, TOKEN_B: 1.80})       # A +8%, B -10%
    scheduler = OutcomeScheduler(db, fetcher=prices, interval=60)
    stats = await scheduler.run_once(now)
    print(f"scan stats: {stats} | price requests: {len(prices.calls)} for {len(set(prices.calls))} distinct tokens\n")

    print("signal_outcomes after the scan:")
    for r in await db.fetch_all("SELECT s.id, s.side, o.price_1h, o.pct_1h, o.price_24h, o.pct_24h "
                                "FROM signal_outcomes o JOIN signals s ON s.id = o.signal_id ORDER BY s.id"):
        print("  ", {k: (round(v, 2) if isinstance(v, float) else v) for k, v in r.items()})

    rows = await db.get_report_rows(now - timedelta(days=7))
    print("\n/report would send:\n" + "-" * 60)
    print(re.sub(r"</?(b|i|code)>", "", format_report(build_report(rows, now, 1.0)).replace("&gt;", ">")))
    await db.dispose()


if __name__ == "__main__":
    asyncio.run(main())

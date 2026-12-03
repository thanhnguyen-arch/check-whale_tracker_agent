"""Background scheduler: fills signal_outcomes.price_1h/24h/7d (and % change) once each horizon is reached."""
import asyncio
import logging
from collections import defaultdict
from datetime import datetime
from typing import Dict, List, Optional

from whale_tracker.core import config
from whale_tracker.db import OUTCOME_HORIZONS, Database, as_utc, utcnow
from whale_tracker.tracking.price_fetcher import PriceFetcher

logger = logging.getLogger(__name__)


def pct_change(price: float, baseline: Optional[float]) -> Optional[float]:
    """Raw price change in % since the signal (None if the signal had no usable price)."""
    if not baseline or baseline <= 0:
        return None
    return (price / baseline - 1.0) * 100.0


class OutcomeScheduler:
    """
    Every `interval` seconds, for each horizon, find signals that are due (old enough, price still NULL,
    not too late) and record the token's current price. Signals sharing a token share one price request
    per horizon (and PriceFetcher's cache covers repeats across horizons). Recording never overwrites, so several app instances are harmless.
    """

    def __init__(self, db: Database, fetcher: Optional[PriceFetcher] = None,
                 interval: Optional[float] = None, concurrency: int = 4):
        self.db = db
        self.fetcher = fetcher or PriceFetcher()
        self.interval = config.OUTCOME_SCAN_INTERVAL_SECONDS if interval is None else interval
        self.concurrency = concurrency
        self.running = False
        self._task: Optional[asyncio.Task] = None

    async def start(self) -> None:
        if self.running:
            return
        self.running = True
        self._task = asyncio.create_task(self._loop())
        logger.info(f"Outcome scheduler started (scan every {self.interval}s)")

    async def stop(self) -> None:
        self.running = False
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        logger.info("Outcome scheduler stopped")

    async def _loop(self) -> None:
        while self.running:
            try:
                stats = await self.run_once()
                if stats["recorded"] or stats["unpriced"]:
                    logger.info(f"Outcome scan: {stats}")
            except asyncio.CancelledError:
                raise
            except Exception as e:  # a bad scan must never kill the loop
                logger.error(f"Outcome scan failed: {type(e).__name__}: {e}", exc_info=True)
            await asyncio.sleep(self.interval)

    async def run_once(self, now: Optional[datetime] = None) -> Dict[str, int]:
        """One scan over all horizons. `now` can be injected to test with mock data."""
        now = as_utc(now) or utcnow()
        stats = {"due": 0, "recorded": 0, "unpriced": 0}
        gate = asyncio.Semaphore(self.concurrency)

        for horizon in OUTCOME_HORIZONS:
            due = await self.db.get_due_outcomes(horizon, now)
            stats["due"] += len(due)
            by_token: Dict[tuple, List[dict]] = defaultdict(list)
            for row in due:
                by_token[(row["chain"], row["token_addr"])].append(row)

            async def price_one(key):
                async with gate:
                    return key, await self.fetcher.get_price(*key)

            for key, price in await asyncio.gather(*(price_one(k) for k in by_token)):
                for row in by_token[key]:
                    if price is None or price <= 0:
                        stats["unpriced"] += 1  # stays NULL; retried next scan until the grace window closes
                        continue
                    if await self.db.record_outcome(row["signal_id"], horizon, price,
                                                    pct_change(price, row["price_at_signal"])):
                        stats["recorded"] += 1
        return stats

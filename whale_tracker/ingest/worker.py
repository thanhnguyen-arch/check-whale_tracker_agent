"""Background worker that processes raw webhook events"""
import asyncio
import json
import logging
import os
import socket
import uuid
from typing import Dict, Optional

from whale_tracker.core import config
from whale_tracker.db import Database, extract_tx_hash
from whale_tracker.core.log_utils import log_context
from whale_tracker.observability.metrics import EVENTS_PROCESSED, PIPELINE_DURATION, seconds_since
from whale_tracker.pipeline.orchestrator import process_raw_event
from whale_tracker.signals.engine import evaluate_trade

logger = logging.getLogger(__name__)


class WebhookWorker:
    """
    Background consumer of raw_events.

    Each event goes through pipeline → signal engine → notifier.
    """

    def __init__(self, db: Database, labels: Optional[Dict[str, str]] = None, notifier=None, aggregator=None):
        self.db = db
        self.labels = labels or {}
        self.notifier = notifier
        self.aggregator = aggregator  # signals.aggregation_engine.AggregationEngine; None = notify immediately
        self.running = False
        self._task: Optional[asyncio.Task] = None
        self.worker_id = f"{socket.gethostname()}:{os.getpid()}:{uuid.uuid4().hex[:6]}"  # traceable in raw_events.worker_id

    async def start(self):
        """Start the worker task"""
        if self.running:
            logger.warning("Worker is already running")
            return

        self.running = True
        self._task = asyncio.create_task(self._worker_loop())
        logger.info("Webhook worker started")

    async def stop(self):
        """Stop the worker task gracefully by cancelling it"""
        if not self.running:
            return

        self.running = False
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass  # Expected when task is cancelled
        logger.info("Webhook worker stopped")

    @staticmethod
    def _signal_config() -> dict:
        return {
            "usd_threshold": config.USD_THRESHOLD,
            "max_alerts_per_hour": config.MAX_ALERTS_PER_WALLET_PER_HOUR,
            "spam_tokens": [],
        }

    async def _process_event(self, event: dict):
        event_id, chain, tx_hash = event["id"], event["chain"], event.get("tx_hash")
        try:
            logger.info(f"Processing event from {chain} (attempt {event.get('attempts')})")

            payload = json.loads(event["payload"])
            if not tx_hash:  # row saved before the tx_hash column existed
                tx_hash = extract_tx_hash(payload)
                if tx_hash:
                    await self.db.set_raw_event_tx_hash(event_id, tx_hash)

            with log_context(tx_hash=tx_hash):
                watchlist = {w["address"].lower() for w in await self.db.get_watchlist(chain=chain)}
                trades = await process_raw_event(
                    event_id, payload, chain, self.db, self.labels, watchlist
                )
                sent = 0
                for trade in trades:
                    signal = await evaluate_trade(trade, self.db, self._signal_config(),
                                                 received_at=event.get("received_at"))
                    if signal and self.aggregator:
                        await self.aggregator.submit(signal)  # holds / folds into a consensus / sends
                        sent += 1
                    elif signal and self.notifier:
                        await self.notifier.send_signal(signal)
                        sent += 1

                await self.db.mark_raw_event(event_id, "done")
                EVENTS_PROCESSED.labels(chain=chain, outcome="done").inc()
                elapsed = seconds_since(event.get("received_at"))
                if elapsed is not None:
                    PIPELINE_DURATION.labels(chain=chain).observe(elapsed)
                logger.info(f"Done: {len(trades)} trades, {sent} signals queued")

        except asyncio.CancelledError:
            raise  # propagate cancellation immediately
        except Exception as e:
            logger.error(f"Error processing event: {type(e).__name__}: {e}", exc_info=True)
            EVENTS_PROCESSED.labels(chain=chain, outcome="error").inc()
            await self.db.mark_raw_event(event_id, "error", str(e))

    async def _worker_loop(self):
        """Main worker loop - continuously process pending events"""
        try:
            while self.running:
                try:
                    # Claim up to 10 pending events
                    events = await self.db.claim_pending_raw_events(limit=10, worker_id=self.worker_id)

                    if not events:
                        # No events to process, sleep a bit
                        await asyncio.sleep(1)
                        continue

                    for event in events:
                        event_id = event["id"]
                        with log_context(tx_hash=event.get("tx_hash"), event_id=str(event_id)):
                            await self._process_event(event)

                except asyncio.CancelledError:
                    raise  # propagate cancellation immediately
                except Exception as e:
                    logger.error(f"Worker loop error: {e}")
                    await asyncio.sleep(5)
        except asyncio.CancelledError:
            logger.info("Worker loop cancelled cleanly")


async def create_worker(db: Database, labels: Optional[Dict[str, str]] = None, notifier=None,
                        aggregator=None) -> WebhookWorker:
    """Factory function to create and start a worker"""
    worker = WebhookWorker(db, labels, notifier, aggregator)
    await worker.start()
    return worker

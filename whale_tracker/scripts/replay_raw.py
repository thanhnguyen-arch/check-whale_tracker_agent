#!/usr/bin/env python3
"""Replay raw events through the pipeline (e.g., after fixing a bug)"""
import sys
import asyncio
import json
import logging
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent.parent))

from whale_tracker.db import Database
from whale_tracker.pipeline.labels import load_labels
from whale_tracker.pipeline.orchestrator import process_raw_event

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


async def replay_events(db_path: str = "whale_tracker.db", chain: str = "ethereum"):
    """Replay all pending raw events"""
    db = Database(db_path)
    await db.init()

    labels = load_labels()
    watchlist = {w["address"].lower() for w in await db.get_watchlist(chain=chain)}

    # Get pending events
    events = await db.claim_pending_raw_events(limit=100, worker_id="replay_raw")
    logger.info(f"Found {len(events)} pending events to replay")

    for event in events:
        event_id = event["id"]
        payload = json.loads(event["payload"])

        try:
            await process_raw_event(event_id, payload, chain, db, labels, watchlist)
            await db.mark_raw_event(event_id, "done")
            logger.info(f"✓ Event {event_id} replayed")
        except Exception as e:
            await db.mark_raw_event(event_id, "error", str(e))
            logger.error(f"✗ Event {event_id} failed: {e}")

    await db.dispose()


if __name__ == "__main__":
    db_path = sys.argv[1] if len(sys.argv) > 1 else "whale_tracker.db"
    chain = sys.argv[2] if len(sys.argv) > 2 else "ethereum"

    asyncio.run(replay_events(db_path, chain))

"""
Prometheus metrics and the /metrics endpoint.

Counters and histograms are updated where things happen (webhook, worker, signal engine, aggregation, notifier).
Gauges about the DB backlog are refreshed at scrape time with one cheap query.
Every metric is labelled with the chain slug so a new network shows up without code changes. Labels only ever
take values from our own configuration (never from request input), which keeps cardinality bounded.
"""
import hmac
import logging
from datetime import datetime
from typing import Optional

from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import Response
from prometheus_client import CONTENT_TYPE_LATEST, REGISTRY, Counter, Gauge, Histogram, generate_latest

from whale_tracker.core import config
from whale_tracker.db import Database, as_utc, utcnow

logger = logging.getLogger(__name__)

# Seconds from the on-chain event to a delivered notification. Buckets reach past the 15-minute aggregation hold.
NOTIFY_BUCKETS = (1, 2, 5, 10, 20, 30, 60, 120, 300, 600, 900, 1200, 1800, 3600)
PROCESSING_BUCKETS = (0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 300)

RAW_EVENTS = Gauge("whale_raw_events_status", "Webhook events in the durable queue, by status", ["status"])
OLDEST_PENDING = Gauge("whale_raw_events_oldest_pending_age_seconds",
                       "Age of the oldest PENDING event (0 when the queue is drained)")
SIGNALS_HELD = Gauge("whale_signals_held", "Signals waiting in the aggregation window")
DB_UP = Gauge("whale_db_up", "1 if the last scrape could query the database")

EVENT_TO_NOTIFY = Histogram("whale_event_to_notify_seconds",
                            "On-chain event time to notification delivered to Telegram (includes any aggregation hold)",
                            ["kind", "chain"], buckets=NOTIFY_BUCKETS)
EVENT_PROCESSING_LATENCY = Histogram(
    "whale_event_processing_latency_seconds",
    "Webhook received to Telegram delivered (includes any aggregation hold)",
    ["chain"], buckets=NOTIFY_BUCKETS)
PIPELINE_DURATION = Histogram("whale_pipeline_duration_seconds",
                              "Webhook received to pipeline finished (our compute only: no hold, no Telegram)",
                              ["chain"], buckets=PROCESSING_BUCKETS)

WEBHOOKS = Counter("whale_webhooks_received", "Webhook deliveries by outcome", ["chain", "result"])
EVENTS_PROCESSED = Counter("whale_raw_events_processed", "Queue events finished by the worker", ["chain", "outcome"])
SIGNALS = Counter("whale_signals_created", "Signals created by the engine", ["chain", "level", "side"])
CONSENSUS = Counter("whale_consensus_alerts", "Consensus alerts emitted (kind=new|upgrade)",
                    ["chain", "side", "strength", "kind"])
NOTIFICATIONS = Counter("whale_notifications", "Telegram notifications by outcome", ["kind", "outcome"])

ADD_JOBS = Counter("whale_wallet_add_jobs", "Background /add jobs finished, by outcome", ["chain", "outcome"])
ADD_JOBS_INFLIGHT = Gauge("whale_wallet_add_jobs_inflight", "/add jobs running or waiting for a slot right now")

QUEUE_STATUSES = ("pending", "processing", "error")  # always exported, 0 when empty, so alerts never see a gap


def seconds_since(moment: Optional[datetime]) -> Optional[float]:
    """Elapsed seconds since `moment` (naive values are UTC); None if unknown; never negative."""
    if moment is None:
        return None
    return max(0.0, (utcnow() - as_utc(moment)).total_seconds())


async def refresh_db_gauges(db: Database) -> None:
    try:
        stats = await db.get_queue_stats()
    except Exception as e:  # a down database must not take the metrics endpoint down with it
        logger.warning(f"Metrics: could not read queue stats: {type(e).__name__}: {e}")
        DB_UP.set(0)
        return
    for status in QUEUE_STATUSES:
        RAW_EVENTS.labels(status=status).set(stats["raw_events"].get(status, 0))
    OLDEST_PENDING.set(stats["oldest_pending_age"])
    SIGNALS_HELD.set(stats["signals_held"])
    DB_UP.set(1)


router = APIRouter()


@router.get("/metrics", include_in_schema=False)
async def metrics(request: Request) -> Response:
    token = config.METRICS_TOKEN
    if token and not hmac.compare_digest(request.headers.get("authorization", ""), f"Bearer {token}"):
        raise HTTPException(status_code=401, detail="Unauthorized")
    await refresh_db_gauges(request.app.state.db)
    return Response(generate_latest(REGISTRY), media_type=CONTENT_TYPE_LATEST)

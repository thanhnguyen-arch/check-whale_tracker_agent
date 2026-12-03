"""FastAPI application and lifespan management for Whale Tracker"""
import asyncio
import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.responses import JSONResponse

from whale_tracker.core import config
from whale_tracker.core.log_utils import setup_logging
from whale_tracker.db import Database
from whale_tracker.ingest import webhook
from whale_tracker.ingest.worker import create_worker, WebhookWorker
from whale_tracker.notify.notifier import Notifier
from whale_tracker.observability.metrics import router as metrics_router
from whale_tracker.signals.aggregation_engine import AggregationEngine
from whale_tracker.tracking.scheduler import OutcomeScheduler
from whale_tracker.pipeline.labels import load_labels
import whale_tracker.bot.telegram_bot as _telegram_bot_module
from whale_tracker.bot.telegram_bot import setup_bot
from telegram.ext import Application

setup_logging()
logger = logging.getLogger(__name__)

# Fail fast before the app object exists or any port is bound
config.validate_config()

# Shared state
db: Database = None
bot_app: Application = None
webhook_worker: WebhookWorker = None
notifier: Notifier = None
outcome_scheduler: OutcomeScheduler = None
aggregator: AggregationEngine = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    """
    FastAPI lifespan context manager.
    Starts all background tasks on startup, stops on shutdown.
    """
    global db, bot_app, webhook_worker, notifier, outcome_scheduler, aggregator

    logger.info("🚀 Starting Whale Tracker")

    try:
        # Initialize database
        db = Database(config.DATABASE_URL or config.DATABASE_PATH)
        await db.init()
        _telegram_bot_module.db = db  # inject shared instance so bot doesn't open a 2nd pool
        app.state.db = db
        logger.info(f"✓ Database initialized: {db.describe()}")

        # Setup and start Telegram bot
        bot_app = await setup_bot()
        await bot_app.initialize()
        await bot_app.start()
        await bot_app.updater.start_polling(allowed_updates=None)
        logger.info("✓ Telegram bot started (polling)")

        # Notifier sends signals through the bot
        notifier = Notifier(bot_app.bot, config.ALLOWED_CHAT_IDS)
        await notifier.start()

        # Start webhook worker (pipeline → signals → notifier)
        labels = load_labels()
        _telegram_bot_module.labels = labels
        logger.info(f"✓ Loaded {len(labels)} address labels")
        aggregator = AggregationEngine(db, emit_signal=notifier.send_signal, emit_consensus=notifier.send_consensus)
        await aggregator.start()
        webhook_worker = await create_worker(db, labels, notifier, aggregator)
        logger.info("✓ Webhook worker started")

        if config.OUTCOME_TRACKING_ENABLED:
            outcome_scheduler = OutcomeScheduler(db)
            await outcome_scheduler.start()
            logger.info("✓ Outcome scheduler started")

        logger.info("✅ All systems operational")

    except Exception as e:
        logger.error(f"Startup failed: {e}")
        raise

    # Yield control to the application
    yield

    # Cleanup on shutdown
    logger.info("🛑 Shutting down Whale Tracker")

    try:
        if webhook_worker:
            await webhook_worker.stop()
            logger.info("✓ Webhook worker stopped")

        if outcome_scheduler:
            await outcome_scheduler.stop()

        if aggregator:
            await aggregator.stop()  # held signals stay in the DB; the next start releases the expired ones

        if notifier:
            await notifier.stop()

        await _telegram_bot_module.add_jobs.cancel_all()  # unfinished /add jobs saved nothing yet; they simply stop

        if bot_app:
            await bot_app.updater.stop()
            await bot_app.stop()
            await bot_app.shutdown()
            logger.info("✓ Telegram bot stopped")

        if db:
            await db.dispose()
            logger.info("✓ Database connections closed")

        logger.info("✅ Shutdown complete")

    except Exception as e:
        logger.error(f"Shutdown error: {e}")


# Create FastAPI app
app = FastAPI(
    title="Whale Tracker",
    description="On-chain whale wallet monitoring with Telegram alerts",
    version="0.1.0",
    lifespan=lifespan
)

# Include webhook routes
app.include_router(webhook.router)
if config.METRICS_ENABLED:
    app.include_router(metrics_router)


# Health check endpoint
@app.get("/health")
async def health():
    """Health check endpoint"""
    return JSONResponse({
        "status": "ok",
        "db": "connected" if db else "not initialized",
        "bot": "running" if bot_app and bot_app.running else "not running",
        "worker": "running" if webhook_worker and webhook_worker.running else "not running"
    })


# Root endpoint
@app.get("/")
async def root():
    """Root endpoint"""
    return {
        "name": "Whale Tracker",
        "status": "running",
        "endpoints": {
            "health": "/health",
            "webhook": "/webhook/{chain}",
            "docs": "/docs",
            "redoc": "/redoc"
        }
    }


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(
        "whale_tracker.api.main:app",
        host="0.0.0.0",
        port=config.WEBHOOK_PORT,
        reload=False,
        log_level="info"
    )

"""Helpers for driving Telegram handlers in tests."""
from whale_tracker.bot import telegram_bot


async def call(handler, update, context):
    """Run a handler, then wait for any background job it started (/add answers at once and finishes later)."""
    await handler(update, context)
    await telegram_bot.add_jobs.drain()

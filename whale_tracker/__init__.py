"""Whale Tracker: on-chain whale wallet monitoring with Telegram alerts.

Layout:
    core/           shared configuration, chain registry, logging helpers, LLM wrapper
    db/             connection + pooling, ORM schema, repositories, `Database` facade
    api/            FastAPI application (`api/main.py`)
    bot/            Telegram bot (`bot/telegram_bot.py`)
    ingest/         webhook receiver and queue worker
    pipeline/       normalize -> netflow -> classify -> price -> save
    pricing/        DexScreener / historical price lookups
    signals/        signal engine, scoring, filters, aggregation (consensus)
    wallets/        FIFO accounting, PnL, scoring, history backfill
    notify/         Telegram notifier and alert dispatcher
    tracking/       outcome tracking and /report
    observability/  Prometheus metrics
    mempool/        optional mempool listener (separate process)
    dashboard/      Streamlit dashboard (separate image)
    models.py       shared dataclasses and Pydantic models
"""

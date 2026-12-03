FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PYTHONPATH=/app \
    DATABASE_PATH=/data/whale_tracker.db

WORKDIR /app

# Dependencies first so code changes don't re-install them (all pins have prebuilt wheels: no compiler needed)
COPY requirements.txt ./whale_tracker/requirements.txt
RUN pip install -r ./whale_tracker/requirements.txt

COPY . ./whale_tracker/

# Run as non-root; /data holds the SQLite file and is meant to be a volume
RUN useradd --create-home --uid 10001 app && mkdir -p /data && chown app:app /data
USER app

EXPOSE 8000

HEALTHCHECK --interval=30s --timeout=5s --start-period=30s --retries=3 \
    CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8000/health', timeout=4)"

# Exactly ONE process: the webhook worker queue, SQLite and Telegram polling (whale_tracker/bot/telegram_bot.py)
# all live in-process, so never add --workers and never run two containers against the same /data.
CMD ["uvicorn", "whale_tracker.api.main:app", "--host", "0.0.0.0", "--port", "8000"]

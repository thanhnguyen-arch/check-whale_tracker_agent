#!/usr/bin/env bash
# Start the backend (FastAPI + webhooks + Telegram bot + workers) on http://127.0.0.1:${WEBHOOK_PORT:-8000}.
# Reads whale_tracker/.env. Uses whale_tracker/venv if present.
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
cd "$HERE/.."                                   # the package parent: `whale_tracker.*` must be importable
PY="$HERE/venv/bin/python"
[ -x "$PY" ] || PY="python3"
exec "$PY" -m uvicorn whale_tracker.api.main:app --host "${BIND_HOST:-127.0.0.1}" --port "${WEBHOOK_PORT:-8000}"

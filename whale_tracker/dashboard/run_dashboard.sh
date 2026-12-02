#!/usr/bin/env bash
# Start the internal dashboard on http://127.0.0.1:8501 (localhost only, no login).
#
#   dashboard/run_dashboard.sh                 # first run creates dashboard/.venv and installs what it needs
#   DASHBOARD_PORT=8600 dashboard/run_dashboard.sh
#
# Environment (all optional; defaults read the same .env as the app):
#   DASHBOARD_DATABASE_URL   database to read (default: DATABASE_URL / DATABASE_PATH from .env)
#   DASHBOARD_METRICS_URL    the app's /metrics endpoint (default http://127.0.0.1:8000/metrics)
#   METRICS_TOKEN            bearer token, if the app requires one
set -euo pipefail
cd "$(dirname "$0")"

VENV=".venv"
if [ ! -x "$VENV/bin/streamlit" ]; then
    echo "Creating dashboard/.venv (one time)..."
    python3 -m venv "$VENV"
    "$VENV/bin/pip" install --quiet --upgrade pip
    "$VENV/bin/pip" install --quiet -r requirements.txt
fi

exec "$VENV/bin/streamlit" run app.py \
    --server.address 127.0.0.1 \
    --server.port "${DASHBOARD_PORT:-8501}" \
    --server.headless true \
    --browser.gatherUsageStats false

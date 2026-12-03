#!/usr/bin/env bash
# Read-only readiness check (config, Telegram, Alchemy, database). Never prints secrets.
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
cd "$HERE/.."
PY="$HERE/venv/bin/python"
[ -x "$PY" ] || PY="python3"
exec "$PY" -m whale_tracker.scripts.preflight "$@"

import os
import sys
import tempfile
from pathlib import Path
from unittest.mock import AsyncMock

import pytest

_PACKAGE_PARENT = str(Path(__file__).resolve().parent.parent.parent)
if _PACKAGE_PARENT not in sys.path:
    sys.path.insert(0, _PACKAGE_PARENT)


@pytest.fixture(autouse=True)
def no_real_network(monkeypatch):
    """Every test starts with DexScreener/Alchemy lookups failing fast; tests opt in with their own mocks."""
    import whale_tracker.pipeline.tx_lookup as tx_lookup
    import whale_tracker.pricing.dexscreener as dex
    import whale_tracker.pricing.historical as historical
    import whale_tracker.wallets.historical_ingestion as ingestion

    boom = AsyncMock(side_effect=RuntimeError("network disabled in tests"))
    monkeypatch.setattr(tx_lookup, "_post_json", boom)
    monkeypatch.setattr(dex, "_http_get_json", AsyncMock(side_effect=RuntimeError("network disabled in tests")))
    monkeypatch.setattr(historical, "_http_get_json", AsyncMock(side_effect=RuntimeError("network disabled in tests")))
    monkeypatch.setattr(ingestion, "_http_get_json", AsyncMock(side_effect=RuntimeError("network disabled in tests")))
    monkeypatch.setattr(tx_lookup.config, "ALCHEMY_API_KEY", "test-key")
    import whale_tracker.pipeline.token_meta as token_meta
    from whale_tracker.bot import telegram_bot

    from whale_tracker.core import config

    monkeypatch.setattr(config, "DATABASE_URL", "")  # never let a developer's real .env leak into tests
    monkeypatch.setattr(telegram_bot, "add_jobs", telegram_bot.AddJobs())  # no /add job leaks between tests
    tx_lookup._CACHE.clear()
    token_meta._CACHE.clear()  # process-global; a token cached by one test must not leak into the next
    dex._CACHE.clear()


@pytest.fixture(scope="module")
def pg_url():
    url = os.environ.get("TEST_DATABASE_URL")
    if url:
        if ("supabase" in url) and os.environ.get("TEST_DATABASE_ALLOW_REMOTE") != "1":
            pytest.skip("refusing to run destructive tests against a hosted Supabase database")
        yield url
        return
    try:
        import pixeltable_pgserver
    except ImportError:
        pytest.skip("no PostgreSQL available: pip install pixeltable-pgserver, or set TEST_DATABASE_URL")
    tmp = tempfile.mkdtemp()
    server = pixeltable_pgserver.get_server(tmp, cleanup_mode="stop")
    yield server.get_uri()
    server.cleanup()



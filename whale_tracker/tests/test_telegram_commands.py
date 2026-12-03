import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from whale_tracker.core import config
from whale_tracker.bot import telegram_bot
from whale_tracker.tests.botutil import call
from whale_tracker.tests.dbutil import make_db
from whale_tracker.db import Database

ADDR = "0x" + "A" * 40


def _update():
    return SimpleNamespace(
        effective_user=SimpleNamespace(id=1),
        message=SimpleNamespace(reply_text=AsyncMock()),
    )


def _run(coro):
    return asyncio.run(coro)


EVAL = {"score": 63.4, "excluded": None,
        "metrics": {"num_trades": 12, "win_rate": 0.58, "profit_factor": 2.0, "drawdown": 0.1}}


def _setup(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "ALLOWED_CHAT_IDS", [1])
    monkeypatch.setattr(config, "WEBHOOKS", {"ethereum": {"id": "wh", "signing_key": "k"}})
    monkeypatch.setattr(telegram_bot, "db", make_db(tmp_path / "t.db"))


def test_add_remove_mute_flow(tmp_path, monkeypatch):
    _setup(tmp_path, monkeypatch)
    sync = AsyncMock(return_value=True)
    with patch.object(telegram_bot, "sync_webhook_addresses", sync), \
            patch.object(telegram_bot, "score_wallet_address", AsyncMock(return_value=EVAL)):
        u = _update()
        _run(call(telegram_bot.add_handle, u, SimpleNamespace(args=[ADDR])))
        sync.assert_awaited_once_with("ethereum", add=[ADDR.lower()], remove=[])
        assert _run(telegram_bot.db.get_wallet(ADDR, "ethereum"))["status"] == "active"

        _run(telegram_bot.mute_handle(_update(), SimpleNamespace(args=[ADDR])))
        assert _run(telegram_bot.db.get_wallet(ADDR, "ethereum"))["status"] == "muted"
        assert sync.await_count == 1  # mute is local

        _run(call(telegram_bot.add_handle, _update(), SimpleNamespace(args=[ADDR])))  # unmute
        assert _run(telegram_bot.db.get_wallet(ADDR, "ethereum"))["status"] == "active"
        assert sync.await_count == 1

        _run(telegram_bot.remove_handle(_update(), SimpleNamespace(args=[ADDR])))
        sync.assert_awaited_with("ethereum", add=[], remove=[ADDR.lower()])
        assert _run(telegram_bot.db.get_wallet(ADDR, "ethereum"))["status"] == "inactive"

        _run(call(telegram_bot.add_handle, _update(), SimpleNamespace(args=[ADDR])))  # re-add after remove
        assert _run(telegram_bot.db.get_wallet(ADDR, "ethereum"))["status"] == "active"


def test_add_rejects_bad_input_and_sync_failure(tmp_path, monkeypatch):
    _setup(tmp_path, monkeypatch)
    with patch.object(telegram_bot, "sync_webhook_addresses", AsyncMock(return_value=False)), \
            patch.object(telegram_bot, "score_wallet_address", AsyncMock(return_value=EVAL)):
        _run(call(telegram_bot.add_handle, _update(), SimpleNamespace(args=["nope"])))
        _run(call(telegram_bot.add_handle, _update(), SimpleNamespace(args=[ADDR, "solana"])))
        _run(call(telegram_bot.add_handle, _update(), SimpleNamespace(args=[ADDR])))
    assert _run(telegram_bot.db.get_wallet(ADDR, "ethereum")) is None  # Alchemy failure -> not stored


def test_unauthorized(tmp_path, monkeypatch):
    _setup(tmp_path, monkeypatch)
    monkeypatch.setattr(config, "ALLOWED_CHAT_IDS", [999])
    _run(call(telegram_bot.add_handle, _update(), SimpleNamespace(args=[ADDR])))
    assert _run(telegram_bot.db.get_wallet(ADDR, "ethereum")) is None

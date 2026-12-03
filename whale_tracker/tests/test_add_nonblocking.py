import asyncio
import gc
import logging
import time
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest

from whale_tracker.core import config
from whale_tracker.bot import telegram_bot
from whale_tracker.core.chains import wrapped_native
from whale_tracker.observability.metrics import ADD_JOBS, ADD_JOBS_INFLIGHT
from prometheus_client import REGISTRY
from whale_tracker.bot.telegram_bot import AddJobs
from whale_tracker.tests.dbutil import make_db, q, q1
from whale_tracker.wallets.historical_ingestion import ExplorerAuthError, ExplorerNotConfigured, ExplorerUnsupportedChain

ADDR = "0x" + "a" * 40
ADDR2 = "0x" + "b" * 40
ADDR3 = "0x" + "c" * 40
USDC = "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48"
WETH = wrapped_native("ethereum")
EVAL = {"score": 71.5, "excluded": None,
        "metrics": {"num_trades": 12, "win_rate": 0.5, "profit_factor": 2.0, "drawdown": 0.1},
        "ingestion": {"trades_saved": 7, "days": 180, "opening_balances": [], "truncated": False, "balance_mismatches": []}}


def run(coro):
    return asyncio.run(coro)


def val(name, **labels):
    return REGISTRY.get_sample_value(name, labels) or 0.0


def new_update():
    return SimpleNamespace(effective_user=SimpleNamespace(id=1), message=SimpleNamespace(reply_text=AsyncMock()))


def sent(update):
    return [c.args[0] for c in update.message.reply_text.await_args_list]


def ctx(*args):
    return SimpleNamespace(args=list(args))


@pytest.fixture
def env(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "ALLOWED_CHAT_IDS", [1])
    monkeypatch.setattr(config, "WEBHOOKS", {c: {"id": "w", "signing_key": "k"} for c in ("ethereum", "arbitrum", "bsc")})
    monkeypatch.setattr(telegram_bot, "db", make_db(tmp_path / "t.db"))
    sync = AsyncMock(return_value=True)
    with patch.object(telegram_bot, "sync_webhook_addresses", sync):
        yield SimpleNamespace(db=telegram_bot.db, sync=sync)


def gated_score(gate, result=EVAL, log=None, running=None):
    """A stand-in for score_wallet_address that blocks until the test opens the gate."""
    async def score(db, chain, address, labels, **kw):
        if log is not None:
            log.append((address, kw))
        if running is not None:
            running["now"] += 1
            running["max"] = max(running["max"], running["now"])
        try:
            await gate.wait()
        finally:
            if running is not None:
                running["now"] -= 1
        return result
    return score


# ============================ the requirement: the main flow answers immediately ============================

def test_add_returns_in_under_a_second_while_the_sync_takes_much_longer(env):
    async def slow_score(db, chain, address, labels, **kw):
        await asyncio.sleep(3)                                  # backfilling months of history
        return EVAL

    async def scenario():
        u = new_update()
        with patch.object(telegram_bot, "score_wallet_address", slow_score):
            started = time.perf_counter()
            await telegram_bot.add_handle(u, ctx(ADDR, "ethereum"))
            handler_time = time.perf_counter() - started

            assert handler_time < 1.0, f"/add blocked the bot for {handler_time:.2f}s"
            assert telegram_bot.add_jobs.inflight(("ethereum", ADDR))      # the work is still going on in the background
            assert len(sent(u)) == 1 and "Đã nhận yêu cầu theo dõi ví" in sent(u)[0]
            assert await env.db.get_wallet(ADDR, "ethereum") is None       # nothing saved until the sync succeeds

            other = new_update()                                           # the bot answers other commands meanwhile
            started = time.perf_counter()
            await telegram_bot.status_handle(other, ctx())
            assert time.perf_counter() - started < 1.0 and sent(other)

            await telegram_bot.add_jobs.drain()
        return u, handler_time

    u, handler_time = run(scenario())
    assert len(sent(u)) == 2 and "Hoàn tất nạp dữ liệu ví" in sent(u)[1]
    assert handler_time < 1.0


def test_the_acknowledgement_names_the_wallet_and_the_network_and_warns_it_takes_a_while(env):
    async def scenario():
        gate = asyncio.Event()
        u = new_update()
        with patch.object(telegram_bot, "score_wallet_address", gated_score(gate)):
            await telegram_bot.add_handle(u, ctx(ADDR, "arbitrum"))
            gate.set()
            await telegram_bot.add_jobs.drain()
        return u

    first = sent(run(scenario()))[0]
    assert first.startswith("[ARB]") and "0xaaaa…aaaa" in first
    assert "Đã nhận yêu cầu theo dõi ví" in first and "có thể mất vài phút" in first


def test_the_second_message_reports_score_cost_basis_and_live_tracking(env):
    run(env.db.save_trade("ethereum", "0x" + "1" * 64, ADDR, "swap", USDC, WETH, str(10_000 * 10**6), str(5 * 10**18),
                          1.0, 10_000.0, "stablecoin", None, "high", datetime(2026, 1, 1, tzinfo=timezone.utc)))

    async def scenario():
        u = new_update()
        with patch.object(telegram_bot, "score_wallet_address", AsyncMock(return_value=EVAL)):
            await telegram_bot.add_handle(u, ctx(ADDR, "ethereum"))
            await telegram_bot.add_jobs.drain()
        return u

    u = run(scenario())
    assert len(sent(u)) == 2
    done = sent(u)[1]
    assert done.startswith("[ETH] ✅ Hoàn tất nạp dữ liệu ví 0xaaaa…aaaa!")
    assert "Điểm số: 71.5" in done and "Cost Basis: $10,000.00" in done          # from the real FIFO result
    assert "Ví đã bắt đầu được theo dõi live" in done and "Đã nạp 7 giao dịch trong 180 ngày gần nhất" in done
    wallet = run(env.db.get_wallet(ADDR, "ethereum"))
    assert wallet["status"] == "active" and wallet["score"] == 71.5
    assert run(env.db.get_wallet_metrics(wallet["id"]))["current_cost_basis"] == pytest.approx(10_000.0)
    env.sync.assert_awaited_once_with("ethereum", add=[ADDR], remove=[])


# ============================ failures are reported, never lost, and save nothing ============================

@pytest.mark.parametrize("error,chain,fragment", [
    (ExplorerNotConfigured("x"), "ethereum", "chưa cấu hình ETHERSCAN_API_KEY"),
    (ExplorerUnsupportedChain("x"), "bsc", "EXPLORER_URL_BSC"),
    (ExplorerAuthError("x"), "arbitrum", "từ chối API key"),
    (RuntimeError("boom"), "ethereum", "Không đánh giá được"),
])
def test_each_failure_sends_a_clear_second_message_and_the_ack_always_comes_first(env, error, chain, fragment):
    async def scenario():
        u = new_update()
        with patch.object(telegram_bot, "score_wallet_address", AsyncMock(side_effect=error)):   # fails instantly
            await telegram_bot.add_handle(u, ctx(ADDR, chain))
            await telegram_bot.add_jobs.drain()
        return u

    u = run(scenario())
    messages = sent(u)
    assert len(messages) == 2 and "Đã nhận yêu cầu" in messages[0]          # an instant failure can't overtake the ack
    assert fragment in messages[1] and "chưa được thêm" in messages[1]
    assert run(env.db.get_wallet(ADDR, chain)) is None and env.sync.await_count == 0


def test_a_timeout_is_reported_and_saves_nothing(env, monkeypatch):
    monkeypatch.setattr(telegram_bot, "EVALUATION_TIMEOUT_SECONDS", 0.05)

    async def never_finishes(db, chain, address, labels, **kw):
        await asyncio.sleep(30)

    async def scenario():
        u = new_update()
        before = val("whale_wallet_add_jobs_total", chain="ethereum", outcome="timeout")
        with patch.object(telegram_bot, "score_wallet_address", never_finishes):
            await telegram_bot.add_handle(u, ctx(ADDR, "ethereum"))
            await telegram_bot.add_jobs.drain()
        return u, val("whale_wallet_add_jobs_total", chain="ethereum", outcome="timeout") - before

    u, counted = run(scenario())
    assert "quá thời gian chờ" in sent(u)[1] and run(env.db.get_wallet(ADDR, "ethereum")) is None
    assert counted == 1


def test_a_failed_webhook_subscription_is_reported_and_the_wallet_is_not_saved(env):
    env.sync.return_value = False

    async def scenario():
        u = new_update()
        with patch.object(telegram_bot, "score_wallet_address", AsyncMock(return_value=EVAL)):
            await telegram_bot.add_handle(u, ctx(ADDR, "ethereum"))
            await telegram_bot.add_jobs.drain()
        return u

    u = run(scenario())
    assert "không đăng ký được địa chỉ trên Alchemy" in sent(u)[1]
    assert run(env.db.get_wallet(ADDR, "ethereum")) is None


def test_an_unexpected_crash_in_the_job_is_logged_and_reported_not_swallowed(env, caplog):
    async def scenario():
        u = new_update()
        with patch.object(telegram_bot, "score_wallet_address", AsyncMock(return_value=EVAL)), \
                patch.object(env.db, "add_wallet", AsyncMock(side_effect=RuntimeError("db exploded"))):
            await telegram_bot.add_handle(u, ctx(ADDR, "ethereum"))
            await telegram_bot.add_jobs.drain()
        return u

    with caplog.at_level(logging.ERROR):
        u = run(scenario())
    assert "Lỗi không mong đợi" in sent(u)[1] and "db exploded" in caplog.text


def test_failing_to_deliver_the_result_does_not_crash_anything(env, caplog):
    async def scenario():
        u = new_update()
        u.message.reply_text = AsyncMock(side_effect=[None, RuntimeError("chat gone")])   # ack ok, result fails
        with patch.object(telegram_bot, "score_wallet_address", AsyncMock(return_value=EVAL)):
            await telegram_bot.add_handle(u, ctx(ADDR, "ethereum"))
            await telegram_bot.add_jobs.drain()
        return u

    with caplog.at_level(logging.ERROR):
        run(scenario())
    assert "could not deliver the result" in caplog.text
    assert run(env.db.get_wallet(ADDR, "ethereum"))["status"] == "active"        # the wallet itself was still saved


# ============================ concurrency ============================

def test_a_duplicate_request_while_one_is_running_starts_no_second_job(env):
    async def scenario():
        gate, calls = asyncio.Event(), []
        first, second, third = new_update(), new_update(), new_update()
        with patch.object(telegram_bot, "score_wallet_address", gated_score(gate, log=calls)):
            await telegram_bot.add_handle(first, ctx(ADDR, "ethereum"))
            await telegram_bot.add_handle(second, ctx(ADDR, "ethereum"))      # same wallet, same chain, still running
            await telegram_bot.add_handle(third, ctx(ADDR, "arbitrum"))       # same address, OTHER chain: independent
            gate.set()
            await telegram_bot.add_jobs.drain()
        return first, second, third, calls

    first, second, third, calls = run(scenario())
    assert "đang được đồng bộ" in sent(second)[0] and len(sent(second)) == 1
    assert len(calls) == 2 and {c[0] for c in calls} == {ADDR}
    assert len(sent(first)) == 2 and len(sent(third)) == 2
    assert q(env.db, "SELECT chain FROM wallets ORDER BY chain") == [("arbitrum",), ("ethereum",)]


def test_jobs_beyond_the_concurrency_cap_wait_for_a_slot_but_every_request_is_acknowledged_at_once(env, monkeypatch):
    monkeypatch.setattr(telegram_bot, "add_jobs", AddJobs(concurrency=2))

    async def scenario():
        gate, running = asyncio.Event(), {"now": 0, "max": 0}
        updates = [new_update() for _ in range(3)]
        with patch.object(telegram_bot, "score_wallet_address", gated_score(gate, running=running)):
            started = time.perf_counter()
            for u, address in zip(updates, (ADDR, ADDR2, ADDR3)):
                await telegram_bot.add_handle(u, ctx(address, "ethereum"))
            assert time.perf_counter() - started < 1.0
            assert all(len(sent(u)) == 1 for u in updates)                 # all three acknowledged immediately
            await asyncio.sleep(0.05)
            assert running["now"] == 2                                      # but only two are working
            gate.set()
            await telegram_bot.add_jobs.drain()
        return updates, running

    updates, running = run(scenario())
    assert running["max"] == 2 and all(len(sent(u)) == 2 for u in updates)   # the third ran once a slot freed up
    assert q1(env.db, "SELECT COUNT(*) FROM wallets")[0] == 3


def test_all_jobs_share_one_explorer_client_because_the_rate_limit_is_per_api_key(env):
    async def scenario():
        gate, calls = asyncio.Event(), []
        with patch.object(telegram_bot, "score_wallet_address", gated_score(gate, log=calls)):
            for address in (ADDR, ADDR2):
                await telegram_bot.add_handle(new_update(), ctx(address, "ethereum"))
            gate.set()
            await telegram_bot.add_jobs.drain()
        return calls

    calls = run(scenario())
    clients = [kw["client"] for _, kw in calls]
    assert len(clients) == 2 and clients[0] is clients[1] is telegram_bot.add_jobs.explorer()


def test_a_running_job_survives_garbage_collection(env):
    async def scenario():
        gate = asyncio.Event()
        u = new_update()
        with patch.object(telegram_bot, "score_wallet_address", gated_score(gate)):
            await telegram_bot.add_handle(u, ctx(ADDR, "ethereum"))
            gc.collect()                    # a fire-and-forget task nobody references would be collected here
            await asyncio.sleep(0.01)
            gc.collect()
            gate.set()
            await telegram_bot.add_jobs.drain()
        return u

    assert "Hoàn tất" in sent(run(scenario()))[1]


# ============================ shutdown and metrics ============================

def test_shutdown_cancels_running_jobs_without_saving_a_half_added_wallet(env):
    async def scenario():
        gate = asyncio.Event()                                              # never opened
        u = new_update()
        before = val("whale_wallet_add_jobs_total", chain="ethereum", outcome="cancelled")
        inflight_before = val("whale_wallet_add_jobs_inflight")
        with patch.object(telegram_bot, "score_wallet_address", gated_score(gate)):
            await telegram_bot.add_handle(u, ctx(ADDR, "ethereum"))
            await asyncio.sleep(0.02)
            assert telegram_bot.add_jobs.inflight(("ethereum", ADDR))
            await telegram_bot.add_jobs.cancel_all()
        return u, val("whale_wallet_add_jobs_total", chain="ethereum", outcome="cancelled") - before, \
            val("whale_wallet_add_jobs_inflight") - inflight_before

    u, cancelled, inflight_delta = run(scenario())
    assert not telegram_bot.add_jobs.inflight(("ethereum", ADDR)) and len(sent(u)) == 1
    assert run(env.db.get_wallet(ADDR, "ethereum")) is None and env.sync.await_count == 0
    assert cancelled == 1 and inflight_delta == 0                            # the in-flight gauge returns to where it was


def test_job_outcomes_and_the_inflight_gauge_are_exported(env):
    async def scenario():
        gate = asyncio.Event()
        ok_before = val("whale_wallet_add_jobs_total", chain="ethereum", outcome="success")
        err_before = val("whale_wallet_add_jobs_total", chain="ethereum", outcome="error")
        base = val("whale_wallet_add_jobs_inflight")
        with patch.object(telegram_bot, "score_wallet_address", gated_score(gate)):
            await telegram_bot.add_handle(new_update(), ctx(ADDR, "ethereum"))
            await asyncio.sleep(0.02)
            running = val("whale_wallet_add_jobs_inflight") - base
            gate.set()
            await telegram_bot.add_jobs.drain()
        with patch.object(telegram_bot, "score_wallet_address", AsyncMock(side_effect=ExplorerAuthError("x"))):
            await telegram_bot.add_handle(new_update(), ctx(ADDR2, "ethereum"))
            await telegram_bot.add_jobs.drain()
        return (val("whale_wallet_add_jobs_total", chain="ethereum", outcome="success") - ok_before,
                val("whale_wallet_add_jobs_total", chain="ethereum", outcome="error") - err_before,
                running, val("whale_wallet_add_jobs_inflight") - base)

    assert run(scenario()) == (1, 1, 1, 0)


# ============================ the quick paths stay quick and synchronous ============================

def test_unmuting_is_instant_and_starts_no_job(env):
    run(env.db.add_wallet(ADDR, "ethereum"))
    run(env.db.set_wallet_status(ADDR, "ethereum", "muted"))
    u = new_update()
    run(telegram_bot.add_handle(u, ctx(ADDR, "ethereum")))
    assert "Unmuted" in sent(u)[0] and len(sent(u)) == 1
    assert run(env.db.get_wallet(ADDR, "ethereum"))["status"] == "active" and env.sync.await_count == 0


def test_bad_input_is_rejected_synchronously_without_a_job(env):
    async def scenario():
        us = [new_update() for _ in range(3)]
        await telegram_bot.add_handle(us[0], ctx("nope"))
        await telegram_bot.add_handle(us[1], ctx(ADDR, "solana"))
        await telegram_bot.add_handle(us[2], ctx())
        return us, telegram_bot.add_jobs.inflight(("ethereum", ADDR))

    us, running = run(scenario())
    assert not running and all(len(sent(u)) == 1 for u in us)
    assert "Invalid address" in sent(us[0])[0] and "Unsupported chain" in sent(us[1])[0] and "Usage" in sent(us[2])[0]

import asyncio
import logging
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from unittest.mock import AsyncMock, patch

import httpx
import pytest

import whale_tracker.pricing.historical as historical
from whale_tracker.core.chains import wrapped_native
from whale_tracker.db import Database
from whale_tracker.pricing.historical import HistoricalPriceProvider
from whale_tracker.tests.dbutil import make_db, q, q1
from whale_tracker.wallets.pnl_service import build_ledgers, fill_missing_prices, update_wallet_pnl

D = Decimal
ADDR = "0x" + "a" * 40
WETH = wrapped_native("ethereum")
ARB_WETH = wrapped_native("arbitrum")
USDC = "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48"
ARB_USDC = "0xaf88d065e77c8cc2239327c5edb3a432268e5831"
ODD = "0x" + "d" * 40            # not in the registry: decimals only known from stored transfers
T0 = datetime(2026, 1, 1, tzinfo=timezone.utc)


def run(coro):
    return asyncio.run(coro)


def at(minute):
    return T0 + timedelta(minutes=minute)


async def trade(db, n, minute, chain, kind, token_in, token_out, amount_in, amount_out, value, source="stablecoin"):
    return await db.save_trade(chain, f"0x{n:064x}", ADDR, kind, token_in, token_out, str(amount_in), str(amount_out),
                               None if value is None else 1.0, value, source, None, "high", at(minute))


async def wallet(db, chain="ethereum"):
    return await db.add_wallet(ADDR, chain)


async def seed_basic(db, chain="ethereum", weth=WETH, usdc=USDC):
    """Buy 5 WETH for $10,000 (so $2,000 each), then sell 2 WETH for $5,000 ($2,500 each)."""
    await trade(db, 1, 0, chain, "swap", usdc, weth, 10_000 * 10**6, 5 * 10**18, 10_000)
    await trade(db, 2, 10, chain, "swap", weth, usdc, 2 * 10**18, 5_000 * 10**6, 5_000)


# ============================ database -> FIFO -> wallet_metrics ============================

def test_trades_flow_through_fifo_into_wallet_metrics(tmp_path):
    db = make_db(tmp_path / "t.db")
    wid = run(wallet(db))
    run(seed_basic(db))

    result = run(update_wallet_pnl(db, wid, "ethereum"))

    assert result["total_realized_pnl"] == pytest.approx(1000.0)            # 2 * (2500 - 2000)
    assert result["current_cost_basis"] == pytest.approx(6000.0)            # 3 WETH still held at $2,000
    assert result["is_estimated_cost"] is False and result["oversold_tokens"] == 0
    assert result["tokens_tracked"] == 1 and result["trades_used"] == 2     # USDC is the numeraire, not a position
    assert result["tokens"][WETH]["remaining_amount"] == 3.0

    saved = run(db.get_wallet_metrics(wid))
    assert saved["total_realized_pnl"] == pytest.approx(1000.0) and saved["current_cost_basis"] == pytest.approx(6000.0)
    assert saved["chain"] == "ethereum" and saved["computed_at"] is not None


def test_recalculating_overwrites_the_single_row_instead_of_adding_one(tmp_path):
    db = make_db(tmp_path / "t.db")
    wid = run(wallet(db))
    run(seed_basic(db))
    run(update_wallet_pnl(db, wid, "ethereum"))
    run(update_wallet_pnl(db, wid, "ethereum"))
    assert q1(db, "SELECT COUNT(*) FROM wallet_metrics")[0] == 1

    run(trade(db, 3, 20, "ethereum", "swap", WETH, USDC, 10**18, 3_000 * 10**6, 3_000))       # sell 1 more at $3,000
    result = run(update_wallet_pnl(db, wid, "ethereum"))
    assert q1(db, "SELECT COUNT(*) FROM wallet_metrics")[0] == 1
    assert result["total_realized_pnl"] == pytest.approx(2000.0) and result["current_cost_basis"] == pytest.approx(4000.0)
    assert q1(db, "SELECT total_realized_pnl, current_cost_basis FROM wallet_metrics") == (pytest.approx(2000.0), pytest.approx(4000.0))


def test_each_chain_is_its_own_ledger_for_the_same_address(tmp_path):
    db = make_db(tmp_path / "t.db")
    eth, arb = run(wallet(db, "ethereum")), run(wallet(db, "arbitrum"))
    run(seed_basic(db))                                                          # ethereum: +$1,000 realized
    run(trade(db, 10, 0, "arbitrum", "swap", ARB_USDC, ARB_WETH, 4_000 * 10**6, 2 * 10**18, 4_000))
    run(trade(db, 11, 5, "arbitrum", "swap", ARB_WETH, ARB_USDC, 2 * 10**18, 3_000 * 10**6, 3_000))   # arbitrum: -$1,000

    assert run(update_wallet_pnl(db, eth, "ethereum"))["total_realized_pnl"] == pytest.approx(1000.0)
    assert run(update_wallet_pnl(db, arb, "arbitrum"))["total_realized_pnl"] == pytest.approx(-1000.0)
    assert q(db, "SELECT chain, total_realized_pnl FROM wallet_metrics ORDER BY wallet_id") == [("ethereum", pytest.approx(1000.0)), ("arbitrum", pytest.approx(-1000.0))]


def test_a_wallet_id_must_match_the_chain_and_exist(tmp_path):
    db = make_db(tmp_path / "t.db")
    eth = run(wallet(db, "ethereum"))
    with pytest.raises(ValueError, match="tracked on ethereum, not on arbitrum"):
        run(update_wallet_pnl(db, eth, "arbitrum"))
    with pytest.raises(ValueError, match="does not exist"):
        run(update_wallet_pnl(db, 999, "ethereum"))
    assert q1(db, "SELECT COUNT(*) FROM wallet_metrics")[0] == 0


def test_a_wallet_with_no_trades_or_only_stablecoins_gets_a_clean_zero_row(tmp_path):
    db = make_db(tmp_path / "t.db")
    wid = run(wallet(db))
    assert run(update_wallet_pnl(db, wid, "ethereum"))["trades_used"] == 0
    run(trade(db, 1, 0, "ethereum", "deposit", "", USDC, 0, 500 * 10**6, 500))
    result = run(update_wallet_pnl(db, wid, "ethereum"))
    assert result["tokens_tracked"] == 0 and result["total_realized_pnl"] == 0 and result["current_cost_basis"] == 0


def test_overselling_in_stored_history_is_capped_and_reported(tmp_path, caplog):
    """A sell with no recorded buy (e.g. we started tracking after the wallet bought)."""
    db = make_db(tmp_path / "t.db")
    wid = run(wallet(db))
    run(trade(db, 1, 0, "ethereum", "swap", USDC, WETH, 1_000 * 10**6, 1 * 10**18, 1_000))     # holds 1 WETH
    run(trade(db, 2, 5, "ethereum", "swap", WETH, USDC, 3 * 10**18, 6_000 * 10**6, 6_000))     # sells 3
    with caplog.at_level(logging.WARNING):
        result = run(update_wallet_pnl(db, wid, "ethereum"))
    assert result["oversold_tokens"] == 1 and result["tokens"][WETH]["oversold_amount"] == 2.0
    assert result["tokens"][WETH]["remaining_amount"] == 0.0 and result["current_cost_basis"] == 0.0
    assert "Overselling" in caplog.text
    assert q1(db, "SELECT oversold_tokens FROM wallet_metrics")[0] == 1


# ============================ transfers and missing data ============================

def test_a_deposit_is_a_transfer_in_with_an_estimated_cost(tmp_path):
    db = make_db(tmp_path / "t.db")
    wid = run(wallet(db))
    run(db.save_transfers([("ethereum", "0x" + "1" * 64, 1, "0xcex", ADDR, ODD, str(10 * 10**18), 18, at(0))]))
    run(trade(db, 1, 0, "ethereum", "deposit", "", ODD, 0, 10 * 10**18, 20, "dexscreener"))        # arrives worth $20
    run(trade(db, 2, 30, "ethereum", "swap", ODD, USDC, 10 * 10**18, 50 * 10**6, 50, "stablecoin"))  # sold for $50
    result = run(update_wallet_pnl(db, wid, "ethereum"))
    assert result["is_estimated_cost"] is True                       # the $2/token is a market estimate, not a price paid
    assert result["total_realized_pnl"] == pytest.approx(30.0)


def test_legs_with_unknown_decimals_are_skipped_not_guessed(tmp_path, caplog):
    db = make_db(tmp_path / "t.db")
    wid = run(wallet(db))
    run(trade(db, 1, 0, "ethereum", "swap", USDC, ODD, 100 * 10**6, 10**20, 100))               # ODD: no transfer on record
    with caplog.at_level(logging.WARNING):
        result = run(update_wallet_pnl(db, wid, "ethereum"))
    assert result["skipped_legs"] == 1 and result["tokens_tracked"] == 0
    assert "No decimals known" in caplog.text


def test_decimals_learned_from_stored_transfers_are_used(tmp_path):
    db = make_db(tmp_path / "t.db")
    run(db.save_transfers([("ethereum", "0x" + "1" * 64, 1, "0xa", "0xb", ODD, "5", 6, at(0))]))
    assert run(db.get_token_decimals("ethereum", [ODD, "0xmissing"])) == {ODD: 6}
    assert run(db.get_token_decimals("arbitrum", [ODD])) == {}        # decimals are per chain too
    ledgers, skipped = build_ledgers(
        [{"value_usd": 12.0, "timestamp": at(0), "token_in": USDC, "token_out": ODD, "amount_in": "12000000", "amount_out": "6000000"}],
        "ethereum", {ODD: 6})
    assert skipped == 0 and ledgers[ODD][0]["amount"] == D(6) and ledgers[ODD][0]["price"] == D(2)


def test_an_unpriced_swap_leaves_the_buy_without_a_price_and_flagged(tmp_path):
    db = make_db(tmp_path / "t.db")
    wid = run(wallet(db))
    run(trade(db, 1, 0, "ethereum", "swap", USDC, WETH, 1_000 * 10**6, 10**18, None, "unknown"))
    result = run(update_wallet_pnl(db, wid, "ethereum"))
    assert result["is_estimated_cost"] is True and result["current_cost_basis"] == 0.0
    assert result["tokens"][WETH]["remaining_amount"] == 1.0


# ============================ historical price fallback ============================

def llama(chain, token, price):
    return {"coins": {f"{chain}:{token}": {"price": price, "symbol": "X", "confidence": 0.99}}}


def test_a_missing_cost_is_filled_from_the_historical_api_and_flagged(tmp_path):
    db = make_db(tmp_path / "t.db")
    wid = run(wallet(db))
    run(trade(db, 1, 0, "ethereum", "swap", USDC, WETH, 1_000 * 10**6, 2 * 10**18, None, "unknown"))
    http = AsyncMock(return_value=llama("ethereum", WETH, 1500.0))
    with patch.object(historical, "_http_get_json", http):
        result = run(update_wallet_pnl(db, wid, "ethereum", price_provider=HistoricalPriceProvider()))
    assert result["current_cost_basis"] == pytest.approx(3000.0)         # 2 WETH * $1,500 from the API
    assert result["is_estimated_cost"] is True                           # still an estimate, not an observed trade
    assert "ethereum:" + WETH in http.await_args.args[0]


def test_when_the_api_has_no_price_the_cost_is_zero_and_flagged(tmp_path):
    db = make_db(tmp_path / "t.db")
    wid = run(wallet(db))
    run(trade(db, 1, 0, "ethereum", "swap", USDC, WETH, 1_000 * 10**6, 2 * 10**18, None, "unknown"))
    with patch.object(historical, "_http_get_json", AsyncMock(return_value={"coins": {}})):
        result = run(update_wallet_pnl(db, wid, "ethereum", price_provider=HistoricalPriceProvider()))
    assert result["current_cost_basis"] == 0.0 and result["is_estimated_cost"] is True


def test_historical_lookups_are_capped():
    ledgers = {ODD: [{"timestamp": at(i * 120), "side": "transfer_in", "amount": D(1), "price": None} for i in range(5)]}
    http = AsyncMock(return_value=llama("ethereum", ODD, 2.0))
    with patch.object(historical, "_http_get_json", http):
        filled = run(fill_missing_prices(ledgers, "ethereum", HistoricalPriceProvider(), max_lookups=3))
    assert filled == 3 and [t["price"] is not None for t in ledgers[ODD]] == [True, True, True, False, False]
    assert all(t["price_estimated"] for t in ledgers[ODD][:3])


# ============================ the historical price provider ============================

def http_error(code, headers=None):
    return httpx.HTTPStatusError("e", request=httpx.Request("GET", "https://x"), response=httpx.Response(code, headers=headers or {}))


def test_provider_returns_a_decimal_and_caches_within_the_hour():
    http = AsyncMock(return_value=llama("ethereum", WETH, 2306.96))
    p = HistoricalPriceProvider()
    with patch.object(historical, "_http_get_json", http):
        first = run(p.get_price("ethereum", WETH.upper().replace("0X", "0x"), at(5)))
        again = run(p.get_price("ethereum", WETH, at(40)))               # same hour bucket
        later = run(p.get_price("ethereum", WETH, at(130)))              # a different hour
    assert first == again == later == D("2306.96") and isinstance(first, Decimal)
    assert http.await_count == 2


def test_provider_prices_the_native_coin_through_its_wrapped_token_and_accepts_unix_timestamps():
    http = AsyncMock(return_value=llama("bsc", wrapped_native("bsc"), 700))
    with patch.object(historical, "_http_get_json", http):
        assert run(HistoricalPriceProvider().get_price("bsc", "NATIVE", 1704110400)) == D(700)
    assert "/1704110400/bsc:" + wrapped_native("bsc") in http.await_args.args[0]


def test_provider_misses_are_none_and_not_hammered():
    http = AsyncMock(return_value={"coins": {}})
    p = HistoricalPriceProvider()
    with patch.object(historical, "_http_get_json", http):
        assert run(p.get_price("ethereum", ODD, at(0))) is None
        assert run(p.get_price("ethereum", ODD, at(1))) is None
    assert http.await_count == 1


def test_provider_retries_rate_limits_with_backoff_and_never_raises():
    delays = []

    async def sleep(d):
        delays.append(d)

    http = AsyncMock(side_effect=[http_error(429), http_error(503), llama("ethereum", WETH, 5.0)])
    with patch.object(historical, "_http_get_json", http):
        assert run(HistoricalPriceProvider(sleep=sleep, base_delay=1.0).get_price("ethereum", WETH, at(0))) == D(5)
    assert delays == [1.0, 2.0]

    dead = AsyncMock(side_effect=http_error(429))
    with patch.object(historical, "_http_get_json", dead):
        assert run(HistoricalPriceProvider(sleep=sleep, max_retries=2).get_price("ethereum", ODD, at(0))) is None
    assert dead.await_count == 3

    with patch.object(historical, "_http_get_json", AsyncMock(side_effect=http_error(404))) as not_found:
        assert run(HistoricalPriceProvider(sleep=sleep).get_price("ethereum", ODD, at(500))) is None
    assert not_found.await_count == 1                                    # a 404 is not retried


@pytest.mark.parametrize("chain,token,ts", [("ethereum", "not-an-address", 1), ("ethereum", ODD, None), ("ethereum", ODD, "yesterday"),
                                            ("no-such-chain", "NATIVE", 1)])
def test_provider_ignores_unusable_requests_without_calling_out(chain, token, ts):
    http = AsyncMock()
    with patch.object(historical, "_http_get_json", http):
        assert run(HistoricalPriceProvider().get_price(chain, token, ts)) is None
    assert http.await_count == 0


def test_provider_survives_garbage_responses():
    for garbage in ({"coins": {"ethereum:" + ODD: {"price": "abc"}}}, {"coins": {"ethereum:" + ODD: {"price": -1}}}, None, []):
        with patch.object(historical, "_http_get_json", AsyncMock(return_value=garbage)):
            assert run(HistoricalPriceProvider().get_price("ethereum", ODD, at(0))) is None


# ============================ the same on real PostgreSQL (skipped when no server is available) ============================

def test_pg_wallet_metrics_upsert(pg_url):
    async def go():
        db = Database(pg_url)
        await db.init()
        for table in ("wallet_metrics", "signal_outcomes", "signals", "trades", "transfers", "wallets"):
            await db.execute(f"DELETE FROM {table}")
        wid = await db.add_wallet(ADDR, "ethereum")
        await seed_basic(db)
        first = await update_wallet_pnl(db, wid, "ethereum")
        await trade(db, 3, 20, "ethereum", "swap", WETH, USDC, 10**18, 3_000 * 10**6, 3_000)
        second = await update_wallet_pnl(db, wid, "ethereum")
        rows = await db.fetch_all("SELECT total_realized_pnl, current_cost_basis, is_estimated_cost FROM wallet_metrics")
        await db.dispose()
        return first, second, rows

    first, second, rows = run(go())
    assert first["total_realized_pnl"] == pytest.approx(1000.0) and second["total_realized_pnl"] == pytest.approx(2000.0)
    assert len(rows) == 1 and rows[0]["current_cost_basis"] == pytest.approx(4000.0) and rows[0]["is_estimated_cost"] is False

import logging
import random
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest

from whale_tracker.wallets.accounting import calculate_fifo_metrics, to_plain

D = Decimal
T0 = datetime(2026, 1, 1, tzinfo=timezone.utc)


def tx(minute, side, amount, price=None, **extra):
    return {"timestamp": T0 + timedelta(minutes=minute), "side": side, "amount": amount, "price": price, **extra}


# ============================ the two tests that were asked for ============================

def test_fifo_matches_lots_oldest_first_partial_then_full():
    """Partial match across two lots, then the remaining lot closed completely."""
    ledger = [
        tx(0, "buy", 10, 100),      # lot A: 10 @ 100
        tx(1, "buy", 5, 120),       # lot B: 5  @ 120
        tx(2, "sell", 12, 150),     # eats all of A (10) and 2 of B  -> 10*(150-100) + 2*(150-120)
    ]
    partial = calculate_fifo_metrics(ledger)
    assert partial["realized_pnl"] == D(560)
    assert partial["remaining_amount"] == D(3)            # 3 left of lot B
    assert partial["cost_basis"] == D(360)                # 3 * 120
    assert partial["avg_cost"] == D(120)
    assert partial["oversold_amount"] == 0 and partial["is_estimated_cost"] is False

    full = calculate_fifo_metrics(ledger + [tx(3, "sell", 3, 100)])      # closes B at a loss: 3*(100-120)
    assert full["realized_pnl"] == D(500)
    assert full["remaining_amount"] == D(0) and full["cost_basis"] == D(0) and full["avg_cost"] is None


def test_overselling_is_capped_never_negative_and_logged(caplog):
    """Selling more than is held (missing buy / dropped log) must not crash or create a negative balance."""
    ledger = [tx(0, "buy", 5, 10), tx(1, "sell", 8, 20)]            # tries to sell 8 while holding 5

    with caplog.at_level(logging.WARNING):
        result = calculate_fifo_metrics(ledger)

    assert result["realized_pnl"] == D(50)                          # only the 5 real units: 5 * (20 - 10)
    assert result["remaining_amount"] == D(0)                       # clamped to zero, not -3
    assert result["cost_basis"] == D(0)
    assert result["oversold_amount"] == D(3)                        # the phantom part is reported, not hidden
    assert "Overselling" in caplog.text and "capped at 5" in caplog.text

    # and the ledger is healthy afterwards: no phantom negative lot swallowing the next buy
    after = calculate_fifo_metrics(ledger + [tx(2, "buy", 2, 30)])
    assert after["remaining_amount"] == D(2) and after["cost_basis"] == D(60)


# ============================ edge cases ============================

def test_transfer_in_without_a_price_gets_cost_zero_and_the_flag():
    result = calculate_fifo_metrics([tx(0, "transfer_in", 4), tx(1, "sell", 4, 50)])
    assert result["is_estimated_cost"] is True
    assert result["realized_pnl"] == D(200)               # zero cost: the whole proceeds are "profit" (hence the flag)


def test_a_known_price_is_not_flagged_but_an_explicit_estimate_is():
    assert calculate_fifo_metrics([tx(0, "buy", 1, 10)])["is_estimated_cost"] is False
    assert calculate_fifo_metrics([tx(0, "transfer_in", 1, 10, price_estimated=True)])["is_estimated_cost"] is True
    assert calculate_fifo_metrics([tx(0, "buy", 1, 0)])["is_estimated_cost"] is False        # a real zero-cost buy (airdrop)


def test_price_resolver_supplies_the_historical_price_and_is_called_with_the_timestamp():
    seen = []

    def resolver(ts):
        seen.append(ts)
        return 7.5

    deposit = tx(3, "transfer_in", 2)
    result = calculate_fifo_metrics([deposit, tx(4, "buy", 1, 10)], price_resolver=resolver)
    assert seen == [deposit["timestamp"]]                 # only the priceless transaction triggered a lookup
    assert result["cost_basis"] == D("25.0")              # 2*7.5 + 1*10
    assert result["is_estimated_cost"] is True


@pytest.mark.parametrize("resolver", [lambda ts: None, lambda ts: float("nan"), lambda ts: -3, lambda ts: 1 / 0])
def test_a_resolver_that_has_no_answer_or_fails_falls_back_to_zero_cost(resolver):
    result = calculate_fifo_metrics([tx(0, "transfer_in", 2)], price_resolver=resolver)
    assert result["cost_basis"] == D(0) and result["remaining_amount"] == D(2) and result["is_estimated_cost"] is True


def test_sell_without_a_price_is_break_even_and_flagged():
    result = calculate_fifo_metrics([tx(0, "buy", 4, 25), tx(1, "sell", 4)])
    assert result["realized_pnl"] == D(0) and result["is_estimated_proceeds"] is True
    assert result["remaining_amount"] == D(0)             # the units still left the ledger


def test_transfer_out_removes_inventory_without_realizing_anything():
    result = calculate_fifo_metrics([tx(0, "buy", 10, 100), tx(1, "transfer_out", 4), tx(2, "sell", 6, 150)])
    assert result["realized_pnl"] == D(300)               # 6 * (150-100); the 4 transferred out realized nothing
    assert result["remaining_amount"] == D(0)


def test_transfer_out_beyond_the_balance_is_capped_too():
    result = calculate_fifo_metrics([tx(0, "buy", 1, 10), tx(1, "transfer_out", 5)])
    assert result["remaining_amount"] == D(0) and result["oversold_amount"] == D(4)


def test_selling_with_nothing_held_does_nothing():
    result = calculate_fifo_metrics([tx(0, "sell", 3, 100)])
    assert result["realized_pnl"] == D(0) and result["remaining_amount"] == D(0) and result["oversold_amount"] == D(3)


def test_invalid_rows_are_skipped_and_counted_without_crashing(caplog):
    ledger = [
        tx(0, "buy", 5, 10),
        tx(1, "hodl", 1, 10),                       # unknown side
        tx(2, "buy", 0, 10),                        # zero amount
        tx(3, "buy", -2, 10),                       # negative amount
        tx(4, "buy", float("nan"), 10),             # NaN amount
        tx(5, "buy", "abc", 10),                    # not a number
        {"side": "buy", "amount": 1, "price": 1},   # no timestamp
        tx(6, "sell", 5, 12),
    ]
    with caplog.at_level(logging.WARNING):
        result = calculate_fifo_metrics(ledger)
    assert result["skipped_transactions"] == 6 and result["realized_pnl"] == D(10)
    assert result["remaining_amount"] == D(0)


def test_an_invalid_price_is_treated_as_missing_not_as_free_money():
    result = calculate_fifo_metrics([tx(0, "buy", 1, -5), tx(1, "buy", 1, float("inf"))])
    assert result["cost_basis"] == D(0) and result["is_estimated_cost"] is True


def test_unsorted_input_is_sorted_so_fifo_stays_correct(caplog):
    shuffled = [tx(2, "sell", 5, 20), tx(0, "buy", 5, 10), tx(1, "buy", 5, 99)]
    with caplog.at_level(logging.WARNING):
        result = calculate_fifo_metrics(shuffled)
    assert result["realized_pnl"] == D(50)                # sold the @10 lot first; the @99 lot remains
    assert result["cost_basis"] == D(495) and "not sorted" in caplog.text


def test_numeric_timestamps_and_empty_input():
    assert calculate_fifo_metrics([{"timestamp": 100, "side": "buy", "amount": 1, "price": 2},
                                   {"timestamp": 200, "side": "sell", "amount": 1, "price": 5}])["realized_pnl"] == D(3)
    empty = calculate_fifo_metrics([])
    assert empty["realized_pnl"] == 0 and empty["remaining_amount"] == 0 and empty["cost_basis"] == 0


def test_decimal_arithmetic_leaves_no_float_dust():
    """With floats, 0.1 three times then selling 0.3 leaves ~5.5e-17 behind. Here it must be exactly zero."""
    result = calculate_fifo_metrics([tx(0, "buy", 0.1, 3), tx(1, "buy", 0.1, 3), tx(2, "buy", 0.1, 3), tx(3, "sell", 0.3, 4)])
    assert result["remaining_amount"] == 0 and result["cost_basis"] == 0 and result["realized_pnl"] == D("0.3")
    assert 0.1 + 0.1 + 0.1 - 0.3 != 0                     # the float failure this guards against


def test_eighteen_decimal_amounts_survive():
    wei = D("123456789.123456789012345678")
    result = calculate_fifo_metrics([tx(0, "buy", wei, "0.000001234"), tx(1, "sell", wei - D("0.000000000000000001"), "0.000002")])
    assert result["remaining_amount"] == D("0.000000000000000001")


def test_to_plain_converts_decimals_for_json():
    plain = to_plain(calculate_fifo_metrics([tx(0, "buy", 2, 10)]))
    assert plain["cost_basis"] == 20.0 and isinstance(plain["cost_basis"], float) and plain["avg_cost"] == 10.0
    assert plain["is_estimated_cost"] is False


# ============================ invariants over random ledgers ============================

@pytest.mark.parametrize("seed", range(40))
def test_random_ledgers_never_go_negative_and_always_balance(seed):
    rng = random.Random(seed)
    ledger, acquired, requested_out = [], D(0), D(0)
    for i in range(rng.randint(1, 60)):
        side = rng.choice(["buy", "buy", "sell", "transfer_in", "transfer_out"])
        amount = D(rng.randint(1, 500)) / D(10 ** rng.randint(0, 6))
        price = rng.choice([None, rng.uniform(0, 1000)])
        ledger.append(tx(i, side, amount, price))
        if side in ("buy", "transfer_in"):
            acquired += amount
        else:
            requested_out += amount

    result = calculate_fifo_metrics(ledger)
    assert result["remaining_amount"] >= 0 and result["cost_basis"] >= 0                      # never negative
    assert result["oversold_amount"] >= 0
    # conservation: everything acquired is either still held or left; what could not leave is reported as oversold
    assert result["remaining_amount"] == acquired - (requested_out - result["oversold_amount"])

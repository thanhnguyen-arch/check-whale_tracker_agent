from decimal import Decimal

from whale_tracker.wallets.accounting import calculate_fifo_metrics
from whale_tracker.wallets.metrics import compute_metrics
from whale_tracker.wallets.scorer import score_wallet
from whale_tracker.wallets.exclusion import exclusion_reason
from whale_tracker.wallets.cluster import cluster_wallets


def tx(ts, side, amount, price):
    return {"timestamp": ts, "side": side, "amount": amount, "price": price}


def closed(txs):
    return calculate_fifo_metrics(txs)["closed_trades"]


def test_fifo_partial_lots():
    (c,) = closed([tx(1, "buy", 10, 10), tx(2, "buy", 10, 20), tx(3, "sell", 15, 30)])
    assert c.cost == 10 * 10 + 5 * 20  # 200
    assert c.proceeds == 450 and c.pnl == 250


def test_sell_without_inventory_ignored():
    assert closed([tx(1, "sell", 5, 10)]) == []


def test_sale_at_unknown_price_is_not_counted_as_a_trade():
    assert closed([tx(1, "buy", 5, 10), tx(2, "sell", 5, None)]) == []


def test_closed_trade_carries_the_estimated_cost_flag():
    (c,) = closed([{"timestamp": 1, "side": "transfer_in", "amount": 1, "price": None}, tx(2, "sell", 1, 10)])
    assert c.estimated is True and c.pnl == 10


def test_metrics_and_score():
    txs = []
    for i in range(20):
        txs += [tx(i * 2, "buy", 1, 100), tx(i * 2 + 1, "sell", 1, 150 if i % 4 else 80)]
    m = compute_metrics(closed(txs))
    assert m["num_trades"] == 20 and abs(m["win_rate"] - 0.75) < 1e-9
    assert m["profit_factor"] > 1 and 0 <= m["drawdown"] <= 1
    assert 0 < score_wallet(m) <= 100


def test_exclusion():
    m = {"num_trades": 50}
    now = 100 * 86400.0
    assert exclusion_reason("exchange", [now], m, now) == "labeled_exchange"
    assert exclusion_reason(None, [], m, now) == "no_history"
    assert exclusion_reason(None, [now - 60 * 86400], m, now) == "inactive"
    assert exclusion_reason(None, [now - 86400, now], {"num_trades": 3}, now) == "insufficient_trades"
    assert exclusion_reason(None, [now - 86400, now], m, now) is None


def test_cluster():
    cl = cluster_wallets({"0xA": "0xF", "0xB": "0xf", "0xC": "0xZ"})
    assert cl == [{"0xa", "0xb"}]

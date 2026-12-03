"""Wallet performance metrics from closed trades"""
from typing import Dict, List, Tuple

from whale_tracker.wallets.accounting import ClosedTrade


def equity_curve(closed: List[ClosedTrade]) -> List[Tuple[float, float]]:
    """Cumulative realized PnL (USD) after each sale, oldest first."""
    total = 0.0
    curve = []
    for t in sorted(closed, key=lambda x: x.ts):
        total += float(t.pnl)
        curve.append((t.ts, total))
    return curve


def compute_metrics(closed: List[ClosedTrade]) -> Dict:
    n = len(closed)
    if n == 0:
        return {"num_trades": 0, "win_rate": 0.0, "profit_factor": 0.0,
                "drawdown": 0.0, "total_pnl": 0.0, "avg_trade_usd": 0.0}

    pnls = [float(t.pnl) for t in closed]
    wins = [p for p in pnls if p > 0]
    losses = [-p for p in pnls if p < 0]
    gross_win, gross_loss = sum(wins), sum(losses)
    if gross_loss > 0:
        pf = gross_win / gross_loss
    else:
        pf = 99.0 if gross_win > 0 else 0.0  # capped, no losses yet

    # Max drawdown as fraction of peak cumulative PnL (peak floored at total cost basis scale)
    base = max(sum(float(t.cost) for t in closed) / n, 1.0)
    peak, max_dd = 0.0, 0.0
    for _, eq in equity_curve(closed):
        peak = max(peak, eq)
        max_dd = max(max_dd, (peak - eq) / (peak + base))

    return {
        "num_trades": n,
        "win_rate": len(wins) / n,
        "profit_factor": min(pf, 99.0),
        "drawdown": max_dd,
        "total_pnl": sum(pnls),
        "avg_trade_usd": sum(float(t.cost) for t in closed) / n,
    }

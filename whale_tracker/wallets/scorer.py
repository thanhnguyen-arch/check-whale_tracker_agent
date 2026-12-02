"""Score a wallet 0-100 from metrics"""
from typing import Dict


def score_wallet(m: Dict) -> float:
    if m.get("num_trades", 0) == 0:
        return 0.0

    win = min(max(m["win_rate"], 0.0), 1.0)
    win_pts = max(0.0, (win - 0.3) / 0.4) * 30  # 30% -> 0, 70%+ -> 30

    pf = m["profit_factor"]
    pf_pts = min(max(pf - 1.0, 0.0) / 2.0, 1.0) * 30  # 1.0 -> 0, 3.0+ -> 30

    dd_pts = (1.0 - min(m["drawdown"], 1.0)) * 20  # lower drawdown is better

    n = m["num_trades"]
    sample_pts = min(n / 50.0, 1.0) * 20  # confidence in sample size

    return round(win_pts + pf_pts + dd_pts + sample_pts, 1)

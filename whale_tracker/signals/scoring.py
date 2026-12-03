"""Score trades and assign alert levels"""
import math

from whale_tracker.models import PricedTrade


def score_trade(trade: PricedTrade, wallet_score: float = 50.0) -> tuple:
    """
    Score a trade on 0-10 scale.

    Factors:
    - Wallet score (Lớp 0): 0-100 → scale to 0-10
    - Trade value: higher value = higher score
    - Confidence: high=+1, medium=+0.5
    - Trade type: swap=+1, deposit/withdraw=0

    Returns:
        (score: float, level: str)
        where level is "low" (1-3), "medium" (4-6), "high" (7-10)
    """

    score = 0.0

    # Factor 1: Wallet score (0-100 → 0-5)
    wallet_component = (wallet_score / 100.0) * 5.0
    score += wallet_component

    # Factor 2: Trade value (log scale)
    # $50k → 1pt, $500k → 3pt, $5M → 5pt
    # Use max(1, value_usd) to ensure log10 input is always > 0 and avoid crash/negative scores
    safe_value = max(1.0, trade.value_usd)
    value_component = max(0.0, min(5.0, math.log10(safe_value / 1000) * 0.5))
    score += value_component

    # Factor 3: Confidence
    if trade.confidence == "high":
        score += 1.0
    elif trade.confidence == "medium":
        score += 0.5

    # Factor 4: Trade type
    if trade.trade_type == "swap":
        score += 1.0
    elif trade.trade_type in ["deposit", "withdraw"]:
        score += 0.5

    # Clamp to 0-10
    score = min(10.0, max(0.0, score))

    # Assign level
    if score >= 7.0:
        level = "high"
    elif score >= 4.0:
        level = "medium"
    else:
        level = "low"

    return score, level

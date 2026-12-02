"""Detect wallets that should not be followed (exchanges, bots, dormant/backup)"""
from typing import Dict, List, Optional


def exclusion_reason(
    label_type: Optional[str],
    tx_timestamps: List[float],
    metrics: Dict,
    now: float,
    max_tx_per_day: float = 200.0,
    min_trades: int = 10,
    max_idle_days: float = 30.0,
) -> Optional[str]:
    """Return a reason string if the wallet must be excluded, else None."""
    if label_type in ("exchange", "router", "bridge", "contract"):
        return f"labeled_{label_type}"

    if tx_timestamps:
        span_days = max((max(tx_timestamps) - min(tx_timestamps)) / 86400, 1.0)
        if len(tx_timestamps) / span_days > max_tx_per_day:
            return "bot_like_frequency"
        if (now - max(tx_timestamps)) / 86400 > max_idle_days:
            return "inactive"
    else:
        return "no_history"

    if metrics.get("num_trades", 0) < min_trades:
        return "insufficient_trades"

    return None

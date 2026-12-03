"""Filter trades before scoring"""
from typing import Optional
from whale_tracker.models import PricedTrade

UNPRICED_TAG = "[UNPRICED]"


def is_unpriced(trade: PricedTrade) -> bool:
    return not trade.price_usd or not trade.value_usd or trade.confidence == "none"


def apply_filters(trade: PricedTrade, config: dict) -> Optional[PricedTrade]:
    """
    Apply filters to trade. Return None if filtered out.

    - Spam tokens (hardcoded list)
    - USD threshold (priced trades)
    - Unpriced swaps are NOT blocked: they skip the USD threshold (value unknown) and are
      tagged [UNPRICED]. Unpriced deposits/withdrawals are still dropped, since those are
      overwhelmingly airdrop/spam transfers.
    - Low liquidity (optional)

    config: {"usd_threshold": 50000, "spam_tokens": [...], "min_liquidity_usd": 100000 (optional)}
    """
    spam_tokens = config.get("spam_tokens", [])
    if trade.token_out_addr.lower() in spam_tokens:
        return None

    if is_unpriced(trade):
        if trade.trade_type != "swap":
            return None
        if UNPRICED_TAG not in trade.tags:
            trade.tags.append(UNPRICED_TAG)
    else:
        if trade.value_usd < config.get("usd_threshold", 50000):
            return None

    min_liq = config.get("min_liquidity_usd")
    if min_liq and trade.liquidity_usd and trade.liquidity_usd < min_liq:
        return None

    return trade

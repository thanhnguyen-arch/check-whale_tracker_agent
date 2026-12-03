"""Signal engine: evaluate trade → Signal or None"""
import logging
from datetime import datetime
from typing import Optional, Dict

from whale_tracker.models import PricedTrade
from whale_tracker.signals.filters import apply_filters, is_unpriced
from whale_tracker.signals.scoring import score_trade
from whale_tracker.db import Database, as_utc
from whale_tracker.core.log_utils import log_context
from whale_tracker.observability.metrics import SIGNALS
from whale_tracker.pricing.service import base_token_addr, base_token_price

logger = logging.getLogger(__name__)

DEFAULT_WALLET_SCORE = 50.0


def signal_token(trade: PricedTrade) -> str:
    """The signal's token is the trade's base (volatile) asset."""
    return base_token_addr(trade)


def build_signal(trade: PricedTrade, config: dict, wallet_score: float = DEFAULT_WALLET_SCORE) -> Optional[Dict]:
    """
    Pure part of the engine (no DB): filter → score → Signal dict without ids, or None.
    Shared by evaluate_trade and the dry-run script so both apply identical rules.
    """
    if not apply_filters(trade, config):
        logger.info(
            f"Filtered out: {trade.trade_type} value=${trade.value_usd:,.0f} "
            f"confidence={trade.confidence} (threshold ${config.get('usd_threshold', 50000):,.0f})"
        )
        return None

    score, level = score_trade(trade, wallet_score)
    value_text = "value unknown" if is_unpriced(trade) else f"${trade.value_usd:,.0f}"
    message = " ".join(trade.tags + [f"{level.upper()}: {trade.trade_type} {value_text}"])

    return {
        "wallet_addr": trade.wallet_addr,
        "chain": trade.chain,
        "token_addr": signal_token(trade),
        "side": trade.side,
        "signal_type": f"whale_{trade.side}",
        "score": score,
        "level": level,
        "message": message,
        "tags": list(trade.tags),
        "price_at_signal": base_token_price(trade),  # base token's price, never the stablecoin's $1
        "value_usd_total": trade.value_usd,
        "wallet_score": wallet_score,
        "event_at": as_utc(trade.timestamp),
        "tx_hash": trade.tx_hash,
        "timestamp": datetime.now(),
    }


async def evaluate_trade(trade: PricedTrade, db: Database, config: dict,
                         received_at: Optional[datetime] = None) -> Optional[Dict]:
    """
    Filter → score → per-wallet hourly cap → save. Returns Signal dict or None.

    config: {usd_threshold, spam_tokens, max_alerts_per_hour, ...}
    """
    with log_context(tx_hash=trade.tx_hash, wallet=trade.wallet_addr):
        wallet = await db.get_wallet(trade.wallet_addr, trade.chain)
        if not wallet:
            logger.warning(f"Trade for a wallet not tracked on {trade.chain}, skipping")
            return None
        wallet_id = wallet["id"]
        wallet_score = wallet["score"] if wallet["score"] is not None else DEFAULT_WALLET_SCORE

        signal = build_signal(trade, config, wallet_score)
        if signal is None:
            return None

        max_alerts = config.get("max_alerts_per_hour", 10)
        recent = await db.count_recent_signals(wallet_id, hours=1)
        if recent >= max_alerts:
            logger.info(f"Hourly cap reached ({recent}/{max_alerts}), skipping")
            return None

        signal_id = await db.save_signal(
            wallet_id=wallet_id,
            chain=signal["chain"],
            token_addr=signal["token_addr"],
            side=signal["side"],
            signal_type=signal["signal_type"],
            score=signal["score"],
            level=signal["level"],
            message=signal["message"],
            price_at_signal=signal["price_at_signal"],
            value_usd_total=trade.value_usd or None,
            event_at=trade.timestamp,
            received_at=received_at,
            tx_hash=trade.tx_hash,
        )
        await db.upsert_signal_outcome(signal_id)

        signal.update(signal_id=signal_id, wallet_id=wallet_id, received_at=as_utc(received_at))
        SIGNALS.labels(chain=signal["chain"], level=signal["level"], side=signal["side"]).inc()
        logger.info(f"Signal {signal_id} created: level={signal['level']} score={signal['score']:.1f} {signal['message']}")
        return signal

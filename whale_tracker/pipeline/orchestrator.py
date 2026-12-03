"""Orchestrate the pipeline: normalize → netflow → classify → price → save"""
import logging
from typing import Dict, List, Optional, Set

from whale_tracker.core.log_utils import log_context
from whale_tracker.models import PricedTrade, TradeCandidate
from whale_tracker.db import Database
from whale_tracker.pipeline.normalizer import normalize_alchemy_payload
from whale_tracker.pipeline.netflow import compute_netflows
from whale_tracker.pipeline.classifier import classify_trades
from whale_tracker.core.chains import is_stablecoin
from whale_tracker.pipeline.labels import get_label_type
from whale_tracker.pipeline.token_meta import cache_token, get_token_info
from whale_tracker.pipeline.tx_lookup import fetch_tx_to
from whale_tracker.pricing.service import price_trade_async

logger = logging.getLogger(__name__)


def assign_side(c: TradeCandidate) -> None:
    """Swap side from the wallet's perspective: receiving stables = sell, paying stables = buy."""
    if c.trade_type != "swap":
        return
    if is_stablecoin(c.token_out_addr, c.chain):
        c.side = "sell"
    elif c.token_in_addr and is_stablecoin(c.token_in_addr, c.chain):
        c.side = "buy"


def remember_decimals(transfers) -> None:
    """Teach the token cache the decimals Alchemy reported, so unknown tokens aren't priced as 18."""
    for t in transfers:
        if t.token_addr.startswith("0x") and isinstance(t.decimals, int) and get_token_info(t.token_addr, t.chain)[1] is None:
            cache_token(t.token_addr, "?", t.decimals, chain=t.chain)


async def _attach_tx_to(candidates: List[TradeCandidate], labels: Dict[str, str]) -> None:
    """Only swaps whose receiver is unlabeled (likely a pool) need the tx's original `to`."""
    for c in candidates:
        if c.trade_type == "swap" and not (c.counterparty_addr and get_label_type(c.counterparty_addr, labels)):
            c.tx_to_addr = await fetch_tx_to(c.chain, c.tx_hash)


async def process_raw_event(
    event_id: int,
    payload: Dict,
    chain: str,
    db: Database,
    labels: Dict[str, str],
    watchlist: Set[str],
) -> List[PricedTrade]:
    """
    Run one raw event through the pipeline and return newly saved, priced trades
    for watchlisted wallets only (duplicates from replays are not returned).

    watchlist: lowercased addresses of active wallets.
    """
    transfers = normalize_alchemy_payload(payload, chain)
    logger.info(f"Event {event_id}: normalized {len(transfers)} transfers")
    if not transfers:
        return []

    await db.save_transfers([
        (t.chain, t.tx_hash, t.log_index, t.from_addr, t.to_addr, t.token_addr,
         t.amount, t.decimals, t.timestamp)
        for t in transfers
    ])

    remember_decimals(transfers)

    candidates = [c for c in compute_netflows(transfers) if c.wallet_addr.lower() in watchlist]
    await _attach_tx_to(candidates, labels)
    classified = classify_trades(candidates, labels)
    for c in classified:
        assign_side(c)

    saved: List[PricedTrade] = []
    for c in classified:
        with log_context(tx_hash=c.tx_hash, wallet=c.wallet_addr):
            trade = await _price_and_save(c, db)
        if trade:
            saved.append(trade)
    return saved


async def _price_and_save(c: TradeCandidate, db: Database) -> Optional[PricedTrade]:
    """Price one candidate and store it. None if skipped or already stored."""
    trade = await price_trade_async(c)
    unpriced = not trade.value_usd
    if unpriced and trade.trade_type != "swap":
        logger.info(f"Skipping unpriced {trade.trade_type}")  # mostly spam transfers
        return None

    trade_id = await db.save_trade(
        chain=trade.chain,
        tx_hash=trade.tx_hash,
        wallet_addr=trade.wallet_addr,
        trade_type=trade.trade_type,
        token_in=trade.token_in_addr,
        token_out=trade.token_out_addr,
        amount_in=trade.amount_in,
        amount_out=trade.amount_out,
        price_usd=None if unpriced else trade.price_usd,
        value_usd=None if unpriced else trade.value_usd,
        price_source=trade.price_source,
        liquidity_usd=trade.liquidity_usd,
        confidence=trade.confidence,
        timestamp=trade.timestamp,
    )
    if trade_id is None:
        logger.info("Trade already stored")
        return None
    logger.info(
        f"Saved trade {trade_id}: {trade.trade_type} {trade.side} "
        f"value=${trade.value_usd:,.0f} source={trade.price_source} confidence={trade.confidence}"
    )
    return trade

"""Classify and refine trade types"""
import logging
from typing import List, Dict, Set

from whale_tracker.models import TradeCandidate
from whale_tracker.pipeline.labels import get_label_type

logger = logging.getLogger(__name__)


def _warn_unlabeled(candidate: TradeCandidate, labels: Dict[str, str]) -> None:
    """One greppable line per unknown address (receiver and/or tx.to) so DevOps can add it to the seed."""
    seen = set()
    for addr in (candidate.counterparty_addr, candidate.tx_to_addr):
        if addr and addr not in seen and not get_label_type(addr, labels):
            logger.warning(f"[UNLABELED ROUTER] tx_hash: {candidate.tx_hash} | addr: {addr}")
        seen.add(addr)


def classify_trades(candidates: List[TradeCandidate], labels: Dict[str, str]) -> List[TradeCandidate]:
    """
    Refine trade classification based on counterparty labels.

    Rules:
    - If swap involves a router (receiver or tx.to): swap (confirmed)
    - If transfer to/from exchange: deposit/withdraw
    - If transfer to/from bridge: bridge
    - If transfer internal: internal (drop)
    """
    refined = []

    for candidate in candidates:
        # Skip internal transfers
        if candidate.trade_type == "swap" and not candidate.token_in_addr:
            continue

        # Counterparty is the real on-chain address captured in netflow, never a token address
        label_type = get_label_type(candidate.counterparty_addr, labels) if candidate.counterparty_addr else None
        candidate.counterparty_label = label_type

        # Fallback: tokens usually go straight to a pool, so the receiver is unlabeled.
        # The router the user actually called is the tx's original `to` address.
        if label_type is None and candidate.trade_type == "swap" and candidate.tx_to_addr:
            if get_label_type(candidate.tx_to_addr, labels) == "router":
                candidate.counterparty_label = "router"

        if candidate.trade_type == "swap" and candidate.counterparty_label is None:
            _warn_unlabeled(candidate, labels)

        if candidate.trade_type == "deposit" and label_type == "bridge":
            candidate.trade_type = "bridge"
        elif candidate.trade_type == "withdraw" and label_type == "bridge":
            candidate.trade_type = "bridge"
        # swaps via a router and exchange deposits/withdraws keep their type

        refined.append(candidate)

    return refined

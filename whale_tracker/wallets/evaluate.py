"""Score a wallet from its real history. Everything goes through ONE accounting path:

    explorer history -> trades (DB) -> wallets/accounting.py FIFO (via pnl_service) -> metrics -> exclusion -> score

/add uses this before saving the wallet; the 24/7 pipeline keeps appending to the same `trades` table, and
update_wallet_pnl() reads the same table through the same FIFO. There is no second accounting implementation.
"""
import time
from typing import Dict, Optional

from database import Database
from pipeline.labels import get_label_type
from pricing.historical import HistoricalPriceProvider
from wallets.exclusion import exclusion_reason
from wallets.historical_ingestion import ExplorerClient, backfill_wallet
from wallets.metrics import compute_metrics
from wallets.pnl_service import calculate_wallet_pnl
from wallets.scorer import score_wallet


async def score_wallet_address(db: Database, chain: str, address: str, labels: Dict[str, str], *,
                               days: Optional[int] = None, client: Optional[ExplorerClient] = None,
                               price_provider: Optional[HistoricalPriceProvider] = None) -> Dict:
    """
    Backfill the wallet's history (seeding `trades`; no wallet row is needed), compute its FIFO result and score it.
    Raises ExplorerError (see wallets.historical_ingestion) if the history cannot be fetched.
    """
    ingestion = await backfill_wallet(db, chain, address, days=days, client=client, price_provider=price_provider)
    pnl = await calculate_wallet_pnl(db, address, chain, price_provider)
    metrics = compute_metrics(pnl["closed_trades"])

    reason = exclusion_reason(get_label_type(address, labels), ingestion.activity_timestamps, metrics, time.time())
    score = 0.0 if reason else score_wallet(metrics)
    return {
        "score": score, "excluded": reason, "metrics": metrics,
        "ingestion": ingestion.summary(),
        "pnl": {k: pnl[k] for k in ("total_realized_pnl", "current_cost_basis", "is_estimated_cost", "oversold_tokens")},
    }

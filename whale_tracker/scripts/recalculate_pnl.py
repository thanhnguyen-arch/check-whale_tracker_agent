#!/usr/bin/env python3
"""Recalculate FIFO PnL (wallet_metrics) from stored trades.

Usage:
  python scripts/recalculate_pnl.py                          # every active wallet
  python scripts/recalculate_pnl.py --wallet-id 3 --chain arbitrum
  python scripts/recalculate_pnl.py --historical             # look up historical prices for priceless transfers
  python scripts/recalculate_pnl.py --db /path/to/test.db    # another database (default: DATABASE_URL / DATABASE_PATH)
"""
import argparse
import asyncio
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent.parent))

from whale_tracker.core import config  # noqa: E402
from whale_tracker.db import Database  # noqa: E402
from whale_tracker.core.log_utils import setup_logging  # noqa: E402
from whale_tracker.pricing.historical import HistoricalPriceProvider  # noqa: E402
from whale_tracker.wallets.pnl_service import update_wallet_pnl  # noqa: E402


async def main(args) -> int:
    db = Database(args.db or config.DATABASE_URL or config.DATABASE_PATH)
    await db.init()
    provider = HistoricalPriceProvider() if args.historical else None
    try:
        if args.wallet_id:
            if not args.chain:
                sys.exit("--wallet-id needs --chain")
            targets = [(args.wallet_id, args.chain)]
        else:
            targets = [(w["id"], w["chain"]) for w in await db.get_watchlist()]
        for wallet_id, chain in targets:
            r = await update_wallet_pnl(db, wallet_id, chain, price_provider=provider)
            flags = " [ESTIMATED]" if r["is_estimated_cost"] or r["is_estimated_proceeds"] else ""
            gaps = f" oversold_tokens={r['oversold_tokens']}" if r["oversold_tokens"] else ""
            print(f"wallet {wallet_id:>4} {chain:<9} realized ${r['total_realized_pnl']:>14,.2f}  "
                  f"open cost ${r['current_cost_basis']:>14,.2f}  trades={r['trades_used']}{flags}{gaps}")
        print(f"{len(targets)} wallet(s) updated")
        return 0
    finally:
        await db.dispose()


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--wallet-id", type=int)
    ap.add_argument("--chain")
    ap.add_argument("--historical", action="store_true")
    ap.add_argument("--db")
    setup_logging()
    sys.exit(asyncio.run(main(ap.parse_args())))

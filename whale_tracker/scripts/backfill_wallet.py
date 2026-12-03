#!/usr/bin/env python3
"""Backfill one wallet's past ERC-20 history from the block explorer, reconcile with its real balances and print the
FIFO result. This is exactly what /add runs, without adding the wallet or touching the webhook.

Usage:
  python scripts/backfill_wallet.py --address 0x... --chain arbitrum
  python scripts/backfill_wallet.py --address 0x... --chain ethereum --days 90      # 0 = the whole history
  python scripts/backfill_wallet.py ... --db /path/to/scratch.db                    # default: DATABASE_URL / DATABASE_PATH
Needs ETHERSCAN_API_KEY (or EXPLORER_URL_<CHAIN>) in .env.
"""
import argparse
import asyncio
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent.parent))

from whale_tracker.core import config  # noqa: E402
from whale_tracker.db import Database  # noqa: E402
from whale_tracker.core.log_utils import setup_logging  # noqa: E402
from whale_tracker.pipeline.labels import load_labels  # noqa: E402
from whale_tracker.pricing.historical import HistoricalPriceProvider  # noqa: E402
from whale_tracker.wallets.evaluate import score_wallet_address  # noqa: E402
from whale_tracker.wallets.historical_ingestion import ExplorerError  # noqa: E402


async def main(args) -> int:
    db = Database(args.db or config.DATABASE_URL or config.DATABASE_PATH)
    await db.init()
    try:
        result = await score_wallet_address(db, args.chain, args.address, load_labels(), days=args.days,
                                            price_provider=HistoricalPriceProvider())
    except ExplorerError as e:
        print(f"Backfill failed: {type(e).__name__}: {e}")
        return 1
    finally:
        await db.dispose()

    ing, pnl, m = result["ingestion"], result["pnl"], result["metrics"]
    print(f"{args.address} on {args.chain}: {ing['transfers_seen']} transfers over {ing['days'] or 'all'} days "
          f"-> {ing['trades_saved']} new trades ({ing['trades_unpriced_skipped']} unpriced transfers skipped)")
    for o in ing["opening_balances"]:
        print(f"  held before the window: {o['amount']:.6g} of {o['token']} (opening balance, cost estimated)")
    for x in ing["balance_mismatches"]:
        print(f"  MISMATCH {x['token']}: ledger {x['ledger']:.6g} vs on-chain {x['on_chain']:.6g}")
    if ing["truncated"]:
        print("  WARNING: history truncated (very active wallet): the oldest activity is missing")
    print(f"realized PnL ${pnl['total_realized_pnl']:,.2f} | open cost basis ${pnl['current_cost_basis']:,.2f} | "
          f"estimated={pnl['is_estimated_cost']} | oversold tokens={pnl['oversold_tokens']}")
    print(f"closed trades={m['num_trades']} win rate={m['win_rate']:.0%} -> score {result['score']:.1f}"
          + (f" (excluded: {result['excluded']})" if result["excluded"] else ""))
    return 0


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--address", required=True)
    ap.add_argument("--chain", required=True)
    ap.add_argument("--days", type=int)
    ap.add_argument("--db")
    setup_logging()
    sys.exit(asyncio.run(main(ap.parse_args())))

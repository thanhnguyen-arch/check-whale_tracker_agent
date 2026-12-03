#!/usr/bin/env python3
"""
Live shadow test: run ONE real on-chain swap through the real pipeline. No mocks, DRY RUN.

  Web3.py receipt -> Alchemy-style payload -> normalizer -> netflow -> classifier
  -> pricing (stablecoin / live DexScreener) -> filters + scoring -> Signal

Nothing is written to the database and nothing is sent to Telegram.

Environment (loaded from .env via config.py):
  RPC_URL            JSON-RPC endpoint for Arbitrum, or
  ALCHEMY_API_KEY    used to build https://arb-mainnet.g.alchemy.com/v2/<key>

Usage:
  python scripts/live_shadow_test.py [--tx 0x...] [--wallet 0x...] [--wallet-score 50]
"""
import argparse
import asyncio
import json
import logging
import sys
from dataclasses import asdict
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent.parent))

from web3 import Web3  # noqa: E402

from whale_tracker.core import config  # noqa: E402
from whale_tracker.core.chains import wrapped_native  # noqa: E402
from whale_tracker.core.log_utils import log_context, setup_logging  # noqa: E402
from whale_tracker.pipeline.classifier import classify_trades  # noqa: E402
from whale_tracker.pipeline.labels import load_labels  # noqa: E402
from whale_tracker.pipeline.netflow import compute_netflows  # noqa: E402
from whale_tracker.pipeline.normalizer import normalize_alchemy_payload  # noqa: E402
from whale_tracker.pipeline.orchestrator import assign_side, remember_decimals  # noqa: E402
from whale_tracker.pricing.dexscreener import get_dex_price  # noqa: E402
from whale_tracker.pricing.service import price_trade_async  # noqa: E402
from whale_tracker.signals.engine import DEFAULT_WALLET_SCORE, build_signal, signal_token  # noqa: E402

logger = logging.getLogger("shadow")

CHAIN = "arbitrum"
# Real Arbitrum swap (block 515111884): ~53.8 WETH sold for ~$130.9k USDC on the WETH/USDC 0.05% Uniswap V3 pool.
DEFAULT_TX = "0x4a0834579565250babd3513e55ac71088f32119ceed089362cb4780209c81aa3"

TRANSFER_TOPIC = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"
DECIMALS_ABI = [{"name": "decimals", "type": "function", "stateMutability": "view",
                 "inputs": [], "outputs": [{"name": "", "type": "uint8"}]}]


def rpc_url() -> str:
    if config.RPC_URL:
        return config.RPC_URL
    if config.ALCHEMY_API_KEY:
        return config.alchemy_url(CHAIN)
    sys.exit("No RPC access: set RPC_URL or ALCHEMY_API_KEY in your environment/.env")


def _addr(topic) -> str:
    return "0x" + Web3.to_hex(topic)[-40:]


def build_payload(w3: Web3, tx_hash: str) -> tuple:
    """Real tx + receipt -> (Alchemy ADDRESS_ACTIVITY-style payload, tx)."""
    tx = w3.eth.get_transaction(tx_hash)
    receipt = w3.eth.get_transaction_receipt(tx_hash)
    if receipt["status"] != 1:
        sys.exit("Transaction reverted; pick a successful swap.")
    block = w3.eth.get_block(receipt["blockNumber"])
    ts = datetime.fromtimestamp(block["timestamp"], timezone.utc).replace(tzinfo=None).isoformat()

    activities, decimals_cache = [], {}
    for log in receipt["logs"]:
        topics = log["topics"]
        if len(topics) != 3 or Web3.to_hex(topics[0]) != TRANSFER_TOPIC:
            continue  # not an ERC-20 Transfer (ERC-721 has 4 topics)
        token = log["address"]
        if token not in decimals_cache:
            try:
                decimals_cache[token] = w3.eth.contract(address=token, abi=DECIMALS_ABI).functions.decimals().call()
            except Exception as e:
                logger.warning(f"decimals() failed for {token}: {e}; skipping its transfers")
                decimals_cache[token] = None
        if decimals_cache[token] is None:
            continue
        raw = int.from_bytes(log["data"], "big")
        activities.append({
            "fromAddress": _addr(topics[1]), "toAddress": _addr(topics[2]), "hash": tx_hash,
            "blockNum": hex(receipt["blockNumber"]), "category": "token", "blockTimestamp": ts,
            "rawContract": {"address": token, "decimals": decimals_cache[token], "rawValue": hex(raw)},
            "log": {"logIndex": hex(log["logIndex"])},
        })

    if tx["value"] > 0 and tx["to"]:  # native ETH sent with the tx
        activities.append({
            "fromAddress": tx["from"], "toAddress": tx["to"], "hash": tx_hash,
            "blockNum": hex(receipt["blockNumber"]), "category": "external", "blockTimestamp": ts,
            "value": float(Web3.from_wei(tx["value"], "ether")),
        })

    return {"event": {"network": "ARB_MAINNET", "activity": activities}}, tx


def show(title: str, obj) -> None:
    print(f"\n=== {title} " + "=" * max(0, 66 - len(title)))
    print(json.dumps(obj, indent=2, default=str))


async def run(args) -> int:
    w3 = Web3(Web3.HTTPProvider(rpc_url(), request_kwargs={"timeout": 20}))
    if not w3.is_connected():
        sys.exit("Cannot reach the RPC endpoint.")
    if w3.eth.chain_id != 42161:
        sys.exit(f"RPC is chain {w3.eth.chain_id}, expected Arbitrum One (42161).")

    tx_hash = args.tx.lower()
    payload, tx = build_payload(w3, tx_hash)
    wallet = (args.wallet or tx["from"]).lower()
    tx_to = (tx["to"] or "").lower() or None

    with log_context(tx_hash=tx_hash, wallet=wallet):
        print(f"tx      {tx_hash}\nwallet  {wallet}  (tx.from{' override' if args.wallet else ''})\ntx.to   {tx_to}")
        print(f"payload: {len(payload['event']['activity'])} activities built from the real receipt")

        transfers = normalize_alchemy_payload(payload, CHAIN)
        show(f"1. Normalizer: {len(transfers)} transfers",
             [{"from": t.from_addr, "to": t.to_addr, "token": t.token_addr, "amount": t.amount,
               "decimals": t.decimals, "log_index": t.log_index} for t in transfers])
        remember_decimals(transfers)

        candidates = [c for c in compute_netflows(transfers) if c.wallet_addr == wallet]
        if not candidates:
            print("\nNo trade candidate for this wallet in this tx.")
            return 1
        for c in candidates:
            c.tx_to_addr = tx_to  # same value pipeline.tx_lookup would fetch via RPC
        candidates = classify_trades(candidates, load_labels())
        for c in candidates:
            assign_side(c)
        show("2. TradeCandidate (netflow + classifier)", [asdict(c) for c in candidates])

        for c in candidates:
            priced = await price_trade_async(c)
            show("3. PricedTrade", asdict(priced))

            token = signal_token(priced)
            lookup = wrapped_native(CHAIN) if token == "NATIVE" else token  # DexScreener has no native-asset entry
            quote = await get_dex_price(CHAIN, lookup)
            show("   DexScreener cross-check (live, for the traded asset)",
                 {"token": token, "looked_up_as": lookup, "dexscreener": asdict(quote) if quote else None,
                  "note": "trade_implied_price_usd below is the QUOTE token's price, not the traded asset's",
                  "trade_implied_price_usd": priced.price_usd})

            cfg = {"usd_threshold": config.USD_THRESHOLD, "spam_tokens": []}
            signal = build_signal(priced, cfg, args.wallet_score)
            show("4. Signal (dry run)", signal if signal else
                 f"None - filtered out (threshold ${config.USD_THRESHOLD:,.0f})")

    assert "telegram" not in sys.modules, "dry run must not load the Telegram layer"
    print("\nDRY RUN: nothing was saved to the database, nothing was sent to Telegram.")
    print(f"(Skipped by design: per-wallet hourly cap and real wallet score; used wallet_score={args.wallet_score}.)")
    return 0


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--tx", default=DEFAULT_TX, help="Arbitrum tx hash of a swap")
    ap.add_argument("--wallet", help="wallet to analyse (default: tx.from)")
    ap.add_argument("--wallet-score", type=float, default=DEFAULT_WALLET_SCORE)
    args = ap.parse_args()
    setup_logging()
    return asyncio.run(run(args))


if __name__ == "__main__":
    sys.exit(main())

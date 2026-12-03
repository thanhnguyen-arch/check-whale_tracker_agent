"""Recalculate a wallet's FIFO PnL from the trades stored in the database and save it to wallet_metrics."""
import logging
from decimal import Decimal
from typing import Any, Dict, List, Optional, Tuple

from whale_tracker.core.chains import is_stablecoin
from whale_tracker.db import Database
from whale_tracker.pipeline.token_meta import get_token_info
from whale_tracker.pricing.historical import HistoricalPriceProvider
from whale_tracker.wallets.accounting import BUY, SELL, TRANSFER_IN, TRANSFER_OUT, calculate_fifo_metrics, to_plain

logger = logging.getLogger(__name__)

MAX_PRICE_LOOKUPS = 50  # cap on historical-price requests per recalculation (rate limits)


def _amount(raw: Any, decimals: int) -> Decimal:
    return Decimal(int(raw)) / (Decimal(10) ** decimals) if raw not in (None, "") else Decimal(0)


def build_ledgers(trades: List[Dict], chain: str, decimals_seen: Dict[str, int]) -> Tuple[Dict[str, List[Dict]], int]:
    """
    Trades -> one FIFO transaction list per non-stablecoin token (stablecoins are the USD numeraire, not positions).

      swap (token_in AND token_out)  -> a `sell` of token_in and a `buy` of token_out. The trade's value_usd is the
                                        USD value of the swap, so each leg's price is value_usd / its own amount.
      deposit / bridge in (token_out only) -> `transfer_in`: its price is a market estimate, never a price paid.
      withdraw / bridge out (token_in only) -> `transfer_out`.

    A leg whose token decimals are unknown is skipped and counted: guessing 18 could be off by 10^12.
    Returns ({token: [tx, ...]}, skipped_legs).
    """
    def decimals_of(token: str) -> Optional[int]:
        known = get_token_info(token, chain)[1]
        return known if known is not None else decimals_seen.get(token.lower())

    ledgers: Dict[str, List[Dict]] = {}
    skipped = 0

    def add(token: str, side: str, raw: Any, value: Optional[float], when, estimated: bool) -> None:
        nonlocal skipped
        if not token or is_stablecoin(token, chain):
            return
        decimals = decimals_of(token)
        if decimals is None:
            skipped += 1
            logger.warning(f"No decimals known for {token} on {chain}: leg skipped")
            return
        amount = _amount(raw, decimals)
        if amount <= 0:
            return
        price = Decimal(str(value)) / amount if value else None
        ledgers.setdefault(token.lower(), []).append(
            {"timestamp": when, "side": side, "amount": amount, "price": price, "price_estimated": estimated})

    for t in trades:
        value, when = t["value_usd"], t["timestamp"]
        token_in, token_out = t["token_in"], t["token_out"]
        if token_in and token_out:
            add(token_in, SELL, t["amount_in"], value, when, False)
            add(token_out, BUY, t["amount_out"], value, when, False)
        elif token_out:
            add(token_out, TRANSFER_IN, t["amount_out"], value, when, True)
        elif token_in:
            add(token_in, TRANSFER_OUT, t["amount_in"], value, when, False)
    return ledgers, skipped


async def fill_missing_prices(ledgers: Dict[str, List[Dict]], chain: str, provider: HistoricalPriceProvider,
                              max_lookups: int = MAX_PRICE_LOOKUPS) -> int:
    """Ask the provider for every priceless transaction (up to max_lookups). Returns how many got a price."""
    filled = looked_up = 0
    for token, txs in ledgers.items():
        for tx in txs:
            if tx["price"] is not None:
                continue
            if looked_up >= max_lookups:
                logger.warning(f"Historical price lookup cap ({max_lookups}) reached; the rest use cost 0, flagged")
                return filled
            looked_up += 1
            price = await provider.get_price(chain, token, tx["timestamp"])
            if price is not None:
                tx["price"], tx["price_estimated"] = price, True
                filled += 1
    return filled


async def calculate_wallet_pnl(db: Database, address: str, chain: str,
                               price_provider: Optional[HistoricalPriceProvider] = None) -> Dict[str, Any]:
    """
    FIFO accounting for one address on one chain from its stored trades. Read-only: it needs no wallet row, which
    is what lets /add score a wallet BEFORE deciding to keep it. update_wallet_pnl() is this plus persistence, and
    both run on the single accounting module (wallets/accounting.py), so there is one source of truth.

    `price_provider`: pass a HistoricalPriceProvider to look up the historical price of transfers that came without
    one; with None they get cost 0 and is_estimated_cost=True.
    """
    trades = await db.get_wallet_trades(address, chain)
    tokens = {t[k] for t in trades for k in ("token_in", "token_out") if t[k]}
    ledgers, skipped = build_ledgers(trades, chain, await db.get_token_decimals(chain, list(tokens)))

    if price_provider is not None:
        await fill_missing_prices(ledgers, chain, price_provider)

    per_token = {token: calculate_fifo_metrics(txs) for token, txs in ledgers.items()}
    closed = sorted((c for m in per_token.values() for c in m["closed_trades"]), key=lambda c: c.ts)
    return {
        "total_realized_pnl": float(sum((m["realized_pnl"] for m in per_token.values()), Decimal(0))),
        "current_cost_basis": float(sum((m["cost_basis"] for m in per_token.values()), Decimal(0))),
        "is_estimated_cost": any(m["is_estimated_cost"] for m in per_token.values()),
        "is_estimated_proceeds": any(m["is_estimated_proceeds"] for m in per_token.values()),
        "oversold_tokens": sum(1 for m in per_token.values() if m["oversold_amount"] > 0),
        "tokens_tracked": len(per_token),
        "tokens_held": sum(1 for m in per_token.values() if m["remaining_amount"] > 0),
        "trades_used": len(trades),
        "skipped_legs": skipped,
        "closed_trades": closed,                                   # for win rate / profit factor / drawdown
        "tokens": {token: to_plain(m) for token, m in per_token.items()},
    }


_PERSISTED = ("total_realized_pnl", "current_cost_basis", "is_estimated_cost", "is_estimated_proceeds",
              "oversold_tokens", "tokens_tracked", "tokens_held", "trades_used", "skipped_legs")


async def update_wallet_pnl(db: Database, wallet_id: int, chain: str,
                            price_provider: Optional[HistoricalPriceProvider] = None) -> Dict[str, Any]:
    """Recompute FIFO PnL for one wallet on one chain from its stored trades, then upsert wallet_metrics."""
    wallet = await db.get_wallet_by_id(wallet_id)
    if wallet is None:
        raise ValueError(f"wallet {wallet_id} does not exist")
    if wallet["chain"] != chain:
        raise ValueError(f"wallet {wallet_id} is tracked on {wallet['chain']}, not on {chain}")

    result = await calculate_wallet_pnl(db, wallet["address"], chain, price_provider)
    await db.upsert_wallet_metrics(wallet_id, chain, **{k: result[k] for k in _PERSISTED})
    logger.info(f"Wallet {wallet_id} [{chain}] PnL: realized ${result['total_realized_pnl']:,.2f}, "
                f"open cost basis ${result['current_cost_basis']:,.2f}, estimated={result['is_estimated_cost']}")
    return {k: v for k, v in result.items() if k != "closed_trades"}

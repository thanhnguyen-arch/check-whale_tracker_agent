"""
FIFO accounting for assets and transactional wallet PnL / position updates.

    calculate_fifo_metrics(transactions) -> {"realized_pnl", "remaining_amount", "cost_basis", ...}
    update_wallet_pnl_locked(db, wallet_id, chain) -> atomic SELECT ... FOR UPDATE recalculation
    record_trade_and_update_pnl(db, ...) -> atomic webhook trade insert + locked PnL recalculation

Money and token amounts are handled as Decimal, never float: a float ledger leaves "dust" lots after
0.1 + 0.1 + 0.1 - 0.3 and token amounts with 18 decimals do not survive a double. Inputs may be int, float, str or
Decimal; floats are converted through their shortest repr so 0.1 means exactly 0.1.

Transactions (oldest first), each a dict:
    timestamp  datetime or unix number (used for ordering and for the price fallback)
    side       "buy" | "sell" | "transfer_in" | "transfer_out"
    amount     token amount in whole tokens (> 0)
    price      USD per token, or None/missing when unknown
    price_estimated   optional bool: the caller already knows this price is an estimate (flags it as such)

Rules (documented because downstream consumers rely on them):
  * buy / transfer_in open a lot at `price`. A missing price (typically a CEX deposit) is looked up with
    `price_resolver(timestamp)` if one is given; if that has no answer the lot gets cost 0. Either way the lot is
    marked estimated and the result carries is_estimated_cost=True: the cost was not observed.
  * sell closes lots oldest-first: realized PnL = proceeds - cost of the lots consumed. A missing sell price is
    resolved the same way; with no answer the sale is treated as break-even and flagged is_estimated_proceeds.
  * transfer_out removes the oldest lots without realizing anything (tokens left the wallet, they were not sold).
  * OVERSELLING never crashes and never goes negative: the quantity is capped at what is held, a warning is logged,
    and the shortfall is reported in oversold_amount (a data-quality signal: missing blocks or logs upstream).
  * Fees are not modelled. Invalid rows (bad side, amount <= 0, NaN, no timestamp) are skipped with a warning and counted.
"""
import logging
import math
from collections import deque
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation, localcontext
from typing import TYPE_CHECKING, Any, Callable, Deque, Dict, Iterable, List, Optional, Tuple

from whale_tracker.core.chains import is_stablecoin
from whale_tracker.models import ClosedTrade
from whale_tracker.pipeline.token_meta import get_token_info

if TYPE_CHECKING:
    from sqlalchemy.ext.asyncio import AsyncSession
    from whale_tracker.db import Database

logger = logging.getLogger(__name__)

BUY, SELL, TRANSFER_IN, TRANSFER_OUT = "buy", "sell", "transfer_in", "transfer_out"
ACQUISITIONS = (BUY, TRANSFER_IN)
DISPOSALS = (SELL, TRANSFER_OUT)
ZERO = Decimal(0)

PriceResolver = Callable[[Any], Optional[Any]]  # timestamp -> USD price at that moment, or None if unknown


@dataclass
class _Lot:
    amount: Decimal
    unit_cost: Decimal
    estimated: bool
    opened_ts: float = 0.0


def _to_decimal(value: Any) -> Optional[Decimal]:
    """Decimal from int/float/str/Decimal; None if missing, NaN, infinite or unparsable."""
    if value is None or isinstance(value, bool):
        return None
    try:
        number = Decimal(str(value)) if isinstance(value, float) else Decimal(value)
    except (InvalidOperation, ValueError, TypeError):
        return None
    return number if number.is_finite() else None


def _timestamp_key(value: Any) -> Optional[float]:
    if isinstance(value, datetime):
        return (value if value.tzinfo else value.replace(tzinfo=timezone.utc)).timestamp()
    if isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value):
        return float(value)
    return None


def _ordered(transactions: Iterable[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """The input is supposed to be oldest-first. Verify it: FIFO on unordered data silently gives wrong PnL."""
    txs = list(transactions)
    keys = [_timestamp_key(t.get("timestamp")) for t in txs]
    known = [k for k in keys if k is not None]
    if any(a > b for a, b in zip(known, known[1:])):
        logger.warning("FIFO input was not sorted oldest-first; sorting it (stable) before matching lots")
        txs = [t for _, t in sorted(((k, t) for k, t in zip(keys, txs) if k is not None), key=lambda p: p[0])] + \
              [t for k, t in zip(keys, txs) if k is None]
    return txs


def _price_for(tx: Dict[str, Any], resolver: Optional[PriceResolver]) -> Tuple[Optional[Decimal], bool]:
    """(price, estimated) for a transaction: its own price if valid, else the resolver's, else (None, True)."""
    given = _to_decimal(tx.get("price"))
    if given is not None and given >= 0:
        return given, bool(tx.get("price_estimated"))
    if tx.get("price") is not None:
        logger.warning(f"Ignoring invalid price {tx.get('price')!r} at {tx.get('timestamp')}")
    if resolver is not None:
        try:
            looked_up = _to_decimal(resolver(tx.get("timestamp")))
        except Exception as e:  # a failing price API must not break the ledger
            logger.warning(f"Price lookup failed for {tx.get('timestamp')}: {type(e).__name__}: {e}")
            looked_up = None
        if looked_up is not None and looked_up >= 0:
            return looked_up, True
    return None, True


def calculate_fifo_metrics(transactions: Iterable[Dict[str, Any]],
                           price_resolver: Optional[PriceResolver] = None) -> Dict[str, Any]:
    """FIFO result for one asset. All amounts are Decimal; use to_plain() for JSON/DB."""
    with localcontext() as ctx:
        ctx.prec = 60  # headroom: 18-decimal token amounts times high-precision prices

        inventory: Deque[_Lot] = deque()
        held = ZERO
        realized = ZERO
        closed: List[ClosedTrade] = []
        oversold = ZERO
        skipped = 0
        estimated_cost = False
        estimated_proceeds = False

        for tx in _ordered(transactions):
            side = str(tx.get("side", "")).lower()
            amount = _to_decimal(tx.get("amount"))
            ts_key = _timestamp_key(tx.get("timestamp"))
            if side not in ACQUISITIONS + DISPOSALS or amount is None or amount <= 0 or ts_key is None:
                logger.warning(f"Skipping invalid transaction: {tx!r}")
                skipped += 1
                continue

            price, price_estimated = _price_for(tx, price_resolver)

            if side in ACQUISITIONS:
                if price is None:
                    price = ZERO  # unknown cost: zero, and say so
                estimated_cost |= price_estimated
                inventory.append(_Lot(amount, price, price_estimated, ts_key))
                held += amount
                continue

            # sell / transfer_out: never remove more than is held
            to_remove = min(amount, held)
            if amount > held:
                shortfall = amount - held
                oversold += shortfall
                logger.warning(
                    f"Overselling at {tx.get('timestamp')}: {side} of {amount} but only {held} held; "
                    f"capped at {to_remove}, {shortfall} ignored (missing buy or log upstream?)")

            sale_amount = sale_cost = sale_proceeds = weighted_hold = ZERO
            sale_estimated = False
            while to_remove > 0 and inventory:
                lot = inventory[0]
                taken = min(lot.amount, to_remove)
                if side == SELL:
                    cost = taken * lot.unit_cost
                    if price is None:
                        proceeds = cost  # sale price unknown: break-even, flagged
                        estimated_proceeds = True
                    else:
                        proceeds = taken * price
                        estimated_proceeds |= price_estimated
                    realized += proceeds - cost
                    sale_amount += taken
                    sale_cost += cost
                    sale_proceeds += proceeds
                    weighted_hold += taken * Decimal(str(max(0.0, ts_key - lot.opened_ts)))
                    sale_estimated |= lot.estimated
                lot.amount -= taken
                to_remove -= taken
                held -= taken
                if lot.amount == 0:
                    inventory.popleft()

            # A sale at an unknown price says nothing about performance, so it is not a "closed trade"
            if side == SELL and sale_amount > 0 and price is not None:
                hold_secs = float(weighted_hold / sale_amount)
                closed.append(ClosedTrade(ts_key, sale_amount, sale_cost, sale_proceeds, sale_estimated, hold_secs))

        remaining = sum((lot.amount for lot in inventory), ZERO)
        cost_basis = sum((lot.amount * lot.unit_cost for lot in inventory), ZERO)
        return {
            "realized_pnl": realized,
            "remaining_amount": remaining,
            "cost_basis": cost_basis,                      # total USD cost of what is still held
            "avg_cost": cost_basis / remaining if remaining > 0 else None,
            "is_estimated_cost": estimated_cost,           # some cost was not observed (fallback price or zero)
            "is_estimated_proceeds": estimated_proceeds,   # some sale price was not observed
            "oversold_amount": oversold,                   # > 0 means the ledger had gaps
            "skipped_transactions": skipped,
            "closed_trades": closed,                       # one per completed sale, oldest first
        }


def to_plain(metrics: Dict[str, Any]) -> Dict[str, Any]:
    """Decimals as floats, for JSON (AI agents) and for the database's Float columns."""
    plain = {}
    for key, value in metrics.items():
        if key == "closed_trades":
            plain[key] = [{"ts": t.ts, "amount": float(t.amount), "cost": float(t.cost),
                           "proceeds": float(t.proceeds), "pnl": float(t.pnl), "estimated": t.estimated} for t in value]
        else:
            plain[key] = float(value) if isinstance(value, Decimal) else value
    return plain


def _scaled_amount(raw: Any, decimals: int) -> Decimal:
    return Decimal(int(raw)) / (Decimal(10) ** decimals) if raw not in (None, "") else ZERO


def build_wallet_ledgers(
    trades: List[Dict[str, Any]],
    chain: str,
    decimals_seen: Dict[str, int],
) -> Tuple[Dict[str, List[Dict[str, Any]]], int]:
    """Convert stored trade rows into per-token FIFO transaction lists (skipping stablecoins & unknown decimals)."""
    def decimals_of(token: str) -> Optional[int]:
        known = get_token_info(token, chain)[1]
        return known if known is not None else decimals_seen.get(token.lower())

    ledgers: Dict[str, List[Dict[str, Any]]] = {}
    skipped = 0

    def add_leg(token: str, side: str, raw: Any, value: Optional[float], when: Any, estimated: bool) -> None:
        nonlocal skipped
        if not token or is_stablecoin(token, chain):
            return
        decimals = decimals_of(token)
        if decimals is None:
            skipped += 1
            logger.warning(f"No decimals known for {token} on {chain}: leg skipped")
            return
        amount = _scaled_amount(raw, decimals)
        if amount <= 0:
            return
        price = Decimal(str(value)) / amount if value else None
        ledgers.setdefault(token.lower(), []).append(
            {"timestamp": when, "side": side, "amount": amount, "price": price, "price_estimated": estimated}
        )

    for t in trades:
        value, when = t["value_usd"], t["timestamp"]
        token_in, token_out = t["token_in"], t["token_out"]
        if token_in and token_out:
            add_leg(token_in, SELL, t["amount_in"], value, when, False)
            add_leg(token_out, BUY, t["amount_out"], value, when, False)
        elif token_out:
            add_leg(token_out, TRANSFER_IN, t["amount_out"], value, when, True)
        elif token_in:
            add_leg(token_in, TRANSFER_OUT, t["amount_in"], value, when, False)
    return ledgers, skipped


_PERSISTED_FIELDS = (
    "total_realized_pnl",
    "current_cost_basis",
    "is_estimated_cost",
    "is_estimated_proceeds",
    "oversold_tokens",
    "tokens_tracked",
    "tokens_held",
    "trades_used",
    "skipped_legs",
    "closed_trades",
    "winning_trades",
    "win_rate",
    "avg_holding_seconds",
)


async def _recompute_and_persist_in_session(
    db: "Database",
    session: "AsyncSession",
    wallet_id: int,
    address: str,
    chain: str,
    price_resolvers: Optional[Dict[str, PriceResolver]] = None,
) -> Dict[str, Any]:
    """Row-lock wallet metrics & trades (`SELECT ... FOR UPDATE`), compute FIFO state, and upsert in one tx."""
    # Consistent lock acquisition: caller already locked `wallets`; now lock `wallet_metrics` then `trades`
    await db.get_wallet_metrics_for_update(session, wallet_id)
    trades = await db.get_wallet_trades_for_update(session, address, chain)
    tokens = {t[k] for t in trades for k in ("token_in", "token_out") if t[k]}
    decimals_seen = await db.get_token_decimals(chain, list(tokens), session=session)
    ledgers, skipped = build_wallet_ledgers(trades, chain, decimals_seen)

    resolvers = price_resolvers or {}
    per_token = {
        token: calculate_fifo_metrics(txs, price_resolver=resolvers.get(token))
        for token, txs in ledgers.items()
    }
    closed = sorted((c for m in per_token.values() for c in m["closed_trades"]), key=lambda c: c.ts)
    closed_count = len(closed)
    winning_count = sum(1 for c in closed if c.pnl > 0)
    win_rate = (winning_count / closed_count) if closed_count > 0 else None  # v11: NULL while closed_trades == 0
    holds = [c.holding_seconds for c in closed if c.holding_seconds is not None]
    avg_hold = (sum(holds) / len(holds)) if holds else None

    summary: Dict[str, Any] = {
        "total_realized_pnl": float(sum((m["realized_pnl"] for m in per_token.values()), ZERO)),
        "current_cost_basis": float(sum((m["cost_basis"] for m in per_token.values()), ZERO)),
        "is_estimated_cost": any(m["is_estimated_cost"] for m in per_token.values()),
        "is_estimated_proceeds": any(m["is_estimated_proceeds"] for m in per_token.values()),
        "oversold_tokens": sum(1 for m in per_token.values() if m["oversold_amount"] > 0),
        "tokens_tracked": len(per_token),
        "tokens_held": sum(1 for m in per_token.values() if m["remaining_amount"] > 0),
        "trades_used": len(trades),
        "skipped_legs": skipped,
        "closed_trades": closed_count,
        "winning_trades": winning_count,
        "win_rate": win_rate,
        "avg_holding_seconds": avg_hold,
        "tokens": {token: to_plain(m) for token, m in per_token.items()},
    }

    await db.upsert_wallet_metrics(
        wallet_id,
        chain,
        session=session,
        **{k: summary[k] for k in _PERSISTED_FIELDS},
    )
    return summary


async def update_wallet_pnl_locked(
    db: "Database",
    wallet_id: int,
    chain: str,
    *,
    price_resolvers: Optional[Dict[str, PriceResolver]] = None,
) -> Dict[str, Any]:
    """Atomically recompute and persist wallet balances, positions, and PnL using `SELECT ... FOR UPDATE`."""
    async with db.wallet_lock_transaction(chain=chain) as session:
        wallet = await db.get_wallet_for_update(session, wallet_id)
        if wallet is None:
            raise ValueError(f"wallet {wallet_id} does not exist")
        if wallet["chain"] != chain:
            raise ValueError(f"wallet {wallet_id} is tracked on {wallet['chain']}, not on {chain}")

        return await _recompute_and_persist_in_session(
            db, session, wallet_id, wallet["address"], chain, price_resolvers=price_resolvers
        )


async def record_trade_and_update_pnl(
    db: "Database",
    *,
    chain: str,
    tx_hash: str,
    wallet_addr: str,
    trade_type: str,
    token_in: str,
    token_out: str,
    amount_in: str,
    amount_out: str,
    price_usd: Optional[float],
    value_usd: Optional[float],
    price_source: Optional[str] = None,
    liquidity_usd: Optional[float] = None,
    confidence: str = "none",
    timestamp: Optional[datetime] = None,
    block_number: Optional[int] = None,
) -> Tuple[Optional[int], Optional[Dict[str, Any]]]:
    """Save an incoming webhook trade and atomically update wallet PnL/positions under `SELECT ... FOR UPDATE`.

    Concurrent webhooks for the same wallet/token block on the wallet row lock inside a single DB transaction,
    preventing lost updates or overwritten positions.
    """
    addr = wallet_addr.lower()
    async with db.wallet_lock_transaction(chain=chain) as session:
        wallet = await db.get_wallet_by_address_for_update(session, addr, chain)
        trade_id = await db.save_trade(
            chain=chain,
            tx_hash=tx_hash,
            wallet_addr=addr,
            trade_type=trade_type,
            token_in=token_in,
            token_out=token_out,
            amount_in=amount_in,
            amount_out=amount_out,
            price_usd=price_usd,
            value_usd=value_usd,
            price_source=price_source,
            liquidity_usd=liquidity_usd,
            confidence=confidence,
            timestamp=timestamp,
            block_number=block_number,
            session=session,
        )
        if trade_id is None or wallet is None:
            return trade_id, None

        metrics = await _recompute_and_persist_in_session(db, session, wallet["id"], addr, chain)
        return trade_id, metrics

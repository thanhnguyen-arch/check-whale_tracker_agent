"""
FIFO accounting for ONE asset: realized PnL, remaining balance and cost basis.

    calculate_fifo_metrics(transactions) -> {"realized_pnl", "remaining_amount", "cost_basis", ...}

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
from typing import Any, Callable, Deque, Dict, Iterable, List, Optional

logger = logging.getLogger(__name__)

BUY, SELL, TRANSFER_IN, TRANSFER_OUT = "buy", "sell", "transfer_in", "transfer_out"
ACQUISITIONS = (BUY, TRANSFER_IN)
DISPOSALS = (SELL, TRANSFER_OUT)
ZERO = Decimal(0)

PriceResolver = Callable[[Any], Optional[Any]]  # timestamp -> USD price at that moment, or None if unknown


@dataclass
class ClosedTrade:
    """One completed sale (all the lots it consumed, FIFO). Feeds win rate, profit factor and drawdown."""
    ts: float                 # unix time of the sale
    amount: Decimal
    cost: Decimal             # cost of the lots consumed
    proceeds: Decimal
    estimated: bool           # some consumed lot had an estimated (not observed) cost

    @property
    def pnl(self) -> Decimal:
        return self.proceeds - self.cost


@dataclass
class _Lot:
    amount: Decimal
    unit_cost: Decimal
    estimated: bool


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


def _price_for(tx: Dict[str, Any], resolver: Optional[PriceResolver]):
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
            if side not in ACQUISITIONS + DISPOSALS or amount is None or amount <= 0 \
                    or _timestamp_key(tx.get("timestamp")) is None:
                logger.warning(f"Skipping invalid transaction: {tx!r}")
                skipped += 1
                continue

            price, price_estimated = _price_for(tx, price_resolver)

            if side in ACQUISITIONS:
                if price is None:
                    price = ZERO  # unknown cost: zero, and say so
                estimated_cost |= price_estimated
                inventory.append(_Lot(amount, price, price_estimated))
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

            sale_amount = sale_cost = sale_proceeds = ZERO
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
                    sale_estimated |= lot.estimated
                lot.amount -= taken
                to_remove -= taken
                held -= taken
                if lot.amount == 0:
                    inventory.popleft()

            # A sale at an unknown price says nothing about performance, so it is not a "closed trade"
            if side == SELL and sale_amount > 0 and price is not None:
                closed.append(ClosedTrade(_timestamp_key(tx.get("timestamp")), sale_amount, sale_cost,
                                          sale_proceeds, sale_estimated))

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

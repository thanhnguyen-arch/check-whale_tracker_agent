"""
Aggregation window + consensus detection, between the signal engine and the notifier.

    evaluate_trade() -> Signal --> AggregationEngine.submit() --> notifier
                                      |- a lone signal waits in the window (state 'held')
                                      |- N distinct wallets in the window -> ONE consensus alert
                                      '- later wallets join silently, unless the strength goes up

The buffer is the `signals` table itself (notify_state), so held signals survive a restart. The window is
sliding: consensus counts distinct wallets whose signals fall in the last WINDOW_SIZE_MINUTES. Decisions are
serialized with a lock, which assumes ONE app process (Telegram polling already enforces that).
"""
import asyncio
import logging
import math
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Awaitable, Callable, Dict, List, Optional

import config
from database import Database, as_utc, utcnow
from log_utils import log_context
from observability.metrics import CONSENSUS

logger = logging.getLogger(__name__)

DEFAULT_WALLET_SCORE = 50.0
STRENGTH_LEVELS = ("LOW", "MEDIUM", "HIGH")
MEDIUM_FROM, HIGH_FROM = 5.0, 7.5          # strength_score cut-offs (scale 0-10)
VOLUME_FLOOR_USD = 10_000                   # volume below this adds nothing to the strength


@dataclass
class Stake:
    """One wallet's participation in the window."""
    wallet_id: Optional[int]
    wallet_addr: str
    wallet_score: float          # 0-100 reputation; unscored wallets count as 50
    usd: float                   # summed value of its signals in the window (unpriced counts 0)
    signal_ids: List[int] = field(default_factory=list)


@dataclass
class ConsensusAlert:
    chain: str
    token_addr: str
    side: str
    strength: str                # LOW / MEDIUM / HIGH
    strength_score: float
    wallet_count: int
    total_usd: float
    stakes: List[Stake]
    window_minutes: int
    group_key: str
    first_seen: datetime
    last_seen: datetime
    upgraded: bool = False       # True when this raises the strength of an already-announced consensus
    event_at: Optional[datetime] = None  # on-chain time of the trade that triggered this alert (latency start)
    received_at: Optional[datetime] = None  # when the webhook that triggered it reached us
    signal_ids: List[int] = field(default_factory=list)


def compute_strength(stakes: List[Stake]) -> tuple:
    """
    Consensus strength on the project's 0-10 scale -> (score, "LOW" | "MEDIUM" | "HIGH").

      score = 2.0 * sum(trust_i)  +  1.5 * log10(total_usd / 10k)         (capped at 10)
      trust_i = wallet reputation / 100, clamped to [0.2, 1.0]

    so more wallets, more reputable wallets and more money each raise it. Examples: 3 average wallets with
    $150k -> 4.8 LOW; 3 strong wallets (80) with $150k -> 6.6 MEDIUM; 5 strong wallets with $1M -> 10 HIGH.
    """
    trust = sum(min(1.0, max(0.2, s.wallet_score / 100.0)) for s in stakes)
    total = sum(s.usd for s in stakes)
    volume = 1.5 * math.log10(total / VOLUME_FLOOR_USD) if total > VOLUME_FLOOR_USD else 0.0
    score = min(10.0, 2.0 * trust + volume)
    label = "HIGH" if score >= HIGH_FROM else "MEDIUM" if score >= MEDIUM_FROM else "LOW"
    return score, label


def _stakes(rows: List[Dict]) -> List[Stake]:
    by_wallet: Dict[object, Stake] = {}
    for r in rows:
        key = r["wallet_id"] if r["wallet_id"] is not None else r["wallet_addr"]
        score = r["wallet_score"] if r["wallet_score"] is not None else DEFAULT_WALLET_SCORE
        stake = by_wallet.setdefault(key, Stake(r["wallet_id"], r["wallet_addr"] or "unknown", score, 0.0))
        stake.usd += r["value_usd_total"] or 0.0
        stake.signal_ids.append(r["id"])
    return list(by_wallet.values())


Emit = Callable[..., Awaitable[None]]


class AggregationEngine:
    def __init__(self, db: Database, emit_signal: Emit, emit_consensus: Emit,
                 window_minutes: Optional[int] = None, min_wallets: Optional[int] = None,
                 hold_singles: Optional[bool] = None, enabled: Optional[bool] = None,
                 flush_interval: Optional[float] = None):
        self.db, self._emit_signal, self._emit_consensus = db, emit_signal, emit_consensus
        self.window = timedelta(minutes=window_minutes or config.WINDOW_SIZE_MINUTES)
        self.min_wallets = min_wallets or config.CONSENSUS_MIN_WALLETS
        self.hold_singles = config.AGGREGATION_HOLD_SINGLES if hold_singles is None else hold_singles
        self.enabled = config.AGGREGATION_ENABLED if enabled is None else enabled
        self.flush_interval = config.AGGREGATION_FLUSH_INTERVAL_SECONDS if flush_interval is None else flush_interval
        self._lock = asyncio.Lock()
        self._task: Optional[asyncio.Task] = None
        self.running = False

    # --- lifecycle: the sweeper releases held signals whose window closed without consensus

    async def start(self) -> None:
        if self.running:
            return
        self.running = True
        self._task = asyncio.create_task(self._sweep_loop())
        logger.info(f"Aggregation started: window={self.window}, consensus>={self.min_wallets} wallets, "
                    f"hold_singles={self.hold_singles}")

    async def stop(self) -> None:
        self.running = False
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass

    async def _sweep_loop(self) -> None:
        while self.running:
            try:
                await self.flush_expired()
            except asyncio.CancelledError:
                raise
            except Exception as e:
                logger.error(f"Aggregation sweep failed: {type(e).__name__}: {e}", exc_info=True)
            await asyncio.sleep(self.flush_interval)

    # --- the decision

    async def submit(self, signal: Dict, now: Optional[datetime] = None) -> None:
        """Called once per new signal. Either holds it, folds it into a consensus, or sends it."""
        async with self._lock:
            now = as_utc(now) or utcnow()
            sid, side = signal["signal_id"], signal.get("side")

            if not self.enabled or side not in ("buy", "sell"):
                await self._send_single(signal, now)           # no direction -> nothing to agree on
                return

            key = (signal["chain"], signal["token_addr"], side)
            since = now - self.window
            with log_context(tx_hash=None, wallet=signal.get("wallet_addr")):
                await self.db.set_signal_state([sid], "held", now)
                rows = await self.db.get_window_signals(*key, since)
                stakes = _stakes(rows)
                active = await self.db.latest_consensus(*key, since)

                if active is None:
                    if len(stakes) >= self.min_wallets:
                        await self._announce_new(key, rows, stakes, since, now, signal)
                    elif not self.hold_singles:
                        await self.db.set_signal_state([sid], "sent", now)
                        await self._emit_signal(signal)
                    else:
                        logger.info(f"Held {sid} for {key[1]}: {len(stakes)}/{self.min_wallets} wallets in window")
                    return

                await self._join_active(active, key, rows, stakes, sid, now, signal)

    async def _announce_new(self, key, rows, stakes, since, now, trigger) -> None:
        claimed = await self.db.claim_signals(*key, since, now, from_state="held", to_state="consensus")
        if not claimed:
            return  # someone else already folded these into an alert
        score, label = compute_strength(stakes)
        first = as_utc(rows[0]["sent_at"])
        group_key = f"{key[0]}:{key[1]}:{key[2]}:{first.isoformat()}"
        alert = self._alert(key, rows, stakes, score, label, group_key, first, now, upgraded=False, trigger=trigger)
        if await self._save(alert, now):
            logger.info(f"CONSENSUS {label}: {alert.wallet_count} wallets {key[2]} {key[1]} ${alert.total_usd:,.0f}")
            CONSENSUS.labels(chain=key[0], side=key[2], strength=label, kind="new").inc()
            await self._emit_consensus(alert)

    async def _join_active(self, active, key, rows, stakes, sid, now, trigger) -> None:
        """A consensus was already announced for this token: merge quietly unless the strength rose."""
        await self.db.set_signal_state([sid], "merged", now)
        score, label = compute_strength(stakes)
        if STRENGTH_LEVELS.index(label) <= STRENGTH_LEVELS.index(active["strength"]):
            logger.info(f"Merged {sid} into existing {active['strength']} consensus (no new alert)")
            return
        alert = self._alert(key, rows, stakes, score, label, active["group_key"], as_utc(rows[0]["sent_at"]),
                            now, upgraded=True, trigger=trigger)
        if await self._save(alert, now):  # UNIQUE(group_key, strength): a strength is announced once
            logger.info(f"CONSENSUS upgraded to {label}: {alert.wallet_count} wallets")
            CONSENSUS.labels(chain=key[0], side=key[2], strength=label, kind="upgrade").inc()
            await self._emit_consensus(alert)

    def _alert(self, key, rows, stakes, score, label, group_key, first, now, upgraded, trigger) -> ConsensusAlert:
        return ConsensusAlert(
            chain=key[0], token_addr=key[1], side=key[2], strength=label, strength_score=score,
            wallet_count=len(stakes), total_usd=sum(s.usd for s in stakes), stakes=stakes,
            window_minutes=int(self.window.total_seconds() // 60), group_key=group_key, first_seen=first,
            last_seen=as_utc(rows[-1]["sent_at"]), upgraded=upgraded, event_at=trigger.get("event_at"),
            received_at=trigger.get("received_at"), signal_ids=[r["id"] for r in rows])

    async def _save(self, alert: ConsensusAlert, now: datetime) -> bool:
        return await self.db.save_consensus_alert(
            alert.group_key, alert.chain, alert.token_addr, alert.side, alert.strength, alert.strength_score,
            alert.wallet_count, alert.total_usd, [s.wallet_addr for s in alert.stakes], now)

    async def _send_single(self, signal: Dict, now: datetime) -> None:
        await self.db.set_signal_state([signal["signal_id"]], "sent", now)
        await self._emit_signal(signal)

    # --- window closed without consensus

    async def flush_expired(self, now: Optional[datetime] = None) -> int:
        """Send held signals whose window ended with too few wallets. One notice per wallet and token."""
        async with self._lock:
            now = as_utc(now) or utcnow()
            rows = await self.db.claim_expired_held(now - self.window, now)
            groups: Dict[tuple, List[Dict]] = {}
            for r in rows:
                groups.setdefault((r["wallet_id"], r["chain"], r["token_addr"], r["side"]), []).append(r)
            for batch in groups.values():
                best = max(batch, key=lambda r: r["score"] or 0)
                await self._emit_signal({
                    "signal_id": best["id"], "wallet_id": best["wallet_id"], "wallet_addr": best["wallet_addr"],
                    "chain": best["chain"], "token_addr": best["token_addr"], "side": best["side"],
                    "signal_type": f"whale_{best['side']}", "score": best["score"], "level": best["level"],
                    "message": best["message"],
                    "tags": ["[UNPRICED]"] if "[UNPRICED]" in (best["message"] or "") else [],
                    "price_at_signal": best["price_at_signal"],
                    "value_usd_total": sum(r["value_usd_total"] or 0 for r in batch),
                    "event_at": best["event_at"], "received_at": best["received_at"],
                    "tx_hash": best["tx_hash"], "merged_count": len(batch)})
            if groups:
                logger.info(f"Flushed {len(rows)} held signals as {len(groups)} notification(s)")
            return len(groups)

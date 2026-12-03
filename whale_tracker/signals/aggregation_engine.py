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
import weakref
from datetime import datetime, timedelta
from typing import Awaitable, Callable, Dict, Iterable, List, Optional, Tuple

from whale_tracker.core import config
from whale_tracker.core.log_utils import log_context
from whale_tracker.db import Database, as_utc, utcnow
from whale_tracker.models import ConsensusAlert, Stake
from whale_tracker.observability.metrics import CONSENSUS

logger = logging.getLogger(__name__)

DEFAULT_WALLET_SCORE = 50.0
STRENGTH_LEVELS = ("LOW", "MEDIUM", "HIGH")
MEDIUM_FROM, HIGH_FROM = 5.0, 7.5          # strength_score cut-offs (scale 0-10)
VOLUME_FLOOR_USD = 10_000                   # volume below this adds nothing to the strength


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
        self._locks: "weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, asyncio.Lock]" = weakref.WeakKeyDictionary()
        self._task: Optional[asyncio.Task] = None
        self.running = False

    def _get_lock(self) -> asyncio.Lock:
        loop = asyncio.get_running_loop()
        lock = self._locks.get(loop)
        if lock is None:
            lock = asyncio.Lock()
            self._locks[loop] = lock
        return lock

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

    # --- the decision (batched across wallets/tokens to eliminate N+1 DB round-trips)

    async def submit(self, signal: Dict, now: Optional[datetime] = None) -> None:
        """Called per new signal. Delegates to `submit_batch` so DB round-trips stay batched."""
        await self.submit_batch([signal], now=now)

    async def submit_batch(self, signals: Iterable[Dict], now: Optional[datetime] = None) -> None:
        """Process one or many signals across multiple wallets/tokens in at most 2 batch DB round-trips."""
        items = list(signals)
        if not items:
            return

        async with self._get_lock():
            now_utc = as_utc(now) or utcnow()
            passthrough: List[Dict] = []
            directional: List[Dict] = []
            for sig in items:
                if not self.enabled or sig.get("side") not in ("buy", "sell"):
                    passthrough.append(sig)
                else:
                    directional.append(sig)

            if passthrough:
                await self.db.set_signal_state([s["signal_id"] for s in passthrough], "sent", now_utc)
                for sig in passthrough:
                    await self._emit_signal(sig)

            if not directional:
                return

            since = now_utc - self.window
            by_key: Dict[Tuple[str, str, str], List[Dict]] = {}
            hold_ids: List[int] = []
            for sig in directional:
                key = (sig["chain"], sig["token_addr"], sig["side"])
                by_key.setdefault(key, []).append(sig)
                hold_ids.append(sig["signal_id"])

            # Single batch DB round-trip: mark directional signals 'held' + fetch window signals & latest consensus
            windows, active_map = await self.db.load_aggregation_windows_batch(
                list(by_key.keys()), since, hold_signal_ids=hold_ids, now=now_utc
            )

            state_updates: Dict[str, List[int]] = {"sent": [], "merged": []}
            claim_keys_set: set = set()
            consensus_candidates: List[Dict] = []
            single_emits: List[Dict] = []

            for key, group_sigs in by_key.items():
                all_rows = windows.get(key, [])
                current_active = active_map.get(key)
                batch_ids_all = {s["signal_id"] for s in group_sigs}
                seen_batch_ids: set = set()

                for sig in group_sigs:
                    sid = sig["signal_id"]
                    seen_batch_ids.add(sid)
                    unseen_later = batch_ids_all - seen_batch_ids
                    visible_rows = [r for r in all_rows if r["id"] not in unseen_later] if unseen_later else all_rows
                    if not visible_rows:
                        continue
                    stakes = _stakes(visible_rows)

                    with log_context(tx_hash=None, wallet=sig.get("wallet_addr")):
                        if current_active is None:
                            if len(stakes) >= self.min_wallets:
                                score, label = compute_strength(stakes)
                                first = as_utc(visible_rows[0]["sent_at"])
                                group_key = f"{key[0]}:{key[1]}:{key[2]}:{first.isoformat()}"
                                alert = self._alert(
                                    key, visible_rows, stakes, score, label, group_key, first, now_utc,
                                    upgraded=False, trigger=sig,
                                )
                                claim_keys_set.add(key)
                                consensus_candidates.append({
                                    "key": key,
                                    "requires_claim": True,
                                    "alert": alert,
                                    "kind": "new",
                                    "record": self._consensus_record(alert, now_utc),
                                })
                                current_active = {"group_key": group_key, "strength": label}
                            elif not self.hold_singles:
                                state_updates["sent"].append(sid)
                                single_emits.append(sig)
                            else:
                                logger.info(
                                    f"Held {sid} for {key[1]}: {len(stakes)}/{self.min_wallets} wallets in window"
                                )
                        else:
                            state_updates["merged"].append(sid)
                            score, label = compute_strength(stakes)
                            if STRENGTH_LEVELS.index(label) <= STRENGTH_LEVELS.index(current_active["strength"]):
                                logger.info(
                                    f"Merged {sid} into existing {current_active['strength']} consensus (no new alert)"
                                )
                            else:
                                first = as_utc(visible_rows[0]["sent_at"])
                                alert = self._alert(
                                    key, visible_rows, stakes, score, label, current_active["group_key"],
                                    first, now_utc, upgraded=True, trigger=sig,
                                )
                                consensus_candidates.append({
                                    "key": key,
                                    "requires_claim": False,
                                    "alert": alert,
                                    "kind": "upgrade",
                                    "record": self._consensus_record(alert, now_utc),
                                })
                                current_active = {"group_key": current_active["group_key"], "strength": label}

            has_writes = any(state_updates.values()) or bool(claim_keys_set) or bool(consensus_candidates)
            claimed_by_key: Dict[Tuple[str, str, str], List[int]] = {}
            inserted_alerts: set = set()
            if has_writes:
                # Single batch DB round-trip: persist state updates, claims, and consensus alerts atomically
                claimed_by_key, inserted_alerts = await self.db.apply_aggregation_decisions_batch(
                    state_updates=state_updates,
                    claim_keys=list(claim_keys_set),
                    consensus_rows=consensus_candidates,
                    since=since,
                    now=now_utc,
                )

            for sig in single_emits:
                await self._emit_signal(sig)

            for cand in consensus_candidates:
                alert = cand["alert"]
                if cand["requires_claim"] and not claimed_by_key.get(cand["key"]):
                    continue
                if (alert.group_key, alert.strength) in inserted_alerts:
                    if cand["kind"] == "new":
                        logger.info(
                            f"CONSENSUS {alert.strength}: {alert.wallet_count} wallets "
                            f"{alert.side} {alert.token_addr} ${alert.total_usd:,.0f}"
                        )
                    else:
                        logger.info(f"CONSENSUS upgraded to {alert.strength}: {alert.wallet_count} wallets")
                    CONSENSUS.labels(
                        chain=alert.chain, side=alert.side, strength=alert.strength, kind=cand["kind"]
                    ).inc()
                    await self._emit_consensus(alert)

    @staticmethod
    def _consensus_record(alert: ConsensusAlert, created_at: datetime) -> Dict:
        return {
            "group_key": alert.group_key,
            "chain": alert.chain,
            "token_addr": alert.token_addr,
            "side": alert.side,
            "strength": alert.strength,
            "strength_score": alert.strength_score,
            "wallet_count": alert.wallet_count,
            "total_usd": alert.total_usd,
            "wallets": ",".join(s.wallet_addr for s in alert.stakes),
            "created_at": as_utc(created_at),
        }

    def _alert(self, key, rows, stakes, score, label, group_key, first, now, upgraded, trigger) -> ConsensusAlert:
        return ConsensusAlert(
            chain=key[0], token_addr=key[1], side=key[2], strength=label, strength_score=score,
            wallet_count=len(stakes), total_usd=sum(s.usd for s in stakes), stakes=stakes,
            window_minutes=int(self.window.total_seconds() // 60), group_key=group_key, first_seen=first,
            last_seen=as_utc(rows[-1]["sent_at"]), upgraded=upgraded, event_at=trigger.get("event_at"),
            received_at=trigger.get("received_at"), signal_ids=[r["id"] for r in rows])

    # --- window closed without consensus

    async def flush_expired(self, now: Optional[datetime] = None) -> int:
        """Send held signals whose window ended with too few wallets. One notice per wallet and token."""
        async with self._get_lock():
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

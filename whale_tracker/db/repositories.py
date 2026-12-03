"""Repositories: every SQL read/write, grouped by aggregate.

Each repository holds a reference to the connection object (`DatabaseConnection`) and looks up its session
factory, dialect and insert helper on it at call time, so one pooled engine serves all of them.
Application code normally goes through the `Database` facade (`whale_tracker.db.database`), which exposes
each repository as an attribute (`db.wallets`, `db.events`, ...) and forwards the original method names.
"""
import hashlib
import json
from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional, Tuple

from sqlalchemy import and_, func, or_, select, tuple_, update
from sqlalchemy.ext.asyncio import AsyncSession

from whale_tracker.db.connection import DatabaseConnection
from whale_tracker.db.schema import (
    WALLET_FLAGS, AddressLabel, ConsensusAlert, RawEvent, Signal, SignalOutcome, Token, Trade, Transfer,
    Wallet, WalletFlag, WalletMetrics,
)
from whale_tracker.db.utils import as_utc, extract_tx_hash, row_to_dict, utcnow

_BATCH_INSERT_CHUNK = 500

# Queue claiming: a 'processing' row whose claim is older than this is presumed to belong to a dead worker
CLAIM_STALE_AFTER = timedelta(minutes=5)
CLAIM_MAX_ATTEMPTS = 5  # stale rows that already failed this many times are left alone (poison-pill guard)


# Outcome horizons: (how long after the signal, how late a sample may still be taken).
# DexScreener has no price history, so a sample taken much later than the horizon would be a lie: such
# outcomes are left NULL ("missed") instead of being filled with the wrong price.
OUTCOME_HORIZONS = {
    "1h": (timedelta(hours=1), timedelta(minutes=15)),
    "24h": (timedelta(hours=24), timedelta(hours=2)),
    "7d": (timedelta(days=7), timedelta(hours=12)),
}


class BaseRepository:
    """Shared plumbing: delegates session factory, dialect and dialect-aware INSERT to the connection.

    `_sessions` is resolved on the connection at every access (not cached), so swapping the session factory on
    the connection, as the tests do, applies to every repository.
    """

    def __init__(self, db: DatabaseConnection):
        self._db = db

    @property
    def _sessions(self):
        return self._db._sessions

    @property
    def dialect(self) -> str:
        return self._db.dialect

    def _insert(self, model):
        return self._db._insert(model)

    def wallet_lock_transaction(self, *, chain: str):
        return self._db.wallet_lock_transaction(chain=chain)


class WalletRepository(BaseRepository):
    """Watched wallets: registration, lookup, labels, scores and status."""

    async def add_wallet(self, address: str, chain: str, label: str = None, cluster: str = None,
                         added_by: Optional[int] = None) -> int:
        """Idempotent per (address, chain): the same address on another chain is a separate wallet."""
        address = address.lower()
        async with self._sessions() as session:
            await session.execute(
                self._insert(Wallet).values(address=address, chain=chain, label=label, cluster=cluster,
                                            added_by=added_by, status="active", added_at=utcnow(), updated_at=utcnow())
                .on_conflict_do_nothing(index_elements=["address", "chain"]))
            await session.commit()
            return (await session.execute(
                select(Wallet.id).where(Wallet.address == address, Wallet.chain == chain))).scalar_one()

    async def get_wallet(self, address: str, chain: str) -> Optional[Dict]:
        async with self._sessions() as session:
            wallet = (await session.execute(
                select(Wallet).where(Wallet.address == address.lower(), Wallet.chain == chain))).scalar_one_or_none()
            return row_to_dict(wallet) if wallet else None

    async def set_wallet_label(self, address: str, chain: str, label: Optional[str]) -> bool:
        async with self._sessions() as session:
            result = await session.execute(
                update(Wallet).where(Wallet.address == address.lower(), Wallet.chain == chain)
                .values(label=label, updated_at=utcnow()))
            await session.commit()
            return result.rowcount > 0

    async def get_wallets_by_address(self, address: str) -> List[Dict]:
        """Every chain this address is registered on (to resolve a command that omitted the chain)."""
        async with self._sessions() as session:
            wallets = (await session.execute(
                select(Wallet).where(Wallet.address == address.lower()).order_by(Wallet.chain))).scalars().all()
            return [row_to_dict(w) for w in wallets]

    async def get_wallet_by_id(self, wallet_id: int) -> Optional[Dict]:
        async with self._sessions() as session:
            wallet = (await session.execute(select(Wallet).where(Wallet.id == wallet_id))).scalar_one_or_none()
            return row_to_dict(wallet) if wallet else None

    async def update_wallet_score(self, wallet_id: int, score: float):
        async with self._sessions() as session:
            await session.execute(update(Wallet).where(Wallet.id == wallet_id).values(score=score, updated_at=utcnow()))
            await session.commit()

    async def set_wallet_status(self, address: str, chain: str, status: str) -> bool:
        """Changes only the wallet on `chain`. False if there is no such (address, chain)."""
        async with self._sessions() as session:
            result = await session.execute(
                update(Wallet).where(Wallet.address == address.lower(), Wallet.chain == chain)
                .values(status=status, updated_at=utcnow()))
            await session.commit()
            return result.rowcount > 0

    async def get_watchlist(self, status: str = "active", chain: Optional[str] = None) -> List[Dict]:
        """Wallets with this status, optionally only those on one chain."""
        query = select(Wallet).where(Wallet.status == status)
        if chain is not None:
            query = query.where(Wallet.chain == chain)
        async with self._sessions() as session:
            # NULLS LAST: Postgres sorts NULLs first on DESC, SQLite last; make both agree
            wallets = (await session.execute(
                query.order_by(Wallet.score.desc().nulls_last(), Wallet.id))).scalars().all()
            return [row_to_dict(w) for w in wallets]

    async def get_wallet_for_update(self, session: AsyncSession, wallet_id: int) -> Optional[Dict]:
        """Fetch and row-lock a wallet by id (`SELECT ... FOR UPDATE` on PostgreSQL) inside an open transaction."""
        stmt = select(Wallet).where(Wallet.id == wallet_id)
        if self.dialect == "postgresql":
            stmt = stmt.with_for_update()
        wallet = (await session.execute(stmt)).scalar_one_or_none()
        return row_to_dict(wallet) if wallet else None

    async def get_wallet_by_address_for_update(self, session: AsyncSession, address: str, chain: str) -> Optional[Dict]:
        """Fetch and row-lock a wallet by (address, chain) (`SELECT ... FOR UPDATE` on PostgreSQL)."""
        stmt = select(Wallet).where(Wallet.address == address.lower(), Wallet.chain == chain)
        if self.dialect == "postgresql":
            stmt = stmt.with_for_update()
        wallet = (await session.execute(stmt)).scalar_one_or_none()
        return row_to_dict(wallet) if wallet else None


class WalletFlagRepository(BaseRepository):
    """Noise flags (ping-pong, sybil clusters, MEV) attached to addresses."""

    async def upsert_wallet_flag(self, chain: str, address: str, flag: str, evidence: Optional[dict] = None,
                                 ttl: Optional[timedelta] = None) -> None:
        """Record (or re-hit) a noise flag. A re-hit bumps `hits`, refreshes evidence and extends the expiry."""
        if flag not in WALLET_FLAGS:
            raise ValueError(f"unknown wallet flag {flag!r}")
        now = utcnow()
        record = {"chain": chain, "address": address.lower(), "flag": flag, "hits": 1, "first_seen": now,
                  "last_seen": now, "evidence": json.dumps(evidence) if evidence is not None else None,
                  "expires_at": now + ttl if ttl else None}
        async with self._sessions() as session:
            await session.execute(
                self._insert(WalletFlag).values(**record)
                .on_conflict_do_update(
                    index_elements=["chain", "address", "flag"],
                    set_={"hits": WalletFlag.hits + 1, "last_seen": now, "evidence": record["evidence"],
                          "expires_at": record["expires_at"]}))
            await session.commit()

    async def get_flagged_addresses(self, chain: str, now: Optional[datetime] = None) -> Dict[str, List[str]]:
        """{address: [flags]} for flags that have not expired; used to warm in-memory blacklists at startup."""
        now = now or utcnow()
        async with self._sessions() as session:
            rows = (await session.execute(
                select(WalletFlag.address, WalletFlag.flag)
                .where(WalletFlag.chain == chain,
                       or_(WalletFlag.expires_at.is_(None), WalletFlag.expires_at > now)))).all()
        found: Dict[str, List[str]] = {}
        for address, flag in rows:
            found.setdefault(address, []).append(flag)
        return found


class WalletMetricsRepository(BaseRepository):
    """FIFO accounting results (one wallet_metrics row per wallet) and the dashboard overview."""

    async def get_wallet_metrics_for_update(self, session: AsyncSession, wallet_id: int) -> Optional[Dict]:
        """Fetch and row-lock a wallet's metrics row (`SELECT ... FOR UPDATE` on PostgreSQL)."""
        stmt = select(WalletMetrics).where(WalletMetrics.wallet_id == wallet_id)
        if self.dialect == "postgresql":
            stmt = stmt.with_for_update()
        row = (await session.execute(stmt)).scalar_one_or_none()
        return row_to_dict(row) if row else None

    async def upsert_wallet_metrics(self, wallet_id: int, chain: str,
                                    *, session: Optional[AsyncSession] = None, **values: Any) -> None:
        """Insert or overwrite the single wallet_metrics row of this wallet under row-level locks."""
        record = {"wallet_id": wallet_id, "chain": chain, "computed_at": utcnow(), **values}

        async def _run(s: AsyncSession) -> None:
            if self.dialect == "postgresql":
                # Consistent lock order: wallets row -> wallet_metrics row before writing
                await s.execute(select(Wallet.id).where(Wallet.id == wallet_id).with_for_update())
                await s.execute(select(WalletMetrics.id).where(WalletMetrics.wallet_id == wallet_id).with_for_update())
            await s.execute(
                self._insert(WalletMetrics).values(**record)
                .on_conflict_do_update(index_elements=["wallet_id"],
                                       set_={k: v for k, v in record.items() if k != "wallet_id"}))

        if session is not None:
            await _run(session)
            return
        async with self.wallet_lock_transaction(chain=chain) as s:
            await _run(s)

    async def get_wallet_metrics(self, wallet_id: int) -> Optional[Dict]:
        async with self._sessions() as session:
            row = (await session.execute(
                select(WalletMetrics).where(WalletMetrics.wallet_id == wallet_id))).scalar_one_or_none()
            return row_to_dict(row) if row else None

    async def get_wallet_overview(self) -> List[Dict]:
        """Every wallet (any status) with its FIFO metrics when they have been computed."""
        async with self._sessions() as session:
            rows = (await session.execute(
                select(Wallet.id, Wallet.address, Wallet.chain, Wallet.label, Wallet.status, Wallet.score,
                       WalletMetrics.total_realized_pnl, WalletMetrics.current_cost_basis, WalletMetrics.tokens_held,
                       WalletMetrics.tokens_tracked, WalletMetrics.trades_used, WalletMetrics.is_estimated_cost,
                       WalletMetrics.is_estimated_proceeds, WalletMetrics.oversold_tokens, WalletMetrics.computed_at)
                .select_from(Wallet).outerjoin(WalletMetrics, WalletMetrics.wallet_id == Wallet.id)
                .order_by(Wallet.chain, Wallet.score.desc().nulls_last(), Wallet.id))).mappings().all()
            return [dict(r) for r in rows]


class EventRepository(BaseRepository):
    """The durable webhook queue (raw_events): pending -> processing -> done / error."""

    async def save_raw_event(self, chain: str, payload: dict) -> Optional[int]:
        # The chain is part of the identity: a byte-identical payload on another network is a different event
        event_hash = hashlib.sha256(f"{chain}|{json.dumps(payload, sort_keys=True)}".encode()).hexdigest()
        async with self._sessions() as session:
            await session.execute(
                self._insert(RawEvent).values(event_hash=event_hash, chain=chain, tx_hash=extract_tx_hash(payload),
                                              payload=json.dumps(payload), status="pending", attempts=0,
                                              received_at=utcnow())
                .on_conflict_do_nothing(index_elements=["event_hash"]))
            await session.commit()
            return (await session.execute(select(RawEvent.id).where(RawEvent.event_hash == event_hash))).scalar_one_or_none()

    async def claim_pending_raw_events(self, limit: int = 10, worker_id: Optional[str] = None,
                                       stale_after: timedelta = CLAIM_STALE_AFTER,
                                       max_attempts: int = CLAIM_MAX_ATTEMPTS) -> List[Dict]:
        """
        Atomically take up to `limit` events for this worker and mark them 'processing'.

        Claimable: status 'pending', or 'processing' with a stale claim (the worker died) and fewer
        than `max_attempts` attempts. Returns only the rows THIS call claimed, so concurrent workers
        never receive the same event and a live worker's in-flight events are never handed out again.

        One statement = one transaction, committed immediately:
          PostgreSQL: UPDATE ... WHERE id IN (SELECT ... FOR UPDATE SKIP LOCKED) RETURNING *
              rows another transaction has locked are skipped instead of waited on or double-read.
          SQLite: the same statement without the lock clause (SQLite has no row locks). A write
              statement takes SQLite's exclusive write lock *before* it evaluates the sub-select,
              so concurrent claimers queue behind it (busy_timeout) and then see 'processing'.
        """
        now = utcnow()
        candidates = (
            select(RawEvent.id)
            .where(or_(
                RawEvent.status == "pending",
                and_(RawEvent.status == "processing",
                     RawEvent.claimed_at < now - stale_after,
                     RawEvent.attempts < max_attempts),
            ))
            .order_by(RawEvent.received_at.asc(), RawEvent.id.asc())
            .limit(limit)
        )
        if self.dialect == "postgresql":
            candidates = candidates.with_for_update(skip_locked=True)
        claimable = candidates.cte("claimable")  # row-locking CTEs are always materialized: locked exactly once

        stmt = (
            update(RawEvent)
            .where(RawEvent.id.in_(select(claimable.c.id)))
            .values(status="processing", claimed_at=now, worker_id=worker_id,
                    attempts=func.coalesce(RawEvent.attempts, 0) + 1)
            .returning(*RawEvent.__table__.c)
        )
        async with self._sessions() as session:
            rows = (await session.execute(stmt)).mappings().all()
            await session.commit()  # release the row locks right away
        return sorted((dict(r) for r in rows), key=lambda r: (r["received_at"] is None, r["received_at"], r["id"]))

    async def get_queue_stats(self) -> Dict[str, Any]:
        """Backlog numbers for monitoring: raw_events per status, age of the oldest pending one, held signals."""
        async with self._sessions() as session:
            by_status = dict((await session.execute(
                select(RawEvent.status, func.count()).group_by(RawEvent.status))).all())
            oldest = (await session.execute(
                select(func.min(RawEvent.received_at)).where(RawEvent.status == "pending"))).scalar()
            held = (await session.execute(
                select(func.count()).select_from(Signal).where(Signal.notify_state == "held"))).scalar_one()
        oldest = as_utc(oldest) if isinstance(oldest, datetime) else None
        return {"raw_events": by_status, "oldest_pending_age": (utcnow() - oldest).total_seconds() if oldest else 0.0,
                "signals_held": held}

    async def count_unfinished_raw_events(self) -> int:
        """Queue depth (pending + processing). Read-only: does not claim anything."""
        async with self._sessions() as session:
            return (await session.execute(
                select(func.count()).select_from(RawEvent).where(RawEvent.status.in_(("pending", "processing")))
            )).scalar_one()

    async def set_raw_event_tx_hash(self, event_id: int, tx_hash: str):
        async with self._sessions() as session:
            await session.execute(update(RawEvent).where(RawEvent.id == event_id).values(tx_hash=tx_hash))
            await session.commit()

    async def mark_raw_event(self, event_id: int, status: str, error: str = None):
        values: Dict[str, Any] = {"status": status}
        if status == "processing":
            values["attempts"] = RawEvent.attempts + 1
        else:
            values.update(error=error, processed_at=utcnow())
        async with self._sessions() as session:
            await session.execute(update(RawEvent).where(RawEvent.id == event_id).values(**values))
            await session.commit()


class TradeRepository(BaseRepository):
    """On-chain transfers, derived trades, opening balances and token decimals."""

    async def save_transfers(self, rows: list):
        """rows: tuples (chain, tx_hash, log_index, from, to, token, amount, decimals, timestamp)"""
        if not rows:
            return
        keys = ("chain", "tx_hash", "log_index", "from_addr", "to_addr", "token_addr", "amount", "decimals", "timestamp")
        records = [{**dict(zip(keys, row)), "timestamp": as_utc(row[8])} for row in rows]
        async with self._sessions() as session:
            await session.execute(
                self._insert(Transfer).on_conflict_do_nothing(index_elements=["chain", "tx_hash", "log_index"]),
                records)
            await session.commit()

    async def get_wallet_trades_for_update(
        self,
        session: AsyncSession,
        address: str,
        chain: str,
        token_addr: Optional[str] = None,
    ) -> List[Dict]:
        """Fetch and row-lock a wallet's recorded trades (`SELECT ... FOR UPDATE` on PostgreSQL), oldest first."""
        addr = address.lower()
        stmt = select(Trade).where(Trade.wallet_addr == addr, Trade.chain == chain)
        if token_addr:
            tok = token_addr.lower()
            stmt = stmt.where(or_(Trade.token_in == tok, Trade.token_out == tok))
        stmt = stmt.order_by(Trade.timestamp.asc().nulls_last(), Trade.id.asc())
        if self.dialect == "postgresql":
            stmt = stmt.with_for_update()
        trades = (await session.execute(stmt)).scalars().all()
        return [row_to_dict(t) for t in trades]

    async def save_trade(self, chain: str, tx_hash: str, wallet_addr: str, trade_type: str,
                         token_in: str, token_out: str, amount_in: str, amount_out: str,
                         price_usd: float, value_usd: float, price_source: str = None,
                         liquidity_usd: float = None, confidence: str = "none",
                         timestamp: datetime = None, block_number: Optional[int] = None,
                         *, session: Optional[AsyncSession] = None) -> Optional[int]:
        """Returns the new trade id, or None if this (chain, tx, wallet) trade is already stored."""
        addr = wallet_addr.lower()

        async def _run(s: AsyncSession) -> Optional[int]:
            if self.dialect == "postgresql":
                # Row-lock the watched wallet (if registered) so concurrent webhooks for the same wallet serialize
                await s.execute(
                    select(Wallet.id).where(Wallet.address == addr, Wallet.chain == chain).with_for_update()
                )
            result = await s.execute(
                self._insert(Trade).values(
                    chain=chain, tx_hash=tx_hash, wallet_addr=addr, trade_type=trade_type,
                    token_in=token_in, token_out=token_out, amount_in=amount_in, amount_out=amount_out,
                    price_usd=price_usd, value_usd=value_usd, price_source=price_source,
                    liquidity_usd=liquidity_usd, confidence=confidence, timestamp=as_utc(timestamp) or utcnow(),
                    block_number=block_number)
                .on_conflict_do_nothing(index_elements=["chain", "tx_hash", "wallet_addr"])
                .returning(Trade.id))
            return result.scalar_one_or_none()

        if session is not None:
            return await _run(session)
        async with self.wallet_lock_transaction(chain=chain) as s:
            return await _run(s)

    async def save_trades_batch(
        self,
        trades: List[Dict[str, Any]],
        *,
        session: Optional[AsyncSession] = None,
    ) -> int:
        """Bulk-insert multiple trades in a single transaction, returning the number of newly inserted rows."""
        if not trades:
            return 0

        deduped: List[Dict[str, Any]] = []
        seen_keys = set()
        now_default = utcnow()
        for t in trades:
            chain = t["chain"]
            tx_hash = t["tx_hash"]
            addr = t["wallet_addr"].lower()
            k = (chain, tx_hash, addr)
            if k in seen_keys:
                continue
            seen_keys.add(k)
            deduped.append({
                "chain": chain,
                "tx_hash": tx_hash,
                "wallet_addr": addr,
                "trade_type": t["trade_type"],
                "token_in": t["token_in"],
                "token_out": t["token_out"],
                "amount_in": t["amount_in"],
                "amount_out": t["amount_out"],
                "price_usd": t.get("price_usd"),
                "value_usd": t.get("value_usd"),
                "price_source": t.get("price_source"),
                "liquidity_usd": t.get("liquidity_usd"),
                "confidence": t.get("confidence", "none"),
                "timestamp": as_utc(t.get("timestamp")) or now_default,
                "block_number": t.get("block_number"),
            })

        primary_chain = deduped[0]["chain"]
        wallet_keys = sorted({(r["chain"], r["wallet_addr"]) for r in deduped})

        async def _run(s: AsyncSession) -> int:
            if self.dialect == "postgresql" and wallet_keys:
                await s.execute(
                    select(Wallet.id)
                    .where(tuple_(Wallet.chain, Wallet.address).in_(wallet_keys))
                    .order_by(Wallet.id.asc())
                    .with_for_update()
                )
            inserted = 0
            for i in range(0, len(deduped), _BATCH_INSERT_CHUNK):
                chunk = deduped[i : i + _BATCH_INSERT_CHUNK]
                res = await s.execute(
                    self._insert(Trade)
                    .values(chunk)
                    .on_conflict_do_nothing(index_elements=["chain", "tx_hash", "wallet_addr"])
                    .returning(Trade.id)
                )
                inserted += len(res.scalars().all())
            return inserted

        if session is not None:
            return await _run(session)
        async with self.wallet_lock_transaction(chain=primary_chain) as s:
            return await _run(s)

    async def set_opening_balances_batch(
        self,
        address: str,
        chain: str,
        *,
        upserts: List[Dict[str, Any]],
        remove_tokens: List[str],
        session: Optional[AsyncSession] = None,
    ) -> None:
        """Batch-replace and/or delete opening balance rows for a wallet across multiple tokens in one transaction."""
        if not upserts and not remove_tokens:
            return
        addr = address.lower()
        remove_hashes = [f"opening-balance:{tok.lower()}" for tok in remove_tokens if tok]
        upsert_rows = []
        for item in upserts:
            tok = item["token"].lower()
            upsert_rows.append({
                "chain": chain,
                "tx_hash": f"opening-balance:{tok}",
                "wallet_addr": addr,
                "trade_type": "deposit",
                "token_in": "",
                "token_out": tok,
                "amount_in": "0",
                "amount_out": str(item["amount_raw"]),
                "price_usd": item.get("price_usd"),
                "value_usd": item.get("value_usd"),
                "price_source": "opening_balance",
                "liquidity_usd": None,
                "confidence": "low",
                "timestamp": as_utc(item["when"]),
            })
        all_hashes = sorted(set(remove_hashes) | {r["tx_hash"] for r in upsert_rows})

        async def _run(s: AsyncSession) -> None:
            if self.dialect == "postgresql":
                await s.execute(
                    select(Wallet.id).where(Wallet.address == addr, Wallet.chain == chain).with_for_update()
                )
                if all_hashes:
                    await s.execute(
                        select(Trade.id)
                        .where(Trade.chain == chain, Trade.wallet_addr == addr, Trade.tx_hash.in_(all_hashes))
                        .order_by(Trade.id.asc())
                        .with_for_update()
                    )
            if remove_hashes:
                await s.execute(
                    Trade.__table__.delete().where(
                        Trade.chain == chain,
                        Trade.wallet_addr == addr,
                        Trade.tx_hash.in_(remove_hashes),
                    )
                )
            for i in range(0, len(upsert_rows), _BATCH_INSERT_CHUNK):
                chunk = upsert_rows[i : i + _BATCH_INSERT_CHUNK]
                ins = self._insert(Trade).values(chunk)
                await s.execute(
                    ins.on_conflict_do_update(
                        index_elements=["chain", "tx_hash", "wallet_addr"],
                        set_={
                            "amount_out": ins.excluded.amount_out,
                            "price_usd": ins.excluded.price_usd,
                            "value_usd": ins.excluded.value_usd,
                            "timestamp": ins.excluded.timestamp,
                        },
                    )
                )

        if session is not None:
            await _run(session)
            return
        async with self.wallet_lock_transaction(chain=chain) as s:
            await _run(s)

    async def get_wallet_trades(self, address: str, chain: str) -> List[Dict]:
        """A wallet's recorded trades on one chain (swaps, deposits, withdrawals, bridges), oldest first."""
        async with self._sessions() as session:
            trades = (await session.execute(
                select(Trade).where(Trade.wallet_addr == address.lower(), Trade.chain == chain)
                .order_by(Trade.timestamp.asc().nulls_last(), Trade.id.asc()))).scalars().all()
            return [row_to_dict(t) for t in trades]

    async def set_opening_balance(self, address: str, chain: str, token: str, amount_raw: Optional[int],
                                  price_usd: Optional[float], value_usd: Optional[float], when: datetime,
                                  *, session: Optional[AsyncSession] = None) -> None:
        """
        Record that the wallet already held `amount_raw` of `token` before its recorded history began (None or 0
        removes the record). One row per (wallet, token), replaced atomically under row-level locks.
        """
        addr = address.lower()
        tok = token.lower()
        tx_hash = f"opening-balance:{tok}"

        async def _run(s: AsyncSession) -> None:
            if self.dialect == "postgresql":
                # Consistent lock order: parent wallet row first, then existing opening-balance trade row
                await s.execute(
                    select(Wallet.id).where(Wallet.address == addr, Wallet.chain == chain).with_for_update()
                )
                await s.execute(
                    select(Trade.id)
                    .where(Trade.chain == chain, Trade.wallet_addr == addr, Trade.tx_hash == tx_hash)
                    .with_for_update()
                )
            if amount_raw and amount_raw > 0:
                values = dict(
                    chain=chain, tx_hash=tx_hash, wallet_addr=addr, trade_type="deposit",
                    token_in="", token_out=tok, amount_in="0", amount_out=str(amount_raw),
                    price_usd=price_usd, value_usd=value_usd, price_source="opening_balance",
                    liquidity_usd=None, confidence="low", timestamp=as_utc(when),
                )
                await s.execute(
                    self._insert(Trade).values(**values)
                    .on_conflict_do_update(
                        index_elements=["chain", "tx_hash", "wallet_addr"],
                        set_={k: v for k, v in values.items() if k not in ("chain", "tx_hash", "wallet_addr")},
                    )
                )
            else:
                await s.execute(Trade.__table__.delete().where(
                    Trade.chain == chain, Trade.wallet_addr == addr, Trade.tx_hash == tx_hash))

        if session is not None:
            await _run(session)
            return
        async with self.wallet_lock_transaction(chain=chain) as s:
            await _run(s)

    async def get_token_decimals(self, chain: str, token_addrs: List[str],
                                 *, session: Optional[AsyncSession] = None) -> Dict[str, int]:
        """Decimals we have actually observed on `chain` (from stored transfers, then the tokens table)."""
        wanted = {a.lower() for a in token_addrs if a}
        found: Dict[str, int] = {}
        if not wanted:
            return found

        async def _run(s: AsyncSession) -> None:
            for addr, decimals in (await s.execute(
                    select(Transfer.token_addr, func.max(Transfer.decimals))
                    .where(Transfer.chain == chain, Transfer.token_addr.in_(wanted), Transfer.decimals.is_not(None))
                    .group_by(Transfer.token_addr))).all():
                found[addr] = decimals
            for addr, decimals in (await s.execute(
                    select(Token.contract_addr, Token.decimals)
                    .where(Token.chain == chain, Token.contract_addr.in_(wanted - set(found)),
                           Token.decimals.is_not(None)))).all():
                found[addr] = decimals

        if session is not None:
            await _run(session)
            return found
        async with self._sessions() as s:
            await _run(s)
        return found


class SignalRepository(BaseRepository):
    """Signals produced by the engine, their lifecycle state and the weekly report rows."""

    async def get_recent_signals(self, limit: int = 50) -> List[Dict]:
        async with self._sessions() as session:
            rows = (await session.execute(
                select(Signal.id, Signal.sent_at, Signal.chain, Signal.level, Signal.side, Signal.token_addr,
                       Signal.value_usd_total, Signal.price_at_signal, Signal.score, Signal.notify_state,
                       Wallet.address.label("wallet_addr"))
                .select_from(Signal).outerjoin(Wallet, Wallet.id == Signal.wallet_id)
                .order_by(Signal.sent_at.desc(), Signal.id.desc()).limit(limit))).mappings().all()
            return [dict(r) for r in rows]

    async def save_signal(self, wallet_id: int, chain: str, token_addr: str, side: str,
                          signal_type: str, score: float, level: str, message: str,
                          price_at_signal: float, value_usd_total: float,
                          event_at: Optional[datetime] = None, received_at: Optional[datetime] = None,
                          tx_hash: Optional[str] = None) -> int:
        if token_addr.upper() != "NATIVE":  # the native coin is a sentinel, not an address
            token_addr = token_addr.lower()
        signal = Signal(wallet_id=wallet_id, chain=chain, token_addr=token_addr, side=side, signal_type=signal_type,
                        score=score, level=level, message=message, price_at_signal=price_at_signal,
                        value_usd_total=value_usd_total, sent_at=utcnow(), event_at=as_utc(event_at),
                        received_at=as_utc(received_at), tx_hash=tx_hash)
        async with self._sessions() as session:
            session.add(signal)
            await session.commit()
            return signal.id

    async def count_recent_signals(self, wallet_id: int, hours: float = 1.0) -> int:
        cutoff = utcnow() - timedelta(hours=hours)
        async with self._sessions() as session:
            return (await session.execute(
                select(func.count()).select_from(Signal).where(Signal.wallet_id == wallet_id, Signal.sent_at > cutoff)
            )).scalar_one()

    async def set_signal_state(self, signal_ids: List[int], state: str, now: Optional[datetime] = None) -> None:
        if not signal_ids:
            return
        async with self._sessions() as session:
            await session.execute(update(Signal).where(Signal.id.in_(signal_ids))
                                  .values(notify_state=state, notified_at=as_utc(now) or utcnow()))
            await session.commit()

    async def get_report_rows(self, since: datetime) -> List[Dict]:
        """Every signal since `since` with its wallet and measured outcomes (raw % price change per horizon)."""
        async with self._sessions() as session:
            rows = (await session.execute(
                select(Signal.id, Signal.sent_at, Signal.chain, Signal.token_addr, Signal.side, Signal.level,
                       Signal.value_usd_total, Signal.price_at_signal,
                       Wallet.address.label("wallet_addr"), Wallet.label.label("wallet_label"),
                       SignalOutcome.price_1h, SignalOutcome.price_24h, SignalOutcome.price_7d,
                       SignalOutcome.pct_1h, SignalOutcome.pct_24h, SignalOutcome.pct_7d)
                .select_from(Signal)
                .outerjoin(Wallet, Wallet.id == Signal.wallet_id)
                .outerjoin(SignalOutcome, SignalOutcome.signal_id == Signal.id)
                .where(Signal.sent_at >= as_utc(since))
                .order_by(Signal.sent_at.desc())
            )).mappings().all()
            return [dict(r) for r in rows]


class OutcomeRepository(BaseRepository):
    """Outcome tracking: the price 1h / 24h / 7d after each signal."""

    async def upsert_signal_outcome(self, signal_id: int, price_1h: float = None,
                                    price_24h: float = None, price_7d: float = None):
        """Create the outcome row at signal time; later calls fill in whichever prices are given."""
        values = {k: v for k, v in (("price_1h", price_1h), ("price_24h", price_24h), ("price_7d", price_7d))
                  if v is not None}
        async with self._sessions() as session:
            await session.execute(
                self._insert(SignalOutcome).values(signal_id=signal_id, created_at=utcnow(), updated_at=utcnow())
                .on_conflict_do_nothing(index_elements=["signal_id"]))
            if values:
                await session.execute(
                    update(SignalOutcome).where(SignalOutcome.signal_id == signal_id)
                    .values(**values, updated_at=utcnow()))
            await session.commit()

    @staticmethod
    def _outcome_columns(horizon: str):
        if horizon not in OUTCOME_HORIZONS:
            raise ValueError(f"unknown horizon {horizon!r}; expected one of {list(OUTCOME_HORIZONS)}")
        return getattr(SignalOutcome, f"price_{horizon}"), getattr(SignalOutcome, f"pct_{horizon}")

    async def get_due_outcomes(self, horizon: str, now: Optional[datetime] = None, limit: int = 500) -> List[Dict]:
        """Signals whose `horizon` price is still missing, due (old enough), and not yet too late to sample."""
        price_col, _ = self._outcome_columns(horizon)
        delay, grace = OUTCOME_HORIZONS[horizon]
        now = as_utc(now) or utcnow()
        async with self._sessions() as session:
            rows = (await session.execute(
                select(SignalOutcome.signal_id, Signal.chain, Signal.token_addr, Signal.side,
                       Signal.price_at_signal, Signal.sent_at)
                .join(Signal, Signal.id == SignalOutcome.signal_id)
                .where(price_col.is_(None),
                       Signal.sent_at <= now - delay,
                       Signal.sent_at > now - delay - grace)
                .order_by(Signal.sent_at.asc()).limit(limit)
            )).mappings().all()
            return [dict(r) for r in rows]

    async def record_outcome(self, signal_id: int, horizon: str, price: float, pct: Optional[float]) -> bool:
        """Store the horizon price and % change. Never overwrites an existing value (safe to race or repeat)."""
        price_col, pct_col = self._outcome_columns(horizon)
        async with self._sessions() as session:
            result = await session.execute(
                update(SignalOutcome)
                .where(SignalOutcome.signal_id == signal_id, price_col.is_(None))
                .values({price_col.key: price, pct_col.key: pct, "updated_at": utcnow()}))
            await session.commit()
            return result.rowcount > 0


class ConsensusRepository(BaseRepository):
    """Aggregation window and consensus alerts (several wallets, one token, one window)."""

    async def get_recent_consensus(self, limit: int = 50) -> List[Dict]:
        async with self._sessions() as session:
            rows = (await session.execute(
                select(ConsensusAlert).order_by(ConsensusAlert.created_at.desc(), ConsensusAlert.id.desc()).limit(limit)
            )).scalars().all()
            return [row_to_dict(r) for r in rows]

    _WINDOW_COLUMNS = (Signal.id, Signal.wallet_id, Signal.chain, Signal.token_addr, Signal.side, Signal.level,
                       Signal.score, Signal.value_usd_total, Signal.price_at_signal, Signal.message,
                       Signal.notify_state, Signal.sent_at, Signal.event_at, Signal.received_at,
                       Signal.tx_hash)

    async def get_window_signals(self, chain: str, token_addr: str, side: str, since: datetime) -> List[Dict]:
        """All signals for (chain, token, side) since `since`, with each wallet's address and trust score."""
        async with self._sessions() as session:
            rows = (await session.execute(
                select(*self._WINDOW_COLUMNS, Wallet.address.label("wallet_addr"), Wallet.score.label("wallet_score"))
                .select_from(Signal).outerjoin(Wallet, Wallet.id == Signal.wallet_id)
                .where(Signal.chain == chain, Signal.token_addr == token_addr, Signal.side == side,
                       Signal.sent_at >= as_utc(since))
                .order_by(Signal.sent_at.asc(), Signal.id.asc())
            )).mappings().all()
            return [dict(r) for r in rows]

    async def claim_signals(self, chain: str, token_addr: str, side: str, since: datetime, now: datetime,
                            from_state: str, to_state: str) -> List[int]:
        """Atomically move matching signals from_state -> to_state; returns the ids THIS call moved."""
        async with self._sessions() as session:
            ids = (await session.execute(
                update(Signal)
                .where(Signal.chain == chain, Signal.token_addr == token_addr, Signal.side == side,
                       Signal.notify_state == from_state, Signal.sent_at >= as_utc(since))
                .values(notify_state=to_state, notified_at=as_utc(now))
                .returning(Signal.id))).scalars().all()
            await session.commit()
            return sorted(ids)

    async def claim_expired_held(self, cutoff: datetime, now: datetime, limit: int = 500) -> List[Dict]:
        """Held signals older than `cutoff` (their window closed without consensus) -> 'sent'; returns them."""
        async with self._sessions() as session:
            expired = select(Signal.id).where(Signal.notify_state == "held", Signal.sent_at < as_utc(cutoff)) \
                .order_by(Signal.sent_at.asc(), Signal.id.asc()).limit(limit).cte("expired")
            ids = (await session.execute(
                update(Signal).where(Signal.id.in_(select(expired.c.id)))
                .values(notify_state="sent", notified_at=as_utc(now)).returning(Signal.id))).scalars().all()
            rows = []
            if ids:
                rows = (await session.execute(
                    select(*self._WINDOW_COLUMNS, Wallet.address.label("wallet_addr"), Wallet.score.label("wallet_score"))
                    .select_from(Signal).outerjoin(Wallet, Wallet.id == Signal.wallet_id)
                    .where(Signal.id.in_(ids)).order_by(Signal.sent_at.asc(), Signal.id.asc()))).mappings().all()
            await session.commit()
            return [dict(r) for r in rows]

    async def latest_consensus(self, chain: str, token_addr: str, side: str, since: datetime) -> Optional[Dict]:
        async with self._sessions() as session:
            alert = (await session.execute(
                select(ConsensusAlert)
                .where(ConsensusAlert.chain == chain, ConsensusAlert.token_addr == token_addr,
                       ConsensusAlert.side == side, ConsensusAlert.created_at >= as_utc(since))
                .order_by(ConsensusAlert.created_at.desc(), ConsensusAlert.id.desc()).limit(1)
            )).scalar_one_or_none()
            return row_to_dict(alert) if alert else None

    async def save_consensus_alert(self, group_key: str, chain: str, token_addr: str, side: str, strength: str,
                                   strength_score: float, wallet_count: int, total_usd: float,
                                   wallets: List[str], created_at: datetime) -> bool:
        """True if this (group, strength) was new. The unique constraint makes a strength announce-once."""
        async with self._sessions() as session:
            new_id = (await session.execute(
                self._insert(ConsensusAlert).values(
                    group_key=group_key, chain=chain, token_addr=token_addr, side=side, strength=strength,
                    strength_score=strength_score, wallet_count=wallet_count, total_usd=total_usd,
                    wallets=",".join(wallets), created_at=as_utc(created_at))
                .on_conflict_do_nothing(index_elements=["group_key", "strength"])
                .returning(ConsensusAlert.id))).scalar_one_or_none()
            await session.commit()
            return new_id is not None

    async def load_aggregation_windows_batch(
        self,
        keys: List[Tuple[str, str, str]],
        since: datetime,
        *,
        hold_signal_ids: Optional[List[int]] = None,
        now: Optional[datetime] = None,
    ) -> Tuple[Dict[Tuple[str, str, str], List[Dict]], Dict[Tuple[str, str, str], Optional[Dict]]]:
        """Mark incoming signals 'held' and batch-load window signals + latest consensus for all `keys` in one session."""
        windows: Dict[Tuple[str, str, str], List[Dict]] = {k: [] for k in keys}
        latest_map: Dict[Tuple[str, str, str], Optional[Dict]] = {k: None for k in keys}
        if not keys and not hold_signal_ids:
            return windows, latest_map

        since_utc = as_utc(since)
        now_utc = as_utc(now) or utcnow()
        async with self._sessions() as session:
            async with session.begin():
                if hold_signal_ids:
                    await session.execute(
                        update(Signal)
                        .where(Signal.id.in_(hold_signal_ids))
                        .values(notify_state="held", notified_at=now_utc)
                    )
                if keys:
                    sig_rows = (await session.execute(
                        select(*self._WINDOW_COLUMNS, Wallet.address.label("wallet_addr"), Wallet.score.label("wallet_score"))
                        .select_from(Signal)
                        .outerjoin(Wallet, Wallet.id == Signal.wallet_id)
                        .where(
                            Signal.sent_at >= since_utc,
                            tuple_(Signal.chain, Signal.token_addr, Signal.side).in_(keys),
                        )
                        .order_by(Signal.sent_at.asc(), Signal.id.asc())
                    )).mappings().all()
                    for r in sig_rows:
                        k = (r["chain"], r["token_addr"], r["side"])
                        windows.setdefault(k, []).append(dict(r))

                    cons_rows = (await session.execute(
                        select(ConsensusAlert)
                        .where(
                            ConsensusAlert.created_at >= since_utc,
                            tuple_(ConsensusAlert.chain, ConsensusAlert.token_addr, ConsensusAlert.side).in_(keys),
                        )
                        .order_by(ConsensusAlert.created_at.desc(), ConsensusAlert.id.desc())
                    )).scalars().all()
                    for alert in cons_rows:
                        k = (alert.chain, alert.token_addr, alert.side)
                        if latest_map.get(k) is None:
                            latest_map[k] = row_to_dict(alert)

        return windows, latest_map

    async def apply_aggregation_decisions_batch(
        self,
        *,
        state_updates: Dict[str, List[int]],
        claim_keys: List[Tuple[str, str, str]],
        consensus_rows: List[Dict[str, Any]],
        since: datetime,
        now: datetime,
    ) -> Tuple[Dict[Tuple[str, str, str], List[int]], set]:
        """Persist signal state updates, 'held'->'consensus' claims, and consensus alerts in one transaction."""
        claimed_by_key: Dict[Tuple[str, str, str], List[int]] = {k: [] for k in claim_keys}
        inserted_alerts: set = set()
        if not state_updates and not claim_keys and not consensus_rows:
            return claimed_by_key, inserted_alerts

        since_utc = as_utc(since)
        now_utc = as_utc(now)
        async with self._sessions() as session:
            async with session.begin():
                for target_state, ids in state_updates.items():
                    if ids:
                        await session.execute(
                            update(Signal)
                            .where(Signal.id.in_(ids))
                            .values(notify_state=target_state, notified_at=now_utc)
                        )

                if claim_keys:
                    claimed_rows = (await session.execute(
                        update(Signal)
                        .where(
                            Signal.notify_state == "held",
                            Signal.sent_at >= since_utc,
                            tuple_(Signal.chain, Signal.token_addr, Signal.side).in_(claim_keys),
                        )
                        .values(notify_state="consensus", notified_at=now_utc)
                        .returning(Signal.id, Signal.chain, Signal.token_addr, Signal.side)
                    )).all()
                    for sid, ch, tok, sd in claimed_rows:
                        claimed_by_key.setdefault((ch, tok, sd), []).append(sid)

                valid_consensus = [
                    row["record"]
                    for row in consensus_rows
                    if not row["requires_claim"] or bool(claimed_by_key.get(row["key"]))
                ]
                if valid_consensus:
                    ins_rows = (await session.execute(
                        self._insert(ConsensusAlert)
                        .values(valid_consensus)
                        .on_conflict_do_nothing(index_elements=["group_key", "strength"])
                        .returning(ConsensusAlert.group_key, ConsensusAlert.strength)
                    )).all()
                    inserted_alerts = {(gk, st) for gk, st in ins_rows}

        return claimed_by_key, inserted_alerts


class TokenRepository(BaseRepository):
    """Token metadata and address labels."""

    async def save_token(self, contract_addr: str, chain: str, symbol: str = None, decimals: int = None):
        async with self._sessions() as session:
            await session.execute(
                self._insert(Token).values(contract_addr=contract_addr.lower(), chain=chain, symbol=symbol,
                                           decimals=decimals)
                .on_conflict_do_nothing(index_elements=["chain", "contract_addr"]))
            await session.commit()

    async def get_token(self, contract_addr: str, chain: str) -> Optional[Dict]:
        async with self._sessions() as session:
            token = (await session.execute(
                select(Token).where(Token.contract_addr == contract_addr.lower(), Token.chain == chain)
            )).scalar_one_or_none()
            return row_to_dict(token) if token else None

    async def upsert_label(self, address: str, label_type: str, label: str, chain: str = None):
        stmt = self._insert(AddressLabel).values(address=address.lower(), label_type=label_type, label=label, chain=chain)
        async with self._sessions() as session:
            await session.execute(stmt.on_conflict_do_update(
                index_elements=["address"],
                set_={"label_type": label_type, "label": label, "chain": chain}))
            await session.commit()

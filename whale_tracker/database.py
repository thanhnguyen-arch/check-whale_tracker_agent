"""Async database layer (SQLAlchemy 2.x).

Production: PostgreSQL (Supabase) via asyncpg. Local dev and tests: SQLite via aiosqlite.
The same models and queries run on both, so the whole test suite exercises real SQL without a server.
"""
import hashlib
import json
import logging
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional

from sqlalchemy import (
    BigInteger, Boolean, CheckConstraint, DateTime, Float, ForeignKey, Index, Integer, String, Text,
    MetaData, UniqueConstraint, and_, event, false, func, inspect, or_, select, text, update,
)
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.engine import URL, make_url
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column
from sqlalchemy.schema import CreateTable
from sqlalchemy.pool import NullPool

logger = logging.getLogger(__name__)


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


def utcnow() -> datetime:
    """Timezone-aware UTC now (the naive-UTC helper in datetime is deprecated)."""
    return datetime.now(timezone.utc)


def as_utc(dt: Optional[datetime]) -> Optional[datetime]:
    """Normalize to aware UTC. Naive values (e.g. from test payloads) are taken to already be UTC."""
    if dt is None:
        return None
    return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)


def extract_tx_hash(payload: dict) -> Optional[str]:
    """First activity's tx hash (lowercased) from an Alchemy ADDRESS_ACTIVITY payload, or None."""
    try:
        for activity in payload.get("event", {}).get("activity", []):
            if activity.get("hash"):
                return activity["hash"].lower()
    except AttributeError:
        pass
    return None


# ----------------------------------------------------------------------------- connection

def to_async_url(url: str) -> str:
    """
    Make any supported URL use an async driver:
      postgresql:// or postgres://  ->  postgresql+asyncpg://
      sqlite:///x.db                ->  sqlite+aiosqlite:///x.db
      a bare filesystem path        ->  sqlite+aiosqlite:///<path>
    URLs that already name a driver are left alone.
    """
    if "://" not in url:
        return f"sqlite+aiosqlite:///{url}"
    for prefix in ("postgresql://", "postgres://"):
        if url.startswith(prefix):
            return "postgresql+asyncpg://" + url[len(prefix):]
    if url.startswith("sqlite://"):
        return "sqlite+aiosqlite://" + url[len("sqlite://"):]
    return url


def _is_pgbouncer(url: URL) -> bool:
    """Supabase's pooler (port 6543) runs pgbouncer in transaction mode: no prepared statements."""
    return url.port == 6543 or "pooler.supabase.com" in (url.host or "")


def build_engine_config(url: str):
    """(URL, create_async_engine kwargs) for a database URL."""
    parsed = make_url(to_async_url(url))

    if parsed.get_backend_name() == "sqlite":
        # One short-lived connection per operation: safe across event loops and with SQLite's file locking
        return parsed, {"poolclass": NullPool}

    kwargs: Dict[str, Any] = {
        "pool_size": 10,
        "max_overflow": 20,
        "pool_pre_ping": True,   # drop connections Supabase closed while idle
        "pool_recycle": 1800,    # and refresh before any server-side idle timeout
    }
    if _is_pgbouncer(parsed):
        parsed = parsed.update_query_dict({"prepared_statement_cache_size": "0"})
        kwargs["connect_args"] = {
            "statement_cache_size": 0,
            "prepared_statement_name_func": lambda: f"__asyncpg_{uuid.uuid4()}__",
        }
    return parsed, kwargs


# ----------------------------------------------------------------------------- models

class Base(DeclarativeBase):
    pass


def _ts(**kw):
    """Timestamptz column, filled with an aware UTC time by the app (and by the DB if a row is inserted raw)."""
    return mapped_column(DateTime(timezone=True), default=utcnow, server_default=func.now(), **kw)


class Wallet(Base):
    """A watched address ON A CHAIN: the same 0x address on two networks is two independent wallets."""
    __tablename__ = "wallets"
    __table_args__ = (UniqueConstraint("address", "chain", name="uq_wallets_address_chain"),)
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    address: Mapped[str] = mapped_column(String, nullable=False)
    chain: Mapped[str] = mapped_column(String, nullable=False)
    label: Mapped[Optional[str]] = mapped_column(String)
    cluster: Mapped[Optional[str]] = mapped_column(String)
    score: Mapped[Optional[float]] = mapped_column(Float)
    status: Mapped[Optional[str]] = mapped_column(String, default="active", server_default="active")
    added_by: Mapped[Optional[int]] = mapped_column(BigInteger)  # Telegram user id (64-bit: ids exceed 2**31)
    added_at: Mapped[Optional[datetime]] = _ts()
    updated_at: Mapped[Optional[datetime]] = _ts(onupdate=utcnow)


class WalletStats(Base):
    __tablename__ = "wallet_stats"
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    wallet_id: Mapped[int] = mapped_column(ForeignKey("wallets.id"), nullable=False)
    win_rate: Mapped[Optional[float]] = mapped_column(Float)
    profit_factor: Mapped[Optional[float]] = mapped_column(Float)
    drawdown: Mapped[Optional[float]] = mapped_column(Float)
    num_trades: Mapped[Optional[int]] = mapped_column(Integer)
    period: Mapped[Optional[str]] = mapped_column(String)
    updated_at: Mapped[Optional[datetime]] = _ts(onupdate=utcnow)


class WalletMetrics(Base):
    """FIFO accounting result for one wallet (one row, overwritten on every recalculation)."""
    __tablename__ = "wallet_metrics"
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    wallet_id: Mapped[int] = mapped_column(ForeignKey("wallets.id"), nullable=False, unique=True)
    chain: Mapped[str] = mapped_column(String, nullable=False)
    total_realized_pnl: Mapped[float] = mapped_column(Float, nullable=False, default=0.0, server_default="0")  # USD
    current_cost_basis: Mapped[float] = mapped_column(Float, nullable=False, default=0.0, server_default="0")  # USD, open positions
    # Data-quality flags for whoever consumes these numbers (dashboards, AI agents)
    is_estimated_cost: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default=false())
    is_estimated_proceeds: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, server_default=false())
    oversold_tokens: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default="0")
    tokens_tracked: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default="0")
    tokens_held: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default="0")  # with a balance > 0
    trades_used: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default="0")
    skipped_legs: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default="0")
    # v11 smart-money metrics. win_rate = winning_trades / closed_trades (a closed trade = a FIFO sale lot with
    # ROI > 0 counted as a win); NULL while closed_trades == 0, so "no data" is never mistaken for 0%.
    closed_trades: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default="0")
    winning_trades: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default="0")
    win_rate: Mapped[Optional[float]] = mapped_column(Float)
    avg_holding_seconds: Mapped[Optional[float]] = mapped_column(Float)   # buy -> matching FIFO sale
    early_entries: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default="0")  # buys within N blocks of LP creation
    computed_at: Mapped[Optional[datetime]] = _ts(onupdate=utcnow)


class RawEvent(Base):
    """Durable webhook queue: pending -> processing -> done / error."""
    __tablename__ = "raw_events"
    __table_args__ = (
        Index("idx_raw_events_tx", "tx_hash"),
        Index("idx_raw_events_status_received", "status", "received_at"),
    )
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    event_hash: Mapped[str] = mapped_column(String, unique=True, nullable=False)
    chain: Mapped[str] = mapped_column(String, nullable=False)
    tx_hash: Mapped[Optional[str]] = mapped_column(String)
    payload: Mapped[str] = mapped_column(Text, nullable=False)
    status: Mapped[Optional[str]] = mapped_column(String, default="pending", server_default="pending")
    attempts: Mapped[Optional[int]] = mapped_column(Integer, default=0, server_default="0")
    error: Mapped[Optional[str]] = mapped_column(Text)
    received_at: Mapped[Optional[datetime]] = _ts()
    claimed_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))  # when a worker took it
    worker_id: Mapped[Optional[str]] = mapped_column(String)                          # which worker
    processed_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))


class Transfer(Base):
    __tablename__ = "transfers"
    __table_args__ = (UniqueConstraint("chain", "tx_hash", "log_index"),)
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    chain: Mapped[str] = mapped_column(String, nullable=False)
    tx_hash: Mapped[str] = mapped_column(String, nullable=False)
    # Synthetic indexes are 56-bit hashes: a 32-bit INTEGER (Postgres) would overflow
    log_index: Mapped[int] = mapped_column(BigInteger, nullable=False)
    from_addr: Mapped[str] = mapped_column(String, nullable=False)
    to_addr: Mapped[str] = mapped_column(String, nullable=False)
    token_addr: Mapped[str] = mapped_column(String, nullable=False)
    amount: Mapped[str] = mapped_column(String, nullable=False)
    decimals: Mapped[Optional[int]] = mapped_column(Integer)
    timestamp: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))


class Trade(Base):
    __tablename__ = "trades"
    __table_args__ = (
        UniqueConstraint("chain", "tx_hash", "wallet_addr"),
        Index("idx_trades_wallet_token", "wallet_addr", "token_out"),
        Index("idx_trades_token_block", "chain", "token_out", "block_number"),  # "who bought first after LP add"
    )
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    chain: Mapped[str] = mapped_column(String, nullable=False)
    tx_hash: Mapped[str] = mapped_column(String, nullable=False)
    wallet_addr: Mapped[str] = mapped_column(String, nullable=False)
    trade_type: Mapped[str] = mapped_column(String, nullable=False)
    token_in: Mapped[str] = mapped_column(String, nullable=False)
    token_out: Mapped[str] = mapped_column(String, nullable=False)
    amount_in: Mapped[str] = mapped_column(String, nullable=False)
    amount_out: Mapped[str] = mapped_column(String, nullable=False)
    price_usd: Mapped[Optional[float]] = mapped_column(Float)
    value_usd: Mapped[Optional[float]] = mapped_column(Float)
    price_source: Mapped[Optional[str]] = mapped_column(String)
    liquidity_usd: Mapped[Optional[float]] = mapped_column(Float)
    confidence: Mapped[Optional[str]] = mapped_column(String, default="none", server_default="none")
    timestamp: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    # v11: needed for block-distance rules (ping-pong 1-5 blocks, early entry). NULL for rows saved before v11.
    block_number: Mapped[Optional[int]] = mapped_column(BigInteger)


WALLET_FLAGS = ("ping_pong", "cluster_funding", "periodic_pattern", "mev_bot")


class WalletFlag(Base):
    """Why an address is treated as noise (Anti-Sybil / wash trade / MEV). One row per (chain, address, flag)."""
    __tablename__ = "wallet_flags"
    __table_args__ = (
        UniqueConstraint("chain", "address", "flag", name="uq_wallet_flags_chain_addr_flag"),
        CheckConstraint("flag IN ('ping_pong','cluster_funding','periodic_pattern','mev_bot')",
                        name="ck_wallet_flags_flag"),
        Index("idx_wallet_flags_active", "chain", "expires_at"),
    )
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    chain: Mapped[str] = mapped_column(String, nullable=False)
    address: Mapped[str] = mapped_column(String, nullable=False)  # lowercased
    flag: Mapped[str] = mapped_column(String, nullable=False)
    hits: Mapped[int] = mapped_column(Integer, nullable=False, default=1, server_default="1")
    evidence: Mapped[Optional[str]] = mapped_column(Text)  # JSON: last offending tx hashes, block gap, ...
    first_seen: Mapped[Optional[datetime]] = _ts()
    last_seen: Mapped[Optional[datetime]] = _ts()
    expires_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))  # NULL = permanent


class Token(Base):
    """Token metadata per (chain, contract): one address can be different tokens, with different decimals, on different chains."""
    __tablename__ = "tokens"
    __table_args__ = (UniqueConstraint("chain", "contract_addr", name="uq_tokens_chain_contract"),)
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    contract_addr: Mapped[str] = mapped_column(String, nullable=False)
    chain: Mapped[Optional[str]] = mapped_column(String)
    symbol: Mapped[Optional[str]] = mapped_column(String)
    decimals: Mapped[Optional[int]] = mapped_column(Integer)
    is_spam: Mapped[Optional[bool]] = mapped_column(Boolean, default=False, server_default=false())
    price_source: Mapped[Optional[str]] = mapped_column(String)
    last_price: Mapped[Optional[float]] = mapped_column(Float)
    last_price_update: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))


class AddressLabel(Base):
    __tablename__ = "address_labels"
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    address: Mapped[str] = mapped_column(String, unique=True, nullable=False)
    label_type: Mapped[Optional[str]] = mapped_column(String)
    label: Mapped[Optional[str]] = mapped_column(String)
    chain: Mapped[Optional[str]] = mapped_column(String)


class Signal(Base):
    __tablename__ = "signals"
    __table_args__ = (
        Index("idx_signals_wallet_time", "wallet_id", text("sent_at DESC")),
        Index("idx_signals_token_window", "chain", "token_addr", "side", "sent_at"),
    )
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    wallet_id: Mapped[Optional[int]] = mapped_column(ForeignKey("wallets.id"))
    chain: Mapped[str] = mapped_column(String, nullable=False)
    token_addr: Mapped[str] = mapped_column(String, nullable=False)
    side: Mapped[Optional[str]] = mapped_column(String)
    signal_type: Mapped[Optional[str]] = mapped_column(String)
    score: Mapped[Optional[float]] = mapped_column(Float)
    level: Mapped[Optional[str]] = mapped_column(String)
    message: Mapped[Optional[str]] = mapped_column(Text)
    price_at_signal: Mapped[Optional[float]] = mapped_column(Float)
    value_usd_total: Mapped[Optional[float]] = mapped_column(Float)
    sent_at: Mapped[Optional[datetime]] = _ts()
    # Aggregation lifecycle: held (waiting in the window) -> consensus (folded into a consensus alert)
    # | merged (joined an already-announced consensus) | sent (notified on its own; also the default)
    notify_state: Mapped[Optional[str]] = mapped_column(String, default="sent", server_default="sent")
    notified_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    # When the on-chain event happened (block time): the start of the event-to-notification latency
    event_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    # When the webhook that produced this signal reached us: the start of the webhook-to-Telegram latency
    received_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    tx_hash: Mapped[Optional[str]] = mapped_column(String)  # the transaction behind the signal (explorer link in alerts)


class ConsensusAlert(Base):
    """Audit trail of consensus notifications; UNIQUE(group_key, strength) means each strength is announced once."""
    __tablename__ = "consensus_alerts"
    __table_args__ = (
        UniqueConstraint("group_key", "strength"),
        Index("idx_consensus_token_time", "chain", "token_addr", "side", "created_at"),
    )
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    group_key: Mapped[str] = mapped_column(String, nullable=False)
    chain: Mapped[str] = mapped_column(String, nullable=False)
    token_addr: Mapped[str] = mapped_column(String, nullable=False)
    side: Mapped[str] = mapped_column(String, nullable=False)
    strength: Mapped[str] = mapped_column(String, nullable=False)       # LOW / MEDIUM / HIGH
    strength_score: Mapped[Optional[float]] = mapped_column(Float)
    wallet_count: Mapped[int] = mapped_column(Integer, nullable=False)
    total_usd: Mapped[Optional[float]] = mapped_column(Float)
    wallets: Mapped[Optional[str]] = mapped_column(Text)               # comma-separated addresses
    created_at: Mapped[Optional[datetime]] = _ts()


class SignalOutcome(Base):
    __tablename__ = "signal_outcomes"
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    # UNIQUE: one outcome row per signal (the old schema allowed duplicates, so "upsert" kept inserting)
    signal_id: Mapped[int] = mapped_column(ForeignKey("signals.id"), nullable=False, unique=True)
    price_1h: Mapped[Optional[float]] = mapped_column(Float)
    price_24h: Mapped[Optional[float]] = mapped_column(Float)
    price_7d: Mapped[Optional[float]] = mapped_column(Float)
    pct_1h: Mapped[Optional[float]] = mapped_column(Float)
    pct_24h: Mapped[Optional[float]] = mapped_column(Float)
    pct_7d: Mapped[Optional[float]] = mapped_column(Float)
    created_at: Mapped[Optional[datetime]] = _ts()
    updated_at: Mapped[Optional[datetime]] = _ts(onupdate=utcnow)


class SchemaVersion(Base):
    __tablename__ = "_schema"
    version: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=False)
    created_at: Mapped[Optional[datetime]] = _ts()


def _as_dict(obj) -> Dict[str, Any]:
    return {c.name: getattr(obj, c.key) for c in obj.__table__.columns}


# ----------------------------------------------------------------------------- database

class Database:
    SCHEMA_VERSION = 11  # v2: raw_events.tx_hash; v3: claimed_at, worker_id; v4: signals notify_state/notified_at; v5: signals.event_at; v6: wallets/tokens unique per chain; v7: signals.received_at; v8: wallet_metrics; v9: wallet_metrics.tokens_held; v10: signals.tx_hash, wallets.added_by; v11: trades.block_number, wallet_metrics win-rate/holding/early-entry, wallet_flags

    def __init__(self, url: str = "whale_tracker.db"):
        """`url`: a postgresql:// URL (converted to asyncpg) or a SQLite file path / URL. Call `await init()` once."""
        self._url, engine_kwargs = build_engine_config(url)
        self.engine = create_async_engine(self._url, **engine_kwargs)
        self._sessions = async_sessionmaker(self.engine, class_=AsyncSession, expire_on_commit=False)
        self.dialect = self.engine.dialect.name

        if self.dialect == "sqlite":
            @event.listens_for(self.engine.sync_engine, "connect")
            def _sqlite_pragmas(dbapi_conn, _):
                cur = dbapi_conn.cursor()
                cur.execute("PRAGMA journal_mode=WAL")  # readers don't block the writer
                cur.execute("PRAGMA busy_timeout=5000")
                cur.close()

    def describe(self) -> str:
        """Connection target without the password, safe to log."""
        return self._url.render_as_string(hide_password=True)

    # --- lifecycle

    async def init(self) -> None:
        """Create tables, apply upgrades for databases from older versions, record the schema version."""
        async with self.engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
            await conn.run_sync(self._upgrade_schema)

        async with self._sessions() as session:
            rows = (await session.execute(select(RawEvent.id, RawEvent.payload).where(RawEvent.tx_hash.is_(None)))).all()
            for event_id, payload in rows:  # rows saved before the tx_hash column existed
                try:
                    tx_hash = extract_tx_hash(json.loads(payload))
                except (json.JSONDecodeError, TypeError):
                    tx_hash = None
                if tx_hash:
                    await session.execute(update(RawEvent).where(RawEvent.id == event_id).values(tx_hash=tx_hash))

            current = (await session.execute(select(func.max(SchemaVersion.version)))).scalar()
            if current is None:
                session.add(SchemaVersion(version=self.SCHEMA_VERSION))
            elif current < self.SCHEMA_VERSION:
                await session.execute(
                    update(SchemaVersion).where(SchemaVersion.version < self.SCHEMA_VERSION)
                    .values(version=self.SCHEMA_VERSION))
            await session.commit()

    @staticmethod
    def _upgrade_schema(sync_conn) -> None:
        """Idempotent upgrades; create_all never alters or re-indexes tables that already exist."""
        insp = inspect(sync_conn)
        added_after_v1 = {  # table -> {column: extra DDL such as a DEFAULT}; create_all never alters existing tables
            "raw_events": {"tx_hash": "", "claimed_at": "", "worker_id": ""},
            "signals": {"notify_state": " DEFAULT 'sent'", "notified_at": "", "event_at": "", "received_at": "", "tx_hash": ""},
            "wallets": {"added_by": ""},
            "wallet_metrics": {"tokens_held": " NOT NULL DEFAULT 0", "closed_trades": " NOT NULL DEFAULT 0",
                               "winning_trades": " NOT NULL DEFAULT 0", "win_rate": "",
                               "avg_holding_seconds": "", "early_entries": " NOT NULL DEFAULT 0"},
            "trades": {"block_number": ""},
        }
        for table, columns in added_after_v1.items():
            existing = {c["name"] for c in insp.get_columns(table)}
            for column, extra in columns.items():
                if column not in existing:
                    col_type = Base.metadata.tables[table].c[column].type.compile(dialect=sync_conn.dialect)
                    sync_conn.execute(text(f"ALTER TABLE {table} ADD COLUMN {column} {col_type}{extra}"))
        # v6: uniqueness is per chain, not global
        Database._make_unique_per_chain(sync_conn, "wallets", legacy=("address",), new=("address", "chain"))
        Database._make_unique_per_chain(sync_conn, "tokens", legacy=("contract_addr",), new=("chain", "contract_addr"))

        for table in Base.metadata.sorted_tables:
            for index in table.indexes:
                index.create(sync_conn, checkfirst=True)

    @staticmethod
    def _unique_sets(sync_conn, table: str) -> list:
        """[(name, frozenset(columns), "constraint"|"index")] for every uniqueness rule on `table`."""
        insp = inspect(sync_conn)
        found = [(u["name"], frozenset(u["column_names"]), "constraint") for u in insp.get_unique_constraints(table)]
        named = {name for name, _, _ in found}
        for i in insp.get_indexes(table):
            # PostgreSQL also lists a constraint's backing index; it is the same rule, so count it once
            if i.get("unique") and i["name"] not in named and not i.get("duplicates_constraint"):
                found.append((i["name"], frozenset(i["column_names"]), "index"))
        return found

    @staticmethod
    def _make_unique_per_chain(sync_conn, table: str, legacy: tuple, new: tuple) -> None:
        """
        Replace UNIQUE(legacy) with UNIQUE(new). Existing rows already satisfy the looser rule, so no data
        is touched or lost; row ids are preserved so foreign keys (signals.wallet_id, ...) stay valid.
        Idempotent: does nothing once the new rule is the only one.
        """
        rules = Database._unique_sets(sync_conn, table)
        has_new = any(cols == frozenset(new) for _, cols, _ in rules)
        old_rules = [(name, kind) for name, cols, kind in rules if cols == frozenset(legacy)]
        if has_new and not old_rules:
            return
        logger.info(f"Migrating {table}: UNIQUE{legacy} -> UNIQUE{new}")

        if sync_conn.dialect.name == "sqlite":
            # SQLite cannot alter constraints: rebuild the table. DDL is transactional in SQLite, so open an
            # explicit transaction; a failure part-way rolls everything back and the old table survives intact.
            try:
                sync_conn.exec_driver_sql("BEGIN")
            except Exception:
                pass  # a transaction is already open, which is just as good
            model = Base.metadata.tables[table]
            old_columns = {c["name"] for c in inspect(sync_conn).get_columns(table)}
            columns = ", ".join(c.name for c in model.columns if c.name in old_columns)
            sync_conn.execute(CreateTable(model.to_metadata(MetaData(), name=f"{table}_new")))
            sync_conn.exec_driver_sql(f"INSERT INTO {table}_new ({columns}) SELECT {columns} FROM {table}")
            sync_conn.exec_driver_sql(f"DROP TABLE {table}")
            sync_conn.exec_driver_sql(f"ALTER TABLE {table}_new RENAME TO {table}")
            return

        for name, kind in old_rules:
            sync_conn.execute(text(f'ALTER TABLE {table} DROP CONSTRAINT "{name}"' if kind == "constraint"
                                   else f'DROP INDEX "{name}"'))
        if not has_new:
            constraint = next(c.name for c in Base.metadata.tables[table].constraints
                              if isinstance(c, UniqueConstraint))
            sync_conn.execute(text(f"ALTER TABLE {table} ADD CONSTRAINT {constraint} UNIQUE ({', '.join(new)})"))

    async def dispose(self) -> None:
        await self.engine.dispose()

    def _insert(self, model):
        """INSERT ... ON CONFLICT DO NOTHING support differs per dialect."""
        return (pg_insert if self.dialect == "postgresql" else sqlite_insert)(model)

    # --- raw SQL escape hatch (tests, ad-hoc debugging); named parameters: ":name"

    async def fetch_all(self, sql: str, params: Optional[dict] = None) -> List[Dict[str, Any]]:
        async with self._sessions() as session:
            result = await session.execute(text(sql), params or {})
            return [dict(row) for row in result.mappings().all()]

    async def execute(self, sql: str, params: Optional[dict] = None) -> int:
        async with self._sessions() as session:
            result = await session.execute(text(sql), params or {})
            await session.commit()
            return result.rowcount

    # --- wallets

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
            return _as_dict(wallet) if wallet else None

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
            return [_as_dict(w) for w in wallets]

    async def get_wallet_by_id(self, wallet_id: int) -> Optional[Dict]:
        async with self._sessions() as session:
            wallet = (await session.execute(select(Wallet).where(Wallet.id == wallet_id))).scalar_one_or_none()
            return _as_dict(wallet) if wallet else None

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
            return [_as_dict(w) for w in wallets]

    # --- raw events (durable queue)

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

    # --- transfers and trades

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

    async def save_trade(self, chain: str, tx_hash: str, wallet_addr: str, trade_type: str,
                         token_in: str, token_out: str, amount_in: str, amount_out: str,
                         price_usd: float, value_usd: float, price_source: str = None,
                         liquidity_usd: float = None, confidence: str = "none",
                         timestamp: datetime = None, block_number: Optional[int] = None) -> Optional[int]:
        """Returns the new trade id, or None if this (chain, tx, wallet) trade is already stored."""
        async with self._sessions() as session:
            result = await session.execute(
                self._insert(Trade).values(
                    chain=chain, tx_hash=tx_hash, wallet_addr=wallet_addr.lower(), trade_type=trade_type,
                    token_in=token_in, token_out=token_out, amount_in=amount_in, amount_out=amount_out,
                    price_usd=price_usd, value_usd=value_usd, price_source=price_source,
                    liquidity_usd=liquidity_usd, confidence=confidence, timestamp=as_utc(timestamp) or utcnow(),
                    block_number=block_number)
                .on_conflict_do_nothing(index_elements=["chain", "tx_hash", "wallet_addr"])
                .returning(Trade.id))
            trade_id = result.scalar_one_or_none()
            await session.commit()
            return trade_id

    async def get_wallet_trades(self, address: str, chain: str) -> List[Dict]:
        """A wallet's recorded trades on one chain (swaps, deposits, withdrawals, bridges), oldest first."""
        async with self._sessions() as session:
            trades = (await session.execute(
                select(Trade).where(Trade.wallet_addr == address.lower(), Trade.chain == chain)
                .order_by(Trade.timestamp.asc().nulls_last(), Trade.id.asc()))).scalars().all()
            return [_as_dict(t) for t in trades]

    async def set_opening_balance(self, address: str, chain: str, token: str, amount_raw: Optional[int],
                                  price_usd: Optional[float], value_usd: Optional[float], when: datetime) -> None:
        """
        Record that the wallet already held `amount_raw` of `token` before its recorded history began (None or 0
        removes the record). One row per (wallet, token), replaced on every call, so reconciling twice never stacks.
        """
        tx_hash = f"opening-balance:{token.lower()}"
        async with self._sessions() as session:
            await session.execute(Trade.__table__.delete().where(
                Trade.chain == chain, Trade.wallet_addr == address.lower(), Trade.tx_hash == tx_hash))
            if amount_raw and amount_raw > 0:
                await session.execute(self._insert(Trade).values(
                    chain=chain, tx_hash=tx_hash, wallet_addr=address.lower(), trade_type="deposit",
                    token_in="", token_out=token.lower(), amount_in="0", amount_out=str(amount_raw),
                    price_usd=price_usd, value_usd=value_usd, price_source="opening_balance",
                    liquidity_usd=None, confidence="low", timestamp=as_utc(when))
                    .on_conflict_do_nothing(index_elements=["chain", "tx_hash", "wallet_addr"]))
            await session.commit()

    async def get_token_decimals(self, chain: str, token_addrs: List[str]) -> Dict[str, int]:
        """Decimals we have actually observed on `chain` (from stored transfers, then the tokens table)."""
        wanted = {a.lower() for a in token_addrs if a}
        found: Dict[str, int] = {}
        if not wanted:
            return found
        async with self._sessions() as session:
            for addr, decimals in (await session.execute(
                    select(Transfer.token_addr, func.max(Transfer.decimals))
                    .where(Transfer.chain == chain, Transfer.token_addr.in_(wanted), Transfer.decimals.is_not(None))
                    .group_by(Transfer.token_addr))).all():
                found[addr] = decimals
            for addr, decimals in (await session.execute(
                    select(Token.contract_addr, Token.decimals)
                    .where(Token.chain == chain, Token.contract_addr.in_(wanted - set(found)),
                           Token.decimals.is_not(None)))).all():
                found[addr] = decimals
        return found

    async def upsert_wallet_metrics(self, wallet_id: int, chain: str, **values: Any) -> None:
        """Insert or overwrite the single wallet_metrics row of this wallet."""
        record = {"wallet_id": wallet_id, "chain": chain, "computed_at": utcnow(), **values}
        async with self._sessions() as session:
            await session.execute(
                self._insert(WalletMetrics).values(**record)
                .on_conflict_do_update(index_elements=["wallet_id"],
                                       set_={k: v for k, v in record.items() if k != "wallet_id"}))
            await session.commit()

    # --- noise flags (ping-pong, sybil clusters, MEV)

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

    # --- read models for the dashboard (read-only)

    async def get_recent_signals(self, limit: int = 50) -> List[Dict]:
        async with self._sessions() as session:
            rows = (await session.execute(
                select(Signal.id, Signal.sent_at, Signal.chain, Signal.level, Signal.side, Signal.token_addr,
                       Signal.value_usd_total, Signal.price_at_signal, Signal.score, Signal.notify_state,
                       Wallet.address.label("wallet_addr"))
                .select_from(Signal).outerjoin(Wallet, Wallet.id == Signal.wallet_id)
                .order_by(Signal.sent_at.desc(), Signal.id.desc()).limit(limit))).mappings().all()
            return [dict(r) for r in rows]

    async def get_recent_consensus(self, limit: int = 50) -> List[Dict]:
        async with self._sessions() as session:
            rows = (await session.execute(
                select(ConsensusAlert).order_by(ConsensusAlert.created_at.desc(), ConsensusAlert.id.desc()).limit(limit)
            )).scalars().all()
            return [_as_dict(r) for r in rows]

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

    async def get_wallet_metrics(self, wallet_id: int) -> Optional[Dict]:
        async with self._sessions() as session:
            row = (await session.execute(
                select(WalletMetrics).where(WalletMetrics.wallet_id == wallet_id))).scalar_one_or_none()
            return _as_dict(row) if row else None

    # --- signals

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

    async def count_recent_signals(self, wallet_id: int, hours: float = 1.0) -> int:
        cutoff = utcnow() - timedelta(hours=hours)
        async with self._sessions() as session:
            return (await session.execute(
                select(func.count()).select_from(Signal).where(Signal.wallet_id == wallet_id, Signal.sent_at > cutoff)
            )).scalar_one()

    # --- outcome tracking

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

    # --- aggregation window / consensus

    _WINDOW_COLUMNS = (Signal.id, Signal.wallet_id, Signal.chain, Signal.token_addr, Signal.side, Signal.level,
                       Signal.score, Signal.value_usd_total, Signal.price_at_signal, Signal.message,
                       Signal.notify_state, Signal.sent_at, Signal.event_at, Signal.received_at,
                       Signal.tx_hash)

    async def set_signal_state(self, signal_ids: List[int], state: str, now: Optional[datetime] = None) -> None:
        if not signal_ids:
            return
        async with self._sessions() as session:
            await session.execute(update(Signal).where(Signal.id.in_(signal_ids))
                                  .values(notify_state=state, notified_at=as_utc(now) or utcnow()))
            await session.commit()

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
            return _as_dict(alert) if alert else None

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

    # --- tokens and labels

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
            return _as_dict(token) if token else None

    async def upsert_label(self, address: str, label_type: str, label: str, chain: str = None):
        stmt = self._insert(AddressLabel).values(address=address.lower(), label_type=label_type, label=label, chain=chain)
        async with self._sessions() as session:
            await session.execute(stmt.on_conflict_do_update(
                index_elements=["address"],
                set_={"label_type": label_type, "label": label, "chain": chain}))
            await session.commit()

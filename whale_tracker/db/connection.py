"""Database connection: URL handling, engine and pool configuration, sessions, locking, schema lifecycle.

Everything here is storage-agnostic plumbing. The SQL that reads and writes domain data lives in
`whale_tracker.db.repositories`; the ORM tables live in `whale_tracker.db.schema`.
"""
import asyncio
import json
import logging
import uuid
import weakref
from contextlib import asynccontextmanager
from typing import Any, AsyncIterator, Dict, List, Optional, Tuple

import asyncpg
from sqlalchemy import MetaData, UniqueConstraint, event, func, inspect, select, text, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.engine import URL, make_url
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool
from sqlalchemy.schema import CreateTable

from whale_tracker.db.schema import Base, RawEvent, SchemaVersion
from whale_tracker.db.utils import extract_tx_hash

logger = logging.getLogger(__name__)

# Connection pool bounds (asyncpg / Supabase transaction pooler)
POOL_MIN_SIZE = 2
POOL_MAX_SIZE = 20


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


def build_asyncpg_pool_config(
    url: str,
    *,
    min_size: int = POOL_MIN_SIZE,
    max_size: int = POOL_MAX_SIZE,
) -> Dict[str, Any]:
    """Build `asyncpg.create_pool` configuration with `min_size=2, max_size=20` and PgBouncer support."""
    parsed = make_url(to_async_url(url))
    dsn_url = parsed.set(drivername="postgresql")
    cfg: Dict[str, Any] = {
        "dsn": dsn_url.render_as_string(hide_password=False),
        "min_size": min_size,
        "max_size": max_size,
        "max_inactive_connection_lifetime": 1800.0,
        "command_timeout": 60.0,
    }
    if _is_pgbouncer(parsed):
        # Supabase transaction pooler (port 6543) forbids prepared statement caching
        cfg["statement_cache_size"] = 0
    return cfg


def build_engine_config(
    url: str,
    *,
    min_size: Optional[int] = None,
    max_size: Optional[int] = None,
):
    """(URL, create_async_engine kwargs) for a database URL using persistent QueuePool on PostgreSQL."""
    parsed = make_url(to_async_url(url))

    if parsed.get_backend_name() == "sqlite":
        # One short-lived connection per operation: safe across event loops and with SQLite's file locking
        return parsed, {"poolclass": NullPool}

    pool_size = min_size if min_size is not None else 10
    max_overflow = max(0, (max_size - pool_size)) if max_size is not None else 20

    kwargs: Dict[str, Any] = {
        "pool_size": pool_size,
        "max_overflow": max_overflow,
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


class DatabaseConnection:
    """Engine, pooled session factory, write locking and schema lifecycle for one database."""
    SCHEMA_VERSION = 11  # v2: raw_events.tx_hash; v3: claimed_at, worker_id; v4: signals notify_state/notified_at; v5: signals.event_at; v6: wallets/tokens unique per chain; v7: signals.received_at; v8: wallet_metrics; v9: wallet_metrics.tokens_held; v10: signals.tx_hash, wallets.added_by; v11: trades.block_number, wallet_metrics win-rate/holding/early-entry, wallet_flags

    def __init__(
        self,
        url: str = "whale_tracker.db",
        *,
        min_size: int = POOL_MIN_SIZE,
        max_size: int = POOL_MAX_SIZE,
    ):
        """`url`: a postgresql:// URL (converted to asyncpg) or a SQLite file path / URL. Call `await init()` once."""
        self._raw_url = url
        self.pool_min_size = min_size
        self.pool_max_size = max_size
        self._url, engine_kwargs = build_engine_config(url)
        # strip non-QueuePool key only where tests inspect build_engine_config directly; engine itself uses QueuePool
        self.engine = create_async_engine(self._url, **engine_kwargs)
        self._sessions = async_sessionmaker(self.engine, class_=AsyncSession, expire_on_commit=False)
        self.dialect = self.engine.dialect.name
        self._asyncpg_pool: Optional[asyncpg.Pool] = None
        self._loop_locks: "weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, Dict[Tuple[Any, ...], asyncio.Lock]]" = (
            weakref.WeakKeyDictionary()
        )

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

    def _sqlite_lock(self, key: Tuple[Any, ...]) -> asyncio.Lock:
        """Per-event-loop lock serializing concurrent writers on SQLite (which lacks SELECT ... FOR UPDATE)."""
        loop = asyncio.get_running_loop()
        locks = self._loop_locks.setdefault(loop, {})
        lock = locks.get(key)
        if lock is None:
            lock = asyncio.Lock()
            locks[key] = lock
        return lock

    @asynccontextmanager
    async def wallet_lock_transaction(self, *, chain: str) -> AsyncIterator[AsyncSession]:
        """Open a single atomic DB transaction for wallet balance/position/PnL updates.

        On PostgreSQL (Supabase), callers acquire row-level locks via `SELECT ... FOR UPDATE` inside this
        transaction; on SQLite (dev/tests), a per-chain asyncio lock serializes concurrent coroutines.
        """
        if self.dialect == "sqlite":
            async with self._sqlite_lock(("wallet_pnl", chain)):
                async with self._sessions() as session:
                    async with session.begin():
                        yield session
        else:
            async with self._sessions() as session:
                async with session.begin():
                    yield session

    # --- lifecycle

    async def init(self) -> None:
        """Create tables, apply upgrades for databases from older versions, record the schema version."""
        async with self.engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
            await conn.run_sync(self._upgrade_schema)

        async with self._sessions() as session:
            rows = (await session.execute(select(RawEvent.id, RawEvent.payload).where(RawEvent.tx_hash.is_(None)))).all()
            tx_updates = []
            for event_id, payload in rows:  # rows saved before the tx_hash column existed
                try:
                    tx_hash = extract_tx_hash(json.loads(payload))
                except (json.JSONDecodeError, TypeError):
                    tx_hash = None
                if tx_hash:
                    tx_updates.append({"id": event_id, "tx_hash": tx_hash})
            if tx_updates:
                await session.execute(update(RawEvent), tx_updates)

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
        DatabaseConnection._make_unique_per_chain(sync_conn, "wallets", legacy=("address",), new=("address", "chain"))
        DatabaseConnection._make_unique_per_chain(sync_conn, "tokens", legacy=("contract_addr",), new=("chain", "contract_addr"))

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
        rules = DatabaseConnection._unique_sets(sync_conn, table)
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

    async def get_asyncpg_pool(self) -> asyncpg.Pool:
        """Lazily initialize and return a native `asyncpg.Pool` (`min_size=2, max_size=20`)."""
        if self.dialect != "postgresql":
            raise RuntimeError("asyncpg pool is only available for PostgreSQL connections")
        if self._asyncpg_pool is None:
            pool_cfg = build_asyncpg_pool_config(
                self._raw_url,
                min_size=self.pool_min_size,
                max_size=self.pool_max_size,
            )
            self._asyncpg_pool = await asyncpg.create_pool(**pool_cfg)
        return self._asyncpg_pool

    async def dispose(self) -> None:
        if self._asyncpg_pool is not None:
            await self._asyncpg_pool.close()
            self._asyncpg_pool = None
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

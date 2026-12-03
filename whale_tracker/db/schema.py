"""SQLAlchemy ORM schema: tables, indexes and constraints (PostgreSQL/Supabase and SQLite)."""
from datetime import datetime
from typing import Optional

from sqlalchemy import (
    BigInteger, Boolean, CheckConstraint, DateTime, Float, ForeignKey, Index, Integer, String, Text,
    UniqueConstraint, false, func, text,
)
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

from whale_tracker.db.utils import utcnow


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

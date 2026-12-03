"""Consolidated data models (dataclasses, Pydantic models, and TypedDicts) across Whale Tracker."""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from decimal import Decimal
from typing import Any, Dict, List, Optional, TypedDict

from pydantic import BaseModel, HttpUrl, field_validator

from whale_tracker.core.chains import ChainSpec, TokenSpec


# ---------------------------------------------------------------------------
# Pipeline & pricing models
# ---------------------------------------------------------------------------

@dataclass
class NormalizedTransfer:
    """Parsed transfer from Alchemy webhook"""
    chain: str
    tx_hash: str
    log_index: int  # -1 external, -(2+i) internal
    from_addr: str
    to_addr: str
    token_addr: str  # contract address
    amount: str  # raw amount (before decimals)
    decimals: int
    block: int
    timestamp: datetime
    category: str  # token, internal, external
    value: Optional[float] = None  # Alchemy's decimals-normalized amount, when the payload has it


@dataclass
class TradeCandidate:
    """Candidate trade before pricing"""
    chain: str
    tx_hash: str
    wallet_addr: str
    trade_type: str  # swap, deposit, withdraw, bridge, other
    side: str  # buy, sell, none
    token_in_addr: str
    token_out_addr: str
    amount_in: str
    amount_out: str
    counterparty_addr: Optional[str] = None  # real address on the other side (router/pool/exchange)
    counterparty_label: Optional[str] = None
    tx_to_addr: Optional[str] = None  # original tx.to, looked up only when counterparty is unlabeled
    timestamp: Optional[datetime] = None


@dataclass
class PricedTrade:
    """Trade with USD pricing"""
    chain: str
    tx_hash: str
    wallet_addr: str
    trade_type: str
    side: str
    token_in_addr: str
    token_out_addr: str
    amount_in: str
    amount_out: str
    price_usd: float
    value_usd: float
    price_source: str  # stablecoin, swap_implied, ccxt, dex
    liquidity_usd: Optional[float] = None
    confidence: str = "none"  # none, low, medium, high
    timestamp: Optional[datetime] = None
    tags: List[str] = field(default_factory=list)  # e.g. [UNPRICED]


@dataclass
class DexQuote:
    """DexScreener best-pair quote for a token."""
    price_usd: float
    liquidity_usd: float
    volume_24h: float
    pair_address: str


# ---------------------------------------------------------------------------
# Webhook & outbound alert models
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class VerifiedWebhook:
    """Verified Alchemy webhook delivery produced by the signature dependency."""
    chain: str
    body: bytes


class WebhookEntry(BaseModel):
    """Một entry trong WEBHOOKS_JSON.

    Attributes:
        name: Tên định danh duy nhất, dùng để tra cứu trong ``send_alert``.
        url:  URL đầy đủ gọi sendMessage của Telegram Bot API.
              Bắt buộc phải bắt đầu bằng ``https://``.
    """

    name: str
    url: HttpUrl

    @field_validator("name")
    @classmethod
    def name_must_not_be_blank(cls, v: str) -> str:
        if not v.strip():
            raise ValueError("Trường 'name' không được để trống.")
        return v.strip()

    @field_validator("url", mode="before")
    @classmethod
    def url_must_be_https(cls, v: object) -> object:
        s = str(v)
        if not s.startswith("https://"):
            raise ValueError(f"URL webhook phải dùng HTTPS, nhận được: {s!r}")
        return v


# ---------------------------------------------------------------------------
# Signal & consensus aggregation models
# ---------------------------------------------------------------------------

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
    """Domain representation of a multi-wallet consensus alert."""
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


class SignalPayload(TypedDict, total=False):
    """Structured dictionary carried between signal engine, aggregation, and notifier."""
    signal_id: int
    wallet_id: Optional[int]
    wallet_addr: str
    wallet_score: Optional[float]
    chain: str
    token_addr: str
    side: str
    signal_type: str
    score: float
    level: str
    message: str
    tags: List[str]
    price_at_signal: Optional[float]
    value_usd_total: float
    event_at: Optional[datetime]
    received_at: Optional[datetime]
    tx_hash: Optional[str]
    merged_count: int


# ---------------------------------------------------------------------------
# Wallet FIFO accounting & history backfill models
# ---------------------------------------------------------------------------

@dataclass
class ClosedTrade:
    """One completed sale (all the lots it consumed, FIFO). Feeds win rate, profit factor and drawdown."""
    ts: float                 # unix time of the sale
    amount: Decimal
    cost: Decimal             # cost of the lots consumed
    proceeds: Decimal
    estimated: bool           # some consumed lot had an estimated (not observed) cost
    holding_seconds: Optional[float] = None  # weighted FIFO holding time from lot open to sale

    @property
    def pnl(self) -> Decimal:
        return self.proceeds - self.cost


@dataclass
class BackfillResult:
    """Summary and diagnostics from historical wallet ERC-20 backfill & balance reconciliation."""
    chain: str
    address: str
    days: int
    since: Optional[datetime]
    transfers_seen: int = 0
    trades_saved: int = 0
    trades_unpriced_skipped: int = 0
    skipped_unknown_decimals: int = 0
    truncated: bool = False
    activity_timestamps: List[float] = field(default_factory=list)
    opening_balances: List[Dict[str, Any]] = field(default_factory=list)
    balance_mismatches: List[Dict[str, Any]] = field(default_factory=list)
    balance_checks_failed: int = 0

    def summary(self) -> Dict[str, Any]:
        """JSON-friendly view (no timestamp list)."""
        span = (max(self.activity_timestamps) - min(self.activity_timestamps)) / 86400 if self.activity_timestamps else 0.0
        return {**{k: v for k, v in self.__dict__.items() if k not in ("activity_timestamps", "since")},
                "since": self.since.isoformat() if self.since else None, "active_days_span": span}


class WalletMetricsSummary(TypedDict, total=False):
    """Typed summary dictionary produced by FIFO wallet PnL calculations."""
    total_realized_pnl: float
    current_cost_basis: float
    is_estimated_cost: bool
    is_estimated_proceeds: bool
    oversold_tokens: int
    tokens_tracked: int
    tokens_held: int
    trades_used: int
    skipped_legs: int
    closed_trades: Any
    winning_trades: int
    win_rate: Optional[float]
    avg_holding_seconds: Optional[float]
    tokens: Dict[str, Dict[str, Any]]


# ---------------------------------------------------------------------------
# Mempool swap decoding & ping-pong detection models
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class SwapIntent:
    """A pending swap from the signer's point of view. Addresses are lowercased."""
    tx_hash: str
    wallet: str       # tx.from (the signer), not the `to` recipient argument
    router: str
    token: str
    side: str         # "buy" (ETH -> token) or "sell" (token -> ETH)
    eth_value_wei: int  # ETH sent with a buy; 0 for sells (proceeds are unknown until mined)


@dataclass(frozen=True)
class Verdict:
    """Ping-pong detector verdict for a pending swap."""
    keep: bool
    reason: Optional[str] = None
    block_gap: Optional[int] = None
    banned_now: bool = False  # True exactly once per ban: the caller persists the flag (wallet_flags) on this


__all__ = [
    "TokenSpec",
    "ChainSpec",
    "NormalizedTransfer",
    "TradeCandidate",
    "PricedTrade",
    "DexQuote",
    "VerifiedWebhook",
    "WebhookEntry",
    "Stake",
    "ConsensusAlert",
    "SignalPayload",
    "ClosedTrade",
    "BackfillResult",
    "WalletMetricsSummary",
    "SwapIntent",
    "Verdict",
]

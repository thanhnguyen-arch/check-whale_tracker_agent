"""Data models for pipeline stages"""
from dataclasses import dataclass, field
from datetime import datetime
from typing import List, Optional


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

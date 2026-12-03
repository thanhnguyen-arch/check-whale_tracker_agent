"""Cache token metadata (symbol, decimals)"""
import logging
from typing import Optional, Dict, Tuple

from whale_tracker.core.chains import known_token, native_symbol

logger = logging.getLogger(__name__)

# In-memory cache, keyed by (chain, address): the same address can be a different token, with different
# decimals, on another chain (e.g. USDT is 6 decimals on Ethereum but 18 on BSC).
_CACHE: Dict[Tuple[str, str], Tuple[str, int]] = {}

NATIVE = "NATIVE"  # sentinel address for the chain's native coin


def get_token_info(token_addr: str, chain: str) -> Tuple[Optional[str], Optional[int]]:
    """
    Get token symbol and decimals (from cache, known list, or web3).

    Args:
        token_addr: Token contract address
        chain: Blockchain name

    Returns:
        (symbol, decimals) or (None, None)
    """
    if token_addr.upper() == NATIVE:  # must be checked before lowercasing
        return native_symbol(chain), 18

    token_addr = token_addr.lower()
    key = (chain, token_addr)

    # Check cache
    if key in _CACHE:
        return _CACHE[key]

    # Check the chain registry (stablecoins and well-known tokens, with THIS chain's decimals)
    known = known_token(chain, token_addr)
    if known:
        _CACHE[key] = (known.symbol, known.decimals)
        return known.symbol, known.decimals

    # TODO: Web3.py call for unknown tokens (slow, optional for Week 2)
    # For now, return unknown
    return None, None


def cache_token(token_addr: str, symbol: str, decimals: int, *, chain: str):
    """Cache token metadata for one chain. `chain` is keyword-only and required so it can't be forgotten."""
    _CACHE[(chain, token_addr.lower())] = (symbol, decimals)

"""Look up a transaction's original `to` address (not present in Alchemy activity payloads)"""
import logging
from typing import Dict, Optional, Tuple

import httpx

from whale_tracker.core import config

logger = logging.getLogger(__name__)

# tx.to never changes once mined, so no TTL; only successful lookups are cached
_CACHE: Dict[Tuple[str, str], Optional[str]] = {}
_MAX_CACHE = 5000


async def _post_json(url: str, body: dict) -> dict:
    async with httpx.AsyncClient(timeout=config.DEX_TIMEOUT_SECONDS) as client:
        r = await client.post(url, json=body)
        r.raise_for_status()
        return r.json()


async def fetch_tx_to(chain: str, tx_hash: str) -> Optional[str]:
    """tx.to (lowercased) via eth_getTransactionByHash, or None if unavailable. Never raises."""
    key = (chain, tx_hash.lower())
    if key in _CACHE:
        return _CACHE[key]

    url = config.rpc_url(chain)
    if not url:
        return None

    body = {"jsonrpc": "2.0", "id": 1, "method": "eth_getTransactionByHash", "params": [tx_hash]}
    try:
        data = await _post_json(url, body)
    except Exception as e:
        logger.warning(f"tx.to lookup failed for {tx_hash}: {type(e).__name__}: {e}")
        return None

    result = data.get("result")
    if result is None:
        return None  # not found (yet); don't cache
    to = (result.get("to") or "").lower() or None  # None for contract creation

    if len(_CACHE) >= _MAX_CACHE:
        _CACHE.clear()
    _CACHE[key] = to
    return to

"""DexScreener price lookup for tokens without a stablecoin/swap-implied price"""
import logging
import time
from dataclasses import dataclass
from typing import Dict, Optional, Tuple

import httpx

import config
from chains import dexscreener_id

logger = logging.getLogger(__name__)

API_URL = "https://api.dexscreener.com/latest/dex/tokens/{}"
_MAX_CACHE = 2000


@dataclass
class DexQuote:
    price_usd: float
    liquidity_usd: float
    volume_24h: float
    pair_address: str


# (chain, token) -> (expires_at, quote or None)
_CACHE: Dict[Tuple[str, str], Tuple[float, Optional[DexQuote]]] = {}


def _now() -> float:
    return time.monotonic()


async def _http_get_json(url: str) -> dict:
    async with httpx.AsyncClient(timeout=config.DEX_TIMEOUT_SECONDS) as client:
        r = await client.get(url)
        r.raise_for_status()
        return r.json()


def _pick_best_pair(data: dict, chain: str, token: str) -> Optional[DexQuote]:
    """
    Highest-24h-volume pair on this chain where `token` is the BASE token
    (priceUsd is always the base token's price, so quote-side pairs would be wrong).
    """
    chain_id = dexscreener_id(chain)
    best: Optional[DexQuote] = None
    for pair in data.get("pairs") or []:
        try:
            if pair.get("chainId") != chain_id:
                continue
            if (pair.get("baseToken") or {}).get("address", "").lower() != token:
                continue
            price = float(pair.get("priceUsd") or 0)
            if price <= 0:
                continue
            quote = DexQuote(
                price_usd=price,
                liquidity_usd=float((pair.get("liquidity") or {}).get("usd") or 0),
                volume_24h=float((pair.get("volume") or {}).get("h24") or 0),
                pair_address=pair.get("pairAddress") or "",
            )
        except (TypeError, ValueError):
            continue
        if best is None or quote.volume_24h > best.volume_24h:
            best = quote
    return best


async def get_dex_price(chain: str, token_addr: str) -> Optional[DexQuote]:
    """
    Best-pair USD price for a token, cached for PRICE_CACHE_TTL_SECONDS.
    Timeouts/HTTP errors (incl. 429) return None and are negatively cached briefly so a
    rate-limited API isn't hammered. Never raises.
    """
    token = token_addr.lower()
    key = (chain, token)

    cached = _CACHE.get(key)
    if cached and cached[0] > _now():
        logger.debug(f"DexScreener cache hit token={token} chain={chain} hit={cached[1] is not None}")
        return cached[1]

    if not dexscreener_id(chain) or not token.startswith("0x"):
        return None

    try:
        data = await _http_get_json(API_URL.format(token))
        quote = _pick_best_pair(data, chain, token)
        ttl = config.PRICE_CACHE_TTL_SECONDS
        if quote:
            logger.info(f"DexScreener price token={token} chain={chain} ${quote.price_usd:g} "
                        f"liq=${quote.liquidity_usd:,.0f} vol24h=${quote.volume_24h:,.0f} pair={quote.pair_address}")
        else:
            logger.info(f"DexScreener has no usable pair token={token} chain={chain}")
    except Exception as e:
        logger.warning(f"DexScreener lookup failed token={token} chain={chain}: {type(e).__name__}: {e}")
        quote = None
        ttl = config.DEX_FAILURE_COOLDOWN_SECONDS

    if len(_CACHE) >= _MAX_CACHE:
        _CACHE.clear()
    _CACHE[key] = (_now() + ttl, quote)
    return quote

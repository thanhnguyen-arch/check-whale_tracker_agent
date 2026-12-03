"""DexScreener price lookup for tokens without a stablecoin/swap-implied price."""
import asyncio
import logging
import time
import weakref
from typing import Dict, Iterable, List, Optional, Tuple

import httpx

from whale_tracker.core import config
from whale_tracker.core.chains import dexscreener_id
from whale_tracker.models import DexQuote

logger = logging.getLogger(__name__)

API_URL = "https://api.dexscreener.com/latest/dex/tokens/{}"
_MAX_CACHE = 2000
_DEX_BATCH_SIZE = 30  # DexScreener supports up to 30 comma-separated addresses per request


# (chain, token) -> (expires_at, quote or None)
_CACHE: Dict[Tuple[str, str], Tuple[float, Optional[DexQuote]]] = {}

# Per-event-loop pooled AsyncClient and in-flight request coalescing (safe across multiple asyncio.run() loops)
_CLIENTS: "weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, httpx.AsyncClient]" = weakref.WeakKeyDictionary()
_INFLIGHT: "weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, Dict[Tuple[str, str], asyncio.Task]]" = (
    weakref.WeakKeyDictionary()
)


def _now() -> float:
    return time.monotonic()


def _get_http_client() -> httpx.AsyncClient:
    """Return a pooled `httpx.AsyncClient` bound to the current running event loop."""
    loop = asyncio.get_running_loop()
    client = _CLIENTS.get(loop)
    if client is None or client.is_closed:
        client = httpx.AsyncClient(
            timeout=config.DEX_TIMEOUT_SECONDS,
            limits=httpx.Limits(max_keepalive_connections=20, max_connections=50),
        )
        _CLIENTS[loop] = client
    return client


async def close_http_client() -> None:
    """Close the current event loop's shared `httpx.AsyncClient`, if open."""
    loop = asyncio.get_running_loop()
    client = _CLIENTS.pop(loop, None)
    if client is not None and not client.is_closed:
        await client.aclose()


async def _http_get_json(url: str) -> dict:
    client = _get_http_client()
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


async def _fetch_single_quote(chain: str, token: str) -> Optional[DexQuote]:
    key = (chain, token)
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


async def get_dex_price(chain: str, token_addr: str) -> Optional[DexQuote]:
    """
    Best-pair USD price for a token, cached for PRICE_CACHE_TTL_SECONDS.
    Concurrent requests for the same (chain, token) coalesce into a single async HTTP fetch.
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

    loop = asyncio.get_running_loop()
    inflight_map = _INFLIGHT.setdefault(loop, {})
    task = inflight_map.get(key)
    if task is None:
        task = asyncio.create_task(_fetch_single_quote(chain, token))
        inflight_map[key] = task
        task.add_done_callback(lambda _t, k=key, m=inflight_map: m.pop(k, None))
    return await task


async def get_dex_prices_batch(chain: str, token_addrs: Iterable[str]) -> Dict[str, Optional[DexQuote]]:
    """Fetch DexScreener quotes for multiple tokens on `chain` using batched async requests (up to 30/call)."""
    results: Dict[str, Optional[DexQuote]] = {}
    if not dexscreener_id(chain):
        return {t.lower(): None for t in token_addrs}

    now = _now()
    missing: List[str] = []
    seen = set()
    for raw in token_addrs:
        token = raw.lower()
        if token in seen:
            continue
        seen.add(token)
        if not token.startswith("0x"):
            results[token] = None
            continue
        cached = _CACHE.get((chain, token))
        if cached and cached[0] > now:
            results[token] = cached[1]
        else:
            missing.append(token)

    for i in range(0, len(missing), _DEX_BATCH_SIZE):
        chunk = missing[i : i + _DEX_BATCH_SIZE]
        try:
            data = await _http_get_json(API_URL.format(",".join(chunk)))
            ttl = config.PRICE_CACHE_TTL_SECONDS
            if len(_CACHE) + len(chunk) >= _MAX_CACHE:
                _CACHE.clear()
            stamp = _now() + ttl
            for tok in chunk:
                quote = _pick_best_pair(data, chain, tok)
                _CACHE[(chain, tok)] = (stamp, quote)
                results[tok] = quote
        except Exception as e:
            logger.warning(f"DexScreener batch lookup failed chain={chain}: {type(e).__name__}: {e}")
            stamp = _now() + config.DEX_FAILURE_COOLDOWN_SECONDS
            for tok in chunk:
                _CACHE[(chain, tok)] = (stamp, None)
                results[tok] = None

    return results

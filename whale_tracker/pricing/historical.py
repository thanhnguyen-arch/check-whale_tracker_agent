"""Historical USD price at a past moment (DeFiLlama coins API, no key needed). Used to price CEX deposits and other
transfers that arrive without a price. Best effort by design: older or obscure tokens may have no data, in which
case the caller falls back to cost 0 and flags the result as estimated."""
import asyncio
import logging
import time
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any, Awaitable, Callable, Dict, Optional, Tuple

import httpx

from whale_tracker.core import config
from whale_tracker.core.chains import wrapped_native
from whale_tracker.pipeline.token_meta import NATIVE
from whale_tracker.tracking.price_fetcher import PriceFetcher

logger = logging.getLogger(__name__)

# DeFiLlama names these chains exactly like our slugs (ethereum, arbitrum, bsc); verified against the live API.
API_URL = "https://coins.llama.fi/prices/historical/{ts}/{chain}:{token}?searchWidth={width}"


async def _http_get_json(url: str) -> dict:
    async with httpx.AsyncClient(timeout=config.DEX_TIMEOUT_SECONDS) as client:
        r = await client.get(url)
        r.raise_for_status()
        return r.json()


def _unix(timestamp: Any) -> Optional[int]:
    if isinstance(timestamp, datetime):
        return int((timestamp if timestamp.tzinfo else timestamp.replace(tzinfo=timezone.utc)).timestamp())
    if isinstance(timestamp, (int, float)) and not isinstance(timestamp, bool):
        return int(timestamp)
    return None


class HistoricalPriceProvider:
    """
    get_price(chain, token, timestamp) -> Decimal USD price near that time, or None. Never raises.
    Retries 429/5xx/timeouts with exponential backoff; caches per (chain, token, hour) so a wallet that received the
    same token many times in an hour costs one request; remembers misses for a while so they are not re-asked.
    """

    def __init__(self, search_width: str = "6h", bucket_seconds: int = 3600, miss_ttl: float = 300.0,
                 max_retries: int = 2, base_delay: float = 1.0,
                 sleep: Callable[[float], Awaitable] = asyncio.sleep, clock: Callable[[], float] = time.monotonic):
        self.search_width, self.bucket = search_width, bucket_seconds
        self.miss_ttl, self.max_retries, self.base_delay = miss_ttl, max_retries, base_delay
        self._sleep, self._clock = sleep, clock
        self._cache: Dict[Tuple[str, str, int], Optional[Decimal]] = {}
        self._misses: Dict[Tuple[str, str, int], float] = {}
        self.requests = 0

    async def get_price(self, chain: str, token: str, timestamp: Any) -> Optional[Decimal]:
        address = wrapped_native(chain) if token.upper() == NATIVE else token.lower()
        ts = _unix(timestamp)
        if not address or not address.startswith("0x") or ts is None:
            return None
        key = (chain, address, ts // self.bucket)

        if key in self._cache:
            return self._cache[key]
        if self._misses.get(key, 0) > self._clock():
            return None

        try:
            data = await self._fetch(API_URL.format(ts=ts, chain=chain, token=address, width=self.search_width))
            price = (data.get("coins") or {}).get(f"{chain}:{address}", {}).get("price")
            value = Decimal(str(price)) if price is not None and price > 0 else None
        except Exception as e:
            logger.warning(f"Historical price lookup failed for {chain}:{address} @ {ts}: {type(e).__name__}: {e}")
            value = None

        if value is None:
            self._misses[key] = self._clock() + self.miss_ttl
        else:
            self._cache[key] = value
        return value

    async def _fetch(self, url: str) -> dict:
        for attempt in range(self.max_retries + 1):
            self.requests += 1
            try:
                return await _http_get_json(url)
            except Exception as e:
                if not PriceFetcher._is_retryable(e) or attempt == self.max_retries:
                    raise
                delay = max(self.base_delay * 2 ** attempt, PriceFetcher._retry_after(e) or 0)
                logger.warning(f"Historical price API {type(e).__name__}; retry {attempt + 1} in {delay:.1f}s")
                await self._sleep(delay)
        raise RuntimeError("unreachable")

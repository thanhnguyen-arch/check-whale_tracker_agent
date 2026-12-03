"""USD price lookup for outcome tracking: DexScreener with retry/backoff, a small cache, in-flight de-duplication."""
import asyncio
import logging
import random
import time
from typing import Awaitable, Callable, Dict, Optional, Tuple

import httpx

from whale_tracker.core import config
import whale_tracker.pricing.dexscreener as dex
from whale_tracker.core.chains import dexscreener_id, wrapped_native
from whale_tracker.pipeline.token_meta import NATIVE

logger = logging.getLogger(__name__)

Key = Tuple[str, str]


class PriceFetcher:
    """
    get_price(chain, token) -> USD price of the token's most liquid-by-volume pair, or None.

    * Retries rate limits (429), 5xx, timeouts and transport errors with exponential backoff + jitter,
      honouring a Retry-After header; other 4xx are not retried.
    * Successful prices are cached for `cache_ttl`; "no pair" and "gave up" results for a shorter
      `negative_ttl`, so an unpriceable token or a rate-limited API isn't hammered every scan.
    * Concurrent requests for the same token share one in-flight fetch.
    Never raises: callers get None and try again on a later scan.
    """

    def __init__(self, cache_ttl: Optional[float] = None, negative_ttl: Optional[float] = None,
                 max_retries: int = 4, base_delay: float = 1.0, max_delay: float = 30.0,
                 sleep: Callable[[float], Awaitable] = asyncio.sleep,
                 clock: Callable[[], float] = time.monotonic):
        self.cache_ttl = config.PRICE_CACHE_TTL_SECONDS if cache_ttl is None else cache_ttl
        self.negative_ttl = config.DEX_FAILURE_COOLDOWN_SECONDS if negative_ttl is None else negative_ttl
        self.max_retries, self.base_delay, self.max_delay = max_retries, base_delay, max_delay
        self._sleep, self._clock = sleep, clock
        self._cache: Dict[Key, Tuple[float, Optional[float]]] = {}
        self._inflight: Dict[Key, "asyncio.Task[Optional[float]]"] = {}

    @staticmethod
    def resolve(chain: str, token: str) -> Optional[str]:
        """The address DexScreener knows: native coin -> wrapped native; anything not an address -> None."""
        if token.upper() == NATIVE:
            return wrapped_native(chain)
        return token.lower() if token.startswith("0x") else None

    async def get_price(self, chain: str, token: str) -> Optional[float]:
        address = self.resolve(chain, token)
        if not address or not dexscreener_id(chain):
            return None
        key = (chain, address)

        cached = self._cache.get(key)
        if cached and cached[0] > self._clock():
            return cached[1]

        task = self._inflight.get(key)
        if task is None:
            task = asyncio.ensure_future(self._fetch_and_cache(key))
            self._inflight[key] = task
            task.add_done_callback(lambda _t, k=key: self._inflight.pop(k, None))
        return await task

    async def _fetch_and_cache(self, key: Key) -> Optional[float]:
        chain, address = key
        try:
            data = await self._get_with_retries(dex.API_URL.format(address))
        except Exception as e:
            logger.warning(f"Price lookup gave up for {address} on {chain}: {type(e).__name__}: {e}")
            self._cache[key] = (self._clock() + self.negative_ttl, None)
            return None

        quote = dex._pick_best_pair(data, chain, address)
        price = quote.price_usd if quote else None
        self._cache[key] = (self._clock() + (self.cache_ttl if price else self.negative_ttl), price)
        if price is None:
            logger.info(f"No usable DexScreener pair for {address} on {chain}")
        return price

    async def _get_with_retries(self, url: str) -> dict:
        for attempt in range(self.max_retries + 1):
            try:
                return await dex._http_get_json(url)
            except Exception as e:
                retry_after = self._retry_after(e)
                if not self._is_retryable(e) or attempt == self.max_retries:
                    raise
                delay = min(self.max_delay, self.base_delay * 2 ** attempt)
                delay = min(self.max_delay, max(delay, retry_after or 0)) * random.uniform(0.9, 1.1)
                logger.warning(f"Price API {type(e).__name__}; retry {attempt + 1}/{self.max_retries} in {delay:.1f}s")
                await self._sleep(delay)
        raise RuntimeError("unreachable")

    @staticmethod
    def _is_retryable(e: Exception) -> bool:
        if isinstance(e, httpx.HTTPStatusError):
            code = e.response.status_code
            return code == 429 or code >= 500
        return isinstance(e, (httpx.TimeoutException, httpx.TransportError, asyncio.TimeoutError))

    @staticmethod
    def _retry_after(e: Exception) -> Optional[float]:
        if isinstance(e, httpx.HTTPStatusError):
            try:
                return float(e.response.headers.get("Retry-After", ""))
            except ValueError:
                return None
        return None

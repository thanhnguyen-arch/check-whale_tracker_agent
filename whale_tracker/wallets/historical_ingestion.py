"""
Cold start for a newly added wallet: pull its past ERC-20 activity from a block explorer, seed it into the database
as normal `transfers` / `trades` rows, and reconcile with the real on-chain balances.

    backfill_wallet(db, chain, address)
        1. ExplorerClient.token_transfers   past ERC-20 transfers, newest first, back to the window start
        2. seed                              same netflow + pricing pipeline as live webhooks -> transfers, trades
        3. reconcile_opening_balances        compare the ledger with each token's real balance; an unexplained
                                             shortfall means the wallet held it BEFORE the window -> recorded as a
                                             flagged opening balance, so FIFO never sees "sold more than held"

API: Etherscan V2 (one endpoint + one key for every chain, selected with `chainid`). The old per-chain Etherscan /
Arbiscan / BscScan V1 APIs are deprecated. Etherscan's free plan does not cover every chain (BNB Smart Chain needs a
paid plan): that case raises ExplorerUnsupportedChain with a clear message. Any Etherscan-compatible API can be used
per chain through EXPLORER_URL_<CHAIN>.

Known limits, on purpose: ERC-20 only (a native-coin payment for a token shows up as a deposit of that token, priced
historically and flagged as an estimate); a wallet with more than BACKFILL_MAX_PAGES x 1000 transfers in the window
is truncated and flagged.
"""
import asyncio
import logging
import re
import time
import weakref
from collections import Counter
from dataclasses import replace
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any, Awaitable, Callable, Dict, List, Optional, Tuple

import httpx
from tenacity import (
    retry,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential_jitter,
    before_sleep_log,
)

from whale_tracker.core import config
from whale_tracker.core.chains import get_chain
from whale_tracker.db import Database, as_utc
from whale_tracker.models import BackfillResult, NormalizedTransfer, TradeCandidate
from whale_tracker.pipeline.netflow import compute_netflows
from whale_tracker.pipeline.normalizer import synthetic_log_index
from whale_tracker.pipeline.orchestrator import assign_side, remember_decimals
from whale_tracker.pipeline.token_meta import get_token_info
from whale_tracker.pricing.historical import HistoricalPriceProvider
from whale_tracker.pricing.service import price_trade
from whale_tracker.wallets.pnl_service import build_ledgers

logger = logging.getLogger(__name__)

PAGE_SIZE = 1000
MAX_PRICE_LOOKUPS = 150      # historical-price requests per backfill
MAX_BALANCE_CHECKS = 60      # on-chain balance lookups per backfill (one explorer call each)
OPENING_TOLERANCE = Decimal("1e-6")  # relative; ignores dust from rounding or fee-on-transfer tokens

# Throttling constants (Section 1 — Proactive Throttling)
# Free-tier Etherscan allows ~5 req/s; we target 3 req/s (0.33s/call) with an extra hard-floor
# to absorb network jitter and avoid millisecond-level miscalculations.
_HARD_FLOOR_DELAY = 0.33   # seconds: unconditional sleep before every API call
_BACKOFF_MIN = 2.0         # exponential backoff: minimum wait on first retry (Section 2)
_BACKOFF_MAX = 30.0        # cap: never wait longer than this
_MAX_RETRIES = 5           # stop after 5 failed attempts


# ----------------------------------------------------------------------------- errors

class ExplorerError(Exception):
    """The explorer could not give us the history."""


class ExplorerNotConfigured(ExplorerError):
    """No ETHERSCAN_API_KEY (or EXPLORER_URL_<CHAIN>)."""


class ExplorerAuthError(ExplorerError):
    """The explorer rejected the API key."""


class ExplorerUnsupportedChain(ExplorerError):
    """The explorer plan does not cover this chain."""


class _RateLimited(Exception):
    pass


_SECRET = re.compile(r"(apikey=)[^&\s'\"]+", re.I)


def _redact(text: Any) -> str:
    """URLs in HTTP errors carry the API key as a query parameter: never let it reach a log or a message."""
    return _SECRET.sub(r"\1***", str(text))


_EXPLORER_CLIENTS: "weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, httpx.AsyncClient]" = (
    weakref.WeakKeyDictionary()
)


def _get_explorer_http_client() -> httpx.AsyncClient:
    """Return a pooled `httpx.AsyncClient` for explorer HTTP calls on the current event loop."""
    loop = asyncio.get_running_loop()
    client = _EXPLORER_CLIENTS.get(loop)
    if client is None or client.is_closed:
        client = httpx.AsyncClient(
            timeout=30.0,
            limits=httpx.Limits(max_keepalive_connections=10, max_connections=20),
        )
        _EXPLORER_CLIENTS[loop] = client
    return client


async def _http_get_json(url: str, params: Dict[str, Any]) -> Any:
    client = _get_explorer_http_client()
    r = await client.get(url, params=params)
    r.raise_for_status()
    return r.json()


# ----------------------------------------------------------------------------- explorer client

class ExplorerClient:
    """
    Etherscan-compatible client with three-layer resilience:

    1. Proactive throttling: unconditional ``_HARD_FLOOR_DELAY`` sleep before every call
       (≈ 3 req/s) so we never approach the 5 req/s free-tier ceiling.

    2. Interval token-bucket: a monotonic lock ensures back-pressure when multiple
       concurrent coroutines share one client instance.

    3. Exponential backoff + jitter (via tenacity): on _RateLimited, transport errors,
       or HTTP 429/5xx, waits 2 → 4 → 8 → … → 30 s with random jitter so parallel
       workers do not thunderherd the API after a shared outage.

    Etherscan "200 OK but rate-limited" trap (Section 3): the _unwrap() method checks
    the JSON body for any rate-limit phrase before trusting a 200 response, raising
    _RateLimited so tenacity triggers backoff rather than silently returning empty data.
    """

    def __init__(self, calls_per_second: Optional[float] = None, max_retries: int = _MAX_RETRIES,
                 sleep: Callable[[float], Awaitable] = asyncio.sleep, clock: Callable[[], float] = time.monotonic):
        self.interval = 1.0 / (calls_per_second or config.EXPLORER_CALLS_PER_SECOND)
        self.max_retries = max_retries
        self._sleep, self._clock = sleep, clock
        self._lock = asyncio.Lock()
        self._next_at = 0.0
        self.calls = 0

    async def _throttle(self) -> None:
        """Token-bucket: ensures at most 1 call per self.interval, shared across coroutines."""
        async with self._lock:
            wait = self._next_at - self._clock()
            if wait > 0:
                await self._sleep(wait)
            self._next_at = max(self._clock(), self._next_at) + self.interval

    async def _call(self, chain: str, **params: Any) -> Any:
        spec = get_chain(chain)
        if spec is None:
            raise ExplorerError(f"unknown chain {chain!r}")
        if not config.explorer_configured(chain):
            raise ExplorerNotConfigured(f"no explorer configured for {chain}: set ETHERSCAN_API_KEY")
        query = {"chainid": spec.chain_id, "module": "account", **params}
        if config.ETHERSCAN_API_KEY:
            query["apikey"] = config.ETHERSCAN_API_KEY
        url = config.explorer_url(chain)

        # Build a tenacity-decorated inner function bound to this call's arguments.
        # We rebuild it each time so the closure captures the correct url/query.
        @retry(
            retry=retry_if_exception_type((_RateLimited, httpx.TransportError, httpx.HTTPStatusError)),
            stop=stop_after_attempt(self.max_retries + 1),
            # Section 2: exponential backoff 2→4→8→…→30s with built-in jitter
            wait=wait_exponential_jitter(initial=_BACKOFF_MIN, max=_BACKOFF_MAX, jitter=1.0),
            before_sleep=before_sleep_log(logger, logging.WARNING),
            sleep=self._sleep,   # injectable, so tests don't wait out real backoff
            reraise=True,
        )
        async def _do_fetch() -> Any:
            # Section 1: proactive hard-floor delay before EVERY call
            await self._sleep(_HARD_FLOOR_DELAY)
            await self._throttle()
            self.calls += 1
            try:
                return self._unwrap(await _http_get_json(url, query))
            except httpx.HTTPStatusError as e:
                if e.response.status_code == 429 or e.response.status_code >= 500:
                    raise  # retryable: tenacity will back off
                raise ExplorerError(f"explorer HTTP error: {_redact(e)}") from None

        try:
            return await _do_fetch()
        except _RateLimited as e:
            raise ExplorerError(f"rate limit not resolved after {self.max_retries} retries: {e}") from None
        except (httpx.TransportError, httpx.HTTPStatusError) as e:
            raise ExplorerError(f"explorer request failed: {_redact(e)}") from None

    @staticmethod
    def _unwrap(data: Any) -> Any:
        """
        Etherscan envelope: {"status", "message", "result"}.

        Section 3 — Etherscan "200 OK" rate-limit trap:
        Etherscan returns HTTP 200 even when rate-limited; the signal is buried in the
        JSON body as e.g. ``"message": "Max rate limit reached"``.
        We detect ALL known rate-limit phrases so callers never mistake an empty
        rate-limited response for a wallet with no transactions.
        """
        if not isinstance(data, dict):
            raise ExplorerError(f"unexpected explorer response: {_redact(str(data)[:120])}")
        result, message = data.get("result"), str(data.get("message", ""))
        text = f"{message} {result if isinstance(result, str) else ''}".lower()

        # Section 3: check rate-limit BEFORE checking status==1 because Etherscan
        # occasionally sends status 1 alongside a rate-limit message on edge cases.
        _RATE_LIMIT_PHRASES = (
            "max rate limit reached",
            "rate limit",
            "too many requests",
            "request rate limit",
        )
        if any(phrase in text for phrase in _RATE_LIMIT_PHRASES):
            raise _RateLimited(f"Etherscan rate-limit body detected: {text[:120]!r}")

        if data.get("status") == "1":
            return result
        if isinstance(result, list) or "no transactions found" in text or "no records found" in text:
            return []
        if "not supported for this chain" in text:
            raise ExplorerUnsupportedChain(
                "the explorer plan does not cover this chain (Etherscan's free API excludes e.g. BNB Smart Chain): "
                "upgrade the plan or set EXPLORER_URL_<CHAIN>")
        if "api key" in text:
            raise ExplorerAuthError("the explorer rejected the API key")
        raise ExplorerError(f"explorer error: {_redact(text.strip())}")

    async def token_transfers(self, chain: str, address: str, since_ts: Optional[int],
                              max_pages: Optional[int] = None) -> Tuple[List[Dict], bool]:
        """
        ERC-20 transfers of `address` since `since_ts` (None = everything), oldest first. Returns (rows, truncated).
        Pages newest-first with a block cursor, so the explorer's 10,000-record result window never applies.
        """
        max_pages = max_pages or config.BACKFILL_MAX_PAGES
        rows: List[Dict] = []
        cursor: Optional[int] = None
        truncated = False

        for _ in range(max_pages):
            params = {"action": "tokentx", "address": address, "page": 1, "offset": PAGE_SIZE, "sort": "desc"}
            if cursor is not None:
                params["endblock"] = cursor
            batch = await self._call(chain, **params)
            if not batch:
                break
            if cursor is not None:  # the cursor block is returned again, in full: replace what we kept of it
                rows = [r for r in rows if int(r["blockNumber"]) != cursor]
            rows += batch

            oldest_ts = min(int(r["timeStamp"]) for r in batch)
            if len(batch) < PAGE_SIZE or (since_ts is not None and oldest_ts < since_ts):
                break
            next_cursor = min(int(r["blockNumber"]) for r in batch)
            if next_cursor == cursor:  # one block holds more than a page: cannot advance
                truncated = True
                break
            cursor = next_cursor
        else:
            truncated = True

        if since_ts is not None:
            rows = [r for r in rows if int(r["timeStamp"]) >= since_ts]
        rows.sort(key=lambda r: (int(r["blockNumber"]), int(r.get("transactionIndex") or 0)))
        return rows, truncated

    async def token_balance(self, chain: str, address: str, contract: str) -> int:
        """Current balance in the token's smallest unit."""
        result = await self._call(chain, action="tokenbalance", address=address, contractaddress=contract, tag="latest")
        try:
            return int(result)
        except (TypeError, ValueError):
            raise ExplorerError(f"unexpected balance for {contract}: {_redact(result)!r}") from None


# ----------------------------------------------------------------------------- explorer rows -> transfers

def rows_to_transfers(chain: str, address: str, rows: List[Dict]) -> Tuple[List[NormalizedTransfer], int]:
    """Explorer rows -> the pipeline's NormalizedTransfer. Returns (transfers, rows skipped for unknown decimals)."""
    address = address.lower()
    transfers: List[NormalizedTransfer] = []
    seen: Counter = Counter()
    no_decimals = 0
    for r in rows:
        frm, to = (r.get("from") or "").lower(), (r.get("to") or "").lower()
        value, token = str(r.get("value", "0")), (r.get("contractAddress") or "").lower()
        if not token or address not in (frm, to) or frm == to or not value.isdigit() or int(value) == 0:
            continue  # not ours, a self-transfer (no net effect) or a zero-value transfer (spam)
        try:
            decimals = int(r["tokenDecimal"])
        except (KeyError, TypeError, ValueError):
            no_decimals += 1  # decimals unknown: guessing could be off by 10^12
            continue
        key = (r["hash"].lower(), frm, to, token, value)
        seen[key] += 1
        transfers.append(NormalizedTransfer(
            chain=chain, tx_hash=r["hash"].lower(),
            log_index=synthetic_log_index("token", frm, to, token, value, seen[key] - 1),  # explorers give no logIndex
            from_addr=frm, to_addr=to, token_addr=token, amount=value, decimals=decimals,
            block=int(r["blockNumber"]), timestamp=datetime.fromtimestamp(int(r["timeStamp"]), timezone.utc),
            category="token"))
    return transfers, no_decimals


# ----------------------------------------------------------------------------- seeding


async def _value_historically(c: TradeCandidate, trade, chain: str, provider: HistoricalPriceProvider):
    """Price an otherwise unpriced trade at ITS OWN time (never today's price)."""
    token, raw = (c.token_out_addr, c.amount_out) if c.token_out_addr else (c.token_in_addr, c.amount_in)
    decimals = get_token_info(token, chain)[1] if token else None
    if decimals is None:
        return trade
    price = await provider.get_price(chain, token, c.timestamp)
    if price is None:
        return trade
    value = Decimal(int(raw)) / (Decimal(10) ** decimals) * price
    return replace(trade, price_usd=float(price), value_usd=float(value), price_source="defillama_historical",
                   confidence="low")


async def seed_history(db: Database, chain: str, address: str, transfers: List[NormalizedTransfer],
                       provider: Optional[HistoricalPriceProvider], result: BackfillResult) -> None:
    """Run the live pipeline's netflow + pricing over historical transfers and bulk-insert the trades."""
    remember_decimals(transfers)
    await db.save_transfers([(t.chain, t.tx_hash, t.log_index, t.from_addr, t.to_addr, t.token_addr, t.amount,
                              t.decimals, t.timestamp) for t in transfers])

    candidates = [c for c in compute_netflows(transfers) if c.wallet_addr == address]
    for c in candidates:
        assign_side(c)

    lookups = 0
    trades_batch: List[Dict[str, Any]] = []
    for c in candidates:
        trade = price_trade(c)  # stablecoin legs and stablecoin swaps: exact, no network
        if not trade.value_usd and provider is not None and lookups < MAX_PRICE_LOOKUPS:
            lookups += 1
            trade = await _value_historically(c, trade, chain, provider)
        unpriced = not trade.value_usd
        if unpriced and trade.trade_type != "swap":
            result.trades_unpriced_skipped += 1  # same rule as the live pipeline: unpriced transfers are mostly spam
            continue
        trades_batch.append({
            "chain": chain,
            "tx_hash": trade.tx_hash,
            "wallet_addr": address,
            "trade_type": trade.trade_type,
            "token_in": trade.token_in_addr,
            "token_out": trade.token_out_addr,
            "amount_in": trade.amount_in,
            "amount_out": trade.amount_out,
            "price_usd": None if unpriced else trade.price_usd,
            "value_usd": None if unpriced else trade.value_usd,
            "price_source": trade.price_source,
            "liquidity_usd": None,
            "confidence": trade.confidence,
            "timestamp": trade.timestamp,
        })

    if trades_batch:
        result.trades_saved += await db.save_trades_batch(trades_batch)


# ----------------------------------------------------------------------------- reconciliation

async def reconcile_opening_balances(db: Database, chain: str, address: str, client: ExplorerClient,
                                     since: Optional[datetime], provider: Optional[HistoricalPriceProvider],
                                     result: BackfillResult, max_checks: int = MAX_BALANCE_CHECKS) -> None:
    """
    Make the ledger agree with the chain. For every token the wallet touched:
        opening balance = real balance now - net flow recorded in the window
    A positive value means the wallet already held that much before the window; it is stored as a flagged
    (`opening_balance`, estimated-cost) deposit just before the window, so later sales have something to sell.
    A negative value (ledger holds more than the chain says) cannot be repaired and is reported.
    All opening-balance upserts and removals are persisted in a single batch DB transaction.
    """
    trades = [t for t in await db.get_wallet_trades(address, chain) if t["price_source"] != "opening_balance"]
    tokens = {t[k] for t in trades for k in ("token_in", "token_out") if t[k]}
    decimals_seen = await db.get_token_decimals(chain, list(tokens))
    ledgers, _ = build_ledgers(trades, chain, decimals_seen)

    busiest = sorted(ledgers, key=lambda tok: len(ledgers[tok]), reverse=True)[:max_checks]
    upserts: List[Dict[str, Any]] = []
    remove_tokens: List[str] = []

    for token in busiest:
        txs = ledgers[token]
        decimals = get_token_info(token, chain)[1]
        if decimals is None:
            decimals = decimals_seen.get(token)
        net = sum((t["amount"] if t["side"] in ("buy", "transfer_in") else -t["amount"] for t in txs), Decimal(0))
        try:
            actual = Decimal(await client.token_balance(chain, address, token)) / (Decimal(10) ** decimals)
        except (ExplorerNotConfigured, ExplorerAuthError, ExplorerUnsupportedChain):
            raise
        except ExplorerError as e:
            result.balance_checks_failed += 1
            logger.warning(f"Balance check failed for {token} on {chain}: {_redact(e)}")
            continue

        gap = actual - net
        tolerance = (abs(actual) + abs(net)) * OPENING_TOLERANCE
        if gap > tolerance:
            first = as_utc(min(t["timestamp"] for t in txs))  # naive DB values are UTC: never .timestamp() them raw
            opening_ts = (since.timestamp() if since else first.timestamp()) - 1
            price = await provider.get_price(chain, token, opening_ts) if provider else None
            amount_raw = int(gap * (Decimal(10) ** decimals))
            upserts.append({
                "token": token,
                "amount_raw": amount_raw,
                "price_usd": float(price) if price else None,
                "value_usd": float(price * gap) if price else None,
                "when": datetime.fromtimestamp(opening_ts, timezone.utc),
            })
            result.opening_balances.append({"token": token, "amount": float(gap), "price_usd": float(price) if price else None})
        else:
            remove_tokens.append(token)
            if gap < -tolerance:
                result.balance_mismatches.append({"token": token, "ledger": float(net), "on_chain": float(actual)})

    if upserts or remove_tokens:
        await db.set_opening_balances_batch(address, chain, upserts=upserts, remove_tokens=remove_tokens)


# ----------------------------------------------------------------------------- entry point

async def backfill_wallet(db: Database, chain: str, address: str, *, days: Optional[int] = None,
                          client: Optional[ExplorerClient] = None,
                          price_provider: Optional[HistoricalPriceProvider] = None,
                          reconcile: bool = True) -> BackfillResult:
    """
    Seed a wallet's past activity (last `days` days; 0 = all; default BACKFILL_DAYS) and reconcile balances.
    Idempotent: transfers and trades are deduplicated, opening balances are replaced, so running it twice is safe.
    Raises ExplorerError (or a subclass) if the history cannot be fetched.
    """
    address = address.lower()
    days = config.BACKFILL_DAYS if days is None else days
    since = datetime.fromtimestamp(time.time() - days * 86400, timezone.utc) if days > 0 else None
    client = client or ExplorerClient()
    result = BackfillResult(chain=chain, address=address, days=days, since=since)

    rows, result.truncated = await client.token_transfers(chain, address, int(since.timestamp()) if since else None)
    transfers, result.skipped_unknown_decimals = rows_to_transfers(chain, address, rows)
    result.transfers_seen = len(transfers)
    result.activity_timestamps = sorted({t.timestamp.timestamp() for t in transfers})
    if result.truncated:
        logger.warning(f"{address} on {chain}: more activity than BACKFILL_MAX_PAGES allows; oldest part is missing")

    await seed_history(db, chain, address, transfers, price_provider, result)
    if reconcile:
        await reconcile_opening_balances(db, chain, address, client, since, price_provider, result)
    logger.info(f"Backfilled {address} on {chain}: {result.transfers_seen} transfers -> {result.trades_saved} trades, "
                f"{len(result.opening_balances)} opening balance(s), truncated={result.truncated}")
    return result

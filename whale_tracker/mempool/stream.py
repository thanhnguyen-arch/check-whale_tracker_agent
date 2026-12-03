"""Alchemy pending-transaction stream -> noise filters -> observation buffer -> Redis pub/sub.

    WebSocket handlers (never await anything slow)
        on_tx:   put_nowait(("tx", tx, head_at_arrival))
        on_head: detector.on_new_head(n); put_nowait(("head", n))      <- release marker, same FIFO queue
        |  bounded asyncio.Queue (drop-oldest when full: a stale pending tx is worth less than a fresh one)
        v
    N worker tasks, each item handled synchronously right after dequeue (so in exact arrival order):
        tx   -> decode_swap -> PingPongDetector.check(head_at_arrival)
                   buy  -> HoldBuffer.hold                         (not published yet)
                   sell, clean -> publish now
                   sell, round trip -> drop it AND cancel the held buy (whole round trip vanishes)
                   new ban -> cancel all held buys of the wallet; persist wallet_flags in the background
        head -> HoldBuffer.due(n) -> [optional on-chain confirm] -> publish

Because the release marker for block H+k travels through the same FIFO as the txs, every sell that arrived while
the head was <= H+k-1 is checked before the buys due at H+k are released: no race between the two paths.

Run:  python -m mempool.stream     (settings: MEMPOOL_* / REDIS_URL / PINGPONG_* in config.py)
"""
import asyncio
import json
import logging
import time
from typing import Any, Awaitable, Callable, Dict, List, Optional

import httpx

from whale_tracker.mempool.decoder import SwapIntent, decode_swap
from whale_tracker.mempool.holdbuffer import HoldBuffer
from whale_tracker.mempool.pingpong import PingPongDetector, Verdict

logger = logging.getLogger(__name__)

Publish = Callable[[str], Awaitable[Any]]
OnBan = Callable[[SwapIntent, Verdict], Awaitable[Any]]
Confirm = Callable[[str], Awaitable[bool]]  # tx_hash -> mined and successful?

_TX, _HEAD = "tx", "head"


class MempoolPipeline:
    def __init__(self, detector: PingPongDetector, publish: Publish, on_ban: Optional[OnBan] = None,
                 chain: str = "ethereum", workers: int = 4, queue_size: int = 20_000,
                 hold_blocks: Optional[int] = None, confirm: Optional[Confirm] = None):
        """
        hold_blocks: None -> detector.max_blocks + 1 (the smallest value that closes the first-buy leak);
                     0 -> publish buys immediately (old behaviour). Smaller than max_blocks + 1 is refused.
        confirm:     optional async check run on each released buy; False (dropped / reverted / not mined) = drop.
        """
        self.detector = detector
        self.chain = chain
        self._publish = publish
        self._on_ban = on_ban
        self._confirm = confirm
        if hold_blocks is None:
            hold_blocks = detector.max_blocks + 1
        if 0 < hold_blocks <= detector.max_blocks:
            raise ValueError(f"hold_blocks must be 0 or > max_blocks ({detector.max_blocks}); "
                             "a shorter hold releases buys before their round trip can be seen")
        self.buffer: Optional[HoldBuffer] = HoldBuffer(hold_blocks) if hold_blocks else None
        self._queue: asyncio.Queue = asyncio.Queue(maxsize=queue_size)
        self._n_workers = workers
        self._workers: list = []
        self._background: set = set()
        self.counters: Dict[str, int] = {"received": 0, "overflow_dropped": 0, "not_swap": 0, "held": 0,
                                         "held_cancelled": 0, "unconfirmed": 0, "published": 0,
                                         "publish_errors": 0}

    # --- producer side: called from the WebSocket handlers, must stay non-blocking

    def submit(self, tx: Dict[str, Any]) -> None:
        self.counters["received"] += 1
        self._enqueue((_TX, tx, self.detector.head_block))

    def on_head(self, block_number: int) -> None:
        self.detector.on_new_head(block_number)
        if self.buffer is not None:
            self._enqueue((_HEAD, self.detector.head_block))

    def _enqueue(self, item: tuple) -> None:
        try:
            self._queue.put_nowait(item)
        except asyncio.QueueFull:
            self._queue.get_nowait()  # drop the oldest, keep the freshest (a lost marker is caught by the next)
            self._queue.task_done()
            self.counters["overflow_dropped"] += 1
            self._queue.put_nowait(item)

    # --- consumer side

    def start(self) -> None:
        self._workers = [asyncio.create_task(self._worker(i), name=f"mempool-worker-{i}")
                         for i in range(self._n_workers)]

    async def stop(self) -> None:
        for w in self._workers:
            w.cancel()
        await asyncio.gather(*self._workers, *self._background, return_exceptions=True)

    async def drain(self) -> None:
        """Wait until everything submitted so far has been processed (tests, graceful shutdown)."""
        await self._queue.join()

    def _message(self, swap: SwapIntent, seen_head: int, released_head: Optional[int] = None,
                 confirmed: Optional[bool] = None) -> str:
        return json.dumps({
            "chain": self.chain, "tx_hash": swap.tx_hash, "wallet": swap.wallet, "router": swap.router,
            "token": swap.token, "side": swap.side, "eth_value_wei": str(swap.eth_value_wei),
            "seen_head": seen_head, "released_head": released_head, "confirmed": confirmed,
            "published_at": time.time(),
        })

    def handle_tx(self, tx: Dict[str, Any], head: int) -> Optional[str]:
        """Synchronous: decode + filter (+ hold). Returns a message to publish now, or None."""
        swap = decode_swap(tx)
        if swap is None:
            self.counters["not_swap"] += 1
            return None
        verdict = self.detector.check(swap, head=head)
        if not verdict.keep:
            self.counters[verdict.reason] = self.counters.get(verdict.reason, 0) + 1
            if self.buffer is not None:
                cancelled = (self.buffer.cancel_wallet(swap.wallet) if verdict.banned_now
                             else self.buffer.cancel(swap.wallet, swap.token))
                self.counters["held_cancelled"] += len(cancelled)
            if verdict.banned_now:
                logger.info("ping-pong ban %s token=%s gap=%s tx=%s", swap.wallet, swap.token,
                            verdict.block_gap, swap.tx_hash)
                if self._on_ban:
                    self._spawn(self._on_ban(swap, verdict))
            return None
        if swap.side == "buy" and self.buffer is not None:
            self.buffer.hold(swap, head)
            self.counters["held"] += 1
            return None
        return self._message(swap, head)

    async def _release(self, head: int) -> List[str]:
        out = []
        for swap, seen_head in self.buffer.due(head):  # popped synchronously, before the first await below
            confirmed = None
            if self._confirm is not None:
                try:
                    confirmed = await self._confirm(swap.tx_hash)
                except Exception as e:
                    logger.warning("confirm failed for %s: %s", swap.tx_hash, e)
                    confirmed = False
                if not confirmed:
                    self.counters["unconfirmed"] += 1
                    continue
            out.append(self._message(swap, seen_head, released_head=head, confirmed=confirmed))
        return out

    async def _publish_one(self, message: str) -> None:
        try:
            await self._publish(message)
            self.counters["published"] += 1
        except Exception as e:  # Redis hiccup: lose this message, never the worker
            self.counters["publish_errors"] += 1
            logger.warning("publish failed: %s", e)

    async def _worker(self, n: int) -> None:
        while True:
            item = await self._queue.get()
            try:
                if item[0] == _TX:
                    message = self.handle_tx(item[1], item[2])
                    if message is not None:
                        await self._publish_one(message)
                else:
                    for message in await self._release(item[1]):
                        await self._publish_one(message)
            except Exception:
                logger.exception("worker %d: unexpected error on %s", n, item[0])
            finally:
                self._queue.task_done()

    def _spawn(self, coro: Awaitable[Any]) -> None:
        task = asyncio.ensure_future(coro)
        self._background.add(task)
        task.add_done_callback(self._background.discard)
        task.add_done_callback(lambda t: t.cancelled() or not t.exception()
                               or logger.warning("on_ban failed: %s", t.exception()))


def _block_number(head: Any) -> int:
    n = head.get("number") if isinstance(head, dict) else getattr(head, "number", None)
    return int(n, 16) if isinstance(n, str) else int(n or 0)


async def stream_forever(ws_url: str, routers: list, pipeline: MempoolPipeline, stall_after_s: float = 90.0) -> None:
    """Keep the Alchemy subscriptions alive: reconnect with backoff on errors, closes, or a silent socket."""
    from web3 import AsyncWeb3, WebSocketProvider

    last_head = {"at": time.monotonic()}

    async def on_head(ctx) -> None:
        pipeline.on_head(_block_number(ctx.result))
        last_head["at"] = time.monotonic()

    async def on_tx(ctx) -> None:
        pipeline.submit(ctx.result)

    async def watchdog() -> None:
        while True:
            await asyncio.sleep(stall_after_s / 3)
            if time.monotonic() - last_head["at"] > stall_after_s:
                raise TimeoutError(f"no new block for {stall_after_s:.0f}s")

    backoff = 1.0
    while True:
        try:
            async with AsyncWeb3(WebSocketProvider(ws_url)) as w3:
                await w3.eth.subscribe("newHeads", handler=on_head)
                await w3.eth.subscribe("alchemy_pendingTransactions",
                                       {"toAddress": routers, "hashesOnly": False}, handler=on_tx)
                logger.info("mempool stream connected: %d routers", len(routers))
                last_head["at"] = time.monotonic()
                backoff = 1.0
                tasks = [asyncio.create_task(w3.subscription_manager.handle_subscriptions(run_forever=True)),
                         asyncio.create_task(watchdog())]
                try:
                    done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
                    for t in done:
                        t.result()  # re-raise the watchdog / listener error, if any
                    logger.warning("subscription handler stopped (socket closed)")
                finally:
                    for t in tasks:
                        t.cancel()
                    await asyncio.gather(*tasks, return_exceptions=True)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.warning("mempool stream error: %s", e)
        logger.info("reconnecting in %.0fs (stats %s %s)", backoff, pipeline.counters, pipeline.detector.stats())
        await asyncio.sleep(backoff)
        backoff = min(backoff * 2, 60.0)


async def main() -> None:
    import redis.asyncio as aioredis

    from whale_tracker.core import config
    from whale_tracker.db import Database

    ws_url = config.MEMPOOL_WS_URL or f"wss://eth-mainnet.g.alchemy.com/v2/{config.ALCHEMY_API_KEY}"
    if not config.MEMPOOL_WS_URL and not config.ALCHEMY_API_KEY:
        raise SystemExit("Set MEMPOOL_WS_URL or ALCHEMY_API_KEY")

    ban_ttl_s = config.PINGPONG_BAN_HOURS * 3600
    detector = PingPongDetector(max_blocks=config.PINGPONG_MAX_BLOCKS,
                                strikes_to_ban=config.PINGPONG_STRIKES_TO_BAN, ban_ttl_s=ban_ttl_s)

    db = Database(config.DATABASE_URL or config.DATABASE_PATH)
    await db.init()
    for address, flags in (await db.get_flagged_addresses(config.MEMPOOL_CHAIN)).items():
        if "ping_pong" in flags:
            detector.ban(address)  # warm start: bans survive restarts (TTL restarts from now)

    async def persist_ban(swap: SwapIntent, verdict: Verdict) -> None:
        from datetime import timedelta
        await db.upsert_wallet_flag(config.MEMPOOL_CHAIN, swap.wallet, "ping_pong",
                                    evidence={"tx_hash": swap.tx_hash, "token": swap.token,
                                              "block_gap": verdict.block_gap},
                                    ttl=timedelta(seconds=ban_ttl_s))

    http = httpx.AsyncClient(timeout=5.0)
    rpc_url = ws_url.replace("wss://", "https://", 1).replace("ws://", "http://", 1)
    confirm = make_receipt_confirm(http, rpc_url) if config.MEMPOOL_CONFIRM_BEFORE_PUBLISH else None

    redis = aioredis.from_url(config.REDIS_URL)
    pipeline = MempoolPipeline(detector, publish=lambda msg: redis.publish(config.MEMPOOL_CHANNEL, msg),
                               on_ban=persist_ban, chain=config.MEMPOOL_CHAIN,
                               workers=config.MEMPOOL_WORKERS, queue_size=config.MEMPOOL_QUEUE_SIZE,
                               hold_blocks=config.MEMPOOL_HOLD_BLOCKS, confirm=confirm)
    pipeline.start()
    try:
        await stream_forever(ws_url, config.MEMPOOL_ROUTERS, pipeline)
    finally:
        await pipeline.stop()
        await redis.aclose()
        await http.aclose()
        await db.dispose()


def make_receipt_confirm(http: "httpx.AsyncClient", rpc_url: str) -> Confirm:
    """True only if the tx is mined AND succeeded (status 0x1). Not mined yet / dropped / reverted -> False."""
    async def confirm(tx_hash: str) -> bool:
        r = await http.post(rpc_url, json={"jsonrpc": "2.0", "id": 1, "method": "eth_getTransactionReceipt",
                                           "params": [tx_hash]})
        r.raise_for_status()
        receipt = r.json().get("result")
        return bool(receipt) and receipt.get("status") == "0x1"
    return confirm


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    asyncio.run(main())

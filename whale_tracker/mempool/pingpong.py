"""Ping-pong (wash/volume-farming) detector for pending swaps.

Rule: a wallet that BUYS a token and SELLS the same token again within `max_blocks` blocks is farming volume, not
trading. In the mempool nothing has a block number yet, so distances are measured in chain-head blocks: a buy seen
while the head was H_b and a sell seen while the head is H_s are H_s - H_b blocks apart (both mine at >= head + 1).
Buys that are already mined (from the webhook pipeline) can be fed in with their exact block via `record_buy`.

Verdicts:
  * the round-trip SELL is always dropped (it is never a signal);
  * after `strikes_to_ban` round trips inside `strike_window_s`, the WALLET is banned for `ban_ttl_s`, and every
    swap it sends is dropped. One fast flip is not enough by default: legit traders also dump a honeypot or rug
    within a block or two. Set strikes_to_ban=1 for the strict reading of the rule.

Performance: every method is synchronous, O(1) amortized, and allocation-light. It is meant to be called straight
from the event loop: there is no await, so it can never stall the WebSocket reader and needs no locks. Memory is
bounded by `max_tracked` (LRU eviction) on every table.
"""
import time
from collections import OrderedDict
from dataclasses import dataclass
from typing import Callable, Optional, Tuple

from mempool.decoder import SwapIntent

REASON_ROUNDTRIP = "ping_pong_roundtrip"
REASON_BANNED = "ping_pong_banned"


@dataclass(frozen=True)
class Verdict:
    keep: bool
    reason: Optional[str] = None
    block_gap: Optional[int] = None
    banned_now: bool = False  # True exactly once per ban: the caller persists the flag (wallet_flags) on this


KEEP = Verdict(keep=True)


class PingPongDetector:
    def __init__(
        self,
        max_blocks: int = 5,
        strikes_to_ban: int = 2,
        strike_window_s: float = 6 * 3600,
        ban_ttl_s: float = 24 * 3600,
        max_tracked: int = 200_000,
        clock: Callable[[], float] = time.monotonic,
        retain_extra_blocks: int = 10,
    ):
        if max_blocks < 0 or strikes_to_ban < 1:
            raise ValueError("max_blocks must be >= 0 and strikes_to_ban >= 1")
        self.max_blocks = max_blocks
        self.strikes_to_ban = strikes_to_ban
        self.strike_window_s = strike_window_s
        self.ban_ttl_s = ban_ttl_s
        self.max_tracked = max_tracked
        # Buys are kept this many blocks PAST the detection window before being pruned. A sell is judged against
        # the head at which it ARRIVED, but it may sit in the queue while new heads come in; pruning exactly at
        # max_blocks would delete its buy first and let the round trip through.
        self.retain_extra_blocks = retain_extra_blocks
        self._clock = clock

        self.head_block = 0
        # (wallet, token) -> block of the latest buy. Insertion order ~ block order, so expiry pops from the front.
        self._buys: "OrderedDict[Tuple[str, str], int]" = OrderedDict()
        self._strikes: "OrderedDict[str, Tuple[int, float]]" = OrderedDict()  # wallet -> (count, first strike at)
        self._bans: "OrderedDict[str, float]" = OrderedDict()                 # wallet -> expires at (clock)

    # ------------------------------------------------------------------ inputs

    def on_new_head(self, block_number: int) -> None:
        """Advance the chain head and forget buys too old to ever pair with a sell."""
        if block_number <= self.head_block:
            return  # reorg / out-of-order head: keep the highest one seen
        self.head_block = block_number
        horizon = block_number - self.max_blocks - self.retain_extra_blocks
        buys = self._buys
        while buys:
            key, blk = next(iter(buys.items()))
            if blk >= horizon:
                break
            buys.popitem(last=False)

    def record_buy(self, wallet: str, token: str, block: Optional[int] = None) -> None:
        """Remember a buy. `block` = mined block, or None for a pending buy (uses the current head)."""
        key = (wallet.lower(), token.lower())
        blk = self.head_block if block is None else block
        prev = self._buys.pop(key, None)
        self._buys[key] = blk if prev is None else max(prev, blk)
        if len(self._buys) > self.max_tracked:
            self._buys.popitem(last=False)

    def ban(self, wallet: str, ttl_s: Optional[float] = None) -> None:
        """Ban directly (e.g. warm-start from wallet_flags at boot)."""
        wallet = wallet.lower()
        self._bans.pop(wallet, None)
        self._bans[wallet] = self._clock() + (self.ban_ttl_s if ttl_s is None else ttl_s)
        if len(self._bans) > self.max_tracked:
            self._bans.popitem(last=False)

    # ------------------------------------------------------------------ verdict

    def is_banned(self, wallet: str) -> bool:
        expires = self._bans.get(wallet)
        if expires is None:
            return False
        if expires <= self._clock():
            del self._bans[wallet]
            return False
        return True

    def check(self, swap: SwapIntent, head: Optional[int] = None) -> Verdict:
        """Decide whether a pending swap may go to the queue. Records buys as a side effect.

        `head`: the chain head when the tx was RECEIVED. Pass it whenever the tx waited in a queue: measuring
        against the head at processing time would stretch the gap, and a 5-block round trip that sat in the
        queue while a block arrived would look like 6 blocks and slip through.
        """
        h = self.head_block if head is None else head
        wallet = swap.wallet
        if self.is_banned(wallet):
            return Verdict(keep=False, reason=REASON_BANNED)

        if swap.side == "buy":
            self.record_buy(wallet, swap.token, block=h)
            return KEEP

        key = (wallet, swap.token)
        buy_block = self._buys.get(key)
        if buy_block is None:
            return KEEP
        gap = h - buy_block
        if gap > self.max_blocks:
            return KEEP
        del self._buys[key]  # this round trip is consumed; the next buy starts a new one

        banned_now = self._strike(wallet)
        return Verdict(keep=False, reason=REASON_ROUNDTRIP, block_gap=max(gap, 0), banned_now=banned_now)

    def _strike(self, wallet: str) -> bool:
        now = self._clock()
        count, first = self._strikes.pop(wallet, (0, now))
        if now - first > self.strike_window_s:
            count, first = 0, now
        count += 1
        if count >= self.strikes_to_ban:
            self.ban(wallet)
            return True
        self._strikes[wallet] = (count, first)
        if len(self._strikes) > self.max_tracked:
            self._strikes.popitem(last=False)
        return False

    def stats(self) -> dict:
        return {"head_block": self.head_block, "tracked_buys": len(self._buys),
                "strike_wallets": len(self._strikes), "banned_wallets": len(self._bans)}

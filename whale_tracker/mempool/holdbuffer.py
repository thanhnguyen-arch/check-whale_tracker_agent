"""Observation buffer: hold pending BUYS until the ping-pong window has passed, then release them.

Why: without it, the buy leg of a wash round trip is published the moment it is seen, and the sell that proves it
was a wash only arrives 1-5 blocks later. Holding every buy for `max_blocks + 1` blocks means the sell (if any)
has been seen before the buy is released, so the whole round trip is dropped, not just its second half.

Timing: a buy seen at head H is due once head >= H + hold_blocks. A sell seen at head <= H + max_blocks pairs with
it (PingPongDetector), so hold_blocks = max_blocks + 1 is the smallest safe value. On Ethereum that is ~72s, which
costs nothing for a human reading Telegram and buys a second check for free: by release time the buy has usually
been mined, so it can be confirmed on-chain (dropped / replaced / reverted txs never become alerts).

In-process, not Redis: the detector already lives in this process, and every check must stay synchronous to keep
the WebSocket reader unblocked; a Redis ZSET would add a network round trip per tx for no gain while there is one
listener. Held buys are lost on restart, which is acceptable: they are seconds old and get re-observed when mined.

All methods are synchronous and O(log n) (heap). Memory is bounded by `max_held` (oldest held buy is dropped).
"""
import heapq
import itertools
from typing import Dict, List, Tuple

from whale_tracker.mempool.decoder import SwapIntent


class HoldBuffer:
    def __init__(self, hold_blocks: int, max_held: int = 50_000):
        if hold_blocks < 1:
            raise ValueError("hold_blocks must be >= 1 (0 means: do not use a HoldBuffer)")
        self.hold_blocks = hold_blocks
        self.max_held = max_held
        self._seq = itertools.count()
        self._heap: List[Tuple[int, int]] = []                  # (due_block, seq); entries may be stale
        self._held: Dict[int, Tuple[SwapIntent, int]] = {}      # seq -> (swap, seen_head)
        self._by_wallet: Dict[str, Dict[str, List[int]]] = {}   # wallet -> token -> [seq]
        self.dropped_overflow = 0

    def __len__(self) -> int:
        return len(self._held)

    def hold(self, swap: SwapIntent, seen_head: int) -> None:
        seq = next(self._seq)
        self._held[seq] = (swap, seen_head)
        heapq.heappush(self._heap, (seen_head + self.hold_blocks, seq))
        self._by_wallet.setdefault(swap.wallet, {}).setdefault(swap.token, []).append(seq)
        while len(self._held) > self.max_held:
            self._discard(heapq.heappop(self._heap)[1])  # oldest first; stale seqs are no-ops
            self.dropped_overflow += 1

    def cancel(self, wallet: str, token: str) -> List[SwapIntent]:
        """Remove the wallet's held buys of `token` (its round trip was just detected)."""
        seqs = self._by_wallet.get(wallet, {}).pop(token, [])
        if not self._by_wallet.get(wallet):
            self._by_wallet.pop(wallet, None)
        return [self._held.pop(s)[0] for s in seqs if s in self._held]

    def cancel_wallet(self, wallet: str) -> List[SwapIntent]:
        """Remove every held buy of a wallet (it was just banned)."""
        tokens = self._by_wallet.pop(wallet, {})
        return [self._held.pop(s)[0] for seqs in tokens.values() for s in seqs if s in self._held]

    def due(self, head: int) -> List[Tuple[SwapIntent, int]]:
        """Pop every held buy whose window has closed at `head`: [(swap, seen_head)], oldest first."""
        out = []
        heap = self._heap
        while heap and heap[0][0] <= head:
            seq = heapq.heappop(heap)[1]
            entry = self._held.get(seq)
            if entry is not None:
                self._discard(seq)
                out.append(entry)
        return out

    def _discard(self, seq: int) -> None:
        entry = self._held.pop(seq, None)
        if entry is None:
            return
        swap = entry[0]
        tokens = self._by_wallet.get(swap.wallet)
        if tokens is None:
            return
        seqs = tokens.get(swap.token)
        if seqs is not None:
            try:
                seqs.remove(seq)
            except ValueError:
                pass
            if not seqs:
                del tokens[swap.token]
        if not tokens:
            del self._by_wallet[swap.wallet]

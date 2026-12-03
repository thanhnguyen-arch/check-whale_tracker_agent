"""Mempool ping-pong filter: calldata decoding, detector rules, async pipeline, and the v11 schema it persists to."""
import asyncio
import json
from datetime import timedelta

import pytest
from eth_abi import encode
from eth_utils import keccak

from whale_tracker.db import Database
from whale_tracker.mempool.decoder import SwapIntent, decode_swap
from whale_tracker.mempool.holdbuffer import HoldBuffer
from whale_tracker.mempool.pingpong import REASON_BANNED, REASON_ROUNDTRIP, PingPongDetector
from whale_tracker.mempool.stream import MempoolPipeline
from whale_tracker.tests.dbutil import make_db, q1

WETH = "0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2"
TOKEN = "0x1111111111111111111111111111111111111111"
OTHER = "0x2222222222222222222222222222222222222222"
ALICE = "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
ROUTER = "0x7a250d5630b4cf539739df2c5dacb4c659f2488d"


def _calldata(sig: str, args: list) -> str:
    types = sig[sig.index("(") + 1:-1].split(",")
    return "0x" + (keccak(text=sig)[:4] + encode(types, args)).hex()


def buy_tx(wallet=ALICE, token=TOKEN, value=10**18, h="0x01", fn="swapExactETHForTokens"):
    data = _calldata(f"{fn}(uint256,address[],address,uint256)", [1, [WETH, token], wallet, 2**32])
    return {"hash": h, "from": wallet, "to": ROUTER, "value": hex(value), "input": data}


def sell_tx(wallet=ALICE, token=TOKEN, h="0x02", fn="swapExactTokensForETH"):
    data = _calldata(f"{fn}(uint256,uint256,address[],address,uint256)", [10**6, 1, [token, WETH], wallet, 2**32])
    return {"hash": h, "from": wallet, "to": ROUTER, "value": "0x0", "input": data}


def swap(side, wallet=ALICE, token=TOKEN):
    return SwapIntent(tx_hash="0x", wallet=wallet, router=ROUTER, token=token, side=side, eth_value_wei=0)


class Clock:
    def __init__(self):
        self.t = 1000.0

    def __call__(self):
        return self.t


# ----------------------------------------------------------------------------- decoder

@pytest.mark.parametrize("fn", ["swapExactETHForTokens", "swapETHForExactTokens",
                                "swapExactETHForTokensSupportingFeeOnTransferTokens"])
def test_decode_buys(fn):
    s = decode_swap(buy_tx(fn=fn, value=5 * 10**17))
    assert (s.side, s.token, s.wallet, s.eth_value_wei, s.router) == ("buy", TOKEN, ALICE, 5 * 10**17, ROUTER)


@pytest.mark.parametrize("fn", ["swapExactTokensForETH", "swapTokensForExactETH",
                                "swapExactTokensForETHSupportingFeeOnTransferTokens"])
def test_decode_sells(fn):
    s = decode_swap(sell_tx(fn=fn))
    assert (s.side, s.token, s.eth_value_wei) == ("sell", TOKEN, 0)


def test_decode_uses_signer_not_recipient_and_accepts_bytes():
    tx = buy_tx()
    tx["from"] = "0xBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB"
    tx["input"] = bytes.fromhex(tx["input"][2:])
    tx["value"] = 7
    s = decode_swap(tx)
    assert s.wallet == "0x" + "b" * 40 and s.eth_value_wei == 7


@pytest.mark.parametrize("data", ["0x", "0xdeadbeef", buy_tx()["input"][:20], None])
def test_decode_ignores_other_or_broken_calls(data):
    assert decode_swap({"hash": "0x1", "from": ALICE, "to": ROUTER, "input": data}) is None


# ----------------------------------------------------------------------------- detector

def test_buy_then_sell_within_window_is_dropped():
    d = PingPongDetector(max_blocks=5, strikes_to_ban=2)
    d.on_new_head(100)
    assert d.check(swap("buy")).keep
    d.on_new_head(105)
    v = d.check(swap("sell"))
    assert not v.keep and v.reason == REASON_ROUNDTRIP and v.block_gap == 5 and not v.banned_now


def test_same_block_roundtrip_counts():
    d = PingPongDetector()
    d.on_new_head(100)
    d.check(swap("buy"))
    assert d.check(swap("sell")).block_gap == 0


def test_sell_after_window_is_a_real_trade():
    d = PingPongDetector(max_blocks=5)
    d.on_new_head(100)
    d.check(swap("buy"))
    d.on_new_head(106)
    assert d.check(swap("sell")).keep


def test_sell_without_buy_or_of_other_token_passes():
    d = PingPongDetector()
    d.on_new_head(100)
    assert d.check(swap("sell")).keep
    d.check(swap("buy", token=OTHER))
    assert d.check(swap("sell")).keep
    assert d.check(swap("sell", wallet="0x" + "c" * 40, token=OTHER)).keep


def test_second_roundtrip_bans_wallet_and_ban_expires():
    clock = Clock()
    d = PingPongDetector(strikes_to_ban=2, ban_ttl_s=3600, clock=clock)
    d.on_new_head(100)
    for i in range(2):
        d.check(swap("buy"))
        v = d.check(swap("sell"))
    assert v.banned_now and v.reason == REASON_ROUNDTRIP
    # every swap of a banned wallet is dropped, buys included, other tokens included
    assert d.check(swap("buy", token=OTHER)).reason == REASON_BANNED
    clock.t += 3601
    assert d.check(swap("buy", token=OTHER)).keep


def test_strikes_reset_outside_window():
    clock = Clock()
    d = PingPongDetector(strikes_to_ban=2, strike_window_s=60, clock=clock)
    d.on_new_head(100)
    d.check(swap("buy")); d.check(swap("sell"))
    clock.t += 61
    d.check(swap("buy"))
    assert not d.check(swap("sell")).banned_now


def test_strict_mode_bans_on_first_roundtrip():
    d = PingPongDetector(strikes_to_ban=1)
    d.on_new_head(1)
    d.check(swap("buy"))
    assert d.check(swap("sell")).banned_now


def test_roundtrip_is_consumed_once():
    d = PingPongDetector(strikes_to_ban=5)
    d.on_new_head(1)
    d.check(swap("buy"))
    assert not d.check(swap("sell")).keep
    assert d.check(swap("sell")).keep  # second partial sell has no fresh buy to pair with


def test_mined_buy_from_webhook_pipeline_pairs_with_pending_sell():
    d = PingPongDetector(max_blocks=5)
    d.record_buy(ALICE.upper().replace("0X", "0x"), TOKEN, block=200)
    d.on_new_head(203)
    assert d.check(swap("sell")).block_gap == 3


def test_memory_is_bounded_and_old_buys_expire():
    d = PingPongDetector(max_blocks=5, max_tracked=100)
    d.on_new_head(1)
    for i in range(1000):
        d.check(swap("buy", wallet=f"0x{i:040x}"))
    assert d.stats()["tracked_buys"] == 100
    d.on_new_head(1 + 5 + d.retain_extra_blocks)
    assert d.stats()["tracked_buys"] == 100       # still inside window + retention slack
    d.on_new_head(2 + 5 + d.retain_extra_blocks)
    assert d.stats()["tracked_buys"] == 0


def test_head_never_moves_backwards():
    d = PingPongDetector()
    d.on_new_head(100)
    d.on_new_head(90)
    assert d.head_block == 100


# ----------------------------------------------------------------------------- async pipeline + observation buffer

def run_pipeline(steps, hold_blocks=None, confirm=None, strikes=1, start_after=False):
    """steps: ("head", n) | ("tx", tx). Returns (published messages, bans, counters)."""
    published, bans = [], []

    async def scenario():
        async def publish(msg):
            await asyncio.sleep(0)  # yield, like a real network call
            published.append(json.loads(msg))

        async def on_ban(s, v):
            bans.append((s.wallet, v.block_gap))

        p = MempoolPipeline(PingPongDetector(strikes_to_ban=strikes), publish=publish, on_ban=on_ban,
                            workers=3, hold_blocks=hold_blocks, confirm=confirm)
        if not start_after:
            p.start()
        for kind, arg in steps:
            if kind == "head":
                p.on_head(arg)
            else:
                p.submit(arg)
            if not start_after:
                await p.drain()
        if start_after:  # everything sat in the queue while the head moved on
            p.start()
            await p.drain()
        await p.stop()
        return p.counters

    counters = asyncio.run(scenario())
    return published, bans, counters


def test_buy_is_held_then_released_after_the_window():
    pub, _, c = run_pipeline([("head", 100), ("tx", buy_tx(h="0xb1"))] + [("head", 100 + i) for i in range(1, 7)])
    assert [(m["tx_hash"], m["seen_head"], m["released_head"]) for m in pub] == [("0xb1", 100, 106)]
    assert c["held"] == 1 and c["published"] == 1


def test_buy_is_not_released_one_block_early():
    pub, _, _ = run_pipeline([("head", 100), ("tx", buy_tx())] + [("head", 100 + i) for i in range(1, 6)])
    assert pub == []


def test_roundtrip_publishes_nothing_at_all():
    """The first-round leak is closed: neither the buy nor the sell of a round trip reaches Redis."""
    steps = [("head", 100), ("tx", buy_tx(h="0xb1")), ("head", 103), ("tx", sell_tx(h="0xs1"))]
    pub, bans, c = run_pipeline(steps + [("head", 100 + i) for i in range(4, 12)], strikes=2)
    assert pub == [] and c["held_cancelled"] == 1 and c[REASON_ROUNDTRIP] == 1 and bans == []


def test_sell_that_waited_in_the_queue_is_still_caught():
    """Gap is measured at arrival: a 5-block sell must not become 6 blocks because a head arrived meanwhile."""
    async def scenario():
        published = []

        async def publish(msg):
            published.append(msg)

        p = MempoolPipeline(PingPongDetector(strikes_to_ban=5), publish=publish, workers=1)
        p.start()
        p.on_head(100)
        p.submit(buy_tx())
        await p.drain()              # buy processed promptly at head 100
        p.on_head(105)
        p.submit(sell_tx())          # arrives at head 105: gap 5, a round trip...
        p.on_head(106)               # ...but a block lands before any worker gets to it
        await p.drain()
        await p.stop()
        return published, p.counters

    pub, c = asyncio.run(scenario())
    assert pub == [] and c[REASON_ROUNDTRIP] == 1


def test_ban_cancels_every_held_buy_of_the_wallet():
    steps = [("head", 100), ("tx", buy_tx(token=OTHER, h="0xother")), ("tx", buy_tx(h="0xb1")),
             ("tx", sell_tx(h="0xs1")), ("tx", buy_tx(wallet="0x" + "d" * 40, h="0xclean"))]
    pub, bans, c = run_pipeline(steps + [("head", 110)], strikes=1)
    assert [m["tx_hash"] for m in pub] == ["0xclean"]
    assert bans == [(ALICE, 0)] and c["held_cancelled"] == 2


def test_clean_sells_are_not_held():
    pub, _, _ = run_pipeline([("head", 100), ("tx", sell_tx(h="0xs1"))])
    assert [(m["tx_hash"], m["released_head"]) for m in pub] == [("0xs1", None)]


def test_unconfirmed_buys_are_dropped_at_release():
    async def confirm(tx_hash):
        if tx_hash == "0xboom":
            raise ConnectionError("rpc down")
        return tx_hash == "0xmined"

    steps = [("head", 100), ("tx", buy_tx(h="0xmined")), ("tx", buy_tx(token=OTHER, h="0xdropped")),
             ("tx", buy_tx(wallet="0x" + "d" * 40, h="0xboom")), ("head", 106)]
    pub, _, c = run_pipeline(steps, confirm=confirm)
    assert [(m["tx_hash"], m["confirmed"]) for m in pub] == [("0xmined", True)] and c["unconfirmed"] == 2


def test_hold_zero_restores_immediate_publishing_and_short_holds_are_refused():
    pub, _, _ = run_pipeline([("head", 100), ("tx", buy_tx(h="0xb1"))], hold_blocks=0)
    assert [m["tx_hash"] for m in pub] == ["0xb1"]
    with pytest.raises(ValueError):
        MempoolPipeline(PingPongDetector(max_blocks=5), publish=None, hold_blocks=5)


def test_hold_buffer_is_bounded():
    buf = HoldBuffer(hold_blocks=6, max_held=10)
    for i in range(25):
        buf.hold(swap("buy", wallet=f"0x{i:040x}"), seen_head=100 + i)
    assert len(buf) == 10 and buf.dropped_overflow == 15
    assert [s.wallet for s, _ in buf.due(10**9)][0] == f"0x{15:040x}"  # the oldest were dropped
    assert len(buf) == 0 and buf.cancel_wallet(ALICE) == []


def test_pipeline_queue_overflow_drops_oldest_without_blocking():
    async def scenario():
        p = MempoolPipeline(PingPongDetector(), publish=None, workers=0, queue_size=2)
        for i in range(5):
            p.submit({"hash": hex(i)})
        return p.counters["overflow_dropped"], [p._queue.get_nowait()[1]["hash"] for _ in range(2)]

    dropped, kept = asyncio.run(scenario())
    assert dropped == 3 and kept == ["0x3", "0x4"]


def test_publish_failure_does_not_kill_worker():
    async def scenario():
        calls = []

        async def publish(msg):
            calls.append(msg)
            if len(calls) == 1:
                raise ConnectionError("redis down")

        p = MempoolPipeline(PingPongDetector(), publish=publish, workers=1, hold_blocks=0)
        p.start()
        p.submit(buy_tx(h="0x1"))
        p.submit(buy_tx(token=OTHER, h="0x2"))
        await p.drain()
        await p.stop()
        return p.counters

    c = asyncio.run(scenario())
    assert c["publish_errors"] == 1 and c["published"] == 1


# ----------------------------------------------------------------------------- schema v11

def test_v11_columns_and_wallet_flags(tmp_path):
    db = make_db(tmp_path / "t.db")
    assert q1(db, "SELECT MAX(version) FROM _schema")[0] == Database.SCHEMA_VERSION == 11

    async def scenario():
        tid = await db.save_trade("ethereum", "0xabc", ALICE, "swap", WETH, TOKEN, "1", "2", 1.0, 1.0, block_number=123)
        wid = await db.add_wallet(ALICE, "ethereum")
        await db.upsert_wallet_metrics(wid, "ethereum", closed_trades=10, winning_trades=6, win_rate=0.6,
                                       avg_holding_seconds=7200.0, early_entries=2)
        await db.upsert_wallet_flag("ethereum", ALICE.upper().replace("0X", "0x"), "ping_pong", {"gap": 1},
                                    ttl=timedelta(hours=1))
        await db.upsert_wallet_flag("ethereum", ALICE, "ping_pong", {"gap": 2}, ttl=timedelta(hours=1))
        await db.upsert_wallet_flag("ethereum", OTHER, "mev_bot", ttl=timedelta(seconds=-1))  # already expired
        with pytest.raises(ValueError):
            await db.upsert_wallet_flag("ethereum", OTHER, "nonsense")
        return tid, wid, await db.get_flagged_addresses("ethereum")

    tid, wid, flagged = asyncio.run(scenario())
    assert q1(db, "SELECT block_number FROM trades WHERE id = :i", i=tid)[0] == 123
    assert q1(db, "SELECT win_rate, closed_trades, early_entries FROM wallet_metrics WHERE wallet_id = :w", w=wid) == (0.6, 10, 2)
    hits, evidence = q1(db, "SELECT hits, evidence FROM wallet_flags WHERE address = :a", a=ALICE)
    assert hits == 2 and json.loads(evidence) == {"gap": 2}
    assert flagged == {ALICE: ["ping_pong"]}

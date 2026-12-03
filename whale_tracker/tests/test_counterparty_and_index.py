import asyncio
import json
from pathlib import Path

from whale_tracker.tests.dbutil import make_db, q1
from whale_tracker.db import Database
from whale_tracker.pipeline.classifier import classify_trades
from whale_tracker.pipeline.labels import load_labels
from whale_tracker.pipeline.netflow import compute_netflows
from whale_tracker.pipeline.normalizer import normalize_alchemy_payload, synthetic_log_index

WALLET = "0x" + "a" * 40
OTHER = "0x" + "d" * 40
USDC = "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48"
WETH = "0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2"
UNISWAP_V2 = "0x7a250d5630b4cf539739df2c5dacb4c659f2488d"
ONEINCH = "0x1111111254fb6c44bac0bed2854e76f90643097d"
EXCHANGE = "0x881d40237659c96fa4ea5f23b751fc6d06eb0c5f"
BRIDGE = "0x6cc5f688917506a8661c72f670ad268aad50c2f0"
TX = "0x" + "c" * 64

LABELS = load_labels()


def token(frm, to, addr, decimals, raw, log_index=None, tx=TX):
    a = {"fromAddress": frm, "toAddress": to, "hash": tx, "blockNum": "0x10", "category": "token",
         "blockTimestamp": "2026-10-04T12:00:00",
         "rawContract": {"address": addr, "decimals": decimals, "rawValue": hex(raw)}}
    if log_index is not None:
        a["log"] = {"logIndex": hex(log_index)}
    return a


def eth(frm, to, value, category="internal", tx=TX):
    return {"fromAddress": frm, "toAddress": to, "hash": tx, "blockNum": "0x10", "category": category,
            "blockTimestamp": "2026-10-04T12:00:00", "value": value}


def payload(*acts):
    return {"event": {"network": "ETH_MAINNET", "activity": list(acts)}}


def classify_for(wallet, *acts):
    transfers = normalize_alchemy_payload(payload(*acts), "ethereum")
    cands = [c for c in compute_netflows(transfers) if c.wallet_addr == wallet]
    return classify_trades(cands, LABELS)


# ---- counterparty / classifier ----

def test_uniswap_swap_counterparty_is_router_not_token():
    (c,) = classify_for(
        WALLET,
        token(WALLET, UNISWAP_V2, USDC, 6, 100_000 * 10**6, 1),
        token(UNISWAP_V2, WALLET, WETH, 18, 50 * 10**18, 2),
    )
    assert c.trade_type == "swap"
    assert c.counterparty_addr == UNISWAP_V2 != c.token_in_addr
    assert c.counterparty_label == "router"


def test_1inch_swap_picks_receiver_of_largest_outgoing_transfer():
    (c,) = classify_for(
        WALLET,
        token(WALLET, OTHER, USDC, 6, 5 * 10**6, 1),            # small fee leg elsewhere
        token(WALLET, ONEINCH, USDC, 6, 100_000 * 10**6, 2),    # largest leg -> aggregator
        token(ONEINCH, WALLET, WETH, 18, 50 * 10**18, 3),
    )
    assert c.counterparty_addr == ONEINCH
    assert c.counterparty_label == "router"


def test_unlabeled_receiver_gives_no_label():
    (c,) = classify_for(
        WALLET,
        token(WALLET, OTHER, USDC, 6, 100_000 * 10**6, 1),
        token(OTHER, WALLET, WETH, 18, 50 * 10**18, 2),
    )
    assert c.counterparty_addr == OTHER
    assert c.counterparty_label is None


def test_withdraw_counterparty_is_receiver_exchange():
    (c,) = classify_for(WALLET, token(WALLET, EXCHANGE, USDC, 6, 10**9, 1))
    assert c.trade_type == "withdraw"
    assert c.counterparty_addr == EXCHANGE and c.counterparty_label == "exchange"


def test_deposit_counterparty_is_sender_and_bridge_reclassified():
    (c,) = classify_for(WALLET, token(BRIDGE, WALLET, USDC, 6, 10**9, 1))
    assert c.counterparty_addr == BRIDGE and c.counterparty_label == "bridge"
    assert c.trade_type == "bridge"


# ---- log_index uniqueness ----

def test_synthetic_index_is_negative_and_content_derived():
    a = synthetic_log_index("internal", "0x1", "0x2", "NATIVE", "100")
    assert a < 0
    assert a == synthetic_log_index("internal", "0x1", "0x2", "NATIVE", "100")
    assert a != synthetic_log_index("internal", "0x1", "0x2", "NATIVE", "101")
    assert a != synthetic_log_index("internal", "0x1", "0x2", "NATIVE", "100", occurrence=1)


def test_identical_transfers_in_one_payload_stay_distinct():
    ts = normalize_alchemy_payload(payload(eth(WALLET, OTHER, 1.0), eth(WALLET, OTHER, 1.0)), "ethereum")
    assert len({t.log_index for t in ts}) == 2


def test_missing_token_log_index_does_not_default_to_zero():
    ts = normalize_alchemy_payload(payload(token(WALLET, OTHER, USDC, 6, 1), token(WALLET, OTHER, USDC, 6, 2)), "ethereum")
    assert all(t.log_index < 0 for t in ts) and len({t.log_index for t in ts}) == 2


def test_tx_split_across_two_payloads_does_not_overwrite(tmp_path):
    """Each payload carries one internal transfer at position 0 -- the old positional index collided."""
    p1 = payload(eth(WALLET, OTHER, 1.0))
    p2 = payload(eth(OTHER, WALLET, 2.0))
    p1_again = payload(eth(WALLET, OTHER, 1.0))  # redelivery of the first
    db = make_db(tmp_path / "t.db")

    async def save():
        for p in (p1, p2, p1_again):
            ts = normalize_alchemy_payload(p, "ethereum")
            await db.save_transfers([(t.chain, t.tx_hash, t.log_index, t.from_addr, t.to_addr,
                                      t.token_addr, t.amount, t.decimals, t.timestamp) for t in ts])
    asyncio.run(save())
    assert q1(db, "SELECT COUNT(*) FROM transfers")[0] == 2  # both kept, redelivery deduped

import asyncio
from unittest.mock import AsyncMock, patch

import pytest

import whale_tracker.pricing.dexscreener as dex
from whale_tracker.tests.dbutil import make_db, q1
from whale_tracker.db import Database
from whale_tracker.ingest.worker import WebhookWorker
from whale_tracker.models import PricedTrade, TradeCandidate
from whale_tracker.notify.notifier import Notifier
from whale_tracker.pipeline.classifier import classify_trades
from whale_tracker.pipeline.labels import load_label_names, load_labels
from whale_tracker.pipeline.netflow import compute_netflows
from whale_tracker.pipeline.normalizer import normalize_alchemy_payload
from whale_tracker.core.chains import wrapped_native
from whale_tracker.pipeline.token_meta import cache_token, get_token_info
from whale_tracker.pricing.service import base_token_addr, base_token_price
from whale_tracker.signals.engine import build_signal, evaluate_trade

WALLET = "0x" + "a" * 40
POOL = "0x" + "b" * 40
TX = "0x" + "d" * 64
USDC = "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48"
WETH = "0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2"
UNKNOWN = "0x" + "e" * 40


def run(coro):
    return asyncio.run(coro)


def trade(**kw):
    base = dict(chain="arbitrum", tx_hash=TX, wallet_addr=WALLET, trade_type="swap", side="sell",
                token_in_addr="NATIVE", token_out_addr="0xaf88d065e77c8cc2239327c5edb3a432268e5831",
                amount_in="82769006117340659712", amount_out="201356969978",
                price_usd=1.0, value_usd=201356.969978, price_source="stablecoin", confidence="high")
    base.update(kw)
    return PricedTrade(**base)


# ---------- 1. price_at_signal is the BASE token's price ----------

def test_sell_price_is_eth_not_the_stablecoins_one_dollar():
    t = trade()  # the real shadow-test swap: 82.77 ETH sold for $201,357 USDC
    assert base_token_addr(t) == "NATIVE"
    assert base_token_price(t) == pytest.approx(201356.969978 / 82.769006117340659712)
    assert base_token_price(t) != 1.0


def test_buy_price_is_the_bought_assets_price():
    t = trade(side="buy", token_in_addr="0xaf88d065e77c8cc2239327c5edb3a432268e5831",
              token_out_addr="0x82af49447d8a07e3bd95bd0d56f35241523fbab1",
              amount_in=str(100_000 * 10**6), amount_out=str(50 * 10**18),
              price_usd=2000.0, value_usd=100_000.0)
    assert base_token_addr(t) == "0x82af49447d8a07e3bd95bd0d56f35241523fbab1"
    assert base_token_price(t) == pytest.approx(2000.0)


def test_buy_and_sell_of_same_asset_give_comparable_prices():
    usdc = "0xaf88d065e77c8cc2239327c5edb3a432268e5831"
    weth = "0x82af49447d8a07e3bd95bd0d56f35241523fbab1"
    sell = trade(side="sell", token_in_addr=weth, token_out_addr=usdc,
                 amount_in=str(10**18), amount_out=str(2500 * 10**6), value_usd=2500.0)
    buy = trade(side="buy", token_in_addr=usdc, token_out_addr=weth,
                amount_in=str(2500 * 10**6), amount_out=str(10**18), value_usd=2500.0)
    assert base_token_price(sell) == pytest.approx(base_token_price(buy)) == pytest.approx(2500.0)


def test_price_is_none_when_it_cannot_be_derived_honestly():
    usdc = "0xaf88d065e77c8cc2239327c5edb3a432268e5831"
    usdt = "0xfd086bc7cd5c481dcc9c85ebe478a1c0b69fcbb9"
    assert base_token_price(trade(token_in_addr=usdt, token_out_addr=usdc)) is None   # stable <-> stable
    assert base_token_price(trade(value_usd=0.0)) is None                              # unpriced
    assert base_token_price(trade(token_in_addr="0x" + "9" * 40)) is None              # unknown decimals: no guessing


def test_withdrawal_base_is_the_token_sent():
    t = trade(trade_type="withdraw", side="none", token_in_addr="0x82af49447d8a07e3bd95bd0d56f35241523fbab1",
              token_out_addr="", amount_in=str(2 * 10**18), amount_out="0", value_usd=5000.0)
    assert base_token_addr(t) == "0x82af49447d8a07e3bd95bd0d56f35241523fbab1"


def test_signal_carries_base_price_and_is_saved(tmp_path):
    t = trade()
    sig = build_signal(t, {"usd_threshold": 50_000})
    assert sig["price_at_signal"] == pytest.approx(2432.7, rel=1e-3)
    assert sig["token_addr"] == "NATIVE"

    db = make_db(tmp_path / "t.db")
    run(db.add_wallet(WALLET, "arbitrum"))
    saved = run(evaluate_trade(t, db, {"usd_threshold": 50_000}))
    stored = q1(db, "SELECT price_at_signal, token_addr FROM signals")
    assert stored[0] == pytest.approx(saved["price_at_signal"]) and stored[0] > 2000
    assert stored[1] == "NATIVE"


# ---------- 1b. Telegram text ----------

def fmt(**over):
    signal = {"level": "medium", "wallet_addr": WALLET, "chain": "arbitrum", "token_addr": "NATIVE",
              "value_usd_total": 201357.0, "price_at_signal": 2432.7, "signal_type": "whale_sell", "tags": []}
    signal.update(over)
    return Notifier(None, [1])._format_message(signal)


def test_native_token_shows_as_eth_not_tive():
    msg = fmt()
    assert "Token: ETH" in msg and "TIVE" not in msg
    assert "Price: $2,432.70" in msg and "$201,357" in msg


def test_token_symbol_short_address_and_wallet_formatting():
    assert "Token: WETH" in fmt(token_addr="0x82af49447d8a07e3bd95bd0d56f35241523fbab1")
    msg = fmt(token_addr=UNKNOWN)
    assert "Token: 0xeeee…eeee" in msg
    assert f"<code>{WALLET[:6]}…{WALLET[-4:]}</code>" in msg


def test_unpriced_message_has_tag_and_no_price_line():
    msg = fmt(tags=["[UNPRICED]"], value_usd_total=0, price_at_signal=None)
    assert "unknown [UNPRICED]" in msg and "Price:" not in msg


def test_native_symbol_and_decimals_resolve_for_any_case():
    assert get_token_info("NATIVE", "arbitrum") == ("ETH", 18)
    assert get_token_info("native", "ethereum") == ("ETH", 18)


# ---------- 2. Arbitrum router labels ----------

ROUTERS = {
    "0x1111111254fb6c44bac0bed2854e76f90643097d": "1inch Router",
    "0x68b3465833fb72a70ecdf485e0e4c7bd8665fc45": "Uniswap V3 Router 2",
    "0xe592427a0aece92de3edee1f18e0157c05861564": "Uniswap V3 Router 1",
    "0xc873fecbd354f5a56e00e710b90ef4201db2448d": "Camelot Router",
    "0xabbc5f99639c9b6bcb58544ddf04efa6802f4064": "GMX Router",
}


def test_seed_has_all_five_routers_as_type_router_with_names():
    labels, names = load_labels(), load_label_names()
    for addr, name in ROUTERS.items():
        assert labels[addr] == "router" and names[addr] == name


def test_existing_non_router_labels_are_untouched():
    labels = load_labels()
    assert labels["0x881d40237659c96fa4ea5f23b751fc6d06eb0c5f"] == "exchange"
    assert labels["0x6cc5f688917506a8661c72f670ad268aad50c2f0"] == "bridge"


def test_legacy_string_entries_still_load(tmp_path):
    p = tmp_path / "seed.json"
    p.write_text('{"0xAB": "router", "0xCD": {"type": "bridge", "name": "X"}}')
    assert load_labels(p) == {"0xab": "router", "0xcd": "bridge"} and load_label_names(p) == {"0xcd": "X"}


@pytest.mark.parametrize("router", list(ROUTERS))
def test_each_router_is_recognised_via_tx_to_when_tokens_go_to_a_pool(router):
    c = TradeCandidate(chain="arbitrum", tx_hash=TX, wallet_addr=WALLET, trade_type="swap", side="buy",
                       token_in_addr=USDC, token_out_addr=UNKNOWN, amount_in="1", amount_out="1",
                       counterparty_addr=POOL, tx_to_addr=router)
    assert classify_trades([c], load_labels())[0].counterparty_label == "router"


# ---------- 3. flows come from the webhook payload only (native + ERC-20 + internal) ----------

def act(category, frm, to, **kw):
    a = {"fromAddress": frm, "toAddress": to, "hash": TX, "blockNum": "0x10", "category": category,
         "blockTimestamp": "2026-10-04T12:00:00"}
    a.update(kw)
    return a


def token_act(frm, to, token, decimals, raw, idx):
    return act("token", frm, to, rawContract={"address": token, "decimals": decimals, "rawValue": hex(raw)},
               log={"logIndex": hex(idx)})


def eth_in(wei):  # internal ETH from the router/pool to the wallet, as Alchemy delivers it
    return act("internal", POOL, WALLET, value=wei / 1e18,
               rawContract={"rawValue": hex(wei), "decimals": 18})


def test_native_amount_uses_exact_raw_value_not_the_lossy_float():
    wei = 82_769_006_117_340_664_843  # a real wei amount from the live shadow-test tx
    (t,) = normalize_alchemy_payload({"event": {"activity": [eth_in(wei)]}}, "arbitrum")
    assert t.amount == str(wei) and str(int(wei / 1e18 * 1e18)) != str(wei)  # the old float path was wrong


def test_native_amount_falls_back_to_value_when_no_raw_value():
    a = act("external", WALLET, POOL, value=1.5)
    (t,) = normalize_alchemy_payload({"event": {"activity": [a]}}, "ethereum")
    assert t.amount == str(15 * 10**17)


def test_sale_for_internal_eth_builds_a_swap_with_native_out():
    wei = 100 * 10**18 + 123
    transfers = normalize_alchemy_payload({"event": {"activity": [
        token_act(WALLET, POOL, UNKNOWN, 6, 4_000_000 * 10**6, 1), eth_in(wei)]}}, "ethereum")
    (c,) = [c for c in compute_netflows(transfers) if c.wallet_addr == WALLET]
    assert (c.trade_type, c.side) == ("swap", "sell")
    assert c.token_in_addr == UNKNOWN and c.token_out_addr == "NATIVE" and c.amount_out == str(wei)


def test_worker_prices_internal_eth_proceeds_via_wrapped_native_without_any_rpc(tmp_path):
    """Token sold for ETH delivered as an internal transfer: payload alone is enough."""
    payload = {"event": {"activity": [token_act(WALLET, POOL, UNKNOWN, 6, 4_000_000 * 10**6, 1),
                                      eth_in(100 * 10**18)]}}
    db = make_db(tmp_path / "t.db")
    run(db.add_wallet(WALLET, "ethereum"))
    run(db.save_raw_event("ethereum", payload))
    weth_pair = {"pairs": [{"chainId": "ethereum", "pairAddress": "0xp", "baseToken": {"address": wrapped_native("ethereum")},
                            "priceUsd": "2500", "volume": {"h24": 1}, "liquidity": {"usd": 9_000_000}}]}
    dex_get = AsyncMock(return_value=weth_pair)

    async def go():
        worker = WebhookWorker(db, {}, None)
        await worker.start()
        for _ in range(50):
            if not await db.count_unfinished_raw_events():
                break
            await asyncio.sleep(0.1)
        await worker.stop()

    with patch.object(dex, "_http_get_json", dex_get):
        run(go())

    assert wrapped_native("ethereum") in dex_get.await_args.args[0]  # native priced through WETH
    trade_row = q1(db, "SELECT value_usd, price_source FROM trades")
    sig = q1(db, "SELECT token_addr, side, price_at_signal, value_usd_total FROM signals")
    status = q1(db, "SELECT status FROM raw_events")[0]
    assert status == "done"
    assert tuple(trade_row) == (pytest.approx(250_000.0), "dexscreener")
    assert sig[0] == UNKNOWN and sig[1] == "sell"
    assert sig[2] == pytest.approx(250_000 / 4_000_000)  # the SOLD token's price, not ETH's or $1

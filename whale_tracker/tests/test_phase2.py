import asyncio
import sqlite3
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest

from whale_tracker.core import config
import whale_tracker.pipeline.tx_lookup as tx_lookup
import whale_tracker.pricing.dexscreener as dex
from whale_tracker.bot import telegram_bot
from whale_tracker.tests.botutil import call
from whale_tracker.tests.dbutil import make_db, q1
from whale_tracker.models import PricedTrade, TradeCandidate
from whale_tracker.pipeline.classifier import classify_trades
from whale_tracker.core.chains import is_stablecoin
from whale_tracker.pipeline.orchestrator import process_raw_event
from whale_tracker.pricing.service import price_trade_async
from whale_tracker.signals.engine import evaluate_trade
from whale_tracker.signals.filters import UNPRICED_TAG, apply_filters

CHAIN = "ethereum"
UNKNOWN = "0x" + "e" * 40
POOL = "0x" + "b" * 40
WALLET = "0x" + "a" * 40
USDC = "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48"
ROUTER = "0x7a250d5630b4cf539739df2c5dacb4c659f2488d"
LABELS = {ROUTER: "router"}


def run(coro):
    return asyncio.run(coro)


def pair(base, price, vol, liq=500_000, chain="ethereum"):
    return {"chainId": chain, "pairAddress": "0xp" + str(vol), "baseToken": {"address": base},
            "priceUsd": str(price), "volume": {"h24": vol}, "liquidity": {"usd": liq}}


# ---------- tx.to fallback (Bug 7) ----------

def cand(counterparty, tx_to=None):
    return TradeCandidate(chain=CHAIN, tx_hash="0x1", wallet_addr=WALLET, trade_type="swap", side="buy",
                          token_in_addr=USDC, token_out_addr=UNKNOWN, amount_in="1", amount_out="1",
                          counterparty_addr=counterparty, tx_to_addr=tx_to)


def test_pool_receiver_falls_back_to_tx_to_router_label():
    (c,) = classify_trades([cand(POOL, tx_to=ROUTER)], LABELS)
    assert c.counterparty_addr == POOL          # still the pool
    assert c.counterparty_label == "router"     # label from tx.to


def test_no_fallback_when_tx_to_is_not_a_router():
    (c,) = classify_trades([cand(POOL, tx_to="0x" + "9" * 40)], LABELS)
    assert c.counterparty_label is None


def test_direct_label_wins_over_fallback():
    (c,) = classify_trades([cand(ROUTER, tx_to="0x" + "9" * 40)], {**LABELS})
    assert c.counterparty_label == "router"


def test_fetch_tx_to_caches_and_lowercases():
    post = AsyncMock(return_value={"result": {"to": ROUTER.upper().replace("0X", "0x")}})
    with patch.object(tx_lookup, "_post_json", post):
        assert run(tx_lookup.fetch_tx_to(CHAIN, "0xABC")) == ROUTER
        assert run(tx_lookup.fetch_tx_to(CHAIN, "0xabc")) == ROUTER
    assert post.await_count == 1


def test_fetch_tx_to_failure_returns_none_and_is_not_cached():
    assert run(tx_lookup.fetch_tx_to(CHAIN, "0xdead")) is None  # conftest: network disabled
    post = AsyncMock(return_value={"result": {"to": ROUTER}})
    with patch.object(tx_lookup, "_post_json", post):
        assert run(tx_lookup.fetch_tx_to(CHAIN, "0xdead")) == ROUTER


# ---------- DexScreener ----------

def test_dex_picks_highest_volume_base_token_pair_on_chain():
    data = {"pairs": [
        pair(UNKNOWN, 1.0, 100),
        pair(UNKNOWN, 2.0, 900),                       # winner
        pair(UNKNOWN, 3.0, 5000, chain="arbitrum"),    # wrong chain
        pair("0x" + "f" * 40, 4.0, 9000),              # token is only the quote side
    ]}
    with patch.object(dex, "_http_get_json", AsyncMock(return_value=data)):
        q = run(dex.get_dex_price(CHAIN, UNKNOWN))
    assert q.price_usd == 2.0 and q.volume_24h == 900


def test_dex_cache_hit_and_ttl_expiry(monkeypatch):
    get = AsyncMock(return_value={"pairs": [pair(UNKNOWN, 2.0, 10)]})
    clock = {"t": 1000.0}
    monkeypatch.setattr(dex, "_now", lambda: clock["t"])
    with patch.object(dex, "_http_get_json", get):
        run(dex.get_dex_price(CHAIN, UNKNOWN))
        run(dex.get_dex_price(CHAIN, UNKNOWN.upper().replace("0X", "0x")))
        assert get.await_count == 1
        clock["t"] += config.PRICE_CACHE_TTL_SECONDS + 1
        run(dex.get_dex_price(CHAIN, UNKNOWN))
        assert get.await_count == 2


def test_dex_timeout_is_graceful_and_briefly_cached():
    get = AsyncMock(side_effect=asyncio.TimeoutError())
    with patch.object(dex, "_http_get_json", get):
        assert run(dex.get_dex_price(CHAIN, UNKNOWN)) is None
        assert run(dex.get_dex_price(CHAIN, UNKNOWN)) is None
    assert get.await_count == 1  # failure cooldown protects a rate-limited API


def test_dex_no_pairs_returns_none():
    with patch.object(dex, "_http_get_json", AsyncMock(return_value={"pairs": None})):
        assert run(dex.get_dex_price(CHAIN, UNKNOWN)) is None


def test_price_trade_async_values_unknown_token_via_dex():
    from whale_tracker.pipeline.token_meta import cache_token
    cache_token(UNKNOWN, "XYZ", 6, chain=CHAIN)
    c = cand(POOL)
    c.token_in_addr = "0x" + "7" * 40  # neither side stable
    c.amount_out = str(2_000_000 * 10**6)
    data = {"pairs": [pair(UNKNOWN, 0.05, 10, liq=250_000)]}
    with patch.object(dex, "_http_get_json", AsyncMock(return_value=data)):
        t = run(price_trade_async(c))
    assert t.price_source == "dexscreener" and t.confidence == "medium"
    assert t.value_usd == pytest.approx(100_000)
    assert t.liquidity_usd == 250_000


def test_price_trade_async_unknown_decimals_stays_unpriced():
    c = cand(POOL)
    c.token_in_addr = "0x" + "7" * 40
    c.token_out_addr = "0x" + "6" * 40  # never cached -> decimals unknown
    with patch.object(dex, "_http_get_json", AsyncMock(return_value={"pairs": [pair(c.token_out_addr, 1, 1)]})) as g:
        t = run(price_trade_async(c))
    assert t.value_usd == 0 and g.await_count == 0


# ---------- config / stablecoins ----------

def test_arbitrum_native_usdc_is_stablecoin():
    assert is_stablecoin("0xaf88d065e77c8cC2239327C5EDb3A432268e5831", "arbitrum")
    assert is_stablecoin("0xaf88d065e77c8cc2239327c5edb3a432268e5831", "arbitrum")
    assert not is_stablecoin("0xaf88d065e77c8cc2239327c5edb3a432268e5831", "ethereum")


# ---------- filters ----------

def trade(**kw):
    base = dict(chain=CHAIN, tx_hash="0x1", wallet_addr=WALLET, trade_type="swap", side="buy",
                token_in_addr=USDC, token_out_addr=UNKNOWN, amount_in="1", amount_out="1",
                price_usd=0.0, value_usd=0.0, price_source="unknown", confidence="none")
    base.update(kw)
    return PricedTrade(**base)


def test_unpriced_swap_passes_with_tag():
    t = apply_filters(trade(), {"usd_threshold": 50_000})
    assert t is not None and t.tags == [UNPRICED_TAG]


def test_unpriced_non_swap_still_dropped_and_priced_below_threshold_dropped():
    assert apply_filters(trade(trade_type="deposit"), {"usd_threshold": 50_000}) is None
    priced = trade(price_usd=1.0, value_usd=1000.0, confidence="high")
    assert apply_filters(priced, {"usd_threshold": 50_000}) is None
    assert priced.tags == []


def test_spam_still_blocks_unpriced():
    assert apply_filters(trade(), {"spam_tokens": [UNKNOWN]}) is None


# ---------- engine + orchestrator end to end ----------

def _act(frm, to, token, decimals, raw, idx):
    return {"fromAddress": frm, "toAddress": to, "hash": "0x" + "c" * 64, "blockNum": "0x10",
            "category": "token", "blockTimestamp": "2026-10-04T12:00:00",
            "rawContract": {"address": token, "decimals": decimals, "rawValue": hex(raw)},
            "log": {"logIndex": hex(idx)}}


def test_unknown_token_swap_priced_via_dex_and_router_fallback(tmp_path):
    other = "0x" + "5" * 40   # neither side is a stablecoin
    payload = {"event": {"activity": [
        _act(WALLET, POOL, other, 18, 10**18, 1),
        _act(POOL, WALLET, UNKNOWN, 6, 4_000_000 * 10**6, 2),
    ]}}
    db = make_db(tmp_path / "t.db")
    run(db.add_wallet(WALLET, CHAIN))
    dex_data = {"pairs": [pair(UNKNOWN, 0.05, 1000, liq=400_000)]}  # 4M * 0.05 = $200k
    with patch.object(tx_lookup, "_post_json", AsyncMock(return_value={"result": {"to": ROUTER}})), \
            patch.object(dex, "_http_get_json", AsyncMock(return_value=dex_data)):
        trades = run(process_raw_event(1, payload, CHAIN, db, LABELS, {WALLET}))
        (t,) = trades
        assert t.price_source == "dexscreener" and t.value_usd == pytest.approx(200_000)
        sig = run(evaluate_trade(t, db, {"usd_threshold": 50_000}))
    assert sig is not None and sig["tags"] == []
    assert q1(db, "SELECT price_source FROM trades")[0] == "dexscreener"


def test_unpriced_swap_flows_through_engine_with_tag(tmp_path):
    db = make_db(tmp_path / "t.db")
    run(db.add_wallet(WALLET, CHAIN))
    sig = run(evaluate_trade(trade(), db, {"usd_threshold": 50_000}))
    assert sig is not None
    assert sig["tags"] == [UNPRICED_TAG] and UNPRICED_TAG in sig["message"]
    assert sig["level"] == "low"


def test_unpriced_swap_saved_with_null_price(tmp_path):
    other = "0x" + "5" * 40
    payload = {"event": {"activity": [
        _act(WALLET, POOL, other, 18, 10**18, 1),
        _act(POOL, WALLET, UNKNOWN, 6, 10**6, 2),
    ]}}
    db = make_db(tmp_path / "t.db")
    run(db.add_wallet(WALLET, CHAIN))
    (t,) = run(process_raw_event(1, payload, CHAIN, db, {}, {WALLET}))  # dex disabled by conftest
    assert t.value_usd == 0
    assert q1(db, "SELECT price_usd, value_usd, confidence FROM trades") == (None, None, "none")


# ---------- DB indexes ----------

def test_indexes_created_and_used(tmp_path):
    path = str(tmp_path / "t.db")
    make_db(path)
    make_db(path)  # idempotent on re-init
    conn = sqlite3.connect(path)
    names = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='index'")}
    assert {"idx_raw_events_status_received", "idx_signals_wallet_time", "idx_trades_wallet_token"} <= names
    plan = conn.execute("EXPLAIN QUERY PLAN SELECT COUNT(*) FROM signals WHERE wallet_id=1 "
                        "AND sent_at > datetime('now','-3600 seconds')").fetchall()
    assert any("idx_signals_wallet_time" in str(r) for r in plan)


# ---------- /add scores the wallet before saving ----------

def _update():
    return SimpleNamespace(effective_user=SimpleNamespace(id=1), message=SimpleNamespace(reply_text=AsyncMock()))


def _bot_setup(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "ALLOWED_CHAT_IDS", [1])
    monkeypatch.setattr(config, "WEBHOOKS", {"ethereum": {"id": "wh", "signing_key": "k"}})
    monkeypatch.setattr(telegram_bot, "db", make_db(tmp_path / "t.db"))


def test_add_stores_real_score(tmp_path, monkeypatch):
    _bot_setup(tmp_path, monkeypatch)
    ev = AsyncMock(return_value={"score": 71.5, "excluded": None,
                                 "metrics": {"num_trades": 20, "win_rate": 0.6}})
    with patch.object(telegram_bot, "score_wallet_address", ev), \
            patch.object(telegram_bot, "sync_webhook_addresses", AsyncMock(return_value=True)):
        u = _update()
        run(call(telegram_bot.add_handle, u, SimpleNamespace(args=[WALLET])))
    assert ev.await_count == 1
    assert run(telegram_bot.db.get_wallet(WALLET, "ethereum"))["score"] == 71.5
    assert "71.5" in u.message.reply_text.await_args.args[0]


def test_add_not_stored_when_evaluation_fails_or_alchemy_sync_fails(tmp_path, monkeypatch):
    _bot_setup(tmp_path, monkeypatch)
    sync = AsyncMock(return_value=True)
    with patch.object(telegram_bot, "score_wallet_address", AsyncMock(side_effect=RuntimeError("boom"))), \
            patch.object(telegram_bot, "sync_webhook_addresses", sync):
        run(call(telegram_bot.add_handle, _update(), SimpleNamespace(args=[WALLET])))
    assert run(telegram_bot.db.get_wallet(WALLET, "ethereum")) is None and sync.await_count == 0

    ev = AsyncMock(return_value={"score": 50.0, "excluded": None, "metrics": {"num_trades": 1, "win_rate": 0.5}})
    with patch.object(telegram_bot, "score_wallet_address", ev), \
            patch.object(telegram_bot, "sync_webhook_addresses", AsyncMock(return_value=False)):
        run(call(telegram_bot.add_handle, _update(), SimpleNamespace(args=[WALLET])))
    assert run(telegram_bot.db.get_wallet(WALLET, "ethereum")) is None


def test_add_flags_excluded_wallet(tmp_path, monkeypatch):
    _bot_setup(tmp_path, monkeypatch)
    ev = AsyncMock(return_value={"score": 0.0, "excluded": "insufficient_trades",
                                 "metrics": {"num_trades": 2, "win_rate": 0.5}})
    with patch.object(telegram_bot, "score_wallet_address", ev), \
            patch.object(telegram_bot, "sync_webhook_addresses", AsyncMock(return_value=True)):
        u = _update()
        run(call(telegram_bot.add_handle, u, SimpleNamespace(args=[WALLET])))
    assert "insufficient_trades" in u.message.reply_text.await_args.args[0]
    assert run(telegram_bot.db.get_wallet(WALLET, "ethereum"))["score"] == 0.0

import asyncio
import logging
import re
from datetime import datetime
from pathlib import Path
from unittest.mock import AsyncMock, patch

import pytest

from whale_tracker.core import chains
from whale_tracker.core import config
import whale_tracker.pipeline.tx_lookup as tx_lookup
import whale_tracker.pricing.dexscreener as dex
from whale_tracker.core.chains import CHAINS, ChainSpec, TokenSpec, chain_tag, is_stablecoin, known_token, validate_chain, validate_registry
from whale_tracker.ingest.worker import WebhookWorker
from whale_tracker.models import TradeCandidate
from whale_tracker.pipeline.token_meta import cache_token, get_token_info
from whale_tracker.pricing.service import price_trade
from whale_tracker.tests.dbutil import make_db, q1, project_py
from whale_tracker.tracking.price_fetcher import PriceFetcher

ROOT = Path(__file__).resolve().parent.parent

BSC_USDT = "0x55d398326f99059ff775485246999027b3197955"
BSC_USDC = "0x8ac76a51cc950d9822d68b83fe1ad97b32cd580d"
BSC_WBNB = "0xbb4cdb9cbd36b01bd1cbaebf2de08d9173bc095c"
ETH_USDT = "0xdac17f958d2ee523a2206206994597c13d831ec7"
ETH_USDC = "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48"
ARB_USDT = "0xfd086bc7cd5c481dcc9c85ebe478a1c0b69fcbb9"
ARB_USDC = "0xaf88d065e77c8cc2239327c5edb3a432268e5831"
OTHER = "0x" + "e" * 40
WALLET = "0x" + "1" * 40
POOL = "0x" + "9" * 40


def run(coro):
    return asyncio.run(coro)


# ---------- the registry itself ----------

def test_every_registered_chain_is_completely_defined():
    assert validate_registry() == {}


def test_registry_contents():
    assert list(CHAINS) == ["ethereum", "arbitrum", "bsc"]
    assert [(c.chain_id, c.native_symbol, c.tag) for c in CHAINS.values()] == [(1, "ETH", "ETH"), (42161, "ETH", "ARB"), (56, "BNB", "BSC")]
    assert CHAINS["bsc"].alchemy_network == "bnb-mainnet" and CHAINS["bsc"].dexscreener_id == "bsc"
    assert CHAINS["bsc"].wrapped_native == BSC_WBNB


def test_stablecoin_decimals_are_6_on_ethereum_and_arbitrum_but_18_on_bsc():
    for chain, usdt, usdc in (("ethereum", ETH_USDT, ETH_USDC), ("arbitrum", ARB_USDT, ARB_USDC)):
        assert known_token(chain, usdt).decimals == 6 and known_token(chain, usdc).decimals == 6
    assert known_token("bsc", BSC_USDT).decimals == 18 and known_token("bsc", BSC_USDC).decimals == 18
    assert all(t.decimals == 18 for t in CHAINS["bsc"].stablecoins.values())


def test_stablecoin_detection_is_per_chain():
    assert is_stablecoin(BSC_USDT, "bsc") and is_stablecoin(BSC_USDT.upper().replace("0X", "0x"), "bsc")
    assert not is_stablecoin(BSC_USDT, "ethereum") and not is_stablecoin(ETH_USDT, "bsc")
    assert not is_stablecoin(ETH_USDT, "no-such-chain")


def test_token_metadata_comes_from_the_registry_per_chain():
    assert get_token_info(BSC_USDT, "bsc") == ("USDT", 18)
    assert get_token_info(ETH_USDT, "ethereum") == ("USDT", 6)
    assert get_token_info("NATIVE", "bsc") == ("BNB", 18) and get_token_info("NATIVE", "arbitrum") == ("ETH", 18)
    assert get_token_info(BSC_USDT, "ethereum") == (None, None)       # a BSC address is not a known Ethereum token


def test_chain_tags():
    assert chain_tag("bsc") == "[BSC]" and chain_tag("arbitrum") == "[ARB]" and chain_tag("zksync") == "[ZKSYNC]"


def test_only_chains_py_holds_per_chain_token_tables():
    """The point of the registry: no second copy of an address table anywhere else in the code."""
    needles = (ETH_USDC, ARB_USDC, BSC_USDT, BSC_WBNB, "0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2")
    offenders = [str(p.relative_to(ROOT)) for p in project_py(ROOT)
                 if not {"venv", "tests", "scripts"} & set(p.parts) and p.name != "chains.py"
                 and any(n in p.read_text().lower() for n in needles)]
    assert offenders == [], f"per-chain constants outside chains.py: {offenders}"


# ---------- validation ----------

GOOD = CHAINS["bsc"]


def variant(**changes):
    fields = {f: getattr(GOOD, f) for f in ("slug", "chain_id", "name", "tag", "alchemy_network", "dexscreener_id",
                                            "native_symbol", "wrapped_native", "stablecoins", "tokens", "explorer")}
    fields.update(changes)
    return ChainSpec(**fields)


@pytest.mark.parametrize("changes,fragment", [
    ({"alchemy_network": ""}, "'alchemy_network' is missing"),
    ({"explorer": ""}, "explorer"),
    ({"explorer": "http://insecure.example"}, "explorer"),
    ({"dexscreener_id": ""}, "'dexscreener_id' is missing"),
    ({"native_symbol": " "}, "'native_symbol' is missing"),
    ({"chain_id": 0}, "chain_id"),
    ({"wrapped_native": ""}, "wrapped_native"),
    ({"wrapped_native": "0xABC"}, "wrapped_native"),
    ({"stablecoins": {}}, "no stablecoins"),
    ({"stablecoins": {"0x" + "A" * 40: TokenSpec("X", 18)}}, "lowercase 0x address"),
    ({"stablecoins": {BSC_USDT: TokenSpec("USDT", -1)}}, "invalid decimals"),
    ({"stablecoins": {BSC_USDT: TokenSpec("USDT", 99)}}, "invalid decimals"),
    ({"stablecoins": {BSC_USDT: TokenSpec("", 18)}}, "no symbol"),
])
def test_validate_chain_reports_each_kind_of_missing_information(changes, fragment):
    problems = validate_chain(variant(**changes))
    assert any(fragment in p for p in problems), problems


def test_a_complete_chain_has_no_problems():
    assert validate_chain(variant()) == []


GOOD_CFG = dict(TELEGRAM_TOKEN="1:a", ALLOWED_CHAT_IDS=[1], ALCHEMY_API_KEY="k", ALCHEMY_AUTH_TOKEN="t", RPC_URL="",
                _WEBHOOKS_ERROR=None, DATABASE_URL="")
HOOK = {"id": "wh_1", "signing_key": "whsk_1"}


def cfg(monkeypatch, webhooks):
    for k, v in {**GOOD_CFG, "WEBHOOKS": webhooks}.items():
        monkeypatch.setattr(config, k, v)


def test_bsc_can_be_enabled_by_adding_its_webhook(monkeypatch):
    cfg(monkeypatch, {"ethereum": HOOK, "bsc": HOOK})
    assert config.collect_config_errors() == []


def test_enabling_a_chain_missing_from_the_registry_is_an_error(monkeypatch):
    cfg(monkeypatch, {"solana": HOOK})
    errors = config.collect_config_errors()
    assert any("'solana' is not in the chain registry" in e and "bsc" in e for e in errors)


def test_enabling_a_half_defined_chain_names_exactly_what_is_missing(monkeypatch):
    broken = variant(slug="halfchain", alchemy_network="", stablecoins={}, wrapped_native="")
    monkeypatch.setitem(CHAINS, "halfchain", broken)
    cfg(monkeypatch, {"halfchain": HOOK})
    errors = " | ".join(config.collect_config_errors())
    assert "chain 'halfchain' is incompletely defined" in errors
    assert "alchemy_network" in errors and "no stablecoins" in errors and "wrapped_native" in errors


def test_a_half_defined_chain_that_is_not_enabled_does_not_block_startup(monkeypatch):
    monkeypatch.setitem(CHAINS, "halfchain", variant(slug="halfchain", stablecoins={}))
    cfg(monkeypatch, {"ethereum": HOOK})
    assert config.collect_config_errors() == []


def test_rpc_override_must_be_a_url(monkeypatch):
    cfg(monkeypatch, {"bsc": HOOK})
    monkeypatch.setenv("RPC_URL_BSC", "not-a-url")
    assert any("RPC_URL_BSC must be an http(s) URL" in e for e in config.collect_config_errors())
    monkeypatch.setenv("RPC_URL_BSC", "https://bsc.example/rpc")
    assert config.collect_config_errors() == []


# ---------- RPC endpoints per chain ----------

def test_rpc_urls_default_to_alchemy_with_the_registry_network_name(monkeypatch):
    monkeypatch.setattr(config, "ALCHEMY_API_KEY", "KEY")
    assert config.alchemy_url("bsc") == "https://bnb-mainnet.g.alchemy.com/v2/KEY"
    assert config.alchemy_url("ethereum") == "https://eth-mainnet.g.alchemy.com/v2/KEY"
    assert config.rpc_url("arbitrum") == "https://arb-mainnet.g.alchemy.com/v2/KEY"


def test_per_chain_rpc_override_wins_and_is_used_for_transaction_lookups(monkeypatch):
    monkeypatch.setattr(config, "ALCHEMY_API_KEY", "KEY")
    monkeypatch.setenv("RPC_URL_BSC", "https://my-bsc-node.example/rpc")
    assert config.rpc_url("bsc") == "https://my-bsc-node.example/rpc"
    assert config.rpc_url("ethereum") == "https://eth-mainnet.g.alchemy.com/v2/KEY"      # other chains unaffected
    post = AsyncMock(return_value={"result": {"to": "0xRouter"}})
    tx_lookup._CACHE.clear()
    with patch.object(tx_lookup, "_post_json", post):
        assert run(tx_lookup.fetch_tx_to("bsc", "0xabc")) == "0xrouter"
    assert post.await_args.args[0] == "https://my-bsc-node.example/rpc"


def test_no_key_and_no_override_means_no_lookup(monkeypatch):
    monkeypatch.setattr(config, "ALCHEMY_API_KEY", "")
    tx_lookup._CACHE.clear()
    assert config.rpc_url("bsc") == "" and run(tx_lookup.fetch_tx_to("bsc", "0xnone")) is None


# ---------- pricing on BSC: 18-decimal stablecoins ----------

def swap(chain, stable, raw_in, token_out, raw_out):
    return TradeCandidate(chain=chain, tx_hash="0x1", wallet_addr=WALLET, trade_type="swap", side="buy",
                          token_in_addr=stable, token_out_addr=token_out, amount_in=str(raw_in),
                          amount_out=str(raw_out), counterparty_addr=POOL)


def test_the_same_1000_dollar_swap_is_valued_correctly_on_every_chain():
    """1,000 USDT is 1000e18 raw on BSC but 1000e6 on Ethereum: each chain's own decimals must be used."""
    cache_token(OTHER, "TKN", 18, chain="bsc")
    cache_token(OTHER, "TKN", 18, chain="ethereum")
    bsc = price_trade(swap("bsc", BSC_USDT, 1000 * 10**18, OTHER, 500 * 10**18))
    eth = price_trade(swap("ethereum", ETH_USDT, 1000 * 10**6, OTHER, 500 * 10**18))
    assert bsc.value_usd == pytest.approx(1000.0) and eth.value_usd == pytest.approx(1000.0)
    assert bsc.price_usd == pytest.approx(2.0) and bsc.price_source == "stablecoin_swap" and bsc.confidence == "high"


def test_with_6_decimals_assumed_a_bsc_swap_would_be_off_by_a_trillion():
    """The failure mode the registry prevents: reading a BSC USDT amount with Ethereum's decimals."""
    wrong = 1000 * 10**18 / 10**6
    assert wrong == pytest.approx(1000 * 10**12)


def test_selling_a_token_for_bsc_stablecoin_values_the_proceeds_at_18_decimals():
    cache_token(OTHER, "TKN", 18, chain="bsc")
    sold = price_trade(TradeCandidate(chain="bsc", tx_hash="0x1", wallet_addr=WALLET, trade_type="swap", side="sell",
                                      token_in_addr=OTHER, token_out_addr=BSC_USDC, amount_in=str(10**18),
                                      amount_out=str(2500 * 10**18), counterparty_addr=POOL))
    assert sold.value_usd == pytest.approx(2500.0) and sold.price_source == "stablecoin"


def test_native_bnb_is_priced_through_wbnb_on_dexscreeners_bsc_id():
    assert PriceFetcher.resolve("bsc", "NATIVE") == BSC_WBNB
    pair = {"chainId": "bsc", "pairAddress": "0xp", "baseToken": {"address": BSC_WBNB}, "priceUsd": "700",
            "volume": {"h24": 10}, "liquidity": {"usd": 5_000_000}}
    wrong_chain = {**pair, "chainId": "ethereum", "priceUsd": "1"}
    http = AsyncMock(return_value={"pairs": [wrong_chain, pair]})
    with patch.object(dex, "_http_get_json", http):
        assert run(PriceFetcher().get_price("bsc", "NATIVE")) == 700.0


def _act(frm, to, token, decimals, raw, idx, tx):
    return {"fromAddress": frm, "toAddress": to, "hash": tx, "blockNum": "0x10", "category": "token",
            "blockTimestamp": "2026-10-04T12:00:00",
            "rawContract": {"address": token, "decimals": decimals, "rawValue": hex(raw)}, "log": {"logIndex": hex(idx)}}


def test_a_bsc_webhook_flows_end_to_end_with_correct_value_and_tag(tmp_path):
    from whale_tracker.notify.notifier import Notifier

    db = make_db(tmp_path / "t.db")
    run(db.add_wallet(WALLET, "bsc"))
    tx = "0x" + "c" * 64
    run(db.save_raw_event("bsc", {"event": {"activity": [
        _act(WALLET, POOL, BSC_USDT, 18, 150_000 * 10**18, 1, tx),            # pays 150,000 USDT (18 decimals)
        _act(POOL, WALLET, BSC_WBNB, 18, 200 * 10**18, 2, tx)]}}))             # receives 200 WBNB

    class Capture:
        signals = []

        async def send_signal(self, s):
            self.signals.append(s)

    cap = Capture()

    async def go():
        worker = WebhookWorker(db, {}, cap)
        await worker.start()
        for _ in range(100):
            if not await db.count_unfinished_raw_events():
                break
            await asyncio.sleep(0.1)
        await worker.stop()

    run(go())
    assert q1(db, "SELECT chain, value_usd, price_source FROM trades") == ("bsc", pytest.approx(150_000.0), "stablecoin_swap")
    assert len(cap.signals) == 1 and cap.signals[0]["chain"] == "bsc"
    assert Notifier(None, [1])._format_message(cap.signals[0]).startswith("[BSC]")
    assert "$150,000" in Notifier(None, [1])._format_message(cap.signals[0])

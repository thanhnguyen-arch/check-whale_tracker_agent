import logging
from datetime import datetime

import pytest

from whale_tracker.core.log_utils import ColorFormatter, YELLOW, RESET
from whale_tracker.models import NormalizedTransfer, TradeCandidate
from whale_tracker.pipeline.classifier import classify_trades
from whale_tracker.pipeline.netflow import compute_netflows, real_value
from whale_tracker.pipeline.normalizer import normalize_alchemy_payload

CHAIN = "ethereum"
TX = "0x" + "d" * 64
WALLET = "0x" + "a" * 40
POOL = "0x" + "b" * 40
ROUTER = "0x" + "c" * 40
OTHER_DEST = "0x" + "9" * 40
USDC = "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48"      # 6 decimals
WETH = "0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2"      # 18 decimals
TOKEN = "0x" + "e" * 40
DUST = "0x" + "f" * 40


def xfer(frm, to, token, decimals, raw, idx, value="auto"):
    if value == "auto":
        value = raw / 10**decimals if decimals is not None else None
    return NormalizedTransfer(chain=CHAIN, tx_hash=TX, log_index=idx, from_addr=frm, to_addr=to, token_addr=token,
                              amount=str(raw), decimals=decimals, block=1, timestamp=datetime(2026, 1, 1),
                              category="token", value=value)


def wallet_candidate(transfers):
    (c,) = [c for c in compute_netflows(transfers) if c.wallet_addr == WALLET]
    return c


# ---------- 1. netflow ranks legs in whole-token units ----------

SENT_1_WETH_AND_100K_USDC = [
    xfer(WALLET, OTHER_DEST, WETH, 18, 10**18, 1),               # 1 WETH      (raw 1e18)
    xfer(WALLET, POOL, USDC, 6, 100_000 * 10**6, 2),             # 100,000 USDC (raw 1e11)
    xfer(POOL, WALLET, TOKEN, 18, 5_000 * 10**18, 3),
]


def test_largest_out_leg_is_100k_usdc_not_1_weth():
    c = wallet_candidate(SENT_1_WETH_AND_100K_USDC)
    assert 10**18 > 100_000 * 10**6  # why ranking by raw amount picked the wrong leg
    assert c.token_in_addr == USDC and c.amount_in == str(100_000 * 10**6)
    assert c.counterparty_addr == POOL


def test_largest_in_leg_is_ranked_by_real_value_too():
    c = wallet_candidate([
        xfer(WALLET, POOL, TOKEN, 18, 10**18, 1),
        xfer(POOL, WALLET, DUST, 18, 10**15, 2),                  # 0.001 of an 18-dec token (raw 1e15)
        xfer(POOL, WALLET, USDC, 6, 5_000 * 10**6, 3),            # 5,000 USDC (raw 5e9)
    ])
    assert c.token_out_addr == USDC and c.amount_out == str(5_000 * 10**6)


def test_ranking_works_without_the_payload_value_field():
    no_value = [NormalizedTransfer(**{**t.__dict__, "value": None}) for t in SENT_1_WETH_AND_100K_USDC]
    assert wallet_candidate(no_value).token_in_addr == USDC          # raw / 10**decimals fallback


def test_ranking_falls_back_to_known_token_decimals_when_payload_has_none():
    no_dec = [NormalizedTransfer(**{**t.__dict__, "value": None, "decimals": None}) for t in SENT_1_WETH_AND_100K_USDC]
    assert wallet_candidate(no_dec).token_in_addr == USDC            # USDC/WETH decimals come from token_meta


def test_deposit_and_withdraw_pick_the_largest_real_token():
    dep = wallet_candidate([xfer(POOL, WALLET, DUST, 18, 10**15, 1), xfer(POOL, WALLET, USDC, 6, 5_000 * 10**6, 2)])
    assert dep.trade_type == "deposit" and dep.token_out_addr == USDC
    wd = wallet_candidate([xfer(WALLET, POOL, DUST, 18, 10**15, 1), xfer(WALLET, POOL, USDC, 6, 5_000 * 10**6, 2)])
    assert wd.trade_type == "withdraw" and wd.token_in_addr == USDC


def test_real_value_prefers_payload_value_then_computes():
    assert real_value(xfer(WALLET, POOL, WETH, 18, 10**18, 1, value=7.0)) == 7.0       # payload wins
    assert real_value(xfer(WALLET, POOL, USDC, 6, 2_500_000, 1, value=None)) == 2.5     # raw / 10**decimals
    assert real_value(xfer(WALLET, POOL, USDC, None, 2_500_000, 1, value=None)) == 2.5  # decimals from token table


def test_exact_raw_amounts_are_still_reported():
    c = wallet_candidate(SENT_1_WETH_AND_100K_USDC)
    assert c.amount_out == str(5_000 * 10**18)  # ranking is by real value, amounts stay exact integers


def test_normalizer_carries_alchemy_value_through():
    act = {"fromAddress": WALLET, "toAddress": POOL, "hash": TX, "blockNum": "0x1", "category": "token",
           "blockTimestamp": "2026-01-01T00:00:00", "value": 100000.0,
           "rawContract": {"address": USDC, "decimals": 6, "rawValue": hex(100_000 * 10**6)}, "log": {"logIndex": "0x1"}}
    internal = {"fromAddress": POOL, "toAddress": WALLET, "hash": TX, "blockNum": "0x1", "category": "internal",
                "blockTimestamp": "2026-01-01T00:00:00", "value": 1.5}
    no_value = {**act, "log": {"logIndex": "0x2"}}
    del no_value["value"]
    ts = normalize_alchemy_payload({"event": {"activity": [act, internal, no_value]}}, CHAIN)
    assert [t.value for t in ts] == [100000.0, 1.5, None]


# ---------- 2. [UNLABELED ROUTER] warning ----------

def swap(counterparty=POOL, tx_to=None, **kw):
    c = TradeCandidate(chain=CHAIN, tx_hash=TX, wallet_addr=WALLET, trade_type="swap", side="buy",
                       token_in_addr=USDC, token_out_addr=TOKEN, amount_in="1", amount_out="1",
                       counterparty_addr=counterparty, tx_to_addr=tx_to)
    for k, v in kw.items():
        setattr(c, k, v)
    return c


def unlabeled_lines(caplog):
    return [r for r in caplog.records if "[UNLABELED ROUTER]" in r.getMessage()]


def test_unlabeled_counterparty_logs_warning_in_exact_format(caplog):
    caplog.set_level(logging.INFO)
    classify_trades([swap(counterparty=ROUTER)], {})
    (rec,) = unlabeled_lines(caplog)
    assert rec.levelno == logging.WARNING
    assert rec.getMessage() == f"[UNLABELED ROUTER] tx_hash: {TX} | addr: {ROUTER}"


def test_pool_and_unlabeled_tx_to_each_get_a_line(caplog):
    classify_trades([swap(counterparty=POOL, tx_to=ROUTER)], {})
    assert [r.getMessage().split("addr: ")[1] for r in unlabeled_lines(caplog)] == [POOL, ROUTER]


def test_same_address_is_reported_once_per_swap(caplog):
    classify_trades([swap(counterparty=ROUTER, tx_to=ROUTER)], {})
    assert len(unlabeled_lines(caplog)) == 1


def test_no_warning_when_labeled_directly_or_via_tx_to_router(caplog):
    classify_trades([swap(counterparty=ROUTER)], {ROUTER: "router"})
    classify_trades([swap(counterparty=POOL, tx_to=ROUTER)], {ROUTER: "router"})
    classify_trades([swap(counterparty=ROUTER)], {ROUTER: "exchange"})
    assert unlabeled_lines(caplog) == []


def test_only_swaps_are_reported(caplog):
    wd = swap(counterparty=OTHER_DEST, trade_type="withdraw", side="none")
    classify_trades([wd], {})
    assert unlabeled_lines(caplog) == []


def test_swap_without_any_counterparty_does_not_log_an_empty_address(caplog):
    classify_trades([swap(counterparty=None)], {})
    assert unlabeled_lines(caplog) == []


def test_warnings_are_yellow_only_when_color_enabled():
    rec = logging.LogRecord("x", logging.WARNING, __file__, 1, "[UNLABELED ROUTER] hi", None, None)
    info = logging.LogRecord("x", logging.INFO, __file__, 1, "fine", None, None)
    colored = ColorFormatter("%(message)s", use_color=True)
    assert colored.format(rec) == f"{YELLOW}[UNLABELED ROUTER] hi{RESET}"
    assert colored.format(info) == "fine"
    assert ColorFormatter("%(message)s", use_color=False).format(rec) == "[UNLABELED ROUTER] hi"

import asyncio
import logging
import re
import time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import httpx
import pytest

from whale_tracker.core import config
import whale_tracker.pricing.historical as historical
from whale_tracker.bot import telegram_bot
from whale_tracker.tests.botutil import call
import whale_tracker.wallets.historical_ingestion as ing
from whale_tracker.db import Database
from whale_tracker.core.log_utils import RedactingFilter, redact
from whale_tracker.pricing.historical import HistoricalPriceProvider
from whale_tracker.tests.dbutil import make_db, q, q1, project_py
from whale_tracker.wallets.historical_ingestion import (
    ExplorerAuthError, ExplorerClient, ExplorerError, ExplorerNotConfigured, ExplorerUnsupportedChain,
    backfill_wallet, rows_to_transfers,
)
from whale_tracker.wallets.pnl_service import calculate_wallet_pnl

ROOT = Path(__file__).resolve().parent.parent
WALLET = "0x" + "1" * 40
POOL = "0x" + "9" * 40
CEX = "0x" + "c" * 40
TOK = "0x" + "e" * 40
USDC = "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48"
NOW = time.time()
DAY = 86400


def run(coro):
    return asyncio.run(coro)


@pytest.fixture(autouse=True)
def fast_explorer(monkeypatch):
    monkeypatch.setattr(config, "ETHERSCAN_API_KEY", "TESTKEY123456789")
    monkeypatch.setattr(config, "EXPLORER_CALLS_PER_SECOND", 100000)
    monkeypatch.setattr(ing, "_HARD_FLOOR_DELAY", 0)     # the real 0.33s per call would make every test wait


# ----------------------------------------------------------------------------- a fake Etherscan V2

def row(days_ago, tx, frm, to, token, raw, decimals, tx_index=0, symbol="TOK"):
    ts = int(NOW - days_ago * DAY)
    return {"blockNumber": str(1_000_000 + ts // 12), "timeStamp": str(ts), "hash": tx, "from": frm, "to": to,
            "contractAddress": token, "value": str(raw), "tokenDecimal": str(decimals), "tokenSymbol": symbol,
            "transactionIndex": str(tx_index)}


class FakeEtherscan:
    """Behaves like api.etherscan.io/v2/api for tokentx (newest first, endblock cursor, offset) and tokenbalance."""

    def __init__(self, rows, balances):
        self.rows, self.balances, self.calls = rows, balances, []

    async def __call__(self, url, params):
        self.calls.append(dict(params))
        if params["action"] == "tokenbalance":
            return {"status": "1", "message": "OK", "result": str(self.balances.get(params["contractaddress"], 0))}
        rows = [r for r in self.rows if params["address"].lower() in (r["from"], r["to"])]
        if params.get("endblock"):
            rows = [r for r in rows if int(r["blockNumber"]) <= int(params["endblock"])]
        rows.sort(key=lambda r: (int(r["blockNumber"]), int(r["transactionIndex"])), reverse=(params["sort"] == "desc"))
        size, page = int(params["offset"]), int(params["page"])
        chunk = rows[(page - 1) * size: page * size]
        return {"status": "1", "message": "OK", "result": chunk} if chunk else \
            {"status": "0", "message": "No transactions found", "result": []}


def swap_rows(days_ago, tx, token_out_in_wallet, tok_raw, usdc_raw, buying):
    """One DEX swap seen from the wallet: USDC <-> TOK through a pool."""
    if buying:
        return [row(days_ago, tx, WALLET, POOL, USDC, usdc_raw, 6, 0, "USDC"), row(days_ago, tx, POOL, WALLET, TOK, tok_raw, 18, 1)]
    return [row(days_ago, tx, WALLET, POOL, TOK, tok_raw, 18, 0), row(days_ago, tx, POOL, WALLET, USDC, usdc_raw, 6, 1, "USDC")]


def wallet_that_held_tokens_before():
    """
    10 TOK arrived from an exchange 400 days ago (OUTSIDE a 180-day window), then:
      100d ago sold 4 TOK for 1,200 USDC ($300), 50d ago bought 5 TOK for 2,000 USDC ($400), 20d ago sold 6 TOK for 3,000 USDC ($500).
    Real balance today: 10 - 4 + 5 - 6 = 5 TOK.
    """
    rows = [row(400, "0x" + "a" * 64, CEX, WALLET, TOK, 10 * 10**18, 18)]
    rows += swap_rows(100, "0x" + "b" * 64, None, 4 * 10**18, 1_200 * 10**6, buying=False)
    rows += swap_rows(50, "0x" + "c" * 64, None, 5 * 10**18, 2_000 * 10**6, buying=True)
    rows += swap_rows(20, "0x" + "d" * 64, None, 6 * 10**18, 3_000 * 10**6, buying=False)
    return FakeEtherscan(rows, {TOK: 5 * 10**18})


def llama(price):
    async def fetch(url):
        token = re.search(r"ethereum:(0x[0-9a-f]{40})", url).group(1)
        return {"coins": {f"ethereum:{token}": {"price": price}}}
    return fetch


def provider(price=250.0):
    p = HistoricalPriceProvider()
    return p, patch.object(historical, "_http_get_json", AsyncMock(side_effect=llama(price)))


# ----------------------------------------------------------------------------- the requested scenario

def test_adding_a_wallet_that_already_holds_tokens_gives_a_balance_that_matches_the_chain(tmp_path, monkeypatch):
    """/add -> backfill 180 days -> reconcile -> FIFO: the ledger balance must equal what is really on-chain."""
    chain = wallet_that_held_tokens_before()
    db = make_db(tmp_path / "t.db")
    monkeypatch.setattr(config, "ALLOWED_CHAT_IDS", [1])
    monkeypatch.setattr(config, "WEBHOOKS", {"ethereum": {"id": "w", "signing_key": "k"}})
    monkeypatch.setattr(telegram_bot, "db", db)
    prov, prov_patch = provider(250.0)           # price of the opening lot when the window starts
    update = SimpleNamespace(effective_user=SimpleNamespace(id=1), message=SimpleNamespace(reply_text=AsyncMock()))

    with patch.object(ing, "_http_get_json", chain), prov_patch, \
            patch.object(telegram_bot, "sync_webhook_addresses", AsyncMock(return_value=True)), \
            patch.object(telegram_bot, "HistoricalPriceProvider", lambda: prov):
        run(call(telegram_bot.add_handle, update, SimpleNamespace(args=[WALLET, "ethereum"])))

    replies = " | ".join(c.args[0] for c in update.message.reply_text.await_args_list)
    assert "Hoàn tất nạp dữ liệu ví" in replies and "Đã nạp 3 giao dịch trong 180 ngày gần nhất" in replies
    assert "số dư đầu kỳ" in replies

    wallet = run(db.get_wallet(WALLET, "ethereum"))
    metrics = run(db.get_wallet_metrics(wallet["id"]))
    assert metrics["oversold_tokens"] == 0                                          # no "sold more than held"
    assert metrics["total_realized_pnl"] == pytest.approx(1700.0)                   # 4*(300-250) + 6*(500-250)
    assert metrics["current_cost_basis"] == pytest.approx(2000.0)                   # 5 TOK still held, bought at $400
    assert metrics["is_estimated_cost"] is True                                     # the opening lot's cost is an estimate

    pnl = run(calculate_wallet_pnl(db, WALLET, "ethereum"))
    on_chain = chain.balances[TOK] / 10**18
    assert pnl["tokens"][TOK]["remaining_amount"] == on_chain == 5.0                # ledger balance == real balance
    assert q1(db, "SELECT amount_out FROM trades WHERE price_source = 'opening_balance'")[0] == str(10 * 10**18)


def test_without_reconciliation_the_same_wallet_shows_the_oversold_problem(tmp_path):
    """What the reconciliation exists to prevent."""
    chain = wallet_that_held_tokens_before()
    db = make_db(tmp_path / "t.db")
    with patch.object(ing, "_http_get_json", chain):
        run(backfill_wallet(db, "ethereum", WALLET, days=180, reconcile=False))
    pnl = run(calculate_wallet_pnl(db, WALLET, "ethereum"))
    assert pnl["oversold_tokens"] == 1
    assert pnl["tokens"][TOK]["oversold_amount"] == 5.0           # sold 10, the ledger only ever saw 5 bought
    assert pnl["tokens"][TOK]["remaining_amount"] == 0.0 != chain.balances[TOK] / 10**18


def test_backfilling_the_whole_history_needs_no_opening_balance_and_still_matches(tmp_path):
    chain = wallet_that_held_tokens_before()
    db = make_db(tmp_path / "t.db")
    prov, prov_patch = provider(250.0)
    with patch.object(ing, "_http_get_json", chain), prov_patch:
        result = run(backfill_wallet(db, "ethereum", WALLET, days=0, price_provider=prov))
        pnl = run(calculate_wallet_pnl(db, WALLET, "ethereum", prov))
    assert result.opening_balances == [] and result.balance_mismatches == [] and result.since is None
    assert pnl["oversold_tokens"] == 0 and pnl["tokens"][TOK]["remaining_amount"] == 5.0
    assert q1(db, "SELECT COUNT(*) FROM trades WHERE price_source = 'opening_balance'")[0] == 0


def test_backfill_is_idempotent(tmp_path):
    chain = wallet_that_held_tokens_before()
    db = make_db(tmp_path / "t.db")
    prov, prov_patch = provider(250.0)
    with patch.object(ing, "_http_get_json", chain), prov_patch:
        first = run(backfill_wallet(db, "ethereum", WALLET, days=180, price_provider=prov))
        before = (q1(db, "SELECT COUNT(*) FROM trades")[0], q1(db, "SELECT COUNT(*) FROM transfers")[0],
                  run(calculate_wallet_pnl(db, WALLET, "ethereum", prov))["total_realized_pnl"])
        second = run(backfill_wallet(db, "ethereum", WALLET, days=180, price_provider=prov))
        after = (q1(db, "SELECT COUNT(*) FROM trades")[0], q1(db, "SELECT COUNT(*) FROM transfers")[0],
                 run(calculate_wallet_pnl(db, WALLET, "ethereum", prov))["total_realized_pnl"])
    assert first.trades_saved == 3 and second.trades_saved == 0           # nothing new the second time
    assert before == after and q1(db, "SELECT COUNT(*) FROM trades WHERE price_source = 'opening_balance'")[0] == 1


def test_a_ledger_holding_more_than_the_chain_is_reported_not_papered_over(tmp_path):
    chain = wallet_that_held_tokens_before()
    chain.balances[TOK] = 1 * 10**18                                       # chain says 1, the full history implies 5
    db = make_db(tmp_path / "t.db")
    prov, prov_patch = provider(250.0)
    with patch.object(ing, "_http_get_json", chain), prov_patch:
        result = run(backfill_wallet(db, "ethereum", WALLET, days=0, price_provider=prov))
    assert result.balance_mismatches == [{"token": TOK, "ledger": 5.0, "on_chain": 1.0}]
    assert result.opening_balances == []                                   # a surplus cannot be repaired, only reported


def test_an_unpriced_deposit_that_was_skipped_is_healed_by_the_balance_check(tmp_path):
    """No price source at all: the 10 TOK deposit is skipped, yet the final balance still matches the chain."""
    chain = wallet_that_held_tokens_before()
    db = make_db(tmp_path / "t.db")
    with patch.object(ing, "_http_get_json", chain):
        result = run(backfill_wallet(db, "ethereum", WALLET, days=0, price_provider=None))
    assert result.trades_unpriced_skipped == 1
    assert [o["amount"] for o in result.opening_balances] == [10.0]         # real balance 5 minus net flow -5
    pnl = run(calculate_wallet_pnl(db, WALLET, "ethereum"))
    assert pnl["oversold_tokens"] == 0 and pnl["tokens"][TOK]["remaining_amount"] == chain.balances[TOK] / 10**18


def test_scoring_runs_on_the_single_accounting_path(tmp_path):
    from whale_tracker.wallets.evaluate import score_wallet_address
    chain = wallet_that_held_tokens_before()
    db = make_db(tmp_path / "t.db")
    prov, prov_patch = provider(250.0)
    with patch.object(ing, "_http_get_json", chain), prov_patch:
        result = run(score_wallet_address(db, "ethereum", WALLET, {}, days=180, price_provider=prov))
    assert result["metrics"]["num_trades"] == 2 and result["metrics"]["win_rate"] == 1.0   # two profitable sales
    assert result["excluded"] == "insufficient_trades" and result["score"] == 0.0           # needs 10 closed trades
    assert result["ingestion"]["trades_saved"] == 3 and result["pnl"]["oversold_tokens"] == 0


# ----------------------------------------------------------------------------- the explorer client

def api(status, result, message="OK"):
    return {"status": status, "message": message, "result": result}


def client(responses):
    http = AsyncMock(side_effect=responses)
    return ExplorerClient(sleep=AsyncMock(), calls_per_second=100000), http


def test_block_cursor_pagination_returns_every_row_once_oldest_first(monkeypatch):
    monkeypatch.setattr(ing, "PAGE_SIZE", 3)
    rows = [row(20 - i, f"0x{i:064x}", CEX, WALLET, TOK, i + 1, 18, 0) for i in range(8)]
    rows += [row(12.5, "0x" + "f" * 64, CEX, WALLET, TOK, 99, 18, 0), row(12.5, "0x" + "e" * 64, CEX, WALLET, TOK, 98, 18, 1)]  # two in one block
    fake = FakeEtherscan(rows, {})
    with patch.object(ing, "_http_get_json", fake):
        got, truncated = run(ExplorerClient(calls_per_second=100000).token_transfers("ethereum", WALLET, None, max_pages=20))
    assert truncated is False and len(got) == 10 and len({r["hash"] for r in got}) == 10
    assert [int(r["blockNumber"]) for r in got] == sorted(int(r["blockNumber"]) for r in got)
    assert all("endblock" in c for c in fake.calls[1:])                      # later pages use the cursor, not page numbers


def test_pagination_stops_at_the_window_start(monkeypatch):
    monkeypatch.setattr(ing, "PAGE_SIZE", 3)
    rows = [row(30 - i * 3, f"0x{i:064x}", CEX, WALLET, TOK, 1, 18) for i in range(10)]    # 30, 27, ... 3 days ago
    fake = FakeEtherscan(rows, {})
    with patch.object(ing, "_http_get_json", fake):
        got, truncated = run(ExplorerClient(calls_per_second=100000).token_transfers("ethereum", WALLET, int(NOW - 10 * DAY), 20))
    assert not truncated and all(int(r["timeStamp"]) >= NOW - 10 * DAY for r in got) and len(got) == 3
    assert len(fake.calls) < 4                                                # did not walk the whole history


def test_hitting_the_page_cap_or_an_oversized_block_is_flagged_truncated(monkeypatch):
    monkeypatch.setattr(ing, "PAGE_SIZE", 2)
    rows = [row(20 - i, f"0x{i:064x}", CEX, WALLET, TOK, 1, 18) for i in range(10)]
    with patch.object(ing, "_http_get_json", FakeEtherscan(rows, {})):
        _, truncated = run(ExplorerClient(calls_per_second=100000).token_transfers("ethereum", WALLET, None, max_pages=2))
    assert truncated is True
    same_block = [row(5, f"0x{i:064x}", CEX, WALLET, TOK, 1, 18, i) for i in range(5)]
    with patch.object(ing, "_http_get_json", FakeEtherscan(same_block, {})):
        _, truncated = run(ExplorerClient(calls_per_second=100000).token_transfers("ethereum", WALLET, None, max_pages=10))
    assert truncated is True


def test_error_envelopes_are_classified():
    cases = [
        (api("0", "Missing/Invalid API Key", "NOTOK"), ExplorerAuthError),
        (api("0", "Free API access is not supported for this chain. Please upgrade your api plan", "NOTOK"), ExplorerUnsupportedChain),
        (api("0", "Some other failure", "NOTOK"), ExplorerError),
    ]
    for response, expected in cases:
        c, http = client([response])
        with patch.object(ing, "_http_get_json", http), pytest.raises(expected):
            run(c.token_balance("ethereum", WALLET, TOK))
    c, http = client([api("0", [], "No transactions found")])
    with patch.object(ing, "_http_get_json", http):
        assert run(c._call("ethereum", action="tokentx", address=WALLET)) == []


def test_rate_limits_are_retried_with_exponential_backoff_then_succeed():
    sleeps = []

    async def sleep(d):
        sleeps.append(d)

    c = ExplorerClient(sleep=sleep, calls_per_second=100000)
    http = AsyncMock(side_effect=[api("0", "Max calls per sec rate limit reached (3/sec)", "NOTOK"),
                                  api("0", "Max rate limit reached", "NOTOK"), api("1", "42")])
    with patch.object(ing, "_http_get_json", http):
        assert run(c.token_balance("ethereum", WALLET, TOK)) == 42
    backoffs = [d for d in sleeps if d >= 1]                                   # ignore the tiny per-call floor delay
    assert len(backoffs) == 2 and 2 <= backoffs[0] <= 3 and 4 <= backoffs[1] <= 5   # ~2s then ~4s (+ jitter)


def test_a_persistent_rate_limit_gives_up_with_a_clear_error():
    c = ExplorerClient(sleep=AsyncMock(), calls_per_second=100000, max_retries=3)
    http = AsyncMock(return_value=api("0", "Max rate limit reached", "NOTOK"))
    with patch.object(ing, "_http_get_json", http), pytest.raises(ExplorerError, match="rate limit not resolved"):
        run(c.token_balance("ethereum", WALLET, TOK))
    assert http.await_count == 4                                               # 1 try + 3 retries


def test_a_200_response_that_carries_a_rate_limit_message_is_not_mistaken_for_an_empty_wallet():
    """Etherscan answers HTTP 200 with the limit message in the body: that must never read as 'no transactions'."""
    c = ExplorerClient(sleep=AsyncMock(), calls_per_second=100000, max_retries=1)
    http = AsyncMock(side_effect=[api("0", "Max rate limit reached", "NOTOK"), api("0", [], "No transactions found")])
    with patch.object(ing, "_http_get_json", http):
        assert run(c._call("ethereum", action="tokentx", address=WALLET)) == []
    assert http.await_count == 2                                               # it retried instead of accepting the first reply


def test_calls_never_exceed_the_plans_rate():
    now = {"t": 0.0}
    stamps = []

    async def sleep(d):
        now["t"] += d

    async def fetch(url, params):
        stamps.append(now["t"])
        return api("1", "1")

    c = ExplorerClient(sleep=sleep, clock=lambda: now["t"], calls_per_second=3)
    with patch.object(ing, "_http_get_json", fetch):
        for _ in range(6):
            run(c.token_balance("ethereum", WALLET, TOK))
    gaps = [b - a for a, b in zip(stamps, stamps[1:])]
    assert len(stamps) == 6 and all(g >= 1 / 3 - 1e-9 for g in gaps)           # never faster than 3 calls per second


def test_missing_key_unsupported_chain_and_unknown_chain(monkeypatch):
    http = AsyncMock()
    with patch.object(ing, "_http_get_json", http):
        monkeypatch.setattr(config, "ETHERSCAN_API_KEY", "")
        with pytest.raises(ExplorerNotConfigured):
            run(ExplorerClient().token_balance("ethereum", WALLET, TOK))
        monkeypatch.setenv("EXPLORER_URL_BSC", "https://my-explorer.example/api")   # own endpoint: no key needed
        assert config.explorer_configured("bsc") and config.explorer_url("bsc") == "https://my-explorer.example/api"
        with pytest.raises(ExplorerError, match="unknown chain"):
            run(ExplorerClient().token_balance("nowhere", WALLET, TOK))
    assert http.await_count == 0


def test_requests_carry_the_registrys_chain_id_and_the_key():
    http = AsyncMock(return_value=api("1", "1"))
    with patch.object(ing, "_http_get_json", http):
        for chain, chain_id in (("ethereum", 1), ("arbitrum", 42161), ("bsc", 56)):
            run(ExplorerClient(calls_per_second=100000).token_balance(chain, WALLET, TOK))
            assert http.await_args.args[1]["chainid"] == chain_id and http.await_args.args[1]["apikey"] == "TESTKEY123456789"
    assert http.await_args.args[0] == "https://api.etherscan.io/v2/api"


def test_the_api_key_never_appears_in_errors_or_logs(caplog):
    leaky = httpx.HTTPStatusError("Client error '403' for url 'https://api.etherscan.io/v2/api?chainid=1&apikey=TESTKEY123456789&x=1'",
                                  request=httpx.Request("GET", "https://x"), response=httpx.Response(403))
    c, http = client([leaky])
    with caplog.at_level(logging.DEBUG), patch.object(ing, "_http_get_json", http), pytest.raises(ExplorerError) as err:
        run(c.token_balance("ethereum", WALLET, TOK))
    assert "TESTKEY123456789" not in str(err.value) and "apikey=***" in str(err.value)
    assert "TESTKEY123456789" not in caplog.text


# ----------------------------------------------------------------------------- rows -> transfers

def test_rows_to_transfers_filters_noise_and_keeps_identical_transfers_distinct():
    good = row(5, "0x" + "1" * 64, CEX, WALLET, TOK, 7, 18)
    rows = [good, dict(good),                                                # two identical transfers in one tx
            row(5, "0x" + "2" * 64, CEX, WALLET, TOK, 0, 18),               # zero-value spam
            row(5, "0x" + "3" * 64, WALLET, WALLET, TOK, 5, 18),            # self transfer
            row(5, "0x" + "4" * 64, CEX, POOL, TOK, 5, 18),                 # not ours
            {**row(5, "0x" + "5" * 64, CEX, WALLET, TOK, 5, 18), "tokenDecimal": ""}]   # unknown decimals
    transfers, no_decimals = rows_to_transfers("ethereum", WALLET, rows)
    assert len(transfers) == 2 and no_decimals == 1
    assert len({t.log_index for t in transfers}) == 2 and all(t.log_index < 0 for t in transfers)
    assert transfers[0].timestamp.tzinfo is not None and transfers[0].decimals == 18 and transfers[0].amount == "7"
    again, _ = rows_to_transfers("ethereum", WALLET, rows)
    assert [t.log_index for t in again] == [t.log_index for t in transfers]    # deterministic: re-ingesting dedupes


def test_unpriced_deposits_are_skipped_like_the_live_pipeline_and_unpriced_swaps_are_kept(tmp_path):
    other = "0x" + "d" * 40
    rows = [row(10, "0x" + "1" * 64, CEX, WALLET, TOK, 5 * 10**18, 18),                        # airdrop-like deposit
            row(9, "0x" + "2" * 64, WALLET, POOL, TOK, 1 * 10**18, 18),                          # TOK -> other token swap
            row(9, "0x" + "2" * 64, POOL, WALLET, other, 3 * 10**18, 18, 1, "OTH")]
    db = make_db(tmp_path / "t.db")
    with patch.object(ing, "_http_get_json", FakeEtherscan(rows, {TOK: 4 * 10**18, other: 3 * 10**18})):
        result = run(backfill_wallet(db, "ethereum", WALLET, days=180, price_provider=None))   # no historical prices at all
    assert result.trades_unpriced_skipped == 1 and result.trades_saved == 1
    assert q(db, "SELECT trade_type, value_usd FROM trades WHERE price_source != 'opening_balance'") == [("swap", None)]


# ----------------------------------------------------------------------------- failure paths in /add

def add_with(monkeypatch, tmp_path, error, chain="ethereum"):
    db = make_db(tmp_path / "t.db")
    monkeypatch.setattr(config, "ALLOWED_CHAT_IDS", [1])
    monkeypatch.setattr(config, "WEBHOOKS", {chain: {"id": "w", "signing_key": "k"}})
    monkeypatch.setattr(telegram_bot, "db", db)
    sync = AsyncMock(return_value=True)
    update = SimpleNamespace(effective_user=SimpleNamespace(id=1), message=SimpleNamespace(reply_text=AsyncMock()))
    with patch.object(telegram_bot, "score_wallet_address", AsyncMock(side_effect=error)), \
            patch.object(telegram_bot, "sync_webhook_addresses", sync):
        run(call(telegram_bot.add_handle, update, SimpleNamespace(args=[WALLET, chain])))
    return db, sync, update.message.reply_text.await_args.args[0]


@pytest.mark.parametrize("error,chain,fragment", [
    (ExplorerNotConfigured("x"), "ethereum", "ETHERSCAN_API_KEY"),
    (ExplorerUnsupportedChain("the explorer plan does not cover this chain"), "bsc", "không hỗ trợ mạng này"),
    (ExplorerAuthError("x"), "ethereum", "từ chối API key"),
    (RuntimeError("boom"), "arbitrum", "Không đánh giá được"),
])
def test_add_explains_each_explorer_failure_and_saves_nothing(monkeypatch, tmp_path, error, chain, fragment):
    db, sync, reply = add_with(monkeypatch, tmp_path, error, chain)
    assert fragment in reply and "chưa được thêm" in reply
    assert run(db.get_wallet(WALLET, chain)) is None and sync.await_count == 0        # no webhook subscription either


# ----------------------------------------------------------------------------- one source of truth

def test_there_is_exactly_one_fifo_implementation():
    assert not (ROOT / "wallets" / "pnl.py").exists() and not (ROOT / "wallets" / "history.py").exists()
    offenders = [str(p.relative_to(ROOT)) for p in project_py(ROOT)
                 if not {"venv", "tests"} & set(p.parts) and p.name != "accounting.py"
                 and ("popleft" in p.read_text() or "deque(" in p.read_text())]
    assert offenders == [], f"FIFO lot matching outside accounting.py: {offenders}"


# ----------------------------------------------------------------------------- secret redaction

def test_secrets_are_scrubbed_from_log_lines():
    leaked = ("Client error for url 'https://api.etherscan.io/v2/api?apikey=SECRETKEY99&chainid=1' "
              "and https://eth-mainnet.g.alchemy.com/v2/abcdefghijklmnop1234 and https://api.telegram.org/bot123456789:ABCdefGHIjklMNOpqrSTUvwxYZ_1234/send")
    cleaned = redact(leaked)
    for secret in ("SECRETKEY99", "abcdefghijklmnop1234", "ABCdefGHIjklMNOpqrSTUvwxYZ_1234"):
        assert secret not in cleaned
    assert "apikey=***" in cleaned and "/v2/***" in cleaned and "bot***" in cleaned

    record = logging.LogRecord("x", logging.WARNING, __file__, 1, "failed: %s", ("apikey=SECRETKEY99",), None)
    assert RedactingFilter().filter(record) and "SECRETKEY99" not in record.getMessage()


# ----------------------------------------------------------------------------- configuration

def test_config_validation_for_the_explorer(monkeypatch, caplog):
    for k, v in dict(TELEGRAM_TOKEN="1:a", ALLOWED_CHAT_IDS=[1], ALCHEMY_API_KEY="k", ALCHEMY_AUTH_TOKEN="t", RPC_URL="",
                     WEBHOOKS={"ethereum": {"id": "w", "signing_key": "k"}}, _WEBHOOKS_ERROR=None, DATABASE_URL="").items():
        monkeypatch.setattr(config, k, v)
    monkeypatch.setenv("EXPLORER_URL_ETHEREUM", "ftp://nope")
    assert any("EXPLORER_URL_ETHEREUM must be an http(s) URL" in e for e in config.collect_config_errors())
    monkeypatch.delenv("EXPLORER_URL_ETHEREUM")
    monkeypatch.setattr(config, "BACKFILL_DAYS", -1)
    assert any("BACKFILL_DAYS" in e for e in config.collect_config_errors())
    monkeypatch.setattr(config, "BACKFILL_DAYS", 180)

    monkeypatch.setattr(config, "ETHERSCAN_API_KEY", "")
    with caplog.at_level(logging.WARNING):
        config.validate_config()
    assert "backfill is unavailable for ethereum" in caplog.text


# ----------------------------------------------------------------------------- database

def test_opening_balance_rows_are_replaced_not_stacked(tmp_path):
    db = make_db(tmp_path / "t.db")
    when = __import__("datetime").datetime(2026, 1, 1, tzinfo=__import__("datetime").timezone.utc)
    run(db.set_opening_balance(WALLET, "ethereum", TOK, 5 * 10**18, 2.0, 10.0, when))
    run(db.set_opening_balance(WALLET, "ethereum", TOK, 7 * 10**18, 2.0, 14.0, when))
    assert q(db, "SELECT amount_out FROM trades WHERE price_source = 'opening_balance'") == [(str(7 * 10**18),)]
    run(db.set_opening_balance(WALLET, "arbitrum", TOK, 1, None, None, when))             # another chain: independent
    assert q1(db, "SELECT COUNT(*) FROM trades")[0] == 2
    run(db.set_opening_balance(WALLET, "ethereum", TOK, None, None, None, when))          # None removes it
    assert q(db, "SELECT chain FROM trades") == [("arbitrum",)]


def test_pg_backfill_end_to_end(pg_url):
    chain = wallet_that_held_tokens_before()

    async def go():
        db = Database(pg_url)
        await db.init()
        for table in ("wallet_metrics", "signal_outcomes", "signals", "trades", "transfers", "wallets"):
            await db.execute(f"DELETE FROM {table}")
        prov, prov_patch = provider(250.0)
        with patch.object(ing, "_http_get_json", chain), prov_patch:
            await backfill_wallet(db, "ethereum", WALLET, days=180, price_provider=prov)
            await backfill_wallet(db, "ethereum", WALLET, days=180, price_provider=prov)    # twice: replaces, never stacks
            pnl = await calculate_wallet_pnl(db, WALLET, "ethereum", prov)
        openings = await db.fetch_all("SELECT amount_out FROM trades WHERE price_source = 'opening_balance'")
        await db.dispose()
        return pnl, openings

    pnl, openings = run(go())
    assert len(openings) == 1 and pnl["oversold_tokens"] == 0
    assert pnl["tokens"][TOK]["remaining_amount"] == 5.0 and pnl["total_realized_pnl"] == pytest.approx(1700.0)

"""Telegram bot for Whale Tracker alerts"""
import asyncio
import html
import logging
import re
import time
import weakref
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, Optional, Tuple

import httpx
from telegram import Update
from telegram.ext import (
    Application,
    ApplicationBuilder,
    CallbackContext,
    CommandHandler,
    AIORateLimiter,
)
from telegram.constants import ParseMode
from telegram.error import Conflict, NetworkError
from telegram.request import HTTPXRequest

from whale_tracker.core import config
from whale_tracker.core.chains import CHAINS, chain_tag
from whale_tracker.db import Database
from whale_tracker.tracking.report import build_report, format_report
from whale_tracker.pricing.historical import HistoricalPriceProvider
from whale_tracker.wallets.evaluate import score_wallet_address
from whale_tracker.observability.metrics import ADD_JOBS, ADD_JOBS_INFLIGHT
from whale_tracker.wallets.historical_ingestion import (
    ExplorerAuthError, ExplorerClient, ExplorerNotConfigured, ExplorerUnsupportedChain,
)
from whale_tracker.wallets.pnl_service import update_wallet_pnl
from whale_tracker.wallets.watchlist_sync import sync_webhook_addresses

logger = logging.getLogger(__name__)

# Shared database instance — injected by main.py via: telegram_bot.db = db
# Do NOT instantiate Database here; that would create a second connection pool.
db: Database = None
# Address labels, injected by main.py (used when scoring wallets)
labels: dict = {}

EVALUATION_TIMEOUT_SECONDS = 600  # a background job now, so it can be generous; it no longer freezes the bot
MAX_CONCURRENT_ADDS = 2           # /add jobs running at once (the explorer rate limit is shared between them)

_HTTP_CLIENTS: "weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, httpx.AsyncClient]" = weakref.WeakKeyDictionary()


def get_http_client() -> httpx.AsyncClient:
    """Return a pooled `httpx.AsyncClient` for async outbound HTTP requests on the current event loop."""
    loop = asyncio.get_running_loop()
    client = _HTTP_CLIENTS.get(loop)
    if client is None or client.is_closed:
        client = httpx.AsyncClient(
            timeout=20.0,
            limits=httpx.Limits(max_keepalive_connections=10, max_connections=20),
        )
        _HTTP_CLIENTS[loop] = client
    return client


async def close_http_client() -> None:
    """Close the pooled `httpx.AsyncClient` bound to the current event loop, if any."""
    loop = asyncio.get_running_loop()
    client = _HTTP_CLIENTS.pop(loop, None)
    if client is not None and not client.is_closed:
        await client.aclose()


async def fetch_json_async(url: str, *, params: Optional[Dict[str, Any]] = None,
                           headers: Optional[Dict[str, str]] = None) -> Any:
    """Perform an async HTTP GET via the pooled `httpx.AsyncClient` and decode JSON."""
    client = get_http_client()
    response = await client.get(url, params=params, headers=headers)
    response.raise_for_status()
    return response.json()


def split_text_into_chunks(text: str, chunk_size: int = 4096):
    """Split text into Telegram-friendly chunks (max 4096 chars)"""
    for i in range(0, len(text), chunk_size):
        yield text[i : i + chunk_size]


async def is_user_allowed(user_id: int) -> bool:
    """Check if user is in whitelist"""
    return user_id in config.ALLOWED_CHAT_IDS


# Command handlers
async def start_handle(update: Update, context: CallbackContext):
    """Handle /start command"""
    if not await is_user_allowed(update.effective_user.id):
        await update.message.reply_text("❌ You are not authorized.")
        return

    reply_text = """
<b>🐋 Whale Tracker Bot</b>

Available commands:
⚪ /status – System status
⚪ /list – Show tracked wallets (also /watchlist)
⚪ /track &lt;address&gt; [chain] [label] – Track a wallet (also /add)
⚪ /untrack &lt;address&gt; [chain] – Stop tracking (also /remove)
⚪ /mute &lt;address&gt; – Mute alerts for wallet
⚪ /report – Weekly signal report
⚪ /help – Show this help
    """
    await update.message.reply_text(reply_text, parse_mode=ParseMode.HTML)


def _tags(chains) -> str:
    return ", ".join(chain_tag(c) for c in chains)


async def status_handle(update: Update, context: CallbackContext):
    """Handle /status command"""
    if not await is_user_allowed(update.effective_user.id):
        await update.message.reply_text("❌ You are not authorized.")
        return

    watchlist = await db.get_watchlist()

    reply_text = f"""
<b>System Status</b>

✅ Bot running since {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}
📊 Tracked wallets: {len(watchlist)}
🔗 Connected chains: {_tags(config.WEBHOOKS) or 'none'}

<b>Top 5 Wallets:</b>
"""

    for wallet in sorted(watchlist, key=lambda w: w['score'] or 0, reverse=True)[:5]:
        score = wallet['score'] or 0
        reply_text += f"\n• {chain_tag(wallet['chain'])} {wallet['address'][:6]}...{wallet['address'][-4:]} (score: {score:.2f})"

    await update.message.reply_text(reply_text, parse_mode=ParseMode.HTML)


async def watchlist_handle(update: Update, context: CallbackContext):
    """Handle /watchlist command"""
    if not await is_user_allowed(update.effective_user.id):
        await update.message.reply_text("❌ You are not authorized.")
        return

    watchlist = await db.get_watchlist()

    if not watchlist:
        await update.message.reply_text("No wallets in watchlist yet.")
        return

    reply_text = "<b>📋 Watched Wallets</b>\n\n"
    for wallet in sorted(watchlist, key=lambda w: w['score'] or 0, reverse=True):
        score = wallet['score'] or 0
        name = f" <b>{html.escape(wallet['label'])}</b>" if wallet.get("label") else ""
        reply_text += f"• {chain_tag(wallet['chain'])} {wallet['address'][:10]}...{name} score: {score:.1f}\n"

    await update.message.reply_text(reply_text, parse_mode=ParseMode.HTML)


ADDRESS_RE = re.compile(r"^0x[0-9a-fA-F]{40}$")  # EVM only: the system does not handle other address formats


async def _pick_chain_for_add(update: Update, requested: Optional[str]) -> Optional[str]:
    """The chain for /add: as typed, or the only configured one. Never guesses between several."""
    if requested:
        chain = requested.lower()
        if chain not in config.WEBHOOKS:
            await update.message.reply_text(f"❌ Unsupported chain. Configured: {', '.join(config.WEBHOOKS) or 'none'}")
            return None
        return chain
    if len(config.WEBHOOKS) == 1:
        return next(iter(config.WEBHOOKS))
    await update.message.reply_text(
        f"❌ Which chain? Usage: /add <address> <chain>. Configured: {', '.join(config.WEBHOOKS) or 'none'}")
    return None


async def _resolve_wallet(update: Update, command: str, address: str, requested_chain: Optional[str]) -> Optional[dict]:
    """
    The wallet a /remove or /mute refers to. The chain is optional only when unambiguous: an address that is
    tracked on several chains must be named with its chain, so a command can never hit the wrong network.
    """
    if requested_chain:
        wallet = await db.get_wallet(address, requested_chain.lower())
        if not wallet or wallet["status"] == "inactive":
            await update.message.reply_text("❌ Wallet not found on that chain.")
            return None
        return wallet

    candidates = [w for w in await db.get_wallets_by_address(address) if w["status"] != "inactive"]
    if not candidates:
        await update.message.reply_text("❌ Wallet not found.")
        return None
    if len(candidates) > 1:
        chains = ", ".join(w["chain"] for w in candidates)
        await update.message.reply_text(
            f"❌ This address is tracked on several chains ({chains}). Say which one: /{command} {address} <chain>")
        return None
    return candidates[0]


class AddJobs:
    """
    Background /add jobs. The Telegram handler only acknowledges and returns; the slow work (history backfill,
    balance reconciliation, FIFO, scoring, webhook subscription) runs here as an asyncio task.

    * Tasks are kept in a dict: a task nobody references can be garbage-collected mid-run.
    * One job per (chain, address) at a time; a duplicate request is told it is already being processed.
    * At most MAX_CONCURRENT_ADDS run at once, sharing ONE ExplorerClient, because the explorer's rate limit
      belongs to the API key, not to a job. Extra jobs wait for a slot (the user was already told it takes minutes).
    """

    def __init__(self, concurrency: int = MAX_CONCURRENT_ADDS):
        self._tasks: Dict[Tuple[str, str], "asyncio.Task"] = {}
        self._slots = asyncio.Semaphore(concurrency)
        self._explorer: Optional[ExplorerClient] = None

    def explorer(self) -> ExplorerClient:
        if self._explorer is None:
            self._explorer = ExplorerClient()
        return self._explorer

    def slot(self) -> asyncio.Semaphore:
        return self._slots

    def inflight(self, key: Tuple[str, str]) -> bool:
        task = self._tasks.get(key)
        return task is not None and not task.done()

    def start(self, key: Tuple[str, str], coro) -> "asyncio.Task":
        task = asyncio.create_task(coro)
        self._tasks[key] = task
        task.add_done_callback(lambda t, k=key: self._tasks.pop(k, None) if self._tasks.get(k) is t else None)
        return task

    async def drain(self) -> None:
        """Wait for every running job (tests, orderly shutdown)."""
        while True:
            pending = [t for t in self._tasks.values() if not t.done()]
            if not pending:
                return
            await asyncio.gather(*pending, return_exceptions=True)

    async def cancel_all(self) -> None:
        pending = [t for t in self._tasks.values() if not t.done()]
        for task in pending:
            task.cancel()
        await asyncio.gather(*pending, return_exceptions=True)
        await close_http_client()


add_jobs = AddJobs()


class _AddFailed(Exception):
    """The job could not finish; the message is what the user is told."""


def _short(address: str) -> str:
    return f"{address[:6]}…{address[-4:]}"


async def add_handle(update: Update, context: CallbackContext):
    """
    Handle /add <address> [chain]. Validates, answers at once, and hands the slow part to a background job, so the
    bot stays responsive. The job messages the user again when it is done (or why it failed).
    """
    if not await is_user_allowed(update.effective_user.id):
        await update.message.reply_text("❌ You are not authorized.")
        return

    if not context.args:
        await update.message.reply_text("Usage: /add <address> [chain]")
        return

    await _begin_add(update, context.args[0], context.args[1] if len(context.args) > 1 else None, label=None)


def clean_label(text: str) -> Optional[str]:
    """A wallet label typed by a user: no control characters, single spaces, at most 40 characters."""
    text = re.sub(r"\s+", " ", re.sub(r"[\x00-\x1f\x7f]", " ", text or "")).strip()[:40].strip()
    return text or None


async def track_handle(update: Update, context: CallbackContext):
    """Handle /track <address> [chain] [label]: same flow as /add, plus a label for the wallet."""
    if not await is_user_allowed(update.effective_user.id):
        await update.message.reply_text("❌ You are not authorized.")
        return
    if not context.args:
        await update.message.reply_text("Usage: /track <address> [chain] [label]")
        return

    rest = list(context.args[1:])
    chain_arg = rest.pop(0) if rest and rest[0].lower() in CHAINS else None   # a known chain name is a chain, not a label
    await _begin_add(update, context.args[0], chain_arg, label=clean_label(" ".join(rest)))


async def _begin_add(update: Update, raw_address: str, requested_chain: Optional[str], label: Optional[str]):
    """Validate, acknowledge at once and start the background job (shared by /add and /track)."""
    address = raw_address.lower()
    if not ADDRESS_RE.match(address):
        await update.message.reply_text("❌ Invalid address (expected 0x + 40 hex chars).")
        return
    chain = await _pick_chain_for_add(update, requested_chain)
    if chain is None:
        return
    tag = chain_tag(chain)
    key = (chain, address)

    if add_jobs.inflight(key):
        await update.message.reply_text(f"⏳ {tag} Ví {_short(address)} đang được đồng bộ, vui lòng đợi kết quả.")
        return

    existing = await db.get_wallet(address, chain)  # the same address on another chain is a different wallet
    if existing and label and label != existing["label"]:  # /track on a known wallet renames it
        await db.set_wallet_label(address, chain, label)
    if existing and existing["status"] == "active":
        renamed = f" Label set to “{html.escape(label)}”." if label and label != existing["label"] else ""
        await update.message.reply_text(f"ℹ️ {tag} Wallet is already being watched on this chain.{renamed}", parse_mode=ParseMode.HTML)
        return
    if existing and existing["status"] == "muted":  # instant: still subscribed on Alchemy, nothing to fetch
        await db.set_wallet_status(address, chain, "active")
        await update.message.reply_text(f"✅ {tag} Unmuted wallet {address[:10]}...")
        return

    acknowledged = asyncio.Event()  # the job waits for this, so its result can never overtake the acknowledgement
    add_jobs.start(key, _add_wallet_job(update, chain, address, acknowledged, label, update.effective_user.id))
    try:
        await update.message.reply_text(
            f"{tag} Đã nhận yêu cầu theo dõi ví {_short(address)}. "
            f"Hệ thống đang đồng bộ lịch sử giao dịch (có thể mất vài phút)...")
    finally:
        acknowledged.set()


async def _add_wallet_job(update: Update, chain: str, address: str, acknowledged: asyncio.Event,
                          label: Optional[str] = None, added_by: Optional[int] = None) -> None:
    """Background half of /add. Never raises: every outcome ends in exactly one message to the user."""
    tag = chain_tag(chain)
    outcome, text = "error", None
    ADD_JOBS_INFLIGHT.inc()
    try:
        await acknowledged.wait()
        async with add_jobs.slot():
            text = await _sync_wallet(chain, address, label, added_by)
        outcome = "success"
    except _AddFailed as e:
        text = str(e)
    except asyncio.TimeoutError:
        outcome, text = "timeout", (f"❌ {tag} Đồng bộ ví {_short(address)} quá thời gian chờ "
                                    f"({EVALUATION_TIMEOUT_SECONDS // 60} phút). Ví chưa được thêm; hãy thử lại sau.")
    except asyncio.CancelledError:
        outcome = "cancelled"
        logger.warning(f"/add job for {address} on {chain} cancelled (shutdown)")
        raise
    except Exception as e:
        logger.error(f"/add job failed for {address} on {chain}: {type(e).__name__}: {e}", exc_info=True)
        text = f"❌ {tag} Lỗi không mong đợi khi đồng bộ ví {_short(address)}. Ví chưa được thêm; xem log để biết chi tiết."
    finally:
        ADD_JOBS_INFLIGHT.dec()
        ADD_JOBS.labels(chain=chain, outcome=outcome).inc()

    try:
        await update.message.reply_text(text)
    except Exception as e:  # e.g. the chat is gone: nothing more we can do, but never lose the error silently
        logger.error(f"/add: could not deliver the result for {address}: {type(e).__name__}: {e}")


async def _sync_wallet(chain: str, address: str, label: Optional[str] = None, added_by: Optional[int] = None) -> str:
    """
    The slow part of /add: backfill history, reconcile balances, FIFO, score, subscribe the webhook, save the wallet.
    Returns the success message; raises _AddFailed (user-facing text) or lets timeouts/unexpected errors escape.
    Nothing about the wallet is saved until every step has succeeded.
    """
    tag, short = chain_tag(chain), _short(address)
    provider = HistoricalPriceProvider()
    started = time.monotonic()
    try:
        result = await asyncio.wait_for(
            score_wallet_address(db, chain, address, labels, price_provider=provider, client=add_jobs.explorer()),
            timeout=EVALUATION_TIMEOUT_SECONDS)
    except ExplorerNotConfigured:
        raise _AddFailed(f"❌ {tag} Không thể nạp lịch sử ví {short}: chưa cấu hình ETHERSCAN_API_KEY. Ví chưa được thêm.")
    except ExplorerUnsupportedChain:
        raise _AddFailed(f"❌ {tag} Không thể nạp lịch sử ví {short}: gói Etherscan hiện tại không hỗ trợ mạng này "
                         f"(gói miễn phí không gồm BNB Smart Chain). Hãy nâng cấp gói hoặc đặt EXPLORER_URL_{chain.upper()}. "
                         f"Ví chưa được thêm.")
    except ExplorerAuthError:
        raise _AddFailed(f"❌ {tag} Etherscan từ chối API key khi nạp lịch sử ví {short}. Ví chưa được thêm.")
    except asyncio.TimeoutError:
        raise
    except Exception as e:
        logger.error(f"/add evaluation failed for {address}: {type(e).__name__}: {e}")
        raise _AddFailed(f"❌ {tag} Không đánh giá được lịch sử ví {short}. Ví chưa được thêm; hãy thử lại sau.")

    if not await sync_webhook_addresses(chain, add=[address], remove=[]):
        raise _AddFailed(f"❌ {tag} Đã nạp lịch sử ví {short} nhưng không đăng ký được địa chỉ trên Alchemy. Ví chưa được thêm.")

    wallet_id = await db.add_wallet(address, chain, label=label, added_by=added_by)
    await db.set_wallet_status(address, chain, "active")
    await db.update_wallet_score(wallet_id, result["score"])
    pnl = result.get("pnl") or {}
    try:  # persist the FIFO result (wallet_metrics); the wallet is already saved, so a failure here is not fatal
        pnl = await update_wallet_pnl(db, wallet_id, chain, provider)
    except Exception as e:
        logger.error(f"/add: PnL update failed for {address}: {type(e).__name__}: {e}", exc_info=True)

    text = (f"{tag} ✅ Hoàn tất nạp dữ liệu ví {short}! Điểm số: {result['score']:.1f}. "
            f"Cost Basis: ${pnl.get('current_cost_basis', 0.0):,.2f}. Ví đã bắt đầu được theo dõi live.")
    if result["excluded"]:
        text += f"\n⚠️ Ví bị gắn cờ: {result['excluded']} (điểm số đặt về 0)"
    ingestion = result.get("ingestion")
    if ingestion:
        text += (f"\n📥 Đã nạp {ingestion['trades_saved']} giao dịch trong "
                 f"{str(ingestion['days']) + ' ngày gần nhất' if ingestion['days'] else 'toàn bộ lịch sử'} "
                 f"({time.monotonic() - started:.0f}s)")
        if ingestion["opening_balances"]:
            text += f"\nℹ️ {len(ingestion['opening_balances'])} token đã được giữ từ trước khoảng thời gian trên (số dư đầu kỳ, giá vốn ước tính)"
        if ingestion["truncated"]:
            text += "\n⚠️ Lịch sử bị cắt bớt: ví này rất hoạt động nên phần cũ nhất bị thiếu"
        if ingestion["balance_mismatches"]:
            text += f"\n⚠️ {len(ingestion['balance_mismatches'])} token có số dư sổ sách lệch so với on-chain"
    return text


async def remove_handle(update: Update, context: CallbackContext):
    """Handle /remove <address> [chain]: unsubscribe the Alchemy webhook, then deactivate the wallet"""
    if not await is_user_allowed(update.effective_user.id):
        await update.message.reply_text("❌ You are not authorized.")
        return

    if not context.args:
        await update.message.reply_text("Usage: /remove <address> [chain]")
        return

    address = context.args[0].lower()
    wallet = await _resolve_wallet(update, "remove", address, context.args[1] if len(context.args) > 1 else None)
    if wallet is None:
        return
    chain, tag = wallet["chain"], chain_tag(wallet["chain"])

    try:
        if not await sync_webhook_addresses(chain, add=[], remove=[address]):
            await update.message.reply_text(f"❌ {tag} Could not unsubscribe the address on Alchemy; wallet not removed.")
            return
        await db.set_wallet_status(address, chain, "inactive")
        await update.message.reply_text(f"✅ {tag} Removed wallet {address[:10]}...")
    except Exception as e:
        logger.error(f"/remove failed: {e}", exc_info=True)
        await update.message.reply_text(f"❌ {tag} Error removing wallet.")


async def mute_handle(update: Update, context: CallbackContext):
    """Handle /mute <address> [chain]: stop alerts locally (webhook subscription is kept)"""
    if not await is_user_allowed(update.effective_user.id):
        await update.message.reply_text("❌ You are not authorized.")
        return

    if not context.args:
        await update.message.reply_text("Usage: /mute <address> [chain]")
        return

    address = context.args[0].lower()
    wallet = await _resolve_wallet(update, "mute", address, context.args[1] if len(context.args) > 1 else None)
    if wallet is None:
        return

    await db.set_wallet_status(address, wallet["chain"], "muted")
    await update.message.reply_text(
        f"🔇 {chain_tag(wallet['chain'])} Muted alerts for {address[:10]}... (use /add {address} {wallet['chain']} to unmute)")


async def report_handle(update: Update, context: CallbackContext):
    """Handle /report: signal counts, win rate at 1h/24h, top 3 signals and the wallets behind them"""
    if not await is_user_allowed(update.effective_user.id):
        await update.message.reply_text("❌ You are not authorized.")
        return

    now = datetime.now(timezone.utc)
    try:
        rows = await db.get_report_rows(since=now - timedelta(days=7))
        text = format_report(build_report(rows, now, config.REPORT_WIN_THRESHOLD_PCT))
    except Exception as e:
        logger.error(f"/report failed: {e}", exc_info=True)
        await update.message.reply_text("❌ Could not build the report.")
        return
    for chunk in split_text_into_chunks(text):
        await update.message.reply_text(chunk, parse_mode=ParseMode.HTML)


async def help_handle(update: Update, context: CallbackContext):
    """Handle /help command"""
    if not await is_user_allowed(update.effective_user.id):
        await update.message.reply_text("❌ You are not authorized.")
        return

    await start_handle(update, context)


async def on_error(update: object, context: CallbackContext) -> None:
    """Log what python-telegram-bot would otherwise drop. Polling errors are retried by the library itself."""
    err = context.error
    if isinstance(err, Conflict):
        logger.critical("Telegram Conflict: another process is polling this bot token (a second container, or a "
                        "copy still running on another machine). Stop it: only ONE instance may run.")
    elif isinstance(err, NetworkError):
        logger.warning(f"Telegram network error (will retry): {err}")
    else:
        logger.error(f"Unhandled error in a Telegram handler: {type(err).__name__}: {err}", exc_info=err)


async def setup_bot(app: Application = None) -> Application:
    """Initialize and setup the Telegram bot with pooled async HTTPX transport."""
    # Create application with rate limiter and pooled httpx transport if not provided
    if app is None:
        rate_limiter = AIORateLimiter(max_retries=5)
        api_request = HTTPXRequest(
            connection_pool_size=20,
            connect_timeout=10.0,
            read_timeout=20.0,
            write_timeout=20.0,
            pool_timeout=5.0,
        )
        updates_request = HTTPXRequest(
            connection_pool_size=4,
            connect_timeout=10.0,
            read_timeout=30.0,
            write_timeout=10.0,
            pool_timeout=5.0,
        )
        app = (
            ApplicationBuilder()
            .token(config.TELEGRAM_TOKEN)
            .rate_limiter(rate_limiter)
            .request(api_request)
            .get_updates_request(updates_request)
            .build()
        )

    # Add command handlers
    app.add_handler(CommandHandler("start", start_handle))
    app.add_handler(CommandHandler("help", help_handle))
    app.add_handler(CommandHandler("status", status_handle))
    app.add_handler(CommandHandler("watchlist", watchlist_handle))
    app.add_handler(CommandHandler("list", watchlist_handle))
    app.add_handler(CommandHandler("add", add_handle))
    app.add_handler(CommandHandler("track", track_handle))
    app.add_handler(CommandHandler("remove", remove_handle))
    app.add_handler(CommandHandler("untrack", remove_handle))
    app.add_handler(CommandHandler("mute", mute_handle))
    app.add_handler(CommandHandler("report", report_handle))
    app.add_error_handler(on_error)

    return app

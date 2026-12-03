"""Send signals to Telegram with retry"""
import asyncio
import html
import logging
from typing import Dict, List, Optional, Any

from whale_tracker.core.chains import chain_tag, explorer_link
from whale_tracker.observability.metrics import EVENT_PROCESSING_LATENCY, EVENT_TO_NOTIFY, NOTIFICATIONS, seconds_since
from whale_tracker.pipeline.token_meta import get_token_info

logger = logging.getLogger(__name__)

# Telegram imports (optional, only used if telegram-bot is installed)
try:
    from telegram import Bot
    from telegram.error import TelegramError, RetryAfter
    HAS_TELEGRAM = True
except ImportError:
    HAS_TELEGRAM = False
    TelegramError = Exception
    RetryAfter = Exception


class Notifier:
    """Send signals to Telegram with queueing and retry"""

    def __init__(self, bot: Any, chat_ids: List[int], queue_size: int = 100):
        if not HAS_TELEGRAM:
            logger.warning("telegram module not installed - notifier will not send messages")
        self.bot = bot
        self.chat_ids = chat_ids
        self.queue = asyncio.Queue(maxsize=queue_size)
        self.running = False
        self._task: Optional[asyncio.Task] = None

    async def start(self):
        """Start the notifier task, keeping a reference so GC cannot collect it"""
        self.running = True
        self._task = asyncio.create_task(self._send_loop())
        logger.info("Notifier started")

    async def stop(self):
        """Stop the notifier task gracefully"""
        self.running = False
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        logger.info("Notifier stopped")

    async def send_consensus(self, alert: Any):
        """Queue a consensus alert (signals.aggregation_engine.ConsensusAlert)"""
        await self.send_signal({"kind": "consensus", "alert": alert})

    async def send_signal(self, signal: Dict):
        """Queue a signal for sending"""
        try:
            self.queue.put_nowait(signal)
        except asyncio.QueueFull:
            logger.warning("Notifier queue full, dropping signal")

    async def _send_loop(self):
        """Background task: consume queue and send messages"""
        while self.running:
            try:
                signal = await asyncio.wait_for(self.queue.get(), timeout=1.0)
                await self._send_to_telegram(signal)
            except asyncio.TimeoutError:
                continue
            except Exception as e:
                logger.error(f"Error in send loop: {e}")

    async def _send_to_telegram(self, signal: Dict):
        """Send signal message to all chat IDs"""
        is_consensus = signal.get("kind") == "consensus"
        message = self._format_consensus(signal["alert"]) if is_consensus else self._format_message(signal)
        delivered = False

        for chat_id in self.chat_ids:
            try:
                await self.bot.send_message(
                    chat_id=chat_id,
                    text=message,
                    parse_mode="HTML",
                    disable_web_page_preview=True
                )
                delivered = True
                logger.info(f"Signal {signal.get('signal_id')} sent to {chat_id}")
            except RetryAfter as e:
                logger.warning(f"Rate limited, retry in {e.retry_after}s")
                await asyncio.sleep(e.retry_after)
                # Retry once
                try:
                    await self.bot.send_message(
                        chat_id=chat_id,
                        text=message,
                        parse_mode="HTML"
                    )
                    delivered = True
                except TelegramError as te:
                    logger.error(f"Failed to send to {chat_id}: {te}")
            except TelegramError as e:
                logger.error(f"Telegram error for {chat_id}: {e}")

        self._record(signal, is_consensus, delivered)

    @staticmethod
    def _record(item: Dict, is_consensus: bool, delivered: bool) -> None:
        """Count the notification once (not once per chat) and time event -> delivery."""
        kind = "consensus" if is_consensus else "signal"
        NOTIFICATIONS.labels(kind=kind, outcome="sent" if delivered else "failed").inc()
        if not delivered:
            return
        source = item["alert"] if is_consensus else item
        chain = source.chain if is_consensus else source.get("chain", "unknown")
        event_at = source.event_at if is_consensus else source.get("event_at")
        latency = seconds_since(event_at)
        if latency is not None:
            EVENT_TO_NOTIFY.labels(kind=kind, chain=chain).observe(latency)
        received = seconds_since(source.received_at if is_consensus else source.get("received_at"))
        if received is not None:
            EVENT_PROCESSING_LATENCY.labels(chain=chain).observe(received)

    @staticmethod
    def _short(addr: str) -> str:
        return f"{addr[:6]}…{addr[-4:]}" if len(addr) > 12 else addr

    def _token_label(self, signal: Dict) -> str:
        """Symbol when known (native coin shows as ETH), else a shortened address."""
        token = signal.get("token_addr") or "?"
        symbol, _ = get_token_info(token, signal.get("chain", ""))
        if symbol and symbol != "?":
            return html.escape(symbol)
        return self._short(token)

    @staticmethod
    def _link(label: str, url: Optional[str]) -> Optional[str]:
        return f'<a href="{url}">{label}</a>' if url else None

    def _signal_links(self, signal: Dict) -> str:
        """Explorer links for one alert: the transaction, the wallet and (unless it is the native coin) the token."""
        chain, token = signal.get("chain", ""), signal.get("token_addr") or ""
        links = [self._link("Tx", explorer_link(chain, "tx", signal.get("tx_hash"))),
                 self._link("Wallet", explorer_link(chain, "address", signal.get("wallet_addr"))),
                 self._link("Token", explorer_link(chain, "token", token))]
        return " · ".join(l for l in links if l)

    def _consensus_links(self, alert: Any) -> str:
        top = sorted(alert.stakes, key=lambda s: s.usd, reverse=True)[:3]
        links = [self._link("Token", explorer_link(alert.chain, "token", alert.token_addr))]
        links += [self._link(f"Wallet {i}", explorer_link(alert.chain, "address", s.wallet_addr)) for i, s in enumerate(top, 1)]
        return " · ".join(l for l in links if l)

    def _format_consensus(self, alert: Any) -> str:
        """The aggregated message: one notice for N whales trading the same token."""
        emoji = {"HIGH": "🔴", "MEDIUM": "🟡", "LOW": "🟠"}.get(alert.strength, "🔵")
        verb = "mua gom" if alert.side == "buy" else "bán ra"
        symbol, _ = get_token_info(alert.token_addr, alert.chain)
        token = html.escape(symbol) if symbol and symbol != "?" else self._short(alert.token_addr)

        msg = f"{chain_tag(alert.chain)} {emoji} <b>PHÁT HIỆN ĐỒNG THUẬN</b>"
        msg += f" (cập nhật: độ mạnh tăng lên {alert.strength})\n" if alert.upgraded else "\n"
        msg += (f"<b>{alert.wallet_count} cá mập</b> vừa {verb} <b>{token}</b> trong {alert.window_minutes} phút qua "
                f"với tổng volume <b>${alert.total_usd:,.0f}</b>\n")
        msg += f"Độ mạnh: <b>{alert.strength}</b> ({alert.strength_score:.1f}/10)\n"
        for stake in sorted(alert.stakes, key=lambda s: s.usd, reverse=True)[:5]:
            msg += f"• <code>{self._short(stake.wallet_addr)}</code> ${stake.usd:,.0f} (điểm {stake.wallet_score:.0f})\n"
        if len(alert.stakes) > 5:
            msg += f"… và {len(alert.stakes) - 5} ví khác\n"
        links = self._consensus_links(alert)
        if links:
            msg += f"🔗 {links}\n"
        return msg

    def _format_message(self, signal: Dict) -> str:
        """Format signal as Telegram message"""
        level = signal.get("level", "unknown").upper()
        emoji = {"HIGH": "🔴", "MEDIUM": "🟡", "LOW": "🟠"}.get(level, "🔵")
        tags = signal.get("tags") or []

        msg = f"{chain_tag(signal.get('chain', ''))} {emoji} <b>{level}</b>\n"
        msg += f"Wallet: <code>{self._short(signal.get('wallet_addr', '?'))}</code>\n"
        msg += f"Token: {self._token_label(signal)}\n"
        if tags:
            msg += f"Amount: unknown {html.escape(' '.join(tags))}\n"
        else:
            msg += f"Amount: ${signal.get('value_usd_total') or 0:,.0f}\n"
        price = signal.get("price_at_signal")
        if price:
            msg += f"Price: ${price:,.2f}\n" if price >= 1 else f"Price: ${price:.6g}\n"
        msg += f"Type: {html.escape(str(signal.get('signal_type', '?')))}\n"
        links = self._signal_links(signal)
        if links:
            msg += f"🔗 {links}\n"

        return msg

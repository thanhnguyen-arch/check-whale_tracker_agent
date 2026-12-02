"""Logging setup with per-event context: every line logged while a context is bound
starts with [tx=0x… wallet=0x…], so one event can be traced with a single grep."""
import logging
import os
import re
import sys
from contextlib import contextmanager
from contextvars import ContextVar
from typing import Dict, Iterator, Optional

_ctx: ContextVar[Dict[str, str]] = ContextVar("log_ctx", default={})
_installed = False

FORMAT = "%(asctime)s %(levelname)-7s %(name)s - %(message)s"


@contextmanager
def log_context(**fields: Optional[str]) -> Iterator[None]:
    """Bind fields (tx_hash, wallet, event_id, ...) for logs in this task; nests and merges."""
    merged = {**_ctx.get(), **{k: v for k, v in fields.items() if v}}
    token = _ctx.set(merged)
    try:
        yield
    finally:
        _ctx.reset(token)


def _prefix() -> str:
    ctx = _ctx.get()
    if not ctx:
        return ""
    names = {"tx_hash": "tx", "wallet": "wallet", "event_id": "event"}
    # '%' is escaped because the prefix is spliced into a %-style format string
    return "[" + " ".join(f"{names.get(k, k)}={v}" for k, v in ctx.items()) + "] "


def install_context_prefix() -> None:
    """Prefix every LogRecord's message with the bound context (idempotent)."""
    global _installed
    if _installed:
        return
    base = logging.getLogRecordFactory()

    def factory(*args, **kwargs):
        record = base(*args, **kwargs)
        prefix = _prefix()
        if prefix:
            record.msg = prefix.replace("%", "%%") + str(record.msg)
        return record

    logging.setLogRecordFactory(factory)
    _installed = True


YELLOW, RESET = "\033[33m", "\033[0m"


class ColorFormatter(logging.Formatter):
    """Warnings in yellow so they stand out in a terminal; plain text everywhere else (files, pipes)."""

    def __init__(self, fmt: str, use_color: bool):
        super().__init__(fmt)
        self.use_color = use_color

    def format(self, record: logging.LogRecord) -> str:
        text = super().format(record)
        if self.use_color and record.levelno == logging.WARNING:
            return f"{YELLOW}{text}{RESET}"
        return text


_SECRETS = (
    (re.compile(r"(apikey=)[^&\s'\"]+", re.I), r"\1***"),                  # block-explorer API keys in URLs
    (re.compile(r"(/v2/)[A-Za-z0-9_-]{16,}"), r"\1***"),                     # Alchemy keys in URL paths
    (re.compile(r"(bot)\d{6,}:[A-Za-z0-9_-]{20,}"), r"\1***"),               # Telegram bot tokens in URLs
)


def redact(text: str) -> str:
    for pattern, replacement in _SECRETS:
        text = pattern.sub(replacement, text)
    return text


class RedactingFilter(logging.Filter):
    """HTTP client errors quote the full URL, API key included; scrub secrets before any handler writes the line."""

    def filter(self, record: logging.LogRecord) -> bool:
        message = record.getMessage()
        cleaned = redact(message)
        if cleaned != message:
            record.msg, record.args = cleaned, None
        return True


def setup_logging(level: int = logging.INFO) -> None:
    """Single place that configures logging for the app and scripts."""
    install_context_prefix()
    logging.basicConfig(level=level, format=FORMAT, stream=sys.stderr, force=True)
    use_color = sys.stderr.isatty() and "NO_COLOR" not in os.environ
    for handler in logging.getLogger().handlers:
        handler.setFormatter(ColorFormatter(FORMAT, use_color))
        handler.addFilter(RedactingFilter())
    logging.getLogger("httpx").setLevel(logging.WARNING)  # per-request noise, and URLs can embed API keys
    logging.getLogger("httpcore").setLevel(logging.WARNING)

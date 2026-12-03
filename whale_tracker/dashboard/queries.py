"""Read-only data access for the dashboard. Synchronous wrappers over the async Database; no Streamlit in here."""
import asyncio
import os
import sys
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional

sys.path.insert(0, str(Path(__file__).resolve().parent.parent.parent))

from whale_tracker.core import config  # noqa: E402
from whale_tracker.core.chains import chain_tag  # noqa: E402
from whale_tracker.db import Database, as_utc  # noqa: E402
from whale_tracker.pipeline.token_meta import get_token_info  # noqa: E402

FEED_LIMIT = 50


def database_url() -> str:
    """DASHBOARD_DATABASE_URL, else whatever the backend uses (DATABASE_URL / DATABASE_PATH)."""
    return os.getenv("DASHBOARD_DATABASE_URL") or config.DATABASE_URL or config.DATABASE_PATH


def describe_target() -> str:
    """Where the dashboard reads from, without the password."""
    return Database(database_url()).describe()


def _read(call):
    """Run one read-only async call against a fresh connection (Streamlit scripts have no event loop of their own)."""
    async def go():
        db = Database(database_url())  # never db.init(): the dashboard must not create or alter anything
        try:
            return await call(db)
        finally:
            await db.dispose()
    return asyncio.run(go())


def short(address: Optional[str]) -> str:
    return "—" if not address else (f"{address[:6]}…{address[-4:]}" if len(address) > 12 else address)


def token_label(chain: str, token: Optional[str]) -> str:
    if not token:
        return "—"
    symbol, _ = get_token_info(token, chain)
    return symbol if symbol and symbol != "?" else short(token)


def when(value: Any) -> str:
    if isinstance(value, datetime):
        return as_utc(value).strftime("%Y-%m-%d %H:%M:%S")
    return str(value) if value else "—"


def load_signals(limit: int = FEED_LIMIT) -> List[Dict[str, Any]]:
    rows = _read(lambda db: db.get_recent_signals(limit))
    return [{
        "Time (UTC)": when(r["sent_at"]), "Network": chain_tag(r["chain"]), "Level": (r["level"] or "").upper(),
        "Side": r["side"], "Token": token_label(r["chain"], r["token_addr"]), "Wallet": short(r["wallet_addr"]),
        "Value ($)": r["value_usd_total"], "Price ($)": r["price_at_signal"], "Score": r["score"],
        "State": r["notify_state"],
    } for r in rows]


def load_consensus(limit: int = FEED_LIMIT) -> List[Dict[str, Any]]:
    rows = _read(lambda db: db.get_recent_consensus(limit))
    return [{
        "Time (UTC)": when(r["created_at"]), "Network": chain_tag(r["chain"]), "Strength": r["strength"],
        "Side": r["side"], "Token": token_label(r["chain"], r["token_addr"]), "Wallets": r["wallet_count"],
        "Volume ($)": r["total_usd"], "Score": r["strength_score"],
    } for r in rows]


def load_wallets() -> List[Dict[str, Any]]:
    """All wallets with their FIFO metrics. `chain` is kept as the raw slug so the page can filter on it."""
    rows = _read(lambda db: db.get_wallet_overview())
    out = []
    for r in rows:
        flags = []
        if r["computed_at"] is None:
            flags.append("no metrics yet")
        if r["is_estimated_cost"] or r["is_estimated_proceeds"]:
            flags.append("estimated")
        if r["oversold_tokens"]:
            flags.append(f"oversold x{r['oversold_tokens']}")
        out.append({
            "chain": r["chain"], "Network": chain_tag(r["chain"]), "Wallet": r["address"], "Label": r["label"] or "",
            "Status": r["status"], "Score": r["score"], "Realized PnL ($)": r["total_realized_pnl"],
            "Open cost basis ($)": r["current_cost_basis"], "Tokens held": r["tokens_held"],
            "Trades": r["trades_used"], "Data quality": ", ".join(flags) or "ok", "Updated": when(r["computed_at"]),
        })
    return out


def load_queue() -> Dict[str, Any]:
    """Backlog read straight from the database (used when the app's /metrics endpoint is not reachable)."""
    return _read(lambda db: db.get_queue_stats())

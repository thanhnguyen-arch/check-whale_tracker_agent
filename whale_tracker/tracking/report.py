"""Signal performance report: pure functions over DB rows, so they are easy to test with mock data."""
import html
from datetime import datetime, timedelta
from typing import Dict, List, Optional

from whale_tracker.core.chains import chain_tag
from whale_tracker.db import as_utc
from whale_tracker.pipeline.token_meta import get_token_info

HORIZONS = ("1h", "24h", "7d")
WIN_RATE_HORIZONS = ("1h", "24h")
TOP_N = 3


def directional_pnl(side: Optional[str], pct: Optional[float]) -> Optional[float]:
    """% gained by following the signal: long after a whale buy, short after a whale sell."""
    if pct is None:
        return None
    if side == "buy":
        return pct
    if side == "sell":
        return -pct
    return None  # deposits/withdrawals have no direction


def build_report(rows: List[Dict], now: datetime, win_threshold_pct: float) -> Dict:
    """rows: Database.get_report_rows() for the last 7 days."""
    now = as_utc(now)
    last_24h = sum(1 for r in rows if as_utc(r["sent_at"]) >= now - timedelta(hours=24))
    report = {"signals_24h": last_24h, "signals_7d": len(rows), "threshold": win_threshold_pct,
              "win_rate": {}, "top": []}

    directional = [r for r in rows if r["side"] in ("buy", "sell")]
    for h in WIN_RATE_HORIZONS:
        pnls = [directional_pnl(r["side"], r[f"pct_{h}"]) for r in directional]
        measured = [p for p in pnls if p is not None]
        wins = sum(1 for p in measured if p > win_threshold_pct)
        report["win_rate"][h] = {
            "wins": wins, "measured": len(measured), "pending": len(directional) - len(measured),
            "rate": wins / len(measured) * 100 if measured else None,
        }

    best = []
    for r in directional:
        candidates = [(directional_pnl(r["side"], r[f"pct_{h}"]), h) for h in HORIZONS]
        candidates = [(p, h) for p, h in candidates if p is not None]
        if candidates:
            pnl, horizon = max(candidates)
            best.append({**r, "pnl": pnl, "horizon": horizon})
    report["top"] = sorted(best, key=lambda x: x["pnl"], reverse=True)[:TOP_N]
    return report


def _short(addr: Optional[str]) -> str:
    return "unknown" if not addr else (f"{addr[:6]}…{addr[-4:]}" if len(addr) > 12 else addr)


def _token_label(chain: str, token: str) -> str:
    symbol, _ = get_token_info(token, chain)
    return html.escape(symbol) if symbol and symbol != "?" else _short(token)


def format_report(report: Dict) -> str:
    """Telegram HTML."""
    lines = ["📊 <b>Signal report</b>",
             f"Signals emitted: <b>{report['signals_24h']}</b> in 24h · <b>{report['signals_7d']}</b> in 7d", ""]

    lines.append(f"<b>Win rate</b> (PnL after following the signal &gt; {report['threshold']:g}%, last 7d)")
    for h, w in report["win_rate"].items():
        if w["rate"] is None:
            lines.append(f"  {h}: no measured signals yet" + (f" ({w['pending']} unmeasured)" if w["pending"] else ""))
        else:
            lines.append(f"  {h}: <b>{w['rate']:.0f}%</b> ({w['wins']}/{w['measured']} measured"
                         + (f", {w['pending']} unmeasured" if w["pending"] else "") + ")")

    lines += ["", f"🏆 <b>Top {TOP_N} signals</b> (best PnL, last 7d)"]
    if not report["top"]:
        lines.append("  No measured outcomes yet.")
    for i, t in enumerate(report["top"], 1):
        wallet = _short(t["wallet_addr"]) + (f" ({html.escape(t['wallet_label'])})" if t.get("wallet_label") else "")
        sent = as_utc(t["sent_at"]).strftime("%m-%d %H:%M UTC")
        lines.append(f"{i}. {chain_tag(t['chain'])} {_token_label(t['chain'], t['token_addr'])} {t['side']} "
                     f"<b>{t['pnl']:+.1f}%</b> @{t['horizon']} · {(t['level'] or '?').upper()} · {sent}")
        lines.append(f"    wallet <code>{wallet}</code>")
    lines += ["", "<i>PnL = long after buys, short after sells; price sampled when each horizon is reached.</i>"]
    return "\n".join(lines)

"""Whale Tracker internal dashboard (Streamlit). Run with dashboard/run_dashboard.sh. Localhost only, no login."""
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent.parent))

import streamlit as st  # noqa: E402

from whale_tracker.dashboard import queries as data  # noqa: E402
from whale_tracker.dashboard import metrics_view as mv  # noqa: E402

DEFAULT_METRICS_URL = os.getenv("DASHBOARD_METRICS_URL", "http://127.0.0.1:8000/metrics")
USD = lambda label: st.column_config.NumberColumn(label, format="$%.2f")


def load_or_explain(loader, what: str):
    """Show a readable error instead of a traceback if the database is missing, uninitialised or unreachable."""
    try:
        return loader()
    except Exception as e:
        st.error(f"Could not read {what} from `{data.describe_target()}`: {type(e).__name__}. "
                 f"Has the app been started once so its tables exist?")
        st.caption(str(e)[:300])
        return None


# ----------------------------------------------------------------------------- tab 1

def render_feed() -> None:
    st.caption(f"Newest {data.FEED_LIMIT} of each, from `{data.describe_target()}`")
    consensus = load_or_explain(data.load_consensus, "consensus alerts")
    signals = load_or_explain(data.load_signals, "signals")

    st.subheader("Consensus alerts")
    if consensus is None:
        pass
    elif not consensus:
        st.info("No consensus alerts yet.")
    else:
        st.dataframe(consensus, hide_index=True, width="stretch",
                     column_config={"Volume ($)": USD("Volume ($)"), "Score": st.column_config.NumberColumn(format="%.1f")})

    st.subheader("Signals")
    if signals is None:
        pass
    elif not signals:
        st.info("No signals yet.")
    else:
        st.dataframe(signals, hide_index=True, width="stretch",
                     column_config={"Value ($)": USD("Value ($)"), "Price ($)": st.column_config.NumberColumn(format="$%.4f"),
                                    "Score": st.column_config.NumberColumn(format="%.1f")})


# ----------------------------------------------------------------------------- tab 2

def render_wallets() -> None:
    wallets = load_or_explain(data.load_wallets, "wallets")
    if wallets is None:
        return
    if not wallets:
        st.info("No wallets are tracked yet. Add one with /add in Telegram.")
        return

    chains = sorted({w["chain"] for w in wallets})
    statuses = sorted({w["Status"] for w in wallets})
    left, right = st.columns(2)
    picked_chains = left.multiselect("Network", chains, default=chains, key="wallet_chains")
    picked_status = right.multiselect("Status", statuses, default=[s for s in statuses if s != "inactive"] or statuses,
                                      key="wallet_status")
    shown = [w for w in wallets if w["chain"] in picked_chains and w["Status"] in picked_status]

    measured = [w for w in shown if w["Realized PnL ($)"] is not None]
    a, b, c, d = st.columns(4)
    a.metric("Wallets", len(shown))
    b.metric("Realized PnL", f"${sum(w['Realized PnL ($)'] for w in measured):,.2f}")
    c.metric("Open cost basis", f"${sum(w['Open cost basis ($)'] for w in measured):,.2f}")
    d.metric("Need attention", sum(1 for w in shown if w["Data quality"] != "ok"),
             help="Wallets whose numbers are estimated, partly oversold, or not computed yet")

    st.dataframe([{k: v for k, v in w.items() if k != "chain"} for w in shown], hide_index=True, width="stretch",
                 column_config={"Realized PnL ($)": USD("Realized PnL ($)"), "Open cost basis ($)": USD("Open cost basis ($)"),
                                "Score": st.column_config.NumberColumn(format="%.1f")})
    st.caption("PnL is FIFO over the trades stored in the database. “estimated” means some cost or sale price was not "
               "observed on-chain; “oversold” means the ledger was missing earlier history for a token.")


# ----------------------------------------------------------------------------- tab 3

def render_health(metrics_url: str) -> None:
    token = os.getenv("METRICS_TOKEN", "")
    samples = None
    try:
        samples = mv.parse_metrics(mv.fetch_text(metrics_url, token))
    except mv.MetricsUnavailable as e:
        st.warning(f"Live metrics unavailable: {e}. Showing the queue as read from the database instead.")

    if samples is not None:
        queue = mv.queue_summary(samples)
        status, reason = mv.health_verdict(queue)
        {"ok": st.success, "warn": st.warning, "down": st.error}[status](f"{status.upper()}: {reason}")
    else:
        stats = load_or_explain(data.load_queue, "the queue")
        if stats is None:
            return
        queue = {"pending": stats["raw_events"].get("pending", 0), "processing": stats["raw_events"].get("processing", 0),
                 "error": stats["raw_events"].get("error", 0), "oldest_pending_age": stats["oldest_pending_age"],
                 "signals_held": stats["signals_held"], "db_up": 1, "add_jobs_inflight": 0}

    cols = st.columns(6)
    cols[0].metric("Pending", int(queue["pending"]))
    cols[1].metric("Processing", int(queue["processing"]))
    cols[2].metric("Error", int(queue["error"]))
    cols[3].metric("Oldest pending", f"{queue['oldest_pending_age']:.0f}s")
    cols[4].metric("Signals held", int(queue["signals_held"]), help="waiting in the aggregation window")
    cols[5].metric("/add jobs running", int(queue["add_jobs_inflight"]))

    if samples is None:
        return

    st.subheader("Latency")
    rows = []
    for title, name, label in (("Webhook → Telegram", "whale_event_processing_latency_seconds", "chain"),
                               ("Pipeline only", "whale_pipeline_duration_seconds", "chain"),
                               ("On-chain event → Telegram", "whale_event_to_notify_seconds", "kind")):
        for key, s in mv.histograms_by(samples, name, label).items():
            rows.append({"Measure": title, label.title(): key, "Count": int(s["count"]), "Mean (s)": s["mean"],
                         "p50 (s)": s["p50"], "p95 (s)": s["p95"]})
    if rows:
        st.dataframe(rows, hide_index=True, width="stretch",
                     column_config={c: st.column_config.NumberColumn(format="%.2f") for c in ("Mean (s)", "p50 (s)", "p95 (s)")})
    else:
        st.info("No latency samples yet: no notification has been delivered since the app started.")

    st.subheader("Throughput")
    t = lambda name, **kw: int(mv.total(samples, name, **kw))
    a, b, c, d = st.columns(4)
    a.metric("Webhooks accepted", t("whale_webhooks_received_total", result="accepted"))
    b.metric("Webhooks rejected", t("whale_webhooks_received_total", result="bad_signature")
             + t("whale_webhooks_received_total", result="unknown_chain"), help="bad signature or unknown chain")
    c.metric("Notifications sent", t("whale_notifications_total", outcome="sent"))
    d.metric("Notifications failed", t("whale_notifications_total", outcome="failed"))
    e, f, g, h = st.columns(4)
    e.metric("Signals created", t("whale_signals_created_total"))
    f.metric("Consensus LOW", t("whale_consensus_alerts_total", strength="LOW"))
    g.metric("Consensus MEDIUM", t("whale_consensus_alerts_total", strength="MEDIUM"))
    h.metric("Consensus HIGH", t("whale_consensus_alerts_total", strength="HIGH"))


# ----------------------------------------------------------------------------- page

def main() -> None:
    st.set_page_config(page_title="Whale Tracker", page_icon="🐋", layout="wide")
    st.title("🐋 Whale Tracker")

    with st.sidebar:
        st.header("Settings")
        refresh = st.selectbox("Auto-refresh", [5, 10, 30, 60, 0], index=1,
                               format_func=lambda s: "off" if s == 0 else f"every {s}s")
        metrics_url = st.text_input("Metrics URL", DEFAULT_METRICS_URL)
        st.caption("Internal tool: no login. Keep it on localhost; it can read everything in the database.")

    live = lambda fn, *a: st.fragment(run_every=refresh or None)(fn)(*a)
    feed_tab, wallets_tab, health_tab = st.tabs(["Live Feed", "Wallets", "System Health"])
    with feed_tab:
        live(render_feed)
    with wallets_tab:
        live(render_wallets)
    with health_tab:
        live(render_health, metrics_url)


main()

"""
WikiPulse — Streamlit Real-Time Dashboard
Auto-refreshes every DASHBOARD_REFRESH_SECONDS seconds.
Reads Gold Delta tables via DuckDB directly from Parquet files.
"""

import logging
import os
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import duckdb
import plotly.graph_objects as go
import streamlit as st
from dotenv import load_dotenv

load_dotenv()

logger = logging.getLogger("wikipulse.dashboard")

st.set_page_config(
    page_title="WikiPulse",
    page_icon="📡",
    layout="wide",
)

DELTA_BASE = os.getenv("DELTA_BASE_PATH", "./delta")
REFRESH_SECS = int(os.getenv("DASHBOARD_REFRESH_SECONDS", "5"))

GOLD_EPM_PATH = Path(DELTA_BASE) / "gold" / "edits_per_minute"
GOLD_TOP_PATH = Path(DELTA_BASE) / "gold" / "top_pages"
SILVER_PATH = Path(DELTA_BASE) / "silver"


def _has_parquet(path: Path) -> bool:
    """Return True if the given Delta path contains at least one Parquet file."""
    return path.exists() and any(path.rglob("*.parquet"))


def _pipeline_status(gold_path: Path) -> str:
    """Return 'Live' if the most recent Parquet file was written < 2 min ago."""
    parquets = sorted(gold_path.rglob("*.parquet"), key=lambda p: p.stat().st_mtime)
    if not parquets:
        return "No data yet"
    last_mtime = parquets[-1].stat().st_mtime
    age_seconds = time.time() - last_mtime
    return "🟢 Live" if age_seconds < 120 else "🔴 Stale"


def render_waiting():
    """Shown when Delta tables don't exist yet."""
    st.title("📡 WikiPulse — Real-Time Wikipedia Edit Analytics")
    with st.spinner(
        "Waiting for pipeline data … Start the producer and stream processor."
    ):
        st.info(
            "No Gold table data found yet.\n\n"
            "**Start the pipeline:**\n"
            "```\n"
            "# Terminal 1\npython -m producer.producer\n\n"
            "# Terminal 2\npython -m processor.stream_processor\n"
            "```\n"
            "Gold data typically appears ~2 minutes after the producer starts."
        )


def render_dashboard():
    """Main dashboard — rendered once Gold tables have data."""
    db = duckdb.connect()

    # ── Load Gold: edits per minute ──────────────────────────────────────────
    epm_df = db.execute(
        f"SELECT * FROM read_parquet('{GOLD_EPM_PATH}/**/*.parquet') "
        "ORDER BY window_start DESC LIMIT 30"
    ).df()

    # ── Load Gold: top pages ─────────────────────────────────────────────────
    five_min_ago = datetime.now(timezone.utc) - timedelta(minutes=5)
    top_df = db.execute(
        f"SELECT wiki, page_title, edit_count, total_bytes_delta "
        f"FROM read_parquet('{GOLD_TOP_PATH}/**/*.parquet') "
        f"WHERE window_start >= '{five_min_ago.isoformat()}' "
        f"ORDER BY edit_count DESC LIMIT 10"
    ).df()

    # ── Load Silver: language count ───────────────────────────────────────────
    lang_count = 0
    if _has_parquet(SILVER_PATH):
        five_min_ago_str = five_min_ago.isoformat()
        lang_count = db.execute(
            f"SELECT COUNT(DISTINCT language) AS cnt "
            f"FROM read_parquet('{SILVER_PATH}/**/*.parquet') "
            f"WHERE event_ts >= '{five_min_ago_str}'"
        ).fetchone()[0]

    db.close()

    # ── Header ────────────────────────────────────────────────────────────────
    st.title("📡 WikiPulse — Real-Time Wikipedia Edit Analytics")
    st.caption(
        f"Last refreshed: {datetime.now().strftime('%H:%M:%S')}  •  Auto-refresh every {REFRESH_SECS}s"
    )

    # ── Metric cards (4 columns) ──────────────────────────────────────────────
    col1, col2, col3, col4 = st.columns(4)

    latest = epm_df.iloc[0] if not epm_df.empty else None

    with col1:
        edits_last = int(latest["total_edits"]) if latest is not None else 0
        st.metric("Edits (last min)", f"{edits_last:,}")

    with col2:
        bot_pct = round(float(latest["bot_pct"]), 1) if latest is not None else 0.0
        st.metric("Bot %", f"{bot_pct}%")

    with col3:
        st.metric("Languages active (5 min)", lang_count)

    with col4:
        status = _pipeline_status(GOLD_EPM_PATH)
        st.metric("Pipeline status", status)

    st.divider()

    # ── Edit Velocity Chart ───────────────────────────────────────────────────
    st.subheader("Edit Velocity — last 30 minutes")

    if not epm_df.empty:
        chart_df = epm_df.sort_values("window_start")
        fig = go.Figure()
        fig.add_trace(
            go.Scatter(
                x=chart_df["window_start"],
                y=chart_df["total_edits"],
                mode="lines+markers",
                name="Total edits",
                line=dict(color="#1f77b4", width=2),
            )
        )
        fig.add_trace(
            go.Scatter(
                x=chart_df["window_start"],
                y=chart_df["bot_edits"],
                mode="lines+markers",
                name="Bot edits",
                line=dict(color="#ff7f0e", width=2, dash="dot"),
            )
        )
        fig.add_trace(
            go.Scatter(
                x=chart_df["window_start"],
                y=chart_df["human_edits"],
                mode="lines+markers",
                name="Human edits",
                line=dict(color="#2ca02c", width=2, dash="dash"),
            )
        )
        fig.update_layout(
            xaxis_title="Window start",
            yaxis_title="Edit count",
            legend=dict(orientation="h"),
            height=350,
            margin=dict(l=40, r=20, t=20, b=40),
        )
        st.plotly_chart(fig, use_container_width=True)
    else:
        st.info("No edits-per-minute data yet.")

    st.divider()

    # ── Top Pages Table ───────────────────────────────────────────────────────
    st.subheader("Top 10 Most-Edited Pages (last 5 min)")
    if not top_df.empty:
        st.dataframe(
            top_df.rename(
                columns={
                    "wiki": "Wiki",
                    "page_title": "Page",
                    "edit_count": "Edits",
                    "total_bytes_delta": "Bytes Δ",
                }
            ),
            use_container_width=True,
            hide_index=True,
        )
    else:
        st.info("No top-pages data for the last 5 minutes yet.")


# ── Main render logic ─────────────────────────────────────────────────────────
try:
    if not _has_parquet(GOLD_EPM_PATH):
        render_waiting()
    else:
        render_dashboard()
except FileNotFoundError:
    render_waiting()
except Exception as exc:
    st.error(f"Dashboard error: {exc}")
    logger.exception("Dashboard render error: %s", exc)

# ── Auto-refresh ──────────────────────────────────────────────────────────────
time.sleep(REFRESH_SECS)
st.rerun()

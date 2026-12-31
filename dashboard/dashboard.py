"""RTSED — Real-Time Stock Market Event Detection & AI Investigation Platform.

A high-performance streaming analytics dashboard for RV College of Engineering (RVCE)
Course AI372IA: Stream Processing and Analytics.
Architecture: Apache Kafka 4.0.1 + Apache Spark Structured Streaming 4.0.1 + PostgreSQL 16 +
Local LLM Severity Explanation + Streamlit Pro Fintech UI.
"""

from __future__ import annotations

import json
import subprocess
import sys
import time
import urllib.error
import urllib.request
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
from plotly.subplots import make_subplots
import psycopg2
import streamlit as st
from kafka import KafkaAdminClient, KafkaConsumer, TopicPartition

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import config
from database.db import apply_schema
from producer.status import read_status


# ==============================================================================
# GLOBAL CONSTANTS & CONFIGURATION
# ==============================================================================

DB_CONFIG = {
    "host": config.POSTGRES_HOST,
    "port": config.POSTGRES_PORT,
    "dbname": config.POSTGRES_DB,
    "user": config.POSTGRES_USER,
    "password": config.POSTGRES_PASSWORD,
}

KAFKA_BOOTSTRAP = config.KAFKA_BOOTSTRAP_SERVERS
INPUT_TOPIC = config.STOCK_DATA_TOPIC
OUTPUT_TOPIC = config.STOCK_EVENTS_TOPIC
PROJECT_ROOT = ROOT
CHECKPOINT_PATH = PROJECT_ROOT / "streaming" / "checkpoint"
CHECKPOINT_POSTGRES_PATH = PROJECT_ROOT / "streaming" / "checkpoint_postgres"
IST = ZoneInfo("Asia/Kolkata")

STOCK_NAMES = {
    "RELIANCE.NS": "Reliance Industries Ltd",
    "TCS.NS": "Tata Consultancy Services",
    "INFY.NS": "Infosys Ltd",
    "HDFCBANK.NS": "HDFC Bank Ltd",
    "ICICIBANK.NS": "ICICI Bank Ltd",
}


def get_available_stocks() -> list[str]:
    """Return all configured watchlist stocks merged with known stock metadata."""
    try:
        configured = list(config.watchlist())
    except Exception:
        configured = list(config.DEFAULT_WATCHLIST)
    return list(dict.fromkeys(configured + list(STOCK_NAMES.keys())))


# ==============================================================================
# TIMEZONE & FORMATTING HELPERS
# ==============================================================================

def to_utc_timestamp(value) -> pd.Timestamp | None:
    """Parse any naive (assumed UTC) or tz-aware value into a UTC Timestamp."""
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return None
    ts = pd.Timestamp(value)
    if pd.isna(ts):
        return None
    if ts.tzinfo is None:
        return ts.tz_localize("UTC")
    return ts.tz_convert("UTC")


def to_utc_series(series: pd.Series) -> pd.Series:
    """Convert a pandas Series of naive (assumed UTC) or aware timestamps to UTC."""
    dt = pd.to_datetime(series, errors="coerce")
    if dt.dt.tz is None:
        return dt.dt.tz_localize("UTC")
    return dt.dt.tz_convert("UTC")


def to_ist_plot_series(series: pd.Series) -> pd.Series:
    """Convert timestamps to IST clock time (tz-naive) for crisp Plotly axes."""
    return to_utc_series(series).dt.tz_convert(IST).dt.tz_localize(None)


def to_ist_label(value) -> str:
    """Format any UTC or naive timestamp as 'YYYY-MM-DD HH:MM:SS IST'."""
    ts = to_utc_timestamp(value)
    if ts is None:
        return "—"
    return ts.tz_convert(IST).strftime("%Y-%m-%d %H:%M:%S IST")


def to_ist_date_str(value) -> str:
    """Format any UTC or naive timestamp as 'DD-MM-YYYY' in IST."""
    ts = to_utc_timestamp(value)
    if ts is None:
        return "—"
    return ts.tz_convert(IST).strftime("%d-%m-%Y")


def to_ist_time_str(value) -> str:
    """Format any UTC or naive timestamp as 'HH:MM:SS' in IST."""
    ts = to_utc_timestamp(value)
    if ts is None:
        return "—"
    return ts.tz_convert(IST).strftime("%H:%M:%S")


def age_seconds(value) -> float | None:
    """Return elapsed seconds since a timestamp (UTC-normalized)."""
    ts = to_utc_timestamp(value)
    if ts is None:
        return None
    now_utc = pd.Timestamp(datetime.now(timezone.utc))
    return max(0.0, (now_utc - ts).total_seconds())


def human_age(seconds: float | None) -> str:
    """Format seconds into a concise human-readable age label."""
    if seconds is None:
        return "unknown"
    if seconds < 90:
        return f"{int(seconds)}s ago"
    if seconds < 3600:
        return f"{int(seconds // 60)}m ago"
    if seconds < 86400:
        return f"{seconds / 3600:.1f}h ago"
    return f"{int(seconds // 86400)}d ago"


def today_ist_date() -> date:
    """Return the current calendar date in Asia/Kolkata."""
    return datetime.now(IST).date()


# ==============================================================================
# STREAMLIT PAGE & STYLING
# ==============================================================================

st.set_page_config(
    page_title="RTSED | Real-Time Stock Event Detection",
    page_icon="⚡",
    layout="wide",
    initial_sidebar_state="expanded",
)

DARK_BG = "#0B0F19"
PANEL_BG = "#111827"
BORDER_COLOR = "#1F2937"
TEXT_COLOR = "#F1F5F9"
MUTED_COLOR = "#94A3B8"
ACCENT_BLUE = "#38BDF8"
ACCENT_GREEN = "#10B981"
ACCENT_RED = "#EF4444"
ACCENT_AMBER = "#F59E0B"
ACCENT_PURPLE = "#818CF8"

px.defaults.template = "plotly_dark"
px.defaults.color_discrete_sequence = [
    ACCENT_BLUE,
    ACCENT_GREEN,
    ACCENT_AMBER,
    ACCENT_PURPLE,
    ACCENT_RED,
]

st.markdown(
    """
    <style>
    @import url('https://fonts.googleapis.com/css2?family=JetBrains+Mono:wght@400;500;600;700&family=Plus+Jakarta+Sans:wght@400;500;600;700;800&display=swap');

    :root {
        --bg-main: #0B0F19;
        --bg-panel: #111827;
        --bg-card: rgba(17, 24, 39, 0.78);
        --border-color: rgba(75, 85, 99, 0.42);
        --text-primary: #F8FAFC;
        --text-muted: #94A3B8;
        --accent-cyan: #38BDF8;
        --accent-emerald: #10B981;
        --accent-rose: #EF4444;
        --accent-amber: #F59E0B;
        --accent-indigo: #6366F1;
    }

    .stApp {
        background: radial-gradient(circle at 12% 8%, rgba(30, 58, 138, 0.18) 0%, transparent 42%),
                    radial-gradient(circle at 88% 88%, rgba(16, 185, 129, 0.09) 0%, transparent 45%),
                    #0B0F19;
        color: var(--text-primary);
        font-family: 'Plus Jakarta Sans', system-ui, sans-serif;
    }

    .block-container {
        max-width: 1680px;
        padding-top: 1.15rem;
        padding-bottom: 3.5rem;
    }

    [data-testid="stHeader"] {
        background: rgba(11, 15, 25, 0.85);
        backdrop-filter: blur(12px);
    }

    [data-testid="stSidebar"] {
        background: #0D1322 !important;
        border-right: 1px solid var(--border-color);
    }
    [data-testid="stSidebar"] * {
        color: #E2E8F0 !important;
    }

    /* Hero Banner */
    .rvce-banner {
        background: linear-gradient(135deg, rgba(15, 23, 42, 0.96) 0%, rgba(30, 41, 59, 0.86) 58%, rgba(15, 23, 42, 0.96) 100%);
        border: 1px solid rgba(56, 189, 248, 0.32);
        border-radius: 18px;
        padding: 1.45rem 2rem;
        margin-bottom: 1.25rem;
        box-shadow: 0 12px 32px -6px rgba(0, 0, 0, 0.65), 0 0 28px -8px rgba(56, 189, 248, 0.16);
        position: relative;
        overflow: hidden;
    }
    .rvce-banner::before {
        content: "";
        position: absolute;
        top: 0; left: 0; right: 0; height: 3px;
        background: linear-gradient(90deg, #38BDF8, #6366F1, #10B981, #F59E0B);
    }
    .rvce-topline {
        display: flex;
        justify-content: space-between;
        align-items: center;
        margin-bottom: 0.4rem;
        flex-wrap: wrap;
        gap: 0.5rem;
    }
    .rvce-tag {
        font-family: 'JetBrains Mono', monospace;
        font-size: 0.72rem;
        font-weight: 700;
        letter-spacing: 0.12em;
        text-transform: uppercase;
        color: #38BDF8;
        background: rgba(56, 189, 248, 0.12);
        padding: 0.25rem 0.65rem;
        border-radius: 6px;
        border: 1px solid rgba(56, 189, 248, 0.25);
    }
    .rvce-live-chip {
        display: inline-flex;
        align-items: center;
        gap: 0.45rem;
        font-family: 'JetBrains Mono', monospace;
        font-size: 0.74rem;
        font-weight: 600;
        color: #10B981;
        background: rgba(16, 185, 129, 0.12);
        padding: 0.25rem 0.75rem;
        border-radius: 9999px;
        border: 1px solid rgba(16, 185, 129, 0.3);
    }
    .rvce-warn-chip {
        display: inline-flex;
        align-items: center;
        gap: 0.45rem;
        font-family: 'JetBrains Mono', monospace;
        font-size: 0.74rem;
        font-weight: 600;
        color: #FBBF24;
        background: rgba(245, 158, 11, 0.14);
        padding: 0.25rem 0.75rem;
        border-radius: 9999px;
        border: 1px solid rgba(245, 158, 11, 0.35);
    }
    .pulsing-dot {
        width: 8px;
        height: 8px;
        border-radius: 50%;
        background-color: #10B981;
        box-shadow: 0 0 10px #10B981;
        animation: pulse 1.8s infinite;
    }
    .amber-dot {
        width: 8px;
        height: 8px;
        border-radius: 50%;
        background-color: #F59E0B;
        box-shadow: 0 0 10px #F59E0B;
    }
    @keyframes pulse {
        0% { transform: scale(0.95); box-shadow: 0 0 0 0 rgba(16, 185, 129, 0.7); }
        70% { transform: scale(1.1); box-shadow: 0 0 0 8px rgba(16, 185, 129, 0); }
        100% { transform: scale(0.95); box-shadow: 0 0 0 0 rgba(16, 185, 129, 0); }
    }
    .rvce-title {
        font-size: clamp(1.5rem, 2.6vw, 2.2rem);
        font-weight: 800;
        color: #FFFFFF;
        letter-spacing: -0.03em;
        line-height: 1.15;
        margin: 0.3rem 0 0.45rem;
    }
    .rvce-desc {
        color: #CBD5E1;
        font-size: 0.92rem;
        max-width: 1180px;
        line-height: 1.5;
    }

    /* Ticker Cards */
    .ticker-card {
        background: rgba(17, 24, 39, 0.88);
        border: 1px solid rgba(75, 85, 99, 0.42);
        border-radius: 13px;
        padding: 0.85rem 1.05rem;
        margin-bottom: 0.5rem;
        transition: all 0.2s ease;
        box-shadow: 0 4px 12px rgba(0,0,0,0.25);
    }
    .ticker-card:hover {
        border-color: rgba(56, 189, 248, 0.55);
        transform: translateY(-2px);
    }
    .ticker-symbol {
        font-weight: 700;
        font-size: 0.92rem;
        color: #FFFFFF;
        display: flex;
        justify-content: space-between;
        align-items: center;
    }
    .ticker-price {
        font-family: 'JetBrains Mono', monospace;
        font-size: 1.32rem;
        font-weight: 700;
        color: #F8FAFC;
        margin: 0.22rem 0 0.12rem;
    }
    .ticker-delta {
        font-family: 'JetBrains Mono', monospace;
        font-size: 0.78rem;
        font-weight: 600;
    }
    .ticker-ts {
        font-family: 'JetBrains Mono', monospace;
        font-size: 0.67rem;
        color: #64748B;
        margin-top: 0.2rem;
    }
    .delta-up { color: #10B981; }
    .delta-down { color: #EF4444; }
    .delta-neutral { color: #94A3B8; }

    /* KPI Metrics */
    [data-testid="stMetric"] {
        background: rgba(17, 24, 39, 0.86) !important;
        border: 1px solid rgba(75, 85, 99, 0.4) !important;
        border-radius: 14px !important;
        padding: 0.95rem 1.15rem !important;
        box-shadow: 0 4px 14px rgba(0, 0, 0, 0.25) !important;
    }
    [data-testid="stMetricLabel"] {
        color: #94A3B8 !important;
        font-size: 0.78rem !important;
        font-weight: 600 !important;
        text-transform: uppercase !important;
        letter-spacing: 0.05em !important;
    }
    [data-testid="stMetricValue"] {
        color: #FFFFFF !important;
        font-family: 'JetBrains Mono', monospace !important;
        font-size: 1.65rem !important;
        font-weight: 700 !important;
    }

    /* Tabs */
    [data-testid="stTabs"] [data-baseweb="tab-list"] {
        gap: 0.35rem;
        background: rgba(15, 23, 42, 0.65);
        padding: 0.35rem;
        border-radius: 12px;
        border: 1px solid rgba(75, 85, 99, 0.32);
        margin-bottom: 1.15rem;
        flex-wrap: wrap;
    }
    [data-testid="stTabs"] button[data-baseweb="tab"] {
        color: #94A3B8 !important;
        font-weight: 600 !important;
        padding: 0.58rem 1.05rem !important;
        border-radius: 8px !important;
        border: none !important;
        transition: all 0.2s ease !important;
    }
    [data-testid="stTabs"] button[aria-selected="true"] {
        color: #FFFFFF !important;
        background: linear-gradient(135deg, rgba(56, 189, 248, 0.22) 0%, rgba(99, 102, 241, 0.22) 100%) !important;
        border: 1px solid rgba(56, 189, 248, 0.45) !important;
        box-shadow: 0 2px 8px rgba(0, 0, 0, 0.3) !important;
    }

    /* Cards & Badges */
    .glass-card {
        background: rgba(17, 24, 39, 0.78);
        border: 1px solid rgba(75, 85, 99, 0.4);
        border-radius: 14px;
        padding: 1.05rem 1.25rem;
        margin-bottom: 0.85rem;
        backdrop-filter: blur(8px);
        box-shadow: 0 4px 14px rgba(0,0,0,0.22);
    }
    .glass-card-header {
        font-size: 0.94rem;
        font-weight: 700;
        color: #F8FAFC;
        display: flex;
        justify-content: space-between;
        align-items: center;
        gap: 0.4rem;
        margin-bottom: 0.35rem;
    }
    .status-badge {
        font-family: 'JetBrains Mono', monospace;
        font-size: 0.68rem;
        font-weight: 700;
        padding: 0.18rem 0.5rem;
        border-radius: 5px;
        text-transform: uppercase;
        white-space: nowrap;
    }
    .badge-ok { background: rgba(16, 185, 129, 0.18); color: #34D399; border: 1px solid rgba(16, 185, 129, 0.4); }
    .badge-warn { background: rgba(245, 158, 11, 0.18); color: #FBBF24; border: 1px solid rgba(245, 158, 11, 0.4); }
    .badge-err { background: rgba(239, 68, 68, 0.18); color: #F87171; border: 1px solid rgba(239, 68, 68, 0.4); }
    .badge-info { background: rgba(56, 189, 248, 0.18); color: #38BDF8; border: 1px solid rgba(56, 189, 248, 0.4); }

    /* Mini OHLC Strip */
    .ohlc-strip {
        display: grid;
        grid-template-columns: repeat(auto-fit, minmax(120px, 1fr));
        gap: 0.6rem;
        background: rgba(15, 23, 42, 0.72);
        border: 1px solid rgba(75, 85, 99, 0.36);
        border-radius: 12px;
        padding: 0.65rem 1rem;
        margin-bottom: 0.65rem;
    }
    .ohlc-item-label {
        font-size: 0.68rem;
        text-transform: uppercase;
        letter-spacing: 0.06em;
        color: #94A3B8;
        font-weight: 600;
    }
    .ohlc-item-val {
        font-family: 'JetBrains Mono', monospace;
        font-size: 0.96rem;
        font-weight: 700;
        color: #F8FAFC;
    }

    /* Alert Banner */
    .alert-banner {
        background: linear-gradient(90deg, rgba(239, 68, 68, 0.16) 0%, rgba(15, 23, 42, 0.65) 100%);
        border-left: 4px solid #EF4444;
        border-radius: 10px;
        padding: 0.85rem 1.25rem;
        margin-bottom: 1rem;
        display: flex;
        align-items: center;
        gap: 0.9rem;
        flex-wrap: wrap;
    }
    .alert-banner-surge {
        background: linear-gradient(90deg, rgba(56, 189, 248, 0.16) 0%, rgba(15, 23, 42, 0.65) 100%);
        border-left: 4px solid #38BDF8;
        border-radius: 10px;
        padding: 0.85rem 1.25rem;
        margin-bottom: 1rem;
        display: flex;
        align-items: center;
        gap: 0.9rem;
        flex-wrap: wrap;
    }

    /* Architecture Flow Nodes */
    .pipe-flow {
        display: flex;
        align-items: stretch;
        justify-content: space-between;
        gap: 0.55rem;
        flex-wrap: wrap;
        margin: 0.8rem 0 1.2rem;
    }
    .pipe-node {
        flex: 1 1 155px;
        background: linear-gradient(160deg, rgba(17, 24, 39, 0.92), rgba(30, 41, 59, 0.72));
        border: 1px solid rgba(56, 189, 248, 0.32);
        border-radius: 12px;
        padding: 0.85rem 0.9rem;
        text-align: center;
    }
    .pipe-node-title {
        font-size: 0.72rem;
        font-family: 'JetBrains Mono', monospace;
        color: #38BDF8;
        font-weight: 700;
        text-transform: uppercase;
        letter-spacing: 0.06em;
    }
    .pipe-node-main {
        font-size: 0.92rem;
        font-weight: 700;
        color: #FFFFFF;
        margin: 0.25rem 0;
    }
    .pipe-node-sub {
        font-size: 0.74rem;
        color: #94A3B8;
        line-height: 1.35;
    }

    [data-testid="stDataFrame"] {
        border: 1px solid rgba(75, 85, 99, 0.4) !important;
        border-radius: 12px !important;
        overflow: hidden !important;
    }

    .viva-box {
        background: rgba(30, 41, 59, 0.6);
        border: 1px solid rgba(148, 163, 184, 0.22);
        border-radius: 12px;
        padding: 1rem 1.25rem;
        margin-bottom: 0.75rem;
    }
    .viva-q {
        color: #38BDF8;
        font-weight: 700;
        font-size: 0.94rem;
        margin-bottom: 0.32rem;
    }
    .viva-a {
        color: #E2E8F0;
        font-size: 0.89rem;
        line-height: 1.55;
    }
    </style>
    """,
    unsafe_allow_html=True,
)


# ==============================================================================
# DATABASE LOADERS & HELPERS
# ==============================================================================

def db_connect():
    """Establish connection to PostgreSQL."""
    return psycopg2.connect(**DB_CONFIG, connect_timeout=5)


@st.cache_data(ttl=3)
def load_events() -> pd.DataFrame:
    """Load detected events from stock_events ordered newest window first."""
    try:
        conn = db_connect()
        cur = conn.cursor()
        cur.execute(
            """
            SELECT
                id,
                symbol,
                event_type,
                event_start,
                event_end,
                avg_close,
                total_volume,
                avg_price_change_pct,
                record_count,
                created_at
            FROM stock_events
            ORDER BY event_start DESC, id DESC
            """
        )
        rows = cur.fetchall()
        columns = [desc[0] for desc in cur.description]
        cur.close()
        conn.close()
        return pd.DataFrame(rows, columns=columns)
    except Exception:
        return pd.DataFrame()


@st.cache_data(ttl=3)
def db_status() -> tuple[bool, int, int, datetime | None, datetime | None, str]:
    """Return DB health, total events, today's IST events, latest event_start, latest created_at."""
    try:
        conn = db_connect()
        cur = conn.cursor()
        today_utc_start = (
            datetime.now(IST)
            .replace(hour=0, minute=0, second=0, microsecond=0)
            .astimezone(timezone.utc)
            .replace(tzinfo=None)
        )
        cur.execute("SELECT COUNT(*), MAX(event_start), MAX(created_at) FROM stock_events;")
        count, latest_ev_start, latest_created = cur.fetchone()
        cur.execute(
            "SELECT COUNT(*) FROM stock_events WHERE event_start >= %s;",
            (today_utc_start,),
        )
        today_count = cur.fetchone()[0]
        cur.close()
        conn.close()
        return True, int(count or 0), int(today_count or 0), latest_ev_start, latest_created, "PostgreSQL connection healthy"
    except Exception as e:
        return False, 0, 0, None, None, str(e)


@st.cache_data(ttl=3)
def load_investigations() -> pd.DataFrame:
    """Load AI investigations from ai_investigations table."""
    try:
        conn = db_connect()
        cur = conn.cursor()
        cur.execute(
            """
            SELECT
                investigation_id,
                event_id,
                symbol,
                event_type,
                event_start,
                event_end,
                severity,
                investigation_summary,
                evidence,
                price_change_percent,
                volume_ratio,
                previous_event_count,
                confidence,
                investigation_status,
                error_message,
                created_at,
                updated_at
            FROM ai_investigations
            ORDER BY investigation_id DESC
            """
        )
        rows = cur.fetchall()
        columns = [desc[0] for desc in cur.description]
        cur.close()
        conn.close()
        return pd.DataFrame(rows, columns=columns)
    except Exception:
        return pd.DataFrame()


@st.cache_data(ttl=3)
def load_pipeline_status_row() -> dict | None:
    """Load the latest pipeline operating mode and fetch metadata."""
    try:
        conn = db_connect()
        cur = conn.cursor()
        cur.execute(
            """
            SELECT operating_mode, provider, last_successful_fetch,
                   latest_candle_timestamp, watchlist_count,
                   last_published_count, last_error, updated_at
            FROM pipeline_status
            WHERE id = 1
            """
        )
        row = cur.fetchone()
        cur.close()
        conn.close()
        if not row:
            return None
        columns = [
            "operating_mode",
            "provider",
            "last_successful_fetch",
            "latest_candle_timestamp",
            "watchlist_count",
            "last_published_count",
            "last_error",
            "updated_at",
        ]
        return dict(zip(columns, row))
    except Exception:
        return None


@st.cache_data(ttl=3)
def load_latest_candle() -> tuple | None:
    """Load the single most recent candle across all stocks."""
    try:
        conn = db_connect()
        cur = conn.cursor()
        cur.execute(
            """
            SELECT symbol, ts, close, volume, source_mode
            FROM stock_candles
            ORDER BY ts DESC
            LIMIT 1
            """
        )
        row = cur.fetchone()
        cur.close()
        conn.close()
        return row
    except Exception:
        return None


@st.cache_data(ttl=5)
def load_available_candle_dates() -> list[date]:
    """Return distinct IST dates available in stock_candles (newest first)."""
    try:
        conn = db_connect()
        cur = conn.cursor()
        cur.execute(
            """
            SELECT DISTINCT DATE(ts AT TIME ZONE 'Asia/Kolkata') AS ist_date
            FROM stock_candles
            ORDER BY ist_date DESC
            """
        )
        dates = [row[0] for row in cur.fetchall() if row[0] is not None]
        cur.close()
        conn.close()
        return dates
    except Exception:
        return []


@st.cache_data(ttl=3)
def load_candles(symbol: str | None = None, limit: int = 300) -> pd.DataFrame:
    """Load most recent `limit` OHLCV candles, returned in ascending chronological order."""
    try:
        conn = db_connect()
        cur = conn.cursor()
        if symbol and symbol != "ALL":
            cur.execute(
                """
                SELECT symbol, ts, open, high, low, close, volume, source_mode
                FROM stock_candles
                WHERE symbol = %s
                ORDER BY ts DESC
                LIMIT %s
                """,
                (symbol, limit),
            )
        else:
            cur.execute(
                """
                SELECT symbol, ts, open, high, low, close, volume, source_mode
                FROM stock_candles
                ORDER BY ts DESC
                LIMIT %s
                """,
                (limit,),
            )
        rows = cur.fetchall()
        cols = [d[0] for d in cur.description]
        cur.close()
        conn.close()
        df = pd.DataFrame(rows, columns=cols)
        if not df.empty:
            df = df.sort_values("ts").reset_index(drop=True)
        return df
    except Exception:
        return pd.DataFrame()


@st.cache_data(ttl=3)
def load_candles_for_date(target_date: date, symbol: str | None = None, limit: int = 1000) -> pd.DataFrame:
    """Load OHLCV candles belonging to a specific IST calendar date."""
    try:
        start_ist = datetime(target_date.year, target_date.month, target_date.day, 0, 0, 0, tzinfo=IST)
        end_ist = start_ist + timedelta(days=1)
        start_utc = start_ist.astimezone(timezone.utc)
        end_utc = end_ist.astimezone(timezone.utc)
        conn = db_connect()
        cur = conn.cursor()
        if symbol and symbol != "ALL":
            cur.execute(
                """
                SELECT symbol, ts, open, high, low, close, volume, source_mode
                FROM stock_candles
                WHERE symbol = %s AND ts >= %s AND ts < %s
                ORDER BY ts ASC
                LIMIT %s
                """,
                (symbol, start_utc, end_utc, limit),
            )
        else:
            cur.execute(
                """
                SELECT symbol, ts, open, high, low, close, volume, source_mode
                FROM stock_candles
                WHERE ts >= %s AND ts < %s
                ORDER BY ts ASC
                LIMIT %s
                """,
                (start_utc, end_utc, limit),
            )
        rows = cur.fetchall()
        cols = [d[0] for d in cur.description]
        cur.close()
        conn.close()
        return pd.DataFrame(rows, columns=cols)
    except Exception:
        return pd.DataFrame()


@st.cache_data(ttl=3)
def load_candles_today(symbol: str | None = None, limit: int = 500) -> pd.DataFrame:
    """Load only TODAY's (IST) OHLCV candles from stock_candles."""
    return load_candles_for_date(today_ist_date(), symbol=symbol, limit=limit)


@st.cache_data(ttl=3)
def load_watchlist_summary() -> pd.DataFrame:
    """Fetch latest price, previous close, and 1-minute delta for each stock."""
    try:
        conn = db_connect()
        cur = conn.cursor()
        cur.execute(
            """
            WITH ordered AS (
                SELECT symbol, ts, open, high, low, close, volume, source_mode,
                       LAG(close) OVER (PARTITION BY symbol ORDER BY ts ASC) AS prev_close
                FROM stock_candles
            ),
            ranked AS (
                SELECT *, ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY ts DESC) AS rn
                FROM ordered
            )
            SELECT symbol, ts, open, high, low, close, volume, source_mode, prev_close,
                   CASE WHEN prev_close IS NOT NULL AND prev_close > 0
                        THEN ((close - prev_close) / prev_close) * 100
                        ELSE 0 END AS pct_change
            FROM ranked WHERE rn = 1
            ORDER BY symbol
            """
        )
        rows = cur.fetchall()
        cols = [d[0] for d in cur.description]
        cur.close()
        conn.close()
        return pd.DataFrame(rows, columns=cols)
    except Exception:
        return pd.DataFrame()


# ==============================================================================
# KAFKA, SPARK CHECKPOINT & PROCESS INTROSPECTION
# ==============================================================================

def _highest_numeric_file(directory: Path) -> Path | None:
    """Return the highest-numbered batch file in a Spark checkpoint subdir (ignoring .crc)."""
    if not directory.exists():
        return None
    numeric_files = []
    for item in directory.iterdir():
        if item.is_file() and item.name.isdigit():
            numeric_files.append((int(item.name), item))
    if not numeric_files:
        return None
    numeric_files.sort(key=lambda pair: pair[0], reverse=True)
    return numeric_files[0][1]


def inspect_checkpoint(path: Path) -> dict:
    """Inspect a Spark Structured Streaming checkpoint directory including batch offsets."""
    exists = path.exists()
    if not exists:
        return {
            "exists": False,
            "path": str(path),
            "offsets": False,
            "commits": False,
            "sources": False,
            "state": False,
            "modified": None,
            "modified_dt": None,
            "file_count": 0,
            "latest_offset_batch": None,
            "latest_commit_batch": None,
            "watermark_ist": None,
            "topic_offsets": {},
        }

    files_only = [f for f in path.rglob("*") if f.is_file()]
    latest_off = _highest_numeric_file(path / "offsets")
    latest_com = _highest_numeric_file(path / "commits")

    watermark_ist = None
    topic_offsets: dict = {}
    if latest_off is not None:
        try:
            lines = [ln.strip() for ln in latest_off.read_text(encoding="utf-8", errors="ignore").splitlines() if ln.strip()]
            if len(lines) >= 2:
                meta = json.loads(lines[1])
                wm_ms = meta.get("batchWatermarkMs")
                if wm_ms and wm_ms > 0:
                    watermark_ist = to_ist_label(datetime.fromtimestamp(wm_ms / 1000.0, tz=timezone.utc))
            if len(lines) >= 3:
                topic_offsets = json.loads(lines[2])
        except Exception:
            pass

    mod_dt = datetime.fromtimestamp(path.stat().st_mtime, tz=timezone.utc)
    if latest_off is not None:
        off_mod_dt = datetime.fromtimestamp(latest_off.stat().st_mtime, tz=timezone.utc)
        if off_mod_dt > mod_dt:
            mod_dt = off_mod_dt

    return {
        "exists": True,
        "path": str(path),
        "offsets": (path / "offsets").exists(),
        "commits": (path / "commits").exists(),
        "sources": (path / "sources").exists(),
        "state": (path / "state").exists(),
        "modified": mod_dt.astimezone(IST).strftime("%Y-%m-%d %H:%M:%S IST"),
        "modified_dt": mod_dt,
        "file_count": len(files_only),
        "latest_offset_batch": int(latest_off.name) if latest_off else None,
        "latest_commit_batch": int(latest_com.name) if latest_com else None,
        "watermark_ist": watermark_ist,
        "topic_offsets": topic_offsets,
    }


@st.cache_data(ttl=5)
def detect_spark_process() -> bool:
    """Detect whether a local Spark streaming JVM/Python process is actively running."""
    try:
        cmd = [
            "powershell",
            "-NoProfile",
            "-Command",
            "(Get-CimInstance Win32_Process | Where-Object { "
            "($_.Name -eq 'java.exe' -and $_.CommandLine -match 'spark|RTSED|SparkSubmit') -or "
            "($_.Name -eq 'python.exe' -and $_.CommandLine -match 'spark_stream\\.py') "
            "}).Count",
        ]
        res = subprocess.run(cmd, capture_output=True, text=True, timeout=4)
        out = (res.stdout or "").strip()
        return out.isdigit() and int(out) > 0
    except Exception:
        return False


@st.cache_data(ttl=10)
def kafka_status() -> tuple[bool, list[str], str]:
    """Test connection to the Kafka broker and list topics."""
    try:
        admin = KafkaAdminClient(
            bootstrap_servers=KAFKA_BOOTSTRAP,
            client_id="rtsed-dashboard-admin",
            request_timeout_ms=2500,
        )
        topics = admin.list_topics()
        admin.close()
        return True, topics, f"Kafka broker reachable ({KAFKA_BOOTSTRAP})"
    except Exception as e:
        return False, [], str(e)


@st.cache_data(ttl=10)
def topic_partition_info(topic: str, committed_offsets: dict | None = None) -> pd.DataFrame:
    """Query low/high watermark offsets per partition plus optional Spark checkpoint lag."""
    try:
        consumer = KafkaConsumer(
            bootstrap_servers=KAFKA_BOOTSTRAP,
            enable_auto_commit=False,
            consumer_timeout_ms=1000,
            request_timeout_ms=2500,
        )
        partitions = sorted(consumer.partitions_for_topic(topic) or [])
        result = []
        if partitions:
            tps = [TopicPartition(topic, p) for p in partitions]
            beginning = consumer.beginning_offsets(tps)
            end = consumer.end_offsets(tps)
            topic_cp = (committed_offsets or {}).get(topic, {})
            for p in partitions:
                tp = TopicPartition(topic, p)
                earliest = beginning.get(tp, 0)
                latest = end.get(tp, 0)
                row = {
                    "Partition": p,
                    "Earliest Offset": earliest,
                    "Latest Offset": latest,
                    "Retained Records": max(0, latest - earliest),
                }
                if committed_offsets is not None:
                    cp_val = topic_cp.get(str(p))
                    row["Spark Checkpointed"] = cp_val if cp_val is not None else "—"
                    if isinstance(cp_val, int):
                        effective_pos = max(cp_val, earliest)
                        row["Pending / Lag"] = max(0, latest - effective_pos)
                    else:
                        row["Pending / Lag"] = "—"
                result.append(row)
        consumer.close()
        return pd.DataFrame(result)
    except Exception:
        return pd.DataFrame()


@st.cache_data(ttl=15)
def kafka_consumer_groups() -> tuple[list[str], str]:
    """List consumer groups registered with the Kafka broker via docker exec."""
    try:
        cmd = [
            "docker",
            "exec",
            "rtsed-kafka",
            "/opt/kafka/bin/kafka-consumer-groups.sh",
            "--bootstrap-server",
            "localhost:9092",
            "--list",
        ]
        result = subprocess.run(cmd, capture_output=True, text=True, timeout=4)
        groups = [
            x.strip()
            for x in result.stdout.splitlines()
            if x.strip() and not x.lower().startswith("error")
        ]
        return groups, result.stderr.strip()
    except Exception as e:
        return [], str(e)


@st.cache_data(ttl=10)
def check_ollama() -> tuple[bool, list[str], str]:
    """Test local Ollama availability."""
    try:
        req = urllib.request.Request(
            f"{config.OLLAMA_BASE_URL}/api/tags",
            headers={"User-Agent": "RTSED-Dashboard"},
        )
        with urllib.request.urlopen(req, timeout=1.5) as res:
            data = json.loads(res.read().decode("utf-8"))
            models = [m.get("name") for m in data.get("models", [])]
            return True, models, f"Ollama online at {config.OLLAMA_BASE_URL}"
    except Exception:
        return False, [], "Ollama offline or unreachable"


def component_card(title: str, state: str, detail: str, extra: str = ""):
    """Render a glassmorphic service status card. state in ('ok', 'warn', 'err')."""
    cls_map = {"ok": "badge-ok", "warn": "badge-warn", "err": "badge-err"}
    lbl_map = {"ok": "OPERATIONAL", "warn": "STANDBY", "err": "OFFLINE"}
    state_class = cls_map.get(state, "badge-info")
    state_label = lbl_map.get(state, state.upper())
    st.markdown(
        f"""
        <div class="glass-card">
            <div class="glass-card-header">
                <span><b>{title}</b></span>
                <span class="status-badge {state_class}">{state_label}</span>
            </div>
            <div style="font-size:0.82rem; color:#94A3B8; margin-top:0.18rem;">{detail}</div>
            {f'<div style="font-size:0.74rem; color:#38BDF8; margin-top:0.32rem; font-family:monospace;">{extra}</div>' if extra else ''}
        </div>
        """,
        unsafe_allow_html=True,
    )


# ==============================================================================
# CHART & EVENT ALIGNMENT HELPERS
# ==============================================================================

def enrich_candles_indicators(df: pd.DataFrame) -> pd.DataFrame:
    """Add EMA-5, EMA-15, SMA-20, intraday VWAP, and 20-period volume baseline."""
    c = df.copy()
    c["ts_utc"] = to_utc_series(c["ts"])
    c = c.sort_values("ts_utc").reset_index(drop=True)
    c["ts_ist_plot"] = to_ist_plot_series(c["ts_utc"])
    c["ts_cat"] = c["ts_utc"].dt.tz_convert(IST).dt.strftime("%d-%m %H:%M")
    c["ema_5"] = c["close"].ewm(span=5, adjust=False).mean()
    c["ema_15"] = c["close"].ewm(span=15, adjust=False).mean()
    c["sma_20"] = c["close"].rolling(20, min_periods=1).mean()
    c["vol_baseline"] = c["volume"].rolling(20, min_periods=1).mean()
    typical_price = (c["high"] + c["low"] + c["close"]) / 3.0
    cum_vol = c["volume"].cumsum()
    c["vwap"] = (typical_price * c["volume"]).cumsum() / cum_vol.replace(0, pd.NA)
    c["vwap"] = c["vwap"].fillna(c["close"])
    c["pct_move"] = ((c["close"] - c["open"]) / c["open"].replace(0, pd.NA)) * 100.0
    return c


def filter_events_for_candles(events_df: pd.DataFrame, symbol: str, candles_df: pd.DataFrame) -> pd.DataFrame:
    """Return events strictly matching the symbol and visible candle time window."""
    if events_df.empty or candles_df.empty:
        return pd.DataFrame()
    sym = events_df[events_df["symbol"] == symbol].copy()
    if sym.empty:
        return pd.DataFrame()
    sym["ev_utc"] = to_utc_series(sym["event_start"])
    min_t = candles_df["ts_utc"].min() - timedelta(minutes=1)
    max_t = candles_df["ts_utc"].max() + timedelta(minutes=1)
    sym = sym[(sym["ev_utc"] >= min_t) & (sym["ev_utc"] <= max_t)].copy()
    if not sym.empty:
        sym["ev_ist_plot"] = to_ist_plot_series(sym["ev_utc"])
        sym["ev_cat"] = sym["ev_utc"].dt.tz_convert(IST).dt.strftime("%d-%m %H:%M")
    return sym


def build_candlestick_figure(
    candles_df: pd.DataFrame,
    sym_events: pd.DataFrame,
    use_category_axis: bool = False,
    show_ema: bool = True,
    show_sma: bool = False,
    show_vwap: bool = True,
    height: int = 520,
) -> go.Figure:
    """Build a crisp dual-pane candlestick + volume + Spark anomaly figure."""
    x_col = "ts_cat" if use_category_axis else "ts_ist_plot"
    ev_x_col = "ev_cat" if use_category_axis else "ev_ist_plot"

    fig = make_subplots(
        rows=2,
        cols=1,
        shared_xaxes=True,
        vertical_spacing=0.045,
        row_heights=[0.70, 0.30],
    )

    hover_text = [
        (
            f"<b>{r.symbol}</b><br>"
            f"Time (IST): {r.ts_utc.tz_convert(IST).strftime('%d-%m-%Y %H:%M')}<br>"
            f"Open: ₹{r.open:,.2f}<br>"
            f"High: ₹{r.high:,.2f}<br>"
            f"Low: ₹{r.low:,.2f}<br>"
            f"Close: ₹{r.close:,.2f} ({r.pct_move:+.3f}%)<br>"
            f"Volume: {int(r.volume):,}"
        )
        for r in candles_df.itertuples()
    ]

    fig.add_trace(
        go.Candlestick(
            x=candles_df[x_col],
            open=candles_df["open"],
            high=candles_df["high"],
            low=candles_df["low"],
            close=candles_df["close"],
            name="OHLCV (1m)",
            increasing_line_color=ACCENT_GREEN,
            decreasing_line_color=ACCENT_RED,
            increasing_fillcolor=ACCENT_GREEN,
            decreasing_fillcolor=ACCENT_RED,
            text=hover_text,
            hoverinfo="text",
        ),
        row=1,
        col=1,
    )

    if show_ema:
        fig.add_trace(
            go.Scatter(
                x=candles_df[x_col],
                y=candles_df["ema_5"],
                name="EMA-5",
                line=dict(color=ACCENT_BLUE, width=1.5),
            ),
            row=1,
            col=1,
        )
        fig.add_trace(
            go.Scatter(
                x=candles_df[x_col],
                y=candles_df["ema_15"],
                name="EMA-15",
                line=dict(color=ACCENT_AMBER, width=1.5),
            ),
            row=1,
            col=1,
        )

    if show_sma:
        fig.add_trace(
            go.Scatter(
                x=candles_df[x_col],
                y=candles_df["sma_20"],
                name="SMA-20",
                line=dict(color=ACCENT_PURPLE, width=1.5),
            ),
            row=1,
            col=1,
        )

    if show_vwap:
        fig.add_trace(
            go.Scatter(
                x=candles_df[x_col],
                y=candles_df["vwap"],
                name="VWAP",
                line=dict(color="#E879F9", width=1.35, dash="dot"),
            ),
            row=1,
            col=1,
        )

    # Volume bars colored bullish/bearish
    vol_colors = [
        "rgba(16, 185, 129, 0.72)" if c >= o else "rgba(239, 68, 68, 0.72)"
        for o, c in zip(candles_df["open"], candles_df["close"])
    ]
    fig.add_trace(
        go.Bar(
            x=candles_df[x_col],
            y=candles_df["volume"],
            name="Volume",
            marker_color=vol_colors,
            hovertemplate="Volume: %{y:,}<extra></extra>",
        ),
        row=2,
        col=1,
    )

    fig.add_trace(
        go.Scatter(
            x=candles_df[x_col],
            y=candles_df["vol_baseline"],
            name="20-Vol Avg",
            line=dict(color=ACCENT_AMBER, width=1.3, dash="dot"),
        ),
        row=2,
        col=1,
    )

    # Horizontal threshold line for Volume Surge (3,000)
    fig.add_hline(
        y=config.VOLUME_SURGE_THRESHOLD,
        line_width=1.4,
        line_dash="dash",
        line_color=ACCENT_BLUE,
        annotation_text=f"Surge Threshold ({config.VOLUME_SURGE_THRESHOLD:,})",
        annotation_position="top left",
        annotation_font=dict(color=ACCENT_BLUE, size=10),
        row=2,
        col=1,
    )

    # Overlay Spark detections scoped to visible candles
    if not sym_events.empty:
        spikes = sym_events[sym_events["event_type"] == "PRICE_SPIKE"]
        surges = sym_events[sym_events["event_type"] == "VOLUME_SURGE"]

        if not spikes.empty:
            fig.add_trace(
                go.Scatter(
                    x=spikes[ev_x_col],
                    y=spikes["avg_close"],
                    mode="markers",
                    name=f"Price Spike ({len(spikes)})",
                    marker=dict(
                        symbol="triangle-up",
                        size=13,
                        color=ACCENT_RED,
                        line=dict(width=1.6, color="#FFFFFF"),
                    ),
                    hovertext=[
                        f"<b>PRICE SPIKE</b><br>Window: {to_ist_label(r.event_start)}<br>"
                        f"Move: {r.avg_price_change_pct:+.3f}%<br>Vol: {int(r.total_volume):,}<br>"
                        f"Close: ₹{r.avg_close:,.2f}"
                        for r in spikes.itertuples()
                    ],
                    hoverinfo="text",
                ),
                row=1,
                col=1,
            )

        if not surges.empty:
            fig.add_trace(
                go.Scatter(
                    x=surges[ev_x_col],
                    y=surges["total_volume"],
                    mode="markers",
                    name=f"Volume Surge ({len(surges)})",
                    marker=dict(
                        symbol="diamond",
                        size=9,
                        color=ACCENT_BLUE,
                        line=dict(width=1.1, color="#FFFFFF"),
                    ),
                    hovertext=[
                        f"<b>VOLUME SURGE</b><br>Window: {to_ist_label(r.event_start)}<br>"
                        f"Vol: {int(r.total_volume):,}<br>Move: {r.avg_price_change_pct:+.3f}%<br>"
                        f"Close: ₹{r.avg_close:,.2f}"
                        for r in surges.itertuples()
                    ],
                    hoverinfo="text",
                ),
                row=2,
                col=1,
            )

    # Pad price axis slightly so wicks & markers never clip
    y_min = float(candles_df["low"].min())
    y_max = float(candles_df["high"].max())
    y_pad = max((y_max - y_min) * 0.12, y_min * 0.0004)

    fig.update_layout(
        height=height,
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(15, 23, 42, 0.45)",
        xaxis_rangeslider_visible=False,
        xaxis2_rangeslider_visible=False,
        hovermode="x unified",
        margin=dict(l=52, r=28, t=30, b=28),
        legend=dict(
            orientation="h",
            yanchor="bottom",
            y=1.02,
            xanchor="right",
            x=1,
            font=dict(color="#CBD5E1", size=11),
        ),
        xaxis=dict(gridcolor="#1E293B", zerolinecolor="#334155"),
        xaxis2=dict(
            gridcolor="#1E293B",
            zerolinecolor="#334155",
            title="Time (IST)" if not use_category_axis else "Candle Time (DD-MM HH:MM IST)",
            tickangle=-30 if use_category_axis else 0,
            nticks=14,
        ),
        yaxis=dict(
            gridcolor="#1E293B",
            zerolinecolor="#334155",
            title="Price (₹)",
            range=[y_min - y_pad, y_max + y_pad],
            tickformat=",.2f",
        ),
        yaxis2=dict(gridcolor="#1E293B", zerolinecolor="#334155", title="Volume"),
    )
    if use_category_axis:
        fig.update_xaxes(type="category")
    return fig


def render_ohlc_strip(candles_df: pd.DataFrame, spike_count: int, surge_count: int):
    """Render a crisp session OHLCV summary strip above candlestick charts."""
    s_open = float(candles_df["open"].iloc[0])
    s_high = float(candles_df["high"].max())
    s_low = float(candles_df["low"].min())
    s_close = float(candles_df["close"].iloc[-1])
    s_vol = int(candles_df["volume"].sum())
    s_pct = ((s_close - s_open) / s_open * 100.0) if s_open else 0.0
    delta_col = "#10B981" if s_pct >= 0 else "#EF4444"
    st.markdown(
        f"""
        <div class="ohlc-strip">
            <div><div class="ohlc-item-label">Open</div><div class="ohlc-item-val">₹{s_open:,.2f}</div></div>
            <div><div class="ohlc-item-label">High</div><div class="ohlc-item-val">₹{s_high:,.2f}</div></div>
            <div><div class="ohlc-item-label">Low</div><div class="ohlc-item-val">₹{s_low:,.2f}</div></div>
            <div><div class="ohlc-item-label">Close</div><div class="ohlc-item-val">₹{s_close:,.2f}</div></div>
            <div><div class="ohlc-item-label">Session Δ%</div><div class="ohlc-item-val" style="color:{delta_col};">{s_pct:+.2f}%</div></div>
            <div><div class="ohlc-item-label">Total Vol</div><div class="ohlc-item-val">{s_vol:,}</div></div>
            <div><div class="ohlc-item-label">Candles</div><div class="ohlc-item-val">{len(candles_df)}</div></div>
            <div><div class="ohlc-item-label">Markers</div><div class="ohlc-item-val"><span style="color:#EF4444;">▲{spike_count}</span> <span style="color:#38BDF8;">◆{surge_count}</span></div></div>
        </div>
        """,
        unsafe_allow_html=True,
    )


def format_events_table(df: pd.DataFrame) -> pd.DataFrame:
    """Format stock_events DataFrame cleanly for display in Streamlit tables."""
    out = df.copy()
    out["window_start_ist"] = out["event_start"].apply(to_ist_label)
    out["detected_at_ist"] = out["created_at"].apply(to_ist_label)
    out["avg_close_fmt"] = out["avg_close"].apply(lambda v: f"₹{v:,.2f}" if pd.notna(v) else "—")
    out["total_vol_fmt"] = out["total_volume"].apply(lambda v: f"{int(v):,}" if pd.notna(v) else "—")
    out["price_change_fmt"] = out["avg_price_change_pct"].apply(lambda v: f"{v:+.3f}%" if pd.notna(v) else "—")
    return out[
        [
            "id",
            "symbol",
            "event_type",
            "window_start_ist",
            "detected_at_ist",
            "avg_close_fmt",
            "total_vol_fmt",
            "price_change_fmt",
            "record_count",
        ]
    ].rename(
        columns={
            "id": "Event ID",
            "symbol": "Symbol",
            "event_type": "Detection Type",
            "window_start_ist": "Window Start (IST)",
            "detected_at_ist": "Inserted At (IST)",
            "avg_close_fmt": "Avg Close",
            "total_vol_fmt": "Total Volume",
            "price_change_fmt": "Price Change %",
            "record_count": "Records",
        }
    )


# ==============================================================================
# LOAD STATE & TELEMETRY
# ==============================================================================

db_ok = False
total_events = 0
today_events = 0
latest_event_start = None
latest_event_created = None
db_message = "PostgreSQL has not been queried yet"
events = pd.DataFrame()
investigations = pd.DataFrame()
ingestion_status = {}
pipeline_row = {}
latest_candle = None
watchlist_summary = pd.DataFrame()
candle_dates: list[date] = []

@st.cache_resource
def _ensure_schema_once() -> bool:
    try:
        apply_schema()
        return True
    except Exception:
        return False


_ensure_schema_once()

try:
    db_ok, total_events, today_events, latest_event_start, latest_event_created, db_message = db_status()
    events = load_events()
    investigations = load_investigations()
    ingestion_status = read_status(config.STATUS_FILE) or {}
    pipeline_row = load_pipeline_status_row() or {}
    latest_candle = load_latest_candle()
    watchlist_summary = load_watchlist_summary()
    candle_dates = load_available_candle_dates()
except Exception as error:
    db_ok = False
    db_message = str(error)

kafka_ok, kafka_topics, kafka_message = kafka_status()
cp = inspect_checkpoint(CHECKPOINT_PATH)
cp_pg = inspect_checkpoint(CHECKPOINT_POSTGRES_PATH)
spark_proc_active = detect_spark_process()
latest_ev_age = age_seconds(latest_event_created)
spark_recently_wrote = latest_ev_age is not None and latest_ev_age < 240
spark_active = spark_proc_active or spark_recently_wrote

groups, group_error = kafka_consumer_groups()
ollama_ok, ollama_models, ollama_msg = check_ollama()

stock_topic_df = topic_partition_info(INPUT_TOPIC, cp.get("topic_offsets")) if kafka_ok else pd.DataFrame()
event_topic_df = topic_partition_info(OUTPUT_TOPIC) if kafka_ok else pd.DataFrame()

current_mode = (
    ingestion_status.get("operating_mode")
    or pipeline_row.get("operating_mode")
    or "UNKNOWN"
).upper()

current_provider = (
    ingestion_status.get("provider")
    or pipeline_row.get("provider")
    or "yahoo"
)

last_fetch_ts = ingestion_status.get("last_successful_fetch") or pipeline_row.get("last_successful_fetch")
fetch_age = age_seconds(last_fetch_ts)
producer_fresh = fetch_age is not None and fetch_age < 300
latest_candle_ts = latest_candle[1] if latest_candle else None
candle_is_today = (
    latest_candle_ts is not None
    and to_utc_timestamp(latest_candle_ts).tz_convert(IST).date() == today_ist_date()
)
latest_event_is_today = (
    latest_event_start is not None
    and to_utc_timestamp(latest_event_start).tz_convert(IST).date() == today_ist_date()
)

# Compute pending lag on stock_data
total_spark_lag = 0
if not stock_topic_df.empty and "Pending / Lag" in stock_topic_df.columns:
    total_spark_lag = int(
        sum(v for v in stock_topic_df["Pending / Lag"] if isinstance(v, (int, float)))
    )


# ==============================================================================
# SIDEBAR CONTROLS & SERVICE TELEMETRY
# ==============================================================================

with st.sidebar:
    st.markdown(
        """
        <div style="text-align:center; padding: 0.45rem 0 0.85rem;">
            <div style="font-size: 1.18rem; font-weight:800; color:#38BDF8; letter-spacing:-0.02em;">
                ⚡ RTSED ENGINE
            </div>
            <div style="font-size: 0.72rem; color:#94A3B8; font-family: monospace;">
                RVCE · AI372IA · B.E. 7th Sem
            </div>
        </div>
        """,
        unsafe_allow_html=True,
    )

    st.markdown("### 🎛️ Live Stream Controls")
    live_mode = st.toggle("Live Auto-Refresh", value=True)
    refresh_rate = st.select_slider(
        "Refresh Interval",
        options=[3, 5, 10, 15, 30],
        value=5,
        format_func=lambda x: f"{x}s",
    )
    if live_mode:
        st.caption(f"⚡ Auto-syncing every **{refresh_rate}s**")
    else:
        st.caption("⏸️ Auto-refresh paused.")

    if st.button("🔄 Sync State Now", width="stretch"):
        st.cache_data.clear()
        st.rerun()

    st.divider()

    st.markdown("### 📡 Live Services Telemetry")
    component_card(
        "Market Producer",
        "ok" if producer_fresh else ("warn" if last_fetch_ts else "err"),
        f"{current_mode} · {current_provider.upper()}",
        f"Last fetch: {human_age(fetch_age)}",
    )
    component_card(
        "Kafka Broker",
        "ok" if kafka_ok else "err",
        "Apache Kafka 4.0.1",
        f"Topics: {len(kafka_topics)} · Lag: {total_spark_lag}",
    )
    spark_state = "ok" if spark_active else ("warn" if cp["exists"] else "err")
    spark_detail = (
        "Structured Streaming ACTIVE"
        if spark_active
        else ("Checkpoint ready · Not running" if cp["exists"] else "No checkpoint found")
    )
    component_card(
        "Spark Engine",
        spark_state,
        spark_detail,
        f"Batch #{cp['latest_offset_batch']}" if cp["latest_offset_batch"] is not None else "Run spark_stream.py",
    )
    component_card(
        "PostgreSQL",
        "ok" if db_ok else "err",
        "PostgreSQL 16 Relational Store",
        f"Events: {today_events} today / {total_events} total",
    )
    component_card(
        "AI Explanation",
        "ok" if ollama_ok else "err",
        f"Model: {config.OLLAMA_MODEL}",
        "Explains event severity" if ollama_ok else "Standby Mode",
    )

    st.divider()

    with st.expander("🎓 RVCE Academic Context", expanded=False):
        st.markdown(
            """
            **Course:** AI372IA — Stream Processing & Analytics  
            **Topic:** Real-Time Stock Market Event Detection  
            **Guarantees:**
            - 1-Minute Tumbling Windows
            - 2-Minute Watermark State Eviction
            - Partition-Key Ticker Routing (FIFO)
            - Deterministic Severity + Local AI Explanation
            - WAL Checkpoint Crash Recovery
            """
        )

    st.caption("RTSED v2.5 Pro · RVCE Capstone")


# ==============================================================================
# TOP HERO HEADER & LIVE WATCHLIST TICKER BAR
# ==============================================================================

chip_cls = "rvce-live-chip" if (producer_fresh and spark_active) else "rvce-warn-chip"
dot_cls = "pulsing-dot" if (producer_fresh and spark_active) else "amber-dot"
if producer_fresh and spark_active:
    stream_label = f"FULL PIPELINE LIVE · {current_mode}"
elif producer_fresh and not spark_active:
    stream_label = "PRODUCER LIVE · SPARK STANDBY"
elif not producer_fresh and spark_active:
    stream_label = "SPARK LIVE · PRODUCER IDLE"
else:
    stream_label = f"IDLE · {current_mode}"

st.markdown(
    f"""
    <div class="rvce-banner">
        <div class="rvce-topline">
            <span class="rvce-tag">RV College of Engineering · Stream Processing &amp; Analytics (AI372IA)</span>
            <div class="{chip_cls}">
                <span class="{dot_cls}"></span>
                <span>{stream_label}</span>
                <span style="color:#64748B;">|</span>
                <span style="color:#E2E8F0;">{datetime.now(IST).strftime('%d-%m-%Y %H:%M:%S IST')}</span>
            </div>
        </div>
        <div class="rvce-title">Real-Time Stock Market Event Detection &amp; AI Explanation</div>
        <div class="rvce-desc">
            Distributed stream analytics powered by <b>Apache Kafka 4.0.1</b>,
            <b>Apache Spark Structured Streaming 4.0.1</b> (1-minute tumbling windows + 2-minute watermarking),
            <b>PostgreSQL 16</b>, and a local LLM that explains why each detected anomaly is LOW, MEDIUM, HIGH, or CRITICAL.
        </div>
    </div>
    """,
    unsafe_allow_html=True,
)

# Clear actionable notice if candles are live today but Spark detections lag behind
if candle_is_today and not spark_active and not latest_event_is_today:
    st.warning(
        f"Live Yahoo Finance candles are arriving for **today ({today_ist_date().strftime('%d-%m-%Y')})**, "
        f"with **{total_spark_lag}** unread record(s) queued in Kafka `{INPUT_TOPIC}`, "
        f"but **Spark Structured Streaming (`streaming/spark_stream.py`) is not running**. "
        f"That is why Recent Spark Detections still ends at **{to_ist_date_str(latest_event_start)}**. "
        "Start `python streaming/spark_stream.py` to generate today's live detections."
    )

# Live Watchlist Ticker Strip
if not watchlist_summary.empty:
    ticker_cols = st.columns(len(watchlist_summary))
    for idx, row in enumerate(watchlist_summary.itertuples()):
        pct = float(row.pct_change or 0.0)
        delta_class = "delta-up" if pct > 0 else ("delta-down" if pct < 0 else "delta-neutral")
        arrow = "▲" if pct > 0 else ("▼" if pct < 0 else "—")
        vol_str = f"{int(row.volume):,}"
        ts_short = f"{to_ist_date_str(row.ts)} · {to_ist_time_str(row.ts)}"

        status_tag = '<span style="color:#10B981; font-size:0.68rem;">● OK</span>'
        if not events.empty:
            recent_sub = events[events["symbol"] == row.symbol].head(1)
            if not recent_sub.empty:
                ev_ts = recent_sub.iloc[0]["event_start"]
                if to_utc_timestamp(ev_ts).tz_convert(IST).date() == to_utc_timestamp(row.ts).tz_convert(IST).date():
                    if recent_sub.iloc[0]["event_type"] == "PRICE_SPIKE":
                        status_tag = '<span style="color:#EF4444; font-size:0.68rem; font-weight:700;">🔥 SPIKE</span>'
                    elif recent_sub.iloc[0]["event_type"] == "VOLUME_SURGE":
                        status_tag = '<span style="color:#38BDF8; font-size:0.68rem; font-weight:700;">⚡ SURGE</span>'

        with ticker_cols[idx]:
            st.markdown(
                f"""
                <div class="ticker-card">
                    <div class="ticker-symbol">
                        <span>{row.symbol.replace('.NS', '')}</span>
                        {status_tag}
                    </div>
                    <div class="ticker-price">₹{float(row.close):,.2f}</div>
                    <div class="ticker-delta {delta_class}">
                        {arrow} {abs(pct):.2f}% <span style="color:#64748B; font-weight:400; font-size:0.71rem;">· Vol: {vol_str}</span>
                    </div>
                    <div class="ticker-ts">{ts_short} IST</div>
                </div>
                """,
                unsafe_allow_html=True,
            )


# ==============================================================================
# MAIN TABS ARCHITECTURE
# ==============================================================================

tabs = st.tabs(
    [
        "🛰️ Real-Time Cockpit",
        "⚙️ Stream Processing Pipeline",
        "📈 Market Data & Candlestick Terminal",
        "⚡ Event Detection & Anomaly Lab",
        "🧠 AI Investigation",
        "🛡️ Fault Tolerance & Recovery",
        "🎓 RVCE Viva & Simulation Lab",
    ]
)


# ==============================================================================
# TAB 1: REAL-TIME COCKPIT & OVERVIEW
# ==============================================================================

with tabs[0]:
    st.subheader("Executive Streaming Cockpit")
    st.caption(
        "Live streaming event telemetry, real-time alert flash, candlestick monitoring, "
        "and end-to-end pipeline stage health."
    )

    today_ev_df = pd.DataFrame()
    if not events.empty:
        ev_dates = to_utc_series(events["event_start"]).dt.tz_convert(IST).dt.date
        today_ev_df = events[ev_dates == today_ist_date()].copy()

    kpi_df = today_ev_df if not today_ev_df.empty else events
    price_spikes_count = int((kpi_df["event_type"] == "PRICE_SPIKE").sum()) if not kpi_df.empty else 0
    vol_surges_count = int((kpi_df["event_type"] == "VOLUME_SURGE").sum()) if not kpi_df.empty else 0
    completed_inv = int((investigations["investigation_status"] == "COMPLETED").sum()) if not investigations.empty else 0
    failed_inv = int((investigations["investigation_status"] == "FAILED").sum()) if not investigations.empty else 0
    scope_lbl = "Today" if not today_ev_df.empty else "All stored"

    k1, k2, k3, k4, k5, k6 = st.columns(6)
    k1.metric(
        "Spark Events",
        today_events if today_events > 0 else total_events,
        delta=f"{total_events} total all-time" if today_events > 0 else f"0 today · {total_events} historical",
        delta_color="normal" if today_events > 0 else "off",
        help="Detected events stored in PostgreSQL stock_events.",
    )
    k2.metric(
        f"Price Spikes ({scope_lbl})",
        price_spikes_count,
        delta=f"|Δ| ≥ {config.PRICE_SPIKE_THRESHOLD_PCT:.1f}%",
        delta_color="inverse",
    )
    k3.metric(
        f"Volume Surges ({scope_lbl})",
        vol_surges_count,
        delta=f"Vol ≥ {config.VOLUME_SURGE_THRESHOLD:,}",
        delta_color="normal",
    )
    k4.metric(
        "AI Explanations",
        completed_inv,
        delta=f"{len(investigations)} total · {failed_inv} failed",
        delta_color="off",
    )
    k5.metric(
        "Window Spec",
        "1m Tumbling",
        delta="Watermark: 2m",
        delta_color="off",
    )
    latest_ev_date = to_ist_date_str(latest_event_start)
    latest_ev_time = to_ist_time_str(latest_event_start)
    k6.metric(
        "Latest Event (IST)",
        latest_ev_time if latest_event_start else "—",
        delta=f"{latest_ev_date} {'(Today)' if latest_event_is_today else '(' + human_age(age_seconds(latest_event_start)) + ')'}" if latest_event_start else "No events",
        delta_color="normal" if latest_event_is_today else "off",
    )

    # Latest Anomaly Flash Banner
    if not events.empty:
        latest_row = events.iloc[0]
        event_icon = "🔥" if latest_row["event_type"] == "PRICE_SPIKE" else "⚡"
        banner_class = "alert-banner" if latest_row["event_type"] == "PRICE_SPIKE" else "alert-banner-surge"
        ev_close = float(latest_row["avg_close"]) if pd.notna(latest_row["avg_close"]) else 0.0
        ev_vol = int(latest_row["total_volume"]) if pd.notna(latest_row["total_volume"]) else 0
        ev_pct = float(latest_row["avg_price_change_pct"]) if pd.notna(latest_row["avg_price_change_pct"]) else 0.0
        st.markdown(
            f"""
            <div class="{banner_class}">
                <div style="font-size: 1.7rem;">{event_icon}</div>
                <div style="flex-grow: 1;">
                    <div style="font-size: 0.72rem; text-transform:uppercase; letter-spacing:0.08em; color:#94A3B8;">
                        LATEST DETECTED ANOMALY · SPARK STREAMING ENGINE
                    </div>
                    <div style="font-size: 1rem; font-weight:700; color:#FFFFFF;">
                        {latest_row['event_type']} on <b>{latest_row['symbol']}</b>:
                        Avg Price Change = <b>{ev_pct:+.3f}%</b> |
                        Window Volume = <b>{ev_vol:,}</b> |
                        Avg Close = <b>₹{ev_close:,.2f}</b>
                    </div>
                </div>
                <div style="font-family:'JetBrains Mono', monospace; font-size:0.78rem; color:#E2E8F0; text-align:right;">
                    Window: {to_ist_label(latest_row['event_start'])}<br>
                    <span style="color:#94A3B8;">Inserted: {to_ist_label(latest_row['created_at'])} · ID #{latest_row['id']}</span>
                </div>
            </div>
            """,
            unsafe_allow_html=True,
        )
        if not investigations.empty and "event_id" in investigations.columns:
            match = investigations[investigations["event_id"] == latest_row["id"]]
            if not match.empty:
                note = match.iloc[0]
                st.info(
                    f"AI explanation ({note.get('severity') or 'unscored'}, "
                    f"{note.get('investigation_status')}): "
                    f"{note.get('investigation_summary') or note.get('error_message') or 'Waiting for the explanation model.'}"
                )

    # Interactive Candlestick Chart
    st.markdown("### 📊 Live Candlestick Feed & Spark Anomaly Pinpoint")
    ctl1, ctl2, ctl3 = st.columns([1.8, 1.8, 2.4])
    stock_options = get_available_stocks()
    with ctl1:
        selected_stock_cockpit = st.selectbox(
            "Stock Symbol",
            options=stock_options,
            index=0,
            key="cockpit_stock_selector",
        )
    with ctl2:
        default_window_opts = ["Today (IST)", "Latest Session", "Last 60 Candles", "Last 120 Candles", "All Sessions"]
        if not candle_is_today and candle_dates:
            default_window_idx = 1
        else:
            default_window_idx = 0
        cockpit_scope = st.selectbox(
            "Session / Range",
            options=default_window_opts,
            index=default_window_idx,
            key="cockpit_range_selector",
        )
    with ctl3:
        st.caption(
            f"**{STOCK_NAMES.get(selected_stock_cockpit, selected_stock_cockpit)}** — "
            "1-minute OHLCV candles with EMA-5, EMA-15, VWAP, volume surge line (3,000), "
            "and Spark-detected event markers aligned to the visible window."
        )

    use_cat_axis = False
    if cockpit_scope == "Today (IST)":
        raw_candles = load_candles_today(selected_stock_cockpit, limit=500)
        if raw_candles.empty and candle_dates:
            st.info(
                f"No candles recorded yet for today ({today_ist_date().strftime('%d-%m-%Y')}); "
                f"showing latest available session ({candle_dates[0].strftime('%d-%m-%Y')})."
            )
            raw_candles = load_candles_for_date(candle_dates[0], selected_stock_cockpit, limit=500)
    elif cockpit_scope == "Latest Session" and candle_dates:
        raw_candles = load_candles_for_date(candle_dates[0], selected_stock_cockpit, limit=500)
    elif cockpit_scope == "Last 60 Candles":
        raw_candles = load_candles(selected_stock_cockpit, limit=60)
        use_cat_axis = True
    elif cockpit_scope == "Last 120 Candles":
        raw_candles = load_candles(selected_stock_cockpit, limit=120)
        use_cat_axis = True
    else:
        raw_candles = load_candles(selected_stock_cockpit, limit=400)
        use_cat_axis = True

    if not raw_candles.empty:
        stock_candles = enrich_candles_indicators(raw_candles)
        if not use_cat_axis:
            # If candles span more than 1 calendar day, switch to compact category axis
            unique_days = stock_candles["ts_utc"].dt.tz_convert(IST).dt.date.nunique()
            use_cat_axis = unique_days > 1

        sym_ev = filter_events_for_candles(events, selected_stock_cockpit, stock_candles)
        sp_cnt = int((sym_ev["event_type"] == "PRICE_SPIKE").sum()) if not sym_ev.empty else 0
        sg_cnt = int((sym_ev["event_type"] == "VOLUME_SURGE").sum()) if not sym_ev.empty else 0

        render_ohlc_strip(stock_candles, sp_cnt, sg_cnt)
        fig_cockpit = build_candlestick_figure(
            stock_candles,
            sym_ev,
            use_category_axis=use_cat_axis,
            show_ema=True,
            show_sma=False,
            show_vwap=True,
            height=520,
        )
        st.plotly_chart(fig_cockpit, width="stretch")

        with st.expander("How to read this chart (Price Spikes, Volume Surges & Indicators)"):
            st.markdown(
                f"""
                - **Green / Red Candlesticks**: 1-minute OHLC bars. Green means `Close ≥ Open` (buying pressure); Red means `Close < Open` (selling pressure). Wicks mark the minute's `High` and `Low`.
                - **EMA-5 (cyan) & EMA-15 (amber)**: Fast and slower exponential moving averages showing short-term momentum.
                - **VWAP (magenta dotted)**: Volume-Weighted Average Price for the displayed session — institutional benchmark price.
                - **Volume Bars + Dashed Cyan Line (`{config.VOLUME_SURGE_THRESHOLD:,}`)**: Trading activity per minute. Any tumbling window with `sum(volume) ≥ {config.VOLUME_SURGE_THRESHOLD:,}` fires a **`VOLUME_SURGE`** (◆ diamond marker).
                - **Red Triangle (`▲ PRICE_SPIKE`)**: Fires whenever Spark's 1-minute tumbling window sees `|avg_price_change_pct| ≥ {config.PRICE_SPIKE_THRESHOLD_PCT:.1f}%`.
                """
            )
    else:
        st.info("No candle data available in `stock_candles` for the selected symbol.")

    # End-to-End Stage Telemetry (all dynamic — zero hardcoded True!)
    st.markdown("### 🔄 End-to-End Streaming Stage Telemetry")
    s_cols = st.columns(6)
    in_records = int(stock_topic_df["Retained Records"].sum()) if not stock_topic_df.empty else 0
    out_records = int(event_topic_df["Retained Records"].sum()) if not event_topic_df.empty else 0
    stages = [
        ("STAGE 1", "Market Data Feed", f"{current_provider.upper()} · {human_age(fetch_age)}", "ok" if producer_fresh else "warn"),
        ("STAGE 2", "Kafka Producer", f"Key=Symbol · {current_mode}", "ok" if (kafka_ok and producer_fresh) else ("warn" if kafka_ok else "err")),
        ("STAGE 3", f"Topic: {INPUT_TOPIC}", f"3 Part · {in_records} msgs", "ok" if INPUT_TOPIC in kafka_topics else "err"),
        ("STAGE 4", "Spark Streaming", f"1m Window · Lag {total_spark_lag}", spark_state),
        ("STAGE 5", f"Topic: {OUTPUT_TOPIC}", f"3 Part · {out_records} retained", "ok" if OUTPUT_TOPIC in kafka_topics else "err"),
        (
            "STAGE 6",
            "Postgres + AI",
            f"DB {'OK' if db_ok else 'ERR'} · LLM {'OK' if ollama_ok else 'OFF'}",
            "ok" if (db_ok and ollama_ok) else ("warn" if db_ok else "err"),
        ),
    ]
    for col, (num, name, det, state) in zip(s_cols, stages):
        badge = {"ok": "badge-ok", "warn": "badge-warn", "err": "badge-err"}[state]
        txt = {"ok": "ACTIVE", "warn": "STANDBY", "err": "CHECK"}[state]
        with col:
            st.markdown(
                f"""
                <div class="glass-card" style="text-align:center; min-height:118px; padding:0.8rem 0.6rem;">
                    <div style="font-size:0.66rem; font-family:monospace; color:#38BDF8; font-weight:700;">{num}</div>
                    <div style="font-size:0.83rem; font-weight:700; color:#F8FAFC; margin:0.25rem 0;">{name}</div>
                    <div style="font-size:0.71rem; color:#94A3B8; margin-bottom:0.45rem;">{det}</div>
                    <span class="status-badge {badge}">{txt}</span>
                </div>
                """,
                unsafe_allow_html=True,
            )

    # Recent Spark Detections with filters and freshness header
    st.markdown(
        f"### 📋 Recent Spark Detections "
        f"<span style='font-size:0.8rem; font-family:JetBrains Mono,monospace; color:"
        f"{'#10B981' if latest_event_is_today else '#FBBF24'};'>"
        f"(Last Updated: {to_ist_date_str(latest_event_created)} {to_ist_time_str(latest_event_created)} IST)</span>",
        unsafe_allow_html=True,
    )
    if not events.empty:
        fc1, fc2, fc3, fc4 = st.columns([1.4, 1.3, 1.3, 1.0])
        with fc1:
            det_date_scope = st.selectbox(
                "Date Filter",
                options=["All Dates", "Today (IST)", "Latest Detection Date"],
                index=1 if latest_event_is_today else 0,
                key="recent_det_date",
            )
        with fc2:
            det_type_filter = st.selectbox(
                "Event Type",
                options=["ALL", "PRICE_SPIKE", "VOLUME_SURGE"],
                index=0,
                key="recent_det_type",
            )
        with fc3:
            det_sym_filter = st.selectbox(
                "Symbol",
                options=["ALL"] + sorted(events["symbol"].unique().tolist()),
                index=0,
                key="recent_det_sym",
            )
        with fc4:
            det_limit = st.selectbox("Rows", options=[10, 25, 50, 100], index=0, key="recent_det_limit")

        filtered_ev = events.copy()
        filtered_ev["_ist_date"] = to_utc_series(filtered_ev["event_start"]).dt.tz_convert(IST).dt.date
        if det_date_scope == "Today (IST)":
            filtered_ev = filtered_ev[filtered_ev["_ist_date"] == today_ist_date()]
        elif det_date_scope == "Latest Detection Date" and not filtered_ev.empty:
            filtered_ev = filtered_ev[filtered_ev["_ist_date"] == filtered_ev["_ist_date"].max()]
        if det_type_filter != "ALL":
            filtered_ev = filtered_ev[filtered_ev["event_type"] == det_type_filter]
        if det_sym_filter != "ALL":
            filtered_ev = filtered_ev[filtered_ev["symbol"] == det_sym_filter]

        if not filtered_ev.empty:
            st.dataframe(
                format_events_table(filtered_ev.head(det_limit)),
                width="stretch",
                hide_index=True,
            )
        else:
            st.info("No detections match the current filter selection.")
    else:
        st.info("Waiting for real-time Spark detections. Ensure Spark and a Producer are running.")


# ==============================================================================
# TAB 2: STREAM PROCESSING PIPELINE
# ==============================================================================

with tabs[1]:
    st.subheader("Stream Processing Engine Architecture & Internals")
    st.caption("End-to-end streaming flow, live Kafka partition lag telemetry, and Spark Structured Streaming window mechanics.")

    sub_pipe_tabs = st.tabs(
        [
            "🏛️ End-to-End Architecture",
            "📬 Apache Kafka Telemetry",
            "⚡ Spark Structured Streaming",
        ]
    )

    with sub_pipe_tabs[0]:
        st.markdown("### Live Distributed Pipeline Flow")
        st.markdown(
            f"""
            <div class="pipe-flow">
                <div class="pipe-node">
                    <div class="pipe-node-title">1 · Source</div>
                    <div class="pipe-node-main">{current_provider.upper()}</div>
                    <div class="pipe-node-sub">1-min OHLCV bars<br>{current_mode}</div>
                </div>
                <div class="pipe-node">
                    <div class="pipe-node-title">2 · Producer</div>
                    <div class="pipe-node-main">KafkaProducer</div>
                    <div class="pipe-node-sub">JSON + key=symbol<br>120s finalization</div>
                </div>
                <div class="pipe-node">
                    <div class="pipe-node-title">3 · Broker</div>
                    <div class="pipe-node-main">{INPUT_TOPIC}</div>
                    <div class="pipe-node-sub">3 partitions<br>FIFO per ticker</div>
                </div>
                <div class="pipe-node">
                    <div class="pipe-node-title">4 · Spark</div>
                    <div class="pipe-node-main">1m Tumbling</div>
                    <div class="pipe-node-sub">2m watermark<br>|Δ|≥{config.PRICE_SPIKE_THRESHOLD_PCT:.1f}% · Vol≥{config.VOLUME_SURGE_THRESHOLD:,}</div>
                </div>
                <div class="pipe-node">
                    <div class="pipe-node-title">5 · Alerts Topic</div>
                    <div class="pipe-node-main">{OUTPUT_TOPIC}</div>
                    <div class="pipe-node-sub">3 partitions<br>Decoupled egress</div>
                </div>
                <div class="pipe-node">
                    <div class="pipe-node-title">6 · Sink &amp; AI</div>
                    <div class="pipe-node-main">Postgres + LLM</div>
                    <div class="pipe-node-sub">Severity scoring<br>+ {config.OLLAMA_MODEL}</div>
                </div>
            </div>
            """,
            unsafe_allow_html=True,
        )

        st.info(
            "RTSED uses a 2-tier decoupled architecture: deterministic stream processing "
            "(Kafka + Spark Structured Streaming) detects events in bounded windows without blocking, "
            "while Python assigns severity and the local model explains why that severity fits the numbers."
        )

        arch_flow = pd.DataFrame(
            [
                ["1. Data Ingestion", "Yahoo Finance 1-Min Poll / Demo Cache / Historical ZIP", "yfinance client with 120s finalization delay & SQLite dedup cache", "Live"],
                ["2. Kafka Producer", "Python kafka-python (key=symbol, 3 partitions)", "Serializes validated OHLCV JSON with UTC event-time ISO timestamp", "Live"],
                ["3. Message Bus", "Apache Kafka 4.0.1 (KRaft)", f"Topics: {INPUT_TOPIC} (input), {OUTPUT_TOPIC} (output)", "Live" if kafka_ok else "Check"],
                ["4. Stream Processor", "Apache Spark 4.0.1 Structured Streaming", "1-minute tumbling window with 2-minute watermark + failOnDataLoss=false", "Active" if spark_active else "Standby"],
                ["5. Event Rules", "Deterministic Thresholds", f"PRICE_SPIKE: |avg_price_change_pct| >= {config.PRICE_SPIKE_THRESHOLD_PCT:.1f}% ; VOLUME_SURGE: total_volume >= {config.VOLUME_SURGE_THRESHOLD:,}", "Live"],
                ["6. Storage Sink", "PostgreSQL 16", "Stores stock_candles, stock_events, ai_investigations, pipeline_status", "Live" if db_ok else "Check"],
                ["7. AI Explanation", f"Consumer group: {config.AGENT_CONSUMER_GROUP}", "Deterministic severity score + local Ollama natural-language explanation", "Live" if ollama_ok else "Standby"],
                ["8. Visualization", "Streamlit + Plotly", "Real-time candlesticks, anomaly scatter, checkpoint diagnostics, viva lab", "Live"],
            ],
            columns=["Pipeline Stage", "Component", "Implementation Detail", "Status"],
        )
        st.dataframe(arch_flow, width="stretch", hide_index=True)

        st.markdown("### RVCE Course Requirement Compliance Matrix")
        req_df = pd.DataFrame(
            [
                ["Data Source", "Real-time or replayed intraday OHLCV", "Yahoo Finance live polling (NSE .NS) + cached genuine candles + historical ZIP", "100%"],
                ["Kafka Messaging", "Central distributed streaming log", "Apache Kafka 4.0.1 in Docker with 3 partitions per topic", "100%"],
                ["Stream Producer", "Custom producer sending JSON records", "Python KafkaProducer with validation, deduplication, retry logic", "100%"],
                ["Stream Consumer", "Distributed stream engine", "Apache Spark Structured Streaming consuming stock_data", "100%"],
                ["Two Kafka Topics", "Decoupled ingress and egress topics", f"{INPUT_TOPIC} (market feeds) & {OUTPUT_TOPIC} (detected events)", "100%"],
                ["Partitioning Strategy", "Keyed partition routing", "Message key = stock symbol; preserves FIFO order per ticker", "100%"],
                ["Consumer Groups", "Multi-consumer stream sharing", f"Spark checkpoint reader + {config.AGENT_CONSUMER_GROUP}", "100%"],
                ["Window Operation", "Time-based window aggregation", "1-minute tumbling window: groupBy(symbol, window(event_time, '1 minute'))", "100%"],
                ["Aggregation Math", "Statistical stream reduction", "avg(open), max(high), min(low), avg(close), sum(volume), avg(price_change_pct), count(*)", "100%"],
                ["Event Detection", "Anomaly identification logic", "PRICE_SPIKE (>=1.0%) and VOLUME_SURGE (>=3,000) rule filters", "100%"],
                ["Fault Tolerance", "Crash recovery & state preservation", "Dual WAL checkpoints (checkpoint & checkpoint_postgres) + failOnDataLoss=false", "100%"],
                ["Persistent Database", "Durable store for candles & events", "PostgreSQL 16 (stock_events, stock_candles, ai_investigations)", "100%"],
                ["Real-Time Dashboard", "Interactive visual analytics", "Streamlit + Plotly auto-refresh cockpit with candlestick event overlays", "100%"],
            ],
            columns=["Course Requirement", "Expectation", "RTSED Implementation Proof", "Compliance"],
        )
        st.dataframe(req_df, width="stretch", hide_index=True)

    with sub_pipe_tabs[1]:
        st.markdown("### Apache Kafka Cluster Telemetry")
        kc1, kc2, kc3, kc4 = st.columns(4)
        kc1.metric("Broker", KAFKA_BOOTSTRAP if kafka_ok else "Disconnected")
        kc2.metric("Input Topic", INPUT_TOPIC, delta="3 Partitions")
        kc3.metric("Output Topic", OUTPUT_TOPIC, delta="3 Partitions")
        kc4.metric("Spark Consumer Lag", total_spark_lag, delta="Unread messages", delta_color="inverse" if total_spark_lag > 0 else "normal")

        col_k1, col_k2 = st.columns(2)
        with col_k1:
            st.markdown(f"**`{INPUT_TOPIC}` — Partition Offsets & Spark Checkpoint Lag**")
            if not stock_topic_df.empty:
                st.dataframe(stock_topic_df, width="stretch", hide_index=True)
                fig_k1 = px.bar(
                    stock_topic_df,
                    x="Partition",
                    y="Retained Records",
                    title=f"Retained Messages by Partition ({INPUT_TOPIC})",
                    color_discrete_sequence=[ACCENT_BLUE],
                )
                fig_k1.update_layout(height=270, paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(15,23,42,0.4)")
                st.plotly_chart(fig_k1, width="stretch")
            else:
                st.warning("Partition data currently unavailable.")

        with col_k2:
            st.markdown(f"**`{OUTPUT_TOPIC}` — Partition Offset Distribution**")
            if not event_topic_df.empty:
                st.dataframe(event_topic_df, width="stretch", hide_index=True)
                fig_k2 = px.bar(
                    event_topic_df,
                    x="Partition",
                    y="Retained Records",
                    title=f"Retained Messages by Partition ({OUTPUT_TOPIC})",
                    color_discrete_sequence=[ACCENT_PURPLE],
                )
                fig_k2.update_layout(height=270, paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(15,23,42,0.4)")
                st.plotly_chart(fig_k2, width="stretch")
            else:
                st.warning("Partition data currently unavailable.")

        st.markdown("### Kafka Consumer Groups")
        if groups:
            st.success(f"Active consumer groups: **{', '.join(groups)}**")
            group_rows = [
                {
                    "Consumer Group": g,
                    "Role": "AI Severity Explanation Consumer" if "agent" in g else "Streaming Engine Consumer",
                }
                for g in groups
            ]
            st.dataframe(pd.DataFrame(group_rows), width="stretch", hide_index=True)
        else:
            st.info(
                "Spark Structured Streaming tracks offsets via its checkpoint directory instead of broker-managed consumer groups. "
                "The explanation agent registers its group when active on `stock_events`."
            )

        st.info(
            "**Key-based partitioning:** Every candle is sent with `key = symbol` (e.g. `TCS.NS`). "
            "Kafka hashes the key (murmur2 % 3) so all ticks for one stock always land in the same partition, "
            "guaranteeing strict FIFO per-ticker ordering alongside 3-way parallelism."
        )

    with sub_pipe_tabs[2]:
        st.markdown("### Spark Structured Streaming Engine Mechanics")
        sp1, sp2, sp3, sp4 = st.columns(4)
        sp1.metric("Engine Status", "ACTIVE" if spark_active else "STANDBY", delta="PySpark 4.0.1")
        sp2.metric("Latest Batch", f"#{cp['latest_offset_batch']}" if cp["latest_offset_batch"] is not None else "—", delta=f"Committed #{cp['latest_commit_batch']}" if cp["latest_commit_batch"] is not None else "—")
        sp3.metric("Window / Watermark", "1m / 2m", delta="Append Mode")
        sp4.metric("Watermark (IST)", cp["watermark_ist"].split()[1] if cp["watermark_ist"] else "—", delta=cp["watermark_ist"].split()[0] if cp["watermark_ist"] else "None")

        st.markdown(
            f"""
            <div class="glass-card">
                <div style="font-size:0.95rem; font-weight:700; color:#38BDF8; margin-bottom:0.45rem;">
                    ⏱️ How 1-Minute Tumbling Windows + 2-Minute Watermark Work
                </div>
                <div style="font-size:0.88rem; color:#CBD5E1; line-height:1.62;">
                    1. <b>Event-Time Parsing:</b> Spark converts each candle's UTC ISO timestamp into <code>event_time</code>.<br>
                    2. <b>Tumbling Window:</b> <code>window(col("event_time"), "1 minute")</code> groups records into disjoint 60-second buckets — preventing double-counting of trading volume.<br>
                    3. <b>Watermarking (2 min):</b> <code>.withWatermark("event_time", "2 minutes")</code> accepts late candles up to 2 minutes behind <code>max(event_time)</code> and then evicts old window state to bound memory.<br>
                    4. <b>Anomaly Rules:</b> Emits <b>PRICE_SPIKE</b> if <code>|avg_price_change_pct| ≥ {config.PRICE_SPIKE_THRESHOLD_PCT:.1f}%</code>, else <b>VOLUME_SURGE</b> if <code>total_volume ≥ {config.VOLUME_SURGE_THRESHOLD:,}</code>.<br>
                    5. <b>Dual Sinks:</b> Emits in <code>append</code> mode to Kafka <code>{OUTPUT_TOPIC}</code> and PostgreSQL <code>stock_events</code>.
                </div>
            </div>
            """,
            unsafe_allow_html=True,
        )

        st.markdown("#### Live PySpark Streaming Logic (`streaming/spark_stream.py`)")
        st.code(
            """raw_stream = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_SERVER)
    .option("subscribe", INPUT_TOPIC)
    .option("startingOffsets", "earliest")
    .option("failOnDataLoss", "false")
    .load()
)

windowed_stock = (
    stock_stream
    .withWatermark("event_time", "2 minutes")
    .groupBy(col("symbol"), window(col("event_time"), "1 minute"))
    .agg(
        avg("open").alias("avg_open"),
        max("high").alias("window_high"),
        min("low").alias("window_low"),
        avg("close").alias("avg_close"),
        sum("volume").alias("total_volume"),
        avg("price_change_pct").alias("avg_price_change_pct"),
        count("*").alias("record_count"),
    )
)

events = (
    windowed_stock
    .withColumn("price_spike", when(abs(col("avg_price_change_pct")) >= 1.0, "PRICE_SPIKE"))
    .withColumn("volume_surge", when(col("total_volume") >= 3000, "VOLUME_SURGE"))
    .withColumn(
        "event_type",
        when(col("price_spike").isNotNull(), col("price_spike"))
        .when(col("volume_surge").isNotNull(), col("volume_surge")),
    )
    .filter(col("event_type").isNotNull())
)""",
            language="python",
        )


# ==============================================================================
# TAB 3: MARKET DATA & CANDLESTICK TERMINAL
# ==============================================================================

with tabs[2]:
    st.subheader("Market Data & Candlestick Ingestion Terminal")
    st.caption("Deep technical view of 1-minute OHLCV candles, VWAP, moving averages, volume surges, and Spark event pinpoints.")

    today_candles_all = load_candles_today(symbol="ALL", limit=1000)
    col_md1, col_md2, col_md3, col_md4, col_md5 = st.columns(5)
    col_md1.metric("Provider", current_provider.upper())
    col_md2.metric("Mode", current_mode)
    col_md3.metric("Last Fetch (IST)", to_ist_time_str(last_fetch_ts), delta=to_ist_date_str(last_fetch_ts), delta_color="off")
    col_md4.metric("Latest Candle", to_ist_time_str(latest_candle_ts), delta=to_ist_date_str(latest_candle_ts), delta_color="off")
    col_md5.metric("Today's Candles", len(today_candles_all), delta="All watchlist symbols", delta_color="normal" if not today_candles_all.empty else "off")

    tc1, tc2, tc3 = st.columns([1.8, 1.8, 2.2])
    stock_options_term = get_available_stocks()
    with tc1:
        stock_select_terminal = st.selectbox(
            "Select Stock for Terminal",
            options=stock_options_term,
            index=0,
            key="terminal_stock_selector",
        )
    with tc2:
        session_labels = [d.strftime("%d-%m-%Y") for d in candle_dates]
        term_opts = session_labels + ["Last 150 Candles (Multi-Day)", "All Stored (Up to 500)"]
        term_choice = st.selectbox(
            "Trading Session",
            options=term_opts if term_opts else ["All Stored (Up to 500)"],
            index=0,
            key="terminal_session_selector",
        )
    with tc3:
        ov1, ov2, ov3 = st.columns(3)
        with ov1:
            t_show_ema = st.checkbox("EMA 5/15", value=True, key="term_ema")
        with ov2:
            t_show_sma = st.checkbox("SMA-20", value=True, key="term_sma")
        with ov3:
            t_show_vwap = st.checkbox("VWAP", value=True, key="term_vwap")

    term_cat = False
    if term_choice in session_labels:
        chosen_date = candle_dates[session_labels.index(term_choice)]
        candles_raw_term = load_candles_for_date(chosen_date, stock_select_terminal, limit=1000)
    elif "150" in term_choice:
        candles_raw_term = load_candles(stock_select_terminal, limit=150)
        term_cat = True
    else:
        candles_raw_term = load_candles(stock_select_terminal, limit=500)
        term_cat = True

    if not candles_raw_term.empty:
        candles_terminal = enrich_candles_indicators(candles_raw_term)
        if not term_cat and candles_terminal["ts_utc"].dt.tz_convert(IST).dt.date.nunique() > 1:
            term_cat = True
        term_ev = filter_events_for_candles(events, stock_select_terminal, candles_terminal)
        t_sp = int((term_ev["event_type"] == "PRICE_SPIKE").sum()) if not term_ev.empty else 0
        t_sg = int((term_ev["event_type"] == "VOLUME_SURGE").sum()) if not term_ev.empty else 0

        render_ohlc_strip(candles_terminal, t_sp, t_sg)
        fig_term = build_candlestick_figure(
            candles_terminal,
            term_ev,
            use_category_axis=term_cat,
            show_ema=t_show_ema,
            show_sma=t_show_sma,
            show_vwap=t_show_vwap,
            height=560,
        )
        st.plotly_chart(fig_term, width="stretch")

        st.markdown("### 📜 Raw Ingested Candle Stream (`stock_candles`)")
        disp_c = candles_terminal.copy()
        disp_c["ts_ist"] = disp_c["ts_utc"].apply(to_ist_label)
        disp_c["move_pct"] = disp_c["pct_move"].apply(lambda v: f"{v:+.3f}%" if pd.notna(v) else "—")
        st.dataframe(
            disp_c.sort_values("ts_utc", ascending=False)[
                ["symbol", "ts_ist", "open", "high", "low", "close", "move_pct", "volume", "source_mode"]
            ].rename(
                columns={
                    "symbol": "Symbol",
                    "ts_ist": "Timestamp (IST)",
                    "open": "Open (₹)",
                    "high": "High (₹)",
                    "low": "Low (₹)",
                    "close": "Close (₹)",
                    "move_pct": "1m Δ%",
                    "volume": "Volume",
                    "source_mode": "Source Mode",
                }
            ),
            width="stretch",
            hide_index=True,
        )
    else:
        st.info("No candle data available for the selected stock and session.")


# ==============================================================================
# TAB 4: EVENT DETECTION & ANOMALY LAB
# ==============================================================================

with tabs[3]:
    st.subheader("Event Detection & Anomaly Space Analytics")
    st.caption("Threshold rules, 2D feature space quadrants, time-series intensity, and per-stock anomaly profiles.")

    if not events.empty:
        ev_all = events.copy()
        ev_all["_utc"] = to_utc_series(ev_all["event_start"])
        ev_all["_ist_date"] = ev_all["_utc"].dt.tz_convert(IST).dt.date
        ev_all["_ist_label"] = ev_all["event_start"].apply(to_ist_label)

        af1, af2, af3 = st.columns([1.8, 1.5, 2.0])
        with af1:
            anom_scope = st.selectbox(
                "Analysis Scope",
                options=["Today (IST)", "Latest Detection Date", "Last 7 Days", "All Stored Events"],
                index=0 if latest_event_is_today else 1,
                key="anom_scope_selector",
            )
        with af2:
            log_vol = st.checkbox("Log Scale (Volume Axis)", value=True, key="anom_log_vol")
        with af3:
            st.caption(
                f"Filtering out older replay runs keeps the live quadrant focused. "
                f"Stored dates range from **{to_ist_date_str(ev_all['_utc'].min())}** to **{to_ist_date_str(ev_all['_utc'].max())}**."
            )

        if anom_scope == "Today (IST)":
            ev_scope = ev_all[ev_all["_ist_date"] == today_ist_date()].copy()
        elif anom_scope == "Latest Detection Date":
            ev_scope = ev_all[ev_all["_ist_date"] == ev_all["_ist_date"].max()].copy()
        elif anom_scope == "Last 7 Days":
            cutoff = today_ist_date() - timedelta(days=7)
            ev_scope = ev_all[ev_all["_ist_date"] >= cutoff].copy()
        else:
            ev_scope = ev_all.copy()

        if ev_scope.empty:
            st.info(f"No events in scope **{anom_scope}**. Switch scope to **Latest Detection Date** or **All Stored Events**.")
        else:
            spikes_df = ev_scope[ev_scope["event_type"] == "PRICE_SPIKE"]
            surges_df = ev_scope[ev_scope["event_type"] == "VOLUME_SURGE"]

            # Rule explanation cards
            rc1, rc2 = st.columns(2)
            with rc1:
                max_move = ev_scope["avg_price_change_pct"].abs().max() if not ev_scope.empty else 0.0
                top_move_sym = ev_scope.loc[ev_scope["avg_price_change_pct"].abs().idxmax(), "symbol"] if not ev_scope.empty else "—"
                st.markdown(
                    f"""
                    <div class="glass-card" style="border-left:4px solid #EF4444;">
                        <div class="glass-card-header">
                            <span>🔥 Price Spike Rule</span>
                            <span class="status-badge badge-err">{len(spikes_df)} hits</span>
                        </div>
                        <div style="font-size:0.86rem; color:#CBD5E1; line-height:1.5;">
                            Triggers when Spark's 1-minute window has <code>|avg_price_change_pct| ≥ {config.PRICE_SPIKE_THRESHOLD_PCT:.1f}%</code>.<br>
                            Largest move in scope: <b>{max_move:.3f}%</b> on <b>{top_move_sym}</b>.
                        </div>
                    </div>
                    """,
                    unsafe_allow_html=True,
                )
            with rc2:
                peak_vol = int(ev_scope["total_volume"].max()) if not ev_scope.empty else 0
                avg_vol = int(ev_scope["total_volume"].mean()) if not ev_scope.empty else 0
                st.markdown(
                    f"""
                    <div class="glass-card" style="border-left:4px solid #38BDF8;">
                        <div class="glass-card-header">
                            <span>⚡ Volume Surge Rule</span>
                            <span class="status-badge badge-info">{len(surges_df)} hits</span>
                        </div>
                        <div style="font-size:0.86rem; color:#CBD5E1; line-height:1.5;">
                            Triggers when <code>sum(volume) ≥ {config.VOLUME_SURGE_THRESHOLD:,}</code> in a 1-minute tumbling window.
                            Peak: <b>{peak_vol:,}</b> · Avg: <b>{avg_vol:,}</b>.
                            Large-cap NSE stocks frequently cross 3,000/min, so the AI layer compares volume against a rolling baseline to score severity.
                        </div>
                    </div>
                    """,
                    unsafe_allow_html=True,
                )

            st.markdown("### 🎯 2D Anomaly Feature Space (Volume vs Price Change %)")
            fig_scatter = px.scatter(
                ev_scope,
                x="total_volume",
                y="avg_price_change_pct",
                color="event_type",
                color_discrete_map={"PRICE_SPIKE": ACCENT_RED, "VOLUME_SURGE": ACCENT_BLUE},
                hover_data={"symbol": True, "_ist_label": True, "avg_close": ":,.2f", "total_volume": ":,", "avg_price_change_pct": ":+.3f", "record_count": True},
                labels={
                    "total_volume": "Total Window Volume",
                    "avg_price_change_pct": "Average Price Change (%)",
                    "event_type": "Detection Rule",
                    "_ist_label": "Window (IST)",
                },
                log_x=log_vol,
            )
            fig_scatter.add_vline(
                x=config.VOLUME_SURGE_THRESHOLD,
                line_width=1.8,
                line_dash="dash",
                line_color=ACCENT_BLUE,
                annotation_text=f"Vol Threshold ({config.VOLUME_SURGE_THRESHOLD:,})",
                annotation_position="top left",
            )
            fig_scatter.add_hline(
                y=config.PRICE_SPIKE_THRESHOLD_PCT,
                line_width=1.8,
                line_dash="dash",
                line_color=ACCENT_RED,
                annotation_text=f"+{config.PRICE_SPIKE_THRESHOLD_PCT:.1f}% Spike",
                annotation_position="bottom right",
            )
            fig_scatter.add_hline(
                y=-config.PRICE_SPIKE_THRESHOLD_PCT,
                line_width=1.8,
                line_dash="dash",
                line_color=ACCENT_RED,
                annotation_text=f"-{config.PRICE_SPIKE_THRESHOLD_PCT:.1f}% Drop",
                annotation_position="top right",
            )
            fig_scatter.update_layout(
                height=440,
                paper_bgcolor="rgba(0,0,0,0)",
                plot_bgcolor="rgba(15, 23, 42, 0.42)",
                xaxis=dict(gridcolor="#1E293B"),
                yaxis=dict(gridcolor="#1E293B"),
                margin=dict(l=40, r=30, t=25, b=30),
            )
            st.plotly_chart(fig_scatter, width="stretch")

            # Timeline of detections
            st.markdown("### 🕒 Detection Intensity Over Time")
            tl_df = ev_scope.copy()
            if tl_df["_ist_date"].nunique() > 1:
                tl_df["bucket"] = tl_df["_utc"].dt.tz_convert(IST).dt.strftime("%Y-%m-%d")
                bucket_lbl = "Date (IST)"
            else:
                tl_df["bucket"] = tl_df["_utc"].dt.tz_convert(IST).dt.strftime("%H:%M")
                bucket_lbl = "Minute (IST)"
            tl_counts = tl_df.groupby(["bucket", "event_type"]).size().reset_index(name="Count").sort_values("bucket")
            fig_tl = px.bar(
                tl_counts,
                x="bucket",
                y="Count",
                color="event_type",
                color_discrete_map={"PRICE_SPIKE": ACCENT_RED, "VOLUME_SURGE": ACCENT_BLUE},
                labels={"bucket": bucket_lbl, "event_type": "Detection Type"},
                title=f"Events Emitted per {bucket_lbl}",
            )
            fig_tl.update_layout(height=300, paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(15, 23, 42, 0.4)")
            st.plotly_chart(fig_tl, width="stretch")

            col_a1, col_a2 = st.columns(2)
            with col_a1:
                st.markdown("#### Event Count by Stock (Stacked by Rule)")
                sym_counts = ev_scope.groupby(["symbol", "event_type"]).size().reset_index(name="Count")
                fig_bar_sym = px.bar(
                    sym_counts,
                    x="symbol",
                    y="Count",
                    color="event_type",
                    color_discrete_map={"PRICE_SPIKE": ACCENT_RED, "VOLUME_SURGE": ACCENT_BLUE},
                    labels={"symbol": "Symbol", "event_type": "Rule"},
                )
                fig_bar_sym.update_layout(height=310, paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(15, 23, 42, 0.4)")
                st.plotly_chart(fig_bar_sym, width="stretch")

            with col_a2:
                st.markdown("#### Event Type Breakdown")
                type_counts = ev_scope["event_type"].value_counts().reset_index()
                type_counts.columns = ["Event Type", "Count"]
                fig_pie_type = px.pie(
                    type_counts,
                    names="Event Type",
                    values="Count",
                    hole=0.48,
                    color="Event Type",
                    color_discrete_map={"PRICE_SPIKE": ACCENT_RED, "VOLUME_SURGE": ACCENT_BLUE},
                )
                fig_pie_type.update_layout(height=310, paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(15, 23, 42, 0.4)")
                st.plotly_chart(fig_pie_type, width="stretch")

            st.markdown("#### Per-Stock Anomaly Summary")
            summary_tbl = (
                ev_scope.groupby("symbol")
                .agg(
                    total_events=("id", "count"),
                    price_spikes=("event_type", lambda s: int((s == "PRICE_SPIKE").sum())),
                    volume_surges=("event_type", lambda s: int((s == "VOLUME_SURGE").sum())),
                    avg_vol=("total_volume", "mean"),
                    max_vol=("total_volume", "max"),
                    max_abs_move=("avg_price_change_pct", lambda s: s.abs().max()),
                )
                .reset_index()
            )
            summary_tbl["avg_vol"] = summary_tbl["avg_vol"].round(0).astype(int).map(lambda x: f"{x:,}")
            summary_tbl["max_vol"] = summary_tbl["max_vol"].astype(int).map(lambda x: f"{x:,}")
            summary_tbl["max_abs_move"] = summary_tbl["max_abs_move"].map(lambda x: f"{x:.3f}%")
            st.dataframe(
                summary_tbl.rename(
                    columns={
                        "symbol": "Symbol",
                        "total_events": "Total",
                        "price_spikes": "Price Spikes",
                        "volume_surges": "Volume Surges",
                        "avg_vol": "Avg Vol",
                        "max_vol": "Peak Vol",
                        "max_abs_move": "Max |Δ|%",
                    }
                ),
                width="stretch",
                hide_index=True,
            )

            st.markdown("#### Distribution of Window Price Movements")
            fig_hist = px.histogram(
                ev_scope,
                x="avg_price_change_pct",
                color="event_type",
                nbins=35,
                marginal="box",
                color_discrete_map={"PRICE_SPIKE": ACCENT_RED, "VOLUME_SURGE": ACCENT_BLUE},
                labels={"avg_price_change_pct": "Avg Price Change (%)"},
            )
            fig_hist.update_layout(height=300, paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(15, 23, 42, 0.4)")
            st.plotly_chart(fig_hist, width="stretch")
    else:
        st.info("No events detected yet. Run Spark Structured Streaming to start detecting market anomalies.")


# ==============================================================================
# TAB 5: AI INVESTIGATION
# ==============================================================================

with tabs[4]:
    st.subheader("AI Investigation & Severity Explanation")
    st.caption(
        "Spark detects the event. Python assigns deterministic severity (LOW, MEDIUM, HIGH, or CRITICAL). "
        "The local Ollama model then explains why that severity fits the numerical evidence."
    )

    total_inv = len(investigations)
    comp_inv = int((investigations["investigation_status"] == "COMPLETED").sum()) if total_inv else 0
    proc_inv = int((investigations["investigation_status"] == "PROCESSING").sum()) if total_inv else 0
    pend_inv = int((investigations["investigation_status"] == "PENDING").sum()) if total_inv else 0
    fail_inv = int((investigations["investigation_status"] == "FAILED").sum()) if total_inv else 0

    i1, i2, i3, i4, i5 = st.columns(5)
    i1.metric("Spark Events", len(events))
    i2.metric("Completed", comp_inv, delta="With AI explanation", delta_color="normal")
    i3.metric("In Queue", proc_inv + pend_inv, delta="Processing / Pending", delta_color="off")
    i4.metric("Failed", fail_inv, delta="Check Ollama RAM / status", delta_color="inverse" if fail_inv else "off")
    i5.metric("Local Model", config.OLLAMA_MODEL, delta=config.AI_PROVIDER.upper(), delta_color="off")

    if not investigations.empty:
        ic1, ic2 = st.columns(2)
        with ic1:
            sev_order = ["LOW", "MEDIUM", "HIGH", "CRITICAL"]
            sev_counts = investigations["severity"].fillna("UNSCORED").value_counts().reset_index()
            sev_counts.columns = ["Severity", "Count"]
            fig_sev = px.bar(
                sev_counts,
                x="Severity",
                y="Count",
                color="Severity",
                color_discrete_map={
                    "LOW": ACCENT_GREEN,
                    "MEDIUM": ACCENT_AMBER,
                    "HIGH": "#F97316",
                    "CRITICAL": ACCENT_RED,
                    "UNSCORED": MUTED_COLOR,
                },
                category_orders={"Severity": sev_order + ["UNSCORED"]},
                title="Deterministic Severity Distribution",
            )
            fig_sev.update_layout(height=250, paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(15,23,42,0.4)", showlegend=False)
            st.plotly_chart(fig_sev, width="stretch")

        with ic2:
            st_counts = investigations["investigation_status"].value_counts().reset_index()
            st_counts.columns = ["Status", "Count"]
            fig_st = px.pie(
                st_counts,
                names="Status",
                values="Count",
                hole=0.46,
                color="Status",
                color_discrete_map={
                    "COMPLETED": ACCENT_GREEN,
                    "PROCESSING": ACCENT_BLUE,
                    "PENDING": ACCENT_AMBER,
                    "FAILED": ACCENT_RED,
                },
                title="Investigation Pipeline Status",
            )
            fig_st.update_layout(height=250, paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(15,23,42,0.4)")
            st.plotly_chart(fig_st, width="stretch")

        st.markdown("### 🕵️ Investigation Explorer")
        status_filter = st.selectbox(
            "Filter by Status",
            options=["ALL", "COMPLETED", "PROCESSING", "PENDING", "FAILED"],
            index=0,
            key="ai_status_filter",
        )

        p_map = {"COMPLETED": 0, "PROCESSING": 1, "PENDING": 2, "FAILED": 3}
        display_inv = investigations.copy()
        if status_filter != "ALL":
            display_inv = display_inv[display_inv["investigation_status"] == status_filter]
        display_inv["_priority"] = display_inv["investigation_status"].map(p_map).fillna(4)
        display_inv = display_inv.sort_values(["_priority", "investigation_id"], ascending=[True, False]).drop(columns=["_priority"])

        if display_inv.empty:
            st.info(f"No investigations with status `{status_filter}`.")
        else:
            inv_options = [
                f"#{row.investigation_id} | {row.symbol} | {row.event_type} | {row.investigation_status} | Severity: {row.severity or '—'}"
                for row in display_inv.itertuples()
            ]
            selected_inv_str = st.selectbox(
                "Select an Investigation to Inspect",
                options=inv_options,
                index=0,
                key="ai_dossier_selector",
            )
            if selected_inv_str:
                sel_id = int(selected_inv_str.split("|", 1)[0].replace("#", "").strip())
                inv_row = display_inv[display_inv["investigation_id"] == sel_id].iloc[0]

                spark_match = (
                    events[events["id"] == inv_row.get("event_id")]
                    if not events.empty and pd.notna(inv_row.get("event_id"))
                    else pd.DataFrame()
                )
                evidence_data = inv_row.get("evidence")
                if not isinstance(evidence_data, dict):
                    evidence_data = {}

                severity_val = inv_row.get("severity") or "UNSCORED"
                sev_color = {
                    "CRITICAL": "#EF4444",
                    "HIGH": "#F97316",
                    "MEDIUM": "#FBBF24",
                    "LOW": "#10B981",
                }.get(severity_val, "#94A3B8")

                st.markdown(
                    f"""
                    <div class="glass-card" style="border-left: 4px solid {sev_color};">
                        <div style="display:flex; justify-content:space-between; align-items:center; flex-wrap:wrap; gap:0.5rem;">
                            <div>
                                <span style="font-size:1.12rem; font-weight:800; color:#FFFFFF;">
                                    Investigation #{inv_row['investigation_id']} — {inv_row['symbol']}
                                </span>
                                <span style="color:#94A3B8; font-size:0.84rem; margin-left:0.45rem;">
                                    ({inv_row['event_type']} · {to_ist_label(inv_row.get('event_start'))})
                                </span>
                            </div>
                            <div style="display:flex; gap:0.45rem; align-items:center;">
                                <span class="status-badge" style="background:{sev_color}22; color:{sev_color}; border:1px solid {sev_color}55;">
                                    SEVERITY: {severity_val}
                                </span>
                                <span class="status-badge badge-info">
                                    CONFIDENCE: {inv_row.get('confidence') or 'LOW'}
                                </span>
                                <span class="status-badge {'badge-ok' if inv_row['investigation_status'] == 'COMPLETED' else ('badge-err' if inv_row['investigation_status'] == 'FAILED' else 'badge-warn')}">
                                    {inv_row['investigation_status']}
                                </span>
                            </div>
                        </div>
                    </div>
                    """,
                    unsafe_allow_html=True,
                )

                d1, d2, d3, d4 = st.columns(4)
                d1.metric(
                    "Spark Event Volume",
                    f"{int(round(float(spark_match.iloc[0]['total_volume']))):,}" if not spark_match.empty else "—",
                )
                d2.metric(
                    "Spark Price Change",
                    f"{float(spark_match.iloc[0]['avg_price_change_pct']):+.3f}%" if not spark_match.empty else "—",
                )
                d3.metric(
                    "Volume Ratio vs Baseline",
                    f"{float(inv_row['volume_ratio']):.2f}x" if pd.notna(inv_row.get("volume_ratio")) else "Baseline N/A",
                )
                d4.metric(
                    "Prior Events (Symbol)",
                    int(inv_row["previous_event_count"]) if pd.notna(inv_row.get("previous_event_count")) else 0,
                )

                criteria = (evidence_data.get("severity") or {}).get("criteria") or []
                if criteria:
                    st.markdown("#### Deterministic Severity Criteria")
                    for line in criteria:
                        st.write(f"- {line}")

                st.markdown("#### AI Explanation")
                if inv_row["investigation_status"] == "COMPLETED":
                    st.markdown(
                        f"""
                        <div class="glass-card" style="background:rgba(30, 41, 59, 0.42);">
                            <div style="font-size:0.93rem; color:#F1F5F9; line-height:1.62;">
                                {inv_row.get('investigation_summary') or 'Explanation completed.'}
                            </div>
                        </div>
                        """,
                        unsafe_allow_html=True,
                    )
                else:
                    st.warning(
                        f"Investigation status: **{inv_row['investigation_status']}**. "
                        f"Detail: {inv_row.get('error_message') or 'Waiting for Ollama explanation consumer.'}"
                    )

                tool_trace = evidence_data.get("tool_trace") or []
                if tool_trace:
                    st.markdown("#### 🛠️ Supporting SQL / Python Evidence Trace")
                    for item in tool_trace:
                        t_step = item.get("step")
                        t_name = item.get("tool")
                        with st.expander(f"Step {t_step}: `{t_name}`", expanded=False):
                            st.json({"Arguments": item.get("arguments") or {}, "Result": item.get("result") or {}})
                else:
                    st.info("No tool evidence recorded for this investigation.")
    else:
        st.info("No investigations in database yet. Start `python agent/consumer.py` with Spark running.")


# ==============================================================================
# TAB 6: FAULT TOLERANCE & RECOVERY DIAGNOSTICS
# ==============================================================================

with tabs[5]:
    st.subheader("Fault Tolerance & State Recovery Diagnostics")
    st.caption("Live inspection of BOTH Spark WAL checkpoints (Kafka sink + PostgreSQL sink), committed offsets, and recovery guarantees.")

    st.success(
        "🛡️ **Fault Tolerance Guarantee:** RTSED maintains dual persistent Write-Ahead Log (WAL) "
        "checkpoints plus `failOnDataLoss=false` so restarting Spark after a crash or Kafka segment expiration "
        "restores cleanly from the newest valid offsets without crashing."
    )

    fc1, fc2, fc3, fc4 = st.columns(4)
    fc1.metric("Kafka CP Batch", f"#{cp['latest_offset_batch']}" if cp["latest_offset_batch"] is not None else "MISSING", delta=f"{cp['file_count']} files")
    fc2.metric("Postgres CP Batch", f"#{cp_pg['latest_offset_batch']}" if cp_pg["latest_offset_batch"] is not None else "MISSING", delta=f"{cp_pg['file_count']} files")
    fc3.metric("WAL Offsets & Commits", "VERIFIED" if (cp["offsets"] and cp["commits"]) else "MISSING")
    fc4.metric("State Store", "VERIFIED" if cp["state"] else "MISSING")

    st.markdown("### 📂 Dual Persistent Checkpoint Inspection")
    cp_rows = [
        ["Kafka Sink Checkpoint", str(CHECKPOINT_PATH), f"Batch #{cp['latest_offset_batch']} (Committed #{cp['latest_commit_batch']})", cp["watermark_ist"] or "—", cp["modified"] or "—", "✅ Present" if cp["exists"] else "❌ Missing"],
        ["PostgreSQL Sink Checkpoint", str(CHECKPOINT_POSTGRES_PATH), f"Batch #{cp_pg['latest_offset_batch']} (Committed #{cp_pg['latest_commit_batch']})", cp_pg["watermark_ist"] or "—", cp_pg["modified"] or "—", "✅ Present" if cp_pg["exists"] else "❌ Missing"],
        ["Kafka Sink · offsets/", str(CHECKPOINT_PATH / "offsets"), "Kafka starting/ending offsets per micro-batch", "—", cp["modified"] or "—", "✅ Present" if cp["offsets"] else "❌ Missing"],
        ["Kafka Sink · commits/", str(CHECKPOINT_PATH / "commits"), "Micro-batch commit markers", "—", cp["modified"] or "—", "✅ Present" if cp["commits"] else "❌ Missing"],
        ["Kafka Sink · state/", str(CHECKPOINT_PATH / "state"), "Windowed aggregation state store", "—", cp["modified"] or "—", "✅ Present" if cp["state"] else "❌ Missing"],
    ]
    st.dataframe(
        pd.DataFrame(cp_rows, columns=["Component", "Location", "Batch / Detail", "Watermark (IST)", "Last Updated (IST)", "Status"]),
        width="stretch",
        hide_index=True,
    )

    if cp["topic_offsets"] or cp_pg["topic_offsets"]:
        st.markdown("### 🧾 Last Checkpointed Kafka Offsets")
        oc1, oc2 = st.columns(2)
        with oc1:
            st.caption("Kafka sink checkpoint (`streaming/checkpoint`)")
            st.json(cp["topic_offsets"] or {})
        with oc2:
            st.caption("PostgreSQL sink checkpoint (`streaming/checkpoint_postgres`)")
            st.json(cp_pg["topic_offsets"] or {})

    st.markdown(
        """
        <div class="glass-card">
            <div style="font-weight:700; color:#38BDF8; font-size:1.0rem; margin-bottom:0.4rem;">
                🔁 Verified Crash &amp; Recovery Workflow
            </div>
            <div style="font-size:0.87rem; color:#CBD5E1; line-height:1.6;">
                1. <b>Normal Streaming:</b> Producer writes candles → Spark aggregates 1m tumbling windows → saves offsets &amp; commits in WAL checkpoints.<br>
                2. <b>Simulated Crash:</b> Spark process stops abruptly mid-stream.<br>
                3. <b>Restart Execution:</b> Spark restarts using the exact same checkpoint folders.<br>
                4. <b>Log Retention Resilience:</b> With <code>failOnDataLoss=false</code>, if old Kafka segments expired during downtime, Spark cleanly advances to the earliest retained live offset instead of crashing with <code>OffsetOutOfRangeException</code>.
            </div>
        </div>
        """,
        unsafe_allow_html=True,
    )


# ==============================================================================
# TAB 7: RVCE VIVA & SIMULATION LAB
# ==============================================================================

with tabs[6]:
    st.subheader("🎓 RVCE Academic Viva & Interactive Simulation Lab")
    st.caption("Simulate threshold sensitivity on real stored candles, review viva questions, and inspect run commands.")

    viva_sub_tabs = st.tabs(
        [
            "🧪 Interactive Threshold Sandbox",
            "📖 Viva Q&A Defense Guide",
            "📋 4-Terminal Run Commands",
            "🏛️ Course AI372IA Syllabus Map",
        ]
    )

    with viva_sub_tabs[0]:
        st.markdown("### 🧪 Live Anomaly Threshold Simulation Sandbox")
        sim_c1, sim_c2, sim_c3 = st.columns([1.4, 1.4, 1.2])
        with sim_c1:
            sim_price_thresh = st.slider(
                "Price Spike Threshold (%)",
                min_value=0.1,
                max_value=5.0,
                value=float(config.PRICE_SPIKE_THRESHOLD_PCT),
                step=0.1,
            )
        with sim_c2:
            sim_vol_thresh = st.slider(
                "Volume Surge Threshold",
                min_value=500,
                max_value=25000,
                value=int(config.VOLUME_SURGE_THRESHOLD),
                step=500,
            )
        with sim_c3:
            sim_scope = st.selectbox("Candle Dataset", options=["Today (IST)", "Last 500 Candles"], index=0, key="sim_scope")

        sim_raw = load_candles_today(symbol="ALL", limit=1000) if sim_scope == "Today (IST)" else load_candles(symbol="ALL", limit=500)
        if sim_raw.empty and sim_scope == "Today (IST)":
            sim_raw = load_candles(symbol="ALL", limit=500)
            st.caption("No candles recorded for today yet; using the most recent 500 stored candles.")

        if not sim_raw.empty:
            sim_df = sim_raw.copy()
            sim_df["pct_move"] = ((sim_df["close"] - sim_df["open"]) / sim_df["open"].replace(0, pd.NA)) * 100.0
            is_spike = sim_df["pct_move"].abs() >= sim_price_thresh
            is_surge = sim_df["volume"] >= sim_vol_thresh
            sim_df["sim_label"] = "NORMAL"
            sim_df.loc[is_surge & ~is_spike, "sim_label"] = "VOLUME_SURGE"
            sim_df.loc[is_spike & ~is_surge, "sim_label"] = "PRICE_SPIKE"
            sim_df.loc[is_spike & is_surge, "sim_label"] = "BOTH"

            sc1, sc2, sc3, sc4 = st.columns(4)
            sc1.metric("Candles Evaluated", len(sim_df))
            sc2.metric("Simulated Spikes", int(is_spike.sum()), delta=f"|Δ| ≥ {sim_price_thresh:.1f}%")
            sc3.metric("Simulated Surges", int(is_surge.sum()), delta=f"Vol ≥ {sim_vol_thresh:,}")
            sc4.metric("Dual Triggers (Both)", int((is_spike & is_surge).sum()))

            fig_sim = px.scatter(
                sim_df,
                x="volume",
                y="pct_move",
                color="sim_label",
                color_discrete_map={
                    "NORMAL": "#475569",
                    "VOLUME_SURGE": ACCENT_BLUE,
                    "PRICE_SPIKE": ACCENT_RED,
                    "BOTH": ACCENT_AMBER,
                },
                hover_data=["symbol", "close", "volume"],
                labels={"volume": "Candle Volume", "pct_move": "1m Price Move (%)", "sim_label": "Classification"},
                log_x=True,
                title="Live Threshold Simulation Preview",
            )
            fig_sim.add_vline(x=sim_vol_thresh, line_dash="dash", line_color=ACCENT_BLUE)
            fig_sim.add_hline(y=sim_price_thresh, line_dash="dash", line_color=ACCENT_RED)
            fig_sim.add_hline(y=-sim_price_thresh, line_dash="dash", line_color=ACCENT_RED)
            fig_sim.update_layout(height=360, paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(15,23,42,0.4)")
            st.plotly_chart(fig_sim, width="stretch")
        else:
            st.info("No candle data available to simulate against.")

    with viva_sub_tabs[1]:
        st.markdown("### 📖 Stream Processing Analytics Viva Q&A")
        viva_qa = [
            (
                "Q1. Why use a 1-minute Tumbling Window instead of a Sliding Window?",
                "A tumbling window partitions time into disjoint 60-second buckets. That avoids double-counting trading volume and aligns exactly with exchange 1-minute OHLCV candles.",
            ),
            (
                "Q2. How does the 2-minute Watermark handle late-arriving data?",
                "`.withWatermark('event_time', '2 minutes')` accepts candles arriving up to 2 minutes behind the current max event time and drops older state afterward, bounding memory growth.",
            ),
            (
                "Q3. How does Kafka guarantee FIFO ordering per stock?",
                "The producer sets `key = symbol`. Kafka hashes the key across 3 partitions (murmur2), so all records for one ticker always route to the same partition in strict order.",
            ),
            (
                "Q4. Why decouple the AI explanation layer from Spark?",
                "Local LLMs take seconds per event while Spark operates at sub-second streaming cadence. Consuming `stock_events` in a separate consumer group prevents LLM latency from stalling stream detection.",
            ),
            (
                "Q5. How is severity scoring kept reliable (no hallucinations)?",
                "Python deterministically calculates LOW/MEDIUM/HIGH/CRITICAL from volume ratio and price movement first. Ollama only receives those ground-truth numbers and writes a concise explanation without altering the score.",
            ),
            (
                "Q6. How does RTSED handle crashes and Kafka log expiration?",
                "Spark persists offsets, commits, and aggregation state in two checkpoint directories (`streaming/checkpoint` and `streaming/checkpoint_postgres`). `failOnDataLoss=false` lets it recover cleanly even if old Kafka segments expired.",
            ),
        ]
        for q, a in viva_qa:
            st.markdown(
                f'<div class="viva-box"><div class="viva-q">{q}</div><div class="viva-a">{a}</div></div>',
                unsafe_allow_html=True,
            )

    with viva_sub_tabs[2]:
        st.markdown("### 💻 4-Terminal Live Demonstration Guide")
        st.code(
            """# TERMINAL 1: APACHE SPARK STRUCTURED STREAMING
.\\.venv\\Scripts\\Activate.ps1
$env:HADOOP_HOME="C:\\hadoop"
$env:PATH="$env:HADOOP_HOME\\bin;$env:PATH"
python streaming/spark_stream.py

# TERMINAL 2: MARKET DATA PRODUCER (choose one)
python producer/producer.py            # Live Yahoo Finance (market hours)
# python producer/demo_replay.py       # Cached genuine candles (after hours)
# python producer/historical_replay.py # Historical NSE archive replay

# TERMINAL 3: AI SEVERITY EXPLANATION CONSUMER
.\\.venv\\Scripts\\Activate.ps1
python agent/consumer.py

# TERMINAL 4: STREAMLIT DASHBOARD
.\\.venv\\Scripts\\Activate.ps1
streamlit run dashboard/dashboard.py""",
            language="powershell",
        )

    with viva_sub_tabs[3]:
        st.markdown("### 🏛️ RVCE Syllabus Coverage (Course AI372IA)")
        st.markdown(
            """
            | Unit | Course Module | RTSED Implementation |
            |---|---|---|
            | **Unit 1** | Stream Processing Fundamentals | End-to-end event-driven pipeline from ingestion to live UI |
            | **Unit 2** | Distributed Ingestion & Message Queues | Apache Kafka 4.0.1, 3 partitions, symbol-key routing |
            | **Unit 3** | Stream Computing Engines | Apache Spark Structured Streaming 4.0.1 (PySpark) |
            | **Unit 4** | Windowing, State & Watermarking | 1-minute tumbling windows, 2-minute watermark eviction |
            | **Unit 5** | Fault Tolerance & Sinks | Dual WAL checkpoints, `failOnDataLoss=false`, PostgreSQL 16 |
            | **Extension** | AI Severity Explanation | Deterministic scorer + decoupled Ollama consumer |
            """
        )


# ==============================================================================
# AUTO REFRESH LOOP
# ==============================================================================

if live_mode:
    time.sleep(refresh_rate)
    st.rerun()

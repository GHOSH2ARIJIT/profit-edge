"""
ProfitEdge AI Ultra v3.1 — Time Utilities
==========================================
All time operations use IST (Asia/Kolkata).
Pure utility functions — no state, no I/O.
"""

import time
from datetime import datetime, time as dt_time

import pytz

from profitedge import config

# ─── IST timezone (single instance, reused everywhere) ────────────────────────
IST_TZ = pytz.timezone("Asia/Kolkata")


def now_ist() -> datetime:
    """Current datetime in IST."""
    return datetime.now(IST_TZ)


def ist_time_str(dt: datetime) -> str:
    """Format datetime as 'HH:MM:SS' in IST."""
    if dt.tzinfo is None:
        dt = IST_TZ.localize(dt)
    else:
        dt = dt.astimezone(IST_TZ)
    return dt.strftime("%H:%M:%S")


def ist_date_str(dt: datetime) -> str:
    """Format datetime as 'YYYY-MM-DD' in IST (for daily resets)."""
    if dt.tzinfo is None:
        dt = IST_TZ.localize(dt)
    else:
        dt = dt.astimezone(IST_TZ)
    return dt.strftime("%Y-%m-%d")


def is_within_session(start_str: str, end_str: str) -> bool:
    """Return True if current IST time is within [start_str, end_str] inclusive.

    Args:
        start_str: 'HH:MM' format start time
        end_str: 'HH:MM' format end time
    """
    current = now_ist().time()
    start = parse_hhmm(start_str)
    end = parse_hhmm(end_str)
    return start <= current <= end


def get_current_phase() -> str:
    """Return the active phase key from config.PHASE_WINDOWS, or 'OUTSIDE'.

    Phases are checked in definition order. First matching window wins.
    """
    current = now_ist().time()
    for phase_name, (start_str, end_str) in config.PHASE_WINDOWS.items():
        start = parse_hhmm(start_str)
        end = parse_hhmm(end_str)
        if start <= current <= end:
            return phase_name
    return "OUTSIDE"


def minutes_since(past_ts: float) -> float:
    """Decimal minutes since a Unix epoch timestamp."""
    if past_ts <= 0:
        return 0.0
    return (time.time() - past_ts) / 60.0


def seconds_since(past_ts: float) -> float:
    """Decimal seconds since a Unix epoch timestamp."""
    if past_ts <= 0:
        return 0.0
    return time.time() - past_ts


def epoch_now() -> float:
    """Current Unix epoch timestamp (float)."""
    return time.time()


def parse_hhmm(s: str) -> dt_time:
    """Parse 'HH:MM' string into a datetime.time object."""
    parts = s.strip().split(":")
    return dt_time(int(parts[0]), int(parts[1]))


def spread_bps(best_bid: float, best_ask: float) -> float:
    """Compute bid-ask spread in basis points.

    Formula: ((best_ask - best_bid) / best_bid) * 10000
    Returns 0.0 if best_bid <= 0.
    """
    if best_bid <= 0:
        return 0.0
    return ((best_ask - best_bid) / best_bid) * 10_000

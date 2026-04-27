"""
ProfitEdge AI Ultra v3.1 — Event Calendar
==========================================
- Systemic Risk Days: Block ALL new entries on RBI MPC, Budget, etc.
- Stock-Level Events: Boost confidence for stocks with results/corporate actions.
  On event days, OBI + RVOL thresholds are loosened 15% for the announcing stock.
"""

import datetime
import logging

import requests

logger = logging.getLogger(__name__)

# ── SYSTEMIC RISK DAYS — block trading (macro, not stock-specific) ─────────────
# These cause correlated moves across ALL stocks, making ORB unreliable.
# Update these dates every quarter.
SYSTEMIC_BLOCK_DATES = {
    "2026-06-06": "RBI MPC Policy",
    "2026-08-08": "RBI MPC Policy",
    "2026-02-01": "Union Budget",
    # Add quarterly advance tax dates, index rebalance dates, etc.
}

# ── STOCK-LEVEL EVENT TYPES (from NSE announcements) ──────────────────────────
# These are GOOD days for the system — volume spikes are real momentum.
BULLISH_EVENT_KEYWORDS = [
    "quarterly results", "annual results", "bonus",
    "dividend", "buyback", "acquisition", "order win",
    "stock split", "merger",
]


def is_systemic_block_day() -> tuple[bool, str]:
    """Returns (should_block, reason). Block macro event days."""
    today = datetime.date.today().isoformat()
    reason = SYSTEMIC_BLOCK_DATES.get(today, "")
    return bool(reason), reason


def get_next_day_results() -> list[str]:
    """Fetch TOMORROW's NSE results announcements.
    Call this from screener.py so tomorrow's watchlist includes results stocks.
    """
    import datetime
    tomorrow = datetime.date.today() + datetime.timedelta(days=1)
    if tomorrow.weekday() == 5:   # Saturday → Monday
        tomorrow += datetime.timedelta(days=2)
    elif tomorrow.weekday() == 6: # Sunday → Monday
        tomorrow += datetime.timedelta(days=1)
    return _fetch_for_date(tomorrow)

def _fetch_for_date(date) -> list[str]:
    """Internal helper — same logic as get_nse_results_today() but for any date."""
    try:
        date_str = date.strftime("%d-%m-%Y")
        headers = {"User-Agent": "Mozilla/5.0", "Referer": "https://www.nseindia.com"}
        session = requests.Session()
        session.get("https://www.nseindia.com", headers=headers, timeout=5)
        url = (f"https://www.nseindia.com/api/corporate-announcements"
               f"?index=equities&from_date={date_str}&to_date={date_str}")
        resp = session.get(url, headers=headers, timeout=8)
        if resp.status_code != 200:
            return []
        results = []
        for item in resp.json():
            desc = item.get("desc", "").lower()
            symbol = item.get("symbol", "")
            if any(kw in desc for kw in BULLISH_EVENT_KEYWORDS):
                results.append(symbol)
        return results
    except Exception as e:
        logger.warning(f"NSE fetch failed for {date}: {e}")
        return []

def get_nse_results_today() -> list[str]:
    """Fetch today's NSE corporate announcements.

    Returns list of symbols with results today — these are HIGH PRIORITY.
    Uses NSE's public corporate actions API (no auth needed).
    """
    import datetime
    return _fetch_for_date(datetime.date.today())


def get_event_boost_factor(symbol: str, results_symbols: list[str]) -> float:
    """If a symbol has results today, return a boost factor < 1.0.

    This LOWERS the effective OBI/RVOL threshold for that stock.
    Example: OBI threshold of 0.65 * 0.85 = 0.55 effective threshold.
    """
    if symbol in results_symbols:
        return 0.85  # 15% looser thresholds on results day

    return 1.0  # No boost for normal stocks

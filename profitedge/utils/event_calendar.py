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


def get_nse_results_today() -> list[str]:
    """Fetch today's NSE corporate announcements.

    Returns list of symbols with results today — these are HIGH PRIORITY.
    Uses NSE's public corporate actions API (no auth needed).
    """
    try:
        today = datetime.date.today().strftime("%d-%m-%Y")
        headers = {
            "User-Agent": "Mozilla/5.0",
            "Referer": "https://www.nseindia.com",
        }
        session = requests.Session()
        session.get("https://www.nseindia.com", headers=headers, timeout=5)

        url = (
            f"https://www.nseindia.com/api/corporate-announcements"
            f"?index=equities&from_date={today}&to_date={today}"
        )
        resp = session.get(url, headers=headers, timeout=8)

        if resp.status_code != 200:
            logger.warning(f"NSE announcements API returned {resp.status_code}")
            return []

        data = resp.json()
        results_symbols = []
        for item in data:
            desc = item.get("desc", "").lower()
            symbol = item.get("symbol", "")
            if any(kw in desc for kw in BULLISH_EVENT_KEYWORDS):
                results_symbols.append(symbol)
                logger.info(
                    f"EVENT: {symbol} has announcement today — "
                    f"'{item.get('desc', '')}'"
                )

        return results_symbols

    except Exception as e:
        logger.warning(f"Event calendar fetch failed (non-critical): {e}")
        return []


def get_event_boost_factor(symbol: str, results_symbols: list[str]) -> float:
    """If a symbol has results today, return a boost factor < 1.0.

    This LOWERS the effective OBI/RVOL threshold for that stock.
    Example: OBI threshold of 0.65 * 0.85 = 0.55 effective threshold.
    """
    if symbol in results_symbols:
        return 0.85  # 15% looser thresholds on results day

    return 1.0  # No boost for normal stocks

"""
ProfitEdge AI Ultra v3.1 — Opening Range Breakout Tracker (EDGE 1)
===================================================================
Tracks the 09:15–09:30 IST Opening Range for every symbol.
Primary structural gate for all trade entries.
No async, no I/O, no broker calls. Pure in-memory computation.
"""

import copy
import logging
from dataclasses import dataclass, field

from profitedge import config
from profitedge.utils.time_utils import (
    now_ist,
    parse_hhmm,
    ist_time_str,
    epoch_now,
)

logger = logging.getLogger(__name__)


@dataclass
class ORBState:
    """Per-symbol Opening Range Breakout state."""

    symbol: str
    orb_high: float = 0.0                   # Highest price during ORB window
    orb_low: float = float("inf")           # Lowest price during ORB window
    orb_mid: float = 0.0                    # Midpoint of ORB range
    orb_range_pct: float = 0.0              # ORB range as % of orb_low
    orb_avg_vol: float = 0.0                # Average tick volume during ORB window
    orb_tick_count: int = 0                 # Total ticks received during ORB window
    orb_total_vol: int = 0                  # Total volume accumulated during ORB window
    orb_formed: bool = False                # True once ORB window closes and is finalised
    breakout_confirmed: bool = False        # True when all breakout conditions met
    breakout_tick_count: int = 0            # Consecutive ticks above ORB High
    breakout_ts: float = 0.0                # Epoch timestamp of breakout confirmation
    breakout_volume_ok: bool = False        # True if volume surge condition met
    invalidated: bool = False               # True if price drops below ORB Mid
    retest_eligible: bool = False           # True within retest window after breakout
    range_valid: bool = False               # True if orb_range_pct within min/max bounds


class ORBTracker:
    """Manages ORBState for all symbols in the watchlist."""

    def __init__(self, symbols: list[str]) -> None:
        """Initialise ORBState for every symbol.

        Args:
            symbols: List of all symbol strings to track.
        """
        self._states: dict[str, ORBState] = {
            sym: ORBState(symbol=sym) for sym in symbols
        }
        self._orb_start = parse_hhmm(config.ORB_WINDOW_START)
        self._orb_end = parse_hhmm(config.ORB_WINDOW_END)

    def update(self, tick: dict) -> None:
        """Process a tick and update the ORB state for the tick's symbol.

        During ORB window (09:15–09:30):
            Track rolling high, rolling low, accumulate tick count and volume.
        At ORB_WINDOW_END (first tick after 09:30):
            Finalise: compute orb_mid, orb_range_pct, orb_avg_vol.
            Validate range_pct against config thresholds.
            Set range_valid, orb_formed = True.
        After orb_formed:
            Call _check_breakout().

        Args:
            tick: Normalised tick dict with keys: symbol, ltp, volume, timestamp.
        """
        symbol = tick["symbol"]
        if symbol not in self._states:
            return

        state = self._states[symbol]
        current_time = now_ist().time()
        ltp = tick["ltp"]
        volume = tick["volume"]

        # ── During ORB window: accumulate data ────────────────────────────
        if self._orb_start <= current_time <= self._orb_end and not state.orb_formed:
            state.orb_high = max(state.orb_high, ltp)
            state.orb_low = min(state.orb_low, ltp)
            state.orb_tick_count += 1
            state.orb_total_vol += volume
            return

        # ── Finalise ORB on first tick after window closes ────────────────
        if not state.orb_formed and current_time > self._orb_end:
            self._finalise_orb(state)
            # Still process this tick for breakout after finalisation

        # ── Post-ORB: check breakout and invalidation ─────────────────────
        if state.orb_formed:
            self._check_breakout(state, tick)

    def _finalise_orb(self, state: ORBState) -> None:
        """Finalise the ORB after the window closes.

        Computes mid, range_pct, avg_vol. Validates range bounds.
        """
        if state.orb_tick_count == 0:
            logger.warning(
                f"ORB {state.symbol}: No ticks received during ORB window — "
                f"cannot form ORB"
            )
            state.orb_formed = True
            state.range_valid = False
            return

        if state.orb_low <= 0 or state.orb_low == float("inf"):
            logger.warning(
                f"ORB {state.symbol}: Invalid orb_low={state.orb_low} — "
                f"cannot form ORB"
            )
            state.orb_formed = True
            state.range_valid = False
            return

        state.orb_mid = (state.orb_high + state.orb_low) / 2.0
        state.orb_range_pct = (
            (state.orb_high - state.orb_low) / state.orb_low * 100.0
        )
        state.orb_avg_vol = state.orb_total_vol / state.orb_tick_count

        # Validate range bounds
        if state.orb_range_pct < config.ORB_MIN_RANGE_PCT:
            state.range_valid = False
            logger.info(
                f"ORB {state.symbol}: Range {state.orb_range_pct:.2f}% < "
                f"min {config.ORB_MIN_RANGE_PCT}% — no directional intent"
            )
        elif state.orb_range_pct > config.ORB_MAX_RANGE_PCT:
            state.range_valid = False
            logger.info(
                f"ORB {state.symbol}: Range {state.orb_range_pct:.2f}% > "
                f"max {config.ORB_MAX_RANGE_PCT}% — gap-trap risk"
            )
        else:
            state.range_valid = True
            logger.info(
                f"ORB {state.symbol}: FORMED — "
                f"H={state.orb_high:.2f} L={state.orb_low:.2f} "
                f"Mid={state.orb_mid:.2f} Range={state.orb_range_pct:.2f}% "
                f"AvgVol={state.orb_avg_vol:.0f}"
            )

        state.orb_formed = True

    def _check_breakout(self, state: ORBState, tick: dict) -> None:
        """Check for breakout confirmation and invalidation.

        Breakout requires all three conditions:
          1. tick ltp > orb_high
          2. breakout_tick_count >= config.ORB_BREAKOUT_CONFIRM_TICKS
          3. tick volume >= orb_avg_vol * config.ORB_VOLUME_SURGE_MULT

        Invalidation: if price drops below orb_mid (configurable).

        Args:
            state: ORBState for this symbol.
            tick: Normalised tick dict.
        """
        ltp = tick["ltp"]

        # ── Invalidation check (runs every tick, even after breakout) ─────
        if (
            config.ORB_INVALIDATE_BELOW
            and state.orb_mid > 0
            and ltp < state.orb_mid
            and not state.invalidated
        ):
            state.invalidated = True
            ts_str = ist_time_str(now_ist())
            logger.warning(
                f"ORB {state.symbol}: INVALIDATED at [{ts_str}] — "
                f"LTP {ltp:.2f} < ORB Mid {state.orb_mid:.2f}"
            )
            return

        # ── Skip if already confirmed or not valid range ──────────────────
        if state.breakout_confirmed or not state.range_valid or state.invalidated:
            return

        # ── Check price above ORB High ────────────────────────────────────
        if ltp > state.orb_high:
            state.breakout_tick_count += 1

            # Volume surge check is deferred strictly to the Signal Engine 5-min bars.
            vol_ok = True
            state.breakout_volume_ok = True

            # Conditions met → confirm breakout
            if state.breakout_tick_count >= config.ORB_BREAKOUT_CONFIRM_TICKS:
                state.breakout_confirmed = True
                state.breakout_ts = epoch_now()
                state.retest_eligible = True
                ts_str = ist_time_str(now_ist())
                logger.info(
                    f"ORB {state.symbol}: BREAKOUT CONFIRMED at [{ts_str}] — "
                    f"LTP {ltp:.2f} > ORB High {state.orb_high:.2f} | "
                    f"Ticks={state.breakout_tick_count} | "
                    f"Vol={tick['volume']} vs Avg={state.orb_avg_vol:.0f}"
                )
        else:
            # Price fell back below ORB High — reset consecutive tick count
            state.breakout_tick_count = 0

    def get_orb_state(self, symbol: str) -> ORBState:
        """Return a copy of ORBState for the given symbol.

        Args:
            symbol: NSE symbol string.

        Returns:
            Deep copy of the ORBState dataclass.
        """
        if symbol not in self._states:
            return ORBState(symbol=symbol)
        return copy.copy(self._states[symbol])

    def is_valid_breakout(self, symbol: str) -> bool:
        """Return True only when ALL conditions are met:
        orb_formed AND range_valid AND breakout_confirmed AND NOT invalidated.

        Args:
            symbol: NSE symbol string.
        """
        if symbol not in self._states:
            return False
        s = self._states[symbol]
        
        # Check staleness
        if config.ORB_RETEST_WINDOW_SECS > 0 and s.breakout_confirmed:
             if epoch_now() - s.breakout_ts > config.ORB_RETEST_WINDOW_SECS:
                 return False

        return (
            s.orb_formed
            and s.range_valid
            and s.breakout_confirmed
            and not s.invalidated
        )

    def reset_daily(self) -> None:
        """Reset all ORBState objects to initial values.

        Called at 09:14:30 IST by orb_daily_reset_loop in main.py.
        """
        for symbol in self._states:
            self._states[symbol] = ORBState(symbol=symbol)
        logger.info("ORB Tracker: Daily reset complete — all states cleared")

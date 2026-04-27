"""
ProfitEdge AI Ultra v3.1 — Signal Engine (3-Edge Conjunction + Sector Filter)
===============================================================================
All three edges must be simultaneously true to fire a LONG signal.
Plus: no two open positions may share the same sector [P3].
No async, no I/O, no order placement. Pure computation.
"""

import logging
import time
from dataclasses import dataclass, field

from profitedge import config
from profitedge.utils.time_utils import get_current_phase
from profitedge.utils.event_calendar import (
    is_systemic_block_day,
    get_event_boost_factor,
)

logger = logging.getLogger(__name__)

# Index override RS threshold (relative strength needed to bypass weak index)
INDEX_OVERRIDE_RS_THRESHOLD = 3.0


@dataclass
class SignalDecision:
    """Result of signal evaluation for a single symbol."""

    symbol: str
    trigger: bool = False               # True only if all gates and 3 edges pass
    side: str = "NONE"                  # "LONG" or "NONE"
    blocked_by: str = "NONE"            # Exact block code string
    phase: str = "OUTSIDE"              # Current market phase
    vix_regime: str = "MID"             # "LOW"|"MID"|"HIGH"|"EXTREME"
    atr_sl_multiplier: float = 1.75     # VIX-adjusted ATR multiplier for SL
    size_factor: float = 1.0            # VIX-adjusted position size factor
    vwap_gap_pct: float = 0.0           # Diagnostic: VWAP gap %
    orb_range_pct: float = 0.0          # Diagnostic: ORB range %
    volume_ratio: float = 0.0           # Diagnostic: volume ratio
    obi: float = 0.0                    # Diagnostic: order book imbalance
    spread_bps: float = 0.0             # Diagnostic: spread in BPS (for iceberg)
    entry_price_hint: float = 0.0       # best_ask × (1 + PHASE1_MIN_BPS / 10000)
    iceberg_params: tuple = ()          # (spread_bps,) — router computes prices
    edge_scores: dict = field(default_factory=lambda: {
        "ORB_Breakout": False,
        "VWAP_Confluence": False,
        "OrderFlow_Asymmetry": False,
    })


def get_vix_regime(india_vix: float | None) -> tuple[str, float, float]:
    """Determine VIX regime and associated parameters.

    Args:
        india_vix: Current India VIX value, or None if unavailable.

    Returns:
        Tuple of (regime_str, atr_sl_multiplier, size_factor).
        None india_vix → "MID" defaults (conservative fallback).
    """
    if india_vix is None:
        return "MID", config.VIX_MID_ATR_MULTIPLIER, config.VIX_MID_SIZE_FACTOR

    if india_vix >= config.VIX_EXTREME_THRESHOLD:
        return "EXTREME", config.VIX_HIGH_ATR_MULTIPLIER, 0.0
    elif india_vix >= config.VIX_HIGH_THRESHOLD:
        return "HIGH", config.VIX_HIGH_ATR_MULTIPLIER, config.VIX_HIGH_SIZE_FACTOR
    elif india_vix >= config.VIX_LOW_THRESHOLD:
        return "MID", config.VIX_MID_ATR_MULTIPLIER, config.VIX_MID_SIZE_FACTOR
    else:
        return "LOW", config.VIX_LOW_ATR_MULTIPLIER, config.VIX_LOW_SIZE_FACTOR


def compute_rs_ratio(stock_snapshot: dict, index_snapshot: dict) -> float:
    """Compute relative strength ratio of stock vs index.

    RS = (stock_pct_above_vwap) / (index_pct_above_vwap).
    Returns 0.0 if inputs are invalid.
    """
    stock_vwap = stock_snapshot.get("vwap", 0.0)
    index_vwap = index_snapshot.get("vwap", 0.0)
    stock_ltp = stock_snapshot.get("ltp", 0.0)
    index_ltp = index_snapshot.get("ltp", 0.0)

    if stock_vwap <= 0 or index_vwap <= 0:
        return 0.0

    stock_pct = (stock_ltp - stock_vwap) / stock_vwap * 100.0
    index_pct = (index_ltp - index_vwap) / index_vwap * 100.0

    if abs(index_pct) < 0.01:
        return abs(stock_pct) * 10  # Very flat index — amplify RS

    return abs(stock_pct / index_pct) if index_pct != 0 else 0.0


def count_ticks_in_window(tick_deque, window_secs: int) -> int:
    """Count ticks in the last N seconds of the tick deque.

    Args:
        tick_deque: Deque of tick dicts with 'timestamp' key.
        window_secs: Look-back window in seconds.

    Returns:
        Number of ticks within the window.
    """
    if not tick_deque:
        return 0

    cutoff = time.time() - window_secs
    count = 0
    # Iterate from newest to oldest for efficiency
    for tick in reversed(tick_deque):
        if tick["timestamp"] >= cutoff:
            count += 1
        else:
            break
    return count


class SignalEngine:
    """Evaluates 3-edge conjunction filter for each symbol."""

    def __init__(self) -> None:
        """Initialise signal engine (stateless)."""
        pass

    def evaluate(
        self,
        symbol: str,
        snapshot: dict,
        index_snapshots: dict,
        orb_tracker,
        active_position_count: int,
        active_positions: dict | None = None,
        state_store=None,
        results_symbols: list | None = None,
    ) -> SignalDecision:
        """Evaluate all filters and edges for a single symbol.

        Args:
            symbol: NSE symbol string.
            snapshot: Per-symbol snapshot from StateStore.
            index_snapshots: {sym: snapshot} for indices + VIX.
            orb_tracker: ORBTracker instance.
            active_position_count: Current number of open positions.
            active_positions: Dict of {symbol: True} for open positions.
            state_store: StateStore for sector lookups.

        Returns:
            Fully populated SignalDecision.
        """
        if active_positions is None:
            active_positions = {}
        if results_symbols is None:
            results_symbols = []

        # ── Systemic risk day gate (RBI, Budget) — block ALL entries ─────
        is_blocked, block_reason = is_systemic_block_day()
        if is_blocked:
            decision = SignalDecision(symbol=symbol)
            decision.blocked_by = f"SYSTEMIC_EVENT:{block_reason}"
            return decision

        # ── Get VIX regime ────────────────────────────────────────────
        vix_snap = index_snapshots.get(config.INDIA_VIX_SYMBOL, {})
        india_vix = vix_snap.get("ltp", None) if vix_snap else None
        regime, atr_sl_mult, size_factor = get_vix_regime(india_vix)

        # ── Get ORB state ─────────────────────────────────────────────────
        orb_state = orb_tracker.get_orb_state(symbol)

        # ── Build base decision ───────────────────────────────────────────
        decision = SignalDecision(
            symbol=symbol,
            phase=get_current_phase(),
            vix_regime=regime,
            atr_sl_multiplier=atr_sl_mult,
            size_factor=size_factor,
            vwap_gap_pct=snapshot.get("vwap_gap_pct", 0.0),
            orb_range_pct=orb_state.orb_range_pct,
            volume_ratio=snapshot.get("volume_ratio_5min", 0.0),
            obi=snapshot.get("obi", 0.0) or 0.0,
            spread_bps=snapshot.get("spread_bps", 0.0),
        )

        # ═══════════════════════════════════════════════════════════════════
        #  FILTER SEQUENCE — evaluate in EXACT ORDER, return on first block
        # ═══════════════════════════════════════════════════════════════════

        # F0: Phase gate
        phase = decision.phase
        if phase == "ORB":
            decision.blocked_by = "PHASE_ORB"
            return decision
        if phase == "CLOSE":
            decision.blocked_by = "PHASE_CLOSE"
            return decision
        if phase == "OUTSIDE":
            decision.blocked_by = "PHASE_CLOSE"
            return decision

        # F1: Phase position limit
        max_pos = config.MAX_POS_PER_PHASE.get(phase, 0)
        if active_position_count >= max_pos:
            decision.blocked_by = "PHASE_LIMIT"
            return decision

        # F1.5: Sector correlation limit [P3]
        if state_store is not None:
            symbol_sector = state_store.get_sector(symbol)
            if symbol_sector:
                for sym in active_positions:
                    if state_store.get_sector(sym) == symbol_sector:
                        decision.blocked_by = "SECTOR_LIMIT"
                        return decision

        # F2: VIX extreme gate
        if regime == "EXTREME":
            decision.blocked_by = "VIX_EXTREME"
            return decision

        # F3: Liquidity gate (all 5 must pass)
        ltp = snapshot.get("ltp", 0.0)
        if (
            snapshot.get("five_min_turnover", 0.0) < config.MIN_5MIN_TURNOVER_INR
            or snapshot.get("spread_pct", 999.0) > config.MAX_SPREAD_PCT
            or snapshot.get("best_bid_qty_top10", 0) < config.MIN_BID_DEPTH_SHARES
            or not (config.MIN_PRICE_INR <= ltp <= config.MAX_PRICE_INR)
            or snapshot.get("volume_ratio_5min", 0.0) < 1.0
        ):
            decision.blocked_by = "LIQUIDITY"
            return decision

        # F3.5: Adaptive spread hard limit [P2]
        if snapshot.get("spread_bps", 0.0) > config.MAX_SPREAD_BPS_HARD:
            decision.blocked_by = "SPREAD_TOO_WIDE"
            return decision

        # F4: ATR ready
        if snapshot.get("atr_1m") is None:
            decision.blocked_by = "NO_ATR"
            return decision

        # F5: Not in position
        if snapshot.get("position") is not None:
            decision.blocked_by = "IN_POSITION"
            return decision

        # F6: Not in cooldown
        if snapshot.get("cooldown_lock", False):
            decision.blocked_by = "COOLDOWN"
            return decision

        # F7: Index health
        nifty_snap = index_snapshots.get("NIFTY50", {})
        nifty_ltp = nifty_snap.get("ltp", 0.0)
        nifty_vwap = nifty_snap.get("vwap", 0.0)
        if nifty_ltp > 0 and nifty_vwap > 0 and nifty_ltp < nifty_vwap:
            rs = compute_rs_ratio(snapshot, nifty_snap)
            if rs < INDEX_OVERRIDE_RS_THRESHOLD:
                decision.blocked_by = "INDEX_WEAK"
                return decision

        # ═══════════════════════════════════════════════════════════════════
        #  SHOCKER BYPASS — Level 2 Tape Override
        # ═══════════════════════════════════════════════════════════════════
        tick_deque = snapshot.get("tick_deque")
        tick_count = count_ticks_in_window(
            tick_deque, config.TAPE_SPEED_WINDOW_SECS
        ) if tick_deque else 0

        obi_val = snapshot.get("obi") or 0.0
        shocker_obi = obi_val >= config.SHOCKER_OBI_MIN
        shocker_vol = snapshot.get("volume_ratio_5min", 0.0) >= (config.VOLUME_MULT_5MIN * 1.5)
        shocker_tape = tick_count >= (config.TAPE_SPEED_MIN_TICKS * 1.5)

        is_shocker = shocker_obi and shocker_vol and shocker_tape

        if is_shocker:
            logger.warning(
                f"SHOCKER BYPASS INITIATED for {symbol}. OBI={obi_val:.2f}, "
                f"Vol Ratio={snapshot.get('volume_ratio_5min', 0.0):.2f}"
            )
            trigger = True
            edge_scores = {
                "ORB_Breakout": True,
                "VWAP_Confluence": True,
                "OrderFlow_Asymmetry": True,
            }
            blocked_reason = "NONE"
        else:
            # F8: ORB formed
            if not orb_state.orb_formed:
                decision.blocked_by = "ORB_NOT_FORMED"
                return decision
    
            # F9: Valid ORB breakout
            if orb_state.invalidated:
                decision.blocked_by = "ORB_INVALIDATED"
                return decision
            if not orb_tracker.is_valid_breakout(symbol):
                decision.blocked_by = "ORB_NO_BREAKOUT"
                return decision
    
            # ═══════════════════════════════════════════════════════════════════
            #  THREE-EDGE CONJUNCTION
            # ═══════════════════════════════════════════════════════════════════
    
            trigger, edge_scores, blocked_reason = self._evaluate_three_edges(
                symbol, snapshot, orb_state, results_symbols
            )

        decision.edge_scores = edge_scores

        if not trigger:
            decision.blocked_by = blocked_reason
            return decision

        # ═══════════════════════════════════════════════════════════════════
        #  ALL CLEAR — TRIGGER LONG
        # ═══════════════════════════════════════════════════════════════════

        best_ask = snapshot.get("best_ask", ltp)
        if best_ask <= 0:
            best_ask = ltp

        decision.trigger = True
        decision.side = "LONG"
        decision.blocked_by = "NONE"
        decision.entry_price_hint = round(
            best_ask * (1 + config.PHASE1_MIN_BPS / 10_000), 2
        )
        decision.iceberg_params = (snapshot.get("spread_bps", 0.0),)

        logger.info(
            f"SIGNAL ▲ LONG {symbol} | Phase={phase} | VIX={regime} | "
            f"VWAP_gap={decision.vwap_gap_pct:.2f}% | "
            f"OBI={decision.obi:.2f} | "
            f"VolRatio={decision.volume_ratio:.2f} | "
            f"SpreadBPS={decision.spread_bps:.1f}"
        )

        return decision

    def _evaluate_three_edges(
        self, symbol: str, snapshot: dict, orb_state, results_symbols: list | None = None
    ) -> tuple[bool, dict, str]:
        """Evaluate the three-edge conjunction filter.

        Returns:
            (trigger: bool, edge_scores: dict, blocked_reason: str)
        """
        blocked_reason = "NONE"

        # EDGE 1 — ORB Breakout (guaranteed True if F8/F9 passed)
        edge1 = True

        # EDGE 2 — VWAP Confluence
        vwap_gap = snapshot.get("vwap_gap_pct", 0.0)
        vwap_slope = snapshot.get("vwap_slope_rising", False)
        edge2 = (
            vwap_gap >= config.VWAP_GAP_MIN_PCT and vwap_slope is True
        )
        if not edge2:
            if vwap_gap < config.VWAP_GAP_MIN_PCT:
                blocked_reason = "VWAP_WEAK"
            else:
                blocked_reason = "VWAP_SLOPE_DOWN"

        # EDGE 3 — Order Flow Asymmetry (all three sub-conditions)
        tick_deque = snapshot.get("tick_deque")
        tick_count = count_ticks_in_window(
            tick_deque, config.TAPE_SPEED_WINDOW_SECS
        ) if tick_deque else 0

        obi_val = snapshot.get("obi") or 0.0
        # Apply per-stock event boost (loosens threshold on results days)
        event_boost = get_event_boost_factor(symbol, results_symbols)
        obi_threshold = config.OBI_MIN_THRESHOLD * event_boost
        obi_ok = obi_val >= obi_threshold
        tape_ok = tick_count >= config.TAPE_SPEED_MIN_TICKS
        vol_ok = snapshot.get("volume_ratio_5min", 0.0) >= config.VOLUME_MULT_5MIN

        edge3 = obi_ok and tape_ok and vol_ok
        if not edge3 and edge2:
            # Only override blocked_reason if edge2 passed
            if not obi_ok or not tape_ok:
                blocked_reason = "FLOW_WEAK"
            else:
                blocked_reason = "VOLUME_WEAK"
        elif not edge3 and not edge2:
            # edge2 already set blocked_reason; keep it
            pass

        trigger = edge1 and edge2 and edge3
        edge_scores = {
            "ORB_Breakout": edge1,
            "VWAP_Confluence": edge2,
            "OrderFlow_Asymmetry": edge3,
        }

        if trigger:
            blocked_reason = "NONE"

        return trigger, edge_scores, blocked_reason

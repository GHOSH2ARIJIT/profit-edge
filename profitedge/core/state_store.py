"""
ProfitEdge AI Ultra v3.1 — State Store with Lazy Computation [P4]
==================================================================
Single source of truth for all real-time per-symbol state.
No async, no I/O, no broker calls. Pure in-memory computation.

LAZY COMPUTATION RULES:
  RULE 1: update_tick() updates ONLY raw tick state, incremental VWAP,
          current incomplete minute bar, open_price, second-boundary vol_deque.
  RULE 2: ATR recalculated ONLY on 1-minute bar close.
  RULE 3: 5-min turnover, volume_ratio, vwap_slope refreshed on second boundaries.
  RULE 4: get_snapshot() assembles from cached values — NO recomputation.
  RULE 5: Heavy metrics stored as instance attrs, updated at scheduled boundaries.
"""

import logging
import math
import time
from collections import deque

from profitedge import config
from profitedge.utils.time_utils import epoch_now, is_within_session

logger = logging.getLogger(__name__)


class _SymbolState:
    """Internal per-symbol state container."""

    __slots__ = (
        "symbol",
        "ltp",
        "tick_deque",
        "vol_deque",
        "vwap",
        "vwap_history",
        "vwap_slope_rising",
        "minute_bars",
        "atr_1m",
        "obi",
        "five_min_turnover",
        "volume_ratio_5min",
        "vwap_gap_pct",
        "open_price",
        "best_bid",
        "best_ask",
        "spread_pct",
        "spread_bps",
        "best_bid_qty_top10",
        "position",
        "last_signal_ts",
        "cooldown_lock",
        "daily_trade_count",
        "sector",
        # Incremental VWAP accumulators
        "_sum_pv",
        "_sum_vol",
        # Current incomplete minute bar
        "_cur_bar_open",
        "_cur_bar_high",
        "_cur_bar_low",
        "_cur_bar_close",
        "_cur_bar_vol",
        "_cur_bar_minute",
        "_cur_bar_ts",
        # Second-boundary tracking
        "_last_second",
        "_second_vol_accum",
        # ATR bar count for warmup
        "_atr_bar_count",
        "_prev_bar_close",
    )

    def __init__(self, symbol: str, sector: str = "") -> None:
        self.symbol = symbol
        self.ltp: float = 0.0
        self.tick_deque: deque = deque(maxlen=config.TICK_DEQUE_LEN)
        self.vol_deque: deque = deque(maxlen=config.VOL_DEQUE_LEN)
        self.vwap: float = 0.0
        self.vwap_history: deque = deque(maxlen=config.VWAP_HISTORY_MAXLEN)
        self.vwap_slope_rising: bool = False
        self.minute_bars: deque = deque(maxlen=config.MINUTE_BAR_MAXLEN)
        self.atr_1m: float | None = None
        self.obi: float | None = None
        self.five_min_turnover: float = 0.0
        self.volume_ratio_5min: float = 0.0
        self.vwap_gap_pct: float = 0.0
        self.open_price: float | None = None
        self.best_bid: float = 0.0
        self.best_ask: float = 0.0
        self.spread_pct: float = 0.0
        self.spread_bps: float = 0.0
        self.best_bid_qty_top10: int = 0
        self.position: dict | None = None
        self.last_signal_ts: float = 0.0
        self.cooldown_lock: bool = False
        self.daily_trade_count: int = 0
        self.sector: str = sector

        # Incremental VWAP accumulators (session cumulative)
        self._sum_pv: float = 0.0
        self._sum_vol: float = 0.0

        # Current incomplete minute bar
        self._cur_bar_open: float = 0.0
        self._cur_bar_high: float = 0.0
        self._cur_bar_low: float = float("inf")
        self._cur_bar_close: float = 0.0
        self._cur_bar_vol: int = 0
        self._cur_bar_minute: int = -1  # minute-of-hour tracker
        self._cur_bar_ts: float = 0.0

        # Second-boundary tracking
        self._last_second: int = -1
        self._second_vol_accum: int = 0

        # ATR internals
        self._atr_bar_count: int = 0
        self._prev_bar_close: float = 0.0


class StateStore:
    """Centralised per-symbol state with lazy computation [P4]."""

    def __init__(
        self, symbols: list[str], symbol_sectors: dict[str, str]
    ) -> None:
        """Initialise state for every symbol.

        Args:
            symbols: List of all symbols (equities + indices + VIX).
            symbol_sectors: {symbol: sector_str} from watchlists.csv.
        """
        self._states: dict[str, _SymbolState] = {}
        for sym in symbols:
            sector = symbol_sectors.get(sym, "")
            self._states[sym] = _SymbolState(sym, sector)

        self._index_symbols: set[str] = set(config.INDEX_SYMBOLS) | {
            config.INDIA_VIX_SYMBOL
        }

    # ──────────────────────────────────────────────────────────────────────
    #  TICK UPDATE — RULE 1: only raw state + incremental accumulators
    # ──────────────────────────────────────────────────────────────────────

    def update_tick(self, tick: dict) -> None:
        """Process a normalised tick.

        Updates only: raw tick state (ltp, tick_deque), incremental VWAP
        accumulators, current incomplete minute bar, open_price, and
        second-boundary vol_deque.
        """
        symbol = tick["symbol"]
        if symbol not in self._states:
            return

        s = self._states[symbol]
        ltp = tick["ltp"]
        volume = tick["volume"]
        ts = tick["timestamp"]

        # ── Raw tick state ────────────────────────────────────────────────
        s.ltp = ltp
        s.tick_deque.append(
            {"ltp": ltp, "volume": volume, "timestamp": ts}
        )

        # ── Open price (first tick of session) ────────────────────────────
        if s.open_price is None and ltp > 0:
            s.open_price = ltp

        # ── Incremental VWAP (session cumulative) ─────────────────────────
        s._sum_pv += ltp * volume
        s._sum_vol += volume
        if s._sum_vol > 0:
            s.vwap = s._sum_pv / s._sum_vol

        # ── Current minute bar update ─────────────────────────────────────
        tick_second = int(ts)
        tick_minute = (tick_second // 60) % 60
        tick_full_minute = tick_second // 60  # unique minute identifier

        if s._cur_bar_minute == -1:
            # First tick — start new bar
            s._cur_bar_open = ltp
            s._cur_bar_high = ltp
            s._cur_bar_low = ltp
            s._cur_bar_close = ltp
            s._cur_bar_vol = volume
            s._cur_bar_minute = tick_full_minute
            s._cur_bar_ts = ts
        elif tick_full_minute != s._cur_bar_minute:
            # New minute — close previous bar, start new one
            self._on_minute_boundary(symbol)
            s._cur_bar_open = ltp
            s._cur_bar_high = ltp
            s._cur_bar_low = ltp
            s._cur_bar_close = ltp
            s._cur_bar_vol = volume
            s._cur_bar_minute = tick_full_minute
            s._cur_bar_ts = ts
        else:
            # Same minute — update running bar
            s._cur_bar_high = max(s._cur_bar_high, ltp)
            s._cur_bar_low = min(s._cur_bar_low, ltp)
            s._cur_bar_close = ltp
            s._cur_bar_vol += volume

        # ── Second-boundary vol_deque update ──────────────────────────────
        s._second_vol_accum += volume
        if tick_second != s._last_second:
            if s._last_second != -1:
                # A new second started — commit accumulated volume
                s.vol_deque.append(s._second_vol_accum - volume)
                self._on_second_boundary(symbol)
            s._second_vol_accum = volume
            s._last_second = tick_second

    # ──────────────────────────────────────────────────────────────────────
    #  SECOND BOUNDARY — RULE 3: refresh cached rolling metrics
    # ──────────────────────────────────────────────────────────────────────

    def _on_second_boundary(self, symbol: str) -> None:
        """Refresh cached metrics on second boundary.

        Refreshes: vol_deque snapshot, five_min_turnover, volume_ratio_5min,
        vwap_gap_pct, vwap_slope_rising, vwap_history.
        """
        s = self._states[symbol]

        # ── VWAP history snapshot (for slope computation) ─────────────────
        if s.vwap > 0:
            s.vwap_history.append((time.time(), s.vwap))

        # ── VWAP gap % ───────────────────────────────────────────────────
        if s.vwap > 0 and s.ltp > 0:
            s.vwap_gap_pct = (s.ltp - s.vwap) / s.vwap * 100.0
        else:
            s.vwap_gap_pct = 0.0

        # ── VWAP slope rising (over last VWAP_SLOPE_TICKS snapshots) ─────
        if len(s.vwap_history) >= config.VWAP_SLOPE_TICKS:
            recent = list(s.vwap_history)[-config.VWAP_SLOPE_TICKS:]
            # Rising if each VWAP is >= the previous
            s.vwap_slope_rising = all(
                recent[i][1] >= recent[i - 1][1]
                for i in range(1, len(recent))
            )
        else:
            s.vwap_slope_rising = False

        # ── 5-min turnover (sum of 1-second volume × ltp for last 300s) ──
        # Approximate using vol_deque (1-sec aggregates) × current ltp
        vol_sum = sum(s.vol_deque)
        s.five_min_turnover = vol_sum * s.ltp if s.ltp > 0 else 0.0

        # ── Volume ratio (current 5-min volume vs rolling average) ────────
        deque_len = len(s.vol_deque)
        if deque_len >= 10:
            # Split deque into recent vs older halves for ratio
            recent_half = deque_len // 2
            recent_vol = sum(list(s.vol_deque)[-recent_half:])
            older_vol = sum(list(s.vol_deque)[:-recent_half])
            older_avg = older_vol / (deque_len - recent_half) if (deque_len - recent_half) > 0 else 1
            recent_avg = recent_vol / recent_half if recent_half > 0 else 0
            s.volume_ratio_5min = recent_avg / older_avg if older_avg > 0 else 0.0
        else:
            s.volume_ratio_5min = 0.0

    # ──────────────────────────────────────────────────────────────────────
    #  MINUTE BOUNDARY — RULE 2: finalise bar, recalculate ATR
    # ──────────────────────────────────────────────────────────────────────

    def _on_minute_boundary(self, symbol: str) -> None:
        """Finalise closing bar and recalculate ATR.

        Called when a new minute is detected — closes the previous bar.
        ATR is computed here and cached (RULE 2).
        """
        s = self._states[symbol]

        # Skip if no valid bar data
        if s._cur_bar_open <= 0 or s._cur_bar_low == float("inf"):
            return

        bar = {
            "open": s._cur_bar_open,
            "high": s._cur_bar_high,
            "low": s._cur_bar_low,
            "close": s._cur_bar_close,
            "vol": s._cur_bar_vol,
            "ts": s._cur_bar_ts,
        }
        s.minute_bars.append(bar)

        # ── ATR calculation (EMA) — RULE 2 ───────────────────────────────
        # True Range = max(H-L, |H-prev_close|, |L-prev_close|)
        tr = bar["high"] - bar["low"]
        if s._prev_bar_close > 0:
            tr = max(
                tr,
                abs(bar["high"] - s._prev_bar_close),
                abs(bar["low"] - s._prev_bar_close),
            )

        s._atr_bar_count += 1
        s._prev_bar_close = bar["close"]

        if s._atr_bar_count < config.ATR_MIN_BARS_REQUIRED:
            # Not enough bars yet — store TR for initial SMA
            if s.atr_1m is None:
                s.atr_1m = tr  # seed with first TR
            else:
                # Simple average until we have enough bars
                s.atr_1m = (s.atr_1m * (s._atr_bar_count - 1) + tr) / s._atr_bar_count
        elif s._atr_bar_count == config.ATR_MIN_BARS_REQUIRED:
            # Initial ATR: SMA of first N TRs
            if s.atr_1m is not None:
                s.atr_1m = (s.atr_1m * (s._atr_bar_count - 1) + tr) / s._atr_bar_count
            else:
                s.atr_1m = tr
        else:
            # EMA smoothing
            if s.atr_1m is not None:
                s.atr_1m = config.EMA_ALPHA * tr + (1 - config.EMA_ALPHA) * s.atr_1m
            else:
                s.atr_1m = tr

    # ──────────────────────────────────────────────────────────────────────
    #  DEPTH UPDATE
    # ──────────────────────────────────────────────────────────────────────

    def update_depth(self, depth: dict) -> None:
        """Update order book state from depth data.

        Updates: obi, best_bid, best_ask, spread_pct, spread_bps,
        best_bid_qty_top10.

        Args:
            depth: Normalised depth dict with bids and asks (5 levels each).
        """
        symbol = depth["symbol"]
        if symbol not in self._states:
            return

        s = self._states[symbol]
        bids = depth["bids"]
        asks = depth["asks"]

        # Best bid/ask from top of book
        s.best_bid = bids[0][0] if bids and bids[0][0] > 0 else 0.0
        s.best_ask = asks[0][0] if asks and asks[0][0] > 0 else 0.0

        # Spread calculations
        if s.best_bid > 0 and s.best_ask > 0:
            s.spread_pct = (s.best_ask - s.best_bid) / s.best_bid * 100.0
            s.spread_bps = (s.best_ask - s.best_bid) / s.best_bid * 10_000
        else:
            s.spread_pct = 0.0
            s.spread_bps = 0.0

        # Top-10 bid quantity (use all available levels, pad ensures exactly 5)
        s.best_bid_qty_top10 = sum(qty for _, qty in bids if qty > 0)

        # OBI (Order Book Imbalance)
        total_bid_qty = sum(qty for _, qty in bids)
        total_ask_qty = sum(qty for _, qty in asks)
        total = total_bid_qty + total_ask_qty
        if total > 0:
            s.obi = total_bid_qty / total
        else:
            s.obi = None

    # ──────────────────────────────────────────────────────────────────────
    #  SNAPSHOT — RULE 4: assemble from cached values, NO recomputation
    # ──────────────────────────────────────────────────────────────────────

    def get_snapshot(self, symbol: str) -> dict:
        """Assemble snapshot from cached/current values.

        RULE 4: Must NOT iterate full deques, recompute rolling sums,
        or loop over history. Only trivial derived values allowed.

        Args:
            symbol: NSE symbol string.

        Returns:
            Dict with all per-symbol fields.
        """
        if symbol not in self._states:
            return {"symbol": symbol, "ltp": 0.0}

        s = self._states[symbol]

        return {
            "symbol": symbol,
            "ltp": s.ltp,
            "tick_deque": s.tick_deque,
            "vol_deque": s.vol_deque,
            "vwap": s.vwap,
            "vwap_history": s.vwap_history,
            "vwap_slope_rising": s.vwap_slope_rising,
            "minute_bars": s.minute_bars,
            "atr_1m": s.atr_1m,
            "obi": s.obi,
            "five_min_turnover": s.five_min_turnover,
            "volume_ratio_5min": s.volume_ratio_5min,
            "vwap_gap_pct": s.vwap_gap_pct,
            "open_price": s.open_price,
            "best_bid": s.best_bid,
            "best_ask": s.best_ask,
            "spread_pct": s.spread_pct,
            "spread_bps": s.spread_bps,
            "best_bid_qty_top10": s.best_bid_qty_top10,
            "position": s.position,
            "last_signal_ts": s.last_signal_ts,
            "cooldown_lock": s.cooldown_lock,
            "daily_trade_count": s.daily_trade_count,
            "sector": s.sector,
        }

    def get_index_snapshots(self) -> dict[str, dict]:
        """Return {sym: snapshot} for INDEX_SYMBOLS + INDIA_VIX_SYMBOL."""
        result = {}
        for sym in self._index_symbols:
            if sym in self._states:
                result[sym] = self.get_snapshot(sym)
        return result

    # ──────────────────────────────────────────────────────────────────────
    #  POSITION MANAGEMENT
    # ──────────────────────────────────────────────────────────────────────

    def set_position(self, symbol: str, position: dict | None) -> None:
        """Set or clear a position for a symbol.

        Args:
            symbol: NSE symbol string.
            position: Position dict or None to clear.
        """
        if symbol in self._states:
            self._states[symbol].position = position
            if position is not None:
                self._states[symbol].daily_trade_count += 1

    def update_trailing_stop(
        self, symbol: str, new_sl: float, new_trail_high: float
    ) -> None:
        """Update trailing stop level and trail high for a position.

        Args:
            symbol: NSE symbol string.
            new_sl: New stop-loss price.
            new_trail_high: New trailing high watermark.
        """
        if symbol in self._states and self._states[symbol].position:
            pos = self._states[symbol].position
            pos["sl"] = new_sl
            pos["trail_high"] = new_trail_high
            pos["trailing_active"] = True

    def update_cooldown(self, symbol: str) -> None:
        """Set cooldown lock after a trade.

        Sets last_signal_ts = now, cooldown_lock = True.
        """
        if symbol in self._states:
            self._states[symbol].last_signal_ts = epoch_now()
            self._states[symbol].cooldown_lock = True

    def refresh_cooldowns(self) -> None:
        """Release cooldown_lock when COOLDOWN_SECS has elapsed.

        Called by cooldown_refresh_loop in main.py every second.
        """
        now = epoch_now()
        for s in self._states.values():
            if s.cooldown_lock and s.last_signal_ts > 0:
                if (now - s.last_signal_ts) >= config.COOLDOWN_SECS:
                    s.cooldown_lock = False

    def get_sector(self, symbol: str) -> str:
        """Return the sector label for a symbol; '' for unknowns.

        Args:
            symbol: NSE symbol string.
        """
        if symbol in self._states:
            return self._states[symbol].sector
        return ""

    def reset_daily(self) -> None:
        """Reset session-specific state for all symbols (daily reset)."""
        for s in self._states.values():
            s.ltp = 0.0
            s.tick_deque.clear()
            s.vol_deque.clear()
            s.vwap = 0.0
            s.vwap_history.clear()
            s.vwap_slope_rising = False
            s.minute_bars.clear()
            s.atr_1m = None
            s.obi = None
            s.five_min_turnover = 0.0
            s.volume_ratio_5min = 0.0
            s.vwap_gap_pct = 0.0
            s.open_price = None
            s.position = None
            s.last_signal_ts = 0.0
            s.cooldown_lock = False
            s.daily_trade_count = 0
            s._sum_pv = 0.0
            s._sum_vol = 0.0
            s._cur_bar_open = 0.0
            s._cur_bar_high = 0.0
            s._cur_bar_low = float("inf")
            s._cur_bar_close = 0.0
            s._cur_bar_vol = 0
            s._cur_bar_minute = -1
            s._cur_bar_ts = 0.0
            s._last_second = -1
            s._second_vol_accum = 0
            s._atr_bar_count = 0
            s._prev_bar_close = 0.0
        logger.info("StateStore: Daily reset complete")

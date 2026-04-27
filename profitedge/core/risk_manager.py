"""
ProfitEdge AI Ultra v3.1 — Risk Manager (All Exit Conditions)
===============================================================
Persistent asyncio background task. No direct broker access.
Calls order_router.submit_exit() only.
Loop must NEVER crash — all exceptions caught and logged.
"""

import asyncio
import logging
import math

from profitedge import config
from profitedge.utils.time_utils import (
    minutes_since,
    seconds_since,
    ist_time_str,
    now_ist,
    is_within_session,
)

logger = logging.getLogger(__name__)


class RiskManager:
    """Monitors open positions and enforces exit conditions."""

    def __init__(self, order_router, state_store) -> None:
        """Initialise risk manager.

        Args:
            order_router: OrderRouter instance (for submit_exit calls).
            state_store: StateStore instance (for position/snapshot data).
        """
        self.order_router = order_router
        self.state_store = state_store

    async def on_fill(self, symbol: str, fill: dict) -> None:
        """Log fill event.

        Args:
            symbol: NSE symbol string.
            fill: Fill dict with filled_price, filled_qty, etc.
        """
        ts_str = ist_time_str(now_ist())
        price = fill.get("filled_price", 0.0)
        qty = fill.get("filled_qty", 0)
        logger.info(
            f"[{ts_str}] FILL | {symbol} | price={price:.2f} | qty={qty}"
        )

    async def monitor_positions(self) -> None:
        """Infinite loop monitoring all open positions for exit conditions.

        Polls every RISK_POLL_MS / 1000 seconds.
        Per-symbol try/except — logs exception and continues.
        Loop NEVER crashes.
        """
        logger.info("RiskManager: monitor_positions started")

        while True:
            try:
                await asyncio.sleep(config.RISK_POLL_MS / 1000)

                # Get all symbols with active positions
                active_symbols = list(self.order_router.active_positions.keys())
                if not active_symbols:
                    continue

                for symbol in active_symbols:
                    try:
                        await self._evaluate_exits(symbol)
                    except Exception as e:
                        logger.error(
                            f"RiskManager error for {symbol}: {e}",
                            exc_info=True,
                        )

                # Check daily loss limit against current equity
                try:
                    equity = await self.order_router.broker.get_account_equity()
                    await self.order_router.check_daily_loss_limit(equity)
                except Exception as e:
                    logger.error(f"RiskManager equity check error: {e}")

            except asyncio.CancelledError:
                logger.info("RiskManager: monitor_positions cancelled")
                break
            except Exception as e:
                logger.exception(f"RiskManager monitor loop error: {e}")
                await asyncio.sleep(1.0)

    async def _evaluate_exits(self, symbol: str) -> None:
        """Evaluate exit conditions for a single position, in exact order.

        Exit conditions E1–E7 evaluated sequentially.
        Returns on first triggered exit (except E2/E5 which continue monitoring).

        Args:
            symbol: NSE symbol string.
        """
        snapshot = self.state_store.get_snapshot(symbol)
        position = snapshot.get("position")

        if position is None:
            return

        ltp = snapshot.get("ltp", 0.0)
        if ltp <= 0:
            return

        entry_price = position["entry_price"]
        sl = position["sl"]
        qty = position["qty"]
        tp1 = position["tp1"]
        tp2 = position["tp2"]
        tp1_hit = position.get("tp1_hit", False)
        entry_time = position["entry_time"]
        breakeven_moved = position.get("breakeven_moved", False)
        trailing_active = position.get("trailing_active", False)
        atr_1m = snapshot.get("atr_1m") or 0.0

        # Original SL distance for R-multiple computation
        original_sl = entry_price - (
            position.get("atr_sl_multiplier_at_entry", config.ATR_SL_MULTIPLIER)
            * atr_1m
        ) if atr_1m > 0 else sl
        sl_distance = entry_price - original_sl if original_sl < entry_price else 1.0

        ts_str = ist_time_str(now_ist())
        held_mins = minutes_since(entry_time)
        pnl_pct = (ltp - entry_price) / entry_price * 100.0

        # ══════════════════════════════════════════════════════════════════
        # E1: Hard Stop Loss
        # ══════════════════════════════════════════════════════════════════
        if ltp <= sl:
            logger.info(
                f"[{ts_str}] EXIT | {symbol} | reason=stop_loss | "
                f"entry={entry_price:.2f} | ltp={ltp:.2f} | "
                f"pnl%={pnl_pct:+.2f}% | held={held_mins:.1f}m"
            )
            await self.order_router.submit_exit(
                symbol, qty, "stop_loss"
            )
            return

        # ══════════════════════════════════════════════════════════════════
        # E2: Take Profit 1 — partial exit (50%, THEN CONTINUE MONITORING)
        # ══════════════════════════════════════════════════════════════════
        if ltp >= tp1 and not tp1_hit:
            partial_qty = math.ceil(qty * config.PARTIAL_EXIT_PCT)
            if partial_qty >= qty:
                partial_qty = qty - 1 if qty > 1 else qty

            logger.info(
                f"[{ts_str}] EXIT | {symbol} | reason=take_profit_1 | "
                f"entry={entry_price:.2f} | ltp={ltp:.2f} | "
                f"pnl%={pnl_pct:+.2f}% | held={held_mins:.1f}m"
            )

            await self.order_router.submit_exit(
                symbol, partial_qty, "take_profit_1", partial=True
            )

            # Update position state: TP1 hit + breakeven lock (slightly above breakeven to cover fees)
            snap_updated = self.state_store.get_snapshot(symbol)
            pos = snap_updated.get("position")
            if pos:
                pos["tp1_hit"] = True
                # Lock SL slightly above entry to ensure gross profitability
                pos["sl"] = round(entry_price * 1.002, 2)
                pos["breakeven_moved"] = True
                self.state_store.set_position(symbol, pos)

            logger.info(
                f"TP1 HIT — 50% out, SL moved slightly above breakeven for {symbol} ({entry_price:.2f} -> {pos['sl']:.2f})"
            )
            # Do NOT return — keep monitoring remaining position

            # Refresh position after partial
            snapshot = self.state_store.get_snapshot(symbol)
            position = snapshot.get("position")
            if position is None:
                return
            qty = position["qty"]
            sl = position["sl"]
            tp1_hit = True
            breakeven_moved = True

        # ══════════════════════════════════════════════════════════════════
        # E3: Trailing Stop (activates at 1.5R, tracks peak)
        # ══════════════════════════════════════════════════════════════════
        if sl_distance > 0:
            profit_r = (ltp - entry_price) / sl_distance

            if profit_r >= config.TRAILING_STOP_ACTIVATE_R and atr_1m > 0:
                trail_sl = ltp - (config.TRAILING_STOP_ATR_TRAIL * atr_1m)
                current_sl = position.get("sl", sl)
                if trail_sl > current_sl:
                    self.state_store.update_trailing_stop(
                        symbol, round(trail_sl, 2), ltp
                    )
                    # Refresh position data
                    snapshot = self.state_store.get_snapshot(symbol)
                    position = snapshot.get("position")
                    if position:
                        trailing_active = True
                        sl = position["sl"]

            if trailing_active and ltp <= sl:
                logger.info(
                    f"[{ts_str}] EXIT | {symbol} | reason=trailing_stop | "
                    f"entry={entry_price:.2f} | ltp={ltp:.2f} | "
                    f"pnl%={pnl_pct:+.2f}% | held={held_mins:.1f}m"
                )
                await self.order_router.submit_exit(
                    symbol, qty, "trailing_stop"
                )
                return

        # ══════════════════════════════════════════════════════════════════
        # E4: Take Profit 2 — full exit (remaining position)
        # ══════════════════════════════════════════════════════════════════
        if ltp >= tp2:
            logger.info(
                f"[{ts_str}] EXIT | {symbol} | reason=take_profit_2 | "
                f"entry={entry_price:.2f} | ltp={ltp:.2f} | "
                f"pnl%={pnl_pct:+.2f}% | held={held_mins:.1f}m"
            )
            await self.order_router.submit_exit(
                symbol, qty, "take_profit_2"
            )
            return

        # ══════════════════════════════════════════════════════════════════
        # E5: Breakeven Trail fallback (only if trailing not yet active)
        # ══════════════════════════════════════════════════════════════════
        if sl_distance > 0 and not trailing_active and not breakeven_moved:
            profit_r = (ltp - entry_price) / sl_distance
            if profit_r >= config.BREAKEVEN_R:
                if position:
                    position["sl"] = entry_price
                    position["breakeven_moved"] = True
                    self.state_store.set_position(symbol, position)
                logger.info(
                    f"[{ts_str}] BREAKEVEN MOVED | {symbol} | "
                    f"SL → {entry_price:.2f}"
                )
                # Do NOT exit — continue monitoring

        # ══════════════════════════════════════════════════════════════════
        # E6: Momentum Decay
        # ══════════════════════════════════════════════════════════════════
        unrealised_pct = (ltp - entry_price) / entry_price * 100.0
        if (
            held_mins >= config.DECAY_TIMEOUT_MINS
            and unrealised_pct < config.DECAY_MIN_PNL_PCT
        ):
            logger.info(
                f"[{ts_str}] EXIT | {symbol} | reason=momentum_decay | "
                f"entry={entry_price:.2f} | ltp={ltp:.2f} | "
                f"pnl%={pnl_pct:+.2f}% | held={held_mins:.1f}m"
            )
            await self.order_router.submit_exit(
                symbol, qty, "momentum_decay"
            )
            return

        # ══════════════════════════════════════════════════════════════════
        # E7: End of Day Square-Off
        # ══════════════════════════════════════════════════════════════════
        current_time = now_ist().time()
        eod_time = __import__("profitedge.utils.time_utils", fromlist=["parse_hhmm"]).parse_hhmm(
            config.EOD_SQUARE_OFF
        )
        if current_time >= eod_time:
            logger.info(
                f"[{ts_str}] EXIT | {symbol} | reason=eod_square_off | "
                f"entry={entry_price:.2f} | ltp={ltp:.2f} | "
                f"pnl%={pnl_pct:+.2f}% | held={held_mins:.1f}m"
            )
            await self.order_router.submit_exit(
                symbol, qty, "eod_square_off"
            )
            return

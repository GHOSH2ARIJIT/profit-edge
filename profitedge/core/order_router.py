"""
ProfitEdge AI Ultra v3.1 — Order Router (Adaptive Iceberg + Circuit Breakers)
===============================================================================
All order placement is non-blocking. Submit calls wrapped in asyncio.create_task.
Includes adaptive iceberg pricing [P2] and circuit breakers.
"""

import asyncio
import logging
import math
import time
from collections import deque

from profitedge import config
from profitedge.utils.time_utils import is_within_session, ist_time_str, now_ist

logger = logging.getLogger(__name__)


def clamp(value: float, min_val: float, max_val: float) -> float:
    """Clamp a value between min and max bounds."""
    return max(min_val, min(value, max_val))


def compute_iceberg_prices(
    best_ask: float, best_bid: float
) -> tuple[float, float]:
    """Compute spread-adaptive limit prices for Phase 1 and Phase 2 [P2].

    spread_bps = ((best_ask - best_bid) / best_bid) * 10_000

    Phase 1: clamp(spread_bps * PHASE1_SPREAD_FACTOR, PHASE1_MIN_BPS, PHASE1_MAX_BPS)
    Phase 2: clamp(spread_bps * PHASE2_SPREAD_FACTOR, PHASE2_MIN_BPS, PHASE2_MAX_BPS)

    Returns:
        (phase1_limit, phase2_limit). Returns (0.0, 0.0) if spread too wide.
    """
    if best_bid <= 0 or best_ask <= 0:
        return 0.0, 0.0

    spread_bps = ((best_ask - best_bid) / best_bid) * 10_000

    if spread_bps > config.MAX_SPREAD_BPS_HARD:
        return 0.0, 0.0

    phase1_bps = clamp(
        spread_bps * config.PHASE1_SPREAD_FACTOR,
        config.PHASE1_MIN_BPS,
        config.PHASE1_MAX_BPS,
    )
    phase2_bps = clamp(
        spread_bps * config.PHASE2_SPREAD_FACTOR,
        config.PHASE2_MIN_BPS,
        config.PHASE2_MAX_BPS,
    )

    phase1_limit = round(best_ask * (1 + phase1_bps / 10_000), 2)
    phase2_limit = round(best_ask * (1 + phase2_bps / 10_000), 2)

    return phase1_limit, phase2_limit


def compute_qty(
    equity: float,
    ltp: float,
    atr_1m: float,
    atr_sl_multiplier: float,
    size_factor: float,
    five_min_turnover: float,
) -> int:
    """Compute position size with risk-based sizing and impact caps.

    Args:
        equity: Current account equity.
        ltp: Last traded price.
        atr_1m: 1-minute ATR value.
        atr_sl_multiplier: VIX-adjusted ATR multiplier.
        size_factor: VIX-adjusted sizing factor.
        five_min_turnover: 5-minute ₹ turnover for ADV cap.

    Returns:
        Integer quantity (0 if position too small or unsafe).
    """
    sl_distance = atr_sl_multiplier * atr_1m
    if sl_distance <= 0:
        logger.warning("ATR sl_distance is zero — skip trade")
        return 0

    risk_amount = equity * (config.RISK_PER_TRADE_PCT / 100)
    raw_qty = (risk_amount / sl_distance) * size_factor
    qty = math.floor(raw_qty)
    if qty < 1:
        logger.warning("Position too small after sizing")
        return 0

    # Max by capital concentration
    max_by_cap = math.floor(
        (equity * config.MAX_POSITION_PCT / 100) / ltp
    ) if ltp > 0 else 0
    qty = min(qty, max_by_cap)

    # ADV impact cap
    adv_shares = five_min_turnover / ltp if ltp > 0 else 0
    if adv_shares > 0:
        max_by_adv = math.floor(
            adv_shares * config.MAX_ORDER_PCT_OF_ADV / 100
        )
        qty = min(qty, max_by_adv)

    return max(0, qty)


class OrderRouter:
    """Handles order placement, iceberg execution, and circuit breakers."""

    def __init__(self, broker, state_store) -> None:
        """Initialise order router.

        Args:
            broker: Broker instance (PaperBroker or live).
            state_store: StateStore instance.
        """
        self.broker = broker
        self.state_store = state_store

        # Session state
        self.session_pnl: float = 0.0
        self.daily_loss_halted: bool = False
        self.consecutive_loss_halted: bool = False
        self.consecutive_losses: int = 0
        self.consecutive_wins: int = 0
        self.active_positions: dict[str, bool] = {}
        self.trade_count: int = 0
        self.win_count: int = 0

        # Shared logs (read by dashboard)
        self.order_log: deque = deque(maxlen=config.ORDER_LOG_MAXLEN)

    async def submit_iceberg_entry(
        self,
        decision,
        snapshot: dict,
        equity: float,
    ) -> None:
        """Execute adaptive iceberg entry [P2].

        Splits order into 40/40/20 phases with spread-adaptive pricing.
        Pre-flight checks abort silently on failure.

        Args:
            decision: SignalDecision from signal engine.
            snapshot: Per-symbol snapshot at signal time.
            equity: Current account equity.
        """
        symbol = decision.symbol

        # ── Pre-flight checks ─────────────────────────────────────────────
        if not is_within_session(config.TRADE_START, config.TRADE_END):
            logger.debug(f"{symbol}: Outside trading session — skip entry")
            return

        if len(self.active_positions) >= config.MAX_CONCURRENT_POSITIONS:
            logger.debug(f"{symbol}: Max concurrent positions reached — skip")
            return

        if self.daily_loss_halted:
            logger.debug(f"{symbol}: Daily loss halt active — skip")
            return

        if self.consecutive_loss_halted:
            logger.debug(f"{symbol}: Consecutive loss halt active — skip")
            return

        # ── Adaptive spread check [P2] ────────────────────────────────────
        best_ask = snapshot.get("best_ask", 0.0)
        best_bid = snapshot.get("best_bid", 0.0)
        p1_price, p2_price = compute_iceberg_prices(best_ask, best_bid)
        if p1_price == 0.0:
            logger.warning(
                f"{symbol} — spread too wide at entry time, aborting"
            )
            return

        # ── Position sizing ───────────────────────────────────────────────
        atr_1m = snapshot.get("atr_1m", 0.0)
        if not atr_1m or atr_1m <= 0:
            logger.warning(f"{symbol}: Invalid ATR — skip entry")
            return

        qty_total = compute_qty(
            equity,
            snapshot.get("ltp", 0.0),
            atr_1m,
            decision.atr_sl_multiplier,
            decision.size_factor,
            snapshot.get("five_min_turnover", 0.0),
        )
        if qty_total < 1:
            return

        # ── Iceberg split ─────────────────────────────────────────────────
        qtys = [
            max(1, math.floor(qty_total * p)) for p in config.ICEBERG_PHASES
        ]
        qtys[-1] = max(0, qty_total - sum(qtys[:-1]))

        ts_str = ist_time_str(now_ist())
        logger.info(
            f"[{ts_str}] ENTRY START | {symbol} | "
            f"total_qty={qty_total} | phases={qtys} | "
            f"P1={p1_price:.2f} P2={p2_price:.2f}"
        )

        filled_qty = 0
        filled_value = 0.0

        # ── Phase 1 — 40% passive (adaptive limit) ───────────────────────
        try:
            order1 = await self.broker.place_order(
                symbol, "BUY", qtys[0], "LIMIT", p1_price
            )
            asyncio.create_task(
                self._cancel_if_unfilled(
                    order1, config.ENTRY_TIMEOUT_SECS // 3
                )
            )
            # Check fill
            await asyncio.sleep(0.1)
            status1 = await self.broker.get_order_status(order1)
            self.broker.record_last_status_poll()
            if status1["status"] == "FILLED":
                filled_qty += status1["filled_qty"]
                filled_value += status1["filled_price"] * status1["filled_qty"]
        except Exception as e:
            logger.error(f"{symbol} Phase 1 error: {e}")

        # ── Phase 2 — 40% slightly aggressive ────────────────────────────
        if qtys[1] > 0:
            await asyncio.sleep(3)
            try:
                live_snap = self.state_store.get_snapshot(symbol)
                _, p2_live = compute_iceberg_prices(
                    live_snap.get("best_ask", 0.0),
                    live_snap.get("best_bid", 0.0),
                )
                if p2_live == 0.0:
                    logger.warning(
                        f"{symbol} — spread blew out during iceberg phase 2, "
                        f"aborting P2/P3"
                    )
                else:
                    order2 = await self.broker.place_order(
                        symbol, "BUY", qtys[1], "LIMIT", p2_live
                    )
                    asyncio.create_task(
                        self._cancel_if_unfilled(
                            order2, config.ENTRY_TIMEOUT_SECS // 3
                        )
                    )
                    await asyncio.sleep(0.1)
                    status2 = await self.broker.get_order_status(order2)
                    self.broker.record_last_status_poll()
                    if status2["status"] == "FILLED":
                        filled_qty += status2["filled_qty"]
                        filled_value += (
                            status2["filled_price"] * status2["filled_qty"]
                        )
            except Exception as e:
                logger.error(f"{symbol} Phase 2 error: {e}")

        # ── Phase 3 — 20% market (residual) ──────────────────────────────
        if qtys[2] > 0:
            await asyncio.sleep(3)
            try:
                if config.ICEBERG_PHASE3_MARKET:
                    order3 = await self.broker.place_order(
                        symbol, "BUY", qtys[2], "MARKET"
                    )
                    status3 = await self.broker.get_order_status(order3)
                    self.broker.record_last_status_poll()
                    if status3["status"] == "FILLED":
                        filled_qty += status3["filled_qty"]
                        filled_value += (
                            status3["filled_price"] * status3["filled_qty"]
                        )
            except Exception as e:
                logger.error(f"{symbol} Phase 3 error: {e}")

        # ── On confirmed aggregate fill ───────────────────────────────────
        if filled_qty <= 0:
            logger.warning(f"{symbol}: All phases unfilled — no position")
            return

        avg_fill = filled_value / filled_qty
        sl = round(avg_fill - (decision.atr_sl_multiplier * atr_1m), 2)
        tp1 = round(avg_fill + (config.ATR_TP1_MULTIPLIER * atr_1m), 2)
        tp2 = round(avg_fill + (config.ATR_TP2_MULTIPLIER * atr_1m), 2)

        sector = self.state_store.get_sector(symbol)

        position = {
            "entry_price": round(avg_fill, 2),
            "qty": filled_qty,
            "sl": sl,
            "tp1": tp1,
            "tp2": tp2,
            "tp1_hit": False,
            "entry_time": time.time(),
            "breakeven_moved": False,
            "trailing_active": False,
            "trail_high": avg_fill,
            "side": "BUY",
            "atr_sl_multiplier_at_entry": decision.atr_sl_multiplier,
            "sector": sector,
        }

        self.state_store.set_position(symbol, position)
        self.state_store.update_cooldown(symbol)
        self.active_positions[symbol] = True
        self.trade_count += 1

        ts_str = ist_time_str(now_ist())
        self.order_log.append(
            {
                "time": ts_str,
                "symbol": symbol,
                "event": "ENTRY",
                "price": round(avg_fill, 2),
                "qty": filled_qty,
                "reason": "signal",
                "pnl_pct": 0.0,
            }
        )

        logger.info(
            f"[{ts_str}] ENTRY | {symbol} | avg={avg_fill:.2f} | "
            f"qty={filled_qty} | SL={sl:.2f} | TP1={tp1:.2f} | "
            f"TP2={tp2:.2f} | sector={sector}"
        )

    async def submit_exit(
        self,
        symbol: str,
        qty: int,
        reason: str,
        partial: bool = False,
    ) -> None:
        """Submit exit (MARKET SELL).

        Args:
            symbol: NSE symbol string.
            qty: Quantity to sell.
            reason: Exit reason string.
            partial: If True, update remaining qty instead of clearing.
        """
        try:
            order_id = await self.broker.place_order(
                symbol, "SELL", qty, "MARKET"
            )
            status = await self.broker.get_order_status(order_id)
            self.broker.record_last_status_poll()

            if status["status"] != "FILLED":
                logger.warning(
                    f"{symbol}: Exit order {order_id} not filled — "
                    f"status={status['status']}"
                )
                return

            fill_price = status["filled_price"]
            snap = self.state_store.get_snapshot(symbol)
            position = snap.get("position")

            if position:
                entry_price = position["entry_price"]
                pnl_pct = (fill_price - entry_price) / entry_price * 100.0
                pnl_amount = (fill_price - entry_price) * qty

                self.session_pnl += pnl_amount

                # Track consecutive wins/losses
                if not partial or reason not in ("take_profit_1",):
                    if pnl_amount >= 0:
                        self.consecutive_losses = 0
                        self.consecutive_wins += 1
                        self.win_count += 1
                    else:
                        self.consecutive_wins = 0
                        self.consecutive_losses += 1
            else:
                entry_price = fill_price
                pnl_pct = 0.0
                pnl_amount = 0.0

            # Update position state
            if not partial:
                self.state_store.set_position(symbol, None)
                if symbol in self.active_positions:
                    del self.active_positions[symbol]
            else:
                # Update remaining qty
                if position:
                    remaining = position["qty"] - qty
                    if remaining > 0:
                        position["qty"] = remaining
                        self.state_store.set_position(symbol, position)
                    else:
                        self.state_store.set_position(symbol, None)
                        if symbol in self.active_positions:
                            del self.active_positions[symbol]

            # Circuit breaker checks
            self._check_circuit_breakers()

            # Log
            ts_str = ist_time_str(now_ist())
            held_mins = 0.0
            if position:
                held_mins = (time.time() - position["entry_time"]) / 60.0

            self.order_log.append(
                {
                    "time": ts_str,
                    "symbol": symbol,
                    "event": reason.upper(),
                    "price": round(fill_price, 2),
                    "qty": qty,
                    "reason": reason,
                    "pnl_pct": round(pnl_pct, 2),
                }
            )

            logger.info(
                f"[{ts_str}] EXIT | {symbol} | reason={reason} | "
                f"entry={entry_price:.2f} | ltp={fill_price:.2f} | "
                f"pnl%={pnl_pct:+.2f}% | held={held_mins:.1f}m"
            )

        except Exception as e:
            logger.error(f"submit_exit error for {symbol}: {e}")

    async def _cancel_if_unfilled(
        self, order_id: str, timeout: float
    ) -> None:
        """Cancel order if still pending after timeout.

        Args:
            order_id: Order ID to monitor.
            timeout: Seconds to wait before cancelling.
        """
        await asyncio.sleep(timeout)
        try:
            status = await self.broker.get_order_status(order_id)
            self.broker.record_last_status_poll()
            if status["status"] == "PENDING":
                await self.broker.cancel_order(order_id)
                logger.info(
                    f"Order {order_id} cancelled after {timeout}s timeout"
                )
        except Exception as e:
            logger.error(f"_cancel_if_unfilled error: {e}")

    def _check_circuit_breakers(self) -> None:
        """Check and activate circuit breakers after exits."""
        # Daily loss limit
        if not self.daily_loss_halted:
            # Compare against initial equity (conservative)
            if self.session_pnl < 0 and abs(self.session_pnl) > 0:
                # We'll check against actual equity in the main loop
                # For now, use trade count heuristic
                pass

        # Consecutive losses
        if (
            self.consecutive_losses >= config.MAX_CONSECUTIVE_LOSSES
            and not self.consecutive_loss_halted
        ):
            self.consecutive_loss_halted = True
            logger.critical(
                f"CIRCUIT BREAKER: {self.consecutive_losses} consecutive "
                f"losses — halting new entries"
            )

    async def check_daily_loss_limit(self, equity: float) -> None:
        """Check daily loss against equity. Called externally.

        Args:
            equity: Current account equity.
        """
        if self.daily_loss_halted:
            return

        loss_limit = equity * config.DAILY_LOSS_LIMIT_PCT / 100
        if self.session_pnl < -loss_limit:
            self.daily_loss_halted = True
            logger.critical(
                f"CIRCUIT BREAKER: Session PnL ₹{self.session_pnl:,.0f} "
                f"exceeds -{config.DAILY_LOSS_LIMIT_PCT}% limit "
                f"(₹{-loss_limit:,.0f}) — halting new entries"
            )

    def reset_daily(self) -> None:
        """Reset session state for new trading day."""
        self.session_pnl = 0.0
        self.daily_loss_halted = False
        self.consecutive_loss_halted = False
        self.consecutive_losses = 0
        self.consecutive_wins = 0
        self.active_positions.clear()
        self.trade_count = 0
        self.win_count = 0
        self.order_log.clear()
        logger.info("OrderRouter: Daily reset complete")

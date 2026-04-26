"""
ProfitEdge AI Ultra v3.1 — Paper Broker (Simulated Trading)
=============================================================
Implements Broker ABC for paper trading simulation.
All methods async with yield points via asyncio.sleep(0).
"""

import asyncio
import logging
import time
from uuid import uuid4

from profitedge import config
from profitedge.broker.base_broker import Broker

logger = logging.getLogger(__name__)


class PaperBroker(Broker):
    """Simulated broker for paper trading.

    BUY fills at price * (1 + PAPER_SLIPPAGE_PCT / 100).
    SELL fills at price * (1 - PAPER_SLIPPAGE_PCT / 100).
    MARKET orders fill at current ltp from symbol_ltp_map.
    """

    def __init__(
        self, initial_capital: float, symbol_ltp_map: dict
    ) -> None:
        """Initialise paper broker.

        Args:
            initial_capital: Starting capital in INR.
            symbol_ltp_map: Shared dict {symbol: ltp} updated on every tick.
        """
        super().__init__()
        self.cash: float = initial_capital
        self.initial_capital: float = initial_capital
        self.symbol_ltp_map: dict = symbol_ltp_map
        self.positions: dict[str, dict] = {}  # symbol → position dict
        self.order_log: list[dict] = []
        self.orders: dict[str, dict] = {}  # order_id → order dict
        self.last_broker_poll_ts: float = 0.0  # [P1] health monitor

    async def place_order(
        self,
        symbol: str,
        side: str,
        qty: int,
        order_type: str,
        price: float = None,
    ) -> str:
        """Place a simulated order.

        Args:
            symbol: NSE symbol string.
            side: 'BUY' or 'SELL'.
            qty: Number of shares.
            order_type: 'LIMIT' or 'MARKET'.
            price: Limit price (used for LIMIT orders).

        Returns:
            Unique order_id string.
        """
        await asyncio.sleep(0)  # Yield point

        order_id = f"PAPER-{uuid4().hex[:8].upper()}"

        # Determine fill price
        if order_type == "MARKET":
            ltp = self.symbol_ltp_map.get(symbol, 0.0)
            if ltp <= 0:
                logger.warning(
                    f"REJECT {symbol} {qty} — no LTP available for MARKET order"
                )
                self.orders[order_id] = {
                    "order_id": order_id,
                    "symbol": symbol,
                    "side": side,
                    "qty": qty,
                    "status": "REJECTED",
                    "filled_qty": 0,
                    "filled_price": 0.0,
                    "timestamp": time.time(),
                }
                return order_id
            fill_price = ltp
        else:
            fill_price = price if price else 0.0

        # Apply slippage
        if side == "BUY":
            fill_price = fill_price * (1 + config.PAPER_SLIPPAGE_PCT / 100)
        else:
            fill_price = fill_price * (1 - config.PAPER_SLIPPAGE_PCT / 100)

        fill_price = round(fill_price, 2)

        # Check cash for BUY orders
        if side == "BUY":
            required = fill_price * qty
            if required > self.cash:
                logger.warning(
                    f"REJECT {symbol} {qty} — insufficient cash "
                    f"(need ₹{required:,.0f}, have ₹{self.cash:,.0f})"
                )
                self.orders[order_id] = {
                    "order_id": order_id,
                    "symbol": symbol,
                    "side": side,
                    "qty": qty,
                    "status": "REJECTED",
                    "filled_qty": 0,
                    "filled_price": 0.0,
                    "timestamp": time.time(),
                }
                return order_id

        # Simulate immediate fill
        if side == "BUY":
            self.cash -= fill_price * qty
            if symbol in self.positions:
                # Average into existing position
                pos = self.positions[symbol]
                total_qty = pos["qty"] + qty
                avg_price = (
                    (pos["entry_price"] * pos["qty"]) + (fill_price * qty)
                ) / total_qty
                pos["qty"] = total_qty
                pos["entry_price"] = round(avg_price, 2)
            else:
                self.positions[symbol] = {
                    "symbol": symbol,
                    "qty": qty,
                    "entry_price": fill_price,
                    "side": "BUY",
                    "unrealised_pnl": 0.0,
                }
        else:  # SELL
            if symbol in self.positions:
                pos = self.positions[symbol]
                sell_qty = min(qty, pos["qty"])
                pnl = (fill_price - pos["entry_price"]) * sell_qty
                self.cash += fill_price * sell_qty
                pos["qty"] -= sell_qty
                if pos["qty"] <= 0:
                    del self.positions[symbol]

        self.orders[order_id] = {
            "order_id": order_id,
            "symbol": symbol,
            "side": side,
            "qty": qty,
            "status": "FILLED",
            "filled_qty": qty,
            "filled_price": fill_price,
            "timestamp": time.time(),
        }

        self.order_log.append(self.orders[order_id])

        logger.info(
            f"PAPER {side} {symbol} qty={qty} @ ₹{fill_price:.2f} "
            f"| order_id={order_id}"
        )

        return order_id

    async def cancel_order(self, order_id: str) -> bool:
        """Cancel a pending order.

        In paper mode, orders fill instantly, so this only matters for
        orders that haven't been filled (status=PENDING).
        """
        await asyncio.sleep(0)

        if order_id in self.orders:
            order = self.orders[order_id]
            if order["status"] == "PENDING":
                order["status"] = "CANCELLED"
                logger.info(f"PAPER CANCEL {order_id}")
                return True
        return False

    async def get_order_status(self, order_id: str) -> dict:
        """Get order status.

        Returns:
            Dict with: order_id, status, filled_qty, filled_price, timestamp.
        """
        await asyncio.sleep(0)

        if order_id in self.orders:
            return self.orders[order_id].copy()

        return {
            "order_id": order_id,
            "status": "CANCELLED",
            "filled_qty": 0,
            "filled_price": 0.0,
            "timestamp": time.time(),
        }

    async def get_positions(self) -> list[dict]:
        """Get all current simulated positions.

        Returns:
            List of position dicts with unrealised PnL updated.
        """
        await asyncio.sleep(0)

        result = []
        for symbol, pos in self.positions.items():
            ltp = self.symbol_ltp_map.get(symbol, pos["entry_price"])
            unrealised = (ltp - pos["entry_price"]) * pos["qty"]
            result.append(
                {
                    "symbol": symbol,
                    "qty": pos["qty"],
                    "entry_price": pos["entry_price"],
                    "side": pos["side"],
                    "unrealised_pnl": round(unrealised, 2),
                }
            )
        return result

    async def get_account_equity(self) -> float:
        """Get total account equity = cash + position market value.

        Returns:
            Total equity as float.
        """
        await asyncio.sleep(0)

        position_value = sum(
            pos["qty"]
            * self.symbol_ltp_map.get(symbol, pos["entry_price"])
            for symbol, pos in self.positions.items()
        )
        return self.cash + position_value

    def record_last_status_poll(self) -> None:
        """Update last broker poll timestamp for health monitor [P1]."""
        self.last_broker_poll_ts = time.time()

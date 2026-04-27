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
    LIMIT orders stay PENDING until LTP touches target price.
    """

    def __init__(
        self, initial_capital: float, symbol_ltp_map: dict
    ) -> None:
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
        await asyncio.sleep(0)  # Yield point

        order_id = f"PAPER-{uuid4().hex[:8].upper()}"

        if order_type == "LIMIT":
            if price is None or price <= 0:
                 logger.warning(f"REJECT {symbol} {qty} — LIMIT order needs price > 0")
                 self.orders[order_id] = {
                     "order_id": order_id,
                     "symbol": symbol,
                     "side": side,
                     "qty": qty,
                     "order_type": order_type,
                     "limit_price": 0.0,
                     "status": "REJECTED",
                     "filled_qty": 0,
                     "filled_price": 0.0,
                     "timestamp": time.time(),
                 }
                 return order_id
                 
            self.orders[order_id] = {
                "order_id": order_id,
                "symbol": symbol,
                "side": side,
                "qty": qty,
                "order_type": order_type,
                "limit_price": price,
                "status": "PENDING",
                "filled_qty": 0,
                "filled_price": 0.0,
                "timestamp": time.time(),
            }
            logger.info(
                f"PAPER {side} {symbol} qty={qty} @ LIMIT ₹{price:.2f} "
                f"| status=PENDING | order_id={order_id}"
            )
            return order_id

        # MARKET order logic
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
                "order_type": order_type,
                "status": "REJECTED",
                "filled_qty": 0,
                "filled_price": 0.0,
                "timestamp": time.time(),
            }
            return order_id
            
        self.orders[order_id] = {
            "order_id": order_id,
            "symbol": symbol,
            "side": side,
            "qty": qty,
            "order_type": order_type,
            "status": "PENDING", # Setup for internal fill
            "filled_qty": 0,
            "filled_price": 0.0,
            "timestamp": time.time(),
        }
        
        self._execute_simulated_fill(order_id, ltp)
        return order_id

    def _execute_simulated_fill(self, order_id: str, fill_price: float) -> None:
        """Process internal math for executing a fill and securely updating states."""
        order = self.orders[order_id]
        symbol = order["symbol"]
        side = order["side"]
        qty = order["qty"]

        # Apply simulated slippage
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
                order["status"] = "REJECTED"
                return

        if side == "BUY":
            self.cash -= fill_price * qty
            if symbol in self.positions:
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
                self.cash += fill_price * sell_qty
                pos["qty"] -= sell_qty
                if pos["qty"] <= 0:
                    del self.positions[symbol]

        order["status"] = "FILLED"
        order["filled_qty"] = qty
        order["filled_price"] = fill_price
        
        self.order_log.append(order)

        logger.info(
            f"PAPER {side} {symbol} qty={qty} @ ₹{fill_price:.2f} "
            f"| order_id={order_id}"
        )

    async def cancel_order(self, order_id: str) -> bool:
        await asyncio.sleep(0)

        if order_id in self.orders:
            order = self.orders[order_id]
            if order["status"] == "PENDING":
                order["status"] = "CANCELLED"
                logger.info(f"PAPER CANCEL {order_id}")
                return True
        return False

    async def get_order_status(self, order_id: str) -> dict:
        await asyncio.sleep(0)

        if order_id in self.orders:
            order = self.orders[order_id]
            if order["status"] == "PENDING" and order.get("order_type") == "LIMIT":
                # Check limit logic
                ltp = self.symbol_ltp_map.get(order["symbol"], 0.0)
                if ltp > 0:
                    should_fill = False
                    limit_price = order["limit_price"]
                    if order["side"] == "BUY" and ltp <= limit_price:
                        should_fill = True
                    elif order["side"] == "SELL" and ltp >= limit_price:
                        should_fill = True
                    
                    if should_fill:
                        # Price is favorable, assume filled at the limit price
                        self._execute_simulated_fill(order_id, limit_price)
                        
            return self.orders[order_id].copy()

        return {
            "order_id": order_id,
            "status": "CANCELLED",
            "filled_qty": 0,
            "filled_price": 0.0,
            "timestamp": time.time(),
        }

    async def get_positions(self) -> list[dict]:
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
        await asyncio.sleep(0)

        position_value = sum(
            pos["qty"]
            * self.symbol_ltp_map.get(symbol, pos["entry_price"])
            for symbol, pos in self.positions.items()
        )
        return self.cash + position_value

    def record_last_status_poll(self) -> None:
        self.last_broker_poll_ts = time.time()

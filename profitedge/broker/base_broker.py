"""
ProfitEdge AI Ultra v3.1 — Base Broker (Abstract Interface)
=============================================================
Every method raises NotImplementedError.
Override for live broker integration (Upstox, DhanHQ, etc.).
"""

import time


class Broker:
    """Abstract base broker. All methods must be overridden in subclasses."""

    def __init__(self) -> None:
        self.last_broker_poll_ts: float = 0.0  # [P1] read by health monitor

    async def place_order(
        self,
        symbol: str,
        side: str,
        qty: int,
        order_type: str,
        price: float = None,
    ) -> str:
        """Place an order.

        Args:
            symbol: NSE symbol string.
            side: 'BUY' or 'SELL'.
            qty: Quantity of shares.
            order_type: 'LIMIT' or 'MARKET'.
            price: Limit price (required for LIMIT orders).

        Returns:
            order_id string.

        Raises:
            NotImplementedError: Always — override in subclass.
        """
        raise NotImplementedError(
            "Broker.place_order() must be overridden — "
            "implement for your broker (Upstox, DhanHQ, etc.)"
        )

    async def cancel_order(self, order_id: str) -> bool:
        """Cancel a pending order.

        Args:
            order_id: The order ID to cancel.

        Returns:
            True if cancelled successfully.

        Raises:
            NotImplementedError: Always — override in subclass.
        """
        raise NotImplementedError(
            "Broker.cancel_order() must be overridden — "
            "implement for your broker"
        )

    async def get_order_status(self, order_id: str) -> dict:
        """Get the current status of an order.

        Args:
            order_id: The order ID to query.

        Returns:
            Dict with keys: order_id, status, filled_qty, filled_price, timestamp.
            Status: 'PENDING' | 'FILLED' | 'PARTIAL' | 'CANCELLED' | 'REJECTED'.

        Raises:
            NotImplementedError: Always — override in subclass.
        """
        raise NotImplementedError(
            "Broker.get_order_status() must be overridden — "
            "implement for your broker"
        )

    async def get_positions(self) -> list[dict]:
        """Get all current positions.

        Returns:
            List of dicts with keys: symbol, qty, entry_price, side, unrealised_pnl.

        Raises:
            NotImplementedError: Always — override in subclass.
        """
        raise NotImplementedError(
            "Broker.get_positions() must be overridden — "
            "implement for your broker"
        )

    async def get_account_equity(self) -> float:
        """Get current account equity (cash + position value).

        Returns:
            Total equity as float.

        Raises:
            NotImplementedError: Always — override in subclass.
        """
        raise NotImplementedError(
            "Broker.get_account_equity() must be overridden — "
            "implement for your broker"
        )

    def record_last_status_poll(self) -> None:
        """Record timestamp of last broker status poll.

        Called after every get_order_status() to update last_broker_poll_ts.
        Read by health monitor to detect broker staleness [P1].
        """
        self.last_broker_poll_ts = time.time()

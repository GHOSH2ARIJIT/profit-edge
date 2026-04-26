"""
ProfitEdge AI Ultra v3.1 — WebSocket Feed Handler
===================================================
Async WebSocket ingestion stub with reconnection and data normalisation.

NORMALISED INTERNAL DATA SCHEMA
================================

tick dict (all fields required; validated before passing to StateStore):
{
  "symbol":    str,     # NSE symbol string e.g. "TATAMOTORS"
  "ltp":       float,   # last traded price (must be > 0)
  "volume":    int,     # quantity in this tick (must be >= 0)
  "timestamp": float    # Unix epoch float (IST-sourced)
}

depth dict (all fields required):
{
  "symbol": str,
  "bids":   list[tuple[float, int]],  # best → worst, exactly 5 levels
  "asks":   list[tuple[float, int]]   # best → worst, exactly 5 levels
}

orb_state dict (managed by ORBTracker, read-only to other modules):
{
  "symbol":            str,
  "orb_high":          float or None,
  "orb_low":           float or None,
  "orb_mid":           float or None,
  "orb_range_pct":     float or None,
  "orb_avg_vol":       float or None,
  "orb_formed":        bool,
  "breakout_confirmed":bool,
  "breakout_ts":       float or None,
  "invalidated":       bool,
  "range_valid":       bool
}

Validation rules (enforced in this module):
- Any missing required tick field → log WARNING(symbol, field), discard tick
- ltp <= 0 or volume < 0 → discard, log WARNING
- depth: pad to exactly 5 levels with (0.0, 0) if broker sends fewer
- depth: sort bids descending by price, asks ascending by price
- Extra broker fields stripped before passing to callbacks
- spread_bps computed from depth — log WARNING and discard depth if
  best_ask <= best_bid (crossed book — data quality issue)
"""

import asyncio
import logging
import time
from profitedge import config

logger = logging.getLogger(__name__)

# Required tick fields
_REQUIRED_TICK_FIELDS = {"symbol", "ltp", "volume", "timestamp"}


class WebSocketHandler:
    """Async WebSocket feed handler with reconnection and validation.

    Attributes:
        last_tick_ts: Updated on every successful tick dispatch [P1].
    """

    last_tick_ts: float = 0.0

    def __init__(
        self,
        state_store,
        orb_tracker,
        on_tick,
        on_depth,
    ) -> None:
        """Initialise WebSocket handler."""
        self._state_store = state_store
        self._orb_tracker = orb_tracker
        self._on_tick = on_tick
        self._on_depth = on_depth
        self._subscribed_symbols: list[str] = []
        self._reconnect_attempts: int = 0
        self._max_attempts: int = config.MAX_RECONNECT_ATTEMPTS
        self._base_delay: float = config.RECONNECT_DELAY_SECS
        self._running: bool = False
        
        # Upstox specific
        import os
        from profitedge.feeds.upstox_mapper import get_mapper
        
        self.access_token = os.getenv("UPSTOX_ACCESS_TOKEN", "")
        self.streamer = None
        self.mapper = get_mapper()

        # Capture the asyncio loop so the Upstox background thread can send data into our async engine
        self._loop = asyncio.get_running_loop()

    def subscribe(self, symbols: list[str]) -> None:
        self._subscribed_symbols = list(symbols)
        logger.info(f"WebSocket: Prepared to subscribe to {len(symbols)} symbols")

    async def connect(self) -> None:
        import upstox_client
        
        if not self.access_token:
            logger.critical("WebSocket: Missing UPSTOX_ACCESS_TOKEN in environment to stream live data.")
            raise ValueError("Live connection requires UPSTOX_ACCESS_TOKEN")

        configuration = upstox_client.Configuration()
        configuration.access_token = self.access_token
        api_client = upstox_client.ApiClient(configuration)

        instrument_keys = []
        skipped = []
        for sym in self._subscribed_symbols:
            key = self.mapper.get_instrument_key(sym)
            if key:
                instrument_keys.append(key)
            else:
                skipped.append(sym)

        if skipped:
            logger.warning(f"WebSocket: Could not resolve {len(skipped)} symbols: {skipped}")

        if not instrument_keys:
            logger.error("WebSocket: No valid instrument keys to subscribe to.")
            return

        # SDK signature: MarketDataStreamerV3(api_client, instrumentKeys, mode)
        self.streamer = upstox_client.MarketDataStreamerV3(
            api_client=api_client,
            instrumentKeys=instrument_keys,
            mode="full"  # FULL mode sends Bids/Asks and Tick updates
        )

        # Wire Upstox synchronous callbacks
        self.streamer.on("message", self._on_upstox_message)
        self.streamer.on("error", self._on_upstox_error)
        self.streamer.on("close", self._on_upstox_close)
        self.streamer.on("open", self._on_upstox_open)

        logger.info(f"WebSocket: Connecting to Upstox — streaming {len(instrument_keys)} keys ({len(skipped)} unresolved)")
        
        # Connect starts the SDK's background WebSocket thread
        self.streamer.connect()
        self._running = True
        self._reconnect_attempts = 0

    def _on_upstox_open(self):
        logger.info("WebSocket: Successfully connected to Upstox Market Streamer.")

    def _on_upstox_close(self, close_code, close_reason):
        logger.warning(f"WebSocket: Upstox Stream closed. Code: {close_code}, Reason: {close_reason}")
        if self._running:
             # Schedule reconnection via the async loop safely
             asyncio.run_coroutine_threadsafe(self._reconnect(), self._loop)

    def _on_upstox_error(self, error):
        logger.error(f"WebSocket: Upstox Stream error: {error}")

    def _on_upstox_message(self, message):
        """Processes the Upstox dict/protobuf message in the background thread."""
        try:
            # message structure is usually a dictionary populated by the V3 streamer:
            # message = { "NSE_EQ|INE123...": { "ff": { "indexFF": ..., "marketFF": { "ltpc": { "ltp": 12.3 }, ... } } } }
            # Let's cleanly dispatch this back into our async engine.
            
            for instrument_key, feed_data in message.items():
                symbol = self.mapper.get_symbol(instrument_key)
                if not symbol:
                    continue

                if "ff" in feed_data and "marketFF" in feed_data["ff"]:
                    market_data = feed_data["ff"]["marketFF"]
                    
                    # 1. Extract LTP & Volume for a TICK
                    if "ltpc" in market_data:
                        ltpc = market_data["ltpc"]
                        ltp = float(ltpc.get("ltp", 0.0))
                        
                        # Upstox doesn't strictly give tick-by-tick delta volume in the 'ff' mode easily
                        # It gives cumulative volume. The core engine ORBTracker already handles cumulative volume smartly.
                        cum_vol = 0
                        if "marketLevel" in market_data and "volume" in market_data["marketLevel"]:
                           cum_vol = int(market_data["marketLevel"]["volume"])
                           
                        timestamp = time.time()
                        if ltp > 0:
                            raw_tick = {
                                "symbol": symbol,
                                "ltp": ltp,
                                "volume": cum_vol,
                                "timestamp": timestamp
                            }
                            tick = self.normalise_tick(raw_tick)
                            if tick:
                                asyncio.run_coroutine_threadsafe(self._on_tick(tick), self._loop)
                                self.last_tick_ts = timestamp

                    # 2. Extract Bids/Asks for DEPTH
                    if "marketLevel" in market_data and "bids" in market_data["marketLevel"]:
                        ml = market_data["marketLevel"]
                        
                        raw_depth = {
                            "symbol": symbol,
                            "bids": [(float(b.get("price", 0)), int(b.get("quantity", 0))) for b in ml.get("bids", [])],
                            "asks": [(float(a.get("price", 0)), int(a.get("quantity", 0))) for a in ml.get("asks", [])]
                        }
                        depth = self.normalise_depth(raw_depth)
                        if depth:
                            asyncio.run_coroutine_threadsafe(self._on_depth(depth), self._loop)

        except Exception as e:
            logger.debug(f"Upstox message parse error: {e}")

    async def listen(self) -> None:
        """The main async loop keeping the process alive and monitoring the background thread."""
        logger.info("WebSocket: listen() loop monitoring Upstox connection...")
        while self._running:
            try:
                await asyncio.sleep(1.0)
            except asyncio.CancelledError:
                logger.info("WebSocket: listen() cancelled — shutting down")
                self._running = False
                if self.streamer:
                    # Depending on SDK, auto-reconnect flag might need to be toggled
                    pass
                break

    async def _reconnect(self) -> None:
        self._reconnect_attempts += 1
        if self._reconnect_attempts > self._max_attempts:
            logger.critical(f"WebSocket: CRITICAL — {self._max_attempts} reconnect attempts failed. Feed DOWN.")
            self._running = False
            return

        delay = min(self._base_delay * (2 ** (self._reconnect_attempts - 1)), 60.0)
        logger.warning(f"WebSocket: Reconnecting in {delay:.0f}s (attempt {self._reconnect_attempts}/{self._max_attempts})")
        await asyncio.sleep(delay)

        try:
            await self.connect()
        except Exception as e:
            logger.error(f"WebSocket: Reconnect failed — {e}")

    # ──────────────────────────────────────────────────────────────────────
    #  DATA NORMALISATION AND VALIDATION
    # ──────────────────────────────────────────────────────────────────────

    def normalise_tick(self, raw: dict) -> dict | None:
        """Validate and normalise a raw tick payload.

        Args:
            raw: Raw tick dict from broker feed.

        Returns:
            Normalised tick dict, or None if validation fails.
        """
        # Check required fields
        for field in _REQUIRED_TICK_FIELDS:
            if field not in raw:
                sym = raw.get("symbol", "UNKNOWN")
                logger.warning(
                    f"Tick {sym}: missing required field '{field}' — discarded"
                )
                return None

        symbol = raw["symbol"]

        # Validate ltp
        try:
            ltp = float(raw["ltp"])
        except (ValueError, TypeError):
            logger.warning(
                f"Tick {symbol}: invalid ltp={raw['ltp']} — discarded"
            )
            return None

        if ltp <= 0:
            logger.warning(
                f"Tick {symbol}: ltp={ltp} <= 0 — discarded"
            )
            return None

        # Validate volume
        try:
            volume = int(raw["volume"])
        except (ValueError, TypeError):
            logger.warning(
                f"Tick {symbol}: invalid volume={raw['volume']} — discarded"
            )
            return None

        if volume < 0:
            logger.warning(
                f"Tick {symbol}: volume={volume} < 0 — discarded"
            )
            return None

        # Validate timestamp
        try:
            timestamp = float(raw["timestamp"])
        except (ValueError, TypeError):
            timestamp = time.time()

        # Strip extra fields — return only normalised fields
        return {
            "symbol": str(symbol),
            "ltp": ltp,
            "volume": volume,
            "timestamp": timestamp,
        }

    def normalise_depth(self, raw: dict) -> dict | None:
        """Validate and normalise a raw depth payload.

        Args:
            raw: Raw depth dict from broker feed.

        Returns:
            Normalised depth dict with exactly 5 bid/ask levels, or None.
        """
        if "symbol" not in raw:
            logger.warning("Depth: missing 'symbol' field — discarded")
            return None

        symbol = raw["symbol"]
        bids_raw = raw.get("bids", [])
        asks_raw = raw.get("asks", [])

        # Parse and validate bids
        bids = []
        for level in bids_raw:
            try:
                price = float(level[0])
                qty = int(level[1])
                bids.append((price, qty))
            except (ValueError, TypeError, IndexError):
                continue

        # Parse and validate asks
        asks = []
        for level in asks_raw:
            try:
                price = float(level[0])
                qty = int(level[1])
                asks.append((price, qty))
            except (ValueError, TypeError, IndexError):
                continue

        # Sort: bids descending by price, asks ascending by price
        bids.sort(key=lambda x: x[0], reverse=True)
        asks.sort(key=lambda x: x[0])

        # Pad to exactly 5 levels
        while len(bids) < 5:
            bids.append((0.0, 0))
        while len(asks) < 5:
            asks.append((0.0, 0))

        # Trim to exactly 5
        bids = bids[:5]
        asks = asks[:5]

        # Crossed book check: best_ask must be > best_bid
        best_bid = bids[0][0] if bids[0][0] > 0 else 0.0
        best_ask = asks[0][0] if asks[0][0] > 0 else 0.0

        if best_bid > 0 and best_ask > 0 and best_ask <= best_bid:
            logger.warning(
                f"Depth {symbol}: crossed book — "
                f"best_ask={best_ask:.2f} <= best_bid={best_bid:.2f} — discarded"
            )
            return None

        return {
            "symbol": str(symbol),
            "bids": bids,
            "asks": asks,
        }

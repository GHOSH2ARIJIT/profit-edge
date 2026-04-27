"""
ProfitEdge AI Ultra v3.1 — Main Entry Point
=============================================
NSE Intraday Momentum Engine
Wires all modules together. Contains NO strategy logic, NO signal math, NO risk math.
"""

import asyncio
import csv
import logging
import os
import signal
import sys
import time
from collections import deque
from pathlib import Path

# Force UTF-8 encoding for stdout on Windows
if sys.platform == "win32":
    try:
        sys.stdout.reconfigure(encoding='utf-8')
    except AttributeError:
        pass

# Load environment variables early
try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass

from profitedge import config
from profitedge.broker.paper_broker import PaperBroker
from profitedge.core.order_router import OrderRouter
from profitedge.core.orb_tracker import ORBTracker
from profitedge.core.risk_manager import RiskManager
from profitedge.core.signal_engine import SignalEngine
from profitedge.core.state_store import StateStore
from profitedge.display.dashboard import Dashboard
from profitedge.feeds.websocket_handler import WebSocketHandler
from profitedge.utils.time_utils import (
    epoch_now,
    is_within_session,
    now_ist,
    parse_hhmm,
    seconds_since,
)
from profitedge.utils.event_calendar import get_nse_results_today
from profitedge.feeds.gap_scanner import run_gap_scan, get_gap_symbols_and_sectors

# ─── Logging setup ────────────────────────────────────────────────────────────
log_level = os.getenv("LOG_LEVEL", "INFO").upper()
logging.basicConfig(
    level=getattr(logging, log_level, logging.INFO),
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler(
            f"profitedge_{time.strftime('%Y%m%d')}.log",
            mode="a",
            encoding="utf-8",
        ),
    ],
)
logger = logging.getLogger("profitedge.main")

# ─── ASCII Banner ─────────────────────────────────────────────────────────────
BANNER = r"""
╔══════════════════════════════════════════════════════════════════╗
║                                                                  ║
║     ██████╗ ██████╗  ██████╗ ███████╗██╗████████╗               ║
║     ██╔══██╗██╔══██╗██╔═══██╗██╔════╝██║╚══██╔══╝               ║
║     ██████╔╝██████╔╝██║   ██║█████╗  ██║   ██║                  ║
║     ██╔═══╝ ██╔══██╗██║   ██║██╔══╝  ██║   ██║                  ║
║     ██║     ██║  ██║╚██████╔╝██║     ██║   ██║                  ║
║     ╚═╝     ╚═╝  ╚═╝ ╚═════╝ ╚═╝     ╚═╝   ╚═╝                  ║
║                                                                  ║
║     ███████╗██████╗  ██████╗ ███████╗                            ║
║     ██╔════╝██╔══██╗██╔════╝ ██╔════╝                            ║
║     █████╗  ██║  ██║██║  ███╗█████╗                              ║
║     ██╔══╝  ██║  ██║██║   ██║██╔══╝                              ║
║     ███████╗██████╔╝╚██████╔╝███████╗                            ║
║     ╚══════╝╚═════╝  ╚═════╝ ╚══════╝                            ║
║                                                                  ║
║     AI Ultra v3.1 — NSE Intraday Momentum Engine                 ║
║     ORB × VWAP Confluence × Order Flow Asymmetry                 ║
║                                                                  ║
╚══════════════════════════════════════════════════════════════════╝
"""


def validate_watchlist_freshness(watchlist_path: Path) -> None:
    """Check that watchlists.csv is not stale.

    Rejects watchlists older than config.WATCHLIST_MAX_AGE_HOURS hours.
    Logs CRITICAL and raises SystemExit if stale.
    """
    if not watchlist_path.exists():
        logger.critical(
            f"CRITICAL: watchlists.csv not found at {watchlist_path}. "
            f"Run screener first:  python -m profitedge.screener"
        )
        raise SystemExit(1)

    mod_time = watchlist_path.stat().st_mtime
    age_hours = (time.time() - mod_time) / 3600.0
    max_age = config.WATCHLIST_MAX_AGE_HOURS

    if age_hours > max_age:
        age_str = f"{age_hours:.1f}"
        logger.critical(
            f"CRITICAL: Stale watchlist — watchlists.csv is {age_str} hours "
            f"old (limit: {max_age}h). Run screener.py NOW.\n"
            f"    python -m profitedge.screener"
        )
        print("\n" + "=" * 70)
        print(f"  ⛔ STALE WATCHLIST — {age_str} hours old (limit: {max_age}h)")
        print(f"  Run the overnight screener to generate a fresh one:")
        print(f"     python -m profitedge.screener")
        print("=" * 70 + "\n")
        raise SystemExit(1)

    logger.info(
        f"Watchlist freshness OK — {age_hours:.1f}h old "
        f"(limit: {max_age}h)"
    )


def load_watchlist() -> tuple[list[str], dict[str, str]]:
    """Load watchlists.csv and return (symbols, {symbol: sector}).

    Validates freshness before loading. Aborts if stale.

    Returns:
        Tuple of (list of symbol strings, dict mapping symbol to sector).
    """
    watchlist_path = Path(__file__).parent / config.WATCHLIST_PATH

    # ── Freshness gate — reject stale watchlists ──────────────────────────
    validate_watchlist_freshness(watchlist_path)

    symbols = []
    symbol_sectors = {}

    with open(watchlist_path, "r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            sym = row["symbol"].strip()
            sector = row.get("sector", "").strip()
            symbols.append(sym)
            symbol_sectors[sym] = sector

    logger.info(f"Loaded {len(symbols)} symbols from {watchlist_path}")
    return symbols, symbol_sectors


async def main() -> None:
    """Main async entry point — startup, wire, run."""

    # ── 1. Banner ─────────────────────────────────────────────────────────
    print(BANNER)

    # ── 2–3. Mode check ──────────────────────────────────────────────────
    live_env = os.getenv(config.PROFITEDGE_LIVE_ENV_VAR, "0")
    if live_env == "1":
        print("\n" + "=" * 60)
        print("  ⚠️  WARNING: LIVE TRADING MODE ACTIVATED ⚠️")
        print("  Real capital is AT RISK. Orders WILL be placed.")
        print("  Starting in 5 seconds... Press Ctrl+C to abort.")
        print("=" * 60 + "\n")
        await asyncio.sleep(5)
        config.PAPER_MODE = False
        logger.warning("LIVE MODE ENABLED — real orders will be placed")
    else:
        print("\n  📋 PAPER MODE — safe to run (no real orders)\n")
        config.PAPER_MODE = True
        logger.info("PAPER MODE — simulated trading")

    # ── 4. Load watchlist ─────────────────────────────────────────────────
    watchlist_symbols, symbol_sectors = load_watchlist()

    # ── 4b. Morning Gap Scanner ───────────────────────────────────────────────
    ist_now = now_ist()
    if ist_now.hour == 9 and ist_now.minute <= 20:
        logger.info("Running morning gap scanner (09:00–09:20 window)...")
        try:
            gap_results = run_gap_scan()
            if gap_results:
                gap_syms, gap_secs = get_gap_symbols_and_sectors(gap_results)
                print("\n" + "=" * 65)
                print("  ⚡ GAP SCANNER — Adding to watchlist:")
                for r in gap_results:
                    print(f"     {r['symbol']:<18} +{r['gap_pct']:.1f}%  vol={r['vol_ratio']:.1f}x")
                print("=" * 65 + "\n")
                for sym in gap_syms:
                    if sym not in watchlist_symbols:
                        watchlist_symbols.insert(0, sym)
                        symbol_sectors[sym] = gap_secs[sym]
                logger.info(f"Gap scanner added {len(gap_syms)} symbols to watchlist")
        except Exception as e:
            logger.error(f"Gap scanner failed (non-fatal, continuing): {e}")
    else:
        logger.info(
            f"Gap scanner skipped — outside 09:00–09:20 window "
            f"(current: {ist_now.strftime('%H:%M')})"
        )

    # ── 5. Build full symbol list ─────────────────────────────────────────
    sector_indices = list(set(config.SECTOR_INDEX_MAP.values()))
    full_symbols = list(set(
        watchlist_symbols
        + config.INDEX_SYMBOLS
        + [config.INDIA_VIX_SYMBOL]
        + sector_indices
    ))
    logger.info(f"Full symbol universe: {len(full_symbols)} symbols")

    # ── 6. StateStore ─────────────────────────────────────────────────────
    state_store = StateStore(full_symbols, symbol_sectors)

    # ── 7. ORBTracker ─────────────────────────────────────────────────────
    orb_tracker = ORBTracker(full_symbols)

    # ── 8. Shared LTP map ─────────────────────────────────────────────────
    symbol_ltp_map = {sym: 0.0 for sym in full_symbols}

    # ── 9. Broker and Token Validation ────────────────────────────────────
    access_token = os.getenv("UPSTOX_ACCESS_TOKEN", "").strip()
    if not access_token:
        print("\n" + "=" * 80)
        print("  ⛔ CRITICAL ERROR: MISSING UPSTOX TOKEN")
        print("  Even in Paper Mode, ProfitEdge requires live market data from Upstox.")
        print("  Please generate your daily token and set it in your .env file:")
        print("  UPSTOX_ACCESS_TOKEN=your_token_here")
        print("=" * 80 + "\n")
        logger.critical("Missing UPSTOX_ACCESS_TOKEN.")
        sys.exit(1)

    initial_capital = float(os.getenv("INITIAL_CAPITAL", "500000"))
    
    if config.PAPER_MODE:
        broker = PaperBroker(initial_capital, symbol_ltp_map)
        logger.info(f"PaperBroker initialised with ₹{initial_capital:,.0f} (Powered by Live Upstox Data)")
    else:
        from profitedge.broker.upstox_broker import UpstoxBroker
        # This will internally hit Upstox API and crash with helpful errors if the token is expired
        broker = UpstoxBroker(access_token)
        logger.warning("UpstoxBroker connected. REAL ORDERS WILL FLOW TO MARKET.")

    # ── 10. OrderRouter ───────────────────────────────────────────────────
    order_router = OrderRouter(broker, state_store)

    # ── 11. RiskManager ──────────────────────────────────────────────────
    risk_manager = RiskManager(order_router, state_store)

    # ── 12. SignalEngine ──────────────────────────────────────────────────
    signal_engine = SignalEngine()

    # ── 13. Shared state ──────────────────────────────────────────────────
    order_log = order_router.order_log
    last_decisions: dict = {}
    session_stats: dict = {
        "trade_count": 0,
        "win_count": 0,
        "session_pnl": 0.0,
        "consecutive_losses": 0,
        "daily_loss_halted": False,
        "consecutive_loss_halted": False,
        "order_router_ref": {
            "active_positions_keys": [],
        },
    }

    # ── 14. Health state [P1] ─────────────────────────────────────────────
    health_state: dict = {
        "last_tick_ts": 0.0,
        "last_broker_poll_ts": 0.0,
        "rss_mb": 0.0,
        "feed_stalled": False,
        "broker_stale": False,
        "memory_critical": False,
        "uptime_start": time.time(),
    }

    # ── 15. Dashboard ─────────────────────────────────────────────────────
    dashboard = Dashboard(
        state_store, orb_tracker, order_log,
        session_stats, last_decisions, health_state,
    )

    # ── 16. Event calendar (fetch once at session start) ──────────────────
    results_symbols = get_nse_results_today()
    if results_symbols:
        logger.info(f"Today's results stocks ({len(results_symbols)}): {results_symbols}")
    else:
        logger.info("No corporate events detected for today")

    # ── on_tick callback ──────────────────────────────────────────────────
    async def on_tick(tick: dict) -> None:
        state_store.update_tick(tick)
        orb_tracker.update(tick)
        symbol_ltp_map[tick["symbol"]] = tick["ltp"]
        health_state["last_tick_ts"] = time.time()

    # ── on_depth callback ─────────────────────────────────────────────────
    async def on_depth(depth: dict) -> None:
        state_store.update_depth(depth)

    # ── 16–17. WebSocket ──────────────────────────────────────────────────
    ws_handler = WebSocketHandler(state_store, orb_tracker, on_tick, on_depth)
    ws_handler.subscribe(full_symbols)

    # ══════════════════════════════════════════════════════════════════════
    #  TASK DEFINITIONS
    # ══════════════════════════════════════════════════════════════════════

    async def ws_connect_and_listen():
        """Task A: WebSocket connection and listen loop."""
        while True:
            try:
                await ws_handler.connect()
                await ws_handler.listen()
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"ws_connect_and_listen error: {e}")
                await asyncio.sleep(config.RECONNECT_DELAY_SECS)

    async def signal_loop():
        """Task D: Main signal evaluation cycle."""
        while True:
            try:
                if not is_within_session(config.TRADE_START, config.TRADE_END):
                    await asyncio.sleep(1.0)
                    continue

                index_snapshots = state_store.get_index_snapshots()
                active_pos_count = len(order_router.active_positions)

                for symbol in watchlist_symbols:
                    snapshot = state_store.get_snapshot(symbol)
                    decision = signal_engine.evaluate(
                        symbol,
                        snapshot,
                        index_snapshots,
                        orb_tracker,
                        active_pos_count,
                        active_positions=order_router.active_positions,
                        state_store=state_store,
                        results_symbols=results_symbols,
                    )
                    last_decisions[symbol] = decision

                    if decision.trigger:
                        equity = await broker.get_account_equity()
                        asyncio.create_task(
                            order_router.submit_iceberg_entry(
                                decision, snapshot, equity
                            )
                        )

                # Update session stats for dashboard
                session_stats["trade_count"] = order_router.trade_count
                session_stats["win_count"] = order_router.win_count
                session_stats["session_pnl"] = order_router.session_pnl
                session_stats["consecutive_losses"] = order_router.consecutive_losses
                session_stats["daily_loss_halted"] = order_router.daily_loss_halted
                session_stats["consecutive_loss_halted"] = order_router.consecutive_loss_halted
                session_stats["order_router_ref"]["active_positions_keys"] = list(
                    order_router.active_positions.keys()
                )

                await asyncio.sleep(config.SIGNAL_LOOP_SLEEP_MS / 1000)

            except asyncio.CancelledError:
                break
            except Exception as e:
                logging.exception(f"signal_loop error: {e}")
                await asyncio.sleep(1.0)

    async def cooldown_refresh_loop():
        """Task E: Refresh cooldown locks every second."""
        while True:
            try:
                await asyncio.sleep(config.COOLDOWN_REFRESH_SECS)
                state_store.refresh_cooldowns()
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"cooldown_refresh_loop error: {e}")

    async def orb_daily_reset_loop():
        """Task F: Reset ORB tracker at 09:14:30 IST each day."""
        while True:
            try:
                current = now_ist()
                target = current.replace(
                    hour=9, minute=14, second=30, microsecond=0
                )

                # If we've already passed today's reset time, target tomorrow
                if current.time() >= parse_hhmm("09:14").replace(second=30):
                    import datetime as dt
                    target += dt.timedelta(days=1)

                wait_secs = (target - current).total_seconds()
                if wait_secs > 0:
                    await asyncio.sleep(wait_secs)

                orb_tracker.reset_daily()
                state_store.reset_daily()
                order_router.reset_daily()
                logger.info("Daily reset complete (ORB + StateStore + OrderRouter)")

                # Sleep until next day
                await asyncio.sleep(60)

            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"orb_daily_reset_loop error: {e}")
                await asyncio.sleep(60)

    async def health_monitor_loop():
        """Task G [P1]: Operational health monitor.

        Detects: feed stall, broker staleness, memory budget breach.
        Must catch ALL exceptions and never crash.
        """
        try:
            import psutil
            proc = psutil.Process()
        except ImportError:
            logger.warning(
                "psutil not installed — memory monitoring disabled"
            )
            proc = None

        while True:
            try:
                await asyncio.sleep(config.HEALTH_CHECK_SECS)

                # Feed stall check
                feed_age = time.time() - health_state["last_tick_ts"]
                if (
                    feed_age > config.FEED_STALL_SECS
                    and health_state["last_tick_ts"] > 0
                ):
                    health_state["feed_stalled"] = True
                    logger.warning(
                        f"FEED STALLED — no tick for {feed_age:.1f}s"
                    )
                else:
                    health_state["feed_stalled"] = False

                # Broker staleness check
                broker_age = time.time() - health_state["last_broker_poll_ts"]
                if (
                    broker_age > config.BROKER_STALE_SECS
                    and health_state["last_broker_poll_ts"] > 0
                ):
                    health_state["broker_stale"] = True
                    logger.warning(
                        f"BROKER STATUS STALE — last poll {broker_age:.1f}s ago"
                    )
                else:
                    health_state["broker_stale"] = False

                # Update broker poll ts from broker instance
                if hasattr(broker, "last_broker_poll_ts"):
                    health_state["last_broker_poll_ts"] = broker.last_broker_poll_ts

                # Memory check
                if proc is not None:
                    rss_mb = proc.memory_info().rss / (1024 * 1024)
                    health_state["rss_mb"] = rss_mb
                    budget_pct = (
                        (rss_mb / config.MEMORY_BUDGET_MB) * 100
                    )
                    if budget_pct > config.MEMORY_CRITICAL_PCT:
                        health_state["memory_critical"] = True
                        logger.critical(
                            f"MEMORY CRITICAL — RSS {rss_mb:.0f}MB is "
                            f"{budget_pct:.0f}% of "
                            f"{config.MEMORY_BUDGET_MB}MB budget"
                        )
                    else:
                        health_state["memory_critical"] = False

            except asyncio.CancelledError:
                break
            except Exception as e:
                logging.exception(f"health_monitor_loop error: {e}")

    # ══════════════════════════════════════════════════════════════════════
    #  LAUNCH ALL TASKS
    # ══════════════════════════════════════════════════════════════════════

    tasks = []
    try:
        tasks = [
            asyncio.create_task(ws_connect_and_listen(), name="ws_feed"),
            asyncio.create_task(
                risk_manager.monitor_positions(), name="risk_monitor"
            ),
            asyncio.create_task(dashboard.run(), name="dashboard"),
            asyncio.create_task(signal_loop(), name="signal_loop"),
            asyncio.create_task(
                cooldown_refresh_loop(), name="cooldown_refresh"
            ),
            asyncio.create_task(
                orb_daily_reset_loop(), name="orb_daily_reset"
            ),
            asyncio.create_task(
                health_monitor_loop(), name="health_monitor"
            ),
        ]

        logger.info(f"All {len(tasks)} tasks launched")

        # Wait for all tasks (they run forever until cancelled)
        await asyncio.gather(*tasks)

    except KeyboardInterrupt:
        logger.info("KeyboardInterrupt received — initiating shutdown")
    except Exception as e:
        logger.critical(f"Fatal error in main: {e}", exc_info=True)
    finally:
        # ── Graceful Shutdown ─────────────────────────────────────────────
        logger.info("SHUTDOWN — initiating graceful exit")

        # Cancel all tasks
        for task in tasks:
            task.cancel()

        # Wait for cancellation
        await asyncio.gather(*tasks, return_exceptions=True)

        # EOD square-off for any remaining positions
        logger.info("SHUTDOWN — EOD square-off triggered")
        exit_tasks = []
        for symbol in list(order_router.active_positions.keys()):
            snap = state_store.get_snapshot(symbol)
            pos = snap.get("position")
            if pos:
                exit_tasks.append(
                    order_router.submit_exit(
                        symbol, pos["qty"], "shutdown"
                    )
                )

        if exit_tasks:
            await asyncio.gather(*exit_tasks, return_exceptions=True)
            logger.info(f"Closed {len(exit_tasks)} remaining positions")

        # Final session summary
        print("\n" + "=" * 60)
        print("  SESSION SUMMARY")
        print("=" * 60)
        print(f"  Trades:         {order_router.trade_count}")
        print(f"  Wins:           {order_router.win_count}")
        losses = order_router.trade_count - order_router.win_count
        print(f"  Losses:         {losses}")
        wr = (
            order_router.win_count / order_router.trade_count * 100
            if order_router.trade_count > 0
            else 0.0
        )
        print(f"  Win Rate:       {wr:.1f}%")
        print(f"  Session PnL:    ₹{order_router.session_pnl:+,.2f}")
        equity = await broker.get_account_equity()
        print(f"  Final Equity:   ₹{equity:,.2f}")
        print("=" * 60)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\nShutdown complete.")

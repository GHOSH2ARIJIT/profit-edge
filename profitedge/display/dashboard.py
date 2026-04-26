"""
ProfitEdge AI Ultra v3.1 — Rich Terminal Dashboard
=====================================================
6-panel terminal UI using rich library.
Non-blocking — uses asyncio for refresh loop.
"""

import asyncio
import logging
import time
from collections import deque

from rich.console import Console
from rich.layout import Layout
from rich.live import Live
from rich.panel import Panel
from rich.table import Table
from rich.text import Text

from profitedge import config
from profitedge.utils.time_utils import (
    get_current_phase,
    ist_time_str,
    now_ist,
    seconds_since,
)

logger = logging.getLogger(__name__)


class Dashboard:
    """Rich terminal dashboard with 6 panels."""

    def __init__(
        self,
        state_store,
        orb_tracker,
        order_log: deque,
        session_stats: dict,
        last_decisions: dict,
        health_state: dict,
    ) -> None:
        """Initialise dashboard.

        Args:
            state_store: StateStore instance.
            orb_tracker: ORBTracker instance.
            order_log: Shared deque of order log entries.
            session_stats: Shared dict with session statistics.
            last_decisions: {symbol: SignalDecision} dict.
            health_state: Shared health monitor state dict [P1].
        """
        self.state_store = state_store
        self.orb_tracker = orb_tracker
        self.order_log = order_log
        self.session_stats = session_stats
        self.last_decisions = last_decisions
        self.health_state = health_state
        self.console = Console()

    async def run(self) -> None:
        """Start the dashboard refresh loop.

        Runs non-blocking with asyncio.sleep for refresh intervals.
        """
        logger.info("Dashboard: Starting...")

        try:
            with Live(
                self._build_layout(),
                console=self.console,
                refresh_per_second=1000 / config.DASHBOARD_REFRESH_MS,
                screen=True,
            ) as live:
                while True:
                    try:
                        layout = await asyncio.to_thread(self._build_layout)
                        live.update(layout)
                        await asyncio.sleep(config.DASHBOARD_REFRESH_MS / 1000)
                    except asyncio.CancelledError:
                        break
                    except Exception as e:
                        logger.error(f"Dashboard render error: {e}")
                        await asyncio.sleep(1.0)
        except KeyboardInterrupt:
            self.console.print(
                "\n[bold yellow]Dashboard shutdown — KeyboardInterrupt[/]"
            )
        except Exception as e:
            logger.error(f"Dashboard fatal error: {e}")

    def _build_layout(self) -> Layout:
        """Build the complete 6-panel layout."""
        layout = Layout()

        layout.split_column(
            Layout(name="health", size=3),
            Layout(name="orb", size=8),
            Layout(name="signals", ratio=3),
            Layout(name="positions", size=8),
            Layout(name="summary", size=3),
            Layout(name="log", size=12),
        )

        layout["health"].update(self._panel_health())
        layout["orb"].update(self._panel_orb())
        layout["signals"].update(self._panel_signals())
        layout["positions"].update(self._panel_positions())
        layout["summary"].update(self._panel_summary())
        layout["log"].update(self._panel_order_log())

        return layout

    # ──────────────────────────────────────────────────────────────────────
    #  PANEL 1 — System Health [P1]
    # ──────────────────────────────────────────────────────────────────────

    def _panel_health(self) -> Panel:
        """Build health status strip."""
        h = self.health_state

        # Feed status
        feed_age = seconds_since(h.get("last_tick_ts", 0.0))
        if h.get("feed_stalled", False):
            feed_str = f"[bold yellow]⚠ STALLED ({feed_age:.0f}s)[/]"
        elif h.get("last_tick_ts", 0.0) > 0:
            feed_str = "[bold green]✅ LIVE[/]"
        else:
            feed_str = "[dim]⏳ WAITING[/]"

        # Broker status
        broker_age = seconds_since(h.get("last_broker_poll_ts", 0.0))
        if h.get("broker_stale", False):
            broker_str = f"[bold yellow]⚠ STALE ({broker_age:.0f}s)[/]"
        elif h.get("last_broker_poll_ts", 0.0) > 0:
            broker_str = "[bold green]✅ OK[/]"
        else:
            broker_str = "[dim]⏳ IDLE[/]"

        # Memory
        rss_mb = h.get("rss_mb", 0.0)
        budget = config.MEMORY_BUDGET_MB
        pct = (rss_mb / budget * 100) if budget > 0 else 0
        if h.get("memory_critical", False):
            mem_str = f"[bold red]{rss_mb:.0f}MB / {budget}MB ({pct:.0f}%)[/]"
        else:
            mem_str = f"[green]{rss_mb:.0f}MB / {budget}MB ({pct:.0f}%)[/]"

        # Uptime
        uptime_secs = time.time() - h.get("uptime_start", time.time())
        hours = int(uptime_secs // 3600)
        mins = int((uptime_secs % 3600) // 60)
        secs_r = int(uptime_secs % 60)
        uptime_str = f"{hours:02d}:{mins:02d}:{secs_r:02d}"

        # Phase & VIX
        phase = get_current_phase()
        vix_snap = self.state_store.get_snapshot(config.INDIA_VIX_SYMBOL)
        vix_val = vix_snap.get("ltp", 0.0) if vix_snap else 0.0

        from profitedge.core.signal_engine import get_vix_regime
        regime, _, _ = get_vix_regime(vix_val if vix_val > 0 else None)

        status_line = (
            f"Feed: {feed_str}  |  Broker: {broker_str}  |  "
            f"Memory: {mem_str}  |  Uptime: {uptime_str}  |  "
            f"Phase: [bold cyan]{phase}[/]  |  "
            f"VIX: {vix_val:.1f} [{regime}]"
        )

        return Panel(
            Text.from_markup(status_line),
            title="[bold]ProfitEdge AI Ultra v3.1 — System Health[/]",
            border_style="bright_blue",
        )

    # ──────────────────────────────────────────────────────────────────────
    #  PANEL 2 — ORB Status
    # ──────────────────────────────────────────────────────────────────────

    def _panel_orb(self) -> Panel:
        """Build ORB status table."""
        table = Table(
            show_header=True,
            header_style="bold magenta",
            expand=True,
            padding=(0, 1),
        )
        table.add_column("Symbol", style="bold", width=12)
        table.add_column("Sector", width=12)
        table.add_column("Range%", justify="right", width=8)
        table.add_column("ORB High", justify="right", width=10)
        table.add_column("ORB Low", justify="right", width=10)
        table.add_column("Breakout", justify="center", width=9)
        table.add_column("Vol Surge", justify="center", width=9)
        table.add_column("Valid", justify="center", width=7)

        for symbol, decision in sorted(self.last_decisions.items()):
            orb = self.orb_tracker.get_orb_state(symbol)
            sector = self.state_store.get_sector(symbol)

            if orb.invalidated:
                style = "red"
            elif orb.breakout_confirmed and not orb.invalidated:
                style = "green"
            elif orb.orb_formed:
                style = "white"
            else:
                style = "dim"

            breakout = "✅" if orb.breakout_confirmed else "⬜"
            vol_ok = "✅" if orb.breakout_volume_ok else "⬜"
            valid = "✅" if orb.range_valid and not orb.invalidated else "⬜"

            if orb.orb_formed:
                table.add_row(
                    symbol,
                    sector or "-",
                    f"{orb.orb_range_pct:.2f}",
                    f"{orb.orb_high:.2f}",
                    f"{orb.orb_low:.2f}" if orb.orb_low != float("inf") else "-",
                    breakout,
                    vol_ok,
                    valid,
                    style=style,
                )
            else:
                table.add_row(
                    symbol, sector or "-", "-", "-", "-", "⬜", "⬜", "⬜",
                    style="dim",
                )

        return Panel(table, title="[bold]ORB Status[/]", border_style="magenta")

    # ──────────────────────────────────────────────────────────────────────
    #  PANEL 3 — Signal Monitor
    # ──────────────────────────────────────────────────────────────────────

    def _panel_signals(self) -> Panel:
        """Build signal monitor table."""
        table = Table(
            show_header=True,
            header_style="bold cyan",
            expand=True,
            padding=(0, 1),
        )
        table.add_column("Symbol", style="bold", width=12)
        table.add_column("Sector", width=10)
        table.add_column("Phase", width=6)
        table.add_column("LTP", justify="right", width=9)
        table.add_column("VWAP%", justify="right", width=7)
        table.add_column("OBI", justify="right", width=6)
        table.add_column("VolR", justify="right", width=6)
        table.add_column("SpBPS", justify="right", width=6)
        table.add_column("ORB✓", justify="center", width=5)
        table.add_column("VWAP✓", justify="center", width=5)
        table.add_column("Flow✓", justify="center", width=5)
        table.add_column("TRIGGER", justify="center", width=9)
        table.add_column("Blocked By", width=16)

        for symbol in sorted(self.last_decisions.keys()):
            decision = self.last_decisions[symbol]
            snap = self.state_store.get_snapshot(symbol)

            # Edge checks
            edges = decision.edge_scores
            orb_check = "✅" if edges.get("ORB_Breakout") else "⬜"
            vwap_check = "✅" if edges.get("VWAP_Confluence") else "⬜"
            flow_check = "✅" if edges.get("OrderFlow_Asymmetry") else "⬜"

            # Trigger
            if decision.trigger:
                trigger_str = "[bold green]▲ LONG[/]"
            else:
                trigger_str = "[dim]-[/]"

            # Spread BPS color
            sp_bps = decision.spread_bps
            if sp_bps > config.MAX_SPREAD_BPS_HARD:
                sp_color = "red"
            elif sp_bps > config.MAX_SPREAD_BPS_HARD * 0.75:
                sp_color = "yellow"
            else:
                sp_color = "white"

            # Blocked by
            blocked = decision.blocked_by
            if blocked != "NONE":
                blocked_str = f"[dim yellow]{blocked}[/]"
            else:
                blocked_str = "[green]NONE[/]"

            table.add_row(
                symbol,
                snap.get("sector", "-") or "-",
                decision.phase[:5],
                f"{snap.get('ltp', 0.0):.2f}",
                f"{decision.vwap_gap_pct:.2f}",
                f"{decision.obi:.2f}",
                f"{decision.volume_ratio:.2f}",
                f"[{sp_color}]{sp_bps:.1f}[/]",
                orb_check,
                vwap_check,
                flow_check,
                trigger_str,
                blocked_str,
            )

        return Panel(
            table,
            title="[bold]Signal Monitor — 3-Edge Conjunction[/]",
            border_style="cyan",
        )

    # ──────────────────────────────────────────────────────────────────────
    #  PANEL 4 — Open Positions
    # ──────────────────────────────────────────────────────────────────────

    def _panel_positions(self) -> Panel:
        """Build open positions table."""
        table = Table(
            show_header=True,
            header_style="bold yellow",
            expand=True,
            padding=(0, 1),
        )
        table.add_column("Symbol", style="bold", width=12)
        table.add_column("Sector", width=10)
        table.add_column("Entry", justify="right", width=9)
        table.add_column("LTP", justify="right", width=9)
        table.add_column("PnL%", justify="right", width=8)
        table.add_column("SL", justify="right", width=9)
        table.add_column("TP1", justify="right", width=9)
        table.add_column("TP2", justify="right", width=9)
        table.add_column("Trail", justify="center", width=6)
        table.add_column("BE", justify="center", width=4)
        table.add_column("Held(s)", justify="right", width=8)

        for symbol in self.session_stats.get("order_router_ref", {}).get(
            "active_positions_keys", []
        ):
            snap = self.state_store.get_snapshot(symbol)
            pos = snap.get("position")
            if pos is None:
                continue

            ltp = snap.get("ltp", 0.0)
            entry = pos["entry_price"]
            pnl_pct = (ltp - entry) / entry * 100.0 if entry > 0 else 0.0
            pnl_color = "green" if pnl_pct >= 0 else "red"

            held_secs = time.time() - pos["entry_time"]
            trail = "✅" if pos.get("trailing_active") else "⬜"
            be = "✅" if pos.get("breakeven_moved") else "⬜"

            table.add_row(
                symbol,
                pos.get("sector", "-"),
                f"{entry:.2f}",
                f"{ltp:.2f}",
                f"[{pnl_color}]{pnl_pct:+.2f}%[/]",
                f"{pos['sl']:.2f}",
                f"{pos['tp1']:.2f}",
                f"{pos['tp2']:.2f}",
                trail,
                be,
                f"{held_secs:.0f}",
            )

        if not self.session_stats.get("order_router_ref", {}).get(
            "active_positions_keys", []
        ):
            table.add_row(
                "[dim]No open positions[/]",
                "", "", "", "", "", "", "", "", "", "",
            )

        return Panel(
            table, title="[bold]Open Positions[/]", border_style="yellow"
        )

    # ──────────────────────────────────────────────────────────────────────
    #  PANEL 5 — Session Summary
    # ──────────────────────────────────────────────────────────────────────

    def _panel_summary(self) -> Panel:
        """Build session summary strip."""
        stats = self.session_stats
        trades = stats.get("trade_count", 0)
        wins = stats.get("win_count", 0)
        losses = trades - wins
        win_rate = (wins / trades * 100) if trades > 0 else 0.0
        pnl = stats.get("session_pnl", 0.0)
        consec = stats.get("consecutive_losses", 0)

        # Status
        is_paper = config.PAPER_MODE
        daily_halt = stats.get("daily_loss_halted", False)
        consec_halt = stats.get("consecutive_loss_halted", False)

        if daily_halt:
            status = "[bold red blink]HALTED-DAILY[/]"
        elif consec_halt:
            status = "[bold red blink]HALTED-CONSEC[/]"
        elif is_paper:
            status = "[bold blue]PAPER[/]"
        else:
            status = "[bold red]LIVE[/]"

        vix_snap = self.state_store.get_snapshot(config.INDIA_VIX_SYMBOL)
        vix_val = vix_snap.get("ltp", 0.0)
        phase = get_current_phase()

        pnl_color = "green" if pnl >= 0 else "red"

        summary = (
            f"Trades: {trades}  |  W: {wins}  |  L: {losses}  |  "
            f"WinRate: {win_rate:.1f}%  |  "
            f"Gross PnL: [{pnl_color}]₹{pnl:+,.0f}[/]  |  "
            f"Consec: {consec}  |  Status: [{status}]  |  "
            f"VIX: {vix_val:.1f}  |  Phase: {phase}"
        )

        return Panel(
            Text.from_markup(summary),
            title="[bold]Session Summary[/]",
            border_style="bright_green",
        )

    # ──────────────────────────────────────────────────────────────────────
    #  PANEL 6 — Order Log
    # ──────────────────────────────────────────────────────────────────────

    def _panel_order_log(self) -> Panel:
        """Build order log table (most recent at top)."""
        table = Table(
            show_header=True,
            header_style="bold white",
            expand=True,
            padding=(0, 1),
        )
        table.add_column("Time(IST)", width=10)
        table.add_column("Symbol", width=12)
        table.add_column("Event", width=16)
        table.add_column("Price", justify="right", width=10)
        table.add_column("Qty", justify="right", width=7)
        table.add_column("Reason", width=16)
        table.add_column("PnL%", justify="right", width=8)

        # Event colour mapping
        event_colors = {
            "ENTRY": "blue",
            "TAKE_PROFIT_1": "cyan",
            "TAKE_PROFIT_2": "bright_green",
            "TRAILING_STOP": "yellow",
            "STOP_LOSS": "red",
            "MOMENTUM_DECAY": "dark_orange",
            "EOD_SQUARE_OFF": "magenta",
            "CANCEL": "grey50",
            "HALT": "bold red",
            "SHUTDOWN": "bold red",
        }

        # Show most recent first
        entries = list(self.order_log)
        entries.reverse()

        for entry in entries[:config.ORDER_LOG_MAXLEN]:
            event = entry.get("event", "").upper()
            color = event_colors.get(event, "white")
            pnl = entry.get("pnl_pct", 0.0)
            pnl_color = "green" if pnl >= 0 else "red"

            table.add_row(
                entry.get("time", "-"),
                entry.get("symbol", "-"),
                f"[{color}]{event}[/]",
                f"{entry.get('price', 0.0):.2f}",
                str(entry.get("qty", 0)),
                entry.get("reason", "-"),
                f"[{pnl_color}]{pnl:+.2f}%[/]",
            )

        if not entries:
            table.add_row(
                "[dim]No trades yet[/]", "", "", "", "", "", "",
            )

        return Panel(
            table, title="[bold]Order Log[/]", border_style="bright_white"
        )

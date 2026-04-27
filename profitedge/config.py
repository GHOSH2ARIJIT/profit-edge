"""
ProfitEdge AI Ultra v3.1 — Centralised Configuration
=====================================================
Single source of truth for EVERY configurable value in the system.
No other file may hardcode a threshold, timeout, ratio, BPS value, or price level.
"""

import os

# ─── TRADING MODE ─────────────────────────────────────────────────────────────
PAPER_MODE = True                       # Always default safe; live = env var
PROFITEDGE_LIVE_ENV_VAR = "PROFITEDGE_LIVE"  # Env var name to enable live mode

# ─── SESSION TIMES (IST 24h strings) ──────────────────────────────────────────
MARKET_OPEN = "09:15"                   # NSE official market open
ORB_END = "09:30"                       # 15-minute Opening Range window closes
TRADE_START = "09:31"                   # Earliest valid entry (after ORB forms)
TRADE_END = "14:30"                     # Last new entry — 15 min before square-off
EOD_SQUARE_OFF = "14:45"                # Hard close all positions
NO_NEW_ENTRY_AFTER = "14:30"            # Alias for readability in signal engine

# ─── UNIVERSE ─────────────────────────────────────────────────────────────────
WATCHLIST_PATH = "watchlists.csv"       # Path to watchlist CSV file
INDEX_SYMBOLS = ["NIFTY50", "NIFTYMIDCAP100"]  # Index symbols to track
INDIA_VIX_SYMBOL = "INDIAVIX"           # India VIX symbol for regime detection

# ─── SECTOR MAPPING (symbol → NSE sector index) ───────────────────────────────
# These are the sector indices that StateStore will also track as index symbols.
# The sector field in watchlists.csv is the authoritative source for filtering.
SECTOR_INDEX_MAP = {
    "TATAMOTORS": "NIFTYAUTO",          # Tata Motors → Auto sector index
    "MARUTI": "NIFTYAUTO",              # Maruti Suzuki → Auto sector index
    "M&M": "NIFTYAUTO",                 # Mahindra & Mahindra → Auto sector index
    "SBIN": "NIFTYBANK",                # SBI → Bank sector index
    "HDFCBANK": "NIFTYBANK",            # HDFC Bank → Bank sector index
    "ICICIBANK": "NIFTYBANK",           # ICICI Bank → Bank sector index
    "AXISBANK": "NIFTYBANK",            # Axis Bank → Bank sector index
    "INFY": "NIFTYIT",                  # Infosys → IT sector index
    "TCS": "NIFTYIT",                   # TCS → IT sector index
    "WIPRO": "NIFTYIT",                 # Wipro → IT sector index
    "SUNPHARMA": "NIFTYPHARMA",         # Sun Pharma → Pharma sector index
    "DRREDDY": "NIFTYPHARMA",           # Dr. Reddy's → Pharma sector index
    "RELIANCE": "NIFTYENERGY",          # Reliance → Energy sector index
    "ONGC": "NIFTYENERGY",              # ONGC → Energy sector index
}

# ─── LIQUIDITY FILTERS (hard gates — ALL 5 must pass before signal) ───────────
MIN_5MIN_TURNOVER_INR = 25_000_000      # ₹2.5cr minimum 5-min ₹ turnover
MAX_SPREAD_PCT = 0.08                   # Max bid-ask spread % allowed
MIN_BID_DEPTH_SHARES = 2_000            # Combined top-10 bid qty minimum
MIN_PRICE_INR = 100.0                   # Reject penny stocks
MAX_PRICE_INR = 10_000.0                # Reject illiquid ultra-high-price stocks
MAX_ORDER_PCT_OF_ADV = 0.10             # Our order ≤ 0.10% of 5-min ADV

# ─── OPENING RANGE BREAKOUT (ORB) — EDGE 1 ────────────────────────────────────
ORB_WINDOW_START = "09:15"              # ORB formation begins
ORB_WINDOW_END = "09:30"                # ORB formation ends; 15-min ORB
ORB_BREAKOUT_CONFIRM_TICKS = 3          # Consecutive ticks above ORB High required
ORB_MIN_RANGE_PCT = 0.25                # Reject < 0.25% range
ORB_MAX_RANGE_PCT = 2.50                # Reject > 2.50% range (gap-trap risk)
ORB_VOLUME_SURGE_MULT = 1.5             # Breakout tick volume ≥ 1.5× ORB avg volume
ORB_INVALIDATE_BELOW = True             # Invalidate if price drops below ORB Mid
ORB_RETEST_WINDOW_SECS = 120            # Allow entry on first ORB retest within 120s

# ─── VWAP CONFLUENCE — EDGE 2 ─────────────────────────────────────────────────
VWAP_GAP_MIN_PCT = 0.05                 # Buy on VWAP retests, avoiding extensions
VWAP_SLOPE_TICKS = 5                    # VWAP must be rising over last 5 VWAP snapshots
VWAP_RETEST_TOLERANCE = 0.05            # Secondary entry: LTP within 0.05% of VWAP

# ─── ORDER FLOW ASYMMETRY — EDGE 3 ────────────────────────────────────────────
OBI_MIN_THRESHOLD = 0.55                # Default OBI threshold for standard setups
SHOCKER_OBI_MIN = 0.65                  # Extreme OBI threshold for Volume Shocker Bypass (65% limit bids)
TAPE_SPEED_WINDOW_SECS = 3              # Tape speed look-back window in seconds
TAPE_SPEED_MIN_TICKS = 12               # Minimum hot-tape ticks in window
VOLUME_MULT_5MIN = 1.5                  # 5-min volume ≥ 1.5× rolling 5-min average

# ─── ATR CALCULATION ──────────────────────────────────────────────────────────
ATR_PERIOD = 14                         # EMA ATR standard period
EMA_ALPHA = 2 / (ATR_PERIOD + 1)        # ~0.133 smoothing factor
ATR_MIN_BARS_REQUIRED = 2               # Bars before ATR is considered valid

# ─── STATE STORE BUFFER SIZES ─────────────────────────────────────────────────
TICK_DEQUE_LEN = 120                    # Raw tick ring buffer (per symbol)
VOL_DEQUE_LEN = 60                      # 1-second volume aggregates
MINUTE_BAR_MAXLEN = 30                  # 30 completed 1-min bars retained
VWAP_HISTORY_MAXLEN = 60                # VWAP snapshots for slope computation

# ─── INDIA VIX REGIME ─────────────────────────────────────────────────────────
VIX_LOW_THRESHOLD = 12.0                # Below = calm market (normal sizing)
VIX_HIGH_THRESHOLD = 20.0               # Above = elevated risk (reduced sizing)
VIX_EXTREME_THRESHOLD = 25.0            # Above = halt ALL new entries immediately
VIX_LOW_ATR_MULTIPLIER = 2.50           # Smallcaps need ROOM TO BREATHE during market pumps
VIX_MID_ATR_MULTIPLIER = 3.00           # Stand SL = 3.00x (Absorbs wide smallcap spreads)
VIX_HIGH_ATR_MULTIPLIER = 3.50          # Wider SL for extreme volume days
VIX_LOW_SIZE_FACTOR = 1.00              # Full position in calm conditions
VIX_MID_SIZE_FACTOR = 0.75              # 75% position in normal conditions
VIX_HIGH_SIZE_FACTOR = 0.50             # Half position in elevated volatility

# ─── MARKET PHASE MANAGEMENT ──────────────────────────────────────────────────
PHASE_WINDOWS = {
    "ORB":   ("09:15", "09:30"),         # Data collection only — zero entries allowed
    "OPEN":  ("09:31", "10:15"),         # High vol/volatility — max 1 position
    "MID":   ("10:15", "13:30"),         # Best momentum window — max 3 positions
    "LATE":  ("13:30", "14:30"),         # Fading session — max 1, high-RS only
    "CLOSE": ("14:30", "14:45"),         # Square-off only — zero new entries
}
MAX_POS_PER_PHASE = {"ORB": 0, "OPEN": 3, "MID": 6, "LATE": 2, "CLOSE": 0}

# ─── RISK MANAGEMENT ──────────────────────────────────────────────────────────
RISK_PER_TRADE_PCT = 1.00               # Risk 1.0% (Lower risk for volatile Smallcaps)
MAX_POSITION_PCT = 15.0                 # Max 15% position per stock
ATR_SL_MULTIPLIER = 2.50                # Base SL = 2.50× ATR
ATR_TP1_MULTIPLIER = 2.00               # TP1 = 2.00× ATR (Realistic first target before pullbacks)
ATR_TP2_MULTIPLIER = 3.50               # TP2 = 3.50× ATR (Capture the runner)
PARTIAL_EXIT_PCT = 0.60                 # Exit 60% at TP1
BREAKEVEN_R = 1.0                       # Move SL to entry after 1R profit
TRAILING_STOP_ACTIVATE_R = 1.5          # Begin trailing stop at 1.5R profit
TRAILING_STOP_ATR_TRAIL = 0.75          # Trail = 0.75× ATR below rolling peak
DECAY_TIMEOUT_MINS = 5                  # Exit if position shows no progress
DECAY_MIN_PNL_PCT = 0.15                # Decay threshold: < 0.15% gain after timeout
MAX_CONCURRENT_POSITIONS = 8            # Max 8 concurrent setups to blitz high-EV windows
COOLDOWN_SECS = 300                     # 5-min per-symbol cooldown after any trade
DAILY_LOSS_LIMIT_PCT = 2.5              # Halt if session loss > 2.5% of equity
MAX_CONSECUTIVE_LOSSES = 3              # Halt after 3 consecutive losing trades
RISK_POLL_MS = 200                      # Risk manager polling interval (ms)

# ─── SECTOR CONCENTRATION LIMIT [P3] ──────────────────────────────────────────
MAX_POSITIONS_PER_SECTOR = 2            # Max 2 open positions per sector
                                        # Prevents correlated names acting as 1 oversized bet

# ─── EXECUTION ────────────────────────────────────────────────────────────────
LIMIT_SLIP_PCT = 0.05                   # Entry limit = best_ask + 0.05% (tight)
ENTRY_TIMEOUT_SECS = 8                  # Cancel unfilled entry after 8s total
PAPER_SLIPPAGE_PCT = 0.05               # Simulated slippage per fill in paper mode
ICEBERG_PHASES = [0.40, 0.40, 0.20]     # 40/40/20 split to reduce market impact
ICEBERG_PHASE3_MARKET = True            # Phase 3 residual uses MARKET order

# ─── ADAPTIVE ICEBERG PRICING [P2] ────────────────────────────────────────────
# Prices scale with actual spread_bps to maintain fill probability across conditions.
# Formula: phase_limit = best_ask * (1 + clamp(spread_bps * factor, min, max) / 10000)
PHASE1_SPREAD_FACTOR = 0.5              # Phase 1 aggression: 50% of spread_bps
PHASE1_MIN_BPS = 3                      # Phase 1 floor: at least 3 bps above ask
PHASE1_MAX_BPS = 8                      # Phase 1 ceiling: no more than 8 bps above ask
PHASE2_SPREAD_FACTOR = 0.8              # Phase 2 aggression: 80% of spread_bps
PHASE2_MIN_BPS = 6                      # Phase 2 floor: at least 6 bps above ask
PHASE2_MAX_BPS = 12                     # Phase 2 ceiling: no more than 12 bps above ask
MAX_SPREAD_BPS_HARD = 15                # If spread_bps exceeds this, abort entry attempt
                                        # (spread too wide — slippage will be punishing)

# ─── HEALTH MONITOR [P1] ──────────────────────────────────────────────────────
HEALTH_CHECK_SECS = 1                   # Health monitor polling interval (seconds)
FEED_STALL_SECS = 5                     # Warn if no tick received for this many seconds
BROKER_STALE_SECS = 5                   # Warn if no broker status poll for this many secs
MEMORY_BUDGET_MB = 512                  # Expected RSS memory ceiling for this process
MEMORY_CRITICAL_PCT = 85                # Log CRITICAL if RSS exceeds this % of budget

# ─── NETWORK & RECONNECT ──────────────────────────────────────────────────────
RECONNECT_DELAY_SECS = 5                # Initial WebSocket reconnect backoff
MAX_RECONNECT_ATTEMPTS = 10             # After this, log CRITICAL and pause feed

# ─── DISPLAY ──────────────────────────────────────────────────────────────────
DASHBOARD_REFRESH_MS = 400              # Terminal dashboard refresh rate
ORDER_LOG_MAXLEN = 25                   # Max order log lines shown in dashboard

# ─── SIGNAL AND MAINTENANCE LOOPS ─────────────────────────────────────────────
SIGNAL_LOOP_SLEEP_MS = 100              # Main signal evaluation cycle (100ms)
COOLDOWN_REFRESH_SECS = 1.0             # How often to sweep cooldown lock expiries

# ─── OVERNIGHT SCREENER SETTINGS ──────────────────────────────────────────────
WATCHLIST_MAX_AGE_HOURS = 18            # Reject watchlist older than 18 hours
SCREENER_MIN_AVG_VOL_20D = 400_000      # 20-day avg volume floor (4 lakh shares)
SCREENER_MIN_AVG_PRICE = 100.0          # Minimum average price (no penny stocks)
SCREENER_MIN_TURNOVER_CR = 25           # 20-day avg turnover floor in ₹ crores
SCREENER_MAX_DAY_CHANGE_PCT = 50.0      # Reject single-day >50% movers (gap monsters)
SCREENER_SMA_PERIOD = 20                # Simple Moving Average period for trend
SCREENER_RVOL_MULT = 1.5                # RVOL multiplier (volume >= SMA20 * 1.5, tightens to 2.0 if >10)
SCREENER_MAX_OUTPUT = 10                # Maximum stocks in watchlists.csv
SCREENER_FALLBACK_MIN = 3               # If fewer candidates, add large-cap fallbacks
SCREENER_MAX_PER_SECTOR = 2             # Sector diversity cap in screener output
SCREENER_WORKERS = 12                   # Parallel yfinance download threads

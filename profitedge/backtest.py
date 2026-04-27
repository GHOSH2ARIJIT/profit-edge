"""
ProfitEdge AI Ultra v3.1 — Walk-Forward Backtester (Advanced OHLCV)
====================================================================
Simulates ORB + VWAP signals on historical 1-min yfinance data.
Incorporates Live rules: VIX Regimes, Index Health, Sector Caps, Phase Limits.
Run: python -m profitedge.backtest
"""

import warnings
warnings.filterwarnings("ignore")

import logging
import sys
import time
from datetime import datetime, timedelta

import numpy as np
import pandas as pd
import yfinance as yf

from profitedge import config
from profitedge.core.signal_engine import get_vix_regime

# Force UTF-8 on Windows terminals
if sys.platform == "win32":
    try:
        sys.stdout.reconfigure(encoding="utf-8")
    except AttributeError:
        pass

logger = logging.getLogger(__name__)

# ── CONFIG ─────────────────────────────────────────────────────────────────────

SYMBOLS_BY_SECTOR = {
    # Top banks & financials
    "HDFCBANK.NS": "FINANCIALS", "SBIN.NS": "FINANCIALS", "ICICIBANK.NS": "FINANCIALS", 
    "AXISBANK.NS": "FINANCIALS", "KOTAKBANK.NS": "FINANCIALS", "BAJFINANCE.NS": "FINANCIALS",
    
    # IT & Tech
    "INFY.NS": "IT", "TCS.NS": "IT", "HCLTECH.NS": "IT", "WIPRO.NS": "IT", "TECHM.NS": "IT",
    
    # Energy, Auto & Heavyweights
    "RELIANCE.NS": "ENERGY", "TATAMOTORS.NS": "AUTO_DEFENCE", "M&M.NS": "AUTO_DEFENCE", 
    "MARUTI.NS": "AUTO_DEFENCE", "ONGC.NS": "ENERGY", "NTPC.NS": "ENERGY",
    
    # Consumer & Pharma
    "ITC.NS": "CONSUMER", "HINDUNILVR.NS": "CONSUMER", "SUNPHARMA.NS": "PHARMA", 
    "CIPLA.NS": "PHARMA", "NESTLEIND.NS": "CONSUMER",
    
    # Midcap / Momentum Darlings
    "ATUL.NS": "MISC", "POLYCAB.NS": "MISC", "DIXON.NS": "CONSUMER", "HAL.NS": "AUTO_DEFENCE", 
    "BEL.NS": "AUTO_DEFENCE", "TRENT.NS": "CONSUMER", "ZOMATO.NS": "CONSUMER",
    "BSE.NS": "FINANCIALS", "MCX.NS": "FINANCIALS", "ANGELONE.NS": "FINANCIALS", 
    "KAYNES.NS": "MISC", "KPITTECH.NS": "IT",
    "RAILTEL.NS": "MISC", "IRFC.NS": "FINANCIALS", "RVNL.NS": "MISC", 
    "MAZDOCK.NS": "AUTO_DEFENCE", "COCHINSHIP.NS": "AUTO_DEFENCE"
}

SYMBOLS = list(SYMBOLS_BY_SECTOR.keys())

BACKTEST_DAYS = 29           # yfinance limit: 30 days for 1m data
PARTIAL_EXIT  = config.PARTIAL_EXIT_PCT
CAPITAL       = 500_000      # ₹5 lakh starting
RISK_PCT      = config.RISK_PER_TRADE_PCT / 100

ORB_WINDOW    = 15           # minutes for opening range
VWAP_GAP_MIN  = config.VWAP_GAP_MIN_PCT
OBI_PROXY_MIN = 1.50         # demand 50% volume surge above ORB avg

# ── TRANSACTION COSTS (realistic NSE costs per round-trip) ─────────────────────
# STT (0.025% sell-side) + Exchange + SEBI + GST + Brokerage ≈ 0.07% round-trip total
TXN_COST_PCT = 0.0007        # 0.07% total round-trip cost deducted from each trade PnL


# ── HELPERS ────────────────────────────────────────────────────────────────────

def compute_vwap(df: pd.DataFrame) -> pd.Series:
    """Cumulative VWAP resetting each day."""
    df = df.copy()
    df["tp"] = (df["High"] + df["Low"] + df["Close"]) / 3
    df["cum_tpv"] = (df["tp"] * df["Volume"]).groupby(df.index.date).cumsum()
    df["cum_vol"] = df["Volume"].groupby(df.index.date).cumsum()
    vwap = df["cum_tpv"] / df["cum_vol"]
    return vwap.replace([np.inf, -np.inf], np.nan).fillna(0)


def compute_atr(df: pd.DataFrame, period: int = 14) -> pd.Series:
    """EMA-ATR on 1-min bars."""
    hl = df["High"] - df["Low"]
    hc = (df["High"] - df["Close"].shift()).abs()
    lc = (df["Low"] - df["Close"].shift()).abs()
    tr = pd.concat([hl, hc, lc], axis=1).max(axis=1)
    return tr.ewm(span=period, adjust=False).mean()


def get_orb(day_df: pd.DataFrame):
    """First 15 mins = opening range. Returns (orb_high, orb_low, orb_avg_vol)."""
    orb = day_df.iloc[:ORB_WINDOW]
    if orb.empty:
        return 0, 0, 0
    return orb["High"].max(), orb["Low"].min(), orb["Volume"].mean()


def download_chunked_1m(symbol: str, start: datetime, end: datetime) -> pd.DataFrame:
    """Download 1-min data mapped to market hours."""
    chunks = []
    chunk_start = start
    while chunk_start < end:
        chunk_end = min(chunk_start + timedelta(days=7), end)
        try:
            chunk = yf.download(
                symbol, start=chunk_start, end=chunk_end,
                interval="1m", progress=False, auto_adjust=True,
            )
            if not chunk.empty:
                chunks.append(chunk)
        except Exception:
            pass
        chunk_start = chunk_end

    if not chunks:
        return pd.DataFrame()

    raw = pd.concat(chunks)
    raw = raw[~raw.index.duplicated(keep="first")]

    if isinstance(raw.columns, pd.MultiIndex):
        raw.columns = raw.columns.get_level_values(0)

    raw.index = pd.to_datetime(raw.index)
    return raw.between_time("09:15", "15:30")


def get_time_phase(ts) -> str:
    """Maps a pandas Timestamp to the config phases."""
    hour, minute = ts.hour, ts.minute
    t = hour * 60 + minute
    if t < 9*60 + 30: return "ORB"
    if t < 10*60 + 15: return "OPEN"
    if t < 13*60 + 30: return "MID"
    if t < 14*60 + 30: return "LATE"
    return "CLOSE"


# ── CORE BACKTEST ──────────────────────────────────────────────────────────────

def backtest_symbol(symbol: str, global_start: datetime, global_end: datetime, 
                    vix_df: pd.DataFrame, nse_df: pd.DataFrame) -> pd.DataFrame:
    """Run backtest for one symbol (Pass 1). Returns DataFrame of raw potential trades."""
    raw = download_chunked_1m(symbol, global_start, global_end)
    if raw.empty:
        print(f"  [!] No data for {symbol}")
        return pd.DataFrame()

    raw["vwap"] = compute_vwap(raw)
    raw["atr"] = compute_atr(raw)
    trades = []

    # Map indices forward-filled to stock timestamps
    if not vix_df.empty:
        raw["vix"] = vix_df["Close"].reindex(raw.index, method="ffill")
    else:
        raw["vix"] = 15.0  # Fallback Mid-regime

    if not nse_df.empty:
        raw["nse_vwap"] = nse_df["vwap"].reindex(raw.index, method="ffill")
        raw["nse_ltp"] = nse_df["Close"].reindex(raw.index, method="ffill")
    else:
        raw["nse_vwap"] = 0
        raw["nse_ltp"] = 0

    for date, day_df in raw.groupby(raw.index.date):
        if len(day_df) < ORB_WINDOW + 5:
            continue

        orb_high, orb_low, orb_avg_vol = get_orb(day_df)
        if orb_low <= 0:
            continue
        orb_range_pct = (orb_high - orb_low) / orb_low * 100
        if not (config.ORB_MIN_RANGE_PCT <= orb_range_pct <= config.ORB_MAX_RANGE_PCT):
            continue

        # Per-day control variables
        in_position = False
        entry_price = sl = tp1 = tp2 = 0.0
        tp1_hit = False
        pnl_partial = 0.0
        qty = 0
        entry_time = None
        initial_sl_dist = 0.0
        peak_price = 0.0
        trades_today = 0          # Strictly 1 trade per symbol per day. Second moves are lower-conviction traps.
        took_loss_today = False

        # Scan candles AFTER ORB window
        for i in range(ORB_WINDOW, len(day_df)):
            bar = day_df.iloc[i]
            ts = bar.name
            ltp = float(bar["Close"])

            if get_time_phase(ts) == "CLOSE":
                if in_position:
                    remaining = qty * ((1 - PARTIAL_EXIT) if tp1_hit else 1.0)
                    pnl_close = (ltp - entry_price) * remaining
                    if tp1_hit: pnl_close += pnl_partial
                    cost = entry_price * qty * TXN_COST_PCT
                    trades.append({
                        "symbol": symbol, "sector": SYMBOLS_BY_SECTOR.get(symbol, "UNKNOWN"),
                        "entry_time": entry_time, "exit_time": ts,
                        "entry": entry_price, "exit": ltp,
                        "reason": "EOD", "pnl": round(pnl_close - cost, 2), "win": (pnl_close - cost) > 0,
                    })
                    in_position = False
                continue

            atr = float(bar["atr"]) if not np.isnan(bar["atr"]) else 0

            # ── Exit logic ──────────────────────────────────────────
            if in_position:
                remaining_qty = qty * ((1 - PARTIAL_EXIT) if tp1_hit else 1.0)

                # Update peak for trailing stop after TP1
                if ltp > peak_price:
                    peak_price = ltp

                # Post-TP1 trailing stop: trail = peak - 0.75*ATR
                if tp1_hit and atr > 0:
                    trail_sl = peak_price - config.TRAILING_STOP_ATR_TRAIL * atr
                    if trail_sl > sl:
                        sl = trail_sl

                # 1R Breakeven Trailer: hoist SL to entry once +1R in profit
                if not tp1_hit and initial_sl_dist > 0:
                    if ltp >= entry_price + initial_sl_dist:
                        if sl < entry_price:
                            sl = entry_price

                if ltp <= sl:
                    pnl_close = (ltp - entry_price) * remaining_qty
                    if tp1_hit: pnl_close += pnl_partial
                    cost = entry_price * qty * TXN_COST_PCT
                    trades.append({
                        "symbol": symbol, "sector": SYMBOLS_BY_SECTOR.get(symbol, "UNKNOWN"),
                        "entry_time": entry_time, "exit_time": ts,
                        "entry": entry_price, "exit": ltp,
                        "reason": "SL", "pnl": round(pnl_close - cost, 2), "win": (pnl_close - cost) > 0,
                    })
                    in_position = False
                    peak_price = 0.0
                    initial_sl_dist = 0.0
                    trades_today += 1
                    if pnl_close < 0:
                        took_loss_today = True  # Lock this symbol for the rest of the day

                elif not tp1_hit and ltp >= tp1:
                    tp1_hit = True
                    pnl_partial = (ltp - entry_price) * qty * PARTIAL_EXIT
                    peak_price = ltp
                    sl = entry_price  # hard breakeven

                elif tp1_hit and ltp >= tp2:
                    pnl_close = (ltp - entry_price) * qty * (1 - PARTIAL_EXIT) + pnl_partial
                    cost = entry_price * qty * TXN_COST_PCT
                    trades.append({
                        "symbol": symbol, "sector": SYMBOLS_BY_SECTOR.get(symbol, "UNKNOWN"),
                        "entry_time": entry_time, "exit_time": ts,
                        "entry": entry_price, "exit": ltp,
                        "reason": "TP2", "pnl": round(pnl_close - cost, 2), "win": True,
                    })
                    in_position = False
                    peak_price = 0.0
                    initial_sl_dist = 0.0
                    trades_today += 1
                continue

            # ── Entry logic (Live Engine constraints) ────────────────

            # Hard gates: strictly single bullet per day
            if trades_today >= 1:
                continue
            
            # Edge 1: ORB Breakout + Candle Confirm
            c_close = float(bar["Close"])
            c_high = float(bar["High"])
            c_low = float(bar["Low"])
            
            # Require the candle to actually close above the ORB high (avoids wicks)
            if c_close <= orb_high: continue
            
            # Require a Strong Bullish Pattern (Close must be in upper 40% of the candle)
            candle_range = c_high - c_low
            if candle_range > 0:
                close_pct = (c_close - c_low) / candle_range
                if close_pct < 0.60:
                    continue  # Rejected wick, abort entry

            # Edge 2: VWAP
            vwap = float(bar["vwap"])
            vwap_gap = (ltp - vwap) / vwap * 100 if vwap > 0 else 0
            if vwap_gap < VWAP_GAP_MIN: continue

            # F7 Gate: Index Health (Relative Strength)
            nse_v = float(bar.get("nse_vwap", 0))
            nse_l = float(bar.get("nse_ltp", 0))
            if nse_v > 0:
                nifty_pct = (nse_l - nse_v) / nse_v * 100
                if nifty_pct < -0.10:
                    rs_ratio = abs(vwap_gap / nifty_pct) if nifty_pct != 0 else 0
                    if rs_ratio < 1.0:
                        continue  # Stock isn't diverging enough from sinking index
            
            # Edge 3: Proxy
            vol_ratio = float(bar["Volume"]) / orb_avg_vol if orb_avg_vol > 0 else 0
            if vol_ratio < OBI_PROXY_MIN: continue
            if atr <= 0: continue

            # F2 Gate: VIX Regime Sizing & SL Multipliers
            vix_val = float(bar.get("vix", 15.0))
            regime, atr_sl_mult, size_factor = get_vix_regime(vix_val)
            if regime == "EXTREME" or size_factor <= 0:
                continue  # System blocked by VIX Extreme

            # Enter LONG
            in_position = True
            entry_time = ts
            entry_price = ltp
            sl = entry_price - atr_sl_mult * atr
            tp1 = entry_price + config.ATR_TP1_MULTIPLIER * atr
            tp2 = entry_price + config.ATR_TP2_MULTIPLIER * atr
            tp1_hit = False
            pnl_partial = 0.0

            sl_distance = entry_price - sl
            if sl_distance > 0:
                initial_sl_dist = sl_distance
                qty = int((CAPITAL * RISK_PCT * size_factor) / sl_distance)
            else:
                qty = 0
                
            if qty == 0:
                in_position = False

    return pd.DataFrame(trades)


# ── REPORTING & PORTFOLIO SIMULATOR ───────────────────────────────────────────

def run_backtest():
    print(f"\n{'=' * 60}")
    print(f"  ProfitEdge AI Ultra v3.1 — Advanced Walk-Forward")
    print(f"  Period: {BACKTEST_DAYS} days | Symbols: {len(SYMBOLS)}")
    print(f"  Capital: Rs.{CAPITAL:,.0f} | Risk/trade: {RISK_PCT * 100:.2f}%")
    print(f"{'=' * 60}\n")

    end = datetime.today()
    start = end - timedelta(days=BACKTEST_DAYS)

    print("  Fetching global Index Data (^INDIAVIX, NIFTY50)...")
    vix_df = download_chunked_1m("^INDIAVIX", start, end)
    nse_df = download_chunked_1m("^NSEI", start, end)
    if not nse_df.empty: nse_df["vwap"] = compute_vwap(nse_df)

    all_raw_trades = []
    print("\n  [PASS 1] Generating signals per symbol...")
    for sym in SYMBOLS:
        print(f"    Scanning {sym}...")
        df = backtest_symbol(sym, start, end, vix_df, nse_df)
        if not df.empty:
            all_raw_trades.append(df)

    if not all_raw_trades:
        print("\n  ⚠ No trades generated at all.")
        return

    raw_results = pd.concat(all_raw_trades, ignore_index=True)
    raw_results = raw_results.sort_values(by="entry_time").reset_index(drop=True)

    print(f"\n  [PASS 2] Simulating Portfolio Constraints ({len(raw_results)} total raw signals)...")
    
    approved_trades = []
    active_positions = []  # Elements: {"exit_time": ts, "sector": "SEC"}

    for _, trade in raw_results.iterrows():
        t_entry = trade["entry_time"]
        t_exit = trade["exit_time"]
        sym = trade["symbol"]
        sec = trade["sector"]
        phase = get_time_phase(t_entry)

        # 1. Clear completed positions
        active_positions = [p for p in active_positions if p["exit_time"] > t_entry]

        # 2. Phase Cap Gate
        max_for_phase = config.MAX_POS_PER_PHASE.get(phase, 0)
        if len(active_positions) >= max_for_phase:
            continue  # Blocked by phase limit (usually max 3 or 1)

        # 3. Sector Cap Gate
        active_sectors = [p["sector"] for p in active_positions]
        if sec in active_sectors and config.MAX_POSITIONS_PER_SECTOR == 1:
            continue  # Blocked by sector correlation

        # Trade Approved
        active_positions.append({"exit_time": t_exit, "sector": sec})
        approved_trades.append(trade)

    if not approved_trades:
        print("\n  ⚠ All trades blocked by Portfolio constraints.")
        return

    results = pd.DataFrame(approved_trades)
    
    # Generate final report
    total = len(results)
    wins = int(results["win"].sum())
    losses = total - wins
    pnl = results["pnl"].sum()
    win_rate = wins / total * 100 if total > 0 else 0

    avg_win = results.loc[results["win"], "pnl"].mean() if wins > 0 else 0
    avg_loss = results.loc[~results["win"], "pnl"].mean() if losses > 0 else 0

    print(f"\n{'=' * 60}")
    print(f"  FINAL BACKTEST RESULTS (Post-Constraints)")
    print(f"{'=' * 60}")
    print(f"  Raw Signals    : {len(raw_results)} (Ignored: {len(raw_results) - total})")
    print(f"  Total trades   : {total}")
    print(f"  Win rate       : {win_rate:.1f}%  ({wins}W / {losses}L)")
    print(f"  Total P&L      : Rs.{pnl:,.0f}")
    if BACKTEST_DAYS > 0:
        monthly_pnl = pnl / (BACKTEST_DAYS / 22)
        monthly_roi_pct = (monthly_pnl / CAPITAL) * 100
        print(f"  Monthly P&L    : Rs.{monthly_pnl:,.0f} (approx)")
        print(f"  Monthly ROI    : {monthly_roi_pct:+.2f}%")
    print(f"  Avg win        : Rs.{avg_win:,.0f}")
    print(f"  Avg loss       : Rs.{avg_loss:,.0f}")
    if avg_loss != 0 and losses > 0:
        profit_factor = abs(avg_win * wins / (avg_loss * losses))
        print(f"  Profit factor  : {profit_factor:.2f}")
    print(f"\n  Exit breakdown:")
    breakdown = results.groupby("reason")["win"].agg(["count", "sum"])
    breakdown.columns = ["Total", "Wins"]
    print(breakdown.to_string(index=True))
    print(f"{'=' * 60}\n")

    # Per-symbol breakdown
    print(f"  Per-symbol:")
    for symbol in results["symbol"].unique():
        sym_df = results[results["symbol"] == symbol]
        sym_wins = int(sym_df["win"].sum())
        print(f"    {symbol:<18} {len(sym_df)} trades | {sym_wins}W | Rs.{sym_df['pnl'].sum():,.0f}")
    print()


if __name__ == "__main__":
    run_backtest()

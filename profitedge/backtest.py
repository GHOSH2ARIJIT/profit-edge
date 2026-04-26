"""
ProfitEdge AI Ultra v3.1 — Walk-Forward Backtester
===================================================
Simulates ORB + VWAP signals on historical 1-min yfinance data.
Run: python -m profitedge.backtest
"""

import warnings
warnings.filterwarnings("ignore")

import logging
import sys
from datetime import datetime, timedelta

import numpy as np
import pandas as pd
import yfinance as yf

# Force UTF-8 on Windows terminals
if sys.platform == "win32":
    try:
        sys.stdout.reconfigure(encoding="utf-8")
    except AttributeError:
        pass

logger = logging.getLogger(__name__)

# ── CONFIG ─────────────────────────────────────────────────────────────────────
SYMBOLS = [
    "HDFCBANK.NS", "RELIANCE.NS", "INFY.NS",
    "ATUL.NS", "POLYCAB.NS",
]
BACKTEST_DAYS = 29           # calendar days (yfinance limit: 30 days for 1m data)
ATR_SL_MULT   = 1.75
ATR_TP1_MULT  = 1.5
ATR_TP2_MULT  = 3.0
PARTIAL_EXIT  = 0.50         # sell 50% at TP1
RISK_PCT      = 0.0075       # 0.75% of capital per trade
CAPITAL       = 500_000      # ₹5 lakh starting

ORB_WINDOW    = 15           # minutes for opening range
VWAP_GAP_MIN  = 0.20         # % above VWAP to qualify
OBI_PROXY_MIN = 0.55         # volume ratio as OBI proxy (no real OBI in hist data)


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


# ── CORE BACKTEST ──────────────────────────────────────────────────────────────

def backtest_symbol(symbol: str) -> pd.DataFrame:
    """Run backtest for one symbol. Returns DataFrame of trades."""
    end = datetime.today()
    start = end - timedelta(days=BACKTEST_DAYS)

    # yfinance limits 1m data to 8 days per request — chunk into 7-day windows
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
        print(f"  [!] No data for {symbol}")
        return pd.DataFrame()

    raw = pd.concat(chunks)
    raw = raw[~raw.index.duplicated(keep="first")]  # dedupe overlap

    # Flatten MultiIndex columns if present (yfinance quirk)
    if isinstance(raw.columns, pd.MultiIndex):
        raw.columns = raw.columns.get_level_values(0)

    raw.index = pd.to_datetime(raw.index)
    # Keep only market hours: 9:15 – 15:30 IST
    raw = raw.between_time("09:15", "15:30")
    if raw.empty:
        return pd.DataFrame()

    raw["vwap"] = compute_vwap(raw)
    raw["atr"] = compute_atr(raw)

    trades = []

    for date, day_df in raw.groupby(raw.index.date):
        if len(day_df) < ORB_WINDOW + 5:
            continue

        orb_high, orb_low, orb_avg_vol = get_orb(day_df)
        if orb_low <= 0:
            continue
        orb_range_pct = (orb_high - orb_low) / orb_low * 100
        if not (0.20 <= orb_range_pct <= 2.50):
            continue  # F9: range filter

        in_position = False
        entry_price = sl = tp1 = tp2 = 0.0
        tp1_hit = False
        pnl_partial = 0.0
        qty = 0

        # Scan candles AFTER ORB window
        for i in range(ORB_WINDOW, len(day_df)):
            bar = day_df.iloc[i]
            ts = bar.name
            ltp = float(bar["Close"])

            # ── Time gates ─────────────────────────────────────────
            hour, minute = ts.hour, ts.minute
            if hour > 14 or (hour == 14 and minute >= 30):
                if in_position:
                    remaining = qty * (0.5 if tp1_hit else 1.0)
                    pnl = (ltp - entry_price) * remaining
                    if tp1_hit:
                        pnl += pnl_partial
                    trades.append({
                        "symbol": symbol, "date": str(date),
                        "entry": entry_price, "exit": ltp,
                        "reason": "EOD", "pnl": round(pnl, 2),
                        "win": pnl > 0,
                    })
                    in_position = False
                break

            atr = float(bar["atr"]) if not np.isnan(bar["atr"]) else 0

            # ── Exit logic ──────────────────────────────────────────
            if in_position:
                remaining_qty = qty * (0.5 if tp1_hit else 1.0)

                if ltp <= sl:
                    pnl = (ltp - entry_price) * remaining_qty
                    if tp1_hit:
                        pnl += pnl_partial
                    trades.append({
                        "symbol": symbol, "date": str(date),
                        "entry": entry_price, "exit": ltp,
                        "reason": "SL", "pnl": round(pnl, 2),
                        "win": pnl > 0,
                    })
                    in_position = False

                elif not tp1_hit and ltp >= tp1:
                    # Partial exit at TP1
                    tp1_hit = True
                    pnl_partial = (ltp - entry_price) * qty * PARTIAL_EXIT
                    sl = entry_price  # move to breakeven

                elif tp1_hit and ltp >= tp2:
                    pnl = (ltp - entry_price) * qty * (1 - PARTIAL_EXIT) + pnl_partial
                    trades.append({
                        "symbol": symbol, "date": str(date),
                        "entry": entry_price, "exit": ltp,
                        "reason": "TP2", "pnl": round(pnl, 2),
                        "win": True,
                    })
                    in_position = False

                continue  # skip entry logic if already in position

            # ── Entry logic ─────────────────────────────────────────
            # Edge 1: ORB breakout
            if ltp <= orb_high:
                continue

            # Edge 2: VWAP confluence
            vwap = float(bar["vwap"])
            vwap_gap = (ltp - vwap) / vwap * 100 if vwap > 0 else 0
            if vwap_gap < VWAP_GAP_MIN:
                continue

            # Edge 3: Volume proxy (no OBI in historical — use vol ratio)
            vol_ratio = float(bar["Volume"]) / orb_avg_vol if orb_avg_vol > 0 else 0
            if vol_ratio < OBI_PROXY_MIN:
                continue

            if atr <= 0:
                continue

            # All 3 edges passed — enter LONG
            in_position = True
            entry_price = ltp
            sl = entry_price - ATR_SL_MULT * atr
            tp1 = entry_price + ATR_TP1_MULT * atr
            tp2 = entry_price + ATR_TP2_MULT * atr
            tp1_hit = False
            pnl_partial = 0.0

            # Position sizing: risk RISK_PCT of capital
            sl_distance = entry_price - sl
            qty = int((CAPITAL * RISK_PCT) / sl_distance) if sl_distance > 0 else 0
            if qty == 0:
                in_position = False

    return pd.DataFrame(trades)


# ── REPORTING ──────────────────────────────────────────────────────────────────

def run_backtest():
    """Execute the complete backtest and print results."""
    print(f"\n{'=' * 60}")
    print(f"  ProfitEdge AI Ultra v3.1 — Walk-Forward Backtester")
    print(f"  Period: {BACKTEST_DAYS} days | Symbols: {len(SYMBOLS)}")
    print(f"  Capital: Rs.{CAPITAL:,.0f} | Risk/trade: {RISK_PCT * 100:.2f}%")
    print(f"{'=' * 60}\n")

    all_trades = []
    for sym in SYMBOLS:
        print(f"  Testing {sym}...")
        df = backtest_symbol(sym)
        if not df.empty:
            all_trades.append(df)

    if not all_trades:
        print("\n  ⚠ No trades generated. Check symbols and date range.")
        print("    (yfinance only provides ~7 days of 1-min data)\n")
        return

    results = pd.concat(all_trades, ignore_index=True)
    total = len(results)
    wins = int(results["win"].sum())
    losses = total - wins
    pnl = results["pnl"].sum()
    win_rate = wins / total * 100 if total > 0 else 0

    avg_win = results.loc[results["win"], "pnl"].mean() if wins > 0 else 0
    avg_loss = results.loc[~results["win"], "pnl"].mean() if losses > 0 else 0

    print(f"\n{'=' * 60}")
    print(f"  BACKTEST RESULTS")
    print(f"{'=' * 60}")
    print(f"  Total trades   : {total}")
    print(f"  Win rate       : {win_rate:.1f}%  ({wins}W / {losses}L)")
    print(f"  Total P&L      : Rs.{pnl:,.0f}")
    if BACKTEST_DAYS > 0:
        print(f"  Monthly P&L    : Rs.{pnl / (BACKTEST_DAYS / 22):,.0f} (approx)")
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
    for sym in results["symbol"].unique():
        sym_df = results[results["symbol"] == sym]
        sym_pnl = sym_df["pnl"].sum()
        sym_wins = int(sym_df["win"].sum())
        sym_total = len(sym_df)
        print(f"    {sym:<18} {sym_total} trades | {sym_wins}W | Rs.{sym_pnl:,.0f}")
    print()


if __name__ == "__main__":
    run_backtest()

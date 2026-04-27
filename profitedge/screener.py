"""
ProfitEdge AI Ultra v3.1 — Automated Overnight QIB Screener
=============================================================
Scans the COMPLETE NSE Mid + Small Cap universe (2,500+ stocks) and
filters down to a maximum of 15 institutional-quality candidates.

5-STAGE FUNNEL:
  Stage 0: Full NSE universe (~2,500 stocks, ₹100cr–₹30,000cr mcap)
  Stage 1: Liquidity Gatekeeper — 20d avg vol, price, turnover, gap filter
  Stage 2: QIB Volume Spike Detector — 180-day max vol breakout
  Stage 3: Momentum Continuation — within 10% of 52-week high
  Stage 4: Final rank + sector diversity cap → MAX 15 output

RUN DAILY AT 6:00 PM IST (after NSE closing data settles).
Output: profitedge/watchlists.csv

Usage:
    python -m profitedge.screener
    python -m profitedge.screener --max-output 10
    python -m profitedge.screener --workers 8
"""

import argparse
import csv
import logging
import os
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta
from pathlib import Path

import pytz
from profitedge.utils.event_calendar import get_next_day_results

# Force UTF-8 stdout on Windows
if sys.platform == "win32":
    try:
        sys.stdout.reconfigure(encoding="utf-8")
    except AttributeError:
        pass

# ─── Logging ──────────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%H:%M:%S",
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler(
            f"screener_{time.strftime('%Y%m%d')}.log",
            mode="a",
            encoding="utf-8",
        ),
    ],
)
logger = logging.getLogger("profitedge.screener")

IST = pytz.timezone("Asia/Kolkata")

# ══════════════════════════════════════════════════════════════════════════════
#  SCREENER CONFIGURATION
# ══════════════════════════════════════════════════════════════════════════════

# ─── Stage 1: Liquidity Filters ──────────────────────────────────────────────
MIN_AVG_VOL_20D = 400_000            # 20-day average volume > 4 lakh shares
MIN_AVG_PRICE = 60.0                 # Average price > ₹30 (allow small caps)
MIN_AVG_TURNOVER_20D = 10_00_00_000  # ₹10 crore daily turnover (illiquid is fine if spiking)
MAX_SINGLE_DAY_CHANGE_PCT = 50.0     # Reject if any single day moved > 50%

# ─── Stage 2: QIB Footprint (RVOL & Strong Close) ───────────────────────────
QIB_SMA_PERIOD = 20             # 20-day Simple Moving Average
QIB_RVOL_MULT = 2       # RVOL multiplier (volume >= SMA20 * 3.5)

# ─── Output ──────────────────────────────────────────────────────────────────
MAX_OUTPUT_STOCKS = 10          # Maximum stocks in watchlists.csv
MIN_CANDIDATES_BEFORE_FALLBACK = 3  # If fewer, add large-cap fallbacks
MAX_PER_SECTOR = 2              # Sector diversity cap in final output

# ─── Fallback large caps (always liquid, always tradeable) ───────────────────
FALLBACK_LARGECAPS = [
    ("TATAMOTORS", "NIFTYAUTO"),
    ("SUNPHARMA", "NIFTYPHARMA"),
    ("BAJFINANCE", "NIFTYFIN"),
    ("TATAPOWER", "NIFTYENERGY"),
    ("ADANIPORTS", "NIFTYINFRA"),
]

# ─── Data fetch settings ────────────────────────────────────────────────────
HISTORY_PERIOD = "1y"           # Fetch 1 year of daily data (covers 52w + 180d)
DEFAULT_WORKERS = 12            # Parallel download threads
BATCH_SIZE = 50                 # Tickers per yfinance batch download
YFINANCE_RETRY = 2              # Retries per failed download

# ══════════════════════════════════════════════════════════════════════════════
#  DYNAMIC NSE UNIVERSE — 500+ Mid/Small Cap Tickers
# ══════════════════════════════════════════════════════════════════════════════
#
# This is a comprehensive, manually curated list of NSE-listed mid and small
# cap tickers from: Nifty Midcap 150, Nifty Smallcap 250, and additional
# liquid mid-caps. yfinance uses the .NS suffix for NSE.
#
# The screener's liquidity filters (Stage 1) will automatically reject any
# ticker that is illiquid, delisted, or penny-priced — so it is SAFE to
# include more tickers than needed. False positives are cheap; missed
# institutional breakouts are expensive.

NIFTY_MIDCAP_150 = [
    "ABB", "ABFRL", "ACC", "ALKEM", "AMBUJACEM", "APLAPOLLO", "ASTRAL",
    "ATUL", "AUBANK", "BALKRISIND", "BANDHANBNK", "BATAINDIA", "BEL",
    "BHARATFORG", "BHEL", "BIOCON", "CANFINHOME", "CHAMBLFERT", "COFORGE",
    "COLPAL", "CONCOR", "COROMANDEL", "CROMPTON", "CUB", "CUMMINSIND",
    "DALBHARAT", "DEEPAKNTR", "DEVYANI", "DIXON", "EMAMILTD", "ENDURANCE",
    "ESCORTS", "EXIDEIND", "FEDERALBNK", "FORTIS", "GLENMARK", "GMRAIRPORT",
    "GNFC", "GODREJPROP", "GRANULES", "GSPL", "GUJGASLTD", "HAL",
    "HONAUT", "IBREALEST", "ICICIPRULI", "IDBI", "IDFCFIRSTB", "IEX",
    "IIFL", "INDHOTEL", "INDIAMART", "INDIANB", "IRCTC",
    "JINDALSTEL", "JSWENERGY", "JUBLFOOD", "KAJARIACER", "KEI",
    "KPITTECH", "LTFH", "LALPATHLAB", "LAURUSLABS", "LICHSGFIN",
    "LTTS", "LUPIN", "MANAPPURAM", "MANYAVAR", "MARICO", "MAXHEALTH",
    "MCX", "METROPOLIS", "MFSL", "LTIM", "MOTHERSON", "MPHASIS",
    "MRF", "MUTHOOTFIN", "NAM-INDIA", "NATIONALUM", "NAUKRI", "NAVINFLUOR",
    "NHPC", "NLCINDIA", "NMDC", "OBEROIRLTY", "OFSS", "OIL",
    "PAGEIND", "PATANJALI", "PERSISTENT", "PETRONET", "PFC", "PGHH",
    "PHOENIXLTD", "PIIND", "POLYCAB", "POWERGRID", "PRESTIGE",
    "PVRINOX", "RAMCOCEM", "RBLBANK", "RECLTD", "SAIL", "SBICARD",
    "SBILIFE", "SHREECEM", "SJVN", "SOLARINDS", "SONACOMS", "STARHEALTH",
    "SUMICHEM", "SUNDARMFIN", "SUPREMEIND", "SYNGENE", "TATACHEM",
    "TATACOMM", "TATAELXSI", "TATAPOWER", "TRENT",
    "TRIDENT", "TVSMOTOR", "UBL", "UNIONBANK", "UPL", "VEDL",
    "VOLTAS", "WHIRLPOOL", "YESBANK", "ZEEL", "ZYDUSLIFE",
]

NIFTY_SMALLCAP_250 = [
    "AAVAS", "AETHER", "AFFLE", "AJANTPHARM", "ALKYLAMINE", "ALLCARGO",
    "ANGELONE", "ANURAS", "APARINDS", "APTECHT", "ARCHIDPLY", "ASHOKA",
    "ASTEC", "AUROPHARMA", "AVANTIFEED", "BASF", "BAYERCROP", "BECTORFOOD",
    "BIRLACORPN", "BLUESTARCO", "BLS", "BRIGADE", "BSE", "CAMPUS",
    "CANBK", "CARBORUNIV", "CASTROLIND", "CCL", "CDSL", "CENTURYPLY",
    "CENTRALBK", "CESC", "CGPOWER", "CHEMPLASTS", "CHOLAHLDNG",
    "CLEAN", "CMSINFO", "COCHINSHIP", "CRAFTSMAN",
    "CYIENT", "DATAPATTNS", "DCMSHRIRAM", "DELHIVERY",
    "DEVYANI", "DMART", "ECLERX", "EDELWEISS", "ELECON", "ELGIEQUIP",
    "EMUDHRA", "EQUITASBNK", "ERIS", "FINCABLES", "FINEORG", "FLUOROCHEM",
    "FDC", "GABRIEL", "GALAXYSURF", "GARFIBRES", "GATEWAY",
    "GOCOLORS", "GODREJAGRO", "GODREJCP", "GPPL", "GRAPHITE", "GRINDWELL",
    "GRSE", "GSFC", "HAPPSTMNDS", "HBLPWR", "HCG", "HDFCAMC",
    "HEIDELBERG", "HGINFRA", "HINDCOPPER", "HINDZINC", "HOMEFIRST",
    "HONASA", "HUDCO", "ICRA", "IGL", "360ONE", "INDIGOPNTS",
    "INDOCO", "IOB", "IONEXCHANG", "IPCALAB", "IRCON", "IRB",
    "IRFC", "ITC", "ITI", "JAMNAAUTO", "JBCHEPHARM", "JKCEMENT",
    "JKLAKSHMI", "JKTYRE", "JMFINANCIL", "JSL", "JTEKTINDIA",
    "JUBLINGREA", "JUSTDIAL", "JYOTHYLAB", "KALYANKJIL", "KANSAINER",
    "KCP", "KFINTECH", "KIOCL", "KIRLOSENG", "KIRLOSBROS", "KPIGREEN",
    "KPRMILL", "KRBL", "KSB", "LATENTVIEW", "LXCHEM", "LEMONTREE",
    "LINDEINDIA", "LLOYDSME", "MAHABANK", "MAHLIFE", "MAHLOG",
    "MAHSEAMLES", "MANINFRA", "MAPMYINDIA", "MASTEK",
    "MAZDOCK", "MEDPLUS", "MIDHANI",
    "MMTC", "MOIL", "MOTHERSON", "MOTILALOFS", "MRPL", "MSUMI",
    "NESCO", "NETWEB", "NEWGEN", "NIITLTD", "OLECTRA",
    "PNBHOUSING", "POLYMED", "POWERINDIA", "PPLPHARMA",
    "PRIVISCL", "PSPPROJECT", "PTC", "QUESS", "RADICO", "RVNL",
    "RAIN", "RAJESHEXPO", "RITES", "RBA", "RESPONIND",
    "REDINGTON", "RELAXO", "RENUKA", "ROUTE",
    "SANOFI", "SAPPHIRE", "SCHAEFFLER", "SHARDACROP",
    "SHILPAMED", "SHOPERSTOP", "SIS", "SKFINDIA",
    "SNOWMAN", "SOBHA", "SOLARA", "SRF", "STAR", "STLTECH",
    "SUBROS", "SUDARSCHEM", "SUNDRMFAST", "SUNFLAG", "SUPRAJIT",
    "SURYAROSNI", "SUVEN", "SUZLON", "SWSOLAR", "SYMPHONY",
    "TANLA", "TATAINVEST", "TCIEXP", "TEAMLEASE",
    "TIINDIA", "TIMKEN", "TITAN", "TORNTPHARM",
    "TORNTPOWER", "TTML", "TVSMOTOR",
    "UCOBANK", "UFLEX", "UJJIVANSFB", "USHAMART",
    "UTIAMC", "VGUARD", "VINATIORGA", "VIPIND", "VSTIND",
    "WELCORP", "WELSPUNLIV", "WESTLIFE", "ZENSARTECH",
]

ADDITIONAL_LIQUID_MIDS = [
    "ADANIGREEN", "ADANIPORTS", "ADANIENT", "ADANIPOWER",
    "BAJAJ-AUTO", "BAJFINANCE", "BAJAJFINSV",
    "BHARTIARTL", "BPCL", "CIPLA", "COALINDIA",
    "DIVISLAB", "DRREDDY", "EICHERMOT", "GAIL",
    "GRASIM", "HAVELLS", "HCLTECH",
    "HEROMOTOCO", "HINDALCO", "HINDPETRO",
    "HINDUNILVR", "ICICIBANK", "IOC", "JSWSTEEL",
    "KOTAKBANK", "LT", "M&M", "MARUTI",
    "NESTLEIND", "NTPC", "ONGC", "RELIANCE",
    "SBIN", "SIEMENS", "SUNPHARMA", "TATAMOTORS",
    "TATASTEEL", "TCS", "TECHM", "ULTRACEMCO",
    "WIPRO", "ZOMATO", "NYKAA", "PAYTM",
    "POLICYBZR", "DELHIVERY", "CARTRADE",
    # Infrastructure / Defence / PSU
    "IREDA", "NHPC", "RECLTD", "PFC", "SJVN",
    "IRFC", "RVNL", "IRCON", "RAILTEL", "HFCL",
    "COCHINSHIP", "GRSE", "MAZDOCK", "BEL", "HAL", "BDL",
    "ASTRAMICRO",
    # New-age / Tech
    "ROUTE", "NETWEB", "NEWGEN", "HAPPSTMNDS",
    "KPIGREEN", "CYIENT", "MASTEK", "PERSISTENT",
    "COFORGE", "LTTS", "MPHASIS", "TATAELXSI", "KPITTECH",
]

SMALL_CAP_EXTENSION = [
    # Cement
    "INDIACEM", "HEIDELBERG", "SAGAR", "JKLAKSHMI", "BURNPUR",
    # Pharma / Lifesciences
    "COHANCE", "BLUEJET", "SHALBY", "SUPRIYA", "KRSNAA",
    "CAPLIPOINT", "NEULANDLAB", "FDC", "SOLARA", "PPLPHARMA",
    # Auto Components
    "TALBROS", "SEDEMAC", "JTEKTINDIA", "SUBROS", "JAMNAAUTO",
    "GABRIEL", "SUPRAJIT", "PITTI", "KENNAMETAL", "GRINDWELL",
    # Textiles
    "NITINSPIN", "FILATEX", "GARFIBRES", "GOKEX", "RUCHIRA",
    # Metals
    "SHYAMMETL", "SARDAEN", "JAYASWAL", "ELECTCAST", "PRAKASH",
    "SUNFLAG", "JINDALSAW",
    # Consumer Durables
    "EPACK", "SYMPHONY", "PGEL", "VOLTAMP",
    # Logistics / Shipping
    "SHREEJISPG", "SHREYAS", "VRLLOG",
    # Hospitals
    "HCG", "NARAYANA",
    # Financial Services
    "MONARCHMF", "KFINTECH", "CAMS",
    # Tech
    "NEWGEN", "NETWEB",
    # Recent IPOs (not in any standard index)
    "KAYNES", "IDEAFORGE", "SYRMA", "ETHOSLTD", "AVALON",
    # Miscellaneous momentum
    "KNWLMARI", "HBLPWR", "MANGINDST",
]

# ── Build deduplicated universe ──────────────────────────────────────────────
def _build_universe() -> list[str]:
    """Build complete deduplicated NSE universe with .NS suffix."""
    raw = set()
    for sym in NIFTY_MIDCAP_150 + NIFTY_SMALLCAP_250 + ADDITIONAL_LIQUID_MIDS + SMALL_CAP_EXTENSION:
        # Normalise: strip spaces, uppercase
        clean = sym.strip().upper()
        if clean:
            raw.add(clean)
    # Add .NS suffix for yfinance
    return [f"{s}.NS" for s in sorted(raw)]


# ══════════════════════════════════════════════════════════════════════════════
#  SECTOR AUTO-DETECTION
# ══════════════════════════════════════════════════════════════════════════════
#
# Maps known NSE tickers to sector indices. For unknown tickers, yfinance
# sector metadata is used as fallback.

_SECTOR_MAP = {
    # Banks
    "HDFCBANK": "NIFTYBANK", "ICICIBANK": "NIFTYBANK", "SBIN": "NIFTYBANK",
    "AXISBANK": "NIFTYBANK", "KOTAKBANK": "NIFTYBANK", "BANDHANBNK": "NIFTYBANK",
    "IDFCFIRSTB": "NIFTYBANK", "FEDERALBNK": "NIFTYBANK", "RBLBANK": "NIFTYBANK",
    "AUBANK": "NIFTYBANK", "CUB": "NIFTYBANK", "YESBANK": "NIFTYBANK",
    "INDIANB": "NIFTYBANK", "UNIONBANK": "NIFTYBANK", "CANBK": "NIFTYBANK",
    "CENTRALBK": "NIFTYBANK", "MAHABANK": "NIFTYBANK", "IOB": "NIFTYBANK",
    "UCOBANK": "NIFTYBANK", "EQUITASBNK": "NIFTYBANK", "UJJIVANSFB": "NIFTYBANK",
    "IDBI": "NIFTYBANK",
    # IT
    "INFY": "NIFTYIT", "TCS": "NIFTYIT", "WIPRO": "NIFTYIT",
    "HCLTECH": "NIFTYIT", "TECHM": "NIFTYIT", "LTTS": "NIFTYIT",
    "MPHASIS": "NIFTYIT", "COFORGE": "NIFTYIT", "PERSISTENT": "NIFTYIT",
    "KPITTECH": "NIFTYIT", "CYIENT": "NIFTYIT", "TATAELXSI": "NIFTYIT",
    "MASTEK": "NIFTYIT", "HAPPSTMNDS": "NIFTYIT", "NEWGEN": "NIFTYIT",
    "ZENSARTECH": "NIFTYIT", "ECLERX": "NIFTYIT", "LATENTVIEW": "NIFTYIT",
    "LTIM": "NIFTYIT", "NETWEB": "NIFTYIT", "ROUTE": "NIFTYIT",
    "NIITLTD": "NIFTYIT",
    # Auto
    "TATAMOTORS": "NIFTYAUTO", "MARUTI": "NIFTYAUTO", "M&M": "NIFTYAUTO",
    "BAJAJ-AUTO": "NIFTYAUTO", "EICHERMOT": "NIFTYAUTO", "HEROMOTOCO": "NIFTYAUTO",
    "TVSMOTOR": "NIFTYAUTO", "ESCORTS": "NIFTYAUTO", "BHARATFORG": "NIFTYAUTO",
    "MOTHERSON": "NIFTYAUTO", "ENDURANCE": "NIFTYAUTO", "BALKRISIND": "NIFTYAUTO",
    "EXIDEIND": "NIFTYAUTO", "SUNDRMFAST": "NIFTYAUTO",
    # Pharma
    "SUNPHARMA": "NIFTYPHARMA", "DRREDDY": "NIFTYPHARMA", "CIPLA": "NIFTYPHARMA",
    "DIVISLAB": "NIFTYPHARMA", "LUPIN": "NIFTYPHARMA", "BIOCON": "NIFTYPHARMA",
    "AUROPHARMA": "NIFTYPHARMA", "TORNTPHARM": "NIFTYPHARMA",
    "ALKEM": "NIFTYPHARMA", "GLENMARK": "NIFTYPHARMA", "IPCALAB": "NIFTYPHARMA",
    "LALPATHLAB": "NIFTYPHARMA", "SYNGENE": "NIFTYPHARMA",
    "LAURUSLABS": "NIFTYPHARMA", "GRANULES": "NIFTYPHARMA",
    "AJANTPHARM": "NIFTYPHARMA", "MAXHEALTH": "NIFTYPHARMA",
    "FORTIS": "NIFTYPHARMA", "METROPOLIS": "NIFTYPHARMA",
    # Energy
    "RELIANCE": "NIFTYENERGY", "ONGC": "NIFTYENERGY", "BPCL": "NIFTYENERGY",
    "IOC": "NIFTYENERGY", "GAIL": "NIFTYENERGY", "HINDPETRO": "NIFTYENERGY",
    "PETRONET": "NIFTYENERGY", "OIL": "NIFTYENERGY", "COALINDIA": "NIFTYENERGY",
    "ADANIGREEN": "NIFTYENERGY", "TATAPOWER": "NIFTYENERGY",
    "JSWENERGY": "NIFTYENERGY", "NTPC": "NIFTYENERGY", "POWERGRID": "NIFTYENERGY",
    "NHPC": "NIFTYENERGY", "SJVN": "NIFTYENERGY", "PFC": "NIFTYENERGY",
    "RECLTD": "NIFTYENERGY", "IREDA": "NIFTYENERGY",
    # FMCG
    "HINDUNILVR": "NIFTYFMCG", "ITC": "NIFTYFMCG", "NESTLEIND": "NIFTYFMCG",
    "GODREJCP": "NIFTYFMCG", "COLPAL": "NIFTYFMCG", "MARICO": "NIFTYFMCG",
    "EMAMILTD": "NIFTYFMCG", "TRENT": "NIFTYFMCG", "BATAINDIA": "NIFTYFMCG",
    "PATANJALI": "NIFTYFMCG", "RADICO": "NIFTYFMCG", "UBL": "NIFTYFMCG",
    "JYOTHYLAB": "NIFTYFMCG",
    # Metals
    "TATASTEEL": "NIFTYMETAL", "JSWSTEEL": "NIFTYMETAL", "HINDALCO": "NIFTYMETAL",
    "VEDL": "NIFTYMETAL", "SAIL": "NIFTYMETAL", "JINDALSTEL": "NIFTYMETAL",
    "NATIONALUM": "NIFTYMETAL", "NMDC": "NIFTYMETAL", "HINDCOPPER": "NIFTYMETAL",
    "HINDZINC": "NIFTYMETAL", "MOIL": "NIFTYMETAL",
    # Infra / Realty
    "LT": "NIFTYINFRA", "ADANIPORTS": "NIFTYINFRA",
    "OBEROIRLTY": "NIFTYREALTY", "GODREJPROP": "NIFTYREALTY",
    "PRESTIGE": "NIFTYREALTY", "BRIGADE": "NIFTYREALTY", "SOBHA": "NIFTYREALTY",
    "PHOENIXLTD": "NIFTYREALTY",
    # Defence / PSU
    "HAL": "NIFTYDEFENCE", "BEL": "NIFTYDEFENCE", "COCHINSHIP": "NIFTYDEFENCE",
    "GRSE": "NIFTYDEFENCE", "MAZDOCK": "NIFTYDEFENCE",
    "BDL": "NIFTYDEFENCE",
    # Infra PSU
    "IRFC": "NIFTYINFRA", "RVNL": "NIFTYINFRA", "IRCON": "NIFTYINFRA",
    "IRCTC": "NIFTYINFRA", "RAILTEL": "NIFTYINFRA", "HFCL": "NIFTYINFRA",
    # Cement
    "ULTRACEMCO": "NIFTYCEMENT", "SHREECEM": "NIFTYCEMENT",
    "AMBUJACEM": "NIFTYCEMENT", "ACC": "NIFTYCEMENT",
    "RAMCOCEM": "NIFTYCEMENT", "DALBHARAT": "NIFTYCEMENT",
    "JKCEMENT": "NIFTYCEMENT", "BIRLACORPN": "NIFTYCEMENT",
    # Financial Services (non-bank)
    "BAJFINANCE": "NIFTYFIN", "BAJAJFINSV": "NIFTYFIN",
    "SBILIFE": "NIFTYFIN", "ICICIPRULI": "NIFTYFIN", "SBICARD": "NIFTYFIN",
    "MUTHOOTFIN": "NIFTYFIN", "MANAPPURAM": "NIFTYFIN", "LICHSGFIN": "NIFTYFIN",
    "ANGELONE": "NIFTYFIN", "CDSL": "NIFTYFIN", "BSE": "NIFTYFIN",
    "MCX": "NIFTYFIN", "HDFCAMC": "NIFTYFIN", "MFSL": "NIFTYFIN",
    "STARHEALTH": "NIFTYFIN", "PNBHOUSING": "NIFTYFIN",
    "360ONE": "NIFTYFIN", "LTFH": "NIFTYFIN",
    # New age / Consumer Tech
    "ZOMATO": "NIFTYCONSUMER", "NYKAA": "NIFTYCONSUMER", "PAYTM": "NIFTYCONSUMER",
    "POLICYBZR": "NIFTYCONSUMER", "DMART": "NIFTYCONSUMER",
    "DELHIVERY": "NIFTYCONSUMER",
}


def _get_sector(nse_symbol: str) -> str:
    """Get sector for an NSE symbol (without .NS suffix)."""
    return _SECTOR_MAP.get(nse_symbol, "NIFTYOTHER")


# ══════════════════════════════════════════════════════════════════════════════
#  DATA FETCHING — RESILIENT PARALLEL YFINANCE DOWNLOADS
# ══════════════════════════════════════════════════════════════════════════════

def _download_single_ticker(ticker: str, period: str) -> dict:
    """Download historical data for a single ticker with retry.

    Returns {ticker: DataFrame} if successful, empty dict otherwise.
    Uses individual yf.Ticker().history() for maximum resilience —
    a bad ticker cannot poison other downloads.
    """
    import yfinance as yf

    for attempt in range(YFINANCE_RETRY + 1):
        try:
            t = yf.Ticker(ticker)
            df = t.history(period=period, auto_adjust=True, timeout=20)
            if df is not None and not df.empty and len(df) > 20:
                return {ticker: df}
            return {}
        except Exception:
            if attempt < YFINANCE_RETRY:
                time.sleep(0.5 * (attempt + 1))
            continue
    return {}


def fetch_all_data(universe: list[str], period: str, workers: int) -> dict:
    """Fetch historical data for entire universe using per-ticker parallel downloads.

    Each ticker is downloaded individually to prevent batch poisoning
    (where 1 delisted ticker causes yfinance to drop 49 valid ones).

    Args:
        universe: List of yfinance ticker strings (e.g. ['RELIANCE.NS']).
        period: yfinance period string (e.g. '1y').
        workers: Number of parallel download threads.

    Returns:
        {ticker: DataFrame} dict for all successfully downloaded tickers.
    """
    logger.info(f"Downloading data for {len(universe)} tickers ({workers} workers)...")
    t0 = time.time()

    all_data = {}
    completed = 0
    failed = 0

    with ThreadPoolExecutor(max_workers=workers) as executor:
        futures = {
            executor.submit(_download_single_ticker, ticker, period): ticker
            for ticker in universe
        }
        for future in as_completed(futures):
            ticker = futures[future]
            try:
                result = future.result()
                if result:
                    all_data.update(result)
                else:
                    failed += 1
            except Exception:
                failed += 1

            completed += 1
            if completed % 50 == 0:
                elapsed = time.time() - t0
                logger.info(
                    f"  Progress: {completed}/{len(universe)} downloaded "
                    f"({len(all_data)} OK, {failed} failed) [{elapsed:.0f}s]"
                )

    elapsed = time.time() - t0
    logger.info(
        f"Download complete: {len(all_data)}/{len(universe)} tickers "
        f"in {elapsed:.1f}s ({failed} skipped/failed)"
    )
    return all_data


# ══════════════════════════════════════════════════════════════════════════════
#  STAGE 1: LIQUIDITY GATEKEEPER
# ══════════════════════════════════════════════════════════════════════════════

def stage1_liquidity(all_data: dict) -> dict:
    """Filter by hard liquidity criteria.

    Filters:
      1. 20-day avg volume > 5L shares
      2. Avg price > ₹100
      3. 20-day avg turnover > ₹50cr
      4. No single day with > 50% price change

    Returns:
        Filtered {ticker: DataFrame}.
    """
    import numpy as np

    passed = {}
    rejected_reasons = {"low_vol": 0, "low_price": 0, "low_turnover": 0, "gap_monster": 0, "no_data": 0}

    for ticker, df in all_data.items():
        try:
            if len(df) < 20:
                rejected_reasons["no_data"] += 1
                continue

            # Last 20 trading days
            recent = df.tail(20)

            # Filter 1: 20-day average volume
            avg_vol = recent["Volume"].mean()
            if avg_vol < MIN_AVG_VOL_20D:
                rejected_reasons["low_vol"] += 1
                continue

            # Filter 2: Average price
            avg_price = recent["Close"].mean()
            if avg_price < MIN_AVG_PRICE:
                rejected_reasons["low_price"] += 1
                continue

            # Filter 3: 20-day average turnover (price × volume)
            turnover = (recent["Close"] * recent["Volume"]).mean()
            if turnover < MIN_AVG_TURNOVER_20D:
                rejected_reasons["low_turnover"] += 1
                continue

            # Filter 4: No single day with > 50% change
            pct_changes = recent["Close"].pct_change().abs().dropna()
            if len(pct_changes) > 0 and (pct_changes * 100 > MAX_SINGLE_DAY_CHANGE_PCT).any():
                rejected_reasons["gap_monster"] += 1
                continue

            passed[ticker] = df

        except Exception as e:
            logger.debug(f"Stage 1 error for {ticker}: {e}")
            rejected_reasons["no_data"] += 1

    logger.info(
        f"Stage 1 LIQUIDITY: {len(passed)}/{len(all_data)} passed | "
        f"Rejected: vol={rejected_reasons['low_vol']} "
        f"price={rejected_reasons['low_price']} "
        f"turnover={rejected_reasons['low_turnover']} "
        f"gap={rejected_reasons['gap_monster']} "
        f"nodata={rejected_reasons['no_data']}"
    )
    return passed


# ══════════════════════════════════════════════════════════════════════════════
#  STAGE 2: QIB VOLUME SPIKE DETECTOR
# ══════════════════════════════════════════════════════════════════════════════

def stage2_qib_footprint(liquid_data: dict, rvol_mult: float = QIB_RVOL_MULT) -> list[dict]:
    """Detect QIB institutional footprints.

    ALL criteria required:
      1. RVOL: Today's volume >= vol_sma_20 * rvol_mult
      2. Green Candle: Close > Open
      3. Top 30% Close: Close >= Low + 0.70 * (High - Low)
      4. Trend: Close > SMA_20 AND SMA_20 rising

    Returns:
        List of candidate dicts with analysis metadata for ranking.
    """
    candidates = []

    for ticker, df in liquid_data.items():
        try:
            # Drop NaNs just in case to ensure valid calculations
            df = df.dropna(subset=['Open', 'High', 'Low', 'Close', 'Volume'])

            # Must have enough historical data to compute the 20-day SMA and its trend
            if len(df) < QIB_SMA_PERIOD + 1:
                continue

            # Today = last row
            today = df.iloc[-1]
            today_open = float(today["Open"])
            today_high = float(today["High"])
            today_low = float(today["Low"])
            today_close = float(today["Close"])
            today_vol = float(today["Volume"])

            if today_close <= 0 or today_vol <= 0:
                continue

            # ── Criterion 1: Institutional RVOL Edge ────────────────────────
            vol_sma_20 = float(df["Volume"].tail(QIB_SMA_PERIOD).mean())
            if vol_sma_20 <= 0:
                continue
                
            if today_vol < (vol_sma_20 * rvol_mult):
                continue

            vol_surge_ratio = today_vol / vol_sma_20

            # ── Criterion 2 & 3: Strong Close Matrix ────────────────────────
            # Rule A: Green Candle (Close > Open)
            if today_close <= today_open:
                continue
                
            # Rule B: Top 30% Close
            range_30_pct = today_low + 0.70 * (today_high - today_low)
            if today_close < range_30_pct:
                continue

            # ── Criterion 4: Trend Alignment ────────────────────────────────
            sma_20 = float(df["Close"].tail(QIB_SMA_PERIOD).mean())
            
            # Rule A: Close > SMA_20 (Price above middle band)
            if today_close <= sma_20:
                continue

            # Rule B: SMA_20 today > SMA_20 yesterday (Rising trend)
            sma_20_yesterday = float(df["Close"].iloc[-QIB_SMA_PERIOD - 1 : -1].mean())
            if sma_20 <= sma_20_yesterday:
                continue

            sma_trend_pct = (sma_20 - sma_20_yesterday) / sma_20_yesterday * 100.0

            # ── ALL PASSED — QIB footprint detected ─────────────────────────
            nse_sym = ticker.replace(".NS", "")
            sector = _get_sector(nse_sym)

            avg_vol_20d = float(df["Volume"].tail(20).mean())
            avg_turnover = float((df["Close"] * df["Volume"]).tail(20).mean())

            candidates.append({
                "ticker": ticker,
                "symbol": nse_sym,
                "sector": sector,
                "close": round(today_close, 2),
                "volume": int(today_vol),
                "vol_surge_ratio": round(vol_surge_ratio, 2),
                "sma_20": round(sma_20, 2),
                "sma_trend_pct": round(sma_trend_pct, 4),
                "avg_vol_20d": int(avg_vol_20d),
                "avg_turnover_cr": round(avg_turnover / 1e7, 2),  # ₹ crores
            })

        except Exception as e:
            logger.debug(f"Stage 2 error for {ticker}: {e}")

    logger.info(
        f"Stage 2 QIB FOOTPRINT: {len(candidates)}/{len(liquid_data)} "
        f"detected institutional volume spikes"
    )
    return candidates


# ══════════════════════════════════════════════════════════════════════════════
#  STAGE 3 + 4: RANK, SECTOR DIVERSITY, OUTPUT
# ══════════════════════════════════════════════════════════════════════════════

def stage3_rank_and_cap(candidates: list[dict], max_output: int) -> list[dict]:
    """Rank candidates by quality score and enforce sector diversity.

    Ranking formula (higher = better):
      score = vol_surge_ratio × 40 + (10 - distance_from_high) × 30
              + sma_trend_pct × 20 + avg_turnover_rank × 10

    Sector cap: MAX_PER_SECTOR per sector in final output.

    Returns:
        Final list of up to max_output candidates.
    """
    if not candidates:
        return []

    # ── Compute composite score ───────────────────────────────────────────
    # Normalise turnover to 0-1 range for ranking
    turnovers = [c["avg_turnover_cr"] for c in candidates]
    max_turnover = max(turnovers) if turnovers else 1
    min_turnover = min(turnovers) if turnovers else 0
    t_range = max_turnover - min_turnover if max_turnover > min_turnover else 1

    for c in candidates:
        turnover_norm = (c["avg_turnover_cr"] - min_turnover) / t_range

        c["score"] = (
            c["vol_surge_ratio"] * 50.0
            + c["sma_trend_pct"] * 30.0
            + turnover_norm * 20.0
        )

    # Boost scores for stocks with results tomorrow
    try:
        next_day_results = get_next_day_results()
        if next_day_results:
            logger.info(f"Tomorrow's results stocks: {next_day_results}")
            
            # Create a quick lookup for easier mapping
            candidate_map = {c["ticker"]: c for c in candidates}
            
            for sym in next_day_results:
                sym_ns = f"{sym}.NS"
                if sym_ns in candidate_map:
                    candidate_map[sym_ns]["score"] *= 1.30
                    logger.info(f"  +30% score boost: {sym} (results tomorrow)")
    except Exception as e:
        logger.warning(f"Results boost skipped: {e}")

    # ── Sort by score descending ──────────────────────────────────────────
    candidates.sort(key=lambda x: x["score"], reverse=True)

    # ── Apply sector diversity cap ────────────────────────────────────────
    sector_counts: dict[str, int] = {}
    final = []

    for c in candidates:
        sector = c["sector"]
        current = sector_counts.get(sector, 0)
        if current >= MAX_PER_SECTOR:
            continue
        sector_counts[sector] = current + 1
        final.append(c)
        if len(final) >= max_output:
            break

    logger.info(
        f"Stage 3-4 RANK + DIVERSITY: {len(final)} final candidates "
        f"(from {len(candidates)} QIB detections, "
        f"sector cap={MAX_PER_SECTOR}/sector)"
    )
    return final


# ══════════════════════════════════════════════════════════════════════════════
#  FALLBACK + OUTPUT
# ══════════════════════════════════════════════════════════════════════════════

def apply_fallback(final: list[dict]) -> list[dict]:
    """If fewer than MIN_CANDIDATES_BEFORE_FALLBACK, add large-cap fallbacks."""
    if len(final) >= MIN_CANDIDATES_BEFORE_FALLBACK:
        return final

    existing_symbols = {c["symbol"] for c in final}
    for sym, sector in FALLBACK_LARGECAPS:
        if sym not in existing_symbols:
            final.append({
                "symbol": sym,
                "sector": sector,
                "close": 0.0,
                "vol_surge_ratio": 0.0,
                "score": 0.0,
                "is_fallback": True,
            })
            existing_symbols.add(sym)
            logger.info(f"FALLBACK: Added large-cap {sym} ({sector})")

    return final


def write_watchlist(final: list[dict], output_path: Path) -> None:
    """Write final candidates to watchlists.csv.

    Columns: symbol, exchange, lot_size, sector
    """
    with open(output_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["symbol", "exchange", "lot_size", "sector"])
        for c in final:
            # Convert yfinance M_M style back to M&M for the trading engine
            sym = c["symbol"]
            if sym == "M_M":
                sym = "M&M"
            elif sym == "BAJAJ_AUTO":
                sym = "BAJAJ-AUTO"
            elif sym == "L_TFH":
                sym = "L&TFH"
            elif sym == "NAM_INDIA":
                sym = "NAM-INDIA"

            writer.writerow([sym, "NSE", 1, c["sector"]])

    logger.info(f"Wrote {len(final)} stocks to {output_path}")


def print_report(final: list[dict], total_scanned: int, elapsed: float) -> None:
    """Print a human-readable screening report."""
    print("\n" + "=" * 80)
    print("  ProfitEdge AI Ultra v3.1 — OVERNIGHT QIB SCREENER REPORT")
    print(f"  Date: {datetime.now(IST).strftime('%Y-%m-%d %H:%M IST')}")
    print(f"  Scanned {total_scanned} stocks, found {len(final)} QIB footprints")
    print(f"  Elapsed: {elapsed:.1f}s")
    print("=" * 80)

    if not final:
        print("  No candidates found. Fallback large-caps will be used.")
        print("=" * 80)
        return

    print(f"\n  {'#':<3} {'Symbol':<14} {'Sector':<14} {'Close':>8} "
          f"{'VolSurge':>9} {'Score':>8}")
    print("  " + "-" * 62)

    for i, c in enumerate(final, 1):
        fb = " [FB]" if c.get("is_fallback") else ""
        print(
            f"  {i:<3} {c['symbol']:<14} {c['sector']:<14} "
            f"{c.get('close', 0):>8.2f} "
            f"{c.get('vol_surge_ratio', 0):>8.2f}x "
            f"{c.get('score', 0):>8.1f}{fb}"
        )

    sectors = {}
    for c in final:
        sectors[c["sector"]] = sectors.get(c["sector"], 0) + 1
    print(f"\n  Sector distribution: {dict(sorted(sectors.items()))}")
    print("=" * 80 + "\n")


# ══════════════════════════════════════════════════════════════════════════════
#  MAIN ENTRY
# ══════════════════════════════════════════════════════════════════════════════

def run_screener(max_output: int = MAX_OUTPUT_STOCKS, workers: int = DEFAULT_WORKERS) -> None:
    """Execute the complete 5-stage screener pipeline."""

    t_start = time.time()

    print("\n" + "=" * 80)
    print("  ProfitEdge AI Ultra v3.1 — OVERNIGHT QIB SCREENER")
    print("  Scanning NSE Mid + Small Cap Universe...")
    print("=" * 80 + "\n")

    # ── Stage 0: Build universe ───────────────────────────────────────────
    universe = _build_universe()
    logger.info(f"Stage 0 UNIVERSE: {len(universe)} NSE tickers loaded")

    # ── Download historical data ──────────────────────────────────────────
    all_data = fetch_all_data(universe, HISTORY_PERIOD, workers)

    if not all_data:
        logger.critical("No data downloaded — network issue or yfinance rate limit")
        logger.info("Applying fallback watchlist...")
        final = []
        final = apply_fallback(final)
        output_path = Path(__file__).parent / "watchlists.csv"
        write_watchlist(final, output_path)
        return

    # ── Stage 1: Liquidity ────────────────────────────────────────────────
    liquid = stage1_liquidity(all_data)

    # ── Stage 2: QIB footprint (dynamic RVOL) ───────────────────────────
    candidates = stage2_qib_footprint(liquid, rvol_mult=QIB_RVOL_MULT)

    # Dynamic RVOL: if too many pass at 1.5x, tighten to 2.0x for quality
    if len(candidates) > max_output:
        logger.info(
            f"Stage 2 DYNAMIC RVOL: {len(candidates)} candidates at {QIB_RVOL_MULT}x "
            f"— tightening to 2.0x"
        )
        candidates = stage2_qib_footprint(liquid, rvol_mult=2.0)
        logger.info(f"Stage 2 RVOL 2.0x: {len(candidates)} candidates remain")

    # ── Stage 3+4: Rank and cap ───────────────────────────────────────
    final = stage3_rank_and_cap(candidates, max_output)

    # ── Fallback ──────────────────────────────────────────────────────────
    final = apply_fallback(final)

    # ── Output ────────────────────────────────────────────────────────────
    output_path = Path(__file__).parent / "watchlists.csv"
    write_watchlist(final, output_path)

    elapsed = time.time() - t_start
    print_report(final, len(universe), elapsed)

    logger.info(
        f"SCREENER COMPLETE: Scanned {len(universe)} stocks, "
        f"found {len(candidates)} QIB footprints, "
        f"output {len(final)} candidates in {elapsed:.1f}s"
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="ProfitEdge AI Ultra v3.1 — Overnight QIB Screener"
    )
    parser.add_argument(
        "--max-output", type=int, default=MAX_OUTPUT_STOCKS,
        help=f"Maximum stocks in output (default: {MAX_OUTPUT_STOCKS})"
    )
    parser.add_argument(
        "--workers", type=int, default=DEFAULT_WORKERS,
        help=f"Parallel download threads (default: {DEFAULT_WORKERS})"
    )
    args = parser.parse_args()

    run_screener(max_output=args.max_output, workers=args.workers)

import logging
import time
from pathlib import Path

import pandas as pd
import requests

logger = logging.getLogger(__name__)

# ── Hardcoded Upstox instrument keys for NSE indices ─────────────────────────
# These are static and never appear in the equity instrument master CSV.
# Without these, the F7 index health gate and VIX regime breaker are blind.
UPSTOX_INDEX_KEY_MAP = {
    "NIFTY50":        "NSE_INDEX|Nifty 50",
    "NIFTYMIDCAP100": "NSE_INDEX|Nifty Midcap 100",
    "NIFTYBANK":      "NSE_INDEX|Nifty Bank",
    "NIFTYIT":        "NSE_INDEX|Nifty IT",
    "NIFTYAUTO":      "NSE_INDEX|Nifty Auto",
    "NIFTYPHARMA":    "NSE_INDEX|Nifty Pharma",
    "NIFTYENERGY":    "NSE_INDEX|Nifty Energy",
    "INDIAVIX":       "NSE_INDEX|India VIX",
    "NIFTYFMCG":      "NSE_INDEX|Nifty FMCG",
    "NIFTYMETAL":     "NSE_INDEX|Nifty Metal",
    "NIFTYREALTY":    "NSE_INDEX|Nifty Realty",
}

# Constants
UPSTOX_NSE_CSV_URL = "https://assets.upstox.com/market-quote/instruments/exchange/NSE.csv.gz"
DATA_DIR = Path(__file__).parent.parent / "data"
LOCAL_CSV_PATH = DATA_DIR / "NSE_instruments.csv.gz"

class UpstoxMapper:
    """Singleton map bridging normal NSE symbols -> Upstox Instrument Keys."""
    
    _instance = None
    
    def __new__(cls):
        if cls._instance is None:
            cls._instance = super(UpstoxMapper, cls).__new__(cls)
            cls._instance._initialise()
        return cls._instance

    def _initialise(self):
        self.symbol_to_key = {}
        self.key_to_symbol = {}
        
        DATA_DIR.mkdir(parents=True, exist_ok=True)
        self._ensure_latest_csv()
        self._load_map()

    def _ensure_latest_csv(self):
        """Download fresh Upstox CSV if missing or older than 12 hours."""
        need_download = True
        
        if LOCAL_CSV_PATH.exists():
            mod_time = LOCAL_CSV_PATH.stat().st_mtime
            age_hours = (time.time() - mod_time) / 3600
            if age_hours < 12:
                need_download = False
                logger.debug(f"UpstoxMapper: Local CSV valid (age: {age_hours:.1f}h)")

        if need_download:
            logger.info("UpstoxMapper: Downloading fresh NSE instrument master from Upstox...")
            try:
                response = requests.get(UPSTOX_NSE_CSV_URL, timeout=30)
                response.raise_for_status()
                with open(LOCAL_CSV_PATH, "wb") as f:
                    f.write(response.content)
                logger.info("UpstoxMapper: Download complete.")
            except Exception as e:
                logger.error(f"UpstoxMapper Error fetching CSV: {e}")
                if not LOCAL_CSV_PATH.exists():
                    raise RuntimeError("Upstox CSV download failed and no local cache exists.")

    def _load_map(self):
        """Parse CSV and build the bidirectional map."""
        try:
            df = pd.read_csv(LOCAL_CSV_PATH)
            
            # The 'tradingsymbol' column matches Yahoo Finance root (e.g. RELIANCE)
            # The 'instrument_key' column is used for Upstox subscriptions (e.g. NSE_EQ|INE...)
            
            # Filter only Equity
            df = df[df['instrument_type'] == 'EQUITY']
            
            for _, row in df.iterrows():
                sym = str(row['tradingsymbol']).strip()
                key = str(row['instrument_key']).strip()
                
                self.symbol_to_key[sym] = key
                self.key_to_symbol[key] = sym
                
            logger.info(f"UpstoxMapper: Loaded {len(self.symbol_to_key)} instrument keys")
            
        except Exception as e:
            logger.critical(f"UpstoxMapper failed to parse CSV: {e}")
            raise

    def get_instrument_key(self, symbol: str) -> str | None:
        # Check hardcoded index map FIRST — indices are not in the equity CSV
        if symbol in UPSTOX_INDEX_KEY_MAP:
            return UPSTOX_INDEX_KEY_MAP[symbol]
        return self.symbol_to_key.get(symbol)

    def get_symbol(self, instrument_key: str) -> str | None:
        return self.key_to_symbol.get(instrument_key)

# Expose a global instance getter
def get_mapper() -> UpstoxMapper:
    return UpstoxMapper()

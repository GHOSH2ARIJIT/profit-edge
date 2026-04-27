import logging
import yfinance as yf
from concurrent.futures import ThreadPoolExecutor, as_completed
import pandas as pd
import pytz

logger = logging.getLogger("profitedge.feeds.gap_scanner")
IST = pytz.timezone("Asia/Kolkata")

# Hardcoded universe mapping to sector
GAP_UNIVERSE = {
    "INDIACEM": "NIFTYCEMENT", "COHANCE": "NIFTYPHARMA", "SEDEMAC": "NIFTYAUTO", 
    "NITINSPIN": "NIFTYOTHER", "BLUEJET": "NIFTYPHARMA", "SHYAMMETL": "NIFTYMETAL", 
    "EPACK": "NIFTYCONSUMER", "FILATEX": "NIFTYOTHER", "TALBROS": "NIFTYAUTO", 
    "SHALBY": "NIFTYPHARMA", "PITTI": "NIFTYAUTO", "ELECTCAST": "NIFTYMETAL", 
    "JAYASWAL": "NIFTYMETAL", "SARDAEN": "NIFTYMETAL", "PRAKASH": "NIFTYMETAL", 
    "SHREEJISPG": "NIFTYOTHER", "MONARCHMF": "NIFTYFIN", "TANLA": "NIFTYIT", 
    "BLS": "NIFTYOTHER", "KAYNES": "NIFTYIT", "KNWLMARI": "NIFTYOTHER", 
    "SUNPHARMA": "NIFTYPHARMA", "TATAMOTORS": "NIFTYAUTO", "BAJFINANCE": "NIFTYFIN", 
    "TATAPOWER": "NIFTYENERGY", "ICICIBANK": "NIFTYBANK", "HDFCBANK": "NIFTYBANK", 
    "SBIN": "NIFTYBANK", "HEIDELBERG": "NIFTYCEMENT", "SAGAR": "NIFTYCEMENT", 
    "JKLAKSHMI": "NIFTYCEMENT", "BURNPUR": "NIFTYCEMENT", "SUPRIYA": "NIFTYPHARMA", 
    "KRSNAA": "NIFTYPHARMA", "CAPLIPOINT": "NIFTYPHARMA", "NEULANDLAB": "NIFTYPHARMA", 
    "FDC": "NIFTYPHARMA", "SOLARA": "NIFTYPHARMA", "PPLPHARMA": "NIFTYPHARMA", 
    "JTEKTINDIA": "NIFTYAUTO", "SUBROS": "NIFTYAUTO", "JAMNAAUTO": "NIFTYAUTO", 
    "GABRIEL": "NIFTYAUTO", "SUPRAJIT": "NIFTYAUTO", "KENNAMETAL": "NIFTYAUTO", 
    "GRINDWELL": "NIFTYAUTO", "GARFIBRES": "NIFTYOTHER", "GOKEX": "NIFTYOTHER", 
    "RUCHIRA": "NIFTYOTHER", "SUNFLAG": "NIFTYMETAL", "JINDALSAW": "NIFTYMETAL", 
    "SYMPHONY": "NIFTYCONSUMER", "PGEL": "NIFTYCONSUMER", "VOLTAMP": "NIFTYCONSUMER", 
    "SHREYAS": "NIFTYOTHER", "VRLLOG": "NIFTYOTHER", "HCG": "NIFTYPHARMA", 
    "NARAYANA": "NIFTYPHARMA", "KFINTECH": "NIFTYFIN", "CAMS": "NIFTYFIN", 
    "NEWGEN": "NIFTYIT", "NETWEB": "NIFTYIT", "IDEAFORGE": "NIFTYOTHER", 
    "SYRMA": "NIFTYOTHER", "ETHOSLTD": "NIFTYCONSUMER", "AVALON": "NIFTYOTHER", 
    "HBLPWR": "NIFTYOTHER", "MANGINDST": "NIFTYOTHER", "RELIANCE": "NIFTYENERGY", 
    "ITC": "NIFTYFMCG", "INFY": "NIFTYIT", "KOTAKBANK": "NIFTYBANK", "TCS": "NIFTYIT", 
    "LT": "NIFTYINFRA", "AXISBANK": "NIFTYBANK", "HINDUNILVR": "NIFTYFMCG", "M&M": "NIFTYAUTO", 
    "BHARTIARTL": "NIFTYOTHER", "MARUTI": "NIFTYAUTO", "HCLTECH": "NIFTYIT", "ASIANPAINT": "NIFTYCONSUMER"
}

def _download_gap_data(ticker: str) -> dict:
    try:
        t = yf.Ticker(f"{ticker}.NS")
        df = t.history(period="2d", interval="5m", auto_adjust=True, timeout=10)
        if df.empty or len(df) < 5:
            return {}
        
        # Convert index to IST
        if df.index.tz is not None:
             df.index = df.index.tz_convert(IST)
        else:
             df.index = df.index.tz_localize('UTC').tz_convert(IST)
             
        # Extract dates
        dates = df.index.date
        unique_dates = sorted(list(set(dates)))
        if len(unique_dates) < 2:
            return {}
            
        today = unique_dates[-1]
        yesterday = unique_dates[-2]
        
        df_today = df[df.index.date == today]
        df_yesterday = df[df.index.date == yesterday]
        
        if df_today.empty or df_yesterday.empty:
            return {}
            
        today_open = df_today.iloc[0]["Open"]
        today_vol = df_today.iloc[0]["Volume"]
        yesterday_close = df_yesterday.iloc[-1]["Close"]
        
        avg_vol_yest = df_yesterday["Volume"].mean()
        if avg_vol_yest <= 0:
            return {}
            
        gap_pct = (today_open - yesterday_close) / yesterday_close * 100.0
        vol_ratio = today_vol / avg_vol_yest
        
        # Filters: gap 2.5 to 20%, vol_ratio >= 1.5, price 40 to 8000
        if 2.5 <= gap_pct <= 20 and vol_ratio >= 1.5 and 40 <= today_open <= 8000:
            score = gap_pct * vol_ratio
            return {
                "symbol": ticker,
                "gap_pct": gap_pct,
                "today_open": today_open,
                "prev_close": yesterday_close,
                "vol_ratio": vol_ratio,
                "score": score,
                "sector": GAP_UNIVERSE.get(ticker, "NIFTYOTHER")
            }
    except Exception:
        pass
    return {}

def run_gap_scan() -> list[dict]:
    results = []
    with ThreadPoolExecutor(max_workers=20) as executor:
        futures = [executor.submit(_download_gap_data, ticker) for ticker in GAP_UNIVERSE.keys()]
        for future in as_completed(futures):
            res = future.result()
            if res:
                results.append(res)
                
    if not results:
        logger.info("Gap Scanner: No stocks passed the gap criteria today.")
        return []
        
    results.sort(key=lambda x: x["score"], reverse=True)
    
    # Cap 2 per sector
    final_list = []
    sector_counts = {}
    
    for r in results:
        sec = r["sector"]
        if sector_counts.get(sec, 0) < 2:
            final_list.append(r)
            sector_counts[sec] = sector_counts.get(sec, 0) + 1
        if len(final_list) >= 7:
            break
            
    logger.info(f"Gap Scanner: Found {len(final_list)} qualifying stocks out of {len(results)} matches.")
    return final_list

def get_gap_symbols_and_sectors(gap_results: list[dict]) -> tuple[list[str], dict]:
    symbols = [r["symbol"] for r in gap_results]
    sectors = {r["symbol"]: r["sector"] for r in gap_results}
    return symbols, sectors
